# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Summarizes the workload and final reads in publication order."""

import re
from collections import Counter, defaultdict
from dataclasses import dataclass, field

from ignitetest.tests.consistency.support.workload_coverage import Observation, WorkloadCoverage


_EVENT = re.compile(r'^\{:type :(invoke|ok|fail|info), :process (\d+), :f :txn, :value \[(.*)\]'
                    r'(?:, :error "([^"]*)")?, :time (-?\d+)\}\s*$')
_OP = re.compile(r'\[:(r|append) (\d+) (nil|\d+|\[[\d ]*\])\]')
_OPERATIONS = re.compile(r'(?:' + _OP.pattern + r' *)*')


@dataclass
class _Invocation:
    index: int
    keys: set
    plan: list
    load: bool
    overlaps: set = field(default_factory=set)
    finished_peers: list = field(default_factory=list)

    def matches(self, outcome, ops):
        """A failure can end after any prefix, including before the first read returns."""
        if len(ops) > len(self.plan) or (outcome != "fail" and len(ops) != len(self.plan)):
            return False
        for expected, observed in zip(self.plan, ops):
            if expected[:2] != observed[:2] or (expected[0] == "append" and expected[2] != observed[2]):
                return False
        return True


def history_statistics(lines, *, load_start, load_end, placements=None):
    """Measures overlap in publication order and timing from the recorded observations."""
    active, active_by_key = {}, defaultdict(set)
    commits, starts = [load_start, load_end], []
    acknowledged = defaultdict(dict)
    attempted, touched, final_keys = set(), set(), set()
    choices, commands, outcomes, final_outcomes = Counter(), Counter(), Counter(), Counter()
    writes = repeated = peak = overlaps = ok_overlaps = 0
    multiple_partitions = multiple_primaries = multiple_write_primaries = 0
    observed_reads = nonempty_reads = max_list_size = 0
    coverage = WorkloadCoverage(placements)
    missing_placement = False

    for index, line in enumerate(lines):
        event = _EVENT.match(line)
        if not event:
            return None

        outcome, proc, value, error, timestamp = event.groups()
        timestamp = int(timestamp)
        if not _OPERATIONS.fullmatch(value) or (not value and outcome != "fail"):
            return None

        ops = [(kind, int(key), val) for kind, key, val in _OP.findall(value)]
        for kind, _, val in ops:
            if kind == "append" and not val.isdigit():
                return None
            if kind == "r":
                valid = val == "nil" if outcome == "invoke" else val.startswith("[")
                if not valid:
                    return None

        keys = {key for _, key, _ in ops}
        appends = [(key, int(value)) for kind, key, value in ops if kind == "append"]
        if outcome == "invoke":
            if proc in active:
                return None
            load = load_start <= timestamp <= load_end
            invocation = active[proc] = _Invocation(index, keys, ops, load)
            if not load:
                if appends:
                    return None
                continue

            starts.append(timestamp)
            if placements is not None and any(key not in placements for key in keys):
                # Validate the remaining outcomes before reporting missing metadata.
                missing_placement = True
                placements = coverage.placements = None
            touched.update(keys)
            writes += bool(appends)
            attempted.update(key for key, _ in appends)
            choices[len(ops) - len(appends)] += 1
            commands.update(kind for kind, _, _ in ops)
            repeated += len(ops) - len(appends) > len(keys)
            peak = max(peak, len(active))
            for key in keys:
                invocation.overlaps.update(active_by_key[key])
                active_by_key[key].add(proc)
            for peer in invocation.overlaps:
                active[peer].overlaps.add(proc)
            overlaps += len(invocation.overlaps)
            continue

        invocation = active.pop(proc, None)
        if invocation is None or not invocation.matches(outcome, ops):
            return None
        if not invocation.load:
            final_outcomes[outcome] += 1
            if outcome == "ok":
                final_keys.update(keys)
            continue

        outcomes[outcome] += 1
        success = outcome == "ok"
        for key in invocation.keys:
            active_by_key[key].remove(proc)
            if not active_by_key[key]:
                del active_by_key[key]
        for peer in invocation.overlaps:
            active[peer].overlaps.remove(proc)
        if outcome == "info":
            continue

        observed = Observation(invocation.index, index, outcome, ops)
        coverage.transaction(observed, error)
        # A long reader can overlap several consecutive writers on the same worker.
        # Compare completed operations once both outcomes are known.
        for peer in invocation.finished_peers:
            coverage.pair(peer, observed)
            if success and peer.outcome == "ok":
                ok_overlaps += 1
        for peer in invocation.overlaps:
            active[peer].finished_peers.append(observed)
        if not success:
            continue

        commits.append(timestamp)
        if placements is not None:
            locations = [placements[key] for key in keys]
            multiple_write_primaries += len({placements[key][1] for key, _ in appends}) > 1
            multiple_partitions += len({partition for partition, _ in locations}) > 1
            multiple_primaries += len({primary for _, primary in locations}) > 1

        for kind, key, value in ops:
            if kind != "r":
                continue
            tokens = value[1:-1].split()
            nonempty_reads += bool(tokens)
            max_list_size = max(max_list_size, len(tokens))
            previous = acknowledged.get(key, {})
            if previous and next(iter(previous.values())) < invocation.index:
                coverage.record("readsAfterCommit", [key], observed)
            observed_reads += any(previous.get(int(val), index) < invocation.index for val in tokens)
        for key, value in appends:
            acknowledged[key][value] = index

    if active:
        return None

    if missing_placement:
        raise ValueError("Missing key placement")

    commits.sort()
    starts.sort()
    gaps = sorted(end - start for start, end in zip(starts, starts[1:]))
    max_gap = max(end - start for start, end in zip(commits, commits[1:]))
    summary = {
        "starts": len(starts), "outcomes": dict(outcomes), "writeTransactions": writes,
        "longestWithoutCommitMs": max_gap // 1_000_000,
        "startGapNs": {"min": gaps[0], "p95": gaps[(len(gaps) - 1) * 95 // 100]} if gaps else {},
        "maxInFlight": peak, "choicesPerTransaction": dict(choices), "commands": dict(commands),
        "transactionsWithRepeatedKeys": repeated, "sameKeyOverlapPairs": overlaps,
        "successfulSameKeyOverlapPairs": ok_overlaps,
        "firstWriteAttempts": len(attempted), "firstWriteCommits": len(acknowledged),
        "nonemptyReads": nonempty_reads, "readsWithEarlierCommittedAppend": observed_reads,
        "maxListLength": max_list_size,
        "multiPartitionCommits": multiple_partitions, "multiPrimaryCommits": multiple_primaries,
        "multiWritePrimaryCommits": multiple_write_primaries,
        "touchedKeys": len(touched), "finalReadKeys": len(final_keys & touched),
        "finalReadOutcomes": dict(final_outcomes),
        "missingFinalReads": len(touched - final_keys),
    }
    summary["workloadCoverage"] = {"counts": dict(coverage.counts), "examples": coverage.examples}
    return summary

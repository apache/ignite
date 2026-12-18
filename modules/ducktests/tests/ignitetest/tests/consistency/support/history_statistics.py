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

from ignitetest.tests.consistency.support.workload_coverage import Observation, WorkloadCoverage, ratio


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


class WorkloadDiagnostics:
    """Collects the generator's choices and pacing only when requested."""

    def __init__(self):
        self.starts = []
        self.choices = Counter()
        self.commands = Counter(r=0, append=0)

    def record(self, timestamp, ops, choices):
        self.starts.append(timestamp)
        self.choices[choices] += 1
        self.commands.update(kind for kind, _, _ in ops)

    def report(self):
        starts = sorted(self.starts)
        gaps = sorted(end - start for start, end in zip(starts, starts[1:]))
        pacing = {}

        if gaps:
            pacing = {"min": gaps[0], "p95": gaps[(len(gaps) - 1) * 95 // 100]}

        return {
            "generator": {
                "choicesPerTransaction": dict(self.choices),
                "commands": dict(self.commands),
                "appendRatio": ratio(self.commands["append"], self.commands["r"]),
            },
            "startGapNs": pacing,
        }


def _operations(value, outcome):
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

    return ops


def history_statistics(lines, *, load_start, load_end, placements=None, diagnostics=False):
    """Measures overlap in publication order and timing from the recorded observations."""
    active, active_by_key = {}, defaultdict(set)
    commits = [load_start, load_end]
    acknowledged = defaultdict(dict)
    attempted, touched, final_keys = set(), set(), set()
    outcomes, final_outcomes = Counter(), Counter()
    starts = writes = repeated = peak = overlaps = ok_overlaps = 0
    multiple_partitions = multiple_primaries = multiple_write_primaries = 0
    committed_reads = observed_reads = nonempty_reads = max_list_size = 0
    coverage = WorkloadCoverage(placements)
    missing_placement = False
    details = WorkloadDiagnostics() if diagnostics else None

    for index, line in enumerate(lines):
        event = _EVENT.match(line)

        if not event:
            return None

        outcome, proc, value, error, timestamp = event.groups()
        timestamp = int(timestamp)
        ops = _operations(value, outcome)

        if ops is None:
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

            if placements is not None and any(key not in placements for key in keys):
                # Validate the remaining outcomes before reporting missing metadata.
                missing_placement = True
                placements = coverage.placements = None

            starts += 1
            touched.update(keys)
            writes += bool(appends)
            attempted.update(key for key, _ in appends)
            choices = len(ops) - len(appends)
            repeated += choices > len(keys)

            if details is not None:
                details.record(timestamp, ops, choices)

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
        for peer in invocation.finished_peers:
            coverage.pair(peer, observed)
            ok_overlaps += outcome == "ok" and peer.outcome == "ok"

        for peer in invocation.overlaps:
            active[peer].finished_peers.append(observed)

        if outcome != "ok":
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
            committed_reads += 1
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
    max_gap = max(end - start for start, end in zip(commits, commits[1:]))
    counts = coverage.counts
    prior_reads = counts["readsAfterCommit"]
    covered = len(final_keys & touched)
    successful = outcomes["ok"]
    summary = {
        "progress": {
            "starts": starts, "outcomes": dict(outcomes), "commits": successful,
            "commitRatio": ratio(successful, starts),
            "longestWithoutCommitMs": max_gap // 1_000_000,
        },
        "transactionMix": {
            "starts": starts, "writeTransactions": writes, "writerRatio": ratio(writes, starts),
            "transactionsWithRepeatedKeys": repeated, "repeatedKeyRatio": ratio(repeated, starts),
        },
        "readContent": {
            "committedReads": committed_reads, "nonemptyReads": nonempty_reads,
            "nonemptyReadRatio": ratio(nonempty_reads, committed_reads), "maxListLength": max_list_size,
        },
        "earlierCommitVisibility": {
            "readsAfterCommit": prior_reads, "readsWithEarlierCommittedAppend": observed_reads,
            "earlierCommitVisibilityRatio": ratio(observed_reads, prior_reads),
        },
        "writeCoverage": {
            "firstWriteAttempts": len(attempted), "firstWriteCommits": len(acknowledged),
            "writtenKeyRatio": ratio(len(acknowledged), len(attempted)),
        },
        "concurrency": {
            "maxInFlight": peak, "sameKeyOverlapPairs": overlaps, "successfulSameKeyOverlapPairs": ok_overlaps,
            "successfulOverlapRatio": ratio(ok_overlaps, overlaps),
        },
        "placement": {
            "commits": successful, "multiPartitionCommits": multiple_partitions,
            "multiPrimaryCommits": multiple_primaries, "multiWritePrimaryCommits": multiple_write_primaries,
            "multiPrimaryRatio": ratio(multiple_primaries, successful),
        },
        "finalReads": {
            "touchedKeys": len(touched), "finalReadKeys": covered, "missingFinalReads": len(touched) - covered,
            "finalReadRatio": ratio(covered, len(touched)), "finalReadOutcomes": dict(final_outcomes),
        },
        "workloadCoverage": coverage.report(),
    }

    if details is not None:
        summary["diagnostics"] = details.report()

    return summary

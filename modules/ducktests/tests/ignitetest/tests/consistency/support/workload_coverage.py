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

"""Counts opportunities to observe anomalies in the random workload."""


def ratio(count, total):
    """Distinguish no observations from a measured zero."""
    return count / total if total else None


class Observation:
    """Summarizes returned reads and attempted writes from one terminal event."""

    def __init__(self, invocation, index, outcome, operations):
        self.event = {"invoke": invocation, "outcome": index, "type": outcome}
        self.outcome = outcome
        self.first_reads = {}
        self.writes = {}
        self.repeated = set()
        self.multiple_appends = set()
        self.own_reads = set()

        for kind, key, value in operations:
            if kind == "append":
                if key in self.writes:
                    self.multiple_appends.add(key)

                self.writes[key] = value
            else:
                if key in self.writes:
                    self.own_reads.add(key)

                if key in self.first_reads:
                    self.repeated.add(key)
                else:
                    self.first_reads[key] = value

        self.read_only_keys = self.first_reads.keys() - self.writes.keys()


class WorkloadCoverage:
    """Counts each qualifying transaction or overlapping pair once per measure."""

    def __init__(self, placements):
        self.placements = placements
        self.counts = dict.fromkeys((
            "readOnly", "multiKeyReaders", "repeatedReaders", "multiKeyWriters", "readOwnWrites",
            "multipleAppends", "writerPairs", "multiKeyWriterPairs", "repeatReadPairs", "intermediateReadPairs",
            "crossReadPairs", "pairReads", "multiPrimaryPairReads", "allVisible", "noneVisible", "someVisible",
            "rollbacks", "failedWriters", "abortedWriteReadPairs", "readsAfterCommit"
        ), 0)
        self.examples = {}

    def record(self, name, keys, *transactions):
        self.counts[name] += 1

        if name not in self.examples:
            self.examples[name] = {"keys": sorted(keys)[:2], "transactions": [tx.event for tx in transactions]}

    def transaction(self, tx, error):
        if tx.outcome == "fail":
            # The client emits a fail without an exception only after rollback returns.
            if error is None:
                self.record("rollbacks", tx.first_reads.keys() | tx.writes.keys(), tx)

            if tx.writes:
                self.record("failedWriters", tx.writes, tx)

            return

        if not tx.writes:
            self.record("readOnly", tx.first_reads, tx)

            if len(tx.first_reads) >= 2:
                self.record("multiKeyReaders", tx.first_reads, tx)

            if tx.repeated:
                self.record("repeatedReaders", tx.repeated, tx)

        if len(tx.writes) >= 2:
            self.record("multiKeyWriters", tx.writes, tx)

        if tx.own_reads:
            self.record("readOwnWrites", tx.own_reads, tx)

        if tx.multiple_appends:
            self.record("multipleAppends", tx.multiple_appends, tx)

    def pair(self, first, second):
        """The two outcomes can arrive in either order."""
        if first.outcome == "fail" or second.outcome == "fail":
            failed, peer = (first, second) if first.outcome == "fail" else (second, first)
            keys = peer.read_only_keys.intersection(failed.writes)

            if peer.outcome == "ok" and keys:
                self.record("abortedWriteReadPairs", keys, failed, peer)

            return

        shared = first.writes.keys() & second.writes.keys()

        if shared:
            self.record("writerPairs", shared, first, second)

            if len(shared) >= 2:
                self.record("multiKeyWriterPairs", shared, first, second)
        elif first.writes and second.writes:
            left = first.read_only_keys.intersection(second.writes)
            right = second.read_only_keys.intersection(first.writes)

            if left and right:
                self.record("crossReadPairs", [min(left), min(right)], first, second)

        intermediate = ((first.multiple_appends & second.read_only_keys) |
                        (second.multiple_appends & first.read_only_keys))

        if intermediate:
            self.record("intermediateReadPairs", intermediate, first, second)

        if bool(first.writes) != bool(second.writes):
            writer, reader = (first, second) if first.writes else (second, first)
            self._reader_pair(writer, reader)

    def _reader_pair(self, writer, reader):
        repeated = reader.repeated.intersection(writer.writes)

        if repeated:
            self.record("repeatReadPairs", repeated, writer, reader)

        keys = reader.read_only_keys.intersection(writer.writes)

        if len(keys) < 2:
            return

        self.record("pairReads", keys, writer, reader)

        if self.placements is not None:
            owners = {self.placements[key][1]: key for key in keys}

            if len(owners) > 1:
                self.record("multiPrimaryPairReads", owners.values(), writer, reader)

        seen = {key for key in keys if writer.writes[key] in reader.first_reads[key][1:-1].split()}

        if seen == keys:
            self.record("allVisible", keys, writer, reader)
        elif not seen:
            self.record("noneVisible", keys, writer, reader)
        else:
            self.record("someVisible", [min(seen), min(keys - seen)], writer, reader)

    def report(self):
        """Group observations by the question each set of transactions can answer."""
        counts = self.counts
        pairs = counts["pairReads"]

        return {
            "readers": {
                "readOnly": counts["readOnly"], "multiKeyReaders": counts["multiKeyReaders"],
                "repeatedReaders": counts["repeatedReaders"],
                "multiKeyReaderRatio": ratio(counts["multiKeyReaders"], counts["readOnly"]),
            },
            "writers": {
                "multiKeyWriters": counts["multiKeyWriters"], "readOwnWrites": counts["readOwnWrites"],
                "multipleAppends": counts["multipleAppends"],
            },
            "competingWrites": {
                "writerPairs": counts["writerPairs"], "multiKeyWriterPairs": counts["multiKeyWriterPairs"],
                "multiKeyWriterPairRatio": ratio(counts["multiKeyWriterPairs"], counts["writerPairs"]),
            },
            "visibility": {
                "pairReads": pairs, "multiPrimaryPairReads": counts["multiPrimaryPairReads"],
                "multiPrimaryPairRatio": ratio(counts["multiPrimaryPairReads"], pairs),
                "allVisible": counts["allVisible"], "noneVisible": counts["noneVisible"],
                "someVisible": counts["someVisible"],
            },
            "otherOverlaps": {
                "repeatReadPairs": counts["repeatReadPairs"], "intermediateReadPairs": counts["intermediateReadPairs"],
                "crossReadPairs": counts["crossReadPairs"],
            },
            "aborts": {
                "rollbacks": counts["rollbacks"], "failedWriters": counts["failedWriters"],
                "abortedWriteReadPairs": counts["abortedWriteReadPairs"],
            },
            "examples": self.examples,
        }

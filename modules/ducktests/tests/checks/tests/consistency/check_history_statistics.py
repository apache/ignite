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

"""Checks the workload report against a known history."""

from ignitetest.tests.consistency.support.history_statistics import history_statistics


def event(kind, proc, ms, ops="[:r 1 nil]"):
    """Formats one line in the recorder's EDN format."""
    return f"{{:type :{kind}, :process {proc}, :f :txn, :value [{ops}], :time {ms * 1_000_000}}}"


def check_counts_writes_and_measures_successful_commit_gaps():
    """Only writes count toward the write total and only successful commits end a gap."""
    append = "[:r 1 nil] [:append 1 1]"
    done = append.replace("nil", "[]")
    lines = [event("invoke", 1, 1, append), event("invoke", 2, 4, append),
             event("fail", 2, 6, done), event("invoke", 3, 10, append), event("info", 3, 11, done),
             event("ok", 1, 12, done), event("invoke", 4, 17, append), event("ok", 4, 18, done),
             event("invoke", 5, 19), event("ok", 5, 20, "[:r 1 []]")]
    res = history_statistics(lines, load_start=1_000_000, load_end=22_000_000)
    assert res["writeTransactions"] == 4
    assert res["longestWithoutCommitMs"] == 11


def check_observed_overlap_placement_and_final_reads():
    first = "[:r 1 nil] [:append 1 1]"
    same_primary = "[:r 1 nil] [:r 2 nil] [:append 2 1]"
    across_primaries = "[:r 1 nil] [:append 1 2] [:r 1 nil] [:r 3 nil] [:append 3 1]"
    failed_first = "[:r 4 nil] [:append 4 1]"
    lines = [event("invoke", 0, 1, first), event("ok", 0, 2, first.replace("nil", "[]")),
             event("invoke", 1, 3, same_primary), event("invoke", 2, 4, across_primaries),
             event("ok", 1, 5, "[:r 1 [1]] [:r 2 []] [:append 2 1]"),
             event("ok", 2, 6, "[:r 1 [1]] [:append 1 2] [:r 1 [1 2]] [:r 3 []] [:append 3 1]"),
             event("invoke", 3, 7, failed_first), event("fail", 3, 8, failed_first.replace("nil", "[]")),
             event("invoke", 8, 11, "[:r 1 nil] [:r 2 nil] [:r 3 nil]"),
             event("ok", 8, 12, "[:r 1 [1 2]] [:r 2 [1]] [:r 3 [1]]")]
    placements = {1: (1, "A"), 2: (2, "A"), 3: (3, "B"), 4: (1, "A")}

    res = history_statistics(lines, load_start=0, load_end=10_000_000, placements=placements)

    assert res["starts"] == 4 and res["outcomes"] == {"ok": 3, "fail": 1}
    assert res["transactionsWithRepeatedKeys"] == 1
    assert res["sameKeyOverlapPairs"] == res["successfulSameKeyOverlapPairs"] == 1
    assert res["readsWithEarlierCommittedAppend"] == 3
    assert res["firstWriteAttempts"] == 4 and res["firstWriteCommits"] == 3
    assert res["multiPartitionCommits"] == 2
    assert res["multiPrimaryCommits"] == res["multiWritePrimaryCommits"] == 1
    assert res["finalReadOutcomes"] == {"ok": 1}
    assert res["touchedKeys"] == 4 and res["finalReadKeys"] == 3 and res["missingFinalReads"] == 1


def check_failed_prefix_releases_every_planned_key_and_allows_final_read_retry():
    plan = "[:r 1 nil] [:append 1 7] [:r 2 nil]"
    lines = [event("invoke", 0, 1, plan), event("fail", 0, 2, "[:r 1 []]"),
             event("invoke", 1, 3, "[:r 2 nil]"), event("fail", 1, 4, ""),
             event("invoke", 2, 6), event("fail", 2, 7, ""),
             event("invoke", 3, 8), event("ok", 3, 9, "[:r 1 []]")]
    stats = history_statistics(lines, load_start=0, load_end=5_000_000)
    assert stats["starts"] == 2 and stats["sameKeyOverlapPairs"] == 0
    assert stats["writeTransactions"] == 1 and stats["touchedKeys"] == 2
    assert stats["finalReadOutcomes"] == {"fail": 1, "ok": 1}
    assert stats["missingFinalReads"] == 1


def check_final_transactions_cannot_append():
    for plan in ("[:append 1 2]", "[:r 1 nil] [:append 1 2]"):
        lines = [event("invoke", 0, 1), event("ok", 0, 2, "[:r 1 []]"),
                 event("invoke", 1, 4, plan), event("ok", 1, 5, plan.replace("nil", "[]"))]
        assert history_statistics(lines, load_start=0, load_end=3_000_000) is None


def check_only_failed_outcomes_may_omit_a_suffix():
    invocation = event("invoke", 0, 1, "[:r 1 nil] [:append 1 7] [:r 2 nil]")
    for kind, ops in (("ok", "[:r 1 []] [:r 2 []]"), ("info", ""), ("fail", "[:r 2 []]"),
                      ("fail", "[:r 1 []] [:append 1 8]")):
        assert history_statistics([invocation, event(kind, 0, 2, ops)], load_start=0, load_end=5_000_000) is None


def check_truncated_history_has_no_statistics():
    assert history_statistics([event("invoke", 1, 1), "{:type :ok"],
                              load_start=0, load_end=20_000_000) is None


def check_delayed_reader_observes_two_writers():
    reader = "[:r 1 nil] [:r 2 nil]"
    first = "[:append 1 1] [:append 2 1]"
    second = "[:append 1 2] [:append 2 2]"
    lines = [event("invoke", 1, 0, reader), event("invoke", 2, 1, first), event("ok", 2, 2, first),
             event("invoke", 2, 3, second), event("ok", 2, 4, second), event("ok", 1, 5, "[:r 1 [1]] [:r 2 [1]]")]
    placements = {1: (1, "A"), 2: (2, "B")}
    coverage = history_statistics(lines, load_start=0, load_end=6_000_000, placements=placements)["workloadCoverage"]
    counts = coverage["counts"]
    assert counts["pairReads"] == counts["multiPrimaryPairReads"] == 2
    assert counts["allVisible"] == counts["noneVisible"] == 1
    assert counts["someVisible"] == counts["writerPairs"] == 0
    assert coverage["examples"]["allVisible"]["keys"] == [1, 2]
    assert coverage["examples"]["noneVisible"]["transactions"] == [
        {"invoke": 3, "outcome": 4, "type": "ok"}, {"invoke": 0, "outcome": 5, "type": "ok"}]
    lines[-1] = event("fail", 1, 5, "")
    assert history_statistics(lines, load_start=0, load_end=6_000_000)["workloadCoverage"]["counts"]["pairReads"] == 0


def check_reader_finishes_first_and_uses_first_list_and_last_append():
    writer = "[:append 1 1] [:r 2 nil] [:append 1 2] [:append 2 1] [:r 1 nil]"
    reader = "[:r 1 nil] [:r 2 nil] [:r 1 nil]"
    lines = [event("invoke", 1, 0, writer), event("invoke", 2, 1, reader),
             event("ok", 2, 2, "[:r 1 [1]] [:r 2 [1]] [:r 1 [1 2]]"),
             event("ok", 1, 3, writer.replace("nil", "[]"))]
    stats = history_statistics(lines, load_start=0, load_end=4_000_000, placements={1: (1, "A"), 2: (2, "A")})
    counts = stats["workloadCoverage"]["counts"]
    assert counts["pairReads"] == counts["someVisible"] == counts["repeatReadPairs"] == 1
    assert counts["multiPrimaryPairReads"] == 0
    assert counts["intermediateReadPairs"] == counts["readOwnWrites"] == 1


def check_cross_reads_and_shared_writes_count_each_pair_once():
    plans = ["[:r 1 nil] [:append 2 1]", "[:r 2 nil] [:append 1 1]",
             "[:append 1 2] [:append 2 2]", "[:append 1 3] [:append 2 3]"]
    lines = [event("invoke", i, i, plan) for i, plan in enumerate(plans)]
    lines.extend(event("ok", i, i + 4, plan.replace("nil", "[]")) for i, plan in enumerate(plans))
    lines.extend([event("invoke", 0, 9), event("ok", 0, 10, "[:r 1 []]")])
    stats = history_statistics(lines, load_start=0, load_end=11_000_000)
    counts = stats["workloadCoverage"]["counts"]
    assert counts["crossReadPairs"] == counts["multiKeyWriterPairs"] == 1
    assert counts["writerPairs"] == 5
    assert counts["readsAfterCommit"] == 1
    assert stats["readsWithEarlierCommittedAppend"] == 0


def check_abort_counts_exclude_unissued_writes_and_unknown_outcomes():
    plan = "[:append 1 1] [:append 2 1]"
    error = event("fail", 2, 2, "[:append 1 1]").replace(", :time", ', :error "CacheException @op", :time')
    lines = [event("invoke", 1, 0, "[:r 2 nil]"), event("invoke", 2, 1, plan), error,
             event("invoke", 2, 3, plan), event("info", 2, 4, plan), event("invoke", 3, 5, plan),
             event("fail", 3, 6, plan), event("ok", 1, 7, "[:r 2 []]")]
    counts = history_statistics(lines, load_start=0, load_end=8_000_000)["workloadCoverage"]["counts"]
    assert counts["failedWriters"] == 2
    assert counts["rollbacks"] == counts["abortedWriteReadPairs"] == 1


def check_malformed_evidence_is_not_empty_coverage():
    for value in ("[:r 1 []] [:bogus 2 1]", "[:r 1 nil]"):
        lines = [event("invoke", 1, 0), event("ok", 1, 1, value)]
        assert history_statistics(lines, load_start=0, load_end=2_000_000) is None

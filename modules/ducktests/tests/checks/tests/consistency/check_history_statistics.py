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
    lines = [event("invoke", 1, 1, append), event("invoke", 2, 4, append),
             event("fail", 2, 6, append), event("invoke", 3, 10, append), event("info", 3, 11, append),
             event("ok", 1, 12, append), event("invoke", 4, 17, append), event("ok", 4, 18, append),
             event("invoke", 5, 19), event("ok", 5, 20)]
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
             event("invoke", 3, 7, failed_first), event("fail", 3, 8, failed_first),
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


def check_only_failed_outcomes_may_omit_a_suffix():
    invocation = event("invoke", 0, 1, "[:r 1 nil] [:append 1 7] [:r 2 nil]")
    for kind, ops in (("ok", "[:r 1 []] [:r 2 []]"), ("info", ""), ("fail", "[:r 2 []]"),
                      ("fail", "[:r 1 []] [:append 1 8]")):
        assert history_statistics([invocation, event(kind, 0, 2, ops)], load_start=0, load_end=5_000_000) is None


def check_truncated_history_has_no_statistics():
    assert history_statistics([event("invoke", 1, 1), "{:type :ok"],
                              load_start=0, load_end=20_000_000) is None


def check_directed_observations_and_profile_witnesses_use_the_same_journal():
    planned = "[:r 1 nil] [:append 1 1] [:r 1 nil]"
    observed = "[:r 1 []] [:append 1 1] [:r 1 [1]]"
    directed = 1_000_000_000
    lines = [event("invoke", 1, 1, planned), event("ok", 1, 2, observed),
             event("invoke", directed, 11, planned.replace(" 1 ", " 2 ")),
             event("ok", directed, 12, observed.replace(" 1 ", " 2 ")),
             event("invoke", 3, 21, "[:r 1 nil] [:r 2 nil]"), event("ok", 3, 22, "[:r 1 [1]] [:r 2 [1]]")]
    summary = history_statistics(lines, load_start=0, load_end=10_000_000,
                                 scenarios={"read_own_write": {"writer": {"process": directed}}})

    assert summary["starts"] == 1
    assert summary["finalReadOutcomes"] == {"ok": 1}
    assert summary["touchedKeys"] == summary["finalReadKeys"] == 2
    coverage = summary["scenarioCoverage"]["read_own_write"]
    assert coverage["count"] == 2
    scenario, profile = coverage["witnesses"]
    assert scenario["writer"]["outcomeIndex"] == 3
    assert profile["profile"]["outcomeIndex"] == 1


def check_missing_scenario_metadata_cannot_turn_reads_into_final_reads():
    proc = 1_000_000_000
    lines = [event("invoke", proc, 11), event("ok", proc, 12, "[:r 1 []]")]
    summary = history_statistics(lines, load_start=0, load_end=10_000_000, scenarios={})

    assert summary["touchedKeys"] == summary["missingFinalReads"] == 1
    assert not summary["finalReadOutcomes"]
    assert summary["scenarioCoverage"]["read_own_write"]["count"] == 0

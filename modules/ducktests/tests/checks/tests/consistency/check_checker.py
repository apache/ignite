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

"""
Checks how the consistency checker's output maps to a verdict.
"""

from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from ducktape.cluster.remoteaccount import RemoteCommandError
from paramiko import SSHException
from ignitetest.services.utils.elle.checker import (
    ElleChecker, FAIL, INCOMPLETE, NO_VERDICT, PASS, Issue, history_verdict, mode_verdict)
from ignitetest.tests.consistency import checker_self_test
from ignitetest.tests.consistency.support.verdict import run_verdict

SERIALIZABLE_PASS = "CHECKER serializable valid=true anomalies=[] ms=4900"

STRICT_PASS = "CHECKER strict valid=true anomalies=[] ms=6800"


def verdict(outputs):
    return history_verdict({mode: mode_verdict(mode, lines) for mode, lines in outputs.items()})


def check_both_modes_pass():
    """Both modes valid: PASS."""
    res = verdict({"serializable": ["RC=0", SERIALIZABLE_PASS], "strict": ["RC=0", STRICT_PASS]})

    assert res.status == PASS
    assert res.reason == ""
    assert res.anomalies == frozenset()


def check_anomalies_fail_with_names():
    """An anomaly in either mode fails the run and is named."""
    res = verdict({
        "serializable": ["RC=0", "CHECKER serializable valid=false anomalies=[:G1a :lost-update] ms=120"],
        "strict": ["RC=0", "CHECKER strict valid=false anomalies=[:G-single-item-realtime :G1a] ms=200"]})

    assert res.status == FAIL
    assert res.reason == "serializable: [:G1a :lost-update]; strict: [:G-single-item-realtime :G1a]"
    assert res.anomalies == {"G1a", "lost-update", "G-single-item-realtime"}


def check_out_of_memory():
    """An out-of-memory exit keeps the reason for the missing verdict."""
    res = verdict({"serializable": ["RC=3"], "strict": ["RC=3"]})

    assert res.status == NO_VERDICT
    assert [issue.category for issue in res.issues] == ["CHECKER_OOM", "CHECKER_OOM"]
    assert res.reason == "serializable: out of memory (exit 3); strict: out of memory (exit 3)"


def check_strict_unfinished_leaves_fail():
    """The strict mode timing out leaves the serializable mode's FAIL standing."""
    res = verdict({
        "serializable": ["RC=0", "CHECKER serializable valid=false anomalies=[:G2-item] ms=90"],
        "strict": ["RC=124"]})

    assert res.status == FAIL
    assert [(issue.status, issue.category) for issue in res.issues] == [
        (FAIL, "SERIALIZABILITY"), (NO_VERDICT, "CHECKER_TIMEOUT")]

    assert res.reason == "serializable: [:G2-item]; strict: timed out (exit 124)"


def check_strict_failure_keeps_model_and_anomaly():
    """The reason identifies the strict model and its finding."""
    res = verdict({"serializable": [SERIALIZABLE_PASS],
                   "strict": ["CHECKER strict valid=false anomalies=[:G-single-item-realtime]"]})

    assert res.status == FAIL
    assert res.issues[0].category == "STRICT_SERIALIZABILITY"
    assert res.reason == "strict: [:G-single-item-realtime]"


def check_strict_unfinished_on_clean_history():
    """A timeout with a complete history gives the checker its own status."""
    res = verdict({"serializable": ["RC=0", SERIALIZABLE_PASS], "strict": ["RC=124"]})

    assert res.status == NO_VERDICT
    assert res.reason == "strict: timed out (exit 124)"


def check_orderly_shutdown_with_missing_outcome():
    """An open invocation after orderly shutdown makes the history incomplete."""
    res = verdict({"serializable": ["CHECKER serializable missing_outcomes=1"], "strict": ["RC=124"]})

    assert res.status == INCOMPLETE
    assert "1 invocation(s) missing an outcome" in res.reason
    assert "timed out" in res.reason
    assert run_verdict(res, [Issue(FAIL, "REPLICA_CONFLICT", "replica conflict")]).status == FAIL


def check_unknown_verdict():
    """Elle's unknown verdict is distinct from missing run evidence."""
    res = verdict({
        "serializable": ["RC=0", "CHECKER serializable valid=:unknown anomalies=[:empty-transaction-graph] ms=10"],
        "strict": ["RC=0", "CHECKER strict valid=:unknown anomalies=[:empty-transaction-graph] ms=10"]})

    assert res.status == NO_VERDICT
    assert res.issues[0].category == "CHECKER_UNKNOWN"
    assert res.reason == ("serializable: no verdict [:empty-transaction-graph]; "
                          "strict: no verdict [:empty-transaction-graph]")

    assert res.anomalies == {"empty-transaction-graph"}


def check_error_line():
    """The checker's failure keeps the original diagnostic."""
    error = 'error="java.lang.RuntimeException: EOF while reading, starting at line 6"'

    res = verdict({"serializable": ["RC=0", f"CHECKER serializable {error}"],
                   "strict": ["RC=0", f"CHECKER strict {error}"]})

    assert res.status == NO_VERDICT
    assert res.issues[0].category == "CHECKER_ERROR"
    assert res.reason == ('serializable: "java.lang.RuntimeException: EOF while reading, starting at line 6"; '
                          'strict: "java.lang.RuntimeException: EOF while reading, starting at line 6"')


def check_run_evidence_and_verdict_priority():
    """A finding only fails a run when the evidence it uses is available."""
    finding = verdict({"serializable": ["CHECKER serializable valid=false anomalies=[:G1a]"], "strict": ["RC=124"]})

    assert run_verdict(finding, [Issue(INCOMPLETE, "FINAL_READS", "missing final read")]).status == FAIL

    invalid_history = run_verdict(finding, history_write_error=True)

    assert invalid_history.status == INCOMPLETE
    assert "history write error" in invalid_history.reason
    assert not invalid_history.anomalies
    assert invalid_history.issues[1].reason == "unusable history: serializable: [:G1a]"
    assert [i.category for i in invalid_history.issues] == ["HISTORY_RECORDING", "SERIALIZABILITY", "CHECKER_TIMEOUT"]
    assert run_verdict(finding, [Issue(FAIL, "REPLICA_CONFLICT", "replica conflict")],
                       history_write_error=True).status == FAIL

    timeout = verdict({"serializable": [SERIALIZABLE_PASS], "strict": ["RC=124"]})
    res = run_verdict(timeout, [Issue(INCOMPLETE, "FINAL_READS", "missing final read")])

    assert res.status == INCOMPLETE
    assert "missing final read" in res.reason
    assert "timed out" in res.reason
    assert run_verdict(timeout).status == NO_VERDICT


@pytest.mark.parametrize("stage,error", [
    ("mkdirs", RemoteCommandError("client", "mkdir -p", 1, "Permission denied")),
    ("copy_to", PermissionError("Permission denied"))])
def check_checker_setup_failure_preserves_replica_conflict(stage, error):
    """Checker preparation can fail after the replica comparison found a conflict."""
    account = Mock()
    getattr(account, stage).side_effect = error

    checked = ElleChecker({}).check(SimpleNamespace(account=account), "/tmp/history.edn", "/tmp/logs")

    assert checked.status == NO_VERDICT
    assert "Permission denied" in checked.reason
    account.ssh_capture.assert_not_called()
    combined = run_verdict(checked, [Issue(FAIL, "REPLICA_CONFLICT", "replica conflict")])

    assert combined.status == FAIL
    assert [issue.category for issue in combined.issues] == ["REPLICA_CONFLICT", "CHECKER_SETUP"]
    assert "replica conflict" in combined.reason
    assert "Permission denied" in combined.reason


@pytest.mark.parametrize("error,reason", [(SSHException("channel closed"), "channel closed"), (EOFError(), "EOFError")])
def check_checker_connection_failure_preserves_completed_mode(error, reason):
    """Losing the connection for the second mode preserves a finding from the first."""
    account = Mock()
    account.ssh_capture.side_effect = [
        ["CHECKER serializable valid=false anomalies=[:G1a]"], error]

    checked = ElleChecker({}).check(SimpleNamespace(account=account), "/tmp/history.edn", "/tmp/logs")

    assert checked.status == FAIL
    assert checked.anomalies == {"G1a"}
    assert f"strict: {reason}" in checked.reason


def check_self_test_collects_diagnostics_before_freeing_node(tmp_path):
    """Keep the original diagnostic even if a witness assertion fails."""
    ctx = Mock(test_index=1)
    ctx.results_dir.return_value = str(tmp_path)
    node = Mock()
    ctx.cluster.alloc.return_value = [node]
    work = "/tmp/consistency-self-test.12345678"
    node.account.ssh_output.return_value = f"{work}\n".encode()
    scenario = Mock(test_context=ctx)
    scenario._check_histories.side_effect = AssertionError("missing witness")
    calls = Mock()
    calls.attach_mock(node.account.copy_from, "copy")
    calls.attach_mock(node.account.remove, "remove")
    calls.attach_mock(ctx.cluster.free, "free")

    with pytest.raises(AssertionError, match="missing witness"):
        checker_self_test.CheckerSelfTest.test_checker_self_test(scenario)

    scenario._check_histories.assert_called_once_with(node, work)

    assert calls.mock_calls == [
        call.copy(work, str(tmp_path / "checker-self-test")),
        call.remove(work),
        call.free(node),
    ]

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

"""Checks workload readiness and completion on a stable cluster."""

from types import MethodType, SimpleNamespace
from unittest.mock import Mock, call

import pytest

from ducktape.cluster.remoteaccount import RemoteCommandError
from ducktape.errors import TimeoutError
from ducktape.utils import util

from ignitetest.services.ignite_app import IgniteApplicationService
from ignitetest.services.ignite_execution_exception import IgniteExecutionException
from ignitetest.services.utils.elle.checker import FAIL, PASS, Verdict
from ignitetest.tests.consistency import transaction_consistency_test as baseline


@pytest.mark.parametrize("completion", [None, TimeoutError("load window ended")])
def check_load_finishes_before_replica_and_history_checks(monkeypatch, completion):
    calls = Mock()
    app, servers, replicas = calls.app, calls.servers, calls.replicas
    app.APP_FINISH_EVT_MSG = "finished"
    app.APP_BROKEN_EVT_MSG = "broken"
    app.await_event.side_effect = completion
    monkeypatch.setattr(baseline, "IgniteService", Mock(return_value=servers))
    monkeypatch.setattr(baseline, "verify_replicas", calls.verify_replicas)
    calls.verify_replicas.return_value = replicas
    checker = Mock()
    monkeypatch.setattr(baseline, "ElleChecker", Mock(return_value=checker))
    scenario = SimpleNamespace(test_context=Mock(), _load_settings=lambda: (5, 4000, 0),
                               _start_load=calls.start_load, _await_first_invocation=calls.await_history,
                               _stop_load=baseline.TransactionConsistencyTest._stop_load, _check_run=calls.check_run)
    calls.start_load.return_value = app

    baseline.TransactionConsistencyTest.test_serializable_transactions(scenario, "dev")

    expected_stop = call.app.stop() if completion else call.app.await_stopped()

    assert calls.mock_calls == [
        call.servers.start(),
        call.start_load(servers, 4000, 0),
        call.await_history(app),
        call.app.await_event(r"finished\|broken", 5, from_the_beginning=True, backoff_sec=.5),
        expected_stop,
        call.verify_replicas(servers),
        call.check_run(app, servers, replicas, checker),
    ]


def check_short_duration_stops_before_later_budget(monkeypatch):
    app = Mock()
    app.APP_FINISH_EVT_MSG, app.APP_BROKEN_EVT_MSG = "finished", "broken"
    elapsed = 0

    def advance(delay):
        nonlocal elapsed
        elapsed += delay

    clock = SimpleNamespace(time=lambda: elapsed, sleep=advance)
    monkeypatch.setattr(util, "time", clock)
    monkeypatch.setattr(baseline, "sleep", advance)
    app.params = {"historyPath": "history.edn"}
    app.nodes = [Mock()]
    app.nodes[0].account.ssh.return_value = 0
    app.startup_timeout_sec = 10

    def poll(_events, timeout, *, backoff_sec, **kwargs):
        util.wait_until(lambda: elapsed >= .18, timeout_sec=timeout, backoff_sec=backoff_sec)

    app.await_event.side_effect = poll
    monkeypatch.setattr(baseline, "IgniteService", Mock())
    monkeypatch.setattr(baseline, "verify_replicas", Mock())
    monkeypatch.setattr(baseline, "ElleChecker", Mock())
    scenario = SimpleNamespace(test_context=Mock(), _load_settings=lambda: (.125, 100, 50),
                               _start_load=Mock(return_value=app),
                               _await_first_invocation=baseline.TransactionConsistencyTest._await_first_invocation,
                               _stop_load=Mock(), _check_run=Mock())
    baseline.TransactionConsistencyTest.test_serializable_transactions(scenario, "dev")
    scenario._stop_load.assert_called_once_with(app)

    assert .125 <= elapsed < .15


@pytest.mark.parametrize("gap", ["file", "key", "report", "timing", "start"])
@pytest.mark.parametrize("malformed", [True, False])
def check_report_gaps_do_not_change_journal_validity(monkeypatch, gap, malformed):
    node, app, checker = Mock(), Mock(), Mock()
    app.nodes = [node]
    app.params = {"historyPath": "history.edn", "placementPath": "placement.txt"}
    checker.mode_results = {}
    checker.check.return_value = Verdict.problem(
        FAIL, "SERIALIZABILITY", "serializable: lost-update", frozenset({"lost-update"}))
    monkeypatch.setattr(baseline, "collect_events", lambda *_: ([], []))

    def capture(command):
        if command.endswith("placement.txt"):
            if gap == "file":
                raise OSError("no placement file")

            return ["42"] if gap == "key" else ["42", "1 0 primary"]

        if gap == "start":
            plan = "[:append 1 1]" if malformed else "[:r 1 nil]"

            return ["{:type :invoke, :process 0, :f :txn, :value [%s], :time 4}" % plan,
                    "{:type :ok, :process 0, :f :txn, :value [%s], :time 5}" % plan.replace("nil", "[]")]
        key = 2 if malformed else 1

        return ["{:type :invoke, :process 0, :f :txn, :value [[:r 1 nil]], :time 1}",
                "{:type :ok, :process 0, :f :txn, :value [[:r %d []]], :time 2}" % key]

    def result(name):
        if (gap, name) in (("report", "ok"), ("timing", "loadEndNanos"), ("start", "loadStartNanos")):
            raise AssertionError("missing field")

        return {"errors": "{}", "historyWriteError": "false", "unreadKeys": "[]",
                "loadServers": "3", "loadEndNanos": "3"}.get(name, "0")

    node.account.ssh_capture.side_effect = capture
    app.extract_result.side_effect = result
    scenario = SimpleNamespace(test_context=Mock(globals={}), logger=Mock(),
                               _history_statistics=baseline.TransactionConsistencyTest._history_statistics)
    expected = "INCOMPLETE: .*malformed workload history" if malformed else "FAIL: .*lost-update"

    with pytest.raises(AssertionError, match=expected):
        baseline.TransactionConsistencyTest._check_run(scenario, app, Mock(), Verdict(PASS), checker)

    assert checker.check.called != malformed


@pytest.mark.parametrize("problem", [None, "shutdown", "report", "coverage", "coverage-and-finding",
                                     "malformed", "placement", "truncated", "chain", "partial-chain", "eof",
                                     "missing-server", "missing-server-and-conflict", "diagnostics"])
def check_shutdown_events_do_not_change_load_verdict(monkeypatch, problem):
    app, servers = Mock(), Mock()
    app.params = {"historyPath": "/tmp/logs/history.edn"}
    app.log_dir = "/tmp/logs"
    app.nodes = [Mock()]
    app.APP_FINISH_EVT_MSG = "finished"
    app.APP_BROKEN_EVT_MSG = "broken"
    results = {"errors": "{}", "historyWriteError": "false", "unreadKeys": "[]", "budgetHit": "true"}
    results["loadServers"] = "2" if problem in ("missing-server", "missing-server-and-conflict") else "3"
    app.nodes[0].log_file = "/tmp/logs/ignite.log"

    def missing_log(command, allow_fail=False, combine_stderr=True):
        if problem in ("chain", "partial-chain"):
            marker = "errors->{CacheException <- ClusterTopologyException @op=1}<-"

            yield marker if problem == "chain" else marker[:-2]

            return

        if problem == "truncated":
            yield "ok->12"

            return

        message = "grep: /tmp/logs/ignite.log: No such file or directory"

        if combine_stderr:
            yield message

        if not allow_fail:
            raise RemoteCommandError("client", command, 2, message)

    app.nodes[0].account.ssh_capture.side_effect = missing_log
    app.extract_results = MethodType(IgniteApplicationService.extract_results, app)

    def extract_result(name):
        if problem == "eof" and name == "ok":
            raise EOFError()

        if problem in ("chain", "partial-chain") and name == "errors":
            return IgniteApplicationService.extract_result(app, name)

        if problem in ("report", "truncated") and name == "ok":
            return IgniteApplicationService.extract_result(app, name)

        return results.get(name, "0")

    app.extract_result.side_effect = extract_result

    def collect_events(*args):
        loss = baseline.Issue(baseline.INCOMPLETE, "CLUSTER_STATE", "lost partitions")

        return [loss] if servers.stop.called else [], []

    replicas = (Verdict.problem(FAIL, "REPLICA_CONFLICT", "conflicting replicas")
                if problem in ("shutdown", "report", "truncated", "eof", "missing-server-and-conflict")
                else Verdict(PASS))

    if problem == "shutdown":
        servers.stop.side_effect = Exception(["remote worker lost its SSH connection"])

    monkeypatch.setattr(baseline, "IgniteService", Mock(return_value=servers))
    monkeypatch.setattr(baseline, "verify_replicas", Mock(return_value=replicas))
    monkeypatch.setattr(baseline, "collect_events", collect_events)
    checker = Mock()
    checker.check.return_value = Verdict(PASS)

    if problem in ("coverage-and-finding", "placement"):
        checker.check.return_value = Verdict.problem(
            FAIL, "SERIALIZABILITY", "serializable: lost-update", frozenset({"lost-update"}))

    checker.mode_results = {}
    monkeypatch.setattr(baseline, "ElleChecker", Mock(return_value=checker))
    missing = int(problem in ("coverage", "coverage-and-finding"))
    scenario = SimpleNamespace(test_context=Mock(globals={}), logger=Mock(),
                               _load_settings=lambda: (5, 4000, 1), _start_load=Mock(return_value=app),
                               _await_first_invocation=Mock(), _history_statistics=Mock(return_value={
                                   "finalReads": {"missingFinalReads": missing},
                                   "workloadCoverage": {"competingWrites": {"writerPairs": 0}}}))

    if problem == "diagnostics":
        scenario.test_context.globals = {"consistency": {"diagnostics": True}}
        results.update(historyQueueWaits="2", historyQueueWaitNanos="300")
        scenario._history_statistics.return_value["diagnostics"] = {"startGapNs": {}}

    if problem == "malformed":
        scenario._history_statistics.return_value = None

    if problem == "placement":
        scenario._history_statistics.side_effect = ValueError("Missing key placement")

    scenario.test_context.after.side_effect = lambda result: result
    scenario._check_run = MethodType(baseline.TransactionConsistencyTest._check_run, scenario)

    expected_error = {
        "malformed": "INCOMPLETE: malformed workload history",
        "placement": "FAIL: .*Missing key placement.*lost-update",
        "shutdown": "FAIL: conflicting replicas",
        "eof": "FAIL: conflicting replicas.*could not read workload result ok",
        "missing-server": "INCOMPLETE: .*2 of 3",
        "missing-server-and-conflict": "FAIL: conflicting replicas.*2 of 3",
        "report": "FAIL: conflicting replicas",
        "partial-chain": "INCOMPLETE: could not read workload result errors",
        "truncated": "FAIL: conflicting replicas.*could not read workload result ok",
        "coverage": "INCOMPLETE: no successful final read",
        "coverage-and-finding": "FAIL: no successful final read.*lost-update",
    }.get(problem)

    if expected_error:
        with pytest.raises(AssertionError, match=expected_error):
            baseline.TransactionConsistencyTest.test_serializable_transactions(scenario, "dev")
    else:
        result = baseline.TransactionConsistencyTest.test_serializable_transactions(scenario, "dev")

        assert result["verdict"] == PASS
        assert not result["issues"]
        assert result["stopReason"] == "budget"

        if problem == "diagnostics":
            assert result["diagnostics"] == {
                "startGapNs": {},
                "recorder": {"historyQueueWaits": 2, "historyQueueWaitNanos": 300, "meanWaitNs": 150}}
            assert "diagnostics" not in result["historyStatistics"]
        else:
            assert "diagnostics" not in result
            assert not any(call.args[0] in baseline.QUEUE_RESULTS for call in app.extract_result.call_args_list)

        if problem == "chain":
            assert result["errors"] == "{CacheException <- ClusterTopologyException @op=1}"

    servers.stop.assert_called_once_with()

    if problem == "missing-server-and-conflict":
        report = scenario.logger.info.call_args.args[1]

        assert [issue["category"] for issue in report["issues"]] == ["REPLICA_CONFLICT", "CLUSTER_STATE"]

    if problem == "malformed":
        checker.check.assert_not_called()
    else:
        checker.check.assert_called_once_with(app.nodes[0], app.params["historyPath"], app.log_dir)


@pytest.mark.parametrize("strict", [False, True])
def check_client_warning_includes_count_and_first_stack(tmp_path, strict):
    issues, warnings = baseline.collect_events((), "{CacheException @op=2}", strict)

    assert [issue.reason for issue in issues] == (warnings if strict else [])

    if strict:
        assert issues[0].category == "UNCLASSIFIED_EVENT"
    node = Mock()
    node.account.ssh_output.return_value = (
        b'{"CacheException @op":"first stack","TransactionTimeoutException @op":"expected timeout"}')
    ctx = Mock()
    ctx.results_dir.return_value = str(tmp_path)
    baseline.save_warnings(ctx, warnings, node, "/tmp/errors.json")

    assert (tmp_path / "warnings.txt").read_text().splitlines() == [
        "client: CacheException @op (2)", "CacheException @op", "first stack"]


@pytest.mark.parametrize("finished", [True, False])
def check_stop_racing_natural_completion(finished):
    app = Mock(APP_FINISH_EVT_MSG="finished")
    stop_error = RemoteCommandError("client", "kill", 1, "process gone")
    app.stop.side_effect = stop_error

    if finished:
        baseline.TransactionConsistencyTest._stop_load(app)
        app.await_stopped.assert_called_once_with()
    else:
        app.await_event.side_effect = TimeoutError("no finished marker")

        with pytest.raises(RemoteCommandError) as error:
            baseline.TransactionConsistencyTest._stop_load(app)

        assert error.value is stop_error
        app.await_stopped.assert_not_called()


def check_random_settings_reach_client(monkeypatch):
    settings = dict(threads=3, keys=6, max_tx_length=7, write_percent=65, rollback_percent=12, random_order=True,
                    tx_timeout_ms=750, diagnostics=True)
    scenario = SimpleNamespace(test_context=Mock(globals={"consistency": settings}))
    monkeypatch.setattr(baseline, "IgniteApplicationService", Mock(return_value=Mock(log_dir="/logs")))
    monkeypatch.setattr(baseline, "from_ignite_cluster", Mock())
    app = baseline.TransactionConsistencyTest._start_load(scenario, Mock(), 200, 3)

    assert "scenarioPath" not in app.params
    assert app.params.items() >= dict(threads=3, keys=6, maxTxLength=7, writePercent=65, rollbackPercent=12,
                                      randomOrder=True, txTimeout=750, diagnostics=True).items()

    scenario.test_context.globals = {}
    app = baseline.TransactionConsistencyTest._start_load(scenario, Mock(), 200, 3)

    assert app.params["txTimeout"] == 5000
    assert app.params["diagnostics"] is False


@pytest.mark.parametrize("state,ssh_results", [
    ("recording", [1, 1, 1, 0]), ("write error", [1, 1, 1, 1, 1, 0]), ("broken", [1, 1, 1, 1, 0])])
def check_wait_for_history(monkeypatch, state, ssh_results):
    """The first recorded invocation starts the load window, and startup errors keep their cause."""
    app = Mock(params={"historyPath": "/tmp/logs/history.edn"}, startup_timeout_sec=60,
               APP_BROKEN_EVT_MSG="IGNITE_APPLICATION_BROKEN")
    app.extract_result.return_value = "Could not open history"
    ssh = Mock(side_effect=ssh_results)
    app.nodes = [SimpleNamespace(account=SimpleNamespace(ssh=ssh), log_file="/tmp/logs/ignite*.log")]

    pause = Mock()
    monkeypatch.setattr(baseline, "sleep", pause)

    if state == "broken":
        with pytest.raises(IgniteExecutionException, match="Could not open history"):
            baseline.TransactionConsistencyTest._await_first_invocation(app)
    else:
        baseline.TransactionConsistencyTest._await_first_invocation(app)

    assert ssh.call_count == len(ssh_results)
    pause.assert_called_once_with(.1)


@pytest.mark.parametrize("name,value", [
    ("tx_timeout_ms", 0), ("tx_timeout_ms", -1), ("tx_timeout_ms", 1.5), ("tx_timeout_ms", True),
    ("tx_timeout_ms", 2 ** 63), ("diagnostics", 1),
    ("threads", 0), ("keys", True), ("max_tx_length", -1), ("random_order", 1),
    ("write_percent", 101), ("rollback_percent", -1), ("write_percent", 0.5), ("rollback_percent", True),
    ("duration_sec", True), ("duration_sec", float("inf")), ("duration_sec", float("nan")),
    ("tx_per_sec", 0.5), ("tx_per_sec", True), ("tx_budget", 0.5), ("tx_budget", 2 ** 63),
    ("profile", "cold"), ("seed", True), ("seed", -2 ** 63 - 1), ("max_appends_per_key", 0), ("retain_history", 1),
    ("checker_home", None), ("checker_heap", "0g"), ("checker_heap", "8g -version"),
    ("checker_timeout_sec", 0), ("checker_timeout_sec", True), ("strict_events", "false")])
def check_invalid_setting_prevents_cluster_start(monkeypatch, name, value):
    """Reject invalid workload and checker settings before allocating nodes."""
    scenario = SimpleNamespace(test_context=Mock(globals={"consistency": {name: value}}))
    scenario._load_settings = lambda: baseline.TransactionConsistencyTest._load_settings(scenario)
    start = Mock(side_effect=AssertionError("cluster started with invalid load settings"))
    monkeypatch.setattr(baseline, "IgniteService", start)

    with pytest.raises(ValueError, match=name):
        baseline.TransactionConsistencyTest.test_serializable_transactions(scenario, "dev")

    start.assert_not_called()

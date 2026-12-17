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

"""Checks transaction consistency on a stable cluster."""

import json
import math
import os
from shlex import quote
from time import monotonic, sleep

from ducktape.cluster.remoteaccount import RemoteCommandError
from ducktape.errors import TimeoutError

from ignitetest.services.ignite import IgniteService
from ignitetest.services.ignite_app import IgniteApplicationService
from ignitetest.services.ignite_execution_exception import IgniteExecutionException
from ignitetest.services.utils.elle.checker import (ElleChecker, FAIL, GLOBALS_KEY, INCOMPLETE, MODES, PASS,
                                                    REMOTE_ERRORS, Issue, Verdict)
from ignitetest.services.utils.ignite_configuration import IgniteConfiguration
from ignitetest.services.utils.ignite_configuration.discovery import from_ignite_cluster
from ignitetest.services.utils.log_utils import monitor_log
from ignitetest.tests.consistency.support.history_statistics import history_statistics
from ignitetest.tests.consistency.support.log_events import collect_events
from ignitetest.tests.consistency.support.replica_check import verify_replicas
from ignitetest.tests.consistency.support.verdict import assert_pass, run_verdict
from ignitetest.tests.consistency.support.workload_coverage import ratio
from ignitetest.utils import cluster, ignite_versions
from ignitetest.utils.ignite_test import IgniteTest
from ignitetest.utils.version import DEV_BRANCH, IgniteVersion


APP = "org.apache.ignite.internal.ducktest.tests.consistency.ListAppendApplication"
SERVER_COUNT = 3
RESULTS = ("historyWriteError", "ok", "fail", "info", "errors", "transactionsStarted", "budgetHit", "loadDurationMs",
           "loadServers", "loadStartNanos", "loadEndNanos", "unreadKeys")
QUEUE_RESULTS = ("historyQueueWaits", "historyQueueWaitNanos")


def _workload_results(app, diagnostics):
    """Read each field independently so a missing marker preserves other evidence."""
    results, issues = {}, []
    names = RESULTS + QUEUE_RESULTS if diagnostics else RESULTS

    for name in names:
        try:
            value = app.extract_result(name)

            # Exception chains contain the same arrow as the closing result marker.
            if name == "errors" and not (value.startswith("{") and value.endswith("}")):
                raise AssertionError("Incomplete exception counts")

            results[name] = int(value) if name in QUEUE_RESULTS else value
        except REMOTE_ERRORS + (AssertionError, ValueError) as error:
            reason = f"could not read workload result {name}: {str(error) or type(error).__name__}"
            issues.append(Issue(INCOMPLETE, "REPORT_COLLECTION", reason))

    return results, issues


def save_warnings(ctx, warnings, node, error_path):
    """Keep the warning list even if the client stacks cannot be retrieved."""
    path = os.path.join(ctx.results_dir(ctx, ctx.test_index), "warnings.txt")

    with open(path, "w", encoding="utf-8") as out:
        for warning in warnings:
            print(warning, file=out)

        if any(warning.startswith("client: ") for warning in warnings):
            stacks = json.loads(node.account.ssh_output(f"cat -- {quote(error_path)}"))

            for label, stack in stacks.items():
                if any(warning.startswith(f"client: {label} (") for warning in warnings):
                    print(label, stack, sep="\n", file=out)


class TransactionConsistencyTest(IgniteTest):
    """Checks the history of concurrent transactions on an in-memory cache."""

    @cluster(num_nodes=SERVER_COUNT + 1)
    @ignite_versions(str(DEV_BRANCH))
    def test_serializable_transactions(self, ignite_version):
        duration, rate, budget = self._load_settings()
        checker = ElleChecker(self.test_context.globals, completed=True)
        cfg = IgniteConfiguration(version=IgniteVersion(ignite_version))
        servers = IgniteService(self.test_context, cfg, num_nodes=SERVER_COUNT)
        servers.start()

        app = self._start_load(servers, rate, budget)
        self._await_first_invocation(app)

        end_events = rf"{app.APP_FINISH_EVT_MSG}\|{app.APP_BROKEN_EVT_MSG}"

        try:
            app.await_event(end_events, duration, from_the_beginning=True, backoff_sec=min(1, duration / 10))
        except TimeoutError:
            self._stop_load(app)
        else:
            app.await_stopped()

        return self._check_run(app, servers, verify_replicas(servers), checker)

    @staticmethod
    def _stop_load(app):
        try:
            app.stop()
        except RemoteCommandError as error:
            # The budget can finish the JVM between listing its PID and sending SIGTERM.
            try:
                app.await_event(app.APP_FINISH_EVT_MSG, 1, from_the_beginning=True)
            except TimeoutError:
                raise error from None

            app.await_stopped()

    def _load_settings(self):
        settings = self.test_context.globals.get(GLOBALS_KEY, {})
        duration = settings.get("duration_sec", 240)
        mode = settings.get("load_mode", "FixedRps")
        rate = settings.get("tx_per_sec", 4000) if mode == "FixedRps" else 0
        budget = settings.get("tx_budget", 0)

        if type(duration) not in (int, float) or not math.isfinite(duration) or duration <= 0:
            raise ValueError("duration_sec must be a positive finite number")

        if mode not in ("FullSpeedRps", "FixedRps"):
            raise ValueError("load_mode must be FullSpeedRps or FixedRps")

        if mode == "FixedRps" and (type(rate) is not int or not 1 <= rate <= 1_000_000_000):
            raise ValueError("tx_per_sec must be an integer from 1 to 1000000000 in FixedRps")

        if type(budget) is not int or not 0 <= budget < 2 ** 63:
            raise ValueError("tx_budget must be a nonnegative 64-bit signed integer")

        timeout = settings.get("tx_timeout_ms", 5000)

        if type(timeout) is not int or not 1 <= timeout < 2 ** 63:
            raise ValueError("tx_timeout_ms must be a positive 64-bit signed integer")

        if settings.get("profile", "uniform") not in ("uniform", "hot_keys"):
            raise ValueError("profile must be uniform or hot_keys")

        for name in ("threads", "keys", "max_tx_length"):
            value = settings.get(name, 1)

            if type(value) is not int or not 1 <= value < 2 ** 30:
                raise ValueError(f"{name} must be a positive integer below 2^30")

        for name in ("write_percent", "rollback_percent"):
            value = settings.get(name, 0)

            if type(value) is not int or not 0 <= value <= 100:
                raise ValueError(f"{name} must be an integer from 0 to 100")

        seed = settings.get("seed", 0)

        if type(seed) is not int or not -(2 ** 63) <= seed < 2 ** 63:
            raise ValueError("seed must be a signed 64-bit integer")

        quota = settings.get("max_appends_per_key", 32)

        if type(quota) is not int or not 1 <= quota < 2 ** 31:
            raise ValueError("max_appends_per_key must be a positive 32-bit integer")

        for name in ("diagnostics", "random_order", "retain_history", "strict_events"):
            if type(settings.get(name, False)) is not bool:
                raise ValueError(f"{name} must be a boolean")

        return duration, rate, budget

    def _start_load(self, servers, rate, budget):
        settings = self.test_context.globals.get(GLOBALS_KEY, {})
        app = IgniteApplicationService(
            self.test_context,
            servers.config._replace(client_mode=True, discovery_spi=from_ignite_cluster(servers)),
            java_class_name=APP, shutdown_timeout_sec=600)

        app.params = dict(threads=settings.get("threads", 50), keys=settings.get("keys", 100),
                          maxTxLength=settings.get("max_tx_length", 4),
                          writePercent=settings.get("write_percent", 50),
                          rollbackPercent=settings.get("rollback_percent", 0),
                          randomOrder=settings.get("random_order", False),
                          historyPath=os.path.join(app.log_dir, "history.edn"),
                          placementPath=os.path.join(app.log_dir, "placement.txt"),
                          errorPath=os.path.join(app.log_dir, "client-errors.json"),
                          profile=settings.get("profile", "uniform").upper(), seed=settings.get("seed", 0),
                          maxAppendsPerKey=settings.get("max_appends_per_key", 32),
                          txTimeout=settings.get("tx_timeout_ms", 5000),
                          diagnostics=settings.get("diagnostics", False),
                          txPerSec=rate, txBudget=budget, writeSync="FULL_SYNC", backups=1,
                          concurrency="PESSIMISTIC", isolation="SERIALIZABLE")

        app.start()

        return app

    @staticmethod
    def _await_first_invocation(app):
        node = app.nodes[0]
        history = app.params["historyPath"]
        cmd = f"grep -q '^{{:type :invoke,' {quote(history)} 2>/dev/null"

        with monitor_log(node, node.log_file, from_the_beginning=True) as log:
            deadline = monotonic() + app.startup_timeout_sec

            while monotonic() < deadline:
                if node.account.ssh(cmd, allow_fail=True) == 0:
                    return

                if log.found(app.APP_BROKEN_EVT_MSG):
                    raise IgniteExecutionException(app.extract_result("ERROR"))

                if log.found("historyWriteError->true<-"):
                    return

                # Start the load timer immediately after the first successful probe.
                sleep(.1)

        raise TimeoutError(f"No transaction invocation was recorded in {history}")

    def _check_run(self, app, servers, replicas, checker):
        settings = self.test_context.globals.get(GLOBALS_KEY, {})
        diagnostics = settings.get("diagnostics", False)
        results, issues = _workload_results(app, diagnostics)
        node, history = app.nodes[0], app.params["historyPath"]
        write_error = results.get("historyWriteError") == "true"

        events, unstudied = collect_events((servers, app), results.get("errors", "{}"),
                                           settings.get("strict_events", False))
        issues.extend(events)
        issues.extend(replicas.issues)

        if "loadServers" in results and results["loadServers"] != str(SERVER_COUNT):
            reason = f"client saw {results['loadServers']} of {SERVER_COUNT} servers at load start"
            issues.append(Issue(INCOMPLETE, "CLUSTER_STATE", reason))

        try:
            servers.stop()
        except Exception as error:
            issues.append(Issue(INCOMPLETE, "CLUSTER_SHUTDOWN", f"could not confirm server shutdown: {error}"))

        if results.get("unreadKeys", "[]") != "[]":
            issues.append(Issue(INCOMPLETE, "FINAL_READS", f"final reads missed keys: {results['unreadKeys']}"))

        statistics = None
        malformed = False

        if not write_error:
            try:
                statistics = self._history_statistics(node, history, results, app.params.get("placementPath"),
                                                      diagnostics=diagnostics)
            except REMOTE_ERRORS + (StopIteration, KeyError, ValueError) as error:
                reason = f"could not read workload history or placement: {str(error) or type(error).__name__}"
                issues.append(Issue(INCOMPLETE, "REPORT_COLLECTION", reason))
            else:
                if statistics is None:
                    malformed = True
                elif statistics["finalReads"]["missingFinalReads"]:
                    missing = statistics["finalReads"]["missingFinalReads"]
                    reason = f"no successful final read for {missing} touched key(s)"
                    issues.append(Issue(INCOMPLETE, "FINAL_READS", reason))

        if "historyWriteError" not in results:
            checked = Verdict.problem(INCOMPLETE, "HISTORY_RECORDING", "recorder status missing")
        elif malformed:
            checked = Verdict.problem(INCOMPLETE, "HISTORY_RECORDING", "malformed workload history")
        else:
            checked = checker.check(node, history, app.log_dir)

        verdict = run_verdict(checked, issues, history_write_error=write_error)
        stop_reason = {"true": "budget", "false": "duration"}.get(results.get("budgetHit"))
        modes = {mode: result.status for mode, result in checker.mode_results.items()}

        if diagnostics:
            details = statistics.pop("diagnostics", {}) if statistics else {}
            recorder = {key: results.pop(key) for key in QUEUE_RESULTS if key in results}
            waits = recorder.get("historyQueueWaits")

            if "historyQueueWaitNanos" in recorder:
                recorder["meanWaitNs"] = ratio(recorder["historyQueueWaitNanos"], waits)

            details["recorder"] = recorder
            results["diagnostics"] = details

        results.update(
            strictOnlyFailure=(modes.get("serializable") == PASS and modes.get("strict") == FAIL),
            stopReason="history_write_error" if write_error else stop_reason,
            idleVerify=replicas.status, unstudiedEvents=unstudied,
            historyStatistics=statistics, igniteVersion=str(servers.config.version),
            workload={name: val for name, val in app.params.items() if not name.endswith("Path")},
            durationSec=settings.get("duration_sec", 240),
            checkerModes=MODES, checkerVerdicts=modes,
            checkerHeap=checker.heap, checkerTimeoutSec=checker.timeout_sec,
            verdict=verdict.status, reason=verdict.reason, issues=[issue._asdict() for issue in verdict.issues])

        if unstudied:
            self.logger.warning("Unstudied Ignite events: %s", unstudied)

            try:
                save_warnings(self.test_context, unstudied, node, app.params["errorPath"])
            except REMOTE_ERRORS + (ValueError, TypeError, KeyError) as error:
                self.logger.warning("Could not save all warning details: %s", error)

        self.logger.info("Consistency results: %s", results)

        assert_pass(verdict)

        if not settings.get("retain_history", False):
            node.account.ssh(f"rm -f -- {quote(history)}")

        return results

    @staticmethod
    def _history_statistics(node, path, results, placement_path, *, diagnostics=False):
        placements, topology, placement_error = None, None, None

        if placement_path is not None:
            try:
                lines = iter(node.account.ssh_capture(f"cat -- {quote(placement_path)}"))
                topology = int(next(lines))
                placements = {int(key): (int(part), primary) for key, part, primary in (line.split() for line in lines)}
            except REMOTE_ERRORS + (StopIteration, ValueError) as error:
                placement_error = f"could not read key placement: {str(error) or type(error).__name__}"

        # A known end still identifies final reads if the start marker was lost.
        def bound(name):
            try:
                return int(results[name])
            except (KeyError, ValueError):
                return None

        start, end = bound("loadStartNanos"), bound("loadEndNanos")
        valid_interval = start is not None and end is not None and start <= end

        if start is None:
            start = -(2 ** 63)

        if end is None:
            end = 2 ** 63 - 1

        if start > end:
            start, end = -(2 ** 63), 2 ** 63 - 1

        lines = node.account.ssh_capture(f"cat -- {quote(path)}")
        summary = history_statistics(lines, load_start=start, load_end=end, placements=placements,
                                     diagnostics=diagnostics)

        if summary is None:
            return None

        if not valid_interval:
            raise ValueError("Missing or invalid load interval")

        if placement_error:
            raise ValueError(placement_error)

        summary["placement"]["placementTopology"] = topology

        return summary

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

"""Checks the status of events observed in Ignite logs and by clients."""

from types import SimpleNamespace
from unittest.mock import Mock

from ignitetest.services.utils.elle.checker import FAIL, INCOMPLETE, Issue
from ignitetest.tests.consistency.support.log_events import collect_events, summarize_events


def check_denied_event_keeps_priority_over_missing_partition():
    """A forbidden AssertionError survives evidence of a lost partition."""
    lines = [("server-1", "[ERROR] java.lang.AssertionError: invariant failed"),
             ("server-2", "[WARN] Detected lost partitions")]
    failures, gaps, unstudied = summarize_events(lines, "{}", strict=False)

    assert failures == ["server-1: AssertionError"]
    assert gaps == ["server-2: Detected lost partitions"]
    assert not unstudied


def check_studied_transport_and_transaction_events():
    """Studied transport errors and transaction outcomes are classified."""
    lines = [("server-1", "[ERROR][TcpCommunicationSpi] Failed to process selector key"),
             ("server-1", "java.net.SocketException: socket closed")]
    errors = "{CacheException <- ClusterTopologyException @op=14, TransactionRollbackException @commit=3}"

    assert summarize_events(lines, errors, strict=True) == ([], [], [])


def check_unstudied_event_is_warning_by_default():
    """Strict mode also fails on a new event."""
    lines = [("server-1", "[ERROR] java.io.InterruptedIOException: new exception")]
    failures, incomplete, unstudied = summarize_events(lines, "{}", strict=False)

    assert not failures
    assert not incomplete
    assert unstudied == ["server-1: InterruptedIOException"]
    assert summarize_events(lines, "{}", strict=True)[0] == unstudied


def check_lock_failure_needs_its_timeout_cause():
    header = ("server", "[ERROR][GridDhtColocatedCache] <list-append> Failed to acquire lock for request: "
              "GridNearLockRequest [isInTx=true]")
    timeout = ("class org.apache.ignite.internal.transactions.IgniteTxTimeoutCheckedException: "
               "Failed to acquire lock within provided timeout for transaction [timeout=5000]")
    late_reply = ("client", f"[WARN ][lock] Collocated lock fut, failed to find mini future [err={timeout}]")

    assert summarize_events([header, ("server", timeout), late_reply], "{}", strict=True) == ([], [], [])

    for other in ([], [("another", timeout)], [("server", "java.io.IOException: connection closed")]):
        failures, _, _ = summarize_events([header, *other], "{}", strict=True)

        assert any("Failed to acquire lock" in message for message in failures)

    assert summarize_events([("server", timeout)], "{}", strict=True)[0]


def check_undeployed_sample_class_is_not_a_thrown_exception():
    cls = "org.apache.ignite.internal.transactions.IgniteTxTimeoutCheckedException"
    line = ("[INFO ][main][GridDeploymentLocalStore] Removed undeployed class: GridDeployment "
            f"[sampleClsName={cls}, pendingUndeploy=false, undeployed=true, usage=0]")

    assert summarize_events([("client", line)], "{}", strict=True) == ([], [], [])

    for event, expected in ((line + " java.io.IOException: closed", "IOException"),
                            (line.replace("[INFO ]", "[ERROR]"), "IgniteTxTimeoutCheckedException"),
                            (f"Caused by: {cls}: timeout", "IgniteTxTimeoutCheckedException")):
        failures, _, _ = summarize_events([("client", event)], "{}", strict=True)

        assert failures == [f"client: {expected}"]


def check_console_error():
    """Console errors go through the same classification as logger errors."""
    lines = [("server-1", "[12:34:56] (err) Failed to execute compound future reducer: GridNearTxFinishFuture"),
             ("server-2", "[12:34:56] (err) Unexpected failure from node")]
    failures, incomplete, unstudied = summarize_events(lines, "{}", strict=True)

    assert not incomplete
    assert failures == unstudied == ["server-2: [#:#:#] (err) Unexpected failure from node"]


def check_recorder_diagnostic_is_not_a_cluster_failure():
    """The incomplete-history check handles the writer's diagnostic separately."""
    lines = [("client", "[ERROR] Could not record the complete transaction history"),
             ("client", "java.io.IOException: device full"),
             ("client", "[INFO] -XX:+HeapDumpOnOutOfMemoryError")]

    assert summarize_events(lines, "{}", strict=True) == ([], [], [])


def check_forbidden_error_in_recorder_trace_fails_in_both_modes():
    lines = [("client", "[ERROR] Could not record the complete transaction history"),
             ("client", "java.io.IOException: writer failed"),
             ("client", "Caused by: java.lang.AssertionError: invariant failed")]

    for strict in (False, True):
        assert summarize_events(lines, "{}", strict) == (["client: AssertionError"], [], [])


def check_archive_does_not_hide_missing_active_log():
    account = Mock()
    account.ssh_capture.return_value = iter(["[ERROR] java.lang.AssertionError: from a rotated log"])
    account.ssh.return_value = 1
    service = SimpleNamespace(log_dir="/tmp/ignite logs", nodes=[SimpleNamespace(name="server-1", account=account)])

    issues, unstudied = collect_events((service,), "{}", strict=False)

    assert issues == [Issue(FAIL, "FORBIDDEN_EVENT", "server-1: AssertionError"),
                      Issue(INCOMPLETE, "LOG_COLLECTION", "server-1: could not read active Ignite log")]

    assert not unstudied
    account.ssh.assert_called_once_with("test -r '/tmp/ignite logs'/ignite.log", allow_fail=True)


def check_log_disconnect_preserves_forbidden_event():
    def lines(command):
        yield "[ERROR] java.lang.AssertionError: invariant failed"
        raise EOFError()

    node = SimpleNamespace(name="server", account=Mock())
    node.account.ssh_capture.side_effect = lines
    issues, _ = collect_events((SimpleNamespace(log_dir="/logs", nodes=[node]),), "{}", strict=False)

    assert issues == [Issue(FAIL, "FORBIDDEN_EVENT", "server: AssertionError"),
                      Issue(INCOMPLETE, "LOG_COLLECTION", "server: could not scan all logs")]

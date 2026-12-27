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

"""Interprets the Ignite logs and the exceptions returned to the workload."""

import re
from shlex import quote

from ignitetest.services.utils.elle.checker import FAIL, INCOMPLETE, REMOTE_ERRORS, Issue


_DENIED = re.compile(
    r"\b(?:AssertionError|NullPointerException|ClassCastException|ConcurrentModificationException|"
    r"(?:Array|String)?IndexOutOfBoundsException|OutOfMemoryError|StackOverflowError|CorruptedTreeException|"
    r"TransactionHeuristicException|IgniteTxHeuristicCheckedException)\b|Critical system error detected")
_LOST = "Detected lost partitions"
_EXCEPTION = re.compile(r"\b(?:[a-z][\w$]*\.)+([A-Z][\w$]*(?:Exception|Error))\b")
_ERROR = re.compile(r"\[ERROR\]|\] \(err\) ")
_CANDIDATES = f"{_ERROR.pattern}|Exception|Error|Critical system error detected|Detected lost partitions"
_LOCK_REQUEST = "[GridDhtColocatedCache] <list-append> Failed to acquire lock for request: GridNearLockRequest"
_LOCK_TIMEOUT = "IgniteTxTimeoutCheckedException: Failed to acquire lock within provided timeout for transaction"
_LATE_REPLY = "[lock] Collocated lock fut, failed to find mini future"
_NORMAL_ERRORS = (
    ("TcpCommunicationSpi", "Failed to process selector key"),
    ("GridDhtTxFinishFuture", "Unable to send message"),
    ("GridNearTxFinishFuture", "Failed to execute compound future reducer"),
)
_NORMAL_LOG_EXCEPTIONS = {
    "SocketException", "ConnectException", "GridNioException", "IgniteCheckedException",
    "ClusterTopologyCheckedException", "IgniteTxRollbackCheckedException",
}
_NORMAL_CLIENT_EXCEPTIONS = {
    "op": {"ClusterTopologyException", "TransactionTimeoutException"},
    "commit": {"ClusterTopologyException", "TransactionTimeoutException", "TransactionRollbackException"},
}


def _join_lock_timeouts(node_lines):
    """Pair a lock error with its timeout cause on the same node."""
    pending = None

    for node, line in node_lines:
        if pending:
            if pending[0] == node and line.startswith("class org.apache.ignite.internal.transactions." + _LOCK_TIMEOUT):
                yield node, pending[1] + line
                pending = None
                continue

            yield pending
            pending = None

        if _LOCK_REQUEST in line:
            pending = node, line
        else:
            yield node, line

    if pending:
        yield pending


def summarize_events(node_lines, client_errors, strict):
    """Distinguishes unexpected events, certain failures and missing evidence."""
    failures, incomplete, unstudied = set(), set(), set()
    ignored_trace = None

    for node, line in _join_lock_timeouts(node_lines):
        denied = _DENIED.search(line)

        if denied:
            failures.add(f"{node}: {denied.group()}")

        if _LOST in line:
            incomplete.add(f"{node}: {_LOST}")

        if "Could not record the complete transaction history" in line:
            ignored_trace = node
            continue

        if ignored_trace == node and not line.startswith("["):
            continue

        ignored_trace = None

        if denied or _LOST in line:
            continue

        # A deployment may name an exception class even when no exception was thrown.
        if "[INFO ]" in line and "[GridDeploymentLocalStore] Removed undeployed class: GridDeployment " in line:
            line = re.sub(r"\bsampleClsName=[\w.$]+(?=,|\])", "", line)

        classes = set(_EXCEPTION.findall(line)) - _NORMAL_LOG_EXCEPTIONS

        # Cross-key transactions can time out on one another. A lock reply may arrive after deadlock detection.
        if _LOCK_TIMEOUT in line and (_LOCK_REQUEST in line or _LATE_REPLY in line):
            classes.discard("IgniteTxTimeoutCheckedException")

            if not classes:
                continue

        unstudied.update(f"{node}: {cls}" for cls in classes)

        if _ERROR.search(line) and not classes and not any(a in line and b in line for a, b in _NORMAL_ERRORS):
            signature = re.sub(r"\b\d+\b", "#", line.strip())
            unstudied.add(f"{node}: {signature}")

    for entry in filter(None, client_errors.strip("{}").split(", ")):
        label, _, count = entry.rpartition("=")
        chain, _, phase = label.rpartition(" @")
        denied = _DENIED.search(chain)

        if denied:
            failures.add(f"client: {label} ({count})")
        elif not set(chain.split(" <- ")) & _NORMAL_CLIENT_EXCEPTIONS.get(phase, set()):
            unstudied.add(f"client: {label} ({count})")

    if strict:
        failures.update(unstudied)

    return sorted(failures), sorted(incomplete), sorted(unstudied)


def collect_events(services, client_errors, strict):
    """Scans the current and rotated logs on every node after the workload."""
    missing_logs = []

    def node_lines():
        for service in services:
            log_dir = quote(service.log_dir)
            cmd = (f"grep -hE {quote(_CANDIDATES)} {log_dir}/ignite*.log* {log_dir}/console.log 2>/dev/null; "
                   "rc=$?; test \"$rc\" -le 1")

            for node in service.nodes:
                try:
                    for line in node.account.ssh_capture(cmd):
                        yield node.name, line

                    if node.account.ssh(f"test -r {log_dir}/ignite.log", allow_fail=True) != 0:
                        missing_logs.append(f"{node.name}: could not read active Ignite log")
                except REMOTE_ERRORS:
                    missing_logs.append(f"{node.name}: could not scan all logs")

    failures, incomplete, unstudied = summarize_events(node_lines(), client_errors, strict)
    issues = [Issue(FAIL, "UNCLASSIFIED_EVENT" if reason in unstudied else "FORBIDDEN_EVENT", reason)
              for reason in failures]
    issues.extend(Issue(INCOMPLETE, "CLUSTER_STATE", reason) for reason in incomplete)
    issues.extend(Issue(INCOMPLETE, "LOG_COLLECTION", reason) for reason in missing_logs)

    return issues, unstudied

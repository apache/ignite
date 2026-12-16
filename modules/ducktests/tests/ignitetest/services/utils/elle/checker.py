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

"""Runs Elle on a node and reads the result of each checker process."""

import os
import re
from shlex import quote
from typing import NamedTuple, FrozenSet

from ducktape.cluster.remoteaccount import RemoteAccountError
from ducktape.errors import TimeoutError
from paramiko import SSHException

GLOBALS_KEY = "consistency"

SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "checker.clj")
WORK_DIR = "/tmp/consistency-checker"

MODES = ("serializable", "strict")
PASS, FAIL, INCOMPLETE, NO_VERDICT = "PASS", "FAIL", "INCOMPLETE", "NO_VERDICT"

_FIELD = re.compile(r'(\w+)=(\[[^\]]*\]|"(?:[^"\\]|\\.)*"|\S+)')
REMOTE_ERRORS = (EOFError, OSError, RemoteAccountError, SSHException, TimeoutError)
_EXIT_CAUSES = {
    "3": "out of memory (exit 3)",
    "124": "timed out (exit 124)",
    "137": "killed by container memory limit or timeout (exit 137)",
}


class Verdict(NamedTuple):
    """The check status, its reason, and the names of any history findings."""

    status: str
    reason: str
    anomalies: FrozenSet[str]


class ElleChecker:
    """Checks a history in a separate JVM for each model."""

    def __init__(self, test_globals, *, completed=False, **overrides):
        settings = dict(test_globals.get(GLOBALS_KEY, {}), **overrides)
        self.home = settings.get("checker_home", "/opt/consistency-checker")
        self.heap = settings.get("checker_heap", "8g")
        self.timeout_sec = settings.get("checker_timeout_sec", 600)
        if not isinstance(self.home, str) or not self.home.strip() or "\0" in self.home:
            raise ValueError("checker_home must be a nonempty directory path")
        if not isinstance(self.heap, str) or not re.fullmatch(r"[1-9][0-9]*[kKmMgGtT]?", self.heap):
            raise ValueError("checker_heap must be a positive Java heap size, for example 8g")
        if type(self.timeout_sec) is not int or self.timeout_sec <= 0:
            raise ValueError("checker_timeout_sec must be a positive integer")
        self.completed = completed
        self.mode_results = {}

    def check(self, node, history, out_dir):
        """Checks a history on the node and saves diagnostics in out_dir."""
        self.mode_results.clear()
        try:
            # Elle's dependency dom-top writes generated classes into ./classes.
            node.account.mkdirs(f"{WORK_DIR}/classes {quote(out_dir)}")
            node.account.copy_to(SCRIPT, WORK_DIR)
        except REMOTE_ERRORS as error:
            return Verdict(NO_VERDICT, f"checker setup failed: {str(error) or type(error).__name__}", frozenset())

        for mode in MODES:
            try:
                lines = self._run(node, mode, history, out_dir)
            except REMOTE_ERRORS as error:
                reason = str(error) or type(error).__name__
                self.mode_results[mode] = Verdict(NO_VERDICT, f"{mode}: {reason}", frozenset())
            else:
                self.mode_results[mode] = mode_verdict(mode, lines)

        return history_verdict(self.mode_results)

    def _run(self, node, mode, history, out_dir):
        out = quote(os.path.join(out_dir, f"checker-{mode}.txt"))
        artifacts = quote(os.path.join(out_dir, "elle", mode))
        state = "completed" if self.completed else "interrupted"

        # Elle loads a graph renderer that needs a display unless AWT is headless.
        cmd = (f"cd {WORK_DIR} && timeout -k 30 {quote(str(self.timeout_sec))} {quote(self.home + '/jdk/bin/java')} "
               f"{quote('-Xmx' + self.heap)} -XX:+ExitOnOutOfMemoryError -Djava.awt.headless=true "
               f"-cp {quote(self.home + '/lib/*')} clojure.main checker.clj {mode} {quote(history)} "
               f"{artifacts} {state} > {out} 2>&1; echo RC=$?; grep '^CHECKER ' {out}")

        return [line.strip() for line in node.account.ssh_capture(cmd, allow_fail=True)]


def mode_verdict(mode, lines):
    """Reads one checker process's result and exit code."""
    prefix = f"CHECKER {mode} "
    fields, exit_code = {}, "?"
    for line in lines:
        if line.startswith(prefix):
            fields = dict(_FIELD.findall(line[len(prefix):]))
        elif line.startswith("RC="):
            exit_code = line[3:]

    if "missing_outcomes" in fields:
        reason = f"{mode}: {fields['missing_outcomes']} invocation(s) missing an outcome"
        return Verdict(INCOMPLETE, reason, frozenset())
    if "error" in fields:
        return Verdict(NO_VERDICT, f"{mode}: {fields['error']}", frozenset())
    if "valid" not in fields or "anomalies" not in fields:
        cause = _EXIT_CAUSES.get(exit_code, f"no result, exit code {exit_code}")
        return Verdict(NO_VERDICT, f"{mode}: {cause}", frozenset())

    anomalies = fields["anomalies"]
    names = frozenset(re.findall(r":([\w-]+)", anomalies))
    if fields["valid"] == "true":
        return Verdict(PASS, "", names)
    if fields["valid"] == "false":
        return Verdict(FAIL, f"{mode}: {anomalies}", names)
    return Verdict(NO_VERDICT, f"{mode}: no verdict {anomalies}", names)


def history_verdict(results):
    """Combines checks of the same history under the two models."""
    serial, strict = (results[mode] for mode in MODES)
    gaps = [result.reason for result in (serial, strict) if result.status == NO_VERDICT]
    incomplete = [result.reason for result in (serial, strict) if result.status == INCOMPLETE]
    if incomplete:
        return Verdict(INCOMPLETE, "; ".join(incomplete + gaps), frozenset())

    names = serial.anomalies | strict.anomalies
    failures = [result.reason for result in (serial, strict) if result.status == FAIL]
    if failures:
        return Verdict(FAIL, "; ".join(failures + gaps), names)
    return Verdict(NO_VERDICT if gaps else PASS, "; ".join(gaps), names)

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

"""Runs Elle on histories with known results."""

import os
import tempfile
from pathlib import Path
from shlex import quote

from ducktape.cluster.cluster_spec import ClusterSpec

from ignitetest.services.utils.elle.checker import ElleChecker, FAIL, INCOMPLETE, MODES, NO_VERDICT, PASS, Issue
from ignitetest.tests.consistency.support.verdict import assert_pass, run_verdict
from ignitetest.utils import cluster, reproducer
from ignitetest.utils.ignite_test import IgniteTest


HISTORIES = os.path.join(os.path.dirname(os.path.abspath(__file__)), "histories")

# Prepared histories: the verdict each must get, and what the checker must name in it.
SELF_TEST = {
    "correct.edn": (PASS, set()),
    "overlapping-reads.edn": (PASS, set()),
    "partial-abort.edn": (PASS, set()),
    "partial-abort-dirty-read.edn": (FAIL, {"G1a"}),
    "unknown-outcome-seen.edn": (PASS, set()),
    "interrupted-append.edn": (PASS, set()),
    "aborted-read.edn": (FAIL, {"G1a"}),
    "intermediate-read.edn": (FAIL, {"G1b"}),
    "circular-flow.edn": (FAIL, {"G1c"}),
    "cycle-of-writes.edn": (FAIL, {"G0"}),
    "lost-update.edn": (FAIL, {"lost-update"}),
    "read-skew.edn": (FAIL, {"G-single-item"}),
    "write-skew.edn": (FAIL, {"G2-item"}),
    "nonrepeatable-read.edn": (FAIL, {"internal"}),
    "own-write-unseen.edn": (FAIL, {"internal"}),
    "diverged-order.edn": (FAIL, {"incompatible-order"}),
    "stale-read.edn": (FAIL, {"G-single-item-realtime"}),
    "disjoint-real-time.edn": (FAIL, {"G-single-item-realtime"}),
    "acknowledged-write-unseen.edn": (FAIL, {"G-single-item-realtime"}),
    "held-then-gone.edn": (FAIL, {"G-single-item-realtime"}),
    "garbage-read.edn": (NO_VERDICT, set()),
    "empty-graph.edn": (NO_VERDICT, {"empty-transaction-graph"}),
    "truncated.edn": (NO_VERDICT, set()),
}

# A broken checker can also return NO_VERDICT. Check why each JVM stopped.
NO_VERDICT_REASONS = {
    "garbage-read.edn": "No transaction wrote :x = 7",
    "empty-graph.edn": "empty-transaction-graph",
    "truncated.edn": "EOF while reading",
    "serial.edn": "out of memory (exit 3)",
    "correct.edn": "timed out (exit 124)",
}


def write_real_time_controls(directory):
    """Writes valid and near-miss histories with complete invocations and outcomes."""
    for name, completion, invocation in (("stale-read", 1, 2), ("disjoint-real-time", 2, 3)):
        lines = (Path(HISTORIES) / f"{name}.edn").read_text(encoding="utf-8").splitlines(keepends=True)

        yield _write_control(directory, f"{name}-valid", [line.replace("[:r :x []]", "[:r :x [1]]") for line in lines])
        without_edge = lines.copy()
        without_edge[completion], without_edge[invocation] = lines[invocation], lines[completion]

        yield _write_control(directory, f"{name}-overlap", without_edge)

        if name == "disjoint-real-time":
            yield _write_control(directory, f"{name}-no-bridge", [
                line.replace("[:r :y [1]]", "[:r :y []]") for line in lines])


def _write_control(directory, name, lines):
    path = Path(directory) / f"{name}.edn"
    path.write_text("".join(lines), encoding="utf-8")

    return path


def write_serial_history(path, txs):
    """
    Writes a correct history of transactions that run one after another, each reading a key and appending to it.
    """
    with open(path, "w") as out:
        for i in range(txs):
            key, val = i // 10, i % 10 + 1
            seen = " ".join(str(v) for v in range(1, val))

            out.write(f"{{:type :invoke, :process 0, :f :txn, :value [[:r {key} nil] [:append {key} {val}]]}}\n")
            out.write(f"{{:type :ok, :process 0, :f :txn, :value [[:r {key} [{seen}]] [:append {key} {val}]]}}\n")


class CheckerSelfTest(IgniteTest):
    @cluster(num_nodes=1)
    @reproducer("consistency_checker_self_test")
    def test_checker_self_test(self):
        """
        Runs the checker on prepared histories whose verdict is known.
        """
        ctx = self.test_context
        results = os.path.join(ctx.results_dir(ctx, ctx.test_index), "checker-self-test")
        node = ctx.cluster.alloc(ClusterSpec.simple_linux(1))[0]

        try:
            work = node.account.ssh_output("mktemp -d /tmp/consistency-self-test.XXXXXXXX").decode().strip()

            try:
                self._check_histories(node, work)
            finally:
                node.account.copy_from(work, results)
                node.account.remove(quote(work))
        finally:
            ctx.cluster.free(node)

    def _check_histories(self, node, work):
        for name in SELF_TEST:
            node.account.copy_to(os.path.join(HISTORIES, name), work)

        with tempfile.TemporaryDirectory() as tmp:
            serial = os.path.join(tmp, "serial.edn")
            write_serial_history(serial, 2000)
            node.account.copy_to(serial, work)

            controls = {}

            for path in write_real_time_controls(tmp):
                node.account.copy_to(str(path), work)
                controls[path.name] = (PASS, set())

        cases = [(name, {}, *expected) for name, expected in {**SELF_TEST, **controls}.items()] + [
            ("interrupted-append.edn", {"completed": True}, INCOMPLETE, set()),
            ("serial.edn", {}, PASS, set()),
            ("serial.edn", {"checker_heap": "8m"}, NO_VERDICT, set()),
            ("correct.edn", {"checker_timeout_sec": 2}, NO_VERDICT, set())]

        wrong = []

        for idx, (name, overrides, expected, found) in enumerate(cases):
            case = f"case-{idx:02d}-{Path(name).stem}"
            out = os.path.join(work, case)
            checker = ElleChecker(self.test_context.globals, **overrides)
            checked = checker.check(node, os.path.join(work, name), out)
            missing = []

            if name == "disjoint-real-time.edn":
                missing.append(Issue(INCOMPLETE, "FINAL_READS", "missing final read"))

            res = run_verdict(checked, missing)

            self.logger.info("checker-self-test/%s %s: %s", case, overrides, res)

            try:
                assert_pass(res)
            except AssertionError as error:
                assertion = str(error)
                assertion_ok = expected != PASS and assertion.startswith(f"{expected}:")
            else:
                assertion = "accepted"
                assertion_ok = expected == PASS

            if not assertion_ok or res.status != expected or not found <= res.anomalies:
                wrong.append(f"{name} {overrides or ''}: expected {expected} {sorted(found)}, "
                             f"assertion gave {assertion!r}, checker gave {res}")

            if expected == NO_VERDICT:
                cause = NO_VERDICT_REASONS[name]

                for mode in MODES:
                    result = checker.mode_results.get(mode)

                    if not result or result.status != NO_VERDICT or cause not in result.reason:
                        wrong.append(f"{case} {mode}: expected {cause!r}, got {result}")

            if expected == FAIL:
                for anomaly in sorted(found):
                    witness = rf"^ANOMALY (serializable|strict) {anomaly} .*:index [0-9]+"
                    node.account.ssh(f"grep -Eq {quote(witness)} {out}/checker-serializable.txt "
                                     f"{out}/checker-strict.txt")

            if "G-single-item-realtime" in found:
                statuses = tuple(checker.mode_results[mode].status for mode in MODES)

                assert statuses == (PASS, FAIL), checker.mode_results

            if name in controls:
                assert all(checker.mode_results[mode].status == PASS for mode in MODES), checker.mode_results

            if name == "garbage-read.edn":
                error = "^java[.]lang[.]AssertionError: Assert failed: No transaction wrote :x = 7"
                node.account.ssh(f"test -s {work}/{name} && grep -q {quote(error)} {out}/checker-strict.txt")

            if name == "interrupted-append.edn" and expected == PASS:
                for mode in MODES:
                    witness = f"NORMALIZED {mode} {{:info 1}}"
                    node.account.ssh(f"grep -Fxq {quote(witness)} {out}/checker-{mode}.txt")

            if name == "diverged-order.edn":
                node.account.ssh(f"grep -q '^ANOMALY strict incompatible-order.*:key :x' {out}/checker-strict.txt")

            if name == "held-then-gone.edn":
                witness = r"^ANOMALY strict G-single-item-realtime .*\[:r :x \[1\]\]"
                node.account.ssh(f"grep -qE {quote(witness)} {out}/checker-strict.txt")

        assert not wrong, "\n".join(wrong)

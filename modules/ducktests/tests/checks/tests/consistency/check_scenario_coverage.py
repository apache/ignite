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

"""Checks the minimum observations required for each stable scenario."""

import pytest

from ignitetest.tests.consistency.support.scenario_coverage import Event, scenario_coverage


RX, RY = ("r", 1, "[]"), ("r", 2, "[]")
AX, AY = ("append", 1, "1"), ("append", 2, "1")
BX, BY = ("append", 1, "2"), ("append", 2, "2")
SAW_Y = ("r", 2, "[1]")


def _tx(start, end, *ops, outcome="ok", completed=None, **trace):
    planned = [(kind, key, "nil" if kind == "r" else value) for kind, key, value in ops]
    return trace, {"invoke": Event(start, start, "invoke", planned),
                   "outcome": Event(end, end, outcome, list(ops[:completed]))}


def _case(row):
    if row == "C1":
        return [_tx(1, 30, RX, AX, returned0=5, commit=25), _tx(10, 40, RX, BX, issued0=15),
                _tx(50, 60, RX), _tx(51, 61, RX)]
    if row == "C2":
        return [_tx(1, 30, RX, RX, returned0=5, started1=20), _tx(10, 40, AX, issued0=15)]
    if row == "C3":
        return [_tx(1, 30, RX, AX, RX)]
    if row.startswith("C4."):
        return [_tx(1, 30, AX, AY, returned1=5, commit=25), _tx(10, 40, RX, RY, issued0=15)]
    if row == "C5.read-first":
        return [_tx(1, 30, RX, AY, returned0=5, issued1=21, outcome="fail", completed=1),
                _tx(2, 40, RY, AX, returned0=6, issued1=20)]
    if row == "C5.write-first":
        return [_tx(1, 30, AX, RY, returned0=5, issued1=21, outcome="fail", completed=1),
                _tx(2, 40, AY, RX, returned0=6, issued1=20)]
    if row == "C6":
        return [_tx(1, 30, AX, AY, returned0=5, commit=25), _tx(10, 40, BX, BY, issued0=15), _tx(50, 60, RX, RY)]
    if row == "C7":
        return [_tx(1, 30, AX, BX, returned0=5, started1=20), _tx(10, 40, RX, issued0=15)]
    if row == "C8":
        return [_tx(1, 30, AX, returned0=5, rollback=20, rolledBack=24, outcome="fail"),
                _tx(10, 40, RX, issued0=15), _tx(27, 45, RX)]
    if row == "RT1":
        return [_tx(1, 30, AX), _tx(35, 40, RX)]
    assert row == "RT2"
    return [_tx(1, 30, AX, returned0=5, commit=25), _tx(35, 40, AY),
            _tx(10, 60, RX, SAW_Y, issued0=15, issued1=50)]


def _report(row, attempts, *, same_primary=False):
    roles = {role: dict(trace, process=proc, worker=proc)
             for proc, (role, (trace, _)) in enumerate(zip("ABCD", attempts))}
    journal = {proc: events for proc, (_, events) in enumerate(attempts)}
    placements = {1: (1, "node1"), 2: (2, "node1" if same_primary else "node2")}
    reports, gaps = scenario_coverage({row: roles}, journal, placements)
    return reports[row], [gap for gap in gaps if gap.startswith(f"{row} ")]


@pytest.mark.parametrize("row,role,missing,reason", [
    ("C1", 1, "issued0", "required order"),
    ("C2", 0, "started1", "required order"),
    ("C3", 0, "read", "recorded operations"),
    ("C4.same-primary", 0, "placement", "same-primary placement"),
    ("C4.different-primaries", 0, "placement", "different-primaries placement"),
    ("C5.read-first", 1, "issued1", "required order"),
    ("C5.write-first", 0, "issued1", "required order"),
    ("C6", 2, "read", "recorded operations"),
    ("C7", 0, "started1", "required order"),
    ("C8", 0, "rollback", "successful rollback response"),
    ("RT1", 1, "edge", "completion must precede"),
    ("RT2", 1, "edge", "completion must precede"),
    ("RT2", 2, "bridge", "observe B's append"),
])
def check_each_scenario_requires_its_witness(row, role, missing, reason):
    attempts = _case(row)
    same_primary = row == "C4.same-primary"
    report, gaps = _report(row, attempts, same_primary=same_primary)
    assert not gaps
    assert report["count"] == 1
    assert report["witnesses"][0]["A"]["invocationIndex"] == 1

    trace, events = attempts[role]
    if missing == "placement":
        same_primary = not same_primary
    elif missing == "read":
        events["outcome"] = events["outcome"]._replace(operations=events["outcome"].operations[:-1])
    elif missing == "bridge":
        events["outcome"] = events["outcome"]._replace(operations=[RX, RY])
    elif missing == "edge":
        events["invoke"] = events["invoke"]._replace(index=29, time=29)
    elif missing == "rollback":
        del trace["rolledBack"]
    else:
        del trace[missing]

    report, gaps = _report(row, attempts, same_primary=same_primary)
    assert report["count"] == 0
    assert reason in gaps[0]


def check_competing_reader_cannot_count_as_appender():
    attempts = _case("C1")
    attempts[1] = _tx(10, 40, RX, issued0=15)
    assert _report("C1", attempts)[0]["count"] == 0


def check_unknown_outcome_cannot_count_as_confirmed_rollback():
    attempts = _case("C8")
    _, events = attempts[0]
    events["outcome"] = events["outcome"]._replace(outcome="info")
    assert _report("C8", attempts)[0]["count"] == 0

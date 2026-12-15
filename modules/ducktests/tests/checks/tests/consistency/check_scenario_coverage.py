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

_ROLES = {
    "competing_appends": ("writer", "contender", "first_reader", "second_reader"),
    "repeat_read": ("reader", "writer"),
    "read_own_write": ("writer",),
    "pair_read_same_primary": ("writer", "reader"),
    "pair_read_different_primaries": ("writer", "reader"),
    "cross_key_read_first": ("first_key_transaction", "second_key_transaction"),
    "cross_key_write_first": ("first_key_transaction", "second_key_transaction"),
    "competing_pair_writes": ("writer", "contender", "reader"),
    "intermediate_read": ("writer", "reader"),
    "read_around_rollback": ("writer", "overlapping_reader", "later_reader"),
    "same_key_real_time": ("first_writer", "reader"),
    "cross_key_real_time": ("first_writer", "second_writer", "reader"),
}


def _tx(start, end, *ops, outcome="ok", completed=None, **trace):
    planned = [(kind, key, "nil" if kind == "r" else value) for kind, key, value in ops]
    return trace, {"invoke": Event(start, start, "invoke", planned),
                   "outcome": Event(end, end, outcome, list(ops[:completed]))}


def _case(scenario):
    if scenario == "competing_appends":
        return [_tx(1, 30, RX, AX, returned0=5, commit=25), _tx(10, 40, RX, BX, issued0=15),
                _tx(50, 60, RX), _tx(51, 61, RX)]
    if scenario == "repeat_read":
        return [_tx(1, 30, RX, RX, returned0=5, started1=20), _tx(10, 40, AX, issued0=15)]
    if scenario == "read_own_write":
        return [_tx(1, 30, RX, AX, RX)]
    if scenario.startswith("pair_read_"):
        return [_tx(1, 30, AX, AY, returned1=5, commit=25), _tx(10, 40, RX, RY, issued0=15)]
    if scenario == "cross_key_read_first":
        return [_tx(1, 30, RX, AY, returned0=5, issued1=21, outcome="fail", completed=1),
                _tx(2, 40, RY, AX, returned0=6, issued1=20)]
    if scenario == "cross_key_write_first":
        return [_tx(1, 30, AX, RY, returned0=5, issued1=21, outcome="fail", completed=1),
                _tx(2, 40, AY, RX, returned0=6, issued1=20)]
    if scenario == "competing_pair_writes":
        return [_tx(1, 30, AX, AY, returned0=5, commit=25), _tx(10, 40, BX, BY, issued0=15), _tx(50, 60, RX, RY)]
    if scenario == "intermediate_read":
        return [_tx(1, 30, AX, BX, returned0=5, started1=20), _tx(10, 40, RX, issued0=15)]
    if scenario == "read_around_rollback":
        return [_tx(1, 30, AX, returned0=5, rollback=20, rolledBack=24, outcome="fail"),
                _tx(10, 40, RX, issued0=15), _tx(27, 45, RX)]
    if scenario == "same_key_real_time":
        return [_tx(1, 30, AX), _tx(35, 40, RX)]
    assert scenario == "cross_key_real_time"
    return [_tx(1, 30, AX, returned0=5, commit=25), _tx(35, 40, AY),
            _tx(10, 60, RX, SAW_Y, issued0=15, issued1=50)]


def _report(scenario, attempts, *, same_primary=False):
    roles = {role: dict(trace, process=proc, worker=proc)
             for proc, (role, (trace, _)) in enumerate(zip(_ROLES[scenario], attempts))}
    journal = {proc: events for proc, (_, events) in enumerate(attempts)}
    placements = {1: (1, "node1"), 2: (2, "node1" if same_primary else "node2")}
    reports, gaps = scenario_coverage({scenario: roles}, journal, placements)
    return reports[scenario], [gap for gap in gaps if gap.startswith(f"{scenario} ")]


@pytest.mark.parametrize("scenario,role,missing,reason", [
    ("competing_appends", 1, "issued0", "required order"),
    ("repeat_read", 0, "started1", "required order"),
    ("read_own_write", 0, "read", "recorded operations"),
    ("pair_read_same_primary", 0, "placement", "the same primary"),
    ("pair_read_different_primaries", 0, "placement", "different primaries"),
    ("cross_key_read_first", 1, "issued1", "required order"),
    ("cross_key_write_first", 0, "issued1", "required order"),
    ("competing_pair_writes", 2, "read", "recorded operations"),
    ("intermediate_read", 0, "started1", "required order"),
    ("read_around_rollback", 0, "rollback", "successful rollback response"),
    ("same_key_real_time", 1, "edge", "completion must precede"),
    ("cross_key_real_time", 1, "edge", "completion must precede"),
    ("cross_key_real_time", 2, "bridge", "observe the second writer's append"),
])
def check_each_scenario_requires_its_witness(scenario, role, missing, reason):
    attempts = _case(scenario)
    same_primary = scenario == "pair_read_same_primary"
    report, gaps = _report(scenario, attempts, same_primary=same_primary)
    assert not gaps
    assert report["count"] == 1
    assert report["witnesses"][0][_ROLES[scenario][0]]["invocationIndex"] == 1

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

    report, gaps = _report(scenario, attempts, same_primary=same_primary)
    assert report["count"] == 0
    assert reason in gaps[0]


def check_competing_reader_cannot_count_as_appender():
    attempts = _case("competing_appends")
    attempts[1] = _tx(10, 40, RX, issued0=15)
    assert _report("competing_appends", attempts)[0]["count"] == 0


def check_unknown_outcome_cannot_count_as_confirmed_rollback():
    attempts = _case("read_around_rollback")
    _, events = attempts[0]
    events["outcome"] = events["outcome"]._replace(outcome="info")
    assert _report("read_around_rollback", attempts)[0]["count"] == 0

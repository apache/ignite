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

"""Verifies the calls, observed versions and outcomes of the stable scenarios."""

from itertools import zip_longest
from typing import NamedTuple


class Event(NamedTuple):
    """A transaction event in the journal's publication order."""

    index: int
    time: int
    outcome: str
    operations: list


# The operations use fresh keys x and y. A trailing ! requires a rollback, ? allows a conflict.
_PAIR_READ = {"writer": "ax ay", "reader": "rx ry"}
_PAIR_PRIMARY = {"pair_read_same_primary": True, "pair_read_different_primaries": False}
_SHAPES = {
    "competing_appends": {"writer": "rx ax", "contender": "rx ax", "first_reader": "rx", "second_reader": "rx"},
    "repeat_read": {"reader": "rx rx", "writer": "ax"},
    "read_own_write": {"writer": "rx ax rx"},
    "pair_read_same_primary": _PAIR_READ,
    "pair_read_different_primaries": _PAIR_READ,
    "cross_key_read_first": {"first_key_transaction": "rx ay?", "second_key_transaction": "ry ax?"},
    "cross_key_write_first": {"first_key_transaction": "ax ry?", "second_key_transaction": "ay rx?"},
    "competing_pair_writes": {"writer": "ax ay", "contender": "ax ay", "reader": "rx ry"},
    "intermediate_read": {"writer": "ax ax", "reader": "rx"},
    "read_around_rollback": {"writer": "ax!", "overlapping_reader": "rx", "later_reader": "rx"},
    "same_key_real_time": {"first_writer": "ax", "reader": "rx"},
    "cross_key_real_time": {"first_writer": "ax", "second_writer": "ay", "reader": "rx ry"},
}
_PAIR_READ_ORDER = ("writer.returned1 reader.issued0 writer.commit",)
_CROSS_ATTEMPTS = ("first_key_transaction.returned0 second_key_transaction.issued1",
                   "second_key_transaction.returned0 first_key_transaction.issued1")
_ORDER = {
    "competing_appends": ("writer.returned0 contender.issued0 writer.commit",
                          "writer.outcome first_reader.invoke", "writer.outcome second_reader.invoke",
                          "contender.outcome first_reader.invoke", "contender.outcome second_reader.invoke"),
    "repeat_read": ("reader.returned0 writer.issued0 reader.started1",),
    "pair_read_same_primary": _PAIR_READ_ORDER,
    "pair_read_different_primaries": _PAIR_READ_ORDER,
    "cross_key_read_first": _CROSS_ATTEMPTS,
    "cross_key_write_first": _CROSS_ATTEMPTS,
    "competing_pair_writes": ("writer.returned0 contender.issued0 writer.commit",
                              "writer.outcome reader.invoke", "contender.outcome reader.invoke"),
    "intermediate_read": ("writer.returned0 reader.issued0 writer.started1",),
    "read_around_rollback": ("writer.returned0 overlapping_reader.issued0 writer.rollback",
                             "writer.rollback writer.rolledBack later_reader.invoke"),
    "cross_key_real_time": ("first_writer.returned0 reader.issued0 first_writer.commit",
                            "second_writer.outcome reader.issued1"),
}


def scenario_coverage(scenarios, journal, placements, profile_own_write=None):
    """Returns scenario witnesses and missing conditions for the combined run."""
    coverage, gaps = {}, []
    for scenario, shapes in _SHAPES.items():
        roles = scenarios.get(scenario, {})
        events = {role: journal.get(trace["process"], {}) for role, trace in roles.items()}
        reason = _missing_evidence(scenario, shapes, roles, events, placements or {})
        witnesses = []
        if reason is None:
            witnesses.append({
                role: dict(trace, invocationIndex=events[role]["invoke"].index,
                           outcomeIndex=events[role]["outcome"].index, outcome=events[role]["outcome"].outcome,
                           operations=events[role]["outcome"].operations)
                for role, trace in roles.items()
            })
        profile_count = 0
        if scenario == "read_own_write" and profile_own_write is not None:
            profile_count, example = profile_own_write
            witnesses.append({"profile": example})
        count = int(reason is None) + profile_count
        coverage[scenario] = {"count": count, "witnesses": witnesses}
        if reason is None and scenario in _PAIR_PRIMARY:
            writes = events["writer"]["outcome"].operations
            coverage[scenario]["primaryOwners"] = {key: placements[key][1] for _, key, _ in writes}
        if not count:
            gaps.append(f"{scenario} unexercised: {reason}")
    return coverage, gaps


def _missing_evidence(scenario, shapes, roles, events, placements):
    keys, appends = {}, set()
    if shapes.keys() != roles.keys():
        return "missing directed transaction roles"
    if len({trace["process"] for trace in roles.values()}) != len(shapes):
        return "transaction roles share a process"

    for role, shape in shapes.items():
        invoke, outcome = (events[role].get(stage) for stage in ("invoke", "outcome"))
        if invoke is None or outcome is None or invoke.index >= outcome.index:
            return f"{role} needs a complete transaction"
        allowed = {"!": ("fail",), "?": ("ok", "fail")}.get(shape[-1], ("ok",))
        if outcome.outcome not in allowed:
            return f"{role} needs {' or '.join(allowed)} outcome"
        if not _matches_operations(shape.rstrip("!?"), invoke.operations, outcome, keys, appends):
            operations = ", ".join(f"{'read' if kind == 'r' else 'append to'} {key}"
                                   for kind, key in shape.rstrip("!?").split())
            return f"{role} needs the recorded operations {operations}"
        if shape.endswith("?") and not outcome.operations:
            return f"{role} needs its first completed operation"
        if shape.endswith("!") and "rolledBack" not in roles[role]:
            return f"{role} needs a successful rollback response"
        if shape.endswith("!") and len(outcome.operations) != len(invoke.operations):
            return f"{role} needs the staged write before rollback"

    if scenario in _PAIR_PRIMARY:
        x, y = (placements.get(keys[key]) for key in ("x", "y"))
        if x is None or y is None or (x[1] == y[1]) != _PAIR_PRIMARY[scenario]:
            expected = "the same primary" if _PAIR_PRIMARY[scenario] else "different primaries"
            return f"the write keys need {expected}"

    for chain in _ORDER.get(scenario, ()):
        times = [_time(*ref.split("."), roles, events) for ref in chain.split()]
        if None in times or any(a >= b for a, b in zip(times, times[1:])):
            return f"required order {chain.replace(' ', ' < ')}"

    if scenario in ("same_key_real_time", "cross_key_real_time"):
        workers = {trace.get("worker") for trace in roles.values()}
        if None in workers or len(workers) != len(shapes):
            return "transaction roles need distinct workers"
        successor = "reader" if scenario == "same_key_real_time" else "second_writer"
        if events["first_writer"]["outcome"].index >= events[successor]["invoke"].index:
            return f"first_writer completion must precede {successor} invocation"
    if scenario == "cross_key_real_time":
        if events["reader"]["invoke"].index >= events["first_writer"]["outcome"].index:
            return "the reader must overlap the first writer"
        token = events["second_writer"]["outcome"].operations[0][2]
        seen = events["reader"]["outcome"].operations[1][2]
        if token not in seen[1:-1].split():
            return "the reader must observe the second writer's append"
    return None


def _matches_operations(shape, planned, outcome, keys, appends):
    commands = shape.split()
    if len(commands) != len(planned):
        return False
    for command, operation, actual in zip_longest(commands, planned, outcome.operations):
        if command is None:
            return False
        kind, key, value = operation
        if kind != ("r" if command[0] == "r" else "append") or keys.setdefault(command[1], key) != key:
            return False
        if kind == "append":
            if (key, value) in appends:
                return False
            appends.add((key, value))
        if actual is None:
            if outcome.outcome == "ok":
                return False
            continue
        if actual[:2] != operation[:2]:
            return False
        if kind == "append":
            if actual[2] != value:
                return False
        elif not actual[2].startswith("["):
            return False
    return len(set(keys.values())) == len(keys)


def _time(role, stage, roles, events):
    if stage in ("invoke", "outcome"):
        return events[role][stage].time
    return roles[role].get(stage)


def reads_own_write(operations):
    """Finds a read, append and read of one key without judging the returned versions."""
    return any(a[:2] == c[:2] and a[0] == "r" and b[:2] == ("append", a[1])
               for a, b, c in zip(operations, operations[1:], operations[2:]))

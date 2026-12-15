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


# The operation shape on fresh keys x and y. A trailing ! requires a rollback, ? allows a conflict.
_SHAPES = {
    "C1": ("rx ax", "rx ax", "rx", "rx"),
    "C2": ("rx rx", "ax"),
    "C3": ("rx ax rx",),
    "C4.same-primary": ("ax ay", "rx ry"),
    "C4.different-primaries": ("ax ay", "rx ry"),
    "C5.read-first": ("rx ay?", "ry ax?"),
    "C5.write-first": ("ax ry?", "ay rx?"),
    "C6": ("ax ay", "ax ay", "rx ry"),
    "C7": ("ax ax", "rx"),
    "C8": ("ax!", "rx", "rx"),
    "RT1": ("ax", "rx"),
    "RT2": ("ax", "ay", "rx ry"),
}
_PAIR_READS = ("A.returned1 B.issued0 A.commit",)
_CROSS_ATTEMPTS = ("A.returned0 B.issued1", "B.returned0 A.issued1")
_ORDER = {
    "C1": ("A.returned0 B.issued0 A.commit", "A.outcome C.invoke", "A.outcome D.invoke",
           "B.outcome C.invoke", "B.outcome D.invoke"),
    "C2": ("A.returned0 B.issued0 A.started1",),
    "C4.same-primary": _PAIR_READS,
    "C4.different-primaries": _PAIR_READS,
    "C5.read-first": _CROSS_ATTEMPTS,
    "C5.write-first": _CROSS_ATTEMPTS,
    "C6": ("A.returned0 B.issued0 A.commit", "A.outcome C.invoke", "B.outcome C.invoke"),
    "C7": ("A.returned0 B.issued0 A.started1",),
    "C8": ("A.returned0 B.issued0 A.rollback A.rolledBack C.invoke",),
    "RT2": ("A.returned0 C.issued0 A.commit", "B.outcome C.issued1"),
}


def scenario_coverage(scenarios, journal, placements, profile_c3=None):
    """Returns per-row witnesses and missing conditions for the combined run."""
    coverage, gaps = {}, []
    for row, shapes in _SHAPES.items():
        roles = scenarios.get(row, {})
        events = {role: journal.get(trace["process"], {}) for role, trace in roles.items()}
        reason = _missing_evidence(row, shapes, roles, events, placements or {})
        witnesses = []
        if reason is None:
            witnesses.append({
                role: dict(trace, invocationIndex=events[role]["invoke"].index,
                           outcomeIndex=events[role]["outcome"].index, outcome=events[role]["outcome"].outcome,
                           operations=events[role]["outcome"].operations)
                for role, trace in roles.items()
            })
        profile_count = 0
        if row == "C3" and profile_c3 is not None:
            profile_count, example = profile_c3
            witnesses.append({"profile": example})
        count = int(reason is None) + profile_count
        coverage[row] = {"count": count, "witnesses": witnesses}
        if reason is None and row.startswith("C4."):
            coverage[row]["primaryOwners"] = {key: placements[key][1]
                                              for _, key, _ in events["A"]["outcome"].operations}
        if not count:
            gaps.append(f"{row} unexercised: {reason}")
    return coverage, gaps


def _missing_evidence(row, shapes, roles, events, placements):
    keys, appends = {}, set()
    expected_roles = "ABCD"[:len(shapes)]
    if set(expected_roles) != roles.keys():
        return "missing directed transaction roles"
    if len({trace["process"] for trace in roles.values()}) != len(shapes):
        return "transaction roles share a process"

    for role, shape in zip(expected_roles, shapes):
        invoke, outcome = (events[role].get(stage) for stage in ("invoke", "outcome"))
        if invoke is None or outcome is None or invoke.index >= outcome.index:
            return f"{role} needs a complete transaction"
        allowed = {"!": ("fail",), "?": ("ok", "fail")}.get(shape[-1], ("ok",))
        if outcome.outcome not in allowed:
            return f"{role} needs {' or '.join(allowed)} outcome"
        if not _matches_operations(shape.rstrip("!?"), invoke.operations, outcome, keys, appends):
            return f"{role} needs the recorded operations {shape.rstrip('!?')}"
        if shape.endswith("?") and not outcome.operations:
            return f"{role} needs its first completed operation"
        if shape.endswith("!") and "rolledBack" not in roles[role]:
            return f"{role} needs a successful rollback response"
        if shape.endswith("!") and len(outcome.operations) != len(invoke.operations):
            return f"{role} needs the staged write before rollback"

    if row.startswith("C4."):
        x, y = (placements.get(keys[key]) for key in ("x", "y"))
        if x is None or y is None or (x[1] == y[1]) != (row == "C4.same-primary"):
            return f"write keys need {row.split('.')[1]} placement"

    for chain in _ORDER.get(row, ()):
        times = [_time(*ref.split("."), roles, events) for ref in chain.split()]
        if None in times or any(a >= b for a, b in zip(times, times[1:])):
            return f"required order {chain.replace(' ', ' < ')}"

    if row in ("RT1", "RT2"):
        workers = {trace.get("worker") for trace in roles.values()}
        if None in workers or len(workers) != len(shapes):
            return "transaction roles need distinct workers"
        if events["A"]["outcome"].index >= events["B"]["invoke"].index:
            return "A's completion must precede B's invocation"
    if row == "RT2":
        if events["C"]["invoke"].index >= events["A"]["outcome"].index:
            return "C must overlap A"
        token = events["B"]["outcome"].operations[0][2]
        seen = events["C"]["outcome"].operations[1][2]
        if token not in seen[1:-1].split():
            return "C must observe B's append to y"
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

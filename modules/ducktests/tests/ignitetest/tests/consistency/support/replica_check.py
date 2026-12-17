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

"""Runs and interprets the independent replica verification."""

from ignitetest.services.utils.control_utility import ControlUtility, ControlUtilityError
from ignitetest.services.utils.elle.checker import FAIL, INCOMPLETE, PASS, REMOTE_ERRORS, Issue, Verdict
from ignitetest.tests.consistency.support.verdict import run_verdict


def replica_verdict(output):
    """Classifies idle_verify output, giving known conflicts priority over skipped partitions."""
    lines = [line.strip() for line in output.splitlines()]
    partial = [line for line in lines if line.startswith(("Verification was skipped", "Possible results are not full"))]
    conflicts = [line for line in lines if "conflict partitions has been found:" in line]

    gaps = [Issue(INCOMPLETE, "REPLICA_VERIFICATION", f"idle_verify: {line}") for line in partial]

    if conflicts:
        conflict = Issue(FAIL, "REPLICA_CONFLICT", "idle_verify: " + "; ".join(conflicts))

        return Verdict(FAIL, (conflict, *gaps))

    if gaps:
        return Verdict(INCOMPLETE, tuple(gaps))

    if any("no conflicts have been found." in line for line in lines):
        return Verdict(PASS)

    detail = next((line for line in lines if line.startswith("The check procedure failed")), "no result")

    return Verdict.problem(INCOMPLETE, "REPLICA_VERIFICATION", f"idle_verify: {detail}")


def verify_replicas(servers):
    """Compares replicas on the idle cluster before stopping the servers."""
    expected = len(servers.nodes)
    gaps = []

    try:
        alive = servers.alive_nodes

        if not alive:
            return Verdict.problem(INCOMPLETE, "CLUSTER_STATE", "idle_verify: no live servers")

        if len(alive) != expected:
            reason = f"before idle_verify: {len(alive)} of {expected} servers alive"
            gaps.append(Issue(INCOMPLETE, "CLUSTER_STATE", reason))

        # A partial cluster can still report a conflict. Use a node from the same snapshot.
        output = ControlUtility(servers).run("--cache idle_verify", node=alive[0])
    except ControlUtilityError as error:
        # The success line can precede a list of skipped partitions.
        gaps.append(Issue(INCOMPLETE, "REPLICA_VERIFICATION", f"idle_verify: exit code {error.exit_status}"))
        output = error.msg
    except REMOTE_ERRORS as error:
        gaps.append(Issue(INCOMPLETE, "REPLICA_VERIFICATION", f"idle_verify: {type(error).__name__}"))

        return Verdict(INCOMPLETE, tuple(gaps))

    try:
        remaining = len(servers.alive_nodes)

        if remaining != expected:
            reason = f"after idle_verify: {remaining} of {expected} servers alive"
            gaps.append(Issue(INCOMPLETE, "CLUSTER_STATE", reason))
    except REMOTE_ERRORS as error:
        gaps.append(Issue(INCOMPLETE, "REPLICA_VERIFICATION", f"after idle_verify: {type(error).__name__}"))

    return run_verdict(replica_verdict(output), gaps)

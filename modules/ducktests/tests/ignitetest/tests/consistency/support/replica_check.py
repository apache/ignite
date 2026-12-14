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

from ducktape.cluster.remoteaccount import RemoteAccountError
from ducktape.errors import TimeoutError
from paramiko import SSHException

from ignitetest.services.utils.control_utility import ControlUtility, ControlUtilityError
from ignitetest.services.utils.elle.checker import FAIL, INCOMPLETE, PASS, Verdict


def replica_verdict(output):
    """Classifies idle_verify output, giving known conflicts priority over skipped partitions."""
    lines = [line.strip() for line in output.splitlines()]
    partial = [line for line in lines if line.startswith(("Verification was skipped", "Possible results are not full"))]
    conflicts = [line for line in lines if "conflict partitions has been found:" in line]

    if conflicts:
        return Verdict(FAIL, "idle_verify: " + "; ".join(conflicts + partial), frozenset())
    if partial:
        return Verdict(INCOMPLETE, "idle_verify: " + "; ".join(partial), frozenset())
    if any("no conflicts have been found." in line for line in lines):
        return Verdict(PASS, "", frozenset())

    detail = next((line for line in lines if line.startswith("The check procedure failed")), "no result")
    return Verdict(INCOMPLETE, f"idle_verify: {detail}", frozenset())


def verify_replicas(servers):
    """Compares replicas on the idle cluster before stopping the servers."""
    try:
        if not servers.alive_nodes:
            return replica_verdict("")

        output = ControlUtility(servers).idle_verify()
    except AssertionError as error:
        # The existing helper asserts its success line and includes the command output.
        output = str(error)
    except ControlUtilityError as error:
        output = error.msg
    except (OSError, RemoteAccountError, SSHException, TimeoutError) as error:
        return Verdict(INCOMPLETE, f"idle_verify: {type(error).__name__}", frozenset())

    return replica_verdict(output)

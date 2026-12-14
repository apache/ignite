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

"""Checks replica verification results, including partial responses."""

from unittest.mock import Mock

from paramiko import SSHException

from ignitetest.services.utils.elle.checker import FAIL, INCOMPLETE, PASS
from ignitetest.tests.consistency.support import replica_check
from ignitetest.tests.consistency.support.replica_check import replica_verdict


def check_clean_replicas():
    """A successful complete comparison passes."""
    result = replica_verdict("The check procedure has finished, no conflicts have been found.")
    assert result.status == PASS


def check_replicas_skipped():
    """A success line may be followed by a list of skipped partitions."""
    result = replica_verdict("The check procedure has finished, no conflicts have been found.\n"
                             "Verification was skipped for 374 LOST partitions:")
    assert result.status == INCOMPLETE
    assert "374 LOST" in result.reason


def check_replica_conflict_with_skips():
    """A verified conflict survives a partial comparison."""
    result = replica_verdict("The check procedure has failed, conflict partitions has been found: "
                             "[counterConflicts=1, hashConflicts=0]\n"
                             "Verification was skipped for 374 LOST partitions:")
    assert result.status == FAIL
    assert "counterConflicts=1" in result.reason
    assert "374 LOST" in result.reason


def check_replica_check_without_result():
    """An unavailable result makes replica evidence incomplete."""
    result = replica_verdict("The check procedure failed on 2 nodes.")
    assert result.status == INCOMPLETE


def check_replica_connection_error_is_incomplete(monkeypatch):
    control = Mock()
    control.idle_verify.side_effect = SSHException("channel closed")
    monkeypatch.setattr(replica_check, "ControlUtility", Mock(return_value=control))

    result = replica_check.verify_replicas(Mock(alive_nodes=[object()]))

    assert result.status == INCOMPLETE
    assert result.reason == "idle_verify: SSHException"

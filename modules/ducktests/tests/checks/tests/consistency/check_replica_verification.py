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

from unittest.mock import Mock, PropertyMock

import pytest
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
    assert [issue.category for issue in result.issues] == ["REPLICA_CONFLICT", "REPLICA_VERIFICATION"]
    assert "counterConflicts=1" in result.reason
    assert "374 LOST" in result.reason


def check_replica_check_without_result():
    """An unavailable result makes replica evidence incomplete."""
    result = replica_verdict("The check procedure failed on 2 nodes.")

    assert result.status == INCOMPLETE


@pytest.mark.parametrize("error", [SSHException("channel closed"), EOFError()])
def check_replica_connection_error_is_incomplete(monkeypatch, error):
    control = Mock()
    control.run.side_effect = error
    monkeypatch.setattr(replica_check, "ControlUtility", Mock(return_value=control))

    nodes = [Mock(), Mock(), Mock()]
    result = replica_check.verify_replicas(Mock(nodes=nodes, alive_nodes=nodes))

    assert result.status == INCOMPLETE
    assert result.reason == f"idle_verify: {type(error).__name__}"


def check_no_live_server(monkeypatch):
    control = Mock()
    monkeypatch.setattr(replica_check, "ControlUtility", control)

    result = replica_check.verify_replicas(Mock(nodes=[Mock()] * 3, alive_nodes=[]))

    assert result.status == INCOMPLETE
    assert "no live servers" in result.reason
    control.assert_not_called()


@pytest.mark.parametrize("before,after", [(2, 3), (2, 2), (3, 2), (3, 3)])
@pytest.mark.parametrize("conflict", [True, False])
def check_replica_verification_requires_all_servers(monkeypatch, before, after, conflict):
    nodes = [Mock(), Mock(), Mock()]
    servers = Mock(nodes=nodes)
    type(servers).alive_nodes = PropertyMock(side_effect=[nodes[:before], nodes[:after]])
    control = Mock()
    control.run.return_value = ("The check procedure has failed, conflict partitions has been found: [hashConflicts=1]"
                                if conflict else "The check procedure has finished, no conflicts have been found.")
    monkeypatch.setattr(replica_check, "ControlUtility", Mock(return_value=control))

    result = replica_check.verify_replicas(servers)

    control.run.assert_called_once_with("--cache idle_verify", node=nodes[0])

    if conflict:
        assert result.status == FAIL
        assert "hashConflicts=1" in result.reason
    else:
        assert result.status == (PASS if before == after == 3 else INCOMPLETE)

    if before < 3 or after < 3:
        assert "2 of 3" in result.reason


@pytest.mark.parametrize("output,expected", [
    ("The check procedure has finished, no conflicts have been found.", INCOMPLETE),
    ("The check procedure has failed, conflict partitions has been found: [hashConflicts=1]", FAIL),
])
def check_missing_exit_status_after_result_line(monkeypatch, output, expected):
    """The channel can close before idle_verify lists skipped partitions."""
    nodes = [Mock(), Mock(), Mock()]
    control = Mock()
    control.run.side_effect = replica_check.ControlUtilityError(nodes[0].account, "idle_verify", -1, output)
    monkeypatch.setattr(replica_check, "ControlUtility", Mock(return_value=control))

    result = replica_check.verify_replicas(Mock(nodes=nodes, alive_nodes=nodes))

    assert result.status == expected
    assert "exit code -1" in result.reason

    if expected == FAIL:
        assert "hashConflicts=1" in result.reason


def check_replica_conflict_survives_disconnect_after_verification(monkeypatch):
    nodes = [Mock(), Mock(), Mock()]
    servers = Mock(nodes=nodes)
    type(servers).alive_nodes = PropertyMock(side_effect=[nodes, EOFError()])
    control = Mock()
    output = "The check procedure has failed, conflict partitions has been found: [hashConflicts=1]"
    control.run.side_effect = replica_check.ControlUtilityError(nodes[0].account, "idle_verify", 1, output)
    monkeypatch.setattr(replica_check, "ControlUtility", Mock(return_value=control))

    result = replica_check.verify_replicas(servers)

    assert result.status == FAIL
    assert "hashConflicts=1" in result.reason and "EOFError" in result.reason

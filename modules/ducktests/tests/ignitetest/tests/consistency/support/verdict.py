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

"""Combines the history verdict with the scenario checks."""

from ignitetest.services.utils.elle.checker import FAIL, INCOMPLETE, PASS, Verdict


def run_verdict(checked, *, incomplete=(), failures=(), history_write_error=False):
    """Combines the history verdict with independent checks and the evidence available for the run."""
    gaps = list(incomplete)
    independent = list(failures)
    if history_write_error:
        gaps.append("history write error")

    details = independent + gaps
    if checked.reason:
        details.append(f"unusable history: {checked.reason}" if history_write_error else checked.reason)

    anomalies = frozenset() if history_write_error else checked.anomalies
    if independent or (checked.status == FAIL and not history_write_error):
        return Verdict(FAIL, "; ".join(details), anomalies)
    if gaps:
        return Verdict(INCOMPLETE, "; ".join(details), anomalies)

    return checked


def assert_pass(result):
    """Applies the same verdict to scenarios and known-answer histories."""
    assert result.status == PASS, f"{result.status}: {result.reason}"

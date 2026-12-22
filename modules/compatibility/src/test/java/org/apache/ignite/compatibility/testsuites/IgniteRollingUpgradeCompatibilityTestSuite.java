/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ignite.compatibility.testsuites;

import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeClusterLifecycleTest;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeControlUtilityTest;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeUnderLoadTest;
import org.junit.runner.RunWith;
import org.junit.runners.Suite;

/**
 * Tests {@link RollingUpgradeUnderLoadTest client workloads}, {@link RollingUpgradeClusterLifecycleTest cluster lifecycle}
 * and {@link RollingUpgradeControlUtilityTest control utility commands} during rolling upgrades and rollbacks.
 * <p>
 * By default, the suite compares the previous Ignite minor release line with the current checkout.
 * Override the versions with {@code ru.source.version} and {@code ru.target.version}.
 * Concurrent runs on one host need separate build directories and distinct {@code ru.port.offset} values
 * at least five ports apart (default: 200).
 * <p>
 * This suite supports RU/RD from Ignite 2.19.0. Ignite 2.18 uses an incompatible TCP discovery protocol.
 * <p>
 * For 2.19 to 2.20, neither SQL engine introduces a statement gated by RU finalization, and the control
 * utility registers no new command. The negative checks for such operations do not apply to this pair.
 * The snapshot status check verifies the result format of an existing command.
 * <p>
 * Install unpublished snapshots locally, then run from the repository root:
 * <pre>{@code
 * mvn install -pl modules/compatibility -am -DskipTests
 * mvn test -pl modules/compatibility -Dtest=IgniteRollingUpgradeCompatibilityTestSuite -DFORK_COUNT_SET_TO_1
 * }</pre>
 */
@RunWith(Suite.class)
@Suite.SuiteClasses({
    RollingUpgradeUnderLoadTest.class,
    RollingUpgradeClusterLifecycleTest.class,
    RollingUpgradeControlUtilityTest.class
})
public class IgniteRollingUpgradeCompatibilityTestSuite {
    // No-op.
}

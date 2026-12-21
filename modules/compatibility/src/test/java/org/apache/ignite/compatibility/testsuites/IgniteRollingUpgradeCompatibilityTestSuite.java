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
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeScenarioTest;
import org.junit.runner.RunWith;
import org.junit.runners.Suite;

/**
 * Rolling upgrade (RU) and rollback (RD) integration tests. Each node runs in a separate JVM.
 * <ul>
 *     <li>{@link RollingUpgradeScenarioTest} runs cache, query, subscription, compute and service workloads
 *         while servers are replaced in in-memory, persistent and mixed clusters.</li>
 *     <li>{@link RollingUpgradeClusterLifecycleTest} activates and deactivates the cluster through client nodes,
 *         thin clients and the control utility, then restarts servers without changing their versions.</li>
 *     <li>{@link RollingUpgradeControlUtilityTest} checks replica consistency, read repair, snapshots and dumps
 *         on an idle cluster.</li>
 * </ul>
 * Run the suite from the Ignite repository root (PowerShell):
 * <pre>{@code
 * mvn test -pl modules/compatibility -am '-Dtest=IgniteRollingUpgradeCompatibilityTestSuite' `
 *     '-Dru.source.version=2.19.0-SNAPSHOT' '-Dru.target.version=2.20.0-SNAPSHOT' `
 *     '-Dsurefire.failIfNoSpecifiedTests=false' '-DFORK_COUNT_SET_TO_1'
 * }</pre>
 * To run one class, replace the suite name in {@code -Dtest} with its simple name, e.g. {@code RollingUpgradeScenarioTest}.
 * <p>
 * Set {@code ru.source.version} to the initial version X and {@code ru.target.version} to the upgrade target Y.
 * Use the same pair for RU and RD: RU completes the upgrade to Y, while RD switches back to X after upgrading
 * two of the three servers. Both versions must be Ignite 2 releases with {@code 2.18.0 <= X < Y} in the same
 * or adjacent minor release lines.
 * <p>
 * Y defaults to the checkout version. If X is omitted, the suite selects the latest compatible earlier release
 * listed in {@code IgniteReleasedVersion}. Specify X explicitly when no such release is listed.
 * Versions other than the checkout must be resolvable by Maven. For an unpublished snapshot, run
 * {@code mvn install -pl modules/calcite,modules/indexing,modules/spring,modules/control-utility -am -DskipTests} in its checkout first.
 */
@RunWith(Suite.class)
@Suite.SuiteClasses({
    RollingUpgradeScenarioTest.class,
    RollingUpgradeClusterLifecycleTest.class,
    RollingUpgradeControlUtilityTest.class
})
public class IgniteRollingUpgradeCompatibilityTestSuite {
}

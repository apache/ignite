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

import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeCacheTest;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeClusterLifecycleTest;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeComputeAndServiceTest;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeControlUtilityTest;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeScanAndTextQueryTest;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeSqlTest;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeSubscriptionTest;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeThinQueryTest;
import org.junit.runner.RunWith;
import org.junit.runners.Suite;

/**
 * Tests rolling upgrades and rollbacks under load from the previous Ignite minor version to the current build.
 * The minimum source is the staged 2.18.1 build of commit {@code 86943b54d24}.
 * Install it locally or pass {@code -s settings.xml} with its repository in an active Maven profile.
 * <p>
 * Ignite 2.18.0 accepts 2.19.0 as a rolling upgrade target without {@code --force}. However, 2.19.0 changed
 * TCP discovery message serialization and the {@code IGNITE_HEADER} value from {@code 0x0049474E} to {@code 0x0149474E}.
 * A 2.18.0 server rejects the new header before checking the joining node's version. Even with version validation
 * disabled, neither a 2.19.0 server nor a 2.19.0 thick client can join a 2.18.0 cluster.
 * <p>
 * Override the defaults with {@code ru.source.version} and {@code ru.target.version}.
 * The 2.19 to 2.20 pair has no identified new SQL syntax or control command that requires RU finalization.
 * Run from the repository root with unpublished snapshots installed locally:
 * <pre>{@code
 * mvn install -pl modules/compatibility -am -DskipTests
 * mvn test -pl modules/compatibility -Dtest=IgniteRollingUpgradeCompatibilityTestSuite -DFORK_COUNT_SET_TO_1
 * }</pre>
 * {@code ru.scenarios} filters only {@link RollingUpgradeCacheTest}. To run just one cache scenario:
 * <pre>{@code
 * mvn test -pl modules/compatibility -Dtest=RollingUpgradeCacheTest "-Dru.scenarios=RU_IN_MEMORY" -DFORK_COUNT_SET_TO_1
 * }</pre>
 */
@RunWith(Suite.class)
@Suite.SuiteClasses({
    RollingUpgradeCacheTest.class,
    RollingUpgradeComputeAndServiceTest.class,
    RollingUpgradeScanAndTextQueryTest.class,
    RollingUpgradeSqlTest.class,
    RollingUpgradeThinQueryTest.class,
    RollingUpgradeSubscriptionTest.class,
    RollingUpgradeClusterLifecycleTest.class,
    RollingUpgradeControlUtilityTest.class
})
public class IgniteRollingUpgradeCompatibilityTestSuite {
    // No-op.
}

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

package org.apache.ignite.compatibility.ru.scenarios;

import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.internal.processors.rollingupgrade.RollingUpgradeProcessor;

/**
 * Adapts the RU processor API introduced in Ignite 2.19. Ignite 2.18 requires an explicit target version
 * and uses different method names. Its child JVM loads the adapter compiled against its own core JAR
 * by {@link AbstractRollingUpgradeTest#getProcessClasspath(String)}.
 */
class RollingUpgradeApi implements RollingUpgradeNode.UpgradeApi {
    /** {@inheritDoc} */
    @Override public void enable(RollingUpgradeProcessor proc, String target) throws IgniteCheckedException {
        proc.enableVersionUpgrade();
    }

    /** {@inheritDoc} */
    @Override public void finish(RollingUpgradeProcessor proc) throws IgniteCheckedException {
        proc.finalizeClusterVersion();
    }

    /** {@inheritDoc} */
    @Override public boolean enabled(RollingUpgradeProcessor proc) {
        return proc.isVersionUpgradeEnabled();
    }
}

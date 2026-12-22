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
import org.apache.ignite.lang.IgniteProductVersion;

/** Direct calls to the Ignite 2.18 RU processor, compiled against the same contract as the current adapter. */
class RollingUpgradeApi implements RollingUpgradeNode.UpgradeApi {
    /** {@inheritDoc} */
    @Override public void enable(RollingUpgradeProcessor proc, String target) throws IgniteCheckedException {
        proc.enable(IgniteProductVersion.fromString(target), false);
    }

    /** {@inheritDoc} */
    @Override public void finish(RollingUpgradeProcessor proc) throws IgniteCheckedException {
        proc.disable();
    }

    /** {@inheritDoc} */
    @Override public boolean enabled(RollingUpgradeProcessor proc) {
        return proc.enabled();
    }
}

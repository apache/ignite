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

import java.util.List;
import org.apache.ignite.Ignition;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.configuration.ClientConfiguration;
import org.junit.Test;

import static org.apache.ignite.cluster.ClusterState.ACTIVE;
import static org.apache.ignite.cluster.ClusterState.INACTIVE;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage.IN_MEMORY;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.serverAddresses;

/** Deactivation stops caches, so run state changes and restarts without concurrent cache operations. */
public class RollingUpgradeClusterLifecycleTest extends AbstractRollingUpgradeControlUtilityTest {
    /** Exercise the state API on every controlled topology during upgrade. */
    @Test
    public void testUpgrade() throws Exception {
        runScenario(new RollingUpgradeConfig(IN_MEMORY), false, new ControlState(), new ClientState());
    }

    /** Exercise the same operations while returning to the source build. */
    @Test
    public void testRollback() throws Exception {
        runScenario(new RollingUpgradeConfig(IN_MEMORY), true, new ControlState(), new ClientState());
    }

    /** Restart one server of each build present after the state checks have completed. */
    @Override protected void checkCluster() throws Exception {
        super.checkCluster();
        restartServer(false);
        restartServer(true);
    }

    /** Each live client changes state through both interfaces, observing the result through the other. */
    private static class ClientState extends Workload {
        /** Thin client on the same classpath as the client node. */
        private IgniteClient thin;

        /** {@inheritDoc} */
        @Override void start(RollingUpgradeNode ctx) {
            thin = Ignition.startClient(new ClientConfiguration().setAddresses(serverAddresses()));
        }

        /** {@inheritDoc} */
        @Override void check(RollingUpgradeNode ctx) {
            assertEquals(ACTIVE, ctx.node().cluster().state());

            for (ClusterState state : List.of(INACTIVE, ACTIVE)) {
                ctx.node().cluster().state(state);
                assertEquals(state, thin.cluster().state());
            }

            for (ClusterState state : List.of(INACTIVE, ACTIVE)) {
                thin.cluster().state(state);
                assertEquals(state, ctx.node().cluster().state());
            }
        }

        /** {@inheritDoc} */
        @Override void stop() {
            if (thin != null)
                thin.close();
        }
    }

    /** Run the control command once per step and verify actual state independently of CLI output. */
    private static class ControlState extends Workload {
        /** {@inheritDoc} */
        @Override void check(RollingUpgradeNode ctx) {
            control(ctx, "--set-state", "INACTIVE", "--force");
            assertEquals(INACTIVE, ctx.node().cluster().state());
            control(ctx, "--set-state", "ACTIVE");
            assertEquals(ACTIVE, ctx.node().cluster().state());
        }
    }
}

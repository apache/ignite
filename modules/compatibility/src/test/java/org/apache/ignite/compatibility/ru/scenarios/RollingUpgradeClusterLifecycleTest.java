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
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.ClientConfiguration;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

import static org.apache.ignite.cluster.ClusterState.ACTIVE;
import static org.apache.ignite.cluster.ClusterState.INACTIVE;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.PARTS;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.SERVER_COUNT;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage.IN_MEMORY;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage.PDS;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.serverAddresses;

/** Tests cluster activation, deactivation and same-version server restarts during RU/RD. */
@RunWith(Parameterized.class)
public class RollingUpgradeClusterLifecycleTest extends AbstractRollingUpgradeControlUtilityTest {
    /** @return Storage modes for cluster state changes and restarts. */
    @Parameters(name = "storage={0}")
    public static List<Storage> parameters() {
        return List.of(IN_MEMORY, PDS);
    }

    /** Tests cluster activation and deactivation on each topology during upgrade. */
    @Test
    public void testUpgrade() throws Exception {
        runScenario(new RollingUpgradeConfig(storage), false, new ControlState(), new ClientState(storage));
    }

    /** Tests cluster activation and deactivation while rolling back to the source version. */
    @Test
    public void testRollback() throws Exception {
        runScenario(new RollingUpgradeConfig(storage), true, new ControlState(), new ClientState(storage));
    }

    /** Restarts one server of each version present after the cluster state checks. */
    @Override protected void checkCluster() throws Exception {
        super.checkCluster();

        restartServer(false);

        restartServer(true);
    }

    /** Each live client changes state through both interfaces, observing the result through the other. */
    private static class ClientState extends Workload {
        /** Persistent cache for state changes and restarts. */
        private static final String CACHE = "ru-state";

        /** Server storage mode. */
        private final Storage storage;

        /** Thin client on the same classpath as the client node. */
        private IgniteClient thin;

        /** @param storage Server storage mode. */
        private ClientState(Storage storage) {
            this.storage = storage;
        }

        /** In-memory caches do not survive deactivation. */
        @Override void prepareOnClientX(RollingUpgradeNode ctx) {
            if (storage == PDS) {
                ctx.node().createCache(new CacheConfiguration<Integer, Integer>(CACHE)
                    .setAffinity(new RendezvousAffinityFunction(false, PARTS)).setBackups(SERVER_COUNT - 1)).put(1, 42);
            }
        }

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

            if (storage == PDS)
                assertEquals(Integer.valueOf(42), ctx.node().<Integer, Integer>cache(CACHE).get(1));
        }

        /** {@inheritDoc} */
        @Override void stop() {
            if (thin != null)
                thin.close();
        }

        /** Verifies that persistent data survived the server restarts and version finalization. */
        @Override void finish(RollingUpgradeNode ctx) {
            if (storage == PDS)
                assertEquals(Integer.valueOf(42), ctx.node().<Integer, Integer>cache(CACHE).get(1));
        }
    }

    /** Changes the cluster state with the control utility and verifies it through the node API. */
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

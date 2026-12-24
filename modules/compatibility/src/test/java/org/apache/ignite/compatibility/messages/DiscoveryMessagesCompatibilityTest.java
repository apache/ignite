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

package org.apache.ignite.compatibility.messages;

import java.util.Collection;
import java.util.List;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteCompute;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.compatibility.RollingUpgradeTestVersions;
import org.apache.ignite.compatibility.testframework.junits.IgniteCompatibilityAbstractTest;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgnitionEx;
import org.apache.ignite.lang.IgniteCallable;
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi;
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder;
import org.apache.ignite.testframework.GridTestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/** Checks discovery between nodes of different Ignite versions. */
@RunWith(Parameterized.class)
public class DiscoveryMessagesCompatibilityTest extends IgniteCompatibilityAbstractTest {
    /** Old Ignite version. */
    @Parameterized.Parameter
    public String oldVer;

    /** @return Test parameters. */
    @Parameterized.Parameters(name = "oldVer={0}")
    public static Collection<String> versions() {
        return RollingUpgradeTestVersions.versions();
    }

    /** {@inheritDoc} */
    @Nullable @Override protected String getRepositoryUrl(String igniteVer) {
        return RollingUpgradeTestVersions.repositoryUrl(igniteVer);
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        stopAllGrids();

        super.afterTest();
    }

    /** Sets discovery options used by both versions. */
    private static void configure(IgniteConfiguration cfg, boolean client) {
        cfg.setClientMode(client)
            .setLocalHost("127.0.0.1")
            .setClientConnectorConfiguration(null)
            .setMetricsUpdateFrequency(100)
            .setDiscoverySpi(new TcpDiscoverySpi()
                .setJoinTimeout(NODE_JOIN_TIMEOUT)
                .setIpFinder(new TcpDiscoveryVmIpFinder().setAddresses(List.of("127.0.0.1:47500..47509"))));
    }

    /** Checks that a current server can join an old server. */
    @Test
    public void testCurrentServerJoinsOldServer() throws Exception {
        startGrid(1, oldVer, cfg -> configure(cfg, false));

        IgniteEx cur = startGrid(0, cfg -> {
            configure(cfg, false);
        });

        checkServerScenario(cur);
    }

    /** Checks that an old server can join a current server. */
    @Test
    public void testOldServerJoinsCurrentServer() throws Exception {
        IgniteEx cur = startGrid(0, cfg -> {
            configure(cfg, false);
        });

        startGrid(1, oldVer, cfg -> configure(cfg, false));

        checkServerScenario(cur);
    }

    /** Checks that a current client can join an old server. */
    @Test
    public void testCurrentClientJoinsOldServer() throws Exception {
        startGrid(1, oldVer, cfg -> configure(cfg, false));

        IgniteEx cur = startGrid(0, cfg -> {
            configure(cfg, true);
        });

        checkTopology(cur);
    }

    /** Checks that an old client can join a current server. */
    @Test
    public void testOldClientJoinsCurrentServer() throws Exception {
        IgniteEx cur = startGrid(0, cfg -> {
            configure(cfg, false);
        });

        startGrid(1, oldVer, cfg -> configure(cfg, true));

        checkTopology(cur);
    }

    /** Checks topology and cache lifecycle in a two-server cluster. */
    private void checkServerScenario(IgniteEx cur) throws Exception {
        checkTopology(cur);

        IgniteCompute old = cur.compute(cur.cluster().forRemotes());
        IgniteCallable<Boolean> hasCache = () ->
            IgnitionEx.localIgnite().context().cache().internalCache(DEFAULT_CACHE_NAME) != null;

        IgniteCache<Integer, String> cache = cur.createCache(DEFAULT_CACHE_NAME);

        assertTrue("Old node did not start the cache", old.call(hasCache));

        cache.put(1, "value");

        assertEquals("value", cache.get(1));

        cur.destroyCache(DEFAULT_CACHE_NAME);

        assertFalse("Old node still has the destroyed cache", old.call(hasCache));
    }

    /** Checks cluster topology, discovery ping and remote metrics updates. */
    private void checkTopology(IgniteEx cur) throws Exception {
        assertEquals(2, cur.cluster().nodes().size());

        ClusterNode oldNode = cur.cluster().forRemotes().node();

        assertNotNull("Old node is not in topology", oldNode);
        assertTrue("Old node does not respond to discovery ping", cur.cluster().pingNode(oldNode.id()));

        long lastUpdateTime = oldNode.metrics().getLastUpdateTime();

        assertTrue("Remote node metrics were not updated", GridTestUtils.waitForCondition(() -> {
            ClusterNode node = cur.cluster().node(oldNode.id());

            return node != null && node.metrics().getLastUpdateTime() > lastUpdateTime;
        }, getTestTimeout()));
    }
}

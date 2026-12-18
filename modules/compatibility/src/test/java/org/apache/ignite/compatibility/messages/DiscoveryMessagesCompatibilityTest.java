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
import java.util.UUID;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.compatibility.testframework.junits.IgniteCompatibilityAbstractTest;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi;
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder;
import org.apache.ignite.testframework.GridTestUtils;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.apache.ignite.compatibility.IgniteReleasedVersion.VER_2_18_0;
import static org.apache.ignite.compatibility.IgniteReleasedVersion.since;

/** Checks discovery between nodes of different Ignite versions. */
@RunWith(Parameterized.class)
public class DiscoveryMessagesCompatibilityTest extends IgniteCompatibilityAbstractTest {
    /** Old Ignite version. */
    @Parameterized.Parameter
    public String oldVer;

    /** @return Test parameters. */
    @Parameterized.Parameters(name = "oldVer={0}")
    public static Collection<String> versions() {
        return since(VER_2_18_0);
    }

    /** Checks that a current server can join an old server. */
    @Test
    public void testCurrentServerJoinsOldServer() throws Exception {
        startGrid(1, oldVer, cfg -> configure(cfg, false));

        checkServerScenario(startCurrentNode(false));
    }

    /** Checks that an old server can join a current server. */
    @Test
    public void testOldServerJoinsCurrentServer() throws Exception {
        IgniteEx cur = startCurrentNode(false);

        startGrid(1, oldVer, cfg -> configure(cfg, false));

        checkServerScenario(cur);
    }

    /** Checks that a current client can join an old server. */
    @Test
    public void testCurrentClientJoinsOldServer() throws Exception {
        startGrid(1, oldVer, cfg -> configure(cfg, false));

        checkTopology(startCurrentNode(true));
    }

    /** Checks that an old client can join a current server. */
    @Test
    public void testOldClientJoinsCurrentServer() throws Exception {
        IgniteEx cur = startCurrentNode(false);

        startGrid(1, oldVer, cfg -> configure(cfg, true));

        checkTopology(cur);
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        stopAllGrids();

        super.afterTest();
    }

    /** Starts a current node as a server or client. */
    private IgniteEx startCurrentNode(boolean client) throws Exception {
        return startGrid(0, cfg -> {
            configure(cfg, client);
        });
    }

    /**
     * Checks discovery between two servers.
     *
     * <p>The test sends {@code TcpDiscoveryCustomEventMessage} when it creates and removes the cache.</p>
     */
    private void checkServerScenario(IgniteEx cur) throws Exception {
        checkTopology(cur);

        IgniteCache<Integer, String> cache = cur.getOrCreateCache(DEFAULT_CACHE_NAME);

        cache.put(1, "value");

        assertEquals("value", cache.get(1));
        assertNotNull("Old node did not process the cache discovery event",
            cur.cluster().forCacheNodes(DEFAULT_CACHE_NAME).node(cur.cluster().forRemotes().node().id()));

        cur.destroyCache(DEFAULT_CACHE_NAME);

        assertNull("Old node still has the destroyed cache",
            cur.cluster().forCacheNodes(DEFAULT_CACHE_NAME).node(cur.cluster().forRemotes().node().id()));
    }

    /**
     * Checks that both nodes joined the cluster and can communicate.
     *
     * <p>Joining the cluster uses {@code TcpDiscoveryHandshakeRequest}, {@code TcpDiscoveryHandshakeResponse},
     * {@code TcpDiscoveryJoinRequestMessage}, {@code TcpDiscoveryNodeAddedMessage} and
     * {@code TcpDiscoveryNodeAddFinishedMessage}. A client also uses {@code TcpDiscoveryClientAckResponse}.</p>
     *
     * <p>After the join, the test checks ping and metrics. It uses {@code TcpDiscoveryPingRequest},
     * {@code TcpDiscoveryPingResponse}, {@code TcpDiscoveryClientPingRequest},
     * {@code TcpDiscoveryClientPingResponse}, {@code TcpDiscoveryMetricsUpdateMessage} and
     * {@code TcpDiscoveryClientMetricsUpdateMessage}. The exact messages depend on the node type.</p>
     */
    private void checkTopology(IgniteEx cur) throws Exception {
        assertEquals(2, cur.cluster().nodes().size());

        ClusterNode oldNode = cur.cluster().forRemotes().node();

        assertNotNull("Old node is not in topology", oldNode);
        assertTrue("Old node does not respond to discovery ping", cur.cluster().pingNode(oldNode.id()));

        awaitMetricsUpdate(cur, oldNode.id());
    }

    /** Waits until metrics from the old node are updated. */
    private void awaitMetricsUpdate(IgniteEx cur, UUID oldNodeId) throws Exception {
        long lastUpdateTime = cur.cluster().node(oldNodeId).metrics().getLastUpdateTime();

        assertTrue("Remote node metrics were not updated", GridTestUtils.waitForCondition(() -> {
            ClusterNode node = cur.cluster().node(oldNodeId);

            return node != null && node.metrics().getLastUpdateTime() > lastUpdateTime;
        }, getTestTimeout()));
    }

    /** Sets discovery options used by both versions. */
    private static IgniteConfiguration configure(IgniteConfiguration cfg, boolean client) {
        return cfg.setClientMode(client)
            .setLocalHost("127.0.0.1")
            .setClientConnectorConfiguration(null)
            .setMetricsUpdateFrequency(100)
            .setDiscoverySpi(new TcpDiscoverySpi()
                .setJoinTimeout(NODE_JOIN_TIMEOUT)
                .setIpFinder(new TcpDiscoveryVmIpFinder().setAddresses(List.of("127.0.0.1:47500..47509"))));
    }
}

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

package org.apache.ignite.internal.processors.cache.distributed;

import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.PartitionLossPolicy;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.events.CacheEvent;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.internal.TestRecordingCommunicationSpi;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.cache.distributed.dht.preloader.GridDhtPartitionMap;
import org.apache.ignite.internal.processors.cache.distributed.dht.preloader.GridDhtPartitionsExchangeFuture;
import org.apache.ignite.internal.processors.cache.distributed.dht.preloader.GridDhtPartitionsFullMessage;
import org.apache.ignite.testframework.ListeningTestLogger;
import org.apache.ignite.testframework.LogListener;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.apache.ignite.transactions.Transaction;
import org.apache.ignite.util.AttributeNodeFilter;
import org.junit.Test;

import static org.apache.ignite.cache.CacheAtomicityMode.TRANSACTIONAL;
import static org.apache.ignite.cache.PartitionLossPolicy.IGNORE;
import static org.apache.ignite.cache.PartitionLossPolicy.READ_WRITE_SAFE;
import static org.apache.ignite.events.EventType.EVT_CACHE_REBALANCE_PART_DATA_LOST;
import static org.apache.ignite.events.EventType.EVT_CACHE_STARTED;
import static org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState.OWNING;
import static org.apache.ignite.testframework.GridTestUtils.runAsync;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;
import static org.apache.ignite.transactions.TransactionConcurrency.PESSIMISTIC;
import static org.apache.ignite.transactions.TransactionIsolation.REPEATABLE_READ;

/**
 * Checks that the other nodes learn the state of a lost partition from its new owner. A server leaves with the only
 * copies of some partitions. At the end of the exchange the new owners own them under the IGNORE policy or mark them
 * LOST under the safe policies. Only the owners write this state into their rows of the partition map.
 */
public class PartitionStateFromOwnerTest extends GridCommonAbstractTest {
    /** */
    private static final String CACHE = "cache";

    /** Cache that a test destroys and creates again. */
    private static final String OTHER = "other";

    /** Attribute of the nodes that keep the cache's data. */
    private static final String DATA_ATTR = "data";

    /** Index of the server outside the cache's node filter. */
    private static final int NO_DATA = 4;

    /** Partition loss policy of the cache. */
    private PartitionLossPolicy plc;

    /** Index of the node outside the cache's node filter in the current test. */
    private int noDataIdx = NO_DATA;

    /** Log of the node outside the cache's node filter. */
    private final ListeningTestLogger noDataLog = new ListeningTestLogger(log);

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        boolean data = !igniteInstanceName.equals(getTestIgniteInstanceName(noDataIdx));

        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName)
            .setUserAttributes(Collections.singletonMap(DATA_ATTR, data))
            .setCommunicationSpi(new TestRecordingCommunicationSpi());

        if (!data)
            return cfg.setGridLogger(noDataLog);

        // A node with the cache in its configuration starts it on join, even outside the node filter.
        return cfg.setCacheConfiguration(new CacheConfiguration<Integer, Integer>(CACHE)
            .setBackups(0)
            .setAtomicityMode(TRANSACTIONAL)
            .setPartitionLossPolicy(plc)
            .setNodeFilter(new AttributeNodeFilter(DATA_ATTR, true)));
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        stopAllGrids();

        super.afterTest();
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testLostPartitionOwned() throws Exception {
        checkServerLeft(IGNORE, 3);
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testLostPartitionMarkedLost() throws Exception {
        checkServerLeft(READ_WRITE_SAFE, 3);
    }

    /**
     * The coordinator is the only new owner, so only the client learns the state from another node.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testLostPartitionOwnedByCoordinator() throws Exception {
        checkServerLeft(IGNORE, 2);
    }

    /**
     * Two servers stop while a client transaction is open, so they leave in one merged exchange, and the coordinator
     * becomes the only new owner. A server outside the node filter defers the maps it gets during the exchange: the
     * coordinator's resend with the initial version and its send at the end of the exchange with the result version.
     * Then it starts the cache and copies the partition map it kept without the cache.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testLostPartitionOwnedInMergedExchange() throws Exception {
        plc = IGNORE;

        // The server outside the node filter defers the map sent at the end of the exchange only if the map comes
        // before that server finishes its own exchange, so the scenario repeats until it does.
        for (int i = 0; i < 10; i++) {
            if (checkMergedExchange())
                return;

            stopAllGrids();
        }

        fail("The server outside the node filter didn't defer maps of both versions in any run");
    }

    /**
     * @return Whether the server outside the node filter deferred maps of both versions during the merged exchange.
     * @throws Exception If failed.
     */
    private boolean checkMergedExchange() throws Exception {
        IgniteEx crd = startGrids(3);
        IgniteEx cln = startClientGrid(3);
        IgniteEx noData = startGrid(NO_DATA);

        awaitPartitionMapExchange(true, true, null);

        long topVer = crd.cluster().topologyVersion();

        noDataLog.clearListeners();

        LogListener initDeferred = deferredMap(new AffinityTopologyVersion(topVer + 1));
        LogListener resDeferred = deferredMap(new AffinityTopologyVersion(topVer + 2));

        Integer key = primaryKey(crd.cache(CACHE));

        boolean deferred;

        // The exchange waits for the transaction, so the second departure merges into it, and the coordinator's
        // scheduled resend reaches the server outside the node filter while that server is still in the exchange.
        // The map of the result version comes only after the commit.
        try (Transaction tx = cln.transactions().txStart(PESSIMISTIC, REPEATABLE_READ)) {
            cln.cache(CACHE).put(key, key);

            stopGrid(getTestIgniteInstanceName(2), true, false);
            stopGrid(getTestIgniteInstanceName(1), true, false);

            deferred = initDeferred.check(10_000);

            tx.commit();
        }

        awaitPartitionMapsMatchLocalStates(CACHE);

        GridDhtPartitionsExchangeFuture exchFut = crd.context().cache().context().exchange().lastFinishedFuture();

        assertTrue("The departures didn't merge into one exchange",
            exchFut.initialVersion().before(exchFut.topologyVersion()));

        deferred &= resDeferred.check();

        noData.cache(CACHE);

        awaitPartitionMapsMatchLocalStates(CACHE);

        return deferred;
    }

    /**
     * Node 4, outside the node filter, starts the cache while node 2 leaves. The coordinator resends the map of node 1,
     * a new owner, while the start is still running.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testLostPartitionOwnedWhileCacheStarts() throws Exception {
        plc = IGNORE;

        startGrids(3);
        IgniteEx noData = startGrid(NO_DATA);

        awaitPartitionMapExchange(true, true, null);

        startCacheWhileServerLeaves(noData, 2);

        awaitPartitionMapsMatchLocalStates(CACHE);
    }

    /**
     * Node 0, the coordinator outside the node filter, starts the cache while node 2 leaves, and node 1, the new owner,
     * reports its LOST partitions while the start is still running. Under IGNORE node 1 records no data loss event to
     * slow it.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testLostPartitionMarkedLostWhileCoordinatorStartsCache() throws Exception {
        plc = READ_WRITE_SAFE;
        noDataIdx = 0;

        IgniteEx crd = startGrids(3);
        startClientGrid(3);

        awaitPartitionMapExchange(true, true, null);

        // Node 1 records the data loss before it reports the new states.
        AtomicBoolean slowed = new AtomicBoolean();

        grid(1).events().enableLocal(EVT_CACHE_REBALANCE_PART_DATA_LOST);
        grid(1).events().localListen(evt -> {
            if (slowed.compareAndSet(false, true))
                doSleep(1_000);

            return true;
        }, EVT_CACHE_REBALANCE_PART_DATA_LOST);

        startCacheWhileServerLeaves(crd, 2);

        awaitPartitionMapsMatchLocalStates(CACHE);
    }

    /**
     * Node 0, the coordinator outside the node filter, gets the report of node 1, the new owner, after node 2 leaves,
     * and closes the cache before it resends the report to the other nodes.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testLostPartitionOwnedWhileCoordinatorClosesCache() throws Exception {
        plc = IGNORE;
        noDataIdx = 0;

        IgniteEx crd = startGrids(3);
        startClientGrid(3);

        IgniteCache<Integer, Integer> cache = crd.cache(CACHE);

        awaitPartitionMapExchange(true, true, null);

        int part = crd.affinity(CACHE).primaryPartitions(grid(2).localNode())[0];

        stopGrid(2);

        // Close the cache once the coordinator has the report of node 1, before its resend 1.5 s later.
        assertTrue(waitForCondition(() -> crd.cachex(CACHE).context().topology()
            .partitionState(grid(1).localNode().id(), part) == OWNING, getTestTimeout()));

        cache.close();

        awaitPartitionMapsMatchLocalStates(CACHE);
    }

    /**
     * Node 4, outside the node filter, closes the cache after node 2 leaves and opens it again before the next
     * exchange. It must see the states and the lost partitions it saw before.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testLostPartitionKeptWhenCacheReopens() throws Exception {
        plc = READ_WRITE_SAFE;

        startGrids(3);
        IgniteEx noData = startGrid(NO_DATA);

        IgniteCache<Integer, Integer> cache = noData.cache(CACHE);

        awaitPartitionMapExchange(true, true, null);

        stopGrid(2);

        awaitPartitionMapsMatchLocalStates(CACHE);

        Set<Integer> lost = new HashSet<>(grid(1).cache(CACHE).lostPartitions());

        assertFalse(lost.isEmpty());

        cache.close();

        cache = noData.cache(CACHE);

        awaitPartitionMapsMatchLocalStates(CACHE);

        assertEquals(lost, new HashSet<>(cache.lostPartitions()));
    }

    /**
     * The coordinator's map of a cache reaches node 1 after the cache is destroyed and created again with a node filter
     * that leaves out node 4. The new cache must not take node 4's partitions from that map.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testMapOfDestroyedCacheSkipped() throws Exception {
        IgniteEx crd = startGrids(2);
        IgniteEx noData = startGrid(NO_DATA);

        crd.createCache(new CacheConfiguration<>(OTHER));

        awaitPartitionMapExchange();

        AffinityTopologyVersion topVer = crd.context().discovery().topologyVersionEx();
        AffinityTopologyVersion destroyVer = new AffinityTopologyVersion(topVer.topologyVersion(),
            topVer.minorTopologyVersion() + 1);

        UUID node1 = grid(1).localNode().id();

        TestRecordingCommunicationSpi spi = TestRecordingCommunicationSpi.spi(crd);

        spi.blockMessages((node, msg) -> node.id().equals(node1) && msg instanceof GridDhtPartitionsFullMessage);

        crd.context().cache().context().exchange().refreshPartitions();

        IgniteInternalFuture<?> recreate = runAsync(() -> {
            crd.destroyCache(OTHER);
            crd.createCache(new CacheConfiguration<>(OTHER).setNodeFilter(new AttributeNodeFilter(DATA_ATTR, true)));
        });

        // Node 1 has queued the exchange that creates the cache again.
        assertTrue(waitForCondition(() -> grid(1).context().discovery().topologyVersionEx().after(destroyVer),
            getTestTimeout()));

        spi.stopBlock();

        recreate.get(getTestTimeout());

        // Node 1 joins this exchange only after its exchange worker applies the held map.
        crd.createCache(DEFAULT_CACHE_NAME);

        GridDhtPartitionMap row = grid(1).cachex(OTHER).context().topology().partitionMap(false)
            .get(noData.localNode().id());

        assertTrue("Node 1 sees node 4's partitions of the destroyed cache: " + row, row == null || row.size() == 0);
    }

    /**
     * @param topVer Version of a full map.
     * @return Listener that matches when the server outside the node filter defers a full map of this version.
     */
    private LogListener deferredMap(AffinityTopologyVersion topVer) {
        LogListener lsnr = LogListener.matches(msg -> msg.contains("Delay process full message without exchange id")
            && msg.contains("topVer=" + topVer + ']')).build();

        noDataLog.registerListener(lsnr);

        return lsnr;
    }

    /**
     * Starts the servers and a client, then stops the last server.
     *
     * @param plc Partition loss policy.
     * @param srvs Number of servers.
     * @throws Exception If failed.
     */
    private void checkServerLeft(PartitionLossPolicy plc, int srvs) throws Exception {
        this.plc = plc;

        startGrids(srvs);
        startClientGrid(srvs);

        // A map resent after a late eviction would carry the new states and hide a missing send.
        awaitPartitionMapExchange(true, true, null);

        stopGrid(srvs - 1);

        awaitPartitionMapsMatchLocalStates(CACHE);
    }

    /**
     * Stops a server and starts the cache on a node outside the node filter once that node sees the departure, so the
     * start runs right after the exchange. The start takes 3 s after the cache group appears.
     *
     * @param node Node outside the node filter.
     * @param leaving Index of the server to stop.
     * @throws Exception If failed.
     */
    private void startCacheWhileServerLeaves(IgniteEx node, int leaving) throws Exception {
        node.events().enableLocal(EVT_CACHE_STARTED);
        node.events().localListen(evt -> {
            if (CACHE.equals(((CacheEvent)evt).cacheName()))
                doSleep(3_000);

            return true;
        }, EVT_CACHE_STARTED);

        long leftVer = node.cluster().topologyVersion() + 1;

        IgniteInternalFuture<?> start = runAsync(() -> {
            assertTrue(waitForCondition(() -> node.cluster().topologyVersion() >= leftVer, getTestTimeout()));

            node.cache(CACHE);
        });

        stopGrid(leaving);

        start.get(getTestTimeout());
    }
}

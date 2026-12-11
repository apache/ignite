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

package org.apache.ignite.internal.processors.cache.distributed.dht.atomic;

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;
import javax.cache.processor.MutableEntry;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.CacheEntryProcessor;
import org.apache.ignite.cache.CachePeekMode;
import org.apache.ignite.cache.CacheWriteSynchronizationMode;
import org.apache.ignite.cache.affinity.Affinity;
import org.apache.ignite.cache.eviction.fifo.FifoEvictionPolicyFactory;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.configuration.NearCacheConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.internal.IgniteKernal;
import org.apache.ignite.internal.TestRecordingCommunicationSpi;
import org.apache.ignite.internal.processors.cache.GridCacheConcurrentMap;
import org.apache.ignite.internal.processors.cache.GridCacheContext;
import org.apache.ignite.internal.processors.cache.GridCacheEntryRemovedException;
import org.apache.ignite.internal.processors.cache.GridCacheGroupIdMessage;
import org.apache.ignite.internal.processors.cache.distributed.dht.GridDhtCacheEntry;
import org.apache.ignite.internal.processors.cache.distributed.dht.preloader.GridDhtPartitionSupplyMessage;
import org.apache.ignite.internal.thread.pool.IgniteStripedExecutor;
import org.apache.ignite.internal.util.typedef.F;
import org.apache.ignite.internal.util.typedef.G;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteBiPredicate;
import org.apache.ignite.lang.IgniteFuture;
import org.apache.ignite.plugin.extensions.communication.Message;
import org.apache.ignite.testframework.junits.WithSystemProperty;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.jetbrains.annotations.Nullable;
import org.junit.Test;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.ignite.IgniteSystemProperties.IGNITE_ATOMIC_CACHE_DELETE_HISTORY_SIZE;
import static org.apache.ignite.cache.CacheAtomicityMode.ATOMIC;
import static org.apache.ignite.cache.CacheRebalanceMode.ASYNC;
import static org.apache.ignite.cache.CacheWriteSynchronizationMode.FULL_ASYNC;
import static org.apache.ignite.cache.CacheWriteSynchronizationMode.FULL_SYNC;
import static org.apache.ignite.cache.CacheWriteSynchronizationMode.PRIMARY_SYNC;
import static org.apache.ignite.events.EventType.EVT_NODE_LEFT;
import static org.apache.ignite.testframework.GridTestUtils.runAsync;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/**
 *
 */
public class IgniteCacheAtomicProtocolTest extends GridCommonAbstractTest {
    /** */
    private static final String TEST_CACHE = "testCache";

    /** */
    private CacheConfiguration ccfg;

    /** */
    private boolean blockRebalance;

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String gridName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(gridName);

        cfg.setConsistentId(gridName);

        cfg.setClientFailureDetectionTimeout(Integer.MAX_VALUE);

        TestRecordingCommunicationSpi commSpi = new TestRecordingCommunicationSpi();

        cfg.setCommunicationSpi(commSpi);

        if (ccfg != null)
            cfg.setCacheConfiguration(ccfg);

        return cfg;
    }

    /**
     *
     */
    private void blockRebalance() {
        final int grpId = groupIdForCache(ignite(0), TEST_CACHE);

        for (Ignite node : G.allGrids()) {
            testSpi(node).blockMessages(new IgniteBiPredicate<ClusterNode, Message>() {
                @Override public boolean apply(ClusterNode node, Message msg) {
                    return (msg instanceof GridDhtPartitionSupplyMessage)
                        && ((GridCacheGroupIdMessage)msg).groupId() == grpId;
                }
            });
        }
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
    public void testPutAllPrimaryFailure1() throws Exception {
        putAllPrimaryFailure(true, false);
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testPutAllPrimaryFailure1_UnstableTopology() throws Exception {
        blockRebalance = true;

        putAllPrimaryFailure(true, false);
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testPutAllPrimaryFailure2() throws Exception {
        putAllPrimaryFailure(true, true);
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testPutAllPrimaryFailure2_UnstableTopology() throws Exception {
        blockRebalance = true;

        putAllPrimaryFailure(true, true);
    }

    /**
     * @param fail0 Fail node 0 flag.
     * @param fail1 Fail node 1 flag.
     * @throws Exception If failed.
     */
    private void putAllPrimaryFailure(boolean fail0, boolean fail1) throws Exception {
        ccfg = cacheConfiguration(1, FULL_SYNC);

        startServers(4);

        Ignite client = startClientGrid(4);

        IgniteCache<Integer, Integer> nearCache = client.cache(TEST_CACHE);

        if (!blockRebalance)
            awaitPartitionMapExchange();

        Ignite srv0 = ignite(0);
        Ignite srv1 = ignite(1);

        Integer key1 = primaryKey(srv0.cache(TEST_CACHE));
        Integer key2 = primaryKey(srv1.cache(TEST_CACHE));

        Map<Integer, Integer> map = new HashMap<>();
        map.put(key1, key1);
        map.put(key2, key2);

        assertEquals(2, map.size());

        if (fail0) {
            testSpi(client).blockMessages(GridNearAtomicFullUpdateRequest.class, srv0.name());
            testSpi(client).blockMessages(GridNearAtomicCheckUpdateRequest.class, srv0.name());
        }

        if (fail1) {
            testSpi(client).blockMessages(GridNearAtomicFullUpdateRequest.class, srv1.name());
            testSpi(client).blockMessages(GridNearAtomicCheckUpdateRequest.class, srv1.name());
        }

        log.info("Start put [key1=" + key1 + ", key2=" + key2 + ']');

        IgniteFuture<?> fut = nearCache.putAllAsync(map);

        U.sleep(500);

        assertFalse(fut.isDone());

        if (fail0)
            stopGrid(0);

        if (fail1)
            stopGrid(1);

        fut.get();

        checkData(map);
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testPutAllBackupFailure1() throws Exception {
        putAllBackupFailure1();
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testPutAllBackupFailure1_UnstableTopology() throws Exception {
        blockRebalance = true;

        putAllBackupFailure1();
    }

    /**
     * @throws Exception If failed.
     */
    private void putAllBackupFailure1() throws Exception {
        ccfg = cacheConfiguration(1, FULL_SYNC);

        startServers(4);

        Ignite client = startClientGrid(4);

        IgniteCache<Integer, Integer> nearCache = client.cache(TEST_CACHE);

        if (!blockRebalance)
            awaitPartitionMapExchange();

        Ignite srv0 = ignite(0);

        List<Integer> keys = primaryKeys(srv0.cache(TEST_CACHE), 3);

        Ignite backup = backup(client.affinity(TEST_CACHE), keys.get(0));

        testSpi(backup).blockMessages(GridDhtAtomicNearResponse.class, client.name());

        Map<Integer, Integer> map = new HashMap<>();

        for (Integer key : keys)
            map.put(key, key);

        log.info("Start put [map=" + map + ']');

        IgniteFuture<?> fut = nearCache.putAllAsync(map);

        U.sleep(500);

        assertFalse(fut.isDone());

        stopGrid(backup.name());

        fut.get();

        checkData(map);
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testPutBackupFailure1() throws Exception {
        putBackupFailure1();
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testPutBackupFailure1_UnstableTopology() throws Exception {
        blockRebalance = true;

        putBackupFailure1();
    }

    /**
     * @throws Exception If failed.
     */
    private void putBackupFailure1() throws Exception {
        ccfg = cacheConfiguration(1, FULL_SYNC);

        startServers(4);

        Ignite client = startClientGrid(4);

        IgniteCache<Integer, Integer> nearCache = client.cache(TEST_CACHE);

        if (!blockRebalance)
            awaitPartitionMapExchange();

        Ignite srv0 = ignite(0);

        Integer key = primaryKey(srv0.cache(TEST_CACHE));

        Ignite backup = backup(client.affinity(TEST_CACHE), key);

        testSpi(backup).blockMessages(GridDhtAtomicNearResponse.class, client.name());

        log.info("Start put [key=" + key + ']');

        IgniteFuture<?> fut = nearCache.putAsync(key, key);

        U.sleep(500);

        assertFalse(fut.isDone());

        stopGrid(backup.name());

        fut.get();

        checkData(F.asMap(key, key));
    }

    /** */
    @Test
    public void testPutBackupResponseAfterBackupLeft() throws Exception {
        backupResponseAfterBackupLeft(cache -> {
            Integer key = primaryKey(grid(0).cache(TEST_CACHE));

            cache.put(key, key);

            return F.asMap(key, key);
        });
    }

    /** */
    @Test
    public void testPutAllBackupResponseAfterBackupLeft() throws Exception {
        backupResponseAfterBackupLeft(cache -> {
            Map<Integer, Integer> map = new HashMap<>();

            for (Integer key : primaryKeys(grid(0).cache(TEST_CACHE), 3))
                map.put(key, key);

            cache.putAll(map);

            return map;
        });
    }

    /** */
    private void backupResponseAfterBackupLeft(Function<IgniteCache<Integer, Integer>, Map<Integer, Integer>> cacheOp) throws Exception {
        startGrids(2);

        IgniteEx client = startClientGrid(getConfiguration(getTestIgniteInstanceName(2)).setStripedPoolSize(1));

        IgniteCache<Integer, Integer> nearCache = client.createCache(cacheConfiguration(1, FULL_SYNC));

        awaitPartitionMapExchange();

        CountDownLatch nodeLeftLatch = new CountDownLatch(1);

        client.events().localListen(evt -> {
            nodeLeftLatch.countDown();

            return true;
        }, EVT_NODE_LEFT);

        CountDownLatch unblockedLatch = blockStripedPool(client);

        IgniteInternalFuture<Map<Integer, Integer>> fut;

        try {
            fut = runAsync(() -> cacheOp.apply(nearCache));

            assertTrue(waitForCondition(
                () -> client.context().pools().getStripedExecutorService().stripes()[0].queue()
                    .stream()
                    .anyMatch(task -> task.toString().contains(GridDhtAtomicNearResponse.class.getSimpleName())),
                getTestTimeout()));

            stopGrid(1);

            assertTrue(nodeLeftLatch.await(getTestTimeout(), MILLISECONDS));
        }
        finally {
            unblockedLatch.countDown();
        }

        checkData(fut.get(getTestTimeout(), MILLISECONDS));
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testFullAsyncPutRemap() throws Exception {
        fullAsyncRemap(false);
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testFullAsyncPutAllRemap() throws Exception {
        fullAsyncRemap(true);
    }

    /**
     * @param putAll Test putAll flag.
     * @throws Exception If failed.
     */
    private void fullAsyncRemap(boolean putAll) throws Exception {
        Ignite srv0 = startGrid(0);

        Ignite clientNode = startClientGrid(1);

        final IgniteCache<Integer, Integer> nearCache = clientNode.createCache(cacheConfiguration(1, FULL_ASYNC));

        List<Integer> keys = movingKeysAfterJoin(srv0, TEST_CACHE, putAll ? 10 : 1);

        testSpi(clientNode).blockMessages(GridNearAtomicSingleUpdateRequest.class, srv0.name());
        testSpi(clientNode).blockMessages(GridNearAtomicFullUpdateRequest.class, srv0.name());

        final Map<Integer, Integer> map = new HashMap<>();

        for (Integer key : keys)
            map.put(key, -key);

        if (putAll)
            nearCache.putAll(map);
        else
            nearCache.put(keys.get(0), map.get(keys.get(0)));

        Affinity<Object> aff = clientNode.affinity(TEST_CACHE);

        startGrid(2);

        awaitPartitionMapExchange();

        int keysMoved = 0;

        for (Integer key : keys) {
            if (!aff.isPrimary(srv0.cluster().localNode(), key))
                keysMoved++;
        }

        assertEquals(keys.size(), keysMoved);

        testSpi(clientNode).stopBlock(true);

        waitForCondition(() -> {
            for (Integer key : map.keySet()) {
                if (nearCache.get(key) == null)
                    return false;
            }

            return true;
        }, 5000);

        checkData(map);
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testPutPrimarySync() throws Exception {
        startGrids(2);

        Ignite clientNode = startClientGrid(2);

        final IgniteCache<Integer, Integer> nearCache = clientNode.createCache(cacheConfiguration(1, PRIMARY_SYNC));

        awaitPartitionMapExchange();

        Ignite srv0 = grid(0);
        final Ignite srv1 = grid(1);

        final Integer key = primaryKey(srv0.cache(TEST_CACHE));

        testSpi(srv0).blockMessages(GridDhtAtomicSingleUpdateRequest.class, srv1.name());

        IgniteFuture<?> fut = nearCache.putAsync(key, key);

        fut.get(5, TimeUnit.SECONDS);

        assertEquals(key, srv0.cache(TEST_CACHE).get(key));

        assertNull(srv1.cache(TEST_CACHE).localPeek(key));

        testSpi(srv0).stopBlock(true);

        waitForCondition(() -> srv1.cache(TEST_CACHE).localPeek(key) != null, 5000);

        checkData(F.asMap(key, key));
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testPutNearNodeFailure() throws Exception {
        startGrids(2);

        Ignite clientNode = startClientGrid(2);

        final IgniteCache<Integer, Integer> nearCache = clientNode.createCache(cacheConfiguration(1, FULL_SYNC));

        awaitPartitionMapExchange();

        final Ignite srv0 = grid(0);
        final Ignite srv1 = grid(1);

        final Integer key = primaryKey(srv0.cache(TEST_CACHE));

        nearCache.putAsync(key, key);

        testSpi(srv1).blockMessages(GridDhtAtomicNearResponse.class, clientNode.name());

        stopGrid(2);

        waitForCondition(() -> ((IgniteKernal)srv0).context().cache().context().mvcc().atomicFuturesCount() == 0, 5000);

        assertEquals(0, ((IgniteKernal)srv0).context().cache().context().mvcc().atomicFuturesCount());
        assertEquals(0, ((IgniteKernal)srv1).context().cache().context().mvcc().atomicFuturesCount());

        checkData(F.asMap(key, key));
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testPutAllNearNodeFailure() throws Exception {
        final int SRVS = 4;

        startGrids(SRVS);

        Ignite clientNode = startClientGrid(SRVS);

        final IgniteCache<Integer, Integer> nearCache = clientNode.createCache(cacheConfiguration(1, FULL_SYNC));

        awaitPartitionMapExchange();

        for (int i = 0; i < SRVS; i++)
            testSpi(grid(i)).blockMessages(GridDhtAtomicNearResponse.class, clientNode.name());

        final Map<Integer, Integer> map = new HashMap<>();

        for (int i = 0; i < 100; i++)
            map.put(i, i);

        nearCache.putAllAsync(map);

        boolean wait = waitForCondition(() -> {
            IgniteCache cache = ignite(0).cache(TEST_CACHE);

            for (Integer key : map.keySet()) {
                if (cache.get(key) == null)
                    return false;
            }

            return true;
        }, 5000);

        assertTrue(wait);

        stopGrid(SRVS);

        waitForCondition(() -> {
            for (int i = 0; i < SRVS; i++) {
                if (grid(i).context().cache().context().mvcc().atomicFuturesCount() != 0)
                    return false;
            }

            return true;
        }, 5000);

        for (int i = 0; i < SRVS; i++)
            assertEquals(0, grid(i).context().cache().context().mvcc().atomicFuturesCount());

        checkData(map);
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testCacheOperations0() throws Exception {
        cacheOperations(0);
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testCacheOperations_UnstableTopology0() throws Exception {
        blockRebalance = true;

        cacheOperations(0);
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testCacheOperations1() throws Exception {
        cacheOperations(1);
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testCacheOperations_UnstableTopology1() throws Exception {
        blockRebalance = true;

        cacheOperations(1);
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testCacheOperations2() throws Exception {
        cacheOperations(2);
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testCacheOperations_UnstableTopology2() throws Exception {
        blockRebalance = true;

        cacheOperations(2);
    }

    /**
     * @param backups Number of backups.
     * @throws Exception If failed.
     */
    private void cacheOperations(int backups) throws Exception {
        ccfg = cacheConfiguration(backups, FULL_SYNC);

        final int SRVS = 4;

        startServers(SRVS);

        Ignite clientNode = startClientGrid(SRVS);

        final IgniteCache<Integer, Integer> nearCache = clientNode.cache(TEST_CACHE);

        Integer key = primaryKey(ignite(0).cache(TEST_CACHE));

        nearCache.replace(key, 1);

        nearCache.remove(key);

        nearCache.invoke(key, new SetValueEntryProcessor(null));

        Map<Integer, SetValueEntryProcessor> map = new HashMap<>();

        List<Integer> keys = primaryKeys(ignite(0).cache(TEST_CACHE), 2);

        map.put(keys.get(0), new SetValueEntryProcessor(1));
        map.put(keys.get(1), new SetValueEntryProcessor(null));

        nearCache.invokeAll(map);

        Set<Integer> rmvAllKeys = new HashSet<>();

        for (int i = 0; i < 100; i++) {
            nearCache.put(i, i);

            if (i % 2 == 0)
                rmvAllKeys.add(i);
        }

        nearCache.removeAll(rmvAllKeys);
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testPutMissedDhtRequest_UnstableTopology() throws Exception {
        blockRebalance = true;

        ccfg = cacheConfiguration(1, FULL_SYNC);

        startServers(4);

        Ignite client = startClientGrid(4);

        IgniteCache<Integer, Integer> nearCache = client.cache(TEST_CACHE);

        testSpi(ignite(0)).blockMessages(new IgniteBiPredicate<ClusterNode, Message>() {
            @Override public boolean apply(ClusterNode node, Message msg) {
                return msg instanceof GridDhtAtomicAbstractUpdateRequest;
            }
        });

        Integer key = primaryKey(ignite(0).cache(TEST_CACHE));

        log.info("Start put [key=" + key + ']');

        IgniteFuture<?> fut = nearCache.putAsync(key, key);

        U.sleep(500);

        assertFalse(fut.isDone());

        stopGrid(0);

        fut.get();

        checkData(F.asMap(key, key));
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testPutAllMissedDhtRequest_UnstableTopology1() throws Exception {
        putAllMissedDhtRequest_UnstableTopology(true, false);
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testPutAllMissedDhtRequest_UnstableTopology2() throws Exception {
        putAllMissedDhtRequest_UnstableTopology(true, true);
    }

    /**
     * @param fail0 Fail node 0 flag.
     * @param fail1 Fail node 1 flag.
     * @throws Exception If failed.
     */
    private void putAllMissedDhtRequest_UnstableTopology(boolean fail0, boolean fail1) throws Exception {
        blockRebalance = true;

        ccfg = cacheConfiguration(1, FULL_SYNC);

        startServers(4);

        Ignite client = startClientGrid(4);

        IgniteCache<Integer, Integer> nearCache = client.cache(TEST_CACHE);

        if (fail0) {
            testSpi(ignite(0)).blockMessages(new IgniteBiPredicate<ClusterNode, Message>() {
                @Override public boolean apply(ClusterNode node, Message msg) {
                    return msg instanceof GridDhtAtomicAbstractUpdateRequest;
                }
            });
        }
        if (fail1) {
            testSpi(ignite(2)).blockMessages(new IgniteBiPredicate<ClusterNode, Message>() {
                @Override public boolean apply(ClusterNode node, Message msg) {
                    return msg instanceof GridDhtAtomicAbstractUpdateRequest;
                }
            });
        }

        Integer key1 = primaryKey(ignite(0).cache(TEST_CACHE));
        Integer key2 = primaryKey(ignite(2).cache(TEST_CACHE));

        log.info("Start put [key1=" + key1 + ", key2=" + key1 + ']');

        Map<Integer, Integer> map = new HashMap<>();
        map.put(key1, 10);
        map.put(key2, 20);

        IgniteFuture<?> fut = nearCache.putAllAsync(map);

        U.sleep(500);

        assertFalse(fut.isDone());

        if (fail0)
            stopGrid(0);
        if (fail1)
            stopGrid(2);

        fut.get();

        checkData(map);
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testPutReaderUpdate1() throws Exception {
        readerUpdateDhtFails(false, false, false);

        stopAllGrids();

        readerUpdateDhtFails(false, true, false);
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testPutReaderUpdate2() throws Exception {
        readerUpdateDhtFails(true, false, false);

        stopAllGrids();

        readerUpdateDhtFails(true, true, false);
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testPutAllReaderUpdate1() throws Exception {
        readerUpdateDhtFails(false, false, true);

        stopAllGrids();

        readerUpdateDhtFails(false, true, true);
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testPutAllReaderUpdate2() throws Exception {
        readerUpdateDhtFails(true, false, true);

        stopAllGrids();

        readerUpdateDhtFails(true, true, true);
    }

    /**
     * @param updateNearEnabled {@code True} if enable near cache for second put.
     * @param delayReader If {@code true} delay reader response, otherwise delay backup response.
     * @param putAll If {@code true} use putAll, otherwise put.
     * @throws Exception If failed.
     */
    private void readerUpdateDhtFails(boolean updateNearEnabled,
        boolean delayReader,
        boolean putAll) throws Exception {
        ccfg = cacheConfiguration(1, FULL_SYNC);

        startServers(2);

        Ignite srv0 = ignite(0);
        Ignite srv1 = ignite(1);

        IgniteCache<Object, Object> cache = srv0.cache(TEST_CACHE);

        // Waiting for minor topology changing because of late affinity assignment.
        awaitPartitionMapExchange();

        List<Integer> keys = primaryKeys(cache, putAll ? 3 : 1);

        ccfg = null;

        Ignite client1 = startClientGrid(2);

        IgniteCache<Object, Object> cache1 = client1.createNearCache(TEST_CACHE, new NearCacheConfiguration<>());

        Ignite client2 = startClientGrid(3);

        IgniteCache<Object, Object> cache2 = updateNearEnabled ?
            client2.createNearCache(TEST_CACHE, new NearCacheConfiguration<>()) : client2.cache(TEST_CACHE);

        if (putAll) {
            Map<Integer, Integer> map = new HashMap<>();

            for (Integer key : keys)
                map.put(key, 1);

            cache1.putAll(map);
        }
        else
            cache1.put(keys.get(0), 1);

        if (delayReader)
            testSpi(client1).blockMessages(GridDhtAtomicNearResponse.class, client2.name());
        else
            testSpi(srv1).blockMessages(GridDhtAtomicNearResponse.class, client2.name());

        Map<Integer, Integer> map;

        IgniteFuture<?> fut;

        if (putAll) {
            map = new HashMap<>();

            for (Integer key : keys)
                map.put(key, 1);

            fut = cache2.putAllAsync(map);
        }
        else {
            map = F.asMap(keys.get(0), 2);

            fut = cache2.putAsync(keys.get(0), 2);
        }

        U.sleep(2000);

        assertFalse(fut.isDone());

        if (delayReader)
            testSpi(client1).stopBlock();
        else
            testSpi(srv1).stopBlock();

        fut.get();

        checkData(map);
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testNearEntryUpdateRacePut() throws Exception {
        nearEntryUpdateRace(null, cache -> cache.put(0, 1), F.asMap(0, 2));
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testNearEntryUpdateRacePutIfAbsent() throws Exception {
        nearEntryUpdateRace(null, cache -> assertTrue(cache.putIfAbsent(0, 1)), F.asMap(0, 2));
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testNearEntryUpdateRaceReplace() throws Exception {
        nearEntryUpdateRace(F.asMap(0, 0), cache -> assertTrue(cache.replace(0, 1)), F.asMap(0, 2));
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testNearEntryUpdateRaceInvoke() throws Exception {
        nearEntryUpdateRace(null, cache -> cache.invoke(0, new SetValueEntryProcessor(1)), F.asMap(0, 2));
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testNearEntryUpdateRacePutAll() throws Exception {
        Map<Integer, Integer> initVals = new HashMap<>();
        Map<Integer, Integer> newVals = new HashMap<>();

        for (int i = 0; i < 100; i++) {
            initVals.put(i, i);
            newVals.put(i, i + 10_000);
        }

        nearEntryUpdateRace(null, cache -> cache.putAll(initVals), newVals);
    }

    /**
     * Near update whose response is overtaken by the update of the same key from the primary node: the near cache
     * must not keep the stale value of its own update, and must be able to cache the key again afterwards.
     *
     * @param initVals Values put from the primary node before the race, if any.
     * @param nearOp Near cache update.
     * @param newVals Concurrent update from the primary node that must win.
     * @throws Exception If failed.
     */
    private void nearEntryUpdateRace(
        @Nullable Map<Integer, Integer> initVals,
        Consumer<IgniteCache<Integer, Integer>> nearOp,
        Map<Integer, Integer> newVals
    ) throws Exception {
        // FULL_ASYNC is not covered: in this mode the primary node does not send GridNearAtomicUpdateResponse
        // to the near node at all, so there is nothing to reorder (see testNearUpdateFullAsync).
        for (CacheWriteSynchronizationMode writeSync : new CacheWriteSynchronizationMode[] {FULL_SYNC, PRIMARY_SYNC}) {
            log.info("Check near update race [writeSync=" + writeSync + ']');

            ccfg = cacheConfiguration(1, writeSync);

            Ignite srv0 = startGrid(0);

            IgniteCache<Integer, Integer> srvCache = srv0.cache(TEST_CACHE);

            if (initVals != null)
                srvCache.putAll(initVals);

            ccfg = null;

            Ignite client1 = startClientGrid(1);

            IgniteCache<Integer, Integer> nearCache = client1.createNearCache(TEST_CACHE, new NearCacheConfiguration<>());

            testSpi(srv0).blockMessages(GridNearAtomicUpdateResponse.class, client1.name());

            IgniteInternalFuture<?> nearOpFut = runAsync(() -> nearOp.accept(nearCache));

            testSpi(srv0).waitForBlocked();

            // The near node is registered as a reader for the keys; this update is sent to it before the response.
            srvCache.putAll(newVals);

            // The near node has no entries for the keys yet, so it reports them as evicted and is unregistered.
            waitForReadersRemoved(srv0, client1, newVals.keySet());

            assertFalse(nearOpFut.isDone());

            testSpi(srv0).stopBlock();

            nearOpFut.get();

            for (Map.Entry<Integer, Integer> e : newVals.entrySet()) {
                // The late response must not have installed the stale value of the near update.
                assertNull(nearCache.localPeek(e.getKey(), CachePeekMode.NEAR));

                assertEquals(e.getValue(), nearCache.get(e.getKey()));

                // The key is cached again and the near node is a reader again.
                assertEquals(e.getValue(), nearCache.localPeek(e.getKey(), CachePeekMode.NEAR));
            }

            checkData(newVals);

            Map<Integer, Integer> newVals2 = new HashMap<>();

            for (Map.Entry<Integer, Integer> e : newVals.entrySet())
                newVals2.put(e.getKey(), e.getValue() + 1);

            srvCache.putAll(newVals2);

            for (Map.Entry<Integer, Integer> e : newVals2.entrySet()) {
                Integer key = e.getKey();

                assertTrue("Reader update was not delivered to near node [key=" + key + ']',
                    waitForCondition(
                        () -> e.getValue().equals(nearCache.localPeek(key, CachePeekMode.NEAR)), 5_000));
            }

            checkData(newVals2);

            stopAllGrids();
        }
    }

    /**
     * The near node misses a reader update while its own update is in flight and reports the key as evicted. One more
     * reader update reaches it before the primary node handles the report and drops the reader: the near node must not
     * cache its value, otherwise it is left with a value nobody updates.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testNearEntryUpdateRaceDelayedEvictionReport() throws Exception {
        for (CacheWriteSynchronizationMode writeSync : new CacheWriteSynchronizationMode[] {FULL_SYNC, PRIMARY_SYNC}) {
            log.info("Check near update race with delayed eviction report [writeSync=" + writeSync + ']');

            ccfg = cacheConfiguration(1, writeSync);

            Ignite srv0 = startGrid(0);

            IgniteCache<Integer, Integer> srvCache = srv0.cache(TEST_CACHE);

            ccfg = null;

            Ignite client1 = startClientGrid(1);

            IgniteCache<Integer, Integer> nearCache = client1.createNearCache(TEST_CACHE, new NearCacheConfiguration<>());

            testSpi(srv0).blockMessages(GridNearAtomicUpdateResponse.class, client1.name());

            IgniteInternalFuture<?> nearOpFut = runAsync(() -> nearCache.put(0, 1));

            testSpi(srv0).waitForBlocked();

            testSpi(client1).blockMessages(GridDhtAtomicUpdateResponse.class, srv0.name());

            // The near node has no entry yet: it reports the key as evicted, the report is delayed.
            srvCache.put(0, 2);

            testSpi(client1).waitForBlocked();

            // The near node is still registered as a reader, so this update is sent to it as well.
            srvCache.put(0, 3);

            assertTrue(testSpi(client1).waitForBlocked(2, 5_000));

            assertNull(nearCache.localPeek(0, CachePeekMode.NEAR));

            testSpi(client1).stopBlock();

            waitForReadersRemoved(srv0, client1, F.asList(0));

            testSpi(srv0).stopBlock();

            nearOpFut.get();

            assertNull(nearCache.localPeek(0, CachePeekMode.NEAR));

            srvCache.put(0, 4);

            assertNull(nearCache.localPeek(0, CachePeekMode.NEAR));

            assertEquals((Integer)4, nearCache.get(0));
            assertEquals((Integer)4, nearCache.localPeek(0, CachePeekMode.NEAR));

            srvCache.put(0, 5);

            assertTrue(waitForCondition(
                () -> Integer.valueOf(5).equals(nearCache.localPeek(0, CachePeekMode.NEAR)), 5_000));

            checkData(F.asMap(0, 5));

            stopAllGrids();
        }
    }

    /**
     * In FULL_ASYNC mode the primary node does not reply to the near node, so the near node's own updates never
     * populate the near cache and cannot be reordered with reader updates. Checks that the near node still observes
     * the concurrent update from the primary node.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testNearUpdateFullAsync() throws Exception {
        ccfg = cacheConfiguration(1, FULL_ASYNC);

        Ignite srv0 = startGrid(0);

        IgniteCache<Integer, Integer> srvCache = srv0.cache(TEST_CACHE);

        ccfg = null;

        Ignite client1 = startClientGrid(1);

        IgniteCache<Integer, Integer> nearCache = client1.createNearCache(TEST_CACHE, new NearCacheConfiguration<>());

        nearCache.put(0, 1);

        assertTrue(waitForCondition(() -> Integer.valueOf(1).equals(srvCache.get(0)), 5_000));

        assertNull(nearCache.localPeek(0, CachePeekMode.NEAR));

        srvCache.put(0, 2);

        // The near node holds no entry and is unregistered as a reader; wait for that before re-registering by a read,
        // otherwise the late eviction report could drop the reader registered by the read.
        waitForReadersRemoved(srv0, client1, F.asList(0));

        assertEquals((Integer)2, nearCache.get(0));
        assertEquals((Integer)2, nearCache.localPeek(0, CachePeekMode.NEAR));

        srvCache.put(0, 3);

        assertTrue(waitForCondition(
            () -> Integer.valueOf(3).equals(nearCache.localPeek(0, CachePeekMode.NEAR)), 5_000));
    }

    /**
     * Reader updates for keys the near node does not hold leave versioned tombstones behind. Checks that they are
     * bounded by the delete history like any other removed near entry and do not accumulate.
     *
     * @throws Exception If failed.
     */
    @Test
    @WithSystemProperty(key = IGNITE_ATOMIC_CACHE_DELETE_HISTORY_SIZE, value = "40")
    public void testNearMissedUpdateTombstonesArePurged() throws Exception {
        ccfg = cacheConfiguration(1, FULL_SYNC);

        Ignite srv0 = startGrid(0);

        IgniteCache<Integer, Integer> srvCache = srv0.cache(TEST_CACHE);

        ccfg = null;

        Ignite client1 = startClientGrid(1);

        IgniteCache<Integer, Integer> nearCache = client1.createNearCache(TEST_CACHE,
            new NearCacheConfiguration<Integer, Integer>()
                .setNearEvictionPolicyFactory(new FifoEvictionPolicyFactory<>(1, 1, 0)));

        final int keys = 100;

        Map<Integer, Integer> vals = new HashMap<>();

        for (int i = 0; i < keys; i++)
            vals.put(i, i);

        // The near node is registered as a reader for all keys, but keeps only one of them.
        nearCache.putAll(vals);

        assertEquals(1, nearCache.localSize(CachePeekMode.NEAR));

        Set<Integer> evictedKeys = new HashSet<>();

        for (int i = 0; i < keys; i++) {
            if (nearCache.localPeek(i, CachePeekMode.NEAR) == null)
                evictedKeys.add(i);

            vals.put(i, i + 10_000);
        }

        assertEquals(keys - 1, evictedKeys.size());

        // Every reader update for an evicted key misses the near entry and leaves a tombstone.
        srvCache.putAll(vals);

        waitForReadersRemoved(srv0, client1, evictedKeys);

        GridCacheConcurrentMap nearMap = ((IgniteKernal)client1).internalCache(TEST_CACHE).context().near().map();

        // Remove queue capacity is ceilPow2(historySize / 10) = 4: older tombstones must have been purged.
        assertTrue("Unexpected near map size: " + nearMap.internalSize(), nearMap.internalSize() <= 1 + 4);

        assertTrue(nearCache.localSize(CachePeekMode.NEAR) <= 1);

        checkData(vals);
    }

    /**
     * @param srv Primary node.
     * @param nearNode Near node.
     * @param keys Keys.
     * @throws Exception If failed.
     */
    private void waitForReadersRemoved(Ignite srv, Ignite nearNode, Collection<Integer> keys) throws Exception {
        GridCacheContext<Object, Object> cctx = ((IgniteKernal)srv).internalCache(TEST_CACHE).context();

        UUID nearNodeId = nearNode.cluster().localNode().id();

        for (Integer key : keys) {
            assertTrue("Near node was not removed from readers [key=" + key + ']',
                waitForCondition(() -> {
                    GridDhtCacheEntry entry = (GridDhtCacheEntry)cctx.dht().peekEx(cctx.toCacheKeyObject(key));

                    try {
                        return entry == null || !entry.readers().contains(nearNodeId);
                    }
                    catch (GridCacheEntryRemovedException e) {
                        return true;
                    }
                }, 5_000));
        }
    }

    /**
     * @param expData Expected cache data.
     */
    private void checkData(Map<Integer, Integer> expData) {
        checkCacheData(expData, TEST_CACHE);
    }

    /**
     * @param aff Affinity.
     * @param key Key.
     * @return Backup node for given key.
     */
    private Ignite backup(Affinity<Object> aff, Object key) {
        for (Ignite ignite : G.allGrids()) {
            ClusterNode node = ignite.cluster().localNode();

            if (aff.isPrimaryOrBackup(node, key) && !aff.isPrimary(node, key))
                return ignite;
        }

        fail("Failed to find backup for key: " + key);

        return null;
    }

    /**
     * @param node Node.
     * @return Node communication SPI.
     */
    private TestRecordingCommunicationSpi testSpi(Ignite node) {
        return (TestRecordingCommunicationSpi)node.configuration().getCommunicationSpi();
    }

    /**
     * @param backups Number of backups.
     * @param writeSync Cache write synchronization mode.
     * @return Cache configuration.
     */
    private CacheConfiguration<Integer, Integer> cacheConfiguration(int backups,
        CacheWriteSynchronizationMode writeSync) {
        CacheConfiguration<Integer, Integer> ccfg = new CacheConfiguration<>(DEFAULT_CACHE_NAME);

        ccfg.setName(TEST_CACHE);
        ccfg.setAtomicityMode(ATOMIC);
        ccfg.setWriteSynchronizationMode(writeSync);
        ccfg.setBackups(backups);
        ccfg.setRebalanceMode(ASYNC);

        return ccfg;
    }

    /**
     * @param cnt Number of server nodes.
     * @throws Exception If failed.
     */
    private void startServers(int cnt) throws Exception {
        startGrids(cnt - 1);

        awaitPartitionMapExchange();

        if (blockRebalance)
            blockRebalance();

        startGrid(cnt - 1);
    }

    /** */
    private CountDownLatch blockStripedPool(IgniteEx node) throws Exception {
        IgniteStripedExecutor exec = node.context().pools().getStripedExecutorService();

        assertEquals(1, exec.stripesCount());

        CountDownLatch blockedLatch = new CountDownLatch(1);
        CountDownLatch unblockedLatch = new CountDownLatch(1);

        exec.execute(0, () -> {
            blockedLatch.countDown();

            U.awaitQuiet(unblockedLatch);
        });

        assertTrue(blockedLatch.await(getTestTimeout(), MILLISECONDS));

        return unblockedLatch;
    }

    /**
     *
     */
    public static class SetValueEntryProcessor implements CacheEntryProcessor<Integer, Integer, Object> {
        /** */
        private Integer val;

        /**
         * @param val Value.
         */
        SetValueEntryProcessor(Integer val) {
            this.val = val;
        }

        /** {@inheritDoc} */
        @Override public Object process(MutableEntry<Integer, Integer> entry, Object... args) {
            if (val != null)
                entry.setValue(val);

            return null;
        }
    }
}

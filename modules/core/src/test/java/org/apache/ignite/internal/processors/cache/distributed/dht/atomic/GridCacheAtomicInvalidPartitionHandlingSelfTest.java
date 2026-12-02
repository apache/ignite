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
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.CacheWriteSynchronizationMode;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgniteKernal;
import org.apache.ignite.internal.TestRecordingCommunicationSpi;
import org.apache.ignite.internal.processors.cache.GridCacheAdapter;
import org.apache.ignite.internal.processors.cache.GridCacheEntryEx;
import org.apache.ignite.internal.processors.cache.distributed.GridCacheModuloAffinityFunction;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtInvalidPartitionException;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtLocalPartition;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.thread.pool.IgniteThreadPoolExecutor;
import org.apache.ignite.internal.util.typedef.G;
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.apache.ignite.lang.IgniteFuture;
import org.apache.ignite.testframework.GridTestUtils;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.ignite.cache.CacheMode.PARTITIONED;
import static org.apache.ignite.internal.processors.cache.distributed.GridCacheModuloAffinityFunction.IDX_ATTR;
import static org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState.EVICTED;
import static org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState.RENTING;
import static org.apache.ignite.testframework.GridTestUtils.cartesianProduct;

/** Test GridDhtInvalidPartitionException handling in ATOMIC cache. */
@RunWith(Parameterized.class)
public class GridCacheAtomicInvalidPartitionHandlingSelfTest extends GridCommonAbstractTest {
    /** */
    private static final int PARTITIONS = 4;

    /** */
    private static final Integer KEY = 3;

    /** */
    private static final Integer VAL = 42;

    /** */
    @Parameterized.Parameter(0)
    public CacheWriteSynchronizationMode writeSync;

    /** */
    @Parameterized.Parameter(1)
    public boolean clientWriter;

    /** */
    @Parameterized.Parameter(2)
    public int backups;

    /** */
    @Parameterized.Parameters(name = "writeSync={0}, clientWriter={1}, backups={2}")
    public static Collection<Object[]> parameters() {
        return cartesianProduct(
            List.of(CacheWriteSynchronizationMode.values()),
            List.of(true, false),
            List.of(0, 1)
        );
    }

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName);

        cfg.setUserAttributes(Map.of(IDX_ATTR, getTestIgniteInstanceIndex(igniteInstanceName)));

        cfg.setCommunicationSpi(new TestRecordingCommunicationSpi());

        cfg.setRebalanceThreadPoolSize(1);

        cfg.setCacheConfiguration(new CacheConfiguration<Integer, Integer>(DEFAULT_CACHE_NAME)
            .setCacheMode(PARTITIONED)
            .setAffinity(new GridCacheModuloAffinityFunction(PARTITIONS, backups))
            .setBackups(backups)
            .setWriteSynchronizationMode(writeSync));

        return cfg;
    }

    /** {@inheritDoc} */
    @Override protected long getTestTimeout() {
        return 10_000;
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        stopAllGrids();
    }

    /**
     * An update request is sent to the primary of a partition, but the primary of the partition changes before the
     * request is processed, because the partition moves to the joined nodes. The old primary, which is evicting the
     * partition as a result, must reject the request, so that it is applied by the new primary.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testUpdateRequestToOldPrimaryAfterPrimaryChange() throws Exception {
        IgniteEx oldPrimary = startGrid(0);

        startGrid(1);

        IgniteEx writer = clientWriter ? startClientGrid(2) : startGrid(2);

        int part = oldPrimary.affinity(DEFAULT_CACHE_NAME).partition(KEY);

        GridDhtLocalPartition oldPrimaryPart = partition(oldPrimary, part);

        CountDownLatch rebalanceUnblockedLatch = blockRebalance(oldPrimary);

        try {
            TestRecordingCommunicationSpi writerSpi = TestRecordingCommunicationSpi.spi(writer);

            writerSpi.blockMessages(GridNearAtomicSingleUpdateRequest.class, oldPrimary.name());

            IgniteFuture<?> putFut = writer.cache(DEFAULT_CACHE_NAME).putAsync(KEY, VAL);

            writerSpi.waitForBlocked(GridNearAtomicSingleUpdateRequest.class, oldPrimary.name());

            startGrid(3);
            startGrid(4);

            assertTrue(GridTestUtils.waitForCondition(() -> oldPrimaryPart.state() == RENTING, getTestTimeout()));

            writerSpi.stopBlock();

            putFut.get(getTestTimeout());

            awaitCacheOperationAppliedOnAllNodes(writer);
        }
        finally {
            rebalanceUnblockedLatch.countDown();
        }

        assertTrue(GridTestUtils.waitForCondition(() -> oldPrimaryPart.state() == EVICTED, getTestTimeout()));

        awaitPartitionMapExchange();

        checkCacheValueAcrossAllOwners(writer);
    }

    /** */
    private void awaitCacheOperationAppliedOnAllNodes(Ignite writer) throws Exception {
        assertTrue(GridTestUtils.waitForCondition(() -> {
            for (ClusterNode owner : writer.affinity(DEFAULT_CACHE_NAME).mapKeyToPrimaryAndBackups(KEY)) {
                IgniteCache<Integer, Integer> cache = grid(owner).cache(DEFAULT_CACHE_NAME);

                if (!VAL.equals(cache.localPeek(KEY)))
                    return false;
            }

            return true;
        }, getTestTimeout()));
    }

    /** */
    private void checkCacheValueAcrossAllOwners(Ignite writer) throws Exception {
        Collection<ClusterNode> owners = writer.affinity(DEFAULT_CACHE_NAME).mapKeyToPrimaryAndBackups(KEY);

        GridCacheVersion expVer = null;

        for (Ignite ignite : G.allGrids()) {
            if (ignite.configuration().isClientMode())
                continue;

            ClusterNode node = ignite.cluster().localNode();

            GridCacheAdapter<Object, Object> cache = ((IgniteKernal)ignite).internalCache(DEFAULT_CACHE_NAME);

            GridCacheEntryEx entry = null;

            try {
                entry = cache.entryEx(KEY);

                entry.unswap();
            }
            catch (GridDhtInvalidPartitionException ignored) {
                // The node does not own the partition.
            }

            if (owners.contains(node)) {
                assertNotNull(entry);

                assertEquals(VAL, CU.value(entry.rawGet(), entry.context(), false));

                if (expVer == null)
                    expVer = entry.version();
                else
                    assertEquals(expVer, entry.version());
            }
            else
                assertTrue(entry == null || !entry.partitionValid());
        }
    }

    /** */
    private CountDownLatch blockRebalance(IgniteEx node) throws Exception {
        IgniteThreadPoolExecutor exec = node.context().pools().getRebalanceExecutorService();

        assertEquals(1, exec.getMaximumPoolSize());

        CountDownLatch blockedLatch = new CountDownLatch(1);
        CountDownLatch unblockedLatch = new CountDownLatch(1);

        exec.submit(() -> {
            blockedLatch.countDown();

            unblockedLatch.await();

            return null;
        });

        assertTrue(blockedLatch.await(getTestTimeout(), MILLISECONDS));

        return unblockedLatch;
    }

    /** */
    private static GridDhtLocalPartition partition(IgniteEx node, int part) {
        return node.cachex(DEFAULT_CACHE_NAME).context().topology().localPartition(part);
    }
}

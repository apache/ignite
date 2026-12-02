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

package org.apache.ignite.util;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.CachePeekMode;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.TestRecordingCommunicationSpi;
import org.apache.ignite.internal.processors.cache.GridCacheGroupIdMessage;
import org.apache.ignite.internal.processors.cache.GridCachePreloader;
import org.apache.ignite.internal.processors.cache.IgniteInternalCache;
import org.apache.ignite.internal.processors.cache.distributed.dht.preloader.GridDhtPartitionSupplyMessage;
import org.apache.ignite.internal.processors.cache.distributed.dht.preloader.GridDhtPreloader;
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.junit.Test;

import static org.apache.ignite.internal.commandline.CommandHandler.EXIT_CODE_OK;
import static org.apache.ignite.testframework.GridTestUtils.assertContains;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/**
 * Tests for {@code --cache rebalance_status}.
 */
public class GridCommandHandlerRebalanceStatusTest extends GridCommandHandlerAbstractTest {
    /** */
    private static final String CACHE = "rebalanceCache";

    /** */
    private static final String CACHE_2 = "rebalanceCache2";

    /** */
    private static final int PARTS = 32;

    /** {@inheritDoc} */
    @Override protected void beforeTest() throws Exception {
        super.beforeTest();

        injectTestSystemOut();

        persistenceEnable(false);
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        super.afterTest();

        TestRecordingCommunicationSpi.stopBlockAll();

        stopAllGrids();
    }

    /** */
    @Test
    public void testNoRebalanceInProgress() throws Exception {
        startGrid(0);

        fill(grid(0));

        assertEquals(EXIT_CODE_OK, execute("--cache", "rebalance_status"));

        assertNoRebalance(testOut.toString());
    }

    /**
     * A blocked rebalance lists every demanded partition of the user cache, from the supplier to the demander.
     * After the supply block is released and the demander snapshot is empty, the command prints that no rebalance is in progress.
     */
    @Test
    public void testRebalanceInProgress() throws Exception {
        startBlockedRebalance();

        IgniteEx supplier = grid(0);
        IgniteEx demander = grid(1);

        assertEquals(EXIT_CODE_OK, execute("--cache", "rebalance_status"));

        assertReport(testOut.toString(), lines(supplier, Collections.singletonList(CACHE), demander));

        TestRecordingCommunicationSpi.spi(supplier).stopBlock();

        assertTrue("Failed to wait for rebalance to finish",
            waitForCondition(() -> userRemaining(demander, CACHE).isEmpty(), getTestTimeout()));

        assertEquals(EXIT_CODE_OK, execute("--cache", "rebalance_status"));

        assertNoRebalance(testOut.toString());
    }

    /**
     * {@code --node-id} reports transfers observed on that node only.
     */
    @Test
    public void testNodeId() throws Exception {
        startBlockedRebalance();

        IgniteEx supplier = grid(0);
        IgniteEx demander = grid(1);

        assertEquals(EXIT_CODE_OK, execute("--cache", "rebalance_status", "--node-id",
            demander.localNode().id().toString()));

        assertReport(testOut.toString(), lines(supplier, Collections.singletonList(CACHE), demander));

        assertEquals(EXIT_CODE_OK, execute("--cache", "rebalance_status", "--node-id",
            supplier.localNode().id().toString()));

        assertNoRebalance(testOut.toString());
    }

    /**
     * Several cache groups and two demanders are listed, and {@code --node-id} keeps one demander.
     */
    @Test
    public void testSeveralGroupsAndNodes() throws Exception {
        startTwoDemanders(CACHE, CACHE_2);

        IgniteEx supplier = grid(0);
        IgniteEx demander1 = grid(1);
        IgniteEx demander2 = grid(2);

        List<String> caches = Arrays.asList(CACHE, CACHE_2);

        assertEquals(EXIT_CODE_OK, execute("--cache", "rebalance_status"));

        assertReport(testOut.toString(), lines(supplier, caches, demander1, demander2));

        assertEquals(EXIT_CODE_OK, execute("--cache", "rebalance_status", "--node-id",
            demander1.localNode().id().toString()));

        assertReport(testOut.toString(), lines(supplier, caches, demander1));
    }

    /**
     * A server that has joined outside the baseline has no rebalance in progress.
     */
    @Test
    public void testNodeOutsideBaseline() throws Exception {
        persistenceEnable(true);

        cleanPersistenceDir();

        try {
            startGrid(0);

            grid(0).cluster().baselineAutoAdjustEnabled(false);

            grid(0).cluster().state(ClusterState.ACTIVE);

            IgniteCache<Integer, Integer> cache = grid(0).getOrCreateCache(new CacheConfiguration<Integer, Integer>(CACHE)
                .setCacheMode(CacheMode.REPLICATED));

            for (int i = 0; i < 10; i++)
                cache.put(i, i);

            awaitPartitionMapExchange();

            startGrid(1);

            assertEquals(0, grid(1).cache(CACHE).localSize(CachePeekMode.ALL));

            assertEquals(EXIT_CODE_OK, execute("--cache", "rebalance_status"));

            assertNoRebalance(testOut.toString());
        }
        finally {
            stopAllGrids();

            cleanPersistenceDir();
        }
    }

    /** */
    private void startBlockedRebalance() throws Exception {
        startGrid(0);

        fill(grid(0));

        blockCacheSupply(grid(0), CACHE);

        startGrid(1);

        IgniteEx demander = grid(1);

        assertTrue("Failed to wait for demanded partitions",
            waitForCondition(() -> !userRemaining(demander, CACHE).isEmpty(), getTestTimeout()));
    }

    /** */
    private void startTwoDemanders(String... cacheNames) throws Exception {
        startGrid(0);

        for (String name : cacheNames) {
            IgniteCache<Integer, Integer> cache = grid(0).getOrCreateCache(new CacheConfiguration<Integer, Integer>(name)
                .setCacheMode(CacheMode.REPLICATED)
                .setAffinity(new RendezvousAffinityFunction(false, PARTS)));

            cache.put(0, 0);
        }

        awaitPartitionMapExchange();
        blockCacheSupply(grid(0), cacheNames);

        startGrid(1);
        startGrid(2);

        IgniteEx demander1 = grid(1);
        IgniteEx demander2 = grid(2);

        assertTrue("Failed to wait for demanded partitions", waitForCondition(() -> {
            for (IgniteEx node : new IgniteEx[] {demander1, demander2}) {
                for (String name : cacheNames) {
                    if (userRemaining(node, name).isEmpty())
                        return false;
                }
            }

            return true;
        }, getTestTimeout()));
    }

    /** */
    private void blockCacheSupply(IgniteEx supplier, String... cacheNames) {
        Set<Integer> grpIds = new HashSet<>();

        for (String name : cacheNames)
            grpIds.add(CU.cacheId(name));

        TestRecordingCommunicationSpi.spi(supplier).blockMessages((node, msg) ->
            msg.getClass().equals(GridDhtPartitionSupplyMessage.class) &&
                grpIds.contains(((GridCacheGroupIdMessage)msg).groupId()));
    }

    /** */
    private void fill(Ignite node) throws Exception {
        IgniteCache<Integer, Integer> cache = node.getOrCreateCache(new CacheConfiguration<Integer, Integer>(CACHE)
            .setCacheMode(CacheMode.REPLICATED)
            .setAffinity(new RendezvousAffinityFunction(false, PARTS)));

        for (int i = 0; i < 10; i++)
            cache.put(i, i);

        awaitPartitionMapExchange();
    }

    /** */
    private Map<UUID, Set<Integer>> userRemaining(IgniteEx node, String cacheName) {
        IgniteInternalCache<?, ?> cache = node.cachex(cacheName);

        if (cache == null)
            return Collections.emptyMap();

        GridCachePreloader preldr = cache.context().group().preloader();

        if (!(preldr instanceof GridDhtPreloader))
            return Collections.emptyMap();

        return ((GridDhtPreloader)preldr).demander().remainingPartitions();
    }

    /** */
    private void assertNoRebalance(String out) {
        assertContains(log, out, "There is no rebalance in progress.");

        for (String line : out.split("\n"))
            assertFalse(line.trim().startsWith("grp="));
    }

    /** */
    private List<String> lines(IgniteEx supplier, List<String> cacheNames, IgniteEx... demanders) {
        List<String> lines = new ArrayList<>();

        for (IgniteEx demander : demanders) {
            for (String name : cacheNames) {
                for (int part = 0; part < PARTS; part++)
                    lines.add("grp=" + name + ", part=" + part + ", supplier=" + nodeText(supplier) +
                        ", demander=" + nodeText(demander));
            }
        }

        return lines;
    }

    /** */
    private void assertReport(String out, List<String> exp) {
        assertContains(log, out, "Rebalance is in progress.");

        List<String> reported = new ArrayList<>();

        for (String raw : out.split("\n")) {
            String line = raw.trim();

            if (line.startsWith("grp="))
                reported.add(line);
        }

        List<String> expSorted = new ArrayList<>(exp);
        List<String> reportedSorted = new ArrayList<>(reported);

        expSorted.sort(this::fullOrder);
        reportedSorted.sort(this::fullOrder);

        assertEquals(expSorted, reportedSorted);

        for (int i = 1; i < reported.size(); i++)
            assertTrue(reported.get(i), groupPartOrder(reported.get(i - 1), reported.get(i)) <= 0);
    }

    /** */
    private int groupPartOrder(String a, String b) {
        String[] ta = fields(a);
        String[] tb = fields(b);

        int c = ta[0].compareTo(tb[0]);

        if (c != 0)
            return c;

        return Integer.compare(part(ta[1]), part(tb[1]));
    }

    /** */
    private int fullOrder(String a, String b) {
        int c = groupPartOrder(a, b);

        if (c != 0)
            return c;

        return fields(a)[3].compareTo(fields(b)[3]);
    }

    /** */
    private String[] fields(String line) {
        String[] tok = line.split(", ", 4);

        assertEquals(line, 4, tok.length);

        return tok;
    }

    /** */
    private int part(String tok) {
        return Integer.parseInt(tok.substring("part=".length()));
    }

    /** */
    private String nodeText(IgniteEx node) {
        return String.valueOf(node.localNode().consistentId()) + " (" + node.localNode().id() + ")";
    }
}

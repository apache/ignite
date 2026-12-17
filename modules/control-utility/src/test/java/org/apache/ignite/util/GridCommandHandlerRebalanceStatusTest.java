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
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.ignite.GridTestJobResult;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.internal.TestRecordingCommunicationSpi;
import org.apache.ignite.internal.management.cache.CacheRebalanceStatusCommand;
import org.apache.ignite.internal.management.cache.CacheRebalanceStatusCommandArg;
import org.apache.ignite.internal.management.cache.RebalanceStatusInfoContainer;
import org.apache.ignite.internal.management.cache.RebalanceStatusTask;
import org.apache.ignite.internal.management.cache.RebalanceStatusTaskResult;
import org.apache.ignite.internal.processors.cache.GridCacheGroupIdMessage;
import org.apache.ignite.internal.processors.cache.distributed.dht.preloader.GridDhtPartitionSupplyMessage;
import org.apache.ignite.internal.processors.cache.distributed.dht.preloader.GridDhtPreloader;
import org.apache.ignite.internal.processors.cache.persistence.checkpoint.CheckpointListener;
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.apache.ignite.internal.visor.VisorTaskArgument;
import org.apache.ignite.testframework.GridTestNode;
import org.junit.Test;

import static org.apache.ignite.configuration.DataStorageConfiguration.DFLT_CHECKPOINT_FREQ;
import static org.apache.ignite.internal.commandline.CommandHandler.EXIT_CODE_OK;
import static org.apache.ignite.testframework.GridTestUtils.assertContains;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;
import static org.junit.Assert.assertThrows;

/** */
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

    /** */
    @Test
    public void testRebalanceInProgress() throws Exception {
        startBlockedRebalance();

        IgniteEx supplier = grid(0);
        IgniteEx demander = grid(1);

        IgniteInternalFuture<Boolean> rebFut = demander.cachex(CACHE).context().group().preloader().rebalanceFuture();

        assertEquals(EXIT_CODE_OK, execute("--cache", "rebalance_status"));

        assertReport(testOut.toString(), lines(supplier, CACHE, demander));

        assertFalse(rebFut.isDone());

        TestRecordingCommunicationSpi.spi(supplier).stopBlock();

        assertTrue("Failed to wait for rebalance to finish",
            waitForCondition(rebFut::isDone, getTestTimeout()));

        assertTrue(rebFut.get());

        assertEquals(EXIT_CODE_OK, execute("--cache", "rebalance_status"));

        assertNoRebalance(testOut.toString());
    }

    /** */
    @Test
    public void testSupplierNodeIdReportsNoRebalance() throws Exception {
        startBlockedRebalance();

        IgniteEx supplier = grid(0);

        assertEquals(EXIT_CODE_OK, execute("--cache", "rebalance_status", "--node-id",
            supplier.localNode().id().toString()));

        assertNoRebalance(testOut.toString());
    }

    /** */
    @Test
    public void testTwoDemanders() throws Exception {
        startGrid(0);

        fill(grid(0));

        blockCacheSupply(grid(0), CACHE);

        startGrid(1);
        startGrid(2);

        IgniteEx supplier = grid(0);
        IgniteEx demander1 = grid(1);
        IgniteEx demander2 = grid(2);

        TestRecordingCommunicationSpi.spi(supplier).waitForBlocked(GridDhtPartitionSupplyMessage.class, demander1.name());
        TestRecordingCommunicationSpi.spi(supplier).waitForBlocked(GridDhtPartitionSupplyMessage.class, demander2.name());

        assertEquals(EXIT_CODE_OK, execute("--cache", "rebalance_status"));

        assertReport(testOut.toString(), lines(supplier, CACHE, demander1, demander2));

        assertEquals(EXIT_CODE_OK, execute("--cache", "rebalance_status", "--node-id",
            demander1.localNode().id().toString()));

        assertReport(testOut.toString(), lines(supplier, CACHE, demander1));
    }

    /** */
    @Test
    public void testQueuedGroupIsNotInProgress() throws Exception {
        startGrid(0);

        IgniteCache<Integer, Integer> first = grid(0).getOrCreateCache(new CacheConfiguration<Integer, Integer>(CACHE)
            .setCacheMode(CacheMode.REPLICATED)
            .setAffinity(new RendezvousAffinityFunction(false, PARTS))
            .setRebalanceOrder(0));

        grid(0).getOrCreateCache(new CacheConfiguration<Integer, Integer>(CACHE_2)
            .setCacheMode(CacheMode.REPLICATED)
            .setAffinity(new RendezvousAffinityFunction(false, PARTS))
            .setRebalanceOrder(1));

        first.put(0, 0);
        grid(0).<Integer, Integer>cache(CACHE_2).put(0, 0);

        awaitPartitionMapExchange();

        blockCacheSupply(grid(0), CACHE);

        startGrid(1);

        IgniteEx supplier = grid(0);
        IgniteEx demander = grid(1);

        TestRecordingCommunicationSpi.spi(supplier).waitForBlocked(GridDhtPartitionSupplyMessage.class, demander.name());

        assertEquals(EXIT_CODE_OK, execute("--cache", "rebalance_status"));

        assertReport(testOut.toString(), lines(supplier, CACHE, demander));
    }

    /** */
    @Test
    public void testFinishedSupplierIsOmitted() throws Exception {
        startGrid(0);
        startGrid(1);

        IgniteCache<Integer, Integer> cache = grid(0).getOrCreateCache(new CacheConfiguration<Integer, Integer>(CACHE)
            .setCacheMode(CacheMode.PARTITIONED)
            .setBackups(0)
            .setAffinity(new RendezvousAffinityFunction(false, PARTS)));

        for (int i = 0; i < PARTS; i++)
            cache.put(i, i);

        awaitPartitionMapExchange();

        boolean[] primaryOn0 = new boolean[PARTS];

        for (int part = 0; part < PARTS; part++)
            primaryOn0[part] = grid(0).affinity(CACHE).isPrimary(grid(0).localNode(), part);

        blockCacheSupply(grid(0), CACHE);

        startGrid(2);

        IgniteEx blocked = grid(0);
        IgniteEx demander = grid(2);

        int fromBlocked = 0;
        int fromOther = 0;

        for (int part = 0; part < PARTS; part++) {
            if (!demander.affinity(CACHE).isPrimary(demander.localNode(), part))
                continue;

            if (primaryOn0[part])
                fromBlocked++;
            else
                fromOther++;
        }

        assertTrue(fromBlocked > 0);
        assertTrue(fromOther > 0);

        TestRecordingCommunicationSpi spi = TestRecordingCommunicationSpi.spi(blocked);

        spi.waitForBlocked(GridDhtPartitionSupplyMessage.class, demander.name());

        assertTrue(waitForCondition(() -> {
            Map<UUID, Set<Integer>> left = inProgress(demander);

            return left != null && left.keySet().equals(Collections.singleton(blocked.localNode().id()));
        }, getTestTimeout()));

        GridDhtPartitionSupplyMessage supply = (GridDhtPartitionSupplyMessage)spi.blockedMessages().get(0)
            .ioMessage().message();

        List<Integer> parts = new ArrayList<>(supply.last().keySet());

        Collections.sort(parts);

        List<String> exp = new ArrayList<>();

        for (int part : parts)
            exp.add("grp=" + CACHE + ", part=" + part + ", supplier=" + nodeText(blocked) +
                ", demander=" + nodeText(demander));

        assertEquals(EXIT_CODE_OK, execute("--cache", "rebalance_status"));

        assertReport(testOut.toString(), exp);
    }

    /** */
    @Test
    public void testRebalanceStaysInProgressUntilCheckpoint() throws Exception {
        persistenceEnable(true);

        checkpointFreq = 999_999_999_999L;

        cleanPersistenceDir();

        CountDownLatch releaseCp = new CountDownLatch(1);

        try {
            startGrid(0);

            grid(0).cluster().state(ClusterState.ACTIVE);

            fill(grid(0));

            forceCheckpoint(grid(0));

            blockCacheSupply(grid(0), CACHE);

            startGrid(1);

            resetBaselineTopology();

            IgniteEx supplier = grid(0);
            IgniteEx demander = grid(1);

            TestRecordingCommunicationSpi.spi(supplier).waitForBlocked(GridDhtPartitionSupplyMessage.class, demander.name());

            IgniteInternalFuture<Boolean> rebFut = demander.cachex(CACHE).context().group().preloader().rebalanceFuture();

            dbMgr(demander).addCheckpointListener(new CheckpointListener() {
                @Override public void beforeCheckpointBegin(Context ctx) throws IgniteCheckedException {
                    boolean receivedOrDone = waitForCondition(() -> rebFut.isDone() || noPartitionsLeft(demander),
                        getTestTimeout());

                    if (!receivedOrDone || rebFut.isDone())
                        return;

                    try {
                        if (!releaseCp.await(getTestTimeout(), TimeUnit.MILLISECONDS))
                            throw new IgniteCheckedException("Rebalance status was not read before the checkpoint timeout");
                    }
                    catch (InterruptedException e) {
                        Thread.currentThread().interrupt();

                        throw new IgniteCheckedException(e);
                    }
                }

                @Override public void onMarkCheckpointBegin(Context ctx) {
                    // No-op.
                }

                @Override public void onCheckpointBegin(Context ctx) {
                    // No-op.
                }
            });

            TestRecordingCommunicationSpi.spi(supplier).stopBlock();

            assertTrue("Rebalance did not stay in progress after the last partition was received",
                waitForCondition(() -> !rebFut.isDone() && noPartitionsLeft(demander), getTestTimeout()));

            assertFalse(rebFut.isDone());

            assertEquals(EXIT_CODE_OK, execute("--cache", "rebalance_status"));

            String out = testOut.toString();

            assertContains(log, out, "Rebalance is in progress.");

            for (String line : out.split("\n"))
                assertFalse(line.trim().startsWith("grp="));

            releaseCp.countDown();

            assertTrue("Failed to wait for rebalance to finish",
                waitForCondition(rebFut::isDone, getTestTimeout()));

            assertTrue(rebFut.get());

            assertEquals(EXIT_CODE_OK, execute("--cache", "rebalance_status"));

            assertNoRebalance(testOut.toString());
        }
        finally {
            releaseCp.countDown();

            TestRecordingCommunicationSpi.stopBlockAll();

            stopAllGrids();

            cleanPersistenceDir();

            persistenceEnable(false);

            checkpointFreq = DFLT_CHECKPOINT_FREQ;
        }
    }

    /** */
    @Test
    public void testReduceThrowsWhenOneJobFails() {
        RebalanceStatusInfoContainer row = new RebalanceStatusInfoContainer(
            "cache",
            0,
            UUID.randomUUID(),
            "supplier",
            UUID.randomUUID(),
            "demander"
        );

        IgniteException jobErr = new IgniteException("rebalance status failed");

        ArrayList<RebalanceStatusInfoContainer> rows = new ArrayList<>();
        rows.add(row);

        GridTestJobResult ok = new GridTestJobResult(new RebalanceStatusTaskResult(true, rows), null, null, null, null);
        GridTestJobResult failed = new GridTestJobResult(null, jobErr, null, null, null);

        GridTestNode node = new GridTestNode(UUID.randomUUID());
        RebalanceStatusTask task = new RebalanceStatusTask();

        task.map(List.of(node), new VisorTaskArgument<>(List.of(node.id()), new CacheRebalanceStatusCommandArg(), false));

        IgniteException err = assertThrows(IgniteException.class,
            () -> task.reduce(List.of(ok, failed)).result());

        assertSame(jobErr, err);
    }

    /** */
    @Test
    public void testPrintResultOrdersByGroupAndSupplier() {
        UUID supplier1 = new UUID(0, 1);
        UUID supplier2 = new UUID(0, 2);
        UUID demander = new UUID(0, 9);

        List<RebalanceStatusInfoContainer> rows = new ArrayList<>();

        rows.add(new RebalanceStatusInfoContainer("grp-b", 1, supplier2, "from-a", demander, "demander"));
        rows.add(new RebalanceStatusInfoContainer("grp-a", 1, supplier2, "from-a", demander, "demander"));
        rows.add(new RebalanceStatusInfoContainer("grp-b", 1, supplier1, "from-z", demander, "demander"));
        rows.add(new RebalanceStatusInfoContainer("grp-a", 1, supplier1, "from-z", demander, "demander"));

        List<String> printed = new ArrayList<>();

        new CacheRebalanceStatusCommand().printResult(
            new CacheRebalanceStatusCommandArg(),
            new RebalanceStatusTaskResult(true, rows),
            printed::add
        );

        assertEquals(Arrays.asList(
            "Rebalance is in progress.",
            "",
            reportLine("grp-a", "from-z", supplier1, demander),
            reportLine("grp-a", "from-a", supplier2, demander),
            reportLine("grp-b", "from-z", supplier1, demander),
            reportLine("grp-b", "from-a", supplier2, demander),
            ""
        ), printed);
    }

    /** */
    private void startBlockedRebalance() throws Exception {
        startGrid(0);

        fill(grid(0));

        blockCacheSupply(grid(0), CACHE);

        startGrid(1);

        TestRecordingCommunicationSpi.spi(grid(0)).waitForBlocked(GridDhtPartitionSupplyMessage.class, grid(1).name());
    }

    /** */
    private Map<UUID, Set<Integer>> inProgress(IgniteEx demander) {
        return ((GridDhtPreloader)demander.cachex(CACHE).context().group().preloader())
            .demander().inProgressPartitions();
    }

    /** */
    private boolean noPartitionsLeft(IgniteEx demander) {
        Map<UUID, Set<Integer>> left = inProgress(demander);

        return left != null && left.isEmpty();
    }

    /** */
    private void blockCacheSupply(IgniteEx supplier, String cacheName) {
        int grpId = CU.cacheId(cacheName);

        TestRecordingCommunicationSpi.spi(supplier).blockMessages((node, msg) ->
            msg.getClass().equals(GridDhtPartitionSupplyMessage.class) &&
            ((GridCacheGroupIdMessage)msg).groupId() == grpId);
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
    private void assertNoRebalance(String out) {
        assertContains(log, out, "There is no rebalance in progress.");

        for (String line : out.split("\n"))
            assertFalse(line.trim().startsWith("grp="));
    }

    /** */
    private List<String> lines(IgniteEx supplier, String cacheName, IgniteEx... demanders) {
        List<IgniteEx> dem = new ArrayList<>(Arrays.asList(demanders));

        dem.sort(Comparator.comparing(node -> node.localNode().id()));

        List<String> lines = new ArrayList<>();

        for (int part = 0; part < PARTS; part++) {
            for (IgniteEx demander : dem)
                lines.add("grp=" + cacheName + ", part=" + part + ", supplier=" + nodeText(supplier) +
                    ", demander=" + nodeText(demander));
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

        assertEquals(exp, reported);
    }

    /** */
    private String reportLine(String grp, String supplierConsistentId, UUID supplierId, UUID demanderId) {
        return "grp=" + grp + ", part=1, supplier=" + supplierConsistentId + " (" + supplierId
            + "), demander=demander (" + demanderId + ")";
    }

    /** */
    private String nodeText(IgniteEx node) {
        return node.localNode().consistentId() + " (" + node.localNode().id() + ")";
    }
}

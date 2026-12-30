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

package org.apache.ignite.internal.management.safestopsets;

import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.stream.Collectors;
import org.apache.ignite.IgniteException;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.events.Event;
import org.apache.ignite.events.EventType;
import org.apache.ignite.internal.TestRecordingCommunicationSpi;
import org.apache.ignite.internal.processors.affinity.AffinityAssignment;
import org.apache.ignite.internal.processors.cache.CacheGroupContext;
import org.apache.ignite.internal.processors.cache.distributed.dht.preloader.GridDhtPartitionSupplyMessage;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtLocalPartition;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionTopology;
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.apache.ignite.lang.IgnitePredicate;
import org.apache.ignite.testframework.GridTestUtils;
import org.junit.Test;

import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.assertOutcome;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.assertThrowsMsg;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.cacheNode;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.cacheNodeFilter;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.singletons;
import static org.junit.Assert.assertThrows;

/**
 * Tests the read-only cluster snapshot used to compute safe-to-stop sets on a cluster whose topology or state
 * changes during the test: every test starts and stops its own nodes.
 */
public class SafeToStopSetsContextTopologySelfTest extends SafeToStopSetsContextAbstractSelfTest {
    /** Whether the test cluster must be persistent. */
    private boolean persistence;

    /** Whether the test cluster must start in the inactive state. */
    private boolean inactiveOnStart;

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName);

        cfg.setCommunicationSpi(new TestRecordingCommunicationSpi());

        // The test freezes the clearing of a partition copy through its unload event, so the event must be
        // recorded on the node that holds the copy.
        cfg.setIncludeEventTypes(EventType.EVT_CACHE_REBALANCE_OBJECT_UNLOADED);

        if (inactiveOnStart) {
            cfg.setClusterStateOnStart(ClusterState.INACTIVE);
            cfg.setAutoActivationEnabled(false);
        }

        if (persistence) {
            cfg.setDataStorageConfiguration(new DataStorageConfiguration()
                .setDefaultDataRegionConfiguration(new DataRegionConfiguration()
                    .setMaxSize(200L * 1024 * 1024)
                    .setPersistenceEnabled(true)));
        }

        return cfg;
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        persistence = false;
        inactiveOnStart = false;

        stopAllGrids();

        cleanPersistenceDir();

        super.afterTest();
    }

    /**
     * The affinity assignment of a lost partition keeps listing the surviving nodes, but none of them holds a
     * copy any more. Reporting them as the owners would let the answer cover the whole owner set of that
     * partition and declare a cluster with lost data safe to stop, so a partition without a single live copy
     * makes the snapshot unusable instead.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testLostPartitionLeavesNoOwner() throws Exception {
        startGridsMultiThreaded(3);

        // A group without backups keeps exactly one copy of every partition, so the partitions of a stopped
        // node are lost for good instead of being re-created from a backup.
        createCache(partitionedCache(NO_BACKUP_CACHE_NAME, 0));

        fillCache(NO_BACKUP_CACHE_NAME);

        awaitPartitionMapExchange();

        stopGrid(1);

        CacheGroupContext grp = grid(0).context().cache().cacheGroup(CU.cacheId(NO_BACKUP_CACHE_NAME));

        assertNotNull(grp);

        // The partition map of a lost partition is never updated again, so the exchange is awaited through the
        // loss itself instead of awaitPartitionMapExchange().
        assertTrue("The partition loss was not detected", GridTestUtils.waitForCondition(
            () -> !grp.topology().lostPartitions().isEmpty()
                && grp.topology().readyTopologyVersion()
                    .compareTo(grid(0).context().discovery().topologyVersionEx()) >= 0,
            30_000));

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        assertTrue("The snapshot stays readable until the owners are built", ctx.partitionOwnersAvailable());

        String msg = assertThrowsMsg(IgniteException.class, ctx::partitionOwners,
            "No copy of the partition holds the whole data").getMessage();

        assertTrue(msg, msg.contains("copyStates") && msg.contains("lostPartitions"));

        assertTrue("A snapshot that lost a partition is not ready any more", ctx.notReady());
    }

    /**
     * A snapshot of a non-activated cluster is marked as not ready instead of throwing from the constructor.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testNotActiveClusterIsNotReady() throws Exception {
        inactiveOnStart = true;

        startGrid(0);

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        assertTrue(ctx.notReady());
        assertFalse(ctx.notReadyReasons().isEmpty());
        assertTrue("An inactive cluster has no snapshot nodes: " + ctx.nodes(), ctx.nodes().isEmpty());

        // The command fails closed instead of printing a partial answer.
        assertThrows(RuntimeException.class, ctx::partitionOwners);
    }

    /**
     * A cache group whose node filter excludes the snapshot node is known there by its descriptor only: the group
     * is not started, so the snapshot has no affinity assignment and no partition distribution of it. The snapshot
     * reports the group as a reason and says the partition owners are not available, instead of answering for the
     * groups it sees. On a node that starts the group, the same snapshot is ready: the refusal follows from the
     * locality of the group, not from its configuration.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testGroupNotStartedHereIsNotReady() throws Exception {
        startGrid(0);

        startGrid(1, cacheNode());
        startGrid(2, cacheNode());

        awaitPartitionMapExchange();

        grid(1).createCache(partitionedCache(CACHE_NAME, 1).setNodeFilter(cacheNodeFilter()));

        awaitPartitionMapExchange();

        assertNull("The snapshot node must not start the filtered group", grid(0).cachex(CACHE_NAME));
        assertNotNull("The group that starts the cache must have the context", grid(1).cachex(CACHE_NAME));

        SafeToStopSetsContextImpl notStarted = new SafeToStopSetsContextImpl(grid(0));

        assertFalse(notStarted.partitionOwnersAvailable());
        assertTrue(notStarted.notReady());
        assertTrue("An unsupported group must not enter the answer: " + notStarted.cacheGroups(),
            notStarted.cacheGroups().isEmpty());

        String reasons = notStarted.notReadyReasons().toString();

        assertTrue(reasons, reasons.contains(SafeToStopSetsContextImpl.NOT_STARTED_HERE_REASON));
        assertTrue(reasons, reasons.contains(CACHE_NAME));

        SafeToStopSetsContextImpl started = new SafeToStopSetsContextImpl(grid(1));

        assertTrue(started.notReadyReasons().toString(), started.partitionOwnersAvailable());

        assertEquals("The affinity node set is the two nodes the filter matches", 2,
            started.affinityNodesCount(CACHE_NAME));
        assertEquals("Every partition has a primary and one backup", 2, started.minCopiesCount(CACHE_NAME));
    }

    /**
     * A persistent cluster reports the baseline nodes, and a replicated group is restricted by the baseline
     * affinity node set.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testPersistentClusterWithBaseline() throws Exception {
        persistence = true;

        cleanPersistenceDir();

        startGridsMultiThreaded(3);

        createCache(replicatedCache());

        createCache(partitionedCache(CACHE_NAME, 2));

        fillCache(REPL_CACHE_NAME);
        fillCache(CACHE_NAME);

        awaitPartitionMapExchange();

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        assertTrue(ctx.notReadyReasons().toString(), ctx.notReadyReasons().isEmpty());

        assertEquals(3, ctx.baselineNodeIds().size());
        assertEquals(ids(ctx.nodes()), new HashSet<>(ctx.baselineNodeIds()));

        for (PartitionOwners partOwners : groupOwners(ctx, REPL_CACHE_NAME))
            assertEquals(3, partOwners.nodeIds().size());

        for (PartitionOwners partOwners : groupOwners(ctx, CACHE_NAME))
            assertEquals(3, partOwners.nodeIds().size());
    }

    /**
     * A baseline node that left the cluster keeps its place in the baseline topology, so the affinity assignment
     * drops it without a replacement: the partitions it held keep two copies, while the affinity node set still
     * has three nodes. The copy count is the lower bound the answer may rely on, so the bound falls to a
     * singleton, and the answer still comes from the configuration alone.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testPersistentClusterCountsCopiesAfterNodeLeave() throws Exception {
        persistence = true;

        cleanPersistenceDir();

        startGridsMultiThreaded(4);

        // Three copies on four nodes: every node is an affinity node of about three quarters of the partitions.
        createCache(partitionedCache(CACHE_NAME, 2));

        fillCache(CACHE_NAME);

        awaitPartitionMapExchange();

        // Control: while every baseline node is alive, every partition has the three copies its configuration
        // asks for, so two nodes may be stopped together.
        SafeToStopSetsContextImpl alive = new SafeToStopSetsContextImpl(grid(0));

        assertEquals(4, alive.affinityNodesCount(CACHE_NAME));
        assertEquals(3, alive.minCopiesCount(CACHE_NAME));
        assertEquals(2, SafeToStopSetsSupport.maxSafeSetSize(alive));
        assertEquals(2, SafeToStopSetsSupport.maxSetSizeCeiling(alive));

        List<List<UUID>> aliveRes = new BackupsCountStrategy().split(alive);

        assertEquals("Four nodes over the bound of two make two sets", 2, aliveRes.size());

        for (List<UUID> set : aliveRes)
            assertEquals("A set of the control must have two nodes: " + aliveRes, 2, set.size());

        stopGrid(3);

        awaitPartitionMapExchange();

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        assertTrue(ctx.gracefulShutdownNodeIds().toString(), ctx.gracefulShutdownNodeIds().isEmpty());
        assertEquals(3, ctx.nodes().size());
        assertTrue("The affinity assignment describes the actual copies", ctx.ownershipStable());
        assertTrue(ctx.warnings().toString(), ctx.warnings().isEmpty());
        assertTrue(ctx.notReadyReasons().toString(), ctx.notReadyReasons().isEmpty());

        assertEquals("The baseline keeps the stopped node, so the affinity node set loses one node",
            3, ctx.affinityNodesCount(CACHE_NAME));
        assertEquals("The partitions of the stopped node keep two copies, without a replacement",
            2, ctx.minCopiesCount(CACHE_NAME));

        // The gap is the defect: the affinity node count is an upper bound and must not be used as the copy count.
        AffinityAssignment aff = affinity(CU.cacheId(CACHE_NAME), ctx.affinityTopologyVersion());

        assertEquals("The copy count must match the assignment", minCopies(aff, Collections.emptySet()),
            ctx.minCopiesCount(CACHE_NAME));

        List<List<UUID>> res = new BackupsCountStrategy().split(ctx);

        assertEquals(ids(ctx.nodes()), new HashSet<>(singletons(res)));
        assertFalse("The configuration path must answer without the owners", ctx.ownersRead());

        assertOutcome(res, ctx, SafeToStopSetsVerification.Outcome.AFFINITY_PLACEMENT);
    }

    /**
     * A copy that is still loading is not an owner: a {@code MOVING} copy holds no data yet, so it cannot replace
     * a copy that is stopped. A complete copy that stays on a node which is no longer an affinity node of the
     * partition is an owner, because it holds the whole data.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testOwnersExcludeIncompleteCopies() throws Exception {
        startGridsMultiThreaded(3);

        createCache(partitionedCache(CACHE_NAME, 1));

        fillCache(CACHE_NAME);

        awaitPartitionMapExchange();

        for (int i = 0; i < 3; i++)
            blockSupply(TestRecordingCommunicationSpi.spi(grid(i)));

        startGrid(3);

        int grpId = CU.cacheId(CACHE_NAME);

        assertTrue("Rebalance of the joining node has not started", GridTestUtils.waitForCondition(() -> {
            CacheGroupContext grp = grid(0).context().cache().cacheGroup(grpId);

            return grp != null
                && grp.topology().initialized()
                && grp.topology().readyTopologyVersion().compareTo(grid(0).context().discovery().topologyVersionEx()) >= 0
                && grp.topology().hasMovingPartitions();
        }, 30_000));

        TestRecordingCommunicationSpi.spi(grid(0)).waitForBlocked();

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        assertTrue(ctx.partitionOwnersAvailable());
        assertFalse("A group with moving partitions must not report a final distribution", ctx.ownershipStable());

        List<PartitionOwners> owners = groupOwners(ctx, CACHE_NAME);

        assertEquals(PARTS, owners.size());

        AffinityAssignment aff = affinity(CU.cacheId(CACHE_NAME), ctx.affinityTopologyVersion());

        GridDhtPartitionTopology top = grid(0).context().cache().cacheGroup(grpId).topology();

        boolean loadingOwnerFound = false;
        boolean extraOwnerFound = false;

        for (PartitionOwners partOwners : owners) {
            Set<UUID> affIds = new HashSet<>(aff.get(partOwners.partition()).stream()
                .map(ClusterNode::id)
                .collect(Collectors.toList()));

            for (UUID owner : partOwners.nodeIds()) {
                assertEquals("A copy that holds a part of the data must not be an owner [part="
                        + partOwners.partition() + ']',
                    GridDhtPartitionState.OWNING, top.partitionState(owner, partOwners.partition()));

                if (affIds.contains(owner))
                    continue;

                extraOwnerFound = true;
            }

            if (partOwners.nodeIds().contains(grid(3).localNode().id()))
                loadingOwnerFound = true;
        }

        assertFalse("The joining node is loading its copies and must not be an owner", loadingOwnerFound);
        assertTrue("Complete copies of the previous owners are missing in the owner sets", extraOwnerFound);

        for (int i = 0; i < 3; i++)
            TestRecordingCommunicationSpi.spi(grid(i)).stopBlock();
    }

    /**
     * A copy that is being cleared is not an owner: it holds a part of the data, and it cannot serve a read any
     * more, so it cannot replace a complete copy that is stopped. The clearing is frozen in the middle, exactly
     * the moment when the partition distribution still lists the copy.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testOwnersExcludeClearingCopies() throws Exception {
        startGridsMultiThreaded(3);

        createCache(partitionedCache(CACHE_NAME, 1));

        fillCache(CACHE_NAME);

        awaitPartitionMapExchange();

        // The listener blocks the threads that clear the surplus copies, so a copy stays in the RENTING state
        // with a part of the data already gone instead of finishing the clear in a moment.
        CountDownLatch clearLatch = new CountDownLatch(1);

        IgnitePredicate<Event> unloadBlocker = evt -> {
            try {
                clearLatch.await();
            }
            catch (InterruptedException ignore) {
                Thread.currentThread().interrupt();
            }

            return true;
        };

        for (int i = 0; i < 2; i++)
            grid(i).events().localListen(unloadBlocker, EventType.EVT_CACHE_REBALANCE_OBJECT_UNLOADED);

        try {
            stopGrid(2);

            awaitPartitionMapExchange();

            // The rejoined node takes its affinity partitions back and loads them from the two remaining nodes.
            startGrid(2);

            awaitPartitionMapExchange();

            grid(2).events().localListen(unloadBlocker, EventType.EVT_CACHE_REBALANCE_OBJECT_UNLOADED);

            // The eviction check runs on an exchange, and the rejoined node finishes loading only after the
            // previous exchange: one more exchange lets the nodes see that the returned partitions are owned,
            // so the copies that are not needed any more start clearing.
            startClientGrid(3);

            int[] rentingNode = {-1};
            int[] clearing = {-1};

            boolean found = GridTestUtils.waitForCondition(() -> {
                for (int i = 0; i < 3; i++) {
                    GridDhtPartitionTopology nodeTop = topology(i);

                    UUID nodeId = grid(i).localNode().id();

                    for (int p = 0; p < PARTS; p++) {
                        if (nodeTop.partitionState(nodeId, p) == GridDhtPartitionState.RENTING) {
                            rentingNode[0] = i;
                            clearing[0] = p;

                            return true;
                        }
                    }
                }

                return false;
            }, 30_000);

            assertTrue("No copy is being cleared: " + dumpStates(), found);

            int idx = rentingNode[0];
            int part = clearing[0];

            GridDhtPartitionTopology top = topology(idx);

            GridDhtLocalPartition loc = top.localPartition(part, top.readyTopologyVersion(), false, true);

            assertNotNull(loc);
            assertEquals(GridDhtPartitionState.RENTING, loc.state());

            // The copy is not visible to the readers of the node any more.
            assertNull(top.localPartition(part, top.readyTopologyVersion(), false));

            long complete = -1;

            for (int i = 0; i < 3; i++) {
                if (i == idx)
                    continue;

                GridDhtPartitionTopology other = topology(i);

                GridDhtLocalPartition completePart =
                    other.localPartition(part, other.readyTopologyVersion(), false, true);

                if (completePart != null)
                    complete = Math.max(complete, completePart.fullSize());
            }

            assertTrue("The clearing copy must have lost a part of its data [part=" + part + ", size="
                + loc.fullSize() + ", complete=" + complete + ']', loc.fullSize() < complete);

            UUID locId = grid(idx).localNode().id();

            SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(idx));

            assertTrue(ctx.notReadyReasons().toString(), ctx.partitionOwnersAvailable());

            PartitionOwners partOwners = null;

            for (PartitionOwners owners : groupOwners(ctx, CACHE_NAME)) {
                if (owners.partition() == part)
                    partOwners = owners;
            }

            assertNotNull(partOwners);
            assertFalse("A copy that is being cleared must not be an owner", partOwners.nodeIds().contains(locId));
            assertFalse(partOwners.nodeIds().toString(), partOwners.nodeIds().isEmpty());
        }
        finally {
            clearLatch.countDown();
        }
    }

    /**
     * @param nodeIdx Node index.
     * @return DHT topology of the test cache group on the node.
     */
    private GridDhtPartitionTopology topology(int nodeIdx) {
        return grid(nodeIdx).context().cache().cacheGroup(CU.cacheId(CACHE_NAME)).topology();
    }

    /**
     * @return Number of the partitions of the test cache group in every state on every server node.
     */
    private String dumpStates() {
        StringBuilder sb = new StringBuilder();

        for (int i = 0; i < 3; i++) {
            GridDhtPartitionTopology nodeTop = topology(i);

            UUID nodeId = grid(i).localNode().id();

            Map<GridDhtPartitionState, Integer> cnt = new LinkedHashMap<>();

            for (int p = 0; p < PARTS; p++)
                cnt.merge(nodeTop.partitionState(nodeId, p), 1, Integer::sum);

            sb.append(grid(i).name()).append('=').append(cnt).append(' ');
        }

        return sb.toString();
    }

    /**
     * @param spi SPI to block in.
     */
    private static void blockSupply(TestRecordingCommunicationSpi spi) {
        int grpId = CU.cacheId(CACHE_NAME);

        spi.blockMessages((node, msg) ->
            msg instanceof GridDhtPartitionSupplyMessage && ((GridDhtPartitionSupplyMessage)msg).groupId() == grpId);
    }

    /**
     * Counts the copies of the least covered partition directly from the affinity assignment, without the
     * snapshot: an independent check of the value the snapshot reports.
     *
     * @param aff Affinity assignment.
     * @param excluded IDs of the nodes whose copies must not be counted.
     * @return Smallest number of copies of a partition, at least {@code 1}.
     */
    private static int minCopies(AffinityAssignment aff, Set<UUID> excluded) {
        int min = Integer.MAX_VALUE;

        for (List<ClusterNode> partNodes : aff.assignment()) {
            int copies = 0;

            for (ClusterNode node : partNodes) {
                if (!excluded.contains(node.id()))
                    copies++;
            }

            min = Math.min(min, copies);
        }

        return min == Integer.MAX_VALUE ? 1 : min;
    }
}

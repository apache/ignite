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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteException;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.CacheRebalanceMode;
import org.apache.ignite.cache.PartitionLossPolicy;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.internal.processors.affinity.AffinityAssignment;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState;
import org.apache.ignite.internal.util.typedef.G;
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.junit.Test;

import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.CustomAffinityFunction;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.ExcludingStrategy;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.assertOutcome;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.assertThrowsMsg;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.singletons;
import static org.junit.Assert.assertThrows;

/**
 * Tests the read-only cluster snapshot used to compute safe-to-stop sets on a cluster whose topology does not change:
 * the tests share one in-memory cluster of three server nodes, create their caches and read the snapshot. The tests
 * that change the topology are in {@link SafeToStopSetsContextTopologySelfTest}.
 */
public class SafeToStopSetsContextSelfTest extends SafeToStopSetsContextAbstractSelfTest {
    /** Cache without rebalance. */
    private static final String NO_REBALANCE_CACHE_NAME = "safe-to-stop-sets-no-rebalance-cache";

    /** Cache with the {@code IGNORE} partition loss policy. */
    private static final String IGNORE_LOSS_CACHE_NAME = "safe-to-stop-sets-ignore-loss-cache";

    /** Cache without backups whose configuration would block the configuration-only proof. */
    private static final String NO_BACKUP_BLOCKED_CACHE_NAME = "safe-to-stop-sets-no-backup-blocked-cache";

    /** Cache whose configuration does not block the configuration-only proof. */
    private static final String CLEAN_CACHE_NAME = "safe-to-stop-sets-clean-cache";

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        // The cluster is left as it was started: no caches, no client nodes, no stopping nodes.
        for (Ignite ignite : G.allGrids()) {
            if (ignite.configuration().isClientMode())
                stopGrid(ignite.name());
        }

        grid(0).destroyCaches(grid(0).cacheNames());

        grid(0).context().distributedMetastorage().remove(SafeToStopSetsContextImpl.GRACEFUL_SHUTDOWN_NODES_KEY);

        super.afterTest();
    }

    /** {@inheritDoc} */
    @Override protected void beforeTestsStarted() throws Exception {
        super.beforeTestsStarted();

        startGridsMultiThreaded(3);
    }

    /** {@inheritDoc} */
    @Override protected void afterTestsStopped() throws Exception {
        stopAllGrids();

        super.afterTestsStopped();
    }

    /**
     * The snapshot gives the owners that match the affinity assignment of the split nodes, excludes the client
     * nodes and reads the partition owners lazily.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testPartitionOwnersOfInMemoryCluster() throws Exception {
        createCache(partitionedCache(CACHE_NAME, 1));

        fillCache(CACHE_NAME);

        startClientGrid(3);

        awaitPartitionMapExchange();

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        assertTrue(ctx.notReadyReasons().toString(), ctx.notReadyReasons().isEmpty());
        assertTrue(ctx.partitionOwnersAvailable());
        assertTrue(ctx.topologyStable());
        assertTrue(ctx.ownershipStable());
        assertTrue(ctx.warnings().toString(), ctx.warnings().isEmpty());

        AffinityTopologyVersion topVer = ctx.affinityTopologyVersion();

        assertEquals("topVer=" + topVer.topologyVersion() + ", minorTopVer=" + topVer.minorTopologyVersion(),
            ctx.topologyVersion());

        List<ClusterNode> nodes = ctx.nodes();

        assertEquals(3, nodes.size());

        for (ClusterNode node : nodes)
            assertFalse(node.isClient());

        for (int i = 1; i < nodes.size(); i++) {
            assertTrue("Nodes are not ordered by consistent ID",
                String.valueOf(nodes.get(i - 1).consistentId()).compareTo(String.valueOf(nodes.get(i).consistentId())) <= 0);
        }

        assertFalse(ctx.ownersRead());

        AffinityAssignment aff = affinity(CU.cacheId(CACHE_NAME), ctx.affinityTopologyVersion());

        assertEquals(aff.nodes().size(), ctx.affinityNodesCount(CACHE_NAME));

        assertFalse("Reading the affinity node count must not raise the owners flag", ctx.ownersRead());

        List<PartitionOwners> owners = ctx.partitionOwners();

        assertTrue(ctx.ownersRead());
        assertSame(owners, ctx.partitionOwners());

        assertEquals(PARTS, groupOwners(ctx, CACHE_NAME).size());

        Set<UUID> nodeIds = ids(nodes);

        for (PartitionOwners partOwners : owners) {
            assertFalse(partOwners.nodeIds().isEmpty());

            for (UUID owner : partOwners.nodeIds())
                assertTrue("Owner " + owner + " is not a snapshot node", nodeIds.contains(owner));
        }

        for (PartitionOwners partOwners : groupOwners(ctx, CACHE_NAME)) {
            assertEquals("Unexpected number of copies [part=" + partOwners.partition() + ']',
                2, partOwners.nodeIds().size());

            assertEquals(primaryId(aff, partOwners.partition()), partOwners.nodeIds().get(0));
        }
    }

    /**
     * A replicated group reports {@code Integer.MAX_VALUE} backups, and its copy set is the affinity node set,
     * that is all server nodes of the snapshot. The size of the affinity node set is a configuration-level value:
     * the snapshot answers it for every group of the snapshot without reading the partition owners, an unknown
     * group is a caller bug, and a clean rendezvous configuration has no configuration-only blockers.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testReplicatedGroupAndAffinityNodeCount() throws Exception {
        createCache(partitionedCache(CACHE_NAME, 1));

        createCache(replicatedCache());

        fillCache(REPL_CACHE_NAME);

        awaitPartitionMapExchange();

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        assertFalse(ctx.ownersRead());

        assertEquals(3, ctx.affinityNodesCount(CACHE_NAME));
        assertEquals(3, ctx.affinityNodesCount(REPL_CACHE_NAME));

        assertFalse("Reading the affinity node count must not raise the owners flag", ctx.ownersRead());

        // The snapshot knows the size of every group of the snapshot, and nothing else.
        assertThrows(IllegalArgumentException.class, () -> ctx.affinityNodesCount("unknown-group"));

        assertTrue(ctx.affinityPlacementBlockers().toString(), ctx.affinityPlacementBlockers().isEmpty());

        CacheGroupInfo info = ctx.cacheGroups().get(REPL_CACHE_NAME);

        assertNotNull(info);
        assertEquals(CacheMode.REPLICATED, info.mode());
        assertTrue("Unexpected number of backups: " + info.backups(), info.backups() == Integer.MAX_VALUE);
        assertEquals(PartitionLossPolicy.READ_WRITE_SAFE, info.lossPolicy());
        assertNull("No affinity backup filter configured, expected null", info.affinityBackupFilter());

        List<PartitionOwners> owners = groupOwners(ctx, REPL_CACHE_NAME);

        assertEquals(PARTS, owners.size());

        for (PartitionOwners partOwners : owners)
            assertEquals(3, partOwners.nodeIds().size());
    }

    /**
     * The configuration-level conditions of the configuration-only proof are reported by the snapshot: a custom
     * affinity class blocks, and copy filters without {@code excludeNeighbors} block. A copy filter together with
     * {@code excludeNeighbors} does not block, because the fill-up pass of the affinity function reaches the full
     * number of copies.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testAffinityPlacementBlockers() throws Exception {
        createCache(partitionedCache(CACHE_NAME, 1).setAffinity(new CustomAffinityFunction(false, PARTS)));

        createCache(replicatedCache().setAffinity(new RendezvousAffinityFunction(false, PARTS)
            .setAffinityBackupFilter((node, res) -> true)));

        createCache(partitionedCache(CLEAN_CACHE_NAME, 1).setAffinity(new RendezvousAffinityFunction(true, PARTS)
            .setAffinityBackupFilter((node, res) -> true)));

        awaitPartitionMapExchange();

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        Map<String, String> blockers = ctx.affinityPlacementBlockers();

        assertEquals(blockers.toString(), 2, blockers.size());
        assertTrue(blockers.get(CACHE_NAME), blockers.get(CACHE_NAME).contains("not RendezvousAffinityFunction"));
        assertTrue(blockers.get(REPL_CACHE_NAME),
            blockers.get(REPL_CACHE_NAME).contains("copy filters are set without excludeNeighbors"));
        assertFalse("A filter with excludeNeighbors must not block: " + blockers.toString(),
            blockers.containsKey(CLEAN_CACHE_NAME));

        assertNull("Custom affinity, not Rendezvous, expected null filter",
            ctx.cacheGroups().get(CACHE_NAME).affinityBackupFilter());
        assertNotNull("Rendezvous with filter, expected non-null filter",
            ctx.cacheGroups().get(REPL_CACHE_NAME).affinityBackupFilter());
    }

    /**
     * A cache group whose smallest copy count is 1 blocks the configuration-only answer: the configuration
     * alone does not prove that a single node is safe for such a group. The default strategy reads the actual
     * partition owners then, and the answer rests on them: a group without backups leaves singletons because the
     * configuration ceiling is a singleton, and the nodes that hold the only copy of a partition are reported as
     * nodes that cannot be stopped without data loss. The blockers keep the group name order together with the
     * blocker of another cause.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testSingleCopyBlocksAffinityPlacement() throws Exception {
        createCache(partitionedCache(NO_BACKUP_CACHE_NAME, 0));

        createCache(partitionedCache(NO_BACKUP_BLOCKED_CACHE_NAME, 1).setAffinity(new CustomAffinityFunction(false, PARTS)));

        awaitPartitionMapExchange();

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        assertEquals("Both groups block the configuration-only answer",
            Arrays.asList(NO_BACKUP_BLOCKED_CACHE_NAME, NO_BACKUP_CACHE_NAME),
            new ArrayList<>(ctx.affinityPlacementBlockers().keySet()));
        assertEquals("A single copy of a partition blocks the configuration-only answer",
            SafeToStopSetsContextImpl.SINGLE_COPY_REASON, ctx.affinityPlacementBlockers().get(NO_BACKUP_CACHE_NAME));
        assertFalse("The blockers must not read the partition owners", ctx.ownersRead());

        List<List<UUID>> res = new BackupsCountStrategy().split(ctx);

        assertTrue("A blocked configuration must read the partition owners", ctx.ownersRead());
        assertEquals("The ceiling of a group with a single copy is a singleton",
            ids(ctx.nodes()), new HashSet<>(singletons(res)));
        assertOutcome(res, ctx, SafeToStopSetsVerification.Outcome.OWNERSHIP);

        List<UUID> soleOwners = SafeToStopSetsSupport.soleOwnerNodeIds(ctx);

        assertFalse("A group without backups has nodes that hold the only copy of a partition", soleOwners.isEmpty());

        Set<UUID> nodeIds = ids(ctx.nodes());

        for (UUID owner : soleOwners)
            assertTrue("The owner is not a snapshot node: " + owner, nodeIds.contains(owner));
    }

    /**
     * A cache group without backups leaves the snapshot entirely when the exclusion is requested: it is absent
     * from the group configuration, from the affinity view, from the configuration-level blockers and from the
     * partition owners; its name is reported so the user can be told what the answer does not cover. The
     * exclusion is opt-in: {@code false} keeps every group. A replicated group has {@link Integer#MAX_VALUE} as
     * its configured number of backups, so it is never treated as a group without backups.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testNoBackupGroupsAreExcluded() throws Exception {
        createCache(partitionedCache(CACHE_NAME, 1));
        createCache(partitionedCache(NO_BACKUP_CACHE_NAME, 0));

        // A blocker of the excluded group must not block the answer either.
        createCache(partitionedCache(NO_BACKUP_BLOCKED_CACHE_NAME, 0).setAffinity(new CustomAffinityFunction(false, PARTS)));

        createCache(replicatedCache());

        awaitPartitionMapExchange();

        SafeToStopSetsContextImpl kept = new SafeToStopSetsContextImpl(grid(0));

        assertEquals(new HashSet<>(Arrays.asList(CACHE_NAME, REPL_CACHE_NAME, NO_BACKUP_CACHE_NAME,
            NO_BACKUP_BLOCKED_CACHE_NAME)), kept.cacheGroups().keySet());
        assertTrue("The exclusion must be opt-in: " + kept.excludedCacheGroups(),
            kept.excludedCacheGroups().isEmpty());

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0), true);

        assertEquals(new HashSet<>(Arrays.asList(CACHE_NAME, REPL_CACHE_NAME)), ctx.cacheGroups().keySet());
        assertEquals("The excluded groups are reported in the group name order",
            Arrays.asList(NO_BACKUP_BLOCKED_CACHE_NAME, NO_BACKUP_CACHE_NAME),
            new ArrayList<>(ctx.excludedCacheGroups().keySet()));
        assertEquals("Every exclusion carries the reason of the exclusion",
            Collections.singleton(SafeToStopSetsContextImpl.NO_BACKUP_REASON),
            new HashSet<>(ctx.excludedCacheGroups().values()));

        assertTrue("The configuration of an excluded group must not block the answer: " + ctx.affinityPlacementBlockers(),
            ctx.affinityPlacementBlockers().isEmpty());

        assertNotNull(ctx.affinityNodesCount(CACHE_NAME));

        assertEquals("The partitions of an excluded group must not be read",
            new HashSet<>(Arrays.asList(CACHE_NAME, REPL_CACHE_NAME)), ownerGroups(ctx));
    }

    /**
     * An exclusion declared by the strategy narrows the snapshot exactly like the cluster-level one: the group is
     * neither split nor verified, its configuration does not block the answer, its partitions are not read, and
     * the declaration reaches the report with its own reason.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testStrategyExclusionsAreApplied() throws Exception {
        createCache(partitionedCache(CACHE_NAME, 1));

        // The configuration of this group would block the configuration-only proof, and the group itself has
        // backups, so only the strategy can remove it from the answer.
        createCache(partitionedCache(NO_BACKUP_BLOCKED_CACHE_NAME, 2).setAffinity(new CustomAffinityFunction(false, PARTS)));

        awaitPartitionMapExchange();

        String reason = "the strategy does not cover this group";

        SafeToStopSetsStrategy strategy = new ExcludingStrategy(
            Collections.singletonMap(NO_BACKUP_BLOCKED_CACHE_NAME, reason));

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(
            grid(0), false, Collections.emptyMap(), strategy);

        assertEquals(Collections.singleton(CACHE_NAME), ctx.cacheGroups().keySet());
        assertEquals(Collections.singletonMap(NO_BACKUP_BLOCKED_CACHE_NAME, reason), ctx.excludedCacheGroups());
        assertTrue("The configuration of an excluded group must not block the answer: " + ctx.affinityPlacementBlockers(),
            ctx.affinityPlacementBlockers().isEmpty());
        assertNotNull(ctx.affinityNodesCount(CACHE_NAME));

        // The excluded group is not part of the snapshot at all.
        assertThrows(IllegalArgumentException.class, () -> ctx.affinityNodesCount(NO_BACKUP_BLOCKED_CACHE_NAME));

        assertEquals("The partitions of an excluded group must not be read", Collections.singleton(CACHE_NAME),
            ownerGroups(ctx));
    }

    /**
     * The nodes of the graceful shutdown kill set are excluded from the snapshot nodes and reported separately.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testGracefulShutdownNodesAreExcluded() throws Exception {
        createCache(partitionedCache(CACHE_NAME, 1));

        fillCache(CACHE_NAME);

        awaitPartitionMapExchange();

        UUID stoppingNodeId = markStopping(1);

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        assertEquals(Collections.singleton(stoppingNodeId), new HashSet<>(ctx.gracefulShutdownNodeIds()));

        List<ClusterNode> nodes = ctx.nodes();

        assertEquals(2, nodes.size());

        for (ClusterNode node : nodes)
            assertFalse(stoppingNodeId.equals(node.id()));

        for (PartitionOwners partOwners : ctx.partitionOwners()) {
            if (CACHE_NAME.equals(partOwners.cacheGroupName()))
                assertFalse(partOwners.nodeIds().contains(stoppingNodeId));
        }
    }

    /**
     * The copies of a graceful shutdown node are not counted: the node is still alive and stays in the affinity
     * assignment, so only the copy count shows that its copies leave the cluster. The affinity node count does
     * not change, and the bound falls to a singleton. For a replicated group every node holds a copy of every
     * partition, so the copy count is the affinity node count, and a graceful shutdown node lowers both by one:
     * the group obeys the same rule as a partitioned one.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testCopiesExcludeGracefulShutdownNodes() throws Exception {
        // Three nodes with two backups: every partition has all three nodes as its affinity nodes.
        createCache(partitionedCache(CACHE_NAME, 2));

        createCache(replicatedCache());

        fillCache(CACHE_NAME);
        fillCache(REPL_CACHE_NAME);

        awaitPartitionMapExchange();

        SafeToStopSetsContextImpl before = new SafeToStopSetsContextImpl(grid(0));

        assertEquals(3, before.affinityNodesCount(CACHE_NAME));
        assertEquals(3, before.minCopiesCount(CACHE_NAME));
        assertEquals(3, before.affinityNodesCount(REPL_CACHE_NAME));
        assertEquals(3, before.minCopiesCount(REPL_CACHE_NAME));
        assertEquals(2, SafeToStopSetsSupport.maxSafeSetSize(before));

        UUID stoppingNodeId = markStopping(1);

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        assertEquals(Collections.singleton(stoppingNodeId), new HashSet<>(ctx.gracefulShutdownNodeIds()));
        assertEquals(2, ctx.nodes().size());

        assertEquals("The stopping node is still an affinity node", 3, ctx.affinityNodesCount(CACHE_NAME));
        assertEquals("The copies of the stopping node are not counted", 2, ctx.minCopiesCount(CACHE_NAME));
        assertEquals("The stopping node is still an affinity node", 3, ctx.affinityNodesCount(REPL_CACHE_NAME));
        assertEquals("The copy of the stopping node is not counted", 2, ctx.minCopiesCount(REPL_CACHE_NAME));

        assertEquals(1, SafeToStopSetsSupport.maxSafeSetSize(ctx));
        assertEquals("The ceiling keeps the set capacity of the ownership path", 2,
            SafeToStopSetsSupport.maxSetSizeCeiling(ctx));
    }

    /**
     * A partition that loses its only copy makes the snapshot unusable, not just the read: after the failure
     * the snapshot reports itself as not usable, so the verification cannot accept an answer that a strategy
     * built from the configuration after swallowing the exception.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testPartitionWithoutOwnerIsNotReady() throws Exception {
        // A group without backups keeps exactly one copy of every partition, so excluding one node from the
        // snapshot leaves the partitions of that node without a single owner.
        createCache(partitionedCache(NO_BACKUP_CACHE_NAME, 0));

        fillCache(NO_BACKUP_CACHE_NAME);

        awaitPartitionMapExchange();

        markStopping(1);

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        assertTrue("The snapshot is usable until the partition owners are read", ctx.partitionOwnersAvailable());

        assertThrowsMsg(IgniteException.class, ctx::partitionOwners, "No owner is left");

        assertTrue("A snapshot that lost a partition is not ready any more", ctx.notReady());
    }

    /**
     * A group cannot have a final partition distribution in two cases: the rebalance is disabled, so the copies
     * are not moved to the affinity nodes, or the {@code IGNORE} partition loss policy is set, so the topology
     * does not track the loss. The snapshot reports a warning for each such group.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testDistributionNotFinalWarnings() throws Exception {
        createCache(partitionedCache(NO_REBALANCE_CACHE_NAME, 1)
            .setRebalanceMode(CacheRebalanceMode.NONE));

        createCache(partitionedCache(IGNORE_LOSS_CACHE_NAME, 1)
            .setPartitionLossPolicy(PartitionLossPolicy.IGNORE));

        awaitPartitionMapExchange();

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        assertTrue(ctx.partitionOwnersAvailable());
        assertFalse(ctx.ownershipStable());
        assertEquals(new HashSet<>(Arrays.asList(NO_REBALANCE_CACHE_NAME, IGNORE_LOSS_CACHE_NAME)),
            ctx.warnings().keySet());
    }

    /**
     * Only a copy in the {@code OWNING} state holds the whole partition data: every other state is either loading,
     * already cleared or lost.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testOnlyOwningCopyIsComplete() throws Exception {
        for (GridDhtPartitionState state : GridDhtPartitionState.values())
            assertEquals(String.valueOf(state), state == GridDhtPartitionState.OWNING,
                SafeToStopSetsContextImpl.completeCopy(state));
    }

    /**
     * Puts a node into the graceful shutdown kill set.
     *
     * @param nodeIdx Node index.
     * @return ID of the node.
     * @throws Exception If failed.
     */
    private UUID markStopping(int nodeIdx) throws Exception {
        UUID nodeId = grid(nodeIdx).localNode().id();

        grid(0).context().distributedMetastorage().write(
            SafeToStopSetsContextImpl.GRACEFUL_SHUTDOWN_NODES_KEY, new HashSet<>(Collections.singleton(nodeId)));

        return nodeId;
    }

    /**
     * @param ctx Snapshot.
     * @return Names of the cache groups whose partition owners the snapshot has read.
     */
    private static Set<String> ownerGroups(SafeToStopSetsContext ctx) {
        return ctx.partitionOwners().stream().map(PartitionOwners::cacheGroupName).collect(Collectors.toSet());
    }

    /**
     * @param aff Affinity assignment.
     * @param part Partition number.
     * @return ID of the primary node of the partition.
     */
    private static UUID primaryId(AffinityAssignment aff, int part) {
        List<ClusterNode> affNodes = aff.get(part);

        assertFalse(affNodes.isEmpty());

        return affNodes.get(0).id();
    }

}

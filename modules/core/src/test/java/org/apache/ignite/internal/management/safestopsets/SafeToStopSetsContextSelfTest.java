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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.stream.Collectors;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteException;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.CacheRebalanceMode;
import org.apache.ignite.cache.PartitionLossPolicy;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.events.Event;
import org.apache.ignite.events.EventType;
import org.apache.ignite.internal.TestRecordingCommunicationSpi;
import org.apache.ignite.internal.processors.affinity.AffinityAssignment;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.cache.CacheGroupContext;
import org.apache.ignite.internal.processors.cache.distributed.dht.preloader.GridDhtPartitionSupplyMessage;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtLocalPartition;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionTopology;
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.apache.ignite.lang.IgnitePredicate;
import org.apache.ignite.testframework.GridTestUtils;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.junit.Test;

import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.assertOutcome;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.cacheNode;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.cacheNodeFilter;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.singletons;

/**
 * Tests the read-only cluster snapshot used to compute safe-to-stop sets.
 */
public class SafeToStopSetsContextSelfTest extends GridCommonAbstractTest {
    /** Partitioned cache name. */
    private static final String CACHE_NAME = "safe-to-stop-sets-cache";

    /** Replicated cache name. */
    private static final String REPL_CACHE_NAME = "safe-to-stop-sets-repl-cache";

    /** Cache without rebalance. */
    private static final String NO_REBALANCE_CACHE_NAME = "safe-to-stop-sets-no-rebalance-cache";

    /** Cache with the {@code IGNORE} partition loss policy. */
    private static final String IGNORE_LOSS_CACHE_NAME = "safe-to-stop-sets-ignore-loss-cache";

    /** Cache without backups. */
    private static final String NO_BACKUP_CACHE_NAME = "safe-to-stop-sets-no-backup-cache";

    /** Cache without backups whose configuration would block the configuration-only proof. */
    private static final String NO_BACKUP_BLOCKED_CACHE_NAME = "safe-to-stop-sets-no-backup-blocked-cache";

    /** Number of partitions of the test caches. */
    private static final int PARTS = 32;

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
     * The snapshot gives the owners that match the affinity assignment of the split nodes, excludes the client
     * nodes and reads the partition owners lazily.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testPartitionOwnersOfInMemoryCluster() throws Exception {
        startGridsMultiThreaded(3);

        createCache(partitionedCache(CACHE_NAME, 1));

        fillCache(CACHE_NAME);

        startClientGrid(3);

        awaitPartitionMapExchange();

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        assertTrue(ctx.notReadyReasons().toString(), ctx.notReadyReasons().isEmpty());
        assertFalse(ctx.notReady());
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

        AffinityAssignment expectedAff = affinity(CU.cacheId(CACHE_NAME), ctx.affinityTopologyVersion());

        assertEquals(expectedAff.nodes().size(), ctx.affinityNodesCount(CACHE_NAME));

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

        AffinityAssignment aff = affinity(CU.cacheId(CACHE_NAME), ctx.affinityTopologyVersion());

        for (PartitionOwners partOwners : groupOwners(ctx, CACHE_NAME)) {
            assertEquals("Unexpected number of copies [part=" + partOwners.partition() + ']',
                2, partOwners.nodeIds().size());

            assertEquals(primaryId(aff, partOwners.partition()), partOwners.nodeIds().get(0));
        }
    }

    /**
     * A replicated group reports {@code Integer.MAX_VALUE} backups, and its copy set is the affinity node set,
     * that is all server nodes of the snapshot.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testReplicatedGroup() throws Exception {
        startGridsMultiThreaded(3);

        createCache(new CacheConfiguration<>(REPL_CACHE_NAME)
            .setCacheMode(CacheMode.REPLICATED)
            .setPartitionLossPolicy(PartitionLossPolicy.READ_WRITE_SAFE)
            .setAffinity(new RendezvousAffinityFunction(false, PARTS)));

        fillCache(REPL_CACHE_NAME);

        awaitPartitionMapExchange();

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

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
     * The size of the affinity node set is a configuration-level value: the snapshot answers it for every
     * group of the snapshot without reading the partition owners, an unknown group is a caller bug, and a
     * clean rendezvous configuration has no configuration-only blockers.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testAffinityNodesCountAndCleanBlockers() throws Exception {
        startGridsMultiThreaded(3);

        createCache(partitionedCache(CACHE_NAME, 1));

        createCache(new CacheConfiguration<>(REPL_CACHE_NAME)
            .setCacheMode(CacheMode.REPLICATED)
            .setPartitionLossPolicy(PartitionLossPolicy.READ_WRITE_SAFE)
            .setAffinity(new RendezvousAffinityFunction(false, PARTS)));

        awaitPartitionMapExchange();

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        assertFalse(ctx.ownersRead());

        assertEquals(3, ctx.affinityNodesCount(CACHE_NAME));
        assertEquals(3, ctx.affinityNodesCount(REPL_CACHE_NAME));

        assertFalse("Reading the affinity node count must not raise the owners flag", ctx.ownersRead());

        try {
            ctx.affinityNodesCount("unknown-group");

            fail("An unknown group must be a caller bug");
        }
        catch (IllegalArgumentException expected) {
            // Expected: the snapshot knows the size of every group of the snapshot, and nothing else.
        }

        assertTrue(ctx.configOnlyBlockers().toString(), ctx.configOnlyBlockers().isEmpty());
    }

    /**
     * The configuration-level conditions of the configuration-only proof are reported by the snapshot: a custom
     * affinity class blocks, and copy filters without {@code excludeNeighbors} block.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testConfigOnlyBlockers() throws Exception {
        startGridsMultiThreaded(3);

        createCache(new CacheConfiguration<>(CACHE_NAME)
            .setCacheMode(CacheMode.PARTITIONED)
            .setBackups(1)
            .setPartitionLossPolicy(PartitionLossPolicy.READ_WRITE_SAFE)
            .setAffinity(new CustomAffinityFunction(false, PARTS)));

        createCache(new CacheConfiguration<>(REPL_CACHE_NAME)
            .setCacheMode(CacheMode.REPLICATED)
            .setPartitionLossPolicy(PartitionLossPolicy.READ_WRITE_SAFE)
            .setAffinity(new RendezvousAffinityFunction(false, PARTS)
                .setAffinityBackupFilter((node, res) -> true)));

        awaitPartitionMapExchange();

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        Map<String, String> blockers = ctx.configOnlyBlockers();

        assertEquals(blockers.toString(), 2, blockers.size());
        assertTrue(blockers.get(CACHE_NAME), blockers.get(CACHE_NAME).contains("not RendezvousAffinityFunction"));
        assertTrue(blockers.get(REPL_CACHE_NAME),
            blockers.get(REPL_CACHE_NAME).contains("copy filters are set without excludeNeighbors"));

        assertNull("Custom affinity, not Rendezvous, expected null filter",
            ctx.cacheGroups().get(CACHE_NAME).affinityBackupFilter());
        assertNotNull("Rendezvous with filter, expected non-null filter",
            ctx.cacheGroups().get(REPL_CACHE_NAME).affinityBackupFilter());
    }

    /**
     * A copy filter together with {@code excludeNeighbors} does not block the configuration-only proof: the
     * fill-up pass of the affinity function reaches the full number of copies.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testConfigOnlyBlockersWithExcludeNeighbors() throws Exception {
        startGridsMultiThreaded(3);

        createCache(new CacheConfiguration<>(CACHE_NAME)
            .setCacheMode(CacheMode.PARTITIONED)
            .setBackups(1)
            .setPartitionLossPolicy(PartitionLossPolicy.READ_WRITE_SAFE)
            .setAffinity(new RendezvousAffinityFunction(true, PARTS)
                .setAffinityBackupFilter((node, res) -> true)));

        awaitPartitionMapExchange();

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        assertTrue(ctx.configOnlyBlockers().toString(), ctx.configOnlyBlockers().isEmpty());
    }

    /**
     * A cache group without backups leaves the snapshot entirely when the exclusion is requested: it is absent
     * from the group configuration, from the affinity view, from the configuration-level blockers and from the
     * partition owners; its name is reported so the user can be told what the answer does not cover. The
     * exclusion is opt-in: {@code false} keeps every group.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testNoBackupGroupsAreExcluded() throws Exception {
        startGridsMultiThreaded(3);

        createCache(partitionedCache(CACHE_NAME, 1));
        createCache(partitionedCache(NO_BACKUP_CACHE_NAME, 0));

        // A blocker of the excluded group must not block the answer either.
        createCache(new CacheConfiguration<>(NO_BACKUP_BLOCKED_CACHE_NAME)
            .setCacheMode(CacheMode.PARTITIONED)
            .setBackups(0)
            .setPartitionLossPolicy(PartitionLossPolicy.READ_WRITE_SAFE)
            .setAffinity(new CustomAffinityFunction(false, PARTS)));

        awaitPartitionMapExchange();

        SafeToStopSetsContextImpl kept = new SafeToStopSetsContextImpl(grid(0));

        assertEquals(new HashSet<>(Arrays.asList(CACHE_NAME, NO_BACKUP_CACHE_NAME, NO_BACKUP_BLOCKED_CACHE_NAME)),
            kept.cacheGroups().keySet());
        assertTrue("The exclusion must be opt-in: " + kept.excludedCacheGroups(),
            kept.excludedCacheGroups().isEmpty());

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0), true);

        assertEquals(Collections.singleton(CACHE_NAME), ctx.cacheGroups().keySet());
        assertEquals("The excluded groups are reported in the group name order",
            Arrays.asList(NO_BACKUP_BLOCKED_CACHE_NAME, NO_BACKUP_CACHE_NAME),
            new ArrayList<>(ctx.excludedCacheGroups().keySet()));
        assertEquals("Every exclusion carries the reason of the exclusion",
            Collections.singleton(SafeToStopSetsContextImpl.NO_BACKUP_REASON),
            new HashSet<>(ctx.excludedCacheGroups().values()));

        assertTrue("The configuration of an excluded group must not block the answer: " + ctx.configOnlyBlockers(),
            ctx.configOnlyBlockers().isEmpty());

        assertNotNull(ctx.affinityNodesCount(CACHE_NAME));

        Set<String> ownerGrps = new HashSet<>();

        for (PartitionOwners owners : ctx.partitionOwners())
            ownerGrps.add(owners.cacheGroupName());

        assertEquals("The partitions of an excluded group must not be read", Collections.singleton(CACHE_NAME),
            ownerGrps);
    }

    /**
     * A replicated group has {@link Integer#MAX_VALUE} as its configured number of backups, so it is never
     * treated as a group without backups.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testReplicatedGroupIsNotExcluded() throws Exception {
        startGridsMultiThreaded(3);

        createCache(new CacheConfiguration<>(REPL_CACHE_NAME)
            .setCacheMode(CacheMode.REPLICATED)
            .setPartitionLossPolicy(PartitionLossPolicy.READ_WRITE_SAFE));

        awaitPartitionMapExchange();

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0), true);

        assertEquals(Collections.singleton(REPL_CACHE_NAME), ctx.cacheGroups().keySet());
        assertTrue("A replicated group must not be excluded: " + ctx.excludedCacheGroups(),
            ctx.excludedCacheGroups().isEmpty());
    }

    /**
     * The options of the run are carried to the snapshot untouched, in the name order: the core does not
     * interpret them, it only passes them to the strategies through the context. A snapshot taken without
     * options has an empty map, not {@code null}.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testStrategyOptionsAreCarriedToTheContext() throws Exception {
        startGridsMultiThreaded(2);

        awaitPartitionMapExchange();

        Map<String, String> opts = new LinkedHashMap<>();

        opts.put("baz", "");
        opts.put("bar", "1");

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0), false, opts, null);

        assertEquals("The options of the run are carried as they are", opts, ctx.strategyOptions());

        assertTrue("A snapshot taken without options has an empty map",
            new SafeToStopSetsContextImpl(grid(0)).strategyOptions().isEmpty());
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
        startGridsMultiThreaded(3);

        createCache(partitionedCache(CACHE_NAME, 1));

        // The configuration of this group would block the configuration-only proof, and the group itself has
        // backups, so only the strategy can remove it from the answer.
        createCache(new CacheConfiguration<>(NO_BACKUP_BLOCKED_CACHE_NAME)
            .setCacheMode(CacheMode.PARTITIONED)
            .setBackups(2)
            .setPartitionLossPolicy(PartitionLossPolicy.READ_WRITE_SAFE)
            .setAffinity(new CustomAffinityFunction(false, PARTS)));

        awaitPartitionMapExchange();

        String reason = "the strategy does not cover this group";

        SafeToStopSetsStrategy strategy = new ExcludingContextStrategy(
            Collections.singletonMap(NO_BACKUP_BLOCKED_CACHE_NAME, reason));

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(
            grid(0), false, Collections.emptyMap(), strategy);

        assertEquals(Collections.singleton(CACHE_NAME), ctx.cacheGroups().keySet());
        assertEquals(Collections.singletonMap(NO_BACKUP_BLOCKED_CACHE_NAME, reason), ctx.excludedCacheGroups());
        assertTrue("The configuration of an excluded group must not block the answer: " + ctx.configOnlyBlockers(),
            ctx.configOnlyBlockers().isEmpty());
        assertNotNull(ctx.affinityNodesCount(CACHE_NAME));

        try {
            ctx.affinityNodesCount(NO_BACKUP_BLOCKED_CACHE_NAME);

            fail("The affinity of an excluded group must not be read");
        }
        catch (IllegalArgumentException expected) {
            // Expected: the excluded group is not part of the snapshot at all.
        }

        Set<String> ownerGrps = new HashSet<>();

        for (PartitionOwners owners : ctx.partitionOwners())
            ownerGrps.add(owners.cacheGroupName());

        assertEquals("The partitions of an excluded group must not be read", Collections.singleton(CACHE_NAME),
            ownerGrps);
    }

    /**
     * The nodes of the graceful shutdown kill set are excluded from the snapshot nodes and reported separately.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testGracefulShutdownNodesAreExcluded() throws Exception {
        startGridsMultiThreaded(3);

        createCache(partitionedCache(CACHE_NAME, 1));

        fillCache(CACHE_NAME);

        awaitPartitionMapExchange();

        UUID stoppingNodeId = grid(1).localNode().id();

        Set<UUID> killSet = new HashSet<>();
        killSet.add(stoppingNodeId);

        grid(0).context().distributedMetastorage().write(
            SafeToStopSetsContextImpl.GRACEFUL_SHUTDOWN_NODES_KEY,
            new HashSet<>(killSet));

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        assertEquals(killSet, new HashSet<>(ctx.gracefulShutdownNodeIds()));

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
     * not change, and the bound falls to a singleton.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testCopiesExcludeGracefulShutdownNodes() throws Exception {
        startGridsMultiThreaded(3);

        // Three nodes with two backups: every partition has all three nodes as its affinity nodes.
        createCache(partitionedCache(CACHE_NAME, 2));

        fillCache(CACHE_NAME);

        awaitPartitionMapExchange();

        SafeToStopSetsContextImpl before = new SafeToStopSetsContextImpl(grid(0));

        assertEquals(3, before.affinityNodesCount(CACHE_NAME));
        assertEquals(3, before.minCopiesCount(CACHE_NAME));
        assertEquals(2, SafeToStopSetsSupport.maxSafeSetSize(before));

        Set<UUID> killSet = Collections.singleton(grid(1).localNode().id());

        grid(0).context().distributedMetastorage().write(
            SafeToStopSetsContextImpl.GRACEFUL_SHUTDOWN_NODES_KEY,
            new HashSet<>(killSet));

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        assertEquals(killSet, new HashSet<>(ctx.gracefulShutdownNodeIds()));
        assertEquals(2, ctx.nodes().size());

        assertEquals("The stopping node is still an affinity node", 3, ctx.affinityNodesCount(CACHE_NAME));
        assertEquals("The copies of the stopping node are not counted", 2, ctx.minCopiesCount(CACHE_NAME));

        assertEquals(1, SafeToStopSetsSupport.maxSafeSetSize(ctx));
        assertEquals("The ceiling keeps the set capacity of the ownership path", 2,
            SafeToStopSetsSupport.maxSetSizeCeiling(ctx));
    }

    /**
     * For a replicated group every node holds a copy of every partition, so the copy count is the affinity node
     * count, and a graceful shutdown node lowers both by one: the group obeys the same rule as a partitioned one,
     * and the special case of the replicated mode is not needed.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testReplicatedCopiesExcludeGracefulShutdownNodes() throws Exception {
        startGridsMultiThreaded(3);

        createCache(new CacheConfiguration<>(REPL_CACHE_NAME)
            .setCacheMode(CacheMode.REPLICATED)
            .setPartitionLossPolicy(PartitionLossPolicy.READ_WRITE_SAFE)
            .setAffinity(new RendezvousAffinityFunction(false, PARTS)));

        fillCache(REPL_CACHE_NAME);

        awaitPartitionMapExchange();

        SafeToStopSetsContextImpl before = new SafeToStopSetsContextImpl(grid(0));

        assertEquals(3, before.affinityNodesCount(REPL_CACHE_NAME));
        assertEquals(3, before.minCopiesCount(REPL_CACHE_NAME));
        assertEquals(2, SafeToStopSetsSupport.maxSafeSetSize(before));

        Set<UUID> killSet = Collections.singleton(grid(1).localNode().id());

        grid(0).context().distributedMetastorage().write(
            SafeToStopSetsContextImpl.GRACEFUL_SHUTDOWN_NODES_KEY,
            new HashSet<>(killSet));

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        assertEquals("The stopping node is still an affinity node", 3, ctx.affinityNodesCount(REPL_CACHE_NAME));
        assertEquals("The copy of the stopping node is not counted", 2, ctx.minCopiesCount(REPL_CACHE_NAME));

        assertEquals(1, SafeToStopSetsSupport.maxSafeSetSize(ctx));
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
        startGridsMultiThreaded(3);

        // A group without backups keeps exactly one copy of every partition, so excluding one node from the
        // snapshot leaves the partitions of that node without a single owner.
        createCache(partitionedCache(NO_BACKUP_CACHE_NAME, 0));

        fillCache(NO_BACKUP_CACHE_NAME);

        awaitPartitionMapExchange();

        Set<UUID> killSet = Collections.singleton(grid(1).localNode().id());

        grid(0).context().distributedMetastorage().write(
            SafeToStopSetsContextImpl.GRACEFUL_SHUTDOWN_NODES_KEY,
            new HashSet<>(killSet));

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        assertTrue("The snapshot is usable until the partition owners are read", ctx.partitionOwnersAvailable());

        try {
            ctx.partitionOwners();

            fail("A partition without an owner must not be reported");
        }
        catch (IgniteException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("No owner is left"));
        }

        assertTrue(ctx.notReady());
        assertFalse("A snapshot that lost a partition is not usable any more", ctx.partitionOwnersAvailable());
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

        Set<Integer> lost = grp.topology().lostPartitions();

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        assertTrue("The snapshot stays readable until the owners are built", ctx.partitionOwnersAvailable());

        try {
            ctx.partitionOwners();

            fail("A partition without a single copy must not be reported as owned [lost=" + lost + ']');
        }
        catch (IgniteException expected) {
            assertTrue(expected.getMessage(),
                expected.getMessage().contains("No copy of the partition holds the whole data"));
            assertTrue(expected.getMessage(), expected.getMessage().contains("copyStates"));
            assertTrue(expected.getMessage(), expected.getMessage().contains("lostPartitions"));
        }

        assertTrue(ctx.notReady());
        assertFalse("A snapshot that lost a partition is not usable any more", ctx.partitionOwnersAvailable());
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

        assertFalse(ctx.partitionOwnersAvailable());
        assertTrue(ctx.notReady());
        assertFalse(ctx.notReadyReasons().isEmpty());
        assertTrue(ctx.nodes().size() <= 1);

        try {
            ctx.partitionOwners();

            fail("Partition owners must not be readable on a non-ready snapshot");
        }
        catch (RuntimeException expected) {
            // Expected: the command fails closed instead of printing a partial answer.
        }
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

        grid(1).createCache(new CacheConfiguration<>(CACHE_NAME)
            .setCacheMode(CacheMode.PARTITIONED)
            .setBackups(1)
            .setPartitionLossPolicy(PartitionLossPolicy.READ_WRITE_SAFE)
            .setNodeFilter(cacheNodeFilter())
            .setAffinity(new RendezvousAffinityFunction(false, PARTS)));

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
     * A group with the disabled rebalance cannot have a final partition distribution: the copies are not moved to
     * the affinity nodes, so the affinity assignment does not describe them.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testRebalanceDisabledMakesDistributionNotFinal() throws Exception {
        startGridsMultiThreaded(3);

        createCache(partitionedCache(NO_REBALANCE_CACHE_NAME, 1)
            .setRebalanceMode(CacheRebalanceMode.NONE));

        awaitPartitionMapExchange();

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        assertTrue(ctx.partitionOwnersAvailable());
        assertFalse(ctx.ownershipStable());
        assertEquals(Collections.singleton(NO_REBALANCE_CACHE_NAME), ctx.warnings().keySet());
    }

    /**
     * A group with the {@code IGNORE} partition loss policy cannot have a final partition distribution: the topology
     * does not track the loss of such a group.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testIgnoreLossPolicyMakesDistributionNotFinal() throws Exception {
        startGridsMultiThreaded(3);

        createCache(partitionedCache(IGNORE_LOSS_CACHE_NAME, 1)
            .setPartitionLossPolicy(PartitionLossPolicy.IGNORE));

        awaitPartitionMapExchange();

        SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(grid(0));

        assertTrue(ctx.partitionOwnersAvailable());
        assertFalse(ctx.ownershipStable());
        assertEquals(Collections.singleton(IGNORE_LOSS_CACHE_NAME), ctx.warnings().keySet());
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

        createCache(new CacheConfiguration<>(REPL_CACHE_NAME)
            .setCacheMode(CacheMode.REPLICATED)
            .setPartitionLossPolicy(PartitionLossPolicy.READ_WRITE_SAFE)
            .setAffinity(new RendezvousAffinityFunction(false, PARTS)));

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

        // Enough partitions for the stopped node to be an affinity node of some of them.
        createCache(partitionedCache(CACHE_NAME, 2, 1024));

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

        assertEquals(1, SafeToStopSetsSupport.maxSafeSetSize(ctx));
        assertEquals(2, SafeToStopSetsSupport.maxSetSizeCeiling(ctx));

        List<List<UUID>> res = new BackupsCountStrategy().split(ctx);

        assertEquals(ids(ctx.nodes()), new HashSet<>(singletons(res)));
        assertFalse("The configuration path must answer without the owners", ctx.ownersRead());

        assertOutcome(res, ctx, SafeToStopSetsVerification.Outcome.CONFIG_ONLY);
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
     * @param name Cache name.
     * @param backups Number of backups.
     * @return Partitioned cache configuration.
     */
    private static CacheConfiguration<Object, Object> partitionedCache(String name, int backups) {
        return partitionedCache(name, backups, PARTS);
    }

    /**
     * @param name Cache name.
     * @param backups Number of backups.
     * @param parts Number of partitions.
     * @return Partitioned cache configuration.
     */
    private static CacheConfiguration<Object, Object> partitionedCache(String name, int backups, int parts) {
        return new CacheConfiguration<>(name)
            .setCacheMode(CacheMode.PARTITIONED)
            .setBackups(backups)
            .setPartitionLossPolicy(PartitionLossPolicy.READ_WRITE_SAFE)
            .setAffinity(new RendezvousAffinityFunction(false, parts));
    }

    /**
     * @param ccfg Cache configuration.
     */
    private void createCache(CacheConfiguration<Object, Object> ccfg) {
        // A dynamic cache configuration is distributed over the cluster, so one call is enough.
        grid(0).createCache(ccfg);
    }

    /**
     * @param name Cache name.
     */
    private void fillCache(String name) {
        IgniteCache<Integer, Integer> cache = grid(0).cache(name);

        for (int i = 0; i < 1000; i++)
            cache.put(i, i);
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
     * @param grpId Cache group ID.
     * @param topVer Topology version of the snapshot.
     * @return Ready affinity assignment of the group.
     */
    private AffinityAssignment affinity(int grpId, AffinityTopologyVersion topVer) {
        CacheGroupContext grp = grid(0).context().cache().cacheGroup(grpId);

        assertNotNull(grp);

        return grp.affinity().readyAffinity(topVer);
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

    /**
     * @param nodes Nodes.
     * @return IDs of the nodes.
     */
    private static Set<UUID> ids(List<ClusterNode> nodes) {
        return nodes.stream().map(ClusterNode::id).collect(Collectors.toSet());
    }

    /**
     * @param ctx Snapshot.
     * @param grpName Cache group name.
     * @return Owners of the partitions of the group.
     */
    private static List<PartitionOwners> groupOwners(SafeToStopSetsContext ctx, String grpName) {
        List<PartitionOwners> res = new ArrayList<>();

        for (PartitionOwners partOwners : ctx.partitionOwners()) {
            if (grpName.equals(partOwners.cacheGroupName()))
                res.add(partOwners);
        }

        return res;
    }

    /** A subclass of the default affinity to check the exact class comparison of the configuration-only proof. */
    private static class CustomAffinityFunction extends RendezvousAffinityFunction {
        /**
         * @param exclNeighbors Exclude neighbors.
         * @param parts Partitions.
         */
        CustomAffinityFunction(boolean exclNeighbors, int parts) {
            super(exclNeighbors, parts);
        }
    }

    /** A strategy that declares the given groups as not covered; it must never be split. */
    private static class ExcludingContextStrategy implements SafeToStopSetsStrategy {
        /** Declaration of the strategy. */
        private final Map<String, String> excluded;

        /**
         * @param excluded Group name to the reason why the group is not covered.
         */
        ExcludingContextStrategy(Map<String, String> excluded) {
            this.excluded = excluded;
        }

        /** {@inheritDoc} */
        @Override public String name() {
            return "excluding-context";
        }

        /** {@inheritDoc} */
        @Override public Map<String, String> excludeCacheGroups(Map<String, String> options,
            Map<String, CacheGroupInfo> cacheGroupInfos) {
            return excluded;
        }

        /** {@inheritDoc} */
        @Override public List<List<UUID>> split(SafeToStopSetsContext ctx) {
            throw new AssertionError("The exclusions must be applied before the split");
        }
    }
}

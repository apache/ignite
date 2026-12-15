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

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.ignite.IgniteException;
import org.junit.Test;

import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.aff;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.assertExactPartition;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.copies;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.grp;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.ids;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.ownersFor;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.repl;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.singletons;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Tests the default {@code backups-count} strategy against the snapshot contract, without a cluster: the
 * answer is derived from the configuration, the group bound is {@code min(mcopies) - 1} over all groups, where
 * {@code mcopies} is the smallest number of copies of a partition, and the partition owners are read only when
 * the partition distribution is not final.
 */
public class SafeToStopSetsBackupsCountStrategySelfTest {
    /** Name of the group used in the configuration. */
    private static final String GRP = "grp";

    /** Name of the second group used in the configuration. */
    private static final String GRP2 = "grp2";

    /**
     * The strategy name is the value of the {@code --strategy} command line option.
     */
    @Test
    public void testName() {
        assertEquals("backups-count", new BackupsCountStrategy().name());
    }

    /**
     * With one backup a partition has two copies, so no two nodes may be stopped together: the answer is all
     * singletons and the partition owners are not read.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testOneBackupIsSingletons() throws Exception {
        List<UUID> nodes = ids(6);

        TestSafeToStopSetsContext ctx = ctx(nodes, grp(GRP, 1), aff(GRP, 6), copies(GRP, 2),
            Collections.emptyList());

        List<List<UUID>> res = new BackupsCountStrategy().split(ctx);

        // copies = 2, maxSetSize = 1.
        assertEquals(nodes, singletons(res));
        assertFalse("The partition owners must not be read on the configuration path", ctx.ownersRead());
    }

    /**
     * With several groups the bound is the smallest one, and the round-robin deal is deterministic: the
     * group sizes differ by at most one and every node appears exactly once.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testMinBoundOverGroups() throws Exception {
        List<UUID> nodes = ids(7);

        Map<String, CacheGroupInfo> grps = new LinkedHashMap<>();
        grps.put(GRP, grp(GRP, 2));
        grps.put(GRP2, repl(GRP2));

        // The partitioned group bounds the answer: backups = 2, |affinityNodes| = 7, copies = 3.
        // The replicated group has 4 affinity nodes, copies = 4, and does not change the bound.
        TestSafeToStopSetsContext ctx = ctx(nodes, grps, aff(GRP, 7, GRP2, 4),
            copies(GRP, 3, GRP2, 4), Collections.emptyList());

        List<List<UUID>> res = new BackupsCountStrategy().split(ctx);

        // maxSetSize = 3 - 1 = 2: 7 nodes over 4 sets, sizes 2, 2, 2, 1.
        assertEquals(4, res.size());
        assertEquals(Arrays.asList(nodes.get(0), nodes.get(4)), res.get(0));
        assertEquals(Arrays.asList(nodes.get(1), nodes.get(5)), res.get(1));
        assertEquals(Arrays.asList(nodes.get(2), nodes.get(6)), res.get(2));
        assertEquals(Arrays.asList(nodes.get(3)), res.get(3));

        assertExactPartition(res, nodes);
        assertFalse("The partition owners must not be read on the configuration path", ctx.ownersRead());
    }

    /**
     * Without backups a partition has a single copy, so no two nodes may be stopped together: the answer is
     * all singletons and the partition owners are still not read.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testZeroBackupsAreSingletons() throws Exception {
        List<UUID> nodes = ids(6);

        TestSafeToStopSetsContext ctx = ctx(nodes, grp(GRP, 0), aff(GRP, 6), copies(GRP, 1),
            Collections.emptyList());

        List<List<UUID>> res = new BackupsCountStrategy().split(ctx);

        assertEquals(nodes, singletons(res));
        assertFalse(ctx.ownersRead());
    }

    /**
     * For a replicated group the copy set is the affinity node set, not the server nodes: a persistent
     * cluster with the baseline smaller than the node set is bounded by the baseline.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testReplicatedGroupIsBoundedByAffinityNodes() throws Exception {
        List<UUID> nodes = ids(6);

        TestSafeToStopSetsContext ctx = ctx(nodes, repl(GRP), aff(GRP, 3), copies(GRP, 3),
            Collections.emptyList());

        List<List<UUID>> res = new BackupsCountStrategy().split(ctx);

        // copies = |affinityNodes| = 3, maxSetSize = 2: three sets of two nodes.
        assertEquals(3, res.size());
        assertEquals(Arrays.asList(nodes.get(0), nodes.get(3)), res.get(0));
        assertEquals(Arrays.asList(nodes.get(1), nodes.get(4)), res.get(1));
        assertEquals(Arrays.asList(nodes.get(2), nodes.get(5)), res.get(2));

        assertExactPartition(res, nodes);
        assertFalse(ctx.ownersRead());
    }

    /**
     * The bound comes from the copy count, not from the affinity node count: the configuration asks for three
     * copies and the affinity node set has six nodes, but one copy of every partition is already stopping, so
     * only two copies are left and no two nodes may be stopped together. The answer stays configuration-only.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testMinCopiesBoundWithKillSet() throws Exception {
        List<UUID> nodes = ids(6);

        TestSafeToStopSetsContext ctx = ctx(nodes, grp(GRP, 2), aff(GRP, 6), copies(GRP, 2),
            Collections.emptyList());

        assertEquals("The copy count bounds the set", 1, SafeToStopSetsSupport.maxSafeSetSize(ctx));

        List<List<UUID>> res = new BackupsCountStrategy().split(ctx);

        assertEquals(nodes, singletons(res));
        assertFalse("The configuration path must answer without the owners", ctx.ownersRead());

        assertEquals(SafeToStopSetsVerification.Outcome.CONFIG_ONLY, SafeToStopSetsSupport.verify(res, ctx).outcome());
    }

    /**
     * The ceiling of the greedy pass does not follow the copy count: a set of two nodes is still a candidate for
     * the ownership path, where the owner hypergraph decides whether the pair is safe. A narrowed copy count must
     * not turn the node set into all singletons there.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testMaxSetSizeCeilingIsIndependentOfMinCopies() throws Exception {
        List<UUID> nodes = ids(6);

        TestSafeToStopSetsContext ctx = ctx(nodes, grp(GRP, 2), aff(GRP, 6), copies(GRP, 2),
            Collections.emptyList());

        assertEquals("The copy count bounds the set", 1, SafeToStopSetsSupport.maxSafeSetSize(ctx));
        assertEquals("The affinity node count is not the copy count", 2,
            SafeToStopSetsSupport.maxSetSizeCeiling(ctx));

        // The partition distribution is not final: the strategy reads the owners and packs by the hypergraph.
        ctx.ownershipStable(false);

        List<List<UUID>> res = new BackupsCountStrategy().split(ctx);

        assertTrue("The state guard must read the partition owners", ctx.ownersRead());
        assertExactPartition(res, nodes);

        assertTrue("The ceiling must still allow sets of two nodes, got " + res, res.size() < nodes.size());

        for (List<UUID> grp : res)
            assertTrue("A set exceeds the ceiling: " + grp, grp.size() <= 2);

        assertEquals(SafeToStopSetsVerification.Outcome.OWNERSHIP, SafeToStopSetsSupport.verify(res, ctx).outcome());
    }

    /**
     * A single node is always a valid answer: the one singleton, nothing else.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testSingleNode() throws Exception {
        List<UUID> nodes = ids(1);

        TestSafeToStopSetsContext ctx = ctx(nodes, grp(GRP, 1), aff(GRP, 1), copies(GRP, 1),
            Collections.emptyList());

        List<List<UUID>> res = new BackupsCountStrategy().split(ctx);

        assertEquals(1, res.size());
        assertEquals(nodes, singletons(res));
    }

    /**
     * The configuration-level conditions are materialized by the snapshot: a non-empty blocker map is a
     * refusal with the group names and the reasons, and the partition owners are not read.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testConfigOnlyBlockersRefuse() throws Exception {
        List<UUID> nodes = ids(6);

        TestSafeToStopSetsContext ctx = ctx(nodes, grp(GRP, 2), aff(GRP, 6), copies(GRP, 3),
            Collections.emptyList());

        ctx.blocker(GRP, "affinity is org.example.CustomAffinity, not RendezvousAffinityFunction");
        ctx.blocker(GRP2, "copy filters are set without excludeNeighbors");

        try {
            new BackupsCountStrategy().split(ctx);

            fail("A blocked configuration must be refused");
        }
        catch (IllegalArgumentException expected) {
            String msg = expected.getMessage();

            assertTrue(msg, msg.contains("The strategy \"" + BackupsCountStrategy.NAME
                + "\" cannot derive the number of copies from the configuration."));
            assertTrue(msg, msg.contains("Reasons:"));
            assertTrue(msg, msg.contains("\n  - Cache group [" + GRP
                + "]: affinity is org.example.CustomAffinity, not RendezvousAffinityFunction"));
            assertTrue(msg, msg.contains("\n  - Cache group [" + GRP2
                + "]: copy filters are set without excludeNeighbors"));
            assertTrue(msg, msg.contains("Use the --strategy option to read the actual partition distribution "
                + "instead."));
        }

        assertFalse("A refusal must not read the partition owners", ctx.ownersRead());
    }

    /**
     * A cluster with many blocking cache groups must not print one line per group: the reasons are grouped, the
     * names of one reason are cut and the count of the rest is printed. The number of lines then depends on the
     * number of distinct reasons, not on the number of groups.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testManyBlockersAreGroupedByReason() throws Exception {
        List<UUID> nodes = ids(6);

        TestSafeToStopSetsContext ctx = ctx(nodes, grp(GRP, 2), aff(GRP, 6), copies(GRP, 3),
            Collections.emptyList());

        String affBlocker = "affinity is org.example.CustomAffinity, not RendezvousAffinityFunction";

        for (int i = 1; i <= 6; i++)
            ctx.blocker("Aff" + i, affBlocker);

        ctx.blocker("Filters", "copy filters are set without excludeNeighbors");

        try {
            new BackupsCountStrategy().split(ctx);

            fail("A blocked configuration must be refused");
        }
        catch (IllegalArgumentException expected) {
            String msg = expected.getMessage();

            assertTrue(msg, msg.contains("\n  - " + affBlocker
                + " (6 cache groups): Aff1, Aff2, Aff3, Aff4, Aff5 and 1 more"));
            assertTrue(msg, msg.contains("\n  - copy filters are set without excludeNeighbors (1 cache group): "
                + "Filters"));
            assertFalse("The cut names must not be printed: " + msg, msg.contains("Aff6"));
        }
    }

    /**
     * A cluster without a single user cache group has no copy bound at all, so every node may be stopped
     * together. The "no limit" sentinel must not be used to compute the number of groups: the ceiling of
     * {@code nodes / sentinel} overflows into a negative capacity.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testNoCacheGroupsIsSingleGroup() throws Exception {
        List<UUID> nodes = ids(6);

        TestSafeToStopSetsContext ctx = new TestSafeToStopSetsContext(
            nodes, Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(), Collections.emptyList());

        assertEquals("No user cache group means no copy bound", Integer.MAX_VALUE,
            SafeToStopSetsSupport.maxSafeSetSize(ctx));

        List<List<UUID>> res = new BackupsCountStrategy().split(ctx);

        assertEquals(1, res.size());
        assertEquals(nodes, res.get(0));
        assertFalse("There are no partition owners to read without cache groups", ctx.ownersRead());
    }

    /**
     * The state guard is not a refusal: when the partition distribution is not final the
     * strategy reads the partition owners and computes from them. The engine itself is wired by
     * the next stage, so the read is observed here and the computation is not.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testDistributionNotFinalReadsOwners() throws Exception {
        List<UUID> nodes = ids(6);

        // A node was drained, the rebalance is not finished: three partitions are down to the two copies
        // {A,B}, the rest still have the regular three copies {A,B,C}.
        List<PartitionOwners> owners = ownersFor(nodes,
            new int[][] {{0, 1}, {0, 1}, {0, 1}, {0, 1, 2}, {0, 1, 2}, {0, 1, 2}});

        TestSafeToStopSetsContext ctx = ctx(nodes, grp(GRP, 2), aff(GRP, 6), copies(GRP, 3), owners);

        ctx.ownershipStable(false);

        List<List<UUID>> res = new BackupsCountStrategy().split(ctx);

        assertTrue("The state guard must read the partition owners", ctx.ownersRead());
        assertExactPartition(res, nodes);

        // No set may contain the pair {A,B}: those two nodes hold both remaining copies of three
        // partitions.
        for (List<UUID> grp : res)
            assertFalse("The set " + grp + " holds both copies of the drained partitions",
                grp.contains(nodes.get(0)) && grp.contains(nodes.get(1)));

        SafeToStopSetsVerification ver = SafeToStopSetsSupport.verify(res, ctx);

        assertEquals(SafeToStopSetsVerification.Outcome.OWNERSHIP, ver.outcome());
    }

    /**
     * The state guard cannot read the partition owners of a non-ready snapshot: the read fails and the strategy
     * does not hide it behind its own failure.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testDistributionNotFinalOnNonReadySnapshot() throws Exception {
        List<UUID> nodes = ids(6);

        TestSafeToStopSetsContext ctx = ctx(nodes, grp(GRP, 2), aff(GRP, 6), copies(GRP, 3),
            Collections.emptyList());

        ctx.ownershipStable(false);
        ctx.ownersAvailable(false);

        try {
            new BackupsCountStrategy().split(ctx);

            fail("The answer must not be computed from a non-ready snapshot");
        }
        catch (IgniteException expected) {
            // Expected: the read itself fails closed.
        }
    }

    /**
     * @param nodes Node IDs, in snapshot order.
     * @param groups Group configurations.
     * @param affinityNodes Affinity node set sizes.
     * @param minCopies Copy counts of the groups.
     * @param owners Partition owners.
     * @return Fake snapshot.
     */
    private static TestSafeToStopSetsContext ctx(
        List<UUID> nodes,
        Map<String, CacheGroupInfo> groups,
        Map<String, Integer> affinityNodes,
        Map<String, Integer> minCopies,
        List<PartitionOwners> owners) {
        return new TestSafeToStopSetsContext(nodes, new LinkedHashMap<>(groups), affinityNodes, minCopies, owners);
    }

    /**
     * @param nodes Node IDs, in snapshot order.
     * @param grp Single group configuration.
     * @param affinityNodes Affinity node set sizes.
     * @param minCopies Copy counts of the groups.
     * @param owners Partition owners.
     * @return Fake snapshot with the one group.
     */
    private static TestSafeToStopSetsContext ctx(
        List<UUID> nodes,
        CacheGroupInfo grp,
        Map<String, Integer> affinityNodes,
        Map<String, Integer> minCopies,
        List<PartitionOwners> owners) {
        Map<String, CacheGroupInfo> grps = new LinkedHashMap<>();
        grps.put(grp.name(), grp);

        return new TestSafeToStopSetsContext(nodes, grps, affinityNodes, minCopies, owners);
    }
}

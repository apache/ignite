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

import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.GRP;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.aff;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.assertExactPartition;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.copies;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.ctx;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.grp;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.ids;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.ownersFor;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.repl;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.setsOf;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.singletons;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Tests the default {@code backups-count} strategy against the snapshot contract, without a cluster: the
 * answer is derived from the configuration, the group bound is {@code min(mcopies) - 1} over all groups, where
 * {@code mcopies} is the smallest number of copies of a partition, and the partition owners are read when the
 * partition distribution is not final or when a cache group blocks the configuration path.
 */
public class SafeToStopSetsBackupsCountStrategySelfTest {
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
     * singletons and the partition owners are not read. Without backups a partition has a single copy: the real
     * snapshot blocks the configuration path for such a group, so this stub context checks only the guard of the
     * configuration path and the answer stays all singletons.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testOneOrZeroBackupsAreSingletons() throws Exception {
        List<UUID> nodes = ids(6);

        TestSafeToStopSetsContext oneBackup = ctx(nodes, grp(GRP, 1), aff(GRP, 6), copies(GRP, 2),
            Collections.emptyList());

        // copies = 2, maxSetSize = 1.
        List<List<UUID>> oneBackupRes = new BackupsCountStrategy().split(oneBackup);

        assertEquals(nodes, singletons(oneBackupRes));
        assertFalse("The partition owners must not be read on the configuration path", oneBackup.ownersRead());

        TestSafeToStopSetsContext zeroBackups = ctx(nodes, grp(GRP, 0), aff(GRP, 6), copies(GRP, 1),
            Collections.emptyList());

        List<List<UUID>> zeroBackupsRes = new BackupsCountStrategy().split(zeroBackups);

        assertEquals(nodes, singletons(zeroBackupsRes));
        assertFalse("The partition owners must not be read on the configuration path", zeroBackups.ownersRead());
    }

    /**
     * The bound is the smallest copy count over the groups, and the round-robin deal is deterministic: the group
     * sizes differ by at most one and every node appears exactly once. For a replicated group the copy set is the
     * affinity node set, not the server nodes: a persistent cluster with the baseline smaller than the node set is
     * bounded by the baseline.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testBoundIsTheSmallestCopyCount() throws Exception {
        List<UUID> nodes = ids(7);

        Map<String, CacheGroupInfo> grps = new LinkedHashMap<>();
        grps.put(GRP, grp(GRP, 2));
        grps.put(GRP2, repl(GRP2));

        // The partitioned group bounds the answer: backups = 2, |affinityNodes| = 7, copies = 3.
        // The replicated group has 4 affinity nodes, copies = 4, and does not change the bound.
        TestSafeToStopSetsContext ctx = new TestSafeToStopSetsContext(nodes, grps, aff(GRP, 7, GRP2, 4),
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

        List<UUID> replNodes = ids(6);

        TestSafeToStopSetsContext replCtx = ctx(replNodes, repl(GRP), aff(GRP, 3), copies(GRP, 3),
            Collections.emptyList());

        List<List<UUID>> replRes = new BackupsCountStrategy().split(replCtx);

        // copies = |affinityNodes| = 3, maxSetSize = 2: three sets of two nodes.
        assertEquals(3, replRes.size());
        assertEquals(Arrays.asList(replNodes.get(0), replNodes.get(3)), replRes.get(0));
        assertEquals(Arrays.asList(replNodes.get(1), replNodes.get(4)), replRes.get(1));
        assertEquals(Arrays.asList(replNodes.get(2), replNodes.get(5)), replRes.get(2));

        assertExactPartition(replRes, replNodes);
        assertFalse(replCtx.ownersRead());
    }

    /**
     * The bound comes from the copy count, not from the affinity node count: the configuration asks for three
     * copies and the affinity node set has six nodes, but one copy of every partition is already stopping, so
     * only two copies are left and no two nodes may be stopped together. The answer stays configuration-only.
     * <p>
     * The ceiling of the greedy pass does not follow the copy count: a set of two nodes is still a candidate for
     * the ownership path, where the owner hypergraph decides whether the pair is safe. A narrowed copy count must
     * not turn the node set into all singletons there.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testCopyCountBoundsTheSetNotTheCeiling() throws Exception {
        List<UUID> nodes = ids(6);

        TestSafeToStopSetsContext ctx = ctx(nodes, grp(GRP, 2), aff(GRP, 6), copies(GRP, 2),
            Collections.emptyList());

        List<List<UUID>> res = new BackupsCountStrategy().split(ctx);

        assertEquals(nodes, singletons(res));
        assertFalse("The configuration path must answer without the owners", ctx.ownersRead());

        assertEquals(SafeToStopSetsVerification.Outcome.AFFINITY_PLACEMENT, SafeToStopSetsSupport.verify(res, ctx).outcome());

        // The partition distribution is not final: the strategy reads the owners and packs by the hypergraph.
        ctx.ownershipStable(false);

        List<List<UUID>> ownersRes = new BackupsCountStrategy().split(ctx);

        assertTrue("The state guard must read the partition owners", ctx.ownersRead());
        assertExactPartition(ownersRes, nodes);

        assertTrue("The ceiling must still allow sets of two nodes, got " + ownersRes,
            ownersRes.size() < nodes.size());

        for (List<UUID> grp : ownersRes)
            assertTrue("A set exceeds the ceiling: " + grp, grp.size() <= 2);

        assertEquals(SafeToStopSetsVerification.Outcome.OWNERSHIP,
            SafeToStopSetsSupport.verify(ownersRes, ctx).outcome());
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
     * The configuration-level conditions are materialized by the snapshot: a custom affinity or a copy filter makes
     * the copy count underivable, so the strategy reads the partition owners and builds the answer from them. The
     * answer is not a refusal: the owner hypergraph decides which nodes may be stopped together.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testAffinityPlacementBlockersReadOwners() throws Exception {
        List<UUID> nodes = ids(6);

        // Every partition has three owners, so no pair holds all copies of a partition.
        List<PartitionOwners> owners = ownersFor(nodes,
            new int[][] {{0, 1, 2}, {1, 2, 3}, {2, 3, 4}, {3, 4, 5}, {4, 5, 0}, {5, 0, 1}});

        TestSafeToStopSetsContext ctx = ctx(nodes, grp(GRP, 2), aff(GRP, 6), copies(GRP, 3), owners);

        ctx.blocker(GRP, "affinity is org.example.CustomAffinity, not RendezvousAffinityFunction");

        List<List<UUID>> res = new BackupsCountStrategy().split(ctx);

        assertTrue("A blocked configuration must read the partition owners", ctx.ownersRead());
        assertExactPartition(res, nodes);

        assertTrue("The owners allow sets of more than one node, got " + res, res.size() < nodes.size());

        for (List<UUID> set : res)
            assertTrue("A set exceeds the configuration ceiling: " + set, set.size() <= 2);

        assertEquals(SafeToStopSetsVerification.Outcome.OWNERSHIP, SafeToStopSetsSupport.verify(res, ctx).outcome());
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
     * strategy reads the partition owners and computes from them.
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
     * The answer built from the partition owners applies the local search: the greedy pass leaves two nodes
     * alone, and the local search moves each of them into another set.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testOwnershipPathAppliesLocalSearch() throws Exception {
        List<UUID> nodes = ids(4);

        // Two partitions with owners {A, B} and {B, D}. The greedy pass gives {A, C}, {B}, {D}; the local
        // search moves B into the set of C and D into the set of A.
        TestSafeToStopSetsContext ctx = ctx(nodes, grp(GRP, 2), aff(GRP, 4), copies(GRP, 3),
            ownersFor(nodes, new int[][] {{0, 1}, {1, 3}}));

        ctx.ownershipStable(false);

        List<List<UUID>> res = new BackupsCountStrategy().split(ctx);

        assertEquals(setsOf(nodes, new int[][] {{1, 2}, {0, 3}}), res);
        assertEquals(SafeToStopSetsVerification.Outcome.OWNERSHIP, SafeToStopSetsSupport.verify(res, ctx).outcome());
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
}

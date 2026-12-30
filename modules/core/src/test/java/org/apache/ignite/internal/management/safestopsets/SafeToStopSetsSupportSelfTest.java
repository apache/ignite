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
import java.util.BitSet;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import org.apache.ignite.cluster.ClusterNode;
import org.junit.Test;

import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.ExcludingStrategy;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.GRP;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.aff;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.assertOutcome;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.assertThrowsMsg;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.copies;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.copiesOf;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.ctx;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.grp;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.grpOf;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.ids;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.options;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.ownersFor;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.repl;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.setsOf;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.split2;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Tests the common engine ({@link SafeToStopSetsSupport}, {@link PartitionOwnersHypergraph},
 * {@link SafeToStopSetsVerification}) without a cluster: the exclusions declared by a strategy, the hypergraph's
 * deduplication, the greedy and improve passes, and the verification's levels, order
 * and failure semantics.
 */
public class SafeToStopSetsSupportSelfTest {
    // ---------------------------------------------------------------------
    // Hypergraph
    // ---------------------------------------------------------------------

    /**
     * Identical owner sets collapse into a single edge. An edge that strictly contains a smaller edge is kept:
     * it states a weaker constraint and does not change the sets that a node cannot join.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testHypergraphDedup() throws Exception {
        List<UUID> nodes = ids(4);

        // P1 = {A,B}, P2 = {A,B} (duplicate), P3 = {A,B,C} (contains {A,B}).
        List<PartitionOwners> owners = ownersFor(nodes, new int[][] {{0, 1}, {0, 1}, {0, 1, 2}});

        TestSafeToStopSetsContext ctx = ctx(nodes, owners);
        PartitionOwnersHypergraph hg = SafeToStopSetsSupport.hypergraph(ctx);

        assertEquals("Duplicate edges must be removed", 2, hg.edgeCount());

        int a = hg.indexOf(nodes.get(0));
        int b = hg.indexOf(nodes.get(1));
        int c = hg.indexOf(nodes.get(2));

        int[] setOf = {-1, -1, -1, -1};

        // A is in set 0, C is in set 1: B completes {A,B} in set 0 only, {A,B,C} is in no single set.
        setOf[a] = 0;
        setOf[c] = 1;

        BitSet conflicting = hg.conflictingSets(b, setOf);

        assertTrue(conflicting.get(0));
        assertEquals(1, conflicting.cardinality());

        // C alone completes no edge of B.
        setOf[a] = -1;

        assertTrue(hg.conflictingSets(b, setOf).isEmpty());
    }

    /**
     * The same owner sets must give the same edges and the same sets regardless of the order they were read in.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testHypergraphDeterminism() throws Exception {
        List<UUID> nodes = ids(4);

        List<PartitionOwners> forward = ownersFor(nodes, new int[][] {{0, 1}, {2, 3}, {1, 2}, {0, 3}});
        List<PartitionOwners> backward = new ArrayList<>(forward);

        Collections.reverse(backward);

        PartitionOwnersHypergraph h1 = SafeToStopSetsSupport.hypergraph(ctx(nodes, forward));
        PartitionOwnersHypergraph h2 = SafeToStopSetsSupport.hypergraph(ctx(nodes, backward));

        assertEquals("Edges must not depend on the owner read order",
            new HashSet<>(h1.edges()), new HashSet<>(h2.edges()));
        assertEquals(h1.edgeCount(), h2.edgeCount());

        assertEquals("Sets must not depend on the owner read order",
            SafeToStopSetsSupport.greedy(h1, h1.nodes(), 2), SafeToStopSetsSupport.greedy(h2, h1.nodes(), 2));
    }

    // ---------------------------------------------------------------------
    // Greedy
    // ---------------------------------------------------------------------

    /**
     * An edge is the set of nodes that own one partition, and a group is not safe to stop when it contains every
     * node of an edge. When every pair of nodes is an edge, no two nodes may be stopped together: the greedy pass
     * must return all singletons.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testGreedyAllPairsAllSingletons() throws Exception {
        List<UUID> nodes = ids(4);

        assertEquals(setsOf(nodes, new int[][] {{0}, {1}, {2}, {3}}),
            greedy(nodes, new int[][] {{0, 1}, {0, 2}, {0, 3}, {1, 2}, {1, 3}, {2, 3}}, 2));
    }

    /**
     * A bipartite owner graph (copies always spread across the two halves) admits two groups, one per half:
     * the greedy pass must find them.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testGreedyBipartiteTwoGroups() throws Exception {
        List<UUID> nodes = ids(4);

        // Cross pairs only: {A,C}, {A,D}, {B,C}, {B,D}.
        assertEquals(setsOf(nodes, new int[][] {{0, 1}, {2, 3}}),
            greedy(nodes, new int[][] {{0, 2}, {0, 3}, {1, 2}, {1, 3}}, 2));
    }

    /**
     * A partition whose only remaining copy is on one node makes that node unsafe to stop together with anyone:
     * the node must be a singleton and the remaining nodes must still be packed together. The single-owner case
     * must not depend on the node order either. The edge of the single owner is not an edge of any other node, so
     * without a guard of its own every following node would join the set of that owner.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testGreedyKeepsTheSingleOwnerNodeAlone() throws Exception {
        List<UUID> nodes = ids(4);

        // The only copy of the partition is on A.
        TestSafeToStopSetsContext ctx = ctx(nodes, ownersFor(nodes, new int[][] {{0}}));
        PartitionOwnersHypergraph hg = SafeToStopSetsSupport.hypergraph(ctx);

        assertTrue("A single-owner partition is an edge of size 1", hg.ownsAlone(hg.indexOf(nodes.get(0))));
        assertFalse(hg.ownsAlone(hg.indexOf(nodes.get(1))));

        List<List<UUID>> exp = setsOf(nodes, new int[][] {{0}, {1, 2, 3}});
        List<List<UUID>> res = SafeToStopSetsSupport.greedy(hg, ctx.nodes(), 3);

        assertEquals("The owner of the only copy stays alone, the rest is packed together", exp, res);
        assertOutcome(res, ctx, SafeToStopSetsVerification.Outcome.OWNERSHIP);
        assertEquals("improve must keep the node alone", exp, SafeToStopSetsSupport.improve(res, hg, 3));

        // {A} — the only copy is on A; {A,B} — two copies, so A also conflicts with B.
        TestSafeToStopSetsContext ctx2 = ctx(nodes, ownersFor(nodes, new int[][] {{0}, {0, 1}}));
        PartitionOwnersHypergraph hg2 = SafeToStopSetsSupport.hypergraph(ctx2);

        List<ClusterNode> reversedOrder = new ArrayList<>(ctx2.nodes());

        Collections.reverse(reversedOrder);

        for (List<ClusterNode> ord : Arrays.asList(ctx2.nodes(), reversedOrder)) {
            List<List<UUID>> res2 = SafeToStopSetsSupport.greedy(hg2, ord, 3);

            assertEquals("A must stay alone in any order", 1, grpOf(res2, nodes.get(0)).size());
            assertOutcome(res2, ctx2, SafeToStopSetsVerification.Outcome.OWNERSHIP);
        }
    }

    // ---------------------------------------------------------------------
    // Improve
    // ---------------------------------------------------------------------

    /**
     * The local search merges a singleton into a set it does not conflict with, keeps a singleton that conflicts
     * with every other node, and never creates an unsafe set.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testImproveMergesSingletons() throws Exception {
        List<UUID> nodes = ids(4);

        // One edge {A,B}: B cannot join {A,C} and joins D.
        assertEquals(setsOf(nodes, new int[][] {{0, 2}, {1, 3}}),
            improve(nodes, new int[][] {{0, 1}}, new int[][] {{0, 2}, {1}, {3}}));

        List<UUID> three = ids(3);

        // B conflicts with both A and C: A joins C, B stays alone.
        assertEquals(setsOf(three, new int[][] {{1}, {0, 2}}),
            improve(three, new int[][] {{0, 1}, {1, 2}}, new int[][] {{0}, {1}, {2}}));
    }

    /**
     * On random owner sets the greedy pass and the local search always give a split that the verification
     * accepts: the verification reads the partition owners themselves and does not use the hypergraph. The local
     * search never gives more sets than it got.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testGreedyAndImproveOnRandomOwners() throws Exception {
        Random rnd = new Random(1);

        for (int iter = 0; iter < 500; iter++) {
            List<UUID> nodes = ids(3 + rnd.nextInt(10));
            List<UUID> shuffled = new ArrayList<>(nodes);
            List<PartitionOwners> owners = new ArrayList<>();

            for (int p = rnd.nextInt(20); p >= 0; p--) {
                Collections.shuffle(shuffled, rnd);

                owners.add(new PartitionOwners(GRP, p, new ArrayList<>(shuffled.subList(0, 1 + rnd.nextInt(3)))));
            }

            TestSafeToStopSetsContext ctx = ctx(nodes, owners);
            PartitionOwnersHypergraph hg = SafeToStopSetsSupport.hypergraph(ctx);

            List<ClusterNode> order = new ArrayList<>(ctx.nodes());

            Collections.shuffle(order, rnd);

            int maxSetSize = 1 + rnd.nextInt(4);

            List<List<UUID>> res = SafeToStopSetsSupport.greedy(hg, order, maxSetSize);
            List<List<UUID>> improved = SafeToStopSetsSupport.improve(res, hg, maxSetSize);

            assertOutcome(res, ctx, SafeToStopSetsVerification.Outcome.OWNERSHIP);
            assertOutcome(improved, ctx, SafeToStopSetsVerification.Outcome.OWNERSHIP);

            assertTrue("iter=" + iter, improved.size() <= res.size());

            for (List<UUID> set : improved)
                assertTrue("iter=" + iter, set.size() <= maxSetSize);
        }
    }

    // ---------------------------------------------------------------------
    // Verification: guards
    // ---------------------------------------------------------------------

    /**
     * A non-ready snapshot fails closed: no answer, regardless of the group list.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testVerifyNotReady() throws Exception {
        List<UUID> nodes = ids(2);

        TestSafeToStopSetsContext ctx = ctx(nodes, Collections.emptyList());
        ctx.ownersAvailable(false);

        assertOutcome(Collections.singletonList(nodes), ctx, SafeToStopSetsVerification.Outcome.NOT_READY);
    }

    /**
     * A topology change between the snapshot and the verification makes the answer no longer valid: the result is
     * {@code UNSTABLE}, and the reason names both versions.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testVerifyUnstableTopology() throws Exception {
        List<UUID> nodes = ids(2);

        TestSafeToStopSetsContext ctx = ctx(nodes, Collections.emptyList());
        ctx.topologyStable(false);
        ctx.currentTopologyVersion("topVer=1, minorTopVer=1");

        SafeToStopSetsVerification ver = assertOutcome(
            Collections.singletonList(nodes), ctx, SafeToStopSetsVerification.Outcome.UNSTABLE);

        assertEquals(
            Collections.singletonList(
                "The topology changed between the snapshot (topVer=1, minorTopVer=0) and the verification "
                    + "(topVer=1, minorTopVer=1), run the command again when the topology is stable"),
            ver.violations());
    }

    // ---------------------------------------------------------------------
    // Verification: split integrity level
    // ---------------------------------------------------------------------

    /**
     * A split that does not cover every snapshot node, holds a node twice or has an empty set breaks the split
     * integrity and is rejected.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testVerifySplitIntegrity() throws Exception {
        List<UUID> nodes = ids(3);

        TestSafeToStopSetsContext ctx = ctx(nodes, Collections.emptyList());

        SafeToStopSetsVerification.Outcome rejected = SafeToStopSetsVerification.Outcome.SPLIT_REJECTED;

        assertOutcome(setsOf(nodes, new int[][] {{0, 1}}), ctx, rejected);
        assertOutcome(setsOf(nodes, new int[][] {{0, 1, 2}, {}}), ctx, rejected);

        assertEquals(
            Collections.singletonList(
                "Node [" + ctx.nodes().get(0).consistentId() + "] belongs to more than one set"),
            assertOutcome(setsOf(nodes, new int[][] {{0, 1}, {0, 2}}), ctx, rejected).violations());
    }

    // ---------------------------------------------------------------------
    // Verification: data safety level
    // ---------------------------------------------------------------------

    /**
     * A group that holds every owner of a partition is unsafe and is rejected. The reason names the set, the cache
     * group and the number of its partitions, and uses the singular forms when the set covers one group with one
     * partition. A split where no group holds every owner of a partition is accepted.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testVerifyGroupHoldingAllOwnersIsRejected() throws Exception {
        List<UUID> nodes = ids(4);

        // Partition 0 is owned by {A,B}: the group {A,B} would stop both copies at once.
        TestSafeToStopSetsContext ctx = ctx(nodes, ownersFor(nodes, new int[][] {{0, 1}}));

        assertFalse("The owners must be read for the ownership to be verified", ctx.partitionOwners().isEmpty());

        SafeToStopSetsVerification ver = assertOutcome(
            split2(nodes), ctx, SafeToStopSetsVerification.Outcome.SPLIT_REJECTED);

        assertEquals(
            Collections.singletonList(
                "Set #0 [" + ctx.nodes().get(0).consistentId() + ", " + ctx.nodes().get(1).consistentId()
                    + "] fully contains all owners of partitions of the following cache group: " + GRP
                    + " (1 partition)"),
            ver.violations());

        assertOutcome(setsOf(nodes, new int[][] {{0, 2}, {1, 3}}), ctx, SafeToStopSetsVerification.Outcome.OWNERSHIP);
    }

    /**
     * A singleton that fully contains the owners of a partition is not a data safety violation: singletons
     * are not stop candidates, and the node that is the only owner of a partition stays alone in an accepted
     * split. The task reports such a node as a node that cannot be stopped without data loss, see
     * {@link SafeToStopSetsSupport#soleOwnerNodeIds(SafeToStopSetsContext)}.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testVerifySingletonOwnerIsNotAViolation() throws Exception {
        List<UUID> nodes = ids(2);

        // Partition 0 is owned by {A} only: the singleton {A} holds its only copy.
        TestSafeToStopSetsContext ctx = ctx(nodes, ownersFor(nodes, new int[][] {{0}}));

        assertEquals("The owners must be read for the ownership to be verified", 1, ctx.partitionOwners().size());

        assertOutcome(setsOf(nodes, new int[][] {{0}, {1}}), ctx, SafeToStopSetsVerification.Outcome.OWNERSHIP);
    }

    /**
     * A set that covers the owners of partitions of many cache groups gets one reason: the cache groups are listed
     * with the number of their partitions, the largest first, the names of the same count are sorted by name, and
     * the list stops after five names with the count of the rest printed after them.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testDataSafetyReasonCutsTheListOfCacheGroups() throws Exception {
        List<UUID> nodes = ids(2);

        String[] names = {"Orders", "Payments", "Quotes", "Extra1", "Extra2", "Reports", "Trades"};
        int[] counts = {12, 8, 5, 1, 1, 1, 1};

        Map<String, CacheGroupInfo> grps = groups(names);
        List<PartitionOwners> owners = new ArrayList<>();

        for (int gi = 0; gi < names.length; gi++) {
            for (int p = 0; p < counts[gi]; p++)
                owners.add(new PartitionOwners(names[gi], p, nodes));
        }

        TestSafeToStopSetsContext ctx = new TestSafeToStopSetsContext(nodes, grps, new LinkedHashMap<>(),
            copiesOf(grps.values(), nodes.size()), owners);

        assertEquals("The owners must be read for the ownership to be verified", 29, ctx.partitionOwners().size());

        SafeToStopSetsVerification ver = assertOutcome(
            Collections.singletonList(nodes), ctx, SafeToStopSetsVerification.Outcome.SPLIT_REJECTED);

        assertEquals(
            Collections.singletonList(
                "Set #0 " + nodeNames(ctx) + " fully contains all owners of partitions of the following cache "
                    + "groups: Orders (12 partitions), Payments (8), Quotes (5), Extra1 (1), Extra2 (1) and 2 more"),
            ver.violations());
    }

    // ---------------------------------------------------------------------
    // Sole owner nodes
    // ---------------------------------------------------------------------

    /**
     * The list of the nodes that cannot be stopped is built from the owners that the verification has already
     * read: the method itself never reads the partition owners, so a configuration-only answer stays
     * configuration-only and carries no node.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testSoleOwnerNodeIdsDoesNotReadOwners() throws Exception {
        List<UUID> nodes = ids(3);

        TestSafeToStopSetsContext ctx = ctx(nodes, ownersFor(nodes, new int[][] {{0}, {1, 2}}));

        assertTrue("The list must be empty while the owners are not read",
            SafeToStopSetsSupport.soleOwnerNodeIds(ctx).isEmpty());
        assertFalse("The method must not read the owners", ctx.ownersRead());
    }

    /**
     * A node that is the only owner of a partition is listed once, whatever the number of such partitions is,
     * and the list follows the snapshot node order, not the order the owners were read in: a snapshot with the
     * same nodes in the reverse order lists them in the reverse order. The other nodes are not listed, and the
     * list is empty when every partition has at least two owners. The verification accepts the split with the
     * only owner alone.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testSoleOwnerNodeIdsListsSingleOwners() throws Exception {
        List<UUID> nodes = ids(4);

        // Partitions: {A,B}, {B,C}, {C}, {B}, {B} again. The only owners are B and C.
        List<PartitionOwners> owners = ownersFor(nodes, new int[][] {{0, 1}, {1, 2}, {2}, {1}, {1}});

        TestSafeToStopSetsContext ctx = ctx(nodes, owners);

        ctx.partitionOwners();

        assertEquals(Arrays.asList(nodes.get(1), nodes.get(2)), SafeToStopSetsSupport.soleOwnerNodeIds(ctx));

        assertOutcome(setsOf(nodes, new int[][] {{0, 3}, {1}, {2}}), ctx, SafeToStopSetsVerification.Outcome.OWNERSHIP);

        List<UUID> reversed = new ArrayList<>(nodes);

        Collections.reverse(reversed);

        TestSafeToStopSetsContext reversedCtx = ctx(reversed, owners);

        reversedCtx.partitionOwners();

        assertEquals(Arrays.asList(nodes.get(2), nodes.get(1)), SafeToStopSetsSupport.soleOwnerNodeIds(reversedCtx));

        TestSafeToStopSetsContext copiesCtx = ctx(nodes, ownersFor(nodes, new int[][] {{0, 1}, {1, 2}, {0, 2}}));

        copiesCtx.partitionOwners();

        assertTrue("No node is the only owner", SafeToStopSetsSupport.soleOwnerNodeIds(copiesCtx).isEmpty());
    }

    // ---------------------------------------------------------------------
    // Verification: the outcome is the only source of truth
    // ---------------------------------------------------------------------

    /**
     * A rejection without a violation and a violation on a successful outcome are both refused: the result must not
     * be able to carry {@code violations()} that contradict {@code failed()}.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testVerificationRejectsInconsistentOutcomeAndViolations() throws Exception {
        assertThrowsMsg(IllegalArgumentException.class, () -> {
            new SafeToStopSetsVerification(
                SafeToStopSetsVerification.Outcome.SPLIT_REJECTED, Collections.emptyList());
        }, "violations must be empty if and only if the outcome is not a failure");

        assertThrowsMsg(IllegalArgumentException.class, () -> {
            new SafeToStopSetsVerification(
                SafeToStopSetsVerification.Outcome.OWNERSHIP,
                Collections.singletonList("A violation of a successful answer"));
        }, "violations must be empty if and only if the outcome is not a failure");
    }

    // ---------------------------------------------------------------------
    // Verification: affinity placement
    // ---------------------------------------------------------------------

    /**
     * When the owners were not read, the configuration allows a configuration-only answer, and every group fits
     * into the configuration's size bound, the answer is marked {@code AFFINITY_PLACEMENT}.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testVerifyAffinityPlacementWithinTheCopyBound() throws Exception {
        List<UUID> nodes = ids(4);

        // backups = 3: copies = 4, maxSafeSetSize = 3; sets of 2 are within the bound.
        TestSafeToStopSetsContext ctx = ctx(nodes, Collections.emptyList(), 3);

        assertOutcome(split2(nodes), ctx, SafeToStopSetsVerification.Outcome.AFFINITY_PLACEMENT);

        // For a REPLICATED group the copy set is the affinity node set; backups is Integer.MAX_VALUE there and
        // the bound must be computed without overflow. A group within the bound is a valid configuration-only answer.
        List<UUID> replNodes = ids(6);

        TestSafeToStopSetsContext replCtx = new TestSafeToStopSetsContext(replNodes,
            Collections.singletonMap(GRP, repl(GRP)), aff(GRP, 4), copies(GRP, 4), Collections.emptyList());

        // copies = |affinityNodes| = 4, maxSafeSetSize = 3; sets of 2 are within the bound.
        assertOutcome(setsOf(replNodes, new int[][] {{0, 1}, {2, 3}, {4, 5}}), replCtx,
            SafeToStopSetsVerification.Outcome.AFFINITY_PLACEMENT);
    }

    /**
     * A set that exceeds the size bound of the configuration cannot be accepted as safe without reading
     * the partition owners: the verification must refuse with {@code SPLIT_REJECTED} instead of returning a
     * valid configuration-only answer.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testVerifyAffinityPlacementOversizedSetIsSplitRejected() throws Exception {
        List<UUID> nodes = ids(4);

        // backups = 1: copies = 2, maxSafeSetSize = 1; a set of 4 nodes exceeds the bound.
        TestSafeToStopSetsContext ctx = ctx(nodes, Collections.emptyList(), 1);

        SafeToStopSetsVerification ver = assertOutcome(
            Collections.singletonList(nodes), ctx, SafeToStopSetsVerification.Outcome.SPLIT_REJECTED);

        assertEquals(
            Collections.singletonList(
                "Set #0 " + nodeNames(ctx) + " of size 4 is not allowed without reading the owners: the limit of the "
                    + "affinity placement answer is 1 node per set"),
            ver.violations());
    }

    /**
     * The configuration-only bound is built from the copy count, not from the affinity node count: the
     * configuration asks for three copies and four nodes can hold them, but a copy is already gone, so a set of
     * two nodes may cover both remaining copies and must be rejected.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testVerifyRejectsOversizedSetWithMinCopies() throws Exception {
        List<UUID> nodes = ids(4);

        TestSafeToStopSetsContext ctx = new TestSafeToStopSetsContext(nodes,
            Collections.singletonMap(GRP, grp(GRP, 2)), aff(GRP, 4), copies(GRP, 2), Collections.emptyList());

        assertEquals("The copy count bounds the set", 1, SafeToStopSetsSupport.maxSafeSetSize(ctx));
        assertEquals("The affinity node count is the ceiling, not the copy count", 2,
            SafeToStopSetsSupport.maxSetSizeCeiling(ctx));

        assertOutcome(split2(nodes), ctx, SafeToStopSetsVerification.Outcome.SPLIT_REJECTED);
    }

    /**
     * The owners were not read and the partition distribution is not final. The configuration alone
     * cannot prove that a group is safe in this state, so the strategy has to read the owners. The verification
     * rejects the answer with {@code SPLIT_REJECTED} and names the state of the distribution as the reason.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testVerifyRequiresOwnersReadWhenDistributionNotFinal() throws Exception {
        List<UUID> nodes = ids(4);

        TestSafeToStopSetsContext ctx = ctx(nodes, Collections.emptyList());
        ctx.ownershipStable(false);

        SafeToStopSetsVerification ver = assertOutcome(
            split2(nodes), ctx, SafeToStopSetsVerification.Outcome.SPLIT_REJECTED);

        assertEquals(Collections.singletonList("The partition distribution is not final: rebalance is off or not "
            + "finished, a partition is moving or lost, or the loss policy is IGNORE"), ver.violations());
    }

    // ---------------------------------------------------------------------
    // Verification: SPLIT_REJECTED via a faulty test strategy
    // ---------------------------------------------------------------------

    /**
     * A strategy that produces a group list without reading the owners must be rejected when the
     * configuration has a configuration-only blocker.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testSplitRejectedWithBlocker() throws Exception {
        List<UUID> nodes = ids(4);

        TestSafeToStopSetsContext ctx = ctx(nodes, Collections.emptyList());
        ctx.blocker(GRP, "copy filter without excludeNeighbors");

        TestOwnersStrategy strategy = new TestOwnersStrategy();
        List<List<UUID>> res = strategy.split(ctx);

        SafeToStopSetsVerification ver = assertOutcome(
            res, ctx, SafeToStopSetsVerification.Outcome.SPLIT_REJECTED);

        assertEquals(Collections.singletonList("Cache group [" + GRP + "]: copy filter without excludeNeighbors"),
            ver.violations());
    }

    // ---------------------------------------------------------------------
    // Strategy options
    // ---------------------------------------------------------------------

    /**
     * No {@code --strategy-options} is not an error: the run has an empty option map, which is what the
     * strategies see by default.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testParseStrategyOptionsAbsent() throws Exception {
        assertTrue(SafeToStopSetsSupport.parseStrategyOptions(null).isEmpty());
        assertTrue(SafeToStopSetsSupport.parseStrategyOptions(new String[0]).isEmpty());
    }

    /**
     * A token is a name (the option is present with an empty value) or a {@code name=value} pair; the first
     * {@code '='} divides them, so a value may carry {@code '='}, and both parts are trimmed.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testParseStrategyOptionsForms() throws Exception {
        assertEquals(options("a", ""), SafeToStopSetsSupport.parseStrategyOptions(new String[] {"a"}));
        assertEquals("'name=' is the same as presence", options("a", ""),
            SafeToStopSetsSupport.parseStrategyOptions(new String[] {"a="}));
        assertEquals("Only the first '=' divides", options("a", "x=y"),
            SafeToStopSetsSupport.parseStrategyOptions(new String[] {"a=x=y"}));
        assertEquals("The name and the value are trimmed", options("a", "1"),
            SafeToStopSetsSupport.parseStrategyOptions(new String[] {" a = 1 "}));
        assertEquals("The case of the name is kept", options("A", "1"),
            SafeToStopSetsSupport.parseStrategyOptions(new String[] {"A=1"}));

        assertEquals(options("a", "1", "b", "2"),
            SafeToStopSetsSupport.parseStrategyOptions(new String[] {"b=2", "a=1"}));
    }

    /**
     * The result is ordered by name and immutable: the strategy cannot change the options of the run through
     * the map it receives.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testParseStrategyOptionsOrderedAndImmutable() throws Exception {
        Map<String, String> res = SafeToStopSetsSupport.parseStrategyOptions(new String[] {"c", "a=1", "b=2"});

        assertEquals("The options are ordered by name", Arrays.asList("a", "b", "c"), new ArrayList<>(res.keySet()));

        assertThrows(UnsupportedOperationException.class, () -> res.put("d", ""));
    }

    /**
     * Two commas in a row give an empty token, and the command refuses it. The message shows the whole value of
     * the option, {@code '--strategy-options a,,b'}, so the user can find the extra comma. A name outside
     * {@code [A-Za-z0-9._-]} cannot be declared by a strategy, so it is rejected with the name alone: the value
     * is not what has to be fixed. A duplicate name among the options is not allowed either.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testParseStrategyOptionsRejectsBadTokens() throws Exception {
        IllegalArgumentException emptyToken = assertThrowsMsg(IllegalArgumentException.class,
            () -> SafeToStopSetsSupport.parseStrategyOptions(new String[] {"a", "", "b"}), "Empty strategy option");

        assertTrue(emptyToken.getMessage(), emptyToken.getMessage().contains("'--strategy-options a,,b'"));

        IllegalArgumentException malformedName = assertThrowsMsg(IllegalArgumentException.class,
            () -> SafeToStopSetsSupport.parseStrategyOptions(new String[] {"bad name=1"}),
            "Invalid strategy option name [name='bad name']");

        assertTrue(malformedName.getMessage(),
            malformedName.getMessage().contains("only letters, digits, '.', '_' and '-' are allowed"));

        assertThrowsMsg(IllegalArgumentException.class,
            () -> SafeToStopSetsSupport.parseStrategyOptions(new String[] {"a=1", "a=2"}),
            "Duplicate strategy option [name='a']");
    }

    /**
     * An undeclared option is a user error reported before the cluster state is read: the message lists the
     * given and the supported names, both ordered by name.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testCheckOptionsRejectsUnsupported() throws Exception {
        IllegalArgumentException err = assertThrowsMsg(IllegalArgumentException.class,
            () -> SafeToStopSetsSupport.checkOptions(new TestOptionsStrategy(), options("foo", "", "bar", "1")),
            "Option(s) [foo] are not supported by strategy \"" + TestOptionsStrategy.NAME + "\"");

        assertTrue(err.getMessage(), err.getMessage().contains("supported: [bar, baz]"));
    }

    // ---------------------------------------------------------------------
    // Strategy exclusions
    // ---------------------------------------------------------------------

    /**
     * The strategy excludes the groups {@code a} and {@code c} and leaves {@code b}. The result holds only the
     * excluded groups and is ordered by group name, even though the strategy declared them in another order.
     * The strategy receives the options of the run and the groups unchanged, and it cannot change them.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testApplyExclusionsProjectsOntoGroups() throws Exception {
        Map<String, CacheGroupInfo> grps = groups("a", "b", "c");

        Map<String, String> declared = options("c", "no cell", "a", "no cell");

        ExcludingStrategy strategy = new ExcludingStrategy(declared);

        Map<String, String> res = SafeToStopSetsSupport.applyExclusions(strategy, options("skip", ""), grps);

        assertEquals("The result is ordered by group name", Arrays.asList("a", "c"), new ArrayList<>(res.keySet()));
        assertEquals("no cell", res.get("a"));

        assertEquals("The strategy must see the options of the run", options("skip", ""), strategy.seenOptions);
        assertEquals("The strategy must see the groups as they are", grps, strategy.seenGroups);
        assertEquals("The declaration of the strategy must not be modified", declared, strategy.declared);
        assertEquals("The input groups must not be modified", Arrays.asList("a", "b", "c"), new ArrayList<>(grps.keySet()));
    }

    /**
     * The answer of the strategy is checked against the snapshot. A group outside the snapshot and an exclusion
     * without a reason are both faults of the strategy, so the command reports an internal error and not a user
     * error, and the message names the group to make the fault easy to find.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testApplyExclusionsRejectsBrokenDeclaration() throws Exception {
        IllegalStateException unknown = assertThrowsMsg(IllegalStateException.class, () -> {
            SafeToStopSetsSupport.applyExclusions(
                new ExcludingStrategy(options("zzz", "no cell")), Collections.emptyMap(), groups("a"));
        }, "excluded an unknown cache group");

        assertTrue(unknown.getMessage(), unknown.getMessage().contains("zzz"));

        assertThrowsMsg(IllegalStateException.class, () -> {
            SafeToStopSetsSupport.applyExclusions(
                new ExcludingStrategy(options("a", "  ")), Collections.emptyMap(), groups("a"));
        }, "without a reason");
    }

    // ---------------------------------------------------------------------
    // Rendering of the blocking reasons
    // ---------------------------------------------------------------------

    /**
     * A cluster with a few blocking cache groups gets one line per group: the operator sees which group has which
     * problem, and the refusal of the default strategy and a rejected split name the group the same way.
     */
    @Test
    public void testAffinityPlacementReasonsOneLinePerGroup() {
        Map<String, String> blockers = new LinkedHashMap<>();

        blockers.put("Accounts", "affinity is org.example.CustomAffinity, not RendezvousAffinityFunction");
        blockers.put("Orders", "copy filters are set without excludeNeighbors");

        assertEquals(
            Arrays.asList(
                "Cache group [Accounts]: affinity is org.example.CustomAffinity, not RendezvousAffinityFunction",
                "Cache group [Orders]: copy filters are set without excludeNeighbors"),
            SafeToStopSetsSupport.affinityPlacementReasons(blockers));
    }

    /**
     * A cluster with many blocking cache groups gets one line per distinct reason: the number of lines depends on
     * the number of reasons, not on the number of groups, and the names of one reason are cut with the count of
     * the rest printed after them. The cut never leaves a reason without names: the limit itself still shows every
     * name of the reason.
     */
    @Test
    public void testAffinityPlacementReasonsCutLongNameLists() {
        Map<String, String> blockers = new LinkedHashMap<>();

        String aff = "affinity is org.example.CustomAffinity, not RendezvousAffinityFunction";

        for (int i = 1; i <= 7; i++)
            blockers.put("Aff" + i, aff);

        blockers.put("Orders", "copy filters are set without excludeNeighbors");

        assertEquals(
            Arrays.asList(
                aff + " (7 cache groups): Aff1, Aff2, Aff3, Aff4, Aff5 and 2 more",
                "copy filters are set without excludeNeighbors (1 cache group): Orders"),
            SafeToStopSetsSupport.affinityPlacementReasons(blockers));

        Map<String, String> limitBlockers = new LinkedHashMap<>();

        for (int i = 1; i <= 5; i++)
            limitBlockers.put("Aff" + i, aff);

        limitBlockers.put("Orders", "copy filters are set without excludeNeighbors");

        assertEquals(
            Arrays.asList(
                aff + " (5 cache groups): Aff1, Aff2, Aff3, Aff4, Aff5",
                "copy filters are set without excludeNeighbors (1 cache group): Orders"),
            SafeToStopSetsSupport.affinityPlacementReasons(limitBlockers));
    }

    // ---------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------

    /**
     * @param ctx Snapshot of the cluster state.
     * @return Consistent IDs of the snapshot nodes in snapshot order, in square brackets.
     */
    private static String nodeNames(SafeToStopSetsContext ctx) {
        List<String> ids = new ArrayList<>();

        for (ClusterNode node : ctx.nodes())
            ids.add(String.valueOf(node.consistentId()));

        return "[" + String.join(", ", ids) + "]";
    }

    /**
     * @param names Group names, in the order of the map.
     * @return Configurations of {@code PARTITIONED} groups with one backup.
     */
    private static Map<String, CacheGroupInfo> groups(String... names) {
        Map<String, CacheGroupInfo> res = new LinkedHashMap<>();

        for (String name : names)
            res.put(name, grp(name, 1));

        return res;
    }

    /**
     * @param nodes Node IDs, in snapshot order.
     * @param owners Owner sets as indices into {@code nodes}; one partition per entry.
     * @param maxSetSize Maximum size of a set.
     * @return Sets of the greedy pass over the snapshot order, accepted by the verification.
     */
    private static List<List<UUID>> greedy(List<UUID> nodes, int[][] owners, int maxSetSize) {
        TestSafeToStopSetsContext ctx = ctx(nodes, ownersFor(nodes, owners));

        List<List<UUID>> res =
            SafeToStopSetsSupport.greedy(SafeToStopSetsSupport.hypergraph(ctx), ctx.nodes(), maxSetSize);

        assertOutcome(res, ctx, SafeToStopSetsVerification.Outcome.OWNERSHIP);

        return res;
    }

    /**
     * @param nodes Node IDs, in snapshot order.
     * @param owners Owner sets as indices into {@code nodes}; one partition per entry.
     * @param split Split to improve, as indices into {@code nodes}.
     * @return Sets of the local search with at most three nodes in a set, accepted by the verification.
     */
    private static List<List<UUID>> improve(List<UUID> nodes, int[][] owners, int[][] split) {
        TestSafeToStopSetsContext ctx = ctx(nodes, ownersFor(nodes, owners));

        List<List<UUID>> res =
            SafeToStopSetsSupport.improve(setsOf(nodes, split), SafeToStopSetsSupport.hypergraph(ctx), 3);

        assertOutcome(res, ctx, SafeToStopSetsVerification.Outcome.OWNERSHIP);

        return res;
    }
}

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
import java.util.List;
import java.util.UUID;
import org.apache.ignite.cluster.ClusterNode;
import org.junit.Test;

import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.GRP;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.aff;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.assertExactPartition;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.copies;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.ctx;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.grp;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.ids;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.ownersFor;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.setsOf;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Tests the consumption contract of {@link AbstractSafeToStopSetsStrategy}: a strategy that only needs its own
 * visiting order overrides {@link AbstractSafeToStopSetsStrategy#orderNodes} alone, and the set size bound is the
 * one {@link SafeToStopSetsSupport#maxSetSizeCeiling(SafeToStopSetsContext)} derives from the configuration.
 * <p>
 * The bound formula over the real configurations is covered through {@link BackupsCountStrategy} by
 * {@link SafeToStopSetsBackupsCountStrategySelfTest}; this class only pins the contract of the hook itself.
 */
public class SafeToStopSetsAbstractStrategySelfTest {
    /**
     * A subclass that overrides the visiting order alone: the shape the abstract base is meant to be consumed
     * with (a private plugin overrides {@code orderNodes} and, optionally, the domain hypergraph).
     */
    private static class OrderOnlyStrategy extends AbstractSafeToStopSetsStrategy {
        /** {@inheritDoc} */
        @Override public String name() {
            return "test-order-only";
        }

        /** {@inheritDoc} */
        @Override protected List<ClusterNode> orderNodes(SafeToStopSetsContext ctx) {
            return ctx.nodes();
        }
    }

    /**
     * A subclass that turns the local search off: the base class must then return the greedy pass unchanged.
     */
    private static class NoImproveStrategy extends AbstractSafeToStopSetsStrategy {
        /** {@inheritDoc} */
        @Override public String name() {
            return "test-order-only-no-improve";
        }

        /** {@inheritDoc} */
        @Override protected List<ClusterNode> orderNodes(SafeToStopSetsContext ctx) {
            return ctx.nodes();
        }

        /** {@inheritDoc} */
        @Override protected boolean improveEnabled() {
            return false;
        }
    }

    /**
     * A subclass that violates the contract of the hook: the base class must reject the answer instead of
     * clamping the bound, otherwise the defect is hidden behind a plausible result.
     */
    private static class ZeroBoundStrategy extends AbstractSafeToStopSetsStrategy {
        /** {@inheritDoc} */
        @Override public String name() {
            return "test-zero-bound";
        }

        /** {@inheritDoc} */
        @Override protected List<ClusterNode> orderNodes(SafeToStopSetsContext ctx) {
            return ctx.nodes();
        }

        /** {@inheritDoc} */
        @Override protected int maxSetSize(SafeToStopSetsContext ctx) {
            return 0;
        }
    }

    /**
     * A subclass that overrides the order only compiles and answers with the configuration bound: no group holds
     * all copies of a partition.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testOrderOnlySubclassUsesConfigurationBound() throws Exception {
        List<UUID> nodes = ids(7);

        TestSafeToStopSetsContext ctx = ctx(nodes, grp(GRP, 2), aff(GRP, 7), copies(GRP, 3),
            Collections.emptyList());

        List<List<UUID>> res = new OrderOnlyStrategy().split(ctx);

        // copies = min(2 + 1, 7) = 3, bound = 3 - 1 = 2: the nodes are packed two per group.
        assertEquals(4, res.size());
        assertEquals(Arrays.asList(nodes.get(0), nodes.get(1)), res.get(0));
        assertEquals(Arrays.asList(nodes.get(2), nodes.get(3)), res.get(1));
        assertEquals(Arrays.asList(nodes.get(4), nodes.get(5)), res.get(2));
        assertEquals(Collections.singletonList(nodes.get(6)), res.get(3));

        assertExactPartition(res, nodes);
        assertTrue("The abstract base reads the partition owners", ctx.ownersRead());
    }

    /**
     * The base class applies the local search when the strategy keeps it enabled: the greedy pass leaves two
     * nodes alone, and the local search moves each of them into another set.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testSplitAppliesLocalSearch() throws Exception {
        List<UUID> nodes = ids(4);

        // Two partitions with owners {A, B} and {B, D}. The greedy pass gives {A, C}, {B}, {D}; the local
        // search moves B into the set of C and D into the set of A.
        TestSafeToStopSetsContext ctx = ctx(nodes, ownersFor(nodes, new int[][] {{0, 1}, {1, 3}}), 2);

        assertEquals(setsOf(nodes, new int[][] {{1, 2}, {0, 3}}), new OrderOnlyStrategy().split(ctx));
    }

    /**
     * A strategy that turns the local search off gets the greedy pass unchanged: the snapshot of
     * {@link #testSplitAppliesLocalSearch()} gives the two singletons that the local search merges.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testSplitSkipsLocalSearchWhenDisabled() throws Exception {
        List<UUID> nodes = ids(4);

        TestSafeToStopSetsContext ctx = ctx(nodes, ownersFor(nodes, new int[][] {{0, 1}, {1, 3}}), 2);

        assertEquals(setsOf(nodes, new int[][] {{0, 2}, {1}, {3}}), new NoImproveStrategy().split(ctx));
    }

    /**
     * A bound below {@code 1} violates the contract of the hook: the base class fails with a usage error naming
     * the offending strategy instead of silently clamping the value to {@code 1}.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testNonPositiveBoundIsRejected() throws Exception {
        List<UUID> nodes = ids(3);

        TestSafeToStopSetsContext ctx = ctx(nodes, grp(GRP, 2), aff(GRP, 3), copies(GRP, 3),
            Collections.emptyList());

        try {
            new ZeroBoundStrategy().split(ctx);

            fail("A bound below 1 violates the contract of the hook");
        }
        catch (IllegalArgumentException expected) {
            String msg = expected.getMessage();

            assertTrue(msg, msg.contains(ZeroBoundStrategy.class.getName()));
            assertTrue(msg, msg.contains("maxSetSize"));
            assertTrue(msg, msg.contains("0"));
        }
    }
}

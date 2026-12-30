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
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.UnaryOperator;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.PartitionLossPolicy;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.lang.IgnitePredicate;
import org.junit.function.ThrowingRunnable;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Inputs of a {@link TestSafeToStopSetsContext}, the expected shape of a strategy answer and the expected outcome
 * of a verification, shared by the tests of the package: node IDs, cache group configurations, affinity node set
 * sizes, the flattening of an all-singletons result and the snapshot of a one-group cluster. A single definition
 * keeps the twins from drifting apart.
 */
final class SafeToStopSetsTestUtils {
    /** Name of the group of a snapshot built by {@link #ctx(List, List, int)}. */
    static final String GRP = "grp";

    /** Attribute of a node that starts the cache group whose node filter matches only such nodes. */
    static final String CACHE_NODE_ATTR = "safe-to-stop-sets-cache-node";

    /**
     * @param n Number of nodes.
     * @return Node IDs, in snapshot order.
     */
    static List<UUID> ids(int n) {
        List<UUID> res = new ArrayList<>(n);

        for (int i = 0; i < n; i++)
            res.add(UUID.randomUUID());

        return res;
    }

    /**
     * @param name Group name.
     * @param backups Number of backups.
     * @return Partitioned group configuration.
     */
    static CacheGroupInfo grp(String name, int backups) {
        return new CacheGroupInfo(name, CacheMode.PARTITIONED, backups, PartitionLossPolicy.READ_WRITE_SAFE, null);
    }

    /**
     * @param name Group name.
     * @return Replicated group configuration, with the {@code Integer.MAX_VALUE} backups of the real
     *      configuration.
     */
    static CacheGroupInfo repl(String name) {
        return new CacheGroupInfo(name, CacheMode.REPLICATED, Integer.MAX_VALUE, PartitionLossPolicy.READ_WRITE_SAFE, null);
    }

    /**
     * @param name Group name.
     * @param affinityNodes Size of the affinity node set.
     * @return Affinity node set size of the one group.
     */
    static Map<String, Integer> aff(String name, int affinityNodes) {
        Map<String, Integer> res = new LinkedHashMap<>();
        res.put(name, affinityNodes);

        return res;
    }

    /**
     * @param first First group name.
     * @param firstAffinityNodes Size of the affinity node set of the first group.
     * @param second Second group name.
     * @param secondAffinityNodes Size of the affinity node set of the second group.
     * @return Affinity node set sizes of the two groups.
     */
    static Map<String, Integer> aff(String first, int firstAffinityNodes, String second, int secondAffinityNodes) {
        Map<String, Integer> res = aff(first, firstAffinityNodes);
        res.put(second, secondAffinityNodes);

        return res;
    }

    /**
     * @param name Group name.
     * @param copies Smallest number of copies of a partition of the group.
     * @return Copy count of the one group.
     */
    static Map<String, Integer> copies(String name, int copies) {
        Map<String, Integer> res = new LinkedHashMap<>();
        res.put(name, copies);

        return res;
    }

    /**
     * @param first First group name.
     * @param firstCopies Smallest number of copies of a partition of the first group.
     * @param second Second group name.
     * @param secondCopies Smallest number of copies of a partition of the second group.
     * @return Copy counts of the two groups.
     */
    static Map<String, Integer> copies(String first, int firstCopies, String second, int secondCopies) {
        Map<String, Integer> res = copies(first, firstCopies);
        res.put(second, secondCopies);

        return res;
    }

    /**
     * The copy counts of a cluster where every partition keeps all its copies, i.e. no node left the baseline and
     * no node is stopping: the copy count is the number of copies the configuration asks for, limited by the nodes
     * that can hold them. Tests that target the gap between the copy count and the affinity node count pass their
     * own value instead.
     *
     * @param groups Group configurations.
     * @param nodes Number of nodes of the snapshot.
     * @return Group name to the smallest number of copies mapping.
     */
    static Map<String, Integer> copiesOf(Collection<CacheGroupInfo> groups, int nodes) {
        Map<String, Integer> res = new LinkedHashMap<>();

        for (CacheGroupInfo grp : groups) {
            res.put(grp.name(), grp.mode() == CacheMode.REPLICATED
                ? nodes
                : Math.min(grp.backups() + 1, nodes));
        }

        return res;
    }

    /**
     * @param res Groups of node IDs.
     * @return Node IDs of the singleton groups, in group order; a group of another size is a failure.
     */
    static List<UUID> singletons(List<List<UUID>> res) {
        List<UUID> flat = new ArrayList<>();

        for (List<UUID> grp : res) {
            assertEquals(1, grp.size());
            flat.add(grp.get(0));
        }

        return flat;
    }

    /**
     * @param nodes Node IDs, in snapshot order.
     * @param sets Sets as indices into {@code nodes}; one entry per set.
     * @return The sets as node ID lists.
     */
    static List<List<UUID>> setsOf(List<UUID> nodes, int[][] sets) {
        List<List<UUID>> res = new ArrayList<>(sets.length);

        for (int[] set : sets) {
            List<UUID> ids = new ArrayList<>(set.length);

            for (int idx : set)
                ids.add(nodes.get(idx));

            res.add(ids);
        }

        return res;
    }

    /**
     * @param nodes Node IDs, in snapshot order.
     * @param sets Owner sets as indices into {@code nodes}; one partition per entry.
     * @return Partition owners, all for the group {@value #GRP}.
     */
    static List<PartitionOwners> ownersFor(List<UUID> nodes, int[][] sets) {
        List<PartitionOwners> res = new ArrayList<>(sets.length);

        for (List<UUID> owners : setsOf(nodes, sets))
            res.add(new PartitionOwners(GRP, res.size(), owners));

        return res;
    }

    /**
     * @param nodes Node IDs, in snapshot order.
     * @param owners Partition owners.
     * @return Fake snapshot with the one {@code PARTITIONED} group of one backup.
     */
    static TestSafeToStopSetsContext ctx(List<UUID> nodes, List<PartitionOwners> owners) {
        return ctx(nodes, owners, 1);
    }

    /**
     * @param nodes Node IDs, in snapshot order.
     * @param owners Partition owners.
     * @param backups Number of backups of the group.
     * @return Fake snapshot with the one {@code PARTITIONED} group, whose copy count equals the number of copies
     *      its configuration asks for, and whose affinity node set is the whole cluster.
     */
    static TestSafeToStopSetsContext ctx(List<UUID> nodes, List<PartitionOwners> owners, int backups) {
        Map<String, CacheGroupInfo> grps = new LinkedHashMap<>();
        grps.put(GRP, grp(GRP, backups));

        return new TestSafeToStopSetsContext(nodes, grps, new LinkedHashMap<>(),
            copiesOf(grps.values(), nodes.size()), owners);
    }

    /**
     * @param nodes Node IDs, in snapshot order.
     * @param grp Single group configuration.
     * @param affinityNodes Affinity node set sizes.
     * @param minCopies Copy counts of the groups.
     * @param owners Partition owners.
     * @return Fake snapshot with the one group.
     */
    static TestSafeToStopSetsContext ctx(
        List<UUID> nodes,
        CacheGroupInfo grp,
        Map<String, Integer> affinityNodes,
        Map<String, Integer> minCopies,
        List<PartitionOwners> owners) {
        Map<String, CacheGroupInfo> grps = new LinkedHashMap<>();
        grps.put(grp.name(), grp);

        return new TestSafeToStopSetsContext(nodes, grps, affinityNodes, minCopies, owners);
    }

    /**
     * @param res Sets of node IDs.
     * @param id Node ID.
     * @return The set that contains the node.
     */
    static List<UUID> grpOf(List<List<UUID>> res, UUID id) {
        for (List<UUID> grp : res) {
            if (grp.contains(id))
                return grp;
        }

        throw new AssertionError("Node [" + id + "] is not in any set: " + res);
    }

    /**
     * Checks that the sets partition the node list exactly: no empty set, no missing node, no node twice.
     *
     * @param res Sets of node IDs.
     * @param all Expected node IDs.
     */
    static void assertExactPartition(List<List<UUID>> res, List<UUID> all) {
        List<UUID> flat = new ArrayList<>();

        for (List<UUID> grp : res) {
            assertFalse("Empty sets are not allowed", grp.isEmpty());
            flat.addAll(grp);
        }

        assertEquals(all.size(), flat.size());

        for (UUID id : all)
            assertEquals(1, flat.stream().filter(id::equals).count());
    }

    /**
     * Verifies the given split against the given snapshot and checks the outcome. The validity is derived from the
     * outcome, so it is not asserted here: an outcome that does not describe what was checked is a contradiction the
     * verification cannot produce.
     *
     * @param grps Candidate split of the snapshot nodes.
     * @param ctx Snapshot of the cluster state.
     * @param expected Expected outcome.
     * @return Verification result, so the test can also assert the details of the answer.
     */
    static SafeToStopSetsVerification assertOutcome(
        List<List<UUID>> grps,
        SafeToStopSetsContext ctx,
        SafeToStopSetsVerification.Outcome expected
    ) {
        SafeToStopSetsVerification res = SafeToStopSetsSupport.verify(grps, ctx);

        assertEquals("Unexpected outcome, violations: " + res.violations(), expected, res.outcome());

        return res;
    }

    /**
     * Asserts that the call fails with the given exception class and that the message contains the given fragment.
     *
     * @param cls Expected exception class.
     * @param run Call that must fail.
     * @param msg Fragment the message of the exception must contain.
     * @param <T> Exception type.
     * @return The thrown exception, so the test can also assert the rest of the message.
     */
    static <T extends Throwable> T assertThrowsMsg(Class<T> cls, ThrowingRunnable run, String msg) {
        T err = assertThrows(cls, run);
        String actual = err.getMessage();

        assertTrue("Unexpected message: " + actual, actual != null && actual.contains(msg));

        return err;
    }

    /**
     * @param kv Option key and value, alternating.
     * @return Options map that keeps the given order, the order of {@code --strategy-options}.
     */
    static Map<String, String> options(String... kv) {
        assertEquals("Options must be given as key-value pairs", 0, kv.length % 2);

        Map<String, String> res = new LinkedHashMap<>();

        for (int i = 0; i < kv.length; i += 2)
            res.put(kv[i], kv[i + 1]);

        return res;
    }

    /**
     * @param nodes Node IDs, at least four, in snapshot order.
     * @return The split into the pairs of {@code A,B} and {@code C,D}: the smallest two-group split of four nodes.
     */
    static List<List<UUID>> split2(List<UUID> nodes) {
        return setsOf(nodes, new int[][] {{0, 1}, {2, 3}});
    }

    /**
     * @return Node configuration that marks the node as a node of the filtered cache group.
     */
    static UnaryOperator<IgniteConfiguration> cacheNode() {
        return cfg -> cfg.setUserAttributes(Collections.singletonMap(CACHE_NODE_ATTR, Boolean.TRUE));
    }

    /**
     * @return Node filter that matches only the nodes configured by {@link #cacheNode()}, so the other nodes never
     *      start the filtered cache group although they know its configuration.
     */
    static IgnitePredicate<ClusterNode> cacheNodeFilter() {
        return new IgnitePredicate<ClusterNode>() {
            /** {@inheritDoc} */
            @Override public boolean apply(ClusterNode node) {
                return node.attribute(CACHE_NODE_ATTR) != null;
            }
        };
    }

    /** A subclass of the default affinity to check the exact class comparison of the configuration-only proof. */
    static class CustomAffinityFunction extends RendezvousAffinityFunction {
        /**
         * @param exclNeighbors Exclude neighbors.
         * @param parts Partitions.
         */
        CustomAffinityFunction(boolean exclNeighbors, int parts) {
            super(exclNeighbors, parts);
        }
    }

    /**
     * Strategy that declares the given exclusions and records the arguments of the filter; it must never be split.
     * The fields are read by the tests that check what the filter passes to the strategy.
     */
    static class ExcludingStrategy implements SafeToStopSetsStrategy {
        /** Exclusion to declare, {@code null} to simulate a broken implementation. */
        final Map<String, String> declared;

        /** Options seen by the filter. */
        Map<String, String> seenOptions;

        /** Groups seen by the filter. */
        Map<String, CacheGroupInfo> seenGroups;

        /**
         * @param declared Exclusion to declare.
         */
        ExcludingStrategy(Map<String, String> declared) {
            this.declared = declared;
        }

        /** {@inheritDoc} */
        @Override public String name() {
            return "excluding";
        }

        /** {@inheritDoc} */
        @Override public List<List<UUID>> split(SafeToStopSetsContext ctx) {
            throw new AssertionError("The exclusions must be applied before the split");
        }

        /** {@inheritDoc} */
        @Override public Map<String, String> excludeCacheGroups(
            Map<String, String> options,
            Map<String, CacheGroupInfo> cacheGroupInfos
        ) {
            seenOptions = options;
            seenGroups = cacheGroupInfos;

            return declared;
        }
    }
}

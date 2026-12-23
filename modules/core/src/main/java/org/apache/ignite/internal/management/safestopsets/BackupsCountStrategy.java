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
import java.util.List;
import java.util.UUID;
import org.apache.ignite.cluster.ClusterNode;

/**
 * Default strategy that derives the answer from the cache group configuration: the number of copies of a partition is
 * bounded by {@code min(backups + 1, |affinityNodes|)}, so a set of no more than one copy less cannot hold all copies
 * of any partition at once. The partition owners are read when the partition distribution is not final or when a
 * cache group blocks the configuration path, and the answer is then built from and verified against those owners; in
 * the other state the answer is derived from the configuration only and printed as {@code Verified: partition
 * affinity placement}.
 */
public class BackupsCountStrategy implements SafeToStopSetsStrategy {
    /** Strategy name, the value of the {@code --strategy} command line option. */
    public static final String NAME = "backups-count";

    /**
     * @return {@value #NAME}.
     */
    @Override public String name() {
        return NAME;
    }

    /**
     * @param ctx Snapshot of the cluster state.
     * @return Partition of the snapshot nodes into sets of no more than one copy less than the smallest
     *      cache group's copy bound, or singletons if no two nodes may be stopped together. When the copy count
     *      cannot be derived from the configuration, the sets are built from the actual partition owners. A group
     *      whose smallest copy count is 1 also blocks the configuration path: the configuration alone does not
     *      prove that a single node is safe for such a group, so the owners are read and the node that holds the
     *      only copy of a partition stays alone in its set.
     */
    @Override public List<List<UUID>> split(SafeToStopSetsContext ctx) {
        // The copy count follows from the configuration only when the distribution is final and no group blocks
        // the configuration path. In every other state the owners are read and the hypergraph decides, so a copy
        // filter, a custom affinity or a single copy of a partition narrows the answer instead of failing it.
        if (!ctx.affinityPlacementBlockers().isEmpty() || !ctx.ownershipStable())
            return splitByOwners(ctx);

        int maxGrpSize = SafeToStopSetsSupport.maxSafeSetSize(ctx);

        if (maxGrpSize <= 1)
            return SafeToStopSetsSupport.singletons(ctx.nodes());

        return roundRobin(ctx.nodes(), maxGrpSize);
    }

    /**
     * Splits the snapshot nodes round-robin into sets: the number of sets is the ceiling of
     * {@code nodes / maxGrpSize}, so no set exceeds the bound, the sizes differ by at most one, and the
     * result is deterministic because the nodes are ordered by consistent ID.
     * <p>
     * The bound is clamped by the cluster size before the number of sets is computed: a snapshot without a
     * single user cache group has no copy bound at all, so
     * {@link SafeToStopSetsSupport#maxSafeSetSize(SafeToStopSetsContext)} returns its "no limit" value, and
     * {@code nodes + bound - 1} would overflow into a negative set count. One set over all nodes is the
     * correct answer there: nothing is lost by stopping them together.
     *
     * @param nodes Snapshot nodes, ordered by consistent ID.
     * @param maxGrpSize Maximum size of a set, at least {@code 2}.
     * @return Sets of node IDs, each of size no more than {@code maxGrpSize}.
     */
    private static List<List<UUID>> roundRobin(List<ClusterNode> nodes, int maxGrpSize) {
        int bound = Math.max(1, Math.min(maxGrpSize, nodes.size()));

        int grps = (int)((nodes.size() + (long)bound - 1) / bound);

        List<List<UUID>> res = new ArrayList<>(grps);

        for (int i = 0; i < grps; i++)
            res.add(new ArrayList<>());

        for (int i = 0; i < nodes.size(); i++)
            res.get(i % grps).add(nodes.get(i).id());

        return res;
    }

    /**
     * The state guard: the copy count cannot be derived from the configuration, because a cache group blocks the
     * configuration path or the partition distribution of the snapshot is not final. The partition owners are
     * read once and cached in the snapshot, so the engine and the verification reuse the same material. The
     * answer is built from them: hypergraph, greedy pass in consistent ID order, local search.
     * The size bound is the ceiling of the configuration
     * ({@link SafeToStopSetsSupport#maxSetSizeCeiling(SafeToStopSetsContext)}): it only limits how many nodes a set
     * may hold, the hypergraph constraint enforces the actual ownership.
     *
     * @param ctx Snapshot of the cluster state.
     * @return Partition of the snapshot nodes into safe sets built from the actual partition owners.
     */
    private static List<List<UUID>> splitByOwners(SafeToStopSetsContext ctx) {
        ctx.partitionOwners();

        PartitionOwnersHypergraph hg = SafeToStopSetsSupport.hypergraph(ctx);

        int maxGrpSize = SafeToStopSetsSupport.maxSetSizeCeiling(ctx);

        if (maxGrpSize < 2)
            return SafeToStopSetsSupport.singletons(ctx.nodes());

        List<List<UUID>> result = SafeToStopSetsSupport.greedy(hg, ctx.nodes(), maxGrpSize);

        return SafeToStopSetsSupport.improve(result, hg, maxGrpSize);
    }
}

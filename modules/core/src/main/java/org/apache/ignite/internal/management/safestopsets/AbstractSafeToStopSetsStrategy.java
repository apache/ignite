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

import java.util.List;
import java.util.UUID;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.lang.IgniteExperimental;

/**
 * Base class for the strategies that read the partition owners and build the answer from the actual layout with the
 * common engine. {@link #split(SafeToStopSetsContext)} is final: a subclass defines only the source of the safety
 * constraint, the node order, the maximum group size, and whether the local search is enabled. A strategy that does
 * not fit this shape implements {@link SafeToStopSetsStrategy} directly.
 */
@IgniteExperimental
public abstract class AbstractSafeToStopSetsStrategy implements SafeToStopSetsStrategy {
    /**
     * Builds the answer from the actual layout: reads the partition owners, builds the hypergraph, runs the
     * greedy pass in the order given by {@link #orderNodes(SafeToStopSetsContext)} with the size bound from
     * {@link #maxGroupSize(SafeToStopSetsContext)}, and optionally applies the local search.
     *
     * @param ctx Snapshot of the cluster state.
     * @return Partition of the snapshot nodes into safe groups.
     * @throws IllegalArgumentException If {@link #maxGroupSize(SafeToStopSetsContext)} returns a value less
     *      than {@code 1}: the contract of the hook is violated, and a silent clamp would hide the defect.
     */
    @Override public final List<List<UUID>> split(SafeToStopSetsContext ctx) {
        ctx.partitionOwners();

        SafeToStopSetsHypergraph hg = hypergraph(ctx);

        List<ClusterNode> order = orderNodes(ctx);

        int maxGrpSize = maxGroupSize(ctx);

        if (maxGrpSize < 1)
            throw new IllegalArgumentException(
                getClass().getName() + ": maxGroupSize must be >= 1, got " + maxGrpSize);

        List<List<UUID>> result = SafeToStopSetsSupport.greedy(hg, order, maxGrpSize);

        if (repairEnabled() && maxGrpSize > 1)
            result = SafeToStopSetsSupport.repair(result, hg, order, maxGrpSize);

        return result;
    }

    /**
     * The safety constraint of the strategy. The default is the owner hypergraph of the snapshot: "no partition
     * loses its last copy".
     * <p>
     * An override must be deterministic and must honour the coverage contract: every owner set {@code H(c, p)} is
     * covered by a non-empty edge, so an edge is never weaker than an owner set. The domain constraint itself is
     * not verified by the core.
     *
     * @param ctx Snapshot of the cluster state.
     * @return Hypergraph of the safety constraint of the strategy.
     */
    protected SafeToStopSetsHypergraph hypergraph(SafeToStopSetsContext ctx) {
        return SafeToStopSetsSupport.hypergraph(ctx);
    }

    /**
     * @param ctx Snapshot of the cluster state.
     * @return Nodes in the order the greedy pass should process them. Subclasses use this to encode their
     *      domain-specific ordering (cell interleaving, data center round-robin, etc.).
     */
    protected abstract List<ClusterNode> orderNodes(SafeToStopSetsContext ctx);

    /**
     * Maximum size of a group. The default is the conservative bound the configuration alone guarantees
     * ({@link SafeToStopSetsSupport#maxSafeGroupSize}: the narrowest copy count minus one). That number is the
     * bound for a strategy that does not know the layout, not the limit of what is safe.
     * <p>
     * An override may narrow it and may widen it. Safety is decided by {@link #hypergraph}: a group is rejected
     * when it covers a whole edge {@code H(c, p)}, and an answer built from the actual layout is verified against
     * the actual owners. This value only tells the greedy pass how many nodes it may put together, so a strategy
     * that knows a stronger structural property widens it to use that property.
     *
     * @param ctx Snapshot of the cluster state.
     * @return Maximum size of a group, at least {@code 1}; {@link Integer#MAX_VALUE} means "no limit".
     */
    protected int maxGroupSize(SafeToStopSetsContext ctx) {
        return SafeToStopSetsSupport.maxSafeGroupSize(ctx);
    }

    /**
     * @return Whether the local search ({@link SafeToStopSetsSupport#repair}) is applied after the greedy
     *      pass to merge singletons into existing groups.
     */
    protected boolean repairEnabled() {
        return true;
    }
}

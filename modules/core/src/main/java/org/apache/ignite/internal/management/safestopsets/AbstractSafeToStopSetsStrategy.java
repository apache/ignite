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
import org.apache.ignite.internal.util.GridArgumentCheck;

/**
 * Base class for the strategies that read the partition owners and build the answer from them with the common
 * engine. {@link #split(SafeToStopSetsContext)} is final: a subclass defines only the source of the safety
 * constraint, the node order, the maximum set size, and whether the local search is enabled. A strategy that does
 * not fit this shape implements {@link SafeToStopSetsStrategy} directly.
 */
public abstract class AbstractSafeToStopSetsStrategy implements SafeToStopSetsStrategy {
    /**
     * Builds the answer from the actual partition owners: reads them once, builds the hypergraph, runs the
     * greedy pass in the order given by {@link #orderNodes(SafeToStopSetsContext)} with the size bound from
     * {@link #maxSetSize(SafeToStopSetsContext)}, and optionally applies the local search.
     *
     * @param ctx Snapshot of the cluster state.
     * @return Partition of the snapshot nodes into safe sets.
     * @throws IllegalArgumentException If {@link #maxSetSize(SafeToStopSetsContext)} returns a value less
     *      than {@code 1}: the contract of the hook is violated, and a silent clamp would hide the defect.
     */
    @Override public final List<List<UUID>> split(SafeToStopSetsContext ctx) {
        ctx.partitionOwners();

        PartitionOwnersHypergraph hg = hypergraph(ctx);

        List<ClusterNode> order = orderNodes(ctx);

        int maxGrpSize = maxSetSize(ctx);

        GridArgumentCheck.ensure(maxGrpSize >= 1,
            getClass().getName() + ": maxSetSize must be >= 1, got " + maxGrpSize);

        List<List<UUID>> result = SafeToStopSetsSupport.greedy(hg, order, maxGrpSize);

        if (improveEnabled() && maxGrpSize > 1)
            result = SafeToStopSetsSupport.improve(result, hg, maxGrpSize);

        return result;
    }

    /**
     * The safety constraint of the strategy. The default is the owner hypergraph of the snapshot: "no partition
     * loses its last copy".
     * <p>
     * An override must be deterministic and must honour the coverage contract: for every partition, its owner set
     * contains an edge. The default hypergraph takes the owner set itself as an edge, and an override that adds a
     * constraint produces smaller edges. So a stop set candidate that holds all owners of a partition holds an
     * edge of that partition too, and the engine rejects it.
     * The core verifies the base safety constraint only, against the actual partition owners: no set of more than
     * one node holds every owner of a partition. A constraint that an override adds is not verified by the core,
     * it belongs to the strategy.
     *
     * @param ctx Snapshot of the cluster state.
     * @return Hypergraph of the safety constraint of the strategy.
     */
    protected PartitionOwnersHypergraph hypergraph(SafeToStopSetsContext ctx) {
        return SafeToStopSetsSupport.hypergraph(ctx);
    }

    /**
     * @param ctx Snapshot of the cluster state.
     * @return Nodes in the order the greedy pass should process them. Subclasses use this to encode their
     *      domain-specific ordering (cell interleaving, data center round-robin, etc.).
     */
    protected abstract List<ClusterNode> orderNodes(SafeToStopSetsContext ctx);

    /**
     * Maximum size of a set. The default is the ceiling of the configuration
     * ({@link SafeToStopSetsSupport#maxSetSizeCeiling}: the narrowest copy count minus one, copies bounded from
     * above by the affinity). That number is the capacity of the greedy pass for a strategy that does not know the
     * partition owners, not the limit of what is safe.
     * <p>
     * An override may narrow it and may widen it. Safety is decided by {@link #hypergraph}: a set is rejected
     * when it covers a whole edge, and an answer built from the actual partition owners is verified against them.
     * This value only tells the greedy pass how many nodes it may put together, so a strategy that knows a
     * stronger structural property widens it to use that property.
     *
     * @param ctx Snapshot of the cluster state.
     * @return Maximum size of a set, at least {@code 1}; {@link Integer#MAX_VALUE} means "no limit".
     */
    protected int maxSetSize(SafeToStopSetsContext ctx) {
        return SafeToStopSetsSupport.maxSetSizeCeiling(ctx);
    }

    /**
     * @return Whether the local search ({@link SafeToStopSetsSupport#improve}) is applied after the greedy
     *      pass to merge singletons into existing sets.
     */
    protected boolean improveEnabled() {
        return true;
    }
}

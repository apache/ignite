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

import java.util.AbstractList;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.internal.util.typedef.internal.S;
import org.apache.ignite.lang.IgniteExperimental;
import org.jetbrains.annotations.Nullable;

/**
 * Hypergraph over the server nodes of the cluster, built from the partition owners: an edge is the set of servers
 * that own one partition. A set of nodes that contains an edge entirely is not safe to stop, because stopping it
 * would take all the copies of that partition offline.
 * <p>
 * The default edge set is the partition owner sets {@code H(c, p)} of the snapshot, see
 * {@link #of(SafeToStopSetsContext)}; a strategy may add its own constraints on edges.
 * <p>
 * Two kinds of edges are dropped while the hypergraph is built:
 * <ul>
 * <li>Duplicate edges: two partitions placed on the same set of servers yield one edge.</li>
 * <li>Dominated edges: an edge that strictly contains another one is dropped, because it states a weaker
 * constraint. A set that contains the larger edge contains the smaller one as well, so the smaller edge
 * rejects that set already.</li>
 * </ul>
 * An edge is a {@link BitSet} over the snapshot nodes, in the order of {@link #nodes()}.
 */
@IgniteExperimental
public final class PartitionOwnersHypergraph {
    /** Snapshot nodes; an edge is a bit set over these indices. */
    private final List<ClusterNode> nodes;

    /** Node ID to edge bit set index. */
    private final Map<UUID, Integer> nodeIndex;

    /** Deduplicated, undominated edges, sorted by size and then by bits. */
    private final List<BitSet> edges;

    /** Size of the smallest edge, {@code 0} when there are no edges. */
    private final int minEdgeSize;

    /** Size of the largest edge, {@code 0} when there are no edges. */
    private final int maxEdgeSize;

    /**
     * @param nodes Snapshot nodes, ordered; an edge is a bit set over these indices.
     * @param edges Deduplicated, undominated edges.
     */
    private PartitionOwnersHypergraph(List<ClusterNode> nodes, List<BitSet> edges) {
        this.nodes = nodes;
        this.edges = edges;

        Map<UUID, Integer> nodeIdx = new HashMap<>(nodes.size() * 2);

        for (int i = 0; i < nodes.size(); i++)
            nodeIdx.put(nodes.get(i).id(), i);

        nodeIndex = Collections.unmodifiableMap(nodeIdx);

        int min = 0;
        int max = 0;

        for (BitSet edge : edges) {
            int size = edge.cardinality();

            if (min == 0)
                min = size;
            else
                min = Math.min(min, size);

            max = Math.max(max, size);
        }

        minEdgeSize = min;
        maxEdgeSize = max;
    }

    /**
     * Builds the hypergraph from the snapshot partition owners only.
     *
     * @param ctx Snapshot of the cluster state.
     * @return Hypergraph of the owner sets.
     * @throws IllegalStateException If an owner set is empty after the restriction to the snapshot nodes, or an
     *      owner is not a snapshot node: both are snapshot contract violations, and a silently shrunken edge
     *      would make the answer more restrictive than the actual owners, while a silently dropped owner would make
     *      it less restrictive, so both must fail.
     */
    public static PartitionOwnersHypergraph of(SafeToStopSetsContext ctx) {
        List<PartitionOwners> owners = ctx.partitionOwners();

        // A view over the owner lists, not a copy of them: the edges are consumed by a single sequential pass,
        // and a copy of one reference per partition of every group is the only thing a snapshot of a large
        // cluster cannot afford. No random access: only the iteration and the indexed lookup by edge are used.
        List<List<UUID>> edges = new AbstractList<>() {
            @Override public List<UUID> get(int idx) {
                return owners.get(idx).nodeIds();
            }

            @Override public int size() {
                return owners.size();
            }
        };

        return of(ctx.nodes(), edges, owners);
    }

    /**
     * Builds the hypergraph from an arbitrary set of edges. The hypergraph is then normalized in the same way:
     * duplicates collapsed, dominated edges dropped.
     * <p>
     * This is the extension point for a strategy which can bring additional constraints on partitions placement,
     * for example an "at least one copy of partition in each DC" constraint. Every owner set {@code H(c, p)}
     * must contain a non-empty edge: {@link SafeToStopSetsSupport#greedy} sees the edges alone, so a set that
     * holds all the owners of a set with no edge inside it is never rejected, and the verification fails the
     * answer, see {@link AbstractSafeToStopSetsStrategy#hypergraph(SafeToStopSetsContext)}.
     *
     * @param nodes Snapshot nodes, an edge is a set of IDs of these nodes.
     * @param edges Edges over {@code nodes}: each edge is a set of nodes that may not be stopped all at once.
     * @return Hypergraph of the edges, deduplicated, undominated and sorted.
     * @throws IllegalStateException If an edge references a node that is not in {@code nodes}, or an edge is
     *      empty: both are contract violations of the caller, and a silently shrunken edge would make the answer
     *      more restrictive than intended, while a silently dropped node would make it less restrictive, so both
     *      must fail.
     */
    public static PartitionOwnersHypergraph of(List<ClusterNode> nodes, Collection<List<UUID>> edges) {
        return of(nodes, edges, null);
    }

    /**
     * Normalizes an edge set and builds the hypergraph: the single place where deduplication, dominated removal
     * and sorting live, shared by {@link #of(SafeToStopSetsContext)} and {@link #of(List, Collection)}.
     *
     * @param nodes Snapshot nodes, an edge is a set of IDs of these nodes.
     * @param edges Edges over {@code nodes}.
     * @param origins Partitions the edges came from, in the order of {@code edges}, {@code null} when the edges
     *      do not come from the partitions of the snapshot and the index is used instead: the coordinates of a
     *      partition are formatted only on a failure, see {@link #originOf(List, int)}.
     * @return Hypergraph of the edges, deduplicated, undominated and sorted.
     * @throws IllegalStateException If an edge references a node that is not in {@code nodes}, or an edge is
     *      empty.
     */
    private static PartitionOwnersHypergraph of(
        List<ClusterNode> nodes,
        Collection<List<UUID>> edges,
        @Nullable List<PartitionOwners> origins
    ) {
        Map<UUID, Integer> nodeIdx = new HashMap<>(nodes.size() * 2);

        for (int i = 0; i < nodes.size(); i++)
            nodeIdx.put(nodes.get(i).id(), i);

        Set<BitSet> distinct = new HashSet<>();

        int edgeIdx = 0;

        for (List<UUID> nodeIds : edges) {
            BitSet edge = new BitSet(nodes.size());

            for (UUID nodeId : nodeIds) {
                Integer idx = nodeIdx.get(nodeId);

                if (idx == null)
                    throw new IllegalStateException(foreignNodeMsg(origins, nodeId, edgeIdx));

                edge.set(idx);
            }

            if (edge.isEmpty())
                throw new IllegalStateException(emptyEdgeMsg(origins, edgeIdx));

            distinct.add(edge);

            edgeIdx++;
        }

        List<BitSet> sorted = new ArrayList<>(distinct);

        sorted.sort(PartitionOwnersHypergraph::compare);

        List<BitSet> res = new ArrayList<>(sorted.size());

        for (BitSet edge : sorted) {
            int edgeSize = edge.cardinality();

            boolean dominated = false;

            // The kept edges are added in the order of the sorted list, so their sizes never decrease, and
            // strict dominance needs a strictly smaller edge: the scan stops at the first kept edge whose size
            // reaches the size of the current edge.
            for (BitSet kept : res) {
                if (kept.cardinality() >= edgeSize)
                    break;

                if (contains(kept, edge)) {
                    dominated = true;

                    break;
                }
            }

            if (!dominated)
                res.add(edge);
        }

        return new PartitionOwnersHypergraph(nodes, res);
    }

    /**
     * @param origins Partitions the edges came from, {@code null} for arbitrary edges.
     * @param nodeId Node of an edge that is not in the node list.
     * @param edgeIdx Index of the edge in the input.
     * @return Message of the fail-fast on a node that is not in the node list.
     */
    private static String foreignNodeMsg(@Nullable List<PartitionOwners> origins, UUID nodeId, int edgeIdx) {
        if (origins == null) {
            return "Node of an edge is not a snapshot node: edge #" + edgeIdx + ", node [" + nodeId + "], the edges "
                + "must be built over the nodes of the snapshot, this is a contract violation.";
        }

        return "Owner is not a snapshot node: partition " + originOf(origins, edgeIdx) + ", owner [" + nodeId + "], "
            + "nodes of the snapshot are the restricted owner sets, this is a snapshot contract violation.";
    }

    /**
     * @param origins Partitions the edges came from, {@code null} for arbitrary edges.
     * @param edgeIdx Index of the edge in the input.
     * @return Message of the fail-fast on an empty edge.
     */
    private static String emptyEdgeMsg(@Nullable List<PartitionOwners> origins, int edgeIdx) {
        if (origins == null) {
            return "Edge #" + edgeIdx + " is empty: an empty edge is contained in any set, so no set would be "
                + "safe, this is a contract violation.";
        }

        return "Partition has no owner left among the snapshot nodes: " + originOf(origins, edgeIdx) + "; the "
            + "snapshot must refuse to produce such a partition.";
    }

    /**
     * Information about which cache group and partition created that edge. Used only on a faulty path.
     *
     * @param origins Partitions the edges came from.
     * @param edgeIdx Index of the edge in the input.
     * @return Coordinates of the partition of the edge.
     */
    private static String originOf(List<PartitionOwners> origins, int edgeIdx) {
        PartitionOwners owners = origins.get(edgeIdx);

        return "[" + owners.cacheGroupName() + '/' + owners.partition() + ']';
    }

    /**
     * @return Snapshot nodes, in the order the edge bit sets are indexed by.
     */
    public List<ClusterNode> nodes() {
        return Collections.unmodifiableList(nodes);
    }

    /**
     * @return Deduplicated, undominated edges, sorted by size and then by bits.
     */
    public List<BitSet> edges() {
        return Collections.unmodifiableList(edges);
    }

    /**
     * @param nodeId ID of a node from {@link #nodes()}.
     * @return Bit position of the node in every edge: {@code edges().get(k).get(result)} is {@code true} exactly
     *      when edge {@code k} contains the node, and {@code nodes().get(result)} is the node itself.
     * @throws IllegalStateException If the node is not among {@link #nodes()}.
     */
    public int indexOf(UUID nodeId) {
        Integer idx = nodeIndex.get(nodeId);

        if (idx == null)
            throw new IllegalStateException("Node is not in the hypergraph: " + nodeId);

        return idx;
    }

    /**
     * @return Number of edges after deduplication and dominated removal.
     */
    public int edgeCount() {
        return edges.size();
    }

    /**
     * @return Size of the smallest edge, {@code 0} when there are no edges.
     */
    public int minEdgeSize() {
        return minEdgeSize;
    }

    /**
     * @return Size of the largest edge, {@code 0} when there are no edges.
     */
    public int maxEdgeSize() {
        return maxEdgeSize;
    }

    /**
     * Counts the edges fully contained in a candidate set: the set is safe when the count is {@code 0}.
     * This is the data safety level of the verification, and the conflict metric of the local search.
     *
     * @param set Candidate set as a bit set over {@link #nodes()}.
     * @return Number of edges fully contained in the set.
     */
    public int violations(BitSet set) {
        int res = 0;

        for (BitSet edge : edges)
            if (contains(edge, set))
                res++;

        return res;
    }

    /**
     * @param smaller An edge bit set.
     * @param superset A bit set to test.
     * @return {@code true} if every bit of {@code smaller} is set in {@code superset}.
     */
    private static boolean contains(BitSet smaller, BitSet superset) {
        for (int i = smaller.nextSetBit(0); i >= 0; i = smaller.nextSetBit(i + 1)) {
            if (!superset.get(i))
                return false;
        }

        return true;
    }

    /**
     * Deterministic edge order: by size, then by bit pattern, independent of the iteration order of any hash
     * structure.
     */
    private static int compare(BitSet a, BitSet b) {
        int bySize = Integer.compare(a.cardinality(), b.cardinality());

        if (bySize != 0)
            return bySize;

        long[] la = a.toLongArray();
        long[] lb = b.toLongArray();
        int len = Math.max(la.length, lb.length);

        for (int i = 0; i < len; i++) {
            long x = i < la.length ? la[i] : 0L;
            long y = i < lb.length ? lb[i] : 0L;

            if (x != y)
                return Long.compare(x, y);
        }

        return 0;
    }

    /**
     * {@inheritDoc}
     * <p>
     * The edges themselves are not printed: one edge is a bit set over every snapshot node, so the full list
     * would be tens of kilobytes on one log line. The sizes are what a reader needs to interpret the answer.
     */
    @Override public String toString() {
        return S.toString(PartitionOwnersHypergraph.class, this,
            "nodesSize", nodes.size(),
            "edgesSize", edges.size());
    }
}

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
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.internal.util.typedef.internal.S;
import org.jetbrains.annotations.Nullable;

/**
 * Hypergraph over the server nodes of the cluster, built from the partition owners: an edge is the set of servers
 * that own one partition. A set of nodes that contains an edge entirely is not safe to stop, because stopping it
 * would take all the copies of that partition offline.
 * <p>
 * The default edge set is the owner set of every partition of the snapshot, see
 * {@link #of(SafeToStopSetsContext)}; a strategy may add its own constraints on edges.
 * <p>
 * Duplicate edges are dropped while the hypergraph is built: two partitions placed on the same set of servers
 * yield one edge. An edge that contains another one is kept: it states a weaker constraint and changes no answer.
 * <p>
 * An edge is a {@link BitSet} over the snapshot nodes, in the order of {@link #nodes()}. The hypergraph also keeps
 * the reverse mapping, the edges of every node, so the question "which sets may this node join" is answered by
 * the edges of that node alone, see {@link #conflictingSets(int, int[])}.
 * <p>
 * The public API of the class checks safety for one node at a time: checking whether a group of nodes is safe on
 * its own is not part of it. The caller checks a finished split with
 * {@link SafeToStopSetsSupport#verify(List, SafeToStopSetsContext)}.
 */
public final class PartitionOwnersHypergraph {
    /** Snapshot nodes; an edge is a bit set over these indices. */
    private final List<ClusterNode> nodes;

    /** Node ID to edge bit set index. */
    private final Map<UUID, Integer> nodeIndex;

    /** Deduplicated edges, in the order of their first occurrence in the input. */
    private final List<BitSet> edges;

    /** Edges of every node: the element of a node is a bit set over the indices of {@link #edges}. */
    private final BitSet[] nodeEdges;

    /** Nodes that are an edge on their own: such a node is the only owner of a partition. */
    private final BitSet soleNodes;

    /**
     * @param nodes Snapshot nodes, ordered; an edge is a bit set over these indices.
     * @param nodeIdx Node ID to edge bit set index.
     * @param edges Deduplicated edges.
     */
    private PartitionOwnersHypergraph(List<ClusterNode> nodes, Map<UUID, Integer> nodeIdx, List<BitSet> edges) {
        this.nodes = nodes;
        this.edges = edges;

        nodeIndex = Collections.unmodifiableMap(nodeIdx);

        nodeEdges = new BitSet[nodes.size()];

        Arrays.setAll(nodeEdges, i -> new BitSet());

        soleNodes = new BitSet(nodes.size());

        for (int edgeIdx = 0; edgeIdx < edges.size(); edgeIdx++) {
            BitSet edge = edges.get(edgeIdx);

            for (int i = edge.nextSetBit(0); i >= 0; i = edge.nextSetBit(i + 1))
                nodeEdges[i].set(edgeIdx);

            if (edge.cardinality() == 1)
                soleNodes.set(edge.nextSetBit(0));
        }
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
     * Builds the hypergraph from an arbitrary set of edges. The duplicates are collapsed in the same way.
     * <p>
     * This is the extension point for a strategy which can bring additional constraints on partitions placement,
     * for example an "at least one copy of partition in each DC" constraint. The owner set of every partition
     * must contain a non-empty edge: {@link SafeToStopSetsSupport#greedy} sees the edges alone, so a set that
     * holds all the owners of a set with no edge inside it is never rejected, and the verification fails the
     * answer, see {@link AbstractSafeToStopSetsStrategy#hypergraph(SafeToStopSetsContext)}.
     *
     * @param nodes Snapshot nodes, an edge is a set of IDs of these nodes.
     * @param edges Edges over {@code nodes}: each edge is a set of nodes that may not be stopped all at once.
     * @return Hypergraph of the edges, deduplicated.
     * @throws IllegalStateException If an edge references a node that is not in {@code nodes}, or an edge is
     *      empty: both are contract violations of the caller, and a silently shrunken edge would make the answer
     *      more restrictive than intended, while a silently dropped node would make it less restrictive, so both
     *      must fail.
     */
    public static PartitionOwnersHypergraph of(List<ClusterNode> nodes, Collection<List<UUID>> edges) {
        return of(nodes, edges, null);
    }

    /**
     * Builds the hypergraph of an edge set: the single place where the edges are checked and deduplicated,
     * shared by {@link #of(SafeToStopSetsContext)} and {@link #of(List, Collection)}.
     *
     * @param nodes Snapshot nodes, an edge is a set of IDs of these nodes.
     * @param edges Edges over {@code nodes}.
     * @param origins Partitions the edges came from, in the order of {@code edges}, {@code null} when the edges
     *      do not come from the partitions of the snapshot and the index is used instead: the coordinates of a
     *      partition are formatted only on a failure, see {@link #originOf(List, int)}.
     * @return Hypergraph of the edges, deduplicated.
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

        // The insertion order is kept, so the same input always gives the same edge list.
        Set<BitSet> distinct = new LinkedHashSet<>();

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

        return new PartitionOwnersHypergraph(nodes, nodeIdx, new ArrayList<>(distinct));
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
     * @return Deduplicated edges, in the order of their first occurrence in the input.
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
     * @return Number of edges after deduplication.
     */
    public int edgeCount() {
        return edges.size();
    }

    /**
     * @param nodeIdx Index of a node, see {@link #indexOf(UUID)}.
     * @return {@code true} if the node is an edge on its own: no set of more than one node may hold it.
     */
    public boolean ownsAlone(int nodeIdx) {
        return soleNodes.get(nodeIdx);
    }

    /**
     * Finds the sets that the node cannot join: a set is in the result when an edge of the node has all its other
     * nodes in that set, so the node would complete the edge there. Only the edges of the node are read.
     * <p>
     * An edge made of the node alone adds no set to the result: such a node is the only owner of a partition and may
     * not be in a set with another node. The caller checks this with {@link #ownsAlone(int)}.
     * The node itself is skipped in each edge, and its own entry in {@code setOf} is not read: the answer is the one
     * for the node taken out of its set. The set of the node can then be in the result, but only when the input
     * already holds the other nodes of an edge of the node in that set.
     *
     * @param nodeIdx Index of a node, see {@link #indexOf(UUID)}.
     * @param setOf Set number of every node, indexed as {@link #nodes()}; a negative value is a node that is in
     *      no set.
     * @return Numbers of the sets where the node would complete an edge.
     */
    public BitSet conflictingSets(int nodeIdx, int[] setOf) {
        BitSet res = new BitSet();

        BitSet own = nodeEdges[nodeIdx];

        for (int edgeIdx = own.nextSetBit(0); edgeIdx >= 0; edgeIdx = own.nextSetBit(edgeIdx + 1)) {
            BitSet edge = edges.get(edgeIdx);

            // The set that holds every other node of the edge, negative when there is no such set.
            int set = -1;

            for (int i = edge.nextSetBit(0); i >= 0; i = edge.nextSetBit(i + 1)) {
                if (i == nodeIdx)
                    continue;

                if (setOf[i] < 0 || (set >= 0 && setOf[i] != set)) {
                    set = -1;

                    break;
                }

                set = setOf[i];
            }

            if (set >= 0)
                res.set(set);
        }

        return res;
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

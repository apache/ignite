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

package org.apache.ignite.internal.processors.query.calcite.metadata;

import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import org.apache.ignite.internal.Order;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState;
import org.apache.ignite.internal.processors.query.calcite.util.Commons;
import org.apache.ignite.internal.util.GridIntIterator;
import org.apache.ignite.internal.util.GridIntList;
import org.apache.ignite.internal.util.typedef.F;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.plugin.extensions.communication.AbstractMessage;
import org.jetbrains.annotations.Nullable;

/**
 * Query/fragment colocation group. Has to be prepared to send to another node and to restore after receiving from another
 * node.
 *
 * @see #prepareToSend()
 * @see #unpackPartitionMapping(UUID)
 */
public class ColocationGroup extends AbstractMessage {
    /** */
    @Order(0)
    long[] srcIds;

    /** */
    @Order(1)
    List<UUID> nodeIds;

    /** */
    private @Nullable List<List<UUID>> assignments;

    /**
     * Flag, indacating that assignment is formed by original cache assignment for given topology.
     * In case of {@code true} value we can skip assignment marshalling and calc assignment on remote nodes.
     */
    private boolean primaryAssignment;

    /** The single partition the assignments are filtered by, {@code -1} if none. */
    private int partFilter = -1;

    /** Partitions the assignments are filtered by, unless it is a single partition. */
    private @Nullable int[] partsFilter;

    /** Marshalled assignments serialization call holder. */
    @Order(2)
    @Nullable int[] marshalledAssignments;

    /** */
    public static ColocationGroup forNodes(List<UUID> nodeIds) {
        return new ColocationGroup(null, nodeIds, null);
    }

    /** */
    public static ColocationGroup forAssignments(List<List<UUID>> assignments) {
        return new ColocationGroup(null, null, assignments, false);
    }

    /**
     * Creates colocation group with assignments equal to cache assignments (i.e. cache assignments on remote nodes
     * can be used for the same topology).
     */
    public static ColocationGroup forCacheAssignments(List<List<UUID>> assignments) {
        return new ColocationGroup(null, null, assignments, true);
    }

    /** */
    public static ColocationGroup forSourceId(long srcId) {
        return new ColocationGroup(new long[] {srcId}, null, null);
    }

    /** */
    public ColocationGroup local(UUID nodeId) {
        List<List<UUID>> locAssignments = null;
        if (assignments != null) {
            locAssignments = assignments.stream()
                    .map(l -> nodeId.equals(l.get(0)) ? l : Collections.<UUID>emptyList())
                    .collect(Collectors.toList());
        }

        return new ColocationGroup(srcIds == null ? null : Arrays.copyOf(srcIds, srcIds.length),
            Collections.singletonList(nodeId), locAssignments);
    }

    /** */
    public ColocationGroup() {
        // No-op.
    }

    /** */
    private ColocationGroup(long[] srcIds, List<UUID> nodeIds, List<List<UUID>> assignments) {
        this.srcIds = srcIds;
        this.nodeIds = nodeIds;
        this.assignments = assignments;
    }

    /** */
    private ColocationGroup(long[] srcIds, List<UUID> nodeIds, List<List<UUID>> assignments, boolean primaryAssignment) {
        this(srcIds, nodeIds, assignments);

        this.primaryAssignment = primaryAssignment;
    }

    /**
     * @return Lists of nodes capable to execute a query fragment for what the mapping is calculated.
     */
    public List<UUID> nodeIds() {
        return nodeIds == null ? Collections.emptyList() : nodeIds;
    }

    /**
     * Returns the complete partition-to-node mapping, used when calculating hash/affinity destinations.
     *
     * <p>For a received compact mapping this expands all partitions into lists. Use {@link #partitions(UUID)} when a
     * scan only needs the partition IDs for one node.
     *
     * @return List indexed by partition, containing IDs of nodes holding the partition in
     * {@link GridDhtPartitionState#OWNING} state. If there is no explicit assignment, returns one singleton list per
     * candidate node.
     */
    public List<List<UUID>> allAssignments() {
        if (assignments == null && marshalledAssignments != null)
            unpackPartitionMapping(null);

        if (assignments != null)
            return assignments;

        if (!F.isEmpty(nodeIds))
            return nodeIds.stream().map(Collections::singletonList).collect(Collectors.toList());

        return Collections.emptyList();
    }

    /** */
    public boolean belongs(long srcId) {
        if (srcIds == null)
            return false;

        for (long i : srcIds) {
            if (i == srcId)
                return true;
        }

        return false;
    }

    /**
     * Merges this mapping with given one.
     * @param other Mapping to merge with.
     * @return Merged nodes mapping.
     * @throws ColocationMappingException If involved nodes intersection is empty, hence there is no nodes capable to execute
     * being calculated fragment.
     */
    public ColocationGroup colocate(ColocationGroup other) throws ColocationMappingException {
        long[] srcIds;
        if (this.srcIds == null || other.srcIds == null)
            srcIds = U.firstNotNull(this.srcIds, other.srcIds);
        else
            srcIds = LongStream.concat(Arrays.stream(this.srcIds), Arrays.stream(other.srcIds)).distinct().toArray();

        List<UUID> nodeIds;
        if (this.nodeIds == null || other.nodeIds == null)
            nodeIds = U.firstNotNull(this.nodeIds, other.nodeIds);
        else
            nodeIds = Commons.intersect(other.nodeIds, this.nodeIds);

        if (nodeIds != null && nodeIds.isEmpty()) {
            throw new ColocationMappingException("Failed to map fragment to location. " +
                "Replicated query parts are not co-located on all nodes");
        }

        boolean primaryAssignment = this.primaryAssignment || other.primaryAssignment;

        List<List<UUID>> assignments;
        if (this.assignments == null || other.assignments == null) {
            assignments = U.firstNotNull(this.assignments, other.assignments);

            if (assignments != null && nodeIds != null) {
                Set<UUID> filter = new HashSet<>(nodeIds);
                List<List<UUID>> assignments0 = new ArrayList<>(assignments.size());

                for (int i = 0; i < assignments.size(); i++) {
                    List<UUID> assignment = Commons.intersect(filter, assignments.get(i));

                    if (assignment.isEmpty()) {
                        throw new ColocationMappingException("Failed to map fragment to location. " +
                            "Partition mapping is empty [part=" + i + "]");
                    }

                    if (!assignment.get(0).equals(assignments.get(i).get(0)))
                        primaryAssignment = false;

                    assignments0.add(assignment);
                }

                assignments = assignments0;
            }
        }
        else {
            assert this.assignments.size() == other.assignments.size();
            assignments = new ArrayList<>(this.assignments.size());
            Set<UUID> filter = nodeIds == null ? null : new HashSet<>(nodeIds);
            for (int i = 0; i < this.assignments.size(); i++) {
                List<UUID> assignment = Commons.intersect(this.assignments.get(i), other.assignments.get(i));

                if (filter != null)
                    assignment.retainAll(filter);

                if (assignment.isEmpty()) {
                    throw new ColocationMappingException("Failed to map fragment to location. " +
                        "Partition mapping is empty [part=" + i + "]");
                }

                if (!assignment.get(0).equals(this.assignments.get(i).get(0))
                    || !assignment.get(0).equals(other.assignments.get(i).get(0)))
                    primaryAssignment = false;

                assignments.add(assignment);
            }
        }

        return new ColocationGroup(srcIds, nodeIds, assignments, primaryAssignment);
    }

    /** */
    public ColocationGroup finalizeMapping() {
        if (assignments == null)
            return this;

        /** Protects {@link #unpackPartitionMapping(UUID)}: assignments must not be marshaled yet. */
        assert marshalledAssignments == null : "Marshalled assignments are already set.";

        List<List<UUID>> assignments = new ArrayList<>(this.assignments.size());
        Set<UUID> nodes = new HashSet<>();

        for (List<UUID> assignment : this.assignments) {
            UUID first = F.first(assignment);
            if (first != null)
                nodes.add(first);
            assignments.add(first != null ? Collections.singletonList(first) : Collections.emptyList());
        }

        return new ColocationGroup(srcIds, new ArrayList<>(nodes), assignments, primaryAssignment);
    }

    /** */
    public ColocationGroup explicitMapping() {
        if (assignments == null || !primaryAssignment)
            return this;

        // Make a shallow copy without cacheAssignment flag.
        return new ColocationGroup(srcIds, nodeIds, assignments, false);
    }

    /** */
    public ColocationGroup filterByPartitions(int[] parts) {
        List<List<UUID>> assignments = this.assignments;

        if (F.isEmpty(assignments) || parts == null)
            return this;

        if (parts.length == 1)
            return filterByPartition(parts[0]);

        Set<UUID> nodes = new HashSet<>();

        for (int part : parts) {
            UUID first = part < assignments.size() ? F.first(assignments.get(part)) : null;

            if (first != null)
                nodes.add(first);
        }

        // Avoids a pass over all partitions on every query execution.
        ColocationGroup res = new ColocationGroup(srcIds, new ArrayList<>(nodes), new AbstractList<>() {
            @Override public List<UUID> get(int part) {
                return Arrays.binarySearch(parts, part) >= 0 ? assignments.get(part) : Collections.emptyList();
            }

            @Override public int size() {
                return assignments.size();
            }
        });

        res.partsFilter = parts;

        return res;
    }

    /** */
    private ColocationGroup filterByPartition(int part) {
        int size = assignments.size();

        List<UUID> assignment = part < size ? assignments.get(part) : Collections.emptyList();

        List<UUID> nodes = F.isEmpty(assignment) ? Collections.emptyList() : Collections.singletonList(assignment.get(0));

        ColocationGroup res = new ColocationGroup(srcIds, nodes, new AbstractList<>() {
            @Override public List<UUID> get(int idx) {
                return idx == part ? assignment : Collections.emptyList();
            }

            @Override public int size() {
                return size;
            }
        });

        res.partFilter = part;

        return res;
    }

    /** */
    public ColocationGroup mapToNodes(List<UUID> nodeIds) {
        return !F.isEmpty(this.nodeIds) ? this : new ColocationGroup(srcIds, nodeIds, null);
    }

    /**
     * Returns partition IDs assigned to the given node, for a local table/index scan.
     *
     * <p>For a compact received mapping, extracts only this node's partition IDs and leaves the full mapping packed.
     *
     * @param nodeId Cluster node ID.
     * @return Partition IDs, an empty array if none are assigned to this node, or {@code null} when there is no
     * explicit assignment and the scan should use the default partition handling.
     */
    public @Nullable int[] partitions(UUID nodeId) {
        if (assignments == null && marshalledAssignments != null)
            return unpackPartitionMapping(nodeId);

        // All primary partitions: the scan reserves them as a group.
        if (F.isEmpty(assignments) || primaryAssignment)
            return null;

        if (partFilter >= 0) {
            return partFilter < assignments.size() && Objects.equals(nodeId, F.first(assignments.get(partFilter)))
                ? new int[] {partFilter} : U.EMPTY_INTS;
        }

        if (partsFilter != null) {
            GridIntList parts = new GridIntList(partsFilter.length);

            for (int p : partsFilter) {
                if (p < assignments.size() && Objects.equals(nodeId, F.first(assignments.get(p))))
                    parts.add(p);
            }

            return parts.arrayCopy();
        }

        GridIntList parts = new GridIntList(assignments.size());

        for (int i = 0; i < assignments.size(); i++) {
            List<UUID> assignment = assignments.get(i);
            if (Objects.equals(nodeId, F.first(assignment)))
                parts.add(i);
        }

        return parts.arrayCopy();
    }

    /** Prepares the assigments to send to another node. */
    public void prepareToSend() {
        if (!F.isEmpty(marshalledAssignments) || assignments == null || primaryAssignment)
            return;

        Map<UUID, Integer> nodeIdxs = new HashMap<>();

        for (int i = 0; i < nodeIds.size(); i++)
            nodeIdxs.put(nodeIds.get(i), i);

        int bitsPerPart = Integer.SIZE - Integer.numberOfLeadingZeros(nodeIds.size());

        CompactedIntArray.Builder builder = CompactedIntArray.builder(bitsPerPart, assignments.size());

        for (List<UUID> assignment : assignments) {
            assert F.isEmpty(assignment) || assignment.size() == 1;

            if (F.isEmpty(assignment))
                builder.add(nodeIds.size());
            else {
                Integer nodeIdx = nodeIdxs.get(assignment.get(0));

                builder.add(nodeIdx);
            }
        }

        marshalledAssignments = builder.build().buffer();
    }

    /**
     * Decodes the compact partition-to-node mapping. With a node ID, selects only that node's partitions; with
     * {@code null}, expands assignments for all partitions.
     *
     * @param nodeId Node whose partitions are requested, or {@code null} when the complete mapping is needed.
     * @return Selected partition IDs, or {@code null} when the complete mapping is expanded or no explicit mapping
     * applies.
     */
    private @Nullable int[] unpackPartitionMapping(@Nullable UUID nodeId) {
        /** {@link #assignments} are set in constructors or are updated when {@link #marshalledAssignments} is {@code null}. */
        if (marshalledAssignments == null || assignments != null)
            return null;

        int bitsPerPart = Integer.SIZE - Integer.numberOfLeadingZeros(nodeIds.size());

        CompactedIntArray compactedArr = CompactedIntArray.of(bitsPerPart, marshalledAssignments);

        if (nodeId != null && compactedArr.size() == 0)
            return null;

        GridIntList parts = nodeId == null ? null : new GridIntList();

        int nodeIdx = nodeId == null ? -1 : nodeIds.indexOf(nodeId);

        if (nodeId == null)
            assignments = new ArrayList<>(compactedArr.size());

        int part = 0;

        for (GridIntIterator iter = compactedArr.iterator(); iter.hasNext(); part++) {
            int assignmentNodeIdx = iter.next();

            if (nodeId == null) {
                assignments.add(assignmentNodeIdx >= nodeIds.size()
                    ? Collections.emptyList()
                    : Collections.singletonList(nodeIds.get(assignmentNodeIdx)));
            }
            else if (assignmentNodeIdx == nodeIdx)
                parts.add(part);
        }

        if (nodeId != null)
            return parts.arrayCopy();

        marshalledAssignments = null;

        return null;
    }

    /** */
    private static class CompactedIntArray {
        /** */
        protected static final int BUF_POS_MASK = Integer.SIZE - 1;

        /** */
        protected static final int BUF_POS_LOG2 = Integer.SIZE - Integer.numberOfLeadingZeros(Integer.SIZE - 1);

        /** */
        protected static final int[] BIT_MASKS = new int[Integer.SIZE];

        static {
            for (int i = 0; i < Integer.SIZE; i++)
                BIT_MASKS[i] = ~(-1 << i);
        }

        /** Buffer. */
        private final int[] buf;

        /** Bits count per each item. */
        private final int bitsPerItem;

        /** Ctor. */
        private CompactedIntArray(int bitsPerItem, int[] buf) {
            this.bitsPerItem = bitsPerItem;
            this.buf = buf;
        }

        /** */
        public int[] buffer() {
            return buf;
        }

        /** */
        public int size() {
            return buf[0];
        }

        /** */
        public GridIntIterator iterator() {
            return new Iterator();
        }

        /** */
        public static CompactedIntArray of(int bitsPerItem, int[] buf) {
            return new CompactedIntArray(bitsPerItem, buf);
        }

        /** */
        public static Builder builder(int bitsPerItem, int capacity) {
            return new Builder(bitsPerItem, capacity);
        }

        /** */
        private static class Builder {
            /** Current bit position. */
            private int bitPos = Integer.SIZE; // Skip first element.

            /** Current size. */
            private int size;

            /** Buffer. */
            protected final int[] buf;

            /** Bits count per each item. */
            protected final int bitsPerItem;

            /** Ctor. */
            public Builder(int bitsPerItem, int capacity) {
                this.bitsPerItem = bitsPerItem;
                buf = new int[(capacity * bitsPerItem + Integer.SIZE - 1) / Integer.SIZE + 1];
                buf[0] = capacity;
            }

            /** Add the next item. */
            public void add(int val) {
                assert size < buf[0];

                int bitsToWrite = bitsPerItem;
                int bitPos = this.bitPos;

                do {
                    int bitsToWriteCurBuf = Math.min(bitsToWrite, Integer.SIZE - (bitPos & BUF_POS_MASK));

                    int writeVal = (val & BIT_MASKS[bitsToWriteCurBuf]) << (bitPos & BUF_POS_MASK);

                    val >>= bitsToWriteCurBuf;

                    buf[bitPos >> BUF_POS_LOG2] |= writeVal;

                    bitPos += bitsToWriteCurBuf;

                    bitsToWrite -= bitsToWriteCurBuf;
                }
                while (bitsToWrite > 0);

                this.bitPos = bitPos;

                size++;
            }

            /** */
            public CompactedIntArray build() {
                buf[0] = size;

                return new CompactedIntArray(bitsPerItem, buf);
            }
        }

        /** */
        private class Iterator implements GridIntIterator {
            /** Current bit position. */
            private int bitPos = Integer.SIZE; // Skip first element.

            /** Current item position. */
            private int pos;

            /** Array size. */
            private final int size = buf[0];

            /** {@inheritDoc} */
            @Override public boolean hasNext() {
                return pos < size;
            }

            /** {@inheritDoc} */
            @Override public int next() {
                assert pos < size;

                int bitPos = this.bitPos;

                int bitsFirstBuf = Math.min(bitsPerItem, Integer.SIZE - (bitPos & BUF_POS_MASK));

                int val = ((buf[bitPos >> BUF_POS_LOG2] >> (bitPos & BUF_POS_MASK)) & BIT_MASKS[bitsFirstBuf]);

                bitPos += bitsFirstBuf;

                if (bitsFirstBuf < bitsPerItem) {
                    int bitsSecondBuf = bitsPerItem - bitsFirstBuf;

                    val |= ((buf[bitPos >> BUF_POS_LOG2] >> (bitPos & BUF_POS_MASK)) & BIT_MASKS[bitsSecondBuf])
                        << bitsFirstBuf;

                    bitPos += bitsSecondBuf;
                }

                this.bitPos = bitPos;

                pos++;

                return val;
            }
        }
    }
}

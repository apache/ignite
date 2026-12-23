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
import java.util.Map;
import java.util.UUID;
import org.apache.ignite.internal.Order;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;
import org.apache.ignite.internal.util.typedef.internal.S;

/**
 * Result of {@link SafeToStopSetsTask}.
 * <p>
 * The result is only formed when the verification succeeded ({@code OWNERSHIP} or {@code AFFINITY_PLACEMENT});
 * failed verifications surface as a task error instead of a partial result. It describes the cluster
 * snapshot the answer was computed for (the server nodes and the topology version they were read at),
 * the sets themselves, what the verification actually checked and the strategy that produced the
 * sets.
 */
public class SafeToStopSetsTaskResult extends IgniteDataTransferObject {
    /** */
    private static final long serialVersionUID = 0L;

    /** Server nodes of the snapshot, ordered by consistent id. */
    @Order(0)
    List<NodeInfo> nodes;

    /** Topology version the snapshot was taken at. */
    @Order(1)
    long topVer;

    /**
     * Safe-to-stop sets of server node ids: an exact partition of {@link #nodes}, every node in exactly one set.
     * A node that is the only owner of a partition stays alone in its set and is listed in {@link #soleOwnerNodeIds}.
     */
    @Order(2)
    List<List<UUID>> safeToStopSets;

    /**
     * Name of the verification outcome: {@link SafeToStopSetsVerification.Outcome#OWNERSHIP} or
     * {@link SafeToStopSetsVerification.Outcome#AFFINITY_PLACEMENT} ({@link SafeToStopSetsVerification.Outcome} name).
     */
    @Order(3)
    String outcome;

    /**
     * Reasons why an {@code AFFINITY_PLACEMENT} result is safe; empty when the outcome is {@code OWNERSHIP}.
     */
    @Order(4)
    List<String> affinityPlacementSafeReasons;

    /** Name of the strategy that produced the sets. */
    @Order(5)
    String strategyName;

    /** Simple class name of the strategy implementation. */
    @Order(6)
    String strategyClass;

    /** IDs of the nodes planned to stop gracefully (the kill set); excluded from {@link #nodes} and the sets. */
    @Order(7)
    List<UUID> gracefulShutdownNodeIds;

    /**
     * Cache groups excluded from the computation, mapped to the reason why, ordered by name; empty when nothing
     * was excluded. The answer does not cover these groups.
     */
    @Order(8)
    Map<String, String> excludedCacheGroups;

    /** Cache groups whose partition distribution does not describe the actual copies, mapped to the warning text. */
    @Order(9)
    Map<String, String> warnings;

    /**
     * IDs of the server nodes that are the only owner of a partition: stopping such a node loses the partition, so
     * the node cannot be stopped at all. These nodes stay alone in {@link #safeToStopSets}; empty when the partition
     * owners were not read or no partition has a single owner.
     */
    @Order(10)
    List<UUID> soleOwnerNodeIds;

    /**
     * For externalization only.
     */
    public SafeToStopSetsTaskResult() {
    }

    /**
     * @param nodes Server nodes of the snapshot, ordered by consistent id.
     * @param topVer Topology version the snapshot was taken at.
     */
    public SafeToStopSetsTaskResult(List<NodeInfo> nodes, long topVer) {
        this.nodes = nodes;
        this.topVer = topVer;
    }

    /**
     * @param nodes Server nodes of the snapshot, ordered by consistent id.
     * @param topVer Topology version the snapshot was taken at.
     * @param safeToStopSets Safe-to-stop sets of server node ids.
     * @param outcome Name of the verification outcome.
     * @param affinityPlacementSafeReasons Reasons why an {@code AFFINITY_PLACEMENT} result is safe; empty unless the
     *      outcome is {@code AFFINITY_PLACEMENT}.
     * @param strategyName Name of the strategy that produced the sets.
     * @param strategyClass Simple class name of the strategy implementation.
     * @param gracefulShutdownNodeIds IDs of the nodes planned to stop gracefully.
     * @param excludedCacheGroups Cache groups excluded from the computation, mapped to the reason why.
     * @param warnings Cache groups whose partition distribution does not describe the actual copies, mapped to the
     *      warning text.
     * @param soleOwnerNodeIds IDs of the server nodes that are the only owner of a partition.
     */
    public SafeToStopSetsTaskResult(
        List<NodeInfo> nodes,
        long topVer,
        List<List<UUID>> safeToStopSets,
        String outcome,
        List<String> affinityPlacementSafeReasons,
        String strategyName,
        String strategyClass,
        List<UUID> gracefulShutdownNodeIds,
        Map<String, String> excludedCacheGroups,
        Map<String, String> warnings,
        List<UUID> soleOwnerNodeIds
    ) {
        this.nodes = nodes;
        this.topVer = topVer;
        this.safeToStopSets = safeToStopSets;
        this.outcome = outcome;
        this.affinityPlacementSafeReasons = affinityPlacementSafeReasons;
        this.strategyName = strategyName;
        this.strategyClass = strategyClass;
        this.gracefulShutdownNodeIds = gracefulShutdownNodeIds;
        this.excludedCacheGroups = excludedCacheGroups;
        this.warnings = warnings;
        this.soleOwnerNodeIds = soleOwnerNodeIds;
    }

    /** @return Server nodes of the snapshot, ordered by consistent id. */
    public List<NodeInfo> nodes() {
        return nodes;
    }

    /** @return Topology version the snapshot was taken at. */
    public long topVer() {
        return topVer;
    }

    /** @return Safe-to-stop sets of server node ids. */
    public List<List<UUID>> safeToStopSets() {
        return safeToStopSets;
    }

    /** @return Name of the verification outcome. */
    public String outcome() {
        return outcome;
    }

    /** @return Reasons why an {@code AFFINITY_PLACEMENT} result is safe; empty for {@code OWNERSHIP}. */
    public List<String> affinityPlacementSafeReasons() {
        return affinityPlacementSafeReasons;
    }

    /** @return Name of the strategy that produced the sets. */
    public String strategyName() {
        return strategyName;
    }

    /** @return Simple class name of the strategy implementation. */
    public String strategyClass() {
        return strategyClass;
    }

    /** @return IDs of the nodes planned to stop gracefully. */
    public List<UUID> gracefulShutdownNodeIds() {
        return gracefulShutdownNodeIds;
    }

    /** @return Cache groups excluded from the computation, mapped to the reason why, ordered by name. */
    public Map<String, String> excludedCacheGroups() {
        return excludedCacheGroups;
    }

    /**
     * @return Cache groups whose partition distribution does not describe the actual copies, mapped to the warning
     *      text, ordered by name.
     */
    public Map<String, String> warnings() {
        return warnings;
    }

    /**
     * @return IDs of the server nodes that are the only owner of a partition, in snapshot node order; empty when
     *      the partition owners were not read or no partition has a single owner.
     */
    public List<UUID> soleOwnerNodeIds() {
        return soleOwnerNodeIds;
    }

    /** {@inheritDoc} */
    @Override public String toString() {
        return S.toString(SafeToStopSetsTaskResult.class, this);
    }

    /**
     * Identity of a server node of the snapshot: only marshallable types are transferred, the
     * {@code ClusterNode} itself never crosses the task boundary.
     */
    public static class NodeInfo extends IgniteDataTransferObject {
        /** */
        private static final long serialVersionUID = 0L;

        /** Node id. */
        @Order(0)
        UUID id;

        /** Node consistent id. */
        @Order(1)
        String consistentId;

        /** Node host. */
        @Order(2)
        String host;

        /**
         * For externalization only.
         */
        public NodeInfo() {
        }

        /**
         * @param id Node id.
         * @param consistentId Node consistent id.
         * @param host Node host.
         */
        public NodeInfo(UUID id, String consistentId, String host) {
            this.id = id;
            this.consistentId = consistentId;
            this.host = host;
        }

        /** @return Node id. */
        public UUID id() {
            return id;
        }

        /** @return Node consistent id. */
        public String consistentId() {
            return consistentId;
        }

        /** @return Node host. */
        public String host() {
            return host;
        }

        /** {@inheritDoc} */
        @Override public String toString() {
            return S.toString(NodeInfo.class, this);
        }
    }
}

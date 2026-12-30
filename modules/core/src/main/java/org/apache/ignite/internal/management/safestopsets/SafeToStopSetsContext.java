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
import org.apache.ignite.cluster.ClusterNode;

/**
 * Read-only topology snapshot of the cluster state that a strategy builds its answer from: the cluster is never
 * modified, and nothing is transferred between nodes. The topology snapshot is taken on a server node at a single
 * topology version, and the answer is valid only for that version: a concurrent node start, node stop or rebalance
 * makes it stale. The members are abstract on purpose: the answer is always known here, so a missing input fails
 * compilation instead of silently degrading the typical run to the expensive path.
 * <p>
 * The context is not thread-safe: {@link #partitionOwners()} reads and caches the owners on the first call.
 */
public interface SafeToStopSetsContext {
    /**
     * @return Topology version of the topology snapshot; the result is valid only for it.
     */
    String topologyVersion();

    /**
     * Current live topology version, read from the discovery of the executing node — the coordinator, the first to
     * observe topology changes. The verification compares it with {@link #topologyVersion()}: a mismatch makes the
     * answer no longer valid.
     *
     * @return Current topology version, {@code null} if it cannot be read.
     */
    String currentTopologyVersion();

    /**
     * Server nodes to split, in deterministic order: the discovery cache of the server reduced by the graceful
     * shutdown kill set, whose copies are scheduled to disappear.
     *
     * @return Server nodes of the topology snapshot, ordered by consistent ID.
     */
    List<ClusterNode> nodes();

    /**
     * @return IDs of the baseline nodes present in the topology snapshot, empty if the baseline topology is not set.
     */
    List<UUID> baselineNodeIds();

    /**
     * Options of this run as the user gave them: a key without a value is mapped to an empty string. The
     * topology snapshot carries them untouched, and a strategy reads its own options only: an undeclared option is
     * rejected by {@link SafeToStopSetsStrategy#supportedOptions()} before the snapshot is taken.
     *
     * @return Option key to value mapping, ordered by key; empty when no option was given.
     */
    Map<String, String> strategyOptions();

    /**
     * Cache group configurations in scope of the answer, ordered by group name. The cheapest input: no partition
     * data is read. A group excluded by the user under {@code --no-backup} or by the strategy via
     * {@link SafeToStopSetsStrategy#excludeCacheGroups(Map, Map)} is absent from every view of the topology snapshot.
     * A group that the executing node does not start is also absent, and the snapshot reports itself as not ready:
     * the node has no affinity assignment and no partition distribution of the group, so the answer cannot cover it.
     *
     * @return Cache group name to configuration mapping.
     */
    Map<String, CacheGroupInfo> cacheGroups();

    /**
     * Size of the affinity node set of the group, {@code |affinityNodes(group)|}: the upper bound of the number of
     * copies of any partition of that group, not an observation of the actual ownership. This is a ceiling for the
     * size of a safe-to-stop set, not the copy count: the copy count is {@link #minCopiesCount(String)}; a group
     * outside {@link #cacheGroups()} is a caller bug. One call per group, no partition data is read.
     *
     * @param groupName Name of a group from {@link #cacheGroups()}.
     * @return Size of the affinity node set, at least {@code 1}.
     */
    int affinityNodesCount(String groupName);

    /**
     * Smallest number of copies of any partition of the group, as the affinity assignment gives it, after the IDs
     * of the nodes from the graceful shutdown kill set are excluded. This is the number the configuration
     * guarantees for every partition, so it is the copy count the size bound is built from. For a
     * {@code REPLICATED} group it is also the copy count. One call per group, no partition data is read.
     * <p>
     * The value comes from the affinity assignment, not from the partition states. A copy can be in the RENTING
     * state while its node is still in the assignment, and then this method counts it as a full copy. The node code
     * rents a partition only when the node is not an affinity node for it, so a stable cluster does not have this
     * case. A partition restored from the persistent store can stay in RENTING until the partition map exchange,
     * and the node can be an affinity node for it again. Reading the partition states costs as much as reading the
     * owners, so this method trusts the node code instead.
     *
     * @param groupName Name of a group from {@link #cacheGroups()}.
     * @return Smallest number of copies, at least {@code 1}.
     */
    int minCopiesCount(String groupName);

    /**
     * Per-group reasons why {@code |H| = backups + 1} cannot be derived from the configuration: an affinity class
     * other than {@code RendezvousAffinityFunction}, copy filters without {@code excludeNeighbors}, or a smallest
     * copy count of 1, because the configuration alone does not then prove that a single node is safe to stop. The
     * core uses the map to reject an answer based on the affinity placement alone, not only the strategy to
     * refuse. One call per group, no partition data is read.
     *
     * @return Group name to reason mapping, ordered by group name; empty if the affinity placement alone answers
     *      for every group.
     */
    Map<String, String> affinityPlacementBlockers();

    /**
     * Whether the actual partition owners can be read right now: {@code false} means the affinity or the DHT
     * topology is not ready (not activated, starting, a cache is being started or destroyed), never that the
     * cluster is in-memory. The value is terminal for the command: no answer can be formed on a non-ready topology.
     * It also turns {@code false} when a read revealed a partition with no owner left, so a strategy cannot turn an
     * unreadable ownership into an answer based on the affinity placement — the verification checks this flag first.
     *
     * @return {@code True} if {@link #partitionOwners()} can be read and no fatal inconsistency was found.
     */
    boolean partitionOwnersAvailable();

    /**
     * Actual partition owners of every cache group at {@link #topologyVersion()}: the primary owner first, the
     * duplicates removed, the result intersected with {@link #nodes()}. An owner is a node with a copy that holds
     * the whole partition data: a copy that is still loading or is already being cleared is not an owner, even
     * when the partition distribution lists it. Cached in the topology snapshot and reused by the hypergraph, the
     * greedy pass and the verification. An empty owner set of a partition makes the safety invariant
     * unsatisfiable, so the topology snapshot refuses to produce it.
     *
     * @return Owned partitions, ordered by group name and partition number.
     * @throws org.apache.ignite.IgniteException If the owners are not available or a partition has no owner left.
     */
    List<PartitionOwners> partitionOwners();

    /**
     * Whether {@link #partitionOwners()} was materialized in this run: the observed state of the topology snapshot,
     * not a claim of a strategy. The verification uses it to tell an answer proved against the actual partition owners
     * from one derived from the configuration only; reading the topology outside of this context does not change it.
     *
     * @return {@code True} if the owners were read from this topology snapshot.
     */
    boolean ownersRead();

    /**
     * Whether the partition distribution of every group is final at {@link #topologyVersion()}, that is whether
     * the affinity assignment describes the actual copies. Five conditions must hold: the partition owners are
     * available, rebalance is enabled and finished, the loss policy is not {@code IGNORE}, no partition is moving
     * and no partition is lost. The method does not compare the actual owners with the affinity assignment: it
     * decides whether the number of copies can be counted from the configuration, while {@link #partitionOwners()}
     * reports the copies that hold the data.
     *
     * @return {@code True} if the number of copies can be counted from the configuration.
     */
    boolean ownershipStable();

    /**
     * Whether the cluster is still at {@link #topologyVersion()} and the affinity of every group is ready for it.
     * The verification checks it before the answer is produced: an answer for the previous topology is not valid.
     *
     * @return {@code False} if the topology version or the readiness of the groups has changed.
     */
    boolean topologyStable();
}

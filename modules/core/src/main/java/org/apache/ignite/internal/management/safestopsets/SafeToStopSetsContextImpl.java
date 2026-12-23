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
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.cache.PartitionLossPolicy;
import org.apache.ignite.cache.affinity.AffinityFunction;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cluster.BaselineNode;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.managers.discovery.DiscoCache;
import org.apache.ignite.internal.processors.affinity.AffinityAssignment;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.cache.CacheGroupContext;
import org.apache.ignite.internal.processors.cache.CacheGroupDescriptor;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionTopology;
import org.apache.ignite.internal.processors.cluster.DiscoveryDataClusterState;
import org.apache.ignite.internal.processors.metastorage.DistributedMetaStorage;
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.apache.ignite.lang.IgniteBiPredicate;
import org.jetbrains.annotations.Nullable;

/**
 * Read-only snapshot of the cluster topology state taken on a server node.
 * <p>
 * The topology version is fixed once, in the constructor, and all subsequent reads (affinity, partition owners,
 * baseline) are executed against it.
 * <p>
 * The snapshot fails closed: a non-ready affinity or DHT topology, a non-active cluster, an unreadable graceful
 * shutdown set, a partition without a copy that holds the whole data and a cache group that the node does not start
 * all make {@link #partitionOwnersAvailable()} return {@code false} (or {@link #partitionOwners()} throw) instead of
 * producing a partial answer. {@link #notReadyReasons()} explains what exactly is not ready.
 */
public class SafeToStopSetsContextImpl implements SafeToStopSetsContext {
    /**
     * Key of the metastorage set of nodes that are already being stopped with {@code ShutdownPolicy.GRACEFUL}.
     * <p>
     * The symbolic constant of {@code IgnitionEx} is private, so the key is assembled from the public prefix
     * and the literal, exactly as the graceful shutdown itself does.
     */
    public static final String GRACEFUL_SHUTDOWN_NODES_KEY =
        DistributedMetaStorage.IGNITE_INTERNAL_KEY_PREFIX + "graceful.shutdown";

    /** Reason why a cache group without backups is excluded from the snapshot on the user's request. */
    static final String NO_BACKUP_REASON = "has no backups: every partition exists in a single copy";

    /** Reason why a cache group that exists in the cluster but is not started on the executing node is not covered. */
    static final String NOT_STARTED_HERE_REASON = "Cache group is not started on the node that runs the command, "
        + "so its partition distribution cannot be read";

    /** Reason why a cache group with a single copy of a partition blocks the configuration-only answer. */
    static final String SINGLE_COPY_REASON = "the copy count is 1, so a partition may exist in a single copy and "
        + "the configuration does not prove that a single node is safe to stop";

    /** Warning of a cache group whose partition distribution lists the affinity plan, not the actual copies. */
    static final String REBALANCE_NONE_WARNING = "rebalance: none - the cache group does not rebalance on start, "
        + "so the partition distribution lists every primary and backup, although they hold no data";

    /** Warning of a cache group whose partition distribution does not track the loss of a partition. */
    static final String LOSS_POLICY_IGNORE_WARNING = "loss-policy: ignore - the cache group does not track the loss "
        + "of a partition, so the partition distribution still looks complete after a partition is lost";

    /** Ignite instance the snapshot is taken from. */
    private final IgniteEx ignite;

    /** Topology version the snapshot was taken at. */
    private final AffinityTopologyVersion startTopVer;

    /** Server nodes of the snapshot, ordered by consistent ID. */
    private final List<ClusterNode> nodes;

    /** Baseline node IDs of the snapshot. */
    private final List<UUID> baselineNodeIds;

    /** Options of this run, ordered by key; empty when the user gave none. */
    private final Map<String, String> strategyOptions;

    /** Cache group configurations, ordered by group name. */
    private final Map<String, CacheGroupInfo> cacheGroups;

    /** Cache group contexts of the snapshot, ordered by group name. */
    private final List<CacheGroupContext> grpCtxs;

    /** Ready affinity assignment of every cache group. */
    private final Map<Integer, AffinityAssignment> affByGrpId;

    /** Size of the affinity node set of every cache group. */
    private final Map<String, Integer> affinityNodes;

    /** Smallest number of copies of a partition of every cache group. */
    private final Map<String, Integer> minCopies;

    /** Reasons why the partition affinity placement alone cannot answer, by group name. */
    private final Map<String, String> affinityPlacementBlockers;

    /** Nodes that are already being stopped gracefully and are therefore excluded from {@link #nodes}. */
    private final List<UUID> gracefulShutdownNodeIds;

    /**
     * Cache groups that were excluded from the snapshot, mapped to the exclusion reason.
     */
    private final Map<String, String> excludedCacheGroups;

    /** Cache groups whose partition distribution does not describe the actual copies, with the warning text. */
    private final Map<String, String> warnings;

    /** Whether the actual partition owners can be read. */
    private final boolean ownersAvailable;

    /** Diagnostics of the snapshot, including the reasons why it cannot be used. */
    private final List<String> reasons;

    /** Materialized partition owners, {@code null} until read. */
    private volatile List<PartitionOwners> owners;

    /** Whether {@link #partitionOwners()} was materialized in this run. */
    private volatile boolean ownersRead;

    /** Whether a fatal inconsistency was found while reading the owners. */
    private volatile boolean notReady;

    /**
     * @param ignite Ignite instance to take the snapshot from.
     */
    public SafeToStopSetsContextImpl(IgniteEx ignite) {
        this(ignite, false, Collections.emptyMap(), null);
    }

    /**
     * @param ignite Ignite instance to take the snapshot from.
     * @param noBackup Whether the cache groups that have no backups leave the snapshot: they then leave every view
     *      of it, so neither the strategies nor the verification see them.
     */
    public SafeToStopSetsContextImpl(IgniteEx ignite, boolean noBackup) {
        this(ignite, noBackup, Collections.emptyMap(), null);
    }

    /**
     * @param ignite Ignite instance to take the snapshot from.
     * @param noBackup Whether the cache groups without backups leave the snapshot: they then leave every view of
     *      it, so neither the strategies nor the verification see them.
     * @param strategyOptions Options of this run, ordered by key; empty when the user gave none. The
     *      snapshot does not interpret them, it only carries them to
     *      {@link SafeToStopSetsContext#strategyOptions()}.
     * @param strategy Strategy that declares the cache groups it does not cover, {@code null} to cover every
     *      cache group that is left after the cluster-level exclusions. The declaration is applied before the
     *      snapshot is built, so an excluded cache group is neither split nor verified.
     */
    public SafeToStopSetsContextImpl(
        IgniteEx ignite,
        boolean noBackup,
        Map<String, String> strategyOptions,
        @Nullable SafeToStopSetsStrategy strategy
    ) {
        this(ignite, collect(ignite, noBackup, strategyOptions, strategy), strategyOptions);
    }

    /**
     * @param ignite Ignite instance.
     * @param snap Collected snapshot data.
     * @param strategyOptions Options of this run, ordered by key.
     */
    private SafeToStopSetsContextImpl(IgniteEx ignite, TopologySnapshot snap, Map<String, String> strategyOptions) {
        this.ignite = ignite;
        this.startTopVer = snap.startTopVer;
        this.nodes = snap.nodes;
        this.baselineNodeIds = snap.baselineNodeIds;
        this.strategyOptions = strategyOptions.isEmpty()
            ? Collections.emptyMap()
            : Collections.unmodifiableMap(new LinkedHashMap<>(strategyOptions));
        this.cacheGroups = snap.cacheGroups;
        this.grpCtxs = snap.grpCtxs;
        this.affByGrpId = snap.affByGrpId;
        this.affinityNodes = snap.affinityNodes;
        this.minCopies = snap.minCopies;
        this.affinityPlacementBlockers = snap.affinityPlacementBlockers;
        this.gracefulShutdownNodeIds = snap.gracefulShutdownNodeIds;
        this.excludedCacheGroups = snap.excludedCacheGroups;
        this.warnings = snap.warnings;
        this.ownersAvailable = snap.ownersAvailable;
        this.reasons = new ArrayList<>(snap.reasons);
        this.notReady = !snap.ownersAvailable;
    }

    /** {@inheritDoc} */
    @Override public String topologyVersion() {
        return versionText(startTopVer);
    }

    /** {@inheritDoc} */
    @Override public String currentTopologyVersion() {
        AffinityTopologyVersion cur = ignite.context().discovery().topologyVersionEx();

        return cur == null ? null : versionText(cur);
    }

    /** {@inheritDoc} */
    @Override public List<ClusterNode> nodes() {
        return nodes;
    }

    /** {@inheritDoc} */
    @Override public List<UUID> baselineNodeIds() {
        return baselineNodeIds;
    }

    /** {@inheritDoc} */
    @Override public Map<String, String> strategyOptions() {
        return strategyOptions;
    }

    /** {@inheritDoc} */
    @Override public Map<String, CacheGroupInfo> cacheGroups() {
        return cacheGroups;
    }

    /** {@inheritDoc} */
    @Override public int affinityNodesCount(String groupName) {
        Integer size = affinityNodes.get(groupName);

        if (size == null)
            throw new IllegalArgumentException("Unknown cache group: " + groupName);

        return size;
    }

    /** {@inheritDoc} */
    @Override public int minCopiesCount(String groupName) {
        Integer size = minCopies.get(groupName);

        if (size == null)
            throw new IllegalArgumentException("Unknown cache group: " + groupName);

        return size;
    }

    /** {@inheritDoc} */
    @Override public Map<String, String> affinityPlacementBlockers() {
        return affinityPlacementBlockers;
    }

    /** {@inheritDoc} */
    @Override public boolean partitionOwnersAvailable() {
        return ownersAvailable && !notReady;
    }

    /** {@inheritDoc} */
    @Override public List<PartitionOwners> partitionOwners() {
        List<PartitionOwners> res = owners;

        if (res != null)
            return res;

        synchronized (this) {
            res = owners;

            if (res == null) {
                res = readPartitionOwners();

                owners = res;
                ownersRead = true;
            }
        }

        return res;
    }

    /** {@inheritDoc} */
    @Override public boolean ownersRead() {
        return ownersRead;
    }

    /** {@inheritDoc} */
    @Override public boolean ownershipStable() {
        if (!ownersAvailable)
            return false;

        for (CacheGroupContext grp : grpCtxs) {
            try {
                if (checkForUntrustedConfiguration(grp) != null)
                    return false;

                GridDhtPartitionTopology top = grp.topology();

                if (!top.rebalanceFinished(startTopVer) || top.hasMovingPartitions() || !top.lostPartitions().isEmpty())
                    return false;
            }
            catch (IllegalStateException e) {
                return false;
            }
        }

        return true;
    }

    /** {@inheritDoc} */
    @Override public boolean topologyStable() {
        try {
            if (!startTopVer.equals(ignite.context().discovery().topologyVersionEx()))
                return false;

            for (CacheGroupContext grp : grpCtxs) {
                GridDhtPartitionTopology top = grp.topology();

                if (!top.initialized() || top.readyTopologyVersion().compareTo(startTopVer) < 0)
                    return false;

                if (grp.affinity().lastVersion().compareTo(startTopVer) < 0)
                    return false;
            }

            return true;
        }
        catch (RuntimeException e) {
            return false;
        }
    }

    /**
     * @return Topology version the snapshot was taken at.
     */
    public AffinityTopologyVersion affinityTopologyVersion() {
        return startTopVer;
    }

    /**
     * @return IDs of the nodes that are already being stopped gracefully, therefore excluded from
     *      {@link #nodes()}; ordered by ID.
     */
    public List<UUID> gracefulShutdownNodeIds() {
        return gracefulShutdownNodeIds;
    }

    /**
     * @return Cache groups that were excluded from the snapshot, mapped to the reason why, ordered by name; empty
     *      when nothing was excluded. The answer does not cover these groups: their partitions are not read and
     *      are not part of {@link #partitionOwners()}.
     */
    Map<String, String> excludedCacheGroups() {
        return excludedCacheGroups;
    }

    /**
     * @return Cache groups whose partition distribution does not describe the actual copies, mapped to the warning
     *      text, ordered by name.
     */
    Map<String, String> warnings() {
        return warnings;
    }

    /**
     * @return Reasons why the snapshot cannot be used, with the coordinates of the affected groups; empty if the
     *      snapshot is usable.
     */
    public List<String> notReadyReasons() {
        synchronized (this) {
            return Collections.unmodifiableList(new ArrayList<>(reasons));
        }
    }

    /**
     * @return {@code True} if the snapshot cannot be used to compute safe-to-stop sets.
     */
    public boolean notReady() {
        return notReady;
    }

    /**
     * Checks that a partition copy holds the whole data of the partition: only a copy in the {@code OWNING}
     * state does. A {@code MOVING} copy is still loading, a {@code RENTING} copy is already losing its data, and
     * a lost or an evicted copy has no data at all, so none of them can replace an owner that is stopped.
     *
     * @param state Partition state on the node.
     * @return {@code True} if the copy holds the whole partition data.
     */
    static boolean completeCopy(GridDhtPartitionState state) {
        return state == GridDhtPartitionState.OWNING;
    }

    /**
     * Reads the actual owners of every partition of every cache group.
     * <p>
     * The copy set of a partition is the affinity node set for a replicated group and the actual partition
     * distribution for a partitioned one. An owner is a copy in the {@code OWNING} state, see
     * {@link #completeCopy(GridDhtPartitionState)}: a copy that is still loading or is already being cleared
     * holds a part of the data or none at all, so it is not an owner. A partition with no owner among the
     * snapshot nodes makes the snapshot unusable, and the reason names the state of every copy.
     *
     * @return Owned partitions, ordered by group name and partition number.
     */
    private List<PartitionOwners> readPartitionOwners() {
        if (!partitionOwnersAvailable())
            throw new IgniteException("Partition owners are not available: " + String.join("; ", notReadyReasons()));

        Set<UUID> srvIds = new HashSet<>();

        for (ClusterNode node : nodes)
            srvIds.add(node.id());

        List<PartitionOwners> res = new ArrayList<>();

        for (CacheGroupContext grp : grpCtxs) {
            String grpName = grp.cacheOrGroupName();

            AffinityAssignment aff = affByGrpId.get(grp.groupId());

            if (aff == null)
                throw new IgniteException("Affinity is not initialized for the cache group [cacheGroup=" + grpName + ']');

            GridDhtPartitionTopology top = grp.topology();

            List<List<ClusterNode>> assignment = aff.assignment();

            for (int p = 0; p < assignment.size(); p++) {
                List<ClusterNode> affNodes = assignment.get(p);

                List<ClusterNode> responsible = grp.isReplicated() ? affNodes : top.nodes(p, aff, affNodes);

                if (responsible == null)
                    responsible = affNodes;

                LinkedHashSet<UUID> partOwners = new LinkedHashSet<>(responsible.size());

                Map<String, GridDhtPartitionState> incomplete = null;

                for (ClusterNode node : responsible) {
                    if (node.order() > startTopVer.topologyVersion() || !srvIds.contains(node.id()))
                        continue;

                    GridDhtPartitionState state = top.partitionState(node.id(), p);

                    if (completeCopy(state)) {
                        partOwners.add(node.id());

                        continue;
                    }

                    if (incomplete == null)
                        incomplete = new LinkedHashMap<>(responsible.size());

                    incomplete.put(String.valueOf(node.consistentId()), state);
                }

                if (partOwners.isEmpty()) {
                    String reason = incomplete == null
                        ? "No owner is left after intersecting the actual owners with the snapshot nodes " +
                            "[cacheGroup=" + grpName +
                            ", part=" + p +
                            ", affinityNodes=" + affNodes.size() +
                            ", snapshotNodes=" + nodes.size() +
                            ", lostPartitions=" + top.lostPartitions() + ']'
                        : "No copy of the partition holds the whole data, so the partition has no owner " +
                            "[cacheGroup=" + grpName +
                            ", part=" + p +
                            ", affinityNodes=" + affNodes.size() +
                            ", snapshotNodes=" + nodes.size() +
                            ", lostPartitions=" + top.lostPartitions() +
                            ", copyStates=" + incomplete + ']';

                    markNotReady(reason);

                    throw new IgniteException(reason);
                }

                res.add(new PartitionOwners(grpName, p, new ArrayList<>(partOwners)));
            }
        }

        return Collections.unmodifiableList(res);
    }

    /**
     * @param reason Reason to add to the snapshot diagnostics.
     */
    private void markNotReady(String reason) {
        synchronized (this) {
            reasons.add(reason);

            notReady = true;
        }
    }

    /**
     * Collects the snapshot data. Every failure is recorded in {@link TopologySnapshot#reasons} and leaves the
     * snapshot unusable instead of throwing: the caller decides how to report the reasons.
     *
     * @param ignite Ignite instance.
     * @param noBackup Whether the cache groups without backups leave the snapshot.
     * @param strategyOptions Options of this run, passed to the strategy when it declares the cache groups it
     *      does not cover.
     * @param strategy Strategy that declares the cache groups it does not cover, {@code null} to cover every
     *      cache group.
     * @return Collected data, possibly marked as not ready.
     */
    private static TopologySnapshot collect(
        IgniteEx ignite,
        boolean noBackup,
        Map<String, String> strategyOptions,
        @Nullable SafeToStopSetsStrategy strategy
    ) {
        TopologySnapshot snap = new TopologySnapshot();

        DiscoCache disco = ignite.context().discovery().discoCache();

        AffinityTopologyVersion startTopVer = disco == null ? null : disco.version();

        if (startTopVer == null || !startTopVer.initialized()) {
            snap.reasons.add("Failed to fix the topology version: the topology is changing");

            return snap;
        }

        snap.startTopVer = startTopVer;

        try {
            if (!ignite.context().state().publicApiActiveState(true)) {
                snap.reasons.add("Cluster is not active");

                return snap;
            }
        }
        catch (RuntimeException e) {
            snap.reasons.add("Failed to check the cluster state: " + e);

            return snap;
        }

        List<UUID> killSet;

        try {
            killSet = readGracefulShutdownNodeIds(ignite);
        }
        catch (IgniteCheckedException e) {
            snap.reasons.add("Failed to read " + GRACEFUL_SHUTDOWN_NODES_KEY + ": " + e);

            return snap;
        }

        snap.gracefulShutdownNodeIds = killSet;

        DiscoveryDataClusterState clusterState = disco.state();

        boolean baselineSet = clusterState != null && clusterState.hasBaselineTopology();

        snap.baselineNodeIds = readBaselineNodeIds(disco);

        if (!baselineSet && CU.isPersistenceEnabled(ignite.configuration())) {
            snap.reasons.add("Baseline topology is not set although persistence is enabled");

            return snap;
        }

        List<ClusterNode> srvNodes = new ArrayList<>();

        for (ClusterNode node : disco.serverNodes()) {
            if (killSet.contains(node.id()))
                continue;

            if (node.order() > startTopVer.topologyVersion())
                continue;

            srvNodes.add(node);
        }

        srvNodes.sort(Comparator.comparing(node -> String.valueOf(node.consistentId())));

        snap.nodes = Collections.unmodifiableList(srvNodes);

        List<CacheGroupContext> grps = new ArrayList<>();
        Set<String> startedNames = new HashSet<>();

        for (CacheGroupContext grp : ignite.context().cache().cacheGroups()) {
            if (!grp.systemCache()) {
                grps.add(grp);
                startedNames.add(grp.cacheOrGroupName());
            }
        }

        grps.sort(Comparator.comparing(CacheGroupContext::cacheOrGroupName));

        // The loop above sees the groups this node starts. A group that another node starts has a descriptor here,
        // but no started group, so its affinity assignment and partition distribution are not readable here. The
        // snapshot fails closed instead of answering for the groups that happen to be started on this node.
        List<String> notStartedHere = groupsNotStartedHere(ignite, startedNames);

        for (String grpName : notStartedHere)
            snap.reasons.add(NOT_STARTED_HERE_REASON + " [cacheGroup=" + grpName + ']');

        // An excluded group leaves every view of the snapshot at once: first the groups without backups, then
        // the exclusions made by strategies. Each excluded group is shown in the output with the exclusion reason.
        Map<String, CacheGroupInfo> infos = new LinkedHashMap<>();
        Map<String, String> affinityPlacementBlockers = new TreeMap<>();

        for (CacheGroupContext grp : grps) {
            String grpName = grp.cacheOrGroupName();

            CacheConfiguration<?, ?> ccfg = grp.config();

            IgniteBiPredicate<ClusterNode, List<ClusterNode>> affBackupFilter = null;

            if (ccfg.getAffinity() instanceof RendezvousAffinityFunction)
                affBackupFilter = ((RendezvousAffinityFunction)ccfg.getAffinity()).getAffinityBackupFilter();

            infos.put(grpName,
                new CacheGroupInfo(grpName, ccfg.getCacheMode(), ccfg.getBackups(),
                    ccfg.getPartitionLossPolicy(), affBackupFilter));

            // Extract configuration features that prevent
            String blocker = affinityPlacementBlocker(ccfg.getAffinity());

            if (blocker != null)
                affinityPlacementBlockers.put(grpName, blocker);
        }

        Map<String, String> exclGrps = noBackup
            ? noBackupGroups(grps)
            : Collections.emptyMap();

        grps = removeExcluded(grps, exclGrps, infos, affinityPlacementBlockers);

        if (strategy != null) {
            Map<String, String> declared = SafeToStopSetsSupport.applyExclusions(strategy, strategyOptions, infos);

            if (!declared.isEmpty()) {
                exclGrps = merge(exclGrps, declared);

                grps = removeExcluded(grps, exclGrps, infos, affinityPlacementBlockers);
            }
        }

        snap.excludedCacheGroups = Collections.unmodifiableMap(new TreeMap<>(exclGrps));

        // The warnings are taken after the exclusions: a group outside the answer cannot weaken it.
        Map<String, String> warnings = new TreeMap<>();

        for (CacheGroupContext grp : grps) {
            String warning = checkForUntrustedConfiguration(grp);

            if (warning != null)
                warnings.put(grp.cacheOrGroupName(), warning);
        }

        snap.warnings = Collections.unmodifiableMap(warnings);

        Map<Integer, AffinityAssignment> affs = new HashMap<>();
        Map<String, Integer> affNodes = new LinkedHashMap<>();
        Map<String, Integer> minCopiesByGrp = new LinkedHashMap<>();

        boolean ownersAvailable = notStartedHere.isEmpty();

        for (CacheGroupContext grp : grps) {
            String grpName = grp.cacheOrGroupName();

            if (grp.persistenceEnabled() && !baselineSet) {
                snap.reasons.add("Baseline topology is not set although persistence is enabled " +
                    "[cacheGroup=" + grpName + ']');

                ownersAvailable = false;

                continue;
            }

            if (!groupReady(grp, startTopVer, snap.reasons)) {
                ownersAvailable = false;

                continue;
            }

            try {
                AffinityAssignment aff = grp.affinity().readyAffinity(startTopVer);

                affs.put(grp.groupId(), aff);
                affNodes.put(grpName, aff.nodes().size());

                int copies = minCopies(aff, killSet);

                minCopiesByGrp.put(grpName, copies);

                // A single surviving copy blocks the configuration-only answer: a singleton set is not safe for
                // such a group, and only the actual partition owners tell whether a node holds the only copy.
                if (copies <= 1)
                    affinityPlacementBlockers.putIfAbsent(grpName, SINGLE_COPY_REASON);
            }
            catch (IllegalStateException e) {
                snap.reasons.add("Affinity is not initialized for the topology version [cacheGroup=" + grpName +
                    ", startTopVer=" + startTopVer + ']');

                ownersAvailable = false;
            }
        }

        snap.cacheGroups = Collections.unmodifiableMap(infos);
        snap.grpCtxs = Collections.unmodifiableList(grps);
        snap.affByGrpId = Collections.unmodifiableMap(affs);
        snap.affinityNodes = Collections.unmodifiableMap(affNodes);
        snap.minCopies = Collections.unmodifiableMap(minCopiesByGrp);
        snap.affinityPlacementBlockers = Collections.unmodifiableMap(affinityPlacementBlockers);
        snap.ownersAvailable = ownersAvailable;

        return snap;
    }

    /**
     * Finds the cache groups that exist in the cluster but are not started on the node that takes the snapshot.
     * Every node registers the descriptor of the group, but only the nodes that match the node filter of the group
     * start it, and a node without the started group has neither the affinity assignment nor the partition
     * distribution of the group. Such a group cannot leave the answer silently, because the data it holds would be
     * missing from the answer.
     *
     * @param ignite Ignite instance the snapshot is taken from.
     * @param startedNames Names of the cache groups started on this node, without the system group.
     * @return Names of the cache groups this node does not start, ordered by name.
     */
    private static List<String> groupsNotStartedHere(IgniteEx ignite, Set<String> startedNames) {
        List<String> res = new ArrayList<>();

        for (CacheGroupDescriptor desc : ignite.context().cache().cacheGroupDescriptors().values()) {
            String grpName = desc.cacheOrGroupName();

            // The same rule as the loop over the started groups: the system group is outside the answer.
            if (!desc.sharedGroup() && CU.isSystemCache(grpName))
                continue;

            if (!startedNames.contains(grpName))
                res.add(grpName);
        }

        res.sort(Comparator.naturalOrder());

        return res;
    }

    /**
     * @param grps Cache groups of the snapshot, ordered by name.
     * @return The groups without backups mapped to the reason why they are excluded, ordered by name.
     */
    private static Map<String, String> noBackupGroups(List<CacheGroupContext> grps) {
        Map<String, String> res = new LinkedHashMap<>();

        for (CacheGroupContext grp : grps) {
            if (grp.config().getBackups() == 0)
                res.put(grp.cacheOrGroupName(), NO_BACKUP_REASON);
        }

        return res;
    }

    /**
     * Removes the excluded groups from the views of the topology snapshot: the group contexts, the group infos and the
     * configuration blockers.
     *
     * @param grps Cache groups of the topology snapshot, ordered by name.
     * @param excluded Excluded groups mapped to the reason why.
     * @param infos Group infos to narrow in place.
     * @param blockers Configuration blockers to narrow in place.
     * @return The group contexts that remain.
     */
    private static List<CacheGroupContext> removeExcluded(
        List<CacheGroupContext> grps,
        Map<String, String> excluded,
        Map<String, CacheGroupInfo> infos,
        Map<String, String> blockers
    ) {
        if (excluded.isEmpty())
            return grps;

        List<CacheGroupContext> res = new ArrayList<>(grps.size());

        for (CacheGroupContext grp : grps) {
            if (!excluded.containsKey(grp.cacheOrGroupName()))
                res.add(grp);
        }

        for (String grpName : excluded.keySet()) {
            infos.remove(grpName);
            blockers.remove(grpName);
        }

        return res;
    }

    /**
     * @param first Exclusions applied first.
     * @param second Exclusions applied second; the keys do not intersect the keys of {@code first}, because the
     *      strategy sees only the groups {@code first} left in scope.
     * @return The exclusions of both steps.
     */
    private static Map<String, String> merge(Map<String, String> first, Map<String, String> second) {
        if (first.isEmpty())
            return second;

        Map<String, String> res = new LinkedHashMap<>(first);

        res.putAll(second);

        return res;
    }

    /**
     * Checks that the DHT topology of a cache group is ready for the given topology version.
     *
     * @param grp Cache group context.
     * @param startTopVer Topology version of the snapshot.
     * @param reasons Diagnostics to append the reason to.
     * @return {@code True} if the group is ready.
     */
    private static boolean groupReady(
        CacheGroupContext grp,
        AffinityTopologyVersion startTopVer,
        List<String> reasons
    ) {
        String grpName = grp.cacheOrGroupName();

        GridDhtPartitionTopology top;

        try {
            top = grp.topology();
        }
        catch (IllegalStateException e) {
            reasons.add("DHT topology is not initialized [cacheGroup=" + grpName + ']');

            return false;
        }

        if (!top.initialized()) {
            reasons.add("DHT topology is not initialized [cacheGroup=" + grpName + ']');

            return false;
        }

        AffinityTopologyVersion rdyVer = top.readyTopologyVersion();

        if (rdyVer.compareTo(startTopVer) < 0) {
            reasons.add("DHT topology is not ready for the snapshot topology version [cacheGroup=" + grpName +
                ", readyTopVer=" + rdyVer + ", startTopVer=" + startTopVer + ']');

            return false;
        }

        return true;
    }

    /**
     * Checks the configuration of the group for the properties that make the {@code OWNING} state unreliable, i.e.
     * an owned partition is not guaranteed to hold its data on the node: a group that does not rebalance on start
     * and a group that ignores the partition loss.
     *
     * @param grp Cache group context.
     * @return The warning text, or {@code null} if the state of the group describes its actual copies.
     */
    private static String checkForUntrustedConfiguration(CacheGroupContext grp) {
        // The partitions of the affinity plan are seeded as OWNING, so a copy looks live whatever it holds.
        if (!grp.rebalanceEnabled())
            return REBALANCE_NONE_WARNING;

        // A lost partition is re-owned instead of being marked LOST, so the owner set keeps a dead copy.
        if (grp.config().getPartitionLossPolicy() == PartitionLossPolicy.IGNORE)
            return LOSS_POLICY_IGNORE_WARNING;

        return null;
    }

    /**
     * Checks the cache configuration for the features that block a configuration-only computation of the
     * safe-to-stop sets, i.e. one derived without reading the actual partition owners.
     *
     * @param aff Affinity function of the group, {@code null} for the default one.
     * @return The blocking reason, or {@code null} if the configuration alone is enough.
     */
    private static String affinityPlacementBlocker(AffinityFunction aff) {
        if (aff == null)
            return null;

        if (aff.getClass() != RendezvousAffinityFunction.class)
            return "affinity is " + aff.getClass().getName() + ", not RendezvousAffinityFunction";

        RendezvousAffinityFunction r = (RendezvousAffinityFunction)aff;

        if (!r.isExcludeNeighbors() && (r.getAffinityBackupFilter() != null || r.getBackupFilter() != null))
            return "copy filters are set without excludeNeighbors";

        return null;
    }

    /**
     * Counts the copies of the least covered partition of the group. A node from the graceful shutdown set keeps
     * its copies in the assignment until it stops, so its copies are not counted: the answer must hold after the
     * graceful shutdown completes.
     *
     * @param aff Ready affinity assignment of the group.
     * @param killSet IDs of the nodes that are already being stopped gracefully.
     * @return Smallest number of copies of a partition, at least {@code 1}.
     */
    private static int minCopies(AffinityAssignment aff, List<UUID> killSet) {
        int min = Integer.MAX_VALUE;

        for (List<ClusterNode> partNodes : aff.assignment()) {
            int copies = partNodes.size();

            for (ClusterNode node : partNodes) {
                if (killSet.contains(node.id()))
                    copies--;
            }

            if (copies < min)
                min = copies;

            if (min <= 1)
                return 1;
        }

        return min == Integer.MAX_VALUE ? 1 : min;
    }

    /**
     * @param ver Topology version.
     * @return Text of the topology version with the major and the minor parts, as the log prints them.
     */
    private static String versionText(AffinityTopologyVersion ver) {
        return "topVer=" + ver.topologyVersion() + ", minorTopVer=" + ver.minorTopologyVersion();
    }

    /**
     * @param ignite Ignite instance.
     * @return IDs of the nodes that are already being stopped gracefully, ordered by ID.
     * @throws IgniteCheckedException If the metastorage cannot be read. The value is never treated as an empty
     *      set: an unreadable set means that the copies of the stopping nodes would be counted as alive.
     */
    private static List<UUID> readGracefulShutdownNodeIds(IgniteEx ignite) throws IgniteCheckedException {
        HashSet<UUID> ids = ignite.context().distributedMetastorage().read(GRACEFUL_SHUTDOWN_NODES_KEY);

        if (ids == null)
            return Collections.emptyList();

        List<UUID> res = new ArrayList<>(ids);

        Collections.sort(res);

        return Collections.unmodifiableList(res);
    }

    /**
     * @param disco Discovery cache of the snapshot.
     * @return IDs of the baseline nodes present in the snapshot; empty if the baseline topology is not set.
     */
    private static List<UUID> readBaselineNodeIds(DiscoCache disco) {
        DiscoveryDataClusterState state = disco.state();
        List<? extends BaselineNode> baselineNodes = disco.baselineNodes();

        if (state == null || !state.hasBaselineTopology() || baselineNodes == null)
            return Collections.emptyList();

        List<UUID> res = new ArrayList<>();

        for (BaselineNode node : baselineNodes) {
            if (node instanceof ClusterNode)
                res.add(((ClusterNode)node).id());
        }

        Collections.sort(res);

        return Collections.unmodifiableList(res);
    }

    /**
     * Holder of the cluster topology state collected at fixed version.
     */
    private static class TopologySnapshot {
        /** Topology version of the snapshot. */
        private AffinityTopologyVersion startTopVer = AffinityTopologyVersion.NONE;

        /** Server nodes of the snapshot. */
        private List<ClusterNode> nodes = Collections.emptyList();

        /** Baseline node IDs of the snapshot. */
        private List<UUID> baselineNodeIds = Collections.emptyList();

        /** Cache group configurations. */
        private Map<String, CacheGroupInfo> cacheGroups = Collections.emptyMap();

        /** Cache group contexts. */
        private List<CacheGroupContext> grpCtxs = Collections.emptyList();

        /** Ready affinity assignment per cache group. */
        private Map<Integer, AffinityAssignment> affByGrpId = Collections.emptyMap();

        /** Size of the affinity node set per cache group, by group name. */
        private Map<String, Integer> affinityNodes = Collections.emptyMap();

        /** Smallest number of copies of a partition per cache group, by group name. */
        private Map<String, Integer> minCopies = Collections.emptyMap();

        /** Reasons why the partition affinity placement alone cannot answer, by cache group name. */
        private Map<String, String> affinityPlacementBlockers = Collections.emptyMap();

        /** IDs of the nodes that are already being stopped gracefully. */
        private List<UUID> gracefulShutdownNodeIds = Collections.emptyList();

        /** Cache groups excluded from the snapshot, by group name, with the exclusion reason. */
        private Map<String, String> excludedCacheGroups = Collections.emptyMap();

        /** Cache groups whose partition distribution does not describe the actual copies, with the warning text. */
        private Map<String, String> warnings = Collections.emptyMap();

        /** Whether the actual partition owners can be read. */
        private boolean ownersAvailable;

        /** Reasons why the snapshot is not usable. */
        private final List<String> reasons = new ArrayList<>();
    }
}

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
import java.util.BitSet;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.regex.Pattern;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.lang.IgniteExperimental;
import org.jetbrains.annotations.Nullable;

/**
 * The common building blocks of the safe-to-stop-sets calculation: the exclusions declared by a strategy, the
 * owner hypergraph, the greedy pass, the local search and the verification. The class has no state, its methods
 * are static, and the same snapshot always produces the same result.
 */
@IgniteExperimental
public final class SafeToStopSetsSupport {
    /** Characters of an option name: letters, digits, {@code '.'}, {@code '_'} and {@code '-'}. */
    private static final Pattern OPTION_NAME = Pattern.compile("[A-Za-z0-9._-]+");

    /** Cache group names printed for one reason when the blocking reasons are grouped. */
    private static final int GRP_NAMES_LIMIT = 5;

    /** */
    private SafeToStopSetsSupport() {
        // No instances.
    }

    /**
     * Parses the raw {@code --strategy-options} tokens into the map that the task passes to the strategy.
     * <p>
     * A token is either a name or a {@code name=value} pair.
     * <p>
     * The command treats an invalid token as a user error: the method throws {@link IllegalArgumentException},
     * and the user gets exit code 1.
     *
     * @param options Raw tokens of {@code --strategy-options} or {@code null} if the option was not given.
     * @return Name to value mapping of the options; empty when no option was given.
     * @throws IllegalArgumentException If a token is empty, has no name, has a malformed name or repeats a name
     *      given earlier.
     */
    public static Map<String, String> parseStrategyOptions(@Nullable String[] options) {
        if (options == null || options.length == 0)
            return Collections.emptyMap();

        String raw = String.join(",", options);

        Map<String, String> res = new TreeMap<>();

        for (String opt : options) {
            String token = opt == null ? "" : opt.trim();

            if (token.isEmpty()) {
                throw new IllegalArgumentException("Empty strategy option in '--strategy-options " + raw
                    + "': drop the empty element or the extra comma");
            }

            int eq = token.indexOf('=');

            String name = (eq < 0 ? token : token.substring(0, eq)).trim();
            String val = eq < 0 ? "" : token.substring(eq + 1).trim();

            if (name.isEmpty()) {
                throw new IllegalArgumentException("Strategy option has no name in '--strategy-options " + raw
                    + "': the option is 'name' or 'name=value'");
            }

            if (!OPTION_NAME.matcher(name).matches()) {
                throw new IllegalArgumentException("Invalid strategy option name [name='" + name
                    + "']: only letters, digits, '.', '_' and '-' are allowed");
            }

            if (res.containsKey(name)) {
                throw new IllegalArgumentException("Duplicate strategy option [name='" + name
                    + "']: every option must be given once");
            }

            res.put(name, val);
        }

        return Collections.unmodifiableMap(res);
    }

    /**
     * Checks that the strategy understands every option passed to it.
     *
     * @param strategy Resolved strategy.
     * @param options Options parsed from the command line.
     * @throws IllegalArgumentException If the strategy declares no option with that name.
     */
    public static void checkOptions(SafeToStopSetsStrategy strategy, Map<String, String> options) {
        if (options.isEmpty())
            return;

        Set<String> supported = strategy.supportedOptions();

        Set<String> unknown = new TreeSet<>(options.keySet());

        unknown.removeAll(supported);

        if (!unknown.isEmpty()) {
            throw new IllegalArgumentException("Option(s) " + unknown + " are not supported by strategy \""
                + strategy.name() + "\", supported: " + new TreeSet<>(supported));
        }
    }

    /**
     * Returns the cache groups that the strategy excludes, ordered as {@code cacheGroupInfos}.
     *
     * @param strategy Strategy that declares the exclusions.
     * @param options Exclusion options for the strategy.
     * @param cacheGroupInfos Configurations of the cache groups in scope of the command.
     * @return Cache group name and the reason why it is excluded, empty when the strategy excludes nothing.
     * @throws IllegalStateException If the declaration names an unknown cache group or gives no reason.
     */
    public static Map<String, String> applyExclusions(
        SafeToStopSetsStrategy strategy,
        Map<String, String> options,
        Map<String, CacheGroupInfo> cacheGroupInfos
    ) {
        Map<String, String> grpsExcludedByStrategy = strategy.excludeCacheGroups(options, cacheGroupInfos);

        if (grpsExcludedByStrategy.isEmpty())
            return Collections.emptyMap();

        for (Map.Entry<String, String> entry : grpsExcludedByStrategy.entrySet()) {
            String grpName = entry.getKey();

            if (grpName == null || !cacheGroupInfos.containsKey(grpName)) {
                throw new IllegalStateException("Strategy \"" + strategy.name() + "\" excluded an unknown cache group " +
                    "[cacheGroup=" + grpName + ", known=" + cacheGroupInfos.keySet() + ']');
            }

            if (entry.getValue() == null || entry.getValue().trim().isEmpty()) {
                throw new IllegalStateException("Strategy \"" + strategy.name() + "\" excluded a cache group " +
                    "without a reason [cacheGroup=" + grpName + ']');
            }
        }

        Map<String, String> res = new LinkedHashMap<>();

        for (String grpName : cacheGroupInfos.keySet()) {
            String reason = grpsExcludedByStrategy.get(grpName);

            if (reason != null)
                res.put(grpName, reason);
        }

        return Collections.unmodifiableMap(res);
    }

    /**
     * Builds the owner hypergraph of the topology snapshot.
     *
     * @param ctx Snapshot of the cluster state.
     * @return Hypergraph of the owner sets, edges are bit sets over {@link SafeToStopSetsContext#nodes()}.
     */
    public static PartitionOwnersHypergraph hypergraph(SafeToStopSetsContext ctx) {
        return PartitionOwnersHypergraph.of(ctx);
    }

    /**
     * The largest set size that the configuration of the snapshot guarantees to be safe: every partition keeps at
     * least one copy outside a set of this size. The value is the smallest copy count of the snapshot minus one.
     * A smallest copy count of 1 gives {@code 1} only because a set cannot be empty: such a snapshot blocks the
     * configuration path and does not treat a singleton as safe, see
     * {@link SafeToStopSetsContext#affinityPlacementBlockers()}.
     *
     * @param ctx Snapshot of the cluster state.
     * @return Maximum size of a safe-to-stop set, at least {@code 1}; {@link Integer#MAX_VALUE} means "no limit".
     */
    public static int maxSafeSetSize(SafeToStopSetsContext ctx) {
        if (ctx.cacheGroups().isEmpty())
            return Integer.MAX_VALUE;

        int smallest = Integer.MAX_VALUE;

        for (CacheGroupInfo grp : ctx.cacheGroups().values())
            smallest = Math.min(smallest, ctx.minCopiesCount(grp.name()));

        return copiesToSetSize(smallest);
    }

    /**
     * The largest set size that the configuration of the snapshot allows: the copy count of each group is bounded
     * by its affinity node count, and the value is the smallest of these counts minus one. It is never smaller
     * than {@link #maxSafeSetSize(SafeToStopSetsContext)}.
     *
     * @param ctx Snapshot of the cluster state.
     * @return Maximum size of a set, at least {@code 1}; {@link Integer#MAX_VALUE} means "no limit".
     */
    public static int maxSetSizeCeiling(SafeToStopSetsContext ctx) {
        if (ctx.cacheGroups().isEmpty())
            return Integer.MAX_VALUE;

        long smallest = Long.MAX_VALUE;

        for (CacheGroupInfo grp : ctx.cacheGroups().values()) {
            int affNodes = ctx.affinityNodesCount(grp.name());

            long copies = grp.mode() == CacheMode.REPLICATED
                ? affNodes
                : Math.min((long)grp.backups() + 1L, affNodes);

            smallest = Math.min(smallest, copies);
        }

        return copiesToSetSize((int)smallest);
    }

    /**
     * @param copies Number of copies of a partition, at least {@code 1}.
     * @return Maximum size of a set where every partition keeps a copy outside it.
     */
    private static int copiesToSetSize(int copies) {
        return Math.max(1, copies - 1);
    }

    /**
     * Splits the nodes into sets of at most {@code maxSetSize} nodes, such that no set of more than one node
     * holds a whole edge of {@code hg}: no such set contains all owners of a partition. A node that is the only
     * owner of a partition is alone in its set.
     *
     * @param hg Owner hypergraph.
     * @param nodes Nodes to split.
     * @param maxSetSize Maximum size of a set, at least {@code 1}; sets are never larger.
     * @return Partition of the given nodes into sets, each of size no more than {@code maxSetSize}; every set
     *      of more than one node is safe.
     * @throws IllegalArgumentException If {@code maxSetSize} is less than {@code 1}.
     * @throws IllegalStateException If a node from the given list is not in {@code hg}.
     */
    public static List<List<UUID>> greedy(
        PartitionOwnersHypergraph hg,
        List<ClusterNode> nodes,
        int maxSetSize
    ) {
        if (maxSetSize < 1)
            throw new IllegalArgumentException("maxSetSize must be >= 1, got " + maxSetSize);

        List<BitSet> requireds = new ArrayList<>();
        List<List<Integer>> grps = new ArrayList<>();
        List<BitSet> grpBits = new ArrayList<>();
        BitSet closed = new BitSet();

        for (ClusterNode node : nodes) {
            int idx = hg.indexOf(node.id());

            requireds.clear();

            boolean alone = false;

            for (BitSet edge : hg.edges()) {
                if (!edge.get(idx))
                    continue;

                BitSet required = (BitSet)edge.clone();

                required.clear(idx);
                requireds.add(required);

                alone |= required.isEmpty();
            }

            int best = -1;
            int bestSize = Integer.MAX_VALUE;

            for (int i = 0; i < grps.size(); i++) {
                if (closed.get(i) || grpBits.get(i).cardinality() >= maxSetSize)
                    continue;

                if (conflicts(requireds, grpBits.get(i)))
                    continue;

                if (grpBits.get(i).cardinality() < bestSize) {
                    bestSize = grpBits.get(i).cardinality();
                    best = i;
                }
            }

            if (best >= 0) {
                grpBits.get(best).set(idx);
            }
            else {
                BitSet bits = new BitSet(hg.nodes().size());

                bits.set(idx);
                grpBits.add(bits);
                grps.add(new ArrayList<>());

                if (alone)
                    closed.set(grps.size() - 1);
            }

            grps.get(best >= 0 ? best : grps.size() - 1).add(idx);
        }

        List<List<UUID>> res = new ArrayList<>(grps.size());

        for (List<Integer> grp : grps) {
            List<UUID> ids = new ArrayList<>(grp.size());

            for (int idx : grp)
                ids.add(hg.nodes().get(idx).id());

            res.add(ids);
        }

        return res;
    }

    /**
     * Verifies a candidate split against the snapshot. Splits produced by strategies are subject to verification too.
     * <p>
     * The split must cover the snapshot nodes exactly: no set is empty, every snapshot node is in exactly one
     * set, and no node outside the snapshot is present. When the actual partition owners were read, the split
     * must also be safe: no set of more than one node may contain every owner of a partition. An accepted split
     * then rests on the actual partition distribution.
     * <p>
     * Otherwise the split follows from the configuration only and the owners are not read. The check then uses
     * the copy bound: no cache group may need the actual partition owners to count its copies or to tell whether
     * a single node is safe, the partition distribution must be final, and every set must fit into
     * {@link #maxSafeSetSize(SafeToStopSetsContext)}.
     * An accepted split is safe by construction, not verified against the actual owners. A split that fails any
     * of these conditions is rejected, and no split is accepted when the partition owners are not available or
     * the topology changed during the verification.
     *
     * @param nodeSets Candidate split of the snapshot nodes: a set of more than one node is a stop candidate; a
     *      singleton is not a stop candidate and the data safety level does not check it. A node that is the only
     *      owner of a partition stays alone in an accepted split and is reported by
     *      {@link #soleOwnerNodeIds(SafeToStopSetsContext)}.
     * @param ctx Snapshot of the cluster state.
     * @return Verification result; {@link SafeToStopSetsVerification#failed()} is {@code true} when the command must
     *      fail instead of printing the sets. The outcome names and the reason why a split was refused are described
     *      in {@link SafeToStopSetsVerification}.
     */
    public static SafeToStopSetsVerification verify(List<List<UUID>> nodeSets, SafeToStopSetsContext ctx) {
        if (!ctx.partitionOwnersAvailable()) {
            return new SafeToStopSetsVerification(
                SafeToStopSetsVerification.Outcome.NOT_READY,
                Collections.singletonList(
                    "The partition owners are not available: the cluster topology or the affinity is not "
                        + "ready, or a partition has no copy that holds the whole data, no answer can be formed"),
                Collections.emptyList());
        }

        if (!ctx.topologyStable()) {
            return new SafeToStopSetsVerification(
                SafeToStopSetsVerification.Outcome.UNSTABLE,
                Collections.singletonList(
                    "The topology changed between the snapshot (" + ctx.topologyVersion()
                        + ") and the verification (" + ctx.currentTopologyVersion()
                        + "), run the command again when the topology is stable"),
                Collections.emptyList());
        }

        Map<UUID, String> nodeNames = nodeNames(ctx);

        List<String> violations = splitIntegrityViolations(nodeSets, ctx, nodeNames);

        if (!violations.isEmpty()) {
            return new SafeToStopSetsVerification(
                SafeToStopSetsVerification.Outcome.SPLIT_REJECTED,
                violations,
                Collections.emptyList());
        }

        if (!ctx.ownersRead()) {
            Map<String, String> blockers = ctx.affinityPlacementBlockers();

            if (blockers.isEmpty() && ctx.ownershipStable()) {
                List<String> oversized = oversizedSets(nodeSets, maxSafeSetSize(ctx), nodeNames);

                if (oversized.isEmpty()) {
                    return new SafeToStopSetsVerification(
                        SafeToStopSetsVerification.Outcome.AFFINITY_PLACEMENT,
                        Collections.emptyList(),
                        Collections.singletonList(
                            "The actual partition distribution was not read from the cluster: the answer is "
                                + "derived from the configuration only (rendezvous affinity without filters in "
                                + "effect, the partition distribution is final, every safe-to-stop "
                                + "set within the safe size bound)"));
                }

                return new SafeToStopSetsVerification(
                    SafeToStopSetsVerification.Outcome.SPLIT_REJECTED,
                    oversized,
                    Collections.emptyList());
            }

            List<String> reasons = new ArrayList<>(affinityPlacementReasons(blockers));

            if (!ctx.ownershipStable()) {
                reasons.add("The partition distribution is not final: rebalance is off or not finished, "
                    + "a partition is moving or lost, or the loss policy is IGNORE");
            }

            return new SafeToStopSetsVerification(
                SafeToStopSetsVerification.Outcome.SPLIT_REJECTED,
                reasons,
                Collections.emptyList());
        }

        violations = dataSafetyViolations(nodeSets, ctx, nodeNames);

        if (!violations.isEmpty()) {
            return new SafeToStopSetsVerification(
                SafeToStopSetsVerification.Outcome.SPLIT_REJECTED,
                violations,
                Collections.emptyList());
        }

        return new SafeToStopSetsVerification(
            SafeToStopSetsVerification.Outcome.OWNERSHIP,
            Collections.emptyList(),
            Collections.emptyList());
    }

    /**
     * Returns the blocking reasons of the snapshot as text: one line per blocking cache group when there are no
     * more than {@link #GRP_NAMES_LIMIT} of them, otherwise one line per distinct reason with the group count and
     * the first {@link #GRP_NAMES_LIMIT} group names. The lines keep the same order for the same snapshot.
     *
     * @param blockers Cache group name to reason mapping of the snapshot.
     * @return One line per blocking cache group, or one line per distinct reason if there are many of them.
     */
    public static List<String> affinityPlacementReasons(Map<String, String> blockers) {
        List<String> res = new ArrayList<>();

        if (blockers.size() <= GRP_NAMES_LIMIT) {
            for (Map.Entry<String, String> blocker : blockers.entrySet())
                res.add("Cache group [" + blocker.getKey() + "]: " + blocker.getValue());

            return res;
        }

        // The reasons keep the order of the first cache group that has them, and that order is the sorted order
        // of the groups, so the lines of the same snapshot are always the same.
        Map<String, List<String>> grpsByReason = new LinkedHashMap<>();

        for (Map.Entry<String, String> blocker : blockers.entrySet()) {
            String reason = blocker.getValue();

            List<String> grps = grpsByReason.get(reason);

            if (grps == null) {
                grps = new ArrayList<>();

                grpsByReason.put(reason, grps);
            }

            grps.add(blocker.getKey());
        }

        for (Map.Entry<String, List<String>> entry : grpsByReason.entrySet()) {
            List<String> grps = entry.getValue();

            StringBuilder line = new StringBuilder(entry.getKey())
                .append(" (")
                .append(grps.size())
                .append(grps.size() == 1 ? " cache group): " : " cache groups): ");

            for (int i = 0; i < Math.min(grps.size(), GRP_NAMES_LIMIT); i++) {
                if (i > 0)
                    line.append(", ");

                line.append(grps.get(i));
            }

            if (grps.size() > GRP_NAMES_LIMIT)
                line.append(" and ").append(grps.size() - GRP_NAMES_LIMIT).append(" more");

            res.add(line.toString());
        }

        return res;
    }

    /**
     * Checks a split based on the affinity placement against the largest set size the configuration guarantees.
     *
     * @param nodeSets Candidate split of the snapshot nodes, already verified for the split integrity.
     * @param maxSetSize The largest set size the configuration guarantees.
     * @param nodeNames Node id to consistent ID mapping of the snapshot.
     * @return Empty when every set fits the bound, otherwise one reason per set that exceeds it.
     */
    private static List<String> oversizedSets(
        List<List<UUID>> nodeSets,
        int maxSetSize,
        Map<UUID, String> nodeNames
    ) {
        if (maxSetSize == Integer.MAX_VALUE)
            return Collections.emptyList();

        List<String> res = new ArrayList<>();

        for (int i = 0; i < nodeSets.size(); i++) {
            List<UUID> nodeSet = nodeSets.get(i);
            int size = nodeSet.size();

            if (size > maxSetSize)
                res.add("Set #" + i + " " + nodesAsText(nodeSet, nodeNames) + " of size " + size
                    + " is not allowed without reading the owners: the limit of the affinity placement "
                    + "answer is " + maxSetSize + (maxSetSize == 1 ? " node per set" : " nodes per set"));
        }

        return res;
    }

    /**
     * The split integrity level: the list of sets must be a partition of the snapshot nodes — every snapshot node
     * in exactly one set, no empty sets, no unknown nodes.
     */
    private static List<String> splitIntegrityViolations(
        List<List<UUID>> nodeSets,
        SafeToStopSetsContext ctx,
        Map<UUID, String> nodeNames
    ) {
        List<String> res = new ArrayList<>();
        Set<UUID> snapshot = new HashSet<>();

        for (ClusterNode node : ctx.nodes())
            snapshot.add(node.id());

        Set<UUID> seen = new HashSet<>();

        for (int i = 0; i < nodeSets.size(); i++) {
            List<UUID> nodeSet = nodeSets.get(i);

            if (nodeSet.isEmpty()) {
                res.add("Set #" + i + " is empty");

                continue;
            }

            for (UUID node : nodeSet) {
                if (!seen.add(node))
                    res.add("Node [" + nodeAsText(node, nodeNames) + "] belongs to more than one set");

                // The node is not in the snapshot, so it has no consistent ID to print.
                if (!snapshot.contains(node))
                    res.add("Set #" + i + " contains a node outside the snapshot: node id [" + node + "]");
            }
        }

        for (ClusterNode node : ctx.nodes()) {
            if (!seen.contains(node.id()))
                res.add("Node [" + nodeAsText(node.id(), nodeNames) + "] is not in any set");
        }

        return res;
    }

    /**
     * The data safety level: no set of more than one node may contain every owner of a partition. A singleton is
     * not a stop candidate and is not checked: the node that is the only owner of a partition stays alone in an
     * accepted split and is reported by {@link #soleOwnerNodeIds(SafeToStopSetsContext)}. A set that breaks the
     * level gets one reason, which names the cache groups whose partitions it covers completely and the number of
     * such partitions in each group.
     */
    private static List<String> dataSafetyViolations(
        List<List<UUID>> nodeSets,
        SafeToStopSetsContext ctx,
        Map<UUID, String> nodeNames
    ) {
        // Set index to cache group name to number of partitions whose owners the set contains completely.
        Map<Integer, Map<String, Integer>> grpsBySet = new TreeMap<>();

        for (PartitionOwners owners : ctx.partitionOwners()) {
            List<UUID> ownerIds = owners.nodeIds();

            for (int i = 0; i < nodeSets.size(); i++) {
                List<UUID> nodeSet = nodeSets.get(i);

                if (nodeSet.size() > 1 && nodeSet.size() >= ownerIds.size() && nodeSet.containsAll(ownerIds)) {
                    grpsBySet.computeIfAbsent(i, idx -> new TreeMap<>())
                        .merge(owners.cacheGroupName(), 1, Integer::sum);

                    break;
                }
            }
        }

        List<String> res = new ArrayList<>(grpsBySet.size());

        for (Map.Entry<Integer, Map<String, Integer>> entry : grpsBySet.entrySet()) {
            int setIdx = entry.getKey();

            List<Map.Entry<String, Integer>> grps = new ArrayList<>(entry.getValue().entrySet());

            grps.sort((one, other) -> {
                int cmp = Integer.compare(other.getValue(), one.getValue());

                return cmp != 0 ? cmp : one.getKey().compareTo(other.getKey());
            });

            StringBuilder line = new StringBuilder("Set #")
                .append(setIdx)
                .append(' ')
                .append(nodesAsText(nodeSets.get(setIdx), nodeNames))
                .append(" fully contains all owners of partitions of the following ")
                .append(grps.size() == 1 ? "cache group: " : "cache groups: ");

            for (int i = 0; i < Math.min(grps.size(), GRP_NAMES_LIMIT); i++) {
                if (i > 0)
                    line.append(", ");

                Map.Entry<String, Integer> grp = grps.get(i);

                line.append(grp.getKey()).append(" (").append(grp.getValue());

                // The word "partition" is printed for the first group only, the rest show the number alone.
                if (i == 0)
                    line.append(grp.getValue() == 1 ? " partition)" : " partitions)");
                else
                    line.append(')');
            }

            if (grps.size() > GRP_NAMES_LIMIT)
                line.append(" and ").append(grps.size() - GRP_NAMES_LIMIT).append(" more");

            res.add(line.toString());
        }

        return res;
    }

    /**
     * Maps the id of every snapshot node to its consistent ID.
     *
     * @param ctx Snapshot of the cluster state.
     * @return Node id to consistent ID mapping of the snapshot.
     */
    private static Map<UUID, String> nodeNames(SafeToStopSetsContext ctx) {
        Map<UUID, String> res = new HashMap<>();

        for (ClusterNode node : ctx.nodes())
            res.put(node.id(), String.valueOf(node.consistentId()));

        return res;
    }

    /**
     * @param nodeId Node id from the snapshot.
     * @param nodeNames Node id to consistent ID mapping of the snapshot.
     * @return Consistent ID of the node, or the node id when the node is not in the snapshot.
     */
    private static String nodeAsText(UUID nodeId, Map<UUID, String> nodeNames) {
        String name = nodeNames.get(nodeId);

        return name != null ? name : nodeId.toString();
    }

    /**
     * @param nodeIds Nodes of one set.
     * @param nodeNames Node id to consistent ID mapping of the snapshot.
     * @return Consistent IDs of the nodes in the order of the set, in square brackets.
     */
    private static String nodesAsText(List<UUID> nodeIds, Map<UUID, String> nodeNames) {
        List<String> ids = new ArrayList<>(nodeIds.size());

        for (UUID nodeId : nodeIds)
            ids.add(nodeAsText(nodeId, nodeNames));

        return "[" + String.join(", ", ids) + "]";
    }

    /**
     * Merges singleton sets of a safe split into the other sets where the result stays safe. The result holds the
     * same nodes as the input split, and no set becomes larger than {@code maxSetSize}.
     *
     * @param grps Initial split (typically from {@link #greedy}), all sets safe.
     * @param hg Owner hypergraph.
     * @param maxSetSize Maximum set size, at least {@code 1}.
     * @return Split with fewer singletons, or the input itself when no move is possible; all sets remain safe.
     */
    public static List<List<UUID>> improve(
        List<List<UUID>> grps,
        PartitionOwnersHypergraph hg,
        int maxSetSize
    ) {
        int n = hg.nodes().size();
        int maxIterations = 10 * n * n;
        int iterations = 0;

        List<BitSet> bits = new ArrayList<>(grps.size());

        for (List<UUID> grp : grps) {
            BitSet b = new BitSet(n);

            for (UUID id : grp)
                b.set(hg.indexOf(id));

            bits.add(b);
        }

        boolean improved;

        do {
            improved = false;

            for (int si = 0; si < bits.size(); si++) {
                if (iterations >= maxIterations)
                    break;

                BitSet singleton = bits.get(si);

                if (singleton.cardinality() != 1)
                    continue;

                int v = singleton.nextSetBit(0);

                // Direct merge: try each set (smallest first, then by index)
                int bestDirect = -1;
                int bestDirectSize = Integer.MAX_VALUE;

                for (int gi = 0; gi < bits.size(); gi++) {
                    if (gi == si)
                        continue;

                    BitSet target = bits.get(gi);

                    if (target.cardinality() >= maxSetSize)
                        continue;

                    BitSet candidate = (BitSet)target.clone();
                    candidate.set(v);

                    if (hg.violations(candidate) == 0 && target.cardinality() < bestDirectSize) {
                        bestDirectSize = target.cardinality();
                        bestDirect = gi;
                    }
                }

                if (bestDirect >= 0) {
                    bits.get(bestDirect).set(v);
                    bits.remove(si);
                    improved = true;
                    break;
                }

                // Swap-merge: v goes to g (replacing u), u must fit in another set
                boolean swapped = false;

                for (int gi = 0; gi < bits.size() && !swapped; gi++) {
                    if (gi == si)
                        continue;

                    BitSet target = bits.get(gi);

                    if (target.cardinality() == 1)
                        continue;

                    for (int u = target.nextSetBit(0); u >= 0; u = target.nextSetBit(u + 1)) {
                        if (iterations >= maxIterations)
                            break;

                        iterations++;

                        BitSet newTarget = (BitSet)target.clone();
                        newTarget.clear(u);
                        newTarget.set(v);

                        if (hg.violations(newTarget) != 0)
                            continue;

                        // u is now a singleton: check it is safe alone (no size-1 edge at u)
                        BitSet uAlone = new BitSet(n);
                        uAlone.set(u);

                        if (hg.violations(uAlone) != 0)
                            continue;

                        // Try to merge u into another set
                        int mergeTo = -1;
                        int mergeToSize = Integer.MAX_VALUE;

                        for (int mi = 0; mi < bits.size(); mi++) {
                            if (mi == gi || mi == si)
                                continue;

                            BitSet other = bits.get(mi);

                            if (other.cardinality() >= maxSetSize)
                                continue;

                            BitSet cand = (BitSet)other.clone();
                            cand.set(u);

                            if (hg.violations(cand) == 0 && other.cardinality() < mergeToSize) {
                                mergeToSize = other.cardinality();
                                mergeTo = mi;
                            }
                        }

                        if (mergeTo >= 0) {
                            bits.set(gi, newTarget);
                            bits.get(mergeTo).set(u);
                            bits.remove(si);
                            improved = true;
                            swapped = true;
                            break;
                        }
                    }
                }
            }
        } while (improved && iterations < maxIterations);

        List<List<UUID>> res = new ArrayList<>(bits.size());

        for (BitSet b : bits) {
            List<UUID> ids = new ArrayList<>(b.cardinality());

            for (int i = 0; i < n; i++) {
                if (b.get(i))
                    ids.add(hg.nodes().get(i).id());
            }

            res.add(ids);
        }

        return res;
    }

    /**
     * Tells whether adding the node to the set would make the set contain a whole edge.
     *
     * @param requireds Edges that contain the node, each without the node itself; an empty one is an edge made of
     *      the node alone, which no set can contain.
     * @param grp The set, as a bit set over the hypergraph nodes.
     * @return {@code true} if the node cannot join the set.
     */
    private static boolean conflicts(List<BitSet> requireds, BitSet grp) {
        for (BitSet required : requireds) {
            BitSet rest = (BitSet)required.clone();

            rest.andNot(grp);

            if (rest.isEmpty())
                return true;
        }

        return false;
    }

    /**
     * Returns the nodes that are the only owner of a partition: stopping such a node loses the partition, so the
     * node cannot be stopped at all. A node that is not in the list can be stopped alone, because no partition
     * keeps its only copy on that node.
     * <p>
     * The list is built from the partition owners only when they were already read in this run: the method never
     * reads the owners itself. A printed affinity placement answer always holds a set of more than one node, so
     * every partition of that answer has at least three copies and the empty list is correct.
     *
     * @param ctx Snapshot of the cluster state.
     * @return Node IDs that are the only owner of a partition, in snapshot node order; empty when the partition
     *      owners were not read or no partition has a single owner.
     */
    public static List<UUID> soleOwnerNodeIds(SafeToStopSetsContext ctx) {
        if (!ctx.ownersRead())
            return Collections.emptyList();

        Set<UUID> soleOwners = new HashSet<>();

        for (PartitionOwners owners : ctx.partitionOwners()) {
            List<UUID> nodeIds = owners.nodeIds();

            if (nodeIds.size() == 1)
                soleOwners.add(nodeIds.get(0));
        }

        if (soleOwners.isEmpty())
            return Collections.emptyList();

        List<UUID> res = new ArrayList<>(soleOwners.size());

        for (ClusterNode node : ctx.nodes()) {
            if (soleOwners.contains(node.id()))
                res.add(node.id());
        }

        return res;
    }

    /**
     * @param nodes Snapshot nodes, ordered by consistent ID.
     * @return A singleton set per snapshot node: no two nodes may be stopped together.
     */
    public static List<List<UUID>> singletons(List<ClusterNode> nodes) {
        List<List<UUID>> res = new ArrayList<>(nodes.size());

        for (ClusterNode node : nodes)
            res.add(Collections.singletonList(node.id()));

        return res;
    }
}

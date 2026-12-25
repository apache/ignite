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
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Consumer;
import org.apache.ignite.IgniteException;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.internal.management.api.CommandUtils;
import org.apache.ignite.internal.management.api.ComputeCommand;
import org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTaskResult.NodeInfo;
import org.apache.ignite.lang.IgniteExperimental;

/**
 * Command that prints the safe-to-stop sets: the server nodes of one set can be stopped together
 * without losing data.
 * <p>
 * The command is read-only and advisory: cluster, baseline and cache state are never changed.
 * <p>
 * The computation is mapped to a single node — the coordinator, the server node with the lowest
 * {@link ClusterNode#order()}: it is the first to observe topology changes (it drives the exchange),
 * so a single repeated topology version check on that node is sufficient for the answer to be valid.
 */
@IgniteExperimental
public class SafeToStopSetsCommand implements ComputeCommand<SafeToStopSetsCommandArg, SafeToStopSetsTaskResult> {
    /** {@inheritDoc} */
    @Override public String description() {
        return "Print the sets of server nodes that can be stopped together without data loss";
    }

    /** {@inheritDoc} */
    @Override public Class<SafeToStopSetsCommandArg> argClass() {
        return SafeToStopSetsCommandArg.class;
    }

    /** {@inheritDoc} */
    @Override public Class<SafeToStopSetsTask> taskClass() {
        return SafeToStopSetsTask.class;
    }

    /** {@inheritDoc} */
    @Override public Collection<ClusterNode> nodes(Collection<ClusterNode> nodes, SafeToStopSetsCommandArg arg) {
        Collection<ClusterNode> coordinator = CommandUtils.coordinatorOrNull(nodes);

        // A topology without server nodes is the state of the cluster, not a usage error: the default node
        // (the local node) would run the computation on a client, where no partition owner is visible.
        if (coordinator == null)
            throw new IgniteException("The command requires at least one server node in the topology");

        return coordinator;
    }

    /** {@inheritDoc} */
    @Override public void printResult(SafeToStopSetsCommandArg arg, SafeToStopSetsTaskResult res, Consumer<String> printer) {
        printer.accept("Topology version: " + res.topVer());
        printer.accept("Strategy: " + res.strategyName() + " [class=" + res.strategyClass() + "]");

        if (SafeToStopSetsVerification.Outcome.OWNERSHIP.name().equals(res.outcome()))
            printer.accept("Verified: actual partition owners");
        else
            printer.accept("Verified: partition affinity placement");

        if (!res.warnings().isEmpty()) {
            printer.accept("Partition distribution warnings:");

            for (Map.Entry<String, String> e : new TreeMap<>(res.warnings()).entrySet())
                printer.accept(CommandUtils.INDENT + e.getKey() + " - " + e.getValue());
        }

        if (!res.excludedCacheGroups().isEmpty()) {
            printer.accept("Excluded caches or cache groups:");

            for (Map.Entry<String, String> e : new TreeMap<>(res.excludedCacheGroups()).entrySet())
                printer.accept(CommandUtils.INDENT + e.getKey() + " - " + e.getValue());
        }

        Map<UUID, String> consistentId = new HashMap<>();

        for (NodeInfo node : res.nodes())
            consistentId.put(node.id(), node.consistentId());

        List<List<UUID>> grps = new ArrayList<>(res.safeToStopSets());

        grps.sort(Comparator.comparing(grp -> consistentId.get(grp.get(0))));

        Set<UUID> soleOwners = new HashSet<>(res.soleOwnerNodeIds());

        List<String> grpLines = new ArrayList<>();
        List<String> unsafeNodes = new ArrayList<>();

        for (List<UUID> grp : grps) {
            // A node that is the only owner of a partition loses that partition when it stops: the node
            // is not a stop candidate and is printed in the separate block.
            if (grp.size() == 1 && soleOwners.contains(grp.get(0))) {
                unsafeNodes.add(consistentId.get(grp.get(0)));

                continue;
            }

            List<String> ids = new ArrayList<>(grp.size());

            for (UUID id : grp)
                ids.add(consistentId.get(id));

            grpLines.add(CommandUtils.INDENT + "[" + (grpLines.size() + 1) + "] " + String.join(", ", ids));
        }

        if (!grpLines.isEmpty()) {
            printer.accept("Safe-to-stop sets (stop the nodes of one set at a time):");
            grpLines.forEach(printer);
        }

        if (!unsafeNodes.isEmpty()) {
            printer.accept("Nodes that cannot be stopped without data loss:");
            unsafeNodes.forEach(id -> printer.accept(CommandUtils.INDENT + id));
        }

        if (!res.gracefulShutdownNodeIds().isEmpty()) {
            printer.accept("Nodes being stopped gracefully (excluded from the computation):");

            for (UUID id : res.gracefulShutdownNodeIds())
                printer.accept(CommandUtils.INDENT + id);
        }
    }
}

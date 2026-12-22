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
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.ignite.IgniteException;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.compute.ComputeJobResult;
import org.apache.ignite.internal.management.api.CommandUtils;
import org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTaskResult.NodeInfo;
import org.apache.ignite.internal.processors.task.GridInternal;
import org.apache.ignite.internal.util.typedef.F;
import org.apache.ignite.internal.util.typedef.internal.S;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.internal.visor.VisorJob;
import org.apache.ignite.internal.visor.VisorMultiNodeTask;
import org.apache.ignite.plugin.security.SecurityPermissionSet;
import org.jetbrains.annotations.Nullable;

import static org.apache.ignite.plugin.security.SecurityPermissionSetBuilder.NO_PERMISSIONS;

/**
 * Task that computes the safe-to-stop sets on the coordinator node.
 * <p>
 * The job is mapped to a single node — the coordinator, selected by the command: it is the first to observe
 * topology changes, so a repeated topology version check on that node is sufficient for the answer to be
 * valid. The pipeline of a job: the options of the command line are parsed and checked against the strategy,
 * the strategy declares the cache groups its answer does not cover, a read-only cluster snapshot is taken
 * without those groups, the sets are computed and the result is always verified against the snapshot by
 * {@link SafeToStopSetsSupport}. A failed verification or a snapshot that is not usable fails the job: no
 * partial answer is ever transferred to the client.
 */
@GridInternal
public class SafeToStopSetsTask
    extends VisorMultiNodeTask<SafeToStopSetsCommandArg, SafeToStopSetsTaskResult, SafeToStopSetsTaskResult> {
    /** */
    private static final long serialVersionUID = 0L;

    /** {@inheritDoc} */
    @Override protected VisorJob<SafeToStopSetsCommandArg, SafeToStopSetsTaskResult> job(SafeToStopSetsCommandArg arg) {
        return new SafeToStopSetsJob(arg, debug);
    }

    /** {@inheritDoc} */
    @Nullable @Override protected SafeToStopSetsTaskResult reduce0(List<ComputeJobResult> results) throws IgniteException {
        if (results.isEmpty())
            throw new IgniteException("Empty job results");

        ComputeJobResult res = results.get(0);

        if (res.getException() != null)
            throw res.getException();

        SafeToStopSetsTaskResult data = res.getData();

        if (data == null)
            throw new IgniteException("Empty result from node [nodeId=" + res.getNode().id() + ']');

        return data;
    }

    /**
     * @param node Server node.
     * @return Node identity to transfer to the client.
     */
    private static NodeInfo nodeInfo(ClusterNode node) {
        return new NodeInfo(
            node.id(),
            String.valueOf(node.consistentId()),
            nodeHost(node)
        );
    }

    /**
     * @param node Server node.
     * @return Host of the node, {@code null} if the node reports neither host names nor addresses.
     */
    @Nullable private static String nodeHost(ClusterNode node) {
        Collection<String> hosts = node.hostNames();

        if (F.isEmpty(hosts))
            hosts = node.addresses();

        return F.isEmpty(hosts) ? null : hosts.stream().sorted().findFirst().orElse(null);
    }

    /**
     * Internal error for a verification that does not accept the answer of the strategy: the message names the
     * strategy, then prints the reasons one per line, and then the advice that follows from the outcome. The advice
     * is added here and not to {@link SafeToStopSetsVerification#violations()}, because that list is the data of
     * the verification: a caller that prints the reasons itself must not receive a sentence addressed to the
     * operator.
     *
     * @param strategy Strategy that produced the answer.
     * @param verification Failed verification.
     * @return The internal error, exit code 4.
     */
    static IgniteException verificationFailed(
        SafeToStopSetsStrategy strategy,
        SafeToStopSetsVerification verification
    ) {
        StringBuilder msg = new StringBuilder(verificationHeadline(strategy, verification.outcome()))
            .append(U.nl())
            .append("Reasons:");

        for (String reason : verification.violations())
            msg.append(U.nl()).append(CommandUtils.INDENT).append("- ").append(reason);

        // The reasons of a failed cluster check tell the operator to retry and do not blame the strategy,
        // so the advice of a rejected split must not follow them.
        if (verification.outcome() == SafeToStopSetsVerification.Outcome.SPLIT_REJECTED) {
            msg.append(U.nl())
                .append(U.nl())
                .append("The error is in the logic of the strategy, not in the command options.");
        }

        return new IgniteException(msg.toString());
    }

    /**
     * @param strategy Strategy that produced the answer.
     * @param outcome Outcome of the failed verification.
     * @return First line of the error: what happened to the answer of the strategy.
     */
    private static String verificationHeadline(SafeToStopSetsStrategy strategy, SafeToStopSetsVerification.Outcome outcome) {
        switch (outcome) {
            case SPLIT_REJECTED:
                return "The split computed by strategy \"" + strategy.name() + "\" was rejected.";

            case UNSTABLE:
                return "The answer of strategy \"" + strategy.name() + "\" is no longer valid.";

            case NOT_READY:
                return "The answer of strategy \"" + strategy.name() + "\" cannot be verified: the partition owners "
                    + "are not available.";

            default:
                throw new IllegalStateException("Unexpected outcome of a failed verification: " + outcome);
        }
    }

    /** */
    private static class SafeToStopSetsJob extends VisorJob<SafeToStopSetsCommandArg, SafeToStopSetsTaskResult> {
        /** */
        private static final long serialVersionUID = 0L;

        /**
         * @param arg Task argument.
         * @param debug Debug flag.
         */
        private SafeToStopSetsJob(SafeToStopSetsCommandArg arg, boolean debug) {
            super(arg, debug);
        }

        /** {@inheritDoc} */
        @Override protected SafeToStopSetsTaskResult run(SafeToStopSetsCommandArg arg) {
            // The syntax of the options and their names are user errors of the command line: both are
            // reported before the cluster is read, whatever the state of the cluster is.
            Map<String, String> opts = SafeToStopSetsSupport.parseStrategyOptions(arg.strategyOptions());

            SafeToStopSetsStrategy strategy = StrategyLoader.resolve(arg.strategy());

            SafeToStopSetsSupport.checkOptions(strategy, opts);

            SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl(ignite, arg.noBackup(), opts, strategy);

            if (!ctx.partitionOwnersAvailable())
                throw notReady(ctx);

            if (ctx.cacheGroups().isEmpty() && !ctx.excludedCacheGroups().isEmpty())
                throw nothingToCompute(ctx);

            List<List<UUID>> grps;

            try {
                grps = strategy.split(ctx);
            }
            catch (RuntimeException e) {
                // Reading the owners may reveal a partition that has no owner left (H(p) = ∅). That is the
                // snapshot being not ready, not a computation error: it is already recorded in the reasons.
                if (ctx.notReady())
                    throw notReady(ctx);

                throw e;
            }

            SafeToStopSetsVerification verification = SafeToStopSetsSupport.verify(grps, ctx);

            // A failed verification is never a usage error of the user: the command must not claim the arguments
            // are wrong and must report an unexpected error instead.
            if (verification.failed())
                throw SafeToStopSetsTask.verificationFailed(strategy, verification);

            if (grps.stream().noneMatch(grp -> grp.size() > 1))
                throw noSafeSet(ctx);

            List<NodeInfo> nodes = ctx.nodes().stream()
                .map(SafeToStopSetsTask::nodeInfo)
                .collect(Collectors.toList());

            // The list is built from the owners that the verification already read: a configuration-only
            // answer never reads the partition distribution.
            List<UUID> soleOwnerNodeIds = SafeToStopSetsSupport.soleOwnerNodeIds(ctx);

            return new SafeToStopSetsTaskResult(
                nodes,
                ctx.affinityTopologyVersion().topologyVersion(),
                grps,
                verification.outcome().name(),
                verification.configOnlySafeReasons(),
                strategy.name(),
                strategy.getClass().getSimpleName(),
                ctx.gracefulShutdownNodeIds(),
                ctx.excludedCacheGroups(),
                ctx.warnings(),
                soleOwnerNodeIds
            );
        }

        /**
         * User rejection for the case when every cache group was excluded from the computation: there are no
         * owners left to protect, and printing the whole cluster as one set would invite the user to stop
         * every node that holds the only copy of its data.
         *
         * @param ctx Snapshot with no cache groups in scope.
         * @return The user rejection, exit code 1.
         */
        private static IllegalArgumentException nothingToCompute(SafeToStopSetsContextImpl ctx) {
            String excluded = ctx.excludedCacheGroups().entrySet().stream()
                .map(e -> e.getKey() + " - " + e.getValue())
                .collect(Collectors.joining("; "));

            return new IllegalArgumentException("Nothing to compute: every cache group was excluded from the "
                + "computation [" + excluded + "]; re-run the command without --no-backup or with other "
                + "--strategy-options to leave at least one cache group in scope");
        }

        /**
         * Internal error for a snapshot that cannot be used: the message carries the snapshot's reasons, with
         * the coordinates of the affected cache groups and the lost partitions. The cluster state is what makes
         * the answer impossible, the command line is not at fault, so the command handler must not blame the
         * arguments and reports an unexpected error instead.
         *
         * @param ctx Not-ready snapshot.
         * @return The internal error, exit code 4.
         */
        private static IgniteException notReady(SafeToStopSetsContextImpl ctx) {
            return new IgniteException("not-ready: " + String.join("; ", ctx.notReadyReasons()));
        }

        /**
         * Internal error for the case when no two nodes may be stopped together: the message carries every
         * node as a singleton and the reason. The topology is what makes the answer impossible, the command line
         * is not at fault, so the command handler must not blame the arguments and reports an unexpected error
         * instead.
         *
         * @param ctx Snapshot whose nodes cannot be stopped together.
         * @return The internal error, exit code 4.
         */
        private static IgniteException noSafeSet(SafeToStopSetsContextImpl ctx) {
            List<String> singletons = new ArrayList<>(ctx.nodes().size());

            for (ClusterNode node : ctx.nodes())
                singletons.add(String.valueOf(node.consistentId()));

            String reason = ctx.nodes().size() == 1
                ? "the cluster has a single server node"
                : "no cache group allows more than one node to be stopped together";

            return new IgniteException("No safe-to-stop set of more than one node exists: " + singletons + " ("
                + reason + "). The command does not check whether a single node can be stopped without data "
                + "loss.");
        }

        /**
         * The job only reads the cluster state and changes nothing, so it asks for no permission: any
         * authenticated user may run the command. The {@code --state} command works the same way.
         *
         * @return No permissions.
         */
        @Override public SecurityPermissionSet requiredPermissions() {
            return NO_PERMISSIONS;
        }

        /** {@inheritDoc} */
        @Override public String toString() {
            return S.toString(SafeToStopSetsJob.class, this);
        }
    }
}

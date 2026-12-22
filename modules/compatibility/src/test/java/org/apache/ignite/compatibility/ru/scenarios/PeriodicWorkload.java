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

package org.apache.ignite.compatibility.ru.scenarios;

import java.util.Collection;
import java.util.UUID;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.cluster.ClusterTopologyException;
import org.apache.ignite.internal.IgniteInterruptedCheckedException;
import org.apache.ignite.internal.cluster.ClusterTopologyCheckedException;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.util.typedef.X;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;

import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/** Base class for workloads that run periodically while the cluster topology changes. */
abstract class PeriodicWorkload extends Workload {
    /**
     * Run one iteration of the workload.
     *
     * @param ctx Client running the workload.
     * @param target Server to exercise, or {@code null} for a background iteration.
     * @return {@code true} on success, {@code false} for an interrupted iteration. Invalid results must fail the test.
     */
    abstract boolean run(RollingUpgradeNode ctx, ClusterNode target) throws Exception;

    /**
     * Run through topology changes. An iteration counts only if it finishes on the same discovery version.
     *
     * @return Covered topology version, or {@code null} if another iteration is required.
     */
    @Nullable Long attempt(RollingUpgradeNode ctx) throws Exception {
        long top = ctx.node().cluster().topologyVersion();

        AffinityTopologyVersion before = ctx.node().context().cache().context().exchange().readyAffinityVersion();

        try {
            if (!run(ctx, null))
                return null;
        }
        catch (Exception e) {
            if (!interrupted(ctx, e, before))
                throw e;

            if (ctx.node().log().isInfoEnabled())
                ctx.node().log().info("Interrupted " + getClass().getSimpleName() + " on " + before + ": " + e);

            return null;
        }

        return top == ctx.node().cluster().topologyVersion() ? top : null;
    }

    /**
     * Decide whether a topology change interrupted a background operation.
     *
     * @param ctx Client running the operation.
     * @param err Failure reported by the operation.
     * @param before Affinity version before the call.
     * @return {@code true} to require a new successful iteration, {@code false} to propagate the failure.
     */
    protected boolean interrupted(RollingUpgradeNode ctx, Throwable err, AffinityTopologyVersion before) throws Exception {
        return X.hasCause(err, ClusterTopologyException.class, ClusterTopologyCheckedException.class) && serverLeft(ctx, before, null);
    }

    /** Confirm the departure of a particular server, or any participant if the protocol does not identify it. */
    protected boolean serverLeft(RollingUpgradeNode ctx, AffinityTopologyVersion before, @Nullable UUID id)
        throws IgniteInterruptedCheckedException {
        UUID planned = ctx.departingServer();

        if (planned == null || id != null && !id.equals(planned))
            return false;

        // A thin client can try to reuse a connection after its server has left the cluster.
        // If the error does not identify the server, check that the server being stopped was in the cluster when the operation began.
        if (id == null) {
            Collection<ClusterNode> nodes = ctx.node().cluster().topology(before.topologyVersion());

            if (nodes == null || nodes.stream().noneMatch(n -> !n.isClient() && planned.equals(n.id())))
                return false;
        }

        // A persistent server can close its connector before its final checkpoint and discovery notification.
        return waitForCondition(() -> ctx.node().cluster().node(planned) == null, ctx.operationTimeout());
    }

    /** @return Servers to exercise explicitly on the current topology. */
    protected Collection<ClusterNode> targets(RollingUpgradeNode ctx) {
        return ctx.node().cluster().forServers().nodes();
    }

    /** Exercise each target explicitly, regardless of the routing of background operations. */
    @Override void check(RollingUpgradeNode ctx) throws Exception {
        for (ClusterNode srv : targets(ctx))
            Assert.assertTrue(getClass().getSimpleName() + " on " + srv.id(), run(ctx, srv));
    }
}

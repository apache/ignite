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

import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.cluster.ClusterTopologyException;
import org.apache.ignite.internal.cluster.ClusterTopologyCheckedException;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.util.typedef.X;
import org.junit.Assert;

/** The compatibility runner copies workloads into each versioned child JVM. */
abstract class Workload {
    /** Check the workload on the current topology. */
    abstract void check(RollingUpgradeNode ctx) throws Exception;

    /** @return Whether a topology failure coincided with a server leaving during this attempt. */
    boolean interrupted(RollingUpgradeNode ctx, Throwable err, AffinityTopologyVersion before) throws Exception {
        return X.hasCause(err, ClusterTopologyException.class, ClusterTopologyCheckedException.class) && ctx.serverLeft(before);
    }

    /** Prepare shared data or services once on client X before upgrade. */
    void prepare(RollingUpgradeNode ctx) {
        // No-op.
    }

    /** Subscribe when the client joins. */
    void start(RollingUpgradeNode ctx) {
        // No-op.
    }

    /** Unsubscribe before the client leaves. */
    void stop() {
        // No-op.
    }

    /** Release shared resources on the last client after background operations drain. */
    void finish(RollingUpgradeNode ctx) {
        // No-op.
    }

    /** Periodic operations also require explicit probes on each server. */
    abstract static class Periodic extends Workload {
        /** A null target lets Ignite choose the server for a periodic call. */
        abstract boolean run(RollingUpgradeNode ctx, ClusterNode target) throws Exception;

        /** {@inheritDoc} */
        @Override void check(RollingUpgradeNode ctx) throws Exception {
            for (ClusterNode srv : ctx.node().cluster().forServers().nodes())
                Assert.assertTrue(getClass().getSimpleName() + " on " + srv.id(), run(ctx, srv));
        }
    }
}

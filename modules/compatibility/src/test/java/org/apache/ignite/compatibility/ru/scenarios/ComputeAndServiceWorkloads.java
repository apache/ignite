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
import java.util.List;
import java.util.UUID;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteServices;
import org.apache.ignite.Ignition;
import org.apache.ignite.client.ClientCompute;
import org.apache.ignite.client.ClientServices;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.cluster.ClusterGroup;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.compute.ComputeJob;
import org.apache.ignite.compute.ComputeJobAdapter;
import org.apache.ignite.compute.ComputeJobResult;
import org.apache.ignite.compute.ComputeTaskSplitAdapter;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.resources.IgniteInstanceResource;
import org.apache.ignite.services.Service;
import org.junit.Assert;

import static org.apache.ignite.internal.processors.odbc.ClientListenerProcessor.CLIENT_LISTENER_PORT;

/** Tests compute tasks and Java services during RU/RD. */
class ComputeAndServiceWorkloads {
    /** Ctor. */
    private ComputeAndServiceWorkloads() {
        // No-op.
    }

    /** @return All servers for a background call or the requested server for a targeted check. */
    private static ClusterGroup servers(RollingUpgradeNode ctx, ClusterNode target) {
        return target == null ? ctx.node().cluster().forServers() : ctx.node().cluster().forNode(target);
    }

    /** Connect directly to the server under test. The background client may still be reconnecting after a replacement. */
    private static IgniteClient connect(ClusterNode target) {
        String addr = "127.0.0.1:" + target.<Integer>attribute(CLIENT_LISTENER_PORT);

        return Ignition.startClient(new ClientConfiguration().setAddresses(addr).setPartitionAwarenessEnabled(false).setRetryPolicy(null));
    }

    /** Compute tasks submitted through both client APIs. */
    static class ComputeWorkload extends ThinClientWorkload {
        /** {@inheritDoc} */
        @Override boolean run(RollingUpgradeNode ctx, ClusterNode target) throws InterruptedException {
            ClusterGroup grp = servers(ctx, target);

            UUID executedOn = ctx.node().compute(grp).execute(ProbeTask.class, 41);

            if (target != null)
                Assert.assertEquals(42, ctx.node().compute(grp).call(() -> 42).intValue());

            try (IgniteClient probe = target == null ? null : connect(target)) {
                ClientCompute compute = probe == null ? thin.compute() : probe.compute(probe.cluster().forNodeId(target.id()));

                UUID thinExecutedOn = compute.withTimeout(ctx.operationTimeout()).execute(ProbeTask.class.getName(), 41);

                Assert.assertNotNull(thinExecutedOn);

                if (target != null) {
                    Assert.assertEquals(target.id(), executedOn);
                    Assert.assertEquals(target.id(), thinExecutedOn);
                }
            }

            return true;
        }
    }

    /** Split on the submitting client, execute on a server and reduce on the client. */
    private static class ProbeTask extends ComputeTaskSplitAdapter<Integer, UUID> {
        /** {@inheritDoc} */
        @Override protected Collection<? extends ComputeJob> split(int gridSize, Integer arg) {
            return List.of(new ComputeJobAdapter(arg) {
                @Override public Object execute() {
                    return this.<Integer>argument(0) + 1;
                }
            });
        }

        /** {@inheritDoc} */
        @Override public UUID reduce(List<ComputeJobResult> results) {
            if (results.size() != 1 || results.get(0).getException() != null)
                throw new IllegalStateException("Unexpected compute job results: " + results);

            Assert.assertEquals(42, results.get(0).<Integer>getData().intValue());

            return results.get(0).getNode().id();
        }
    }

    /** Service invocations through both client APIs. */
    static class ServiceWorkload extends ThinClientWorkload {
        /** Node singleton retained across replacements. */
        private static final String SERVICE = "ru-probe-service";

        /** {@inheritDoc} */
        @Override void prepareOnClientX(RollingUpgradeNode ctx) {
            ctx.node().services(servers(ctx, null)).deployNodeSingleton(SERVICE, new ProbeService());
        }

        /** {@inheritDoc} */
        @Override boolean run(RollingUpgradeNode ctx, ClusterNode target) {
            IgniteServices services = ctx.node().services(servers(ctx, target));

            checkService(services.serviceProxy(SERVICE, ProbeServiceApi.class, false, ctx.operationTimeout()), target);

            try (IgniteClient probe = target == null ? null : connect(target)) {
                ClientServices thinServices = probe == null ? thin.services() : probe.services(probe.cluster().forNodeId(target.id()));

                checkService(thinServices.serviceProxy(SERVICE, ProbeServiceApi.class, ctx.operationTimeout()), target);
            }

            return true;
        }

        /** {@inheritDoc} */
        @Override void finish(RollingUpgradeNode ctx) {
            cancel(ctx.node(), SERVICE);
        }
    }

    /** One temporary service deployment per client and topology. */
    static class ServiceLifecycleWorkload extends Workload {
        /** {@inheritDoc} */
        @Override void check(RollingUpgradeNode ctx) {
            IgniteServices services = ctx.node().services(servers(ctx, null));
            String name = "ru-cycle-" + UUID.randomUUID();

            try {
                services.deployClusterSingleton(name, new ProbeService());

                checkService(services.serviceProxy(name, ProbeServiceApi.class, false, ctx.operationTimeout()), null);
            }
            finally {
                cancel(ctx.node(), name);
            }
        }
    }

    /** Verify the value and the UUID returned by the service through either client API. */
    private static void checkService(ProbeServiceApi svc, ClusterNode target) {
        Assert.assertEquals(42, svc.echo(42));

        if (target != null)
            Assert.assertEquals(target.id(), svc.nodeId());
    }

    /** Check descriptor removal after undeployment. */
    private static void cancel(Ignite node, String name) {
        node.services().cancel(name);

        Assert.assertTrue(name, node.services().serviceDescriptors().stream().noneMatch(desc -> name.equals(desc.name())));
    }

    /** Operations exposed by the service proxy. */
    private interface ProbeServiceApi {
        /** @return Actual service host. */
        UUID nodeId();

        /** Echo a value. */
        int echo(int val);
    }

    /** Service shared by both versions. */
    public static class ProbeService implements Service, ProbeServiceApi {
        /** Service host. */
        @IgniteInstanceResource
        private Ignite ignite;

        /** {@inheritDoc} */
        @Override public UUID nodeId() {
            return ignite.cluster().localNode().id();
        }

        /** {@inheritDoc} */
        @Override public int echo(int val) {
            return val;
        }
    }
}

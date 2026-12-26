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

import java.net.ConnectException;
import java.util.Collection;
import java.util.List;
import java.util.UUID;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteServices;
import org.apache.ignite.client.ClientCompute;
import org.apache.ignite.client.ClientOperationType;
import org.apache.ignite.client.ClientRetryPolicy;
import org.apache.ignite.client.ClientServices;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.client.events.ConnectionClosedEvent;
import org.apache.ignite.client.events.ConnectionDescription;
import org.apache.ignite.client.events.ConnectionEventListener;
import org.apache.ignite.client.events.RequestStartEvent;
import org.apache.ignite.cluster.ClusterGroup;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.compute.ComputeJob;
import org.apache.ignite.compute.ComputeJobAdapter;
import org.apache.ignite.compute.ComputeJobResult;
import org.apache.ignite.compute.ComputeTaskSplitAdapter;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.internal.IgniteInterruptedCheckedException;
import org.apache.ignite.internal.client.thin.ClientOperation;
import org.apache.ignite.resources.IgniteInstanceResource;
import org.apache.ignite.services.Service;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

/** Tests compute tasks and Java services during RU/RD. */
public class RollingUpgradeComputeAndServiceTest extends AbstractRollingUpgradeStorageTest {
    /** Runs continuous compute and service calls alongside per-topology deployment checks. */
    @Test
    public void testComputeAndServices() throws Exception {
        runScenario(
            new RollingUpgradeConfig(storage),
            null,
            new ComputeWorkload(),
            new ServiceWorkload(),
            new ServiceLifecycleWorkload()
        );
    }

    /** @return All servers for a background call or the requested server for a targeted check. */
    private static ClusterGroup servers(RollingUpgradeNode ctx, @Nullable ClusterNode target) {
        return target == null ? ctx.node().cluster().forServers() : ctx.node().cluster().forNode(target);
    }

    /** Verifies the returned value and, for a targeted call, the ID of the server that ran the service. */
    private static void checkService(ProbeServiceApi svc, @Nullable ClusterNode target) {
        Assert.assertEquals(42, svc.echo(42));

        if (target != null)
            Assert.assertEquals(target.id(), svc.nodeId());
    }

    /** Cancels the service and checks that its descriptor disappears. */
    private static void cancel(Ignite node, String name) {
        node.services().cancel(name);

        Assert.assertTrue(name, node.services().serviceDescriptors().stream().noneMatch(desc -> name.equals(desc.name())));
    }

    /** Compute tasks submitted through both client APIs. */
    private static class ComputeWorkload extends ThinClientWorkload {
        /** Channel used by the background task. Targeted checks use a separate client without these listeners. */
        private volatile ConnectionDescription computeConn;

        /** Task channel that closed before the result arrived. */
        private volatile ConnectionDescription closedConn;

        /** {@inheritDoc} */
        @Override protected ClientConfiguration clientConfiguration(RollingUpgradeNode ctx) {
            // The thin client registers a listener for either request or connection events, never both.
            ConnectionEventListener connLsnr = new ConnectionEventListener() {
                @Override public void onConnectionClosed(ConnectionClosedEvent evt) {
                    // A reconnect to the same server has a different channel description.
                    if (evt.connectionDescription() == computeConn)
                        closedConn = evt.connectionDescription();
                }
            };

            return super.clientConfiguration(ctx).setEventListeners(this, connLsnr);
        }

        /** {@inheritDoc} */
        @Override @Nullable Long attempt(RollingUpgradeNode ctx) throws Exception {
            try {
                return super.attempt(ctx);
            }
            finally {
                computeConn = null;
                closedConn = null;
            }
        }

        /** {@inheritDoc} */
        @Override public void onRequestStart(RequestStartEvent evt) {
            if (evt.operationCode() == ClientOperation.COMPUTE_TASK_EXECUTE.code())
                computeConn = evt.connectionDescription();
        }

        /** Accounts for a lost result notification after the task submission request has already succeeded. */
        @Override protected boolean interruptedWithoutEndpoint(RollingUpgradeNode ctx) throws IgniteInterruptedCheckedException {
            ConnectionDescription conn = computeConn;

            return conn != null && conn == closedConn && serverLeft(ctx, conn.serverNodeId());
        }

        /** {@inheritDoc} */
        @Override boolean run(RollingUpgradeNode ctx, @Nullable ClusterNode target) throws InterruptedException {
            ClusterGroup grp = servers(ctx, target);

            UUID executedOn = ctx.node().compute(grp).execute(ProbeTask.class, 41);

            Assert.assertNotNull(executedOn);

            if (target != null) {
                Assert.assertEquals(target.id(), executedOn);
                Assert.assertEquals(42, ctx.node().compute(grp).call(() -> 42).intValue());
            }

            try (IgniteClient probe = target == null ? null : connect(target)) {
                ClientCompute compute = probe == null ? thin.compute() : probe.compute(probe.cluster().forNodeId(target.id()));

                UUID thinExecutedOn = compute.withTimeout(ctx.operationTimeout()).execute(ProbeTask.class.getName(), 41);

                Assert.assertNotNull(thinExecutedOn);

                if (target != null)
                    Assert.assertEquals(target.id(), thinExecutedOn);
            }

            return true;
        }
    }

    /** Runs a job on a server and returns that server's ID to verify task routing. */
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
    private static class ServiceWorkload extends ThinClientWorkload {
        /** Node singleton retained across replacements. */
        private static final String SERVICE = "ru-probe-service";

        /** {@inheritDoc} */
        @Override void prepareOnClientX(RollingUpgradeNode ctx) {
            ctx.node().services(servers(ctx, null)).deployNodeSingleton(SERVICE, new ProbeService());
        }

        /** Allows the background echo call to reconnect during a planned server stop. */
        @Override protected ClientConfiguration clientConfiguration(RollingUpgradeNode ctx) {
            ClientConfiguration cfg = super.clientConfiguration(ctx);
            ClientRetryPolicy reads = cfg.getRetryPolicy();

            return cfg.setRetryPolicy(retry -> {
                if (retry.operation() != ClientOperationType.SERVICE_INVOKE)
                    return reads.shouldRetry(retry);

                // Service topology refresh is asynchronous. A refused connection precedes dispatch and has no request event.
                return ctx.departingServer() != null && retry.exception().getCause() instanceof ConnectException;
            });
        }

        /** {@inheritDoc} */
        @Override boolean run(RollingUpgradeNode ctx, @Nullable ClusterNode target) {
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
    private static class ServiceLifecycleWorkload extends Workload {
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

    /** Operations exposed by the service proxy. */
    private interface ProbeServiceApi {
        /** @return Actual service host. */
        UUID nodeId();

        /** @return The input value, used to verify the service response. */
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

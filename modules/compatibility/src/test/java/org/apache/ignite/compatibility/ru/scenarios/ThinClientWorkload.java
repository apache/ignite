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
import java.util.List;
import java.util.UUID;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.query.IndexQuery;
import org.apache.ignite.cache.query.ScanQuery;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.client.ClientConnectionException;
import org.apache.ignite.client.ClientRetryReadPolicy;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.client.events.ConnectionClosedEvent;
import org.apache.ignite.client.events.ConnectionEventListener;
import org.apache.ignite.client.events.RequestEventListener;
import org.apache.ignite.client.events.RequestFailEvent;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.compatibility.ru.scenarios.ComputeAndServiceWorkloads.ProbeServiceApi;
import org.apache.ignite.compatibility.ru.scenarios.ComputeAndServiceWorkloads.ProbeTask;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.util.typedef.X;
import org.junit.Assert;

import static org.apache.ignite.compatibility.ru.scenarios.ComputeAndServiceWorkloads.ServiceWorkload.SERVICE;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.serverAddresses;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/** A thin client created in the X or Y JVM and retained across server replacements. */
abstract class ThinClientWorkload extends Workload.Periodic implements RequestEventListener {
    /** Client with the same version as the hosting client node. */
    protected IgniteClient thin;

    /** A refused reconnect may fail before sending a request. */
    private volatile UUID disconnected;

    /** The synchronous caller may report another error when closing a failed transaction. */
    private ThreadLocal<RequestFailEvent> failure;

    /** {@inheritDoc} */
    @Override void start(RollingUpgradeNode ctx) {
        failure = new ThreadLocal<>();

        ConnectionEventListener connLsnr = new ConnectionEventListener() {
            @Override public void onConnectionClosed(ConnectionClosedEvent evt) {
                disconnected = evt.connectionDescription().serverNodeId();
            }
        };

        // Do not replay mutations after a lost response.
        thin = Ignition.startClient(new ClientConfiguration().setAddresses(serverAddresses())
            .setRetryPolicy(new ClientRetryReadPolicy()).setEventListeners(this, connLsnr));
    }

    /** {@inheritDoc} */
    @Override public void onRequestFail(RequestFailEvent evt) {
        if (failure.get() == null)
            failure.set(evt);
    }

    /** {@inheritDoc} */
    @Override final boolean run(RollingUpgradeNode ctx, ClusterNode target) throws Exception {
        failure.remove();

        return execute(ctx, target);
    }

    /** Perform a synchronous operation so the failure event and exception belong to the same worker. */
    abstract boolean execute(RollingUpgradeNode ctx, ClusterNode target) throws Exception;

    /** {@inheritDoc} */
    @Override boolean interrupted(RollingUpgradeNode ctx, Throwable err, AffinityTopologyVersion before) throws Exception {
        ClientConnectionException cause = X.cause(err, ClientConnectionException.class);

        if (cause == null)
            return super.interrupted(ctx, err, before);

        RequestFailEvent evt = failure.get();

        if (evt == null ? !X.hasCause(cause, ConnectException.class) : evt.throwable() != cause)
            return false;

        UUID id = evt == null ? disconnected : evt.connectionDescription().serverNodeId();

        return id != null && waitForCondition(() -> ctx.node().cluster().node(id) == null, 1_000);
    }

    /** {@inheritDoc} */
    @Override void stop() {
        if (thin != null)
            thin.close();
    }

    /** Use the same tasks, service and immutable query data as the client node. */
    static class ThinApiWorkload extends ThinClientWorkload {
        /** {@inheritDoc} */
        @Override boolean execute(RollingUpgradeNode ctx, ClusterNode target) throws Exception {
            UUID nodeId = thin.compute().withTimeout(10_000).execute(ProbeTask.class.getName(), 41);

            Assert.assertNotNull(nodeId);
            Assert.assertEquals(42, thin.services().<ProbeServiceApi>serviceProxy(SERVICE, ProbeServiceApi.class, 10_000).echo(42));

            for (String engine : List.of("h2", "calcite")) {
                SqlFieldsQuery qry = new SqlFieldsQuery("SELECT /*+ QUERY_ENGINE('" + engine + "') */ QUERY_ENGINE(), 40 + 2");

                Assert.assertEquals(List.of(List.of(engine, 42)), thin.query(qry).getAll());
            }

            return QueryWorkloads.checkScan(thin.<Integer, Integer>cache(QueryWorkloads.SCAN).query(new ScanQuery<>()))
                && QueryWorkloads.checkIndex(thin.<Integer, String>cache(QueryWorkloads.TEXT).query(new IndexQuery<>(String.class)));
        }

        /** Thin queries are distributed across the entire cluster. */
        @Override void check(RollingUpgradeNode ctx) throws Exception {
            Assert.assertTrue(run(ctx, null));
        }
    }
}

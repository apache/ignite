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
import java.util.Collections;
import java.util.Map;
import java.util.UUID;
import java.util.WeakHashMap;
import org.apache.ignite.Ignition;
import org.apache.ignite.client.ClientConnectionException;
import org.apache.ignite.client.ClientRetryReadPolicy;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.client.events.ConnectionClosedEvent;
import org.apache.ignite.client.events.ConnectionDescription;
import org.apache.ignite.client.events.ConnectionEventListener;
import org.apache.ignite.client.events.RequestEventListener;
import org.apache.ignite.client.events.RequestFailEvent;
import org.apache.ignite.client.events.RequestStartEvent;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.internal.client.thin.ClientOperation;
import org.apache.ignite.internal.client.thin.ClientServerError;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.cache.GridCachePartitionExchangeManager;
import org.apache.ignite.internal.processors.platform.client.ClientStatus;
import org.apache.ignite.internal.util.typedef.X;

import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.serverAddresses;

/**
 * Base class for periodic thin client workloads during RU/RD.
 * Starts and closes the thin client and tracks failed requests and disconnects to identify operations interrupted by a server leaving.
 */
abstract class ThinClientWorkload extends PeriodicWorkload implements RequestEventListener {
    /** Client with the same version as the hosting client node. */
    protected IgniteClient thin;

    /** Local affinity view used at request submission. */
    private GridCachePartitionExchangeManager<?, ?> exchange;

    /** Assignment at the start of the background cache request or cursor, independent of earlier calls. */
    private AffinityTopologyVersion reqVer;

    /** Thread submitting the current background operation. */
    private volatile Thread worker;

    /** Connection awaiting the result of a background compute task. */
    private volatile ConnectionDescription computeConn;

    /** Connection closed while the current compute task was awaiting its result. */
    private volatile ConnectionDescription closedConn;

    /** Failed requests by exception, including asynchronous compute calls. */
    private Map<Throwable, FailedRequest> failures;

    /** {@inheritDoc} */
    @Override void start(RollingUpgradeNode ctx) {
        exchange = ctx.node().context().cache().context().exchange();

        // A successful read retry leaves no exception for the caller to consume.
        failures = Collections.synchronizedMap(new WeakHashMap<>());

        // The thin client registers each listener for one event family only.
        ConnectionEventListener connLsnr = new ConnectionEventListener() {
            @Override public void onConnectionClosed(ConnectionClosedEvent evt) {
                if (evt.connectionDescription() == computeConn)
                    closedConn = evt.connectionDescription();
            }
        };

        // Server replacements can exhaust the default reconnect limit. Retry reads only, never replay mutations.
        thin = Ignition.startClient(new ClientConfiguration().setAddresses(serverAddresses())
            .setReconnectThrottlingPeriod(0).setRetryPolicy(new ClientRetryReadPolicy()).setEventListeners(this, connLsnr));
    }

    /** {@inheritDoc} */
    @Override Long attempt(RollingUpgradeNode ctx) throws Exception {
        worker = Thread.currentThread();

        try {
            return super.attempt(ctx);
        }
        finally {
            worker = null;
            reqVer = null;
            computeConn = null;
            closedConn = null;
        }
    }

    /** {@inheritDoc} */
    @Override public void onRequestStart(RequestStartEvent evt) {
        if (Thread.currentThread() != worker)
            return;

        ClientOperation op = ClientOperation.fromCode(evt.operationCode());

        if (op == ClientOperation.COMPUTE_TASK_EXECUTE)
            computeConn = evt.connectionDescription();
        else if (op == ClientOperation.QUERY_SCAN || op == ClientOperation.QUERY_INDEX || op == ClientOperation.CACHE_PUT
            || op == ClientOperation.CACHE_GET || op == ClientOperation.CACHE_REMOVE_KEY || op == ClientOperation.TX_END) {
            // Cursor page requests still belong to the assignment on which the cursor was opened.
            reqVer = exchange.readyAffinityVersion();
        }
    }

    /** {@inheritDoc} */
    @Override public void onRequestFail(RequestFailEvent evt) {
        ClientServerError srvErr = X.cause(evt.throwable(), ClientServerError.class);

        Throwable cause = srvErr != null ? srvErr : X.cause(evt.throwable(), ClientConnectionException.class);

        if (cause != null) {
            // Transaction cleanup can issue another request before the workload sees the original exception.
            AffinityTopologyVersion ver = Thread.currentThread() == worker ? reqVer : null;
            ClientOperation op = ClientOperation.fromCode(evt.operationCode());

            failures.put(cause, new FailedRequest(op, evt.connectionDescription().serverNodeId(), ver));
        }
    }

    /**
     * Determine whether a server departure interrupted a thin client operation.
     *
     * @return {@code true} to require a new successful iteration, {@code false} to report the client failure.
     */
    @Override protected boolean interrupted(RollingUpgradeNode ctx, Throwable err, AffinityTopologyVersion before) throws Exception {
        ClientServerError srvErr = X.cause(err, ClientServerError.class);

        if (srvErr != null) {
            // Compute callbacks can run on another thread. Match by the exception shared with the caller.
            FailedRequest req = failures.remove(srvErr);

            // FAILED carries no typed server cause. Require a known operation and an actual departure.
            if (srvErr.getCode() != ClientStatus.FAILED || req == null || req.op() == null || ctx.departingServer() == null)
                return false;

            return switch (req.op()) {
                // A server shutting down can reject a task before dispatch. Confirm that this exact endpoint left.
                case COMPUTE_TASK_EXECUTE, SERVICE_INVOKE -> req.srvId() != null && serverLeft(ctx, before, req.srvId());

                // The receiving server can survive while a query participant or transaction primary leaves.
                case QUERY_SCAN, QUERY_SCAN_CURSOR_GET_PAGE, QUERY_INDEX, QUERY_INDEX_CURSOR_GET_PAGE,
                    CACHE_PUT, CACHE_GET, CACHE_REMOVE_KEY, TX_END -> req.ver() != null && participantLeft(ctx, req.op(), req.ver());

                default -> false;
            };
        }

        ClientConnectionException cause = X.cause(err, ClientConnectionException.class);

        if (cause == null)
            return super.interrupted(ctx, err, before);

        FailedRequest req = failures.remove(cause);

        if (req != null)
            return req.srvId() != null && serverLeft(ctx, before, req.srvId());

        // Refused connections have no request event. A previous disconnect cannot identify the endpoint.
        if (X.hasCause(cause, ConnectException.class))
            return serverLeft(ctx, before, null);

        // Compute can lose its result notification after the submission request has already succeeded.
        ConnectionDescription conn = computeConn;

        return conn != null && conn == closedConn && conn.serverNodeId() != null && serverLeft(ctx, before, conn.serverNodeId());
    }

    /** @return Whether the planned departure affects a primary involved in this request. */
    protected boolean participantLeft(RollingUpgradeNode ctx, ClientOperation op, AffinityTopologyVersion before) throws Exception {
        return false;
    }

    /** {@inheritDoc} */
    @Override void stop() {
        if (thin != null)
            thin.close();
    }

    /** Failed operation, its endpoint and the affinity version at submission. */
    private record FailedRequest(ClientOperation op, UUID srvId, AffinityTopologyVersion ver) { }
}

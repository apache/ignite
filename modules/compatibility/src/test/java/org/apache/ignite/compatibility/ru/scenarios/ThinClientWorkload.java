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
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.internal.client.thin.ClientOperation;
import org.apache.ignite.internal.client.thin.ClientServerError;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.util.typedef.X;

import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.serverAddresses;
import static org.apache.ignite.internal.processors.odbc.ClientListenerProcessor.CLIENT_LISTENER_PORT;

/**
 * Base class for periodic thin client workloads during RU/RD.
 * Starts and closes the thin client and tracks failed requests and disconnects to identify operations interrupted by a server leaving.
 */
abstract class ThinClientWorkload extends PeriodicWorkload implements RequestEventListener {
    /** Client with the same version as the hosting client node. */
    protected IgniteClient thin;

    /** Thread submitting the current background operation. */
    private volatile Thread worker;

    /** Connection awaiting the result of a background compute task. */
    private volatile ConnectionDescription computeConn;

    /** Connection closed while the current compute task was awaiting its result. */
    private volatile ConnectionDescription closedConn;

    /** Server endpoints for failed requests, including asynchronous compute calls. */
    private Map<ClientConnectionException, UUID> failures;

    /** @return A new client connected directly to the target server while the background client may be reconnecting. */
    protected static IgniteClient connect(ClusterNode target) {
        String addr = "127.0.0.1:" + target.<Integer>attribute(CLIENT_LISTENER_PORT);

        return Ignition.startClient(new ClientConfiguration().setAddresses(addr).setPartitionAwarenessEnabled(false).setRetryPolicy(null));
    }

    /** {@inheritDoc} */
    @Override void start(RollingUpgradeNode ctx) {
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
            computeConn = null;
            closedConn = null;
        }
    }

    /** {@inheritDoc} */
    @Override public void onRequestStart(RequestStartEvent evt) {
        if (Thread.currentThread() == worker && ClientOperation.fromCode(evt.operationCode()) == ClientOperation.COMPUTE_TASK_EXECUTE)
            computeConn = evt.connectionDescription();
    }

    /** {@inheritDoc} */
    @Override public void onRequestFail(RequestFailEvent evt) {
        ClientConnectionException cause = X.cause(evt.throwable(), ClientConnectionException.class);

        if (cause != null)
            failures.put(cause, evt.connectionDescription().serverNodeId());
    }

    /**
     * Determines whether a server departure interrupted a thin client operation.
     *
     * @return {@code true} to require a new successful iteration, {@code false} to report the client failure.
     */
    @Override protected boolean interrupted(RollingUpgradeNode ctx, Throwable err, AffinityTopologyVersion before) throws Exception {
        // A server error response does not prove a disconnect, even during a planned shutdown.
        if (X.hasCause(err, ClientServerError.class))
            return false;

        ClientConnectionException cause = X.cause(err, ClientConnectionException.class);

        if (cause == null)
            return super.interrupted(ctx, err, before);

        UUID srvId = failures.remove(cause);

        if (srvId != null)
            return serverLeft(ctx, before, srvId);

        // Refused connections have no request event. A previous disconnect cannot identify the endpoint.
        if (X.hasCause(cause, ConnectException.class))
            return serverLeft(ctx, before, null);

        // Compute can lose its result notification after the submission request has already succeeded.
        ConnectionDescription conn = computeConn;

        return conn != null && conn == closedConn && conn.serverNodeId() != null && serverLeft(ctx, before, conn.serverNodeId());
    }

    /** {@inheritDoc} */
    @Override void stop() {
        if (thin != null)
            thin.close();
    }
}

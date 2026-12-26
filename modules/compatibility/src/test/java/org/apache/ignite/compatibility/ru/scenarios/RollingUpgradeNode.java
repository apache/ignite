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

import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.affinity.Affinity;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgniteInterruptedCheckedException;
import org.apache.ignite.internal.processors.cache.GridCachePartitionExchangeManager;
import org.apache.ignite.internal.processors.cache.distributed.dht.preloader.GridDhtPartitionsExchangeFuture;
import org.apache.ignite.internal.util.lang.IgniteThrowableFunction;
import org.apache.ignite.internal.util.typedef.T2;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteInClosure;
import org.apache.ignite.lang.IgniteProductVersion;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;

import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/** Executes scenario commands and workloads in a remote Ignite node's JVM. */
class RollingUpgradeNode implements IgniteInClosure<Ignite> {
    /** Stops the child JVM and reports the result through its exit code. */
    static final IgniteThrowableFunction<RollingUpgradeNode, ?> STOP = ctx -> {
        int exitCode = 1;

        try {
            if (Ignition.stop(ctx.node.name(), false))
                exitCode = 0;
        }
        catch (Throwable err) {
            ctx.node.log().error("Failed to stop Ignite node " + ctx.node.name(), err);
        }
        finally {
            System.exit(exitCode);
        }

        return null;
    };

    /** Local instance supplied by the compatibility framework. */
    private transient IgniteEx node;

    /** Independent copies of the client's workloads in registration order. */
    private final Workload[] workloads;

    /** Optional cluster-wide check executed on one server. */
    private final Workload clusterCheck;

    /** Signals to the worker threads that workload initialization is complete. */
    private volatile boolean started;

    /** Server being stopped by the scenario thread. */
    private volatile UUID departingSrv;

    /** Clients X and Y use separate ranges of negative keys. */
    private final AtomicInteger keys;

    /** Whether to wait for primary assignments on every server. */
    private final boolean waitForRebalance;

    /** Timeout for one operation, in milliseconds. */
    private final int opTimeout;

    /** Port of the test process's loopback listener. */
    private final int port;

    /** One connection for the scenario thread and one per periodic client workload. */
    private final int channelCnt;

    /** Token for verifying connections between this node and the test process. */
    private final UUID token = UUID.randomUUID();

    /** Copies the settings needed by this node into the startup closure. */
    RollingUpgradeNode(Workload[] workloads, @Nullable Workload clusterCheck, boolean target, int port, RollingUpgradeConfig cfg) {
        this.workloads = workloads;
        this.clusterCheck = clusterCheck;
        this.port = port;

        channelCnt = 1 + (int)Arrays.stream(workloads).filter(PeriodicWorkload.class::isInstance).count();
        opTimeout = Math.max(1, cfg.timeout() / 2);
        waitForRebalance = cfg.waitForRebalance();
        keys = new AtomicInteger(target ? Integer.MIN_VALUE / 2 : Integer.MIN_VALUE);
    }

    /** {@inheritDoc} */
    @Override public void apply(Ignite ignite) {
        node = (IgniteEx)ignite;

        for (int i = 0; i < channelCnt; i++) {
            Thread thread = new Thread(this::serve, "ru-command-" + i);

            thread.setDaemon(true);
            thread.start();
        }
    }

    /** Accepts this node's connections in the test process. */
    void acceptConnections(ServerSocket listener, List<Socket> sockets) throws IOException {
        for (int i = 0; i < channelCnt; i++) {
            Socket sock = listener.accept();

            sockets.add(sock);
            sock.setSoTimeout(listener.getSoTimeout());
            sock.setTcpNoDelay(true);

            if (new DataInputStream(sock.getInputStream()).readLong() != token.getMostSignificantBits())
                throw new IOException("Unexpected RU node: " + sock.getRemoteSocketAddress());

            new DataOutputStream(sock.getOutputStream()).writeLong(token.getLeastSignificantBits());
        }
    }

    /** Executes commands in order and returns the result or the original failure, including failed assertions. */
    @SuppressWarnings("unchecked")
    private void serve() {
        try (Socket sock = new Socket(InetAddress.getLoopbackAddress(), port)) {
            sock.setTcpNoDelay(true);

            new DataOutputStream(sock.getOutputStream()).writeLong(token.getMostSignificantBits());

            if (new DataInputStream(sock.getInputStream()).readLong() != token.getLeastSignificantBits())
                throw new IOException("Unexpected RU driver");

            while (true) {
                Object cmd = new ObjectInputStream(sock.getInputStream()).readObject();
                T2<Object, Throwable> res;

                try {
                    res = new T2<>(((IgniteThrowableFunction<RollingUpgradeNode, ?>)cmd).apply(this), null);
                }
                catch (Throwable err) {
                    res = new T2<>(null, err);
                }

                send(sock, res);
            }
        }
        catch (Exception e) {
            node.log().error("RU driver connection failed", e);
        }
    }

    /** Starts a fresh stream per message so previous workloads and results are not retained. */
    private static void send(Socket sock, Serializable msg) throws IOException {
        ObjectOutputStream out = new ObjectOutputStream(new BufferedOutputStream(sock.getOutputStream()));

        out.writeObject(msg);
        out.flush();
    }

    /** Sends a callback and reads its result or failure from the same channel. */
    @SuppressWarnings("unchecked")
    static <T> T2<T, Throwable> call(Socket sock, IgniteThrowableFunction<RollingUpgradeNode, T> op) throws Exception {
        send(sock, op);

        // For STOP the process exit code is the response.
        if (op == STOP)
            return new T2<>();

        return (T2<T, Throwable>)new ObjectInputStream(sock.getInputStream()).readObject();
    }

    /** @return Local Ignite instance used by the workloads. */
    IgniteEx node() {
        return node;
    }

    /** @return Operation timeout, leaving time for the remote response. */
    int operationTimeout() {
        return opTimeout;
    }

    /** Identifies the server being stopped without blocking concurrent operations. */
    void departingServer(@Nullable UUID id) {
        if (id != null)
            Assert.assertNotNull("Server missing before replacement: " + id, node.cluster().forServers().node(id));

        departingSrv = id;
    }

    /** @return Server being stopped by the scenario thread. */
    @Nullable UUID departingServer() {
        return departingSrv;
    }

    /** Prepares shared data on the source client. */
    void prepareWorkloads() {
        if (clusterCheck != null)
            clusterCheck.prepareOnClientX(this);

        for (Workload workload : workloads)
            workload.prepareOnClientX(this);
    }

    /** Initializes workloads on this client. */
    void startWorkloads() {
        for (Workload workload : workloads)
            workload.start(this);

        started = true;
    }

    /** Releases client-local resources before shutdown. */
    void stopWorkloads() {
        started = false;

        for (int i = 0; i < workloads.length; i++) {
            Workload workload = workloads[i];

            if (workload instanceof PeriodicWorkload periodic && node.log().isInfoEnabled())
                node.log().info("Workload interruptions [operation=" + workload.operationId(i)
                    + ", confirmed=" + periodic.interruptions() + ']');

            workload.stop();
        }
    }

    /** Cleans up shared data on the remaining client. */
    void finishWorkloads() throws IgniteCheckedException {
        if (clusterCheck != null)
            clusterCheck.finish(this);

        for (Workload workload : workloads)
            workload.finish(this);
    }

    /** @return Topology version covered by a successful iteration, or null if another iteration is required. */
    @Nullable Long attempt(int idx) throws IgniteCheckedException {
        Assert.assertTrue("Workloads have not started", started);

        try {
            return ((PeriodicWorkload)workloads[idx]).attempt(this);
        }
        catch (Exception e) {
            throw U.cast(e);
        }
    }

    /** Runs the cluster-wide check on a server or the client checks in registration order. */
    void checkWorkloads() throws IgniteCheckedException {
        try {
            if (!node.localNode().isClient())
                clusterCheck.check(this);
            else {
                for (Workload workload : workloads)
                    workload.check(this);
            }
        }
        catch (Exception e) {
            throw U.cast(e);
        }
    }

    /**
     * Selects servers for targeted cache operations. Timer-based replacements can overlap partition transfers.
     *
     * @return Current primary owners in timer mode, or all servers when the test waits for rebalance.
     */
    Collection<ClusterNode> primaryServers(String cache) {
        Collection<ClusterNode> srvs = node.cluster().forServers().nodes();

        if (waitForRebalance)
            return srvs;

        Affinity<Integer> aff = node.affinity(cache);
        List<ClusterNode> owners = srvs.stream().filter(srv -> aff.primaryPartitions(srv).length > 0).toList();

        Assert.assertFalse("No primary owners for cache " + cache, owners.isEmpty());

        return owners;
    }

    /** @return A unique key whose primary is the requested server, or any unique key for a background operation. */
    int nextKey(String cache, @Nullable ClusterNode target) throws IgniteInterruptedCheckedException {
        if (target == null)
            return keys.getAndIncrement();

        Affinity<Integer> aff = node.affinity(cache);

        if (waitForRebalance) {
            Assert.assertTrue("No primary partitions [cache=" + cache + ", server=" + target.id() + ']',
                waitForCondition(() -> aff.primaryPartitions(target).length > 0, opTimeout));
        }

        for (int i = 0; i < 10_000; i++) {
            int key = keys.getAndIncrement();

            if (aff.isPrimary(target, key))
                return key;
        }

        throw new IllegalStateException("No primary key [cache=" + cache + ", server=" + target.id() + ']');
    }

    /** @return Whether this node is in upgrade mode. */
    boolean upgradeEnabled() {
        return node.context().rollingUpgrade().isVersionUpgradeEnabled();
    }

    /** @return Whether RU has ended and all features of the remaining version are active. */
    boolean finalized() {
        return !upgradeEnabled() && node.context().localNodeFeatures().equals(node.context().rollingUpgrade().features().activeFeatures());
    }

    /** Returns the topology version only if the expected members were visible throughout the check. */
    @Nullable Long topologyVersion(Set<NodeIdentity> expected) {
        long ver = node.cluster().topologyVersion();
        Set<NodeIdentity> actual = new HashSet<>();

        for (ClusterNode n : node.cluster().nodes()) {
            IgniteProductVersion v = n.version();

            actual.add(new NodeIdentity(n.id(), n.consistentId(), n.isClient(), v.major(), v.minor(), v.maintenance(),
                n.attribute("ru.build.role")));
        }

        return ver == node.cluster().topologyVersion() && expected.equals(actual) ? ver : null;
    }

    /** Checks the latest exchange and, if requested, cluster-wide rebalance completion. */
    boolean ready(long top, boolean rebalance) throws IgniteCheckedException {
        GridCachePartitionExchangeManager<?, ?> mgr = node.context().cache().context().exchange();
        GridDhtPartitionsExchangeFuture exchange = mgr.lastTopologyFuture();

        if (exchange == null || !exchange.isDone() || exchange.get().topologyVersion() != top)
            return false;

        // A minor exchange can replace the future without changing the discovery version.
        return (!rebalance || exchange.rebalanced()) && exchange == mgr.lastTopologyFuture() && node.cluster().topologyVersion() == top;
    }

    /** Compares release numbers independently of build timestamps and revision hashes. */
    record NodeIdentity(UUID id, Object consistentId, boolean client, int major, int minor, int patch, @Nullable String role)
        implements Serializable { }
}

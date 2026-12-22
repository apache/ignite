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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.CachePeekMode;
import org.apache.ignite.cache.affinity.Affinity;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.cluster.ClusterTopologyException;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.internal.IgniteInterruptedCheckedException;
import org.apache.ignite.internal.managers.communication.GridIoMessage;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.cache.CacheGroupContext;
import org.apache.ignite.internal.processors.cache.GridCacheAdapter;
import org.apache.ignite.internal.processors.cache.distributed.dht.GridDhtTopologyFuture;
import org.apache.ignite.internal.processors.cache.distributed.dht.GridDhtTxPrepareRequest;
import org.apache.ignite.internal.processors.cache.distributed.dht.atomic.GridDhtAtomicAbstractUpdateRequest;
import org.apache.ignite.internal.processors.cache.distributed.dht.preloader.GridDhtPartitionsExchangeFuture;
import org.apache.ignite.internal.processors.cache.persistence.CheckpointState;
import org.apache.ignite.internal.processors.cache.persistence.GridCacheDatabaseSharedManager;
import org.apache.ignite.internal.processors.query.calcite.message.CalciteErrorMessage;
import org.apache.ignite.internal.processors.query.calcite.message.QueryStartRequest;
import org.apache.ignite.internal.processors.rollingupgrade.RollingUpgradeProcessor;
import org.apache.ignite.internal.util.GridBoundedConcurrentLinkedHashMap;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteBiTuple;
import org.apache.ignite.lang.IgniteInClosure;
import org.apache.ignite.lang.IgniteProductVersion;
import org.apache.ignite.lang.IgniteRunnable;
import org.apache.ignite.plugin.extensions.communication.Message;
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi;
import org.apache.ignite.spi.metric.ObjectMetric;
import org.junit.Assert;

import static org.apache.ignite.cache.CacheAtomicityMode.ATOMIC;
import static org.apache.ignite.cache.CacheAtomicityMode.TRANSACTIONAL;
import static org.apache.ignite.cache.CacheWriteSynchronizationMode.FULL_SYNC;
import static org.apache.ignite.compatibility.ru.scenarios.CacheWorkloads.workloadCacheId;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.PARTS;
import static org.apache.ignite.internal.processors.cache.CacheGroupMetricsImpl.CACHE_GROUP_METRICS_PREFIX;
import static org.apache.ignite.internal.processors.metric.impl.MetricUtils.metricName;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/**
 * Runs in the remote node's JVM. Receives commands from the test process, executes them on the node
 * and sends back the result or an error.
 */
class RollingUpgradeNode implements IgniteInClosure<Ignite> {
    /** Stop the child JVM and report the result through its exit code. */
    static final NodeCall<Void> STOP = ctx -> {
        System.exit(Ignition.stop(ctx.node.name(), false) ? 0 : 1);

        return null;
    };

    /** Shared cache used for rebalance observation, SQL and continuous queries. */
    static final String CACHE = "ru-scenario-cache";

    /** Implementation selected by the child JVM classpath. */
    private static final UpgradeApi API = new RollingUpgradeApi();

    /** Immutable control keys. Workloads use negative keys and WAL updates use a separate range. */
    private static final Set<Integer> CONTROL_KEYS = IntStream.range(0, PARTS * 4).boxed().collect(Collectors.toUnmodifiableSet());

    /** Keys updated for historical rebalance, disjoint from the immutable control data. */
    private static final Set<Integer> WAL_KEYS = CONTROL_KEYS.stream().map(key -> CONTROL_KEYS.size() + key)
        .collect(Collectors.toUnmodifiableSet());

    /** Publication barrier between client initialization and background threads. */
    private volatile boolean started;

    /** Server being stopped by the driver, or {@code null} outside the departure phase. */
    private volatile UUID departingSrv;

    /** Local instance supplied by the compatibility framework. */
    private transient IgniteEx node;

    /** Next key in the separate ranges reserved for Ignite ver. X and Ignite ver. Y clients. */
    private final AtomicInteger keys;

    /** Independent local copies of the test's operations, in registration order. */
    private final Workload[] workloads;

    /** Optional cluster-wide check, executed on one server. */
    private final Workload clusterCheck;

    /** Loopback listener open only during node startup. */
    private final int port;

    /** Timeout for one operation in the child JVM, in milliseconds. */
    private final int opTimeout;

    /** Token for verifying connections between this node and the test driver. */
    private final UUID token = UUID.randomUUID();

    /** Copy client workloads and the cluster check into this JVM. */
    RollingUpgradeNode(Workload[] workloads, Workload clusterCheck, boolean target, int port, int timeout) {
        this.workloads = workloads;
        this.clusterCheck = clusterCheck;
        this.port = port;
        opTimeout = Math.max(1, timeout / 2);
        keys = new AtomicInteger(target ? Integer.MIN_VALUE / 2 : Integer.MIN_VALUE);
    }

    /** @return Operation timeout, leaving the rest of the RPC deadline for failover and the response. */
    int operationTimeout() {
        return opTimeout;
    }

    /** @return Local Ignite instance used by the workloads. */
    IgniteEx node() {
        return node;
    }

    /** Set the expected departure before stopping a server and clear it after the offline checks. */
    Void departingServer(UUID id) {
        if (id != null)
            Assert.assertNotNull("Server missing before replacement: " + id, node.cluster().forServers().node(id));

        departingSrv = id;

        return null;
    }

    /** @return Server being stopped by the driver. */
    UUID departingServer() {
        return departingSrv;
    }

    /** @return Inter-version cache message types received by this server. */
    Set<String> receivedMessages() {
        return new HashSet<>(((TrafficSpi)node.configuration().getCommunicationSpi()).received);
    }

    /** Verify the original throw site against the Calcite build that executed this fragment. */
    IgniteBiTuple<AffinityTopologyVersion, String> fragmentFailure(UUID srvId, UUID qryId, long fragmentId) {
        return node.compute(node.cluster().forNodeId(srvId)).withNoFailover().withTimeout(opTimeout).call(() -> {
            IgniteEx srv = (IgniteEx)Ignition.localIgnite();
            TrafficSpi spi = (TrafficSpi)srv.configuration().getCommunicationSpi();
            FragmentFailure failure = spi.failures.remove(new Fragment(qryId, fragmentId));

            if (failure == null)
                return null;

            // Run the probe on a compute thread, outside the communication SPI and the failed query.
            GridCacheAdapter<?, ?> cache = srv.context().cache().internalCache(QueryWorkloads.PERSON);
            boolean rejected = cache != null && QueryWorkloads.topologyRejected(cache.context(), failure.site());

            return new IgniteBiTuple<>(rejected ? failure.ver() : null, failure.details());
        });
    }

    /** Track decoded inter-version cache traffic. */
    static void observeTraffic(IgniteConfiguration cfg) {
        cfg.setCommunicationSpi(new TrafficSpi());
    }

    /** {@inheritDoc} */
    @Override public void apply(Ignite ignite) {
        node = (IgniteEx)ignite;

        int channels = channelCount(node.configuration().isClientMode());

        for (int i = 0; i < channels; i++) {
            Thread thread = new Thread(this::serve, "ru-command-" + i);

            thread.setDaemon(true);

            thread.start();
        }
    }

    /** Reserve one channel for the scenario thread even when all periodic operations are blocked. */
    private int channelCount(boolean client) {
        int cnt = 1;

        if (client) {
            for (Workload workload : workloads) {
                if (workload instanceof PeriodicWorkload)
                    cnt++;
            }
        }

        return cnt;
    }

    /** Accept this node's connections on the test driver. */
    void acceptConnections(ServerSocket listener, List<Socket> sockets, boolean client) throws IOException {
        int cnt = channelCount(client);

        for (int i = 0; i < cnt; i++) {
            Socket sock = listener.accept();

            sockets.add(sock);
            sock.setSoTimeout(listener.getSoTimeout());
            sock.setTcpNoDelay(true);

            if (new DataInputStream(sock.getInputStream()).readLong() != token.getMostSignificantBits())
                throw new IOException("Unexpected RU node: " + sock.getRemoteSocketAddress());

            new DataOutputStream(sock.getOutputStream()).writeLong(token.getLeastSignificantBits());
        }
    }

    /** Execute calls from the test driver and return their results. */
    private void serve() {
        try (Socket sock = new Socket(InetAddress.getLoopbackAddress(), port)) {
            sock.setTcpNoDelay(true);

            new DataOutputStream(sock.getOutputStream()).writeLong(token.getMostSignificantBits());

            if (new DataInputStream(sock.getInputStream()).readLong() != token.getLeastSignificantBits())
                throw new IOException("Unexpected RU driver");

            while (true) {
                NodeCall<?> op = (NodeCall<?>)new ObjectInputStream(sock.getInputStream()).readObject();

                // Run inline to preserve channel ordering. FutureTask captures both exceptions and JUnit assertion
                // failures so the driver receives the original cause instead of an unexpected end of stream.
                FutureTask<?> call = new FutureTask<>(() -> op.apply(this));

                call.run();

                try {
                    send(sock, new Response<>(call.get(), null));
                }
                catch (ExecutionException e) {
                    send(sock, new Response<>(null, e.getCause()));
                }
            }
        }
        catch (Exception e) {
            node.log().error("RU driver connection failed", e);
        }
    }

    /** Start a fresh serialization stream per message so previous workloads and results are not retained. */
    private static void send(Socket sock, Serializable msg) throws IOException {
        ObjectOutputStream out = new ObjectOutputStream(new BufferedOutputStream(sock.getOutputStream()));

        out.writeObject(msg);
        out.flush();
    }

    /** Send a callback and read its result or failure from the same channel. */
    @SuppressWarnings("unchecked")
    static <T> Response<T> call(Socket sock, NodeCall<T> op) throws Exception {
        send(sock, op);

        // For STOP the process exit code is the response.
        if (op == STOP)
            return new Response<>(null, null);

        return (Response<T>)new ObjectInputStream(sock.getInputStream()).readObject();
    }

    /** Run the cluster-wide check on the selected server. */
    Void checkCluster() throws Exception {
        clusterCheck.check(this);

        return null;
    }

    /** Return the discovery generation only if the operation succeeded entirely within that generation. */
    Long attempt(int idx) throws Exception {
        Assert.assertTrue("Workloads have not started", started);

        return ((PeriodicWorkload)workloads[idx]).attempt(this);
    }

    /** Write the control data once before the first replacement. */
    private void seedCache() {
        IgniteCache<Integer, Integer> cache = node.createCache(new CacheConfiguration<Integer, Integer>(CACHE)
            .setAffinity(new RendezvousAffinityFunction(false, PARTS))
            .setBackups(1).setAtomicityMode(TRANSACTIONAL).setWriteSynchronizationMode(FULL_SYNC));

        cache.putAll(CONTROL_KEYS.stream().collect(Collectors.toMap(key -> key, key -> key)));
    }

    /** Generate WAL changes while a server is offline without overwriting control keys. */
    Void updateWalData(int gen) {
        IgniteCache<Integer, Integer> cache = node.cache(CACHE);

        cache.putAll(WAL_KEYS.stream().collect(Collectors.toMap(key -> key, key -> gen)));

        return null;
    }

    /** Verify the restored primary and backup copies without fetching a value from another server. */
    Void checkWalData(int gen) {
        IgniteCache<Integer, Integer> cache = node.cache(CACHE);
        Affinity<Integer> aff = node.affinity(CACHE);
        ClusterNode loc = node.localNode();

        int checked = 0;

        for (Integer key : WAL_KEYS) {
            if (!aff.isPrimaryOrBackup(loc, key))
                continue;

            Assert.assertEquals("WAL key " + key + " on " + loc.id(), Integer.valueOf(gen), cache.localPeek(key, CachePeekMode.ALL));

            checked++;
        }

        Assert.assertTrue("No local WAL keys on " + loc.id(), checked > 0);

        return null;
    }

    /** Verify every original value, including keys whose primary changed. */
    Void checkData() {
        Map<Integer, Integer> vals = node.<Integer, Integer>cache(CACHE).getAll(CONTROL_KEYS);

        for (Integer key : CONTROL_KEYS)
            Assert.assertEquals("Control key " + key, key, vals.get(key));

        return null;
    }

    /** Activate a persistent cluster before preparing workloads. */
    Void activate() {
        node.cluster().state(ClusterState.ACTIVE);

        return null;
    }

    /** Prepare shared data on the source client. */
    Void prepareWorkloads() {
        if (clusterCheck != null)
            clusterCheck.prepareOnClientX(this);
        else
            seedCache();

        for (Workload workload : workloads)
            workload.prepareOnClientX(this);

        return null;
    }

    /** Initialize workloads on this client. */
    Void startWorkloads() {
        for (Workload workload : workloads)
            workload.start(this);

        started = true;

        return null;
    }

    /** Release client-local workload resources. */
    Void stopWorkloads() {
        started = false;

        for (Workload workload : workloads)
            workload.stop();

        return null;
    }

    /** Clean up shared data on the remaining client. */
    Void finishWorkloads() {
        if (clusterCheck != null)
            clusterCheck.finish(this);

        for (Workload workload : workloads)
            workload.finish(this);

        return null;
    }

    /** Run a single workload's explicit probes on this client. */
    Void checkWorkload(int idx) throws Exception {
        workloads[idx].check(this);

        return null;
    }

    /** @return Whether this server coordinates discovery. */
    boolean coordinator() {
        return U.isLocalNodeCoordinator(node.context().discovery());
    }

    /** Enable RU before the Ignite ver. Y client joins. */
    Void enableUpgrade(String target) throws IgniteCheckedException {
        API.enable(node.context().rollingUpgrade(), target);

        return null;
    }

    /** Finalize the cluster version after upgrade or rollback. */
    Void finalizeUpgrade() throws IgniteCheckedException {
        API.finish(node.context().rollingUpgrade());

        return null;
    }

    /** @return Whether this node is in upgrade mode. */
    boolean upgradeEnabled() {
        return API.enabled(node.context().rollingUpgrade());
    }

    /** @return Whether the cluster has activated the complete feature set of the remaining build. */
    boolean finalized() {
        // Ignite 2.18 has no feature manager. Discovery membership verifies the version on every node.
        if (node.localNode().version().minor() == 18)
            return !upgradeEnabled();

        return node.context().localNodeFeatures().equals(node.context().rollingUpgrade().features().activeFeatures());
    }

    /** Persist the current partition counters before historical rebalance. */
    Void checkpoint() throws IgniteCheckedException {
        GridCacheDatabaseSharedManager db = (GridCacheDatabaseSharedManager)node.context().cache().context().database();

        db.forceCheckpoint("RU historical rebalance").futureFor(CheckpointState.FINISHED).get();

        return null;
    }

    /** @return Keys actually received by the rejoining server, summed across suppliers. */
    long receivedKeys(boolean historical) {
        String metric = historical ? "RebalancingHistReceivedKeys" : "RebalancingFullReceivedKeys";
        ObjectMetric<Map<UUID, Long>> keys = node.context().metric().registry(metricName(CACHE_GROUP_METRICS_PREFIX, CACHE))
            .findMetric(metric);

        return keys.value().values().stream().mapToLong(Long::longValue).sum();
    }

    /** @return Current discovery generation. */
    private long generation() {
        return node.cluster().topologyVersion();
    }

    /** Never use an arbitrary key as a fallback for missing coverage. */
    int nextKey(String cache, ClusterNode target) throws IgniteInterruptedCheckedException {
        if (target == null)
            return keys.getAndIncrement();

        Affinity<Integer> aff = node.affinity(cache);

        // The client can see a rejoining server before its local affinity assigns any primaries to it.
        Assert.assertTrue("No primary partitions [cache=" + cache + ", server=" + target.id() + ']',
            waitForCondition(() -> aff.primaryPartitions(target).length > 0, opTimeout));

        for (int i = 0; i < 10_000; i++) {
            int key = keys.getAndIncrement();

            if (aff.isPrimary(target, key))
                return key;
        }

        throw new IllegalStateException("No primary key [cache=" + cache + ", server=" + target.id() + ']');
    }

    /** Identify a node by process, consistent ID, client mode, version and build role. */
    static NodeIdentity identity(UUID id, Object consistentId, boolean client, IgniteProductVersion ver, String role) {
        return new NodeIdentity(id, consistentId, client, ver.major(), ver.minor(), ver.maintenance(), role);
    }

    /** Return the topology version only if the expected members were visible throughout the check. */
    Long topologyVersion(Set<NodeIdentity> expected) {
        long ver = generation();
        Set<NodeIdentity> actual = new HashSet<>();

        for (ClusterNode n : node.cluster().nodes())
            actual.add(identity(n.id(), n.consistentId(), n.isClient(), n.version(), n.attribute("ru.build.role")));

        return ver == generation() && expected.equals(actual) ? ver : null;
    }

    /** Check partition exchange and, when requested, local rebalance completion. */
    boolean ready(long top, boolean rebalance) throws IgniteCheckedException {
        GridDhtPartitionsExchangeFuture exchange = node.context().cache().context().exchange().lastTopologyFuture();

        if (generation() != top || exchange == null || !exchange.isDone() || exchange.topologyVersion().topologyVersion() < top)
            return false;

        exchange.get();

        if (!rebalance)
            return true;

        for (CacheGroupContext grp : node.context().cache().cacheGroups()) {
            IgniteInternalFuture<Boolean> fut = grp.preloader().rebalanceFuture();

            if (!fut.isDone() || !Boolean.TRUE.equals(fut.get()))
                return false;
        }

        return true;
    }

    /** Common compile-time contract for both versions of the RU processor adapter. */
    interface UpgradeApi {
        /** Enable RU towards Ignite ver. Y. Only Ignite 2.18 requires an explicit target version. */
        void enable(RollingUpgradeProcessor proc, String target) throws IgniteCheckedException;

        /** Leave RU mode after upgrade or rollback. */
        void finish(RollingUpgradeProcessor proc) throws IgniteCheckedException;

        /** @return Whether RU is enabled. */
        boolean enabled(RollingUpgradeProcessor proc);
    }

    /** A query can have several fragments on the same server. */
    private record Fragment(UUID queryId, long fragmentId) { }

    /** The original exception identifies the failed check. Exchange state at send time is diagnostic only. */
    private record FragmentFailure(AffinityTopologyVersion ver, StackTraceElement site, String details) { }

    /** Observe replicated workload writes and the topology of remote Calcite fragments. */
    private static class TrafficSpi extends TcpCommunicationSpi {
        /** Distinct message classes, without retaining payloads. */
        private final Set<String> received = ConcurrentHashMap.newKeySet();

        /** Successful fragments have no error response. Bound the history and retain only their versions. */
        private final Map<Fragment, AffinityTopologyVersion> fragments = new GridBoundedConcurrentLinkedHashMap<>(256);

        /** Fragment version and server exchange details captured before returning a reservation error. */
        private final Map<Fragment, FragmentFailure> failures = new GridBoundedConcurrentLinkedHashMap<>(32);

        /** Record decoded requests before handing them to Ignite. */
        @Override protected void notifyListener(UUID sndId, Message msg, IgniteRunnable msgC) {
            if (msg instanceof GridIoMessage io && io.message() instanceof QueryStartRequest req)
                fragments.put(new Fragment(req.queryId(), req.fragmentId()), req.topologyVersion());
            else if (msg instanceof GridIoMessage io && workloadWrite(io.message())) {
                ClusterNode snd = getSpiContext().node(sndId);

                if (snd != null && !snd.isClient()
                    && snd.version().compareToIgnoreTimestamp(getSpiContext().localNode().version()) != 0)
                    received.add(io.message().getClass().getSimpleName());
            }

            super.notifyListener(sndId, msg, msgC);
        }

        /** Associate the original topology exception with the exact request before it crosses the wire. */
        @Override public void sendMessage(ClusterNode node, Message msg, IgniteInClosure<IgniteException> ackC) {
            if (msg instanceof GridIoMessage io && io.message() instanceof CalciteErrorMessage err
                && err.error() instanceof ClusterTopologyException cause) {
                Fragment id = new Fragment(err.queryId(), err.fragmentId());
                AffinityTopologyVersion ver = fragments.remove(id);
                StackTraceElement[] trace = cause.getStackTrace();
                GridCacheAdapter<?, ?> cache = ignite.context().cache().internalCache(QueryWorkloads.PERSON);

                if (ver != null && cache != null && trace.length > 0) {
                    GridDhtTopologyFuture fut = cache.context().topology().topologyVersionFuture();
                    AffinityTopologyVersion ready = fut.isDone() && fut.error() == null ? fut.topologyVersion() : null;
                    AffinityTopologyVersion changed = ignite.context().cache().context().exchange()
                        .lastAffinityChangedTopologyVersion(fut.initialVersion());

                    failures.put(id, new FragmentFailure(ver, trace[0], "fragmentVer=" + ver + ", site=" + trace[0]
                        + ", serverInitial=" + fut.initialVersion() + ", serverReady=" + ready + ", lastAffinityChange=" + changed));
                }
            }

            super.sendMessage(node, msg, ackC);
        }

        /** @return Whether this request carries an atomic update or transactional writes for a workload cache. */
        private static boolean workloadWrite(Message msg) {
            if (msg instanceof GridDhtAtomicAbstractUpdateRequest req)
                return req.cacheId() == workloadCacheId(ATOMIC);

            return msg instanceof GridDhtTxPrepareRequest req && req.writes() != null
                && req.writes().stream().anyMatch(entry -> entry.cacheId() == workloadCacheId(TRANSACTIONAL));
        }
    }

    /** Compare release numbers independently of build timestamps and revision hashes. */
    record NodeIdentity(UUID id, Object consistentId, boolean client, int major, int minor, int patch, String role)
        implements Serializable { }

    /** Remote operation with a typed result, or {@link Void} for operations without a result. */
    @FunctionalInterface
    interface NodeCall<T> extends Serializable {
        /** Execute on the remote node. */
        T apply(RollingUpgradeNode ctx) throws Exception;
    }

    /** Result or original failure of a single remote call. */
    record Response<T>(T result, Throwable error) implements Serializable { }
}

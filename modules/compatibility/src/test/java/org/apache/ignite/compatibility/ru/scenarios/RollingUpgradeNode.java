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

import java.io.ByteArrayInputStream;
import java.io.ObjectInputStream;
import java.io.Serializable;
import java.util.Base64;
import java.util.Collection;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.affinity.Affinity;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.compatibility.testframework.junits.IgniteCompatibilityNodeRunner;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.internal.IgniteInterruptedCheckedException;
import org.apache.ignite.internal.TestRecordingCommunicationSpi;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.cache.CacheGroupContext;
import org.apache.ignite.internal.processors.cache.GridCacheUtils;
import org.apache.ignite.internal.processors.cache.distributed.dht.preloader.GridDhtPartitionDemandMessage;
import org.apache.ignite.internal.processors.cache.distributed.dht.preloader.GridDhtPartitionsExchangeFuture;
import org.apache.ignite.internal.processors.cache.persistence.CheckpointState;
import org.apache.ignite.internal.processors.cache.persistence.GridCacheDatabaseSharedManager;
import org.apache.ignite.internal.util.typedef.X;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteInClosure;
import org.apache.ignite.lang.IgniteProductVersion;

import static org.apache.ignite.cache.CacheAtomicityMode.TRANSACTIONAL;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/**
 * Runs in the remote node's JVM. Receives commands from the test process, executes them on the node
 * and sends back the result or an error.
 */
class RollingUpgradeNode implements IgniteInClosure<Ignite> {
    /** Stop the child JVM and report the result through its exit code. */
    static final NodeCall STOP = ctx -> {
        System.exit(Ignition.stop(ctx.node.name(), false) ? 0 : 1);

        return null;
    };

    /** Shared cache used for rebalance observation, SQL and continuous queries. */
    static final String CACHE = "ru-scenario-cache";

    /** Server-local demand counters installed before startup. Each JVM hosts exactly one node. */
    private static final AtomicInteger FULL = new AtomicInteger();

    /** Historical partition demands. */
    private static final AtomicInteger HISTORICAL = new AtomicInteger();

    /** Local instance supplied by the compatibility framework. */
    private transient IgniteEx node;

    /** Disjoint negative key ranges on X and Y. */
    private final AtomicInteger keys;

    /** Independent local copies of the test's operations, in registration order. */
    private final Workload[] workloads;

    /** Optional cluster-wide check, executed on one server. */
    private final Workload clusterCheck;

    /** Copy client workloads and the cluster check into this JVM. */
    RollingUpgradeNode(Workload[] workloads, Workload clusterCheck, boolean target) {
        this.workloads = workloads;
        this.clusterCheck = clusterCheck;
        keys = new AtomicInteger(target ? Integer.MIN_VALUE / 2 : Integer.MIN_VALUE);
    }

    /** @return Local Ignite instance used by the workloads. */
    IgniteEx node() {
        return node;
    }

    /** Track actual requests, not just the configured preference. */
    static void observeRebalance(IgniteConfiguration cfg) {
        TestRecordingCommunicationSpi spi = new TestRecordingCommunicationSpi();

        spi.record((node, msg) -> {
            if (msg instanceof GridDhtPartitionDemandMessage demand && demand.groupId() == GridCacheUtils.cacheId(CACHE)
                && demand.partitions() != null) {
                FULL.addAndGet(demand.partitions().fullSet().size());
                HISTORICAL.addAndGet(demand.partitions().historicalMap().size());
            }

            return false;
        });

        cfg.setCommunicationSpi(spi);
    }

    /** {@inheritDoc} */
    @Override public void apply(Ignite ignite) {
        node = (IgniteEx)ignite;

        // Reserve a worker for topology checks even if every periodic operation is blocked in an API call.
        int threads = node.configuration().isClientMode() ? workloads.length + 1 : 2;
        ExecutorService pool = Executors.newFixedThreadPool(threads, r -> {
            Thread thread = new Thread(r, "ru-command");

            thread.setDaemon(true);

            return thread;
        });

        IgniteCompatibilityNodeRunner.setParentLineHandler(line -> {
            if (line.startsWith("RU ")) {
                String[] args = line.split(" ", 3);

                pool.execute(() -> respond(args[1], args[2]));
            }
        });
    }

    /** Run the test's callback against this JVM's live node and workloads. */
    private void respond(String id, String payload) {
        String prefix = "[Compatibility] RU " + id;

        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(Base64.getDecoder().decode(payload)))) {
            NodeCall call = (NodeCall)in.readObject();

            X.println(prefix + " OK " + call.apply(this));
        }
        catch (Throwable e) {
            node.log().error("Failed to execute test callback: " + id, e);
            X.println(prefix + " ERROR " + e);
        }
    }

    /** A request can still use the previous affinity assignment after discovery reports a departure. */
    boolean serverLeft(AffinityTopologyVersion before) throws IgniteInterruptedCheckedException {
        Collection<ClusterNode> nodes = node.cluster().topology(before.topologyVersion());

        return nodes != null && waitForCondition(() -> nodes.stream()
            .anyMatch(n -> !n.isClient() && node.cluster().node(n.id()) == null), 1_000);
    }

    /** Calcite can lose a partition reservation during a join or a DDL exchange as well as on departure. */
    boolean exchangeStarted(AffinityTopologyVersion before) throws IgniteInterruptedCheckedException {
        return waitForCondition(() -> {
            GridDhtPartitionsExchangeFuture fut = node.context().cache().context().exchange().lastTopologyFuture();

            return fut != null && fut.initialVersion().compareTo(before) > 0;
        }, 1_000);
    }

    /** Run the cluster-wide check on the selected server. */
    Object checkCluster() throws Exception {
        return attempt(clusterCheck);
    }

    /** Return the discovery generation only if the operation succeeded entirely within that generation. */
    Object attempt(int idx) throws Exception {
        long top = generation();
        Object res = attempt(workloads[idx]);

        if (Boolean.FALSE.equals(res))
            throw new IllegalStateException("Incorrect workload result [index=" + idx + ", topology=" + top + ']');

        return Boolean.TRUE.equals(res) && generation() == top ? top : "interrupted";
    }

    /** Only confirmed topology interruptions may be retried. */
    private Object attempt(Workload workload) throws Exception {
        AffinityTopologyVersion before = node.context().cache().context().exchange().readyAffinityVersion();

        try {
            if (workload instanceof Workload.Periodic periodic)
                return periodic.run(this, null);

            workload.check(this);

            return true;
        }
        catch (Exception e) {
            if (!workload.interrupted(this, e, before))
                throw e;

            X.println("[Compatibility] Interrupted " + workload.getClass().getSimpleName() + ": " + e);

            return "interrupted";
        }
    }

    /** Seed the shared transactional cache for rebalance, CQ, SQL or snapshots. */
    void seedCache() {
        IgniteCache<Integer, Integer> cache = node.getOrCreateCache(new CacheConfiguration<Integer, Integer>(CACHE)
            .setBackups(1).setAtomicityMode(TRANSACTIONAL));

        for (int i = 0; i < 1_000; i++)
            cache.put(i, i);
    }

    /** Activate a persistent cluster before preparing workloads. */
    void activate() {
        node.cluster().state(ClusterState.ACTIVE);
    }

    /** Prepare shared data on the source client. */
    void prepareWorkloads() {
        if (clusterCheck != null)
            clusterCheck.prepare(this);

        for (Workload workload : workloads)
            workload.prepare(this);
    }

    /** Register subscriptions on this client. */
    void startWorkloads() {
        for (Workload workload : workloads)
            workload.start(this);
    }

    /** Release subscriptions on the client that registered them. */
    void stopWorkloads() {
        for (Workload workload : workloads)
            workload.stop();
    }

    /** Clean up shared data on the remaining client. */
    void finishWorkloads() {
        if (clusterCheck != null)
            clusterCheck.finish(this);

        for (Workload workload : workloads)
            workload.finish(this);
    }

    /** Run a single workload's explicit probes on this client. */
    void checkWorkload(int idx) throws Exception {
        workloads[idx].check(this);
    }

    /** @return Whether this server coordinates discovery. */
    boolean coordinator() {
        return U.isLocalNodeCoordinator(node.context().discovery());
    }

    /** Enable RU before the target client joins. */
    void enableUpgrade() throws IgniteCheckedException {
        node.context().rollingUpgrade().enableVersionUpgrade();
    }

    /** Finalize the cluster version after upgrade or rollback. */
    void finalizeUpgrade() throws IgniteCheckedException {
        node.context().rollingUpgrade().finalizeClusterVersion();
    }

    /** @return Whether this node is in upgrade mode. */
    boolean upgradeEnabled() {
        return node.context().rollingUpgrade().isVersionUpgradeEnabled();
    }

    /** @return Whether the cluster has activated the complete feature set of the remaining build. */
    boolean finalized() {
        return node.context().localNodeFeatures().equals(node.context().rollingUpgrade().features().activeFeatures());
    }

    /** Persist the current partition counters before historical rebalance. */
    void checkpoint() throws IgniteCheckedException {
        GridCacheDatabaseSharedManager db = (GridCacheDatabaseSharedManager)node.context().cache().context().database();

        db.forceCheckpoint("RU historical rebalance").futureFor(CheckpointState.FINISHED).get();
    }

    /** @return Whether the rejoining server requested the expected transfer. */
    boolean observedRebalance(boolean historical) {
        return (historical ? HISTORICAL : FULL).get() > 0;
    }

    /** @return Current discovery generation. */
    long generation() {
        return node.cluster().topologyVersion();
    }

    /** Never use an arbitrary key as a fallback for missing coverage. */
    int nextKey(String cache, ClusterNode target) {
        if (target == null)
            return keys.getAndIncrement();

        Affinity<Integer> aff = node.affinity(cache);

        for (int i = 0; i < 10_000; i++) {
            int key = keys.getAndIncrement();

            if (aff.isPrimary(target, key))
                return key;
        }

        throw new IllegalStateException("No primary key [cache=" + cache + ", server=" + target.id() + ']');
    }

    /** Identify a node by process, consistent ID, client mode, version and build role. */
    static String identity(UUID id, Object consistentId, boolean client, IgniteProductVersion ver, String role) {
        return id + "," + consistentId + "," + client + "," + ver.major() + "." + ver.minor() + "." + ver.maintenance() + "," + role;
    }

    /** Return the topology version only if the expected members were visible throughout the check. */
    String topologyVersion(Set<String> expected) {
        long ver = generation();
        Set<String> actual = new HashSet<>();

        for (ClusterNode n : node.cluster().nodes())
            actual.add(identity(n.id(), n.consistentId(), n.isClient(), n.version(), n.attribute("ru.build.role")));

        return ver == generation() && expected.equals(actual) ? Long.toString(ver) : "changing";
    }

    /** Check exchange and local rebalance completion. */
    boolean ready() throws IgniteCheckedException {
        GridDhtPartitionsExchangeFuture exchange = node.context().cache().context().exchange().lastTopologyFuture();

        if (exchange == null || !exchange.isDone() || exchange.topologyVersion().topologyVersion() < node.cluster().topologyVersion())
            return false;

        exchange.get();

        for (CacheGroupContext grp : node.context().cache().cacheGroups()) {
            IgniteInternalFuture<Boolean> fut = grp.preloader().rebalanceFuture();

            if (!fut.isDone() || !Boolean.TRUE.equals(fut.get()))
                return false;
        }

        return true;
    }

    /** Only the callback crosses the process boundary. The node and its resources stay in this JVM. */
    @FunctionalInterface
    interface NodeCall extends Serializable {
        /** Execute on the remote node. */
        Object apply(RollingUpgradeNode ctx) throws Exception;
    }
}

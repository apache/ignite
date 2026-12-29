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

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.Ignition;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.CachePeekMode;
import org.apache.ignite.cache.affinity.Affinity;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.client.ClientAffinityConfiguration;
import org.apache.ignite.client.ClientCache;
import org.apache.ignite.client.ClientCacheConfiguration;
import org.apache.ignite.client.ClientTransaction;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.NodeConfiguration;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.RebalanceTransferMode;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.IgniteInterruptedCheckedException;
import org.apache.ignite.internal.managers.communication.GridIoMessage;
import org.apache.ignite.internal.processors.cache.GridCacheUtils;
import org.apache.ignite.internal.processors.cache.distributed.dht.GridDhtTxPrepareRequest;
import org.apache.ignite.internal.processors.cache.distributed.dht.atomic.GridDhtAtomicAbstractUpdateRequest;
import org.apache.ignite.internal.processors.cache.persistence.CheckpointState;
import org.apache.ignite.internal.processors.cache.persistence.GridCacheDatabaseSharedManager;
import org.apache.ignite.internal.processors.odbc.ClientListenerProcessor;
import org.apache.ignite.internal.util.typedef.T2;
import org.apache.ignite.lang.IgniteRunnable;
import org.apache.ignite.plugin.extensions.communication.Message;
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi;
import org.apache.ignite.spi.metric.ObjectMetric;
import org.apache.ignite.transactions.Transaction;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;

import static org.apache.ignite.cache.CacheAtomicityMode.ATOMIC;
import static org.apache.ignite.cache.CacheAtomicityMode.TRANSACTIONAL;
import static org.apache.ignite.cache.CacheWriteSynchronizationMode.FULL_SYNC;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.IN_MEM_REGION;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.PARTS;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.RebalanceTransferMode.AUTO;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.RebalanceTransferMode.FULL;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.RebalanceTransferMode.HISTORICAL;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.SERVER_COUNT;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.consistentId;
import static org.apache.ignite.internal.processors.cache.CacheGroupMetricsImpl.CACHE_GROUP_METRICS_PREFIX;
import static org.apache.ignite.internal.processors.metric.impl.MetricUtils.metricName;
import static org.apache.ignite.testframework.GridTestUtils.runMultiThreaded;

/** Tests cache operations, transactions and partition transfers during server replacements. */
public class RollingUpgradeCacheTest extends AbstractRollingUpgradeTest {
    /** Upgrade scenario prefix. */
    private static final String RU_PREFIX = "RU_";

    /** Rollback scenario prefix. */
    private static final String RD_PREFIX = "RD_";

    /** Cache used to check that a rejoining server retains existing data and receives missed updates. */
    private static final String CACHE = "ru-scenario-cache";

    /** Keys whose original values must survive every server replacement. */
    private static final Set<Integer> CONTROL_KEYS = IntStream.range(0, PARTS * 4).boxed().collect(Collectors.toUnmodifiableSet());

    /**
     * Keys updated while a server is offline to generate WAL history for historical rebalance.
     * A separate key range keeps the values of {@link #CONTROL_KEYS} unchanged.
     */
    private static final Set<Integer> WAL_KEYS = CONTROL_KEYS.stream().map(key -> CONTROL_KEYS.size() + key)
        .collect(Collectors.toUnmodifiableSet());

    /**
     * Value written to all {@link #WAL_KEYS} while a server is offline. Each replacement uses a new value
     * so the test can distinguish the latest updates from stale copies on disk.
     */
    private int walGeneration;

    /** Cache modes and replacement policy for this run. */
    @Parameter(1)
    public Scenario scenario;

    /**
     * Selects both directions with {@code -Dru.scenarios=IN_MEMORY} or a specific direction for each scenario,
     * e.g. {@code -Dru.scenarios=RU_IN_MEMORY,RD_PDS_ATOMIC}.
     *
     * @return Selected cache scenarios and upgrade directions.
     */
    @Parameters(name = "rollback={0}, scenario={1}")
    public static List<Object[]> parameters() {
        Map<String, Object[]> params = new LinkedHashMap<>();

        for (boolean rollback : List.of(false, true)) {
            String prefix = rollback ? RD_PREFIX : RU_PREFIX;

            for (Scenario scenario : Scenario.values())
                params.put(prefix + scenario.name(), new Object[] {rollback, scenario});
        }

        String selected = System.getProperty("ru.scenarios");

        if (selected == null)
            return new ArrayList<>(params.values());

        Set<Object[]> res = new LinkedHashSet<>();

        for (String entry : selected.split(",", -1)) {
            String name = entry.trim();
            boolean found = false;

            for (String key : List.of(name, RU_PREFIX + name, RD_PREFIX + name)) {
                if (params.containsKey(key)) {
                    res.add(params.get(key));
                    found = true;
                }
            }

            if (!found)
                throw new IllegalArgumentException("Unknown RU/RD scenario: " + name + "; expected one of " + params.keySet());
        }

        return new ArrayList<>(res);
    }

    /** Verifies cache operations and data through server replacements. */
    @Test
    public void testRollingUpgrade() throws Exception {
        List<Workload> loads = new ArrayList<>();

        loads.add(new ControlData());

        for (CacheAtomicityMode mode : scenario.modes) {
            loads.add(new CacheWorkload(mode));
            loads.add(new CacheLifecycleWorkload(mode));
            loads.add(new ThinCacheWorkload(mode));

            if (scenario.storage == Storage.MIXED)
                loads.add(new CacheWorkload("ru-in-mem-cache", mode, IN_MEM_REGION));
        }

        RollingUpgradeConfig cfg = new RollingUpgradeConfig(scenario.storage, scenario.waitForRebalance, scenario.transfer);

        runScenario(cfg, null, loads.toArray(new Workload[0]));
    }

    /** {@inheritDoc} */
    @Override protected void beforeServerStop() throws Exception {
        if (scenario.transfer != HISTORICAL)
            return;

        runMultiThreaded(i -> remoteRun(i + 1, RollingUpgradeCacheTest::checkpoint), SERVER_COUNT, "ru-checkpoint");
    }

    /** {@inheritDoc} */
    @Override protected void afterServerStop(int idx, boolean upgrade) {
        // While the second server is offline, the first runs Y and the last still runs X.
        // Observations show that the two versions exchanged writes by this point, including before this stop.
        if (scenario.waitForRebalance && upgrade && idx == 2) {
            Set<String> receivedOnX = remoteCall(SERVER_COUNT, CacheTrafficSpi::receivedMessages);
            Set<String> receivedOnY = remoteCall(1, CacheTrafficSpi::receivedMessages);

            if (log.isInfoEnabled())
                log.info("Inter-version cache messages [X to Y=" + receivedOnY + ", Y to X=" + receivedOnX + ']');

            assertFalse("No cache traffic from Ignite ver. X to Ignite ver. Y", receivedOnY.isEmpty());
            assertFalse("No cache traffic from Ignite ver. Y to Ignite ver. X", receivedOnX.isEmpty());
        }

        if (scenario.transfer == FULL)
            clearServerStorage(idx);
        else if (scenario.transfer == HISTORICAL) {
            int gen = ++walGeneration;

            remoteRun(CLIENT_X, ctx -> updateWalData(ctx, gen));
        }
    }

    /** {@inheritDoc} */
    @Override protected void afterRebalance(int idx) {
        if (scenario.transfer == AUTO)
            return;

        boolean historical = scenario.transfer == HISTORICAL;
        int gen = walGeneration;

        T2<Long, Long> received = remoteCall(idx, ctx -> {
            long full = receivedKeys(ctx, false);
            long hist = receivedKeys(ctx, true);

            // The metric confirms that rebalance used WAL history. Check that the server also applied the missed updates.
            if (historical && hist > 0)
                checkWalData(ctx, gen);

            return new T2<>(full, hist);
        });

        long full = received.get1();
        long hist = received.get2();

        String desc = "Rebalance [server=" + consistentId(idx) + ", expected=" + scenario.transfer
            + ", full=" + full + ", hist=" + hist + ']';

        if (log.isInfoEnabled())
            log.info(desc);

        // New partitions may need a full transfer alongside historical ones. A complete fallback is not historical.
        if (historical)
            assertTrue(desc, hist > 0);
        else
            assertTrue(desc, full > 0 && hist == 0);
    }

    /** {@inheritDoc} */
    @Override protected NodeConfiguration nodeConfiguration(
        RollingUpgradeConfig cfg,
        int idx,
        boolean target,
        String dir,
        boolean bootstrap
    ) {
        // Ignite checks the SPI class on both sides. Only the servers need to record traffic.
        return cfg.waitForRebalance()
            ? new CacheNodeConfiguration(cfg, idx, target, dir, bootstrap)
            : super.nodeConfiguration(cfg, idx, target, dir, bootstrap);
    }

    /** @return Cache name shared by the clients and the replication observer. */
    private static String workloadCacheName(CacheAtomicityMode mode) {
        return "ru-simple-" + mode;
    }

    /** Persists partition counters before shutdown to establish a starting point for historical rebalance. */
    private static void checkpoint(RollingUpgradeNode ctx) throws IgniteCheckedException {
        GridCacheDatabaseSharedManager db = (GridCacheDatabaseSharedManager)ctx.node().context().cache().context().database();

        db.forceCheckpoint("RU historical rebalance").futureFor(CheckpointState.FINISHED).get();
    }

    /** Updates cache entries while a server is offline so it must catch up when it rejoins. */
    private static void updateWalData(RollingUpgradeNode ctx, int gen) {
        ctx.node().<Integer, Integer>cache(CACHE).putAll(WAL_KEYS.stream().collect(Collectors.toMap(key -> key, key -> gen)));
    }

    /**
     * Verifies that the rejoining server applied the latest updates to its primary and backup partitions.
     * Uses {@code localPeek} because a read from another server could hide a missing or stale local copy.
     */
    private static void checkWalData(RollingUpgradeNode ctx, int gen) {
        IgniteCache<Integer, Integer> cache = ctx.node().cache(CACHE);
        Affinity<Integer> aff = ctx.node().affinity(CACHE);
        ClusterNode loc = ctx.node().localNode();

        int checked = 0;

        for (Integer key : WAL_KEYS) {
            if (!aff.isPrimaryOrBackup(loc, key))
                continue;

            Assert.assertEquals("WAL key " + key + " on " + loc.id(), Integer.valueOf(gen), cache.localPeek(key, CachePeekMode.ALL));

            checked++;
        }

        Assert.assertTrue("No local WAL keys on " + loc.id(), checked > 0);
    }

    /** @return Keys received by the rejoining server, summed across suppliers. */
    private static long receivedKeys(RollingUpgradeNode ctx, boolean historical) {
        String metric = historical ? "RebalancingHistReceivedKeys" : "RebalancingFullReceivedKeys";

        ObjectMetric<Map<UUID, Long>> keys = ctx.node().context().metric().registry(metricName(CACHE_GROUP_METRICS_PREFIX, CACHE))
            .findMetric(metric);

        return keys.value().values().stream().mapToLong(Long::longValue).sum();
    }

    /** @return Configuration shared by workload and temporary caches. */
    private static CacheConfiguration<Integer, Integer> cacheConfiguration(String name, CacheAtomicityMode mode) {
        // The next read may reach a backup or a newly promoted primary immediately after a write or remove.
        return new CacheConfiguration<Integer, Integer>(name).setBackups(1).setAtomicityMode(mode)
            .setAffinity(new RendezvousAffinityFunction(false, PARTS))
            .setWriteSynchronizationMode(FULL_SYNC);
    }

    /** Selects a surviving primary for new transactions. This workload does not test recovery from loss of the transaction primary. */
    private static @Nullable ClusterNode writeTarget(
        RollingUpgradeNode ctx,
        String cache,
        CacheAtomicityMode mode,
        @Nullable ClusterNode target
    ) {
        UUID leaving = ctx.departingServer();

        if (target != null || mode != TRANSACTIONAL || leaving == null)
            return target;

        Affinity<Integer> aff = ctx.node().affinity(cache);

        for (ClusterNode srv : ctx.node().cluster().forServers().nodes()) {
            if (!leaving.equals(srv.id()) && aff.primaryPartitions(srv).length > 0)
                return srv;
        }

        throw new IllegalStateException("No remaining primary for cache " + cache);
    }

    /** Verifies the binary field without deserializing the value. */
    private static void checkBinary(Integer key, BinaryObject val) {
        Assert.assertNotNull(val);
        Assert.assertEquals(key, val.field("value"));
    }

    /** Persistent scenarios run separately for each cache mode to stay within the test timeout. */
    enum Scenario {
        /** In-memory caches with rebalance between replacements. */
        IN_MEMORY(Storage.IN_MEMORY, AUTO, true, ATOMIC, TRANSACTIONAL),

        /** In-memory caches with timed replacements. */
        IN_MEMORY_TIMER(Storage.IN_MEMORY, AUTO, false, ATOMIC, TRANSACTIONAL),

        /** Persistent atomic cache with a full transfer into a clean replacement server. */
        PDS_ATOMIC(Storage.PDS, FULL, true, ATOMIC),

        /** Atomic caches in both regions. */
        MIXED_ATOMIC(Storage.MIXED, HISTORICAL, true, ATOMIC),

        /** Persistent transactional cache with a full transfer into a clean replacement server. */
        PDS_TRANSACTIONAL(Storage.PDS, FULL, true, TRANSACTIONAL),

        /** Transactional caches in both regions. */
        MIXED_TRANSACTIONAL(Storage.MIXED, HISTORICAL, true, TRANSACTIONAL);

        /** Server storage layout. */
        private final Storage storage;

        /** Expected transfer kind. */
        private final RebalanceTransferMode transfer;

        /** Whether to wait for rebalance before the next replacement. */
        private final boolean waitForRebalance;

        /** Cache modes exercised by both client APIs. */
        private final List<CacheAtomicityMode> modes;

        /** Creates a cache scenario. */
        Scenario(Storage storage, RebalanceTransferMode transfer, boolean waitForRebalance, CacheAtomicityMode... modes) {
            this.storage = storage;
            this.transfer = transfer;
            this.waitForRebalance = waitForRebalance;
            this.modes = List.of(modes);
        }
    }

    /** Installs the workload traffic observer in the child JVM. */
    private static class CacheNodeConfiguration extends NodeConfiguration {
        /** Configures a node for a cache scenario that checks inter-version writes. */
        private CacheNodeConfiguration(RollingUpgradeConfig cfg, int idx, boolean target, String dir, boolean bootstrap) {
            super(cfg, idx, target, dir, bootstrap);
        }

        /** {@inheritDoc} */
        @Override public void apply(IgniteConfiguration cfg) {
            super.apply(cfg);

            TcpCommunicationSpi spi = (TcpCommunicationSpi)cfg.getCommunicationSpi();

            cfg.setCommunicationSpi(new CacheTrafficSpi(spi, !cfg.isClientMode()));
        }
    }

    /** Records replicated workload writes received from servers running another Ignite version. */
    private static class CacheTrafficSpi extends TcpCommunicationSpi {
        /** ID of the atomic workload cache. */
        private static final int ATOMIC_CACHE_ID = GridCacheUtils.cacheId(workloadCacheName(ATOMIC));

        /** ID of the transactional workload cache. */
        private static final int TX_CACHE_ID = GridCacheUtils.cacheId(workloadCacheName(TRANSACTIONAL));

        /** Whether this node records incoming workload messages. */
        private final boolean observe;

        /** Message types received since this server started. */
        private final Set<String> received = ConcurrentHashMap.newKeySet();

        /** Preserves the test framework's TCP port settings and no-delay flag. */
        private CacheTrafficSpi(TcpCommunicationSpi spi, boolean observe) {
            this.observe = observe;

            setLocalPort(spi.getLocalPort());
            setLocalPortRange(spi.getLocalPortRange());
            setTcpNoDelay(spi.isTcpNoDelay());
        }

        /** @return Inter-version cache message types received by the server since startup. */
        private static Set<String> receivedMessages(RollingUpgradeNode ctx) {
            return new HashSet<>(((CacheTrafficSpi)ctx.node().configuration().getCommunicationSpi()).received);
        }

        /** Records decoded workload messages before handing them to Ignite. */
        @Override protected void notifyListener(UUID sndId, Message msg, IgniteRunnable msgC) {
            if (observe && msg instanceof GridIoMessage io && workloadWrite(io.message())) {
                ClusterNode snd = getSpiContext().node(sndId);

                if (snd != null && !snd.isClient() && snd.version().compareToIgnoreTimestamp(getSpiContext().localNode().version()) != 0)
                    received.add(io.message().getClass().getSimpleName());
            }

            super.notifyListener(sndId, msg, msgC);
        }

        /** @return Whether the message carries a replicated write for either workload cache. */
        private static boolean workloadWrite(Message msg) {
            if (msg instanceof GridDhtAtomicAbstractUpdateRequest req)
                return req.cacheId() == ATOMIC_CACHE_ID;

            return msg instanceof GridDhtTxPrepareRequest req && req.writes() != null
                && req.writes().stream().anyMatch(entry -> entry.cacheId() == TX_CACHE_ID);
        }
    }

    /** Seeds the control cache and checks that its original data survives through finalization. */
    private static class ControlData extends Workload {
        /** {@inheritDoc} */
        @Override void prepareOnClientX(RollingUpgradeNode ctx) {
            ctx.node().getOrCreateCache(cacheConfiguration(CACHE, TRANSACTIONAL))
                .putAll(CONTROL_KEYS.stream().collect(Collectors.toMap(key -> key, key -> key)));
        }

        /** {@inheritDoc} */
        @Override void check(RollingUpgradeNode ctx) {
            Map<Integer, Integer> vals = ctx.node().<Integer, Integer>cache(CACHE).getAll(CONTROL_KEYS);

            for (Integer key : CONTROL_KEYS)
                Assert.assertEquals("Control key " + key, key, vals.get(key));
        }

        /** {@inheritDoc} */
        @Override void finish(RollingUpgradeNode ctx) {
            check(ctx);
        }
    }

    /** Individual and bulk writes to a cache of one atomicity mode. */
    private static class CacheWorkload extends PeriodicWorkload {
        /** Cache name. */
        private final String name;

        /** Cache mode. */
        private final CacheAtomicityMode mode;

        /** Data region for explicit transactions. */
        private final String region;

        /** @param mode Atomicity mode for individual operations. */
        private CacheWorkload(CacheAtomicityMode mode) {
            this(workloadCacheName(mode), mode, null);
        }

        /** Cache operations in the selected data region. */
        private CacheWorkload(String name, CacheAtomicityMode mode, @Nullable String region) {
            this.name = name;
            this.mode = mode;
            this.region = region;
        }

        /** {@inheritDoc} */
        @Override void prepareOnClientX(RollingUpgradeNode ctx) {
            ctx.node().getOrCreateCache(cacheConfiguration(name, mode).setDataRegionName(region));
        }

        /** {@inheritDoc} */
        @Override protected Collection<ClusterNode> targets(RollingUpgradeNode ctx) {
            return ctx.primaryServers(name);
        }

        /** {@inheritDoc} */
        @Override boolean run(RollingUpgradeNode ctx, @Nullable ClusterNode target) throws IgniteInterruptedCheckedException {
            IgniteCache<Integer, Integer> cache = ctx.node().cache(name);
            IgniteCache<Integer, BinaryObject> binary = cache.withKeepBinary();

            ClusterNode primary = writeTarget(ctx, name, mode, target);

            Integer key1 = ctx.nextKey(name, primary);
            Integer key2 = ctx.nextKey(name, primary);
            Integer key3 = ctx.nextKey(name, primary);
            Integer binKey = ctx.nextKey(name, primary);

            // Selecting a surviving primary for the keys does not turn a background operation into a targeted check.
            boolean explicitTx = mode == TRANSACTIONAL && target == null;

            try (Transaction tx = explicitTx ? ctx.node().transactions().txStart() : null) {
                cache.put(key1, key1);
                cache.putAll(Map.of(key2, key2, key3, key3));
                binary.put(binKey, ctx.node().binary().builder("RuThickCacheValue").setField("value", binKey).build());

                if (tx != null) {
                    Assert.assertEquals(key1, cache.get(key1));

                    tx.commit();
                }
            }

            List<Integer> keys = List.of(key1, key2, key3);

            // Keep reads and removals on one assignment during failover, outside the original write transaction.
            // Per-server checks also exercise individual removes without an explicit transaction.
            try (Transaction tx = explicitTx ? ctx.node().transactions().txStart() : null) {
                for (Integer key : keys) {
                    Assert.assertEquals(key, cache.get(key));
                    Assert.assertTrue("Remove failed [cache=" + name + ", key=" + key + ']', cache.remove(key));
                }

                checkBinary(binKey, binary.get(binKey));
                Assert.assertTrue("Binary remove failed [cache=" + name + ", key=" + binKey + ']', binary.remove(binKey));

                if (tx != null)
                    tx.commit();
            }

            for (Integer key : keys)
                Assert.assertNull(cache.get(key));

            Assert.assertNull(binary.get(binKey));

            return true;
        }
    }

    /** Writes and reads a key on each current primary before destroying the temporary cache. */
    private static class CacheLifecycleWorkload extends Workload {
        /** Cache atomicity mode. */
        private final CacheAtomicityMode mode;

        /** @param mode Cache atomicity mode. */
        private CacheLifecycleWorkload(CacheAtomicityMode mode) {
            this.mode = mode;
        }

        /** {@inheritDoc} */
        @Override void check(RollingUpgradeNode ctx) throws IgniteInterruptedCheckedException {
            String name = "ru-cycle-" + ctx.node().localNode().consistentId() + '-' + mode;

            IgniteCache<Integer, Integer> cache = ctx.node().createCache(cacheConfiguration(name, mode));

            try {
                for (ClusterNode srv : ctx.primaryServers(name)) {
                    int key = ctx.nextKey(name, srv);

                    cache.put(key, 42);
                    Assert.assertEquals(Integer.valueOf(42), cache.get(key));
                }
            }
            finally {
                ctx.node().destroyCache(name);
            }

            Assert.assertNull(ctx.node().cache(name));
        }

        /** Checks that cache creation and removal also work after finalization. */
        @Override void finish(RollingUpgradeNode ctx) throws IgniteInterruptedCheckedException {
            check(ctx);
        }
    }

    /** The thin client runs in the same versioned JVM as its corresponding thick client. */
    private static class ThinCacheWorkload extends ThinClientWorkload {
        /** Cache atomicity mode. */
        private final CacheAtomicityMode mode;

        /** Name of the cache exercised by the thin client. */
        private final String name;

        /** Set by the background worker once the first transaction starts, before it issues any writes. */
        private boolean txStarted;

        /** */
        private ThinCacheWorkload(CacheAtomicityMode mode) {
            this.mode = mode;
            name = workloadCacheName(mode);
        }

        /** Allows a confirmed disconnect before the first transaction starts. A failed commit must never be retried. */
        @Override protected boolean interrupted(RollingUpgradeNode ctx, Throwable err) throws Exception {
            return !txStarted && super.interrupted(ctx, err);
        }

        /** {@inheritDoc} */
        @Override void start(RollingUpgradeNode ctx) {
            // Initialize local affinity before the first thin request can fail.
            Assert.assertNotNull(ctx.node().cache(name));

            super.start(ctx);
        }

        /** {@inheritDoc} */
        @Override boolean run(RollingUpgradeNode ctx, @Nullable ClusterNode target) throws IgniteInterruptedCheckedException {
            txStarted = false;

            return run(ctx, target, thin);
        }

        /** Executes a cache cycle and returns true after both the ordinary and binary keys have been removed. */
        private boolean run(
            RollingUpgradeNode ctx,
            @Nullable ClusterNode target,
            IgniteClient cli
        ) throws IgniteInterruptedCheckedException {
            ClusterNode primary = writeTarget(ctx, name, mode, target);

            Integer key = ctx.nextKey(name, primary);
            Integer binKey = ctx.nextKey(name, primary);

            ClientCache<Integer, Integer> cache = cli.cache(name);
            ClientCache<Integer, BinaryObject> binary = cache.withKeepBinary();

            // Discovery on the hosting node can advance before the thin client sees the new partition map.
            // Refresh it with a retryable read before routing an atomic write to a potentially stale primary.
            if (target == null && mode != TRANSACTIONAL && ctx.departingServer() != null)
                Assert.assertNull(cache.get(key));

            // Use the original target to identify background operations, even when writeTarget selects a primary.
            boolean explicitTx = mode == TRANSACTIONAL && target == null;

            try (ClientTransaction tx = explicitTx ? cli.transactions().txStart() : null) {
                if (tx != null)
                    txStarted = true;

                cache.put(key, key);
                binary.put(binKey, cli.binary().builder("RuCacheValue").setField("value", binKey).build());

                if (tx != null) {
                    Assert.assertEquals(key, cache.get(key));

                    tx.commit();
                }
            }

            // Background operations commit both removals together. Targeted checks remove without an explicit transaction.
            try (ClientTransaction tx = explicitTx ? cli.transactions().txStart() : null) {
                Assert.assertEquals(key, cache.get(key));
                checkBinary(binKey, binary.get(binKey));

                Assert.assertTrue(cache.remove(key));
                Assert.assertTrue(binary.remove(binKey));

                if (tx != null)
                    tx.commit();
            }

            Assert.assertNull(cache.get(key));
            Assert.assertNull(binary.get(binKey));

            return true;
        }

        /** {@inheritDoc} */
        @Override void check(RollingUpgradeNode ctx) throws IgniteInterruptedCheckedException {
            String name = "ru-thin-cycle-" + ctx.node().localNode().id() + '-' + mode;

            String[] addrs = ctx.node().cluster().forServers().nodes().stream()
                .map(srv -> "127.0.0.1:" + srv.<Integer>attribute(ClientListenerProcessor.CLIENT_LISTENER_PORT))
                .toArray(String[]::new);

            // Do not pay the TCP connect timeout for an offline server on each topology check.
            try (IgniteClient cli = Ignition.startClient(new ClientConfiguration().setAddresses(addrs).setRetryPolicy(null))) {
                ClientCacheConfiguration cfg = new ClientCacheConfiguration().setName(name).setAtomicityMode(mode)
                    .setBackups(1).setWriteSynchronizationMode(FULL_SYNC)
                    .setAffinityConfiguration(new ClientAffinityConfiguration().setPartitions(PARTS));

                ClientCache<Integer, Integer> cache = cli.createCache(cfg);

                try {
                    cache.put(1, 42);
                    Assert.assertEquals(Integer.valueOf(42), cache.get(1));
                }
                finally {
                    cli.destroyCache(name);
                }

                Assert.assertFalse(cli.cacheNames().contains(name));

                for (ClusterNode srv : ctx.primaryServers(this.name))
                    Assert.assertTrue(run(ctx, srv, cli));
            }
        }
    }
}

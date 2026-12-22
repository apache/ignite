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
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.cache.event.CacheEntryEvent;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteEvents;
import org.apache.ignite.Ignition;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.CachePeekMode;
import org.apache.ignite.cache.affinity.Affinity;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cache.query.ContinuousQuery;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.client.ClientAffinityConfiguration;
import org.apache.ignite.client.ClientCache;
import org.apache.ignite.client.ClientCacheConfiguration;
import org.apache.ignite.client.ClientConnectionException;
import org.apache.ignite.client.ClientTransaction;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.RebalanceTransferMode;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.TrafficSpi;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.events.DiscoveryEvent;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgniteInterruptedCheckedException;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.cache.persistence.CheckpointState;
import org.apache.ignite.internal.processors.cache.persistence.GridCacheDatabaseSharedManager;
import org.apache.ignite.internal.processors.odbc.ClientListenerProcessor;
import org.apache.ignite.internal.util.typedef.F;
import org.apache.ignite.internal.util.typedef.X;
import org.apache.ignite.lang.IgnitePredicate;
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
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.workloadCacheName;
import static org.apache.ignite.events.EventType.EVT_NODE_FAILED;
import static org.apache.ignite.events.EventType.EVT_NODE_JOINED;
import static org.apache.ignite.events.EventType.EVT_NODE_LEFT;
import static org.apache.ignite.internal.processors.cache.CacheGroupMetricsImpl.CACHE_GROUP_METRICS_PREFIX;
import static org.apache.ignite.internal.processors.metric.impl.MetricUtils.metricName;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/** Tests cache operations, transactions and subscriptions during RU/RD. */
public class RollingUpgradeCacheTest extends AbstractRollingUpgradeTest {
    /** Upgrade scenario prefix. */
    private static final String RU_PREFIX = "RU_";

    /** Rollback scenario prefix. */
    private static final String RD_PREFIX = "RD_";

    /** Shared cache for rebalance checks and continuous queries. */
    private static final String CACHE = "ru-scenario-cache";

    /** Keys whose original values must survive every server replacement. */
    private static final Set<Integer> CONTROL_KEYS = IntStream.range(0, PARTS * 4).boxed().collect(Collectors.toUnmodifiableSet());

    /** Keys updated while a server is offline to verify historical rebalance when it rejoins. */
    private static final Set<Integer> WAL_KEYS = CONTROL_KEYS.stream().map(key -> CONTROL_KEYS.size() + key)
        .collect(Collectors.toUnmodifiableSet());

    /** Expected value of the keys updated while a server is offline. */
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

        List<Object[]> res = new ArrayList<>();

        for (String entry : selected.split(",", -1)) {
            String name = entry.trim();
            int prevSize = res.size();

            for (String key : List.of(name, RU_PREFIX + name, RD_PREFIX + name)) {
                if (params.containsKey(key))
                    res.add(params.get(key));
            }

            if (res.size() == prevSize)
                throw new IllegalArgumentException("Unknown RU/RD scenario: " + name + "; expected one of " + params.keySet());
        }

        return res;
    }

    /** Verifies cache operations, data and subscriptions during upgrade or rollback. */
    @Test
    public void testRollingUpgrade() throws Exception {
        List<Workload> loads = new ArrayList<>();

        loads.add(new ControlData());
        loads.add(new EventListenerWorkload());
        loads.add(new ContinuousQueryWorkload());

        for (CacheAtomicityMode mode : scenario.modes) {
            loads.add(new CacheWorkload(mode));
            loads.add(new CacheLifecycleWorkload(mode));
            loads.add(new ThinCacheWorkload(mode));

            if (scenario.storage == Storage.MIXED) {
                // Exercise explicit commits in the persistent region and the same mode in the in-memory region.
                if (mode == TRANSACTIONAL)
                    loads.add(new CacheWorkload(CACHE, mode, null, true));

                loads.add(new CacheWorkload("ru-in-mem-cache", mode, IN_MEM_REGION, mode == TRANSACTIONAL));
            }
        }

        RollingUpgradeConfig cfg = new RollingUpgradeConfig(scenario.storage, scenario.waitForRebalance, scenario.transfer);

        runScenario(cfg, null, loads.toArray(new Workload[0]));
    }

    /** {@inheritDoc} */
    @Override protected void beforeServerStop() {
        if (scenario.transfer == HISTORICAL) {
            for (int i = 1; i <= SERVER_COUNT; i++)
                remoteRun(i, RollingUpgradeCacheTest::checkpoint);
        }
    }

    /** {@inheritDoc} */
    @Override protected void afterServerStop(int idx, boolean upgrade) {
        // While the second server is offline, the first runs Y and the last still runs X.
        if (scenario.waitForRebalance && upgrade && idx == 2) {
            Set<String> receivedOnX = remoteCall(SERVER_COUNT, TrafficSpi::receivedMessages);
            Set<String> receivedOnY = remoteCall(1, TrafficSpi::receivedMessages);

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

        long full = remoteCall(idx, ctx -> receivedKeys(ctx, false));
        long hist = remoteCall(idx, ctx -> receivedKeys(ctx, true));

        String desc = "Rebalance [server=" + consistentId(idx) + ", expected=" + scenario.transfer
            + ", full=" + full + ", hist=" + hist + ']';

        if (log.isInfoEnabled())
            log.info(desc);

        // New partitions may need a full transfer alongside historical ones. A complete fallback is not historical.
        if (scenario.transfer == HISTORICAL) {
            assertTrue(desc, hist > 0);

            int gen = walGeneration;

            remoteRun(idx, ctx -> checkWalData(ctx, gen));
        }
        else
            assertTrue(desc, full > 0 && hist == 0);
    }

    /** Persists partition counters before stopping a server for historical rebalance. */
    private static void checkpoint(RollingUpgradeNode ctx) throws IgniteCheckedException {
        GridCacheDatabaseSharedManager db = (GridCacheDatabaseSharedManager)ctx.node().context().cache().context().database();

        db.forceCheckpoint("RU historical rebalance").futureFor(CheckpointState.FINISHED).get();
    }

    /** Generates WAL changes while a server is offline. */
    private static void updateWalData(RollingUpgradeNode ctx, int gen) {
        ctx.node().<Integer, Integer>cache(CACHE).putAll(WAL_KEYS.stream().collect(Collectors.toMap(key -> key, key -> gen)));
    }

    /** Verifies the rejoining server's primary and backup copies without fetching values from peers. */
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

    /** Creates a cache shared by thick and thin clients. */
    private static void prepareCache(RollingUpgradeNode ctx, String name, CacheAtomicityMode mode, @Nullable String region) {
        // The next read may reach a backup or a newly promoted primary immediately after a write or remove.
        ctx.node().getOrCreateCache(new CacheConfiguration<>(name).setBackups(1).setAtomicityMode(mode)
            .setAffinity(new RendezvousAffinityFunction(false, PARTS))
            .setWriteSynchronizationMode(FULL_SYNC).setDataRegionName(region));
    }

    /** Selects a live primary for new background transactions while a server is stopping. */
    @Nullable private static ClusterNode writeTarget(RollingUpgradeNode ctx, String cache, CacheAtomicityMode mode, ClusterNode target) {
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

    /**
     * Checks the local copies of targeted writes on backups running another version. In timer mode a rejoining
     * server may still be receiving partitions, so the check applies only while the assignment stays the same.
     */
    private static void checkReplication(
        RollingUpgradeNode ctx,
        String cache,
        ClusterNode primary,
        AffinityTopologyVersion ver,
        Integer binKey,
        Integer... keys
    ) {
        if (primary == null || !ctx.timerMode())
            return;

        Affinity<Integer> aff = ctx.node().affinity(cache);
        Map<UUID, List<Integer>> backups = new LinkedHashMap<>();

        for (Integer key : F.concat(keys, binKey)) {
            Iterator<ClusterNode> owners = aff.mapKeyToPrimaryAndBackups(key).iterator();

            if (!owners.hasNext() || !owners.next().id().equals(primary.id()))
                continue;

            while (owners.hasNext()) {
                ClusterNode backup = owners.next();

                if (primary.version().compareToIgnoreTimestamp(backup.version()) != 0)
                    backups.computeIfAbsent(backup.id(), id -> new ArrayList<>()).add(key);
            }
        }

        if (!ver.equals(ctx.node().context().cache().context().exchange().readyAffinityVersion()))
            return;

        backups.forEach((backup, assigned) -> ctx.node().compute(ctx.node().cluster().forNodeId(backup))
            .withNoFailover().withTimeout(ctx.operationTimeout()).run(() -> {
                IgniteEx srv = (IgniteEx)Ignition.localIgnite();
                IgniteCache<Integer, Object> local = srv.cache(cache).withKeepBinary();

                for (Integer key : assigned) {
                    Object val = local.localPeek(key, CachePeekMode.BACKUP);

                    if (!ver.equals(srv.context().cache().context().exchange().readyAffinityVersion()))
                        return;

                    String msg = "Backup value [cache=" + cache + ", key=" + key + ", node=" + backup + ", ver=" + ver + ']';

                    if (key.equals(binKey)) {
                        Assert.assertTrue(msg, val instanceof BinaryObject);
                        val = ((BinaryObject)val).field("value");
                    }

                    Assert.assertEquals(msg, key, val);
                }
            }));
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

        /** Persistent atomic cache. */
        PDS_ATOMIC(Storage.PDS, FULL, true, ATOMIC),

        /** Atomic caches in both regions. */
        MIXED_ATOMIC(Storage.MIXED, HISTORICAL, true, ATOMIC),

        /** Persistent transactional cache. */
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

    /** One continuous query per client, shared by periodic and per-topology checks. */
    private static class ContinuousQueryWorkload extends PeriodicWorkload {
        /** Futures awaiting continuous query events for each cache key. */
        private Map<Integer, CompletableFuture<Void>> pending;

        /** Subscription retained until the client stops. */
        private QueryCursor<?> cursor;

        /** {@inheritDoc} */
        @Override void start(RollingUpgradeNode ctx) {
            pending = new ConcurrentHashMap<>();

            ContinuousQuery<Integer, Integer> qry = new ContinuousQuery<>();

            qry.setLocalListener(evts -> {
                for (CacheEntryEvent<? extends Integer, ? extends Integer> evt : evts) {
                    CompletableFuture<Void> fut = pending.get(evt.getKey());

                    if (fut != null && evt.getKey().equals(evt.getValue()))
                        fut.complete(null);
                }
            });

            cursor = ctx.node().<Integer, Integer>cache(CACHE).query(qry);
        }

        /** {@inheritDoc} */
        @Override protected Collection<ClusterNode> targets(RollingUpgradeNode ctx) {
            return ctx.primaryServers(CACHE);
        }

        /** {@inheritDoc} */
        @Override boolean run(RollingUpgradeNode ctx, ClusterNode target) throws Exception {
            int key = ctx.nextKey(CACHE, target);
            CompletableFuture<Void> fut = new CompletableFuture<>();

            pending.put(key, fut);

            try {
                ctx.node().cache(CACHE).put(key, key);

                // Backup notifications may be delivered only after discovery detects the primary's departure.
                fut.get(ctx.operationTimeout(), TimeUnit.MILLISECONDS);

                return true;
            }
            finally {
                pending.remove(key);
            }
        }

        /** {@inheritDoc} */
        @Override void stop() {
            if (cursor != null)
                cursor.close();
        }
    }

    /** Checks discovery events for every topology version since registration, including those reached during rollback. */
    private static class EventListenerWorkload extends Workload {
        /** Client-local event source. */
        private IgniteEvents evts;

        /** Subscription to remove before leaving the cluster. */
        private IgnitePredicate<DiscoveryEvent> listener;

        /** Topology versions reported by the discovery listener, used to detect missing events. */
        private Set<Long> observed;

        /** Last verified topology version. */
        private long checkedVer;

        /** {@inheritDoc} */
        @Override void start(RollingUpgradeNode ctx) {
            observed = ConcurrentHashMap.newKeySet();
            checkedVer = ctx.node().cluster().topologyVersion();
            evts = ctx.node().events();
            listener = evt -> {
                observed.add(evt.topologyVersion());

                return true;
            };

            evts.localListen(listener, EVT_NODE_JOINED, EVT_NODE_LEFT, EVT_NODE_FAILED);
        }

        /** {@inheritDoc} */
        @Override void check(RollingUpgradeNode ctx) throws IgniteInterruptedCheckedException {
            long cur = ctx.node().cluster().topologyVersion();

            while (checkedVer < cur) {
                long expected = checkedVer + 1;

                assertTrue("Missing discovery event " + expected,
                    waitForCondition(() -> observed.contains(expected), ctx.operationTimeout()));

                checkedVer = expected;
            }
        }

        /** {@inheritDoc} */
        @Override void stop() {
            if (evts != null)
                evts.stopLocalListen(listener, EVT_NODE_JOINED, EVT_NODE_LEFT, EVT_NODE_FAILED);
        }
    }

    /** Seeds the shared cache before subscriptions start and checks the original data through finalization. */
    private static class ControlData extends Workload {
        /** {@inheritDoc} */
        @Override void prepareOnClientX(RollingUpgradeNode ctx) {
            prepareCache(ctx, CACHE, TRANSACTIONAL, null);

            ctx.node().<Integer, Integer>cache(CACHE).putAll(CONTROL_KEYS.stream().collect(Collectors.toMap(key -> key, key -> key)));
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

        /** Whether to commit the writes as a single transaction. */
        private final boolean explicitTx;

        /** @param mode Atomicity mode for individual operations. */
        private CacheWorkload(CacheAtomicityMode mode) {
            this(workloadCacheName(mode), mode, null, false);
        }

        /** Cache operations in the selected data region. */
        private CacheWorkload(String name, CacheAtomicityMode mode, @Nullable String region, boolean explicitTx) {
            this.name = name;
            this.mode = mode;
            this.region = region;
            this.explicitTx = explicitTx;
        }

        /** {@inheritDoc} */
        @Override void prepareOnClientX(RollingUpgradeNode ctx) {
            prepareCache(ctx, name, mode, region);
        }

        /** {@inheritDoc} */
        @Override protected Collection<ClusterNode> targets(RollingUpgradeNode ctx) {
            return ctx.primaryServers(name);
        }

        /** Propagates transactional failures even when a primary leaves, as a failed commit can have an unknown outcome. */
        @Override protected boolean interrupted(RollingUpgradeNode ctx, Throwable err, AffinityTopologyVersion before) throws Exception {
            return mode != TRANSACTIONAL && super.interrupted(ctx, err, before);
        }

        /** {@inheritDoc} */
        @Override boolean run(RollingUpgradeNode ctx, ClusterNode target) throws IgniteInterruptedCheckedException {
            IgniteCache<Integer, Integer> cache = ctx.node().cache(name);
            IgniteCache<Integer, BinaryObject> binary = cache.withKeepBinary();

            ClusterNode primary = writeTarget(ctx, name, mode, target);

            Integer key1 = ctx.nextKey(name, primary);
            Integer key2 = ctx.nextKey(name, primary);
            Integer key3 = ctx.nextKey(name, primary);
            Integer binKey = ctx.nextKey(name, primary);

            AffinityTopologyVersion ver = ctx.node().context().cache().context().exchange().readyAffinityVersion();

            try (Transaction tx = explicitTx ? ctx.node().transactions().txStart() : null) {
                cache.put(key1, key1);
                cache.putAll(Map.of(key2, key2, key3, key3));
                binary.put(binKey, ctx.node().binary().builder("RuThickCacheValue").setField("value", binKey).build());

                if (tx != null) {
                    Assert.assertEquals(key1, cache.get(key1));

                    tx.commit();
                }
            }

            checkReplication(ctx, name, target, ver, binKey, key1, key2, key3);

            List<Integer> keys = List.of(key1, key2, key3);

            // Keep reads and removals on one assignment during failover, outside the original write transaction.
            // Per-server checks also exercise individual removes without an explicit transaction.
            boolean cleanupTx = mode == TRANSACTIONAL && target == null;

            try (Transaction tx = cleanupTx ? ctx.node().transactions().txStart() : null) {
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

            IgniteCache<Integer, Integer> cache = ctx.node().createCache(new CacheConfiguration<Integer, Integer>(name)
                .setAffinity(new RendezvousAffinityFunction(false, PARTS))
                .setAtomicityMode(mode).setBackups(1).setWriteSynchronizationMode(FULL_SYNC));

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
        @Override protected boolean interrupted(RollingUpgradeNode ctx, Throwable err, AffinityTopologyVersion before) throws Exception {
            if (mode == TRANSACTIONAL && (txStarted || !X.hasCause(err, ClientConnectionException.class)))
                return false;

            return super.interrupted(ctx, err, before);
        }

        /** {@inheritDoc} */
        @Override void prepareOnClientX(RollingUpgradeNode ctx) {
            prepareCache(ctx, name, mode, null);
        }

        /** {@inheritDoc} */
        @Override void start(RollingUpgradeNode ctx) {
            // Initialize local affinity before the first thin request can fail.
            Assert.assertNotNull(ctx.node().cache(name));

            super.start(ctx);
        }

        /** {@inheritDoc} */
        @Override boolean run(RollingUpgradeNode ctx, ClusterNode target) throws IgniteInterruptedCheckedException {
            txStarted = false;

            return run(ctx, target, thin);
        }

        /** Executes a cache cycle and returns true after both the ordinary and binary keys have been removed. */
        private boolean run(RollingUpgradeNode ctx, ClusterNode target, IgniteClient cli) throws IgniteInterruptedCheckedException {
            ClusterNode primary = writeTarget(ctx, name, mode, target);

            Integer key = ctx.nextKey(name, primary);
            Integer binKey = ctx.nextKey(name, primary);

            ClientCache<Integer, Integer> cache = cli.cache(name);
            ClientCache<Integer, BinaryObject> binary = cache.withKeepBinary();

            // Discovery on the hosting node can advance before the thin client sees the new partition map.
            // Refresh it with a retryable read before routing an atomic write to a potentially stale primary.
            if (target == null && mode != TRANSACTIONAL && ctx.departingServer() != null)
                Assert.assertNull(cache.get(key));

            AffinityTopologyVersion ver = ctx.node().context().cache().context().exchange().readyAffinityVersion();

            try (ClientTransaction tx = mode == TRANSACTIONAL ? cli.transactions().txStart() : null) {
                if (target == null && tx != null)
                    txStarted = true;

                cache.put(key, key);
                binary.put(binKey, cli.binary().builder("RuCacheValue").setField("value", binKey).build());

                if (tx != null) {
                    Assert.assertEquals(key, cache.get(key));

                    tx.commit();
                }
            }

            checkReplication(ctx, name, target, ver, binKey, key);

            // Background operations commit both removals together. Targeted checks remove without an explicit transaction.
            boolean cleanupTx = mode == TRANSACTIONAL && target == null;

            try (ClientTransaction tx = cleanupTx ? cli.transactions().txStart() : null) {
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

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
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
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
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.TrafficSpi;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.internal.IgniteInterruptedCheckedException;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.cache.GridCacheUtils;
import org.apache.ignite.internal.processors.cache.persistence.CheckpointState;
import org.apache.ignite.internal.processors.cache.persistence.GridCacheDatabaseSharedManager;
import org.apache.ignite.internal.processors.odbc.ClientListenerProcessor;
import org.apache.ignite.spi.metric.ObjectMetric;
import org.apache.ignite.transactions.Transaction;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;

import static org.apache.ignite.cache.CacheAtomicityMode.TRANSACTIONAL;
import static org.apache.ignite.cache.CacheWriteSynchronizationMode.FULL_SYNC;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.IN_MEM_REGION;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.PARTS;
import static org.apache.ignite.internal.processors.cache.CacheGroupMetricsImpl.CACHE_GROUP_METRICS_PREFIX;
import static org.apache.ignite.internal.processors.metric.impl.MetricUtils.metricName;

/** Tests cache operations and transactions during RU/RD. */
class CacheWorkloads {
    /** Shared cache for rebalance checks, SQL and continuous queries. */
    static final String CACHE = "ru-scenario-cache";

    /** Keys whose original values must survive every server replacement. */
    private static final Set<Integer> CONTROL_KEYS = IntStream.range(0, PARTS * 4).boxed().collect(Collectors.toUnmodifiableSet());

    /** Keys updated while a server is offline to verify historical rebalance when it rejoins. */
    private static final Set<Integer> WAL_KEYS = CONTROL_KEYS.stream().map(key -> CONTROL_KEYS.size() + key)
        .collect(Collectors.toUnmodifiableSet());

    /** Cache name shared by both client APIs. */
    private static final String SIMPLE = "ru-simple-";

    /** Ctor. */
    private CacheWorkloads() {
        // No-op.
    }

    /** @return ID of the cache used by periodic writes in the given mode. */
    static int workloadCacheId(CacheAtomicityMode mode) {
        return GridCacheUtils.cacheId(SIMPLE + mode);
    }

    /** Populates the control cache before replacing the first server node. */
    static void seedCache(RollingUpgradeNode ctx) {
        prepareCache(ctx, CACHE, TRANSACTIONAL, null);

        ctx.node().<Integer, Integer>cache(CACHE).putAll(CONTROL_KEYS.stream().collect(Collectors.toMap(key -> key, key -> key)));
    }

    /** Verifies every original value, including values whose primary changed. */
    static void checkData(RollingUpgradeNode ctx) {
        Map<Integer, Integer> vals = ctx.node().<Integer, Integer>cache(CACHE).getAll(CONTROL_KEYS);

        for (Integer key : CONTROL_KEYS)
            Assert.assertEquals("Control key " + key, key, vals.get(key));
    }

    /** Persists partition counters before stopping a server for historical rebalance. */
    static void checkpoint(RollingUpgradeNode ctx) throws IgniteCheckedException {
        GridCacheDatabaseSharedManager db = (GridCacheDatabaseSharedManager)ctx.node().context().cache().context().database();

        db.forceCheckpoint("RU historical rebalance").futureFor(CheckpointState.FINISHED).get();
    }

    /** Generates WAL changes while a server is offline. */
    static void updateWalData(RollingUpgradeNode ctx, int gen) {
        ctx.node().<Integer, Integer>cache(CACHE).putAll(WAL_KEYS.stream().collect(Collectors.toMap(key -> key, key -> gen)));
    }

    /** Verifies the rejoining server's primary and backup copies without fetching values from peers. */
    static void checkWalData(RollingUpgradeNode ctx, int gen) {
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
    static long receivedKeys(RollingUpgradeNode ctx, boolean historical) {
        String metric = historical ? "RebalancingHistReceivedKeys" : "RebalancingFullReceivedKeys";

        ObjectMetric<Map<UUID, Long>> keys = ctx.node().context().metric().registry(metricName(CACHE_GROUP_METRICS_PREFIX, CACHE))
            .findMetric(metric);

        return keys.value().values().stream().mapToLong(Long::longValue).sum();
    }

    /**
     * Creates workloads that read, write, create and destroy caches during RU/RD.
     *
     * @param mode Cache atomicity mode.
     * @param mixed Whether to exercise both persistent and in-memory data regions.
     * @return Workloads for client nodes and thin clients.
     */
    static List<Workload> create(CacheAtomicityMode mode, boolean mixed) {
        List<Workload> loads = new ArrayList<>();

        loads.add(new CacheWorkload(mode));
        loads.add(new CacheLifecycleWorkload(mode));
        loads.add(new ThinCacheWorkload(mode));

        if (mixed) {
            // The shared cache is transactional and uses the persistent default region. Exercise explicit commits there.
            if (mode == TRANSACTIONAL)
                loads.add(new CacheWorkload(CACHE, mode, null, true));

            // Exercise the same cache mode in the non-persistent region while the persistent data rebalances.
            loads.add(new CacheWorkload("ru-in-mem-cache", mode, IN_MEM_REGION, mode == TRANSACTIONAL));
        }

        return loads;
    }

    /** Creates a cache shared by thick and thin clients. */
    private static void prepareCache(RollingUpgradeNode ctx, String name, CacheAtomicityMode mode, @Nullable String region) {
        // The next read may reach a backup or a newly promoted primary immediately after a write or remove.
        ctx.node().getOrCreateCache(new CacheConfiguration<>(name).setBackups(1).setAtomicityMode(mode)
            .setAffinity(new RendezvousAffinityFunction(false, PARTS))
            .setWriteSynchronizationMode(FULL_SYNC).setDataRegionName(region));
    }

    /**
     * Checks replication to backups running another version in timer mode. A rejoining server may have no primary
     * partitions yet, so only targeted writes with a stable assignment establish which servers should receive data.
     */
    private static void checkReplication(
        RollingUpgradeNode ctx,
        String cache,
        ClusterNode primary,
        AffinityTopologyVersion ver,
        Integer... keys
    ) {
        if (primary == null || !ctx.timerMode())
            return;

        Affinity<Integer> aff = ctx.node().affinity(cache);
        Set<UUID> backups = new HashSet<>();

        for (Integer key : keys) {
            Iterator<ClusterNode> owners = aff.mapKeyToPrimaryAndBackups(key).iterator();

            if (!owners.hasNext() || !owners.next().id().equals(primary.id()))
                continue;

            while (owners.hasNext()) {
                ClusterNode backup = owners.next();

                if (primary.version().compareToIgnoreTimestamp(backup.version()) != 0)
                    backups.add(backup.id());
            }
        }

        if (!ver.equals(ctx.node().context().cache().context().exchange().readyAffinityVersion()))
            return;

        for (UUID backup : backups)
            TrafficSpi.checkWrite(ctx, primary.id(), backup, ver.topologyVersion());
    }

    /** Verifies the binary field without deserializing the value. */
    private static void checkBinary(Integer key, BinaryObject val) {
        Assert.assertNotNull(val);
        Assert.assertEquals(key, val.field("value"));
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
            this(SIMPLE + mode, mode, null, false);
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

        /** {@inheritDoc} */
        @Override boolean run(RollingUpgradeNode ctx, ClusterNode target) throws IgniteInterruptedCheckedException {
            IgniteCache<Integer, Integer> cache = ctx.node().cache(name);
            IgniteCache<Integer, BinaryObject> binary = cache.withKeepBinary();

            Integer key1 = ctx.nextKey(name, target);
            Integer key2 = ctx.nextKey(name, target);
            Integer key3 = ctx.nextKey(name, target);
            Integer binKey = ctx.nextKey(name, target);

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

            checkReplication(ctx, name, target, ver, key1, key2, key3, binKey);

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

        /** */
        private ThinCacheWorkload(CacheAtomicityMode mode) {
            this.mode = mode;
            name = SIMPLE + mode;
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
            return run(ctx, target, thin);
        }

        /** Executes a cache cycle and returns true after both the ordinary and binary keys have been removed. */
        private boolean run(RollingUpgradeNode ctx, ClusterNode target, IgniteClient cli) throws IgniteInterruptedCheckedException {
            Integer key = ctx.nextKey(name, target);
            Integer binKey = ctx.nextKey(name, target);

            ClientCache<Integer, Integer> cache = cli.cache(name);
            ClientCache<Integer, BinaryObject> binary = cache.withKeepBinary();

            // Discovery on the hosting node can advance before the thin client sees the new partition map.
            // Refresh it with a retryable read before routing an atomic write to a potentially stale primary.
            if (target == null && mode != TRANSACTIONAL && ctx.departingServer() != null)
                Assert.assertNull(cache.get(key));

            AffinityTopologyVersion ver = ctx.node().context().cache().context().exchange().readyAffinityVersion();

            try (ClientTransaction tx = mode == TRANSACTIONAL ? cli.transactions().txStart() : null) {
                cache.put(key, key);
                binary.put(binKey, cli.binary().builder("RuCacheValue").setField("value", binKey).build());

                if (tx != null) {
                    Assert.assertEquals(key, cache.get(key));

                    tx.commit();
                }
            }

            checkReplication(ctx, name, target, ver, key, binKey);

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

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
import java.util.List;
import java.util.Map;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.Ignition;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.client.ClientAffinityConfiguration;
import org.apache.ignite.client.ClientCache;
import org.apache.ignite.client.ClientCacheConfiguration;
import org.apache.ignite.client.ClientTransaction;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.internal.IgniteInterruptedCheckedException;
import org.apache.ignite.internal.client.thin.ClientOperation;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.cache.GridCacheAffinityManager;
import org.apache.ignite.internal.processors.cache.GridCacheUtils;
import org.apache.ignite.internal.processors.odbc.ClientListenerProcessor;
import org.apache.ignite.transactions.Transaction;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;

import static org.apache.ignite.cache.CacheAtomicityMode.TRANSACTIONAL;
import static org.apache.ignite.cache.CacheWriteSynchronizationMode.FULL_SYNC;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.IN_MEM_REGION;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.PARTS;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeNode.CACHE;

/** Tests cache operations and transactions during RU/RD. */
class CacheWorkloads {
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

    /**
     * Create workloads that read, write, create and destroy caches during RU/RD.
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

    /** Create a cache shared by thick and thin clients. */
    private static void prepareCache(RollingUpgradeNode ctx, String name, CacheAtomicityMode mode, @Nullable String region) {
        // The next read may reach a backup or a newly promoted primary immediately after a write or remove.
        ctx.node().getOrCreateCache(new CacheConfiguration<>(name).setBackups(1).setAtomicityMode(mode)
            .setAffinity(new RendezvousAffinityFunction(false, PARTS))
            .setWriteSynchronizationMode(FULL_SYNC).setDataRegionName(region));
    }

    /** Verify the binary field without deserializing the value. */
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
        @Override boolean run(RollingUpgradeNode ctx, ClusterNode target) throws IgniteInterruptedCheckedException {
            IgniteCache<Integer, Integer> cache = ctx.node().cache(name);
            IgniteCache<Integer, BinaryObject> binary = cache.withKeepBinary();

            Integer key1 = ctx.nextKey(name, target);
            Integer key2 = ctx.nextKey(name, target);
            Integer key3 = ctx.nextKey(name, target);
            Integer binKey = ctx.nextKey(name, target);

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

    /** Write and read a key on every primary before destroying each temporary cache. */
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
                for (ClusterNode srv : ctx.node().cluster().forServers().nodes()) {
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

        /** Keys involved in the background transaction commit. */
        private int[] txKeys;

        /** Key of the current background request. Targeted checks run on a different thread. */
        private int reqKey;

        /** Affinity when the current background transaction started. */
        private AffinityTopologyVersion txVer;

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

        /** Execute one cache cycle on the periodic client or the client for this topology. */
        private boolean run(RollingUpgradeNode ctx, ClusterNode target, IgniteClient cli) throws IgniteInterruptedCheckedException {
            Integer key = ctx.nextKey(name, target);
            Integer binKey = ctx.nextKey(name, target);

            ClientCache<Integer, Integer> cache = cli.cache(name);
            ClientCache<Integer, BinaryObject> binary = cache.withKeepBinary();

            // Discovery on the hosting node can advance before the thin client sees the new partition map.
            // Refresh it with a retryable read before routing an atomic write to a potentially stale primary.
            if (target == null && mode != TRANSACTIONAL && ctx.departingServer() != null) {
                reqKey = key;

                Assert.assertNull(cache.get(key));
            }

            if (target == null && mode == TRANSACTIONAL) {
                txKeys = new int[] {key, binKey};
                txVer = ctx.node().context().cache().context().exchange().readyAffinityVersion();
            }

            try (ClientTransaction tx = mode == TRANSACTIONAL ? cli.transactions().txStart() : null) {
                if (target == null)
                    reqKey = key;

                cache.put(key, key);

                if (target == null)
                    reqKey = binKey;

                binary.put(binKey, cli.binary().builder("RuCacheValue").setField("value", binKey).build());

                if (target == null)
                    reqKey = key;

                if (tx != null) {
                    Assert.assertEquals(key, cache.get(key));

                    tx.commit();

                    if (target == null)
                        txVer = null;
                }
            }

            Assert.assertEquals(key, cache.get(key));
            Assert.assertTrue(cache.remove(key));
            Assert.assertNull(cache.get(key));

            if (target == null)
                reqKey = binKey;

            checkBinary(binKey, binary.get(binKey));
            Assert.assertTrue(binary.remove(binKey));
            Assert.assertNull(binary.get(binKey));

            return true;
        }

        /** A transaction can lose a primary other than the server hosting its thin connection. */
        @Override protected boolean participantLeft(RollingUpgradeNode ctx, ClientOperation op, AffinityTopologyVersion before)
            throws IgniteInterruptedCheckedException {
            GridCacheAffinityManager aff = ctx.node().cachex(name).context().affinity();

            // Only the current transaction can pin an assignment. Its commit ends that association.
            if (txVer != null)
                before = txVer;

            if (op == ClientOperation.TX_END && txVer == null)
                return false;

            for (int key : op == ClientOperation.TX_END ? txKeys : new int[] {reqKey}) {
                ClusterNode primary = aff.primaryByKey(key, before);

                if (primary != null && primary.id().equals(ctx.departingServer()))
                    return serverLeft(ctx, before, null);
            }

            return false;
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
                    .setBackups(1).setWriteSynchronizationMode(FULL_SYNC);

                // Ignite 2.18 does not support configuring affinity over the thin protocol.
                if (ctx.node().cluster().nodes().stream().allMatch(n -> n.version().minor() >= 19))
                    cfg.setAffinityConfiguration(new ClientAffinityConfiguration().setPartitions(PARTS));

                ClientCache<Integer, Integer> cache = cli.createCache(cfg);

                try {
                    cache.put(1, 42);
                    Assert.assertEquals(Integer.valueOf(42), cache.get(1));
                }
                finally {
                    cli.destroyCache(name);
                }

                Assert.assertFalse(cli.cacheNames().contains(name));

                for (ClusterNode srv : ctx.node().cluster().forServers().nodes())
                    Assert.assertTrue(run(ctx, srv, cli));
            }
        }
    }
}

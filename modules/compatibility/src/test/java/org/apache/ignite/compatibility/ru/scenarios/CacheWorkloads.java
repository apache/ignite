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

import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Predicate;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.client.ClientCache;
import org.apache.ignite.client.ClientCacheConfiguration;
import org.apache.ignite.client.ClientTransaction;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.internal.IgniteInterruptedCheckedException;
import org.apache.ignite.transactions.Transaction;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;

import static org.apache.ignite.cache.CacheAtomicityMode.ATOMIC;
import static org.apache.ignite.cache.CacheAtomicityMode.TRANSACTIONAL;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/** Cache operations and transactions during RU/RD. */
final class CacheWorkloads {
    /** */
    private CacheWorkloads() {
        // No-op.
    }

    /** @return Whether every key written individually or in bulk was read and removed successfully. */
    private static boolean exerciseCache(
        RollingUpgradeNode ctx,
        IgniteCache<Integer, Integer> cache,
        ClusterNode target
    ) throws IgniteInterruptedCheckedException {
        String name = cache.getName();

        // Discovery can see a rejoined server before the client applies the affinity change.
        if (target != null) {
            Assert.assertTrue("No primary partitions [cache=" + name + ", server=" + target.id() + ']',
                waitForCondition(() -> ctx.node().affinity(name).primaryPartitions(target).length > 0, 10_000));
        }

        int key = ctx.nextKey(name, target);
        int second = ctx.nextKey(name, target);
        int third = ctx.nextKey(name, target);

        cache.put(key, key);
        cache.putAll(Map.of(second, second, third, third));

        for (Integer k : List.of(key, second, third)) {
            Integer val = cache.get(k);

            if (!k.equals(val))
                throw new IllegalStateException("Unexpected value [cache=" + name + ", key=" + k + ", value=" + val + ']');

            if (!cache.remove(k))
                throw new IllegalStateException("Remove returned false [cache=" + name + ", key=" + k + ']');

            if (cache.get(k) != null)
                throw new IllegalStateException("Removed key still present [cache=" + name + ", key=" + k + ']');
        }

        IgniteCache<Integer, BinaryObject> binary = cache.withKeepBinary();
        Integer k = ctx.nextKey(name, target);

        binary.put(k, ctx.node().binary().builder("RuThickCacheValue").setField("value", k).build());
        checkBinary(k, binary::get, binary::remove);

        return true;
    }

    /** Read and remove a binary value through either client API. */
    private static void checkBinary(Integer key, Function<Integer, BinaryObject> get, Predicate<Integer> remove) {
        BinaryObject val = get.apply(key);

        if (val == null || !key.equals(val.field("value")))
            throw new IllegalStateException("Unexpected binary value [key=" + key + ", value=" + val + ']');

        if (!remove.test(key))
            throw new IllegalStateException("Binary remove returned false [key=" + key + ']');

        if (get.apply(key) != null)
            throw new IllegalStateException("Removed binary key still present [key=" + key + ']');
    }

    /** Individual and bulk writes to a cache of one atomicity mode. */
    static class CacheWorkload extends Workload.Periodic {
        /** Shared with the thin client. */
        private static final String CACHE_PREFIX = "ru-simple-";

        /** Cache mode. */
        private final CacheAtomicityMode mode;

        /** */
        CacheWorkload(CacheAtomicityMode mode) {
            this.mode = mode;
        }

        /** {@inheritDoc} */
        @Override void prepare(RollingUpgradeNode ctx) {
            ctx.node().getOrCreateCache(new CacheConfiguration<>(CACHE_PREFIX + mode).setBackups(1).setAtomicityMode(mode));
        }

        /** {@inheritDoc} */
        @Override boolean run(RollingUpgradeNode ctx, ClusterNode target) throws IgniteInterruptedCheckedException {
            return exerciseCache(ctx, ctx.node().cache(CACHE_PREFIX + mode), target);
        }
    }

    /**
     * Transactional cache load with one explicit transaction per sequence. {@link CacheWorkload} already
     * exercises implicit transactions by issuing individual writes on a transactional cache.
     */
    static class TransactionWorkload extends Workload.Periodic {
        /** Cache name. */
        private final String name;

        /** Data region, or {@code null} for the default region. */
        private final String region;

        /** */
        TransactionWorkload(String name, @Nullable String region) {
            this.name = name;
            this.region = region;
        }

        /** {@inheritDoc} */
        @Override void prepare(RollingUpgradeNode ctx) {
            CacheConfiguration<Integer, Integer> cfg = new CacheConfiguration<Integer, Integer>(name)
                .setBackups(1).setAtomicityMode(TRANSACTIONAL).setDataRegionName(region);

            ctx.node().getOrCreateCache(cfg);
        }

        /** {@inheritDoc} */
        @Override boolean run(RollingUpgradeNode ctx, ClusterNode target) throws IgniteInterruptedCheckedException {
            // First access on a joining client may start its local cache proxy.
            IgniteCache<Integer, Integer> cache = ctx.node().cache(name);

            try (Transaction tx = ctx.node().transactions().txStart()) {
                if (!exerciseCache(ctx, cache, target))
                    return false;

                tx.commit();
            }

            return true;
        }
    }

    /** Write and read a key on every primary before destroying each temporary cache. */
    static class CacheLifecycleWorkload extends Workload {
        /** {@inheritDoc} */
        @Override void check(RollingUpgradeNode ctx) {
            for (CacheAtomicityMode mode : List.of(ATOMIC, TRANSACTIONAL))
                cacheCycle(ctx, mode);
        }

        /** Check a single atomicity mode. */
        private void cacheCycle(RollingUpgradeNode ctx, CacheAtomicityMode mode) {
            String name = "ru-cycle-" + ctx.node().localNode().consistentId() + '-' + mode;
            CacheConfiguration<Integer, Integer> cfg = new CacheConfiguration<Integer, Integer>(name).setAtomicityMode(mode);
            IgniteCache<Integer, Integer> cache = ctx.node().createCache(cfg);

            try {
                for (ClusterNode srv : ctx.node().cluster().forServers().nodes()) {
                    int key = ctx.nextKey(name, srv);

                    cache.put(key, 42);
                    Assert.assertEquals(name + '[' + key + ']', Integer.valueOf(42), cache.get(key));
                }
            }
            finally {
                ctx.node().destroyCache(name);
            }

            Assert.assertNull(name, ctx.node().cache(name));
        }
    }

    /** The thin client runs in the same versioned JVM as its corresponding thick client. */
    static class ThinCacheWorkload extends ThinClientWorkload {
        /** Whether to start an explicit transaction. */
        private final boolean transactional;

        /** */
        ThinCacheWorkload(boolean transactional) {
            this.transactional = transactional;
        }

        /** {@inheritDoc} */
        @Override boolean execute(RollingUpgradeNode ctx, ClusterNode target) {
            String name = CacheWorkload.CACHE_PREFIX + TRANSACTIONAL;
            Integer k = ctx.nextKey(name, target);
            ClientCache<Integer, Integer> cache = thin.cache(name);

            try (ClientTransaction tx = transactional ? thin.transactions().txStart() : null) {
                cache.put(k, k);

                Assert.assertEquals(k, cache.get(k));
                Assert.assertTrue(cache.remove(k));
                Assert.assertNull(cache.get(k));

                ClientCache<Integer, BinaryObject> binary = cache.withKeepBinary();
                Integer binaryKey = ctx.nextKey(name, target);

                binary.put(binaryKey, thin.binary().builder("RuCacheValue").setField("value", binaryKey).build());
                checkBinary(binaryKey, binary::get, binary::remove);

                if (tx != null)
                    tx.commit();
            }

            return true;
        }

        /** {@inheritDoc} */
        @Override void check(RollingUpgradeNode ctx) {
            CacheAtomicityMode mode = transactional ? TRANSACTIONAL : ATOMIC;
            String name = "ru-thin-cycle-" + ctx.node().localNode().id() + '-' + mode;
            ClientCache<Integer, Integer> cache = thin.createCache(new ClientCacheConfiguration().setName(name).setAtomicityMode(mode));

            try {
                cache.put(1, 42);
                Assert.assertEquals(Integer.valueOf(42), cache.get(1));
            }
            finally {
                thin.destroyCache(name);
            }

            Assert.assertFalse(thin.cacheNames().contains(name));
        }
    }
}

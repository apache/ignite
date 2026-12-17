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

import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import javax.cache.Cache;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.affinity.Affinity;
import org.apache.ignite.cache.query.IndexQuery;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;
import org.apache.ignite.cache.query.TextQuery;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.internal.IgniteInterruptedCheckedException;
import org.apache.ignite.internal.util.typedef.X;
import org.junit.Assert;

import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/** Distributed scan, text and index queries during RU/RD. */
final class QueryWorkloads {
    /** Number of immutable scan entries. */
    static final int SIZE = 1_000;

    /** Number of matching text entries, followed by one non-matching entry. */
    static final int MATCHES = 64;

    /** Immutable scan data. */
    static final String SCAN = "ru-scan-cache";

    /** Indexed text data. */
    static final String TEXT = "ru-text-cache";

    /** */
    private QueryWorkloads() {
        // No-op.
    }

    /** Seed the immutable scan result. */
    private static void prepareScan(RollingUpgradeNode ctx) {
        IgniteCache<Integer, Integer> cache = ctx.node().getOrCreateCache(new CacheConfiguration<Integer, Integer>(SCAN).setBackups(1));

        for (int i = 0; i < SIZE; i++)
            cache.put(i, i);
    }

    /** Seed matching and non-matching indexed rows. */
    private static void prepareText(RollingUpgradeNode ctx) {
        IgniteCache<Integer, String> text = ctx.node().getOrCreateCache(new CacheConfiguration<Integer, String>(TEXT)
            .setIndexedTypes(Integer.class, String.class).setBackups(1));

        for (int i = 0; i < MATCHES; i++)
            text.put(i, "ignite " + i);

        text.put(MATCHES, "rolling downgrade");
    }

    /** Ensure the distributed query covers every primary at a targeted step. */
    private static <V> IgniteCache<Integer, V> queryCache(
        RollingUpgradeNode ctx,
        String name,
        int keyCnt,
        boolean targeted
    ) throws IgniteInterruptedCheckedException {
        if (targeted) {
            Affinity<Integer> aff = ctx.node().affinity(name);
            Set<ClusterNode> owners = new HashSet<>();
            Set<ClusterNode> servers = new HashSet<>(ctx.node().cluster().forServers().nodes());

            // Discovery may show a joining server before its partitions acquire new primaries.
            waitForCondition(() -> {
                owners.clear();

                for (int i = 0; i < keyCnt; i++)
                    owners.add(aff.mapKeyToNode(i));

                return owners.equals(servers);
            }, 10_000, 100);

            Assert.assertEquals(servers, owners);
        }

        return ctx.node().cache(name);
    }

    /** Read all rows through the primary index. */
    private static boolean indexQuery(RollingUpgradeNode ctx, boolean targeted) throws IgniteInterruptedCheckedException {
        IgniteCache<Integer, String> cache = queryCache(ctx, TEXT, MATCHES + 1, targeted);

        return checkIndex(cache.query(new IndexQuery<>(String.class)));
    }

    /** Validate all indexed rows, including the one excluded by the text query. */
    static boolean checkIndex(QueryCursor<Cache.Entry<Integer, String>> rows) {
        BitSet seen = new BitSet(MATCHES + 1);

        try (rows) {
            for (Cache.Entry<Integer, String> row : rows) {
                int key = row.getKey();

                Assert.assertTrue("Unexpected index key: " + key, key >= 0 && key <= MATCHES);
                Assert.assertFalse("Duplicate index key: " + key, seen.get(key));
                Assert.assertEquals(key == MATCHES ? "rolling downgrade" : "ignite " + key, row.getValue());
                seen.set(key);
            }
        }

        Assert.assertEquals("Incomplete index query", MATCHES + 1, seen.cardinality());

        return true;
    }

    /** Check every immutable entry exactly once. */
    private static boolean scanQuery(RollingUpgradeNode ctx, boolean targeted) throws IgniteInterruptedCheckedException {
        IgniteCache<Integer, Integer> cache = queryCache(ctx, SCAN, SIZE, targeted);

        return checkScan(cache.query(new ScanQuery<>()));
    }

    /** Check the same immutable key set through either client API. */
    static boolean checkScan(QueryCursor<Cache.Entry<Integer, Integer>> rows) {
        BitSet seen = new BitSet(SIZE);

        try (rows) {
            for (Cache.Entry<Integer, Integer> row : rows) {
                Integer key = row.getKey();

                if (key < 0 || key >= SIZE || !key.equals(row.getValue()))
                    throw new IllegalStateException("Invalid scan entry [key=" + key + ", value=" + row.getValue() + ']');

                if (seen.get(key))
                    throw new IllegalStateException("Duplicate scan key: " + key);

                seen.set(key);
            }
        }

        if (seen.cardinality() != SIZE)
            throw new IllegalStateException("Incomplete scan [size=" + seen.cardinality() + ", missing=" + seen.nextClearBit(0) + ']');

        return true;
    }

    /** Check the exact matching key/value set and report identical duplicate hits. */
    private static boolean textQuery(RollingUpgradeNode ctx, boolean targeted) throws IgniteInterruptedCheckedException {
        IgniteCache<Integer, String> cache = queryCache(ctx, TEXT, MATCHES, targeted);
        Map<Integer, String> actual = new HashMap<>();

        for (Cache.Entry<Integer, String> row : cache.query(new TextQuery<Integer, String>(String.class, "ignite")).getAll()) {
            String prev = actual.put(row.getKey(), row.getValue());

            if (prev != null) {
                Assert.assertEquals(prev, row.getValue());
                X.println("[Compatibility] Duplicate text query key: " + row.getKey());
            }
        }

        for (int i = 0; i < MATCHES; i++)
            Assert.assertEquals("ignite " + i, actual.get(i));

        return actual.size() == MATCHES;
    }

    /** Full scan of immutable data. */
    static class ScanWorkload extends Workload.Periodic {
        /** {@inheritDoc} */
        @Override void prepare(RollingUpgradeNode ctx) {
            prepareScan(ctx);
        }

        /** {@inheritDoc} */
        @Override boolean run(RollingUpgradeNode ctx, ClusterNode target) throws IgniteInterruptedCheckedException {
            return scanQuery(ctx, false);
        }

        /** {@inheritDoc} */
        @Override void check(RollingUpgradeNode ctx) throws IgniteInterruptedCheckedException {
            Assert.assertTrue(scanQuery(ctx, true));
        }
    }

    /** Full-text results and index probe on the same indexed data. */
    static class TextWorkload extends Workload.Periodic {
        /** {@inheritDoc} */
        @Override void prepare(RollingUpgradeNode ctx) {
            prepareText(ctx);
        }

        /** {@inheritDoc} */
        @Override boolean run(RollingUpgradeNode ctx, ClusterNode target) throws IgniteInterruptedCheckedException {
            return textQuery(ctx, false) && indexQuery(ctx, false);
        }

        /** {@inheritDoc} */
        @Override void check(RollingUpgradeNode ctx) throws IgniteInterruptedCheckedException {
            Assert.assertTrue(textQuery(ctx, true));

            Assert.assertTrue(indexQuery(ctx, true));
        }
    }
}

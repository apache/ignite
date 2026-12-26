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

import java.util.function.IntFunction;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.cache.Cache;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.cache.GridCacheAffinityManager;

import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.PARTS;

/** Prepares shared data and verifies scan and index query results for client nodes and thin clients. */
public abstract class AbstractRollingUpgradeScanQueryTest extends AbstractRollingUpgradeQueryTest {
    /** Number of immutable scan entries. */
    protected static final int SIZE = PARTS * 2;

    /** Number of matching text entries, followed by one non-matching entry. */
    protected static final int MATCHES = 64;

    /** Expected values including the last row excluded by the text query. */
    protected static final IntFunction<String> INDEX_VALUE = key -> key == MATCHES ? "rolling downgrade" : "ignite " + key;

    /** Cache containing immutable rows for scan queries. */
    protected static final String SCAN = "ru-scan-cache";

    /** Cache containing indexed rows for text and index queries. */
    protected static final String TEXT = "ru-text-cache";

    /** Creates the immutable rows scanned by either client API. */
    protected static void prepareScanCache(RollingUpgradeNode ctx) {
        IgniteCache<Integer, Integer> cache = ctx.node().createCache(new CacheConfiguration<Integer, Integer>(SCAN)
            .setAffinity(new RendezvousAffinityFunction(false, PARTS)).setBackups(1));

        cache.putAll(IntStream.range(0, SIZE).boxed().collect(Collectors.toMap(key -> key, key -> key)));
    }

    /** Creates the indexed rows used by text and index queries. */
    protected static void prepareTextCache(RollingUpgradeNode ctx) {
        IgniteCache<Integer, String> cache = ctx.node().createCache(new CacheConfiguration<Integer, String>(TEXT)
            .setAffinity(new RendezvousAffinityFunction(false, PARTS))
            .setIndexedTypes(Integer.class, String.class).setBackups(1));

        cache.putAll(IntStream.rangeClosed(0, MATCHES).boxed().collect(Collectors.toMap(key -> key, INDEX_VALUE::apply)));
    }

    /**
     * Verifies that each expected key occurs exactly once with the correct value.
     *
     * @return {@code false} if all missing or duplicate keys changed primary. Only background queries may retry.
     */
    protected static <V> boolean checkRows(
        RollingUpgradeNode ctx,
        String cache,
        int cnt,
        Supplier<QueryCursor<Cache.Entry<Integer, V>>> query,
        IntFunction<V> expected
    ) {
        int[] counts = new int[cnt];
        GridCacheAffinityManager aff = ctx.node().cachex(cache).context().affinity();
        AffinityTopologyVersion before = aff.affinityTopologyVersion();

        try (QueryCursor<Cache.Entry<Integer, V>> rows = query.get()) {
            for (Cache.Entry<Integer, V> row : rows) {
                int key = row.getKey();

                assertTrue("Unexpected query key: " + key, key >= 0 && key < cnt);
                assertEquals(expected.apply(key), row.getValue());

                counts[key]++;
            }
        }

        AffinityTopologyVersion after = aff.affinityTopologyVersion();
        boolean complete = true;

        for (int key = 0; key < cnt; key++) {
            // A row seen exactly once has already passed the value check; only missing or duplicate rows need an affinity check.
            if (counts[key] == 1)
                continue;

            // A background scan can miss or duplicate a row only if its primary changed during the scan.
            ClusterNode oldPrimary = aff.primaryByKey(key, before);
            ClusterNode newPrimary = aff.primaryByKey(key, after);

            if (after.compareTo(before) <= 0 || oldPrimary == null || newPrimary == null || oldPrimary.equals(newPrimary))
                assertEquals("Row count [cache=" + cache + ", key=" + key + ']', 1, counts[key]);

            complete = false;
        }

        return complete;
    }
}

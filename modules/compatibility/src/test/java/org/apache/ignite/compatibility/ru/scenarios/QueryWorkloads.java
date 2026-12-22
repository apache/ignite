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
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.IntFunction;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.cache.Cache;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.affinity.Affinity;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cache.query.IndexQuery;
import org.apache.ignite.cache.query.QueryCancelledException;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.cache.query.TextQuery;
import org.apache.ignite.client.ClientCache;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.cluster.ClusterTopologyException;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.TrafficSpi;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgniteInterruptedCheckedException;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.cache.GridCacheAdapter;
import org.apache.ignite.internal.processors.cache.GridCacheAffinityManager;
import org.apache.ignite.internal.processors.cache.distributed.dht.GridDhtTopologyFuture;
import org.apache.ignite.internal.processors.query.QueryUtils;
import org.apache.ignite.internal.processors.query.calcite.metadata.RemoteException;
import org.apache.ignite.internal.util.typedef.X;
import org.junit.Assert;

import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.PARTS;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/** Tests distributed queries, such as scan and SQL queries, during RU/RD. */
class QueryWorkloads {
    /** Cache scanned by the periodic SQL statements. */
    private static final String PERSON = "RU_PERSON";

    /** Number of immutable scan entries. */
    private static final int SIZE = PARTS * 2;

    /** Number of matching text entries, followed by one non-matching entry. */
    private static final int MATCHES = 64;

    /** Expected index values, including the last row excluded by the text query. */
    private static final IntFunction<String> INDEX_VALUE = key -> key == MATCHES ? "rolling downgrade" : "ignite " + key;

    /** Immutable scan data. */
    private static final String SCAN = "ru-scan-cache";

    /** Indexed text data. */
    private static final String TEXT = "ru-text-cache";

    /** */
    private QueryWorkloads() {
        // No-op.
    }

    /** @return The engine that executes an unhinted SQL query on this node. */
    static String sqlEngine(RollingUpgradeNode ctx) {
        SqlFieldsQuery qry = new SqlFieldsQuery("SELECT QUERY_ENGINE()").setLocal(!ctx.node().localNode().isClient());

        return (String)ctx.node().context().query().querySqlFields(qry, true).getAll().get(0).get(0);
    }

    /** @return Whether Calcite cannot reserve partitions for this fragment on the server's current topology. */
    static boolean invalidMapping(IgniteEx node, AffinityTopologyVersion ver) {
        GridCacheAdapter<?, ?> cache = node.context().cache().internalCache(PERSON);

        if (cache == null)
            return false;

        GridDhtTopologyFuture fut = cache.context().topology().topologyVersionFuture();

        if (!fut.isDone())
            return true;

        if (fut.error() != null)
            return false;

        AffinityTopologyVersion changed = cache.context().shared().exchange().lastAffinityChangedTopologyVersion(fut.initialVersion());

        return ver.compareTo(fut.topologyVersion()) > 0 || ver.compareTo(changed) < 0;
    }

    /** H2 and Calcite row operations and schema changes. */
    static class SqlWorkload extends PeriodicWorkload {
        /** {@inheritDoc} */
        @Override void prepareOnClientX(RollingUpgradeNode ctx) {
            sql(ctx, "CREATE TABLE RuPerson (id INT PRIMARY KEY, name VARCHAR, age INT) "
                + "WITH \"backups=1,cache_name=" + PERSON + ",wrap_key=false\"");
        }

        /** Use a fresh key so concurrent clients never update each other's rows. */
        @Override boolean run(RollingUpgradeNode ctx, ClusterNode target) throws IgniteInterruptedCheckedException {
            int id = ctx.nextKey(PERSON, target);

            String select = "SELECT name, age FROM RuPerson WHERE id = ?";

            String update = "UPDATE RuPerson SET name = 'Bob', age = 32 WHERE id = ? AND age = 31";

            List<List<Long>> one = List.of(List.of(1L));

            Assert.assertEquals("INSERT", one, sql(ctx, "INSERT INTO RuPerson (id, name, age) VALUES (?, 'Alice', 30)", id));
            Assert.assertEquals(List.of(List.of("Alice", 30)), sql(ctx, select, id));
            Assert.assertEquals("UPDATE", one, sql(ctx, "UPDATE RuPerson SET age = 31 WHERE id = ?", id));
            Assert.assertEquals(List.of(List.of("Alice", 31)), sql(ctx, select, id));
            Assert.assertEquals("Conditional update", one, sql(ctx, update, id));
            Assert.assertEquals(List.of(List.of("Bob", 32)), sql(ctx, select, id));
            Assert.assertEquals("DELETE", one, sql(ctx, "DELETE FROM RuPerson WHERE id = ?", id));
            Assert.assertEquals(List.of(), sql(ctx, select, id));

            return true;
        }

        /** {@inheritDoc} */
        @Override void check(RollingUpgradeNode ctx) throws Exception {
            ddl(ctx);

            super.check(ctx);
        }

        /**
         * Determine whether a topology change interrupted the SQL operation.
         *
         * @return {@code true} to require a new successful iteration, {@code false} to report the SQL failure.
         */
        @Override protected boolean interrupted(RollingUpgradeNode ctx, Throwable err, AffinityTopologyVersion before) throws Exception {
            RemoteException remote = X.cause(err, RemoteException.class);

            if (remote != null) {
                if (remote.getCause() instanceof IgniteInterruptedCheckedException)
                    return serverLeft(ctx, before, remote.nodeId());

                // A reservation failure wrapped in a topology exception is not a reason to retry.
                if (!(remote.getCause() instanceof ClusterTopologyException cause) || cause.getCause() != null)
                    return false;

                try {
                    return TrafficSpi.fragmentInterrupted(ctx, remote);
                }
                catch (Exception e) {
                    err.addSuppressed(e);

                    return false;
                }
            }

            // Query cancellation alone does not establish that the cluster changed.
            return super.interrupted(ctx, err, before)
                || X.hasCause(err, QueryCancelledException.class) && serverLeft(ctx, before, null);
        }

        /** Use a separate table for each client while periodic DML is running. */
        private void ddl(RollingUpgradeNode ctx) throws IgniteInterruptedCheckedException {
            String tbl = "RU_DDL_" + ctx.node().localNode().order();
            String idx = tbl + "_age";
            String cache = QueryUtils.createTableCacheName("PUBLIC", tbl);

            sql(ctx, "CREATE TABLE " + tbl + " (id INT PRIMARY KEY, name VARCHAR)");

            try {
                sql(ctx, "ALTER TABLE " + tbl + " ADD COLUMN age INT");

                List<Integer> ids = new ArrayList<>();

                for (ClusterNode srv : ctx.node().cluster().forServers().nodes()) {
                    int id = ctx.nextKey(cache, srv);

                    sql(ctx, "INSERT INTO " + tbl + " (id, name, age) VALUES (?, 'Alice', 30)", id);
                    ids.add(id);
                }

                List<List<Integer>> expected = ids.stream().sorted().map(List::of).toList();

                sql(ctx, "CREATE INDEX " + idx + " ON " + tbl + " (age)");

                Assert.assertEquals(expected, sql(ctx, "SELECT id FROM " + tbl + " WHERE age = 30 ORDER BY id"));

                sql(ctx, "DROP INDEX " + idx);

                sql(ctx, "ALTER TABLE " + tbl + " DROP COLUMN age");

                Assert.assertEquals(expected, sql(ctx, "SELECT id FROM " + tbl + " WHERE name = 'Alice' ORDER BY id"));
            }
            finally {
                sql(ctx, "DROP TABLE " + tbl);
            }

            Assert.assertNull(cache, ctx.node().cache(cache));
        }

        /** Execute the statement using the node's configured engine. */
        private static List<List<?>> sql(RollingUpgradeNode ctx, String stmt, Object... args) {
            return ctx.node().cache(CacheWorkloads.CACHE).query(new SqlFieldsQuery(stmt).setSchema("PUBLIC").setArgs(args)).getAll();
        }
    }

    /**
     * Get the cache for a distributed query.
     *
     * @param ctx Client running the query.
     * @param name Cache name.
     * @param keyCnt Number of test keys, starting at zero.
     * @param waitForAllPrimaries Wait until each server is primary for at least one test key before a strict check.
     * @param <V> Cache value type.
     * @return Cache to query.
     */
    private static <V> IgniteCache<Integer, V> queryCache(
        RollingUpgradeNode ctx,
        String name,
        int keyCnt,
        boolean waitForAllPrimaries
    ) throws IgniteInterruptedCheckedException {
        if (waitForAllPrimaries) {
            Affinity<Integer> aff = ctx.node().affinity(name);
            Set<ClusterNode> owners = new HashSet<>();
            Set<ClusterNode> servers = new HashSet<>(ctx.node().cluster().forServers().nodes());

            // Discovery may show a joining server before its partitions acquire new primaries.
            waitForCondition(() -> {
                owners.clear();

                for (int i = 0; i < keyCnt; i++)
                    owners.add(aff.mapKeyToNode(i));

                return owners.equals(servers);
            }, ctx.operationTimeout(), 100);

            Assert.assertEquals(servers, owners);
        }

        return ctx.node().cache(name);
    }

    /** Read all rows through the primary index. */
    private static boolean indexQuery(RollingUpgradeNode ctx, boolean strict) throws IgniteInterruptedCheckedException {
        IgniteCache<Integer, String> cache = queryCache(ctx, TEXT, MATCHES + 1, strict);

        return checkRows(ctx, TEXT, MATCHES + 1, () -> cache.query(new IndexQuery<>(String.class)), INDEX_VALUE);
    }

    /** Check every immutable entry exactly once. */
    private static boolean scanQuery(RollingUpgradeNode ctx, boolean strict) throws IgniteInterruptedCheckedException {
        IgniteCache<Integer, Integer> cache = queryCache(ctx, SCAN, SIZE, strict);

        return checkRows(ctx, SCAN, SIZE, () -> cache.query(new ScanQuery<>()), key -> key);
    }

    /**
     * Verify that each expected key occurs exactly once with the correct value.
     *
     * @param ctx Client running the query.
     * @param cache Queried cache.
     * @param cnt Number of expected keys, starting at zero.
     * @param query Opens the cursor after the initial affinity version has been captured.
     * @param expected Expected value by key.
     * @return {@code false} if all missing or duplicate keys changed primary. Only background queries may retry.
     */
    private static <V> boolean checkRows(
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

                Assert.assertTrue("Unexpected query key: " + key, key >= 0 && key < cnt);
                Assert.assertEquals(expected.apply(key), row.getValue());

                counts[key]++;
            }
        }

        AffinityTopologyVersion after = aff.affinityTopologyVersion();
        boolean complete = true;

        for (int key = 0; key < cnt; key++) {
            if (counts[key] == 1)
                continue;

            // A background scan can miss or duplicate a row only if its primary changed during the scan.
            ClusterNode oldPrimary = aff.primaryByKey(key, before);
            ClusterNode newPrimary = aff.primaryByKey(key, after);

            if (after.compareTo(before) <= 0 || oldPrimary == null || newPrimary == null || oldPrimary.equals(newPrimary))
                Assert.assertEquals("Row count [cache=" + cache + ", key=" + key + ']', 1, counts[key]);

            complete = false;
        }

        return complete;
    }

    /** Check the exact set of matching text rows. */
    private static boolean textQuery(RollingUpgradeNode ctx, boolean strict) throws IgniteInterruptedCheckedException {
        IgniteCache<Integer, String> cache = queryCache(ctx, TEXT, MATCHES, strict);

        return checkRows(ctx, TEXT, MATCHES, () -> cache.query(new TextQuery<>(String.class, "ignite")), key -> "ignite " + key);
    }

    /** Full scan of immutable data. */
    static class ScanWorkload extends PeriodicWorkload {
        /** {@inheritDoc} */
        @Override void prepareOnClientX(RollingUpgradeNode ctx) {
            IgniteCache<Integer, Integer> cache = ctx.node().getOrCreateCache(new CacheConfiguration<Integer, Integer>(SCAN)
                .setAffinity(new RendezvousAffinityFunction(false, PARTS)).setBackups(1));

            cache.putAll(IntStream.range(0, SIZE).boxed().collect(Collectors.toMap(key -> key, key -> key)));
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
    static class TextWorkload extends PeriodicWorkload {
        /** {@inheritDoc} */
        @Override void prepareOnClientX(RollingUpgradeNode ctx) {
            IgniteCache<Integer, String> cache = ctx.node().getOrCreateCache(new CacheConfiguration<Integer, String>(TEXT)
                .setAffinity(new RendezvousAffinityFunction(false, PARTS))
                .setIndexedTypes(Integer.class, String.class).setBackups(1));

            cache.putAll(IntStream.rangeClosed(0, MATCHES).boxed().collect(Collectors.toMap(key -> key, INDEX_VALUE::apply)));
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

    /** Distributed queries through the thin client. */
    static class ThinQueryWorkload extends ThinClientWorkload {
        /** SQL engine expected on the server handling the thin client request. */
        private final String engine;

        /** @param engine SQL engine configured on all nodes. */
        ThinQueryWorkload(String engine) {
            this.engine = engine;
        }

        /** {@inheritDoc} */
        @Override void start(RollingUpgradeNode ctx) {
            // The thin client does not initialize the local affinity managers used to check its results.
            Assert.assertNotNull(ctx.node().cache(SCAN));
            Assert.assertNotNull(ctx.node().cache(TEXT));

            super.start(ctx);
        }

        /** {@inheritDoc} */
        @Override boolean run(RollingUpgradeNode ctx, ClusterNode target) {
            SqlFieldsQuery qry = new SqlFieldsQuery("SELECT QUERY_ENGINE(), 40 + 2");

            Assert.assertEquals(List.of(List.of(engine, 42)), thin.query(qry).getAll());

            ClientCache<Integer, Integer> scan = thin.cache(SCAN);
            ClientCache<Integer, String> text = thin.cache(TEXT);

            return checkRows(ctx, SCAN, SIZE, () -> scan.query(new ScanQuery<>()), key -> key)
                && checkRows(ctx, TEXT, MATCHES + 1, () -> text.query(new IndexQuery<>(String.class)), INDEX_VALUE);
        }

        /** One distributed check per topology. */
        @Override void check(RollingUpgradeNode ctx) {
            Assert.assertTrue("Incomplete thin client query results", run(ctx, null));
        }
    }
}

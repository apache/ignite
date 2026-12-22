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
import java.util.BitSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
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
import org.apache.ignite.calcite.CalciteQueryEngineConfiguration;
import org.apache.ignite.client.ClientCache;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.cluster.ClusterTopologyException;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.indexing.IndexingQueryEngineConfiguration;
import org.apache.ignite.internal.IgniteInterruptedCheckedException;
import org.apache.ignite.internal.client.thin.ClientOperation;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.cache.GridCacheAffinityManager;
import org.apache.ignite.internal.processors.cache.GridCacheContext;
import org.apache.ignite.internal.processors.cache.GridCachePartitionExchangeManager;
import org.apache.ignite.internal.processors.cache.distributed.dht.preloader.GridDhtPartitionsExchangeFuture;
import org.apache.ignite.internal.processors.query.QueryUtils;
import org.apache.ignite.internal.processors.query.calcite.exec.AbstractCacheScan;
import org.apache.ignite.internal.processors.query.calcite.exec.ExecutionContext;
import org.apache.ignite.internal.processors.query.calcite.exec.IndexCountScan;
import org.apache.ignite.internal.processors.query.calcite.metadata.RemoteException;
import org.apache.ignite.internal.processors.query.calcite.prepare.BaseQueryContext;
import org.apache.ignite.internal.util.typedef.X;
import org.apache.ignite.lang.IgniteBiTuple;
import org.junit.Assert;

import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.PARTS;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/** Tests distributed queries, such as scan and SQL queries, during RU/RD. */
class QueryWorkloads {
    /** Cache scanned by the periodic SQL statements. */
    static final String PERSON = "RU_PERSON";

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

    /**
     * Identify the topology guard in this server's Calcite build. Other reservation failures use the same
     * exception type, and the exchange can change before the server sends the exception to the client.
     *
     * @param cctx Cache scanned by the failed statement.
     * @param site Origin of the fragment's topology exception.
     * @return Whether the topology guard rejected the fragment at reservation time.
     */
    static boolean topologyRejected(GridCacheContext<?, ?> cctx, StackTraceElement site) {
        if (site.getLineNumber() <= 0 || !site.getClassName().equals(AbstractCacheScan.class.getName()))
            return false;

        UUID locId = cctx.localNodeId();

        // A future version fails the guard before any partitions are reserved or an index is accessed.
        ExecutionContext<?> ctx = new ExecutionContext<>(
            BaseQueryContext.builder().build(),
            null,
            null,
            UUID.randomUUID(),
            locId,
            locId,
            new AffinityTopologyVersion(Long.MAX_VALUE),
            null,
            null,
            null,
            null,
            0,
            Map.of(),
            null
        );

        try (AbstractCacheScan<?> scan = new IndexCountScan<>(ctx, cctx, new int[0], null, null, false)) {
            scan.iterator();
        }
        catch (ClusterTopologyException e) {
            StackTraceElement[] trace = e.getStackTrace();

            return trace.length > 0 && site.equals(trace[0]);
        }

        return false;
    }

    /** H2 and Calcite row operations and schema changes. */
    static class SqlWorkload extends PeriodicWorkload {
        /** Whether to use H2 instead of the default Calcite engine. */
        private final boolean h2;

        /** Ready affinity version at the start of the current background statement. */
        private AffinityTopologyVersion stmtVer;

        /** @param h2 {@code true} for H2, {@code false} for Calcite. */
        SqlWorkload(boolean h2) {
            this.h2 = h2;
        }

        /** {@inheritDoc} */
        @Override void prepareOnClientX(RollingUpgradeNode ctx) {
            if (ctx.node().cache(PERSON) == null) {
                sql(ctx, true, "CREATE TABLE RuPerson (id INT PRIMARY KEY, name VARCHAR, age INT) "
                    + "WITH \"backups=1,cache_name=" + PERSON + ",wrap_key=false\"");
            }
        }

        /** Use a fresh key so concurrent clients and engines never update each other's rows. */
        @Override boolean run(RollingUpgradeNode ctx, ClusterNode target) throws IgniteInterruptedCheckedException {
            if (target == null)
                stmtVer = null;

            int id = ctx.nextKey(PERSON, target);

            String select = "SELECT name, age FROM RuPerson WHERE id = ?";

            String merge = h2
                ? "MERGE INTO RuPerson (id, name, age) KEY(id) VALUES (?, 'Bob', 32)"
                : "MERGE INTO RuPerson p USING (VALUES (CAST(? AS INT))) AS s(id) ON p.id = s.id "
                    + "WHEN MATCHED THEN UPDATE SET name = 'Bob', age = 32";

            List<List<Long>> one = List.of(List.of(1L));

            Assert.assertEquals("INSERT", one, execute(ctx, target, "INSERT INTO RuPerson (id, name, age) VALUES (?, 'Alice', 30)", id));
            Assert.assertEquals(List.of(List.of("Alice", 30)), execute(ctx, target, select, id));
            Assert.assertEquals("UPDATE", one, execute(ctx, target, "UPDATE RuPerson SET age = 31 WHERE id = ?", id));
            Assert.assertEquals(List.of(List.of("Alice", 31)), execute(ctx, target, select, id));
            Assert.assertEquals("MERGE", one, execute(ctx, target, merge, id));
            Assert.assertEquals(List.of(List.of("Bob", 32)), execute(ctx, target, select, id));
            Assert.assertEquals("DELETE", one, execute(ctx, target, "DELETE FROM RuPerson WHERE id = ?", id));
            Assert.assertEquals(List.of(), execute(ctx, target, select, id));

            return true;
        }

        /** Capture each statement separately. Targeted checks run concurrently on the control channel. */
        private List<List<?>> execute(RollingUpgradeNode ctx, ClusterNode target, String stmt, int id) {
            if (target == null)
                stmtVer = ctx.node().context().cache().context().exchange().readyAffinityVersion();

            return sql(ctx, h2, stmt, id);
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
            if (stmtVer == null)
                return super.interrupted(ctx, err, before);

            // Only Calcite reports fragment failures through RemoteException.
            if (h2)
                return super.interrupted(ctx, err, stmtVer);

            RemoteException remote = X.cause(err, RemoteException.class);

            // An interrupted worker on a server that is still running is unexpected.
            if (remote != null && remote.getCause() instanceof IgniteInterruptedCheckedException)
                return serverLeft(ctx, stmtVer, remote.nodeId());

            if (X.hasCause(err, ClusterTopologyException.class)) {
                GridCachePartitionExchangeManager<?, ?> exchange = ctx.node().context().cache().context().exchange();
                GridDhtPartitionsExchangeFuture fut = exchange.lastTopologyFuture();
                AffinityTopologyVersion ready = exchange.readyAffinityVersion();

                if (remote == null)
                    return fut != null && fut.initialVersion().compareTo(stmtVer) > 0 && fut.changedAffinity();

                // Only the server's topology guard can confirm a remote interruption for this fragment.
                if (!(remote.getCause() instanceof ClusterTopologyException))
                    return false;

                IgniteBiTuple<AffinityTopologyVersion, String> failure;

                try {
                    failure = ctx.fragmentFailure(remote.nodeId(), remote.queryId(), remote.fragmentId());
                }
                catch (Exception e) {
                    err.addSuppressed(e);

                    return false;
                }

                boolean interrupted = failure != null && failure.get1() != null && failure.get1().compareTo(stmtVer) >= 0;

                if (!interrupted || ctx.node().log().isInfoEnabled()) {
                    String msg = "Calcite reservation [server=" + remote.nodeId() + ", query=" + remote.queryId()
                        + ", fragment=" + remote.fragmentId() + ", stmtVer=" + stmtVer + ", clientReady=" + ready
                        + ", clientInitial=" + (fut == null ? null : fut.initialVersion()) + ", changedAffinity="
                        + (fut != null && fut.changedAffinity()) + ", "
                        + (failure == null ? "no server observation" : failure.get2()) + ']';

                    if (interrupted)
                        ctx.node().log().info(msg);
                    else
                        err.addSuppressed(new IllegalStateException(msg));
                }

                return interrupted;
            }

            // Query cancellation alone does not establish that the cluster changed.
            return super.interrupted(ctx, err, stmtVer)
                || X.hasCause(err, QueryCancelledException.class) && serverLeft(ctx, stmtVer, null);
        }

        /** Use a separate table for each engine and client while periodic DML is running. */
        private void ddl(RollingUpgradeNode ctx) throws IgniteInterruptedCheckedException {
            String engine = h2 ? IndexingQueryEngineConfiguration.ENGINE_NAME : CalciteQueryEngineConfiguration.ENGINE_NAME;

            Assert.assertEquals(List.of(List.of(engine)), sql(ctx, h2, "SELECT QUERY_ENGINE()"));

            String tbl = (h2 ? "RU_DDL_H2_" : "RU_DDL_CALCITE_") + ctx.node().localNode().order();
            String idx = tbl + "_age";
            String cache = QueryUtils.createTableCacheName("PUBLIC", tbl);

            sql(ctx, h2, "CREATE TABLE " + tbl + " (id INT PRIMARY KEY, name VARCHAR)");

            try {
                sql(ctx, h2, "ALTER TABLE " + tbl + " ADD COLUMN age INT");

                List<Integer> ids = new ArrayList<>();

                for (ClusterNode srv : ctx.node().cluster().forServers().nodes()) {
                    int id = ctx.nextKey(cache, srv);

                    sql(ctx, h2, "INSERT INTO " + tbl + " (id, name, age) VALUES (?, 'Alice', 30)", id);
                    ids.add(id);
                }

                List<List<Integer>> expected = ids.stream().sorted().map(List::of).toList();

                sql(ctx, h2, "CREATE INDEX " + idx + " ON " + tbl + " (age)");

                Assert.assertEquals(expected, sql(ctx, h2, "SELECT id FROM " + tbl + " WHERE age = 30 ORDER BY id"));

                sql(ctx, h2, "DROP INDEX " + idx);

                sql(ctx, h2, "ALTER TABLE " + tbl + " DROP COLUMN age");

                Assert.assertEquals(expected, sql(ctx, h2, "SELECT id FROM " + tbl + " WHERE name = 'Alice' ORDER BY id"));
            }
            finally {
                sql(ctx, h2, "DROP TABLE " + tbl);
            }

            Assert.assertNull(cache, ctx.node().cache(cache));
        }

        /** Calcite is the default: its DDL grammar rejects trailing hints. */
        private static List<List<?>> sql(RollingUpgradeNode ctx, boolean h2, String stmt, Object... args) {
            if (h2)
                stmt += " /*+ QUERY_ENGINE('" + IndexingQueryEngineConfiguration.ENGINE_NAME + "') */";

            return ctx.node().cache(RollingUpgradeNode.CACHE).query(new SqlFieldsQuery(stmt).setSchema("PUBLIC").setArgs(args)).getAll();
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

        return checkRows(ctx, strict, TEXT, MATCHES + 1, () -> cache.query(new IndexQuery<>(String.class)), INDEX_VALUE);
    }

    /** Check every immutable entry exactly once. */
    private static boolean scanQuery(RollingUpgradeNode ctx, boolean strict) throws IgniteInterruptedCheckedException {
        IgniteCache<Integer, Integer> cache = queryCache(ctx, SCAN, SIZE, strict);

        return checkRows(ctx, strict, SCAN, SIZE, () -> cache.query(new ScanQuery<>()), key -> key);
    }

    /**
     * Verify that each expected key occurs exactly once with the correct value.
     *
     * @param ctx Client running the query.
     * @param strict Whether to require an exact result even during a primary handoff.
     * @param cache Queried cache.
     * @param cnt Number of expected keys, starting at zero.
     * @param query Opens the cursor after the initial affinity version has been captured.
     * @param expected Expected value by key.
     * @return {@code false} only if all missing or duplicate keys changed primary during this background query.
     * @throws IllegalStateException If a primary handoff does not account for all missing or duplicate keys.
     */
    private static <V> boolean checkRows(
        RollingUpgradeNode ctx,
        boolean strict,
        String cache,
        int cnt,
        Supplier<QueryCursor<Cache.Entry<Integer, V>>> query,
        IntFunction<V> expected
    ) {
        BitSet missing = new BitSet(cnt);
        BitSet duplicates = new BitSet(cnt);

        missing.set(0, cnt);

        GridCacheAffinityManager aff = ctx.node().cachex(cache).context().affinity();
        AffinityTopologyVersion before = aff.affinityTopologyVersion();
        AffinityTopologyVersion after;

        try (QueryCursor<Cache.Entry<Integer, V>> rows = query.get()) {
            for (Cache.Entry<Integer, V> row : rows) {
                int key = row.getKey();

                Assert.assertTrue("Unexpected query key: " + key, key >= 0 && key < cnt);
                Assert.assertEquals(expected.apply(key), row.getValue());

                if (!missing.get(key))
                    duplicates.set(key);

                missing.clear(key);
            }

            after = aff.affinityTopologyVersion();
        }

        if (missing.isEmpty() && duplicates.isEmpty())
            return true;

        String msg = "Unexpected query result [cache=" + cache + ", before=" + before + ", after=" + after
            + ", missing=" + missing + ", duplicates=" + duplicates + ']';

        if (!strict && after.compareTo(before) > 0) {
            // Servers can filter backups against different assignments during a primary handoff.
            BitSet affected = (BitSet)missing.clone();

            affected.or(duplicates);

            if (affected.stream().allMatch(key -> {
                ClusterNode oldPrimary = aff.primaryByKey(key, before);
                ClusterNode newPrimary = aff.primaryByKey(key, after);

                return oldPrimary != null && newPrimary != null && !oldPrimary.equals(newPrimary);
            })) {
                if (ctx.node().log().isInfoEnabled())
                    ctx.node().log().info("Primary changed during query: " + msg);

                return false;
            }
        }

        throw new IllegalStateException(msg);
    }

    /** Check the exact set of matching text rows. */
    private static boolean textQuery(RollingUpgradeNode ctx, boolean strict) throws IgniteInterruptedCheckedException {
        IgniteCache<Integer, String> cache = queryCache(ctx, TEXT, MATCHES, strict);

        return checkRows(ctx, strict, TEXT, MATCHES, () -> cache.query(new TextQuery<>(String.class, "ignite")), key -> "ignite " + key);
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
        /** {@inheritDoc} */
        @Override void start(RollingUpgradeNode ctx) {
            // The thin client does not initialize the local affinity managers used to check its results.
            Assert.assertNotNull(ctx.node().cache(SCAN));
            Assert.assertNotNull(ctx.node().cache(TEXT));

            super.start(ctx);
        }

        /** {@inheritDoc} */
        @Override boolean run(RollingUpgradeNode ctx, ClusterNode target) {
            return runQueries(ctx, false);
        }

        /** Run SQL, scan and index queries against the same data as the client node. */
        private boolean runQueries(RollingUpgradeNode ctx, boolean strict) {
            for (String engine : List.of(IndexingQueryEngineConfiguration.ENGINE_NAME, CalciteQueryEngineConfiguration.ENGINE_NAME)) {
                SqlFieldsQuery qry = new SqlFieldsQuery("SELECT /*+ QUERY_ENGINE('" + engine + "') */ QUERY_ENGINE(), 40 + 2");

                Assert.assertEquals(List.of(List.of(engine, 42)), thin.query(qry).getAll());
            }

            ClientCache<Integer, Integer> scan = thin.cache(SCAN);
            ClientCache<Integer, String> text = thin.cache(TEXT);

            return checkRows(ctx, strict, SCAN, SIZE, () -> scan.query(new ScanQuery<>()), key -> key)
                && checkRows(ctx, strict, TEXT, MATCHES + 1, () -> text.query(new IndexQuery<>(String.class)), INDEX_VALUE);
        }

        /** Only a server owning queried keys can interrupt a distributed scan or index query. */
        @Override protected boolean participantLeft(RollingUpgradeNode ctx, ClientOperation op, AffinityTopologyVersion before)
            throws IgniteInterruptedCheckedException {
            boolean scan = op == ClientOperation.QUERY_SCAN || op == ClientOperation.QUERY_SCAN_CURSOR_GET_PAGE;
            GridCacheAffinityManager aff = ctx.node().cachex(scan ? SCAN : TEXT).context().affinity();

            for (int key = 0; key < (scan ? SIZE : MATCHES + 1); key++) {
                ClusterNode primary = aff.primaryByKey(key, before);

                if (primary != null && primary.id().equals(ctx.departingServer()))
                    return serverLeft(ctx, before, null);
            }

            return false;
        }

        /** One distributed check per topology. */
        @Override void check(RollingUpgradeNode ctx) {
            Assert.assertTrue(runQueries(ctx, true));
        }
    }
}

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

package org.apache.ignite.internal.benchmarks.jmh.sql;

import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteDataStreamer;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.cache.query.annotations.QuerySqlField;
import org.apache.ignite.calcite.CalciteQueryEngineConfiguration;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.configuration.SqlConfiguration;
import org.apache.ignite.indexing.IndexingQueryEngineConfiguration;
import org.apache.ignite.internal.benchmarks.jmh.runner.JmhIdeBenchmarkRunner;
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi;
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

/**
 * SQL throughput benchmark on a single embedded node measuring the cost of native assertions on SQL paths.
 * The SQL engine (H2 indexing or Calcite) is selected by the {@code engine} parameter.
 *
 * <p>Every query uses a fresh query text rotated from a precomputed array: this defeats both the Calcite
 * plan cache (1024 entries) and JIT constant-folding of repeated identical queries, so the full parse,
 * validation and planning path runs on every invocation.</p>
 *
 * <p>Program arguments are forwarded to the benchmark JVM, so assertions can be toggled: pass {@code -ea},
 * {@code -da}, or {@code -ea:org.apache.ignite...} to {@link #main}.</p>
 */
@Fork(1)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 5, time = 5)
@Measurement(iterations = 5, time = 5)
@State(Scope.Benchmark)
public class JmhSqlAssertBenchmark {
    /** Keys count. */
    private static final int KEYS_CNT = 100_000;

    /** Distinct query texts, exceeding the 1024-entry Calcite plan cache. */
    private static final int TEXTS_CNT = 4096;

    /** SQL engine. */
    @Param({"H2", "CALCITE"})
    private String engine;

    /** Ignite node. */
    private Ignite ignite;

    /** Cache with SQL indexes. */
    private IgniteCache<Integer, Item> cache;

    /** Precomputed point-SELECT texts. */
    private String[] selects;

    /** Precomputed UPDATE texts. */
    private String[] updates;

    /** Precomputed aggregation-scan texts. */
    private String[] scans;

    /** Round-robin index into the text arrays. */
    private int idx;

    /** Point SELECT by an indexed field (rotating text). */
    @Benchmark
    public long select() {
        idx = (idx + 1) & (TEXTS_CNT - 1);

        return executeSql(selects[idx]).size();
    }

    /** UPDATE of a random key changing indexed and non-indexed fields (rotating text). */
    @Benchmark
    public long update() {
        idx = (idx + 1) & (TEXTS_CNT - 1);

        return executeSql(updates[idx]).size();
    }

    /** Aggregation scan (GROUP BY) over the whole cache (rotating text). */
    @Benchmark
    public long scan() {
        idx = (idx + 1) & (TEXTS_CNT - 1);

        return executeSql(scans[idx]).size();
    }

    /**
     * Starts the node, preloads the cache and precomputes the query texts.
     */
    @Setup(Level.Trial)
    public void setup() {
        SqlConfiguration sqlCfg = new SqlConfiguration();

        sqlCfg.setQueryEnginesConfiguration("CALCITE".equals(engine)
            ? new CalciteQueryEngineConfiguration()
            : new IndexingQueryEngineConfiguration());

        ignite = Ignition.start(new IgniteConfiguration()
            .setIgniteInstanceName("test")
            .setLocalHost("127.0.0.1")
            .setDiscoverySpi(new TcpDiscoverySpi().setIpFinder(new TcpDiscoveryVmIpFinder(true)))
            .setSqlConfiguration(sqlCfg));

        ignite.cluster().state(ClusterState.ACTIVE);

        cache = ignite.getOrCreateCache(new CacheConfiguration<Integer, Item>("CACHE")
            .setIndexedTypes(Integer.class, Item.class));

        try (IgniteDataStreamer<Integer, Item> ds = ignite.dataStreamer("CACHE")) {
            for (int i = 0; i < KEYS_CNT; i++)
                ds.addData(i, new Item("name" + i, i, i, i / 1000));
        }

        selects = new String[TEXTS_CNT];

        updates = new String[TEXTS_CNT];

        scans = new String[TEXTS_CNT];

        for (int i = 0; i < TEXTS_CNT; i++) {
            selects[i] = "SELECT fld FROM CACHE.Item WHERE fldIdx=" + i;

            updates[i] = "UPDATE CACHE.Item SET fld=" + i + ", fldIdx=" + ((i + 1) % KEYS_CNT)
                + ", fldBatch=" + (i / 1000) + " WHERE _key=" + (i % KEYS_CNT);

            scans[i] = "SELECT COUNT(*), MIN(fld), MAX(fld) FROM CACHE.Item WHERE fldBatch >= " + (i % 1000);
        }
    }

    /**
     * Stops the node.
     */
    @TearDown
    public void tearDown() {
        ignite.close();
    }

    /**
     * Executes a SQL query.
     *
     * @param sql SQL.
     * @return Result rows.
     */
    private List<List<?>> executeSql(String sql) {
        return cache.query(new SqlFieldsQuery(sql)).getAll();
    }

    /**
     * Run benchmarks. Program arguments (e.g. {@code -ea} or {@code -da}) are passed to the benchmark JVM.
     *
     * @param args Args.
     * @throws Exception If failed.
     */
    public static void main(String[] args) throws Exception {
        JmhIdeBenchmarkRunner.create()
            .benchmarks(JmhSqlAssertBenchmark.class.getSimpleName())
            .jvmArguments(args)
            .run();
    }

    /** Cache value with indexed and non-indexed SQL fields. */
    public static class Item {
        /** Non-indexed field. */
        @QuerySqlField
        private final String name;

        /** Non-indexed field. */
        @QuerySqlField
        private final int fld;

        /** Indexed field. */
        @QuerySqlField(index = true)
        private final int fldIdx;

        /** Non-indexed batch field used by the GROUP BY scan. */
        @QuerySqlField
        private final int fldBatch;

        /**
         * @param name Name.
         * @param fld Non-indexed field value.
         * @param fldIdx Indexed field value.
         * @param fldBatch Batch field value.
         */
        public Item(String name, int fld, int fldIdx, int fldBatch) {
            this.name = name;
            this.fld = fld;
            this.fldIdx = fldIdx;
            this.fldBatch = fldBatch;
        }
    }
}
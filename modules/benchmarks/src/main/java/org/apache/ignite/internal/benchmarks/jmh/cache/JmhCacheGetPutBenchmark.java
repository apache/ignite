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

package org.apache.ignite.internal.benchmarks.jmh.cache;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteDataStreamer;
import org.apache.ignite.Ignition;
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
 * Benchmark cache get/put throughput on a cache with SQL indexes enabled. The indexing engine (H2 or Calcite)
 * is selected by the {@code engine} parameter.
 *
 * <p>Program arguments are forwarded to the benchmark JVM, so assertions can be toggled: pass {@code -ea} or
 * {@code -da} to {@link #main}.</p>
 */
@Fork(1)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 3, time = 3)
@Measurement(iterations = 5, time = 5)
@State(Scope.Benchmark)
public class JmhCacheGetPutBenchmark {
    /** Keys count. */
    private static final int KEYS_CNT = 100_000;

    /** Query engine. */
    @Param({"H2", "CALCITE"})
    private String engine;

    /** Ignite node. */
    private Ignite ignite;

    /** Cache with SQL indexes. */
    private IgniteCache<Integer, Item> cache;

    /** Gets a random existing key. */
    @Benchmark
    public Object get() {
        int key = ThreadLocalRandom.current().nextInt(KEYS_CNT);

        return cache.get(key);
    }

    /** Puts a random key with random field values (exercises index maintenance). */
    @Benchmark
    public void put() {
        int key = ThreadLocalRandom.current().nextInt(KEYS_CNT);

        int fldIdx = ThreadLocalRandom.current().nextInt(KEYS_CNT);

        int fld = ThreadLocalRandom.current().nextInt(KEYS_CNT);

        cache.put(key, new Item(fldIdx, fld));
    }

    /**
     * Starts the node and preloads the cache.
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
                ds.addData(i, new Item(i, i));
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
     * Run benchmarks. Program arguments (e.g. {@code -ea} or {@code -da}) are passed to the benchmark JVM.
     *
     * @param args Args.
     * @throws Exception If failed.
     */
    public static void main(String[] args) throws Exception {
        JmhIdeBenchmarkRunner.create()
            .benchmarks(JmhCacheGetPutBenchmark.class.getSimpleName())
            .jvmArguments(args)
            .run();
    }

    /** Cache value with an indexed and a non-indexed field. */
    public static class Item {
        /** Indexed field. */
        @QuerySqlField(index = true)
        private final int fldIdx;

        /** Non-indexed field. */
        @QuerySqlField
        private final int fld;

        /**
         * @param fldIdx Indexed field value.
         * @param fld Non-indexed field value.
         */
        public Item(int fldIdx, int fld) {
            this.fldIdx = fldIdx;
            this.fld = fld;
        }
    }
}
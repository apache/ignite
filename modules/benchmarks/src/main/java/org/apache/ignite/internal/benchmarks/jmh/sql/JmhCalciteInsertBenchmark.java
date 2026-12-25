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
import java.util.concurrent.TimeUnit;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.benchmarks.jmh.runner.JmhIdeBenchmarkRunner;
import org.apache.ignite.transactions.Transaction;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import static org.apache.ignite.internal.benchmarks.jmh.sql.JmhSqlInsertBenchmark.createInsertStatement;
import static org.apache.ignite.transactions.TransactionConcurrency.PESSIMISTIC;
import static org.apache.ignite.transactions.TransactionIsolation.READ_COMMITTED;

/** Benchmark for calcite engine insert operations. */
@State(Scope.Benchmark)
@Fork(1)
@Threads(1)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 10, time = 2)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
public class JmhCalciteInsertBenchmark extends JmhSqlAbstractBenchmark {
    /** Calcite only. */
    @Param({"CALCITE"})
    protected String engine;

    /** Transactional mode. */
    @Param({"true", "false"})
    protected boolean transactional;

    /** */
    private static final String TABLE_NAME = "dept";

    /** */
    private String insertStr;

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration configuration(String igniteInstanceName) {
        IgniteConfiguration cfg = super.configuration(igniteInstanceName);

        cfg.getTransactionConfiguration().setTxAwareQueriesEnabled(true);

        return cfg;
    }

    /** {@inheritDoc} */
    @Override public void setup() {
        super.setup();

        insertStr = createInsertStatement();

        createTxAwareTable(transactional);
    }

    /**
     * Benchmark for SQL insert via embedded client.
     */
    @Benchmark
    public void sqlSimpleInsert(Blackhole bh, KeyGenerator gen) {
        List<List<?>> res;

        if (transactional) {
            try (Transaction ignored = client.transactions().txStart(PESSIMISTIC, READ_COMMITTED)) {
                res = cliCache().query(new SqlFieldsQuery(insertStr).setArgs(gen.nextId())).getAll();
            }
        }
        else
            res = cliCache().query(new SqlFieldsQuery(insertStr).setArgs(gen.nextId())).getAll();

        bh.consume(res);
    }

    /**
     * Benchmark's entry point.
     */
    public static void main(String[] args) throws Exception {
        JmhIdeBenchmarkRunner.create()
            .benchmarks(JmhCalciteInsertBenchmark.class.getSimpleName())
            .run();
    }

    /** */
    private void createTxAwareTable(boolean transactional) {
        executeSql("CREATE TABLE " + TABLE_NAME +
            "(ycsb_key int PRIMARY KEY," +
            "field1   varchar(100)," +
            "field2   varchar(100)," +
            "field3   varchar(100)," +
            "field4   varchar(100)," +
            "field5   varchar(100)," +
            "field6   varchar(100)," +
            "field7   varchar(100)," +
            "field8   varchar(100)," +
            "field9   varchar(100)," +
            "field10  varchar(100))" +
            (transactional ? " WITH ATOMICITY=TRANSACTIONAL" : "")
        );
    }

    /** {@inheritDoc} */
    @Override protected CacheConfiguration<Integer, Item> cacheConfiguration() {
        return new CacheConfiguration<Integer, Item>("CACHE")
            .setIndexedTypes(Integer.class, Item.class)
            .setAtomicityMode(transactional ? CacheAtomicityMode.TRANSACTIONAL : CacheAtomicityMode.ATOMIC)
            .setAffinity(new RendezvousAffinityFunction(false, PARTS_CNT));
    }
}

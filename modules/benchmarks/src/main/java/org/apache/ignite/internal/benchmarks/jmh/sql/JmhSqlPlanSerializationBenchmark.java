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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.apache.calcite.sql.SqlNode;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.calcite.CalciteQueryEngineConfiguration;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.configuration.SqlConfiguration;
import org.apache.ignite.internal.GridKernalContext;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.benchmarks.jmh.runner.JmhIdeBenchmarkRunner;
import org.apache.ignite.internal.processors.query.calcite.CalciteQueryProcessor;
import org.apache.ignite.internal.processors.query.calcite.externalize.RelJsonReader;
import org.apache.ignite.internal.processors.query.calcite.externalize.RelJsonWriter;
import org.apache.ignite.internal.processors.query.calcite.prepare.BaseQueryContext;
import org.apache.ignite.internal.processors.query.calcite.prepare.ExecutionPlan;
import org.apache.ignite.internal.processors.query.calcite.prepare.Fragment;
import org.apache.ignite.internal.processors.query.calcite.prepare.MultiStepPlan;
import org.apache.ignite.internal.processors.query.calcite.prepare.PlanningContext;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteRel;
import org.apache.ignite.internal.processors.query.calcite.util.Commons;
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
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import static java.util.stream.Collectors.joining;

/**
 * Benchmark for serialization/deserialization of query plan fragments (Calcite engine), i.e. the work that is done
 * on query initiator and on remote nodes for each query which missed the plans cache.
 * Queries are the same as in the neighbour SQL benchmarks.
 */
@State(Scope.Benchmark)
@Fork(1)
@Threads(1)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 5, time = 2)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
public class JmhSqlPlanSerializationBenchmark {
    /** */
    private static final String INSERT_FIELDS = IntStream.range(1, 11).mapToObj(i -> "field" + i).collect(joining(","));

    /** */
    private static final String INSERT_VALS = IntStream.range(1, 11).mapToObj(i -> "'" + "a".repeat(100) + "'")
        .collect(joining(","));

    /** Query to benchmark. */
    @Param
    protected Query qry;

    /** Ignite node. */
    private Ignite ignite;

    /** Query context. */
    private BaseQueryContext qctx;

    /** Root nodes of the query fragments. */
    protected List<IgniteRel> roots;

    /** Serialized query fragments. */
    private List<String> serialized;

    /**
     * Starts node, creates tables and prepares the query plan.
     */
    @Setup(Level.Trial)
    public void setup() {
        ignite = Ignition.start(new IgniteConfiguration()
            .setIgniteInstanceName("server")
            .setLocalHost("127.0.0.1")
            .setDiscoverySpi(new TcpDiscoverySpi().setIpFinder(new TcpDiscoveryVmIpFinder(true)))
            .setSqlConfiguration(new SqlConfiguration().setQueryEnginesConfiguration(new CalciteQueryEngineConfiguration())));

        IgniteCache<Integer, JmhSqlAbstractBenchmark.Item> cache = ignite.getOrCreateCache(
            new CacheConfiguration<Integer, JmhSqlAbstractBenchmark.Item>("CACHE")
                .setIndexedTypes(Integer.class, JmhSqlAbstractBenchmark.Item.class));

        ignite.getOrCreateCache(new CacheConfiguration<Integer, JmhSqlAbstractBenchmark.Item>("CACHE2")
            .setSqlSchema("CACHE2")
            .setIndexedTypes(Integer.class, JmhSqlAbstractBenchmark.Item.class));

        for (String ddl : qry.ddl)
            cache.query(new SqlFieldsQuery(ddl)).getAll();

        GridKernalContext kctx = ((IgniteEx)ignite).context();

        CalciteQueryProcessor proc = Commons.lookupComponent(kctx, CalciteQueryProcessor.class);

        qctx = BaseQueryContext.builder()
            .frameworkConfig(proc.frameworkConfig())
            .defaultSchema(proc.schemaHolder().schema("CACHE"))
            .logger(kctx.log(JmhSqlPlanSerializationBenchmark.class))
            .build();

        SqlNode sqlNode = Commons.parse(qry.sql, proc.frameworkConfig().getParserConfig()).get(0);

        PlanningContext planCtx = PlanningContext.builder()
            .parentContext(qctx)
            .query(qry.sql)
            .parameters(qry.params)
            .build();

        MultiStepPlan plan = (MultiStepPlan)proc.prepareService().prepareSingle(sqlNode, planCtx);

        ExecutionPlan execPlan = plan.init(proc.mappingService(), proc.affinityService(), Commons.mapContext(
            kctx.localNodeId(),
            kctx.cache().context().exchange().readyAffinityVersion(),
            qctx,
            Commons.parametersMap(qry.params)));

        roots = new ArrayList<>();
        serialized = new ArrayList<>();

        for (Fragment fragment : execPlan.fragments()) {
            roots.add(fragment.root());
            serialized.add(fragment.serialized());
        }
    }

    /**
     * Stops node.
     */
    @TearDown
    public void tearDown() {
        ignite.close();
    }

    /**
     * Serialization of all query fragments (done once per query plan on query initiator).
     */
    @Benchmark
    public void serialize(Blackhole bh) {
        for (IgniteRel root : roots)
            bh.consume(RelJsonWriter.toJson(root));
    }

    /**
     * Deserialization of all query fragments (done once per fragment on each remote node).
     */
    @Benchmark
    public void deserialize(Blackhole bh) {
        for (String fragment : serialized)
            bh.consume(RelJsonReader.fromJson(qctx, fragment));
    }

    /**
     * Run benchmarks.
     *
     * @param args Args.
     * @throws Exception Exception.
     */
    public static void main(String[] args) throws Exception {
        JmhIdeBenchmarkRunner.create()
            .benchmarks(JmhSqlPlanSerializationBenchmark.class.getSimpleName())
            .run();
    }

    /** Benchmarked queries. */
    public enum Query {
        /** See {@link JmhSqlInsertBenchmark#sqlSimpleInsert()}. */
        INSERT(
            "insert into dept(ycsb_key, " + INSERT_FIELDS + ") values(?, " + INSERT_VALS + ")",
            new Object[] {1},
            insertTableDdl()),

        /** See {@link JmhSqlInsertBenchmark#sqlBatchInsert()}. */
        BATCH_INSERT(
            "insert into dept(ycsb_key, " + INSERT_FIELDS + ") values(?, " + INSERT_VALS + "), (?, " + INSERT_VALS + ")",
            new Object[] {1, 2},
            insertTableDdl()),

        /** See {@link JmhSqlScanBenchmark#scanUniqueIndexed()}. */
        SCAN("SELECT name FROM Item WHERE fldIdx=?", new Object[] {1}),

        /** See {@link JmhSqlDmlBenchmark#insertDeleteBatch()}. */
        INSERT_SELECT(
            "INSERT INTO CACHE2.Item (_key, name, fld, fldBatch, fldIdx, fldIdxBatch) " +
                "SELECT _key + ?, name, fld, fldBatch, fldIdx, fldIdxBatch + ? FROM CACHE.Item WHERE fldIdxBatch=?",
            new Object[] {1, 1, 1}),

        /** See {@link JmhSqlDmlBenchmark#updateUniqueIndexed()}. */
        UPDATE("UPDATE CACHE2.Item SET fld = fld + 1 WHERE fldIdx=?", new Object[] {1}),

        /** See {@link JmhSqlAggBenchmark#queryGroupBy()}. */
        GROUP_BY("SELECT fldBatch, AVG(fld) FROM Item GROUP BY fldBatch", new Object[0]),

        /** See {@link JmhSqlSortBenchmark#queryOrderByBatch()}. */
        ORDER_BY("SELECT name, fld FROM Item WHERE fldIdxBatch=? ORDER BY fld DESC", new Object[] {1}),

        /** See {@link JmhSqlSetOpBenchmark#queryExcept()}. */
        EXCEPT(
            "SELECT fld, fldIdx, fldBatch, fldIdxBatch FROM Item WHERE fldIdxBatch=? " +
                "EXCEPT " +
                "SELECT fld + ?, fldIdx + ?, fldBatch, fldIdxBatch FROM Item WHERE fldIdxBatch=?",
            new Object[] {1, 1, 1, 1}),

        /** See {@link JmhSqlCorrelateBenchmark#queryCorrelated()}. */
        CORRELATE(
            "SELECT fld FROM Item i0 WHERE fldIdxBatch=? AND EXISTS " +
                "(SELECT 1 FROM Item i1 WHERE i0.fld = i1.fld + ? AND i0.fldBatch = i1.fldBatch)",
            new Object[] {1, 1}),

        /** See {@link JmhSqlJoinBenchmark#leftJoinDistinctRegression(Blackhole)}. */
        JOIN(
            "SELECT d.deptid, d.name, e.empid " +
                "FROM (SELECT DISTINCT * FROM dept) d " +
                "LEFT JOIN emp e ON d.deptid = e.deptid " +
                "WHERE e.name = ?",
            new Object[] {"Employee 5"},
            "CREATE TABLE emp(empid INTEGER, deptid INTEGER, name VARCHAR, salary INTEGER, " +
                "PRIMARY KEY(empid, deptid)) WITH \"AFFINITY_KEY=deptid\"",
            "CREATE TABLE dept(deptid INTEGER, name VARCHAR, addr VARCHAR, PRIMARY KEY(deptid))");

        /** Query. */
        private final String sql;

        /** Query parameters. */
        private final Object[] params;

        /** Statements to create required tables. */
        private final String[] ddl;

        /** */
        Query(String sql, Object[] params, String... ddl) {
            this.sql = sql;
            this.params = params;
            this.ddl = ddl;
        }

        /** */
        private static String insertTableDdl() {
            return "CREATE TABLE dept(ycsb_key int PRIMARY KEY, " +
                IntStream.range(1, 11).mapToObj(i -> "field" + i + " varchar(100)").collect(joining(", ")) + ")";
        }
    }
}

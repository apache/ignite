/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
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

package org.apache.ignite.internal.processors.query.calcite.planner;

import java.util.ArrayList;
import java.util.List;
import org.apache.calcite.rel.core.Exchange;
import org.apache.calcite.rel.core.Spool;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlWithItem;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.util.SqlBasicVisitor;
import org.apache.calcite.tools.ValidationException;
import org.apache.ignite.internal.processors.cache.query.IgniteQueryErrorCode;
import org.apache.ignite.internal.processors.query.IgniteSQLException;
import org.apache.ignite.internal.processors.query.calcite.exec.exp.IgniteScalarFunction;
import org.apache.ignite.internal.processors.query.calcite.prepare.IgnitePlanner;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteCorrelatedNestedLoopJoin;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteIndexScan;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteRecursiveTableScan;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteRepeatUnion;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteSort;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteTableScan;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteUnionAll;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteValues;
import org.apache.ignite.internal.processors.query.calcite.schema.IgniteSchema;
import org.apache.ignite.internal.processors.query.calcite.trait.IgniteDistribution;
import org.apache.ignite.internal.processors.query.calcite.trait.IgniteDistributions;
import org.apache.ignite.testframework.GridTestUtils;
import org.junit.jupiter.api.Test;

/** Planner tests for recursive common table expressions. */
public class RecursiveCtePlannerTest extends AbstractPlannerTest {
    /** Employee hierarchy query used for distribution and index planning checks. */
    private static final String EMPLOYEE_HIERARCHY_QUERY =
        "WITH RECURSIVE employee_hierarchy (id, manager_id, depth) AS (" +
            "SELECT id, manager_id, 0 FROM employee WHERE manager_id IS NULL " +
            "UNION ALL " +
            "SELECT e.id, e.manager_id, h.depth + 1 " +
            "FROM employee e " +
            "JOIN employee_hierarchy h ON e.manager_id = h.id" +
        ") " +
        "SELECT id, manager_id, depth FROM employee_hierarchy";

    /** Employee hierarchy query that requests indexed correlated lookups in the recursive term. */
    private static final String INDEXED_EMPLOYEE_HIERARCHY_QUERY =
        EMPLOYEE_HIERARCHY_QUERY
            .replace("SELECT e.id", "SELECT /*+ CNL_JOIN */ e.id")
            .replace("FROM employee e", "FROM employee /*+ FORCE_INDEX(EMPLOYEE_MANAGER_IDX) */ e");

    /** Checks the physical operators used to maintain the recursive delta. */
    @Test
    public void testRecursiveDeltaPlan() throws Exception {
        IgniteSchema schema = new IgniteSchema(DEFAULT_SCHEMA);

        String sql =
            "WITH RECURSIVE numbers(n) AS (" +
                "SELECT 1 " +
                "UNION ALL " +
                "SELECT n + 1 FROM numbers WHERE n < 3" +
            ") " +
            "SELECT n FROM numbers";

        assertPlan(sql, schema, isInstanceOf(IgniteRepeatUnion.class)
            .and(hasDistribution(IgniteDistributions.single()))
            .and(input(0, isInstanceOf(IgniteValues.class)))
            .and(input(1, hasChildThat(isInstanceOf(IgniteRecursiveTableScan.class))))
        );

        assertPlan(sql.replace("WITH RECURSIVE", "WITH"), schema, isInstanceOf(IgniteRepeatUnion.class)
            .and(input(1, hasChildThat(isInstanceOf(IgniteRecursiveTableScan.class)))));
    }

    /** Both terms can depend on the enclosing row, even below a projection. */
    @Test
    public void testCorrelatedRecursiveCtePlan() throws Exception {
        String sql = "SELECT (" +
                "WITH RECURSIVE numbers(n) AS (" +
                    "SELECT u.start_at " +
                    "UNION ALL " +
                    "SELECT n + 1 FROM numbers WHERE n < u.stop_at" +
                ") SELECT MAX(n) FROM numbers" +
            ") FROM (VALUES (1, 3), (2, 4)) AS u(start_at, stop_at)";

        assertPlan(sql, new IgniteSchema(DEFAULT_SCHEMA), nodeOrAnyChild(isInstanceOf(IgniteCorrelatedNestedLoopJoin.class)
            .and(input(1, hasChildThat(isInstanceOf(IgniteRepeatUnion.class)
                .and(hasDistribution(IgniteDistributions.single()))
                .and(rel -> rel.correlation().correlated() && rel.rewindability().rewindable()))))));
    }

    /** Sorting the recursive UNION must not introduce a sort in either recursive branch or above it. */
    @Test
    public void testRecursiveCteOrderByIsIgnored() throws Exception {
        for (String keyword : new String[] {"", "RECURSIVE "}) {
            for (String direction : new String[] {"ASC", "DESC"}) {
                for (String union : new String[] {"UNION ALL", "UNION DISTINCT"}) {
                    assertPlan("WITH " + keyword + "numbers(n) AS (SELECT 1 " + union +
                        " SELECT n + 1 FROM numbers WHERE n < 3 ORDER BY n " + direction +
                        ") SELECT n FROM numbers", new IgniteSchema(DEFAULT_SCHEMA),
                        isInstanceOf(IgniteRepeatUnion.class)
                            .and(hasChildThat(isInstanceOf(IgniteSort.class)).negate())
                            .and(input(1, hasChildThat(isInstanceOf(IgniteRecursiveTableScan.class)))));
                }
            }
        }
    }

    /** Row limiting together with ORDER BY must fail explicitly rather than be silently discarded. */
    @Test
    public void testRecursiveCteOrderByWithRowLimitingIsRejected() throws Exception {
        for (String keyword : new String[] {"", "RECURSIVE "}) {
            for (String limit : new String[] {"FETCH FIRST 2 ROWS ONLY", "LIMIT 2", "OFFSET 1 ROW"}) {
                String sql = "WITH " + keyword + "numbers(n) AS (SELECT 1 UNION ALL " +
                    "SELECT n + 1 FROM numbers WHERE n < 3 ORDER BY n " + limit + ") SELECT n FROM numbers";

                try (IgnitePlanner planner = plannerCtx(sql, new IgniteSchema(DEFAULT_SCHEMA)).planner()) {
                    SqlNode node = planner.parse(sql);

                    ValidationException err = (ValidationException)GridTestUtils.assertThrows(log,
                        () -> planner.validate(node), ValidationException.class,
                        "Unsupported recursive CTE: ORDER BY with FETCH, LIMIT or OFFSET is not supported");

                    assertTrue(sql, err.getCause() instanceof IgniteSQLException);
                    assertEquals(sql, IgniteQueryErrorCode.UNSUPPORTED_OPERATION,
                        ((IgniteSQLException)err.getCause()).statusCode());
                }
            }
        }
    }

    /** The inferred flag must be set before Calcite registers CTE scopes, including nested WITH clauses. */
    @Test
    public void testImplicitRecursiveFlags() throws Exception {
        assertRecursiveFlags("WITH numbers(n) AS (SELECT 1 UNION ALL " +
            "SELECT x.n + 1 FROM numbers x WHERE x.n < 3) SELECT * FROM numbers", true);

        assertRecursiveFlags("WITH seed(n) AS (SELECT 1), numbers(n) AS (SELECT n FROM seed UNION ALL " +
            "SELECT n + 1 FROM numbers WHERE n < 3), result AS (SELECT * FROM numbers) SELECT * FROM result",
            false, true, false);

        assertRecursiveFlags("SELECT * FROM (WITH numbers(n) AS (SELECT 1 UNION ALL " +
            "SELECT n + 1 FROM numbers WHERE n < 3) SELECT * FROM numbers)", true);

        assertRecursiveFlags("WITH \"Numbers\"(n) AS (SELECT 1 UNION ALL " +
            "SELECT n + 1 FROM \"Numbers\" WHERE n < 3) SELECT * FROM \"Numbers\"", true);
    }

    /** Subquery self-references are inferred as recursive, but rejected during validation. */
    @Test
    public void testUnsupportedSubqueryRecursiveFlags() throws Exception {
        assertUnsupportedRecursiveFlags("WITH numbers(n) AS (SELECT 1 UNION ALL " +
            "SELECT n + 1 FROM (SELECT * FROM numbers) x WHERE n < 3) SELECT * FROM numbers", true);

        assertUnsupportedRecursiveFlags("WITH numbers(n) AS (SELECT 1 UNION ALL " +
            "SELECT (SELECT n + 1 FROM numbers WHERE n < 3)) SELECT * FROM numbers", true);
    }

    /** Identifiers in expressions, aliases and qualified table names must not enable recursion. */
    @Test
    public void testOrdinaryCteFlags() throws Exception {
        assertRecursiveFlags("WITH numbers(n) AS (SELECT n FROM numbers) SELECT * FROM numbers", false);

        assertRecursiveFlags("WITH numbers(n) AS (SELECT n FROM numbers UNION ALL SELECT 2) " +
            "SELECT * FROM numbers", false);

        assertRecursiveFlags("WITH numbers(n) AS (SELECT 1 UNION ALL " +
            "SELECT numbers FROM (VALUES (2)) x(numbers)) SELECT * FROM numbers", false);

        assertRecursiveFlags("WITH numbers(n) AS (SELECT 1 UNION ALL " +
            "SELECT numbers.n FROM (VALUES (2)) numbers(n)) SELECT * FROM numbers", false);

        assertRecursiveFlags("WITH numbers(n) AS (SELECT 1 UNION ALL " +
            "SELECT n FROM PUBLIC.numbers) SELECT * FROM numbers", false);

        assertRecursiveFlags("WITH \"numbers\"(n) AS (SELECT 1 UNION ALL " +
            "SELECT n FROM NUMBERS) SELECT * FROM \"numbers\"", false);
    }

    /** Inner CTEs hide the outer name only where they are visible. */
    @Test
    public void testNestedCteFlags() throws Exception {
        assertRecursiveFlags("WITH numbers(n) AS (SELECT 1 UNION ALL " +
            "SELECT * FROM (WITH numbers(n) AS (SELECT 2) SELECT * FROM numbers)) SELECT * FROM numbers",
            false, false);

        assertRecursiveFlags("WITH numbers(n) AS (SELECT 1 UNION ALL " +
            "SELECT * FROM (WITH numbers(n) AS (SELECT 2), x AS (SELECT * FROM numbers) SELECT * FROM x)) " +
            "SELECT * FROM numbers", false, false, false);

        assertRecursiveFlags("WITH numbers(n) AS (SELECT 1 UNION ALL " +
            "SELECT * FROM (WITH numbers(n) AS (SELECT 2 UNION ALL SELECT n + 1 FROM numbers WHERE n < 3) " +
            "SELECT * FROM numbers)) SELECT * FROM numbers", false, true);
    }

    /** References to an outer recursive CTE from nested WITH queries are inferred, but unsupported. */
    @Test
    public void testUnsupportedNestedCteFlags() throws Exception {
        assertUnsupportedRecursiveFlags("WITH numbers(n) AS (SELECT 1 UNION ALL " +
            "SELECT n + 1 FROM (WITH numbers(n) AS (SELECT n FROM numbers WHERE n < 3) " +
            "SELECT * FROM numbers)) SELECT * FROM numbers", true, false);

        assertUnsupportedRecursiveFlags("WITH numbers(n) AS (SELECT 1 UNION ALL " +
            "SELECT n + 1 FROM (WITH x AS (SELECT n FROM numbers WHERE n < 3), numbers(n) AS (SELECT 9) " +
            "SELECT * FROM x)) SELECT * FROM numbers", true, false, false);

        assertUnsupportedRecursiveFlags("WITH numbers(n) AS (SELECT 1 UNION ALL " +
            "SELECT n + 1 FROM (WITH numbers(n) AS (SELECT n FROM numbers WHERE n < 2 UNION ALL " +
            "SELECT n + 1 FROM numbers WHERE n < 2) SELECT * FROM numbers)) SELECT * FROM numbers", true, true);
    }

    /** Validates real SQL and checks flags on parsed WITH items in pre-order. */
    private void assertRecursiveFlags(String sql, boolean... expected) throws Exception {
        assertRecursiveFlags(sql, expected, false);
    }

    /** Checks the inferred flags and the validation error for unsupported recursive references. */
    private void assertUnsupportedRecursiveFlags(String sql, boolean... expected) throws Exception {
        assertRecursiveFlags(sql, expected, true);
    }

    /** Checks the validation outcome and flags on parsed WITH items in pre-order. */
    private void assertRecursiveFlags(String sql, boolean[] expected, boolean unsupported) throws Exception {
        IgniteSchema schema = createSchema(createTable("NUMBERS", IgniteDistributions.single(), "N", Integer.class));

        try (IgnitePlanner planner = plannerCtx(sql, schema).planner()) {
            SqlNode node = planner.parse(sql);
            List<SqlWithItem> items = new ArrayList<>();

            node.accept(new SqlBasicVisitor<Void>() {
                /** {@inheritDoc} */
                @Override public Void visit(SqlCall call) {
                    if (call instanceof SqlWithItem)
                        items.add((SqlWithItem)call);

                    return super.visit(call);
                }
            });

            if (unsupported) {
                ValidationException err = (ValidationException)GridTestUtils.assertThrows(log,
                    () -> planner.validate(node), ValidationException.class,
                    "Unsupported recursive CTE: self-references inside subqueries are not supported");

                assertTrue(sql, err.getCause() instanceof IgniteSQLException);
                assertEquals(sql, IgniteQueryErrorCode.UNSUPPORTED_OPERATION,
                    ((IgniteSQLException)err.getCause()).statusCode());
            }
            else
                planner.validate(node);

            assertEquals(sql, expected.length, items.size());

            for (int i = 0; i < expected.length; i++)
                assertEquals(sql + " [item=" + i + ']', expected[i], items.get(i).recursive.booleanValue());
        }
    }

    /** DISTINCT semantics survive conversion and plan serialization. */
    @Test
    public void testRecursiveDistinctPlan() throws Exception {
        for (String union : new String[] {"UNION", "UNION DISTINCT"}) {
            assertPlan("WITH RECURSIVE numbers(n) AS (SELECT 1 " + union +
                " SELECT n FROM numbers) SELECT n FROM numbers",
                new IgniteSchema(DEFAULT_SCHEMA), isInstanceOf(IgniteRepeatUnion.class)
                    .and(rel -> !rel.all)
                    .and(hasDistribution(IgniteDistributions.single())));
        }
    }

    /** A replicated source can be read on the coordinator without an exchange. */
    @Test
    public void testRecursiveCteWithReplicatedTable() throws Exception {
        IgniteSchema schema = hierarchySchema(IgniteDistributions.broadcast(), false);

        assertPlan(EMPLOYEE_HIERARCHY_QUERY, schema, isInstanceOf(IgniteRepeatUnion.class)
            .and(hasDistribution(IgniteDistributions.single()))
            .and(hasChildThat(isInstanceOf(Exchange.class)).negate())
        );
    }

    /** A partitioned source has to be transferred to the coordinator-side recursive plan. */
    @Test
    public void testRecursiveCteWithPartitionedTable() throws Exception {
        IgniteDistribution distribution = IgniteDistributions.affinity(0, "EMPLOYEE", "hash");
        IgniteSchema schema = hierarchySchema(distribution, false);

        assertPlan(EMPLOYEE_HIERARCHY_QUERY, schema, isInstanceOf(IgniteRepeatUnion.class)
            .and(hasDistribution(IgniteDistributions.single()))
            .and(input(1, hasChildThat(isInstanceOf(Spool.class)
                .and(hasChildThat(isInstanceOf(Exchange.class))))))
        );
    }

    /** A replicated indexed input can be rewound without materialization. */
    @Test
    public void testRecursiveCteWithReplicatedIndexedTable() throws Exception {
        IgniteSchema schema = hierarchySchema(IgniteDistributions.broadcast(), true);

        assertPlan(INDEXED_EMPLOYEE_HIERARCHY_QUERY, schema, isInstanceOf(IgniteRepeatUnion.class)
            .and(hasDistribution(IgniteDistributions.single()))
            .and(input(1, hasChildThat(isInstanceOf(IgniteIndexScan.class))))
            .and(input(1, hasChildThat(isInstanceOf(Spool.class)).negate()))
        );
    }

    /** A non-deterministic projection in a table scan must be evaluated on every iteration. */
    @Test
    public void testNonDeterministicTableScanIsNotMaterialized() throws Exception {
        IgniteSchema schema = recursiveMarkersSchema(false);

        String sql = "WITH RECURSIVE numbers(n, marker) AS (" +
            "SELECT 1, 0 " +
            "UNION ALL " +
            "SELECT n + 1, v.marker " +
            "FROM numbers " +
            "CROSS JOIN (" +
                "SELECT nextRecursiveValue() AS marker FROM recursive_markers" +
            ") v " +
            "WHERE n < 4" +
            ") " +
            "SELECT n, marker FROM numbers";

        assertPlan(sql, schema, isInstanceOf(IgniteRepeatUnion.class)
            .and(input(1, hasChildThat(isInstanceOf(IgniteTableScan.class)
                .and(scan -> scan.projects() != null)
                .and(scan -> scan.projects().toString().contains("NEXTRECURSIVEVALUE")))))
            .and(input(1, hasChildThat(isInstanceOf(Spool.class)).negate()))
        );
    }

    /** A non-deterministic condition in an index scan must be evaluated on every iteration. */
    @Test
    public void testNonDeterministicIndexScanIsNotMaterialized() throws Exception {
        IgniteSchema schema = recursiveMarkersSchema(true);

        String sql = "WITH RECURSIVE numbers(n, marker) AS (" +
            "SELECT 1, 0 " +
            "UNION ALL " +
            "SELECT n + 1, " +
                "(SELECT marker FROM recursive_markers /*+ FORCE_INDEX */ " +
                    "WHERE id = numbers.n AND nextRecursiveValue() > 0) " +
            "FROM numbers " +
            "WHERE n < 4" +
            ") " +
            "SELECT n, marker FROM numbers";

        assertPlan(sql, schema, isInstanceOf(IgniteRepeatUnion.class)
            .and(input(1, hasChildThat(isInstanceOf(IgniteIndexScan.class)
                .and(scan -> scan.condition() != null)
                .and(scan -> scan.condition().toString().contains("NEXTRECURSIVEVALUE")))))
            .and(input(1, hasChildThat(isInstanceOf(Spool.class)).negate()))
        );
    }

    /** Calcite places multiple non-recursive branches into the seed input of RepeatUnion. */
    @Test
    public void testRecursiveCteWithMultipleSeedBranches() throws Exception {
        IgniteSchema schema = createSchema(
            createTable("T", IgniteDistributions.single(), "ID", SqlTypeName.INTEGER)
        );

        String sql =
            "WITH RECURSIVE numbers(n) AS (" +
                "SELECT ID FROM T WHERE ID = 1 " +
                "UNION ALL " +
                "SELECT ID FROM T WHERE ID = 2 " +
                "UNION ALL " +
                "SELECT n + 1 FROM numbers WHERE n < 3" +
            ") " +
            "SELECT n FROM numbers";

        assertPlan(sql, schema, isInstanceOf(IgniteRepeatUnion.class)
            .and(hasDistribution(IgniteDistributions.single()))
            .and(input(0, isInstanceOf(IgniteUnionAll.class)
                .and(input(0, isTableScan("T")))
                .and(input(1, isTableScan("T")))))
        );
    }

    /** Creates an employee table with the requested distribution and optional manager index. */
    private static IgniteSchema hierarchySchema(IgniteDistribution distribution, boolean withManagerIdx) {
        TestTable table = createTable(
            "EMPLOYEE",
            distribution,
            "ID", Integer.class,
            "MANAGER_ID", Integer.class
        );

        if (withManagerIdx)
            table.addIndex("EMPLOYEE_MANAGER_IDX", 1);

        return createSchema(table);
    }

    /** Creates a replicated table and registers a non-deterministic function used by scan tests. */
    private static IgniteSchema recursiveMarkersSchema(boolean withIndex) throws NoSuchMethodException {
        TestTable table = createTable(
            "RECURSIVE_MARKERS",
            IgniteDistributions.broadcast(),
            "ID", SqlTypeName.INTEGER,
            "MARKER", SqlTypeName.INTEGER
        );

        if (withIndex)
            table.addIndex("RECURSIVE_MARKERS_ID_IDX", 0);

        IgniteSchema schema = createSchema(table);

        schema.addFunction(
            "NEXTRECURSIVEVALUE",
            IgniteScalarFunction.create(
                RecursiveCtePlannerTest.class.getMethod("nextRecursiveValue"),
                false
            )
        );

        return schema;
    }

    /** Function used only to build a non-deterministic expression in planner tests. */
    public static int nextRecursiveValue() {
        return 1;
    }

}

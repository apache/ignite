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

package org.apache.ignite.internal.processors.query.calcite.planner;

import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.calcite.linq4j.tree.Types;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexVisitor;
import org.apache.calcite.rex.RexVisitorImpl;
import org.apache.calcite.util.Util;
import org.apache.ignite.internal.processors.query.calcite.exec.exp.IgniteScalarFunction;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteTableScan;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteValues;
import org.apache.ignite.internal.processors.query.calcite.rel.ProjectableFilterableTableScan;
import org.apache.ignite.internal.processors.query.calcite.schema.IgniteSchema;
import org.apache.ignite.internal.processors.query.calcite.trait.IgniteDistributions;
import org.apache.ignite.internal.processors.query.calcite.util.Commons;
import org.apache.ignite.internal.processors.query.calcite.util.RexUtils;
import org.junit.jupiter.api.Test;
import static org.apache.calcite.sql.type.SqlTypeName.INTEGER;
import static org.apache.ignite.internal.processors.query.calcite.trait.IgniteDistributions.single;

/**
 * Tests for Rex simplification.
 */
public class RexSimplificationPlannerTest extends AbstractPlannerTest {
    /**
     * @throws Exception If failed.
     */
    @Test
    public void testExtractCommonDisjunctionPart() throws Exception {
        IgniteSchema schema = createSchema(
            createTable("T1", IgniteDistributions.single(), "C1", INTEGER, "C2", INTEGER, "C3", INTEGER)
                .addIndex("IDX1", 0),
            createTable("T2", IgniteDistributions.single(), "C1", INTEGER, "C2", INTEGER, "C3", INTEGER)
                .addIndex("IDX2", 0)
        );

        // Simple equality predicate.
        assertPlan("SELECT * FROM t1 WHERE " +
                "(c1 = 0 and c2 = 1) or " +
                "(c1 = 0 and c3 = 2)", schema,
            isIndexScan("T1", "IDX1")
                .and(s -> "AND(=($t0, 0), OR(=($t1, 1), =($t2, 2)))".equals(s.condition().toString())));

        // Reversed equality predicate.
        assertPlan("SELECT * FROM t1 WHERE " +
                "(c1 = 0 and c2 = 1) or " +
                "(0 = c1 and c3 = 2)", schema,
            isIndexScan("T1", "IDX1")
                .and(s -> "AND(=($t0, 0), OR(=($t1, 1), =($t2, 2)))".equals(s.condition().toString())));

        // Simple more-than predicate.
        assertPlan("SELECT * FROM t1 WHERE " +
                "(c1 > 0 and c2 = 1) or " +
                "(c1 > 0 and c3 = 2)", schema,
            isIndexScan("T1", "IDX1")
                .and(s -> "AND(>($t0, 0), OR(=($t1, 1), =($t2, 2)))".equals(s.condition().toString())));

        // Reversed more-than predicate.
        assertPlan("SELECT * FROM t1 WHERE " +
                "(c1 > 0 and c2 = 1) or " +
                "(0 < c1 and c3 = 2)", schema,
            isIndexScan("T1", "IDX1")
                .and(s -> "AND(>($t0, 0), OR(=($t1, 1), =($t2, 2)))".equals(s.condition().toString())));

        // Conjunction left inside disjunction.
        assertPlan("SELECT * FROM t1 WHERE " +
                "(c1 = 0 and c2 = 1 and c3 = 0) or " +
                "(c1 = 0 and c2 = c3)", schema,
            isIndexScan("T1", "IDX1")
                .and(s -> "AND(=($t0, 0), OR(AND(=($t1, 1), =($t2, 0)), =($t1, $t2)))".equals(s.condition().toString())));

        // Three operands disjunction.
        assertPlan("SELECT * FROM t1 WHERE " +
                "(c1 = 0 and c2 = 1) or " +
                "(c1 = 0 and c3 = 2) or " +
                "(c1 = 0 and c2 = c3)", schema,
            isIndexScan("T1", "IDX1")
                .and(s -> "AND(=($t0, 0), OR(=($t1, 1), =($t2, 2), =($t1, $t2)))".equals(s.condition().toString())));

        // Two operands extraction.
        assertPlan("SELECT * FROM t1 WHERE " +
                "(c1 = 0 and c2 = 0 and c3 = 0) or " +
                "(c1 = 0 and c2 = 0 and c3 = 1) or " +
                "(c1 = 0 and c2 = 0 and c3 = 2)", schema,
            isIndexScan("T1", "IDX1")
                .and(satisfyCondition("AND(=($t0, 0), =($t1, 0), SEARCH($t2, Sarg[0, 1, 2]))")));

        // Disjunction equality first operand removal.
        assertPlan("SELECT * FROM t1 WHERE " +
                "(c1 = 0) or " +
                "(c1 = 0 and c2 = 0) or " +
                "(c1 = 0 and c2 = 1)", schema,
            isIndexScan("T1", "IDX1")
                .and(s -> "=($t0, 0)".equals(s.condition().toString())));

        // Disjunction equality last operand removal.
        assertPlan("SELECT * FROM t1 WHERE " +
                "(c1 = 0 and c2 = 0) or " +
                "(c1 = 0 and c2 = 1) or " +
                "(c1 = 0)", schema,
            isIndexScan("T1", "IDX1")
                .and(s -> "=($t0, 0)".equals(s.condition().toString())));

        // Disjunction complex conjunction operand removal.
        assertPlan("SELECT * FROM t1 WHERE " +
                "(c1 = 0 and c2 = 0 and c3 = 0) or " +
                "(c1 = 0 and c2 = 0 and c3 = 1) or " +
                "(c1 = 0 and c2 = 0)", schema,
            isIndexScan("T1", "IDX1")
                .and(satisfyCondition("AND(=($t0, 0), =($t1, 0))")));

        // Disjunction all operands removal.
        assertPlan("SELECT * FROM t1 WHERE " +
                "(c1 = 0) or " +
                "(c1 = 0)", schema,
            isIndexScan("T1", "IDX1")
                .and(s -> "=($t0, 0)".equals(s.condition().toString())));

        // Disjunction all except last operand removal.
        assertPlan("SELECT * FROM t1 WHERE " +
                "(c1 = 0) or " +
                "(c1 = 0 and c2 = 0)", schema,
            isIndexScan("T1", "IDX1")
                .and(s -> "=($t0, 0)".equals(s.condition().toString())));

        // Disjunction all except first operand removal.
        assertPlan("SELECT * FROM t1 WHERE " +
                "(c1 = 0 and c2 = 0) or " +
                "(c1 = 0)", schema,
            isIndexScan("T1", "IDX1")
                .and(s -> "=($t0, 0)".equals(s.condition().toString())));

        // Disjunction all complex operands removal.
        assertPlan("SELECT * FROM t1 WHERE " +
                "(c1 = 0 and c2 = 0) or " +
                "(c2 = 0 and c1 = 0)", schema,
            isIndexScan("T1", "IDX1")
                .and(satisfyCondition("AND(=($t0, 0), =($t1, 0))")));

        // Commutes and duplicates.
        assertPlan("SELECT * FROM t1 WHERE " +
                "(c1 = 0 and c2 = 0 and c3 = 0) or " +
                "(0 = c2 and c3 = 1 and c1 = 0 and c2 = 0) or " +
                "(c2 = 0 and c3 = 2 and c1 = 0 and c2 = 0)", schema,
            isIndexScan("T1", "IDX1")
                .and(satisfyCondition("AND(=($t0, 0), =($t1, 0), SEARCH($t2, Sarg[0, 1, 2]))")));

        // Simple join.
        assertPlan("SELECT * FROM t1 JOIN t2 ON (" +
                "(t1.c1 = t2.c1 and t1.c2 = 0) or " +
                "(t1.c1 = t2.c1 and t2.c2 = 0))", schema,
            isInstanceOf(Join.class)
                .and(s -> "AND(=($0, $3), OR(=($1, 0), =($4, 0)))".equals(s.getCondition().toString())));

        // Simple join reversed equality predicate.
        assertPlan("SELECT * FROM t1 JOIN t2 ON (" +
                "(t1.c1 = t2.c1 and t1.c2 = 0) or " +
                "(t2.c1 = t1.c1 and t2.c2 = 0))", schema,
            isInstanceOf(Join.class)
                .and(s -> "AND(=($0, $3), OR(=($1, 0), =($4, 0)))".equals(s.getCondition().toString())));

        // Join with filter push-down.
        assertPlan("SELECT * FROM t1 JOIN t2 ON (" +
                "(t1.c1 = t2.c1 and t1.c2 = 0 and t2.c2 = 0 and t1.c3 = 0) or " +
                "(t1.c1 = t2.c1 and t1.c2 = 0 and t2.c2 = 0 and t2.c3 = 0))", schema,
            isInstanceOf(Join.class)
                .and(s -> "AND(=($0, $3), OR(=($2, 0), =($5, 0)))".equals(s.getCondition().toString()))
                .and(hasChildThat(isInstanceOf(ProjectableFilterableTableScan.class)
                    .and(s -> "T1".equals(Util.last(s.getTable().getQualifiedName())))
                    .and(s -> "=($t1, 0)".equals(s.condition().toString()))
                ))
                .and(hasChildThat(isInstanceOf(ProjectableFilterableTableScan.class)
                    .and(s -> "T2".equals(Util.last(s.getTable().getQualifiedName())))
                    .and(s -> "=($t1, 0)".equals(s.condition().toString()))
                ))
        );

        // Can't simplify.
        assertPlan("SELECT * FROM t1 WHERE " +
                "(c1 = 0 and c2 = 1) or " +
                "(c1 = 0 and c3 = 2) or " +
                "(c1 = 1 and c2 = c3)", schema,
            isInstanceOf(ProjectableFilterableTableScan.class)
                .and(s -> "OR(AND(=($t0, 0), =($t1, 1)), AND(=($t0, 0), =($t2, 2)), AND(=($t0, 1), =($t1, $t2)))"
                    .equals(s.condition().toString()))
        );
    }

    /**
     * Checks that conditions on a single table are extracted from a disjunction and pushed down to the table scan.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testPushDownDisjunctionUnderJoins() throws Exception {
        IgniteSchema schema = createSchema(
            createTable("SUPPLIER", 100, single(), "ID", INTEGER, "NATION_ID", INTEGER),
            createTable("CUSTOMER", 1_500, single(), "ID", INTEGER, "NATION_ID", INTEGER),
            createTable("ORDERS", 15_000, single(), "SUPPLIER_ID", INTEGER, "CUSTOMER_ID", INTEGER),
            createTable("NATION", 25, single(), "ID", INTEGER, "CODE", INTEGER)
        );

        String joins = "SELECT n1.code AS code1, n2.code AS code2 " +
            "FROM supplier s, orders o, customer c, nation n1, nation n2 " +
            "WHERE s.id = o.supplier_id AND c.id = o.customer_id AND s.nation_id = n1.id AND c.nation_id = n2.id";

        String sql = joins + " AND ((n1.code = 1 AND n2.code = 3) OR (n1.code = 2 AND n2.code = 4))";

        Predicate<RelNode> bothNationsFiltered =
            hasChildThat(isTableScan("NATION")
                .and(s -> String.valueOf(s.condition()).contains("SEARCH($t1, Sarg[1, 2])")))
                .and(hasChildThat(isTableScan("NATION")
                    .and(s -> String.valueOf(s.condition()).contains("SEARCH($t1, Sarg[3, 4])"))));

        assertPlan(sql, schema, bothNationsFiltered);

        // Disjunction above a correlated subquery.
        assertPlan(sql + " AND EXISTS (SELECT 1 FROM orders o2 WHERE o2.supplier_id = s.id)", schema, bothNationsFiltered);

        // Disjunction above a set operator.
        assertPlan("SELECT * FROM (" + joins + " UNION ALL " + joins + ") " +
            "WHERE (code1 = 1 AND code2 = 3) OR (code1 = 2 AND code2 = 4)", schema, bothNationsFiltered);

        // Disjunction with many other conditions.
        String otherConditions = IntStream.range(1, 30)
            .mapToObj(i -> " AND o.supplier_id * " + i + " <> o.customer_id + " + i)
            .collect(Collectors.joining());

        assertPlan(sql + otherConditions, schema, bothNationsFiltered);
    }

    /** */
    @Test
    public void testFunctionFilterReduction() throws Exception {
        IgniteSchema publicSchema = createSchema(createTable("T", single(), "ID", INTEGER));

        // Deterministic echo.
        publicSchema.addFunction("ECHO", IgniteScalarFunction.create(
            Types.lookupMethod(RexSimplificationPlannerTest.class, "echo", int.class), true));

        // Non-deterministic echo.
        publicSchema.addFunction("ECHO_ND", IgniteScalarFunction.create(
            Types.lookupMethod(RexSimplificationPlannerTest.class, "echo", int.class), false));

        // Deterministic function with literal reduced (always-true).
        assertPlan("SELECT * FROM t WHERE id = 0 AND echo(1) = 1", publicSchema, isTableScan("T")
            .and(s -> "=($t0, 0)".equals(s.condition().toString())));

        // Deterministic function with literal reduced (always-false).
        assertPlan("SELECT * FROM t WHERE id = 0 AND echo(0) = 1", publicSchema, isInstanceOf(IgniteValues.class)
            .and(v -> v.getTuples().isEmpty()));

        // Deterministic function with another deterministic function reduced.
        assertPlan("SELECT * FROM t WHERE id = 0 AND echo(echo(1)) = 1", publicSchema, isTableScan("T")
            .and(s -> "=($t0, 0)".equals(s.condition().toString())));

        // Deterministic function with column not reduced.
        assertPlan("SELECT * FROM t WHERE id = 0 AND echo(id) = 1", publicSchema, isTableScan("T")
            .and(s -> "AND(=($t0, 0), =(ECHO($t0), 1))".equals(s.condition().toString())));

        // Deterministic function with dynamic param not reduced.
        assertPlan("SELECT * FROM t WHERE id = 0 AND echo(?::int) = ?", publicSchema, isTableScan("T")
            .and(s -> "AND(=($t0, 0), =(ECHO(CAST(?0):INTEGER), ?1))".equals(s.condition().toString())));

        // Non-deterministic function not reduced.
        assertPlan("SELECT * FROM t WHERE id = 0 AND echo_nd(1) = 1", publicSchema, isTableScan("T")
            .and(s -> "AND(=($t0, 0), =(ECHO_ND(1), 1))".equals(s.condition().toString())));

        // Deterministic function with non-deterministic function not reduced.
        assertPlan("SELECT * FROM t WHERE id = 0 AND echo(echo_nd(1)) = 1", publicSchema, isTableScan("T")
            .and(s -> "AND(=($t0, 0), =(ECHO(ECHO_ND(1)), 1))".equals(s.condition().toString())));
    }

    /** */
    @Test
    public void testSearchOperandsGrouping() throws Exception {
        IgniteSchema publicSchema = createSchema(createTable("T", single(), "ID", INTEGER));

        String in = IntStream.range(1, RexUtils.SEARCH_EXPAND_OPERANDS_LIMIT * 3)
            .mapToObj(Integer::toString).collect(Collectors.joining(", "));

        assertPlan("SELECT * FROM t WHERE id IN (" + in + ")", publicSchema, isTableScan("T")
            .and(checkOperandsLimit()));

        assertPlan("SELECT * FROM t WHERE id NOT IN (" + in + ")", publicSchema, isTableScan("T")
            .and(checkOperandsLimit()));
    }

    /** */
    private Predicate<IgniteTableScan> checkOperandsLimit() {
        return n -> {
            RexNode expandedSearch = RexUtils.expandSearchNullableRecursive(Commons.emptyCluster().getRexBuilder(),
                null, n.condition());

            RexVisitor<Void> operandsChecker = new RexVisitorImpl<>(true) {
                @Override public Void visitCall(RexCall call) {
                    assertTrue("Unexpected operands count: " + call.getOperands().size(),
                        call.getOperands().size() <= RexUtils.SEARCH_EXPAND_OPERANDS_LIMIT);

                    return super.visitCall(call);
                }
            };

            expandedSearch.accept(operandsChecker);

            return true;
        };
    }

    /** */
    public static int echo(int val) {
        return val;
    }
}

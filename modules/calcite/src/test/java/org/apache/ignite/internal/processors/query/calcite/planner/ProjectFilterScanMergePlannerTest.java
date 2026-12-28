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

import java.util.List;
import java.util.Objects;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.rules.ProjectRemoveRule;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.ignite.internal.processors.query.calcite.prepare.IgnitePlanner;
import org.apache.ignite.internal.processors.query.calcite.prepare.PlannerPhase;
import org.apache.ignite.internal.processors.query.calcite.prepare.PlanningContext;
import org.apache.ignite.internal.processors.query.calcite.prepare.bounds.SearchBounds;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteAggregate;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteIndexScan;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteTableScan;
import org.apache.ignite.internal.processors.query.calcite.schema.IgniteSchema;
import org.apache.ignite.internal.processors.query.calcite.trait.IgniteDistributions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.apache.calcite.sql.type.SqlTypeName.INTEGER;

/**
 * Tests ProjectScanMergeRule and FilterScanMergeRule.
 */
public class ProjectFilterScanMergePlannerTest extends AbstractPlannerTest {
    /** Public schema. */
    private IgniteSchema publicSchema;

    /** {@inheritDoc} */
    @BeforeEach
    @Override public void setup() {
        super.setup();

        publicSchema = createSchema(
            createTable("TBL", IgniteDistributions.single(), "A", INTEGER, "B", INTEGER, "C", INTEGER)
        );
    }

    /** */
    @Test
    public void testProjectFilterMerge() throws Exception {
        // Order of merge: ((scan + filter) + project).
        assertPlan("SELECT a, b FROM tbl WHERE c = 0", publicSchema, isInstanceOf(IgniteTableScan.class)
            .and(scan -> scan.projects() != null)
            .and(scan -> "[$t0, $t1]".equals(scan.projects().toString()))
            .and(scan -> scan.condition() != null)
            .and(scan -> "=($t2, 0)".equals(scan.condition().toString()))
            .and(scan -> ImmutableBitSet.of(0, 1, 2).equals(scan.requiredColumns()))
        );
    }

    /** */
    @Test
    public void testIdentityFilterMerge() throws Exception {
        // Order of merge: ((scan + filter) + identity).
        assertPlan("SELECT a, b, c FROM tbl WHERE c = 0", publicSchema, isInstanceOf(IgniteTableScan.class)
            .and(scan -> scan.projects() == null)
            .and(scan -> scan.condition() != null)
            .and(scan -> "=($t2, 0)".equals(scan.condition().toString()))
            .and(scan -> ImmutableBitSet.of(0, 1, 2).equals(scan.requiredColumns()))
        );
    }

    /** */
    @Test
    public void testProjectFilterMergeIndex() throws Exception {
        // Test project and filter merge into index scan.
        TestTable tbl = ((TestTable)publicSchema.getTable("TBL"));
        tbl.addIndex("IDX_C", 2);

        // Without index condition shift.
        assertPlan("SELECT a, b FROM tbl WHERE c = 0", publicSchema, isInstanceOf(IgniteIndexScan.class)
            .and(scan -> scan.projects() != null)
            .and(scan -> "[$t0, $t1]".equals(scan.projects().toString()))
            .and(scan -> scan.condition() != null)
            .and(scan -> "=($t2, 0)".equals(scan.condition().toString()))
            .and(scan -> ImmutableBitSet.of(0, 1, 2).equals(scan.requiredColumns()))
            .and(scan -> "[=($t2, 0)]".equals(searchBoundsCondition(scan.searchBounds()).toString()))
        );

        // Index condition shifted according to requiredColumns.
        assertPlan("SELECT b FROM tbl WHERE c = 0", publicSchema, isInstanceOf(IgniteIndexScan.class)
            .and(scan -> scan.projects() != null)
            .and(scan -> "[$t0]".equals(scan.projects().toString()))
            .and(scan -> scan.condition() != null)
            .and(scan -> "=($t1, 0)".equals(scan.condition().toString()))
            .and(scan -> ImmutableBitSet.of(1, 2).equals(scan.requiredColumns()))
            .and(scan -> "[=($t1, 0)]".equals(searchBoundsCondition(scan.searchBounds()).toString()))
        );
    }

    /** */
    @Test
    public void testIdentityFilterMergeIndex() throws Exception {
        // Test project and filter merge into index scan.
        TestTable tbl = ((TestTable)publicSchema.getTable("TBL"));
        tbl.addIndex("IDX_C", 2);

        // Without index condition shift.
        assertPlan("SELECT a, b, c FROM tbl WHERE c = 0", publicSchema, isInstanceOf(IgniteIndexScan.class)
            .and(scan -> scan.projects() == null)
            .and(scan -> scan.condition() != null)
            .and(scan -> "=($t2, 0)".equals(scan.condition().toString()))
            .and(scan -> ImmutableBitSet.of(0, 1, 2).equals(scan.requiredColumns()))
            .and(scan -> "[=($t2, 0)]".equals(searchBoundsCondition(scan.searchBounds()).toString()))
        );

        // Index condition shift and identity.
        assertPlan("SELECT b, c FROM tbl WHERE c = 0", publicSchema, isInstanceOf(IgniteIndexScan.class)
            .and(scan -> scan.projects() == null)
            .and(scan -> scan.condition() != null)
            .and(scan -> "=($t1, 0)".equals(scan.condition().toString()))
            .and(scan -> ImmutableBitSet.of(1, 2).equals(scan.requiredColumns()))
            .and(scan -> "[=($t1, 0)]".equals(searchBoundsCondition(scan.searchBounds()).toString()))
        );
    }

    /** */
    @Test
    public void testProjectFilterProjectMerge() throws Exception {
        // Inner query contains correlate, it prevents filter to be moved below project, and after HEP_FILTER_PUSH_DOWN
        // phase we should have chain Project - Filter - Project - Scan. Whole this chain should be merged into a single
        // table scan on the next phases. Order of merge: (((scan + inner project) + filter) + outer project).
        String sql = "SELECT (SELECT a+2 FROM (SELECT c, a+1 AS a FROM tbl) AS t2 WHERE t2.c = t1.c) FROM tbl AS t1";

        assertPlan(sql, publicSchema, hasChildThat(isInstanceOf(IgniteAggregate.class)
            .and(input(isInstanceOf(IgniteTableScan.class)
                .and(scan -> scan.projects() != null)
                .and(scan -> "[+(+($t0, 1), 2)]".equals(scan.projects().toString()))
                .and(scan -> scan.condition() != null)
                .and(scan -> "=($t1, $cor0.C)".equals(scan.condition().toString()))
                .and(scan -> ImmutableBitSet.of(0, 2).equals(scan.requiredColumns()))
            ))));
    }

    /** */
    @Test
    public void testIdentityFilterProjectMerge() throws Exception {
        // The same as two projects merge, but outer project is identity and should be eliminated together with inner
        // project by project to scan merge rule.
        String sql = "SELECT (SELECT a FROM (SELECT a, a+1 FROM tbl) AS t2 WHERE t2.a = t1.a) FROM tbl AS t1";

        assertPlan(sql, publicSchema, hasChildThat(isInstanceOf(IgniteAggregate.class)
            .and(input(isInstanceOf(IgniteTableScan.class)
                .and(scan -> scan.projects() == null)
                .and(scan -> scan.condition() != null)
                .and(scan -> "=($t0, $cor0.A)".equals(scan.condition().toString()))
                .and(scan -> ImmutableBitSet.of(0).equals(scan.requiredColumns()))
            ))), "ProjectFilterTransposeRule");

        // Filter on project that is not permutation should be merged too.
        sql = "SELECT (SELECT a FROM (SELECT a+1 AS a FROM tbl) AS t2 WHERE t2.a = t1.a) FROM tbl AS t1";

        assertPlan(sql, publicSchema, hasChildThat(isInstanceOf(IgniteAggregate.class)
            .and(input(isInstanceOf(IgniteTableScan.class)
                .and(scan -> scan.projects() != null)
                .and(scan -> "[+($t0, 1)]".equals(scan.projects().toString()))
                .and(scan -> scan.condition() != null)
                .and(scan -> "=(+($t0, 1), $cor0.A)".equals(scan.condition().toString()))
                .and(scan -> ImmutableBitSet.of(0).equals(scan.requiredColumns()))
            ))), "ProjectFilterTransposeRule");
    }

    /** */
    @Test
    public void testProjectFilterIdentityMerge() throws Exception {
        // The same as two projects merge, but inner project is identity and should be eliminated by project to scan
        // merge rule.
        String sql = "SELECT (SELECT a+2 FROM (SELECT a, c FROM tbl) AS t2 WHERE t2.c = t1.c) FROM tbl AS t1";

        assertPlan(sql, publicSchema, hasChildThat(isInstanceOf(IgniteAggregate.class)
            .and(input(isInstanceOf(IgniteTableScan.class)
                .and(scan -> scan.projects() != null)
                .and(scan -> "[+($t0, 2)]".equals(scan.projects().toString()))
                .and(scan -> scan.condition() != null)
                .and(scan -> "=($t1, $cor0.C)".equals(scan.condition().toString()))
                .and(scan -> ImmutableBitSet.of(0, 2).equals(scan.requiredColumns()))
            ))));
    }

    /** */
    @Test
    public void testIdentityFilterIdentityMerge() throws Exception {
        // The same as two projects merge, but projects are identity and should be eliminated by project to scan
        // merge rule.
        String sql = "SELECT (SELECT c FROM (SELECT a AS c FROM tbl) AS t2 WHERE t2.c = t1.c) FROM tbl AS t1";

        assertPlan(sql, publicSchema, hasChildThat(isInstanceOf(IgniteAggregate.class)
            .and(input(isInstanceOf(IgniteTableScan.class)
                .and(scan -> scan.projects() == null)
                .and(scan -> scan.condition() != null)
                .and(scan -> "=($t0, $cor0.C)".equals(scan.condition().toString()))
                .and(scan -> ImmutableBitSet.of(0).equals(scan.requiredColumns()))
            ))));
    }

    /** */
    @Test
    public void testFilterProjectFilterMerge() throws Exception {
        String sql = "SELECT * FROM (SELECT c, a FROM tbl WHERE a = 1) WHERE c = 1";

        assertPlan(sql, publicSchema, isInstanceOf(IgniteTableScan.class)
                .and(scan -> scan.projects() != null)
                .and(scan -> "[$t1, $t0]".equals(scan.projects().toString()))
                .and(scan -> scan.condition() != null)
                .and(scan -> "AND(=($t0, 1), =($t1, 1))".equals(scan.condition().toString()))
                .and(scan -> ImmutableBitSet.of(0, 2).equals(scan.requiredColumns())),
            "ProjectFilterTransposeRule", "FilterProjectTransposeRule");
    }

    /** */
    @Test
    public void testFilterIdentityFilterMerge() throws Exception {
        String sql = "SELECT * FROM (SELECT a, c FROM tbl WHERE a = 1) WHERE c = 1";

        assertPlan(sql, publicSchema, isInstanceOf(IgniteTableScan.class)
                .and(scan -> scan.projects() == null)
                .and(scan -> scan.condition() != null)
                .and(scan -> "AND(=($t0, 1), =($t1, 1))".equals(scan.condition().toString()))
                .and(scan -> ImmutableBitSet.of(0, 2).equals(scan.requiredColumns())),
            "ProjectFilterTransposeRule", "FilterProjectTransposeRule");
    }

    /** */
    @Test
    public void testFilterFilterMerge() throws Exception {
        String sql = "SELECT * FROM (SELECT a FROM tbl WHERE a = 1) WHERE a = 1";

        assertPlan(sql, publicSchema, isInstanceOf(IgniteTableScan.class)
            .and(scan -> scan.projects() == null)
            .and(scan -> scan.condition() != null)
            .and(scan -> "=($t0, 1)".equals(scan.condition().toString()))
            .and(scan -> ImmutableBitSet.of(0).equals(scan.requiredColumns())));
    }

    /** Checks that trivial projects are removed before the main optimization phase. */
    @Test
    public void testTrivialProjectRemove() throws Exception {
        Predicate<RelNode> trivialProject = byClass(Project.class, p -> ProjectRemoveRule.isTrivial((Project)p));

        for (String sql : List.of(
            "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS t(id, val)",
            "SELECT * FROM tbl t1 JOIN tbl t2 ON t1.a = t2.a",
            "SELECT * FROM (SELECT a, COUNT(*) FROM tbl GROUP BY a)",
            "SELECT * FROM (SELECT a FROM tbl UNION ALL SELECT b FROM tbl)"
        )) {
            PlanningContext ctx = plannerCtx(sql, publicSchema);

            try (IgnitePlanner planner = ctx.planner()) {
                RelNode rel = planner.rel(planner.validate(planner.parse(sql))).rel;

                assertFalse(findNodes(rel, trivialProject).isEmpty());

                rel = planner.transform(PlannerPhase.HEP_PROJECT_PUSH_DOWN, rel.getTraitSet(), rel);

                assertTrue(findNodes(rel, trivialProject).isEmpty());
            }

            assertPlan(sql, publicSchema, rel -> findNodes(rel, trivialProject).isEmpty());
        }
    }

    /**
     * Check that not correlated part of correllated filter is merged into scan and trim unused fields is applied.
     */
    @Test
    public void testCorrelatedFilterWithTrimMerge() throws Exception {
        IgniteSchema schema = createSchema(
            // Create table with random distributeion, to avoid correlated filter to scan merging.
            createTable("TBL", IgniteDistributions.random(), "A", INTEGER, "B", INTEGER, "C", INTEGER)
        );

        String sql = "SELECT (SELECT a FROM tbl t2 WHERE t1.a = t2.a AND b > 1) FROM tbl AS t1";

        assertPlan(sql, schema, hasChildThat(isInstanceOf(IgniteAggregate.class)
            .and(hasChildThat(isTableScan("TBL")
                .and(scan -> scan.condition() != null)
                .and(scan -> ">($t1, 1)".equals(scan.condition().toString()))
                .and(scan -> ImmutableBitSet.of(0, 1).equals(scan.requiredColumns())))))
        );
    }

    /**
     * Check that filter with always-false condition is not merged to scan and replaced with empty values.
     */
    @Test
    public void testAlwaysFalseFilterNotMerged() throws Exception {
        // Trimmed fields, not reduced condition.
        assertPlan("SELECT a FROM tbl WHERE false", publicSchema,
            nodeOrAnyChild(isTableScan("TBL")).negate());

        // Trimmed fields, reduced condition.
        assertPlan("SELECT a FROM tbl WHERE a = 1 AND a = 0", publicSchema,
            nodeOrAnyChild(isTableScan("TBL")).negate());

        // Not trimmed fields, not reduced condition.
        assertPlan("SELECT * FROM tbl WHERE false", publicSchema,
            nodeOrAnyChild(isTableScan("TBL")).negate());

        // Not trimmed fields, reduced condition.
        assertPlan("SELECT * FROM tbl WHERE a = 1 AND a = 0", publicSchema,
            nodeOrAnyChild(isTableScan("TBL")).negate());
    }

    /** */
    private static List<RexNode> searchBoundsCondition(List<SearchBounds> searchBounds) {
        return searchBounds.stream().filter(Objects::nonNull).map(SearchBounds::condition).collect(Collectors.toList());
    }
}

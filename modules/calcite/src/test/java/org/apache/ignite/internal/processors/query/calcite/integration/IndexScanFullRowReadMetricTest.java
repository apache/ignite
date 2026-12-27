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

package org.apache.ignite.internal.processors.query.calcite.integration;

import java.util.List;
import org.apache.ignite.spi.metric.LongMetric;
import org.junit.jupiter.api.Test;

import static org.apache.ignite.internal.metric.IoStatisticsHolderIndex.FULL_ROW_READS;
import static org.apache.ignite.internal.metric.IoStatisticsType.SORTED_INDEX;
import static org.apache.ignite.internal.processors.metric.impl.MetricUtils.metricName;

/** Tests Calcite row lookups that bypass index boundary comparison. */
public class IndexScanFullRowReadMetricTest extends AbstractBasicIntegrationTest {
    /** */
    private static final String CACHE_NAME = "FULL_ROW_READ_TEST";

    /** {@inheritDoc} */
    @Override protected int nodeCount() {
        return 1;
    }

    /** COUNT and MIN must count fallback reads needed to skip NULL values. */
    @Test
    public void testNotNullFilter() {
        sql("CREATE TABLE T (id INT PRIMARY KEY, val INT, num INT) WITH \"CACHE_NAME=" + CACHE_NAME + "\"");
        sql("CREATE INDEX T_VAL ON T(val) INLINE_SIZE 0");
        sql("CREATE INDEX T_NUM ON T(num)");

        for (int i = 0; i < 100; i++)
            sql("INSERT INTO T VALUES (?, ?, ?)", i, i < 10 ? null : i, i < 10 ? null : i);

        checkAggregate("COUNT", "val", "T_VAL", 90L, "IgniteIndexCount", 11);
        checkAggregate("MIN", "val", "T_VAL", 10, "IgniteIndexBound", 11);
        checkAggregate("MAX", "val", "T_VAL", 99, "IgniteIndexBound", 1);
        checkAggregate("COUNT", "num", "T_NUM", 90L, "IgniteIndexCount", 0);
        checkAggregate("MIN", "num", "T_NUM", 10, "IgniteIndexBound", 0);
    }

    /** A non-inlined key type also requires full rows to determine whether the key is NULL. */
    @Test
    public void testNotNullFilterForNonInlinedType() {
        sql("CREATE TABLE T (id INT PRIMARY KEY, val DECIMAL) WITH \"CACHE_NAME=" + CACHE_NAME + "\"");
        sql("CREATE INDEX T_VAL ON T(val)");

        for (int i = 0; i < 100; i++)
            sql("INSERT INTO T VALUES (?, ?)", i, i < 10 ? null : i);

        checkAggregate("COUNT", "val", "T_VAL", 90L, "IgniteIndexCount", 11);
    }

    /** Inline scan must count each cache row read after an insufficient-inline fallback. */
    @Test
    public void testInlineScan() {
        sql("CREATE TABLE T (id INT PRIMARY KEY, a INT, b BIGINT, c INT, d BIGINT) " +
            "WITH \"CACHE_NAME=" + CACHE_NAME + "\"");
        sql("CREATE INDEX T_AB ON T(a, b) INLINE_SIZE 5");
        sql("CREATE INDEX T_CD ON T(c, d)");

        for (int i = 0; i < 100; i++)
            sql("INSERT INTO T VALUES (?, ?, ?, ?, ?)", i, i, (long)i, i, (long)i);

        checkInlineScan("a, b", "T_AB", 100);
        checkInlineScan("c, d", "T_CD", 0);
    }

    /** */
    private void checkAggregate(String aggregate, String field, String idx, Object expected, String planNode,
        long expectedReads) {
        String qry = "SELECT /*+ FORCE_INDEX(" + idx + ") */ " + aggregate + '(' + field + ") FROM T";

        assertPlan(qry, planNode);

        long before = fullRowReads(idx);

        assertEquals(expected, sql(qry).get(0).get(0));
        assertEquals(expectedReads, fullRowReads(idx) - before);
    }

    /** */
    private void checkInlineScan(String fields, String idx, long expectedReads) {
        String qry = "SELECT /*+ FORCE_INDEX(" + idx + ") */ " + fields + " FROM T ORDER BY " + fields;

        assertPlan(qry, "inlineScan=[true]");

        long before = fullRowReads(idx);
        List<List<?>> rows = sql(qry);

        assertEquals(100, rows.size());

        for (int i = 0; i < rows.size(); i++) {
            assertEquals(i, rows.get(i).get(0));
            assertEquals((long)i, rows.get(i).get(1));
        }

        assertEquals(expectedReads, fullRowReads(idx) - before);
    }

    /** Ensures the test exercises the optimized path under test. */
    private void assertPlan(String qry, String fragment) {
        String plan = sql("EXPLAIN PLAN FOR " + qry).toString();

        assertTrue(plan, plan.contains(fragment));
    }

    /** */
    private long fullRowReads(String idx) {
        LongMetric metric = grid(0).context().metric()
            .registry(metricName(SORTED_INDEX.metricGroupName(), CACHE_NAME, idx)).findMetric(FULL_ROW_READS);

        assertNotNull(metric);

        return metric.value();
    }
}

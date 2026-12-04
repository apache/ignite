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
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.spi.metric.LongMetric;
import org.junit.jupiter.api.Test;

import static org.apache.ignite.internal.metric.IoStatisticsHolderIndex.FULL_ROW_READS;
import static org.apache.ignite.internal.metric.IoStatisticsType.SORTED_INDEX;
import static org.apache.ignite.internal.processors.metric.impl.MetricUtils.metricName;

/** Checks query fallbacks with both SQL engines. */
public class FullRowReadMetricSqlTest extends AbstractMultiEngineIntegrationTest {
    /** */
    private static final String CACHE_NAME = "FULL_ROW_READ_TEST";

    /** */
    private static final String IDX_NAME = "IDX_NAME";

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        stopAllGrids();
    }

    /** */
    @Test
    public void testInsufficientInline() throws Exception {
        checkSqlQuery(1, true);
    }

    /** Reading a non-indexed result column must not increase the counter when inline comparison succeeds. */
    @Test
    public void testSufficientInline() throws Exception {
        checkSqlQuery(128, false);
    }

    /** */
    private void checkSqlQuery(int inlineSize, boolean expectReads) throws Exception {
        IgniteEx ignite = startGrid();

        sql(ignite, "CREATE TABLE T (id INT PRIMARY KEY, name VARCHAR, payload VARCHAR) " +
            "WITH \"CACHE_NAME=" + CACHE_NAME + "\"");
        sql(ignite, "CREATE INDEX " + IDX_NAME + " ON T(name) INLINE_SIZE " + inlineSize);

        for (int i = 0; i < 100; i++)
            sql(ignite, "INSERT INTO T VALUES (?, ?, ?)", i, "common-prefix-" + i, "payload-" + i);

        LongMetric metric = ignite.context().metric()
            .registry(metricName(SORTED_INDEX.metricGroupName(), CACHE_NAME, IDX_NAME)).findMetric(FULL_ROW_READS);

        assertNotNull(metric);
        assertEquals(0, metric.value());

        String qry = "SELECT /*+ FORCE_INDEX(IDX_NAME) */ payload FROM T WHERE name = ?";

        String plan = sql(ignite, "EXPLAIN PLAN FOR " + qry, "common-prefix-50").toString();

        assertTrue(plan, plan.contains(IDX_NAME));

        List<List<?>> res = sql(ignite, qry, "common-prefix-50");

        assertEquals(1, res.size());
        assertEquals("payload-50", res.get(0).get(0));

        if (expectReads)
            assertTrue(metric.value() > 0);
        else
            assertEquals(0, metric.value());
    }
}

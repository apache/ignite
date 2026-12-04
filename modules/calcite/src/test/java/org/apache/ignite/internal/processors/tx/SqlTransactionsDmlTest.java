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

package org.apache.ignite.internal.processors.tx;

import java.util.List;
import org.apache.ignite.cache.query.FieldsQueryCursor;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.calcite.CalciteQueryEngineConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.processors.query.calcite.GridCommonAbstractWrapperTest;
import org.apache.ignite.transactions.Transaction;
import org.junit.jupiter.api.Test;

import static org.apache.ignite.transactions.TransactionConcurrency.PESSIMISTIC;
import static org.apache.ignite.transactions.TransactionIsolation.READ_COMMITTED;

/** */
public class SqlTransactionsDmlTest extends GridCommonAbstractWrapperTest {
    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName);

        cfg.getSqlConfiguration().setQueryEnginesConfiguration(new CalciteQueryEngineConfiguration());
        cfg.getTransactionConfiguration().setTxAwareQueriesEnabled(true);

        return cfg;
    }

    /** */
    @Test
    public void testInsertAfterDeleteInSameTransaction() throws Exception {
        IgniteEx node = startGrid(0);

        sql(node, "CREATE TABLE test (id INT PRIMARY KEY, val INT) WITH atomicity=TRANSACTIONAL");
        sql(node, "INSERT INTO test VALUES (1, 10)");

        try (Transaction tx = node.transactions().txStart(PESSIMISTIC, READ_COMMITTED)) {
            assertEquals(List.of(List.of(1L)), sql(node, "DELETE FROM test WHERE id = 1"));
            assertTrue(sql(node, "SELECT id FROM test").isEmpty());

            assertEquals(List.of(List.of(1L)), sql(node, "INSERT INTO test VALUES (1, 20)"));

            tx.commit();
        }

        assertEquals(List.of(List.of(1, 20)), sql(node, "SELECT id, val FROM test"));
    }

    /** */
    private List<List<?>> sql(IgniteEx node, String sql) {
        try (FieldsQueryCursor<List<?>> c = node.context().query().querySqlFields(new SqlFieldsQuery(sql), false)) {
            return c.getAll();
        }
    }
}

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
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteKeyValueModify;
import org.apache.ignite.transactions.Transaction;
import org.junit.jupiter.api.Test;

/**
 * Checks that a single row INSERT executed as a key-value operation is not enlisted into the caller's transaction
 * when transaction aware queries are disabled (the same way as INSERT executed by the regular flow).
 */
public class KeyValueInsertAmbientTransactionTest extends AbstractBasicIntegrationTest {
    /** */
    @Test
    public void testInsertIsNotEnlistedToAmbientTransaction() {
        sql("CREATE TABLE T1 (id int primary key, val varchar) WITH atomicity=transactional");

        IgniteCache<Object, Object> cache = client.cache("SQL_PUBLIC_T1");

        String plan = (String)cache.query(new SqlFieldsQuery("EXPLAIN PLAN FOR INSERT INTO T1 VALUES (1, 'a')"))
            .getAll().get(0).get(0);

        assertTrue(plan, plan.contains(IgniteKeyValueModify.class.getSimpleName()));

        try (Transaction tx = client.transactions().txStart()) {
            // Key-value flow.
            cache.query(new SqlFieldsQuery("INSERT INTO T1 VALUES (1, 'a')")).getAll();

            // Regular flow (multi-row insert).
            cache.query(new SqlFieldsQuery("INSERT INTO T1 VALUES (2, 'b'), (3, 'c')")).getAll();

            tx.rollback();
        }

        List<List<?>> res = cache.query(new SqlFieldsQuery("SELECT id FROM T1 ORDER BY id")).getAll();

        assertEquals(List.of(List.of(1), List.of(2), List.of(3)), res);
    }
}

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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.query.QueryCancelledException;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.configuration.TransactionConfiguration;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.internal.processors.query.calcite.integration.AbstractBasicIntegrationTest;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteKeyValueModify;
import org.apache.ignite.internal.util.typedef.X;
import org.apache.ignite.testframework.GridTestUtils;
import org.apache.ignite.transactions.Transaction;
import org.apache.ignite.transactions.TransactionRollbackException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.apache.ignite.internal.processors.query.calcite.exec.rel.AbstractNode.QRY_TIMEOUT_MSG;
import static org.apache.ignite.transactions.TransactionConcurrency.PESSIMISTIC;
import static org.apache.ignite.transactions.TransactionIsolation.READ_COMMITTED;
import static org.apache.ignite.transactions.TransactionIsolation.REPEATABLE_READ;

/** Integration test for {@link TransactionConfiguration#setTxAwareQueriesEnabled(boolean)} queries. */
public class TxIntegrationTest extends AbstractBasicIntegrationTest {
    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName);

        cfg.getTransactionConfiguration().setTxAwareQueriesEnabled(true);

        return cfg;
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        checkFutures();
    }

    /** {@inheritDoc} */
    @BeforeAll
    @Override protected void beforeTestsStarted() throws Exception {
        startGrid(0);

        client = startClientGrid();
    }

    /** {@inheritDoc} */
    @AfterAll
    @Override protected void afterTestsStopped() throws Exception {
        stopAllGrids();
    }

    /**
     * <ol>
     *    <li>Start tx (TX1), start sql insert operation.</li>
     *    <li>Start different sql insert operation with the same key, but different tx (TX2) and limited timeout.</li>
     *    <li>Wait for timeout and expected message raised for operation using TX2.</li>
     *    <li>Commit TX1.</li>
     * </ol>
     */
    @Test
    public void testTimeoutDuringConcInsertWithKVPlan() throws Exception {
        int timeToWait = 2000;

        IgniteInternalFuture<Object> fut = GridTestUtils.runAsync(() -> {
            sql("CREATE TABLE T1 (id int primary key, val varchar) WITH atomicity=TRANSACTIONAL");

            Transaction tx = client.transactions().txStart(PESSIMISTIC, READ_COMMITTED);

            sql("INSERT INTO T1 VALUES (1, '');");

            CompletableFuture<Void> chain = CompletableFuture.runAsync(() -> {
                Transaction txInner = client.transactions().txStart(PESSIMISTIC, READ_COMMITTED);

                try {
                    IgniteCache<Object, Object> cache = client.cache("SQL_PUBLIC_T1");

                    cache.query(new SqlFieldsQuery("INSERT INTO T1 VALUES (1, '');")
                        .setTimeout(timeToWait / 4, TimeUnit.MILLISECONDS)).getAll();
                }
                finally {
                    txInner.rollback();
                }
            }, Executors.newSingleThreadExecutor());

            try {
                chain.get(5 * timeToWait, TimeUnit.MILLISECONDS);
            }
            catch (Exception e) {
                assertTrue(X.hasCause(e, QRY_TIMEOUT_MSG, QueryCancelledException.class));
            }
            finally {
                tx.commit();
            }
        });

        fut.get(Math.min(5 * timeToWait, getTestTimeout()));
    }

    /**
     * <ol>
     *     <li>Lock key using transactional KV API.</li>
     *     <li>Insert the same key using different transaction with SQL API with limited timeout.</li>
     *     <li>Wait for expected exception.</li>
     *     <li>Rollback KV tx and check for cache items.</li>
     * </ol>
     */
    @Test
    public void testTimeoutDuringConcWritesWithKVPlan() throws Exception {
        sql("CREATE TABLE T2 (id int primary key, val varchar) WITH atomicity=TRANSACTIONAL");

        IgniteCache<Object, Object> cache = client.cache("SQL_PUBLIC_T2").withKeepBinary();

        SqlFieldsQuery insert = new SqlFieldsQuery("INSERT INTO T2 VALUES (1, '')").setTimeout(500, TimeUnit.MILLISECONDS);

        try (Transaction tx = client.transactions().txStart(PESSIMISTIC, REPEATABLE_READ)) {
            // Lock the key.
            assertNull(cache.get(1));

            CompletableFuture<Void> chain = CompletableFuture.runAsync(() -> {
                try (Transaction ignored = client.transactions().txStart(PESSIMISTIC, READ_COMMITTED)) {
                    cache.query(insert).getAll();
                }
            }, Executors.newSingleThreadExecutor());

            try {
                chain.get(5_000, TimeUnit.MILLISECONDS);
            }
            catch (Exception e) {
                assertTrue(X.hasCause(e, QRY_TIMEOUT_MSG, QueryCancelledException.class));
            }
            finally {
                tx.rollback();
            }
        }

        checkFutures();

        assertTrue("Actual cache size: " + cache.size(), cache.size() == 0);

        assertQuery("SELECT COUNT(*) FROM T2").returns(0L).check();
    }

    /** */
    @ParameterizedTest(name = "commit={0}")
    @ValueSource(booleans = {false, true})
    public void testMixedOptimizedAndRegularInsert(boolean commit) {
        sql("CREATE TABLE IF NOT EXISTS T3 (id int primary key, val varchar) WITH atomicity=transactional");

        IgniteCache<Object, Object> cache = client.cache("SQL_PUBLIC_T3");

        String plan = (String)cache.query(new SqlFieldsQuery("EXPLAIN PLAN FOR INSERT INTO T3 VALUES (1, 'a')"))
            .getAll().get(0).get(0);

        assertTrue(plan, plan.contains(IgniteKeyValueModify.class.getSimpleName()));

        try (Transaction tx = client.transactions().txStart(PESSIMISTIC, READ_COMMITTED)) {
            // Optimized flow.
            cache.query(new SqlFieldsQuery("INSERT INTO T3 VALUES (1, 'a')")).getAll();

            // Regular flow (multi-row insert).
            cache.query(new SqlFieldsQuery("INSERT INTO T3 VALUES (2, 'b'), (3, 'c')")).getAll();

            if (commit)
                tx.commit();
            else
                tx.rollback();
        }

        List<List<?>> res = cache.query(new SqlFieldsQuery("SELECT id FROM T3 ORDER BY id")).getAll();

        if (commit)
            assertEquals("Actual: " + res, List.of(List.of(1), List.of(2), List.of(3)), res);
        else
            assertTrue("Actual size: " + res.size(), res.isEmpty());
    }

    /** Checks tx with Transaction#setRollbackOnly(). */
    @Test
    public void testInsertWithRolledBackTransaction() {
        sql("CREATE TABLE T4 (id int primary key, val varchar) WITH atomicity=transactional");

        IgniteCache<Object, Object> cache = client.cache("SQL_PUBLIC_T4");

        String plan = (String)cache.query(new SqlFieldsQuery("EXPLAIN PLAN FOR INSERT INTO T4 VALUES (2, 'b'), (3, 'c')"))
            .getAll().get(0).get(0);

        assertFalse(plan, plan.contains(IgniteKeyValueModify.class.getSimpleName()));

        try (Transaction tx = client.transactions().txStart(PESSIMISTIC, READ_COMMITTED)) {
            assertTrue(tx.setRollbackOnly());

            // Regular flow (multi-row insert).
            cache.query(new SqlFieldsQuery("INSERT INTO T4 VALUES (2, 'b'), (3, 'c')")).getAll();

            // Key-value flow.
            assertThrows("INSERT INTO T4 VALUES (1, 'a')", TransactionRollbackException.class,
                "Failed to finish transaction because it has been rolled back ");

            // The transaction is still attached to the caller thread.
            assertNotNull(client.transactions().tx());
        }

        List<List<?>> res = cache.query(new SqlFieldsQuery("SELECT id FROM T4 ORDER BY id")).getAll();

        // Need to be fixed after: https://issues.apache.org/jira/browse/IGNITE-29387
        assertEquals(List.of(List.of(2), List.of(3)), res);
    }
}

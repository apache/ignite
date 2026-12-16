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
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.cache.CacheEntry;
import org.apache.ignite.cache.query.FieldsQueryCursor;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.calcite.CalciteQueryEngineConfiguration;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.configuration.NearCacheConfiguration;
import org.apache.ignite.configuration.TransactionConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.internal.TestRecordingCommunicationSpi;
import org.apache.ignite.internal.processors.cache.distributed.near.GridNearLockRequest;
import org.apache.ignite.internal.processors.cache.distributed.near.GridNearLockResponse;
import org.apache.ignite.internal.processors.query.IgniteSQLException;
import org.apache.ignite.internal.processors.query.calcite.message.QueryBatchMessage;
import org.apache.ignite.internal.processors.rollingupgrade.AbstractRollingUpgradeTest;
import org.apache.ignite.testframework.GridTestUtils;
import org.apache.ignite.transactions.Transaction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.apache.ignite.cache.CacheAtomicityMode.TRANSACTIONAL;
import static org.apache.ignite.cache.CacheWriteSynchronizationMode.FULL_SYNC;
import static org.apache.ignite.internal.TestRecordingCommunicationSpi.spi;
import static org.apache.ignite.internal.processors.rollingupgrade.feature.CoreFeatureRegistry.VERSIONED_TX_LOCK_FEATURE;
import static org.apache.ignite.testframework.GridTestUtils.waitForNextClockTick;
import static org.apache.ignite.transactions.TransactionConcurrency.PESSIMISTIC;
import static org.apache.ignite.transactions.TransactionIsolation.READ_COMMITTED;
import static org.apache.ignite.transactions.TransactionState.ACTIVE;

/** Tests SELECT FOR UPDATE and the transactional lock protocol during rolling upgrade. */
public class SelectForUpdateRollingUpgradeTest extends AbstractRollingUpgradeTest {
    /** */
    @BeforeAll
    static void init() {
        beforeFirstTest0();
    }

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String name, String ver) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(name, ver);

        cfg.getSqlConfiguration().setQueryEnginesConfiguration(new CalciteQueryEngineConfiguration());
        cfg.setTransactionConfiguration(new TransactionConfiguration().setTxAwareQueriesEnabled(true));

        return cfg;
    }

    /** Start a new client against one old and one upgraded server. */
    @BeforeEach
    @Override protected void beforeTest() throws Exception {
        super.beforeTest();

        startGrid(0, TEST_DEFAULT_VER);
        ru(0).enableVersionUpgrade();
        startGrid(1, MASTER_VER_REF);
        startClientGrid(2, MASTER_VER_REF);

        checkVersionUpgradeInProgress(TEST_DEFAULT_VER, MASTER_VER_REF);
        assertFalse(isFeatureActive(grid(2), VERSIONED_TX_LOCK_FEATURE));
    }

    /** {@inheritDoc} */
    @AfterEach
    @Override protected void afterTest() throws Exception {
        TestRecordingCommunicationSpi.stopBlockAll();

        super.afterTest();
    }

    /** Upgrading the last node alone must not change the lock request format. */
    @Test
    public void testLockProtocolChangesOnFinalization() throws Exception {
        upgradeNodeVersion(0, MASTER_VER_REF);
        awaitPartitionMapExchange();

        createTable();

        assertLockProtocol(false);

        finalizeClusterVersion(1, MASTER_VER_REF);

        assertLockProtocol(true);
    }

    /** @param versioned Whether the primary should receive the selected row version. */
    private void assertLockProtocol(boolean versioned) {
        IgniteEx client = grid(2);

        assertEquals(versioned, isFeatureActive(client, VERSIONED_TX_LOCK_FEATURE));

        spi(client).record(GridNearLockRequest.class);

        try (Transaction tx = client.transactions().txStart(PESSIMISTIC, READ_COMMITTED)) {
            assertEquals(List.of(List.of(10)), sql(client, "SELECT val FROM T WHERE id = 1 FOR UPDATE"));

            tx.commit();
        }

        List<Object> reqs = spi(client).recordedMessages(true);

        assertEquals(1, reqs.size());

        GridNearLockRequest req = (GridNearLockRequest)reqs.get(0);

        if (versioned) {
            assertEquals(1, req.expectedVersions().length);
            assertNotNull(req.expectedVersions()[0]);
        }
        else
            assertNull(req.expectedVersions());
    }

    /** The initiator must reject the stale result and rerun SELECT after a concurrent update. */
    @Test
    public void testRetryAfterVersionChange() throws Exception {
        createTable();

        IgniteEx client = grid(2);
        UUID clientId = client.localNode().id();
        CountDownLatch blocked = new CountDownLatch(1);

        for (int i = 0; i < 2; i++) {
            spi(grid(i)).blockMessages((node, msg) -> {
                if (!node.id().equals(clientId) || !(msg instanceof QueryBatchMessage))
                    return false;

                blocked.countDown();

                return true;
            });
        }

        IgniteInternalFuture<?> fut = GridTestUtils.runAsync(() -> {
            try (Transaction tx = client.transactions().txStart(PESSIMISTIC, READ_COMMITTED)) {
                assertEquals(List.of(List.of(100)), sql(client, "SELECT val FROM T WHERE id = 1 FOR UPDATE WAIT 5"));

                tx.commit();
            }
        });

        try {
            assertTrue("The first SELECT result was not intercepted", blocked.await(10, TimeUnit.SECONDS));

            sql(grid(0), "UPDATE T SET val = 100 WHERE id = 1");
        }
        finally {
            TestRecordingCommunicationSpi.stopBlockAll();
        }

        fut.get(10_000);
    }

    /** @param waitClause Lock wait policy for the conflicting query. */
    @ParameterizedTest
    @ValueSource(strings = {"NOWAIT", "WAIT 1"})
    public void testLockConflict(String waitClause) throws Exception {
        createTable();

        IgniteEx client = grid(2);
        String select = "SELECT val FROM T WHERE id = 1 FOR UPDATE";

        try (Transaction holder = grid(0).transactions().txStart(PESSIMISTIC, READ_COMMITTED)) {
            assertEquals(List.of(List.of(10)), sql(grid(0), select));

            try (Transaction tx = client.transactions().txStart(PESSIMISTIC, READ_COMMITTED)) {
                GridTestUtils.assertThrowsAnyCause(log, () -> sql(client, select + " " + waitClause),
                    IgniteSQLException.class, "could not acquire lock");

                assertEquals(ACTIVE, tx.state());

                holder.commit();

                assertEquals(List.of(List.of(10)), sql(client, select + " WAIT 5"));

                sql(client, "UPDATE T SET val = 100 WHERE id = 1");

                tx.commit();
            }
        }

        assertEquals(List.of(List.of(100)), sql(grid(1), "SELECT val FROM T WHERE id = 1"));
    }

    /** A mismatch must release only new locks and allow a retry in the same transaction. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testVersionCheck(boolean near) throws Exception {
        createCache(near);

        IgniteCache<Integer, Integer> cache = grid(2).cache(DEFAULT_CACHE_NAME);
        IgniteCache<Integer, Integer> other = grid(1).cache(DEFAULT_CACHE_NAME);
        List<Integer> keys = primaryKeys(grid(0).cache(DEFAULT_CACHE_NAME), 2);
        int held = keys.get(0);
        int first = keys.get(1);
        int second = primaryKey(other);

        cache.put(held, 0);
        cache.put(first, 0);
        cache.put(second, 0);

        CacheEntry<Integer, Integer> heldEntry = cache.getEntry(held);
        List<CacheEntry<Integer, Integer>> stale = List.of(heldEntry, cache.getEntry(first), cache.getEntry(second));

        other.put(second, 1);

        try (Transaction tx = grid(2).transactions().txStart(PESSIMISTIC, READ_COMMITTED, 30_000, 0)) {
            GridTestUtils.assertThrows(log, () -> internalCache(cache).lockTxEntries(stale, -1, true),
                IgniteCheckedException.class, "SKIP LOCKED requires rolling upgrade to be finalized");

            assertTrue(internalCache(cache).lockTxEntry(heldEntry, 0));

            spi(grid(2)).record(GridNearLockRequest.class);

            Map<CacheEntry<Integer, Integer>, Boolean> res = internalCache(cache).lockTxEntries(stale, -1, false);

            assertEquals(Map.of(heldEntry, true, stale.get(1), false, stale.get(2), false), res);

            List<Object> reqs = spi(grid(2)).recordedMessages(true);

            assertEquals(2, reqs.size());

            for (Object msg : reqs) {
                GridNearLockRequest req = (GridNearLockRequest)msg;

                assertNull(req.expectedVersions());
                assertFalse(req.skipLocked());
                assertEquals(-1L, req.waitTimeout());
            }

            List<CacheEntry<Integer, Integer>> fresh = List.of(other.getEntry(first), other.getEntry(second));

            try (Transaction competitor = grid(1).transactions().txStart(PESSIMISTIC, READ_COMMITTED, 10_000, 0)) {
                assertFalse(internalCache(other).lockTxEntry(heldEntry, -1));
                assertFalse(internalCache(other).lockTxEntries(fresh, 1_000, false).containsValue(false));
            }

            assertFalse(internalCache(cache).lockTxEntries(fresh, 5_000, false).containsValue(false));

            tx.commit();
        }
    }

    /** All primary requests must share one wait budget even without primary-side version checks. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testSharedWaitBudget(boolean near) throws Exception {
        createCache(near);

        IgniteCache<Integer, Integer> cache = grid(2).cache(DEFAULT_CACHE_NAME);
        IgniteCache<Integer, Integer> other = grid(1).cache(DEFAULT_CACHE_NAME);
        int first = primaryKey(grid(0).cache(DEFAULT_CACHE_NAME));
        int second = primaryKey(other);

        cache.put(first, 0);
        cache.put(second, 0);

        List<CacheEntry<Integer, Integer>> entries = List.of(cache.getEntry(first), cache.getEntry(second));

        try (Transaction holder = grid(1).transactions().txStart(PESSIMISTIC, READ_COMMITTED)) {
            other.put(second, 1);

            spi(grid(2)).record(GridNearLockRequest.class);
            spi(grid(0)).blockMessages(GridNearLockResponse.class, grid(2).name());

            IgniteInternalFuture<?> fut = GridTestUtils.runAsync(() -> {
                try (Transaction tx = grid(2).transactions().txStart(PESSIMISTIC, READ_COMMITTED, 30_000, 0)) {
                    assertTrue(internalCache(cache).lockTxEntries(entries, 500, false).containsValue(false));
                    assertFalse(tx.isRollbackOnly());
                }
            });

            try {
                assertTrue(spi(grid(0)).waitForBlocked(1, 10_000));

                waitForNextClockTick();
                assertFalse(fut.isDone());
            }
            finally {
                spi(grid(0)).stopBlock();
            }

            fut.get(10_000);

            List<Object> reqs = spi(grid(2)).recordedMessages(true);

            assertEquals(2, reqs.size());

            long firstWait = ((GridNearLockRequest)reqs.get(0)).waitTimeout();
            long secondWait = ((GridNearLockRequest)reqs.get(1)).waitTimeout();

            assertTrue(firstWait > 0);
            assertTrue(secondWait > 0 && secondWait < firstWait);
        }
    }

    /** @param near Whether to use a near cache on the client. */
    private void createCache(boolean near) throws Exception {
        grid(0).createCache(new CacheConfiguration<Integer, Integer>(DEFAULT_CACHE_NAME)
            .setAtomicityMode(TRANSACTIONAL)
            .setBackups(1)
            .setWriteSynchronizationMode(FULL_SYNC));

        if (near)
            grid(2).createNearCache(DEFAULT_CACHE_NAME, new NearCacheConfiguration<>());

        awaitPartitionMapExchange();
    }

    /** */
    private void createTable() {
        sql(grid(1), "CREATE TABLE T (id INT PRIMARY KEY, val INT) WITH atomicity=TRANSACTIONAL");
        sql(grid(1), "INSERT INTO T VALUES (1, 10)");
    }

    /** */
    private static List<List<?>> sql(IgniteEx node, String sql) {
        SqlFieldsQuery qry = new SqlFieldsQuery(sql).setSchema("PUBLIC");

        try (FieldsQueryCursor<List<?>> cur = node.context().query().querySqlFields(qry, /*keepBinary*/true)) {
            return cur.getAll();
        }
    }
}

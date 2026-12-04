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
 *
 */

package org.apache.ignite.internal.processors.query.calcite.integration;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.query.QueryCancelledException;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.calcite.CalciteQueryEngineConfiguration;
import org.apache.ignite.client.ClientException;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.configuration.ClientConnectorConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.indexing.IndexingQueryEngineConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.internal.processors.metric.MetricRegistryImpl;
import org.apache.ignite.internal.processors.query.DistributedSqlConfiguration;
import org.apache.ignite.internal.processors.query.calcite.CalciteQueryProcessor;
import org.apache.ignite.internal.processors.query.calcite.exec.ExecutionContext;
import org.apache.ignite.internal.processors.query.calcite.metadata.ColocationGroup;
import org.apache.ignite.internal.processors.query.calcite.schema.CacheTableImpl;
import org.apache.ignite.internal.processors.query.calcite.schema.IgniteCacheTable;
import org.apache.ignite.internal.util.lang.IgniteClosureX;
import org.apache.ignite.internal.util.typedef.F;
import org.apache.ignite.internal.util.typedef.X;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.spi.metric.LongMetric;
import org.apache.ignite.testframework.GridTestUtils;
import org.apache.ignite.transactions.Transaction;
import org.jetbrains.annotations.Nullable;
import org.junit.jupiter.api.Test;

import static org.apache.ignite.internal.processors.query.calcite.exec.rel.AbstractNode.QRY_TIMEOUT_MSG;
import static org.apache.ignite.internal.processors.query.running.RunningQueryManager.SQL_USER_QUERIES_REG_NAME;
import static org.apache.ignite.transactions.TransactionConcurrency.PESSIMISTIC;
import static org.apache.ignite.transactions.TransactionIsolation.READ_COMMITTED;

/**
 * Test queries timeout.
 */
public class TimeoutIntegrationTest extends AbstractBasicIntegrationTest {
    /** */
    private static final int SLEEP_PER_ROW = 1;

    /** */
    private static final int ROW_CNT = 3_000;

    /** */
    private static final int TIMEOUT = SLEEP_PER_ROW * ROW_CNT / 2;

    /** {@inheritDoc} */
    @Override protected int nodeCount() {
        return 1;
    }

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName);

        cfg.getSqlConfiguration().setQueryEnginesConfiguration(new CalciteQueryEngineConfiguration().setDefault(true),
            new IndexingQueryEngineConfiguration()); // Add both engines to check common properties sharing.

        cfg.setClientConnectorConfiguration(new ClientConnectorConfiguration()
            .setMaxOpenCursorsPerConnection(1));

        return cfg;
    }

    /** */
    @Test
    public void testLocalTimeoutSetByDistributedProperty() {
        checkTimeoutSetByDistributedProperty(grid(0));
    }

    /** */
    @Test
    public void testRemoteTimeoutSetByDistributedProperty() {
        checkTimeoutSetByDistributedProperty(client);
    }

    /** */
    @Test
    public void testLocalTimeoutSetByFieldsQuery() {
        checkTimeoutSetByFieldsQuery(grid(0));
    }

    /** */
    @Test
    public void testRemoteTimeoutSetByFieldsQuery() {
        checkTimeoutSetByFieldsQuery(client);
    }

    /** */
    @Test
    public void testThinClientCursorReleasedOnTimeout() {
        sql("CREATE TABLE person (id int, val varchar)");

        try {
            replaceWithSlowTable();

            for (int i = 0; i < ROW_CNT; i++)
                sql("INSERT INTO person (id, val) VALUES (?, ?)", i, "val" + i);

            try (IgniteClient cli = Ignition.startClient(new ClientConfiguration().setAddresses("127.0.0.1:10800"))) {
                GridTestUtils.assertThrows(log,
                    () -> cli.query(new SqlFieldsQuery("SELECT * FROM person")
                        .setTimeout(TIMEOUT, TimeUnit.MILLISECONDS))
                        .getAll(),
                    ClientException.class, "The query was cancelled while executing.");

                assertEquals(1, cli.query(new SqlFieldsQuery("SELECT 1")).getAll().size());
            }
        }
        finally {
            sql("DROP TABLE person");
        }
    }

    /** */
    @Test
    public void testTimeoutDuringConcWritesWithKVPlan() throws Exception {
        final CompletableFuture<Void> chain = CompletableFuture.completedFuture(null);

        int timeToWait = 2000;

        IgniteInternalFuture<Object> fut = GridTestUtils.runAsync(() -> {
            sql("CREATE TABLE T1 (id int primary key, val varchar) WITH atomicity=TRANSACTIONAL");

            Transaction tx = client.transactions().txStart(PESSIMISTIC, READ_COMMITTED);

            sql("INSERT INTO T1 VALUES (1, '');");

            chain.thenApplyAsync(ignored -> {
                Transaction txInner = client.transactions().txStart(PESSIMISTIC, READ_COMMITTED);

                try {
                    IgniteCache<Object, Object> cache = client.cache("SQL_PUBLIC_T1");

                    try {
                        cache.query(new SqlFieldsQuery("INSERT INTO T1 VALUES (1, '');").setTimeout(timeToWait / 4, TimeUnit.MILLISECONDS)).getAll();

                        fail("Exception expected.");
                    }
                    catch (Exception e) {
                        assertTrue(X.hasCause(e, QRY_TIMEOUT_MSG, QueryCancelledException.class));
                    }

                }
                finally {
                    txInner.rollback();
                }

                return null;
            }, Executors.newSingleThreadExecutor());

            chain.get(getTestTimeout(), TimeUnit.MILLISECONDS);

            U.sleep(timeToWait);

            tx.commit();
        });

        fut.get(getTestTimeout());
        chain.get(getTestTimeout(), TimeUnit.MILLISECONDS);
    }

    /** */
    private void checkTimeoutSetByDistributedProperty(IgniteEx node) {
        checkTimeout(node, new IgniteClosureX<String, List<List<?>>>() {
            @Override public List<List<?>> applyx(String sql) throws IgniteCheckedException {
                DistributedSqlConfiguration distrCfg = queryProcessor(node).distributedConfiguration();

                try {
                    distrCfg.defaultQueryTimeout(TIMEOUT).get();

                    return sql(node, sql);
                }
                finally {
                    distrCfg.defaultQueryTimeout(DistributedSqlConfiguration.DFLT_QRY_TIMEOUT).get();
                }
            }
        });
    }

    /** */
    private void checkTimeoutSetByFieldsQuery(IgniteEx node) {
        checkTimeout(node, new IgniteClosureX<String, List<List<?>>>() {
            @Override public List<List<?>> applyx(String sql) {
                IgniteCache<?, ?> cache = node.getOrCreateCache(DEFAULT_CACHE_NAME);

                return cache.query(new SqlFieldsQuery(sql).setTimeout(TIMEOUT, TimeUnit.MILLISECONDS)).getAll();
            }
        });
    }

    /** */
    private void checkTimeout(IgniteEx node, IgniteClosureX<String, List<List<?>>> qryExecutor) {
        MetricRegistryImpl mreg = node.context().metric().registry(SQL_USER_QUERIES_REG_NAME);
        mreg.reset();

        sql("CREATE TABLE person (id int, val varchar)");

        try {
            replaceWithSlowTable();

            String qry = "SELECT * FROM person";

            // Build plan and mapping to reduce execution time by qryExecutor.
            sql(node, qry);

            // Check query works when timeout is set, but not reached.
            qryExecutor.apply(qry);

            for (int i = 0; i < ROW_CNT; i++)
                sql("INSERT INTO person (id, val) VALUES (?, ?)", i, "val" + i);

            GridTestUtils.assertThrowsAnyCause(log, () -> qryExecutor.apply(qry),
                QueryCancelledException.class, QRY_TIMEOUT_MSG);
        }
        finally {
            sql("DROP TABLE person");
        }

        assertEquals(1, ((LongMetric)mreg.findMetric("canceled")).value());
    }

    /** */
    private void replaceWithSlowTable() {
        CalciteQueryProcessor srvEngine = queryProcessor(grid(0));

        IgniteCacheTable oldTbl = (IgniteCacheTable)srvEngine.schemaHolder().schema("PUBLIC").getTable("PERSON");

        IgniteCacheTable newTbl = new CacheTableImpl(grid(0).context(), oldTbl.descriptor()) {
            @Override public <Row> Iterable<Row> scan(
                ExecutionContext<Row> execCtx,
                ColocationGroup grp,
                @Nullable ImmutableBitSet usedColumns
            ) {
                return F.iterator(super.scan(execCtx, grp, usedColumns), r -> {
                    doSleep(SLEEP_PER_ROW);
                    return r;
                }, true);
            }
        };

        srvEngine.schemaHolder().schema("PUBLIC").add("PERSON", newTbl);
    }
}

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

package org.apache.ignite.compatibility.ru.scenarios;

import java.util.ArrayList;
import java.util.List;
import org.apache.ignite.cache.query.QueryCancelledException;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.internal.IgniteInterruptedCheckedException;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.query.QueryUtils;
import org.apache.ignite.internal.processors.query.calcite.metadata.RemoteException;
import org.apache.ignite.internal.util.typedef.X;
import org.junit.Test;

/** Tests SQL operations from client nodes during RU/RD. */
public class RollingUpgradeSqlTest extends AbstractRollingUpgradeQueryTest {
    /** DDL on one client can invalidate a concurrent table query on the other. */
    @Override protected boolean parallelClientChecks() {
        return false;
    }

    /** Exercises system views, table DML and schema changes on each topology. */
    @Test
    public void testSql() throws Exception {
        runScenario(queryConfig(), null, new SqlWorkload());
    }

    /** H2 and Calcite row operations and schema changes. */
    private static class SqlWorkload extends PeriodicWorkload {
        /** Cache backing the table used by targeted queries. */
        private static final String PERSON = "RU_PERSON";

        /** {@inheritDoc} */
        @Override void prepareOnClientX(RollingUpgradeNode ctx) {
            SqlFieldsQuery qry = new SqlFieldsQuery("CREATE TABLE RuPerson (id INT PRIMARY KEY, name VARCHAR, age INT) "
                + "WITH \"backups=1,cache_name=" + PERSON + ",wrap_key=false\"").setSchema("PUBLIC");

            ctx.node().context().query().querySqlFields(qry, true).getAll();
        }

        /** Queries membership during exchanges and exercises table DML on each primary once per topology. */
        @Override boolean run(RollingUpgradeNode ctx, ClusterNode target) throws IgniteInterruptedCheckedException {
            if (target == null) {
                // The system view needs no partition reservation during exchanges.
                ClusterNode loc = ctx.node().localNode();

                assertEquals(
                    List.of(List.of(loc.id(), loc.consistentId())),
                    sql(ctx, "SELECT node_id, consistent_id FROM SYS.NODES WHERE node_id = ?", loc.id())
                );

                return true;
            }

            int id = ctx.nextKey(PERSON, target);

            String select = "SELECT name, age FROM RuPerson WHERE id = ?";
            String update = "UPDATE RuPerson SET name = 'Bob', age = 32 WHERE id = ? AND age = 31";

            List<List<Long>> one = List.of(List.of(1L));

            assertEquals("INSERT", one, sql(ctx, "INSERT INTO RuPerson (id, name, age) VALUES (?, 'Alice', 30)", id));
            assertEquals(List.of(List.of("Alice", 30)), sql(ctx, select, id));
            assertEquals("UPDATE", one, sql(ctx, "UPDATE RuPerson SET age = 31 WHERE id = ?", id));
            assertEquals(List.of(List.of("Alice", 31)), sql(ctx, select, id));
            assertEquals("Conditional update", one, sql(ctx, update, id));
            assertEquals(List.of(List.of("Bob", 32)), sql(ctx, select, id));
            assertEquals("DELETE", one, sql(ctx, "DELETE FROM RuPerson WHERE id = ?", id));
            assertEquals(List.of(), sql(ctx, select, id));

            return true;
        }

        /** {@inheritDoc} */
        @Override void check(RollingUpgradeNode ctx) throws Exception {
            ddl(ctx);

            super.check(ctx);
        }

        /** Determines whether a server departure interrupted the SQL operation. */
        @Override protected boolean interrupted(RollingUpgradeNode ctx, Throwable err, AffinityTopologyVersion before) throws Exception {
            RemoteException remote = X.cause(err, RemoteException.class);

            // Calcite also reports partition reservation failures as topology exceptions. Never retry those by inference.
            if (remote != null)
                return remote.getCause() instanceof IgniteInterruptedCheckedException && serverLeft(ctx, before, remote.nodeId());

            return super.interrupted(ctx, err, before)
                || X.hasCause(err, QueryCancelledException.class) && serverLeft(ctx, before, null);
        }

        /** Exercises schema changes on a separate table for each client. */
        private void ddl(RollingUpgradeNode ctx) throws IgniteInterruptedCheckedException {
            String tbl = "RU_DDL_" + ctx.node().localNode().order();
            String idx = tbl + "_age";
            String cache = QueryUtils.createTableCacheName("PUBLIC", tbl);

            sql(ctx, "CREATE TABLE " + tbl + " (id INT PRIMARY KEY, name VARCHAR)");

            try {
                sql(ctx, "ALTER TABLE " + tbl + " ADD COLUMN age INT");

                List<Integer> ids = new ArrayList<>();

                for (ClusterNode srv : ctx.node().cluster().forServers().nodes()) {
                    int id = ctx.nextKey(cache, srv);

                    sql(ctx, "INSERT INTO " + tbl + " (id, name, age) VALUES (?, 'Alice', 30)", id);
                    ids.add(id);
                }

                List<List<Integer>> expected = ids.stream().sorted().map(List::of).toList();

                sql(ctx, "CREATE INDEX " + idx + " ON " + tbl + " (age)");
                assertEquals(expected, sql(ctx, "SELECT id FROM " + tbl + " WHERE age = 30 ORDER BY id"));

                sql(ctx, "DROP INDEX " + idx);
                sql(ctx, "ALTER TABLE " + tbl + " DROP COLUMN age");
                assertEquals(expected, sql(ctx, "SELECT id FROM " + tbl + " WHERE name = 'Alice' ORDER BY id"));
            }
            finally {
                sql(ctx, "DROP TABLE " + tbl);
            }

            assertNull(cache, ctx.node().cache(cache));
        }

        /** Executes the statement using the node's configured engine. */
        private static List<List<?>> sql(RollingUpgradeNode ctx, String stmt, Object... args) {
            return ctx.node().cache(PERSON).query(new SqlFieldsQuery(stmt).setSchema("PUBLIC").setArgs(args)).getAll();
        }
    }
}

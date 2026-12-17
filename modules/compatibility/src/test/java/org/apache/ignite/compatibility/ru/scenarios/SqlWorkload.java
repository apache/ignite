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
import org.apache.ignite.cluster.ClusterTopologyException;
import org.apache.ignite.internal.IgniteInterruptedCheckedException;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.query.QueryUtils;
import org.apache.ignite.internal.processors.query.calcite.metadata.RemoteException;
import org.apache.ignite.internal.util.typedef.X;
import org.junit.Assert;

/** H2 and Calcite row operations and schema changes during RU/RD. */
final class SqlWorkload extends Workload.Periodic {
    /** Whether to use H2 instead of the default Calcite engine. */
    private final boolean h2;

    /** @param h2 {@code true} for H2, {@code false} for Calcite. */
    SqlWorkload(boolean h2) {
        this.h2 = h2;
    }

    /** {@inheritDoc} */
    @Override void prepare(RollingUpgradeNode ctx) {
        if (ctx.node().cache("RU_PERSON") == null) {
            ctx.seedCache();
            sql(ctx, true, "CREATE TABLE RuPerson (id INT PRIMARY KEY, name VARCHAR, age INT) "
                + "WITH \"backups=1,cache_name=RU_PERSON,wrap_key=false\"");
        }
    }

    /** Use a fresh key so concurrent clients and engines never update each other's rows. */
    @Override boolean run(RollingUpgradeNode ctx, ClusterNode target) {
        int id = ctx.nextKey("RU_PERSON", target);
        String select = "SELECT name, age FROM RuPerson WHERE id = ?";
        String merge = h2
            ? "MERGE INTO RuPerson (id, name, age) KEY(id) VALUES (?, 'Bob', 32)"
            : "MERGE INTO RuPerson p USING (VALUES (CAST(? AS INT))) AS s(id) ON p.id = s.id "
                + "WHEN MATCHED THEN UPDATE SET name = 'Bob', age = 32";

        List<List<Long>> one = List.of(List.of(1L));

        Assert.assertEquals("INSERT", one, sql(ctx, h2, "INSERT INTO RuPerson (id, name, age) VALUES (?, 'Alice', 30)", id));
        Assert.assertEquals(List.of(List.of("Alice", 30)), sql(ctx, h2, select, id));
        Assert.assertEquals("UPDATE", one, sql(ctx, h2, "UPDATE RuPerson SET age = 31 WHERE id = ?", id));
        Assert.assertEquals(List.of(List.of("Alice", 31)), sql(ctx, h2, select, id));
        Assert.assertEquals("MERGE", one, sql(ctx, h2, merge, id));
        Assert.assertEquals(List.of(List.of("Bob", 32)), sql(ctx, h2, select, id));
        Assert.assertEquals("DELETE", one, sql(ctx, h2, "DELETE FROM RuPerson WHERE id = ?", id));
        Assert.assertEquals(List.of(), sql(ctx, h2, select, id));

        return true;
    }

    /** {@inheritDoc} */
    @Override void check(RollingUpgradeNode ctx) throws Exception {
        ddl(ctx);
        super.check(ctx);
    }

    /** {@inheritDoc} */
    @Override boolean interrupted(RollingUpgradeNode ctx, Throwable err, AffinityTopologyVersion before) throws Exception {
        if (h2)
            return super.interrupted(ctx, err, before);

        RemoteException remote = X.cause(err, RemoteException.class);

        if (remote != null && remote.getCause() instanceof IgniteInterruptedCheckedException)
            return ctx.serverLeft(before) && ctx.node().cluster().node(remote.nodeId()) == null;

        if (X.hasCause(err, ClusterTopologyException.class))
            return ctx.exchangeStarted(before);

        return super.interrupted(ctx, err, before)
            || X.hasCause(err, QueryCancelledException.class) && ctx.serverLeft(before);
    }

    /** Use a separate table for each engine and client while periodic DML is running. */
    private void ddl(RollingUpgradeNode ctx) {
        Assert.assertEquals(List.of(List.of(h2 ? "h2" : "calcite")), sql(ctx, h2, "SELECT QUERY_ENGINE()"));

        String tbl = (h2 ? "RU_DDL_H2_" : "RU_DDL_CALCITE_") + ctx.node().localNode().order();
        String idx = tbl + "_age";
        String cache = QueryUtils.createTableCacheName("PUBLIC", tbl);

        sql(ctx, h2, "CREATE TABLE " + tbl + " (id INT PRIMARY KEY, name VARCHAR)");

        try {
            sql(ctx, h2, "ALTER TABLE " + tbl + " ADD COLUMN age INT");

            List<Integer> ids = new ArrayList<>();

            for (ClusterNode srv : ctx.node().cluster().forServers().nodes()) {
                int id = ctx.nextKey(cache, srv);

                sql(ctx, h2, "INSERT INTO " + tbl + " (id, name, age) VALUES (?, 'Alice', 30)", id);
                ids.add(id);
            }

            List<List<Integer>> expected = ids.stream().sorted().map(List::of).toList();

            sql(ctx, h2, "CREATE INDEX " + idx + " ON " + tbl + " (age)");
            Assert.assertEquals(expected, sql(ctx, h2, "SELECT id FROM " + tbl + " WHERE age = 30 ORDER BY id"));
            sql(ctx, h2, "DROP INDEX " + idx);
            sql(ctx, h2, "ALTER TABLE " + tbl + " DROP COLUMN age");
            Assert.assertEquals(expected, sql(ctx, h2, "SELECT id FROM " + tbl + " WHERE name = 'Alice' ORDER BY id"));
        }
        finally {
            sql(ctx, h2, "DROP TABLE " + tbl);
        }

        Assert.assertNull(cache, ctx.node().cache(cache));
    }

    /** Calcite is the default: its DDL grammar rejects trailing hints. */
    private static List<List<?>> sql(RollingUpgradeNode ctx, boolean h2, String stmt, Object... args) {
        if (h2)
            stmt += " /*+ QUERY_ENGINE('h2') */";

        return ctx.node().cache(RollingUpgradeNode.CACHE).query(new SqlFieldsQuery(stmt).setSchema("PUBLIC").setArgs(args)).getAll();
    }
}

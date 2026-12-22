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

import java.util.Collection;
import java.util.List;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;

import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.RebalanceTransferMode.AUTO;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage.IN_MEMORY;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.consistentId;
import static org.apache.ignite.testframework.GridTestUtils.cartesianProduct;

/** Runs each query workload on an in-memory cluster with both SQL engines. */
public abstract class AbstractRollingUpgradeQueryTest extends AbstractRollingUpgradeTest {
    /** Whether to use H2 instead of Calcite. */
    @Parameter(1)
    public boolean h2;

    /** @return Query scenarios for upgrade and rollback. */
    @Parameters(name = "rollback={0}, h2={1}")
    public static Collection<Object[]> parameters() {
        return cartesianProduct(List.of(false, true), List.of(false, true));
    }

    /** @return Configuration shared by the clients and servers in this scenario. */
    protected RollingUpgradeConfig queryConfig() {
        return new RollingUpgradeConfig(IN_MEMORY, true, AUTO, h2);
    }

    /** Seeds a distributed table with immutable values for the periodic SQL reads. */
    protected static void prepareReadTable(RollingUpgradeNode ctx) {
        ctx.node().context().query().querySqlFields(new SqlFieldsQuery(
            "CREATE TABLE RuRead (id INT PRIMARY KEY, label VARCHAR) WITH \"backups=1\""), true).getAll();
        ctx.node().context().query().querySqlFields(new SqlFieldsQuery(
            "INSERT INTO RuRead (id, label) VALUES (1, 'one'), (2, 'two'), (3, 'three')"), true).getAll();
    }

    /** @return A parameterized query over the immutable rows shared by both client APIs. */
    protected static SqlFieldsQuery readQuery() {
        return new SqlFieldsQuery("SELECT id, label FROM PUBLIC.RuRead WHERE id >= ? ORDER BY id").setArgs(2);
    }

    /** Checks the expected rows returned by the parameterized read. */
    protected static void checkReadRows(List<List<?>> rows) {
        assertEquals(List.of(List.of(2, "two"), List.of(3, "three")), rows);
    }

    /** Verifies the default SQL engine on every server and client, including replacement nodes. */
    @Override protected void onNodeStarted(int idx, RollingUpgradeConfig cfg) {
        String engine = remoteCall(idx, ctx -> {
            SqlFieldsQuery qry = new SqlFieldsQuery("SELECT QUERY_ENGINE()").setLocal(!ctx.node().localNode().isClient());

            return (String)ctx.node().context().query().querySqlFields(qry, true).getAll().get(0).get(0);
        });

        assertEquals(consistentId(idx), cfg.engineName(), engine);
    }
}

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

import java.util.List;
import org.apache.ignite.cache.query.IndexQuery;
import org.apache.ignite.cache.query.ScanQuery;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.client.ClientCache;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.indexing.IndexingQueryEngineConfiguration;
import org.jetbrains.annotations.Nullable;
import org.junit.Test;

/** Tests thin client queries during RU/RD. */
public class RollingUpgradeThinQueryTest extends AbstractRollingUpgradeScanQueryTest {
    /** Verifies the SQL engine and the results of scan and index queries. */
    @Test
    public void testThinQueries() throws Exception {
        RollingUpgradeConfig cfg = queryConfig();

        runScenario(cfg, null, new ThinQueryWorkload(cfg.engineName()));
    }

    /** Distributed queries through the thin client. */
    private static class ThinQueryWorkload extends ThinClientWorkload {
        /** SQL engine expected on the server handling the thin client request. */
        private final String engine;

        /** Creates a workload for the configured SQL engine. */
        private ThinQueryWorkload(String engine) {
            this.engine = engine;
        }

        /** {@inheritDoc} */
        @Override void prepareOnClientX(RollingUpgradeNode ctx) {
            prepareReadTable(ctx);
            prepareScanCache(ctx);
            prepareTextCache(ctx);
        }

        /** {@inheritDoc} */
        @Override void start(RollingUpgradeNode ctx) {
            // The thin client does not initialize the local affinity managers used to check its results.
            assertNotNull(ctx.node().cache(SCAN));
            assertNotNull(ctx.node().cache(TEXT));

            super.start(ctx);
        }

        /** {@inheritDoc} */
        @Override boolean run(RollingUpgradeNode ctx, @Nullable ClusterNode target) {
            try (IgniteClient probe = target == null ? null : connect(target)) {
                IgniteClient cli = probe == null ? thin : probe;
                SqlFieldsQuery qry = new SqlFieldsQuery("SELECT QUERY_ENGINE(), 40 + 2");

                assertEquals(List.of(List.of(engine, 42)), cli.query(qry).getAll());

                // Verify Calcite table reads on each settled topology without ignoring ambiguous server errors.
                if (target != null || IndexingQueryEngineConfiguration.ENGINE_NAME.equals(engine))
                    checkReadRows(cli.query(readQuery()).getAll());

                ClientCache<Integer, Integer> scan = cli.cache(SCAN);
                ClientCache<Integer, String> text = cli.cache(TEXT);

                return checkRows(ctx, SCAN, SIZE, () -> scan.query(new ScanQuery<>()), key -> key)
                    && checkRows(ctx, TEXT, MATCHES + 1, () -> text.query(new IndexQuery<>(String.class)), INDEX_VALUE);
            }
        }
    }
}

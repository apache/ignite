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

import java.util.HashSet;
import java.util.Set;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.affinity.Affinity;
import org.apache.ignite.cache.query.IndexQuery;
import org.apache.ignite.cache.query.ScanQuery;
import org.apache.ignite.cache.query.TextQuery;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.internal.IgniteInterruptedCheckedException;
import org.jetbrains.annotations.Nullable;
import org.junit.Test;

import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/** Tests distributed scan, text and index queries from client nodes during RU/RD. */
public class RollingUpgradeScanAndTextQueryTest extends AbstractRollingUpgradeScanQueryTest {
    /** Checks the immutable query results throughout server replacements. */
    @Test
    public void testScanAndTextQueries() throws Exception {
        runScenario(queryConfig(), null, new ScanWorkload(), new TextWorkload());
    }

    /** Waits until each server owns at least one of the queried keys before a strict check. */
    private static void awaitPrimaries(RollingUpgradeNode ctx, String name, int keyCnt) throws IgniteInterruptedCheckedException {
        Affinity<Integer> aff = ctx.node().affinity(name);
        Set<ClusterNode> owners = new HashSet<>();
        Set<ClusterNode> servers = new HashSet<>(ctx.node().cluster().forServers().nodes());

        waitForCondition(() -> {
            owners.clear();

            for (int i = 0; i < keyCnt; i++)
                owners.add(aff.mapKeyToNode(i));

            return owners.equals(servers);
        }, ctx.operationTimeout(), 100);

        assertEquals(servers, owners);
    }

    /** Full scan of immutable data. */
    private static class ScanWorkload extends PeriodicWorkload {
        /** {@inheritDoc} */
        @Override void prepareOnClientX(RollingUpgradeNode ctx) {
            prepareScanCache(ctx);
        }

        /** {@inheritDoc} */
        @Override boolean run(RollingUpgradeNode ctx, @Nullable ClusterNode target) {
            IgniteCache<Integer, Integer> cache = ctx.node().cache(SCAN);

            return checkRows(ctx, SCAN, SIZE, () -> cache.query(new ScanQuery<>()), key -> key);
        }

        /** {@inheritDoc} */
        @Override void check(RollingUpgradeNode ctx) throws IgniteInterruptedCheckedException {
            awaitPrimaries(ctx, SCAN, SIZE);

            assertTrue(run(ctx, null));
        }
    }

    /** Full-text results and primary index probe on the same data. */
    private static class TextWorkload extends PeriodicWorkload {
        /** {@inheritDoc} */
        @Override void prepareOnClientX(RollingUpgradeNode ctx) {
            prepareTextCache(ctx);
        }

        /** {@inheritDoc} */
        @Override boolean run(RollingUpgradeNode ctx, @Nullable ClusterNode target) {
            IgniteCache<Integer, String> cache = ctx.node().cache(TEXT);

            return checkRows(ctx, TEXT, MATCHES, () -> cache.query(new TextQuery<>(String.class, "ignite")), INDEX_VALUE)
                && checkRows(ctx, TEXT, MATCHES + 1, () -> cache.query(new IndexQuery<>(String.class)), INDEX_VALUE);
        }

        /** {@inheritDoc} */
        @Override void check(RollingUpgradeNode ctx) throws IgniteInterruptedCheckedException {
            awaitPrimaries(ctx, TEXT, MATCHES);

            assertTrue(run(ctx, null));
        }
    }
}

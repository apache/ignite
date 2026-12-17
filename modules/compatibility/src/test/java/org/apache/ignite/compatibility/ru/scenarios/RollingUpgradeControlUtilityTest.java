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
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.internal.processors.cache.GridCacheUtils;
import org.apache.ignite.internal.processors.cache.persistence.snapshot.SnapshotMetadata;
import org.apache.ignite.internal.processors.cache.persistence.snapshot.SnapshotPartitionsVerifyResult;
import org.junit.Assert;
import org.junit.Test;

import static org.apache.ignite.cache.CacheAtomicityMode.TRANSACTIONAL;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.SERVER_COUNT;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage.IN_MEMORY;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage.PDS;
import static org.apache.ignite.internal.management.consistency.ConsistencyRepairTask.NOTHING_FOUND;

/** Verify replicas, snapshots and dumps on an idle cluster during RU/RD. */
public class RollingUpgradeControlUtilityTest extends AbstractRollingUpgradeControlUtilityTest {
    /** Verify replicas without concurrent writes during upgrade. */
    @Test
    public void testIdleVerifyAndReadRepairDuringUpgrade() throws Exception {
        runScenario(new RollingUpgradeConfig(IN_MEMORY), false, new ConsistencyWorkload());
    }

    /** Verify replicas without concurrent writes during rollback. */
    @Test
    public void testIdleVerifyAndReadRepairDuringDowngrade() throws Exception {
        runScenario(new RollingUpgradeConfig(IN_MEMORY), true, new ConsistencyWorkload());
    }

    /** Create and validate snapshots and dumps during upgrade. */
    @Test
    public void testSnapshotAndDumpDuringUpgrade() throws Exception {
        runScenario(new RollingUpgradeConfig(PDS), false, new SnapshotWorkload());
    }

    /** Create and validate snapshots and dumps during rollback. */
    @Test
    public void testSnapshotAndDumpDuringDowngrade() throws Exception {
        runScenario(new RollingUpgradeConfig(PDS), true, new SnapshotWorkload());
    }

    /** Seed once and run the versioned control utility after the cluster is idle. */
    private static class ConsistencyWorkload extends Workload {
        /** Keep all partitions on every server so repair cannot race eviction of a former backup. */
        private static final String CACHE = "ru-consistency";

        /** One entry per partition, checked by the command below. */
        private static final int PARTS = 32;

        /** {@inheritDoc} */
        @Override void prepare(RollingUpgradeNode ctx) {
            IgniteCache<Integer, Integer> cache = ctx.node().createCache(new CacheConfiguration<Integer, Integer>(CACHE)
                .setAffinity(new RendezvousAffinityFunction(false, PARTS)).setBackups(SERVER_COUNT - 1).setAtomicityMode(TRANSACTIONAL));

            for (int i = 0; i < PARTS; i++)
                cache.put(i, i);
        }

        /** {@inheritDoc} */
        @Override void check(RollingUpgradeNode ctx) {
            checkHashes(control(ctx, "--cache", "idle_verify", CACHE));

            String parts = IntStream.range(0, PARTS).mapToObj(Integer::toString).collect(Collectors.joining(","));
            String res = control(ctx, "--consistency", "repair", "--cache", CACHE, "--partitions", parts,
                "--strategy", "PRIMARY", "--enable-experimental");

            Assert.assertTrue(res, res.contains(NOTHING_FOUND));
            Assert.assertFalse(res, res.contains("[found="));

            for (int i = 0; i < PARTS; i++)
                Assert.assertTrue(res, res.contains("Partition " + i + " [processed=1]"));
        }
    }

    /** Full snapshots require persistence and fresh names on each step. */
    private static class SnapshotWorkload extends Workload {
        /** {@inheritDoc} */
        @Override void prepare(RollingUpgradeNode ctx) {
            ctx.seedCache();
        }

        /** {@inheritDoc} */
        @Override void check(RollingUpgradeNode ctx) {
            String id = UUID.randomUUID().toString().replace("-", "");
            String snp = "ru_snapshot_" + id;
            String dump = "ru_dump_" + id;

            control(ctx, "--snapshot", "create", snp, "--sync");
            checkSnapshot(ctx, snp, false);

            ctx.node().snapshot().createDump(dump, List.of(RollingUpgradeNode.CACHE)).get();
            checkSnapshot(ctx, dump, true);
        }

        /** Validate the artifact type and cache group as well as the distributed partition hashes. */
        private static void checkSnapshot(RollingUpgradeNode ctx, String name, boolean dump) {
            SnapshotPartitionsVerifyResult res = control(ctx, "--snapshot", "check", name);

            checkHashes(res.idleVerifyResult());
            Assert.assertEquals(name, ctx.node().cluster().forServers().nodes().size(), res.metas().size());

            for (List<SnapshotMetadata> metas : res.metas().values()) {
                Assert.assertFalse(name, metas.isEmpty());

                for (SnapshotMetadata meta : metas) {
                    Assert.assertEquals(name, meta.snapshotName());
                    Assert.assertEquals(name, dump, meta.dump());
                    Assert.assertTrue(name, meta.cacheGroupIds().contains(GridCacheUtils.cacheId(RollingUpgradeNode.CACHE)));
                }
            }
        }
    }
}

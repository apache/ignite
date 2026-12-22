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
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.internal.processors.cache.GridCacheUtils;
import org.apache.ignite.internal.processors.cache.persistence.snapshot.SnapshotMetadata;
import org.apache.ignite.internal.processors.cache.persistence.snapshot.SnapshotPartitionsVerifyResult;
import org.apache.ignite.lang.IgniteProductVersion;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

import static org.apache.ignite.cache.CacheAtomicityMode.TRANSACTIONAL;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.PARTS;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.SERVER_COUNT;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage.IN_MEMORY;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage.PDS;
import static org.apache.ignite.internal.management.consistency.ConsistencyRepairTask.CONSISTENCY_VIOLATIONS_FOUND;
import static org.apache.ignite.internal.management.consistency.ConsistencyRepairTask.NOTHING_FOUND;
import static org.apache.ignite.internal.management.consistency.ConsistencyRepairTask.PROCESSED_PREFIX;

/** Tests control utility operations, such as idle verification and snapshot checks, during RU/RD. */
@RunWith(Parameterized.class)
public class RollingUpgradeControlUtilityTest extends AbstractRollingUpgradeControlUtilityTest {
    /** @return Storage modes for the control utility checks. */
    @Parameters(name = "storage={0}")
    public static List<Storage> parameters() {
        return List.of(IN_MEMORY, PDS);
    }

    /** Run maintenance commands during rolling upgrade. */
    @Test
    public void testUpgrade() throws Exception {
        RollingUpgradeConfig cfg = new RollingUpgradeConfig(storage);

        runScenario(cfg, false, new ControlWorkload(cfg));
    }

    /** Run maintenance commands during rollback. */
    @Test
    public void testRollback() throws Exception {
        RollingUpgradeConfig cfg = new RollingUpgradeConfig(storage);

        runScenario(cfg, true, new ControlWorkload(cfg));
    }

    /** Maintenance operations on the same immutable cache. */
    private static class ControlWorkload extends Workload {
        /** Keep all partitions on every server so repair cannot race eviction of a former backup. */
        private static final String CACHE = "ru-consistency";

        /** Server storage mode. */
        private final Storage storage;

        /** Version whose command results must remain readable until RU is finalized. */
        private final IgniteProductVersion srcVer;

        /** @param cfg Scenario configuration. */
        private ControlWorkload(RollingUpgradeConfig cfg) {
            storage = cfg.storage();
            srcVer = IgniteProductVersion.fromString(cfg.source());
        }

        /** {@inheritDoc} */
        @Override void prepareOnClientX(RollingUpgradeNode ctx) {
            IgniteCache<Integer, Integer> cache = ctx.node().createCache(new CacheConfiguration<Integer, Integer>(CACHE)
                .setAffinity(new RendezvousAffinityFunction(false, PARTS)).setBackups(SERVER_COUNT - 1).setAtomicityMode(TRANSACTIONAL));

            for (int i = 0; i < PARTS; i++)
                cache.put(i, i);
        }

        /** {@inheritDoc} */
        @Override void check(RollingUpgradeNode ctx) {
            checkSnapshotStatus(ctx, srcVer);

            checkHashes(control(ctx, "--cache", "idle_verify", CACHE));

            String parts = IntStream.range(0, PARTS).mapToObj(Integer::toString).collect(Collectors.joining(","));

            String res = control(
                ctx,
                "--consistency",
                "repair",
                "--cache",
                CACHE,
                "--partitions",
                parts,
                "--strategy",
                "PRIMARY",
                "--enable-experimental"
            );

            // The command combines reports from several servers, including repeated partitions.
            Assert.assertFalse(res, res.contains(CONSISTENCY_VIOLATIONS_FOUND));
            Assert.assertTrue(res, res.contains(NOTHING_FOUND));

            for (int i = 0; i < PARTS; i++) {
                String prefix = "Partition " + i + ' ' + PROCESSED_PREFIX + '1';

                // A delimiter distinguishes one processed entry from 10 or 11 and permits extra report fields.
                Assert.assertTrue(res, res.contains(prefix + ']') || res.contains(prefix + ','));
            }

            String id = UUID.randomUUID().toString().replace("-", "");

            if (storage == PDS) {
                String snp = "ru_snapshot_" + id;

                control(ctx, "--snapshot", "create", snp, "--sync");

                checkSnapshot(ctx, snp, false);
            }

            String dump = "ru_dump_" + id;

            // The control utility can verify a dump but cannot create one.
            ctx.node().snapshot().createDump(dump, List.of(CACHE)).get();

            checkSnapshot(ctx, dump, true);
        }

        /** Verify the command result after finalizing either the upgrade or the rollback. */
        @Override void finish(RollingUpgradeNode ctx) {
            checkSnapshotStatus(ctx, ctx.node().localNode().version());
        }

        /** Since Ignite 2.19 the idle cluster returns an empty collection instead of null for snapshot status. */
        private static void checkSnapshotStatus(RollingUpgradeNode ctx, IgniteProductVersion activeVer) {
            Object status = control(ctx, "--snapshot", "status");

            if (activeVer.minor() < 19)
                Assert.assertNull(status);
            else
                Assert.assertEquals(List.of(), status);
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
                    Assert.assertTrue(name, meta.cacheGroupIds().contains(GridCacheUtils.cacheId(CACHE)));
                }
            }
        }
    }
}

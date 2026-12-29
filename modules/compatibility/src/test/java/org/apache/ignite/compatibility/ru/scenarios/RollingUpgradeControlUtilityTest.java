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
import org.apache.ignite.internal.management.cache.IdleVerifyResult;
import org.apache.ignite.internal.processors.cache.GridCacheUtils;
import org.apache.ignite.internal.processors.cache.persistence.snapshot.SnapshotMetadata;
import org.apache.ignite.internal.processors.cache.persistence.snapshot.SnapshotPartitionsVerifyResult;
import org.apache.ignite.internal.util.typedef.F;
import org.junit.Assert;
import org.junit.Test;

import static org.apache.ignite.cache.CacheAtomicityMode.TRANSACTIONAL;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.PARTS;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.SERVER_COUNT;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage.PDS;
import static org.apache.ignite.internal.IgniteVersionUtils.VER;
import static org.apache.ignite.internal.management.consistency.ConsistencyRepairTask.CONSISTENCY_VIOLATIONS_FOUND;
import static org.apache.ignite.internal.management.consistency.ConsistencyRepairTask.NOTHING_FOUND;
import static org.apache.ignite.internal.management.consistency.ConsistencyRepairTask.PROCESSED_PREFIX;
import static org.apache.ignite.internal.processors.rollingupgrade.feature.CoreFeatureRegistry.SNAPSHOT_CHECK_STATUS_FEATURE;

/** Tests control utility operations, such as idle verification and snapshot checks, during RU/RD. */
public class RollingUpgradeControlUtilityTest extends AbstractRollingUpgradeControlUtilityTest {
    /** Checks maintenance commands on each topology during upgrade or rollback. */
    @Test
    public void testMaintenanceCommands() throws Exception {
        runScenario(new RollingUpgradeConfig(storage), new ControlWorkload(storage));
    }

    /** Maintenance operations on the same immutable cache. */
    private static class ControlWorkload extends Workload {
        /** Cache replicated to every server to avoid partition eviction during repair. */
        private static final String CACHE = "ru-consistency";

        /** Server storage mode. */
        private final Storage storage;

        /** @param storage Server storage mode. */
        private ControlWorkload(Storage storage) {
            this.storage = storage;
        }

        /** {@inheritDoc} */
        @Override void prepareOnClientX(RollingUpgradeNode ctx) {
            IgniteCache<Integer, Integer> cache = ctx.node().createCache(new CacheConfiguration<Integer, Integer>(CACHE)
                .setAffinity(new RendezvousAffinityFunction(false, PARTS)).setBackups(SERVER_COUNT - 1).setAtomicityMode(TRANSACTIONAL));

            cache.putAll(IntStream.range(0, PARTS).boxed().collect(Collectors.toMap(i -> i, i -> i)));
        }

        /** {@inheritDoc} */
        @Override void check(RollingUpgradeNode ctx) {
            checkSnapshotStatus(ctx);

            checkHashes(control(ctx, "--cache", "idle_verify", CACHE));

            String parts = IntStream.range(0, PARTS).mapToObj(Integer::toString).collect(Collectors.joining(","));

            // Checks command execution and its result on consistent data; no replicas are deliberately corrupted.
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

        /** Verifies the snapshot status after finalizing the upgrade or rollback. */
        @Override void finish(RollingUpgradeNode ctx) {
            checkSnapshotStatus(ctx);
        }

        /** Verifies that no snapshot operation is running. */
        private static void checkSnapshotStatus(RollingUpgradeNode ctx) {
            // The staged 2.18.1 build predates CoreFeatureRegistry. Its single-status protocol uses null for idle.
            boolean multiple = VER.minor() >= 19
                && ctx.node().context().rollingUpgrade().features().isActive(SNAPSHOT_CHECK_STATUS_FEATURE);

            Assert.assertEquals(multiple ? List.of() : null, control(ctx, "--snapshot", "status"));
        }

        /** Checks the result because a successful command can report conflicts or skip partitions. */
        private static void checkHashes(IdleVerifyResult res) {
            Assert.assertNotNull(res);
            Assert.assertFalse(res.toString(), res.hasConflicts());
            Assert.assertTrue(res.toString(), F.isEmpty(res.lostPartitions()));

            Assert.assertTrue(String.valueOf(res.exceptions()), F.isEmpty(res.exceptions()));
            Assert.assertTrue(res.toString(), F.isEmpty(res.movingPartitions()));
        }

        /** Checks the snapshot or dump type, cache group and partition hashes on all servers. */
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

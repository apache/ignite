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

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.internal.cdc.CdcConsumerState;
import org.apache.ignite.internal.cdc.CdcMode;
import org.apache.ignite.internal.pagemem.wal.IgniteWriteAheadLogManager;
import org.apache.ignite.internal.pagemem.wal.WALIterator;
import org.apache.ignite.internal.pagemem.wal.record.RolloverType;
import org.apache.ignite.internal.pagemem.wal.record.delta.ClusterSnapshotRecord;
import org.apache.ignite.internal.processors.cache.persistence.GridCacheDatabaseSharedManager;
import org.apache.ignite.internal.processors.cache.persistence.defragmentation.IgniteDefragmentation.ScheduleResult;
import org.apache.ignite.internal.processors.cache.persistence.filename.CacheFileTree;
import org.apache.ignite.internal.processors.cache.persistence.filename.NodeFileTree;
import org.apache.ignite.internal.processors.cache.persistence.wal.WALPointer;
import org.apache.ignite.internal.processors.cache.persistence.wal.reader.IgniteWalIteratorFactory;
import org.apache.ignite.internal.processors.cache.persistence.wal.reader.IgniteWalIteratorFactory.IteratorParametersBuilder;
import org.apache.ignite.internal.util.typedef.T2;
import org.apache.ignite.internal.util.typedef.X;
import org.apache.ignite.maintenance.MaintenanceRegistry;
import org.apache.ignite.maintenance.MaintenanceTask;
import org.junit.Test;

import static org.apache.ignite.cache.CacheAtomicityMode.TRANSACTIONAL;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage.PDS;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/** Reopen the same node directory without a peer from which missing data could be rebalanced. */
public class PersistentStoreCompatibilityTest extends AbstractRollingUpgradeTest {
    /** Persistent user cache. */
    private static final String CACHE = "ru-persistent";

    /** Read the source store after upgrade. */
    @Test
    public void testSourceToTarget() throws Exception {
        reopen(false);
    }

    /** Read the target store after downgrade. */
    @Test
    public void testTargetToSource() throws Exception {
        reopen(true);
    }

    /** Use the node's persistent identifier and the original cluster ID to guard against a fresh store. */
    private void reopen(boolean reverse) throws Exception {
        RollingUpgradeConfig cfg = new RollingUpgradeConfig(PDS).withWalCompaction();
        String id = runIsolated(cfg, reverse, false, PersistentStoreCompatibilityTest::writeStore);

        // The writer defragments the store. The other build must understand its completion marker and remaining task.
        runIsolated(cfg, reverse, false, PersistentStoreCompatibilityTest::finishDefragmentation);
        runIsolated(cfg, !reverse, false, PersistentStoreCompatibilityTest::checkMaintenance);
        assertEquals(id, runIsolated(cfg, !reverse, false, PersistentStoreCompatibilityTest::readStore));
    }

    /** Create a cache, a SQL table and an index, then inventory the checkpointed store. */
    private static String writeStore(RollingUpgradeNode ctx) throws Exception {
        CacheConfiguration<Integer, String> cfg = new CacheConfiguration<Integer, String>(CACHE)
            .setAtomicityMode(TRANSACTIONAL).setAffinity(new RendezvousAffinityFunction(false, 32));
        IgniteCache<Integer, String> cache = ctx.node().createCache(cfg);

        for (int i = 0; i < 1024; i++)
            cache.put(i, "value-" + i);

        sql(cache, "CREATE TABLE RuStore (id INT PRIMARY KEY, val INT)");
        sql(cache, "CREATE INDEX RuStoreIdx ON RuStore (val)");
        sql(cache, "INSERT INTO RuStore (id, val) VALUES (1, 42), (2, 43)");
        ctx.checkpoint();

        NodeFileTree tree = ctx.node().context().pdsFolderResolver().fileTree();

        saveWalArchives(ctx, tree, cache);
        saveCdcState(ctx, tree);
        assertEquals(ScheduleResult.SUCCESS, ctx.node().context().defragmentation().schedule(List.of(CACHE)));
        ctx.node().context().maintenanceRegistry().registerMaintenanceTask(new MaintenanceTask("ru-check", "Verify store", "cache=42"));

        assertTrue(tree.maintenanceFile().isFile());
        assertTrue(tree.cacheConfigurationFile(cfg).isFile());

        for (int p = 0; p < 32; p++)
            assertTrue(tree.partitionFile(cfg, p).isFile());

        Path root = tree.root().toPath();

        try (Stream<Path> files = Files.walk(root)) {
            files.filter(Files::isRegularFile).map(root::relativize).sorted()
                .forEach(path -> X.println("[Compatibility] PDS file: " + path));
        }

        return ctx.node().cluster().id().toString();
    }

    /** Preserve each archive form before Ignite removes the raw segment or truncates old history. */
    private static void saveWalArchives(RollingUpgradeNode ctx, NodeFileTree tree, IgniteCache<Integer, String> cache) throws Exception {
        IgniteWriteAheadLogManager wal = ctx.node().context().cache().context().wal();
        WALPointer ptr;

        ctx.node().context().cache().context().database().checkpointReadLock();

        try {
            ptr = wal.log(new ClusterSnapshotRecord("ru-archive-marker"), RolloverType.CURRENT_SEGMENT);
        }
        finally {
            ctx.node().context().cache().context().database().checkpointReadUnlock();
        }

        File raw = tree.walArchiveSegment(ptr.index());
        File zip = tree.zipWalArchiveSegment(ptr.index());
        Path copies = Files.createDirectory(tree.root().toPath().resolve("archive-samples"));

        assertTrue("WAL segment was not archived", waitForCondition(raw::isFile, 30_000));
        Files.copy(raw.toPath(), copies.resolve(raw.getName()));

        // The compressor requires a completed checkpoint beyond the segment being compacted.
        for (int i = 0; i < 2; i++) {
            cache.put(i, "value-" + i);
            ctx.checkpoint();
        }

        assertTrue("WAL segment was not compacted", waitForCondition(zip::isFile, 30_000));
        Files.copy(zip.toPath(), copies.resolve(zip.getName()));
    }

    /** Pass one file at a time so the iterator cannot choose the other copy of the same segment. */
    private static void checkWalArchives(RollingUpgradeNode ctx, NodeFileTree tree) throws Exception {
        File[] samples = new File(tree.root(), "archive-samples").listFiles();

        assertNotNull(samples);
        assertEquals(2, samples.length);

        for (File file : samples) {
            IteratorParametersBuilder params = new IteratorParametersBuilder().filesOrDirs(file)
                .sharedContext(ctx.node().context().cache().context());
            int found = 0;

            try (WALIterator it = new IgniteWalIteratorFactory(ctx.node().log()).iterator(params)) {
                while (it.hasNextX()) {
                    if (it.nextX().get2() instanceof ClusterSnapshotRecord rec && "ru-archive-marker".equals(rec.clusterSnapshotName()))
                        found++;
                }
            }

            assertEquals(file.getName(), 1, found);
        }
    }

    /** Non-default state distinguishes a successful read from CDC's fallback on a missing or corrupt file. */
    private static void saveCdcState(RollingUpgradeNode ctx, NodeFileTree tree) throws Exception {
        Files.createDirectories(tree.cdcState());

        CdcConsumerState state = new CdcConsumerState(ctx.node().log(), tree);

        state.saveWal(new T2<>(new WALPointer(17, 256, 0), 3));
        state.saveTypes(Map.of(1, 100L, 2, 200L));
        state.saveMappings(Set.of(new T2<>(1, (byte)0), new T2<>(2, (byte)1)));
        state.saveCaches(Map.of(42, 300L));
        state.saveCdcMode(CdcMode.CDC_UTILITY_ACTIVE);
    }

    /** Wait for the writer to finish rewriting partitions and indexes before starting the reader. */
    private static boolean finishDefragmentation(RollingUpgradeNode ctx) throws Exception {
        assertTrue(ctx.node().context().maintenanceRegistry().isMaintenanceMode());

        GridCacheDatabaseSharedManager db = (GridCacheDatabaseSharedManager)ctx.node().context().cache().context().database();

        db.defragmentationManager().completionFuture().get(60_000);

        NodeFileTree tree = ctx.node().context().pdsFolderResolver().fileTree();
        CacheFileTree files = tree.cacheTree(new CacheConfiguration<>(CACHE));

        assertTrue(files.defragmentationCompletionMarkerFile().isFile());

        return true;
    }

    /** The new process must discover the original task before activation and allow removing it. */
    private static boolean checkMaintenance(RollingUpgradeNode ctx) {
        MaintenanceRegistry registry = ctx.node().context().maintenanceRegistry();

        assertTrue(registry.isMaintenanceMode());

        MaintenanceTask task = registry.activeMaintenanceTask("ru-check");

        assertNotNull(task);
        assertEquals("Verify store", task.description());
        assertEquals("cache=42", task.parameters());
        assertTrue(registry.unregisterMaintenanceTask(task.name()));

        return true;
    }

    /** Read restored configuration, data pages, schema and indexed data before any new user writes. */
    private static String readStore(RollingUpgradeNode ctx) throws Exception {
        assertFalse(ctx.node().context().maintenanceRegistry().isMaintenanceMode());

        NodeFileTree tree = ctx.node().context().pdsFolderResolver().fileTree();
        CdcConsumerState state = new CdcConsumerState(ctx.node().log(), tree);

        assertEquals(new T2<>(new WALPointer(17, 256, 0), 3), state.loadWalState());
        assertEquals(Map.of(1, 100L, 2, 200L), state.loadTypesState());
        assertEquals(Set.of(new T2<>(1, (byte)0), new T2<>(2, (byte)1)), state.loadMappingsState());
        assertEquals(Map.of(42, 300L), state.loadCaches());
        assertEquals(CdcMode.CDC_UTILITY_ACTIVE, state.loadCdcMode());
        checkWalArchives(ctx, tree);

        IgniteCache<Integer, String> cache = ctx.node().cache(CACHE);

        assertNotNull(cache);
        assertFalse(tree.cacheTree(new CacheConfiguration<>(CACHE)).defragmentationCompletionMarkerFile().exists());
        assertEquals(TRANSACTIONAL, cache.getConfiguration(CacheConfiguration.class).getAtomicityMode());
        assertEquals(32, ctx.node().affinity(CACHE).partitions());
        assertEquals(1024, cache.size());

        for (int i = 0; i < 1024; i++)
            assertEquals("value-" + i, cache.get(i));

        String qry = "SELECT id FROM RuStore WHERE val = 42";
        String plan = sql(cache, "EXPLAIN " + qry).toString();

        assertTrue(plan, plan.contains("RUSTOREIDX"));
        assertEquals(List.of(List.of(1)), sql(cache, qry));

        return ctx.node().cluster().id().toString();
    }

    /** Execute in the public schema with the H2 engine. */
    private static List<List<?>> sql(IgniteCache<?, ?> cache, String stmt) {
        return cache.query(new SqlFieldsQuery(stmt + " /*+ QUERY_ENGINE('h2') */").setSchema("PUBLIC")).getAll();
    }
}

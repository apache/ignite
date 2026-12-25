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

package org.apache.ignite.internal.processors.cache.persistence.defragmentation;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.failure.FailureType;
import org.apache.ignite.failure.TestFailureHandler;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.internal.management.api.CommandUtils;
import org.apache.ignite.internal.management.defragmentation.DefragmentationCommand.DefragmentationStatusCommandArg;
import org.apache.ignite.internal.management.defragmentation.DefragmentationStartCommandArg;
import org.apache.ignite.internal.management.defragmentation.DefragmentationTask;
import org.apache.ignite.internal.management.defragmentation.DefragmentationTaskResult;
import org.apache.ignite.internal.processors.cache.GridCacheContext;
import org.apache.ignite.internal.processors.cache.GridCacheProcessor;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtLocalPartition;
import org.apache.ignite.internal.processors.cache.persistence.DataRegion;
import org.apache.ignite.internal.processors.cache.persistence.DatabaseLifecycleListener;
import org.apache.ignite.internal.processors.cache.persistence.IgniteCacheDatabaseSharedManager;
import org.apache.ignite.internal.processors.cache.persistence.file.FileIODecorator;
import org.apache.ignite.internal.processors.cache.persistence.file.FileIOFactory;
import org.apache.ignite.internal.processors.cache.persistence.file.FilePageStoreManager;
import org.apache.ignite.internal.processors.cache.persistence.filename.CacheFileTree;
import org.apache.ignite.internal.processors.rollingupgrade.RollingUpgradeClusterData;
import org.apache.ignite.internal.processors.rollingupgrade.feature.CoreFeatureRegistry;
import org.apache.ignite.internal.processors.rollingupgrade.feature.IgniteCoreFeatureSet;
import org.apache.ignite.internal.processors.rollingupgrade.feature.IgniteFeature;
import org.apache.ignite.internal.processors.rollingupgrade.feature.IgniteFeatureSet;
import org.apache.ignite.internal.processors.rollingupgrade.feature.IgniteNodeFeatureSet;
import org.apache.ignite.internal.util.future.GridFutureAdapter;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.mxbean.DefragmentationMXBean;
import org.apache.ignite.testframework.GridTestUtils;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.junit.Test;

import static java.util.Collections.emptyList;
import static org.apache.ignite.cluster.ClusterState.ACTIVE;
import static org.apache.ignite.cluster.ClusterState.ACTIVE_READ_ONLY;
import static org.apache.ignite.cluster.ClusterState.INACTIVE;
import static org.apache.ignite.internal.pagemem.PageIdAllocator.INDEX_PARTITION;
import static org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState.OWNING;
import static org.apache.ignite.internal.processors.cache.persistence.GridCacheDatabaseSharedManager.DEFRAGMENTATION_MAPPING_REGION_NAME;
import static org.apache.ignite.internal.processors.cache.persistence.GridCacheDatabaseSharedManager.DEFRAGMENTATION_PART_REGION_NAME;
import static org.apache.ignite.internal.processors.cache.persistence.defragmentation.IgniteDefragmentationImpl.IDLE_MODE_DISABLED_MSG;
import static org.apache.ignite.internal.processors.rollingupgrade.feature.CoreFeatureRegistry.IDLE_MODE_DEFRAGMENTATION_FEATURE;

/** Tests for idle-mode defragmentation. */
public class IdleModeDefragmentationTest extends GridCommonAbstractTest {
    /** */
    private static final int PARTS = 4;

    /** */
    private static final long TIMEOUT = 10_000;

    /** */
    private static final long DATA_REGION_SIZE = 64L * U.MB;

    /** */
    private static final Map<Integer, Integer> TEST_DATA = Map.of(0, 0, 1, 1, 2, 2, 3, 3);

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String name) throws Exception {
        return super.getConfiguration(name).setClusterStateOnStart(INACTIVE)
            .setDataStorageConfiguration(new DataStorageConfiguration().setDefaultDataRegionConfiguration(
                new DataRegionConfiguration().setPersistenceEnabled(true).setMaxSize(DATA_REGION_SIZE)));
    }

    /** {@inheritDoc} */
    @Override protected void beforeTest() throws Exception {
        super.beforeTest();

        cleanPersistenceDir();
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        stopAllGrids();
        cleanPersistenceDir();

        super.afterTest();
    }

    /** Check that defragmentation shrinks partition files and preserves the data. */
    @Test
    public void testSuccessfulDefragmentation() throws Exception {
        IgniteEx node = startGrid(0);

        node.cluster().state(ACTIVE);

        CacheConfiguration<Integer, String> cfg = new CacheConfiguration<Integer, String>(DEFAULT_CACHE_NAME)
            .setAffinity(new RendezvousAffinityFunction(false, PARTS));

        IgniteCache<Integer, String> cache = node.getOrCreateCache(cfg);

        String val = "x".repeat(4096);
        int keys = 1024;

        for (int i = 0; i < keys; i++)
            cache.put(i, val + i);

        for (int i = 0; i < keys / 2; i++)
            cache.remove(i);

        CacheFileTree cft = cacheFileTree(node, DEFAULT_CACHE_NAME);

        node.cluster().state(INACTIVE);

        long[] oldPartSizes = new long[PARTS];

        for (int p = 0; p < PARTS; p++)
            oldPartSizes[p] = Files.size(cft.partitionFile(p).toPath());

        long oldIdxSize = Files.size(cft.partitionFile(INDEX_PARTITION).toPath());

        IgniteDefragmentation.CompletedDefragmentationInfo info = defrag(node)
            .startDefragmentation(emptyList()).get(TIMEOUT).getCompletedCaches().get(DEFAULT_CACHE_NAME);

        assertNotNull(info);
        assertTrue(info.getSizeAfter() < info.getSizeBefore());

        // Check actual file sizes.
        for (int p = 0; p < PARTS; p++)
            assertTrue("Partition " + p, Files.size(cft.partitionFile(p).toPath()) < oldPartSizes[p]);

        assertTrue(Files.size(cft.partitionFile(INDEX_PARTITION).toPath()) <= oldIdxSize);

        node.cluster().state(ACTIVE);

        cache = node.cache(DEFAULT_CACHE_NAME);

        for (int i = 0; i < keys; i++)
            assertEquals(i < keys / 2 ? null : val + i, cache.get(i));
    }

    /** Both task mapping and local execution require the cluster feature. */
    @Test
    public void testFeatureDisabled() throws Exception {
        IgniteEx node = startGrid(0);

        Collection<IgniteFeature> features = IgniteFeatureSet.readDeclaredFeatures(CoreFeatureRegistry.class);

        assertTrue(features.remove(IDLE_MODE_DEFRAGMENTATION_FEATURE));

        IgniteCoreFeatureSet core = new IgniteCoreFeatureSet(node.version(), IgniteFeatureSet.buildFrom(features));

        node.context().rollingUpgrade().features().onGridDataReceived(
            new RollingUpgradeClusterData(true, null, new IgniteNodeFeatureSet(core)));

        GridTestUtils.assertThrowsAnyCause(log,
            () -> CommandUtils.execute(null, node, DefragmentationTask.class, new DefragmentationStartCommandArg(),
                node.cluster().nodes()),
            IgniteException.class, IDLE_MODE_DISABLED_MSG);

        GridTestUtils.assertThrows(log, () -> defrag(node).startDefragmentation(emptyList()),
            IgniteCheckedException.class, IDLE_MODE_DISABLED_MSG);
    }

    /** Defragmentation requires at least two management threads. */
    @Test
    public void testManagementThreadSize() throws Exception {
        IgniteEx node = startGrid(0, cfg -> {
            cfg.setManagementThreadPoolSize(1);
        });

        prepareClusterForDefragmentation(node);

        // Defragmentation can't be started with 1 thread in management pool.
        GridTestUtils.assertThrows(log, () -> defrag(node).startDefragmentation(emptyList()),
            IgniteCheckedException.class, "managementThreadPoolSize");

        assertFalse(defrag(node).inProgress());

        activateAndCheckData(node);

        node.cluster().state(INACTIVE);
        stopGrid(0);

        IgniteEx restarted = startGrid(0, cfg -> {
            cfg.setManagementThreadPoolSize(2);
        });

        // Defragmentation successfully completed with 2 threads in management pool.
        assertTrue(defrag(restarted).startDefragmentation(emptyList()).get(TIMEOUT)
            .getCompletedCaches().containsKey(DEFAULT_CACHE_NAME));

        activateAndCheckData(restarted);
    }

    /** Start and status must cover all persistent servers even when only one node is specified. */
    @Test
    public void testStartAndStatusOnAllServers() throws Exception {
        IgniteEx node = startGrids(2);
        IgniteEx client = startClientGrid(2);

        prepareClusterForDefragmentation(node);

        DefragmentationTaskResult start = CommandUtils.execute(null, node, DefragmentationTask.class,
            new DefragmentationStartCommandArg(), Collections.singleton(node.localNode()));

        assertTrue(start.getMessage(), start.isSuccess());

        assertTrue(GridTestUtils.waitForCondition(() -> !defrag(grid(0)).inProgress()
            && !defrag(grid(1)).inProgress(), TIMEOUT));

        DefragmentationTaskResult status = CommandUtils.execute(null, node, DefragmentationTask.class,
            new DefragmentationStatusCommandArg(), Collections.singleton(node.localNode()));

        assertTrue(status.getMessage(), status.isSuccess());

        for (DefragmentationTaskResult res : new DefragmentationTaskResult[] {start, status}) {
            assertTrue(res.getMessage().contains(node.localNode().consistentId() + ":\n"));
            assertTrue(res.getMessage().contains(grid(1).localNode().consistentId() + ":\n"));
            assertFalse(res.getMessage().contains(client.localNode().consistentId() + ":\n"));
        }
    }

    /** Keep the last result until the next idle-mode operation. */
    @Test
    public void testLastDefragmentationStatus() throws Exception {
        IgniteEx node = startGrid(0);

        prepareClusterForDefragmentation(node);

        IgniteDefragmentation defrag = defrag(node);

        IgniteDefragmentation.DefragmentationStatus firstRes = defrag.startDefragmentation(emptyList()).get(TIMEOUT);

        assertSame(firstRes, defrag.status());
        assertFalse(firstRes.isCancelled());
        assertTrue(firstRes.getCompletedCaches().containsKey(DEFAULT_CACHE_NAME));
        assertFalse(defrag.inProgress());
        assertEquals(0, defrag.processedPartitions());
        assertNoDefragmentationListeners(node);

        IgniteDefragmentation.DefragmentationStatus secondRes = defrag.startDefragmentation(emptyList()).get(TIMEOUT);

        assertSame(secondRes, defrag.status());
        assertNotSame(firstRes, secondRes);
        assertTrue(firstRes.getCompletedCaches().containsKey(DEFAULT_CACHE_NAME));
        assertNoDefragmentationListeners(node);

        activateAndCheckData(node);
    }

    /** Check the JMX metrics before, during and after idle-mode defragmentation. */
    @Test
    public void testDefragmentationMetrics() throws Exception {
        IgniteEx node = startGrid(0);

        prepareClusterForDefragmentation(node);

        File marker = cacheFileTree(node, DEFAULT_CACHE_NAME).defragmentationCompletionMarkerFile();

        DefragmentationMXBean bean = getMxBean(node.name(), "Defragmentation", DefragmentationMXBeanImpl.class,
            DefragmentationMXBean.class);

        assertFalse(bean.inProgress());
        assertEquals(0, bean.startTime());
        assertEquals(0, bean.totalPartitions());
        assertEquals(0, bean.processedPartitions());

        CountDownLatch resumeLatch = new CountDownLatch(1);

        IgniteInternalFuture<?> fut = startAndPauseDefragmentation(node, marker::equals, resumeLatch);

        try {
            IgniteDefragmentation.DefragmentationStatus status = defrag(node).status();

            assertTrue(status.getCompletedCaches().isEmpty());
            assertTrue(status.getInProgressCaches().containsKey(DEFAULT_CACHE_NAME));
            assertTrue(bean.inProgress());
            assertTrue(bean.startTime() > 0);
            assertEquals(status.getStartTs(), bean.startTime());
            assertEquals(PARTS, bean.totalPartitions());
            assertEquals(PARTS, bean.processedPartitions());
        }
        finally {
            resumeLatch.countDown();
        }

        fut.get(TIMEOUT);

        IgniteDefragmentation.DefragmentationStatus status = defrag(node).status();

        assertTrue(status.getCompletedCaches().containsKey(DEFAULT_CACHE_NAME));
        assertTrue(status.getInProgressCaches().isEmpty());

        assertFalse(bean.inProgress());
        assertEquals(0, bean.startTime());
        assertEquals(0, bean.totalPartitions());
        assertEquals(0, bean.processedPartitions());
    }

    /** Stop the node after the cache group has started for defragmentation. */
    @Test
    public void testNodeStopDuringDefragmentation() throws Exception {
        IgniteEx node = startGrid(0);

        prepareClusterForDefragmentation(node);

        CountDownLatch resumeLatch = new CountDownLatch(1);

        IgniteInternalFuture<IgniteDefragmentation.DefragmentationStatus> fut = startAndPauseDefragmentation(
            node, file -> CacheFileTree.isDefragmentLinkMapping(file.getName()), resumeLatch);

        IgniteInternalFuture<?> stopFut;

        try {
            CachePartitionDefragmentationManager mgr = dbMgr(node).defragmentationManager();

            stopFut = GridTestUtils.runAsync(() -> stopGrid(0));

            assertTrue(GridTestUtils.waitForCondition(mgr::isCancellationRequested, TIMEOUT));

            // Node is not stopped, until defragmentation is safely canceled and released resources.
            assertFalse(stopFut.isDone());
        }
        finally {
            resumeLatch.countDown();
        }

        stopFut.get(TIMEOUT);

        assertTrue(fut.isDone());

        assertTrue(fut.get(TIMEOUT).isCancelled());

        activateAndCheckData(startGrid(0));
    }

    /** Cleanup failures before and after defragmentation must reach the failure handler. */
    @Test
    public void testCleanupFailure() throws Exception {
        Consumer<IgniteConfiguration> cfg = c -> c.setFailureHandler(new TestFailureHandler(false));
        IgniteEx node = startGrid(0, cfg);

        prepareClusterForDefragmentation(node);

        // Fail during cleanup after defragmentation (recovery caches are stopped after deactivation).
        checkCleanupFailure(node);

        stopGrid(0);

        // After restart, fail while stopping recovery caches and data regions before defragmentation
        // (recovery caches are started after restart).
        checkCleanupFailure(startGrid(0, cfg));

        stopGrid(0);

        node = startGrid(0);

        activateAndCheckData(node);
    }

    /** */
    private void checkCleanupFailure(IgniteEx node) throws Exception {
        TestFailureHandler failureHnd = (TestFailureHandler)node.configuration().getFailureHandler();
        IgniteDefragmentation defrag = defrag(node);
        IgniteException err = new IgniteException("Test cleanup failure");

        node.context().internalSubscriptionProcessor().registerDatabaseListener(new DatabaseLifecycleListener() {
            @Override public void beforeStop(IgniteCacheDatabaseSharedManager db) {
                if (defrag.inProgress())
                    throw err;
            }
        });

        IgniteInternalFuture<?> fut = defrag.startDefragmentation(emptyList());

        GridTestUtils.assertThrows(log, () -> fut.get(TIMEOUT), IgniteCheckedException.class, err.getMessage());

        assertSame(err, fut.error());
        assertNotNull(failureHnd.failureContext());
        assertEquals(FailureType.CRITICAL_ERROR, failureHnd.failureContext().type());
        assertSame(err, failureHnd.failureContext().error());
    }

    /** Temporary files correctly closed after fail on sync. */
    @Test
    public void testTemporaryPageStoreSyncFailure() throws Exception {
        IgniteEx node = startGrid(0);

        prepareClusterForDefragmentation(node);

        File partTmpFile = cacheFileTree(node, DEFAULT_CACHE_NAME).defragmentedPartTmpFile(0);

        AtomicBoolean fileOpened = new AtomicBoolean();
        AtomicBoolean foleClosed = new AtomicBoolean();

        wrapPageStoreFileIOFactory(node, delegate -> (file, modes) -> {
            if (!file.equals(partTmpFile) || fileOpened.getAndSet(true))
                return delegate.create(file, modes);

            return new FileIODecorator(delegate.create(file, modes)) {
                @Override public void force() throws IOException {
                    throw new IOException("Test sync failure");
                }

                @Override public void close() throws IOException {
                    super.close();

                    foleClosed.set(true);
                }
            };
        });

        checkDefragmentationFailure(defrag(node), "Test sync failure");

        assertTrue(foleClosed.get());
        assertNoDefragmentationListeners(node);

        assertTrue(defrag(node).startDefragmentation(emptyList()).get(TIMEOUT)
            .getCompletedCaches().containsKey(DEFAULT_CACHE_NAME));

        activateAndCheckData(node);
    }

    /** Check that activation removes defragmentation files if completion marker creation fails. */
    @Test
    public void testCompletionMarkerCreationFailure() throws Exception {
        IgniteEx node = startGrid(0);
        prepareClusterForDefragmentation(node);
        CacheFileTree cft = cacheFileTree(node, DEFAULT_CACHE_NAME);

        wrapPageStoreFileIOFactory(node, delegate -> (file, modes) -> {
            if (file.equals(cft.defragmentationCompletionMarkerFile()))
                throw new IOException("Test marker failure");

            return delegate.create(file, modes);
        });

        checkDefragmentationFailure(defrag(node), "Test marker failure");

        // Defragmentation files are left on disk after error.
        assertTrue(cft.defragmentedIndexFile().exists());

        activateAndCheckData(node);

        // Defragmentation files are removed after activation.
        assertFalse(cft.defragmentedIndexFile().exists());

        for (int p = 0; p < PARTS; p++) {
            assertFalse(cft.defragmentedPartFile(p).exists());
            assertFalse(cft.defragmentedPartMappingFile(p).exists());
        }
    }

    /** */
    private void checkDefragmentationFailure(IgniteDefragmentation defrag, String msg) throws Exception {
        IgniteInternalFuture<?> fut = defrag.startDefragmentation(emptyList());

        GridTestUtils.assertThrowsAnyCause(log, () -> fut.get(TIMEOUT), IOException.class, msg);
        GridTestUtils.assertThrowsAnyCause(log, defrag::status, IOException.class, msg);

        assertFalse(defrag.inProgress());
    }

    /** Check that defragmentation releases resources if data region initialization fails. */
    @Test
    public void testRegionStartFailure() throws Exception {
        IgniteEx node = startGrid(0);

        prepareClusterForDefragmentation(node);

        // After deactivation, the data regions are already stopped.
        checkRegionStartFailure(node);

        node.cluster().state(INACTIVE);

        stopGrid(0);

        // After restart, defragmentation must first stop the recovery caches and data regions.
        checkRegionStartFailure(startGrid(0));
    }

    /** */
    private void checkRegionStartFailure(IgniteEx node) throws Exception {
        IgniteDefragmentation defrag = defrag(node);

        node.context().internalSubscriptionProcessor().registerDatabaseListener(new DatabaseLifecycleListener() {
            @Override public void onInitDataRegions(IgniteCacheDatabaseSharedManager db) throws IgniteCheckedException {
                if (!defrag.inProgress())
                    return;

                assertNotNull(db.dataRegion(DEFRAGMENTATION_PART_REGION_NAME));
                assertNotNull(db.dataRegion(DEFRAGMENTATION_MAPPING_REGION_NAME));
                assertTrue(db.dataRegion(null).config().getMaxSize() < DATA_REGION_SIZE);

                throw new IgniteCheckedException("Test failure");
            }
        });

        IgniteInternalFuture<?> fut = defrag.startDefragmentation(emptyList());

        GridTestUtils.assertThrows(log, () -> fut.get(TIMEOUT), IgniteCheckedException.class, "Test failure");
        GridTestUtils.assertThrows(log, defrag::status, IgniteCheckedException.class, "Test failure");

        assertFalse(defrag.inProgress());
        assertTrue(node.context().cache().context().database().dataRegions().isEmpty());

        activateAndCheckData(node);

        assertEquals(DATA_REGION_SIZE, node.context().cache().context().database().dataRegion(null).config().getMaxSize());
    }

    /** Defragment a shared cache group and check all group caches after activation. */
    @Test
    public void testSharedCacheGrpDefragmentation() throws Exception {
        IgniteEx node = startGrid(0);

        String cacheName0 = "cache0";
        String cacheName1 = "cache1";
        String grpName = "grp";
        int key = 1;

        node.cluster().state(ACTIVE);
        node.getOrCreateCache(new CacheConfiguration<>(cacheName0).setGroupName(grpName)).put(key, 10);
        node.getOrCreateCache(new CacheConfiguration<>(cacheName1).setGroupName(grpName)).put(key, 20);

        int partId = node.affinity(cacheName0).partition(key);

        node.cluster().state(INACTIVE);

        GridCacheProcessor cacheProc = node.context().cache();
        File mapping = cacheFileTree(node, cacheName0).defragmentedPartMappingFile(partId);
        CountDownLatch resumeLatch = new CountDownLatch(1);

        IgniteInternalFuture<IgniteDefragmentation.DefragmentationStatus> fut =
            startAndPauseDefragmentation(node, mapping::equals, resumeLatch);

        try {
            assertEquals(INACTIVE, node.cluster().state());
            assertEquals(1, cacheProc.cacheGroups().size());
            assertFalse(cacheProc.context().ttl().eagerTtlEnabled());

            GridCacheContext<?, ?> cacheCtx0 = cacheProc.internalCache(cacheName0).context();
            GridCacheContext<?, ?> cacheCtx1 = cacheProc.internalCache(cacheName1).context();

            assertTrue(cacheCtx0.isRecoveryMode());
            assertTrue(cacheCtx1.isRecoveryMode());
            assertFalse(cacheCtx0.ttl().eagerTtlEnabled());
            assertFalse(cacheCtx1.ttl().eagerTtlEnabled());
            assertSame(cacheCtx0.group(), cacheCtx1.group());

            GridDhtLocalPartition part = cacheCtx0.topology().localPartition(partId);

            assertNotNull(part);
            assertEquals(OWNING, part.state());
            assertEquals(1, part.dataStore().cacheSize(cacheCtx0.cacheId()));
            assertEquals(1, part.dataStore().cacheSize(cacheCtx1.cacheId()));
        }
        finally {
            resumeLatch.countDown();
        }

        assertEquals(Collections.singleton(grpName), fut.get(TIMEOUT).getCompletedCaches().keySet());
        assertTrue(cacheProc.internalCaches().isEmpty());
        assertTrue(cacheProc.cacheGroups().isEmpty());

        node.cluster().state(ACTIVE);

        assertEquals(10, node.cache(cacheName0).get(key));
        assertEquals(20, node.cache(cacheName1).get(key));
    }

    /** Defragmentation is rejected if node is not cleanly deactivated and when cluster state is not INACTIVE. */
    @Test
    public void testFailureOnWrongClusterState() throws Exception {
        IgniteEx node = startGrid(0);

        GridTestUtils.assertThrows(log, () -> defrag(node).startDefragmentation(emptyList()),
            IgniteCheckedException.class, "clean deactivation");

        node.cluster().state(ACTIVE);

        GridTestUtils.assertThrows(log, () -> defrag(node).startDefragmentation(emptyList()),
            IgniteCheckedException.class, "requires a stable INACTIVE cluster");
    }

    /** Activation is rejected until the last node releases its registration. */
    @Test
    public void testActivationBlockedUntilLastNodeFinishes() throws Exception {
        IgniteEx node0 = startGrid(0);
        IgniteEx node1 = startGrid(1);

        IgniteDefragmentationImpl defrag0 = defrag(node0);
        IgniteDefragmentationImpl defrag1 = defrag(node1);

        prepareClusterForDefragmentation(node0);

        awaitPartitionMapExchange();

        GridFutureAdapter<?> fut0 = defrag0.registerIdleModeDefragmentation();
        GridFutureAdapter<?> fut1 = defrag1.registerIdleModeDefragmentation();

        GridTestUtils.assertThrows(log, defrag0::registerIdleModeDefragmentation, IgniteCheckedException.class,
            "already running");

        checkActivationRejected(ACTIVE);

        fut0.onDone();

        assertFalse(fut1.isDone());

        checkActivationRejected(ACTIVE_READ_ONLY);

        IgniteCheckedException err = new IgniteCheckedException("Test failure");

        fut1.onDone(err);

        activateAndCheckData(node0);
    }

    /** */
    private void checkActivationRejected(ClusterState state) throws Exception {
        GridTestUtils.assertThrows(log, () -> grid(0).cluster().state(state), IgniteException.class,
            "Cannot activate during idle-mode defragmentation");

        awaitPartitionMapExchange();

        assertEquals(INACTIVE, grid(0).cluster().state());
        assertEquals(INACTIVE, grid(1).cluster().state());
    }

    /** */
    private void prepareClusterForDefragmentation(IgniteEx node) {
        CacheConfiguration<Integer, Integer> cfg = new CacheConfiguration<Integer, Integer>(DEFAULT_CACHE_NAME)
            .setAffinity(new RendezvousAffinityFunction(false, PARTS));

        node.cluster().state(ACTIVE);
        node.getOrCreateCache(cfg).putAll(TEST_DATA);
        node.cluster().state(INACTIVE);
    }

    /** */
    private CacheFileTree cacheFileTree(IgniteEx node, String cacheName) {
        return node.context().pdsFolderResolver().fileTree().cacheTree(
            node.context().cache().cacheDescriptor(cacheName).cacheConfiguration());
    }

    /** Defragmentation processor. */
    private IgniteDefragmentationImpl defrag(IgniteEx node) {
        return (IgniteDefragmentationImpl)node.context().defragmentation();
    }

    /** */
    private void wrapPageStoreFileIOFactory(IgniteEx node, UnaryOperator<FileIOFactory> wrapper) {
        FilePageStoreManager store = (FilePageStoreManager)node.context().cache().context().pageStore();
        FileIOFactory delegate = store.getPageStoreFileIoFactory();

        store.setPageStoreFileIOFactories(wrapper.apply(delegate), delegate);
    }

    /** Start defragmentation and pause it when specified file is created. */
    private IgniteInternalFuture<IgniteDefragmentation.DefragmentationStatus> startAndPauseDefragmentation(
        IgniteEx node,
        Predicate<File> pauseOnFile,
        CountDownLatch resumeLatch
    ) throws Exception {
        CountDownLatch suspendLatch = new CountDownLatch(1);

        wrapPageStoreFileIOFactory(node, delegate -> (file, modes) -> {
            if (pauseOnFile.test(file)) {
                suspendLatch.countDown();

                U.awaitQuiet(resumeLatch);
            }

            return delegate.create(file, modes);
        });

        try {
            IgniteInternalFuture<IgniteDefragmentation.DefragmentationStatus> fut =
                defrag(node).startDefragmentation(emptyList());

            assertTrue(suspendLatch.await(TIMEOUT, TimeUnit.MILLISECONDS));

            return fut;
        }
        catch (Throwable t) {
            resumeLatch.countDown();

            throw t;
        }
    }

    /** */
    private void activateAndCheckData(IgniteEx node) {
        node.cluster().state(ACTIVE);

        assertEquals(TEST_DATA, node.<Integer, Integer>cache(DEFAULT_CACHE_NAME).getAll(TEST_DATA.keySet()));
    }

    /** Check that there are no checkpoint listeners left related to defragmentation. */
    private void assertNoDefragmentationListeners(IgniteEx node) {
        Map<?, DataRegion> lsnrs = GridTestUtils.getFieldValue(dbMgr(node).getCheckpointManager(),
            "checkpointWorkflow", "lsnrs");

        assertFalse(lsnrs.values().stream().anyMatch(region ->
            region.config() != null && DEFRAGMENTATION_PART_REGION_NAME.equals(region.config().getName())));
    }
}

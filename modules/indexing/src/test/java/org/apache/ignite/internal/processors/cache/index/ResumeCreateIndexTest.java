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

package org.apache.ignite.internal.processors.cache.index;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import javax.cache.CacheException;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.cache.QueryEntity;
import org.apache.ignite.cache.QueryIndex;
import org.apache.ignite.cache.QueryIndexType;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.client.Person;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.failure.NoOpFailureHandler;
import org.apache.ignite.internal.GridKernalContext;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.internal.IgniteInterruptedCheckedException;
import org.apache.ignite.internal.processors.cache.index.IndexingTestUtils.BreakBuildIndexConsumer;
import org.apache.ignite.internal.processors.cache.index.IndexingTestUtils.SlowdownBuildIndexConsumer;
import org.apache.ignite.internal.processors.cache.index.IndexingTestUtils.StopBuildIndexConsumer;
import org.apache.ignite.internal.processors.cache.persistence.checkpoint.CheckpointListener;
import org.apache.ignite.internal.processors.query.GridQueryIndexDescriptor;
import org.apache.ignite.internal.processors.query.QueryIndexDescriptorImpl;
import org.apache.ignite.internal.processors.query.QueryIndexKey;
import org.apache.ignite.internal.processors.query.aware.IndexBuildStatusHolder;
import org.apache.ignite.internal.processors.query.aware.IndexBuildStatusHolder.Status;
import org.apache.ignite.internal.processors.query.schema.IndexRebuildCancelToken;
import org.apache.ignite.internal.processors.query.schema.SchemaIndexCacheVisitor;
import org.apache.ignite.internal.processors.query.schema.SchemaOperationException;
import org.apache.ignite.internal.processors.query.schema.management.IndexDescriptor;
import org.apache.ignite.internal.processors.query.schema.management.SchemaManager;
import org.apache.ignite.internal.processors.query.schema.management.SortedIndexDescriptorFactory;
import org.apache.ignite.internal.processors.query.schema.management.TableDescriptor;
import org.apache.ignite.internal.util.future.GridFutureAdapter;
import org.apache.ignite.internal.util.typedef.F;
import org.apache.ignite.internal.util.typedef.X;
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.apache.ignite.testframework.junits.WithSystemProperty;
import org.jetbrains.annotations.Nullable;
import org.junit.Test;

import static org.apache.ignite.IgniteSystemProperties.IGNITE_INDEX_REBUILD_BATCH_SIZE;
import static org.apache.ignite.cluster.ClusterState.ACTIVE;
import static org.apache.ignite.cluster.ClusterState.INACTIVE;
import static org.apache.ignite.internal.processors.query.aware.IndexBuildStatusHolder.Status.COMPLETE;
import static org.apache.ignite.internal.processors.query.aware.IndexBuildStatusHolder.Status.INIT;
import static org.apache.ignite.internal.processors.query.aware.IndexBuildStatusStorage.KEY_PREFIX;
import static org.apache.ignite.testframework.GridTestUtils.assertThrows;
import static org.apache.ignite.testframework.GridTestUtils.getFieldValue;
import static org.apache.ignite.testframework.GridTestUtils.runAsync;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/**
 * Test to check consistency when adding a new index.
 */
@WithSystemProperty(key = IGNITE_INDEX_REBUILD_BATCH_SIZE, value = "1")
public class ResumeCreateIndexTest extends AbstractRebuildIndexTest {
    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        return super.getConfiguration(igniteInstanceName)
            .setCacheConfiguration(
                cacheCfg(DEFAULT_CACHE_NAME, null).setAffinity(new RendezvousAffinityFunction(false, 1))
            );
    }

    /**
     * Checking the general flow of building a new index.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testGeneralFlow() throws Exception {
        String cacheName = DEFAULT_CACHE_NAME;

        IgniteEx n = prepareNodeToCreateNewIndex(cacheName, 10, true);

        String idxName = "IDX0";
        SlowdownBuildIndexConsumer slowdownIdxCreateConsumer = addSlowdownIdxCreateConsumer(n, idxName, 0);

        IgniteInternalFuture<List<List<?>>> createIdxFut = createIdxAsync(n.cache(cacheName), idxName);

        slowdownIdxCreateConsumer.startBuildIdxFut.get(getTestTimeout());

        checkInitStatus(n, cacheName, false, 1);

        slowdownIdxCreateConsumer.finishBuildIdxFut.onDone();
        createIdxFut.get(getTestTimeout());

        checkCompletedStatus(n, cacheName);

        enableCheckpointsAsync(n, getTestIgniteInstanceName(), true).get(getTestTimeout());

        checkNoStatus(n, cacheName);
    }

    /**
     * Checks that if there is no checkpoint after the index is created and the
     * node is restarted, the indexes will be rebuilt.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testNoCheckpointAfterIndexCreation() throws Exception {
        String cacheName = DEFAULT_CACHE_NAME;

        IgniteEx n = prepareNodeToCreateNewIndex(cacheName, 10, true);

        String idxName = "IDX0";
        SlowdownBuildIndexConsumer slowdownIdxCreateConsumer = addSlowdownIdxCreateConsumer(n, idxName, 0);

        IgniteInternalFuture<List<List<?>>> createIdxFut = createIdxAsync(n.cache(cacheName), idxName);

        slowdownIdxCreateConsumer.startBuildIdxFut.get(getTestTimeout());

        checkInitStatus(n, cacheName, false, 1);

        slowdownIdxCreateConsumer.finishBuildIdxFut.onDone();
        createIdxFut.get(getTestTimeout());

        checkCompletedStatus(n, cacheName);

        stopGrid(0);

        IndexesRebuildTaskEx.prepareBeforeNodeStart();
        StopBuildIndexConsumer stopRebuildIdxConsumer = addStopRebuildIndexConsumer(n, cacheName);

        n = startGrid(0);
        stopRebuildIdxConsumer.startBuildIdxFut.get(getTestTimeout());

        IgniteInternalFuture<?> idxRebFut = indexRebuildFuture(n, CU.cacheId(cacheName));
        assertNotNull(idxRebFut);

        checkInitStatus(n, cacheName, true, 0);
        assertTrue(allIndexes(n).containsKey(new QueryIndexKey(cacheName, idxName)));

        stopRebuildIdxConsumer.finishBuildIdxFut.onDone();
        idxRebFut.get(getTestTimeout());

        forceCheckpoint();

        checkNoStatus(n, cacheName);
        assertEquals(10, selectPersonByName(n.cache(cacheName)).size());
    }

    /**
     * Checks that if errors occur while building a new index, then there will be no rebuilding of the indexes.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testErrorFlow() throws Exception {
        String cacheName = DEFAULT_CACHE_NAME;

        IgniteEx n = prepareNodeToCreateNewIndex(cacheName, 10, true);

        String idxName = "IDX0";
        BreakBuildIndexConsumer breakBuildIdxConsumer = addBreakIdxCreateConsumer(n, idxName, 1);

        IgniteInternalFuture<List<List<?>>> createIdxFut = createIdxAsync(n.cache(cacheName), idxName);

        breakBuildIdxConsumer.startBuildIdxFut.get(getTestTimeout());

        checkInitStatus(n, cacheName, false, 1);

        breakBuildIdxConsumer.finishBuildIdxFut.onDone();
        assertThrows(log, () -> createIdxFut.get(getTestTimeout()), IgniteCheckedException.class, null);

        checkCompletedStatus(n, cacheName);

        enableCheckpointsAsync(n, getTestIgniteInstanceName(), true).get(getTestTimeout());

        checkNoStatus(n, cacheName);
    }

    /** */
    @Test
    public void testIndexCreationFailedOnPartOfNodes() throws Exception {
        IgniteEx n0 = startGrid(0);
        IgniteEx n1 = startGrid(1);

        n0.cluster().setBaselineTopology(n0.cluster().topologyVersion());

        QueryEntity qryEntity = new QueryEntity(Integer.class, Integer.class)
            .setTableName("T")
            .setValueFieldName("x")
            .setFields(new LinkedHashMap<>(F.asMap("x", String.class.getName())));

        IgniteCache<Integer, Integer> cache = n0.createCache(
            new CacheConfiguration<Integer, Integer>("testCache").setBackups(0).setQueryEntities(F.asList(qryEntity)));

        awaitPartitionMapExchange();

        cache.put(1, 1);

        Throwable err = assertThrows(
            log,
            () -> cache.query(new SqlFieldsQuery("CREATE INDEX IDX_0 ON T(x)")).getAll(),
            CacheException.class,
            null
        );

        assertTrue(X.hasCause(err, ClassCastException.class));

        assertTrue(waitForCondition(
            () -> !isIndexRegistered(n0, "testCache", "IDX_0") && !isIndexRegistered(n1, "testCache", "IDX_0"),
            10_000
        ));

        runAsync(() -> cache.query(new SqlFieldsQuery("DROP INDEX IF EXISTS IDX_0")).getAll()).get(10_000);

        cache.remove(1);

        cache.query(new SqlFieldsQuery("CREATE INDEX IDX_0 ON T(x)")).getAll();

        assertTrue(isIndexRegistered(n0, "testCache", "IDX_0"));
        assertTrue(isIndexRegistered(n1, "testCache", "IDX_0"));
    }

    /** */
    @Test
    public void testCacheDestroyDuringIndexCreation() throws Exception {
        SchemaManager.registerIndexDescriptorFactory(QueryIndexType.SORTED, new BlockingIndexDescriptorFactory(log));

        IgniteEx n = prepareNodeToCreateNewIndex(DEFAULT_CACHE_NAME, 10, false);

        n.getOrCreateCache(singlePartitionCacheConfiguration("testCache", null));

        IgniteInternalFuture<?> idxFut = startBlockedIndexBuild(n, "testCache");

        n.destroyCache("testCache");

        assertThrows(log, () -> idxFut.get(10_000), SchemaOperationException.class, null);

        IgniteCache<Integer, Person> cache = n.getOrCreateCache(singlePartitionCacheConfiguration("testCache", null));

        populate(cache, 10);

        createTestIndex(n, "testCache").get(10_000);

        forceCheckpoint();

        assertEquals(10, selectPersonByName(cache).size());
    }

    /** */
    @Test
    public void testSharedGroupCacheDestroyDuringIndexCreation() throws Exception {
        SchemaManager.registerIndexDescriptorFactory(QueryIndexType.SORTED, new BlockingIndexDescriptorFactory(log));

        IgniteEx n = prepareNodeToCreateNewIndex(DEFAULT_CACHE_NAME, 10, false);

        n.getOrCreateCache(singlePartitionCacheConfiguration("cache0", "grp"));

        IgniteCache<Integer, Person> cache = n.getOrCreateCache(singlePartitionCacheConfiguration("cache1", "grp"));

        IgniteInternalFuture<?> idxFut = startBlockedIndexBuild(n, "cache1");

        populate(cache, 100);

        n.destroyCache("cache1");

        assertThrows(log, () -> idxFut.get(10_000), SchemaOperationException.class, null);

        cache = n.getOrCreateCache(singlePartitionCacheConfiguration("cache1", "grp"));

        populate(cache, 10);

        createTestIndex(n, "cache1").get(10_000);

        assertEquals(10, selectPersonByName(cache).size());
    }

    /** */
    @Test
    public void testDeactivationDuringIndexCreation() throws Exception {
        SchemaManager.registerIndexDescriptorFactory(QueryIndexType.SORTED, new BlockingIndexDescriptorFactory(log));

        IgniteEx n = prepareNodeToCreateNewIndex(
            DEFAULT_CACHE_NAME,
            10,
            false,
            cfg -> cfg.setFailureHandler(new NoOpFailureHandler())
        );

        IgniteInternalFuture<?> idxFut = startBlockedIndexBuild(n, DEFAULT_CACHE_NAME);

        populate(n.cache(DEFAULT_CACHE_NAME), 100);

        n.cluster().state(INACTIVE);

        assertThrows(log, () -> idxFut.get(10_000), SchemaOperationException.class, null);

        n.cluster().state(ACTIVE);

        IgniteCache<Integer, Person> cache = n.cache(DEFAULT_CACHE_NAME);

        for (int i = 10; i < 100; i++)
            cache.remove(i);

        createTestIndex(n, DEFAULT_CACHE_NAME).get(10_000);

        assertEquals(10, selectPersonByName(cache).size());
    }

    /**
     * Checks that building a new index and rebuilding indexes at the same time
     * does not break the {@link IndexBuildStatusHolder}.
     * In this case, building a new index is completed earlier.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testConcurrentBuildNewIndexAndRebuildIndexes0() throws Exception {
        String cacheName = DEFAULT_CACHE_NAME;

        IgniteEx n = prepareNodeToCreateNewIndex(cacheName, 100_000, true, cfg -> cfg.setBuildIndexThreadPoolSize(2));

        String idxName = "IDX0";
        SlowdownBuildIndexConsumer slowdownIdxCreateConsumer = addSlowdownIdxCreateConsumer(n, idxName, 0);

        IgniteInternalFuture<List<List<?>>> createIdxFut = createIdxAsync(n.cache(cacheName), idxName);

        slowdownIdxCreateConsumer.startBuildIdxFut.get(getTestTimeout());

        checkInitStatus(n, cacheName, false, 1);

        SlowdownBuildIndexConsumer slowdownRebuildIdxConsumer = addSlowdownRebuildIndexConsumer(n, cacheName, 100);
        assertTrue(forceRebuildIndexes(n, n.cachex(cacheName).context()).isEmpty());

        checkInitStatus(n, cacheName, true, 1);

        IgniteInternalFuture<?> idxRebFut = indexRebuildFuture(n, CU.cacheId(cacheName));
        assertNotNull(idxRebFut);

        slowdownIdxCreateConsumer.finishBuildIdxFut.onDone();

        slowdownRebuildIdxConsumer.startBuildIdxFut.get(getTestTimeout());
        slowdownRebuildIdxConsumer.finishBuildIdxFut.onDone();

        createIdxFut.get(getTestTimeout());

        assertFalse(idxRebFut.isDone());
        checkInitStatus(n, cacheName, true, 0);

        slowdownRebuildIdxConsumer.sleepTime.set(0);
        idxRebFut.get(getTestTimeout());

        checkCompletedStatus(n, cacheName);

        enableCheckpointsAsync(n, getTestIgniteInstanceName(), true).get(getTestTimeout());

        checkNoStatus(n, cacheName);
    }

    /**
     * Checks that building a new index and rebuilding indexes at the same time
     * does not break the {@link IndexBuildStatusHolder}.
     * In this case, rebuilding indexes is completed earlier.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testConcurrentBuildNewIndexAndRebuildIndexes1() throws Exception {
        String cacheName = DEFAULT_CACHE_NAME;

        IgniteEx n = prepareNodeToCreateNewIndex(cacheName, 100_000, true, cfg -> cfg.setBuildIndexThreadPoolSize(2));

        SlowdownBuildIndexConsumer slowdownRebuildIdxConsumer = addSlowdownRebuildIndexConsumer(n, cacheName, 10);
        assertTrue(forceRebuildIndexes(n, n.cachex(cacheName).context()).isEmpty());

        checkInitStatus(n, cacheName, true, 0);

        slowdownRebuildIdxConsumer.startBuildIdxFut.get(getTestTimeout());

        IgniteInternalFuture<?> idxRebFut = indexRebuildFuture(n, CU.cacheId(cacheName));
        assertNotNull(idxRebFut);

        String idxName = "IDX0";
        SlowdownBuildIndexConsumer slowdownIdxCreateConsumer = addSlowdownIdxCreateConsumer(n, idxName, 100);

        IgniteInternalFuture<List<List<?>>> createIdxFut = createIdxAsync(n.cache(cacheName), idxName);

        slowdownRebuildIdxConsumer.finishBuildIdxFut.onDone();
        slowdownIdxCreateConsumer.startBuildIdxFut.get(getTestTimeout());

        checkInitStatus(n, cacheName, true, 1);

        slowdownIdxCreateConsumer.finishBuildIdxFut.onDone();
        slowdownRebuildIdxConsumer.sleepTime.set(0);
        idxRebFut.get(getTestTimeout());

        checkInitStatus(n, cacheName, false, 1);

        slowdownIdxCreateConsumer.sleepTime.set(0);
        createIdxFut.get(getTestTimeout());

        checkCompletedStatus(n, cacheName);

        enableCheckpointsAsync(n, getTestIgniteInstanceName(), true).get(getTestTimeout());

        checkNoStatus(n, cacheName);
    }

    /**
     * Checks that if a checkpoint fails after building a new index and the
     * node restarts, then the indexes will be rebuilt.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testPartialCheckpointNewIndexRows() throws Exception {
        String cacheName = DEFAULT_CACHE_NAME;

        IgniteEx n = prepareNodeToCreateNewIndex(cacheName, 100_000, false);

        String idxName = "IDX0";
        SlowdownBuildIndexConsumer slowdownIdxCreateConsumer = addSlowdownIdxCreateConsumer(n, idxName, 10);

        IgniteInternalFuture<List<List<?>>> createIdxFut = createIdxAsync(n.cache(cacheName), idxName);

        slowdownIdxCreateConsumer.startBuildIdxFut.get(getTestTimeout());

        checkInitStatus(n, cacheName, false, 1);

        String reason = getTestIgniteInstanceName();
        IgniteInternalFuture<Void> awaitBeforeCpBeginFut = awaitBeforeCheckpointBeginAsync(n, reason);
        IgniteInternalFuture<Void> disableCpFut = enableCheckpointsAsync(n, reason, false);

        awaitBeforeCpBeginFut.get(getTestTimeout());
        slowdownIdxCreateConsumer.finishBuildIdxFut.onDone();

        disableCpFut.get(getTestTimeout());
        slowdownIdxCreateConsumer.sleepTime.set(0);

        createIdxFut.get(getTestTimeout());

        checkCompletedStatus(n, cacheName);

        stopGrid(0);

        IndexesRebuildTaskEx.prepareBeforeNodeStart();
        StopBuildIndexConsumer stopRebuildIdxConsumer = addStopRebuildIndexConsumer(n, cacheName);

        n = startGrid(0);
        stopRebuildIdxConsumer.startBuildIdxFut.get(getTestTimeout());

        IgniteInternalFuture<?> rebIdxFut = indexRebuildFuture(n, CU.cacheId(cacheName));
        assertNotNull(rebIdxFut);

        checkInitStatus(n, cacheName, true, 0);
        assertTrue(allIndexes(n).containsKey(new QueryIndexKey(cacheName, idxName)));

        stopRebuildIdxConsumer.finishBuildIdxFut.onDone();
        rebIdxFut.get(getTestTimeout());

        forceCheckpoint();

        checkNoStatus(n, cacheName);
        assertEquals(100_000, selectPersonByName(n.cache(cacheName)).size());
    }

    /**
     * Asynchronous creation of a new index for the cache of {@link Person}.
     * SQL: CREATE INDEX " + idxName + " ON Person(name)
     *
     * @param cache Cache.
     * @param idxName Index name.
     * @return Index creation future.
     */
    private IgniteInternalFuture<List<List<?>>> createIdxAsync(IgniteCache<Integer, Person> cache, String idxName) {
        return runAsync(() -> createIdx(cache, idxName));
    }

    /**
     * Enable checkpoints asynchronously.
     *
     * @param n Node.
     * @param reason Reason for checkpoint wakeup if it would be required.
     * @param enable Enable/disable.
     * @return Disable checkpoints future.
     */
    private IgniteInternalFuture<Void> enableCheckpointsAsync(IgniteEx n, String reason, boolean enable) {
        return runAsync(() -> enableCheckpoints(n, reason, enable));
    }

    /**
     * Waiting for a {@link CheckpointListener#beforeCheckpointBegin} asynchronously
     * for a checkpoint for a specific reason.
     *
     * @param n Node.
     * @param reason Checkpoint reason.
     * @return Future for waiting for the {@link CheckpointListener#beforeCheckpointBegin}.
     */
    private IgniteInternalFuture<Void> awaitBeforeCheckpointBeginAsync(IgniteEx n, String reason) {
        GridFutureAdapter<Void> fut = new GridFutureAdapter<>();

        dbMgr(n).addCheckpointListener(new CheckpointListener() {
            /** {@inheritDoc} */
            @Override public void onMarkCheckpointBegin(Context ctx) {
                // No-op.
            }

            /** {@inheritDoc} */
            @Override public void onCheckpointBegin(Context ctx) {
                // No-op.
            }

            /** {@inheritDoc} */
            @Override public void beforeCheckpointBegin(Context ctx) {
                if (reason.equals(ctx.progress().reason()))
                    fut.onDone();
            }
        });

        return fut;
    }

    /**
     * Getting {@code GridQueryProcessor#idxs}.
     *
     * @param n Node.
     * @return All indexes.
     */
    private Map<QueryIndexKey, QueryIndexDescriptorImpl> allIndexes(IgniteEx n) {
        return getFieldValue(n.context().query(), "idxs");
    }

    /**
     * Selection of all {@link Person} by name.
     * SQL: SELECT * FROM Person where name LIKE 'name_%';
     *
     * @param cache Cache.
     * @return List containing all query results.
     */
    private List<List<?>> selectPersonByName(IgniteCache<Integer, Person> cache) {
        return cache.query(new SqlFieldsQuery("SELECT * FROM Person where name LIKE 'name_%';")).getAll();
    }

    /**
     * Checking status.
     *
     * @param status Cache index build status.
     * @param expStatus Expected status.
     * @param expPersistent Expected persistence flag.
     * @param expRebuild Expected rebuild flag.
     * @param expNewIdx Expected count of new indexes being built.
     */
    private void checkStatus(
        IndexBuildStatusHolder status,
        Status expStatus,
        boolean expPersistent,
        boolean expRebuild,
        int expNewIdx
    ) {
        assertEquals(expStatus, status.status());
        assertEquals(expPersistent, status.persistent());
        assertEquals(expRebuild, status.rebuild());
        assertEquals(expNewIdx, status.buildNewIndexes());
    }

    /** */
    private IgniteEx prepareNodeToCreateNewIndex(String cacheName, int cnt, boolean disableCp) throws Exception {
        return prepareNodeToCreateNewIndex(cacheName, cnt, disableCp, null);
    }

    /**
     * Creating a node and filling the cache.
     *
     * @param cacheName Cache name.
     * @param cnt Entry count.
     * @param disableCp Disable checkpoint.
     * @param cfgC Configuration mutator.
     * @return New node.
     * @throws Exception If failed.
     */
    private IgniteEx prepareNodeToCreateNewIndex(
        String cacheName,
        int cnt,
        boolean disableCp,
        Consumer<IgniteConfiguration> cfgC
    ) throws Exception {
        IndexesRebuildTaskEx.prepareBeforeNodeStart();

        IgniteEx n;

        if (cfgC == null)
            n = startGrid(0);
        else {
            n = startGrid(0, cfgC);

            n.cluster().state(ACTIVE);
        }

        populate(n.cache(cacheName), cnt);

        if (disableCp)
            enableCheckpointsAsync(n, getTestIgniteInstanceName(), false).get(getTestTimeout());

        return n;
    }

    /**
     * Checking {@link Status#INIT} status.
     *
     * @param n Node.
     * @param cacheName Cache name.
     * @param expRebuild Expected rebuild flag.
     * @param expNewIdx Expected count of new indexes being built.
     * @throws Exception If failed.
     */
    private void checkInitStatus(IgniteEx n, String cacheName, boolean expRebuild, int expNewIdx) throws Exception {
        checkStatus(statuses(n).get(cacheName), INIT, true, expRebuild, expNewIdx);
        assertNotNull(metaStorageOperation(n, metaStorage -> metaStorage.read(KEY_PREFIX + cacheName)));
        assertEquals(!expRebuild, indexBuildStatusStorage(n).rebuildCompleted(cacheName));
    }

    /**
     * Checking {@link Status#COMPLETE} status.
     *
     * @param n Node.
     * @param cacheName Cache name.
     * @throws Exception If failed.
     */
    private void checkCompletedStatus(IgniteEx n, String cacheName) throws Exception {
        checkStatus(statuses(n).get(cacheName), COMPLETE, true, false, 0);
        assertNotNull(metaStorageOperation(n, metaStorage -> metaStorage.read(KEY_PREFIX + cacheName)));
        assertTrue(indexBuildStatusStorage(n).rebuildCompleted(cacheName));
    }

    /**
     * Checking for no status.
     *
     * @param n Node.
     * @param cacheName Cache name.
     * @throws Exception If failed.
     */
    private void checkNoStatus(IgniteEx n, String cacheName) throws Exception {
        assertNull(statuses(n).get(cacheName));
        assertNull(metaStorageOperation(n, metaStorage -> metaStorage.read(KEY_PREFIX + cacheName)));
        assertTrue(indexBuildStatusStorage(n).rebuildCompleted(cacheName));
    }

    /** */
    private <K, V> CacheConfiguration<K, V> singlePartitionCacheConfiguration(String cacheName, @Nullable String grpName) {
        CacheConfiguration<K, V> cfg = cacheCfg(cacheName, grpName);

        return cfg.setAffinity(new RendezvousAffinityFunction(false, 1));
    }

    /** */
    private IgniteInternalFuture<?> createTestIndex(IgniteEx n, String cacheName) {
        return n.context().query().dynamicIndexCreate(cacheName, cacheName, "PERSON", new QueryIndex("NAME").setName("IDX_0"), false, 0);
    }

    /** */
    private IgniteInternalFuture<?> startBlockedIndexBuild(IgniteEx n, String cacheName) throws Exception {
        IgniteInternalFuture<?> idxFut = createTestIndex(n, cacheName);

        assertTrue(BlockingIndexDescriptorFactory.idxBuildBlockedLatch.await(10_000, TimeUnit.MILLISECONDS));

        return idxFut;
    }

    /** */
    private static boolean isIndexRegistered(IgniteEx n, String cacheName, String idxName) {
        return n.context().indexProcessor().indexes(cacheName).stream().anyMatch(idx -> idxName.equalsIgnoreCase(idx.name()));
    }

    /** */
    private static class BlockingIndexDescriptorFactory extends SortedIndexDescriptorFactory {
        /** */
        private static CountDownLatch idxBuildBlockedLatch;

        /** */
        private BlockingIndexDescriptorFactory(IgniteLogger log) {
            super(log);

            idxBuildBlockedLatch = new CountDownLatch(1);
        }

        /** {@inheritDoc} */
        @Override public IndexDescriptor create(
            GridKernalContext ctx,
            GridQueryIndexDescriptor idxDesc,
            TableDescriptor tbl,
            @Nullable SchemaIndexCacheVisitor cacheVisitor
        ) {
            if (cacheVisitor == null || idxBuildBlockedLatch.getCount() == 0)
                return super.create(ctx, idxDesc, tbl, cacheVisitor);

            IndexRebuildCancelToken cancelTok = getFieldValue(cacheVisitor, "cancelTok");

            return super.create(ctx, idxDesc, tbl, clo -> {
                idxBuildBlockedLatch.countDown();

                try {
                    waitForCondition(() -> cancelTok.cancelException() != null, 30_000);
                }
                catch (IgniteInterruptedCheckedException e) {
                    throw new IgniteException(e);
                }

                cacheVisitor.visit(clo);
            });
        }
    }
}

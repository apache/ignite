/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ignite.internal.processors.cache.persistence.snapshot;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import javax.cache.expiry.CreatedExpiryPolicy;
import javax.cache.expiry.Duration;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteDataStreamer;
import org.apache.ignite.IgniteException;
import org.apache.ignite.IgniteIllegalStateException;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cluster.BaselineNode;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.compute.ComputeJobResult;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.GridTopic;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.internal.NodeStoppingException;
import org.apache.ignite.internal.binary.BinaryContext;
import org.apache.ignite.internal.binary.BinaryUtils;
import org.apache.ignite.internal.cluster.ClusterTopologyCheckedException;
import org.apache.ignite.internal.management.api.NoArg;
import org.apache.ignite.internal.management.cache.CacheFilterEnum;
import org.apache.ignite.internal.management.cache.CacheIdleVerifyCommandArg;
import org.apache.ignite.internal.management.cache.IdleVerifyResult;
import org.apache.ignite.internal.management.cache.PartitionKey;
import org.apache.ignite.internal.management.cache.VerifyBackupPartitionsTask;
import org.apache.ignite.internal.management.snapshot.SnapshotStatusTask;
import org.apache.ignite.internal.management.snapshot.SnapshotStatusTask.SnapshotOperationStatus;
import org.apache.ignite.internal.managers.communication.GridMessageListener;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.cache.CacheGroupContext;
import org.apache.ignite.internal.processors.cache.CacheObject;
import org.apache.ignite.internal.processors.cache.GridCacheAdapter;
import org.apache.ignite.internal.processors.cache.GridCacheEntryEx;
import org.apache.ignite.internal.processors.cache.GridCacheSharedContext;
import org.apache.ignite.internal.processors.cache.binary.CacheObjectBinaryProcessorImpl;
import org.apache.ignite.internal.processors.cache.persistence.CacheDataRow;
import org.apache.ignite.internal.processors.cache.persistence.GridCacheDatabaseSharedManager;
import org.apache.ignite.internal.processors.cache.persistence.checkpoint.CheckpointListener;
import org.apache.ignite.internal.processors.cache.persistence.file.FilePageStore;
import org.apache.ignite.internal.processors.cache.persistence.file.FilePageStoreManager;
import org.apache.ignite.internal.processors.cache.persistence.filename.SnapshotFileTree;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.PageIO;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.PagePartitionMetaIO;
import org.apache.ignite.internal.processors.cache.persistence.wal.crc.IgniteDataIntegrityViolationException;
import org.apache.ignite.internal.processors.cache.verify.PartitionHashRecord;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.processors.compress.CompressionProcessor;
import org.apache.ignite.internal.util.GridUnsafe;
import org.apache.ignite.internal.util.distributed.DistributedProcess;
import org.apache.ignite.internal.util.distributed.FullMessage;
import org.apache.ignite.internal.util.distributed.SingleNodeMessage;
import org.apache.ignite.internal.util.future.IgniteFutureImpl;
import org.apache.ignite.internal.util.lang.GridIterator;
import org.apache.ignite.internal.util.typedef.F;
import org.apache.ignite.internal.util.typedef.G;
import org.apache.ignite.internal.util.typedef.X;
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.internal.visor.VisorTaskArgument;
import org.apache.ignite.lang.IgniteFuture;
import org.apache.ignite.metric.MetricRegistry;
import org.apache.ignite.spi.metric.BooleanMetric;
import org.apache.ignite.spi.metric.IntMetric;
import org.apache.ignite.spi.metric.LongMetric;
import org.apache.ignite.testframework.ListeningTestLogger;
import org.jetbrains.annotations.Nullable;
import org.junit.Before;
import org.junit.Test;
import org.junit.runners.Parameterized;

import static org.apache.ignite.cluster.ClusterState.ACTIVE;
import static org.apache.ignite.configuration.IgniteConfiguration.DFLT_SNAPSHOT_THREAD_POOL_SIZE;
import static org.apache.ignite.internal.TestRecordingCommunicationSpi.spi;
import static org.apache.ignite.internal.management.snapshot.SnapshotStatusTask.SnapshotOperation.CHECK;
import static org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion.NONE;
import static org.apache.ignite.internal.processors.cache.GridCacheUtils.TTL_ETERNAL;
import static org.apache.ignite.internal.processors.cache.persistence.partstate.GroupPartitionId.getTypeByPartId;
import static org.apache.ignite.internal.processors.cache.persistence.snapshot.SnapshotCheckProcess.SNAPSHOT_CHECK_METRIC;
import static org.apache.ignite.internal.processors.dr.GridDrType.DR_NONE;
import static org.apache.ignite.internal.processors.metric.impl.MetricUtils.metricName;
import static org.apache.ignite.internal.util.distributed.DistributedProcess.DistributedProcessType.CHECK_SNAPSHOT_METAS;
import static org.apache.ignite.internal.util.distributed.DistributedProcess.DistributedProcessType.CHECK_SNAPSHOT_PARTS;
import static org.apache.ignite.internal.util.distributed.DistributedProcess.DistributedProcessType.RESTORE_CACHE_GROUP_SNAPSHOT_START;
import static org.apache.ignite.testframework.GridTestUtils.assertContains;
import static org.apache.ignite.testframework.GridTestUtils.assertNotContains;
import static org.apache.ignite.testframework.GridTestUtils.assertThrowsAnyCause;
import static org.apache.ignite.testframework.GridTestUtils.cartesianProduct;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;
import static org.apache.ignite.testframework.GridTestUtils.waitForNextClockTick;
import static org.junit.Assume.assumeFalse;
import static org.junit.Assume.assumeTrue;

/**
 * Cluster-wide snapshot check procedure tests.
 */
public class IgniteClusterSnapshotCheckTest extends AbstractSnapshotSelfTest {
    /** The default cache partitions number. */
    protected static final int CACHE_PARTS_CNT = 32;

    /** Map of intermediate compute task results collected prior performing reduce operation on them. */
    private final Map<Class<?>, Map<PartitionKey, List<PartitionHashRecord>>> jobResults = new ConcurrentHashMap<>();

    /** Partition id used for tests. */
    private static final int PART_ID = 0;

    /** Optional cache name to be created on demand. */
    private static final String OPTIONAL_CACHE_NAME = "CacheName";

    /** */
    private ListeningTestLogger listeningLog;

    /** */
    @Parameterized.Parameter(2)
    public int snpThrdPoolSz;

    /** Parameters. */
    @Parameterized.Parameters(name = "encryption={0}, onlyPrimary={1}, snpThrdPoolSz={2}")
    public static Collection<Object[]> params() {
        return cartesianProduct(
            encryptionParameters(),
            F.asList(false, true),
            F.asList(DFLT_SNAPSHOT_THREAD_POOL_SIZE, 1)
        );
    }

    /** Cleanup data of task execution results if need. */
    @Before
    public void beforeCheck() {
        jobResults.clear();
    }

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName).setSnapshotThreadPoolSize(snpThrdPoolSz);

        if (listeningLog != null)
            cfg.setGridLogger(listeningLog);

        return cfg;
    }

    /** {@inheritDoc} */
    @Override protected <K, V> CacheConfiguration<K, V> txCacheConfig(CacheConfiguration<K, V> ccfg) {
        return super.txCacheConfig(ccfg).setAffinity(new RendezvousAffinityFunction(false, CACHE_PARTS_CNT));
    }

    /** Tests snapshot check statuses are sorted by start time and then by snapshot name. */
    @Test
    public void testSnapshotCheckStatusesOrder() throws Exception {
        IgniteEx ignite = startGridsWithCache(3, dfltCacheCfg, CACHE_KEYS_RANGE);

        List<String> snapshotNames = List.of("a_snapshot", "b_snapshot", "c_snapshot");

        for (String snapshotName : snapshotNames)
            snp(ignite).createSnapshot(snapshotName).get(getTestTimeout());

        for (int i = 0; i < 3; i++) {
            spi(grid(i)).blockMessages((node, msg) -> msg instanceof SingleNodeMessage<?> snm &&
                snm.type() == CHECK_SNAPSHOT_METAS.ordinal());
        }

        List<IgniteInternalFuture<SnapshotPartitionsVerifyResult>> checkFuts = new ArrayList<>();

        Collection<UUID> nodes = ignite.cluster().nodes().stream().map(ClusterNode::id).toList();

        VisorTaskArgument<NoArg> arg = new VisorTaskArgument<>(nodes, new NoArg(), false);

        try {
            for (int i = 0; i < snapshotNames.size(); i++)
                checkFuts.add(snp(ignite).checkSnapshot(snapshotNames.get(i), null));

            AtomicReference<Collection<SnapshotOperationStatus>> resultsHldr = new AtomicReference<>();

            assertTrue(waitForCondition(() -> {
                try {
                    resultsHldr.set((Collection<SnapshotOperationStatus>)ignite.compute()
                        .execute(SnapshotStatusTask.class, arg).result());

                    return resultsHldr.get().size() == snapshotNames.size()
                        && resultsHldr.get().stream().allMatch(s -> s.operation() == CHECK);
                }
                catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }, getTestTimeout()));

            SnapshotOperationStatus prev = null;

            for (SnapshotOperationStatus status : resultsHldr.get()) {
                if (prev != null) {
                    assertTrue(prev.startTime() >= status.startTime());

                    if (prev.startTime() == status.startTime())
                        assertTrue(prev.name().compareTo(status.name()) <= 0);
                }

                prev = status;
            }
        }
        finally {
            for (int i = 0; i < 3; i++)
                spi(grid(i)).stopBlock();

            for (IgniteInternalFuture<SnapshotPartitionsVerifyResult> checkFut : checkFuts)
                checkFut.get(getTestTimeout());
        }
    }

    /** @throws Exception If fails. */
    @Test
    public void testClusterSnapshotCheck() throws Exception {
        IgniteEx ignite = startGridsWithCache(3, dfltCacheCfg, CACHE_KEYS_RANGE);

        startClientGrid();

        createAndCheckSnapshot(ignite, SNAPSHOT_NAME);

        IdleVerifyResult res = snp(ignite).checkSnapshot(SNAPSHOT_NAME, null).get().idleVerifyResult();

        StringBuilder b = new StringBuilder();
        res.print(b::append, true);

        assertTrue(F.isEmpty(res.exceptions()));
        assertPartitionsSame(res);
        assertContains(log, b.toString(), "The check procedure has finished, no conflicts have been found");
    }

    /** @throws Exception If fails. */
    @Test
    public void testClusterSnapshotCheckMissedPart() throws Exception {
        IgniteEx ignite = startGridsWithCache(3, dfltCacheCfg, CACHE_KEYS_RANGE);

        createAndCheckSnapshot(ignite, SNAPSHOT_NAME);

        File part0 = snapshotFileTree(ignite, SNAPSHOT_NAME).partitionFile(dfltCacheCfg, 0);

        assertNotNull(part0);
        assertTrue(part0.toString(), part0.exists());
        assertTrue(part0.delete());

        IdleVerifyResult res = snp(ignite).checkSnapshot(SNAPSHOT_NAME, null).get().idleVerifyResult();

        StringBuilder b = new StringBuilder();
        res.print(b::append, true);

        assertFalse(F.isEmpty(res.exceptions()));
        assertContains(log, b.toString(), "Snapshot data doesn't contain required cache group partition");
    }

    /** @throws Exception If fails. */
    @Test
    public void testClusterSnapshotCheckMissedGroup() throws Exception {
        IgniteEx ignite = startGridsWithCache(3, dfltCacheCfg, CACHE_KEYS_RANGE);

        createAndCheckSnapshot(ignite, SNAPSHOT_NAME);

        File dir = snapshotFileTree(ignite, SNAPSHOT_NAME).defaultCacheStorage(dfltCacheCfg);

        assertTrue(dir.toString(), dir.exists());
        assertTrue(U.delete(dir));

        IdleVerifyResult res = snp(ignite).checkSnapshot(SNAPSHOT_NAME, null).get().idleVerifyResult();

        StringBuilder b = new StringBuilder();
        res.print(b::append, true);

        assertFalse(F.isEmpty(res.exceptions()));
        assertContains(log, b.toString(), "Snapshot data doesn't contain required cache group");
    }

    /** @throws Exception If fails. */
    @Test
    public void testClusterSnapshotCheckMissedMeta() throws Exception {
        IgniteEx ignite = startGridsWithCache(3, dfltCacheCfg, CACHE_KEYS_RANGE);

        createAndCheckSnapshot(ignite, SNAPSHOT_NAME);

        File smf = snapshotFileTree(ignite, SNAPSHOT_NAME).meta();

        assertNotNull(smf);
        assertTrue(smf.toString(), smf.exists());
        assertTrue(U.delete(smf));

        assertThrowsAnyCause(
            log,
            () -> snp(ignite).checkSnapshot(SNAPSHOT_NAME, null).get().idleVerifyResult(),
            IgniteException.class,
            "No snapshot metadatas found for the baseline nodes with consistent ids: "
        );
    }

    /** @throws Exception If fails. */
    @Test
    public void testClusterSnapshotCheckWithNodeFilter() throws Exception {
        IgniteEx ig0 = startGridsWithoutCache(3);

        for (int i = 0; i < CACHE_KEYS_RANGE; i++) {
            ig0.getOrCreateCache(txCacheConfig(new CacheConfiguration<Integer, Integer>(DEFAULT_CACHE_NAME))
                .setNodeFilter(node -> node.consistentId().toString().endsWith("0"))).put(i, i);
        }

        createAndCheckSnapshot(ig0, SNAPSHOT_NAME);

        IdleVerifyResult res = snp(ig0).checkSnapshot(SNAPSHOT_NAME, null).get().idleVerifyResult();

        StringBuilder b = new StringBuilder();
        res.print(b::append, true);

        assertTrue(F.isEmpty(res.exceptions()));
        assertPartitionsSame(res);
        assertContains(log, b.toString(), "The check procedure has finished, no conflicts have been found");
    }

    /** @throws Exception If fails. */
    @Test
    public void testClusterSnapshotCheckPartitionCounters() throws Exception {
        assumeFalse("One copy of partiton created in only primary mode", onlyPrimary);

        IgniteEx ignite = startGridsWithCache(3, dfltCacheCfg.
            setAffinity(new RendezvousAffinityFunction(false, 1)),
            CACHE_KEYS_RANGE);

        createAndCheckSnapshot(ignite, SNAPSHOT_NAME);

        File part0 = snapshotFileTree(ignite, SNAPSHOT_NAME).partitionFile(dfltCacheCfg, PART_ID);

        assertNotNull(part0);
        assertTrue(part0.toString(), part0.exists());

        int grpId = CU.cacheId(dfltCacheCfg.getName());

        try (FilePageStore pageStore = (FilePageStore)((FilePageStoreManager)ignite.context().cache().context().pageStore())
            .getPageStoreFactory(grpId, ignite.context().cache().isEncrypted(grpId))
            .createPageStore(getTypeByPartId(PART_ID),
                part0::toPath,
                val -> {
                })
        ) {
            ByteBuffer buff = ByteBuffer.allocateDirect(ignite.configuration().getDataStorageConfiguration().getPageSize())
                .order(ByteOrder.nativeOrder());

            buff.clear();
            pageStore.read(0, buff, false);

            long pageAddr = GridUnsafe.bufferAddress(buff);

            boolean shouldCompress = false;
            if (PageIO.getCompressionType(pageAddr) != CompressionProcessor.UNCOMPRESSED_PAGE) {
                shouldCompress = true;

                ignite.context().compress().decompressPage(buff, pageStore.getPageSize());
            }

            PagePartitionMetaIO io = PageIO.getPageIO(buff);

            io.setUpdateCounter(pageAddr, CACHE_KEYS_RANGE * 2);

            if (shouldCompress) {
                CacheGroupContext grpCtx = ignite.context().cache().cacheGroup(grpId);

                assertNotNull("Group context for grpId:" + grpId, grpCtx);

                ByteBuffer compressedPageBuf = grpCtx.compressionHandler().compressPage(buff, pageStore);

                if (compressedPageBuf != buff) {
                    buff = compressedPageBuf;

                    PageIO.setCrc(buff, 0);
                }
            }
            else
                buff.flip();

            pageStore.beginRecover();
            pageStore.write(PageIO.getPageId(buff), buff, 0, true);
            pageStore.finishRecover();
        }

        IdleVerifyResult res = snp(ignite).checkSnapshot(SNAPSHOT_NAME, null).get().idleVerifyResult();

        StringBuilder b = new StringBuilder();
        res.print(b::append, true);

        assertTrue(F.isEmpty(res.exceptions()));
        assertContains(log, b.toString(),
            "The check procedure has failed, conflict partitions has been found: [counterConflicts=1, hashConflicts=0]");
    }

    /** @throws Exception If fails. */
    @Test
    public void testClusterSnapshotCheckOtherCluster() throws Exception {
        IgniteEx ig0 = startGridsWithCache(3, dfltCacheCfg.
                setAffinity(new RendezvousAffinityFunction(false, 1)),
            CACHE_KEYS_RANGE);

        createAndCheckSnapshot(ig0, SNAPSHOT_NAME);

        stopAllGrids();

        // Cleanup persistence directory except created snapshots.
        Arrays.stream(new File(U.defaultWorkDirectory()).listFiles())
            .filter(f -> !f.equals(sharedFileTree().snapshotsRoot()))
            .forEach(U::delete);

        Set<UUID> assigns = Collections.newSetFromMap(new ConcurrentHashMap<>());

        for (int i = 4; i < 7; i++) {
            IgniteEx grid = startGrid(optimize(getConfiguration(getTestIgniteInstanceName(i)).setCacheConfiguration()));

            if (!U.isLocalNodeCoordinator(grid.context().discovery()))
                continue;

            grid.context().io().addMessageListener(GridTopic.TOPIC_DISTRIBUTED_PROCESS, new GridMessageListener() {
                @Override public void onMessage(UUID nodeId, Object msg, byte plc) {
                    if (msg instanceof SingleNodeMessage) {
                        SingleNodeMessage<?> msg0 = (SingleNodeMessage<?>)msg;

                        if (msg0.type() == CHECK_SNAPSHOT_PARTS.ordinal())
                            assigns.add(nodeId);
                    }
                }
            });
        }

        IgniteEx ignite = grid(4);
        ignite.cluster().baselineAutoAdjustEnabled(false);
        ignite.cluster().state(ACTIVE);

        IdleVerifyResult res = snp(ignite).checkSnapshot(SNAPSHOT_NAME, null).get().idleVerifyResult();

        StringBuilder b = new StringBuilder();
        res.print(b::append, true);

        // GridJobExecuteRequest is not send to the local node.
        assertTrue("Number of distributed process single messages must be equal to the cluster size: "
            + assigns + ", count: " + assigns.size(), waitForCondition(() -> assigns.size() == 2, 5_000L));

        assertTrue(F.isEmpty(res.exceptions()));
        assertPartitionsSame(res);
        assertContains(log, b.toString(), "The check procedure has finished, no conflicts have been found");
    }

    /** @throws Exception If fails. */
    @Test
    public void testClusterSnapshotCheckCRCFail() throws Exception {
        IgniteEx ignite = startGridsWithCache(3, dfltCacheCfg.
                setAffinity(new RendezvousAffinityFunction(false, 1)), CACHE_KEYS_RANGE);

        createAndCheckSnapshot(ignite, SNAPSHOT_NAME);

        corruptPartitionFile(ignite, SNAPSHOT_NAME, dfltCacheCfg, PART_ID);

        IdleVerifyResult res = snp(ignite).checkSnapshot(SNAPSHOT_NAME, null, null, false, -1, false).get().idleVerifyResult();

        assertEquals("Check must be disabled", 0, res.exceptions().size());

        res = snp(ignite).checkSnapshot(SNAPSHOT_NAME, null, null, false, -1, true).get().idleVerifyResult();

        StringBuilder b = new StringBuilder();
        res.print(b::append, true);

        assertEquals(1, res.exceptions().size());
        assertContains(log, b.toString(), "The check procedure failed on 1 node.");

        Exception ex = res.exceptions().values().iterator().next();
        assertTrue(X.hasCause(ex, IgniteDataIntegrityViolationException.class));
    }

    /** @throws Exception If fails. */
    @Test
    public void testClusterSnapshotCheckFailsOnPartitionDataDiffers() throws Exception {
        assumeFalse("One copy of partiton created in only primary mode", onlyPrimary);

        CacheConfiguration<Integer, Value> ccfg = txCacheConfig(new CacheConfiguration<Integer, Value>(DEFAULT_CACHE_NAME))
            .setAffinity(new RendezvousAffinityFunction(false, 1));

        IgniteEx ignite = startGridsWithoutCache(2);

        ignite.getOrCreateCache(ccfg).put(1, new Value(new byte[2000]));

        forceCheckpoint(ignite);

        GridCacheSharedContext<?, ?> cctx = ignite.context().cache().context();
        GridCacheDatabaseSharedManager db = (GridCacheDatabaseSharedManager)cctx.database();

        BinaryContext binCtx = ((CacheObjectBinaryProcessorImpl)ignite.context().cacheObjects()).binaryContext();

        GridCacheAdapter<?, ?> cache = ignite.context().cache().internalCache(dfltCacheCfg.getName());
        long partCtr = cache.context().topology().localPartition(PART_ID, NONE, false)
            .dataStore()
            .updateCounter();
        AtomicBoolean done = new AtomicBoolean();

        db.addCheckpointListener(new CheckpointListener() {
            @Override public void onMarkCheckpointBegin(Context ctx) throws IgniteCheckedException {
                // Change the cache value only at on of the cluster node to get hash conflict when the check command ends.
                if (!done.compareAndSet(false, true))
                    return;

                GridIterator<CacheDataRow> it = cache.context().offheap().partitionIterator(PART_ID);

                assertTrue(it.hasNext());

                CacheDataRow row0 = it.nextX();

                AffinityTopologyVersion topVer = cctx.exchange().readyAffinityVersion();
                GridCacheEntryEx cached = cache.entryEx(row0.key(), topVer);

                byte[] bytes = new byte[2000];
                new Random().nextBytes(bytes);

                try {
                    BinaryObject newVal =
                        BinaryUtils.binariesFactory.binaryObject(binCtx, binCtx.marshaller().marshal(new Value(bytes)), 0);

                    boolean success = cached.initialValue(
                        (CacheObject)newVal,
                        new GridCacheVersion(row0.version().topologyVersion(),
                            row0.version().nodeOrder(),
                            row0.version().order() + 1),
                        TTL_ETERNAL,
                        row0.expireTime(),
                        true,
                        topVer,
                        DR_NONE,
                        false,
                        false,
                        null);

                    assertTrue(success);

                    long newPartCtr = cache.context().topology().localPartition(PART_ID, NONE, false)
                        .dataStore()
                        .updateCounter();

                    assertEquals(newPartCtr, partCtr);
                }
                catch (Exception e) {
                    throw new IgniteCheckedException(e);
                }
            }

            @Override public void onCheckpointBegin(Context ctx) throws IgniteCheckedException {

            }

            @Override public void beforeCheckpointBegin(Context ctx) throws IgniteCheckedException {

            }
        });

        db.waitForCheckpoint("test-checkpoint");

        createAndCheckSnapshot(ignite, SNAPSHOT_NAME);

        File part0 = snapshotFileTree(ignite, SNAPSHOT_NAME).partitionFile(ccfg, PART_ID);

        assertNotNull(part0);
        assertTrue(part0.toString(), part0.exists());

        IdleVerifyResult res = snp(ignite).checkSnapshot(SNAPSHOT_NAME, null).get().idleVerifyResult();

        StringBuilder b = new StringBuilder();
        res.print(b::append, true);

        assertTrue(F.isEmpty(res.exceptions()));
        assertContains(log, b.toString(),
            "The check procedure has failed, conflict partitions has been found: [counterConflicts=0, hashConflicts=1]");
    }

    /** @throws Exception If fails. */
    @Test
    public void testClusterSnapshotCheckHashesSameAsIdleVerifyHashes() throws Exception {
        Random rnd = new Random();
        CacheConfiguration<Integer, Value> ccfg = txCacheConfig(new CacheConfiguration<>(DEFAULT_CACHE_NAME));

        IgniteEx ignite = startGridsWithCache(1, CACHE_KEYS_RANGE, k -> new Value(new byte[rnd.nextInt(32768)]), ccfg);

        createAndCheckSnapshot(ignite, SNAPSHOT_NAME);

        CacheIdleVerifyCommandArg arg = new CacheIdleVerifyCommandArg();

        arg.caches(new String[] {ccfg.getName()});
        arg.skipZeros(false);
        arg.cacheFilter(CacheFilterEnum.USER);
        arg.checkCrc(true);

        IdleVerifyResult idleVerifyRes = ignite.compute().execute(new TestVisorBackupPartitionsTask(), arg);

        IdleVerifyResult snpVerifyRes = snp(ignite).checkSnapshot(SNAPSHOT_NAME, null).get().idleVerifyResult();

        Map<PartitionKey, List<PartitionHashRecord>> idleVerifyHashes = jobResults.get(TestVisorBackupPartitionsTask.class);
        Map<PartitionKey, List<PartitionHashRecord>> snpCheckHashes = jobResults.get(TestVisorBackupPartitionsTask.class);

        assertFalse(F.isEmpty(idleVerifyHashes));
        assertFalse(F.isEmpty(snpCheckHashes));

        assertEquals(idleVerifyHashes, snpCheckHashes);
        assertEquals(idleVerifyRes, snpVerifyRes);
    }

    /** @throws Exception If fails. */
    @Test
    public void testClusterSnapshotCheckWithTwoCachesCheckNullInput() throws Exception {
        SnapshotPartitionsVerifyResult res = checkSnapshotWithTwoCachesWhenOneIsCorrupted(null);

        StringBuilder b = new StringBuilder();
        res.idleVerifyResult().print(b::append, true);

        assertFalse(F.isEmpty(res.exceptions()));
        assertNotNull(res.metas());
        assertContains(log, b.toString(), "The check procedure failed on 1 node.");
        assertContains(log, b.toString(), "Failed to read page (CRC validation failed)");
    }

    /** @throws Exception If fails. */
    @Test
    public void testClusterSnapshotCheckWithTwoCachesCheckNotCorrupted() throws Exception {
        SnapshotPartitionsVerifyResult res = checkSnapshotWithTwoCachesWhenOneIsCorrupted(Collections.singletonList(
            OPTIONAL_CACHE_NAME));

        StringBuilder b = new StringBuilder();
        res.idleVerifyResult().print(b::append, true);

        assertTrue(F.isEmpty(res.exceptions()));
        assertNotNull(res.metas());
        assertContains(log, b.toString(), "The check procedure has finished, no conflicts have been found");
        assertNotContains(log, b.toString(), "Failed to read page (CRC validation failed)");
    }

    /** */
    @Test
    public void testSnapshotCheckMetricsEntireTopology() throws Exception {
        doTestSnapshotMetricsAllRuns(true, false);
    }

    /** */
    @Test
    public void testSnapshotCheckMetricsLesserTopology() throws Exception {
        doTestSnapshotMetricsAllRuns(false, false);
    }

    /** */
    @Test
    public void testIncrementalSnapshotCheckMetrics() throws Exception {
        assumeFalse(encryption);

        doTestSnapshotMetricsAllRuns(true, true);
    }

    /** */
    private void doTestSnapshotMetricsAllRuns(boolean entireTop, boolean incremental) throws Exception {
        assert entireTop || !incremental : "Incremental snapshot supports only entire topology";

        listeningLog = new ListeningTestLogger(log);

        prepareGridsAndSnapshot(3, 2, 1, false);

        if (incremental) {
            try (IgniteDataStreamer<Integer, Integer> ds = grid(0).dataStreamer(DEFAULT_CACHE_NAME)) {
                for (int i = 0; i < 100; ++i)
                    ds.addData(i, i);
            }

            grid(1).snapshot().createIncrementalSnapshot(SNAPSHOT_NAME).get();
        }

        grid(1).destroyCache(DEFAULT_CACHE_NAME);

        awaitPartitionMapExchange();

        if (!entireTop)
            stopGrid(0);

        // From a baseline, non-baseline and client (0,1 - servers, 2 - baseline, 3 - client).
        for (int initiator : F.asList(1, 2, 3)) {
            // Check partitions hashes.
            for (boolean fullCheck : F.asList(true, false)) {
                // Invoke all the snapshot handlers.
                for (boolean allHandlers : F.asList(false, true)) {
                    // Restore snapshot instead of just checking.
                    for (boolean restore : F.asList(false, true)) {
                        // The all-handlers-task currently fails on client because it has no snapshot handlers. Thus,
                        // a 'handlers mismatch configuration' error occures.
                        // Also, snapshot restoration isn't allowed from clients.
                        if (initiator > 2 && (allHandlers || restore))
                            continue;
                        // On the restoration, all the snapshot checking handlers are always invoked for a non-incremental snapshot.
                        // Incremental snapshot doesn't support snapshot handlers and do not check partitions.
                        if (restore && !allHandlers || incremental && (allHandlers || fullCheck))
                            continue;

                        if (log.isInfoEnabled()) {
                            log.info("Testing snapshot metrics with the parameters: entireTop=" + entireTop
                                + "initiator=" + initiator + ", fullCheck=" + fullCheck + ", allHandlers=" + allHandlers
                                + ", restore=" + restore + ", incremental=" + incremental);
                        }

                        if (entireTop)
                            doTestSnapshotCheckMetricsCertainRun(initiator, incremental, fullCheck, allHandlers, restore);
                        else
                            doTestSnapshotCheckMetricsCertainRun(initiator, incremental, fullCheck, allHandlers, restore, 0);

                        if (restore) {
                            grid(1).destroyCache(DEFAULT_CACHE_NAME);

                            awaitPartitionMapExchange();
                        }
                    }
                }
            }
        }
    }

    /** */
    private void doTestSnapshotCheckMetricsCertainRun(
        int initiator,
        boolean incremental,
        boolean fullCheck,
        boolean allHandlers,
        boolean restore,
        int... stoppedNodes
    ) throws Exception {
        assert !restore || allHandlers;
        assert !incremental || (!allHandlers && stoppedNodes.length == 0 && !fullCheck);

        Set<Integer> stoppedNodes0 = Collections.emptySet();
        int coordId = 0;

        if (stoppedNodes.length > 0) {
            stoppedNodes0 = IntStream.of(stoppedNodes).boxed().collect(Collectors.toSet());

            for (int i = 0; i < G.allGrids().size(); ++i) {
                if (stoppedNodes0.contains(i))
                    continue;

                coordId = i;

                break;
            }
        }

        assert U.isLocalNodeCoordinator(grid(coordId).context().discovery());

        Set<Object> baseline = grid(coordId).cluster().currentBaselineTopology().stream().map(BaselineNode::consistentId)
            .collect(Collectors.toSet());

        IgniteInternalFuture<SnapshotPartitionsVerifyResult> fut1 = null;
        IgniteFuture<?> fut2 = null;

        try {
            discoSpi(grid(coordId)).block(msg -> msg instanceof FullMessage
                && ((FullMessage<?>)msg).type() == CHECK_SNAPSHOT_METAS.ordinal());

            long mills = U.currentTimeMillis();

            if (restore) {
                fut2 = snp(grid(initiator)).restoreSnapshot(SNAPSHOT_NAME, null, null, incremental ? 1 : 0,
                    fullCheck);

                assertTrue(!fut2.isDone());
            }
            else {
                fut1 = snp(grid(initiator)).checkSnapshot(SNAPSHOT_NAME, null, null, allHandlers, incremental ? 1 : 0,
                    fullCheck);

                assertTrue(!fut1.isDone());
            }

            discoSpi(grid(coordId)).waitBlocked(getTestTimeout());

            long blockedMills = U.currentTimeMillis();

            waitForNextClockTick();

            for (int i = 0; i < G.allGrids().size(); ++i) {
                if (stoppedNodes0.contains(i))
                    continue;

                MetricRegistry mreg = grid(i).context().metric().registry(metricName(SNAPSHOT_CHECK_METRIC, SNAPSHOT_NAME));

                // Clients and non-baseline nodes doesn't have data and doesn't run snapshots.
                if (!baseline.contains(grid(i).localNode().consistentId())) {
                    assertFalse(mreg.iterator().hasNext());

                    continue;
                }

                assertTrue(mreg.iterator().hasNext());

                long startTime = mreg.<LongMetric>findMetric("startTime").value();

                assertTrue(startTime >= mills && startTime <= blockedMills);

                if (incremental) {
                    assertEquals(1, mreg.<IntMetric>findMetric("incrementIndex").value());

                    // Full-snapshot metrics aren't expected.
                    assertNull(mreg.<BooleanMetric>findMetric("checkPartitions"));
                    assertNull(mreg.<BooleanMetric>findMetric("processedPartitions"));
                    assertNull(mreg.<BooleanMetric>findMetric("snapshotPartsToProcess"));
                    assertNull(mreg.<BooleanMetric>findMetric("processedSnapshotParts"));
                    assertNull(mreg.<BooleanMetric>findMetric("totalPartitions"));

                    // Initial metrics, aren't set yet.
                    assertEquals(-1, mreg.<IntMetric>findMetric("totalWalSegments").value());
                    assertEquals(0, mreg.<IntMetric>findMetric("processedWalSegments").value());
                }
                else {
                    assertNull(mreg.findMetric("incrementIndex"));
                    assertEquals(fullCheck, mreg.<BooleanMetric>findMetric("checkPartitions").value());

                    // Incremental snapshot metrics aren't expected.
                    assertNull(mreg.<IntMetric>findMetric("totalWalSegments"));
                    assertNull(mreg.<IntMetric>findMetric("processedWalSegments"));

                    // Initial metrics, aren't set yet.
                    assertEquals(0, mreg.<IntMetric>findMetric("processedPartitions").value());
                    assertEquals(-1, mreg.<IntMetric>findMetric("snapshotPartsToProcess").value());
                    assertEquals(0, mreg.<IntMetric>findMetric("processedSnapshotParts").value());
                    assertEquals(-1, mreg.<IntMetric>findMetric("totalPartitions").value());
                }
            }

            discoSpi(grid(coordId)).blockNextAndRelease(msg -> msg instanceof FullMessage
                && ((FullMessage<?>)msg).type() == CHECK_SNAPSHOT_PARTS.ordinal());

            discoSpi(grid(coordId)).waitBlocked(getTestTimeout());

            int totalSnpPartsDetected = 0;
            boolean moreThatOneSnpPartProcessed = false;

            for (int i = 0; i < G.allGrids().size(); ++i) {
                if (stoppedNodes0.contains(i))
                    continue;

                MetricRegistry mreg = grid(i).context().metric().registry(metricName(SNAPSHOT_CHECK_METRIC, SNAPSHOT_NAME));

                // Clients and non-baseline nodes doesn't have data and doesn't run snapshots.
                if (!baseline.contains(grid(i).localNode().consistentId())) {
                    assertFalse(mreg.iterator().hasNext());

                    continue;
                }

                assertTrue(mreg.iterator().hasNext());

                if (incremental) {
                    int walSegmentsDetected = mreg.<IntMetric>findMetric("totalWalSegments").value();

                    assertTrue(walSegmentsDetected > 0);
                    assertEquals(walSegmentsDetected, mreg.<IntMetric>findMetric("processedWalSegments").value());
                }
                else {
                    int snpPartsDetected = mreg.<IntMetric>findMetric("processedSnapshotParts").value();

                    assertTrue(snpPartsDetected > 0);

                    totalSnpPartsDetected += snpPartsDetected;

                    assertEquals(snpPartsDetected, mreg.<IntMetric>findMetric("snapshotPartsToProcess").value());

                    if (snpPartsDetected > 1)
                        moreThatOneSnpPartProcessed = true;

                    SnapshotFileTree sft = snapshotFileTree(grid(i), SNAPSHOT_NAME);

                    long partsFilesCnt = Stream.of(new File(sft.nodeStorage(), "cache-" + DEFAULT_CACHE_NAME).list())
                        .filter(fn -> fn.endsWith(".bin")).count();

                    // Partitions + metastorage.
                    assertEquals(mreg.<IntMetric>findMetric("totalPartitions").value(), snpPartsDetected * (partsFilesCnt + 1));

                    assertEquals(mreg.<IntMetric>findMetric("totalPartitions").value(),
                        mreg.<IntMetric>findMetric("processedPartitions").value());
                }
            }

            if (!incremental) {
                assertEquals(baseline.size(), totalSnpPartsDetected);
                assertTrue(stoppedNodes0.isEmpty() || moreThatOneSnpPartProcessed);
            }
        }
        finally {
            discoSpi(grid(coordId)).unblock();

            if (fut1 != null) {
                assert fut2 == null;

                fut1.get(getTestTimeout());
            }
            else
                fut2.get(getTestTimeout());
        }

        for (int i = 0; i < G.allGrids().size(); ++i) {
            if (stoppedNodes0.contains(i))
                continue;

            int i0 = i;

            waitForCondition(() -> {
                MetricRegistry mreg = grid(i0).context().metric().registry(metricName(SNAPSHOT_CHECK_METRIC, SNAPSHOT_NAME));

                return !mreg.iterator().hasNext();
            }, getTestTimeout());
        }
    }

    /** */
    @Test
    public void testCheckFromLesserTopology() throws Exception {
        // {@link #corruptPartitionFile} incorrectly affects an encrypted partition.
        assumeFalse(encryption);

        int srvCnt = 3;
        IdleVerifyResult chkRes;

        IgniteEx client = startGridsWithSnapshot(srvCnt, CACHE_KEYS_RANGE, true, true);

        for (int i = 1; i <= srvCnt; ++i) {
            chkRes = snp(client).checkSnapshot(SNAPSHOT_NAME, null).get(getTestTimeout()).idleVerifyResult();

            assertTrue(chkRes.exceptions().isEmpty());
            assertFalse(chkRes.hasConflicts());

            if (i == srvCnt)
                break;

            stopGrid(i);

            waitForTopology(srvCnt - i + 1);
        }

        for (int i = 1; i < srvCnt; ++i)
            startGrid(i);

        // Now ensure that a bad partition is detected.
        corruptPartitionFile(grid(1), SNAPSHOT_NAME, dfltCacheCfg, 3);

        for (int i = 1; i <= srvCnt; ++i) {
            chkRes = snp(client).checkSnapshot(SNAPSHOT_NAME, null).get(getTestTimeout()).idleVerifyResult();

            assertFalse(chkRes.exceptions().isEmpty());
            assertTrue(X.hasCause(F.first(chkRes.exceptions().values()), IgniteDataIntegrityViolationException.class));

            if (i == srvCnt)
                break;

            stopGrid(i);

            waitForTopology(srvCnt - i + 1);
        }
    }

    /** @throws Exception If fails. */
    @Test
    public void testClusterSnapshotCheckWithTwoCachesCheckTwoCaches() throws Exception {
        SnapshotPartitionsVerifyResult res = checkSnapshotWithTwoCachesWhenOneIsCorrupted(Arrays.asList(
            OPTIONAL_CACHE_NAME, DEFAULT_CACHE_NAME));

        StringBuilder b = new StringBuilder();
        res.idleVerifyResult().print(b::append, true);

        assertFalse(F.isEmpty(res.exceptions()));
        assertNotNull(res.metas());
        assertContains(log, b.toString(), "The check procedure failed on 1 node.");
        assertContains(log, b.toString(), "Failed to read page (CRC validation failed)");
    }

    /** @throws Exception If fails. */
    @Test
    public void testClusterSnapshotCheckMultipleTimes() throws Exception {
        IgniteEx ignite = startGridsWithCache(3, dfltCacheCfg, CACHE_KEYS_RANGE);

        startClientGrid();

        createAndCheckSnapshot(ignite, SNAPSHOT_NAME);

        int iterations = 10;

        // Warmup.
        for (int i = 0; i < iterations; i++)
            snp(ignite).checkSnapshot(SNAPSHOT_NAME, null).get();

        int activeThreadsCntBefore = Thread.activeCount();

        for (int i = 0; i < iterations; i++)
            snp(ignite).checkSnapshot(SNAPSHOT_NAME, null).get();

        int createdThreads = Thread.activeCount() - activeThreadsCntBefore;

        assertTrue("Threads created: " + createdThreads, createdThreads < iterations);
    }

    /** Tests that concurrent snapshot full checks are declined for the same snapshot. */
    @Test
    public void testConcurrentTheSameSnpFullChecksDeclined() throws Exception {
        // 0 - coordinator; 0,1,2 - baselines; 3 - non-baseline; 4,5 - clients.
        prepareGridsAndSnapshot(4, 3, 2, false);

        for (int i = 0; i < G.allGrids().size(); ++i) {
            for (int j = 1; j < G.allGrids().size() - 1; ++j) {
                int i0 = i;
                int j0 = j;

                doTestConcurrentSnpCheckOperations(
                    () -> new IgniteFutureImpl<>(snp(grid(i0)).checkSnapshot(SNAPSHOT_NAME, null)),
                    () -> new IgniteFutureImpl<>(snp(grid(j0)).checkSnapshot(SNAPSHOT_NAME, null)),
                    CHECK_SNAPSHOT_METAS,
                    CHECK_SNAPSHOT_PARTS,
                    true,
                    false,
                    null,
                    null
                );
            }
        }
    }

    /** Tests that concurrent full checks of normal and incremental the same snapshot are declined . */
    @Test
    public void testConcurrentTheSameSnpFullAndIncrementalChecksDeclined() throws Exception {
        assumeFalse(encryption);

        // 0 - coordinator; 0,1 - baselines; 2 - non-baseline; 3,4 - clients.
        prepareGridsAndSnapshot(3, 2, 2, false);

        snp(grid(3)).createIncrementalSnapshot(SNAPSHOT_NAME).get();

        for (int i = 0; i < G.allGrids().size(); ++i) {
            for (int j = 1; j < G.allGrids().size() - 1; ++j) {
                int i0 = i;
                int j0 = j;

                doTestConcurrentSnpCheckOperations(
                    () -> new IgniteFutureImpl<>(snp(grid(i0)).checkSnapshot(SNAPSHOT_NAME, null)),
                    () -> new IgniteFutureImpl<>(snp(grid(j0)).checkSnapshot(SNAPSHOT_NAME, null, 1)),
                    CHECK_SNAPSHOT_METAS,
                    CHECK_SNAPSHOT_PARTS,
                    true,
                    false,
                    null,
                    null
                );
            }
        }
    }

    /** Tests that concurrent full checks of the same incremental snapshot are declined. */
    @Test
    public void testConcurrentTheSameIncrementalFullChecksDeclined() throws Exception {
        assumeFalse(encryption);

        // 0 - coordinator; 0,1 - baselines; 2 - non-baseline; 3,4 - clients.
        prepareGridsAndSnapshot(3, 2, 2, false);

        snp(grid(3)).createIncrementalSnapshot(SNAPSHOT_NAME).get();

        for (int i = 0; i < G.allGrids().size(); ++i) {
            for (int j = 1; j < G.allGrids().size() - 1; ++j) {
                int i0 = i;
                int j0 = j;

                doTestConcurrentSnpCheckOperations(
                    () -> new IgniteFutureImpl<>(snp(grid(i0)).checkSnapshot(SNAPSHOT_NAME, null, 1)),
                    () -> new IgniteFutureImpl<>(snp(grid(j0)).checkSnapshot(SNAPSHOT_NAME, null, 1)),
                    CHECK_SNAPSHOT_METAS,
                    CHECK_SNAPSHOT_PARTS,
                    true,
                    false,
                    null,
                    null
                );
            }
        }
    }

    /** Tests that concurrent checks of different incremental snapshots are declined. */
    @Test
    public void testConcurrentDifferentIncrementalFullChecksDeclined() throws Exception {
        assumeFalse(encryption);

        // 0 - coordinator; 0,1 - baselines; 2 - non-baseline; 3,4 - clients.
        prepareGridsAndSnapshot(3, 2, 2, false);

        snp(grid(3)).createIncrementalSnapshot(SNAPSHOT_NAME).get();
        snp(grid(3)).createIncrementalSnapshot(SNAPSHOT_NAME).get();

        for (int i = 0; i < G.allGrids().size(); ++i) {
            for (int j = 1; j < G.allGrids().size() - 1; ++j) {
                int i0 = i;
                int j0 = j;

                doTestConcurrentSnpCheckOperations(
                    () -> new IgniteFutureImpl<>(snp(grid(i0)).checkSnapshot(SNAPSHOT_NAME, null, 1)),
                    () -> new IgniteFutureImpl<>(snp(grid(j0)).checkSnapshot(SNAPSHOT_NAME, null, 2)),
                    CHECK_SNAPSHOT_METAS,
                    CHECK_SNAPSHOT_PARTS,
                    true,
                    false,
                    null,
                    null
                );
            }
        }
    }

    /** Tests that concurrent full restoration of a normal snapshot and check of an incremental are declined. */
    @Test
    public void testConcurrentTheSameSnpIncrementalCheckAndFullRestoreDeclined() throws Exception {
        assumeFalse(encryption);

        // 0 - coordinator; 0,1 - baselines; 2 - non-baseline; 3,4 - clients.
        prepareGridsAndSnapshot(3, 2, 2, false);

        snp(grid(3)).createIncrementalSnapshot(SNAPSHOT_NAME).get();

        grid(0).destroyCache(DEFAULT_CACHE_NAME);

        awaitPartitionMapExchange();

        // Snapshot restoration is disallowed from client nodes.
        for (int i = 0; i < 3; ++i) {
            for (int j = 1; j < G.allGrids().size() - 1; ++j) {
                int i0 = i;
                int j0 = j;

                doTestConcurrentSnpCheckOperations(
                    () -> snp(grid(i0)).restoreSnapshot(SNAPSHOT_NAME, null, null, 0, true),
                    () -> new IgniteFutureImpl<>(snp(grid(j0)).checkSnapshot(SNAPSHOT_NAME, null, 1)),
                    CHECK_SNAPSHOT_METAS,
                    CHECK_SNAPSHOT_PARTS,
                    true,
                    false,
                    null,
                    () -> grid(0).destroyCache(DEFAULT_CACHE_NAME)
                );
            }
        }
    }

    /** Tests that concurrent snapshot full checks are allowed for different snapshots. */
    @Test
    public void testConcurrentDifferentSnpFullChecksAllowed() throws Exception {
        // 0 - coordinator; 0,1 - baselines; 2 - non-baseline; 3,4 - clients.
        prepareGridsAndSnapshot(3, 2, 2, false);

        snp(grid(3)).createSnapshot(SNAPSHOT_NAME + '2').get();

        for (int i = 0; i < G.allGrids().size(); ++i) {
            for (int j = 1; j < G.allGrids().size() - 1; ++j) {
                int i0 = i;
                int j0 = j;

                doTestConcurrentSnpCheckOperations(
                    () -> new IgniteFutureImpl<>(snp(grid(i0)).checkSnapshot(SNAPSHOT_NAME, null)),
                    () -> new IgniteFutureImpl<>(snp(grid(j0)).checkSnapshot(SNAPSHOT_NAME + '2', null)),
                    CHECK_SNAPSHOT_METAS,
                    CHECK_SNAPSHOT_PARTS,
                    false,
                    true,
                    null,
                    null
                );
            }
        }
    }

    /** Tests that concurrent snapshot full check and restoration (without full checking) are allowed for different snapshots. */
    @Test
    public void testConcurrentDifferentSnpFullCheckAndRestorationAllowed() throws Exception {
        prepareGridsAndSnapshot(3, 2, 2, false);

        snp(grid(3)).createSnapshot(SNAPSHOT_NAME + '2').get();

        grid(0).destroyCache(DEFAULT_CACHE_NAME);

        awaitPartitionMapExchange();

        for (int i = 0; i < G.allGrids().size(); ++i) {
            // Snapshot restoration is disallowed from client nodes.
            for (int j = 1; j < 3; ++j) {
                int i0 = i;
                int j0 = j;

                doTestConcurrentSnpCheckOperations(
                    () -> new IgniteFutureImpl<>(snp(grid(i0)).checkSnapshot(SNAPSHOT_NAME, null)),
                    () -> snp(grid(j0)).restoreSnapshot(SNAPSHOT_NAME + '2', null),
                    CHECK_SNAPSHOT_PARTS,
                    RESTORE_CACHE_GROUP_SNAPSHOT_START,
                    false,
                    false,
                    null,
                    () -> grid(0).destroyCache(DEFAULT_CACHE_NAME)
                );
            }
        }
    }

    /** Tests concurrent snapshot full check and full restoration (with checking) are allowed for different snapshots. */
    @Test
    public void testConcurrentDifferentSnpCheckAndFullRestorationAllowed() throws Exception {
        prepareGridsAndSnapshot(3, 2, 2, false);

        snp(grid(0)).createSnapshot(SNAPSHOT_NAME + '2').get();

        grid(0).destroyCache(DEFAULT_CACHE_NAME);

        awaitPartitionMapExchange();

        doTestConcurrentSnpCheckOperations(
            () -> new IgniteFutureImpl<>(snp(grid(0)).checkSnapshot(SNAPSHOT_NAME, null)),
            () -> snp(grid(1)).restoreSnapshot(SNAPSHOT_NAME + '2', null, null, 0, true),
            CHECK_SNAPSHOT_METAS,
            CHECK_SNAPSHOT_PARTS,
            false,
            true,
            null,
            () -> grid(0).destroyCache(DEFAULT_CACHE_NAME)
        );
    }

    /** Tests that concurrent snapshot full restoration (with checking) is declined when the same snapshot is being fully checked. */
    @Test
    public void testConcurrentFullCheckAndFullRestoreDeclined() throws Exception {
        prepareGridsAndSnapshot(3, 2, 2, false);

        doTestConcurrentSnpCheckOperations(
            () -> new IgniteFutureImpl<>(snp(grid(0)).checkSnapshot(SNAPSHOT_NAME, null)),
            () -> snp(grid(1)).restoreSnapshot(SNAPSHOT_NAME, null, null, 0, true),
            CHECK_SNAPSHOT_METAS,
            CHECK_SNAPSHOT_PARTS,
            true,
            false,
            null,
            () -> grid(0).destroyCache(DEFAULT_CACHE_NAME)
        );
    }

    /** */
    @Test
    public void testConcurrentSnapshotDeleteAndCheckOperations() throws Exception {
        String snapshotName = caseInsensitiveFs ? SNAPSHOT_NAME.toLowerCase() : SNAPSHOT_NAME;

        doConcurrentSnapshotOperationWhenDeletionIsActive(
            () -> prepareGridsAndSnapshot(4, 3, 1, false),
            () -> snp(grid(2)).checkSnapshot(snapshotName, null).get(),
            e -> e.getMessage().contains("Delete operation of snapshot '%s' is in progress".formatted(snapshotName)),
            true
        );
    }

    /** */
    @Test
    public void testConcurrentSnapshotDeleteAndCheckOperationsWithDifferentPath() throws Exception {
        // The test uses thread blocking.
        assumeTrue(snpThrdPoolSz > 1);

        String snpPath = new File(U.defaultWorkDirectory(), "ex_snapshots").getAbsolutePath();

        doConcurrentSnapshotOperationWhenDeletionIsActive(
            () -> {
                prepareGridsAndSnapshot(4, 3, 1, false);

                snp(grid(0)).createSnapshot(SNAPSHOT_NAME, snpPath, false, false).get(getTestTimeout());
            },
            () -> snp(grid(2)).checkSnapshot(SNAPSHOT_NAME, snpPath).get(),
            null,
            false
        );
    }

    /** Tests that concurrent snapshot full check is declined when the same snapshot is being fully restored (checked). */
    @Test
    public void testConcurrentTheSameSnpFullCheckWhenFullyRestoringDeclined() throws Exception {
        prepareGridsAndSnapshot(3, 2, 2, true);

        doTestConcurrentSnpCheckOperations(
            () -> snp(grid(0)).restoreSnapshot(SNAPSHOT_NAME, null, null, 0, true),
            () -> new IgniteFutureImpl<>(snp(grid(1)).checkSnapshot(SNAPSHOT_NAME, null)),
            CHECK_SNAPSHOT_METAS,
            CHECK_SNAPSHOT_PARTS,
            true,
            false,
            null,
            () -> grid(0).destroyCache(DEFAULT_CACHE_NAME)
        );
    }

    /** Tests that concurrent full check and restoration (without full checking) of the same snapshot are declined. */
    @Test
    public void testConcurrentTheSameSnpFullCheckAndRestoreDeclined() throws Exception {
        prepareGridsAndSnapshot(3, 2, 2, true);

        doTestConcurrentSnpCheckOperations(
            () -> new IgniteFutureImpl<>(snp(grid(0)).checkSnapshot(SNAPSHOT_NAME, null)),
            () -> snp(grid(1)).restoreSnapshot(SNAPSHOT_NAME, null),
            CHECK_SNAPSHOT_METAS,
            CHECK_SNAPSHOT_METAS,
            true,
            false,
            null,
            () -> grid(0).destroyCache(DEFAULT_CACHE_NAME)
        );
    }

    /** Tests that snapshot full check doesn't affect a snapshot creation. */
    @Test
    public void testConcurrentDifferentSnpCheckAndCreateAllowed() throws Exception {
        prepareGridsAndSnapshot(3, 2, 2, false);

        File dir = snapshotFileTree(grid(0), SNAPSHOT_NAME + "_2").root();

        doTestConcurrentSnpCheckOperations(
            () -> new IgniteFutureImpl<>(snp(grid(0)).checkSnapshot(SNAPSHOT_NAME, null)),
            () -> snp(grid(1)).createSnapshot(SNAPSHOT_NAME + "_2", null, false, false),
            CHECK_SNAPSHOT_METAS,
            null,
            false,
            false,
            () -> U.delete(dir),
            () -> U.delete(dir)
        );
    }

    /** Tests snapshot checking processes a baseline node leave. */
    @Test
    public void testBaselineLeavesDuringSnapshotChecking() throws Exception {
        prepareGridsAndSnapshot(6, 5, 1, false);

        Set<Integer> stopped = new HashSet<>();

        // Snapshot checking started from the coordinator.
        doTestNodeStopsDuringSnapshotChecking(0, 4, stopped);

        // Snapshot checking started from non-baseline.
        doTestNodeStopsDuringSnapshotChecking(5, 3, stopped);

        // Snapshot checking started from a client.
        doTestNodeStopsDuringSnapshotChecking(6, 2, stopped);

        // The same baseline leaves.
        doTestNodeStopsDuringSnapshotChecking(1, 1, stopped);
    }

    /** Tests snapshot checking processes a client node leave. */
    @Test
    public void testClientLeavesDuringSnapshotChecking() throws Exception {
        prepareGridsAndSnapshot(3, 2, 6, false);

        Set<Integer> stopped = new HashSet<>();

        // Snapshot checking started from a baseline.
        doTestNodeStopsDuringSnapshotChecking(1, 8, stopped);

        // Snapshot checking started from a non-baseline.
        doTestNodeStopsDuringSnapshotChecking(2, 7, stopped);

        // Snapshot checking started from the coordinator.
        doTestNodeStopsDuringSnapshotChecking(0, 6, stopped);

        // Snapshot checking started from other client.
        doTestNodeStopsDuringSnapshotChecking(4, 5, stopped);

        // Snapshot checking started from the same client.
        doTestNodeStopsDuringSnapshotChecking(4, 4, stopped);
    }

    /** Tests snapshot checking processes a non-baseline node leave. */
    @Test
    public void testNonBaselineServerLeavesDuringSnapshotChecking() throws Exception {
        prepareGridsAndSnapshot(7, 2, 1, false);

        Set<Integer> stopped = new HashSet<>();

        // Snapshot checking started from a sever node.
        doTestNodeStopsDuringSnapshotChecking(1, 6, stopped);

        // Snapshot checking started from a client node.
        doTestNodeStopsDuringSnapshotChecking(7, 5, stopped);

        // Snapshot checking started from another non-baseline.
        doTestNodeStopsDuringSnapshotChecking(3, 4, stopped);

        // Snapshot checking started from coordinator.
        doTestNodeStopsDuringSnapshotChecking(0, 3, stopped);

        // Snapshot checking started from the same non-baseline.
        doTestNodeStopsDuringSnapshotChecking(2, 2, stopped);
    }

    /** Tests snapshot checking process continues when a new baseline node leaves. */
    @Test
    public void testNewBaselineServerLeavesDuringSnapshotChecking() throws Exception {
        prepareGridsAndSnapshot(3, 2, 1, false);

        int grids = G.allGrids().size();

        discoSpi(grid(0)).block(msg -> msg instanceof FullMessage && ((FullMessage<?>)msg).type() == CHECK_SNAPSHOT_METAS.ordinal());

        IgniteInternalFuture<?> fut = snp(grid(3)).checkSnapshot(SNAPSHOT_NAME, null, null, false, 0, true);

        discoSpi(grid(0)).waitBlocked(getTestTimeout());

        grid(0).cluster().setBaselineTopology(Stream.of(grid(0).localNode(), grid(1).localNode(), grid(2).localNode())
            .collect(Collectors.toList()));

        stopGrid(2);

        assertTrue(waitForCondition(() -> {
            for (int i = 0; i < grids; ++i) {
                if (i != 2 && grid(i).cluster().nodes().size() != grids - 1)
                    return false;
            }

            return true;
        }, getTestTimeout()));

        discoSpi(grid(0)).unblock();

        fut.get(getTestTimeout());
    }

    /** Tests snapshot checking process stops when the coorditator leaves. */
    @Test
    public void testCoordinatorLeavesDuringSnapshotChecking() throws Exception {
        prepareGridsAndSnapshot(5, 4, 1, false);

        Set<Integer> stopped = new HashSet<>();

        // Coordinator leaves when snapshot started from a server node.
        doTestNodeStopsDuringSnapshotChecking(4, 0, stopped);

        // Coordinator leaves when snapshot started from a client node.
        assertTrue(U.isLocalNodeCoordinator(grid(1).context().discovery()));

        doTestNodeStopsDuringSnapshotChecking(5, 1, stopped);

        // Coordinator leaves when snapshot started from it.
        assertTrue(U.isLocalNodeCoordinator(grid(2).context().discovery()));

        doTestNodeStopsDuringSnapshotChecking(2, 2, stopped);
    }

    /** */
    private void prepareGridsAndSnapshot(int servers, int baseLineCnt, int clients, boolean removeTheCache) throws Exception {
        assert baseLineCnt > 0 && baseLineCnt <= servers;

        IgniteEx ignite = null;

        for (int i = 0; i < servers + clients; ++i) {
            IgniteConfiguration cfg = getConfiguration(getTestIgniteInstanceName(i));

            if (i >= servers)
                cfg.setClientMode(true);

            ignite = startGrid(cfg);

            if (i == baseLineCnt - 1) {
                ignite.cluster().state(ACTIVE);

                ignite.cluster().setBaselineTopology(ignite.cluster().topologyVersion());
            }
        }

        try (IgniteDataStreamer<Integer, Integer> ds = grid(0).dataStreamer(DEFAULT_CACHE_NAME)) {
            // Ensure all the partitions are created: several records per partition.
            for (int i = 0; i < CACHE_PARTS_CNT * 4; ++i)
                ds.addData(i, i);
        }

        ignite.snapshot().createSnapshot(SNAPSHOT_NAME).get();

        if (removeTheCache)
            ignite.destroyCache(DEFAULT_CACHE_NAME);
    }

    /**
     * Tests concurrent snapshot operations related to the snapshot checking.
     *
     * @param firstOp First snapshot operation on an originator node.
     * @param secondOp Second concurrent snapshot operation on a trier node.
     * @param firstDelay First distributed process full message of {@code originatorOp} to delay on the coordinator
     *                            to launch {@code trierOp}.
     * @param secondDelay Second distributed process full message of {@code originatorOp} to delay on the coordinator
     *                             to launch {@code trierOp} again.
     * @param expectFailure If {@code true}, the 'snapshot-check-is-in-progress' error is excepted during excution of
     *                      {@code trierOp}. Otherwise, {@code trierOp} must successfully finish.
     * @param waitForBothFirstDelays If {@code true}, {@code firstDelay} are awaited for both concurrend operations before proceed.
     * @param step2preparation If not {@code null}, is executed before delaying and waiting for {@code secondDelay}.
     * @param cleaner If not {@code null}, is executed at the end.
     */
    private void doTestConcurrentSnpCheckOperations(
        Supplier<IgniteFuture<?>> firstOp,
        Supplier<IgniteFuture<?>> secondOp,
        DistributedProcess.DistributedProcessType firstDelay,
        @Nullable DistributedProcess.DistributedProcessType secondDelay,
        boolean expectFailure,
        boolean waitForBothFirstDelays,
        @Nullable Runnable step2preparation,
        @Nullable Runnable cleaner
    ) throws Exception {
        try {
            AtomicBoolean firstDelayed = new AtomicBoolean();

            // Block any matching if the operation is the same. Otherwise, block only first.
            discoSpi(grid(0)).block(
                msg -> msg instanceof FullMessage
                    && ((FullMessage<?>)msg).type() == firstDelay.ordinal()
                    && (waitForBothFirstDelays || firstDelayed.compareAndSet(false, true)));

            IgniteFuture<?> fut = firstOp.get();

            discoSpi(grid(0)).waitBlocked(getTestTimeout());

            IgniteFuture<?> fut2 = secondOp.get();

            if (expectFailure) {
                assertThrowsAnyCause(
                    log,
                    fut2::get,
                    IgniteIllegalStateException.class,
                    "Validation of snapshot '" + SNAPSHOT_NAME + "' has already started"
                );

                if (secondDelay == null) {
                    discoSpi(grid(0)).unblock();

                    fut.get(getTestTimeout());

                    return;
                }

                discoSpi(grid(0)).blockNextAndRelease(msg -> msg instanceof FullMessage
                    && ((FullMessage<?>)msg).type() == secondDelay.ordinal());

                discoSpi(grid(0)).waitBlocked(getTestTimeout());

                if (step2preparation != null)
                    step2preparation.run();

                assertThrowsAnyCause(
                    log,
                    fut2::get,
                    IgniteIllegalStateException.class,
                    "Validation of snapshot '" + SNAPSHOT_NAME + "' has already started"
                );

                discoSpi(grid(0)).unblock();

                fut.get(getTestTimeout());
            }
            else {
                if (waitForBothFirstDelays) {
                    discoSpi(grid(0)).waitBlockedSize(2, getTestTimeout());

                    if (secondDelay != null) {
                        discoSpi(grid(0)).blockNextAndRelease(msg -> msg instanceof FullMessage
                            && ((FullMessage<?>)msg).type() == secondDelay.ordinal());

                        discoSpi(grid(0)).waitBlockedSize(2, getTestTimeout());
                    }
                }
                else {
                    if (secondDelay != null) {
                        discoSpi(grid(0)).blockNextAndRelease(msg -> msg instanceof FullMessage
                            && ((FullMessage<?>)msg).type() == secondDelay.ordinal());

                        discoSpi(grid(0)).waitBlocked(getTestTimeout());
                    }
                    else
                        fut2.get();
                }

                discoSpi(grid(0)).unblock();

                fut2.get();

                fut.get();
            }
        }
        finally {
            discoSpi(grid(0)).unblock();

            if (cleaner != null)
                cleaner.run();

            awaitPartitionMapExchange();
        }
    }

    /**  */
    private void doTestNodeStopsDuringSnapshotChecking(int originatorIdx, int nodeToStopIdx, Set<Integer> stopped) throws Exception {
        int grids = G.allGrids().size();

        ClusterNode leaving = grid(nodeToStopIdx).cluster().localNode();

        boolean requiredLeft = grid(nodeToStopIdx).cluster().currentBaselineTopology()
            .stream()
            .anyMatch(bl -> bl.consistentId().equals(leaving.consistentId()));

        int coordIdx = -1;

        for (int i = 0; i < grids; ++i) {
            if (stopped.contains(i))
                continue;

            final IgniteEx g = grid(i);

            if (U.isLocalNodeCoordinator(g.context().discovery())) {
                coordIdx = i;

                break;
            }
        }

        try {
            discoSpi(grid(coordIdx)).block(msg -> msg instanceof FullMessage
                && ((FullMessage<?>)msg).type() == CHECK_SNAPSHOT_METAS.ordinal());

            IgniteInternalFuture<?> fut = snp(grid(originatorIdx)).checkSnapshot(SNAPSHOT_NAME, null, null, false, 0, true);

            discoSpi(grid(coordIdx)).waitBlocked(getTestTimeout());

            stopGrid(nodeToStopIdx, true);

            stopped.add(nodeToStopIdx);

            assertTrue(waitForCondition(() -> {
                for (int i = 0; i < grids; ++i) {
                    if (!stopped.contains(i) && grid(i).cluster().nodes().size() != grids - 1)
                        return false;
                }

                return true;
            }, getTestTimeout()));

            if (nodeToStopIdx != coordIdx)
                discoSpi(grid(coordIdx)).unblock();

            if (originatorIdx == nodeToStopIdx) {
                assertThrowsAnyCause(
                    null,
                    () -> fut.get(getTestTimeout()),
                    NodeStoppingException.class,
                    "Node is stopping"
                );

                return;
            }

            if (requiredLeft) {
                assertThrowsAnyCause(
                    null,
                    () -> fut.get(getTestTimeout()),
                    ClusterTopologyCheckedException.class,
                    "Snapshot validation stopped. Required node has left the cluster"
                );
            }
            else
                fut.get(getTestTimeout());
        }
        finally {
            if (nodeToStopIdx != coordIdx)
                discoSpi(grid(coordIdx)).unblock();
        }

        waitClusterFinishedSnapshotCheck(stopped);

        if (requiredLeft) {
            int chkAgainIdx = -1;

            for (int i = 0; i < grids; ++i) {
                if (stopped.contains(i))
                    continue;

                chkAgainIdx = i;

                break;
            }

            assert chkAgainIdx >= 0;

            snp(grid(chkAgainIdx)).checkSnapshot(SNAPSHOT_NAME, null, null, false, 0, true).get(getTestTimeout());

            waitClusterFinishedSnapshotCheck(stopped);
        }
    }

    /** */
    @Test
    public void testClusterSnapshotCheckWithExpiring() throws Exception {
        IgniteEx ignite = startGrids(3);

        ignite.cluster().state(ACTIVE);

        IgniteCache<Object, Object> cache = ignite.getOrCreateCache(new CacheConfiguration<>("expCache")
            .setAffinity(new RendezvousAffinityFunction(false, 32)).setBackups(1));

        Random rnd = new Random();

        for (int i = 0; i < 10_000; i++) {
            cache.withExpiryPolicy(new CreatedExpiryPolicy(new Duration(TimeUnit.MILLISECONDS,
                rnd.nextInt(10_000)))).put(i, i);
        }

        long timeout = getTestTimeout();

        snp(ignite).createSnapshot(SNAPSHOT_NAME).get(timeout);

        SnapshotPartitionsVerifyResult res = snp(ignite).checkSnapshot(SNAPSHOT_NAME, null).get(timeout);

        assertFalse(res.idleVerifyResult().hasConflicts());
    }

    /** */
    private void waitClusterFinishedSnapshotCheck(Set<Integer> stopped) throws Exception {
        for (int i = 0; i < G.allGrids().size(); ++i) {
            if (stopped.contains(i))
                continue;

            final IgniteEx g = grid(i);

            assertTrue(
                "Node " + i + " hasn't stopped the check",
                waitForCondition(() -> !snp(g).isSnapshotChecking(SNAPSHOT_NAME), 10_000)
            );
        }
    }

    /**
     * @param cls Class of running task.
     * @param results Results of compute.
     */
    private void saveHashes(Class<?> cls, List<ComputeJobResult> results) {
        Map<PartitionKey, List<PartitionHashRecord>> hashes = new HashMap<>();

        for (ComputeJobResult job : results) {
            if (job.getException() != null)
                continue;

            job.<Map<PartitionKey, PartitionHashRecord>>getData().forEach((k, v) ->
                hashes.computeIfAbsent(k, k0 -> new ArrayList<>()).add(v));
        }

        Object mustBeNull = jobResults.putIfAbsent(cls, hashes);

        assertNull(mustBeNull);
    }

    /**
     * @param cachesToCheck Cache names to check.
     * @return Check result.
     * @throws Exception If fails.
     */
    private SnapshotPartitionsVerifyResult checkSnapshotWithTwoCachesWhenOneIsCorrupted(
        Collection<String> cachesToCheck
    ) throws Exception {
        Random rnd = new Random();
        CacheConfiguration<Integer, Value> ccfg1 = txCacheConfig(new CacheConfiguration<>(DEFAULT_CACHE_NAME));
        CacheConfiguration<Integer, Value> ccfg2 = txCacheConfig(new CacheConfiguration<>(OPTIONAL_CACHE_NAME));

        IgniteEx ignite = startGridsWithCache(2, CACHE_KEYS_RANGE, k -> new Value(new byte[rnd.nextInt(32768)]),
            ccfg1, ccfg2);

        createAndCheckSnapshot(ignite, SNAPSHOT_NAME);

        corruptPartitionFile(ignite, SNAPSHOT_NAME, ccfg1, PART_ID);

        return snp(ignite).checkSnapshot(SNAPSHOT_NAME, null, cachesToCheck, false, 0, true).get(TIMEOUT);
    }

    /**
     * @param ignite Ignite instance.
     * @param snpName Snapshot name.
     * @param ccfg Cache configuration.
     * @param partId Partition id to corrupt.
     * @throws IgniteCheckedException If fails.
     * @throws IOException If partition file failed to be changed.
     */
    private static void corruptPartitionFile(
        IgniteEx ignite,
        String snpName,
        CacheConfiguration<?, ?> ccfg,
        int partId
    ) throws IgniteCheckedException, IOException {
        Path part0 = snapshotFileTree(ignite, snpName).partitionFile(ccfg, partId).toPath();

        int grpId = CU.cacheId(ccfg.getName());

        try (FilePageStore pageStore = (FilePageStore)((FilePageStoreManager)ignite.context().cache().context().pageStore())
            .getPageStoreFactory(grpId, ignite.context().cache().isEncrypted(grpId))
            .createPageStore(getTypeByPartId(partId),
                () -> part0,
                val -> {
                })
        ) {
            ByteBuffer buff = ByteBuffer.allocateDirect(ignite.configuration().getDataStorageConfiguration().getPageSize())
                .order(ByteOrder.nativeOrder());
            pageStore.read(0, buff, false);

            pageStore.beginRecover();

            PageIO.setCrc(buff, 1);

            buff.flip();
            pageStore.write(PageIO.getPageId(buff), buff, 0, false);
            pageStore.finishRecover();
        }
    }

    /** */
    private class TestVisorBackupPartitionsTask extends VerifyBackupPartitionsTask {
        /** {@inheritDoc} */
        @Override public @Nullable IdleVerifyResult reduce(List<ComputeJobResult> results) throws IgniteException {
            IdleVerifyResult res = super.reduce(results);

            saveHashes(TestVisorBackupPartitionsTask.class, results);

            return res;
        }
    }
}

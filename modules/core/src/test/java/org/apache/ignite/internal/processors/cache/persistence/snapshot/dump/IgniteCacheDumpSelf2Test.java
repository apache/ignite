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

package org.apache.ignite.internal.processors.cache.persistence.snapshot.dump;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.zip.ZipInputStream;
import org.apache.commons.io.IOUtils;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteDataStreamer;
import org.apache.ignite.IgniteException;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.binary.BinaryType;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.CacheEntryVersion;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cdc.TypeMapping;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.dump.DumpConsumer;
import org.apache.ignite.dump.DumpEntry;
import org.apache.ignite.dump.DumpReader;
import org.apache.ignite.dump.DumpReaderConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.internal.TestRecordingCommunicationSpi;
import org.apache.ignite.internal.management.SystemViewCommandArg;
import org.apache.ignite.internal.management.SystemViewTask;
import org.apache.ignite.internal.management.SystemViewTaskResult;
import org.apache.ignite.internal.management.api.NoArg;
import org.apache.ignite.internal.management.snapshot.SnapshotStatusCommand;
import org.apache.ignite.internal.management.snapshot.SnapshotStatusTask;
import org.apache.ignite.internal.management.snapshot.SnapshotStatusTask.SnapshotOperationStatus;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.cache.CacheConflictResolutionManager;
import org.apache.ignite.internal.processors.cache.CacheObject;
import org.apache.ignite.internal.processors.cache.CacheObjectImpl;
import org.apache.ignite.internal.processors.cache.CacheObjectValueContext;
import org.apache.ignite.internal.processors.cache.GridCacheAdapter;
import org.apache.ignite.internal.processors.cache.GridCacheEntryEx;
import org.apache.ignite.internal.processors.cache.GridCacheManagerAdapter;
import org.apache.ignite.internal.processors.cache.GridCacheOperation;
import org.apache.ignite.internal.processors.cache.IgniteInternalCache;
import org.apache.ignite.internal.processors.cache.KeyCacheObject;
import org.apache.ignite.internal.processors.cache.KeyCacheObjectImpl;
import org.apache.ignite.internal.processors.cache.StoredCacheData;
import org.apache.ignite.internal.processors.cache.dr.GridCacheDrInfo;
import org.apache.ignite.internal.processors.cache.persistence.filename.NodeFileTree;
import org.apache.ignite.internal.processors.cache.persistence.filename.SnapshotFileTree;
import org.apache.ignite.internal.processors.cache.persistence.snapshot.IgniteSnapshotManager;
import org.apache.ignite.internal.processors.cache.persistence.snapshot.SnapshotHandler;
import org.apache.ignite.internal.processors.cache.persistence.snapshot.SnapshotHandlerContext;
import org.apache.ignite.internal.processors.cache.persistence.snapshot.SnapshotHandlerResult;
import org.apache.ignite.internal.processors.cache.persistence.snapshot.SnapshotHandlerType;
import org.apache.ignite.internal.processors.cache.persistence.snapshot.SnapshotPartitionsVerifyResult;
import org.apache.ignite.internal.processors.cache.persistence.snapshot.dump.AbstractCacheDumpTest.TestDumpConsumer;
import org.apache.ignite.internal.processors.cache.version.CacheVersionConflictResolver;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersionConflictContext;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersionManager;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersionedEntryEx;
import org.apache.ignite.internal.processors.cacheobject.UserCacheObjectImpl;
import org.apache.ignite.internal.processors.dr.GridDrType;
import org.apache.ignite.internal.util.distributed.SingleNodeMessage;
import org.apache.ignite.internal.util.typedef.F;
import org.apache.ignite.internal.util.typedef.G;
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.internal.visor.VisorTaskArgument;
import org.apache.ignite.lang.IgniteFuture;
import org.apache.ignite.metric.MetricRegistry;
import org.apache.ignite.platform.model.User;
import org.apache.ignite.plugin.AbstractCachePluginProvider;
import org.apache.ignite.plugin.AbstractTestPluginProvider;
import org.apache.ignite.plugin.CachePluginContext;
import org.apache.ignite.plugin.CachePluginProvider;
import org.apache.ignite.plugin.ExtensionRegistry;
import org.apache.ignite.plugin.PluginContext;
import org.apache.ignite.plugin.extensions.communication.Message;
import org.apache.ignite.spi.encryption.EncryptionSpi;
import org.apache.ignite.testframework.GridTestUtils;
import org.apache.ignite.testframework.ListeningTestLogger;
import org.apache.ignite.testframework.LogListener;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.apache.ignite.util.AttributeNodeFilter;
import org.jetbrains.annotations.Nullable;
import org.junit.Test;

import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.ignite.dump.DumpReaderConfiguration.DFLT_THREAD_CNT;
import static org.apache.ignite.dump.DumpReaderConfiguration.DFLT_TIMEOUT;
import static org.apache.ignite.events.EventType.EVTS_CLUSTER_SNAPSHOT;
import static org.apache.ignite.events.EventType.EVT_CLUSTER_SNAPSHOT_FAILED;
import static org.apache.ignite.events.EventType.EVT_CLUSTER_SNAPSHOT_STARTED;
import static org.apache.ignite.internal.encryption.AbstractEncryptionTest.MASTER_KEY_NAME_2;
import static org.apache.ignite.internal.processors.cache.persistence.filename.SnapshotFileTree.dumpPartFileName;
import static org.apache.ignite.internal.processors.cache.persistence.snapshot.AbstractSnapshotSelfTest.doSnapshotCancellationTest;
import static org.apache.ignite.internal.processors.cache.persistence.snapshot.IgniteSnapshotManager.SNAPSHOT_TRANSFER_RATE_DMS_KEY;
import static org.apache.ignite.internal.processors.cache.persistence.snapshot.SnapshotCheckProcess.SNAPSHOT_CHECK_METRIC;
import static org.apache.ignite.internal.processors.cache.persistence.snapshot.dump.AbstractCacheDumpTest.CACHE_0;
import static org.apache.ignite.internal.processors.cache.persistence.snapshot.dump.AbstractCacheDumpTest.DMP_NAME;
import static org.apache.ignite.internal.processors.cache.persistence.snapshot.dump.AbstractCacheDumpTest.GRP;
import static org.apache.ignite.internal.processors.cache.persistence.snapshot.dump.AbstractCacheDumpTest.KEYS_CNT;
import static org.apache.ignite.internal.processors.cache.persistence.snapshot.dump.AbstractCacheDumpTest.USER_FACTORY;
import static org.apache.ignite.internal.processors.cache.persistence.snapshot.dump.AbstractCacheDumpTest.dump;
import static org.apache.ignite.internal.processors.cache.persistence.snapshot.dump.AbstractCacheDumpTest.encryptionSpi;
import static org.apache.ignite.internal.processors.cache.persistence.snapshot.dump.AbstractCacheDumpTest.invokeCheckCommand;
import static org.apache.ignite.internal.processors.cache.persistence.snapshot.dump.DumpEntrySerializer.HEADER_SZ;
import static org.apache.ignite.internal.processors.metric.impl.MetricUtils.metricName;
import static org.apache.ignite.internal.util.distributed.DistributedProcess.DistributedProcessType.CHECK_SNAPSHOT_METAS;
import static org.apache.ignite.internal.util.distributed.DistributedProcess.DistributedProcessType.END_SNAPSHOT;
import static org.apache.ignite.internal.util.distributed.DistributedProcess.DistributedProcessType.START_SNAPSHOT;
import static org.apache.ignite.testframework.GridTestUtils.assertContains;
import static org.apache.ignite.testframework.GridTestUtils.assertThrows;
import static org.apache.ignite.testframework.GridTestUtils.assertThrowsAnyCause;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/** */
public class IgniteCacheDumpSelf2Test extends GridCommonAbstractTest {
    /** */
    private static final String CUSTOM_LOCATION = "custom_location";

    /** */
    private static final String DUMP_CUSTOM_LOCATION = "dump_custom_location";

    /** */
    private LogListener lsnr;

    /** */
    private boolean persistence;

    /** */
    @Test
    public void testDumpFinalizationStatus() throws Exception {
        checkPendingNode(true);
    }

    /** Creating another dump must not make an in-memory dump check appear in the status. */
    @Test
    public void testInMemoryCheckStatusDuringDump() throws Exception {
        IgniteEx crd = startGrid(snapshotStatusConfiguration(0, false));
        IgniteEx srv = startGrid(snapshotStatusConfiguration(1, false));

        crd.getOrCreateCache(new CacheConfiguration<Integer, Integer>(DEFAULT_CACHE_NAME)
            .setAffinity(new RendezvousAffinityFunction(false, 8))).put(1, 1);

        crd.snapshot().createDump(DMP_NAME, null).get(getTestTimeout());

        TestRecordingCommunicationSpi spi = TestRecordingCommunicationSpi.spi(srv);

        spi.blockMessages((node, msg) -> msg instanceof SingleNodeMessage<?> single &&
            (single.type() == CHECK_SNAPSHOT_METAS.ordinal() || single.type() == END_SNAPSHOT.ordinal()));

        IgniteInternalFuture<SnapshotPartitionsVerifyResult> check =
            crd.context().cache().context().snapshotMgr().checkSnapshot(DMP_NAME, null);

        try {
            assertTrue(spi.waitForBlocked(1, getTestTimeout()));

            UUID checkId = ((SingleNodeMessage<?>)spi.blockedMessages().get(0).ioMessage().message()).processId();

            checkInMemoryStatus(srv, checkId, null);

            String otherDump = DMP_NAME + "2";
            IgniteFuture<Void> dump = crd.snapshot().createDump(otherDump, null);

            assertTrue(spi.waitForBlocked(2, getTestTimeout()));

            checkInMemoryStatus(srv, checkId, otherDump);

            spi.stopBlock(true, msg -> msg.ioMessage().message() instanceof SingleNodeMessage<?> single &&
                single.type() == END_SNAPSHOT.ordinal());

            dump.get(getTestTimeout());

            assertTrue(waitForCondition(
                () -> !srv.context().cache().context().snapshotMgr().isSnapshotCreating(),
                getTestTimeout()
            ));

            checkInMemoryStatus(srv, checkId, null);
        }
        finally {
            spi.stopBlock();
        }

        assertTrue(check.get(getTestTimeout()).exceptions().isEmpty());
    }

    /** Verifies that the same check is still running and only the active dump is reported. */
    private void checkInMemoryStatus(IgniteEx srv, UUID checkId, @Nullable String dumpName) throws Exception {
        MetricRegistry metrics = srv.context().metric().registry(metricName(SNAPSHOT_CHECK_METRIC, DMP_NAME));

        assertEquals(checkId.toString(), metrics.findMetric("requestId").getAsString());

        VisorTaskArgument<NoArg> arg = new VisorTaskArgument<>(srv.localNode().id(), new NoArg(), false);
        Collection<?> statuses = (Collection<?>)srv.compute().execute(SnapshotStatusTask.class, arg).result();

        if (dumpName == null)
            assertTrue(statuses.isEmpty());
        else {
            assertEquals(1, statuses.size());

            SnapshotOperationStatus status = (SnapshotOperationStatus)statuses.iterator().next();

            assertTrue(status.dump());
            assertEquals(dumpName, status.name());
        }
    }

    /** Checks the dump status after all start replies arrive and before finalization begins. */
    @Test
    public void testDumpStatusDuringHandlerCompletion() throws Exception {
        CountDownLatch completing = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);

        SnapshotHandler<Message> hnd = new SnapshotHandler<>() {
            @Override public SnapshotHandlerType type() {
                return SnapshotHandlerType.CREATE;
            }

            @Override public Message invoke(SnapshotHandlerContext ctx) {
                return null;
            }

            @Override public void complete(String name, Map<UUID, SnapshotHandlerResult<Message>> results)
                throws InterruptedException {
                completing.countDown();

                if (!release.await(getTestTimeout(), MILLISECONDS))
                    throw new IgniteException("Timed out waiting to release the snapshot handler");
            }
        };

        IgniteConfiguration cfg = getConfiguration(getTestIgniteInstanceName(0));

        cfg.setPluginProviders(new AbstractTestPluginProvider() {
            @Override public String name() {
                return "BlockingSnapshotHandler";
            }

            @Override public void initExtensions(PluginContext ctx, ExtensionRegistry registry) {
                registry.registerExtension(SnapshotHandler.class, hnd);
            }
        });

        IgniteEx crd = startGrid(cfg);

        crd.getOrCreateCache(DEFAULT_CACHE_NAME).put(1, 1);

        IgniteFuture<Void> fut = crd.snapshot().createDump(DMP_NAME, null);

        try {
            assertTrue(completing.await(getTestTimeout(), MILLISECONDS));

            VisorTaskArgument<NoArg> arg = new VisorTaskArgument<>(crd.localNode().id(), new NoArg(), false);
            Serializable res = crd.compute().execute(SnapshotStatusTask.class, arg).result();

            List<String> lines = checkStatusHeader(res, true);

            assertFalse(lines.toString(), lines.stream().anyMatch(s -> s.startsWith("Coordinator:")));
            assertFalse(lines.toString(), lines.stream().anyMatch(s -> s.startsWith("Waiting for responses from:")));
        }
        finally {
            release.countDown();
        }

        fut.get(getTestTimeout());
    }

    /** */
    @Test
    public void testSnapshotWaitsForNonBaselineServer() throws Exception {
        checkPendingNode(false);
    }

    /** A coordinator outside baseline can report pending replies without local snapshot progress. */
    @Test
    public void testSnapshotStatusWithInMemoryCoordinator() throws Exception {
        IgniteEx first = startGrid(snapshotStatusConfiguration(0, true));

        startGrid(snapshotStatusConfiguration(1, true));

        first.cluster().baselineAutoAdjustEnabled(false);
        first.cluster().state(ClusterState.ACTIVE);

        IgniteEx crd = startGrid(snapshotStatusConfiguration(2, false));

        stopGrid(0);

        IgniteEx snd = startGrid(snapshotStatusConfiguration(0, true));

        stopGrid(1);

        IgniteEx other = startGrid(snapshotStatusConfiguration(1, true));

        awaitPartitionMapExchange();

        UUID crdId = crd.localNode().id();
        UUID sndId = snd.localNode().id();

        assertEquals(crdId, crd.cluster().forOldest().node().id());
        assertFalse(crd.cluster().currentBaselineTopology().stream()
            .anyMatch(node -> node.consistentId().equals(crd.localNode().consistentId())));

        snd.getOrCreateCache(new CacheConfiguration<Integer, Integer>(DEFAULT_CACHE_NAME)
            .setDataRegionName(CUSTOM_LOCATION)
            .setNodeFilter(new AttributeNodeFilter("persistentStorage", true))).put(1, 1);

        TestRecordingCommunicationSpi spi = TestRecordingCommunicationSpi.spi(snd);

        spi.blockMessages((node, msg) -> node.id().equals(crdId) &&
            msg instanceof SingleNodeMessage<?> single && single.type() == START_SNAPSHOT.ordinal());

        IgniteFuture<Void> fut = snd.snapshot().createSnapshot(DMP_NAME);

        try {
            assertTrue(spi.waitForBlocked(1, getTestTimeout()));

            UUID reqId = ((SingleNodeMessage<?>)spi.blockedMessages().get(0).ioMessage().message()).processId();
            IgniteSnapshotManager snpMgr = crd.context().cache().context().snapshotMgr();

            assertTrue(waitForCondition(() -> List.of(sndId).equals(snpMgr.pendingNodeIds(reqId)), getTestTimeout()));

            VisorTaskArgument<NoArg> arg = new VisorTaskArgument<>(crdId, new NoArg(), false);
            Serializable res = snd.compute().execute(SnapshotStatusTask.class, arg).result();

            Collection<?> statuses = (Collection<?>)res;

            assertEquals(1, statuses.size());

            SnapshotOperationStatus status = (SnapshotOperationStatus)statuses.iterator().next();

            assertEquals(reqId.toString(), status.requestId());
            assertEquals(crdId, status.coordinatorId());
            assertEquals(List.of(sndId), List.copyOf(status.pendingNodes()));
            assertEquals(Set.of(sndId, other.localNode().id()), status.progress().keySet());

            List<String> lines = checkStatusHeader(res, false);

            assertTrue(lines.toString(), lines.contains("Coordinator: " + crdId));
            assertTrue(lines.toString(), lines.contains("Waiting for responses from: " + sndId));
        }
        finally {
            spi.stopBlock();
        }

        fut.get(getTestTimeout());
    }

    /**
     * @param idx Node index.
     * @param persistent Whether this node stores the persistent cache.
     * @return Node configuration.
     */
    private IgniteConfiguration snapshotStatusConfiguration(int idx, boolean persistent) throws Exception {
        IgniteConfiguration cfg = getConfiguration(getTestIgniteInstanceName(idx))
            .setDataStorageConfiguration(new DataStorageConfiguration())
            .setCommunicationSpi(new TestRecordingCommunicationSpi())
            .setUserAttributes(Map.of("persistentStorage", persistent));

        if (persistent) {
            cfg.getDataStorageConfiguration().setDataRegionConfigurations(
                new DataRegionConfiguration().setName(CUSTOM_LOCATION).setPersistenceEnabled(true));
        }

        return cfg;
    }

    /** @param dump Whether to create an in-memory dump or a persistent snapshot. */
    private void checkPendingNode(boolean dump) throws Exception {
        persistence = !dump;

        IgniteEx crd = startGrid(getConfiguration(getTestIgniteInstanceName(0))
            .setCommunicationSpi(new TestRecordingCommunicationSpi()));

        if (persistence) {
            crd.cluster().baselineAutoAdjustEnabled(false);
            crd.cluster().state(ClusterState.ACTIVE);
        }

        TestRecordingCommunicationSpi spi = new TestRecordingCommunicationSpi();

        IgniteEx pending = startGrid(getConfiguration(getTestIgniteInstanceName(1))
            .setClientMode(dump)
            .setCommunicationSpi(spi));

        if (persistence) {
            assertTrue(crd.cluster().currentBaselineTopology().stream()
                .noneMatch(node -> node.consistentId().equals(pending.localNode().consistentId())));
        }

        crd.getOrCreateCache(DEFAULT_CACHE_NAME).put(1, 1);

        UUID crdId = crd.localNode().id();
        UUID pendingId = pending.localNode().id();

        SystemViewCommandArg viewCmd = new SystemViewCommandArg();

        viewCmd.systemViewName("DISTRIBUTED_PROCESS_PENDING_NODES");

        VisorTaskArgument<SystemViewCommandArg> viewArg = new VisorTaskArgument<>(crdId, viewCmd, false);
        VisorTaskArgument<NoArg> statusArg = new VisorTaskArgument<>(crdId, new NoArg(), false);

        spi.blockMessages((node, msg) -> node.id().equals(crdId) &&
            msg instanceof SingleNodeMessage<?> single && single.type() == END_SNAPSHOT.ordinal());

        IgniteFuture<Void> fut = dump
            ? crd.snapshot().createDump(DMP_NAME, null)
            : crd.snapshot().createSnapshot(DMP_NAME);

        UUID reqId;

        try {
            assertTrue(waitForCondition(spi::hasBlockedMessages, getTestTimeout()));

            reqId = ((SingleNodeMessage<?>)spi.blockedMessages().get(0).ioMessage().message()).processId();

            IgniteSnapshotManager snpMgr = crd.context().cache().context().snapshotMgr();

            assertTrue(waitForCondition(() -> List.of(pendingId).equals(snpMgr.pendingNodeIds(reqId)), getTestTimeout()));
            assertEquals(List.of(List.of(pendingId, crdId, dump)), pendingSnapshotRows(pending, viewArg, crdId, reqId));
            assertFalse(fut.isDone());

            Serializable res = pending.compute().execute(SnapshotStatusTask.class, statusArg).result();

            assertTrue(res instanceof Collection<?>);

            Collection<?> statuses = (Collection<?>)res;

            assertEquals(1, statuses.size());

            SnapshotOperationStatus status = (SnapshotOperationStatus)statuses.iterator().next();

            assertEquals(dump, status.dump());
            assertEquals(reqId.toString(), status.requestId());
            assertEquals(crdId, status.coordinatorId());
            assertEquals(List.of(pendingId), List.copyOf(status.pendingNodes()));

            if (dump)
                assertFalse(status.progress().containsKey(pendingId));

            List<String> lines = checkStatusHeader(res, dump);

            assertTrue(lines.toString(), lines.contains("Coordinator: " + crdId));
            assertTrue(lines.toString(), lines.contains("Waiting for responses from: " + pendingId));
        }
        finally {
            spi.stopBlock();
        }

        fut.get(getTestTimeout());

        assertTrue(pendingSnapshotRows(pending, viewArg, crdId, reqId).isEmpty());
        assertTrue(waitForCondition(() -> pending.context().cache().context().snapshotMgr().currentCreateRequest() == null,
            getTestTimeout()));
        assertEquals(List.of(), pending.compute().execute(SnapshotStatusTask.class, statusArg).result());
    }

    /** Checks the operation type and name and returns the status output for further assertions. */
    private static List<String> checkStatusHeader(Serializable res, boolean dump) {
        List<String> out = new ArrayList<>();

        new SnapshotStatusCommand().printResult(new NoArg(), res, out::add);

        List<String> lines = String.join("\n", out).lines().toList();

        if (dump) {
            assertEquals("Create cache dump operation is in progress.", lines.get(0));
            assertTrue(lines.toString(), lines.contains("Dump name: " + DMP_NAME));
            assertFalse(lines.toString(), lines.stream().anyMatch(s -> s.startsWith("Incremental:")));
        }
        else {
            assertEquals("Create snapshot operation is in progress.", lines.get(0));
            assertTrue(lines.toString(), lines.contains("Snapshot name: " + DMP_NAME));
            assertTrue(lines.toString(), lines.contains("Incremental: false"));
        }

        return lines;
    }

    /** @return Pending node ID, coordinator ID and client flag for each row of this snapshot's end stage. */
    private static List<List<?>> pendingSnapshotRows(
        IgniteEx reader,
        VisorTaskArgument<SystemViewCommandArg> arg,
        UUID crdId,
        UUID reqId
    ) throws Exception {
        SystemViewTaskResult res = reader.compute().execute(SystemViewTask.class, arg).result();
        List<String> attrs = res.attributes();

        return res.rows().get(crdId).stream()
            .filter(row -> END_SNAPSHOT.name().equals(row.get(attrs.indexOf("processType"))) &&
                reqId.equals(row.get(attrs.indexOf("processId"))))
            .map(row -> List.of(row.get(attrs.indexOf("nodeId")), row.get(attrs.indexOf("coordinatorId")),
                row.get(attrs.indexOf("client"))))
            .collect(Collectors.toList());
    }

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName)
            .setConsistentId(igniteInstanceName);

        if (lsnr != null) {
            ListeningTestLogger testLog = new ListeningTestLogger(log);

            testLog.registerListener(lsnr);

            cfg.setGridLogger(testLog);
        }

        cfg.setDataStorageConfiguration(new DataStorageConfiguration());

        if (persistence)
            cfg.getDataStorageConfiguration().setDefaultDataRegionConfiguration(new DataRegionConfiguration().setPersistenceEnabled(true));

        cfg.getDataStorageConfiguration()
            .setExtraStoragePaths(CUSTOM_LOCATION)
            .setDataRegionConfigurations(new DataRegionConfiguration()
            .setPersistenceEnabled(persistence)
            .setName(CUSTOM_LOCATION));

        cfg.setIncludeEventTypes(EVTS_CLUSTER_SNAPSHOT);

        return cfg;
    }

    /** {@inheritDoc} */
    @Override protected void beforeTest() throws Exception {
        super.beforeTest();

        cleanPersistenceDir();
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        super.afterTest();

        stopAllGrids();

        cleanPersistenceDir();

        U.delete(new File(U.defaultWorkDirectory(), DUMP_CUSTOM_LOCATION));
        U.delete(new File(U.defaultWorkDirectory(), CUSTOM_LOCATION));
    }

    /** */
    @Test
    public void testDumpRawData() throws Exception {
        doTestDumpRawData(false, false);
    }

    /** */
    @Test
    public void testDumpRawDataAndDumpPath() throws Exception {
        doTestDumpRawData(false, true);
    }

    /** */
    @Test
    public void testDumpRawCustomStoragePath() throws Exception {
        doTestDumpRawData(true, false);
    }

    /** */
    @Test
    public void testDumpRawCustomStoragePathAndDumpPath() throws Exception {
        doTestDumpRawData(true, true);
    }

    /** */
    @Test
    public void testCheckDumpFromOtherNode_singleNode() throws Exception {
        doTestCheckDumpFromOtherNode(1, 0);
    }

    /** */
    @Test
    public void testCheckDumpFromOtherNode_multiNode() throws Exception {
        doTestCheckDumpFromOtherNode(3, 0);
    }

    /** */
    @Test
    public void testCheckDumpFromOtherNode_singleNode_errorNoFile() throws Exception {
        doTestCheckDumpFromOtherNode(1, 1);
    }

    /** */
    @Test
    public void testCheckDumpFromOtherNode_multiNode_errorNoFile() throws Exception {
        doTestCheckDumpFromOtherNode(3, 1);
    }

    /** */
    @Test
    public void testCheckDumpFromOtherNode_singleNode_errorWrongHash() throws Exception {
        doTestCheckDumpFromOtherNode(1, 2);
    }

    /** */
    @Test
    public void testCheckDumpFromOtherNode_multiNode_errorWrongHash() throws Exception {
        doTestCheckDumpFromOtherNode(3, 2);
    }

    /** */
    private void doTestCheckDumpFromOtherNode(int nodes, int errorType) throws Exception {
        IgniteEx ign = startGrids(nodes);

        CacheConfiguration<Object, Object> ccfg = defaultCacheConfiguration()
            .setAffinity(new RendezvousAffinityFunction().setPartitions(20))
            .setBackups(nodes - 1);

        ign.createCache(ccfg);

        for (int i = 0; i < KEYS_CNT; ++i)
            ign.cache(DEFAULT_CACHE_NAME).put(i, USER_FACTORY.apply(i));

        SnapshotFileTree sft = snapshotFileTree(grid(nodes - 1), DMP_NAME);

        ign.snapshot().createDump(DMP_NAME, null).get(getTestTimeout());

        stopAllGrids();

        cleanPersistenceDir(true);

        if (errorType == 1) {
            File part = sft.dumpPartition(ccfg, 13, false);

            assertTrue(part.exists());
            assertTrue(part.delete());
        }
        else if (errorType == 2) {
            File part = sft.dumpPartition(ccfg, 13, false);

            assertTrue(part.exists());
            assertTrue(part.length() > HEADER_SZ);

            try (RandomAccessFile raf = new RandomAccessFile(part, "rw")) {
                raf.seek(HEADER_SZ);

                byte first = raf.readByte();

                raf.seek(HEADER_SZ);

                raf.write(first - 1);
            }
        }

        ign = startGrid(nodes + 1);

        SnapshotPartitionsVerifyResult res =
            ign.context().cache().context().snapshotMgr().checkSnapshot(DMP_NAME, null).get(getTestTimeout());

        if (errorType == 0) {
            assertTrue(F.isEmpty(res.exceptions()));
        }
        else if (errorType == 1) {
            Exception err = res.exceptions().get(ign.localNode());

            assertNotNull(err);
            assertTrue(err.getMessage().contains("Snapshot data doesn't contain required cache group partition"));
        }
        else if (errorType == 2) {
            Exception err = res.exceptions().get(ign.localNode());

            assertNotNull(err);
            assertTrue(err.getCause().getCause().getMessage().contains("Data corrupted"));

        }
        else
            fail("Unknown errorType: " + errorType);

    }

    /** */
    private void doTestDumpRawData(boolean dataCustomLocation, boolean dumpAbsPath) throws Exception {
        IgniteEx ign = startGrids(3);

        IgniteEx cli = startClientGrid(G.allGrids().size());

        CacheConfiguration<Object, Object> ccfg = defaultCacheConfiguration();

        if (dataCustomLocation)
            ccfg.setStoragePaths(CUSTOM_LOCATION);

        cli.createCache(ccfg);

        for (int i = 0; i < KEYS_CNT; ++i)
            cli.cache(DEFAULT_CACHE_NAME).put(i, USER_FACTORY.apply(i));

        String dumpPath = null;

        if (dumpAbsPath) {
            dumpPath = new File(U.defaultWorkDirectory(), DUMP_CUSTOM_LOCATION).getAbsolutePath();

            ign.context().cache().context().snapshotMgr().createSnapshot(
                DMP_NAME,
                dumpPath,
                null,
                false,
                false,
                true,
                false,
                false,
                false,
                false
            ).get();
        }
        else
            cli.snapshot().createDump(DMP_NAME, null).get();

        AtomicBoolean keepRaw = new AtomicBoolean();
        AtomicBoolean keepBinary = new AtomicBoolean();

        DumpConsumer cnsmr = new DumpConsumer() {
            @Override public void start() {
                // No-op.
            }

            @Override public void onMappings(Iterator<TypeMapping> mappings) {
                // No-op.
            }

            @Override public void onTypes(Iterator<BinaryType> types) {
                // No-op.
            }

            @Override public void onCacheConfigs(Iterator<StoredCacheData> caches) {
                // No-op.
            }

            @Override public void onPartition(int grp, int part, Iterator<DumpEntry> data) {
                data.forEachRemaining(de -> {
                    if (keepRaw.get()) {
                        assertTrue(de.key() instanceof KeyCacheObject);
                        assertTrue(de.value() instanceof CacheObject);
                    }
                    else {
                        assertTrue(de.key() instanceof Integer);

                        if (keepBinary.get())
                            assertTrue(de.value() instanceof BinaryObject);
                        else
                            assertTrue(de.value() instanceof User);
                    }
                });
            }

            @Override public void stop() {
                // No-op.
            }
        };

        for (boolean raw : Arrays.asList(true, false)) {
            for (boolean binary : Arrays.asList(true, false)) {
                keepRaw.set(raw);
                keepBinary.set(binary);

                new DumpReader(
                    new DumpReaderConfiguration(
                        DMP_NAME,
                        dumpPath,
                        ign.configuration(),
                        cnsmr,
                        DFLT_THREAD_CNT,
                        DFLT_TIMEOUT,
                        true,
                        keepBinary.get(),
                        keepRaw.get(),
                        null,
                        null,
                        false,
                        null
                    ),
                    log
                ).run();
            }
        }
    }

    /** Checks a dump when it is created with the data streamer just after a restart. */
    @Test
    public void testDumpAfterRestartWithStreamer() throws Exception {
        doTestDumpAfterRestart(true, false);
    }

    /** Checks a dump when it is created with the data streamer just after a restart. */
    @Test
    public void testDumpAfterRestartWithStreamerCustomLocation() throws Exception {
        doTestDumpAfterRestart(true, true);
    }

    /** Checks a dump when it is created just after a restart. */
    @Test
    public void testDumpAfterRestart() throws Exception {
        doTestDumpAfterRestart(false, false);
    }

    /** Checks a dump when it is created just after a restart. */
    @Test
    public void testDumpAfterRestartCustomLocation() throws Exception {
        doTestDumpAfterRestart(false, true);
    }

    /** Doest dump test when it is created just after restart. */
    private void doTestDumpAfterRestart(boolean useDataStreamer, boolean dataCustomLocation) throws Exception {
        persistence = true;

        int nodes = 2;

        IgniteEx ign0 = startGrids(nodes);

        ign0.cluster().state(ClusterState.ACTIVE);

        CacheConfiguration<Object, Object> ccfg = defaultCacheConfiguration();

        if (dataCustomLocation)
            ccfg.setStoragePaths(CUSTOM_LOCATION);

        ign0.createCache(ccfg);

        try (IgniteDataStreamer<Integer, String> ds = ign0.dataStreamer(DEFAULT_CACHE_NAME)) {
            IgniteCache<Integer, String> cache = ign0.cache(DEFAULT_CACHE_NAME);

            for (int i = 0; i < KEYS_CNT; ++i) {
                if (useDataStreamer)
                    ds.addData(i, "" + i);
                else
                    cache.put(i, "" + i);
            }
        }

        stopAllGrids(false);

        IgniteEx ign1 = startGrids(nodes);

        ign1.cluster().state(ClusterState.ACTIVE);

        ign1.snapshot().createDump(DMP_NAME, Collections.singletonList(DEFAULT_CACHE_NAME)).get(getTestTimeout());

        ign1.destroyCache(DEFAULT_CACHE_NAME);

        new DumpReader(new DumpReaderConfiguration(DMP_NAME, null, ign1.configuration(), new DumpConsumer() {
            @Override public void start() {
                // No-op.
            }

            @Override public void onMappings(Iterator<TypeMapping> mappings) {
                // No-op.
            }

            @Override public void onTypes(Iterator<BinaryType> types) {
                // No-op.
            }

            @Override public void onCacheConfigs(Iterator<StoredCacheData> caches) {
                caches.forEachRemaining(cacheData -> ign1.createCache(cacheData.config()));
            }

            @Override public void onPartition(int grp, int part, Iterator<DumpEntry> data) {
                data.forEachRemaining(de ->
                    ign1.cache(ign1.context().cache().cacheDescriptor(de.cacheId()).cacheName()).put(de.key(), de.value())
                );
            }

            @Override public void stop() {
                // No-op.
            }
        }), log).run();

        IgniteCache<Integer, String> cache = ign1.cache(DEFAULT_CACHE_NAME);

        assertNotNull(cache);
        assertEquals(KEYS_CNT, cache.size());

        for (int i = 0; i < KEYS_CNT; ++i)
            assertEquals(i + "", cache.get(i));
    }

    /** */
    @Test
    public void testSnapshotDirectoryCreatedLazily() throws Exception {
        try (IgniteEx ign = startGrid()) {
            NodeFileTree ft = ign.context().pdsFolderResolver().fileTree();

            assertFalse(ft.snapshotsRoot() + " must created lazily for in-memory node", ft.snapshotsRoot().exists());

            for (File tmpRoot : ft.snapshotsTempRoots())
                assertFalse(tmpRoot + " must created lazily for in-memory node", tmpRoot.exists());
        }
    }

    /** */
    @Test
    public void testDumpFailIfNoCaches() throws Exception {
        try (IgniteEx ign = startGrid()) {
            ign.cluster().state(ClusterState.ACTIVE);

            assertThrows(
                null,
                () -> ign.snapshot().createDump("dump", null).get(),
                IgniteException.class,
                "Dump operation has been rejected. No cache group defined in cluster"
            );
        }
    }

    /** */
    @Test
    public void testUnreadyDumpCleared() throws Exception {
        IgniteEx ign = (IgniteEx)startGridsMultiThreaded(2);

        ign.cluster().state(ClusterState.ACTIVE);

        IgniteCache<Integer, Integer> cache = ign.createCache(DEFAULT_CACHE_NAME);

        IntStream.range(0, KEYS_CNT).forEach(i -> cache.put(i, i));

        ign.snapshot().createDump(DMP_NAME, null).get(getTestTimeout());

        List<SnapshotFileTree> sfts = G.allGrids().stream()
            .filter(n -> !n.configuration().isClientMode())
            .map(n -> snapshotFileTree(((IgniteEx)n), DMP_NAME))
            .collect(Collectors.toList());

        stopAllGrids();

        Dump dump = new Dump(ign.context(), sfts, DumpReader.metadata(F.first(sfts).root()), true, false, null, log);

        SnapshotFileTree sft = F.first(dump.fileTrees());

        assertTrue(sft.dumpLock().createNewFile());

        lsnr = LogListener.matches("Found locked dump dir. " +
            "This means, dump creation not finished prior to node fail. " +
            "Directory will be deleted: " + sft.nodeStorage().getAbsolutePath()).build();

        startGridsMultiThreaded(1);

        assertFalse(sft.nodeStorage().exists());
        assertTrue(lsnr.check());
    }

    /** */
    @Test
    public void testDumpIteratorFaileOnWrongCrc() throws Exception {
        try (IgniteEx ign = startGrid()) {
            ign.cluster().state(ClusterState.ACTIVE);

            IgniteCache<Integer, Integer> cache = ign.createCache(DEFAULT_CACHE_NAME);

            for (int key : partitionKeys(cache, 0, KEYS_CNT, 0))
                cache.put(key, key);

            ign.snapshot().createDump(DMP_NAME, null).get();

            Dump dump = dump(ign, DMP_NAME);

            List<SnapshotFileTree> sfts = dump.fileTrees();

            assertNotNull(sfts);
            assertEquals(1, sfts.size());

            NodeFileTree sft = sfts.get(0);

            File cacheDumpDir = sft.defaultCacheStorage(cache.getConfiguration(CacheConfiguration.class));

            assertTrue(cacheDumpDir.exists());

            Set<File> dumpFiles = Arrays.asList(cacheDumpDir.listFiles()).stream()
                .filter(f -> {
                    try {
                        return Files.size(f.toPath()) > 0;
                    }
                    catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                })
                .collect(Collectors.toSet());

            String partDumpName = dumpPartFileName(0, false);

            assertTrue(dumpFiles.stream().anyMatch(NodeFileTree::cacheConfigFile));
            assertTrue(dumpFiles.stream().anyMatch(f -> f.getName().equals(partDumpName)));

            try (FileChannel fc = FileChannel.open(Paths.get(cacheDumpDir.getAbsolutePath(), partDumpName), READ, WRITE)) {
                fc.position(HEADER_SZ); // Skip first entry header.

                int bufSz = 5;

                ByteBuffer buf = ByteBuffer.allocate(bufSz);

                assertEquals(bufSz, fc.read(buf));

                buf.position(0);

                // Increment first five bytes in dumped entry.
                for (int i = 0; i < bufSz; i++) {
                    byte b = buf.get();
                    b++;
                    buf.position(i);
                    buf.put(b);
                }

                fc.position(HEADER_SZ);

                buf.rewind();
                fc.write(buf);
            }

            assertThrows(
                null,
                () -> dump.iterator(sfts.get(0).folderName(), CU.cacheId(DEFAULT_CACHE_NAME), 0, null).next(),
                IgniteException.class,
                "Data corrupted"
            );
        }
    }

    /** */
    @Test
    public void testCheckFailOnCorruptedData() throws Exception {
        IgniteEx ign = (IgniteEx)startGridsMultiThreaded(2);

        IgniteCache<Integer, Integer> cache = ign.createCache(new CacheConfiguration<Integer, Integer>()
            .setName(DEFAULT_CACHE_NAME)
            .setBackups(1)
            .setAtomicityMode(CacheAtomicityMode.ATOMIC));

        IntStream.range(0, KEYS_CNT).forEach(i -> cache.put(i, i));

        int corruptedPart = 1;
        int corruptedKey = partitionKeys(cache, corruptedPart, 1, 0).get(0);

        cache.put(corruptedKey, corruptedKey);

        IgniteInternalCache<Integer, Object> cachex = ign.cachex(DEFAULT_CACHE_NAME);

        GridCacheVersionManager mgr = cachex.context().shared().versions();

        GridCacheAdapter<Integer, Integer> adapter = (GridCacheAdapter<Integer, Integer>)cachex.<Integer, Integer>cache();

        GridCacheEntryEx entry = adapter.entryEx(corruptedKey);

        entry.innerUpdate(
            mgr.next(entry.context().kernalContext().discovery().topologyVersion()),
            ign.localNode().id(),
            ign.localNode().id(),
            GridCacheOperation.UPDATE,
            new UserCacheObjectImpl(corruptedKey + 1, null),
            null,
            false,
            false,
            false,
            false,
            false,
            null,
            false,
            false,
            false,
            false,
            false,
            AffinityTopologyVersion.NONE,
            null,
            GridDrType.DR_NONE,
            0,
            0,
            null,
            false,
            false,
            null,
            null,
            null,
            null,
            false);

        ign.snapshot().createDump(DMP_NAME, null).get();

        String out = invokeCheckCommand(ign, DMP_NAME);

        assertContains(
            null,
            out,
            "Conflict partition: PartitionKey [grpId=" + CU.cacheId(DEFAULT_CACHE_NAME) +
                ", grpName=" + DEFAULT_CACHE_NAME +
                ", partId=" + corruptedPart + "]"
        );

        String verPattern = "partVerHash=(-)?[0-9]+";
        String hashPattern = "partHash=(-)?[0-9]+";

        Matcher m = Pattern.compile(verPattern).matcher(out);

        assertTrue(m.find());
        String ver0 = out.substring(m.start(), m.end());

        assertTrue(m.find());
        String ver1 = out.substring(m.start(), m.end());

        assertFalse(m.find());

        m = Pattern.compile(hashPattern).matcher(out);

        assertTrue(m.find());
        String hash0 = out.substring(m.start(), m.end());

        assertTrue(m.find());
        String hash1 = out.substring(m.start(), m.end());

        assertFalse(m.find());

        assertFalse(Objects.equals(ver0, ver1));
        assertFalse(Objects.equals(hash0, hash1));
    }

    /** */
    @Test
    public void testCancelDump() throws Exception {
        persistence = true;

        IgniteEx srv = startGrids(3);

        Collection<Integer> locEvts = ConcurrentHashMap.newKeySet();

        srv.events().localListen(e -> locEvts.add(e.type()), EVTS_CLUSTER_SNAPSHOT);

        IgniteEx startCli = startClientGrid(G.allGrids().size());

        IgniteEx killCli = startClientGrid(G.allGrids().size());

        startCli.cluster().state(ClusterState.ACTIVE);

        startCli.createCache(defaultCacheConfiguration());

        try (IgniteDataStreamer<Integer, Integer> ds = startCli.dataStreamer(DEFAULT_CACHE_NAME)) {
            for (int i = 0; i < 1000; i++)
                ds.addData(i, i);
        }

        doSnapshotCancellationTest(true, startCli, Collections.singletonList(srv),
            srv.cache(DEFAULT_CACHE_NAME), snpName -> killCli.snapshot().cancelSnapshot(snpName).get());

        waitForCondition(() -> locEvts.containsAll(Arrays.asList(EVT_CLUSTER_SNAPSHOT_STARTED, EVT_CLUSTER_SNAPSHOT_FAILED)),
            getTestTimeout());
    }

    /** */
    @Test
    public void testCustomLocation() throws Exception {
        doTestCustomLocation(false);
    }

    /** */
    @Test
    public void testCustomLocationWithDataCustomLocation() throws Exception {
        doTestCustomLocation(true);
    }

    /** */
    private void doTestCustomLocation(boolean dataCustomLocation) throws Exception {
        try (IgniteEx ign = startGrid()) {
            CacheConfiguration<Integer, Integer> ccfg = new CacheConfiguration<Integer, Integer>()
                .setName("test-cache-0")
                .setBackups(1)
                .setAtomicityMode(CacheAtomicityMode.ATOMIC);

            if (dataCustomLocation)
                ccfg.setStoragePaths(CUSTOM_LOCATION);

            IgniteCache<Integer, Integer> cache = ign.createCache(ccfg);

            IntStream.range(0, KEYS_CNT).forEach(i -> cache.put(i, i));

            File snpDir = U.resolveWorkDirectory(U.defaultWorkDirectory(), "ex_snapshots", true);

            assertTrue(U.delete(snpDir));

            ign.context().cache().context().snapshotMgr().createSnapshot(
                DMP_NAME,
                snpDir.getAbsolutePath(),
                null,
                false,
                false,
                true,
                false,
                false,
                false,
                false
            ).get();

            NodeFileTree ft = ign.context().pdsFolderResolver().fileTree();

            assertFalse(
                "Standard snapshot directory must created lazily for in-memory node",
                ft.snapshotsRoot().exists()
            );

            for (File tmpRoot : ft.snapshotsTempRoots())
                assertFalse("Temporary snapshot directory must created lazily for in-memory node", tmpRoot.exists());

            assertTrue(snpDir.exists());

            assertEquals(
                "The check procedure has finished, no conflicts have been found.\n\n",
                invokeCheckCommand(ign, DMP_NAME, snpDir.getAbsolutePath())
            );
        }
    }

    /** */
    @Test
    public void testCheckOnEmptyNode() throws Exception {
        String id = "test";

        IgniteEx ign = startGrid(getConfiguration(id).setConsistentId(id));

        IgniteCache<Integer, Integer> cache = ign.createCache(new CacheConfiguration<Integer, Integer>()
            .setName("test-cache-0")
            .setBackups(1)
            .setAtomicityMode(CacheAtomicityMode.ATOMIC));

        IgniteCache<Integer, User> cache2 = ign.createCache(new CacheConfiguration<Integer, User>()
            .setName("users")
            .setBackups(1)
            .setAtomicityMode(CacheAtomicityMode.ATOMIC));

        IntStream.range(0, KEYS_CNT).forEach(i -> {
            cache.put(i, i);
            cache2.put(i, USER_FACTORY.apply(i));
        });

        ign.snapshot().createDump(DMP_NAME, null).get();

        assertEquals("The check procedure has finished, no conflicts have been found.\n\n", invokeCheckCommand(ign, DMP_NAME));

        stopAllGrids();

        cleanPersistenceDir(true);

        ListeningTestLogger testLog = new ListeningTestLogger(log);

        LogListener lsnr = LogListener.matches("Unknown cache groups will not be included in snapshot").build();

        testLog.registerListener(lsnr);

        ign = startGrid(getConfiguration(id).setConsistentId(id).setGridLogger(testLog));

        assertEquals("The check procedure has finished, no conflicts have been found.\n\n", invokeCheckCommand(ign, DMP_NAME));

        ign.createCache(DEFAULT_CACHE_NAME).put(1, 1);

        ign.snapshot().createDump(DMP_NAME + "2", Arrays.asList(DEFAULT_CACHE_NAME, "non-existing-group")).get();

        assertTrue(lsnr.check());
    }

    /** */
    @Test
    public void testCompareRawWithCompressedCacheDumps() throws Exception {
        String id = "test";

        IgniteEx ign = startGrid(getConfiguration(id).setConsistentId(id));

        int parts = 20;

        CacheConfiguration<Integer, Integer> ccfg = new CacheConfiguration<Integer, Integer>()
            .setName(CACHE_0)
            .setAffinity(new RendezvousAffinityFunction().setPartitions(parts));

        IgniteCache<Integer, Integer> cache = ign.createCache(ccfg);

        IntStream.range(0, KEYS_CNT).forEach(i -> cache.put(i, i));

        String rawDump = "rawDump";
        String zipDump = "zipDump";

        ign.context().cache().context().snapshotMgr()
            .createSnapshot(rawDump, null, null, false, true, true, false, false, false, false).get();

        ign.context().cache().context().snapshotMgr()
            .createSnapshot(zipDump, null, null, false, true, true, true, false, false, false).get();

        assertEquals("The check procedure has finished, no conflicts have been found.\n\n", invokeCheckCommand(ign, rawDump));

        assertEquals("The check procedure has finished, no conflicts have been found.\n\n", invokeCheckCommand(ign, zipDump));

        stopAllGrids();

        SnapshotFileTree rawFt = snapshotFileTree(ign, rawDump);
        SnapshotFileTree zipFt = snapshotFileTree(ign, zipDump);

        Map<Integer, Long> rawSizes = Arrays
            .stream(rawFt.cacheStorages(ccfg))
            .flatMap(cs -> Arrays.stream(cs.listFiles()))
            .filter(f -> !NodeFileTree.cacheConfigFile(f))
            .peek(f -> assertTrue(SnapshotFileTree.dumpPartitionFile(f, false)))
            .collect(Collectors.toMap(NodeFileTree::partId, File::length));

        Map<Integer, Long> zipSizes = Arrays
            .stream(zipFt.cacheStorages(ccfg))
            .flatMap(cs -> Arrays.stream(cs.listFiles()))
            .filter(f -> !NodeFileTree.cacheConfigFile(f))
            .peek(f -> assertTrue(SnapshotFileTree.dumpPartitionFile(f, true)))
            .collect(Collectors.toMap(NodeFileTree::partId, File::length));

        assertEquals(parts, rawSizes.keySet().size());

        assertEquals("Different set of partitions", rawSizes.keySet(), zipSizes.keySet());

        zipSizes.keySet().forEach( p -> assertTrue("Compressed partition " + p + " file size should not be zero", zipSizes.get(p) > 0));

        rawSizes.keySet().forEach( p ->
            assertTrue("Compressed size " + zipSizes.get(p) + " should be smaller than raw size " + rawSizes.get(p),
                rawSizes.get(p) > zipSizes.get(p)
            )
        );

        IntStream.range(0, parts).forEach(i -> {
            try {
                File rawFile = rawFt.dumpPartition(ccfg, i, false);
                File zipFile = zipFt.dumpPartition(ccfg, i, true);

                byte[] rawFileContent = Files.readAllBytes(rawFile.toPath());

                ZipInputStream zis = new ZipInputStream(new FileInputStream(zipFile));

                assertEquals(dumpPartFileName(i, false), zis.getNextEntry().getName());

                byte[] zipFileContent = IOUtils.toByteArray(zis);

                assertEqualsArraysAware("Files should have same data " + rawFile + " and " + zipFile, rawFileContent, zipFileContent);
            }
            catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
    }

    /** */
    @Test
    public void testDumpEntryConflictVersion() throws Exception {
        IgniteConfiguration cfg = getConfiguration("test").setPluginProviders(new AbstractTestPluginProvider() {
            @Override public String name() {
                return "ConflictResolverProvider";
            }

            @Override public CachePluginProvider createCacheProvider(CachePluginContext ctx) {
                if (!ctx.igniteCacheConfiguration().getName().equals(DEFAULT_CACHE_NAME))
                    return null;

                return new AbstractCachePluginProvider() {
                    @Override public @Nullable Object createComponent(Class cls) {
                        if (cls != CacheConflictResolutionManager.class)
                            return null;

                        return new TestCacheConflictResolutionManager();
                    }
                };
            }
        });

        IgniteEx ign = startGrid(cfg);

        IgniteCache<Integer, Integer> cache = ign.createCache(new CacheConfiguration<Integer, Integer>()
            .setName(DEFAULT_CACHE_NAME)
            .setAffinity(new RendezvousAffinityFunction().setPartitions(3))
        );

        int topVer = 42;
        int dataCenterId = 31;
        int nodeOrder = 13;

        Map<KeyCacheObject, GridCacheDrInfo> drMap = new HashMap<>();

        IgniteInternalCache<Integer, Integer> intCache = ign.cachex(cache.getName());

        for (int i = 0; i < KEYS_CNT; i++) {
            KeyCacheObject key = new KeyCacheObjectImpl(i, null, intCache.affinity().partition(i));
            CacheObject val = new CacheObjectImpl(i, null);

            val.marshal(intCache.context().cacheObjectContext());

            drMap.put(key, new GridCacheDrInfo(val, new GridCacheVersion(topVer, i, nodeOrder, dataCenterId)));
        }

        intCache.putAllConflict(drMap);

        ign.snapshot().createDump(DMP_NAME, null).get(getTestTimeout());

        TestDumpConsumer cnsmr = new TestDumpConsumer() {
            @Override public void onPartition(int grp, int part, Iterator<DumpEntry> data) {
                data.forEachRemaining(e -> {
                    int key = (int)e.key();
                    int val = (int)e.value();

                    assertNotNull(e.version());

                    CacheEntryVersion conflictVer = e.version().otherClusterVersion();

                    assertNotNull(conflictVer);
                    assertEquals(topVer, conflictVer.topologyVersion());
                    assertEquals(nodeOrder, conflictVer.nodeOrder());
                    assertEquals(dataCenterId, conflictVer.clusterId());
                    assertEquals(key, val);
                    assertEquals(key, conflictVer.order());
                });
            }
        };

        new DumpReader(
            new DumpReaderConfiguration(
                DMP_NAME,
                null,
                ign.configuration(),
                cnsmr,
                DFLT_THREAD_CNT,
                DFLT_TIMEOUT,
                true,
                false,
                false,
                null,
                null,
                false,
                null
            ),
            log
        ).run();

        cnsmr.check();
    }

    /** */
    @Test
    public void testCreateEncryptedFail() throws Exception {
        BiConsumer<IgniteEx, String> check = (ign, msg) -> assertThrows(null, () -> {
            ign.context().cache().context().snapshotMgr()
                .createSnapshot(DMP_NAME, null, null, false, false, true, false, true, false, false).get(getTestTimeout());
        }, IgniteException.class, msg);

        try (IgniteEx srv = startGrid()) {
            IgniteCache<Integer, Integer> cache = srv.createCache(DEFAULT_CACHE_NAME);
            IntStream.range(0, KEYS_CNT).forEach(i -> cache.put(i, i));

            IgniteEx cli = startClientGrid(1);

            check.accept(srv, "You have to configure custom EncryptionSpi implementation");
            check.accept(cli, "Snapshot has not been created");
        }
    }

    /** */
    @Test
    public void testReadEncrypted() throws Exception {
        File dumpDir;

        try (IgniteEx srv = startGrid(getConfiguration().setEncryptionSpi(encryptionSpi()))) {
            IgniteCache<Integer, byte[]> cache = srv.createCache(DEFAULT_CACHE_NAME);
            IntStream.range(0, KEYS_CNT).forEach(i -> {
                byte[] data = new byte[Math.max(Integer.BYTES, ThreadLocalRandom.current().nextInt((int)U.KB))];

                U.intToBytes(i, data, 0);

                cache.put(i, data);
            });

            srv.context().cache().context().snapshotMgr()
                .createSnapshot(DMP_NAME, null, null, false, false, true, false, true, false, false).get(getTestTimeout());

            dumpDir = snapshotFileTree(srv, DMP_NAME).root();
        }

        assertThrows(null, () -> new DumpReader(
            new DumpReaderConfiguration(
                null,
                dumpDir.getAbsolutePath(),
                null,
                new TestDumpConsumer() {
                    @Override public void onPartition(int grp, int part, Iterator<DumpEntry> data) {
                        data.forEachRemaining(e -> {
                            assert e != null;
                        });
                    }
                },
                DFLT_THREAD_CNT,
                DFLT_TIMEOUT,
                true,
                false,
                false,
                null,
                null,
                false,
                null
            ),
            log
        ).run(), IgniteException.class, "Encryption SPI required to read encrypted dump");

        assertThrowsAnyCause(
            null,
            () -> {
                EncryptionSpi encSpi = encryptionSpi();

                encSpi.setMasterKeyName(MASTER_KEY_NAME_2);

                new DumpReader(
                    new DumpReaderConfiguration(
                        null,
                        dumpDir.getAbsolutePath(),
                        null,
                        new TestDumpConsumer() {
                            @Override public void onPartition(int grp, int part, Iterator<DumpEntry> data) {
                                data.forEachRemaining(e -> {
                                    assert e != null;
                                });
                            }
                        },
                        DFLT_THREAD_CNT,
                        DFLT_TIMEOUT,
                        true,
                        false,
                        false,
                        null,
                        null,
                        false,
                        encSpi
                    ),
                    log
                ).run();

                return null;
            },
            IllegalStateException.class,
            "Dump '" + DMP_NAME + "' has different master key digest"
        );

        Map<Integer, Integer> dumpEntries = new HashMap<>();

        TestDumpConsumer cnsmr = new TestDumpConsumer() {
            @Override public void onPartition(int grp, int part, Iterator<DumpEntry> data) {
                data.forEachRemaining(e -> {
                    int v = U.bytesToInt((byte[])e.value(), 0);

                    dumpEntries.put((Integer)e.key(), v);
                });
            }
        };

        new DumpReader(
            new DumpReaderConfiguration(
                null,
                dumpDir.getAbsolutePath(),
                null,
                cnsmr,
                DFLT_THREAD_CNT,
                DFLT_TIMEOUT,
                true,
                false,
                false,
                null,
                null,
                false,
                encryptionSpi()
            ),
            log
        ).run();

        cnsmr.check();

        IntStream.range(0, KEYS_CNT).forEach(i -> assertEquals((Integer)i, dumpEntries.get(i)));
    }

    /** */
    @Test
    public void testDumpRateLimiter() throws Exception {
        try (IgniteEx ign = startGrid(0)) {
            ign.cluster().state(ClusterState.ACTIVE);

            byte[] val = new byte[(int)U.KB];
            ThreadLocalRandom.current().nextBytes(val);

            int keysCnt = 10;

            for (int i = 0; i < keysCnt; i++)
                ign.getOrCreateCache(DEFAULT_CACHE_NAME).put(i, val);

            ign.context().distributedConfiguration()
                .property(SNAPSHOT_TRANSFER_RATE_DMS_KEY)
                .propagate(U.KB);

            IgniteFuture<Void> fut = ign.snapshot().createDump(DMP_NAME, null);

            IgniteSnapshotManager snpMgr = ign.context().cache().context().snapshotMgr();

            assertTrue(GridTestUtils.waitForCondition(() ->
                snpMgr.currentSnapshotTask(CreateDumpFutureTask.class) != null, 10_000, 10));

            CreateDumpFutureTask task = snpMgr.currentSnapshotTask(CreateDumpFutureTask.class);

            List<Long> processedVals = new ArrayList<>();

            assertTrue(GridTestUtils.waitForCondition(() -> {
                processedVals.add(task.processedSize());

                return fut.isDone();
            }, getTestTimeout(), 100));

            assertTrue("Expected distinct values: " + processedVals,
                processedVals.stream().mapToLong(v -> v).distinct().count() >= keysCnt);

            assertTrue("Expected sorted values: " + processedVals,
                F.isSorted(processedVals.stream().mapToLong(v -> v).toArray()));
        }
    }

    /** */
    @Test
    public void testConfigOnlySnapshotThrows() throws Exception {
        try (IgniteEx ign = startGrid(0)) {
            ign.cluster().state(ClusterState.ACTIVE);

            IgniteCache<Integer, Integer> c = ign.createCache(DEFAULT_CACHE_NAME);

            IntStream.range(0, 10).forEach(i -> c.put(i, i));

            IgniteSnapshotManager snpMgr = ign.context().cache().context().snapshotMgr();

            assertThrows(
                null,
                () -> {
                    snpMgr.createSnapshot(
                        DMP_NAME,
                        null,
                        null,
                        false,
                        false,
                        false,
                        false,
                        false,
                        false,
                        true
                    );
                },
                IgniteException.class,
                "Config only supported only for dump"
            );
        }
    }

    /** */
    @Test
    public void testDumpReaderDebugLogsGroupName() throws Exception {
        checkDumpReaderDebugLogsGroupName(GRP, GRP, new String[]{GRP});
    }

    /** */
    @Test
    public void testDumpReaderDebugLogsNullableGroupName() throws Exception {
        checkDumpReaderDebugLogsGroupName(GRP, GRP, null);
    }

    /** */
    @Test
    public void testDumpReaderDebugLogsNoGroupName() throws Exception {
        checkDumpReaderDebugLogsGroupName(null, CACHE_0, null);
    }

    /** */
    @Test
    public void testDumpReaderSkipCopiesLogsGroupName() throws Exception {
        int parts = 4;
        String dumpName0 = "dump0";
        String dumpName1 = "dump1";

        File snapshotPath0 = Files.createTempDirectory("snapshots0").toFile();
        File snapshotPath1 = Files.createTempDirectory("snapshots1").toFile();
        File combinedDumpDir = Files.createTempDirectory("combined_dump").toFile();

        ListeningTestLogger testLog = new ListeningTestLogger(log);

        LogListener skipLsnr = LogListener.matches("Skip copy partition")
            .times(parts)
            .andMatches("grp=" + GRP)
            .build();

        testLog.registerListener(skipLsnr);

        try {
            IgniteEx node0 = startGrid(getConfiguration("node0")
                .setConsistentId("node0")
                .setSnapshotPath(snapshotPath0.getAbsolutePath())
                .setGridLogger(testLog));

            IgniteEx node1 = startGrid(getConfiguration("node1")
                .setConsistentId("node1")
                .setSnapshotPath(snapshotPath1.getAbsolutePath())
                .setGridLogger(testLog));

            node0.cluster().state(ClusterState.ACTIVE);

            CacheConfiguration<Integer, Integer> ccfg = new CacheConfiguration<Integer, Integer>()
                .setName(DEFAULT_CACHE_NAME)
                .setGroupName(GRP)
                .setBackups(1)
                .setAffinity(new RendezvousAffinityFunction().setPartitions(parts));

            IgniteCache<Integer, Integer> cache = node0.createCache(ccfg);

            IntStream.range(0, KEYS_CNT).forEach(i -> cache.put(i, i));

            node0.snapshot().createDump(dumpName0, null).get(getTestTimeout());

            U.sleep(100);

            node1.snapshot().createDump(dumpName1, null).get(getTestTimeout());

            File dumpDir0 = new File(snapshotPath0, dumpName0);
            File dumpDir1 = new File(snapshotPath1, dumpName1);

            U.copy(dumpDir0, combinedDumpDir, true);
            U.copy(dumpDir1, combinedDumpDir, true);

            DumpConsumer dummyConsumer = new DumpConsumer() {
                @Override public void start() {
                    // No-op.
                }

                @Override public void onMappings(Iterator<TypeMapping> mappings) {
                    // No-op.
                }

                @Override public void onTypes(Iterator<BinaryType> types) {
                    // No-op.
                }

                @Override public void onCacheConfigs(Iterator<StoredCacheData> caches) {
                    // No-op.
                }

                @Override public void onPartition(int grpId, int partId, Iterator<DumpEntry> data) {
                    // No-op.
                }

                @Override public void stop() {
                    // No-op.
                }
            };

            new DumpReader(
                new DumpReaderConfiguration(
                    null,
                    combinedDumpDir.getAbsolutePath(),
                    null,
                    dummyConsumer,
                    DFLT_THREAD_CNT,
                    DFLT_TIMEOUT,
                    false,
                    true,
                    true,
                    new String[]{GRP},
                    null,
                    true,
                    null
                ),
                testLog
            ).run();

            assertTrue(skipLsnr.check());
        }
        finally {
            U.delete(snapshotPath0);
            U.delete(snapshotPath1);
            U.delete(combinedDumpDir);
        }
    }

    /** */
    private void checkDumpReaderDebugLogsGroupName(
        @Nullable String cacheGroupName,
        String expectedLogGroup,
        @Nullable String[] grpNames
    ) throws Exception {
        String id = "test";
        setLoggerDebugLevel();
        ListeningTestLogger testLog = new ListeningTestLogger(log);

        LogListener errLsnr = LogListener.matches("Error consuming partition").andMatches("grp=" + expectedLogGroup).build();
        LogListener cnsmLsnr = LogListener.matches("Consuming partition").andMatches("grp=" + expectedLogGroup).build();

        testLog.registerListener(errLsnr);
        testLog.registerListener(cnsmLsnr);

        IgniteEx ign = startGrid(getConfiguration(id).setConsistentId(id).setGridLogger(testLog));
        ign.cluster().state(ClusterState.ACTIVE);

        CacheConfiguration<Integer, Integer> ccfg = new CacheConfiguration<Integer, Integer>()
            .setName(CACHE_0)
            .setBackups(1)
            .setAffinity(new RendezvousAffinityFunction().setPartitions(3));

        if (cacheGroupName != null)
            ccfg.setGroupName(cacheGroupName);

        IgniteCache<Integer, Integer> cache = ign.createCache(ccfg);
        IntStream.range(0, KEYS_CNT).forEach(i -> cache.put(i, i));

        ign.snapshot().createDump(DMP_NAME, null).get(getTestTimeout());

        TestDumpConsumer cnsmr = new TestDumpConsumer() {
            @Override public void onPartition(int grp, int part, Iterator<DumpEntry> data) {
                throw new RuntimeException("trigger error log");
            }
        };

        assertThrows(null, () -> new DumpReader(
            new DumpReaderConfiguration(
                DMP_NAME,
                null,
                ign.configuration(),
                cnsmr,
                DFLT_THREAD_CNT,
                DFLT_TIMEOUT,
                true,
                true,
                false,
                grpNames,
                null,
                false,
                null
            ),
            testLog
        ).run(), RuntimeException.class, "trigger error log");

        assertTrue("Log with group name not found", errLsnr.check());
        assertTrue("Consuming with group name not found", cnsmLsnr.check());
    }

    /** */
    public class TestCacheConflictResolutionManager<K, V> extends GridCacheManagerAdapter<K, V>
        implements CacheConflictResolutionManager<K, V> {

        /** {@inheritDoc} */
        @Override public CacheVersionConflictResolver conflictResolver() {
            return new CacheVersionConflictResolver() {
                @Override public <K, V> GridCacheVersionConflictContext<K, V> resolve(
                    CacheObjectValueContext ctx,
                    GridCacheVersionedEntryEx<K, V> oldEntry,
                    GridCacheVersionedEntryEx<K, V> newEntry,
                    boolean atomicVerComparator
                ) {
                    GridCacheVersionConflictContext res = new GridCacheVersionConflictContext<>(ctx, oldEntry, newEntry);

                    res.useNew();

                    return res;
                }
            };
        }
    }
}

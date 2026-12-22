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

package org.apache.ignite.internal.processors.cache.persistence.snapshot;

import java.io.File;
import java.io.Serializable;
import java.nio.file.DirectoryStream;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteDataStreamer;
import org.apache.ignite.IgniteException;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.client.ClientConnectionException;
import org.apache.ignite.client.Config;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.compute.ComputeJobResult;
import org.apache.ignite.compute.ComputeTaskFuture;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.GridJobExecuteRequest;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.internal.TestRecordingCommunicationSpi;
import org.apache.ignite.internal.management.SystemViewCommandArg;
import org.apache.ignite.internal.management.SystemViewTask;
import org.apache.ignite.internal.management.SystemViewTaskResult;
import org.apache.ignite.internal.management.api.NoArg;
import org.apache.ignite.internal.management.snapshot.SnapshotStatusTask;
import org.apache.ignite.internal.management.snapshot.SnapshotStatusTask.SnapshotOperation;
import org.apache.ignite.internal.management.snapshot.SnapshotStatusTask.SnapshotOperationStatus;
import org.apache.ignite.internal.management.snapshot.SnapshotStatusTask.SnapshotPendingStatus;
import org.apache.ignite.internal.processors.rollingupgrade.AbstractRollingUpgradeTest;
import org.apache.ignite.internal.processors.rollingupgrade.feature.IgniteCoreFeatureSet;
import org.apache.ignite.internal.processors.rollingupgrade.feature.IgniteFeatureSet;
import org.apache.ignite.internal.processors.task.GridInternal;
import org.apache.ignite.internal.util.distributed.SingleNodeMessage;
import org.apache.ignite.internal.util.typedef.F;
import org.apache.ignite.internal.util.typedef.G;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.internal.visor.VisorTaskArgument;
import org.apache.ignite.internal.visor.VisorTaskResult;
import org.apache.ignite.lang.IgniteFuture;
import org.apache.ignite.lang.IgniteProductVersion;
import org.apache.ignite.testframework.ListeningTestLogger;
import org.apache.ignite.testframework.LogListener;
import org.jetbrains.annotations.Nullable;
import org.junit.Test;

import static java.nio.file.Files.newDirectoryStream;
import static org.apache.ignite.internal.TestRecordingCommunicationSpi.spi;
import static org.apache.ignite.internal.processors.rollingupgrade.feature.AbstractRollingUpgradeManagementApiTest.withCoreVersion;
import static org.apache.ignite.internal.processors.rollingupgrade.feature.CoreFeatureRegistry.SNAPSHOT_CHECK_STATUS_FEATURE;
import static org.apache.ignite.internal.processors.rollingupgrade.feature.CoreFeatureRegistry.SNAPSHOT_PENDING_NODES_FEATURE;
import static org.apache.ignite.internal.util.distributed.DistributedProcess.DistributedProcessType.CHECK_SNAPSHOT_METAS;
import static org.apache.ignite.internal.util.distributed.DistributedProcess.DistributedProcessType.END_SNAPSHOT;
import static org.apache.ignite.testframework.GridTestUtils.assertThrowsAnyCause;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/** */
public class IgniteClusterSnapshotCheckStatusRollingUpgradeTest extends AbstractRollingUpgradeTest {
    /** */
    private static final int ALL_GRIDS = 4;

    /** */
    private static final int CLIENTS = 1;

    /** */
    private static final String SNP_NAME = "testSnapshot";

    /** First release with the collection of six-field snapshot statuses. */
    private static final String VER_2_19 = "2.19.0";

    /** */
    private static final LogListener DESERIALIZATION_FAILED_LSNR = LogListener.builder().andMatches(
        "Failed to deserialize the Ignite Management API command argument"
    ).build();

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        super.afterTest();

        cleanPersistenceDir();
    }

    /** {@inheritDoc} */
    @Override protected void beforeTest() throws Exception {
        super.beforeTest();

        cleanPersistenceDir();
    }

    /** {@inheritDoc} */
    @Override protected void cleanPersistenceDir() throws Exception {
        super.cleanPersistenceDir();

        // Clean all: also separated snapshot working directories.
        try (DirectoryStream<Path> files = newDirectoryStream(Paths.get(U.defaultWorkDirectory()))) {
            for (Path path : files)
                U.delete(path);
        }
    }

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName, String ver) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName, ver, snapshotFeatures(ver));

        cfg.setDataStorageConfiguration(
            new DataStorageConfiguration()
                .setDefaultDataRegionConfiguration(
                    new DataRegionConfiguration()
                        .setPersistenceEnabled(true)
                        .setMaxSize(DataStorageConfiguration.DFLT_DATA_REGION_INITIAL_SIZE))
        );

        cfg.setWorkDirectory(new File(U.defaultWorkDirectory(), igniteInstanceName).getAbsolutePath());

        cfg.setGridLogger(new ListeningTestLogger(log, DESERIALIZATION_FAILED_LSNR));

        return cfg;
    }

    /** The generic 2.19 fixture models only features 0 and 1. The release also includes snapshot check status. */
    private static IgniteCoreFeatureSet snapshotFeatures(String ver) throws Exception {
        if (!VER_2_19.equals(ver))
            return createCoreFeatureSet(ver);

        IgniteFeatureSet features = IgniteFeatureSet.buildFrom(readDeclaredCoreFeatures(MASTER_VER_REF).stream()
            .filter(f -> f.id() <= SNAPSHOT_CHECK_STATUS_FEATURE.id())
            .toList());

        return new IgniteCoreFeatureSet(IgniteProductVersion.fromString(ver), features);
    }

    /** */
    @Test
    public void testClientOfThePreviousVersionWithCreateInProgress() throws Exception {
        doTestDifferentClusterAndClientVersions(MASTER_VER_REF, "2.18.0");
    }

    /** */
    @Test
    public void testClientOfTheNextVersionRejected() throws Exception {
        for (int i = 0; i < ALL_GRIDS - CLIENTS; i++)
            startGrid(i, VER_2_19, false);

        DESERIALIZATION_FAILED_LSNR.reset();

        assertThrowsAnyCause(
            log,
            () -> snapshotStatusTaskWithClient(MASTER_VER_REF, nodeId(0)),
            ClientConnectionException.class,
            "Channel is closed");

        assertTrue(DESERIALIZATION_FAILED_LSNR.check(getTestTimeout()));
    }

    /** */
    private void doTestDifferentClusterAndClientVersions(String clusterVer, String clientVer) throws Exception {
        for (int i = 0; i < ALL_GRIDS - CLIENTS; i++)
            startGrid(i, clusterVer, false);

        grid(0).cluster().state(ClusterState.ACTIVE);

        createCache(0);

        snp(0).createSnapshot("testSnapshotToCheck").get(getTestTimeout());

        for (int i = 0; i < ALL_GRIDS - CLIENTS; i++) {
            spi(grid(i)).blockMessages((node, msg) ->
                msg instanceof SingleNodeMessage<?> snm &&
                    (snm.type() == END_SNAPSHOT.ordinal() || snm.type() == CHECK_SNAPSHOT_METAS.ordinal()));
        }

        int checkNodeIdx = 1;

        IgniteInternalFuture<SnapshotPartitionsVerifyResult> checkFut = snp(checkNodeIdx).checkSnapshot("testSnapshotToCheck", null);
        IgniteFuture<Void> createFut = snp(0).createSnapshot(SNP_NAME);

        try {
            assertTrue(waitForCondition(
                () -> snp(checkNodeIdx).isSnapshotCreating() && snp(checkNodeIdx).isSnapshotChecking("testSnapshotToCheck"), 10_000L));

            SnapshotStatusTask.SnapshotStatus status = snapshotStatusTaskWithClient(clientVer, nodeId(0));

            assertEquals(SnapshotOperation.CREATE, status.operation());
            assertEquals(SNP_NAME, status.name());
            assertEquals(ALL_GRIDS - CLIENTS, status.progress().size());

            Collection<SnapshotOperationStatus> statuses = snapshotStatusTaskWithClient(VER_2_19, nodeId(0));

            assertEquals(2, statuses.size());
            assertEquals(SnapshotOperationStatus.class, F.first(statuses).getClass());
            assertEquals(SnapshotOperationStatus.class, F.last(statuses).getClass());
            assertEquals(SnapshotOperation.CREATE, F.first(statuses).operation());
            assertEquals(SnapshotOperation.CHECK, F.last(statuses).operation());
            assertNull(F.first(statuses).coordinatorId());
            assertNull(F.first(statuses).pendingNodes());
        }
        finally {
            for (int i = 0; i < ALL_GRIDS - CLIENTS; i++)
                spi(grid(i)).stopBlock();
        }

        createFut.get(10_000L);
        checkFut.get(10_000L);
    }

    /** An in-flight status request keeps the feature set captured before the coordinator's job was dispatched. */
    @Test
    public void testPendingNodesDuringUpgrade() throws Exception {
        startGrid(0, VER_2_19);
        startGrid(1, VER_2_19);

        grid(0).cluster().state(ClusterState.ACTIVE);

        createCache(0);

        ru(0).enableVersionUpgrade();

        for (int idx : new int[] {1, 0}) {
            stopGrid(idx);
            startGrid(idx, MASTER_VER_REF);
            awaitPartitionMapExchange();

            int crdIdx = 1 - idx;

            TestRecordingCommunicationSpi spi = spi(grid(idx));

            spi.blockMessages((node, msg) -> msg instanceof SingleNodeMessage<?> snm &&
                snm.type() == END_SNAPSHOT.ordinal());

            IgniteFuture<Void> create = snp(crdIdx).createSnapshot(SNP_NAME + idx);

            try {
                assertTrue(spi.waitForBlocked(1, getTestTimeout()));
                assertTrue(isFeatureActive(grid(idx), SNAPSHOT_CHECK_STATUS_FEATURE));
                assertFalse(isFeatureActive(grid(idx), SNAPSHOT_PENDING_NODES_FEATURE));

                UUID reqId = ((SingleNodeMessage<?>)spi.blockedMessages().get(0).ioMessage().message()).processId();

                checkStatus(snapshotStatusTaskWithClient(VER_2_19, nodeId(crdIdx)), reqId, null, null);

                if (idx == 0)
                    checkActivationDuringStatus(idx, crdIdx, reqId);
            }
            finally {
                spi.stopBlock();
            }

            create.get(getTestTimeout());
        }
    }

    /** Delays the coordinator's job while the cluster activates the new feature. */
    private void checkActivationDuringStatus(int idx, int crdIdx, UUID reqId) throws Exception {
        VisorTaskArgument<NoArg> arg = new VisorTaskArgument<>(nodeId(idx), new NoArg(), false);

        spi(grid(idx)).blockMessages(GridJobExecuteRequest.class, grid(crdIdx).name());

        ComputeTaskFuture<VisorTaskResult<Serializable>> status =
            grid(idx).compute().executeAsync(SnapshotStatusTask.class, arg);

        // The first blocked message is the END_SNAPSHOT response.
        assertTrue(spi(grid(idx)).waitForBlocked(2, getTestTimeout()));

        ru(crdIdx).finalizeClusterVersion();

        for (int i : new int[] {idx, crdIdx}) {
            assertTrue(waitForCondition(
                () -> isFeatureActive(grid(i), SNAPSHOT_PENDING_NODES_FEATURE), getTestTimeout()));
        }

        spi(grid(idx)).stopBlock(true, msg -> msg.ioMessage().message() instanceof GridJobExecuteRequest);

        UUID crdId = nodeId(crdIdx);
        UUID pendingId = nodeId(idx);

        checkStatus(status.get(getTestTimeout()).result(), reqId, null, null);
        checkStatus(snapshotStatusTaskWithClient(VER_2_19, crdId), reqId, null, null);
        checkStatus(snapshotStatusTaskWithClient(MASTER_VER_REF, crdId), reqId, crdId, pendingId);
        checkStatus(grid(idx).compute().execute(CoordinatorLastTask.class, arg).result(), reqId, crdId, pendingId);
    }

    /** */
    private void checkStatus(Object res, UUID reqId, @Nullable UUID crdId, @Nullable UUID pendingId) {
        assertTrue(res instanceof Collection<?>);

        Collection<?> statuses = (Collection<?>)res;

        assertEquals(1, statuses.size());

        SnapshotOperationStatus status = (SnapshotOperationStatus)F.first(statuses);

        assertEquals(crdId == null ? SnapshotOperationStatus.class : SnapshotPendingStatus.class, status.getClass());
        assertEquals(SnapshotOperation.CREATE, status.operation());
        assertEquals(reqId.toString(), status.requestId());
        assertEquals(2, status.progress().size());
        assertEquals(crdId, status.coordinatorId());

        if (pendingId == null)
            assertNull(status.pendingNodes());
        else
            assertEquals(List.of(pendingId), List.copyOf(status.pendingNodes()));
    }

    /** Exercises reduction with a non-coordinator result first, independently of message delivery order. */
    @GridInternal
    public static class CoordinatorLastTask extends SnapshotStatusTask {
        /** */
        private static final long serialVersionUID = 0L;

        /** {@inheritDoc} */
        @Override protected Serializable reduce0(List<ComputeJobResult> results) {
            UUID crdId = ignite.context().discovery().discoCache().oldestAliveServerNode().id();

            return super.reduce0(results.stream()
                .sorted(Comparator.comparing(r -> crdId.equals(r.getNode().id())))
                .toList());
        }
    }

    /** */
    @Test
    public void testSnapshotStatusFeature() throws Exception {
        for (int i = 0; i < ALL_GRIDS; i++)
            startGrid(i, "2.18.0", i >= ALL_GRIDS - CLIENTS);

        grid(0).cluster().active(true);

        createCacheAndSnapshot(1);

        ru(grid(0)).enableVersionUpgrade();

        validateSnapshotCheckStatus(false);

        for (int i = 0; i < ALL_GRIDS; i++) {
            assertTrue(ru(grid(i)).isVersionUpgradeEnabled());

            upgradeNodeVersion(i, "2.18.0", MASTER_VER_REF);

            validateSnapshotCheckStatus(false);
        }

        ru(grid(1)).finalizeClusterVersion();

        for (int i = 0; i < ALL_GRIDS; i++) {
            int i0 = i;

            assertTrue(waitForCondition(() -> !ru(grid(i0)).isVersionUpgradeEnabled(), getTestTimeout()));
        }

        validateSnapshotCheckStatus(true);
    }

    /** */
    private void validateSnapshotCheckStatus(boolean supports) throws Exception {
        UUID coordinatorId = grid(0).context().discovery().discoCache().oldestAliveServerNode().id();
        int blockNodeIdx = nodeId(0).equals(coordinatorId) ? 1 : 0;

        spi(grid(blockNodeIdx)).blockMessages((node, msg) -> msg instanceof SingleNodeMessage<?> snm &&
            snm.type() == CHECK_SNAPSHOT_METAS.ordinal());

        IgniteInternalFuture<SnapshotPartitionsVerifyResult> checkFut = snp(1).checkSnapshot(SNP_NAME, null);

        assertTrue(waitForCondition(() -> spi(grid(blockNodeIdx)).hasBlockedMessages(), getTestTimeout()));

        if (grid(0).cluster().node(coordinatorId).version().compareToIgnoreTimestamp(IGNITE_VERSION) == 0)
            checkPendingNodeView(coordinatorId, nodeId(blockNodeIdx));

        for (Ignite ig : G.allGrids()) {
            IgniteProductVersion initiatorVer = ig.cluster().localNode().version();

            if (F.exist(ig.cluster().forServers().nodes(), srv -> srv.version().compareTo(initiatorVer) < 0)) {
                assertThrowsAnyCause(
                    log,
                    () -> snapshotStatusTaskWithGrid(ig),
                    IgniteException.class,
                    "Retry the operation after the Rolling Upgrade has completed");

                continue;
            }

            Serializable rawRes = snapshotStatusTaskWithGrid(ig);

            if (supports) {
                assertTrue(rawRes instanceof Collection<?> cll && !cll.isEmpty() &&
                    F.first(cll) instanceof SnapshotStatusTask.SnapshotOperationStatus);
            }
            else
                assertNull(rawRes);
        }

        spi(grid(blockNodeIdx)).stopBlock();

        checkFut.get(10_000L);
    }

    /** Checks that an older command initiator can read pending nodes from an upgraded coordinator. */
    private void checkPendingNodeView(UUID crdId, UUID pendingId) throws Exception {
        SystemViewCommandArg cmd = new SystemViewCommandArg();

        cmd.systemViewName("DISTRIBUTED_PROCESS_PENDING_NODES");

        List<UUID> nodes = grid(0).cluster().nodes().stream().map(ClusterNode::id).toList();

        SystemViewTaskResult res = withCoreVersion("2.18.0", () -> {
            VisorTaskArgument<SystemViewCommandArg> arg = new VisorTaskArgument<>(nodes, cmd, false);

            return grid(0).compute().execute(SystemViewTask.class, arg).result();
        });

        assertTrue(res.rows().get(crdId).stream().anyMatch(row ->
            CHECK_SNAPSHOT_METAS.name().equals(row.get(res.attributes().indexOf("processType"))) &&
            pendingId.equals(row.get(res.attributes().indexOf("nodeId")))));
    }

    /** */
    private <T extends Serializable> T snapshotStatusTaskWithGrid(Ignite grid) throws Exception {
        Collection<UUID> nodes = grid.cluster().nodes().stream().map(ClusterNode::id).toList();

        return withCoreVersion(nodeComponentVersions(grid), () -> {
            VisorTaskArgument<NoArg> vtArg = new VisorTaskArgument<>(nodes, new NoArg(), false);

            return (T)grid.compute().execute(SnapshotStatusTask.class, vtArg).result();
        });
    }

    /** */
    private static <T> T snapshotStatusTaskWithClient(String cliVer, UUID connNode) throws Exception {
        return withCoreVersion(snapshotFeatures(cliVer), () -> {
            try (IgniteClient cli = Ignition.startClient(new ClientConfiguration().setAddresses(Config.SERVER))) {
                VisorTaskResult<T> vtRes = cli.compute().execute(
                    SnapshotStatusTask.class.getName(),
                    new VisorTaskArgument<>(connNode, new NoArg(), false));

                return vtRes.result();
            }
        });
    }

    /** */
    private IgniteSnapshotManager snp(int gridIdx) {
        return grid(gridIdx).context().cache().context().snapshotMgr();
    }

    /** */
    private void createCacheAndSnapshot(int gridIdx) {
        createCache(gridIdx);

        snp(gridIdx).createSnapshot(SNP_NAME).get(getTestTimeout());
    }

    /** Creates a replicated cache and fills it with data. */
    private void createCache(int gridIdx) {
        int partsCnt = 4;
        int keysCnt = partsCnt * 5;

        grid(gridIdx).createCache(new CacheConfiguration<>(DEFAULT_CACHE_NAME)
            .setCacheMode(CacheMode.REPLICATED)
            .setAffinity(new RendezvousAffinityFunction().setPartitions(partsCnt))
            .setAtomicityMode(CacheAtomicityMode.ATOMIC));

        try (IgniteDataStreamer<Integer, Integer> ds = grid(gridIdx).dataStreamer(DEFAULT_CACHE_NAME)) {
            for (int i = 0; i < keysCnt; i++)
                ds.addData(i, i);
        }
    }
}

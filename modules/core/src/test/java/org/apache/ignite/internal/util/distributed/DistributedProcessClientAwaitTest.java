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

package org.apache.ignite.internal.util.distributed;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.GridKernalContext;
import org.apache.ignite.internal.TestRecordingCommunicationSpi;
import org.apache.ignite.internal.thread.pool.IgniteThreadPoolExecutor;
import org.apache.ignite.internal.util.future.GridFinishedFuture;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.plugin.extensions.communication.Message;
import org.apache.ignite.spi.MessagesPluginProvider;
import org.apache.ignite.spi.systemview.view.DistributedProcessPendingNodeView;
import org.apache.ignite.testframework.ListeningTestLogger;
import org.apache.ignite.testframework.LogListener;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.junit.Test;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.apache.ignite.internal.util.distributed.DistributedProcess.DistributedProcessType.TEST_PROCESS;
import static org.apache.ignite.testframework.GridTestUtils.invoke;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests {@link DistributedProcess} awaiting client results.
 */
public class DistributedProcessClientAwaitTest extends GridCommonAbstractTest {
    /** Nodes count. */
    public static final int NODES_CNT = 3;

    /** */
    private static final AtomicReference<Throwable> failRef = new AtomicReference<>();

    /** */
    private static final AtomicReference<CountDownLatch> finishLatchRef = new AtomicReference<>();

    /** Coordinator log. */
    private final ListeningTestLogger crdLog = new ListeningTestLogger(log);

    /** {@inheritDoc} */
    @Override protected void beforeTest() throws Exception {
        startGrids(NODES_CNT);

        startClientGrid(NODES_CNT);

        failRef.set(null);
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() {
        stopAllGrids();
    }

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String instanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(instanceName);

        cfg.setCommunicationSpi(new TestRecordingCommunicationSpi());
        cfg.setPluginProviders(new MessagesPluginProvider(TestIntegerMessage.class, TestUuidMessage.class));

        if (getTestIgniteInstanceName(0).equals(instanceName))
            cfg.setGridLogger(crdLog);

        return cfg;
    }

    /** */
    @Test
    public void testSkipClientResultsByDefault() throws Exception {
        Set<UUID> nodeIdsRes = new HashSet<>();

        for (int i = 0; i < NODES_CNT; i++)
            nodeIdsRes.add(grid(i).localNode().id());

        checkExpectedResults(nodeIdsRes, (id, req) -> new InitMessage<>(id, TEST_PROCESS, req, false));
    }

    /** */
    @Test
    public void testAwaitClientResults() throws Exception {
        Set<UUID> nodeIdsRes = new HashSet<>();

        for (int i = 0; i < NODES_CNT + 1; i++)
            nodeIdsRes.add(grid(i).localNode().id());

        checkExpectedResults(nodeIdsRes, (id, req) -> new InitMessage<>(id, TEST_PROCESS, req, true));
    }

    /** */
    @Test
    public void testSkipWaitingFailedClient() throws Exception {
        finishLatchRef.set(new CountDownLatch(NODES_CNT));

        List<DistributedProcess<Message, Message>> processes = new ArrayList<>(NODES_CNT + 1);

        TestRecordingCommunicationSpi clnCommSpi = TestRecordingCommunicationSpi.spi(grid(NODES_CNT));

        clnCommSpi.blockMessages((node, msg) -> msg instanceof SingleNodeMessage);

        Set<UUID> nodeIdsRes = new HashSet<>();

        for (int i = 0; i < NODES_CNT; i++)
            nodeIdsRes.add(grid(i).localNode().id());

        for (int n = 0; n < NODES_CNT + 1; n++) {
            DistributedProcess<Message, Message> dp = new TestDistributedProcess(
                nodeIdsRes,
                grid(n).context(),
                (id, req) -> new InitMessage<>(id, TEST_PROCESS, req, true)
            ) {
                @Override long nextWaitingReport(long elapsed) {
                    return elapsed + 100;
                }
            };

            processes.add(dp);
        }

        UUID id = UUID.randomUUID();
        UUID clientId = grid(NODES_CNT).localNode().id();
        DistributedProcess<?, ?> crd = processes.get(0);

        assertNull(crd.pendingNodeIds(id));

        crd.start(id, null);

        clnCommSpi.waitForBlocked();

        assertTrue(waitForCondition(() -> pendingNodes(0, id).equals(List.of(clientId)), getTestTimeout()));
        assertTrue(pendingNodes(1, id).isEmpty());
        assertNull(processes.get(1).pendingNodeIds(id));

        List<UUID> pending = crd.pendingNodeIds(id);

        assertEquals(List.of(clientId), pending);
        assertThrows(UnsupportedOperationException.class, pending::clear);

        checkWaitingLogWithBlockedPools(id, clientId);
        checkBadConsistentId(crd, clientId);

        stopGrid(NODES_CNT);

        assertTrue(finishLatchRef.get().await(getTestTimeout(), MILLISECONDS));
        assertTrue(pendingNodes(0, id).isEmpty());
        assertTrue(waitForCondition(() -> crd.pendingNodeIds(id) == null, getTestTimeout()));
        assertEquals(List.of(clientId), pending);

        assertNull(failRef.get());
    }

    /** Verifies that a pending client is reported while both coordinator pools are occupied. */
    private void checkWaitingLogWithBlockedPools(UUID id, UUID clientId) throws InterruptedException {
        List<IgniteThreadPoolExecutor> pools = List.of(
            grid(0).context().pools().getSystemExecutorService(),
            grid(0).context().pools().getManagementExecutorService()
        );
        int threadCnt = pools.stream().mapToInt(IgniteThreadPoolExecutor::getMaximumPoolSize).sum();

        CountDownLatch blocked = new CountDownLatch(threadCnt);
        CountDownLatch release = new CountDownLatch(1);

        LogListener waiting = LogListener.matches(s ->
            s.contains("Still waiting") && s.contains("type=TEST_PROCESS") &&
            s.contains(id.toString()) && s.contains(clientId.toString())
        ).build();

        try {
            Runnable occupyThread = () -> {
                blocked.countDown();

                U.awaitQuiet(release);
            };

            for (IgniteThreadPoolExecutor pool : pools) {
                for (int i = 0; i < pool.getMaximumPoolSize(); i++)
                    pool.execute(occupyThread);
            }

            assertTrue("Failed to block both coordinator pools", blocked.await(10_000, MILLISECONDS));

            crdLog.registerListener(waiting);

            assertTrue("Missing waiting log while both pools are blocked", waiting.check(10_000));
        }
        finally {
            release.countDown();
            crdLog.unregisterListener(waiting);
        }
    }

    /** */
    @Test
    public void testChangedCoordinatorAwaitsClientResult() throws Exception {
        finishLatchRef.set(new CountDownLatch(NODES_CNT));

        List<DistributedProcess<Message, Message>> processes = new ArrayList<>(NODES_CNT + 1);

        TestRecordingCommunicationSpi clnCommSpi = TestRecordingCommunicationSpi.spi(grid(NODES_CNT));

        clnCommSpi.blockMessages((node, msg) -> msg instanceof SingleNodeMessage);

        Set<UUID> nodeIdsRes = new HashSet<>();

        for (int i = 1; i < NODES_CNT + 1; i++)
            nodeIdsRes.add(grid(i).localNode().id());

        for (int n = 0; n < NODES_CNT + 1; n++) {
            DistributedProcess<Message, Message> dp = new TestDistributedProcess(
                nodeIdsRes,
                grid(n).context(),
                (id, req) -> new InitMessage<>(id, TEST_PROCESS, req, true)
            );

            processes.add(dp);
        }

        UUID id = UUID.randomUUID();

        processes.get(0).start(id, null);

        clnCommSpi.waitForBlocked();

        assertTrue(U.isLocalNodeCoordinator((grid(0).context().discovery())));
        assertNull(processes.get(1).pendingNodeIds(id));

        stopGrid(0);

        DistributedProcess<?, ?> crd = processes.get(1);

        assertEquals(MINUTES.toMillis(1), crd.nextWaitingReport(0));
        assertEquals(MINUTES.toMillis(5), crd.nextWaitingReport(MINUTES.toMillis(1)));
        assertEquals(MINUTES.toMillis(10), crd.nextWaitingReport(MINUTES.toMillis(5)));
        assertEquals(MINUTES.toMillis(15), crd.nextWaitingReport(MINUTES.toMillis(12)));

        UUID clientId = grid(NODES_CNT).localNode().id();

        assertTrue(waitForCondition(() -> pendingNodes(1, id).equals(List.of(clientId)), getTestTimeout()));
        assertEquals(List.of(clientId), crd.pendingNodeIds(id));
        assertNull(processes.get(2).pendingNodeIds(id));

        clnCommSpi.stopBlock();

        assertTrue(finishLatchRef.get().await(getTestTimeout(), MILLISECONDS));
        assertTrue(pendingNodes(1, id).isEmpty());
        assertTrue(waitForCondition(() -> crd.pendingNodeIds(id) == null, getTestTimeout()));

        assertNull(failRef.get());
    }

    /**
     * @param proc Distributed process whose log formatting is being checked.
     * @param nodeId Pending node ID.
     * @throws Exception If the formatter fails.
     */
    private void checkBadConsistentId(DistributedProcess<?, ?> proc, UUID nodeId) throws Exception {
        ClusterNode node = mock(ClusterNode.class);

        when(node.id()).thenReturn(nodeId);
        when(node.isClient()).thenReturn(true);
        when(node.consistentId()).thenReturn(new Object() {
            @Override public String toString() {
                throw new IllegalStateException("Broken consistent ID");
            }
        });

        assertEquals("Node [id=" + nodeId + ", consistentId=Failed to convert object to string: Broken consistent ID" +
            ", client=true]", invoke(proc, "describe", node));
    }

    /** @return Pending nodes of the given process as seen on the specified grid. */
    private List<UUID> pendingNodes(int gridIdx, UUID procId) {
        List<UUID> ids = new ArrayList<>();

        for (DistributedProcessPendingNodeView row : grid(gridIdx).context().systemView()
            .<DistributedProcessPendingNodeView>view(DistributedProcess.PENDING_NODES_VIEW)) {
            if (procId.equals(row.processId())) {
                assertEquals(grid(gridIdx).localNode().id(), row.coordinatorId());
                assertEquals(TEST_PROCESS.name(), row.processType());

                ids.add(row.nodeId());
            }
        }

        return ids;
    }

    /** */
    private void checkExpectedResults(
        Set<UUID> expNodeIdRes,
        BiFunction<UUID, Message, ? extends InitMessage<Message>> initMsgFactory
    ) throws Exception {
        List<DistributedProcess<Message, Message>> processes = new ArrayList<>(NODES_CNT + 1);

        for (int n = 0; n < NODES_CNT + 1; n++) {
            DistributedProcess<Message, Message> dp = new TestDistributedProcess(
                expNodeIdRes, grid(n).context(), initMsgFactory);

            processes.add(dp);
        }

        for (int n = 0; n < NODES_CNT + 1; n++) {
            failRef.set(null);
            finishLatchRef.set(new CountDownLatch(NODES_CNT + 1));

            processes.get(n).start(UUID.randomUUID(), null);

            finishLatchRef.get().await(getTestTimeout(), MILLISECONDS);

            assertNull(failRef.get());
        }
    }

    /** */
    private static class TestDistributedProcess extends DistributedProcess<Message, Message> {
        /** */
        public TestDistributedProcess(
            Set<UUID> expNodeIdsRes,
            GridKernalContext ctx,
            BiFunction<UUID, Message, ? extends InitMessage<Message>> initMsgFactory
        ) {
            super(
                ctx,
                TEST_PROCESS,
                (uuid, req) -> new GridFinishedFuture<>(),
                (uuid, res, err) -> {
                    try {
                        assertEquals(expNodeIdsRes, res.keySet());
                    }
                    catch (AssertionError e) {
                        failRef.set(e);
                    }

                    finishLatchRef.get().countDown();
                },
                initMsgFactory);
        }
    }
}

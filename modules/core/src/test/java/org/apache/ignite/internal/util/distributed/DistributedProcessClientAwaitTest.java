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
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.GridKernalContext;
import org.apache.ignite.internal.TestRecordingCommunicationSpi;
import org.apache.ignite.internal.util.future.GridFinishedFuture;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.plugin.extensions.communication.Message;
import org.apache.ignite.spi.MessagesPluginProvider;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.junit.Test;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.apache.ignite.internal.util.distributed.DistributedProcess.DistributedProcessType.TEST_PROCESS;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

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

    /** Reports follow phase age rather than restarting the interval on coordinator changes. */
    @Test
    public void testWaitingReportSchedule() {
        assertEquals(MINUTES.toMillis(1), DistributedProcess.nextWaitingReport(0));
        assertEquals(MINUTES.toMillis(5), DistributedProcess.nextWaitingReport(MINUTES.toMillis(1)));
        assertEquals(MINUTES.toMillis(5), DistributedProcess.nextWaitingReport(MINUTES.toMillis(4)));
        assertEquals(MINUTES.toMillis(10), DistributedProcess.nextWaitingReport(MINUTES.toMillis(5)));
        assertEquals(MINUTES.toMillis(15), DistributedProcess.nextWaitingReport(MINUTES.toMillis(12)));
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
                nodeIdsRes, grid(n).context(), (id, req) -> new InitMessage<>(id, TEST_PROCESS, req, true));

            processes.add(dp);
        }

        UUID id = UUID.randomUUID();

        processes.get(0).start(id, null);

        clnCommSpi.waitForBlocked();

        String client = DistributedProcess.describe(grid(NODES_CNT).localNode());
        assertTrue(waitForCondition(() -> List.of(client).equals(processes.get(0).remainingNodes(id)), getTestTimeout()));
        assertNull(processes.get(1).remainingNodes(id));

        stopGrid(NODES_CNT);

        finishLatchRef.get().await(getTestTimeout(), MILLISECONDS);

        assertNull(failRef.get());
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
                nodeIdsRes, grid(n).context(), (id, req) -> new InitMessage<>(id, TEST_PROCESS, req, true));

            processes.add(dp);
        }

        UUID id = UUID.randomUUID();

        processes.get(0).start(id, null);

        clnCommSpi.waitForBlocked();

        assertTrue(U.isLocalNodeCoordinator((grid(0).context().discovery())));

        stopGrid(0);

        String client = DistributedProcess.describe(grid(NODES_CNT).localNode());
        assertTrue(waitForCondition(() -> List.of(client).equals(processes.get(1).remainingNodes(id)), getTestTimeout()));

        clnCommSpi.stopBlock();

        finishLatchRef.get().await(getTestTimeout(), MILLISECONDS);

        assertNull(failRef.get());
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

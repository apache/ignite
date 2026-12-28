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

package org.apache.ignite.internal.thread.context;

import java.io.Serializable;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteException;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.GridKernalContext;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.internal.managers.communication.GridMessageListener;
import org.apache.ignite.internal.managers.communication.IgniteIoTestMessage;
import org.apache.ignite.internal.processors.authentication.User;
import org.apache.ignite.internal.processors.cache.persistence.wal.WALPointer;
import org.apache.ignite.internal.processors.rollingupgrade.feature.IgniteFeature;
import org.apache.ignite.internal.processors.security.TestDiscoveryAcknowledgeMessage;
import org.apache.ignite.internal.processors.security.TestDiscoveryMessage;
import org.apache.ignite.internal.util.typedef.G;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.plugin.AbstractTestPluginProvider;
import org.apache.ignite.plugin.PluginContext;
import org.apache.ignite.spi.MessagesPluginProvider;
import org.apache.ignite.testframework.GridTestUtils;
import org.apache.ignite.testframework.ListeningTestLogger;
import org.apache.ignite.testframework.LogListener;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.jetbrains.annotations.Nullable;
import org.junit.Test;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.ignite.internal.GridTopic.TOPIC_IO_TEST;
import static org.apache.ignite.internal.managers.communication.GridIoPolicy.SYSTEM_POOL;
import static org.apache.ignite.internal.thread.context.OperationContextAttribute.newInstance;
import static org.apache.ignite.internal.thread.context.OperationContextAttributePropagationTest.TestIgniteComponent.DFLT_PTR;
import static org.apache.ignite.internal.thread.context.OperationContextAttributePropagationTest.TestIgniteComponent.DFLT_USR;
import static org.apache.ignite.internal.thread.context.OperationContextAttributePropagationTest.TestIgniteComponent.PTR_ATTR;
import static org.apache.ignite.internal.thread.context.OperationContextAttributePropagationTest.TestIgniteComponent.USR_ATTR;
import static org.apache.ignite.internal.thread.context.OperationContextAttributePropagationTest.TestIgniteComponent.discoveryDataExchangeStartedLatch;
import static org.apache.ignite.internal.thread.context.OperationContextAttributePropagationTest.TestIgniteComponent.discoveryDataExchangeUnblockedLatch;
import static org.apache.ignite.internal.thread.context.OperationContextSnapshotMessage.MAX_ATTRS_CNT;
import static org.apache.ignite.internal.thread.context.TestOperationContextSnapshotMessageSerializer.injectTestOperationContextSerializer;
import static org.apache.ignite.testframework.GridTestUtils.assertThrows;
import static org.apache.ignite.testframework.GridTestUtils.assertThrowsAnyCause;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;
import static org.apache.ignite.testframework.config.GridTestProperties.IGNITE_CFG_PREPROCESSOR_CLS;
import static org.junit.Assume.assumeFalse;

/** */
public class OperationContextAttributePropagationTest extends GridCommonAbstractTest {
    /** */
    public static final LogListener MSG_DELAYED_LSNR = LogListener.builder().andMatches(
        "Delay custom message processing, there are joining nodes"
    ).build();

    /** */
    private volatile Consumer<Integer> discoMsgLsnr;

    /** {@inheritDoc} */
    @Override protected void beforeTest() throws Exception {
        super.beforeTest();

        TestIgniteComponent.discoveryDataExchangeStartedLatch = null;
        TestIgniteComponent.discoveryDataExchangeUnblockedLatch = null;
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        stopAllGrids();

        super.afterTest();
    }

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName);

        cfg.setGridLogger(new ListeningTestLogger(log, MSG_DELAYED_LSNR));

        cfg.setPluginProviders(
            new TestIgniteComponent(),
            new MessagesPluginProvider(TestDiscoveryMessage.class, TestDiscoveryAcknowledgeMessage.class));

        return cfg;
    }

    /** */
    @Test
    public void testSendAttributesByDiscovery() throws Exception {
        prepareCluster();

        doTestOperationContextAttributesPropagationThroughDiscovery(new WALPointer(1, 1, 1), User.create("1", "1"));
    }

    /** */
    @Test
    public void testPostponedDiscoveryMessage() throws Exception {
        assumeFalse(System.getProperty(IGNITE_CFG_PREPROCESSOR_CLS, "").contains("ZookeeperDiscoverySpi"));

        prepareCluster();

        WALPointer ptrVal = new WALPointer(1, 1, 1);
        User usrVal = User.create("1", "1");

        TestIgniteComponent.discoveryDataExchangeStartedLatch = new CountDownLatch(1);
        TestIgniteComponent.discoveryDataExchangeUnblockedLatch = new CountDownLatch(1);

        try {
            IgniteInternalFuture<?> startFut = GridTestUtils.runAsync(() -> startGrid(3));

            assertTrue(discoveryDataExchangeStartedLatch.await(getTestTimeout(), MILLISECONDS));

            setLoggerDebugLevel();

            MSG_DELAYED_LSNR.reset();

            IgniteInternalFuture<?> checkFut = GridTestUtils.runAsync(() -> {
                try (Scope ignored = OperationContext.set(PTR_ATTR, ptrVal, USR_ATTR, usrVal)) {
                    checkOperationContextDiscoveryTransmission(0, ptrVal, usrVal);
                }
            });

            assertTrue(MSG_DELAYED_LSNR.check(getTestTimeout()));

            discoveryDataExchangeUnblockedLatch.countDown();

            startFut.get();
            checkFut.get();
        }
        finally {
            discoveryDataExchangeUnblockedLatch.countDown();
        }
    }

    /** */
    @Test
    public void testSendAttributesByCommunication() throws Exception {
        prepareCluster();

        doTestOperationContextAttributesPropagationThroughCommunication(new WALPointer(1, 1, 1), User.create("1", "1"));
    }

    /** */
    @Test
    public void testPostponedCommunicationOrderedMessage() throws Exception {
        prepareCluster();

        for (int fromIdx = 0; fromIdx < 3; ++fromIdx) {
            for (int toIdx = 0; toIdx < 3; ++toIdx) {
                if (fromIdx == toIdx)
                    continue;

                IgniteEx from = grid(fromIdx);
                IgniteEx to = grid(toIdx);

                CountDownLatch rcvLatch = new CountDownLatch(3);

                GridMessageListener lsnr = (nodeId, msg, plc) -> {
                    if (msg instanceof User) {
                        assertEquals(msg, OperationContext.get(USR_ATTR));
                        assertEquals(DFLT_PTR, OperationContext.get(PTR_ATTR));

                        rcvLatch.countDown();
                    }
                    else if (msg instanceof WALPointer) {
                        assertEquals(msg, OperationContext.get(PTR_ATTR));
                        assertEquals(DFLT_USR, OperationContext.get(USR_ATTR));

                        rcvLatch.countDown();
                    }
                };

                User usrVal = User.create("1", "1");
                WALPointer ptrVal = new WALPointer(2, 2, 2);

                to.context().io().removeMessageListener(TOPIC_IO_TEST);
                to.context().io().addMessageListener(TOPIC_IO_TEST, lsnr);

                try {
                    try (Scope ignored = OperationContext.set(USR_ATTR, usrVal)) {
                        from.context().io().sendOrderedMessage(node(from, to), TOPIC_IO_TEST, usrVal, SYSTEM_POOL, 5_000, false);
                    }

                    from.context().io().sendOrderedMessage(node(from, to), TOPIC_IO_TEST, DFLT_USR, SYSTEM_POOL, 5_000, false);

                    try (Scope ignored = OperationContext.set(PTR_ATTR, ptrVal)) {
                        from.context().io().sendOrderedMessage(node(from, to), TOPIC_IO_TEST, ptrVal, SYSTEM_POOL, 5_000, false);
                    }

                    assertTrue(rcvLatch.await(getTestTimeout(), MILLISECONDS));
                }
                finally {
                    assertTrue(to.context().io().removeMessageListener(TOPIC_IO_TEST, lsnr));
                }
            }
        }
    }

    /** */
    private void prepareCluster() throws Exception {
        startGrids(2);
        startClientGrid(2);

        assertThrows(
            null,
            () -> grid(0).context().distributedOperationContext().register(createTestKey(0), null),
            IgniteException.class,
            "Initialization of distributed operation context attributes has already finished"
        );

        for (int nodeIdx = 0; nodeIdx < 3; nodeIdx++) {
            int finalNodeIdx = nodeIdx;

            grid(nodeIdx).context().discovery().setCustomEventListener(TestDiscoveryMessage.class, (topVer, snd, msg) -> {
                if (discoMsgLsnr != null)
                    discoMsgLsnr.accept(finalNodeIdx);
            });

            grid(nodeIdx).context().discovery().setCustomEventListener(TestDiscoveryAcknowledgeMessage.class, (topVer, snd, msg) -> {
                if (discoMsgLsnr != null)
                    discoMsgLsnr.accept(finalNodeIdx);
            });
        }
    }

    /** */
    private void doTestOperationContextAttributesPropagationThroughDiscovery(WALPointer ptrVal, User usrVal) throws Exception {
        for (int nodeIdx = 0; nodeIdx < G.allGrids().size(); ++nodeIdx) {
            try (Scope ignored = OperationContext.set(PTR_ATTR, ptrVal)) {
                checkOperationContextDiscoveryTransmission(nodeIdx, ptrVal, DFLT_USR);
            }

            try (Scope ignored = OperationContext.set(USR_ATTR, usrVal)) {
                checkOperationContextDiscoveryTransmission(nodeIdx, DFLT_PTR, usrVal);
            }

            try (Scope ignored = OperationContext.set(PTR_ATTR, ptrVal, USR_ATTR, usrVal)) {
                checkOperationContextDiscoveryTransmission(nodeIdx, ptrVal, usrVal);
            }

            checkOperationContextDiscoveryTransmission(nodeIdx, DFLT_PTR, DFLT_USR);
        }
    }

    /** */
    private void doTestOperationContextAttributesPropagationThroughCommunication(WALPointer ptrVal, User usrVal) throws Exception {
        for (int fromIdx = 0; fromIdx < 3; ++fromIdx) {
            for (int toIdx = 0; toIdx < 3; ++toIdx) {
                if (fromIdx == toIdx)
                    continue;

                try (Scope ignored = OperationContext.set(PTR_ATTR, ptrVal)) {
                    checkOperationContextCommunicationTransmission(fromIdx, toIdx, ptrVal, DFLT_USR);
                }

                try (Scope ignored = OperationContext.set(USR_ATTR, usrVal)) {
                    checkOperationContextCommunicationTransmission(fromIdx, toIdx, DFLT_PTR, usrVal);
                }

                try (Scope ignored = OperationContext.set(PTR_ATTR, ptrVal, USR_ATTR, usrVal)) {
                    checkOperationContextCommunicationTransmission(fromIdx, toIdx, ptrVal, usrVal);
                }

                checkOperationContextCommunicationTransmission(fromIdx, toIdx, DFLT_PTR, DFLT_USR);
            }
        }
    }

    /** */
    private void checkOperationContextDiscoveryTransmission(int sndIdx, WALPointer expPtrVal, User expUsrVal) throws Exception {
        Map<Integer, AtomicInteger> checkedNodes = new ConcurrentHashMap<>();

        discoMsgLsnr = nodeIdx -> {
            assertEquals(expUsrVal, OperationContext.get(USR_ATTR));
            assertEquals(expPtrVal, OperationContext.get(PTR_ATTR));

            checkedNodes.computeIfAbsent(nodeIdx, k -> new AtomicInteger()).incrementAndGet();
        };

        try {
            grid(sndIdx).context().discovery().sendCustomEvent(new TestDiscoveryMessage());

            assertTrue(waitForCondition(() ->
                checkedNodes.size() == 3 &&
                checkedNodes.values().stream().mapToInt(AtomicInteger::get).allMatch(v -> v == 2),
                getTestTimeout(),
                50));
        }
        finally {
            discoMsgLsnr = null;
        }
    }

    /** */
    private void checkOperationContextCommunicationTransmission(
        int fromIdx,
        int toIdx,
        WALPointer expPtrVal,
        User expUsrVal
    ) throws Exception {
        IgniteEx from = grid(fromIdx);
        IgniteEx to = grid(toIdx);

        // GridIoManager automatically sends response for IgniteIoTestMessage
        CountDownLatch rcvLatch = new CountDownLatch(4);

        GridMessageListener lsnr = (nodeId, msg, plc) -> {
            if (msg instanceof IgniteIoTestMessage) {
                assertEquals(expUsrVal, OperationContext.get(USR_ATTR));
                assertEquals(expPtrVal, OperationContext.get(PTR_ATTR));

                rcvLatch.countDown();
            }
        };

        to.context().io().addMessageListener(TOPIC_IO_TEST, lsnr);
        from.context().io().addMessageListener(TOPIC_IO_TEST, lsnr);

        try {
            from.context().io().ioTest().sendIoTest(node(from, to), null, false);
            from.context().io().ioTest().sendIoTest(node(from, to), null, true);

            assertTrue(rcvLatch.await(getTestTimeout(), MILLISECONDS));
        }
        finally {
            assertTrue(to.context().io().removeMessageListener(TOPIC_IO_TEST, lsnr));
            assertTrue(from.context().io().removeMessageListener(TOPIC_IO_TEST, lsnr));
        }
    }

    /** */
    private ClusterNode node(Ignite from, Ignite to) {
        return from.cluster().node(((IgniteEx)to).localNode().id());
    }

    /** */
    public static DistributedAttributeKey createTestKey(int id) {
        return createTestKey(id, null);
    }

    /** */
    public static DistributedAttributeKey createTestKey(int id, @Nullable IgniteFeature introducedBy) {
        try {
            MethodHandle ctor = MethodHandles.privateLookupIn(DistributedAttributeKey.class, MethodHandles.lookup())
                .findConstructor(
                    DistributedAttributeKey.class,
                    MethodType.methodType(void.class, String.class, int.class, int.class, IgniteFeature.class)
                );

            return (DistributedAttributeKey)ctor.invoke("TEST_" + id, id, id, introducedBy);
        }
        catch (Throwable e) {
            throw new IgniteException(e);
        }
    }

    /** */
    static class TestIgniteComponent extends AbstractTestPluginProvider {
        /** */
        public static CountDownLatch discoveryDataExchangeUnblockedLatch;

        /** */
        public static CountDownLatch discoveryDataExchangeStartedLatch;

        /** */
        public static final WALPointer DFLT_PTR = new WALPointer(0, 0, 0);

        /** */
        public static final User DFLT_USR = User.create("0", "0");

        /** */
        public static final OperationContextAttribute<WALPointer> PTR_ATTR = newInstance(DFLT_PTR);

        /** */
        public static final OperationContextAttribute<User> USR_ATTR = newInstance(DFLT_USR);

        /** */
        private GridKernalContext kctx;

        /** {@inheritDoc} */
        @Override public String name() {
            return "TestDistributedOperationContextAttributesRegistrator";
        }

        /** {@inheritDoc} */
        @Override public @Nullable Serializable provideDiscoveryData(UUID nodeId) {
            if (discoveryDataExchangeStartedLatch != null
                && !kctx.localNodeId().equals(nodeId)
                && !U.isLocalNodeCoordinator(kctx.discovery())
            ) {
                try {
                    discoveryDataExchangeStartedLatch.countDown();

                    assertTrue(discoveryDataExchangeUnblockedLatch.await(5_000, MILLISECONDS));
                }
                catch (InterruptedException e) {
                    throw new IgniteException(e);
                }
            }

            return super.provideDiscoveryData(nodeId);
        }

        /** {@inheritDoc} */
        @Override public void start(PluginContext ctx) {
            kctx = ((IgniteEx)ctx.grid()).context();

            injectTestOperationContextSerializer(kctx);

            DistributedAttributeKey usrKey = createTestKey(MAX_ATTRS_CNT - 1);

            kctx.distributedOperationContext().register(usrKey, USR_ATTR);
            kctx.distributedOperationContext().register(createTestKey(0), PTR_ATTR);

            assertThrowsAnyCause(
                log,
                () -> {
                    kctx.distributedOperationContext().register(usrKey, PTR_ATTR);
                    return null;

                }, IgniteException.class,
                "Duplicated distributed attribute id"
            );
        }
    }
}

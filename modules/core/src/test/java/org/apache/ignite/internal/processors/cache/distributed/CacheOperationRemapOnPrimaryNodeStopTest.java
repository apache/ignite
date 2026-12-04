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

package org.apache.ignite.internal.processors.cache.distributed;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.failure.AbstractFailureHandler;
import org.apache.ignite.failure.FailureContext;
import org.apache.ignite.internal.GridTopic;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.internal.cluster.ClusterTopologyCheckedException;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.cache.distributed.dht.atomic.GridNearAtomicAbstractUpdateRequest;
import org.apache.ignite.internal.processors.cache.distributed.dht.atomic.GridNearAtomicUpdateResponse;
import org.apache.ignite.internal.processors.cache.distributed.dht.preloader.GridDhtPartitionsExchangeFuture;
import org.apache.ignite.internal.processors.cache.distributed.dht.preloader.PartitionsExchangeAware;
import org.apache.ignite.internal.processors.cache.distributed.near.GridNearLockRequest;
import org.apache.ignite.internal.processors.cache.distributed.near.GridNearLockResponse;
import org.apache.ignite.internal.processors.cache.distributed.near.GridNearTxPrepareRequest;
import org.apache.ignite.internal.processors.cache.distributed.near.GridNearTxPrepareResponse;
import org.apache.ignite.internal.util.typedef.CI3;
import org.apache.ignite.testframework.GridTestUtils;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.apache.ignite.transactions.Transaction;
import org.junit.Test;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.ignite.transactions.TransactionConcurrency.OPTIMISTIC;
import static org.apache.ignite.transactions.TransactionIsolation.READ_COMMITTED;

/** */
public class CacheOperationRemapOnPrimaryNodeStopTest extends GridCommonAbstractTest {
    /** */
    private final CountDownLatch firstNodeStopUnblockedLatch = new CountDownLatch(1);

    /** */
    private final TestFailureHandler failureHnd = new TestFailureHandler();

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        return super.getConfiguration(igniteInstanceName).setFailureHandler(failureHnd);
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        firstNodeStopUnblockedLatch.countDown();

        stopAllGrids();

        super.afterTest();
    }

    /** */
    @Test
    public void testAtomicPut() throws Exception {
        checkOperationOnStoppingPrimary(
            CacheAtomicityMode.ATOMIC,
            GridNearAtomicAbstractUpdateRequest.class,
            msg -> msg instanceof GridNearAtomicUpdateResponse res ? res.remapTopologyVersion() : null,
            (node, cache, keys) -> cache.put(keys.get(0), "test-val"));
    }

    /** */
    @Test
    public void testAtomicPutAll() throws Exception {
        checkOperationOnStoppingPrimary(
            CacheAtomicityMode.ATOMIC,
            GridNearAtomicAbstractUpdateRequest.class,
            msg -> msg instanceof GridNearAtomicUpdateResponse res ? res.remapTopologyVersion() : null,
            (node, cache, keys) -> {
                Map<Integer, String> batch = new HashMap<>();

                keys.forEach(key -> batch.put(key, "test-val"));

                cache.putAll(batch);
            });
    }

    /** */
    @Test
    public void testOptimisticTransaction() throws Exception {
        checkOperationOnStoppingPrimary(
            CacheAtomicityMode.TRANSACTIONAL,
            GridNearTxPrepareRequest.class,
            msg -> msg instanceof GridNearTxPrepareResponse res ? res.clientRemapVersion() : null,
            (node, cache, keys) -> {
                try (Transaction tx = node.transactions().txStart(OPTIMISTIC, READ_COMMITTED)) {
                    cache.put(keys.get(0), "test-val");

                    tx.commit();
                }
            });
    }

    /** */
    @Test
    public void testExplicitLock() throws Exception {
        checkOperationOnStoppingPrimary(
            CacheAtomicityMode.TRANSACTIONAL,
            GridNearLockRequest.class,
            msg -> msg instanceof GridNearLockResponse res ? res.clientRemapVersion() : null,
            (node, cache, keys) -> GridTestUtils.assertThrowsAnyCause(
                log,
                () -> {
                    cache.lock(keys.get(0)).lock();

                    return null;
                },
                ClusterTopologyCheckedException.class,
                "Failed to acquire lock for keys (primary node left grid, retry transaction if possible)"));
    }

    /** */
    private void checkOperationOnStoppingPrimary(
        CacheAtomicityMode atomicityMode,
        Class<?> requestCls,
        Function<Object, AffinityTopologyVersion> remapVerExtractor,
        CI3<IgniteEx, IgniteCache<Integer, String>, List<Integer>> operation
    ) throws Exception {
        startGrids(3);

        grid(0).createCache(new CacheConfiguration<Integer, String>(DEFAULT_CACHE_NAME).setAtomicityMode(atomicityMode));

        IgniteEx firstNode = grid(1);
        IgniteEx nearNode = startClientGrid(3);

        CountDownLatch nearNodePmeFinishedLatch = new CountDownLatch(1);
        CountDownLatch firstNodePmeStartedLatch = new CountDownLatch(1);
        CountDownLatch firstNodePmeUnblockedLatch = new CountDownLatch(1);
        CountDownLatch firstNodePmeFinishedLatch = new CountDownLatch(1);
        CountDownLatch firstNodeReqProcessedLatch = new CountDownLatch(1);
        AtomicInteger invalidRemapReplyCnt = new AtomicInteger();

        firstNode.context().io().addMessageListener(GridTopic.TOPIC_CACHE, (nodeId, msg, plc) -> {
            if (requestCls.isInstance(msg))
                firstNodeReqProcessedLatch.countDown();
        });

        nearNode.context().cache().context().exchange().registerExchangeAwareComponent(new PartitionsExchangeAware() {
            @Override public void onDoneAfterTopologyUnlock(GridDhtPartitionsExchangeFuture fut) {
                nearNodePmeFinishedLatch.countDown();
            }
        });

        firstNode.context().cache().context().exchange().registerExchangeAwareComponent(new PartitionsExchangeAware() {
            @Override public void onInitBeforeTopologyLock(GridDhtPartitionsExchangeFuture fut) {
                try {
                    firstNodePmeStartedLatch.countDown();

                    firstNodePmeUnblockedLatch.await(getTestTimeout(), MILLISECONDS);
                }
                catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
        });

        stopGrid(2);

        firstNodePmeStartedLatch.await(getTestTimeout(), MILLISECONDS);

        firstNode.context().cache().context().exchange().lastTopologyFuture().listen(() -> {
            try {
                firstNodePmeFinishedLatch.countDown();

                firstNodeStopUnblockedLatch.await(getTestTimeout(), MILLISECONDS);
            }
            catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        });

        IgniteInternalFuture<Object> firstNodeStopFut = GridTestUtils.runAsync(() -> stopGrid(firstNode.name(), false, false));

        firstNodePmeUnblockedLatch.countDown();

        firstNodePmeFinishedLatch.await(getTestTimeout(), MILLISECONDS);

        nearNodePmeFinishedLatch.await(getTestTimeout(), MILLISECONDS);

        nearNode.context().io().addMessageListener(GridTopic.TOPIC_CACHE, (nodeId, msg, plc) -> {
            AffinityTopologyVersion remapVer = remapVerExtractor.apply(msg);

            if (remapVer != null && !remapVer.after(nearNode.context().cache().context().exchange().readyAffinityVersion()))
                invalidRemapReplyCnt.incrementAndGet();
        });

        List<Integer> keys = findKeys(firstNode.localNode(), nearNode.cache(DEFAULT_CACHE_NAME), 2, 0, 0);

        IgniteInternalFuture<Object> opFut = GridTestUtils.runAsync(() -> {
            operation.apply(nearNode, nearNode.cache(DEFAULT_CACHE_NAME), keys);

            return null;
        });

        assertTrue(firstNodeReqProcessedLatch.await(getTestTimeout(), MILLISECONDS));

        firstNodeStopUnblockedLatch.countDown();

        firstNodeStopFut.get(getTestTimeout(), MILLISECONDS);

        opFut.get(getTestTimeout(), MILLISECONDS);

        assertTrue(failureHnd.failures.isEmpty());

        assertEquals(0, invalidRemapReplyCnt.get());
    }

    /** */
    private static class TestFailureHandler extends AbstractFailureHandler {
        /** */
        private final List<FailureContext> failures = new CopyOnWriteArrayList<>();

        /** {@inheritDoc} */
        @Override protected boolean handle(Ignite ignite, FailureContext failureCtx) {
            ignite.log().error("Failure recorded by the test handler [type=" + failureCtx.type() + ']', failureCtx.error());

            failures.add(failureCtx);

            return false;
        }
    }
}

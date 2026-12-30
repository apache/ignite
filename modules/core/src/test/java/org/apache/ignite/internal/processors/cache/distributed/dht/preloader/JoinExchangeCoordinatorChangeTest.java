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

package org.apache.ignite.internal.processors.cache.distributed.dht.preloader;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.regex.Pattern;
import org.apache.ignite.Ignite;
import org.apache.ignite.cache.affinity.AffinityFunctionContext;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.internal.IgniteKernal;
import org.apache.ignite.internal.TestRecordingCommunicationSpi;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.testframework.ListeningTestLogger;
import org.apache.ignite.testframework.LogListener;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.junit.Test;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.ignite.internal.IgniteNodeAttributes.ATTR_IGNITE_INSTANCE_NAME;
import static org.apache.ignite.internal.IgnitionEx.gridx;
import static org.apache.ignite.internal.TestRecordingCommunicationSpi.spi;
import static org.apache.ignite.testframework.GridTestUtils.mergeExchangeWaitVersion;
import static org.apache.ignite.testframework.GridTestUtils.runAsync;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/** */
public class JoinExchangeCoordinatorChangeTest extends GridCommonAbstractTest {
    /** */
    private static final int SERVERS = 4;

    /** */
    private final CountDownLatch affinityBlockedLatch = new CountDownLatch(1);

    /** */
    private final CountDownLatch affinityUnblockedLatch = new CountDownLatch(1);

    /** */
    private final ListeningTestLogger newCoordinatorLog = new ListeningTestLogger(log);

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName);

        if (getTestIgniteInstanceIndex(igniteInstanceName) == 1)
            cfg.setGridLogger(newCoordinatorLog);

        cfg.setCommunicationSpi(new TestRecordingCommunicationSpi());

        cfg.setCacheConfiguration(new CacheConfiguration<>(DEFAULT_CACHE_NAME)
            .setBackups(1)
            .setAffinity(new BlockingAffinityFunction()));

        return cfg;
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        affinityUnblockedLatch.countDown();

        stopAllGrids(true);

        super.afterTest();
    }

    /** */
    @Test
    public void testJoiningNodeSingleMessageBeforeNewCoordinatorAffinityReady() throws Exception {
        checkSingleMessageBeforeNewCoordinatorAffinityReady(1);
    }

    /** */
    @Test
    public void testMergedJoiningNodeSingleMessageBeforeNewCoordinatorAffinityReady() throws Exception {
        checkSingleMessageBeforeNewCoordinatorAffinityReady(2);
    }

    /** */
    private void checkSingleMessageBeforeNewCoordinatorAffinityReady(int joiningNodes) throws Exception {
        long resTopVer = SERVERS + joiningNodes;

        startGrids(SERVERS);

        awaitPartitionMapExchange();

        if (joiningNodes > 1)
            mergeExchangeWaitVersion(grid(0), resTopVer);

        spi(grid(0)).blockMessages((node, msg) -> msg instanceof GridDhtPartitionsFullMessage fullMsg
            && fullMsg.exchangeId() != null
            && getTestIgniteInstanceIndex(node.attribute(ATTR_IGNITE_INSTANCE_NAME)) != 2);

        List<IgniteInternalFuture<Ignite>> joinFuts = new ArrayList<>();

        for (int i = 0; i < joiningNodes; i++) {
            int idx = SERVERS + i;

            joinFuts.add(runAsync(() -> startGrid(idx)));

            assertTrue(waitForCondition(() -> grid(1).cluster().topologyVersion() == idx + 1, getTestTimeout()));

            spi(gridx(getTestIgniteInstanceName(idx))).blockMessages((node, msg) ->
                msg instanceof GridDhtPartitionsSingleMessage singleMsg
                    && affinityUnblockedLatch.getCount() > 0
                    && singleMsg.exchangeId() != null
                    && !singleMsg.restoreState()
                    && getTestIgniteInstanceIndex(node.attribute(ATTR_IGNITE_INSTANCE_NAME)) == 1);
        }

        spi(grid(0)).waitForBlocked(SERVERS - 2 + joiningNodes);

        ((BlockingAffinityFunction)grid(1).cachex(DEFAULT_CACHE_NAME).context().group().affinityFunction()).beforeAssign = () -> {
            affinityBlockedLatch.countDown();

            U.awaitQuiet(affinityUnblockedLatch);
        };

        stopGrid(getTestIgniteInstanceName(0), true, false);

        assertTrue(affinityBlockedLatch.await(getTestTimeout(), MILLISECONDS));

        IgniteKernal lastJoiningNode = gridx(getTestIgniteInstanceName(SERVERS + joiningNodes - 1));

        spi(lastJoiningNode).waitForBlocked();

        LogListener singleMsgReplyLsnr = LogListener.matches(
            Pattern.compile("Fast replied to single message .*nodeId=" + lastJoiningNode.context().localNodeId())
        ).build();

        newCoordinatorLog.registerListener(singleMsgReplyLsnr);

        spi(lastJoiningNode).stopBlock();

        assertTrue(singleMsgReplyLsnr.check(getTestTimeout()));

        if (joiningNodes > 1) {
            assertTrue(grid(1).context().cache().context().exchange().exchangeFutures().stream()
                .filter(fut -> fut.initialVersion().topologyVersion() == resTopVer)
                .findFirst()
                .orElseThrow()
                .isMerged());
        }

        affinityUnblockedLatch.countDown();

        for (IgniteInternalFuture<Ignite> joinFut : joinFuts)
            joinFut.get(getTestTimeout());

        awaitPartitionMapExchange();
    }

    /** */
    private static class BlockingAffinityFunction extends RendezvousAffinityFunction {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        private transient volatile Runnable beforeAssign;

        /** */
        BlockingAffinityFunction() {
            super(false, 32);
        }

        /** {@inheritDoc} */
        @Override public List<List<ClusterNode>> assignPartitions(AffinityFunctionContext affCtx) {
            if (beforeAssign != null)
                beforeAssign.run();

            return super.assignPartitions(affCtx);
        }
    }
}

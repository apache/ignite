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

package org.apache.ignite.internal.processors.cache;

import java.util.ArrayList;
import java.util.Collection;
import java.util.function.Predicate;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.failure.TestFailureHandler;
import org.apache.ignite.internal.GridKernalContext;
import org.apache.ignite.internal.processors.cluster.IgniteChangeGlobalStateSupport;
import org.apache.ignite.internal.util.typedef.X;
import org.apache.ignite.plugin.AbstractTestPluginProvider;
import org.apache.ignite.testframework.GridTestUtils;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.apache.ignite.cluster.ClusterState.ACTIVE;
import static org.apache.ignite.cluster.ClusterState.INACTIVE;

/** */
@RunWith(Parameterized.class)
public class ClusterActivationFailureTest extends GridCommonAbstractTest {
    /** */
    private static final int TEST_NODES_CNT = 3;

    /** */
    private static final String ACTIVATION_FAILURE = "expected activation exception";

    /** */
    private final TestPluginProvider plugin = new TestPluginProvider();

    /** */
    private final TestFailureHandler failureHnd = new TestFailureHandler(false);

    /** */
    @Parameterized.Parameter()
    public int activationInitiatorIdx;

    /** */
    @Parameterized.Parameter(1)
    public boolean pds;

    /** */
    @Parameterized.Parameters(name = "activationInitiatorIdx={0}, pds={1}")
    public static Iterable<Object[]> data() {
        Collection<Object[]> data = new ArrayList<>();

        for (int activationInitiatorIdx = 0; activationInitiatorIdx < TEST_NODES_CNT; activationInitiatorIdx++) {
            data.add(new Object[] {activationInitiatorIdx, false});
            data.add(new Object[] {activationInitiatorIdx, true});
        }

        return data;
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        super.afterTest();

        stopAllGrids();

        cleanPersistenceDir();
    }

    /** {@inheritDoc} */
    @Override protected void beforeTest() throws Exception {
        super.beforeTest();

        cleanPersistenceDir();
    }

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        return super.getConfiguration(igniteInstanceName)
            .setClusterStateOnStart(INACTIVE)
            .setCacheConfiguration(new CacheConfiguration<>(DEFAULT_CACHE_NAME))
            .setDataStorageConfiguration(new DataStorageConfiguration()
                .setDefaultDataRegionConfiguration(new DataRegionConfiguration()
                    .setPersistenceEnabled(pds)))
            .setFailureHandler(failureHnd)
            .setPluginProviders(plugin);
    }

    /** */
    @Test
    public void testErrorOnActivation() throws Exception {
        startGrids(TEST_NODES_CNT);

        plugin.failActivationWhen(ctx -> true);

        try {
            grid(activationInitiatorIdx).cluster().state(ACTIVE);

            fail();
        }
        catch (IgniteException e) {
            assertTrue(X.hasCause(e, ACTIVATION_FAILURE, IgniteCheckedException.class));
        }

        assertNull(failureHnd.failureContext());

        Ignite cli = startClientGrid(TEST_NODES_CNT);

        assertEquals(INACTIVE, cli.cluster().state());

        plugin.failActivationWhen(ctx -> false);

        grid(activationInitiatorIdx).cluster().state(ACTIVE);
        assertEquals(ACTIVE, cli.cluster().state());

        cli.cache(DEFAULT_CACHE_NAME).put(0, 0);
        assertEquals(0, cli.cache(DEFAULT_CACHE_NAME).get(0));

        if (pds)
            forceCheckpoint(grid(activationInitiatorIdx));

        cli.cluster().state(INACTIVE);
        assertEquals(INACTIVE, grid(activationInitiatorIdx).cluster().state());
        cli.cluster().state(ACTIVE);
        assertEquals(ACTIVE, grid(activationInitiatorIdx).cluster().state());
    }

    /** Retrying activation after a failure must restore the cache and its persistent data. */
    @Test
    public void testErrorOnActivationAfterDeactivation() throws Exception {
        startGrids(TEST_NODES_CNT);

        Ignite initiator = grid(activationInitiatorIdx);

        initiator.cluster().state(ACTIVE);
        awaitPartitionMapExchange();
        initiator.cache(DEFAULT_CACHE_NAME).put(0, 1);

        initiator.cluster().state(INACTIVE);
        awaitPartitionMapExchange();

        // Exercise a failure on the coordinator, the initiator and a different server.
        String failingNode = grid(activationInitiatorIdx == TEST_NODES_CNT - 1 ? 0 : 1).name();

        plugin.failActivationWhen(ctx -> failingNode.equals(ctx.igniteInstanceName()));

        Throwable err = GridTestUtils.assertThrows(log, () -> {
            initiator.cluster().state(ACTIVE);

            return null;
        }, IgniteException.class, "Failed to activate cluster");

        assertTrue(X.hasCause(err, ACTIVATION_FAILURE, IgniteCheckedException.class));

        awaitPartitionMapExchange();

        for (int i = 0; i < TEST_NODES_CNT; i++)
            assertEquals(INACTIVE, grid(i).cluster().state());

        plugin.failActivationWhen(ctx -> false);

        initiator.cluster().state(ACTIVE);
        awaitPartitionMapExchange();

        assertEquals(TEST_NODES_CNT, initiator.cluster().forServers().nodes().size());

        IgniteCache<Integer, Integer> cache = initiator.cache(DEFAULT_CACHE_NAME);

        assertNotNull(cache);

        if (pds)
            assertEquals(Integer.valueOf(1), cache.get(0));

        cache.put(0, 2);
        assertEquals(Integer.valueOf(2), cache.get(0));
    }

    /** */
    private static final class TestPluginProvider extends AbstractTestPluginProvider implements IgniteChangeGlobalStateSupport {
        /** */
        private volatile Predicate<GridKernalContext> failActivation = ctx -> false;

        /** */
        public void failActivationWhen(Predicate<GridKernalContext> failActivation) {
            this.failActivation = failActivation;
        }

        /** {@inheritDoc} */
        @Override public String name() {
            return "test-plugin";
        }

        /** {@inheritDoc} */
        @Override public void onActivate(GridKernalContext ctx) throws IgniteCheckedException {
            if (failActivation.test(ctx))
                throw new IgniteCheckedException(ACTIVATION_FAILURE);
        }

        /** {@inheritDoc} */
        @Override public void onDeActivate(GridKernalContext ignored) {
            // No-op.
        }
    }
}


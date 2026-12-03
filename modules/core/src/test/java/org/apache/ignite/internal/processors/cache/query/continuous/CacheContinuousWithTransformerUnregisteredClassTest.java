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

package org.apache.ignite.internal.processors.cache.query.continuous;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import javax.cache.configuration.FactoryBuilder;
import javax.cache.event.CacheEntryEvent;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.query.ContinuousQueryWithTransformer;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.managers.discovery.DiscoveryCustomMessage;
import org.apache.ignite.internal.processors.cache.binary.MetadataUpdateProposedMessage;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteClosure;
import org.apache.ignite.spi.discovery.tcp.TestTcpDiscoverySpi;
import org.apache.ignite.testframework.GridTestUtils;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.junit.Test;

/**
 * Checks that {@link ContinuousQueryWithTransformer} on an ATOMIC cache delivers events transformed on a remote node
 * or locally when the class of the transformer result is not registered yet.
 */
public class CacheContinuousWithTransformerUnregisteredClassTest extends GridCommonAbstractTest {

    /** */
    private static final int DFLT_SERVER_NODE_CNT = 2;

    /** While set, holds back class registration, so that the retry of a local event cannot finish early. */
    private static volatile CountDownLatch regLatch;

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName);

        CacheConfiguration<Integer, Object> ccfg = new CacheConfiguration<>(DEFAULT_CACHE_NAME);

        ccfg.setCacheMode(CacheMode.PARTITIONED);
        ccfg.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        ccfg.setBackups(1);

        cfg.setCacheConfiguration(ccfg);

        ((TestTcpDiscoverySpi)cfg.getDiscoverySpi()).discoveryHook(new GridTestUtils.DiscoveryHook() {
            @Override public void beforeDiscovery(DiscoveryCustomMessage customMsg) {
                CountDownLatch latch = regLatch;

                if (latch != null && customMsg instanceof MetadataUpdateProposedMessage)
                    U.awaitQuiet(latch);
            }
        });

        return cfg;
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        grid(0).cache(DEFAULT_CACHE_NAME).removeAll();

        super.afterTest();
    }

    /** {@inheritDoc} */
    @Override protected void beforeTestsStarted() throws Exception {
        super.beforeTestsStarted();

        startGrids(DFLT_SERVER_NODE_CNT);

        awaitPartitionMapExchange();
    }

    /** {@inheritDoc} */
    @Override protected void afterTestsStopped() throws Exception {
        stopAllGrids(true);

        super.afterTestsStopped();
    }

    /** */
    @Test
    public void testUnregisteredResultClassOnAtomicCache() throws Exception {
        List<Object> received = Collections.synchronizedList(new ArrayList<>());

        ContinuousQueryWithTransformer<Integer, Object, Person> qry = new ContinuousQueryWithTransformer<>();

        qry.setRemoteTransformerFactory(FactoryBuilder.factoryOf(new ToPerson()));

        qry.setLocalListener(evts -> {
            for (Object e : evts)
                received.add(e);
        });

        IgniteCache<Integer, Object> cache = grid(0).cache(DEFAULT_CACHE_NAME);

        int rmtKey = primaryKey(grid(1).cache(DEFAULT_CACHE_NAME));

        try (QueryCursor<?> ignored = cache.query(qry)) {
            cache.put(rmtKey, 1);
            cache.put(rmtKey, 2);
            cache.put(rmtKey, 3);

            boolean allReceived = GridTestUtils.waitForCondition(() -> received.size() == 3, 5_000);

            assertTrue("Received: " + received, allReceived);

            for (int i = 0; i < received.size(); i++) {
                Object o = received.get(i);

                assertTrue("Unexpected class: " + o.getClass().getName(), o instanceof Person);

                assertEquals(i + 1, ((Person)o).id);
            }
        }
    }

    /** */
    @Test
    public void testUnregisteredResultClassOfLocalEventOnKeepBinaryQuery() throws Exception {
        List<Object> received = Collections.synchronizedList(new ArrayList<>());

        ContinuousQueryWithTransformer<Integer, Object, LocalPerson> qry = new ContinuousQueryWithTransformer<>();

        qry.setRemoteTransformerFactory(FactoryBuilder.factoryOf(new ToLocalPerson()));

        qry.setLocalListener(evts -> {
            for (Object e : evts)
                received.add(e);
        });

        IgniteCache<Integer, Object> cache = grid(0).cache(DEFAULT_CACHE_NAME);

        // Primary on node 0, where the query runs: its result is converted to binary there, under the topology lock.
        int locKey = primaryKey(cache);

        try (QueryCursor<?> ignored = cache.withKeepBinary().query(qry)) {
            cache.put(locKey, 1);
            cache.put(locKey, 2);
            cache.put(locKey, 3);

            boolean allReceived = GridTestUtils.waitForCondition(() -> received.size() == 3, 5_000);

            assertTrue("Received: " + received, allReceived);

            for (int i = 0; i < received.size(); i++) {
                Object o = received.get(i);

                assertTrue("Unexpected class: " + o.getClass().getName(), o instanceof BinaryObject);

                assertEquals(i + 1, (int)((BinaryObject)o).field("id"));
            }
        }
    }

    /** */
    @Test
    public void testLocalEventsOrderWhenResultClassIsUnregistered() throws Exception {
        checkLocalEventsOrder(new ToOrderPersonOrValue(), false);
    }

    /** */
    @Test
    public void testLocalOnlyQueryEventsOrderWhenResultClassIsUnregistered() throws Exception {
        checkLocalEventsOrder(new ToLocalOnlyOrderPersonOrValue(), true);
    }

    /**
     * Checks that a local event, whose result class is registered in the async callback pool, is not overtaken by the
     * next event of its key.
     *
     * @param trans Transformer that returns an unregistered class for the value 1 and the value itself otherwise.
     * @param locOnly Whether the query is local-only.
     * @throws Exception If failed.
     */
    private void checkLocalEventsOrder(IgniteClosure<CacheEntryEvent<? extends Integer, ?>, Object> trans,
        boolean locOnly) throws Exception {
        List<Object> received = Collections.synchronizedList(new ArrayList<>());

        ContinuousQueryWithTransformer<Integer, Object, Object> qry = new ContinuousQueryWithTransformer<>();

        qry.setRemoteTransformerFactory(FactoryBuilder.factoryOf(trans));

        qry.setLocal(locOnly);

        qry.setLocalListener(evts -> {
            for (Object e : evts)
                received.add(e);
        });

        IgniteCache<Integer, Object> cache = grid(0).cache(DEFAULT_CACHE_NAME);

        // Primary on node 0, where the query runs: its result is converted to binary there, under the topology lock.
        int locKey = primaryKey(cache);

        try (QueryCursor<?> ignored = cache.withKeepBinary().query(qry)) {
            regLatch = new CountDownLatch(1);

            // The first result has an unregistered class: its retry waits for the held back registration.
            cache.put(locKey, 1);

            // The second result is an Integer that needs no registration.
            cache.put(locKey, 2);

            // Give the second event time to arrive before the first one, then let the registration go.
            GridTestUtils.waitForCondition(() -> !received.isEmpty(), 1_000);

            regLatch.countDown();

            boolean allReceived = GridTestUtils.waitForCondition(() -> received.size() == 2, 5_000);

            assertTrue("Received: " + received, allReceived);

            assertTrue("Unexpected events: " + received, received.get(0) instanceof BinaryObject);
            assertEquals(2, received.get(1));
        }
        finally {
            CountDownLatch latch = regLatch;

            if (latch != null)
                latch.countDown();

            regLatch = null;
        }
    }

    /** */
    private static class Person {
        /** */
        final int id;

        /** */
        Person(int id) {
            this.id = id;
        }
    }

    /** */
    private static class ToPerson implements IgniteClosure<CacheEntryEvent<? extends Integer, ?>, Person> {
        /** {@inheritDoc} */
        @Override public Person apply(CacheEntryEvent<? extends Integer, ?> evt) {
            return new Person((Integer)evt.getValue());
        }
    }

    /** Result class only for the local test, so that it is not registered by the other test. */
    private static class LocalPerson {
        /** */
        final int id;

        /** */
        LocalPerson(int id) {
            this.id = id;
        }
    }

    /** */
    private static class ToLocalPerson implements IgniteClosure<CacheEntryEvent<? extends Integer, ?>, LocalPerson> {
        /** {@inheritDoc} */
        @Override public LocalPerson apply(CacheEntryEvent<? extends Integer, ?> evt) {
            return new LocalPerson((Integer)evt.getValue());
        }
    }

    /** Result class only for the order test, so that it is not registered by the other tests. */
    private static class OrderPerson {
        /** */
        final int id;

        /** */
        OrderPerson(int id) {
            this.id = id;
        }
    }

    /** Returns an {@link OrderPerson} for the value 1 and the value itself otherwise. */
    private static class ToOrderPersonOrValue implements IgniteClosure<CacheEntryEvent<? extends Integer, ?>, Object> {
        /** {@inheritDoc} */
        @Override public Object apply(CacheEntryEvent<? extends Integer, ?> evt) {
            int val = (Integer)evt.getValue();

            return val == 1 ? new OrderPerson(val) : val;
        }
    }

    /** Result class only for the local-only order test, so that it is not registered by the other tests. */
    private static class LocalOnlyOrderPerson {
        /** */
        final int id;

        /** */
        LocalOnlyOrderPerson(int id) {
            this.id = id;
        }
    }

    /** Returns a {@link LocalOnlyOrderPerson} for the value 1 and the value itself otherwise. */
    private static class ToLocalOnlyOrderPersonOrValue
        implements IgniteClosure<CacheEntryEvent<? extends Integer, ?>, Object> {
        /** {@inheritDoc} */
        @Override public Object apply(CacheEntryEvent<? extends Integer, ?> evt) {
            int val = (Integer)evt.getValue();

            return val == 1 ? new LocalOnlyOrderPerson(val) : val;
        }
    }
}

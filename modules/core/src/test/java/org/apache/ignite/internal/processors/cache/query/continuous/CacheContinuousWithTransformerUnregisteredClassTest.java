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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.cache.configuration.FactoryBuilder;
import javax.cache.event.CacheEntryEvent;
import javax.cache.event.EventType;
import javax.cache.expiry.CreatedExpiryPolicy;
import javax.cache.expiry.Duration;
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
import org.apache.ignite.lang.IgniteFuture;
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
     * Checks that while an event of a local-only query waits for the registration of its result class, an event of
     * another key of the same partition is not held back behind it.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testLocalOnlyQueryDoesNotHoldBackOtherKeys() throws Exception {
        List<Object> received = Collections.synchronizedList(new ArrayList<>());

        ContinuousQueryWithTransformer<Integer, Object, Object> qry = new ContinuousQueryWithTransformer<>();

        qry.setRemoteTransformerFactory(FactoryBuilder.factoryOf(new ToLocalOnlyKeyPersonOrValue()));

        qry.setLocal(true);

        qry.setLocalListener(evts -> {
            for (Object e : evts)
                received.add(e);
        });

        IgniteCache<Integer, Object> cache = grid(0).cache(DEFAULT_CACHE_NAME);

        // Two keys of one partition, primary on node 0, where the query runs.
        int key = primaryKey(cache);

        int part = grid(0).affinity(DEFAULT_CACHE_NAME).partition(key);

        int otherKey = key + 1;

        while (grid(0).affinity(DEFAULT_CACHE_NAME).partition(otherKey) != part)
            otherKey++;

        try (QueryCursor<?> ignored = cache.withKeepBinary().query(qry)) {
            regLatch = new CountDownLatch(1);

            try {
                // The result has an unregistered class: its retry waits for the held back registration.
                cache.put(key, 1);

                // The result is an Integer that needs no registration, and its key has nothing waiting.
                cache.put(otherKey, 2);

                boolean otherKeyReceived = GridTestUtils.waitForCondition(() -> received.contains(2), 5_000);

                assertTrue("Received: " + received, otherKeyReceived);

                regLatch.countDown();

                boolean allReceived = GridTestUtils.waitForCondition(() -> received.size() == 2, 5_000);

                assertTrue("Received: " + received, allReceived);

                assertTrue("Unexpected events: " + received, received.get(1) instanceof BinaryObject);
            }
            finally {
                // Released before the cursor closes: closing it needs discovery, which a held back registration blocks.
                regLatch.countDown();

                regLatch = null;
            }
        }
    }

    /**
     * Checks that while an expired event waits for the registration of its result class, the next event of its key
     * does not overtake it. An expired event has no update counter, so the ordering step does not hold the next one.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testLocalExpiredEventOrderWhenResultClassIsUnregistered() throws Exception {
        String cacheName = "expiredCache";

        CacheConfiguration<Integer, Object> ccfg = new CacheConfiguration<>(cacheName);

        ccfg.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        ccfg.setBackups(1);

        // The entry stays until the next update finds it expired and fires the expired event in the update thread.
        ccfg.setEagerTtl(false);

        IgniteCache<Integer, Object> cache = grid(0).createCache(ccfg);

        try {
            List<Object> received = Collections.synchronizedList(new ArrayList<>());

            ContinuousQueryWithTransformer<Integer, Object, Object> qry = new ContinuousQueryWithTransformer<>();

            qry.setRemoteTransformerFactory(FactoryBuilder.factoryOf(new ToExpiredPersonOrValue()));

            qry.setIncludeExpired(true);

            qry.setLocalListener(evts -> {
                for (Object e : evts)
                    received.add(e);
            });

            // Primary on node 0, where the query runs: its results are converted to binary there, under the topology
            // lock.
            int locKey = primaryKey(cache);

            try (QueryCursor<?> ignored = cache.withKeepBinary().query(qry)) {
                cache.withExpiryPolicy(new CreatedExpiryPolicy(new Duration(TimeUnit.MILLISECONDS, 100)))
                    .put(locKey, 1);

                boolean firstReceived = GridTestUtils.waitForCondition(() -> received.size() == 1, 5_000);

                assertTrue("Received: " + received, firstReceived);

                // Let the entry expire.
                doSleep(500);

                regLatch = new CountDownLatch(1);

                try {
                    // Fires the expired event, whose result has an unregistered class, and then the created event,
                    // whose result is an Integer that needs no registration.
                    cache.put(locKey, 2);

                    // Give the created event time to overtake the expired one, then let the registration go.
                    GridTestUtils.waitForCondition(() -> received.contains(2), 1_000);

                    regLatch.countDown();

                    boolean allReceived = GridTestUtils.waitForCondition(() -> received.size() == 3, 5_000);

                    assertTrue("Received: " + received, allReceived);

                    assertEquals(1, received.get(0));
                    assertTrue("Unexpected events: " + received, received.get(1) instanceof BinaryObject);
                    assertEquals(2, received.get(2));
                }
                finally {
                    // Released before the cursor closes: closing it needs discovery, which a held back registration
                    // blocks.
                    regLatch.countDown();

                    regLatch = null;
                }
            }
        }
        finally {
            grid(0).destroyCache(cacheName);
        }
    }

    /**
     * Checks that a local event, whose result class is registered in the async callback pool, is not overtaken by the
     * next events of its key: neither while it waits for the registration nor while the listener gets it.
     *
     * @param trans Transformer that returns an unregistered class for the value 1 and the value itself otherwise.
     * @param locOnly Whether the query is local-only.
     * @throws Exception If failed.
     */
    private void checkLocalEventsOrder(IgniteClosure<CacheEntryEvent<? extends Integer, ?>, Object> trans,
        boolean locOnly) throws Exception {
        List<Object> received = Collections.synchronizedList(new ArrayList<>());

        AtomicBoolean firstCall = new AtomicBoolean(true);

        CountDownLatch inFirstCall = new CountDownLatch(1);

        CountDownLatch lsnrLatch = new CountDownLatch(1);

        ContinuousQueryWithTransformer<Integer, Object, Object> qry = new ContinuousQueryWithTransformer<>();

        qry.setRemoteTransformerFactory(FactoryBuilder.factoryOf(trans));

        qry.setLocal(locOnly);

        qry.setLocalListener(evts -> {
            // The first call waits before it records its events, so that a later event could overtake them.
            if (firstCall.compareAndSet(true, false)) {
                inFirstCall.countDown();

                try {
                    lsnrLatch.await(10, TimeUnit.SECONDS);
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }

            for (Object e : evts)
                received.add(e);
        });

        IgniteCache<Integer, Object> cache = grid(0).cache(DEFAULT_CACHE_NAME);

        // Primary on node 0, where the query runs: its result is converted to binary there, under the topology lock.
        int locKey = primaryKey(cache);

        try (QueryCursor<?> ignored = cache.withKeepBinary().query(qry)) {
            regLatch = new CountDownLatch(1);

            try {
                // The first result has an unregistered class: its retry waits for the held back registration.
                cache.put(locKey, 1);

                // The second result is an Integer that needs no registration.
                cache.put(locKey, 2);

                // Give the second event time to arrive before the first one, then let the registration go.
                inFirstCall.await(1, TimeUnit.SECONDS);

                regLatch.countDown();

                // The retried event is in the listener now: the third event must wait behind it.
                assertTrue("The listener was not called", inFirstCall.await(5, TimeUnit.SECONDS));

                IgniteFuture<Void> fut = cache.putAsync(locKey, 3);

                // Give the third event time to reach the listener; the put may wait until the listener returns.
                GridTestUtils.waitForCondition(fut::isDone, 1_000);

                lsnrLatch.countDown();

                fut.get(5, TimeUnit.SECONDS);

                boolean allReceived = GridTestUtils.waitForCondition(() -> received.size() == 3, 5_000);

                assertTrue("Received: " + received, allReceived);

                assertTrue("Unexpected events: " + received, received.get(0) instanceof BinaryObject);
                assertEquals(2, received.get(1));
                assertEquals(3, received.get(2));
            }
            finally {
                // Released before the cursor closes: closing it needs discovery, which a held back registration blocks.
                regLatch.countDown();

                regLatch = null;

                lsnrLatch.countDown();
            }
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

    /** Result class only for the local-only other key test, so that it is not registered by the other tests. */
    private static class LocalOnlyKeyPerson {
        /** */
        final int id;

        /** */
        LocalOnlyKeyPerson(int id) {
            this.id = id;
        }
    }

    /** Returns a {@link LocalOnlyKeyPerson} for the value 1 and the value itself otherwise. */
    private static class ToLocalOnlyKeyPersonOrValue
        implements IgniteClosure<CacheEntryEvent<? extends Integer, ?>, Object> {
        /** {@inheritDoc} */
        @Override public Object apply(CacheEntryEvent<? extends Integer, ?> evt) {
            int val = (Integer)evt.getValue();

            return val == 1 ? new LocalOnlyKeyPerson(val) : val;
        }
    }

    /** Result class only for the expired event test, so that it is not registered by the other tests. */
    private static class ExpiredPerson {
        /** */
        final int id;

        /** */
        ExpiredPerson(int id) {
            this.id = id;
        }
    }

    /** Returns an {@link ExpiredPerson} for an expired event and the new value otherwise. */
    private static class ToExpiredPersonOrValue
        implements IgniteClosure<CacheEntryEvent<? extends Integer, ?>, Object> {
        /** {@inheritDoc} */
        @Override public Object apply(CacheEntryEvent<? extends Integer, ?> evt) {
            return evt.getEventType() == EventType.EXPIRED ? new ExpiredPerson(evt.getKey()) : evt.getValue();
        }
    }
}

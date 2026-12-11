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
import org.apache.ignite.lang.IgniteClosure;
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

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName);

        CacheConfiguration<Integer, Object> ccfg = new CacheConfiguration<>(DEFAULT_CACHE_NAME);

        ccfg.setCacheMode(CacheMode.PARTITIONED);
        ccfg.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        ccfg.setBackups(1);

        cfg.setCacheConfiguration(ccfg);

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
    public void testUnregisteredResultClassOfLocalOnlyQueryEvent() throws Exception {
        List<Object> received = Collections.synchronizedList(new ArrayList<>());

        ContinuousQueryWithTransformer<Integer, Object, LocalOnlyPerson> qry = new ContinuousQueryWithTransformer<>();

        qry.setRemoteTransformerFactory(FactoryBuilder.factoryOf(new ToLocalOnlyPerson()));

        qry.setLocal(true);

        qry.setLocalListener(evts -> {
            for (Object e : evts)
                received.add(e);
        });

        IgniteCache<Integer, Object> cache = grid(0).cache(DEFAULT_CACHE_NAME);

        // Primary on node 0, where the query runs: its result is converted to binary there, under the topology lock.
        int locKey = primaryKey(cache);

        try (QueryCursor<?> ignored = cache.withKeepBinary().query(qry)) {
            // One event only: a local-only query has no ordering step, so a later event could arrive before it.
            cache.put(locKey, 1);

            boolean evtReceived = GridTestUtils.waitForCondition(() -> received.size() == 1, 5_000);

            assertTrue("Received: " + received, evtReceived);

            Object o = received.get(0);

            assertTrue("Unexpected class: " + o.getClass().getName(), o instanceof BinaryObject);

            assertEquals(1, (int)((BinaryObject)o).field("id"));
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

    /** Result class only for the local-only test, so that it is not registered by the other tests. */
    private static class LocalOnlyPerson {
        /** */
        final int id;

        /** */
        LocalOnlyPerson(int id) {
            this.id = id;
        }
    }

    /** */
    private static class ToLocalOnlyPerson
        implements IgniteClosure<CacheEntryEvent<? extends Integer, ?>, LocalOnlyPerson> {
        /** {@inheritDoc} */
        @Override public LocalOnlyPerson apply(CacheEntryEvent<? extends Integer, ?> evt) {
            return new LocalOnlyPerson((Integer)evt.getValue());
        }
    }
}

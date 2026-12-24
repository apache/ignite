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

import java.util.List;
import javax.cache.Cache;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.query.ScanQuery;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.util.lang.RunnableX;
import org.apache.ignite.lang.IgniteBiPredicate;
import org.junit.Test;

import static org.apache.ignite.cache.CacheAtomicityMode.TRANSACTIONAL;
import static org.apache.ignite.cache.CacheMode.PARTITIONED;
import static org.apache.ignite.cache.CacheRebalanceMode.SYNC;
import static org.apache.ignite.cache.CacheWriteSynchronizationMode.FULL_SYNC;

/**
 *
 */
public class IgniteCacheScanPredicateDeploymentSelfTest extends AbstractTransactionalQueryTest {
    /** Test value. */
    protected static final String TEST_PREDICATE = "org.apache.ignite.tests.p2p.CacheDeploymentAlwaysTruePredicate";

    /** Test key. */
    protected static final String TEST_KEY = "org.apache.ignite.tests.p2p.CacheDeploymentTestKey";

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName);

        if (getTestIgniteInstanceName(3).equals(igniteInstanceName))
            cfg.setClassLoader(getExternalClassLoader());

        cfg.setCacheConfiguration(cacheConfiguration());

        cfg.setConnectorConfiguration(null);

        return cfg;
    }

    /** {@inheritDoc} */
    @Override protected void init() throws Exception {
        // No-op
    }

    /**
     * @return Cache configuration.
     * @throws Exception In case of error.
     */
    protected CacheConfiguration cacheConfiguration() throws Exception {
        CacheConfiguration cfg = defaultCacheConfiguration();

        cfg.setCacheMode(PARTITIONED);
        cfg.setWriteSynchronizationMode(FULL_SYNC);
        cfg.setRebalanceMode(SYNC);
        cfg.setAtomicityMode(atomicityMode());
        cfg.setBackups(1);

        return cfg;
    }

    /** */
    protected CacheAtomicityMode atomicityMode() {
        return TRANSACTIONAL;
    }

    /**
     * @throws Exception In case of error.
     */
    @Test
    public void testDeployScanPredicate() throws Exception {
        // It is important that there are no too many keys.
        doTestDeployScanPredicate(1, ScanQuery.DFLT_PAGE_SIZE, false);
    }

    /** Checks that a query with a peer deployed predicate can load several pages */
    @Test
    public void testDeployScanPredicateSeveralPages() throws Exception {
        doTestDeployScanPredicate(100, 10, false);
    }

    /** Checks that a query with a peer deployed predicate can skip keys of a class unknown to the other nodes. */
    @Test
    public void testDeployScanPredicateP2PKeys() throws Exception {
        doTestDeployScanPredicate(10, ScanQuery.DFLT_PAGE_SIZE, true);
    }

    /** */
    private void doTestDeployScanPredicate(int cnt, int pageSize, boolean p2pKeys) throws Exception {
        startGrids(4);

        awaitPartitionMapExchange();

        try {
            IgniteCache<Object, Object> cache = grid(3).cache(DEFAULT_CACHE_NAME);

            Class keyCls = grid(3).configuration().getClassLoader().loadClass(TEST_KEY);

            for (int i = 0; i < cnt; i++)
                put(grid(3), cache, p2pKeys ? keyCls.getConstructor(String.class).newInstance(String.valueOf(i)) : i, i);

            Class predCls = grid(3).configuration().getClassLoader().loadClass(TEST_PREDICATE);

            IgniteBiPredicate<Object, Object> pred = (IgniteBiPredicate<Object, Object>)predCls.newInstance();

            RunnableX check = () -> {
                // The key class is unknown to the other nodes, so the predicate must get binary objects.
                IgniteCache<Object, Object> qryCache = p2pKeys ? cache.withKeepBinary() : cache;

                List<Cache.Entry<Object, Object>> all = qryCache.query(new ScanQuery<>(pred).setPageSize(pageSize)).getAll();

                assertEquals(cnt, all.size());
            };

            if (txMode == TestTransactionMode.NONE)
                check.run();
            else
                txAction(grid(3), check);
        }
        finally {
            clearTransaction();

            stopAllGrids();
        }
    }
}

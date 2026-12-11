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

package org.apache.ignite.internal.cache.query.index.sorted.inline;

import java.util.Collections;
import java.util.LinkedHashMap;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteSystemProperties;
import org.apache.ignite.cache.QueryEntity;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.testframework.ListeningTestLogger;
import org.apache.ignite.testframework.LogListener;
import org.apache.ignite.testframework.junits.WithSystemProperty;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.junit.Test;

/**
 * Tests that the inline size recommendation is logged for the first row that can not be fully inlined into the index
 * and then not more often than once per {@link IgniteSystemProperties#IGNITE_THROTTLE_INLINE_SIZE_CALCULATION}
 * milliseconds.
 */
public class InlineRecommenderThrottleSelfTest extends GridCommonAbstractTest {
    /** */
    private static final String RECOMMENDATION_MSG = "cannot be fully inlined";

    /** Throttle timeout in milliseconds for the test that expects the recommendation to be logged again. */
    private static final long THROTTLE_TIMEOUT = 100;

    /** Number of the keys updated by a test, see {@link #updateKey}. */
    private static final int KEYS = 5;

    /** Listener for the logged recommendations, it is created by a test before the grid start. */
    private LogListener lsnr;

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String instanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(instanceName);

        LinkedHashMap<String, String> fields = new LinkedHashMap<>();

        fields.put("id", String.class.getName());

        // The key is the only indexed field of the cache, so a single index can log the recommendation.
        cfg.setCacheConfiguration(new CacheConfiguration<String, Integer>(DEFAULT_CACHE_NAME)
            .setQueryEntities(Collections.singleton(new QueryEntity()
                .setKeyType(String.class.getName())
                .setValueType(Integer.class.getName())
                .setKeyFieldName("id")
                .setFields(fields))));

        cfg.setGridLogger(new ListeningTestLogger(log, lsnr));

        return cfg;
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        stopAllGrids();

        super.afterTest();
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    @WithSystemProperty(key = IgniteSystemProperties.IGNITE_THROTTLE_INLINE_SIZE_CALCULATION, value = "0")
    public void testRecommendationIsLoggedOnEveryUpdateIfThrottlingDisabled() throws Exception {
        lsnr = LogListener.matches(RECOMMENDATION_MSG).times(KEYS).build();

        startGrid(0);

        for (int i = 0; i < KEYS; i++)
            updateKey(grid(0).cache(DEFAULT_CACHE_NAME), i);

        assertTrue("The recommendation must be logged for every update if the throttling is disabled", lsnr.check());
    }

    /**
     * The default throttle timeout is much longer than the test, so only the first update must log the recommendation.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testRecommendationIsLoggedOncePerThrottleTimeout() throws Exception {
        lsnr = LogListener.matches(RECOMMENDATION_MSG).times(1).build();

        startGrid(0);

        for (int i = 0; i < KEYS; i++)
            updateKey(grid(0).cache(DEFAULT_CACHE_NAME), i);

        assertTrue("The recommendation must be logged exactly once for " + KEYS + " updates within the " +
            "throttle timeout", lsnr.check());
    }

    /**
     * The number of the recommender invocations per update is an implementation detail, so any number of the
     * recommendations is accepted here, but at least one of them must be logged after the throttle timeout passed.
     *
     * @throws Exception If failed.
     */
    @Test
    @WithSystemProperty(key = IgniteSystemProperties.IGNITE_THROTTLE_INLINE_SIZE_CALCULATION,
        value = "" + THROTTLE_TIMEOUT)
    public void testRecommendationIsLoggedAgainAfterThrottleTimeout() throws Exception {
        lsnr = LogListener.matches(RECOMMENDATION_MSG).build();

        startGrid(0);

        IgniteCache<String, Integer> cache = grid(0).cache(DEFAULT_CACHE_NAME);

        updateKey(cache, 0);

        assertTrue("The first update must log the recommendation", lsnr.check());

        lsnr.reset();

        // The recommender is throttled by the same clock, and the timestamp of the check above is not later than the
        // current time, so the next check is guaranteed to be performed after the timeout passes.
        long waitUntil = U.currentTimeMillis() + THROTTLE_TIMEOUT;

        while (U.currentTimeMillis() < waitUntil)
            Thread.sleep(10);

        updateKey(cache, 1);

        assertTrue("The recommendation must be logged again after the throttle timeout passed", lsnr.check());
    }

    /**
     * Inserts a key and updates it. The recommendation is logged only for an inline size bigger than all the sizes
     * calculated before, so the key grows with the index. As the keys differ in the first character, an insert is
     * decided by the inlined prefix and never reaches the recommender, an update of the existing key does.
     *
     * @param cache Cache.
     * @param idx Index of the key.
     */
    private void updateKey(IgniteCache<String, Integer> cache, int idx) {
        String key = (char)('a' + idx) + "x".repeat(100 * (idx + 1));

        cache.put(key, idx);
        cache.put(key, idx);
    }
}

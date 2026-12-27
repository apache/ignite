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

package org.apache.ignite.internal.processors.cache.index;

import java.util.Collections;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.cache.QueryEntity;
import org.apache.ignite.cache.query.IndexQuery;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.cache.query.index.sorted.IndexRowCache;
import org.apache.ignite.internal.management.cache.ValidateIndexesClosure;
import org.apache.ignite.spi.metric.LongMetric;
import org.apache.ignite.testframework.junits.WithSystemProperty;
import org.junit.Test;

import static org.apache.ignite.IgniteSystemProperties.IGNITE_BPLUS_TREE_DISABLE_METRICS;
import static org.apache.ignite.cache.query.IndexQueryCriteriaBuilder.gte;
import static org.apache.ignite.cache.query.IndexQueryCriteriaBuilder.in;
import static org.apache.ignite.internal.metric.IoStatisticsHolderIndex.FULL_ROW_READS;
import static org.apache.ignite.internal.metric.IoStatisticsHolderIndex.HASH_PK_IDX_NAME;
import static org.apache.ignite.internal.metric.IoStatisticsType.HASH_INDEX;
import static org.apache.ignite.internal.metric.IoStatisticsType.SORTED_INDEX;
import static org.apache.ignite.internal.processors.metric.impl.MetricUtils.metricName;

/** Tests cache row lookups caused by insufficient index inline data. */
public class FullRowReadMetricTest extends AbstractIndexingCommonTest {
    /** */
    private static final String CACHE_NAME = "TEST_CACHE";

    /** */
    private static final String TABLE_NAME = "TEST_TABLE";

    /** */
    private static final String VALUE_TYPE = "TEST_VALUE";

    /** */
    private static final String IDX_NAME = "IDX_NAME";

    /** */
    private IgniteEx ignite;

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        stopAllGrids();

        super.afterTest();
    }

    /** Query fallbacks are counted with cache statistics disabled, including when inlining is disabled. */
    @Test
    public void testMetricForIndexQuery() throws Exception {
        checkIndexQuery(1, false);
    }

    /** */
    @Test
    public void testMetricWithoutInline() throws Exception {
        checkIndexQuery(0, false);
    }

    /** Repeated lookups still count when the full rows are served by the on-heap index row cache. */
    @Test
    public void testMetricWithOnheapRowCache() throws Exception {
        checkIndexQuery(1, true);
    }

    /** The B+tree page operation metrics switch does not disable index IO statistics. */
    @Test
    @WithSystemProperty(key = IGNITE_BPLUS_TREE_DISABLE_METRICS, value = "true")
    public void testMetricWhenPageOperationMetricsDisabled() throws Exception {
        checkIndexQuery(1, false);
    }

    /** Writes must not be mistaken for query comparisons. */
    @Test
    public void testIndexUpdatesAreNotCounted() throws Exception {
        IgniteCache<Integer, BinaryObject> cache = createCache(false);

        createIndex(IDX_NAME, "name", 1);

        put(cache, 1, "common-prefix-first");
        put(cache, 2, "common-prefix-second");
        put(cache, 1, "common-prefix-updated");
        cache.remove(2);

        assertEquals(0, fullRowReads(IDX_NAME));

        assertNull(ignite.context().metric()
            .registry(metricName(HASH_INDEX.metricGroupName(), CACHE_NAME, HASH_PK_IDX_NAME)).findMetric(FULL_ROW_READS));
    }

    /** Building an index over existing data and validating it must not count as query lookups. */
    @Test
    public void testIndexBuildAndValidationAreNotCounted() throws Exception {
        IgniteCache<Integer, BinaryObject> cache = createCache(false);

        put(cache, 1, "common-prefix-first");
        put(cache, 2, "common-prefix-second");

        createIndex(IDX_NAME, "name", 1);

        assertEquals(0, fullRowReads(IDX_NAME));

        ValidateIndexesClosure clo = new ValidateIndexesClosure(
            () -> false, Collections.singleton(CACHE_NAME), 0, 0, false, true);

        ignite.context().resource().injectGeneric(clo);

        assertFalse(clo.call().hasIssues());
        assertEquals(0, fullRowReads(IDX_NAME));
    }

    /** A query changes the counter of its own index only. */
    @Test
    public void testOnlyUsedIndexIsCounted() throws Exception {
        IgniteCache<Integer, BinaryObject> cache = createCache(false);

        createIndex(IDX_NAME, "name", 1);
        createIndex("IDX_OTHER", "other", 1);

        put(cache, 1, "common-prefix-first");
        put(cache, 2, "common-prefix-second");

        IndexQuery<Integer, BinaryObject> qry = new IndexQuery<Integer, BinaryObject>(VALUE_TYPE, IDX_NAME)
            .setCriteria(gte("name", "common-prefix-first"));

        assertEquals(2, cache.query(qry).getAll().size());
        assertTrue(fullRowReads(IDX_NAME) > 0);
        assertEquals(0, fullRowReads("IDX_OTHER"));
    }

    /** Checks both the IN and range fallback paths, repeating queries to exercise cached rows. */
    private void checkIndexQuery(int inlineSize, boolean onheap) throws Exception {
        IgniteCache<Integer, BinaryObject> cache = createCache(onheap);

        createIndex(IDX_NAME, "name", inlineSize);

        String target = "common-prefix-target";

        put(cache, 1, target);
        put(cache, 2, "common-prefix-other");

        assertFalse(cache.getConfiguration(CacheConfiguration.class).isStatisticsEnabled());
        assertEquals(0, fullRowReads(IDX_NAME));

        for (int i = 0; i < 2; i++) {
            long before = fullRowReads(IDX_NAME);

            IndexQuery<Integer, BinaryObject> qry = new IndexQuery<Integer, BinaryObject>(VALUE_TYPE, IDX_NAME)
                .setCriteria(in("name", Collections.singleton(target)));

            assertEquals(1, cache.query(qry).getAll().size());
            assertTrue(fullRowReads(IDX_NAME) > before);

            if (onheap) {
                IndexRowCache rowCache = ignite.context().indexProcessor().idxRowCacheRegistry()
                    .forGroup(ignite.cachex(CACHE_NAME).context().groupId());

                assertNotNull(rowCache);
                assertTrue(rowCache.size() > 0);
            }

            before = fullRowReads(IDX_NAME);

            qry = new IndexQuery<Integer, BinaryObject>(VALUE_TYPE, IDX_NAME).setCriteria(gte("name", target));

            assertEquals(1, cache.query(qry).getAll().size());
            assertTrue(fullRowReads(IDX_NAME) > before);
        }
    }

    /** Creates a cache with statistics disabled by default. */
    private IgniteCache<Integer, BinaryObject> createCache(boolean onheap) throws Exception {
        ignite = startGrid();

        QueryEntity qryEntity = new QueryEntity()
            .setTableName(TABLE_NAME)
            .setKeyType(Integer.class.getName())
            .setValueType(VALUE_TYPE)
            .addQueryField("name", String.class.getName(), null)
            .addQueryField("other", String.class.getName(), null);

        return ignite.createCache(new CacheConfiguration<Integer, BinaryObject>(CACHE_NAME)
            .setSqlSchema("PUBLIC")
            .setSqlOnheapCacheEnabled(onheap)
            .setQueryEntities(Collections.singleton(qryEntity))).withKeepBinary();
    }

    /** */
    private void createIndex(String idxName, String field, int inlineSize) {
        ignite.cache(CACHE_NAME).query(new SqlFieldsQuery(
            "CREATE INDEX " + idxName + " ON " + TABLE_NAME + '(' + field + ") INLINE_SIZE " + inlineSize)).getAll();
    }

    /** */
    private void put(IgniteCache<Integer, BinaryObject> cache, int key, String name) {
        cache.put(key, ignite.binary().builder(VALUE_TYPE)
            .setField("name", name)
            .setField("other", "common-prefix-" + key)
            .build());
    }

    /** */
    private long fullRowReads(String idxName) {
        LongMetric metric = ignite.context().metric()
            .registry(metricName(SORTED_INDEX.metricGroupName(), CACHE_NAME, idxName)).findMetric(FULL_ROW_READS);

        assertNotNull(metric);

        return metric.value();
    }
}

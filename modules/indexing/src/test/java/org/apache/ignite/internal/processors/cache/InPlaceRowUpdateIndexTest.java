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
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.QueryEntity;
import org.apache.ignite.cache.QueryIndex;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.binary.BinaryObjectEx;
import org.apache.ignite.internal.processors.cache.binary.CacheObjectBinaryProcessorImpl;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.junit.Test;

import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Tests the interaction between in-place row updates and index maintenance. An in-place update keeps the row
 * link, so index entries (key, link) stay valid only while none of the indexed fields changed; a value type
 * change must also reject in-place, otherwise the old type's index entries turn into live stale ones.
 */
public class InPlaceRowUpdateIndexTest extends GridCommonAbstractTest {
    /** Wait timeout for asynchronous index creation. */
    private static final long WAIT_MS = 10_000;

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName);

        LinkedHashMap<String, String> fields = new LinkedHashMap<>();
        fields.put("f", Integer.class.getName());
        fields.put("g", String.class.getName());

        QueryEntity qe = new QueryEntity()
            .setTableName("EntityA")
            .setKeyType(Integer.class.getName())
            .setValueType(EntityA.class.getName())
            .setFields(fields)
            .setIndexes(Collections.singletonList(new QueryIndex("f", true)));

        CacheConfiguration<Integer, Object> ccfg = new CacheConfiguration<>("inplace_cache");
        ccfg.setQueryEntities(Collections.singleton(qe));

        // Second cache with a SQL alias on the indexed field: the index descriptor holds the SQL name
        // while the binary context knows only the binary field name.
        LinkedHashMap<String, String> aliasedFields = new LinkedHashMap<>();
        aliasedFields.put("f", Integer.class.getName());
        aliasedFields.put("g", String.class.getName());

        LinkedHashMap<String, String> aliases = new LinkedHashMap<>();
        aliases.put("f", "f_aliased");

        QueryEntity qeAliased = new QueryEntity()
            .setTableName("EntityA")
            .setKeyType(Integer.class.getName())
            .setValueType(EntityA.class.getName())
            .setFields(aliasedFields)
            .setAliases(aliases)
            .setIndexes(Collections.singletonList(new QueryIndex("f", true)));

        CacheConfiguration<Integer, Object> ccfgAliased = new CacheConfiguration<>("aliased_cache");
        ccfgAliased.setQueryEntities(Collections.singleton(qeAliased));

        cfg.setCacheConfiguration(ccfg, ccfgAliased);

        return cfg;
    }

    /** {@inheritDoc} */
    @Override protected void beforeTest() throws Exception {
        super.beforeTest();

        startGrids(1);
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        stopAllGrids();

        super.afterTest();
    }

    /**
     * Updates only a non-indexed field of the same size: in-place update is allowed, the index must keep
     * returning the row with the fresh non-indexed value.
     */
    @Test
    public void testNonIndexedFieldChange() throws Exception {
        IgniteCache<Integer, Object> cache = grid(0).cache("inplace_cache");

        cache.put(1, new EntityA(5, "x"));

        assertTrue("Timed out waiting for index", waitForCondition(() -> count(cache, 5) == 1, WAIT_MS));

        cache.put(1, new EntityA(5, "y"));

        List<String> res = queryField(cache, 5);

        assertEquals(1, res.size());
        assertEquals("y", res.get(0));
    }

    /**
     * Changes the indexed field: in-place must be rejected and the index must point to the new value only.
     */
    @Test
    public void testIndexedFieldChange() throws Exception {
        IgniteCache<Integer, Object> cache = grid(0).cache("inplace_cache");

        cache.put(1, new EntityA(5, "x"));

        assertTrue("Timed out waiting for index", waitForCondition(() -> count(cache, 5) == 1, WAIT_MS));

        cache.put(1, new EntityA(6, "x"));

        assertTrue("Timed out waiting for new index value", waitForCondition(() -> count(cache, 6) == 1, WAIT_MS));

        assertEquals(0, count(cache, 5));
    }

    /**
     * Changes the value type to another class of the identical serialized size: in-place must be rejected,
     * otherwise the old type's index entry stays live on the same row link and the query on the old type
     * returns the row of the new type.
     */
    @Test
    public void testValueTypeNameChange() throws Exception {
        IgniteCache<Integer, Object> cache = grid(0).cache("inplace_cache");

        EntityA a = new EntityA(5, "x");
        EntityB b = new EntityB(7, "x");

        // Precondition for the in-place check: identical serialized sizes.
        CacheObjectBinaryProcessorImpl coProc = (CacheObjectBinaryProcessorImpl)grid(0).context().cacheObjects();
        BinaryObjectEx aBin = (BinaryObjectEx)coProc.toBinary(a, false);
        BinaryObjectEx bBin = (BinaryObjectEx)coProc.toBinary(b, false);

        assertEquals("Precondition: serialized sizes must be equal", aBin.bytes().length, bBin.bytes().length);

        cache.put(1, a);

        assertTrue("Timed out waiting for index", waitForCondition(() -> count(cache, 5) == 1, WAIT_MS));

        cache.put(1, b);

        assertEquals(0, count(cache, 5));
    }

    /**
     * Changes the indexed field of a cache whose indexed field carries a SQL alias: the in-place check must
     * resolve the alias back to the binary field name, otherwise the change is missed and the index goes
     * stale (or, conversely, the field is never comparable and in-place never happens).
     */
    @Test
    public void testAliasedIndexedFieldChange() throws Exception {
        IgniteCache<Integer, Object> cache = grid(0).cache("aliased_cache");

        cache.put(1, new EntityA(5, "x"));

        assertTrue("Timed out waiting for index", waitForCondition(() -> aliasedCount(cache, 5) == 1, WAIT_MS));

        cache.put(1, new EntityA(6, "x"));

        assertTrue("Timed out waiting for new index value",
            waitForCondition(() -> aliasedCount(cache, 6) == 1, WAIT_MS));

        assertEquals(0, aliasedCount(cache, 5));
    }

    /**
     * @param cache Cache.
     * @param f Value of the indexed field.
     * @return Number of entries with the given indexed field value.
     */
    private int count(IgniteCache<?, ?> cache, int f) {
        SqlFieldsQuery qry = new SqlFieldsQuery("SELECT COUNT(*) FROM EntityA WHERE f = ?").setArgs(f);

        List<List<?>> rows = cache.query(qry).getAll();

        List<?> row = rows.get(0);

        return ((Number)row.get(0)).intValue();
    }

    /**
     * @param cache Cache.
     * @param f Value of the indexed field.
     * @return All values of the non-indexed field for entries matching the indexed field value.
     */
    private List<String> queryField(IgniteCache<?, ?> cache, int f) {
        SqlFieldsQuery qry = new SqlFieldsQuery("SELECT g FROM EntityA WHERE f = ?").setArgs(f);

        List<List<?>> rows = cache.query(qry).getAll();

        List<String> res = new ArrayList<>();

        for (List<?> row : rows)
            res.add((String)row.get(0));

        return res;
    }

    /**
     * @param cache Cache.
     * @param f Value of the indexed field.
     * @return Number of entries with the given indexed field value, queried by the SQL alias column name.
     */
    private int aliasedCount(IgniteCache<?, ?> cache, int f) {
        SqlFieldsQuery qry = new SqlFieldsQuery("SELECT COUNT(*) FROM EntityA WHERE f_aliased = ?").setArgs(f);

        List<List<?>> rows = cache.query(qry).getAll();

        List<?> row = rows.get(0);

        return ((Number)row.get(0)).intValue();
    }

    /** */
    public static class EntityA {
        /** */
        public Integer f;

        /** */
        public String g;

        /** */
        public EntityA() {
            // No args.
        }

        /**
         * @param f Indexed field.
         * @param g Non-indexed field.
         */
        public EntityA(Integer f, String g) {
            this.f = f;
            this.g = g;
        }
    }

    /**
     * A different type with an identical serialized size for the same key: same number of fields, same field
     * types, same string length.
     */
    public static class EntityB {
        /** */
        public Integer h;

        /** */
        public String s;

        /** */
        public EntityB() {
            // No args.
        }

        /**
         * @param h Field.
         * @param s Field.
         */
        public EntityB(Integer h, String s) {
            this.h = h;
            this.s = s;
        }
    }
}
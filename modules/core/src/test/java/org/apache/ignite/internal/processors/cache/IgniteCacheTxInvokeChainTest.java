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

import java.util.Collection;
import javax.cache.processor.EntryProcessorException;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.cache.CacheEntryProcessor;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.processors.cache.IgniteCacheInvokeAbstractTest.TestValue;
import org.apache.ignite.testframework.GridTestUtils;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.apache.ignite.transactions.Transaction;
import org.apache.ignite.transactions.TransactionConcurrency;
import org.apache.ignite.transactions.TransactionIsolation;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static java.util.Arrays.asList;
import static org.apache.ignite.cache.CacheAtomicityMode.TRANSACTIONAL;
import static org.apache.ignite.cache.CacheMode.PARTITIONED;
import static org.apache.ignite.cache.CachePeekMode.BACKUP;
import static org.apache.ignite.cache.CachePeekMode.PRIMARY;
import static org.apache.ignite.cache.CacheWriteSynchronizationMode.FULL_SYNC;

/** */
@RunWith(Parameterized.class)
public class IgniteCacheTxInvokeChainTest extends GridCommonAbstractTest {
    /** */
    private static final String PROC_ERR_MSG = "Entry processor failed";

    /** */
    @Parameterized.Parameter
    public TransactionConcurrency txConcurrency;

    /** */
    @Parameterized.Parameter(1)
    public TransactionIsolation txIsolation;

    /** @return Transaction concurrency and isolation combinations. */
    @Parameterized.Parameters(name = "concurrency={0}, isolation={1}")
    public static Collection<Object[]> parameters() {
        return GridTestUtils.cartesianProduct(asList(TransactionConcurrency.values()), asList(TransactionIsolation.values()));
    }

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        return super.getConfiguration(igniteInstanceName)
            .setCacheConfiguration(new CacheConfiguration<>(DEFAULT_CACHE_NAME)
                .setCacheMode(PARTITIONED)
                .setAtomicityMode(TRANSACTIONAL)
                .setWriteSynchronizationMode(FULL_SYNC)
                .setBackups(1));
    }

    /** {@inheritDoc} */
    @Override protected void beforeTestsStarted() throws Exception {
        startGridsMultiThreaded(2);

        awaitPartitionMapExchange();
    }

    /** {@inheritDoc} */
    @Override protected void afterTestsStopped() throws Exception {
        stopAllGrids();
    }

    /** */
    @Test
    public void testInvokeInsertAfterRemoveInSameTransaction() {
        IgniteCache<Integer, Integer> cache = grid(0).cache(DEFAULT_CACHE_NAME);
        int key = primaryKey(cache);

        IgniteCache<Integer, Integer> backup = backupCache(key, cache.getName());

        cache.put(key, 10);

        try (Transaction tx = grid(0).transactions().txStart(txConcurrency, txIsolation)) {
            assertEquals(Integer.valueOf(10), cache.invoke(key, remove()));
            assertEquals(Boolean.TRUE, cache.invoke(key, insert(20)));
            assertEquals(Integer.valueOf(20), cache.get(key));

            tx.commit();
        }

        assertEquals(Integer.valueOf(20), cache.localPeek(key, PRIMARY));
        assertEquals(Integer.valueOf(20), backup.localPeek(key, BACKUP));
    }

    /** */
    @Test
    public void testInvokeChainStopsOnErrorOnPrimaryAndBackup() {
        IgniteCache<Integer, Integer> cache = grid(0).cache(DEFAULT_CACHE_NAME);
        int key = primaryKey(cache);

        IgniteCache<Integer, Integer> backup = backupCache(key, cache.getName());

        cache.put(key, 10);

        try (Transaction tx = grid(0).transactions().txStart(txConcurrency, txIsolation)) {
            assertEquals(Integer.valueOf(10), cache.invoke(key, remove()));

            GridTestUtils.assertThrows(log, () -> cache.invoke(key, setValueAndThrow(30, PROC_ERR_MSG)),
                EntryProcessorException.class, PROC_ERR_MSG);

            GridTestUtils.assertThrows(log, () -> cache.invoke(key, insert(20)),
                EntryProcessorException.class, PROC_ERR_MSG);

            tx.commit();
        }

        assertNull(cache.localPeek(key, PRIMARY));
        assertNull(backup.localPeek(key, BACKUP));
    }

    /** */
    @Test
    public void testInvokeChainKeepsIntermediateValueBinary() {
        IgniteCache<Integer, Object> cache = grid(0).<Integer, Object>cache(DEFAULT_CACHE_NAME).withKeepBinary();
        int key = primaryKey(cache);
        IgniteCache<Integer, Integer> backup = backupCache(key, cache.getName());

        cache.put(key, 10);

        try (Transaction tx = grid(0).transactions().txStart(txConcurrency, txIsolation)) {
            cache.invoke(key, (entry, args) -> {
                entry.setValue(new TestValue("intermediate"));

                return null;
            });

            Integer result = cache.invoke(key, (entry, args) -> {
                int val = entry.getValue() instanceof BinaryObject ? 20 : 30;

                entry.setValue(val);

                return val;
            });

            assertEquals(Integer.valueOf(20), result);
            assertEquals(Integer.valueOf(20), cache.get(key));

            tx.commit();
        }

        assertEquals(Integer.valueOf(20), cache.localPeek(key, PRIMARY));
        assertEquals(Integer.valueOf(20), backup.localPeek(key, BACKUP));
    }

    /** */
    @Test
    public void testReadAfterInvokeThrows() {
        IgniteCache<Integer, Integer> cache = grid(0).cache(DEFAULT_CACHE_NAME);
        int key = primaryKey(cache);
        IgniteCache<Integer, Integer> backup = backupCache(key, cache.getName());

        cache.put(key, 10);

        try (Transaction tx = grid(0).transactions().txStart(txConcurrency, txIsolation)) {
            GridTestUtils.assertThrows(log, () -> cache.invoke(key, setValueAndThrow(20, PROC_ERR_MSG)),
                EntryProcessorException.class, PROC_ERR_MSG);

            assertEquals(Integer.valueOf(10), cache.get(key));

            tx.commit();
        }

        assertEquals(Integer.valueOf(10), cache.get(key));
        assertEquals(Integer.valueOf(10), cache.localPeek(key, PRIMARY));
        assertEquals(Integer.valueOf(10), backup.localPeek(key, BACKUP));
    }

    /** */
    private static CacheEntryProcessor<Integer, Integer, Integer> remove() {
        return (entry, args) -> {
            Integer oldVal = entry.getValue();

            entry.remove();

            return oldVal;
        };
    }

    /** */
    private static CacheEntryProcessor<Integer, Integer, Boolean> insert(int val) {
        return (entry, args) -> {
            if (entry.exists())
                return false;

            entry.setValue(val);

            return true;
        };
    }

    /** */
    private static CacheEntryProcessor<Integer, Integer, Void> setValueAndThrow(int val, String errMsg) {
        return (entry, args) -> {
            entry.setValue(val);

            throw new EntryProcessorException(errMsg);
        };
    }
}

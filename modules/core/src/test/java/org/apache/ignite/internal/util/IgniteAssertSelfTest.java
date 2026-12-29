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

package org.apache.ignite.internal.util;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.Test;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

/** Test for {@link IgniteAssert}. */
public class IgniteAssertSelfTest {
    /** Checks that a passing assertion neither fails nor changes the failure counter. */
    @Test
    public void testPassingAssertionCountsNothing() {
        long cntBefore = IgniteAssert.failedAssertionCount();

        IgniteAssert.assertTrue(() -> true);
        IgniteAssert.assertTrue(() -> true, () -> "Unused message.");

        assertEquals(cntBefore, IgniteAssert.failedAssertionCount());
    }

    /** Checks that a failed assertion is reported with the given message and is counted once. */
    @Test
    public void testFailingAssertionIsCounted() {
        long cntBefore = IgniteAssert.failedAssertionCount();

        AssertionError err = assertFails(() -> IgniteAssert.assertTrue(() -> false, () -> "Expected failure."));

        assertEquals("Expected failure.", err.getMessage());
        assertEquals(cntBefore + 1, IgniteAssert.failedAssertionCount());
    }

    /** Checks that a failed assertion without a message is counted as well. */
    @Test
    public void testFailingAssertionWithoutMessage() {
        long cntBefore = IgniteAssert.failedAssertionCount();

        AssertionError err = assertFails(() -> IgniteAssert.assertTrue(() -> false));

        assertNull(err.getMessage());
        assertEquals(cntBefore + 1, IgniteAssert.failedAssertionCount());
    }

    /** Checks that concurrent failures are not lost by the counter. */
    @Test
    public void testFailureCounterIsThreadSafe() throws Exception {
        int threads = 8;
        int failuresPerThread = 1000;

        long cntBefore = IgniteAssert.failedAssertionCount();

        ExecutorService pool = Executors.newFixedThreadPool(threads);

        try {
            Set<Future<Void>> futs = new HashSet<>();

            for (int i = 0; i < threads; i++)
                futs.add(pool.submit(failingTask(failuresPerThread)));

            for (Future<Void> fut : futs)
                fut.get();
        }
        finally {
            pool.shutdownNow();
        }

        long failed = (long)threads * failuresPerThread;

        assertEquals(cntBefore + failed, IgniteAssert.failedAssertionCount());
    }

    /** */
    private static Callable<Void> failingTask(int failures) {
        return () -> {
            for (int i = 0; i < failures; i++)
                assertFails(() -> IgniteAssert.assertTrue(() -> false));

            return null;
        };
    }

    /** */
    private static AssertionError assertFails(Runnable act) {
        try {
            act.run();
        }
        catch (AssertionError err) {
            return err;
        }

        throw new AssertionError("Assertion error is expected.");
    }
}

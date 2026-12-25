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

import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;
import org.apache.ignite.IgniteSystemProperties;
import org.jetbrains.annotations.Nullable;

/** Utility to assert something. */
public class IgniteAssert {
    /** Ignite assertion feature toggle. */
    public static boolean IGNITE_EA = IgniteSystemProperties.getBoolean(IgniteSystemProperties.IGNITE_EA, true);

    /** Number of failed assertions in the current JVM. */
    private static final LongAdder FAILED_ASSERTION_CNT = new LongAdder();

    /** Call this method to assert condition is true, fails with {@link AssertionError} otherwise. */
    public static void assertTrue(Supplier<Boolean> condition) {
        assertTrue(condition, null);
    }

    /**
     * Asserts condition is true, fails with {@link AssertionError} otherwise. The message supplier is evaluated
     * lazily, only on failure, so a costly message expression costs nothing on the passing path.
     */
    public static void assertTrue(Supplier<Boolean> condition, @Nullable Supplier<String> msg) {
        if (IGNITE_EA && Boolean.FALSE.equals(condition.get()))
            onAssertionFailure(msg == null ? null : msg.get());
    }

    /** @return Number of failed assertions in the current JVM. */
    public static long failedAssertionCount() {
        return FAILED_ASSERTION_CNT.sum();
    }

    /** Defines what to do, when assertion fails. */
    private static void onAssertionFailure(@Nullable String msg) {
        FAILED_ASSERTION_CNT.increment();

        throw msg == null ? new AssertionError() : new AssertionError(msg);
    }
}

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

package org.apache.ignite.internal.benchmarks.jmh.misc;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.ignite.internal.benchmarks.jmh.runner.JmhIdeBenchmarkRunner;
import org.apache.ignite.internal.util.IgniteAssert;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Isolates the per-call cost of the assertion mechanism itself, independent of Ignite internals: a native
 * {@code assert} (active under {@code -ea}) versus the {@link IgniteAssert} lambda-based utility, both on top of
 * an equally expensive {@link #compute(long)}. A {@link #computeOnly()} baseline bounds the shared cost.
 *
 * <p>Run with {@code -ea} so the native assert is active, to compare the two mechanisms on equal footing.</p>
 */
@Fork(1)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 10, time = 5)
@Measurement(iterations = 10, time = 5)
@State(Scope.Benchmark)
public class JmhAssertLambdaBenchmark {
    /** Monotonic input to prevent constant folding of the compute. */
    private final AtomicLong seq = new AtomicLong();

    /** Baseline: expensive compute only, no assertion. */
    @Benchmark
    public long computeOnly() {
        long x = seq.getAndIncrement();

        long res = compute(x);

        return res;
    }

    /** Native assert, active under {@code -ea}. */
    @Benchmark
    public long nativeAssert() {
        long x = seq.getAndIncrement();

        long res = compute(x);

        assert res > 0 : "negative";

        return res;
    }

    /** Lambda-based utility, gated by the IgniteAssert toggle (always on by default). */
    @Benchmark
    public long utilAssert() {
        long x = seq.getAndIncrement();

        long res = compute(x);

        IgniteAssert.assertTrue(() -> res > 0);

        return res;
    }

    /**
     * Moderately expensive computation depending on the input, always returning a positive non-zero value.
     *
     * @param x Input.
     * @return Positive result.
     */
    private static long compute(long x) {
        long acc = 1;

        for (int i = 0; i < 50; i++)
            acc = acc * 131 + (x & 0xff) + 1;

        return (acc & 0x7fff_ffff_ffff_ffffL) | 1L;
    }

    /**
     * Run benchmarks. Program arguments (e.g. {@code -ea}) are passed to the benchmark JVM.
     *
     * @param args Args.
     * @throws Exception If failed.
     */
    public static void main(String[] args) throws Exception {
        JmhIdeBenchmarkRunner.create()
            .benchmarks(JmhAssertLambdaBenchmark.class.getSimpleName())
            .jvmArguments(args)
            .run();
    }
}
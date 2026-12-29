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
 * Per-call cost of assertion mechanisms with no work to amortize over. A volatile read supplies the input
 * (not foldable at compile time); the volatile store inside the timed op defeats loop-level elimination of
 * the whole computation, exposing only the per-call mechanism cost.
 */
@Fork(1)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 10, time = 5)
@Measurement(iterations = 10, time = 5)
@State(Scope.Benchmark)
public class JmhBareAssertBenchmark {
    /** Volatile source and sink for the per-call value. */
    private volatile long v;

    /** Baseline: volatile read plus volatile write only. */
    @Benchmark
    public long none() {
        long x = v + 1;

        v = x;

        return x;
    }

    /** Native assert between read and write. */
    @Benchmark
    public long nativeAssert() {
        long x = v + 1;

        assert x > 0 : "non-positive";

        v = x;

        return x;
    }

    /** IgniteAssert with a lambda between read and write. */
    @Benchmark
    public long utilAssert() {
        long x = v + 1;

        IgniteAssert.assertTrue(() -> x > 0);

        v = x;

        return x;
    }

    /**
     * Run benchmarks. Program arguments (e.g. {@code -ea}) are passed to the benchmark JVM.
     *
     * @param args Args.
     * @throws Exception If failed.
     */
    public static void main(String[] args) throws Exception {
        JmhIdeBenchmarkRunner.create()
            .benchmarks(JmhBareAssertBenchmark.class.getSimpleName())
            .jvmArguments(args)
            .run();
    }
}
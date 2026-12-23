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

package org.apache.ignite.internal.ducktest.tests.consistency;

import java.io.BufferedWriter;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

/** An ordered history shared by workload threads and owned by one file writer. */
final class HistoryJournal implements AutoCloseable {
    /** History lines are nonempty. The final marker follows the last published line. */
    private static final String END = "";

    /** Maximum lines taken from the queue per batch. */
    private static final int BATCH_SIZE = 128;

    /** Time to wait for space before rechecking writer failure. */
    private static final long WAIT_MS = 50;

    /** Pending history lines. */
    private final ArrayBlockingQueue<String> pending;

    /** Writer with exclusive access to the sink. */
    private final Thread writer;

    /** First error which prevented complete history recording. */
    private final AtomicReference<Throwable> failure = new AtomicReference<>();

    /** Optional producer wait measurements. */
    private final QueueMetrics metrics;

    /**
     * @param out History sink, closed by the writer.
     * @param capacity Maximum pending lines.
     * @param metrics Queue measurements, or {@code null} when diagnostics are disabled.
     */
    HistoryJournal(BufferedWriter out, int capacity, QueueMetrics metrics) {
        this.metrics = metrics;
        pending = new ArrayBlockingQueue<>(capacity);
        writer = new Thread(() -> write(out), "consistency-history-writer");
        writer.start();
    }

    /**
     * @param line Nonempty serialized history line.
     * @return Whether the line was accepted by the writer.
     */
    boolean publish(String line) {
        if (failed())
            return false;

        if (pending.offer(line))
            return !failed();

        long start = metrics == null ? 0 : System.nanoTime();

        if (metrics != null)
            metrics.waits.increment();

        try {
            return waitForSpace(line);
        }
        catch (InterruptedException e) {
            interruptWriter(e);

            return false;
        }
        finally {
            if (metrics != null)
                metrics.waitNanos.add(System.nanoTime() - start);
        }
    }

    /** @return Whether the history could not be recorded completely. */
    boolean failed() {
        return failure.get() != null;
    }

    /** @return Original failure, if any. */
    Throwable failure() {
        return failure.get();
    }

    /** Closes the history after all producers have stopped. */
    @Override public void close() {
        try {
            waitForSpace(END);
            writer.join();
        }
        catch (InterruptedException e) {
            interruptWriter(e);
        }
    }

    /**
     * @param line Line to publish.
     * @return Whether the writer is still available.
     * @throws InterruptedException If the publisher was interrupted.
     */
    private boolean waitForSpace(String line) throws InterruptedException {
        while (!failed()) {
            if (pending.offer(line, WAIT_MS, TimeUnit.MILLISECONDS))
                return !failed();
        }

        return false;
    }

    /** @param out History sink. */
    private void write(BufferedWriter out) {
        try (BufferedWriter sink = out) {
            String first = pending.take();

            if (first.isEmpty())
                return;

            // Ducktests starts the load timer when the first invocation becomes visible.
            sink.write(first);
            sink.write('\n');
            sink.flush();

            drain(sink);
        }
        catch (Throwable e) {
            failure.compareAndSet(null, e);
        }
    }

    /** Writes batches until all producers have finished. */
    private void drain(BufferedWriter sink) throws InterruptedException, IOException {
        List<String> batch = new ArrayList<>(BATCH_SIZE);

        while (true) {
            batch.add(pending.take());
            pending.drainTo(batch, BATCH_SIZE - 1);

            for (String line : batch) {
                if (line.isEmpty())
                    return;

                sink.write(line);
                sink.write('\n');
            }

            batch.clear();
        }
    }

    /** @param err Interruption that prevented recording the whole history. */
    private void interruptWriter(InterruptedException err) {
        failure.compareAndSet(null, err);
        writer.interrupt();
        Thread.currentThread().interrupt();
    }

    /** Measures how often and how long producers wait for space. */
    static final class QueueMetrics {
        /** Events that encountered a full queue. */
        final LongAdder waits = new LongAdder();

        /** Combined wait time across producers. */
        final LongAdder waitNanos = new LongAdder();
    }
}

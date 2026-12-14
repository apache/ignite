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

    /** Number of times the queue had no space for an event. */
    private final LongAdder waits = new LongAdder();

    /** Total time spent waiting for space in the queue. */
    private final LongAdder waitNanos = new LongAdder();

    /**
     * @param out History sink, closed by the writer.
     * @param capacity Maximum pending lines.
     */
    HistoryJournal(BufferedWriter out, int capacity) {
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

        long start = System.nanoTime();

        waits.increment();

        try {
            return waitForSpace(line);
        }
        catch (InterruptedException e) {
            interruptWriter(e);

            return false;
        }
        finally {
            waitNanos.add(System.nanoTime() - start);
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

    /** @return Number of times producers had to wait for space. */
    long waitCount() {
        return waits.sum();
    }

    /** @return Total time spent waiting for space. */
    long waitNanos() {
        return waitNanos.sum();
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
            List<String> batch = new ArrayList<>(BATCH_SIZE);
            boolean firstLine = true;

            while (true) {
                batch.add(pending.take());
                pending.drainTo(batch, BATCH_SIZE - 1);

                for (String line : batch) {
                    if (line.isEmpty())
                        return;

                    sink.write(line);
                    sink.write('\n');

                    // The scenario starts timing the load when it sees the first invocation.
                    if (firstLine) {
                        sink.flush();

                        firstLine = false;
                    }
                }

                batch.clear();
            }
        }
        catch (Throwable e) {
            failure.compareAndSet(null, e);
        }
    }

    /** @param err Interruption that prevented recording the whole history. */
    private void interruptWriter(InterruptedException err) {
        failure.compareAndSet(null, err);
        writer.interrupt();
        Thread.currentThread().interrupt();
    }
}

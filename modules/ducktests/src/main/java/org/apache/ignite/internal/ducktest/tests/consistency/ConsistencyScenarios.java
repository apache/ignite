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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.function.IntConsumer;
import java.util.function.IntSupplier;
import org.apache.ignite.cache.affinity.Affinity;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.internal.ducktest.tests.consistency.ListAppendApplication.Operation;
import org.apache.ignite.lang.IgniteFuture;

/** Coordinates public cache calls for the stable list-append scenarios. */
final class ConsistencyScenarios {
    /** Process range reserved for the directed transactions, below the final reads. */
    private static final int FIRST_PROCESS = 1_000_000_000;

    /** Upper bound on waiting for a peer or a client call. */
    private static final long WAIT_MS = 15_000;

    /** Supplies keys that the timed workload did not use. */
    private final IntSupplier freshKey;

    /** Registers the scenario keys for the final reads. */
    private final IntConsumer trackKey;

    /** Placement under the stable topology. */
    private final Affinity<Integer> aff;

    /** Runs one transaction on its owning worker. */
    private final Consumer<Attempt> execute;

    /** */
    private int nextProcess = FIRST_PROCESS;

    /** Scenarios in report order. */
    private final Map<String, Map<String, Attempt>> cases = new LinkedHashMap<>();

    /** */
    ConsistencyScenarios(IntSupplier freshKey, IntConsumer trackKey, Affinity<Integer> aff, Consumer<Attempt> execute) {
        this.freshKey = freshKey;
        this.trackKey = trackKey;
        this.aff = aff;
        this.execute = execute;
    }

    /** Runs the directed scenarios after the timed workers have joined. */
    Map<String, Map<String, Map<String, Long>>> run() throws InterruptedException, ExecutionException {
        ExecutorService workers = Executors.newFixedThreadPool(3);

        try {
            runCases(workers);
        }
        finally {
            workers.shutdownNow();
        }

        Map<String, Map<String, Map<String, Long>>> trace = new LinkedHashMap<>();

        cases.forEach((name, roles) -> {
            Map<String, Map<String, Long>> transactions = new LinkedHashMap<>();

            roles.forEach((role, tx) -> transactions.put(role, tx.trace()));
            trace.put(name, transactions);
        });

        return trace;
    }

    /** Each scenario uses fresh keys and completes before the next starts. */
    private void runCases(ExecutorService workers) throws InterruptedException, ExecutionException {
        competingAppends(workers);
        repeatRead(workers);
        readOwnWrite(workers);
        pairRead(workers, true);
        pairRead(workers, false);
        crossKeyReadFirst(workers);
        crossKeyWriteFirst(workers);
        competingPairWrites(workers);
        intermediateRead(workers);
        readAroundRollback(workers);
        sameKeyRealTime(workers);
        crossKeyRealTime(workers);
    }

    /** Two writers contend for one key before two independent reads. */
    private void competingAppends(ExecutorService workers) throws InterruptedException, ExecutionException {
        int x = freshKey.getAsInt();

        Attempt writer = tx("competing_appends", "writer", read(x), append(x, 1));
        Attempt contender = tx("competing_appends", "contender", read(x), append(x, 2))
            .after("start", writer, "returned0");
        Attempt firstReader = tx("competing_appends", "first_reader", read(x));
        Attempt secondReader = tx("competing_appends", "second_reader", read(x));

        run(workers, writer.after("finish", contender, "issued0"), contender);
        run(workers, firstReader, secondReader);
    }

    /** A writer attempts an update between two reads in one transaction. */
    private void repeatRead(ExecutorService workers) throws InterruptedException, ExecutionException {
        int x = freshKey.getAsInt();

        Attempt reader = tx("repeat_read", "reader", read(x), read(x));
        Attempt writer = tx("repeat_read", "writer", append(x, 1)).after("start", reader, "returned0");

        run(workers, reader.after("step1", writer, "issued0"), writer);
    }

    /** The writer reads its own append before committing. */
    private void readOwnWrite(ExecutorService workers) throws InterruptedException, ExecutionException {
        int x = freshKey.getAsInt();

        run(workers, tx("read_own_write", "writer", read(x), append(x, 1), read(x)));
    }

    /** The reader requests the pair after both puts and before commit. */
    private void pairRead(ExecutorService workers, boolean samePrimary) throws InterruptedException, ExecutionException {
        int x = freshKey.getAsInt();
        Integer y = placedKey(x, samePrimary);

        if (y == null)
            return;

        String name = samePrimary ? "pair_read_same_primary" : "pair_read_different_primaries";
        Attempt writer = tx(name, "writer", append(x, 1), append(y, 1));
        Attempt reader = tx(name, "reader", read(x), read(y)).after("start", writer, "returned1");

        run(workers, writer.after("finish", reader, "issued0"), reader);
    }

    /** Both transactions read before trying to update each other's key. */
    private void crossKeyReadFirst(ExecutorService workers) throws InterruptedException, ExecutionException {
        int x = freshKey.getAsInt();
        int y = freshKey.getAsInt();

        Attempt first = tx("cross_key_read_first", "first_key_transaction", read(x), append(y, 1));
        Attempt second = tx("cross_key_read_first", "second_key_transaction", read(y), append(x, 1));

        run(workers, first.after("step1", second, "returned0"), second.after("step1", first, "returned0"));
    }

    /** Both transactions write before trying to read each other's key. */
    private void crossKeyWriteFirst(ExecutorService workers) throws InterruptedException, ExecutionException {
        int x = freshKey.getAsInt();
        int y = freshKey.getAsInt();

        Attempt first = tx("cross_key_write_first", "first_key_transaction", append(x, 1), read(y));
        Attempt second = tx("cross_key_write_first", "second_key_transaction", append(y, 1), read(x));

        run(workers, first.after("step1", second, "returned0"), second.after("step1", first, "returned0"));
    }

    /** The reader observes both lists after two writers append in the same key order. */
    private void competingPairWrites(ExecutorService workers) throws InterruptedException, ExecutionException {
        int x = freshKey.getAsInt();
        int y = freshKey.getAsInt();

        Attempt writer = tx("competing_pair_writes", "writer", append(x, 1), append(y, 1));
        Attempt contender = tx("competing_pair_writes", "contender", append(x, 2), append(y, 2))
            .after("start", writer, "returned0");
        Attempt reader = tx("competing_pair_writes", "reader", read(x), read(y));

        run(workers, writer.after("step1", contender, "issued0"), contender);
        run(workers, reader);
    }

    /** A reader requests the list between two appends in one transaction. */
    private void intermediateRead(ExecutorService workers) throws InterruptedException, ExecutionException {
        int x = freshKey.getAsInt();

        Attempt writer = tx("intermediate_read", "writer", append(x, 1), append(x, 2));
        Attempt reader = tx("intermediate_read", "reader", read(x)).after("start", writer, "returned0");

        run(workers, writer.after("step1", reader, "issued0"), reader);
    }

    /** One reader overlaps the rollback and another starts after it succeeds. */
    private void readAroundRollback(ExecutorService workers) throws InterruptedException, ExecutionException {
        int x = freshKey.getAsInt();

        Attempt writer = tx("read_around_rollback", "writer", append(x, 1));
        Attempt overlappingReader = tx("read_around_rollback", "overlapping_reader", read(x))
            .after("start", writer, "returned0");
        Attempt laterReader = tx("read_around_rollback", "later_reader", read(x)).after("start", writer, "rolledBack");

        writer.rollback = true;

        run(workers, writer.after("finish", overlappingReader, "issued0"), overlappingReader, laterReader);
    }

    /** A reader starts after a different worker has committed its append. */
    private void sameKeyRealTime(ExecutorService workers) throws InterruptedException, ExecutionException {
        int x = freshKey.getAsInt();

        Attempt writer = tx("same_key_real_time", "first_writer", append(x, 1));
        Attempt reader = tx("same_key_real_time", "reader", read(x)).after("start", writer, "end");

        run(workers, writer, reader);
    }

    /** A reader overlaps two disjoint writers whose commits are ordered in real time. */
    private void crossKeyRealTime(ExecutorService workers) throws InterruptedException, ExecutionException {
        int x = freshKey.getAsInt();
        int y = freshKey.getAsInt();

        Attempt firstWriter = tx("cross_key_real_time", "first_writer", append(x, 1));
        Attempt secondWriter = tx("cross_key_real_time", "second_writer", append(y, 1))
            .after("start", firstWriter, "end");
        Attempt reader = tx("cross_key_real_time", "reader", read(x), read(y))
            .after("start", firstWriter, "returned0")
            .after("step1", secondWriter, "end");

        run(workers, firstWriter.after("finish", reader, "issued0"), secondWriter, reader);
    }

    /** Finds a fresh key whose primary has the required placement relative to x. */
    private Integer placedKey(int x, boolean samePrimary) {
        ClusterNode primary = aff.mapKeyToNode(x);

        for (int i = 0; i < aff.partitions() && primary != null; i++) {
            int y = freshKey.getAsInt();
            ClusterNode other = aff.mapKeyToNode(y);

            if (other != null && primary.id().equals(other.id()) == samePrimary)
                return y;
        }

        return null;
    }

    /** Registers the operations and diagnostic role of one transaction. */
    private Attempt tx(String name, String role, Operation... ops) {
        Attempt attempt = new Attempt(nextProcess++, List.of(ops));

        for (Operation op : ops)
            trackKey.accept(op.key());

        cases.computeIfAbsent(name, k -> new LinkedHashMap<>()).put(role, attempt);

        return attempt;
    }

    /** Runs attempts on separate workers and waits for their recorded outcomes. */
    private void run(ExecutorService workers, Attempt... attempts) throws InterruptedException, ExecutionException {
        List<Callable<Void>> tasks = new ArrayList<>();
        CountDownLatch ready = new CountDownLatch(attempts.length);

        for (Attempt tx : attempts) {
            tasks.add(() -> {
                tx.worker = Thread.currentThread().getId();
                ready.countDown();

                if (ready.await(WAIT_MS, TimeUnit.MILLISECONDS) && tx.await("start"))
                    execute.accept(tx);

                return null;
            });
        }

        for (Future<Void> task : workers.invokeAll(tasks))
            task.get();
    }

    /** */
    private static Operation read(int key) {
        return new Operation("r", key, null);
    }

    /** */
    private static Operation append(int key, int token) {
        return new Operation("append", key, token);
    }

    /** A transaction's operations and dependencies on observed client calls. */
    static final class Attempt {
        /** */
        final int process;

        /** */
        final List<Operation> ops;

        /** Whether the transaction explicitly rolls back after its operations. */
        boolean rollback;

        /** The thread owning the transaction. */
        private long worker;

        /** Signals carrying the time of each actual observation. */
        private final Map<String, CompletableFuture<Long>> observations = new ConcurrentHashMap<>();

        /** Observations that must precede a step of this attempt. */
        private final Map<String, CompletableFuture<Long>> prerequisites = new HashMap<>();

        /** */
        Attempt(int process, List<Operation> ops) {
            this.process = process;
            this.ops = ops;
        }

        /** Makes this step wait for an observation on the peer's worker. */
        Attempt after(String step, Attempt peer, String observation) {
            prerequisites.put(step, peer.signal(observation));

            return this;
        }

        /** Waits for the step's prerequisite, if any. */
        boolean await(String step) throws InterruptedException, ExecutionException {
            CompletableFuture<Long> prerequisite = prerequisites.get(step);

            try {
                if (prerequisite != null)
                    prerequisite.get(WAIT_MS, TimeUnit.MILLISECONDS);

                return true;
            }
            catch (TimeoutException ignored) {
                return false;
            }
        }

        /** Waits for the prerequisite or aborts the transaction on timeout. */
        void require(String step) throws InterruptedException, ExecutionException, TimeoutException {
            if (!await(step))
                throw new TimeoutException("Timed out waiting to " + step + " for process " + process);
        }

        /** Records that the async API returned a future before the owning worker waits on it. */
        <T> T issued(int step, IgniteFuture<T> fut) {
            mark("issued" + step);

            return fut.get(WAIT_MS);
        }

        /** Publishes an observed boundary. */
        void mark(String event) {
            signal(event).complete(System.nanoTime());
        }

        /** */
        private CompletableFuture<Long> signal(String event) {
            return observations.computeIfAbsent(event, key -> new CompletableFuture<>());
        }

        /** Returns only the boundaries reached by the client. */
        private Map<String, Long> trace() {
            Map<String, Long> trace = new LinkedHashMap<>();

            trace.put("process", (long)process);
            trace.put("worker", worker);
            observations.forEach((event, signal) -> {
                if (signal.isDone())
                    trace.put(event, signal.join());
            });

            return trace;
        }
    }
}

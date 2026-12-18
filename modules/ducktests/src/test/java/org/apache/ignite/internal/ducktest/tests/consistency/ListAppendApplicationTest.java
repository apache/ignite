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
import java.io.StringWriter;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import javax.cache.CacheException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteCluster;
import org.apache.ignite.IgniteTransactions;
import org.apache.ignite.cluster.ClusterGroup;
import org.apache.ignite.internal.ducktest.tests.consistency.ListAppendApplication.Operation;
import org.apache.ignite.internal.ducktest.tests.consistency.ListAppendApplication.WorkloadProfile;
import org.apache.ignite.internal.ducktest.utils.IgniteAwareApplication;
import org.apache.ignite.transactions.Transaction;
import org.apache.ignite.transactions.TransactionHeuristicException;
import org.apache.ignite.transactions.TransactionRollbackException;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/** Exercises the workload's execution and recording path with scripted client observations. */
public class ListAppendApplicationTest {
    /**
     * Records read results and distinguishes successful, failed and unknown outcomes.
     *
     * @throws Exception If the workload could not be exercised.
     */
    @Test
    public void testRecordedReadsAndCommitOutcomes() throws Exception {
        ListAppendApplication app = new ListAppendApplication();
        StringWriter dst = new StringWriter();
        AtomicInteger reads = new AtomicInteger();
        AtomicReference<RuntimeException> commitError = new AtomicReference<>();

        Transaction tx = stub(Transaction.class, (proxy, method, args) -> {
            if ("commit".equals(method.getName()) && commitError.get() != null)
                throw commitError.get();

            return null;
        });
        IgniteTransactions txs = stub(IgniteTransactions.class, (proxy, method, args) -> tx);
        Ignite ignite = stub(Ignite.class, (proxy, method, args) -> txs);
        IgniteCache<?, ?> cache = stub(IgniteCache.class, (proxy, method, args) -> List.of(reads.incrementAndGet()));

        setField(IgniteAwareApplication.class, app, "ignite", ignite);
        setField(ListAppendApplication.class, app, "cache", cache);

        Method exec = ListAppendApplication.class.getDeclaredMethod("execute", int.class, List.class);
        exec.setAccessible(true);

        List<Operation> ops = List.of(new Operation("r", 42, null));

        try (HistoryJournal journal = new HistoryJournal(new BufferedWriter(dst), 4, null)) {
            setField(ListAppendApplication.class, app, "hist", journal);

            assertEquals("ok", exec.invoke(app, 0, ops));
            assertEquals("ok", exec.invoke(app, 0, ops));

            commitError.set(new TransactionRollbackException("rolled back"));
            assertEquals("fail", exec.invoke(app, 0, ops));

            commitError.set(new TransactionHeuristicException("outcome unknown"));
            assertEquals("info", exec.invoke(app, 0, ops));
        }

        List<String> lines = dst.toString().lines().toList();

        assertEquals(8, lines.size());

        for (int i = 0; i < 4; i++) {
            String outcome = lines.get(2 * i + 1);

            assertTrue(outcome, outcome.contains("[:r 42 [" + (i + 1) + " ]]"));
        }

        assertTrue(lines.get(1).contains(":type :ok"));
        assertTrue(lines.get(3).contains(":type :ok"));
        assertTrue(lines.get(5).contains(":type :fail") && lines.get(5).contains("TransactionRollbackException"));
        assertTrue(lines.get(7).contains(":type :info") && lines.get(7).contains("TransactionHeuristicException"));
    }

    /** A failure preserves returned reads and issued puts, even if the remaining keys were never reached. */
    @Test
    public void testFailedOperationPrefix() throws Exception {
        ListAppendApplication app = new ListAppendApplication();
        Transaction tx = stub(Transaction.class, (proxy, method, args) -> null);
        IgniteTransactions txs = stub(IgniteTransactions.class, (proxy, method, args) -> tx);
        IgniteCache<?, ?> cache = stub(IgniteCache.class, (proxy, method, args) -> {
            if ("get".equals(method.getName()) && args[0].equals(1))
                return List.of(7);

            throw new CacheException("failed " + method.getName());
        });

        setField(IgniteAwareApplication.class, app, "ignite", stub(Ignite.class, (proxy, method, args) -> txs));
        setField(ListAppendApplication.class, app, "cache", cache);

        Method exec = ListAppendApplication.class.getDeclaredMethod("execute", int.class, List.class);
        exec.setAccessible(true);

        Operation first = new Operation("r", 1, null);
        Operation second = new Operation("r", 2, null);
        StringWriter dst = new StringWriter();

        try (HistoryJournal journal = new HistoryJournal(new BufferedWriter(dst), 4, null)) {
            setField(ListAppendApplication.class, app, "hist", journal);

            assertEquals("fail", exec.invoke(app, 0, List.of(first, new Operation("append", 1, 8),
                first, new Operation("append", 1, 9))));
            assertEquals("fail", exec.invoke(app, Integer.MAX_VALUE / 2, List.of(first, second)));
            assertEquals("fail", exec.invoke(app, Integer.MAX_VALUE / 2 + 1, List.of(second)));
        }

        List<String> evts = dst.toString().lines().toList();

        assertTrue(evts.get(0).contains("[:append 1 9]"));
        assertTrue(evts.get(1), evts.get(1).contains(":value [[:r 1 [7 ]][:append 1 8]]"));
        assertTrue(evts.get(3), evts.get(3).contains(":value [[:r 1 [7 ]]]"));
        assertTrue(evts.get(5), evts.get(5).contains(":value []"));
    }

    /** Two client errors with the same cause and phase leave the first stack in the diagnostics. */
    @Test
    public void testFirstClientError() throws Exception {
        TestApplication app = new TestApplication();
        AtomicInteger calls = new AtomicInteger();
        Transaction tx = stub(Transaction.class, (proxy, method, args) -> null);
        IgniteTransactions txs = stub(IgniteTransactions.class, (proxy, method, args) -> tx);
        IgniteCache<?, ?> cache = stub(IgniteCache.class, (proxy, method, args) -> {
            int call = calls.incrementAndGet();

            if (call <= 2)
                throw new CacheException("read " + call + " failed");

            return List.of();
        });

        setField(IgniteAwareApplication.class, app, "ignite",
            stub(Ignite.class, (proxy, method, args) -> "transactions".equals(method.getName()) ? txs : cache));

        Path history = Files.createTempFile("consistency-errors-", ".edn");
        Path errors = Files.createTempFile("consistency-errors-", ".json");

        try {
            ObjectMapper mapper = new ObjectMapper();

            app.run(mapper.createObjectNode().put("threads", 1).put("keys", 1).put("txBudget", 2)
                .put("historyPath", history.toString()).put("errorPath", errors.toString()));

            assertEquals("{CacheException @op=2}", app.errors);
            assertTrue(mapper.readTree(errors.toFile()).path("CacheException @op").asText().contains("read 1 failed"));
        }
        finally {
            Files.deleteIfExists(errors);
            Files.deleteIfExists(history);
        }
    }

    /** @throws Exception If the workload could not finish. */
    @Test
    public void testInFlightOutcomePrecedesFinalReads() throws Exception {
        checkFinalReadsAfterInFlightOutcome(false);
    }

    /** @throws Exception If the workload could not finish. */
    @Test
    public void testBudgetCompletesWithoutStopSignal() throws Exception {
        checkFinalReadsAfterInFlightOutcome(true);
    }

    /** @throws Exception If the workload does not report that it could not open the journal. */
    @Test
    public void testHistoryOpenFailureIsReported() throws Exception {
        TestApplication app = new TestApplication();
        setField(IgniteAwareApplication.class, app, "ignite", stub(Ignite.class, (proxy, method, args) -> null));

        Path dir = Files.createTempDirectory("history-open-failure");

        try {
            app.run(new ObjectMapper().createObjectNode().put("historyPath", dir.toString()));

            assertEquals("true", app.historyWriteError);
            assertTrue(app.queueMetrics.isEmpty());
        }
        finally {
            Files.delete(dir);
        }
    }

    /** Reports an incomplete history when the sink fails with a workload thread waiting for space. */
    @Test
    public void testHistoryWriteFailureIsReported() throws Exception {
        CountDownLatch writing = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        HistoryJournal.QueueMetrics metrics = new HistoryJournal.QueueMetrics();

        TestApplication app = new TestApplication() {
            @Override HistoryJournal openHistory(String path) {
                BufferedWriter sink = new BufferedWriter(new StringWriter()) {
                    @Override public void flush() throws IOException {
                        writing.countDown();
                        await(release);

                        throw new IOException("test sink failure");
                    }
                };

                return new HistoryJournal(sink, 1, metrics);
            }
        };

        Transaction tx = stub(Transaction.class, (proxy, method, args) -> {
            if ("commit".equals(method.getName()))
                await(writing);

            return null;
        });
        IgniteTransactions txs = stub(IgniteTransactions.class, (proxy, method, args) -> tx);
        IgniteCache<?, ?> cache = stub(IgniteCache.class, (proxy, method, args) -> List.of());
        setField(IgniteAwareApplication.class, app, "ignite",
            stub(Ignite.class, (proxy, method, args) -> "transactions".equals(method.getName()) ? txs : cache));

        FutureTask<Void> run = new FutureTask<>(() -> {
            app.run(new ObjectMapper().createObjectNode().put("threads", 1));

            return null;
        });

        try {
            new Thread(run, "consistency-test-load").start();
            await(writing);

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);

            while (metrics.waits.sum() == 0 && System.nanoTime() < deadline)
                Thread.sleep(1);

            assertEquals("The worker must wait for space in the history queue", 1, metrics.waits.sum());
        }
        finally {
            release.countDown();
        }

        run.get(5, TimeUnit.SECONDS);

        assertEquals("A failed history write must be reported", "true", app.historyWriteError);
    }

    /** The second key drawn with seed 18 precedes the first in sorted order. */
    @Test
    public void testGeneratedKeyOrder() throws Exception {
        checkRandomLoad(true, 100, 0, List.of("get 1", "put 1 [8, 1]", "get 0", "put 0 [7, 1]", "commit"));
        checkRandomLoad(false, 100, 0, List.of("get 0", "put 0 [7, 1]", "get 1", "put 1 [8, 1]", "commit"));
        checkRandomLoad(false, 0, 0, List.of("get 0", "get 1", "commit"));
    }

    /** The worker rolls back after both puts. The final read still commits. */
    @Test
    public void testRandomRollback() throws Exception {
        checkRandomLoad(false, 100, 100, List.of("get 0", "put 0 [7, 1]", "get 1", "put 1 [8, 1]", "rollback"));
    }

    /** Records calls from one timed transaction and the final read on a scripted client. */
    private void checkRandomLoad(boolean randomOrder, int writes, int rollbacks, List<String> expected)
        throws Exception {
        TestApplication app = new TestApplication();
        List<String> calls = new ArrayList<>();
        List<Long> timeouts = new ArrayList<>();

        Transaction tx = stub(Transaction.class, (proxy, method, args) -> {
            if ("commit".equals(method.getName()) || "rollback".equals(method.getName()))
                calls.add(method.getName());

            return null;
        });
        IgniteTransactions txs = stub(IgniteTransactions.class, (proxy, method, args) -> {
            timeouts.add((Long)args[2]);

            return tx;
        });

        IgniteCache<?, ?> cache = stub(IgniteCache.class, (proxy, method, args) -> {
            if ("get".equals(method.getName())) {
                calls.add("get " + args[0]);

                return List.of(7 + (Integer)args[0]);
            }

            calls.add("put " + args[0] + " " + args[1]);

            return null;
        });

        setField(IgniteAwareApplication.class, app, "ignite", stub(Ignite.class,
            (proxy, method, args) -> "transactions".equals(method.getName()) ? txs : cache));

        Path history = Files.createTempFile("consistency-random-", ".edn");

        try {
            app.run(new ObjectMapper().createObjectNode()
                .put("threads", 1).put("keys", 2).put("maxTxLength", 2).put("seed", 18)
                .put("historyPath", history.toString()).put("txBudget", 1)
                .put("txTimeout", 750).put("diagnostics", true)
                .put("randomOrder", randomOrder).put("writePercent", writes).put("rollbackPercent", rollbacks));

            assertEquals(List.of(750L, 750L), timeouts);
            assertEquals(Set.of("historyQueueWaits", "historyQueueWaitNanos"), app.queueMetrics);
            assertEquals(expected.size() + 3, calls.size());
            assertEquals(expected, calls.subList(0, expected.size()));
            assertEquals(Set.of("get 0", "get 1"), new HashSet<>(calls.subList(expected.size(), calls.size() - 1)));
            assertEquals("commit", calls.get(calls.size() - 1));
            assertEquals("{}", app.errors);

            List<String> evts = Files.readAllLines(history);

            assertEquals(4, evts.size());
            assertTrue(evts.get(1).contains(rollbacks == 0 ? ":type :ok" : ":type :fail"));
            assertTrue(evts.get(3).contains(":type :ok"));
        }
        finally {
            Files.deleteIfExists(history);
        }
    }

    /** A placement failure leaves the closed history available. */
    @Test
    public void testPlacementFailureKeepsHistory() throws Exception {
        TestApplication app = new TestApplication();

        Transaction tx = stub(Transaction.class, (proxy, method, args) -> null);
        IgniteTransactions txs = stub(IgniteTransactions.class, (proxy, method, args) -> tx);
        IgniteCache<?, ?> cache = stub(IgniteCache.class, (proxy, method, args) -> List.of());
        ClusterGroup servers = stub(ClusterGroup.class, (proxy, method, args) -> List.of("node0", "node1"));
        IgniteCluster cluster = stub(IgniteCluster.class, (proxy, method, args) ->
            "forServers".equals(method.getName()) ? servers : 4L);
        Ignite ignite = stub(Ignite.class, (proxy, method, args) -> switch (method.getName()) {
            case "transactions" -> txs;
            case "cluster" -> cluster;
            case "affinity" -> throw new IllegalStateException("Cache stopped after final reads");
            default -> cache;
        });
        setField(IgniteAwareApplication.class, app, "ignite", ignite);

        Path dir = Files.createTempDirectory("consistency-placement-");
        Path history = dir.resolve("history.edn");
        Path placement = dir.resolve("placement.txt");

        try {
            app.run(new ObjectMapper().createObjectNode().put("threads", 1).put("txBudget", 1)
                .put("historyPath", history.toString()).put("placementPath", placement.toString()));

            assertEquals("false", app.historyWriteError);
            assertEquals("2", app.loadServers);
            assertTrue(Files.size(history) > 0);
            assertTrue(Files.notExists(placement));
        }
        finally {
            Files.deleteIfExists(placement);
            Files.deleteIfExists(history);
            Files.delete(dir);
        }
    }

    /** @param budgetStop Whether the workload stops when its transaction budget is spent. */
    private void checkFinalReadsAfterInFlightOutcome(boolean budgetStop) throws Exception {
        AtomicBoolean stopping = new AtomicBoolean();
        AtomicInteger txStarts = new AtomicInteger();
        CountDownLatch committing = new CountDownLatch(1);
        CountDownLatch finishCommit = new CountDownLatch(1);
        TestApplication app = new TestApplication() {
            @Override protected boolean terminated() {
                return stopping.get();
            }
        };

        Transaction active = stub(Transaction.class, (proxy, method, args) -> {
            if ("commit".equals(method.getName())) {
                committing.countDown();
                await(finishCommit);
            }

            return null;
        });
        Transaction finished = stub(Transaction.class, (proxy, method, args) -> null);
        IgniteTransactions txs = stub(IgniteTransactions.class,
            (proxy, method, args) -> txStarts.getAndIncrement() == 0 ? active : finished);
        IgniteCache<?, ?> cache = stub(IgniteCache.class, (proxy, method, args) -> List.of());
        Ignite ignite = stub(Ignite.class, (proxy, method, args) ->
            "transactions".equals(method.getName()) ? txs : cache);

        setField(IgniteAwareApplication.class, app, "ignite", ignite);

        Path history = Files.createTempFile("consistency-shutdown-", ".edn");
        FutureTask<Void> run = new FutureTask<>(() -> {
            app.run(new ObjectMapper().createObjectNode()
                .put("threads", 1).put("keys", 1).put("maxTxLength", 1).put("historyPath", history.toString())
                .put("txBudget", budgetStop ? 1 : 0));

            return null;
        });

        try {
            new Thread(run, "consistency-test-load").start();
            await(committing);

            if (!budgetStop)
                stopping.set(true);

            finishCommit.countDown();
            run.get(5, TimeUnit.SECONDS);

            List<String> lines = Files.readAllLines(history);

            assertEquals(4, lines.size());
            assertTrue(lines.get(1).contains(":type :ok, :process 0"));
            assertTrue(lines.get(2).contains(":type :invoke") && lines.get(2).contains("[:r 0 nil]"));
            assertTrue(lines.get(3).contains(":type :ok") && lines.get(3).contains("[:r 0 []]"));
        }
        finally {
            stopping.set(true);
            finishCommit.countDown();
            Files.delete(history);
        }
    }

    /** @throws Exception If allocating append values or reading retained keys fails. */
    @Test
    public void testRotatedKeysRemainInFinalReads() throws Exception {
        ListAppendApplication app = new ListAppendApplication();
        Transaction tx = stub(Transaction.class, (proxy, method, args) -> null);
        IgniteTransactions txs = stub(IgniteTransactions.class, (proxy, method, args) -> tx);
        Ignite ignite = stub(Ignite.class, (proxy, method, args) -> txs);
        IgniteCache<?, ?> cache = stub(IgniteCache.class, (proxy, method, args) -> List.of());

        setField(IgniteAwareApplication.class, app, "ignite", ignite);
        setField(ListAppendApplication.class, app, "cache", cache);
        setField(ListAppendApplication.class, app, "keys", new int[] {0});
        setField(ListAppendApplication.class, app, "nextKey", 1);
        setField(ListAppendApplication.class, app, "maxAppends", 3);

        Method nextTx = ListAppendApplication.class.getDeclaredMethod("nextTx",
            Random.class, int[].class, int[].class, int[].class);
        Method finalReads = ListAppendApplication.class.getDeclaredMethod("finalReads");
        nextTx.setAccessible(true);
        finalReads.setAccessible(true);

        CountDownLatch start = new CountDownLatch(1);
        Set<Operation> allocated = new HashSet<>();

        FutureTask<Operation> first = new FutureTask<>(() -> {
            await(start);

            List<?> ops = (List<?>)nextTx.invoke(app, new Random(2), new int[1], new int[1], new int[1]);

            return (Operation)ops.get(1);
        });

        new Thread(first, "first-append").start();
        start.countDown();

        for (int i = 0; i < 3; i++) {
            List<?> ops = (List<?>)nextTx.invoke(app, new Random(2), new int[1], new int[1], new int[1]);

            allocated.add((Operation)ops.get(1));
        }

        allocated.add(first.get(5, TimeUnit.SECONDS));

        assertEquals(Set.of(new Operation("append", 0, 1), new Operation("append", 0, 2),
            new Operation("append", 0, 3), new Operation("append", 1, 1)), allocated);

        for (int i = 0; i < 30; i++)
            nextTx.invoke(app, new Random(2), new int[1], new int[1], new int[1]);

        StringWriter dst = new StringWriter();

        try (HistoryJournal journal = new HistoryJournal(new BufferedWriter(dst), 4, null)) {
            setField(ListAppendApplication.class, app, "hist", journal);

            assertEquals(List.of(), finalReads.invoke(app));
        }

        for (int key = 0; key < 12; key++)
            assertTrue("Missing final read of key " + key, dst.toString().contains("[:r " + key + " []]"));
    }

    /** Both full-speed workers can start transactions without consulting the rate limiter. */
    @Test
    public void testFullSpeedWorkersBypassRateLimiter() throws Exception {
        AtomicBoolean paced = new AtomicBoolean();
        TestApplication app = new TestApplication() {
            @Override List<Operation> publishPaced(
                LongSupplier clock,
                LongConsumer park,
                Supplier<List<Operation>> publish
            ) {
                paced.set(true);

                return publish.get();
            }
        };

        CountDownLatch committing = new CountDownLatch(2);
        Transaction tx = stub(Transaction.class, (proxy, method, args) -> {
            if ("commit".equals(method.getName())) {
                committing.countDown();
                await(committing);
            }

            return null;
        });
        IgniteTransactions txs = stub(IgniteTransactions.class, (proxy, method, args) -> tx);
        IgniteCache<?, ?> cache = stub(IgniteCache.class, (proxy, method, args) -> List.of());
        setField(IgniteAwareApplication.class, app, "ignite",
            stub(Ignite.class, (proxy, method, args) -> "transactions".equals(method.getName()) ? txs : cache));

        Path history = Files.createTempFile("consistency-full-speed-", ".edn");

        try {
            app.run(new ObjectMapper().createObjectNode().put("threads", 2).put("txPerSec", 0).put("txBudget", 2)
                .put("historyPath", history.toString()));

            assertFalse("Full-speed workers must skip the rate limiter", paced.get());

            List<String> lines = Files.readAllLines(history);

            assertTrue(lines.stream().anyMatch(line -> line.startsWith("{:type :ok, :process 0,")));
            assertTrue(lines.stream().anyMatch(line -> line.startsWith("{:type :ok, :process 1,")));
        }
        finally {
            Files.delete(history);
        }
    }

    /** @throws Exception If the rate-limited workers do not finish. */
    @Test
    public void testWorkersShareRateAfterMissingSlots() throws Exception {
        ListAppendApplication app = new ListAppendApplication() {
            @Override protected boolean terminated() {
                return Thread.currentThread().isInterrupted();
            }
        };
        AtomicLong clock = new AtomicLong(1000);
        CountDownLatch parked = new CountDownLatch(2);
        CountDownLatch wake = new CountDownLatch(1);
        CountDownLatch parkedAfterWake = new CountDownLatch(1);
        CountDownLatch nextSlot = new CountDownLatch(1);

        LongConsumer park = wait -> {
            assertEquals(100, wait);

            if (clock.get() == 1000) {
                parked.countDown();
                await(wake);
            }
            else {
                parkedAfterWake.countDown();
                await(nextSlot);
            }
        };

        try (HistoryJournal journal = new HistoryJournal(new BufferedWriter(new StringWriter()), 4, null)) {
            setField(ListAppendApplication.class, app, "hist", journal);
            setField(ListAppendApplication.class, app, "nanosPerTx", 100L);

            assertEquals(List.of(), app.publishPaced(clock::get, park, List::of));

            FutureTask<List<Operation>> first = new FutureTask<>(() -> app.publishPaced(clock::get, park, List::of));
            FutureTask<List<Operation>> second = new FutureTask<>(() -> app.publishPaced(clock::get, park, List::of));

            try {
                new Thread(first, "first-rate-limited-worker").start();
                new Thread(second, "second-rate-limited-worker").start();
                await(parked);

                clock.set(1500);
                wake.countDown();
                await(parkedAfterWake);

                clock.set(1600);
                nextSlot.countDown();

                assertEquals(List.of(), first.get(5, TimeUnit.SECONDS));
                assertEquals(List.of(), second.get(5, TimeUnit.SECONDS));
            }
            finally {
                first.cancel(true);
                second.cancel(true);
                wake.countDown();
                nextSlot.countDown();
            }
        }
    }

    /** Checks that a blocked publication moves the next available start. */
    @Test
    public void testRateIntervalStartsAfterPublication() throws Exception {
        ListAppendApplication app = new ListAppendApplication();
        AtomicLong clock = new AtomicLong(1000);
        CountDownLatch publishing = new CountDownLatch(1);
        CountDownLatch resumePublication = new CountDownLatch(1);

        try (HistoryJournal journal = new HistoryJournal(new BufferedWriter(new StringWriter()), 4, null)) {
            setField(ListAppendApplication.class, app, "hist", journal);
            setField(ListAppendApplication.class, app, "nanosPerTx", 100L);

            FutureTask<List<Operation>> first = new FutureTask<>(() ->
                app.publishPaced(clock::get, clock::addAndGet, () -> {
                    publishing.countDown();
                    await(resumePublication);

                    return List.of();
                }));
            FutureTask<List<Operation>> second = new FutureTask<>(() ->
                app.publishPaced(clock::get, clock::addAndGet, () -> {
                    assertEquals(1600, clock.get());

                    return List.of();
                }));
            Thread writer = new Thread(first, "first-publisher");
            Thread waitingWriter = new Thread(second, "second-publisher");

            try {
                writer.start();
                await(publishing);
                clock.set(1500);
                waitingWriter.start();

                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                ThreadInfo waiting;

                do {
                    waiting = ManagementFactory.getThreadMXBean().getThreadInfo(waitingWriter.getId());

                    if (waiting != null && waiting.getLockOwnerId() == writer.getId())
                        break;

                    Thread.yield();
                }
                while (!second.isDone() && System.nanoTime() < deadline);

                assertTrue("Second worker must wait for the in-flight publication",
                    waiting != null && waiting.getLockOwnerId() == writer.getId());
            }
            finally {
                resumePublication.countDown();
            }

            first.get(5, TimeUnit.SECONDS);
            second.get(5, TimeUnit.SECONDS);
            assertEquals(1600, clock.get());
        }
    }

    /** Checks profile weights and quota bounds over seeded choices. */
    @Test
    public void testHotSlotWeightsAndQuotas() {
        Random uniform = new Random(11);
        Random hotKeys = new Random(11);
        Set<Integer> quotas = new HashSet<>();
        int uniformHot = 0;
        int weightedHot = 0;

        for (int i = 0; i < 10_000; i++) {
            if (WorkloadProfile.UNIFORM.slot(uniform, 100) < 10)
                uniformHot++;

            int slot = WorkloadProfile.HOT_KEYS.slot(hotKeys, 100);

            assertTrue(slot >= 0 && slot < 100);

            if (slot < 10)
                weightedHot++;

            quotas.add(WorkloadProfile.HOT_KEYS.quota(hotKeys, 32));
            assertEquals(32, WorkloadProfile.UNIFORM.quota(uniform, 32));
        }

        assertTrue("Uniform hot-slot count: " + uniformHot, uniformHot > 800 && uniformHot < 1200);
        assertTrue("Weighted hot-slot count: " + weightedHot, weightedHot > 7700 && weightedHot < 8300);
        assertEquals(32, quotas.size());
        assertTrue(quotas.stream().allMatch(quota -> quota >= 1 && quota <= 32));
    }

    /** Exercises hot slot selection through the workload's allocation and rotation. */
    @Test
    public void testHotKeyRotationUsesTheSlotQuota() throws Exception {
        ListAppendApplication app = new ListAppendApplication();
        int[] keys = new int[100];

        for (int i = 0; i < keys.length; i++)
            keys[i] = i;

        setField(ListAppendApplication.class, app, "keys", keys);
        setField(ListAppendApplication.class, app, "nextKey", 100);
        setField(ListAppendApplication.class, app, "maxAppends", 32);
        setField(ListAppendApplication.class, app, "profile", WorkloadProfile.HOT_KEYS);
        int[] quotas = new int[100];
        quotas[2] = 2;
        setField(ListAppendApplication.class, app, "quotas", quotas);
        setField(ListAppendApplication.class, app, "quotaRandom", new Random() {
            @Override public int nextInt(int bound) {
                assertEquals(32, bound);
                return 1;
            }
        });
        Random worker = new Random() {
            @Override public int nextInt(int bound) {
                return switch (bound) {
                    case 100 -> 50;
                    case 10 -> 2;
                    case 2 -> 1;
                    default -> 0;
                };
            }

            @Override public boolean nextBoolean() {
                return true;
            }
        };

        Method nextTx = ListAppendApplication.class.getDeclaredMethod("nextTx",
            Random.class, int[].class, int[].class, int[].class);
        nextTx.setAccessible(true);

        for (Operation expected : List.of(new Operation("append", 2, 1), new Operation("append", 2, 2),
            new Operation("append", 100, 1), new Operation("append", 100, 2), new Operation("append", 101, 1))) {
            assertEquals(List.of(new Operation("r", expected.key(), null), expected),
                nextTx.invoke(app, worker, new int[1], new int[1], new int[1]));
        }

        quotas[2] = 4;

        assertEquals(List.of(new Operation("r", 101, null), new Operation("append", 101, 2),
            new Operation("r", 101, null), new Operation("append", 101, 3)),
            nextTx.invoke(app, worker, new int[2], new int[2], new int[2]));
    }

    /** @param latch Event controlled by the test. */
    private static void await(CountDownLatch latch) {
        try {
            assertTrue("Timed out waiting for the test event", latch.await(5, TimeUnit.SECONDS));
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();

            throw new AssertionError(e);
        }
    }

    /**
     * @param cls Interface used by the workload.
     * @param handler Scripted client operations.
     * @param <T> Interface type.
     * @return Client stub.
     */
    private static <T> T stub(Class<T> cls, InvocationHandler handler) {
        return cls.cast(Proxy.newProxyInstance(cls.getClassLoader(), new Class<?>[] {cls}, handler));
    }

    /**
     * @param owner Declaring type.
     * @param app Workload instance.
     * @param name Dependency field.
     * @param val Scripted dependency.
     * @throws ReflectiveOperationException If the workload field could not be set.
     */
    private static void setField(Class<?> owner, ListAppendApplication app, String name, Object val)
        throws ReflectiveOperationException {
        Field field = owner.getDeclaredField(name);
        field.setAccessible(true);
        field.set(app, val);
    }

    /** Runs the workload with a scripted client and no ducktests supervisor. */
    private static class TestApplication extends ListAppendApplication {
        /** Recorder status reported by the workload. */
        private String historyWriteError;

        /** Queue metrics emitted by the workload. */
        private final Set<String> queueMetrics = new HashSet<>();

        /** Server count observed before the first transaction. */
        private String loadServers;

        /** Reported counts by client exception and phase. */
        private String errors;

        /** {@inheritDoc} */
        @Override protected void markInitialized() {
            // No-op.
        }

        /** {@inheritDoc} */
        @Override protected void waitForActivation() {
            // No-op.
        }

        /** {@inheritDoc} */
        @Override protected void markFinished() {
            // No-op.
        }

        /** {@inheritDoc} */
        @Override protected void recordResult(String name, String val) {
            if (name.startsWith("historyQueue"))
                queueMetrics.add(name);
            else if ("historyWriteError".equals(name))
                historyWriteError = val;
            else if ("loadServers".equals(name))
                loadServers = val;
            else if ("errors".equals(name))
                errors = val;
        }
    }
}

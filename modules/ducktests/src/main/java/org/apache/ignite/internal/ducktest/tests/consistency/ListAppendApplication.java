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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import javax.cache.CacheException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteException;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.CacheWriteSynchronizationMode;
import org.apache.ignite.cache.PartitionLossPolicy;
import org.apache.ignite.cache.affinity.Affinity;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.internal.ducktest.utils.IgniteAwareApplication;
import org.apache.ignite.internal.util.typedef.X;
import org.apache.ignite.transactions.Transaction;
import org.apache.ignite.transactions.TransactionConcurrency;
import org.apache.ignite.transactions.TransactionHeuristicException;
import org.apache.ignite.transactions.TransactionIsolation;

/**
 * Runs concurrent list-append transactions. The journal stores one EDN event per line in publication order.
 */
public class ListAppendApplication extends IgniteAwareApplication {
    /** Cache name. */
    private static final String CACHE_NAME = "list-append";

    /** First process ID reserved for final reads. */
    private static final int FINAL_READS_PROC = Integer.MAX_VALUE / 2;

    /** Keys per final read. */
    private static final int FINAL_READ_KEYS = 10;

    /** One retry after a failed final read. */
    private static final int FINAL_READ_ATTEMPTS = 2;

    /** Maximum number of pending history lines. */
    private static final int HISTORY_QUEUE_CAPACITY = 8192;

    /** History, written in publication order by a separate thread. */
    private HistoryJournal hist;

    /** Producer waits when diagnostics are enabled. */
    private HistoryJournal.QueueMetrics queueMetrics;

    /** Keys in use. */
    private int[] keys;

    /** Next new key. */
    private int nextKey;

    /** Appends per key; every key ever used is here. Guards {@link #keys} and {@link #nextKey}. */
    private final Map<Integer, Integer> appends = new HashMap<>();

    /** Appends after which a key is replaced with a new one. */
    private int maxAppends;

    /** Distribution of active keys and append quotas. */
    private WorkloadProfile profile = WorkloadProfile.UNIFORM;

    /** Percentage of choices that include an append. */
    private int writePercent = 50;

    /** Percentage of timed transactions selected for explicit rollback. */
    private int rollbackPercent;

    /** Whether to access keys in the order drawn by the worker. */
    private boolean randomOrder;

    /** Per-slot quotas in the hot-key profile, guarded by {@link #appends}. */
    private int[] quotas;

    /** Random choices for quotas, guarded by {@link #appends} after startup. */
    private Random quotaRandom;

    /** Seed used to initialize the worker and quota generators. */
    private long seed;

    /** */
    private IgniteCache<Integer, List<Integer>> cache;

    /** */
    private TransactionConcurrency concurrency;

    /** */
    private TransactionIsolation isolation;

    /** */
    private long txTimeout;

    /** Rate cap: nanoseconds between transaction starts across all threads; 0 means no cap. */
    private long nanosPerTx;

    /** Start of the next transaction under the rate cap. */
    private final AtomicLong nextSlot = new AtomicLong();

    /** The load stops after this many transactions; 0 means no limit. */
    private long budget;

    /** */
    private final AtomicLong started = new AtomicLong();

    /** */
    private volatile boolean budgetHit;

    /** Outcomes by history type: ok, fail, info. */
    private final Map<String, AtomicLong> outcomes = new ConcurrentHashMap<>();

    /** Exceptions by class, cause and stage. */
    private final Map<String, AtomicLong> errors = new ConcurrentHashMap<>();

    /** One stack per exception chain and phase, for the test's warnings file. */
    private final Map<String, String> firstErrors = new ConcurrentHashMap<>();

    /** {@inheritDoc} */
    @Override protected void run(JsonNode jNode) throws Exception {
        int threads = jNode.path("threads").asInt(50);
        int maxTxLen = jNode.path("maxTxLength").asInt(4);

        keys = new int[jNode.path("keys").asInt(100)];
        maxAppends = jNode.path("maxAppendsPerKey").asInt(32);
        seed = jNode.path("seed").asLong(0);
        profile = WorkloadProfile.valueOf(jNode.path("profile").asText("UNIFORM"));
        queueMetrics = jNode.path("diagnostics").asBoolean(false) ? new HistoryJournal.QueueMetrics() : null;
        txTimeout = jNode.path("txTimeout").asLong(5_000);
        concurrency = TransactionConcurrency.valueOf(jNode.path("concurrency").asText("PESSIMISTIC"));
        isolation = TransactionIsolation.valueOf(jNode.path("isolation").asText("SERIALIZABLE"));
        writePercent = jNode.path("writePercent").asInt(50);
        rollbackPercent = jNode.path("rollbackPercent").asInt(0);
        randomOrder = jNode.path("randomOrder").asBoolean(false);
        budget = jNode.path("txBudget").asLong(0);

        long rate = jNode.path("txPerSec").asLong(0);

        nanosPerTx = rate > 0 ? 1 + 999_999_999L / rate : 0;

        if (profile == WorkloadProfile.HOT_KEYS) {
            quotaRandom = new Random(seed);
            quotas = new int[keys.length];
        }

        for (int i = 0; i < keys.length; i++) {
            keys[i] = nextKey++;

            if (quotas != null)
                quotas[i] = profile.quota(quotaRandom, maxAppends);
        }

        markInitialized();
        waitForActivation();

        cache = ignite.getOrCreateCache(new CacheConfiguration<Integer, List<Integer>>(CACHE_NAME)
            .setAtomicityMode(CacheAtomicityMode.TRANSACTIONAL)
            .setBackups(jNode.path("backups").asInt(1))
            .setPartitionLossPolicy(PartitionLossPolicy.valueOf(jNode.path("lossPolicy").asText("READ_WRITE_SAFE")))
            .setWriteSynchronizationMode(
                CacheWriteSynchronizationMode.valueOf(jNode.path("writeSync").asText("PRIMARY_SYNC"))));

        long loadStart = 0, loadEnd = 0;
        List<Integer> unread = List.of();
        IOException openError = null;
        String placementPath = jNode.path("placementPath").asText(null);
        long topVer = 0;

        if (placementPath != null) {
            topVer = ignite.cluster().topologyVersion();
            recordResult("loadServers", ignite.cluster().forServers().nodes().size());
        }

        try (HistoryJournal journal = openHistory(jNode.path("historyPath").asText())) {
            hist = journal;

            loadStart = System.nanoTime();
            nextSlot.set(loadStart);

            runWorkers(threads, maxTxLen);

            loadEnd = System.nanoTime();

            unread = finalReads();
        }
        catch (IOException e) {
            openError = e;
        }

        if (placementPath != null && hist != null && !hist.failed()) {
            try {
                recordPlacement(placementPath, topVer);
            }
            catch (CacheException | IgniteException | IllegalStateException | IOException e) {
                log.warn("Could not record workload key placement: {}", e.getMessage());
            }
        }

        if (!firstErrors.isEmpty() && jNode.hasNonNull("errorPath")) {
            try {
                new ObjectMapper().writeValue(Paths.get(jNode.get("errorPath").asText()).toFile(), firstErrors);
            }
            catch (IOException e) {
                log.warn("Could not save client exception stacks: {}", e.getMessage());
            }
        }

        reportRun(hist == null ? openError : hist.failure(), loadStart, loadEnd, unread);
    }

    /** Waits for every in-flight transaction before final reads can start. */
    private void runWorkers(int threads, int maxTxLen) throws InterruptedException {
        List<Thread> workers = new ArrayList<>();

        for (int t = 0; t < threads; t++) {
            int slot = t;

            Thread w = new Thread(() -> work(slot, threads, maxTxLen), "list-append-" + t);

            workers.add(w);
            w.start();
        }

        for (Thread w : workers)
            w.join();
    }

    /** Opens the transaction history for this run. */
    HistoryJournal openHistory(String path) throws IOException {
        return new HistoryJournal(Files.newBufferedWriter(Paths.get(path), StandardCharsets.UTF_8),
            HISTORY_QUEUE_CAPACITY, queueMetrics);
    }

    /** Writes the placement of touched keys for a run with a stable topology. */
    private void recordPlacement(String path, long topVer) throws IOException {
        Affinity<Integer> aff = ignite.affinity(CACHE_NAME);
        Map<Integer, ClusterNode> primaries = new HashMap<>();
        StringBuilder placement = new StringBuilder().append(topVer).append('\n');

        for (int key : new TreeMap<>(appends).keySet()) {
            int part = aff.partition(key);
            ClusterNode primary = primaries.computeIfAbsent(part, aff::mapPartitionToNode);

            if (primary == null)
                return;

            placement.append(key).append(' ').append(part).append(' ').append(primary.id()).append('\n');
        }

        if (ignite.cluster().topologyVersion() == topVer)
            Files.writeString(Paths.get(path), placement, StandardCharsets.UTF_8);
    }

    /**
     * Publishes the workload results after the journal is closed.
     *
     * @param historyError Error that prevented a complete history.
     * @param loadStart Load start time in nanoseconds.
     * @param loadEnd Load end time in nanoseconds.
     * @param unread Keys the final reads could not verify.
     */
    private void reportRun(Throwable historyError, long loadStart, long loadEnd, List<Integer> unread) {
        if (historyError != null)
            log.error("Could not record the complete transaction history", historyError);

        recordResult("historyWriteError", String.valueOf(historyError != null));

        if (queueMetrics != null) {
            recordResult("historyQueueWaits", queueMetrics.waits.sum());
            recordResult("historyQueueWaitNanos", queueMetrics.waitNanos.sum());
        }

        for (String type : new String[] {"ok", "fail", "info"})
            recordResult(type, outcomes.getOrDefault(type, new AtomicLong()).get());

        recordResult("errors", new TreeMap<>(errors).toString());
        recordResult("transactionsStarted", started.get());
        recordResult("budgetHit", String.valueOf(budgetHit));
        recordResult("loadDurationMs", (loadEnd - loadStart) / 1_000_000L);
        recordResult("loadStartNanos", loadStart);
        recordResult("loadEndNanos", loadEnd);
        recordResult("unreadKeys", unread.toString());

        markFinished();
    }

    /** Runs transactions until terminated; the process id moves on after an unknown outcome. */
    private void work(int slot, int threads, int maxTxLen) {
        Random rnd = new Random(seed + slot);
        int[] slots = new int[maxTxLen];
        int[] txKeys = new int[maxTxLen];
        int[] values = new int[maxTxLen];

        int proc = slot;

        while (true) {
            int procId = proc;
            List<Operation> ops = nanosPerTx == 0 ? publishStart(procId, rnd, slots, txKeys, values)
                : publishPaced(System::nanoTime, LockSupport::parkNanos,
                    () -> publishStart(procId, rnd, slots, txKeys, values));

            if (ops == null)
                return;

            boolean rollback = rollbackPercent > 0 && rnd.nextInt(100) < rollbackPercent;

            if ("info".equals(executeStarted(proc, ops, rollback)))
                proc += threads;
        }
    }

    /** Generates and publishes the next admitted transaction. */
    private List<Operation> publishStart(int proc, Random rnd, int[] slots, int[] txKeys, int[] values) {
        if (terminated() || budgetHit || hist.failed() || !reserveStart())
            return null;

        List<Operation> ops = nextTx(rnd, slots, txKeys, values);

        return record(proc, "invoke", ops, null) ? ops : null;
    }

    /** Spaces recorded invocations even if publishing an event stalls. */
    List<Operation> publishPaced(LongSupplier clock, LongConsumer park, Supplier<List<Operation>> publish) {
        while (!terminated() && !budgetHit && !hist.failed()) {
            long wait = nextSlot.get() - clock.getAsLong();

            if (wait > 0) {
                park.accept(Math.min(wait, 10_000_000L));

                continue;
            }

            synchronized (nextSlot) {
                if (nextSlot.get() - clock.getAsLong() > 0)
                    continue;

                List<Operation> ops = publish.get();

                nextSlot.set(clock.getAsLong() + nanosPerTx);

                return ops;
            }
        }

        return null;
    }

    /** Counts an admitted transaction and stops new starts when the budget is spent. */
    private boolean reserveStart() {
        if (budget == 0) {
            started.incrementAndGet();

            return true;
        }

        long n;

        do {
            n = started.get();

            if (n >= budget || terminated())
                return false;
        }
        while (!started.compareAndSet(n, n + 1));

        if (n + 1 == budget)
            budgetHit = true;

        return true;
    }

    /** @return Keys that the final reads could not verify. */
    private List<Integer> finalReads() {
        List<Integer> all = new ArrayList<>(appends.keySet());
        List<Integer> unread = new ArrayList<>();

        int proc = FINAL_READS_PROC;

        for (int i = 0; i < all.size(); i += FINAL_READ_KEYS) {
            List<Operation> ops = new ArrayList<>();
            List<Integer> batch = all.subList(i, Math.min(all.size(), i + FINAL_READ_KEYS));

            for (Integer key : batch)
                ops.add(new Operation("r", key, null));

            String outcome = null;

            for (int attempt = 0; attempt < FINAL_READ_ATTEMPTS && !hist.failed(); attempt++) {
                outcome = execute(proc++, ops);

                if ("ok".equals(outcome))
                    break;
            }

            if (!"ok".equals(outcome))
                unread.addAll(batch);
        }

        return unread;
    }

    /**
     * Runs one transaction and records its invocation and outcome.
     *
     * @return The recorded outcome, or {@code null} if recording had already failed.
     */
    private String execute(int proc, List<Operation> ops) {
        return record(proc, "invoke", ops, null) ? executeStarted(proc, ops, false) : null;
    }

    /** Executes a transaction whose invocation is in the history. */
    private String executeStarted(int proc, List<Operation> ops, boolean rollback) {
        boolean atCommit = false;
        boolean committed = false;
        boolean rolledBack = false;

        List<Operation> done = new ArrayList<>(ops.size());

        try (Transaction tx = ignite.transactions().txStart(concurrency, isolation, txTimeout, 0)) {
            executeOperations(ops, done);

            if (rollback) {
                tx.rollback();
                rolledBack = true;
            }
            else {
                atCommit = true;
                tx.commit();
                committed = true;
            }
        }
        catch (Throwable e) {
            StringJoiner causes = new StringJoiner(" <- ", "", atCommit ? " @commit" : " @op");

            for (Throwable cause = e; cause != null; cause = cause.getCause())
                causes.add(cause.getClass().getSimpleName());

            String err = causes.toString();

            if (errors.computeIfAbsent(err, x -> new AtomicLong()).incrementAndGet() == 1)
                firstErrors.put(err, X.getFullStackTrace(e));

            if (!committed && !rolledBack) {
                boolean unknown = atCommit &&
                    (!(e instanceof IgniteException) || e instanceof TransactionHeuristicException);

                return finish(proc, unknown ? "info" : "fail", done, err);
            }
        }

        return finish(proc, rolledBack ? "fail" : "ok", done, null);
    }

    /** Keeps completed reads and attempted writes even if a later call fails. */
    private void executeOperations(List<Operation> ops, List<Operation> done) {
        List<Integer> cur = null;

        for (Operation op : ops) {
            if ("r".equals(op.kind())) {
                cur = cache.get(op.key());
                done.add(new Operation("r", op.key(), cur == null ? Collections.emptyList() : cur));
            }
            else {
                // The stable key sort keeps each append next to its preceding read.
                List<Integer> next = cur == null ? new ArrayList<>() : new ArrayList<>(cur);

                next.add((Integer)op.value());

                // The client may observe an error after Ignite receives the put.
                done.add(op);
                cache.put(op.key(), next);
            }
        }
    }

    /** Records a transaction's terminal event. */
    private String finish(int proc, String type, List<Operation> ops, String err) {
        outcomes.computeIfAbsent(type, x -> new AtomicLong()).incrementAndGet();

        return record(proc, type, ops, err) ? type : null;
    }

    /**
     * Generates a transaction of reads and appends; each append reads the key first and writes the longer list.
     * By default workers acquire locks in key order. Drawn order allows competing lock orders.
     */
    private List<Operation> nextTx(Random rnd, int[] slots, int[] txKeys, int[] values) {
        int len = 1 + rnd.nextInt(slots.length);

        for (int i = 0; i < len; i++) {
            slots[i] = profile.slot(rnd, keys.length);
            // Keep the original seeded sequence for the default mix.
            boolean append = writePercent == 50 ? rnd.nextBoolean() : rnd.nextInt(100) < writePercent;

            values[i] = append ? 0 : -1;
        }

        synchronized (appends) {
            for (int i = 0; i < len; i++) {
                int idx = slots[i];
                int key = keys[idx];
                txKeys[i] = key;

                if (values[i] == 0)
                    values[i] = reserveAppend(idx, key);
                else
                    appends.putIfAbsent(key, 0);
            }
        }

        List<Operation> ops = new ArrayList<>(len * 2);

        for (int i = 0; i < len; i++) {
            ops.add(new Operation("r", txKeys[i], null));

            if (values[i] > 0)
                ops.add(new Operation("append", txKeys[i], values[i]));
        }

        if (!randomOrder)
            ops.sort(Comparator.comparingInt(Operation::key));

        return ops;
    }

    /** Reserves a token and rotates an exhausted key while holding the appends lock. */
    private int reserveAppend(int idx, int key) {
        int val = appends.merge(key, 1, Integer::sum);
        int quota = quotas == null ? maxAppends : quotas[idx];

        if (val >= quota) {
            keys[idx] = nextKey++;

            if (quotas != null)
                quotas[idx] = profile.quota(quotaRandom, maxAppends);
        }

        return val;
    }

    /**
     * Publishes one event to the history writer.
     *
     * @return Whether the writer accepted the event.
     */
    private boolean record(int proc, String type, List<Operation> ops, String err) {
        StringBuilder sb = new StringBuilder("{:type :").append(type).append(", :process ").append(proc)
            .append(", :f :txn, :value [");

        for (Operation op : ops) {
            sb.append("[:").append(op.kind()).append(' ').append(op.key()).append(' ');

            if (op.value() == null)
                sb.append("nil");
            else if (op.value() instanceof List<?> values) {
                sb.append('[');

                for (Object item : values)
                    sb.append(item).append(' ');

                sb.append(']');
            }
            else
                sb.append(op.value());

            sb.append(']');
        }

        sb.append(']');

        if (err != null)
            sb.append(", :error \"").append(err).append('"');

        return hist.publish(sb.append(", :time ").append(System.nanoTime()).append('}').toString());
    }

    /** Active slot weights and quotas for the two load profiles. */
    enum WorkloadProfile {
        /** Uniform slot weights and a fixed quota. */
        UNIFORM,

        /** Eight in ten choices go to the hottest tenth of slots. */
        HOT_KEYS;

        /** @return An active slot chosen by its profile weight. */
        int slot(Random rnd, int count) {
            if (this == UNIFORM || count == 1)
                return rnd.nextInt(count);

            int hot = Math.max(1, count / 10);

            return rnd.nextInt(5) < 4 ? rnd.nextInt(hot) : hot + rnd.nextInt(count - hot);
        }

        /** @return The append quota for a fresh key. */
        int quota(Random rnd, int max) {
            return this == UNIFORM ? max : 1 + rnd.nextInt(max);
        }
    }

    /** One read or append in the transaction history. */
    record Operation(String kind, int key, Object value) {
    }
}

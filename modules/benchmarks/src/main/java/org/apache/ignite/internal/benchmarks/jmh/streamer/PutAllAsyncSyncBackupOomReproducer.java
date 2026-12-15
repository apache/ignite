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

package org.apache.ignite.internal.benchmarks.jmh.streamer;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.logging.ConsoleHandler;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.CacheWriteSynchronizationMode;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.logger.java.JavaLogger;
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi;
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder;

/**
 * H3 control: same as H3 but with cache.putAll instead of DataStreamer.
 * <p>
 * Mechanism: 30 threads call putAll. In PRIMARY_SYNC the primary acks the client
 * after local apply (fast), so threads stream continuously. The unbounded backup
 * replication queue on the server accumulates pending entries, exhausting the heap.
 * Same server-side failure as H3, different client-side pressure.
 * <p>
 * Verified: 131 OOME, ~28s, heap 511MB/512m. Run: {@code -Xmx512m}.
 */
public class PutAllAsyncSyncBackupOomReproducer {
    /** Logger with an isolated console handler. Assigned after grid start. */
    private static volatile IgniteLogger log;

    /** Bounded key range, cycled by every producer. */
    private static final int KEY_RANGE = 100_000;

    /** Entries per putAll batch. */
    private static final int BATCH = 10_000;

    /** Producers on the client node. */
    private static final int PRODUCER_CNT = 30;

    /** Backups. */
    private static final int BACKUPS = 2;

    /** Server nodes. */
    private static final int SERVER_CNT = 3;

    /** Safety limit per producer. */
    private static final long MAX_ENTRIES = 20_000_000L;

    /** Entry point  */
    public static void main(String[] args) throws Exception {
        for (int i = 0; i < SERVER_CNT; i++)
            Ignition.start(serverConfig("srv" + i));

        Ignite cli = Ignition.start(clientConfig());

        try {
            run(cli);
        }
        finally {
            Ignition.stopAll(true);
        }
    }

    /** */
    private static IgniteLogger newLogger() {
        ConsoleHandler hnd = new ConsoleHandler();

        hnd.setLevel(Level.ALL);

        Logger jul = Logger.getLogger(PutAllAsyncSyncBackupOomReproducer.class.getName());

        jul.setUseParentHandlers(false);
        jul.addHandler(hnd);

        return new JavaLogger(jul, false);
    }

    /** Runs the scenario: putAll until OOM or safety limit, then report. */
    private static void run(Ignite cli) throws Exception {
        log = newLogger();

        AtomicBoolean oom = new AtomicBoolean();
        AtomicLong produced = new AtomicLong();
        CountDownLatch done = new CountDownLatch(PRODUCER_CNT);
        Thread monitor = new Thread(() -> monitor(produced, done), "monitor");

        monitor.setDaemon(true);

        for (int p = 0; p < PRODUCER_CNT; p++) {
            final int idx = p;

            Thread producer = new Thread(() -> produce(cli, produced, oom, done, idx), "producer-" + p);

            producer.start();
        }

        monitor.start();

        done.await();

        monitor.join(5000);

        log.info("Result: oom=" + oom.get() + ", produced=" + produced.get() + ".");
    }

    /** Produces entries via cache.putAll over the shared key range. */
    private static void produce(Ignite cli, AtomicLong produced, AtomicBoolean oom, CountDownLatch done, int p) {
        byte[] val = new byte[1024];
        Map<Integer, byte[]> batch = new HashMap<>(BATCH);
        long producedCnt = 0;

        try {
            IgniteCache<Integer, byte[]> cache = cli.cache("reproCache");

            while (producedCnt < MAX_ENTRIES) {
                int key = (int)((p * 997L + producedCnt) % KEY_RANGE);

                batch.put(key, val);
                producedCnt++;

                if (batch.size() >= BATCH || producedCnt == MAX_ENTRIES) {
                    cache.putAll(batch);

                    produced.addAndGet(batch.size());
                    batch.clear();
                }
            }
        }
        catch (Throwable e) {
            oom.set(true);

            log.error("putAll interrupted after produced=" + produced.get() + ".", e);
        }
        finally {
            done.countDown();
        }
    }

    /** Logs heap and produced counter periodically. */
    private static void monitor(AtomicLong produced, CountDownLatch done) {
        long start = System.currentTimeMillis();

        while (done.getCount() > 0) {
            LockSupport.parkUntil(System.currentTimeMillis() + 500);

            try {
                long sec = (System.currentTimeMillis() - start) / 1000;
                long heapMb = (Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory()) / (1024 * 1024);

                log.info("t=" + sec + "s produced=" + produced.get() + " heap=" + heapMb + "MB.");
            }
            catch (Throwable t) {
                // OOM: keep monitoring.
            }
        }
    }

    /** */
    private static IgniteConfiguration serverConfig(String name) throws IgniteCheckedException {
        DataStorageConfiguration storage = new DataStorageConfiguration();

        storage.getDefaultDataRegionConfiguration().setMaxSize(512L * 1024 * 1024);

        CacheConfiguration<Integer, byte[]> cacheCfg = new CacheConfiguration<>("reproCache");

        cacheCfg.setCacheMode(CacheMode.PARTITIONED);
        cacheCfg.setBackups(BACKUPS);
        cacheCfg.setWriteSynchronizationMode(CacheWriteSynchronizationMode.PRIMARY_SYNC);

        IgniteConfiguration cfg = baseConfig(name);

        cfg.setDataStorageConfiguration(storage);
        cfg.setCacheConfiguration(cacheCfg);

        return cfg;
    }

    /** */
    private static IgniteConfiguration clientConfig() throws IgniteCheckedException {
        CacheConfiguration<Integer, byte[]> cacheCfg = new CacheConfiguration<>("reproCache");

        cacheCfg.setCacheMode(CacheMode.PARTITIONED);
        cacheCfg.setBackups(BACKUPS);
        cacheCfg.setWriteSynchronizationMode(CacheWriteSynchronizationMode.PRIMARY_SYNC);

        IgniteConfiguration cfg = baseConfig("cli0");

        cfg.setClientMode(true);
        cfg.setCacheConfiguration(cacheCfg);

        return cfg;
    }

    /** */
    private static IgniteConfiguration baseConfig(String name) throws IgniteCheckedException {
        int idx = name.startsWith("srv") ? name.charAt(3) - '0' : SERVER_CNT;
        int base = 47500 + Integer.getInteger("repro.portOffset", 0);

        TcpDiscoverySpi disco = new TcpDiscoverySpi();

        disco.setLocalPort(base + idx);
        disco.setIpFinder(new TcpDiscoveryVmIpFinder().setAddresses(Arrays.asList(
                "127.0.0.1:" + base, "127.0.0.1:" + (base + 1), "127.0.0.1:" + (base + 2))));

        IgniteConfiguration cfg = new IgniteConfiguration();

        cfg.setIgniteInstanceName(name);
        cfg.setLocalHost("127.0.0.1");
        cfg.setDiscoverySpi(disco);
        cfg.setPeerClassLoadingEnabled(false);

        Optional.ofNullable(System.getProperty("repro.workDir"))
            .ifPresent(cfg::setWorkDirectory);

        return cfg;
    }
}

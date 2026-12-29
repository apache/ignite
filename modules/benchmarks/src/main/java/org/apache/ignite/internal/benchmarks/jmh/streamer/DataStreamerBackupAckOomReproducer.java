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
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.logging.ConsoleHandler;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteDataStreamer;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.CacheWriteSynchronizationMode;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.GridKernalContext;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.thread.pool.IgniteStripedExecutor;
import org.apache.ignite.logger.java.JavaLogger;
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi;
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder;

/**
 * H2: Write blocks until acks from 2 backup nodes arrive:
 * the DS pool thread parks on the update future, the client
 * in-flight window never drains and fills the heap.
 * <p>
 * Verified by JFR: 1247 of 3210 park samples are {@code data-streamer-stripe} threads in
 * {@code GridFutureAdapter.get0}; 1.8M {@code DataStreamerEntry} in the heap.
 * Topology: 3 servers, FULL_SYNC, 2 backups. Run: {@code -Xmx768m}.
 */
public class DataStreamerBackupAckOomReproducer {
    /** Logger with an isolated console handler. Assigned after grid start. */
    private static volatile IgniteLogger log;

    /** Server nodes. */
    private static final int SERVER_CNT = 3;

    /** Backups. */
    private static final int BACKUPS = 2;

    /** Bounded key range, cycled by the producer. Keeps the data region flat. */
    private static final int KEY_RANGE = 100_000;

    /** Producers, sharing one key range on the client. */
    private static final int PRODUCER_CNT = 3;

    /** Entry point  */
    public static void main(String[] args) throws Exception {
        Ignite[] srvs = new Ignite[SERVER_CNT];

        for (int i = 0; i < SERVER_CNT; i++)
            srvs[i] = Ignition.start(serverConfig("srv" + i));

        Ignite cli = Ignition.start(clientConfig());

        try {
            run(srvs, cli);
        }
        finally {
            Ignition.stopAll(true);
        }
    }

    /** */
    private static IgniteLogger newLogger() {
        ConsoleHandler hnd = new ConsoleHandler();

        hnd.setLevel(Level.ALL);

        Logger jul = Logger.getLogger(DataStreamerBackupAckOomReproducer.class.getName());

        jul.setUseParentHandlers(false);
        jul.addHandler(hnd);

        return new JavaLogger(jul, false);
    }

    /** Runs the scenario: stream until OOM or safety limit, then report the result. */
    private static void run(Ignite[] srvs, Ignite cli) throws Exception {
        log = newLogger();

        IgniteStripedExecutor[] dsExecs = new IgniteStripedExecutor[SERVER_CNT];

        for (int i = 0; i < SERVER_CNT; i++) {
            GridKernalContext ctx = ((IgniteEx)srvs[i]).context();

            dsExecs[i] = ctx.pools().getDataStreamerExecutorService();
        }

        AtomicBoolean oom = new AtomicBoolean();
        AtomicLong produced = new AtomicLong();
        CountDownLatch done = new CountDownLatch(PRODUCER_CNT);
        Thread monitor = new Thread(() -> monitor(dsExecs, produced, done), "monitor");

        monitor.setDaemon(true);

        for (int p = 0; p < PRODUCER_CNT; p++) {
            Thread producer = new Thread(() -> produce(cli, produced, oom, done), "producer-" + p);

            producer.start();
        }

        monitor.start();

        done.await();

        monitor.join(5000);

        log.info("Result: oom=" + oom.get() + ", produced=" + produced.get() + ".");
    }

    /** Streams entries over the shared key range until OOM or the safety limit. */
    private static void produce(Ignite cli, AtomicLong produced, AtomicBoolean oom, CountDownLatch done) {
        IgniteDataStreamer<Integer, byte[]> ldr = cli.dataStreamer("reproCache");

        ldr.allowOverwrite(true);
        ldr.perNodeParallelOperations(2000);
        ldr.perNodeBufferSize(2000);
        ldr.perThreadBufferSize(8192);

        byte[] val = new byte[1024];
        long producedCnt = 0;
        long flushed = 0;

        try {
            while (producedCnt < 20_000_000L) {
                int key = (int)(producedCnt % KEY_RANGE);

                ldr.addData(key, val);

                producedCnt++;

                if (producedCnt - flushed >= 50_000L) {
                    produced.addAndGet(producedCnt - flushed);

                    flushed = producedCnt;
                }
            }

            produced.addAndGet(producedCnt - flushed);
        }
        catch (OutOfMemoryError e) {
            oom.set(true);

            produced.addAndGet(producedCnt - flushed);

            log.error("OOM reached after produced=" + produced.get() + " entries (key range=" + KEY_RANGE
                + "). Heap exhausted by in-flight data-streamer requests under FULL_SYNC.", e);
        }
        finally {
            ldr.close();

            done.countDown();
        }
    }

    /** Logs internal metrics periodically. */
    private static void monitor(IgniteStripedExecutor[] dsExecs, AtomicLong produced, CountDownLatch done) {
        while (done.getCount() > 0) {
            LockSupport.parkUntil(System.currentTimeMillis() + 500);

            try {
                StringBuilder sb = new StringBuilder();

                for (int i = 0; i < dsExecs.length; i++) {
                    if (i > 0)
                        sb.append(", ");

                    sb.append("srv").append(i)
                        .append("[q=").append(dsExecs[i].queueSize())
                        .append(",a=").append(dsExecs[i].activeStripesCount()).append(']');
                }

                sb.append(", produced=").append(produced.get());

                long heapMb = (Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory()) / (1024 * 1024);

                log.info(sb + ", heap=" + heapMb + "MB.");
            }
            catch (Throwable t) {
                // OOM or internal error: keep monitoring to catch later samples.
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
        cacheCfg.setWriteSynchronizationMode(CacheWriteSynchronizationMode.FULL_SYNC);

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
        cacheCfg.setWriteSynchronizationMode(CacheWriteSynchronizationMode.FULL_SYNC);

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

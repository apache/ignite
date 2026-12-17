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

package org.apache.ignite.compatibility.ru.scenarios;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.ignite.calcite.CalciteQueryEngineConfiguration;
import org.apache.ignite.compatibility.IgniteReleasedVersion;
import org.apache.ignite.compatibility.testframework.plugins.TestCompatibilityPluginProvider;
import org.apache.ignite.configuration.BinaryConfiguration;
import org.apache.ignite.configuration.ClientConnectorConfiguration;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.configuration.SqlConfiguration;
import org.apache.ignite.configuration.ThinClientConfiguration;
import org.apache.ignite.indexing.IndexingQueryEngineConfiguration;
import org.apache.ignite.lang.IgniteInClosure;
import org.apache.ignite.lang.IgniteProductVersion;
import org.apache.ignite.logger.java.JavaLogger;
import org.apache.ignite.plugin.PluginContext;
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi;
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder;
import org.jetbrains.annotations.Nullable;

import static org.apache.ignite.IgniteSystemProperties.IGNITE_PDS_WAL_REBALANCE_THRESHOLD;
import static org.apache.ignite.IgniteSystemProperties.IGNITE_PREFER_WAL_REBALANCE;
import static org.apache.ignite.events.EventType.EVT_CONSISTENCY_VIOLATION;
import static org.apache.ignite.events.EventType.EVT_NODE_FAILED;
import static org.apache.ignite.events.EventType.EVT_NODE_JOINED;
import static org.apache.ignite.events.EventType.EVT_NODE_LEFT;
import static org.apache.ignite.internal.IgniteVersionUtils.VER_STR;
import static org.apache.ignite.testframework.GridTestUtils.DFLT_TEST_TIMEOUT;

/** Per-run configuration shared by the upgrade and rollback tests. No live nodes or runners are shared. */
final class RollingUpgradeConfig {
    /** Additional non-persistent region in a mixed cluster. */
    static final String IN_MEM_REGION = "ru-in-memory";

    /** Keep both a primary and a backup available while a server is offline. */
    static final int SERVER_COUNT = 3;

    /** Target build. */
    private final String target = System.getProperty("ru.target.version", VER_STR);

    /** Source build. */
    private final String src = resolveSourceVersion(target);

    /** Storage layout selected by the test. */
    private final Storage storage;

    /** Binary footer format used by all nodes of this run. */
    private boolean compactFooter = BinaryConfiguration.DFLT_COMPACT_FOOTER;

    /** Enable the WAL compressor for archive compatibility checks. */
    private boolean compactWal;

    /** Replacement policy. */
    private final boolean waitForRebalance;

    /** Requested transfer kind, not the cache rebalance scheduling mode. */
    private final RebalanceTransferMode transfer;

    /** Delay between operations. */
    private final long operationInterval = Long.getLong("ru.operation.interval.ms", 100L);

    /** Delay between replacements in timeout mode. */
    private final long upgradeInterval = Long.getLong("ru.upgrade.interval.ms", 2_000L);

    /** Maximum wait for a topology or its workload coverage. */
    private final long timeout = Long.getLong("ru.topology.timeout.ms", DFLT_TEST_TIMEOUT);

    /** Wait for rebalance with the transfer kind chosen by Ignite. */
    RollingUpgradeConfig(Storage storage) {
        this(storage, true, RebalanceTransferMode.AUTO);
    }

    /** Select a binary footer format for a storage compatibility check. */
    RollingUpgradeConfig(Storage storage, boolean compactFooter) {
        this(storage);

        this.compactFooter = compactFooter;
    }

    /** Resolve and validate the configuration before starting any processes. */
    RollingUpgradeConfig(Storage storage, boolean waitForRebalance, RebalanceTransferMode transfer) {
        this.storage = storage;
        this.waitForRebalance = waitForRebalance;
        this.transfer = transfer;

        if (operationInterval <= 0 || upgradeInterval <= 0 || timeout <= 0)
            throw new IllegalArgumentException("RU intervals and timeouts must be positive");

        if (!waitForRebalance && operationInterval >= upgradeInterval)
            throw new IllegalArgumentException("Operation interval must be shorter than RU upgrade interval");

        if (transfer != RebalanceTransferMode.AUTO && (storage == Storage.IN_MEMORY || !waitForRebalance))
            throw new IllegalArgumentException("Explicit rebalance mode requires persistence and rebalance pacing");
    }

    /** @return This configuration with WAL archive compaction enabled. */
    RollingUpgradeConfig withWalCompaction() {
        compactWal = true;

        return this;
    }

    /** @return Target build. */
    String target() {
        return target;
    }

    /** @return Source build. */
    String source() {
        return src;
    }

    /** @return Server storage layout. */
    Storage storage() {
        return storage;
    }

    /** @return Whether to wait for rebalance instead of a fixed delay. */
    boolean waitForRebalance() {
        return waitForRebalance;
    }

    /** @return Expected rebalance transfer kind. */
    RebalanceTransferMode transfer() {
        return transfer;
    }

    /** @return Delay between operations in milliseconds. */
    long operationInterval() {
        return operationInterval;
    }

    /** @return Delay between replacements in milliseconds. */
    long upgradeInterval() {
        return upgradeInterval;
    }

    /** @return Topology and coverage timeout in milliseconds. */
    long timeout() {
        return timeout;
    }

    /** Resolve explicit pairs as supplied; never silently substitute a different version hop. */
    private static String resolveSourceVersion(String target) {
        String override = System.getProperty("ru.source.version");

        if (override != null && !override.isBlank())
            return override;

        IgniteProductVersion cur = IgniteProductVersion.fromString(target);
        IgniteReleasedVersion latest = null;

        for (IgniteReleasedVersion release : IgniteReleasedVersion.values()) {
            IgniteProductVersion ver = release.version();

            if (ver.major() == cur.major() && cur.minor() - ver.minor() <= 1 && ver.compareToIgnoreTimestamp(cur) < 0
                && (latest == null || ver.compareToIgnoreTimestamp(latest.version()) > 0))
                latest = release;
        }

        if (latest == null)
            throw new IllegalStateException("No compatible earlier release is listed for " + target + "; set ru.source.version");

        return latest.toString();
    }

    /** @return Stable identity, independent of the build running at this index. */
    static String consistentId(int idx) {
        return idx <= SERVER_COUNT ? "ru-server-" + idx : "ru-client-" + (idx - SERVER_COUNT - 1);
    }

    /** @return Configured server connectors, including endpoints temporarily offline during replacement. */
    static String[] serverAddresses() {
        String[] addrs = new String[SERVER_COUNT];

        for (int i = 0; i < addrs.length; i++)
            addrs[i] = "127.0.0.1:" + (ClientConnectorConfiguration.DFLT_PORT + i + 1);

        return addrs;
    }

    /** Only serialize the settings needed in the remote process. */
    static class NodeConfiguration implements IgniteInClosure<IgniteConfiguration> {
        /** Process index. */
        private final int idx;

        /** Source and target can have the same product version. */
        private final boolean target;

        /** Persistent server directory, reused across replacements. */
        private final String workDir;

        /** Additional in-memory region. */
        private final boolean mixed;

        /** Binary footer format. */
        private final boolean compactFooter;

        /** Whether the server compacts archived segments. */
        private final boolean compactWal;

        /** Expected transfer mode. */
        private final RebalanceTransferMode transfer;

        /** Only the first server may bootstrap the cluster. */
        private final boolean bootstrap;

        /** */
        NodeConfiguration(RollingUpgradeConfig cfg, int idx, boolean target, @Nullable String workDir, boolean bootstrap) {
            this.idx = idx;
            this.target = target;
            this.workDir = workDir;
            this.bootstrap = bootstrap;
            mixed = cfg.storage == Storage.MIXED;
            compactFooter = cfg.compactFooter;
            compactWal = cfg.compactWal;
            transfer = cfg.transfer;
        }

        /** {@inheritDoc} */
        @Override public void apply(IgniteConfiguration cfg) {
            cfg.setConsistentId(consistentId(idx));
            cfg.setBinaryConfiguration(new BinaryConfiguration().setCompactFooter(compactFooter));
            cfg.setGridLogger(new JavaLogger());
            cfg.setClientMode(idx > SERVER_COUNT);
            cfg.setLocalHost("127.0.0.1");
            cfg.setUserAttributes(Map.of("ru.build.role", target ? "target" : "source"));
            cfg.setSqlConfiguration(new SqlConfiguration().setQueryEnginesConfiguration(
                new IndexingQueryEngineConfiguration(), new CalciteQueryEngineConfiguration().setDefault(true)));
            cfg.setIncludeEventTypes(EVT_NODE_JOINED, EVT_NODE_LEFT, EVT_NODE_FAILED, EVT_CONSISTENCY_VIOLATION);

            List<String> addrs = new ArrayList<>(SERVER_COUNT);

            for (int i = 1; i <= SERVER_COUNT; i++) {
                if (bootstrap || i != idx)
                    addrs.add("127.0.0.1:" + (TcpDiscoverySpi.DFLT_PORT + i - 1));
            }

            cfg.setDiscoverySpi(new TcpDiscoverySpi()
                .setIpFinder(new TcpDiscoveryVmIpFinder().setAddresses(addrs))
                .setLocalPort(TcpDiscoverySpi.DFLT_PORT + idx - 1).setLocalPortRange(0));
            cfg.setClientConnectorConfiguration(new ClientConnectorConfiguration()
                .setThinClientConfiguration(new ThinClientConfiguration().setMaxActiveComputeTasksPerConnection(4))
                .setPort(ClientConnectorConfiguration.DFLT_PORT + idx).setPortRange(0));

            DataStorageConfiguration storage = new DataStorageConfiguration().setDefaultDataRegionConfiguration(
                new DataRegionConfiguration().setInitialSize(64L << 20).setMaxSize(128L << 20)
                    .setCheckpointPageBufferSize(64L << 20).setPersistenceEnabled(workDir != null));

            if (mixed) {
                storage.setDataRegionConfigurations(new DataRegionConfiguration()
                    .setName(IN_MEM_REGION).setInitialSize(64L << 20).setMaxSize(128L << 20));
            }

            if (compactWal)
                storage.setWalCompactionEnabled(true).setWalSegmentSize(4 << 20);

            cfg.setDataStorageConfiguration(storage);

            if (workDir != null)
                cfg.setWorkDirectory(workDir);

            if (transfer != RebalanceTransferMode.AUTO) {
                boolean historical = transfer == RebalanceTransferMode.HISTORICAL;

                System.setProperty(IGNITE_PREFER_WAL_REBALANCE, Boolean.toString(historical));

                if (historical)
                    System.setProperty(IGNITE_PDS_WAL_REBALANCE_THRESHOLD, "0");

                RollingUpgradeNode.observeRebalance(cfg);
            }

            // Override the auto-loaded provider that bypasses discovery validation in ordinary compatibility tests.
            cfg.setPluginProviders(new RealValidationPlugin());
        }
    }

    /** Let Ignite create the real validation and rolling upgrade processors. */
    private static class RealValidationPlugin extends TestCompatibilityPluginProvider {
        /** {@inheritDoc} */
        @Override public Object createComponent(PluginContext ctx, Class cls) {
            return null;
        }
    }

    /** Data regions on the servers. */
    enum Storage {
        /** Non-persistent default region. */
        IN_MEMORY,

        /** Persistent default region. */
        PDS,

        /** Persistent default and additional non-persistent region. */
        MIXED
    }

    /** Rebalance demand mode. */
    enum RebalanceTransferMode {
        /** Ignite chooses the mode. */
        AUTO,

        /** Rebuild partitions from live peers. */
        FULL,

        /** Replay retained WAL history. */
        HISTORICAL
    }
}

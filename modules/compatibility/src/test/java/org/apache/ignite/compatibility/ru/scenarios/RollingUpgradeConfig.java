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

import static org.apache.ignite.IgniteSystemProperties.IGNITE_PDS_WAL_REBALANCE_THRESHOLD;
import static org.apache.ignite.IgniteSystemProperties.IGNITE_PREFER_WAL_REBALANCE;
import static org.apache.ignite.events.EventType.EVT_CONSISTENCY_VIOLATION;
import static org.apache.ignite.events.EventType.EVT_NODE_FAILED;
import static org.apache.ignite.events.EventType.EVT_NODE_JOINED;
import static org.apache.ignite.events.EventType.EVT_NODE_LEFT;
import static org.apache.ignite.internal.IgniteVersionUtils.VER_STR;

/** Per-run configuration shared by the upgrade and rollback tests. No live nodes or runners are shared. */
class RollingUpgradeConfig {
    /** Additional non-persistent region in a mixed cluster. */
    static final String IN_MEM_REGION = "ru-in-memory";

    /** Keep both a primary and a backup available while a server is offline. */
    static final int SERVER_COUNT = 3;

    /** Enough partitions for every server to own primary and backup data in the small test cluster. */
    static final int PARTS = 32;

    /** Keep RU nodes away from the default ports used by other compatibility tests. */
    private static final int CONNECTOR_PORT = ClientConnectorConfiguration.DFLT_PORT + 200;

    /** Discovery port range reserved for the RU scenario. */
    private static final int DISCOVERY_PORT = TcpDiscoverySpi.DFLT_PORT + 200;

    /** Ignite ver. Y, the version to upgrade to. */
    private final String target = System.getProperty("ru.target.version", VER_STR);

    /** Ignite ver. X, the initial cluster version. */
    private final String src = resolveSourceVersion(target);

    /** Storage layout selected by the test. */
    private final Storage storage;

    /** Replacement policy. */
    private final boolean waitForRebalance;

    /** Requested transfer kind, not the cache rebalance scheduling mode. */
    private final RebalanceTransferMode transfer;

    /** Delay between operations. */
    private final long operationInterval = Long.getLong("ru.operation.interval.ms", 250L);

    /** Delay between replacements in timeout mode. */
    private final long upgradeInterval = Long.getLong("ru.upgrade.interval.ms", 2_000L);

    /** Timeout in milliseconds for one topology, workload check or remote call. */
    private final int timeout = Integer.getInteger("ru.topology.timeout.ms", 120_000);

    /** Wait for rebalance with the transfer kind chosen by Ignite. */
    RollingUpgradeConfig(Storage storage) {
        this(storage, true, RebalanceTransferMode.AUTO);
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

        // Leave room for the next scheduled invocation after the minimum delay expires.
        if (operationInterval >= timeout || !waitForRebalance && upgradeInterval >= timeout - operationInterval) {
            throw new IllegalArgumentException("RU topology timeout must cover the delay and one operation interval [timeout="
                + timeout + ", delay=" + (waitForRebalance ? 0 : upgradeInterval) + ", interval=" + operationInterval + ']');
        }

        if (transfer != RebalanceTransferMode.AUTO && (storage == Storage.IN_MEMORY || !waitForRebalance))
            throw new IllegalArgumentException("Explicit rebalance mode requires persistence and rebalance pacing");
    }

    /** @return Whether the load scenario includes SQL queries and schema changes. */
    boolean sqlEnabled() {
        return storage == Storage.IN_MEMORY && waitForRebalance;
    }

    /** @return Ignite ver. Y, the upgrade target. */
    String target() {
        return target;
    }

    /** @return Ignite ver. X, the initial cluster version. */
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
    int timeout() {
        return timeout;
    }

    /** Default to the previous minor line, using its branch snapshot until the first release is listed. */
    private static String resolveSourceVersion(String target) {
        String override = System.getProperty("ru.source.version");
        IgniteProductVersion targetVer = IgniteProductVersion.fromString(target);

        if (override != null && !override.isBlank()) {
            if (!compatible(IgniteProductVersion.fromString(override), targetVer)) {
                throw new IllegalArgumentException("Expected 2.18.0 <= X < Y within the same or adjacent Ignite 2 minor versions " +
                    "[ru.source.version=" + override + ", ru.target.version=" + target + ']');
            }

            return override;
        }

        IgniteReleasedVersion latest = null;

        for (IgniteReleasedVersion release : IgniteReleasedVersion.values()) {
            IgniteProductVersion ver = release.version();

            if (ver.minor() == targetVer.minor() - 1 && compatible(ver, targetVer)
                && (latest == null || ver.compareToIgnoreTimestamp(latest.version()) > 0))
                latest = release;
        }

        if (latest != null)
            return latest.toString();

        if (targetVer.major() == 2 && targetVer.minor() > 18)
            return "2." + (targetVer.minor() - 1) + ".0-SNAPSHOT";

        throw new IllegalStateException("No compatible previous minor version for " + target + "; set ru.source.version");
    }

    /** Apache Ignite 2 version policy for upgrading from Ignite ver. X to Ignite ver. Y and rolling back. */
    private static boolean compatible(IgniteProductVersion src, IgniteProductVersion target) {
        return src.major() == 2 && target.major() == 2 && src.minor() >= 18 && target.minor() - src.minor() <= 1
            && src.compareToIgnoreTimestamp(target) < 0;
    }

    /** @return Stable identity, independent of the build running at this index. */
    static String consistentId(int idx) {
        return idx <= SERVER_COUNT ? "ru-server-" + idx : "ru-client-" + (idx - SERVER_COUNT - 1);
    }

    /** @return Configured server connectors, including endpoints temporarily offline during replacement. */
    static String[] serverAddresses() {
        String[] addrs = new String[SERVER_COUNT];

        for (int i = 0; i < addrs.length; i++)
            addrs[i] = "127.0.0.1:" + (CONNECTOR_PORT + i + 1);

        return addrs;
    }

    /** Only serialize the settings needed in the remote process. */
    static class NodeConfiguration implements IgniteInClosure<IgniteConfiguration> {
        /** Process index. */
        private final int idx;

        /** Whether this node runs Ignite ver. Y, the version the cluster is upgrading to. */
        private final boolean target;

        /** Node working directory. */
        private final String workDir;

        /** Server storage mode. */
        private final Storage storage;

        /** Expected transfer mode. */
        private final RebalanceTransferMode transfer;

        /** Only the first server may bootstrap the cluster. */
        private final boolean bootstrap;

        /** */
        NodeConfiguration(RollingUpgradeConfig cfg, int idx, boolean target, String workDir, boolean bootstrap) {
            this.idx = idx;
            this.target = target;
            this.workDir = workDir;
            this.bootstrap = bootstrap;
            storage = cfg.storage;
            transfer = cfg.transfer;
        }

        /** {@inheritDoc} */
        @Override public void apply(IgniteConfiguration cfg) {
            cfg.setConsistentId(consistentId(idx));
            cfg.setGridLogger(new JavaLogger());
            cfg.setClientMode(idx > SERVER_COUNT);
            cfg.setLocalHost("127.0.0.1");
            cfg.setUserAttributes(Map.of("ru.build.role", target ? "target" : "source"));
            cfg.setSqlConfiguration(new SqlConfiguration().setQueryEnginesConfiguration(
                new IndexingQueryEngineConfiguration(),
                new CalciteQueryEngineConfiguration().setDefault(true)
            ));
            cfg.setIncludeEventTypes(EVT_NODE_JOINED, EVT_NODE_LEFT, EVT_NODE_FAILED, EVT_CONSISTENCY_VIOLATION);

            List<String> addrs = new ArrayList<>(SERVER_COUNT);

            for (int i = 1; i <= SERVER_COUNT; i++) {
                if (bootstrap || i != idx)
                    addrs.add("127.0.0.1:" + (DISCOVERY_PORT + i - 1));
            }

            cfg.setDiscoverySpi(new TcpDiscoverySpi()
                .setIpFinder(new TcpDiscoveryVmIpFinder().setAddresses(addrs))
                .setLocalPort(DISCOVERY_PORT + idx - 1).setLocalPortRange(0));

            cfg.setClientConnectorConfiguration(new ClientConnectorConfiguration()
                .setThinClientConfiguration(new ThinClientConfiguration().setMaxActiveComputeTasksPerConnection(4))
                .setPort(CONNECTOR_PORT + idx).setPortRange(0));

            DataRegionConfiguration region = new DataRegionConfiguration().setInitialSize(64L << 20).setMaxSize(128L << 20)
                .setCheckpointPageBufferSize(64L << 20).setPersistenceEnabled(idx <= SERVER_COUNT && storage != Storage.IN_MEMORY);

            // Keep WAL enabled, but avoid preallocating hundreds of megabytes on every clean server start.
            DataStorageConfiguration storageCfg = new DataStorageConfiguration().setDefaultDataRegionConfiguration(region)
                .setWalSegments(4).setWalSegmentSize(16 << 20);

            if (storage == Storage.MIXED) {
                storageCfg.setDataRegionConfigurations(new DataRegionConfiguration()
                    .setName(IN_MEM_REGION).setInitialSize(64L << 20).setMaxSize(128L << 20));
            }

            cfg.setDataStorageConfiguration(storageCfg);
            cfg.setWorkDirectory(workDir);

            if (transfer != RebalanceTransferMode.AUTO) {
                boolean historical = transfer == RebalanceTransferMode.HISTORICAL;

                System.setProperty(IGNITE_PREFER_WAL_REBALANCE, Boolean.toString(historical));

                if (historical)
                    System.setProperty(IGNITE_PDS_WAL_REBALANCE_THRESHOLD, "0");
            }

            RollingUpgradeNode.observeTraffic(cfg);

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

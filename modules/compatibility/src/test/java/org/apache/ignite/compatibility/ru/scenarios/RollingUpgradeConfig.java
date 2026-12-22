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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.ignite.Ignition;
import org.apache.ignite.calcite.CalciteQueryEngineConfiguration;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.compatibility.IgniteReleasedVersion;
import org.apache.ignite.compatibility.testframework.plugins.TestCompatibilityPluginProvider;
import org.apache.ignite.configuration.ClientConnectorConfiguration;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.configuration.QueryEngineConfiguration;
import org.apache.ignite.configuration.SqlConfiguration;
import org.apache.ignite.configuration.ThinClientConfiguration;
import org.apache.ignite.indexing.IndexingQueryEngineConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.managers.communication.GridIoMessage;
import org.apache.ignite.internal.processors.cache.GridCacheMessage;
import org.apache.ignite.internal.processors.cache.distributed.dht.GridDhtTxPrepareRequest;
import org.apache.ignite.internal.processors.cache.distributed.dht.atomic.GridDhtAtomicAbstractUpdateRequest;
import org.apache.ignite.lang.IgniteInClosure;
import org.apache.ignite.lang.IgniteProductVersion;
import org.apache.ignite.lang.IgniteRunnable;
import org.apache.ignite.logger.java.JavaLogger;
import org.apache.ignite.plugin.PluginContext;
import org.apache.ignite.plugin.extensions.communication.Message;
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi;
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi;
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder;
import org.junit.Assert;

import static org.apache.ignite.IgniteSystemProperties.IGNITE_PDS_WAL_REBALANCE_THRESHOLD;
import static org.apache.ignite.IgniteSystemProperties.IGNITE_PREFER_WAL_REBALANCE;
import static org.apache.ignite.cache.CacheAtomicityMode.ATOMIC;
import static org.apache.ignite.cache.CacheAtomicityMode.TRANSACTIONAL;
import static org.apache.ignite.compatibility.ru.scenarios.CacheWorkloads.workloadCacheId;
import static org.apache.ignite.events.EventType.EVT_CONSISTENCY_VIOLATION;
import static org.apache.ignite.events.EventType.EVT_NODE_FAILED;
import static org.apache.ignite.events.EventType.EVT_NODE_JOINED;
import static org.apache.ignite.events.EventType.EVT_NODE_LEFT;
import static org.apache.ignite.internal.IgniteVersionUtils.VER_STR;

/** Per-run configuration shared by the upgrade and rollback tests. No live nodes or runners are shared. */
class RollingUpgradeConfig {
    /** RU/RD tests start at Ignite 2.19 because 2.18 uses an incompatible TCP discovery protocol. */
    private static final int MIN_SOURCE_MINOR = 19;

    /** Additional non-persistent region in a mixed cluster. */
    static final String IN_MEM_REGION = "ru-in-memory";

    /** Number of servers needed to keep a primary and a backup available while one server is offline. */
    static final int SERVER_COUNT = 3;

    /** Enough partitions for every server to own primary and backup data in the small test cluster. */
    static final int PARTS = 32;

    /** Fixed size in bytes of each data region used by the scenario. */
    private static final long REGION_SIZE = 128L << 20;

    /** Port offset that separates concurrent runs on the same host. */
    static final int PORT_OFFSET = Integer.getInteger("ru.port.offset", 200);

    /** Base client connector port reserved for the RU scenario. */
    private static final int CONNECTOR_PORT = ClientConnectorConfiguration.DFLT_PORT + PORT_OFFSET;

    /** Discovery port range reserved for the RU scenario. */
    private static final int DISCOVERY_PORT = TcpDiscoverySpi.DFLT_PORT + PORT_OFFSET;

    /** Ignite ver. Y, the version to upgrade to. */
    private final String target = System.getProperty("ru.target.version", VER_STR);

    /** Ignite ver. X, the initial cluster version. */
    private final String src = resolveSourceVersion(target);

    /** Storage layout selected by the test. */
    private final Storage storage;

    /** Whether all servers and clients use H2 instead of the default Calcite engine. */
    private final boolean h2;

    /** Whether the next server replacement must wait for rebalance to finish. */
    private final boolean waitForRebalance;

    /** Requested transfer kind, not the cache rebalance scheduling mode. */
    private final RebalanceTransferMode transfer;

    /** Scheduling interval in milliseconds for each background operation. */
    private final long operationInterval = Long.getLong("ru.operation.interval.ms", 250L);

    /** Minimum interval in milliseconds between server replacements in timer mode. */
    private final long upgradeInterval = Long.getLong("ru.upgrade.interval.ms", 2_000L);

    /** Timeout in milliseconds for one topology, workload check or remote call. */
    private final int timeout = Integer.getInteger("ru.topology.timeout.ms", 120_000);

    /** Waits for rebalance with the transfer kind chosen by Ignite. */
    RollingUpgradeConfig(Storage storage) {
        this(storage, true, RebalanceTransferMode.AUTO, false);
    }

    /** Resolves and validates the configuration before starting any processes. */
    RollingUpgradeConfig(Storage storage, boolean waitForRebalance, RebalanceTransferMode transfer, boolean h2) {
        this.storage = storage;
        this.h2 = h2;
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

    /** @return SQL engine shared by servers and clients of both versions. */
    String engineName() {
        return h2 ? IndexingQueryEngineConfiguration.ENGINE_NAME : CalciteQueryEngineConfiguration.ENGINE_NAME;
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

    /** Defaults to the previous minor line, using its branch snapshot until the first release is listed. */
    private static String resolveSourceVersion(String target) {
        String override = System.getProperty("ru.source.version");
        IgniteProductVersion targetVer = IgniteProductVersion.fromString(target);

        if (override != null && !override.isBlank()) {
            if (!compatible(IgniteProductVersion.fromString(override), targetVer)) {
                throw new IllegalArgumentException("Expected 2." + MIN_SOURCE_MINOR + ".0 <= X < Y within the same or adjacent "
                    + "Ignite 2 minor versions [ru.source.version=" + override + ", ru.target.version=" + target + ']');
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

        if (targetVer.major() == 2 && targetVer.minor() > MIN_SOURCE_MINOR)
            return "2." + (targetVer.minor() - 1) + ".0-SNAPSHOT";

        throw new IllegalArgumentException("No supported previous minor version for " + target
            + "; RU scenarios require ru.source.version >= 2." + MIN_SOURCE_MINOR + ".0 and a newer ru.target.version");
    }

    /** @return Whether these scenarios support the requested source and target versions. */
    private static boolean compatible(IgniteProductVersion src, IgniteProductVersion target) {
        return src.major() == 2 && target.major() == 2 && src.minor() >= MIN_SOURCE_MINOR
            && target.minor() - src.minor() <= 1 && src.compareToIgnoreTimestamp(target) < 0;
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

    /** Configures a remote node using only the settings it needs for this scenario. */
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

        /** Whether this node uses H2 instead of Calcite. */
        private final boolean h2;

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
            h2 = cfg.h2;
        }

        /** {@inheritDoc} */
        @Override public void apply(IgniteConfiguration cfg) {
            cfg.setConsistentId(consistentId(idx));
            cfg.setGridLogger(new JavaLogger());
            cfg.setClientMode(idx > SERVER_COUNT);
            cfg.setLocalHost("127.0.0.1");
            cfg.setUserAttributes(Map.of("ru.build.role", target ? "target" : "source"));
            cfg.setIncludeEventTypes(EVT_NODE_JOINED, EVT_NODE_LEFT, EVT_NODE_FAILED, EVT_CONSISTENCY_VIOLATION);

            QueryEngineConfiguration engine = h2 ? new IndexingQueryEngineConfiguration() : new CalciteQueryEngineConfiguration();

            cfg.setSqlConfiguration(new SqlConfiguration().setQueryEnginesConfiguration(engine.setDefault(true)));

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

            DataRegionConfiguration region = new DataRegionConfiguration().setInitialSize(REGION_SIZE).setMaxSize(REGION_SIZE)
                .setCheckpointPageBufferSize(64L << 20).setPersistenceEnabled(idx <= SERVER_COUNT && storage != Storage.IN_MEMORY);

            // Keep WAL enabled, but avoid preallocating hundreds of megabytes on every clean server start.
            DataStorageConfiguration storageCfg = new DataStorageConfiguration().setDefaultDataRegionConfiguration(region)
                .setWalSegments(4).setWalSegmentSize(16 << 20);

            if (storage == Storage.MIXED) {
                storageCfg.setDataRegionConfigurations(new DataRegionConfiguration()
                    .setName(IN_MEM_REGION).setInitialSize(REGION_SIZE).setMaxSize(REGION_SIZE));
            }

            cfg.setDataStorageConfiguration(storageCfg);
            cfg.setWorkDirectory(workDir);

            if (transfer != RebalanceTransferMode.AUTO) {
                boolean historical = transfer == RebalanceTransferMode.HISTORICAL;

                System.setProperty(IGNITE_PREFER_WAL_REBALANCE, Boolean.toString(historical));

                if (historical)
                    System.setProperty(IGNITE_PDS_WAL_REBALANCE_THRESHOLD, "0");
            }

            cfg.setCommunicationSpi(new TrafficSpi());

            // Override the auto-loaded provider that bypasses discovery validation in ordinary compatibility tests.
            cfg.setPluginProviders(new RealValidationPlugin());
        }
    }

    /**
     * Observes messages that the client API cannot report directly. All messages pass through unchanged.
     * <p>
     * A successful cache write alone does not prove that servers running different versions exchanged data.
     * Each server records the types of atomic updates and transaction prepares it receives from the other version.
     * After rebalance the test requires both directions. In timer mode it checks each primary and backup
     * pair used by targeted writes on the current topology.
     */
    static class TrafficSpi extends TcpCommunicationSpi {
        /** Distinct message classes, without retaining payloads. */
        private final Set<String> received = ConcurrentHashMap.newKeySet();

        /** Latest discovery version on which each remote primary replicated a workload write to this server. */
        private final Map<UUID, Long> lastWrite = new ConcurrentHashMap<>();

        /** Checks that a FULL_SYNC write reached the assigned backup on this topology. */
        static void checkWrite(RollingUpgradeNode ctx, UUID primary, UUID backup, long top) {
            IgniteEx node = ctx.node();

            Long receivedOn = node.compute(node.cluster().forNodeId(backup)).withNoFailover().withTimeout(ctx.operationTimeout())
                .call(() -> ((TrafficSpi)Ignition.localIgnite().configuration().getCommunicationSpi()).lastWrite.get(primary));

            Assert.assertEquals("Missing replication [primary=" + primary + ", backup=" + backup + ']', Long.valueOf(top), receivedOn);
        }

        /** @return Inter-version cache message types received by this server. */
        static Set<String> receivedMessages(RollingUpgradeNode ctx) {
            return new HashSet<>(((TrafficSpi)ctx.node().configuration().getCommunicationSpi()).received);
        }

        /** Records decoded requests before handing them to Ignite. */
        @Override protected void notifyListener(UUID sndId, Message msg, IgniteRunnable msgC) {
            if (msg instanceof GridIoMessage io && io.message() instanceof GridCacheMessage req && workloadWrite(req)) {
                ClusterNode snd = getSpiContext().node(sndId);

                if (snd != null && !snd.isClient() && snd.version().compareToIgnoreTimestamp(getSpiContext().localNode().version()) != 0) {
                    received.add(req.getClass().getSimpleName());
                    lastWrite.merge(sndId, req.topologyVersion().topologyVersion(), Math::max);
                }
            }

            super.notifyListener(sndId, msg, msgC);
        }

        /** @return Whether this request carries an atomic update or transactional writes for a workload cache. */
        private static boolean workloadWrite(Message msg) {
            if (msg instanceof GridDhtAtomicAbstractUpdateRequest req)
                return req.cacheId() == workloadCacheId(ATOMIC);

            return msg instanceof GridDhtTxPrepareRequest req && req.writes() != null
                && req.writes().stream().anyMatch(entry -> entry.cacheId() == workloadCacheId(TRANSACTIONAL));
        }
    }

    /** Lets Ignite create the real validation and rolling upgrade processors. */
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

        /** Rebuilds partitions from live peers. */
        FULL,

        /** Replays retained WAL history. */
        HISTORICAL
    }
}

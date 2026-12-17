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

import java.io.File;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.NodeConfiguration;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.RebalanceTransferMode;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeNode.NodeCall;
import org.apache.ignite.compatibility.testframework.junits.Dependency;
import org.apache.ignite.compatibility.testframework.junits.IgniteCompatibilityAbstractTest;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteProductVersion;
import org.apache.ignite.marshaller.Marshallers;
import org.apache.ignite.testframework.ListeningTestLogger;
import org.apache.ignite.testframework.junits.multijvm.IgniteProcessProxy;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.runners.Parameterized.Parameter;

import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.SERVER_COUNT;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.consistentId;
import static org.apache.ignite.internal.IgniteVersionUtils.VER_STR;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/** Multi-version rolling upgrade and rollback under the same configured user load. */
public abstract class AbstractRollingUpgradeTest extends IgniteCompatibilityAbstractTest {
    /** Stable client indices, following the server indices. */
    private static final int CLIENT_X = SERVER_COUNT + 1;

    /** Client joining after the upgrade is enabled. */
    private static final int CLIENT_Y = SERVER_COUNT + 2;

    /** Allow a persistent server to recover before joining. */
    private static final long NODE_START_TIMEOUT = 120_000L;

    /** Concurrent calls share the child JVM's output. */
    private static final Pattern RESPONSE = Pattern.compile("\\[Compatibility] RU (\\S+) (OK|ERROR) (.*)");

    /** Pending responses by request ID. */
    private final Map<String, CompletableFuture<String>> pending = new ConcurrentHashMap<>();

    /** First version using the current finalization API and split core layout. */
    private static final IgniteProductVersion VER_2_19 = IgniteProductVersion.fromString("2.19.0");

    /** Live child processes, changed only on the scenario thread. */
    private final Map<Integer, IgniteProcessProxy> nodes = new LinkedHashMap<>();

    /** Expected build roles by index, even for two builds of the same product version. */
    private final Set<Integer> toUpgrade = new HashSet<>();

    /** Keep the first unexpected error per client/operation, including errors followed by successful calls. */
    private final Map<String, Throwable> failures = new ConcurrentHashMap<>();

    /** Server storage layout supplied by parameterized scenarios. */
    @Parameter
    public Storage storage;

    /** Test configuration resolved at invocation, not during suite discovery. */
    private RollingUpgradeConfig cfg;

    /** Selected by the concrete test; the same order is used by every versioned JVM. */
    private Workload[] workloads;

    /** Optional check run once per topology on an idle server. */
    private Workload clusterCheck;

    /** Persistent server directories reused across replacements. */
    private Path workDir;

    /** Build role for the synchronous compatibility framework startup callback. */
    private boolean launchingTarget;

    /**
     * Run a rolling upgrade or rollback and verify the workloads at each step.
     *
     * @param cfg Source and target versions, storage, replacement timing and rebalance mode.
     * @param rollback {@code true} to roll back after upgrading at least half the servers, {@code false} to complete the upgrade.
     * @param check Cluster-wide check to run on one server at each step of an idle scenario, or {@code null} for client workloads.
     * @param workloads Operations to run on each active client node. Omit for idle scenarios.
     */
    void runScenario(RollingUpgradeConfig cfg, boolean rollback, @Nullable Workload check, Workload... workloads) throws Exception {
        this.cfg = cfg;
        this.workloads = workloads;
        clusterCheck = check;

        if (cfg.storage() != Storage.IN_MEMORY)
            workDir = Files.createTempDirectory("ignite-ru-scenario-");

        for (int i = 1; i <= SERVER_COUNT; i++)
            startNode(i, false);

        if (cfg.storage() != Storage.IN_MEMORY)
            remoteCall(nodes.get(1), (NodeAction)RollingUpgradeNode::activate);

        startNode(CLIENT_X, false);

        awaitTopology();

        if (cfg.transfer() != RebalanceTransferMode.AUTO)
            remoteCall(nodes.get(CLIENT_X), (NodeAction)RollingUpgradeNode::seedCache);

        remoteCall(nodes.get(CLIENT_X), (NodeAction)RollingUpgradeNode::prepareWorkloads);

        try (ClientLoad cliLoadX = new ClientLoad(CLIENT_X); ClientLoad cliLoadY = new ClientLoad(CLIENT_Y)) {
            cliLoadX.start();

            waitForWorkloads(cliLoadX);

            enableUpgrade();

            startNode(CLIENT_Y, true);

            cliLoadY.start();

            waitForWorkloads(cliLoadX, cliLoadY);

            // Roll back once at least half the servers have switched builds.
            int changeSrvCnt = rollback ? (SERVER_COUNT + 1) / 2 : SERVER_COUNT;

            for (int i = 1; i <= changeSrvCnt; i++)
                replaceServer(i, true, cliLoadX, cliLoadY);

            if (rollback) {
                for (int i = 1; i <= changeSrvCnt; i++)
                    replaceServer(i, false, cliLoadX, cliLoadY);
            }

            // Interval-based replacements may overlap, but all servers must finish rebalancing before finalization.
            if (!cfg.waitForRebalance())
                waitForRebalance();

            ClientLoad leaving = rollback ? cliLoadY : cliLoadX;
            ClientLoad remaining = rollback ? cliLoadX : cliLoadY;

            leaving.close();

            stopNode(leaving.idx);

            waitForWorkloads(remaining);

            finishUpgrade();

            waitForWorkloads(remaining);
        }

        remoteCall(nodes.get(rollback ? CLIENT_X : CLIENT_Y), (NodeAction)RollingUpgradeNode::finishWorkloads);

        assertTrue("Unexpected workload failures: " + failures, failures.isEmpty());
    }

    /**
     * Start a server or client node.
     *
     * @param idx Node index. Indices 1 through {@code SERVER_COUNT} identify servers; higher indices identify clients.
     * @param toUpgrade {@code true} to start the node with the upgrade target build (Y), {@code false} to use the original build (X).
     */
    private void startNode(int idx, boolean toUpgrade) throws Exception {
        String dir = workDir != null && idx <= SERVER_COUNT ? workDir.resolve(consistentId(idx)).toString() : null;
        NodeConfiguration nodeCfg = new NodeConfiguration(cfg, idx, toUpgrade, dir, nodes.isEmpty());

        launchingTarget = toUpgrade;

        try {
            String ver = toUpgrade ? cfg.target() : cfg.source();

            RollingUpgradeNode ctx = new RollingUpgradeNode(workloads, clusterCheck, toUpgrade);
            IgniteProcessProxy node = (IgniteProcessProxy)startGrid(idx, ver, nodeCfg, ctx);

            ((ListeningTestLogger)node.log()).registerListener(this::onResponse);

            nodes.put(idx, node);

            if (toUpgrade)
                this.toUpgrade.add(idx);
        }
        finally {
            launchingTarget = false;
        }
    }

    /** Run a compatibility probe in an isolated JVM and stop it before starting the other build. */
    String runIsolated(RollingUpgradeConfig cfg, boolean target, boolean upgrade, NodeCall op) throws Exception {
        this.cfg = cfg;
        workloads = new Workload[0];

        if (cfg.storage() != Storage.IN_MEMORY && workDir == null)
            workDir = Files.createTempDirectory("ignite-compatibility-");

        startNode(1, target);

        IgniteProcessProxy node = nodes.get(1);

        try {
            if (cfg.storage() != Storage.IN_MEMORY) {
                remoteCall(node, (NodeAction)ctx -> {
                    if (!ctx.node().context().maintenanceRegistry().isMaintenanceMode())
                        ctx.activate();
                });
            }

            if (upgrade) {
                remoteCall(node, (NodeAction)RollingUpgradeNode::enableUpgrade);
                assertEquals("true", remoteCall(node, RollingUpgradeNode::upgradeEnabled));
            }

            return remoteCall(node, op);
        }
        finally {
            stopNode(1);
        }
    }

    /** Run on one side of a two-server mixed cluster with both builds available to compute jobs. */
    String runOnMixedCluster(boolean target, NodeCall op) throws Exception {
        cfg = new RollingUpgradeConfig(Storage.IN_MEMORY);
        workloads = new Workload[0];

        startNode(1, false);
        remoteCall(nodes.get(1), (NodeAction)RollingUpgradeNode::enableUpgrade);
        startNode(2, true);
        awaitTopology();

        return remoteCall(nodes.get(target ? 2 : 1), op);
    }

    /** The base test supports only bulk remote shutdown. Stop one JVM and keep the join anchor live. */
    private void stopNode(int idx) throws Exception {
        IgniteProcessProxy node = nodes.get(idx);

        remoteCall(node, RollingUpgradeNode.STOP);

        Process proc = node.getProcess().getProcess();

        if (!proc.waitFor(1, TimeUnit.MINUTES))
            throw new IllegalStateException("Timed out stopping " + node.name());

        assertEquals("Exit code for " + node.name(), 0, proc.exitValue());

        IgniteProcessProxy.kill(node.name());

        nodes.remove(idx);
        toUpgrade.remove(idx);

        if (rmJvmInstance == node)
            rmJvmInstance = nodes.isEmpty() ? null : nodes.values().iterator().next();
    }

    /**
     * Restarts node with other version. Verifies that workloads succeed while the server node is offline and again after
     * it rejoins the cluster.
     */
    private void replaceServer(int idx, boolean upgrade, ClientLoad cliLoadX, ClientLoad cliLoadY) throws Exception {
        // For historical rebalance, checkpoint all servers before stopping a node.
        if (cfg.transfer() == RebalanceTransferMode.HISTORICAL) {
            for (int i = 1; i <= SERVER_COUNT; i++)
                remoteCall(nodes.get(i), (NodeAction)RollingUpgradeNode::checkpoint);
        }

        stopNode(idx);

        waitForWorkloads(cliLoadX, cliLoadY);

        if (cfg.transfer() == RebalanceTransferMode.FULL)
            assertTrue("Could not clear stopped node storage", U.delete(workDir.resolve(consistentId(idx)).toFile()));
        else if (cfg.transfer() == RebalanceTransferMode.HISTORICAL)
            remoteCall(nodes.get(CLIENT_X), (NodeAction)RollingUpgradeNode::seedCache);

        startNode(idx, upgrade);

        if (cfg.waitForRebalance())
            waitForRebalance();
        else
            Thread.sleep(cfg.upgradeInterval());

        if (cfg.transfer() != RebalanceTransferMode.AUTO) {
            boolean historical = cfg.transfer() == RebalanceTransferMode.HISTORICAL;

            String observed = remoteCall(nodes.get(idx), ctx -> ctx.observedRebalance(historical));

            assertEquals(consistentId(idx) + ": " + cfg.transfer(), "true", observed);
        }

        waitForWorkloads(cliLoadX, cliLoadY);
    }

    /** Wait for all servers to finish partition exchange and rebalance on the current topology. */
    private void waitForRebalance() throws Exception {
        String top = awaitTopology();

        assertTrue("Rebalance did not finish on " + top, waitForCondition(() -> {
            for (int i = 1; i <= SERVER_COUNT; i++) {
                IgniteProcessProxy srv = nodes.get(i);

                if (!"true".equals(remoteCall(srv, RollingUpgradeNode::ready))
                    || !top.equals(remoteCall(srv, RollingUpgradeNode::generation)))
                    return false;
            }

            return true;
        }, cfg.timeout(), 200));
    }

    /**
     * Wait until every node sees the expected cluster members at the same topology version.
     *
     * @return Topology version reported by all nodes.
     */
    private String awaitTopology() throws Exception {
        Set<String> expected = new HashSet<>();

        nodes.forEach((idx, node) -> {
            boolean target = toUpgrade.contains(idx);

            IgniteProductVersion ver = IgniteProductVersion.fromString(target ? cfg.target() : cfg.source());

            String role = target ? "target" : "source";

            expected.add(RollingUpgradeNode.identity(node.getId(), consistentId(idx), idx > SERVER_COUNT, ver, role));
        });

        Set<String> vers = new HashSet<>();

        assertTrue("Topology did not converge: " + expected, waitForCondition(() -> {
            vers.clear();

            for (IgniteProcessProxy node : nodes.values())
                vers.add(remoteCall(node, ctx -> ctx.topologyVersion(expected)));

            return vers.size() == 1 && !vers.contains("changing");
        }, cfg.timeout(), 100));

        return vers.iterator().next();
    }

    /** Check that all workloads succeed on the current topology. */
    private void waitForWorkloads(ClientLoad... clients) throws Exception {
        String top = awaitTopology();

        for (ClientLoad client : clients)
            client.check(top);

        assertEquals("Topology changed during coverage checks", top, awaitTopology());

        if (clusterCheck != null)
            checkCluster();
    }

    /** Complete the matching call, ignoring unrelated log lines and late responses. */
    private void onResponse(String line) {
        Matcher m = RESPONSE.matcher(line);

        if (!m.find())
            return;

        CompletableFuture<String> fut = pending.get(m.group(1));

        if (fut == null)
            return;

        if ("OK".equals(m.group(2)))
            fut.complete(m.group(3));
        else
            fut.completeExceptionally(new IllegalStateException(m.group(3)));
    }

    /** The parent pipe carries only test callbacks. Concurrent calls share the node's output. */
    private String remoteCall(IgniteProcessProxy node, NodeCall op) {
        String id = UUID.randomUUID().toString();
        CompletableFuture<String> fut = new CompletableFuture<>();

        pending.put(id, fut);

        try {
            String line = "RU " + id + ' ' + Base64.getEncoder().encodeToString(Marshallers.jdk().marshal(op)) + '\n';
            OutputStream out = node.getProcess().getProcess().getOutputStream();

            synchronized (node) {
                out.write(line.getBytes(StandardCharsets.UTF_8));
                out.flush();
            }

            // For STOP the process exit code is the response.
            return op == RollingUpgradeNode.STOP ? null : fut.get(Math.min(cfg.timeout(), NODE_START_TIMEOUT), TimeUnit.MILLISECONDS);
        }
        catch (Exception e) {
            if (e instanceof InterruptedException)
                Thread.currentThread().interrupt();

            throw new IllegalStateException("Remote call failed [node=" + node.name() + ", id=" + id + ']', e);
        }
        finally {
            pending.remove(id);
        }
    }

    /** Run maintenance once the current topology is ready. */
    protected void checkCluster() throws Exception {
        String top = awaitTopology();
        List<Integer> servers = nodes.keySet().stream().filter(i -> i <= SERVER_COUNT).toList();

        // Management commands from Y cannot be deserialized on X. Use X while it is present.
        int idx = servers.stream().filter(i -> !toUpgrade.contains(i)).findFirst().orElse(servers.get(0));

        assertTrue("Cluster check did not complete", waitForCondition(() -> {
            for (int srv : servers) {
                if (!"true".equals(remoteCall(nodes.get(srv), RollingUpgradeNode::ready)))
                    return false;
            }

            String res = remoteCall(nodes.get(idx), RollingUpgradeNode::checkCluster);

            if ("interrupted".equals(res))
                return false;

            assertEquals(clusterCheck.getClass().getSimpleName(), "true", res);

            return true;
        }, cfg.timeout(), 100));

        assertEquals("Topology changed during maintenance", top, awaitTopology());
    }

    /** Restart a live server of the requested build without changing its version or deleting its data. */
    protected void restartServer(boolean target) throws Exception {
        for (int idx = 1; idx <= SERVER_COUNT; idx++) {
            if (!nodes.containsKey(idx) || toUpgrade.contains(idx) != target)
                continue;

            UUID prev = nodes.get(idx).getId();

            stopNode(idx);
            awaitTopology();
            startNode(idx, target);
            awaitTopology();

            assertFalse("Restarted node retained its discovery ID", prev.equals(nodes.get(idx).getId()));

            return;
        }
    }

    /** Enable RU through the API available on X. */
    private void enableUpgrade() throws Exception {
        if (IgniteProductVersion.fromString(cfg.source()).compareToIgnoreTimestamp(VER_2_19) < 0) {
            AbstractRollingUpgradeControlUtilityTest.enableLegacy(cfg, getProcessProxyJvmArgs(cfg.source()), getNodeJoinTimeout());

            return;
        }

        remoteCall(nodes.get(1), (NodeAction)RollingUpgradeNode::enableUpgrade);

        for (int i = 1; i <= SERVER_COUNT; i++)
            assertEquals("RU not enabled on " + consistentId(i), "true", remoteCall(nodes.get(i), RollingUpgradeNode::upgradeEnabled));
    }

    /** Finalize on the current coordinator and check that all servers left upgrade mode. */
    private void finishUpgrade() throws Exception {
        if (IgniteProductVersion.fromString(cfg.source()).compareToIgnoreTimestamp(VER_2_19) < 0) {
            AbstractRollingUpgradeControlUtilityTest.finishLegacy(cfg, getProcessProxyJvmArgs(cfg.source()), getNodeJoinTimeout());

            return;
        }

        int coordinator = 1;

        while (coordinator <= SERVER_COUNT && !"true".equals(remoteCall(nodes.get(coordinator), RollingUpgradeNode::coordinator)))
            coordinator++;

        assertTrue("No coordinator found", coordinator <= SERVER_COUNT);

        remoteCall(nodes.get(coordinator), (NodeAction)RollingUpgradeNode::finalizeUpgrade);

        for (int i = 1; i <= SERVER_COUNT; i++) {
            assertEquals("RU remains enabled on " + consistentId(i), "false", remoteCall(nodes.get(i), RollingUpgradeNode::upgradeEnabled));
            assertEquals("Wrong active features on " + consistentId(i), "true", remoteCall(nodes.get(i), RollingUpgradeNode::finalized));
        }
    }

    /** {@inheritDoc} */
    @Override protected @NotNull Collection<Dependency> getDependencies(String ver) {
        Collection<Dependency> deps = super.getDependencies(ver);

        deps.add(new Dependency("indexing", "ignite-indexing", false));
        deps.add(new Dependency("calcite", "ignite-calcite", false));

        boolean split = IgniteProductVersion.fromString(ver).compareToIgnoreTimestamp(VER_2_19) >= 0;

        if (!launchingTarget && System.getProperty("ru.source.modular") != null)
            split = Boolean.getBoolean("ru.source.modular");

        if (split) {
            deps.add(new Dependency("commons", "ignite-commons", false));
            deps.add(new Dependency("binary/api", "ignite-binary-api", false));
            deps.add(new Dependency("binary/impl", "ignite-binary-impl", false));
            deps.add(new Dependency("unsafe", "ignite-grid-unsafe", false));
            deps.add(new Dependency("thin-client/api", "ignite-thin-client-api", false));
            deps.add(new Dependency("thin-client/impl", "ignite-thin-client-impl", false));
            deps.add(new Dependency("nio", "ignite-nio", false));
        }

        return deps;
    }

    /** Keep normal Maven resolution for releases and allow separate local source/target builds. */
    @Override protected String getProcessClasspath(String ver) throws Exception {
        String targetCp = launchingTarget ? System.getProperty("ru.target.classpath", "") : "";
        Map<String, String> overrides = new LinkedHashMap<>();

        if (!launchingTarget) {
            for (String module : List.of("core", "indexing", "calcite", "control-utility")) {
                String path = System.getProperty("ru.source." + module + ".jar");

                if (path != null)
                    overrides.put("ignite-" + module, path);
            }
        }

        String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));

        if (targetCp.isBlank() && overrides.isEmpty())
            return VER_STR.equals(ver) ? cp : super.getProcessClasspath(ver);

        Collection<Dependency> deps = getDependencies(ver);
        Set<String> excluded = getExcluded(ver, deps);
        List<String> paths = new ArrayList<>();

        if (!targetCp.isBlank()) {
            for (String path : targetCp.split(Pattern.quote(File.pathSeparator))) {
                if (!new File(path).exists())
                    throw new IllegalArgumentException("Target classpath entry does not exist: " + path);

                paths.add(path);
            }

            paths.add(new File(IgniteProcessProxy.class.getProtectionDomain().getCodeSource().getLocation().toURI()).getPath());
        }

        paths.addAll(inheritedClasspath(excluded));

        if (targetCp.isBlank()) {
            for (Dependency dep : deps) {
                String path = dep.classifier() == null ? overrides.get(dep.artifactId()) : null;

                if (path != null && !new File(path).isFile())
                    throw new IllegalArgumentException("Missing source artifact: " + path);

                paths.add(path == null ? dependencyPath(ver, dep) : path);
            }
        }

        return String.join(File.pathSeparator, paths);
    }

    /** {@inheritDoc} */
    @Override protected long getNodeJoinTimeout() {
        return NODE_START_TIMEOUT;
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        try {
            for (int idx = CLIENT_Y; idx > 0; idx--) {
                if (nodes.containsKey(idx))
                    stopNode(idx);
            }
        }
        finally {
            try {
                stopAllGrids();
            }
            finally {
                if (workDir != null)
                    U.delete(workDir.toFile());

                super.afterTest();
            }
        }
    }

    /** A callback whose successful completion needs no result. */
    @FunctionalInterface
    private interface NodeAction extends NodeCall {
        /** Execute on the remote node. */
        void run(RollingUpgradeNode ctx) throws Exception;

        /** {@inheritDoc} */
        @Override default Object apply(RollingUpgradeNode ctx) throws Exception {
            run(ctx);

            return true;
        }
    }

    /** Manages the user workloads of a single client during rolling upgrade or rollback. */
    private class ClientLoad implements AutoCloseable {
        /** Index of the client node running the workloads. */
        private final int idx;

        /** Periodic operations, initialized before starting the scheduler. */
        private final Map<String, Integer> operations = new LinkedHashMap<>();

        /** Last successful discovery snapshot for each operation. */
        private final Map<String, String> successes = new ConcurrentHashMap<>();

        /** Maximum observed gap between submissions of each operation. */
        private final Map<String, Long> maxGaps = new ConcurrentHashMap<>();

        /** Last submission time per operation, used to distinguish timer settings from actual pacing. */
        private final Map<String, Long> lastStarts = new ConcurrentHashMap<>();

        /** Background operations for this client. */
        private ScheduledExecutorService workers;

        /** Active client JVM; never looked up in the mutable process map by worker threads. */
        private IgniteProcessProxy node;

        /** @param idx Client index. */
        private ClientLoad(int idx) {
            this.idx = idx;
        }

        /** Register subscriptions once and start periodic operations. */
        private void start() {
            if (workloads.length == 0)
                return;

            node = nodes.get(idx);

            remoteCall(node, (NodeAction)RollingUpgradeNode::startWorkloads);

            for (int i = 0; i < workloads.length; i++) {
                Workload workload = workloads[i];

                if (workload instanceof Workload.Periodic)
                    operations.put(workload.getClass().getSimpleName() + ':' + i, i);
            }

            if (operations.isEmpty())
                return;

            workers = Executors.newScheduledThreadPool(operations.size(), r -> new Thread(r, consistentId(idx) + "-load"));

            operations.forEach((cmd, op) -> workers.scheduleAtFixedRate(
                () -> execute(cmd, op), 0, cfg.operationInterval(), TimeUnit.MILLISECONDS));
        }

        /** Collect diagnostics without allowing later successes to clear unexpected failures. */
        private void execute(String cmd, int op) {
            long now = System.nanoTime();
            Long prev = lastStarts.put(cmd, now);

            if (prev != null)
                maxGaps.merge(cmd, TimeUnit.NANOSECONDS.toMillis(now - prev), Math::max);

            try {
                String top = remoteCall(node, ctx -> ctx.attempt(op));

                if (!"interrupted".equals(top))
                    successes.put(cmd, top);
            }
            catch (Throwable e) {
                String key = consistentId(idx) + ':' + cmd;

                if (failures.putIfAbsent(key, e) == null)
                    log.error("Workload failed [operation=" + key + ']', e);
            }
        }

        /** Run client checks and wait for every periodic operation to succeed on this topology. */
        private void check(String top) throws Exception {
            if (node == null)
                return;

            successes.clear();

            for (int i = 0; i < workloads.length; i++) {
                int workloadIdx = i;

                remoteCall(node, (NodeAction)ctx -> ctx.checkWorkload(workloadIdx));
            }

            boolean covered = waitForCondition(
                () -> operations.keySet().stream().allMatch(cmd -> top.equals(successes.get(cmd))), cfg.timeout());

            if (!covered) {
                Set<String> missing = new HashSet<>(operations.keySet());

                missing.removeIf(cmd -> top.equals(successes.get(cmd)));

                fail("Missing successful operations [client=" + consistentId(idx) + ", missing=" + missing + ", topology=" + top
                    + ", failures=" + failures + ']');
            }
        }

        /** Drain in-flight requests before the client leaves or its service is cancelled. */
        @Override public void close() throws InterruptedException {
            if (node == null)
                return;

            try {
                if (workers != null) {
                    workers.shutdown();

                    try {
                        assertTrue("Could not drain " + consistentId(idx), workers.awaitTermination(cfg.timeout(), TimeUnit.MILLISECONDS));
                    }
                    finally {
                        workers.shutdownNow();
                        workers = null;
                        log.info("Periodic workload intervals [client=" + consistentId(idx) + ", intervalMs=" + cfg.operationInterval()
                            + ", maxGapMs=" + maxGaps + ']');
                    }
                }
            }
            finally {
                node = null;

                remoteCall(nodes.get(idx), (NodeAction)RollingUpgradeNode::stopWorkloads);
            }
        }
    }
}

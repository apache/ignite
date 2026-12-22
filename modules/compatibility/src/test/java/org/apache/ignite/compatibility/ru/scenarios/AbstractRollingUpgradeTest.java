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
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiConsumer;
import java.util.regex.Pattern;
import org.apache.commons.io.IOUtils;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.NodeConfiguration;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.RebalanceTransferMode;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.TrafficSpi;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeNode.NodeIdentity;
import org.apache.ignite.compatibility.testframework.junits.Dependency;
import org.apache.ignite.compatibility.testframework.junits.IgniteCompatibilityAbstractTest;
import org.apache.ignite.compatibility.testframework.util.MavenUtils;
import org.apache.ignite.internal.IgniteComponentType;
import org.apache.ignite.internal.util.lang.IgniteThrowableConsumer;
import org.apache.ignite.internal.util.lang.IgniteThrowableFunction;
import org.apache.ignite.internal.util.typedef.T2;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteProductVersion;
import org.apache.ignite.testframework.junits.multijvm.IgniteProcessProxy;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.model.MultipleFailureException;

import static org.apache.ignite.IgniteSystemProperties.IGNITE_ATOMIC_DEFERRED_ACK_TIMEOUT;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.PORT_OFFSET;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.SERVER_COUNT;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.consistentId;
import static org.apache.ignite.configuration.IgniteConfiguration.AVAILABLE_PROC_CNT;
import static org.apache.ignite.internal.IgniteVersionUtils.VER_STR;
import static org.apache.ignite.testframework.GridTestUtils.makeCallable;
import static org.apache.ignite.testframework.GridTestUtils.runMultiThreaded;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/** Base class for rolling upgrade and rollback integration tests. */
public abstract class AbstractRollingUpgradeTest extends IgniteCompatibilityAbstractTest {
    /** Index of the client that joins before RU starts. */
    private static final int CLIENT_X = SERVER_COUNT + 1;

    /** Index of the client that joins after RU starts. */
    private static final int CLIENT_Y = SERVER_COUNT + 2;

    /** Minimum processor count each node JVM uses to size its thread pools. */
    private static final int MIN_PROC_CNT_PER_NODE = 4;

    /** Processors left out of the node pool size calculation for other applications. */
    private static final int RESERVED_PROC_CNT = 4;

    /** Timeout in milliseconds for flushing atomic update acknowledgements before they delay partition exchanges. */
    private static final int ATOMIC_ACK_TIMEOUT_MS = 10;

    /** Index of the socket reserved for the scenario thread in each node's connection list. */
    private static final int CTRL = 0;

    /** Connections for parallel calls to each remote node. */
    private final Map<UUID, List<Socket>> channels = new ConcurrentHashMap<>();

    /** Runtime libraries resolved once per version and scenario. */
    private final Map<String, String> runtimes = new LinkedHashMap<>();

    /** Remote node processes by node index. */
    private final Map<Integer, IgniteProcessProxy> nodes = new LinkedHashMap<>();

    /** Indices of nodes running Ignite ver. Y, the upgrade target. */
    private final Set<Integer> toUpgrade = new HashSet<>();

    /** Unexpected failures from both clients, including failures during shutdown. */
    private final ConcurrentLinkedQueue<Throwable> failures = new ConcurrentLinkedQueue<>();

    /**
     * Completes when a background operation fails on either client so the test stops waiting for successful operations.
     * The exceptions are stored in {@link #failures}.
     */
    private final CompletableFuture<Void> failed = new CompletableFuture<>();

    /** Records which client operations have succeeded on the topology currently being checked. */
    private volatile BiConsumer<String, Long> onSuccess;

    /** IDs of active background operations on both clients. Access is synchronized on {@link #activity}. */
    private final Set<String> running = new HashSet<>();

    /** First time in nanoseconds each operation was active during the current server stop or join, keyed by operation ID. */
    private final Map<String, Long> activity = new LinkedHashMap<>();

    /** The test configuration. */
    private RollingUpgradeConfig cfg;

    /** Client operations that run in parallel with RU/RD. */
    private Workload[] workloads;

    /** Optional check run once per topology on an idle server. */
    private Workload clusterCheck;

    /** Temporary directory for this scenario, with a separate working directory for each node. */
    private Path workDir;

    /** Expected value of the keys updated while a server is offline. */
    private int walGeneration;

    /** Server storage type. */
    @Parameter
    public Storage storage;

    /**
     * Runs a rolling upgrade or rollback and verifies the workloads at each step.
     * The Ignite ver. X client starts before RU, the Ignite ver. Y client after RU is enabled.
     * Both stay active while servers are replaced.
     * The departing client stops before finalization. The remaining client runs through finalization.
     *
     * @param cfg Scenario configuration.
     * @param rollback Whether to roll back.
     * @param chk Optional cluster check at each step.
     * @param workloads Workloads for each active client.
     */
    protected void runScenario(RollingUpgradeConfig cfg, boolean rollback, @Nullable Workload chk, Workload... workloads) throws Exception {
        this.cfg = cfg;
        this.workloads = workloads;
        clusterCheck = chk;

        if (log.isInfoEnabled())
            log.info("Rolling upgrade scenario [X=" + cfg.source() + ", Y=" + cfg.target() + ", rollback=" + rollback + ']');

        // In-memory servers also need separate directories for dumps and marshaller metadata.
        workDir = Files.createTempDirectory("ignite-ru-scenario-");

        for (int i = 1; i <= SERVER_COUNT; i++)
            startNode(i, false);

        if (cfg.storage() != Storage.IN_MEMORY)
            remoteRun(nodes.get(1), ctx -> ctx.node().cluster().state(ClusterState.ACTIVE));

        startNode(CLIENT_X, false);

        awaitTopology();

        remoteRun(nodes.get(CLIENT_X), RollingUpgradeNode::prepareWorkloads);

        // Resource cleanup also reports worker failures when a local JUnit assertion aborts the scenario.
        try (AutoCloseable report = this::checkFailures) {
            runUpgrade(rollback);

            remoteRun(nodes.get(rollback ? CLIENT_X : CLIENT_Y), RollingUpgradeNode::finishWorkloads);
        }
    }

    /** Reports each background failure once, preserving its cause. */
    private void checkFailures() throws Exception {
        List<Throwable> errs = new ArrayList<>();

        for (Throwable err; (err = failures.poll()) != null; )
            errs.add(err);

        MultipleFailureException.assertEmpty(errs);
    }

    /** Replaces the servers under load and finalizes the selected version. */
    private void runUpgrade(boolean rollback) throws Exception {
        try (ClientLoad cliLoadX = new ClientLoad(CLIENT_X); ClientLoad cliLoadY = new ClientLoad(CLIENT_Y)) {
            cliLoadX.start();

            waitForWorkloads(0, cliLoadX);

            enableUpgrade();

            startNode(CLIENT_Y, true);

            cliLoadY.start();

            waitForWorkloads(0, cliLoadX, cliLoadY);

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
                awaitExchange(awaitTopology(), true);

            ClientLoad leaving = rollback ? cliLoadY : cliLoadX;
            ClientLoad remaining = rollback ? cliLoadX : cliLoadY;

            leaving.close();

            stopNode(leaving.idx);

            waitForWorkloads(0, remaining);

            finishUpgrade();

            // Finalization changes the active version without changing membership.
            awaitPeriodicOperations(awaitTopology(), System.nanoTime(), remaining);

            if (clusterCheck == null)
                remoteRun(remaining.node, CacheWorkloads::checkData);
        }
    }

    /**
     * Starts a server or client node.
     *
     * @param idx Node index.
     * @param toUpgrade Whether to use Ignite ver. Y instead of Ignite ver. X.
     */
    private void startNode(int idx, boolean toUpgrade) throws Exception {
        String dir = workDir.resolve(consistentId(idx)).toString();

        NodeConfiguration nodeCfg = new NodeConfiguration(cfg, idx, toUpgrade, dir, nodes.isEmpty());

        String ver = toUpgrade ? cfg.target() : cfg.source();

        try (ServerSocket listener = new ServerSocket(0, 0, InetAddress.getLoopbackAddress())) {
            Workload[] clientWorkloads = idx > SERVER_COUNT ? workloads : new Workload[0];

            RollingUpgradeNode ctx = new RollingUpgradeNode(clientWorkloads, clusterCheck, toUpgrade, listener.getLocalPort(), cfg);

            IgniteProcessProxy node = (IgniteProcessProxy)startGrid(idx, ver, nodeCfg, ctx);

            List<Socket> sockets = new ArrayList<>();

            channels.put(node.getId(), sockets);

            listener.setSoTimeout(cfg.timeout());

            ctx.acceptConnections(listener, sockets);

            nodes.put(idx, node);

            if (cfg.sqlEnabled() && clusterCheck == null)
                assertEquals(consistentId(idx), cfg.engineName(), remoteCall(node, CTRL, QueryWorkloads::sqlEngine));
        }

        if (toUpgrade)
            this.toUpgrade.add(idx);
    }

    /** Stops the remote node at the given index. */
    private void stopNode(int idx) throws Exception {
        IgniteProcessProxy node = nodes.get(idx);

        remoteCall(node, CTRL, RollingUpgradeNode.STOP);

        Process proc = node.getProcess().getProcess();

        if (!proc.waitFor(cfg.timeout(), TimeUnit.MILLISECONDS))
            throw new IllegalStateException("Timed out stopping " + node.name());

        assertEquals("Exit code for " + node.name(), 0, proc.exitValue());

        channels.remove(node.getId()).forEach(IOUtils::closeQuietly);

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
                remoteRun(nodes.get(i), CacheWorkloads::checkpoint);
        }

        UUID leaving = nodes.get(idx).getId();

        cliLoadX.departingServer(leaving);
        cliLoadY.departingServer(leaving);

        long stopStart = beginTransition();

        stopNode(idx);

        checkActivity(stopStart, System.nanoTime(), cliLoadX, cliLoadY);

        waitForWorkloads(0, cliLoadX, cliLoadY);

        // The first upgraded server may initially own only backups. Check both directions after the next departure.
        if (cfg.waitForRebalance() && upgrade && idx == 2 && !cliLoadX.operations.isEmpty())
            checkInterVersionTraffic();

        cliLoadX.departingServer(null);
        cliLoadY.departingServer(null);

        int gen = cfg.transfer() == RebalanceTransferMode.HISTORICAL ? ++walGeneration : 0;

        if (cfg.transfer() == RebalanceTransferMode.FULL)
            assertTrue("Could not clear stopped node storage", U.delete(workDir.resolve(consistentId(idx)).toFile()));
        else if (cfg.transfer() == RebalanceTransferMode.HISTORICAL)
            remoteRun(nodes.get(CLIENT_X), ctx -> CacheWorkloads.updateWalData(ctx, gen));

        long joinStart = beginTransition();

        startNode(idx, upgrade);

        checkActivity(joinStart, System.nanoTime(), cliLoadX, cliLoadY);

        if (cfg.transfer() != RebalanceTransferMode.AUTO) {
            // Cache creation in subsequent checks may replace the last rebalance metrics.
            awaitExchange(awaitTopology(), true);

            long full = remoteCall(nodes.get(idx), CTRL, ctx -> CacheWorkloads.receivedKeys(ctx, false));
            long hist = remoteCall(nodes.get(idx), CTRL, ctx -> CacheWorkloads.receivedKeys(ctx, true));

            // New partitions may need a full transfer alongside historical ones. A complete fallback is not historical.
            boolean valid = cfg.transfer() == RebalanceTransferMode.HISTORICAL ? hist > 0 : full > 0 && hist == 0;

            if (log.isInfoEnabled() || !valid) {
                String desc = "Rebalance [server=" + consistentId(idx) + ", expected=" + cfg.transfer()
                    + ", full=" + full + ", hist=" + hist + ']';

                if (valid)
                    log.info(desc);
                else
                    fail(desc);
            }

            if (cfg.transfer() == RebalanceTransferMode.HISTORICAL)
                remoteRun(nodes.get(idx), ctx -> CacheWorkloads.checkWalData(ctx, gen));
        }

        waitForWorkloads(cfg.waitForRebalance() ? 0 : cfg.upgradeInterval(), cliLoadX, cliLoadY);
    }

    /**
     * Starts tracking background operations on both clients before a server stops or joins.
     * Clears the previous records and marks operations already running as active from the start of this transition.
     *
     * @return Start time from {@link System#nanoTime()} used by {@link #checkActivity} to check workload coverage.
     */
    private long beginTransition() {
        synchronized (activity) {
            activity.clear();

            long start = System.nanoTime();

            for (String key : running)
                activity.put(key, start);

            return start;
        }
    }

    /**
     * Checks that every periodic operation on each client ran during the server stop or join.
     * Skips this check if the transition took less than one scheduling interval.
     *
     * @param start Transition start time in nanoseconds.
     * @param end Transition end time in nanoseconds.
     * @param clients Clients running the workloads.
     */
    private void checkActivity(long start, long end, ClientLoad... clients) {
        if (end - start < TimeUnit.MILLISECONDS.toNanos(cfg.operationInterval()))
            return;

        synchronized (activity) {
            for (ClientLoad client : clients) {
                for (String op : client.operations.keySet()) {
                    String key = consistentId(client.idx) + ':' + op;
                    Long first = activity.get(key);

                    assertTrue("No operation during transition: " + key, first != null && first >= start && first <= end);
                }
            }
        }
    }

    /** Checks that servers X and Y received replicated writes from each other while the second server is offline. */
    private void checkInterVersionTraffic() {
        Set<String> receivedOnX = remoteCall(nodes.get(SERVER_COUNT), CTRL, TrafficSpi::receivedMessages);
        Set<String> receivedOnY = remoteCall(nodes.get(1), CTRL, TrafficSpi::receivedMessages);

        if (log.isInfoEnabled())
            log.info("Inter-version cache messages [X to Y=" + receivedOnY + ", Y to X=" + receivedOnX + ']');

        assertFalse("No cache traffic from Ignite ver. X to Ignite ver. Y", receivedOnY.isEmpty());
        assertFalse("No cache traffic from Ignite ver. Y to Ignite ver. X", receivedOnX.isEmpty());
    }

    /** Waits for all live servers to agree on affinity and optionally for rebalance to finish. */
    private void awaitExchange(long top, boolean rebalance) throws Exception {
        assertTrue("Servers not ready on topology " + top, waitForCondition(() -> {
            for (Map.Entry<Integer, IgniteProcessProxy> entry : nodes.entrySet()) {
                if (entry.getKey() <= SERVER_COUNT && !remoteCall(entry.getValue(), CTRL, ctx -> ctx.ready(top, rebalance)))
                    return false;
            }

            return true;
        }, cfg.timeout(), 200));
    }

    /**
     * Waits until every node sees the expected cluster members at the same topology version.
     *
     * @return Topology version reported by all nodes.
     */
    private long awaitTopology() throws Exception {
        Set<NodeIdentity> expected = new HashSet<>();

        nodes.forEach((idx, node) -> {
            boolean target = toUpgrade.contains(idx);

            IgniteProductVersion ver = IgniteProductVersion.fromString(target ? cfg.target() : cfg.source());

            String role = target ? "target" : "source";

            expected.add(new NodeIdentity(node.getId(), consistentId(idx), idx > SERVER_COUNT, ver.major(), ver.minor(),
                ver.maintenance(), role));
        });

        Set<Long> vers = new HashSet<>();

        assertTrue("Topology did not converge: " + expected, waitForCondition(() -> {
            vers.clear();

            for (IgniteProcessProxy node : nodes.values())
                vers.add(remoteCall(node, CTRL, ctx -> ctx.topologyVersion(expected)));

            return vers.size() == 1 && !vers.contains(null);
        }, cfg.timeout(), 100));

        return vers.iterator().next();
    }

    /**
     * Verifies the current topology and waits for each workload to succeed before the next change.
     *
     * @param minDuration Minimum time in milliseconds on this topology, including the checks.
     * @param clients Active clients running the workloads.
     */
    private void waitForWorkloads(long minDuration, ClientLoad... clients) throws Exception {
        long notBefore = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(minDuration);

        long top = awaitTopology();

        awaitExchange(top, cfg.waitForRebalance());

        if (clusterCheck == null)
            remoteRun(clients[0].node, CacheWorkloads::checkData);

        // DDL triggers a cluster-wide exchange that can invalidate the other client's strict Calcite query.
        if (clusterCheck == null && clients.length > 1 && !cfg.sqlEnabled()) {
            List<Callable<?>> checks = new ArrayList<>();

            for (ClientLoad client : clients)
                checks.add(makeCallable(client::check, null));

            runMultiThreaded(checks, "ru-client-check");
        }
        else {
            for (ClientLoad client : clients)
                client.check();
        }

        awaitPeriodicOperations(top, notBefore, clients);

        assertEquals("Topology changed during coverage checks", top, awaitTopology());

        if (clusterCheck != null)
            checkCluster();
    }

    /** Waits until each active client successfully runs each of its periodic operations at least once on the current topology. */
    private void awaitPeriodicOperations(long top, long notBefore, ClientLoad... clients) throws Exception {
        Set<String> missing = ConcurrentHashMap.newKeySet();

        for (ClientLoad client : clients) {
            for (String cmd : client.operations.keySet())
                missing.add(consistentId(client.idx) + ':' + cmd);
        }

        if (missing.isEmpty())
            return;

        CompletableFuture<Void> done = new CompletableFuture<>();

        onSuccess = (key, ver) -> {
            if (ver == top && System.nanoTime() - notBefore >= 0 && missing.remove(key) && missing.isEmpty())
                done.complete(null);
        };

        try {
            CompletableFuture.anyOf(done, failed).get(cfg.timeout(), TimeUnit.MILLISECONDS);

            checkFailures();
        }
        catch (TimeoutException e) {
            throw new IllegalStateException("Missing successful operations [missing=" + missing + ", topology=" + top + ']', e);
        }
        finally {
            onSuccess = null;
        }
    }

    /** Executes a command on the scenario thread's channel and propagates any remote failure. */
    private void remoteRun(IgniteProcessProxy node, IgniteThrowableConsumer<RollingUpgradeNode> action) {
        remoteCall(node, CTRL, ctx -> {
            action.accept(ctx);

            return null;
        });
    }

    /** Executes a callback on the remote node and returns its result. */
    private <T> T remoteCall(IgniteProcessProxy node, int channel, IgniteThrowableFunction<RollingUpgradeNode, T> op) {
        Socket sock = channels.get(node.getId()).get(channel);

        T2<T, Throwable> res;

        try {
            res = RollingUpgradeNode.call(sock, op);
        }
        catch (Exception e) {
            // Never let a late response satisfy the next call after a timeout.
            IOUtils.closeQuietly(sock);

            throw new IllegalStateException("RU channel failed [node=" + node.name() + ", channel=" + channel + ']', e);
        }

        if (res.get2() != null)
            throw new IllegalStateException("Remote call failed [node=" + node.name() + ", channel=" + channel + ']', res.get2());

        return res.get1();
    }

    /** Runs maintenance once the current topology is ready. */
    protected void checkCluster() throws Exception {
        long top = awaitTopology();

        List<Integer> srvs = nodes.keySet().stream().filter(i -> i <= SERVER_COUNT).toList();

        // Prefer Ignite ver. X while present: it may not recognize management commands from Ignite ver. Y.
        int idx = srvs.stream().filter(i -> !toUpgrade.contains(i)).findFirst().orElse(srvs.get(0));

        remoteRun(nodes.get(idx), RollingUpgradeNode::checkWorkloads);

        assertEquals("Topology changed during maintenance", top, awaitTopology());
    }

    /** Restarts a live server of the requested build without changing its version or deleting its data. */
    protected void restartServer(boolean target) throws Exception {
        for (int idx = 1; idx <= SERVER_COUNT; idx++) {
            if (!nodes.containsKey(idx) || toUpgrade.contains(idx) != target)
                continue;

            UUID prev = nodes.get(idx).getId();

            stopNode(idx);

            startNode(idx, target);

            awaitExchange(awaitTopology(), true);

            assertFalse("Restarted node retained its discovery ID", prev.equals(nodes.get(idx).getId()));

            return;
        }
    }

    /** Enables RU through the Ignite ver. X API. */
    private void enableUpgrade() {
        remoteRun(nodes.get(1), ctx -> ctx.node().context().rollingUpgrade().enableVersionUpgrade());

        for (int i = 1; i <= SERVER_COUNT; i++)
            assertTrue("RU not enabled on " + consistentId(i), remoteCall(nodes.get(i), CTRL, RollingUpgradeNode::upgradeEnabled));
    }

    /** Finalizes RU on the current coordinator and checks that all servers left upgrade mode. */
    private void finishUpgrade() {
        int crd = 1;

        while (crd <= SERVER_COUNT && !remoteCall(nodes.get(crd), CTRL, ctx -> U.isLocalNodeCoordinator(ctx.node().context().discovery())))
            crd++;

        assertTrue("No coordinator found", crd <= SERVER_COUNT);

        remoteRun(nodes.get(crd), ctx -> ctx.node().context().rollingUpgrade().finalizeClusterVersion());

        for (int i = 1; i <= SERVER_COUNT; i++)
            assertTrue("RU not finalized on " + consistentId(i), remoteCall(nodes.get(i), CTRL, RollingUpgradeNode::finalized));
    }

    /** {@inheritDoc} */
    @Override protected @NotNull Collection<Dependency> getDependencies(String ver) {
        Collection<Dependency> deps = super.getDependencies(ver);

        // The Spring deployment helper calls internal methods of the node's core.
        deps.add(new Dependency("spring", "ignite-spring", false));
        deps.add(new Dependency("indexing", "ignite-indexing", false));
        deps.add(new Dependency("calcite", "ignite-calcite", false));

        deps.add(new Dependency("commons", "ignite-commons", false));
        deps.add(new Dependency("binary/api", "ignite-binary-api", false));
        deps.add(new Dependency("binary/impl", "ignite-binary-impl", false));
        deps.add(new Dependency("unsafe", "ignite-grid-unsafe", false));

        deps.add(new Dependency("thin-client/api", "ignite-thin-client-api", false));
        deps.add(new Dependency("thin-client/impl", "ignite-thin-client-impl", false));
        deps.add(new Dependency("nio", "ignite-nio", false));

        return deps;
    }

    /** {@inheritDoc} */
    @Override protected String getProcessClasspath(String ver) throws Exception {
        String targetCp = ver.equals(cfg.target()) ? System.getProperty("ru.target.classpath", "") : "";

        if (targetCp.isBlank()) {
            if (VER_STR.equals(ver) && (!ver.equals(cfg.source()) || System.getProperties().stringPropertyNames().stream()
                .noneMatch(key -> key.startsWith("ru.source.") && key.endsWith(".jar")))) {
                String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));

                // A combined run may exclude Calcite from Surefire to preserve H2 as the default for other tests.
                if (!IgniteComponentType.QUERY_ENGINE.inClassPath())
                    cp += File.pathSeparator + dependencyPath(ver, new Dependency("calcite", "ignite-calcite", false));

                return cp;
            }

            String runtime = runtimes.get(ver);

            if (runtime == null) {
                List<String> modules = getDependencies(ver).stream().filter(dep -> dep.classifier() == null && dep.version() == null)
                    .map(Dependency::artifactId).toList();

                runtime = MavenUtils.runtimeClasspath(ver, modules);
                runtimes.put(ver, runtime);
            }

            // Load the node's runtime libraries (notably Calcite) before the test runner's dependencies.
            return runtime + File.pathSeparator + super.getProcessClasspath(ver);
        }

        List<String> paths = new ArrayList<>();

        for (String path : targetCp.split(Pattern.quote(File.pathSeparator))) {
            if (!new File(path).exists())
                throw new IllegalArgumentException("Target classpath entry does not exist: " + path);

            paths.add(path);
        }

        paths.add(new File(IgniteProcessProxy.class.getProtectionDomain().getCodeSource().getLocation().toURI()).getPath());
        paths.addAll(inheritedClasspath(getExcluded(ver, getDependencies(ver))));

        return String.join(File.pathSeparator, paths);
    }

    /** {@inheritDoc} */
    @Override protected String dependencyPath(String ver, Dependency dep) throws Exception {
        if (ver.equals(cfg.source()) && dep.classifier() == null && dep.artifactId().startsWith("ignite-")) {
            String path = System.getProperty("ru.source." + dep.artifactId().substring("ignite-".length()) + ".jar");

            if (path != null && !new File(path).isFile())
                throw new IllegalArgumentException("Missing source artifact: " + path);

            if (path != null)
                return path;
        }

        return super.dependencyPath(ver, dep);
    }

    /** {@inheritDoc} */
    @Override protected Collection<String> getJvmParams() {
        // Size thread pools for all servers and both clients sharing the same host.
        int procCnt = Math.max(MIN_PROC_CNT_PER_NODE, (AVAILABLE_PROC_CNT - RESERVED_PROC_CNT) / (SERVER_COUNT + 2));

        return List.of(
            "-XX:TieredStopAtLevel=1", // Use only the C1 compiler to reduce node startup time.
            "-XX:ActiveProcessorCount=" + procCnt,
            "-Dru.port.offset=" + PORT_OFFSET,
            "-D" + IGNITE_ATOMIC_DEFERRED_ACK_TIMEOUT + '=' + ATOMIC_ACK_TIMEOUT_MS
        );
    }

    /** {@inheritDoc} */
    @Override protected long getNodeJoinTimeout() {
        return cfg.timeout();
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
                channels.values().forEach(sockets -> sockets.forEach(IOUtils::closeQuietly));
                channels.clear();

                if (workDir != null)
                    U.delete(workDir.toFile());

                super.afterTest();
            }
        }
    }

    /** Manages workloads for a single client during rolling upgrade or rollback. */
    private class ClientLoad implements AutoCloseable {
        /** Index of the client node running the workloads. */
        private final int idx;

        /** Periodic operations, initialized before starting the scheduler. */
        private final Map<String, Integer> operations = new LinkedHashMap<>();

        /** Longest interval in milliseconds between consecutive starts of the same operation. */
        private final Map<String, Long> maxGaps = new ConcurrentHashMap<>();

        /** {@link System#nanoTime()} at the most recent start of each operation. */
        private final Map<String, Long> lastStarts = new ConcurrentHashMap<>();

        /** Background operations for this client. */
        private ScheduledExecutorService workers;

        /** Active client JVM; never looked up in the mutable process map by worker threads. */
        private IgniteProcessProxy node;

        /** @param idx Client index. */
        private ClientLoad(int idx) {
            this.idx = idx;
        }

        /** Initializes client workloads and starts periodic operations. */
        private void start() {
            if (workloads.length == 0)
                return;

            node = nodes.get(idx);

            remoteRun(node, RollingUpgradeNode::startWorkloads);

            for (int i = 0; i < workloads.length; i++) {
                Workload workload = workloads[i];

                if (workload instanceof PeriodicWorkload)
                    operations.put(workload.getClass().getSimpleName() + ':' + i, i);
            }

            if (operations.isEmpty())
                return;

            workers = Executors.newScheduledThreadPool(operations.size(), r -> new Thread(r, consistentId(idx) + "-load"));

            int channel = CTRL;

            for (Map.Entry<String, Integer> op : operations.entrySet()) {
                int ch = ++channel;

                workers.scheduleAtFixedRate(
                    () -> execute(op.getKey(), op.getValue(), ch),
                    0,
                    cfg.operationInterval(),
                    TimeUnit.MILLISECONDS
                );
            }
        }

        /** Runs a periodic operation and notifies the scenario thread of success or failure. */
        private void execute(String cmd, int op, int channel) {
            // A call already in flight must not count towards a later step on the same discovery version.
            BiConsumer<String, Long> lsnr = onSuccess;

            String key = consistentId(idx) + ':' + cmd;
            long now;

            synchronized (activity) {
                now = System.nanoTime();
                running.add(key);
                activity.putIfAbsent(key, now);
            }

            Long prev = lastStarts.put(cmd, now);

            if (prev != null)
                maxGaps.merge(cmd, TimeUnit.NANOSECONDS.toMillis(now - prev), Math::max);

            try {
                Long top = remoteCall(node, channel, ctx -> ctx.attempt(op));

                if (top != null && lsnr != null)
                    lsnr.accept(key, top);
            }
            catch (Exception e) {
                IllegalStateException err = new IllegalStateException("Workload failed [operation=" + key + ']', e);

                failures.add(err);
                failed.complete(null);

                // scheduleAtFixedRate suppresses further executions after an exception.
                throw err;
            }
            finally {
                synchronized (activity) {
                    running.remove(key);
                }
            }
        }

        /** Publishes the planned server departure to the client JVM. */
        private void departingServer(@Nullable UUID id) {
            if (!operations.isEmpty())
                remoteRun(node, ctx -> ctx.departingServer(id));
        }

        /** Runs this client's checks once on the current topology. */
        private void check() {
            if (node != null)
                remoteRun(node, RollingUpgradeNode::checkWorkloads);
        }

        /** {@inheritDoc} */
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

                        if (log.isInfoEnabled()) {
                            log.info("Periodic workload intervals [client=" + consistentId(idx) + ", intervalMs=" + cfg.operationInterval()
                                + ", maxGapMs=" + maxGaps + ']');
                        }
                    }
                }
            }
            finally {
                node = null;

                remoteRun(nodes.get(idx), RollingUpgradeNode::stopWorkloads);
            }
        }
    }
}

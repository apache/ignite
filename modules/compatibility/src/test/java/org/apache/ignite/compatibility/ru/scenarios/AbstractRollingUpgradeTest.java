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
import java.io.InputStream;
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
import javax.tools.ToolProvider;
import org.apache.commons.io.IOUtils;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.NodeConfiguration;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.RebalanceTransferMode;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeNode.NodeCall;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeNode.NodeIdentity;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeNode.Response;
import org.apache.ignite.compatibility.testframework.junits.Dependency;
import org.apache.ignite.compatibility.testframework.junits.IgniteCompatibilityAbstractTest;
import org.apache.ignite.compatibility.testframework.util.MavenUtils;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteProductVersion;
import org.apache.ignite.testframework.junits.multijvm.IgniteProcessProxy;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.model.MultipleFailureException;

import static org.apache.ignite.compatibility.IgniteReleasedVersion.VER_2_18_0;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.SERVER_COUNT;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.consistentId;
import static org.apache.ignite.compatibility.testframework.junits.Dependency.APACHE_IGNITE_GROUP_ID;
import static org.apache.ignite.internal.IgniteVersionUtils.VER_STR;
import static org.apache.ignite.testframework.GridTestUtils.runMultiThreaded;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/** Base class for rolling upgrade and rollback integration tests. */
public abstract class AbstractRollingUpgradeTest extends IgniteCompatibilityAbstractTest {
    /** Index of the client that joins before RU starts. */
    private static final int CLIENT_X = SERVER_COUNT + 1;

    /** Index of the client that joins after RU starts. */
    private static final int CLIENT_Y = SERVER_COUNT + 2;

    /** Channel reserved for the scenario thread. */
    private static final int CTRL = 0;

    /** Ignite 2.19 and later require separate thin client and NIO JARs on the node classpath. */
    private static final IgniteProductVersion VER_2_19 = IgniteProductVersion.fromString("2.19.0");

    /** Connections for parallel calls to each remote node. */
    private final Map<UUID, List<Socket>> channels = new ConcurrentHashMap<>();

    /** Remote node processes by node index. */
    private final Map<Integer, IgniteProcessProxy> nodes = new LinkedHashMap<>();

    /** Indices of nodes running Ignite ver. Y, the upgrade target. */
    private final Set<Integer> toUpgrade = new HashSet<>();

    /** Unexpected failures from both clients, including failures during shutdown. */
    private final ConcurrentLinkedQueue<Throwable> failures = new ConcurrentLinkedQueue<>();

    /** Wake the driver even if it is waiting for operations on the other client. */
    private final CompletableFuture<Void> failed = new CompletableFuture<>();

    /** Listener shared by the clients participating in the current scenario step. */
    private volatile BiConsumer<String, Long> onSuccess;

    /** Operations in flight on either client, guarded by {@link #activity}. */
    private final Set<String> running = new HashSet<>();

    /** First activity of each operation since the start of the current server transition. */
    private final Map<String, Long> activity = new LinkedHashMap<>();

    /** Server storage type. */
    @Parameter
    public Storage storage;

    /** The test configuration. */
    private RollingUpgradeConfig cfg;

    /** Client operations that run in parallel with RU/RD. */
    private Workload[] workloads;

    /** Optional check run once per topology on an idle server. */
    private Workload clusterCheck;

    /** Working directories. */
    private Path workDir;

    /** Expected value of the keys updated while a server is offline. */
    private int walGeneration;

    /**
     * Run a rolling upgrade or rollback and verify the workloads at each step.
     * The Ignite ver. X client starts before RU, the Ignite ver. Y client after RU is enabled.
     * Both stay active while servers are replaced.
     * The departing client stops before finalization. The remaining client runs through finalization.
     *
     * @param cfg Scenario configuration.
     * @param rollback Whether to roll back.
     * @param check Optional cluster check at each step.
     * @param workloads Workloads for each active client.
     */
    protected void runScenario(
        RollingUpgradeConfig cfg,
        boolean rollback,
        @Nullable Workload check,
        Workload... workloads
    ) throws Exception {
        this.cfg = cfg;
        this.workloads = workloads;
        clusterCheck = check;

        if (log.isInfoEnabled())
            log.info("Rolling upgrade scenario [X=" + cfg.source() + ", Y=" + cfg.target() + ", rollback=" + rollback + ']');

        // In-memory servers also need separate directories for dumps and marshaller metadata.
        workDir = Files.createTempDirectory("ignite-ru-scenario-");

        for (int i = 1; i <= SERVER_COUNT; i++)
            startNode(i, false);

        if (cfg.storage() != Storage.IN_MEMORY)
            remoteCall(nodes.get(1), CTRL, RollingUpgradeNode::activate);

        startNode(CLIENT_X, false);

        awaitTopology();

        remoteCall(nodes.get(CLIENT_X), CTRL, RollingUpgradeNode::prepareWorkloads);

        // Resource cleanup also reports worker failures when a local JUnit assertion aborts the scenario.
        try (AutoCloseable report = this::checkFailures) {
            runUpgrade(rollback);

            remoteCall(nodes.get(rollback ? CLIENT_X : CLIENT_Y), CTRL, RollingUpgradeNode::finishWorkloads);
        }
    }

    /** Report each background failure once, preserving its cause. */
    private void checkFailures() throws Exception {
        List<Throwable> errs = new ArrayList<>();

        for (Throwable err; (err = failures.poll()) != null; )
            errs.add(err);

        MultipleFailureException.assertEmpty(errs);
    }

    /** Replace the servers under load and finalize the selected version. */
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
                remoteCall(remaining.node, CTRL, RollingUpgradeNode::checkData);
        }
    }

    /**
     * Start a server or client node.
     *
     * @param idx Node index.
     * @param toUpgrade Whether to use Ignite ver. Y instead of Ignite ver. X.
     */
    private void startNode(int idx, boolean toUpgrade) throws Exception {
        String dir = workDir.resolve(consistentId(idx)).toString();

        NodeConfiguration nodeCfg = new NodeConfiguration(cfg, idx, toUpgrade, dir, nodes.isEmpty());

        String ver = toUpgrade ? cfg.target() : cfg.source();

        try (ServerSocket listener = new ServerSocket(0, 0, InetAddress.getLoopbackAddress())) {
            RollingUpgradeNode ctx = new RollingUpgradeNode(workloads, clusterCheck, toUpgrade, listener.getLocalPort(), cfg.timeout());

            IgniteProcessProxy node = (IgniteProcessProxy)startGrid(idx, ver, nodeCfg, ctx);

            List<Socket> sockets = new ArrayList<>();

            channels.put(node.getId(), sockets);
            listener.setSoTimeout(cfg.timeout());

            ctx.acceptConnections(listener, sockets, idx > SERVER_COUNT);

            nodes.put(idx, node);
        }

        if (toUpgrade)
            this.toUpgrade.add(idx);
    }

    /** Stop the remote node at the given index. */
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
                remoteCall(nodes.get(i), CTRL, RollingUpgradeNode::checkpoint);
        }

        UUID leaving = nodes.get(idx).getId();

        cliLoadX.departingServer(leaving);
        cliLoadY.departingServer(leaving);

        long stopStart = beginTransition();

        stopNode(idx);

        checkActivity(stopStart, System.nanoTime(), cliLoadX, cliLoadY);

        waitForWorkloads(0, cliLoadX, cliLoadY);

        cliLoadX.departingServer(null);
        cliLoadY.departingServer(null);

        int gen = cfg.transfer() == RebalanceTransferMode.HISTORICAL ? ++walGeneration : 0;

        if (cfg.transfer() == RebalanceTransferMode.FULL)
            assertTrue("Could not clear stopped node storage", U.delete(workDir.resolve(consistentId(idx)).toFile()));
        else if (cfg.transfer() == RebalanceTransferMode.HISTORICAL)
            remoteCall(nodes.get(CLIENT_X), CTRL, ctx -> ctx.updateWalData(gen));

        long joinStart = beginTransition();

        startNode(idx, upgrade);

        checkActivity(joinStart, System.nanoTime(), cliLoadX, cliLoadY);

        if (cfg.transfer() != RebalanceTransferMode.AUTO) {
            // Cache creation in subsequent checks may replace the last rebalance metrics.
            awaitExchange(awaitTopology(), true);

            long full = remoteCall(nodes.get(idx), CTRL, ctx -> ctx.receivedKeys(false));
            long hist = remoteCall(nodes.get(idx), CTRL, ctx -> ctx.receivedKeys(true));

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
                remoteCall(nodes.get(idx), CTRL, ctx -> ctx.checkWalData(gen));
        }

        waitForWorkloads(cfg.waitForRebalance() ? 0 : cfg.upgradeInterval(), cliLoadX, cliLoadY);

        // After the first replacement both server versions are present, even on the rollback path.
        if (upgrade && idx == 1 && !cliLoadX.operations.isEmpty())
            checkInterVersionTraffic();
    }

    /** Both clients share the same transition boundary, including calls already in flight. */
    private long beginTransition() {
        synchronized (activity) {
            activity.clear();

            long start = System.nanoTime();

            for (String key : running)
                activity.put(key, start);

            return start;
        }
    }

    /** A short transition can fit between ticks. Coverage of the resulting topology is always mandatory. */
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

    /** Require replicated workload writes in both directions after the first server replacement. */
    private void checkInterVersionTraffic() {
        Set<String> receivedOnX = new HashSet<>();

        for (int i = 2; i <= SERVER_COUNT; i++)
            receivedOnX.addAll(remoteCall(nodes.get(i), CTRL, RollingUpgradeNode::receivedMessages));

        Set<String> receivedOnY = remoteCall(nodes.get(1), CTRL, RollingUpgradeNode::receivedMessages);

        if (log.isInfoEnabled())
            log.info("Inter-version cache messages [X to Y=" + receivedOnY + ", Y to X=" + receivedOnX + ']');

        assertFalse("No cache traffic from Ignite ver. X to Ignite ver. Y", receivedOnY.isEmpty());
        assertFalse("No cache traffic from Ignite ver. Y to Ignite ver. X", receivedOnX.isEmpty());
    }

    /** Wait for all live servers to agree on affinity, optionally including partition transfers. */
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
     * Wait until every node sees the expected cluster members at the same topology version.
     *
     * @return Topology version reported by all nodes.
     */
    private long awaitTopology() throws Exception {
        Set<NodeIdentity> expected = new HashSet<>();

        nodes.forEach((idx, node) -> {
            boolean target = toUpgrade.contains(idx);

            IgniteProductVersion ver = IgniteProductVersion.fromString(target ? cfg.target() : cfg.source());

            String role = target ? "target" : "source";

            expected.add(RollingUpgradeNode.identity(node.getId(), consistentId(idx), idx > SERVER_COUNT, ver, role));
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
     * Verify the current topology and wait for each workload to succeed before changing it again.
     *
     * @param minDuration Minimum time in milliseconds on this topology, including the checks.
     * @param clients Active clients running the workloads.
     */
    private void waitForWorkloads(long minDuration, ClientLoad... clients) throws Exception {
        long notBefore = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(minDuration);

        long top = awaitTopology();

        awaitExchange(top, cfg.waitForRebalance());

        if (clusterCheck == null)
            remoteCall(clients[0].node, CTRL, RollingUpgradeNode::checkData);

        // DDL triggers a cluster-wide exchange that can invalidate the other client's strict Calcite query.
        if (clusterCheck == null && clients.length > 1 && !cfg.sqlEnabled()) {
            List<Callable<?>> checks = new ArrayList<>();

            for (ClientLoad client : clients)
                checks.add(client::check);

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

    /** Wait for all clients on the same step, ignoring calls that started before their listener was installed. */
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

    /** Execute a callback on the remote node and return its result. */
    private <T> T remoteCall(IgniteProcessProxy node, int channel, NodeCall<T> op) {
        Socket sock = channels.get(node.getId()).get(channel);

        Response<T> res;

        try {
            res = RollingUpgradeNode.call(sock, op);
        }
        catch (Exception e) {
            // Never let a late response satisfy the next call after a timeout.
            IOUtils.closeQuietly(sock);

            throw new IllegalStateException("RU channel failed [node=" + node.name() + ", channel=" + channel + ']', e);
        }

        if (res.error() != null)
            throw new IllegalStateException("Remote call failed [node=" + node.name() + ", channel=" + channel + ']', res.error());

        return res.result();
    }

    /** Run maintenance once the current topology is ready. */
    protected void checkCluster() throws Exception {
        long top = awaitTopology();

        List<Integer> srvs = nodes.keySet().stream().filter(i -> i <= SERVER_COUNT).toList();

        // Prefer Ignite ver. X while present: it may not recognize management commands from Ignite ver. Y.
        int idx = srvs.stream().filter(i -> !toUpgrade.contains(i)).findFirst().orElse(srvs.get(0));

        remoteCall(nodes.get(idx), CTRL, RollingUpgradeNode::checkCluster);

        assertEquals("Topology changed during maintenance", top, awaitTopology());
    }

    /** Restart a live server of the requested build without changing its version or deleting its data. */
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

    /** Enable RU through the Ignite ver. X API. */
    private void enableUpgrade() {
        String target = cfg.target();

        remoteCall(nodes.get(1), CTRL, ctx -> ctx.enableUpgrade(target));

        for (int i = 1; i <= SERVER_COUNT; i++)
            assertTrue("RU not enabled on " + consistentId(i), remoteCall(nodes.get(i), CTRL, RollingUpgradeNode::upgradeEnabled));
    }

    /** Finalize on the current coordinator and check that all servers left upgrade mode. */
    private void finishUpgrade() {
        int crd = 1;

        while (crd <= SERVER_COUNT && !remoteCall(nodes.get(crd), CTRL, RollingUpgradeNode::coordinator))
            crd++;

        assertTrue("No coordinator found", crd <= SERVER_COUNT);

        remoteCall(nodes.get(crd), CTRL, RollingUpgradeNode::finalizeUpgrade);

        for (int i = 1; i <= SERVER_COUNT; i++) {
            assertFalse("RU remains enabled on " + consistentId(i), remoteCall(nodes.get(i), CTRL, RollingUpgradeNode::upgradeEnabled));
            assertTrue("Wrong active features on " + consistentId(i), remoteCall(nodes.get(i), CTRL, RollingUpgradeNode::finalized));
        }
    }

    /** {@inheritDoc} */
    @Override protected @NotNull Collection<Dependency> getDependencies(String ver) {
        Collection<Dependency> deps = super.getDependencies(ver);

        // The Spring deployment helper calls internal methods of the node's core.
        deps.add(new Dependency("spring", "ignite-spring", false));
        deps.add(new Dependency("indexing", "ignite-indexing", false));
        deps.add(new Dependency("calcite", "ignite-calcite", false));

        boolean split = IgniteProductVersion.fromString(ver).compareToIgnoreTimestamp(VER_2_19) >= 0;

        if (ver.equals(cfg.source()) && System.getProperty("ru.source.modular") != null)
            split = Boolean.getBoolean("ru.source.modular");

        // These modules are already separate in Ignite 2.18.
        deps.add(new Dependency("commons", "ignite-commons", false));
        deps.add(new Dependency("binary/api", "ignite-binary-api", false));
        deps.add(new Dependency("binary/impl", "ignite-binary-impl", false));
        deps.add(new Dependency("unsafe", "ignite-grid-unsafe", false));

        if (split) {
            deps.add(new Dependency("thin-client/api", "ignite-thin-client-api", false));
            deps.add(new Dependency("thin-client/impl", "ignite-thin-client-impl", false));
            deps.add(new Dependency("nio", "ignite-nio", false));
        }

        return deps;
    }

    /**
     * Ignite 2.18 and 2.19 have incompatible RU processor methods. Compile the 2.18 adapter against the
     * child classpath once per scenario and put it before the current test classes only in 2.18 JVMs.
     * This keeps both implementations type-checked without loading two versions of core in the same JVM.
     */
    @Override protected String getProcessClasspath(String ver) throws Exception {
        String cp = nodeClasspath(ver);

        if (IgniteProductVersion.fromString(ver).minor() != 18)
            return cp;

        Path dir = workDir.resolve("api-" + ver);

        if (Files.notExists(dir))
            compileAdapter(Files.createDirectory(dir), cp);

        return dir + File.pathSeparator + cp;
    }

    /** Check the legacy adapter against the released API even when the suite runs two newer versions. */
    public static void checkLegacyAdapter() throws Exception {
        String core = MavenUtils.getPathToArtifact(APACHE_IGNITE_GROUP_ID, "ignite-core", VER_2_18_0.toString(), null);
        String commons = MavenUtils.getPathToArtifact(APACHE_IGNITE_GROUP_ID, "ignite-commons", VER_2_18_0.toString(), null);
        String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));

        Path dir = Files.createTempDirectory("ignite-ru-api-");

        try {
            compileAdapter(dir, String.join(File.pathSeparator, core, commons, cp));
        }
        finally {
            U.delete(dir.toFile());
        }
    }

    /** Compile the Ignite 2.18 implementation of {@link RollingUpgradeNode.UpgradeApi} in an isolated directory. */
    private static void compileAdapter(Path dir, String cp) throws Exception {
        Path src = dir.resolve("RollingUpgradeApi.java");

        try (InputStream in = AbstractRollingUpgradeTest.class.getResourceAsStream("/ru-2.18/RollingUpgradeApi.java")) {
            assertNotNull("Missing Ignite 2.18 adapter source", in);
            Files.copy(in, src);
        }

        String[] args = {"-proc:none", "-cp", cp, "-d", dir.toString(), src.toString()};

        assertEquals("Ignite 2.18 RU adapter compilation", 0, ToolProvider.getSystemJavaCompiler().run(null, null, null, args));
    }

    /** @return Node classpath including local overrides for unpublished builds. */
    private String nodeClasspath(String ver) throws Exception {
        String targetCp = ver.equals(cfg.target()) ? System.getProperty("ru.target.classpath", "") : "";

        if (targetCp.isBlank()) {
            if (VER_STR.equals(ver) && (!ver.equals(cfg.source()) || System.getProperties().stringPropertyNames().stream()
                .noneMatch(key -> key.startsWith("ru.source.") && key.endsWith(".jar"))))
                return System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));

            return super.getProcessClasspath(ver);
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

    /** Limit startup overhead and flush sparse atomic acknowledgements before they delay partition exchanges. */
    @Override protected Collection<String> getJvmParams() {
        return List.of("-XX:TieredStopAtLevel=1", "-XX:ActiveProcessorCount=4", "-DIGNITE_ATOMIC_DEFERRED_ACK_TIMEOUT=10");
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

        /** Initialize client workloads and start periodic operations. */
        private void start() {
            if (workloads.length == 0)
                return;

            node = nodes.get(idx);

            remoteCall(node, CTRL, RollingUpgradeNode::startWorkloads);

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

        /** Stop scheduling a failed operation and wake the driver. */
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

        /** Publish the planned server departure to the client JVM. */
        private void departingServer(@Nullable UUID id) {
            if (!operations.isEmpty())
                remoteCall(node, CTRL, ctx -> ctx.departingServer(id));
        }

        /** Run this client's checks once on the current topology. */
        private Void check() {
            if (node == null)
                return null;

            for (int i = 0; i < workloads.length; i++) {
                int workloadIdx = i;

                remoteCall(node, CTRL, ctx -> ctx.checkWorkload(workloadIdx));
            }

            return null;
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

                remoteCall(nodes.get(idx), CTRL, RollingUpgradeNode::stopWorkloads);
            }
        }
    }
}

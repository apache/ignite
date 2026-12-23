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

package org.apache.ignite.util;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.CacheRebalanceMode;
import org.apache.ignite.cache.PartitionLossPolicy;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.management.safestopsets.BackupsCountStrategy;
import org.apache.ignite.internal.management.safestopsets.SafeToStopSetsContextImpl;
import org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTaskResult;
import org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTaskResult.NodeInfo;
import org.apache.ignite.testframework.GridTestUtils;
import org.junit.Test;

import static org.apache.ignite.cache.CacheMode.PARTITIONED;
import static org.apache.ignite.internal.commandline.CommandHandler.EXIT_CODE_INVALID_ARGUMENTS;
import static org.apache.ignite.internal.commandline.CommandHandler.EXIT_CODE_OK;
import static org.apache.ignite.internal.commandline.CommandHandler.EXIT_CODE_UNEXPECTED_ERROR;

/**
 * Integration tests for the {@code --safe-to-stop-sets} command: the full path
 * {@code CommandHandler} -> {@code SafeToStopSetsCommand.nodes()} (coordinator) ->
 * {@code SafeToStopSetsTask} -> result, executed on a real cluster.
 */
public class SafeToStopSetsCommandTest extends GridCommandHandlerAbstractTest {
    /** Command name. */
    private static final String SAFE_TO_STOP_SETS = "--safe-to-stop-sets";

    /** Test cache name. */
    private static final String CACHE_NAME = "safe-to-stop-sets-cache";

    /** Test cache name of the cache without backups. */
    private static final String NO_BACKUP_CACHE_NAME = "safe-to-stop-sets-no-backup-cache";

    /** Number of partitions of the test cache. */
    private static final int PARTS = 32;

    /** Number of nodes of the persistent cluster. */
    private static final int PERSISTENT_NODES = 6;

    /** Whether the test cluster must start in the inactive state. */
    private boolean inactiveOnStart;

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName);

        if (inactiveOnStart) {
            cfg.setClusterStateOnStart(ClusterState.INACTIVE);
            cfg.setAutoActivationEnabled(false);
        }

        return cfg;
    }

    /** {@inheritDoc} */
    @Override public void beforeTest() throws Exception {
        super.beforeTest();

        cleanPersistenceDir();

        injectTestSystemOut();

        persistenceEnable(false);
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        super.afterTest();

        inactiveOnStart = false;

        stopAllGrids();

        cleanPersistenceDir();
    }

    /**
     * A 4-node cluster with a partitioned cache (backups = 2): the command completes with code 0 and
     * prints two sets of two nodes (any pair can be stopped together with backups = 2). A client node lives in
     * the topology alongside the servers: it holds no partitions, so it is absent from the topology snapshot
     * and from every set. A cache group without backups leaves no set at all: the command reads the actual
     * partition owners, exits with code 0 and names every node as a node that cannot be stopped without data
     * loss; with {@code --no-backup} the command exits with code 0, prints the remaining sets and lists the
     * excluded cache group with its reason, and {@link SafeToStopSetsTaskResult#excludedCacheGroups()} returns
     * that group name.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testSuccessOnMultiNodeCluster() throws Exception {
        startGrids(4);

        startClientGrid(CLIENT_NODE_NAME_PREFIX);

        createCache(CACHE_NAME, 2);

        String out = exec(EXIT_CODE_OK, SAFE_TO_STOP_SETS);

        GridTestUtils.assertContains(log, out, "Topology version: ");
        GridTestUtils.assertContains(log, out, "Strategy: " + BackupsCountStrategy.NAME);
        GridTestUtils.assertContains(log, out,
            "Safe-to-stop sets (stop the nodes of one set at a time):");

        // With backups = 2 and 4 rendezvous nodes the greedy pass produces exactly two sets of two.
        int setLines = 0;

        for (String line : out.split("\\r?\\n")) {
            if (line.matches(" *\\[\\d+\\] \\S+, \\S+"))
                setLines++;
        }

        assertEquals("Expected two sets of two nodes, output:\n" + out, 2, setLines);
        assertFalse("No node cannot be stopped, output:\n" + out,
            out.contains("Nodes that cannot be stopped without data loss"));

        SafeToStopSetsTaskResult res = (SafeToStopSetsTaskResult)lastOperationResult;

        UUID clientId = grid(CLIENT_NODE_NAME_PREFIX).localNode().id();

        for (NodeInfo node : res.nodes())
            assertFalse("The client node must not be part of the topology snapshot", clientId.equals(node.id()));

        for (List<UUID> grp : res.safeToStopSets())
            assertFalse("The client node must not belong to any set", grp.contains(clientId));

        createCache(NO_BACKUP_CACHE_NAME, 0);

        String single = exec(EXIT_CODE_OK, SAFE_TO_STOP_SETS);

        GridTestUtils.assertContains(log, single, "Verified: actual partition owners");
        GridTestUtils.assertContains(log, single, "Nodes that cannot be stopped without data loss:");
        assertFalse("No set exists when every node cannot be stopped, output:\n" + single,
            single.contains("Safe-to-stop sets (stop the nodes of one set at a time):"));
        assertFalse("The command line must not be blamed, output:\n" + single,
            single.contains("Check arguments."));

        String excluded = exec(EXIT_CODE_OK, SAFE_TO_STOP_SETS, "--no-backup");

        GridTestUtils.assertContains(log, excluded,
            "Safe-to-stop sets (stop the nodes of one set at a time):");
        GridTestUtils.assertContains(log, excluded, "Excluded caches or cache groups:");
        GridTestUtils.assertContains(log, excluded, "  " + NO_BACKUP_CACHE_NAME + " - has no backups");

        res = (SafeToStopSetsTaskResult)lastOperationResult;

        assertEquals(Collections.singleton(NO_BACKUP_CACHE_NAME), res.excludedCacheGroups().keySet());
    }

    /**
     * Two nodes with a cache of {@code backups = 0}: every partition exists in a single copy, so no set of more
     * than one node may be stopped and the configuration alone does not prove that a single node is safe. The
     * command reads the actual partition owners and exits with code 0: the output has no set list and names every
     * node as a node that cannot be stopped without data loss.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testNoBackupCacheBlocksEveryNode() throws Exception {
        startGrids(2);

        createCache(CACHE_NAME, 0);

        String out = exec(EXIT_CODE_OK, SAFE_TO_STOP_SETS);

        GridTestUtils.assertContains(log, out, "Verified: actual partition owners");
        GridTestUtils.assertContains(log, out, "Nodes that cannot be stopped without data loss:");
        assertFalse("No set exists, output:\n" + out,
            out.contains("Safe-to-stop sets (stop the nodes of one set at a time):"));
        assertFalse("The command line must not be blamed, output:\n" + out, out.contains("Check arguments."));
    }

    /**
     * Two nodes with a cache of {@code backups = 1}: every partition has two copies, so the two nodes may be
     * stopped one at a time and no node holds the only copy of a partition. The command exits with code 0 and
     * prints both nodes as sets of one node, the answer rests on the affinity placement.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testTwoNodesWithOneBackupAreSetsOfOneNode() throws Exception {
        startGrids(2);

        createCache(CACHE_NAME, 1, null, PartitionLossPolicy.READ_WRITE_SAFE);

        fillCache(CACHE_NAME);

        awaitPartitionMapExchange();

        waitForDistributionFinal();

        String out = exec(EXIT_CODE_OK, SAFE_TO_STOP_SETS);

        GridTestUtils.assertContains(log, out, "Verified: partition affinity placement");
        GridTestUtils.assertContains(log, out, "Safe-to-stop sets (stop the nodes of one set at a time):");
        GridTestUtils.assertContains(log, out, "  [1] ");
        GridTestUtils.assertContains(log, out, "  [2] ");
        assertFalse("No node cannot be stopped, output:\n" + out,
            out.contains("Nodes that cannot be stopped without data loss"));
        assertFalse("The command line must not be blamed, output:\n" + out, out.contains("Check arguments."));
    }

    /**
     * A single-node cluster: the only node holds the only copy of every partition, so it cannot be stopped
     * without data loss. The command reads the actual partition owners and exits with code 0: the output has no
     * set list and names the node in the block of the nodes that cannot be stopped without data loss.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testSingleNodeCluster() throws Exception {
        startGrids(1);

        createCache(CACHE_NAME, 1);

        String out = exec(EXIT_CODE_OK, SAFE_TO_STOP_SETS);

        GridTestUtils.assertContains(log, out, "Verified: actual partition owners");
        GridTestUtils.assertContains(log, out, "Nodes that cannot be stopped without data loss:");
        assertFalse("No set exists, output:\n" + out,
            out.contains("Safe-to-stop sets (stop the nodes of one set at a time):"));
        assertFalse("The command line must not be blamed, output:\n" + out, out.contains("Check arguments."));
    }

    /**
     * An unknown strategy name: the command rejects with the list of available names, exit code 1.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testUnknownStrategy() throws Exception {
        startGrids(4);

        createCache(CACHE_NAME, 2);

        String out = exec(EXIT_CODE_INVALID_ARGUMENTS, SAFE_TO_STOP_SETS, "--strategy", "bogus");

        GridTestUtils.assertContains(log, out, "Check arguments.");
        GridTestUtils.assertContains(log, out, "Unknown safe-to-stop-sets strategy [name=bogus]");
        GridTestUtils.assertContains(log, out, BackupsCountStrategy.NAME);
    }

    /**
     * A stable cluster: the partition distribution is final, so the default strategy does not read
     * the partition owners and the answer is derived from the affinity placement. The verification names the
     * affinity placement and prints no reason, exit code 0. The cache uses a non-{@code IGNORE} loss policy: with the
     * default policy the topology does not track partition loss and the configuration-only proof is not safe.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testAffinityPlacementOnStableCluster() throws Exception {
        startGrids(4);

        createCache(CACHE_NAME, 2, null, PartitionLossPolicy.READ_WRITE_SAFE);

        fillCache(CACHE_NAME);

        awaitPartitionMapExchange();

        waitForDistributionFinal();

        String out = exec(EXIT_CODE_OK, SAFE_TO_STOP_SETS);

        GridTestUtils.assertContains(log, out, "Verified: partition affinity placement");
        GridTestUtils.assertContains(log, out,
            "Safe-to-stop sets (stop the nodes of one set at a time):");
        assertFalse("The reason line must be absent, output:\n" + out, out.contains("Reason:"));
        assertFalse("The owners header must be absent, output:\n" + out,
            out.contains("Verified: actual partition owners"));
    }

    /**
     * When a cache has rebalance disabled one cannot make sure that the partition distribution is final.
     * As a result, the default strategy reads the actual partition owners
     * and the answer is verified against them, exit code 0.
     * Command output warns the user that the stop needs his own check.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testOwnershipWhenOwnersAreRead() throws Exception {
        startGrids(4);

        createCache(CACHE_NAME, 2, CacheRebalanceMode.NONE);

        String out = exec(EXIT_CODE_OK, SAFE_TO_STOP_SETS);

        GridTestUtils.assertContains(log, out, "Verified: actual partition owners");
        GridTestUtils.assertContains(log, out,
            "Safe-to-stop sets (stop the nodes of one set at a time):");
        GridTestUtils.assertContains(log, out, "Partition distribution warnings:");
        GridTestUtils.assertContains(log, out, "  " + CACHE_NAME + " - rebalance: none - ");
        assertFalse("The affinity placement header must be absent, output:\n" + out,
            out.contains("Verified: partition affinity placement"));
    }

    /**
     * A non-activated cluster: the command fails with exit code 4.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testInactiveClusterIsNotReady() throws Exception {
        inactiveOnStart = true;

        startGrids(4);

        String out = exec(EXIT_CODE_UNEXPECTED_ERROR, SAFE_TO_STOP_SETS);

        GridTestUtils.assertContains(log, out, "not-ready:");
        GridTestUtils.assertContains(log, out, "Cluster is not active");
        assertFalse("The command line must not be blamed, output:\n" + out, out.contains("Check arguments."));
        assertFalse("No answer must be printed, output:\n" + out, out.contains("Topology version:"));
    }

    /**
     * A persistent cluster: once the baseline topology is set (at activation) the command completes with
     * exit code 0, and two consecutive runs on the unchanged cluster produce an identical answer
     * (idempotency): the command never changes the cluster, the baseline or the cache state.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testIdempotentOnPersistentCluster() throws Exception {
        persistenceEnable(true);

        IgniteEx crd = startGrids(PERSISTENT_NODES);

        crd.cluster().baselineAutoAdjustEnabled(false);

        crd.cluster().state(ClusterState.ACTIVE);

        createCache(CACHE_NAME, 2);

        String out1 = exec(EXIT_CODE_OK, SAFE_TO_STOP_SETS);

        String out2 = exec(EXIT_CODE_OK, SAFE_TO_STOP_SETS);

        assertEquals("The answer must be idempotent, first run:\n" + answer(out1) +
            "\nsecond run:\n" + answer(out2), answer(out1), answer(out2));

        GridTestUtils.assertContains(log, out1, "Topology version: ");
        GridTestUtils.assertContains(log, out1,
            "Safe-to-stop sets (stop the nodes of one set at a time):");
    }

    /**
     * The computation is always mapped to the coordinator (the server node with the lowest {@code order()}),
     * so the answer must not depend on which node the command is issued against: connecting to the
     * coordinator and to each non-coordinator yields the same topology version, the same sets and the
     * same verification mode ({@code D25}).
     *
     * @throws Exception If failed.
     */
    @Test
    public void testAnswerIdenticalRegardlessOfConnectionNode() throws Exception {
        startGrids(3);

        createCache(CACHE_NAME, 2);

        // grid(0) is the coordinator (lowest order()); the computation is mapped there in every run.
        exec(EXIT_CODE_OK, "--port", connectorPort(grid(0)), SAFE_TO_STOP_SETS);

        SafeToStopSetsTaskResult viaCoordinator = (SafeToStopSetsTaskResult)lastOperationResult;

        for (int i = 1; i < 3; i++) {
            exec(EXIT_CODE_OK, "--port", connectorPort(grid(i)), SAFE_TO_STOP_SETS);

            SafeToStopSetsTaskResult res = (SafeToStopSetsTaskResult)lastOperationResult;

            assertEquals("topVer must not depend on the connection node",
                viaCoordinator.topVer(), res.topVer());
            assertEquals("outcome must not depend on the connection node",
                viaCoordinator.outcome(), res.outcome());
            assertEquals("sets must not depend on the connection node",
                sortedSets(viaCoordinator.safeToStopSets()), sortedSets(res.safeToStopSets()));
        }
    }

    /**
     * A copy of the sets normalized for an order-insensitive comparison: the node ids within each set
     * are sorted, and the sets themselves are sorted by their first node.
     *
     * @param grps Sets to normalize.
     * @return The normalized sets.
     */
    private static List<List<UUID>> sortedSets(List<List<UUID>> grps) {
        List<List<UUID>> res = new ArrayList<>(grps.size());

        for (List<UUID> grp : grps) {
            List<UUID> copy = new ArrayList<>(grp);

            Collections.sort(copy);

            res.add(copy);
        }

        res.sort(Comparator.comparing(grp -> grp.get(0).toString()));

        return res;
    }

    /**
     * Extracts the command answer from the output.
     *
     * @param out Full command output.
     * @return The answer block.
     */
    private static String answer(String out) {
        List<String> lines = Arrays.asList(out.split("\\r?\\n"));

        int from = 0;
        int to = lines.size();

        for (int i = 0; i < lines.size(); i++) {
            String line = lines.get(i);

            if (from == 0 && line.startsWith("Arguments:"))
                from = i + 2;

            if (line.startsWith("Command [") && line.contains("finished"))
                to = i;
        }

        return String.join("\n", lines.subList(from, to));
    }

    /**
     * Executes the command and checks its exit code.
     *
     * @param expExitCode Expected exit code.
     * @param args Command arguments.
     * @return The command output.
     */
    private String exec(int expExitCode, String... args) {
        return executeCommand(expExitCode, args);
    }

    /**
     * @param name Cache name.
     * @param backups Number of backups for the test cache.
     * @throws Exception If failed.
     */
    private void createCache(String name, int backups) throws Exception {
        createCache(name, backups, null, null);
    }

    /**
     * @param name Cache name.
     * @param backups Number of backups for the test cache.
     * @param rebalanceMode Rebalance mode, {@code null} for the default.
     * @throws Exception If failed.
     */
    private void createCache(String name, int backups, CacheRebalanceMode rebalanceMode) throws Exception {
        createCache(name, backups, rebalanceMode, null);
    }

    /**
     * @param name Cache name.
     * @param backups Number of backups for the test cache.
     * @param rebalanceMode Rebalance mode, {@code null} for the default.
     * @param lossPolicy Partition loss policy, {@code null} for the default.
     * @throws Exception If failed.
     */
    private void createCache(String name, int backups, CacheRebalanceMode rebalanceMode,
        PartitionLossPolicy lossPolicy) throws Exception {
        CacheConfiguration<Object, Object> cfg = new CacheConfiguration<>()
            .setName(name)
            .setCacheMode(PARTITIONED)
            .setBackups(backups)
            .setAffinity(new org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction(false, PARTS));

        if (rebalanceMode != null)
            cfg.setRebalanceMode(rebalanceMode);

        if (lossPolicy != null)
            cfg.setPartitionLossPolicy(lossPolicy);

        grid(0).createCache(cfg);

        awaitPartitionMapExchange();
    }

    /**
     * Writes enough entries to touch every partition and settle the DHT: the partition supply completes and
     * the partition distribution is final, which is the precondition of the configuration-only proof.
     *
     * @param name Cache name.
     * @throws Exception If failed.
     */
    private void fillCache(String name) throws Exception {
        IgniteCache<Object, Object> cache = grid(0).cache(name);

        for (int i = 0; i < 1000; i++)
            cache.put(i, i);
    }

    /**
     * Waits until a fresh snapshot of the cluster reports a final partition distribution: the precondition of the
     * configuration-only proof. The DHT settles only after the partition supply completes, which may take a moment
     * beyond {@link #awaitPartitionMapExchange()}.
     *
     * @throws Exception If the condition is not met within the timeout.
     */
    private void waitForDistributionFinal() throws Exception {
        assertTrue("The partition distribution did not settle to a final state", GridTestUtils.waitForCondition(() -> {
            SafeToStopSetsContextImpl ctx = new SafeToStopSetsContextImpl((IgniteEx)grid(0));

            return ctx.partitionOwnersAvailable() && ctx.ownershipStable();
        }, 15_000));
    }
}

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

package org.apache.ignite.internal.management.safestopsets;

import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.ignite.IgniteException;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.management.api.CommandUtils;
import org.apache.ignite.internal.util.typedef.X;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.junit.Test;

import static org.apache.ignite.cache.CacheMode.PARTITIONED;
import static org.apache.ignite.cache.PartitionLossPolicy.READ_WRITE_SAFE;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.CustomAffinityFunction;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.cacheNode;
import static org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTestUtils.cacheNodeFilter;

/**
 * Tests the safe-to-stop-sets task job: the success path on the coordinator, the user rejections that fail
 * with exit code 1, and the internal errors that fail with exit code 4.
 */
public class SafeToStopSetsTaskSelfTest extends GridCommonAbstractTest {
    /** Test cache name. */
    private static final String CACHE_NAME = "safe-to-stop-sets-task-cache";

    /** Test cache name of the group without backups. */
    private static final String NO_BACKUP_CACHE_NAME = "safe-to-stop-sets-task-no-backup-cache";

    /** Test cache name of the group that the coordinator does not start. */
    private static final String FILTERED_CACHE_NAME = "safe-to-stop-sets-task-filtered-cache";

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        return super.getConfiguration(igniteInstanceName);
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        TestOptionsStrategy.reset();

        stopAllGrids();

        super.afterTest();
    }

    /**
     * A healthy 3-node cluster with a partitioned cache (backups = 2) produces groups of size 2:
     * the job runs on the coordinator and the result is a valid partition. The result names the strategy and the
     * simple class of its implementation, without the package.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testSuccessOnCoordinator() throws Exception {
        startGridsMultiThreaded(3);

        createCache(2);

        awaitPartitionMapExchange();

        SafeToStopSetsTaskResult res = executeTask();

        assertNotNull(res);
        assertEquals(3, res.nodes().size());
        assertFalse("The result must contain at least one set of size > 1", res.safeToStopSets().isEmpty());
        assertEquals(BackupsCountStrategy.NAME, res.strategyName());
        assertEquals(BackupsCountStrategy.class.getSimpleName(), res.strategyClass());
        assertTrue("A healthy cluster has no node that cannot be stopped, got: " + res.soleOwnerNodeIds(),
            res.soleOwnerNodeIds().isEmpty());

        for (List<UUID> grp : res.safeToStopSets())
            assertTrue("Sets must not exceed the bound: " + grp, grp.size() <= 2);
    }

    /**
     * A 2-node cluster with backups = 1 has no safe set of size > 1: a set of two stops both copies of every
     * partition, and a singleton is the largest set the configuration allows. The task answers with the two
     * singletons and the configuration-only outcome, and no node is the only owner of a partition.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testTwoNodesWithOneBackupAnswerAsSingletons() throws Exception {
        startGridsMultiThreaded(2);

        createCache(1);

        awaitPartitionMapExchange();

        SafeToStopSetsTaskResult res = executeTask();

        assertEquals(SafeToStopSetsVerification.Outcome.AFFINITY_PLACEMENT.name(), res.outcome());
        assertEquals("Two copies of every partition bound a set to one node", 2, res.safeToStopSets().size());

        for (List<UUID> grp : res.safeToStopSets())
            assertEquals("Every set holds one node: " + res.safeToStopSets(), 1, grp.size());

        assertTrue("Every partition has two owners: " + res.soleOwnerNodeIds(), res.soleOwnerNodeIds().isEmpty());
    }

    /**
     * A cache group without backups has a single copy of every partition, so no set of more than one node is
     * safe and the configuration alone does not prove that a single node is safe. Without {@code --no-backup} the
     * task reads the actual partition owners and answers with singletons: the node that keeps the only copy of a
     * partition cannot be stopped without data loss. With the flag caches with zero backups are filtered out,
     * and the algorithm is able to produce a usable split.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testNoBackupCacheIsExcludedOnRequest() throws Exception {
        startGridsMultiThreaded(4);

        createCache(2);

        grid(0).createCache(new CacheConfiguration<>(NO_BACKUP_CACHE_NAME)
            .setCacheMode(PARTITIONED)
            .setBackups(0)
            .setPartitionLossPolicy(READ_WRITE_SAFE)
            .setAffinity(new RendezvousAffinityFunction(false, 32)));

        awaitPartitionMapExchange();

        SafeToStopSetsTaskResult all = executeTask();

        assertEquals(SafeToStopSetsVerification.Outcome.OWNERSHIP.name(), all.outcome());
        assertEquals("A single copy of a partition bounds a set to one node", 4, all.safeToStopSets().size());

        for (List<UUID> grp : all.safeToStopSets())
            assertEquals("Every set holds one node: " + all.safeToStopSets(), 1, grp.size());

        assertFalse("A node that keeps the only copy of a partition cannot be stopped: " + all.soleOwnerNodeIds(),
            all.soleOwnerNodeIds().isEmpty());

        SafeToStopSetsCommandArg arg = new SafeToStopSetsCommandArg();

        arg.noBackup(true);

        SafeToStopSetsTaskResult res = executeTask(arg);

        assertEquals(Collections.singleton(NO_BACKUP_CACHE_NAME), res.excludedCacheGroups().keySet());
        assertEquals(Collections.singleton(SafeToStopSetsContextImpl.NO_BACKUP_REASON),
            new HashSet<>(res.excludedCacheGroups().values()));
        assertEquals("The remaining configuration allows the configuration-only answer",
            SafeToStopSetsVerification.Outcome.AFFINITY_PLACEMENT.name(), res.outcome());
        assertTrue("The remaining sets allow a pair: " + res.safeToStopSets(),
            res.safeToStopSets().stream().anyMatch(grp -> grp.size() > 1));

        // The remaining cache group has backups = 2 among 4 nodes, so a set of two is the largest safe one.
        for (List<UUID> grp : res.safeToStopSets())
            assertTrue("Sets are bounded by the remaining cache group's copy bound: " + grp, grp.size() <= 2);
    }

    /**
     * A group whose number of copies cannot be derived from the configuration makes
     * {@link SafeToStopSetsContext#affinityPlacementBlockers()} non-empty. The default strategy then reads the actual
     * partition owners and answers from them: the command succeeds with the {@code OWNERSHIP} outcome, and the
     * user does not have to change the configuration or to pick another strategy.
     * <p>
     * A split rejected by the verification is not a usage error: the task fails with an {@link IgniteException}
     * (exit code 4), and the cause chain contains no {@link IllegalArgumentException} (exit code 1).
     * {@code TestOwnersStrategy} splits the nodes into pairs without reading the partition owners, and the test
     * affinity {@code CustomAffinityFunction} blocks a configuration-only answer, so the verification, not the
     * strategy itself, rejects the split with {@code SPLIT_REJECTED}. The fault is in the strategy implementation,
     * so no command line argument can fix it.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testBlockedConfigurationReadsOwnersAndRejectsBadSplit() throws Exception {
        startGridsMultiThreaded(3);

        grid(0).createCache(new CacheConfiguration<>(CACHE_NAME)
            .setCacheMode(PARTITIONED)
            .setBackups(2)
            .setPartitionLossPolicy(READ_WRITE_SAFE)
            .setAffinity(new CustomAffinityFunction(false, 32)));

        awaitPartitionMapExchange();

        SafeToStopSetsTaskResult res = executeTask();

        assertEquals(SafeToStopSetsVerification.Outcome.OWNERSHIP.name(), res.outcome());
        assertTrue("A configuration-only answer is not allowed here: " + res.affinityPlacementSafeReasons(),
            res.affinityPlacementSafeReasons().isEmpty());
        assertFalse("The owners allow a set of more than one node", res.safeToStopSets().isEmpty());

        for (List<UUID> grp : res.safeToStopSets())
            assertTrue("Sets are bounded by the configuration ceiling: " + grp, grp.size() <= 2);

        SafeToStopSetsCommandArg arg = new SafeToStopSetsCommandArg();

        arg.strategy(TestOwnersStrategy.NAME);

        try {
            executeTask(arg);

            fail("The answer of a faulty strategy must not be accepted");
        }
        catch (Exception e) {
            assertTrue("The rejection must be an unexpected error: " + e,
                X.hasCause(e, IgniteException.class));
            assertFalse("The rejection must not be a usage error: " + e,
                X.hasCause(e, IllegalArgumentException.class));

            String msg = causeChain(e);

            assertTrue(msg, msg.contains("The split computed by strategy \"" + TestOwnersStrategy.NAME
                + "\" was rejected."));
            assertTrue(msg, msg.contains("Reasons:"));
            assertTrue(msg, msg.contains("  - Cache group [" + CACHE_NAME + "]: affinity is "
                + CustomAffinityFunction.class.getName() + ", not RendezvousAffinityFunction"));
            assertTrue(msg, msg.contains("The error is in the logic of the strategy, not in the command options."));
        }
    }

    /**
     * A topology change between the snapshot and the verification makes the answer of the strategy no longer valid:
     * the message names the strategy and the reason, and carries no advice about the strategy logic.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testUnstableVerificationMessage() throws Exception {
        String reason = "The topology changed between the snapshot (topVer=1, minorTopVer=0) and the verification "
            + "(topVer=1, minorTopVer=1), run the command again when the topology is stable";

        IgniteException e = SafeToStopSetsTask.verificationFailed(
            new TestOwnersStrategy(),
            new SafeToStopSetsVerification(
                SafeToStopSetsVerification.Outcome.UNSTABLE,
                Collections.singletonList(reason),
                Collections.emptyList()));

        assertEquals(
            "The answer of strategy \"" + TestOwnersStrategy.NAME + "\" is no longer valid." + U.nl()
                + "Reasons:" + U.nl() + "  - " + reason,
            e.getMessage());
    }

    /**
     * When every cache group is excluded, there are no owners left to protect: the task fails closed instead of
     * printing the whole cluster as one group.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testAllGroupsExcludedFailsClosed() throws Exception {
        startGridsMultiThreaded(3);

        grid(0).createCache(new CacheConfiguration<>(NO_BACKUP_CACHE_NAME)
            .setCacheMode(PARTITIONED)
            .setBackups(0)
            .setPartitionLossPolicy(READ_WRITE_SAFE)
            .setAffinity(new RendezvousAffinityFunction(false, 32)));

        awaitPartitionMapExchange();

        SafeToStopSetsCommandArg arg = new SafeToStopSetsCommandArg();

        arg.noBackup(true);

        try {
            executeTask(arg);

            fail("Expected an user rejection");
        }
        catch (Exception e) {
            assertTrue("Expected IAE in cause chain: " + e, X.hasCause(e, IllegalArgumentException.class));

            String msg = X.cause(e, IllegalArgumentException.class).getMessage();

            assertTrue(msg, msg.contains("Nothing to compute"));
            assertTrue(msg, msg.contains(NO_BACKUP_CACHE_NAME));
            assertTrue(msg, msg.contains("without --no-backup"));
        }
    }

    /**
     * A cache group whose node filter excludes the coordinator has a descriptor on the coordinator, but the
     * coordinator does not start the group, so it cannot read the affinity assignment or the partition
     * distribution of the group. The job fails closed with the {@code not-ready} rejection (exit code 4) and names
     * the group. Answering for the groups the coordinator starts would miss the data of the filtered group and
     * could report the whole cluster as safe to stop.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testGroupNotStartedOnCoordinatorFailsClosed() throws Exception {
        startGrid(0);

        startGrid(1, cacheNode());
        startGrid(2, cacheNode());

        awaitPartitionMapExchange();

        // The group is created on a node that starts it: the coordinator knows the configuration but not the group.
        grid(1).createCache(new CacheConfiguration<>(FILTERED_CACHE_NAME)
            .setCacheMode(PARTITIONED)
            .setBackups(1)
            .setPartitionLossPolicy(READ_WRITE_SAFE)
            .setNodeFilter(cacheNodeFilter())
            .setAffinity(new RendezvousAffinityFunction(false, 32)));

        awaitPartitionMapExchange();

        assertNull("The coordinator must not start the filtered group", grid(0).cachex(FILTERED_CACHE_NAME));

        try {
            executeTask();

            fail("The answer must not ignore the group the coordinator does not start");
        }
        catch (Exception e) {
            assertTrue("Expected an unexpected error: " + e, X.hasCause(e, IgniteException.class));
            assertFalse("The rejection must not be a usage error: " + e,
                X.hasCause(e, IllegalArgumentException.class));

            String msg = causeChain(e);

            assertTrue(msg, msg.contains("not-ready:"));
            assertTrue(msg, msg.contains(FILTERED_CACHE_NAME));
        }
    }

    /**
     * A broken option of the command line is an user error found before the snapshot is taken: the job
     * fails with the usage-level marker instead of reading the cluster, so the answer does not depend on the
     * state of the cluster. An option the strategy does not declare is rejected in the same way, and the message
     * lists the name of the strategy and the options it does declare.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testStrategyOptionsAreCheckedBeforeTheSnapshot() throws Exception {
        startGridsMultiThreaded(2);

        SafeToStopSetsCommandArg malformed = new SafeToStopSetsCommandArg();

        malformed.strategyOptions(new String[] {"=1"});

        try {
            executeTask(malformed);

            fail("A malformed option must be an user error");
        }
        catch (Exception e) {
            assertTrue("Expected IAE in cause chain: " + e, X.hasCause(e, IllegalArgumentException.class));

            String msg = X.cause(e, IllegalArgumentException.class).getMessage();

            assertTrue(msg, msg.contains("has no name"));
            assertTrue(msg, msg.contains("'name' or 'name=value'"));
        }

        SafeToStopSetsCommandArg undeclared = new SafeToStopSetsCommandArg();

        undeclared.strategyOptions(new String[] {"foo"});

        try {
            executeTask(undeclared);

            fail("An undeclared option must be an user error");
        }
        catch (Exception e) {
            assertTrue("Expected IAE in cause chain: " + e, X.hasCause(e, IllegalArgumentException.class));

            String msg = X.cause(e, IllegalArgumentException.class).getMessage();

            assertTrue(msg, msg.contains("Option(s) [foo] are not supported by strategy"));
            assertTrue(msg, msg.contains(BackupsCountStrategy.NAME));
            assertTrue(msg, msg.contains("supported: []"));
        }
    }

    /**
     * The declared options of this run reach the strategy unchanged: the core checks the syntax and the names,
     * and carries the values to {@link SafeToStopSetsContext#strategyOptions()} without interpreting them. The
     * snapshot carries the options untouched, and a snapshot taken without options has an empty map, not
     * {@code null}.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testStrategyOptionsReachTheStrategy() throws Exception {
        startGridsMultiThreaded(3);

        createCache(2);

        awaitPartitionMapExchange();

        TestOptionsStrategy.reset();

        SafeToStopSetsCommandArg arg = new SafeToStopSetsCommandArg();

        arg.strategy(TestOptionsStrategy.NAME);
        arg.strategyOptions(new String[] {"baz", "bar=1"});

        SafeToStopSetsTaskResult res = executeTask(arg);

        assertNotNull(res);

        Map<String, String> expected = new LinkedHashMap<>();

        expected.put("bar", "1");
        expected.put("baz", "");

        assertEquals("The strategy must receive the options of the run, ordered by name",
            expected, TestOptionsStrategy.seenOptions());

        Map<String, String> opts = new LinkedHashMap<>();

        opts.put("baz", "");
        opts.put("bar", "1");

        assertEquals("The options of the run are carried to the snapshot as they are", opts,
            new SafeToStopSetsContextImpl(grid(0), false, opts, null).strategyOptions());

        assertTrue("A snapshot taken without options has an empty map",
            new SafeToStopSetsContextImpl(grid(0)).strategyOptions().isEmpty());
    }

    /**
     * @param e Exception to print.
     * @return The messages of the whole cause chain, one per line.
     */
    private static String causeChain(Throwable e) {
        StringBuilder chain = new StringBuilder();

        for (Throwable t : X.getThrowableList(e))
            chain.append(t).append('\n');

        return chain.toString();
    }

    /**
     * @param backups Number of backups for the test cache.
     */
    private void createCache(int backups) {
        grid(0).createCache(new CacheConfiguration<>(CACHE_NAME)
            .setCacheMode(PARTITIONED)
            .setBackups(backups)
            .setPartitionLossPolicy(READ_WRITE_SAFE)
            .setAffinity(new RendezvousAffinityFunction(false, 32)));
    }

    /**
     * Invokes the task on the coordinator only (the behavior of the command since 6.1).
     *
     * @return The task result.
     * @throws Exception If failed.
     */
    private SafeToStopSetsTaskResult executeTask() throws Exception {
        return executeTask(new SafeToStopSetsCommandArg());
    }

    /**
     * Invokes the task on the coordinator only (the behavior of the command since 6.1).
     *
     * @param arg Task argument.
     * @return The task result.
     * @throws Exception If failed.
     */
    private SafeToStopSetsTaskResult executeTask(SafeToStopSetsCommandArg arg) throws Exception {
        ClusterNode coordinator = grid(0).cluster().localNode();

        Collection<ClusterNode> nodes = Collections.singleton(coordinator);

        return CommandUtils.execute(null, grid(0), SafeToStopSetsTask.class, arg, nodes);
    }
}

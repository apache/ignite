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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.ignite.IgniteException;
import org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTaskResult.NodeInfo;
import org.apache.ignite.testframework.GridTestNode;
import org.junit.Test;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Tests the user-facing output of {@link SafeToStopSetsCommand#printResult}: the diagnostics header (topology
 * version, strategy identity, verification outcome with its reasons), the group listing with singletons
 * separated and the graceful-shutdown block, the sections printed only when the result declares them, and
 * the order of the groups and of the named sections. The refusal of a topology without server nodes is
 * covered here as well, because its exit code is part of the published command contract.
 */
public class SafeToStopSetsPrintResultSelfTest {
    /** Shape of a result whose section is not declared: a test that declares nothing must not carry a header. */
    private static final Map<String, String> NO_SECTIONS = Collections.emptyMap();

    /** Command under test. */
    private final SafeToStopSetsCommand cmd = new SafeToStopSetsCommand();

    /**
     * An {@code ownership} result prints the topology version, the strategy identity, the groups in a
     * stable order and the singletons in a separate block. A section the result does not declare — the
     * graceful shutdown, the exclusions, the caveats — carries no header at all.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testPrintResultOwnership() {
        SafeToStopSetsTaskResult res = result(
            Arrays.asList(Arrays.asList("a", "b"), singleton("c")),
            SafeToStopSetsVerification.Outcome.OWNERSHIP.name(),
            Collections.emptyList(), Collections.emptyList(), NO_SECTIONS, NO_SECTIONS);

        List<String> out = print(res);

        assertTrue(out.toString(), out.contains("Topology version: 7"));
        assertTrue(out.toString(), out.contains(
            "Strategy: backups-count [class=" + BackupsCountStrategy.class.getName() + "]"));
        assertTrue(out.toString(), out.contains("Verified: ownership"));
        assertTrue(out.toString(), out.contains("Groups (stop the nodes of one group at a time, then re-run this command):"));
        assertTrue(out.toString(), out.contains("  [1] a, b"));
        assertTrue(out.toString(), out.contains("Singletons (cannot be stopped together with any other node without data loss):"));
        assertTrue(out.toString(), out.contains("  c"));

        for (String hdr : Arrays.asList("Excluded cache groups", "State caveats", "stopped gracefully"))
            assertFalse(hdr + " must not be printed: " + out, out.stream().anyMatch(line -> line.contains(hdr)));
    }

    /**
     * A {@code configuration-only} result prints its outcome and every reason on its own line.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testPrintResultConfigOnly() {
        SafeToStopSetsTaskResult res = result(
            Arrays.asList(Arrays.asList("a", "b")),
            SafeToStopSetsVerification.Outcome.CONFIG_ONLY.name(),
            Arrays.asList("The partition owners were not read", "The ownership does not match the affinity"),
            Collections.emptyList(), NO_SECTIONS, NO_SECTIONS);

        List<String> out = print(res);

        assertTrue(out.toString(), out.contains("Verified: configuration-only"));
        assertTrue(out.toString(), out.contains("  Reason: The partition owners were not read"));
        assertTrue(out.toString(), out.contains("  Reason: The ownership does not match the affinity"));
    }

    /**
     * Groups are printed ordered by the consistent ID of their first node, independently of the order
     * the task returned them in.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testPrintResultGroupsAreOrdered() {
        // The first group holds the nodes with the larger consistent IDs.
        SafeToStopSetsTaskResult res = result(
            Arrays.asList(Arrays.asList("c", "d"), Arrays.asList("a", "b")),
            SafeToStopSetsVerification.Outcome.OWNERSHIP.name(),
            Collections.emptyList(), Collections.emptyList(), NO_SECTIONS, NO_SECTIONS);

        List<String> out = print(res);

        int first = out.indexOf("  [1] a, b");
        int second = out.indexOf("  [2] c, d");

        assertTrue("Group 1 must be the group whose first node has the smallest consistent ID", first >= 0 && first < second);
    }

    /**
     * Nodes being stopped gracefully are printed in a separate block.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testPrintResultGracefulShutdownNodes() {
        UUID killSet = UUID.randomUUID();

        SafeToStopSetsTaskResult res = result(
            Arrays.asList(singleton("a")),
            SafeToStopSetsVerification.Outcome.OWNERSHIP.name(),
            Collections.emptyList(), Collections.singletonList(killSet), NO_SECTIONS, NO_SECTIONS);

        List<String> out = print(res);

        assertTrue(out.toString(), out.contains("Nodes being stopped gracefully (excluded from the computation):"));
        assertTrue(out.toString(), out.contains("  " + killSet));
    }

    /**
     * The cache groups the answer does not cover are listed with the reason why, in the group name order: the
     * user must see both which data is outside the answer and why, whatever caused the exclusion.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testPrintResultListsExcludedGroups() {
        Map<String, String> excluded = new LinkedHashMap<>();

        excluded.put("cache-b", "has no backups");
        excluded.put("cache-a", "not covered by the strategy");

        SafeToStopSetsTaskResult res = result(
            Arrays.asList(Arrays.asList("a", "b")),
            SafeToStopSetsVerification.Outcome.OWNERSHIP.name(),
            Collections.emptyList(), Collections.emptyList(), excluded, NO_SECTIONS);

        List<String> out = print(res);

        assertTrue(out.toString(), out.contains("Excluded cache groups (not covered by this answer):"));

        int first = out.indexOf("  cache-a - not covered by the strategy");
        int second = out.indexOf("  cache-b - has no backups");

        assertTrue("The excluded groups are printed in the group name order: " + out, first >= 0 && first < second);
    }

    /**
     * A group whose topology state cannot be trusted is printed with the caveat text before the excluded groups:
     * the answer still covers the group, so the warning has to stand next to the answer, not next to the
     * exclusions. The order of the caveats is the group name order.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testPrintResultListsCaveats() {
        Map<String, String> caveats = new LinkedHashMap<>();

        caveats.put("cache-b", "rebalance: none - no data");
        caveats.put("cache-a", "loss-policy: ignore - loss is not tracked");

        SafeToStopSetsTaskResult res = result(
            Arrays.asList(Arrays.asList("a", "b")),
            SafeToStopSetsVerification.Outcome.OWNERSHIP.name(),
            Collections.emptyList(), Collections.emptyList(), NO_SECTIONS, caveats);

        List<String> out = print(res);

        int hdr = out.indexOf("State caveats (the answer relies on the topology state, verify before stopping):");

        assertTrue(out.toString(), hdr >= 0);

        int first = out.indexOf("  cache-a - loss-policy: ignore - loss is not tracked");
        int second = out.indexOf("  cache-b - rebalance: none - no data");

        assertTrue("The caveats are printed in the group name order: " + out, first > hdr && first < second);
    }

    /**
     * A topology without server nodes is an unexpected error of the cluster state, not a fallback to the
     * default node and not a usage error: the computation must not run on a client. The exit code of this
     * rejection is a published contract of the command.
     */
    @Test
    public void testNodesWithoutServersFails() {
        GridTestNode client = new GridTestNode(UUID.randomUUID()) {
            /** {@inheritDoc} */
            @Override public boolean isClient() {
                return true;
            }
        };

        try {
            cmd.nodes(Collections.singletonList(client), new SafeToStopSetsCommandArg());

            fail("Expected an unexpected error");
        }
        catch (IgniteException expected) {
            // No-op.
        }
    }

    /**
     * @param res Result to print.
     * @return The lines the command printed.
     */
    private List<String> print(SafeToStopSetsTaskResult res) {
        List<String> out = new ArrayList<>();

        cmd.printResult(new SafeToStopSetsCommandArg(), res, out::add);

        return out;
    }

    /**
     * @param id A consistent ID.
     * @return A singleton group with that ID.
     */
    private static List<String> singleton(String id) {
        return Collections.singletonList(id);
    }

    /**
     * Builds a result: the node of each group gets its consistent ID from the group contents in order.
     *
     * @param groups Groups of consistent IDs (the IDs are synthetic, one per node).
     * @param outcome Name of the verification outcome.
     * @param configOnlySafeReasons Reasons why a configuration-only result is safe.
     * @param gracefulShutdownNodes Kill set.
     * @param excludedGroups Cache groups excluded from the computation, mapped to the reason why.
     * @param caveats Cache groups whose topology state cannot be trusted, mapped to the caveat text.
     * @return The result.
     */
    private static SafeToStopSetsTaskResult result(
        List<List<String>> groups,
        String outcome,
        List<String> configOnlySafeReasons,
        List<UUID> gracefulShutdownNodes,
        Map<String, String> excludedGroups,
        Map<String, String> caveats
    ) {
        List<NodeInfo> nodes = new ArrayList<>();
        List<List<UUID>> nodeGrps = new ArrayList<>();

        for (List<String> grp : groups) {
            List<UUID> ids = new ArrayList<>(grp.size());

            for (String id : grp) {
                UUID nodeId = UUID.randomUUID();

                ids.add(nodeId);
                nodes.add(new NodeInfo(nodeId, id, "127.0.0.1"));
            }

            nodeGrps.add(ids);
        }

        return new SafeToStopSetsTaskResult(
            nodes,
            7,
            nodeGrps,
            outcome,
            configOnlySafeReasons,
            BackupsCountStrategy.NAME,
            BackupsCountStrategy.class.getName(),
            gracefulShutdownNodes,
            excludedGroups,
            caveats
        );
    }
}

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
import org.apache.ignite.internal.management.safestopsets.SafeToStopSetsTaskResult.NodeInfo;
import org.junit.Test;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Tests the user-facing output of {@link SafeToStopSetsCommand#printResult}: the diagnostics header (topology
 * version, strategy identity, the basis of the verification), the set listing with the node that cannot be
 * stopped without data loss separated and the graceful-shutdown block, the sections printed only when the
 * result declares them, and the order of the groups and of the named sections.
 */
public class SafeToStopSetsPrintResultSelfTest {
    /** Shape of a result whose section is not declared: a test that declares nothing must not carry a header. */
    private static final Map<String, String> NO_SECTIONS = Collections.emptyMap();

    /** Command under test. */
    private final SafeToStopSetsCommand cmd = new SafeToStopSetsCommand();

    /**
     * An {@code ownership} result prints the topology version, the strategy identity and the sets in a
     * stable order: a one-node set of a node that is not the only owner of a partition stays in the same list
     * and takes the next number. A section the result does not declare — the graceful shutdown, the exclusions,
     * the warnings — carries no header at all.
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
            "Strategy: backups-count [class=" + BackupsCountStrategy.class.getSimpleName() + "]"));
        assertTrue(out.toString(), out.contains("Verified: actual partition owners"));
        assertTrue(out.toString(), out.contains("Safe-to-stop sets (stop the nodes of one set at a time):"));
        assertTrue(out.toString(), out.contains("  [1] a, b"));
        assertTrue(out.toString(), out.contains("  [2] c"));
        assertFalse("No node cannot be stopped, output: " + out,
            out.contains("Nodes that cannot be stopped without data loss"));

        for (String hdr : Arrays.asList("Excluded caches or cache groups", "Partition distribution warnings",
            "stopped gracefully"))
            assertFalse(hdr + " must not be printed: " + out, out.stream().anyMatch(line -> line.contains(hdr)));
    }

    /**
     * A node that is the only owner of a partition is printed in a separate block after the sets, and its
     * set does not take a number. The sets keep their order and their numbering without the node.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testPrintResultSoleOwnerNodeIsSeparate() {
        SafeToStopSetsTaskResult res = result(
            Arrays.asList(singleton("a"), Arrays.asList("b", "c"), singleton("d")),
            SafeToStopSetsVerification.Outcome.OWNERSHIP.name(),
            Collections.emptyList(), Collections.emptyList(), NO_SECTIONS, NO_SECTIONS,
            Collections.singletonList("a"));

        List<String> out = print(res);

        String text = out.toString();

        int sets = out.indexOf("Safe-to-stop sets (stop the nodes of one set at a time):");
        int unsafe = out.indexOf("Nodes that cannot be stopped without data loss:");

        assertTrue(text, sets >= 0 && unsafe > sets);
        assertTrue(text, out.contains("  [1] b, c"));
        assertTrue(text, out.contains("  [2] d"));
        assertFalse("The unsafe node must not be numbered as a set: " + text, out.contains("[1] a"));
        assertTrue("The unsafe node must be printed after its block header: " + text,
            out.subList(unsafe, out.size()).contains("  a"));
        assertFalse("The unsafe node must be absent from the plain lines of the sets: " + text,
            out.subList(sets, unsafe).contains("  a"));
    }

    /**
     * An all-singletons result of a cluster whose nodes are not the only owners of a partition is printed as
     * numbered sets: a node from such a set is stopped without data loss, so the block of the sets keeps its
     * header and numbers.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testPrintResultAllSingletonsAreSets() {
        SafeToStopSetsTaskResult res = result(
            Arrays.asList(singleton("a"), singleton("b")),
            SafeToStopSetsVerification.Outcome.OWNERSHIP.name(),
            Collections.emptyList(), Collections.emptyList(), NO_SECTIONS, NO_SECTIONS);

        List<String> out = print(res);

        String text = out.toString();

        assertTrue(text, out.contains("Safe-to-stop sets (stop the nodes of one set at a time):"));
        assertTrue(text, out.contains("  [1] a"));
        assertTrue(text, out.contains("  [2] b"));
        assertFalse("No node cannot be stopped, output: " + text,
            text.contains("Nodes that cannot be stopped without data loss"));
    }

    /**
     * When every set is a node that is the only owner of a partition, the command prints no set list at all: the
     * header of the sets is omitted and every node is named in the block of the nodes that cannot be stopped
     * without data loss.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testPrintResultAllSingletonsAreUnsafeNodes() {
        SafeToStopSetsTaskResult res = result(
            Arrays.asList(singleton("a"), singleton("b")),
            SafeToStopSetsVerification.Outcome.OWNERSHIP.name(),
            Collections.emptyList(), Collections.emptyList(), NO_SECTIONS, NO_SECTIONS,
            Arrays.asList("a", "b"));

        List<String> out = print(res);

        String text = out.toString();

        assertFalse("The sets header must be omitted: " + text, text.contains("Safe-to-stop sets"));

        int unsafe = out.indexOf("Nodes that cannot be stopped without data loss:");

        assertTrue(text, unsafe >= 0);
        assertTrue(text, out.subList(unsafe, out.size()).contains("  a"));
        assertTrue(text, out.subList(unsafe, out.size()).contains("  b"));
    }

    /**
     * An {@code AFFINITY_PLACEMENT} result names the affinity placement and prints no reason, even when the result
     * carries the reasons why the answer is safe.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testPrintResultAffinityPlacement() {
        SafeToStopSetsTaskResult res = result(
            Arrays.asList(Arrays.asList("a", "b")),
            SafeToStopSetsVerification.Outcome.AFFINITY_PLACEMENT.name(),
            Arrays.asList("The partition distribution was not read", "The partition distribution does not match"),
            Collections.emptyList(), NO_SECTIONS, NO_SECTIONS);

        List<String> out = print(res);

        assertTrue(out.toString(), out.contains("Verified: partition affinity placement"));
        assertFalse("No reason line must be printed: " + out, out.stream().anyMatch(line -> line.contains("Reason:")));
        assertFalse("The owners header must not be printed: " + out,
            out.stream().anyMatch(line -> line.contains("Verified: actual partition owners")));
    }

    /**
     * Sets are printed ordered by the consistent ID of their first node, independently of the order
     * the task returned them in.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testPrintResultSetsAreOrdered() {
        // The first set holds the nodes with the larger consistent IDs.
        SafeToStopSetsTaskResult res = result(
            Arrays.asList(Arrays.asList("c", "d"), Arrays.asList("a", "b")),
            SafeToStopSetsVerification.Outcome.OWNERSHIP.name(),
            Collections.emptyList(), Collections.emptyList(), NO_SECTIONS, NO_SECTIONS);

        List<String> out = print(res);

        int first = out.indexOf("  [1] a, b");
        int second = out.indexOf("  [2] c, d");

        assertTrue("Set 1 must be the set whose first node has the smallest consistent ID", first >= 0 && first < second);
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

        assertTrue(out.toString(), out.contains("Excluded caches or cache groups:"));

        int first = out.indexOf("  cache-a - not covered by the strategy");
        int second = out.indexOf("  cache-b - has no backups");

        assertTrue("The excluded groups are printed in the group name order: " + out, first >= 0 && first < second);
    }

    /**
     * A group whose partition distribution does not describe the actual copies is printed with the warning text
     * before the excluded groups: the answer still covers the group, so the warning has to stand next to the
     * answer, not next to the exclusions. The order of the warnings is the group name order.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testPrintResultListsWarnings() {
        Map<String, String> warnings = new LinkedHashMap<>();

        warnings.put("cache-b", "rebalance: none - no data");
        warnings.put("cache-a", "loss-policy: ignore - loss is not tracked");

        SafeToStopSetsTaskResult res = result(
            Arrays.asList(Arrays.asList("a", "b")),
            SafeToStopSetsVerification.Outcome.OWNERSHIP.name(),
            Collections.emptyList(), Collections.emptyList(), NO_SECTIONS, warnings);

        List<String> out = print(res);

        int hdr = out.indexOf("Partition distribution warnings:");

        assertTrue(out.toString(), hdr >= 0);

        int first = out.indexOf("  cache-a - loss-policy: ignore - loss is not tracked");
        int second = out.indexOf("  cache-b - rebalance: none - no data");

        assertTrue("The warnings are printed in the group name order: " + out, first > hdr && first < second);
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
     * Builds a result without the nodes that cannot be stopped: the node of each group gets its consistent ID
     * from the group contents in order.
     *
     * @param groups Groups of consistent IDs (the IDs are synthetic, one per node).
     * @param outcome Name of the verification outcome.
     * @param affinityPlacementSafeReasons Reasons why an {@code AFFINITY_PLACEMENT} result is safe.
     * @param gracefulShutdownNodeIds Kill set.
     * @param excludedGroups Cache groups excluded from the computation, mapped to the reason why.
     * @param warnings Cache groups whose partition distribution does not describe the actual copies, mapped to the
     *      warning text.
     * @return The result.
     */
    private static SafeToStopSetsTaskResult result(
        List<List<String>> groups,
        String outcome,
        List<String> affinityPlacementSafeReasons,
        List<UUID> gracefulShutdownNodeIds,
        Map<String, String> excludedGroups,
        Map<String, String> warnings
    ) {
        return result(groups, outcome, affinityPlacementSafeReasons, gracefulShutdownNodeIds, excludedGroups, warnings,
            Collections.emptyList());
    }

    /**
     * Builds a result: the node of each group gets its consistent ID from the group contents in order.
     *
     * @param groups Groups of consistent IDs (the IDs are synthetic, one per node).
     * @param outcome Name of the verification outcome.
     * @param affinityPlacementSafeReasons Reasons why an {@code AFFINITY_PLACEMENT} result is safe.
     * @param gracefulShutdownNodeIds Kill set.
     * @param excludedGroups Cache groups excluded from the computation, mapped to the reason why.
     * @param warnings Cache groups whose partition distribution does not describe the actual copies, mapped to the
     *      warning text.
     * @param soleOwnerIds Consistent IDs of the nodes that are the only owner of a partition.
     * @return The result.
     */
    private static SafeToStopSetsTaskResult result(
        List<List<String>> groups,
        String outcome,
        List<String> affinityPlacementSafeReasons,
        List<UUID> gracefulShutdownNodeIds,
        Map<String, String> excludedGroups,
        Map<String, String> warnings,
        List<String> soleOwnerIds
    ) {
        List<NodeInfo> nodes = new ArrayList<>();
        List<List<UUID>> nodeGrps = new ArrayList<>();
        List<UUID> soleOwners = new ArrayList<>();

        for (List<String> grp : groups) {
            List<UUID> ids = new ArrayList<>(grp.size());

            for (String id : grp) {
                UUID nodeId = UUID.randomUUID();

                ids.add(nodeId);
                nodes.add(new NodeInfo(nodeId, id, "127.0.0.1"));

                if (soleOwnerIds.contains(id))
                    soleOwners.add(nodeId);
            }

            nodeGrps.add(ids);
        }

        return new SafeToStopSetsTaskResult(
            nodes,
            7,
            nodeGrps,
            outcome,
            affinityPlacementSafeReasons,
            BackupsCountStrategy.NAME,
            BackupsCountStrategy.class.getSimpleName(),
            gracefulShutdownNodeIds,
            excludedGroups,
            warnings,
            soleOwners
        );
    }
}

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

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.apache.ignite.cache.affinity.rendezvous.ClusterNodeAttributeColocatedBackupFilter;
import org.apache.ignite.cache.affinity.rendezvous.MdcAffinityBackupFilter;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.affinity.GridAffinityFunctionContextImpl;
import org.apache.ignite.testframework.GridTestNode;
import org.junit.Test;

import static org.apache.ignite.internal.IgniteNodeAttributes.ATTR_DATA_CENTER_ID;

/** Compare ordered partition assignments computed by the two builds on identical nodes. */
public class AffinityCompatibilityTest extends AbstractWireCompatibilityTest {
    /** Two cells, each spanning three nodes in each of two data centers. */
    private static final int NODES = 12;

    /** Backup placement policies supported by both builds. */
    private enum Placement {
        /** No backup filter. */
        PLAIN,

        /** All copies in the same cell. */
        CELLULAR,

        /** Same cell with equal copies per data center. */
        MDC
    }

    /** Plain Rendezvous, same-cell backups and same-cell backups evenly split across data centers. */
    @Test
    public void testAssignments() throws Exception {
        transfer(false, false, AffinityCompatibilityTest::assignments);
    }

    /** @return Number of partitions checked across the three configurations. */
    private static int assignments(RollingUpgradeNode ctx, Path dir, boolean write) throws Exception {
        List<String> rows = new ArrayList<>();

        for (Placement mode : Placement.values()) {
            for (int backups : List.of(1, 3))
                checkTopologies(mode, backups, rows);
        }

        Path file = dir.resolve("assignments");

        if (write)
            Files.write(file, rows);
        else {
            List<String> expected = Files.readAllLines(file);

            assertEquals(expected.size(), rows.size());

            for (int i = 0; i < rows.size(); i++)
                assertEquals(expected.get(i), rows.get(i));
        }

        return rows.size();
    }

    /** Rejoining with the same consistent ID must restore the original mapping despite the new UUID and order. */
    private static void checkTopologies(Placement mode, int backups, List<String> rows) {
        RendezvousAffinityFunction aff = new RendezvousAffinityFunction(false, 1024);
        ClusterNodeAttributeColocatedBackupFilter cell = new ClusterNodeAttributeColocatedBackupFilter("cell");

        if (mode == Placement.CELLULAR)
            aff.setAffinityBackupFilter(cell);
        else if (mode == Placement.MDC) {
            MdcAffinityBackupFilter mdc = new MdcAffinityBackupFilter(2, backups);

            aff.setAffinityBackupFilter((candidate, selected) -> cell.apply(candidate, selected) && mdc.apply(candidate, selected));
        }

        List<ClusterNode> nodes = new ArrayList<>();

        for (int i = 0; i < NODES; i++)
            nodes.add(node(i, i + 1));

        List<List<ClusterNode>> prev = null;
        List<List<Object>> original = new ArrayList<>();

        for (int step = 0; step < 3; step++) {
            if (step == 1)
                nodes.remove(0);
            else if (step == 2)
                nodes.add(node(0, NODES + step));

            AffinityTopologyVersion ver = new AffinityTopologyVersion(NODES + step);
            GridAffinityFunctionContextImpl top = new GridAffinityFunctionContextImpl(nodes, prev, null, ver, backups);
            List<List<ClusterNode>> assignment = aff.assignPartitions(top);
            Set<ClusterNode> primaries = new HashSet<>();

            assertEquals(aff.partitions(), assignment.size());

            for (int p = 0; p < assignment.size(); p++) {
                List<ClusterNode> owners = assignment.get(p);
                String key = mode + ":backups=" + backups + ":step=" + step + ":part=" + p;

                assertEquals(key, backups + 1, owners.size());
                assertEquals(key, owners.size(), new HashSet<>(owners).size());
                assertTrue(key, nodes.containsAll(owners));
                primaries.add(owners.get(0));

                if (mode != Placement.PLAIN)
                    assertEquals(key, 1L, owners.stream().map(n -> n.attribute("cell")).distinct().count());

                if (mode == Placement.MDC)
                    assertEquals(key, (backups + 1) / 2, owners.stream().filter(n -> "dc-0".equals(n.dataCenterId())).count());

                List<Object> ids = owners.stream().map(ClusterNode::consistentId).toList();

                if (step == 0)
                    original.add(ids);
                else if (step == 2)
                    assertEquals(key, original.get(p), ids);

                rows.add(key + ':' + ids);
            }

            assertEquals(new HashSet<>(nodes), primaries);
            prev = assignment;
        }
    }

    /** Stable identity and placement attributes, distinct discovery identity per join. */
    private static ClusterNode node(int idx, int order) {
        GridTestNode node = new GridTestNode(new UUID(1, order));

        node.setConsistentId("server-" + idx);
        node.order(order);
        node.addAttribute("cell", "cell-" + idx / 6);
        node.addAttribute(ATTR_DATA_CENTER_ID, "dc-" + idx % 2);

        return node;
    }
}

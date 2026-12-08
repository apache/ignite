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

package org.apache.ignite.compatibility.affinity;

import java.io.File;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.UUID;
import org.apache.ignite.Ignite;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.cache.CacheKeyConfiguration;
import org.apache.ignite.cache.affinity.Affinity;
import org.apache.ignite.cache.affinity.AffinityFunction;
import org.apache.ignite.cache.affinity.AffinityFunctionContext;
import org.apache.ignite.cache.affinity.AffinityKey;
import org.apache.ignite.cache.affinity.AffinityKeyMapped;
import org.apache.ignite.cache.affinity.AffinityUuid;
import org.apache.ignite.cache.affinity.rendezvous.ClusterNodeAttributeAffinityBackupFilter;
import org.apache.ignite.cache.affinity.rendezvous.ClusterNodeAttributeColocatedBackupFilter;
import org.apache.ignite.cache.affinity.rendezvous.MdcAffinityBackupFilter;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cluster.ClusterMetrics;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.compatibility.IgniteReleasedVersion;
import org.apache.ignite.compatibility.testframework.junits.IgniteCompatibilityAbstractTest;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.events.DiscoveryEvent;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteBiPredicate;
import org.apache.ignite.lang.IgniteProductVersion;
import org.apache.ignite.util.AttributeNodeFilter;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.apache.ignite.compatibility.IgniteReleasedVersion.VER_2_18_0;
import static org.apache.ignite.internal.IgniteNodeAttributes.ATTR_DATA_CENTER_ID;
import static org.apache.ignite.internal.IgniteNodeAttributes.ATTR_MACS;

/**
 * Checks that the current version distributes data in the same way as each released version. For each affinity configuration
 * that a release supports, a key gets the same partition, and a partition gets the same primary and backup nodes in the same order.
 * The same nodes let nodes of both versions find data in one place during a rolling upgrade. The same partitions also matter
 * for persistence: the data of a key is kept in the file of its partition, so after a cold upgrade the new version must look
 * for the key in the same file.
 * <p>
 * Inputs are the keys, node sets and affinity functions that the test passes to Ignite. A result is what Ignite returns for
 * them: the partition of a key or the nodes of a partition, under the description of the inputs. Inputs sit in version
 * blocks: a block holds the inputs that give their current result from its version on, and a release older than that
 * version skips the block. An input with a new class or field goes to the block of the next release, and
 * {@link AffinityCompatibilityCoverageTest} fails until it is there. A changed result fails the test for all releases.
 * Then add the new behavior as a new setting, or move the input to the block of a newer version to break compatibility
 * on purpose.
 */
@RunWith(Parameterized.class)
public class AffinityCompatibilityTest extends IgniteCompatibilityAbstractTest {
    /** Node attribute that groups nodes into cells. Each cell spans all data centers. */
    private static final String CELL = "CELL";

    /** Node attribute that groups nodes into availability zones. */
    private static final String ZONE = "AVAILABILITY_ZONE";

    /** Binary type whose affinity field is set in the cache configuration, as SQL does for a table with an affinity key. */
    private static final String CONFIGURED_KEY_TYPE = "TestConfiguredKey";

    /** */
    private static final int NODES = 12;

    /** */
    private static final int NODES_PER_CELL = 4;

    /** Fewer than the copies for the largest number of backups, so the zone filter runs out of zones and drops copies. */
    private static final int ZONES = 3;

    /** */
    private static final int DATA_CENTERS = 2;

    /** Nodes on one host. Such nodes are neighbors. */
    private static final int NODES_PER_HOST = 2;

    /** The number of copies must be divisible by {@link #DATA_CENTERS} for {@link MdcAffinityBackupFilter}. */
    private static final int[] BACKUPS = {1, 3};

    /** A key is mapped to a partition by different formulas for a power of two and for other numbers of partitions. */
    private static final int[] PARTITIONS = {1024, 1000};

    /** */
    private static final int KEYS_PER_TYPE = 100;

    /** Released Ignite version. */
    @Parameterized.Parameter
    public String oldVer;

    /** @return Test parameters. */
    @Parameterized.Parameters(name = "oldVer={0}")
    public static Collection<String> versions() {
        return IgniteReleasedVersion.since(VER_2_18_0);
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        stopAllGrids();

        super.afterTest();
    }

    /** The current version gives the same results as the release for the inputs of the release. */
    @Test
    public void testSameDistribution() throws Exception {
        Distribution released = releasedDistribution();
        Distribution cur = distribution(startGrid(0), IgniteProductVersion.fromString(oldVer));

        assertSameResults(released.partitionsOfKeys, cur.partitionsOfKeys);
        assertSameResults(released.nodesOfPartitions, cur.nodesOfPartitions);
    }

    /**
     * @param released Results of the release, by the description of the inputs.
     * @param cur Results of the current version, by the description of the inputs.
     */
    private static <V> void assertSameResults(Map<String, V> released, Map<String, V> cur) {
        for (String desc : released.keySet())
            assertEquals(desc, released.get(desc), cur.get(desc));

        for (String desc : cur.keySet())
            assertTrue("The release has no result for " + desc, released.containsKey(desc));
    }

    /** @return Distribution that a node of the released version calculates. */
    private Distribution releasedDistribution() throws Exception {
        File file = new File(U.defaultWorkDirectory(), "affinity-distribution.bin");

        try {
            startGrid(1, oldVer, cfg -> {/* No-op. */}, ign -> save(distribution(ign, ign.version()), file));

            stopAllGrids();

            return load(file);
        }
        finally {
            U.delete(file);
        }
    }

    /**
     * @param ign Node to map keys to partitions on.
     * @param ver Version whose inputs to use.
     * @return Results of the version.
     */
    private static Distribution distribution(Ignite ign, IgniteProductVersion ver) {
        return new Distribution(partitionsOfKeys(ign, ver), nodesOfPartitions(ver));
    }

    /**
     * @param ign Node to map keys to partitions on.
     * @param ver Version whose inputs to use.
     * @return Partition of each key, by the key and the number of partitions.
     */
    private static Map<String, Integer> partitionsOfKeys(Ignite ign, IgniteProductVersion ver) {
        Map<String, Object> keys = keys(ign, ver);
        Map<String, Integer> res = new LinkedHashMap<>();

        for (int parts : PARTITIONS) {
            String cacheName = "partitions-" + parts;

            ign.getOrCreateCache(new CacheConfiguration<>(cacheName)
                .setAffinity(new RendezvousAffinityFunction(false, parts))
                .setKeyConfiguration(new CacheKeyConfiguration(CONFIGURED_KEY_TYPE, "name")));

            Affinity<Object> aff = ign.affinity(cacheName);

            for (Map.Entry<String, Object> key : keys.entrySet())
                res.put(key.getKey() + ", partitions=" + parts, aff.partition(key.getValue()));
        }

        return res;
    }

    /**
     * Long and UUID keys are random, so all their bits vary and take part in the hash. {@link Random} with a seed gives the same
     * keys on any JVM.
     *
     * @param ign Node to build binary keys on.
     * @param ver Version whose inputs to use.
     * @return Keys by their description.
     */
    private static Map<String, Object> keys(Ignite ign, IgniteProductVersion ver) {
        Map<String, Object> res = new LinkedHashMap<>();

        if (atLeast(ver, "2.18.0")) {
            Random rnd = new Random(0);

            for (int i = 0; i < KEYS_PER_TYPE; i++) {
                res.put("Integer " + i, i);
                res.put("Long " + i, rnd.nextLong());
                res.put("String " + i, "key-" + i);
                res.put("UUID " + i, new UUID(rnd.nextLong(), rnd.nextLong()));
                res.put("byte[] " + i, ("key-" + i).getBytes(StandardCharsets.UTF_8));
                res.put("String[] " + i, new String[] {"key-" + i, "affinity-" + i});
                res.put("AffinityKey " + i, new AffinityKey<>(i, "affinity-" + i));
                res.put("AffinityKey without affinity key " + i, new AffinityKey<>(i));
                res.put("AffinityUuid " + i, new AffinityUuid("affinity-" + i));
                res.put("POJO " + i, new TestKey(i, "key-" + i));
                res.put("POJO with affinity field " + i, new TestAffinityKey(i, "affinity-" + i));
                res.put("BinaryObject " + i, binaryKey(ign, "TestBinaryKey", i));
                res.put("BinaryObject with configured affinity field " + i, binaryKey(ign, CONFIGURED_KEY_TYPE, i));
            }

            for (TestEnumKey key : TestEnumKey.values())
                res.put("Enum " + key, key);
        }

        return res;
    }

    /**
     * @param ign Node to build the binary object on.
     * @param type Binary type name.
     * @param i Key index.
     * @return Binary object with the {@code id} and {@code name} fields.
     */
    private static BinaryObject binaryKey(Ignite ign, String type, int i) {
        return ign.binary().builder(type).setField("id", i).setField("name", "key-" + i).build();
    }

    /**
     * @param ver Version whose inputs to use.
     * @return Consistent IDs of the primary and backup nodes of each partition, by the description of the inputs and the partition.
     */
    private static Map<String, List<String>> nodesOfPartitions(IgniteProductVersion ver) {
        Map<String, List<String>> res = new LinkedHashMap<>();
        List<ClusterNode> nodes = nodes();

        for (Map.Entry<String, List<ClusterNode>> nodeSet : nodeSets(nodes, ver).entrySet()) {
            for (int backups : BACKUPS) {
                for (Map.Entry<String, RendezvousAffinityFunction> aff : functions(backups, ver).entrySet()) {
                    String desc = nodeSet.getKey() + ", " + aff.getKey() + ", backups=" + backups;

                    res.putAll(assignment(desc, aff.getValue(), nodeSet.getValue(), backups));
                }
            }
        }

        if (atLeast(ver, "2.18.0"))
            res.putAll(assignment("replicated", new RendezvousAffinityFunction(), nodes, Integer.MAX_VALUE));

        return res;
    }

    /**
     * @param desc Description of the inputs.
     * @param aff Affinity function.
     * @param nodes Nodes that the function gets.
     * @param backups Number of backups.
     * @return Consistent IDs of the primary and backup nodes of each partition, by the description of the inputs and the partition.
     */
    private static Map<String, List<String>> assignment(String desc, AffinityFunction aff, List<ClusterNode> nodes, int backups) {
        List<List<ClusterNode>> nodesByPart = aff.assignPartitions(new TestContext(nodes, backups));
        Map<String, List<String>> res = new LinkedHashMap<>();

        for (int part = 0; part < nodesByPart.size(); part++) {
            List<String> ids = new ArrayList<>();

            for (ClusterNode node : nodesByPart.get(part))
                ids.add(node.consistentId().toString());

            res.put(desc + ", partition=" + part, ids);
        }

        return res;
    }

    /** @return Nodes with the identity and the attributes that the affinity functions use. */
    private static List<ClusterNode> nodes() {
        List<ClusterNode> res = new ArrayList<>();

        for (int i = 0; i < NODES; i++) {
            Map<String, String> attrs = new HashMap<>();

            attrs.put(CELL, "cell-" + i / NODES_PER_CELL);
            attrs.put(ZONE, "zone-" + i % ZONES);
            attrs.put(ATTR_DATA_CENTER_ID, "dc-" + i % DATA_CENTERS);
            attrs.put(ATTR_MACS, "host-" + i / NODES_PER_HOST);

            res.add(new TestNode(i, attrs));
        }

        return res;
    }

    /**
     * An affinity function gets only the nodes that are in the topology and pass the node filter of the cache.
     * Without a data center, a cell has two nodes, fewer than the copies for the largest number of backups, so the cell
     * filter drops copies. The MDC filter gives each data center an equal share of the copies, so it places only the share
     * of the remaining one and drops the rest.
     * The nodes of one cell are on two hosts, fewer than the copies for the largest number of backups,
     * so {@code excludeNeighbors} places the remaining copies on neighbors.
     *
     * @param nodes All nodes.
     * @param ver Version whose inputs to use.
     * @return Nodes that an affinity function gets, by their description.
     */
    private static Map<String, List<ClusterNode>> nodeSets(List<ClusterNode> nodes, IgniteProductVersion ver) {
        Map<String, List<ClusterNode>> res = new LinkedHashMap<>();

        if (atLeast(ver, "2.18.0")) {
            List<ClusterNode> withoutDc1 = new ArrayList<>();
            List<ClusterNode> cell0 = new ArrayList<>();
            AttributeNodeFilter cell0Filter = new AttributeNodeFilter(CELL, "cell-0");

            for (ClusterNode node : nodes) {
                if (!"dc-1".equals(node.attribute(ATTR_DATA_CENTER_ID)))
                    withoutDc1.add(node);

                if (cell0Filter.apply(node))
                    cell0.add(node);
            }

            res.put("all nodes", nodes);
            res.put("dc-1 left", withoutDc1);
            res.put("node filter by cell", cell0);
        }

        return res;
    }

    /**
     * @param backups Number of backups.
     * @param ver Version whose inputs to use.
     * @return Affinity functions by their description.
     */
    private static Map<String, RendezvousAffinityFunction> functions(int backups, IgniteProductVersion ver) {
        Map<String, RendezvousAffinityFunction> res = new LinkedHashMap<>();

        if (atLeast(ver, "2.18.0")) {
            res.put("default", new RendezvousAffinityFunction());
            res.put("partitions=1000", new RendezvousAffinityFunction(false, 1000));
            res.put("excludeNeighbors", new RendezvousAffinityFunction(true));
            res.put("legacy zone filter", new RendezvousAffinityFunction()
                .setBackupFilter((primary, node) -> !Objects.equals(primary.attribute(ZONE), node.attribute(ZONE))));
            res.put("zones", withFilter(new ClusterNodeAttributeAffinityBackupFilter(ZONE)));
            res.put("zones and excludeNeighbors", withFilter(new ClusterNodeAttributeAffinityBackupFilter(ZONE)).setExcludeNeighbors(true));
            res.put("data center zones", withFilter(new ClusterNodeAttributeAffinityBackupFilter(ATTR_DATA_CENTER_ID, ZONE)));
            res.put("cells", withFilter(new ClusterNodeAttributeColocatedBackupFilter(CELL)));
            res.put("data center cells", withFilter(new ClusterNodeAttributeColocatedBackupFilter(ATTR_DATA_CENTER_ID)));
            res.put("MDC", withFilter(new MdcAffinityBackupFilter(DATA_CENTERS, backups)));
        }

        return res;
    }

    /**
     * {@link AffinityCompatibilityCoverageTest} looks for the classes and fields of the affinity package in these objects.
     * An MDC backup filter is built for a number of backups, so the functions are built for each number.
     *
     * @param ign Node to build binary keys on.
     * @param ver Version whose inputs to use.
     * @return Keys, and affinity functions with their affinity backup filters, of the version blocks up to the version.
     */
    static List<Object> keysAndFunctions(Ignite ign, IgniteProductVersion ver) {
        List<Object> res = new ArrayList<>(keys(ign, ver).values());

        for (int backups : BACKUPS) {
            for (RendezvousAffinityFunction aff : functions(backups, ver).values()) {
                res.add(aff);

                if (aff.getAffinityBackupFilter() != null)
                    res.add(aff.getAffinityBackupFilter());
            }
        }

        return res;
    }

    /**
     * A released node does not have the classes added after the release, so it must not create the inputs of later versions.
     *
     * @param ver Version whose inputs to use.
     * @param since Version from which the inputs of a block give their current results.
     * @return {@code true} if {@code ver} is {@code since} or later.
     */
    private static boolean atLeast(IgniteProductVersion ver, String since) {
        return ver.compareToIgnoreTimestamp(IgniteProductVersion.fromString(since)) >= 0;
    }

    /** */
    private static RendezvousAffinityFunction withFilter(IgniteBiPredicate<ClusterNode, List<ClusterNode>> filter) {
        return new RendezvousAffinityFunction().setAffinityBackupFilter(filter);
    }

    /** */
    private static void save(Distribution distribution, File file) {
        try (ObjectOutputStream out = new ObjectOutputStream(Files.newOutputStream(file.toPath()))) {
            out.writeObject(distribution);
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    /** */
    private static Distribution load(File file) throws Exception {
        try (ObjectInputStream in = new ObjectInputStream(Files.newInputStream(file.toPath()))) {
            return (Distribution)in.readObject();
        }
    }

    /** Results of one version. */
    private static class Distribution implements Serializable {
        /** */
        private static final long serialVersionUID = 0L;

        /** Partition of each key, by the key and the number of partitions. */
        private final Map<String, Integer> partitionsOfKeys;

        /** Consistent IDs of the primary and backup nodes of each partition, by the description of the inputs and the partition. */
        private final Map<String, List<String>> nodesOfPartitions;

        /** */
        private Distribution(Map<String, Integer> partitionsOfKeys, Map<String, List<String>> nodesOfPartitions) {
            this.partitionsOfKeys = partitionsOfKeys;
            this.nodesOfPartitions = nodesOfPartitions;
        }
    }

    /** Key of a user class. */
    private static class TestKey {
        /** */
        private final int id;

        /** */
        private final String name;

        /** */
        private TestKey(int id, String name) {
            this.id = id;
            this.name = name;
        }
    }

    /** Key of a user class with an affinity field. */
    private static class TestAffinityKey {
        /** */
        private final int id;

        /** */
        @AffinityKeyMapped
        private final String affKey;

        /** */
        private TestAffinityKey(int id, String affKey) {
            this.id = id;
            this.affKey = affKey;
        }
    }

    /** Key of a user enum. */
    private enum TestEnumKey {
        /** */
        ONE,

        /** */
        TWO,

        /** */
        THREE
    }

    /** Node built from public interfaces only, so the released version runs the same test code. */
    private static class TestNode implements ClusterNode {
        /** */
        private final int idx;

        /** */
        private final Map<String, String> attrs;

        /** */
        private TestNode(int idx, Map<String, String> attrs) {
            this.idx = idx;
            this.attrs = attrs;
        }

        /** {@inheritDoc} */
        @Override public UUID id() {
            return new UUID(0, idx);
        }

        /** {@inheritDoc} */
        @Override public Object consistentId() {
            return "node-" + idx;
        }

        /** {@inheritDoc} */
        @SuppressWarnings("unchecked")
        @Override public <T> T attribute(String name) {
            return (T)attrs.get(name);
        }

        /** {@inheritDoc} */
        @Override public ClusterMetrics metrics() {
            return null;
        }

        /** {@inheritDoc} */
        @Override public Map<String, Object> attributes() {
            return Collections.unmodifiableMap(attrs);
        }

        /** {@inheritDoc} */
        @Override public Collection<String> addresses() {
            return Collections.emptyList();
        }

        /** {@inheritDoc} */
        @Override public Collection<String> hostNames() {
            return Collections.emptyList();
        }

        /** {@inheritDoc} */
        @Override public long order() {
            return idx;
        }

        /** {@inheritDoc} */
        @Override public IgniteProductVersion version() {
            return null;
        }

        /** {@inheritDoc} */
        @Override public boolean isLocal() {
            return false;
        }

        /** {@inheritDoc} */
        @Override public boolean isClient() {
            return false;
        }
    }

    /** Context of the first assignment: no previous assignment and no discovery event. */
    private static class TestContext implements AffinityFunctionContext {
        /** */
        private final List<ClusterNode> nodes;

        /** */
        private final int backups;

        /** */
        private TestContext(List<ClusterNode> nodes, int backups) {
            this.nodes = nodes;
            this.backups = backups;
        }

        /** {@inheritDoc} */
        @Override public List<ClusterNode> previousAssignment(int part) {
            return null;
        }

        /** {@inheritDoc} */
        @Override public int backups() {
            return backups;
        }

        /** {@inheritDoc} */
        @Override public List<ClusterNode> currentTopologySnapshot() {
            return nodes;
        }

        /** {@inheritDoc} */
        @Override public AffinityTopologyVersion currentTopologyVersion() {
            return new AffinityTopologyVersion(1);
        }

        /** {@inheritDoc} */
        @Override public DiscoveryEvent discoveryEvent() {
            return null;
        }
    }
}

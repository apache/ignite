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
import java.lang.reflect.Modifier;
import java.nio.file.Files;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import com.google.common.reflect.ClassPath;
import org.apache.ignite.Ignite;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.cache.CacheKeyConfiguration;
import org.apache.ignite.cache.affinity.Affinity;
import org.apache.ignite.cache.affinity.AffinityFunction;
import org.apache.ignite.cache.affinity.AffinityKey;
import org.apache.ignite.cache.affinity.AffinityKeyMapped;
import org.apache.ignite.cache.affinity.rendezvous.ClusterNodeAttributeAffinityBackupFilter;
import org.apache.ignite.cache.affinity.rendezvous.ClusterNodeAttributeColocatedBackupFilter;
import org.apache.ignite.cache.affinity.rendezvous.MdcAffinityBackupFilter;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.compatibility.IgniteReleasedVersion;
import org.apache.ignite.compatibility.testframework.junits.IgniteCompatibilityAbstractTest;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.internal.IgniteVersionUtils;
import org.apache.ignite.internal.cluster.DetachedClusterNode;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.affinity.GridAffinityFunctionContextImpl;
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
 * Checks that a released version and the current version distribute data in the same way: a key gets the same partition,
 * and a partition gets the same primary and backup nodes in the same order.
 * Otherwise, nodes of different versions in one cluster expect the same data on different nodes.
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

    /** Distribution calculated by the released version is the same as the distribution calculated by the current one. */
    @Test
    public void testSameDistribution() throws Exception {
        File exportFile = new File(U.defaultWorkDirectory(), "affinity-distribution.bin");

        try {
            startGrid(1, oldVer, cfg -> {/* No-op. */}, ign -> export(distribution(ign, ign.version()), exportFile));

            stopAllGrids();

            Map<String, Object> exp = read(exportFile);
            Map<String, Object> act = distribution(startGrid(0), IgniteProductVersion.fromString(oldVer));

            assertEquals(exp.size(), act.size());

            for (Map.Entry<String, Object> e : act.entrySet())
                assertEquals(e.getKey(), exp.get(e.getKey()), e.getValue());
        }
        finally {
            U.delete(exportFile);
        }
    }

    /**
     * Fails when the affinity package has a function or backup filter class that {@link #functions} does not create.
     * The current version creates every function, including one that no release has yet.
     */
    @Test
    public void testAllAffinityClassesChecked() throws Exception {
        Set<Class<?>> checked = new HashSet<>();

        for (int backups : BACKUPS) {
            for (RendezvousAffinityFunction aff : functions(backups, IgniteVersionUtils.VER).values()) {
                checked.add(aff.getClass());

                if (aff.getAffinityBackupFilter() != null)
                    checked.add(aff.getAffinityBackupFilter().getClass());
            }
        }

        Set<Class<?>> notChecked = ClassPath.from(AffinityFunction.class.getClassLoader())
            .getTopLevelClassesRecursive(AffinityFunction.class.getPackage().getName()).stream()
            .map(ClassPath.ClassInfo::load)
            .filter(c -> AffinityFunction.class.isAssignableFrom(c) || IgniteBiPredicate.class.isAssignableFrom(c))
            .filter(c -> !c.isInterface() && !Modifier.isAbstract(c.getModifiers()))
            .filter(c -> !checked.contains(c))
            .collect(Collectors.toSet());

        assertTrue("Add to functions() with the first version that has them: " + notChecked, notChecked.isEmpty());
    }

    /**
     * @param ign Node to calculate partitions of keys on.
     * @param ver Version of the node that calculates the distribution.
     * @return Partitions of keys and nodes of partitions by their description.
     */
    private static Map<String, Object> distribution(Ignite ign, IgniteProductVersion ver) {
        Map<String, Object> res = new LinkedHashMap<>();

        for (int parts : PARTITIONS) {
            String cacheName = "partitions-" + parts;

            ign.getOrCreateCache(new CacheConfiguration<>(cacheName)
                .setAffinity(new RendezvousAffinityFunction(false, parts))
                .setKeyConfiguration(new CacheKeyConfiguration(CONFIGURED_KEY_TYPE, "name")));

            Affinity<Object> aff = ign.affinity(cacheName);

            keys(ign).forEach((name, key) -> res.put(name + ", partitions=" + parts, aff.partition(key)));
        }

        List<ClusterNode> nodes = IntStream.range(0, NODES).mapToObj(AffinityCompatibilityTest::node).collect(Collectors.toList());

        for (Map.Entry<String, List<ClusterNode>> top : topologies(nodes).entrySet()) {
            for (int backups : BACKUPS) {
                functions(backups, ver).forEach((name, aff) ->
                    addAssignment(res, top.getKey() + ", " + name + ", backups=" + backups, aff, top.getValue(), backups));
            }
        }

        List<ClusterNode> twoHosts = nodes.subList(0, 2 * NODES_PER_HOST);

        addAssignment(res, "excludeNeighbors, not enough hosts", new RendezvousAffinityFunction(true), twoHosts, twoHosts.size() - 1);
        addAssignment(res, "replicated", new RendezvousAffinityFunction(), nodes, Integer.MAX_VALUE);

        return res;
    }

    /**
     * @param ign Node to build binary objects on.
     * @return Keys by their description. Random keys are the same on any JVM because {@link Random} with a seed gives the same sequence.
     */
    private static Map<String, Object> keys(Ignite ign) {
        Map<String, Object> keys = new LinkedHashMap<>();
        Random rnd = new Random(0);

        for (int i = 0; i < KEYS_PER_TYPE; i++) {
            keys.put("Integer " + i, i);
            keys.put("Long " + i, rnd.nextLong());
            keys.put("String " + i, "key-" + i);
            keys.put("UUID " + i, new UUID(rnd.nextLong(), rnd.nextLong()));
            keys.put("AffinityKey " + i, new AffinityKey<>(i, "affinity-" + i));
            keys.put("POJO " + i, new TestKey(i, "key-" + i));
            keys.put("POJO with affinity field " + i, new TestAffinityKey(i, "affinity-" + i));
            keys.put("BinaryObject " + i, binaryKey(ign, "TestBinaryKey", i));
            keys.put("BinaryObject with configured affinity field " + i, binaryKey(ign, CONFIGURED_KEY_TYPE, i));
        }

        return keys;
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
     * @param idx Node index.
     * @return Node with the identity and the attributes that the affinity functions use.
     */
    private static ClusterNode node(int idx) {
        Map<String, Object> attrs = new HashMap<>();

        attrs.put(CELL, "cell-" + idx / NODES_PER_CELL);
        attrs.put(ZONE, "zone-" + idx % ZONES);
        attrs.put(ATTR_DATA_CENTER_ID, "dc-" + idx % DATA_CENTERS);
        attrs.put(ATTR_MACS, "host-" + idx / NODES_PER_HOST);

        return new DetachedClusterNode("node-" + idx, attrs);
    }

    /**
     * An affinity function gets only the nodes that are in the topology and pass the node filter of the cache.
     * Without a data center, cells and data centers have fewer nodes than copies, and the cell and MDC filters drop copies.
     *
     * @param nodes All nodes.
     * @return Nodes that an affinity function gets, by their description.
     */
    private static Map<String, List<ClusterNode>> topologies(List<ClusterNode> nodes) {
        Map<String, List<ClusterNode>> res = new LinkedHashMap<>();

        res.put("all nodes", nodes);
        res.put("dc-1 left", nodes.stream().filter(n -> !"dc-1".equals(n.attribute(ATTR_DATA_CENTER_ID))).collect(Collectors.toList()));
        res.put("node filter by cell", nodes.stream().filter(new AttributeNodeFilter(CELL, "cell-0")::apply).collect(Collectors.toList()));

        return res;
    }

    /**
     * @param backups Number of backups.
     * @param ver Version of the node that creates the functions.
     * @return Affinity functions by their description.
     */
    private static Map<String, RendezvousAffinityFunction> functions(int backups, IgniteProductVersion ver) {
        Map<String, RendezvousAffinityFunction> res = new LinkedHashMap<>();

        add(res, ver, "2.18.0", "default", RendezvousAffinityFunction::new);
        add(res, ver, "2.18.0", "excludeNeighbors", () -> new RendezvousAffinityFunction(true));
        add(res, ver, "2.18.0", "zones", () -> withFilter(new ClusterNodeAttributeAffinityBackupFilter(ZONE)));
        add(res, ver, "2.18.0", "data center zones",
            () -> withFilter(new ClusterNodeAttributeAffinityBackupFilter(ATTR_DATA_CENTER_ID, ZONE)));
        add(res, ver, "2.18.0", "cells", () -> withFilter(new ClusterNodeAttributeColocatedBackupFilter(CELL)));
        add(res, ver, "2.18.0", "MDC", () -> withFilter(new MdcAffinityBackupFilter(DATA_CENTERS, backups)));

        return res;
    }

    /**
     * Adds the function if the node version has its classes.
     * A released node does not have classes added after the release and fails to create such a function.
     *
     * @param res Functions by their description.
     * @param ver Version of the node that creates the functions.
     * @param since Version from which a node has the classes of the function.
     * @param name Description of the function.
     * @param aff Creates the function.
     */
    private static void add(Map<String, RendezvousAffinityFunction> res, IgniteProductVersion ver, String since, String name,
        Supplier<RendezvousAffinityFunction> aff) {
        if (ver.compareToIgnoreTimestamp(IgniteProductVersion.fromString(since)) >= 0)
            res.put(name, aff.get());
    }

    /** */
    private static RendezvousAffinityFunction withFilter(IgniteBiPredicate<ClusterNode, List<ClusterNode>> filter) {
        return new RendezvousAffinityFunction().setAffinityBackupFilter(filter);
    }

    /**
     * @param res Distribution to add the primary and backup nodes of each partition to.
     * @param name Description of the affinity function.
     * @param aff Affinity function.
     * @param nodes Nodes.
     * @param backups Number of backups.
     */
    private static void addAssignment(Map<String, Object> res, String name, AffinityFunction aff, List<ClusterNode> nodes, int backups) {
        List<List<ClusterNode>> assignment = aff.assignPartitions(
            new GridAffinityFunctionContextImpl(nodes, null, null, new AffinityTopologyVersion(1), backups));

        for (int part = 0; part < assignment.size(); part++) {
            res.put(name + ", partition=" + part,
                assignment.get(part).stream().map(ClusterNode::consistentId).collect(Collectors.toList()));
        }
    }

    /** */
    private static void export(Map<String, Object> distribution, File file) {
        try (ObjectOutputStream out = new ObjectOutputStream(Files.newOutputStream(file.toPath()))) {
            out.writeObject(distribution);
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    /** */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> read(File file) throws Exception {
        try (ObjectInputStream in = new ObjectInputStream(Files.newInputStream(file.toPath()))) {
            return (Map<String, Object>)in.readObject();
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
}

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
import java.lang.reflect.Array;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.net.URL;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import com.google.common.reflect.ClassPath;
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
import org.apache.ignite.internal.IgniteVersionUtils;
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
 * Each case has the version from which it gives its current distribution, and a release older than that version skips the case.
 * A new class or setting gets a case with the version of the next release. A changed distribution of an existing case fails
 * the test for all releases. Then add the new behavior as a new setting, or raise the version of the case to break
 * compatibility on purpose.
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
     * Fails when no case uses a class of the affinity package, or when a setting of such a class has the default value in all cases.
     * Either way, the test does not compare the class or the setting.
     * The current version creates every case, including one that no release has yet.
     */
    @Test
    public void testAllClassesAndSettingsChecked() throws Exception {
        List<Object> used = new ArrayList<>(keys(startGrid(0), IgniteVersionUtils.VER).values());

        for (int backups : BACKUPS) {
            for (RendezvousAffinityFunction aff : functions(backups, IgniteVersionUtils.VER).values()) {
                used.add(aff);

                if (aff.getAffinityBackupFilter() != null)
                    used.add(aff.getAffinityBackupFilter());
            }
        }

        URL productClasses = location(AffinityFunction.class);
        Set<String> notChecked = new TreeSet<>();

        for (ClassPath.ClassInfo info : ClassPath.from(AffinityFunction.class.getClassLoader())
            .getTopLevelClassesRecursive(AffinityFunction.class.getPackage().getName())) {
            Class<?> cls = info.load();

            if (cls.isInterface() || Modifier.isAbstract(cls.getModifiers()) || !productClasses.equals(location(cls)))
                continue;

            List<Object> objs = used.stream().filter(o -> o.getClass() == cls).collect(Collectors.toList());

            if (objs.isEmpty())
                notChecked.add(cls.getSimpleName());
            else
                notChecked.addAll(defaultSettings(cls, objs));
        }

        assertTrue("Add a case for each class or setting, with the first version that has it: " + notChecked, notChecked.isEmpty());
    }

    /**
     * @param cls Class.
     * @return Jar or directory of the class. Tests of the affinity package are in the same package, but in another location.
     */
    private static URL location(Class<?> cls) {
        return cls.getProtectionDomain().getCodeSource().getLocation();
    }

    /**
     * @param cls Class.
     * @param objs Objects of the class.
     * @return Settings of the class that have the default value in all objects. The default value is the value of a new object
     *      if the class has a public constructor without parameters, and {@code null}, 0 or {@code false} otherwise.
     */
    private static List<String> defaultSettings(Class<?> cls, List<Object> objs) throws Exception {
        Object dflt = Arrays.stream(cls.getConstructors()).anyMatch(c -> c.getParameterCount() == 0)
            ? cls.getConstructor().newInstance()
            : null;

        List<String> res = new ArrayList<>();

        for (Class<?> c = cls; c != Object.class; c = c.getSuperclass()) {
            for (Field f : c.getDeclaredFields()) {
                if (Modifier.isStatic(f.getModifiers()) || Modifier.isTransient(f.getModifiers()))
                    continue;

                f.setAccessible(true);

                Object dfltVal = dflt != null ? f.get(dflt) : Array.get(Array.newInstance(f.getType(), 1), 0);

                boolean changed = false;

                for (Object obj : objs)
                    changed |= !Objects.deepEquals(f.get(obj), dfltVal);

                if (!changed)
                    res.add(cls.getSimpleName() + "." + f.getName());
            }
        }

        return res;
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

            keys(ign, ver).forEach((name, key) -> res.put(name + ", partitions=" + parts, aff.partition(key)));
        }

        List<ClusterNode> nodes = IntStream.range(0, NODES).mapToObj(AffinityCompatibilityTest::node).collect(Collectors.toList());

        for (Map.Entry<String, List<ClusterNode>> top : topologies(nodes, ver).entrySet()) {
            for (int backups : BACKUPS) {
                functions(backups, ver).forEach((name, aff) ->
                    addAssignment(res, top.getKey() + ", " + name + ", backups=" + backups, aff, top.getValue(), backups));
            }
        }

        if (has(ver, "2.18.0"))
            addAssignment(res, "replicated", new RendezvousAffinityFunction(), nodes, Integer.MAX_VALUE);

        return res;
    }

    /**
     * @param ign Node to build binary objects on.
     * @param ver Version of the node that calculates the distribution.
     * @return Keys by their description.
     */
    private static Map<String, Object> keys(Ignite ign, IgniteProductVersion ver) {
        Map<String, IntFunction<Object>> types = new LinkedHashMap<>();

        add(types, ver, "2.18.0", "Integer", () -> i -> i);
        add(types, ver, "2.18.0", "Long", () -> random(Random::nextLong));
        add(types, ver, "2.18.0", "String", () -> i -> "key-" + i);
        add(types, ver, "2.18.0", "UUID", () -> random(rnd -> new UUID(rnd.nextLong(), rnd.nextLong())));
        add(types, ver, "2.18.0", "AffinityKey", () -> i -> new AffinityKey<>(i, "affinity-" + i));
        add(types, ver, "2.18.0", "AffinityUuid", () -> i -> new AffinityUuid("affinity-" + i));
        add(types, ver, "2.18.0", "POJO", () -> i -> new TestKey(i, "key-" + i));
        add(types, ver, "2.18.0", "POJO with affinity field", () -> i -> new TestAffinityKey(i, "affinity-" + i));
        add(types, ver, "2.18.0", "BinaryObject", () -> i -> binaryKey(ign, "TestBinaryKey", i));
        add(types, ver, "2.18.0", "BinaryObject with configured affinity field", () -> i -> binaryKey(ign, CONFIGURED_KEY_TYPE, i));

        Map<String, Object> keys = new LinkedHashMap<>();

        types.forEach((type, key) -> IntStream.range(0, KEYS_PER_TYPE).forEach(i -> keys.put(type + " " + i, key.apply(i))));

        return keys;
    }

    /**
     * Random keys are the same on any JVM because {@link Random} with a seed gives the same sequence.
     *
     * @param key Creates a key from the random generator.
     * @return Keys created from a random generator with a fixed seed.
     */
    private static IntFunction<Object> random(Function<Random, Object> key) {
        Random rnd = new Random(0);

        return i -> key.apply(rnd);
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

        return new TestNode(idx, attrs);
    }

    /**
     * An affinity function gets only the nodes that are in the topology and pass the node filter of the cache.
     * Without a data center, cells and data centers have fewer nodes than copies, and the cell and MDC filters drop copies.
     * The nodes of one cell are on two hosts, fewer than the copies for the largest number of backups,
     * so {@code excludeNeighbors} places the remaining copies on neighbors.
     *
     * @param nodes All nodes.
     * @param ver Version of the node that calculates the distribution.
     * @return Nodes that an affinity function gets, by their description.
     */
    private static Map<String, List<ClusterNode>> topologies(List<ClusterNode> nodes, IgniteProductVersion ver) {
        Map<String, List<ClusterNode>> res = new LinkedHashMap<>();

        add(res, ver, "2.18.0", "all nodes", () -> nodes);
        add(res, ver, "2.18.0", "dc-1 left",
            () -> nodes.stream().filter(n -> !"dc-1".equals(n.attribute(ATTR_DATA_CENTER_ID))).collect(Collectors.toList()));
        add(res, ver, "2.18.0", "node filter by cell",
            () -> nodes.stream().filter(new AttributeNodeFilter(CELL, "cell-0")::apply).collect(Collectors.toList()));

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
        add(res, ver, "2.18.0", "partitions=" + PARTITIONS[1], () -> new RendezvousAffinityFunction(false, PARTITIONS[1]));
        add(res, ver, "2.18.0", "excludeNeighbors", () -> new RendezvousAffinityFunction(true));
        add(res, ver, "2.18.0", "legacy zone filter", () -> new RendezvousAffinityFunction()
            .setBackupFilter((primary, node) -> !Objects.equals(primary.attribute(ZONE), node.attribute(ZONE))));
        add(res, ver, "2.18.0", "zones", () -> withFilter(new ClusterNodeAttributeAffinityBackupFilter(ZONE)));
        add(res, ver, "2.18.0", "data center zones",
            () -> withFilter(new ClusterNodeAttributeAffinityBackupFilter(ATTR_DATA_CENTER_ID, ZONE)));
        add(res, ver, "2.18.0", "cells", () -> withFilter(new ClusterNodeAttributeColocatedBackupFilter(CELL)));
        add(res, ver, "2.18.0", "MDC", () -> withFilter(new MdcAffinityBackupFilter(DATA_CENTERS, backups)));

        return res;
    }

    /**
     * Adds the case if the node version has it.
     *
     * @param res Cases by their description.
     * @param ver Version of the node that calculates the distribution.
     * @param since Version from which the case gives its current distribution.
     * @param name Description of the case.
     * @param val Creates the case. A released node does not have classes added after the release and fails to create such a case.
     */
    private static <T> void add(Map<String, T> res, IgniteProductVersion ver, String since, String name, Supplier<T> val) {
        if (has(ver, since))
            res.put(name, val.get());
    }

    /**
     * @param ver Version of the node that calculates the distribution.
     * @param since Version from which a case gives its current distribution.
     * @return {@code true} if the node version has the case.
     */
    private static boolean has(IgniteProductVersion ver, String since) {
        return ver.compareToIgnoreTimestamp(IgniteProductVersion.fromString(since)) >= 0;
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
        List<List<ClusterNode>> assignment = aff.assignPartitions(new TestContext(nodes, backups));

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

    /** Node built from public interfaces only, so the released version runs the same test code. */
    private static class TestNode implements ClusterNode {
        /** */
        private final int idx;

        /** */
        private final Map<String, Object> attrs;

        /** */
        private TestNode(int idx, Map<String, Object> attrs) {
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
            return attrs;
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

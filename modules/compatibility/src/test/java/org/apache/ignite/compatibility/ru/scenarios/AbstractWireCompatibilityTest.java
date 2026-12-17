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

import java.io.InputStream;
import java.io.Serializable;
import java.lang.reflect.Array;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.ignite.internal.MessageSerializationContext;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;
import org.apache.ignite.internal.management.IgniteCommandRegistry;
import org.apache.ignite.internal.management.api.CliSubcommandsWithPrefix;
import org.apache.ignite.internal.management.api.Command;
import org.apache.ignite.internal.management.api.CommandUtils;
import org.apache.ignite.internal.management.api.CommandsRegistry;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.processors.rollingupgrade.feature.CoreFeatureRegistry;
import org.apache.ignite.internal.processors.rollingupgrade.feature.IgniteFeature;
import org.apache.ignite.internal.util.GridLongList;
import org.apache.ignite.internal.util.typedef.T2;
import org.apache.ignite.internal.util.typedef.X;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteUuid;
import org.apache.ignite.marshaller.Marshallers;
import org.apache.ignite.plugin.extensions.communication.Message;
import org.junit.Assert;
import org.springframework.asm.AnnotationVisitor;
import org.springframework.asm.ClassReader;
import org.springframework.asm.ClassVisitor;
import org.springframework.asm.FieldVisitor;
import org.springframework.asm.Opcodes;

import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage.IN_MEMORY;

/** Exchange bytes and independently captured field values between two isolated builds. */
public abstract class AbstractWireCompatibilityTest extends AbstractRollingUpgradeTest {
    /** JSON is used only for the reference values, never to decode the wire data. */
    static final ObjectMapper JSON = new ObjectMapper();

    /** @return All executable commands, including registries with their own default operation. */
    static Map<String, Class<? extends IgniteDataTransferObject>> commands() {
        Map<String, Class<? extends IgniteDataTransferObject>> res = new TreeMap<>();

        collect(new IgniteCommandRegistry(), "", res);

        return res;
    }

    /** Retain the command path to distinguish subcommands in different registries. */
    private static void collect(
        CommandsRegistry<?, ?> registry,
        String prefix,
        Map<String, Class<? extends IgniteDataTransferObject>> res
    ) {
        registry.commands().forEachRemaining(entry -> {
            Command<?, ?> cmd = entry.getValue();
            boolean prefixed = prefix.isEmpty() || registry.getClass().isAnnotationPresent(CliSubcommandsWithPrefix.class);
            char delim = prefixed ? CommandUtils.CMD_WORDS_DELIM : CommandUtils.PARAM_WORDS_DELIM;
            String name = CommandUtils.toFormattedCommandName(cmd.getClass(), delim);

            if (!prefix.isEmpty()) {
                String parent = CommandUtils.toFormattedCommandName(registry.getClass(), delim) + delim;

                assertTrue(name, name.startsWith(parent));
                name = name.substring(parent.length());
            }

            assertEquals(entry.getKey(), CommandUtils.fromFormattedCommandName(name, delim));

            String path = prefix + (prefixed ? CommandUtils.NAME_PREFIX : "") + name;

            if (CommandUtils.executable(cmd))
                assertNull(path, res.put(path, cmd.argClass()));

            if (cmd instanceof CommandsRegistry<?, ?> sub)
                collect(sub, path + ' ', res);
        });
    }

    /** Execute a probe on each side, creating the receiver only after the writer has stopped. */
    void transfer(boolean reverse, Probe probe) throws Exception {
        transfer(reverse, true, probe);
    }

    /** Formats persisted outside rolling upgrade also need to work with upgrade mode disabled. */
    void transfer(boolean reverse, boolean upgrade, Probe probe) throws Exception {
        RollingUpgradeConfig cfg = new RollingUpgradeConfig(IN_MEMORY);
        Path dir = Files.createTempDirectory("ignite-wire-");
        String path = dir.toString();

        try {
            String written = runIsolated(cfg, reverse, upgrade, ctx -> probe.run(ctx, Path.of(path), true));
            String read = runIsolated(cfg, !reverse, upgrade, ctx -> probe.run(ctx, Path.of(path), false));

            assertEquals("Number of objects read", written, read);
            assertTrue(Integer.parseInt(read) > 0);
        }
        finally {
            U.delete(dir.toFile());
        }
    }

    /** Run in the child JVM so that only its own classes are resolved. */
    @FunctionalInterface
    interface Probe extends Serializable {
        /** @return Number of objects written or read. */
        int run(RollingUpgradeNode ctx, Path dir, boolean write) throws Exception;
    }

    /** Transport the entire map without loading message or DTO classes in the parent. */
    static <K> void save(Path dir, Map<K, T2<byte[], String>> data) throws Exception {
        Files.write(dir.resolve("payload"), Marshallers.jdk().marshal(data));
    }

    /** @return The writer's map, keyed by direct type or DTO class. */
    static <K> Map<K, T2<byte[], String>> load(Path dir) throws Exception {
        return Marshallers.jdk().unmarshal(Files.readAllBytes(dir.resolve("payload")), null);
    }

    /** Published jars can omit generated JSON resources. Read the CLASS-retained @Order directly. */
    private static Map<String, String> orderedFields(Class<?> cls) throws Exception {
        Map<String, String> gates = new LinkedHashMap<>();

        try (InputStream in = cls.getResourceAsStream('/' + cls.getName().replace('.', '/') + ".class")) {
            new ClassReader(in).accept(new ClassVisitor(Opcodes.ASM9) {
                @Override public FieldVisitor visitField(int access, String name, String desc, String signature, Object val) {
                    return new FieldVisitor(Opcodes.ASM9) {
                        @Override public AnnotationVisitor visitAnnotation(String desc, boolean visible) {
                            if (!desc.equals("Lorg/apache/ignite/internal/Order;"))
                                return null;

                            gates.put(name, null);

                            return new AnnotationVisitor(Opcodes.ASM9) {
                                @Override public void visit(String attr, Object val) {
                                    if (attr.equals("introducedBy") || attr.equals("deprecatedBy"))
                                        gates.put(name, attr + ':' + val);
                                }
                            };
                        }
                    };
                }
            }, ClassReader.SKIP_CODE | ClassReader.SKIP_DEBUG | ClassReader.SKIP_FRAMES);
        }

        // Hand-written DTO serializers, e.g. distributed metastorage history, need not declare @Order.
        if (gates.isEmpty() && IgniteDataTransferObject.class.isAssignableFrom(cls)) {
            for (Field fld : cls.getDeclaredFields()) {
                if (!Modifier.isStatic(fld.getModifiers()) && !Modifier.isTransient(fld.getModifiers()) && !fld.isSynthetic())
                    gates.put(fld.getName(), null);
            }
        }

        return gates;
    }

    /** Snapshot the actual fields, not the values returned by a second serialization. */
    static String fields(Object obj, boolean populate) throws Exception {
        return fields(obj, populate, null);
    }

    /** Only positional fields are mandatory on both peers. Raw fields are verified by forwarding the message. */
    static String fields(Object obj, boolean populate, MessageSerializationContext schema) throws Exception {
        Map<String, Object> vals = new TreeMap<>();

        vals.put("@class", obj.getClass().getName());

        for (Class<?> cls = obj.getClass(); cls != Object.class; cls = cls.getSuperclass()) {
            for (Map.Entry<String, String> entry : orderedFields(cls).entrySet()) {
                String name = entry.getKey();
                Field fld = cls.getDeclaredField(name);

                fld.setAccessible(true);

                if (populate && !Modifier.isFinal(fld.getModifiers())) {
                    Object val = sample(fld.getGenericType(), vals.size());

                    if (val != null)
                        fld.set(obj, val);
                }

                if (schema != null && entry.getValue() != null) {
                    String[] gate = entry.getValue().split(":", 2);
                    IgniteFeature feature = (IgniteFeature)CoreFeatureRegistry.class.getField(gate[1]).get(null);
                    boolean included = gate[0].equals("introducedBy") ? schema.includeFieldIntroducedBy(feature)
                        : schema.includeFieldDeprecatedBy(feature);

                    if (!included)
                        continue;
                }

                vals.put(cls.getSimpleName() + '.' + name, value(fld.get(obj)));
            }
        }

        return JSON.writeValueAsString(vals);
    }

    /** IgniteUuid is iterable over itself; it must not be traversed as a collection. */
    private static Object value(Object val) throws Exception {
        if (val instanceof IgniteUuid)
            return val.toString();

        if (val instanceof GridLongList longs)
            return longs.arrayCopy();

        if (val instanceof BitSet bits)
            return bits.toLongArray();

        if (val instanceof AffinityTopologyVersion ver)
            return List.of(ver.topologyVersion(), ver.minorTopologyVersion());

        if (val instanceof GridCacheVersion ver)
            return List.of(ver.topologyVersion(), ver.nodeOrderAndDrIdRaw(), ver.order());

        if (val instanceof Message || val instanceof IgniteDataTransferObject)
            return JSON.readTree(fields(val, false));

        if (val instanceof Map<?, ?> map) {
            Map<String, Object> res = new TreeMap<>();

            for (Map.Entry<?, ?> entry : map.entrySet())
                res.put(JSON.writeValueAsString(value(entry.getKey())), value(entry.getValue()));

            return res;
        }

        if (val instanceof Collection<?> col)
            return value(col.toArray());

        if (val instanceof Object[] arr) {
            List<Object> res = new ArrayList<>();

            for (Object item : arr)
                res.add(value(item));

            return res;
        }

        return val;
    }

    /** Populate containers only when the declared element types are known on the sending build. */
    private static Object sample(Type type, int n) {
        if (type instanceof ParameterizedType param) {
            Type[] args = param.getActualTypeArguments();
            Class<?> raw = (Class<?>)param.getRawType();

            if (Collection.class.isAssignableFrom(raw)) {
                Object item = sample(args[0], n);
                Collection<Object> col = Set.class.isAssignableFrom(raw) ? new HashSet<>() : new ArrayList<>();

                if (item != null && raw.isInstance(col)) {
                    col.add(item);

                    return col;
                }
            }
            else if (Map.class.isAssignableFrom(raw) && args.length == 2 && raw.isAssignableFrom(LinkedHashMap.class)) {
                Object key = sample(args[0], n);
                Object val = sample(args[1], n + 1);

                if (key != null && val != null)
                    return new LinkedHashMap<>(Map.of(key, val));
            }
        }

        return type instanceof Class<?> cls ? sample(cls, n) : null;
    }

    /** Give adjacent fields distinct non-default values to detect reordering. */
    private static Object sample(Class<?> type, int n) {
        if (type == int.class || type == Integer.class)
            return n;
        if (type == long.class || type == Long.class)
            return (long)n;
        if (type == short.class || type == Short.class)
            return (short)n;
        if (type == byte.class || type == Byte.class)
            return (byte)n;
        if (type == char.class || type == Character.class)
            return (char)('a' + n);
        if (type == boolean.class || type == Boolean.class)
            return true;
        if (type == float.class || type == Float.class)
            return n + 0.25f;
        if (type == double.class || type == Double.class)
            return n + 0.25d;
        if (type == String.class)
            return "field-" + n;
        if (type == UUID.class)
            return new UUID(n, n + 1);
        if (type == IgniteUuid.class)
            return new IgniteUuid(new UUID(n, n + 1), n);
        if (type == AffinityTopologyVersion.class)
            return new AffinityTopologyVersion(n, n + 1);
        if (type == GridCacheVersion.class)
            return new GridCacheVersion(n, n + 1L, n, 1);
        if (type == GridLongList.class)
            return new GridLongList(new long[] {n, n + 1L});
        if (type == BitSet.class)
            return BitSet.valueOf(new long[] {n, 42L});
        if (type.isEnum() && type.getEnumConstants().length > 0)
            return type.getEnumConstants()[0];

        if (type.isArray()) {
            Object val = sample(type.getComponentType(), n);

            if (val != null) {
                Object arr = Array.newInstance(type.getComponentType(), 1);

                Array.set(arr, 0, val);

                return arr;
            }
        }

        return null;
    }

    /** Collect failures for all types instead of stopping at the first incompatible field. */
    static void verify(List<String> errors, int cnt) {
        X.println("[Compatibility] Checked " + cnt + " wire types, failures: " + errors.size());
        errors.forEach(err -> X.println("[Compatibility] Wire mismatch: " + err));
        Assert.assertTrue("Wire failures: " + errors.size() + " of " + cnt + ": " + errors.stream().limit(3).toList(), errors.isEmpty());
    }
}

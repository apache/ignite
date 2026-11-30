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

package org.apache.ignite.compatibility.persistence;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.ignite.IgniteException;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.internal.pagemem.wal.record.CacheState;
import org.apache.ignite.internal.pagemem.wal.record.DataEntry;
import org.apache.ignite.internal.pagemem.wal.record.DataRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.BPlusIO;
import org.apache.ignite.internal.processors.cache.tree.DataInnerIO;
import org.apache.ignite.internal.util.GridUnsafe;
import org.apache.ignite.lang.IgniteBiTuple;
import org.apache.ignite.lang.IgniteProductVersion;
import org.jetbrains.annotations.Nullable;

/**
 * Generates sample WAL records with no code per record type: record classes are found by a scan, a sample is created
 * without a constructor, and its fields are set by their declared types.
 * <p>
 * Both versions must build the same sample: a value depends only on the names of the class and of the field, and an
 * enum constant is taken by the name the previous version has chosen. A value is never a default one.
 * <p>
 * A value means nothing beyond its type: an enum ordinal kept in a number, as in {@code PartitionMetaStateRecord},
 * does not follow a change of the enum.
 */
public class WalSampleRecordsFactory {
    /** Abandoned records: written but never read, the constructor throws. The only types listed by name. */
    public static final Set<RecordType> ABANDONED_TYPES = Set.of(
        RecordType.BTREE_FORWARD_PAGE_SPLIT,
        RecordType.BTREE_PAGE_INNER_REPLACE,
        RecordType.BTREE_PAGE_MERGE
    );

    /** Root package of the product. */
    private static final String IGNITE_PKG = "org.apache.ignite.";

    /** IO of the rows of B+tree records: a fixed version, the latest one may differ between the versions. */
    private static final BPlusIO<?> ROW_IO = DataInnerIO.VERSIONS.forVersion(1);

    /** @return Record classes of the running version by record type. */
    public static Map<RecordType, Class<?>> recordClasses() throws Exception {
        Map<RecordType, Class<?>> res = new EnumMap<>(RecordType.class);

        for (String clsName : classNames()) {
            Class<?> cls = Class.forName(clsName, false, WALRecord.class.getClassLoader());

            if (!WALRecord.class.isAssignableFrom(cls) || Modifier.isAbstract(cls.getModifiers()))
                continue;

            RecordType type = ((WALRecord)GridUnsafe.allocateInstance(cls)).type();

            // A wrapper of other records has no type of its own.
            if (type == null)
                continue;

            Class<?> prev = res.put(type, cls);

            if (prev != null) {
                throw new IgniteException("Several classes of WAL records of one type [type=" + type +
                    ", classes=" + prev.getName() + ", " + cls.getName() + ']');
            }
        }

        // Otherwise all record types look like having no records.
        if (res.isEmpty())
            throw new IgniteException("No classes of WAL records are found");

        return res;
    }

    /**
     * @param cls Record class.
     * @param entry Entry of the data records: only a node can create its cache objects.
     * @param enums Enum constant names by field path: taken from here, or chosen and put here.
     * @return Sample record with all fields set.
     */
    public static WALRecord buildSampleRecord(Class<?> cls, DataEntry entry, Map<String, String> enums) throws Exception {
        return (WALRecord)fill(GridUnsafe.allocateInstance(cls), null, entry, enums);
    }

    /** @return Names of the product classes located with {@link WALRecord}: in a jar or in a directory. */
    private static List<String> classNames() throws Exception {
        Path src = Paths.get(WALRecord.class.getProtectionDomain().getCodeSource().getLocation().toURI());

        // A jar is a file system of its own.
        try (FileSystem jar = Files.isDirectory(src) ? null : FileSystems.newFileSystem(src, (ClassLoader)null)) {
            Path root = jar == null ? src : jar.getPath("/");

            String ext = ".class";

            try (Stream<Path> files = Files.walk(root)) {
                return files
                    .map(file -> root.relativize(file).toString().replace(root.getFileSystem().getSeparator(), "."))
                    .filter(name -> name.startsWith(IGNITE_PKG) && name.endsWith(ext))
                    .map(name -> name.substring(0, name.length() - ext.length()))
                    .collect(Collectors.toList());
            }
        }
    }

    /** @return The object with all fields set; {@code path} is {@code null} for a record itself. */
    private static Object fill(Object obj, @Nullable String path, DataEntry entry, Map<String, String> enums) throws Exception {
        // The writer sets the fields of WALRecord itself.
        for (Class<?> cls = obj.getClass(); cls != WALRecord.class && cls != Object.class; cls = cls.getSuperclass()) {
            for (Field fld : cls.getDeclaredFields()) {
                if (Modifier.isStatic(fld.getModifiers()))
                    continue;

                // By the declaring class: an inherited field has the same value in all subclasses.
                String fldPath = (path == null ? cls.getSimpleName() : path) + '.' + fld.getName();

                fld.setAccessible(true);
                fld.set(obj, value(fld.getGenericType(), fldPath, obj, entry, enums));
            }
        }

        return obj;
    }

    /** @return Value of a field by its declared type, derived from the path of the field. */
    private static Object value(
        Type type,
        String path,
        Object owner,
        DataEntry entry,
        Map<String, String> enums
    ) throws Exception {
        if (type instanceof ParameterizedType paramType) {
            Class<?> raw = (Class<?>)paramType.getRawType();
            Type[] args = paramType.getActualTypeArguments();

            if (raw == Map.class) {
                Map<Object, Object> map = new HashMap<>();

                map.put(value(args[0], path + ".key", owner, entry, enums), value(args[1], path + ".val", owner, entry, enums));

                return map;
            }

            if (raw == Collection.class || raw == List.class || raw == Set.class) {
                Collection<Object> col = raw == Set.class ? new HashSet<>() : new ArrayList<>();

                col.add(value(args[0], path + ".elem", owner, entry, enums));

                return col;
            }

            if (IgniteBiTuple.class.isAssignableFrom(raw)) {
                return raw.getConstructor(Object.class, Object.class).newInstance(
                    value(args[0], path + ".1", owner, entry, enums), value(args[1], path + ".2", owner, entry, enums));
            }

            type = raw;
        }

        Class<?> cls = (Class<?>)type;

        // The hash of a string is the same on any JVM.
        long seed = Integer.toUnsignedLong(path.hashCode());

        if (cls == boolean.class || cls == Boolean.class)
            return true;

        // Small: may be an ordinal or a size, some are written as shorter types.
        if (cls == byte.class || cls == Byte.class)
            return (byte)(1 + seed % 3);

        if (cls == short.class || cls == Short.class)
            return (short)(1 + seed % 1_000);

        if (cls == int.class || cls == Integer.class)
            return (int)(1 + seed % 10_000);

        if (cls == long.class || cls == Long.class)
            return 1 + seed % 1_000_000;

        if (cls == String.class)
            return path;

        if (cls == UUID.class)
            return new UUID(seed, seed + 1);

        // As long as an item of the IO: a row of a B+tree record must be.
        if (cls == byte[].class)
            return bytes(seed, ROW_IO.getItemSize());

        if (cls.isEnum()) {
            Object[] consts = cls.getEnumConstants();

            // By name: the order of the constants may differ between the versions.
            String name = enums.computeIfAbsent(path,
                k -> ((Enum<?>)consts[consts.length == 1 ? 0 : (int)(1 + seed % (consts.length - 1))]).name());

            return Enum.valueOf(cls.asSubclass(Enum.class), name);
        }

        // Values that cannot be derived from the declared type.
        if (cls == IgniteLogger.class)
            return null;

        // Must be a registered IO.
        if (BPlusIO.class.isAssignableFrom(cls))
            return ROW_IO;

        // The revision hash has a fixed length.
        if (cls == IgniteProductVersion.class)
            return new IgniteProductVersion((byte)1, (byte)2, (byte)3, seed, bytes(seed, IgniteProductVersion.REV_HASH_SIZE));

        // Consistent only if filled by its own method.
        if (cls == CacheState.class) {
            CacheState state = new CacheState(1);

            state.addPartitionState((int)(1 + seed % 1_000), 1 + seed % 10_000, 1 + seed % 100_000, (byte)(1 + seed % 3));

            return state;
        }

        // A data record keeps its entries in an untyped field.
        if (cls == Object.class && owner instanceof DataRecord)
            return entry;

        if (cls.getName().startsWith(IGNITE_PKG) && !cls.isInterface() && !Modifier.isAbstract(cls.getModifiers()))
            return fill(GridUnsafe.allocateInstance(cls), path, entry, enums);

        throw new IgniteException("No sample value for a field of such type [field=" + path + ", type=" + cls.getName() + ']');
    }

    /** @return Sample bytes. */
    private static byte[] bytes(long seed, int len) {
        byte[] bytes = new byte[len];

        for (int i = 0; i < len; i++)
            bytes[i] = (byte)(seed + i);

        return bytes;
    }
}

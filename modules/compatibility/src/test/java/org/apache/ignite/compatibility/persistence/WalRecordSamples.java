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

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Stream;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteException;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.pagemem.FullPageId;
import org.apache.ignite.internal.pagemem.wal.record.CacheState;
import org.apache.ignite.internal.pagemem.wal.record.DataEntry;
import org.apache.ignite.internal.pagemem.wal.record.DataRecord;
import org.apache.ignite.internal.pagemem.wal.record.PageSnapshot;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.pagemem.wal.record.WalRecordCacheGroupAware;
import org.apache.ignite.internal.pagemem.wal.record.delta.PartitionMetaStateRecord;
import org.apache.ignite.internal.processors.cache.CacheObject;
import org.apache.ignite.internal.processors.cache.GridCacheContext;
import org.apache.ignite.internal.processors.cache.GridCacheOperation;
import org.apache.ignite.internal.processors.cache.KeyCacheObject;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.BPlusIO;
import org.apache.ignite.internal.processors.cache.tree.DataInnerIO;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersionEx;
import org.apache.ignite.internal.util.GridUnsafe;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteBiTuple;
import org.apache.ignite.lang.IgniteProductVersion;
import org.jetbrains.annotations.Nullable;

import static org.apache.ignite.compatibility.persistence.WalRecordFields.IGNITE_PKG;
import static org.apache.ignite.compatibility.persistence.WalRecordFields.PARTITION_STATE;
import static org.apache.ignite.compatibility.persistence.WalRecordFields.instanceFields;

/** Builds samples from the WAL classes available in the JVM that writes the segments. */
class WalRecordSamples {
    /**
     * The three B+tree constructors throw. The reader creates {@code ENCRYPTED_RECORD} when keys are missing.
     * The tested releases write {@code MASTER_KEY_CHANGE_RECORD_V2} for master key changes.
     */
    static final Set<String> NOT_WRITTEN = Set.of(
        "BTREE_FORWARD_PAGE_SPLIT", "BTREE_PAGE_INNER_REPLACE", "BTREE_PAGE_MERGE", "ENCRYPTED_RECORD", "MASTER_KEY_CHANGE_RECORD");

    /** The writer and reader must agree on the B+tree row size for this IO type and version. */
    private static final BPlusIO<?> ROW_IO = DataInnerIO.VERSIONS.forVersion(1);

    /** Entries per sample collection. */
    private static final int ELEM_CNT = 2;

    /** */
    private final Random rnd = ThreadLocalRandom.current();

    /** The reader of {@code BTREE_META_PAGE_INIT_ROOT} requires distinct page IDs within a record. */
    private final Set<Long> usedLongs = new HashSet<>();

    /** */
    private final GridCacheContext<?, ?> ctx;

    /** Sample data entries shared by data records. */
    private final List<DataEntry> entries;

    /** */
    private WalRecordSamples(Ignite node, String cacheName) throws Exception {
        ctx = ((IgniteEx)node).cachex(cacheName).context();
        entries = createDataEntries();
    }

    /** @return Samples in WAL order, keyed by record type name or {@link #enumSampleName}. */
    static Map<String, WALRecord> create(Ignite node, String cacheName) throws Exception {
        return new WalRecordSamples(node, cacheName).createSamples();
    }

    /** */
    private Map<String, WALRecord> createSamples() throws Exception {
        Map<String, WALRecord> samples = new LinkedHashMap<>();

        for (Map.Entry<RecordType, Class<? extends WALRecord>> e : sampleRecordClasses().entrySet()) {
            RecordType type = e.getKey();
            Class<? extends WALRecord> cls = e.getValue();

            // The CDC_DATA_RECORD reader expects plain entries. The unencrypted WAL test covers this type.
            if (ctx.config().isEncryptionEnabled() && type == RecordType.CDC_DATA_RECORD)
                continue;

            samples.put(type.name(), sample(cls));

            addEnumSamples(cls, samples);

            if (cls == PartitionMetaStateRecord.class)
                addPartitionStates(samples);
        }

        return samples;
    }

    /** @return One concrete class per record type that the test writes directly. */
    static Map<RecordType, Class<? extends WALRecord>> sampleRecordClasses() throws Exception {
        Map<RecordType, Class<? extends WALRecord>> res = new EnumMap<>(RecordType.class);

        for (String clsName : classNames()) {
            Class<?> raw = Class.forName(clsName, false, WALRecord.class.getClassLoader());

            if (!WALRecord.class.isAssignableFrom(raw) || Modifier.isAbstract(raw.getModifiers()))
                continue;

            Class<? extends WALRecord> cls = raw.asSubclass(WALRecord.class);
            RecordType type = ((WALRecord)GridUnsafe.allocateInstance(cls)).type();

            // FilteredRecord.type() returns null.
            if (type == null || NOT_WRITTEN.contains(type.name()))
                continue;

            Class<? extends WALRecord> prev = res.put(type, cls);

            if (prev != null) {
                throw new IgniteException("Duplicate WAL record classes for type [type=" + type +
                    ", first=" + prev.getName() + ", second=" + cls.getName() + ']');
            }
        }

        // The WAL manager writes these records at segment boundaries.
        res.remove(RecordType.HEADER_RECORD);
        res.remove(RecordType.SWITCH_SEGMENT_RECORD);

        return res;
    }

    /** Scan only the JAR or directory containing {@link WALRecord} to exclude test subclasses. */
    private static List<String> classNames() throws Exception {
        Path src = Path.of(WALRecord.class.getProtectionDomain().getCodeSource().getLocation().toURI());

        try (FileSystem jar = Files.isDirectory(src) ? null : FileSystems.newFileSystem(src)) {
            Path root = jar == null ? src : jar.getPath("/");

            String ext = ".class";

            try (Stream<Path> files = Files.walk(root)) {
                return files
                    .map(file -> root.relativize(file).toString().replace(root.getFileSystem().getSeparator(), "."))
                    .filter(name -> name.startsWith(IGNITE_PKG) && name.endsWith(ext))
                    .map(name -> name.substring(0, name.length() - ext.length()))
                    .toList();
            }
        }
    }

    /** Adds a sample record per constant for every direct enum field of {@code cls}. */
    private void addEnumSamples(Class<? extends WALRecord> cls, Map<String, WALRecord> samples) throws Exception {
        for (Field fld : instanceFields(cls)) {
            if (!fld.getType().isEnum())
                continue;

            for (Object constant : fld.getType().getEnumConstants()) {
                WALRecord rec = sample(cls);

                fld.set(rec, constant);

                samples.put(enumSampleName(cls, fld.getName(), (Enum<?>)constant), rec);
            }
        }
    }

    /** Adds a {@link PartitionMetaStateRecord} sample for every {@link GridDhtPartitionState} constant. */
    private void addPartitionStates(Map<String, WALRecord> samples) throws Exception {
        Constructor<?> ctor = Arrays.stream(PartitionMetaStateRecord.class.getDeclaredConstructors())
            .filter(c -> Arrays.asList(c.getParameterTypes()).contains(GridDhtPartitionState.class))
            .max(Comparator.comparingInt(Constructor::getParameterCount))
            .orElseThrow(() -> new IgniteException("No PartitionMetaStateRecord constructor accepts GridDhtPartitionState"));

        ctor.setAccessible(true);

        Type[] types = ctor.getGenericParameterTypes();

        for (GridDhtPartitionState state : GridDhtPartitionState.values()) {
            Object[] args = new Object[types.length];

            for (int i = 0; i < types.length; i++)
                args[i] = types[i] == GridDhtPartitionState.class ? state : value(types[i]);

            WALRecord rec = (WALRecord)ctor.newInstance(args);

            assignCacheGroup(rec);
            samples.put(enumSampleName(PartitionMetaStateRecord.class, PARTITION_STATE, state), rec);
        }
    }

    /** @return Sample key for {@code constant} stored under {@code fieldName} of {@code recCls}. */
    static String enumSampleName(Class<?> recCls, String fieldName, Enum<?> constant) {
        return recCls.getSimpleName() + '.' + fieldName + '.' + constant.name();
    }

    /** Populates fields directly so the sample does not depend on a particular constructor signature. */
    private <T> T sample(Class<T> cls) throws Exception {
        T obj = cls.cast(GridUnsafe.allocateInstance(cls));

        for (Field fld : instanceFields(cls)) {
            Object val;

            if (obj instanceof DataRecord && fld.getType() == Object.class)
                val = entries;
            else if (obj instanceof PageSnapshot && fld.getType() == byte[].class)
                val = randomBytes(ctx.dataRegion().pageMemory().pageSize());
            else
                val = value(fld.getGenericType());

            fld.set(obj, val);
        }

        assignCacheGroup(obj);

        return obj;
    }

    /** Use the test cache group so encrypted samples are written with its key. */
    private void assignCacheGroup(Object obj) throws Exception {
        if (!(obj instanceof WalRecordCacheGroupAware grpRec))
            return;

        int cacheId = ctx.cacheId();

        Field grpId = U.findField(obj.getClass(), "grpId");

        if (grpId != null && !Modifier.isStatic(grpId.getModifiers()))
            grpId.set(obj, cacheId);

        if (grpRec.groupId() != cacheId && !(obj instanceof WALRecord rec && rec.type() == RecordType.METASTORE_DATA_RECORD)) {
            throw new IgniteException("Cache-group record was not assigned to target cache [cls=" +
                obj.getClass().getName() + ", groupId=" + grpRec.groupId() + ']');
        }
    }

    /** @return A value that fits the WAL format used for this field type. */
    private Object value(Type type) throws Exception {
        if (type instanceof ParameterizedType paramType) {
            Class<?> raw = (Class<?>)paramType.getRawType();
            Type[] args = paramType.getActualTypeArguments();

            if (raw == Map.class) {
                Map<Object, Object> map = new HashMap<>();

                for (int i = 0; i < ELEM_CNT; i++)
                    map.put(value(args[0]), value(args[1]));

                return map;
            }

            if (raw == Collection.class || raw == List.class || raw == Set.class) {
                Collection<Object> col = raw == Set.class ? new HashSet<>() : new ArrayList<>();

                for (int i = 0; i < ELEM_CNT; i++)
                    col.add(value(args[0]));

                return col;
            }

            if (IgniteBiTuple.class.isAssignableFrom(raw))
                return raw.getConstructor(Object.class, Object.class).newInstance(value(args[0]), value(args[1]));

            type = raw;
        }

        Class<?> cls = U.box((Class<?>)type);

        // A skipped boolean field defaults to false.
        if (cls == Boolean.class)
            return true;

        // PART_META_UPDATE_STATE needs a valid partition state ordinal. Use a nonzero one.
        if (cls == Byte.class)
            return (byte)(1 + rnd.nextInt(4));

        // Expose truncation to one byte, but fit a signed short where WAL narrows an int (e.g. B+tree inline size).
        if (cls == Short.class)
            return (short)(256 + rnd.nextInt(30_000));

        if (cls == Integer.class)
            return 256 + rnd.nextInt(30_000);

        // Keep the partition bits clear so InitNewPageRecord preserves the page ID on read.
        if (cls == Long.class) {
            long val;

            do {
                val = 1L + rnd.nextInt(1_000_000);
            }
            while (!usedLongs.add(val));

            return val;
        }

        if (cls == String.class)
            return "str-" + (1 + rnd.nextInt(1_000_000));

        if (cls == UUID.class)
            return new UUID(rnd.nextLong(), rnd.nextLong());

        if (cls == byte[].class)
            return randomBytes(ROW_IO.getItemSize());

        if (cls.isEnum()) {
            Object[] consts = cls.getEnumConstants();

            return consts[rnd.nextInt(consts.length)];
        }

        Object special = igniteValue(cls);

        if (special != null)
            return special;

        if (cls.getName().startsWith(IGNITE_PKG) && !Modifier.isAbstract(cls.getModifiers()))
            return sample(cls);

        throw new IgniteException("No value for a field of such type [type=" + cls.getName() + ']');
    }

    /** @return Value for Ignite types with internal invariants, or {@code null} to use generic field filling. */
    @Nullable private Object igniteValue(Class<?> cls) throws Exception {
        if (BPlusIO.class.isAssignableFrom(cls))
            return ROW_IO;

        if (cls == FullPageId.class)
            return new FullPageId((Long)value(long.class), ctx.cacheId());

        if (cls == IgniteProductVersion.class) {
            return new IgniteProductVersion(
                (Byte)value(byte.class),
                (Byte)value(byte.class),
                (Byte)value(byte.class),
                (Long)value(long.class),
                randomBytes(IgniteProductVersion.REV_HASH_SIZE));
        }

        if (cls == KeyCacheObject.class) {
            KeyCacheObject key = ctx.cacheObjects().toCacheKeyObject(ctx.cacheObjectContext(), null, value(int.class), false);
            key.valueBytes(ctx.cacheObjectContext());

            return key;
        }

        if (cls == CacheObject.class) {
            CacheObject val = ctx.cacheObjects().toCacheObject(ctx.cacheObjectContext(), value(String.class), false);
            val.valueBytes(ctx.cacheObjectContext());

            return val;
        }

        if (cls == CacheState.class) {
            CacheState state = new CacheState(ELEM_CNT);

            // CacheState requires strictly increasing partition IDs.
            int basePart = (Integer)value(int.class);

            for (int i = 0; i < ELEM_CNT; i++)
                state.addPartitionState(basePart + i, (Long)value(long.class), partitionCounter(), (Byte)value(byte.class));

            return state;
        }

        return null;
    }

    /** @return One entry per cache operation allowed in the WAL, including a delete with no value. */
    private List<DataEntry> createDataEntries() throws Exception {
        List<DataEntry> res = new ArrayList<>();

        for (GridCacheOperation op : List.of(
            GridCacheOperation.READ, GridCacheOperation.CREATE, GridCacheOperation.UPDATE, GridCacheOperation.DELETE)) {
            boolean del = op == GridCacheOperation.DELETE;

            // Both the expiration time and partition counter must expose truncation to 32 bits.
            long expireTime = System.currentTimeMillis() + (Long)value(long.class);
            long partCnt = partitionCounter();

            res.add(new DataEntry(
                ctx.cacheId(),
                (KeyCacheObject)value(KeyCacheObject.class),
                del ? null : (CacheObject)value(CacheObject.class),
                op,
                del ? null : (GridCacheVersion)value(GridCacheVersion.class),
                (GridCacheVersion)value(del ? GridCacheVersionEx.class : GridCacheVersion.class),
                expireTime,
                (Integer)value(int.class),
                partCnt,
                (Byte)value(byte.class)));
        }

        return res;
    }

    /** @return A partition counter that cannot fit in 32 bits. */
    private long partitionCounter() throws Exception {
        return (1L << Integer.SIZE) + (Long)value(long.class);
    }

    /** */
    private byte[] randomBytes(int len) {
        byte[] bytes = new byte[len];

        rnd.nextBytes(bytes);

        return bytes;
    }
}

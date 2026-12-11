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

import java.lang.reflect.Array;
import java.lang.reflect.Constructor;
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
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteException;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.pagemem.FullPageId;
import org.apache.ignite.internal.pagemem.wal.record.CacheState;
import org.apache.ignite.internal.pagemem.wal.record.DataEntry;
import org.apache.ignite.internal.pagemem.wal.record.DataRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.pagemem.wal.record.WalRecordCacheGroupAware;
import org.apache.ignite.internal.pagemem.wal.record.delta.PartitionMetaStateRecord;
import org.apache.ignite.internal.processors.cache.CacheObject;
import org.apache.ignite.internal.processors.cache.CacheObjectContext;
import org.apache.ignite.internal.processors.cache.CacheObjectValueContext;
import org.apache.ignite.internal.processors.cache.GridCacheOperation;
import org.apache.ignite.internal.processors.cache.KeyCacheObject;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.BPlusIO;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.PageIO;
import org.apache.ignite.internal.processors.cache.tree.DataInnerIO;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersionEx;
import org.apache.ignite.internal.processors.cacheobject.IgniteCacheObjectProcessor;
import org.apache.ignite.internal.util.GridUnsafe;
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.apache.ignite.lang.IgniteBiTuple;
import org.apache.ignite.lang.IgniteProductVersion;
import org.jetbrains.annotations.Nullable;

/** Generates sample WAL records with random field values by field type, and lists the field values of a record. */
class WalSampleRecordsFactory {
    /**
     * Types of the record classes that no node writes: the constructors of the three B+tree records throw,
     * {@code ENCRYPTED_RECORD} is created only by the reader when encryption keys are absent, and
     * {@code MASTER_KEY_CHANGE_RECORD} is superseded by V2.
     */
    static final Set<String> NOT_WRITTEN = Set.of(
        "BTREE_FORWARD_PAGE_SPLIT", "BTREE_PAGE_INNER_REPLACE", "BTREE_PAGE_MERGE", "ENCRYPTED_RECORD", "MASTER_KEY_CHANGE_RECORD");

    /**
     * Constructor-only enums that records store in the WAL by ordinal, mapped by record class and enum class to the
     * decoded field name in {@link #fields(WALRecord)}.
     */
    static final Map<Class<?>, Map<Class<?>, String>> CONSTRUCTOR_ENUM_FIELDS = Map.of(
        PartitionMetaStateRecord.class, Map.of(GridDhtPartitionState.class, "partitionState()"));

    /** Ignite package. */
    static final String IGNITE_PKG = "org.apache.ignite.";

    /** IO of B+tree rows. */
    private static final BPlusIO<?> ROW_IO = DataInnerIO.VERSIONS.forVersion(1);

    /** Size of a collection. */
    private static final int ELEM_CNT = 2;

    /** Random source. */
    private final Random rnd = ThreadLocalRandom.current();

    /** Longs already given out: the reader of {@code BTREE_META_PAGE_INIT_ROOT} asserts that two page ids of a record differ. */
    private final Set<Long> usedLongs = new HashSet<>();

    /** Primary cache id assigned to cache-group-aware WAL records. */
    private final int cacheId;

    /** Cache object processor for creating keys and values. */
    private final IgniteCacheObjectProcessor co;

    /** Cache object context of the primary cache for marshaling generated keys and values. */
    private final CacheObjectContext coCtx;

    /** Sample data entries shared by data records. */
    private final List<DataEntry> entries;

    /** */
    private WalSampleRecordsFactory(Ignite node, String... cacheNames) throws Exception {
        IgniteEx nodeEx = (IgniteEx)node;

        cacheId = CU.cacheId(cacheNames[0]);
        co = nodeEx.context().cacheObjects();
        coCtx = cacheObjectContext(nodeEx, cacheId);
        entries = new ArrayList<>();

        for (String cacheName : cacheNames)
            entries.addAll(createDataEntries(nodeEx, CU.cacheId(cacheName)));
    }

    /**
     * @return Samples by name in the order to log them: the record type name for the sample of a record class,
     *      {@link #enumSampleName} for the sample of an enum constant accepted by record fields or constructors.
     */
    static Map<String, WALRecord> samples(Ignite node, String cacheName) throws Exception {
        return new WalSampleRecordsFactory(node, cacheName).createSamples();
    }

    /**
     * @return Subset of {@link #samples} that Ignite encrypts on disk when {@code encryptedCache} has encryption
     *      enabled: cache-group records of {@code encryptedCache} ({@code ENCRYPTED_RECORD_V2}) and the
     *      {@link DataRecord} mixing {@code encryptedCache} and {@code plainCache} entries
     *      ({@code ENCRYPTED_DATA_RECORD_V3}).
     */
    static List<WALRecord> encryptedCacheSamples(
        Ignite node,
        String encryptedCache,
        String plainCache
    ) throws Exception {
        int encCacheId = CU.cacheId(encryptedCache);
        List<WALRecord> res = new ArrayList<>();

        for (WALRecord rec : new WalSampleRecordsFactory(node, encryptedCache, plainCache).createSamples().values()) {
            if (isEncryptedOnDisk(rec, encCacheId))
                res.add(rec);
        }

        return res;
    }

    /** @return Sample key for {@code constant} stored under {@code fieldName} of {@code recCls}. */
    static String enumSampleName(Class<?> recCls, String fieldName, Enum<?> constant) {
        return recCls.getSimpleName() + '.' + fieldName + '.' + constant.name();
    }

    /** @return Record classes that a node writes, by type. */
    static Map<RecordType, Class<?>> recordClasses() throws Exception {
        Map<RecordType, Class<?>> res = new EnumMap<>(RecordType.class);

        for (String clsName : classNames()) {
            Class<?> cls = Class.forName(clsName, false, WALRecord.class.getClassLoader());

            if (!WALRecord.class.isAssignableFrom(cls) || Modifier.isAbstract(cls.getModifiers()))
                continue;

            RecordType type = ((WALRecord)GridUnsafe.allocateInstance(cls)).type();

            // Stubs and wrappers have no type.
            if (type == null || NOT_WRITTEN.contains(type.name()))
                continue;

            Class<?> prev = res.put(type, cls);

            if (prev != null) {
                throw new IgniteException("Duplicate WAL record classes for type [type=" + type +
                    ", first=" + prev.getName() + ", second=" + cls.getName() + ']');
            }
        }

        return res;
    }

    /** @return Field values of the record by field path. */
    static Map<String, String> fields(WALRecord rec) throws Exception {
        Map<String, String> res = new TreeMap<>();

        res.put("type()", String.valueOf(rec.type()));

        if (rec instanceof PartitionMetaStateRecord partRec) {
            res.put(CONSTRUCTOR_ENUM_FIELDS.get(PartitionMetaStateRecord.class).get(GridDhtPartitionState.class),
                String.valueOf(GridDhtPartitionState.fromOrdinal(partRec.state())));
        }

        addFields(rec, "", res);

        return res;
    }

    /** @return Non-shadowed instance fields, except the ones of {@link WALRecord} itself or network {@code AbstractMessage}. */
    static List<Field> instanceFields(Class<?> cls) {
        List<Field> res = new ArrayList<>();
        Set<String> names = new HashSet<>();

        // AbstractMessage is matched by name: 2.18.0 has no such class. Its only field is not stored in the WAL.
        for (Class<?> cur = cls;
             cur != null && cur != WALRecord.class && cur != Object.class && !"AbstractMessage".equals(cur.getSimpleName());
             cur = cur.getSuperclass()) {
            for (Field fld : cur.getDeclaredFields()) {
                if (!Modifier.isStatic(fld.getModifiers()) && names.add(fld.getName())) {
                    fld.setAccessible(true);

                    res.add(fld);
                }
            }
        }

        return res;
    }

    /** @return {@code True} if the WAL serializer encrypts {@code rec} on disk for {@code encCacheId}. */
    private static boolean isEncryptedOnDisk(WALRecord rec, int encCacheId) {
        if (rec instanceof WalRecordCacheGroupAware grpRec)
            return grpRec.groupId() == encCacheId;

        return rec.type() == RecordType.DATA_RECORD_V2;
    }

    /** @return Cache object context for {@code cacheId}. */
    private static CacheObjectContext cacheObjectContext(IgniteEx node, int cacheId) {
        return node.context().cache().context().cacheContext(cacheId).cacheObjectContext();
    }

    /** @return Names of the classes located with {@link WALRecord}. */
    private static List<String> classNames() throws Exception {
        Path src = Paths.get(WALRecord.class.getProtectionDomain().getCodeSource().getLocation().toURI());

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

    /** @return Record with every field set to a random value matching its type. */
    private WALRecord create(Class<?> cls) throws Exception {
        return (WALRecord)fill(GridUnsafe.allocateInstance(cls));
    }

    /** @return The object with every field set to a random value matching its type. */
    private Object fill(Object obj) throws Exception {
        for (Field fld : instanceFields(obj.getClass())) {
            Object val = obj instanceof DataRecord && fld.getType() == Object.class ? entries : value(fld.getGenericType());

            fld.set(obj, val);
        }

        assignCacheGroup(obj);

        return obj;
    }

    /** Sets {@code grpId} of a cache-group-aware record to {@link #cacheId}. */
    private void assignCacheGroup(Object obj) throws Exception {
        if (!(obj instanceof WalRecordCacheGroupAware grpRec))
            return;

        for (Field fld : instanceFields(obj.getClass())) {
            if ("grpId".equals(fld.getName()))
                fld.set(obj, cacheId);
        }

        if (grpRec.groupId() != cacheId && !(obj instanceof WALRecord rec && rec.type() == RecordType.METASTORE_DATA_RECORD)) {
            throw new IgniteException("Cache-group record was not assigned to target cache [cls=" +
                obj.getClass().getName() + ", groupId=" + grpRec.groupId() + ']');
        }
    }

    /** @return Random non-default value of the type. */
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

        Class<?> cls = (Class<?>)type;

        // Always true: catches both uninitialized default false and inverted values.
        if (cls == boolean.class || cls == Boolean.class)
            return true;

        // 1..4: non-zero and a valid partition state ordinal, the reader of PART_META_UPDATE_STATE fails on an unknown one.
        if (cls == byte.class || cls == Byte.class)
            return (byte)(1 + rnd.nextInt(4));

        // At least 256: a non-zero high byte shows a cut to one byte. At most 32767: some int fields are stored
        // in two bytes and read back signed (inlineSize of a B+tree meta page).
        if (cls == short.class || cls == Short.class)
            return (short)(256 + rnd.nextInt(30_000));

        if (cls == int.class || cls == Integer.class)
            return 256 + rnd.nextInt(30_000);

        // Below 2^32: the partition id inside a page id stays 0, so InitNewPageRecord does not rewrite newPageId on read.
        if (cls == long.class || cls == Long.class) {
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

        // A B+tree row.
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
            return fill(GridUnsafe.allocateInstance(cls));

        throw new IgniteException("No value for a field of such type [type=" + cls.getName() + ']');
    }

    /** Adds the field values of the object under the path. */
    private static void addFields(@Nullable Object obj, String path, Map<String, String> res) throws Exception {
        if (obj != null && obj.getClass().isArray() && !(obj instanceof byte[])) {
            List<Object> elems = new ArrayList<>();

            for (int i = 0; i < Array.getLength(obj); i++)
                elems.add(Array.get(obj, i));

            obj = elems;
        }

        if (obj == null || obj instanceof Number || obj instanceof Boolean || obj instanceof String || obj instanceof UUID)
            res.put(path, String.valueOf(obj));
        else if (obj instanceof Enum)
            res.put(path, ((Enum<?>)obj).name());
        else if (obj instanceof byte[])
            res.put(path, Arrays.toString((byte[])obj));
        else if (obj instanceof Collection || obj instanceof Map) {
            List<Map<String, String>> elems = new ArrayList<>();

            for (Object elem : obj instanceof Map ? ((Map<?, ?>)obj).entrySet() : (Collection<?>)obj) {
                Map<String, String> elemVals = new TreeMap<>();

                if (elem instanceof Map.Entry<?, ?> e) {
                    addFields(e.getKey(), "key", elemVals);
                    addFields(e.getValue(), "val", elemVals);
                }
                else
                    addFields(elem, "", elemVals);

                elems.add(elemVals);
            }

            // Sets and maps have no order.
            if (!(obj instanceof List))
                elems.sort(Comparator.comparing(Object::toString));

            res.put(path + ".size", String.valueOf(elems.size()));

            for (int i = 0; i < elems.size(); i++) {
                String elemPath = path + '[' + i + ']';

                elems.get(i).forEach((k, v) -> res.put(k.isEmpty() ? elemPath : elemPath + '.' + k, v));
            }
        }
        else if (obj instanceof CacheObject)
            res.put(path, ((CacheObject)obj).cacheObjectType() + ":" + Arrays.toString(((CacheObject)obj).valueBytes(null)));
        else if (obj instanceof PageIO)
            res.put(path, ((PageIO)obj).getType() + ":" + ((PageIO)obj).getVersion());
        // A context of cache objects is not data.
        else if (!(obj instanceof CacheObjectValueContext)) {
            if (!obj.getClass().getName().startsWith(IGNITE_PKG))
                throw new IgniteException("No rule to tell the value of a field [field=" + path + ", type=" + obj.getClass() + ']');

            for (Field fld : instanceFields(obj.getClass())) {
                Object val = obj instanceof DataRecord rec && fld.getType() == Object.class ? rec.writeEntries() : fld.get(obj);

                addFields(val, path.isEmpty() ? fld.getName() : path + '.' + fld.getName(), res);
            }
        }
    }

    /** @return Generated samples for all writable record classes and their enum constants. */
    private Map<String, WALRecord> createSamples() throws Exception {
        Map<String, WALRecord> res = new LinkedHashMap<>();

        for (Map.Entry<RecordType, Class<?>> e : recordClasses().entrySet()) {
            RecordType type = e.getKey();
            Class<?> cls = e.getValue();

            // Written and read by the WAL manager itself when opening and rolling over segments.
            if (type == RecordType.HEADER_RECORD || type == RecordType.SWITCH_SEGMENT_RECORD)
                continue;

            res.put(type.name(), create(cls));

            addEnumSamples(cls, res);
        }

        return res;
    }

    /** Adds a sample record per constant for every direct enum field and WAL-stored constructor enum of {@code cls}. */
    private void addEnumSamples(Class<?> cls, Map<String, WALRecord> res) throws Exception {
        for (Field fld : instanceFields(cls)) {
            if (!fld.getType().isEnum())
                continue;

            for (Object constant : fld.getType().getEnumConstants()) {
                WALRecord rec = create(cls);

                fld.set(rec, constant);

                res.put(enumSampleName(cls, fld.getName(), (Enum<?>)constant), rec);
            }
        }

        Map<Class<?>, String> ctorEnums = CONSTRUCTOR_ENUM_FIELDS.get(cls);

        if (ctorEnums == null)
            return;

        List<Constructor<?>> ctors = Arrays.stream(cls.getDeclaredConstructors())
            .sorted(Comparator.<Constructor<?>>comparingInt(Constructor::getParameterCount).reversed())
            .toList();

        for (Constructor<?> ctor : ctors) {
            Class<?>[] rawTypes = ctor.getParameterTypes();
            Type[] genTypes = ctor.getGenericParameterTypes();

            for (int p = 0; p < rawTypes.length; p++) {
                String fieldName = ctorEnums.get(rawTypes[p]);

                if (fieldName == null)
                    continue;

                ctor.setAccessible(true);

                for (Object constant : rawTypes[p].getEnumConstants()) {
                    String sampleName = enumSampleName(cls, fieldName, (Enum<?>)constant);

                    if (!res.containsKey(sampleName)) {
                        Object[] args = new Object[genTypes.length];

                        for (int j = 0; j < genTypes.length; j++)
                            args[j] = j == p ? constant : value(genTypes[j]);

                        WALRecord rec = (WALRecord)ctor.newInstance(args);

                        assignCacheGroup(rec);

                        res.put(sampleName, rec);
                    }
                }
            }
        }
    }

    /** @return Value for Ignite types with internal invariants, or {@code null} to use generic field filling. */
    @Nullable private Object igniteValue(Class<?> cls) throws Exception {
        // Must be an IO that PageIO.getBPlusIO() knows: the reader looks it up by type and version.
        if (BPlusIO.class.isAssignableFrom(cls))
            return ROW_IO;

        if (cls == FullPageId.class)
            return new FullPageId((Long)value(long.class), cacheId);

        if (cls == IgniteProductVersion.class) {
            return new IgniteProductVersion(
                (Byte)value(byte.class),
                (Byte)value(byte.class),
                (Byte)value(byte.class),
                (Long)value(long.class),
                randomBytes(IgniteProductVersion.REV_HASH_SIZE));
        }

        if (cls == KeyCacheObject.class)
            return keyCacheObject(coCtx);

        if (cls == CacheObject.class)
            return cacheObject(coCtx);

        // Partitions must ascend.
        if (cls == CacheState.class) {
            CacheState state = new CacheState(ELEM_CNT);
            int basePart = (Integer)value(int.class);

            for (int i = 0; i < ELEM_CNT; i++)
                state.addPartitionState(basePart + i, (Long)value(long.class), (Long)value(long.class), (Byte)value(byte.class));

            return state;
        }

        return null;
    }

    /** @return Random marshaled cache key for {@code ctx}. */
    private KeyCacheObject keyCacheObject(CacheObjectContext ctx) throws Exception {
        KeyCacheObject key = co.toCacheKeyObject(ctx, null, value(int.class), false);

        key.valueBytes(ctx);

        return key;
    }

    /** @return Random marshaled cache value for {@code ctx}. */
    private CacheObject cacheObject(CacheObjectContext ctx) throws Exception {
        CacheObject val = co.toCacheObject(ctx, value(String.class), false);

        val.valueBytes(ctx);

        return val;
    }

    /** @return Random {@link DataEntry} samples for all four WAL-allowed {@link GridCacheOperation}s. */
    private List<DataEntry> createDataEntries(IgniteEx node, int entryCacheId) throws Exception {
        CacheObjectContext ctx = cacheObjectContext(node, entryCacheId);
        List<DataEntry> res = new ArrayList<>();

        for (GridCacheOperation op : List.of(
            GridCacheOperation.READ, GridCacheOperation.CREATE, GridCacheOperation.UPDATE, GridCacheOperation.DELETE)) {
            boolean del = op == GridCacheOperation.DELETE;

            res.add(new DataEntry(
                entryCacheId,
                keyCacheObject(ctx),
                del ? null : cacheObject(ctx),
                op,
                del ? null : (GridCacheVersion)value(GridCacheVersion.class),
                (GridCacheVersion)value(del ? GridCacheVersionEx.class : GridCacheVersion.class),
                (Long)value(long.class),
                (Integer)value(int.class),
                (Long)value(long.class),
                (Byte)value(byte.class)));
        }

        return res;
    }

    /** @return Random byte array of length {@code len}. */
    private byte[] randomBytes(int len) {
        byte[] bytes = new byte[len];

        rnd.nextBytes(bytes);

        return bytes;
    }
}

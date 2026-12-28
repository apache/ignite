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

import java.io.Serializable;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import com.google.common.collect.ImmutableBiMap;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.common.reflect.ClassPath;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.internal.IgniteEx;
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
import org.apache.ignite.internal.processors.cache.GridCacheSharedContext;
import org.apache.ignite.internal.processors.cache.KeyCacheObject;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.BPlusIO;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.CacheVersionIO;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.IOVersions;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.PageIO;
import org.apache.ignite.internal.processors.cache.persistence.wal.WALPointer;
import org.apache.ignite.internal.processors.cache.persistence.wal.serializer.RecordSerializer;
import org.apache.ignite.internal.processors.cache.persistence.wal.serializer.RecordSerializerFactoryImpl;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.util.GridUnsafe;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteProductVersion;
import org.instancio.Instancio;
import org.instancio.Select;
import org.instancio.settings.InstantiationStrategies;
import org.instancio.settings.InstantiationStrategy;
import org.instancio.settings.Keys;
import org.instancio.settings.OnSetFieldError;
import org.instancio.settings.Settings;
import org.jetbrains.annotations.Nullable;

import static org.apache.ignite.compatibility.persistence.WalRecordFields.ENCRYPTED_ENTRY_COUNT;
import static org.apache.ignite.compatibility.persistence.WalRecordFields.IGNITE_PKG;
import static org.apache.ignite.testframework.GridTestUtils.cartesianProduct;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** Builds WAL samples on the writing node and verifies the records read back from the resulting segments. */
class WalRecordSamples {
    /**
     * The three B+tree constructors throw. The reader creates {@code ENCRYPTED_RECORD} when keys are missing.
     * The tested releases write {@code MASTER_KEY_CHANGE_RECORD_V2} for master key changes.
     */
    static final Set<String> NOT_WRITTEN = Set.of(
        "BTREE_FORWARD_PAGE_SPLIT", "BTREE_PAGE_INNER_REPLACE", "BTREE_PAGE_MERGE", "ENCRYPTED_RECORD", "MASTER_KEY_CHANGE_RECORD");

    /** Cache operations that {@link DataEntry} forbids in the WAL. */
    private static final EnumSet<GridCacheOperation> NOT_WRITTEN_OPS = EnumSet.of(
        GridCacheOperation.TRANSFORM, GridCacheOperation.RELOAD, GridCacheOperation.NOOP);

    /** Non-delete operations cycled across entries with values. */
    private static final List<GridCacheOperation> NON_DELETE_OPS = Arrays.stream(GridCacheOperation.values())
        .filter(op -> op != GridCacheOperation.DELETE && !NOT_WRITTEN_OPS.contains(op))
        .toList();

    /** Entries per generated collection, map, or array. */
    private static final int ELEM_CNT = 2;

    /** Default length for generic {@code byte[]} fields unrelated to B+tree rows. */
    private static final int BYTES_LEN = 8;

    /** {@link WALRecord#position(WALPointer)} rejects {@code null}, so probing clears the field directly. */
    private static final Field WAL_POS_FIELD = Objects.requireNonNull(U.findField(WALRecord.class, "pos"));

    /** Fill fields directly, including records that have no usable constructor. */
    private static final Settings SETTINGS = Settings.create()
        .set(Keys.INSTANTIATION_STRATEGIES, InstantiationStrategies.of(InstantiationStrategy.BYPASS_CONSTRUCTOR))
        .set(Keys.FAIL_ON_ERROR, true)
        .set(Keys.FAIL_ON_MAX_DEPTH_REACHED, true)
        .set(Keys.ON_SET_FIELD_ERROR, OnSetFieldError.FAIL)
        .set(Keys.ARRAY_MIN_SIZE, ELEM_CNT)
        .set(Keys.ARRAY_MAX_SIZE, ELEM_CNT)
        .set(Keys.MAP_MIN_SIZE, ELEM_CNT)
        .set(Keys.MAP_MAX_SIZE, ELEM_CNT)
        .set(Keys.COLLECTION_MIN_SIZE, ELEM_CNT)
        .set(Keys.COLLECTION_MAX_SIZE, ELEM_CNT);

    /** Placeholder used because {@link org.apache.ignite.testframework.GridTestUtils#cartesianProduct} rejects {@code null}. */
    private enum Choice {
        /** Represents a {@code null} optional value or cache version. */
        ABSENT
    }

    /** Writing node. */
    private final IgniteEx node;

    /** Target cache context. */
    private final GridCacheContext<?, ?> ctx;

    /** Serializer of the writing node used to verify exact serialized byte counts before logging to WAL. */
    private final RecordSerializer probeSerializer;

    /** Reusable buffer for {@link #probeSerializer} size checks. */
    private ByteBuffer probeBuf = ByteBuffer.allocate(8192).order(GridUnsafe.NATIVE_BYTE_ORDER);

    /** Cached editable fields below {@link WALRecord} and network message base classes. */
    private final Map<Class<?>, List<Field>> fieldsByCls = new HashMap<>();

    /** Format fields of the record classes loaded by the writing node. */
    private final Map<Class<?>, List<Field>> formatFields = new HashMap<>();

    /** Fixed seed keeps the samples reproducible. */
    private final Random rnd = new Random(29339L);

    /** Bidirectional mapping between {@link CacheVersionIO} protocol codes and canonical decoded {@link GridCacheVersion} classes. */
    private final ImmutableBiMap<Byte, Class<? extends GridCacheVersion>> vers;

    /** Discovered {@link KeyCacheObject#cacheObjectType()} format codes on the writing node. */
    private final Set<Byte> expectedKeys = new LinkedHashSet<>();

    /** Discovered {@link CacheObject} {@code TYPE_*} format codes on the writing node. */
    private final Set<Byte> expectedVals = new LinkedHashSet<>();

    /** Writable record classes for the active mode, determined before generating samples. */
    private final Map<RecordType, Class<? extends WALRecord>> recordClasses;

    /** Registered B+tree page layouts on the writing node. */
    private final List<BPlusIO<?>> pageLayouts;

    /** Generated and probed samples in WAL write order. */
    private final List<Sample> samples = new ArrayList<>();

    /** @return Generated and probed WAL sample set for {@code cacheName} on {@code node}. */
    static WalRecordSamples create(Ignite node, String cacheName) throws Exception {
        WalRecordSamples res = new WalRecordSamples(node, cacheName);

        res.buildSamples();

        node.log().info("Generated WAL compatibility samples [ver=" + node.version() +
            ", encrypted=" + res.ctx.config().isEncryptionEnabled() + ", total=" + res.samples.size() + ']');

        return res;
    }

    /** Discovers writable record classes, B+tree page layouts, and cache wire formats in the writing JVM. */
    private WalRecordSamples(Ignite node, String cacheName) throws Exception {
        this.node = (IgniteEx)node;
        ctx = this.node.cachex(cacheName).context();

        GridCacheSharedContext<?, ?> sctx = this.node.context().cache().context();
        probeSerializer = new RecordSerializerFactoryImpl(sctx).createSerializer(sctx.wal().serializerVersion());

        List<Class<?>> coreClasses = loadCoreClasses(binary("WalKey").getClass());
        recordClasses = sampleRecordClasses(coreClasses, ctx.config().isEncryptionEnabled());

        pageLayouts = pageLayouts(coreClasses);
        checkDiscoveredLayouts();
        vers = discoverFormats(coreClasses);
    }

    /** @return Records in WAL write order. */
    List<WALRecord> records() {
        return samples.stream().map(Sample::record).toList();
    }

    /** @return Discovered writable record classes for the active WAL mode. */
    Map<RecordType, Class<? extends WALRecord>> recordClasses() {
        return recordClasses;
    }

    /**
     * Verifies record types, encryption placeholders, enum constants, B+tree layouts, cache-version protocols,
     * and data-entry format combinations.
     *
     * @param read Records and format metadata observed during WAL iteration.
     * @param encryptedWithoutKeys {@code true} when an encrypted WAL was read without decryption keys.
     * @return Named snapshots in WAL order for cross-version comparison.
     */
    List<NamedRecord> verifyRead(List<ReadRecord> read, boolean encryptedWithoutKeys) {
        assertEquals("WAL reader returned a different number of records than were written", samples.size(), read.size());

        Map<RecordType, List<ReadRecord>> byFilterType = new EnumMap<>(RecordType.class);
        List<NamedRecord> named = new ArrayList<>(samples.size());

        for (int i = 0; i < samples.size(); i++) {
            Sample sample = samples.get(i);
            ReadRecord rec = read.get(i);
            String sampleRef = "#" + i + " (" + sample.name() + ")";
            Map<String, String> fields = rec.fields();

            assertEquals("Unexpected WAL filter type at " + sampleRef, sample.type(), rec.filterType());
            assertEquals("Unexpected whole-record encryption at " + sampleRef, encryptedWithoutKeys && sample.wholeRecordEncrypted(),
                RecordType.ENCRYPTED_RECORD.name().equals(fields.get(WalRecordFields.DECODED_TYPE)));

            int hidden = encryptedWithoutKeys ? sample.encryptedEntries() : 0;
            String expected = sample.record() instanceof DataRecord ? Integer.toString(hidden) : null;

            assertEquals("Unexpected encrypted entry count at " + sampleRef, expected, fields.get(ENCRYPTED_ENTRY_COUNT));

            byFilterType.computeIfAbsent(rec.filterType(), k -> new ArrayList<>()).add(rec);
            named.add(new NamedRecord(sample.name(), fields));
        }

        for (Map.Entry<RecordType, Class<? extends WALRecord>> entry : recordClasses.entrySet()) {
            RecordType type = expectedFilterType(entry.getKey());
            Class<? extends WALRecord> cls = entry.getValue();
            List<ReadRecord> records = byFilterType.get(type);

            assertNotNull("No sample read for " + type, records);

            if (!encryptedWithoutKeys) {
                checkRecordEnums(cls, records);

                if (DataRecord.class.isAssignableFrom(cls))
                    checkDataRecordFormats(type, records);
                else
                    checkRecordFormats(cls, records);
            }
        }

        return named;
    }

    /** Released JARs can combine classes that the local build places in separate modules. */
    private static List<Class<?>> loadCoreClasses(Class<?> binaryCls) throws Exception {
        ClassLoader ldr = WALRecord.class.getClassLoader();
        URL[] roots = List.of(WALRecord.class, CacheObject.class, binaryCls, GridCacheVersion.class).stream()
            .map(cls -> cls.getProtectionDomain().getCodeSource().getLocation())
            .distinct()
            .toArray(URL[]::new);

        try (URLClassLoader paths = new URLClassLoader(roots, null)) {
            List<Class<?>> types = new ArrayList<>();

            for (String name : ClassPath.from(paths).getAllClasses().stream()
                .map(ClassPath.ClassInfo::getName)
                .filter(n -> n.startsWith(IGNITE_PKG))
                .sorted()
                .toList())
                types.add(Class.forName(name, false, ldr));

            return types;
        }
    }

    /** @return One concrete class per record type that the active WAL mode writes directly. */
    private static Map<RecordType, Class<? extends WALRecord>> sampleRecordClasses(
        List<Class<?>> classes,
        boolean encrypted
    ) throws InstantiationException {
        Map<RecordType, Class<? extends WALRecord>> res = new EnumMap<>(RecordType.class);

        for (Class<?> raw : classes) {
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

        // The CDC_DATA_RECORD reader expects plain entries. The unencrypted WAL test covers this type.
        if (encrypted)
            res.remove(RecordType.CDC_DATA_RECORD);

        return Maps.immutableEnumMap(res);
    }

    /** Collects every registered B+tree page layout, including outer holders and inline-payload collections on {@link PageIO}. */
    private static List<BPlusIO<?>> pageLayouts(List<Class<?>> coreClasses) throws Exception {
        Set<IOVersions<?>> grps = new LinkedHashSet<>();

        for (Class<?> cls : coreClasses) {
            for (Field fld : cls.getDeclaredFields()) {
                if (!Modifier.isStatic(fld.getModifiers()))
                    continue;

                Class<?> fldType = fld.getType();
                boolean inlineRegistry = cls == PageIO.class && Collection.class.isAssignableFrom(fldType);

                if (fldType != IOVersions.class && !inlineRegistry)
                    continue;

                fld.setAccessible(true);
                Object val = fld.get(null);

                if (val instanceof IOVersions<?> grp)
                    grps.add(grp);
                else if (val instanceof Collection<?> col) {
                    for (Object elem : col) {
                        if (elem instanceof IOVersions<?> grp)
                            grps.add(grp);
                    }
                }
            }
        }

        Set<BPlusIO<?>> layouts = new TreeSet<>(
            Comparator.<BPlusIO<?>>comparingInt(PageIO::getType)
                .thenComparingInt(PageIO::getVersion)
                .thenComparing(io -> io.getClass().getName()));

        for (IOVersions<?> grp : grps) {
            for (int v = 1; v <= grp.latest().getVersion(); v++) {
                if (grp.forVersion(v) instanceof BPlusIO<?> io) {
                    assertTrue("Unexpected B+tree layout " + io, PageIO.getBPlusIO(io.getType(), v) == io);
                    layouts.add(io);
                }
            }
        }

        return List.copyOf(layouts);
    }

    /** Cross-checks declared {@code PageIO.T_*} constants independently of the {@link IOVersions} field scan. */
    private void checkDiscoveredLayouts() throws Exception {
        // PageIO declares only the endpoints of the inline ranges. Read the bound from the writer's JVM.
        int maxPayload = PageIO.class.getField("MAX_PAYLOAD_SIZE").getInt(null);
        Set<BPlusIO<?>> found = new HashSet<>(pageLayouts);

        for (int i = 0; i < maxPayload; i++) {
            for (IOVersions<?> grp : List.of(PageIO.getInnerVersions(i), PageIO.getLeafVersions(i))) {
                for (int v = 1; v <= grp.latest().getVersion(); v++) {
                    assertTrue("Missing B+tree format " + grp.getType() + ":" + v,
                        found.contains(grp.forVersion(v)));
                }
            }
        }

        for (Field fld : PageIO.class.getFields()) {
            if (!Modifier.isStatic(fld.getModifiers()) || !fld.getName().startsWith("T_") || "T_MARKER_PAGE".equals(fld.getName()))
                continue;

            int type = fld.getInt(null);

            if (PageIO.getPageIO(type, 1) instanceof BPlusIO<?> io)
                assertTrue("Missing B+tree format " + fld.getName(), found.contains(io));
        }
    }

    /** Discovers key, value, and canonical cache-version wire codes before sample generation. */
    private ImmutableBiMap<Byte, Class<? extends GridCacheVersion>> discoverFormats(List<Class<?>> coreClasses) throws Exception {
        for (Field fld : CacheObject.class.getFields()) {
            if (Modifier.isStatic(fld.getModifiers()) && fld.getType() == byte.class && fld.getName().startsWith("TYPE_"))
                expectedVals.add(fld.getByte(null));
        }

        Map<Byte, Class<? extends GridCacheVersion>> verByCode = new TreeMap<>();

        for (Class<?> cls : coreClasses) {
            if (Modifier.isAbstract(cls.getModifiers()))
                continue;

            if (KeyCacheObject.class.isAssignableFrom(cls))
                expectedKeys.add(((KeyCacheObject)GridUnsafe.allocateInstance(cls)).cacheObjectType());

            if (GridCacheVersion.class.isAssignableFrom(cls)) {
                GridCacheVersion ver = generate(cls.asSubclass(GridCacheVersion.class));
                ByteBuffer buf = ByteBuffer.allocate(CacheVersionIO.size(ver, false));
                CacheVersionIO.write(buf, ver, false);
                byte code = buf.get(0);

                if (!verByCode.containsKey(code)) {
                    buf.flip();
                    verByCode.put(code, CacheVersionIO.read(buf, false).getClass());
                }
            }
        }

        return ImmutableBiMap.copyOf(verByCode);
    }

    /** */
    private void buildSamples() throws Exception {
        for (Class<? extends WALRecord> cls : recordClasses.values()) {
            if (DataRecord.class.isAssignableFrom(cls))
                addDataRecords(cls.asSubclass(DataRecord.class));
            else
                addRecords(cls);
        }
    }

    /** @return Storage-format dimensions for {@code cls}. */
    private Map<Field, Collection<?>> recordChoices(Class<? extends WALRecord> cls) {
        Map<Field, Collection<?>> choices = new LinkedHashMap<>();

        for (Field fld : formatFields(cls)) {
            if (BPlusIO.class.isAssignableFrom(fld.getType()))
                choices.put(fld, pageLayouts.stream().filter(fld.getType()::isInstance).toList());
            else if (fld.getType() == GridCacheVersion.class)
                choices.put(fld, withNull(vers.keySet()));
            else
                choices.put(fld, vers.keySet());
        }

        return choices;
    }

    /** @return Direct enum and encoded partition-state axes for {@code cls}. */
    private List<EnumAxis> recordEnumAxes(Class<? extends WALRecord> cls) {
        List<EnumAxis> axes = new ArrayList<>();

        for (Field fld : fields(cls)) {
            if (fld.getType().isEnum())
                axes.add(new EnumAxis(fld, fld.getType().getEnumConstants(), false));
        }

        if (cls == PartitionMetaStateRecord.class) {
            Field stateFld = Objects.requireNonNull(U.findField(PartitionMetaStateRecord.class, "state"));
            GridDhtPartitionState[] states = GridDhtPartitionState.values();
            Byte[] ords = new Byte[states.length];

            for (int i = 0; i < states.length; i++)
                ords[i] = (byte)states[i].ordinal();

            axes.add(new EnumAxis(stateFld, ords, true));
        }

        return axes;
    }

    /**
     * Emits the Cartesian product of storage-format choices on {@code cls} while cycling all enum constants
     * across those samples without multiplying format combinations by enum sizes.
     */
    private void addRecords(Class<? extends WALRecord> cls) throws Exception {
        Map<Field, Collection<?>> choices = recordChoices(cls);
        List<EnumAxis> enumAxes = recordEnumAxes(cls);
        boolean hasBPlusIo = choices.keySet().stream().anyMatch(fld -> BPlusIO.class.isAssignableFrom(fld.getType()));
        Field rowBytesFld = hasBPlusIo ? Objects.requireNonNull(U.findField(cls, "rowBytes")) : null;

        List<Field> baseFlds = new ArrayList<>(fields(cls));
        baseFlds.removeAll(choices.keySet());

        for (EnumAxis axis : enumAxes)
            baseFlds.remove(axis.field());

        if (rowBytesFld != null)
            baseFlds.remove(rowBytesFld);

        List<Object[]> formatRows = List.copyOf(cartesianProduct(choices.values().toArray(Collection<?>[]::new)));
        int maxEnums = enumAxes.stream().mapToInt(a -> a.values().length).max().orElse(0);
        int total = Math.max(formatRows.size(), maxEnums);

        List<? extends WALRecord> records = generate(cls, baseFlds, total);

        for (int sampleIdx = 0; sampleIdx < total; sampleIdx++) {
            WALRecord rec = records.get(sampleIdx);
            Object[] row = formatRows.get(sampleIdx % formatRows.size());
            int idx = 0;
            StringBuilder name = new StringBuilder(rec.type().name());

            for (Field fld : choices.keySet()) {
                Object choice = row[idx++];

                if (choice instanceof BPlusIO<?> io) {
                    fld.set(rec, io);
                    rowBytesFld.set(rec, bytes(io.getItemSize()));
                    name.append(' ').append(pageFormat(io));
                }
                else {
                    Object val = fld.getType() == Set.class
                        ? new LinkedHashSet<>(List.of(version(choice), version(choice)))
                        : version(choice);
                    fld.set(rec, val);
                    name.append(' ').append(fld.getName()).append('=').append(choice);
                }
            }

            for (EnumAxis axis : enumAxes) {
                Object val = axis.values()[sampleIdx % axis.values().length];
                axis.field().set(rec, val);
                name.append(' ').append(axis.label(val));
            }

            emit(name.toString(), rec);
        }
    }

    /** {@link DataRecord} declares {@code writeEntries} as {@link Object}, so entry formats are combined explicitly. */
    private void addDataRecords(Class<? extends DataRecord> cls) throws Exception {
        List<KeyCacheObject> keys = List.of(key(rnd.nextInt()), key(binary("WalKey")));
        List<CacheObject> vals = List.of(
            value(rnd.nextLong()),
            value(bytes(BYTES_LEN)),
            value(binary("WalValue")),
            value(ctx.cacheObjects().buildEnum("WalEnum", 1))
        );

        assertEquals("Key formats", expectedKeys, keys.stream().map(CacheObject::cacheObjectType).collect(Collectors.toSet()));
        assertEquals("Value formats", expectedVals, vals.stream().map(CacheObject::cacheObjectType).collect(Collectors.toSet()));

        List<EnumAxis> enumAxes = recordEnumAxes(cls);
        List<Field> baseFlds = new ArrayList<>(fields(cls));
        baseFlds.remove(U.findField(cls, "writeEntries"));

        for (EnumAxis axis : enumAxes)
            baseFlds.remove(axis.field());

        Collection<Object[]> rows = cartesianProduct(keys, withNull(vals), withNull(vers.keySet()), vers.keySet());
        // The last record holds two distinct entries.
        List<? extends DataRecord> records = generate(cls, baseFlds, rows.size() + 1);

        for (EnumAxis axis : enumAxes) {
            for (int i = 0; i < records.size(); i++)
                axis.field().set(records.get(i), axis.values()[i % axis.values().length]);
        }

        List<DataEntry> entries = new ArrayList<>(rows.size());
        int nonDelIdx = 0;

        for (Object[] row : rows) {
            KeyCacheObject key = (KeyCacheObject)row[0];
            CacheObject val = row[1] == Choice.ABSENT ? null : (CacheObject)row[1];
            GridCacheOperation op = val == null
                ? GridCacheOperation.DELETE
                : NON_DELETE_OPS.get(nonDelIdx++ % NON_DELETE_OPS.size());

            DataEntry entry = new DataEntry(
                ctx.cacheId(),
                key,
                val,
                op,
                version(row[2]),
                version(row[3]),
                rnd.nextLong(),
                key.partition(),
                rnd.nextLong(),
                (byte)rnd.nextInt()
            );

            DataRecord rec = records.get(entries.size()).setWriteEntries(List.of(entry));
            entries.add(entry);

            emit(cls.getSimpleName() + ' ' + key.cacheObjectType() + '/' + (val == null ? "-" : val.cacheObjectType()) +
                '/' + row[2] + '/' + row[3], rec);
        }

        DataEntry first = entries.get(0);
        DataEntry second = entries.stream()
            .filter(e -> e.key() != first.key() && e.value() != null && e.value() != first.value() && e.op() != first.op())
            .findFirst()
            .orElseThrow();

        DataRecord pairRec = records.get(rows.size()).setWriteEntries(List.of(first, second));

        emit(cls.getSimpleName() + " pair", pairRec);
    }

    /** */
    private KeyCacheObject key(Object obj) throws Exception {
        return (KeyCacheObject)ctx.toCacheKeyObject(obj).prepareForCache(ctx.cacheObjectContext());
    }

    /** */
    private CacheObject value(Object obj) throws Exception {
        return ctx.toCacheObject(obj).prepareForCache(ctx.cacheObjectContext());
    }

    /** */
    private Object binary(String name) {
        return ctx.cacheObjects().builder(name).setField("id", rnd.nextInt()).build();
    }

    /** */
    private GridCacheVersion version(Object code) throws Exception {
        return code == Choice.ABSENT ? null : generate(vers.get(code));
    }

    /** */
    private static List<Object> withNull(Collection<?> choices) {
        List<Object> all = new ArrayList<>(choices);
        all.add(Choice.ABSENT);

        return all;
    }

    /** */
    private byte[] bytes(int size) {
        byte[] bytes = new byte[size];
        rnd.nextBytes(bytes);

        return bytes;
    }

    /** @return Cached editable fields for {@code cls}. */
    private List<Field> fields(Class<?> cls) {
        return fieldsByCls.computeIfAbsent(cls, WalRecordFields::instanceFields);
    }

    /** Allocates {@code cls} without running constructors and fills all editable fields once. */
    private <T> T generate(Class<T> cls) throws Exception {
        return generate(cls, fields(cls), 1).get(0);
    }

    /** Build one model per batch. Only a subset of the shared selectors applies to any given record class. */
    private <T> List<T> generate(Class<T> cls, List<Field> flds, int cnt) throws Exception {
        List<T> objects = Instancio.<T>ofList(() -> cls).size(cnt).withSettings(SETTINGS).withSeed(rnd.nextLong())
            .lenient()
            .ignore(Select.fields(f -> WalRecordFields.isBaseClass(f.getDeclaringClass())
                || f.getDeclaringClass().isAssignableFrom(cls) && !flds.contains(f)))
            .supply(Select.all(byte[].class), () -> bytes(BYTES_LEN))
            .supply(Select.fields(f -> f.getDeclaringClass() == PageSnapshot.class && f.getType() == byte[].class),
                () -> bytes(ctx.dataRegion().pageMemory().pageSize()))
            .supply(Select.allInts(), () -> rnd.nextInt())
            .supply(Select.allShorts(), () -> (short)rnd.nextInt())
            .supply(Select.allBytes(), () -> (byte)rnd.nextInt())
            .supply(Select.allLongs(), () -> rnd.nextLong())
            // CacheVersionIO calls a constructor that rejects negative versions.
            .supply(Select.field(GridCacheVersion.class, "topVer"), () -> rnd.nextInt() & Integer.MAX_VALUE)
            .supply(Select.field(GridCacheVersion.class, "order"), () -> rnd.nextLong() & Long.MAX_VALUE)
            // Only records in the test cache group will be encrypted.
            .set(Select.fields(f -> f.getType() == int.class && f.getName().equals("grpId")), ctx.cacheId())
            .set(Select.all(IgniteProductVersion.class), node.version())
            .supply(Select.all(CacheState.class), this::cacheState)
            .create();

        // Instancio may leave a field unset when it cannot resolve an interface.
        for (Field fld : flds) {
            if (fld.getType().isPrimitive())
                continue;

            for (T obj : objects) {
                if (fld.get(obj) == null)
                    fail("No sample value for " + fld);
            }
        }

        return objects;
    }

    /** {@link CacheState#addPartitionState} keeps the three internal arrays and increasing partition IDs in sync. */
    private CacheState cacheState() {
        CacheState state = new CacheState(ELEM_CNT);

        for (int i = 0; i < ELEM_CNT; i++)
            state.addPartitionState(i, rnd.nextLong(), rnd.nextLong(), (byte)rnd.nextInt());

        return state;
    }

    /** Verifies exact serialized size in an isolated buffer before reserving space in a real WAL segment. */
    private void emit(String name, WALRecord rec) throws Exception {
        if (rec instanceof PageSnapshot page)
            assertEquals("Unexpected sample page length", ctx.dataRegion().pageMemory().pageSize(), page.pageData().length);

        int size = probeSerializer.size(rec);

        if (probeBuf.capacity() < size)
            probeBuf = ByteBuffer.allocate(Math.max(size, probeBuf.capacity() * 2)).order(GridUnsafe.NATIVE_BYTE_ORDER);

        probeBuf.clear().limit(size);

        try {
            rec.size(size);
            rec.position(new WALPointer(0, 0, size));
            probeSerializer.writeRecord(rec, probeBuf);
            assertEquals("Size mismatch for " + name, size, probeBuf.position());
        }
        finally {
            WAL_POS_FIELD.set(rec, null);
            rec.size(0);
        }

        boolean encEnabled = ctx.config().isEncryptionEnabled();
        boolean wholeRecEnc = encEnabled && rec instanceof WalRecordCacheGroupAware
            && rec.type() != RecordType.METASTORE_DATA_RECORD;
        int entriesEnc = encEnabled && rec instanceof DataRecord data ? data.entryCount() : 0;

        samples.add(new Sample(name, expectedFilterType(rec.type()), rec, wholeRecEnc, entriesEnc));
    }

    /** */
    private RecordType expectedFilterType(RecordType type) {
        return ctx.config().isEncryptionEnabled() && type == RecordType.DATA_RECORD_V2
            ? RecordType.ENCRYPTED_DATA_RECORD_V3
            : type;
    }

    /** Independently checks that every direct enum constant and partition state for {@code cls} was read back. */
    private static void checkRecordEnums(Class<? extends WALRecord> cls, List<ReadRecord> records) {
        for (Field fld : WalRecordFields.instanceFields(cls)) {
            if (fld.getType().isEnum())
                checkEnumField(records, fld.getName(), (Enum<?>[])fld.getType().getEnumConstants());
        }

        if (cls == PartitionMetaStateRecord.class)
            checkEnumField(records, WalRecordFields.PARTITION_STATE, GridDhtPartitionState.values());
    }

    /** Check the enum names included in the cross-version comparison. */
    private static void checkEnumField(List<ReadRecord> records, String field, Enum<?>[] constants) {
        Set<String> expected = Arrays.stream(constants).map(Enum::name).collect(Collectors.toSet());
        Set<String> actual = records.stream().map(rec -> rec.fields().get(field)).collect(Collectors.toSet());
        Set<String> missing = Sets.difference(expected, actual);

        assertTrue("Missing constants for " + records.get(0).filterType() + '.' + field + ": " + missing, missing.isEmpty());
    }

    /** Independently builds expected B+tree and cache-version combinations and subtracts observed decoded tuples. */
    private void checkRecordFormats(Class<? extends WALRecord> cls, List<ReadRecord> records) {
        List<Set<Object>> expectedAxes = new ArrayList<>();

        for (Field fld : formatFields(cls)) {
            if (BPlusIO.class.isAssignableFrom(fld.getType())) {
                expectedAxes.add(pageLayouts.stream()
                    .filter(fld.getType()::isInstance)
                    .map(io -> (Object)pageFormat(io))
                    .collect(Collectors.toCollection(LinkedHashSet::new)));
            }
            else if (fld.getType() == GridCacheVersion.class)
                expectedAxes.add(Sets.union(vers.keySet(), Set.of(Choice.ABSENT)));
            else
                expectedAxes.add(vers.keySet().stream().map(Set::<Object>of).collect(Collectors.toCollection(LinkedHashSet::new)));
        }

        if (expectedAxes.isEmpty())
            return;

        checkFormats(cls.getSimpleName(), records, Sets.cartesianProduct(expectedAxes));
    }

    /** Independently checks key/value/version combinations, allowed WAL operations, and the two-entry pair. */
    private void checkDataRecordFormats(RecordType type, List<ReadRecord> records) {
        checkFormats(type.name(), records, Sets.cartesianProduct(
            expectedKeys,
            Sets.union(expectedVals, Set.of(Choice.ABSENT)),
            Sets.union(vers.keySet(), Set.of(Choice.ABSENT)),
            vers.keySet()
        ));

        assertTrue("Missing two-entry sample with distinct keys, values, and operations for " + type,
            records.stream().anyMatch(ReadRecord::distinctPair));

        Set<GridCacheOperation> ops = records.stream()
            .flatMap(rec -> rec.fields().entrySet().stream())
            .filter(e -> e.getKey().startsWith("writeEntries") && e.getKey().endsWith(".op"))
            .map(e -> GridCacheOperation.valueOf(e.getValue()))
            .collect(Collectors.toCollection(() -> EnumSet.noneOf(GridCacheOperation.class)));

        assertEquals("Unexpected WAL coverage of GridCacheOperation for " + type, EnumSet.complementOf(NOT_WRITTEN_OPS), ops);
    }

    /** Repeating a combination must not compensate for omitting a different one. */
    private static void checkFormats(String type, List<ReadRecord> records, Set<List<Object>> expected) {
        Set<List<Object>> observed = records.stream().map(ReadRecord::formats).collect(Collectors.toSet());
        Set<List<Object>> missing = Sets.difference(expected, observed);

        if (!missing.isEmpty())
            fail("Missing formats for " + type + ": " + missing);
    }

    /** Collect the format codes while the writer still has the decoded objects and its version registry. */
    ReadRecord recordWithFormats(RecordType type, Map<String, String> snapshot, WALRecord rec) throws Exception {
        if (rec instanceof DataRecord data) {
            if (!"0".equals(snapshot.get(ENCRYPTED_ENTRY_COUNT)))
                return new ReadRecord(type, snapshot);

            List<DataEntry> entries = data.writeEntries();

            if (entries.size() == 1) {
                DataEntry entry = entries.get(0);

                for (Field fld : fields(DataEntry.class))
                    checkSnapshotField(snapshot, "writeEntries[0]." + fld.getName());

                return new ReadRecord(type, snapshot, List.of(
                    entry.key().cacheObjectType(),
                    entry.value() == null ? Choice.ABSENT : entry.value().cacheObjectType(),
                    versionCode(entry.nearXidVersion()),
                    versionCode(entry.writeVersion())
                ), false);
            }

            return new ReadRecord(type, snapshot, List.of(), entries.size() == 2 && distinct(entries.get(0), entries.get(1)));
        }

        List<Field> flds = formatFields(rec.getClass());

        if (flds.isEmpty())
            return new ReadRecord(type, snapshot);

        List<Object> codes = new ArrayList<>(flds.size());

        for (Field fld : flds) {
            checkSnapshotField(snapshot, fld.getName());

            Object val = fld.get(rec);

            if (val instanceof BPlusIO<?> io)
                codes.add(pageFormat(io));
            else if (val instanceof Set<?> set)
                codes.add(set.stream().map(this::versionCode).collect(Collectors.toSet()));
            else
                codes.add(versionCode(val));
        }

        return new ReadRecord(type, snapshot, codes, false);
    }

    /** A format seen in memory is only tested across versions if its fields reach the snapshot. */
    private static void checkSnapshotField(Map<String, String> fields, String path) {
        assertTrue("Missing field in WAL snapshot: " + path, fields.containsKey(path)
            || fields.keySet().stream().anyMatch(key -> key.startsWith(path + '.')));
    }

    /** */
    private Object versionCode(@Nullable Object ver) {
        if (ver == null)
            return Choice.ABSENT;

        Byte code = vers.inverse().get(ver.getClass());

        assertNotNull("Unknown GridCacheVersion class: " + ver.getClass().getName(), code);

        return code;
    }

    /** */
    private static boolean distinct(DataEntry first, DataEntry second) throws IgniteCheckedException {
        return first.key() != null && second.key() != null && second.value() != null
            && first.op() != second.op()
            && !sameCacheObject(first.key(), second.key())
            && !sameCacheObject(first.value(), second.value());
    }

    /** */
    private static boolean sameCacheObject(@Nullable CacheObject a, @Nullable CacheObject b) throws IgniteCheckedException {
        if (a == null || b == null)
            return a == b;

        return a.cacheObjectType() == b.cacheObjectType() && Arrays.equals(a.valueBytes(null), b.valueBytes(null));
    }

    /** */
    private static String pageFormat(BPlusIO<?> io) {
        return io.getType() + ":" + io.getVersion();
    }

    /** */
    private static boolean isVersionSetField(Field fld) {
        return fld.getType() == Set.class && fld.getGenericType() instanceof ParameterizedType pt
            && pt.getActualTypeArguments()[0] == GridCacheVersion.class;
    }

    /** @return Cached format-bearing fields of {@code recCls} in declaration hierarchy order. */
    private List<Field> formatFields(Class<?> recCls) {
        return formatFields.computeIfAbsent(recCls, cls -> fields(cls).stream()
            .filter(fld -> BPlusIO.class.isAssignableFrom(fld.getType())
                || fld.getType() == GridCacheVersion.class
                || isVersionSetField(fld))
            .toList());
    }

    /** Direct enum or ordinal-encoded partition-state field varied across samples. */
    private record EnumAxis(Field field, Object[] values, boolean partitionState) {
        /** @return Diagnostic label for {@code val} on this axis. */
        String label(Object val) {
            Object readable = partitionState ? GridDhtPartitionState.fromOrdinal((Byte)val) : val;

            return field.getName() + '=' + readable;
        }
    }

    /** Sample record and its expected WAL type and encryption behavior. */
    private record Sample(
        String name,
        RecordType type,
        WALRecord record,
        boolean wholeRecordEncrypted,
        int encryptedEntries
    ) { }

    /** Only the writing version needs the format combination and the multi-entry check. */
    record ReadRecord(RecordType filterType, Map<String, String> fields, List<Object> formats, boolean distinctPair) {
        /** */
        ReadRecord(RecordType filterType, Map<String, String> fields) {
            this(filterType, fields, List.of(), false);
        }
    }

    /** Snapshot of one decoded WAL record paired with its unique sample name. */
    record NamedRecord(String name, Map<String, String> fields) implements Serializable { }
}

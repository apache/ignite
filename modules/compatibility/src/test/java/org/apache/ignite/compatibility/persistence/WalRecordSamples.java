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
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;
import com.google.common.collect.Iterators;
import com.google.common.collect.Lists;
import org.apache.ignite.Ignite;
import org.apache.ignite.compatibility.persistence.WalFormats.Choice;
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
import org.apache.ignite.internal.processors.cache.persistence.wal.WALPointer;
import org.apache.ignite.internal.processors.cache.persistence.wal.serializer.RecordSerializer;
import org.apache.ignite.internal.processors.cache.persistence.wal.serializer.RecordSerializerFactoryImpl;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.util.GridUnsafe;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteProductVersion;
import org.instancio.Instancio;
import org.instancio.InstancioApi;
import org.instancio.Select;
import org.instancio.settings.InstantiationStrategies;
import org.instancio.settings.InstantiationStrategy;
import org.instancio.settings.Keys;
import org.instancio.settings.OnSetFieldError;
import org.instancio.settings.Settings;

import static org.apache.ignite.compatibility.persistence.WalFormats.NOT_WRITTEN_OPS;
import static org.apache.ignite.compatibility.persistence.WalFormats.VERSION_SET_TYPE;
import static org.apache.ignite.compatibility.persistence.WalFormats.WRITE_ENTRIES;
import static org.apache.ignite.compatibility.persistence.WalFormats.instanceFields;
import static org.apache.ignite.compatibility.persistence.WalFormats.pageFormat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

/** Generates deterministic WAL sample records from {@link WalFormats} and probes their serialized byte sizes. */
final class WalRecordSamples {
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

    /** Writing node. */
    private final IgniteEx node;

    /** Target cache context. */
    private final GridCacheContext<?, ?> ctx;

    /** Discovered WAL formats for the writing JVM. */
    private final WalFormats formats;

    /** Serializer of the writing node used to verify exact serialized byte counts before logging to WAL. */
    private final RecordSerializer probeSerializer;

    /** Reusable buffer for {@link #probeSerializer} size checks. */
    private ByteBuffer probeBuf = ByteBuffer.allocate(8192).order(GridUnsafe.NATIVE_BYTE_ORDER);

    /** Fixed seed keeps the samples reproducible. */
    private final Random rnd = new Random(29339L);

    /** Probed records in WAL write order. */
    private final List<WALRecord> records = new ArrayList<>();

    /** Expected WAL metadata for each sample in write order. */
    private final List<SampleSpec> specs = new ArrayList<>();

    /** */
    private WalRecordSamples(Ignite node, String cacheName, WalFormats formats) throws Exception {
        this.node = (IgniteEx)node;
        ctx = this.node.cachex(cacheName).context();
        this.formats = formats;

        GridCacheSharedContext<?, ?> sctx = this.node.context().cache().context();
        probeSerializer = new RecordSerializerFactoryImpl(sctx).createSerializer(sctx.wal().serializerVersion());
    }

    /** @return Generated and size-probed WAL sample set for {@code cacheName} on {@code node}. */
    static WalRecordSamples generate(Ignite node, String cacheName, WalFormats formats) throws Exception {
        WalRecordSamples res = new WalRecordSamples(node, cacheName, formats);

        res.buildSamples();

        node.log().info("Generated WAL compatibility samples [ver=" + node.version() +
            ", encrypted=" + formats.encrypted() + ", total=" + res.records.size() + ']');

        return res;
    }

    /** @return Records in WAL write order. */
    List<WALRecord> records() {
        return Collections.unmodifiableList(records);
    }

    /** @return Expected per-position WAL metadata in write order. */
    List<SampleSpec> specs() {
        return Collections.unmodifiableList(specs);
    }

    /** */
    private void buildSamples() throws Exception {
        for (Class<? extends WALRecord> cls : formats.recordClasses().values()) {
            if (DataRecord.class.isAssignableFrom(cls))
                addDataRecords(cls.asSubclass(DataRecord.class));
            else
                addRecords(cls);
        }
    }

    /**
     * Emits the Cartesian product of storage-format choices on {@code cls} while cycling all enum constants
     * across those samples without multiplying format combinations by enum sizes.
     */
    private void addRecords(Class<? extends WALRecord> cls) throws Exception {
        List<Field> formatFlds = instanceFields(cls).stream()
            .filter(fld -> BPlusIO.class.isAssignableFrom(fld.getType())
                || fld.getType() == GridCacheVersion.class
                || VERSION_SET_TYPE.equals(fld.getGenericType()))
            .toList();

        boolean hasBPlusIo = formatFlds.stream().anyMatch(fld -> BPlusIO.class.isAssignableFrom(fld.getType()));
        Field rowBytesFld = hasBPlusIo ? Objects.requireNonNull(U.findField(cls, "rowBytes")) : null;

        List<Field> baseFlds = new ArrayList<>(instanceFields(cls));
        baseFlds.removeAll(formatFlds);

        if (rowBytesFld != null)
            baseFlds.remove(rowBytesFld);

        List<List<Object>> formatRows = Lists.cartesianProduct(formatFlds.stream().map(this::choicesFor).toList());
        List<Field> enumFlds = baseFlds.stream().filter(fld -> valueType(fld).isEnum()).toList();
        int maxConstants = enumFlds.stream().mapToInt(fld -> valueType(fld).getEnumConstants().length).max().orElse(0);
        int total = Math.max(formatRows.size(), maxConstants);

        List<? extends WALRecord> batch = generateBatch(cls, baseFlds, total);

        for (int sampleIdx = 0; sampleIdx < total; sampleIdx++) {
            WALRecord rec = batch.get(sampleIdx);
            List<Object> row = formatRows.get(sampleIdx % formatRows.size());
            StringBuilder name = new StringBuilder(rec.type().name());

            for (int i = 0; i < formatFlds.size(); i++) {
                Field fld = formatFlds.get(i);
                Object choice = row.get(i);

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

            for (Field fld : enumFlds) {
                Object val = fld.get(rec);

                name.append(' ').append(fld.getName()).append('=')
                    .append(val instanceof Byte b ? GridDhtPartitionState.fromOrdinal(b) : val);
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

        assertEquals("Key formats", formats.keyTypes(), keys.stream().map(CacheObject::cacheObjectType).collect(Collectors.toSet()));
        assertEquals("Value formats", formats.valTypes(), vals.stream().map(CacheObject::cacheObjectType).collect(Collectors.toSet()));

        List<Field> baseFlds = new ArrayList<>(instanceFields(cls));
        baseFlds.remove(WRITE_ENTRIES);

        Set<Byte> verCodes = formats.versions().keySet();
        List<List<Object>> rows = Lists.cartesianProduct(keys, withNull(vals), withNull(verCodes), List.copyOf(verCodes));

        // The last record holds two distinct entries.
        List<? extends DataRecord> batch = generateBatch(cls, baseFlds, rows.size() + 1);

        List<DataEntry> entries = new ArrayList<>(rows.size());
        Iterator<GridCacheOperation> ops = Iterators.cycle(NON_DELETE_OPS);

        for (List<Object> row : rows) {
            KeyCacheObject key = (KeyCacheObject)row.get(0);
            CacheObject val = row.get(1) == Choice.ABSENT ? null : (CacheObject)row.get(1);
            GridCacheOperation op = val == null ? GridCacheOperation.DELETE : ops.next();

            DataEntry entry = new DataEntry(
                ctx.cacheId(),
                key,
                val,
                op,
                version(row.get(2)),
                version(row.get(3)),
                rnd.nextLong(),
                key.partition(),
                rnd.nextLong(),
                (byte)rnd.nextInt()
            );

            DataRecord rec = batch.get(entries.size()).setWriteEntries(List.of(entry));
            entries.add(entry);

            emit(cls.getSimpleName() + ' ' + key.cacheObjectType() + '/' + (val == null ? "-" : val.cacheObjectType()) +
                '/' + row.get(2) + '/' + row.get(3), rec);
        }

        DataEntry first = entries.get(0);
        DataEntry second = entries.stream()
            .filter(e -> e.key() != first.key() && e.value() != null && e.value() != first.value() && e.op() != first.op())
            .findFirst()
            .orElseThrow();

        DataRecord pairRec = batch.get(rows.size()).setWriteEntries(List.of(first, second));

        emit(cls.getSimpleName() + " pair", pairRec);
    }

    /** Storage-format choices for a field. */
    private List<?> choicesFor(Field fld) {
        if (BPlusIO.class.isAssignableFrom(fld.getType()))
            return formats.pageLayouts().stream().filter(fld.getType()::isInstance).toList();

        Set<Byte> verCodes = formats.versions().keySet();

        return fld.getType() == GridCacheVersion.class ? withNull(verCodes) : List.copyOf(verCodes);
    }

    /** {@link PartitionMetaStateRecord} stores a {@link GridDhtPartitionState} as a byte. */
    private static Class<?> valueType(Field fld) {
        if (fld.getDeclaringClass() == PartitionMetaStateRecord.class && fld.getName().equals("state"))
            return GridDhtPartitionState.class;

        return fld.getType();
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
        if (code == Choice.ABSENT)
            return null;

        Class<? extends GridCacheVersion> cls = formats.versions().get(code);

        return generateBatch(cls, instanceFields(cls), 1).get(0);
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

    /** Build one model per batch. Only a subset of the shared selectors applies to any given record class. */
    private <T> List<T> generateBatch(Class<T> cls, List<Field> flds, int cnt) throws Exception {
        InstancioApi<List<T>> builder = Instancio.<T>ofList(() -> cls).size(cnt).withSettings(SETTINGS).withSeed(rnd.nextLong())
            .lenient()
            .ignore(Select.fields(f -> WalFormats.isBaseClass(f.getDeclaringClass())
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
            .set(Select.fields(f -> f.getType() == int.class && f.getName().equals("grpId")), ctx.groupId())
            .set(Select.all(IgniteProductVersion.class), node.version())
            .supply(Select.all(CacheState.class), this::cacheState);

        for (Field fld : flds) {
            Class<?> type = valueType(fld);

            if (!type.isEnum())
                continue;

            Iterator<Enum<?>> vals = Iterators.cycle((Enum<?>[])type.getEnumConstants());

            if (fld.getType() == byte.class)
                builder.supply(Select.fields(fld::equals), () -> (byte)vals.next().ordinal());
            else
                builder.supply(Select.fields(fld::equals), vals::next);
        }

        List<T> items = builder.create();

        // Instancio may leave a field unset when it cannot resolve an interface.
        for (Field fld : flds) {
            if (fld.getType().isPrimitive())
                continue;

            for (T item : items) {
                if (fld.get(item) == null)
                    fail("No sample value for " + fld);
            }
        }

        return items;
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

        boolean encEnabled = formats.encrypted();
        boolean wholeRecEnc = encEnabled && rec instanceof WalRecordCacheGroupAware
            && rec.type() != RecordType.METASTORE_DATA_RECORD;
        int entriesEnc = encEnabled && rec instanceof DataRecord data ? data.entryCount() : 0;

        records.add(rec);
        specs.add(new SampleSpec(name, formats.expectedFilterType(rec.type()), rec instanceof DataRecord, wholeRecEnc, entriesEnc));
    }

    /** Expected WAL metadata for one generated sample record. */
    record SampleSpec(
        String name,
        RecordType filterType,
        boolean dataRecord,
        boolean wholeRecordEncrypted,
        int encryptedEntries
    ) { }
}

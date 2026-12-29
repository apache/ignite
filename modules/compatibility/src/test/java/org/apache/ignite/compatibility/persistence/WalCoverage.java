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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import com.google.common.collect.ImmutableBiMap;
import com.google.common.collect.ImmutableSetMultimap;
import com.google.common.collect.LinkedHashMultimap;
import com.google.common.collect.SetMultimap;
import com.google.common.collect.Sets;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.compatibility.persistence.WalFormats.Choice;
import org.apache.ignite.compatibility.persistence.WalRecordSamples.Sample;
import org.apache.ignite.internal.pagemem.wal.record.DataEntry;
import org.apache.ignite.internal.pagemem.wal.record.DataRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.pagemem.wal.record.WalRecordCacheGroupAware;
import org.apache.ignite.internal.pagemem.wal.record.delta.PartitionMetaStateRecord;
import org.apache.ignite.internal.processors.cache.CacheObject;
import org.apache.ignite.internal.processors.cache.GridCacheOperation;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.BPlusIO;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.jetbrains.annotations.Nullable;

import static org.apache.ignite.compatibility.persistence.WalFormats.NOT_WRITTEN_OPS;
import static org.apache.ignite.compatibility.persistence.WalFormats.VERSION_SET_TYPE;
import static org.apache.ignite.compatibility.persistence.WalFormats.WRITE_ENTRIES;
import static org.apache.ignite.compatibility.persistence.WalFormats.instanceFields;
import static org.apache.ignite.compatibility.persistence.WalFormats.pageFormat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * Immutable expectation plan derived once from {@link WalFormats} and generated {@link Sample}s before WAL writing,
 * providing independent single-pass verifiers for decoded payloads and encrypted placeholders.
 */
final class WalCoverage {
    /** Bidirectional mapping between version protocol codes and canonical decoded classes. */
    private final ImmutableBiMap<Byte, Class<? extends GridCacheVersion>> versions;

    /** Per-position filter type and encryption expectations derived before WAL writing without retaining records. */
    private final List<Expectation> expectations;

    /** Required WAL filter types across the sample set. */
    private final Set<RecordType> expectedTypes;

    /** Required format-code tuples keyed by WAL filter type. */
    private final ImmutableSetMultimap<RecordType, List<Object>> expectedFormats;

    /** Required enum constant names keyed by {@code filterType.field}. */
    private final ImmutableSetMultimap<String, String> expectedEnums;

    /** {@link DataRecord} filter types requiring a two-entry distinct pair. */
    private final Set<RecordType> expectedDistinctPairs;

    /** Derives all filter, placeholder, enum, and format obligations once before the samples are logged to WAL. */
    WalCoverage(WalFormats formats, List<Sample> samples) {
        versions = formats.versions();
        expectations = buildExpectations(formats.encrypted(), samples);

        Set<RecordType> types = EnumSet.noneOf(RecordType.class);
        ImmutableSetMultimap.Builder<RecordType, List<Object>> fmtBuilder = ImmutableSetMultimap.builder();
        ImmutableSetMultimap.Builder<String, String> enumBuilder = ImmutableSetMultimap.builder();
        Set<RecordType> pairTypes = EnumSet.noneOf(RecordType.class);
        Set<Byte> verCodes = versions.keySet();

        for (Map.Entry<RecordType, Class<? extends WALRecord>> entry : formats.recordClasses().entrySet()) {
            RecordType filterType = expectedFilterType(entry.getKey(), formats.encrypted());
            Class<? extends WALRecord> cls = entry.getValue();

            types.add(filterType);

            for (Field fld : instanceFields(cls)) {
                if (fld.getType().isEnum())
                    putEnums(enumBuilder, filterType, fld.getName(), (Enum<?>[])fld.getType().getEnumConstants());
            }

            if (cls == PartitionMetaStateRecord.class)
                putEnums(enumBuilder, filterType, WalSnapshot.PARTITION_STATE, GridDhtPartitionState.values());

            if (DataRecord.class.isAssignableFrom(cls)) {
                fmtBuilder.putAll(filterType, Sets.cartesianProduct(
                    formats.keyTypes(),
                    Sets.union(formats.valTypes(), Set.of(Choice.ABSENT)),
                    Sets.union(verCodes, Set.of(Choice.ABSENT)),
                    verCodes
                ));

                pairTypes.add(filterType);
                putEnums(enumBuilder, filterType, WRITE_ENTRIES.getName() + ".op",
                    EnumSet.complementOf(NOT_WRITTEN_OPS).toArray(GridCacheOperation[]::new));
            }
            else {
                List<Set<Object>> expectedAxes = new ArrayList<>();

                for (Field fld : instanceFields(cls)) {
                    if (BPlusIO.class.isAssignableFrom(fld.getType())) {
                        expectedAxes.add(formats.pageLayouts().stream()
                            .filter(fld.getType()::isInstance)
                            .map(io -> (Object)pageFormat(io))
                            .collect(Collectors.toCollection(LinkedHashSet::new)));
                    }
                    else if (fld.getType() == GridCacheVersion.class)
                        expectedAxes.add(Sets.union(verCodes, Set.of(Choice.ABSENT)));
                    else if (VERSION_SET_TYPE.equals(fld.getGenericType()))
                        expectedAxes.add(verCodes.stream().map(Set::<Object>of).collect(Collectors.toCollection(LinkedHashSet::new)));
                }

                if (!expectedAxes.isEmpty())
                    fmtBuilder.putAll(filterType, Sets.cartesianProduct(expectedAxes));
            }
        }

        expectedTypes = Sets.immutableEnumSet(types);
        expectedFormats = fmtBuilder.build();
        expectedEnums = enumBuilder.build();
        expectedDistinctPairs = Sets.immutableEnumSet(pairTypes);
    }

    /** Verifies plain WAL segments or encrypted WAL segments decoded with keys in an independent single pass. */
    List<WalSnapshot> readPayloads(SnapshotReader reader) throws Exception {
        return readAndVerify(reader, false);
    }

    /** Verifies encrypted WAL segments read without keys in an independent single pass. */
    List<WalSnapshot> readEncryptedPlaceholders(SnapshotReader reader) throws Exception {
        return readAndVerify(reader, true);
    }

    /** */
    private List<WalSnapshot> readAndVerify(SnapshotReader reader, boolean encryptedWithoutKeys) throws Exception {
        Set<RecordType> unreadTypes = EnumSet.copyOf(expectedTypes);
        SetMultimap<RecordType, List<Object>> missingFormats = encryptedWithoutKeys
            ? LinkedHashMultimap.create()
            : LinkedHashMultimap.create(expectedFormats);
        SetMultimap<String, String> missingEnums = encryptedWithoutKeys
            ? LinkedHashMultimap.create()
            : LinkedHashMultimap.create(expectedEnums);
        Set<RecordType> missingDistinctPairs = encryptedWithoutKeys || expectedDistinctPairs.isEmpty()
            ? EnumSet.noneOf(RecordType.class)
            : EnumSet.copyOf(expectedDistinctPairs);
        int[] observedCnt = new int[1];

        List<WalSnapshot> snapshots = reader.read((idx, filterType, rec) -> {
            assertEquals("Unexpected WAL record index", observedCnt[0], idx);
            assertTrue("WAL reader returned extra record #" + idx + " of type " + filterType +
                " beyond expected " + expectations.size(), idx < expectations.size());

            observedCnt[0]++;

            Expectation exp = expectations.get(idx);
            WalSnapshot snap = WalSnapshot.capture(exp.name(), filterType, rec);
            String sampleRef = "#" + idx + " (" + exp.name() + ")";

            assertEquals("Unexpected WAL filter type at " + sampleRef, exp.filterType(), filterType);
            assertEquals("Unexpected whole-record encryption at " + sampleRef,
                encryptedWithoutKeys && exp.wholeRecordEncrypted(),
                RecordType.ENCRYPTED_RECORD.name().equals(snap.decodedType()));

            int hidden = encryptedWithoutKeys ? exp.encryptedEntries() : 0;
            String expectedHidden = exp.dataRecord() ? Integer.toString(hidden) : null;

            assertEquals("Unexpected encrypted entry count at " + sampleRef,
                expectedHidden, snap.fields().get(WalSnapshot.ENCRYPTED_ENTRY_COUNT));

            unreadTypes.remove(filterType);

            if (!encryptedWithoutKeys) {
                recordEnums(missingEnums, filterType, rec.getClass(), snap.fields());

                if (rec instanceof DataRecord data)
                    recordDataFormats(missingFormats, missingEnums, missingDistinctPairs, filterType, data, snap.fields());
                else
                    recordFormats(missingFormats, filterType, rec, snap.fields());
            }

            return snap;
        });

        assertEquals("WAL reader returned a different number of records than were written", expectations.size(), observedCnt[0]);
        assertTrue("No WAL samples read for types: " + unreadTypes, unreadTypes.isEmpty());

        if (!encryptedWithoutKeys) {
            assertTrue("Missing enum constants in WAL samples: " + missingEnums, missingEnums.isEmpty());
            assertTrue("Missing formats in WAL samples: " + missingFormats, missingFormats.isEmpty());
            assertTrue("Missing two-entry sample with distinct keys, values, and operations for: " + missingDistinctPairs,
                missingDistinctPairs.isEmpty());
        }

        return snapshots;
    }

    /** Derives per-position filter and encryption obligations without holding onto mutable {@link WALRecord} instances. */
    private static List<Expectation> buildExpectations(boolean encrypted, List<Sample> samples) {
        List<Expectation> res = new ArrayList<>(samples.size());

        for (Sample sample : samples) {
            WALRecord rec = sample.record();
            RecordType rawType = rec.type();
            boolean wholeRecEnc = encrypted && rec instanceof WalRecordCacheGroupAware
                && rawType != RecordType.METASTORE_DATA_RECORD;
            int entriesEnc = encrypted && rec instanceof DataRecord data ? data.entryCount() : 0;

            res.add(new Expectation(
                sample.name(),
                expectedFilterType(rawType, encrypted),
                rec instanceof DataRecord,
                wholeRecEnc,
                entriesEnc
            ));
        }

        return List.copyOf(res);
    }

    /**
     * Encrypted {@link DataRecord}s emit {@link RecordType#ENCRYPTED_DATA_RECORD_V3} to the WAL filter, whereas
     * {@link RecordType#ENCRYPTED_RECORD_V2} unwraps its inner plain record type before invoking the filter.
     */
    private static RecordType expectedFilterType(RecordType rawType, boolean encrypted) {
        return encrypted && rawType == RecordType.DATA_RECORD_V2
            ? RecordType.ENCRYPTED_DATA_RECORD_V3
            : rawType;
    }

    /** */
    private static void putEnums(
        ImmutableSetMultimap.Builder<String, String> builder,
        RecordType filterType,
        String fldName,
        Enum<?>[] constants
    ) {
        String key = filterType + "." + fldName;

        for (Enum<?> constant : constants)
            builder.put(key, constant.name());
    }

    /** Crosses off direct enum constants observed in {@code fields}. */
    private static void recordEnums(
        SetMultimap<String, String> missingEnums,
        RecordType filterType,
        Class<? extends WALRecord> cls,
        Map<String, String> fields
    ) {
        for (Field fld : instanceFields(cls)) {
            if (fld.getType().isEnum())
                missingEnums.remove(filterType + "." + fld.getName(), fields.get(fld.getName()));
        }

        if (cls == PartitionMetaStateRecord.class)
            missingEnums.remove(filterType + "." + WalSnapshot.PARTITION_STATE, fields.get(WalSnapshot.PARTITION_STATE));
    }

    /** Crosses off decoded {@link DataEntry} format tuples, allowed operations, and the two-entry distinct pair. */
    private void recordDataFormats(
        SetMultimap<RecordType, List<Object>> missingFormats,
        SetMultimap<String, String> missingEnums,
        Set<RecordType> missingDistinctPairs,
        RecordType filterType,
        DataRecord data,
        Map<String, String> fields
    ) throws IgniteCheckedException {
        List<DataEntry> entries = data.writeEntries();
        String opKey = filterType + "." + WRITE_ENTRIES.getName() + ".op";

        for (int i = 0; i < entries.size(); i++) {
            String prefix = WRITE_ENTRIES.getName() + '[' + i + "].";

            for (Field fld : instanceFields(DataEntry.class))
                checkSnapshotField(fields, prefix + fld.getName());

            String opName = fields.get(prefix + "op");
            assertNotNull("Missing operation in WAL snapshot at " + prefix + "op", opName);

            GridCacheOperation op = GridCacheOperation.valueOf(opName);
            assertFalse("Forbidden WAL operation observed for " + filterType + ": " + op, NOT_WRITTEN_OPS.contains(op));

            missingEnums.remove(opKey, opName);
        }

        if (entries.size() == 1) {
            DataEntry entry = entries.get(0);

            missingFormats.remove(filterType, List.of(
                entry.key().cacheObjectType(),
                entry.value() == null ? Choice.ABSENT : entry.value().cacheObjectType(),
                versionCode(entry.nearXidVersion()),
                versionCode(entry.writeVersion())
            ));
        }
        else if (entries.size() == 2 && distinct(entries.get(0), entries.get(1)))
            missingDistinctPairs.remove(filterType);
    }

    /** Crosses off decoded B+tree page layouts and cache-version protocols on non-data records. */
    private void recordFormats(
        SetMultimap<RecordType, List<Object>> missingFormats,
        RecordType filterType,
        WALRecord rec,
        Map<String, String> fields
    ) throws IllegalAccessException {
        List<Object> codes = new ArrayList<>();

        for (Field fld : instanceFields(rec.getClass())) {
            if (!isFormatField(fld))
                continue;

            checkSnapshotField(fields, fld.getName());

            Object val = fld.get(rec);

            if (val instanceof BPlusIO<?> io)
                codes.add(pageFormat(io));
            else if (val instanceof Set<?> set)
                codes.add(set.stream().map(this::versionCode).collect(Collectors.toSet()));
            else
                codes.add(versionCode(val));
        }

        if (!codes.isEmpty())
            missingFormats.remove(filterType, codes);
    }

    /** @return {@code true} when {@code fld} selects a polymorphic B+tree page or cache-version wire format. */
    private static boolean isFormatField(Field fld) {
        return BPlusIO.class.isAssignableFrom(fld.getType())
            || fld.getType() == GridCacheVersion.class
            || VERSION_SET_TYPE.equals(fld.getGenericType());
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

        Byte code = versions.inverse().get(ver.getClass());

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

    /** Single-pass reader over WAL segments yielding snapshots while the iterator is open. */
    @FunctionalInterface
    interface SnapshotReader {
        /** @return Snapshots collected from the segments. */
        List<WalSnapshot> read(WalSegments.RecordHandler<WalSnapshot> hnd) throws Exception;
    }

    /** Immutable per-position expectation computed before WAL writing. */
    private record Expectation(
        String name,
        RecordType filterType,
        boolean dataRecord,
        boolean wholeRecordEncrypted,
        int encryptedEntries
    ) { }
}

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
import com.google.common.collect.LinkedHashMultimap;
import com.google.common.collect.SetMultimap;
import com.google.common.collect.Sets;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.compatibility.persistence.WalFormats.Choice;
import org.apache.ignite.compatibility.persistence.WalRecordSamples.SampleSpec;
import org.apache.ignite.internal.pagemem.wal.record.DataEntry;
import org.apache.ignite.internal.pagemem.wal.record.DataRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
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

/** Single-pass verifier of WAL record completeness, format combinations, enum constants, and encryption placeholders. */
final class WalCoverage {
    /** Discovered catalog of the writing JVM. */
    private final WalFormats formats;

    /** Expected per-position sample specifications. */
    private final List<SampleSpec> specs;

    /** {@code true} when verifying encrypted placeholders read without decryption keys. */
    private final boolean encryptedWithoutKeys;

    /** Writable filter types not yet observed on disk. */
    private final Set<RecordType> unreadTypes = EnumSet.noneOf(RecordType.class);

    /** Required format-code tuples not yet observed on disk, keyed by WAL filter type. */
    private final SetMultimap<RecordType, List<Object>> missingFormats = LinkedHashMultimap.create();

    /** Required enum constant names not yet observed in snapshots, keyed by {@code filterType.field}. */
    private final SetMultimap<String, String> missingEnums = LinkedHashMultimap.create();

    /** {@link DataRecord} filter types for which the two-entry distinct pair has not yet been read. */
    private final Set<RecordType> missingDistinctPairs = EnumSet.noneOf(RecordType.class);

    /** Number of WAL records accepted so far. */
    private int observedCnt;

    /** */
    private WalCoverage(WalFormats formats, List<SampleSpec> specs, boolean encryptedWithoutKeys) {
        this.formats = formats;
        this.specs = specs;
        this.encryptedWithoutKeys = encryptedWithoutKeys;

        initExpectations();
    }

    /** @return Verifier for plain WAL segments or encrypted WAL segments decoded with keys. */
    static WalCoverage forPayloads(WalFormats formats, List<SampleSpec> specs) {
        return new WalCoverage(formats, specs, false);
    }

    /** @return Verifier for encrypted WAL segments read offline without decryption keys. */
    static WalCoverage forEncryptedPlaceholders(WalFormats formats, List<SampleSpec> specs) {
        return new WalCoverage(formats, specs, true);
    }

    /** Captures snapshots during {@code reader} iteration, records coverage in the same pass, and verifies completeness. */
    List<WalSnapshot> readAndVerify(WalSegments.SegmentReader reader) throws Exception {
        List<WalSnapshot> snapshots = reader.read((idx, filterType, rec) -> {
            String name = idx < specs.size() ? specs.get(idx).name() : "#" + idx;
            WalSnapshot snap = WalSnapshot.capture(name, filterType, rec);

            accept(idx, filterType, rec, snap);

            return snap;
        });

        verify();

        return snapshots;
    }

    /** Records one WAL item during iteration and checks its position, filter type, placeholders, and format codes. */
    private void accept(int idx, RecordType filterType, WALRecord rec, WalSnapshot snap) throws Exception {
        assertEquals("Unexpected WAL record index", observedCnt, idx);
        assertTrue("WAL reader returned extra record #" + idx + " of type " + filterType +
            " beyond expected " + specs.size(), idx < specs.size());

        observedCnt++;

        SampleSpec spec = specs.get(idx);
        String sampleRef = "#" + idx + " (" + spec.name() + ")";

        assertEquals("Unexpected WAL filter type at " + sampleRef, spec.filterType(), filterType);
        assertEquals("Unexpected whole-record encryption at " + sampleRef,
            encryptedWithoutKeys && spec.wholeRecordEncrypted(),
            RecordType.ENCRYPTED_RECORD.name().equals(snap.decodedType()));

        int hidden = encryptedWithoutKeys ? spec.encryptedEntries() : 0;
        String expectedHidden = spec.dataRecord() ? Integer.toString(hidden) : null;

        assertEquals("Unexpected encrypted entry count at " + sampleRef,
            expectedHidden, snap.fields().get(WalSnapshot.ENCRYPTED_ENTRY_COUNT));

        unreadTypes.remove(filterType);

        if (encryptedWithoutKeys)
            return;

        recordEnums(filterType, rec.getClass(), snap.fields());

        if (rec instanceof DataRecord data)
            recordDataFormats(filterType, data, snap.fields());
        else
            recordFormats(filterType, rec, snap.fields());
    }

    /** Asserts that all expected records, types, enum constants, format combinations, and pairs were observed. */
    private void verify() {
        assertEquals("WAL reader returned a different number of records than were written", specs.size(), observedCnt);
        assertTrue("No WAL samples read for types: " + unreadTypes, unreadTypes.isEmpty());

        if (encryptedWithoutKeys)
            return;

        assertTrue("Missing enum constants in WAL samples: " + missingEnums, missingEnums.isEmpty());
        assertTrue("Missing formats in WAL samples: " + missingFormats, missingFormats.isEmpty());
        assertTrue("Missing two-entry sample with distinct keys, values, and operations for: " + missingDistinctPairs,
            missingDistinctPairs.isEmpty());
    }

    /** Independently derives required types, enums, and format Cartesian products from {@link WalFormats}. */
    private void initExpectations() {
        Set<Byte> verCodes = formats.versions().keySet();

        for (Map.Entry<RecordType, Class<? extends WALRecord>> entry : formats.recordClasses().entrySet()) {
            RecordType filterType = formats.expectedFilterType(entry.getKey());
            Class<? extends WALRecord> cls = entry.getValue();

            unreadTypes.add(filterType);

            if (encryptedWithoutKeys)
                continue;

            for (Field fld : instanceFields(cls)) {
                if (fld.getType().isEnum())
                    expectEnums(filterType, fld.getName(), (Enum<?>[])fld.getType().getEnumConstants());
            }

            if (cls == PartitionMetaStateRecord.class)
                expectEnums(filterType, WalSnapshot.PARTITION_STATE, GridDhtPartitionState.values());

            if (DataRecord.class.isAssignableFrom(cls)) {
                missingFormats.putAll(filterType, Sets.cartesianProduct(
                    formats.keyTypes(),
                    Sets.union(formats.valTypes(), Set.of(Choice.ABSENT)),
                    Sets.union(verCodes, Set.of(Choice.ABSENT)),
                    verCodes
                ));

                missingDistinctPairs.add(filterType);
                expectEnums(filterType, WRITE_ENTRIES.getName() + ".op",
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
                    missingFormats.putAll(filterType, Sets.cartesianProduct(expectedAxes));
            }
        }
    }

    /** */
    private void expectEnums(RecordType filterType, String fldName, Enum<?>[] constants) {
        String key = filterType + "." + fldName;

        for (Enum<?> constant : constants)
            missingEnums.put(key, constant.name());
    }

    /** Crosses off direct enum constants observed in {@code fields}. */
    private void recordEnums(RecordType filterType, Class<? extends WALRecord> cls, Map<String, String> fields) {
        for (Field fld : instanceFields(cls)) {
            if (fld.getType().isEnum())
                missingEnums.remove(filterType + "." + fld.getName(), fields.get(fld.getName()));
        }

        if (cls == PartitionMetaStateRecord.class)
            missingEnums.remove(filterType + "." + WalSnapshot.PARTITION_STATE, fields.get(WalSnapshot.PARTITION_STATE));
    }

    /** Crosses off decoded {@link DataEntry} format tuples, allowed operations, and the two-entry distinct pair. */
    private void recordDataFormats(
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
    private void recordFormats(RecordType filterType, WALRecord rec, Map<String, String> fields) throws IllegalAccessException {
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

        Byte code = formats.versions().inverse().get(ver.getClass());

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
}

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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import com.google.common.collect.MapDifference;
import com.google.common.collect.Maps;
import org.apache.ignite.IgniteException;
import org.apache.ignite.internal.pagemem.wal.record.DataRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.pagemem.wal.record.delta.PartitionMetaStateRecord;
import org.apache.ignite.internal.processors.cache.CacheObject;
import org.apache.ignite.internal.processors.cache.CacheObjectValueContext;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.PageIO;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.jetbrains.annotations.Nullable;
import org.springframework.util.CollectionUtils;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.fail;

/** Canonical serializable snapshot of one decoded WAL record and cross-version compatibility comparator. */
record WalSnapshot(
    String name,
    RecordType filterType,
    Map<String, String> fields
) implements Serializable {
    /** Ignite root package prefix used to scope class scanning and object-graph traversal. */
    static final String IGNITE_PKG = "org.apache.ignite.";

    /** Record type observed by the WAL iterator filter. */
    static final String FILTER_TYPE = "filterType";

    /** Recovery purpose of {@link #FILTER_TYPE}. */
    static final String PURPOSE = "purpose";

    /** Record type after decoding, which may differ from the type seen by the WAL filter. */
    static final String DECODED_TYPE = "type()";

    /** Partition state name decoded from the ordinal byte stored in WAL. */
    static final String PARTITION_STATE = "partitionState()";

    /** {@link DataRecord} stores either a single entry or a list in this field. */
    static final Field WRITE_ENTRIES = Objects.requireNonNull(U.findField(DataRecord.class, "writeEntries"));

    /** Cached editable instance fields below the WAL and network base classes. */
    private static final ClassValue<List<Field>> FIELDS = new ClassValue<>() {
        @Override protected List<Field> computeValue(Class<?> cls) {
            return List.copyOf(findFields(cls));
        }
    };

    /** @return Snapshot captured on the reading side where sample names come from the reference list. */
    static WalSnapshot capture(int idx, RecordType filterType, WALRecord rec) throws Exception {
        return capture("#" + idx, filterType, rec);
    }

    /** @return Canonical snapshot of {@code rec} captured while the WAL iterator is open. */
    static WalSnapshot capture(String name, RecordType filterType, WALRecord rec) throws Exception {
        Map<String, String> res = new TreeMap<>();

        res.put(FILTER_TYPE, filterType.name());
        res.put(PURPOSE, filterType.purpose().name());
        res.put(DECODED_TYPE, String.valueOf(rec.type()));

        if (rec instanceof PartitionMetaStateRecord partRec)
            res.put(PARTITION_STATE, String.valueOf(GridDhtPartitionState.fromOrdinal(partRec.state())));

        addFields(rec, "", res);

        return new WalSnapshot(name, filterType, Collections.unmodifiableMap(res));
    }

    /** @return Canonical {@code type:version} identifier of {@code io}. */
    static String pageFormat(PageIO io) {
        return io.getType() + ":" + io.getVersion();
    }

    /** @return Instance fields below the WAL and network base classes, keeping the subclass field if names overlap. */
    static List<Field> instanceFields(Class<?> cls) {
        return FIELDS.get(cls);
    }

    /** Ignore WAL bookkeeping and network metadata. Ignite 2.18 has no AbstractMessage class to link against. */
    static boolean isBaseClass(Class<?> cls) {
        return cls == WALRecord.class || "AbstractMessage".equals(cls.getSimpleName());
    }

    /**
     * Compares records in WAL order and reports all field differences with the read mode and each sample's name.
     * The current reader may expose new fields but must preserve every field the old reader returned.
     */
    static void assertCompatible(
        String mode,
        List<WalSnapshot> expectedFromOld,
        List<WalSnapshot> actualFromCur
    ) {
        assertFalse(mode + ": no WAL records were read on the old node", expectedFromOld.isEmpty());

        if (expectedFromOld.size() != actualFromCur.size()) {
            fail(mode + ": record count read by current version differs from old node [expected=" + expectedFromOld.size() +
                ", actual=" + actualFromCur.size() +
                ", oldSamples=" + expectedFromOld.stream().map(WalSnapshot::name).toList() +
                ", curTypes=" + actualFromCur.stream().map(snap -> snap.filterType().name()).toList() + ']');
        }

        List<String> diffs = new ArrayList<>();

        for (int i = 0; i < expectedFromOld.size(); i++) {
            WalSnapshot oldRec = expectedFromOld.get(i);
            Map<String, String> expected = oldRec.fields();
            Map<String, String> actual = actualFromCur.get(i).fields();

            if (actual.entrySet().containsAll(expected.entrySet()))
                continue;

            MapDifference<String, String> diff = Maps.difference(expected, actual);
            List<String> changes = new ArrayList<>();

            diff.entriesOnlyOnLeft().forEach((path, val) ->
                changes.add(path + " [expected=" + val + ", actual=no such field]"));
            diff.entriesDiffering().forEach((path, valDiff) ->
                changes.add(path + " [expected=" + valDiff.leftValue() + ", actual=" + valDiff.rightValue() + ']'));

            changes.sort(null);
            diffs.add("#" + i + " (" + oldRec.name() + "): " + changes);
        }

        if (!diffs.isEmpty()) {
            fail(mode + ": fields of WAL records read by current version differ from old node:\n" +
                String.join("\n", diffs));
        }
    }

    /** */
    private static List<Field> findFields(Class<?> cls) {
        List<Field> res = new ArrayList<>();
        Set<String> names = new HashSet<>();

        for (Class<?> cur = cls; cur != null && cur != Object.class && !isBaseClass(cur); cur = cur.getSuperclass()) {
            for (Field fld : cur.getDeclaredFields()) {
                if (!Modifier.isStatic(fld.getModifiers()) && names.add(fld.getName())) {
                    fld.setAccessible(true);

                    res.add(fld);
                }
            }
        }

        return res;
    }

    /** Flattens nested values into canonical field paths such as {@code writeEntries[0].key}. */
    private static void addFields(@Nullable Object obj, String path, Map<String, String> res) throws Exception {
        if (obj != null && obj.getClass().isArray() && !(obj instanceof byte[]))
            obj = CollectionUtils.arrayToList(obj);

        if (obj == null || obj instanceof Number || obj instanceof Boolean || obj instanceof String || obj instanceof UUID)
            res.put(path, String.valueOf(obj));
        else if (obj instanceof Enum<?> enumVal)
            res.put(path, enumVal.name());
        else if (obj instanceof byte[] bytes)
            res.put(path, Arrays.toString(bytes));
        else if (obj instanceof Map<?, ?> map) {
            Map<Object, Object> sorted = new TreeMap<>(
                Comparator.nullsFirst((a, b) -> compareNatural("Map key", path, a, b)));

            sorted.putAll(map);

            assertEquals("Map keys collapsed under natural order at " + path, map.size(), sorted.size());

            res.put(path + ".size", String.valueOf(sorted.size()));

            int idx = 0;

            for (Map.Entry<Object, Object> entry : sorted.entrySet()) {
                String elemPath = path + '[' + idx + ']';

                addFields(entry.getKey(), elemPath + ".key", res);
                addFields(entry.getValue(), elemPath + ".val", res);
                idx++;
            }
        }
        else if (obj instanceof Collection<?> col) {
            Iterable<?> items = col;

            if (col instanceof Set<?>) {
                // Sort domain objects before flattening so extra fields in a newer Ignite version do not reorder elements.
                Set<Object> sorted = new TreeSet<>(
                    Comparator.nullsFirst((a, b) -> compareNatural("Set element", path, a, b)));

                sorted.addAll(col);

                assertEquals("Set elements collapsed under natural order at " + path, col.size(), sorted.size());

                items = sorted;
            }

            res.put(path + ".size", String.valueOf(col.size()));

            int idx = 0;

            for (Object elem : items) {
                addFields(elem, path + '[' + idx + ']', res);
                idx++;
            }
        }
        else if (obj instanceof CacheObject cacheObj)
            res.put(path, cacheObj.cacheObjectType() + ":" + Arrays.toString(cacheObj.valueBytes(null)));
        else if (obj instanceof PageIO pageIo)
            res.put(path, pageFormat(pageIo));
        else if (!(obj instanceof CacheObjectValueContext)) {
            if (!obj.getClass().getName().startsWith(IGNITE_PKG))
                throw new IgniteException("No rule to tell the value of a field [field=" + path + ", type=" + obj.getClass() + ']');

            for (Field fld : instanceFields(obj.getClass())) {
                Object val = obj instanceof DataRecord rec && fld.equals(WRITE_ENTRIES) ? rec.writeEntries() : fld.get(obj);

                addFields(val, path.isEmpty() ? fld.getName() : path + '.' + fld.getName(), res);
            }
        }
    }

    /** Orders unordered {@link Set} elements and {@link Map} keys by their domain {@link Comparable} contract. */
    @SuppressWarnings("unchecked")
    private static int compareNatural(String kind, String path, Object a, Object b) {
        if (!(a instanceof Comparable<?> cmp) || !(b instanceof Comparable<?>))
            throw new IgniteException("No ordering rule for " + kind + " [field=" + path + ", type=" + a.getClass() + ']');

        return ((Comparable<Object>)cmp).compareTo(b);
    }
}

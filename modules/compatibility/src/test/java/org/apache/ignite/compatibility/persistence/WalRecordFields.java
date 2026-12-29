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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import org.apache.ignite.IgniteException;
import org.apache.ignite.internal.pagemem.wal.record.DataRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.delta.PartitionMetaStateRecord;
import org.apache.ignite.internal.processors.cache.CacheObject;
import org.apache.ignite.internal.processors.cache.CacheObjectValueContext;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.PageIO;
import org.apache.ignite.internal.processors.cache.persistence.wal.serializer.RecordDataV1Serializer.EncryptedDataEntry;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.jetbrains.annotations.Nullable;
import org.springframework.util.CollectionUtils;

/** Converts decoded records to field paths and values that both Ignite versions can exchange. */
class WalRecordFields {
    /** Record type after decoding, which may differ from the type seen by the WAL filter. */
    static final String DECODED_TYPE = "type()";

    /** Number of entries the reader could not decrypt. */
    static final String ENCRYPTED_ENTRY_COUNT = "encryptedEntryCount";

    /** Partition state name decoded from the ordinal stored in WAL. */
    static final String PARTITION_STATE = "partitionState()";

    /** DataRecord stores either a single entry or a list in this field. */
    static final Field WRITE_ENTRIES = Objects.requireNonNull(U.findField(DataRecord.class, "writeEntries"));

    /** */
    static final String IGNITE_PKG = "org.apache.ignite.";

    /** Generation and snapshots use the same fields from the class loaded in this JVM. */
    private static final ClassValue<List<Field>> FIELDS = new ClassValue<>() {
        @Override protected List<Field> computeValue(Class<?> cls) {
            return List.copyOf(findFields(cls));
        }
    };

    /** */
    private WalRecordFields() {
    }

    /** @return The decoded record type and field values, including nested fields. */
    static Map<String, String> snapshot(WALRecord rec) throws Exception {
        Map<String, String> res = new TreeMap<>();

        res.put(DECODED_TYPE, String.valueOf(rec.type()));

        if (rec instanceof PartitionMetaStateRecord partRec)
            res.put(PARTITION_STATE, String.valueOf(GridDhtPartitionState.fromOrdinal(partRec.state())));

        if (rec instanceof DataRecord dataRec) {
            long encrypted = dataRec.writeEntries().stream().filter(EncryptedDataEntry.class::isInstance).count();

            res.put(ENCRYPTED_ENTRY_COUNT, Long.toString(encrypted));
        }

        addFields(rec, "", res);

        return res;
    }

    /** @return Instance fields below the WAL and network base classes, keeping the subclass field if names overlap. */
    static List<Field> instanceFields(Class<?> cls) {
        return FIELDS.get(cls);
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

    /** Ignore WAL bookkeeping and network metadata. Ignite 2.18 has no AbstractMessage class to link against. */
    static boolean isBaseClass(Class<?> cls) {
        return cls == WALRecord.class || "AbstractMessage".equals(cls.getSimpleName());
    }

    /** Flattens nested values into paths such as {@code writeEntries[0].key}. */
    private static void addFields(@Nullable Object obj, String path, Map<String, String> res) throws Exception {
        if (obj != null && obj.getClass().isArray() && !(obj instanceof byte[]))
            obj = CollectionUtils.arrayToList(obj);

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

            // The two JVMs can iterate over the same set or map in different orders.
            if (obj instanceof Set || obj instanceof Map)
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
        else if (!(obj instanceof CacheObjectValueContext)) {
            if (!obj.getClass().getName().startsWith(IGNITE_PKG))
                throw new IgniteException("No rule to tell the value of a field [field=" + path + ", type=" + obj.getClass() + ']');

            for (Field fld : instanceFields(obj.getClass())) {
                Object val = obj instanceof DataRecord rec && fld.equals(WRITE_ENTRIES) ? rec.writeEntries() : fld.get(obj);

                addFields(val, path.isEmpty() ? fld.getName() : path + '.' + fld.getName(), res);
            }
        }
    }
}

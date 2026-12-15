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
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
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
import org.jetbrains.annotations.Nullable;

/** Extracts field paths and string values from a decoded WAL record without a running node or cache context. */
class WalRecordFields {
    /** Decoded field path for {@link PartitionMetaStateRecord#state()}. */
    static final String PARTITION_STATE = "partitionState()";

    /** Ignite package prefix. */
    static final String IGNITE_PKG = "org.apache.ignite.";

    /** */
    private WalRecordFields() {
    }

    /** @return Field values of the record by field path. */
    static Map<String, String> snapshot(WALRecord rec) throws Exception {
        Map<String, String> res = new TreeMap<>();

        res.put("type()", String.valueOf(rec.type()));

        if (rec instanceof PartitionMetaStateRecord partRec)
            res.put(PARTITION_STATE, String.valueOf(GridDhtPartitionState.fromOrdinal(partRec.state())));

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
}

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
 * distributed under the License is distributed to you, either express or
 * implied, by the Apache License, Version 2.0.
 */

package org.apache.ignite.internal.binary;

import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.ignite.binary.BinaryField;
import org.apache.ignite.binary.BinaryType;
import org.jetbrains.annotations.Nullable;

/**
 * Compares the raw serialized bytes of a single field between two binary objects without deserializing the
 * field value.
 *
 * <p>The comparison is conservative: it returns {@code true} only when the field bytes are verified to be
 * identical. Any uncertainty (objects without schema or carrying raw data, unknown type, missing or
 * unresolvable field, out-of-bounds range) yields {@code false}, which the caller treats as "field
 * changed".</p>
 */
public final class BinaryFieldBytes {
    /** */
    private BinaryFieldBytes() {
        // No instances.
    }

    /**
     * Checks whether the raw bytes of the named field value are identical in both objects.
     *
     * @param o1 First object.
     * @param o2 Second object.
     * @param fieldName Field name.
     * @return {@code True} if both objects carry the field and its serialized bytes are identical; {@code false}
     *     otherwise, including when the comparison cannot be made confidently.
     */
    public static boolean sameField(@Nullable BinaryObjectEx o1, @Nullable BinaryObjectEx o2, String fieldName) {
        if (o1 == null || o2 == null)
            return o1 == o2;

        if (!o1.hasBytes() || !o2.hasBytes())
            return false;

        int typeId = o1.typeId();

        if (typeId != o2.typeId())
            return false;

        if (!comparable(o1) || !comparable(o2))
            return false;

        try {
            BinaryField field = resolveField(typeId, fieldName, o1);

            if (!(field instanceof BinaryFieldImpl))
                return false;

            int order1 = ((BinaryFieldImpl)field).fieldOrder((BinaryObjectExImpl)o1);
            int order2 = ((BinaryFieldImpl)field).fieldOrder((BinaryObjectExImpl)o2);

            // An unresolvable field (name mismatch such as a SQL alias, or schema evolution) is reported as
            // changed: the caller treats this conservatively and rejects the in-place update.
            if (order1 == BinarySchema.ORDER_NOT_FOUND || order2 == BinarySchema.ORDER_NOT_FOUND)
                return false;

            byte[] a1 = o1.bytes();
            byte[] a2 = o2.bytes();

            int start1 = o1.start();
            int start2 = o2.start();

            int pos1 = fieldPos(a1, start1, order1);
            int end1 = valueEnd(a1, start1, order1);

            int pos2 = fieldPos(a2, start2, order2);
            int end2 = valueEnd(a2, start2, order2);

            return Arrays.equals(a1, pos1, end1, a2, pos2, end2);
        }
        catch (Exception e) {
            return false;
        }
    }

    /**
     * Checks whether raw field bytes of the object can be located reliably. The object must carry a schema
     * (field positions come from the footer) and must not carry raw data: raw values are written inline via
     * {@code rawWriter()} and their byte range cannot be derived from footer offsets alone.
     *
     * @param o Object.
     * @return {@code True} if byte-level field comparison is reliable for this object.
     */
    private static boolean comparable(BinaryObjectEx o) {
        byte[] bytes = o.bytes();

        int start = o.start();

        short flags = BinaryPrimitives.readShort(bytes, start + GridBinaryMarshaller.FLAGS_POS);

        return BinaryImplUtils.hasSchema(flags) && !BinaryImplUtils.hasRaw(flags);
    }

    /**
     * Resolves the binary field for the given type and name, caching it in the owning context so the field is
     * not re-created (and its name not re-hashed) on every call.
     *
     * @param typeId Type ID.
     * @param name Field name.
     * @param o1 Object providing the owning context.
     * @return The field, or {@code null} if it cannot be resolved.
     */
    private static @Nullable BinaryField resolveField(int typeId, String name, BinaryObjectEx o1) {
        try {
            BinaryContext ctx = o1.context();

            ConcurrentHashMap<Integer, Map<String, BinaryField>> byType = ctx.fieldCache();

            Map<String, BinaryField> byName = byType.get(typeId);

            if (byName == null) {
                byName = new ConcurrentHashMap<>();

                Map<String, BinaryField> prev = byType.putIfAbsent(typeId, byName);

                if (prev != null)
                    byName = prev;
            }

            BinaryField res = byName.get(name);

            if (res == null) {
                BinaryType type = ctx.metadata(typeId);

                res = type == null ? null : type.field(name);

                if (res != null)
                    byName.putIfAbsent(name, res);
            }

            return res;
        }
        catch (Exception ignored) {
            // Fallback: resolve the field without the cache (e.g. when the context cache is not ready). A
            // failure here propagates to the caller's conservative catch.
            BinaryType type = o1.rawType();

            return type == null ? null : type.field(name);
        }
    }

    /** Absolute position of the field value start, read from the object footer. */
    private static int fieldPos(byte[] arr, int start, int order) {
        int schemaOff = BinaryPrimitives.readInt(arr, start + GridBinaryMarshaller.SCHEMA_OR_RAW_OFF_POS);

        short flags = BinaryPrimitives.readShort(arr, start + GridBinaryMarshaller.FLAGS_POS);

        int fieldIdLen = BinaryImplUtils.isCompactFooter(flags) ? 0 : BinaryImplUtils.FIELD_ID_LEN;
        int fieldOffLen = BinaryImplUtils.fieldOffsetLength(flags);

        int fieldOffsetPos = start + schemaOff + order * (fieldIdLen + fieldOffLen) + fieldIdLen;

        if (fieldOffLen == BinaryImplUtils.OFFSET_1)
            return start + ((int)BinaryPrimitives.readByte(arr, fieldOffsetPos) & 0xFF);
        else if (fieldOffLen == BinaryImplUtils.OFFSET_2)
            return start + ((int)BinaryPrimitives.readShort(arr, fieldOffsetPos) & 0xFFFF);
        else
            return start + BinaryPrimitives.readInt(arr, fieldOffsetPos);
    }

    /** Absolute end position (exclusive) of the serialized value of the field at the given footer order. */
    private static int valueEnd(byte[] arr, int start, int order) {
        short flags = BinaryPrimitives.readShort(arr, start + GridBinaryMarshaller.FLAGS_POS);

        int fieldIdLen = BinaryImplUtils.isCompactFooter(flags) ? 0 : BinaryImplUtils.FIELD_ID_LEN;
        int fieldOffLen = BinaryImplUtils.fieldOffsetLength(flags);

        int entry = fieldIdLen + fieldOffLen;

        int footerStart = start + BinaryPrimitives.readInt(arr, start + GridBinaryMarshaller.SCHEMA_OR_RAW_OFF_POS);
        int totalLen = BinaryPrimitives.readInt(arr, start + GridBinaryMarshaller.TOTAL_LEN_POS);
        int footerEnd = start + totalLen - (BinaryImplUtils.hasRaw(flags) ? 4 : 0);

        if (footerStart + (order + 1) * entry + entry <= footerEnd)
            return fieldPos(arr, start, order + 1);

        if (BinaryImplUtils.hasRaw(flags))
            return start + BinaryPrimitives.readInt(arr, start + totalLen - 4);

        return start + BinaryPrimitives.readInt(arr, start + GridBinaryMarshaller.SCHEMA_OR_RAW_OFF_POS);
    }
}

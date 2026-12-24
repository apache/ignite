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

            ValuePositions vp1 = new ValuePositions(a1, o1.start(), order1);
            ValuePositions vp2 = new ValuePositions(a2, o2.start(), order2);

            return Arrays.equals(a1, vp1.pos, vp1.end, a2, vp2.pos, vp2.end);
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
     * @param obj Object.
     * @return {@code True} if byte-level field comparison is reliable for this object.
     */
    private static boolean comparable(BinaryObjectEx obj) {
        short flags = BinaryPrimitives.readShort(obj.bytes(), obj.start() + GridBinaryMarshaller.FLAGS_POS);

        return BinaryImplUtils.hasSchema(flags) && !BinaryImplUtils.hasRaw(flags);
    }

    /**
     * Resolves the binary field for the given type and name, caching it in the owning context so the field is
     * not re-created (and its name not re-hashed) on every call.
     *
     * @param typeId Type ID.
     * @param name Field name.
     * @param obj Object providing the owning context.
     * @return The field, or {@code null} if it cannot be resolved.
     */
    private static @Nullable BinaryField resolveField(int typeId, String name, BinaryObjectEx obj) {
        try {
            BinaryContext ctx = obj.context();

            ConcurrentHashMap<Integer, Map<String, BinaryField>> byType = ctx.fieldCache();

            return byType.computeIfAbsent(typeId, (id) -> new ConcurrentHashMap<>())
                .computeIfAbsent(name, (key) -> ctx.metadata(typeId).field(name));
        }
        catch (Exception ignored) {
            // Fallback: resolve the field without the cache (e.g. when the context cache is not ready). A
            // failure here propagates to the caller's conservative catch.
            BinaryType type = obj.rawType();

            return type == null ? null : type.field(name);
        }
    }

    /**
     * Absolute byte range {@code [pos, end)} of a single field value inside a serialized object, resolved
     * from the object footer in one pass.
     */
    private static class ValuePositions {
        /** Value start, inclusive. */
        private final int pos;

        /** Value end, exclusive. */
        private final int end;

        /**
         * @param arr Backing array.
         * @param start Object start position inside the array.
         * @param order Field position in the footer.
         */
        private ValuePositions(byte[] arr, int start, int order) {
            short flags = BinaryPrimitives.readShort(arr, start + GridBinaryMarshaller.FLAGS_POS);

            int fieldIdLen = BinaryImplUtils.isCompactFooter(flags) ? 0 : BinaryImplUtils.FIELD_ID_LEN;
            int fieldOffLen = BinaryImplUtils.fieldOffsetLength(flags);

            int entry = fieldIdLen + fieldOffLen;

            int footerStart = start + BinaryPrimitives.readInt(arr, start + GridBinaryMarshaller.SCHEMA_OR_RAW_OFF_POS);

            int totalLen = BinaryPrimitives.readInt(arr, start + GridBinaryMarshaller.TOTAL_LEN_POS);

            pos = valuePos(arr, start, footerStart + order * entry + fieldIdLen, fieldOffLen);

            // The value ends where the next field's value starts; for the last field, at the raw offset
            // or at the footer.
            int footerEnd = start + totalLen - (BinaryImplUtils.hasRaw(flags) ? 4 : 0);

            if (footerStart + (order + 1) * entry + entry <= footerEnd)
                end = valuePos(arr, start, footerStart + (order + 1) * entry + fieldIdLen, fieldOffLen);
            else if (BinaryImplUtils.hasRaw(flags))
                end = start + BinaryPrimitives.readInt(arr, start + totalLen - 4);
            else
                end = footerStart;
        }
    }

    /**
     * Absolute position of a field value, read from the relative offset stored in a footer entry.
     *
     * @param arr Backing array.
     * @param start Object start position inside the array.
     * @param fieldOffsetPos Position of the relative offset inside the footer entry.
     * @param fieldOffLen Length of the relative offset.
     * @return Absolute position of the field value.
     */
    private static int valuePos(byte[] arr, int start, int fieldOffsetPos, int fieldOffLen) {
        if (fieldOffLen == BinaryImplUtils.OFFSET_1)
            return start + ((int)BinaryPrimitives.readByte(arr, fieldOffsetPos) & 0xFF);

        if (fieldOffLen == BinaryImplUtils.OFFSET_2)
            return start + ((int)BinaryPrimitives.readShort(arr, fieldOffsetPos) & 0xFFFF);

        return start + BinaryPrimitives.readInt(arr, fieldOffsetPos);
    }
}

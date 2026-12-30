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

package org.apache.ignite.internal.binary;

import java.util.UUID;
import org.apache.ignite.internal.binary.streams.BinaryOutputStream;
import org.apache.ignite.internal.binary.streams.BinaryStreams;
import org.apache.ignite.internal.util.CommonUtils;
import org.jetbrains.annotations.Nullable;

/** Writes built-in values and arrays without object state or handles. */
final class BinaryDirectWriter {
    /** */
    private BinaryDirectWriter() {
        // No-op.
    }

    /**
     * @param obj Non-null object.
     * @param flag Type flag supported by the direct codec.
     * @return Serialized bytes.
     */
    static byte[] marshal(Object obj, byte flag) {
        byte[] bytes;

        switch (flag) {
            case GridBinaryMarshaller.BYTE:
                bytes = new byte[1 + Byte.BYTES];
                BinaryPrimitives.writeByte(bytes, 1, (Byte)obj);

                break;

            case GridBinaryMarshaller.SHORT:
                bytes = new byte[1 + Short.BYTES];
                BinaryPrimitives.writeShort(bytes, 1, (Short)obj);

                break;

            case GridBinaryMarshaller.INT:
                bytes = new byte[1 + Integer.BYTES];
                BinaryPrimitives.writeInt(bytes, 1, (Integer)obj);

                break;

            case GridBinaryMarshaller.LONG:
                bytes = new byte[1 + Long.BYTES];
                BinaryPrimitives.writeLong(bytes, 1, (Long)obj);

                break;

            case GridBinaryMarshaller.FLOAT:
                bytes = new byte[1 + Float.BYTES];
                BinaryPrimitives.writeFloat(bytes, 1, (Float)obj);

                break;

            case GridBinaryMarshaller.DOUBLE:
                bytes = new byte[1 + Double.BYTES];
                BinaryPrimitives.writeDouble(bytes, 1, (Double)obj);

                break;

            case GridBinaryMarshaller.CHAR:
                bytes = new byte[1 + Character.BYTES];
                BinaryPrimitives.writeChar(bytes, 1, (Character)obj);

                break;

            case GridBinaryMarshaller.BOOLEAN:
                bytes = new byte[1 + Byte.BYTES];
                BinaryPrimitives.writeBoolean(bytes, 1, (Boolean)obj);

                break;

            case GridBinaryMarshaller.UUID:
                bytes = new byte[1 + 2 * Long.BYTES];
                UUID uuid = (UUID)obj;

                BinaryPrimitives.writeLong(bytes, 1, uuid.getMostSignificantBits());
                BinaryPrimitives.writeLong(bytes, 1 + Long.BYTES, uuid.getLeastSignificantBits());

                break;

            default:
                try (BinaryOutputStream out = BinaryStreams.outputStream((int)CommonUtils.KB)) {
                    write(obj, flag, out);

                    return out.arrayCopy();
                }
        }

        bytes[0] = flag;

        return bytes;
    }

    /**
     * @param obj Non-null object.
     * @param flag Type flag supported by the direct codec.
     * @param out Output stream.
     */
    static void write(Object obj, byte flag, BinaryOutputStream out) {
        switch (flag) {
            case GridBinaryMarshaller.BYTE:
                writeByte((Byte)obj, out);

                return;

            case GridBinaryMarshaller.SHORT:
                writeShort((Short)obj, out);

                return;

            case GridBinaryMarshaller.INT:
                writeInt((Integer)obj, out);

                return;

            case GridBinaryMarshaller.LONG:
                writeLong((Long)obj, out);

                return;

            case GridBinaryMarshaller.FLOAT:
                writeFloat((Float)obj, out);

                return;

            case GridBinaryMarshaller.DOUBLE:
                writeDouble((Double)obj, out);

                return;

            case GridBinaryMarshaller.CHAR:
                writeChar((Character)obj, out);

                return;

            case GridBinaryMarshaller.BOOLEAN:
                writeBoolean((Boolean)obj, out);

                return;

            case GridBinaryMarshaller.UUID:
                writeUuid((UUID)obj, out);

                return;

            case GridBinaryMarshaller.STRING:
                writeString((String)obj, out);

                return;

            case GridBinaryMarshaller.BYTE_ARR:
                writeByteArray((byte[])obj, out);

                return;

            case GridBinaryMarshaller.SHORT_ARR:
                writeShortArray((short[])obj, out);

                return;

            case GridBinaryMarshaller.INT_ARR:
                writeIntArray((int[])obj, out);

                return;

            case GridBinaryMarshaller.LONG_ARR:
                writeLongArray((long[])obj, out);

                return;

            case GridBinaryMarshaller.FLOAT_ARR:
                writeFloatArray((float[])obj, out);

                return;

            case GridBinaryMarshaller.DOUBLE_ARR:
                writeDoubleArray((double[])obj, out);

                return;

            case GridBinaryMarshaller.CHAR_ARR:
                writeCharArray((char[])obj, out);

                return;

            case GridBinaryMarshaller.BOOLEAN_ARR:
                writeBooleanArray((boolean[])obj, out);

                return;

            case GridBinaryMarshaller.STRING_ARR:
                writeStringArray((String[])obj, out);

                return;

            case GridBinaryMarshaller.UUID_ARR:
                writeUuidArray((UUID[])obj, out);

                return;

            default:
                throw new IllegalArgumentException("Unsupported type flag for direct writing: " + flag);
        }
    }

    /** */
    static void writeByte(byte val, BinaryOutputStream out) {
        writeHeader(GridBinaryMarshaller.BYTE, 1, out);
        out.unsafeWriteByte(val);
    }

    /** */
    static void writeShort(short val, BinaryOutputStream out) {
        writeHeader(GridBinaryMarshaller.SHORT, 2, out);
        out.unsafeWriteShort(val);
    }

    /** */
    static void writeInt(int val, BinaryOutputStream out) {
        writeHeader(GridBinaryMarshaller.INT, 4, out);
        out.unsafeWriteInt(val);
    }

    /** */
    static void writeLong(long val, BinaryOutputStream out) {
        writeHeader(GridBinaryMarshaller.LONG, Long.BYTES, out);
        out.unsafeWriteLong(val);
    }

    /** */
    static void writeFloat(float val, BinaryOutputStream out) {
        writeHeader(GridBinaryMarshaller.FLOAT, 4, out);
        out.unsafeWriteFloat(val);
    }

    /** */
    static void writeDouble(double val, BinaryOutputStream out) {
        writeHeader(GridBinaryMarshaller.DOUBLE, 8, out);
        out.unsafeWriteDouble(val);
    }

    /** */
    static void writeChar(char val, BinaryOutputStream out) {
        writeHeader(GridBinaryMarshaller.CHAR, 2, out);
        out.unsafeWriteChar(val);
    }

    /** */
    static void writeBoolean(boolean val, BinaryOutputStream out) {
        writeHeader(GridBinaryMarshaller.BOOLEAN, 1, out);
        out.unsafeWriteBoolean(val);
    }

    /** */
    static void writeUuid(@Nullable UUID val, BinaryOutputStream out) {
        if (val == null)
            out.writeByte(GridBinaryMarshaller.NULL);
        else {
            writeHeader(GridBinaryMarshaller.UUID, 2 * Long.BYTES, out);
            out.unsafeWriteLong(val.getMostSignificantBits());
            out.unsafeWriteLong(val.getLeastSignificantBits());
        }
    }

    /** */
    private static void writeHeader(byte flag, int size, BinaryOutputStream out) {
        out.unsafeEnsure(size + 1);
        out.unsafeWriteByte(flag);
    }

    /** */
    static void writeString(@Nullable String val, BinaryOutputStream out) {
        if (val == null)
            out.writeByte(GridBinaryMarshaller.NULL);
        else if (BinaryWriterExImpl.ZERO_COPY && !BinaryUtils.USE_STR_SERIALIZATION_VER_2)
            StringWriter.write(val, out);
        else
            StringWriter.writeStringLegacy(val, out);
    }

    /** */
    static void writeByteArray(@Nullable byte[] val, BinaryOutputStream out) {
        if (val == null)
            out.writeByte(GridBinaryMarshaller.NULL);
        else {
            writeHeader(GridBinaryMarshaller.BYTE_ARR, Integer.BYTES, out);
            out.unsafeWriteInt(val.length);

            out.writeByteArray(val);
        }
    }

    /** */
    static void writeShortArray(@Nullable short[] val, BinaryOutputStream out) {
        if (val == null)
            out.writeByte(GridBinaryMarshaller.NULL);
        else {
            writeHeader(GridBinaryMarshaller.SHORT_ARR, Integer.BYTES, out);
            out.unsafeWriteInt(val.length);

            out.writeShortArray(val);
        }
    }

    /** */
    static void writeIntArray(@Nullable int[] val, BinaryOutputStream out) {
        if (val == null)
            out.writeByte(GridBinaryMarshaller.NULL);
        else {
            writeHeader(GridBinaryMarshaller.INT_ARR, Integer.BYTES, out);
            out.unsafeWriteInt(val.length);

            out.writeIntArray(val);
        }
    }

    /** */
    static void writeLongArray(@Nullable long[] val, BinaryOutputStream out) {
        if (val == null)
            out.writeByte(GridBinaryMarshaller.NULL);
        else {
            writeHeader(GridBinaryMarshaller.LONG_ARR, Integer.BYTES, out);
            out.unsafeWriteInt(val.length);

            out.writeLongArray(val);
        }
    }

    /** */
    static void writeFloatArray(@Nullable float[] val, BinaryOutputStream out) {
        if (val == null)
            out.writeByte(GridBinaryMarshaller.NULL);
        else {
            writeHeader(GridBinaryMarshaller.FLOAT_ARR, Integer.BYTES, out);
            out.unsafeWriteInt(val.length);

            out.writeFloatArray(val);
        }
    }

    /** */
    static void writeDoubleArray(@Nullable double[] val, BinaryOutputStream out) {
        if (val == null)
            out.writeByte(GridBinaryMarshaller.NULL);
        else {
            writeHeader(GridBinaryMarshaller.DOUBLE_ARR, Integer.BYTES, out);
            out.unsafeWriteInt(val.length);

            out.writeDoubleArray(val);
        }
    }

    /** */
    static void writeCharArray(@Nullable char[] val, BinaryOutputStream out) {
        if (val == null)
            out.writeByte(GridBinaryMarshaller.NULL);
        else {
            writeHeader(GridBinaryMarshaller.CHAR_ARR, Integer.BYTES, out);
            out.unsafeWriteInt(val.length);

            out.writeCharArray(val);
        }
    }

    /** */
    static void writeBooleanArray(@Nullable boolean[] val, BinaryOutputStream out) {
        if (val == null)
            out.writeByte(GridBinaryMarshaller.NULL);
        else {
            writeHeader(GridBinaryMarshaller.BOOLEAN_ARR, Integer.BYTES, out);
            out.unsafeWriteInt(val.length);

            out.writeBooleanArray(val);
        }
    }

    /** */
    static void writeStringArray(@Nullable String[] val, BinaryOutputStream out) {
        if (val == null)
            out.writeByte(GridBinaryMarshaller.NULL);
        else {
            writeHeader(GridBinaryMarshaller.STRING_ARR, Integer.BYTES, out);
            out.unsafeWriteInt(val.length);

            for (String str : val)
                writeString(str, out);
        }
    }

    /** */
    static void writeUuidArray(@Nullable UUID[] val, BinaryOutputStream out) {
        if (val == null)
            out.writeByte(GridBinaryMarshaller.NULL);
        else {
            writeHeader(GridBinaryMarshaller.UUID_ARR, Integer.BYTES, out);
            out.unsafeWriteInt(val.length);

            for (UUID uuid : val)
                writeUuid(uuid, out);
        }
    }
}

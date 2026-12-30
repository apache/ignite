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
import org.apache.ignite.binary.BinaryObjectException;
import org.apache.ignite.internal.binary.streams.BinaryInputStream;

/** Reads built-in values and arrays without object state or handles. */
final class BinaryDirectReader {
    /** */
    private BinaryDirectReader() {
        // No-op.
    }

    /**
     * @param in Input stream positioned after the type flag.
     * @param flag Type flag.
     * @return Decoded value.
     */
    static Object read(BinaryInputStream in, byte flag) {
        switch (flag) {
            case GridBinaryMarshaller.BYTE:
                return in.readByte();

            case GridBinaryMarshaller.SHORT:
                return in.readShort();

            case GridBinaryMarshaller.INT:
                return in.readInt();

            case GridBinaryMarshaller.LONG:
                return in.readLong();

            case GridBinaryMarshaller.FLOAT:
                return in.readFloat();

            case GridBinaryMarshaller.DOUBLE:
                return in.readDouble();

            case GridBinaryMarshaller.CHAR:
                return in.readChar();

            case GridBinaryMarshaller.BOOLEAN:
                return in.readBoolean();

            case GridBinaryMarshaller.STRING:
                return BinaryUtils.doReadString(in);

            case GridBinaryMarshaller.UUID:
                return readUuid(in);

            case GridBinaryMarshaller.BYTE_ARR:
                return BinaryUtils.doReadByteArray(in);

            case GridBinaryMarshaller.SHORT_ARR:
                return readShortArray(in);

            case GridBinaryMarshaller.INT_ARR:
                return readIntArray(in);

            case GridBinaryMarshaller.LONG_ARR:
                return readLongArray(in);

            case GridBinaryMarshaller.FLOAT_ARR:
                return readFloatArray(in);

            case GridBinaryMarshaller.DOUBLE_ARR:
                return readDoubleArray(in);

            case GridBinaryMarshaller.CHAR_ARR:
                return readCharArray(in);

            case GridBinaryMarshaller.BOOLEAN_ARR:
                return readBooleanArray(in);

            case GridBinaryMarshaller.STRING_ARR:
                return BinaryUtils.doReadStringArray(in);

            case GridBinaryMarshaller.UUID_ARR:
                return readUuidArray(in);

            default:
                throw new BinaryObjectException("Unsupported type flag for direct reading: " + flag);
        }
    }

    /** */
    static UUID readUuid(BinaryInputStream in) {
        return new UUID(in.readLong(), in.readLong());
    }

    /** */
    static short[] readShortArray(BinaryInputStream in) {
        int len = in.readInt();

        return in.readShortArray(len);
    }

    /** */
    static int[] readIntArray(BinaryInputStream in) {
        int len = in.readInt();

        return in.readIntArray(len);
    }

    /** */
    static long[] readLongArray(BinaryInputStream in) {
        int len = in.readInt();

        return in.readLongArray(len);
    }

    /** */
    static float[] readFloatArray(BinaryInputStream in) {
        int len = in.readInt();

        return in.readFloatArray(len);
    }

    /** */
    static double[] readDoubleArray(BinaryInputStream in) {
        int len = in.readInt();

        return in.readDoubleArray(len);
    }

    /** */
    static char[] readCharArray(BinaryInputStream in) {
        int len = in.readInt();

        return in.readCharArray(len);
    }

    /** */
    static boolean[] readBooleanArray(BinaryInputStream in) {
        int len = in.readInt();

        return in.readBooleanArray(len);
    }

    /** */
    static UUID[] readUuidArray(BinaryInputStream in) throws BinaryObjectException {
        int len = in.readInt();

        UUID[] arr = new UUID[len];

        for (int i = 0; i < len; i++) {
            byte flag = in.readByte();

            if (flag == GridBinaryMarshaller.NULL)
                arr[i] = null;
            else {
                if (flag != GridBinaryMarshaller.UUID)
                    throw new BinaryObjectException("Invalid flag value: " + flag);

                arr[i] = readUuid(in);
            }
        }

        return arr;
    }
}

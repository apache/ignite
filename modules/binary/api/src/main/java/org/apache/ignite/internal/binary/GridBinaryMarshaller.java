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

import java.io.IOException;
import java.io.OutputStream;
import java.lang.reflect.Array;
import java.util.Collection;
import java.util.Map;
import java.util.function.Supplier;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.binary.BinaryObjectException;
import org.apache.ignite.internal.binary.streams.BinaryInputStream;
import org.apache.ignite.internal.binary.streams.BinaryOutputStream;
import org.apache.ignite.internal.binary.streams.BinaryStreams;
import org.apache.ignite.internal.util.CommonUtils;
import org.apache.ignite.internal.util.MutableSingletonList;
import org.jetbrains.annotations.Nullable;

/**
 * Binary objects marshaller.
 * <p>
 * When adding a type flag, check its handling in {@code BinaryBuilderReader}, including {@code skipValue()}.
 */
public class GridBinaryMarshaller {
    /** Binary context in TLS store. */
    private static final ThreadLocal<BinaryContextHolder> BINARY_CTX =
        ThreadLocal.withInitial(BinaryContextHolder::new);

    /** Binary context supplier. */
    private static Supplier<BinaryContext> BINARY_CTX_SUPPLIER;

    /** */
    public static final byte TRANSFORMED = -3;

    /** */
    public static final byte OPTM_MARSH = -2;

    /** */
    public static final byte BYTE = 1;

    /** */
    public static final byte SHORT = 2;

    /** */
    public static final byte INT = 3;

    /** */
    public static final byte LONG = 4;

    /** */
    public static final byte FLOAT = 5;

    /** */
    public static final byte DOUBLE = 6;

    /** */
    public static final byte CHAR = 7;

    /** */
    public static final byte BOOLEAN = 8;

    /** */
    public static final byte DECIMAL = 30;

    /** */
    public static final byte STRING = 9;

    /** */
    public static final byte UUID = 10;

    /** */
    public static final byte DATE = 11;

    /** */
    public static final byte BYTE_ARR = 12;

    /** */
    public static final byte SHORT_ARR = 13;

    /** */
    public static final byte INT_ARR = 14;

    /** */
    public static final byte LONG_ARR = 15;

    /** */
    public static final byte FLOAT_ARR = 16;

    /** */
    public static final byte DOUBLE_ARR = 17;

    /** */
    public static final byte CHAR_ARR = 18;

    /** */
    public static final byte BOOLEAN_ARR = 19;

    /** */
    public static final byte DECIMAL_ARR = 31;

    /** */
    public static final byte STRING_ARR = 20;

    /** */
    public static final byte UUID_ARR = 21;

    /** */
    public static final byte DATE_ARR = 22;

    /** */
    public static final byte OBJ_ARR = 23;

    /** */
    public static final byte COL = 24;

    /** */
    public static final byte MAP = 25;

    /** */
    public static final byte BINARY_OBJ = 27;

    /** */
    public static final byte ENUM = 28;

    /** */
    public static final byte ENUM_ARR = 29;

    /** */
    public static final byte CLASS = 32;

    /** Timestamp. */
    public static final byte TIMESTAMP = 33;

    /** Timestamp array. */
    public static final byte TIMESTAMP_ARR = 34;

    /** Proxy. */
    public static final byte PROXY = 35;

    /** Time. */
    public static final byte TIME = 36;

    /** Time array. */
    public static final byte TIME_ARR = 37;

    /** Binary enum */
    public static final byte BINARY_ENUM = 38;

    /** */
    public static final byte NULL = (byte)101;

    /** */
    public static final byte HANDLE = (byte)102;

    /** */
    public static final byte OBJ = (byte)103;

    /** */
    public static final byte USER_SET = -1;

    /** */
    public static final byte USER_COL = 0;

    /** */
    public static final byte ARR_LIST = 1;

    /** */
    public static final byte LINKED_LIST = 2;

    /** */
    public static final byte HASH_SET = 3;

    /** */
    public static final byte LINKED_HASH_SET = 4;

    /** */
    public static final byte SINGLETON_LIST = 5;

    /** */
    public static final byte HASH_MAP = 1;

    /** */
    public static final byte LINKED_HASH_MAP = 2;

    /** */
    public static final byte PLATFORM_JAVA_OBJECT_FACTORY_PROXY = 99;

    /** */
    public static final int OBJECT = -1;

    /** */
    public static final int UNREGISTERED_TYPE_ID = 0;

    /** Protocol version. */
    public static final byte PROTO_VER = 1;

    /** Protocol version position. */
    public static final int PROTO_VER_POS = 1;

    /** Flags position in header. */
    public static final int FLAGS_POS = 2;

    /** */
    public static final int TYPE_ID_POS = 4;

    /** */
    public static final int HASH_CODE_POS = 8;

    /** */
    public static final int TOTAL_LEN_POS = 12;

    /** */
    public static final int SCHEMA_ID_POS = 16;

    /** Schema or raw offset position. */
    public static final int SCHEMA_OR_RAW_OFF_POS = 20;

    /** */
    public static final byte DFLT_HDR_LEN = 24;

    /** */
    private final BinaryContext ctx;

    /**
     * @param ctx Context.
     */
    public GridBinaryMarshaller(BinaryContext ctx) {
        this.ctx = ctx;
    }

    /**
     * @param obj Object to marshal.
     * @param failIfUnregistered Throw exception if class isn't registered.
     * @return Byte array.
     * @throws org.apache.ignite.binary.BinaryObjectException In case of error.
     */
    public byte[] marshal(@Nullable Object obj, boolean failIfUnregistered) throws BinaryObjectException {
        if (obj == null)
            return new byte[] { NULL };

        BinaryClassDescriptor desc = ctx.cachedDescriptor(obj.getClass());

        if (BinaryUtils.canUseDirectCodec(desc))
            return BinaryUtils.binariesFactory.marshalDirectly(obj, (byte)desc.mode.typeId());

        try (BinaryWriterEx writer = BinaryUtils.binariesFactory.writer(ctx, failIfUnregistered)) {
            writer.marshal(obj, desc);

            return writer.out().arrayCopy();
        }
    }

    /**
     * Marshals the object directly into the given stream, without allocating a trimmed copy of the whole result.
     *
     * @param obj Object to marshal.
     * @param out Output stream.
     * @throws BinaryObjectException In case of error.
     */
    public void marshal(@Nullable Object obj, OutputStream out) throws BinaryObjectException {
        try {
            if (obj == null) {
                out.write(NULL);

                return;
            }

            try (BinaryWriterEx writer = BinaryUtils.binariesFactory.writer(ctx, false)) {
                writer.marshal(obj);

                BinaryOutputStream s = writer.out();

                out.write(s.array(), 0, s.position());
            }
        }
        catch (IOException e) {
            throw new BinaryObjectException("Failed to marshal the object: " + obj, e);
        }
    }

    /**
     * Marshals the object directly into the given stream, without allocating a trimmed copy of the whole result.
     *
     * @param obj Object to marshal.
     * @param out Output stream.
     * @throws BinaryObjectException In case of error.
     */
    public void marshal(Object obj, BinaryOutputStream out) {
        if (obj == null) {
            out.writeByte(NULL);

            return;
        }

        BinaryClassDescriptor desc = ctx.cachedDescriptor(obj.getClass());

        if (BinaryUtils.canUseDirectCodec(desc)) {
            BinaryUtils.binariesFactory.writeDirectly(obj, (byte)desc.mode.typeId(), out);

            return;
        }

        try (BinaryWriterEx writer = BinaryUtils.binariesFactory.writer(ctx, false)) {
            writer.marshal(obj, desc);

            BinaryOutputStream s = writer.out();

            out.write(s.array(), 0, s.position());
        }
    }

    /**
     * @param bytes Bytes array.
     * @return Binary object.
     * @throws org.apache.ignite.binary.BinaryObjectException In case of error.
     */
    @Nullable public <T> T unmarshal(byte[] bytes, @Nullable ClassLoader clsLdr) throws BinaryObjectException {
        assert bytes != null;

        BinaryContext oldCtx = pushContext(ctx);

        try {
            return (T)BinaryUtils.binariesFactory.unmarshal(BinaryStreams.inputStream(bytes), ctx, clsLdr);
        }
        finally {
            popContext(oldCtx);
        }
    }

    /**
     * @param in Input stream.
     * @return Binary object.
     * @throws org.apache.ignite.binary.BinaryObjectException In case of error.
     */
    @Nullable public <T> T unmarshal(BinaryInputStream in) throws BinaryObjectException {
        BinaryContext oldCtx = pushContext(ctx);

        try {
            return (T)BinaryUtils.binariesFactory.unmarshal(in, ctx, null);
        }
        finally {
            popContext(oldCtx);
        }
    }

    /**
     * @param in Input stream.
     * @param clazz input object class.
     * @return Binary object.
     * @throws org.apache.ignite.binary.BinaryObjectException In case of error.
     */
    @Nullable public <T> T unwrapBinary(BinaryInputStream in, Class<?> clazz) throws BinaryObjectException {
        if (in.remaining() > 0 && BinaryUtils.canUseDirectCodec(in.readBytePositioned(in.position())))
            return (T)BinaryUtils.binariesFactory.readDirectly(in, in.readByte());

        BinaryReaderHandles hnds = new BinaryReaderHandles();
        Object obj = deserialize(in, hnds);

        return (T)unwrapBinary(obj, hnds, clazz);
    }

    /**
     * Unwrap binary object.
     */
    private Object unwrapBinary(Object obj, BinaryReaderHandles hnds, Class<?> clazz) {
        if (BinaryUtils.isBinaryObjectImpl(obj)) {
            BinaryObjectEx obj0 = (BinaryObjectEx)obj;
            BinaryInputStream in = BinaryStreams.inputStream(obj0.bytes(), obj0.start());

            return deserialize(in, hnds);
        }
        else if (obj instanceof BinaryObject)
            return ((BinaryObject)obj).deserialize();
        else if (BinaryUtils.knownCollection(obj))
            return unwrapCollection((Collection<Object>)obj, hnds);
        else if (BinaryUtils.knownMap(obj))
            return unwrapMap((Map<Object, Object>)obj, hnds);
        else if (obj instanceof Object[])
            return unwrapArray((Object[])obj, hnds, clazz);
        else
            return obj;
    }

    /**
     * Unwrap collection with binary objects.
     */
    private Collection<Object> unwrapCollection(Collection<Object> col, BinaryReaderHandles hnds) {
        Collection<Object> col0 = BinaryUtils.newKnownCollection(col);

        for (Object obj0 : col)
            col0.add(unwrapBinary(obj0, hnds, null));

        return (col0 instanceof MutableSingletonList) ? CommonUtils.convertToSingletonList(col0) : col0;
    }

    /**
     * Unwrap map with binary objects.
     */
    private Map<Object, Object> unwrapMap(Map<Object, Object> map, BinaryReaderHandles hnds) {
        Map<Object, Object> map0 = BinaryUtils.newMap(map);

        for (Map.Entry<Object, Object> e : map.entrySet())
            map0.put(unwrapBinary(e.getKey(), hnds, null), unwrapBinary(e.getValue(), hnds, null));

        return map0;
    }

    /**
     * Unwrap array with binary objects.
     */
    private Object[] unwrapArray(Object[] arr, BinaryReaderHandles hnds, Class<?> arrayClass) {
        if (BinaryUtils.knownArray(arr))
            return arr;

        Class<?> componentType = arrayClass != null && arrayClass.isArray()
            ? arrayClass.getComponentType()
            : arr.getClass().getComponentType();

        Object[] res = (Object[])Array.newInstance(componentType, arr.length);

        for (int i = 0; i < arr.length; i++)
            res[i] = unwrapBinary(arr[i], hnds, null);

        return res;
    }

    /**
     * @param arr Byte array.
     * @param ldr Class loader.
     * @return Deserialized object.
     * @throws org.apache.ignite.binary.BinaryObjectException In case of error.
     */
    @Nullable public <T> T deserialize(byte[] arr, @Nullable ClassLoader ldr) throws BinaryObjectException {
        assert arr != null;
        assert arr.length > 0;

        if (arr[0] == NULL)
            return null;

        BinaryInputStream in = BinaryStreams.inputStream(arr);

        if (BinaryUtils.canUseDirectCodec(arr[0]))
            return (T)BinaryUtils.binariesFactory.readDirectly(in, in.readByte());

        BinaryContext oldCtx = pushContext(ctx);

        try {
            return (T)BinaryUtils.reader(ctx, in, ldr, null, true).deserialize();
        }
        finally {
            popContext(oldCtx);
        }
    }

    /**
     * @param in Input stream.
     * @param hnds Handles.
     * @return Deserialized object.
     * @throws org.apache.ignite.binary.BinaryObjectException In case of error.
     */
    @Nullable <T> T deserialize(BinaryInputStream in, @Nullable BinaryReaderHandles hnds) throws BinaryObjectException {
        BinaryContext oldCtx = pushContext(ctx);

        try {
            return (T)BinaryUtils.reader(ctx, in, null, hnds, true).deserialize();
        }
        finally {
            popContext(oldCtx);
        }
    }

    /**
     * Push binary context and return the old one.
     *
     * @return Old binary context.
     */
    public BinaryContext pushContext() {
        return pushContext(ctx);
    }

    /**
     * Push binary context and return the old one.
     *
     * @param ctx Binary context.
     * @return Old binary context.
     */
    @Nullable private static BinaryContext pushContext(BinaryContext ctx) {
        return BINARY_CTX.get().set(ctx);
    }

    /**
     * Pop binary context and restore the old one.
     *
     * @param oldCtx Old binary context.
     */
    public static void popContext(@Nullable BinaryContext oldCtx) {
        BINARY_CTX.get().set(oldCtx);
    }

    /**
     * Whether object must be deserialized anyway. I.e. it cannot be converted to BinaryObject.
     *
     * @param obj Object.
     * @return {@code True} if object will be deserialized on unmarshal.
     */
    public boolean mustDeserialize(Object obj) {
        return obj != null && ctx.mustDeserialize(obj.getClass());
    }

    /**
     * @return Context.
     */
    public BinaryContext context() {
        return ctx;
    }

    /**
     * @param supplier Context supplier.
     */
    public static void binaryContextSupplier(Supplier<BinaryContext> supplier) {
        BINARY_CTX_SUPPLIER = supplier;
    }

    /**
     * @return Thread-bound context.
     */
    public static BinaryContext threadLocalContext() {
        BinaryContext ctx = BINARY_CTX.get().get();

        if (ctx == null)
            return BINARY_CTX_SUPPLIER.get();

        return ctx;
    }
}

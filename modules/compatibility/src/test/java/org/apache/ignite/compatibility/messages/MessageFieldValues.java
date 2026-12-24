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

package org.apache.ignite.compatibility.messages;

import java.io.DataInputStream;
import java.io.InputStream;
import java.lang.reflect.Array;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Proxy;
import java.lang.reflect.Type;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import javassist.bytecode.AnnotationsAttribute;
import javassist.bytecode.ClassFile;
import javassist.bytecode.FieldInfo;
import javassist.bytecode.annotation.Annotation;
import javassist.bytecode.annotation.IntegerMemberValue;
import javassist.bytecode.annotation.MemberValue;
import javassist.bytecode.annotation.StringMemberValue;
import org.apache.ignite.Ignite;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.plugin.extensions.communication.Message;
import org.apache.ignite.plugin.extensions.communication.MessageFactory;
import org.jetbrains.annotations.Nullable;

/** Initializes message fields through its local serializer and captures their values independently through reflection. */
final class MessageFieldValues {
    /** */
    private static final String ORDER_ANNOTATION = "org.apache.ignite.internal.Order";

    /** */
    private static final String SERIALIZATION_CONTEXT = "org.apache.ignite.internal.MessageSerializationContext";

    /** */
    private static final String IGNITE_SERIALIZATION_CONTEXT =
        "org.apache.ignite.internal.direct.IgniteMessageSerializationContext";

    /** */
    private static final String DIRECT_MESSAGE_WRITER = "org.apache.ignite.internal.direct.DirectMessageWriter";

    /** */
    private static final String DIRECT_MESSAGE_READER = "org.apache.ignite.internal.direct.DirectMessageReader";

    /** */
    private static final int MESSAGE_BUFFER_SIZE = 8 * 1024 * 1024;

    /** */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** */
    private MessageFieldValues() {
        // No-op.
    }

    /** Initializes serializable fields with non-default values and returns their JSON snapshot. */
    static String initializeAndSnapshot(
        MessageFactory<Message> factory,
        Message msg,
        @Nullable Object serializationCtx
    ) {
        ObjectNode before = snapshot(msg);

        initialize(factory, msg, serializationCtx);

        ObjectNode after = snapshot(msg);
        Map<String, JsonNode> beforeFields = fields(before);

        for (JsonNode field : after.withArray("fields")) {
            JsonNode old = beforeFields.get(field.get("key").textValue());
            boolean initialized = old == null || !old.get("value").equals(field.get("value"));

            ((ObjectNode)field).put("initialized", initialized);

            if (!initialized) {
                throw new IllegalStateException("Message field was not initialized [class=" + msg.getClass().getName()
                    + ", field=" + field.get("key").textValue() + ", type=" + field.get("type").textValue() + ']');
            }
        }

        return after.toString();
    }

    /** Checks field values independently of the generated reader and writer. */
    static void checkSnapshot(String expJson, Message actual) {
        try {
            JsonNode exp = MAPPER.readTree(expJson);
            JsonNode act = snapshot(actual);

            if (!exp.get("class").equals(act.get("class"))) {
                throw new AssertionError("Unexpected message class [expected=" + exp.get("class")
                    + ", actual=" + act.get("class") + ']');
            }

            Map<String, JsonNode> expFields = fields(exp);
            Map<String, JsonNode> actFields = fields(act);
            Set<String> keys = new LinkedHashSet<>(expFields.keySet());

            keys.addAll(actFields.keySet());

            for (String key : keys) {
                JsonNode expField = expFields.get(key);
                JsonNode actField = actFields.get(key);

                if (expField == null) {
                    if (versioned(actField))
                        continue;

                    throw new AssertionError("Unexpected field on the receiving version [field=" + key + ']');
                }

                if (!expField.path("initialized").asBoolean())
                    throw new AssertionError("Expected field was not initialized [field=" + key + ']');

                if (actField == null) {
                    if (versioned(expField))
                        continue;

                    throw new AssertionError("Expected field is missing on the receiving version [field=" + key + ']');
                }

                if (!expField.get("type").equals(actField.get("type"))) {
                    throw new AssertionError("Unexpected field type [field=" + key
                        + ", expected=" + expField.get("type") + ", actual=" + actField.get("type") + ']');
                }

                if (!expField.get("value").toString().equals(actField.get("value").toString())) {
                    throw new AssertionError("Unexpected field value [field=" + key
                        + ", expected=" + expField.get("value") + ", actual=" + actField.get("value") + ']');
                }
            }
        }
        catch (AssertionError e) {
            throw e;
        }
        catch (Exception e) {
            throw new AssertionError("Failed to compare message field values", e);
        }
    }

    /** Serializes a message directly, without the communication manager's marshalling hooks. */
    static byte[] serialize(MessageFactory<Message> factory, Message msg, @Nullable Object serializationCtx) {
        try {
            Class<?> writerCls = Class.forName(DIRECT_MESSAGE_WRITER);
            Object writer = writerCls.getConstructor(MessageFactory.class).newInstance(factory);
            ByteBuffer buf = ByteBuffer.allocate(MESSAGE_BUFFER_SIZE);

            writerCls.getMethod("setBuffer", ByteBuffer.class).invoke(writer, buf);

            Method writeMtd = directMethod(writerCls, "writeMessage", serializationCtx);
            Object[] args = writeMtd.getParameterCount() == 3
                ? new Object[] {msg, false, contextOrLatest(serializationCtx)}
                : new Object[] {msg, false};

            if (!Boolean.TRUE.equals(writeMtd.invoke(writer, args)))
                throw new IllegalStateException("Message does not fit the test buffer: " + msg.getClass().getName());

            return Arrays.copyOf(buf.array(), buf.position());
        }
        catch (Exception e) {
            throw new IllegalStateException("Failed to serialize message [class=" + msg.getClass().getName() + ']', e);
        }
    }

    /** Deserializes a message directly, without the communication manager's marshalling hooks. */
    static Message deserialize(
        MessageFactory<Message> factory,
        byte[] bytes,
        @Nullable Object serializationCtx
    ) {
        try {
            Class<?> readerCls = Class.forName(DIRECT_MESSAGE_READER);
            Class<?> cacheObjProcCls = Class.forName(
                "org.apache.ignite.internal.processors.cacheobject.IgniteCacheObjectProcessor");
            Object reader = readerCls.getConstructor(MessageFactory.class, cacheObjProcCls).newInstance(factory, null);

            readerCls.getMethod("setBuffer", ByteBuffer.class).invoke(reader, ByteBuffer.wrap(bytes));

            Method readMtd = directMethod(readerCls, "readMessage", serializationCtx);
            Object[] args = readMtd.getParameterCount() == 2
                ? new Object[] {false, contextOrLatest(serializationCtx)}
                : new Object[] {false};
            Message msg = (Message)readMtd.invoke(reader, args);

            if (msg == null)
                throw new IllegalStateException("Message bytes were not fully read");

            return msg;
        }
        catch (Exception e) {
            throw new IllegalStateException("Failed to deserialize message", e);
        }
    }

    /** Builds the serialization context used for communication with the given node when the running version supports it. */
    static @Nullable Object peerContext(Ignite ignite, ClusterNode rmtNode) {
        try {
            Class<?> cls = Class.forName(IGNITE_SERIALIZATION_CONTEXT);
            Method mtd = cls.getMethod("buildForPeers", Ignite.class, ClusterNode.class);

            return mtd.invoke(null, ignite, rmtNode);
        }
        catch (ClassNotFoundException | NoSuchMethodException ignored) {
            return null;
        }
        catch (Exception e) {
            throw new IllegalStateException("Failed to build message serialization context", e);
        }
    }

    /** Initializes a message by running its generated reader against a synthetic value source. */
    private static void initialize(
        MessageFactory<Message> factory,
        Message msg,
        @Nullable Object serializationCtx
    ) {
        try {
            Object serializer = factory.serializer(msg.directType());
            Method readMtd = serializerMethod(serializer, "readFrom", msg, serializationCtx);
            Class<?> readerCls = readMtd.getParameterTypes()[1];
            SyntheticReader hnd = new SyntheticReader(orderedFields(msg.getClass()));
            Object reader = Proxy.newProxyInstance(readerCls.getClassLoader(), new Class<?>[] {readerCls}, hnd);
            Object[] args = readMtd.getParameterCount() == 3
                ? new Object[] {msg, reader, contextOrLatest(serializationCtx)}
                : new Object[] {msg, reader};

            if (!Boolean.TRUE.equals(readMtd.invoke(serializer, args)))
                throw new IllegalStateException("Synthetic reader did not initialize the whole message: " + msg.getClass().getName());
        }
        catch (Exception e) {
            throw new IllegalStateException("Failed to initialize message fields [class=" + msg.getClass().getName() + ']', e);
        }
    }

    /** Finds a serializer method for the runtime Ignite version. */
    private static Method serializerMethod(
        Object serializer,
        String name,
        Message msg,
        @Nullable Object serializationCtx
    ) {
        Method fallback = null;

        for (Method mtd : serializer.getClass().getMethods()) {
            if (!mtd.getName().equals(name) || mtd.getParameterCount() < 2 || mtd.getParameterCount() > 3)
                continue;

            if (!mtd.getParameterTypes()[0].isAssignableFrom(msg.getClass()))
                continue;

            if (mtd.getParameterCount() == 3 && contextOrLatest(serializationCtx) == null)
                continue;

            if (!mtd.isBridge())
                return mtd;

            fallback = mtd;
        }

        if (fallback != null)
            return fallback;

        throw new IllegalStateException("Serializer method is not found [class=" + serializer.getClass().getName()
            + ", method=" + name + ']');
    }

    /** Finds the old or current direct reader/writer method. */
    private static Method directMethod(Class<?> cls, String name, @Nullable Object serializationCtx) {
        for (Method mtd : cls.getMethods()) {
            if (!mtd.getName().equals(name))
                continue;

            Class<?>[] types = mtd.getParameterTypes();
            boolean writer = name.equals("writeMessage")
                && (types.length == 2 || types.length == 3)
                && Message.class.isAssignableFrom(types[0])
                && types[1] == boolean.class;
            boolean reader = name.equals("readMessage")
                && (types.length == 1 || types.length == 2)
                && types[0] == boolean.class;

            if (!writer && !reader)
                continue;

            if ((types.length == 3 || reader && types.length == 2) && contextOrLatest(serializationCtx) == null)
                continue;

            return mtd;
        }

        throw new IllegalStateException("Direct message method is not found [class=" + cls.getName()
            + ", method=" + name + ']');
    }

    /** Returns the explicitly supplied context or the current version's latest schema context. */
    private static @Nullable Object contextOrLatest(@Nullable Object serializationCtx) {
        if (serializationCtx != null)
            return serializationCtx;

        try {
            return Class.forName(SERIALIZATION_CONTEXT).getField("LATEST_SCHEMA").get(null);
        }
        catch (Exception ignored) {
            return null;
        }
    }

    /** Creates a JSON snapshot of all fields annotated with {@code @Order}. */
    private static ObjectNode snapshot(Message msg) {
        try {
            ObjectNode root = JsonNodeFactory.instance.objectNode();
            ArrayNode fields = root.put("class", msg.getClass().getName()).putArray("fields");

            for (OrderedField ordered : orderedFields(msg.getClass())) {
                ObjectNode field = fields.addObject();

                field.put("key", ordered.field.getDeclaringClass().getName() + '#' + ordered.field.getName());
                field.put("type", ordered.field.getType().getName());
                field.put("introducedBy", ordered.introducedBy);
                field.put("deprecatedBy", ordered.deprecatedBy);
                field.set("value", canonical(ordered.field.get(msg), new IdentityHashMap<>(), 0));
            }

            return root;
        }
        catch (Exception e) {
            throw new IllegalStateException("Failed to capture message field values [class=" + msg.getClass().getName() + ']', e);
        }
    }

    /** Returns ordered fields from the complete class hierarchy. */
    private static List<OrderedField> orderedFields(Class<?> cls) throws Exception {
        List<OrderedField> fields = new ArrayList<>();

        if (cls == Object.class || cls.getClassLoader() == null)
            return fields;

        if (cls.getSuperclass() != null)
            fields.addAll(orderedFields(cls.getSuperclass()));

        List<OrderedField> declared = new ArrayList<>();
        String rsrc = cls.getName().replace('.', '/') + ".class";

        try (InputStream in = cls.getClassLoader().getResourceAsStream(rsrc)) {
            if (in == null)
                return fields;

            ClassFile clsFile = new ClassFile(new DataInputStream(in));

            for (FieldInfo fieldInfo : clsFile.getFields()) {
                Annotation order = annotation(fieldInfo, ORDER_ANNOTATION);

                if (order == null)
                    continue;

                Field field = cls.getDeclaredField(fieldInfo.getName());

                field.setAccessible(true);

                declared.add(new OrderedField(
                    field,
                    integer(order, "value"),
                    string(order, "introducedBy"),
                    string(order, "deprecatedBy")
                ));
            }
        }

        declared.sort(Comparator.comparingInt(field -> field.order));
        fields.addAll(declared);

        return fields;
    }

    /** Returns a class-file annotation which is invisible to ordinary runtime reflection. */
    private static @Nullable Annotation annotation(FieldInfo field, String clsName) {
        AnnotationsAttribute attr = (AnnotationsAttribute)field.getAttribute(AnnotationsAttribute.invisibleTag);

        if (attr == null)
            attr = (AnnotationsAttribute)field.getAttribute(AnnotationsAttribute.visibleTag);

        return attr == null ? null : attr.getAnnotation(clsName);
    }

    /** Returns an integer annotation attribute. */
    private static int integer(Annotation ann, String name) {
        MemberValue val = ann.getMemberValue(name);

        return val == null ? 0 : ((IntegerMemberValue)val).getValue();
    }

    /** Returns a string annotation attribute. */
    private static String string(Annotation ann, String name) {
        MemberValue val = ann.getMemberValue(name);

        return val == null ? "" : ((StringMemberValue)val).getValue();
    }

    /** Converts a field value to a stable JSON representation. */
    private static JsonNode canonical(Object val, IdentityHashMap<Object, Boolean> seen, int depth) throws Exception {
        if (val == null)
            return JsonNodeFactory.instance.nullNode();

        if (val instanceof Boolean)
            return JsonNodeFactory.instance.booleanNode((Boolean)val);

        if (val instanceof Byte || val instanceof Short || val instanceof Integer)
            return JsonNodeFactory.instance.numberNode(((Number)val).intValue());

        if (val instanceof Long)
            return JsonNodeFactory.instance.numberNode((Long)val);

        if (val instanceof Float || val instanceof Double)
            return JsonNodeFactory.instance.numberNode(((Number)val).doubleValue());

        if (val instanceof Character || val instanceof CharSequence || val instanceof UUID || val instanceof Enum)
            return JsonNodeFactory.instance.textNode(String.valueOf(val));

        if (val instanceof BitSet)
            return JsonNodeFactory.instance.textNode(val.toString());

        if (depth > 6)
            return JsonNodeFactory.instance.textNode(String.valueOf(val));

        if (seen.put(val, Boolean.TRUE) != null)
            return JsonNodeFactory.instance.textNode("<cycle>");

        try {
            Class<?> cls = val.getClass();

            if (cls.isArray()) {
                ArrayNode arr = JsonNodeFactory.instance.arrayNode();

                for (int i = 0; i < Array.getLength(val); i++)
                    arr.add(canonical(Array.get(val, i), seen, depth + 1));

                return arr;
            }

            if (val instanceof Collection) {
                ArrayNode arr = JsonNodeFactory.instance.arrayNode();

                for (Object item : (Collection<?>)val)
                    arr.add(canonical(item, seen, depth + 1));

                return arr;
            }

            if (val instanceof Map) {
                ArrayNode entries = JsonNodeFactory.instance.arrayNode();

                for (Map.Entry<?, ?> entry : ((Map<?, ?>)val).entrySet()) {
                    ObjectNode jsonEntry = entries.addObject();

                    jsonEntry.set("key", canonical(entry.getKey(), seen, depth + 1));
                    jsonEntry.set("value", canonical(entry.getValue(), seen, depth + 1));
                }

                return entries;
            }

            if (cls.getName().startsWith("java."))
                return JsonNodeFactory.instance.textNode(String.valueOf(val));

            ObjectNode obj = JsonNodeFactory.instance.objectNode();
            List<Field> instanceFields = instanceFields(cls);

            for (Field field : instanceFields) {
                field.setAccessible(true);
                obj.set(field.getDeclaringClass().getName() + '#' + field.getName(),
                    canonical(field.get(val), seen, depth + 1));
            }

            return obj;
        }
        finally {
            seen.remove(val);
        }
    }

    /** Returns stable instance fields for nested value objects. */
    private static List<Field> instanceFields(Class<?> cls) {
        List<Field> fields = new ArrayList<>();

        if (cls.getSuperclass() != null && cls.getSuperclass() != Object.class)
            fields.addAll(instanceFields(cls.getSuperclass()));

        for (Field field : cls.getDeclaredFields()) {
            int modifiers = field.getModifiers();

            if (!Modifier.isStatic(modifiers) && !Modifier.isTransient(modifiers) && !field.isSynthetic())
                fields.add(field);
        }

        fields.sort(Comparator.comparing(Field::getName));

        return fields;
    }

    /** Maps field keys to their JSON nodes. */
    private static Map<String, JsonNode> fields(JsonNode snapshot) {
        Map<String, JsonNode> fields = new LinkedHashMap<>();

        for (JsonNode field : snapshot.withArray("fields"))
            fields.put(field.get("key").textValue(), field);

        return fields;
    }

    /** Returns whether a field may be absent on another version. */
    private static boolean versioned(JsonNode field) {
        JsonNode introducedBy = field.get("introducedBy");
        JsonNode deprecatedBy = field.get("deprecatedBy");

        return introducedBy != null && !introducedBy.textValue().isEmpty()
            || deprecatedBy != null && !deprecatedBy.textValue().isEmpty();
    }

    /** Creates non-default values for the runtime version's {@code MessageReader} interface. */
    private static class SyntheticReader implements InvocationHandler {
        /** Fields in their wire order. */
        private final List<OrderedField> fields;

        /** */
        private int state;

        /** */
        private int seq = 1;

        /** */
        private SyntheticReader(List<OrderedField> fields) {
            this.fields = fields;
        }

        /** {@inheritDoc} */
        @Override public Object invoke(Object proxy, Method mtd, @Nullable Object[] args) throws Exception {
            String name = mtd.getName();

            switch (name) {
                case "toString":
                    return SyntheticReader.class.getSimpleName();

                case "hashCode":
                    return System.identityHashCode(proxy);

                case "equals":
                    return proxy == args[0];

                case "state":
                    return state;

                case "incrementState":
                    state++;

                    return null;

                case "decrementState":
                    state--;

                    return null;

                case "reset":
                    state = 0;
                    seq = 1;

                    return null;

                case "isLastRead":
                    return true;

                case "readByte":
                    Class<?> fieldType = state < fields.size() ? fields.get(state).field.getType() : null;

                    if (fieldType != null && fieldType.isEnum()) {
                        Object[] constants = fieldType.getEnumConstants();

                        next();

                        return (byte)(constants.length > 1 ? 1 : 0);
                    }

                    return (byte)next();

                case "readShort":
                    return (short)next();

                case "readInt":
                    return next();

                case "readLong":
                    return (long)next();

                case "readFloat":
                    return next() + 0.25f;

                case "readDouble":
                    return next() + 0.5d;

                case "readChar":
                    return (char)('A' + next() % 26);

                case "readBoolean":
                    next();

                    return true;

                case "readByteArray":
                    return new byte[] {(byte)next(), (byte)next()};

                case "readShortArray":
                    return new short[] {(short)next(), (short)next()};

                case "readIntArray":
                    return new int[] {next(), next()};

                case "readLongArray":
                    return new long[] {next(), next()};

                case "readFloatArray":
                    return new float[] {next() + 0.25f};

                case "readDoubleArray":
                    return new double[] {next() + 0.5d};

                case "readCharArray":
                    return new char[] {(char)('A' + next() % 26)};

                case "readBooleanArray":
                    next();

                    return new boolean[] {true};

                case "readString":
                    return "value-" + next();

                case "readBitSet":
                    BitSet bitSet = new BitSet();

                    bitSet.set(next());

                    return bitSet;

                case "readUuid":
                    return UUID.nameUUIDFromBytes(("uuid-" + next()).getBytes(StandardCharsets.UTF_8));

                case "readIgniteUuid":
                case "readAffinityTopologyVersion":
                case "readGridLongList":
                case "readIgniteProductVersion":
                case "readGridCacheVersion":
                    return instantiate(mtd.getReturnType(), next());

                case "readObjectArray":
                    return emptyArray(args);

                case "readCollection":
                    return emptyCollection(args, state < fields.size() ? fields.get(state).field : null);

                case "readSet":
                    return new LinkedHashSet<>();

                case "readMap":
                    return new LinkedHashMap<>();

                case "readRawFields":
                    return new ArrayList<>();

                case "deserializeRawField":
                    for (Object arg : args) {
                        if (arg instanceof Function)
                            return ((Function<Object, ?>)arg).apply(proxy);
                    }

                    return null;

                case "readMessage":
                    return instantiate(fieldType(), next());

                case "readCacheObject":
                case "readKeyCacheObject":
                    return null;

                default:
                    return defaultValue(mtd.getReturnType());
            }
        }

        /** */
        private int next() {
            return seq++;
        }

        /** Returns the field currently being read. */
        private Class<?> fieldType() {
            return state < fields.size() ? fields.get(state).field.getType() : Object.class;
        }
    }

    /** Creates an empty array with the component type supplied by either the old or the current reader API. */
    private static Object emptyArray(@Nullable Object[] args) throws Exception {
        Class<?> componentType = null;

        if (args != null) {
            for (Object arg : args) {
                if (arg instanceof Class)
                    componentType = (Class<?>)arg;
                else if (arg != null) {
                    try {
                        componentType = (Class<?>)arg.getClass().getMethod("clazz").invoke(arg);
                    }
                    catch (ReflectiveOperationException ignored) {
                        // No-op.
                    }
                }
            }
        }

        return Array.newInstance(componentType == null ? Object.class : componentType, 0);
    }

    /** Creates an empty collection of the implementation requested by the current reader API. */
    @SuppressWarnings({"rawtypes", "unchecked"})
    private static Collection<?> emptyCollection(@Nullable Object[] args, @Nullable Field field) throws Exception {
        String impl = "";
        Class<? extends Enum> enumCls = null;
        Collection<?> enumSet = null;

        if (args != null) {
            for (Object arg : args) {
                if (arg == null)
                    continue;

                try {
                    Object implType = arg.getClass().getMethod("collectionImplementationType").invoke(arg);

                    impl = String.valueOf(implType);
                }
                catch (ReflectiveOperationException ignored) {
                    // No-op.
                }

                try {
                    Object valType = arg.getClass().getMethod("valueType").invoke(arg);

                    enumSet = (Collection<?>)valType.getClass().getMethod("newEnumSet").invoke(valType);
                }
                catch (ReflectiveOperationException ignored) {
                    // No-op.
                }
            }
        }

        if (enumSet != null)
            return enumSet;

        if (field != null && field.getGenericType() instanceof ParameterizedType) {
            Type[] typeArgs = ((ParameterizedType)field.getGenericType()).getActualTypeArguments();

            if (typeArgs.length == 1 && typeArgs[0] instanceof Class && ((Class<?>)typeArgs[0]).isEnum())
                enumCls = (Class<? extends Enum>)typeArgs[0];
        }

        if (impl.contains("ENUM_SET") && enumCls != null)
            return EnumSet.noneOf(enumCls);

        if (enumCls != null)
            return EnumSet.noneOf(enumCls);

        if (impl.contains("SET"))
            return new LinkedHashSet<>();

        return new ArrayList<>();
    }

    /** Instantiates a special value object through a compatible constructor or factory method. */
    private static @Nullable Object instantiate(Class<?> cls, int seed) {
        try {
            for (String factory : new String[] {"fromString", "parseVersion", "fromUuid", "randomUuid"}) {
                for (Method mtd : cls.getMethods()) {
                    if (!mtd.getName().equals(factory) || !Modifier.isStatic(mtd.getModifiers()))
                        continue;

                    Object[] args = constructorArguments(mtd.getParameterTypes(), seed);

                    if (args != null)
                        return mtd.invoke(null, args);
                }
            }

            List<Constructor<?>> constructors = new ArrayList<>();

            for (Constructor<?> constructor : cls.getDeclaredConstructors())
                constructors.add(constructor);

            constructors.sort(Comparator
                .comparingInt((Constructor<?> constructor) -> constructor.getParameterCount())
                .thenComparingInt(constructor -> Arrays.asList(constructor.getParameterTypes()).contains(long[].class) ? 1 : 0)
                .reversed());

            for (Constructor<?> constructor : constructors) {
                Object[] args = constructorArguments(constructor.getParameterTypes(), seed);

                if (args == null)
                    continue;

                constructor.setAccessible(true);

                return constructor.newInstance(args);
            }
        }
        catch (Exception ignored) {
            // No-op.
        }

        return null;
    }

    /** Creates simple constructor arguments. */
    private static @Nullable Object[] constructorArguments(Class<?>[] types, int seed) {
        Object[] args = new Object[types.length];

        for (int i = 0; i < types.length; i++) {
            Class<?> type = types[i];

            if (type == String.class)
                args[i] = "1.2.3";
            else if (type == UUID.class)
                args[i] = UUID.nameUUIDFromBytes(("uuid-" + seed).getBytes(StandardCharsets.UTF_8));
            else if (type == byte.class || type == Byte.class)
                args[i] = (byte)(seed + i);
            else if (type == short.class || type == Short.class)
                args[i] = (short)(seed + i);
            else if (type == int.class || type == Integer.class)
                args[i] = seed + i;
            else if (type == long.class || type == Long.class)
                args[i] = (long)seed + i;
            else if (type == boolean.class || type == Boolean.class)
                args[i] = true;
            else if (type == long[].class)
                args[i] = new long[] {seed};
            else
                return null;
        }

        return args;
    }

    /** Returns a Java default value for an unhandled reader control method. */
    private static @Nullable Object defaultValue(Class<?> type) {
        if (!type.isPrimitive() || type == void.class)
            return null;

        if (type == boolean.class)
            return false;

        if (type == char.class)
            return '\0';

        if (type == byte.class)
            return (byte)0;

        if (type == short.class)
            return (short)0;

        if (type == int.class)
            return 0;

        if (type == long.class)
            return 0L;

        if (type == float.class)
            return 0f;

        return 0d;
    }

    /** Ordered field metadata. */
    private static class OrderedField {
        /** */
        private final Field field;

        /** */
        private final int order;

        /** */
        private final String introducedBy;

        /** */
        private final String deprecatedBy;

        /** */
        private OrderedField(Field field, int order, String introducedBy, String deprecatedBy) {
            this.field = field;
            this.order = order;
            this.introducedBy = introducedBy;
            this.deprecatedBy = deprecatedBy;
        }
    }
}

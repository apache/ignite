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

package org.apache.ignite.compatibility.ru.scenarios;

import java.math.BigDecimal;
import java.sql.Time;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.IntFunction;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.Ignition;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.binary.BinaryObjectBuilder;
import org.apache.ignite.binary.BinaryRawReader;
import org.apache.ignite.binary.BinaryRawWriter;
import org.apache.ignite.binary.BinaryReader;
import org.apache.ignite.binary.BinaryWriter;
import org.apache.ignite.binary.Binarylizable;
import org.apache.ignite.client.ClientCache;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.configuration.ClientConnectorConfiguration;
import org.apache.ignite.internal.binary.BinaryObjectImpl;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;

import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage.PDS;

/** Read binary values and their schemas from a store created by the other build. */
@RunWith(Parameterized.class)
public class BinaryMarshallerCompatibilityTest extends AbstractRollingUpgradeTest {
    /** Optional coverage agent for the child JVMs where binary serialization actually runs. */
    @Override protected Collection<String> getJvmParams() {
        String agent = System.getProperty("ru.binary.coverage.agent");

        return agent == null ? super.getJvmParams() : List.of("-javaagent:" + agent);
    }

    /** Binary footer format on both sides. */
    @Parameter(1)
    public boolean compact;

    /** @return Both formats on a persistent store. */
    @Parameters(name = "compactFooter={1}")
    public static Object[][] parameters() {
        return new Object[][] {{PDS, true}, {PDS, false}};
    }

    /** Read old binary data on the new version. */
    @Test
    public void testSourceToTarget() throws Exception {
        checkBinary(false);
    }

    /** Read new binary data after reverting the version. */
    @Test
    public void testTargetToSource() throws Exception {
        checkBinary(true);
    }

    /** Populate the store once; the reader must recover the cache without recreating it. */
    private void checkBinary(boolean reverse) throws Exception {
        RollingUpgradeConfig cfg = new RollingUpgradeConfig(storage, compact);

        runIsolated(cfg, reverse, false, BinaryMarshallerCompatibilityTest::write);
        runIsolated(cfg, !reverse, false, BinaryMarshallerCompatibilityTest::read);
    }

    /** Write evolving builder schemas, nested values and a user class with named and raw fields. */
    private static boolean write(RollingUpgradeNode ctx) throws Exception {
        IgniteCache<Integer, Object> cache = ctx.node().createCache("binary-compatibility");
        BinaryObject obj = ctx.node().binary().builder("RuBuilderValue").setField("id", 1).setField("old", "v1").build();

        cache.put(1, obj);
        cache.put(2, obj.toBuilder().removeField("old").setField("id", 2).setField("new", "v2").build());
        cache.put(3, new Values());

        BinaryObjectBuilder nested = ctx.node().binary().builder("RuNested").setField("amount", new BigDecimal("17.50"));
        BinaryObjectBuilder builder = ctx.node().binary().builder(obj).setField("child", nested).setField("missing", null, String.class);

        assertEquals(Integer.valueOf(1), builder.getField("id"));

        // Exercise one-, two- and four-byte field offsets in the schema footer.
        for (int size : List.of(16, 512, 70_000))
            cache.put(size, builder.setField("padding", "x".repeat(size)).setField("last", size).build());

        ctx.checkpoint();

        return true;
    }

    /** Read all schemas and ensure the requested footer was actually written. */
    private static boolean read(RollingUpgradeNode ctx) {
        IgniteCache<Integer, BinaryObject> cache = ctx.node().cache("binary-compatibility").withKeepBinary();
        boolean compact = ctx.node().configuration().getBinaryConfiguration().isCompactFooter();

        checkValues(cache::get, compact);

        ClientConfiguration cfg = new ClientConfiguration().setAddresses("127.0.0.1:" + (ClientConnectorConfiguration.DFLT_PORT + 1));

        try (IgniteClient thin = Ignition.startClient(cfg)) {
            ClientCache<Integer, BinaryObject> remote = thin.cache(cache.getName()).withKeepBinary();

            checkValues(remote::get, compact);
        }

        return true;
    }

    /** Verify the same source values through the server and the thin client. */
    private static void checkValues(IntFunction<BinaryObject> get, boolean compact) {
        BinaryObject first = get.apply(1);
        BinaryObject second = get.apply(2);
        BinaryObject values = get.apply(3);

        for (BinaryObject obj : List.of(first, second, values))
            assertEquals(compact, ((BinaryObjectImpl)obj).isCompactFooter());

        assertEquals(Integer.valueOf(1), first.field("id"));
        assertEquals("v1", first.field("old"));
        assertFalse(first.hasField("new"));
        assertEquals(Integer.valueOf(2), second.field("id"));
        assertEquals("v2", second.field("new"));
        assertFalse(second.hasField("old"));
        assertTrue(values.<Values>deserialize().verified);

        for (int size : List.of(16, 512, 70_000)) {
            BinaryObject obj = get.apply(size);

            assertTrue(obj.hasField("missing"));
            assertNull(obj.field("missing"));
            assertEquals(new BigDecimal("17.50"), obj.<BinaryObject>field("child").field("amount"));
            assertEquals("x".repeat(size), obj.field("padding"));
            assertEquals(Integer.valueOf(size), obj.type().field("last").value(obj));
            assertEquals(compact, ((BinaryObjectImpl)obj).isCompactFooter());
        }
    }

    /** Test enumeration. */
    private enum Status {
        /** First value. */
        NEW,

        /** Nonzero ordinal. */
        READY
    }

    /** Independent constants allow the reader to check every named field and the raw suffix. */
    public static class Values implements Binarylizable {
        /** Set only after the complete object has been read. */
        private boolean verified;

        /** {@inheritDoc} */
        @Override public void writeBinary(BinaryWriter w) {
            w.writeByte("b", (byte)-7);
            w.writeShort("s", (short)321);
            w.writeInt("i", Integer.MIN_VALUE);
            w.writeLong("l", Long.MAX_VALUE);
            w.writeFloat("f", 1.25f);
            w.writeDouble("d", -3.5);
            w.writeChar("c", 'Ж');
            w.writeBoolean("flag", true);
            w.writeDecimal("decimal", new BigDecimal("1234.500"));
            w.writeString("text", "Ignite λ");
            w.writeString("absent", null);
            w.writeUuid("uuid", new UUID(1, 2));
            w.writeDate("date", new Date(123));
            w.writeTime("time", new Time(456));
            w.writeTimestamp("ts", new Timestamp(789));
            w.writeEnum("status", Status.READY);
            w.writeObject("obj", 9L);
            w.writeByteArray("bytes", new byte[] {-1, 2});
            w.writeShortArray("shorts", new short[] {32, -3});
            w.writeIntArray("ints", new int[] {4, 5});
            w.writeLongArray("longs", new long[] {6, 7});
            w.writeFloatArray("floats", new float[] {0.5f});
            w.writeDoubleArray("doubles", new double[] {3.25});
            w.writeCharArray("chars", new char[] {'a', 'β'});
            w.writeBooleanArray("flags", new boolean[] {true, false});
            w.writeDecimalArray("decimals", new BigDecimal[] {BigDecimal.TEN, null});
            w.writeStringArray("strings", new String[] {"", null, "abc"});
            w.writeUuidArray("uuids", new UUID[] {new UUID(3, 4)});
            w.writeDateArray("dates", new Date[] {new Date(321)});
            w.writeTimeArray("times", new Time[] {new Time(654)});
            w.writeTimestampArray("timestamps", new Timestamp[] {new Timestamp(987)});
            w.writeEnumArray("statuses", new Status[] {Status.READY, Status.NEW});
            w.writeObjectArray("objects", new Object[] {1, "a", null});
            w.writeCollection("list", new ArrayList<>(List.of(11, 12)));
            w.writeMap("map", new HashMap<>(Map.of("k", 13)));
            BinaryRawWriter raw = w.rawWriter();

            raw.writeByte((byte)17);
            raw.writeShort((short)-123);
            raw.writeInt(42);
            raw.writeLong(12345678901L);
            raw.writeFloat(-0.5f);
            raw.writeDouble(2.25);
            raw.writeChar('λ');
            raw.writeBoolean(true);
            raw.writeDecimal(BigDecimal.TEN);
            raw.writeUuid(new UUID(10, 11));
            raw.writeDate(new Date(12));
            raw.writeTime(new Time(13));
            raw.writeTimestamp(new Timestamp(14));
            raw.writeEnum(Status.READY);
            raw.writeObject(null);
            raw.writeByteArray(new byte[] {1});
            raw.writeShortArray(new short[] {-2});
            raw.writeIntArray(new int[] {3});
            raw.writeLongArray(new long[] {4});
            raw.writeFloatArray(new float[] {1.25f});
            raw.writeDoubleArray(new double[] {-0.5});
            raw.writeCharArray(new char[] {'β'});
            raw.writeBooleanArray(new boolean[] {false, true});
            raw.writeDecimalArray(new BigDecimal[] {BigDecimal.ZERO, null});
            raw.writeStringArray(new String[] {null, "raw"});
            raw.writeUuidArray(new UUID[] {new UUID(5, 6)});
            raw.writeDateArray(new Date[] {new Date(7)});
            raw.writeTimeArray(new Time[] {new Time(8)});
            raw.writeTimestampArray(new Timestamp[] {new Timestamp(9)});
            raw.writeEnumArray(new Status[] {Status.NEW, Status.READY});
            raw.writeObjectArray(new Object[] {2L, "abc"});
            raw.writeCollection(new ArrayList<>(List.of(14, 15)));
            raw.writeMap(new HashMap<>(Map.of(16, "value")));
            raw.writeString("end");
        }

        /** {@inheritDoc} */
        @Override public void readBinary(BinaryReader r) {
            assertEquals(-7, r.readByte("b"));
            assertEquals(321, r.readShort("s"));
            assertEquals(Integer.MIN_VALUE, r.readInt("i"));
            assertEquals(Long.MAX_VALUE, r.readLong("l"));
            Assert.assertEquals(1.25f, r.readFloat("f"), 0f);
            Assert.assertEquals(-3.5, r.readDouble("d"), 0d);
            assertEquals('Ж', r.readChar("c"));
            assertTrue(r.readBoolean("flag"));
            assertEquals(new BigDecimal("1234.500"), r.readDecimal("decimal"));
            assertEquals("Ignite λ", r.readString("text"));
            assertNull(r.readString("absent"));
            assertEquals(new UUID(1, 2), r.readUuid("uuid"));
            assertEquals(new Date(123), r.readDate("date"));
            assertEquals(new Time(456), r.readTime("time"));
            assertEquals(new Timestamp(789), r.readTimestamp("ts"));
            assertEquals(Status.READY, r.readEnum("status"));
            assertEquals(Long.valueOf(9), r.readObject("obj"));
            Assert.assertArrayEquals(new byte[] {-1, 2}, r.readByteArray("bytes"));
            Assert.assertArrayEquals(new short[] {32, -3}, r.readShortArray("shorts"));
            Assert.assertArrayEquals(new int[] {4, 5}, r.readIntArray("ints"));
            Assert.assertArrayEquals(new long[] {6, 7}, r.readLongArray("longs"));
            Assert.assertArrayEquals(new float[] {0.5f}, r.readFloatArray("floats"), 0f);
            Assert.assertArrayEquals(new double[] {3.25}, r.readDoubleArray("doubles"), 0d);
            Assert.assertArrayEquals(new char[] {'a', 'β'}, r.readCharArray("chars"));
            Assert.assertArrayEquals(new boolean[] {true, false}, r.readBooleanArray("flags"));
            Assert.assertArrayEquals(new BigDecimal[] {BigDecimal.TEN, null}, r.readDecimalArray("decimals"));
            Assert.assertArrayEquals(new String[] {"", null, "abc"}, r.readStringArray("strings"));
            Assert.assertArrayEquals(new UUID[] {new UUID(3, 4)}, r.readUuidArray("uuids"));
            Assert.assertArrayEquals(new Date[] {new Date(321)}, r.readDateArray("dates"));
            Assert.assertArrayEquals(new Time[] {new Time(654)}, r.readTimeArray("times"));
            Assert.assertArrayEquals(new Timestamp[] {new Timestamp(987)}, r.readTimestampArray("timestamps"));
            Assert.assertArrayEquals(new Status[] {Status.READY, Status.NEW}, r.readEnumArray("statuses"));
            Assert.assertArrayEquals(new Object[] {1, "a", null}, r.readObjectArray("objects"));
            assertEquals(List.of(11, 12), r.readCollection("list"));
            assertEquals(Map.of("k", 13), r.readMap("map"));
            BinaryRawReader raw = r.rawReader();

            assertEquals(17, raw.readByte());
            assertEquals(-123, raw.readShort());
            assertEquals(42, raw.readInt());
            assertEquals(12345678901L, raw.readLong());
            Assert.assertEquals(-0.5f, raw.readFloat(), 0f);
            Assert.assertEquals(2.25, raw.readDouble(), 0d);
            assertEquals('λ', raw.readChar());
            assertTrue(raw.readBoolean());
            assertEquals(BigDecimal.TEN, raw.readDecimal());
            assertEquals(new UUID(10, 11), raw.readUuid());
            assertEquals(new Date(12), raw.readDate());
            assertEquals(new Time(13), raw.readTime());
            assertEquals(new Timestamp(14), raw.readTimestamp());
            assertEquals(Status.READY, raw.readEnum());
            assertNull(raw.readObject());
            Assert.assertArrayEquals(new byte[] {1}, raw.readByteArray());
            Assert.assertArrayEquals(new short[] {-2}, raw.readShortArray());
            Assert.assertArrayEquals(new int[] {3}, raw.readIntArray());
            Assert.assertArrayEquals(new long[] {4}, raw.readLongArray());
            Assert.assertArrayEquals(new float[] {1.25f}, raw.readFloatArray(), 0f);
            Assert.assertArrayEquals(new double[] {-0.5}, raw.readDoubleArray(), 0d);
            Assert.assertArrayEquals(new char[] {'β'}, raw.readCharArray());
            Assert.assertArrayEquals(new boolean[] {false, true}, raw.readBooleanArray());
            Assert.assertArrayEquals(new BigDecimal[] {BigDecimal.ZERO, null}, raw.readDecimalArray());
            Assert.assertArrayEquals(new String[] {null, "raw"}, raw.readStringArray());
            Assert.assertArrayEquals(new UUID[] {new UUID(5, 6)}, raw.readUuidArray());
            Assert.assertArrayEquals(new Date[] {new Date(7)}, raw.readDateArray());
            Assert.assertArrayEquals(new Time[] {new Time(8)}, raw.readTimeArray());
            Assert.assertArrayEquals(new Timestamp[] {new Timestamp(9)}, raw.readTimestampArray());
            Assert.assertArrayEquals(new Status[] {Status.NEW, Status.READY}, raw.readEnumArray());
            Assert.assertArrayEquals(new Object[] {2L, "abc"}, raw.readObjectArray());
            assertEquals(List.of(14, 15), raw.readCollection(ArrayList::new));
            assertEquals(Map.of(16, "value"), raw.readMap(HashMap::new));
            assertEquals("end", raw.readString());

            verified = true;
        }
    }
}

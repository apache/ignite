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

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import com.fasterxml.jackson.annotation.JsonAutoDetect.Visibility;
import com.fasterxml.jackson.annotation.PropertyAccessor;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.ignite.internal.pagemem.wal.record.CdcDataRecord;
import org.apache.ignite.internal.pagemem.wal.record.DataEntry;
import org.apache.ignite.internal.pagemem.wal.record.DataRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.pagemem.wal.record.delta.MetaPageInitRootInlineFlagsCreatedVersionRecord;
import org.apache.ignite.internal.pagemem.wal.record.delta.PartitionMetaStateRecord;
import org.apache.ignite.internal.processors.cache.CacheObjectContext;
import org.apache.ignite.internal.processors.cache.CacheObjectImpl;
import org.apache.ignite.internal.processors.cache.GridCacheOperation;
import org.apache.ignite.internal.processors.cache.GridCacheUtils;
import org.apache.ignite.internal.processors.cache.KeyCacheObjectImpl;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState;
import org.apache.ignite.internal.processors.cache.persistence.file.RandomAccessFileIO;
import org.apache.ignite.internal.processors.cache.persistence.wal.ByteBufferExpander;
import org.apache.ignite.internal.processors.cache.persistence.wal.FileWriteAheadLogManager;
import org.apache.ignite.internal.processors.cache.persistence.wal.SegmentEofException;
import org.apache.ignite.internal.processors.cache.persistence.wal.WALPointer;
import org.apache.ignite.internal.processors.cache.persistence.wal.io.SegmentIO;
import org.apache.ignite.internal.processors.cache.persistence.wal.io.SimpleFileInput;
import org.apache.ignite.internal.processors.cache.persistence.wal.io.SimpleSegmentFileInputFactory;
import org.apache.ignite.internal.processors.cache.persistence.wal.serializer.RecordSerializer;
import org.apache.ignite.internal.processors.cache.persistence.wal.serializer.RecordSerializerFactory;
import org.apache.ignite.internal.processors.cache.persistence.wal.serializer.RecordSerializerFactoryImpl;
import org.apache.ignite.internal.processors.cache.persistence.wal.serializer.RecordV1Serializer;
import org.apache.ignite.internal.processors.cache.persistence.wal.serializer.SegmentHeader;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.util.typedef.X;
import org.apache.ignite.marshaller.Marshallers;
import org.apache.ignite.testframework.wal.record.RecordUtils;
import org.junit.Assert;
import org.junit.Test;

/** A newer build must decode records written by the previous WAL serializer outside rolling upgrade. */
public class WalRecordCompatibilityTest extends AbstractWireCompatibilityTest {
    /** Read payload fields directly, without using the WAL serializer to calculate expected values. */
    private static final ObjectMapper FIELDS = new ObjectMapper().setVisibility(PropertyAccessor.ALL, Visibility.NONE)
        .setVisibility(PropertyAccessor.FIELD, Visibility.ANY);

    /** Use the same cache ID and object marshalling configuration in each JVM. */
    private static final String CACHE = "wal-compatibility";

    /** Read each supported source record, including its pointer and CRC, with the target serializer. */
    @Test
    public void testReadOldRecords() throws Exception {
        transfer(false, false, WalRecordCompatibilityTest::records);
    }

    /** @return Number of record types written by the source build. */
    private static int records(RollingUpgradeNode ctx, Path dir, boolean write) throws Exception {
        ctx.node().createCache(CACHE);

        Path file = dir.resolve("records");
        Path values = dir.resolve("fields.json");
        int v = write ? RecordSerializerFactory.LATEST_SERIALIZER_VERSION : header(dir, false).getSerializerVersion();
        RecordSerializer ser = new RecordSerializerFactoryImpl(ctx.node().context().cache().context()).createSerializer(v);
        List<String> errors = new ArrayList<>();
        Map<Integer, byte[]> records = new LinkedHashMap<>();

        if (write) {
            Map<Integer, JsonNode> expected = new TreeMap<>();

            for (boolean compacted : List.of(false, true)) {
                ByteBuffer buf = ByteBuffer.allocate(RecordV1Serializer.HEADER_RECORD_SIZE).order(ByteOrder.nativeOrder());

                FileWriteAheadLogManager.prepareSerializerVersionBuffer(1, v, compacted, buf);
                Files.write(dir.resolve("header-" + compacted), buf.array());
            }

            for (RecordType type : RecordType.values()) {
                try {
                    // Segment headers have a fixed V1 format. DATA_RECORD is read-only in V2.
                    if (type == RecordType.HEADER_RECORD || type == RecordType.DATA_RECORD)
                        continue;

                    WALRecord rec = switch (type) {
                        case BTREE_META_PAGE_INIT_ROOT_V3 -> new MetaPageInitRootInlineFlagsCreatedVersionRecord(1, 2, 3, 4);
                        // The writer always stores zero for the deprecated update counter.
                        case PART_META_UPDATE_STATE -> new PartitionMetaStateRecord(1, 2, GridDhtPartitionState.OWNING, 0);
                        case CDC_MANAGER_RECORD -> RecordUtils.buildCdcManagerRecord();
                        case CDC_DATA_RECORD, DATA_RECORD_V2 -> dataRecord(type);
                        default -> RecordUtils.buildWalRecord(type);
                    };

                    assertNotNull(type.name(), rec);

                    if (type != RecordType.SWITCH_SEGMENT_RECORD && !RecordUtils.isIncludeIntoLog(rec)) {
                        X.println("[Compatibility] No standalone WAL fixture: " + type);

                        continue;
                    }

                    assertEquals(type, rec.type());

                    if (!(rec instanceof DataRecord))
                        expected.put(type.index(), payload(rec));

                    records.put(type.index(), encode(ser, rec));
                }
                catch (Exception | AssertionError e) {
                    errors.add(type + ": " + e);
                }
            }

            Files.write(file, Marshallers.jdk().marshal(records));
            JSON.writeValue(values.toFile(), expected);
        }
        else {
            JsonNode expected = JSON.readTree(values.toFile());

            assertEquals(v, header(dir, true).getSerializerVersion());
            records = Marshallers.jdk().unmarshal(Files.readAllBytes(file), null);

            for (Map.Entry<Integer, byte[]> entry : records.entrySet()) {
                RecordType type = RecordType.fromIndex(entry.getKey());
                byte[] bytes = entry.getValue();
                Path segment = Files.write(dir.resolve("segment"), bytes);

                try (RandomAccessFileIO io = new RandomAccessFileIO(segment.toFile(), StandardOpenOption.READ);
                     ByteBufferExpander buf = new ByteBufferExpander(bytes.length, ByteOrder.nativeOrder())) {
                    SimpleFileInput in = new SimpleFileInput(io, buf);
                    WALPointer ptr = new WALPointer(1, 0, bytes.length);

                    // SWITCH_SEGMENT_RECORD has no payload or CRC and is signalled as EOF by the reader.
                    if (type == RecordType.SWITCH_SEGMENT_RECORD) {
                        assertEquals(1, bytes.length);
                        assertEquals(type.index() + 1, Byte.toUnsignedInt(bytes[0]));
                        Assert.assertThrows(SegmentEofException.class, () -> ser.readRecord(in, ptr));

                        continue;
                    }

                    WALRecord rec = ser.readRecord(in, ptr);

                    assertEquals(ptr, rec.position());
                    assertEquals(bytes.length, rec.position().length());

                    if (type == RecordType.CDC_DATA_RECORD || type == RecordType.DATA_RECORD_V2)
                        rec = checkData(ctx, type, (DataRecord)rec);
                    else
                        assertEquals(type.name(), expected.get(entry.getKey().toString()), payload(rec));

                    assertEquals(type, rec.type());
                    assertEquals(bytes.length, in.position());
                    Assert.assertArrayEquals(bytes, encode(ser, rec));
                }
                catch (Exception | AssertionError e) {
                    errors.add(type + ": " + e);
                }
            }
        }

        verify(errors, records.size() + 1);

        return records.size() + 1;
    }

    /** WALRecord itself holds the physical position and in-memory links, not the record payload. */
    private static JsonNode payload(WALRecord rec) throws Exception {
        Map<String, Object> fields = new TreeMap<>();

        for (Class<?> cls = rec.getClass(); cls != WALRecord.class; cls = cls.getSuperclass()) {
            for (Field fld : cls.getDeclaredFields()) {
                if (Modifier.isStatic(fld.getModifiers()) || Modifier.isTransient(fld.getModifiers()) || fld.isSynthetic())
                    continue;

                fld.setAccessible(true);
                fields.put(cls.getSimpleName() + '.' + fld.getName(), fld.get(rec));
            }
        }

        return FIELDS.readTree(FIELDS.writeValueAsBytes(fields));
    }

    /** Determine the source serializer version from the segment header exactly as the WAL reader does. */
    private static SegmentHeader header(Path dir, boolean compacted) throws Exception {
        Path file = dir.resolve("header-" + compacted);

        try (SegmentIO io = new SegmentIO(1, new RandomAccessFileIO(file.toFile(), StandardOpenOption.READ))) {
            SegmentHeader hdr = RecordV1Serializer.readSegmentHeader(io, new SimpleSegmentFileInputFactory());

            assertEquals(compacted, hdr.isCompacted());

            return hdr;
        }
    }

    /** The default core fixture has no entries and always writes DATA_RECORD_V2, even for CDC. */
    private static DataRecord dataRecord(RecordType type) {
        int cacheId = GridCacheUtils.cacheId(CACHE);
        GridCacheVersion near = new GridCacheVersion(2, 3L, 4, 0);
        GridCacheVersion ver = new GridCacheVersion(5, 6L, 7, 0);
        DataEntry update = new DataEntry(cacheId, new KeyCacheObjectImpl(11, null, 11), new CacheObjectImpl("value", null),
            GridCacheOperation.UPDATE, near, ver, 123456789L, 11, 42, DataEntry.PRIMARY_FLAG);
        DataEntry delete = new DataEntry(cacheId, new KeyCacheObjectImpl(12, null, 12), null,
            GridCacheOperation.DELETE, null, ver, 0, 12, 43, DataEntry.EMPTY_FLAGS);
        DataRecord rec = type == RecordType.CDC_DATA_RECORD ? new CdcDataRecord(update) : new DataRecord(List.of(update, delete));

        rec.timestamp(123456L);

        return rec;
    }

    /** Compare logical values before re-encoding. A symmetric reader/writer bug can preserve identical bytes. */
    private static DataRecord checkData(RollingUpgradeNode ctx, RecordType type, DataRecord actual) throws Exception {
        DataRecord expected = dataRecord(type);
        CacheObjectContext coCtx = ctx.node().cachex(CACHE).context().cacheObjectContext();

        assertEquals(expected.timestamp(), actual.timestamp());
        assertEquals(expected.entryCount(), actual.entryCount());

        for (int i = 0; i < expected.entryCount(); i++) {
            DataEntry exp = expected.get(i);
            DataEntry entry = actual.get(i);

            entry.key().unmarshal(coCtx, null);

            assertEquals(exp.cacheId(), entry.cacheId());
            assertEquals(exp.key().<Integer>value(coCtx, false), entry.key().<Integer>value(coCtx, false));
            assertEquals(exp.op(), entry.op());
            assertEquals(exp.nearXidVersion(), entry.nearXidVersion());
            assertEquals(exp.writeVersion(), entry.writeVersion());
            assertEquals(exp.expireTime(), entry.expireTime());
            assertEquals(exp.partitionId(), entry.partitionId());
            assertEquals(exp.partitionCounter(), entry.partitionCounter());
            assertEquals(exp.flags(), entry.flags());

            if (exp.value() == null)
                assertNull(entry.value());
            else
                assertEquals(exp.value().<String>value(coCtx, false), entry.value().value(coCtx, false));
        }

        // V2 reads both kinds as DataRecord. Restore only the wire discriminator, retaining the decoded data.
        if (type != RecordType.CDC_DATA_RECORD)
            return actual;

        CdcDataRecord cdc = new CdcDataRecord(actual.get(0));

        cdc.timestamp(actual.timestamp());

        return cdc;
    }

    /** Keep the physical position identical so the complete serialized records can be compared. */
    private static byte[] encode(RecordSerializer ser, WALRecord rec) throws Exception {
        int size = ser.size(rec);
        ByteBuffer buf = ByteBuffer.allocate(size).order(ByteOrder.nativeOrder());

        rec.size(size);
        rec.position(new WALPointer(1, 0, size));
        ser.writeRecord(rec, buf);
        assertEquals(size, buf.position());

        return buf.array();
    }
}

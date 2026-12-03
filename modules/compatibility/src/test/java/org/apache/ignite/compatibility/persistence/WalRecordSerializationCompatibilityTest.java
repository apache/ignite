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

import java.io.File;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.RandomAccessFile;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.stream.Stream;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.encryption.AbstractEncryptionTest;
import org.apache.ignite.internal.pagemem.wal.WALIterator;
import org.apache.ignite.internal.pagemem.wal.record.DataEntry;
import org.apache.ignite.internal.pagemem.wal.record.DataRecord;
import org.apache.ignite.internal.pagemem.wal.record.UnwrapDataEntry;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.pagemem.wal.record.delta.PartitionMetaStateRecord;
import org.apache.ignite.internal.processors.cache.CacheObject;
import org.apache.ignite.internal.processors.cache.CacheObjectContext;
import org.apache.ignite.internal.processors.cache.CacheObjectImpl;
import org.apache.ignite.internal.processors.cache.GridCacheOperation;
import org.apache.ignite.internal.processors.cache.GridCacheSharedContext;
import org.apache.ignite.internal.processors.cache.KeyCacheObject;
import org.apache.ignite.internal.processors.cache.KeyCacheObjectImpl;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState;
import org.apache.ignite.internal.processors.cache.persistence.file.FileIO;
import org.apache.ignite.internal.processors.cache.persistence.wal.ByteBufferExpander;
import org.apache.ignite.internal.processors.cache.persistence.wal.SegmentEofException;
import org.apache.ignite.internal.processors.cache.persistence.wal.WALPointer;
import org.apache.ignite.internal.processors.cache.persistence.wal.io.SimpleFileInput;
import org.apache.ignite.internal.processors.cache.persistence.wal.reader.IgniteWalIteratorFactory;
import org.apache.ignite.internal.processors.cache.persistence.wal.reader.IgniteWalIteratorFactory.IteratorParametersBuilder;
import org.apache.ignite.internal.processors.cache.persistence.wal.serializer.RecordSerializer;
import org.apache.ignite.internal.processors.cache.persistence.wal.serializer.RecordSerializerFactoryImpl;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.processors.cacheobject.IgniteCacheObjectProcessor;
import org.apache.ignite.internal.util.GridUnsafe;
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteBiTuple;
import org.apache.ignite.lang.IgniteInClosure;
import org.apache.ignite.spi.encryption.keystore.KeystoreEncryptionSpi;
import org.apache.ignite.testframework.GridTestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.apache.ignite.compatibility.IgniteReleasedVersion.VER_2_18_0;
import static org.apache.ignite.compatibility.IgniteReleasedVersion.since;
import static org.junit.Assert.assertArrayEquals;

/**
 * Checks that WAL records written by a released version (X) are read by the current code (Y) with the same fields.
 * <p>
 * A node of X writes a sample of every {@link RecordType} it can write (see {@link WalSampleRecordsFactory}), reads it
 * back and exports the values of the fields. Y reads the same bytes and must get the same values, however Y writes such
 * records itself. A type without a sample needs a reason in {@link #NO_SAMPLE}.
 * <p>
 * {@link PersistenceBasicCompatibilityTest} starts Y on a storage of X as well, but checks only the final cache state.
 */
@RunWith(Parameterized.class)
public class WalRecordSerializationCompatibilityTest extends IgnitePersistenceCompatibilityAbstractTest {
    /** Name of the test cache. */
    private static final String CACHE_NAME = "wal-record-compatibility-cache";

    /** Consistent id, a folder name as it is: by it Y finds the storage of X. */
    private static final String CONSISTENT_ID = "walRecordCompatibilityNode";

    /** Key of the cache entry. */
    private static final Integer KEY = 1;

    /** Value of the cache entry. */
    private static final String VAL = "wal-record-compatibility-value";

    /** Type of the record logged into the WAL of X. */
    private static final RecordType SEGMENT_REC_TYPE = RecordType.TX_RECORD;

    /** Abandoned records: they are written, but their constructor throws, so the reader fails on them. */
    private static final Set<String> ABANDONED = Set.of("BTREE_FORWARD_PAGE_SPLIT", "BTREE_PAGE_INNER_REPLACE", "BTREE_PAGE_MERGE");

    /** Record types without a sample by the reason. A type that has both a sample and a reason fails the test too. */
    private static final Map<String, Set<String>> NO_SAMPLE = Map.of(
        "abandoned: the reader fails on it by design", ABANDONED,
        "placeholder or removed: there is no code to read it", Set.of(
            "RESERVED", "RESERVED_IDX2", "CONSISTENT_CUT", "OUT_OF_ORDER_UPDATE", "ENCRYPTED_OUT_OF_ORDER_UPDATE",
            "PARTITION_META_PAGE_DELTA_RECORD_V4", "DATA_PAGE_FRAGMENTED_UPDATE_RECORD", "MVCC_DATA_RECORD", "MVCC_TX_RECORD",
            "MVCC_DATA_PAGE_MARK_UPDATED_RECORD", "MVCC_DATA_PAGE_TX_STATE_HINT_UPDATED_RECORD",
            "MVCC_DATA_PAGE_NEW_TX_STATE_HINT_UPDATED_RECORD"),
        "legacy format: it is read, but no release since 2.13 writes it", Set.of(
            "DATA_RECORD", "MASTER_KEY_CHANGE_RECORD", "ENCRYPTED_RECORD", "ENCRYPTED_DATA_RECORD", "ENCRYPTED_DATA_RECORD_V2"),
        "written instead of the records of an encrypted cache: see testEncryptedRecordsFromPreviousVersionAreReadable", Set.of(
            "ENCRYPTED_RECORD_V2", "ENCRYPTED_DATA_RECORD_V3")
    );

    /** Fields renamed since X with no change of the format: "RECORD_TYPE.old path" to the new path. */
    private static final Map<String, String> RENAMED_FIELDS = Map.of();

    /** Files a node of X exports its results to. */
    @Rule public final TemporaryFolder tmp = new TemporaryFolder();

    /** Version X. */
    @Parameterized.Parameter
    public String oldVer;

    /** @return Versions X. */
    @Parameterized.Parameters(name = "oldVer={0}")
    public static Collection<String> versions() {
        return since(VER_2_18_0);
    }

    /** @throws Exception If failed. */
    @Test
    public void testWalRecordsFromPreviousVersionAreReadable() throws Exception {
        String exportPath = tmp.newFile().getAbsolutePath();

        startGrid(1, oldVer, cfg -> {}, ign -> export(ign, exportPath, () -> writeSampleRecords(ign)));

        stopAllGrids();

        verifyRecords(imported(exportPath, WalRecordsExport.class), sampleWriter(startGrid(0)));
    }

    /** The standard WAL reader of Y reads a record from a segment written by X. */
    @Test
    public void testWalSegmentFromPreviousVersionIsReadable() throws Exception {
        String exportPath = tmp.newFile().getAbsolutePath();

        startGrid(1, oldVer, cfg -> persistence(cfg), ign -> export(ign, exportPath, () -> logSegmentRecord(ign)));

        stopAllGrids();

        LoggedRecord logged = imported(exportPath, LoggedRecord.class);

        assertSameFields(SEGMENT_REC_TYPE, logged.fields(), WalSampleRecordsFactory.fieldValues(logged.find(readWal(null)).get2()));
    }

    /** Records of an encrypted cache have two formats of their own: Y reads them on the storage of X with the same master key. */
    @Test
    public void testEncryptedRecordsFromPreviousVersionAreReadable() throws Exception {
        String exportPath = tmp.newFile().getAbsolutePath();
        String keyStorePath = AbstractEncryptionTest.KEYSTORE_PATH;

        IgniteInClosure<IgniteConfiguration> cfgClo = cfg -> {
            KeystoreEncryptionSpi encSpi = new KeystoreEncryptionSpi();

            encSpi.setKeyStorePath(keyStorePath);
            encSpi.setKeyStorePassword(AbstractEncryptionTest.KEYSTORE_PASSWORD.toCharArray());

            persistence(cfg);

            cfg.setEncryptionSpi(encSpi);
        };

        startGrid(1, oldVer, cfgClo, ign -> export(ign, exportPath, () -> logEncryptedRecords(ign)));

        stopAllGrids();

        LoggedRecord logged = imported(exportPath, LoggedRecord.class);

        IgniteConfiguration cfg = getConfiguration(getTestIgniteInstanceName(0));

        cfgClo.apply(cfg);

        IgniteEx ignite = startGrid(cfg);

        ignite.cluster().state(ClusterState.ACTIVE);

        assertEquals(VAL, ignite.cache(CACHE_NAME).get(KEY));

        // The reader takes the keys of the cache from the node.
        List<IgniteBiTuple<WALPointer, WALRecord>> wal = readWal(ignite.context().cache().context());

        IgniteBiTuple<WALPointer, WALRecord> state = logged.find(wal);

        assertEquals(RecordType.ENCRYPTED_RECORD_V2, typeInFile(state.get1()));
        assertSameFields(state.get2().type(), logged.fields(), WalSampleRecordsFactory.fieldValues(state.get2()));

        int found = 0;

        for (IgniteBiTuple<WALPointer, WALRecord> rec : wal) {
            if (!(rec.get2() instanceof DataRecord dataRec))
                continue;

            for (int i = 0; i < dataRec.entryCount(); i++) {
                if (dataRec.get(i).cacheId() == CU.cacheId(CACHE_NAME)) {
                    UnwrapDataEntry entry = (UnwrapDataEntry)dataRec.get(i);

                    assertEquals(RecordType.ENCRYPTED_DATA_RECORD_V3, typeInFile(rec.get1()));
                    assertEquals(KEY, entry.unwrappedKey());
                    assertEquals(VAL, entry.unwrappedValue());
                    // The flags are what this format has more than the previous one.
                    assertEquals(DataEntry.PRIMARY_FLAG, entry.flags());

                    found++;
                }
            }
        }

        assertEquals("Data records of the encrypted cache in the WAL", 1, found);
    }

    /** Each record type of Y has a sample that is written and read back, or a reason not to have it. */
    @Test
    public void testAllRecordTypesAreCovered() throws Exception {
        SampleWriter writer = sampleWriter(startGrid(0));

        Map<String, String> errors = new TreeMap<>();

        for (RecordType type : RecordType.values()) {
            try {
                byte[] written = writer.write(type);

                boolean hasReason = NO_SAMPLE.values().stream().anyMatch(types -> types.contains(type.name()));

                if (written == null && !hasReason)
                    fail("Neither a sample nor a reason not to have it, see NO_SAMPLE");

                if (written != null && hasReason)
                    fail("There is a sample, the reason in NO_SAMPLE is out of date");

                if (written != null)
                    checkRead(type, written, writer);
            }
            catch (Throwable e) {
                log.error("Failed to check a WAL record type [type=" + type + ']', e);

                errors.put(type.name(), e.toString());
            }
        }

        assertTrue("WAL record types are not covered: " + errors, errors.isEmpty());
    }

    /** Checks that Y reads the records of X with the same values of the fields. */
    private void verifyRecords(WalRecordsExport export, SampleWriter writer) {
        String ver = export.ver();

        assertTrue("Failed to write WAL records [version=" + ver + ", errors=" + export.errors() + ']', export.errors().isEmpty());

        Map<String, String> errors = new TreeMap<>();

        for (Map.Entry<Integer, byte[]> e : export.records().entrySet()) {
            RecordType type = RecordType.fromIndex(e.getKey());

            try {
                assertNotNull("Unknown type of a WAL record", type);

                assertSameFields(type, export.fields().get(e.getKey()), writer.readFields(type, e.getValue()));
            }
            catch (Throwable err) {
                log.error("Failed to check a WAL record [type=" + type + ", idx=" + e.getKey() + ", version=" + ver + ']', err);

                errors.put(type == null ? "index " + e.getKey() : type.name(), err.toString());
            }
        }

        log.info("WAL records of the previous version are read [version=" + ver + ", types=" + export.records().size() + ']');

        // Records keep the number of a state, so each number must mean the same state: only new ones may be added.
        List<String> states = partitionStates();

        if (!export.partStates().equals(states.subList(0, Math.min(export.partStates().size(), states.size()))))
            errors.put("partition states by number", "[expected=" + export.partStates() + ", actual=" + states + ']');

        assertTrue("WAL records are incompatible with the current code [version=" + ver + ", errors=" + errors + ']', errors.isEmpty());
    }

    /** Fails if a field that X has read is absent now or has another value. */
    private static void assertSameFields(RecordType type, Map<String, String> expected, Map<String, String> actual) {
        List<String> diff = new ArrayList<>();

        Map<String, String> added = new TreeMap<>(actual);

        expected.forEach((path, val) -> {
            String curPath = RENAMED_FIELDS.getOrDefault(type + "." + path, path);

            if (!val.equals(added.remove(curPath)))
                diff.add(path + " [expected=" + val + ", actual=" + actual.getOrDefault(curPath, "no such field") + ']');
        });

        if (!diff.isEmpty())
            fail("Fields of the WAL record differ: " + diff + ", fields of the current version only: " + added);
    }

    /** Checks that Y reads the record and writes it back into the same bytes. */
    private void checkRead(RecordType type, byte[] written, SampleWriter writer) throws Exception {
        RecordSerializer ser = writer.serializer(type);

        // The mark of the segment end: the reader stops on it.
        if (type == RecordType.SWITCH_SEGMENT_RECORD) {
            GridTestUtils.assertThrows(log, () -> readRecord(written, ser), SegmentEofException.class, null);

            return;
        }

        // The reader returns CdcDataRecord as DataRecord.
        byte[] expRead = type == RecordType.CDC_DATA_RECORD ? writer.write(RecordType.DATA_RECORD_V2) : written;

        assertArrayEquals("WAL record differs after read by the current code", expRead, serializeRecord(ser, readRecord(written, ser)));
    }

    /** @return Names of the partition states by their numbers. */
    private static List<String> partitionStates() {
        return Stream.of(GridDhtPartitionState.values()).map(Enum::name).toList();
    }

    /** Makes the node persistent. */
    private static void persistence(IgniteConfiguration cfg) {
        cfg.setConsistentId(CONSISTENT_ID);
        cfg.setDataStorageConfiguration(new DataStorageConfiguration()
            .setDefaultDataRegionConfiguration(new DataRegionConfiguration().setPersistenceEnabled(true)));
    }

    /** @return WAL of the persistent node as the standard reader of Y reads it; {@code cctx} gives the keys of encrypted caches. */
    private List<IgniteBiTuple<WALPointer, WALRecord>> readWal(@Nullable GridCacheSharedContext<?, ?> cctx) throws IgniteCheckedException {
        List<IgniteBiTuple<WALPointer, WALRecord>> res = new ArrayList<>();

        IteratorParametersBuilder params = new IteratorParametersBuilder().sharedContext(cctx)
            .filesOrDirs(nodeFileTree(CONSISTENT_ID).wal());

        try (WALIterator it = new IgniteWalIteratorFactory(log).iterator(params)) {
            it.forEachRemaining(res::add);
        }

        return res;
    }

    /** @return Type of the record as the segment file keeps it: a record of an encrypted cache has another one there. */
    private RecordType typeInFile(WALPointer ptr) throws IOException {
        try (RandomAccessFile file = new RandomAccessFile(nodeFileTree(CONSISTENT_ID).walSegment(ptr.index()), "r")) {
            file.seek(ptr.fileOffset());

            return RecordType.fromIndex(file.read() - 1);
        }
    }

    /** @return Writer of the sample records of the node; a cache of the node makes the entry of the data records. */
    private static SampleWriter sampleWriter(IgniteEx ignite) throws Exception {
        ignite.getOrCreateCache(CACHE_NAME);

        int cacheId = CU.cacheId(CACHE_NAME);

        GridCacheSharedContext<?, ?> cctx = ignite.context().cache().context();

        CacheObjectContext coCtx = cctx.cacheContext(cacheId).cacheObjectContext();

        IgniteCacheObjectProcessor co = ignite.context().cacheObjects();

        KeyCacheObject key = new KeyCacheObjectImpl(KEY, co.toCacheObject(coCtx, KEY, false).valueBytes(coCtx), 1);

        CacheObject val = new CacheObjectImpl(VAL, co.toCacheObject(coCtx, VAL, false).valueBytes(coCtx));

        DataEntry entry = new DataEntry(cacheId, key, val, GridCacheOperation.UPDATE, new GridCacheVersion(2, 3L, 4, 5),
            new GridCacheVersion(6, 7L, 8, 9), Long.MAX_VALUE, 1, 5, DataEntry.PRIMARY_FLAG);

        return new SampleWriter(WalSampleRecordsFactory.recordClasses(), entry, new RecordSerializerFactoryImpl(cctx));
    }

    /** @return Record as written to a WAL segment. */
    private static byte[] serializeRecord(RecordSerializer ser, WALRecord rec) throws IgniteCheckedException {
        int size = ser.size(rec);

        rec.size(size);
        rec.position(new WALPointer(0, 0, size));

        ByteBuffer buf = ByteBuffer.allocate(size).order(GridUnsafe.NATIVE_BYTE_ORDER);

        ser.writeRecord(rec, buf);

        assert buf.position() == size : "Serialized size mismatch [expected=" + size + ", actual=" + buf.position() + ']';

        return buf.array();
    }

    /** @return Record read from its written form. */
    private static WALRecord readRecord(byte[] written, RecordSerializer ser) throws Exception {
        File file = File.createTempFile("wal-record-compat-", ".wal");

        try {
            Files.write(file.toPath(), written);

            try (
                FileIO io = new DataStorageConfiguration().getFileIOFactory().create(file, StandardOpenOption.READ);
                ByteBufferExpander buf = new ByteBufferExpander(4 * 1024, GridUnsafe.NATIVE_BYTE_ORDER)
            ) {
                return ser.readRecord(new SimpleFileInput(io, buf), new WALPointer(0, 0, 0));
            }
        }
        finally {
            U.delete(file);
        }
    }

    /** Exports what the action on a node of X returns, or its failure: a failed closure tells the test no reason. */
    private static void export(Ignite ignite, String filePath, Callable<Object> act) {
        Object res;

        try {
            res = act.call();
        }
        catch (Throwable e) {
            ignite.log().error("Failed to prepare WAL records for the test", e);

            res = e.toString();
        }

        try (ObjectOutputStream out = new ObjectOutputStream(Files.newOutputStream(Paths.get(filePath)))) {
            out.writeObject(res);
        }
        catch (IOException e) {
            throw new IgniteException("Failed to export to the test: " + filePath, e);
        }
    }

    /** @return What a node of X has exported; the failure of that node fails the test. */
    private static <T> T imported(String filePath, Class<T> cls) throws Exception {
        try (ObjectInputStream in = new ObjectInputStream(Files.newInputStream(Paths.get(filePath)))) {
            Object res = in.readObject();

            assertTrue("Node of the previous version has failed: " + res, cls.isInstance(res));

            return cls.cast(res);
        }
    }

    /** @return The record as it is logged into the WAL of the node. */
    private static LoggedRecord logRecord(GridCacheSharedContext<?, ?> cctx, WALRecord rec, Map<String, String> fields) throws Exception {
        WALPointer ptr = cctx.wal().log(rec);

        cctx.wal().flush(ptr, true);

        return new LoggedRecord(ptr.index(), ptr.fileOffset(), fields);
    }

    /** @return Sample record logged into the WAL of the node, with the fields the node reads from such a record. */
    private static LoggedRecord logSegmentRecord(Ignite ignite) throws Exception {
        IgniteEx igniteEx = (IgniteEx)ignite;

        ignite.cluster().state(ClusterState.ACTIVE);

        SampleWriter writer = sampleWriter(igniteEx);

        return logRecord(igniteEx.context().cache().context(), writer.sample(SEGMENT_REC_TYPE),
            writer.readFields(SEGMENT_REC_TYPE, writer.write(SEGMENT_REC_TYPE)));
    }

    /** @return State record logged for the partition of an entry that is put into an encrypted cache. */
    private static LoggedRecord logEncryptedRecords(Ignite ignite) throws Exception {
        ignite.cluster().state(ClusterState.ACTIVE);

        ignite.getOrCreateCache(new CacheConfiguration<Integer, String>(CACHE_NAME).setEncryptionEnabled(true)).put(KEY, VAL);

        GridCacheSharedContext<?, ?> cctx = ((IgniteEx)ignite).context().cache().context();

        WALRecord rec = new PartitionMetaStateRecord(CU.cacheId(CACHE_NAME), ignite.affinity(CACHE_NAME).partition(KEY),
            GridDhtPartitionState.OWNING, 0);

        LoggedRecord res = logRecord(cctx, rec, WalSampleRecordsFactory.fieldValues(rec));

        // The node gets killed: after a checkpoint the current version starts with no need to apply the WAL.
        cctx.database().waitForCheckpoint("WAL compatibility test");

        return res;
    }

    /** @return Sample records of all types the node writes, with the fields it reads back from them. */
    private static WalRecordsExport writeSampleRecords(Ignite ignite) throws Exception {
        SampleWriter writer = sampleWriter((IgniteEx)ignite);

        Map<Integer, byte[]> records = new TreeMap<>();
        Map<Integer, Map<String, String>> fields = new TreeMap<>();
        Map<String, String> errors = new TreeMap<>();

        for (RecordType type : RecordType.values()) {
            try {
                byte[] written = writer.write(type);

                if (written != null) {
                    fields.put(type.index(), writer.readFields(type, written));
                    records.put(type.index(), written);
                }
            }
            catch (Throwable e) {
                ignite.log().error("Failed to write and read a sample WAL record [type=" + type + ']', e);

                errors.put(type.name(), e.toString());
            }
        }

        return new WalRecordsExport(ignite.cluster().localNode().version().toString(), records, fields, partitionStates(), errors);
    }

    /** Export of a node of X: written records and the fields read from them by type index, partition states, failures by type. */
    public record WalRecordsExport(
        String ver,
        Map<Integer, byte[]> records,
        Map<Integer, Map<String, String>> fields,
        List<String> partStates,
        Map<String, String> errors
    ) implements Serializable {}

    /** Position of a record logged into the WAL of X, with the values of the fields of the record. */
    private record LoggedRecord(long idx, int off, Map<String, String> fields) implements Serializable {
        /** @return The record with its position among the records read from the WAL. */
        IgniteBiTuple<WALPointer, WALRecord> find(List<IgniteBiTuple<WALPointer, WALRecord>> wal) {
            for (IgniteBiTuple<WALPointer, WALRecord> rec : wal) {
                if (rec.get1().index() == idx && rec.get1().fileOffset() == off)
                    return rec;
            }

            throw new AssertionError("WAL record is not found [idx=" + idx + ", off=" + off + ", records=" + wal.size() + ']');
        }
    }

    /** Writes and reads sample records with the serializers of a node. */
    private record SampleWriter(Map<RecordType, Class<?>> clsByType, DataEntry entry, RecordSerializerFactoryImpl serFactory) {
        /** @return Sample record, {@code null} if there is no class of such records. */
        @Nullable WALRecord sample(RecordType type) throws Exception {
            Class<?> cls = clsByType.get(type);

            return cls == null ? null : WalSampleRecordsFactory.buildSampleRecord(cls, entry);
        }

        /** @return Serializer: only the first version writes header records. */
        RecordSerializer serializer(RecordType type) throws IgniteCheckedException {
            return serFactory.createSerializer(type == RecordType.HEADER_RECORD ? 1 : 2);
        }

        /** @return Written sample, {@code null} if the node has no class of such records, or does not write or read them. */
        @Nullable byte[] write(RecordType type) throws Exception {
            WALRecord rec = ABANDONED.contains(type.name()) ? null : sample(type);

            if (rec == null)
                return null;

            try {
                return serializeRecord(serializer(type), rec);
            }
            catch (UnsupportedOperationException ignore) {
                return null;
            }
        }

        /** @return Values of the fields of the record the node reads; the mark of the segment end stops the reader instead. */
        Map<String, String> readFields(RecordType type, byte[] written) throws Exception {
            try {
                return WalSampleRecordsFactory.fieldValues(readRecord(written, serializer(type)));
            }
            catch (SegmentEofException e) {
                if (type != RecordType.SWITCH_SEGMENT_RECORD)
                    throw e;

                return Map.of("segment end", "true");
            }
        }
    }
}

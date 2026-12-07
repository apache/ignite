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
import org.apache.ignite.internal.pagemem.wal.record.TxRecord;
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
import org.apache.ignite.transactions.TransactionState;
import org.jetbrains.annotations.Nullable;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.apache.ignite.compatibility.IgniteReleasedVersion.VER_2_18_0;
import static org.apache.ignite.compatibility.IgniteReleasedVersion.since;

/**
 * Checks that WAL records written by a released version (X) are read by the current code (Y) with the same fields.
 * <p>
 * A node of X writes a sample of every {@link RecordType} it can write (see {@link WalSampleRecordsFactory}) with the
 * serializer version of its WAL, reads it back and exports the values of the fields. Y reads the same bytes with the same
 * serializer version and must get the same values, whatever Y writes itself. Each record class the current version writes
 * gets a sample, see {@link WalRecordTypesCoverageTest}.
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

    /** State of the transaction record that X logs into a segment. */
    private static final TransactionState TX_STATE = TransactionState.PREPARED;

    /** Time of the transaction record that X logs into a segment. */
    private static final long TX_TIME = 1_000L;

    /**
     * Record types that have a class, but no node writes them, so they have no sample. The constructor of these B+tree
     * records throws. The reader creates an encrypted record when it has no key to decrypt one. The old master key change
     * record is only read, into the class of the new one.
     */
    private static final Set<String> NOT_WRITTEN = Set.of(
        "BTREE_FORWARD_PAGE_SPLIT", "BTREE_PAGE_INNER_REPLACE", "BTREE_PAGE_MERGE", "ENCRYPTED_RECORD", "MASTER_KEY_CHANGE_RECORD");

    /** Fields renamed since X with no change of the format: "RECORD_TYPE.old path" to the new path. */
    private static final Map<String, String> RENAMED_FIELDS = Map.of();

    /** Types whose bytes the current reader reads into a record of another type with the same data: the type of X to the new one. */
    private static final Map<String, String> READ_AS = Map.of();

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
        WalRecordsExport export = fromOldNode(cfg -> persistence(cfg), ign -> writeSampleRecords(ign), WalRecordsExport.class);

        verifyRecords(export, sampleWriter(startGrid(0), export.serVer()));
    }

    /** The standard WAL reader of Y reads a record with known fields from a segment written by X. */
    @Test
    public void testWalSegmentFromPreviousVersionIsReadable() throws Exception {
        LoggedRecord logged = fromOldNode(cfg -> persistence(cfg), ign -> logSegmentRecord(ign), LoggedRecord.class);

        TxRecord rec = (TxRecord)checkLogged(logged, readWal(null));

        // A field that the readers of X and Y both lose passes the comparison of the readers.
        assertEquals("Transaction state", TX_STATE, rec.state());
        assertEquals("Transaction time", TX_TIME, rec.timestamp());
    }

    /**
     * Records of an encrypted cache have two formats of their own: Y reads them on the storage of X with the same master key.
     * Without the keys, the reader gets other fields: the records are encrypted in the segment.
     */
    @Test
    public void testEncryptedRecordsFromPreviousVersionAreReadable() throws Exception {
        String keyStorePath = AbstractEncryptionTest.KEYSTORE_PATH;

        IgniteInClosure<IgniteConfiguration> cfgClo = cfg -> {
            KeystoreEncryptionSpi encSpi = new KeystoreEncryptionSpi();

            encSpi.setKeyStorePath(keyStorePath);
            encSpi.setKeyStorePassword(AbstractEncryptionTest.KEYSTORE_PASSWORD.toCharArray());

            persistence(cfg);

            cfg.setEncryptionSpi(encSpi);
        };

        LoggedRecord[] logged = fromOldNode(cfgClo, ign -> logEncryptedRecords(ign), LoggedRecord[].class);

        IgniteConfiguration cfg = getConfiguration(getTestIgniteInstanceName(0));

        cfgClo.apply(cfg);

        IgniteEx ignite = startGrid(cfg);

        ignite.cluster().state(ClusterState.ACTIVE);

        assertEquals(VAL, ignite.cache(CACHE_NAME).get(KEY));

        List<IgniteBiTuple<WALPointer, WALRecord>> wal = readWal(ignite.context().cache().context());
        List<IgniteBiTuple<WALPointer, WALRecord>> walWithoutKeys = readWal(null);

        for (LoggedRecord rec : logged) {
            checkLogged(rec, wal);

            Map<String, String> fieldsWithoutKeys = WalSampleRecordsFactory.fieldValues(rec.find(walWithoutKeys).get2());

            assertFalse("Record is readable without the encryption keys", rec.fields().equals(fieldsWithoutKeys));
        }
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

        log.info("WAL records of the previous version are read [version=" + ver + ", serializerVersion=" + export.serVer() +
            ", types=" + export.records().size() + ']');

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
            String curVal = path.equals(WalSampleRecordsFactory.TYPE) ? READ_AS.getOrDefault(val, val) : val;

            if (!curVal.equals(added.remove(curPath)))
                diff.add(path + " [expected=" + curVal + ", actual=" + actual.getOrDefault(curPath, "no such field") + ']');
        });

        if (!diff.isEmpty())
            fail("Fields of the WAL record differ: " + diff + ", fields of the current version only: " + added);
    }

    /** @return Names of the partition states by their numbers. */
    private static List<String> partitionStates() {
        return Stream.of(GridDhtPartitionState.values()).map(Enum::name).toList();
    }

    /** Makes the node persistent. */
    static void persistence(IgniteConfiguration cfg) {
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

    /** @return Record that the standard WAL reader of Y returns for the record X has logged: it has the fields X reads. */
    private WALRecord checkLogged(LoggedRecord logged, List<IgniteBiTuple<WALPointer, WALRecord>> wal) throws Exception {
        WALRecord rec = logged.find(wal).get2();

        assertSameFields(rec.type(), logged.fields(), WalSampleRecordsFactory.fieldValues(rec));

        return rec;
    }

    /** @return Writer of the sample records of the node with the serializer version. */
    private static SampleWriter sampleWriter(IgniteEx ignite, int serVer) throws Exception {
        ignite.getOrCreateCache(CACHE_NAME);

        return new SampleWriter(WalSampleRecordsFactory.recordClasses(), dataEntry(ignite),
            new RecordSerializerFactoryImpl(ignite.context().cache().context()), serVer);
    }

    /** @return Entry of a data record: only a node can create the cache objects, with the test cache. */
    private static DataEntry dataEntry(IgniteEx ignite) throws IgniteCheckedException {
        int cacheId = CU.cacheId(CACHE_NAME);

        CacheObjectContext coCtx = ignite.context().cache().context().cacheContext(cacheId).cacheObjectContext();

        IgniteCacheObjectProcessor co = ignite.context().cacheObjects();

        KeyCacheObject key = new KeyCacheObjectImpl(KEY, co.toCacheObject(coCtx, KEY, false).valueBytes(coCtx), 1);

        CacheObject val = new CacheObjectImpl(VAL, co.toCacheObject(coCtx, VAL, false).valueBytes(coCtx));

        return new DataEntry(cacheId, key, val, GridCacheOperation.UPDATE, new GridCacheVersion(2, 3L, 4, 5),
            new GridCacheVersion(6, 7L, 8, 9), Long.MAX_VALUE, 1, 5, DataEntry.PRIMARY_FLAG);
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

    /** @return What the action returns on a node of X: the node is started with the configuration and is stopped after. */
    private <T> T fromOldNode(IgniteInClosure<IgniteConfiguration> cfgClo, OldNodeAction act, Class<T> cls) throws Exception {
        String exportPath = tmp.newFile().getAbsolutePath();

        startGrid(1, oldVer, cfgClo, ign -> export(ign, exportPath, act));

        stopAllGrids();

        try (ObjectInputStream in = new ObjectInputStream(Files.newInputStream(Paths.get(exportPath)))) {
            Object res = in.readObject();

            assertTrue("Node of the previous version has failed: " + res, cls.isInstance(res));

            return cls.cast(res);
        }
    }

    /** Exports what the action on a node of X returns, or its failure: a failed closure tells the test no reason. */
    private static void export(Ignite ignite, String filePath, OldNodeAction act) {
        Object res;

        try {
            res = act.run((IgniteEx)ignite);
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

    /** @return Position of the record logged into the WAL of the node, with the fields the node reads: the format may drop some. */
    private static LoggedRecord logRecord(IgniteEx ignite, WALRecord rec) throws Exception {
        GridCacheSharedContext<?, ?> cctx = ignite.context().cache().context();

        WALPointer ptr = cctx.wal().log(rec);

        cctx.wal().flush(ptr, true);

        return new LoggedRecord(ptr.index(), ptr.fileOffset(), WalSampleRecordsFactory.fieldValues(cctx.wal().read(ptr)));
    }

    /** @return Transaction record that is logged into the WAL of the node. */
    private static LoggedRecord logSegmentRecord(IgniteEx ignite) throws Exception {
        ignite.cluster().state(ClusterState.ACTIVE);

        return logRecord(ignite, new TxRecord(TX_STATE, new GridCacheVersion(2, 3L, 4, 5),
            new GridCacheVersion(6, 7L, 8, 9), Map.of((short)1, List.of((short)2, (short)3)), TX_TIME));
    }

    /** @return Records that are logged for an encrypted cache: the state of a partition and an update of an entry. */
    private static LoggedRecord[] logEncryptedRecords(IgniteEx ignite) throws Exception {
        ignite.cluster().state(ClusterState.ACTIVE);

        ignite.getOrCreateCache(new CacheConfiguration<Integer, String>(CACHE_NAME).setEncryptionEnabled(true)).put(KEY, VAL);

        LoggedRecord[] res = {
            logRecord(ignite, new PartitionMetaStateRecord(CU.cacheId(CACHE_NAME), ignite.affinity(CACHE_NAME).partition(KEY),
                GridDhtPartitionState.OWNING, 0)),
            logRecord(ignite, new DataRecord(dataEntry(ignite), 1_000L))
        };

        // The node gets killed: after a checkpoint the current version starts with no need to apply the WAL.
        ignite.context().cache().context().database().waitForCheckpoint("WAL compatibility test");

        return res;
    }

    /** @return Sample records of all types the persistent node writes, with the fields it reads back from them. */
    static WalRecordsExport writeSampleRecords(IgniteEx ignite) throws Exception {
        ignite.cluster().state(ClusterState.ACTIVE);

        int serVer = ignite.context().cache().context().wal().serializerVersion();

        SampleWriter writer = sampleWriter(ignite, serVer);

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

        return new WalRecordsExport(ignite.cluster().localNode().version().toString(), serVer, records, fields, partitionStates(),
            errors);
    }

    /** Action on a node of X: it is sent to the node, so it is serializable. */
    private interface OldNodeAction extends Serializable {
        /** @return Result for the test. */
        Object run(IgniteEx ignite) throws Exception;
    }

    /**
     * Export of a node of X: the serializer version of its WAL, written records and the fields read from them by type index,
     * partition states, failures by type.
     */
    public record WalRecordsExport(
        String ver,
        int serVer,
        Map<Integer, byte[]> records,
        Map<Integer, Map<String, String>> fields,
        List<String> partStates,
        Map<String, String> errors
    ) implements Serializable {}

    /** Position of a record logged into the WAL of X, with the values of the fields X reads from it. */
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
    private record SampleWriter(
        Map<RecordType, Class<?>> clsByType,
        DataEntry entry,
        RecordSerializerFactoryImpl serFactory,
        int serVer
    ) {
        /** @return Serializer: only the first version writes header records. */
        RecordSerializer serializer(RecordType type) throws IgniteCheckedException {
            return serFactory.createSerializer(type == RecordType.HEADER_RECORD ? 1 : serVer);
        }

        /** @return Written sample, {@code null} if the node has no class of such records or does not write them. */
        @Nullable byte[] write(RecordType type) throws Exception {
            Class<?> cls = NOT_WRITTEN.contains(type.name()) ? null : clsByType.get(type);

            return cls == null ? null : serializeRecord(serializer(type), WalSampleRecordsFactory.buildSampleRecord(cls, entry));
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

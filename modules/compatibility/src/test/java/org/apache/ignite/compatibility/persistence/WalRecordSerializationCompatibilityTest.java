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
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.stream.Stream;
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
import org.apache.ignite.internal.pagemem.wal.record.ExchangeRecord;
import org.apache.ignite.internal.pagemem.wal.record.TxRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.pagemem.wal.record.delta.PartitionMetaStateRecord;
import org.apache.ignite.internal.processors.cache.CacheObject;
import org.apache.ignite.internal.processors.cache.CacheObjectContext;
import org.apache.ignite.internal.processors.cache.GridCacheOperation;
import org.apache.ignite.internal.processors.cache.GridCacheSharedContext;
import org.apache.ignite.internal.processors.cache.KeyCacheObject;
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
import org.apache.ignite.internal.processors.cache.version.GridCacheVersionEx;
import org.apache.ignite.internal.processors.cacheobject.IgniteCacheObjectProcessor;
import org.apache.ignite.internal.util.GridUnsafe;
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.apache.ignite.internal.util.typedef.internal.U;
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
import static org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState.OWNING;

/** Checks that the current version reads WAL records of a released version (the old node) with the same fields. */
@RunWith(Parameterized.class)
public class WalRecordSerializationCompatibilityTest extends IgnitePersistenceCompatibilityAbstractTest {
    /** Cache name. */
    private static final String CACHE_NAME = "wal-record-compatibility-cache";

    /** Name of the cache that is never encrypted. */
    private static final String PLAIN_CACHE_NAME = "wal-record-compatibility-plain-cache";

    /** Consistent id, the storage folder name. */
    private static final String CONSISTENT_ID = "walRecordCompatibilityNode";

    /** Cache key. */
    private static final Integer KEY = 1;

    /** Cache value. */
    private static final String VAL = "wal-record-compatibility-value";

    /** Result files of the old node. */
    @Rule public final TemporaryFolder tmp = new TemporaryFolder();

    /** Old node version. */
    @Parameterized.Parameter
    public String oldVer;

    /** @return Old node versions. */
    @Parameterized.Parameters(name = "oldVer={0}")
    public static Collection<String> versions() {
        return since(VER_2_18_0);
    }

    /** A record of each class, serialized by the old node. */
    @Test
    public void testOldRecordsReadByCurrent() throws Exception {
        String file = tmp.newFile().getPath();

        startGrid(1, oldVer, cfg -> persistent(cfg), node -> saveResult(file, () -> serializeRecords((IgniteEx)node)));

        stopAllGrids();

        SerializedRecords old = U.fromBytes(Files.readAllBytes(Paths.get(file)));

        assertFalse("Old node serialized no WAL records", old.bytes().isEmpty());

        IgniteEx cur = startGrid(0);

        cur.getOrCreateCache(CACHE_NAME);

        for (Map.Entry<Integer, byte[]> e : old.bytes().entrySet()) {
            RecordType type = RecordType.fromIndex(e.getKey());

            assertNotNull("Unknown WAL record type: " + e.getKey(), type);

            assertSameFields(old.fields().get(e.getKey()), readFields(cur, old.serVer(), type, e.getValue()));
        }

        Map<String, List<String>> enums = enumConstants();

        old.enums().forEach((cls, consts) ->
            assertEquals(cls + " constants by number", consts, enums.get(cls).subList(0, consts.size())));
    }

    /** A record in a WAL segment of the old node. Recovery from the WAL of the old node: {@link PersistenceBasicCompatibilityTest}. */
    @Test
    public void testOldSegmentReadByCurrent() throws Exception {
        String file = tmp.newFile().getPath();

        startGrid(1, oldVer, cfg -> persistent(cfg), node -> saveResult(file, () -> logTxRecord((IgniteEx)node)));

        stopAllGrids();

        LoggedRecord logged = U.fromBytes(Files.readAllBytes(Paths.get(file)));

        WALRecord rec = readWalAt(logged, null);

        assertSameFields(WalSampleRecordsFactory.fields(txRecord()), WalSampleRecordsFactory.fields(rec));
    }

    /** Records of an encrypted cache: read with the keys, not readable without them. */
    @Test
    public void testOldEncryptedRecordsReadByCurrent() throws Exception {
        String file = tmp.newFile().getPath();

        IgniteInClosure<IgniteConfiguration> encrypted = cfg -> {
            KeystoreEncryptionSpi encSpi = new KeystoreEncryptionSpi();

            encSpi.setKeyStorePath(AbstractEncryptionTest.KEYSTORE_PATH);
            encSpi.setKeyStorePassword(AbstractEncryptionTest.KEYSTORE_PASSWORD.toCharArray());

            persistent(cfg);

            cfg.setEncryptionSpi(encSpi);
        };

        startGrid(1, oldVer, encrypted, node -> saveResult(file, () -> logEncryptedRecords((IgniteEx)node)));

        stopAllGrids();

        LoggedRecord[] logged = U.fromBytes(Files.readAllBytes(Paths.get(file)));

        IgniteConfiguration cfg = getConfiguration(getTestIgniteInstanceName(0));

        encrypted.apply(cfg);

        IgniteEx cur = startGrid(cfg);

        cur.cluster().state(ClusterState.ACTIVE);

        for (LoggedRecord rec : logged) {
            assertSameFields(rec.fields(), WalSampleRecordsFactory.fields(readWalAt(rec, cur.context().cache().context())));

            assertFalse("Record is readable without the encryption keys",
                fieldsDiff(rec.fields(), WalSampleRecordsFactory.fields(readWalAt(rec, null))).isEmpty());
        }
    }

    /** @return A record of each class, serialized and read back by the node. */
    static SerializedRecords serializeRecords(IgniteEx node) throws Exception {
        node.cluster().state(ClusterState.ACTIVE);

        node.getOrCreateCache(CACHE_NAME);

        int serVer = node.context().cache().context().wal().serializerVersion();

        List<DataEntry> entries = dataEntries(node, CACHE_NAME);

        Map<Integer, byte[]> bytes = new TreeMap<>();
        Map<Integer, Map<String, String>> fields = new TreeMap<>();

        for (Map.Entry<RecordType, Class<?>> e : WalSampleRecordsFactory.recordClasses().entrySet()) {
            RecordType type = e.getKey();

            WALRecord rec = WalSampleRecordsFactory.create(e.getValue(), entries);

            byte[] serialized = serialize(serializer(node, serVer, type), rec);

            bytes.put(type.index(), serialized);
            fields.put(type.index(), readFields(node, serVer, type, serialized));
        }

        return new SerializedRecords(serVer, bytes, fields, enumConstants());
    }

    /** @return Position of the logged {@link #txRecord()}. */
    private static LoggedRecord logTxRecord(IgniteEx node) throws Exception {
        node.cluster().state(ClusterState.ACTIVE);

        return logToWal(node, txRecord());
    }

    /** @return Transaction record with known fields. */
    private static TxRecord txRecord() {
        return new TxRecord(TransactionState.PREPARED, new GridCacheVersion(2, 3L, 4, 5), new GridCacheVersion(6, 7L, 8, 9),
            Map.of((short)1, List.of((short)2, (short)3)), 1_000L);
    }

    /** @return Positions of the records logged for an encrypted cache. */
    private static LoggedRecord[] logEncryptedRecords(IgniteEx node) throws Exception {
        node.cluster().state(ClusterState.ACTIVE);

        node.getOrCreateCache(new CacheConfiguration<>(CACHE_NAME).setEncryptionEnabled(true));
        node.getOrCreateCache(PLAIN_CACHE_NAME);

        List<DataEntry> entries = new ArrayList<>(dataEntries(node, CACHE_NAME));

        entries.addAll(dataEntries(node, PLAIN_CACHE_NAME));

        LoggedRecord[] res = {
            logToWal(node, new PartitionMetaStateRecord(CU.cacheId(CACHE_NAME), 1, OWNING, 0)),
            logToWal(node, new DataRecord(entries, 1_000L))
        };

        // After a checkpoint these records are not applied on the next start.
        node.context().cache().context().database().waitForCheckpoint("WAL compatibility test");

        return res;
    }

    /** @return Position of the logged record and its fields as the node reads them. */
    private static LoggedRecord logToWal(IgniteEx node, WALRecord rec) throws Exception {
        GridCacheSharedContext<?, ?> cctx = node.context().cache().context();

        WALPointer ptr = cctx.wal().log(rec);

        cctx.wal().flush(ptr, true);

        return new LoggedRecord(ptr.index(), ptr.fileOffset(), WalSampleRecordsFactory.fields(cctx.wal().read(ptr)));
    }

    /** Saves the result of the action to the file. */
    private static void saveResult(String file, Callable<? extends Serializable> action) {
        try {
            Files.write(Paths.get(file), U.toBytes(action.call()));
        }
        catch (Exception e) {
            throw new IgniteException(e);
        }
    }

    /** @return Record that the standard WAL reader reads at the position. */
    private WALRecord readWalAt(LoggedRecord logged, @Nullable GridCacheSharedContext<?, ?> cctx) throws IgniteCheckedException {
        IteratorParametersBuilder params = new IteratorParametersBuilder().sharedContext(cctx)
            .filesOrDirs(nodeFileTree(CONSISTENT_ID).wal()).from(new WALPointer(logged.idx(), logged.off(), 0));

        try (WALIterator it = new IgniteWalIteratorFactory(log).iterator(params)) {
            return it.next().get2();
        }
    }

    /** Each expected field must have the same value; other fields are allowed. */
    private static void assertSameFields(Map<String, String> expected, Map<String, String> actual) {
        List<String> diff = fieldsDiff(expected, actual);

        if (!diff.isEmpty())
            fail("Fields of the WAL record differ [type=" + expected.get(WalSampleRecordsFactory.TYPE) + "]: " + diff);
    }

    /** @return Expected fields that are absent from the actual ones or have another value there. */
    private static List<String> fieldsDiff(Map<String, String> expected, Map<String, String> actual) {
        List<String> diff = new ArrayList<>();

        expected.forEach((path, val) -> {
            if (!val.equals(actual.get(path)))
                diff.add(path + " [expected=" + val + ", actual=" + actual.getOrDefault(path, "no such field") + ']');
        });

        return diff;
    }

    /** @return Fields of the record read from the bytes. */
    private static Map<String, String> readFields(IgniteEx node, int serVer, RecordType type, byte[] bytes) throws Exception {
        try {
            return WalSampleRecordsFactory.fields(deserialize(serializer(node, serVer, type), bytes));
        }
        catch (Exception e) {
            // The reader stops at a switch segment record.
            if (e instanceof SegmentEofException && type == RecordType.SWITCH_SEGMENT_RECORD)
                return Map.of("segment end", "true");

            throw new IgniteCheckedException("Failed to read a WAL record [type=" + type + ']', e);
        }
    }

    /** @return Serializer: only version 1 writes header records. */
    private static RecordSerializer serializer(IgniteEx node, int serVer, RecordType type) throws IgniteCheckedException {
        return new RecordSerializerFactoryImpl(node.context().cache().context())
            .createSerializer(type == RecordType.HEADER_RECORD ? 1 : serVer);
    }

    /** @return Bytes of the record as in a WAL segment. */
    private static byte[] serialize(RecordSerializer ser, WALRecord rec) throws IgniteCheckedException {
        int size = ser.size(rec);

        rec.size(size);
        rec.position(new WALPointer(0, 0, size));

        ByteBuffer buf = ByteBuffer.allocate(size).order(GridUnsafe.NATIVE_BYTE_ORDER);

        ser.writeRecord(rec, buf);

        return buf.array();
    }

    /** @return Record read from the bytes through a temporary file. */
    private static WALRecord deserialize(RecordSerializer ser, byte[] bytes) throws Exception {
        File file = File.createTempFile("wal-record-compat-", ".wal");

        try {
            Files.write(file.toPath(), bytes);

            try (FileIO io = new DataStorageConfiguration().getFileIOFactory().create(file, StandardOpenOption.READ);
                 ByteBufferExpander buf = new ByteBufferExpander(4 * 1024, GridUnsafe.NATIVE_BYTE_ORDER)) {
                return ser.readRecord(new SimpleFileInput(io, buf), new WALPointer(0, 0, 0));
            }
        }
        finally {
            U.delete(file);
        }
    }

    /** @return Entries of a data record: an update and a removal. */
    private static List<DataEntry> dataEntries(IgniteEx node, String cacheName) {
        int cacheId = CU.cacheId(cacheName);

        CacheObjectContext coCtx = node.context().cache().context().cacheContext(cacheId).cacheObjectContext();

        IgniteCacheObjectProcessor co = node.context().cacheObjects();

        KeyCacheObject key = co.toCacheKeyObject(coCtx, null, KEY, false);

        CacheObject val = co.toCacheObject(coCtx, VAL, false);

        return List.of(
            new DataEntry(cacheId, key, val, GridCacheOperation.UPDATE, new GridCacheVersion(2, 3L, 4, 5),
                new GridCacheVersion(6, 7L, 8, 9), Long.MAX_VALUE, 1, 5, DataEntry.PRIMARY_FLAG),
            new DataEntry(cacheId, key, null, GridCacheOperation.DELETE, null,
                new GridCacheVersionEx(10, 11, 12L, new GridCacheVersion(13, 14L, 15, 16)), 0, 1, 6,
                (byte)(DataEntry.PRELOAD_FLAG | DataEntry.FROM_STORE_FLAG)));
    }

    /** Makes the node persistent. */
    static void persistent(IgniteConfiguration cfg) {
        cfg.setConsistentId(CONSISTENT_ID);
        cfg.setDataStorageConfiguration(new DataStorageConfiguration()
            .setDefaultDataRegionConfiguration(new DataRegionConfiguration().setPersistenceEnabled(true)));
    }

    /** @return Constant names of the enums that records keep by number. */
    private static Map<String, List<String>> enumConstants() {
        Map<String, List<String>> res = new TreeMap<>();

        for (Class<? extends Enum<?>> cls : List.of(
            GridDhtPartitionState.class, TransactionState.class, GridCacheOperation.class, ExchangeRecord.Type.class)) {
            res.put(cls.getName(), Stream.of(cls.getEnumConstants()).map(Enum::name).toList());
        }

        return res;
    }

    /** Result of {@link #serializeRecords}. */
    record SerializedRecords(
        int serVer,
        Map<Integer, byte[]> bytes,
        Map<Integer, Map<String, String>> fields,
        Map<String, List<String>> enums
    ) implements Serializable {}

    /** Position of a logged record and its fields. */
    private record LoggedRecord(long idx, int off, Map<String, String> fields) implements Serializable {}
}

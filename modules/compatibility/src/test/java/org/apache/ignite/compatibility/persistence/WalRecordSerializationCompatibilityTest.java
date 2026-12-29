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
import java.nio.file.Files;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import com.google.common.collect.MapDifference;
import com.google.common.collect.Maps;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.compatibility.persistence.WalRecordSamples.NamedRecord;
import org.apache.ignite.compatibility.persistence.WalRecordSamples.ReadRecord;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.cache.query.index.IndexProcessor;
import org.apache.ignite.internal.managers.encryption.EncryptionCacheKeyProvider;
import org.apache.ignite.internal.managers.encryption.GroupKey;
import org.apache.ignite.internal.pagemem.wal.WALIterator;
import org.apache.ignite.internal.pagemem.wal.record.RolloverType;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.processors.cache.GridCacheSharedContext;
import org.apache.ignite.internal.processors.cache.persistence.filename.NodeFileTree;
import org.apache.ignite.internal.processors.cache.persistence.wal.WALPointer;
import org.apache.ignite.internal.processors.cache.persistence.wal.reader.IgniteWalIteratorFactory;
import org.apache.ignite.internal.processors.cache.persistence.wal.reader.IgniteWalIteratorFactory.IteratorParametersBuilder;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteBiTuple;
import org.apache.ignite.lang.IgniteInClosure;
import org.apache.ignite.spi.encryption.keystore.KeystoreEncryptionSpi;
import org.jetbrains.annotations.Nullable;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.apache.ignite.compatibility.IgniteReleasedVersion.VER_2_18_0;
import static org.apache.ignite.compatibility.IgniteReleasedVersion.since;
import static org.apache.ignite.internal.processors.cache.persistence.snapshot.dump.AbstractCacheDumpTest.encryptionSpi;

/**
 * The old node writes the WAL and reads it back to establish the expected values.
 * The current version reads the same segments offline. Starting a node on the old persistent store
 * is covered by {@link PersistenceBasicCompatibilityTest}.
 */
@RunWith(Parameterized.class)
public class WalRecordSerializationCompatibilityTest extends IgnitePersistenceCompatibilityAbstractTest {
    /** Both JVMs use this ID to locate the same WAL files. */
    private static final String CONSISTENT_ID = "walRecordCompatibilityNode";

    /** Segment zero contains startup records. */
    private static final long FIRST_SEGMENT = 1L;

    /** Use two segments to exercise rollover. */
    private static final long LAST_SEGMENT = FIRST_SEGMENT + 1;

    /** Stores the old node's results until the test finishes. */
    @Rule public final TemporaryFolder tmp = new TemporaryFolder();

    /** */
    @Parameterized.Parameter
    public String oldVer;

    /** @return Releases whose WAL the current version must read. */
    @Parameterized.Parameters(name = "oldVer={0}")
    public static Collection<String> versions() {
        return since(VER_2_18_0);
    }

    /** Both readers must decode the same records from unencrypted WAL segments. */
    @Test
    public void testOldRecordsReadByCurrent() throws Exception {
        List<NamedRecord> readByOld = runOnOldNode(cfg -> persistent(cfg), oldNode -> {
            oldNode.createCache(DEFAULT_CACHE_NAME);

            WalRecordSamples samples = WalRecordSamples.create(oldNode, DEFAULT_CACHE_NAME);

            writeToWal(oldNode, samples.records());

            return samples.verifyRead(readWal(samples), false);
        });

        List<ReadRecord> readByCur = readWal();

        assertSameRecords(readByOld, readByCur);
    }

    /** Without keys the reader must preserve encrypted placeholders and continue to the next record. */
    @Test
    public void testOldEncryptedRecordsReadWithoutKeys() throws Exception {
        List<NamedRecord> readByOld = runOnOldNode(cfg -> persistentEncrypted(cfg), oldNode -> {
            oldNode.createCache(encryptedCache());

            WalRecordSamples samples = WalRecordSamples.create(oldNode, DEFAULT_CACHE_NAME);

            writeToWal(oldNode, samples.records());

            return samples.verifyRead(readWal(), true);
        });

        List<ReadRecord> readByCur = readWal();

        assertSameRecords(readByOld, readByCur);
    }

    /** With the old node's group key the offline reader must recover the same field values as the node. */
    @Test
    public void testOldEncryptedRecordsReadWithKeys() throws Exception {
        EncryptedWalRead oldWal = runOnOldNode(cfg -> persistentEncrypted(cfg), oldNode -> {
            oldNode.createCache(encryptedCache());

            WalRecordSamples samples = WalRecordSamples.create(oldNode, DEFAULT_CACHE_NAME);

            writeToWal(oldNode, samples.records());

            List<NamedRecord> read = samples.verifyRead(readWalWithKeys(oldNode, samples), false);

            return new EncryptedWalRead(read, exportGroupKey(oldNode, DEFAULT_CACHE_NAME));
        });

        List<ReadRecord> readByCur = readWalWithKeys(oldWal.groupKey());

        assertSameRecords(oldWal.records(), readByCur);
    }

    /**
     * Compares records in WAL order and reports all field differences with each sample's variant name.
     * The new reader may expose extra fields but must preserve every field the old reader returned.
     */
    private static void assertSameRecords(
        List<NamedRecord> readByOld,
        List<ReadRecord> readByCur
    ) {
        assertFalse("No WAL records were read on the old node", readByOld.isEmpty());

        if (readByOld.size() != readByCur.size()) {
            fail("Record count read by current version differs from old node [expected=" + readByOld.size() +
                ", actual=" + readByCur.size() +
                ", oldSamples=" + readByOld.stream().map(NamedRecord::name).toList() +
                ", curTypes=" + readByCur.stream().map(rec -> rec.filterType().name()).toList() + ']');
        }

        List<String> diffs = new ArrayList<>();

        for (int i = 0; i < readByOld.size(); i++) {
            NamedRecord oldRec = readByOld.get(i);
            Map<String, String> expected = oldRec.fields();
            Map<String, String> actual = readByCur.get(i).fields();

            if (actual.entrySet().containsAll(expected.entrySet()))
                continue;

            MapDifference<String, String> diff = Maps.difference(expected, actual);
            List<String> changes = new ArrayList<>();

            diff.entriesOnlyOnLeft().forEach((path, val) ->
                changes.add(path + " [expected=" + val + ", actual=no such field]"));
            diff.entriesDiffering().forEach((path, valDiff) ->
                changes.add(path + " [expected=" + valDiff.leftValue() + ", actual=" + valDiff.rightValue() + ']'));

            changes.sort(null);
            diffs.add("#" + i + " (" + oldRec.name() + "): " + changes);
        }

        if (!diffs.isEmpty())
            fail("Fields of WAL records read by current version differ from old node:\n" + String.join("\n", diffs));
    }

    /** Roll over before the first sample and after the last to keep startup and shutdown records out of the test. */
    static void writeToWal(Ignite node, Collection<WALRecord> walRecords) throws Exception {
        assertTrue("At least 3 WAL records are required to span dedicated segments: " + walRecords.size(),
            walRecords.size() >= 3);

        GridCacheSharedContext<?, ?> cctx = ((IgniteEx)node).context().cache().context();

        WALPointer firstPtr = null;
        WALPointer lastPtr = null;

        cctx.database().checkpointReadLock();

        try {
            int idx = 0;
            int lastIdx = walRecords.size() - 1;
            int switchAt = walRecords.size() / 2;

            for (WALRecord rec : walRecords) {
                RolloverType rollover = RolloverType.NONE;

                if (idx == 0)
                    rollover = RolloverType.NEXT_SEGMENT;
                else if (idx == switchAt || idx == lastIdx)
                    rollover = RolloverType.CURRENT_SEGMENT;

                WALPointer ptr = cctx.wal().log(rec, rollover);

                if (idx == 0)
                    firstPtr = ptr;

                lastPtr = ptr;
                idx++;
            }
        }
        finally {
            cctx.database().checkpointReadUnlock();
        }

        cctx.wal().flush(lastPtr, true);

        assertEquals("Unexpected start segment", FIRST_SEGMENT, firstPtr.index());
        assertEquals("Unexpected end segment", LAST_SEGMENT, lastPtr.index());
    }

    /** Reads the snapshots used for comparison without decrypting the WAL. */
    private static List<ReadRecord> readWal() throws Exception {
        return readWal(null);
    }

    /** The writer also checks the formats of its own unencrypted samples. */
    static List<ReadRecord> readWal(@Nullable WalRecordSamples writer) throws Exception {
        return readSegments("WAL without keys", offlineSegments(), writer);
    }

    /** Older releases need a running node's context to decrypt WAL records. */
    private static List<ReadRecord> readWalWithKeys(Ignite node, WalRecordSamples writer) throws Exception {
        IgniteEx nodeEx = (IgniteEx)node;
        NodeFileTree ft = nodeEx.context().pdsFolderResolver().fileTree();

        IteratorParametersBuilder params = segments(ft).sharedContext(nodeEx.context().cache().context());

        return readSegments("Encrypted WAL with keys", params, writer);
    }

    /** The current reader uses the exported group key without starting a node. */
    private static List<ReadRecord> readWalWithKeys(ExportedGroupKey exportedKey) throws Exception {
        KeystoreEncryptionSpi encSpi = encryptionSpi();

        encSpi.onBeforeStart();
        encSpi.spiStart(null);

        try {
            GroupKey grpKey = new GroupKey(exportedKey.keyId(), encSpi.decryptKey(exportedKey.encryptedKey()));

            EncryptionCacheKeyProvider keyProvider = new EncryptionCacheKeyProvider() {
                @Override public @Nullable GroupKey getActiveKey(int grpId) {
                    return null;
                }

                @Override public @Nullable GroupKey groupKey(int grpId, int keyId) {
                    return grpId == exportedKey.grpId() && keyId == grpKey.unsignedId() ? grpKey : null;
                }
            };

            return readSegments("Encrypted WAL with keys", offlineSegments().decryption(encSpi, keyProvider), null);
        }
        finally {
            encSpi.spiStop();
        }
    }

    /** Encrypts the group key before the old JVM writes its result to a temporary file. */
    private static ExportedGroupKey exportGroupKey(Ignite node, String cacheName) {
        IgniteEx nodeEx = (IgniteEx)node;
        int grpId = nodeEx.cachex(cacheName).context().groupId();
        GroupKey grpKey = nodeEx.context().encryption().getActiveKey(grpId);

        assertNotNull("Expected active encryption key for cache: " + cacheName, grpKey);

        byte[] encKey = nodeEx.configuration().getEncryptionSpi().encryptKey(grpKey.key());

        return new ExportedGroupKey(grpId, grpKey.unsignedId(), encKey);
    }

    /** Only the writer checks format coverage, and only when it can read the payload. */
    private static List<ReadRecord> readSegments(
        String mode,
        IteratorParametersBuilder params,
        @Nullable WalRecordSamples writer
    ) throws Exception {
        List<ReadRecord> res = new ArrayList<>();
        Deque<WALRecord.RecordType> filterTypes = new ArrayDeque<>();

        // Recovery filters records by purpose. DATA_RECORD_V2 and CDC_DATA_RECORD both decode to DataRecord.
        params.filter((type, ptr) -> {
            filterTypes.addLast(type);

            return true;
        });

        try (WALIterator it = new IgniteWalIteratorFactory().iterator(params)) {
            for (IgniteBiTuple<WALPointer, WALRecord> tup : it) {
                WALRecord rec = tup.get2();
                WALRecord.RecordType type = filterTypes.pollFirst();

                assertNotNull("Missing WAL filter type at record #" + res.size(), type);

                Map<String, String> fields = WalRecordFields.snapshot(rec);

                fields.put("filterType", type.name());
                fields.put("purpose", type.purpose().name());

                res.add(writer == null ? new ReadRecord(type, fields) : writer.recordWithFormats(type, fields, rec));
            }
        }
        catch (Exception e) {
            throw new IgniteCheckedException(mode + " failed after reading " + res.size() + " records", e);
        }

        assertTrue("Unconsumed WAL filter types: " + filterTypes, filterTypes.isEmpty());

        return res;
    }

    /** @return Parameters for reading the sample segments without a node. */
    private static IteratorParametersBuilder offlineSegments() throws Exception {
        // StandaloneGridKernalContext does not initialize IndexProcessor, which registers SQL B+tree IOs in PageIO.
        Class.forName(IndexProcessor.class.getName());

        NodeFileTree ft = new NodeFileTree(new File(U.defaultWorkDirectory()), CONSISTENT_ID);

        return segments(ft).fileTree(ft);
    }

    /** Restricts both readers to the segments written by {@link #writeToWal}. */
    private static IteratorParametersBuilder segments(NodeFileTree ft) {
        return new IteratorParametersBuilder()
            .filesOrDirs(ft.wal(), ft.walArchive())
            .from(new WALPointer(FIRST_SEGMENT, 0, 0))
            .to(new WALPointer(LAST_SEGMENT, Integer.MAX_VALUE, 0))
            .strictBoundsCheck(true);
    }

    /** Stops the old node before returning its result or rethrowing its failure in the test JVM. */
    private <T> T runOnOldNode(
        IgniteInClosure<IgniteConfiguration> cfgClo,
        TestIgniteCallable<T> action
    ) throws Exception {
        File resFile = tmp.newFile();

        try {
            startGrid(1, oldVer, cfgClo, remoteAction(resFile, action));
        }
        finally {
            stopAllGrids();
        }

        Object res = U.fromBytes(Files.readAllBytes(resFile.toPath()));

        if (res instanceof Error err)
            throw err;

        if (res instanceof Exception ex)
            throw ex;

        return (T)res;
    }

    /** Wraps {@code action} into a serializable closure without capturing the test instance. */
    private static IgniteInClosure<Ignite> remoteAction(
        File resFile,
        TestIgniteCallable<?> action
    ) {
        return node -> {
            Serializable res;

            try {
                node.cluster().state(ClusterState.ACTIVE);

                res = (Serializable)action.call(node);
            }
            catch (Throwable t) {
                res = t;
            }

            try {
                Files.write(resFile.toPath(), U.toBytes(res));
            }
            catch (Exception e) {
                throw new IgniteException(e);
            }
        };
    }

    /** */
    static void persistent(IgniteConfiguration cfg) {
        cfg.setLocalHost("127.0.0.1");
        cfg.setConsistentId(CONSISTENT_ID);
        cfg.setDataStorageConfiguration(new DataStorageConfiguration()
            .setDefaultDataRegionConfiguration(new DataRegionConfiguration().setPersistenceEnabled(true)));
    }

    /** */
    private static void persistentEncrypted(IgniteConfiguration cfg) {
        persistent(cfg);

        cfg.setEncryptionSpi(encryptionSpi());
    }

    /** A named group keeps the group ID distinct from the cache ID when testing encryption. */
    private static CacheConfiguration<?, ?> encryptedCache() {
        return new CacheConfiguration<>(DEFAULT_CACHE_NAME).setGroupName("wal-group").setEncryptionEnabled(true);
    }

    /** Reference records read on the old node and the key needed to decode the same WAL offline. */
    private record EncryptedWalRead(List<NamedRecord> records, ExportedGroupKey groupKey)
        implements Serializable { }

    /** Group key encrypted with the old node's master key, identified by group and unsigned key ID. */
    private record ExportedGroupKey(int grpId, int keyId, byte[] encryptedKey) implements Serializable { }
}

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
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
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
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteBiTuple;
import org.apache.ignite.lang.IgniteInClosure;
import org.apache.ignite.spi.encryption.EncryptionSpi;
import org.apache.ignite.spi.encryption.keystore.KeystoreEncryptionSpi;
import org.jetbrains.annotations.Nullable;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.apache.ignite.compatibility.IgniteReleasedVersion.VER_2_18_0;
import static org.apache.ignite.compatibility.IgniteReleasedVersion.since;

/**
 * Checks that the current version reads WAL records of a released version (the old node) with the same fields as the
 * old node itself reads from them. Full node recovery from the WAL of the old node is covered by
 * {@link PersistenceBasicCompatibilityTest}.
 */
@RunWith(Parameterized.class)
public class WalRecordSerializationCompatibilityTest extends IgnitePersistenceCompatibilityAbstractTest {
    /** Consistent id, the storage folder name. */
    private static final String CONSISTENT_ID = "walRecordCompatibilityNode";

    /** First dedicated WAL segment, isolating test records from startup records in segment 0. */
    private static final long FIRST_SEGMENT = 1L;

    /** Last dedicated WAL segment; spanning two segments forces the reader across a segment rollover boundary. */
    private static final long LAST_SEGMENT = 2L;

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

    /**
     * Sample records written on the old node and read back without a node in both versions.
     */
    @Test
    public void testOldRecordsReadByCurrent() throws Exception {
        List<Map<String, String>> readByOld = runOnOldNode(cfg -> persistent(cfg), oldNode -> {
            oldNode.createCache(DEFAULT_CACHE_NAME);

            Collection<WALRecord> samples = WalSampleRecordsFactory.samples(oldNode, DEFAULT_CACHE_NAME).values();

            writeToWal(oldNode, samples);

            List<Map<String, String>> read = readWal();

            assertEquals("Old node read back a different number of records than it wrote",
                samples.size(), read.size());

            return read;
        });

        List<Map<String, String>> readByCur = readWal();

        assertSameRecords(readByOld, readByCur);
    }

    /**
     * Sample records with an encrypted cache written on the old node, then read directly from WAL files without a node
     * or encryption keys identically in both versions.
     */
    @Test
    public void testOldEncryptedRecordsReadWithoutKeys() throws Exception {
        List<Map<String, String>> readByOld = runOnOldNode(cfg -> persistentEncrypted(cfg), oldNode -> {
            oldNode.createCache(new CacheConfiguration<>(DEFAULT_CACHE_NAME).setEncryptionEnabled(true));

            Collection<WALRecord> samples = WalSampleRecordsFactory.samples(oldNode, DEFAULT_CACHE_NAME).values();

            writeToWal(oldNode, samples);

            List<Map<String, String>> read = readWal();

            assertEquals("Old node read back a different number of records than it wrote",
                samples.size(), read.size());
            assertTrue("Expected undecrypted ENCRYPTED_RECORD placeholders when reading without keys",
                hasUndecryptedRecords(read));
            assertTrue("Expected undecrypted data-entry placeholders when reading without keys",
                hasUndecryptedDataEntries(read));

            return read;
        });

        List<Map<String, String>> readByCur = readWal();

        assertSameRecords(readByOld, readByCur);
    }

    /**
     * Sample records with an encrypted cache written on the old node, then decrypted and read directly from WAL files
     * with the group key generated by the old node, without starting a current-version node.
     */
    @Test
    public void testOldEncryptedRecordsReadWithKeys() throws Exception {
        EncryptedWalSample sample = runOnOldNode(cfg -> persistentEncrypted(cfg), oldNode -> {
            oldNode.createCache(new CacheConfiguration<>(DEFAULT_CACHE_NAME).setEncryptionEnabled(true));

            Collection<WALRecord> samples = WalSampleRecordsFactory.samples(oldNode, DEFAULT_CACHE_NAME).values();

            writeToWal(oldNode, samples);

            List<Map<String, String>> read = readWalWithKeys(oldNode);

            assertEquals("Old node read back a different number of records than it wrote",
                samples.size(), read.size());
            assertFalse("Expected all ENCRYPTED_RECORD records to be decrypted when reading with keys",
                hasUndecryptedRecords(read));
            assertFalse("Expected all data entries to be decrypted when reading with keys",
                hasUndecryptedDataEntries(read));

            return new EncryptedWalSample(read, exportGroupKey(oldNode, DEFAULT_CACHE_NAME));
        });

        List<Map<String, String>> readByCur = readWalWithKeys(sample.groupKey);

        assertSameRecords(sample.records, readByCur);
    }

    /** Writes {@code walRecords} across dedicated WAL segments {@link #FIRST_SEGMENT}..{@link #LAST_SEGMENT}. */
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
                // Dedicated segments isolate test records from node startup and shutdown records;
                // rolling over halfway exercises SWITCH_SEGMENT_RECORD and HEADER_RECORD.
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

    /** @return Dedicated WAL segments read directly from WAL files without a node or encryption keys. */
    static List<Map<String, String>> readWal() throws Exception {
        NodeFileTree ft = new NodeFileTree(new File(U.defaultWorkDirectory()), CONSISTENT_ID);

        return readSegments(ft, null, null, null);
    }

    /**
     * @return Dedicated WAL segments decrypted via {@code node}'s context; released versions before 2.20 cannot decrypt
     *      WAL records without a node context.
     */
    private static List<Map<String, String>> readWalWithKeys(Ignite node) throws Exception {
        IgniteEx nodeEx = (IgniteEx)node;

        return readSegments(
            nodeEx.context().pdsFolderResolver().fileTree(),
            nodeEx.context().cache().context(),
            null,
            null
        );
    }

    /** Exports the active group key of {@code cacheName} encrypted with {@code node}'s master key. */
    private static ExportedGroupKey exportGroupKey(Ignite node, String cacheName) {
        IgniteEx nodeEx = (IgniteEx)node;
        int grpId = CU.cacheId(cacheName);
        GroupKey grpKey = nodeEx.context().encryption().getActiveKey(grpId);

        assertNotNull("Expected active encryption key for cache: " + cacheName, grpKey);

        byte[] encKey = nodeEx.configuration().getEncryptionSpi().encryptKey(grpKey.key());

        return new ExportedGroupKey(grpId, grpKey.unsignedId(), encKey);
    }

    /** @return Dedicated WAL segments decrypted and read directly from WAL files without starting a node. */
    private static List<Map<String, String>> readWalWithKeys(ExportedGroupKey exportedKey) throws Exception {
        NodeFileTree ft = new NodeFileTree(new File(U.defaultWorkDirectory()), CONSISTENT_ID);
        KeystoreEncryptionSpi encSpi = keystoreEncryptionSpi();

        encSpi.onBeforeStart();
        encSpi.spiStart(null);

        try {
            GroupKey grpKey = new GroupKey(exportedKey.keyId, encSpi.decryptKey(exportedKey.encryptedKey));

            EncryptionCacheKeyProvider keyProvider = new EncryptionCacheKeyProvider() {
                @Override public @Nullable GroupKey getActiveKey(int grpId) {
                    return null;
                }

                @Override public @Nullable GroupKey groupKey(int grpId, int keyId) {
                    return grpId == exportedKey.grpId && keyId == grpKey.unsignedId() ? grpKey : null;
                }
            };

            return readSegments(ft, null, encSpi, keyProvider);
        }
        finally {
            encSpi.spiStop();
        }
    }

    /** Reads dedicated WAL segments {@link #FIRST_SEGMENT}..{@link #LAST_SEGMENT} and extracts fields of every record. */
    private static List<Map<String, String>> readSegments(
        NodeFileTree ft,
        @Nullable GridCacheSharedContext<?, ?> cctx,
        @Nullable EncryptionSpi encSpi,
        @Nullable EncryptionCacheKeyProvider keyProvider
    ) throws Exception {
        IteratorParametersBuilder params = new IteratorParametersBuilder()
            .filesOrDirs(ft.wal(), ft.walArchive())
            .from(new WALPointer(FIRST_SEGMENT, 0, 0))
            .to(new WALPointer(LAST_SEGMENT, Integer.MAX_VALUE, 0))
            .strictBoundsCheck(true);

        if (cctx != null)
            params.sharedContext(cctx);
        else {
            params.fileTree(ft);

            if (encSpi != null && keyProvider != null)
                params.decryption(encSpi, keyProvider);
        }

        List<Map<String, String>> res = new ArrayList<>();

        try (WALIterator it = new IgniteWalIteratorFactory().iterator(params)) {
            for (IgniteBiTuple<WALPointer, WALRecord> tup : it)
                res.add(WalSampleRecordsFactory.fields(tup.get2()));
        }
        catch (Exception e) {
            String mode = cctx != null || keyProvider != null ? "with keys" : "without keys";

            throw new IgniteCheckedException("Failed to read WAL record #" + res.size() + ' ' + mode, e);
        }

        return res;
    }

    /** @return {@code true} if {@code records} contain undecrypted {@code ENCRYPTED_RECORD} placeholders. */
    private static boolean hasUndecryptedRecords(List<Map<String, String>> records) {
        return records.stream().anyMatch(fields -> "ENCRYPTED_RECORD".equals(fields.get("type()")));
    }

    /** @return {@code true} if {@code records} contain undecrypted {@code DATA_RECORD_V2} entry placeholders. */
    private static boolean hasUndecryptedDataEntries(List<Map<String, String>> records) {
        return records.stream().anyMatch(
            fields -> "DATA_RECORD_V2".equals(fields.get("type()")) && "null".equals(fields.get("writeEntries[0].key")));
    }

    /**
     * Starts and activates a node of {@link #oldVer} in a separate JVM, executes {@code action} on it, stops the node,
     * and returns the action result (rethrowing any failure from the old node JVM).
     */
    private <T> T runOnOldNode(
        IgniteInClosure<IgniteConfiguration> cfgClo,
        TestIgniteCallable<T> action
    ) throws Exception {
        String resFile = tmp.newFile().getPath();

        try {
            startGrid(1, oldVer, cfgClo, remoteAction(resFile, action));
        }
        finally {
            stopAllGrids();
        }

        Object res = U.fromBytes(Files.readAllBytes(Paths.get(resFile)));

        if (res instanceof Error err)
            throw err;

        if (res instanceof Exception ex)
            throw ex;

        return (T)res;
    }

    /** Wraps {@code action} into a serializable closure without capturing the test instance. */
    private static IgniteInClosure<Ignite> remoteAction(
        String resFile,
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
                Files.write(Paths.get(resFile), U.toBytes(res));
            }
            catch (Exception e) {
                throw new IgniteException(e);
            }
        };
    }

    /** Verifies that every record read by the current version has the same fields as read on the old node. */
    private static void assertSameRecords(
        List<Map<String, String>> readByOld,
        List<Map<String, String>> readByCur
    ) {
        assertFalse("No WAL records were read on the old node", readByOld.isEmpty());

        if (readByOld.size() != readByCur.size()) {
            fail("Record count read by current version differs from old node [expected=" + readByOld.size() +
                ", actual=" + readByCur.size() +
                ", oldTypes=" + readByOld.stream().map(m -> m.get("type()")).toList() +
                ", curTypes=" + readByCur.stream().map(m -> m.get("type()")).toList() + ']');
        }

        List<String> diffs = new ArrayList<>();

        for (int i = 0; i < readByOld.size(); i++) {
            Map<String, String> oldFields = readByOld.get(i);
            List<String> diff = fieldsDiff(oldFields, readByCur.get(i));

            if (!diff.isEmpty())
                diffs.add("#" + i + " (" + oldFields.get("type()") + "): " + diff);
        }

        if (!diffs.isEmpty())
            fail("Fields of WAL records read by current version differ from old node:\n" + String.join("\n", diffs));
    }

    /**
     * @return Expected fields that are absent from {@code actual} or have another value there; newer Ignite versions
     *      may add fields to existing record classes, so extra fields in {@code actual} are allowed.
     */
    private static List<String> fieldsDiff(Map<String, String> expected, Map<String, String> actual) {
        List<String> diff = new ArrayList<>();

        expected.forEach((path, val) -> {
            if (!val.equals(actual.get(path)))
                diff.add(path + " [expected=" + val + ", actual=" + actual.getOrDefault(path, "no such field") + ']');
        });

        return diff;
    }

    /** Makes the node persistent. */
    static void persistent(IgniteConfiguration cfg) {
        cfg.setLocalHost("127.0.0.1");
        cfg.setConsistentId(CONSISTENT_ID);
        cfg.setDataStorageConfiguration(new DataStorageConfiguration()
            .setDefaultDataRegionConfiguration(new DataRegionConfiguration().setPersistenceEnabled(true)));
    }

    /** Makes the node persistent and configures keystore encryption. */
    private static void persistentEncrypted(IgniteConfiguration cfg) {
        persistent(cfg);

        cfg.setEncryptionSpi(keystoreEncryptionSpi());
    }

    /** @return Keystore encryption SPI configured with the test keystore. */
    private static KeystoreEncryptionSpi keystoreEncryptionSpi() {
        KeystoreEncryptionSpi encSpi = new KeystoreEncryptionSpi();

        encSpi.setKeyStorePath(AbstractEncryptionTest.KEYSTORE_PATH);
        encSpi.setKeyStorePassword(AbstractEncryptionTest.KEYSTORE_PASSWORD.toCharArray());

        return encSpi;
    }

    /** Decrypted WAL records read on the old node paired with the group key needed to decrypt them offline. */
    private static final class EncryptedWalSample implements Serializable {
        /** */
        private static final long serialVersionUID = 0L;

        /** Field maps of WAL records read on the old node. */
        private final List<Map<String, String>> records;

        /** Exported cache group key. */
        private final ExportedGroupKey groupKey;

        /** */
        private EncryptedWalSample(List<Map<String, String>> records, ExportedGroupKey groupKey) {
            this.records = records;
            this.groupKey = groupKey;
        }
    }

    /** Cache group encryption key exported from the old node encrypted with the master key. */
    private static final class ExportedGroupKey implements Serializable {
        /** */
        private static final long serialVersionUID = 0L;

        /** Cache group id. */
        private final int grpId;

        /** Unsigned group key id. */
        private final int keyId;

        /** Group key bytes encrypted with the master key. */
        private final byte[] encryptedKey;

        /** */
        private ExportedGroupKey(int grpId, int keyId, byte[] encryptedKey) {
            this.grpId = grpId;
            this.keyId = keyId;
            this.encryptedKey = encryptedKey;
        }
    }
}

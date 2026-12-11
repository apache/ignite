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

/**
 * Checks that the current version reads WAL records of a released version (the old node) with the same fields as the
 * old node itself reads from them. Full node recovery from the WAL of the old node is covered by
 * {@link PersistenceBasicCompatibilityTest}.
 */
@RunWith(Parameterized.class)
public class WalRecordSerializationCompatibilityTest extends IgnitePersistenceCompatibilityAbstractTest {
    /** Consistent id, the storage folder name. */
    private static final String CONSISTENT_ID = "walRecordCompatibilityNode";

    /** Name of the cache with WAL and page encryption enabled. */
    private static final String ENCRYPTED_CACHE = "encrypted";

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

            List<Map<String, String>> read = readWithoutNode();

            assertEquals("Old node read back a different number of records than it wrote",
                samples.size(), read.size());

            return read;
        });

        List<Map<String, String>> readByCur = readWithoutNode();

        assertSameRecords("current version", readByOld, readByCur);
    }

    /**
     * Encrypted-cache sample records written on the old node, then read directly from WAL files without a node or
     * encryption keys identically in both versions.
     */
    @Test
    public void testOldEncryptedRecordsReadWithoutKeys() throws Exception {
        List<Map<String, String>> readByOld = runOnOldNode(cfg -> persistentEncrypted(cfg), oldNode -> {
            oldNode.createCache(new CacheConfiguration<>(ENCRYPTED_CACHE).setEncryptionEnabled(true));
            oldNode.createCache(DEFAULT_CACHE_NAME);

            // Ignite encrypts cache-group records of an encrypted cache (ENCRYPTED_RECORD_V2)
            // and any DataRecord containing entries of an encrypted cache (ENCRYPTED_DATA_RECORD_V3).
            List<WALRecord> samples = new ArrayList<>();
            samples.addAll(WalSampleRecordsFactory.cacheGroupSamples(oldNode, ENCRYPTED_CACHE));
            samples.add(WalSampleRecordsFactory.dataRecordSample(oldNode, ENCRYPTED_CACHE, DEFAULT_CACHE_NAME));

            writeToWal(oldNode, samples);

            List<Map<String, String>> withKeys = readWithKeys(oldNode);
            List<Map<String, String>> withoutKeys = readWithoutNode();

            assertEquals("Old node read back a different number of records than it wrote",
                samples.size(), withKeys.size());
            assertEncryptedPayloadsMasked(withKeys, withoutKeys);

            return withoutKeys;
        });

        List<Map<String, String>> readByCur = readWithoutNode();

        assertSameRecords("current version without keys", readByOld, readByCur);
    }

    /**
     * Encrypted-cache sample records written on the old node, then decrypted and read with encryption keys on a
     * started current-version node identically to the old node.
     */
    @Test
    public void testOldEncryptedRecordsReadWithKeys() throws Exception {
        List<Map<String, String>> readByOld = runOnOldNode(cfg -> persistentEncrypted(cfg), oldNode -> {
            oldNode.createCache(new CacheConfiguration<>(ENCRYPTED_CACHE).setEncryptionEnabled(true));
            oldNode.createCache(DEFAULT_CACHE_NAME);

            List<WALRecord> samples = new ArrayList<>();
            samples.addAll(WalSampleRecordsFactory.cacheGroupSamples(oldNode, ENCRYPTED_CACHE));
            samples.add(WalSampleRecordsFactory.dataRecordSample(oldNode, ENCRYPTED_CACHE, DEFAULT_CACHE_NAME));

            writeToWal(oldNode, samples);

            // Checkpoint in the next segment so current-node startup does not replay synthetic WAL records.
            checkpoint(oldNode);

            List<Map<String, String>> withKeys = readWithKeys(oldNode);

            assertEquals("Old node read back a different number of records than it wrote",
                samples.size(), withKeys.size());

            return withKeys;
        });

        IgniteEx curNode = startCurrentEncryptedNode();

        List<Map<String, String>> readByCur = readWithKeys(curNode);

        assertSameRecords("current version with keys", readByOld, readByCur);
    }

    /** Forces a checkpoint on {@code node} and waits for it to finish. */
    private static void checkpoint(Ignite node) throws IgniteCheckedException {
        ((IgniteEx)node).context().cache().context().database().waitForCheckpoint("WAL compatibility test");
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
                // Dedicated segments isolate test records from startup noise in segment 0 and later checkpoints;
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
    static List<Map<String, String>> readWithoutNode() throws Exception {
        NodeFileTree ft = new NodeFileTree(new File(U.defaultWorkDirectory()), CONSISTENT_ID);

        return readSegments("reader without node", ft, null);
    }

    /** @return Dedicated WAL segments read with {@code node}'s encryption keys. */
    private static List<Map<String, String>> readWithKeys(Ignite node) throws Exception {
        IgniteEx nodeEx = (IgniteEx)node;

        return readSegments(
            "node " + nodeEx.version() + " with keys",
            nodeEx.context().pdsFolderResolver().fileTree(),
            nodeEx.context().cache().context()
        );
    }

    /** Reads dedicated WAL segments {@link #FIRST_SEGMENT}..{@link #LAST_SEGMENT} and extracts fields of every record. */
    private static List<Map<String, String>> readSegments(
        String reader,
        NodeFileTree ft,
        @Nullable GridCacheSharedContext<?, ?> cctx
    ) throws Exception {
        IteratorParametersBuilder params = new IteratorParametersBuilder()
            .filesOrDirs(ft.wal(), ft.walArchive())
            .from(new WALPointer(FIRST_SEGMENT, 0, 0))
            .to(new WALPointer(LAST_SEGMENT, Integer.MAX_VALUE, 0))
            .strictBoundsCheck(true);

        if (cctx != null)
            params.sharedContext(cctx);
        else
            params.fileTree(ft);

        List<Map<String, String>> res = new ArrayList<>();

        try (WALIterator it = new IgniteWalIteratorFactory().iterator(params)) {
            for (IgniteBiTuple<WALPointer, WALRecord> tup : it)
                res.add(WalSampleRecordsFactory.fields(tup.get2()));
        }
        catch (Exception e) {
            throw new IgniteCheckedException("Failed to read WAL record #" + res.size() + " by " + reader, e);
        }

        return res;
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

    /** Verifies that every record in the encrypted segments masks cleartext fields when read without keys. */
    private static void assertEncryptedPayloadsMasked(
        List<Map<String, String>> withKeys,
        List<Map<String, String>> withoutKeys
    ) {
        assertEquals("Unexpected record count read without keys on old node", withKeys.size(), withoutKeys.size());

        for (int i = 0; i < withKeys.size(); i++) {
            assertFalse("Encrypted record #" + i + " (" + withKeys.get(i).get("type()") + ") is readable without keys",
                fieldsDiff(withKeys.get(i), withoutKeys.get(i)).isEmpty());
        }
    }

    /** Verifies that every record read by {@code reader} has the same fields as read on the old node. */
    private static void assertSameRecords(
        String reader,
        List<Map<String, String>> readByOld,
        List<Map<String, String>> readByCur
    ) {
        assertFalse("No WAL records were read on the old node", readByOld.isEmpty());

        if (readByOld.size() != readByCur.size()) {
            fail("Record count read by " + reader + " differs from old node [expected=" + readByOld.size() +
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
            fail("Fields of WAL records read by " + reader + " differ from old node:\n" + String.join("\n", diffs));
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
        KeystoreEncryptionSpi encSpi = new KeystoreEncryptionSpi();

        encSpi.setKeyStorePath(AbstractEncryptionTest.KEYSTORE_PATH);
        encSpi.setKeyStorePassword(AbstractEncryptionTest.KEYSTORE_PASSWORD.toCharArray());

        persistent(cfg);

        cfg.setEncryptionSpi(encSpi);
    }

    /** Starts and activates a current-version node on the shared persistent store with keystore encryption. */
    private IgniteEx startCurrentEncryptedNode() throws Exception {
        IgniteConfiguration cfg = getConfiguration(getTestIgniteInstanceName(0));

        persistentEncrypted(cfg);

        IgniteEx node = startGrid(cfg);

        node.cluster().state(ClusterState.ACTIVE);

        return node;
    }
}

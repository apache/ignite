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
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.List;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.cache.query.index.IndexProcessor;
import org.apache.ignite.internal.managers.encryption.EncryptionCacheKeyProvider;
import org.apache.ignite.internal.managers.encryption.GroupKey;
import org.apache.ignite.internal.pagemem.wal.WALIterator;
import org.apache.ignite.internal.pagemem.wal.record.RolloverType;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.processors.cache.GridCacheSharedContext;
import org.apache.ignite.internal.processors.cache.persistence.filename.NodeFileTree;
import org.apache.ignite.internal.processors.cache.persistence.wal.WALPointer;
import org.apache.ignite.internal.processors.cache.persistence.wal.reader.IgniteWalIteratorFactory;
import org.apache.ignite.internal.processors.cache.persistence.wal.reader.IgniteWalIteratorFactory.IteratorParametersBuilder;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteBiTuple;
import org.apache.ignite.spi.encryption.keystore.KeystoreEncryptionSpi;
import org.jetbrains.annotations.Nullable;

import static org.apache.ignite.internal.processors.cache.persistence.snapshot.dump.AbstractCacheDumpTest.encryptionSpi;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/** Owns the dedicated WAL segment range {@code [1..2]} and manages WAL writing, key export, and iterator cleanup. */
final class WalSegments {
    /** Segment zero contains node startup records. */
    private static final long FIRST_SEGMENT = 1L;

    /** Two segments exercise WAL file rollover. */
    private static final long LAST_SEGMENT = FIRST_SEGMENT + 1;

    /** Storage layout for the node's WAL and archive directories. */
    private final NodeFileTree fileTree;

    /** Inclusive first segment index containing test samples. */
    private final long firstSegment;

    /** Inclusive last segment index containing test samples. */
    private final long lastSegment;

    /** */
    private WalSegments(NodeFileTree fileTree, long firstSegment, long lastSegment) {
        this.fileTree = fileTree;
        this.firstSegment = firstSegment;
        this.lastSegment = lastSegment;
    }

    /** @return Dedicated WAL segments {@code [1..2]} resolved in the default work directory for {@code consistentId}. */
    static WalSegments dedicated(String consistentId) throws IgniteCheckedException {
        return new WalSegments(new NodeFileTree(new File(U.defaultWorkDirectory()), consistentId), FIRST_SEGMENT, LAST_SEGMENT);
    }

    /** @return Dedicated WAL segments {@code [1..2]} of the running {@code node}. */
    static WalSegments dedicated(Ignite node) {
        return new WalSegments(((IgniteEx)node).context().pdsFolderResolver().fileTree(), FIRST_SEGMENT, LAST_SEGMENT);
    }

    /** Rolls over before the first sample, in the middle, and after the last to isolate samples from lifecycle records. */
    void write(Ignite node, Collection<WALRecord> walRecords) throws Exception {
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

        assertEquals("Unexpected start segment", firstSegment, firstPtr.index());
        assertEquals("Unexpected end segment", lastSegment, lastPtr.index());
    }

    /** Encrypts the active group key with the node's master key so another JVM can decrypt the WAL offline. */
    static ExportedGroupKey exportGroupKey(Ignite node, String cacheName) {
        IgniteEx nodeEx = (IgniteEx)node;
        int grpId = nodeEx.cachex(cacheName).context().groupId();
        GroupKey grpKey = nodeEx.context().encryption().getActiveKey(grpId);

        assertNotNull("Expected active encryption key for cache: " + cacheName, grpKey);

        byte[] encKey = nodeEx.configuration().getEncryptionSpi().encryptKey(grpKey.key());

        return new ExportedGroupKey(grpId, grpKey.unsignedId(), encKey);
    }

    /** Reads the dedicated segments offline without decryption keys. */
    <T> List<T> readOffline(RecordHandler<T> hnd) throws Exception {
        // StandaloneGridKernalContext does not initialize IndexProcessor, which registers SQL B+tree IOs in PageIO.
        Class.forName(IndexProcessor.class.getName());

        return iterate("WAL without keys", parameters().fileTree(fileTree), hnd);
    }

    /** Reads and decrypts the dedicated segments using the running {@code node}'s context on older releases. */
    <T> List<T> readWithNode(Ignite node, RecordHandler<T> hnd) throws Exception {
        GridCacheSharedContext<?, ?> sctx = ((IgniteEx)node).context().cache().context();

        return iterate("Encrypted WAL with keys", parameters().sharedContext(sctx), hnd);
    }

    /** Reads and decrypts the dedicated segments offline using {@code exportedKey}. */
    <T> List<T> readOfflineWithKey(ExportedGroupKey exportedKey, RecordHandler<T> hnd) throws Exception {
        Class.forName(IndexProcessor.class.getName());

        KeystoreEncryptionSpi encSpi = encryptionSpi();

        encSpi.onBeforeStart();
        encSpi.spiStart(null);

        Throwable primaryErr = null;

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

            return iterate("Encrypted WAL with keys", parameters().fileTree(fileTree).decryption(encSpi, keyProvider), hnd);
        }
        catch (Throwable t) {
            primaryErr = t;

            throw t;
        }
        finally {
            try {
                encSpi.spiStop();
            }
            catch (Throwable stopErr) {
                if (primaryErr != null)
                    primaryErr.addSuppressed(stopErr);
                else
                    throw stopErr;
            }
        }
    }

    /** Passes each decoded record to {@code hnd} while the {@link WALIterator} remains open. */
    private <T> List<T> iterate(String mode, IteratorParametersBuilder params, RecordHandler<T> hnd) throws Exception {
        List<T> res = new ArrayList<>();
        Deque<RecordType> filterTypes = new ArrayDeque<>();

        // Recovery filters records by purpose. DATA_RECORD_V2 and CDC_DATA_RECORD both decode to DataRecord.
        params.filter((type, ptr) -> {
            filterTypes.addLast(type);

            return true;
        });

        try (WALIterator iter = new IgniteWalIteratorFactory().iterator(params)) {
            int idx = 0;

            for (IgniteBiTuple<WALPointer, WALRecord> tup : iter) {
                RecordType filterType = filterTypes.pollFirst();

                assertNotNull("Missing WAL filter type at record #" + idx, filterType);

                res.add(hnd.handle(idx, filterType, tup.get2()));
                idx++;
            }
        }
        catch (Exception e) {
            throw new IgniteCheckedException(mode + " failed after reading " + res.size() + " records", e);
        }

        assertTrue("Unconsumed WAL filter types: " + filterTypes, filterTypes.isEmpty());

        return res;
    }

    /** @return Iterator bounds restricted to {@code [firstSegment..lastSegment]}. */
    private IteratorParametersBuilder parameters() {
        return new IteratorParametersBuilder()
            .filesOrDirs(fileTree.wal(), fileTree.walArchive())
            .from(new WALPointer(firstSegment, 0, 0))
            .to(new WALPointer(lastSegment, Integer.MAX_VALUE, 0))
            .strictBoundsCheck(true);
    }

    /** Callback invoked while the WAL iterator is open. */
    @FunctionalInterface
    interface RecordHandler<T> {
        /** @return Value collected for the record at {@code idx}. */
        T handle(int idx, RecordType filterType, WALRecord rec) throws Exception;
    }

    /** Single-pass reader over WAL segments yielding snapshots while the iterator is open. */
    @FunctionalInterface
    interface SegmentReader {
        /** @return Snapshots collected from the segments. */
        List<WalSnapshot> read(RecordHandler<WalSnapshot> hnd) throws Exception;
    }

    /** Group key encrypted with the writing node's master key, identified by group and unsigned key ID. */
    record ExportedGroupKey(int grpId, int keyId, byte[] encryptedKey) implements Serializable { }
}

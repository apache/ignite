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

package org.apache.ignite.internal.processors.cache.persistence.wal.reader;

import java.io.File;
import java.io.IOException;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BiConsumer;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.internal.managers.encryption.GridEncryptionManager;
import org.apache.ignite.internal.managers.encryption.GroupKeyEncrypted;
import org.apache.ignite.internal.pagemem.PageIdUtils;
import org.apache.ignite.internal.pagemem.PageUtils;
import org.apache.ignite.internal.pagemem.store.PageStore;
import org.apache.ignite.internal.pagemem.wal.WALIterator;
import org.apache.ignite.internal.pagemem.wal.record.MasterKeyChangeRecordV2;
import org.apache.ignite.internal.pagemem.wal.record.MetastoreDataRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.processors.cache.GridCacheSharedContext;
import org.apache.ignite.internal.processors.cache.GridLocalConfigManager;
import org.apache.ignite.internal.processors.cache.IncompleteObject;
import org.apache.ignite.internal.processors.cache.StoredCacheData;
import org.apache.ignite.internal.processors.cache.persistence.checkpoint.CheckpointMarkersStorage;
import org.apache.ignite.internal.processors.cache.persistence.checkpoint.CheckpointStatus;
import org.apache.ignite.internal.processors.cache.persistence.file.FileIO;
import org.apache.ignite.internal.processors.cache.persistence.file.FileIODecorator;
import org.apache.ignite.internal.processors.cache.persistence.file.FileIOFactory;
import org.apache.ignite.internal.processors.cache.persistence.file.FilePageStore;
import org.apache.ignite.internal.processors.cache.persistence.file.FileVersionCheckingFactory;
import org.apache.ignite.internal.processors.cache.persistence.filename.NodeFileTree;
import org.apache.ignite.internal.processors.cache.persistence.metastorage.MetastorageLeafIO;
import org.apache.ignite.internal.processors.cache.persistence.metastorage.MetastorageTree;
import org.apache.ignite.internal.processors.cache.persistence.metastorage.ReadOnlyMetastorage;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.AbstractDataPageIO;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.BPlusMetaIO;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.DataPagePayload;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.PageIO;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.PagePartitionMetaIO;
import org.apache.ignite.internal.processors.cache.persistence.wal.FileDescriptor;
import org.apache.ignite.internal.processors.cache.persistence.wal.WALPointer;
import org.apache.ignite.internal.processors.cache.persistence.wal.reader.IgniteWalIteratorFactory.IteratorParametersBuilder;
import org.apache.ignite.internal.util.GridUnsafe;
import org.apache.ignite.internal.util.typedef.T2;
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteBiTuple;
import org.apache.ignite.marshaller.jdk.JdkMarshaller;
import org.apache.ignite.spi.IgniteSpiException;
import org.apache.ignite.spi.encryption.EncryptionSpi;
import org.jetbrains.annotations.Nullable;

import static org.apache.ignite.internal.managers.encryption.GridEncryptionManager.ENCRYPTION_KEYS_PREFIX;
import static org.apache.ignite.internal.managers.encryption.GridEncryptionManager.MASTER_KEY_NAME_PREFIX;
import static org.apache.ignite.internal.pagemem.PageIdAllocator.FLAG_AUX;
import static org.apache.ignite.internal.processors.cache.persistence.metastorage.MetaStorage.METASTORE_PARTITION;
import static org.apache.ignite.internal.processors.cache.persistence.metastorage.MetaStorage.OLD_METASTORE_PARTITION;

/**
 * Loads cache group encryption keys for {@link StandaloneGridKernalContext} without starting a node or modifying files.
 */
class StandaloneEncryptionKeysLoader {
    /**
     * Populates {@code kctx.encryption()} from checkpointed {@code MetaStorage}, post-checkpoint WAL records, and
     * snapshot cache configuration files.
     *
     * @param kctx Standalone kernal context with started {@link GridEncryptionManager}.
     * @param ft Node file tree, if available.
     * @param pageSize Page size.
     * @param ioFactory File I/O factory.
     * @param walFiles Resolved WAL files passed to the reader, if any.
     * @throws IgniteCheckedException If key loading failed.
     */
    static void loadKeys(
        StandaloneGridKernalContext kctx,
        @Nullable NodeFileTree ft,
        int pageSize,
        FileIOFactory ioFactory,
        @Nullable List<FileDescriptor> walFiles
    ) throws IgniteCheckedException {
        GridEncryptionManager encMgr = kctx.encryption();

        if (encMgr == null)
            return;

        IgniteLogger log = kctx.log(StandaloneEncryptionKeysLoader.class);
        JdkMarshaller marsh = kctx.marshallerContext().jdkMarshaller();
        FileIOFactory roIoFactory = readOnlyIoFactory(ioFactory);
        int persistedPageSize = resolvePersistedPageSize(ft, roIoFactory);
        int storePageSize = persistedPageSize != 0 ? persistedPageSize : pageSize;

        NavigableMap<String, byte[]> metaEntries = new TreeMap<>();
        WALPointer walFrom = IteratorParametersBuilder.DFLT_LOW_BOUND;

        if (ft != null)
            walFrom = readCheckpointedMetaStorage(ft, storePageSize, roIoFactory, log, metaEntries);

        readWalEncryptionUpdates(kctx, marsh, ft, storePageSize, roIoFactory, walFrom, walFiles, log, metaEntries);

        if (!metaEntries.isEmpty())
            encMgr.onReadyForRead(new MapReadOnlyMetastorage(metaEntries, marsh));

        if (ft != null)
            readSnapshotCacheConfigKeys(kctx, ft, marsh, log);
    }

    /**
     * Resolves page size from persisted {@link FilePageStore} headers in {@code ft}, if present.
     *
     * @param ft Node file tree.
     * @param ioFactory File I/O factory.
     * @return Persisted page size, or {@code 0} if no readable partition file exists on disk.
     */
    static int resolvePersistedPageSize(@Nullable NodeFileTree ft, FileIOFactory ioFactory) {
        if (ft == null)
            return 0;

        File metaFile = metaStorageFile(ft);

        if (metaFile != null) {
            int pageSize = readFilePageSize(metaFile, ioFactory);

            if (pageSize != 0)
                return pageSize;
        }

        for (File cacheDir : ft.existingCacheDirsWithoutMeta()) {
            File[] partFiles = cacheDir.listFiles(NodeFileTree::partitionFile);

            if (partFiles == null)
                continue;

            for (File partFile : partFiles) {
                int pageSize = readFilePageSize(partFile, ioFactory);

                if (pageSize != 0)
                    return pageSize;
            }
        }

        return 0;
    }

    /**
     * Reads encryption entries from checkpointed {@code MetaStorage} B+tree on disk.
     *
     * @return Checkpoint start pointer for scanning subsequent WAL records, or
     *      {@link IteratorParametersBuilder#DFLT_LOW_BOUND} if no finished checkpoint exists on disk.
     */
    private static WALPointer readCheckpointedMetaStorage(
        NodeFileTree ft,
        int pageSize,
        FileIOFactory roIoFactory,
        IgniteLogger log,
        Map<String, byte[]> metaEntries
    ) throws IgniteCheckedException {
        File metaFile = metaStorageFile(ft);

        if (metaFile == null)
            return IteratorParametersBuilder.DFLT_LOW_BOUND;

        int partId = NodeFileTree.partId(metaFile);
        CheckpointStatus cpStatus = CheckpointMarkersStorage.readCheckpointStatus(ft, roIoFactory, log);

        FileVersionCheckingFactory storeFactory = new FileVersionCheckingFactory(roIoFactory, roIoFactory, () -> pageSize);
        PageStore store = storeFactory.createPageStore(PageStore.TYPE_DATA, metaFile::toPath, val -> {});

        ByteBuffer leafBuf = ByteBuffer.allocateDirect(pageSize).order(ByteOrder.nativeOrder());
        ByteBuffer dataBuf = ByteBuffer.allocateDirect(pageSize).order(ByteOrder.nativeOrder());

        try {
            store.ensure();

            long leafAddr = GridUnsafe.bufferAddress(leafBuf);
            long partMetaId = PageIdUtils.pageId(partId, FLAG_AUX, 0);

            if (!readPage(store, partMetaId, leafBuf) || PageIO.getType(leafAddr) != PageIO.T_PART_META)
                return IteratorParametersBuilder.DFLT_LOW_BOUND;

            PagePartitionMetaIO partMetaIo = PageIO.getPageIO(leafAddr);
            long treeRoot = partMetaIo.getTreeRoot(leafAddr);

            if (treeRoot == 0 || !readPage(store, treeRoot, leafBuf) || PageIO.getType(leafAddr) != PageIO.T_BPLUS_META)
                return IteratorParametersBuilder.DFLT_LOW_BOUND;

            BPlusMetaIO bplusMeta = PageIO.getPageIO(leafAddr);

            if (bplusMeta.getLevelsCount(leafAddr) > 0) {
                long leafId = bplusMeta.getFirstPageId(leafAddr, 0);
                Set<Long> visited = new HashSet<>();

                while (leafId != 0 && visited.add(leafId)) {
                    if (!readPage(store, leafId, leafBuf) || PageIO.getType(leafAddr) != PageIO.T_DATA_REF_METASTORAGE_LEAF)
                        break;

                    MetastorageLeafIO leafIo = PageIO.getPageIO(leafAddr);
                    int cnt = leafIo.getCount(leafAddr);

                    for (int i = 0; i < cnt; i++) {
                        String key = readKey(store, leafIo, leafAddr, i, dataBuf, pageSize);

                        if (GridEncryptionManager.isEncryptionMetastorageKey(key))
                            metaEntries.put(key, readRow(store, leafIo.getLink(leafAddr, i), dataBuf, pageSize));
                    }

                    leafId = leafIo.getForward(leafAddr);
                }
            }

            boolean finishedCp = !cpStatus.needRestoreMemory()
                && !CheckpointStatus.NULL_UUID.equals(cpStatus.cpStartId)
                && !CheckpointStatus.NULL_PTR.equals(cpStatus.startPtr);

            return finishedCp ? cpStatus.startPtr : IteratorParametersBuilder.DFLT_LOW_BOUND;
        }
        catch (Exception e) {
            log.warning("Failed to read checkpointed MetaStorage offline; falling back to WAL scan [file=" + metaFile + ']', e);

            metaEntries.clear();

            return IteratorParametersBuilder.DFLT_LOW_BOUND;
        }
        finally {
            GridUnsafe.cleanDirectBuffer(leafBuf);
            GridUnsafe.cleanDirectBuffer(dataBuf);

            store.stop(false);
        }
    }

    /** Reads a key from {@code leafIo} at item {@code idx}. */
    private static String readKey(
        PageStore store,
        MetastorageLeafIO leafIo,
        long leafAddr,
        int idx,
        ByteBuffer dataBuf,
        int pageSize
    ) throws IgniteCheckedException {
        int off = leafIo.offset(idx);
        int len = PageUtils.getShort(leafAddr, off + 8);

        if (len > MetastorageTree.MAX_KEY_LEN) {
            long keyLink = PageUtils.getLong(leafAddr, off + 10);

            return new String(readRow(store, keyLink, dataBuf, pageSize));
        }

        return new String(PageUtils.getBytes(leafAddr, off + 10, len));
    }

    /** Reads a linked row payload from {@code MetaStorage} data pages. */
    private static byte[] readRow(
        PageStore store,
        long link,
        ByteBuffer dataBuf,
        int pageSize
    ) throws IgniteCheckedException {
        long dataAddr = GridUnsafe.bufferAddress(dataBuf);
        long nextLink = link;
        IncompleteObject<?> incomplete = null;
        int size = 0;
        boolean first = true;

        do {
            long pageId = PageIdUtils.pageId(nextLink);

            if (!readPage(store, pageId, dataBuf))
                throw new IgniteCheckedException("MetaStorage data page is missing [pageId=" + U.hexLong(pageId) + ']');

            AbstractDataPageIO<?> io = PageIO.getPageIO(dataAddr);
            DataPagePayload data = io.readPayload(dataAddr, PageIdUtils.itemId(nextLink), pageSize);

            nextLink = data.nextLink();

            if (first) {
                if (nextLink == 0) {
                    long payloadAddr = dataAddr + data.offset();

                    return PageUtils.getBytes(payloadAddr, 4, PageUtils.getInt(payloadAddr, 0));
                }

                first = false;
            }

            dataBuf.position(data.offset());
            dataBuf.limit(data.offset() + data.payloadSize());

            if (size == 0) {
                if (dataBuf.remaining() >= 4 && incomplete == null) {
                    size = dataBuf.getInt();
                    incomplete = new IncompleteObject<>(new byte[size]);
                }
                else {
                    if (incomplete == null)
                        incomplete = new IncompleteObject<>(new byte[4]);

                    incomplete.readData(dataBuf);

                    if (incomplete.isReady()) {
                        size = ByteBuffer.wrap(incomplete.data()).order(dataBuf.order()).getInt();
                        incomplete = new IncompleteObject<>(new byte[size]);
                    }
                }
            }

            if (size != 0 && dataBuf.remaining() > 0)
                incomplete.readData(dataBuf);
        }
        while (nextLink != 0);

        return incomplete.data();
    }

    /** Reads {@code pageId} from {@code store} into {@code buf} if it lies within the store bounds. */
    private static boolean readPage(PageStore store, long pageId, ByteBuffer buf) throws IgniteCheckedException {
        if (PageIdUtils.pageIndex(pageId) >= store.pages())
            return false;

        buf.clear();

        return store.read(pageId, buf, false);
    }

    /** Scans WAL files in segment-index order for post-checkpoint encryption metadata updates. */
    private static void readWalEncryptionUpdates(
        StandaloneGridKernalContext kctx,
        JdkMarshaller marsh,
        @Nullable NodeFileTree ft,
        int pageSize,
        FileIOFactory roIoFactory,
        WALPointer walFrom,
        @Nullable List<FileDescriptor> walFiles,
        IgniteLogger log,
        Map<String, byte[]> metaEntries
    ) {
        List<File> sources = walSources(ft, walFiles);

        if (sources.isEmpty())
            return;

        EncryptionSpi encSpi = kctx.config().getEncryptionSpi();

        StandaloneIgniteCacheDatabaseSharedManager dbMgr = new StandaloneIgniteCacheDatabaseSharedManager(kctx);
        dbMgr.setPageSize(pageSize);

        GridCacheSharedContext<?, ?> sctx = GridCacheSharedContext.builder()
            .setDatabaseManager(dbMgr)
            .build(kctx, null);

        IteratorParametersBuilder params = new IteratorParametersBuilder()
            .log(log)
            .sharedContext(sctx)
            .filesOrDirs(sources.toArray(new File[0]))
            .pageSize(pageSize)
            .ioFactory(roIoFactory)
            .from(walFrom)
            .filter((type, ptr) -> type == RecordType.METASTORE_DATA_RECORD
                || type == RecordType.MASTER_KEY_CHANGE_RECORD_V2);

        try (WALIterator it = new IgniteWalIteratorFactory(log).iterator(params)) {
            for (IgniteBiTuple<WALPointer, WALRecord> tup : it) {
                WALRecord rec = tup.get2();

                if (rec instanceof MasterKeyChangeRecordV2 mkRec) {
                    if (canLoadMasterKey(encSpi, mkRec.getMasterKeyName()))
                        applyMasterKeyChange(mkRec, marsh, metaEntries);
                }
                else if (rec instanceof MetastoreDataRecord metaRec) {
                    String key = metaRec.key();

                    if (!GridEncryptionManager.isEncryptionMetastorageKey(key))
                        continue;

                    byte[] val = metaRec.value();

                    if (val == null) {
                        metaEntries.remove(key);

                        continue;
                    }

                    if (MASTER_KEY_NAME_PREFIX.equals(key)) {
                        String mkName = marsh.unmarshal(val, U.gridClassLoader());

                        if (canLoadMasterKey(encSpi, mkName))
                            metaEntries.put(key, val);
                    }
                    else
                        metaEntries.put(key, val);
                }
            }
        }
        catch (Exception e) {
            log.warning("Failed to scan WAL segments for encryption keys offline [sources=" + sources + ']', e);
        }
    }

    /** @return WAL directories and files to scan, preferring work WAL over archive on duplicate segment index. */
    private static List<File> walSources(@Nullable NodeFileTree ft, @Nullable List<FileDescriptor> walFiles) {
        List<File> sources = new ArrayList<>();

        if (ft != null) {
            if (ft.wal().exists())
                sources.add(ft.wal());

            if (ft.walArchive().exists())
                sources.add(ft.walArchive());
        }

        if (walFiles != null) {
            for (FileDescriptor desc : walFiles)
                sources.add(desc.file());
        }

        return sources;
    }

    /** Replaces master key name and group keys in {@code metaEntries} with the re-encrypted snapshot from {@code rec}. */
    private static void applyMasterKeyChange(
        MasterKeyChangeRecordV2 rec,
        JdkMarshaller marsh,
        Map<String, byte[]> metaEntries
    ) throws IgniteCheckedException {
        metaEntries.keySet().removeIf(GridEncryptionManager::isGroupEncryptionMetastorageKey);
        metaEntries.put(MASTER_KEY_NAME_PREFIX, marsh.marshal(rec.getMasterKeyName()));

        Map<Integer, List<GroupKeyEncrypted>> keysByGrp = new HashMap<>();

        for (T2<Integer, GroupKeyEncrypted> entry : rec.getGrpKeys())
            keysByGrp.computeIfAbsent(entry.getKey(), id -> new ArrayList<>()).add(entry.getValue());

        for (Map.Entry<Integer, List<GroupKeyEncrypted>> entry : keysByGrp.entrySet())
            metaEntries.put(ENCRYPTION_KEYS_PREFIX + entry.getKey(), marsh.marshal((Serializable)entry.getValue()));
    }

    /** @return {@code True} if {@code encSpi} can load {@code masterKeyName}, restoring the previous key name afterwards. */
    private static boolean canLoadMasterKey(EncryptionSpi encSpi, @Nullable String masterKeyName) {
        if (masterKeyName == null)
            return false;

        String prev = encSpi.getMasterKeyName();

        try {
            encSpi.setMasterKeyName(masterKeyName);

            return true;
        }
        catch (IgniteSpiException e) {
            return false;
        }
        finally {
            if (prev != null && !prev.equals(encSpi.getMasterKeyName())) {
                try {
                    encSpi.setMasterKeyName(prev);
                }
                catch (IgniteSpiException ignored) {
                    // No-op.
                }
            }
        }
    }

    /** Loads initial group keys from snapshot {@code cache_data.dat} files if not already present in {@code MetaStorage}. */
    private static void readSnapshotCacheConfigKeys(
        StandaloneGridKernalContext kctx,
        NodeFileTree ft,
        JdkMarshaller marsh,
        IgniteLogger log
    ) {
        GridEncryptionManager encMgr = kctx.encryption();

        for (File cacheDir : ft.existingCacheDirsWithoutMeta()) {
            for (File cfgFile : NodeFileTree.existingCacheConfigFiles(cacheDir)) {
                try {
                    StoredCacheData cacheData = GridLocalConfigManager.readCacheData(cfgFile, marsh, kctx.config());
                    GroupKeyEncrypted grpKey = cacheData.groupKeyEncrypted();

                    if (grpKey == null)
                        continue;

                    int grpId = CU.cacheGroupId(cacheData.config());

                    if (encMgr.getActiveKey(grpId) == null)
                        encMgr.setInitialGroupKey(grpId, grpKey.key(), grpKey.id());
                }
                catch (Exception e) {
                    log.warning("Failed to read encryption key from cache configuration file [file=" + cfgFile + ']', e);
                }
            }
        }
    }

    /** @return Existing non-empty {@code MetaStorage} partition file, or {@code null} if absent. */
    @Nullable private static File metaStorageFile(NodeFileTree ft) {
        File partFile = ft.metaStoragePartition(METASTORE_PARTITION);

        if (!partFile.exists())
            partFile = ft.metaStoragePartition(OLD_METASTORE_PARTITION);

        return partFile.exists() && partFile.length() >= FilePageStore.HEADER_SIZE ? partFile : null;
    }

    /** @return Validated page size from {@code partFile}'s {@link FilePageStore} header, or {@code 0} if unreadable. */
    private static int readFilePageSize(File partFile, FileIOFactory ioFactory) {
        if (!partFile.exists() || partFile.length() < FilePageStore.HEADER_SIZE)
            return 0;

        try (FileIO fileIo = ioFactory.create(partFile, StandardOpenOption.READ)) {
            if (fileIo.size() < FilePageStore.HEADER_SIZE)
                return 0;

            ByteBuffer hdr = ByteBuffer.allocate(FilePageStore.HEADER_SIZE).order(ByteOrder.nativeOrder());

            fileIo.readFully(hdr);
            hdr.rewind();

            hdr.getLong(); // Signature.
            hdr.getInt(); // Version.
            hdr.get(); // Store type.

            int pageSize = hdr.getInt();

            return pageSize >= 1024 && pageSize <= 16 * 1024 && U.isPow2(pageSize) ? pageSize : 0;
        }
        catch (IOException ignored) {
            return 0;
        }
    }

    /** Wraps {@code ioFactory} so files are opened strictly read-only and {@code force()} never writes to disk. */
    private static FileIOFactory readOnlyIoFactory(FileIOFactory ioFactory) {
        return (file, modes) -> new FileIODecorator(ioFactory.create(file, StandardOpenOption.READ)) {
            @Override public void force() {
                // Read-only offline access.
            }

            @Override public void force(boolean withMetadata) {
                // Read-only offline access.
            }
        };
    }

    /** In-memory {@link ReadOnlyMetastorage} view over raw serialized {@code MetaStorage} entries. */
    private static class MapReadOnlyMetastorage implements ReadOnlyMetastorage {
        /** Raw entries sorted by key. */
        private final NavigableMap<String, byte[]> entries;

        /** Marshaller. */
        private final JdkMarshaller marsh;

        /** */
        private MapReadOnlyMetastorage(NavigableMap<String, byte[]> entries, JdkMarshaller marsh) {
            this.entries = entries;
            this.marsh = marsh;
        }

        /** {@inheritDoc} */
        @Override public Serializable read(String key) throws IgniteCheckedException {
            byte[] raw = entries.get(key);

            return raw == null ? null : marsh.unmarshal(raw, U.gridClassLoader());
        }

        /** {@inheritDoc} */
        @Override public byte[] readRaw(String key) {
            return entries.get(key);
        }

        /** {@inheritDoc} */
        @Override public void iterate(
            String keyPrefix,
            BiConsumer<String, ? super Serializable> cb,
            boolean unmarshal
        ) throws IgniteCheckedException {
            for (Map.Entry<String, byte[]> e : entries.tailMap(keyPrefix).entrySet()) {
                if (!e.getKey().startsWith(keyPrefix))
                    break;

                Serializable val = unmarshal ? marsh.unmarshal(e.getValue(), U.gridClassLoader()) : e.getValue();

                cb.accept(e.getKey(), val);
            }
        }
    }
}

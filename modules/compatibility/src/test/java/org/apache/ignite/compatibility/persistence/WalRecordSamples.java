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

import java.io.Serializable;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.nio.BufferOverflowException;
import java.nio.ByteBuffer;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.pagemem.FullPageId;
import org.apache.ignite.internal.pagemem.wal.record.CacheState;
import org.apache.ignite.internal.pagemem.wal.record.DataEntry;
import org.apache.ignite.internal.pagemem.wal.record.DataRecord;
import org.apache.ignite.internal.pagemem.wal.record.PageSnapshot;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.pagemem.wal.record.WalRecordCacheGroupAware;
import org.apache.ignite.internal.pagemem.wal.record.delta.PartitionMetaStateRecord;
import org.apache.ignite.internal.processors.cache.CacheObject;
import org.apache.ignite.internal.processors.cache.CacheObjectContext;
import org.apache.ignite.internal.processors.cache.GridCacheContext;
import org.apache.ignite.internal.processors.cache.GridCacheOperation;
import org.apache.ignite.internal.processors.cache.GridCacheSharedContext;
import org.apache.ignite.internal.processors.cache.KeyCacheObject;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.BPlusIO;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.IOVersions;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.PageIO;
import org.apache.ignite.internal.processors.cache.persistence.wal.WALPointer;
import org.apache.ignite.internal.processors.cache.persistence.wal.serializer.RecordSerializer;
import org.apache.ignite.internal.processors.cache.persistence.wal.serializer.RecordSerializerFactoryImpl;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersionEx;
import org.apache.ignite.internal.processors.cacheobject.IgniteCacheObjectProcessor;
import org.apache.ignite.internal.util.GridUnsafe;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteBiTuple;
import org.apache.ignite.lang.IgniteProductVersion;
import org.jetbrains.annotations.Nullable;

import static org.apache.ignite.compatibility.persistence.WalRecordFields.HAS_ENCRYPTED_ENTRIES;
import static org.apache.ignite.compatibility.persistence.WalRecordFields.IGNITE_PKG;
import static org.apache.ignite.compatibility.persistence.WalRecordFields.PARTITION_STATE;
import static org.apache.ignite.compatibility.persistence.WalRecordFields.instanceFields;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Discovers WAL record classes and polymorphic field formats in the writing JVM, probes candidates before
 * touching the WAL, and verifies that all required record types, enums, and encrypted placeholders are read back.
 */
class WalRecordSamples {
    /**
     * The three B+tree constructors throw. The reader creates {@code ENCRYPTED_RECORD} when keys are missing.
     * The tested releases write {@code MASTER_KEY_CHANGE_RECORD_V2} for master key changes.
     */
    static final Set<String> NOT_WRITTEN = Set.of(
        "BTREE_FORWARD_PAGE_SPLIT", "BTREE_PAGE_INNER_REPLACE", "BTREE_PAGE_MERGE", "ENCRYPTED_RECORD", "MASTER_KEY_CHANGE_RECORD");

    /** Cache operations that {@link DataEntry} forbids in the WAL. */
    static final EnumSet<GridCacheOperation> NOT_WRITTEN_OPS = EnumSet.of(
        GridCacheOperation.TRANSFORM, GridCacheOperation.RELOAD, GridCacheOperation.NOOP);

    /** Allowed WAL cache operations in deterministic order. */
    private static final List<GridCacheOperation> WAL_OPS = List.copyOf(EnumSet.complementOf(NOT_WRITTEN_OPS));

    /** Synthetic field path key for checking {@link DataEntry#op()} across decoded entries. */
    private static final String ENTRY_OP_SUFFIX = ".op";

    /** Entries per sample collection. */
    private static final int ELEM_CNT = 2;

    /** Default length for generic {@code byte[]} fields unrelated to page size or B+tree rows. */
    private static final int BYTES_LEN = 8;

    /** Instance fields of {@link WALRecord} that serializer probing mutates and must restore. */
    private static final List<Field> WAL_HEADER_FIELDS = Arrays.stream(WALRecord.class.getDeclaredFields())
        .filter(fld -> !Modifier.isStatic(fld.getModifiers()))
        .peek(fld -> fld.setAccessible(true))
        .toList();

    /** */
    private final IgniteEx node;

    /** */
    private final String nodeVer;

    /** */
    private final GridCacheContext<?, ?> ctx;

    /** Serializer of the writing node used to probe candidates in an isolated buffer before logging to WAL. */
    private final RecordSerializer probeSerializer;

    /** Sorted non-test Ignite core classes available in the writing JVM. */
    private final List<Class<?>> coreClasses;

    /** Monotonic counter producing deterministic values and distinct page IDs without retries or wall clock. */
    private int seq;

    /** Required record types determined before candidate filtering. */
    private final Set<RecordType> requiredTypes = EnumSet.noneOf(RecordType.class);

    /** Required enum constants per record type and field path, determined before candidate filtering. */
    private final Map<RecordType, Map<String, Set<String>>> requiredEnums = new EnumMap<>(RecordType.class);

    /** Accepted samples in WAL write order. */
    private final List<Sample> samples = new ArrayList<>();

    /** Diagnostic reasons for polymorphic candidates rejected during validation or serializer probing. */
    private final List<String> rejectedCandidates = new ArrayList<>();

    /** */
    private WalRecordSamples(Ignite node, String cacheName) throws Exception {
        this.node = (IgniteEx)node;
        nodeVer = this.node.version().toString();
        ctx = this.node.cachex(cacheName).context();

        GridCacheSharedContext<?, ?> sctx = this.node.context().cache().context();
        probeSerializer = new RecordSerializerFactoryImpl(sctx).createSerializer(sctx.wal().serializerVersion());
        coreClasses = loadCoreClasses();
    }

    /** @return Generated and probed WAL sample set for {@code cacheName} on {@code node}. */
    static WalRecordSamples create(Ignite node, String cacheName) throws Exception {
        WalRecordSamples res = new WalRecordSamples(node, cacheName);

        res.buildSamples();

        return res;
    }

    /** @return Records in WAL write order. */
    List<WALRecord> records() {
        return samples.stream().map(Sample::record).toList();
    }

    /**
     * Verifies the records read back from WAL against the pre-selection obligations and encryption expectations.
     *
     * @param read Snapshots read back from the WAL segments.
     * @param encryptedWithoutKeys {@code true} when an encrypted WAL was read without decryption keys.
     * @return Named snapshots in WAL order for cross-version comparison.
     */
    List<NamedRecord> verifyRead(List<Map<String, String>> read, boolean encryptedWithoutKeys) {
        assertEquals("WAL reader returned a different number of records than were written", samples.size(), read.size());

        Map<String, List<Map<String, String>>> byFilterType = new HashMap<>();
        List<NamedRecord> named = new ArrayList<>(samples.size());

        for (int i = 0; i < samples.size(); i++) {
            Sample sample = samples.get(i);
            Map<String, String> fields = read.get(i);
            String sampleRef = "#" + i + " (" + sample.name() + ")";

            assertEquals("Unexpected WAL filter type at " + sampleRef, sample.type().name(), fields.get("filterType"));

            boolean encRec = "ENCRYPTED_RECORD".equals(fields.get("type()"));
            boolean encEntries = Boolean.parseBoolean(fields.get(HAS_ENCRYPTED_ENTRIES));

            if (encryptedWithoutKeys) {
                assertEquals("Unexpected whole-record encryption state at " + sampleRef, sample.wholeRecordEncrypted(), encRec);
                assertEquals("Unexpected data-entry encryption state at " + sampleRef, sample.entriesEncrypted(), encEntries);
            }
            else {
                assertFalse("Unexpected undecrypted ENCRYPTED_RECORD at " + sampleRef, encRec);
                assertFalse("Unexpected undecrypted data entries at " + sampleRef, encEntries);
            }

            byFilterType.computeIfAbsent(sample.type().name(), k -> new ArrayList<>()).add(fields);
            named.add(new NamedRecord(sample.name(), fields));
        }

        List<RecordType> missingTypes = requiredTypes.stream()
            .filter(type -> !byFilterType.containsKey(type.name()))
            .toList();

        assertTrue("Required WAL record types are missing from read segments: " + missingTypes, missingTypes.isEmpty());

        if (!encryptedWithoutKeys)
            verifyRequiredEnums(byFilterType);

        return named;
    }

    /** */
    private void verifyRequiredEnums(Map<String, List<Map<String, String>>> byFilterType) {
        for (Map.Entry<RecordType, Map<String, Set<String>>> typeEntry : requiredEnums.entrySet()) {
            RecordType type = typeEntry.getKey();
            List<Map<String, String>> recs = byFilterType.getOrDefault(type.name(), List.of());

            for (Map.Entry<String, Set<String>> fldEntry : typeEntry.getValue().entrySet()) {
                String fldPath = fldEntry.getKey();
                Set<String> actual;

                if (ENTRY_OP_SUFFIX.equals(fldPath)) {
                    actual = recs.stream()
                        .flatMap(m -> m.entrySet().stream())
                        .filter(e -> e.getKey().endsWith(ENTRY_OP_SUFFIX))
                        .map(Map.Entry::getValue)
                        .collect(Collectors.toSet());
                }
                else {
                    actual = recs.stream()
                        .map(m -> m.get(fldPath))
                        .filter(Objects::nonNull)
                        .collect(Collectors.toSet());
                }

                Set<String> missing = new TreeSet<>(fldEntry.getValue());
                missing.removeAll(actual);

                assertTrue("Missing required enum constants in read WAL records [ver=" + nodeVer +
                    ", type=" + type + ", field=" + fldPath + ", missing=" + missing + ']', missing.isEmpty());
            }
        }
    }

    /** Defines obligations first, then selects and probes variants for every writable record class. */
    private void buildSamples() throws Exception {
        Map<RecordType, Class<? extends WALRecord>> recClasses = sampleRecordClasses(coreClasses);

        for (Map.Entry<RecordType, Class<? extends WALRecord>> e : recClasses.entrySet()) {
            RecordType type = e.getKey();
            Class<? extends WALRecord> cls = e.getValue();

            // The CDC_DATA_RECORD reader expects plain entries. The unencrypted WAL test covers this type.
            if (ctx.config().isEncryptionEnabled() && type == RecordType.CDC_DATA_RECORD)
                continue;

            RecordType expectedType = expectedFilterType(type);

            requiredTypes.add(expectedType);
            registerRequiredEnums(expectedType, cls);
        }

        List<AcceptedCandidate<KeyCacheObject>> keyCandidates = null;
        List<AcceptedCandidate<CacheObject>> valCandidates = null;

        for (Map.Entry<RecordType, Class<? extends WALRecord>> e : recClasses.entrySet()) {
            RecordType type = e.getKey();
            Class<? extends WALRecord> cls = e.getValue();

            if (ctx.config().isEncryptionEnabled() && type == RecordType.CDC_DATA_RECORD)
                continue;

            int before = samples.size();

            if (DataRecord.class.isAssignableFrom(cls)) {
                if (keyCandidates == null) {
                    keyCandidates = selectKeyCacheObjects(type, cls.asSubclass(DataRecord.class));
                    valCandidates = selectCacheObjects(type, cls.asSubclass(DataRecord.class), keyCandidates.get(0).val());
                }

                addDataRecordSamples(type, cls.asSubclass(DataRecord.class), keyCandidates, valCandidates);
            }
            else
                addRecordSamples(type, cls);

            if (samples.size() == before)
                fail("No valid WAL sample was generated for required type [ver=" + nodeVer + ", type=" + type + ']');
        }

        node.log().info("Generated WAL compatibility samples [ver=" + nodeVer +
            ", encrypted=" + ctx.config().isEncryptionEnabled() +
            ", total=" + samples.size() +
            ", variants=" + samples.stream().map(Sample::name).filter(n -> n.contains("[")).toList() +
            ", rejected=" + rejectedCandidates + ']');
    }

    /** Records every enum constant that must appear in the decoded WAL records for {@code type}. */
    private void registerRequiredEnums(RecordType type, Class<? extends WALRecord> cls) {
        Map<String, Set<String>> byField = new LinkedHashMap<>();

        for (Field fld : instanceFields(cls)) {
            if (fld.getType().isEnum())
                byField.put(fld.getName(), enumNames(fld.getType()));
        }

        if (cls == PartitionMetaStateRecord.class)
            byField.put(PARTITION_STATE, enumNames(GridDhtPartitionState.class));

        if (DataRecord.class.isAssignableFrom(cls))
            byField.put(ENTRY_OP_SUFFIX, WAL_OPS.stream().map(Enum::name).collect(Collectors.toCollection(LinkedHashSet::new)));

        if (!byField.isEmpty())
            requiredEnums.put(type, byField);
    }

    /** @return Constant names of {@code enumCls} in declaration order. */
    private static Set<String> enumNames(Class<?> enumCls) {
        Set<String> names = new LinkedHashSet<>();

        for (Object constant : enumCls.getEnumConstants())
            names.add(((Enum<?>)constant).name());

        return names;
    }

    /** @return One concrete class per record type that the test writes directly. */
    static Map<RecordType, Class<? extends WALRecord>> sampleRecordClasses() throws Exception {
        return sampleRecordClasses(loadCoreClasses());
    }

    /** @return One concrete class per record type discovered among {@code classes}. */
    private static Map<RecordType, Class<? extends WALRecord>> sampleRecordClasses(List<Class<?>> classes) {
        Map<RecordType, Class<? extends WALRecord>> res = new EnumMap<>(RecordType.class);

        for (Class<?> raw : classes) {
            if (!WALRecord.class.isAssignableFrom(raw) || Modifier.isAbstract(raw.getModifiers()))
                continue;

            Class<? extends WALRecord> cls = raw.asSubclass(WALRecord.class);
            RecordType type;

            try {
                type = ((WALRecord)GridUnsafe.allocateInstance(cls)).type();
            }
            catch (InstantiationException e) {
                throw new IgniteException(e);
            }

            // FilteredRecord.type() returns null.
            if (type == null || NOT_WRITTEN.contains(type.name()))
                continue;

            Class<? extends WALRecord> prev = res.put(type, cls);

            if (prev != null) {
                throw new IgniteException("Duplicate WAL record classes for type [type=" + type +
                    ", first=" + prev.getName() + ", second=" + cls.getName() + ']');
            }
        }

        // The WAL manager writes these records at segment boundaries.
        res.remove(RecordType.HEADER_RECORD);
        res.remove(RecordType.SWITCH_SEGMENT_RECORD);

        return res;
    }

    /**
     * Scans only non-test Ignite core and binary code sources in sorted order so discovery is reproducible
     * across shaded release JARs and unshaded local module directories.
     */
    private static List<Class<?>> loadCoreClasses() throws Exception {
        Set<Path> sources = new LinkedHashSet<>();

        for (Class<?> anchor : List.of(
            WALRecord.class,
            CacheObject.class,
            Class.forName("org.apache.ignite.internal.binary.BinaryObjectImpl", false, WALRecord.class.getClassLoader())
        ))
            sources.add(Path.of(anchor.getProtectionDomain().getCodeSource().getLocation().toURI()));

        Set<String> names = new TreeSet<>();
        String ext = ".class";

        for (Path src : sources) {
            try (FileSystem jar = Files.isDirectory(src) ? null : FileSystems.newFileSystem(src)) {
                Path root = jar == null ? src : jar.getPath("/");

                try (Stream<Path> files = Files.walk(root)) {
                    files.map(file -> root.relativize(file).toString().replace(root.getFileSystem().getSeparator(), "."))
                        .filter(name -> name.startsWith(IGNITE_PKG) && name.endsWith(ext))
                        .map(name -> name.substring(0, name.length() - ext.length()))
                        .forEach(names::add);
                }
            }
        }

        List<Class<?>> classes = new ArrayList<>(names.size());
        ClassLoader ldr = WALRecord.class.getClassLoader();

        for (String name : names)
            classes.add(Class.forName(name, false, ldr));

        return List.copyOf(classes);
    }

    /** Varies independent enum, partition-state, and polymorphic fields one at a time, probing every sample. */
    private void addRecordSamples(RecordType type, Class<? extends WALRecord> cls) throws Exception {
        List<VariationAxis> axes = new ArrayList<>();

        for (Field fld : instanceFields(cls)) {
            Class<?> fldType = fld.getType();

            if (fldType.isEnum()) {
                List<AxisOption> opts = new ArrayList<>();

                for (Object constant : fldType.getEnumConstants()) {
                    Enum<?> enumConst = (Enum<?>)constant;
                    opts.add(new AxisOption(fld.getName() + '=' + enumConst.name(), rec -> fld.set(rec, enumConst)));
                }

                axes.add(new VariationAxis(fld.getName(), opts));
            }
            else if (isPolymorphicType(fldType))
                axes.add(selectPolymorphicAxis(type, cls, fld));
        }

        if (cls == PartitionMetaStateRecord.class) {
            Field stateFld = Objects.requireNonNull(U.findField(PartitionMetaStateRecord.class, "state"));
            List<AxisOption> opts = new ArrayList<>();

            for (GridDhtPartitionState state : GridDhtPartitionState.values())
                opts.add(new AxisOption(PARTITION_STATE + '=' + state.name(), rec -> stateFld.set(rec, (byte)state.ordinal())));

            axes.add(new VariationAxis(PARTITION_STATE, opts));
        }

        if (axes.isEmpty()) {
            WALRecord rec = populateInstance(cls);
            String err = probeRecord(rec);

            if (err != null)
                fail("Sample failed WAL serializer probe [ver=" + nodeVer + ", type=" + type + ", reason=" + err + ']');

            recordSample(type.name(), rec);

            return;
        }

        for (int axisIdx = 0; axisIdx < axes.size(); axisIdx++) {
            List<AxisOption> opts = axes.get(axisIdx).options();
            int startOpt = axisIdx == 0 ? 0 : 1;

            for (int optIdx = startOpt; optIdx < opts.size(); optIdx++) {
                WALRecord rec = populateInstance(cls);

                for (int other = 0; other < axes.size(); other++) {
                    AxisOption chosen = other == axisIdx ? opts.get(optIdx) : axes.get(other).options().get(0);
                    chosen.mutator().apply(rec);
                }

                String name = type.name() + '[' + opts.get(optIdx).lbl() + ']';
                String err = probeRecord(rec);

                if (err != null)
                    fail("Accepted variant failed WAL serializer probe [ver=" + nodeVer + ", sample=" + name + ", reason=" + err + ']');

                recordSample(name, rec);
            }
        }
    }

    /** Selects all valid implementations for an interface or abstract-class field on {@code cls}. */
    private VariationAxis selectPolymorphicAxis(
        RecordType type,
        Class<? extends WALRecord> cls,
        Field fld
    ) throws Exception {
        Class<?> fldType = fld.getType();

        if (BPlusIO.class.isAssignableFrom(fldType))
            return selectBPlusIoAxis(type, cls, fld);

        List<Object> rawCandidates = discoverGenericCandidates(fldType);
        List<AxisOption> accepted = new ArrayList<>();
        List<String> failures = new ArrayList<>();

        for (Object cand : rawCandidates) {
            String candName = cand.getClass().getName();
            WALRecord probeRec = populateInstance(cls);
            fld.set(probeRec, cand);

            String err = probeRecord(probeRec);

            if (err != null) {
                recordRejection(type, fld.getName(), candName, err, failures);
                continue;
            }

            String lbl = fld.getName() + '=' + cand.getClass().getSimpleName();
            accepted.add(new AxisOption(lbl, rec -> fld.set(rec, cand)));
        }

        if (accepted.isEmpty())
            failNoValidCandidate(type, fld.getName(), failures);

        return new VariationAxis(fld.getName(), accepted);
    }

    /** Generic candidate discovery for any other interface or abstract class field added in future releases. */
    private List<Object> discoverGenericCandidates(Class<?> targetType) throws Exception {
        List<Object> res = new ArrayList<>();
        Set<Class<?>> represented = new HashSet<>();

        for (Class<?> cls : coreClasses) {
            for (Field fld : cls.getDeclaredFields()) {
                if (!Modifier.isStatic(fld.getModifiers()))
                    continue;

                if (targetType.isAssignableFrom(fld.getType())) {
                    fld.setAccessible(true);
                    Object val = fld.get(null);

                    if (val != null) {
                        res.add(val);
                        represented.add(val.getClass());
                    }
                }
            }
        }

        for (Class<?> cls : coreClasses) {
            if (targetType.isAssignableFrom(cls) && !cls.isInterface()
                && !Modifier.isAbstract(cls.getModifiers()) && !represented.contains(cls))
                res.add(populateInstance(cls));
        }

        return res;
    }

    /** Discovers B+tree IOs, checks {@link PageIO#getBPlusIO(int, int)}, and couples {@code rowBytes} to {@code getItemSize()}. */
    private VariationAxis selectBPlusIoAxis(
        RecordType type,
        Class<? extends WALRecord> cls,
        Field ioFld
    ) throws Exception {
        List<Field> byteFlds = instanceFields(cls).stream()
            .filter(fld -> fld.getType() == byte[].class)
            .toList();
        Field rowBytesFld = byteFlds.size() == 1 ? byteFlds.get(0) : U.findField(cls, "rowBytes");

        List<BPlusIO<?>> candidates = discoverBPlusIoCandidates(ioFld.getType());
        List<AxisOption> accepted = new ArrayList<>();
        List<String> failures = new ArrayList<>();

        for (BPlusIO<?> io : candidates) {
            String err = validateBPlusIo(io);

            if (err != null) {
                recordRejection(type, ioFld.getName(), describeBPlusIo(io), err, failures);
                continue;
            }

            int itemSize = io.getItemSize();
            WALRecord probeRec = populateInstance(cls);
            ioFld.set(probeRec, io);

            if (rowBytesFld != null)
                rowBytesFld.set(probeRec, nextBytes(itemSize));

            err = probeRecord(probeRec);

            if (err != null) {
                recordRejection(type, ioFld.getName(), describeBPlusIo(io), err, failures);
                continue;
            }

            String lbl = ioFld.getName() + '=' + io.getClass().getSimpleName() + '@' + io.getType() + ':' + io.getVersion();

            accepted.add(new AxisOption(lbl, rec -> {
                ioFld.set(rec, io);

                if (rowBytesFld != null)
                    rowBytesFld.set(rec, nextBytes(itemSize));
            }));
        }

        if (accepted.isEmpty())
            failNoValidCandidate(type, ioFld.getName(), failures);

        return new VariationAxis(ioFld.getName(), accepted);
    }

    /**
     * Collects registered B+tree page formats across all core classes (including outer holders such as {@code LinkMap}
     * and versioned collections) plus any unrepresented concrete subclasses so broken implementations are reported.
     */
    private List<BPlusIO<?>> discoverBPlusIoCandidates(Class<?> targetType) throws Exception {
        Map<String, BPlusIO<?>> registered = new LinkedHashMap<>();
        Set<Class<?>> representedClasses = new HashSet<>();

        for (Class<?> cls : coreClasses) {
            for (Field fld : cls.getDeclaredFields()) {
                if (!Modifier.isStatic(fld.getModifiers()))
                    continue;

                Class<?> fldType = fld.getType();

                if (IOVersions.class.isAssignableFrom(fldType)) {
                    fld.setAccessible(true);
                    collectFromIoVersions((IOVersions<?>)fld.get(null), targetType, registered, representedClasses);
                }
                else if (BPlusIO.class.isAssignableFrom(fldType)) {
                    fld.setAccessible(true);
                    Object val = fld.get(null);

                    if (targetType.isInstance(val)) {
                        BPlusIO<?> io = (BPlusIO<?>)val;
                        registered.putIfAbsent(bPlusIoOrderKey(io), io);
                        representedClasses.add(io.getClass());
                    }
                }
                else if (Collection.class.isAssignableFrom(fldType)) {
                    fld.setAccessible(true);
                    Object colObj = fld.get(null);

                    if (colObj instanceof Collection<?> col) {
                        Map<Class<?>, IOVersions<?>> minByCls = new HashMap<>();

                        for (Object elem : col) {
                            if (elem instanceof IOVersions<?> vers && vers.latest() != null
                                && targetType.isInstance(vers.latest())) {
                                minByCls.merge(vers.latest().getClass(), vers,
                                    (a, b) -> a.latest().getType() <= b.latest().getType() ? a : b);
                            }
                        }

                        for (IOVersions<?> vers : minByCls.values())
                            collectFromIoVersions(vers, targetType, registered, representedClasses);
                    }
                }
            }
        }

        List<BPlusIO<?>> ordered = registered.values().stream()
            .sorted(Comparator.<BPlusIO<?>>comparingInt(PageIO::getType)
                .thenComparingInt(PageIO::getVersion)
                .thenComparing(io -> io.getClass().getName()))
            .collect(Collectors.toCollection(ArrayList::new));

        for (Class<?> cls : coreClasses) {
            if (targetType.isAssignableFrom(cls) && !Modifier.isAbstract(cls.getModifiers()) && !representedClasses.contains(cls))
                ordered.add((BPlusIO<?>)GridUnsafe.allocateInstance(cls));
        }

        return ordered;
    }

    /** */
    private static void collectFromIoVersions(
        @Nullable IOVersions<?> vers,
        Class<?> targetType,
        Map<String, BPlusIO<?>> out,
        Set<Class<?>> representedClasses
    ) {
        if (vers == null)
            return;

        int maxVer = vers.latest().getVersion();

        for (int ver = 1; ver <= maxVer; ver++) {
            PageIO pio = vers.forVersion(ver);

            if (targetType.isInstance(pio)) {
                BPlusIO<?> io = (BPlusIO<?>)pio;
                out.putIfAbsent(bPlusIoOrderKey(io), io);
                representedClasses.add(io.getClass());
            }
        }
    }

    /** */
    private static String bPlusIoOrderKey(BPlusIO<?> io) {
        return io.getType() + ":" + io.getVersion() + ":" + io.getClass().getName();
    }

    /** @return Rejection reason if {@code io} cannot be round-tripped through {@link PageIO#getBPlusIO}, or {@code null}. */
    @Nullable private static String validateBPlusIo(BPlusIO<?> io) {
        int ioType;
        int ioVer;

        try {
            ioType = io.getType();
            ioVer = io.getVersion();
        }
        catch (NullPointerException | UnsupportedOperationException e) {
            return "cannot read BPlusIO type/version: " + e;
        }

        if (ioType <= 0 || ioVer <= 0)
            return "uninitialized BPlusIO [type=" + ioType + ", ver=" + ioVer + ']';

        BPlusIO<?> resolved;

        try {
            resolved = PageIO.getBPlusIO(ioType, ioVer);
        }
        catch (IgniteCheckedException | IndexOutOfBoundsException | IllegalStateException e) {
            return "PageIO.getBPlusIO(" + ioType + ", " + ioVer + ") failed: " + e.getMessage();
        }

        if (resolved != io)
            return "PageIO.getBPlusIO(" + ioType + ", " + ioVer + ") resolved to " + resolved.getClass().getName();

        int itemSize;

        try {
            itemSize = io.getItemSize();
        }
        catch (UnsupportedOperationException | IllegalStateException e) {
            return "getItemSize() failed: " + e;
        }

        if (itemSize <= 0)
            return "non-positive itemSize=" + itemSize;

        return null;
    }

    /** */
    private static String describeBPlusIo(BPlusIO<?> io) {
        try {
            return io.getClass().getName() + "[type=" + io.getType() + ", ver=" + io.getVersion() + ']';
        }
        catch (RuntimeException ignore) {
            return io.getClass().getName();
        }
    }

    /** Selects valid {@link KeyCacheObject} implementations produced by cache factories and class discovery. */
    private List<AcceptedCandidate<KeyCacheObject>> selectKeyCacheObjects(
        RecordType probeType,
        Class<? extends DataRecord> probeCls
    ) throws Exception {
        IgniteCacheObjectProcessor co = ctx.cacheObjects();
        CacheObjectContext coCtx = ctx.cacheObjectContext();

        List<KeyCacheObject> raw = new ArrayList<>();
        Set<Class<?>> represented = new HashSet<>();

        for (Object src : List.of(nextInt(), newBinaryObject("WalSampleBinaryKey"))) {
            for (boolean userObj : List.of(false, true)) {
                KeyCacheObject rawKey = co.toCacheKeyObject(coCtx, ctx, src, userObj);

                if (represented.add(rawKey.getClass()))
                    raw.add(rawKey);

                KeyCacheObject prepared = (KeyCacheObject)co.prepareForCache(rawKey, ctx);

                if (prepared != null && represented.add(prepared.getClass()))
                    raw.add(prepared);
            }
        }

        for (Class<?> cls : coreClasses) {
            if (KeyCacheObject.class.isAssignableFrom(cls) && !cls.isInterface()
                && !Modifier.isAbstract(cls.getModifiers()) && !represented.contains(cls))
                raw.add((KeyCacheObject)GridUnsafe.allocateInstance(cls));
        }

        CacheObject probeVal = Objects.requireNonNull(co.prepareForCache(co.toCacheObject(coCtx, nextString(), false), ctx));
        List<AcceptedCandidate<KeyCacheObject>> accepted = new ArrayList<>();
        List<String> failures = new ArrayList<>();

        for (KeyCacheObject cand : raw) {
            String err = validateCacheObject(cand, true);

            if (err == null) {
                DataRecord rec = buildDataRecord(probeCls, List.of(buildDataEntry(GridCacheOperation.CREATE, cand, probeVal)));
                err = probeRecord(rec);
            }

            if (err != null) {
                recordRejection(probeType, "writeEntries.key", cand.getClass().getName(), err, failures);
                continue;
            }

            String lbl = cand.getClass().getSimpleName() + '@' + cand.cacheObjectType();
            accepted.add(new AcceptedCandidate<>(lbl, cand));
        }

        if (accepted.isEmpty())
            failNoValidCandidate(probeType, "writeEntries.key", failures);

        return accepted;
    }

    /** Selects valid {@link CacheObject} value implementations produced by cache factories and class discovery. */
    private List<AcceptedCandidate<CacheObject>> selectCacheObjects(
        RecordType probeType,
        Class<? extends DataRecord> probeCls,
        KeyCacheObject validKey
    ) throws Exception {
        IgniteCacheObjectProcessor co = ctx.cacheObjects();
        CacheObjectContext coCtx = ctx.cacheObjectContext();

        List<CacheObject> raw = new ArrayList<>();
        Set<Class<?>> represented = new HashSet<>();

        for (Object src : List.of(
            nextString(),
            nextBytes(BYTES_LEN),
            newBinaryObject("WalSampleBinaryVal"),
            co.buildEnum("WalSampleBinaryEnum", 1)
        )) {
            for (boolean userObj : List.of(false, true)) {
                CacheObject rawVal = co.toCacheObject(coCtx, src, userObj);

                if (rawVal == null)
                    continue;

                if (represented.add(rawVal.getClass()))
                    raw.add(rawVal);

                CacheObject prepared = co.prepareForCache(rawVal, ctx);

                if (prepared != null && represented.add(prepared.getClass()))
                    raw.add(prepared);
            }
        }

        for (Class<?> cls : coreClasses) {
            if (CacheObject.class.isAssignableFrom(cls) && !KeyCacheObject.class.isAssignableFrom(cls)
                && !cls.isInterface() && !Modifier.isAbstract(cls.getModifiers()) && !represented.contains(cls))
                raw.add((CacheObject)GridUnsafe.allocateInstance(cls));
        }

        List<AcceptedCandidate<CacheObject>> accepted = new ArrayList<>();
        List<String> failures = new ArrayList<>();

        for (CacheObject cand : raw) {
            String err = validateCacheObject(cand, false);

            if (err == null) {
                DataRecord rec = buildDataRecord(probeCls, List.of(buildDataEntry(GridCacheOperation.UPDATE, validKey, cand)));
                err = probeRecord(rec);
            }

            if (err != null) {
                recordRejection(probeType, "writeEntries.val", cand.getClass().getName(), err, failures);
                continue;
            }

            String lbl = cand.getClass().getSimpleName() + '@' + cand.cacheObjectType();
            accepted.add(new AcceptedCandidate<>(lbl, cand));
        }

        if (accepted.isEmpty())
            failNoValidCandidate(probeType, "writeEntries.val", failures);

        return accepted;
    }

    /** Checks whether {@code cand} is initialized, cache-preparable, and round-trips through WAL byte serialization. */
    @Nullable private String validateCacheObject(CacheObject cand, boolean key) {
        CacheObjectContext coCtx = ctx.cacheObjectContext();

        try {
            Field valFld = U.findField(cand.getClass(), "val");
            Field bytesFld = U.findField(cand.getClass(), "valBytes");

            if (valFld != null && bytesFld != null && valFld.get(cand) == null && bytesFld.get(cand) == null)
                return "uninitialized CacheObject without value or bytes";

            CacheObject prepared = cand.prepareForCache(coCtx);

            if (prepared != cand)
                return "prepareForCache replaced candidate with " + (prepared == null ? "null" : prepared.getClass().getName());

            byte objType = cand.cacheObjectType();
            int len = cand.valueBytesLength(coCtx);

            if (len <= 0)
                return "non-positive serialized length=" + len;

            ByteBuffer buf = ByteBuffer.allocate(len).order(GridUnsafe.NATIVE_BYTE_ORDER);

            if (!cand.putValue(buf) || buf.remaining() != 0)
                return "putValue did not fill expected " + len + " bytes";

            byte[] bytes = cand.valueBytes(coCtx);

            if (bytes == null)
                return "valueBytes returned null";

            if (key)
                ctx.cacheObjects().toKeyCacheObject(coCtx, objType, bytes);
            else
                ctx.cacheObjects().toCacheObject(coCtx, objType, bytes);

            return null;
        }
        catch (UnsupportedOperationException | IllegalArgumentException | NullPointerException | AssertionError
               | ReflectiveOperationException | IgniteCheckedException e) {
            return e.getClass().getSimpleName() + ": " + e.getMessage();
        }
    }

    /** Emits data-record samples varying allowed operations (including delete with null and multi-entry) and key/value formats. */
    private void addDataRecordSamples(
        RecordType type,
        Class<? extends DataRecord> cls,
        List<AcceptedCandidate<KeyCacheObject>> keys,
        List<AcceptedCandidate<CacheObject>> vals
    ) throws Exception {
        KeyCacheObject baseKey = keys.get(0).val();
        CacheObject baseVal = vals.get(0).val();

        for (GridCacheOperation op : WAL_OPS) {
            List<DataEntry> entries = new ArrayList<>();
            entries.add(buildDataEntry(op, baseKey, op == GridCacheOperation.DELETE ? null : baseVal));

            if (op == GridCacheOperation.READ)
                entries.add(buildDataEntry(GridCacheOperation.UPDATE, baseKey, baseVal));

            emitDataRecordSample(type.name() + "[op=" + op.name() + ']', cls, entries);
        }

        for (int i = 1; i < keys.size(); i++) {
            AcceptedCandidate<KeyCacheObject> keyCand = keys.get(i);
            List<DataEntry> entries = List.of(buildDataEntry(GridCacheOperation.CREATE, keyCand.val(), baseVal));

            emitDataRecordSample(type.name() + "[key=" + keyCand.lbl() + ']', cls, entries);
        }

        for (int i = 1; i < vals.size(); i++) {
            AcceptedCandidate<CacheObject> valCand = vals.get(i);
            List<DataEntry> entries = List.of(buildDataEntry(GridCacheOperation.UPDATE, baseKey, valCand.val()));

            emitDataRecordSample(type.name() + "[val=" + valCand.lbl() + ']', cls, entries);
        }
    }

    /** */
    private void emitDataRecordSample(
        String name,
        Class<? extends DataRecord> cls,
        List<DataEntry> entries
    ) throws Exception {
        DataRecord rec = buildDataRecord(cls, entries);
        String err = probeRecord(rec);

        if (err != null)
            fail("DataRecord sample failed WAL serializer probe [ver=" + nodeVer + ", sample=" + name + ", reason=" + err + ']');

        recordSample(name, rec);
    }

    /** */
    private DataRecord buildDataRecord(Class<? extends DataRecord> cls, List<DataEntry> entries) throws Exception {
        DataRecord rec = populateInstance(cls);
        rec.setWriteEntries(entries);

        return rec;
    }

    /** Preserves delete-with-null, both cache version protocols, and >32-bit partition counter and expiration time. */
    private DataEntry buildDataEntry(
        GridCacheOperation op,
        KeyCacheObject key,
        @Nullable CacheObject val
    ) throws Exception {
        boolean del = op == GridCacheOperation.DELETE;

        return new DataEntry(
            ctx.cacheId(),
            key,
            del ? null : val,
            op,
            del ? null : populateInstance(GridCacheVersion.class),
            del ? populateInstance(GridCacheVersionEx.class) : populateInstance(GridCacheVersion.class),
            nextLongOver32Bits(),
            nextInt(),
            nextLongOver32Bits(),
            nextByte()
        );
    }

    /** @return Detached binary object built through the node's cache-object processor. */
    private Object newBinaryObject(String typeName) {
        return ctx.cacheObjects().builder(typeName)
            .setField("id", nextInt())
            .setField("name", nextString())
            .build();
    }

    /**
     * Serializes {@code rec} into an isolated buffer of {@code probeSerializer.size(rec)} bytes to detect
     * silent size/format mismatches, then restores all {@link WALRecord} header fields so no probe state leaks into WAL.
     */
    @Nullable private String probeRecord(WALRecord rec) throws Exception {
        int expSize;

        try {
            expSize = probeSerializer.size(rec);
        }
        catch (UnsupportedOperationException | IllegalArgumentException e) {
            return "size() failed: " + e;
        }

        if (expSize <= 0)
            return "non-positive serialized size=" + expSize;

        Object[] savedHdr = new Object[WAL_HEADER_FIELDS.size()];

        for (int i = 0; i < WAL_HEADER_FIELDS.size(); i++)
            savedHdr[i] = WAL_HEADER_FIELDS.get(i).get(rec);

        ByteBuffer buf = ByteBuffer.allocate(expSize).order(GridUnsafe.NATIVE_BYTE_ORDER);

        try {
            rec.size(expSize);
            rec.position(new WALPointer(0, 0, expSize));

            probeSerializer.writeRecord(rec, buf);
        }
        catch (BufferOverflowException | UnsupportedOperationException | IllegalArgumentException e) {
            return "writeRecord() failed: " + e;
        }
        finally {
            for (int i = 0; i < WAL_HEADER_FIELDS.size(); i++)
                WAL_HEADER_FIELDS.get(i).set(rec, savedHdr[i]);
        }

        if (buf.position() != expSize)
            return "serialized " + buf.position() + " bytes instead of expected " + expSize;

        return null;
    }

    /** */
    private RecordType expectedFilterType(RecordType type) {
        return ctx.config().isEncryptionEnabled() && type == RecordType.DATA_RECORD_V2
            ? RecordType.ENCRYPTED_DATA_RECORD_V3
            : type;
    }

    /** */
    private void recordSample(String name, WALRecord rec) {
        boolean encEnabled = ctx.config().isEncryptionEnabled();
        boolean wholeRecEnc = encEnabled && rec instanceof WalRecordCacheGroupAware
            && rec.type() != RecordType.METASTORE_DATA_RECORD;
        boolean entriesEnc = encEnabled && rec instanceof DataRecord;

        samples.add(new Sample(name, expectedFilterType(rec.type()), rec, wholeRecEnc, entriesEnc));
    }

    /** */
    private void recordRejection(
        RecordType type,
        String fieldPath,
        String candidate,
        String reason,
        List<String> localFailures
    ) {
        String msg = "[ver=" + nodeVer + ", type=" + type + ", field=" + fieldPath +
            ", candidate=" + candidate + ", reason=" + reason + ']';

        localFailures.add(msg);
        rejectedCandidates.add(msg);
    }

    /** */
    private void failNoValidCandidate(RecordType type, String fieldPath, List<String> failures) {
        fail("No valid implementation found for required WAL field [ver=" + nodeVer +
            ", type=" + type + ", field=" + fieldPath + ", rejections=" + failures + ']');
    }

    /** */
    private static boolean isPolymorphicType(Class<?> cls) {
        return !cls.isPrimitive()
            && !cls.isArray()
            && !cls.isEnum()
            && cls != Object.class
            && !cls.getName().startsWith("java.")
            && (cls.isInterface() || Modifier.isAbstract(cls.getModifiers()));
    }

    /** Allocates {@code cls} and populates its fields without depending on a constructor signature. */
    private <T> T populateInstance(Class<T> cls) throws Exception {
        T obj = cls.cast(GridUnsafe.allocateInstance(cls));

        for (Field fld : instanceFields(cls)) {
            Object val;

            if (obj instanceof DataRecord && fld.getType() == Object.class)
                val = List.of();
            else if (obj instanceof PageSnapshot && fld.getType() == byte[].class)
                val = nextBytes(ctx.dataRegion().pageMemory().pageSize());
            else if (isPolymorphicType(fld.getType()))
                val = null;
            else
                val = value(fld.getGenericType());

            fld.set(obj, val);
        }

        assignCacheGroup(obj);

        return obj;
    }

    /** Binds group-aware records to the target cache so encrypted WAL tests encrypt every eligible record. */
    private void assignCacheGroup(Object obj) throws Exception {
        if (!(obj instanceof WalRecordCacheGroupAware grpRec))
            return;

        int cacheId = ctx.cacheId();
        Field grpId = U.findField(obj.getClass(), "grpId");

        if (grpId != null && !Modifier.isStatic(grpId.getModifiers()))
            grpId.set(obj, cacheId);

        if (grpRec.groupId() != cacheId && !(obj instanceof WALRecord rec && rec.type() == RecordType.METASTORE_DATA_RECORD)) {
            throw new IgniteException("Cache-group record was not assigned to target cache [cls=" +
                obj.getClass().getName() + ", groupId=" + grpRec.groupId() + ']');
        }
    }

    /** @return A deterministic value that satisfies the WAL format constraints for {@code type}. */
    private Object value(Type type) throws Exception {
        if (type instanceof ParameterizedType paramType) {
            Class<?> raw = (Class<?>)paramType.getRawType();
            Type[] args = paramType.getActualTypeArguments();

            if (raw == Map.class) {
                Map<Object, Object> map = new LinkedHashMap<>();

                for (int i = 0; i < ELEM_CNT; i++)
                    map.put(value(args[0]), value(args[1]));

                return map;
            }

            if (raw == Collection.class || raw == List.class || raw == Set.class) {
                Collection<Object> col = raw == Set.class ? new LinkedHashSet<>() : new ArrayList<>();

                for (int i = 0; i < ELEM_CNT; i++)
                    col.add(value(args[0]));

                return col;
            }

            if (IgniteBiTuple.class.isAssignableFrom(raw))
                return raw.getConstructor(Object.class, Object.class).newInstance(value(args[0]), value(args[1]));

            type = raw;
        }

        Class<?> cls = U.box((Class<?>)type);

        // A skipped boolean field defaults to false.
        if (cls == Boolean.class)
            return true;

        if (cls == Byte.class)
            return nextByte();

        // Expose truncation to one byte, but fit a signed short where WAL narrows an int (e.g. B+tree inline size).
        if (cls == Short.class)
            return (short)(256 + (nextSeq() % 30_000));

        if (cls == Integer.class)
            return nextInt();

        // Strictly increasing IDs satisfy distinct page-ID assertions while keeping partition bits clear for InitNewPageRecord.
        if (cls == Long.class)
            return nextLong();

        if (cls == String.class)
            return nextString();

        if (cls == UUID.class)
            return new UUID(nextLongOver32Bits(), nextLongOver32Bits());

        if (cls == byte[].class)
            return nextBytes(BYTES_LEN);

        if (cls.isEnum())
            return cls.getEnumConstants()[0];

        Object special = specialValue(cls);

        if (special != null)
            return special;

        if (cls.getName().startsWith(IGNITE_PKG) && !Modifier.isAbstract(cls.getModifiers()))
            return populateInstance(cls);

        throw new IgniteException("No value for a field of such type [type=" + cls.getName() + ']');
    }

    /**
     * Handles Ignite value objects whose constructors compute derived fields or enforce internal invariants:
     * {@link FullPageId} derives {@code effectivePageId} and binds {@link PageSnapshot#groupId()} to the test cache,
     * {@link IgniteProductVersion} requires a {@link IgniteProductVersion#REV_HASH_SIZE}-byte hash and empty {@code stage},
     * and {@link CacheState} requires packed arrays with strictly increasing partition IDs and 64-bit counters.
     */
    @Nullable private Object specialValue(Class<?> cls) {
        if (cls == FullPageId.class)
            return new FullPageId(nextLong(), ctx.cacheId());

        if (cls == IgniteProductVersion.class)
            return new IgniteProductVersion(nextByte(), nextByte(), nextByte(), nextLong(), nextBytes(IgniteProductVersion.REV_HASH_SIZE));

        if (cls == CacheState.class) {
            CacheState state = new CacheState(ELEM_CNT);
            int basePart = nextInt();

            for (int i = 0; i < ELEM_CNT; i++)
                state.addPartitionState(basePart + i, nextLong(), nextLongOver32Bits());

            return state;
        }

        return null;
    }

    /** */
    private int nextSeq() {
        return ++seq;
    }

    /** */
    private byte nextByte() {
        return (byte)(1 + (nextSeq() % 4));
    }

    /** */
    private int nextInt() {
        return 256 + (nextSeq() % 30_000);
    }

    /** */
    private long nextLong() {
        return nextSeq();
    }

    /** @return Deterministic value above 32 bits to expose truncation of 64-bit counters and timestamps. */
    private long nextLongOver32Bits() {
        return (1L << Integer.SIZE) + nextSeq();
    }

    /** */
    private String nextString() {
        return "str-" + nextSeq();
    }

    /** @return Non-zero deterministic byte array of {@code len} bytes. */
    private byte[] nextBytes(int len) {
        byte[] bytes = new byte[len];
        int seed = nextSeq();

        for (int i = 0; i < len; i++)
            bytes[i] = (byte)(1 + ((seed * 31 + i) & 0x7F));

        return bytes;
    }

    /** Sample record and its expected WAL type and encryption behavior. */
    private record Sample(
        String name,
        RecordType type,
        WALRecord record,
        boolean wholeRecordEncrypted,
        boolean entriesEncrypted
    ) { }

    /** Snapshot of one decoded WAL record paired with its unique sample name. */
    record NamedRecord(String name, Map<String, String> fields) implements Serializable { }

    /** Accepted polymorphic value paired with its short diagnostic label. */
    private record AcceptedCandidate<T>(String lbl, T val) { }

    /** One independent field axis varied across accepted options. */
    private record VariationAxis(String name, List<AxisOption> options) { }

    /** One option along a variation axis. */
    private record AxisOption(String lbl, RecordMutator mutator) { }

    /** Applies a variant value to a freshly allocated record sample. */
    @FunctionalInterface
    private interface RecordMutator {
        /** */
        void apply(WALRecord rec) throws Exception;
    }
}

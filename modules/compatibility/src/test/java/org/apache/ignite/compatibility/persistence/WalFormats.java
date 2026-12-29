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

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.lang.reflect.Type;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import com.google.common.collect.ImmutableBiMap;
import com.google.common.collect.Maps;
import com.google.common.reflect.ClassPath;
import com.google.common.reflect.TypeToken;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteException;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.binary.BinaryObjectImpl;
import org.apache.ignite.internal.cache.query.index.IndexProcessor;
import org.apache.ignite.internal.pagemem.wal.record.DataEntry;
import org.apache.ignite.internal.pagemem.wal.record.DataRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.processors.cache.CacheObject;
import org.apache.ignite.internal.processors.cache.GridCacheOperation;
import org.apache.ignite.internal.processors.cache.KeyCacheObject;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.BPlusIO;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.CacheVersionIO;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.IOVersions;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.PageIO;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.util.GridUnsafe;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.instancio.Instancio;
import org.instancio.Select;
import org.instancio.settings.InstantiationStrategies;
import org.instancio.settings.InstantiationStrategy;
import org.instancio.settings.Keys;
import org.instancio.settings.OnSetFieldError;
import org.instancio.settings.Settings;

import static org.junit.Assert.assertTrue;

/** Immutable catalog of writable WAL record classes and wire format codes discovered in the current JVM. */
final class WalFormats {
    /** Ignite root package prefix used to scope class scanning and object-graph traversal. */
    static final String IGNITE_PKG = "org.apache.ignite.";

    /**
     * The three B+tree constructors throw. The reader creates {@code ENCRYPTED_RECORD} when keys are missing.
     * The tested releases write {@code MASTER_KEY_CHANGE_RECORD_V2} for master key changes.
     */
    static final Set<String> NOT_WRITTEN = Set.of(
        "BTREE_FORWARD_PAGE_SPLIT",
        "BTREE_PAGE_INNER_REPLACE",
        "BTREE_PAGE_MERGE",
        "ENCRYPTED_RECORD",
        "MASTER_KEY_CHANGE_RECORD"
    );

    /** Cache operations that {@link DataEntry} forbids in the WAL. */
    static final EnumSet<GridCacheOperation> NOT_WRITTEN_OPS = EnumSet.of(
        GridCacheOperation.TRANSFORM,
        GridCacheOperation.RELOAD,
        GridCacheOperation.NOOP
    );

    /** Transaction versions stored in an incremental snapshot record. */
    static final Type VERSION_SET_TYPE = new TypeToken<Set<GridCacheVersion>>() {}.getType();

    /** {@link DataRecord} stores either a single entry or a list in this field. */
    static final Field WRITE_ENTRIES = Objects.requireNonNull(U.findField(DataRecord.class, "writeEntries"));

    /** Minimal Instancio settings for probing {@link CacheVersionIO} wire codes without constructors. */
    private static final Settings PROBE_SETTINGS = Settings.create()
        .set(Keys.INSTANTIATION_STRATEGIES, InstantiationStrategies.of(InstantiationStrategy.BYPASS_CONSTRUCTOR))
        .set(Keys.FAIL_ON_ERROR, true)
        .set(Keys.ON_SET_FIELD_ERROR, OnSetFieldError.FAIL);

    /** Cached editable instance fields below the WAL and network base classes. */
    private static final ClassValue<List<Field>> FIELDS = new ClassValue<>() {
        @Override protected List<Field> computeValue(Class<?> cls) {
            return List.copyOf(findFields(cls));
        }
    };

    /** Guava's Cartesian products reject {@code null} elements. */
    enum Choice {
        /** Represents a {@code null} optional value or cache version. */
        ABSENT
    }

    /** Whether target cache encryption is enabled. */
    private final boolean encrypted;

    /** Concrete record classes writable in the active WAL mode. */
    private final Map<RecordType, Class<? extends WALRecord>> recordClasses;

    /** Registered B+tree page layouts in the current JVM. */
    private final List<BPlusIO<?>> pageLayouts;

    /** Discovered {@link KeyCacheObject#cacheObjectType()} format codes. */
    private final Set<Byte> keyTypes;

    /** Discovered {@link CacheObject} {@code TYPE_*} format codes. */
    private final Set<Byte> valTypes;

    /** Bidirectional mapping between {@link CacheVersionIO} protocol codes and canonical decoded classes. */
    private final ImmutableBiMap<Byte, Class<? extends GridCacheVersion>> versions;

    /** */
    private WalFormats(
        boolean encrypted,
        Map<RecordType, Class<? extends WALRecord>> recordClasses,
        List<BPlusIO<?>> pageLayouts,
        Set<Byte> keyTypes,
        Set<Byte> valTypes,
        ImmutableBiMap<Byte, Class<? extends GridCacheVersion>> versions
    ) {
        this.encrypted = encrypted;
        this.recordClasses = recordClasses;
        this.pageLayouts = pageLayouts;
        this.keyTypes = keyTypes;
        this.valTypes = valTypes;
        this.versions = versions;
    }

    /** @return Catalog discovered for the encryption mode of {@code cacheName} on {@code node}. */
    static WalFormats discover(Ignite node, String cacheName) throws Exception {
        boolean enc = ((IgniteEx)node).cachex(cacheName).context().config().isEncryptionEnabled();

        return discover(enc);
    }

    /** @return Catalog of writable WAL classes, page layouts, cache object codes, and version protocols. */
    static WalFormats discover(boolean encrypted) throws Exception {
        // Standalone contexts do not initialize IndexProcessor, which registers SQL B+tree IOs in PageIO.
        Class.forName(IndexProcessor.class.getName());

        List<Class<?>> coreClasses = loadCoreClasses();
        Map<RecordType, Class<? extends WALRecord>> recordClasses = sampleRecordClasses(coreClasses, encrypted);

        // A direct reference would inline the current version's limit into the old JVM's test code.
        int maxPayload = PageIO.class.getField("MAX_PAYLOAD_SIZE").getInt(null);

        List<BPlusIO<?>> pageLayouts = discoverPageLayouts(coreClasses, maxPayload);
        checkDiscoveredLayouts(pageLayouts, maxPayload);

        Set<Byte> valTypes = new LinkedHashSet<>();

        for (Field fld : CacheObject.class.getFields()) {
            if (Modifier.isStatic(fld.getModifiers()) && fld.getType() == byte.class && fld.getName().startsWith("TYPE_"))
                valTypes.add(fld.getByte(null));
        }

        Set<Byte> keyTypes = new LinkedHashSet<>();
        Map<Byte, Class<? extends GridCacheVersion>> verByCode = new TreeMap<>();

        for (Class<?> cls : coreClasses) {
            if (Modifier.isAbstract(cls.getModifiers()))
                continue;

            if (KeyCacheObject.class.isAssignableFrom(cls))
                keyTypes.add(((KeyCacheObject)GridUnsafe.allocateInstance(cls)).cacheObjectType());

            if (GridCacheVersion.class.isAssignableFrom(cls)) {
                Class<? extends GridCacheVersion> verCls = cls.asSubclass(GridCacheVersion.class);
                GridCacheVersion ver = Instancio.of(verCls)
                    .withSettings(PROBE_SETTINGS)
                    .withSeed(29339L)
                    .set(Select.field(GridCacheVersion.class, "topVer"), 1)
                    .set(Select.field(GridCacheVersion.class, "order"), 1L)
                    .create();

                ByteBuffer buf = ByteBuffer.allocate(CacheVersionIO.size(ver, false));
                CacheVersionIO.write(buf, ver, false);
                byte code = buf.get(0);

                if (!verByCode.containsKey(code)) {
                    buf.flip();
                    verByCode.put(code, CacheVersionIO.read(buf, false).getClass());
                }
            }
        }

        return new WalFormats(
            encrypted,
            recordClasses,
            pageLayouts,
            Set.copyOf(keyTypes),
            Set.copyOf(valTypes),
            ImmutableBiMap.copyOf(verByCode)
        );
    }

    /** @return Writable WAL record classes discovered without initializing page or version registries. */
    static Map<RecordType, Class<? extends WALRecord>> discoverRecordClasses() throws Exception {
        return sampleRecordClasses(loadCoreClasses(), false);
    }

    /** @return {@code true} when target cache encryption is enabled. */
    boolean encrypted() {
        return encrypted;
    }

    /** @return Concrete record classes writable in the active WAL mode. */
    Map<RecordType, Class<? extends WALRecord>> recordClasses() {
        return recordClasses;
    }

    /** @return Registered B+tree page layouts in the current JVM. */
    List<BPlusIO<?>> pageLayouts() {
        return pageLayouts;
    }

    /** @return Discovered {@link KeyCacheObject#cacheObjectType()} format codes. */
    Set<Byte> keyTypes() {
        return keyTypes;
    }

    /** @return Discovered {@link CacheObject} {@code TYPE_*} format codes. */
    Set<Byte> valTypes() {
        return valTypes;
    }

    /** @return Bidirectional mapping between {@link CacheVersionIO} protocol codes and canonical decoded classes. */
    ImmutableBiMap<Byte, Class<? extends GridCacheVersion>> versions() {
        return versions;
    }

    /** @return Filter type emitted in the WAL for {@code rawType} under the active encryption mode. */
    RecordType expectedFilterType(RecordType rawType) {
        return encrypted && rawType == RecordType.DATA_RECORD_V2
            ? RecordType.ENCRYPTED_DATA_RECORD_V3
            : rawType;
    }

    /** @return Canonical {@code type:version} identifier of {@code io}. */
    static String pageFormat(BPlusIO<?> io) {
        return io.getType() + ":" + io.getVersion();
    }

    /** @return Instance fields below the WAL and network base classes, keeping the subclass field if names overlap. */
    static List<Field> instanceFields(Class<?> cls) {
        return FIELDS.get(cls);
    }

    /** Ignore WAL bookkeeping and network metadata. Ignite 2.18 has no AbstractMessage class to link against. */
    static boolean isBaseClass(Class<?> cls) {
        return cls == WALRecord.class || "AbstractMessage".equals(cls.getSimpleName());
    }

    /** */
    private static List<Field> findFields(Class<?> cls) {
        List<Field> res = new ArrayList<>();
        Set<String> names = new HashSet<>();

        for (Class<?> cur = cls; cur != null && cur != Object.class && !isBaseClass(cur); cur = cur.getSuperclass()) {
            for (Field fld : cur.getDeclaredFields()) {
                if (!Modifier.isStatic(fld.getModifiers()) && names.add(fld.getName())) {
                    fld.setAccessible(true);

                    res.add(fld);
                }
            }
        }

        return res;
    }

    /** Released JARs can combine classes that the local build places in separate modules. */
    private static List<Class<?>> loadCoreClasses() throws Exception {
        ClassLoader ldr = WALRecord.class.getClassLoader();
        URL[] roots = List.of(WALRecord.class, CacheObject.class, BinaryObjectImpl.class, GridCacheVersion.class).stream()
            .map(cls -> cls.getProtectionDomain().getCodeSource().getLocation())
            .distinct()
            .toArray(URL[]::new);

        try (URLClassLoader paths = new URLClassLoader(roots, null)) {
            List<Class<?>> types = new ArrayList<>();

            for (String name : ClassPath.from(paths).getAllClasses().stream()
                .map(ClassPath.ClassInfo::getName)
                .filter(n -> n.startsWith(IGNITE_PKG))
                .sorted()
                .toList())
                types.add(Class.forName(name, false, ldr));

            return types;
        }
    }

    /** @return One concrete class per record type that the active WAL mode writes directly. */
    private static Map<RecordType, Class<? extends WALRecord>> sampleRecordClasses(
        List<Class<?>> classes,
        boolean encrypted
    ) throws InstantiationException {
        Map<RecordType, Class<? extends WALRecord>> res = new EnumMap<>(RecordType.class);

        for (Class<?> raw : classes) {
            if (!WALRecord.class.isAssignableFrom(raw) || Modifier.isAbstract(raw.getModifiers()))
                continue;

            Class<? extends WALRecord> cls = raw.asSubclass(WALRecord.class);
            RecordType type = ((WALRecord)GridUnsafe.allocateInstance(cls)).type();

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

        // The CDC_DATA_RECORD reader expects plain entries. The unencrypted WAL test covers this type.
        if (encrypted)
            res.remove(RecordType.CDC_DATA_RECORD);

        return Maps.immutableEnumMap(res);
    }

    /** Some page versions are declared outside the page classes. Inline layouts are registered by payload size. */
    private static List<BPlusIO<?>> discoverPageLayouts(List<Class<?>> coreClasses, int maxPayload) throws Exception {
        Set<IOVersions<?>> grps = new LinkedHashSet<>();

        for (Class<?> cls : coreClasses) {
            for (Field fld : cls.getDeclaredFields()) {
                if (!Modifier.isStatic(fld.getModifiers()) || fld.getType() != IOVersions.class)
                    continue;

                fld.setAccessible(true);

                if (fld.get(null) instanceof IOVersions<?> grp)
                    grps.add(grp);
            }
        }

        for (int i = 0; i < maxPayload; i++) {
            grps.add(PageIO.getInnerVersions(i));
            grps.add(PageIO.getLeafVersions(i));
        }

        Set<BPlusIO<?>> layouts = new TreeSet<>(
            Comparator.<BPlusIO<?>>comparingInt(PageIO::getType)
                .thenComparingInt(PageIO::getVersion)
                .thenComparing(io -> io.getClass().getName()));

        for (IOVersions<?> grp : grps) {
            for (int v = 1; v <= grp.latest().getVersion(); v++) {
                if (grp.forVersion(v) instanceof BPlusIO<?> io) {
                    assertTrue("Unexpected B+tree layout " + io, PageIO.getBPlusIO(io.getType(), v) == io);
                    layouts.add(io);
                }
            }
        }

        return List.copyOf(layouts);
    }

    /** Check every inline size separately because the page type constants only name the endpoints. */
    private static void checkDiscoveredLayouts(List<BPlusIO<?>> pageLayouts, int maxPayload) throws Exception {
        Set<BPlusIO<?>> found = new HashSet<>(pageLayouts);
        Set<Integer> inlineTypes = new HashSet<>();

        for (int i = 0; i < maxPayload; i++) {
            for (IOVersions<?> grp : List.of(PageIO.getInnerVersions(i), PageIO.getLeafVersions(i))) {
                assertTrue("Duplicate inline page type " + grp.getType() + " at index " + i, inlineTypes.add(grp.getType()));

                for (int v = 1; v <= grp.latest().getVersion(); v++) {
                    assertTrue("Missing B+tree format " + grp.getType() + ":" + v,
                        found.contains(grp.forVersion(v)));
                }
            }
        }

        for (Field fld : PageIO.class.getFields()) {
            if (!Modifier.isStatic(fld.getModifiers()) || !fld.getName().startsWith("T_") || "T_MARKER_PAGE".equals(fld.getName()))
                continue;

            int type = fld.getInt(null);

            if (PageIO.getPageIO(type, 1) instanceof BPlusIO<?> io)
                assertTrue("Missing B+tree format " + fld.getName(), found.contains(io));
        }
    }
}

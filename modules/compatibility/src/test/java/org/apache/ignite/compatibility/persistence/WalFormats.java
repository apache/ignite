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

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.lang.reflect.Type;
import java.lang.reflect.WildcardType;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import com.google.common.collect.ImmutableBiMap;
import com.google.common.collect.Maps;
import com.google.common.reflect.ClassPath;
import com.google.common.reflect.TypeToken;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteException;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.binary.BinaryObjectImpl;
import org.apache.ignite.internal.cache.query.index.sorted.inline.io.InnerIO;
import org.apache.ignite.internal.pagemem.wal.record.DataEntry;
import org.apache.ignite.internal.pagemem.wal.record.DataRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.pagemem.wal.record.delta.PartitionMetaStateRecord;
import org.apache.ignite.internal.processors.cache.CacheObject;
import org.apache.ignite.internal.processors.cache.CacheObjectValueContext;
import org.apache.ignite.internal.processors.cache.GridCacheOperation;
import org.apache.ignite.internal.processors.cache.KeyCacheObject;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.BPlusInnerIO;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.CacheVersionIO;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.PageIO;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.util.GridUnsafe;
import org.instancio.Instancio;
import org.instancio.Select;
import org.instancio.settings.InstantiationStrategies;
import org.instancio.settings.InstantiationStrategy;
import org.instancio.settings.Keys;
import org.instancio.settings.OnSetFieldError;
import org.instancio.settings.Settings;
import org.springframework.core.ResolvableType;

import static org.apache.ignite.compatibility.persistence.WalSnapshot.IGNITE_PKG;
import static org.apache.ignite.compatibility.persistence.WalSnapshot.instanceFields;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * Immutable catalog of writable WAL record classes and wire format codes discovered and verified on the writing
 * released node {@code X}.
 */
final class WalFormats {
    /** Cache operations that {@link DataEntry} forbids in the WAL. */
    static final EnumSet<GridCacheOperation> NOT_WRITTEN_OPS = EnumSet.of(
        GridCacheOperation.TRANSFORM,
        GridCacheOperation.RELOAD,
        GridCacheOperation.NOOP
    );

    /** Transaction versions stored in an incremental snapshot record. */
    static final Type VERSION_SET_TYPE = new TypeToken<Set<GridCacheVersion>>() {}.getType();

    /**
     * The three B+tree constructors throw. The reader creates {@code ENCRYPTED_RECORD} when keys are missing.
     * The tested releases write {@code MASTER_KEY_CHANGE_RECORD_V2} for master key changes.
     */
    private static final Set<String> NOT_WRITTEN = Set.of(
        "BTREE_FORWARD_PAGE_SPLIT",
        "BTREE_PAGE_INNER_REPLACE",
        "BTREE_PAGE_MERGE",
        "ENCRYPTED_RECORD",
        "MASTER_KEY_CHANGE_RECORD"
    );

    /** Reserved and legacy types without a writable record class in the tested releases. */
    private static final Set<String> NO_CLASS = Set.of(
        "DATA_RECORD",
        "ENCRYPTED_DATA_RECORD",
        "ENCRYPTED_DATA_RECORD_V2",
        "RESERVED",
        "RESERVED_IDX2",
        "CONSISTENT_CUT",
        "OUT_OF_ORDER_UPDATE",
        "ENCRYPTED_OUT_OF_ORDER_UPDATE",
        "PARTITION_META_PAGE_DELTA_RECORD_V4",
        "DATA_PAGE_FRAGMENTED_UPDATE_RECORD",
        "MVCC_DATA_RECORD",
        "MVCC_TX_RECORD",
        "MVCC_DATA_PAGE_MARK_UPDATED_RECORD",
        "MVCC_DATA_PAGE_TX_STATE_HINT_UPDATED_RECORD",
        "MVCC_DATA_PAGE_NEW_TX_STATE_HINT_UPDATED_RECORD"
    );

    /** Guava's Cartesian products reject {@code null} elements. */
    enum Choice {
        /** Represents a {@code null} optional value or cache version. */
        ABSENT
    }

    /** Whether target cache encryption is enabled. */
    private final boolean encrypted;

    /** Concrete record classes writable in the active WAL mode. */
    private final Map<RecordType, Class<? extends WALRecord>> recordClasses;

    /** Single real inner index page layout shared by the three B+tree delta record types. */
    private final BPlusInnerIO<?> pageLayout;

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
        BPlusInnerIO<?> pageLayout,
        Set<Byte> keyTypes,
        Set<Byte> valTypes,
        ImmutableBiMap<Byte, Class<? extends GridCacheVersion>> versions
    ) {
        this.encrypted = encrypted;
        this.recordClasses = recordClasses;
        this.pageLayout = pageLayout;
        this.keyTypes = keyTypes;
        this.valTypes = valTypes;
        this.versions = versions;
    }

    /** @return Catalog discovered and verified for the encryption mode of {@code cacheName} on the writing {@code node}. */
    static WalFormats discover(Ignite node, String cacheName) throws Exception {
        boolean enc = ((IgniteEx)node).cachex(cacheName).context().config().isEncryptionEnabled();

        return discover(enc);
    }

    /** @return Catalog of writable WAL classes, inner index page layout, cache object codes, and version protocols. */
    private static WalFormats discover(boolean encrypted) throws Exception {
        List<Class<?>> coreClasses = loadCoreClasses();
        Map<RecordType, Class<? extends WALRecord>> recordClasses = sampleRecordClasses(coreClasses, encrypted);

        checkRecordTypesCovered(encrypted, recordClasses);
        checkNestedEnums(recordClasses.values());

        BPlusInnerIO<?> pageLayout = InnerIO.VERSIONS.latest();
        assertSame("Expected registered InnerIO layout in PageIO",
            pageLayout, PageIO.getBPlusIO(pageLayout.getType(), pageLayout.getVersion()));

        Set<Byte> valTypes = new LinkedHashSet<>();

        for (Field fld : CacheObject.class.getFields()) {
            if (Modifier.isStatic(fld.getModifiers()) && fld.getType() == byte.class && fld.getName().startsWith("TYPE_"))
                valTypes.add(fld.getByte(null));
        }

        Settings probeSettings = Settings.create()
            .set(Keys.INSTANTIATION_STRATEGIES, InstantiationStrategies.of(InstantiationStrategy.BYPASS_CONSTRUCTOR))
            .set(Keys.FAIL_ON_ERROR, true)
            .set(Keys.ON_SET_FIELD_ERROR, OnSetFieldError.FAIL);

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
                    .withSettings(probeSettings)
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
            pageLayout,
            Set.copyOf(keyTypes),
            Set.copyOf(valTypes),
            ImmutableBiMap.copyOf(verByCode)
        );
    }

    /** @return {@code true} when target cache encryption is enabled. */
    boolean encrypted() {
        return encrypted;
    }

    /** @return Concrete record classes writable in the active WAL mode. */
    Map<RecordType, Class<? extends WALRecord>> recordClasses() {
        return recordClasses;
    }

    /** @return Real inner index page layout used for B+tree delta records. */
    BPlusInnerIO<?> pageLayout() {
        return pageLayout;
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

    /** Verifies on the writing node {@code X} that every {@link RecordType} of {@code X} is covered or explicitly excluded. */
    private static void checkRecordTypesCovered(
        boolean encrypted,
        Map<RecordType, Class<? extends WALRecord>> recordClasses
    ) {
        String mode = encrypted ? "encrypted WAL" : "plain WAL";

        for (RecordType type : RecordType.values()) {
            boolean covered = recordClasses.containsKey(type);
            boolean excluded = type == RecordType.HEADER_RECORD
                || type == RecordType.SWITCH_SEGMENT_RECORD
                || type == RecordType.ENCRYPTED_RECORD_V2
                || type == RecordType.ENCRYPTED_DATA_RECORD_V3
                || (encrypted && type == RecordType.CDC_DATA_RECORD)
                || NOT_WRITTEN.contains(type.name())
                || NO_CLASS.contains(type.name());

            assertFalse("Covered WAL record type is also listed as excluded [mode=" + mode + ", type=" + type + ']',
                covered && excluded);

            assertTrue("WAL record type is not covered: give it a record class, or list it as excluded " +
                "[mode=" + mode + ", missingType=" + type + ']',
                covered || excluded);
        }
    }

    /** Verifies on the writing node {@code X} that discovered record classes have no uncovered nested or constructor enums. */
    private static void checkNestedEnums(Collection<Class<? extends WALRecord>> recordClasses) {
        assertFalse("Expected writable WAL record classes", recordClasses.isEmpty());

        for (Class<?> recCls : recordClasses) {
            Set<Class<?>> uncovered = nestedAndCtorEnums(recCls);

            if (DataRecord.class.isAssignableFrom(recCls))
                uncovered.remove(GridCacheOperation.class);

            if (recCls == PartitionMetaStateRecord.class)
                uncovered.remove(GridDhtPartitionState.class);

            assertTrue("Uncovered enums on WAL record: check their representation in WalRecordSamples, " +
                "or exclude them if they are not stored in the WAL " +
                "[record=" + recCls.getSimpleName() + ", enums=" + uncovered + ']', uncovered.isEmpty());
        }
    }

    /**
     * Collects enums nested inside non-enum fields and constructor parameters not backed by a direct enum field,
     * so even a nested field reusing a direct enum's type is flagged.
     */
    private static Set<Class<?>> nestedAndCtorEnums(Class<?> recCls) {
        Set<Class<?>> nested = new LinkedHashSet<>();
        Set<Type> visited = new HashSet<>();
        visited.add(recCls);

        Set<Class<?>> directEnums = new HashSet<>();

        for (Field fld : instanceFields(recCls)) {
            if (fld.getType().isEnum())
                directEnums.add(fld.getType());
            else
                collectEnums(fld.getGenericType(), visited, nested);
        }

        Set<Class<?>> ctorEnums = new LinkedHashSet<>();

        for (Constructor<?> ctor : recCls.getDeclaredConstructors()) {
            for (Type paramType : ctor.getGenericParameterTypes())
                collectEnums(paramType, visited, ctorEnums);
        }

        ctorEnums.removeAll(directEnums);
        nested.addAll(ctorEnums);

        return nested;
    }

    /** Visits each distinct type once, including array elements and generic arguments. */
    private static void collectEnums(
        Type type,
        Set<Type> visited,
        Set<Class<?>> enums
    ) {
        // A lower bound such as List<? super E> does not guarantee that the stored elements are E.
        if (type instanceof WildcardType wc && wc.getLowerBounds().length > 0)
            return;

        if (!visited.add(type))
            return;

        ResolvableType resolved = ResolvableType.forType(type);

        if (resolved.isArray()) {
            collectEnums(resolved.getComponentType().getType(), visited, enums);

            return;
        }

        for (ResolvableType arg : resolved.getGenerics())
            collectEnums(arg.getType(), visited, enums);

        Class<?> cls = resolved.toClass();

        if (cls.isEnum()) {
            enums.add(cls);

            return;
        }

        if (!cls.getName().startsWith(IGNITE_PKG)
            || cls.isInterface()
            || CacheObject.class.isAssignableFrom(cls)
            || PageIO.class.isAssignableFrom(cls)
            || CacheObjectValueContext.class.isAssignableFrom(cls))
            return;

        for (Field fld : instanceFields(cls))
            collectEnums(fld.getGenericType(), visited, enums);
    }
}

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
import java.lang.reflect.Type;
import java.lang.reflect.WildcardType;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.compatibility.persistence.WalSegments.ExportedGroupKey;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.pagemem.wal.record.DataRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.pagemem.wal.record.delta.PartitionMetaStateRecord;
import org.apache.ignite.internal.processors.cache.CacheObject;
import org.apache.ignite.internal.processors.cache.CacheObjectValueContext;
import org.apache.ignite.internal.processors.cache.GridCacheOperation;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.PageIO;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.junit.Test;
import org.springframework.core.ResolvableType;

import static org.apache.ignite.compatibility.persistence.WalFormats.IGNITE_PKG;
import static org.apache.ignite.compatibility.persistence.WalFormats.NOT_WRITTEN;
import static org.apache.ignite.compatibility.persistence.WalFormats.instanceFields;
import static org.apache.ignite.internal.processors.cache.persistence.snapshot.dump.AbstractCacheDumpTest.encryptionSpi;

/**
 * Independently checks plain and encrypted WAL samples generated on the current version, as well as nested enums on
 * record classes, so that adding a new record type, wire format, or nested enum fails before the next release.
 */
public class WalRecordTypesCoverageTest extends GridCommonAbstractTest {
    /** Instance and consistent ID for the unencrypted current-version WAL run. */
    private static final String PLAIN_NODE = "plainWalCoverageNode";

    /** Instance and consistent ID for the encrypted current-version WAL run. */
    private static final String ENCRYPTED_NODE = "encryptedWalCoverageNode";

    /** Reserved and legacy types without a writable record class in the current version. */
    private static final Set<RecordType> NO_CLASS = EnumSet.of(
        RecordType.DATA_RECORD,
        RecordType.ENCRYPTED_DATA_RECORD,
        RecordType.ENCRYPTED_DATA_RECORD_V2,
        RecordType.RESERVED,
        RecordType.RESERVED_IDX2,
        RecordType.CONSISTENT_CUT,
        RecordType.OUT_OF_ORDER_UPDATE,
        RecordType.ENCRYPTED_OUT_OF_ORDER_UPDATE,
        RecordType.PARTITION_META_PAGE_DELTA_RECORD_V4,
        RecordType.DATA_PAGE_FRAGMENTED_UPDATE_RECORD,
        RecordType.MVCC_DATA_RECORD,
        RecordType.MVCC_TX_RECORD,
        RecordType.MVCC_DATA_PAGE_MARK_UPDATED_RECORD,
        RecordType.MVCC_DATA_PAGE_TX_STATE_HINT_UPDATED_RECORD,
        RecordType.MVCC_DATA_PAGE_NEW_TX_STATE_HINT_UPDATED_RECORD
    );

    /**
     * The WAL serializer unwraps {@link RecordType#ENCRYPTED_RECORD_V2} to its inner plain record type before
     * invoking the iterator filter; whole-record encryption is verified via {@link RecordType#ENCRYPTED_RECORD}
     * placeholders in {@link WalCoverage#readEncryptedPlaceholders}.
     */
    private static final Set<RecordType> OUTER_ENCRYPTED_WRAPPER = EnumSet.of(RecordType.ENCRYPTED_RECORD_V2);

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName);

        cfg.setLocalHost("127.0.0.1");
        cfg.setConsistentId(igniteInstanceName);
        cfg.setDataStorageConfiguration(new DataStorageConfiguration()
            .setDefaultDataRegionConfiguration(new DataRegionConfiguration().setPersistenceEnabled(true)));

        if (ENCRYPTED_NODE.equals(igniteInstanceName))
            cfg.setEncryptionSpi(encryptionSpi());

        return cfg;
    }

    /** Verifies plain and encrypted current-version WAL samples, format completeness, and {@link RecordType} coverage. */
    @Test
    public void testAllRecordTypesAreCovered() throws Exception {
        Set<RecordType> plainTypes = verifyPlainSamplesOnCurrent();
        assertTrue(plainTypes.contains(RecordType.DATA_RECORD_V2));
        assertTrue(plainTypes.contains(RecordType.CDC_DATA_RECORD));
        assertFalse(plainTypes.contains(RecordType.ENCRYPTED_DATA_RECORD_V3));

        Set<RecordType> encryptedTypes = verifyEncryptedSamplesOnCurrent();
        assertTrue(encryptedTypes.contains(RecordType.ENCRYPTED_DATA_RECORD_V3));
        assertFalse(encryptedTypes.contains(RecordType.DATA_RECORD_V2));
        assertFalse(encryptedTypes.contains(RecordType.CDC_DATA_RECORD));

        Set<RecordType> readTypes = EnumSet.copyOf(plainTypes);
        readTypes.addAll(encryptedTypes);

        for (RecordType type : RecordType.values()) {
            boolean covered = type == RecordType.HEADER_RECORD || type == RecordType.SWITCH_SEGMENT_RECORD
                || readTypes.contains(type);
            boolean excluded = NOT_WRITTEN.contains(type.name())
                || NO_CLASS.contains(type)
                || OUTER_ENCRYPTED_WRAPPER.contains(type);

            assertFalse("Covered WAL record type is also listed as excluded [type=" + type + ']',
                covered && excluded);

            assertTrue("WAL record type is not covered: give it a record class, or list it in this test [type=" + type + ']',
                covered || excluded);
        }
    }

    /** Detects nested or constructor-only enums on writable WAL record classes without starting an Ignite node. */
    @Test
    public void testNestedEnumTypesAreKnown() throws Exception {
        Map<RecordType, Class<? extends WALRecord>> recordClasses = WalFormats.discoverRecordClasses();

        assertFalse("Expected writable WAL record classes", recordClasses.isEmpty());

        for (Class<?> recCls : recordClasses.values()) {
            Set<Class<?>> uncovered = nestedAndCtorEnums(recCls);

            if (DataRecord.class.isAssignableFrom(recCls))
                uncovered.remove(GridCacheOperation.class);

            if (recCls == PartitionMetaStateRecord.class)
                uncovered.remove(GridDhtPartitionState.class);

            assertTrue("Uncovered enums on WAL record: check their representation in WalRecordSamples, " +
                "or exclude them in this test if they are not stored in the WAL " +
                "[record=" + recCls.getSimpleName() + ", enums=" + uncovered + ']', uncovered.isEmpty());
        }
    }

    /** Writes plain WAL samples in a clean directory and verifies format completeness offline. */
    private Set<RecordType> verifyPlainSamplesOnCurrent() throws Exception {
        cleanPersistenceDir();

        try {
            IgniteEx node = startGrid(PLAIN_NODE);

            node.cluster().state(ClusterState.ACTIVE);
            node.createCache(DEFAULT_CACHE_NAME);

            WalFormats formats = WalFormats.discover(node, DEFAULT_CACHE_NAME);
            WalRecordSamples samples = WalRecordSamples.generate(node, DEFAULT_CACHE_NAME, formats);
            WalCoverage coverage = new WalCoverage(formats, samples.entries());
            WalSegments segments = WalSegments.dedicated(node);

            segments.write(node, samples.records());

            stopAllGrids();

            return filterTypesOf(coverage.readPayloads(segments::readOffline));
        }
        finally {
            stopAllGrids();
            cleanPersistenceDir();
        }
    }

    /** Writes encrypted WAL samples in a clean directory and verifies offline decryption and placeholders. */
    private Set<RecordType> verifyEncryptedSamplesOnCurrent() throws Exception {
        cleanPersistenceDir();

        try {
            IgniteEx node = startGrid(ENCRYPTED_NODE);

            node.cluster().state(ClusterState.ACTIVE);
            node.createCache(new CacheConfiguration<>(DEFAULT_CACHE_NAME)
                .setGroupName("wal-group")
                .setEncryptionEnabled(true));

            WalFormats formats = WalFormats.discover(node, DEFAULT_CACHE_NAME);
            WalRecordSamples samples = WalRecordSamples.generate(node, DEFAULT_CACHE_NAME, formats);
            WalCoverage coverage = new WalCoverage(formats, samples.entries());
            WalSegments segments = WalSegments.dedicated(node);

            segments.write(node, samples.records());

            ExportedGroupKey grpKey = WalSegments.exportGroupKey(node, DEFAULT_CACHE_NAME);

            stopAllGrids();

            Set<RecordType> withKeyTypes = filterTypesOf(
                coverage.readPayloads(hnd -> segments.readOfflineWithKey(grpKey, hnd)));
            Set<RecordType> withoutKeyTypes = filterTypesOf(
                coverage.readEncryptedPlaceholders(segments::readOffline));

            assertEquals("Encrypted WAL filter types differed with and without keys", withKeyTypes, withoutKeyTypes);

            return withKeyTypes;
        }
        finally {
            stopAllGrids();
            cleanPersistenceDir();
        }
    }

    /** */
    private static Set<RecordType> filterTypesOf(List<WalSnapshot> snapshots) {
        return snapshots.stream()
            .map(WalSnapshot::filterType)
            .collect(Collectors.toCollection(() -> EnumSet.noneOf(RecordType.class)));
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

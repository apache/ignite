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
import java.util.Map;
import java.util.Set;
import org.apache.ignite.cluster.ClusterState;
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

/**
 * Independently checks the WAL samples generated on the current version so that adding a new record type,
 * wire format, or nested enum requires a sample or an explicit exclusion before the next release.
 */
public class WalRecordTypesCoverageTest extends GridCommonAbstractTest {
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

    /** The WAL serializer chooses these types when writing encrypted compatibility samples. */
    private static final Set<RecordType> ENCRYPTED = EnumSet.of(
        RecordType.ENCRYPTED_RECORD_V2,
        RecordType.ENCRYPTED_DATA_RECORD_V3
    );

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName);

        cfg.setLocalHost("127.0.0.1");
        cfg.setDataStorageConfiguration(new DataStorageConfiguration()
            .setDefaultDataRegionConfiguration(new DataRegionConfiguration().setPersistenceEnabled(true)));

        return cfg;
    }

    /** Writes and reads current-version WAL samples, verifying format completeness and {@link RecordType} coverage. */
    @Test
    public void testAllRecordTypesAreCovered() throws Exception {
        cleanPersistenceDir();

        Set<RecordType> readTypes = EnumSet.noneOf(RecordType.class);

        try {
            IgniteEx node = startGrid(0);

            node.cluster().state(ClusterState.ACTIVE);
            node.createCache(DEFAULT_CACHE_NAME);

            WalFormats formats = WalFormats.discover(node, DEFAULT_CACHE_NAME);
            WalRecordSamples samples = WalRecordSamples.generate(node, DEFAULT_CACHE_NAME, formats);
            WalSegments segments = WalSegments.dedicated(node);

            segments.write(node, samples.records());

            for (WalSnapshot snap : WalCoverage.forPayloads(formats, samples.specs()).readAndVerify(segments::readOffline))
                readTypes.add(snap.filterType());
        }
        finally {
            stopAllGrids();
            cleanPersistenceDir();
        }

        for (RecordType type : RecordType.values()) {
            boolean covered = type == RecordType.HEADER_RECORD || type == RecordType.SWITCH_SEGMENT_RECORD
                || readTypes.contains(type);
            boolean excluded = NOT_WRITTEN.contains(type.name()) || NO_CLASS.contains(type) || ENCRYPTED.contains(type);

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

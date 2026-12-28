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
import java.lang.reflect.ParameterizedType;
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
import org.apache.ignite.compatibility.persistence.WalRecordSamples.ReadRecord;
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

import static org.apache.ignite.compatibility.persistence.WalRecordFields.IGNITE_PKG;
import static org.apache.ignite.compatibility.persistence.WalRecordFields.instanceFields;
import static org.apache.ignite.compatibility.persistence.WalRecordSamples.NOT_WRITTEN;
import static org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.persistent;
import static org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.readWal;
import static org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.writeToWal;

/**
 * Independently checks the WAL samples generated on the current version so that adding a new record type
 * or nested enum requires a sample or an explicit exclusion.
 */
public class WalRecordTypesCoverageTest extends GridCommonAbstractTest {
    /** Reserved and legacy types without a writable record class in the current version. */
    private static final Set<RecordType> NO_CLASS = EnumSet.of(
        RecordType.DATA_RECORD, RecordType.ENCRYPTED_DATA_RECORD, RecordType.ENCRYPTED_DATA_RECORD_V2, RecordType.RESERVED,
        RecordType.RESERVED_IDX2, RecordType.CONSISTENT_CUT, RecordType.OUT_OF_ORDER_UPDATE,
        RecordType.ENCRYPTED_OUT_OF_ORDER_UPDATE, RecordType.PARTITION_META_PAGE_DELTA_RECORD_V4,
        RecordType.DATA_PAGE_FRAGMENTED_UPDATE_RECORD, RecordType.MVCC_DATA_RECORD, RecordType.MVCC_TX_RECORD,
        RecordType.MVCC_DATA_PAGE_MARK_UPDATED_RECORD, RecordType.MVCC_DATA_PAGE_TX_STATE_HINT_UPDATED_RECORD,
        RecordType.MVCC_DATA_PAGE_NEW_TX_STATE_HINT_UPDATED_RECORD);

    /** The WAL serializer chooses these types when writing the encrypted compatibility samples. */
    private static final Set<RecordType> ENCRYPTED = EnumSet.of(RecordType.ENCRYPTED_RECORD_V2, RecordType.ENCRYPTED_DATA_RECORD_V3);

    /** Discovered writable record classes from the generated sample run. */
    private static Map<RecordType, Class<? extends WALRecord>> recordClasses;

    /** Filter types observed when reading the generated WAL segments back from disk. */
    private static Set<RecordType> readTypes;

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName);

        persistent(cfg);

        return cfg;
    }

    /** {@inheritDoc} */
    @Override protected void beforeTestsStarted() throws Exception {
        super.beforeTestsStarted();

        cleanPersistenceDir();

        try {
            writeAndReadSamples();
        }
        finally {
            stopAllGrids();

            cleanPersistenceDir();
        }
    }

    /** {@inheritDoc} */
    @Override protected void afterTestsStopped() throws Exception {
        readTypes = null;
        recordClasses = null;

        super.afterTestsStopped();
    }

    /** Each record type must be covered or explicitly excluded, never both. */
    @Test
    public void testAllRecordTypesAreCovered() {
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

    /** Detects nested or ordinal-encoded enums that the sample generator does not yet populate directly. */
    @Test
    public void testNestedEnumTypesAreKnown() {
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
        Set<Class<?>> visited = new HashSet<>();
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

    /** Walks nested field types once per record class, including array elements and generic arguments. */
    private static void collectEnums(
        Type type,
        Set<Class<?>> visited,
        Set<Class<?>> enums
    ) {
        if (type instanceof WildcardType wcType) {
            for (Type bound : wcType.getUpperBounds())
                collectEnums(bound, visited, enums);

            return;
        }

        if (type instanceof ParameterizedType paramType) {
            for (Type arg : paramType.getActualTypeArguments())
                collectEnums(arg, visited, enums);

            type = paramType.getRawType();
        }

        if (!(type instanceof Class<?> cls))
            return;

        if (cls.isArray()) {
            collectEnums(cls.getComponentType(), visited, enums);

            return;
        }

        if (cls.isEnum()) {
            enums.add(cls);

            return;
        }

        if (!cls.getName().startsWith(IGNITE_PKG)
            || cls.isInterface()
            || CacheObject.class.isAssignableFrom(cls)
            || PageIO.class.isAssignableFrom(cls)
            || CacheObjectValueContext.class.isAssignableFrom(cls)
            || !visited.add(cls))
            return;

        for (Field fld : instanceFields(cls))
            collectEnums(fld.getGenericType(), visited, enums);
    }

    /** Writes generated samples, reads them back offline, verifies obligations, and records observed filter types. */
    private void writeAndReadSamples() throws Exception {
        IgniteEx node = startGrid(0);

        node.cluster().state(ClusterState.ACTIVE);
        node.createCache(DEFAULT_CACHE_NAME);

        WalRecordSamples samples = WalRecordSamples.create(node, DEFAULT_CACHE_NAME);

        writeToWal(node, samples.records());

        List<ReadRecord> read = readWal(samples);

        samples.verifyRead(read, false);

        recordClasses = samples.recordClasses();
        readTypes = read.stream()
            .map(ReadRecord::filterType)
            .collect(Collectors.toCollection(() -> EnumSet.noneOf(RecordType.class)));
    }
}

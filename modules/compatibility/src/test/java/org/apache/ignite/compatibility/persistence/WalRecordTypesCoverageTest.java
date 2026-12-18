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
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.apache.ignite.cluster.ClusterState;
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
import static org.apache.ignite.compatibility.persistence.WalRecordFields.PARTITION_STATE;
import static org.apache.ignite.compatibility.persistence.WalRecordFields.instanceFields;
import static org.apache.ignite.compatibility.persistence.WalRecordSamples.NOT_WRITTEN;
import static org.apache.ignite.compatibility.persistence.WalRecordSamples.NOT_WRITTEN_OPS;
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

    /** Both coverage checks inspect the same records read back from WAL, grouped by filter type. */
    private static Map<String, List<Map<String, String>>> readByType;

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
            readByType = writeAndReadSamples();
        }
        finally {
            stopAllGrids();

            cleanPersistenceDir();
        }
    }

    /** {@inheritDoc} */
    @Override protected void afterTestsStopped() throws Exception {
        readByType = null;

        super.afterTestsStopped();
    }

    /** Each record type must be covered or explicitly excluded, never both. */
    @Test
    public void testAllRecordTypesAreCovered() {
        for (RecordType type : RecordType.values()) {
            boolean covered = type == RecordType.HEADER_RECORD || type == RecordType.SWITCH_SEGMENT_RECORD
                || readByType.containsKey(type.name());
            boolean excluded = NOT_WRITTEN.contains(type.name()) || NO_CLASS.contains(type) || ENCRYPTED.contains(type);

            assertFalse("Covered WAL record type is also listed as excluded [type=" + type + ']',
                covered && excluded);

            assertTrue("WAL record type is not covered: give it a record class, or list it in this test [type=" + type + ']',
                covered || excluded);
        }
    }

    /** Checks direct enum fields and requires explicit coverage of nested enums and encoded partition states. */
    @Test
    public void testAllRecordEnumsAreCovered() throws Exception {
        Set<String> expectedOps = EnumSet.complementOf(NOT_WRITTEN_OPS).stream()
            .map(Enum::name)
            .collect(Collectors.toSet());

        for (Map.Entry<RecordType, Class<? extends WALRecord>> e : WalRecordSamples.sampleRecordClasses().entrySet()) {
            RecordType type = e.getKey();
            Class<? extends WALRecord> recCls = e.getValue();
            List<Map<String, String>> recs = readByType.getOrDefault(type.name(), List.of());
            Set<Class<?>> uncovered = recordEnums(recCls);

            assertFalse("No WAL records read for sample type [type=" + type + ']', recs.isEmpty());

            for (Field fld : instanceFields(recCls)) {
                if (!fld.getType().isEnum())
                    continue;

                assertEnumFieldCovered(recCls, recs, fld.getType(), fld.getName());
                uncovered.remove(fld.getType());
            }

            if (DataRecord.class.isAssignableFrom(recCls)) {
                Set<String> actualOps = recs.stream()
                    .flatMap(m -> m.entrySet().stream())
                    .filter(fld -> fld.getKey().endsWith(".op"))
                    .map(Map.Entry::getValue)
                    .collect(Collectors.toSet());

                assertEquals("Unexpected WAL coverage of GridCacheOperation [record=" +
                    recCls.getSimpleName() + ']', expectedOps, actualOps);

                uncovered.remove(GridCacheOperation.class);
            }

            if (recCls == PartitionMetaStateRecord.class) {
                assertEnumFieldCovered(recCls, recs, GridDhtPartitionState.class, PARTITION_STATE);
                uncovered.remove(GridDhtPartitionState.class);
            }

            assertTrue("Uncovered enums on WAL record: cover their constants in WalRecordSamples, " +
                "or exclude them in this test if they are not stored in the WAL " +
                "[record=" + recCls.getSimpleName() + ", enums=" + uncovered + ']', uncovered.isEmpty());
        }
    }

    /** Checks that the read records for {@code recCls} cover every constant of {@code enumCls} at {@code fieldName}. */
    private static void assertEnumFieldCovered(
        Class<?> recCls,
        List<Map<String, String>> recs,
        Class<?> enumCls,
        String fieldName
    ) {
        Set<String> actual = recs.stream()
            .map(m -> m.get(fieldName))
            .filter(Objects::nonNull)
            .collect(Collectors.toSet());

        Set<String> missing = new TreeSet<>();

        for (Object raw : enumCls.getEnumConstants()) {
            String name = ((Enum<?>)raw).name();

            if (!actual.contains(name))
                missing.add(name);
        }

        assertTrue("Missing enum constants in read WAL records [record=" + recCls.getSimpleName() +
            ", field=" + fieldName + ", missing=" + missing + ']', missing.isEmpty());
    }

    /** Constructor parameters also reveal enums stored as ordinals or hidden behind Object fields. */
    private static Set<Class<?>> recordEnums(Class<?> recCls) {
        Set<Class<?>> enums = new LinkedHashSet<>();
        Set<Class<?>> visited = new HashSet<>();

        collectEnums(recCls, visited, enums);

        for (Constructor<?> ctor : recCls.getDeclaredConstructors()) {
            for (Type paramType : ctor.getGenericParameterTypes())
                collectEnums(paramType, visited, enums);
        }

        return enums;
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

    /** Writes generated samples, reads them back offline, and groups snapshots by WAL filter type. */
    private Map<String, List<Map<String, String>>> writeAndReadSamples() throws Exception {
        IgniteEx node = startGrid(0);

        node.cluster().state(ClusterState.ACTIVE);
        node.createCache(DEFAULT_CACHE_NAME);

        WalRecordSamples samples = WalRecordSamples.create(node, DEFAULT_CACHE_NAME);

        writeToWal(node, samples.records());

        List<Map<String, String>> read = readWal();

        samples.verifyRead(read, false);

        Map<String, List<Map<String, String>>> byType = new HashMap<>();

        for (Map<String, String> fields : read)
            byType.computeIfAbsent(fields.get("filterType"), k -> new ArrayList<>()).add(fields);

        return byType;
    }
}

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
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.pagemem.wal.record.DataEntry;
import org.apache.ignite.internal.pagemem.wal.record.DataRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.processors.cache.CacheObject;
import org.apache.ignite.internal.processors.cache.CacheObjectValueContext;
import org.apache.ignite.internal.processors.cache.GridCacheOperation;
import org.apache.ignite.internal.processors.cache.persistence.tree.io.PageIO;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.junit.Test;

import static org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.offlineSegments;
import static org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.persistent;
import static org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.readSegments;
import static org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.writeToWal;
import static org.apache.ignite.compatibility.persistence.WalSampleRecordsFactory.CONSTRUCTOR_ENUM_FIELDS;
import static org.apache.ignite.compatibility.persistence.WalSampleRecordsFactory.IGNITE_PKG;
import static org.apache.ignite.compatibility.persistence.WalSampleRecordsFactory.NOT_WRITTEN;
import static org.apache.ignite.compatibility.persistence.WalSampleRecordsFactory.enumSampleName;

/**
 * Checks that {@link WalRecordSerializationCompatibilityTest} covers every WAL record type and every constant of all
 * enums reachable from WAL record fields or constructors.
 */
public class WalRecordTypesCoverageTest extends GridCommonAbstractTest {
    /** Types without a record class: no node writes them. */
    private static final Set<RecordType> NO_CLASS = EnumSet.of(
        RecordType.DATA_RECORD, RecordType.ENCRYPTED_DATA_RECORD, RecordType.ENCRYPTED_DATA_RECORD_V2, RecordType.RESERVED,
        RecordType.RESERVED_IDX2, RecordType.CONSISTENT_CUT, RecordType.OUT_OF_ORDER_UPDATE,
        RecordType.ENCRYPTED_OUT_OF_ORDER_UPDATE, RecordType.PARTITION_META_PAGE_DELTA_RECORD_V4,
        RecordType.DATA_PAGE_FRAGMENTED_UPDATE_RECORD, RecordType.MVCC_DATA_RECORD, RecordType.MVCC_TX_RECORD,
        RecordType.MVCC_DATA_PAGE_MARK_UPDATED_RECORD, RecordType.MVCC_DATA_PAGE_TX_STATE_HINT_UPDATED_RECORD,
        RecordType.MVCC_DATA_PAGE_NEW_TX_STATE_HINT_UPDATED_RECORD);

    /** Wire-only types without a record class, written for encrypted caches in {@link WalRecordSerializationCompatibilityTest}. */
    private static final Set<RecordType> ENCRYPTED = EnumSet.of(RecordType.ENCRYPTED_RECORD_V2, RecordType.ENCRYPTED_DATA_RECORD_V3);

    /** Cache operations that {@link DataEntry} forbids in the WAL. */
    private static final EnumSet<GridCacheOperation> NOT_WRITTEN_OPS = EnumSet.of(
        GridCacheOperation.TRANSFORM, GridCacheOperation.RELOAD, GridCacheOperation.NOOP);

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName);

        persistent(cfg);

        return cfg;
    }

    /** {@inheritDoc} */
    @Override protected void beforeTest() throws Exception {
        super.beforeTest();

        cleanPersistenceDir();
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        stopAllGrids();

        cleanPersistenceDir();

        super.afterTest();
    }

    /**
     * Each record type is logged and read back, is written by the WAL manager at a segment boundary, or is listed here.
     */
    @Test
    public void testAllRecordTypesAreCovered() throws Exception {
        Map<String, Map<String, String>> readSamples = writeAndReadSamples();

        for (RecordType type : RecordType.values()) {
            boolean covered = type == RecordType.HEADER_RECORD || type == RecordType.SWITCH_SEGMENT_RECORD
                || readSamples.containsKey(type.name());

            assertFalse("Covered WAL record type is also listed as excluded [type=" + type + ']',
                covered && (NOT_WRITTEN.contains(type.name()) || NO_CLASS.contains(type) || ENCRYPTED.contains(type)));

            assertTrue("WAL record type is not covered: give it a record class, or list it in this test [type=" + type + ']',
                covered || NOT_WRITTEN.contains(type.name()) || NO_CLASS.contains(type) || ENCRYPTED.contains(type));
        }
    }

    /** Each enum reachable from covered record classes has a sample per constant verified at its exact field. */
    @Test
    public void testAllRecordEnumsAreCovered() throws Exception {
        Map<String, Map<String, String>> readSamples = writeAndReadSamples();

        Set<String> expectedOps = EnumSet.complementOf(NOT_WRITTEN_OPS).stream()
            .map(Enum::name)
            .collect(Collectors.toSet());

        for (Map.Entry<RecordType, Class<?>> e : WalSampleRecordsFactory.recordClasses().entrySet()) {
            RecordType type = e.getKey();
            Class<?> recCls = e.getValue();

            if (type == RecordType.HEADER_RECORD || type == RecordType.SWITCH_SEGMENT_RECORD)
                continue;

            Set<Class<?>> directFieldEnums = new HashSet<>();

            for (Field fld : WalSampleRecordsFactory.instanceFields(recCls)) {
                if (!fld.getType().isEnum())
                    continue;

                directFieldEnums.add(fld.getType());

                assertEnumFieldCovered(readSamples, recCls, fld.getType(), fld.getName());
            }

            for (Class<? extends Enum<?>> enumCls : recordEnums(recCls)) {
                if (directFieldEnums.contains(enumCls))
                    continue;

                if (DataRecord.class.isAssignableFrom(recCls) && enumCls == GridCacheOperation.class) {
                    Set<String> actualOps = readSamples.get(type.name()).entrySet().stream()
                        .filter(fld -> fld.getKey().endsWith(".op"))
                        .map(Map.Entry::getValue)
                        .collect(Collectors.toSet());

                    assertEquals("Unexpected WAL coverage of GridCacheOperation [record=" +
                        recCls.getSimpleName() + ']', expectedOps, actualOps);

                    continue;
                }

                String fieldName = CONSTRUCTOR_ENUM_FIELDS.getOrDefault(recCls, Map.of()).get(enumCls);

                assertNotNull("Uncovered enum on WAL record: cover its constants in WalSampleRecordsFactory " +
                    "(or CONSTRUCTOR_ENUM_FIELDS), or exclude it in this test if it is not stored in the WAL " +
                    "[record=" + recCls.getSimpleName() + ", enum=" + enumCls.getName() + ']', fieldName);

                assertEnumFieldCovered(readSamples, recCls, enumCls, fieldName);
            }
        }
    }

    /** Writes all generated samples to WAL on a local node and reads them back from disk, indexed by sample name. */
    private Map<String, Map<String, String>> writeAndReadSamples() throws Exception {
        IgniteEx node = startGrid(0);

        node.cluster().state(ClusterState.ACTIVE);
        node.createCache(DEFAULT_CACHE_NAME);

        Map<String, WALRecord> samples = WalSampleRecordsFactory.samples(node, DEFAULT_CACHE_NAME);

        writeToWal(node, samples.values());

        // The reader converts CDC_DATA_RECORD to DataRecord. Capture the type before that conversion.
        List<RecordType> types = new ArrayList<>();
        List<Map<String, String>> read = readSegments("WAL coverage", offlineSegments().filter((type, ptr) -> {
            types.add(type);

            return true;
        }));

        assertEquals("Unexpected sample record count read from WAL", samples.size(), read.size());
        assertEquals("Unexpected number of WAL type codes", samples.size(), types.size());

        Map<String, Map<String, String>> readSamples = new HashMap<>();
        int idx = 0;

        for (Map.Entry<String, WALRecord> sample : samples.entrySet()) {
            assertEquals("Unexpected WAL type for " + sample.getKey(), sample.getValue().type(), types.get(idx));

            readSamples.put(sample.getKey(), read.get(idx++));
        }

        return readSamples;
    }

    /** Verifies that every constant of {@code enumCls} has a sample whose {@code fieldName} equals the constant name. */
    private static void assertEnumFieldCovered(
        Map<String, Map<String, String>> readSamples,
        Class<?> recCls,
        Class<?> enumCls,
        String fieldName
    ) {
        for (Object raw : enumCls.getEnumConstants()) {
            Enum<?> constant = (Enum<?>)raw;
            Map<String, String> sampleFields = readSamples.get(enumSampleName(recCls, fieldName, constant));

            assertNotNull("No sample for enum constant [record=" + recCls.getSimpleName() +
                ", field=" + fieldName + ", constant=" + constant + ']', sampleFields);
            assertEquals("Unexpected enum value at field [record=" + recCls.getSimpleName() +
                ", field=" + fieldName + ", constant=" + constant + ']', constant.name(), sampleFields.get(fieldName));
        }
    }

    /** @return All enum types reachable from {@code recCls} fields or constructors. */
    private static Set<Class<? extends Enum<?>>> recordEnums(Class<?> recCls) {
        Set<Class<? extends Enum<?>>> enums = new LinkedHashSet<>();
        Set<Class<?>> visited = new HashSet<>();

        collectEnums(recCls, visited, enums);

        for (Constructor<?> ctor : recCls.getDeclaredConstructors()) {
            for (Type paramType : ctor.getGenericParameterTypes())
                collectEnums(paramType, visited, enums);
        }

        return enums;
    }

    /** Collects enum types reachable from {@code type} across Ignite data classes, arrays, and generic parameters. */
    private static void collectEnums(
        Type type,
        Set<Class<?>> visited,
        Set<Class<? extends Enum<?>>> enums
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
            enums.add((Class<? extends Enum<?>>)cls);

            return;
        }

        if (!cls.getName().startsWith(IGNITE_PKG)
            || cls.isInterface()
            || CacheObject.class.isAssignableFrom(cls)
            || PageIO.class.isAssignableFrom(cls)
            || CacheObjectValueContext.class.isAssignableFrom(cls)
            || !visited.add(cls))
            return;

        for (Field fld : WalSampleRecordsFactory.instanceFields(cls))
            collectEnums(fld.getGenericType(), visited, enums);
    }
}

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

import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.pagemem.wal.record.ExchangeRecord;
import org.apache.ignite.internal.pagemem.wal.record.TxRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.pagemem.wal.record.delta.PartitionMetaStateRecord;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtPartitionState;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.apache.ignite.transactions.TransactionState;
import org.junit.Test;

import static org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.logSampleRecords;
import static org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.persistent;
import static org.apache.ignite.compatibility.persistence.WalSampleRecordsFactory.NOT_WRITTEN;

/**
 * Checks that {@link WalRecordSerializationCompatibilityTest} covers each WAL record type and each constant of the enums
 * listed here that records store by ordinal.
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

    /** Types written only for an encrypted cache: covered by the encryption test. */
    private static final Set<RecordType> ENCRYPTED = EnumSet.of(RecordType.ENCRYPTED_RECORD_V2, RecordType.ENCRYPTED_DATA_RECORD_V3);

    /**
     * Enums that records store by ordinal, by the record class that must have a sample for each constant.
     * {@code GridCacheOperation} is not here: a data entry accepts only four of its constants, and the sample entries list them.
     */
    private static final Map<Class<? extends WALRecord>, Class<? extends Enum<?>>> ORDINAL_ENUMS = Map.of(
        TxRecord.class, TransactionState.class,
        ExchangeRecord.class, ExchangeRecord.Type.class,
        PartitionMetaStateRecord.class, GridDhtPartitionState.class);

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
     * Each constant of an enum from {@code ORDINAL_ENUMS} has a sample of its own that carries the constant by name.
     */
    @Test
    public void testAllRecordTypesAreCovered() throws Exception {
        Map<String, Map<String, String>> logged = logSampleRecords(startGrid(0));

        for (RecordType type : RecordType.values()) {
            boolean covered = type == RecordType.HEADER_RECORD || type == RecordType.SWITCH_SEGMENT_RECORD
                || logged.containsKey(type.name());

            assertFalse("Covered WAL record type is also listed as excluded [type=" + type + ']',
                covered && (NOT_WRITTEN.contains(type.name()) || NO_CLASS.contains(type) || ENCRYPTED.contains(type)));

            assertTrue("WAL record type is not covered: give it a record class, or list it in this test [type=" + type + ']',
                covered || NOT_WRITTEN.contains(type.name()) || NO_CLASS.contains(type) || ENCRYPTED.contains(type));
        }

        ORDINAL_ENUMS.forEach((recCls, enumCls) -> {
            for (Enum<?> constant : enumCls.getEnumConstants()) {
                Map<String, String> sample = logged.get(recCls.getSimpleName() + '.' + constant.name());

                assertTrue("No sample names the enum constant [record=" + recCls.getSimpleName() + ", constant=" + constant + ']',
                    sample != null && sample.containsValue(constant.name()));
            }
        });
    }
}

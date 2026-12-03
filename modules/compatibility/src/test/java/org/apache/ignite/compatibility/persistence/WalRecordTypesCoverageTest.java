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

import java.util.Map;
import java.util.TreeMap;
import org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.SampleWriter;
import org.apache.ignite.internal.pagemem.wal.record.WALRecord.RecordType;
import org.apache.ignite.internal.processors.cache.persistence.wal.SegmentEofException;
import org.apache.ignite.internal.processors.cache.persistence.wal.serializer.RecordSerializer;
import org.apache.ignite.testframework.GridTestUtils;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.junit.Test;

import static org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.hasReason;
import static org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.readRecord;
import static org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.sampleWriter;
import static org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.serializeRecord;
import static org.junit.Assert.assertArrayEquals;

/**
 * Checks that {@link WalRecordSerializationCompatibilityTest} covers each WAL record type of the current version:
 * a new type with neither a sample nor a reason not to have it fails the test.
 */
public class WalRecordTypesCoverageTest extends GridCommonAbstractTest {
    /** Each record type has a sample that is written and read back, or a reason not to have it, but not both. */
    @Test
    public void testAllRecordTypesAreCovered() throws Exception {
        try {
            SampleWriter writer = sampleWriter(startGrid(0));

            Map<String, String> errors = new TreeMap<>();

            for (RecordType type : RecordType.values()) {
                try {
                    byte[] written = writer.write(type);

                    if (written == null && !hasReason(type))
                        fail("Neither a sample nor a reason not to have it, see NO_SAMPLE");

                    if (written != null && hasReason(type))
                        fail("There is a sample, the reason in NO_SAMPLE is out of date");

                    if (written != null)
                        checkRead(type, written, writer);
                }
                catch (Throwable e) {
                    log.error("Failed to check a WAL record type [type=" + type + ']', e);

                    errors.put(type.name(), e.toString());
                }
            }

            assertTrue("WAL record types are not covered: " + errors, errors.isEmpty());
        }
        finally {
            stopAllGrids();
        }
    }

    /** Checks that the record is read and written back into the same bytes. */
    private void checkRead(RecordType type, byte[] written, SampleWriter writer) throws Exception {
        RecordSerializer ser = writer.serializer(type);

        // The mark of the segment end: the reader stops on it.
        if (type == RecordType.SWITCH_SEGMENT_RECORD) {
            GridTestUtils.assertThrows(log, () -> readRecord(written, ser), SegmentEofException.class, null);

            return;
        }

        // The reader returns CdcDataRecord as DataRecord.
        byte[] expRead = type == RecordType.CDC_DATA_RECORD ? writer.write(RecordType.DATA_RECORD_V2) : written;

        assertArrayEquals("WAL record differs after read by the current code", expRead, serializeRecord(ser, readRecord(written, ser)));
    }
}

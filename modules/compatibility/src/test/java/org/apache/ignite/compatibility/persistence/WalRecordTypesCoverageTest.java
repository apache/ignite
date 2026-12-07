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

import org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.WalRecordsExport;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.junit.Test;

import static org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.persistence;
import static org.apache.ignite.compatibility.persistence.WalRecordSerializationCompatibilityTest.writeSampleRecords;

/**
 * Checks that {@link WalRecordSerializationCompatibilityTest} covers each WAL record class of the current version:
 * a new class of records fails the test if its sample cannot be written and read back.
 */
public class WalRecordTypesCoverageTest extends GridCommonAbstractTest {
    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName);

        persistence(cfg);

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

    /** Each class of records the current version writes has a sample that is written and read back. */
    @Test
    public void testAllRecordTypesAreCovered() throws Exception {
        WalRecordsExport export = writeSampleRecords(startGrid(0));

        assertTrue("WAL record types are not covered: " + export.errors(), export.errors().isEmpty());
    }
}

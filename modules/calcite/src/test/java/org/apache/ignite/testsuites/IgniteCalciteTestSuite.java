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

package org.apache.ignite.testsuites;

import org.apache.ignite.internal.processors.query.calcite.exec.LogicalRelImplementorTest;
import org.apache.ignite.internal.processors.query.calcite.exec.NumericTypesPrecisionsTest;
import org.apache.ignite.internal.processors.query.calcite.message.CalciteCommunicationMessageSerializationTest;
import org.apache.ignite.internal.processors.query.calcite.schema.IgniteStatisticsImplRollingUpgradeTest;
import org.apache.ignite.internal.processors.query.calcite.schema.IgniteStatisticsImplTest;
import org.apache.ignite.internal.processors.query.calcite.sql.ParserCodegenResourcesTest;
import org.apache.ignite.internal.processors.query.calcite.sql.SqlCustomParserTest;
import org.apache.ignite.internal.processors.query.calcite.sql.SqlReservedWordsTest;
import org.apache.ignite.internal.processors.query.calcite.sql.SqlSelectForUpdateParserTest;
import org.apache.ignite.internal.processors.tx.SqlTransactionsDmlTest;
import org.apache.ignite.internal.processors.tx.SqlTransactionsIsolationTest;
import org.apache.ignite.internal.processors.tx.SqlTransactionsSavepointTest;
import org.apache.ignite.internal.processors.tx.SqlTransactionsTopologyChangeTest;
import org.apache.ignite.internal.processors.tx.SqlTransactionsUnsupportedModesTest;
import org.apache.ignite.internal.processors.tx.TxIntegrationTest;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

/**
 * Calcite tests.
 */
@Suite
@SelectClasses({
    UtilTestSuite.class,

    ParserCodegenResourcesTest.class,
    SqlCustomParserTest.class,
    SqlReservedWordsTest.class,
    SqlSelectForUpdateParserTest.class,
    LogicalRelImplementorTest.class,

    CalciteCommunicationMessageSerializationTest.class,

    NumericTypesPrecisionsTest.class,

    SqlTransactionsIsolationTest.class,
    SqlTransactionsUnsupportedModesTest.class,
    SqlTransactionsSavepointTest.class,
    SqlTransactionsTopologyChangeTest.class,
    TxIntegrationTest.class,
    IgniteStatisticsImplTest.class,
    IgniteStatisticsImplRollingUpgradeTest.class,
    SqlTransactionsDmlTest.class,
})
public class IgniteCalciteTestSuite {
}

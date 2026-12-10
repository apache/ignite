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

package org.apache.ignite.internal;

import org.apache.ignite.IgniteLogger;
import org.apache.ignite.internal.processors.metric.GridMetricManager;
import org.apache.ignite.internal.processors.metric.MetricRegistryImpl;
import org.apache.ignite.logger.NullLogger;
import org.apache.ignite.spi.metric.LongMetric;
import org.apache.ignite.testframework.junits.GridTestKernalContext;
import org.junit.Test;

import static org.junit.Assert.assertEquals;

/** Tests {@link GridLoggerProxy} metrics. */
public class GridLoggerProxyMetricsTest {
    /** */
    @Test
    public void testLogMessagesMetrics() {
        GridLoggerProxy log = new GridLoggerProxy(NullLogger.INSTANCE);
        IgniteLogger nestedCategory = log.getLogger("category").getLogger("nested category");

        log.warning("warning");
        log.warning("warning", new Exception());
        nestedCategory.warning("marker", "warning", null);
        log.error("error");

        GridMetricManager metricMgr = new GridTestKernalContext(NullLogger.INSTANCE).metric();

        log.registerMetrics(metricMgr);

        MetricRegistryImpl mreg = metricMgr.registry(GridLoggerProxy.LOGGING_METRICS);
        LongMetric warnings = mreg.findMetric("WarningCount");
        LongMetric errors = mreg.findMetric("ErrorCount");

        assertEquals(3, warnings.value());
        assertEquals(1, errors.value());

        log.error("error", new Exception());
        nestedCategory.error("marker", "error", null);

        assertEquals(3, warnings.value());
        assertEquals(3, errors.value());
    }
}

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
import org.apache.ignite.testframework.GridTestClassLoader;
import org.junit.Test;

import static org.apache.ignite.IgniteSystemProperties.IGNITE_LOG_GRID_NAME;
import static org.apache.ignite.IgniteSystemProperties.IGNITE_LOG_INSTANCE_NAME;
import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Tests {@link GridLoggerProxy} metrics. */
public class GridLoggerProxyMetricsTest {
    /** */
    @Test
    public void testLogMessagesMetrics() {
        GridLoggerProxy log = logger();

        log.warning("warning");
        log.warning("warning", new Exception());
        log.warning("marker", "warning", null);
        log.error("error");
        log.error("error", new Exception());
        log.error("marker", "error", null);

        MetricRegistryImpl mreg = register(log);

        assertEquals(3, mreg.<LongMetric>findMetric("WarningCount").value());
        assertEquals(3, mreg.<LongMetric>findMetric("ErrorCount").value());
    }

    /** Categories share their root's counters, while independent roots have separate counters. */
    @Test
    public void testSharedCategoriesAndIndependentRoots() {
        GridLoggerProxy first = logger();
        GridLoggerProxy second = logger();

        IgniteLogger category = first.getLogger("first category");
        IgniteLogger nestedCategory = category.getLogger("nested category");
        IgniteLogger anotherCategory = first.getLogger("another category");

        LongMetric firstErrCnt = register((GridLoggerProxy)nestedCategory).findMetric("ErrorCount");
        LongMetric secondErrCnt = register(second).findMetric("ErrorCount");

        first.error("root");
        category.error("category");
        nestedCategory.error("nested category");
        anotherCategory.error("another category");

        assertEquals(4, firstErrCnt.value());
        assertEquals(0, secondErrCnt.value());

        second.error("independent root");

        assertEquals(4, firstErrCnt.value());
        assertEquals(1, secondErrCnt.value());
    }

    /** CDC prefixes omit an absent node ID for both supported instance-name properties. */
    @Test
    public void testCdcInstanceNamePrefix() throws Exception {
        String proxyName = GridLoggerProxy.class.getName();
        String previousInstanceName = System.getProperty(IGNITE_LOG_INSTANCE_NAME);
        String previousGridName = System.getProperty(IGNITE_LOG_GRID_NAME);

        for (String prop : new String[] {IGNITE_LOG_INSTANCE_NAME, IGNITE_LOG_GRID_NAME}) {
            System.clearProperty(IGNITE_LOG_INSTANCE_NAME);
            System.clearProperty(IGNITE_LOG_GRID_NAME);
            System.setProperty(prop, "true");

            try {
                // The prefix flag is static final, so initialize the proxy in a fresh loader for each property.
                ClassLoader ldr = new GridTestClassLoader(proxyName, proxyName + "$1");

                for (String id : new String[] {null, "12345678"}) {
                    IgniteLogger impl = mock(IgniteLogger.class);
                    IgniteLogger proxy = (IgniteLogger)ldr.loadClass(proxyName)
                        .getConstructor(IgniteLogger.class, Object.class, String.class, String.class)
                        .newInstance(impl, null, "cdc-metrics-demo", id);

                    proxy.warning("test message");

                    verify(impl).warning("<cdc-metrics-demo" + (id == null ? "" : "-" + id) + "> test message");
                }
            }
            finally {
                if (previousInstanceName == null)
                    System.clearProperty(IGNITE_LOG_INSTANCE_NAME);
                else
                    System.setProperty(IGNITE_LOG_INSTANCE_NAME, previousInstanceName);

                if (previousGridName == null)
                    System.clearProperty(IGNITE_LOG_GRID_NAME);
                else
                    System.setProperty(IGNITE_LOG_GRID_NAME, previousGridName);
            }
        }
    }

    /** @return Logger with a no-op backend. */
    private GridLoggerProxy logger() {
        return new GridLoggerProxy(NullLogger.INSTANCE, null, null, "node-id");
    }

    /** @return New registry with the logger's metrics registered. */
    private MetricRegistryImpl register(GridLoggerProxy log) {
        MetricRegistryImpl mreg = new MetricRegistryImpl(GridLoggerProxy.LOGGING_METRICS, null, null, null, null);
        GridMetricManager metricMgr = mock(GridMetricManager.class);

        when(metricMgr.registry(GridLoggerProxy.LOGGING_METRICS)).thenReturn(mreg);

        log.registerMetrics(metricMgr);

        return mreg;
    }
}

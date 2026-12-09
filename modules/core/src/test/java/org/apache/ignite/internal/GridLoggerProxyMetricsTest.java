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
        IgniteLogger nestedCategory = log.getLogger("category").getLogger("nested category");

        log.warning("warning");
        log.warning("warning", new Exception());
        nestedCategory.warning("marker", "warning", null);
        log.error("error");
        log.error("error", new Exception());
        nestedCategory.error("marker", "error", null);

        MetricRegistryImpl mreg = register(log);

        assertEquals(3, mreg.<LongMetric>findMetric("WarningCount").value());
        assertEquals(3, mreg.<LongMetric>findMetric("ErrorCount").value());
    }

    /** CDC passes messages to the configured logger unchanged with either instance-name property set. */
    @Test
    public void testCdcPreservesLogMessages() throws Exception {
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

                IgniteLogger impl = mock(IgniteLogger.class);
                IgniteLogger proxy = (IgniteLogger)ldr.loadClass(proxyName).getConstructor(IgniteLogger.class)
                    .newInstance(impl);

                when(impl.getLogger("category")).thenReturn(impl);

                proxy.warning("test warning");
                proxy.getLogger("category").error("test error");

                verify(impl).warning("test warning");
                verify(impl).error("test error");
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

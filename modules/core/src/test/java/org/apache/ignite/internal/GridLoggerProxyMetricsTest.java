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

import java.net.URL;
import java.net.URLClassLoader;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.internal.processors.metric.GridMetricManager;
import org.apache.ignite.internal.processors.metric.MetricRegistryImpl;
import org.apache.ignite.spi.metric.LongMetric;
import org.junit.Test;

import static org.apache.ignite.IgniteSystemProperties.IGNITE_LOG_GRID_NAME;
import static org.apache.ignite.IgniteSystemProperties.IGNITE_LOG_INSTANCE_NAME;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Tests {@link GridLoggerProxy} metrics. */
public class GridLoggerProxyMetricsTest {
    /** */
    @Test
    public void testLogMessagesMetrics() {
        GridLoggerProxy log = logger();

        log.trace("trace");
        log.trace("marker", "trace");
        log.debug("debug");
        log.debug("marker", "debug");
        log.info("info");
        log.info("marker", "info");
        log.getLogger(getClass()).info("info from category logger");
        log.warning("warning");
        log.warning("warning", new Exception());
        log.warning("marker", "warning", null);
        log.error("error");
        log.error("error", new Exception());
        log.error("marker", "error", null);

        MetricRegistryImpl mreg = new MetricRegistryImpl(GridLoggerProxy.LOGGING_METRICS, null, null, null, null);

        log.registerMetrics(metricManager(mreg));

        assertNull(mreg.findMetric("trace"));
        assertNull(mreg.findMetric("debug"));
        assertNull(mreg.findMetric("info"));
        assertEquals(3, metricValue(mreg, "WarningCount"));
        assertEquals(3, metricValue(mreg, "ErrorCount"));
    }

    /** Categories share their root's counters, while independent roots have separate counters. */
    @Test
    public void testSharedCategoriesAndIndependentRoots() {
        GridLoggerProxy first = logger();
        GridLoggerProxy second = logger();

        IgniteLogger category = first.getLogger("first category");
        IgniteLogger nestedCategory = category.getLogger("nested category");
        IgniteLogger anotherCategory = first.getLogger("another category");

        MetricRegistryImpl firstReg = new MetricRegistryImpl(GridLoggerProxy.LOGGING_METRICS, null, null, null, null);
        MetricRegistryImpl secondReg = new MetricRegistryImpl(GridLoggerProxy.LOGGING_METRICS, null, null, null, null);

        ((GridLoggerProxy)nestedCategory).registerMetrics(metricManager(firstReg));
        second.registerMetrics(metricManager(secondReg));

        first.error("root");
        category.error("category");
        nestedCategory.error("nested category");
        anotherCategory.error("another category");

        assertEquals(4, metricValue(firstReg, "ErrorCount"));
        assertEquals(0, metricValue(secondReg, "ErrorCount"));

        second.error("independent root");

        assertEquals(4, metricValue(firstReg, "ErrorCount"));
        assertEquals(1, metricValue(secondReg, "ErrorCount"));
    }

    /** CDC prefixes omit an absent node ID for both supported instance-name properties. */
    @Test
    public void testCdcInstanceNamePrefix() throws Exception {
        String proxyName = GridLoggerProxy.class.getName();
        URL classes = GridLoggerProxy.class.getProtectionDomain().getCodeSource().getLocation();
        String previousInstanceName = System.getProperty(IGNITE_LOG_INSTANCE_NAME);
        String previousGridName = System.getProperty(IGNITE_LOG_GRID_NAME);

        for (String prop : new String[] {IGNITE_LOG_INSTANCE_NAME, IGNITE_LOG_GRID_NAME}) {
            System.clearProperty(IGNITE_LOG_INSTANCE_NAME);
            System.clearProperty(IGNITE_LOG_GRID_NAME);
            System.setProperty(prop, "true");

            // The prefix flag is static final, so initialize the proxy in a fresh loader for each property.
            try (URLClassLoader loader = new URLClassLoader(new URL[] {classes}, getClass().getClassLoader()) {
                @Override protected synchronized Class<?> loadClass(String name, boolean resolve)
                    throws ClassNotFoundException {
                    if (!name.equals(proxyName) && !name.startsWith(proxyName + '$'))
                        return super.loadClass(name, resolve);

                    Class<?> cls = findLoadedClass(name);

                    if (cls == null)
                        cls = findClass(name);

                    if (resolve)
                        resolveClass(cls);

                    return cls;
                }
            }) {
                for (String id : new String[] {null, "12345678"}) {
                    IgniteLogger impl = mock(IgniteLogger.class);
                    IgniteLogger proxy = (IgniteLogger)loader.loadClass(proxyName)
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

    /**
     * @return Logger with a mocked backend.
     */
    private GridLoggerProxy logger() {
        IgniteLogger impl = mock(IgniteLogger.class);

        when(impl.getLogger(any())).thenReturn(impl);

        return new GridLoggerProxy(impl, null, null, "node-id");
    }

    /**
     * @param mreg Metrics registry.
     * @return Metric manager returning the registry for log counters.
     */
    private GridMetricManager metricManager(MetricRegistryImpl mreg) {
        GridMetricManager metricMgr = mock(GridMetricManager.class);

        when(metricMgr.registry(GridLoggerProxy.LOGGING_METRICS)).thenReturn(mreg);

        return metricMgr;
    }

    /**
     * @param mreg Metrics registry.
     * @param name Metric name.
     * @return Metric value.
     */
    private long metricValue(MetricRegistryImpl mreg, String name) {
        return mreg.<LongMetric>findMetric(name).value();
    }
}

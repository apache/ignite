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

package org.apache.ignite.internal.metric;

import org.apache.ignite.internal.processors.metric.GridMetricManager;
import org.apache.ignite.internal.processors.metric.MetricRegistryImpl;
import org.apache.ignite.internal.util.IgniteAssert;
import org.apache.ignite.spi.metric.DoubleMetric;
import org.apache.ignite.spi.metric.LongMetric;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.junit.Test;

import static org.apache.ignite.internal.util.IgniteUtils.getTotalMemoryAvailable;

/** */
public class SystemMetricsTest extends GridCommonAbstractTest {
    /** {@inheritDoc} */
    @Override protected void beforeTestsStarted() throws Exception {
        super.beforeTestsStarted();

        startGrid(0);
    }

    /** {@inheritDoc} */
    @Override protected void afterTestsStopped() throws Exception {
        super.afterTestsStopped();

        stopAllGrids();
    }

    /**
     * Checks that the process CPU load metric is positive.
     */
    @Test
    public void testCpuLoadMetric() {
        MetricRegistryImpl sysReg = grid(0).context().metric().registry(GridMetricManager.SYS_METRICS);

        DoubleMetric cpuLoad = sysReg.doubleMetric(GridMetricManager.CPU_LOAD, GridMetricManager.CPU_LOAD_DESCRIPTION);

        double loadVal = cpuLoad.value();

        assertTrue("CPU Load is negative: " + loadVal, loadVal >= 0);
    }

    /**
     * Checks that the total physical memory has a positive value.
     */
    @Test
    public void testTotalSystemMemory() {
        long phyMem = getTotalMemoryAvailable();

        assertTrue("Total system memory size is negative: " + phyMem, phyMem >= 0);
    }

    /** Checks that a failed assertion is counted and exposed as a system metric. */
    @Test
    public void testFailedAssertionCountMetric() {
        MetricRegistryImpl sysReg = grid(0).context().metric().registry(GridMetricManager.SYS_METRICS);

        LongMetric cnt = sysReg.findMetric(GridMetricManager.FAILED_ASSERTION_CNT);

        assertNotNull(cnt);

        long cntBefore = cnt.value();

        AssertionError err = null;

        try {
            IgniteAssert.assertTrue(() -> false, () -> "Expected assertion failure.");
        }
        catch (AssertionError e) {
            err = e;
        }

        if (err == null)
            throw new AssertionError("Assertion error is expected.");

        assertEquals("Expected assertion failure.", err.getMessage());
        assertEquals(cntBefore + 1, cnt.value());
    }

    /** Checks that assertions are skipped and the metric is not incremented when disabled. */
    @Test
    public void testAssertionsDisabledByProperty() {
        boolean oldVal = IgniteAssert.IGNITE_EA;

        try {
            IgniteAssert.IGNITE_EA = false;

            MetricRegistryImpl sysReg = grid(0).context().metric().registry(GridMetricManager.SYS_METRICS);

            LongMetric cnt = sysReg.findMetric(GridMetricManager.FAILED_ASSERTION_CNT);

            assertNotNull(cnt);

            long cntBefore = cnt.value();

            IgniteAssert.assertTrue(() -> false, () -> "Must be ignored.");
            IgniteAssert.assertTrue(() -> false);

            assertEquals(cntBefore, cnt.value());
        }
        finally {
            IgniteAssert.IGNITE_EA = oldVal;
        }
    }
}

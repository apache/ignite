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
 *
 */

package org.apache.ignite.internal.metric;

/**
 * Holder of IO statistics.
 */
public interface IoStatisticsHolder {
    /** Tracks a cache row lookup by a query because index inline data was insufficient. */
    public default void trackFullRowRead() {
        // No-op.
    }

    /**
     * Track logical read of given page.
     *
     * @param pageAddr Address of page.
     */
    public void trackLogicalRead(long pageAddr);

    /**
     * Track physical and logical read of given page.
     *
     * @param pageAddr start address of page.
     */
    public void trackPhysicalAndLogicalRead(long pageAddr);

    /**
     * Track insert data to the page.
     *
     * @param bytes Bytes inserted.
     */
    public void trackPageInsertData(long bytes);

    /**
     * Track remove data from the page.
     *
     * @param bytes Bytes removed.
     */
    public void trackPageRemoveData(long bytes);

    /**
     * @return Number of logical reads.
     */
    public long logicalReads();

    /**
     * @return Number of physical reads.
     */
    public long physicalReads();

    /**
     * @return Metric registry name.
     */
    public String metricRegistryName();
}

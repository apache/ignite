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

package org.apache.ignite.compatibility.ru.scenarios;

import java.util.ArrayList;
import java.util.List;
import org.apache.ignite.compatibility.ru.scenarios.CacheWorkloads.CacheLifecycleWorkload;
import org.apache.ignite.compatibility.ru.scenarios.CacheWorkloads.CacheWorkload;
import org.apache.ignite.compatibility.ru.scenarios.CacheWorkloads.ThinCacheWorkload;
import org.apache.ignite.compatibility.ru.scenarios.CacheWorkloads.TransactionWorkload;
import org.apache.ignite.compatibility.ru.scenarios.ComputeAndServiceWorkloads.ComputeWorkload;
import org.apache.ignite.compatibility.ru.scenarios.ComputeAndServiceWorkloads.ServiceLifecycleWorkload;
import org.apache.ignite.compatibility.ru.scenarios.ComputeAndServiceWorkloads.ServiceWorkload;
import org.apache.ignite.compatibility.ru.scenarios.QueryWorkloads.ScanWorkload;
import org.apache.ignite.compatibility.ru.scenarios.QueryWorkloads.SqlWorkload;
import org.apache.ignite.compatibility.ru.scenarios.QueryWorkloads.TextWorkload;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.RebalanceTransferMode;
import org.apache.ignite.compatibility.ru.scenarios.SubscriptionWorkloads.ContinuousQueryWorkload;
import org.apache.ignite.compatibility.ru.scenarios.SubscriptionWorkloads.EventListenerWorkload;
import org.apache.ignite.compatibility.ru.scenarios.ThinClientWorkload.ThinApiWorkload;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;

import static org.apache.ignite.cache.CacheAtomicityMode.ATOMIC;
import static org.apache.ignite.cache.CacheAtomicityMode.TRANSACTIONAL;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.IN_MEM_REGION;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.RebalanceTransferMode.AUTO;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.RebalanceTransferMode.FULL;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.RebalanceTransferMode.HISTORICAL;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage.IN_MEMORY;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage.MIXED;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage.PDS;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeNode.CACHE;

/** Rolling upgrade and rollback under concurrent user load. */
@RunWith(Parameterized.class)
public class RollingUpgradeScenarioTest extends AbstractRollingUpgradeTest {
    /** Transfer kind expected when a server rejoins. */
    @Parameter(1)
    public RebalanceTransferMode transfer;

    /** Wait for rebalance between replacements instead of using a fixed interval. */
    @Parameter(2)
    public boolean waitForRebalance;

    /** Roll back after replacing half the servers. */
    @Parameter(3)
    public boolean rollback;

    /** Workloads executed on the versioned client nodes. */
    @Parameter(4)
    public Workload[] clientWorkloads;

    /** @return Supported combinations, with fresh workload instances for each run. */
    @Parameters(name = "storage={0}, transfer={1}, waitForRebalance={2}, rollback={3}")
    public static List<Object[]> parameters() {
        List<Object[]> params = new ArrayList<>();

        for (boolean rollback : List.of(false, true)) {
            params.add(new Object[] {IN_MEMORY, AUTO, true, rollback, new Workload[] {
                new CacheWorkload(ATOMIC), new CacheWorkload(TRANSACTIONAL), new CacheLifecycleWorkload(),
                new ContinuousQueryWorkload(), new EventListenerWorkload(),
                new ComputeWorkload(), new ServiceWorkload(), new ServiceLifecycleWorkload(),
                new ScanWorkload(), new TextWorkload(), new SqlWorkload(true), new SqlWorkload(false), new ThinApiWorkload()
            }});

            params.add(new Object[] {IN_MEMORY, AUTO, false, rollback, new Workload[] {
                new CacheWorkload(ATOMIC), new CacheWorkload(TRANSACTIONAL), new CacheLifecycleWorkload(),
                new ThinCacheWorkload(false), new ThinCacheWorkload(true)
            }});

            params.add(new Object[] {PDS, FULL, true, rollback,
                new Workload[] {new CacheWorkload(ATOMIC), new CacheWorkload(TRANSACTIONAL)}});

            params.add(new Object[] {MIXED, HISTORICAL, true, rollback,
                new Workload[] {new TransactionWorkload(CACHE, null), new TransactionWorkload("ru-in-mem-cache", IN_MEM_REGION)}});
        }

        return params;
    }

    /** Verify the selected workloads throughout the upgrade or rollback. */
    @Test
    public void testRollingUpgrade() throws Exception {
        RollingUpgradeConfig cfg = new RollingUpgradeConfig(storage, waitForRebalance, transfer);

        runScenario(cfg, rollback, null, clientWorkloads);
    }
}

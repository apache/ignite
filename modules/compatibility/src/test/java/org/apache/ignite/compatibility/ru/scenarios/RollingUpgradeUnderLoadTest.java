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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.compatibility.ru.scenarios.ComputeAndServiceWorkloads.ComputeWorkload;
import org.apache.ignite.compatibility.ru.scenarios.ComputeAndServiceWorkloads.ServiceLifecycleWorkload;
import org.apache.ignite.compatibility.ru.scenarios.ComputeAndServiceWorkloads.ServiceWorkload;
import org.apache.ignite.compatibility.ru.scenarios.QueryWorkloads.ScanWorkload;
import org.apache.ignite.compatibility.ru.scenarios.QueryWorkloads.SqlWorkload;
import org.apache.ignite.compatibility.ru.scenarios.QueryWorkloads.TextWorkload;
import org.apache.ignite.compatibility.ru.scenarios.QueryWorkloads.ThinQueryWorkload;
import org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.RebalanceTransferMode;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;

import static org.apache.ignite.cache.CacheAtomicityMode.ATOMIC;
import static org.apache.ignite.cache.CacheAtomicityMode.TRANSACTIONAL;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.RebalanceTransferMode.AUTO;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.RebalanceTransferMode.FULL;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.RebalanceTransferMode.HISTORICAL;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage.IN_MEMORY;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage.MIXED;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage.PDS;

/** Tests concurrent client workloads during RU/RD. */
@RunWith(Parameterized.class)
public class RollingUpgradeUnderLoadTest extends AbstractRollingUpgradeTest {
    /** Transfer kind expected when a server rejoins. */
    @Parameter(1)
    public RebalanceTransferMode transfer;

    /** Wait for rebalance between replacements instead of using a fixed interval. */
    @Parameter(2)
    public boolean waitForRebalance;

    /** Roll back after replacing half the servers. */
    @Parameter(3)
    public boolean rollback;

    /** Cache modes exercised by both client APIs. */
    @Parameter(4)
    public List<CacheAtomicityMode> modes;

    /** Use Calcite instead of H2 on all nodes. */
    @Parameter(5)
    public boolean calcite;

    /**
     * Persistent cache creation and removal on every topology can exceed the standard test timeout.
     * Run PDS and MIXED separately for each cache mode to shorten each test while retaining the full RU or RD sequence.
     * In-memory tests share one cluster for both modes to avoid extra restarts.
     * {@code RU_IN_MEMORY} and {@code RD_IN_MEMORY} run once per SQL engine. Append {@code _H2} or {@code _CALCITE}
     * to select one engine, e.g. {@code -Dru.scenarios=RU_IN_MEMORY_H2,RD_PDS_ATOMIC}.
     *
     * @return Supported combinations of storage, rebalance, direction and cache modes.
     */
    @Parameters(name = "storage={0}, transfer={1}, waitForRebalance={2}, rollback={3}, modes={4}, calcite={5}")
    public static List<Object[]> parameters() {
        Map<String, Object[]> params = new LinkedHashMap<>();
        List<CacheAtomicityMode> modes = List.of(ATOMIC, TRANSACTIONAL);

        for (boolean rollback : List.of(false, true)) {
            String prefix = rollback ? "RD_" : "RU_";

            params.put(prefix + "IN_MEMORY_H2", new Object[] {IN_MEMORY, AUTO, true, rollback, modes, false});
            params.put(prefix + "IN_MEMORY_CALCITE", new Object[] {IN_MEMORY, AUTO, true, rollback, modes, true});
            params.put(prefix + "IN_MEMORY_TIMER", new Object[] {IN_MEMORY, AUTO, false, rollback, modes, false});

            for (CacheAtomicityMode mode : modes) {
                params.put(prefix + "PDS_" + mode, new Object[] {PDS, FULL, true, rollback, List.of(mode), false});
                params.put(prefix + "MIXED_" + mode, new Object[] {MIXED, HISTORICAL, true, rollback, List.of(mode), false});
            }
        }

        String selected = System.getProperty("ru.scenarios");

        if (selected == null)
            return new ArrayList<>(params.values());

        List<Object[]> res = new ArrayList<>();

        for (String entry : selected.split(",", -1)) {
            String name = entry.trim();

            if (name.equals("RU_IN_MEMORY") || name.equals("RD_IN_MEMORY")) {
                res.add(params.get(name + "_H2"));
                res.add(params.get(name + "_CALCITE"));

                continue;
            }

            Object[] scenario = params.get(name);

            if (scenario == null)
                throw new IllegalArgumentException("Unknown RU/RD scenario: " + name + "; expected one of " + params.keySet());

            res.add(scenario);
        }

        return res;
    }

    /** Verify the selected workloads throughout the upgrade or rollback. */
    @Test
    public void testRollingUpgrade() throws Exception {
        List<Workload> loads = new ArrayList<>(SubscriptionWorkloads.create());

        for (CacheAtomicityMode mode : modes)
            loads.addAll(CacheWorkloads.create(mode, storage == MIXED));

        RollingUpgradeConfig cfg = new RollingUpgradeConfig(storage, waitForRebalance, transfer, calcite);

        if (cfg.sqlEnabled()) {
            loads.add(new ComputeWorkload());
            loads.add(new ServiceWorkload());
            loads.add(new ServiceLifecycleWorkload());
            loads.add(new ScanWorkload());
            loads.add(new TextWorkload());
            loads.add(new SqlWorkload());
            loads.add(new ThinQueryWorkload(cfg.engineName()));
        }

        runScenario(cfg, rollback, null, loads.toArray(new Workload[0]));
    }
}

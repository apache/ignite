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

package org.apache.ignite.internal.management.safestopsets;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.PartitionLossPolicy;

import static org.junit.Assert.assertEquals;

/**
 * Inputs of a {@link TestSafeToStopSetsContext} and the expected shape of a strategy answer, shared by the
 * strategy tests: node IDs, cache group configurations, affinity node set sizes and the flattening of an
 * all-singletons result. A single definition keeps the twins from drifting apart.
 */
final class SafeToStopSetsTestUtils {
    /**
     * @param n Number of nodes.
     * @return Node IDs, in snapshot order.
     */
    static List<UUID> ids(int n) {
        List<UUID> res = new ArrayList<>(n);

        for (int i = 0; i < n; i++)
            res.add(UUID.randomUUID());

        return res;
    }

    /**
     * @param name Group name.
     * @param backups Number of backups.
     * @return Partitioned group configuration.
     */
    static CacheGroupInfo grp(String name, int backups) {
        return new CacheGroupInfo(name, CacheMode.PARTITIONED, backups, PartitionLossPolicy.READ_WRITE_SAFE, null);
    }

    /**
     * @param name Group name.
     * @return Replicated group configuration, with the {@code Integer.MAX_VALUE} backups of the real
     *      configuration.
     */
    static CacheGroupInfo repl(String name) {
        return new CacheGroupInfo(name, CacheMode.REPLICATED, Integer.MAX_VALUE, PartitionLossPolicy.READ_WRITE_SAFE, null);
    }

    /**
     * @param name Group name.
     * @param affinityNodes Size of the affinity node set.
     * @return Affinity node set size of the one group.
     */
    static Map<String, Integer> aff(String name, int affinityNodes) {
        Map<String, Integer> res = new LinkedHashMap<>();
        res.put(name, affinityNodes);

        return res;
    }

    /**
     * @param first First group name.
     * @param firstAffinityNodes Size of the affinity node set of the first group.
     * @param second Second group name.
     * @param secondAffinityNodes Size of the affinity node set of the second group.
     * @return Affinity node set sizes of the two groups.
     */
    static Map<String, Integer> aff(String first, int firstAffinityNodes, String second, int secondAffinityNodes) {
        Map<String, Integer> res = aff(first, firstAffinityNodes);
        res.put(second, secondAffinityNodes);

        return res;
    }

    /**
     * @param res Groups of node IDs.
     * @return Node IDs of the singleton groups, in group order; a group of another size is a failure.
     */
    static List<UUID> singletons(List<List<UUID>> res) {
        List<UUID> flat = new ArrayList<>();

        for (List<UUID> grp : res) {
            assertEquals(1, grp.size());
            flat.add(grp.get(0));
        }

        return flat;
    }
}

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
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.PartitionLossPolicy;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.internal.processors.affinity.AffinityAssignment;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.cache.CacheGroupContext;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;

/**
 * Caches and helpers shared by the tests of the cluster snapshot used to compute safe-to-stop sets.
 */
public abstract class SafeToStopSetsContextAbstractSelfTest extends GridCommonAbstractTest {
    /** Partitioned cache name. */
    protected static final String CACHE_NAME = "safe-to-stop-sets-cache";

    /** Replicated cache name. */
    protected static final String REPL_CACHE_NAME = "safe-to-stop-sets-repl-cache";

    /** Cache without backups. */
    protected static final String NO_BACKUP_CACHE_NAME = "safe-to-stop-sets-no-backup-cache";

    /** Number of partitions of the test caches. */
    protected static final int PARTS = 32;

    /**
     * @param name Cache name.
     * @param backups Number of backups.
     * @return Partitioned cache configuration.
     */
    protected static CacheConfiguration<Object, Object> partitionedCache(String name, int backups) {
        return new CacheConfiguration<>(name)
            .setCacheMode(CacheMode.PARTITIONED)
            .setBackups(backups)
            .setPartitionLossPolicy(PartitionLossPolicy.READ_WRITE_SAFE)
            .setAffinity(new RendezvousAffinityFunction(false, PARTS));
    }

    /**
     * @return Configuration of the replicated cache.
     */
    protected static CacheConfiguration<Object, Object> replicatedCache() {
        return new CacheConfiguration<>(REPL_CACHE_NAME)
            .setCacheMode(CacheMode.REPLICATED)
            .setPartitionLossPolicy(PartitionLossPolicy.READ_WRITE_SAFE)
            .setAffinity(new RendezvousAffinityFunction(false, PARTS));
    }

    /**
     * @param ccfg Cache configuration.
     */
    protected void createCache(CacheConfiguration<Object, Object> ccfg) {
        // A dynamic cache configuration is distributed over the cluster, so one call is enough.
        grid(0).createCache(ccfg);
    }

    /**
     * @param name Cache name.
     */
    protected void fillCache(String name) {
        IgniteCache<Integer, Integer> cache = grid(0).cache(name);

        for (int i = 0; i < 1000; i++)
            cache.put(i, i);
    }

    /**
     * @param grpId Cache group ID.
     * @param topVer Topology version of the snapshot.
     * @return Ready affinity assignment of the group.
     */
    protected AffinityAssignment affinity(int grpId, AffinityTopologyVersion topVer) {
        CacheGroupContext grp = grid(0).context().cache().cacheGroup(grpId);

        assertNotNull(grp);

        return grp.affinity().readyAffinity(topVer);
    }

    /**
     * @param nodes Nodes.
     * @return IDs of the nodes.
     */
    protected static Set<UUID> ids(List<ClusterNode> nodes) {
        return nodes.stream().map(ClusterNode::id).collect(Collectors.toSet());
    }

    /**
     * @param ctx Snapshot.
     * @param grpName Cache group name.
     * @return Owners of the partitions of the group.
     */
    protected static List<PartitionOwners> groupOwners(SafeToStopSetsContext ctx, String grpName) {
        List<PartitionOwners> res = new ArrayList<>();

        for (PartitionOwners partOwners : ctx.partitionOwners()) {
            if (grpName.equals(partOwners.cacheGroupName()))
                res.add(partOwners);
        }

        return res;
    }
}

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

package org.apache.ignite.internal.management.cache;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.ignite.IgniteException;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.compute.ComputeJobResult;
import org.apache.ignite.internal.processors.cache.CacheGroupContext;
import org.apache.ignite.internal.processors.cache.GridCachePreloader;
import org.apache.ignite.internal.processors.cache.distributed.dht.preloader.GridDhtPartitionDemander;
import org.apache.ignite.internal.processors.cache.distributed.dht.preloader.GridDhtPreloader;
import org.apache.ignite.internal.processors.task.GridInternal;
import org.apache.ignite.internal.visor.VisorJob;
import org.apache.ignite.internal.visor.VisorMultiNodeTask;
import org.apache.ignite.internal.visor.VisorTaskArgument;
import org.jetbrains.annotations.Nullable;

/**
 * Task that collects partitions currently demanded by each server node.
 */
@GridInternal
public class RebalanceStatusTask extends VisorMultiNodeTask<
    CacheRebalanceStatusCommandArg,
    List<RebalanceStatusInfoContainer>,
    Set<RebalanceStatusInfoContainer>> {
    /** */
    private static final long serialVersionUID = 0L;

    /** {@inheritDoc} */
    @Override protected RebalanceStatusJob job(CacheRebalanceStatusCommandArg arg) {
        return new RebalanceStatusJob(arg, debug);
    }

    /** {@inheritDoc} */
    @Nullable @Override protected List<RebalanceStatusInfoContainer> reduce0(
        List<ComputeJobResult> results
    ) throws IgniteException {
        List<RebalanceStatusInfoContainer> rows = new ArrayList<>();

        for (ComputeJobResult jobResult : results) {
            Set<RebalanceStatusInfoContainer> nodeRows = jobResult.<Set<RebalanceStatusInfoContainer>>getData();

            if (nodeRows.isEmpty())
                continue;

            rows.addAll(nodeRows);
        }

        return rows;
    }

    /** {@inheritDoc} */
    @Override protected Collection<UUID> jobNodes(VisorTaskArgument<CacheRebalanceStatusCommandArg> arg) {
        UUID targetNodeId = arg.getArgument().nodeId();

        if (targetNodeId == null)
            return ignite.cluster().forServers().nodes().stream().map(ClusterNode::id).collect(Collectors.toSet());
        else
            return Arrays.asList(targetNodeId);
    }

    /** */
    private static class RebalanceStatusJob extends VisorJob<CacheRebalanceStatusCommandArg, Set<RebalanceStatusInfoContainer>> {
        /** */
        private static final long serialVersionUID = 0L;

        /**
         * @param arg Job argument.
         * @param debug Flag indicating whether debug information should be printed into node log.
         */
        protected RebalanceStatusJob(@Nullable CacheRebalanceStatusCommandArg arg, boolean debug) {
            super(arg, debug);
        }

        /** {@inheritDoc} */
        @Override protected Set<RebalanceStatusInfoContainer> run(
            @Nullable CacheRebalanceStatusCommandArg arg
        ) throws IgniteException {
            ClusterNode loc = ignite.localNode();

            String demanderConsistentId = String.valueOf(loc.consistentId());

            UUID demanderNodeId = loc.id();

            Set<RebalanceStatusInfoContainer> res = new HashSet<>();

            for (CacheGroupContext grp : ignite.context().cache().cacheGroups()) {
                GridCachePreloader preldr = grp.preloader();

                if (!(preldr instanceof GridDhtPreloader))
                    continue;

                GridDhtPartitionDemander demander = ((GridDhtPreloader)preldr).demander();

                if (demander == null)
                    continue;

                Map<UUID, Set<Integer>> remaining = demander.remainingPartitions();

                for (Map.Entry<UUID, Set<Integer>> e : remaining.entrySet()) {
                    UUID supplierId = e.getKey();

                    ClusterNode supplier = ignite.context().discovery().node(supplierId);

                    String supplierConsistentId = supplier == null ? supplierId.toString() : String.valueOf(supplier.consistentId());

                    for (Integer partId : e.getValue()) {
                        res.add(new RebalanceStatusInfoContainer(
                            grp.cacheOrGroupName(),
                            partId,
                            supplierId,
                            supplierConsistentId,
                            demanderNodeId,
                            demanderConsistentId
                        ));
                    }
                }
            }

            return res;
        }
    }
}

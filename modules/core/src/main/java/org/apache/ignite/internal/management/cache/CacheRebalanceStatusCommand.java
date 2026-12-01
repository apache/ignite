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
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.internal.management.api.CommandUtils;
import org.apache.ignite.internal.management.api.ComputeCommand;

/** Current rebalance status. */
public class CacheRebalanceStatusCommand
    implements ComputeCommand<CacheRebalanceStatusCommandArg, Map<UUID, Set<RebalanceStatusInfoContainer>>> {
    /** {@inheritDoc} */
    @Override public String description() {
        return "Show whether rebalance is in progress and which partitions are moving between nodes";
    }

    /** {@inheritDoc} */
    @Override public Class<CacheRebalanceStatusCommandArg> argClass() {
        return CacheRebalanceStatusCommandArg.class;
    }

    /** {@inheritDoc} */
    @Override public Class<RebalanceStatusTask> taskClass() {
        return RebalanceStatusTask.class;
    }

    /** {@inheritDoc} */
    @Override public Collection<ClusterNode> nodes(Collection<ClusterNode> nodes, CacheRebalanceStatusCommandArg arg) {
        return CommandUtils.nodeOrAll(arg.nodeId(), nodes);
    }

    /** {@inheritDoc} */
    @Override public void printResult(
        CacheRebalanceStatusCommandArg arg,
        Map<UUID, Set<RebalanceStatusInfoContainer>> res,
        Consumer<String> printer
    ) {
        if (res.isEmpty()) {
            printer.accept("There is no rebalance in progress.");
            printer.accept("");

            return;
        }

        List<RebalanceStatusInfoContainer> rows = new ArrayList<>();

        for (Set<RebalanceStatusInfoContainer> nodeRows : res.values())
            rows.addAll(nodeRows);

        rows.sort(Comparator.comparing(RebalanceStatusInfoContainer::grpName)
            .thenComparingInt(RebalanceStatusInfoContainer::partId)
            .thenComparing(RebalanceStatusInfoContainer::supplierNodeId));

        printer.accept("Rebalance is in progress.");
        printer.accept("");

        for (RebalanceStatusInfoContainer row : rows)
            printer.accept(row.line());

        printer.accept("");
    }
}

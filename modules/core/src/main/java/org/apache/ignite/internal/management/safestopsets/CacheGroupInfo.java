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

import java.util.List;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.PartitionLossPolicy;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.lang.IgniteBiPredicate;

/**
 * Immutable per-group cache configuration of a snapshot.
 *
 * @param name Cache group name.
 * @param mode Cache mode. Only {@link CacheMode#REPLICATED} and {@link CacheMode#PARTITIONED} are possible.
 * @param backups Number of backups as it is stored in the configuration. For a replicated group it is
 *      {@link Integer#MAX_VALUE}, so the number of copies of a replicated group equals the size of its affinity
 *      node set, not {@code backups + 1} and not the number of server nodes: a consumer must not sum it in
 *      {@code int}.
 * @param lossPolicy Partition loss policy. {@link PartitionLossPolicy#IGNORE} means that the topology does not track
 *      the partition loss, so the actual ownership cannot be assumed to equal the affinity assignment.
 * @param affinityBackupFilter The affinity backup filter as configured via
 *      {@code RendezvousAffinityFunction.setAffinityBackupFilter}. The core does not interpret the filter; a
 *      strategy that needs to distinguish cache groups by their affinity-to-attribute binding (cell, data center)
 *      examines the returned object directly. A missing filter and an affinity other than
 *      {@code RendezvousAffinityFunction} both give {@code null}.
 */
public record CacheGroupInfo(
    String name,
    CacheMode mode,
    int backups,
    PartitionLossPolicy lossPolicy,
    IgniteBiPredicate<ClusterNode, List<ClusterNode>> affinityBackupFilter
) {
}

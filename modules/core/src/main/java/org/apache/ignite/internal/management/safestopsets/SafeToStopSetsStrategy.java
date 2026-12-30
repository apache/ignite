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

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.jetbrains.annotations.NotNull;

/**
 * Pluggable strategy that splits server nodes into safe-to-stop sets which may be stopped simultaneously without
 * losing any partition of any cache.
 * <p>
 * Implementations are resolved on a server node via {@code ServiceLoader}, by {@link #name()}. Implementations
 * must have a public no-arg constructor and must be stateless and deterministic: the same context must always
 * produce the same result.
 * <p>
 * A strategy may skip the read of the actual partition owners and derive the sets from the configuration
 * alone, but the core accepts such an answer only if two conditions hold: {@code ctx.affinityPlacementBlockers()} is
 * empty, i.e. no cache group needs the partition owners for its copy count or to tell whether a single node is
 * safe, and {@code ctx.ownershipStable()} is true, i.e. the partition distribution of the snapshot is final and the
 * affinity assignment describes the actual copies.
 * Every set is then limited by {@code SafeToStopSetsSupport.maxSafeSetSize(ctx)}. A strategy that has read
 * the owners may produce bigger sets: only the actual partition owners can justify them.
 * <p>
 * An exception other than the declared one is reported as an internal error (exit code 4) and must be reserved
 * for genuine faults.
 * <p>
 * The core calls a strategy and reads the context in one thread. A strategy must not pass the context to other
 * threads.
 *
 * @see SafeToStopSetsCommandArg#strategy()
 */
public interface SafeToStopSetsStrategy {
    /** Unique name, referred from the command line option. */
    String name();

    /**
     * @return Human-readable description used in diagnostics.
     */
    default String description() {
        return name();
    }

    /**
     * Options the strategy understands, passed by the user via {@code --strategy-options}. The core compares the
     * names of the given options with this set before reading cluster topology: a name that is not declared here is
     * rejected by the core with an {@link IllegalArgumentException} and exit code 1. The
     * values of supported options are carried to the strategy in {@link SafeToStopSetsContext#strategyOptions()}.
     *
     * @return Names of the supported options, empty when the strategy takes no option.
     */
    default Set<String> supportedOptions() {
        return Collections.emptySet();
    }

    /**
     * Cache groups the strategy excludes from the safe-to-stop set computation. Neither the answer nor the
     * verification covers them, and an exclusion must rely on the cache configuration only: no affinity information
     * is available at this point. An unknown cache group name or a missing or blank reason is a fault of the
     * implementation, reported as an internal error (exit code 4).
     *
     * @param options Options of this run, as given on the command line and validated against
     *      {@link #supportedOptions()}.
     * @param cacheGroupInfos Configurations of the cache groups in scope, ordered by group name.
     * @return Cache group name and the reason why it is excluded, empty when the strategy excludes nothing.
     * @throws IllegalArgumentException If the strategy refuses to answer for the given options; the message is
     *      reported to the user with exit code 1.
     */
    @NotNull default Map<String, String> excludeCacheGroups(
        Map<String, String> options,
        Map<String, CacheGroupInfo> cacheGroupInfos
    ) {
        return Collections.emptyMap();
    }

    /**
     * Called only when the topology snapshot is usable: {@code ctx.partitionOwnersAvailable()} is true. The result is
     * used only if no topology changes happen afterward.
     * <p>
     * A result produced without the partition owner read must respect the copy bound of the configuration, see
     * the class description.
     *
     * @param ctx Immutable read-only snapshot of the cluster state at a fixed topology version.
     * @return Exact split of {@code ctx.nodes()} into sets: every node appears exactly once, no empty sets.
     * @throws IllegalArgumentException If the strategy refuses to answer for configuration reasons; the
     *      message is recommended to list the cache groups in question and suggest an alternative strategy.
     */
    List<List<UUID>> split(SafeToStopSetsContext ctx);
}

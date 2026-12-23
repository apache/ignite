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
import org.apache.ignite.internal.util.typedef.internal.A;
import org.apache.ignite.internal.util.typedef.internal.S;
import org.apache.ignite.lang.IgniteExperimental;

/**
 * Result of {@link SafeToStopSetsSupport#verify}. Immutable.
 * <p>
 * {@link #outcome()} tells how the verification ended: if the partition owners were read, the split is "OWNERSHIP"
 * (successful, verified against the actual partition owners) or "SPLIT_REJECTED" (failed). Otherwise, the split is
 * deduced from the configurations of the cache groups only, and the successful outcome is "AFFINITY_PLACEMENT".
 * <p>
 * "NOT_READY", "UNSTABLE" and "SPLIT_REJECTED" are failures, the command must not print any sets. "NOT_READY" and
 * "UNSTABLE" are cluster faults, "SPLIT_REJECTED" is a strategy fault.
 */
@IgniteExperimental
public final class SafeToStopSetsVerification {
    /**
     * How the verification ended: the basis of a successful answer, or the reason why the answer was refused. Only
     * {@link #OWNERSHIP} and {@link #AFFINITY_PLACEMENT} describe what was checked; the other constants describe a failure.
     */
    public enum Outcome {
        /**
         * The split was verified against the actual partition owners: the owners of every partition, read from the
         * cluster.
         */
        OWNERSHIP,
        /**
         * The split was deduced from the configurations of the cache groups only, without reading the partition
         * owners. The answer is safe by construction but not verified against the actual partition owners: the
         * reasons why it is safe are in {@link SafeToStopSetsVerification#affinityPlacementSafeReasons()}.
         */
        AFFINITY_PLACEMENT,
        /**
         * The partition owners are not available: a cache group is not ready at the snapshot topology version, its
         * affinity is not initialized, or a partition has no copy that holds the whole data. No answer can be formed.
         */
        NOT_READY,
        /**
         * The topology changed during the verification, or a cache group is not ready at the snapshot version; the
         * answer is no longer valid.
         */
        UNSTABLE,
        /**
         * The core cannot accept the split produced by the strategy. Any of these reasons rejects it: the split is
         * not a split of the snapshot nodes; a set holds all owners of a partition; a set is larger than the
         * size the configuration guarantees; the strategy did not read the partition owners while the configuration
         * does not allow a configuration-only answer. Only the first reason concerns the split integrity level, the
         * others are separate levels, so the name of this constant means "the split was rejected", not "the split
         * integrity was violated". A strategy fault, not a cluster fault, see {@link #violations()}.
         */
        SPLIT_REJECTED
    }

    /** How the verification ended. */
    private final Outcome outcome;

    /** Reasons of a failure; empty when the result is not a failure. */
    private final List<String> violations;

    /** Reasons why an {@code AFFINITY_PLACEMENT} answer is safe; empty for any other outcome. */
    private final List<String> affinityPlacementSafeReasons;

    /**
     * @param outcome How the verification ended.
     * @param violations Reasons of a failure; empty when the outcome is not a failure.
     * @param affinityPlacementSafeReasons Reasons why the answer is safe when the partition distribution was not read from
     *      the cluster; empty for any other outcome.
     */
    public SafeToStopSetsVerification(Outcome outcome, List<String> violations, List<String> affinityPlacementSafeReasons) {
        A.notNull(outcome, "outcome", violations, "violations", affinityPlacementSafeReasons, "affinityPlacementSafeReasons");

        A.ensure(isFailure(outcome) == !violations.isEmpty(), "violations must be empty if and only if the outcome "
            + "is not a failure [outcome=" + outcome + ", violations=" + violations + ']');

        A.ensure(affinityPlacementSafeReasons.isEmpty() == (outcome != Outcome.AFFINITY_PLACEMENT),
            "affinityPlacementSafeReasons must be present if and only if the outcome is " + Outcome.AFFINITY_PLACEMENT
            + " [outcome=" + outcome + ", affinityPlacementSafeReasons=" + affinityPlacementSafeReasons + ']');

        this.outcome = outcome;
        this.violations = Collections.unmodifiableList(violations);
        this.affinityPlacementSafeReasons = Collections.unmodifiableList(affinityPlacementSafeReasons);
    }

    /**
     * @return How the verification ended.
     */
    public Outcome outcome() {
        return outcome;
    }

    /**
     * @return Reasons of a failure; empty when {@link #failed()} is {@code false}.
     */
    public List<String> violations() {
        return violations;
    }

    /**
     * @return Reasons why an {@code AFFINITY_PLACEMENT} answer is safe; empty for any other outcome.
     */
    public List<String> affinityPlacementSafeReasons() {
        return affinityPlacementSafeReasons;
    }

    /**
     * @return {@code true} for {@link Outcome#NOT_READY}, {@link Outcome#UNSTABLE} and {@link Outcome#SPLIT_REJECTED}.
     */
    public boolean failed() {
        return isFailure(outcome);
    }

    /**
     * @param outcome How the verification ended.
     * @return {@code true} when the outcome describes a failure, never when it describes what was checked.
     */
    private static boolean isFailure(Outcome outcome) {
        return outcome == Outcome.NOT_READY || outcome == Outcome.UNSTABLE || outcome == Outcome.SPLIT_REJECTED;
    }

    /** {@inheritDoc} */
    @Override public String toString() {
        return S.toString(SafeToStopSetsVerification.class, this);
    }
}

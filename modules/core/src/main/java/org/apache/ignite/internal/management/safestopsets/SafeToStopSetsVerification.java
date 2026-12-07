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
import org.apache.ignite.internal.util.typedef.internal.S;
import org.apache.ignite.lang.IgniteExperimental;

/**
 * Result of {@link SafeToStopSetsSupport#verify}. Immutable.
 * <p>
 * {@link #mode()} tells what was actually checked: if the partition owners were read, the split is "OWNERSHIP"
 * (successful, verified against the actual partition owners) or "SPLIT_REJECTED" (failed). Otherwise, the split is
 * deduced from the configurations of the cache groups only, and the successful outcome is "CONFIG_ONLY".
 * <p>
 * "NOT_READY", "UNSTABLE" and "SPLIT_REJECTED" are failures, the command must not print any groups. "NOT_READY" and
 * "UNSTABLE" are cluster faults, "SPLIT_REJECTED" is a strategy fault.
 */
@IgniteExperimental
public final class SafeToStopSetsVerification {
    /** What was actually checked. */
    public enum Mode {
        /** The split was verified against the ownership: the actual owners of every partition, read from the cluster. */
        OWNERSHIP,
        /**
         * The split was deduced from the configurations of the cache groups only, without reading the partition
         * owners. The answer is safe by construction but not verified against the actual partition owners; the caveat
         * is in {@link SafeToStopSetsVerification#notVerified()}.
         */
        CONFIG_ONLY,
        /**
         * The partition owners are not available: a cache group is not ready at the snapshot topology version or its
         * affinity is not initialized. No answer can be formed.
         */
        NOT_READY,
        /**
         * The topology changed during the verification, or a cache group is not ready at the snapshot version; the
         * answer is void.
         */
        UNSTABLE,
        /**
         * The core cannot accept the split produced by the strategy. Any of these reasons rejects it: the split is
         * not a split of the snapshot nodes; a group holds all owners of a partition; a group is larger than the
         * configuration proves safe; the strategy did not read the partition owners while the configuration does not
         * allow a configuration-only answer. Only the first reason concerns the split integrity level, the others are
         * separate levels, so the name of this constant means "the split was rejected", not "the split integrity was
         * violated". A strategy fault, not a cluster fault, see {@link #violations()}.
         */
        SPLIT_REJECTED
    }

    /** Whether the split is safe (or safe by construction) and may be printed. */
    private final boolean valid;

    /** What was actually checked. */
    private final Mode mode;

    /** Reasons of a failure; empty when the result is not a failure. */
    private final List<String> violations;

    /** Reasons why the answer is "CONFIG_ONLY" instead of "OWNERSHIP"; empty otherwise. */
    private final List<String> notVerified;

    /**
     * @param valid Whether the split is safe (or safe by construction) and can be printed.
     * @param mode What was actually checked.
     * @param violations Reasons of a failure; empty when the result is not a failure.
     * @param notVerified Reasons why the answer is "CONFIG_ONLY" instead of "OWNERSHIP"; empty otherwise.
     */
    public SafeToStopSetsVerification(
        boolean valid,
        Mode mode,
        List<String> violations,
        List<String> notVerified
    ) {
        this.valid = valid;
        this.mode = mode;
        this.violations = Collections.unmodifiableList(violations);
        this.notVerified = Collections.unmodifiableList(notVerified);
    }

    /**
     * @return {@code true} when the split can be printed to the user.
     */
    public boolean valid() {
        return valid;
    }

    /**
     * @return What was actually checked.
     */
    public Mode mode() {
        return mode;
    }

    /**
     * @return Reasons of a failure; empty when {@link #failed()} is {@code false}.
     */
    public List<String> violations() {
        return violations;
    }

    /**
     * @return Reasons why the answer is "CONFIG_ONLY" instead of "OWNERSHIP"; empty otherwise.
     */
    public List<String> notVerified() {
        return notVerified;
    }

    /**
     * @return {@code true} for {@link Mode#NOT_READY}, {@link Mode#UNSTABLE} and {@link Mode#SPLIT_REJECTED}.
     */
    public boolean failed() {
        return mode == Mode.NOT_READY || mode == Mode.UNSTABLE || mode == Mode.SPLIT_REJECTED;
    }

    /** {@inheritDoc} */
    @Override public String toString() {
        return S.toString(SafeToStopSetsVerification.class, this);
    }
}

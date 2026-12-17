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

package org.apache.ignite.internal.processors.rollingupgrade.feature;

import org.apache.ignite.internal.processors.rollingupgrade.RollingUpgradeProcessor;

/**
 * Declares the {@link IgniteCoreFeature}s supported by the current Ignite version.
 * The complete set of declared {@link IgniteFeature}s defines the behavior of a node running the current version
 * and determines whether a Rolling Upgrade is supported between the current Ignite version and older Ignite versions.
 *
 * <p><b>Developer Guide</b></p>
 *
 * <p>Developers should introduce a new {@link IgniteFeature} whenever a code change may break backward compatibility
 * with older Ignite versions.</p>
 *
 * <p>Typical cases include:</p>
 *
 * <ol>
 *     <li>Message schema changes (adding, replacing, or removing fields).</li>
 *     <li>Changes to message production or processing logic.</li>
 *     <li>Introduction of new message types and their associated processing logic.</li>
 *     <li>API deprecation or removal.</li>
 *     <li>Changes to persistence logic or on-disk data formats.</li>
 * </ol>
 *
 * <p>Template for Rolling Upgrade-compatible code:</p>
 *
 * <pre>{@code
 * if (ctx.rollingUpgrade().features().isActive(IGNITE_FEATURE)) {
 *     // <new logic>
 * }
 * else {
 *     // <old logic>
 * }
 * }</pre>
 *
 * <p>{@link IgniteFeature} ID and naming conventions:</p>
 *
 * <ol>
 *     <li>Each variable declaring an {@link IgniteFeature} must end with the {@code _FEATURE} suffix.</li>
 *     <li>IDs of existing {@link IgniteFeature}s must not be modified.</li>
 *     <li>IDs assigned to new {@link IgniteFeature}s must increase monotonically.</li>
 *     <li>{@link IgniteFeature}s must be declared in ascending order of their identifiers.</li>
 * </ol>
 *
 * <p><b>Release Manager Guide</b></p>
 * <p><b>Release based on the Ignite main branch</b></p>
 * <p>The release manager should:</p>
 *
 * <ol>
 *     <li>
 *         Determine which previous Ignite versions should remain eligible for Rolling Upgrade to the current version.
 *     </li>
 *     <li>
 *         Remove {@link IgniteFeature}s introduced in Ignite versions from which Rolling Upgrade is no longer supported.
 *         Such removals must always form a contiguous range starting from the lowest {@link IgniteFeature} identifier.
 *     </li>
 *     <li>
 *         Remove code that emulates the behavior of Ignite versions from which Rolling Upgrade is no longer supported.
 *         As a result, only the {@code <new logic>} branch should remain.
 *     </li>
 * </ol>
 *
 * <p><b>Release based on a legacy branch (backporting features to earlier Ignite versions)</b></p>
 * <p>The release manager must follow the rules listed below:</p>
 * <ol>
 *     <li>Identifiers of backported {@link IgniteFeature}s must not be modified.</li>
 *     <li>Removal of existing {@link IgniteFeature}s is strictly prohibited.</li>
 *     <li>Introducing new {@link IgniteFeature}s that do not exist in the main branch is strictly prohibited.</li>
 * </ol>
 *
 * @see IgniteFeature
 * @see IgniteFeatureSet
 * @see IgniteFeatureManager
 * @see RollingUpgradeProcessor
 */
public class CoreFeatureRegistry {
    /** */
    public static final IgniteFeature ROLLING_UPGRADE_FEATURE = new IgniteCoreFeature(0);

    /**
     * Feature that introduces the raw-field suffix, a count of raw fields and the raw fields themselves written after the
     * positional fields of every message.
     */
    public static final IgniteFeature RAW_FIELDS_FEATURE = new IgniteCoreFeature(1);

    /**
     * Feature that deprecates the mechanism for tracking the features of the previous version under which the node operated.
     * This mechanism was replaced by the raw-field suffix.
     */
    public static final IgniteFeature PREV_CLUSTER_VER_DEPRECATED_FEATURE = new IgniteCoreFeature(2);

    /** Feature that introduces the snapshot deletion command. */
    public static final IgniteFeature SNAPSHOT_DELETE_FEATURE = new IgniteCoreFeature(3);

    /** Feature that introduces the snapshot list command. */
    public static final IgniteFeature SNAPSHOT_LIST_FEATURE = new IgniteCoreFeature(4);

    /** Feature that introduces the cache size estimation task for SQL statistics. */
    public static final IgniteFeature STATISTICS_CACHE_SIZE_TASK_FEATURE = new IgniteCoreFeature(5);

    /**
     * Feature that deprecates {@code GridDistributedTxFinishRequest#threadId}, {@code GridNearTxFinishResponse#nearThreadId},
     * {@code GridNearGetRequest#ver} and {@code GridNearGetResponse#ver}.
     */
    public static final IgniteFeature UNUSED_CACHE_MSG_FIELDS_DEPRECATED_FEATURE = new IgniteCoreFeature(6);

    /** Feature that deprecates {@code GridDistributedTxFinishRequest#taskNameHash}. */
    public static final IgniteFeature TX_FINISH_TASK_NAME_HASH_DEPRECATED_FEATURE = new IgniteCoreFeature(7);

    /** Feature that deprecates {@code GridDhtTxFinishRequest#nearNodeId}. */
    public static final IgniteFeature DHT_TX_FINISH_NEAR_NODE_ID_DEPRECATED_FEATURE = new IgniteCoreFeature(8);

    /** Feature that deprecates {@code DynamicCacheChangeRequest#restart}. */
    public static final IgniteFeature CACHE_RESTART_FLAG_DEPRECATED_FEATURE = new IgniteCoreFeature(9);

    /** Feature that deprecates {@code DynamicCacheChangeRequest#disabledAfterStart}. */
    public static final IgniteFeature CACHE_DISABLED_AFTER_START_DEPRECATED_FEATURE = new IgniteCoreFeature(10);

    /** Feature that introduces statuses of the snapshot check operations. */
    public static final IgniteFeature SNAPSHOT_CHECK_STATUS_FEATURE = new IgniteCoreFeature(11);

    /**
     * Feature that deprecates {@code GridDeploymentInfoMessage#depMode}.
     * Deployment mode is the same on all nodes, so a receiver uses its own configuration instead of the value sent.
     */
    public static final IgniteFeature DEPLOYMENT_INFO_MODE_DEPRECATED_FEATURE = new IgniteCoreFeature(12);

    /**
     * Feature that makes distributed operation context attributes Rolling Upgrade-compatible. It introduces:
     *
     * <ul>
     *     <li>The ability to specify the feature that introduced a distributed attribute.</li>
     *     <li>Delivery of a distributed attribute through nodes that do not know it to the nodes that do.</li>
     *     <li>A more compact serialized form of the operation context snapshot.</li>
     * </ul>
     */
    public static final IgniteFeature RU_AWARE_DISTRIBUTED_OP_CTX_FEATURE = new IgniteCoreFeature(13);

    /** Feature that introduces a dedicated distributed attribute carrying the operation initiator's features. */
    public static final IgniteFeature OP_FEATURES_PROPAGATION_FEATURE = new IgniteCoreFeature(14);

    /** Feature that lets servers report activation errors safely. */
    public static final IgniteFeature ACTIVATION_ERROR_REPORTING_FEATURE = new IgniteCoreFeature(15);

    /** Feature that reports the coordinator and pending replies during snapshot creation and cache dumps. */
    public static final IgniteFeature SNAPSHOT_PENDING_NODES_FEATURE = new IgniteCoreFeature(16);
}

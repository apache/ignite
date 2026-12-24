/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ignite.internal.management.snapshot;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.ignite.IgniteException;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.compute.ComputeJobResult;
import org.apache.ignite.internal.Order;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;
import org.apache.ignite.internal.management.api.NoArg;
import org.apache.ignite.internal.processors.cache.persistence.snapshot.IgniteSnapshotManager;
import org.apache.ignite.internal.processors.cache.persistence.snapshot.SnapshotCheckProcess;
import org.apache.ignite.internal.processors.cache.persistence.snapshot.SnapshotOperationRequest;
import org.apache.ignite.internal.processors.metric.impl.MetricUtils;
import org.apache.ignite.internal.processors.rollingupgrade.feature.CoreFeatureRegistry;
import org.apache.ignite.internal.processors.rollingupgrade.feature.IgniteNodeFeatureSet;
import org.apache.ignite.internal.processors.task.GridInternal;
import org.apache.ignite.internal.util.typedef.F;
import org.apache.ignite.internal.util.typedef.T5;
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.internal.visor.VisorJob;
import org.apache.ignite.internal.visor.VisorMultiNodeTask;
import org.apache.ignite.internal.visor.VisorTaskArgument;
import org.apache.ignite.metric.MetricRegistry;
import org.apache.ignite.resources.LoggerResource;
import org.apache.ignite.spi.metric.IntMetric;
import org.apache.ignite.spi.metric.LongMetric;
import org.apache.ignite.spi.metric.Metric;
import org.apache.ignite.spi.metric.ReadOnlyMetricRegistry;
import org.jetbrains.annotations.Nullable;

import static org.apache.ignite.internal.processors.cache.persistence.snapshot.IgniteSnapshotManager.SNAPSHOT_METRICS;
import static org.apache.ignite.internal.processors.cache.persistence.snapshot.SnapshotRestoreProcess.SNAPSHOT_RESTORE_METRICS;
import static org.apache.ignite.internal.processors.rollingupgrade.feature.CoreFeatureRegistry.SNAPSHOT_CHECK_STATUS_FEATURE;
import static org.apache.ignite.internal.processors.rollingupgrade.feature.CoreFeatureRegistry.SNAPSHOT_PENDING_NODES_FEATURE;
import static org.apache.ignite.internal.util.lang.ClusterNodeFunc.nodeIds;

/**
 * Task to get the statuses of the current snapshot operations in the cluster.
 * <p>Before {@link CoreFeatureRegistry#SNAPSHOT_CHECK_STATUS_FEATURE}, returns single {@link SnapshotStatus} for single
 * snapshot creation or snapshot restoration operation.
 * <p>With {@link CoreFeatureRegistry#SNAPSHOT_CHECK_STATUS_FEATURE}, returns collection of {@link SnapshotOperationStatus}
 * for possible several snapshot checks operations or parallel creation/restoration and checks operations. May still
 * contain a single status.
 */
@GridInternal
public class SnapshotStatusTask extends VisorMultiNodeTask<NoArg, Serializable, Serializable> {
    /** */
    private static final long serialVersionUID = 0L;

    /** Flag of the feature availability at the task start. */
    private transient boolean featureEnabled;

    /** Whether the cluster and the initiator supported dump identification and pending replies at task start. */
    private transient boolean extendedStatusEnabled;

    /** {@inheritDoc} */
    @Override protected VisorJob<NoArg, Serializable> job(NoArg arg) {
        return new SnapshotStatusJob(arg, debug);
    }

    /** {@inheritDoc} */
    @Override protected Collection<UUID> jobNodes(VisorTaskArgument<NoArg> arg) {
        IgniteNodeFeatureSet active = ignite.context().rollingUpgrade().features().activeFeatures();

        featureEnabled = active.contains(SNAPSHOT_CHECK_STATUS_FEATURE) &&
            arg.initiatorFeatures().contains(SNAPSHOT_CHECK_STATUS_FEATURE);

        extendedStatusEnabled = active.contains(SNAPSHOT_PENDING_NODES_FEATURE) &&
            arg.initiatorFeatures().contains(SNAPSHOT_PENDING_NODES_FEATURE);

        return nodeIds(ignite.cluster().forServers().nodes());
    }

    /** {@inheritDoc} */
    @Override protected @Nullable Serializable reduce0(List<ComputeJobResult> results) {
        if (results.isEmpty())
            throw new IgniteException("Failed to get the snapshot status. Topology is empty.");

        IgniteException error = F.find(F.viewReadOnly(results, ComputeJobResult::getException,
            r -> r.getException() != null), null, F.notNull());

        if (error != null)
            throw new IgniteException("Failed to get the snapshot status.", error);

        // All the jobs' statuses combined to one flat collection.
        Collection<SnapshotOperationStatus> allStatuses = new ArrayList<>(results.size());

        for (ComputeJobResult jobRes : results) {
            if (jobRes.getData() == null)
                continue;

            Serializable rawResult = jobRes.getData();

            if (rawResult instanceof SnapshotStatus singleStatus)
                allStatuses.add(new SnapshotOperationStatus(singleStatus));
            else
                allStatuses.addAll((Collection<SnapshotOperationStatus>)rawResult);
        }

        ArrayList<SnapshotOperationStatus> taskResult = new ArrayList<>();

        // First, find create or restore operation.
        Collection<SnapshotOperationStatus> filtered = F.viewReadOnly(allStatuses, s -> s, s -> s.operation() != SnapshotOperation.CHECK);

        if (!filtered.isEmpty()) {
            // Merged create or restore.
            SnapshotOperationStatus merged = F.first(filtered);

            String mergedRqId = merged.reqId;

            // Filter out differing requests due to concurrent updates on nodes.
            filtered = F.view(filtered, s -> s.reqId.equals(mergedRqId));

            // Progress per node.
            Map<UUID, T5<Long, Long, Long, Long, Long>> progress = new HashMap<>();

            SnapshotPendingStatus details = null;

            for (SnapshotOperationStatus status : filtered) {
                progress.putAll(status.progress);

                // Any server can identify a dump, but only the coordinator knows the pending nodes.
                if (extendedStatusEnabled && status instanceof SnapshotPendingStatus ext &&
                    (details == null || ext.coordinatorId != null)) {
                    details = ext;
                }
            }

            merged = new SnapshotOperationStatus(merged.op, merged.name, merged.incIdx, merged.reqId, merged.startTime, progress);

            if (details != null)
                merged = new SnapshotPendingStatus(merged, details.dump, details.coordinatorId, details.pendingNodes);

            taskResult.add(merged);
        }

        if (!featureEnabled) {
            if (taskResult.isEmpty())
                return null;

            SnapshotOperationStatus s0 = taskResult.get(0);

            return new SnapshotStatus(s0.op, s0.name, s0.incIdx, s0.reqId, s0.startTime, s0.progress);
        }

        // Check operation statuses go last.
        filtered = F.viewReadOnly(allStatuses, s -> s, s -> s.operation() == SnapshotOperation.CHECK);

        // Found check statuses.
        if (!filtered.isEmpty()) {
            // Merged check statuses per snapshot.
            Map<String, SnapshotOperationStatus> mergedCheckStatuses = U.newHashMap(filtered.size());

            filtered.forEach(chkStatus -> {
                SnapshotOperationStatus chkStatus0 = mergedCheckStatuses.computeIfAbsent(chkStatus.name, (snpName -> chkStatus));

                if (chkStatus0 != chkStatus)
                    chkStatus0.progress.putAll(chkStatus.progress);
            });

            mergedCheckStatuses.values().stream()
                .sorted(Comparator.comparingLong((SnapshotOperationStatus status) -> status.startTime).reversed()
                    .thenComparing(status -> status.name))
                .forEach(taskResult::add);
        }

        return taskResult;
    }

    /**
     * A job to get the statuses of the current snapshot operations on current node.
     * <p>Before {@link CoreFeatureRegistry#SNAPSHOT_CHECK_STATUS_FEATURE}, returns single {@link SnapshotStatus} for single
     * snapshot creation or snapshot restoration operation.
     * <p>With {@link CoreFeatureRegistry#SNAPSHOT_CHECK_STATUS_FEATURE}, returns collection of {@link SnapshotOperationStatus}
     * for possible several snapshot checks operations or parallel creation/restoration and checks operations. May still
     * contain a single status.
     */
    private static class SnapshotStatusJob extends SnapshotJob<NoArg, Serializable> {
        /** */
        private static final long serialVersionUID = 0L;

        /** */
        @LoggerResource
        private transient IgniteLogger log;

        /**
         * @param arg Job argument.
         * @param debug Flag indicating whether debug information should be printed into node log.
         */
        protected SnapshotStatusJob(@Nullable NoArg arg, boolean debug) {
            super(arg, debug);
        }

        /** {@inheritDoc} */
        @Override protected @Nullable Serializable run(@Nullable NoArg arg) throws IgniteException {
            IgniteSnapshotManager snpMgr = ignite.context().cache().context().snapshotMgr();
            SnapshotOperationRequest req = snpMgr.currentCreateRequest();

            IgniteNodeFeatureSet active = ignite.context().rollingUpgrade().features().activeFeatures();
            boolean extended = req != null && active.contains(SNAPSHOT_PENDING_NODES_FEATURE);
            Collection<UUID> pending = extended ? snpMgr.pendingNodeIds(req.requestId()) : null;

            // An in-memory coordinator can be waiting for replies even though it has no local snapshot progress.
            boolean persistent = CU.isPersistenceEnabled(ignite.context().config());
            boolean includeProgress = persistent || (req != null && req.dump());

            if (!includeProgress && F.isEmpty(pending))
                return null;

            // Only one operation like creation or restoration is allowed at the same time.
            SnapshotStatus createOrRestoreStatus = null;

            if (req != null) {
                createOrRestoreStatus = new SnapshotStatus(
                    SnapshotOperation.CREATE,
                    req.snapshotName(),
                    req.incrementIndex(),
                    req.requestId().toString(),
                    req.startTime(),
                    includeProgress ? F.asMap(ignite.localNode().id(), createProgress(req)) : Collections.emptyMap()
                );
            }
            else {
                MetricRegistry mreg = ignite.context().metric().registry(SNAPSHOT_RESTORE_METRICS);

                long startTime = mreg.<LongMetric>findMetric("startTime").value();

                if (startTime > mreg.<LongMetric>findMetric("endTime").value()) {
                    createOrRestoreStatus = new SnapshotStatus(
                        SnapshotOperation.RESTORE,
                        mreg.findMetric("snapshotName").getAsString(),
                        mreg.<IntMetric>findMetric("incrementIndex").value(),
                        mreg.findMetric("requestId").getAsString(),
                        mreg.<LongMetric>findMetric("startTime").value(),
                        F.asMap(
                            ignite.localNode().id(),
                            new T5<>(
                                (long)mreg.<IntMetric>findMetric("processedPartitions").value(),
                                (long)mreg.<IntMetric>findMetric("totalPartitions").value(),
                                (long)mreg.<IntMetric>findMetric("processedWalSegments").value(),
                                (long)mreg.<IntMetric>findMetric("totalWalSegments").value(),
                                mreg.<LongMetric>findMetric("processedWalEntries").value()
                            )
                        )
                    );
                }
            }

            if (!active.contains(SNAPSHOT_CHECK_STATUS_FEATURE)) {
                log.warning("The snapshot check status feature isn't activated yet. The status is available only " +
                    "for snapshot creation and restoration.");

                return createOrRestoreStatus;
            }

            // New many results.
            ArrayList<SnapshotOperationStatus> snpOpStatuses = null;

            if (createOrRestoreStatus != null) {
                snpOpStatuses = new ArrayList<>();

                SnapshotOperationStatus status = new SnapshotOperationStatus(createOrRestoreStatus);

                if (extended) {
                    UUID crdId = F.isEmpty(pending) ? null : ignite.localNode().id();

                    if (req.dump() || crdId != null)
                        status = new SnapshotPendingStatus(status, req.dump(), crdId, pending);
                }

                snpOpStatuses.add(status);
            }

            // Only persistent nodes report checks, even when a dump is being created concurrently.
            if (!persistent)
                return snpOpStatuses;

            for (ReadOnlyMetricRegistry snpCheckMReg : ignite.context().metric()) {
                if (!snpCheckMReg.name().startsWith(SnapshotCheckProcess.SNAPSHOT_CHECK_METRIC))
                    continue;

                Metric rqIdMetric = snpCheckMReg.findMetric("requestId");

                // The requestId metric is registered last.
                if (rqIdMetric == null)
                    continue;

                int incIdx = snpCheckMReg.findMetric("incrementIndex") == null
                    ? 0
                    : snpCheckMReg.<IntMetric>findMetric("incrementIndex").value();

                T5<Long, Long, Long, Long, Long> metrics;

                if (incIdx > 0) {
                    metrics = new T5<>(
                        (long)snpCheckMReg.<IntMetric>findMetric("processedWalSegments").value(),
                        (long)snpCheckMReg.<IntMetric>findMetric("totalWalSegments").value(),
                        -1L, -1L, -1L
                    );
                }
                else {
                    metrics = new T5<>(
                        (long)snpCheckMReg.<IntMetric>findMetric("processedPartitions").value(),
                        (long)snpCheckMReg.<IntMetric>findMetric("totalPartitions").value(),
                        -1L, -1L, -1L
                    );
                }

                SnapshotOperationStatus snpOpStatus = new SnapshotOperationStatus(
                    SnapshotOperation.CHECK,
                    MetricUtils.fromFullName(snpCheckMReg.name()).get2(),
                    incIdx,
                    rqIdMetric.getAsString(),
                    ((LongMetric)snpCheckMReg.findMetric("startTime")).value(),
                    F.asMap(ignite.localNode().id(), metrics)
                );

                if (snpOpStatuses == null)
                    snpOpStatuses = new ArrayList<>();

                snpOpStatuses.add(snpOpStatus);
            }

            return snpOpStatuses;
        }

        /**
         * @param req Current snapshot or dump request.
         * @return Local progress counters, with unavailable values set to {@code -1}.
         */
        private T5<Long, Long, Long, Long, Long> createProgress(SnapshotOperationRequest req) {
            if (req.incremental() || req.dump())
                return new T5<>(-1L, -1L, -1L, -1L, -1L);

            MetricRegistry mreg = ignite.context().metric().registry(SNAPSHOT_METRICS);

            return new T5<>(
                mreg.<LongMetric>findMetric("CurrentSnapshotProcessedSize").value(),
                mreg.<LongMetric>findMetric("CurrentSnapshotTotalSize").value(),
                -1L, -1L, -1L
            );
        }
    }

    /** Snapshot operation status. */
    public static class SnapshotStatus implements Serializable {
        /** */
        private static final long serialVersionUID = 0L;

        /** Operation type. */
        private final SnapshotOperation op;

        /** Snapshot name. */
        private final String name;

        /** Incremental snapshot index. */
        private final int incIdx;

        /** Request ID. */
        private final String requestId;

        /** Start time. */
        private final long startTime;

        /** Progress of operation on nodes. */
        private final Map<UUID, T5<Long, Long, Long, Long, Long>> progress;

        /** */
        public SnapshotStatus(
            SnapshotOperation op,
            String name,
            int incIdx,
            String requestId,
            long startTime,
            Map<UUID, T5<Long, Long, Long, Long, Long>> progress
        ) {
            this.op = op;
            this.name = name;
            this.incIdx = incIdx;
            this.requestId = requestId;
            this.startTime = startTime;
            this.progress = Collections.unmodifiableMap(progress);
        }

        /** @return Operation type. */
        public SnapshotOperation operation() {
            return op;
        }

        /** @return Snapshot name. */
        public String name() {
            return name;
        }

        /** @return Incremental snapshot index. */
        public int incrementIndex() {
            return incIdx;
        }

        /** @return Request ID. */
        public String requestId() {
            return requestId;
        }

        /** @return Start time. */
        public long startTime() {
            return startTime;
        }

        /** @return Progress of operation on nodes. */
        public Map<UUID, T5<Long, Long, Long, Long, Long>> progress() {
            return progress;
        }
    }

    /**
     * Snapshot operation status after {@link CoreFeatureRegistry#SNAPSHOT_CHECK_STATUS_FEATURE}.
     * Is now a {@link IgniteDataTransferObject}.
     */
    public static class SnapshotOperationStatus extends IgniteDataTransferObject {
        /** */
        private static final long serialVersionUID = 0L;

        /** Operation type. */
        @Order(0)
        SnapshotOperation op;

        /** Snapshot name. */
        @Order(1)
        String name;

        /** Incremental snapshot index. */
        @Order(2)
        int incIdx;

        /** Request ID. */
        @Order(3)
        String reqId;

        /** Start time. */
        @Order(4)
        long startTime;

        /** Progress of operation on nodes. */
        @Order(5)
        Map<UUID, T5<Long, Long, Long, Long, Long>> progress;

        /** Empty constructor for serialization purposes. */
        public SnapshotOperationStatus() {
            // No-op.
        }

        /** */
        private SnapshotOperationStatus(
            SnapshotOperation op,
            String name,
            int incIdx,
            String reqId,
            long startTime,
            Map<UUID, T5<Long, Long, Long, Long, Long>> progress
        ) {
            this.op = op;
            this.name = name;
            this.incIdx = incIdx;
            this.reqId = reqId;
            this.startTime = startTime;
            this.progress = progress;
        }

        /** */
        public SnapshotOperationStatus(SnapshotStatus s) {
            this(s.op, s.name, s.incIdx, s.requestId, s.startTime, s.progress);
        }

        /** @return Operation type. */
        public SnapshotOperation operation() {
            return op;
        }

        /** @return Snapshot name. */
        public String name() {
            return name;
        }

        /** @return Incremental snapshot index. */
        public int incrementIndex() {
            return incIdx;
        }

        /** @return Request ID. */
        public String requestId() {
            return reqId;
        }

        /** @return Start time. */
        public long startTime() {
            return startTime;
        }

        /** @return Progress of operation on nodes. */
        public Map<UUID, T5<Long, Long, Long, Long, Long>> progress() {
            return Collections.unmodifiableMap(progress);
        }

        /** @return Whether this status identifies a cache dump. */
        public boolean dump() {
            return false;
        }

        /** @return Nodes whose replies are pending, or {@code null} if unavailable. */
        @Nullable public Collection<UUID> pendingNodes() {
            return null;
        }

        /** @return Coordinator awaiting replies, or {@code null} if unavailable. */
        @Nullable public UUID coordinatorId() {
            return null;
        }
    }

    /**
     * Sent only when {@link CoreFeatureRegistry#SNAPSHOT_PENDING_NODES_FEATURE} is supported.
     * A 2.19 task can receive job results without propagating initiator features to the job, so the
     * six-field status must remain serializable without a feature context.
     */
    public static class SnapshotPendingStatus extends SnapshotOperationStatus {
        /** */
        private static final long serialVersionUID = 0L;

        /** Nodes whose replies the coordinator is awaiting. */
        @Order(6)
        Collection<UUID> pendingNodes;

        /** Coordinator collecting replies. */
        @Order(7)
        UUID coordinatorId;

        /** Whether the operation creates a cache dump. */
        @Order(8)
        boolean dump;

        /** For serialization. */
        public SnapshotPendingStatus() {
            // No-op.
        }

        /** */
        private SnapshotPendingStatus(
            SnapshotOperationStatus status,
            boolean dump,
            @Nullable UUID coordinatorId,
            @Nullable Collection<UUID> pendingNodes
        ) {
            super(status.op, status.name, status.incIdx, status.reqId, status.startTime, status.progress);

            this.dump = dump;
            this.coordinatorId = coordinatorId;
            this.pendingNodes = pendingNodes;
        }

        /** {@inheritDoc} */
        @Override public boolean dump() {
            return dump;
        }

        /** {@inheritDoc} */
        @Override public @Nullable Collection<UUID> pendingNodes() {
            return pendingNodes == null ? null : Collections.unmodifiableCollection(pendingNodes);
        }

        /** {@inheritDoc} */
        @Override public @Nullable UUID coordinatorId() {
            return coordinatorId;
        }
    }

    /** Snapshot operation type. */
    public enum SnapshotOperation {
        /** Create snapshot. */
        CREATE,

        /** Restore snapshot. */
        RESTORE,

        /**
         * Check snapshot.
         *
         * @see CoreFeatureRegistry#SNAPSHOT_CHECK_STATUS_FEATURE
         */
        CHECK
    }
}

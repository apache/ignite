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

package org.apache.ignite.internal.processors.cache.persistence.defragmentation;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.internal.GridKernalContext;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.internal.NodeStoppingException;
import org.apache.ignite.internal.processors.GridProcessorAdapter;
import org.apache.ignite.internal.processors.cache.persistence.GridCacheDatabaseSharedManager;
import org.apache.ignite.internal.processors.cache.persistence.IgniteCacheDatabaseSharedManager;
import org.apache.ignite.internal.processors.cache.persistence.defragmentation.CachePartitionDefragmentationManager.Status;
import org.apache.ignite.internal.processors.cluster.ClusterActivationRejectedException;
import org.apache.ignite.internal.processors.cluster.DiscoveryDataClusterState;
import org.apache.ignite.internal.util.future.GridFutureAdapter;
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.apache.ignite.maintenance.MaintenanceAction;
import org.apache.ignite.maintenance.MaintenanceRegistry;
import org.apache.ignite.maintenance.MaintenanceTask;
import org.jetbrains.annotations.Nullable;

import static org.apache.ignite.cluster.ClusterState.INACTIVE;
import static org.apache.ignite.internal.processors.cache.persistence.defragmentation.CachePartitionDefragmentationManager.DEFRAGMENTATION_MNTC_TASK_NAME;
import static org.apache.ignite.internal.processors.cache.persistence.defragmentation.maintenance.DefragmentationParameters.toStore;
import static org.apache.ignite.internal.processors.rollingupgrade.feature.CoreFeatureRegistry.IDLE_MODE_DEFRAGMENTATION_FEATURE;

/**
 * Defragmentation operation service implementation.
 */
public class IgniteDefragmentationImpl extends GridProcessorAdapter implements IgniteDefragmentation {
    /** */
    public static final String IDLE_MODE_DISABLED_MSG = "Idle-mode defragmentation is not supported in the cluster.";

    /** Guards registration and activation checks. */
    private final Object mux = new Object();

    /** Last idle-mode defragmentation. */
    private GridFutureAdapter<DefragmentationStatus> idleDefragFut;

    /** */
    public IgniteDefragmentationImpl(GridKernalContext ctx) {
        super(ctx);
    }

    /** {@inheritDoc} */
    @Override public void onKernalStop(boolean cancel) {
        IgniteInternalFuture<DefragmentationStatus> fut;
        CachePartitionDefragmentationManager mgr;

        synchronized (mux) {
            if (!idleModeDefragmentationInProgress())
                return;

            fut = idleDefragFut;
            mgr = ((GridCacheDatabaseSharedManager)ctx.cache().context().database()).defragmentationManager();
        }

        if (mgr != null)
            mgr.cancel();

        try {
            fut.getUninterruptibly();
        }
        catch (NodeStoppingException ignored) {
            // The node stopped before the task started.
        }
        catch (IgniteCheckedException e) {
            log.error("Idle-mode defragmentation failed during node shutdown.", e);
        }
    }

    /** {@inheritDoc} */
    @Override public ScheduleResult schedule(List<String> cacheNames) throws IgniteCheckedException {
        final MaintenanceRegistry maintenanceRegistry = ctx.maintenanceRegistry();

        MaintenanceTask oldTask;

        try {
            oldTask = maintenanceRegistry.registerMaintenanceTask(toStore(cacheNames != null ? cacheNames : Collections.emptyList()));
        }
        catch (IgniteCheckedException e) {
            throw new IgniteCheckedException("Scheduling failed: " + e.getMessage());
        }

        return oldTask != null ? ScheduleResult.SUCCESS_SUPERSEDED_PREVIOUS : ScheduleResult.SUCCESS;
    }

    /** {@inheritDoc} */
    @Override public void checkCanActivate() throws ClusterActivationRejectedException {
        synchronized (mux) {
            if (idleModeDefragmentationInProgress())
                throw new ClusterActivationRejectedException("Cannot activate during idle-mode defragmentation.");
        }
    }

    /** {@inheritDoc} */
    @Override public IgniteInternalFuture<DefragmentationStatus> startDefragmentation(
        List<String> cacheNames
    ) throws IgniteCheckedException {
        GridFutureAdapter<DefragmentationStatus> fut = registerIdleModeDefragmentation();

        try {
            ctx.pools().getManagementExecutorService().execute(() -> runIdleModeDefragmentation(cacheNames, fut));
        }
        catch (Exception e) {
            fut.onDone(e);

            throw e;
        }

        return fut;
    }

    /**
     * @param cacheNames Caches to defragment.
     * @param fut Future for this operation.
     */
    private void runIdleModeDefragmentation(List<String> cacheNames, GridFutureAdapter<DefragmentationStatus> fut) {
        try {
            if (ctx.isStopping())
                throw new NodeStoppingException("Cannot start defragmentation while the node is stopping.");

            GridCacheDatabaseSharedManager db = (GridCacheDatabaseSharedManager)ctx.cache().context().database();

            DefragmentationStatus res;

            db.prepareIdleModeDefragmentation();

            try {
                ctx.cache().startCachesForDefragmentation();

                db.prepareCacheDefragmentation(cacheNames);

                db.defragmentationManager().executeDefragmentation();

                res = status();
            }
            finally {
                db.cleanupIdleModeDefragmentation();
            }

            fut.onDone(res);
        }
        catch (Throwable t) {
            fut.onDone(t);

            if (t instanceof Error)
                throw (Error)t;
        }
    }

    /**
     * @return Future for the registered local operation.
     * @throws IgniteCheckedException If the operation cannot start.
     */
    GridFutureAdapter<DefragmentationStatus> registerIdleModeDefragmentation() throws IgniteCheckedException {
        synchronized (mux) {
            checkCanStartIdleModeDefragmentation();

            idleDefragFut = new GridFutureAdapter<>();

            return idleDefragFut;
        }
    }

    /** @throws IgniteCheckedException If idle-mode defragmentation cannot start. */
    private void checkCanStartIdleModeDefragmentation() throws IgniteCheckedException {
        assert Thread.holdsLock(mux);

        if (ctx.isStopping())
            throw new NodeStoppingException("Cannot start defragmentation while the node is stopping.");

        if (ctx.clientNode() || !CU.isPersistenceEnabled(ctx.config()))
            throw new IgniteCheckedException("Idle-mode defragmentation requires a persistent server.");

        if (ctx.maintenanceRegistry().isMaintenanceMode())
            throw new IgniteCheckedException("Cannot start idle-mode defragmentation in maintenance mode.");

        if (!ctx.rollingUpgrade().features().isActive(IDLE_MODE_DEFRAGMENTATION_FEATURE))
            throw new IgniteCheckedException(IDLE_MODE_DISABLED_MSG);

        if (ctx.config().getManagementThreadPoolSize() <= 1)
            throw new IgniteCheckedException("Idle-mode defragmentation requires managementThreadPoolSize > 1.");

        if (idleModeDefragmentationInProgress())
            throw new IgniteCheckedException("Idle-mode defragmentation is already running.");

        DiscoveryDataClusterState state = ctx.state().clusterState();

        if (state.state() != INACTIVE || state.transition())
            throw new IgniteCheckedException("Idle-mode defragmentation requires a stable INACTIVE cluster.");

        if (!((GridCacheDatabaseSharedManager)ctx.cache().context().database()).cleanlyDeactivated())
            throw new IgniteCheckedException("Idle-mode defragmentation requires a clean deactivation.");
    }

    /** @return Whether the local idle-mode operation is still running. */
    private boolean idleModeDefragmentationInProgress() {
        assert Thread.holdsLock(mux);

        return idleDefragFut != null && !idleDefragFut.isDone();
    }

    /** @return Cancellation result, or {@code null} if no idle-mode operation is registered. */
    private @Nullable CancelResult cancelIdleModeDefragmentation() throws IgniteCheckedException {
        IgniteInternalFuture<DefragmentationStatus> fut;
        CachePartitionDefragmentationManager mgr;

        synchronized (mux) {
            if (!idleModeDefragmentationInProgress())
                return null;

            fut = idleDefragFut;
            mgr = ((GridCacheDatabaseSharedManager)ctx.cache().context().database()).defragmentationManager();

            if (mgr == null) {
                throw new IgniteCheckedException("Idle-mode defragmentation is starting or finishing. " +
                    "Cancellation is not available.");
            }
        }

        boolean cancelled = mgr.cancel();

        // Wait for caches and data regions to stop.
        fut.getUninterruptibly();

        return cancelled ? CancelResult.CANCELLED : CancelResult.COMPLETED_OR_CANCELLED;
    }

    /** {@inheritDoc} */
    @Override public CancelResult cancel() throws IgniteCheckedException {
        final MaintenanceRegistry maintenanceRegistry = ctx.maintenanceRegistry();

        if (!maintenanceRegistry.isMaintenanceMode()) {
            CancelResult res = cancelIdleModeDefragmentation();

            if (res != null)
                return res;

            boolean deleted = maintenanceRegistry.unregisterMaintenanceTask(DEFRAGMENTATION_MNTC_TASK_NAME);

            return deleted ? CancelResult.CANCELLED_SCHEDULED : CancelResult.SCHEDULED_NOT_FOUND;
        }
        else {
            List<MaintenanceAction<?>> actions;

            try {
                actions = maintenanceRegistry.actionsForMaintenanceTask(DEFRAGMENTATION_MNTC_TASK_NAME);
            }
            catch (IgniteException e) {
                return CancelResult.COMPLETED_OR_CANCELLED;
            }

            Optional<MaintenanceAction<?>> stopAct = actions.stream().filter(a -> "stop".equals(a.name())).findAny();

            assert stopAct.isPresent();

            try {
                Object res = stopAct.get().execute();

                assert res instanceof Boolean;

                boolean cancelled = (Boolean)res;

                return cancelled ? CancelResult.CANCELLED : CancelResult.COMPLETED_OR_CANCELLED;
            }
            catch (Exception e) {
                throw new IgniteCheckedException("Exception occurred: " + e.getMessage(), e);
            }
        }
    }

    /** {@inheritDoc} */
    @Override public DefragmentationStatus status() throws IgniteCheckedException {
        final Status status = getStatus();

        if (status == null) {
            synchronized (mux) {
                if (idleModeDefragmentationInProgress())
                    throw new IgniteCheckedException("Idle-mode defragmentation is starting or finishing.");

                if (idleDefragFut != null)
                    return idleDefragFut.get();
            }

            throw new IgniteCheckedException("There's no active defragmentation process on the node.");
        }

        synchronized (status) {
            final long startTs = status.getStartTs();
            final long finishTs = status.getFinishTs();
            final long elapsedTime = finishTs != 0 ? finishTs - startTs : System.currentTimeMillis() - startTs;

            Map<String, CompletedDefragmentationInfo> completedCaches = new HashMap<>();
            Map<String, InProgressDefragmentationInfo> progressCaches = new HashMap<>();

            status.getFinishedGroups().forEach((context, progress) -> {
                final String name = context.cacheOrGroupName();

                final long oldSize = progress.getOldSize();
                final long newSize = progress.getNewSize();
                final long cgElapsedTime = progress.getFinishTs() - progress.getStartTs();

                final CompletedDefragmentationInfo info =
                    new CompletedDefragmentationInfo(cgElapsedTime, oldSize, newSize);
                completedCaches.put(name, info);
            });

            status.getProgressGroups().forEach((context, progress) -> {
                final String name = context.cacheOrGroupName();

                final long cgElapsedTime = System.currentTimeMillis() - progress.getStartTs();
                final int partsTotal = progress.getPartsTotal();
                final int partsCompleted = progress.getPartsCompleted();

                final InProgressDefragmentationInfo info =
                    new InProgressDefragmentationInfo(cgElapsedTime, partsCompleted, partsTotal);
                progressCaches.put(name, info);
            });

            return new DefragmentationStatus(
                completedCaches,
                progressCaches,
                new TreeSet<>(status.getScheduledGroups()),
                new TreeSet<>(status.getSkippedGroups()),
                status.getTotalPartitionCount(),
                status.getDefragmentedPartitionCount(),
                startTs,
                elapsedTime,
                status.isCancelled()
            );
        }
    }

    /** {@inheritDoc} */
    @Override public boolean inProgress() {
        synchronized (mux) {
            if (idleModeDefragmentationInProgress())
                return true;
        }

        final Status status = getStatus();

        return status != null && status.getFinishTs() == 0;
    }

    /** {@inheritDoc} */
    @Override public int processedPartitions() {
        final Status status = getStatus();

        if (status == null)
            return 0;

        return status.getDefragmentedPartitionCount();
    }

    /** {@inheritDoc} */
    @Override public int totalPartitions() {
        final CachePartitionDefragmentationManager.Status status = getStatus();

        if (status == null)
            return 0;

        return status.getTotalPartitionCount();
    }

    /** {@inheritDoc} */
    @Override public long startTime() {
        final CachePartitionDefragmentationManager.Status status = getStatus();

        if (status == null)
            return 0;

        return status.getStartTs();
    }

    /**
     * Get defragmentation status.
     * @return Defragmentation status or {@code null} if there is no ongoing defragmentation.
     */
    private Status getStatus() {
        synchronized (mux) {
            if (!idleModeDefragmentationInProgress() && !ctx.maintenanceRegistry().isMaintenanceMode())
                return null;
        }

        IgniteCacheDatabaseSharedManager dbMgr = ctx.cache().context().database();

        assert dbMgr instanceof GridCacheDatabaseSharedManager;

        CachePartitionDefragmentationManager defrgMgr = ((GridCacheDatabaseSharedManager)dbMgr)
                .defragmentationManager();

        if (defrgMgr == null)
            return null;

        return defrgMgr.status();
    }

}

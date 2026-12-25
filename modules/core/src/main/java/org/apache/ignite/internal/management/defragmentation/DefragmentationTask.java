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

package org.apache.ignite.internal.management.defragmentation;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.compute.ComputeJobResult;
import org.apache.ignite.internal.GridKernalContext;
import org.apache.ignite.internal.management.defragmentation.DefragmentationCommand.DefragmentationCancelCommandArg;
import org.apache.ignite.internal.management.defragmentation.DefragmentationCommand.DefragmentationStatusCommandArg;
import org.apache.ignite.internal.processors.cache.persistence.defragmentation.IgniteDefragmentation;
import org.apache.ignite.internal.processors.task.GridInternal;
import org.apache.ignite.internal.util.typedef.F;
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.apache.ignite.internal.visor.VisorJob;
import org.apache.ignite.internal.visor.VisorMultiNodeTask;
import org.apache.ignite.internal.visor.VisorTaskArgument;
import org.jetbrains.annotations.Nullable;

import static org.apache.ignite.internal.processors.cache.persistence.defragmentation.IgniteDefragmentationImpl.IDLE_MODE_DISABLED_MSG;
import static org.apache.ignite.internal.processors.rollingupgrade.feature.CoreFeatureRegistry.IDLE_MODE_DEFRAGMENTATION_FEATURE;
import static org.apache.ignite.internal.util.lang.ClusterNodeFunc.nodeIds;

/** */
@GridInternal
public class DefragmentationTask extends VisorMultiNodeTask
    <DefragmentationStatusCommandArg, DefragmentationTaskResult, DefragmentationTaskResult> {
    /** Serial version uid. */
    private static final long serialVersionUID = 0L;

    /** {@inheritDoc} */
    @Override protected Collection<UUID> jobNodes(VisorTaskArgument<DefragmentationStatusCommandArg> arg) {
        GridKernalContext ctx = ignite.context();

        if (!CU.isPersistenceEnabled(ctx.config()))
            throw new IgniteException("Persistence is disabled.");

        if (taskArg instanceof DefragmentationScheduleCommandArg || ctx.maintenanceRegistry().isMaintenanceMode())
            return super.jobNodes(arg);

        if (taskArg instanceof DefragmentationStartCommandArg
            && !ctx.rollingUpgrade().features().isActive(IDLE_MODE_DEFRAGMENTATION_FEATURE))
            throw new IgniteException(IDLE_MODE_DISABLED_MSG);

        return nodeIds(ignite.cluster().forServers().nodes());
    }

    /** {@inheritDoc} */
    @Override protected VisorJob<DefragmentationStatusCommandArg, DefragmentationTaskResult> job(
        DefragmentationStatusCommandArg arg
    ) {
        return new DefragmentationJob(arg, debug);
    }

    /** {@inheritDoc} */
    @Nullable @Override protected DefragmentationTaskResult reduce0(List<ComputeJobResult> results) {
        boolean scheduleCmd = taskArg instanceof DefragmentationScheduleCommandArg;
        boolean startCmd = taskArg instanceof DefragmentationStartCommandArg;

        if (scheduleCmd || startCmd || results.size() > 1) {
            StringBuilder msg = new StringBuilder();
            boolean success = true;

            for (ComputeJobResult res : results) {
                msg.append(res.getNode().consistentId()).append(":\n");

                DefragmentationTaskResult data = res.getData();

                if (data == null) {
                    success = false;
                    msg.append("    err=").append(res.getException()).append('\n');
                }
                else {
                    success &= data.isSuccess();
                    msg.append("    success=").append(data.isSuccess()).append('\n');
                    msg.append("    msg=").append(data.getMessage()).append('\n');
                }
            }

            return new DefragmentationTaskResult(scheduleCmd || success, msg.toString());
        }

        assert results.size() == 1;

        ComputeJobResult res = results.get(0);

        if (res.getException() == null)
            return res.getData();

        throw res.getException();
    }

    /** */
    private static class DefragmentationJob extends VisorJob<DefragmentationStatusCommandArg, DefragmentationTaskResult> {
        /** Serial version uid. */
        private static final long serialVersionUID = 0L;

        /**
         * Create job with specified argument.
         *
         * @param arg Job argument.
         * @param debug Flag indicating whether debug information should be printed into node log.
         */
        protected DefragmentationJob(@Nullable DefragmentationStatusCommandArg arg, boolean debug) {
            super(arg, debug);
        }

        /** {@inheritDoc} */
        @Override protected DefragmentationTaskResult run(
            @Nullable DefragmentationStatusCommandArg arg
        ) throws IgniteException {
            if (!CU.isPersistenceEnabled(ignite.configuration()))
                return new DefragmentationTaskResult(true, "Skipped: persistence is disabled.");

            if (arg instanceof DefragmentationScheduleCommandArg)
                return runSchedule((DefragmentationScheduleCommandArg)arg);

            if (arg instanceof DefragmentationCancelCommandArg)
                return runCancel();

            if (arg instanceof DefragmentationStartCommandArg)
                return runStart((DefragmentationStartCommandArg)arg);

            if (arg instanceof DefragmentationStatusCommandArg)
                return runStatus();

            throw new IllegalArgumentException("Operation: " + arg);
        }

        /** Starts defragmentation in the background on this node. */
        private DefragmentationTaskResult runStart(DefragmentationStartCommandArg arg) {
            List<String> caches = F.isEmpty(arg.caches()) ? Collections.emptyList() : Arrays.asList(arg.caches());

            try {
                ignite.context().defragmentation().startDefragmentation(caches);

                return new DefragmentationTaskResult(true, "Idle-mode defragmentation request accepted.");
            }
            catch (IgniteCheckedException e) {
                return new DefragmentationTaskResult(false, e.getMessage());
            }
        }

        /** */
        private DefragmentationTaskResult runSchedule(DefragmentationScheduleCommandArg arg) {
            final IgniteDefragmentation defragmentation = ignite.context().defragmentation();

            final IgniteDefragmentation.ScheduleResult scheduleResult;

            try {
                scheduleResult = defragmentation.schedule(F.isEmpty(arg.caches()) ? null : Arrays.asList(arg.caches()));
            }
            catch (IgniteCheckedException e) {
                return new DefragmentationTaskResult(false, e.getMessage());
            }

            String msg;

            switch (scheduleResult) {
                case SUCCESS_SUPERSEDED_PREVIOUS:
                    msg = "Scheduling completed successfully. Previously scheduled task has been removed.";
                    break;
                case SUCCESS:
                default:
                    msg = "Scheduling completed successfully.";
                    break;
            }

            return new DefragmentationTaskResult(true, msg);
        }

        /** */
        private DefragmentationTaskResult runStatus() {
            final IgniteDefragmentation defragmentation = ignite.context().defragmentation();

            try {
                return new DefragmentationTaskResult(true, defragmentation.status().toString());
            }
            catch (IgniteCheckedException e) {
                return new DefragmentationTaskResult(false, e.getMessage());
            }
        }

        /** */
        private DefragmentationTaskResult runCancel() {
            final IgniteDefragmentation defragmentation = ignite.context().defragmentation();

            try {
                final IgniteDefragmentation.CancelResult cancelResult = defragmentation.cancel();

                String msg;

                switch (cancelResult) {
                    case SCHEDULED_NOT_FOUND:
                        msg = "Scheduled defragmentation task is not found.";
                        break;
                    case CANCELLED:
                        msg = "Defragmentation cancelled successfully.";
                        break;
                    case COMPLETED_OR_CANCELLED:
                        msg = "Defragmentation is already completed or has been cancelled previously.";
                        break;
                    case CANCELLED_SCHEDULED:
                    default:
                        msg = "Scheduled defragmentation task cancelled successfully.";
                        break;
                }

                return new DefragmentationTaskResult(true, msg);
            }
            catch (IgniteCheckedException e) {
                return new DefragmentationTaskResult(false, e.getMessage());
            }
        }
    }
}

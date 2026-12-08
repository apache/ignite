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

package org.apache.ignite.internal.management.snapshot;

import java.io.Serializable;
import java.text.DateFormat;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.apache.ignite.internal.management.SystemViewCommand;
import org.apache.ignite.internal.management.SystemViewTask;
import org.apache.ignite.internal.management.api.NoArg;
import org.apache.ignite.internal.management.snapshot.SnapshotStatusTask.SnapshotCreateStatus;
import org.apache.ignite.internal.management.snapshot.SnapshotStatusTask.SnapshotStatus;
import org.apache.ignite.internal.processors.cache.persistence.snapshot.SnapshotOperation.Phase;
import org.apache.ignite.internal.util.GridStringBuilder;
import org.apache.ignite.internal.util.typedef.F;
import org.apache.ignite.internal.util.typedef.T5;
import org.apache.ignite.internal.util.typedef.X;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.jetbrains.annotations.Nullable;

import static org.apache.ignite.internal.management.SystemViewTask.SimpleType.NUMBER;
import static org.apache.ignite.internal.management.SystemViewTask.SimpleType.STRING;

/** */
public class SnapshotStatusCommand extends AbstractSnapshotCommand<NoArg, Serializable> {
    /** */
    public static final String NO_SNP_OP_IN_PROGRESS_MSG = "There is no snapshot operation in progress.";

    /** {@inheritDoc} */
    @Override public String description() {
        return "Get the status of the current snapshot operation";
    }

    /** {@inheritDoc} */
    @Override public Class<NoArg> argClass() {
        return NoArg.class;
    }

    /** {@inheritDoc} */
    @Override public Class<SnapshotStatusTask> taskClass() {
        return SnapshotStatusTask.class;
    }

    /** {@inheritDoc} */
    @Override public void printResult(NoArg arg, @Nullable Serializable rawResult, Consumer<String> printer) {
        // An old-style empty result is null.
        if (rawResult == null) {
            printer.accept("There is no create or restore snapshot operation in progress.");

            return;
        }

        SnapshotStatus singleStatus = rawResult instanceof SnapshotStatus ? (SnapshotStatus)rawResult : null;

        Collection<SnapshotStatusTask.SnapshotOperationStatus> statuses = rawResult instanceof Collection<?>
            ? (Collection<SnapshotStatusTask.SnapshotOperationStatus>)rawResult
            : null;

        // A new-style result with no statuses is an empty collection, never null.
        if (statuses != null && statuses.isEmpty()) {
            printer.accept(NO_SNP_OP_IN_PROGRESS_MSG);

            return;
        }

        statuses = statuses == null
            ? Collections.singleton(new SnapshotStatusTask.SnapshotOperationStatus(singleStatus))
            : statuses;

        boolean separator = false;

        if (F.first(statuses) instanceof SnapshotCreateStatus create && !F.isEmpty(create.missingNodes))
            printer.accept("Warning: snapshot status is incomplete. No response from servers: " + create.missingNodes);

        for (SnapshotStatusTask.SnapshotOperationStatus s0 : statuses) {
            if (separator)
                printer.accept(U.nl());

            if (s0.operation() == SnapshotStatusTask.SnapshotOperation.CREATE)
                printer.accept("Create snapshot operation is in progress.");
            else if (s0.operation() == SnapshotStatusTask.SnapshotOperation.RESTORE)
                printer.accept("Restore snapshot operation is in progress.");
            else
                printer.accept("Check snapshot operation is in progress.");

            printer.accept("");

            GridStringBuilder s = new GridStringBuilder();

            boolean incremental = s0.incrementIndex() > 0;

            s.a("Snapshot name: ").a(s0.name()).nl();
            s.a("Incremental: ").a(incremental).nl();

            if (incremental)
                s.a("Increment index: ").a(s0.incrementIndex()).nl();

            s.a("Operation request ID: ").a(s0.requestId()).nl();

            if (s0 instanceof SnapshotCreateStatus create) {
                s.a("Operation kind: ").a(create.dump ? "dump" : "snapshot").nl();
                s.a("Current phase: ").a(create.phase == null ? "unknown" : create.phase).nl();
                s.a("Phase duration: ").a(create.phase == null ? "unknown" : X.timeSpan2DHMSM(create.phaseDuration)).nl();
                s.a("Coordinator: ").a(create.coordinator == null ? "unknown" : create.coordinator).nl();

                if (create.phase != Phase.COMPLETING_HANDLERS && create.phase != Phase.STARTING_END_SNAPSHOT)
                    s.a("Waiting for: ").a(create.remaining == null ? "unknown" : create.remaining.toString()).nl();
            }

            s.a("Started at: ").a(DateFormat.getDateTimeInstance().format(new Date(s0.startTime()))).nl();
            s.a("Duration: ").a(X.timeSpan2DHMSM(System.currentTimeMillis() - s0.startTime())).nl()
                .nl();
            s.a("Estimated operation progress:").nl();

            printer.accept(s.toString());

            SnapshotTaskProgressDesc desc;

            if (s0.operation() == SnapshotStatusTask.SnapshotOperation.CREATE)
                desc = incremental ? new CreateIncrementalSnapshotTaskProgressDesc() : new CreateFullSnapshotTaskProgressDesc();
            else if (s0.operation() == SnapshotStatusTask.SnapshotOperation.RESTORE)
                desc = incremental ? new RestoreIncrementalSnapshotTaskProgressDesc() : new RestoreFullSnapshotTaskProgressDesc();
            else
                desc = new CheckSnapshotTaskProgressDesc(incremental);

            List<List<?>> rows = s0.progress().entrySet().stream().sorted(Map.Entry.comparingByKey())
                .map(e -> desc.buildRow(e.getKey(), e.getValue()))
                .collect(Collectors.toList());

            SystemViewCommand.printTable(desc.titles(), desc.types(), rows, printer);

            separator = true;
        }
    }

    /** Describes progress of a snapshot task. */
    private abstract static class SnapshotTaskProgressDesc {
        /** Progress table columns titles. */
        private final List<String> titles;

        /** */
        private SnapshotTaskProgressDesc(List<String> titles) {
            this.titles = Collections.unmodifiableList(titles);
        }

        /** @return Progress table columns titles. */
        private List<String> titles() {
            return titles;
        }

        /** @return Progress table columns types. */
        private List<SystemViewTask.SimpleType> types() {
            List<SystemViewTask.SimpleType> types = new ArrayList<>();

            types.add(STRING);

            for (int i = 0; i < titles().size() - 1; i++)
                types.add(NUMBER);

            return types;
        }

        /** @return Progress table data row. */
        protected abstract List<?> buildRow(UUID nodeId, T5<Long, Long, Long, Long, Long> progress);
    }

    /** */
    private static class CreateFullSnapshotTaskProgressDesc extends SnapshotTaskProgressDesc {
        /** */
        private CreateFullSnapshotTaskProgressDesc() {
            super(F.asList("Node ID", "Processed, bytes", "Total, bytes", "Percent"));
        }

        /** {@inheritDoc} */
        @Override public List<?> buildRow(UUID nodeId, T5<Long, Long, Long, Long, Long> progress) {
            long processed = progress.get1();
            long total = progress.get2();

            if (total <= 0)
                return F.asList(nodeId, "unknown", "unknown", "unknown");

            String percent = (int)(processed * 100 / total) + "%";

            return F.asList(nodeId, U.humanReadableByteCount(processed), U.humanReadableByteCount(total), percent);
        }
    }

    /** */
    private static class CreateIncrementalSnapshotTaskProgressDesc extends SnapshotTaskProgressDesc {
        /** */
        private CreateIncrementalSnapshotTaskProgressDesc() {
            super(F.asList("Node ID", "Progress"));
        }

        /** {@inheritDoc} */
        @Override public List<?> buildRow(UUID nodeId, T5<Long, Long, Long, Long, Long> progress) {
            return F.asList(nodeId, "unknown");
        }
    }

    /** */
    private static class RestoreFullSnapshotTaskProgressDesc extends SnapshotTaskProgressDesc {
        /** */
        private RestoreFullSnapshotTaskProgressDesc() {
            super(F.asList("Node ID", "Processed, partitions", "Total, partitions", "Percent"));
        }

        /** {@inheritDoc} */
        @Override public List<?> buildRow(UUID nodeId, T5<Long, Long, Long, Long, Long> progress) {
            long processed = progress.get1();
            long total = progress.get2();

            if (total <= 0)
                return F.asList(nodeId, "unknown", "unknown", "unknown");

            String percent = (int)(processed * 100 / total) + "%";

            return F.asList(nodeId, processed, total, percent);
        }
    }

    /** */
    private static class RestoreIncrementalSnapshotTaskProgressDesc extends SnapshotTaskProgressDesc {
        /** */
        private RestoreIncrementalSnapshotTaskProgressDesc() {
            super(F.asList(
                "Node ID",
                "Processed, partitions",
                "Total, partitions",
                "Percent",
                "Processed, WAL segments",
                "Total, WAL segments",
                "Percent",
                "Processed, WAL entries"));
        }

        /** {@inheritDoc} */
        @Override public List<?> buildRow(UUID nodeId, T5<Long, Long, Long, Long, Long> progress) {
            List<Object> result = new ArrayList<>();
            result.add(nodeId);

            long processedParts = progress.get1();
            long totalParts = progress.get2();

            if (totalParts <= 0)
                result.addAll(F.asList("unknown", "unknown", "unknown"));
            else {
                String partsPercent = (int)(processedParts * 100 / totalParts) + "%";

                result.add(F.asList(processedParts, totalParts, partsPercent));
            }

            long processedWalSegs = progress.get3();
            long totalWalSegs = progress.get4();

            if (processedWalSegs <= 0)
                result.addAll(F.asList("unknown", "unknown", "unknown"));
            else {
                String walSegsPercent = (int)(processedWalSegs * 100 / totalWalSegs) + "%";

                result.add(F.asList(processedWalSegs, totalWalSegs, walSegsPercent));
            }

            long processedWalEntries = progress.get5();

            if (processedWalEntries <= 0)
                result.add("unknown");
            else
                result.add(processedWalEntries);

            return result;
        }
    }

    /** */
    private static class CheckSnapshotTaskProgressDesc extends SnapshotTaskProgressDesc {
        /** */
        private CheckSnapshotTaskProgressDesc(boolean incremental) {
            super(incremental
                ? F.asList("Node ID", "Processed WAL segments", "Total WAL segments", "Percent")
                : F.asList("Node ID", "Processed partitions", "Total partitions", "Percent")
            );
        }

        /** {@inheritDoc} */
        @Override public List<?> buildRow(UUID nodeId, T5<Long, Long, Long, Long, Long> progress) {
            long total = progress.get2();

            if (total <= 0)
                return F.asList(nodeId, "unknown", "unknown", "unknown");

            long processed = progress.get1();

            String percent = (int)(processed * 100 / total) + "%";

            return F.asList(nodeId, processed, total, percent);
        }
    }
}

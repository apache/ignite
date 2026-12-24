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

package org.apache.ignite.internal.util.distributed;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiFunction;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.failure.FailureContext;
import org.apache.ignite.internal.GridKernalContext;
import org.apache.ignite.internal.GridTopic;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.internal.cluster.ClusterTopologyCheckedException;
import org.apache.ignite.internal.managers.encryption.GridEncryptionManager;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.cache.persistence.snapshot.IgniteSnapshotManager;
import org.apache.ignite.internal.processors.timeout.GridTimeoutProcessor.CancelableTask;
import org.apache.ignite.internal.util.future.GridFutureAdapter;
import org.apache.ignite.internal.util.typedef.CI3;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.plugin.extensions.communication.Message;
import org.apache.ignite.spi.discovery.IgniteDiscoveryThread;
import org.apache.ignite.spi.systemview.view.DistributedProcessPendingNodeView;
import org.jetbrains.annotations.Nullable;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.apache.ignite.events.EventType.EVT_NODE_FAILED;
import static org.apache.ignite.events.EventType.EVT_NODE_LEFT;
import static org.apache.ignite.failure.FailureType.CRITICAL_ERROR;
import static org.apache.ignite.internal.managers.communication.GridIoPolicy.SYSTEM_POOL;

/**
 * Distributed process is a cluster-wide process that accumulates single nodes results to finish itself.
 * <p>
 * The process consists of the following phases:
 * <ol>
 *  <li>The initial request starts the process. The {@link InitMessage} sent via discovery.</li>
 *  <li>Each server node processes an initial request and sends the single node result to the coordinator. The
 *  {@link SingleNodeMessage} sent via communication.</li>
 *  <li>The coordinator accumulate all single nodes results and finish process. The {@link FullMessage} sent via
 *  discovery.</li>
 * </ol>
 * <p>
 * Several processes of one type can be started at the same time.
 * <p>
 * Processes can be chained: the finish closure starts the next process via {@link #startByCoordinator(UUID, Message)}.
 *
 * @param <I> Request type.
 * @param <R> Result type.
 * @see InitMessage
 * @see FullMessage
 */
public class DistributedProcess<I extends Message, R extends Message> {
    /** System view of nodes whose results are pending on the coordinator. */
    public static final String PENDING_NODES_VIEW = "distributed.process.pending.nodes";

    /** Delay before logging the first pending results, in milliseconds. */
    private static final long FIRST_REPORT_DELAY = MINUTES.toMillis(1);

    /** Subsequent reports fall on multiples of this interval from process start, in milliseconds. */
    private static final long REPORT_INTERVAL = MINUTES.toMillis(5);

    /** Process type. */
    private final DistributedProcessType type;

    /** Active processes. */
    private final ConcurrentHashMap<UUID, Process> processes = new ConcurrentHashMap<>(1);

    /** Start requests to run when the local node becomes the coordinator, see {@link #startByCoordinator}. */
    private final ConcurrentHashMap<UUID, Runnable> pendingStartRequests = new ConcurrentHashMap<>(1);

    /** Synchronization mutex for coordinator initializing and the remaining collection operations. */
    private final Object mux = new Object();

    /** Kernal context. */
    private final GridKernalContext ctx;

    /** Logger. */
    private final IgniteLogger log;

    /** Factory which creates custom {@link InitMessage} for distributed process initialization. */
    private BiFunction<UUID, I, ? extends InitMessage<I>> initMsgFactory;

    /**
     * @param ctx Kernal context.
     * @param type Process type.
     * @param exec Execute action and returns future with the single node result to send to the coordinator.
     * @param finish Finish process closure. Called on each node when all single nodes results received.
     */
    public DistributedProcess(
        GridKernalContext ctx,
        DistributedProcessType type,
        BiFunction<UUID, I, IgniteInternalFuture<R>> exec,
        CI3<UUID, Map<UUID, R>, Map<UUID, Throwable>> finish
    ) {
        this(ctx, type, exec, finish, (id, req) -> new InitMessage<>(id, type, req, false));
    }

    /**
     * @param ctx Kernal context.
     * @param type Process type.
     * @param exec Execute action and returns future with the single node result to send to the coordinator.
     * @param finish Finish process closure. Called on each node when all single nodes results received.
     * @param initMsgFactory Factory which creates custom {@link InitMessage} for distributed process initialization.
     */
    public DistributedProcess(
        GridKernalContext ctx,
        DistributedProcessType type,
        BiFunction<UUID, I, IgniteInternalFuture<R>> exec,
        CI3<UUID, Map<UUID, R>, Map<UUID, Throwable>> finish,
        BiFunction<UUID, I, ? extends InitMessage<I>> initMsgFactory
    ) {
        this.ctx = ctx;
        this.type = type;
        this.initMsgFactory = initMsgFactory;

        log = ctx.log(getClass());

        ctx.discovery().setCustomEventListener(InitMessage.class, (topVer, snd, msg) -> {
            if (msg.type() != type.ordinal())
                return;

            pendingStartRequests.remove(msg.processId());

            Process p = processes.computeIfAbsent(msg.processId(), id -> new Process(msg.processId()));

            // May be completed in case of double delivering.
            if (p.initFut.isDone())
                return;

            ClusterNode crd = coordinator();

            if (crd == null) {
                p.initFut.onDone();

                onAllServersLeft();

                return;
            }

            p.crdId = crd.id();
            p.waitClnRes = msg.waitClientResults();
            p.startNanos = System.nanoTime();

            if (log.isDebugEnabled())
                log.debug("InitMessage received [process=" + p + ", coordinator=" + crd.id() + ']');

            if (crd.isLocal())
                initCoordinator(p, topVer);

            try {
                IgniteInternalFuture<R> fut = exec.apply(msg.processId(), (I)msg.request());

                fut.listen(() -> {
                    if (fut.error() != null)
                        p.resFut.onDone(fut.error());
                    else
                        p.resFut.onDone(fut.result());

                    if (!ctx.clientNode() || p.waitClnRes) {
                        assert crd != null;

                        sendSingleMessage(p);
                    }
                });

                p.initFut.onDone();
            }
            catch (Throwable err) {
                U.error(log, "Failed to handle InitMessage [id=" + p.id + ']', err);

                p.resFut.onDone(err);

                if (!ctx.clientNode())
                    sendSingleMessage(p);
            }
        });

        ctx.discovery().setCustomEventListener(FullMessage.class, (topVer, snd, msg0) -> {
            if (msg0.type() != type.ordinal())
                return;

            FullMessage<R> msg = (FullMessage<R>)msg0;

            Process p = processes.get(msg.processId());

            if (p == null) {
                log.warning("Received the finish distributed process message for an uninitialized process " +
                    "(possible cause is message's double delivering) [msg=" +
                    msg + ']');

                return;
            }

            try {
                if (log.isDebugEnabled())
                    log.debug("FullMessage received [process=" + p + ']');

                finish.apply(p.id, msg.result(), msg.error());
            }
            catch (Throwable err) {
                U.error(log, "Failed to handle FullMessage [id=" + p.id + ']', err);
            }
            finally {
                processes.remove(msg.processId());
            }
        });

        ctx.io().addMessageListener(GridTopic.TOPIC_DISTRIBUTED_PROCESS, (nodeId, msg0, plc) -> {
            if (msg0 instanceof SingleNodeMessage && ((SingleNodeMessage)msg0).type() == type.ordinal()) {
                SingleNodeMessage<R> msg = (SingleNodeMessage<R>)msg0;

                if (msg.type() == type.ordinal())
                    onSingleNodeMessageReceived(msg, nodeId);
            }
        });

        ctx.event().addDiscoveryEventListener((evt, discoCache) -> {
            UUID leftNodeId = evt.eventNode().id();

            startPendingRequests();

            for (Process p : processes.values()) {
                p.initFut.listen(() -> {
                    if (Objects.equals(leftNodeId, p.crdId)) {
                        ClusterNode crd = coordinator();

                        if (crd == null) {
                            onAllServersLeft();

                            return;
                        }

                        p.crdId = crd.id();

                        if (crd.isLocal()) {
                            if (log.isInfoEnabled()) {
                                log.info("Coordinator changed [process=" + p + ", previous=" + leftNodeId +
                                    ", current=" + crd.id() + ']');
                            }

                            initCoordinator(p, discoCache.version());
                        }

                        if (!ctx.clientNode() || p.waitClnRes)
                            p.resFut.listen(() -> sendSingleMessage(p));
                    }
                    else if (Objects.equals(ctx.localNodeId(), p.crdId)) {
                        int remaining;

                        synchronized (mux) {
                            if (p.remaining.remove(leftNodeId) == null)
                                return;

                            remaining = p.remaining.size();
                        }

                        if (log.isInfoEnabled())
                            log.info("Process node left [process=" + p + ", node=" + describe(evt.eventNode()) + ']');

                        if (remaining == 0)
                            finishProcess(p);
                    }
                });
            }
        }, EVT_NODE_FAILED, EVT_NODE_LEFT);

        ctx.systemView().registerDistributedProcess(this);
    }

    /**
     * Starts distributed process.
     *
     * @param id Process id.
     * @param req Initial request.
     */
    public void start(UUID id, I req) {
        try {
            ctx.discovery().sendCustomEvent(initMsgFactory.apply(id, req));
        }
        catch (IgniteCheckedException e) {
            log.warning("Unable to start process [type=" + type + ", processId=" + id + ']', e);
        }
    }

    /**
     * Starts the process by the coordinator: it sends the initial request, and if it leaves before the request is
     * delivered, the next coordinator sends it. Must be called on every server node while handling the same discovery
     * event, e.g. from the finish closure of the previous process, so that the call precedes the initial request
     * delivery.
     *
     * @param id Process id.
     * @param req Initial request.
     */
    public void startByCoordinator(UUID id, I req) {
        if (ctx.clientNode())
            return;

        assert Thread.currentThread() instanceof IgniteDiscoveryThread : "Must be called from the discovery thread";

        ClusterNode crd = coordinator();

        if (crd == null)
            return;

        if (crd.isLocal())
            start(id, req);
        else
            pendingStartRequests.put(id, () -> start(id, req));
    }

    /** Runs the pending start requests if the local node has become the coordinator. */
    private void startPendingRequests() {
        if (pendingStartRequests.isEmpty())
            return;

        ClusterNode crd = coordinator();

        if (crd == null || !crd.isLocal())
            return;

        for (UUID id : pendingStartRequests.keySet()) {
            Runnable start = pendingStartRequests.remove(id);

            if (start != null)
                start.run();
        }
    }

    /**
     * Initiates process coordinator.
     *
     * @param p Process.
     * @param topVer Topology version.
     */
    private void initCoordinator(Process p, AffinityTopologyVersion topVer) {
        Collection<ClusterNode> nodes;

        synchronized (mux) {
            if (p.initCrdFut.isDone())
                return;

            assert p.remaining.isEmpty();

            nodes = p.waitClnRes ? ctx.discovery().nodes(topVer) : ctx.discovery().serverNodes(topVer);

            for (ClusterNode node : nodes)
                p.remaining.put(node.id(), node);

            scheduleWaitingReport(p, nextWaitingReport(U.millisSinceNanos(p.startNanos)));

            p.initCrdFut.onDone();
        }

        if (log.isDebugEnabled()) {
            log.debug("Registered process nodes [process=" + p + ", waitClientResults=" + p.waitClnRes +
                ", expected=" + describeNodes(nodes) + ']');
        }
    }

    /**
     * @param procId Process ID.
     * @return Immutable snapshot of pending node IDs, empty when all results have been accounted for.
     *     Returns {@code null} if this node has no initialized coordinator state for the process.
     */
    @Nullable public List<UUID> pendingNodeIds(UUID procId) {
        synchronized (mux) {
            Process p = processes.get(procId);

            if (p == null || !p.initCrdFut.isDone() || !ctx.localNodeId().equals(p.crdId))
                return null;

            return List.copyOf(p.remaining.keySet());
        }
    }

    /** @return Pending node rows for processes coordinated by this node. */
    public List<DistributedProcessPendingNodeView> pendingNodes() {
        List<DistributedProcessPendingNodeView> rows = new ArrayList<>();

        synchronized (mux) {
            for (Process p : processes.values()) {
                if (p.remaining.isEmpty())
                    continue;

                long elapsed = U.millisSinceNanos(p.startNanos);

                for (ClusterNode node : p.remaining.values())
                    rows.add(new DistributedProcessPendingNodeView(type, p.id, p.crdId, elapsed, node));
            }
        }

        return rows;
    }

    /** @return Pending nodes in log order. */
    private static List<String> describeNodes(Collection<ClusterNode> nodes) {
        return nodes.stream().map(DistributedProcess::describe).sorted().toList();
    }

    /** @return Node identity used in process logs. */
    private static String describe(ClusterNode node) {
        return "Node [id=" + node.id() + ", consistentId=" + U.toStringSafe(node.consistentId()) +
            ", client=" + node.isClient() + ']';
    }

    /**
     * @param elapsed Time since the init message in milliseconds.
     * @return Process age in milliseconds at which the next report is due.
     */
    long nextWaitingReport(long elapsed) {
        if (elapsed < FIRST_REPORT_DELAY)
            return FIRST_REPORT_DELAY;

        return elapsed - elapsed % REPORT_INTERVAL + REPORT_INTERVAL;
    }

    /**
     * @param p Process awaiting results.
     * @param reportAt Process age in milliseconds at the next report.
     */
    private void scheduleWaitingReport(Process p, long reportAt) {
        // Replies use the system pool and synchronous commands can occupy the management pool.
        p.report = ctx.timeout().schedule(
            () -> ctx.pools().getDistributedProcessReportExecutor().execute(() -> reportWaiting(p, reportAt)),
            Math.max(0, reportAt - U.millisSinceNanos(p.startNanos)),
            -1
        );
    }

    /**
     * @param p Process awaiting results.
     * @param reportAt Minimum process age for this report, in milliseconds.
     */
    private void reportWaiting(Process p, long reportAt) {
        List<ClusterNode> pending;
        long elapsed;

        synchronized (mux) {
            if (processes.get(p.id) != p || p.remaining.isEmpty() || !ctx.localNodeId().equals(p.crdId))
                return;

            elapsed = U.millisSinceNanos(p.startNanos);

            scheduleWaitingReport(p, nextWaitingReport(elapsed));

            if (!log.isInfoEnabled() || elapsed < reportAt)
                return;

            pending = List.copyOf(p.remaining.values());
        }

        log.info("Still waiting [process=" + p + ", coordinator=" + ctx.localNodeId() +
            ", elapsed=" + elapsed + "ms, remaining=" + describeNodes(pending) + ']');
    }

    /**
     * Sends single node message to coordinator.
     *
     * @param p Process.
     */
    private void sendSingleMessage(Process p) {
        assert p.resFut.isDone();

        SingleNodeMessage<R> singleMsg = new SingleNodeMessage<>(p.id, type, p.resFut.result(), p.resFut.error());

        UUID crdId = p.crdId;

        if (log.isDebugEnabled()) {
            log.debug("Sending SingleNodeMessage [process=" + p + ", from=" + ctx.localNodeId() +
                ", coordinator=" + crdId + ", local=" + ctx.localNodeId().equals(crdId) + ']');
        }

        if (Objects.equals(ctx.localNodeId(), crdId))
            onSingleNodeMessageReceived(singleMsg, crdId);
        else {
            try {
                ctx.io().sendToGridTopic(crdId, GridTopic.TOPIC_DISTRIBUTED_PROCESS, singleMsg, SYSTEM_POOL);
            }
            catch (ClusterTopologyCheckedException e) {
                // The coordinator has failed. The single message will be sent when a new coordinator initialized.
                if (log.isDebugEnabled()) {
                    log.debug("Failed to send SingleNodeMessage [process=" + p + ", coordinator=" + crdId +
                        ", error=" + e.getMessage() + ']');
                }
            }
            catch (IgniteCheckedException e) {
                log.error("Unable to send SingleNodeMessage [process=" + p + ", coordinator=" + crdId + ']', e);

                ctx.failure().process(new FailureContext(CRITICAL_ERROR,
                    new Exception("Unable to send message to coordinator.", e)));
            }
        }
    }

    /**
     * Processes the received single node message.
     *
     * @param msg Message.
     * @param nodeId Node id.
     */
    private void onSingleNodeMessageReceived(SingleNodeMessage<R> msg, UUID nodeId) {
        Process p = processes.computeIfAbsent(msg.processId(), id -> new Process(msg.processId()));

        p.initCrdFut.listen(() -> {
            ClusterNode snd;
            int remaining;

            synchronized (mux) {
                snd = p.remaining.remove(nodeId);

                if (snd != null)
                    p.singleMsgs.put(nodeId, msg);

                remaining = p.remaining.size();
            }

            if (log.isDebugEnabled()) {
                if (snd == null)
                    log.debug("Unexpected SingleNodeMessage [process=" + p + ", from=" + nodeId + ']');
                else {
                    log.debug("SingleNodeMessage received [process=" + p + ", from=" + describe(snd) +
                        ", remaining=" + remaining + ']');
                }
            }

            if (remaining == 0)
                finishProcess(p);
        });
    }

    /**
     * Creates and sends finish message when all single nodes result received.
     *
     * @param p Process.
     */
    private void finishProcess(Process p) {
        if (p.report != null)
            p.report.cancel();

        HashMap<UUID, R> res = new HashMap<>();

        HashMap<UUID, Throwable> err = new HashMap<>();

        p.singleMsgs.forEach((uuid, msg) -> {
            if (msg.hasError())
                err.put(uuid, msg.error());
            else
                res.put(uuid, msg.response());
        });

        FullMessage<R> msg = new FullMessage<>(p.id, type, res, err);

        try {
            ctx.discovery().sendCustomEvent(msg);

            if (log.isInfoEnabled())
                log.info("FullMessage sent [process=" + p + ", results=" + res.size() + ", errors=" + err.size() + ']');
        }
        catch (IgniteCheckedException e) {
            log.warning("Unable to send action message.", e);
        }
    }

    /** Handles case when all server nodes have left the grid. */
    private void onAllServersLeft() {
        processes.clear();
        pendingStartRequests.clear();
    }

    /** @return Cluster coordinator, {@code null} if failed to determine. */
    private @Nullable ClusterNode coordinator() {
        return U.oldest(ctx.discovery().aliveServerNodes(), null);
    }

    /** The process meta information. */
    private class Process {
        /** Process id. */
        private final UUID id;

        /** Local reception time of the init message. */
        private long startNanos;

        /** Next pending results report on the coordinator. */
        private volatile CancelableTask report;

        /** Init coordinator future. */
        private final GridFutureAdapter<Void> initCrdFut = new GridFutureAdapter<>();

        /** Coordinator node id. */
        private volatile UUID crdId;

        /** Init process future. */
        private final GridFutureAdapter<Void> initFut = new GridFutureAdapter<>();

        /** Nodes whose results the coordinator still needs. */
        private final Map<UUID, ClusterNode> remaining = new HashMap<>();

        /** If {@code true} it waits client nodes results, otherwise only server nodes results are awaited. */
        private volatile boolean waitClnRes;

        /** Future for a local action result. */
        private final GridFutureAdapter<R> resFut = new GridFutureAdapter<>();

        /** Nodes results. */
        private final ConcurrentHashMap<UUID, SingleNodeMessage<R>> singleMsgs = new ConcurrentHashMap<>();

        /** @param id Process id. */
        private Process(UUID id) {
            this.id = id;
        }

        /** {@inheritDoc} */
        @Override public String toString() {
            return "Process [type=" + type + ", processId=" + id + ']';
        }
    }

    /** Defines distributed processes. */
    public enum DistributedProcessType {
        /** For test purposes only. */
        TEST_PROCESS,

        /**
         * Master key change prepare process.
         *
         * @see GridEncryptionManager
         */
        MASTER_KEY_CHANGE_PREPARE,

        /**
         * Master key change finish process.
         *
         * @see GridEncryptionManager
         */
        MASTER_KEY_CHANGE_FINISH,

        /**
         * Start snapshot procedure.
         *
         * @see IgniteSnapshotManager
         */
        START_SNAPSHOT,

        /**
         * End snapshot procedure.
         *
         * @see IgniteSnapshotManager
         */
        END_SNAPSHOT,

        /**
         * Cache group encyption key change prepare phase.
         */
        CACHE_GROUP_KEY_CHANGE_PREPARE,

        /**
         * Cache group encyption key change perform phase.
         */
        CACHE_GROUP_KEY_CHANGE_FINISH,

        /**
         * Rotate performance statistics.
         */
        PERFORMANCE_STATISTICS_ROTATE,

        /**
         * Cache group restore prepare phase.
         */
        RESTORE_CACHE_GROUP_SNAPSHOT_PREPARE,

        /**
         * Cache group restore preload phase.
         */
        RESTORE_CACHE_GROUP_SNAPSHOT_PRELOAD,

        /**
         * Cache group restore cache start phase.
         */
        RESTORE_CACHE_GROUP_SNAPSHOT_START,

        /**
         * Cache group restore cache stop phase.
         */
        RESTORE_CACHE_GROUP_SNAPSHOT_STOP,

        /**
         * Cache group restore rollback phase.
         */
        RESTORE_CACHE_GROUP_SNAPSHOT_ROLLBACK,

        /**
         * Incremental snapshot restore start phase.
         */
        RESTORE_INCREMENTAL_SNAPSHOT_START,

        /**
         * Snapshot metadatas check.
         */
        CHECK_SNAPSHOT_METAS,

        /**
         * Snapshot partitions validation.
         */
        CHECK_SNAPSHOT_PARTS,

        /**
         * Cluster version Rolling Upgrade enable process.
         */
        RU_ENABLE,

        /**
         * Cluster version finalization prepare phase.
         */
        RU_PREPARE_VERSION_FINALIZATION,

        /**
         * Cluster version finalization complete phase.
         */
        RU_COMPLETE_VERSION_FINALIZATION,

        /**
         * Cluster version finalization abort process.
         */
        RU_ABORT_VERSION_FINALIZATION,

        /**
         * Delete snapshot procedure.
         */
        DELETE_SNAPSHOT
    }
}

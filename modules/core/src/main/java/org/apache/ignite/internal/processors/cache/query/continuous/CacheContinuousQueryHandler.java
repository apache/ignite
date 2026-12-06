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

package org.apache.ignite.internal.processors.cache.query.continuous;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import javax.cache.configuration.Factory;
import javax.cache.event.CacheEntryEvent;
import javax.cache.event.CacheEntryEventFilter;
import javax.cache.event.CacheEntryListener;
import javax.cache.event.CacheEntryUpdatedListener;
import javax.cache.event.EventType;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.IgniteSystemProperties;
import org.apache.ignite.SystemProperty;
import org.apache.ignite.cache.CacheEntryEventSerializableFilter;
import org.apache.ignite.cache.query.ContinuousQueryWithTransformer.EventListener;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.events.CacheQueryExecutedEvent;
import org.apache.ignite.events.CacheQueryReadEvent;
import org.apache.ignite.internal.GridKernalContext;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.internal.MarshallableMessage;
import org.apache.ignite.internal.Marshalled;
import org.apache.ignite.internal.Order;
import org.apache.ignite.internal.UnregisteredBinaryTypeException;
import org.apache.ignite.internal.UnregisteredClassException;
import org.apache.ignite.internal.cluster.ClusterTopologyCheckedException;
import org.apache.ignite.internal.managers.communication.CommunicationMarshalling;
import org.apache.ignite.internal.managers.communication.GridIoPolicy;
import org.apache.ignite.internal.managers.deployment.GridDeploymentInfo;
import org.apache.ignite.internal.managers.deployment.P2PClassLoadingIssues;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.cache.CacheObject;
import org.apache.ignite.internal.processors.cache.CacheObjectImpl;
import org.apache.ignite.internal.processors.cache.GridCacheAdapter;
import org.apache.ignite.internal.processors.cache.GridCacheAffinityManager;
import org.apache.ignite.internal.processors.cache.GridCacheContext;
import org.apache.ignite.internal.processors.cache.GridCacheDeploymentManager;
import org.apache.ignite.internal.processors.cache.KeyCacheObject;
import org.apache.ignite.internal.processors.cache.distributed.dht.atomic.GridDhtAtomicAbstractUpdateFuture;
import org.apache.ignite.internal.processors.cache.distributed.dht.topology.GridDhtLocalPartition;
import org.apache.ignite.internal.processors.cache.query.CacheQueryType;
import org.apache.ignite.internal.processors.cache.query.continuous.CacheContinuousQueryManager.JCacheQueryLocalListener;
import org.apache.ignite.internal.processors.cache.query.continuous.CacheContinuousQueryManager.JCacheQueryRemoteFilter;
import org.apache.ignite.internal.processors.continuous.GridContinuousBatch;
import org.apache.ignite.internal.processors.continuous.GridContinuousHandler;
import org.apache.ignite.internal.processors.continuous.GridContinuousQueryBatch;
import org.apache.ignite.internal.processors.platform.cache.query.PlatformContinuousQueryFilter;
import org.apache.ignite.internal.thread.pool.IgniteStripedThreadPoolExecutor;
import org.apache.ignite.internal.util.future.GridFinishedFuture;
import org.apache.ignite.internal.util.future.GridFutureAdapter;
import org.apache.ignite.internal.util.lang.GridPlainRunnable;
import org.apache.ignite.internal.util.typedef.CI1;
import org.apache.ignite.internal.util.typedef.F;
import org.apache.ignite.internal.util.typedef.internal.CU;
import org.apache.ignite.internal.util.typedef.internal.S;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteAsyncCallback;
import org.apache.ignite.lang.IgniteBiTuple;
import org.apache.ignite.lang.IgniteClosure;
import org.apache.ignite.marshaller.Marshaller;
import org.apache.ignite.plugin.extensions.communication.AbstractMessage;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import static javax.cache.event.EventType.EXPIRED;
import static javax.cache.event.EventType.REMOVED;
import static org.apache.ignite.events.EventType.EVT_CACHE_QUERY_EXECUTED;
import static org.apache.ignite.events.EventType.EVT_CACHE_QUERY_OBJECT_READ;
import static org.apache.ignite.internal.processors.cache.distributed.dht.preloader.CachePartitionPartialCountersMap.toCountersMap;
import static org.apache.ignite.internal.processors.cache.query.continuous.CacheContinuousQueryEntry.createFilteredEntry;

/**
 * Continuous query handler.
 */
public final class CacheContinuousQueryHandler<K, V> extends AbstractMessage implements GridContinuousHandler, MarshallableMessage {
    /** @see #IGNITE_CONTINUOUS_QUERY_BACKUP_ACK_THRESHOLD */
    public static final int DFLT_CONTINUOUS_QUERY_BACKUP_ACK_THRESHOLD = 100;

    /** @see #IGNITE_CONTINUOUS_QUERY_LISTENER_MAX_BUFFER_SIZE */
    public static final int DFLT_CONTINUOUS_QUERY_LISTENER_MAX_BUFFER_SIZE = 10_000;

    /** */
    @SystemProperty(value = "The size of the buffer with acknowledgment events that are sent to backup nodes",
        type = Long.class, defaults = "" + DFLT_CONTINUOUS_QUERY_BACKUP_ACK_THRESHOLD)
    public static final String IGNITE_CONTINUOUS_QUERY_BACKUP_ACK_THRESHOLD = "IGNITE_CONTINUOUS_QUERY_BACKUP_ACK_THRESHOLD";

    /** */
    @SystemProperty(value = "The maximum size of the continuous query listener buffer. " +
        "10% of events are dropped once the buffer is full", type = Long.class,
        defaults = "" + DFLT_CONTINUOUS_QUERY_LISTENER_MAX_BUFFER_SIZE)
    public static final String IGNITE_CONTINUOUS_QUERY_LISTENER_MAX_BUFFER_SIZE = "IGNITE_CONTINUOUS_QUERY_LISTENER_MAX_BUFFER_SIZE";

    /** */
    static final int BACKUP_ACK_THRESHOLD =
        IgniteSystemProperties.getInteger(IGNITE_CONTINUOUS_QUERY_BACKUP_ACK_THRESHOLD,
            DFLT_CONTINUOUS_QUERY_BACKUP_ACK_THRESHOLD);

    /** */
    static final int LSNR_MAX_BUF_SIZE =
        IgniteSystemProperties.getInteger(IGNITE_CONTINUOUS_QUERY_LISTENER_MAX_BUFFER_SIZE,
            DFLT_CONTINUOUS_QUERY_LISTENER_MAX_BUFFER_SIZE);

    /**
     * Transformer implementation for processing received remote events.
     * They are already transformed so we simply return transformed value for event.
     */
    private IgniteClosure<CacheEntryEvent<? extends K, ? extends V>, ?> returnValTrans =
        new IgniteClosure<>() {
            @Override public Object apply(CacheEntryEvent<? extends K, ? extends V> evt) {
                assert evt.getKey() == null;

                return evt.getValue();
            }
        };

    /** Cache name. */
    @Order(0)
    String cacheName;

    /** Topic for ordered messages. */
    @Marshalled("topicBytes")
    Object topic;

    /** Marshalled {@link #topic}. */
    @Order(1)
    byte[] topicBytes;

    /** P2P unmarshalling future. */
    protected volatile IgniteInternalFuture<Void> p2pUnmarshalFut = new GridFinishedFuture<>();

    /** Initialization future. */
    protected IgniteInternalFuture<Void> initFut;

    /** Local listener. */
    private CacheEntryUpdatedListener<K, V> locLsnr;

    /** Remote filter. */
    volatile CacheEntryEventSerializableFilter<K, V> rmtFilter;

    /** Deployable object for {@link #rmtFilter}. Is {@code null} if no external marsshalling used. */
    @Order(2)
    @Nullable volatile CacheContinuousQueryDeployableObject rmtFilterDep;

    /** Marshalled {@link #rmtFilter} if {@link #rmtFilterDep} is {@code null}. */
    @Order(3)
    @Nullable volatile byte[] rmtFilterBytes;

    /** Remote filter factory. */
    @Nullable volatile Factory<? extends CacheEntryEventFilter> rmtFilterFactory;

    /** Deployable object for {@link #rmtFilterFactory}. Is {@code null} if no external marsshalling used. */
    @Order(4)
    volatile CacheContinuousQueryDeployableObject rmtFilterFactoryDep;

    /** Marshalled {@link #rmtFilterFactory} if {@link #rmtFilterFactoryDep} is {@code null}. */
    @Order(5)
    @Nullable volatile byte[] rmtFilterFactoryBytes;

    /** Remote filter created by {@link #rmtFilterFactory}. */
    private CacheEntryEventFilter rmtFilterFromFactory;

    /** Event types for JCache API. */
    @Order(6)
    byte types;

    /** Remote transformer factory. */
    volatile Factory<? extends IgniteClosure<CacheEntryEvent<? extends K, ? extends V>, ?>> rmtTransFactory;

    /** Deployable object for {@link #rmtTransFactory}. Is {@code null} if no external marsshalling used. */
    @Order(7)
    volatile CacheContinuousQueryDeployableObject rmtTransFactoryDep;

    /** Marshalled {@link #rmtTransFactory} if {@link #rmtTransFactoryDep} is {@code null}. */
    @Order(8)
    @Nullable volatile byte[] rmtTransFactoryBytes;

    /** Remote transformer created by {@link #rmtTransFactory}. */
    private IgniteClosure<CacheEntryEvent<? extends K, ? extends V>, ?> rmtTrans;

    /** Local listener for transformed events. */
    private EventListener<?> locTransLsnr;

    /** Internal flag. */
    @Order(9)
    boolean internal;

    /** Notify existing flag. */
    @Order(10)
    boolean notifyExisting;

    /** Old value required flag. */
    @Order(11)
    boolean oldValRequired;

    /** Synchronous flag. */
    @Order(12)
    boolean sync;

    /** Ignore expired events flag. */
    @Order(13)
    boolean ignoreExpired;

    /** Task name hash code. */
    @Order(14)
    int taskHash;

    /** Whether to skip primary check for REPLICATED cache. */
    boolean skipPrimaryCheck;

    /** */
    private boolean locOnly;

    /** */
    @Order(15)
    boolean keepBinary;

    /** */
    private ConcurrentMap<Integer, CacheContinuousQueryPartitionRecovery> rcvs;

    /** */
    private ConcurrentMap<Integer, CacheContinuousQueryEventBuffer> entryBufs;

    /** */
    private CacheContinuousQueryAcknowledgeBuffer ackBuf;

    /** Keys with local events that wait in the async callback pool, and the number of these events. */
    private final ConcurrentMap<KeyCacheObject, Integer> locQueued = new ConcurrentHashMap<>();

    /** Partitions of a normal query with local events that wait in the async callback pool, and their numbers. */
    private final ConcurrentMap<Integer, Integer> locRetries = new ConcurrentHashMap<>();

    /** Locks of the local listener calls of a normal query, by partition. Taken only while a retry is pending. */
    private final ConcurrentMap<Integer, Object> locDeliveryLocks = new ConcurrentHashMap<>();

    /** */
    private int cacheId;

    /** */
    private volatile Map<Integer, Long> initUpdCntrs;

    /** */
    private volatile Map<UUID, Map<Integer, Long>> initUpdCntrsPerNode;

    /** */
    private volatile AffinityTopologyVersion initTopVer;

    /** */
    private volatile boolean nodeLeft;

    /** */
    private boolean ignoreClsNotFound;

    /** */
    boolean asyncCb;

    /** */
    private UUID nodeId;

    /** */
    private UUID routineId;

    /** Local update counters values on listener start. Used for skipping events fired before the listener start. */
    private volatile Map<Integer, Long> locInitUpdCntrs;

    /** */
    private GridKernalContext ctx;

    /** */
    private IgniteLogger log;

    /**
     * Empty constructor for serialization purposes.
     */
    public CacheContinuousQueryHandler() {
        // No-op.
    }

    /**
     * Constructor.
     *
     * @param cacheName Cache name.
     * @param topic Topic for ordered messages.
     * @param locLsnr Local listener.
     * @param rmtFilter Remote filter.
     * @param oldValRequired Old value required flag.
     * @param sync Synchronous flag.
     * @param ignoreExpired Ignore expired events flag.
     * @param ignoreClsNotFound Ignore class not found flag.
     */
    public CacheContinuousQueryHandler(
        String cacheName,
        Object topic,
        @Nullable CacheEntryUpdatedListener<K, V> locLsnr,
        @Nullable CacheEntryEventSerializableFilter<K, V> rmtFilter,
        boolean oldValRequired,
        boolean sync,
        boolean ignoreExpired,
        boolean ignoreClsNotFound) {
        assert topic != null;

        this.cacheName = cacheName;
        this.topic = topic;
        this.locLsnr = locLsnr;
        this.rmtFilter = rmtFilter;
        this.oldValRequired = oldValRequired;
        this.sync = sync;
        this.ignoreExpired = ignoreExpired;
        this.ignoreClsNotFound = ignoreClsNotFound;

        cacheId = CU.cacheId(cacheName);
    }

    /**
     * @param cacheName Cache name.
     * @param topic Topic for ordered messages.
     * @param locLsnr Local listener.
     * @param rmtFilterFactory Remote filter factory.
     * @param oldValRequired Old value required flag.
     * @param sync Synchronous flag.
     * @param ignoreExpired Ignore expired events flag.
     * @param ignoreClsNotFound Ignore class not found flag.
     * @param types Event types for JCache API, {@code null} for non-JCache queries.
     */
    public CacheContinuousQueryHandler(
        String cacheName,
        Object topic,
        @Nullable CacheEntryUpdatedListener<K, V> locLsnr,
        @Nullable Factory<? extends CacheEntryEventFilter<K, V>> rmtFilterFactory,
        boolean oldValRequired,
        boolean sync,
        boolean ignoreExpired,
        boolean ignoreClsNotFound,
        @Nullable Byte types) {
        this(cacheName,
            topic,
            locLsnr,
            null,
            oldValRequired,
            sync,
            ignoreExpired,
            ignoreClsNotFound);

        this.rmtFilterFactory = rmtFilterFactory;

        if (types != null) {
            assert types != 0;

            this.types = types;
        }
    }

    /**
     * @param cacheName Cache name.
     * @param topic Topic.
     * @param locTransLsnr Local listener of transformed events
     * @param rmtFilterFactory Remote filter factory.
     * @param rmtTransFactory Remote transformer factory.
     * @param oldValRequired OldValRequired flag.
     * @param sync Sync flag.
     * @param ignoreExpired IgnoreExpired flag.
     * @param ignoreClsNotFound IgnoreClassNotFoundException flag.
     */
    public CacheContinuousQueryHandler(
        String cacheName,
        Object topic,
        EventListener<?> locTransLsnr,
        @Nullable Factory<? extends CacheEntryEventFilter<K, V>> rmtFilterFactory,
        Factory<? extends IgniteClosure<CacheEntryEvent<? extends K, ? extends V>, ?>> rmtTransFactory,
        boolean oldValRequired,
        boolean sync,
        boolean ignoreExpired,
        boolean ignoreClsNotFound) {
        this(cacheName,
            topic,
            null,
            rmtFilterFactory,
            oldValRequired,
            sync,
            ignoreExpired,
            ignoreClsNotFound,
            null);

        assert rmtTransFactory != null;

        this.locTransLsnr = locTransLsnr;
        this.rmtTransFactory = rmtTransFactory;
    }

    /**
     * @param internal Internal query.
     */
    public void internal(boolean internal) {
        this.internal = internal;
    }

    /**
     * @return {@code True} if query is internal.
     */
    public boolean internal() {
        return internal;
    }

    /**
     * @param notifyExisting Notify existing.
     */
    public void notifyExisting(boolean notifyExisting) {
        this.notifyExisting = notifyExisting;
    }

    /** @return {@code True} if handler should obtain existing entries,{@code false} otherwise. */
    public boolean notifyExisting() {
        return notifyExisting;
    }

    /** @return {@code True} if old value required for handler, {@code false} otherwise. */
    public boolean oldValueRequired() {
        return oldValRequired;
    }

    /** @return Local listener. */
    public CacheEntryUpdatedListener<K, V> localListener() {
        return locLsnr;
    }

    /**
     * @param locOnly Local only.
     */
    public void localOnly(boolean locOnly) {
        this.locOnly = locOnly;
    }

    /**
     * @param taskHash Task hash.
     */
    public void taskNameHash(int taskHash) {
        this.taskHash = taskHash;
    }

    /**
     * @param skipPrimaryCheck Whether to skip primary check for REPLICATED cache.
     */
    public void skipPrimaryCheck(boolean skipPrimaryCheck) {
        this.skipPrimaryCheck = skipPrimaryCheck;
    }

    /** {@inheritDoc} */
    @Override public boolean isEvents() {
        return false;
    }

    /** {@inheritDoc} */
    @Override public boolean isMessaging() {
        return false;
    }

    /** {@inheritDoc} */
    @Override public boolean isQuery() {
        return true;
    }

    /** {@inheritDoc} */
    @Override public boolean keepBinary() {
        return keepBinary;
    }

    /**
     * @param keepBinary Keep binary flag.
     */
    public void keepBinary(boolean keepBinary) {
        this.keepBinary = keepBinary;
    }

    /** {@inheritDoc} */
    @Override public String cacheName() {
        return cacheName;
    }

    /** {@inheritDoc} */
    @Override public void updateCounters(AffinityTopologyVersion topVer, Map<UUID, Map<Integer, Long>> cntrsPerNode,
        Map<Integer, Long> cntrs) {
        initUpdCntrsPerNode = cntrsPerNode;
        initUpdCntrs = cntrs;
        initTopVer = topVer;
    }

    /** {@inheritDoc} */
    @Override public Map<Integer, Long> updateCounters() {
        return locInitUpdCntrs;
    }

    /** {@inheritDoc} */
    @Override public RegisterStatus register(final UUID nodeId, final UUID routineId, final GridKernalContext ctx)
        throws IgniteCheckedException {
        assert nodeId != null;
        assert routineId != null;
        assert ctx != null;

        if (locTransLsnr != null) {
            ctx.resource().injectGeneric(locTransLsnr);

            asyncCb = U.hasAnnotation(locTransLsnr, IgniteAsyncCallback.class);
        }

        initLocalListener(locLsnr, ctx);

        if (initFut == null) {
            initFut = p2pUnmarshalFut.chain(() -> {
                try {
                    p2pUnmarshalFut.get();

                    initRemoteFilter(getEventFilter0(), ctx);

                    IgniteClosure trans = getTransformer0();

                    if (trans != null)
                        ctx.resource().injectGeneric(trans);
                }
                catch (IgniteCheckedException | ExceptionInInitializerError e) {
                    throw new IgniteException("Failed to initialize a continuous query.", e);
                }

                return null;
            });
        }

        if (initFut.error() != null)
            throw new IgniteCheckedException("Failed to initialize a continuous query.", initFut.error());

        entryBufs = new ConcurrentHashMap<>();

        ackBuf = new CacheContinuousQueryAcknowledgeBuffer();

        rcvs = new ConcurrentHashMap<>();

        this.nodeId = nodeId;

        this.routineId = routineId;

        this.ctx = ctx;

        final boolean loc = nodeId.equals(ctx.localNodeId());

        assert !skipPrimaryCheck || loc;

        log = ctx.log(CU.CONTINUOUS_QRY_LOG_CATEGORY);

        CacheContinuousQueryListener<K, V> lsnr = new CacheContinuousQueryListener<K, V>() {
            @Override public void onBeforeRegister() {
                GridCacheContext<K, V> cctx = cacheContext(ctx);

                if (cctx != null)
                    cctx.topology().readLock();
            }

            @Override public void onAfterRegister() {
                GridCacheContext<K, V> cctx = cacheContext(ctx);

                if (cctx != null)
                    cctx.topology().readUnlock();
            }

            @Override public void onRegister() {
                GridCacheContext<K, V> cctx = cacheContext(ctx);

                if (cctx != null)
                    locInitUpdCntrs = toCountersMap(cctx.topology().localUpdateCounters(false));
            }

            @Override public boolean keepBinary() {
                return keepBinary;
            }

            @Override public void onEntryUpdated(final CacheContinuousQueryEvent<K, V> evt,
                boolean primary,
                final boolean recordIgniteEvt,
                GridDhtAtomicAbstractUpdateFuture fut) {
                if (ignoreExpired && evt.getEventType() == EXPIRED)
                    return;

                if (log.isDebugEnabled())
                    log.debug("Entry updated on affinity node [evt=" + evt + ", primary=" + primary + ']');

                final GridCacheContext<K, V> cctx = cacheContext(ctx);

                // Check that cache stopped.
                if (cctx == null)
                    return;

                // skipPrimaryCheck is set only when listen locally for replicated cache events.
                assert !skipPrimaryCheck || (cctx.isReplicated() && ctx.localNodeId().equals(nodeId));

                if (asyncCb) {
                    ContinuousQueryAsyncClosure clsr = new ContinuousQueryAsyncClosure(
                        primary,
                        evt,
                        recordIgniteEvt,
                        fut);

                    ctx.pools().asyncCallbackPool().execute(clsr, evt.partitionId());
                }
                else {
                    final boolean notify = filter(evt);

                    if (log.isDebugEnabled())
                        log.debug("Filter invoked for event [evt=" + evt + ", primary=" + primary
                            + ", notify=" + notify + ']');

                    if (primary || skipPrimaryCheck)
                        onEntryUpdate(evt, notify, loc, recordIgniteEvt);
                    else
                        handleBackupEntry(cctx, evt.entry());
                }
            }

            @Override public void onUnregister() {
                try {
                    CacheEntryEventFilter filter = getEventFilter();

                    if (filter instanceof PlatformContinuousQueryFilter)
                        ((PlatformContinuousQueryFilter)filter).onQueryUnregister();
                }
                catch (IgniteCheckedException e) {
                    if (log.isDebugEnabled()) {
                        log.debug("Failed to execute the onUnregister callback " +
                            "on the continuoue query listener. " +
                            "[nodeId=" + nodeId + ", routineId=" + routineId + ", cacheName=" + cacheName +
                            ", err=" + e + "]");
                    }
                }
            }

            @Override public void cleanupOnAck(Map<Integer, Long> updateCntrs) {
                for (Map.Entry<Integer, Long> e : updateCntrs.entrySet()) {
                    CacheContinuousQueryEventBuffer buf = entryBufs.get(e.getKey());

                    if (buf != null)
                        buf.cleanupOnAck(e.getValue());
                }
            }

            @Override public void flushOnExchangeDone(GridKernalContext ctx, AffinityTopologyVersion topVer) {
                assert topVer != null;

                try {
                    GridCacheContext<K, V> cctx = cacheContext(ctx);

                    ClusterNode node = ctx.discovery().node(nodeId);

                    for (Map.Entry<Integer, CacheContinuousQueryEventBuffer> bufE : entryBufs.entrySet()) {
                        CacheContinuousQueryEventBuffer buf = bufE.getValue();

                        Collection<CacheContinuousQueryEntry> entries = buf.flushOnExchange((cntr, filtered) ->
                            createFilteredEntry(cctx.cacheId(), bufE.getKey(), topVer, cntr, filtered));

                        if (entries == null || node == null)
                            continue;

                        for (CacheContinuousQueryEntry e : entries) {
                            e.markBackup();

                            if (!e.isFiltered())
                                prepareEntry(cctx, nodeId, e);
                        }

                        ctx.continuous().addBackupNotification(nodeId, routineId, entries, topic);
                    }
                }
                catch (IgniteCheckedException e) {
                    U.error(ctx.log(CU.CONTINUOUS_QRY_LOG_CATEGORY),
                        "Failed to send backup event notification to node: " + nodeId, e);
                }
            }

            @Override public void acknowledgeBackupOnTimeout(GridKernalContext ctx) {
                sendBackupAcknowledge(ackBuf.acknowledgeOnTimeout(), routineId, ctx);
            }

            @Override public void skipUpdateEvent(CacheContinuousQueryEvent<K, V> evt,
                AffinityTopologyVersion topVer, boolean primary) {
                assert evt != null;

                CacheContinuousQueryEntry e = evt.entry();

                e.markFiltered();

                onEntryUpdated(evt, primary, false, null);
            }

            @Override public CounterSkipContext skipUpdateCounter(final GridCacheContext cctx,
                @Nullable CounterSkipContext skipCtx,
                int part,
                long cntr,
                AffinityTopologyVersion topVer,
                boolean primary) {
                if (skipCtx == null)
                    skipCtx = new CounterSkipContext(part, cntr, topVer);

                if (loc) {
                    assert !locOnly;

                    final Collection<CacheEntryEvent<? extends K, ? extends V>> evts = handleEvent(ctx, skipCtx.entry());

                    if (!evts.isEmpty()) {
                        // The released events already hold the transformer result, as remote events do.
                        if (asyncCb) {
                            ctx.pools().asyncCallbackPool().execute(
                                () -> notifyLocalListener(evts, returnValTrans), part);
                        }
                        else
                            skipCtx.addProcessClosure(() -> notifyLocalListener(evts, returnValTrans));
                    }

                    return skipCtx;
                }

                CacheContinuousQueryEventBuffer buf = partitionBuffer(cctx, part);

                final Object entryOrList = buf.processEntry(skipCtx.entry(), !primary);

                if (entryOrList != null) {
                    skipCtx.addProcessClosure(new Runnable() {
                        @Override public void run() {
                            try {
                                ctx.continuous().addNotification(nodeId,
                                    routineId,
                                    entryOrList,
                                    topic,
                                    false,
                                    true);
                            }
                            catch (ClusterTopologyCheckedException ex) {
                                if (log.isDebugEnabled())
                                    log.debug("Failed to send event notification to node, node left cluster " +
                                        "[node=" + nodeId + ", err=" + ex + ']');
                            }
                            catch (IgniteCheckedException ex) {
                                U.error(ctx.log(CU.CONTINUOUS_QRY_LOG_CATEGORY),
                                    "Failed to send event notification to node: " + nodeId, ex);
                            }
                        }
                    });
                }

                return skipCtx;
            }

            @Override public void onPartitionEvicted(int part) {
                entryBufs.remove(part);
            }

            @Override public boolean oldValueRequired() {
                return oldValRequired;
            }

            @Override public boolean notifyExisting() {
                return notifyExisting;
            }

            private String taskName() {
                return ctx.security().enabled() ? ctx.task().resolveTaskName(taskHash) : null;
            }

            @Override public boolean isPrimaryOnly() {
                return locOnly && !skipPrimaryCheck;
            }

            @Override public boolean isLocalOnly() {
                return locOnly;
            }
        };

        CacheContinuousQueryManager mgr = manager(ctx);

        if (mgr == null)
            return RegisterStatus.DELAYED;

        RegisterStatus regStatus = mgr.registerListener(routineId, lsnr, internal);

        if (regStatus == RegisterStatus.REGISTERED)
            initFut.listen(this::sendQueryExecutedEvent);

        return regStatus;
    }

    /**
     * Fires continuous query execution event.
     * @see org.apache.ignite.events.EventType#EVT_CACHE_QUERY_EXECUTED
     */
    private void sendQueryExecutedEvent() {
        GridCacheContext<K, V> cctx = cacheContext(ctx);

        CacheEntryEventFilter filter;
        try {
            filter = getEventFilter();
        }
        catch (IgniteCheckedException e) {
            if (log.isDebugEnabled()) {
                log.debug("Failed to trigger the continuoue query executed event. " +
                    "[routineId=" + routineId + ", cacheName=" + cacheName + ", err=" + e + "]");
            }

            return;
        }

        if (cctx != null && cctx.events().isRecordable(EVT_CACHE_QUERY_EXECUTED)) {
            //noinspection unchecked
            ctx.event().record(new CacheQueryExecutedEvent<K, V>(
                ctx.discovery().localNode(),
                "Continuous query executed.",
                EVT_CACHE_QUERY_EXECUTED,
                CacheQueryType.CONTINUOUS.name(),
                cacheName,
                null,
                null,
                null,
                filter instanceof CacheEntryEventSerializableFilter ?
                    (CacheEntryEventSerializableFilter)filter : null,
                null,
                nodeId,
                taskName()
            ));
        }
    }

    /**
     * Performs resource injection and checks asynchrony for the provided local listener.
     *
     * @param lsnr Local listener.
     * @param ctx Kernal context.
     * @throws IgniteCheckedException If failed to perform resource injection.
     */
    private void initLocalListener(CacheEntryListener lsnr, GridKernalContext ctx) throws IgniteCheckedException {
        if (lsnr != null) {
            CacheEntryListener impl =
                lsnr instanceof JCacheQueryLocalListener
                    ? ((JCacheQueryLocalListener)lsnr).impl
                    : lsnr;

            ctx.resource().injectGeneric(impl);

            asyncCb = U.hasAnnotation(impl, IgniteAsyncCallback.class);
        }
    }

    /**
     * Performs resource injection and checks asynchrony for the provided remote filter.
     *
     * @param filter Remote filter.
     * @param ctx Kernal context.
     * @throws IgniteCheckedException If failed to perform resource injection.
     */
    protected void initRemoteFilter(CacheEntryEventFilter filter, GridKernalContext ctx) throws IgniteCheckedException {
        CacheEntryEventFilter impl =
            filter instanceof JCacheQueryRemoteFilter
                ? ((JCacheQueryRemoteFilter)filter).impl
                : filter;

        if (impl != null) {
            ctx.resource().injectGeneric(impl);

            if (!asyncCb)
                asyncCb = U.hasAnnotation(impl, IgniteAsyncCallback.class);
        }
    }

    /**
     * @return Cache entry event filter.
     *
     * @throws IgniteCheckedException If P2P unmarshalling failed.
     */
    public CacheEntryEventFilter getEventFilter() throws IgniteCheckedException {
        initFut.get();

        return getEventFilter0();
    }

    /**
     * Returns an event filter without waiting on the unmarshalling future.
     *
     * @return Cache entry event filter.
     */
    protected CacheEntryEventFilter getEventFilter0() {
        if (rmtFilterFactory != null) {
            if (rmtFilterFromFactory == null) {
                rmtFilterFromFactory = rmtFilterFactory.create();

                if (types != 0)
                    rmtFilterFromFactory = new JCacheQueryRemoteFilter(rmtFilterFromFactory, types);
            }

            return rmtFilterFromFactory;
        }

        return rmtFilter;
    }

    /**
     * @return Cache entry event transformer.
     */
    @Nullable public IgniteClosure<CacheEntryEvent<? extends K, ? extends V>, ?> getTransformer() throws IgniteCheckedException {
        initFut.get();

        return getTransformer0();
    }

    /**
     * @return Cache entry event transformer.
     */
    public IgniteClosure<CacheEntryEvent<? extends K, ? extends V>, ?> getTransformer0() {
        if (rmtTrans == null && rmtTransFactory != null)
            rmtTrans = rmtTransFactory.create();

        return rmtTrans;
    }

    /**
     * @return Local listener of transformed events.
     */
    @Nullable public EventListener<?> localTransformedEventListener() {
        return locTransLsnr;
    }

    /**
     * @param cctx Context.
     * @param nodeId ID of the node that started routine.
     * @param entry Entry.
     * @throws IgniteCheckedException In case of error.
     */
    private void prepareEntry(GridCacheContext cctx, UUID nodeId, CacheContinuousQueryEntry entry)
        throws IgniteCheckedException {
        if (cctx.kernalContext().config().isPeerClassLoadingEnabled() && cctx.discovery().node(nodeId) != null)
            cctx.deploy().prepare(entry);
    }

    /**
     * @param ctx Context.
     * @throws IgniteCheckedException In case of error.
     */
    void waitTopologyFuture(GridKernalContext ctx) throws IgniteCheckedException {
        AffinityTopologyVersion topVer = initTopVer;

        cacheContext(ctx).shared().exchange().affinityReadyFuture(topVer).get();

        for (int partId = 0; partId < cacheContext(ctx).affinity().partitions(); partId++)
            getOrCreatePartitionRecovery(ctx, partId, topVer);
    }

    /** {@inheritDoc} */
    @Override public void unregister(UUID routineId, GridKernalContext ctx) {
        assert routineId != null;
        assert ctx != null;

        GridCacheAdapter<K, V> cache = ctx.cache().internalCache(cacheName);

        if (cache != null)
            cache.context().continuousQueries().unregisterListener(internal, routineId);
    }

    /**
     * @param ctx Kernal context.
     * @return Continuous query manager.
     */
    private CacheContinuousQueryManager manager(GridKernalContext ctx) {
        GridCacheContext<K, V> cacheCtx = cacheContext(ctx);

        return cacheCtx == null ? null : cacheCtx.continuousQueries();
    }

    /** {@inheritDoc} */
    @SuppressWarnings("unchecked")
    @Override public void notifyCallback(final UUID nodeId,
        final UUID routineId,
        Collection<?> objs,
        final GridKernalContext ctx) {
        assert nodeId != null;
        assert routineId != null;
        assert objs != null;
        assert ctx != null;

        if (objs.isEmpty())
            return;

        if (asyncCb) {
            final List<CacheContinuousQueryEntry> entries = objs instanceof List ? (List)objs : new ArrayList(objs);

            IgniteStripedThreadPoolExecutor asyncPool = ctx.pools().asyncCallbackPool();

            int threadId = asyncPool.threadId(entries.get(0).partition());

            int startIdx = 0;

            if (entries.size() != 1) {
                for (int i = 1; i < entries.size(); i++) {
                    int curThreadId = asyncPool.threadId(entries.get(i).partition());

                    // If all entries from one partition avoid creation new collections.
                    if (curThreadId == threadId)
                        continue;

                    final int i0 = i;
                    final int startIdx0 = startIdx;

                    asyncPool.execute(new Runnable() {
                        @Override public void run() {
                            notifyCallback0(nodeId, ctx, entries.subList(startIdx0, i0));
                        }
                    }, threadId);

                    startIdx = i0;
                    threadId = curThreadId;
                }
            }

            final int startIdx0 = startIdx;

            asyncPool.execute(new Runnable() {
                @Override public void run() {
                    notifyCallback0(nodeId, ctx,
                        startIdx0 == 0 ? entries : entries.subList(startIdx0, entries.size()));
                }
            }, threadId);
        }
        else
            notifyCallback0(nodeId, ctx, (Collection)objs);
    }

    /**
     * @param nodeId Node id.
     * @param ctx Kernal context.
     * @param entries Entries.
     */
    private void notifyCallback0(UUID nodeId,
        final GridKernalContext ctx,
        Collection<CacheContinuousQueryEntry> entries) {
        final GridCacheContext cctx = cacheContext(ctx);

        if (cctx == null) {
            IgniteLogger log = ctx.log(CU.CONTINUOUS_QRY_LOG_CATEGORY);

            if (log.isDebugEnabled())
                log.debug("Failed to notify callback, cache is not found: " + cacheId);

            return;
        }

        final Collection<CacheEntryEvent<? extends K, ? extends V>> entries0 = new ArrayList<>(entries.size());

        for (CacheContinuousQueryEntry e : entries) {
            GridCacheDeploymentManager depMgr = cctx.deploy();

            ClassLoader ldr = depMgr.globalLoader();

            try {
                if (ctx.config().isPeerClassLoadingEnabled()) {
                    GridDeploymentInfo depInfo = e.deployInfo();

                    if (depInfo != null) {
                        depMgr.p2pContext(
                            nodeId,
                            depInfo.classLoaderId(),
                            depInfo.userVersion(),
                            depInfo.deployMode(),
                            depInfo.participants()
                        );
                    }
                }

                CommunicationMarshalling.unmarshal(e, ctx, cctx.cacheObjectContext(), ldr);

                Collection<CacheEntryEvent<? extends K, ? extends V>> evts = handleEvent(ctx, e);

                if (evts != null && !evts.isEmpty())
                    entries0.addAll(evts);
            }
            catch (IgniteCheckedException ex) {
                if (ignoreClsNotFound)
                    assert internal;
                else
                    U.error(ctx.log(CU.CONTINUOUS_QRY_LOG_CATEGORY), "Failed to unmarshal entry.", ex);
            }
        }

        notifyLocalListener(entries0, returnValTrans);
    }

    /**
     * @param ctx Context.
     * @param e entry.
     * @return Entry collection.
     */
    private Collection<CacheEntryEvent<? extends K, ? extends V>> handleEvent(GridKernalContext ctx,
        CacheContinuousQueryEntry e) {
        assert e != null;

        GridCacheContext<K, V> cctx = cacheContext(ctx);

        IgniteCache<?, ?> cache = ctx.cache().jcache(cctx.name());

        // Initial query entry or evicted entry. These events should be fired immediately.
        if (internal || e.updateCounter() == -1L)
            return e.isFiltered() ? Collections.emptyList() : F.asList(new CacheContinuousQueryEvent<>(cache, cctx, e));

        CacheContinuousQueryPartitionRecovery rec = getOrCreatePartitionRecovery(ctx, e.partition(), e.topologyVersion());

        return rec.collectEntries(e, cctx, cache);
    }

    /**
     * @param evt Query event.
     * @return {@code True} if event passed filter otherwise {@code false}.
     */
    public boolean filter(CacheContinuousQueryEvent evt) {
        CacheContinuousQueryEntry entry = evt.entry();

        boolean notify = !entry.isFiltered();

        try {
            if (notify && getEventFilter() != null)
                notify = getEventFilter().evaluate(evt);
        }
        catch (NoClassDefFoundError e) {
            P2PClassLoadingIssues.rethrowDisarmedP2PClassLoadingFailure(e);
        }
        catch (Throwable e) {
            U.error(log, "CacheEntryEventFilter failed: " + e);
        }

        if (!notify)
            entry.markFiltered();

        return notify;
    }

    /**
     * @param evt Continuous query event.
     * @param notify Notify flag.
     * @param loc Listener deployed on this node.
     * @param recordIgniteEvt Record ignite event.
     */
    private void onEntryUpdate(CacheContinuousQueryEvent<K, V> evt,
        boolean notify, boolean loc, boolean recordIgniteEvt) {
        try {
            GridCacheContext<K, V> cctx = cacheContext(ctx);

            if (cctx == null)
                return;

            CacheContinuousQueryEntry entry = evt.entry();

            IgniteClosure<CacheEntryEvent<? extends K, ? extends V>, ?> trans = getTransformer();

            if (loc) {
                if (!locOnly) {
                    if (trans != null)
                        notifyLocalTransformedListener(evt, entry.isFiltered() ? null : transform(trans, evt), false);
                    else {
                        Collection<CacheEntryEvent<? extends K, ? extends V>> evts = handleEvent(ctx, entry);

                        notifyLocalListener(evts, null);
                    }

                    if (!internal && !skipPrimaryCheck)
                        sendBackupAcknowledge(ackBuf.onAcknowledged(entry), routineId, ctx);
                }
                else if (!entry.isFiltered()) {
                    if (trans != null)
                        notifyLocalOnlyTransformedListener(evt, transform(trans, evt));
                    else
                        notifyLocalListener(F.asList(evt), null);
                }
            }
            else {
                Object transVal = trans != null && !entry.isFiltered() ? transform(trans, evt) : null;

                notifyRemoteListener(cctx, evt, trans != null, transVal);
            }
        }
        catch (ClusterTopologyCheckedException ex) {
            if (log.isDebugEnabled())
                log.debug("Failed to send event notification to node, node left cluster " +
                    "[node=" + nodeId + ", err=" + ex + ']');
        }
        catch (IgniteCheckedException ex) {
            U.error(ctx.log(CU.CONTINUOUS_QRY_LOG_CATEGORY), "Failed to send event notification to node: " + nodeId, ex);
        }

        if (recordIgniteEvt && notify) {
            CacheEntryEventFilter filter;
            try {
                filter = getEventFilter();
            }
            catch (IgniteCheckedException e) {
                if (log.isDebugEnabled()) {
                    log.debug("Failed to trigger a continuous query event. " +
                        "[routineId=" + routineId + ", cacheName=" + cacheName + ", err=" + e + "]");
                }

                return;
            }

            //noinspection unchecked
            ctx.event().record(new CacheQueryReadEvent<K, V>(
                ctx.discovery().localNode(),
                "Continuous query executed.",
                EVT_CACHE_QUERY_OBJECT_READ,
                CacheQueryType.CONTINUOUS.name(),
                cacheName,
                null,
                null,
                null,
                filter instanceof CacheEntryEventSerializableFilter ?
                    (CacheEntryEventSerializableFilter)filter : null,
                null,
                nodeId,
                taskName(),
                evt.getKey(),
                evt.getValue(),
                evt.getOldValue(),
                null
            ));
        }
    }

    /**
     * Converts the event for the listener on another node and sends it.
     *
     * @param cctx Cache context.
     * @param evt Event.
     * @param transformed Whether the query has a transformer.
     * @param transVal Transformer result.
     */
    private void notifyRemoteListener(GridCacheContext<K, V> cctx, CacheContinuousQueryEvent<K, V> evt,
        boolean transformed, @Nullable Object transVal) {
        try {
            CacheContinuousQueryEntry entry = evt.entry();

            if (!entry.isFiltered()) {
                if (transformed) {
                    try {
                        entry = transformToEntry(transVal, evt, false);
                    }
                    catch (UnregisteredClassException | UnregisteredBinaryTypeException ex) {
                        // Registration is not allowed under the topology lock, so retry in the async callback pool.
                        ctx.pools().asyncCallbackPool().execute(
                            () -> notifyRemoteListener(cctx, evt, true, transVal),
                            evt.partitionId());

                        return;
                    }
                }

                prepareEntry(cctx, nodeId, entry);
            }

            Object entryOrList = handleEntry(cctx, entry);

            if (entryOrList != null) {
                if (log.isDebugEnabled())
                    log.debug("Send the following event to listener: " + entryOrList);

                ctx.continuous().addNotification(nodeId, routineId, entryOrList, topic, sync, true);
            }
        }
        catch (ClusterTopologyCheckedException ex) {
            if (log.isDebugEnabled())
                log.debug("Failed to send event notification to node, node left cluster " +
                    "[node=" + nodeId + ", err=" + ex + ']');
        }
        catch (Exception ex) {
            U.error(ctx.log(CU.CONTINUOUS_QRY_LOG_CATEGORY), "Failed to send event notification to node: " + nodeId, ex);
        }
    }

    /**
     * Converts a local event the same way as an event from another node and passes it through the same ordering step.
     * If the class of the transformer result is not registered yet, the event is retried in the async callback pool.
     * The later events of the partition do not wait for the retry: the ordering step holds them back until the retried
     * event arrives, as it does on the node of a remote listener.
     * <p>
     * The later events of the retried key are queued behind it in the same pool stripe, as for a local-only query.
     * Events with no update counter, such as expired ones, skip the ordering step, so only this queue keeps them in
     * order with the other events of the key.
     * <p>
     * The retried event gets the events of the partition that waited for it and delivers them all. While a retry
     * of the partition is pending, the listener calls of the partition are made under a lock, so that the update
     * threads do not deliver later events of the same keys before them. Otherwise the listener is called with no lock.
     *
     * @param evt Event.
     * @param transVal Transformer result.
     * @param queued {@code True} if the event is delivered from the async callback pool.
     */
    private void notifyLocalTransformedListener(
        CacheContinuousQueryEvent<K, V> evt,
        @Nullable Object transVal,
        boolean queued
    ) {
        int part = evt.partitionId();

        KeyCacheObject key = evt.entry().key();

        // True while this call holds a count of the key in locQueued and of the partition in locRetries.
        boolean holdsRetry = queued;

        try {
            // Counted in one step, so that the pool thread cannot remove the key between the check and the count.
            if (!holdsRetry && locQueued.computeIfPresent(key, (k, cnt) -> cnt + 1) != null) {
                locRetries.merge(part, 1, Integer::sum);

                holdsRetry = true;

                queueLocalTransformedEvent(evt, transVal);

                holdsRetry = false; // Passed to the queued call.

                return;
            }

            CacheContinuousQueryEntry entry = evt.entry();

            if (!entry.isFiltered()) {
                try {
                    entry = transformToEntry(transVal, evt, true);
                }
                catch (UnregisteredClassException | UnregisteredBinaryTypeException ex) {
                    if (!holdsRetry) {
                        locQueued.merge(key, 1, Integer::sum);
                        locRetries.merge(part, 1, Integer::sum);

                        holdsRetry = true;
                    }

                    // Registration is not allowed under the topology lock, so retry in the async callback pool.
                    queueLocalTransformedEvent(evt, transVal);

                    holdsRetry = false; // Passed to the retry.

                    return;
                }
            }

            if (!holdsRetry && !locRetries.containsKey(part)) {
                notifyLocalListener(handleEvent(ctx, entry), returnValTrans);

                return;
            }

            // The lock is taken after the conversion, so no thread waits for a registration under it.
            synchronized (locDeliveryLocks.computeIfAbsent(part, p -> new Object())) {
                notifyLocalListener(handleEvent(ctx, entry), returnValTrans);
            }
        }
        catch (Exception ex) {
            U.error(ctx.log(CU.CONTINUOUS_QRY_LOG_CATEGORY), "Failed to notify local listener.", ex);
        }
        finally {
            if (holdsRetry) {
                onLocalEventDone(key);

                locRetries.computeIfPresent(part, (p, cnt) -> cnt == 1 ? null : cnt - 1);
            }
        }
    }

    /**
     * Delivers a local event of a normal query from the async callback pool, after the events of its partition that
     * were queued before it.
     *
     * @param evt Event.
     * @param transVal Transformer result.
     */
    private void queueLocalTransformedEvent(CacheContinuousQueryEvent<K, V> evt, @Nullable Object transVal) {
        ctx.pools().asyncCallbackPool().execute(
            () -> notifyLocalTransformedListener(evt, transVal, true), evt.partitionId());
    }

    /**
     * Delivers an event of a local-only query. Such a query has no ordering step: the events of a key keep their order
     * because the listener is called under the entry lock. While earlier events of the key wait in the async callback
     * pool for their class registration, the event is queued behind them. Events of other keys are delivered at once.
     *
     * @param evt Event.
     * @param transVal Transformer result.
     */
    private void notifyLocalOnlyTransformedListener(CacheContinuousQueryEvent<K, V> evt, @Nullable Object transVal) {
        KeyCacheObject key = evt.entry().key();

        // Counted in one step, so that the pool thread cannot remove the key between the check and the count.
        if (locQueued.computeIfPresent(key, (k, cnt) -> cnt + 1) == null) {
            try {
                notifyLocalListener(F.asList(transformedEvent(evt, transVal)), returnValTrans);

                return;
            }
            catch (UnregisteredClassException | UnregisteredBinaryTypeException ignored) {
                // Registration is not allowed under the topology lock, so retry in the async callback pool.
            }
            catch (Exception ex) {
                U.error(ctx.log(CU.CONTINUOUS_QRY_LOG_CATEGORY), "Failed to notify local listener.", ex);

                return;
            }

            locQueued.merge(key, 1, Integer::sum);
        }

        try {
            ctx.pools().asyncCallbackPool().execute(() -> {
                try {
                    notifyLocalListener(F.asList(transformedEvent(evt, transVal)), returnValTrans);
                }
                catch (Exception ex) {
                    U.error(ctx.log(CU.CONTINUOUS_QRY_LOG_CATEGORY), "Failed to notify local listener.", ex);
                }
                finally {
                    onLocalEventDone(key);
                }
            }, evt.partitionId());
        }
        catch (Exception ex) {
            onLocalEventDone(key);

            U.error(ctx.log(CU.CONTINUOUS_QRY_LOG_CATEGORY), "Failed to notify local listener.", ex);
        }
    }

    /**
     * Uncounts a queued local event and forgets the key after its last one.
     *
     * @param key Key.
     */
    private void onLocalEventDone(KeyCacheObject key) {
        locQueued.computeIfPresent(key, (k, cnt) -> cnt == 1 ? null : cnt - 1);
    }

    /**
     * @param evt Event.
     * @param transVal Transformer result.
     * @return Event that holds the transformer result, as an event from another node does.
     */
    private CacheContinuousQueryEvent<K, V> transformedEvent(CacheContinuousQueryEvent<K, V> evt,
        @Nullable Object transVal) {
        CacheContinuousQueryEntry entry = transformToEntry(transVal, evt, true);

        return new CacheContinuousQueryEvent<>(evt.getSource(), cacheContext(ctx), entry);
    }

    /**
     * Notifies local listener.
     *
     * @param evts Events.
     * @param trans Transformer
     */
    private void notifyLocalListener(Collection<CacheEntryEvent<? extends K, ? extends V>> evts,
        @Nullable IgniteClosure<CacheEntryEvent<? extends K, ? extends V>, ?> trans) {
        EventListener locTransLsnr = localTransformedEventListener();

        assert locLsnr == null || locTransLsnr == null;

        if (F.isEmpty(evts))
            return;

        try {
            if (locLsnr != null)
                locLsnr.onUpdated(evts);

            if (locTransLsnr != null)
                locTransLsnr.onUpdated(transform(trans, evts));
        }
        catch (Throwable e) {
            log.warning("Failed to invoke continues query listener", e);
        }
    }

    /**
     * @return Task name.
     */
    private String taskName() {
        return ctx.security().enabled() ? ctx.task().resolveTaskName(taskHash) : null;
    }

    /** {@inheritDoc} */
    @Override public void onClientDisconnected() {
        if (internal)
            return;

        for (CacheContinuousQueryPartitionRecovery rec : rcvs.values())
            rec.resetTopologyCache();
    }

    /**
     * @param ctx Context.
     * @param partId Partition id.
     * @param topVer Topology version for current operation.
     * @return Partition recovery.
     */
    @NotNull private CacheContinuousQueryPartitionRecovery getOrCreatePartitionRecovery(GridKernalContext ctx,
        int partId,
        AffinityTopologyVersion topVer) {
        assert topVer != null && topVer.topologyVersion() > 0 : topVer;

        CacheContinuousQueryPartitionRecovery rec = rcvs.get(partId);

        if (rec == null) {
            Long partCntr = null;

            Map<UUID, Map<Integer, Long>> initUpdCntrsPerNode = this.initUpdCntrsPerNode;

            if (initUpdCntrsPerNode != null) {
                GridCacheContext<K, V> cctx = cacheContext(ctx);

                GridCacheAffinityManager aff = cctx.affinity();

                for (ClusterNode node : aff.nodesByPartition(partId, topVer)) {
                    Map<Integer, Long> map = initUpdCntrsPerNode.get(node.id());

                    if (map != null) {
                        partCntr = map.get(partId);

                        break;
                    }
                }
            }
            else if (initUpdCntrs != null)
                partCntr = initUpdCntrs.get(partId);

            Long partCntr0 = partCntr;
            CacheContinuousQueryPartitionRecovery oldRec = rcvs.computeIfAbsent(partId, k ->
                    new CacheContinuousQueryPartitionRecovery(ctx.log(CU.CONTINUOUS_QRY_LOG_CATEGORY), topVer, partCntr0));

            if (oldRec != null)
                rec = oldRec;
        }

        return rec;
    }

    /**
     * @param cctx Cache context.
     * @param e Entry.
     */
    private void handleBackupEntry(final GridCacheContext cctx, CacheContinuousQueryEntry e) {
        if (internal || e.updateCounter() == -1L || nodeLeft) // Skip internal query and expire entries.
            return;

        CacheContinuousQueryEventBuffer buf = partitionBuffer(cctx, e.partition());

        buf.processEntry(e, true);
    }

    /**
     * @param cctx Cache context.
     * @param e Entry.
     * @return Entry.
     */
    private Object handleEntry(final GridCacheContext cctx, CacheContinuousQueryEntry e) {
        assert e != null;
        assert entryBufs != null;

        if (internal) {
            if (e.isFiltered())
                return null;
            else
                return e;
        }

        // Initial query entry. This events should be fired immediately.
        // A filtered one carries nothing but a counter the receiver discards, so it is not sent at all.
        if (e.updateCounter() == -1L)
            return e.isFiltered() ? null : e;

        CacheContinuousQueryEventBuffer buf = partitionBuffer(cctx, e.partition());

        return buf.processEntry(e, false);
    }

    /**
     * @param cctx Cache context.
     * @param partId Partition id.
     * @return Event buffer.
     */
    CacheContinuousQueryEventBuffer partitionBuffer(GridCacheContext<?, ?> cctx, int partId) {
        return entryBufs.computeIfAbsent(partId,
            id -> new CacheContinuousQueryEventBuffer((backup) -> {
                GridDhtLocalPartition locPart = cctx.topology().localPartition(id, null, false);

                if (locPart == null)
                    return -1L;

                // Use HWM for primary, LWM for backup.
                return backup > 0 ? locPart.updateCounter() : locPart.reservedCounter();
            }, ctx.log(CU.CONTINUOUS_QRY_LOG_CATEGORY)));
    }

    /** {@inheritDoc} */
    @Override public void flushOnNodeLeft() {
        nodeLeft = true;

        for (CacheContinuousQueryEventBuffer buf : entryBufs.values())
            buf.flushOnExchange(null);
    }

    /** {@inheritDoc} */
    @Override public void p2pMarshal(GridKernalContext ctx) throws IgniteCheckedException {
        assert ctx != null;
        assert ctx.config().isPeerClassLoadingEnabled();

        // TODO : Remove this check after https://issues.apache.org/jira/browse/IGNITE-28945
        if (rmtFilterDep != null || rmtFilterFactoryDep != null || rmtTransFactoryDep != null)
            return;

        /**
         * Some filters, factories might be an Ignite-internals and do not require external marshaling. But there is no
         * quarantine that a user-defuned class is not included in a wrap like {@link SecurityAwareFilter}. Hence, we always
         * externally-marshall here.
         */
        if (rmtFilter != null)
            rmtFilterDep = new CacheContinuousQueryDeployableObject(rmtFilter, ctx);

        if (rmtFilterFactory != null)
            rmtFilterFactoryDep = new CacheContinuousQueryDeployableObject(rmtFilterFactory, ctx);

        if (rmtTransFactory != null)
            rmtTransFactoryDep = new CacheContinuousQueryDeployableObject(rmtTransFactory, ctx);
    }

    /** {@inheritDoc} */
    @Override public void marshal(Marshaller marsh) throws IgniteCheckedException {
        if (rmtFilter != null && rmtFilterDep == null)
            rmtFilterBytes = marsh.marshal(rmtFilter);

        if (rmtFilterFactory != null && rmtFilterFactoryDep == null)
            rmtFilterFactoryBytes = marsh.marshal(rmtFilterFactory);

        if (rmtTransFactory != null && rmtTransFactoryDep == null)
            rmtTransFactoryBytes = marsh.marshal(rmtTransFactory);
    }

    /** {@inheritDoc} */
    @Override public void unmarshal(Marshaller marsh, ClassLoader clsLdr) throws IgniteCheckedException {
        if (rmtFilterBytes != null && rmtFilterDep == null)
            rmtFilter = marsh.unmarshal(rmtFilterBytes, clsLdr);

        if (rmtFilterFactoryBytes != null && rmtFilterFactoryDep == null)
            rmtFilterFactory = marsh.unmarshal(rmtFilterFactoryBytes, clsLdr);

        if (rmtTransFactoryBytes != null && rmtTransFactoryDep == null)
            rmtTransFactory = marsh.unmarshal(rmtTransFactoryBytes, clsLdr);

        if (rmtFilterDep != null || rmtFilterFactoryDep != null || rmtTransFactoryDep != null)
            p2pUnmarshalFut = new GridFutureAdapter<>();

        cacheId = CU.cacheId(cacheName);
    }

    /** {@inheritDoc} */
    @Override public void p2pUnmarshal(UUID nodeId, GridKernalContext ctx) throws IgniteCheckedException {
        assert nodeId != null;
        assert ctx != null;
        assert ctx.config().isPeerClassLoadingEnabled();

        // TODO : Remove this check after https://issues.apache.org/jira/browse/IGNITE-28945
        if (rmtFilter != null || rmtFilterFactory != null || rmtTransFactory != null)
            return;

        try {
            if (rmtFilterDep != null)
                rmtFilter = rmtFilterDep.unmarshal(nodeId, ctx);

            if (rmtFilterFactoryDep != null)
                rmtFilterFactory = rmtFilterFactoryDep.unmarshal(nodeId, ctx);

            if (rmtTransFactoryDep != null)
                rmtTransFactory = rmtTransFactoryDep.unmarshal(nodeId, ctx);

            if (!p2pUnmarshalFut.isDone())
                ((GridFutureAdapter)p2pUnmarshalFut).onDone();
        }
        catch (IgniteCheckedException e) {
            ((GridFutureAdapter<?>)p2pUnmarshalFut).onDone(e);

            throw e;
        }
        catch (ExceptionInInitializerError e) {
            IgniteCheckedException err = new IgniteCheckedException("Failed to unmarshal deployable object.", e);

            ((GridFutureAdapter<?>)p2pUnmarshalFut).onDone(err);

            throw err;
        }
    }

    /** {@inheritDoc} */
    @Override public GridContinuousBatch createBatch() {
        return new GridContinuousQueryBatch();
    }

    /** {@inheritDoc} */
    @Override public void onBatchAcknowledged(final UUID routineId,
        GridContinuousBatch batch,
        final GridKernalContext ctx) {
        sendBackupAcknowledge(ackBuf.onAcknowledged(batch), routineId, ctx);
    }

    /**
     * @param t Acknowledge information.
     * @param routineId Routine ID.
     * @param ctx Context.
     */
    private void sendBackupAcknowledge(final IgniteBiTuple<Map<Integer, Long>, Set<AffinityTopologyVersion>> t,
        final UUID routineId,
        final GridKernalContext ctx) {
        if (t != null) {
            ctx.closure().runLocalSafe(new GridPlainRunnable() {
                @Override public void run() {
                    GridCacheContext<K, V> cctx = cacheContext(ctx);

                    CacheContinuousQueryBatchAck msg = new CacheContinuousQueryBatchAck(cctx.cacheId(),
                        routineId,
                        t.get1());

                    Set<UUID> sentToNodes = t.get2().size() > 1 ? new HashSet<>() : null;

                    for (AffinityTopologyVersion topVer : t.get2()) {
                        if (topVer == null)
                            topVer = AffinityTopologyVersion.NONE;

                        try {
                            for (ClusterNode node : ctx.discovery().cacheGroupAffinityNodes(cctx.groupId(), topVer)) {
                                if (!node.isLocal()) {
                                    // Try to send the same message only once per node.
                                    if (sentToNodes != null && !sentToNodes.add(node.id()))
                                        continue;

                                    try {
                                        cctx.io().send(node, msg, GridIoPolicy.SYSTEM_POOL);
                                    }
                                    catch (ClusterTopologyCheckedException ignored) {
                                        IgniteLogger log = ctx.log(CU.CONTINUOUS_QRY_LOG_CATEGORY);

                                        if (log.isDebugEnabled())
                                            log.debug("Failed to send acknowledge message, node left " +
                                                "[msg=" + msg + ", node=" + node + ']');
                                    }
                                    catch (IgniteCheckedException e) {
                                        IgniteLogger log = ctx.log(CU.CONTINUOUS_QRY_LOG_CATEGORY);

                                        U.error(log, "Failed to send acknowledge message " +
                                            "[msg=" + msg + ", node=" + node + ']', e);
                                    }
                                }
                            }
                        }
                        catch (Throwable t) {
                            U.warn(log, "Failed to send acknowledge message [msg=" + msg +
                                ", topVer=" + topVer + ']', t);

                            throw t;
                        }
                    }
                }
            });
        }
    }

    /** {@inheritDoc} */
    @Nullable @Override public Object orderedTopic() {
        return topic;
    }

    /** {@inheritDoc} */
    @Override public GridContinuousHandler clone() {
        try {
            return (GridContinuousHandler)super.clone();
        }
        catch (CloneNotSupportedException e) {
            throw new IllegalStateException(e);
        }
    }

    /** {@inheritDoc} */
    @Override public String toString() {
        return S.toString(CacheContinuousQueryHandler.class, this);
    }

    /**
     * @param ctx Kernal context.
     * @return Cache context.
     */
    private GridCacheContext<K, V> cacheContext(GridKernalContext ctx) {
        assert ctx != null;

        return ctx.cache().<K, V>context().cacheContext(cacheId);
    }

    /**
     *
     */
    private class ContinuousQueryAsyncClosure implements Runnable {
        /** */
        private final CacheContinuousQueryEvent<K, V> evt;

        /** */
        private final boolean primary;

        /** */
        private final boolean recordIgniteEvt;

        /** */
        private final IgniteInternalFuture<?> fut;

        /**
         * @param primary Primary flag.
         * @param evt Event.
         * @param recordIgniteEvt Fired event.
         * @param fut Dht future.
         */
        ContinuousQueryAsyncClosure(
            boolean primary,
            CacheContinuousQueryEvent<K, V> evt,
            boolean recordIgniteEvt,
            IgniteInternalFuture<?> fut) {
            this.primary = primary;
            this.evt = evt;
            this.recordIgniteEvt = recordIgniteEvt;
            this.fut = fut;
        }

        /** {@inheritDoc} */
        @Override public void run() {
            final boolean notify = filter(evt);

            if (primary || skipPrimaryCheck) {
                if (fut == null) {
                    onEntryUpdate(evt, notify, nodeId.equals(ctx.localNodeId()), recordIgniteEvt);

                    return;
                }

                if (fut.isDone()) {
                    if (fut.error() != null)
                        evt.entry().markFiltered();

                    onEntryUpdate(evt, notify, nodeId.equals(ctx.localNodeId()), recordIgniteEvt);
                }
                else {
                    fut.listen(new CI1<IgniteInternalFuture<?>>() {
                        @Override public void apply(IgniteInternalFuture<?> f) {
                            if (f.error() != null)
                                evt.entry().markFiltered();

                            ctx.pools().asyncCallbackPool().execute(new Runnable() {
                                @Override public void run() {
                                    onEntryUpdate(evt, notify, nodeId.equals(ctx.localNodeId()), recordIgniteEvt);
                                }
                            }, evt.entry().partition());
                        }
                    });
                }
            }
            else
                handleBackupEntry(cacheContext(ctx), evt.entry());
        }

        /** {@inheritDoc} */
        @Override public String toString() {
            return S.toString(ContinuousQueryAsyncClosure.class, this);
        }
    }

    /**
     * @param trans Transformer.
     * @param evts Source events.
     * @return Collection of transformed values.
     */
    private Iterable transform(final IgniteClosure<CacheEntryEvent<? extends K, ? extends V>, ?> trans,
        Collection<CacheEntryEvent<? extends K, ? extends V>> evts) {
        final Iterator<CacheEntryEvent<? extends K, ? extends V>> iter = evts.iterator();

        return new Iterable() {
            @NotNull @Override public Iterator iterator() {
                return new Iterator() {
                    @Override public boolean hasNext() {
                        return iter.hasNext();
                    }

                    @Override public Object next() {
                        return transform(trans, iter.next());
                    }
                };
            }
        };
    }

    /**
     * Creates an entry that holds the transformer result instead of the event data.
     *
     * @param transVal Transformer result.
     * @param evt Event to transform.
     * @param loc Whether the listener is on this node.
     * @return Entry contains only transformed data if transformer exists.
     * @see #getTransformer()
     */
    private CacheContinuousQueryEntry transformToEntry(@Nullable Object transVal,
        CacheContinuousQueryEvent<? extends K, ? extends V> evt, boolean loc) {
        CacheObject cacheObj = transformedCacheObject(transVal, evt, loc);

        EventType type = evt.entry().eventType();

        CacheObject oldVal;
        CacheObject newVal;

        if (type == EXPIRED || type == REMOVED) {
            newVal = null;
            oldVal = cacheObj;
        }
        else {
            newVal = cacheObj;
            oldVal = null;
        }

        return new CacheContinuousQueryEntry(evt.entry().cacheId(),
            evt.entry().eventType(),
            null,
            newVal,
            oldVal,
            evt.entry().isKeepBinary(),
            evt.entry().partition(),
            evt.entry().updateCounter(),
            evt.entry().topologyVersion(),
            evt.entry().flags());
    }

    /**
     * Wraps the transformer result into a cache object. It is serialized only when the event goes to another node or
     * the query keeps binary, so a local listener of other queries gets the result without a copy.
     *
     * @param transVal Transformer result.
     * @param evt Event to transform.
     * @param loc Whether the listener is on this node.
     * @return Cache object with the transformer result.
     */
    @Nullable private CacheObject transformedCacheObject(@Nullable Object transVal,
        CacheContinuousQueryEvent<? extends K, ? extends V> evt, boolean loc) {
        if (transVal == null)
            return null;

        if (!loc || evt.entry().isKeepBinary())
            return cacheContext(ctx).toCacheObject(transVal);

        // A BinaryObject result is a cache object already, and the listener gets it deserialized.
        return transVal instanceof CacheObject ? (CacheObject)transVal : new CacheObjectImpl(transVal, null);
    }

    /**
     * @param trans Transformer.
     * @param evt Event.
     * @return Transformed value.
     */
    private Object transform(IgniteClosure<CacheEntryEvent<? extends K, ? extends V>, ?> trans,
        CacheEntryEvent<? extends K, ? extends V> evt) {
        assert trans != null;

        Object transVal = null;

        try {
            transVal = trans.apply(evt);
        }
        catch (NoClassDefFoundError e) {
            P2PClassLoadingIssues.rethrowDisarmedP2PClassLoadingFailure(e);
        }
        catch (Throwable e) {
            U.error(log, "Failed to transform entry", e);
        }

        return transVal;
    }

    /** */
    Map<Integer, CacheContinuousQueryEventBuffer> partitionContinuesQueryEntryBuffers() {
        return Collections.unmodifiableMap(entryBufs);
    }
}

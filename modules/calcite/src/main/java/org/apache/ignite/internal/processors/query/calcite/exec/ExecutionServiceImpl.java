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

package org.apache.ignite.internal.processors.query.calcite.exec;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.cache.processor.EntryProcessorResult;
import com.google.common.primitives.UnsignedBytes;
import org.apache.calcite.plan.Context;
import org.apache.calcite.plan.Contexts;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.core.TableModify;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.sql.SqlInsert;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.tools.FrameworkConfig;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.cache.CacheEntry;
import org.apache.ignite.cache.query.FieldsQueryCursor;
import org.apache.ignite.cache.query.QueryCancelledException;
import org.apache.ignite.calcite.CalciteQueryEngineConfiguration;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.events.CacheQueryReadEvent;
import org.apache.ignite.events.EventType;
import org.apache.ignite.internal.GridKernalContext;
import org.apache.ignite.internal.IgniteFutureTimeoutCheckedException;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.internal.cache.context.SessionContextImpl;
import org.apache.ignite.internal.managers.eventstorage.DiscoveryEventListener;
import org.apache.ignite.internal.managers.eventstorage.GridEventStorageManager;
import org.apache.ignite.internal.processors.affinity.AffinityTopologyVersion;
import org.apache.ignite.internal.processors.cache.CacheEntryImplEx;
import org.apache.ignite.internal.processors.cache.CacheObjectUtils;
import org.apache.ignite.internal.processors.cache.CacheObjectValueContext;
import org.apache.ignite.internal.processors.cache.GridCacheContext;
import org.apache.ignite.internal.processors.cache.GridCachePartitionExchangeManager;
import org.apache.ignite.internal.processors.cache.IgniteInternalCache;
import org.apache.ignite.internal.processors.cache.KeyCacheObject;
import org.apache.ignite.internal.processors.cache.QueryCursorImpl;
import org.apache.ignite.internal.processors.cache.distributed.near.GridNearTxLocal;
import org.apache.ignite.internal.processors.cache.query.CacheQueryType;
import org.apache.ignite.internal.processors.cache.query.GridCacheQueryType;
import org.apache.ignite.internal.processors.cache.query.IgniteQueryErrorCode;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.processors.failure.FailureProcessor;
import org.apache.ignite.internal.processors.performancestatistics.PerformanceStatisticsProcessor;
import org.apache.ignite.internal.processors.query.GridQueryFieldMetadata;
import org.apache.ignite.internal.processors.query.IgniteSQLException;
import org.apache.ignite.internal.processors.query.QueryProperties;
import org.apache.ignite.internal.processors.query.calcite.CalciteQueryProcessor;
import org.apache.ignite.internal.processors.query.calcite.Query;
import org.apache.ignite.internal.processors.query.calcite.QueryRegistry;
import org.apache.ignite.internal.processors.query.calcite.QueryState;
import org.apache.ignite.internal.processors.query.calcite.RootQuery;
import org.apache.ignite.internal.processors.query.calcite.RunningFragment;
import org.apache.ignite.internal.processors.query.calcite.exec.ddl.DdlCommandHandler;
import org.apache.ignite.internal.processors.query.calcite.exec.rel.Inbox;
import org.apache.ignite.internal.processors.query.calcite.exec.rel.ModifyNode;
import org.apache.ignite.internal.processors.query.calcite.exec.rel.Node;
import org.apache.ignite.internal.processors.query.calcite.exec.rel.Outbox;
import org.apache.ignite.internal.processors.query.calcite.exec.task.AbstractQueryTaskExecutor;
import org.apache.ignite.internal.processors.query.calcite.exec.task.QueryBlockingTaskExecutor;
import org.apache.ignite.internal.processors.query.calcite.exec.tracker.ExecutionNodeMemoryTracker;
import org.apache.ignite.internal.processors.query.calcite.exec.tracker.GlobalMemoryTracker;
import org.apache.ignite.internal.processors.query.calcite.exec.tracker.IoTracker;
import org.apache.ignite.internal.processors.query.calcite.exec.tracker.MemoryTracker;
import org.apache.ignite.internal.processors.query.calcite.exec.tracker.NoOpIoTracker;
import org.apache.ignite.internal.processors.query.calcite.exec.tracker.NoOpMemoryTracker;
import org.apache.ignite.internal.processors.query.calcite.exec.tracker.PerformanceStatisticsIoTracker;
import org.apache.ignite.internal.processors.query.calcite.exec.tracker.QueryMemoryTracker;
import org.apache.ignite.internal.processors.query.calcite.exec.tracker.RowTracker;
import org.apache.ignite.internal.processors.query.calcite.message.CalciteErrorMessage;
import org.apache.ignite.internal.processors.query.calcite.message.MessageService;
import org.apache.ignite.internal.processors.query.calcite.message.QueryStartRequest;
import org.apache.ignite.internal.processors.query.calcite.message.QueryStartResponse;
import org.apache.ignite.internal.processors.query.calcite.metadata.AffinityService;
import org.apache.ignite.internal.processors.query.calcite.metadata.FragmentDescription;
import org.apache.ignite.internal.processors.query.calcite.metadata.FragmentMapping;
import org.apache.ignite.internal.processors.query.calcite.metadata.MappingService;
import org.apache.ignite.internal.processors.query.calcite.metadata.RemoteException;
import org.apache.ignite.internal.processors.query.calcite.prepare.BaseQueryContext;
import org.apache.ignite.internal.processors.query.calcite.prepare.DdlPlan;
import org.apache.ignite.internal.processors.query.calcite.prepare.ExecutionPlan;
import org.apache.ignite.internal.processors.query.calcite.prepare.ExplainPlan;
import org.apache.ignite.internal.processors.query.calcite.prepare.FieldsMetadataImpl;
import org.apache.ignite.internal.processors.query.calcite.prepare.Fragment;
import org.apache.ignite.internal.processors.query.calcite.prepare.FragmentPlan;
import org.apache.ignite.internal.processors.query.calcite.prepare.IgniteRelShuttle;
import org.apache.ignite.internal.processors.query.calcite.prepare.KeyValueModifyPlan;
import org.apache.ignite.internal.processors.query.calcite.prepare.MappingQueryContext;
import org.apache.ignite.internal.processors.query.calcite.prepare.MultiStepPlan;
import org.apache.ignite.internal.processors.query.calcite.prepare.PrepareServiceImpl;
import org.apache.ignite.internal.processors.query.calcite.prepare.QueryPlan;
import org.apache.ignite.internal.processors.query.calcite.prepare.QueryPlanCache;
import org.apache.ignite.internal.processors.query.calcite.prepare.SelectForUpdatePlan;
import org.apache.ignite.internal.processors.query.calcite.prepare.SelectForUpdatePlan.LockTarget;
import org.apache.ignite.internal.processors.query.calcite.prepare.ddl.CreateTableCommand;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteIndexBound;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteIndexCount;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteIndexScan;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteKeyValueModify;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteRel;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteTableModify;
import org.apache.ignite.internal.processors.query.calcite.rel.IgniteTableScan;
import org.apache.ignite.internal.processors.query.calcite.schema.CacheTableDescriptor;
import org.apache.ignite.internal.processors.query.calcite.schema.IgniteCacheTable;
import org.apache.ignite.internal.processors.query.calcite.schema.IgniteTable;
import org.apache.ignite.internal.processors.query.calcite.schema.ModifyTuple;
import org.apache.ignite.internal.processors.query.calcite.schema.SchemaHolder;
import org.apache.ignite.internal.processors.query.calcite.type.IgniteTypeFactory;
import org.apache.ignite.internal.processors.query.calcite.util.AbstractService;
import org.apache.ignite.internal.processors.query.calcite.util.Commons;
import org.apache.ignite.internal.processors.query.calcite.util.ConvertingClosableIterator;
import org.apache.ignite.internal.processors.query.calcite.util.IgniteResource;
import org.apache.ignite.internal.processors.query.calcite.util.ListFieldsQueryCursor;
import org.apache.ignite.internal.processors.query.running.HeavyQueriesTracker;
import org.apache.ignite.internal.processors.security.SecurityUtils;
import org.apache.ignite.internal.util.GridBoundedConcurrentLinkedHashMap;
import org.apache.ignite.internal.util.GridUnsafe;
import org.apache.ignite.internal.util.typedef.F;
import org.apache.ignite.internal.util.typedef.X;
import org.apache.ignite.internal.util.typedef.internal.A;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.jetbrains.annotations.Nullable;

import static java.util.Collections.singletonList;
import static org.apache.ignite.events.EventType.EVT_CACHE_QUERY_OBJECT_READ;
import static org.apache.ignite.internal.processors.query.QueryUtils.cacheForDML;
import static org.apache.ignite.internal.processors.query.calcite.exec.rel.AbstractNode.QRY_TIMEOUT_MSG;
import static org.apache.ignite.internal.processors.query.calcite.exec.rel.RootNode.EXECUTING_ERR_PREFIX;
import static org.apache.ignite.internal.processors.query.calcite.externalize.RelJsonReader.fromJson;

/**
 *
 */
public class ExecutionServiceImpl<Row> extends AbstractService implements ExecutionService<Row> {
    /** Fragment description for operations executed without fragments mapping. */
    private static final FragmentDescription KEY_VALUE_FRAGMENT_DESC = new FragmentDescription(0, null, null, null);

    /** */
    private final DiscoveryEventListener discoLsnr;

    /** */
    private UUID locNodeId;

    /** */
    private GridKernalContext ctx;

    /** */
    private GridEventStorageManager evtMgr;

    /** */
    private GridCachePartitionExchangeManager<?, ?> exchangeMgr;

    /** */
    private CacheObjectValueContext objValCtx;

    /** */
    private QueryPlanCache qryPlanCache;

    /** */
    private SchemaHolder schemaHolder;

    /** */
    private QueryTaskExecutor taskExecutor;

    /** */
    private FailureProcessor failureProcessor;

    /** */
    private PerformanceStatisticsProcessor perfStatProc;

    /** */
    private AffinityService partSvc;

    /** */
    private MailboxRegistry mailboxRegistry;

    /** */
    private MappingService mappingSvc;

    /** */
    private MessageService msgSvc;

    /** */
    private ExchangeService exchangeSvc;

    /** */
    private PrepareServiceImpl prepareSvc;

    /** */
    private ClosableIteratorsHolder iteratorsHolder;

    /** */
    private QueryRegistry qryReg;

    /** */
    private final RowHandler<Row> handler;

    /** */
    private DdlCommandHandler ddlCmdHnd;

    /** */
    private CalciteQueryEngineConfiguration cfg;

    /** */
    private FrameworkConfig frameworkCfg;

    /** */
    private MemoryTracker memoryTracker;

    /** */
    private InjectResourcesService injectSvc;

    /** Limit for nested queries, initiated by UDF. */
    private final AtomicInteger udfQryLimit = new AtomicInteger();

    /** */
    private final Map<String, FragmentPlan> fragmentPlanCache = new GridBoundedConcurrentLinkedHashMap<>(1024);

    /**
     * @param ctx Kernal.
     */
    public ExecutionServiceImpl(GridKernalContext ctx, RowHandler<Row> handler) {
        super(ctx);
        this.handler = handler;

        discoLsnr = (e, c) -> onNodeLeft(e.eventNode().id());
    }

    /**
     * @param locNodeId Local node ID.
     */
    public void localNodeId(UUID locNodeId) {
        this.locNodeId = locNodeId;
    }

    /**
     * @return Local node ID.
     */
    public UUID localNodeId() {
        return locNodeId;
    }

    /**
     * @param qryPlanCache Query cache.
     */
    public void queryPlanCache(QueryPlanCache qryPlanCache) {
        this.qryPlanCache = qryPlanCache;
    }

    /**
     * @return Query cache.
     */
    public QueryPlanCache queryPlanCache() {
        return qryPlanCache;
    }

    /**
     * @param schemaHolder Schema holder.
     */
    public void schemaHolder(SchemaHolder schemaHolder) {
        this.schemaHolder = schemaHolder;
    }

    /**
     * @return Schema holder.
     */
    public SchemaHolder schemaHolder() {
        return schemaHolder;
    }

    /**
     * @param taskExecutor Task executor.
     */
    public void taskExecutor(QueryTaskExecutor taskExecutor) {
        this.taskExecutor = taskExecutor;
    }

    /**
     * @return Task executor.
     */
    public QueryTaskExecutor taskExecutor() {
        return taskExecutor;
    }

    /**
     * @param failureProcessor Failure processor.
     */
    public void failureProcessor(FailureProcessor failureProcessor) {
        this.failureProcessor = failureProcessor;
    }

    /**
     * @return Failure processor.
     */
    public FailureProcessor failureProcessor() {
        return failureProcessor;
    }

    /**
     * @param perfStatProc Performance statistics processor.
     */
    public void performanceStatisticsProcessor(PerformanceStatisticsProcessor perfStatProc) {
        this.perfStatProc = perfStatProc;
    }

    /**
     * @param partSvc Partition service.
     */
    public void partitionService(AffinityService partSvc) {
        this.partSvc = partSvc;
    }

    /**
     * @return Partition service.
     */
    public AffinityService partitionService() {
        return partSvc;
    }

    /**
     * @param mailboxRegistry Mailbox registry.
     */
    public void mailboxRegistry(MailboxRegistry mailboxRegistry) {
        this.mailboxRegistry = mailboxRegistry;
    }

    /**
     * @return Mailbox registry.
     */
    public MailboxRegistry mailboxRegistry() {
        return mailboxRegistry;
    }

    /**
     * @param mappingSvc Mapping service.
     */
    public void mappingService(MappingService mappingSvc) {
        this.mappingSvc = mappingSvc;
    }

    /**
     * @return Mapping service.
     */
    public MappingService mappingService() {
        return mappingSvc;
    }

    /**
     * @param msgSvc Message service.
     */
    public void messageService(MessageService msgSvc) {
        this.msgSvc = msgSvc;
    }

    /**
     * @return Message service.
     */
    public MessageService messageService() {
        return msgSvc;
    }

    /**
     * @param exchangeSvc Exchange service.
     */
    public void exchangeService(ExchangeService exchangeSvc) {
        this.exchangeSvc = exchangeSvc;
    }

    /**
     * @param prepareSvc Prepare service.
     */
    public void prepareService(PrepareServiceImpl prepareSvc) {
        this.prepareSvc = prepareSvc;
    }

    /**
     * @return Exchange service.
     */
    public ExchangeService exchangeService() {
        return exchangeSvc;
    }

    /**
     * @param evtMgr Event manager.
     */
    public void eventManager(GridEventStorageManager evtMgr) {
        this.evtMgr = evtMgr;
    }

    /**
     * @return Event manager.
     */
    public GridEventStorageManager eventManager() {
        return evtMgr;
    }

    /**
     * @param exchangeMgr Exchange manager.
     */
    public void exchangeManager(GridCachePartitionExchangeManager<?, ?> exchangeMgr) {
        this.exchangeMgr = exchangeMgr;
    }

    /**
     * @param objValCtx Cache object value context.
     */
    public void cacheObjectValueContext(CacheObjectValueContext objValCtx) {
        this.objValCtx = objValCtx;
    }

    /**
     * @return Exchange manager.
     */
    public GridCachePartitionExchangeManager<?, ?> exchangeManager() {
        return exchangeMgr;
    }

    /**
     * @param iteratorsHolder Iterators holder.
     */
    public void iteratorsHolder(ClosableIteratorsHolder iteratorsHolder) {
        this.iteratorsHolder = iteratorsHolder;
    }

    /**
     * @return Iterators holder.
     */
    public ClosableIteratorsHolder iteratorsHolder() {
        return iteratorsHolder;
    }

    /** */
    public void queryRegistry(QueryRegistry qryReg) {
        this.qryReg = qryReg;
    }

    /** */
    public MemoryTracker memoryTracker() {
        return memoryTracker;
    }

    /** */
    public void injectService(InjectResourcesService injectSvc) {
        this.injectSvc = injectSvc;
    }

    /** {@inheritDoc} */
    @Override public void onStart(GridKernalContext ctx) {
        this.ctx = ctx;
        localNodeId(ctx.localNodeId());
        exchangeManager(ctx.cache().context().exchange());
        cacheObjectValueContext(ctx.query().objectContext());
        eventManager(ctx.event());
        performanceStatisticsProcessor(ctx.performanceStatistics());
        iteratorsHolder(new ClosableIteratorsHolder(log));

        CalciteQueryProcessor proc = queryProcessor(ctx);
        queryPlanCache(proc.queryPlanCache());
        schemaHolder(proc.schemaHolder());
        taskExecutor(proc.taskExecutor());
        failureProcessor(proc.failureProcessor());
        partitionService(proc.affinityService());
        mailboxRegistry(proc.mailboxRegistry());
        mappingService(proc.mappingService());
        messageService(proc.messageService());
        exchangeService(proc.exchangeService());
        queryRegistry(proc.queryRegistry());
        prepareService(proc.prepareService());
        injectService(proc.injectService());

        ddlCmdHnd = new DdlCommandHandler(ctx.query(), ctx.cache(), ctx.security(), () -> schemaHolder().schema(null));

        cfg = proc.config();
        frameworkCfg = proc.frameworkConfig();

        memoryTracker = cfg.getGlobalMemoryQuota() > 0 ? new GlobalMemoryTracker(cfg.getGlobalMemoryQuota()) :
            NoOpMemoryTracker.INSTANCE;

        udfQryLimit.set(ctx.config().getQueryThreadPoolSize() - 1);

        init();
    }

    /** {@inheritDoc} */
    @Override public void init() {
        messageService().register((n, m) -> onMessage(n, (QueryStartRequest)m), QueryStartRequest.class);
        messageService().register((n, m) -> onMessage(n, (QueryStartResponse)m), QueryStartResponse.class);
        messageService().register((n, m) -> onMessage(n, (CalciteErrorMessage)m), CalciteErrorMessage.class);

        eventManager().addDiscoveryEventListener(discoLsnr, EventType.EVT_NODE_FAILED, EventType.EVT_NODE_LEFT);

        iteratorsHolder().init();
    }

    /** {@inheritDoc} */
    @Override public void tearDown() {
        eventManager().removeDiscoveryEventListener(discoLsnr, EventType.EVT_NODE_FAILED, EventType.EVT_NODE_LEFT);

        iteratorsHolder().tearDown();
    }

    /** */
    protected AffinityTopologyVersion topologyVersion() {
        return exchangeManager().readyAffinityVersion();
    }

    /** */
    private BaseQueryContext createQueryContext(Context parent, @Nullable String schema) {
        return BaseQueryContext.builder()
            .parentContext(parent)
            .frameworkConfig(frameworkCfg)
            .defaultSchema(schemaHolder().schema(schema))
            .logger(log)
            .build();
    }

    /** */
    private FragmentPlan prepareFragment(BaseQueryContext ctx, String jsonFragment) {
        return new FragmentPlan(jsonFragment, fromJson(ctx, jsonFragment));
    }

    /** {@inheritDoc} */
    @Override public FieldsQueryCursor<List<?>> executePlan(
        RootQuery<Row> qry,
        QueryPlan plan
    ) {
        switch (plan.type()) {
            case DML:
                if (plan instanceof KeyValueModifyPlan kvPlan)
                    return executeKeyValueModify(qry, kvPlan);

                ListFieldsQueryCursor<?> cur = mapAndExecutePlan(
                    qry,
                    (MultiStepPlan)plan
                );

                cur.iterator().hasNext();

                return cur;

            case QUERY:
                return mapAndExecutePlan(
                    qry,
                    (MultiStepPlan)plan
                );

            case EXPLAIN:
                return executeExplain((ExplainPlan)plan);

            case DDL:
                return executeDdl(qry, (DdlPlan)plan);

            case FOR_UPDATE:
                return executeForUpdate(qry, (SelectForUpdatePlan)plan);

            default:
                throw new AssertionError("Unexpected plan type: " + plan);
        }
    }

    /**
     * Executes a simple modify operation (single row INSERT) by a single key-value cache operation on the initiator
     * node, bypassing fragments mapping and execution nodes tree building.
     */
    private FieldsQueryCursor<List<?>> executeKeyValueModify(RootQuery<Row> qry, KeyValueModifyPlan plan) {
        IgniteKeyValueModify rel = plan.modifyNode();

        IgniteCacheTable tbl = rel.getTable().unwrap(IgniteCacheTable.class);
        CacheTableDescriptor desc = rel.getTable().unwrap(CacheTableDescriptor.class);

        A.ensure(tbl != null && desc != null, () -> "Unexpected: table=" + tbl + ", descriptor=" + desc);

        if (ctx.security().enabled())
            tbl.authorize(IgniteTable.Operation.PUT);

        long timeout = checkAndReturnTimeout(qry);

        tbl.ensureCacheStarted();

        ExecutionContext<Row> ectx = new ExecutionContext<>(
            qry.context(),
            taskExecutor(),
            injectSvc,
            qry.id(),
            locNodeId,
            locNodeId,
            topologyVersion(),
            KEY_VALUE_FRAGMENT_DESC,
            handler,
            NoOpMemoryTracker.INSTANCE,
            NoOpIoTracker.INSTANCE,
            timeout,
            Commons.parametersMap(qry.parameters()),
            null);

        List<RexNode> expressions = rel.expressions();

        Row row;
        ModifyTuple tuple;
        boolean allLiterals = true;

        for (RexNode exp : expressions) {
            if (!(exp instanceof RexLiteral)) {
                allLiterals = false;
                break;
            }
        }

        try {
            if (allLiterals) {
                // Literals don't require expressions compilation.
                RelDataType rowType = RexUtil.createStructType(ectx.getTypeFactory(), expressions);

                row = F.first(ectx.expressionFactory().values(Commons.cast(expressions), rowType));
            }
            else
                row = ectx.expressionFactory().rowSource(expressions).get();

            tuple = desc.toTuple(ectx, row, TableModify.Operation.INSERT, null);
        }
        catch (IgniteSQLException e) {
            throw e;
        }
        catch (Exception e) {
            throw new IgniteSQLException(EXECUTING_ERR_PREFIX + e.getMessage(), IgniteQueryErrorCode.UNKNOWN, e);
        }

        GridCacheContext<?, ?> cctx = desc.cacheContext();
        IgniteInternalCache<Object, Object> cache = cctx.cache().keepBinary();

        QueryProperties props = qry.context().unwrap(QueryProperties.class);

        if (props == null || props.keepBinary())
            cache = cache.withKeepBinaryInInterceptor();

        SessionContextImpl sesCtx = qry.context().unwrap(SessionContextImpl.class);

        if (sesCtx != null && sesCtx.attributes() != null)
            cache = cache.withApplicationAttributes(sesCtx.attributes());

        cache = cacheForDML(cache);

        // Record the plan before the execution, the same way as the regular flow does.
        perfStatQueryPlan(qry, plan.textPlan());
        historyTrackerQueryPlan(qry, plan.textPlan());

        timeout = checkAndReturnTimeout(qry);

        IgniteInternalFuture<?> insertFut;

        GridNearTxLocal userTx = Commons.queryTransaction(qry.context(), ctx.cache().context());

        try {
            if (userTx == null)
                insertFut = cache.putIfAbsentAsync(tuple.getKey(), tuple.getValue());
            else {
                userTx.resume();

                try {
                    // The key can be already enlisted to the transaction by an entry processor of the previous DML
                    // statement (for example, DELETE), plain update of such entry is not allowed by the transaction,
                    // so the same entry processor as in the regular flow is used here. Need to be changed for putIfAbsentAsync
                    // after https://issues.apache.org/jira/browse/IGNITE-29454
                    insertFut = cache.invokeAsync(tuple.getKey(), new ModifyNode.InsertOperation<>(tuple.getValue()));
                }
                finally {
                    userTx.suspend();
                }
            }

            try {
                Object res = timeout > 0 ? insertFut.get(timeout) : insertFut.get();

                boolean inserted = userTx == null
                    ? (Boolean)res
                    : ((EntryProcessorResult<Long>)res).get() == 1L;

                if (!inserted) {
                    throw new IgniteSQLException("Failed to INSERT some keys because they are already in cache. " +
                        "[cache=" + cctx.name() + ", keys=" + singletonList(tuple.getKey()) + ']',
                        IgniteQueryErrorCode.DUPLICATE_KEY);
                }
            }
            catch (IgniteFutureTimeoutCheckedException ex) {
                // The operation is still in progress, make sure it will not be applied after the timeout is reported.
                if (userTx != null)
                    rollbackUserTxOnTimeout(userTx);

                throw new QueryCancelledException(QRY_TIMEOUT_MSG);
            }
        }
        catch (IgniteCheckedException e) {
            throw new IgniteSQLException(EXECUTING_ERR_PREFIX + e.getMessage(), IgniteQueryErrorCode.UNKNOWN, e);
        }

        QueryCursorImpl<List<?>> resCur = new QueryCursorImpl<>(List.of(List.of(1L)), null, false);

        resCur.fieldsMeta(() -> plan.fieldsMetadata().queryFieldsMetadata(qry.context().typeFactory()));

        return resCur;
    }

    /** */
    private FieldsQueryCursor<List<?>> executeDdl(RootQuery<Row> qry, DdlPlan plan) {
        try {
            ddlCmdHnd.handle(qry.id(), qry.context(), plan.command());
        }
        catch (IgniteCheckedException e) {
            throw new IgniteSQLException("Failed to execute DDL statement [stmt=" + qry.sql() +
                ", err=" + e.getMessage() + ']', e);
        }

        if (plan.command() instanceof CreateTableCommand
            && ((CreateTableCommand)plan.command()).insertStatement() != null) {
            RootQuery<Row> insQry = qry.childQuery(schemaHolder.schema(qry.context().schemaName()));

            qryReg.register(insQry);

            SqlInsert insertStmt = ((CreateTableCommand)plan.command()).insertStatement();

            QueryPlan dmlPlan = prepareSvc.prepareSingle(insertStmt, insQry.planningContext());

            FieldsQueryCursor<List<?>> cur;

            try {
                cur = executePlan(insQry, dmlPlan);
            }
            catch (Throwable e) {
                // Queries without iterator are not closed by the execution flow, unregister them explicitly.
                if (insQry.iterator() == null)
                    qryReg.unregister(insQry.id(), e);

                throw e;
            }

            if (insQry.iterator() == null)
                qryReg.unregister(insQry.id(), null);

            return cur;
        }
        else {
            QueryCursorImpl<List<?>> resCur = new QueryCursorImpl<>(Collections.singletonList(
                Collections.singletonList(0L)), null, false);

            IgniteTypeFactory typeFactory = qry.context().typeFactory();

            resCur.fieldsMeta(new FieldsMetadataImpl(RelOptUtil.createDmlRowType(
                SqlKind.INSERT, typeFactory), null, null).queryFieldsMetadata(typeFactory));

            return resCur;
        }
    }

    /**
     * Executes a {@code SELECT ... FOR UPDATE} plan.
     *
     * <ol>
     *   <li>Validates that the current transaction is PESSIMISTIC.</li>
     *   <li>Runs the inner SELECT with hidden key, value, and version columns and materialises all rows.</li>
     *   <li>Builds cache entries from the hidden columns.</li>
     *   <li>Creates a savepoint, acquires pessimistic locks via {@code lockTxEntries()},
     *       and releases the savepoint on success (or rolls back on failure).</li>
     *   <li>Repeats the SELECT and lock attempt after a concurrent version change while the deadline permits.</li>
     *   <li>Returns a cursor with only the user-visible columns (the appended _KEY is stripped).</li>
     * </ol>
     */
    private FieldsQueryCursor<List<?>> executeForUpdate(RootQuery<Row> qry, SelectForUpdatePlan plan) {
        GridNearTxLocal userTx = Commons.queryTransaction(qry.context(), ctx.cache().context());

        if (userTx == null || !userTx.pessimistic())
            throw new IgniteSQLException(
                IgniteResource.INSTANCE.selectForUpdateRequiresPessimisticTx().str(),
                IgniteQueryErrorCode.UNSUPPORTED_OPERATION);

        long waitMs = waitMillis(plan);

        // Zero means that retries are limited only by the transaction or query timeout.
        long lockAcquisitionEndTime = waitMs > 0
            ? U.currentTimeMillis() + waitMs
            : waitMs < 0 ? U.currentTimeMillis() : 0L;

        MemoryTracker forUpdateMemoryTracker = QueryMemoryTracker.create(memoryTracker, cfg.getQueryMemoryQuota());

        try {
            RootQuery<Row> selectQry = qry;

            while (true) {
                FieldsQueryCursor<List<?>> cursor = tryExecuteForUpdate(
                    selectQry,
                    plan,
                    userTx,
                    waitMs,
                    lockAcquisitionEndTime,
                    forUpdateMemoryTracker
                );

                if (cursor != null)
                    return cursor;

                if (lockAcquisitionEndTime != 0 && U.currentTimeMillis() >= lockAcquisitionEndTime) {
                    throw new IgniteSQLException(
                        IgniteResource.INSTANCE.selectForUpdateLockFailed().str(),
                        IgniteQueryErrorCode.CONCURRENT_UPDATE);
                }

                // The previous query has already been closed after execution, so retry with a fresh root query.
                selectQry = qry.retryQuery();
                qryReg.register(selectQry);
            }
        }
        finally {
            forUpdateMemoryTracker.reset();
        }
    }

    /**
     * Converts the SQL lock wait value to the internal millisecond representation.
     *
     * @param plan SELECT FOR UPDATE plan.
     * @return {@code 0} for the remaining transaction/query timeout, {@code -1} for NOWAIT,
     *      or a positive timeout in milliseconds.
     */
    private static long waitMillis(SelectForUpdatePlan plan) {
        // Convert SQL waitSeconds to the internal lock-wait representation:
        // null means use the remaining transaction time or the query timeout and is encoded as 0;
        // 0 requests NOWAIT and is encoded as -1; a positive value is converted from seconds to milliseconds.
        Long waitSeconds = plan.waitSeconds();

        if (waitSeconds == null)
            return 0L;
        else if (waitSeconds == 0L)
            return -1L;
        else
            return waitSeconds * 1000L;
    }

    /**
     * Executes the inner SELECT and attempts to acquire transaction locks for the selected row versions.
     *
     * @param qry Root query for this execution attempt.
     * @param plan SELECT FOR UPDATE plan.
     * @param userTx Transaction that acquires the locks.
     * @param waitMs Lock wait time in the internal representation.
     * @param lockAcquisitionEndTime Absolute lock acquisition deadline in milliseconds.
     * @param forUpdateMemoryTracker Memory tracker shared by the inner SELECT and materialized rows.
     * @return Result cursor if all required locks were acquired, or {@code null} if at least one lock was not acquired.
     */
    @Nullable private FieldsQueryCursor<List<?>> tryExecuteForUpdate(
        RootQuery<Row> qry,
        SelectForUpdatePlan plan,
        GridNearTxLocal userTx,
        long waitMs,
        long lockAcquisitionEndTime,
        MemoryTracker forUpdateMemoryTracker
    ) {
        // Use one quota for both execution-node buffers and the rows retained by SELECT FOR UPDATE.
        qry.createMemoryTracker(forUpdateMemoryTracker, 0);

        // Keep the appended lock columns in their original form even when the caller requests deserialization.
        int userColCnt = plan.userColumnCount();
        ListFieldsQueryCursor<?> innerCursor = mapAndExecutePlan(qry, plan.innerPlan(), userColCnt);
        List<List<?>> rows = new ArrayList<>();
        RowTracker<List<?>> rowTracker = ExecutionNodeMemoryTracker.create(
            forUpdateMemoryTracker,
            GridUnsafe.OBJ_REF_SIZE
        );

        try {
            innerCursor.getAll(row -> {
                rowTracker.onRowAdded(row);
                rows.add(row);
            });

            if (rows.isEmpty())
                return createResultCursor(qry, plan, rows, userColCnt);

            List<Map.Entry<IgniteInternalCache<Object, Object>, Map<Object, CacheEntry<Object, Object>>>> lockBatches =
                collectLockBatches(plan, rows);

            if (!tryAcquireLocks(userTx, lockBatches, waitMs, lockAcquisitionEndTime))
                return null;

            return createResultCursor(qry, plan, rows, userColCnt);
        }
        catch (IgniteCheckedException e) {
            throw new IgniteSQLException(e.getMessage(), U.convertException(e));
        }
        catch (IgniteSQLException e) {
            throw e;
        }
        catch (Exception e) {
            throw new IgniteSQLException(e.getMessage(), e);
        }
        finally {
            rowTracker.reset();
        }
    }

    /**
     * Collects unique cache entries to lock and orders them by cache ID, partition ID, key hash, and key bytes.
     *
     * @param plan SELECT FOR UPDATE plan containing the lock targets.
     * @param rows Selected rows containing the internal lock columns.
     * @return Ordered cache-entry batches.
     */
    private List<Map.Entry<IgniteInternalCache<Object, Object>, Map<Object, CacheEntry<Object, Object>>>>
        collectLockBatches(SelectForUpdatePlan plan, List<List<?>> rows) {
        Map<IgniteInternalCache<Object, Object>, Map<Object, CacheEntry<Object, Object>>> lockBatches =
            new TreeMap<>(Comparator.comparingInt(cache -> cache.context().cacheId()));

        for (LockTarget target : plan.lockTargets()) {
            SchemaPlus schemaPlus = schemaHolder.schema(target.schemaName());

            if (schemaPlus == null)
                throw new IgniteSQLException("Schema not found: " + target.schemaName(),
                    IgniteQueryErrorCode.SCHEMA_NOT_FOUND);

            IgniteTable igniteTable = (IgniteTable)schemaPlus.getTable(target.tableName());

            if (igniteTable == null)
                throw new IgniteSQLException("Table not found: " + target.tableName(),
                    IgniteQueryErrorCode.TABLE_NOT_FOUND);

            GridCacheContext<Object, Object> cctx =
                (GridCacheContext<Object, Object>)((CacheTableDescriptor)igniteTable.descriptor()).cacheContext();

            IgniteInternalCache<Object, Object> cache = cctx.cache().keepBinary();
            Map<Object, CacheEntry<Object, Object>> entries =
                lockBatches.computeIfAbsent(cache, key -> new LinkedHashMap<>());
            int keyColumnIdx = target.keyColumnIndex();

            for (List<?> row : rows) {
                Object key = row.get(keyColumnIdx);

                // An outer join has no row to lock on its non-matching side.
                if (key == null)
                    continue;

                Object val = row.get(keyColumnIdx + 1);
                GridCacheVersion ver = (GridCacheVersion)row.get(keyColumnIdx + 2);

                // JOINs can repeat a row, but a transaction needs only one lock per cache key.
                entries.put(key, new CacheEntryImplEx<>(key, val, ver));
            }
        }

        for (Map.Entry<IgniteInternalCache<Object, Object>, Map<Object, CacheEntry<Object, Object>>> batch :
            lockBatches.entrySet()) {
            Map<Object, CacheEntry<Object, Object>> entries = batch.getValue();

            orderLockEntries(batch.getKey().context(), entries);
        }

        return new ArrayList<>(lockBatches.entrySet());
    }

    /**
     * Orders entries by partition, key hash, and serialized key bytes in case of a hash collision.
     *
     * @param cctx Cache context used to prepare cache keys.
     * @param entries Entries to order.
     */
    private static void orderLockEntries(
        GridCacheContext<Object, Object> cctx,
        Map<Object, CacheEntry<Object, Object>> entries
    ) {
        List<LockEntry> orderedEntries = new ArrayList<>(entries.size());

        for (CacheEntry<Object, Object> entry : entries.values()) {
            KeyCacheObject key = cctx.toCacheKeyObject(entry.getKey());

            orderedEntries.add(new LockEntry(entry, key));
        }

        orderedEntries.sort(Comparator.comparingInt((LockEntry entry) -> entry.part)
            .thenComparingInt(entry -> entry.keyHash));

        for (int start = 0; start < orderedEntries.size(); ) {
            LockEntry first = orderedEntries.get(start);
            int end = start + 1;

            while (end < orderedEntries.size()
                && orderedEntries.get(end).part == first.part
                && orderedEntries.get(end).keyHash == first.keyHash)
                end++;

            if (end - start > 1) {
                try {
                    for (int i = start; i < end; i++)
                        orderedEntries.get(i).prepareKeyBytes(cctx.cacheObjectContext());
                }
                catch (IgniteCheckedException e) {
                    throw new IgniteSQLException("Failed to serialize a cache key for lock ordering", e);
                }

                orderedEntries.subList(start, end).sort(Comparator.comparing(
                    entry -> entry.keyBytes,
                    UnsignedBytes.lexicographicalComparator()
                ));
            }

            start = end;
        }

        entries.clear();

        for (LockEntry entry : orderedEntries)
            entries.put(entry.entry.getKey(), entry.entry);
    }

    /** Cache entry with the key attributes used for lock ordering. */
    private static class LockEntry {
        /** Cache entry. */
        private final CacheEntry<Object, Object> entry;

        /** Key partition. */
        private final int part;

        /** Key hash. */
        private final int keyHash;

        /** Cache key. */
        private final KeyCacheObject key;

        /** Serialized key bytes, initialized only for hash collisions. */
        private byte[] keyBytes;

        /**
         * @param entry Cache entry.
         * @param key Cache key.
         */
        private LockEntry(CacheEntry<Object, Object> entry, KeyCacheObject key) {
            this.entry = entry;
            this.key = key;
            part = key.partition();
            keyHash = key.hashCode();
        }

        /**
         * Serializes the key for collision resolution.
         *
         * @param ctx Cache object context.
         * @throws IgniteCheckedException If serialization fails.
         */
        private void prepareKeyBytes(CacheObjectValueContext ctx) throws IgniteCheckedException {
            keyBytes = key.valueBytes(ctx);
        }
    }

    /**
     * Tries to lock all collected entries within a transaction savepoint.
     *
     * @param userTx Transaction that acquires the locks.
     * @param lockBatches Cache entries grouped by cache.
     * @param waitMs Lock wait time in the internal representation.
     * @param lockAcquisitionEndTime Absolute lock deadline, or {@code 0} to use the transaction/query timeout.
     * @return {@code true} if every lock was acquired.
     */
    private static boolean tryAcquireLocks(
        GridNearTxLocal userTx,
        List<Map.Entry<IgniteInternalCache<Object, Object>, Map<Object, CacheEntry<Object, Object>>>> lockBatches,
        long waitMs,
        long lockAcquisitionEndTime
    ) {
        try {
            // lockTxEntries() requires the transaction to be bound to the current thread
            // (it checks cctx.tm().threadLocalTx()). Resume it here and suspend afterwards,
            // following the same pattern as ModifyNode.invokeInsideTransaction().
            userTx.resume();

            try {
                // Create a savepoint so that a failed lock attempt can be rolled back without aborting the whole tx.
                String spName = "_for_update_" + UUID.randomUUID();

                userTx.savepoint(spName, false);

                boolean locked = true;

                try {
                    for (Map.Entry<IgniteInternalCache<Object, Object>, Map<Object, CacheEntry<Object, Object>>> batch :
                        lockBatches) {
                        if (batch.getValue().isEmpty())
                            continue;

                        long batchWaitMs = waitMs;

                        if (lockAcquisitionEndTime > 0) {
                            batchWaitMs = lockAcquisitionEndTime - U.currentTimeMillis();

                            // Excluse case where
                            if (batchWaitMs == 0)
                                batchWaitMs = -1L;
                        }

                        if (batch.getKey().lockTxEntries(batch.getValue().values(), batchWaitMs, false).containsValue(false)) {
                            locked = false;
                            break;
                        }
                    }
                }
                catch (IgniteCheckedException | RuntimeException e) {
                    try {
                        userTx.rollbackToSavepoint(spName);
                    }
                    catch (Exception rollbackEx) {
                        e.addSuppressed(rollbackEx);
                    }

                    if (e instanceof RuntimeException)
                        throw (RuntimeException)e;

                    throw new IgniteSQLException("Failed to acquire locks for SELECT FOR UPDATE",
                        IgniteQueryErrorCode.CONCURRENT_UPDATE, e);
                }

                if (!locked) {
                    try {
                        userTx.rollbackToSavepoint(spName);
                    }
                    catch (IgniteCheckedException rollbackEx) {
                        throw new IgniteSQLException("Failed to rollback savepoint after lock failure",
                            IgniteQueryErrorCode.UNKNOWN, rollbackEx);
                    }

                    return false;
                }

                try {
                    userTx.releaseSavepoint(spName);
                }
                catch (IgniteCheckedException e) {
                    throw new IgniteSQLException("Failed to release savepoint after successful lock",
                        IgniteQueryErrorCode.UNKNOWN, e);
                }
            }
            finally {
                userTx.suspend();
            }
        }
        catch (IgniteCheckedException e) {
            throw new IgniteSQLException("Failed to get cache entries for SELECT FOR UPDATE",
                IgniteQueryErrorCode.UNKNOWN, e);
        }

        return true;
    }

    /**
     * Creates a cursor containing only user-visible columns and their metadata.
     *
     * @param qry Root query providing the type factory.
     * @param plan SELECT FOR UPDATE plan providing field metadata.
     * @param rows Selected rows containing user-visible and internal lock columns.
     * @param userColCnt Number of user-visible columns.
     * @return Cursor containing only user-visible data and metadata.
     */
    private FieldsQueryCursor<List<?>> createResultCursor(
        RootQuery<Row> qry,
        SelectForUpdatePlan plan,
        List<List<?>> rows,
        int userColCnt
    ) {
        List<List<?>> userRows = rows.isEmpty() ? Collections.emptyList() : new ArrayList<>(rows.size());

        for (List<?> row : rows)
            userRows.add(row.subList(0, userColCnt));

        QueryCursorImpl<List<?>> resCur = new QueryCursorImpl<>(userRows);

        IgniteTypeFactory typeFactory = qry.context().typeFactory();
        List<GridQueryFieldMetadata> meta = plan.innerPlan().fieldsMetadata().queryFieldsMetadata(typeFactory);

        resCur.fieldsMeta(meta.subList(0, userColCnt));

        return resCur;
    }

    /**
     * Checks that query is initiated by UDF.
     *
     * @return {@code True} if query is initiated by UDF (in this case UDF query limit is affected).
     * @throws IgniteSQLException If query execution can lead to deadlocks.
     */
    private boolean checkUdfQuery() {
        if (Thread.currentThread().getName().startsWith(AbstractQueryTaskExecutor.THREAD_PREFIX)) {
            if (taskExecutor instanceof QueryBlockingTaskExecutor) {
                if (udfQryLimit.getAndDecrement() <= 0) {
                    udfQryLimit.getAndIncrement();

                    throw new IgniteSQLException("Detected thread pool starvation by queries initiated by " +
                        "user-defined functions. Starting more queries from UDF will lead to deadlock. Ensure that " +
                        "the pool size is properly configured (property IgniteConfiguration.QueryThreadPoolSize). " +
                        "The pool size should be greater than the maximum number of concurrent queries initiated by UDFs.");
                }

                return true;
            }
            else {
                throw new IgniteSQLException("Detected query initiated by user-defined function. " +
                    "When a striped query task executor (the default configuration) is used, tasks for such queries " +
                    "can be assigned to the same thread as that held by the initial query, which can lead to a " +
                    "deadlock. To avoid deadlocks switch to a blocking tasks executor (set the parameter: " +
                    "-DIGNITE_CALCITE_USE_QUERY_BLOCKING_TASK_EXECUTOR=true)");
            }
        }

        return false;
    }

    /** */
    private ListFieldsQueryCursor<?> mapAndExecutePlan(
        RootQuery<Row> qry,
        MultiStepPlan plan
    ) {
        return mapAndExecutePlan(qry, plan, plan.fieldsMetadata().rowType().getFieldCount());
    }

    /** @param userColCnt Number of leading columns subject to the caller's keepBinary setting. */
    private ListFieldsQueryCursor<?> mapAndExecutePlan(
        RootQuery<Row> qry,
        MultiStepPlan plan,
        int userColCnt
    ) {
        qry.mapping();

        Map<String, Object> qryParams = Commons.parametersMap(qry.parameters());

        MappingQueryContext mapCtx = Commons.mapContext(locNodeId, topologyVersion(), qry.context(), qryParams);

        ExecutionPlan execPlan = plan.init(mappingSvc, partSvc, mapCtx);

        List<Fragment> fragments = execPlan.fragments();

        if (ctx.security().enabled()) {
            for (Fragment fragment : fragments)
                checkPermissions(fragment.root());
        }

        boolean udfQry = checkUdfQuery();

        try {
            // Local execution
            Fragment fragment = F.first(fragments);

            if (U.assertionsEnabled()) {
                assert fragment != null;

                FragmentMapping mapping = execPlan.mapping(fragment);

                assert mapping != null;

                List<UUID> nodes = mapping.nodeIds();

                assert nodes != null && (nodes.size() == 1 && F.first(nodes).equals(localNodeId()) || nodes.isEmpty())
                    : "nodes=" + nodes + ", localNode=" + localNodeId();
            }

            long timeout = qry.remainingTime();

            if (timeout == 0) {
                throw new IgniteSQLException("The query was cancelled due to timeout", IgniteQueryErrorCode.QUERY_CANCELED,
                    new QueryCancelledException());
            }

            FragmentDescription fragmentDesc = new FragmentDescription(
                fragment.fragmentId(),
                execPlan.mapping(fragment),
                execPlan.target(fragment),
                execPlan.remotes(fragment));

            MemoryTracker qryMemoryTracker = qry.createMemoryTracker(memoryTracker, cfg.getQueryMemoryQuota());

            final GridNearTxLocal userTx = Commons.queryTransaction(qry.context(), ctx.cache().context());

            ExecutionContext<Row> ectx = new ExecutionContext<>(
                qry.context(),
                taskExecutor(),
                injectSvc,
                qry.id(),
                locNodeId,
                locNodeId,
                mapCtx.topologyVersion(),
                fragmentDesc,
                handler,
                qryMemoryTracker,
                createIoTracker(locNodeId, qry.localQueryId()),
                timeout,
                qryParams,
                userTx == null ? null : ExecutionContext.transactionChanges(userTx.writeEntries()));

            Node<Row> node = new LogicalRelImplementor<>(ectx, partitionService(), mailboxRegistry(),
                exchangeService(), failureProcessor()).go(fragment.root());

            qry.run(ectx, execPlan, plan.fieldsMetadata(), node);

            Map<UUID, Long> fragmentsPerNode = fragments.size() == 1
                ? Collections.emptyMap()
                : fragments.stream()
                .skip(1)
                .flatMap(f -> f.mapping().nodeIds().stream())
                .collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));

            QueryProperties qryProps = qry.context().unwrap(QueryProperties.class);
            boolean keepBinary = qryProps == null || qryProps.keepBinary();

            // Start remote execution.
            for (int i = 1; i < fragments.size(); i++) {
                fragment = fragments.get(i);
                fragmentDesc = new FragmentDescription(
                    fragment.fragmentId(),
                    execPlan.mapping(fragment),
                    execPlan.target(fragment),
                    execPlan.remotes(fragment));

                Throwable ex = null;
                byte[] parametersMarshalled = null;

                for (UUID nodeId : fragmentDesc.nodeIds()) {
                    if (ex != null)
                        qry.onResponse(nodeId, fragment.fragmentId(), ex);
                    else {
                        try {
                            SessionContextImpl sesCtx = qry.context().unwrap(SessionContextImpl.class);

                            QueryStartRequest req = new QueryStartRequest(
                                qry.id(),
                                qry.localQueryId(),
                                qry.context().schemaName(),
                                fragment.serialized(),
                                ectx.topologyVersion(),
                                nodeId.equals(locNodeId) ? fragmentDesc : fragmentDesc.preparedToSend(),
                                fragmentsPerNode.get(nodeId).intValue(),
                                qry.parameters(),
                                parametersMarshalled,
                                timeout,
                                ectx.getQryTxEntries(),
                                sesCtx == null ? null : sesCtx.attributes(),
                                keepBinary
                            );

                            messageService().send(nodeId, req);

                            // Avoid marshaling of the same parameters for other nodes.
                            if (parametersMarshalled == null)
                                parametersMarshalled = req.parametersMarshalled();
                        }
                        catch (Throwable e) {
                            qry.onResponse(nodeId, fragment.fragmentId(), ex = e);
                        }
                    }
                }
            }

            perfStatQueryPlan(qry, plan.textPlan());
            historyTrackerQueryPlan(qry, plan.textPlan());

            HeavyQueriesTracker.ResultSetChecker resultSetChecker = ctx.query().runningQueryManager()
                .heavyQueriesTracker().resultSetChecker(qry);

            Consumer<List<Object>> onRow;

            // Fire EVT_CACHE_QUERY_OBJECT_READ on initiator node before return result to cursor.
            if (qryProps != null && qryProps.cacheName() != null && evtMgr.isRecordable(EVT_CACHE_QUERY_OBJECT_READ)) {
                ClusterNode locNode = ctx.discovery().localNode();
                UUID subjId = SecurityUtils.securitySubjectId(ctx);

                onRow = row -> {
                    evtMgr.record(new CacheQueryReadEvent<>(
                        locNode,
                        "SQL fields query result set row read.",
                        EVT_CACHE_QUERY_OBJECT_READ,
                        CacheQueryType.SQL_FIELDS.name(),
                        qryProps.cacheName(),
                        null,
                        qry.sql(),
                        null,
                        null,
                        qry.parameters(),
                        subjId,
                        null,
                        null,
                        null,
                        null,
                        row));

                    resultSetChecker.checkOnFetchNext();
                };
            }
            else
                onRow = row -> resultSetChecker.checkOnFetchNext();

            Runnable onClose = () -> {
                if (udfQry) // Restore UDF queries limit.
                    udfQryLimit.getAndIncrement();

                if (perfStatProc.enabled()) {
                    perfStatProc.queryRowsProcessed(
                        GridCacheQueryType.SQL_FIELDS,
                        qry.initiatorNodeId(),
                        qry.localQueryId(),
                        "Fetched",
                        resultSetChecker.fetchedSize()
                    );
                }

                ctx.query().runningQueryManager().onFullyFetched(resultSetChecker.fetchedSize());

                resultSetChecker.checkOnClose();
            };

            Iterator<List<?>> it = iteratorsHolder().iterator(new ConvertingClosableIterator<>(qry.iterator(),
                rowTransformer(keepBinary, userColCnt, onRow), onClose));

            // Make yet another tracking layer for cursor.getAll(), so tracking hierarchy will look like:
            // Row tracker -> Cursor memory tracker -> Query memory tracker -> Global memory tracker.
            // It's required, since query memory tracker can be closed concurrently during getAll() and
            // tracked data for cursor can be lost without additional tracker.
            MemoryTracker curMemoryTracker = QueryMemoryTracker.create(qryMemoryTracker, cfg.getQueryMemoryQuota());

            return new ListFieldsQueryCursor<>(plan, it, ectx, curMemoryTracker);
        }
        catch (Exception e) {
            if (udfQry) // Restore UDF queries limit.
                udfQryLimit.getAndIncrement();

            throw e;
        }
    }

    /**
     * Creates a row transformer that converts the internal row representation to a list of user-visible values.
     *
     * @param keepBinary Whether to keep user-visible values in binary form.
     * @param userColCnt Number of user-visible columns preceding any internal lock columns.
     * @param onRow Callback invoked once per converted row.
     * @return Row transformer for the result cursor.
     */
    private Function<Row, List<Object>> rowTransformer(boolean keepBinary, int userColCnt, Consumer<List<Object>> onRow) {
        return row -> {
            int size = handler.columnCount(row);
            List<Object> res = new ArrayList<>(size);

            for (int i = 0; i < size; i++) {
                Object val = handler.get(i, row);

                if (!keepBinary && i < userColCnt)
                    val = CacheObjectUtils.unwrapBinaryIfNeeded(objValCtx, val, false, true, null);

                res.add(val);
            }

            onRow.accept(res);

            return res;
        };
    }

    /** */
    private void checkPermissions(IgniteRel root) {
        IgniteRelShuttle shuttle = new IgniteRelShuttle() {
            @Override public IgniteRel visit(IgniteTableModify rel) {
                return authorize(rel, rel.getOperation() == TableModify.Operation.DELETE ?
                    IgniteTable.Operation.REMOVE : IgniteTable.Operation.PUT);
            }

            @Override public IgniteRel visit(IgniteTableScan rel) {
                return authorize(rel, IgniteTable.Operation.READ);
            }

            @Override public IgniteRel visit(IgniteIndexScan rel) {
                return authorize(rel, IgniteTable.Operation.READ);
            }

            @Override public IgniteRel visit(IgniteIndexCount rel) {
                return authorize(rel, IgniteTable.Operation.READ);
            }

            @Override public IgniteRel visit(IgniteIndexBound rel) {
                return authorize(rel, IgniteTable.Operation.READ);
            }

            private IgniteRel authorize(IgniteRel rel, IgniteTable.Operation op) {
                rel.getTable().unwrap(IgniteTable.class).authorize(op);

                return rel;
            }
        };

        shuttle.visit(root);
    }

    /** */
    private FieldsQueryCursor<List<?>> executeExplain(ExplainPlan plan) {
        QueryCursorImpl<List<?>> cur = new QueryCursorImpl<>(singletonList(singletonList(plan.plan())));
        cur.fieldsMeta(plan.fieldsMeta().queryFieldsMetadata(Commons.typeFactory()));

        return cur;
    }

    /** */
    private void executeFragment(Query<Row> qry, FragmentPlan plan, ExecutionContext<Row> ectx) {
        UUID origNodeId = ectx.originatingNodeId();

        Outbox<Row> node = new LogicalRelImplementor<>(
            ectx,
            partitionService(),
            mailboxRegistry(),
            exchangeService(),
            failureProcessor()
        )
            .go(plan.root());

        qry.addFragment(new RunningFragment<>(plan.root(), node, ectx));

        node.init();

        if (!qry.isExchangeWithInitNodeStarted(ectx.fragmentId())) {
            try {
                messageService().send(origNodeId, new QueryStartResponse(qry.id(), ectx.fragmentId(), null));
            }
            catch (IgniteCheckedException e) {
                throw new IgniteException("Failed to send reply. [nodeId=" + origNodeId + ']', e);
            }
        }
    }

    /** */
    private void onMessage(UUID nodeId, final QueryStartRequest msg) {
        assert nodeId != null && msg != null;

        try {
            if (!locNodeId.equals(nodeId))
                msg.afterReceive();

            Query<Row> qry = (Query<Row>)qryReg.register(
                new Query<>(
                    msg.queryId(),
                    nodeId,
                    null,
                    exchangeSvc,
                    (q, ex) -> qryReg.unregister(q.id(), ex),
                    log,
                    msg.totalFragmentsCount()
                )
            );

            boolean keepBinaryMode = msg.keepBinaryMode();
            QueryProperties qryProps = new QueryProperties(null, keepBinaryMode, false);

            final BaseQueryContext qctx = createQueryContext(
                msg.applicationAttributes() == null ?
                    Contexts.of(qryProps) :
                    Contexts.of(new SessionContextImpl(msg.applicationAttributes()), qryProps),
                msg.schema());

            FragmentPlan fragmentPlan = fragmentPlanCache.computeIfAbsent(msg.root(), k -> prepareFragment(qctx, k));

            ExecutionContext<Row> ectx = new ExecutionContext<>(
                qctx,
                taskExecutor(),
                injectSvc,
                msg.queryId(),
                locNodeId,
                nodeId,
                msg.topologyVersion(),
                msg.fragmentDescription(),
                handler,
                qry.createMemoryTracker(memoryTracker, cfg.getQueryMemoryQuota()),
                createIoTracker(nodeId, msg.originatingQueryId()),
                msg.timeout(),
                Commons.parametersMap(msg.parameters()),
                msg.queryTransactionEntries()
            );

            executeFragment(qry, fragmentPlan, ectx);
        }
        catch (Throwable ex) {
            U.error(log, "Failed to start query fragment ", ex);

            mailboxRegistry.outboxes(msg.queryId(), msg.fragmentId(), -1)
                .forEach(Outbox::close);
            mailboxRegistry.inboxes(msg.queryId(), msg.fragmentId(), -1)
                .forEach(Inbox::close);

            try {
                messageService().send(nodeId, new QueryStartResponse(msg.queryId(), msg.fragmentId(), ex));
            }
            catch (IgniteCheckedException e) {
                U.error(log, "Error occurred during send error message: " + X.getFullStackTrace(e));
            }
            finally {
                Query<?> qry = qryReg.query(msg.queryId());

                if (qry != null)
                    qry.onError(ex);
            }
        }
    }

    /** */
    private void onMessage(UUID nodeId, QueryStartResponse msg) {
        assert nodeId != null && msg != null;

        Query<?> qry = qryReg.query(msg.queryId());

        if (qry != null) {
            assert qry instanceof RootQuery : "Unexpected query object: " + qry;

            ((RootQuery<Row>)qry).onResponse(nodeId, msg.fragmentId(), msg.error());
        }
    }

    /** */
    private void onMessage(UUID nodeId, CalciteErrorMessage msg) {
        assert nodeId != null && msg != null;

        Query<?> qry = qryReg.query(msg.queryId());

        if (qry != null && qry.state() != QueryState.CLOSED) {
            assert qry instanceof RootQuery : "Unexpected query object: " + qry;

            Exception e = new RemoteException(nodeId, msg.queryId(), msg.fragmentId(), msg.error());

            if (X.hasCause(msg.error(), QueryCancelledException.class)) {
                e = new IgniteSQLException(
                    "The query was cancelled while executing.",
                    IgniteQueryErrorCode.QUERY_CANCELED,
                    e
                );
            }

            qry.onError(e);
        }
    }

    /** */
    private void onNodeLeft(UUID nodeId) {
        qryReg.runningQueries()
            .forEach((qry) -> qry.onNodeLeft(nodeId));
    }

    /** */
    private IoTracker createIoTracker(UUID originatingNodeId, long originatingQryId) {
        return perfStatProc.enabled() ?
            new PerformanceStatisticsIoTracker(perfStatProc, originatingNodeId, originatingQryId) :
            NoOpIoTracker.INSTANCE;
    }

    /** */
    private void perfStatQueryPlan(RootQuery<Row> qry, String plan) {
        if (perfStatProc.enabled())
            perfStatProc.queryProperty(GridCacheQueryType.SQL_FIELDS, qry.initiatorNodeId(), qry.localQueryId(), "Query plan", plan);
    }

    /** */
    private void historyTrackerQueryPlan(RootQuery<Row> qry, String plan) {
        if (ctx.query().runningQueryManager().planHistoryTracker().enabled()) {
            ctx.query().runningQueryManager().planHistoryTracker().addPlan(
                plan,
                qry.sql(),
                qry.context().schemaName(),
                qry.context().isLocal(),
                CalciteQueryEngineConfiguration.ENGINE_NAME
            );
        }
    }

    /**
     * Rolls back the user transaction which has a timed out operation in progress.
     *
     * <p>Marking the transaction as rollback only is not enough: the operation still waits for the key lock and
     * the transaction can't be finished by its owner until this lock is acquired.
     *
     * @param userTx User transaction, suspended for the query execution time.
     */
    private static void rollbackUserTxOnTimeout(GridNearTxLocal userTx) {
        try {
            // Attach the transaction back to the caller thread, so subsequent operations of this thread
            // are rejected instead of being executed outside of the rolled back transaction.
            userTx.resume();
        }
        catch (IgniteCheckedException ignored) {
            // Transaction is already invalidated (for example, timed out).
        }

        // Rollback in "async" mode (without thread map clearing) cancels the lock acquisition in progress.
        userTx.rollbackNearTxLocalAsync(false, false);
    }

    /** */
    private long checkAndReturnTimeout(RootQuery<Row> qry) {
        long timeout = qry.remainingTime();

        if (timeout == 0) {
            throw new IgniteSQLException("The query was cancelled due to timeout", IgniteQueryErrorCode.QUERY_CANCELED,
                new QueryCancelledException());
        }

        return timeout;
    }
}

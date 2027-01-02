// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.doris.mtmv.ivm;

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.Partition;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mtmv.MTMVPartitionUtil;
import org.apache.doris.mtmv.MTMVPlanUtil;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Definition;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowPolicy;
import org.apache.doris.mtmv.ivm.window.WindowCommit;
import org.apache.doris.mtmv.ivm.window.WindowPublication;
import org.apache.doris.mtmv.ivm.window.WindowRefreshBatch.Candidate;
import org.apache.doris.mtmv.ivm.window.WindowRefreshInput;
import org.apache.doris.mtmv.ivm.window.WindowRefreshInput.Snapshot;
import org.apache.doris.mtmv.ivm.window.WindowResultListener;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Topology;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundResultSink;
import org.apache.doris.nereids.analyzer.UnboundTableSink;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.Sink;
import org.apache.doris.nereids.trees.plans.commands.info.DMLCommandType;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.thrift.TPartialUpdateNewRowPolicy;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Minimal orchestration entry point for incremental refresh.
 */
public class IvmIncrRefreshManager {
    private static final Logger LOG = LogManager.getLogger(IvmIncrRefreshManager.class);
    public static final String DEBUG_POINT_FORCE_FALLBACK_REASON =
            "IvmIncrRefreshManager.doRefresh.force_fallback_reason";

    public IvmIncrRefreshManager() {
    }

    /** Start from a certified base snapshot or empty origin, without a synthetic predecessor transaction. */
    public Optional<Snapshot> startWindow(IvmIncrRefreshContext context, Definition definition, Database sourceDb,
            Topology topology, long throughTso, long timeoutMs, long readyAtMillis, long nowMillis) throws Exception {
        long epoch = ownerEpoch(context, timeoutMs, readyAtMillis, nowMillis);
        MTMV view = context.getMtmv();
        long version = view.getSchemaChangeVersion();
        validateInitialTarget(view, definition, topology);
        var pending = topology.hasBaseSnapshot()
                ? Optional.of(WindowRefreshInput.readBase(context.getConnectContext(), sourceDb, definition,
                        topology, view.getId(), throughTso))
                : WindowRefreshInput.readFirst(context.getConnectContext(), sourceDb, definition,
                        topology, view.getId(), throughTso, timeoutMs, readyAtMillis, nowMillis);
        if (pending.isEmpty()) {
            return Optional.empty();
        }
        Candidate<String> batch = pending.get();
        if (batch.replacements().isEmpty()) {
            throw new IllegalStateException("An initial window publication requires a nonempty result");
        }
        view.validateIvmRefreshStart(version);
        validateInitialTarget(view, definition, topology);
        WindowCommit visible = insertWindow(context, definition, topology, batch, epoch, 0);
        return Optional.of(Snapshot.first(topology, batch, visible));
    }

    static void validateInitialTarget(MTMV view, Definition definition, Topology topology) {
        topology.bootstrapTso();
        view.readLock();
        try {
            if (view.getWindowPublication() != null || !view.isIvmUniqueKeysTable()
                    || definition.source().getId() != topology.tableId()
                    || !ContinuousWindowPolicy.fromProperties(view.getMvProperties()).equals(
                            Optional.of(definition.policy()))
                    || view.getPartitions().isEmpty() || !view.getAllTempPartitions().isEmpty()
                    || view.getPartitions().stream().anyMatch(p ->
                            p.getVisibleVersion() != Partition.PARTITION_INIT_VERSION
                            || p.getCommittedVersion() != Partition.PARTITION_INIT_VERSION)) {
                throw new IllegalStateException("Window bootstrap requires a pristine matching target");
            }
        } finally {
            view.readUnlock();
        }
    }

    private static long ownerEpoch(IvmIncrRefreshContext context, long timeoutMs, long readyAtMillis, long nowMillis) {
        Env env = Env.getCurrentEnv();
        long epoch = env.getEpoch();
        if (!env.isMaster() || !env.isReady() || context.getAuditStmt() == null
                || context.getQueryIdConsumer() == null || timeoutMs <= 0 || readyAtMillis < 0
                || nowMillis < readyAtMillis) {
            throw new IllegalStateException("Invalid window refresh owner or wake-up");
        }
        return epoch;
    }

    /**
     * Execute a timer or commit wake-up against a previously verified visible snapshot.
     * No ordinary IVM fallback is valid here: its MIN_DELTA scan loses event-time history.
     * The caller retains the predecessor until this method returns its visible successor.
     */
    public Optional<Snapshot> refreshWindow(IvmIncrRefreshContext context, Definition definition,
            Database sourceDb, Snapshot snapshot, long throughTso, long timeoutMs,
            long readyAtMillis, long nowMillis) throws Exception {
        MTMV view = context.getMtmv();
        long epoch = ownerEpoch(context, timeoutMs, readyAtMillis, nowMillis);
        long version = view.getSchemaChangeVersion();
        validateWindowSnapshot(view, definition, snapshot);
        Optional<Candidate<String>> pending = WindowRefreshInput.read(context.getConnectContext(), sourceDb,
                definition, snapshot, throughTso, timeoutMs, readyAtMillis, nowMillis);
        if (pending.isEmpty()) {
            return Optional.empty();
        }
        Candidate<String> batch = pending.get();
        view.validateIvmRefreshStart(version);
        if (batch.replacements().isEmpty()) {
            // A deferred repair or a net-zero delta still consumes input. Do not emit a synthetic CDC row.
            return Optional.of(snapshot.advance(batch, view.publishWindowProgress(batch, epoch,
                    snapshot.checkpoint().transactionId())));
        }
        WindowCommit visible = insertWindow(context, definition, snapshot.topology(), batch, epoch,
                snapshot.checkpoint().transactionId());
        return Optional.of(snapshot.advance(batch, visible));
    }

    private static WindowCommit insertWindow(IvmIncrRefreshContext context, Definition definition,
            Topology topology, Candidate<String> batch, long epoch, long previous) throws Exception {
        MTMV view = context.getMtmv();
        WindowResultListener listener = new WindowResultListener(view, batch, epoch, previous, topology);
        StatementContext statement = new StatementContext(context.getConnectContext(),
                new OriginStatement(view.getQuerySql(), 0));
        context.getConnectContext().setStatementContext(statement);
        InsertIntoTableCommand insert = WindowResultPlan.build(view, definition, batch);
        insert.setInsertExecutorListener(listener);
        try {
            try {
                MTMVPlanUtil.executeCommand(context.getConnectContext(), insert, statement,
                        context.getAuditStmt(), context.getExecutorConsumer());
            } finally {
                context.getQueryIdConsumer().accept(DebugUtil.printId(context.getConnectContext().queryId()));
            }
            return listener.requireVisible();
        } catch (Exception e) {
            var bound = listener.attempt();
            if (bound.isEmpty()) {
                throw e;
            }
            throw new WindowPendingInsert(view, topology, batch, bound.get(), e);
        }
    }

    static void validateWindowSnapshot(MTMV view, Definition definition, Snapshot snapshot) throws Exception {
        if (view.getId() != snapshot.checkpoint().viewId() || !view.isIvmUniqueKeysTable()
                || definition.source().getId() != snapshot.topology().tableId()
                || !ContinuousWindowPolicy.fromProperties(view.getMvProperties()).equals(
                        Optional.of(definition.policy()))) {
            throw new IllegalStateException("Window definition or source generation changed");
        }
        view.readLock();
        try {
            WindowPublication publication = view.getWindowPublication();
            if (publication == null || publication.publishing() || publication.visible() == null
                    || !snapshot.checkpoint().encode().equals(publication.visible().encode())) {
                throw new IllegalStateException("Window snapshot is not the latest visible result");
            }
        } finally {
            view.readUnlock();
        }
    }

    public IvmIncrRefreshResult doRefresh(IvmIncrRefreshContext context) throws Exception {
        Objects.requireNonNull(context, "context can not be null");
        MTMV mtmv = context.getMtmv();
        Objects.requireNonNull(context.getAuditStmt(), "auditStmt can not be null");
        Objects.requireNonNull(context.getQueryIdConsumer(), "queryIdConsumer can not be null");
        if (mtmv.getWindowPublication() != null
                || ContinuousWindowPolicy.fromProperties(mtmv.getMvProperties()).isPresent()) {
            throw new IllegalStateException("A continuous window cannot use an ordinary incremental refresh");
        }
        String forceFallbackReason = DebugPointUtil.getDebugParamOrDefault(
                DEBUG_POINT_FORCE_FALLBACK_REASON, "reason", "");
        if (!forceFallbackReason.isEmpty()) {
            return IvmIncrRefreshResult.fallback(
                    IvmFailureReason.valueOf(forceFallbackReason), "forced by debug point");
        }
        try {
            executeInternalRefresh(context);
            return IvmIncrRefreshResult.success();
        } catch (IvmException e) {
            IvmIncrRefreshResult result = IvmIncrRefreshResult.fallback(
                    e.getFailureReason(), e.getMessage());
            LOG.warn("IVM refresh fell back for mv={}, result={}", mtmv.getName(), result, e);
            return result;
        } catch (Exception e) {
            String detail = Util.getRootCauseMessage(e);
            Optional<IvmFailureReason> failureReason = IvmFailureClassifier.classifyExecutionFailure(detail);
            if (failureReason.isEmpty()) {
                throw e;
            }
            IvmIncrRefreshResult result = IvmIncrRefreshResult.fallback(failureReason.get(), detail);
            LOG.warn("IVM execution guard fell back for mv={}, result={}", mtmv.getName(), result, e);
            return result;
        } finally {
            context.getQueryIdConsumer().accept(DebugUtil.printId(context.getConnectContext().queryId()));
        }
    }

    @VisibleForTesting
    void executeInternalRefresh(IvmIncrRefreshContext context) throws Exception {
        MTMV mtmv = context.getMtmv();
        StatementContext statementContext = new StatementContext(
                context.getConnectContext(), new OriginStatement(mtmv.getQuerySql(), 0));
        // SET_VAR hints are applied while parsing the MV query, before executeCommand runs.
        context.getConnectContext().setStatementContext(statementContext);
        // The delta may only read the base partitions the MV's partition definition keeps. A base
        // partition outside that set, expired by partition_sync_limit, would otherwise still be
        // read through the delta and the join-opposite snapshot, and its rows would have no MV
        // partition to land in. A base partition inside the set stays readable even when its MV
        // partition is not there yet, so that the refresh still reports the missing partition and
        // recovers it by syncing.
        Map<BaseTableInfo, Set<Long>> scopePartitionIds =
                MTMVPartitionUtil.generateRelatedBasePartitionIds(mtmv).orElse(Collections.emptyMap());
        statementContext.setIvmRewriteContext(
                Optional.of(IvmRewriteContext.incremental(mtmv, scopePartitionIds)));
        // Excluded trigger tables do not produce delta and must not be validated for
        // changelog / key-type support during the incremental analyze.
        statementContext.setExcludedTriggerTables(mtmv.getExcludedTriggerTables());
        InsertIntoTableCommand command = buildInsertCommand(mtmv);
        MTMVPlanUtil.executeCommand(context.getConnectContext(), command,
                statementContext, context.getAuditStmt(), context.getExecutorConsumer());
    }

    @VisibleForTesting
    public InsertIntoTableCommand buildInsertCommand(MTMV mtmv) {
        return buildInsertCommand(parseInsertQueryPlan(mtmv), mtmv);
    }

    /**
     * Build the result-producing query for REFRESH ... INCREMENTAL WITH DRY RUN.
     */
    public LogicalPlan buildQueryPlan(MTMV mtmv) {
        return new UnboundResultSink<>(parseInsertQueryPlan(mtmv));
    }

    @VisibleForTesting
    InsertIntoTableCommand buildInsertCommand(LogicalPlan queryPlan, MTMV mtmv) {
        Objects.requireNonNull(queryPlan, "queryPlan can not be null");
        Objects.requireNonNull(mtmv, "mtmv can not be null");
        List<String> sinkColumns = mtmv.getInsertedColumnNames();
        List<String> mvNameParts = ImmutableList.of(
                InternalCatalog.INTERNAL_CATALOG_NAME,
                mtmv.getQualifiedDbName(),
                mtmv.getName());
        UnboundTableSink<LogicalPlan> sink = new UnboundTableSink<>(
                mvNameParts, sinkColumns, ImmutableList.of(),
                false, ImmutableList.of(), false,
                TPartialUpdateNewRowPolicy.APPEND, DMLCommandType.INSERT,
                Optional.empty(), Optional.empty(), queryPlan);
        return new InsertIntoTableCommand(sink, Optional.empty(), Optional.empty(), Optional.empty());
    }

    private LogicalPlan parseInsertQueryPlan(MTMV mtmv) {
        Plan plan = new NereidsParser().parseSingle(mtmv.getQuerySql());
        if (plan instanceof Sink) {
            plan = plan.child(0);
        }
        return (LogicalPlan) plan;
    }

}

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

package org.apache.doris.mtmv.ivm.window;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.stream.BaseTableStream.StreamScanType;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeNameFormat;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mtmv.MTMVPartitionInfo.MTMVPartitionType;
import org.apache.doris.mtmv.MTMVRefreshEnum.RefreshMethod;
import org.apache.doris.mtmv.MTMVRefreshEnum.RefreshTrigger;
import org.apache.doris.mtmv.MTMVRefreshInfo;
import org.apache.doris.mtmv.MTMVRelation;
import org.apache.doris.mtmv.ivm.IvmUtil;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.analyzer.UnboundResultSink;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand.ExplainLevel;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalCheckPolicy;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableStreamScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.OriginStatement;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Binds a continuous window definition without ordinary IVM normalization or physical planning. */
public final class ContinuousWindowAnalyzer {
    public enum OutputKind {
        WINDOW_START, GROUP_KEY, COUNT, SUM
    }

    /** A result column in SELECT order, with its source input when applicable. */
    public record Output(OutputKind kind, String name, DataType type, Optional<SlotReference> input) {
        public boolean nullable() {
            return (kind == OutputKind.GROUP_KEY || kind == OutputKind.SUM) && input.orElseThrow().nullable();
        }
    }

    /** Bindings for a dedicated window plan. Source and history capabilities need runtime revalidation. */
    public record Definition(ContinuousWindowPolicy policy, OlapTable source, SlotReference eventTime,
            List<Output> outputs) {
        public Definition {
            outputs = List.copyOf(outputs);
        }

        /** The snapshot planner can preview additional layouts that the incremental writer cannot encode. */
        public Output runtimeGroup() {
            List<Output> groups = outputs.stream().filter(o -> o.kind() == OutputKind.GROUP_KEY).toList();
            if (groups.size() != 1 || !(groups.get(0).type().isIntegralType()
                    || (groups.get(0).type() instanceof VarcharType varchar && varchar.getLen() > 0))) {
                throw new AnalysisException("Window result requires one integral or bounded VARCHAR group key");
            }
            return groups.get(0);
        }
    }

    private ContinuousWindowAnalyzer() {
    }

    /** Validate the runtime without creating a stream, scheduling work or changing the source. */
    public static void validateRuntimeSource(Definition definition) {
        String prefix = "Continuous window IVM activation is unavailable: ";
        try {
            definition.runtimeGroup();
            OlapTable source = definition.source();
            if (source.getChangelogPeriodId() <= 0) {
                throw new AnalysisException("period zero has no durable recording boundary; "
                        + "a process-local empty source witness cannot be restored by CREATE");
            }
            if (!(source.getDatabase() instanceof Database db)) {
                throw new AnalysisException("window source database is unavailable");
            }
            WindowSourceFence.captureTopology(db, source);
            WindowSourceFence.backendEpochs(Env.getCurrentSystemInfo().getAllBackendsByAllCluster());
        } catch (UserException | AnalysisException e) {
            throw new AnalysisException(prefix + e.getMessage(), e);
        }
    }

    /** Runtime configuration must cover the entire source. */
    public static void validateSourceScope(Map<String, String> mvProperties) {
        if (mvProperties.containsKey(PropertyAnalyzer.PROPERTIES_EXCLUDED_TRIGGER_TABLES)
                || mvProperties.containsKey(PropertyAnalyzer.PROPERTIES_PARTITION_SYNC_LIMIT)
                || mvProperties.containsKey(PropertyAnalyzer.PROPERTIES_IVM_PARTITION_WINDOW_LIMIT)) {
            throw new AnalysisException("Continuous window IVM requires all source transactions and partitions");
        }
    }

    /**
     * Rebind the persisted definition in the supplied refresh context. The owner still has to
     * validate its source fence and publication checkpoint before using the result.
     */
    public static Definition rebind(ConnectContext ctx, MTMV view) throws UserException {
        ContinuousWindowPolicy policy;
        String sql;
        BaseTableInfo source;
        view.readMvLock();
        try {
            policy = ContinuousWindowPolicy.fromProperties(view.getMvProperties())
                    .orElseThrow(() -> new AnalysisException(
                            "Materialized view has no enabled continuous window policy"));
            MTMVRefreshInfo refresh = view.getRefreshInfo();
            if (!view.isIvmUniqueKeysTable() || !view.isUniqKeyMergeOnWrite() || view.isUseForRewrite()
                    || refresh == null || refresh.getBuildMode() == null || view.getMvPartitionInfo() == null
                    || view.getMvPartitionInfo().getPartitionType() != MTMVPartitionType.SELF_MANAGE) {
                throw new AnalysisException("Invalid continuous window materialized view metadata");
            }
            validateRefresh(refresh);
            validateSourceScope(view.getMvProperties());
            MTMVRelation relation = view.getRelation();
            if (relation == null || relation.getBaseTables() == null || relation.getBaseTables().size() != 1) {
                throw new AnalysisException("Continuous window metadata requires exactly one source binding");
            }
            source = relation.getBaseTables().iterator().next();
            if (source == null) {
                throw new AnalysisException("Continuous window metadata is missing its source binding");
            }
            sql = view.getQuerySql();
        } finally {
            view.readMvUnlock();
        }
        if (sql == null || sql.isBlank()) {
            throw new AnalysisException("Continuous window materialized view is missing its defining query");
        }

        ConnectContext previous = ConnectContext.get();
        StatementContext original = ctx.getStatementContext();
        try (StatementContext stmt = new StatementContext(ctx, new OriginStatement(sql, 0))) {
            ctx.setThreadLocalInfo();
            ctx.setStatementContext(stmt);
            LogicalPlan parsed = new NereidsParser().parseSingle(sql);
            if (!(parsed instanceof UnboundResultSink<?> sink)) {
                throw new AnalysisException("Continuous window metadata requires a single SELECT query");
            }
            Definition definition = bindQuery(stmt, (LogicalPlan) sink.child(), policy);
            validateRuntimeDefinition(definition);
            // Window state cannot carry over to a newly created table with the same name.
            if (!source.equals(new BaseTableInfo(definition.source()))
                    || source.getTableId() != definition.source().getId()) {
                throw new AnalysisException("Continuous window source binding or table generation changed");
            }
            List<Column> columns = view.getBaseSchema(false);
            if (columns.size() != definition.outputs().size()) {
                throw new AnalysisException("Continuous window output count does not match stored columns");
            }
            for (int i = 0; i < columns.size(); i++) {
                Output output = definition.outputs().get(i);
                Column column = columns.get(i);
                if (!output.name().equals(column.getName()) || column.isGeneratedColumn()
                        || output.nullable() != column.isAllowNull()
                        || !output.type().equals(DataType.fromCatalogType(column.getType()))) {
                    throw new AnalysisException(
                            "Continuous window output does not match stored column " + output.name());
                }
            }
            return definition;
        } finally {
            ctx.setStatementContext(original);
            if (previous == null) {
                ConnectContext.remove();
            } else {
                previous.setThreadLocalInfo();
            }
        }
    }

    /** Validate the definition used by the incremental result writer. */
    public static void validateRuntimeDefinition(Definition definition) {
        definition.runtimeGroup();
        for (Output output : definition.outputs()) {
            String name = output.name();
            String upperName = name.toUpperCase(Locale.ROOT);
            if (IvmUtil.isIvmHiddenColumn(upperName) || IvmUtil.isCommonHiddenSlot(upperName)) {
                throw new AnalysisException("Reserved continuous window output column " + name);
            }
            try {
                FeNameFormat.checkColumnName(name);
            } catch (org.apache.doris.common.AnalysisException e) {
                throw new AnalysisException(e.getMessage(), e);
            }
        }
    }

    public static void validateRefresh(MTMVRefreshInfo refreshInfo) {
        if (refreshInfo.getRefreshMethod() != RefreshMethod.INCREMENTAL || refreshInfo.allowFallback()
                || refreshInfo.getRefreshTriggerInfo() == null
                || refreshInfo.getRefreshTriggerInfo().getRefreshTrigger() != RefreshTrigger.COMMIT) {
            throw new AnalysisException("Continuous window IVM requires REFRESH INCREMENTAL ON COMMIT"
                    + " without FALLBACK");
        }
    }

    public static Definition analyze(ConnectContext ctx, LogicalPlan query, ContinuousWindowPolicy policy)
            throws UserException {
        StatementContext original = ctx.getStatementContext();
        try (StatementContext statement = new StatementContext(ctx,
                original == null ? null : original.getOriginStatement())) {
            ctx.setStatementContext(statement);
            return bindQuery(statement, query, policy);
        } finally {
            ctx.setStatementContext(original);
        }
    }

    private static Definition bindQuery(StatementContext statement, LogicalPlan query, ContinuousWindowPolicy policy)
            throws UserException {
        validateQueryShape(query);
        NereidsPlanner planner = new NereidsPlanner(statement);
        Plan bound = planner.planWithLock(new UnboundResultSink<>(query),
                PhysicalProperties.ANY, ExplainLevel.ANALYZED_PLAN);
        if (!statement.getHints().isEmpty()) {
            throw new AnalysisException("Continuous window IVM does not support query hints");
        }
        return bind(bound, policy);
    }

    private static void validateQueryShape(LogicalPlan query) {
        LogicalAggregate<?> aggregate = requireAggregate(query);
        Plan relation = unwrapAlias(aggregate.child());
        if (relation instanceof LogicalCheckPolicy<?>) {
            relation = unwrapAlias(relation.child(0));
        }
        if (!(relation instanceof UnboundRelation)) {
            throw new AnalysisException("Continuous window IVM requires a single internal OLAP base table");
        }
    }

    private static LogicalAggregate<?> requireAggregate(Plan query) {
        if (!(query instanceof LogicalAggregate<?> aggregate) || aggregate.getSourceRepeat().isPresent()) {
            throw new AnalysisException("Continuous window IVM requires a single SELECT with GROUP BY");
        }
        return aggregate;
    }

    private static Expression unalias(NamedExpression expression) {
        return expression instanceof Alias ? expression.child(0) : expression;
    }

    private static Plan unwrapAlias(Plan plan) {
        return plan instanceof LogicalSubQueryAlias<?> ? plan.child(0) : plan;
    }

    private static Definition bind(Plan plan, ContinuousWindowPolicy policy) {
        Plan query = plan instanceof LogicalSink<?> ? plan.child(0) : plan;
        LogicalAggregate<?> aggregate = requireAggregate(query instanceof LogicalProject<?> ? query.child(0) : query);
        Plan input = aggregate.child();
        Plan relation = input;
        // Nereids inserts a pruning projection and the MOW delete-sign filter while binding a direct scan.
        if (relation instanceof LogicalProject<?>) {
            relation = relation.child(0);
        }
        relation = unwrapAlias(relation);
        if (relation instanceof LogicalFilter<?> filter && isDeleteSignFilter(filter)) {
            relation = filter.child();
        }
        if (!(relation instanceof LogicalOlapScan scan) || scan instanceof LogicalOlapTableStreamScan
                || scan.getQualifier().isEmpty()
                || !InternalCatalog.INTERNAL_CATALOG_NAME.equals(scan.getQualifier().get(0))
                || scan.getTable().getType() != TableType.OLAP) {
            throw new AnalysisException("Continuous window IVM requires a single internal OLAP base table");
        }
        if (!scan.getManuallySpecifiedPartitions().isEmpty() || !scan.getManuallySpecifiedTabletIds().isEmpty()
                || scan.isIndexSelected() || scan.getTableSample().isPresent() || scan.getScanParams().isPresent()
                || !scan.getHints().isEmpty()) {
            throw new AnalysisException("Continuous window IVM requires an unrestricted base table scan");
        }
        OlapTable source = scan.getTable();
        validateSource(source);
        SlotReference eventTime = scan.getOutput().stream()
                .filter(SlotReference.class::isInstance)
                .map(SlotReference.class::cast)
                .filter(slot -> slot.getOriginalColumn().filter(Column::isVisible)
                        .map(column -> column.getName().equalsIgnoreCase(policy.eventTimeColumn())).orElse(false))
                .findFirst()
                .orElseThrow(() -> new AnalysisException("ivm_window.event_time_column must name a base column: "
                        + policy.eventTimeColumn()));
        validateEventTime(eventTime, policy);
        Set<Slot> grouping = new HashSet<>();
        for (Expression expr : aggregate.getGroupByExpressions()) {
            SlotReference slot = requireBaseColumn(expr, input, "GROUP BY");
            if (!slot.equals(eventTime) && !isGroupKeyType(slot.getDataType())) {
                throw new AnalysisException("Unsupported continuous window GROUP BY type: " + slot.getDataType());
            }
            if (!grouping.add(slot)) {
                throw new AnalysisException("Continuous window GROUP BY columns must be unique");
            }
        }
        if (!grouping.contains(eventTime)) {
            throw new AnalysisException("Continuous window GROUP BY must include ivm_window.event_time_column");
        }
        List<Output> outputs = bindOutputs(query, aggregate, input, eventTime, grouping);
        return new Definition(policy, source, eventTime, outputs);
    }

    private static boolean isDeleteSignFilter(LogicalFilter<?> filter) {
        if (filter.getConjuncts().size() != 1) {
            return false;
        }
        Expression predicate = filter.getConjuncts().iterator().next();
        return predicate instanceof EqualTo equalTo
                && equalTo.left() instanceof SlotReference slot && Column.DELETE_SIGN.equals(slot.getName())
                && equalTo.right() instanceof TinyIntLiteral zero && zero.getLongValue() == 0;
    }

    private static void validateSource(OlapTable source) {
        if (source.isTemporary() || !source.isUniqKeyMergeOnWrite()
                || (source.getKeysType() != KeysType.UNIQUE_KEYS && source.getKeysType() != KeysType.PRIMARY_KEYS)) {
            throw new AnalysisException("Continuous window IVM requires a permanent merge-on-write base table");
        }
        if (!Config.enable_table_stream) {
            throw new AnalysisException("Continuous window IVM requires enable_table_stream");
        }
        try {
            source.checkAsTableStreamBaseTable(StreamScanType.DETAIL);
        } catch (DdlException e) {
            throw new AnalysisException("Continuous window IVM cannot read the source changelog: " + e.getMessage(), e);
        }
        if (!source.getChangelogConfig().getNeedHistoricalValue()) {
            throw new AnalysisException("Continuous window IVM requires changelog.need_historical_value=true");
        }
    }

    private static void validateEventTime(SlotReference eventTime, ContinuousWindowPolicy policy) {
        DataType type = eventTime.getDataType();
        int scale = type instanceof DateTimeV2Type dateTime ? dateTime.getScale() : -1;
        try {
            EventTimePolicy.validateColumn(eventTime.nullable(), type.isDateTimeV2Type(), scale, policy.timeZone());
        } catch (IllegalArgumentException e) {
            throw new AnalysisException("Invalid ivm_window.event_time_column " + policy.eventTimeColumn()
                    + ": " + e.getMessage(), e);
        }
    }

    private static List<Output> bindOutputs(Plan query, LogicalAggregate<?> aggregate, Plan input,
            SlotReference eventTime, Set<Slot> unprojectedGrouping) {
        List<NamedExpression> projection = aggregate.getOutputExpressions();
        Map<ExprId, Expression> aggregateOutputs = new HashMap<>();
        if (query instanceof LogicalProject<?> project) {
            for (NamedExpression output : projection) {
                aggregateOutputs.put(output.getExprId(), unalias(output));
            }
            projection = project.getProjects();
        }
        List<Output> outputs = new ArrayList<>();
        Set<String> names = new HashSet<>();
        boolean hasCount = false;
        boolean hasSum = false;
        for (NamedExpression output : projection) {
            String name = output.getName();
            if (!names.add(name.toLowerCase(Locale.ROOT))) {
                throw new AnalysisException("Duplicate continuous window output column: " + name);
            }
            Expression expr = unalias(output);
            if (expr instanceof SlotReference slot) {
                expr = aggregateOutputs.getOrDefault(slot.getExprId(), slot);
            }
            if (expr instanceof SlotReference slot && unprojectedGrouping.remove(slot)) {
                OutputKind kind = slot.equals(eventTime) ? OutputKind.WINDOW_START : OutputKind.GROUP_KEY;
                outputs.add(new Output(kind, name, slot.getDataType(), Optional.of(slot)));
            } else if (expr instanceof Count count && count.isStar() && !count.isDistinct() && !hasCount) {
                hasCount = true;
                outputs.add(new Output(OutputKind.COUNT, name, count.getDataType(), Optional.empty()));
            } else if (expr instanceof Sum sum && !sum.isDistinct() && !hasSum) {
                SlotReference slot = requireBaseColumn(sum.child(), input, "SUM");
                if (!slot.getDataType().isDecimalV3Type() && !slot.getDataType().isIntegralType()) {
                    throw new AnalysisException("Continuous window SUM requires an exact integer or DECIMAL column");
                }
                hasSum = true;
                outputs.add(new Output(OutputKind.SUM, name, sum.getDataType(), Optional.of(slot)));
            } else {
                throw new AnalysisException("Continuous window SELECT supports each grouping column once, "
                        + "one COUNT(*), and at most one exact SUM(column)");
            }
        }
        if (!hasCount || !unprojectedGrouping.isEmpty()) {
            throw new AnalysisException("Continuous window SELECT must project every GROUP BY column and COUNT(*)");
        }
        return outputs;
    }

    private static SlotReference requireBaseColumn(Expression expr, Plan input, String clause) {
        if (expr instanceof SlotReference slot && input.getOutputSet().contains(slot)
                && slot.getOriginalColumn().filter(Column::isVisible).isPresent() && slot.getSubPath().isEmpty()) {
            return slot;
        }
        throw new AnalysisException("Continuous window " + clause + " requires direct base columns");
    }

    private static boolean isGroupKeyType(DataType type) {
        return type.isIntegralType() || type.isBooleanType() || type.isDecimalV3Type()
                || type.isCharType() || type.isVarcharType() || type.isDateLikeType();
    }
}

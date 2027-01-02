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

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.common.Config;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Definition;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Output;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.OutputKind;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowPolicy;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowPolicy.Kind;
import org.apache.doris.mtmv.ivm.window.EventTimePolicy;
import org.apache.doris.mtmv.ivm.window.WatermarkState;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Key;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.State;
import org.apache.doris.mtmv.ivm.window.WindowProgress;
import org.apache.doris.mtmv.ivm.window.WindowRefreshBatch.Candidate;
import org.apache.doris.mtmv.ivm.window.WindowRefreshBatch.Replacement;
import org.apache.doris.mtmv.ivm.window.WindowRepairState;
import org.apache.doris.mtmv.ivm.window.WindowSpec;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Cut;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundTableSink;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.LargeIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.CreateMTMVCommand;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand.ExplainLevel;
import org.apache.doris.nereids.trees.plans.commands.info.DMLCommandType;
import org.apache.doris.nereids.trees.plans.commands.insert.AbstractInsertExecutor.InsertExecutorListener;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOlapTableSink;
import org.apache.doris.nereids.trees.plans.physical.PhysicalUnion;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

class WindowResultPlanTest extends TestWithFeService {
    private static final String DB = "window_result_plan";
    private static final String QUERY = "SELECT event_time AS window_start, account, SUM(amount) AS total,"
            + " COUNT(*) AS n FROM window_events GROUP BY event_time, account";
    private static final String SUM_COUNT = "__DORIS_IVM_AGG_0_COUNT_COL__";
    private static final DecimalV3Type SUM_TYPE = DecimalV3Type.createDecimalV3Type(10, 2);
    private final NereidsParser parser = new NereidsParser();
    private boolean oldTableStream;
    private MTMV nativeView;

    @Override
    protected void runBeforeAll() throws Exception {
        oldTableStream = Config.enable_table_stream;
        Config.enable_table_stream = true;
        createDatabase(DB);
        connectContext.setDatabase(DB);
        createTableWithChangelog("CREATE TABLE window_events (id BIGINT NOT NULL, event_time DATETIMEV2(3) NOT NULL,"
                + " account INT, amount DECIMAL(10,2)) UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1"
                + " PROPERTIES('replication_num'='1', 'enable_unique_key_merge_on_write'='true',"
                + " 'changelog.enable'='true', 'changelog.need_historical_value'='true')");
        String sql = "CREATE MATERIALIZED VIEW window_results BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL"
                + " PROPERTIES('replication_num'='1') AS " + QUERY;
        setContext(sql);
        ((CreateMTMVCommand) parser.parseSingle(sql)).run(connectContext, null);
        nativeView = (MTMV) Env.getCurrentInternalCatalog().getDbOrAnalysisException(DB)
                .getTableOrAnalysisException("window_results");
    }

    @Override
    protected void runAfterAll() {
        Config.enable_table_stream = oldTableStream;
    }

    @Test
    void writesCompleteUpsertAndDeleteImages() {
        Definition definition = definition(Kind.HOP, IntegerType.INSTANCE, SUM_TYPE);
        MTMV view = mockView(definition, BigIntType.INSTANCE, true);
        Key<String> upsertKey = new Key<>("12", -1, 1);
        Key<String> deleteKey = new Key<>(null, 0, 2);
        State previous = new State(4, 3, new BigDecimal("-10.75"));
        InsertIntoTableCommand command = WindowResultPlan.build(view, definition, batch(Map.of(
                upsertKey, new Replacement(Optional.of(previous), Optional.of(new State(2, 0, null))),
                deleteKey, new Replacement(Optional.of(previous), Optional.empty()))));
        UnboundTableSink<?> sink = (UnboundTableSink<?>) command.getLogicalQuery();
        LogicalUnion input = (LogicalUnion) sink.child();
        Assertions.assertEquals(2, input.arity());
        List<NamedExpression> upsert = rowWithFactor(input, (byte) 1);
        Assertions.assertEquals(sink.getColNames(), upsert.stream().map(NamedExpression::getName).toList());
        Assertions.assertEquals(IvmUtil.buildRowIdHash(List.of(
                value(upsert, "window_start"), value(upsert, "account"))), expression(upsert, Column.IVM_ROW_ID_COL));
        Assertions.assertEquals(12, value(upsert, "account").getValue());
        Assertions.assertEquals("1969-12-31 23:59:59.999", value(upsert, "window_start").getStringValue());
        Assertions.assertEquals(new BigIntLiteral(2), value(upsert, "n"));
        Assertions.assertEquals(new BigIntLiteral(2), value(upsert, Column.IVM_AGG_COUNT_COL));
        Assertions.assertEquals(new NullLiteral(SUM_TYPE), value(upsert, "total"));
        Assertions.assertEquals(new BigIntLiteral(0), value(upsert, SUM_COUNT));
        Assertions.assertEquals(new BigIntLiteral(6145), value(upsert, Column.SEQUENCE_COL));

        List<NamedExpression> delete = rowWithFactor(input, (byte) -1);
        Assertions.assertEquals(new NullLiteral(IntegerType.INSTANCE), value(delete, "account"));
        Assertions.assertEquals(new BigIntLiteral(4), value(delete, "n"));
        Assertions.assertEquals(new BigIntLiteral(4), value(delete, Column.IVM_AGG_COUNT_COL));
        Assertions.assertEquals(new BigIntLiteral(3), value(delete, SUM_COUNT));
        Assertions.assertEquals(new DecimalV3Literal(SUM_TYPE, new BigDecimal("-10.75")), value(delete, "total"));
        Assertions.assertEquals(new BigIntLiteral(6144), value(delete, Column.SEQUENCE_COL));
        Mockito.when(view.getNextSequencePrefix()).thenReturn(4L);
        UnboundTableSink<?> next = (UnboundTableSink<?>) WindowResultPlan.build(view, definition,
                batch(Map.of(upsertKey, new Replacement(Optional.of(new State(2, 0, null)), Optional.empty()))))
                .getLogicalQuery();
        List<NamedExpression> nextDelete = ((LogicalOneRowRelation) next.child()).getProjects();
        Assertions.assertEquals(new BigIntLiteral(8192), value(nextDelete, Column.SEQUENCE_COL));
        Assertions.assertEquals(expression(upsert, Column.IVM_ROW_ID_COL), expression(nextDelete, Column.IVM_ROW_ID_COL));
        Mockito.verify(view, Mockito.never()).getNextVersion();
    }

    @Test
    void keepsVarcharDataAndSupportsCountOnlyAndLargeIntSequence() {
        Definition definition = definition(Kind.TUMBLE, VarcharType.createVarcharType(32), null);
        MTMV view = mockView(definition, LargeIntType.INSTANCE, false);
        String key = "café');--";
        UnboundTableSink<?> sink = (UnboundTableSink<?>) WindowResultPlan.build(view, definition,
                batch(Map.of(new Key<>(key, 0, 2), upsert(new State(1, 0, null))))).getLogicalQuery();
        List<NamedExpression> row = ((LogicalOneRowRelation) sink.child()).getProjects();
        Assertions.assertEquals(new VarcharLiteral(key, 32), value(row, "account"));
        Assertions.assertEquals(new LargeIntLiteral(BigInteger.valueOf(3).shiftLeft(75).add(BigInteger.ONE)),
                value(row, Column.SEQUENCE_COL));
        Assertions.assertFalse(sink.getColNames().contains(Column.IVM_DML_FACTOR_COL));
        Assertions.assertFalse(sink.getColNames().contains(SUM_COUNT));
    }

    @Test
    void rejectsInvalidConversionsAndWindowsBeforePlanning() {
        Definition definition = definition(Kind.TUMBLE, IntegerType.INSTANCE, SUM_TYPE);
        MTMV view = mockView(definition, BigIntType.INSTANCE, true);
        State countOnly = new State(1, 0, null);
        for (String invalid : List.of("01", "+1", "2147483648", "1.0")) {
            assertRejected(view, definition, new Key<>(invalid, 0, 2), countOnly, "canonical");
        }
        for (Key<String> invalid : List.of(new Key<>("1", 1, 3), new Key<>("1", 0, 3),
                new Key<>("1", Long.MAX_VALUE - 1, Long.MAX_VALUE))) {
            assertRejected(view, definition, invalid, countOnly, "key boundaries");
        }
        for (String invalid : List.of("1.001", "100000000.00")) {
            assertRejected(view, definition, new Key<>("1", 0, 2), new State(1, 1, new BigDecimal(invalid)),
                    "SUM does not fit");
        }

        Definition varchar = definition(Kind.TUMBLE, VarcharType.createVarcharType(3), null);
        assertRejected(mockView(varchar, BigIntType.INSTANCE, false), varchar,
                new Key<>("éé", 0, 2), countOnly, "UTF-8 VARCHAR");
        Definition integerSum = definition(Kind.TUMBLE, IntegerType.INSTANCE, BigIntType.INSTANCE);
        assertRejected(mockView(integerSum, BigIntType.INSTANCE, false), integerSum,
                new Key<>("1", 0, 2), new State(1, 1, new BigDecimal("9223372036854775808")), "SUM does not fit");
    }

    @Test
    void rejectsEmptyBatchAndUnsupportedLayout() {
        Definition definition = definition(Kind.HOP, IntegerType.INSTANCE, SUM_TYPE);
        MTMV view = mockView(definition, BigIntType.INSTANCE, true);
        Candidate<String> nonempty = batch(Map.of(new Key<>("1", 0, 2), upsert(new State(1, 0, null))));
        Assertions.assertThrows(AnalysisException.class, () -> WindowResultPlan.build(view, definition,
                batch(Map.of())));
        Assertions.assertThrows(AnalysisException.class, () -> WindowResultPlan.build(view, definition,
                batch(Map.of(new Key<>("1", 0, 2), new Replacement(Optional.empty(), Optional.empty())))));
        Replacement upsert = upsert(new State(1, 0, null));
        Assertions.assertThrows(AnalysisException.class, () -> WindowResultPlan.build(view, definition,
                batch(Map.of(new Key<>("1", 0, 2), upsert, new Key<>("2", 0, 2), upsert,
                        new Key<>("3", 0, 2), upsert, new Key<>("4", 0, 2), upsert, new Key<>("5", 0, 2), upsert))));

        Mockito.when(view.getColumn(SUM_COUNT)).thenReturn(null);
        Assertions.assertThrows(AnalysisException.class, () -> WindowResultPlan.build(view, definition, nonempty));
        MTMV wrongModel = mockView(definition, BigIntType.INSTANCE, true);
        Mockito.when(wrongModel.isUniqKeyMergeOnWrite()).thenReturn(false);
        Assertions.assertThrows(AnalysisException.class, () -> WindowResultPlan.build(wrongModel, definition,
                nonempty));
        Output secondGroup = output(OutputKind.GROUP_KEY, "extra_group", IntegerType.INSTANCE);
        List<Output> outputs = new ArrayList<>(definition.outputs());
        outputs.add(secondGroup);
        Definition wider = new Definition(definition.policy(), null, null, outputs);
        Assertions.assertThrows(AnalysisException.class, () -> WindowResultPlan.build(view, wider, nonempty));
    }

    @Test
    void bindsNativeMowInsertAndPreservesDeleteSign() throws Exception {
        setContext(QUERY);
        Definition definition = ContinuousWindowAnalyzer.analyze(connectContext, parser.parseQuery(QUERY),
                policy(Kind.HOP, 5));
        setContext("window result plan");
        InsertIntoTableCommand command = WindowResultPlan.build(nativeView, definition, batch(Map.of(
                new Key<>("1", 0, 2), upsert(new State(2, 0, null)),
                new Key<>("3", 1, 3), upsert(new State(4, 1, new BigDecimal("9.00"))),
                new Key<>("4", 1, 3), upsert(new State(2, 0, null)),
                new Key<>("5", 1, 3), upsert(new State(3, 0, null)),
                new Key<>("2", 1, 3), new Replacement(Optional.of(new State(1, 1, new BigDecimal("2.00"))),
                        Optional.empty()))));
        command.setInsertExecutorListener(new InsertExecutorListener() { });
        LogicalPlan logical = (LogicalPlan) command.getExplainPlan(connectContext);
        try (StatementContext context = connectContext.getStatementContext()) {
            NereidsPlanner planner = command.getExplainPlanner(logical, context).orElseThrow();
            Plan plan = planner.planWithLock(logical, PhysicalProperties.ANY, ExplainLevel.OPTIMIZED_PLAN);
            PhysicalOlapTableSink<?> sink = (PhysicalOlapTableSink<?>) plan
                    .collectToList(PhysicalOlapTableSink.class::isInstance).get(0);
            Assertions.assertSame(nativeView, sink.getTargetTable());
            Assertions.assertEquals(DMLCommandType.INSERT, sink.getDmlCommandType());
            Assertions.assertFalse(sink.isPartialUpdate());
            List<String> names = sink.getCols().stream().map(Column::getName).toList();
            Assertions.assertTrue(names.containsAll(List.of(Column.IVM_ROW_ID_COL, Column.IVM_AGG_COUNT_COL,
                    SUM_COUNT, Column.SEQUENCE_COL, Column.DELETE_SIGN)), names::toString);
            PhysicalUnion union = (PhysicalUnion) sink.collectToList(PhysicalUnion.class::isInstance).get(0);
            Assertions.assertEquals(5, union.getConstantExprsList().size(), union::treeString);
            int sign = union.getOutput().stream().map(NamedExpression::getName).toList().indexOf(Column.DELETE_SIGN);
            Assertions.assertTrue(sign >= 0, union::treeString);
            Assertions.assertEquals(Set.of("0", "1"), Set.copyOf(union.getConstantExprsList().stream()
                    .map(row -> row.get(sign).child(0).toSql()).toList()));
        }
    }

    private void setContext(String sql) {
        connectContext.setStatementContext(new StatementContext(connectContext, new OriginStatement(sql, 0)));
    }

    private static ContinuousWindowPolicy policy(Kind kind) {
        return policy(kind, 4);
    }

    private static ContinuousWindowPolicy policy(Kind kind, int keys) {
        return new ContinuousWindowPolicy(kind, "event_time", "UTC",
                new WindowSpec(2, kind == Kind.HOP ? 1 : 2, 2), new EventTimePolicy(0, 0, 1, 0), 1, 10, 100, keys);
    }

    private static Definition definition(Kind kind, DataType group, DataType sum) {
        Output start = output(OutputKind.WINDOW_START, "window_start", DateTimeV2Type.of(3));
        Output groupKey = output(OutputKind.GROUP_KEY, "account", group);
        Output count = output(OutputKind.COUNT, "n", BigIntType.INSTANCE);
        return new Definition(policy(kind), null, null, sum == null ? List.of(start, groupKey, count)
                : List.of(start, groupKey, output(OutputKind.SUM, "total", sum), count));
    }

    private static Output output(OutputKind kind, String name, DataType type) {
        return new Output(kind, name, type, Optional.empty());
    }

    private static MTMV mockView(Definition definition, DataType sequence, boolean hasFactor) {
        MTMV view = Mockito.mock(MTMV.class);
        Mockito.when(view.getName()).thenReturn("window_results");
        Mockito.when(view.getQualifiedDbName()).thenReturn(DB);
        Mockito.when(view.isIvmUniqueKeysTable()).thenReturn(true);
        Mockito.when(view.isUniqKeyMergeOnWrite()).thenReturn(true);
        Mockito.when(view.getNextSequencePrefix()).thenReturn(3L);
        Mockito.when(view.getNextVersion()).thenReturn(50L);
        List<String> inserted = new ArrayList<>();
        addColumn(view, Column.IVM_ROW_ID_COL, LargeIntType.INSTANCE, false, true, false);
        inserted.add(Column.IVM_ROW_ID_COL);
        for (Output output : definition.outputs()) {
            addColumn(view, output.name(), output.type(), true, false,
                    output.kind() == OutputKind.GROUP_KEY || output.kind() == OutputKind.SUM);
            inserted.add(output.name());
            if (output.kind() == OutputKind.SUM) {
                addColumn(view, SUM_COUNT, BigIntType.INSTANCE, false, false, false);
                inserted.add(SUM_COUNT);
            }
        }
        addColumn(view, Column.IVM_AGG_COUNT_COL, BigIntType.INSTANCE, false, false, false);
        inserted.add(Column.IVM_AGG_COUNT_COL);
        if (hasFactor) {
            addColumn(view, Column.IVM_DML_FACTOR_COL, TinyIntType.INSTANCE, false, false, false);
            inserted.add(Column.IVM_DML_FACTOR_COL);
        }
        Mockito.when(view.getInsertedColumnNames()).thenReturn(List.copyOf(inserted));
        addColumn(view, Column.SEQUENCE_COL, sequence, false, false, false);
        addColumn(view, Column.DELETE_SIGN, TinyIntType.INSTANCE, false, false, false);
        return view;
    }

    private static void addColumn(MTMV view, String name, DataType type, boolean visible, boolean key,
            boolean nullable) {
        Column col = new Column(name, type.toCatalogDataType(), nullable);
        col.setIsVisible(visible);
        col.setIsKey(key);
        Mockito.when(view.getColumn(name)).thenReturn(col);
    }

    private static List<NamedExpression> rowWithFactor(LogicalUnion union, byte factor) {
        return union.children().stream().map(child -> ((LogicalOneRowRelation) child).getProjects())
                .filter(row -> new TinyIntLiteral(factor).equals(value(row, Column.IVM_DML_FACTOR_COL)))
                .findFirst().orElseThrow();
    }

    private static Literal value(List<NamedExpression> row, String name) {
        return (Literal) expression(row, name);
    }

    private static Expression expression(List<NamedExpression> row, String name) {
        Alias alias = (Alias) row.stream().filter(col -> col.getName().equals(name)).findFirst().orElseThrow();
        return alias.child();
    }

    private static Replacement upsert(State state) {
        return new Replacement(Optional.empty(), Optional.of(state));
    }

    private static Candidate<String> batch(Map<Key<String>, Replacement> rows) {
        WatermarkState watermark = WatermarkState.empty();
        return new Candidate<>(new WindowProgress(new Cut(1, 1, 0), watermark),
                new WindowProgress(new Cut(1, 1, 1), watermark), WindowRepairState.restore(1, 1, Set.of()), rows, 1);
    }

    private static void assertRejected(MTMV view, Definition definition, Key<String> key, State state,
            String message) {
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> WindowResultPlan.build(view, definition, batch(Map.of(key, upsert(state)))));
        Assertions.assertTrue(error.getMessage().contains(message), error::getMessage);
    }
}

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
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Definition;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Output;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.OutputKind;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowPolicy.Kind;
import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRuleOnFE;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Mod;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.generator.ExplodeNumbers;
import org.apache.doris.nereids.trees.expressions.functions.scalar.AssertTrue;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.LargeIntLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalGenerate;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.qe.ConnectContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;

class WindowSnapshotPlanTest {
    private static final DateTimeV2Type TIME_TYPE = DateTimeV2Type.of(3);
    private static final DecimalV3Type AMOUNT_TYPE = DecimalV3Type.createDecimalV3Type(12, 2);
    private static final List<String> SOURCE = List.of("internal", "order db", "orders` archive");

    @Test
    void tumbleWithMillisecondBoundary() {
        // TUMBLE(250 ms) across the epoch and across an exact boundary.
        Plan plan = analyze(Kind.TUMBLE, 250, 250, false);
        Assertions.assertEquals(List.of("row count", "window`start"), outputNames(plan));
        LogicalAggregate<?> aggregate = only(plan, LogicalAggregate.class);
        Assertions.assertEquals(1, aggregate.getGroupByExpressions().size());
        Assertions.assertTrue(aggregate.getExpressions().stream().anyMatch(e -> e.anyMatch(n ->
                n instanceof Count count && count.isStar())));
        Assertions.assertTrue(plan.collect(LogicalGenerate.class::isInstance).isEmpty());
        assertStarts(plan, "1969-12-31 23:59:59.999", List.of("1969-12-31 23:59:59.750"));
        assertStarts(plan, "1970-01-01 00:00:00.249", List.of("1970-01-01 00:00:00.000"));
        assertStarts(plan, "1970-01-01 00:00:00.250", List.of("1970-01-01 00:00:00.250"));
    }

    @Test
    void hopWithNonUnitSlideAndExactSum() {
        // HOP(750 ms, 250 ms), with the exact SUM and grouping key before the window output.
        Plan plan = analyze(Kind.HOP, 750, 250, true);
        Assertions.assertEquals(List.of("row count", "exact total", "group alias", "window`start"), outputNames(plan));
        LogicalAggregate<?> aggregate = only(plan, LogicalAggregate.class);
        Assertions.assertEquals(2, aggregate.getGroupByExpressions().size());
        List<Sum> sums = aggregate.getExpressions().stream()
                .flatMap(expression -> expression.<Sum>collect(Sum.class::isInstance).stream()).toList();
        Assertions.assertEquals(1, sums.size());
        Assertions.assertEquals(AMOUNT_TYPE, sums.get(0).child().getDataType());
        Assertions.assertTrue(plan.getOutput().get(1).getDataType().isDecimalV3Type());

        LogicalGenerate<?> generate = only(plan, LogicalGenerate.class);
        ExplodeNumbers explode = Assertions.assertInstanceOf(
                ExplodeNumbers.class, generate.getGenerators().get(0));
        Assertions.assertEquals(new IntegerLiteral(3), explode.child());
        assertStarts(plan, "1970-01-01 00:00:00.250", List.of(
                "1970-01-01 00:00:00.250", "1970-01-01 00:00:00.000", "1969-12-31 23:59:59.750"));
        assertStarts(plan, "1969-12-31 23:59:59.999", List.of(
                "1969-12-31 23:59:59.750", "1969-12-31 23:59:59.500", "1969-12-31 23:59:59.250"));
    }

    @Test
    void checksExtremePolicyWithoutWrapping() {
        Plan plan = analyze(Kind.TUMBLE, Long.MAX_VALUE, Long.MAX_VALUE, false);
        assertStarts(plan, "1970-01-01 00:00:00.001", List.of("1970-01-01 00:00:00.000"));
        Assertions.assertThrows(ArithmeticException.class, () -> starts(plan, "1969-12-31 23:59:59.999"));
    }

    @Test
    void unsupportedDefinitionCannotReachSnapshotBuilder() {
        Definition definition = definition(Kind.TUMBLE, 250, 250, false);
        LogicalPlan query = new NereidsParser().parseQuery(
                "SELECT event_time, COUNT(*) FROM orders WHERE id > 0 GROUP BY event_time");
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> ContinuousWindowAnalyzer.analyze(
                        MemoTestUtils.createConnectContext(), query, definition.policy()));
        Assertions.assertTrue(error.getMessage().contains("single internal OLAP base table"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new WindowSpec(750, 250, 2));
    }

    private static Plan analyze(Kind kind, long width, long slide, boolean withSum) {
        LogicalPlan query = WindowSnapshotPlan.build(definition(kind, width, slide, withSum));
        Assertions.assertInstanceOf(LogicalAggregate.class, query);
        Assertions.assertEquals(SOURCE, only(query, UnboundRelation.class).getNameParts());
        // Supply a synthetic relation with the same source columns so analysis needs no metadata service.
        // The unusual column and output names exercise escaped identifiers through the Doris parser.
        LogicalPlan fixture = new NereidsParser().parseQuery(
                "SELECT CAST('1970-01-01 00:00:00.000' AS DATETIMEV2(3)) AS `when``utc`,"
                        + " CAST(2 AS INT) AS `group`, CAST(1.25 AS DECIMAL(12, 2)) AS amount");
        Plan input = query.rewriteDownShortCircuit(node -> node instanceof UnboundRelation ? fixture : node);
        ConnectContext ctx = MemoTestUtils.createConnectContext();
        ctx.getSessionVariable().setTimeZone("America/Los_Angeles");
        return PlanChecker.from(ctx).analyze(input).getPlan();
    }

    private static Definition definition(Kind kind, long width, long slide, boolean withSum) {
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getFullQualifiers()).thenReturn(SOURCE);
        SlotReference time = slot(table, 0, "when`utc", TIME_TYPE);
        List<Output> outputs = new ArrayList<>();
        outputs.add(new Output(OutputKind.COUNT, "row count", BigIntType.INSTANCE, Optional.empty()));
        if (withSum) {
            outputs.add(new Output(OutputKind.SUM, "exact total", AMOUNT_TYPE,
                    Optional.of(slot(table, 1, "amount", AMOUNT_TYPE))));
            outputs.add(new Output(OutputKind.GROUP_KEY, "group alias", IntegerType.INSTANCE,
                    Optional.of(slot(table, 2, "group", IntegerType.INSTANCE))));
        }
        outputs.add(new Output(OutputKind.WINDOW_START, "window`start", TIME_TYPE, Optional.of(time)));
        ContinuousWindowPolicy policy = new ContinuousWindowPolicy(kind, time.getName(), "UTC",
                new WindowSpec(width, slide, 3), new EventTimePolicy(0, 0, 1, 0), 1, 1, 1, 1);
        return new Definition(policy, table, time, outputs);
    }

    private static SlotReference slot(OlapTable table, int id, String name, DataType type) {
        return SlotReference.fromColumn(new ExprId(id), table, new Column(name, type.toCatalogDataType(), false),
                SOURCE);
    }

    private static List<String> outputNames(Plan plan) {
        return plan.getOutput().stream().map(Slot::getName).toList();
    }

    private static <T> T only(Plan plan, Class<T> type) {
        Set<T> matches = plan.collect(type::isInstance);
        Assertions.assertEquals(1, matches.size(), plan::treeString);
        return matches.iterator().next();
    }

    private static void assertStarts(Plan plan, String timestamp, List<String> expected) {
        Assertions.assertEquals(expected.stream().map(value -> new DateTimeV2Literal(TIME_TYPE, value)).toList(),
                starts(plan, timestamp));
        Assertions.assertEquals(TIME_TYPE, plan.getOutput().get(plan.getOutput().size() - 1).getDataType());
    }

    private static List<Expression> starts(Plan plan, String timestamp) {
        List<LogicalGenerate<?>> generators = plan.collectToList(LogicalGenerate.class::isInstance);
        int overlap = generators.isEmpty() ? 1
                : ((IntegerLiteral) generators.get(0).getGenerators().get(0).child(0)).getValue();
        Set<LogicalProject<?>> projects = plan.collect(LogicalProject.class::isInstance);
        Expression startMillis = projects.stream().flatMap(p -> p.getProjects().stream())
                .filter(e -> e instanceof Alias && e.getName().equals("start_ms")).findFirst().orElseThrow().child(0);
        Expression startTime = projects.stream().flatMap(p -> p.getProjects().stream())
                .filter(e -> e instanceof Alias && e.getName().equals("window`start"))
                .findFirst().orElseThrow(() -> new AssertionError(plan.treeString())).child(0);
        List<Expression> starts = new ArrayList<>();
        for (int i = 0; i < overlap; i++) {
            int offset = i;
            Expression millis = fold(startMillis.rewriteDownShortCircuit(e -> {
                if (e instanceof SlotReference slot) {
                    return switch (slot.getName()) {
                        case "when`utc" -> new DateTimeV2Literal(TIME_TYPE, timestamp);
                        case "i" -> new IntegerLiteral(offset);
                        default -> throw new AssertionError(slot);
                    };
                }
                return e;
            }));
            Assertions.assertInstanceOf(LargeIntLiteral.class, millis);
            starts.add(fold(startTime.rewriteDownShortCircuit(e -> e instanceof SlotReference ? millis : e)));
        }
        return starts;
    }

    private static Expression fold(Expression expression) {
        // The FE constant folder does not implement integer modulo or runtime assertions.
        return expression.rewriteUp(e -> {
            if (e instanceof Mod mod) {
                LargeIntLiteral left = Assertions.assertInstanceOf(LargeIntLiteral.class, fold(mod.left()));
                LargeIntLiteral right = Assertions.assertInstanceOf(LargeIntLiteral.class, fold(mod.right()));
                return new LargeIntLiteral(left.getValue().remainder(right.getValue()));
            }
            if (e instanceof AssertTrue check) {
                BooleanLiteral valid = Assertions.assertInstanceOf(BooleanLiteral.class, fold(check.child(0)));
                if (BooleanLiteral.FALSE.equals(valid)) {
                    throw new ArithmeticException("Continuous window boundary is out of range");
                }
                return valid;
            }
            return FoldConstantRuleOnFE.evaluateWithoutContext(e);
        });
    }
}

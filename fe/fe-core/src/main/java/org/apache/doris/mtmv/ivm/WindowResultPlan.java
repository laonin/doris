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
import org.apache.doris.catalog.MTMV;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mtmv.ivm.agg.IvmAggStateKey;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Definition;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Output;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.OutputKind;
import org.apache.doris.mtmv.ivm.window.EventTimePolicy;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Key;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.State;
import org.apache.doris.mtmv.ivm.window.WindowRefreshBatch.Candidate;
import org.apache.doris.mtmv.ivm.window.WindowRefreshBatch.Replacement;
import org.apache.doris.mtmv.ivm.window.WindowSpec;
import org.apache.doris.nereids.analyzer.UnboundTableSink;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.LogicalPlanBuilder;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DateTimeV2Literal;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.LargeIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.SmallIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation.Qualifier;
import org.apache.doris.nereids.trees.plans.commands.info.DMLCommandType;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.thrift.TPartialUpdateNewRowPolicy;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/** Builds the native IVM INSERT for one staged set of window replacements. */
public final class WindowResultPlan {
    private static final DateTimeV2Type WINDOW_START_TYPE = DateTimeV2Type.of(3);
    private static final TinyIntLiteral ZERO = new TinyIntLiteral((byte) 0);
    private static final TinyIntLiteral ONE = new TinyIntLiteral((byte) 1);
    private static final TinyIntLiteral MINUS_ONE = new TinyIntLiteral((byte) -1);

    private WindowResultPlan() {
    }

    /**
     * Uses UTC window start followed by the single ordinary group column as the row identity.
     * The publisher must build against its fenced predecessor and wait for visibility before
     * building the next batch. The caller attaches the executor listener to the returned command.
     */
    public static InsertIntoTableCommand build(MTMV view, Definition definition, Candidate<String> batch) {
        if (batch.replacements().isEmpty() || batch.replacements().size() > definition.policy().maxStateKeys()) {
            throw new AnalysisException("Continuous window result batch must be nonempty and within max_state_keys");
        }

        Layout layout = bindLayout(view, definition);
        long prefix = view.getNextSequencePrefix();
        IvmSequenceCalculator sequence = IvmSequenceCalculator.create(prefix, layout.sequenceType());
        List<LogicalPlan> rows = new ArrayList<>(batch.replacements().size());
        batch.replacements().forEach((key, replacement) ->
                rows.add(buildRow(key, replacement, definition.policy().window(), layout, sequence)));
        // The binder consumes binary inputs. Build the same balanced UNION ALL tree as the SQL parser.
        LogicalPlan query = LogicalPlanBuilder.reduceToLogicalPlanTree(0, rows.size() - 1, rows, Qualifier.ALL);
        UnboundTableSink<LogicalPlan> sink = new UnboundTableSink<>(
                List.of(InternalCatalog.INTERNAL_CATALOG_NAME, view.getQualifiedDbName(), view.getName()),
                layout.sinkColumns(), List.of(), false, List.of(), false, TPartialUpdateNewRowPolicy.APPEND,
                DMLCommandType.INSERT, Optional.empty(), Optional.empty(), query);
        return new InsertIntoTableCommand(sink, Optional.empty(), Optional.empty(), Optional.empty());
    }

    private static Layout bindLayout(MTMV view, Definition definition) {
        if (!view.isIvmUniqueKeysTable() || !view.isUniqKeyMergeOnWrite() || view.getSequenceMapCol() != null) {
            throw new AnalysisException("Continuous window results require an IVM unique-key merge-on-write sink"
                    + " with a hidden sequence column");
        }
        Map<OutputKind, Output> byKind = new EnumMap<>(OutputKind.class);
        Set<String> expectedColumns = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        int aggOrdinal = 0;
        String sumCount = null;
        for (Output output : definition.outputs()) {
            if (byKind.put(output.kind(), output) != null || !expectedColumns.add(output.name())
                    || IvmUtil.isIvmHiddenColumn(output.name()) || IvmUtil.isCommonHiddenSlot(output.name())) {
                throw new AnalysisException("Unsupported continuous window result output: " + output.name());
            }
            requireColumn(view, output.name(), output.type(), true);
            if (output.kind() == OutputKind.SUM) {
                sumCount = IvmUtil.ivmAggHiddenColumnName(aggOrdinal++, IvmAggStateKey.COUNT.name());
            } else if (output.kind() == OutputKind.COUNT) {
                aggOrdinal++;
            }
        }

        Output start = byKind.get(OutputKind.WINDOW_START);
        Output group = byKind.get(OutputKind.GROUP_KEY);
        Output count = byKind.get(OutputKind.COUNT);
        Output sum = byKind.get(OutputKind.SUM);
        if (start == null || !start.type().equals(WINDOW_START_TYPE)
                || group == null || !supportsGroup(group.type())
                || count == null || !count.type().equals(BigIntType.INSTANCE)
                || (sum != null && !sum.type().isIntegralType() && !(sum.type() instanceof DecimalV3Type))) {
            throw new AnalysisException("Unsupported continuous window result schema. Expected DATETIMEV2(3) start,"
                    + " one bounded VARCHAR or integral group, COUNT(*) and optional exact SUM");
        }
        EventTimePolicy.validateColumn(false, true, 3, definition.policy().timeZone());

        if (!requireColumn(view, Column.IVM_ROW_ID_COL, LargeIntType.INSTANCE, false).isKey()) {
            throw new AnalysisException("Continuous window result row ID must be a key");
        }
        requireColumn(view, Column.IVM_AGG_COUNT_COL, BigIntType.INSTANCE, false);
        expectedColumns.add(Column.IVM_ROW_ID_COL);
        expectedColumns.add(Column.IVM_AGG_COUNT_COL);
        if (sumCount != null) {
            requireColumn(view, sumCount, BigIntType.INSTANCE, false);
            expectedColumns.add(sumCount);
        }
        // The DML factor is also used as an expression-only column by ordinary IVM layouts.
        if (view.getColumn(Column.IVM_DML_FACTOR_COL) != null) {
            requireColumn(view, Column.IVM_DML_FACTOR_COL, TinyIntType.INSTANCE, false);
            expectedColumns.add(Column.IVM_DML_FACTOR_COL);
        }

        List<String> sinkColumns = new ArrayList<>(view.getInsertedColumnNames());
        if (sinkColumns.size() != expectedColumns.size() || !expectedColumns.containsAll(sinkColumns)) {
            throw new AnalysisException("Continuous window result schema does not match the IVM sink columns");
        }
        requireColumn(view, Column.DELETE_SIGN, TinyIntType.INSTANCE, false);
        Column sequence = view.getColumn(Column.SEQUENCE_COL);
        if (sequence == null || sequence.isVisible()) {
            throw new AnalysisException("Continuous window result sink is missing the hidden sequence column");
        }
        sinkColumns.add(Column.SEQUENCE_COL);
        sinkColumns.add(Column.DELETE_SIGN);
        return new Layout(start, group, count, sum, sumCount, DataType.fromCatalogType(sequence.getType()),
                view.getColumn(group.name()).isAllowNull(), sum != null && view.getColumn(sum.name()).isAllowNull(),
                List.copyOf(sinkColumns));
    }

    private static Column requireColumn(MTMV view, String name, DataType type, boolean visible) {
        Column column = view.getColumn(name);
        if (column == null || column.isVisible() != visible
                || !DataType.fromCatalogType(column.getType()).equals(type)
                || column.isGeneratedColumn()) {
            throw new AnalysisException("Continuous window result sink has an incompatible column: " + name);
        }
        return column;
    }

    private static boolean supportsGroup(DataType type) {
        return type.isIntegralType() || (type instanceof VarcharType varchar && varchar.getLen() > 0);
    }

    private static LogicalOneRowRelation buildRow(Key<String> key, Replacement replacement, WindowSpec window,
            Layout layout, IvmSequenceCalculator sequence) {
        boolean upsert = replacement.after().isPresent();
        State state = replacement.after().or(() -> replacement.before())
                .orElseThrow(() -> new AnalysisException("Continuous window replacement has no row image"));
        Literal start = windowStart(key, window);
        Literal group = groupValue(key.group(), layout);
        Literal count = new BigIntLiteral(state.count());
        Literal factor = upsert ? ONE : MINUS_ONE;
        Map<String, Expression> values = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        values.put(layout.start().name(), start);
        values.put(layout.group().name(), group);
        values.put(layout.count().name(), count);
        values.put(Column.IVM_ROW_ID_COL, IvmUtil.buildRowIdHash(List.of(start, group)));
        values.put(Column.IVM_AGG_COUNT_COL, count);
        if (layout.sum() != null) {
            values.put(layout.sum().name(), sumValue(state.sum(), layout));
            values.put(layout.sumCount(), new BigIntLiteral(state.nonNullCount()));
        } else if (state.nonNullCount() != 0) {
            throw new AnalysisException("Continuous window result has SUM state without a SUM output");
        }
        values.put(Column.IVM_DML_FACTOR_COL, factor);
        values.put(Column.SEQUENCE_COL, sequence.encode(0, BigInteger.ZERO, upsert));
        values.put(Column.DELETE_SIGN, new If(new LessThan(factor, ZERO), ONE, ZERO));
        List<NamedExpression> row = layout.sinkColumns().stream()
                .<NamedExpression>map(name -> new Alias(values.get(name), name))
                .toList();
        return new LogicalOneRowRelation(StatementScopeIdGenerator.newRelationId(), row);
    }

    private static DateTimeV2Literal windowStart(Key<String> key, WindowSpec window) {
        long start = key.startMillis();
        LocalDateTime utc = LocalDateTime.ofInstant(Instant.ofEpochMilli(start), ZoneOffset.UTC);
        if (Math.floorMod(start, window.slideMillis()) != 0 || start > Long.MAX_VALUE - window.widthMillis()
                || start + window.widthMillis() != key.endMillis() || utc.getYear() < 0 || utc.getYear() > 9999) {
            throw new AnalysisException("Invalid continuous window result key boundaries");
        }
        return new DateTimeV2Literal(WINDOW_START_TYPE, utc.getYear(), utc.getMonthValue(), utc.getDayOfMonth(),
                utc.getHour(), utc.getMinute(), utc.getSecond(), utc.getNano() / 1000);
    }

    private static Literal groupValue(String value, Layout layout) {
        DataType type = layout.group().type();
        if (value == null) {
            if (!layout.groupNullable()) {
                throw new AnalysisException("Continuous window result has a null group key");
            }
            return new NullLiteral(type);
        }
        if (type instanceof VarcharType varchar) {
            if (!StandardCharsets.UTF_8.newEncoder().canEncode(value)
                    || value.getBytes(StandardCharsets.UTF_8).length > varchar.getLen()) {
                throw new AnalysisException("Continuous window group key does not fit its UTF-8 VARCHAR column");
            }
            return new VarcharLiteral(value, varchar.getLen());
        }
        try {
            BigInteger number = new BigInteger(value);
            if (!number.toString().equals(value)) {
                throw new NumberFormatException("Noncanonical integral value");
            }
            return integralLiteral(number, type);
        } catch (ArithmeticException | IllegalArgumentException e) {
            throw new AnalysisException("Continuous window group key is not a canonical " + type.toSql(), e);
        }
    }

    private static Literal sumValue(BigDecimal value, Layout layout) {
        DataType type = layout.sum().type();
        if (value == null) {
            if (!layout.sumNullable()) {
                throw new AnalysisException("Continuous window result has NULL for a nonnullable SUM column");
            }
            return new NullLiteral(type);
        }
        try {
            if (type instanceof DecimalV3Type decimal) {
                BigDecimal exact = value.setScale(decimal.getScale(), RoundingMode.UNNECESSARY);
                if (exact.precision() > decimal.getPrecision()) {
                    throw new ArithmeticException("Decimal precision overflow");
                }
                return new DecimalV3Literal(decimal, exact);
            }
            return integralLiteral(value.toBigIntegerExact(), type);
        } catch (ArithmeticException | IllegalArgumentException e) {
            throw new AnalysisException("Continuous window SUM does not fit " + type.toSql(), e);
        }
    }

    private static Literal integralLiteral(BigInteger value, DataType type) {
        if (type.isTinyIntType()) {
            return new TinyIntLiteral(value.byteValueExact());
        } else if (type.isSmallIntType()) {
            return new SmallIntLiteral(value.shortValueExact());
        } else if (type.isIntegerType()) {
            return new IntegerLiteral(value.intValueExact());
        } else if (type.isBigIntType()) {
            return new BigIntLiteral(value.longValueExact());
        }
        return new LargeIntLiteral(value);
    }

    private record Layout(Output start, Output group, Output count, Output sum, String sumCount,
            DataType sequenceType, boolean groupNullable, boolean sumNullable, List<String> sinkColumns) {
    }
}

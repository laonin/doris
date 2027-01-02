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

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTable.OlapTableState;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.common.UserException;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mtmv.ivm.WindowResultPlan;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Definition;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Output;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.OutputKind;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Key;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.State;
import org.apache.doris.mtmv.ivm.window.WindowRefreshBatch.Candidate;
import org.apache.doris.mtmv.ivm.window.WindowRefreshBatch.Replacement;
import org.apache.doris.mtmv.ivm.window.WindowResultReader.Layout;
import org.apache.doris.mtmv.ivm.window.WindowResultReader.Rows;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Cut;
import org.apache.doris.mysql.MysqlSerializer;
import org.apache.doris.nereids.analyzer.UnboundTableSink;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.thrift.TPaloScanRange;
import org.apache.doris.thrift.TPushAggOp;
import org.apache.doris.thrift.TScanRange;
import org.apache.doris.thrift.TScanRangeLocation;
import org.apache.doris.thrift.TScanRangeLocations;
import org.apache.doris.transaction.GlobalTransactionMgr;
import org.apache.doris.transaction.PartitionCommitInfo;
import org.apache.doris.transaction.TableCommitInfo;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TransactionStatus;
import org.apache.doris.transaction.TxnWriteSchemaSnapshot;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;

class WindowResultReaderTest {
    private static final long DB_ID = 1;
    private static final long VIEW_ID = 2;
    private static final long SOURCE_ID = 3;
    private static final long INDEX_ID = 4;
    private static final long PARTITION_ID = 5;
    private static final long TABLET_ID = 6;
    private static final long TXN = 11;
    private static final long EPOCH = 7;
    private static final String SUM_COUNT = "__DORIS_IVM_AGG_1_COUNT_COL__";
    private static final DecimalV3Type DECIMAL = DecimalV3Type.createDecimalV3Type(10, 2);
    private static final Map<String, String> PROPERTIES = Map.ofEntries(
            property("enabled", "true"), property("type", "HOP"), property("event_time_column", "ts"),
            property("time_zone", "UTC"), property("width_ms", "2"), property("slide_ms", "1"),
            property("max_overlap", "2"), property("disorder_ms", "0"), property("max_future_ms", "0"),
            property("idle_ms", "1"), property("grace_ms", "0"), property("max_batch_wait_ms", "1"),
            property("max_batch_images", "2"), property("max_batch_bytes", "100"), property("max_state_keys", "3"));
    private static final ContinuousWindowPolicy POLICY = ContinuousWindowPolicy.fromProperties(PROPERTIES)
            .orElseThrow();

    @Test
    void roundTripsTheWritersExactHiddenSumCountAndDecimal() throws Exception {
        Definition definition = definition(VarcharType.createVarcharType(32), DECIMAL);
        MTMV view = view(definition);
        Layout layout = WindowResultReader.bindLayout(view, definition);
        Key<String> key = new Key<>("café');--", -1, 1);
        State state = new State(4, 2, new BigDecimal("-9.50"));
        Candidate<String> candidate = new Candidate<>(progress(0), progress(10),
                WindowRepairState.restore(VIEW_ID, 10, Set.of()),
                Map.of(key, new Replacement(Optional.empty(), Optional.of(state))), 1);
        UnboundTableSink<?> sink = (UnboundTableSink<?>) WindowResultPlan.build(view, definition, candidate)
                .getLogicalQuery();
        LogicalOneRowRelation relation = (LogicalOneRowRelation) sink.child();
        Rows rows = rows(layout, 1);
        String[] literalValues = layout.projection().stream().map(name -> {
            int index = sink.getColNames().indexOf(name);
            return ((Literal) relation.getProjects().get(index).child(0)).getStringValue();
        }).toArray(String[]::new);
        rows.sendRow(packet(literalValues));
        Assertions.assertEquals(Map.of(key, state), rows.result());
        Assertions.assertTrue(WindowResultReader.sql("d`b", "mv", layout, 3).contains("`d``b`.`mv`"));
        Assertions.assertThrows(IOException.class, () -> rows.sendRow(packet(literalValues)));

        Mockito.when(view.getColumn(SUM_COUNT)).thenReturn(null);
        Assertions.assertThrows(UserException.class, () -> WindowResultReader.bindLayout(view, definition));
    }

    @Test
    void rejectsInexactAndInconsistentNativeRows() throws Exception {
        Layout layout = WindowResultReader.bindLayout(view(definition(IntegerType.INSTANCE, DECIMAL)),
                definition(IntegerType.INSTANCE, DECIMAL));
        Rows rows = rows(layout, 2);
        rows.sendRow(packet("1970-01-01 00:00:00.000", null, "4", "4", null, "0"));
        Assertions.assertEquals(new State(4, 0, null), rows.result().get(new Key<>(null, 0, 2)));
        for (String[] bad : List.of(
                new String[] {"1970-01-01 00:00:00.000001", "1", "2", "2", "0", "1"},
                new String[] {"1970-01-01 00:00:00", "2147483648", "2", "2", "0", "1"},
                new String[] {"1970-01-01 00:00:00", "01", "2", "2", "0", "1"},
                new String[] {"1970-01-01 00:00:00", "1", "2", "3", "0", "1"},
                new String[] {"1970-01-01 00:00:00", "1", "2", "2", "0.001", "1"},
                new String[] {"1970-01-01 00:00:00", "1", "2", "2", null, "1"},
                new String[] {"1970-01-01 00:00:00", "1", "2", "2", "0", "3"})) {
            Assertions.assertThrows(IOException.class, () -> rows.sendRow(packet(bad)));
        }
        Assertions.assertThrows(IOException.class, () -> rows.sendRow(ByteBuffer.wrap(new byte[] {0, 1, -1})));
        Assertions.assertThrows(IOException.class,
                () -> rows.sendRow(packet("1970-01-01 00:00:00", null, "4", "4", null, "0")));
        Definition count = definition(LargeIntType.INSTANCE, null);
        Rows countRows = rows(WindowResultReader.bindLayout(view(count), count), 1);
        String group = "-170141183460469231731687303715884105728";
        countRows.sendRow(packet("1970-01-01 00:00:00", group, "5", "5"));
        Assertions.assertEquals(Map.of(new Key<>(group, 0, 2), new State(5, 0, null)), countRows.result());
    }

    @Test
    void verifiesTargetAndNativeRoutesBeforeReturningGroups() throws Exception {
        Fixture fixture = new Fixture();
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class);
                MockedStatic<WindowSourceReader> execute = Mockito.mockStatic(WindowSourceReader.class)) {
            current.when(Env::getCurrentEnv).thenReturn(fixture.env);
            fixture.stubRead(execute, () -> { });
            Assertions.assertEquals(Map.of(new Key<>("7", 0, 2), new State(5, 0, null)),
                    fixture.read());

            fixture.stubRead(execute, () -> Mockito.when(fixture.view.getSchemaChangeVersion()).thenReturn(1L));
            Assertions.assertThrows(UserException.class, fixture::read);
            Mockito.when(fixture.view.getSchemaChangeVersion()).thenReturn(0L);

            fixture.stubRead(execute, () -> fixture.partition.setNextVersion(4));
            Assertions.assertThrows(UserException.class, fixture::read);
            fixture.partition.setNextVersion(3);

            fixture.stubRead(execute, () -> Mockito.when(fixture.view.getWindowPublication())
                    .thenReturn(fixture.pending));
            Assertions.assertThrows(UserException.class, fixture::read);
            Mockito.when(fixture.view.getWindowPublication()).thenReturn(fixture.visible);

            fixture.stubRead(execute, () -> Mockito.when(fixture.scan.getScanRangeLocations(0)).thenReturn(List.of()));
            Assertions.assertThrows(UserException.class, fixture::read);
            Mockito.when(fixture.manager.getTransactionState(DB_ID, TXN)).thenReturn(null);
            Assertions.assertThrows(UserException.class, fixture::read);
        }
    }

    private static Rows rows(Layout layout, long cap) throws IOException {
        Rows rows = new Rows(layout, POLICY.window(), cap);
        rows.sendFields(layout.projection(), List.of(), layout.types().stream().map(DataType::toCatalogDataType)
                .toList());
        return rows;
    }

    private static ByteBuffer packet(String... columns) {
        MysqlSerializer serializer = MysqlSerializer.newInstance();
        for (String value : columns) {
            if (value == null) {
                serializer.writeNull();
            } else {
                serializer.writeLenEncodedString(value);
            }
        }
        return serializer.toByteBuffer();
    }

    private static Map.Entry<String, String> property(String name, String value) {
        return Map.entry("ivm_window." + name, value);
    }

    private static Definition definition(DataType group, DataType sum) {
        OlapTable source = Mockito.mock(OlapTable.class);
        Mockito.when(source.getId()).thenReturn(SOURCE_ID);
        List<Output> outputs = new ArrayList<>(List.of(
                new Output(OutputKind.WINDOW_START, "window_start", DateTimeV2Type.of(3), Optional.empty()),
                new Output(OutputKind.GROUP_KEY, "account", group, Optional.empty()),
                new Output(OutputKind.COUNT, "n", BigIntType.INSTANCE, Optional.empty())));
        if (sum != null) {
            outputs.add(new Output(OutputKind.SUM, "total", sum, Optional.empty()));
        }
        return new Definition(POLICY, source, null, outputs);
    }

    private static MTMV view(Definition definition) {
        MTMV view = Mockito.mock(MTMV.class);
        Mockito.when(view.getId()).thenReturn(VIEW_ID);
        Mockito.when(view.getName()).thenReturn("mv");
        Mockito.when(view.getQualifiedDbName()).thenReturn("db");
        Mockito.when(view.isIvmUniqueKeysTable()).thenReturn(true);
        Mockito.when(view.isUniqKeyMergeOnWrite()).thenReturn(true);
        Mockito.when(view.getNextSequencePrefix()).thenReturn(3L);
        Mockito.when(view.getMvProperties()).thenReturn(PROPERTIES);
        Mockito.when(view.getState()).thenReturn(OlapTableState.NORMAL);
        List<Column> base = new ArrayList<>();
        base.add(col(Column.IVM_ROW_ID_COL, LargeIntType.INSTANCE, false, true));
        base.add(col(Column.IVM_AGG_COUNT_COL, BigIntType.INSTANCE, false, false));
        for (Output output : definition.outputs()) {
            base.add(col(output.name(), output.type(), true, false));
            if (output.kind() == OutputKind.SUM) {
                base.add(col(SUM_COUNT, BigIntType.INSTANCE, false, false));
            }
        }
        Mockito.when(view.getInsertedColumnNames()).thenReturn(base.stream().map(Column::getName).toList());
        base.add(col(Column.DELETE_SIGN, TinyIntType.INSTANCE, false, false));
        base.add(col(Column.SEQUENCE_COL, BigIntType.INSTANCE, false, false));
        Mockito.when(view.getBaseSchema(true)).thenReturn(List.copyOf(base));
        base.forEach(column -> Mockito.when(view.getColumn(column.getName())).thenReturn(column));
        return view;
    }

    private static Column col(String name, DataType type, boolean visible, boolean key) {
        Column column = new Column(name, type.toCatalogDataType(), !key);
        column.setIsVisible(visible);
        column.setIsKey(key);
        return column;
    }

    private static WindowProgress progress(long through) {
        return new WindowProgress(new Cut(SOURCE_ID, VIEW_ID, through),
                WatermarkState.empty().registerPartition(1, 1, 0));
    }

    private static WindowPublication image(WindowPublication publication) {
        return GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(publication), WindowPublication.class);
    }

    private static final class Fixture {
        private final Definition definition = definition(IntegerType.INSTANCE, null);
        private final MTMV view = view(definition);
        private final Env env = Mockito.mock(Env.class);
        private final ConnectContext context = Mockito.mock(ConnectContext.class);
        private final GlobalTransactionMgr manager = Mockito.mock(GlobalTransactionMgr.class);
        private final OlapScanNode scan = Mockito.mock(OlapScanNode.class);
        private final WindowCommit checkpoint = new WindowCommit(VIEW_ID, TXN, 0, EPOCH, 0,
                progress(10), WindowRepairState.restore(VIEW_ID, 10, Set.of()));
        private final WindowPublication pending = WindowPublication.empty().advance(checkpoint.encode(), TXN,
                VIEW_ID, false);
        private final WindowPublication visible = image(pending.advance(checkpoint.encode(), TXN, VIEW_ID, true));
        private final Partition partition;

        Fixture() throws Exception {
            Mockito.when(context.getEnv()).thenReturn(env);
            Mockito.when(context.getCurrentUserIdentity()).thenReturn(UserIdentity.ADMIN);
            Mockito.when(env.isMaster()).thenReturn(true);
            Mockito.when(env.isReady()).thenReturn(true);
            Mockito.when(env.getEpoch()).thenReturn(EPOCH);
            InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
            Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
            Database db = Mockito.mock(Database.class);
            Mockito.when(catalog.getDbNullable("db")).thenReturn(db);
            Mockito.when(db.getId()).thenReturn(DB_ID);
            Mockito.when(db.getFullName()).thenReturn("db");
            Mockito.when(db.getTableNullable(VIEW_ID)).thenReturn(view);
            MaterializedIndexMeta indexMeta = Mockito.mock(MaterializedIndexMeta.class);
            Mockito.when(indexMeta.getSchemaVersion()).thenReturn(1);
            Mockito.when(view.getIndexIdToMeta(true)).thenReturn(Map.of(INDEX_ID, indexMeta));
            Mockito.when(view.getBaseIndexId()).thenReturn(INDEX_ID);
            Mockito.when(view.getVisibleVersion()).thenReturn(2L);
            Mockito.when(view.getVisibleVersionTime()).thenReturn(30L);
            Mockito.when(view.tryReadLock(0, TimeUnit.MILLISECONDS)).thenReturn(true);
            Mockito.when(view.getWindowPublication()).thenReturn(visible);
            MaterializedIndex base = Mockito.mock(MaterializedIndex.class);
            Mockito.when(base.getId()).thenReturn(INDEX_ID);
            Tablet tablet = Mockito.mock(Tablet.class);
            Mockito.when(tablet.getId()).thenReturn(TABLET_ID);
            Mockito.when(base.getTablets()).thenReturn(List.of(tablet));
            partition = new Partition(PARTITION_ID, "p", base, new RandomDistributionInfo(1));
            partition.setVisibleVersionAndTime(2, 20, 99);
            partition.setNextVersion(3);
            Mockito.when(view.getPartitions()).thenReturn(List.of(partition));

            TransactionState txn = new TransactionState(DB_ID, List.of(VIEW_ID), TXN, "result", null,
                    TransactionState.LoadJobSourceType.FRONTEND, new TransactionState.TxnCoordinator(
                            TransactionState.TxnSourceType.FE, 0, "localhost", 1), -1, 1000);
            txn.registerWriteSchema(TXN, new TxnWriteSchemaSnapshot(VIEW_ID, Map.of(INDEX_ID, 1), Map.of(), false));
            txn.attachWindowCommit(checkpoint);
            TableCommitInfo table = new TableCommitInfo(VIEW_ID);
            table.setVersion(2);
            table.setVersionTime(30);
            table.addPartitionCommitInfo(new PartitionCommitInfo(PARTITION_ID, "", 2, 20, false, 99));
            txn.putIdToTableCommitInfo(VIEW_ID, table);
            txn.setTransactionStatus(TransactionStatus.VISIBLE);
            Mockito.when(env.getGlobalTransactionMgr()).thenReturn(manager);
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            txn.write(new DataOutputStream(bytes));
            TransactionState restored = TransactionState.read(new DataInputStream(
                    new ByteArrayInputStream(bytes.toByteArray())));
            Mockito.when(manager.getTransactionState(DB_ID, TXN)).thenReturn(restored);

            Mockito.when(scan.getOlapTable()).thenReturn(view);
            Mockito.when(scan.getSelectedIndexId()).thenReturn(INDEX_ID);
            Mockito.when(scan.getSelectedPartitionIds()).thenReturn(List.of(PARTITION_ID));
            Mockito.when(scan.getPushDownAggNoGroupingOp()).thenReturn(TPushAggOp.NONE);
            TPaloScanRange palo = new TPaloScanRange();
            palo.setTabletId(TABLET_ID);
            palo.setVersion("2");
            TScanRangeLocations locations = new TScanRangeLocations();
            TScanRange range = new TScanRange();
            range.setPaloScanRange(palo);
            locations.setScanRange(range);
            locations.setLocations(List.of(new TScanRangeLocation()));
            Mockito.when(scan.getScanRangeLocations(0)).thenReturn(List.of(locations));
        }

        void stubRead(MockedStatic<WindowSourceReader> execute, Runnable duringRead) {
            execute.when(() -> WindowSourceReader.execute(Mockito.eq(context), Mockito.anyString(),
                    Mockito.any(), Mockito.any(), Mockito.any())).thenAnswer(call -> {
                        Rows rows = call.getArgument(2);
                        Layout layout = WindowResultReader.bindLayout(view, definition);
                        rows.sendFields(layout.projection(), List.of(),
                                layout.types().stream().map(DataType::toCatalogDataType).toList());
                        rows.sendRow(packet("1970-01-01 00:00:00", "7", "5", "5"));
                        duringRead.run();
                        return List.of(scan);
                    });
        }

        Map<Key<String>, State> read() throws Exception {
            return WindowResultReader.read(context, view, definition, checkpoint);
        }
    }
}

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

package org.apache.doris.transaction;

import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.load.GroupCommitManager;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.trees.plans.commands.PrepareCommand;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.persist.ChangelogSwitchInfo;
import org.apache.doris.persist.ChangelogSwitchInfo.Placement;
import org.apache.doris.persist.ChangelogSwitchInfo.ReplicaPair;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.planner.GroupCommitBlockSink;
import org.apache.doris.planner.GroupCommitPlanner;
import org.apache.doris.proto.InternalService.PGroupCommitInsertResponse;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.PreparedStatementContext;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TPipelineFragmentParamsList;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.ChangelogWritePlan.CommitCheck;
import org.apache.doris.transaction.ChangelogWritePlan.CommitStatus;
import org.apache.doris.transaction.ChangelogWritePlan.Status;
import org.apache.doris.transaction.TransactionState.LoadJobSourceType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

class ChangelogCommitCheckTest {
    private final Env env = Mockito.mock(Env.class);
    private final OlapTable table = Mockito.mock(OlapTable.class);
    private final GlobalTransactionMgr global = new GlobalTransactionMgr(env);
    private final ChangelogSwitchInfo job = new ChangelogSwitchInfo(1, 2, 40, 7, 4, Map.of(5L, 10L),
            new ChangelogConfig(), new ChangelogConfig(true, 86400, false))
            .withPlacement(new Placement(6, Map.of(5L, "template"),
                    Map.of(11L, new ReplicaPair(5, 12, 13, 14, 15, 16)))).prepared();
    private DatabaseTransactionMgr manager;

    @BeforeEach
    void setUp() throws Exception {
        global.addDatabaseTransactionMgr(1L);
        manager = global.getDatabaseTransactionMgr(1);
        MaterializedIndexMeta base = Mockito.mock(MaterializedIndexMeta.class);
        Mockito.when(base.getSchemaVersion()).thenReturn(4);
        Mockito.when(table.getId()).thenReturn(2L);
        Mockito.when(table.getBaseIndexId()).thenReturn(3L);
        Mockito.when(table.getBaseSchemaVersion()).thenReturn(4);
        Mockito.when(table.getIndexMetaByIndexId(3)).thenReturn(base);
        Mockito.when(table.getIndexIdToMeta(true)).thenReturn(Map.of(3L, base));
        Mockito.when(table.getIndexIdToMeta()).thenReturn(Map.of(3L, base));
        Mockito.when(table.getChangelogConfig()).thenReturn(new ChangelogConfig());
        Mockito.when(table.getChangelogPeriodId()).thenReturn(7L);
        Mockito.when(table.getChangelogSwitchIntent()).thenReturn(job);
    }

    private TransactionState admit(long id, LoadJobSourceType source, long tableId) throws Exception {
        TransactionState txn = Mockito.spy(new TransactionState(1, new ArrayList<>(List.of(tableId)), id,
                "load_" + id, null, source,
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, 0, "localhost", 1),
                -1, 60000));
        Mockito.doNothing().when(txn).replaySetTransactionStatus();
        manager.replayUpsertTransactionState(txn);
        return txn;
    }

    @Test
    void disjointGroupDispatchDoesNotInvalidateEnableButStillInvalidatesDisable() throws Exception {
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentGlobalTransactionMgr).thenReturn(global);
            CommitCheck before = global.inspectChangelogCommits(job);
            var disable = new ChangelogWritePlan.ActivityCheck(global, 1);
            CommitCheck during;
            try (var other = new ChangelogWritePlan.GroupDispatch(1, 99)) {
                during = global.inspectChangelogCommits(job);
                ChangelogWritePlan.observeGroupPlan(1, 99);
                Assertions.assertEquals(CommitStatus.BE_UNVERIFIED, global.recheckChangelogCommits(table, before));
                Assertions.assertEquals(CommitStatus.BE_UNVERIFIED, global.recheckChangelogCommits(table, during));
                Assertions.assertFalse(disable.unchanged(global));
                Assertions.assertFalse(new ChangelogWritePlan.ActivityCheck(global, 1).unchanged(global));
            }
            Assertions.assertFalse(disable.unchanged(global));
            Assertions.assertTrue(new ChangelogWritePlan.ActivityCheck(global, 1).unchanged(global));
            Assertions.assertEquals(CommitStatus.BE_UNVERIFIED, global.recheckChangelogCommits(table, during));
            try (var currentTable = new ChangelogWritePlan.GroupDispatch(1, 2)) {
                Assertions.assertEquals(CommitStatus.CHANGED, global.recheckChangelogCommits(table, during));
                Assertions.assertEquals(CommitStatus.CHANGED,
                        global.recheckChangelogCommits(table, global.inspectChangelogCommits(job)));
            }
            Assertions.assertEquals(CommitStatus.CHANGED, global.recheckChangelogCommits(table, before));
        }
    }

    @Test
    void unknownScopesAndHashCollisionsDeferOnlyTheActivation() throws Exception {
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentGlobalTransactionMgr).thenReturn(global);
            for (long target : new long[] {0, -1, 66, 2}) {
                var initial = global.inspectChangelogCommits(job);
                try (var send = new ChangelogWritePlan.GroupDispatch(1, target);
                        var disjoint = new ChangelogWritePlan.GroupDispatch(1, 99)) {
                    Assertions.assertEquals(CommitStatus.CHANGED, global.recheckChangelogCommits(table, initial));
                }
                Assertions.assertEquals(CommitStatus.CHANGED, global.recheckChangelogCommits(table, initial));
                Assertions.assertEquals(CommitStatus.BE_UNVERIFIED,
                        global.recheckChangelogCommits(table, global.inspectChangelogCommits(job)));
            }
        }
    }

    @Test
    void lateTableOrChildCannotHideBehindAnEarlierSingleTableScope() throws Exception {
        var other = admit(121, LoadJobSourceType.BATCH_LOAD_JOB, 99);
        Assertions.assertEquals(99L, other.fixedChangelogTarget());
        CommitCheck first = global.inspectChangelogCommits(job);
        Assertions.assertTrue(first.getPendingWrites().isEmpty());
        other.addTableId(2);
        Assertions.assertEquals(0, other.fixedChangelogTarget());
        Assertions.assertEquals(CommitStatus.CHANGED, global.recheckChangelogCommits(table, first));
        Assertions.assertEquals(Status.UNKNOWN, global.inspectChangelogCommits(job).getPendingWrites().get(121L));
        other.removeTableId(2);
        CommitCheck second = global.inspectChangelogCommits(job);
        other.setSubTxnIds(List.of(121L, 122L));
        Assertions.assertEquals(0, other.fixedChangelogTarget());
        Assertions.assertEquals(CommitStatus.CHANGED, global.recheckChangelogCommits(table, second));
        Assertions.assertEquals(Status.UNKNOWN, global.inspectChangelogCommits(job).getPendingWrites().get(121L));
        var rout = admit(123, LoadJobSourceType.ROUTINE_LOAD_TASK, 99);
        CommitCheck third = global.inspectChangelogCommits(job);
        rout.registerWriteSchema(123, TxnWriteSchemaSnapshot.capture(table, false));
        Assertions.assertEquals(0, rout.fixedChangelogTarget());
        Assertions.assertEquals(CommitStatus.CHANGED, global.recheckChangelogCommits(table, third));
        Assertions.assertEquals(Status.LEGACY_OR_STALE, global.inspectChangelogCommits(job)
                .getPendingWrites().get(123L));
        for (var kind : List.of(LoadJobSourceType.INSERT_STREAMING, LoadJobSourceType.BACKEND_STREAMING)) {
            Assertions.assertEquals(0, admit(200 + kind.value(), kind, 99).fixedChangelogTarget());
        }
    }

    @Test
    void inconsistentCommitInfoOrReplayStaysDatabaseWide() throws Exception {
        TransactionState state = admit(128, LoadJobSourceType.BATCH_LOAD_JOB, 99);
        Assertions.assertEquals(99L, state.fixedChangelogTarget());
        CommitCheck before = global.inspectChangelogCommits(job);
        manager.replayUpsertTransactionState(state);
        Assertions.assertEquals(CommitStatus.CHANGED, global.recheckChangelogCommits(table, before));
        state.putIdToTableCommitInfo(99, new TableCommitInfo(2));
        Assertions.assertEquals(0, state.fixedChangelogTarget());
        state.putIdToTableCommitInfo(99, new TableCommitInfo(99));
        Assertions.assertEquals(99L, state.fixedChangelogTarget());
        state.putIdToTableCommitInfo(2, new TableCommitInfo(2));
        Assertions.assertEquals(0, state.fixedChangelogTarget());
    }

    @Test
    void groupSinkNeverBindsAnApparentTransactionId() throws Exception {
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentGlobalTransactionMgr).thenReturn(global);
            CommitCheck check = global.inspectChangelogCommits(job);
            GroupCommitBlockSink sink = new GroupCommitBlockSink(table, new TupleDescriptor(new TupleId(1)),
                    List.of(), "async_mode", 0);
            sink.init(new TUniqueId(1, 2), 20, 1, 60, 1, false, false, 60);
            Deencapsulation.invoke(sink, "createSchema", 1L, table);
            TxnWriteSchemaSnapshot snapshot = Deencapsulation.getField(sink, "writeSchemaSnapshot");
            Assertions.assertNull(snapshot.getChangelogWritePlan());
            Assertions.assertEquals(CommitStatus.CHANGED, global.recheckChangelogCommits(table, check));
            CommitCheck serialized = global.inspectChangelogCommits(job);
            Deencapsulation.invoke(sink, "toThrift");
            Assertions.assertEquals(CommitStatus.CHANGED, global.recheckChangelogCommits(table, serialized));
        }
    }

    @Test
    void preparedGroupCacheHitIsTrackedBeforeConvertingParameters() throws Exception {
        Database db = new Database(1, "group_db");
        Mockito.when(table.getDatabase()).thenReturn(db);
        GroupCommitManager groups = Mockito.mock(GroupCommitManager.class);
        Mockito.when(env.getGroupCommitManager()).thenReturn(groups);
        ConnectContext ctx = new ConnectContext();
        InsertIntoTableCommand insert = Mockito.mock(InsertIntoTableCommand.class);
        Mockito.when(insert.getTable(ctx)).thenReturn(table);
        PrepareCommand command = Mockito.mock(PrepareCommand.class);
        Mockito.when(command.getLogicalPlan()).thenReturn(insert);
        StatementContext statement = Mockito.mock(StatementContext.class);
        PreparedStatementContext prepared = new PreparedStatementContext(command, ctx, statement, "insert");
        GroupCommitPlanner cached = Mockito.mock(GroupCommitPlanner.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(cached, "db", db);
        Deencapsulation.setField(cached, "table", table);
        Deencapsulation.setField(cached, "targetColumnSize", 1);
        cached.baseSchemaVersion = table.getBaseSchemaVersion();
        prepared.groupCommitPlanner = Optional.of(cached);

        IllegalStateException stop = new IllegalStateException("stop before backend selection");
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            current.when(Env::getCurrentGlobalTransactionMgr).thenReturn(global);
            CommitCheck before = global.inspectChangelogCommits(job);
            Assertions.assertTrue(before.stillClearFor(job));
            Mockito.when(statement.getIdToPlaceholderRealExpr()).thenAnswer(call -> {
                // The old fragment has already been selected. No backend RPC or batch txn yet.
                CommitCheck during = global.inspectChangelogCommits(job);
                Assertions.assertTrue(during.getPendingWrites().isEmpty());
                Assertions.assertFalse(during.stillClearFor(job));
                Assertions.assertEquals(CommitStatus.CHANGED, global.recheckChangelogCommits(table, during));
                throw stop;
            });
            Assertions.assertSame(stop, Assertions.assertThrows(IllegalStateException.class,
                    () -> GroupCommitPlanner.executeGroupCommitInsert(ctx, prepared, statement)));
            Assertions.assertFalse(before.stillClearFor(job));
            Assertions.assertTrue(global.inspectChangelogCommits(job).stillClearFor(job));
        }
    }

    @Test
    void cachedGroupDispatchAndLostReplyInvalidateEvenAnEmptyInspection() throws Exception {
        GroupCommitManager groups = Mockito.mock(GroupCommitManager.class);
        Mockito.when(env.getGroupCommitManager()).thenReturn(groups);
        Backend backend = Mockito.mock(Backend.class);
        Mockito.when(backend.getHost()).thenReturn("localhost");
        ConnectContext context = new ConnectContext();
        Mockito.when(groups.selectBackendForGroupCommit(2, context)).thenAnswer(call -> {
            CommitCheck selecting = global.inspectChangelogCommits(job);
            Assertions.assertEquals(CommitStatus.CHANGED, global.recheckChangelogCommits(table, selecting));
            return backend;
        });
        GroupCommitPlanner cached = Mockito.mock(GroupCommitPlanner.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(cached, "db", new Database(1, "group_db"));
        Deencapsulation.setField(cached, "table", table);
        Deencapsulation.setField(cached, "loadId", new TUniqueId(1, 2));
        TPipelineFragmentParamsList params = new TPipelineFragmentParamsList();
        params.setParamsList(List.of());
        Deencapsulation.setField(cached, "execPlanFragmentParams", params);
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class);
                MockedStatic<BackendServiceProxy> rpc = Mockito.mockStatic(BackendServiceProxy.class)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            current.when(Env::getCurrentGlobalTransactionMgr).thenReturn(global);
            rpc.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            CommitCheck before = global.inspectChangelogCommits(job);
            Future<PGroupCommitInsertResponse> reply = Mockito.mock(Future.class);
            Mockito.when(proxy.groupCommitInsert(Mockito.any(), Mockito.any())).thenReturn(reply);
            Mockito.when(reply.get()).thenAnswer(call -> {
                CommitCheck during = global.inspectChangelogCommits(job);
                Assertions.assertTrue(during.getPendingWrites().isEmpty());
                Assertions.assertEquals(CommitStatus.CHANGED, global.recheckChangelogCommits(table, during));
                throw new ExecutionException(new Exception("lost reply"));
            });
            Assertions.assertThrows(ExecutionException.class,
                    () -> cached.executeGroupCommitInsert(context, List.of()));
            Assertions.assertEquals(CommitStatus.CHANGED, global.recheckChangelogCommits(table, before));
            Assertions.assertEquals(CommitStatus.BE_UNVERIFIED,
                    global.recheckChangelogCommits(table, global.inspectChangelogCommits(job)));
        }
    }

    @Test
    void childMissingFromInitialTableListAndPlanRemainsPending() throws Exception {
        TransactionState parent = admit(20, LoadJobSourceType.BACKEND_STREAMING, 99);
        parent.setSubTxnIds(List.of(20L, 21L));
        parent.getSubTxnIdToTableCommitInfo().put(21L, new TableCommitInfo(2));
        parent.setTransactionStatus(TransactionStatus.COMMITTED);
        Assertions.assertEquals(Map.of(20L, Status.UNKNOWN), global.inspectChangelogCommits(job).getPendingWrites());
        TransactionState replay = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(parent), TransactionState.class);
        Assertions.assertEquals(Status.UNKNOWN, replay.getChangelogWriteStatus(job));
    }

    @Test
    void emptySampleIsNotPermissionAndCannotBeReusedAfterReplacement() throws Exception {
        CommitCheck check = global.inspectChangelogCommits(job);
        Assertions.assertTrue(check.getPendingWrites().isEmpty());
        Assertions.assertThrows(AnalysisException.class, () -> global.inspectChangelogCommits(null));
        Assertions.assertEquals(CommitStatus.STALE_JOB, global.recheckChangelogCommits(null, check));
        Assertions.assertEquals(CommitStatus.BE_UNVERIFIED, global.recheckChangelogCommits(table, check));
        Mockito.when(table.getChangelogSwitchIntent()).thenReturn(null, job.cancelled(),
                GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(job), ChangelogSwitchInfo.class), job);
        for (int i = 0; i < 3; i++) {
            Assertions.assertEquals(CommitStatus.STALE_JOB, global.recheckChangelogCommits(table, check));
        }
        Mockito.when(table.getBaseSchemaVersion()).thenReturn(5);
        Assertions.assertEquals(CommitStatus.STALE_JOB, global.recheckChangelogCommits(table, check));
        Mockito.when(table.getBaseSchemaVersion()).thenReturn(4);
        global.removeDatabaseTransactionMgr(1L);
        global.addDatabaseTransactionMgr(1L);
        Assertions.assertEquals(CommitStatus.STALE_JOB, global.recheckChangelogCommits(table, check));
        Assertions.assertThrows(AnalysisException.class, () -> global.inspectChangelogCommits(job.cancelled()));
    }

    @Test
    void oldSinkAndUnresolvedGroupActivityDeferTheCutUntilCommit() throws Exception {
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentGlobalTransactionMgr).thenReturn(global);
            var first = global.inspectChangelogCommits(job);
            Assertions.assertTrue(first.canFreeze(job, global));
            try (var group = new ChangelogWritePlan.GroupDispatch(1, 2)) {
                Assertions.assertFalse(first.canFreeze(job, global));
                Assertions.assertFalse(global.inspectChangelogCommits(job).canFreeze(job, global));
            }
            TransactionState load = admit(22, LoadJobSourceType.BACKEND_STREAMING, 99);
            Assertions.assertFalse(global.inspectChangelogCommits(job).canFreeze(job, global));
            load.addTableId(2);
            load.registerWriteSchema(22, TxnWriteSchemaSnapshot.capture(table, false));
            load.setTransactionStatus(TransactionStatus.PRECOMMITTED);
            Assertions.assertFalse(global.inspectChangelogCommits(job).canFreeze(job, global));
            load.setTransactionStatus(TransactionStatus.COMMITTED);
            var committed = global.inspectChangelogCommits(job);
            Assertions.assertTrue(committed.canFreeze(job, global));
            Assertions.assertFalse(committed.stillClearFor(job));
        }
    }

    @Test
    void registrationAndLateTableMutationsInvalidateIndependentChecks() throws Exception {
        TransactionState load = admit(22, LoadJobSourceType.BACKEND_STREAMING, 99);
        CommitCheck first = global.inspectChangelogCommits(job);
        Assertions.assertEquals(Map.of(22L, Status.MAY_JOIN), first.getPendingWrites());
        Assertions.assertEquals(CommitStatus.PENDING_WRITES, global.recheckChangelogCommits(table, first));
        global.updateMultiTableRunningTransactionTableIds(1L, 22L, List.of(99L, 2L));
        Assertions.assertEquals(CommitStatus.CHANGED, global.recheckChangelogCommits(table, first));
        CommitCheck second = manager.inspectChangelogCommits(job);
        load.registerWriteSchema(22, TxnWriteSchemaSnapshot.captureForSink(1, 22, table, false));
        Assertions.assertEquals(CommitStatus.CHANGED, manager.recheckChangelogCommits(table, second));
        CommitCheck third = manager.inspectChangelogCommits(job);
        Assertions.assertEquals(Map.of(22L, Status.COLLECTING), third.getPendingWrites());
        load.registerWriteSchema(22, TxnWriteSchemaSnapshot.capture(table, false));
        Assertions.assertEquals(CommitStatus.CHANGED, manager.recheckChangelogCommits(table, third));
        Assertions.assertEquals(Status.LEGACY_OR_STALE, load.getChangelogWriteStatus(job));
        Assertions.assertEquals(Map.of(22L, Status.MAY_JOIN), first.getPendingWrites());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> first.getPendingWrites().clear());
    }

    @Test
    void lateTableAppendIsVisibleBeforeTheMutatorReturns() throws Exception {
        TransactionState load = admit(23, LoadJobSourceType.BATCH_LOAD_JOB, 99);
        List<Long> tables = Mockito.spy(new ArrayList<>(List.of(99L)));
        load.setTableIdList(tables);
        CommitCheck before = manager.inspectChangelogCommits(job);
        Assertions.assertTrue(before.getPendingWrites().isEmpty());
        Mockito.doAnswer(call -> {
            Object added = call.callRealMethod();
            Assertions.assertTrue(tables.contains(2L));
            Assertions.assertEquals(CommitStatus.CHANGED, manager.recheckChangelogCommits(table, before));
            return added;
        }).when(tables).add(2L);
        load.addTableId(2);
        Assertions.assertEquals(Map.of(23L, Status.UNKNOWN), manager.inspectChangelogCommits(job).getPendingWrites());
    }

    @Test
    void failedLateAppendCannotLeaveAnUnobservedChangeOrAnActiveWriter() throws Exception {
        TransactionState load = admit(24, LoadJobSourceType.BATCH_LOAD_JOB, 99);
        List<Long> tables = Mockito.spy(new ArrayList<>(List.of(99L)));
        load.setTableIdList(tables);
        CommitCheck before = manager.inspectChangelogCommits(job);
        Mockito.doAnswer(call -> {
            call.callRealMethod();
            throw new IllegalStateException("list changed before writer failed");
        }).when(tables).add(2L);
        Assertions.assertThrows(IllegalStateException.class, () -> load.addTableId(2));
        Assertions.assertTrue(tables.contains(2L));
        Assertions.assertEquals(CommitStatus.CHANGED, manager.recheckChangelogCommits(table, before));
        CommitCheck after = manager.inspectChangelogCommits(job);
        Assertions.assertEquals(CommitStatus.PENDING_WRITES, manager.recheckChangelogCommits(table, after));
    }

    @Test
    void admissionCannotBeCertifiedWhileTheRunningIndexIsBeingUpdated() throws Exception {
        TransactionState load = Mockito.spy(new TransactionState(1, new ArrayList<>(List.of(2L)), 25,
                "load_25", null, LoadJobSourceType.BATCH_LOAD_JOB,
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, 0, "localhost", 1),
                -1, 60000));
        CommitCheck before = manager.inspectChangelogCommits(job);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Mockito.doAnswer(call -> {
            entered.countDown();
            Assertions.assertTrue(release.await(10, TimeUnit.SECONDS));
            return call.callRealMethod();
        }).when(load).getTransactionId();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> writer = executor.submit(() -> {
                Deencapsulation.invoke(manager, "writeLock");
                try {
                    manager.unprotectUpdateInMemoryState(load, false);
                } finally {
                    Deencapsulation.invoke(manager, "writeUnlock");
                }
            });
            try {
                Assertions.assertTrue(entered.await(5, TimeUnit.SECONDS));
                CommitCheck during = manager.inspectChangelogCommits(job);
                Assertions.assertTrue(during.getPendingWrites().isEmpty());
                Assertions.assertEquals(CommitStatus.CHANGED, manager.recheckChangelogCommits(table, before));
                Assertions.assertEquals(CommitStatus.CHANGED, manager.recheckChangelogCommits(table, during));
            } finally {
                release.countDown();
            }
            writer.get(5, TimeUnit.SECONDS);
            CommitCheck after = manager.inspectChangelogCommits(job);
            Assertions.assertEquals(Map.of(25L, Status.UNKNOWN), after.getPendingWrites());
            Assertions.assertEquals(CommitStatus.PENDING_WRITES, manager.recheckChangelogCommits(table, after));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void writersCanEnterAndLeaveDuringInspectionWithoutAppearingInEitherSample() throws Exception {
        TransactionState fixed = admit(32, LoadJobSourceType.BATCH_LOAD_JOB, 99);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Mockito.doAnswer(call -> {
            entered.countDown();
            Assertions.assertTrue(release.await(10, TimeUnit.SECONDS));
            return call.callRealMethod();
        }).when(fixed).getChangelogWriteStatus(job);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<CommitCheck> inspection = executor.submit(() -> global.inspectChangelogCommits(job));
            try {
                Assertions.assertTrue(entered.await(5, TimeUnit.SECONDS));
                TransactionState first = admit(33, LoadJobSourceType.INSERT_STREAMING, 99);
                TransactionState second = admit(34, LoadJobSourceType.BACKEND_STREAMING, 2);
                first.addTableId(2);
                first.registerWriteSchema(33, TxnWriteSchemaSnapshot.captureForSink(1, 33, table, false));
                for (TransactionState txn : List.of(second, first)) {
                    txn.setTransactionStatus(TransactionStatus.ABORTED);
                    manager.replayUpsertTransactionState(txn);
                }
                Assertions.assertFalse(inspection.isDone());
            } finally {
                release.countDown();
            }
            CommitCheck before = inspection.get(5, TimeUnit.SECONDS);
            Assertions.assertTrue(before.getPendingWrites().isEmpty());
            Assertions.assertTrue(manager.getPendingChangelogWrites(job).isEmpty());
            Assertions.assertEquals(CommitStatus.CHANGED, global.recheckChangelogCommits(table, before));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void overlappingCommitAttemptsAreCountedIndividuallyAndFailureReleasesThem() throws Exception {
        CountDownLatch entered = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        Mockito.when(env.getInternalCatalog()).thenAnswer(call -> {
            entered.countDown();
            Assertions.assertTrue(release.await(10, TimeUnit.SECONDS));
            throw new IllegalStateException("catalog unavailable");
        });
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<?> twoPhase = executor.submit(() -> Assertions.assertThrows(IllegalStateException.class,
                    () -> manager.commitTransaction(null, 71, null, null, true)));
            Future<?> children = executor.submit(() -> Assertions.assertThrows(IllegalStateException.class,
                    () -> manager.commitTransaction(72, List.of(table), List.of())));
            CommitCheck during;
            try {
                Assertions.assertTrue(entered.await(5, TimeUnit.SECONDS));
                during = manager.inspectChangelogCommits(job);
                Assertions.assertTrue(during.getPendingWrites().isEmpty());
                Assertions.assertEquals(CommitStatus.CHANGED, manager.recheckChangelogCommits(table, during));
            } finally {
                release.countDown();
            }
            children.get(5, TimeUnit.SECONDS);
            twoPhase.get(5, TimeUnit.SECONDS);
            Assertions.assertEquals(CommitStatus.CHANGED, manager.recheckChangelogCommits(table, during));
            Assertions.assertEquals(CommitStatus.BE_UNVERIFIED,
                    manager.recheckChangelogCommits(table, manager.inspectChangelogCommits(job)));
        } finally {
            executor.shutdownNow();
        }
    }
}

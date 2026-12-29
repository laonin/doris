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
import org.apache.doris.catalog.CatalogTestUtil;
import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FakeEditLog;
import org.apache.doris.catalog.FakeEnv;
import org.apache.doris.catalog.LocalReplica;
import org.apache.doris.catalog.LocalTabletInvertedIndex;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.TabletMeta;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.journal.Journal;
import org.apache.doris.journal.JournalBatch;
import org.apache.doris.persist.BatchRemoveTransactionsOperationV2;
import org.apache.doris.persist.ChangelogSwitchInfo;
import org.apache.doris.persist.ChangelogSwitchInfo.Placement;
import org.apache.doris.persist.ChangelogSwitchInfo.ReplicaPair;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.planner.GroupCommitBlockSink;
import org.apache.doris.planner.OlapTableSink;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.task.AgentBatchTask;
import org.apache.doris.task.AgentTaskExecutor;
import org.apache.doris.task.AgentTaskQueue;
import org.apache.doris.task.PublishVersionTask;
import org.apache.doris.thrift.TChangelogWriteColumnMapping;
import org.apache.doris.thrift.TChangelogWriteColumnMappings;
import org.apache.doris.thrift.TOlapTableSchemaParam;
import org.apache.doris.thrift.TPartitionVersionInfo;
import org.apache.doris.thrift.TPublishVersionRequest;
import org.apache.doris.thrift.TStagedChangelogWrite;
import org.apache.doris.thrift.TStorageMedium;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.ChangelogWritePlan.Status;
import org.apache.doris.transaction.TransactionState.LoadJobSourceType;
import org.apache.doris.tso.TSOService;

import org.apache.thrift.TDeserializer;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TCompactProtocol;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

class ChangelogWritePlanTest {
    private final OlapTable table = Mockito.mock(OlapTable.class);
    private final ChangelogSwitchInfo job = enable(40, 7);

    private static ChangelogSwitchInfo enable(long jobId, long period) {
        return new ChangelogSwitchInfo(1, 2, jobId, period, 4, Map.of(5L, 10L),
                new ChangelogConfig(), new ChangelogConfig(true, 86400, false))
                .withPlacement(new Placement(6, Map.of(5L, "template"),
                        Map.of(11L, new ReplicaPair(5, 12, 13, 14, 15, 16))));
    }

    @BeforeEach
    void setUp() {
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

    private TransactionState txn(long id, LoadJobSourceType source, Long... tables) {
        return new TransactionState(1, new ArrayList<>(List.of(tables)), id, "load_" + id, null,
                source, new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, 0, "localhost", 1),
                -1, 60000);
    }

    @Test
    void dispatchChangelogAbortWithoutFlushingOrdinaryAborts() throws Exception {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database db = Mockito.mock(Database.class);
        SystemInfoService system = Mockito.mock(SystemInfoService.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(catalog.getDbNullable(1L)).thenReturn(db);
        Mockito.when(db.getTableNullable(2L)).thenReturn(table);
        Mockito.when(table.hasChangelogSwitchHistory()).thenReturn(true);
        Mockito.when(system.getAllBackendIds(false)).thenReturn(List.of(31L, 32L));
        DatabaseTransactionMgr manager = new DatabaseTransactionMgr(1, env, null);
        TransactionState ordinary = txn(19, LoadJobSourceType.BACKEND_STREAMING, 99L);
        TransactionState staged = txn(20, LoadJobSourceType.BACKEND_STREAMING, 99L, 2L);
        TransactionState second = txn(21, LoadJobSourceType.BACKEND_STREAMING, 99L);
        TransactionState third = txn(22, LoadJobSourceType.BACKEND_STREAMING, 99L);
        for (TransactionState state : List.of(ordinary, staged, second, third)) {
            state.setTransactionStatus(TransactionStatus.ABORTED);
        }
        try (MockedStatic<Env> global = Mockito.mockStatic(Env.class);
                MockedStatic<AgentTaskExecutor> executor = Mockito.mockStatic(AgentTaskExecutor.class)) {
            global.when(Env::getCurrentSystemInfo).thenReturn(system);
            Deencapsulation.invoke(manager, "clearBackendTransactions", ordinary);
            executor.verifyNoInteractions();
            Deencapsulation.invoke(manager, "clearBackendTransactions", staged);
            ArgumentCaptor<AgentBatchTask> batch = ArgumentCaptor.forClass(AgentBatchTask.class);
            executor.verify(() -> AgentTaskExecutor.submit(batch.capture()));
            Assertions.assertEquals(2, batch.getValue().getTaskNum());
            Assertions.assertTrue(batch.getValue().getAllTasks().stream().allMatch(task -> task.getSignature() == 20));
            Deencapsulation.invoke(manager, "clearBackendTransactions", second);
            executor.verifyNoMoreInteractions();
            Deencapsulation.invoke(manager, "clearBackendTransactions", third);
            executor.verify(() -> AgentTaskExecutor.submit(batch.capture()), Mockito.times(2));
            Assertions.assertEquals(List.of(19L, 19L, 21L, 21L, 22L, 22L), batch.getValue().getAllTasks().stream()
                    .map(task -> task.getSignature()).sorted().toList());
        }
    }

    private TxnWriteSchemaSnapshot plan(long id) {
        return TxnWriteSchemaSnapshot.captureForSink(1, id, table, false);
    }

    private ChangelogSwitchInfo mappedJob() {
        ChangelogWriteMapping mapping = ChangelogWriteMapping.fromThrift(new TChangelogWriteColumnMappings()
                .setNeedHistoricalValue(false).setEntries(List.of(new TChangelogWriteColumnMapping()
                        .setSourceColumnUniqueId(1).setCurrentColumnUniqueId(8))));
        return new ChangelogSwitchInfo(1, 2, 40, 7, 4, Map.of(5L, 10L),
                new ChangelogConfig(), new ChangelogConfig(true, 86400, false))
                .withPlacement(new Placement(6, Map.of(5L, "template"),
                        Map.of(11L, new ReplicaPair(5, 12, 13, 14, 15, 16)), 3, mapping)).prepared();
    }

    @Test
    void freezeDistinguishesOriginalSinkFromObservationAndRetry() throws Exception {
        ChangelogSwitchInfo ready = mappedJob();
        Mockito.when(table.getChangelogSwitchIntent()).thenReturn(ready);
        GlobalTransactionMgr global = new GlobalTransactionMgr(Mockito.mock(Env.class));
        global.addDatabaseTransactionMgr(1L);
        DatabaseTransactionMgr manager = global.getDatabaseTransactionMgr(1);
        TransactionState load = Mockito.spy(txn(20, LoadJobSourceType.BACKEND_STREAMING, 2L));
        Mockito.doNothing().when(load).replaySetTransactionStatus();
        manager.replayUpsertTransactionState(load);
        Assertions.assertFalse(manager.inspectChangelogCommits(ready).canFreeze(ready, global));

        OlapTableSink sink = new OlapTableSink(table, new TupleDescriptor(new TupleId(1)), List.of());
        sink.init(new TUniqueId(1, 2), 20, 1, 60, 1, false, false, 60);
        TOlapTableSchemaParam schema = Deencapsulation.invoke(sink, "createSchema", 1L, table);
        Assertions.assertTrue(schema.isSetStagedChangelogWrite());
        TxnWriteSchemaSnapshot attached = Deencapsulation.getField(sink, "writeSchemaSnapshot");
        load.registerWriteSchema(20, attached);
        var sample = manager.inspectChangelogCommits(ready);
        Assertions.assertTrue(sample.canFreeze(ready, global));
        Assertions.assertFalse(sample.stillClearFor(ready));
        Assertions.assertFalse(sample.canFreeze(mappedJob(), global));
        Assertions.assertEquals(Map.of(20L, Status.COLLECTING), sample.getPendingWrites());

        TransactionState twoPhase = txn(21, LoadJobSourceType.BACKEND_STREAMING, 2L);
        TOlapTableSchemaParam wire = new TOlapTableSchemaParam().setDbId(1).setTableId(2).setVersion(4);
        twoPhase.registerWriteSchema(21, plan(21).attachStagedWrite(wire, 21, table));
        Assertions.assertTrue(twoPhase.canCrossChangelogCut(ready));
        twoPhase.setTransactionStatus(TransactionStatus.PRECOMMITTED);
        Assertions.assertFalse(twoPhase.canCrossChangelogCut(ready));

        // A retry can use the same layout without carrying the staged description.
        load.registerWriteSchema(20, plan(20));
        Assertions.assertFalse(sample.canFreeze(ready, global));
        Assertions.assertFalse(manager.inspectChangelogCommits(ready).canFreeze(ready, global));
        load.setTransactionStatus(TransactionStatus.COMMITTED);
        var committed = manager.inspectChangelogCommits(ready);
        Assertions.assertTrue(committed.canFreeze(ready, global));
        Assertions.assertFalse(committed.stillClearFor(ready));
        global.removeDatabaseTransactionMgr(1L);
        global.addDatabaseTransactionMgr(1L);
        Assertions.assertFalse(committed.canFreeze(ready, global));
    }

    @Test
    void retryWithoutWireCandidateDowngradesBothOrdersEvenAcrossReplay() throws Exception {
        ChangelogSwitchInfo intent = mappedJob();
        Mockito.when(table.getChangelogSwitchIntent()).thenReturn(intent);
        OlapTableSink sink = new OlapTableSink(table, new TupleDescriptor(new TupleId(1)), List.of());
        sink.init(new TUniqueId(1, 2), 20, 1, 60, 1, false, false, 60);
        TOlapTableSchemaParam schema = Deencapsulation.invoke(sink, "createSchema", 1L, table);
        Assertions.assertTrue(schema.isSetStagedChangelogWrite());
        TxnWriteSchemaSnapshot attached = Deencapsulation.getField(sink, "writeSchemaSnapshot");
        TxnWriteSchemaSnapshot observation = plan(20);
        Assertions.assertEquals(attached, observation);
        for (boolean withWireFirst : List.of(true, false)) {
            TransactionState load = txn(20, LoadJobSourceType.BACKEND_STREAMING, 2L);
            load.registerWriteSchema(20, withWireFirst ? attached : observation);
            TransactionState replay = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(load), TransactionState.class);
            replay.registerWriteSchema(20, withWireFirst ? attached : observation);
            Assertions.assertEquals(Status.COLLECTING, replay.getChangelogWriteStatus(intent));
            replay.registerWriteSchema(20, withWireFirst ? observation : attached);
            replay.registerWriteSchema(20, attached);
            Assertions.assertEquals(Status.LEGACY_OR_STALE, replay.getChangelogWriteStatus(intent));
            replay.setTransactionStatus(TransactionStatus.PRECOMMITTED);
            Assertions.assertEquals(Status.LEGACY_OR_STALE, replay.getChangelogWriteStatus(intent));
            Assertions.assertEquals(observation, replay.getWriteSchema(20, 2));
            Assertions.assertTrue(replay.getChangelogWriteMappings(20).isEmpty());
        }
    }

    @Test
    void preparedSinkCarriesSeparateCandidateWithoutPublishingAnIndex() throws Exception {
        ChangelogSwitchInfo intent = mappedJob();
        ChangelogWriteMapping mapping = intent.getPlacement().getMapping();
        Mockito.when(table.getChangelogSwitchIntent()).thenReturn(intent);
        OlapTableSink sink = new OlapTableSink(table, new TupleDescriptor(new TupleId(1)), List.of());
        sink.init(new TUniqueId(1, 2), 20, 1, 60, 1, false, false, 60);
        TOlapTableSchemaParam schema = Deencapsulation.invoke(sink, "createSchema", 1L, table);
        Assertions.assertEquals(1, schema.getIndexesSize());
        Assertions.assertEquals(0, schema.getChangelogIndexSchemasSize());
        Assertions.assertFalse(schema.getIndexes().get(0).isSetChangelogColumnMappings());
        Assertions.assertTrue(schema.isSetStagedChangelogWrite());
        // The mock tuple has no slots. Supply the required empty list for wire serialization.
        schema.setSlotDescs(List.of());
        byte[] bytes = new TSerializer(new TCompactProtocol.Factory()).serialize(schema);
        TOlapTableSchemaParam copy = new TOlapTableSchemaParam();
        new TDeserializer(new TCompactProtocol.Factory()).deserialize(copy, bytes);
        TStagedChangelogWrite staged = copy.getStagedChangelogWrite();
        Assertions.assertNotNull(staged);
        Assertions.assertEquals(1, staged.getDbId());
        Assertions.assertEquals(2, staged.getTableId());
        Assertions.assertEquals(4, staged.getSchemaVersion());
        Assertions.assertEquals(20, staged.getWriteTxnId());
        Assertions.assertEquals(40, staged.getJobId());
        Assertions.assertEquals(7, staged.getSourcePeriodId());
        Assertions.assertEquals(40, staged.getTargetPeriodId());
        Assertions.assertEquals(3, staged.getSourceIndexId());
        Assertions.assertEquals(6, staged.getCompanionIndexId());
        Assertions.assertEquals(mapping, ChangelogWriteMapping.fromThrift(staged.getMapping()));
        TxnWriteSchemaSnapshot full = plan(20);
        TxnWriteSchemaSnapshot partial = TxnWriteSchemaSnapshot.captureForSink(1, 20, table, true);
        copy.unsetStagedChangelogWrite();
        partial.attachStagedWrite(copy, 20, table);
        Assertions.assertFalse(copy.isSetStagedChangelogWrite());
        full.attachStagedWrite(copy, 21, table);
        Assertions.assertFalse(copy.isSetStagedChangelogWrite());
        Mockito.when(table.getChangelogSwitchIntent()).thenReturn(intent.cancelled());
        full.attachStagedWrite(copy, 20, table);
        Assertions.assertFalse(copy.isSetStagedChangelogWrite());
    }

    @Test
    void actualSinkCapturesBothPreparationStatesWithoutPublishingAnIndex() throws Exception {
        TransactionState load = txn(20, LoadJobSourceType.BACKEND_STREAMING, 2L);
        for (ChangelogSwitchInfo intent : List.of(job, job.prepared())) {
            Mockito.when(table.getChangelogSwitchIntent()).thenReturn(intent);
            OlapTableSink sink = new OlapTableSink(table, new TupleDescriptor(new TupleId(1)), List.of());
            sink.init(new TUniqueId(1, 2), 20, 1, 60, 1, false, false, 60);
            TOlapTableSchemaParam schema = Deencapsulation.invoke(sink, "createSchema", 1L, table);
            Assertions.assertEquals(1, schema.getIndexesSize());
            Assertions.assertEquals(0, schema.getChangelogIndexSchemasSize());
            TxnWriteSchemaSnapshot snapshot = Deencapsulation.getField(sink, "writeSchemaSnapshot");
            load.registerWriteSchema(20, snapshot);
            Assertions.assertTrue(load.getChangelogWriteMappings(20).isEmpty());
            Assertions.assertEquals(Status.COLLECTING, load.getChangelogWriteStatus(intent));
        }
        load.setTransactionStatus(TransactionStatus.PRECOMMITTED);
        Assertions.assertEquals(Status.BE_UNVERIFIED, load.getChangelogWriteStatus(job.prepared()));
        Assertions.assertEquals(Status.LEGACY_OR_STALE, load.getChangelogWriteStatus(enable(41, 7)));
        Assertions.assertEquals(Status.LEGACY_OR_STALE, load.getChangelogWriteStatus(enable(40, 8)));
        Assertions.assertEquals(Status.UNKNOWN, load.getChangelogWriteStatus(job.cancelled()));
    }

    @Test
    void pendingJournalAndCancelledOrInconsistentIntentsNeverBind() {
        Mockito.when(table.getChangelogSwitchIntent()).thenReturn(null, job.cancelled(), job.cancelled().cleaned(),
                enable(40, 8), job);
        for (int i = 0; i < 4; i++) {
            Assertions.assertNull(plan(20).getChangelogWritePlan());
        }
        Assertions.assertNull(TxnWriteSchemaSnapshot.captureForSink(9, 20, table, false).getChangelogWritePlan());
        Assertions.assertNull(plan(-1).getChangelogWritePlan());
        Mockito.when(table.getBaseSchemaVersion()).thenReturn(5);
        Assertions.assertNull(plan(20).getChangelogWritePlan());
        Mockito.when(table.getBaseSchemaVersion()).thenReturn(4);
        table.getChangelogConfig().setConfigVersion(1);
        Assertions.assertNull(plan(20).getChangelogWritePlan());
    }

    @Test
    void retriesCannotUpgradeOldPlansOrRejectSameSchemaWrites() {
        Mockito.when(table.getChangelogSwitchIntent()).thenReturn(null, job);
        TxnWriteSchemaSnapshot old = plan(20);
        TxnWriteSchemaSnapshot current = plan(20);
        Assertions.assertEquals(old, current);
        Assertions.assertEquals(old.hashCode(), current.hashCode());
        for (TxnWriteSchemaSnapshot first : List.of(old, current)) {
            TransactionState load = txn(20, LoadJobSourceType.INSERT_STREAMING, 2L);
            load.registerWriteSchema(20, first);
            load.registerWriteSchema(20, old);
            load.registerWriteSchema(20, current);
            Assertions.assertEquals(Status.LEGACY_OR_STALE, load.getChangelogWriteStatus(job));
        }
        TransactionState load = txn(20, LoadJobSourceType.INSERT_STREAMING, 2L);
        load.registerWriteSchema(20, current);
        Mockito.when(table.getChangelogSwitchIntent()).thenReturn(enable(41, 7));
        load.registerWriteSchema(20, plan(20));
        Assertions.assertEquals(Status.LEGACY_OR_STALE, load.getChangelogWriteStatus(job));
        Assertions.assertEquals(Status.LEGACY_OR_STALE, load.getChangelogWriteStatus(enable(41, 7)));
        Assertions.assertThrows(IllegalStateException.class, () -> load.registerWriteSchema(20,
                new TxnWriteSchemaSnapshot(2, Map.of(3L, 5), Map.of(), false)));
    }

    @Test
    void beginSchemaAndReplayedSnapshotsCannotStandInForTheDispatchedPlan() {
        TransactionState values = txn(20, LoadJobSourceType.INSERT_STREAMING, 2L);
        values.registerWriteSchema(20, TxnWriteSchemaSnapshot.capture(table, false));
        values.registerWriteSchema(20, plan(20));
        Assertions.assertEquals(Status.LEGACY_OR_STALE, values.getChangelogWriteStatus(job));
        TransactionState load = txn(21, LoadJobSourceType.BATCH_LOAD_JOB, 2L);
        load.registerWriteSchema(21, plan(21));
        load.setTransactionStatus(TransactionStatus.PRECOMMITTED);
        String json = GsonUtils.GSON.toJson(load);
        Assertions.assertFalse(json.contains("changelogWritePlan"));
        TransactionState replay = GsonUtils.GSON.fromJson(json, TransactionState.class);
        replay.registerWriteSchema(21, plan(21));
        Assertions.assertEquals(Status.LEGACY_OR_STALE, replay.getChangelogWriteStatus(job));
        Assertions.assertEquals(load.getWriteSchema(21, 2), replay.getWriteSchema(21, 2));
    }

    @Test
    void onlyTheMappedTargetLosesItsBaseOnlyMarker() {
        TransactionState load = txn(20, LoadJobSourceType.BACKEND_STREAMING, 2L, 99L);
        ChangelogWriteMapping mapping = ChangelogWriteMapping.fromThrift(new TChangelogWriteColumnMappings()
                .setNeedHistoricalValue(false).setEntries(List.of(new TChangelogWriteColumnMapping()
                        .setSourceColumnUniqueId(1).setCurrentColumnUniqueId(8))));
        load.registerWriteSchema(20, new TxnWriteSchemaSnapshot(2, Map.of(3L, 4), Map.of(3L, mapping), false));
        TableCommitInfo mapped = new TableCommitInfo(2);
        TableCommitInfo other = new TableCommitInfo(99);
        load.markBaseOnlyCommit(20, mapped, job.getJobId());
        load.markBaseOnlyCommit(20, other, 72);
        Assertions.assertEquals(0, mapped.getBaseOnlyJob());
        Assertions.assertEquals(72, other.getBaseOnlyJob());
        Assertions.assertEquals(Map.of(3L, mapping), load.getChangelogWriteMappings(20));
        mapped.markBaseOnly(job.getJobId());
        load.putIdToTableCommitInfo(2, mapped);
        load.putIdToTableCommitInfo(99, other);
        TransactionState replay = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(load), TransactionState.class);
        Assertions.assertEquals(0, replay.getTableCommitInfo(2).getBaseOnlyJob());
        Assertions.assertEquals(72, replay.getTableCommitInfo(99).getBaseOnlyJob());
        Assertions.assertEquals(Map.of(3L, mapping), replay.getChangelogWriteMappings(20));
    }

    @Test
    void checksEveryChildAndTheActualWriteId() {
        TransactionState mixed = txn(20, LoadJobSourceType.INSERT_STREAMING, 2L);
        mixed.registerWriteSchema(20, plan(20));
        mixed.registerWriteSchema(21, TxnWriteSchemaSnapshot.capture(table, false));
        Assertions.assertEquals(Status.LEGACY_OR_STALE, mixed.getChangelogWriteStatus(job));
        TransactionState wrongId = txn(30, LoadJobSourceType.BATCH_LOAD_JOB, 2L);
        wrongId.registerWriteSchema(30, plan(31));
        Assertions.assertEquals(Status.LEGACY_OR_STALE, wrongId.getChangelogWriteStatus(job));
        TransactionState missing = txn(40, LoadJobSourceType.INSERT_STREAMING, 2L);
        missing.registerWriteSchema(40, plan(40));
        missing.setSubTxnIds(List.of(40L, 41L));
        missing.setTransactionStatus(TransactionStatus.COMMITTED);
        Assertions.assertEquals(Status.UNKNOWN, missing.getChangelogWriteStatus(job));
    }

    @Test
    void lateTablesStayInTheSampleEvenWhenTheDdlWatermarkMissesThem() throws Exception {
        DatabaseTransactionMgr manager = new DatabaseTransactionMgr(1, Mockito.mock(Env.class), null);
        for (LoadJobSourceType source : List.of(LoadJobSourceType.INSERT_STREAMING,
                LoadJobSourceType.BACKEND_STREAMING)) {
            long id = 100 + source.value();
            TransactionState load = Mockito.spy(txn(id, source, 99L));
            Mockito.doNothing().when(load).replaySetTransactionStatus();
            manager.replayUpsertTransactionState(load);
            Assertions.assertTrue(manager.isPreviousTransactionsFinished(id, List.of(2L)));
            Assertions.assertEquals(Map.of(id, Status.MAY_JOIN), manager.getPendingChangelogWrites(job));
            load.addTableId(2);
            load.registerWriteSchema(id, plan(id));
            Assertions.assertEquals(Status.COLLECTING, manager.getPendingChangelogWrites(job).get(id));
            load.setTransactionStatus(TransactionStatus.ABORTED);
            manager.replayUpsertTransactionState(load);
            Assertions.assertTrue(manager.getPendingChangelogWrites(job).isEmpty());
        }
    }

    @Test
    void groupCommitWithoutRegistrationAndUnknownSourcesCannotBeExcluded() throws Exception {
        GroupCommitBlockSink group = new GroupCommitBlockSink(table, new TupleDescriptor(new TupleId(1)),
                List.of(), "async_mode", 0);
        group.init(new TUniqueId(1, 2), -1, 1, 60, 1, false, false, 60);
        Deencapsulation.invoke(group, "createSchema", 1L, table);
        TxnWriteSchemaSnapshot snapshot = Deencapsulation.getField(group, "writeSchemaSnapshot");
        Assertions.assertNull(snapshot.getChangelogWritePlan());
        TransactionState streaming = txn(21, LoadJobSourceType.BACKEND_STREAMING, 2L);
        streaming.setTransactionStatus(TransactionStatus.PRECOMMITTED);
        Assertions.assertEquals(Status.MAY_JOIN, streaming.getChangelogWriteStatus(job));
        Assertions.assertEquals(Status.UNKNOWN, txn(22, null, 99L).getChangelogWriteStatus(job));
        Assertions.assertEquals(Status.UNKNOWN, txn(23, LoadJobSourceType.FRONTEND).getChangelogWriteStatus(job));
        TransactionState fixed = txn(24, LoadJobSourceType.BATCH_LOAD_JOB, 99L);
        Assertions.assertEquals(Status.UNRELATED, fixed.getChangelogWriteStatus(job));
        fixed.setTransactionStatus(TransactionStatus.UNKNOWN);
        Assertions.assertEquals(Status.UNKNOWN, fixed.getChangelogWriteStatus(job));
    }

    @Test
    void concurrentRegistrationAndStalePlacementCannotReviveReports() throws Exception {
        ChangelogSwitchInfo prepared = mappedJob();
        Mockito.when(table.getChangelogSwitchIntent()).thenReturn(prepared);
        LocalReplica replica = Mockito.mock(LocalReplica.class);
        Mockito.when(replica.getId()).thenReturn(11L);
        Mockito.when(replica.getBackendIdWithoutException()).thenReturn(13L);
        Mockito.when(replica.getPathHash()).thenReturn(14L);
        Mockito.when(replica.getState()).thenReturn(Replica.ReplicaState.NORMAL);
        for (String mode : List.of("changed", "same", "stale", "rollup")) {
            Mockito.when(replica.getVersion()).thenReturn(mode.equals("stale") ? 9L : 10L);
            TransactionState load = txn(20, LoadJobSourceType.BACKEND_STREAMING, 2L);
            TxnWriteSchemaSnapshot observed = plan(20);
            TOlapTableSchemaParam wire = new TOlapTableSchemaParam().setDbId(1).setTableId(2).setVersion(4);
            load.registerWriteSchema(20, observed.attachStagedWrite(wire, 20, table));
            TxnWriteSchemaSnapshot.Reports reports = load.collectChangelogReports(table);
            reports.add(mode.equals("rollup") ? 30 : 3, 5, 12, 13, replica);
            reports.finish();
            if (mode.equals("changed")) {
                load.registerWriteSchema(20, observed);
            }
            synchronized (load) {
                load.installChangelogReports(List.of(reports));
                load.setTransactionStatus(TransactionStatus.COMMITTED);
            }
            if (mode.equals("same")) {
                Assertions.assertNotNull(load.getChangelogProbe(prepared));
                ChangelogSwitchInfo replaced = new ChangelogSwitchInfo(1, 2, 40, 7, 4, Map.of(5L, 10L),
                        new ChangelogConfig(), new ChangelogConfig(true, 86400, false))
                        .withPlacement(new Placement(6, Map.of(5L, "template"),
                                Map.of(11L, new ReplicaPair(5, 12, 13, 14, 15, 160)), 3,
                                prepared.getPlacement().getMapping())).prepared();
                Assertions.assertNull(load.getChangelogProbe(replaced));
            } else {
                Assertions.assertNull(load.getChangelogProbe(prepared), mode);
            }
        }
    }

    private ChangelogSwitchInfo windowJob() {
        ChangelogSwitchInfo prepared = new ChangelogSwitchInfo(1, 2, 40, 7, 4, Map.of(5L, 10L, 8L, 10L),
                new ChangelogConfig(), new ChangelogConfig(true, 86400, false))
                .withPlacement(new Placement(6, Map.of(5L, "a", 8L, "b"),
                        Map.of(11L, new ReplicaPair(5, 12, 13, 14, 15, 16),
                                21L, new ReplicaPair(8, 22, 23, 24, 25, 26)),
                        3, mappedJob().getPlacement().getMapping())).prepared();
        Mockito.when(table.getChangelogSwitchIntent()).thenReturn(prepared);
        return prepared;
    }

    private TransactionState windowSource(long id, long tso, long a, long b) throws Exception {
        TransactionState state = txn(id, LoadJobSourceType.BACKEND_STREAMING, 2L);
        TOlapTableSchemaParam wire = new TOlapTableSchemaParam().setDbId(1).setTableId(2).setVersion(4);
        state.registerWriteSchema(id, plan(id).attachStagedWrite(wire, id, table));
        TxnWriteSchemaSnapshot.Reports reports = state.collectChangelogReports(table);
        TableCommitInfo commit = new TableCommitInfo(2);
        commit.markBaseOnly(40);
        commit.stageCommitTime(tso);
        for (long partition : List.of(5L, 8L)) {
            long version = partition == 5 ? a : b;
            if (version == 0) {
                continue;
            }
            long replicaId = partition == 5 ? 11 : 21;
            LocalReplica replica = Mockito.mock(LocalReplica.class);
            Mockito.when(replica.getId()).thenReturn(replicaId);
            Mockito.when(replica.getBackendIdWithoutException()).thenReturn(replicaId + 2);
            Mockito.when(replica.getPathHash()).thenReturn(replicaId + 3);
            Mockito.when(replica.getVersion()).thenReturn(10L);
            Mockito.when(replica.getState()).thenReturn(Replica.ReplicaState.NORMAL);
            reports.add(3, partition, replicaId + 1, replicaId + 2, replica);
            commit.addPartitionCommitInfo(new PartitionCommitInfo(partition, "", version, 1, false));
        }
        reports.finish();
        synchronized (state) {
            state.installChangelogReports(List.of(reports));
            state.putIdToTableCommitInfo(2, commit);
            state.setErrorReplicas(java.util.Set.of());
            state.setTransactionStatus(TransactionStatus.COMMITTED);
            state.setTransactionStatus(TransactionStatus.VISIBLE);
        }
        return GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(state), TransactionState.class);
    }

    @Test
    void retirementCannotBorrowAFrontierFromTheOtherQueue() throws Exception {
        windowJob();
        var index = new ChangelogSourceWindow.Index();
        var earlier = windowSource(91, 101, 11, 0);
        var later = windowSource(92, 102, 12, 0);
        var retained = Map.of(91L, earlier, 92L, later);
        index.add(earlier, retained);
        var expiry = index.new Expiry();
        expiry.inspect(List.of(earlier), 1, tableId -> partition -> Long.MAX_VALUE);
        // The cut is frozen after inspecting the first queue. A new event can be in
        // the second queue by the time the same cleanup round reaches it.
        index.add(later, retained);
        expiry.inspect(List.of(later), 1, tableId -> partition -> 11L);
        Assertions.assertTrue(expiry.allows(91));
        Assertions.assertFalse(expiry.allows(92), "second queue borrowed the pre-cut frontier");
        var complete = index.new Expiry();
        complete.inspect(List.of(earlier, later), 2, tableId -> partition -> 12L);
        Assertions.assertTrue(complete.allowsAll());
    }

    @Test
    void manualRetirementChecksRegistrationsBeforeReadingTheCut() throws Exception {
        windowJob();
        var index = new ChangelogSourceWindow.Index();
        var retained = Map.of(91L, windowSource(91, 101, 11, 0), 92L, windowSource(92, 102, 12, 0));
        retained.values().forEach(state -> index.add(state, retained));
        var expiry = index.new Expiry();
        AtomicBoolean replaced = new AtomicBoolean();
        expiry.inspectLabels(id -> true, tableId -> {
            if (replaced.compareAndSet(false, true)) {
                // Replay can replace both registrations while the catalog is sampled.
                // Neither new registration was present when the old frontier was read.
                retained.forEach((id, state) -> {
                    index.remove(id);
                    index.add(state, retained);
                });
            }
            return partition -> Long.MAX_VALUE;
        });
        Assertions.assertTrue(replaced.get());
        Assertions.assertFalse(expiry.allows(91) || expiry.allows(92), "replayed source borrowed an old frontier");
        var retry = index.new Expiry();
        retry.inspectLabels(id -> true, tableId -> partition -> 12L);
        Assertions.assertTrue(retry.allowsAll());
    }

    private TPublishVersionRequest publishWire(PublishVersionTask task) throws Exception {
        byte[] bytes = new TSerializer(new TCompactProtocol.Factory()).serialize(task.toThrift());
        TPublishVersionRequest decoded = new TPublishVersionRequest();
        new TDeserializer(new TCompactProtocol.Factory()).deserialize(decoded, bytes);
        return decoded;
    }

    private TPublishVersionRequest dispatch(TransactionState state, List<TPartitionVersionInfo> versions)
            throws Exception {
        // Invoke real fan-out without constructing daemon executors or dispatching to a backend.
        AgentBatchTask batch = new AgentBatchTask();
        try (var queue = Mockito.mockStatic(AgentTaskQueue.class)) {
            Deencapsulation.invoke(PublishVersionDaemon.class, "addPublishVersionTask", Set.of(13L, 23L),
                    state.getTransactionId(), state, versions, Map.of(13L, Set.of(12L)), 1L, batch);
            queue.verify(() -> AgentTaskQueue.addTask(Mockito.any(PublishVersionTask.class)), Mockito.times(2));
        }
        Assertions.assertEquals(2, batch.getTaskNum());
        TPublishVersionRequest first = publishWire(state.getPublishVersionTasks().get(13L).get(0));
        TPublishVersionRequest second = publishWire(state.getPublishVersionTasks().get(23L).get(0));
        Assertions.assertEquals(Set.of(12L), first.getBaseTabletIds());
        Assertions.assertTrue(second.getBaseTabletIds().isEmpty());
        Assertions.assertEquals(state.getTransactionId(), first.getTransactionId());
        Assertions.assertEquals(versions, first.getPartitionVersionInfos());
        Assertions.assertEquals(0, first.getChangelogColumnMappingsSize());
        Assertions.assertEquals(first.getStagedPublish(), second.getStagedPublish());
        return first;
    }

    private TPublishVersionRequest reportWire(TransactionState state, TabletMeta tablet, long backend)
            throws Exception {
        long txnId = state.getTransactionId();
        Map<Long, Map<Long, PublishVersionTask.RepublishInfo>> reports = new HashMap<>();
        Deencapsulation.invoke(new LocalTabletInvertedIndex(), "publishPartition", state, txnId, tablet,
                tablet.getPartitionId(), reports);
        PublishVersionTask.RepublishInfo report = reports.get(state.getDbId()).get(txnId);
        return publishWire(report.createTask(backend, txnId, state.getDbId(), 0));
    }

    @Test
    void visibleReplayRepublishesOnlyReportedOriginalVersions() throws Exception {
        ChangelogSwitchInfo prepared = windowJob();
        TransactionState replay = Mockito.spy(windowSource(73, 711, 11, 12));
        TStagedChangelogWrite original = replay.getPublishedChangelogSource(prepared).getProbe().toThrift();
        Mockito.when(table.getChangelogSwitchIntent()).thenReturn(prepared.cancelled());
        LocalTabletInvertedIndex index = new LocalTabletInvertedIndex();
        TabletMeta tablet = new TabletMeta(1, 2, 8, 3, 0, TStorageMedium.HDD, false);
        Map<Long, Map<Long, PublishVersionTask.RepublishInfo>> reports = new HashMap<>();
        Deencapsulation.invoke(index, "publishPartition", replay, 73L, tablet, 8L, reports);
        Deencapsulation.invoke(index, "publishPartition", replay, 73L, tablet, 8L, reports);
        PublishVersionTask.RepublishInfo report = reports.get(1L).get(73L);
        PublishVersionTask single = report.createTask(23, 73, 1, 0);
        TabletMeta other = new TabletMeta(1, 2, 5, 3, 0, TStorageMedium.HDD, false);
        Deencapsulation.invoke(index, "publishPartition", replay, 73L, other, 5L, reports);
        Mockito.verify(replay).getStagedChangelogPublish(73L);
        TPublishVersionRequest request = publishWire(single);
        Assertions.assertEquals(1, request.getPartitionVersionInfosSize());
        Assertions.assertEquals(8, request.getPartitionVersionInfos().get(0).getPartitionId());
        Assertions.assertEquals(12, request.getPartitionVersionInfos().get(0).getVersion());
        Assertions.assertEquals(-1, request.getPartitionVersionInfos().get(0).getCommitTso());
        Assertions.assertEquals(0, request.getChangelogColumnMappingsSize());
        Assertions.assertTrue(request.isSetStagedPublish());
        Assertions.assertEquals(original, request.getStagedPublish().getPlan());
        Assertions.assertEquals(711, request.getStagedPublish().getEventTso());
        Assertions.assertEquals(Map.of(8L, 12L), request.getStagedPublish().getVersions());
        var mutable = single.toThrift().getStagedPublish();
        mutable.getVersions().clear();
        mutable.getPlan().setWriteTxnId(-1);
        Assertions.assertEquals(request, publishWire(single));
        Assertions.assertEquals(Map.of(5L, 11L, 8L, 12L),
                publishWire(report.createTask(23, 73, 1, 0)).getStagedPublish().getVersions());
        Assertions.assertFalse(publishWire(report.createTask(23, 74, 1, 0)).isSetStagedPublish());
        Assertions.assertFalse(publishWire(report.createTask(23, 73, 9, 0)).isSetStagedPublish());
    }

    @Test
    void frozenWindowPagesByVersionAcrossReplayAndDoesNotConsumeLaterWrites() throws Exception {
        ChangelogSwitchInfo prepared = windowJob();
        DatabaseTransactionMgr manager = new DatabaseTransactionMgr(1, Mockito.mock(Env.class), null);
        ChangelogSourceWindow start = ChangelogSourceWindow.freeze(prepared, prepared.getPartitionVersions(),
                Map.of(5L, 139L, 8L, 12L), 101);
        TransactionState joint = Mockito.spy(windowSource(7, 229, 139, 11));
        manager.unprotectUpdateInMemoryState(joint, true);
        manager.unprotectUpdateInMemoryState(windowSource(5, 230, 0, 12), true);
        List<Long> expected = new ArrayList<>();
        for (int n = 1; n <= 128; n++) {
            expected.add(1000L - n);
            manager.unprotectUpdateInMemoryState(windowSource(1000L - n, 100 + n, 10 + n, 0), true);
        }
        ChangelogSourceWindow.Batch first = manager.readChangelogWindow(prepared, start);
        Assertions.assertEquals(expected, new ArrayList<>(first.getOrdered().keySet()));
        Assertions.assertEquals(Map.of(5L, 138L, 8L, 10L), first.getNext().getAfter());
        Assertions.assertFalse(first.getNext().isComplete());
        Mockito.verify(joint, Mockito.never()).getPublishedChangelogSource(prepared);
        manager.unprotectUpdateInMemoryState(windowSource(4, 231, 140, 0), true);
        ChangelogSourceWindow.Batch second = manager.readChangelogWindow(prepared, first.getNext());
        Assertions.assertEquals(List.of(7L, 5L), new ArrayList<>(second.getOrdered().keySet()));
        Assertions.assertEquals(Map.of(5L, 139L, 8L, 11L), second.getOrdered().get(7L).getVersions());
        Assertions.assertTrue(second.getNext().isComplete());
        Map<Long, Long> advanced = Map.of(5L, 140L, 8L, 12L);
        Assertions.assertThrows(AnalysisException.class, () -> first.getNext().extend(advanced));
        Assertions.assertEquals(List.of(4L), new ArrayList<>(manager.readChangelogWindow(prepared,
                second.getNext().extend(advanced)).getOrdered().keySet()));
        Assertions.assertEquals(expected, new ArrayList<>(manager.readChangelogWindow(prepared, start)
                .getOrdered().keySet()));
        manager.cleanLabel("load_7", true);
        Assertions.assertThrows(AnalysisException.class, () -> manager.readChangelogWindow(prepared, first.getNext()));
        // A replacement at the last delivered TSO is still invalid across a page boundary.
        manager.unprotectUpdateInMemoryState(windowSource(8, 228, 139, 11), true);
        Assertions.assertThrows(AnalysisException.class, () -> manager.readChangelogWindow(prepared, first.getNext()));
    }

    @Test
    void frozenWindowCannotSkipAHoleOrSplitATransaction() throws Exception {
        ChangelogSwitchInfo prepared = windowJob();
        DatabaseTransactionMgr manager = new DatabaseTransactionMgr(1, Mockito.mock(Env.class), null);
        ChangelogSourceWindow window = ChangelogSourceWindow.freeze(prepared, prepared.getPartitionVersions(),
                Map.of(5L, 12L, 8L, 11L), 100);
        manager.unprotectUpdateInMemoryState(windowSource(72, 102, 12, 11), true);
        Assertions.assertThrows(AnalysisException.class, () -> manager.readChangelogWindow(prepared, window));
        manager.unprotectUpdateInMemoryState(windowSource(71, 101, 11, 0), true);
        Assertions.assertEquals(List.of(71L, 72L),
                new ArrayList<>(manager.readChangelogWindow(prepared, window).getOrdered().keySet()));
        ChangelogSourceWindow split = ChangelogSourceWindow.freeze(prepared, prepared.getPartitionVersions(),
                Map.of(5L, 12L, 8L, 10L), 100);
        Assertions.assertThrows(AnalysisException.class, () -> manager.readChangelogWindow(prepared, split));
        Assertions.assertThrows(AnalysisException.class,
                () -> manager.readChangelogWindow(prepared.cancelled(), window));
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogSourceWindow.freeze(prepared,
                prepared.getPartitionVersions(), Map.of(5L, 12L), 100));
        manager.replayBatchRemoveTransaction(List.of(72L));
        Assertions.assertThrows(AnalysisException.class, () -> manager.readChangelogWindow(prepared, window));
    }

    @Test
    void frozenWindowRejectsPartialManifestAndAmbiguousOrder() throws Exception {
        ChangelogSwitchInfo prepared = windowJob();
        DatabaseTransactionMgr manager = new DatabaseTransactionMgr(1, Mockito.mock(Env.class), null);
        ChangelogSourceWindow window = ChangelogSourceWindow.freeze(prepared, prepared.getPartitionVersions(),
                Map.of(5L, 11L, 8L, 11L), 100);
        TransactionState partial = windowSource(61, 101, 11, 0);
        partial.getTableCommitInfo(2).addPartitionCommitInfo(new PartitionCommitInfo(8, "", 11, 1, false));
        manager.unprotectUpdateInMemoryState(partial, true);
        Assertions.assertThrows(AnalysisException.class, () -> manager.readChangelogWindow(prepared, window));
        manager.cleanLabel("", true);
        manager.unprotectUpdateInMemoryState(windowSource(63, 101, 11, 0), true);
        manager.unprotectUpdateInMemoryState(windowSource(64, 101, 0, 11), true);
        Assertions.assertThrows(AnalysisException.class, () -> manager.readChangelogWindow(prepared, window));
        manager.cleanLabel("load_64", true);
        manager.unprotectUpdateInMemoryState(windowSource(65, 100, 0, 11), true);
        Assertions.assertEquals(List.of(65L, 63L),
                new ArrayList<>(manager.readChangelogWindow(prepared, window).getOrdered().keySet()));
    }

    @Test
    void frozenWindowDropsRevokedKeysAndRechecksRetentionBeforeReturning() throws Exception {
        ChangelogSwitchInfo prepared = windowJob();
        DatabaseTransactionMgr manager = new DatabaseTransactionMgr(1, Mockito.mock(Env.class), null);
        ChangelogSourceWindow window = ChangelogSourceWindow.freeze(prepared, Map.of(5L, 20L, 8L, 10L),
                Map.of(5L, 22L, 8L, 10L), 100);
        TransactionState first = windowSource(81, 101, 21, 0);
        TransactionState last = Mockito.spy(windowSource(82, 102, 22, 0));
        manager.unprotectUpdateInMemoryState(first, true);
        manager.unprotectUpdateInMemoryState(last, true);
        first.registerWriteSchema(81, plan(81));
        Assertions.assertThrows(AnalysisException.class, () -> manager.readChangelogWindow(prepared, window));
        manager.cleanLabel("load_81", true);
        manager.unprotectUpdateInMemoryState(windowSource(83, 101, 21, 0), true);
        Assertions.assertEquals(List.of(83L, 82L),
                new ArrayList<>(manager.readChangelogWindow(prepared, window).getOrdered().keySet()));
        Mockito.doAnswer(call -> {
            manager.cleanLabel("load_83", true);
            return call.callRealMethod();
        }).when(last).getPublishedChangelogSource(prepared);
        AnalysisException expired = Assertions.assertThrows(AnalysisException.class,
                () -> manager.readChangelogWindow(prepared, window));
        Assertions.assertTrue(expired.getMessage().contains("expired during lookup"));
        Assertions.assertEquals(20L, window.getAfter().get(5L).longValue());
    }

    @Test
    void frozenWindowMissingCommitInfoCannotInterruptImageLoading() throws Exception {
        ChangelogSwitchInfo prepared = windowJob();
        DatabaseTransactionMgr manager = new DatabaseTransactionMgr(1, Mockito.mock(Env.class), null);
        ChangelogSourceWindow window = ChangelogSourceWindow.freeze(prepared, prepared.getPartitionVersions(),
                Map.of(5L, 11L, 8L, 10L), 100);
        var json = GsonUtils.GSON.toJsonTree(windowSource(91, 101, 11, 0)).getAsJsonObject();
        json.add("idToTableCommitInfos", null);
        TransactionState missing = GsonUtils.GSON.fromJson(json, TransactionState.class);
        Assertions.assertNull(missing.getIdToTableCommitInfos());
        manager.unprotectUpsertTransactionState(missing, true);
        TransactionState empty = Mockito.spy(txn(92, LoadJobSourceType.BACKEND_STREAMING, 2L));
        empty.setTransactionStatus(TransactionStatus.VISIBLE);
        manager.unprotectUpsertTransactionState(empty, true);
        Mockito.verify(empty, Mockito.never()).getIdToTableCommitInfos();
        Assertions.assertSame(missing, manager.getTransactionState(91L));
        Assertions.assertEquals(TransactionStatus.VISIBLE, manager.getLabelState("load_92"));
        Assertions.assertEquals(2, manager.getTransactionNum());
        Assertions.assertTrue(manager.inspectChangelogCommits(prepared).getPublished().isEmpty());
        Assertions.assertThrows(AnalysisException.class, () -> manager.readChangelogWindow(prepared, window));
        manager.replayBatchRemoveTransaction(new BatchRemoveTransactionsOperationV2(1, 92, -1));
        Assertions.assertEquals(0, manager.getTransactionNum());
    }

    @Test
    void frozenWindowRepeatedImageRetainsOnlyLatestManifestAndExpiresOnce() throws Exception {
        ChangelogSwitchInfo prepared = windowJob();
        Env env = Mockito.mock(Env.class);
        EditLog log = Mockito.mock(EditLog.class);
        Mockito.when(env.getEditLog()).thenReturn(log);
        DatabaseTransactionMgr manager = new DatabaseTransactionMgr(1, env, null);
        ChangelogSourceWindow window = ChangelogSourceWindow.freeze(prepared, prepared.getPartitionVersions(),
                Map.of(5L, 11L, 8L, 10L), 100);
        TransactionState first = windowSource(93, 101, 11, 0);
        first.setFinishTime(Long.MAX_VALUE);
        manager.unprotectUpsertTransactionState(first, true);
        manager.unprotectUpsertTransactionState(first, true);
        Assertions.assertEquals(1, manager.getTransactionNum());
        Assertions.assertTrue(manager.readChangelogWindow(prepared, window).getNext().isComplete());
        TransactionState replacement = windowSource(93, 101, 11, 0);
        replacement.setFinishTime(1L);
        replacement.registerWriteSchema(93, plan(93));
        manager.unprotectUpsertTransactionState(replacement, true);
        Assertions.assertThrows(AnalysisException.class, () -> manager.readChangelogWindow(prepared, window));
        ByteArrayOutputStream image = new ByteArrayOutputStream();
        manager.unprotectWriteAllTransactionStates(new DataOutputStream(image));
        try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(image.toByteArray()))) {
            TransactionState saved = TransactionState.read(input);
            Assertions.assertEquals(93, saved.getTransactionId());
            Assertions.assertNull(saved.getPublishedChangelogSource(prepared));
            Assertions.assertEquals(-1, input.read());
        }
        // Expiry must consult the replacement finish time, without changing retention settings.
        manager.removeUselessTxns(Long.MAX_VALUE - 1);
        Assertions.assertEquals(0, manager.getTransactionNum());
        Assertions.assertNull(manager.getTransactionState(93L));
        manager.unprotectUpsertTransactionState(windowSource(93, 102, 11, 0), true);
        Assertions.assertEquals(102L, manager.readChangelogWindow(prepared, window)
                .getOrdered().get(93L).getEventTso());
        Assertions.assertEquals(Map.of(5L, 11L, 8L, 10L), window.getUpper());
    }

    @Test
    void frozenWindowLateCleanupCannotRemoveIdenticalReplayedKeys() throws Exception {
        ChangelogSwitchInfo prepared = windowJob();
        ChangelogSourceWindow window = ChangelogSourceWindow.freeze(prepared, prepared.getPartitionVersions(),
                Map.of(5L, 11L, 8L, 10L), 100);
        ChangelogSourceWindow.Index index = new ChangelogSourceWindow.Index();
        TransactionState old = windowSource(98, 101, 11, 0);
        TransactionState replay = windowSource(98, 102, 11, 0);
        // Expire and restore the same keys between reverse registration and the
        // original installer's final retention check. No thread scheduling dependency.
        Map<Long, TransactionState> retained = new HashMap<>() {
            private int reads;

            @Override
            public TransactionState get(Object key) {
                if (++reads == 2) {
                    remove(98L);
                    index.remove(98L);
                    put(98L, replay);
                    index.add(replay, this);
                }
                return super.get(key);
            }
        };
        retained.put(98L, old);
        index.add(old, retained);
        Assertions.assertTrue(retained.containsValue(replay));
        Assertions.assertEquals(102L, window.read(prepared, index, retained).getOrdered().get(98L).getEventTso());
    }

    @Test
    void frozenWindowFailedSecondLegCannotPoisonRebuiltKeys() throws Exception {
        ChangelogSwitchInfo prepared = windowJob();
        DatabaseTransactionMgr manager = new DatabaseTransactionMgr(1, Mockito.mock(Env.class), null);
        ChangelogSourceWindow window = ChangelogSourceWindow.freeze(prepared, prepared.getPartitionVersions(),
                Map.of(5L, 11L, 8L, 11L), 100);
        TransactionState broken = windowSource(94, 101, 11, 11);
        TableCommitInfo info = Mockito.spy(broken.getTableCommitInfo(2));
        Map<Long, PartitionCommitInfo> legs = new LinkedHashMap<>();
        legs.put(5L, info.getPartitionCommitInfo(5));
        PartitionCommitInfo failed = Mockito.spy(info.getPartitionCommitInfo(8));
        Mockito.doThrow(new IllegalStateException("unreadable version")).when(failed).getVersion();
        legs.put(8L, failed);
        Mockito.doReturn(legs).when(info).getIdToPartitionCommitInfo();
        broken.putIdToTableCommitInfo(2, info);
        manager.unprotectUpsertTransactionState(broken, true);
        Mockito.verify(failed).getVersion();
        Assertions.assertEquals(TransactionStatus.VISIBLE, manager.getLabelState("load_94"));
        Assertions.assertThrows(AnalysisException.class, () -> manager.readChangelogWindow(prepared, window));
        manager.cleanLabel("load_94", true);
        manager.unprotectUpsertTransactionState(windowSource(95, 102, 11, 11), true);
        Assertions.assertTrue(manager.readChangelogWindow(prepared, window).getNext().isComplete());
    }

    @Test
    void frozenWindowRejectsInPlaceReportRevocationDuringLookup() throws Exception {
        ChangelogSwitchInfo prepared = windowJob();
        DatabaseTransactionMgr manager = new DatabaseTransactionMgr(1, Mockito.mock(Env.class), null);
        ChangelogSourceWindow window = ChangelogSourceWindow.freeze(prepared, prepared.getPartitionVersions(),
                Map.of(5L, 12L, 8L, 10L), 100);
        TransactionState first = windowSource(96, 101, 11, 0);
        TransactionState last = Mockito.spy(windowSource(97, 102, 12, 0));
        manager.unprotectUpsertTransactionState(first, true);
        manager.unprotectUpsertTransactionState(last, true);
        Mockito.doAnswer(call -> {
            first.registerWriteSchema(96, plan(96));
            return call.callRealMethod();
        }).when(last).getPublishedChangelogSource(prepared);
        Assertions.assertThrows(AnalysisException.class, () -> manager.readChangelogWindow(prepared, window));
        Assertions.assertSame(first, manager.getTransactionState(96L));
        Assertions.assertEquals(prepared.getPartitionVersions(), window.getAfter());
    }

    @Test
    void frozenWindowIndexFailureCannotAbortBasePublication() throws Exception {
        try (FakeEditLog log = new FakeEditLog(); FakeEnv fake = new FakeEnv();
                FakeTransactionIDGenerator ids = new FakeTransactionIDGenerator()) {
            Env env = CatalogTestUtil.createTestCatalog();
            GlobalTransactionMgr global = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
            global.setEditLog(env.getEditLog());
            Database db = env.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable dup = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
            Partition part = dup.getPartition(CatalogTestUtil.testPartitionId2);
            long before = part.getVisibleVersion();
            long be = CatalogTestUtil.testBackendId1;
            long tablet = CatalogTestUtil.testTabletId2;
            part.getBaseIndex().getTablet(tablet).getReplicaByBackendId(be).setPathHash(14);
            ChangelogSwitchInfo intent = new ChangelogSwitchInfo(db.getId(), dup.getId(), 40, 0,
                    dup.getBaseSchemaVersion(), Map.of(part.getId(), before), dup.getChangelogConfig(),
                    new ChangelogConfig(true, 86400, false))
                    .withPlacement(new Placement(41, Map.of(part.getId(), "template"),
                            Map.of(CatalogTestUtil.testReplicaId4,
                                    new ReplicaPair(part.getId(), tablet, be, 14, 42, 43)),
                            dup.getBaseIndexId(), mappedJob().getPlacement().getMapping()));
            ChangelogSwitchInfo prepared = intent.prepared();
            dup.writeLock();
            try {
                Assertions.assertTrue((boolean) Deencapsulation.invoke(dup, "applyChangelogSwitchIntent", intent));
                Assertions.assertTrue((boolean) Deencapsulation.invoke(dup, "applyChangelogSwitchIntent", prepared));
            } finally {
                dup.writeUnlock();
            }
            TSOService clock = Mockito.mock(TSOService.class);
            Deencapsulation.setField(env, "tsoService", clock);
            Mockito.when(clock.tryAllocateStagedCommitTso(env)).thenReturn(701L);
            TransactionState.TxnCoordinator coordinator = new TransactionState.TxnCoordinator(
                    TransactionState.TxnSourceType.FE, 0, "localhost", 1);
            long id = global.beginTransaction(db.getId(), List.of(dup.getId()), "window_failure", coordinator,
                    LoadJobSourceType.BACKEND_STREAMING, 600);
            TOlapTableSchemaParam wire = new TOlapTableSchemaParam().setDbId(db.getId())
                    .setTableId(dup.getId()).setVersion(dup.getBaseSchemaVersion());
            TxnWriteSchemaSnapshot snapshot;
            dup.readLock();
            try {
                snapshot = TxnWriteSchemaSnapshot.captureForSink(db.getId(), id, dup, false)
                        .attachStagedWrite(wire, id, dup);
            } finally {
                dup.readUnlock();
            }
            global.registerWriteSchema(db.getId(), id, snapshot);
            global.commitTransaction(db, List.of(dup), id, List.of(new TabletCommitInfo(tablet, be)), 1000, null);
            TransactionState state = log.getTransaction(id);
            Assertions.assertEquals(TransactionStatus.COMMITTED, state.getTransactionStatus());
            Assertions.assertTrue(state.hasStagedSource(dup.getId()));
            TableCommitInfo info = Mockito.spy(state.getTableCommitInfo(dup.getId()));
            Mockito.doThrow(new IllegalStateException("staged time unavailable")).when(info).getStagedCommitTso();
            state.putIdToTableCommitInfo(dup.getId(), info);
            PublishVersionTask task = new PublishVersionTask(be, id, db.getId(), null, System.currentTimeMillis());
            task.setFinished(true);
            task.setSuccTablets(Map.of(tablet, before + 1));
            state.addPublishVersionTask(be, task);
            Map<Long, Long> visible = new HashMap<>();
            global.finishTransaction(db.getId(), id, visible, new HashMap<>());
            Mockito.verify(info).getStagedCommitTso();
            Assertions.assertEquals(TransactionStatus.VISIBLE, global.getTransactionState(db.getId(), id)
                    .getTransactionStatus());
            Assertions.assertEquals(before + 1, part.getVisibleVersion());
            Assertions.assertEquals(before + 1, visible.get(part.getId()).longValue());
            Assertions.assertEquals(-1L, state.getCommitTSO());
            ChangelogSourceWindow window = ChangelogSourceWindow.freeze(prepared,
                    prepared.getPartitionVersions(), Map.of(part.getId(), before + 1), 700);
            Assertions.assertThrows(AnalysisException.class, () -> global.readChangelogWindow(prepared, window));
        }
    }

    @Test
    void onlyAttachedAndConfirmedBaseReplicasSurviveCommitAndReplay() throws Exception {
        try (FakeEditLog log = new FakeEditLog(); FakeEnv fake = new FakeEnv();
                FakeTransactionIDGenerator ids = new FakeTransactionIDGenerator()) {
            Env env = CatalogTestUtil.createTestCatalog();
            GlobalTransactionMgr global = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
            global.setEditLog(env.getEditLog());
            Database db = env.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable dup = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
            Partition partition = dup.getPartition(CatalogTestUtil.testPartitionId2);
            long backend = CatalogTestUtil.testBackendId1;
            long tablet = CatalogTestUtil.testTabletId2;
            long replica = CatalogTestUtil.testReplicaId4;
            partition.getBaseIndex().getTablet(tablet).getReplicaByBackendId(backend).setPathHash(14);
            ReplicaPair pair = new ReplicaPair(partition.getId(), tablet, backend, 14, 42, 43);
            ChangelogSwitchInfo intent = new ChangelogSwitchInfo(db.getId(), dup.getId(), 40, 0,
                    dup.getBaseSchemaVersion(), Map.of(partition.getId(), partition.getVisibleVersion()),
                    dup.getChangelogConfig(), new ChangelogConfig(true, 86400, false))
                    .withPlacement(new Placement(41, Map.of(partition.getId(), "template"),
                            Map.of(replica, pair, 111L, new ReplicaPair(partition.getId(), tablet, 112, 15, 42, 44)),
                            dup.getBaseIndexId(), mappedJob().getPlacement().getMapping()));
            ChangelogSwitchInfo prepared = intent.prepared();
            dup.writeLock();
            try {
                Assertions.assertTrue((boolean) Deencapsulation.invoke(dup, "applyChangelogSwitchIntent", intent));
                Assertions.assertTrue((boolean) Deencapsulation.invoke(dup, "applyChangelogSwitchIntent", prepared));
            } finally {
                dup.writeUnlock();
            }
            TransactionState.TxnCoordinator coordinator = new TransactionState.TxnCoordinator(
                    TransactionState.TxnSourceType.FE, 0, "localhost", 1);
            TSOService clock = Mockito.mock(TSOService.class);
            Deencapsulation.setField(env, "tsoService", clock);
            Mockito.when(clock.tryAllocateStagedCommitTso(env)).thenReturn(701L, 702L, -1L)
                    .thenThrow(new IllegalStateException("clock unavailable"));
            for (String mode : List.of("normal", "two_phase", "busy", "failed", "observed", "wrong_disk", "mixed")) {
                long id = global.beginTransaction(db.getId(), List.of(dup.getId()), mode, coordinator,
                        LoadJobSourceType.BACKEND_STREAMING, 600);
                OlapTableSink sink = new OlapTableSink(dup, new TupleDescriptor(new TupleId(1)), List.of());
                sink.init(new TUniqueId(1, id), id, db.getId(), 60, 1, false, false, 60);
                TxnWriteSchemaSnapshot seen = captureLocked(db, dup, id);
                TOlapTableSchemaParam wire;
                dup.readLock();
                try {
                    wire = Deencapsulation.invoke(sink, "createSchema", db.getId(), dup);
                } finally {
                    dup.readUnlock();
                }
                TxnWriteSchemaSnapshot attached = Deencapsulation.getField(sink, "writeSchemaSnapshot");
                Assertions.assertTrue(wire.isSetStagedChangelogWrite());
                global.registerWriteSchema(db.getId(), id, mode.equals("observed") ? seen : attached);
                if (mode.equals("mixed")) {
                    global.registerWriteSchema(db.getId(), id, seen);
                }
                partition.getBaseIndex().getTablet(tablet).getReplicaByBackendId(backend)
                        .setPathHash(mode.equals("wrong_disk") ? 15 : 14);
                Assertions.assertFalse(global.inspectChangelogCommits(prepared).getProbes().containsKey(id));
                // A reported backend in the placement but absent from the tablet cannot become a target.
                List<TabletCommitInfo> info = List.of(new TabletCommitInfo(tablet, backend),
                        new TabletCommitInfo(tablet, 112));
                if (mode.equals("two_phase")) {
                    global.preCommitTransaction2PC(db, List.of(dup), id, info, 1000, null);
                    Assertions.assertEquals(Map.of(replica, pair),
                            global.inspectChangelogCommits(prepared).getProbes().get(id).getTargets());
                    global.commitTransaction2PC(db, List.of(dup), id, 1000);
                } else {
                    global.commitTransaction(db, List.of(dup), id, info, 1000, null);
                }
                TransactionState committed = log.getTransaction(id);
                Assertions.assertEquals(TransactionStatus.COMMITTED, committed.getTransactionStatus());
                String json = GsonUtils.GSON.toJson(committed);
                TransactionState replay = GsonUtils.GSON.fromJson(json, TransactionState.class);
                TableCommitInfo replayedTable = replay.getTableCommitInfo(dup.getId());
                TPublishVersionRequest request = dispatch(replay, replayedTable.generateTPartitionVersionInfos());
                Assertions.assertEquals(-1, request.getPartitionVersionInfos().get(0).getCommitTso(), mode);
                if (mode.equals("normal") || mode.equals("two_phase")) {
                    Assertions.assertTrue(request.isSetStagedPublish(), mode);
                    Assertions.assertEquals(wire.getStagedChangelogWrite(), request.getStagedPublish().getPlan());
                    Assertions.assertEquals(mode.equals("normal") ? 701L : 702L,
                            request.getStagedPublish().getEventTso());
                    long originalVersion = replayedTable.getPartitionCommitInfo(partition.getId()).getVersion();
                    Assertions.assertTrue(originalVersion > partition.getVisibleVersion(), mode);
                    Assertions.assertEquals(Map.of(partition.getId(), originalVersion),
                            request.getStagedPublish().getVersions());
                } else {
                    Assertions.assertFalse(request.isSetStagedPublish(), mode);
                }
                ChangelogWritePlan.CommitCheck check = global.inspectChangelogCommits(prepared);
                Assertions.assertTrue(check.getPendingWrites().containsKey(id));
                Assertions.assertTrue(check.getPublished().isEmpty());
                TransactionState visible = GsonUtils.GSON.fromJson(json, TransactionState.class);
                visible.setTransactionStatus(TransactionStatus.VISIBLE);
                TabletMeta reported = new TabletMeta(db.getId(), dup.getId(), partition.getId(), dup.getBaseIndexId(),
                        0, TStorageMedium.HDD, false);
                TPublishVersionRequest resent = reportWire(visible, reported, backend);
                Assertions.assertEquals(request.getPartitionVersionInfos(), resent.getPartitionVersionInfos(), mode);
                Assertions.assertEquals(request.getStagedPublish(), resent.getStagedPublish(), mode);
                Assertions.assertEquals(0, resent.getChangelogColumnMappingsSize(), mode);
                DatabaseTransactionMgr restored = new DatabaseTransactionMgr(db.getId(), env, null);
                restored.unprotectUpdateInMemoryState(visible, true);
                ChangelogWritePlan.CommitCheck after = restored.inspectChangelogCommits(prepared);
                Assertions.assertTrue(after.getPendingWrites().isEmpty());
                if (List.of("normal", "two_phase", "busy", "failed").contains(mode)) {
                    ChangelogWritePlan.Published history = after.getPublished().get(id);
                    Assertions.assertNotNull(history, mode);
                    Assertions.assertTrue(history.isBaseOnly());
                    long assigned = mode.equals("normal") ? 701L : mode.equals("two_phase") ? 702L : -1L;
                    Assertions.assertEquals(assigned, history.getEventTso(), mode);
                    Assertions.assertEquals(-1L, history.getCommitTso());
                    Assertions.assertEquals(-1L, committed.getCommitTSO());
                    Assertions.assertEquals(-1L, committed.getTableCommitInfo(dup.getId())
                            .generateTPartitionVersionInfos().get(0).getCommitTso());
                    TransactionState old = GsonUtils.GSON.fromJson(json.replace("stagedCommitTso", "unknownTime"),
                            TransactionState.class);
                    Assertions.assertFalse(dispatch(old, old.getTableCommitInfo(dup.getId())
                            .generateTPartitionVersionInfos()).isSetStagedPublish());
                    old.setTransactionStatus(TransactionStatus.VISIBLE);
                    Assertions.assertFalse(reportWire(old, reported, backend).isSetStagedPublish());
                    Assertions.assertEquals(-1L, old.getPublishedChangelogSource(prepared).getEventTso());
                    TransactionState incomplete = GsonUtils.GSON.fromJson(json, TransactionState.class);
                    incomplete.setTransactionStatus(TransactionStatus.VISIBLE);
                    incomplete.getTableCommitInfo(dup.getId()).addPartitionCommitInfo(
                            new PartitionCommitInfo(999999, "", 1, 1, false, -1));
                    Assertions.assertNull(incomplete.getPublishedChangelogSource(prepared));
                    Assertions.assertEquals(Map.of(replica, pair), history.getProbe().getTargets());
                    TableCommitInfo tableCommit = visible.getTableCommitInfo(dup.getId());
                    PartitionCommitInfo part = tableCommit.getPartitionCommitInfo(partition.getId());
                    long version = part.getVersion();
                    Assertions.assertEquals(version, history.getVersion(partition.getId()));
                    Assertions.assertEquals(0, history.getVersion(-1));
                    Assertions.assertEquals(assigned, tableCommit.getStagedCommitTso());
                    tableCommit.markBaseOnly(0);
                    Assertions.assertEquals(-1L, tableCommit.getStagedCommitTso());
                    Assertions.assertNull(visible.getPublishedChangelogSource(prepared));
                    part.setTso(900);
                    tableCommit.setCommitTSO(900);
                    Assertions.assertNull(visible.getPublishedChangelogSource(prepared));
                    visible.setCommitTSO(900);
                    ChangelogWritePlan.Published timestamped = visible.getPublishedChangelogSource(prepared);
                    Assertions.assertNotNull(timestamped);
                    Assertions.assertFalse(timestamped.isBaseOnly());
                    Assertions.assertEquals(900, timestamped.getCommitTso());
                    part.setVersion(prepared.getPartitionVersions().get(partition.getId()));
                    Assertions.assertNull(visible.getPublishedChangelogSource(prepared));
                    Assertions.assertEquals(version, history.getVersion(partition.getId()));
                    part.setVersion(version);
                    part.setTso(901);
                    Assertions.assertNull(visible.getPublishedChangelogSource(prepared));
                    part.setTso(900);
                    visible.setErrorReplicas(java.util.Set.of(replica));
                    Assertions.assertNull(visible.getPublishedChangelogSource(prepared));
                    Assertions.assertNull(visible.getPublishedChangelogSource(prepared.cancelled()));
                } else {
                    Assertions.assertTrue(after.getPublished().isEmpty());
                }
                if (List.of("normal", "two_phase", "busy", "failed").contains(mode)) {
                    Assertions.assertEquals(Status.BE_UNVERIFIED, check.getPendingWrites().get(id));
                    ChangelogWritePlan.Probe probe = check.getProbes().get(id);
                    Assertions.assertNotNull(probe, mode);
                    Assertions.assertEquals(Map.of(replica, pair), probe.getTargets());
                    Assertions.assertThrows(UnsupportedOperationException.class, () -> probe.getTargets().clear());
                    probe.toThrift().setWriteTxnId(-1);
                    Assertions.assertEquals(wire.getStagedChangelogWrite(), probe.toThrift());
                    Assertions.assertEquals(probe.getTargets(), replay.getChangelogProbe(prepared).getTargets());
                    Assertions.assertNull(replay.getChangelogProbe(intent));
                    Assertions.assertNull(replay.getChangelogProbe(prepared.cancelled()));
                    Assertions.assertNull(GsonUtils.GSON.fromJson(json.replace("stagedReports", "unknownField"),
                            TransactionState.class).getChangelogProbe(prepared));
                    replay.registerWriteSchema(id, seen);
                    Assertions.assertNull(replay.getChangelogProbe(prepared));
                } else {
                    Assertions.assertNull(check.getProbes().get(id), mode);
                    Assertions.assertNull(replay.getChangelogProbe(prepared), mode);
                }
                Assertions.assertFalse(dup.hasChangelog());
            }
            Mockito.verify(clock, Mockito.times(4)).tryAllocateStagedCommitTso(env);
        }
    }

    @Test
    void frozenCutAwaitKeepsOnlyTheDurablePlanForWriters() throws Exception {
        try (FakeEditLog commits = new FakeEditLog(); FakeEnv fake = new FakeEnv();
                FakeTransactionIDGenerator ids = new FakeTransactionIDGenerator()) {
            Env env = CatalogTestUtil.createTestCatalog();
            GlobalTransactionMgr global = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
            EditLog log = env.getEditLog();
            global.setEditLog(log);
            Database db = env.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable dup = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
            Partition part = dup.getPartition(CatalogTestUtil.testPartitionId2);
            long tablet = CatalogTestUtil.testTabletId2;
            long backend = CatalogTestUtil.testBackendId1;
            long replica = CatalogTestUtil.testReplicaId4;
            part.getBaseIndex().getTablet(tablet).getReplicaByBackendId(backend).setPathHash(14);
            ReplicaPair pair = new ReplicaPair(part.getId(), tablet, backend, 14, 42, 43);
            long start = part.getCommittedVersion();
            ChangelogSwitchInfo intent = new ChangelogSwitchInfo(db.getId(), dup.getId(), 40, 0,
                    dup.getBaseSchemaVersion(), Map.of(part.getId(), start), dup.getChangelogConfig(),
                    new ChangelogConfig(true, 86400, false))
                    .withPlacement(new Placement(41, Map.of(part.getId(), "template"), Map.of(replica, pair),
                            dup.getBaseIndexId(), mappedJob().getPlacement().getMapping()));
            ChangelogSwitchInfo prepared = intent.prepared();
            env.replayChangelogSwitchIntent(intent);
            env.replayChangelogSwitchIntent(prepared);
            ChangelogSwitchInfo frozen = prepared.withFrozenCut(700, Map.of(part.getId(), start));
            TSOService clock = Mockito.mock(TSOService.class);
            Deencapsulation.setField(env, "tsoService", clock);
            Mockito.when(clock.tryAllocateStagedCommitTso(env)).thenReturn(701L, 702L);

            // Drive the real switch queue and EditLogItem.await with a test-controlled flush.
            // Transaction persistence stays on FakeEditLog. A stalled shared disk would also
            // delay the transactions' own journal confirmations.
            Deencapsulation.setField(env, "startupInitialized", true);
            Deencapsulation.setField(env, "isReady", new AtomicBoolean(true));
            Journal journal = Mockito.mock(Journal.class);
            Mockito.when(journal.write(Mockito.any(JournalBatch.class))).thenReturn(42L);
            LinkedBlockingQueue<EditLog.EditLogItem> queue = new LinkedBlockingQueue<>();
            Deencapsulation.setField(log, "logEditQueue", queue);
            Deencapsulation.setField(log, "flushThread", Thread.currentThread());
            Deencapsulation.setField(log, "journal", journal);
            Deencapsulation.setField(log, "lastEditLogRollTimeMs", System.currentTimeMillis());
            // Open the same journal session that will receive the frozen cut.
            Mockito.doCallRealMethod().when(log).open();
            log.open();
            Mockito.doCallRealMethod().when(log).prepareChangelogSwitchIntent(frozen);
            FutureTask<Void> record = new FutureTask<>(() -> {
                Assertions.assertTrue(env.recordChangelogCut(frozen, global.inspectChangelogCommits(prepared)));
                return null;
            });
            Thread owner = new Thread(record, "freeze-journal-waiter");
            owner.setDaemon(true);
            owner.start();
            try {
                Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> record.isDone()
                        || (queue.size() == 1 && owner.getState() == Thread.State.WAITING));
                if (record.isDone()) {
                    record.get();
                    Assertions.fail("Freeze returned before its journal acknowledgement");
                }
                Assertions.assertTrue(dup.tryWriteLock(1, TimeUnit.SECONDS));
                try {
                    ChangelogConfig config = dup.getChangelogConfig();
                    long version = config.getConfigVersion();
                    try {
                        config.setConfigVersion(version + 1);
                        Assertions.assertNull(ChangelogWritePlan.writeIntent(dup));
                    } finally {
                        config.setConfigVersion(version);
                    }
                } finally {
                    dup.writeUnlock();
                }
                TransactionState.TxnCoordinator coordinator = new TransactionState.TxnCoordinator(
                        TransactionState.TxnSourceType.FE, 0, "localhost", 1);
                for (boolean twoPhase : List.of(false, true)) {
                    long id = global.beginTransaction(db.getId(), List.of(dup.getId()), "freeze_" + twoPhase,
                            coordinator, LoadJobSourceType.BACKEND_STREAMING, 600);
                    OlapTableSink sink = new OlapTableSink(dup, new TupleDescriptor(new TupleId(1)), List.of());
                    sink.init(new TUniqueId(1, id), id, db.getId(), 60, 1, false, false, 60);
                    Assertions.assertTrue(dup.tryReadLock(1, TimeUnit.SECONDS));
                    try {
                        Assertions.assertTrue(dup.hasPendingChangelogIntent());
                        Assertions.assertNull(dup.getChangelogSwitchIntent());
                        Assertions.assertSame(prepared, ChangelogWritePlan.writeIntent(dup));
                        Assertions.assertNull(prepared.getFrozenCut());
                        Assertions.assertFalse(dup.hasChangelog());
                        TOlapTableSchemaParam wire = Deencapsulation.invoke(sink, "createSchema", db.getId(), dup);
                        Assertions.assertTrue(wire.isSetStagedChangelogWrite());
                        Assertions.assertEquals(prepared.getJobId(), wire.getStagedChangelogWrite().getJobId());
                    } finally {
                        dup.readUnlock();
                    }
                    TxnWriteSchemaSnapshot attached = Deencapsulation.getField(sink, "writeSchemaSnapshot");
                    global.registerWriteSchema(db.getId(), id, attached);
                    List<TabletCommitInfo> reports = List.of(new TabletCommitInfo(tablet, backend));
                    if (twoPhase) {
                        global.preCommitTransaction2PC(db, List.of(dup), id, reports, 1000, null);
                        global.commitTransaction2PC(db, List.of(dup), id, 1000);
                    } else {
                        global.commitTransaction(db, List.of(dup), id, reports, 1000, null);
                    }
                    TransactionState committed = commits.getTransaction(id);
                    Assertions.assertEquals(TransactionStatus.COMMITTED, committed.getTransactionStatus());
                    TransactionState replay = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(committed),
                            TransactionState.class);
                    TableCommitInfo info = replay.getTableCommitInfo(dup.getId());
                    Assertions.assertEquals(prepared.getJobId(), info.getBaseOnlyJob());
                    Assertions.assertEquals(-1L, info.getCommitTSO());
                    Assertions.assertEquals(twoPhase ? 702L : 701L, info.getStagedCommitTso());
                    Assertions.assertEquals(Map.of(replica, pair), replay.getChangelogProbe(frozen).getTargets());
                    Assertions.assertEquals(start + (twoPhase ? 2 : 1), part.getCommittedVersion());
                    Assertions.assertFalse(record.isDone());
                }
            } finally {
                // Never interrupt EditLogItem.await, which treats interruption as a fatal log error.
                Deencapsulation.invoke(log, "flushEditLog");
                record.get(10, TimeUnit.SECONDS);
            }
            Assertions.assertSame(frozen, dup.getChangelogSwitchIntent());
            Assertions.assertFalse(dup.hasPendingChangelogIntent());
            Assertions.assertFalse(dup.hasChangelog());
            Mockito.verify(journal).open();
            Mockito.verify(journal).write(Mockito.any(JournalBatch.class));
            dup.writeLock();
            try {
                ChangelogSwitchInfo cancel = frozen.cancelled();
                Deencapsulation.invoke(dup, "reserveChangelogIntent", cancel);
                try {
                    Assertions.assertNull(ChangelogWritePlan.writeIntent(dup));
                    Assertions.assertNull(dup.getChangelogSwitchIntent());
                } finally {
                    Deencapsulation.invoke(dup, "releaseChangelogIntent", cancel);
                }
            } finally {
                dup.writeUnlock();
            }
        }
    }

    @Test
    void delayedInspectionDoesNotHoldUpNewOrOldCommits() throws Exception {
        try (FakeEditLog log = new FakeEditLog(); FakeEnv fake = new FakeEnv();
                FakeTransactionIDGenerator ids = new FakeTransactionIDGenerator()) {
            Env env = CatalogTestUtil.createTestCatalog();
            GlobalTransactionMgr global = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
            global.setEditLog(env.getEditLog());
            Database db = env.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            DatabaseTransactionMgr manager = global.getDatabaseTransactionMgr(db.getId());
            OlapTable dup = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
            Partition partition = dup.getPartition(CatalogTestUtil.testPartitionId2);
            long next = partition.getNextVersion();
            ChangelogSwitchInfo intent = new ChangelogSwitchInfo(db.getId(), dup.getId(), 40, 0,
                    dup.getBaseSchemaVersion(), Map.of(partition.getId(), partition.getVisibleVersion()),
                    dup.getChangelogConfig(), new ChangelogConfig(true, 86400, false))
                    .withPlacement(new Placement(41, Map.of(partition.getId(), "template"),
                            Map.of(CatalogTestUtil.testReplicaId4, new ReplicaPair(partition.getId(),
                                    CatalogTestUtil.testTabletId2, CatalogTestUtil.testBackendId1, 14, 42, 43))));
            TransactionState.TxnCoordinator coordinator = new TransactionState.TxnCoordinator(
                    TransactionState.TxnSourceType.FE, 0, "localhost", 1);
            long old = global.beginTransaction(db.getId(), List.of(dup.getId()), "old_load", coordinator,
                    LoadJobSourceType.INSERT_STREAMING, 600);
            TxnWriteSchemaSnapshot oldPlan = captureLocked(db, dup, old);
            ChangelogSwitchInfo prepared = intent.prepared();
            dup.writeLock();
            try {
                Deencapsulation.invoke(dup, "reserveChangelogIntent", intent);
                Assertions.assertNull(dup.getChangelogSwitchIntent());
                Assertions.assertNull(TxnWriteSchemaSnapshot.captureForSink(db.getId(), old, dup, false)
                        .getChangelogWritePlan());
                Deencapsulation.invoke(dup, "releaseChangelogIntent", intent);
                Assertions.assertTrue((boolean) Deencapsulation.invoke(dup, "applyChangelogSwitchIntent", intent));
                Assertions.assertTrue((boolean) Deencapsulation.invoke(dup, "applyChangelogSwitchIntent", prepared));
            } finally {
                dup.writeUnlock();
            }
            // Hold a real scan inside the iteration. The writer must finish before the scan resumes.
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch resume = new CountDownLatch(1);
            TransactionState slow = Mockito.spy(txn(91, LoadJobSourceType.BACKEND_STREAMING, 99L));
            Mockito.doAnswer(call -> {
                if (entered.getCount() > 0) {
                    entered.countDown();
                    Assertions.assertTrue(resume.await(10, TimeUnit.SECONDS));
                }
                return call.callRealMethod();
            }).when(slow).getChangelogWriteStatus(prepared);
            manager.replayUpsertTransactionState(slow);
            ExecutorService executor = Executors.newSingleThreadExecutor();
            try {
                Future<Map<Long, Status>> scan = executor.submit(() -> manager.getPendingChangelogWrites(prepared));
                try {
                    Assertions.assertTrue(entered.await(5, TimeUnit.SECONDS));
                    long fresh = global.beginTransaction(db.getId(), List.of(dup.getId()), "new_load", coordinator,
                            LoadJobSourceType.BACKEND_STREAMING, 600);
                    global.registerWriteSchema(db.getId(), fresh, captureLocked(db, dup, fresh));
                    global.registerWriteSchema(db.getId(), old, oldPlan);
                    for (long id : List.of(fresh, old)) {
                        ChangelogWritePlan.CommitCheck check = global.inspectChangelogCommits(prepared);
                        global.commitTransaction(db, List.of(dup), id, List.of(new TabletCommitInfo(
                                CatalogTestUtil.testTabletId2, CatalogTestUtil.testBackendId1)), 1000, null);
                        Assertions.assertEquals(TransactionStatus.COMMITTED,
                                log.getTransaction(id).getTransactionStatus());
                        dup.readLock();
                        try {
                            Assertions.assertEquals(ChangelogWritePlan.CommitStatus.CHANGED,
                                    global.recheckChangelogCommits(dup, check));
                        } finally {
                            dup.readUnlock();
                        }
                    }
                    Assertions.assertEquals(next + 2, partition.getNextVersion());
                    Assertions.assertEquals(Status.BE_UNVERIFIED, log.getTransaction(fresh)
                            .getChangelogWriteStatus(intent));
                    Assertions.assertEquals(Status.LEGACY_OR_STALE, log.getTransaction(old)
                            .getChangelogWriteStatus(intent));
                    Assertions.assertFalse(dup.hasChangelog());
                    Assertions.assertFalse(scan.isDone());
                } finally {
                    resume.countDown();
                }
                Assertions.assertEquals(Status.MAY_JOIN, scan.get(5, TimeUnit.SECONDS).get(91L));
            } finally {
                executor.shutdownNow();
            }
        }
    }

    private TxnWriteSchemaSnapshot captureLocked(Database db, OlapTable target, long txnId) {
        target.readLock();
        try {
            return TxnWriteSchemaSnapshot.captureForSink(db.getId(), txnId, target, false);
        } finally {
            target.readUnlock();
        }
    }
}

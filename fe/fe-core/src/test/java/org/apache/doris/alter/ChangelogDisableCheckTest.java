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


package org.apache.doris.alter;

import org.apache.doris.alter.ChangelogDisableCheck.ExternalConsumers;
import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.LocalTablet;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapChangelogTableWrapper;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.SinglePartitionInfo;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.TableProperty;
import org.apache.doris.catalog.TabletBinlogConfig;
import org.apache.doris.catalog.View;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.catalog.stream.TableStreamBaseTableInfo;
import org.apache.doris.catalog.stream.TableStreamManager;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.UserException;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.journal.Journal;
import org.apache.doris.journal.JournalBatch;
import org.apache.doris.journal.JournalEntity;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mtmv.MTMVCacheManager;
import org.apache.doris.mtmv.MTMVRefreshEnum.MTMVState;
import org.apache.doris.mtmv.MTMVRelation;
import org.apache.doris.mtmv.MTMVStatus;
import org.apache.doris.mtmv.ivm.IvmInfo;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyTablePropertiesOp;
import org.apache.doris.persist.ChangelogDisableDecision;
import org.apache.doris.persist.ChangelogSwitchInfo;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.OperationType;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.ScanContext;
import org.apache.doris.qe.Coordinator;
import org.apache.doris.qe.CoordinatorContext;
import org.apache.doris.qe.QeProcessorImpl;
import org.apache.doris.thrift.TQueryOptions;
import org.apache.doris.thrift.TStorageType;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.ChangelogWritePlan;
import org.apache.doris.transaction.DatabaseTransactionMgr;
import org.apache.doris.transaction.GlobalTransactionMgr;
import org.apache.doris.transaction.GlobalTransactionMgrIface;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TransactionState.LoadJobSourceType;
import org.apache.doris.transaction.TransactionStatus;
import org.apache.doris.transaction.TxnWriteSchemaSnapshot;
import org.apache.doris.tso.TSOService;
import org.apache.doris.tso.TSOTimestamp;

import com.google.gson.JsonObject;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

class ChangelogDisableCheckTest {
    private static final long NOW = TSOTimestamp.composeTimestamp(90000L, 15);
    private static final long EXPIRED = TSOTimestamp.composeTimestamp(80000L, TSOTimestamp.MAX_LOGICAL_COUNTER);
    private static final long LIVE = TSOTimestamp.nextTso(EXPIRED);

    private OlapTable table;
    private Database db;
    private Env env;
    private GlobalTransactionMgrIface transactions;
    private TSOService clock;

    @BeforeEach
    void setUp() throws Exception {
        Column key = new Column("k", PrimitiveType.INT);
        key.setIsKey(true);
        table = new OlapTable(2, "t", List.of(key), KeysType.DUP_KEYS,
                new SinglePartitionInfo(), new RandomDistributionInfo(1));
        table.setBaseIndexId(3);
        table.setIndexMeta(3, "t", List.of(key), 7, 42, (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS);
        table.setChangelogConfig(new ChangelogConfig(true, 10, false));
        table.setIndexMeta(16, "changes", List.of(key), 7, 43, (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS);
        table.setChangelogIndexMeta(table.getIndexMetaByIndexId(16), "changes");
        addPartition(4);
        addPartition(5);

        env = Mockito.mock(Env.class);
        db = Mockito.mock(Database.class);
        clock = Mockito.mock(TSOService.class);
        GlobalTransactionMgr global = new GlobalTransactionMgr(env);
        global.addDatabaseTransactionMgr(1L);
        transactions = Mockito.spy(global);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(catalog.getDbNullable(1L)).thenReturn(db);
        Mockito.when(catalog.getDbs()).thenReturn(List.of(db));
        Mockito.when(env.getTSOService()).thenReturn(clock);
        Mockito.when(env.isMaster()).thenReturn(true);
        Mockito.when(env.isReady()).thenReturn(true);
        Mockito.when(clock.getTSO()).thenReturn(NOW);
        Mockito.when(db.getId()).thenReturn(1L);
        Mockito.when(db.getTableNullable(2L)).thenReturn(table);
        Mockito.when(db.getTables()).thenReturn(List.of(table));
        Mockito.when(env.getGlobalTransactionMgr()).thenReturn(transactions);
        Mockito.when(transactions.getUnFinishedPreviousLoad(Long.MAX_VALUE, 1, List.of())).thenReturn(List.of());
    }

    private void addPartition(long id) {
        table.addPartition(emptyPartition(id));
    }

    private Partition emptyPartition(long id) {
        Partition partition = new Partition(id, "p" + id,
                new MaterializedIndex(3, MaterializedIndex.IndexState.NORMAL), new RandomDistributionInfo(1));
        MaterializedIndex companion = new MaterializedIndex(16, MaterializedIndex.IndexState.NORMAL);
        companion.setIsChangelog(true);
        partition.createRollupIndex(companion);
        partition.recordEmptyChangelogPeriod(0, Partition.PARTITION_INIT_VERSION);
        return partition;
    }

    private void commit(long id, long version, long tso) {
        Partition partition = table.getPartition(id);
        partition.setVisibleVersionAndTime(version, 123456, tso);
        partition.setNextVersion(version + 1);
    }

    private ChangelogDisableCheck check() throws Exception {
        return ChangelogDisableCheck.check(env, db, table, ExternalConsumers.DETACHED);
    }

    private ChangelogSwitchInfo installDisable() throws Exception {
        return installDisable(42, Map.of(4L, table.getPartition(4).getVisibleVersion(),
                5L, table.getPartition(5).getVisibleVersion()));
    }

    private ChangelogSwitchInfo installDisable(long jobId, Map<Long, Long> versions) throws Exception {
        Mockito.when(env.getInternalCatalog().getDbOrMetaException(1L)).thenReturn(db);
        Mockito.when(db.getTableOrMetaException(2L, Table.TableType.OLAP)).thenReturn(table);
        Mockito.doCallRealMethod().when(env).replayChangelogSwitchIntent(Mockito.any());
        ChangelogConfig target = ChangelogAlterPlan.analyze("t", table.getChangelogConfig(),
                Map.of("changelog.enable", "false")).getTarget();
        ChangelogSwitchInfo job = new ChangelogSwitchInfo(1, 2, jobId, table.getChangelogPeriodId(),
                table.getBaseSchemaVersion(), versions, table.getChangelogConfig(), target);
        env.replayChangelogSwitchIntent(job);
        Assertions.assertSame(job, table.getChangelogSwitchIntent());
        return job;
    }

    private ChangelogSwitchInfo simulatedClose() throws Exception {
        return simulatedClose(installDisable());
    }

    private ChangelogSwitchInfo simulatedClose(ChangelogSwitchInfo job) throws Exception {
        Mockito.when(clock.getTSO()).thenReturn(NOW, NOW, NOW + 1, NOW + 2);
        try (MockedStatic<ChangelogDisableCheck> proof = Mockito.mockStatic(
                ChangelogDisableCheck.class, Mockito.CALLS_REAL_METHODS)) {
            proof.when(() -> ChangelogDisableCheck.externalConsumers(env, db, table))
                    .thenReturn(ExternalConsumers.DETACHED);
            return ChangelogDisableDecision.atCommit(check(), env, db, table, job);
        }
    }

    @Test
    void showReportsRetiredPeriodBoundaryOnlyAfterReplay() throws Exception {
        ChangelogSwitchInfo closed = simulatedClose();
        SchemaChangeHandler handler = new SchemaChangeHandler();
        var pending = handler.getAlterJobInfosByDb(db).get(0);
        Assertions.assertEquals("RUNNING", pending.get(9));
        Assertions.assertFalse(pending.get(10).toString().contains("end TSO"));
        env.replayChangelogSwitchIntent(closed);
        env.replayChangelogSwitchIntent(closed);
        OlapTable restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table), OlapTable.class);
        for (OlapTable snapshot : List.of(table, restored)) {
            Mockito.when(db.getTables()).thenReturn(List.of(snapshot));
            var rows = handler.getAlterJobInfosByDb(db);
            Assertions.assertEquals(1, rows.size());
            var row = rows.get(0);
            Assertions.assertEquals(closed.getJobId(), row.get(0));
            Assertions.assertEquals("FINISHED", row.get(9));
            Assertions.assertEquals("DISABLED period 0 end TSO " + closed.getClosedPeriod().getEndTso(), row.get(10));
            Assertions.assertEquals(16L, row.get(5));
            Assertions.assertEquals(3L, row.get(6));
            Assertions.assertEquals("100%", row.get(11));
        }
    }

    private OlapTable restoredActivationForDisable() throws Exception {
        ChangelogTabletRegistryTest fixture = new ChangelogTabletRegistryTest();
        fixture.restorePreparedImage();
        OlapTable restored = Deencapsulation.getField(fixture, "restored");
        ChangelogDisableCheck.inspect(1, restored, TSOTimestamp.MAX_REAL_TSO);
        return restored;
    }

    private void rejectFalseEmptyHistory(OlapTable restored, long version) {
        Partition partition = restored.getPartition(4);
        partition.updateVisibleVersion(version);
        partition.setNextVersion(version + 1);
        partition.recordEmptyChangelogPeriod(101, version);
        AnalysisException failure = Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogDisableCheck.inspect(1, restored, TSOTimestamp.MAX_REAL_TSO));
        Assertions.assertTrue(failure.getMessage().contains("conflicts with activation for partition 4"),
                failure.getMessage());
        Assertions.assertTrue(restored.hasChangelog());
        Assertions.assertTrue(partition.hasEmptyChangelogPeriod(101));
        Assertions.assertNull(restored.getRetiredChangelogPeriod(101));
    }

    @Test
    void restoredEmptyPartitionCannotPredateActivation() throws Exception {
        rejectFalseEmptyHistory(restoredActivationForDisable(), 39);
    }

    @Test
    void advancedPartitionCannotReuseEmptyActivation() throws Exception {
        OlapTable restored = restoredActivationForDisable();
        Partition partition = restored.getPartition(4);
        partition.setVisibleVersionAndTime(41, 123456, 501);
        partition.setNextVersion(42);
        ChangelogDisableCheck.inspect(1, restored, TSOTimestamp.MAX_REAL_TSO);
        rejectFalseEmptyHistory(restored, 41);
    }

    @Test
    void restoredEmptyMarkerCannotEraseFirstRecordedCommit() throws Exception {
        OlapTable source = restoredActivationForDisable();
        JsonObject image = GsonUtils.GSON.toJsonTree(source).getAsJsonObject();
        JsonObject decision = image.getAsJsonObject("installedChangelogActivation");
        decision.getAsJsonObject("committed").addProperty("4", 41);
        decision.getAsJsonObject("continuousThrough").addProperty("204", 41);
        decision.getAsJsonObject("continuousThrough").addProperty("205", 41);
        decision.getAsJsonObject("lastCommits").addProperty("4", 501);
        OlapTable restored = GsonUtils.GSON.fromJson(image, OlapTable.class);
        Partition partition = restored.getPartition(4);
        partition.setVisibleVersionAndTime(41, 123456, 501);
        partition.setNextVersion(42);
        var activation = restored.captureChangelogActivation(101);
        Assertions.assertNotNull(activation);
        Assertions.assertTrue(activation.confirms(activation.getPrepared()));
        ChangelogDisableCheck.inspect(1, restored, TSOTimestamp.MAX_REAL_TSO);
        rejectFalseEmptyHistory(restored, 41);
    }

    @Test
    void disableCannotArchiveTheGapBeforeAReopenedPeriod() throws Exception {
        ChangelogTabletRegistryTest fixture = new ChangelogTabletRegistryTest();
        fixture.restorePreparedImage();
        Deencapsulation.invoke(fixture, "reopenOriginalBuckets", false);
        OlapTable reopened = Deencapsulation.getField(fixture, "restored");
        long start = reopened.getChangelogPeriodStartTso();
        long gap = reopened.getRetiredChangelogPeriod(101).getClosedPeriod().getEndTso() + 1;
        Assertions.assertEquals(start - 1, gap);
        ChangelogDisableCheck.inspect(1, reopened, start + 1);

        // Both outer timestamps still follow the last close. Only the frozen cut
        // distinguishes this unrecorded tick from the start of period 103.
        JsonObject image = GsonUtils.GSON.toJsonTree(reopened).getAsJsonObject();
        image.addProperty("changelogPeriodStartTso", gap);
        image.getAsJsonObject("installedChangelogActivation").addProperty("startTso", gap);
        OlapTable restored = GsonUtils.GSON.fromJson(image, OlapTable.class);
        Assertions.assertFalse(restored.conflictsWithRetiredChangelog());
        AnalysisException failure = Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogDisableCheck.inspect(1, restored, start + 1));
        Assertions.assertTrue(failure.getMessage().contains("conflicts with installed activation"),
                failure.getMessage());
        Assertions.assertTrue(restored.hasChangelog());
        Assertions.assertNotNull(restored.getPartition(4).getIndex(21));
    }

    @Test
    void disableJournalCannotDetachPairsFromAConflictingActivation() throws Exception {
        ChangelogTabletRegistryTest fixture = new ChangelogTabletRegistryTest();
        fixture.restorePreparedImage();
        table = Deencapsulation.getField(fixture, "restored");
        Mockito.when(db.getTableNullable(2L)).thenReturn(table);
        Mockito.when(db.getTables()).thenReturn(List.of(table));
        ChangelogSwitchInfo decision = simulatedClose(installDisable(102, Map.of(4L, 40L)));
        var encoded = JournalBatch.serialize(OperationType.OP_CHANGELOG_SWITCH_INTENT, decision);
        JournalEntity journal = new JournalEntity();
        journal.readFields(new DataInputStream(new ByteArrayInputStream(encoded.getBinaryData())));

        JsonObject image = GsonUtils.GSON.toJsonTree(table).getAsJsonObject();
        OlapTable intact = GsonUtils.GSON.fromJson(image.deepCopy(), OlapTable.class);
        image.getAsJsonObject("installedChangelogActivation").getAsJsonObject("prepared")
                .getAsJsonObject("frozenCut").addProperty("lowerBound", table.getChangelogPeriodStartTso() + 1);
        OlapTable restored = GsonUtils.GSON.fromJson(image, OlapTable.class);
        var intent = restored.getChangelogSwitchIntent();
        Assertions.assertTrue(decision.follows(intent));
        Mockito.when(db.getTableOrMetaException(2L, Table.TableType.OLAP)).thenReturn(restored);
        EditLog.loadJournal(env, 1L, journal);
        Assertions.assertTrue(restored.hasChangelog());
        Assertions.assertSame(intent, restored.getChangelogSwitchIntent());
        Assertions.assertEquals(table.getChangelogConfig(), restored.getChangelogConfig());
        Assertions.assertNull(restored.getRetiredChangelogPeriod(101));
        Partition partition = restored.getPartition(4);
        Assertions.assertEquals(partition.getIndex(20).getTablets().get(0).getId(),
                partition.getBaseIndex().getTablets().get(0).getChangelogTabletId());

        // The identical entry must still retire the intact source and preserve its owners.
        Mockito.when(db.getTableOrMetaException(2L, Table.TableType.OLAP)).thenReturn(intact);
        EditLog.loadJournal(env, 1L, journal);
        Assertions.assertFalse(intact.hasChangelog());
        Assertions.assertNotNull(intact.getRetiredChangelogPreparation(101));
    }

    @Test
    void durableDecisionCannotRetireAfterBusinessVersionAdvanced() throws Exception {
        ChangelogSwitchInfo closed = simulatedClose();
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        closed.write(new DataOutputStream(bytes));
        table.updateVisibleVersionAndTime(table.getNextVersion(), 123457);
        env.replayChangelogSwitchIntent(ChangelogSwitchInfo.read(
                new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))));
        Assertions.assertTrue(table.hasChangelog());
        Assertions.assertNull(table.getRetiredChangelogPeriod(0));
        Assertions.assertNotNull(table.getPartition(4).getIndex(16));
        Assertions.assertNotNull(table.getPartition(5).getIndex(16));
    }

    @Test
    void missingBusinessVersionCannotRetireAnEmptyPeriod() throws Exception {
        JsonObject image = GsonUtils.GSON.toJsonTree(simulatedClose()).getAsJsonObject();
        image.getAsJsonObject("closedPeriod").remove("nextTableVersion");
        env.replayChangelogSwitchIntent(GsonUtils.GSON.fromJson(image, ChangelogSwitchInfo.class));
        Assertions.assertTrue(table.hasChangelog());
        Assertions.assertEquals(10, table.getChangelogConfig().getTtlSeconds());
        Assertions.assertNull(table.getRetiredChangelogPeriod(0));
    }

    // Execute the real JournalBatch encoder and interleave a change after it has produced
    // bytes, before the persistence candidate can be returned to its caller.
    private void rejectDuringEncoding(Executable change, ExternalConsumers lastProof, String reason)
            throws Exception {
        ChangelogSwitchInfo job = installDisable();
        Mockito.when(clock.getTSO()).thenReturn(NOW, NOW, NOW + 1, NOW + 2);
        ChangelogDisableCheck before = check();
        AtomicBoolean encoded = new AtomicBoolean();
        try (MockedStatic<ChangelogDisableCheck> proof = Mockito.mockStatic(
                ChangelogDisableCheck.class, Mockito.CALLS_REAL_METHODS);
                MockedStatic<JournalBatch> journal = Mockito.mockStatic(JournalBatch.class, call -> {
                    Object result = call.callRealMethod();
                    if (result instanceof JournalBatch.Entity) {
                        Assertions.assertTrue(encoded.compareAndSet(false, true));
                        change.execute();
                    }
                    return result;
                })) {
            proof.when(() -> ChangelogDisableCheck.externalConsumers(env, db, table))
                    .thenReturn(ExternalConsumers.DETACHED, ExternalConsumers.DETACHED, lastProof);
            AnalysisException failure = Assertions.assertThrows(AnalysisException.class,
                    () -> ChangelogDisableDecision.atCommit(before, env, db, table, job));
            Assertions.assertTrue(encoded.get());
            Assertions.assertTrue(failure.getMessage().contains(reason), failure.getMessage());
        }
        Assertions.assertTrue(table.hasChangelog());
        Assertions.assertSame(job, table.getChangelogSwitchIntent());
        Assertions.assertNull(table.getRetiredChangelogPeriod(0));
        Assertions.assertNotNull(table.getPartition(4).getIndex(16));
        Assertions.assertNotNull(table.getPartition(5).getIndex(16));
        Assertions.assertTrue(table.getChangelogConfig().getTtlSeconds() >= 10);
    }

    @Test
    void writerProgressDuringEncodingInvalidatesEmptyPartition() throws Exception {
        rejectDuringEncoding(() -> CompletableFuture.runAsync(() -> {
            Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            try {
                commit(5, 2, LIVE);
            } finally {
                table.writeUnlock();
            }
        }).orTimeout(5, TimeUnit.SECONDS).join(), ExternalConsumers.DETACHED, "still retained for partition 5");
        Assertions.assertEquals(LIVE, table.getPartition(5).getTso());
        Assertions.assertEquals(2, table.getPartition(5).getVisibleVersion());
    }

    @Test
    void committedButInvisibleLoadDuringEncodingBlocksDecision() throws Exception {
        TransactionState load = Mockito.mock(TransactionState.class);
        Mockito.when(load.getTableIdList()).thenReturn(List.of(2L));
        Mockito.when(load.getTransactionStatus()).thenReturn(TransactionStatus.COMMITTED);
        Mockito.when(load.getSourceType()).thenReturn(LoadJobSourceType.FRONTEND);
        rejectDuringEncoding(() -> Mockito.doReturn(List.of(load)).when(transactions)
                .getUnFinishedPreviousLoad(Long.MAX_VALUE, 1, List.of()),
                ExternalConsumers.DETACHED, "pending transactions");
    }

    @Test
    void businessVersionAdvanceDuringEncodingRejectsDecision() throws Exception {
        rejectDuringEncoding(() -> table.updateVisibleVersionAndTime(table.getNextVersion(), 123457),
                ExternalConsumers.DETACHED, "state changed since preflight");
    }

    @Test
    void stalledClockAfterEncodingCannotConfirmTheCut() throws Exception {
        rejectDuringEncoding(() -> Mockito.when(clock.getTSO()).thenReturn(NOW + 1),
                ExternalConsumers.DETACHED, "Stale changelog disable boundary");
    }

    @Test
    void policyGenerationAloneInvalidatesEncodedDecision() throws Exception {
        rejectDuringEncoding(() -> {
            ChangelogConfig changed = new ChangelogConfig(table.getChangelogConfig());
            changed.setConfigVersion(changed.getConfigVersion() + 1);
            table.setChangelogConfig(changed);
        }, ExternalConsumers.DETACHED, "retention changed");
        Assertions.assertEquals(10, table.getChangelogConfig().getTtlSeconds());
    }

    @Test
    void extensionDuringEncodingMustPreserveLongerRetention() throws Exception {
        commit(4, 8, EXPIRED);
        rejectDuringEncoding(() -> {
            ChangelogConfig changed = new ChangelogConfig(table.getChangelogConfig());
            changed.setTtlSeconds(11);
            table.setChangelogConfig(changed);
        }, ExternalConsumers.DETACHED, "retention changed");
        Assertions.assertEquals(11, table.getChangelogConfig().getTtlSeconds());
    }

    @Test
    void disableCannotEncodeAChangedForwardLink() throws Exception {
        rejectChangedPair(() -> table.getPartition(5).getBaseIndex().getTablet(105).setChangelogTabletId(204));
    }

    @Test
    void disableCannotEncodeAChangedReverseLink() throws Exception {
        rejectChangedPair(() -> table.getPartition(5).getIndex(16).getTablet(205).setChangelogBaseTabletId(104));
    }

    @Test
    void disableCannotEncodeAMixedTabletRole() throws Exception {
        rejectChangedPair(() -> table.getPartition(5).getIndex(16).getTablet(205).setChangelogTabletId(204));
    }

    @Test
    void removingBothTabletListsInvalidatesEncodedClose() throws Exception {
        rejectChangedPair(() -> clearForRestore(table.getPartition(5)));
    }

    @Test
    void replacingBothTabletsWithTheSameIdsInvalidatesClose() throws Exception {
        rejectChangedPair(() -> {
            var part = table.getPartition(5);
            clearForRestore(part);
            addLinkedBuckets(part);
        });
    }

    @Test
    void changedBaseTabletIdWithRepairedLinksVetoesDisable() throws Exception {
        rejectRekeyedPair(305, 205);
    }

    @Test
    void changedCompanionIdWithRepairedLinksVetoesDisable() throws Exception {
        rejectRekeyedPair(105, 405);
    }

    @Test
    void replacementIdsOnBothOriginalBucketsVetoDisable() throws Exception {
        rejectRekeyedPair(305, 405);
    }

    private void rejectRekeyedPair(long baseId, long companionId) throws Exception {
        rejectChangedPair(() -> {
            var part = table.getPartition(5);
            var base = part.getBaseIndex().getTablet(105);
            var companion = part.getIndex(16).getTablet(205);
            clearForRestore(part);
            base.setTabletId(baseId);
            companion.setTabletId(companionId);
            base.setChangelogTabletId(companionId);
            companion.setChangelogBaseTabletId(baseId);
            part.getBaseIndex().addTablet(base, null, true);
            part.getIndex(16).addTablet(companion, null, true);
            Assertions.assertSame(base, part.getBaseIndex().getTablet(baseId));
            Assertions.assertSame(companion, part.getIndex(16).getTablet(companionId));
        });
    }

    @Test
    void bucketSnapshotYieldsBeforeReadingAnotherTabletId() throws Exception {
        var index = table.getPartition(4).getBaseIndex();
        var first = Mockito.spy(new LocalTablet(104));
        var last = Mockito.spy(new LocalTablet(105));
        index.addTablet(first, null, true);
        index.addTablet(last, null, true);
        var writer = new CompletableFuture<Void>();
        AtomicBoolean once = new AtomicBoolean();
        Mockito.doAnswer(call -> {
            if (once.compareAndSet(false, true)) {
                CompletableFuture.runAsync(() -> {
                    table.writeLock();
                    table.writeUnlock();
                    writer.complete(null);
                });
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (!table.hasChangelogLockWaiters() && System.nanoTime() < until) {
                    Thread.yield();
                }
                Assertions.assertTrue(table.hasChangelogLockWaiters());
            }
            return call.callRealMethod();
        }).when(first).getId();
        Mockito.clearInvocations(last);
        var failure = Assertions.assertThrows(AnalysisException.class, this::check);
        Assertions.assertTrue(failure.getMessage().contains("retention scan deferred"), failure.getMessage());
        writer.get(5, TimeUnit.SECONDS);
        Mockito.verify(last, Mockito.never()).getId();
        Assertions.assertTrue(table.hasChangelog());
        check();
    }

    @Test
    void staleBaseLookupPreventsClosing() throws Exception {
        rejectChangedPair(() -> restoreLookup(table.getPartition(4).getBaseIndex(), true));
    }

    @Test
    void staleCompanionLookupPreventsClosing() throws Exception {
        rejectChangedPair(() -> restoreLookup(table.getPartition(5).getIndex(16), true));
    }

    @Test
    void staleLookupAtPreflightCannotCertifyClosure() throws Exception {
        table.getPartitions().forEach(this::addLinkedBuckets);
        restoreLookup(table.getPartition(5).getBaseIndex(), true);
        var failure = Assertions.assertThrows(AnalysisException.class, this::check);
        Assertions.assertTrue(failure.getMessage().contains("tablet pairing"), failure.getMessage());
        Assertions.assertTrue(table.hasChangelog());
    }

    @Test
    void consistentRestoredLookupsAllowExpiredHistoryCheck() throws Exception {
        table.getPartitions().forEach(this::addLinkedBuckets);
        for (Partition part : table.getPartitions()) {
            restoreLookup(part.getBaseIndex(), false);
            restoreLookup(part.getIndex(16), false);
        }
        Assertions.assertEquals(ChangelogSwitchInfo.State.DISABLED, simulatedClose().getState());
        Assertions.assertTrue(table.hasChangelog());
    }

    private void restoreLookup(MaterializedIndex index, boolean stale) {
        Assertions.assertEquals(1, index.getTablets().size());
        var bucket = index.getTablets().get(0);
        long id = bucket.getId();
        index.clearTabletsForRestore();
        if (stale) {
            bucket.setTabletId(id + 10000);
        }
        index.addTablet(bucket, null, true);
        bucket.setTabletId(id);
        Assertions.assertSame(bucket, index.getTablets().get(0));
        Assertions.assertEquals(!stale, index.getTablet(id) == bucket);
    }

    @Test
    void unchangedPairSnapshotsStillAllowAnExpiredPeriodToClose() throws Exception {
        table.getPartitions().forEach(this::addLinkedBuckets);
        var closed = simulatedClose();
        Assertions.assertEquals(ChangelogSwitchInfo.State.DISABLED, closed.getState());
        Assertions.assertTrue(table.hasChangelog());
        Assertions.assertEquals(205L, table.getPartition(5).getBaseIndex().getTablet(105).getChangelogTabletId());
    }

    private void clearForRestore(Partition part) {
        part.getBaseIndex().clearTabletsForRestore();
        part.getIndex(16).clearTabletsForRestore();
    }

    private void addLinkedBuckets(Partition part) {
        var base = new LocalTablet(100 + part.getId());
        var companion = new LocalTablet(200 + part.getId());
        base.setChangelogTabletId(companion.getId());
        companion.setChangelogBaseTabletId(base.getId());
        part.getBaseIndex().addTablet(base, null, true);
        part.getIndex(16).addTablet(companion, null, true);
    }

    private void rejectChangedPair(Runnable change) throws Exception {
        table.getPartitions().forEach(this::addLinkedBuckets);
        rejectDuringEncoding(() -> {
            table.writeLock();
            try {
                change.run();
            } finally {
                table.writeUnlock();
            }
        }, ExternalConsumers.DETACHED, "tablet pairing");
    }

    @Test
    void losingExternalProofDuringEncodingRejectsDecision() throws Exception {
        rejectDuringEncoding(() -> { }, ExternalConsumers.UNKNOWN, "external changelog consumers");
    }

    @Test
    void reattachedConsumerDuringEncodingRejectsDecision() throws Exception {
        rejectDuringEncoding(() -> { }, ExternalConsumers.ACTIVE, "external consumer still depends");
    }

    @Test
    void groupDispatchEndingDuringFirstCommitProofVetoesReopenedDisable() throws Exception {
        ChangelogTabletRegistryTest fixture = new ChangelogTabletRegistryTest();
        fixture.restorePreparedImage();
        Deencapsulation.invoke(fixture, "reopenOriginalBuckets", false);
        table = Deencapsulation.getField(fixture, "restored");
        Mockito.when(db.getTableNullable(2L)).thenReturn(table);
        Mockito.when(db.getTables()).thenReturn(List.of(table));
        var previous = table.getRetiredChangelogPeriod(101);
        var job = installDisable(104, Map.of(4L, 40L));
        ChangelogWritePlan.GroupDispatch dispatch;
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentGlobalTransactionMgr).thenReturn(transactions);
            dispatch = new ChangelogWritePlan.GroupDispatch(1, table.getId());
        }
        // The send finishes before the first transaction scan. The BE batch may not have a txn ID yet.
        ChangelogSwitchInfo retry;
        try (dispatch) {
            retry = retryAfterFirstCommitProof(job, dispatch::close);
        }
        env.replayChangelogSwitchIntent(previous);
        Assertions.assertEquals(103, table.getChangelogPeriodId());
        Assertions.assertSame(job, table.getChangelogSwitchIntent());
        Assertions.assertNotNull(table.getPartition(4).getIndex(21));
        env.replayChangelogSwitchIntent(retry);
        long epoch = table.getChangelogPlanEpoch();
        env.replayChangelogSwitchIntent(retry);
        Assertions.assertEquals(epoch, table.getChangelogPlanEpoch());
        Assertions.assertFalse(table.hasChangelog());
        Assertions.assertSame(previous, table.getRetiredChangelogPeriod(101));
        Assertions.assertSame(retry, table.getRetiredChangelogPeriod(103));
    }

    @Test
    void abortedLoadDuringFirstCommitProofInvalidatesDecision() throws Exception {
        GlobalTransactionMgr manager = new GlobalTransactionMgr(env);
        manager.addDatabaseTransactionMgr(1L);
        Mockito.when(env.getGlobalTransactionMgr()).thenReturn(manager);
        TransactionState load = Mockito.spy(new TransactionState(1, new ArrayList<>(List.of(2L)), 31L,
                "short-load", null, LoadJobSourceType.FRONTEND,
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, 0, "localhost", 1),
                -1, 60000));
        Mockito.doNothing().when(load).replaySetTransactionStatus();
        retryAfterFirstCommitProof(installDisable(), () -> {
            manager.replayUpsertTransactionState(load);
            Assertions.assertEquals(List.of(load), manager.getUnFinishedPreviousLoad(Long.MAX_VALUE, 1, List.of()));
            load.setTransactionStatus(TransactionStatus.ABORTED);
            manager.replayUpsertTransactionState(load);
            Assertions.assertTrue(manager.getUnFinishedPreviousLoad(Long.MAX_VALUE, 1, List.of()).isEmpty());
        });
    }

    private ChangelogSwitchInfo retryAfterFirstCommitProof(ChangelogSwitchInfo job, Executable change)
            throws Exception {
        var ticks = new AtomicLong(Math.max(NOW, table.getChangelogPeriodStartTso()));
        Mockito.when(clock.getTSO()).thenAnswer(call -> ticks.incrementAndGet());
        var before = check();
        try (MockedStatic<ChangelogDisableCheck> proof = Mockito.mockStatic(
                ChangelogDisableCheck.class, Mockito.CALLS_REAL_METHODS)) {
            proof.when(() -> ChangelogDisableCheck.externalConsumers(env, db, table)).thenAnswer(call -> {
                change.execute();
                return ExternalConsumers.DETACHED;
            }).thenReturn(ExternalConsumers.DETACHED);
            var failure = Assertions.assertThrows(AnalysisException.class,
                    () -> ChangelogDisableDecision.atCommit(before, env, db, table, job));
            Assertions.assertTrue(failure.getMessage().contains("transaction activity"), failure.getMessage());
            Assertions.assertTrue(table.hasChangelog());
            Assertions.assertSame(job, table.getChangelogSwitchIntent());
            Assertions.assertNull(table.getRetiredChangelogPeriod(job.getSourcePeriodId()));
            var fresh = ChangelogDisableCheck.prepareDisable(env, db, table);
            return ChangelogDisableDecision.atCommit(fresh, env, db, table, job);
        }
    }

    @Test
    void completedGroupDispatchDuringEncodingCannotEvadeBothScans() throws Exception {
        rejectDuringEncoding(() -> {
            try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
                current.when(Env::getCurrentGlobalTransactionMgr).thenReturn(transactions);
                ChangelogWritePlan.observeGroupPlan(1);
            }
        }, ExternalConsumers.DETACHED, "transaction activity");
    }

    // A restored reader has a new query ID and need not be a registered Table Stream.
    private static QeProcessorImpl.QueryInfo reader(long tableId) {
        OlapChangelogTableWrapper wrapper = Mockito.mock(OlapChangelogTableWrapper.class);
        Mockito.when(wrapper.getId()).thenReturn(tableId);
        return scanQuery(wrapper);
    }

    private static QeProcessorImpl.QueryInfo scanQuery(OlapTable source) {
        OlapScanNode scan = Mockito.mock(OlapScanNode.class);
        Mockito.when(scan.getOlapTable()).thenReturn(source);
        return scanQuery(scan);
    }

    private static QeProcessorImpl.QueryInfo scanQuery(OlapScanNode... scans) {
        CoordinatorContext context = Mockito.mock(CoordinatorContext.class);
        Deencapsulation.setField(context, "scanNodes", List.of(scans));
        Coordinator coordinator = Mockito.mock(Coordinator.class);
        Mockito.when(coordinator.getCoordinatorContext()).thenReturn(context);
        Mockito.when(coordinator.getQueryOptions()).thenReturn(new TQueryOptions());
        return new QeProcessorImpl.QueryInfo(coordinator);
    }

    private OlapScanNode indexScan(long indexId) {
        var tuple = new TupleDescriptor(new TupleId(1));
        tuple.setTable(table);
        var scan = new OlapScanNode(new PlanNodeId(1), tuple, "reader", ScanContext.EMPTY);
        scan.setSelectedIndexInfo(indexId, false, "test");
        return scan;
    }

    private OlapChangelogTableWrapper.RecordingSnapshot recordingSnapshot() {
        var snapshot = Mockito.mock(OlapChangelogTableWrapper.RecordingSnapshot.class);
        long id = table.getId();
        Mockito.when(snapshot.getId()).thenReturn(id);
        return snapshot;
    }

    @Test
    void recordingSnapshotVetoesDisableWithoutReadingCompanionIndex() throws Exception {
        commit(4, 2, EXPIRED);
        var query = new TUniqueId(9350L, 1L);
        QeProcessorImpl.INSTANCE.registerQuery(query, scanQuery(recordingSnapshot()));
        try {
            Assertions.assertEquals(ExternalConsumers.ACTIVE,
                    ChangelogDisableCheck.externalConsumers(env, db, table), "missing active snapshot");
            var denied = Assertions.assertThrows(AnalysisException.class, this::check);
            Assertions.assertTrue(denied.getMessage().contains(DebugUtil.printId(query)), denied.getMessage());
        } finally {
            QeProcessorImpl.INSTANCE.unregisterQuery(query);
        }
        Assertions.assertEquals(ExternalConsumers.UNKNOWN, ChangelogDisableCheck.externalConsumers(env, db, table));
    }

    @Test
    void recordingSnapshotRetainsReaderEvidenceAfterPlanRelease() throws Exception {
        commit(4, 2, EXPIRED);
        var query = new TUniqueId(9350L, 2L);
        var reader = scanQuery(recordingSnapshot());
        QeProcessorImpl.INSTANCE.registerQuery(query, reader);
        try {
            Deencapsulation.setField(reader.getCoord().getCoordinatorContext(), "scanNodes", List.of());
            Assertions.assertTrue(reader.mayHaveReadChangelog(table.getId()), "missing released snapshot");
            var denied = Assertions.assertThrows(AnalysisException.class, this::check);
            Assertions.assertTrue(denied.getMessage().contains(DebugUtil.printId(query)), denied.getMessage());
        } finally {
            QeProcessorImpl.INSTANCE.unregisterQuery(query);
        }
    }

    @Test
    void completedRecordingSnapshotInvalidatesEarlierConsumerObservation() throws Exception {
        long id = table.getId();
        long version = QeProcessorImpl.getChangelogReaderVersion(id);
        finishReader(new TUniqueId(9350L, 3L), scanQuery(recordingSnapshot()));
        Assertions.assertFalse(QeProcessorImpl.unchangedChangelogReaders(id, version), "missing completed snapshot");
    }

    @Test
    void ordinaryBaseScanStillLeavesReaderGenerationAlone() throws Exception {
        long id = table.getId();
        long version = QeProcessorImpl.getChangelogReaderVersion(id);
        finishReader(new TUniqueId(9350L, 4L), scanQuery(indexScan(3)));
        Assertions.assertTrue(QeProcessorImpl.unchangedChangelogReaders(id, version));
    }

    @Test
    void scanEvidenceCanProveActivityButNeverRetirement() throws Exception {
        commit(4, 2, EXPIRED);
        var incremental = indexScan(3);
        incremental.setScanParams(new TableScanParams("incr", Map.of("incrementType", "DETAIL"), List.of()));
        TUniqueId query = new TUniqueId(6901L, 1L);
        for (var scan : List.of(indexScan(16), incremental)) {
            Assertions.assertSame(table, scan.getOlapTable());
            Assertions.assertTrue(scan.isReadChangelog());
            QeProcessorImpl.INSTANCE.registerQuery(query, scanQuery(scan));
            try {
                Assertions.assertEquals(ExternalConsumers.ACTIVE,
                        ChangelogDisableCheck.externalConsumers(env, db, table));
                AnalysisException active = Assertions.assertThrows(AnalysisException.class,
                        () -> ChangelogDisableCheck.preflight(env, db, table));
                Assertions.assertTrue(active.getMessage().contains(DebugUtil.printId(query)), active.getMessage());
            } finally {
                QeProcessorImpl.INSTANCE.unregisterQuery(query);
            }
            Assertions.assertEquals(ExternalConsumers.UNKNOWN, ChangelogDisableCheck.externalConsumers(env, db, table));
            Assertions.assertThrows(AnalysisException.class, () -> ChangelogDisableCheck.preflight(env, db, table));
        }
        Assertions.assertTrue(table.hasChangelog());
        Assertions.assertEquals(10, table.getChangelogConfig().getTtlSeconds());
    }

    @Test
    void companionIndexReadDuringEncodingVetoesEvenSimulatedDetachment() throws Exception {
        commit(4, 2, EXPIRED);
        TUniqueId query = new TUniqueId(6902L, 2L);
        var reader = scanQuery(indexScan(16));
        try {
            rejectDuringEncoding(() -> QeProcessorImpl.INSTANCE.registerQuery(query, reader),
                    ExternalConsumers.DETACHED, DebugUtil.printId(query));
        } finally {
            if (QeProcessorImpl.INSTANCE.getCoordinator(query) == reader.getCoord()) {
                QeProcessorImpl.INSTANCE.unregisterQuery(query);
            }
        }
    }

    @Test
    void unavailableSelectedIndexCannotAuthorizeDisable() throws Exception {
        TUniqueId query = new TUniqueId(6903L, 3L);
        verifyUncertainReader(query, scanQuery(indexScan(999)).getCoord());
    }

    @Test
    void localReadVetoesDetachmentButCompletionCannotRetireACheckpoint() throws Exception {
        commit(4, 2, EXPIRED);
        TUniqueId query = new TUniqueId(5601L, 1L);
        QeProcessorImpl.INSTANCE.registerQuery(query, reader(table.getId()));
        try {
            AnalysisException active = Assertions.assertThrows(AnalysisException.class, this::check);
            Assertions.assertTrue(active.getMessage().contains(DebugUtil.printId(query)), active.getMessage());
            AnalysisException actual = Assertions.assertThrows(AnalysisException.class,
                    () -> ChangelogDisableCheck.preflight(env, db, table));
            Assertions.assertTrue(actual.getMessage().contains("Changelog reader"), actual.getMessage());
        } finally {
            QeProcessorImpl.INSTANCE.unregisterQuery(query);
        }
        AnalysisException unknown = Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogDisableCheck.preflight(env, db, table));
        Assertions.assertTrue(unknown.getMessage().contains("external changelog consumers"), unknown.getMessage());
        Assertions.assertTrue(table.hasChangelog());
    }

    @Test
    void ordinaryBaseScanDoesNotConsumeChangelog() throws Exception {
        TUniqueId query = new TUniqueId(5603L, 3L);
        QeProcessorImpl.INSTANCE.registerQuery(query, scanQuery(indexScan(3)));
        try {
            check().recheck(env, db, table, ExternalConsumers.DETACHED);
        } finally {
            QeProcessorImpl.INSTANCE.unregisterQuery(query);
        }
    }

    @Test
    void missingScanInAlreadyRegisteredQueryVetoesFreshDisable() throws Exception {
        TUniqueId query = new TUniqueId(6201L, 1L);
        CoordinatorContext context = Mockito.mock(CoordinatorContext.class);
        Deencapsulation.setField(context, "scanNodes", java.util.Collections.singletonList(null));
        Coordinator coordinator = Mockito.mock(Coordinator.class);
        Mockito.when(coordinator.getCoordinatorContext()).thenReturn(context);
        verifyUncertainReader(query, coordinator);
    }

    @Test
    void inaccessibleRegisteredReaderVetoesFreshDisable() throws Exception {
        TUniqueId query = new TUniqueId(6202L, 2L);
        Coordinator coordinator = Mockito.mock(Coordinator.class);
        Mockito.when(coordinator.getCoordinatorContext()).thenThrow(new IllegalStateException("unavailable"));
        verifyUncertainReader(query, coordinator);
    }

    private void verifyUncertainReader(TUniqueId query, Coordinator coordinator) throws Exception {
        Mockito.when(coordinator.getQueryOptions()).thenReturn(new TQueryOptions());
        QeProcessorImpl.INSTANCE.registerQuery(query, new QeProcessorImpl.QueryInfo(coordinator));
        try {
            AnalysisException unavailable = Assertions.assertThrows(AnalysisException.class, this::check);
            Assertions.assertTrue(unavailable.getMessage().contains(DebugUtil.printId(query)),
                    unavailable.getMessage());
            Assertions.assertTrue(table.hasChangelog());
            Assertions.assertSame(coordinator, QeProcessorImpl.INSTANCE.getCoordinator(query));
        } finally {
            QeProcessorImpl.INSTANCE.unregisterQuery(query);
        }
        check().recheck(env, db, table, ExternalConsumers.DETACHED);
    }

    @Test
    void missingReaderPlanCannotProveDetachment() throws Exception {
        TUniqueId query = new TUniqueId(5604L, 4L);
        Coordinator coordinator = Mockito.mock(Coordinator.class);
        Mockito.when(coordinator.getQueryOptions()).thenReturn(new TQueryOptions());
        QeProcessorImpl.INSTANCE.registerQuery(query, new QeProcessorImpl.QueryInfo(coordinator));
        try {
            AnalysisException missing = Assertions.assertThrows(AnalysisException.class, this::check);
            Assertions.assertTrue(missing.getMessage().contains("Cannot verify changelog reads"), missing.getMessage());
        } finally {
            QeProcessorImpl.INSTANCE.unregisterQuery(query);
        }
    }

    @Test
    void restoredReadAfterEncodingVetoesAnEarlierDetachment() throws Exception {
        commit(4, 2, EXPIRED);
        TUniqueId query = new TUniqueId(5602L, 2L);
        var restored = reader(table.getId());
        try {
            rejectDuringEncoding(() -> QeProcessorImpl.INSTANCE.registerQuery(query, restored),
                    ExternalConsumers.DETACHED, DebugUtil.printId(query));
        } finally {
            if (QeProcessorImpl.INSTANCE.getCoordinator(query) == restored.getCoord()) {
                QeProcessorImpl.INSTANCE.unregisterQuery(query);
            }
        }
    }

    private static void finishReader(TUniqueId query, QeProcessorImpl.QueryInfo info) throws Exception {
        CompletableFuture.runAsync(() -> {
            try {
                QeProcessorImpl.INSTANCE.registerQuery(query, info);
            } catch (UserException e) {
                throw new AssertionError(e);
            }
            try {
                Assertions.assertSame(info.getCoord(), QeProcessorImpl.INSTANCE.getCoordinator(query));
            } finally {
                QeProcessorImpl.INSTANCE.unregisterQuery(query);
            }
        }).get(5, TimeUnit.SECONDS);
        Assertions.assertNull(QeProcessorImpl.INSTANCE.getCoordinator(query));
    }

    @Test
    void readerWithReleasedPlanStillPreventsDisable() throws Exception {
        var query = new TUniqueId(9302L, 1L);
        var active = scanQuery(indexScan(16));
        QeProcessorImpl.INSTANCE.registerQuery(query, active);
        try {
            Deencapsulation.setField(active.getCoord().getCoordinatorContext(), "scanNodes", List.of());
            var denied = Assertions.assertThrows(AnalysisException.class, this::check);
            Assertions.assertTrue(denied.getMessage().contains(DebugUtil.printId(query)), denied.getMessage());
            Assertions.assertTrue(table.hasChangelog());
        } finally {
            QeProcessorImpl.INSTANCE.unregisterQuery(query);
        }
        check().recheck(env, db, table, ExternalConsumers.DETACHED);
    }

    @Test
    void readerRemovalAfterPlanReleaseInvalidatesTheEarlierSample() throws Exception {
        var query = new TUniqueId(9302L, 2L);
        var active = scanQuery(indexScan(16));
        QeProcessorImpl.INSTANCE.registerQuery(query, active);
        try {
            Mockito.when(clock.getTSO()).thenAnswer(call -> {
                Deencapsulation.setField(active.getCoord().getCoordinatorContext(), "scanNodes", List.of());
                QeProcessorImpl.INSTANCE.unregisterQuery(query);
                return NOW;
            }).thenReturn(NOW);
            var stale = Assertions.assertThrows(AnalysisException.class, this::check);
            Assertions.assertTrue(stale.getMessage().contains("Changelog reader activity"), stale.getMessage());
            Assertions.assertNull(QeProcessorImpl.INSTANCE.getCoordinator(query));
        } finally {
            QeProcessorImpl.INSTANCE.unregisterQuery(query);
        }
        check().recheck(env, db, table, ExternalConsumers.DETACHED);
    }

    @Test
    void existingReaderFinishingBeforeTheFirstQueryScanInvalidatesDetachment() throws Exception {
        TUniqueId query = new TUniqueId(5807L, 7L);
        var active = reader(table.getId());
        QeProcessorImpl.INSTANCE.registerQuery(query, active);
        try {
            Mockito.when(clock.getTSO()).thenAnswer(call -> {
                Assertions.assertSame(active.getCoord(), QeProcessorImpl.INSTANCE.getCoordinator(query));
                QeProcessorImpl.INSTANCE.unregisterQuery(query);
                return NOW;
            }).thenReturn(NOW);
            AnalysisException stale = Assertions.assertThrows(AnalysisException.class, this::check);
            Assertions.assertTrue(stale.getMessage().contains("Changelog reader activity"), stale.getMessage());
            Assertions.assertNull(QeProcessorImpl.INSTANCE.getCoordinator(query));
            check().recheck(env, db, table, ExternalConsumers.DETACHED);
            Assertions.assertThrows(AnalysisException.class, () -> ChangelogDisableCheck.preflight(env, db, table));
        } finally {
            if (QeProcessorImpl.INSTANCE.getCoordinator(query) == active.getCoord()) {
                QeProcessorImpl.INSTANCE.unregisterQuery(query);
            }
        }
    }

    @Test
    void readerCannotAppearBeforeItsRegistrationInvalidatesTheDisableSample() throws Exception {
        TUniqueId query = new TUniqueId(9301L, 2L);
        var last = Mockito.mock(OlapScanNode.class);
        var inspectingLast = new CompletableFuture<Void>();
        var resume = new CompletableFuture<Void>();
        Mockito.when(last.getOlapTable()).thenAnswer(call -> {
            inspectingLast.complete(null);
            resume.get(5, TimeUnit.SECONDS);
            return table;
        });
        var info = scanQuery(indexScan(16), last);
        long before = QeProcessorImpl.getChangelogReaderVersion(table.getId());
        var registration = CompletableFuture.runAsync(() -> {
            try {
                QeProcessorImpl.INSTANCE.registerQuery(query, info);
            } catch (UserException e) {
                throw new AssertionError(e);
            }
        });
        try {
            inspectingLast.get(5, TimeUnit.SECONDS);
            // A closing operation may already have finished its last map scan.
            Assertions.assertFalse(QeProcessorImpl.INSTANCE.getCoordinator(query) != null
                    && QeProcessorImpl.unchangedChangelogReaders(table.getId(), before));
            resume.complete(null);
            registration.get(5, TimeUnit.SECONDS);
            Assertions.assertSame(info.getCoord(), QeProcessorImpl.INSTANCE.getCoordinator(query));
            Assertions.assertFalse(QeProcessorImpl.unchangedChangelogReaders(table.getId(), before));
            Assertions.assertEquals(ExternalConsumers.ACTIVE, ChangelogDisableCheck.externalConsumers(env, db, table));
            Assertions.assertThrows(UserException.class, () -> QeProcessorImpl.INSTANCE.registerQuery(query, info));
        } finally {
            resume.complete(null);
            registration.get(5, TimeUnit.SECONDS);
            QeProcessorImpl.INSTANCE.unregisterQuery(query);
        }
        Assertions.assertEquals(ExternalConsumers.UNKNOWN, ChangelogDisableCheck.externalConsumers(env, db, table));
        check().recheck(env, db, table, ExternalConsumers.DETACHED);
    }

    @Test
    void preflightBetweenUnregisterScansCannotMissFirstReader() throws Exception {
        TUniqueId query = new TUniqueId(9301L, 1L);
        var last = Mockito.mock(OlapScanNode.class);
        var inspectingLast = new CompletableFuture<Void>();
        var resume = new CompletableFuture<Void>();
        Mockito.when(last.getOlapTable()).thenReturn(table).thenAnswer(call -> {
            inspectingLast.complete(null);
            resume.get(5, TimeUnit.SECONDS);
            return table;
        });
        QeProcessorImpl.INSTANCE.registerQuery(query, scanQuery(indexScan(16), last));
        var removal = CompletableFuture.runAsync(() -> QeProcessorImpl.INSTANCE.unregisterQuery(query));
        try {
            inspectingLast.get(5, TimeUnit.SECONDS);
            // The clock is read after sampling the reader version but before scanning the query map.
            Mockito.when(clock.getTSO()).thenAnswer(call -> {
                resume.complete(null);
                removal.get(5, TimeUnit.SECONDS);
                Assertions.assertNull(QeProcessorImpl.INSTANCE.getCoordinator(query));
                return NOW;
            }).thenReturn(NOW);
            AnalysisException stale = Assertions.assertThrows(AnalysisException.class, this::check);
            Assertions.assertTrue(stale.getMessage().contains("Changelog reader activity"), stale.getMessage());
        } finally {
            resume.complete(null);
            removal.get(5, TimeUnit.SECONDS);
        }
        Assertions.assertEquals(ExternalConsumers.UNKNOWN, ChangelogDisableCheck.externalConsumers(env, db, table));
        check().recheck(env, db, table, ExternalConsumers.DETACHED);
    }

    @Test
    void completedReaderDuringExternalProofInvalidatesPreflight() throws Exception {
        commit(4, 2, EXPIRED);
        var restored = reader(table.getId());
        try (MockedStatic<ChangelogDisableCheck> proof = Mockito.mockStatic(
                ChangelogDisableCheck.class, Mockito.CALLS_REAL_METHODS)) {
            proof.when(() -> ChangelogDisableCheck.externalConsumers(env, db, table)).thenAnswer(call -> {
                // A checkpoint resumes after detachment was observed but before the reply arrives.
                finishReader(new TUniqueId(44101L, 1L), restored);
                return ExternalConsumers.DETACHED;
            }).thenReturn(ExternalConsumers.DETACHED);

            AnalysisException stale = Assertions.assertThrows(AnalysisException.class,
                    () -> ChangelogDisableCheck.prepareDisable(env, db, table));
            Assertions.assertTrue(stale.getMessage().contains("Changelog reader activity"), stale.getMessage());
            ChangelogDisableCheck.prepareDisable(env, db, table).recheck(env, db, table, ExternalConsumers.DETACHED);
        }
        Assertions.assertEquals(ExternalConsumers.UNKNOWN, ChangelogDisableCheck.externalConsumers(env, db, table));
        Assertions.assertTrue(table.hasChangelog());
        Assertions.assertEquals(10, table.getChangelogConfig().getTtlSeconds());
    }

    @Test
    void completedReaderDuringPreflightInvalidatesSnapshot() throws Exception {
        var restored = reader(table.getId());
        Mockito.when(clock.getTSO()).thenAnswer(call -> {
            finishReader(new TUniqueId(5806L, 6L), restored);
            return NOW;
        });
        AnalysisException stale = Assertions.assertThrows(AnalysisException.class, this::check);
        Assertions.assertTrue(stale.getMessage().contains("Changelog reader activity"), stale.getMessage());
    }

    @Test
    void readerReusingQueryIdDuringPostEncodingClockReadInvalidatesBoundary() throws Exception {
        commit(4, 2, EXPIRED);
        TUniqueId query = new TUniqueId(45701L, 1L);
        finishReader(query, reader(table.getId()));
        rejectDuringEncoding(() -> Mockito.when(clock.getTSO()).thenAnswer(call -> {
            finishReader(query, reader(table.getId()));
            return NOW + 2;
        }).thenReturn(NOW + 3), ExternalConsumers.DETACHED, "Changelog reader activity");
        Assertions.assertEquals(ExternalConsumers.UNKNOWN, ChangelogDisableCheck.externalConsumers(env, db, table));
        check().recheck(env, db, table, ExternalConsumers.DETACHED);
    }

    @Test
    void completedReaderDuringEncodingInvalidatesBoundary() throws Exception {
        commit(4, 2, EXPIRED);
        var restored = reader(table.getId());
        rejectDuringEncoding(() -> finishReader(new TUniqueId(5801L, 1L), restored),
                ExternalConsumers.DETACHED, "Changelog reader activity");
    }

    @Test
    void completedReaderInvalidatesOnlyEarlierPreflight() throws Exception {
        var before = check();
        finishReader(new TUniqueId(5802L, 2L), reader(table.getId()));
        AnalysisException stale = Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
        Assertions.assertTrue(stale.getMessage().contains("Changelog reader activity"), stale.getMessage());
        check().recheck(env, db, table, ExternalConsumers.DETACHED);
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogDisableCheck.preflight(env, db, table));
    }

    @Test
    void completedIndexReadDuringEncodingInvalidatesBoundary() throws Exception {
        commit(4, 2, EXPIRED);
        var direct = scanQuery(indexScan(16));
        rejectDuringEncoding(() -> finishReader(new TUniqueId(7001L, 1L), direct),
                ExternalConsumers.DETACHED, "Changelog reader activity");
    }

    @Test
    void completedIncrementalReadInvalidatesOnlyEarlierPreflight() throws Exception {
        var before = check();
        var scan = indexScan(3);
        scan.setScanParams(new TableScanParams("incr", Map.of("incrementType", "DETAIL"), List.of()));
        finishReader(new TUniqueId(7002L, 2L), scanQuery(scan));
        AnalysisException stale = Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
        Assertions.assertTrue(stale.getMessage().contains("Changelog reader activity"), stale.getMessage());
        check().recheck(env, db, table, ExternalConsumers.DETACHED);
    }

    @Test
    void completedUnrelatedScansDoNotInvalidatePreflight() throws Exception {
        var before = check();
        finishReader(new TUniqueId(5803L, 3L), scanQuery(table));
        finishReader(new TUniqueId(5804L, 4L), reader(table.getId() + 1));
        before.recheck(env, db, table, ExternalConsumers.DETACHED);
    }

    @Test
    void unavailablePlanInvalidatesPreflightWithoutRejectingQuery() throws Exception {
        var before = check();
        Coordinator coordinator = Mockito.mock(Coordinator.class);
        Mockito.when(coordinator.getCoordinatorContext()).thenThrow(new IllegalStateException("unavailable"));
        Mockito.when(coordinator.getQueryOptions()).thenReturn(new TQueryOptions());
        finishReader(new TUniqueId(5805L, 5L), new QeProcessorImpl.QueryInfo(coordinator));
        AnalysisException stale = Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
        Assertions.assertTrue(stale.getMessage().contains("Changelog reader activity"), stale.getMessage());
    }

    @Test
    void transientStreamDuringTransactionScanInvalidatesPreflight() throws Exception {
        commit(4, 2, EXPIRED);
        Database other = new Database(8, "consumers");
        Mockito.when(env.getInternalCatalog().getDbs()).thenReturn(List.of(db, other));
        OlapTableStream stream = sourceStream();
        Mockito.doAnswer(call -> {
            // The transaction scan precedes the first copy of the consumer database.
            Assertions.assertTrue(other.registerTable(stream));
            other.unregisterTable(stream.getId());
            return List.of();
        }).doReturn(List.of()).when(transactions).getUnFinishedPreviousLoad(Long.MAX_VALUE, 1, List.of());

        AnalysisException stale = Assertions.assertThrows(AnalysisException.class, this::check);
        Assertions.assertTrue(stale.getMessage().contains("Consumer registration changed"), stale.getMessage());
        Assertions.assertTrue(other.getTables().isEmpty());
        check().recheck(env, db, table, ExternalConsumers.DETACHED);
        Assertions.assertTrue(table.hasChangelog());
        Assertions.assertEquals(10, table.getChangelogConfig().getTtlSeconds());
    }

    @Test
    void transientStreamBetweenPreflightAndRecheckRequiresFreshInspection() throws Exception {
        commit(4, 2, EXPIRED);
        Database other = new Database(8, "consumers");
        Mockito.when(env.getInternalCatalog().getDbs()).thenReturn(List.of(db, other));
        ChangelogDisableCheck before = check();
        OlapTableStream stream = sourceStream();
        Assertions.assertTrue(other.registerTable(stream));
        other.unregisterTable(stream.getId());
        Assertions.assertTrue(other.getTables().isEmpty());

        AnalysisException stale = Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
        Assertions.assertTrue(stale.getMessage().contains("Consumer registration changed"), stale.getMessage());
        check().recheck(env, db, table, ExternalConsumers.DETACHED);
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogDisableCheck.preflight(env, db, table));
        Assertions.assertTrue(table.hasChangelog());
        Assertions.assertEquals(10, table.getChangelogConfig().getTtlSeconds());
    }

    @Test
    void transientIvmModeDuringEncodingInvalidatesDecisionEvenWithSameGeneration() throws Exception {
        commit(4, 2, EXPIRED);
        Database other = new Database(8, "consumers");
        MTMV mv = new MTMV();
        mv.setId(23);
        table.setQualifiedDbName("source");
        mv.setRelation(new MTMVRelation(Set.of(new BaseTableInfo(table, 1L)), null, null, null, null));
        other.getIdToTableRef().put(mv.getId(), mv);
        Mockito.when(env.getInternalCatalog().getDbs()).thenReturn(List.of(db, other));
        long registration = other.getConsumerRegistrationVersion();
        long generation = mv.getChangelogRelationVersion();
        IvmInfo enabled = new IvmInfo();
        enabled.setEnableIvm(true);

        rejectDuringEncoding(() -> {
            mv.alterIvmInfo(enabled);
            AnalysisException active = Assertions.assertThrows(AnalysisException.class,
                    () -> ChangelogDependencies.checkInternal(1L, 2L, List.of(db, other)));
            Assertions.assertTrue(active.getMessage().contains("depends on this table"), active.getMessage());
            mv.alterIvmInfo(new IvmInfo());
            Assertions.assertEquals(registration, other.getConsumerRegistrationVersion());
            Assertions.assertEquals(generation, mv.getChangelogRelationVersion());
        }, ExternalConsumers.DETACHED, "IVM relation updated");

        check().recheck(env, db, table, ExternalConsumers.DETACHED);
        Assertions.assertEquals(10, table.getChangelogConfig().getTtlSeconds());
    }

    @Test
    void streamJoiningDuringFinalReaderCheckInvalidatesEncodedDecision() throws Exception {
        Database other = new Database(8, "consumers");
        Mockito.when(env.getInternalCatalog().getDbs()).thenReturn(List.of(db, other));
        OlapTableStream stream = sourceStream();
        try (MockedStatic<QeProcessorImpl> readers = Mockito.mockStatic(
                QeProcessorImpl.class, Mockito.CALLS_REAL_METHODS)) {
            rejectDuringEncoding(() -> {
                // Only intercept the reader check after the journal bytes have been produced.
                long id = table.getId();
                long version = QeProcessorImpl.getChangelogReaderVersion(id);
                readers.when(() -> QeProcessorImpl.unchangedChangelogReaders(id, version)).thenAnswer(call -> {
                    Assertions.assertTrue(other.registerTable(stream));
                    return call.callRealMethod();
                });
            }, ExternalConsumers.DETACHED, "Consumer registration changed");
        }
        Assertions.assertSame(stream, other.getTableNullable(stream.getId()));
        AnalysisException active = Assertions.assertThrows(AnalysisException.class, this::check);
        Assertions.assertTrue(active.getMessage().contains("consumers.late"), active.getMessage());
    }

    @Test
    void transientCrossDatabaseStreamInvalidatesEncodedDecision() throws Exception {
        Database other = new Database(8, "consumers");
        Mockito.when(env.getInternalCatalog().getDbs()).thenReturn(List.of(db, other));
        OlapTableStream stream = sourceStream();
        rejectDuringEncoding(() -> {
            Assertions.assertTrue(other.registerTable(stream));
            other.unregisterTable(12L);
        }, ExternalConsumers.DETACHED, "Consumer registration changed");
        Assertions.assertTrue(other.getTables().isEmpty());
    }

    @Test
    void ivmRelationChangeDuringEncodingInvalidatesDecision() throws Exception {
        Database other = new Database(8, "consumers");
        MTMV mv = new MTMV();
        mv.setId(23);
        mv.getIvmInfo().setEnableIvm(true);
        BaseTableInfo unrelated = new BaseTableInfo(new TableNameInfo("other_catalog", "db", "items"));
        mv.setRelation(new MTMVRelation(Set.of(unrelated), null, null, null, null));
        other.getIdToTableRef().put(mv.getId(), mv);
        Mockito.when(env.getInternalCatalog().getDbs()).thenReturn(List.of(db, other));
        table.setQualifiedDbName("source");
        MTMVRelation changed = new MTMVRelation(Set.of(new BaseTableInfo(table, 1L)), null, null, null, null);
        rejectDuringEncoding(() -> mv.setRelation(changed), ExternalConsumers.DETACHED, "IVM relation changed");
    }

    @Test
    void leaderChangeDuringEncodingCannotReuseTheOldCut() throws Exception {
        rejectDuringEncoding(() -> Mockito.when(env.getEpoch()).thenReturn(2L),
                ExternalConsumers.DETACHED, "Leader or consumer database changed");
    }

    @Test
    void detachedDiagnosticCannotAuthorizeARealDecision() throws Exception {
        ChangelogSwitchInfo job = installDisable();
        ChangelogDisableCheck diagnostic = check();
        AnalysisException failure = Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogDisableDecision.atCommit(diagnostic, env, db, table, job));
        Assertions.assertTrue(failure.getMessage().contains("external changelog consumers"), failure.getMessage());
        Assertions.assertSame(job, table.getChangelogSwitchIntent());
        Assertions.assertTrue(table.hasChangelog());
    }

    // Run the public submission methods against a private queue. Do not start
    // an EditLog flusher or let a blocking submission wait for a real journal.
    private EditLog isolatedLog(BlockingQueue<EditLog.EditLogItem> queue) {
        EditLog log = Mockito.mock(EditLog.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(log, "logEditQueue", queue);
        Deencapsulation.setField(log, "journal", Mockito.mock(Journal.class));
        return log;
    }

    @Test
    void genericSubmitCannotLeaveDisableQueuedAcrossReaderActivity() throws Exception {
        var decision = simulatedClose();
        var queue = new LinkedBlockingQueue<EditLog.EditLogItem>();
        EditLog log = isolatedLog(queue);
        Assertions.assertThrows(DdlException.class, () -> log.prepareChangelogSwitchIntent(decision));
        long version = QeProcessorImpl.getChangelogReaderVersion(table.getId());
        boolean rejected = false;
        try {
            log.submitEdit(OperationType.OP_CHANGELOG_SWITCH_INTENT, decision);
        } catch (IllegalArgumentException expected) {
            rejected = true;
        }
        // A completed reader can disappear before the flusher polls the queue.
        finishReader(new TUniqueId(7301L, 1L), reader(table.getId()));
        Assertions.assertNotEquals(version, QeProcessorImpl.getChangelogReaderVersion(table.getId()));
        Assertions.assertEquals(0, queue.size(), "unchecked disable still queued after reader completed");
        Assertions.assertTrue(rejected, "generic submission must explicitly reject the decision");
        Assertions.assertTrue(table.hasChangelog());
        Assertions.assertEquals(10, table.getChangelogConfig().getTtlSeconds());
        Assertions.assertNull(table.getRetiredChangelogPeriod(0));
    }

    @Test
    void blockingQueueCannotSubmitDisableAfterNewDependency() throws Exception {
        Database other = new Database(8, "consumers");
        Mockito.when(env.getInternalCatalog().getDbs()).thenReturn(List.of(db, other));
        var decision = simulatedClose();
        Assertions.assertTrue(other.registerTable(sourceStream()));
        AnalysisException active = Assertions.assertThrows(AnalysisException.class, this::check);
        Assertions.assertTrue(active.getMessage().contains("consumers.late"), active.getMessage());
        var queue = Mockito.spy(new LinkedBlockingQueue<EditLog.EditLogItem>());
        Mockito.doThrow(new AssertionError("unchecked disable reached queue.put"))
                .when(queue).put(Mockito.any());
        EditLog log = isolatedLog(queue);
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> log.logEditWithQueue(OperationType.OP_CHANGELOG_SWITCH_INTENT, decision));
        Mockito.verify(queue, Mockito.never()).put(Mockito.any());
        Assertions.assertTrue(table.hasChangelog());
    }

    @Test
    void genericSubmissionCannotReencodeDisableAfterGroupDispatch() throws Exception {
        var decision = simulatedClose();
        var queue = new LinkedBlockingQueue<EditLog.EditLogItem>();
        EditLog log = isolatedLog(queue);
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentGlobalTransactionMgr).thenReturn(transactions);
            try (ChangelogWritePlan.GroupDispatch dispatch = new ChangelogWritePlan.GroupDispatch(1)) {
                // The same journal bytes can also be supplied as a Writable method reference.
                Assertions.assertThrows(IllegalArgumentException.class,
                        () -> log.submitEdit(OperationType.OP_CHANGELOG_SWITCH_INTENT, decision::write));
            }
        }
        Assertions.assertTrue(queue.isEmpty());
        Assertions.assertTrue(table.hasChangelog());
    }

    @Test
    void genericQueueStillAcceptsUnrelatedEdits() throws Exception {
        var queue = new LinkedBlockingQueue<EditLog.EditLogItem>();
        EditLog log = isolatedLog(queue);
        var item = log.submitEdit(OperationType.OP_SAVE_NEXTID, new Text("73"));
        if (Config.enable_batch_editlog) {
            Assertions.assertSame(item, queue.poll());
        } else {
            Assertions.assertTrue(queue.isEmpty());
        }
    }

    @Test
    void freshBoundaryBuildsOnlyAReplayableDecision() throws Exception {
        commit(4, 8, EXPIRED);
        ChangelogConfig policy = new ChangelogConfig(table.getChangelogConfig());
        policy.setConfigVersion(9);
        table.setChangelogConfig(policy);
        ChangelogSwitchInfo job = installDisable();
        long boundary = TSOTimestamp.nextTso(NOW);
        Mockito.when(clock.getTSO()).thenReturn(NOW, NOW, boundary, boundary + 1);
        ChangelogSwitchInfo decision;
        // Capture the actual encoded journal entry rather than serializing the returned object again.
        AtomicReference<JournalBatch.Entity> encoded = new AtomicReference<>();
        try (MockedStatic<ChangelogDisableCheck> proof = Mockito.mockStatic(
                ChangelogDisableCheck.class, Mockito.CALLS_REAL_METHODS);
                MockedStatic<JournalBatch> journal = Mockito.mockStatic(JournalBatch.class, call -> {
                    Object result = call.callRealMethod();
                    if (result instanceof JournalBatch.Entity entity) {
                        Assertions.assertTrue(encoded.compareAndSet(null, entity));
                    }
                    return result;
                })) {
            proof.when(() -> ChangelogDisableCheck.externalConsumers(env, db, table))
                    .thenReturn(ExternalConsumers.DETACHED);
            ChangelogDisableCheck preflight = ChangelogDisableCheck.prepareDisable(env, db, table);
            decision = ChangelogDisableDecision.atCommit(preflight, env, db, table, job);
        }
        Assertions.assertTrue(decision.follows(job));
        Assertions.assertEquals(ChangelogSwitchInfo.State.DISABLED, decision.getState());
        Assertions.assertEquals(boundary, decision.getClosedPeriod().getEndTso());
        Assertions.assertEquals(table.getNextVersion(), decision.getClosedPeriod().getNextTableVersion());
        Assertions.assertEquals(Map.of(4L, EXPIRED), decision.getClosedPeriod().getLastCommits());
        Assertions.assertEquals(Map.of(4L, 8L, 5L, 1L), decision.getPartitionVersions());
        Assertions.assertSame(job, table.getChangelogSwitchIntent());
        Assertions.assertTrue(table.hasChangelog());
        Assertions.assertNotNull(table.getPartition(4).getIndex(16));

        JournalEntity persisted = new JournalEntity();
        persisted.readFields(new DataInputStream(new ByteArrayInputStream(encoded.get().getBinaryData())));
        Assertions.assertEquals(OperationType.OP_CHANGELOG_SWITCH_INTENT, persisted.getOpCode());
        EditLog.loadJournal(env, 1L, persisted);
        long epoch = table.getChangelogPlanEpoch();
        EditLog.loadJournal(env, 2L, persisted);
        Assertions.assertEquals(epoch, table.getChangelogPlanEpoch());
        Assertions.assertFalse(table.hasChangelog());
        Assertions.assertEquals(10, table.getChangelogConfig().getTtlSeconds());
        Assertions.assertEquals(9, table.getChangelogConfig().getConfigVersion());
        Assertions.assertEquals(boundary, table.getRetiredChangelogPeriod(0).getClosedPeriod().getEndTso());
        Assertions.assertNull(table.getPartition(4).getIndex(16));
        Assertions.assertNotNull(table.getPartition(4).getIndex(3));
    }

    @Test
    void stalledClockAndTtlExtendedAtTheCutRejectTheDecision() throws Exception {
        commit(4, 8, EXPIRED);
        ChangelogSwitchInfo job = installDisable();
        ChangelogDisableCheck before = check();
        Mockito.when(clock.getTSO()).thenReturn(NOW, NOW, NOW).thenAnswer(call -> {
            Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            try {
                ChangelogConfig extended = new ChangelogConfig(table.getChangelogConfig());
                extended.setTtlSeconds(11);
                table.setChangelogConfig(extended);
            } finally {
                table.writeUnlock();
            }
            return NOW + 1;
        });
        try (MockedStatic<ChangelogDisableCheck> proof = Mockito.mockStatic(
                ChangelogDisableCheck.class, Mockito.CALLS_REAL_METHODS)) {
            proof.when(() -> ChangelogDisableCheck.externalConsumers(env, db, table))
                    .thenReturn(ExternalConsumers.DETACHED);
            AnalysisException stalled = Assertions.assertThrows(AnalysisException.class,
                    () -> ChangelogDisableDecision.atCommit(before, env, db, table, job));
            Assertions.assertTrue(stalled.getMessage().contains("advancing"), stalled.getMessage());
            AnalysisException changed = Assertions.assertThrows(AnalysisException.class,
                    () -> ChangelogDisableDecision.atCommit(before, env, db, table, job));
            Assertions.assertTrue(changed.getMessage().contains("retention changed"), changed.getMessage());
        }
        Assertions.assertEquals(11, table.getChangelogConfig().getTtlSeconds());
        Assertions.assertSame(job, table.getChangelogSwitchIntent());
        Assertions.assertTrue(table.hasChangelog());
    }

    @Test
    void lostExternalEvidenceAndLateStreamBlockDecision() throws Exception {
        ChangelogSwitchInfo job = installDisable();
        Database other = new Database(8, "consumers");
        Mockito.when(env.getInternalCatalog().getDbs()).thenReturn(List.of(db, other));
        OlapTableStream stream = sourceStream();
        ChangelogDisableCheck before = check();
        Mockito.when(clock.getTSO()).thenReturn(NOW, NOW + 1, NOW + 2, NOW + 3);
        try (MockedStatic<ChangelogDisableCheck> proof = Mockito.mockStatic(
                ChangelogDisableCheck.class, Mockito.CALLS_REAL_METHODS)) {
            proof.when(() -> ChangelogDisableCheck.externalConsumers(env, db, table))
                    .thenReturn(ExternalConsumers.DETACHED, ExternalConsumers.UNKNOWN, ExternalConsumers.DETACHED)
                    .thenAnswer(call -> {
                        Assertions.assertTrue(other.registerTable(stream));
                        return ExternalConsumers.DETACHED;
                    });
            AnalysisException unknown = Assertions.assertThrows(AnalysisException.class,
                    () -> ChangelogDisableDecision.atCommit(before, env, db, table, job));
            Assertions.assertTrue(unknown.getMessage().contains("external changelog consumers"), unknown.getMessage());
            AnalysisException changed = Assertions.assertThrows(AnalysisException.class,
                    () -> ChangelogDisableDecision.atCommit(before, env, db, table, job));
            Assertions.assertTrue(changed.getMessage().contains("Consumer registration changed"), changed.getMessage());
        }
        Assertions.assertSame(stream, other.getTableNullable(stream.getId()));
        Assertions.assertSame(job, table.getChangelogSwitchIntent());
        Assertions.assertTrue(table.hasChangelog());
    }

    @Test
    void lateGroupWriteAndCancelledJobCannotProduceDecision() throws Exception {
        ChangelogSwitchInfo job = installDisable();
        ChangelogDisableCheck before = check();
        Mockito.when(clock.getTSO()).thenReturn(NOW, NOW + 1, NOW + 2, NOW + 3);
        try (MockedStatic<ChangelogDisableCheck> proof = Mockito.mockStatic(
                ChangelogDisableCheck.class, Mockito.CALLS_REAL_METHODS)) {
            proof.when(() -> ChangelogDisableCheck.externalConsumers(env, db, table))
                    .thenReturn(ExternalConsumers.DETACHED).thenAnswer(call -> {
                        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
                            current.when(Env::getCurrentGlobalTransactionMgr).thenReturn(transactions);
                            ChangelogWritePlan.observeGroupPlan(1);
                        }
                        return ExternalConsumers.DETACHED;
                    }).thenReturn(ExternalConsumers.DETACHED);
            AnalysisException writer = Assertions.assertThrows(AnalysisException.class,
                    () -> ChangelogDisableDecision.atCommit(before, env, db, table, job));
            Assertions.assertTrue(writer.getMessage().contains("transaction activity"), writer.getMessage());
            env.replayChangelogSwitchIntent(job.cancelled());
            AnalysisException stale = Assertions.assertThrows(AnalysisException.class,
                    () -> ChangelogDisableDecision.atCommit(before, env, db, table, job));
            Assertions.assertTrue(stale.getMessage().contains("stale changelog disable"), stale.getMessage());
        }
        Assertions.assertTrue(table.hasChangelog());
    }

    private void advanceDuringRegistration() throws Exception {
        CompletableFuture.runAsync(() -> {
            Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            try {
                commit(4, 2, EXPIRED);
            } finally {
                table.writeUnlock();
            }
        }).get(5, TimeUnit.SECONDS);
    }

    @Test
    void expiredPartitionAdvanceDuringFinalRegistrationVetoesDisable() throws Exception {
        ChangelogDisableCheck before = check();
        Mockito.when(db.getConsumerRegistrationVersion()).thenReturn(0L, 0L, 0L).thenAnswer(call -> {
            advanceDuringRegistration();
            return 0L;
        }).thenReturn(0L);
        AnalysisException stale = Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
        Assertions.assertTrue(stale.getMessage().contains("state changed since preflight"), stale.getMessage());
        Assertions.assertEquals(2L, table.getPartition(4).getVisibleVersion());
        Assertions.assertTrue(table.hasChangelog());
        check().recheck(env, db, table, ExternalConsumers.DETACHED);
    }

    @Test
    void expiredPartitionAdvanceAfterEncodingVetoesDisable() throws Exception {
        rejectDuringEncoding(() -> {
            Mockito.when(db.getConsumerRegistrationVersion()).thenReturn(0L, 0L).thenAnswer(call -> {
                advanceDuringRegistration();
                return 0L;
            }).thenReturn(0L);
        }, ExternalConsumers.DETACHED, "state changed since preflight");
        Assertions.assertEquals(2L, table.getPartition(4).getVisibleVersion());
    }

    @Test
    void businessVersionAdvanceAfterFinalSourceScanInvalidatesEncodedDecision() throws Exception {
        long next = table.getNextVersion();
        rejectAfterFinalSourceScan(() -> table.updateVisibleVersionAndTime(next, 123457),
                "table version changed during disable");
        Assertions.assertTrue(table.getNextVersion() > next);
    }

    @Test
    void newPartitionWithUnknownHistoryAfterFinalScanInvalidatesEncodedDecision() throws Exception {
        commit(4, 2, EXPIRED);
        long next = table.getNextVersion();
        Partition added = emptyPartition(6);
        // A non-initial version has no proof that the companion is empty.
        added.updateVisibleVersion(2);
        added.setNextVersion(3);
        rejectAfterFinalSourceScan(() -> table.addPartition(added), "partition set changed during disable");
        Assertions.assertEquals(next, table.getNextVersion());
        Assertions.assertSame(added, table.getPartition(6));
        AnalysisException unknown = Assertions.assertThrows(AnalysisException.class, this::check);
        Assertions.assertTrue(unknown.getMessage().contains("last changelog commit for partition 6"),
                unknown.getMessage());
    }

    @Test
    void tempPartitionAfterFinalScanInvalidatesEncodedDecisionWithoutTopologyChange() throws Exception {
        long topology = table.getPartitionTopologyVersion();
        long next = table.getNextVersion();
        Partition temporary = emptyPartition(6);
        rejectAfterFinalSourceScan(() -> table.addTempPartition(temporary), "partition set changed during disable");
        Assertions.assertEquals(next, table.getNextVersion());
        Assertions.assertEquals(topology, table.getPartitionTopologyVersion());
        Assertions.assertTrue(table.existTempPartitions());
    }

    @Test
    void retainedChangeAtSamePartitionVersionAfterFinalScanVetoesDisable() throws Exception {
        commit(4, 2, EXPIRED);
        long next = table.getNextVersion();
        rejectAfterFinalSourceScan(() -> commit(4, 2, LIVE), "partition history changed during disable");
        Assertions.assertEquals(next, table.getNextVersion());
        Assertions.assertEquals(2, table.getPartition(4).getVisibleVersion());
        Assertions.assertEquals(LIVE, table.getPartition(4).getTso().longValue());
    }

    @Test
    void liveTimestampBehindFirstEmptyMarkerVetoesDisable() throws Exception {
        changeEmptyTimestampAfterScan(4, LIVE);
    }

    @Test
    void invalidTimestampBehindSecondEmptyMarkerVetoesDisable() throws Exception {
        changeEmptyTimestampAfterScan(5, 0);
    }

    private void changeEmptyTimestampAfterScan(long id, long tso) throws Exception {
        Partition partition = table.getPartition(id);
        long version = partition.getVisibleVersion();
        long next = table.getNextVersion();
        Assertions.assertTrue(partition.hasEmptyChangelogPeriod(0));
        rejectAfterFinalSourceScan(() -> {
            partition.setVisibleVersionAndTime(version, partition.getVisibleVersionTime(), tso);
            partition.recordEmptyChangelogPeriod(0, version);
        }, "partition history changed during disable");
        Assertions.assertEquals(tso, partition.getTso().longValue());
        Assertions.assertTrue(partition.hasEmptyChangelogPeriod(0));
        Assertions.assertEquals(next, table.getNextVersion());
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogDisableCheck.inspect(1, table, NOW));
    }

    @Test
    void committedButInvisiblePartitionAfterFinalScanVetoesDisable() throws Exception {
        commit(4, 2, EXPIRED);
        long next = table.getNextVersion();
        var partition = table.getPartition(4);
        rejectAfterFinalSourceScan(() -> partition.setNextVersion(4), "partition history changed during disable");
        Assertions.assertEquals(next, table.getNextVersion());
        Assertions.assertEquals(3, partition.getCommittedVersion());
        Assertions.assertEquals(2, partition.getVisibleVersion());
    }

    @Test
    void restoringBaseIdAfterRetentionScanVetoesClose() throws Exception {
        var index = table.getPartition(4).getBaseIndex();
        rejectAfterFinalSourceScan(() -> index.setIdForRestore(33), "partition history changed during disable");
        Assertions.assertSame(index, table.getPartition(4).getBaseIndex());
    }

    @Test
    void restoringCompanionIdAfterRetentionScanVetoesClose() throws Exception {
        var index = table.getPartition(5).getIndex(16);
        rejectAfterFinalSourceScan(() -> index.setIdForRestore(36), "partition history changed during disable");
        Assertions.assertSame(index, table.getPartition(5).getIndex(16));
    }

    @Test
    void restoringPartitionIdAfterRetentionScanVetoesClose() throws Exception {
        var part = table.getPartition(4);
        rejectAfterFinalSourceScan(() -> part.setIdForRestore(34), "partition history changed during disable");
        Assertions.assertSame(part, table.getPartition(4));
    }

    @Test
    void changingCompanionRoleAfterRetentionScanVetoesClose() throws Exception {
        var index = table.getPartition(4).getIndex(16);
        rejectAfterFinalSourceScan(() -> index.setIsChangelog(false), "partition history changed during disable");
    }

    @Test
    void companionCannotAlsoServeAsTheBaseAtPreflight() throws Exception {
        var base = table.getPartition(5).getBaseIndex();
        base.setIsChangelog(true);
        var rejected = Assertions.assertThrows(AnalysisException.class, this::check);
        Assertions.assertTrue(rejected.getMessage().contains("base index for partition 5"), rejected.getMessage());
        base.setIsChangelog(false);
        Assertions.assertNotNull(check());
    }

    @Test
    void changingBaseRoleAfterRetentionScanVetoesClose() throws Exception {
        var base = table.getPartition(5).getBaseIndex();
        rejectAfterFinalSourceScan(() -> base.setIsChangelog(true), "partition history changed during disable");
    }

    private void rejectAfterFinalSourceScan(Executable change, String reason) throws Exception {
        table = Mockito.spy(table);
        Mockito.when(db.getTableNullable(2L)).thenReturn(table);
        Mockito.when(db.getTables()).thenReturn(List.of(table));
        rejectDuringEncoding(() -> {
            // Arm the writer on the last registration pass after encoding. Let the
            // final source scan read the old version and release its lock first.
            Mockito.when(db.getConsumerRegistrationVersion()).thenReturn(0L, 0L).thenAnswer(call -> {
                Mockito.doAnswer(unlock -> {
                    unlock.callRealMethod();
                    Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                    try {
                        change.execute();
                    } finally {
                        table.writeUnlock();
                    }
                    return null;
                }).doCallRealMethod().when(table).readUnlock();
                return 0L;
            }).thenReturn(0L);
        }, ExternalConsumers.DETACHED, reason);
    }

    @Test
    void businessVersionOrExpiredWriteDuringLastRegistrationReadInvalidatesCheck() throws Exception {
        ChangelogDisableCheck before = check();
        Mockito.when(db.getConsumerRegistrationVersion()).thenReturn(0L, 0L).thenAnswer(call -> {
            Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            try {
                commit(4, 2, EXPIRED);
            } finally {
                table.writeUnlock();
            }
            return 0L;
        }).thenReturn(0L);
        Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
        ChangelogDisableCheck after = check();
        table.updateVisibleVersionAndTime(table.getNextVersion(), 123457);
        Assertions.assertThrows(AnalysisException.class,
                () -> after.recheck(env, db, table, ExternalConsumers.DETACHED));
        Assertions.assertEquals(2, table.getPartition(4).getVisibleVersion());
        Assertions.assertTrue(table.hasChangelog());
    }

    @Test
    void preflightYieldsDuringTheFirstEmptyPartition() throws Exception {
        checkRetentionContention(1, false);
    }

    @Test
    void frozenDisableVersionsDoNotHoldTheSourceLock() throws Exception {
        var job = installDisable();
        var reads = new AtomicInteger();
        Map<Long, Long> versions = new java.util.HashMap<>(job.getPartitionVersions()) {
            @Override
            public Long get(Object key) {
                if (reads.incrementAndGet() == 1) {
                    boolean acquired = CompletableFuture.supplyAsync(() -> {
                        if (!table.tryWriteLock(0, TimeUnit.MILLISECONDS)) {
                            return false;
                        }
                        table.writeUnlock();
                        return true;
                    }).orTimeout(5, TimeUnit.SECONDS).join();
                    Assertions.assertTrue(acquired, "disable version comparison blocked a writer");
                }
                return super.get(key);
            }
        };
        Deencapsulation.setField(job, "partitionVersions", versions);
        Mockito.when(clock.getTSO()).thenReturn(NOW, NOW, NOW + 1, NOW + 2, NOW + 3, NOW + 4);
        try (MockedStatic<ChangelogDisableCheck> proof = Mockito.mockStatic(
                ChangelogDisableCheck.class, Mockito.CALLS_REAL_METHODS)) {
            proof.when(() -> ChangelogDisableCheck.externalConsumers(env, db, table))
                    .thenReturn(ExternalConsumers.DETACHED);
            var preflight = check();
            Assertions.assertNotNull(preflight.recheckForCommit(env, db, table, job));
            Assertions.assertTrue(reads.get() >= versions.size());
            versions.put(4L, 999L);
            var stale = Assertions.assertThrows(AnalysisException.class,
                    () -> preflight.recheckForCommit(env, db, table, job));
            Assertions.assertTrue(stale.getMessage().contains("stale changelog disable"), stale.getMessage());
        }
        Assertions.assertTrue(table.hasChangelog());
        Assertions.assertSame(job, table.getChangelogSwitchIntent());
    }

    @Test
    void finalRetentionSweepYieldsWithoutRetiringAnything() throws Exception {
        checkRetentionContention(4, false);
    }

    @Test
    void replayDoesNotDependOnQueuedWritersDuringRetentionSweep() throws Exception {
        checkRetentionContention(1, true);
    }

    private void checkRetentionContention(int at, boolean replay) throws Exception {
        var decision = replay ? simulatedClose() : null;
        table = Mockito.spy(table);
        Mockito.when(db.getTableNullable(2L)).thenReturn(table);
        Mockito.when(db.getTables()).thenReturn(List.of(table));
        var first = Mockito.spy(table.getPartition(4));
        var last = Mockito.spy(table.getPartition(5));
        Mockito.doReturn(List.of(first, last)).when(table).getPartitions();
        AtomicInteger observed = new AtomicInteger();
        CompletableFuture<Void> writer = new CompletableFuture<>();
        Mockito.doAnswer(call -> {
            if (observed.incrementAndGet() == at) {
                CompletableFuture.runAsync(() -> {
                    table.writeLock();
                    table.writeUnlock();
                    writer.complete(null);
                });
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (!table.hasChangelogLockWaiters() && System.nanoTime() < until) {
                    Thread.yield();
                }
                Assertions.assertTrue(table.hasChangelogLockWaiters());
            }
            return call.callRealMethod();
        }).when(first).getTso();
        if (replay) {
            table.writeLock();
            try {
                Assertions.assertTrue(ChangelogDisableCheck.matchesReplay(table, decision));
            } finally {
                table.writeUnlock();
            }
        } else {
            AnalysisException busy = Assertions.assertThrows(AnalysisException.class,
                    () -> check().recheck(env, db, table, ExternalConsumers.DETACHED));
            Assertions.assertTrue(busy.getMessage().contains("retention scan deferred"), busy.getMessage());
        }
        writer.get(5, TimeUnit.SECONDS);
        Assertions.assertEquals(at, observed.get());
        Mockito.verify(last, Mockito.times(replay ? 1 : at - 1)).getTso();
        Assertions.assertTrue(table.hasChangelog());
        Assertions.assertNotNull(table.getPartition(4).getIndex(16));
        if (!replay) {
            check().recheck(env, db, table, ExternalConsumers.DETACHED);
        }
    }

    @Test
    void emptyAndExpiredPartitionsNeedNoPhysicalCleanup() throws Exception {
        check();
        commit(4, 8, EXPIRED);
        commit(5, 6, EXPIRED - 1);
        table.getPartition(4).getIndex(16).setRowCount(120);
        table.getPartition(4).getBaseIndex().setRowCount(9000);
        check().recheck(env, db, table, ExternalConsumers.DETACHED);
        Assertions.assertEquals(120, table.getPartition(4).getIndex(16).getRowCount());
        Assertions.assertEquals(9000, table.getPartition(4).getBaseIndex().getRowCount());
        Assertions.assertTrue(table.hasChangelog());
    }

    @Test
    void missingOrReplacedCompanionDoesNotProveAnEmptyPeriod() throws Exception {
        ChangelogDisableCheck first = check();
        table.getPartition(5).deleteRollupIndex(16);
        Assertions.assertThrows(AnalysisException.class, () -> first.recheck(env, db, table, ExternalConsumers.DETACHED));
        table.getPartition(5).createRollupIndex(new MaterializedIndex(16, MaterializedIndex.IndexState.NORMAL));
        Assertions.assertThrows(AnalysisException.class, this::check);
        table.setChangelogIndexMeta(null, "changes");
        Assertions.assertThrows(AnalysisException.class, this::check);
        Assertions.assertTrue(table.hasChangelog());
    }

    @Test
    void replacingEvenAnIdenticallyTaggedCompanionInvalidatesEmptyProof() throws Exception {
        ChangelogDisableCheck first = check();
        Partition partition = table.getPartition(5);
        partition.deleteRollupIndex(16);
        MaterializedIndex replacement = new MaterializedIndex(16, MaterializedIndex.IndexState.NORMAL);
        replacement.setIsChangelog(true);
        partition.createRollupIndex(replacement);
        Assertions.assertFalse(partition.hasEmptyChangelogPeriod(0));
        Assertions.assertThrows(AnalysisException.class, this::check);
        Assertions.assertThrows(AnalysisException.class, () -> first.recheck(env, db, table, ExternalConsumers.DETACHED));
        Assertions.assertTrue(table.hasChangelog());
    }

    @Test
    void overwritingVisibleCompanionCannotReuseEmptyProof() throws Exception {
        check();
        MaterializedIndex replacement = new MaterializedIndex(16, MaterializedIndex.IndexState.NORMAL);
        replacement.setIsChangelog(true);
        table.getPartition(4).createRollupIndex(replacement);
        Assertions.assertThrows(AnalysisException.class, this::check);
    }

    @Test
    void unrelatedRollupDoesNotInvalidateEmptyCompanion() throws Exception {
        Partition partition = table.getPartition(4);
        partition.createRollupIndex(new MaterializedIndex(22, MaterializedIndex.IndexState.NORMAL));
        partition.deleteRollupIndex(22);
        Assertions.assertTrue(partition.hasEmptyChangelogPeriod(0));
        check();
    }

    @Test
    void versionResetDoesNotRecreateEmptyProof() {
        commit(4, 9, LIVE);
        Partition partition = table.getPartition(4);
        partition.updateVisibleVersion(Partition.PARTITION_INIT_VERSION);
        partition.setNextVersion(Partition.PARTITION_INIT_VERSION + 1);
        Assertions.assertFalse(partition.hasEmptyChangelogPeriod(0));
        Assertions.assertThrows(AnalysisException.class, this::check);
        Assertions.assertTrue(table.hasChangelog());
    }

    private OlapTable restoredAfterExtension(String boundary) {
        table.setChangelogConfig(new ChangelogConfig(true, 20, false));
        commit(4, 8, EXPIRED);
        commit(5, 5, EXPIRED);
        JsonObject image = GsonUtils.GSON.toJsonTree(table).getAsJsonObject();
        image.addProperty("changelogPeriodId", 27);
        image.addProperty("changelogPeriodStartTso", EXPIRED - 1);
        image.getAsJsonObject("tp").getAsJsonObject("properties")
                .addProperty(TableProperty.CHANGELOG_EXPIRED_THROUGH, boundary);
        return GsonUtils.GSON.fromJson(image, OlapTable.class);
    }

    @Test
    void restoredLongerRetentionCannotReviveExpiredRecordsDuringDisable() throws Exception {
        OlapTable restored = restoredAfterExtension(Long.toString(EXPIRED));
        Assertions.assertDoesNotThrow(() -> ChangelogDisableCheck.inspect(1, restored, NOW));
        Mockito.when(db.getTableNullable(2L)).thenReturn(restored);
        Mockito.when(db.getTables()).thenReturn(List.of(restored));
        var failure = Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogDisableCheck.check(env, db, restored, ExternalConsumers.UNKNOWN));
        Assertions.assertTrue(failure.getMessage().contains("external changelog consumers"), failure.getMessage());
        Assertions.assertTrue(restored.hasChangelog());
    }

    @Test
    void restoredExpirationCannotHideANewerCommit() {
        OlapTable restored = restoredAfterExtension(Long.toString(EXPIRED));
        restored.getPartition(5).setVisibleVersionAndTime(6, 123457, LIVE);
        restored.getPartition(5).setNextVersion(7);
        var failure = Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogDisableCheck.inspect(1, restored, NOW));
        Assertions.assertTrue(failure.getMessage().contains("still retained for partition 5"), failure.getMessage());
    }

    @Test
    void invalidRestoredExpirationIsNotAnExpiryProof() {
        OlapTable restored = restoredAfterExtension(Long.toString(EXPIRED));
        for (String invalid : List.of("x", "-1", Long.toString(NOW), Long.toString(NOW + 1))) {
            restored.getTableProperty().getProperties().put(TableProperty.CHANGELOG_EXPIRED_THROUGH, invalid);
            var error = Assertions.assertThrows(AnalysisException.class,
                    () -> ChangelogDisableCheck.inspect(1, restored, NOW));
            Assertions.assertTrue(error.getMessage().contains("expiration boundary"), error.getMessage());
        }
    }

    private void restoreBeforeExpiryReplay() throws Exception {
        table = restoredAfterExtension(Long.toString(EXPIRED));
        Mockito.when(db.getTableNullable(2L)).thenReturn(table);
        Mockito.when(db.getTables()).thenReturn(List.of(table));
    }

    @Test
    void encodedExpiryProofCannotSurviveABoundaryChangeWithTheSameTtl() throws Exception {
        restoreBeforeExpiryReplay();
        long advanced = TSOTimestamp.composeTimestamp(81000L, TSOTimestamp.MAX_LOGICAL_COUNTER);
        // Either cutoff would be sufficient on its own. Mixing the two observations is not.
        rejectDuringEncoding(() -> table.getTableProperty().getProperties().put(
                TableProperty.CHANGELOG_EXPIRED_THROUGH, Long.toString(advanced)),
                ExternalConsumers.DETACHED, "expiration boundary changed");
        Assertions.assertNull(table.getRetiredChangelogPeriod(27));
        Assertions.assertEquals(20, table.getChangelogConfig().getTtlSeconds());
    }

    @Test
    void replayChecksThePersistedExpiryFrontierWithoutConsultingTheClock() throws Exception {
        restoreBeforeExpiryReplay();
        ChangelogSwitchInfo decision = simulatedClose();
        Assertions.assertEquals(Map.of(4L, EXPIRED, 5L, EXPIRED), decision.getClosedPeriod().getLastCommits());
        ChangelogSwitchInfo durable = GsonUtils.GSON.fromJson(
                GsonUtils.GSON.toJson(decision), ChangelogSwitchInfo.class);
        Mockito.clearInvocations(clock);
        env.replayChangelogSwitchIntent(durable);
        long epoch = table.getChangelogPlanEpoch();
        env.replayChangelogSwitchIntent(durable);
        Mockito.verifyNoInteractions(clock);
        Assertions.assertFalse(table.hasChangelog());
        Assertions.assertEquals(epoch, table.getChangelogPlanEpoch());
        Assertions.assertEquals(20, table.getChangelogConfig().getTtlSeconds());
        Assertions.assertNotNull(table.getRetiredChangelogPeriod(27));
        Assertions.assertNull(table.getPartition(4).getIndex(16));
        Assertions.assertNotNull(table.getPartition(4).getIndex(3));
    }

    @Test
    void replayCannotRetireWhenTheOnlyExpiryProofIsMissing() throws Exception {
        restoreBeforeExpiryReplay();
        ChangelogSwitchInfo decision = simulatedClose();
        table.getTableProperty().getProperties().remove(TableProperty.CHANGELOG_EXPIRED_THROUGH);
        env.replayChangelogSwitchIntent(decision);
        Assertions.assertTrue(table.hasChangelog());
        Assertions.assertNull(table.getRetiredChangelogPeriod(27));
        Assertions.assertNotNull(table.getPartition(4).getIndex(16));
        Assertions.assertNotNull(table.getPartition(5).getIndex(16));
    }

    @Test
    void replayCannotRetireWhenThePersistedExpiryFrontierIsInTheFuture() throws Exception {
        restoreBeforeExpiryReplay();
        ChangelogSwitchInfo decision = simulatedClose();
        table.getTableProperty().getProperties().put(TableProperty.CHANGELOG_EXPIRED_THROUGH,
                Long.toString(TSOTimestamp.nextTso(decision.getClosedPeriod().getEndTso())));
        env.replayChangelogSwitchIntent(decision);
        Assertions.assertTrue(table.hasChangelog());
        Assertions.assertNull(table.getRetiredChangelogPeriod(27));
        Assertions.assertNotNull(table.getPartition(4).getIndex(16));
        Assertions.assertNotNull(table.getPartition(5).getIndex(16));
    }

    @Test
    void missingStoredTtlCannotShortenRetentionOnRestore() throws Exception {
        table.setChangelogConfig(new ChangelogConfig(true, 172800, false));
        commit(4, 8, EXPIRED);
        commit(5, 5, EXPIRED);
        JsonObject image = GsonUtils.GSON.toJsonTree(table).getAsJsonObject();
        image.addProperty("changelogPeriodId", 27);
        image.addProperty("changelogPeriodStartTso", EXPIRED - 1);
        long now = TSOTimestamp.composeTimestamp(80000L + 36 * 3600000L, 15);
        OlapTable original = GsonUtils.GSON.fromJson(image.deepCopy(), OlapTable.class);
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogDisableCheck.inspect(1, original, now));

        var properties = image.getAsJsonObject("tp").getAsJsonObject("properties");
        String key = PropertyAnalyzer.PROPERTIES_CHANGELOG_TTL_SECONDS;
        Assertions.assertEquals("172800", properties.remove(key).getAsString());
        OlapTable restored = GsonUtils.GSON.fromJson(image.deepCopy(), OlapTable.class);
        Assertions.assertEquals(ChangelogConfig.TTL_SECONDS, restored.getChangelogConfig().getTtlSeconds());
        properties.addProperty(key, Long.toString(ChangelogConfig.TTL_SECONDS));
        OlapTable explicit = GsonUtils.GSON.fromJson(image, OlapTable.class);
        ChangelogDisableCheck.inspect(1, explicit, now);
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogDisableCheck.inspect(1, restored, now));
        explicit.getTableProperty().getProperties().put(key, "172800");
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogDisableCheck.inspect(1, explicit, now));
    }

    @Test
    void activationWithoutSubsequentWritesSurvivesImageReload() throws Exception {
        commit(4, 8, EXPIRED);
        commit(5, 5, -1);
        JsonObject image = GsonUtils.GSON.toJsonTree(table).getAsJsonObject();
        image.addProperty("changelogPeriodId", 27);
        image.addProperty("changelogPeriodStartTso", LIVE);
        OlapTable reopened = GsonUtils.GSON.fromJson(image, OlapTable.class);
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogDisableCheck.inspect(1, reopened, NOW));
        for (Partition partition : reopened.getPartitions()) {
            partition.recordEmptyChangelogPeriod(27, partition.getVisibleVersion());
        }
        OlapTable restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(reopened), OlapTable.class);
        ChangelogDisableCheck.inspect(1, restored, NOW);
        Partition changed = restored.getPartition(4);
        changed.setVisibleVersionAndTime(9, 12345, LIVE);
        changed.setNextVersion(10);
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogDisableCheck.inspect(1, restored, NOW));
        Assertions.assertFalse(changed.hasEmptyChangelogPeriod(27));
    }

    @Test
    void legacyOrMissingProofAndUnsettledActivationFailClosed() {
        Partition partition = table.getPartition(4);
        partition.updateVersionForRestore(1);
        Assertions.assertThrows(AnalysisException.class, this::check);
        partition.setNextVersion(3);
        Assertions.assertThrows(IllegalStateException.class, () -> partition.recordEmptyChangelogPeriod(10, 1));
    }

    @Test
    void oneLivePartitionRejectsRepeatedAttemptsEvenWithZeroRows() {
        commit(4, 9, EXPIRED);
        commit(5, 2, LIVE);
        for (int i = 0; i < 3; i++) {
            AnalysisException failure = Assertions.assertThrows(AnalysisException.class, this::check);
            Assertions.assertTrue(failure.getMessage().contains("partition 5"));
            Assertions.assertTrue(table.hasChangelog());
            Assertions.assertEquals(10, table.getChangelogConfig().getTtlSeconds());
        }
    }

    @Test
    void unknownTimeVersionOrLeaderCannotAuthorizeDisable() {
        for (long tso : new long[] {-1, 0, NOW + 1, Long.MAX_VALUE}) {
            commit(4, 2, tso);
            Assertions.assertThrows(AnalysisException.class, this::check);
        }
        commit(4, 2, EXPIRED);
        table.getPartition(4).setNextVersion(4);
        Assertions.assertThrows(AnalysisException.class, this::check);
        table.getPartition(4).setNextVersion(3);
        Mockito.when(clock.getTSO()).thenThrow(new IllegalStateException("uncalibrated"));
        Assertions.assertThrows(AnalysisException.class, this::check);
    }

    @Test
    void ttlOverflowDoesNotExpireHistory() {
        commit(4, 2, EXPIRED);
        table.setChangelogConfig(new ChangelogConfig(true, Long.MAX_VALUE, false));
        Assertions.assertThrows(AnalysisException.class, this::check);
        table.setChangelogConfig(new ChangelogConfig(true, 0, false));
        Assertions.assertThrows(AnalysisException.class, this::check);
    }

    @Test
    void externalConsumersMustBeProvenDetached() throws Exception {
        commit(4, 2, EXPIRED);
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogDisableCheck.preflight(env, db, table));
        ChangelogDisableCheck before = check();
        for (ExternalConsumers state : List.of(ExternalConsumers.ACTIVE, ExternalConsumers.UNKNOWN)) {
            Assertions.assertThrows(AnalysisException.class, () -> before.recheck(env, db, table, state));
        }
        Assertions.assertTrue(table.hasChangelog());
    }

    @Test
    void newTableStreamAndInFlightTransactionInvalidateEarlierCheck() throws Exception {
        ChangelogDisableCheck before = check();
        TransactionState load = Mockito.mock(TransactionState.class);
        Mockito.when(load.getTableIdList()).thenReturn(List.of(2L));
        Mockito.when(load.getTransactionStatus()).thenReturn(TransactionStatus.COMMITTED);
        Mockito.when(load.getSourceType()).thenReturn(LoadJobSourceType.FRONTEND);
        Mockito.when(transactions.getUnFinishedPreviousLoad(Long.MAX_VALUE, 1, List.of())).thenReturn(List.of(load));
        Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
        Mockito.when(transactions.getUnFinishedPreviousLoad(Long.MAX_VALUE, 1, List.of())).thenReturn(List.of());
        OlapTableStream stream = Mockito.mock(OlapTableStream.class);
        TableStreamBaseTableInfo base = Mockito.mock(TableStreamBaseTableInfo.class);
        Mockito.when(stream.getBaseTableInfo()).thenReturn(base);
        Mockito.when(base.isInternalTable()).thenReturn(true);
        Mockito.when(base.getDbId()).thenReturn(1L);
        Mockito.when(base.getTableId()).thenReturn(2L);
        Mockito.when(db.getTables()).thenReturn(List.of(table, stream));
        Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
        Mockito.when(db.getTables()).thenReturn(List.of(table));
        check();
    }

    @Test
    void writerCanCommitDuringDependencyScanAndInvalidatePreflight() throws Exception {
        Mockito.when(db.getTables()).thenAnswer(invocation -> {
            // The dependency scan must not retain the source table lock.
            CompletableFuture.runAsync(() -> {
                table.writeLock();
                try {
                    commit(4, 2, LIVE);
                } finally {
                    table.writeUnlock();
                }
            }).get(5, TimeUnit.SECONDS);
            return List.of(table);
        });
        ChangelogDisableCheck stale = check();
        Assertions.assertEquals(2, table.getPartition(4).getVisibleVersion());
        AnalysisException failure = Assertions.assertThrows(AnalysisException.class,
                () -> stale.recheck(env, db, table, ExternalConsumers.DETACHED));
        Assertions.assertTrue(failure.getMessage().contains("still retained"));
        Assertions.assertTrue(table.hasChangelog());
        Assertions.assertEquals(10, table.getChangelogConfig().getTtlSeconds());
    }

    @Test
    void writerCanCommitDuringFinalScanAndPreventDisable() throws Exception {
        ChangelogDisableCheck before = check();
        Mockito.when(db.getTables()).thenAnswer(invocation -> {
            CompletableFuture.runAsync(() -> {
                table.writeLock();
                try {
                    commit(4, 2, LIVE);
                } finally {
                    table.writeUnlock();
                }
            }).get(5, TimeUnit.SECONDS);
            return List.of(table);
        });
        AnalysisException failure = Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
        Assertions.assertTrue(failure.getMessage().contains("still retained"));
        Assertions.assertEquals(2, table.getPartition(4).getVisibleVersion());
        Assertions.assertTrue(table.hasChangelog());
    }

    @Test
    void leaderLossDuringFinalScanInvalidatesDecision() throws Exception {
        ChangelogDisableCheck before = check();
        Mockito.when(db.getTables()).thenAnswer(invocation -> {
            Mockito.when(env.isMaster()).thenReturn(false);
            return List.of(table);
        });
        Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
    }

    @Test
    void consumerDatabaseDropIsUnknownEvenWhenBothScansSeeTheSameRemainingDatabase() throws Exception {
        InternalCatalog catalog = env.getInternalCatalog();
        ChangelogDisableCheck prior = check();
        Mockito.when(catalog.getConsumerDbDropVersion()).thenReturn(-1L);
        AnalysisException pending = Assertions.assertThrows(AnalysisException.class, this::check);
        Assertions.assertTrue(pending.getMessage().contains("unresolved database drop"));
        Mockito.when(catalog.getConsumerDbDropVersion()).thenReturn(1L);
        Assertions.assertThrows(AnalysisException.class,
                () -> prior.recheck(env, db, table, ExternalConsumers.DETACHED));
        check().recheck(env, db, table, ExternalConsumers.DETACHED);
    }

    @Test
    void newLeaderEpochInvalidatesPreflightEvenWhenReadyAgain() throws Exception {
        Mockito.when(env.getEpoch()).thenReturn(7L);
        ChangelogDisableCheck prior = check();
        Mockito.when(env.getEpoch()).thenReturn(8L);
        Assertions.assertThrows(AnalysisException.class,
                () -> prior.recheck(env, db, table, ExternalConsumers.DETACHED));
        check().recheck(env, db, table, ExternalConsumers.DETACHED);
    }

    @Test
    void databaseReplacementDuringFinalScanInvalidatesDecision() throws Exception {
        ChangelogDisableCheck before = check();
        Database replacement = Mockito.mock(Database.class);
        Mockito.when(replacement.getId()).thenReturn(1L);
        Mockito.when(db.getTables()).thenAnswer(invocation -> {
            Mockito.when(env.getInternalCatalog().getDbNullable(1L)).thenReturn(replacement);
            return List.of(table);
        });
        Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
    }

    @Test
    void companionReplacementCannotReuseExpiredEvidence() throws Exception {
        commit(4, 2, EXPIRED);
        ChangelogDisableCheck before = check();
        Partition partition = table.getPartition(4);
        MaterializedIndex replacement = new MaterializedIndex(16, MaterializedIndex.IndexState.NORMAL);
        replacement.setIsChangelog(true);
        partition.createRollupIndex(replacement);
        Assertions.assertSame(replacement, partition.getIndex(16));
        Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
    }

    @Test
    void streamRegisteredInAnotherDatabaseDuringLastTransactionScanPreventsDisable() throws Exception {
        Database other = new Database(8, "consumers");
        Mockito.when(env.getInternalCatalog().getDbs()).thenReturn(List.of(db, other));
        ChangelogDisableCheck before = check();
        OlapTableStream stream = Mockito.mock(OlapTableStream.class);
        TableStreamBaseTableInfo base = Mockito.mock(TableStreamBaseTableInfo.class);
        Mockito.when(stream.getId()).thenReturn(12L);
        Mockito.when(stream.getName()).thenReturn("late");
        Mockito.when(stream.getBaseTableInfo()).thenReturn(base);
        Mockito.when(base.isInternalTable()).thenReturn(true);
        Mockito.when(base.getDbId()).thenReturn(1L);
        Mockito.when(base.getTableId()).thenReturn(2L);
        Mockito.when(transactions.getUnFinishedPreviousLoad(Long.MAX_VALUE, 1, List.of()))
                .thenReturn(List.of()).thenReturn(List.of()).thenAnswer(invocation -> {
                    Assertions.assertTrue(other.registerTable(stream));
                    return List.of();
                });
        Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
        Assertions.assertSame(stream, other.getTableNullable(12L));
        Assertions.assertTrue(table.hasChangelog());
        Assertions.assertEquals(10, table.getChangelogConfig().getTtlSeconds());
    }

    private OlapTableStream sourceStream() {
        InternalCatalog catalog = env.getInternalCatalog();
        Mockito.when(db.getCatalog()).thenReturn(catalog);
        Mockito.when(catalog.getId()).thenReturn(InternalCatalog.INTERNAL_CATALOG_ID);
        OlapTable base = Mockito.spy(table);
        Mockito.doReturn(db).when(base).getDatabase();
        return new OlapTableStream(12L, "late", base);
    }

    @Test
    void streamAddedToAnAlreadyVerifiedDatabaseInvalidatesDisable() throws Exception {
        rejectStreamDuringRegistrationRead(2);
    }

    @Test
    void streamAddedWhileFinishingLastDatabaseCheckInvalidatesDisable() throws Exception {
        rejectStreamDuringRegistrationRead(3);
    }

    @Test
    void streamCreatedBehindLastConsumerSampleInvalidatesDisable() throws Exception {
        rejectStreamDuringRegistrationRead(4);
    }

    private void rejectStreamDuringRegistrationRead(int sample) throws Exception {
        Database other = new Database(8, "consumers");
        Mockito.when(env.getInternalCatalog().getDbs()).thenReturn(List.of(other, db));
        OlapTableStream stream = sourceStream();
        ChangelogDisableCheck before = check();
        EditLog log = Mockito.mock(EditLog.class);
        Mockito.when(env.getEditLog()).thenReturn(log);
        TableStreamManager streams = Mockito.mock(TableStreamManager.class);
        Mockito.when(env.getTableStreamManager()).thenReturn(streams);
        // The consumer DB precedes the source in each pass. Sample 1 captures the
        // baseline, 2 and 3 bracket the source check. Register after the consumer read.
        AtomicInteger reads = new AtomicInteger();
        Mockito.when(db.getConsumerRegistrationVersion()).thenAnswer(call -> {
            if (reads.incrementAndGet() != sample) {
                return 0L;
            }
            try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
                current.when(Env::getCurrentEnv).thenReturn(env);
                Assertions.assertTrue(other.createTableWithLock(stream, false, false).first);
            }
            return 0L;
        });

        AnalysisException stale = Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
        Assertions.assertTrue(stale.getMessage().contains("Consumer registration changed"), stale.getMessage());
        Mockito.verify(streams).addTableStream(stream);
        Mockito.verify(log).logCreateTable(Mockito.argThat(info ->
                info.getDbId() == other.getId() && info.getTable() == stream));
        Assertions.assertFalse(other.isWriteLocked());
        Assertions.assertSame(stream, other.getTableNullable(12L));
        AnalysisException active = Assertions.assertThrows(AnalysisException.class, this::check);
        Assertions.assertTrue(active.getMessage().contains("consumers.late"), active.getMessage());
        other.unregisterTable(12L);
        check().recheck(env, db, table, ExternalConsumers.DETACHED);
        Assertions.assertTrue(table.hasChangelog());
    }

    @Test
    void registerAndUnregisterDuringFinalIdentityCheckInvalidateEmptyScan() throws Exception {
        Database other = new Database(8, "consumers");
        Mockito.when(env.getInternalCatalog().getDbs()).thenReturn(List.of(db, other));
        OlapTableStream stream = sourceStream();
        ChangelogDisableCheck before = check();
        long version = other.getConsumerRegistrationVersion();
        Mockito.when(db.getTableNullable(2L)).thenReturn(table).thenAnswer(call -> {
            Assertions.assertTrue(other.registerTable(stream));
            other.unregisterTable(12L);
            return table;
        }).thenReturn(table);

        AnalysisException stale = Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
        Assertions.assertTrue(stale.getMessage().contains("Consumer registration changed"), stale.getMessage());
        Assertions.assertTrue(other.getTables().isEmpty());
        Assertions.assertNotEquals(version, other.getConsumerRegistrationVersion());
        check().recheck(env, db, table, ExternalConsumers.DETACHED);
        AnalysisException unknown = Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogDisableCheck.preflight(env, db, table));
        Assertions.assertTrue(unknown.getMessage().contains("external changelog consumers"), unknown.getMessage());
        Assertions.assertEquals(10, table.getChangelogConfig().getTtlSeconds());
        Assertions.assertTrue(table.hasChangelog());
    }

    @Test
    void ivmRefreshDuringLastTransactionScanPreventsDisable() throws Exception {
        Database other = new Database(8, "consumers");
        MTMV mv = new MTMV();
        mv.setId(23);
        mv.getIvmInfo().setEnableIvm(true);
        BaseTableInfo unrelated = new BaseTableInfo(new TableNameInfo("other_catalog", "db", "items"));
        MTMVRelation original = new MTMVRelation(Set.of(unrelated), null, null, null, null);
        mv.setRelation(original);
        other.getIdToTableRef().put(mv.getId(), mv);
        Mockito.when(env.getInternalCatalog().getDbs()).thenReturn(List.of(db, other));
        long version = other.getConsumerRegistrationVersion();
        ChangelogDisableCheck before = check();
        before.recheck(env, db, table, ExternalConsumers.DETACHED);

        table.setQualifiedDbName("source");
        MTMVRelation refreshed = new MTMVRelation(Set.of(new BaseTableInfo(table, 1L)), null, null, null, null);
        Mockito.when(transactions.getUnFinishedPreviousLoad(Long.MAX_VALUE, 1, List.of()))
                .thenReturn(List.of()).thenReturn(List.of()).thenAnswer(invocation -> {
                    mv.setRelation(refreshed);
                    return List.of();
                });
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
        Assertions.assertTrue(error.getMessage().contains("IVM relation"), error.getMessage());
        Assertions.assertSame(refreshed, mv.getRelation());
        Assertions.assertEquals(version, other.getConsumerRegistrationVersion());
        Assertions.assertTrue(table.hasChangelog());
        Assertions.assertEquals(10, table.getChangelogConfig().getTtlSeconds());
        Mockito.doReturn(List.of()).when(transactions).getUnFinishedPreviousLoad(Long.MAX_VALUE, 1, List.of());
        Assertions.assertThrows(AnalysisException.class, this::check);
        mv.setRelation(original);
        check().recheck(env, db, table, ExternalConsumers.DETACHED);
    }

    @Test
    void baseViewChangedBeforeCommitSnapshotInvalidatesStoredIvmExpansion() throws Exception {
        Mockito.when(db.getFullName()).thenReturn("source");
        Mockito.when(db.getTableNullable("t")).thenReturn(table);
        Database other = Mockito.spy(new Database(8, "consumers"));
        InternalCatalog catalog = env.getInternalCatalog();
        Mockito.when(catalog.getName()).thenReturn(InternalCatalog.INTERNAL_CATALOG_NAME);
        Mockito.when(catalog.getDbs()).thenReturn(List.of(db, other));
        Mockito.doReturn(catalog).when(other).getCatalog();
        OlapTable items = new OlapTable(24, "items", table.getBaseSchema(), KeysType.DUP_KEYS,
                new SinglePartitionInfo(), new RandomDistributionInfo(1));
        Assertions.assertTrue(other.registerTable(items));
        View view = Mockito.spy(new View(25, "v", table.getBaseSchema()));
        Mockito.doReturn(other).when(view).getDatabase();
        view.setInlineViewDefWithSessionVariables("select k from consumers.items", Map.of());
        Assertions.assertTrue(other.registerTable(view));
        Set<BaseTableInfo> views = Set.of(new BaseTableInfo(view));
        Set<BaseTableInfo> bases = Set.of(new BaseTableInfo(items, other.getId()));
        MTMV mv = new MTMV();
        mv.setId(23);
        mv.setStatus(new MTMVStatus(MTMVState.NORMAL, null));
        mv.getIvmInfo().setEnableIvm(true);
        mv.setRelation(new MTMVRelation(bases, Set.of(), bases, views, views));
        other.getIdToTableRef().put(mv.getId(), mv);
        var job = installDisable();
        var before = check();
        long sequence = Database.getConsumerChangeSequence();

        // ALTER VIEW completes before recheckForCommit captures the MV generation.
        MTMVCacheManager cache = Mockito.mock(MTMVCacheManager.class);
        Mockito.when(env.getMtmvCacheManager()).thenReturn(cache);
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            view.setInlineViewDefWithSessionVariables("select k from source.t", Map.of());
            mv.processBaseViewChange("The base view has been updated: consumers.v");
        }
        Assertions.assertSame(bases, mv.getRelation().getBaseTables());
        Assertions.assertEquals(sequence, Database.getConsumerChangeSequence());
        Mockito.when(clock.getTSO()).thenReturn(NOW, NOW + 1, NOW + 2);
        try (MockedStatic<ChangelogDisableCheck> proof = Mockito.mockStatic(
                ChangelogDisableCheck.class, Mockito.CALLS_REAL_METHODS)) {
            proof.when(() -> ChangelogDisableCheck.externalConsumers(env, db, table))
                    .thenReturn(ExternalConsumers.DETACHED);
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> ChangelogDisableDecision.atCommit(before, env, db, table, job));
            Assertions.assertTrue(error.getMessage().contains("base view expansion"), error.getMessage());
        }
        Assertions.assertTrue(table.hasChangelog());
        Assertions.assertEquals(10, table.getChangelogConfig().getTtlSeconds());
        Assertions.assertSame(job, table.getChangelogSwitchIntent());

        // Once refreshed, the new expansion must identify the actual dependency.
        table.setQualifiedDbName("source");
        Set<BaseTableInfo> updated = Set.of(new BaseTableInfo(table, db.getId()));
        mv.setRelation(new MTMVRelation(updated, Set.of(), updated, views, views));
        mv.setStatus(new MTMVStatus(MTMVState.NORMAL, null));
        AnalysisException active = Assertions.assertThrows(AnalysisException.class, this::check);
        Assertions.assertTrue(active.getMessage().contains("depends on this table"), active.getMessage());
    }

    @Test
    void cacheInvalidationInvalidatesGuardEvenWithSameRelation() throws Exception {
        MTMV mv = new MTMV();
        mv.setId(23);
        mv.getIvmInfo().setEnableIvm(true);
        Database other = new Database(8, "consumers");
        other.getIdToTableRef().put(mv.getId(), mv);
        ChangelogDependencies.Registrations guard = new ChangelogDependencies.Registrations(List.of(other));
        MTMVCacheManager cache = Mockito.mock(MTMVCacheManager.class);
        Mockito.when(env.getMtmvCacheManager()).thenReturn(cache);
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            mv.invalidateRewriteCache();
        }
        Assertions.assertThrows(AnalysisException.class, () -> guard.verify(List.of(other)));
    }

    @Test
    void replayEnablingIvmDoesNotRequireNewRegistrationToInvalidateDisable() throws Exception {
        MTMV mv = new MTMV();
        mv.setId(23);
        Database other = new Database(8, "consumers");
        other.getIdToTableRef().put(mv.getId(), mv);
        long generation = other.getConsumerRegistrationVersion();
        ChangelogDependencies.Registrations guard = new ChangelogDependencies.Registrations(List.of(other));
        guard.verify(List.of(other));
        IvmInfo enabled = new IvmInfo();
        enabled.setEnableIvm(true);
        mv.alterIvmInfo(enabled);
        Assertions.assertEquals(generation, other.getConsumerRegistrationVersion());
        Assertions.assertThrows(AnalysisException.class, () -> guard.verify(List.of(other)));
    }

    @Test
    void busyIvmCannotSupplyAStableRelationVersion() throws Exception {
        MTMV mv = new MTMV();
        mv.setId(23);
        mv.getIvmInfo().setEnableIvm(true);
        Database other = new Database(8, "consumers");
        other.getIdToTableRef().put(mv.getId(), mv);
        ChangelogDependencies.Registrations guard = new ChangelogDependencies.Registrations(List.of(other));
        mv.writeMvLock();
        try {
            CompletableFuture.runAsync(() -> {
                Assertions.assertThrows(AnalysisException.class,
                        () -> new ChangelogDependencies.Registrations(List.of(other)));
                Assertions.assertThrows(AnalysisException.class, () -> guard.verify(List.of(other)));
            }).get(5, TimeUnit.SECONDS);
        } finally {
            mv.writeMvUnlock();
        }
        guard.verify(List.of(other));
    }

    @Test
    void streamRegisteredDuringTransactionRecheckPreventsDisable() throws Exception {
        ChangelogDisableCheck before = check();
        OlapTableStream stream = Mockito.mock(OlapTableStream.class);
        TableStreamBaseTableInfo base = Mockito.mock(TableStreamBaseTableInfo.class);
        Mockito.when(stream.getBaseTableInfo()).thenReturn(base);
        Mockito.when(base.isInternalTable()).thenReturn(true);
        Mockito.when(base.getDbId()).thenReturn(1L);
        Mockito.when(base.getTableId()).thenReturn(2L);
        Mockito.when(transactions.getUnFinishedPreviousLoad(Long.MAX_VALUE, 1, List.of()))
                .thenReturn(List.of()).thenAnswer(invocation -> {
                    Mockito.when(db.getTables()).thenReturn(List.of(table, stream));
                    return List.of();
                });
        Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
    }

    @Test
    void groupDispatchBeforeTransactionRegistrationPreventsDisable() throws Exception {
        ChangelogDisableCheck before = check();
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentGlobalTransactionMgr).thenReturn(transactions);
            try (ChangelogWritePlan.GroupDispatch dispatch = new ChangelogWritePlan.GroupDispatch(1)) {
                Assertions.assertThrows(AnalysisException.class,
                        () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
            }
            before.recheck(env, db, table, ExternalConsumers.DETACHED);
        }
    }

    @Test
    void groupPlanBetweenEmptyScansInvalidatesDisable() throws Exception {
        ChangelogDisableCheck before = check();
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentGlobalTransactionMgr).thenReturn(transactions);
            Mockito.when(db.getTables()).thenAnswer(call -> {
                ChangelogWritePlan.observeGroupPlan(1);
                return List.of(table);
            });
            Assertions.assertThrows(AnalysisException.class,
                    () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
        }
    }

    @Test
    void transactionManagerReplacementInvalidatesDisable() throws Exception {
        ChangelogDisableCheck before = check();
        GlobalTransactionMgr replacement = new GlobalTransactionMgr(env);
        replacement.addDatabaseTransactionMgr(1L);
        Mockito.when(db.getTables()).thenAnswer(call -> {
            Mockito.when(env.getGlobalTransactionMgr()).thenReturn(replacement);
            return List.of(table);
        });
        Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
    }

    @Test
    void missingDatabaseActivityCannotAuthorizeDisable() throws Exception {
        ChangelogDisableCheck before = check();
        Mockito.when(env.getGlobalTransactionMgr()).thenReturn(Mockito.mock(GlobalTransactionMgrIface.class));
        Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
    }

    @Test
    void pendingLoadDuringFinalScanInvalidatesDecision() throws Exception {
        ChangelogDisableCheck before = check();
        TransactionState load = Mockito.mock(TransactionState.class);
        Mockito.when(load.getTableIdList()).thenReturn(List.of(2L));
        Mockito.when(load.getTransactionStatus()).thenReturn(TransactionStatus.COMMITTED);
        Mockito.when(load.getSourceType()).thenReturn(LoadJobSourceType.FRONTEND);
        Mockito.when(db.getTables()).thenAnswer(invocation -> {
            Mockito.when(transactions.getUnFinishedPreviousLoad(Long.MAX_VALUE, 1, List.of()))
                    .thenReturn(List.of(load));
            return List.of(table);
        });
        Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
    }

    @Test
    void lateBoundStreamsMayStillAddTheSourceTable() throws Exception {
        TransactionState load = Mockito.mock(TransactionState.class);
        Mockito.when(transactions.getUnFinishedPreviousLoad(Long.MAX_VALUE, 1, List.of())).thenReturn(List.of(load));
        Mockito.when(load.getTableIdList()).thenReturn(List.of(99L));
        Mockito.when(load.getTransactionStatus()).thenReturn(TransactionStatus.PREPARE);
        for (LoadJobSourceType type : List.of(LoadJobSourceType.INSERT_STREAMING, LoadJobSourceType.BACKEND_STREAMING)) {
            Mockito.when(load.getSourceType()).thenReturn(type);
            Assertions.assertThrows(AnalysisException.class, this::check);
        }
        Mockito.when(load.getTransactionStatus()).thenReturn(TransactionStatus.COMMITTED);
        check();
        Mockito.when(load.getSourceType()).thenReturn(null);
        Assertions.assertThrows(AnalysisException.class, this::check);
        Mockito.when(load.getSourceType()).thenReturn(LoadJobSourceType.BACKEND_STREAMING);
        Mockito.when(load.getTableIdList()).thenReturn(List.of(-1L));
        Assertions.assertThrows(AnalysisException.class, this::check);
        Mockito.when(load.getTableIdList()).thenReturn(List.of());
        Assertions.assertThrows(AnalysisException.class, this::check);
        Assertions.assertTrue(table.hasChangelog());
    }

    private TransactionState unrelatedParent() {
        return new TransactionState(1, new ArrayList<>(List.of(99L)), 31L, "forwarded", null,
                LoadJobSourceType.FRONTEND,
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, 0, "localhost", 1),
                -1, 60000);
    }

    @Test
    void forwardedChildrenInvalidateParentOnlyExclusionEvenAfterReplay() throws Exception {
        TransactionState load = unrelatedParent();
        Mockito.when(transactions.getUnFinishedPreviousLoad(Long.MAX_VALUE, 1, List.of())).thenReturn(List.of(load));
        ChangelogDisableCheck before = check();
        load.setSubTxnIds(List.of(32L, 33L));
        load.setTransactionStatus(TransactionStatus.COMMITTED);
        TransactionState replay = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(load), TransactionState.class);
        Assertions.assertEquals(List.of(99L), replay.getTableIdList());
        Assertions.assertEquals(List.of(32L, 33L), replay.getSubTxnIds());
        Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
        Mockito.when(transactions.getUnFinishedPreviousLoad(Long.MAX_VALUE, 1, List.of())).thenReturn(List.of(replay));
        Assertions.assertThrows(AnalysisException.class, this::check);
        Mockito.when(transactions.getUnFinishedPreviousLoad(Long.MAX_VALUE, 1, List.of())).thenReturn(List.of());
        before.recheck(env, db, table, ExternalConsumers.DETACHED);
        Assertions.assertTrue(table.hasChangelog());
    }

    @Test
    void registeredWriterCanPrecedeForwardingTheChildList() throws Exception {
        TransactionState load = unrelatedParent();
        Mockito.when(transactions.getUnFinishedPreviousLoad(Long.MAX_VALUE, 1, List.of())).thenReturn(List.of(load));
        load.registerWriteSchema(31L, new TxnWriteSchemaSnapshot(99L, Map.of(100L, 1), Map.of(), false));
        ChangelogDisableCheck before = check();
        load.registerWriteSchema(32L, new TxnWriteSchemaSnapshot(2L, Map.of(3L, 7), Map.of(), false));
        Assertions.assertNull(load.getSubTxnIds());
        Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
        Assertions.assertTrue(table.hasChangelog());
    }

    @Test
    void databaseManagerSeesLateBindingBeforeTheTableFilterDoes() throws Exception {
        DatabaseTransactionMgr manager = new DatabaseTransactionMgr(1, env, null);
        Mockito.when(transactions.getUnFinishedPreviousLoad(Long.MAX_VALUE, 1, List.of()))
                .thenAnswer(call -> manager.getUnFinishedPreviousLoad(Long.MAX_VALUE, List.of()));
        ChangelogDisableCheck before = check();
        TransactionState load = Mockito.spy(new TransactionState(1, new ArrayList<>(List.of(99L)), 31L,
                "open-insert", null, LoadJobSourceType.INSERT_STREAMING,
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, 0, "localhost", 1),
                -1, 60000));
        // No global callback registry in this unit test. Use the real manager's
        // replay, table intersection, running transaction index and final removal.
        Mockito.doNothing().when(load).replaySetTransactionStatus();
        manager.replayUpsertTransactionState(load);
        Assertions.assertTrue(manager.isPreviousTransactionsFinished(31, List.of(2L)));
        Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
        load.addTableId(2L);
        Assertions.assertFalse(manager.isPreviousTransactionsFinished(31, List.of(2L)));
        Assertions.assertThrows(AnalysisException.class, this::check);
        load.setTransactionStatus(TransactionStatus.ABORTED);
        manager.replayUpsertTransactionState(load);
        before.recheck(env, db, table, ExternalConsumers.DETACHED);
        Assertions.assertTrue(table.hasChangelog());
    }

    @Test
    void lateChildDuringFinalCatalogCheckRequiresRetryAfterAbort() throws Exception {
        GlobalTransactionMgr manager = new GlobalTransactionMgr(env);
        manager.addDatabaseTransactionMgr(1L);
        Mockito.when(env.getGlobalTransactionMgr()).thenReturn(manager);
        TransactionState load = Mockito.spy(unrelatedParent());
        Mockito.doNothing().when(load).replaySetTransactionStatus();
        manager.replayUpsertTransactionState(load);
        ChangelogDisableCheck before = check();

        // The original guard, fresh snapshot and its verification precede the final catalog read.
        InternalCatalog catalog = env.getInternalCatalog();
        Mockito.when(catalog.getConsumerDbDropVersion()).thenReturn(0L, 0L, 0L).thenAnswer(call -> {
            load.registerWriteSchema(32L, new TxnWriteSchemaSnapshot(2L, Map.of(3L, 7), Map.of(), false));
            return 0L;
        }).thenReturn(0L);
        AnalysisException stale = Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
        Assertions.assertTrue(stale.getMessage().contains("stable transaction activity"), stale.getMessage());
        Assertions.assertEquals(List.of(99L), load.getTableIdList());
        Assertions.assertNotNull(load.getWriteSchema(32L, 2L));
        Assertions.assertThrows(AnalysisException.class, this::check);

        load.setTransactionStatus(TransactionStatus.ABORTED);
        manager.replayUpsertTransactionState(load);
        check().recheck(env, db, table, ExternalConsumers.DETACHED);
        Assertions.assertTrue(table.hasChangelog());
    }

    @Test
    void expiredVersionAdvanceDuringRegistrationCheckInvalidatesOldSnapshot() throws Exception {
        ChangelogDisableCheck before = check();
        Mockito.when(db.getConsumerRegistrationVersion()).thenReturn(0L).thenAnswer(call -> {
            Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            try {
                commit(4, 2, EXPIRED);
            } finally {
                table.writeUnlock();
            }
            return 0L;
        }).thenReturn(0L);

        AnalysisException stale = Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
        Assertions.assertTrue(stale.getMessage().contains("state changed since preflight"), stale.getMessage());
        Assertions.assertEquals(2, table.getPartition(4).getVisibleVersion());
        check().recheck(env, db, table, ExternalConsumers.DETACHED);
        Assertions.assertEquals(10, table.getChangelogConfig().getTtlSeconds());
        Assertions.assertTrue(table.hasChangelog());
    }

    @Test
    void ttlPublishedDuringFinalCatalogCheckInvalidatesExpiryWithoutTransaction() throws Exception {
        commit(4, 2, EXPIRED);
        ChangelogDisableCheck before = check();
        InternalCatalog catalog = env.getInternalCatalog();
        Mockito.when(catalog.getConsumerDbDropVersion()).thenReturn(0L, 0L, 0L).thenAnswer(call -> {
            Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            try {
                ChangelogConfig extended = new ChangelogConfig(table.getChangelogConfig());
                extended.setTtlSeconds(11);
                table.setChangelogConfig(extended);
            } finally {
                table.writeUnlock();
            }
            return 0L;
        }).thenReturn(0L);

        AnalysisException stale = Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
        Assertions.assertTrue(stale.getMessage().contains("retention changed"), stale.getMessage());
        Assertions.assertEquals(11, table.getChangelogConfig().getTtlSeconds());
        Assertions.assertThrows(AnalysisException.class, this::check);
    }

    private void publishRetention(ChangelogConfig config) {
        table.writeLock();
        try {
            env.updateChangelogConfig(db, table, config);
        } finally {
            table.writeUnlock();
        }
    }

    private void useRetentionJournal(EditLog log, OlapTable source) {
        Mockito.doCallRealMethod().when(env).setEditLog(log);
        env.setEditLog(log);
        Mockito.doCallRealMethod().when(env).updateChangelogConfig(
                Mockito.same(db), Mockito.same(source), Mockito.any(ChangelogConfig.class));
    }

    @Test
    void lastTtlReplyCannotReenableAReplayedClose() throws Exception {
        commit(4, 2, EXPIRED);
        rejectLateExtension(table, () -> {
            ChangelogSwitchInfo closed = simulatedClose();
            env.replayChangelogSwitchIntent(closed);
            Assertions.assertFalse(table.hasChangelog());
            Assertions.assertEquals(0, table.getChangelogPeriodId());
        });
        Assertions.assertFalse(table.hasChangelog());
        Assertions.assertEquals(10, table.getChangelogConfig().getTtlSeconds());
        Assertions.assertNotNull(table.getRetiredChangelogPeriod(0));
        Assertions.assertNull(table.getPartition(4).getIndex(16));
        Assertions.assertNull(table.getPartition(5).getIndex(16));
    }

    @Test
    void lastTtlReplyCannotChangeAReopenedPeriodWithTheSamePartitions() throws Exception {
        ChangelogTabletRegistryTest fixture = new ChangelogTabletRegistryTest();
        fixture.restorePreparedImage();
        OlapTable source = Deencapsulation.getField(fixture, "restored");
        Assertions.assertEquals(101, source.getChangelogPeriodId());
        rejectLateExtension(source, () -> Deencapsulation.invoke(fixture, "reopenOriginalBuckets", false));
        Assertions.assertTrue(source.hasChangelog());
        Assertions.assertEquals(103, source.getChangelogPeriodId());
        Assertions.assertEquals(10, source.getChangelogConfig().getTtlSeconds());
        Assertions.assertNotNull(source.getPartition(4).getIndex(21));
    }

    private void rejectLateExtension(OlapTable source, Executable replay) throws Exception {
        EditLog log = Mockito.mock(EditLog.class);
        useRetentionJournal(log, source);
        long ttl = source.getChangelogConfig().getTtlSeconds();
        long generation = source.getChangelogConfig().getConfigVersion() + 1;
        int count = source.getAllPartitions().size();
        AtomicInteger replies = new AtomicInteger();
        SchemaChangeHandler handler = new SchemaChangeHandler() {
            @Override
            protected void updatePartitionProperties(Database database, OlapTable target, Partition partition,
                    long storagePolicyId, int inMemory, TabletBinlogConfig config, String policy,
                    Map<String, Long> timeSeries, int skipIndex, int disableCompaction, int verticalColumns) {
                Assertions.assertFalse(target.isWriteLockHeldByCurrentThread());
                if (replies.incrementAndGet() == count) {
                    // All tablet updates have been sent. The journal still carries the shorter TTL.
                    Assertions.assertEquals(ttl, target.getChangelogConfig().getTtlSeconds());
                    Assertions.assertEquals(generation, target.getChangelogConfig().getConfigVersion());
                    Assertions.assertDoesNotThrow(replay);
                    Assertions.assertEquals(generation, target.getChangelogConfig().getConfigVersion());
                }
            }
        };
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            var op = new ModifyTablePropertiesOp(Map.of("changelog.ttl_seconds", Long.toString(ttl + 1)));
            DdlException failure = Assertions.assertThrows(DdlException.class,
                    () -> handler.updateChangelogConfig(db, source, List.of(op)));
            Assertions.assertTrue(failure.getMessage().contains("changed concurrently"), failure.getMessage());
        }
        Assertions.assertEquals(count, replies.get());
        Mockito.verify(log, Mockito.times(1)).logUpdateBinlogConfig(Mockito.any());
    }

    private ChangelogConfig stageRetentionExtension(EditLog log) {
        useRetentionJournal(log, table);
        // SchemaChangeHandler first journals the next generation with the old TTL.
        ChangelogConfig staged = new ChangelogConfig(table.getChangelogConfig());
        staged.setConfigVersion(staged.getConfigVersion() + 1);
        publishRetention(staged);
        return staged;
    }

    @Test
    void stagedTtlCannotPublishBetweenFinalRetentionAndReaderChecks() throws Exception {
        commit(4, 2, EXPIRED);
        EditLog log = Mockito.mock(EditLog.class);
        ChangelogConfig staged = stageRetentionExtension(log);
        ChangelogConfig extended = new ChangelogConfig(staged);
        extended.setTtlSeconds(11);
        var job = installDisable();
        var before = check();
        Mockito.when(clock.getTSO()).thenReturn(NOW, NOW + 1, NOW + 2);
        try (MockedStatic<ChangelogDisableCheck> proof = Mockito.mockStatic(
                ChangelogDisableCheck.class, Mockito.CALLS_REAL_METHODS);
                MockedStatic<QeProcessorImpl> readers = Mockito.mockStatic(
                        QeProcessorImpl.class, Mockito.CALLS_REAL_METHODS)) {
            proof.when(() -> ChangelogDisableCheck.externalConsumers(env, db, table))
                    .thenReturn(ExternalConsumers.DETACHED);
            var boundary = before.recheckForCommit(env, db, table, job);
            long id = table.getId();
            long version = QeProcessorImpl.getChangelogReaderVersion(id);
            AtomicBoolean attempted = new AtomicBoolean();
            readers.when(() -> QeProcessorImpl.unchangedChangelogReaders(id, version)).thenAnswer(call -> {
                // Simulate the last TTL reply without waiting for the verifier to release its lock.
                CompletableFuture.runAsync(() -> {
                    attempted.set(true);
                    if (table.tryWriteLock(0, TimeUnit.MILLISECONDS)) {
                        try {
                            env.updateChangelogConfig(db, table, extended);
                        } finally {
                            table.writeUnlock();
                        }
                    }
                }).get(5, TimeUnit.SECONDS);
                return call.callRealMethod();
            });
            boundary.verifyAfterSerialization();
            Assertions.assertTrue(attempted.get());
            Assertions.assertEquals(10, table.getChangelogConfig().getTtlSeconds());

            publishRetention(extended);
            AnalysisException stale = Assertions.assertThrows(AnalysisException.class,
                    boundary::verifyAfterSerialization);
            Assertions.assertTrue(stale.getMessage().contains("retention changed"), stale.getMessage());
        }
        Mockito.verify(log, Mockito.times(2)).logUpdateBinlogConfig(Mockito.any());
        Assertions.assertEquals(staged.getConfigVersion(), table.getChangelogConfig().getConfigVersion());
        Assertions.assertEquals(11, table.getChangelogConfig().getTtlSeconds());
        Assertions.assertSame(job, table.getChangelogSwitchIntent());
        Assertions.assertTrue(table.hasChangelog());
        AnalysisException live = Assertions.assertThrows(AnalysisException.class, this::check);
        Assertions.assertTrue(live.getMessage().contains("still retained for partition 4"), live.getMessage());
    }

    @Test
    void retentionExtensionWhileFinishingEncodedDependencyCheckInvalidatesExpiry() throws Exception {
        commit(4, 2, EXPIRED);
        EditLog log = Mockito.mock(EditLog.class);
        ChangelogConfig staged = stageRetentionExtension(log);
        ChangelogConfig extended = new ChangelogConfig(staged);
        extended.setTtlSeconds(11);

        rejectDuringEncoding(() -> {
            // The first two checks after encoding precede the final source snapshot.
            // Complete the same generation while the last database is being sampled.
            Mockito.when(db.getConsumerRegistrationVersion()).thenReturn(0L, 0L).thenAnswer(call -> {
                CompletableFuture.runAsync(() -> publishRetention(extended)).get(5, TimeUnit.SECONDS);
                return 0L;
            }).thenReturn(0L);
        }, ExternalConsumers.DETACHED, "retention changed");
        Mockito.verify(log, Mockito.times(2)).logUpdateBinlogConfig(Mockito.any());
        Assertions.assertEquals(staged.getConfigVersion(), table.getChangelogConfig().getConfigVersion());
        Assertions.assertEquals(11, table.getChangelogConfig().getTtlSeconds());
        AnalysisException live = Assertions.assertThrows(AnalysisException.class, this::check);
        Assertions.assertTrue(live.getMessage().contains("still retained for partition 4"), live.getMessage());

        // At the extended cutoff the real preflight still lacks external retirement proof.
        Mockito.when(clock.getTSO()).thenReturn(TSOTimestamp.composeTimestamp(91000L, 1));
        AnalysisException unknown = Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogDisableCheck.preflight(env, db, table));
        Assertions.assertTrue(unknown.getMessage().contains("external changelog consumers"), unknown.getMessage());
        Assertions.assertTrue(table.hasChangelog());
    }

    @Test
    void databaseRenameDuringLastActivityCheckInvalidatesNamedIvmBase() throws Exception {
        rejectIvmRebinding(true);
    }

    @Test
    void tableRenameAfterLastDependencyScanInvalidatesNamedIvmBase() throws Exception {
        rejectIvmRebinding(false);
    }

    private void rejectIvmRebinding(boolean renameDatabase) throws Exception {
        db = Mockito.spy(new Database(1, "source"));
        Assertions.assertTrue(db.registerTable(table));
        Database other = new Database(8, "original");
        Database owner = renameDatabase ? other : db;
        String name = renameDatabase ? "t" : "orders";
        OlapTable original = new OlapTable(9, name, table.getBaseSchema(), KeysType.DUP_KEYS,
                new SinglePartitionInfo(), new RandomDistributionInfo(1));
        original.setBaseIndexId(19);
        original.setIndexMeta(19, name, table.getBaseSchema(), 7, 42, (short) 1,
                TStorageType.COLUMN, KeysType.DUP_KEYS);
        Assertions.assertTrue(owner.registerTable(original));

        Database views = new Database(10, "views");
        MTMV mv = new MTMV();
        mv.setId(23);
        mv.getIvmInfo().setEnableIvm(true);
        BaseTableInfo base = new BaseTableInfo(original, owner.getId());
        mv.setRelation(new MTMVRelation(Set.of(base), null, null, null, null));
        views.getIdToTableRef().put(mv.getId(), mv);
        InternalCatalog catalog = env.getInternalCatalog();
        Mockito.when(catalog.getDbNullable(1L)).thenReturn(db);
        Mockito.when(catalog.getDbs()).thenReturn(List.of(db, other, views));
        long relation = mv.getChangelogRelationVersion();
        Assertions.assertSame(original, owner.getTableNullable(base.getTableName()));

        rejectDuringEncoding(() -> {
            // After checkInternal, either during the next transaction scan or after
            // even the final database version sample. Neither change refreshes the IVM.
            AtomicInteger reads = new AtomicInteger();
            Mockito.when(env.getGlobalTransactionMgr()).thenAnswer(call -> {
                if (reads.incrementAndGet() == (renameDatabase ? 3 : 1)) {
                    if (renameDatabase) {
                        other.setNameWithLock("archived");
                        db.setNameWithLock("original");
                    } else {
                        db.writeLock();
                        try {
                            renameBase(original, "archived");
                            renameBase(table, name);
                        } finally {
                            db.writeUnlock();
                        }
                    }
                }
                return transactions;
            });
        }, ExternalConsumers.DETACHED, "Consumer registration changed");

        Assertions.assertEquals(relation, mv.getChangelogRelationVersion());
        Assertions.assertEquals(base.getDbName(), db.getFullName());
        Assertions.assertSame(table, db.getTableNullable(base.getTableName()));
        Assertions.assertSame(table, db.getTableNullable(2L));
        AnalysisException stale = Assertions.assertThrows(AnalysisException.class, this::check);
        Assertions.assertTrue(stale.getMessage().contains(renameDatabase
                ? "Cannot verify base database" : "Cannot verify base table identity"), stale.getMessage());
    }

    private void renameBase(OlapTable base, String name) throws Exception {
        base.writeLock();
        try {
            base.checkNormalStateForAlter();
            base.checkAndSetName(name, true);
            db.unregisterTable(base.getName());
            base.checkAndSetName(name, false);
            Assertions.assertTrue(db.registerTable(base));
        } finally {
            base.writeUnlock();
        }
    }

    private void rejectCatalogChangeDuringLastActivityCheck(Runnable change) throws Exception {
        rejectDuringEncoding(() -> {
            // After encoding, let both transaction scans finish. Change the catalog
            // evidence only when verifyFinalState reads the manager for ActivityCheck.
            Mockito.when(env.getGlobalTransactionMgr()).thenReturn(transactions, transactions).thenAnswer(call -> {
                change.run();
                return transactions;
            }).thenReturn(transactions);
        }, ExternalConsumers.DETACHED, "Leader or consumer database changed");
    }

    @Test
    void completedGroupDispatchDuringFinalCatalogCheckInvalidatesEncodedDecision() throws Exception {
        InternalCatalog catalog = env.getInternalCatalog();
        long generation = catalog.getConsumerDbDropVersion();
        AtomicBoolean dispatched = new AtomicBoolean();
        rejectDuringEncoding(() -> {
            Mockito.when(env.getGlobalTransactionMgr()).thenReturn(transactions, transactions).thenAnswer(call -> {
                // The final drop check runs after ActivityCheck has sampled transaction starts.
                Mockito.when(catalog.getConsumerDbDropVersion()).thenAnswer(read -> {
                    Assertions.assertTrue(dispatched.compareAndSet(false, true));
                    try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
                        current.when(Env::getCurrentGlobalTransactionMgr).thenReturn(transactions);
                        ChangelogWritePlan.observeGroupPlan(1);
                    }
                    return generation;
                }).thenReturn(generation);
                return transactions;
            }).thenReturn(transactions);
        }, ExternalConsumers.DETACHED, "transaction activity");
        Assertions.assertTrue(dispatched.get());
    }

    @Test
    void consumerDbDropDuringLastActivityCheckInvalidatesEncodedDecision() throws Exception {
        InternalCatalog catalog = env.getInternalCatalog();
        Database other = new Database(8, "consumers");
        MTMV view = new MTMV();
        view.setId(23);
        other.getIdToTableRef().put(view.getId(), view);
        Mockito.when(catalog.getDbs()).thenReturn(List.of(db, other));
        long version = other.getConsumerRegistrationVersion();

        // dropDb has advanced consumerDbDropsStarted, but unprotectDropDb has
        // not yet unregistered the view. Neither DB membership nor the table map changed.
        rejectCatalogChangeDuringLastActivityCheck(
                () -> Mockito.when(catalog.getConsumerDbDropVersion()).thenReturn(-1L));
        Assertions.assertEquals(version, other.getConsumerRegistrationVersion());
        Assertions.assertSame(view, other.getTableNullable(view.getId()));
        AnalysisException pending = Assertions.assertThrows(AnalysisException.class, this::check);
        Assertions.assertTrue(pending.getMessage().contains("unresolved database drop"), pending.getMessage());

        Mockito.when(catalog.getDbs()).thenReturn(List.of(db));
        Mockito.when(catalog.getConsumerDbDropVersion()).thenReturn(1L);
        check().recheck(env, db, table, ExternalConsumers.DETACHED);
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogDisableCheck.preflight(env, db, table));
    }

    @Test
    void newLeaderDuringLastActivityCheckInvalidatesEncodedDecision() throws Exception {
        Mockito.when(env.getEpoch()).thenReturn(7L);
        rejectCatalogChangeDuringLastActivityCheck(() -> Mockito.when(env.getEpoch()).thenReturn(8L));
        Assertions.assertTrue(env.isMaster() && env.isReady());
        Assertions.assertEquals(8L, env.getEpoch());
    }

    @Test
    void streamJoiningDuringLastActivityCheckInvalidatesEncodedDecision() throws Exception {
        commit(4, 2, EXPIRED);
        Database other = new Database(8, "consumers");
        Mockito.when(env.getInternalCatalog().getDbs()).thenReturn(List.of(db, other));
        OlapTableStream stream = sourceStream();
        rejectDuringEncoding(() -> {
            // Two transaction scans after serialization, then ActivityCheck.unchanged.
            Mockito.when(env.getGlobalTransactionMgr()).thenReturn(transactions, transactions).thenAnswer(call -> {
                Assertions.assertTrue(other.registerTable(stream));
                return transactions;
            }).thenReturn(transactions);
        }, ExternalConsumers.DETACHED, "Consumer registration changed");
        Assertions.assertSame(stream, other.getTableNullable(stream.getId()));
        AnalysisException active = Assertions.assertThrows(AnalysisException.class, this::check);
        Assertions.assertTrue(active.getMessage().contains("consumers.late"), active.getMessage());
    }

    @Test
    void sameGenerationTtlExtensionDuringFinalRegistrationCheckInvalidatesExpiry() throws Exception {
        commit(4, 2, EXPIRED);
        Mockito.when(clock.getTSO()).thenReturn(NOW, TSOTimestamp.nextTso(NOW),
                TSOTimestamp.composeTimestamp(90500L, 1), TSOTimestamp.composeTimestamp(91000L, 1),
                TSOTimestamp.composeTimestamp(91000L, 2));
        EditLog log = Mockito.mock(EditLog.class);
        ChangelogConfig staged = stageRetentionExtension(log);
        ChangelogDisableCheck before = check();
        ChangelogConfig extended = new ChangelogConfig(staged);
        extended.setTtlSeconds(11);
        // Finish publication on a separate thread during the second registration sample
        // so a source lock held across the catalog check would fail the test.
        Mockito.when(db.getConsumerRegistrationVersion()).thenReturn(0L).thenAnswer(call -> {
            CompletableFuture.runAsync(() -> publishRetention(extended)).get(5, TimeUnit.SECONDS);
            return 0L;
        }).thenReturn(0L);

        AnalysisException stale = Assertions.assertThrows(AnalysisException.class,
                () -> before.recheck(env, db, table, ExternalConsumers.DETACHED));
        Assertions.assertTrue(stale.getMessage().contains("retention changed"), stale.getMessage());
        Mockito.verify(log, Mockito.times(2)).logUpdateBinlogConfig(Mockito.any());
        Assertions.assertEquals(staged.getConfigVersion(), table.getChangelogConfig().getConfigVersion());
        Assertions.assertEquals(11, table.getChangelogConfig().getTtlSeconds());
        Assertions.assertTrue(table.hasChangelog());
        AnalysisException live = Assertions.assertThrows(AnalysisException.class, this::check);
        Assertions.assertTrue(live.getMessage().contains("still retained for partition 4"), live.getMessage());

        // The same last commit reaches the longer TTL exactly one second later.
        check().recheck(env, db, table, ExternalConsumers.DETACHED);
    }

    @Test
    void changesToTtlGenerationTopologyAndCommitInvalidateSnapshot() throws Exception {
        ChangelogDisableCheck first = check();
        table.getChangelogConfig().setConfigVersion(4);
        Assertions.assertThrows(AnalysisException.class, () -> first.recheck(env, db, table, ExternalConsumers.DETACHED));
        ChangelogDisableCheck second = check();
        addPartition(6);
        Assertions.assertThrows(AnalysisException.class,
                () -> second.recheck(env, db, table, ExternalConsumers.DETACHED));
        ChangelogDisableCheck third = check();
        commit(6, 2, EXPIRED);
        Assertions.assertThrows(AnalysisException.class, () -> third.recheck(env, db, table, ExternalConsumers.DETACHED));
        ChangelogDisableCheck fourth = check();
        commit(6, 3, LIVE);
        Assertions.assertThrows(AnalysisException.class,
                () -> fourth.recheck(env, db, table, ExternalConsumers.DETACHED));
        Assertions.assertTrue(table.hasChangelog());
    }
}

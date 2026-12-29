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

import org.apache.doris.catalog.CatalogTestUtil;
import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DataProperty;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.DiskInfo;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FakeEditLog;
import org.apache.doris.catalog.FakeEnv;
import org.apache.doris.catalog.LocalReplica;
import org.apache.doris.catalog.LocalTablet;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.ReplicaAllocation;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.TabletMeta;
import org.apache.doris.changelog.ChangelogUtils;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.GenericPool;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.journal.JournalEntity;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.persist.BatchRemoveTransactionsOperation;
import org.apache.doris.persist.ChangelogActivationDecisionTest;
import org.apache.doris.persist.ChangelogSwitchInfo;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.system.Backend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.task.AgentBatchTask;
import org.apache.doris.task.AgentTaskQueue;
import org.apache.doris.task.PublishVersionTask;
import org.apache.doris.thrift.BackendService;
import org.apache.doris.thrift.TChangelogDeriveRequest;
import org.apache.doris.thrift.TChangelogDeriveResult;
import org.apache.doris.thrift.TChangelogEvidenceGrant;
import org.apache.doris.thrift.TChangelogInspectRequest;
import org.apache.doris.thrift.TChangelogInspectResult;
import org.apache.doris.thrift.TChangelogPairAction;
import org.apache.doris.thrift.TChangelogPairRequest;
import org.apache.doris.thrift.TChangelogReplicaLookup;
import org.apache.doris.thrift.TChangelogWriteColumnMapping;
import org.apache.doris.thrift.TChangelogWriteColumnMappings;
import org.apache.doris.thrift.TLoadTxnCommitRequest;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TOlapTableSchemaParam;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TStorageMedium;
import org.apache.doris.thrift.TTabletCommitInfo;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.ChangelogSourceWindow;
import org.apache.doris.transaction.ChangelogWriteMapping;
import org.apache.doris.transaction.ChangelogWritePlan;
import org.apache.doris.transaction.FakeTransactionIDGenerator;
import org.apache.doris.transaction.GlobalTransactionMgr;
import org.apache.doris.transaction.PartitionCommitInfo;
import org.apache.doris.transaction.PublishVersionDaemon;
import org.apache.doris.transaction.SubTransactionState;
import org.apache.doris.transaction.TableCommitInfo;
import org.apache.doris.transaction.TabletCommitInfo;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TransactionState.LoadJobSourceType;
import org.apache.doris.transaction.TransactionStatus;
import org.apache.doris.transaction.TxnWriteSchemaSnapshot;

import com.google.common.collect.ImmutableMap;
import com.google.gson.JsonObject;
import org.apache.thrift.TException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

class ChangelogConcurrentCommitTest {
    private static final long SECOND_PARTITION = 340;
    private static final long SECOND_TABLET = 341;

    private void setupTable(Database db, OlapTable table) {
        int uid = 0;
        for (Column column : table.getBaseSchema(true)) {
            column.setUniqueId(++uid);
        }
        table.getBaseIndexMeta().setMaxColUniqueId(uid);
        table.setEnableLightSchemaChange(true);
        long be = CatalogTestUtil.testBackendId1;
        Partition first = table.getPartition(CatalogTestUtil.testPartitionId2);
        Replica replica = first.getBaseIndex().getTablet(CatalogTestUtil.testTabletId2).getReplicaByBackendId(be);
        int hash = table.getBaseIndexMeta().getSchemaHash();
        replica.setSchemaHash(hash);
        replica.setPathHash(101);
        MaterializedIndex index = new MaterializedIndex(table.getBaseIndexId(), MaterializedIndex.IndexState.NORMAL);
        LocalTablet tablet = new LocalTablet(SECOND_TABLET);
        index.addTablet(tablet, new TabletMeta(db.getId(), table.getId(), SECOND_PARTITION,
                table.getBaseIndexId(), hash, TStorageMedium.HDD, false));
        LocalReplica other = new LocalReplica(342, be, Replica.ReplicaState.NORMAL, 30, hash);
        other.setPathHash(102);
        tablet.addReplica(other);
        Partition second = new Partition(SECOND_PARTITION, "p_other", index, new RandomDistributionInfo(1));
        second.updateVisibleVersion(30);
        second.setNextVersion(31);
        table.getPartitionInfo().setReplicaAllocation(SECOND_PARTITION, new ReplicaAllocation((short) 1));
        table.getPartitionInfo().setDataProperty(SECOND_PARTITION,
                new DataProperty(DataProperty.DEFAULT_STORAGE_MEDIUM));
        table.addPartition(second);
    }

    private ChangelogSwitchInfo replayPreparation(Env env, Database db, OlapTable table) throws Exception {
        ChangelogSwitchInfo intent = buildPreparation(db, table);
        env.replayChangelogSwitchIntent(intent);
        env.replayChangelogSwitchIntent(intent.prepared());
        return table.getChangelogSwitchIntent();
    }

    private ChangelogSwitchInfo buildPreparation(Database db, OlapTable table) throws Exception {
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze(table.getName(), new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        ChangelogSwitchInfo job;
        table.readLock();
        try {
            ChangelogStagedSchema staged = ChangelogStagedSchema.prepare(table, plan, 402, 1234);
            ChangelogSwitchInfo intent = new ChangelogSwitchInfo(db.getId(), table.getId(), 401, 0,
                    table.getBaseSchemaVersion(), staged.getPartitionVersions(), table.getChangelogConfig(),
                    plan.getTarget());
            job = staged.freezePlacement(table, intent, new AtomicLong(500)::incrementAndGet);
        } finally {
            table.readUnlock();
        }
        return job;
    }

    private TxnWriteSchemaSnapshot plan(Database db, OlapTable table, long id) {
        table.readLock();
        try {
            return TxnWriteSchemaSnapshot.captureForSink(db.getId(), id, table, false);
        } finally {
            table.readUnlock();
        }
    }

    private void commit(GlobalTransactionMgr global, Database db, OlapTable table, long id) throws Exception {
        long be = CatalogTestUtil.testBackendId1;
        Assertions.assertTrue(table.tryWriteLock(3, TimeUnit.SECONDS), "catch-up held a table lock during RPC");
        try {
            global.commitTransaction(db, List.of(table), id, List.of(new TabletCommitInfo(
                    CatalogTestUtil.testTabletId2, be), new TabletCommitInfo(SECOND_TABLET, be)), 1000, null);
        } finally {
            table.writeUnlock();
        }
    }

    @Test
    void precommitBeforeEnableBindsOnlyAtFinalCommitAndSurvivesReplay() throws Exception {
        try (FakeEditLog log = new FakeEditLog(); FakeEnv fake = new FakeEnv();
                FakeTransactionIDGenerator ids = new FakeTransactionIDGenerator()) {
            Env env = CatalogTestUtil.createTestCatalog();
            GlobalTransactionMgr global = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
            global.setEditLog(env.getEditLog());
            Database db = env.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
            setupTable(db, table);
            TransactionState.TxnCoordinator coordinator = new TransactionState.TxnCoordinator(
                    TransactionState.TxnSourceType.FE, 0, "localhost", 1);
            long id = global.beginTransaction(db.getId(), List.of(table.getId()), "two_phase", coordinator,
                    LoadJobSourceType.BACKEND_STREAMING, 600);
            global.preCommitTransaction2PC(db, List.of(table), id, List.of(
                    new TabletCommitInfo(SECOND_TABLET, CatalogTestUtil.testBackendId1)), 1000, null);
            Assertions.assertFalse(GsonUtils.GSON.toJson(log.getTransaction(id)).contains("baseOnlyJob"));
            ChangelogSwitchInfo job = replayPreparation(env, db, table);
            global.commitTransaction2PC(db, List.of(table), id, 1000);
            TransactionState committed = log.getTransaction(id);
            Assertions.assertEquals(TransactionStatus.COMMITTED, committed.getTransactionStatus());
            Assertions.assertEquals(31, table.getBaseOnlyThrough(job.getJobId(), SECOND_PARTITION));
            String record = GsonUtils.GSON.toJson(committed);
            Assertions.assertTrue(record.contains("baseOnlyJob"));
            Env successor = CatalogTestUtil.createTestCatalog();
            Database restoredDb = successor.getInternalCatalog().getDbOrMetaException(db.getId());
            OlapTable restored = (OlapTable) restoredDb.getTableOrMetaException(table.getId());
            setupTable(restoredDb, restored);
            replayPreparation(successor, restoredDb, restored);
            GlobalTransactionMgr manager = (GlobalTransactionMgr) successor.getGlobalTransactionMgr();
            manager.replayUpsertTransactionState(GsonUtils.GSON.fromJson(record, TransactionState.class));
            Assertions.assertEquals(31, restored.getBaseOnlyThrough(job.getJobId(), SECOND_PARTITION));
            Assertions.assertEquals(31, restored.getPartition(SECOND_PARTITION).getCommittedVersion());
            Assertions.assertEquals(30, restored.getPartition(SECOND_PARTITION).getVisibleVersion());
        }
    }

    @Test
    void everyChildVersionMustBeBaseOnlyEvenWhenNextVersionIsCoalesced() throws Exception {
        try (FakeEditLog log = new FakeEditLog(); FakeEnv fake = new FakeEnv();
                FakeTransactionIDGenerator ids = new FakeTransactionIDGenerator()) {
            Env env = CatalogTestUtil.createTestCatalog();
            GlobalTransactionMgr global = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
            global.setEditLog(env.getEditLog());
            Database db = env.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
            setupTable(db, table);
            ChangelogSwitchInfo job = replayPreparation(env, db, table);
            TransactionState.TxnCoordinator coordinator = new TransactionState.TxnCoordinator(
                    TransactionState.TxnSourceType.FE, 0, "localhost", 1);
            long id = global.beginTransaction(db.getId(), List.of(table.getId()), "children", coordinator,
                    LoadJobSourceType.FRONTEND, 600);
            long second = global.getNextTransactionId();
            TransactionState state = global.getTransactionState(db.getId(), id);
            state.setSubTxnIds(List.of(id, second));
            List<TTabletCommitInfo> tablets = List.of(
                    new TTabletCommitInfo(SECOND_TABLET, CatalogTestUtil.testBackendId1));
            table.writeLock();
            try {
                global.commitTransactionWithoutLock(db.getId(), List.of(table), id, List.of(
                        new SubTransactionState(id, table, tablets, SubTransactionState.SubTransactionType.INSERT),
                        new SubTransactionState(second, table, tablets, SubTransactionState.SubTransactionType.INSERT)),
                        1000);
            } finally {
                table.writeUnlock();
            }
            Assertions.assertEquals(32, table.getBaseOnlyThrough(job.getJobId(), SECOND_PARTITION));
            Assertions.assertEquals(32, table.getPartition(SECOND_PARTITION).getCommittedVersion());
            String record = GsonUtils.GSON.toJson(log.getTransaction(id));
            for (boolean tableMarker : List.of(true, false)) {
                TransactionState replay = GsonUtils.GSON.fromJson(record, TransactionState.class);
                if (tableMarker) {
                    replay.getTableCommitInfoBySubTxnId(id).setCommitTSO(12345);
                } else {
                    replay.getTableCommitInfoBySubTxnId(id).getPartitionCommitInfo(SECOND_PARTITION).setTso(12345);
                }
                Env successor = CatalogTestUtil.createTestCatalog();
                Database target = successor.getInternalCatalog().getDbOrMetaException(db.getId());
                OlapTable restored = (OlapTable) target.getTableOrMetaException(table.getId());
                setupTable(target, restored);
                replayPreparation(successor, target, restored);
                successor.getGlobalTransactionMgr().replayUpsertTransactionState(replay);
                Assertions.assertEquals(32, restored.getPartition(SECOND_PARTITION).getCommittedVersion());
                Assertions.assertEquals(30, restored.getBaseOnlyThrough(job.getJobId(), SECOND_PARTITION));
            }
        }
    }

    @Test
    void replayChecksTheActualChildMappingWithoutHoldingUpTheBaseCommit() throws Exception {
        try (FakeEditLog log = new FakeEditLog(); FakeEnv fake = new FakeEnv();
                FakeTransactionIDGenerator ids = new FakeTransactionIDGenerator()) {
            Env env = CatalogTestUtil.createTestCatalog();
            GlobalTransactionMgr global = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
            global.setEditLog(env.getEditLog());
            Database db = env.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
            setupTable(db, table);
            ChangelogSwitchInfo job = replayPreparation(env, db, table);
            TransactionState.TxnCoordinator coordinator = new TransactionState.TxnCoordinator(
                    TransactionState.TxnSourceType.FE, 0, "localhost", 1);
            long id = global.beginTransaction(db.getId(), List.of(table.getId()), "mapped_child", coordinator,
                    LoadJobSourceType.FRONTEND, 600);
            long child = global.getNextTransactionId();
            TransactionState state = global.getTransactionState(db.getId(), id);
            state.setSubTxnIds(List.of(id, child));
            List<TTabletCommitInfo> tablets = List.of(
                    new TTabletCommitInfo(SECOND_TABLET, CatalogTestUtil.testBackendId1));
            table.writeLock();
            try {
                global.commitTransactionWithoutLock(db.getId(), List.of(table), id, List.of(
                        new SubTransactionState(id, table, tablets, SubTransactionState.SubTransactionType.INSERT),
                        new SubTransactionState(child, table, tablets, SubTransactionState.SubTransactionType.INSERT)),
                        1000);
            } finally {
                table.writeUnlock();
            }
            // Replay a mixed record: no TSO, but the persisted dispatch mapping names an event column.
            ChangelogWriteMapping mapping = ChangelogWriteMapping.fromThrift(new TChangelogWriteColumnMappings()
                    .setNeedHistoricalValue(false).setEntries(List.of(new TChangelogWriteColumnMapping()
                            .setSourceColumnUniqueId(1).setCurrentColumnUniqueId(8))));
            TxnWriteSchemaSnapshot snapshot = new TxnWriteSchemaSnapshot(table.getId(),
                    TxnWriteSchemaSnapshot.schemaVersions(table), Map.of(table.getBaseIndexId(), mapping), false);
            for (long mapped : List.of(id, child)) {
                JsonObject record = GsonUtils.GSON.toJsonTree(log.getTransaction(id)).getAsJsonObject();
                record.add("writeSchemas", GsonUtils.GSON.toJsonTree(Map.of(mapped, Map.of(table.getId(), snapshot))));
                TransactionState replay = GsonUtils.GSON.fromJson(record, TransactionState.class);
                Assertions.assertEquals(Map.of(table.getBaseIndexId(), mapping),
                        replay.getChangelogWriteMappings(mapped));
                Env successor = CatalogTestUtil.createTestCatalog();
                Database target = successor.getInternalCatalog().getDbOrMetaException(db.getId());
                OlapTable restored = (OlapTable) target.getTableOrMetaException(table.getId());
                setupTable(target, restored);
                replayPreparation(successor, target, restored);
                successor.getGlobalTransactionMgr().replayUpsertTransactionState(replay);
                Assertions.assertEquals(32, restored.getPartition(SECOND_PARTITION).getCommittedVersion());
                Assertions.assertEquals(mapped == id ? 30 : 31,
                        restored.getBaseOnlyThrough(job.getJobId(), SECOND_PARTITION));
            }
        }
    }

    @Test
    void unrelatedBatchesDuringReplicaCatchUpStillAllowOneOrderedCandidate() throws Exception {
        try (FakeEditLog log = new FakeEditLog(); FakeEnv fake = new FakeEnv();
                FakeTransactionIDGenerator ids = new FakeTransactionIDGenerator()) {
            Env env = CatalogTestUtil.createTestCatalog();
            GlobalTransactionMgr global = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
            global.setEditLog(env.getEditLog());
            Database db = env.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
            setupTable(db, table);
            Partition first = table.getPartition(CatalogTestUtil.testPartitionId2);
            Partition second = table.getPartition(SECOND_PARTITION);
            ChangelogSwitchInfo job = replayPreparation(env, db, table);
            long a = first.getCommittedVersion();
            long b = second.getCommittedVersion();
            env.replayChangelogSwitchIntent(job.withFrozenCut(500, Map.of(first.getId(), a, second.getId(), b)));
            Env leader = Mockito.mock(Env.class);
            Mockito.when(leader.getGlobalTransactionMgr()).thenReturn(global);
            Mockito.when(leader.isReady()).thenReturn(true);
            Mockito.when(leader.isMaster()).thenReturn(true);
            Mockito.when(leader.getInternalCatalog()).thenReturn(env.getInternalCatalog());
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            ExecutorService worker = Executors.newSingleThreadExecutor();
            try {
                var result = worker.submit(() -> ChangelogPreparation.resume(leader, table, (be, op) -> {
                    entered.countDown();
                    try {
                        Assertions.assertTrue(release.await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException interrupted) {
                        throw new AssertionError(interrupted);
                    }
                    return new TStatus(TStatusCode.OK);
                }));
                Assertions.assertTrue(entered.await(5, TimeUnit.SECONDS));
                var coordinator = new TransactionState.TxnCoordinator(
                        TransactionState.TxnSourceType.FE, 0, "localhost", 1);
                OlapTable other = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId1);
                var partition = other.getPartition(CatalogTestUtil.testPartitionId1);
                long original = partition.getCommittedVersion();
                long tablet = CatalogTestUtil.testTabletId1;
                var replicas = List.of(new TabletCommitInfo(tablet, CatalogTestUtil.testBackendId1),
                        new TabletCommitInfo(tablet, CatalogTestUtil.testBackendId2),
                        new TabletCommitInfo(tablet, CatalogTestUtil.testBackendId3));
                for (int i = 0; i < 12; i++) {
                    long id = global.beginTransaction(db.getId(), List.of(CatalogTestUtil.testTableId1),
                            "other_" + i, coordinator, LoadJobSourceType.BATCH_LOAD_JOB, 600);
                    Assertions.assertTrue(id > 0);
                    global.registerWriteSchema(db.getId(), id, plan(db, other, id));
                    global.commitTransaction(db, List.of(other), id, replicas, 1000, null);
                    Assertions.assertEquals(TransactionStatus.COMMITTED, log.getTransaction(id).getTransactionStatus());
                    Assertions.assertEquals(original + i + 1, partition.getCommittedVersion());
                }
                Assertions.assertFalse(result.isDone());
                release.countDown();
                var pass = result.get(10, TimeUnit.SECONDS);
                Assertions.assertNotNull(pass);
                Assertions.assertEquals(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED, pass.commitStatus);
                var prepared = pass.prepareActivation();
                Assertions.assertNotNull(prepared);
                global.beginTransaction(db.getId(), List.of(CatalogTestUtil.testTableId1),
                        "another", coordinator, LoadJobSourceType.ROUTINE_LOAD_TASK, 600);
                var queue = new LinkedBlockingQueue<EditLog.EditLogItem>();
                var accepted = prepared.tryOrder(queue);
                Assertions.assertNotNull(accepted);
                Assertions.assertSame(accepted, queue.remove());
                Assertions.assertEquals(a, first.getCommittedVersion());
                Assertions.assertEquals(b, second.getCommittedVersion());
                Assertions.assertFalse(table.hasChangelog());
            } finally {
                release.countDown();
                worker.shutdownNow();
            }
        }
    }

    @Test
    void activationPreservesThePreCutSchemaSnapshot() throws Exception {
        handoff("schemaSnapshot");
    }

    @Test
    void writesSeeOrderedActivationBeforeJournalConfirmation() throws Exception {
        handoff("delayed");
    }

    @Test
    void noDurableActivationLeavesTheNextWriterOnTheBaseTable() throws Exception {
        handoff("journalCrashBefore");
    }

    @Test
    void activationAloneRecoversBeforeTheNextMappedWriter() throws Exception {
        handoff("journalCrashBetween");
    }

    @Test
    void lostConfirmationReplaysBothEntriesWithoutResubmittingTheWriter() throws Exception {
        handoff("journalCrashAfter");
    }

    @Test
    void newLeaderPublishesCommittedMappedWriteWithoutReplanOrResubmission() throws Exception {
        handoff("replayCommitted");
    }

    @Test
    void confirmedActivationAndDelayedConfirmationUseSameMapping() throws Exception {
        handoff("confirmed");
    }

    @Test
    void registryYieldsBeforeExaminingAnotherTabletWhenAWriterQueues() throws Exception {
        handoff("queued");
    }

    @Test
    void queuedWriterStopsObservationBeforeSecondBackendCheck() throws Exception {
        handoff("queuedReadPin");
    }

    @Test
    void queuedWriterStopsJournalHandoffBeforeSecondBackendCheck() throws Exception {
        handoff("queuedWritePin");
    }

    @Test
    void activationDraftStopsAtFirstPartitionWhenAWriterQueues() throws Exception {
        handoff("queuedDraft");
    }

    @Test
    void busyInvertedIndexDiscardsOnlyTheActivation() throws Exception {
        handoff("busy");
    }

    @Test
    void conflictingReplicaCannotLeakACompanionOrAnAcceptedEntry() throws Exception {
        handoff("collision");
    }

    @Test
    void earlyFlusherCannotInstallAnUnconfirmedDraft() throws Exception {
        handoff("drained");
    }

    @Test
    void transactionAdmittedAfterPlacementCheckStillVetoesTheSlot() throws Exception {
        handoff("lastWriter");
    }

    @Test
    void replacingAndRemovingOneReplicaDoesNotForgetAnotherOwner() throws Exception {
        handoff("alias");
    }

    @Test
    void deletingLastConflictingTabletReleasesTheId() throws Exception {
        handoff("removed");
    }

    @Test
    void schedulerActivatesWhileAnotherTableHasASealedStream() throws Exception {
        handoff("journalScheduleSealedOther");
    }

    @Test
    void schedulerRechecksTheFrozenCutBeforeTheNextTransaction() throws Exception {
        handoff("journalSchedule");
    }

    @Test
    void rolledBackWriterGetsAFreshCheckInTheSameRecoveryVisit() throws Exception {
        handoff("journalScheduleAbort");
    }

    @Test
    void rollbackDuringActivationAdmissionGetsFreshEvidenceInTheSameVisit() throws Exception {
        handoff("journalScheduleLateAbort");
    }

    @Test
    void secondRollbackAtAdmissionDefersWithoutSpinningOrOfferingStaleEvidence() throws Exception {
        handoff("journalScheduleLateChurn");
    }

    @Test
    void missingNewReceiptAfterLateRollbackCannotReuseTheOldProof() throws Exception {
        handoff("journalScheduleLateLost");
    }

    @Test
    void lateRollbackRespectsTheRecoveryVisitBudget() throws Exception {
        handoff("journalScheduleLateBudget");
    }

    @Test
    void prefixAndAdmissionRollbacksShareOneRefresh() throws Exception {
        handoff("journalScheduleLateAfterPrefix");
    }

    @Test
    void exhaustedPrefixVisitYieldsAndRechecksAllReceiptsNextTime() throws Exception {
        handoff("journalSchedulePrefixBudget");
    }

    @Test
    void recurringRollbacksDoNotSpinOrActivateOnStaleEvidence() throws Exception {
        handoff("journalScheduleChurn");
    }

    private static void abortDuringPrefix(Env catalog, Env leader, ChangelogSwitchInfo job, int wave) {
        FakeEnv.setEnv(catalog);
        try {
            Assertions.assertDoesNotThrow(() -> {
                var global = catalog.getGlobalTransactionMgr();
                var coordinator = new TransactionState.TxnCoordinator(
                        TransactionState.TxnSourceType.FE, 0, "localhost", 1);
                long id = global.beginTransaction(job.getDbId(), List.of(job.getTableId()), "rollback_" + wave,
                        coordinator, LoadJobSourceType.BACKEND_STREAMING, 600);
                global.abortTransaction(job.getDbId(), id, "writer rolled back");
                Assertions.assertEquals(TransactionStatus.ABORTED,
                        global.getTransactionState(job.getDbId(), id).getTransactionStatus());
            });
        } finally {
            FakeEnv.setEnv(leader);
        }
    }

    @Test
    void rollbackBeforeJournalReservationRefreshesTheCut() throws Exception {
        handoff("journalScheduleDraftAbort");
    }

    @Test
    void rollbackBeforeReservationCannotReuseAnEarlierReceipt() throws Exception {
        handoff("journalScheduleDraftLost");
    }

    @Test
    void repeatedRollbackBeforeReservationDefersActivation() throws Exception {
        handoff("journalScheduleDraftChurn");
    }

    @Test
    void expiredVisitDoesNotRetryBeforeReservation() throws Exception {
        handoff("journalScheduleDraftBudget");
    }

    @Test
    void prefixAndUnreservedJournalShareOneRefresh() throws Exception {
        handoff("journalScheduleDraftAfterPrefix");
    }

    @Test
    void closedJournalBeforeReservationIsNotRetried() throws Exception {
        handoff("journalScheduleDraftClosed");
    }

    @Test
    void liveQueueInstallsTheMappingBeforeDurableConfirmation() throws Exception {
        handoff("journalReady");
    }

    @Test
    void liveQueueDoesNotFallbackToSynchronousJournal() throws Exception {
        handoff("journalSync");
    }

    @Test
    void liveQueueRefusesAnInactiveFlusher() throws Exception {
        handoff("journalDead");
    }

    @Test
    void flusherStopsDuringRegistryValidationWithoutInstallingTheMapping() throws Exception {
        handoff("journalRegistryDead");
    }

    @Test
    void journalClosesDuringRegistryValidationWithoutInstallingTheMapping() throws Exception {
        handoff("journalRegistryClosed");
    }

    @Test
    void reopenedJournalNeedsFreshEvidenceBeforeTheFirstMappedCommit() throws Exception {
        handoff("journalScheduleReopen");
    }

    @Test
    void liveQueueStillChecksAllBackendCapabilities() throws Exception {
        handoff("journalMissing");
    }

    @Test
    void lostFrontendCapabilityAfterOfferLeavesBaseWriterUnaffected() throws Exception {
        handoff("journalLostFe");
    }

    @Test
    void newIncompatibleBackendAfterOfferLeavesBaseWriterUnaffected() throws Exception {
        handoff("journalNewBe");
    }

    @Test
    void pauseAfterOfferLeavesBaseWriterUnaffected() throws Exception {
        handoff("journalPaused");
    }

    @Test
    void flusherDiscardsSlotDuringFirstPinWithoutScanningNextReplica() throws Exception {
        handoff("journalDrainPin");
    }

    @Test
    void discardedJournalSlotStopsDraftAtFirstPartition() throws Exception {
        handoff("journalDrainDraft");
    }

    @Test
    void staleFirstBaseLookupDefersOnlyTheActivation() throws Exception {
        handoff("journalLookupFirst");
    }

    @Test
    void staleSecondBaseLookupDefersOnlyTheActivation() throws Exception {
        handoff("journalLookupSecond");
    }

    @Test
    void staleLookupsInBothPartitionsDoNotInstallTheMapping() throws Exception {
        handoff("journalLookupBoth");
    }

    @Test
    void rebuiltBaseLookupStillSelectsTheOriginalTablet() throws Exception {
        handoff("journalLookupRebuilt");
    }

    private void rebuildBaseLookup(Partition part, boolean stale) {
        var base = part.getBaseIndex();
        Assertions.assertEquals(1, base.getTablets().size());
        var bucket = base.getTablets().get(0);
        long id = bucket.getId();
        base.clearTabletsForRestore();
        if (stale) {
            bucket.setTabletId(id + 10000);
        }
        base.addTablet(bucket, null, true);
        bucket.setTabletId(id);
        Assertions.assertSame(bucket, base.getTablets().get(0));
        Assertions.assertEquals(!stale, base.getTablet(id) == bucket);
    }

    @Test
    void backendRestartDuringRegistryScanDefersOnlyActivation() throws Exception {
        handoff("journalRegistryRestart");
    }

    @Test
    void diskRoundTripDuringRegistryScanDefersOnlyActivation() throws Exception {
        handoff("journalRegistryDisk");
    }

    @Test
    void finalReplicaCheckYieldsToQueuedWriter() throws Exception {
        handoff("journalRegistryQueuedPin");
    }

    @Test
    void flusherCanDiscardTheSlotDuringFinalReplicaCheck() throws Exception {
        handoff("journalRegistryDrainPin");
    }

    @Test
    void leadershipChangeDuringRegistryValidationOnlyDiscardsActivation() throws Exception {
        handoff("journalRegistryEpoch");
    }

    @Test
    void pauseDuringRegistryValidationOnlyDiscardsActivation() throws Exception {
        handoff("journalRegistryPaused");
    }

    @Test
    void discardedJournalSlotStopsRegistryAtFirstTablet() throws Exception {
        handoff("journalDrainRegistry");
    }

    @Test
    void flusherWinsLiveOfferWithoutHoldingUpNextCommit() throws Exception {
        handoff("journalDrained");
    }

    @Test
    void leaderChangeAfterEnqueueVetoesTheActivationOnly() throws Exception {
        handoff("journalEpoch");
    }

    private EditLog openedJournal(LinkedBlockingQueue<EditLog.EditLogItem> queue, Thread flusher) throws Exception {
        var journal = Mockito.mock(EditLog.class);
        Deencapsulation.setField(journal, "logEditQueue", queue);
        Deencapsulation.setField(journal, "flushThread", flusher);
        Deencapsulation.setField(journal, "journal", Mockito.mock(org.apache.doris.journal.Journal.class));
        Mockito.doCallRealMethod().when(journal).getNumEditStreams();
        Mockito.doCallRealMethod().when(journal).open();
        Mockito.doCallRealMethod().when(journal).close();
        journal.open();
        return journal;
    }

    @Test
    void stalePreparationCannotReleaseCleanupInAnotherJournalSession() throws Exception {
        boolean batch = Config.enable_batch_editlog;
        try (FakeEditLog log = new FakeEditLog(); FakeEnv fake = new FakeEnv();
                FakeTransactionIDGenerator ids = new FakeTransactionIDGenerator()) {
            Env env = CatalogTestUtil.createTestCatalog();
            Database db = env.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
            setupTable(db, table);
            ChangelogSwitchInfo initial = buildPreparation(db, table);
            ChangelogSwitchInfo cancelled = initial.prepared().cancelled();
            Config.enable_batch_editlog = true;
            var queue = new LinkedBlockingQueue<EditLog.EditLogItem>();
            EditLog journal = openedJournal(queue, Thread.currentThread());
            Mockito.doCallRealMethod().when(journal).prepareChangelogSwitchIntent(Mockito.any());
            for (var intent : List.of(cancelled.cleaned(), cancelled, initial.prepared(), initial)) {
                var prior = journal.prepareChangelogSwitchIntent(intent);
                journal.close();
                journal.open();
                Assertions.assertThrows(DdlException.class, prior::enqueue);
                Assertions.assertTrue(queue.isEmpty());
                var interrupted = journal.prepareChangelogSwitchIntent(intent);
                journal.close();
                Assertions.assertThrows(DdlException.class, interrupted::enqueue);
                Assertions.assertThrows(DdlException.class,
                        () -> journal.prepareChangelogSwitchIntent(intent));
                Assertions.assertTrue(queue.isEmpty());
                journal.open();
                var retry = journal.prepareChangelogSwitchIntent(intent).enqueue();
                Assertions.assertSame(retry, queue.poll());
                Assertions.assertTrue(queue.isEmpty());
                ChangelogActivationDecisionTest.confirm(retry);
            }
        } finally {
            Config.enable_batch_editlog = batch;
        }
    }

    private EditLog.EditLogItem offerToJournal(String mode, Env leader, ChangelogPreparation.CatchUpPass pass,
            LinkedBlockingQueue<EditLog.EditLogItem> queue) throws Exception {
        boolean batch = Config.enable_batch_editlog;
        boolean stopped = Config.forbid_running_alter_job;
        Env old = Env.getCurrentEnv();
        var previous = Env.getCurrentSystemInfo();
        try {
            Config.enable_batch_editlog = !"journalSync".equals(mode);
            Config.forbid_running_alter_job = false;
            EditLog journal = openedJournal(queue, "journalDead".equals(mode) ? new Thread() : Thread.currentThread());
            Mockito.doCallRealMethod().when(journal).tryChangelogActivation(Mockito.any());
            Mockito.when(leader.getEditLog()).thenReturn(journal);
            var fe = Mockito.mock(org.apache.doris.system.Frontend.class);
            Mockito.when(fe.supportsOnlineChangelog()).thenReturn(true);
            Mockito.when(leader.getFrontends(null)).thenReturn(List.of(fe));
            var be = Mockito.mock(org.apache.doris.system.Backend.class);
            Mockito.when(be.supportsOnlineChangelog()).thenReturn(!"journalMissing".equals(mode));
            var cluster = Mockito.mock(org.apache.doris.system.SystemInfoService.class);
            Mockito.when(cluster.getAllBackendsByAllCluster()).thenReturn(
                    com.google.common.collect.ImmutableMap.of(9L, be));
            if ("journalLostFe".equals(mode)) {
                Mockito.when(fe.supportsOnlineChangelog()).thenAnswer(call -> queue.isEmpty());
            } else if ("journalNewBe".equals(mode)) {
                var joining = Mockito.mock(org.apache.doris.system.Backend.class);
                Mockito.when(joining.getId()).thenReturn(12L);
                Mockito.when(cluster.getAllBackendsByAllCluster()).thenAnswer(call -> queue.isEmpty()
                        ? com.google.common.collect.ImmutableMap.of(9L, be)
                        : com.google.common.collect.ImmutableMap.of(9L, be, 12L, joining));
            }
            FakeEnv.setEnv(leader);
            FakeEnv.setSystemInfo(cluster);
            if (mode.startsWith("journalSchedule")) {
                var bin = Mockito.mock(org.apache.doris.catalog.CatalogRecycleBin.class);
                Mockito.when(leader.getRecycleBin()).thenReturn(bin);
                var recovery = new ChangelogPreparation.Recovery();
                var calls = new java.util.concurrent.atomic.AtomicInteger();
                int count = pass.job.getPlacement().getPairs().size();
                boolean churn = "journalScheduleChurn".equals(mode);
                boolean late = mode.startsWith("journalScheduleLate");
                boolean exhausted = "journalScheduleLateBudget".equals(mode);
                boolean repeat = "journalScheduleLateChurn".equals(mode);
                boolean lost = "journalScheduleLateLost".equals(mode);
                boolean both = "journalScheduleLateAfterPrefix".equals(mode);
                boolean prefixBudget = "journalSchedulePrefixBudget".equals(mode);
                boolean draft = mode.startsWith("journalScheduleDraft");
                boolean again = "journalScheduleDraftChurn".equals(mode);
                boolean shared = "journalScheduleDraftAfterPrefix".equals(mode);
                boolean timeout = "journalScheduleDraftBudget".equals(mode);
                boolean closed = "journalScheduleDraftClosed".equals(mode);
                boolean missing = "journalScheduleDraftLost".equals(mode);
                boolean rollback = churn || "journalScheduleAbort".equals(mode) || both || prefixBudget || shared;
                int expected = rollback || (late && !exhausted) || (draft && !timeout && !closed) ? 2 * count : count;
                if (draft) {
                    // A writer finishes after serialization while the journal checks its streams.
                    // There must be no reserved slot, even for the second observation.
                    AtomicLong attempts = new AtomicLong();
                    Mockito.doAnswer(call -> {
                        long attempt = attempts.incrementAndGet();
                        if (attempt == 1 || (attempt == 2 && again)) {
                            Assertions.assertTrue(queue.isEmpty());
                            Assertions.assertEquals(shared || attempt == 2 ? 2 * count : count, calls.get());
                            abortDuringPrefix(old, leader, pass.job, 10 + Math.toIntExact(attempt));
                            if (closed) {
                                journal.close();
                                journal.open();
                            }
                        }
                        return call.callRealMethod();
                    }).when(journal).getNumEditStreams();
                }
                AtomicLong admissions = new AtomicLong();
                if (late) {
                    // The previous sample already has all receipts. A writer starts and
                    // rolls back while the FE checks membership, before any journal offer.
                    Mockito.when(fe.supportsOnlineChangelog()).thenAnswer(call -> {
                        long attempt = admissions.incrementAndGet();
                        if (attempt == 1 || (repeat && attempt == 2)) {
                            Assertions.assertTrue(queue.isEmpty());
                            Assertions.assertEquals(both || attempt == 2 ? 2 * count : count, calls.get());
                            abortDuringPrefix(old, leader, pass.job, Math.toIntExact(attempt));
                        }
                        return true;
                    });
                }
                ChangelogStagedSchema.PairSender sender = (backend, request) -> {
                    Assertions.assertEquals(TChangelogPairAction.CATCH_UP, request.getAction());
                    Assertions.assertEquals(pass.job.getJobId(), request.getJobId());
                    int call = calls.getAndIncrement();
                    if ((rollback && call == 0) || (churn && call == count)) {
                        abortDuringPrefix(old, leader, pass.job, call);
                    }
                    if ((lost || missing) && call == count) {
                        throw new org.apache.thrift.TException("lost fresh prefix reply");
                    }
                    return new TStatus(TStatusCode.OK);
                };
                if (prefixBudget) {
                    // Allow the first pass even with zero time left for extra work. A
                    // change during CATCH_UP must not monopolize other tables' visits.
                    recovery.schedule(leader, Runnable::run, sender, 0L);
                    Assertions.assertEquals(count, calls.get(), "out-of-budget prefix replay");
                    Assertions.assertTrue(queue.isEmpty());
                    Mockito.verify(journal, Mockito.never()).tryChangelogActivation(Mockito.any());
                    recovery.schedule(leader, Runnable::run, sender, 0L);
                } else if (draft) {
                    recovery.schedule(leader, Runnable::run, sender, timeout ? 0 : TimeUnit.MINUTES.toNanos(1));
                } else if (late) {
                    recovery.schedule(leader, Runnable::run, sender, exhausted ? 0 : TimeUnit.MINUTES.toNanos(1));
                    if (repeat || both || exhausted || lost) {
                        Assertions.assertEquals(repeat ? 2L : 1L, admissions.get());
                    } else {
                        Assertions.assertTrue(admissions.get() >= 1);
                    }
                } else {
                    recovery.schedule(leader, Runnable::run, sender);
                }
                Assertions.assertEquals(expected, calls.get(), "missing fresh confirmation before slot reservation");
                if (again || shared || timeout || missing || closed) {
                    Assertions.assertTrue(queue.isEmpty());
                    Mockito.verify(journal, Mockito.times(again ? 2 : 1)).tryChangelogActivation(Mockito.any());
                    return null;
                }
                if (churn || exhausted || repeat || both || lost) {
                    Assertions.assertTrue(queue.isEmpty());
                    Mockito.verify(journal, Mockito.never()).tryChangelogActivation(Mockito.any());
                    return null;
                }
                Assertions.assertEquals(1, queue.size());
                boolean reopened = "journalScheduleReopen".equals(mode);
                if (reopened) {
                    // Closing and reopening the same object cannot revive its provisional entry.
                    ChangelogActivationDecisionTest.drain(queue, null);
                    calls.set(0);
                    recovery.schedule(leader, Runnable::run, sender);
                    Assertions.assertEquals(count, calls.get(), "missing fresh catch-up receipts");
                    Assertions.assertEquals(1, queue.size());
                }
                EditLog.EditLogItem entry = queue.peek();
                // The decision has been installed, but the flusher still owns its confirmation.
                recovery.schedule(leader, Runnable::run, sender);
                Mockito.verify(journal, Mockito.times(reopened || draft ? 2 : 1)).tryChangelogActivation(Mockito.any());
                Assertions.assertSame(entry, queue.peek());
                Assertions.assertEquals(1, queue.size());
                Assertions.assertEquals(expected, calls.get());
                return entry;
            }
            if ("journalMissing".equals(mode)) {
                Assertions.assertThrows(org.apache.doris.common.AnalysisException.class,
                        () -> ChangelogPreparation.Recovery.tryActivate(leader, pass));
                Mockito.verify(journal).open();
                Mockito.verifyNoMoreInteractions(journal);
                Assertions.assertTrue(queue.isEmpty());
                return null;
            }
            if ("journalLostFe".equals(mode) || "journalNewBe".equals(mode)) {
                var missing = Assertions.assertThrows(org.apache.doris.common.AnalysisException.class,
                        () -> ChangelogPreparation.Recovery.tryActivate(leader, pass));
                Assertions.assertTrue(missing.getMessage().contains("journalLostFe".equals(mode)
                        ? "capability on FE" : "capability on BE 12"), missing.getMessage());
                Assertions.assertEquals(1, queue.size());
                return null;
            }
            EditLog.EditLogItem item = ChangelogPreparation.Recovery.tryActivate(leader, pass);
            Mockito.verify(journal).tryChangelogActivation(Mockito.any());
            Assertions.assertNull(ChangelogPreparation.Recovery.tryActivate(leader, pass));
            return item;
        } finally {
            FakeEnv.setEnv(old);
            FakeEnv.setSystemInfo(previous);
            Config.enable_batch_editlog = batch;
            Config.forbid_running_alter_job = stopped;
        }
    }

    @Test
    void publishedTailDuringDerivationHandsOffToTheFirstMappedWriter() throws Exception {
        handoff("journalPublished");
    }

    @Test
    void lostTailReceiptRepeatsPrivateWorkButNeitherBaseCommit() throws Exception {
        handoff("journalPublishedLost");
    }

    @Test
    void delayedPublishDoesNotBlockEitherThePreviousPageOrTheNextCommit() throws Exception {
        handoff("journalPublishedDelayed");
    }

    @Test
    void publishDuringFirstSourceReadIncludesBothPartitions() throws Exception {
        handoff("journalPublishedDelayedReadFirst");
    }

    @Test
    void publishDuringLastSourceReadIncludesBothPartitions() throws Exception {
        handoff("journalPublishedDelayedReadLast");
    }

    @Test
    void publishDuringSourceReadCannotHideALostTailReceipt() throws Exception {
        handoff("journalPublishedDelayedReadLost");
    }

    @Test
    void publishDuringSourceReadCannotAdmitACollectingWriter() throws Exception {
        handoff("journalPublishedDelayedReadCollectingOpen");
    }

    @Test
    void delayedPublicationFinishingDuringDerivationCatchesBothWriters() throws Exception {
        handoff("journalPublishedDelayedFinish");
    }

    @Test
    void delayedPublicationAndJoiningStreamShareOneCatchUpVisit() throws Exception {
        handoff("journalPublishedDelayedJoining");
    }

    @Test
    void delayedPublicationAndCollectingStreamShareOneCatchUpVisit() throws Exception {
        handoff("journalPublishedDelayedCollecting");
    }

    @Test
    void publishingAnOlderWriteDoesNotAdmitAnUnfinishedCollectingStream() throws Exception {
        handoff("journalPublishedDelayedCollectingOpen");
    }

    @Test
    void delayedPublicationAndJoiningStreamRequireEveryTailReceipt() throws Exception {
        handoff("journalPublishedDelayedJoiningLost");
    }

    @Test
    void delayedPublicationNeedsTheLastReceiptBeforeHandoff() throws Exception {
        handoff("journalPublishedDelayedLost");
    }

    @Test
    void missingReceiptDuringRollingPublicationKeepsTheOlderCursor() throws Exception {
        handoff("journalPublishedDelayedPartialMissing");
    }

    @Test
    void publishingTheLastWriteDuringTheSecondPageFinishesInOneVisit() throws Exception {
        handoff("journalPublishedDelayedPartialFinish");
    }

    @Test
    void streamCanPublishAcrossBothPartitionsDuringTheLastEndpointCheck() throws Exception {
        handoff("journalPublishedFinalPin");
    }

    @Test
    void successiveDelayedPublicationsCatchUpWithoutResubmittingAnyStream() throws Exception {
        handoff("journalPublishedDelayedPipeline");
    }

    @Test
    void publishingOnlyTheFirstPendingWriteCannotAuthorizeTheNext() throws Exception {
        handoff("journalPublishedDelayedPartial");
    }

    @Test
    void streamBurstOutrunsOneVisitThenHandsOffWithoutResubmission() throws Exception {
        handoff("journalPublishedBurst");
    }

    @Test
    void streamJoiningDuringDerivationRequiresItsOwnVisibleTail() throws Exception {
        handoff("journalPublishedJoining");
    }

    @Test
    void unfinishedStreamKeepsTheCutPrivateUntilItRegistersAndPublishes() throws Exception {
        handoff("journalPublishedOpen");
    }

    @Test
    void precommittedStreamCanFinishWhileTheVisiblePrefixIsBeingVerified() throws Exception {
        handoff("journalPublishedPrecommit");
    }

    @Test
    void precommittedStreamCannotAuthorizeThePrefixBeforeFinalCommit() throws Exception {
        handoff("journalPublishedPrecommitOpen");
    }

    private long beginStream(GlobalTransactionMgr global, Database db, OlapTable table, String label)
            throws Exception {
        var coordinator = new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, 0, "localhost", 1);
        return global.beginTransaction(db.getId(), List.of(table.getId()), label, coordinator,
                LoadJobSourceType.BACKEND_STREAMING, 600);
    }

    private long commitBase(GlobalTransactionMgr global, Database db, OlapTable table, String label)
            throws Exception {
        return commitBase(global, db, table, beginStream(global, db, table, label));
    }

    private long commitBase(GlobalTransactionMgr global, Database db, OlapTable table, long id)
            throws Exception {
        registerBase(global, db, table, id);
        commit(global, db, table, id);
        var state = global.getTransactionState(db.getId(), id);
        Assertions.assertEquals(TransactionStatus.COMMITTED, state.getTransactionStatus());
        Assertions.assertEquals(-1L, state.getCommitTSO());
        Assertions.assertTrue(state.getChangelogWriteMappings(id).isEmpty());
        return id;
    }

    private void registerBase(GlobalTransactionMgr global, Database db, OlapTable table, long id)
            throws Exception {
        var wire = new TOlapTableSchemaParam().setDbId(db.getId()).setTableId(table.getId())
                .setVersion(table.getBaseSchemaVersion());
        TxnWriteSchemaSnapshot snapshot;
        Assertions.assertTrue(table.tryReadLock(0, TimeUnit.MILLISECONDS));
        try {
            snapshot = TxnWriteSchemaSnapshot.captureForSink(db.getId(), id, table, false)
                    .attachStagedWrite(wire, id, table);
        } finally {
            table.readUnlock();
        }
        Assertions.assertEquals(id, wire.getStagedChangelogWrite().getWriteTxnId());
        global.registerWriteSchema(db.getId(), id, snapshot);
    }

    private void finishBase(GlobalTransactionMgr global, Database db, OlapTable table, long id) throws Exception {
        var state = global.getTransactionState(db.getId(), id);
        Assertions.assertEquals(TransactionStatus.COMMITTED, state.getTransactionStatus());
        long be = CatalogTestUtil.testBackendId1;
        var report = new PublishVersionTask(be, id, db.getId(), null, System.currentTimeMillis());
        report.setFinished(true);
        // A newer COMMITTED transaction may already own the table's highest versions.
        var commits = state.getTableCommitInfo(table.getId());
        long a = commits.getPartitionCommitInfo(CatalogTestUtil.testPartitionId2).getVersion();
        long b = commits.getPartitionCommitInfo(SECOND_PARTITION).getVersion();
        report.setSuccTablets(Map.of(CatalogTestUtil.testTabletId2, a, SECOND_TABLET, b));
        state.addPublishVersionTask(be, report);
        for (var replica : table.getPartition(SECOND_PARTITION).getBaseIndex().getTablet(SECOND_TABLET).getReplicas()) {
            long other = replica.getBackendIdWithoutException();
            if (other != be) {
                var extra = new PublishVersionTask(other, id, db.getId(), null, System.currentTimeMillis());
                extra.setFinished(true);
                extra.setSuccTablets(Map.of(SECOND_TABLET, b));
                state.addPublishVersionTask(other, extra);
            }
        }
        Map<Long, Long> visible = new HashMap<>();
        global.finishTransaction(db.getId(), id, visible, new HashMap<>());
        Assertions.assertEquals(TransactionStatus.VISIBLE, state.getTransactionStatus());
        Assertions.assertEquals(Map.of(CatalogTestUtil.testPartitionId2, a, SECOND_PARTITION, b), visible);
    }

    private void finishMapped(GlobalTransactionMgr global, Database db, OlapTable table, long id,
            long a, long b, boolean loseCompanion) throws Exception {
        finishMapped(global, db, table, id, a, b, loseCompanion, 1000, Map.of());
    }

    private void finishMapped(GlobalTransactionMgr global, Database db, OlapTable table, long id,
            long a, long b, boolean loseCompanion, long commitTso, Map<Long, Long> lagging) throws Exception {
        TransactionState state = global.getTransactionState(db.getId(), id);
        long be = CatalogTestUtil.testBackendId1;
        // Exercise the daemon's task generation without starting its workers or submitting an RPC.
        var daemon = Mockito.mock(PublishVersionDaemon.class, Mockito.CALLS_REAL_METHODS);
        var batch = new AgentBatchTask();
        try (var queue = Mockito.mockStatic(AgentTaskQueue.class)) {
            Deencapsulation.invoke(daemon, "genPublishTask", List.of(be), state, System.currentTimeMillis(),
                    new HashMap<>(), batch);
        }
        Assertions.assertEquals(1, batch.getAllTasks().size());
        PublishVersionTask report = state.getPublishVersionTasks().get(be).get(0);
        Assertions.assertTrue(batch.getAllTasks().contains(report));
        var request = report.toThrift();
        Assertions.assertEquals(ChangelogWriteMapping.toThrift(state.getChangelogWriteMappings(id)),
                request.getChangelogColumnMappings());
        Assertions.assertEquals(1, request.getChangelogColumnMappingsSize());
        Map<Long, Long> requested = new HashMap<>();
        for (var part : request.getPartitionVersionInfos()) {
            Assertions.assertEquals(commitTso, part.getCommitTso());
            Assertions.assertNull(requested.put(part.getPartitionId(), part.getVersion()));
        }
        Assertions.assertEquals(Map.of(CatalogTestUtil.testPartitionId2, a + 1, SECOND_PARTITION, b + 1), requested);
        report.setFinished(true);
        Map<Long, Long> successes = new HashMap<>();
        for (Partition partition : table.getPartitions()) {
            for (var base : partition.getBaseIndex().getTablets()) {
                successes.put(base.getId(), 0L);
                successes.put(base.getChangelogTabletId(), 0L);
            }
        }
        Assertions.assertEquals(4, successes.size());
        Map<Long, Long> visible = new HashMap<>();
        Partition first = table.getPartition(CatalogTestUtil.testPartitionId2);
        Partition second = table.getPartition(SECOND_PARTITION);
        if (loseCompanion) {
            var partial = new HashMap<>(successes);
            long missing = second.getBaseIndex().getTablet(SECOND_TABLET).getChangelogTabletId();
            Assertions.assertNotNull(partial.remove(missing));
            report.setSuccTablets(partial);
            global.finishTransaction(db.getId(), id, visible, new HashMap<>());
            Assertions.assertEquals(TransactionStatus.COMMITTED, state.getTransactionStatus());
            Assertions.assertTrue(visible.isEmpty());
            Assertions.assertEquals(a, first.getVisibleVersion());
            Assertions.assertEquals(b, second.getVisibleVersion());
        }
        // Only the publish receipt is retried. Do not register, submit or commit a second write.
        report.setSuccTablets(successes);
        global.finishTransaction(db.getId(), id, visible, new HashMap<>());
        Assertions.assertEquals(TransactionStatus.VISIBLE, state.getTransactionStatus());
        Assertions.assertEquals(Map.of(first.getId(), a + 1, second.getId(), b + 1), visible);
        for (Partition partition : table.getPartitions()) {
            Assertions.assertEquals(commitTso, partition.getTso());
            Assertions.assertEquals(partition.getCommittedVersion(), partition.getVisibleVersion());
            for (var base : partition.getBaseIndex().getTablets()) {
                long companion = base.getChangelogTabletId();
                Assertions.assertEquals(partition.getVisibleVersion(),
                        base.getReplicaByBackendId(be).getVersion());
                long through = lagging.isEmpty() ? partition.getVisibleVersion() : lagging.get(partition.getId());
                Assertions.assertEquals(through,
                        partition.getIndex(table.getBaseIndexMeta().getChangelogIndexId()).getTablet(companion)
                                .getReplicaByBackendId(be).getVersion());
            }
        }
    }

    private ChangelogPreparation.CatchUpPass movingPublication(Env leader, GlobalTransactionMgr global,
            Database db, OlapTable table, String mode) throws Exception {
        boolean loseReceipt = "journalPublishedLost".equals(mode);
        boolean delayed = mode.startsWith("journalPublishedDelayed");
        boolean partial = mode.startsWith("journalPublishedDelayedPartial");
        boolean missing = "journalPublishedDelayedPartialMissing".equals(mode);
        boolean pipeline = "journalPublishedDelayedPipeline".equals(mode);
        boolean lateFinish = pipeline || "journalPublishedDelayedPartialFinish".equals(mode);
        boolean duringRead = mode.startsWith("journalPublishedDelayedRead");
        boolean collectingOpen = "journalPublishedDelayedCollectingOpen".equals(mode)
                || "journalPublishedDelayedReadCollectingOpen".equals(mode);
        boolean collecting = collectingOpen || mode.startsWith("journalPublishedDelayedCollecting");
        boolean overlap = collecting || mode.startsWith("journalPublishedDelayedJoining");
        boolean lostFinal = delayed && mode.endsWith("Lost");
        boolean publishBoth = duringRead || overlap || lostFinal || "journalPublishedDelayedFinish".equals(mode);
        long first = commitBase(global, db, table, "base_before_inspection");
        finishBase(global, db, table, first);
        long pending = delayed ? commitBase(global, db, table, "base_waiting_to_publish") : -1;
        boolean precommitted = mode.startsWith("journalPublishedPrecommit");
        boolean open = collectingOpen || "journalPublishedOpen".equals(mode)
                || "journalPublishedPrecommitOpen".equals(mode);
        boolean joining = overlap || open || precommitted || "journalPublishedJoining".equals(mode);
        long stream = joining ? beginStream(global, db, table, "stream_before_registration") : -1;
        if (joining) {
            Assertions.assertEquals(ChangelogWritePlan.Status.MAY_JOIN, global.getTransactionState(db.getId(), stream)
                    .getChangelogWriteStatus(table.getChangelogSwitchIntent()));
        }
        if (collecting) {
            registerBase(global, db, table, stream);
            Assertions.assertEquals(ChangelogWritePlan.Status.COLLECTING, global.getTransactionState(db.getId(), stream)
                    .getChangelogWriteStatus(table.getChangelogSwitchIntent()));
        }
        if (overlap) {
            Assertions.assertEquals(TransactionStatus.COMMITTED,
                    global.getTransactionState(db.getId(), pending).getTransactionStatus());
            Assertions.assertEquals(TransactionStatus.PREPARE,
                    global.getTransactionState(db.getId(), stream).getTransactionStatus());
        }
        if (precommitted) {
            registerBase(global, db, table, stream);
            long be = CatalogTestUtil.testBackendId1;
            global.preCommitTransaction2PC(db, List.of(table), stream, List.of(
                    new TabletCommitInfo(CatalogTestUtil.testTabletId2, be),
                    new TabletCommitInfo(SECOND_TABLET, be)), 1000, null);
            var sample = global.inspectChangelogCommits(table.getChangelogSwitchIntent());
            Assertions.assertEquals(ChangelogWritePlan.Status.BE_UNVERIFIED, sample.getPendingWrites().get(stream));
            Assertions.assertTrue(sample.getProbes().containsKey(stream));
            Assertions.assertEquals(ChangelogWritePlan.CommitStatus.PENDING_WRITES,
                    global.recheckChangelogCommits(table, sample));
        }
        List<Long> derived = new ArrayList<>();
        List<TChangelogDeriveRequest> attempts = new ArrayList<>();
        boolean burst = "journalPublishedBurst".equals(mode);
        boolean finalPin = "journalPublishedFinalPin".equals(mode);
        AtomicLong afterReread = new AtomicLong(-1);
        if (finalPin) {
            // Keep real transaction registration, publication and source reads. Arm the
            // pause only after the reverse read covering the first two replica replies.
            var observed = Mockito.mock(GlobalTransactionMgr.class,
                    org.mockito.AdditionalAnswers.delegatesTo(global));
            Mockito.doAnswer(call -> {
                var page = global.readChangelogWindow(call.getArgument(0), call.getArgument(1));
                if (derived.size() == 2) {
                    afterReread.compareAndSet(-1, 0);
                }
                return page;
            }).when(observed).readChangelogWindow(Mockito.any(), Mockito.any());
            Mockito.when(leader.getGlobalTransactionMgr()).thenReturn(observed);
        }
        int arrivals = burst ? 5 : (pipeline ? 3 : 1);
        var entered = new java.util.concurrent.Semaphore(0);
        var release = new java.util.concurrent.Semaphore(0);
        List<Long> writers = new ArrayList<>();
        writers.add(first);
        if (pipeline) {
            writers.add(pending);
        }
        var worker = Executors.newSingleThreadExecutor();
        try {
            var sender = new ChangelogStagedSchema.PairSender() {
                private int inspections;

                @Override
                public java.util.function.BooleanSupplier pin(long backend, long path) {
                    return () -> {
                        // Two replicas, one endpoint pass on either side of the final read lock.
                        if (finalPin && afterReread.get() >= 0 && afterReread.incrementAndGet() == 4) {
                            Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
                            entered.release();
                            Assertions.assertTrue(Assertions.assertDoesNotThrow(() -> release.tryAcquire(15,
                                    TimeUnit.SECONDS)));
                        }
                        return true;
                    };
                }

                @Override
                public TStatus send(long be, TChangelogPairRequest request) {
                    Assertions.assertEquals(TChangelogPairAction.CATCH_UP, request.getAction());
                    return new TStatus(TStatusCode.OK);
                }

                @Override
                public TChangelogInspectResult inspect(TChangelogInspectRequest request) {
                    long replica = request.getBaseReplicaId();
                    if (duringRead && ++inspections == (mode.endsWith("First") ? 1 : 2)) {
                        // Allow the previous commit and the next writer to finish before the
                        // source reply. No private event or writer lock is needed to proceed.
                        Assertions.assertTrue(derived.isEmpty());
                        entered.release();
                        Assertions.assertTrue(Assertions.assertDoesNotThrow(() -> release.tryAcquire(15,
                                TimeUnit.SECONDS)));
                    }
                    long txn = request.getPlan().getWriteTxnId();
                    return new TChangelogInspectResult().setStatus(new TStatus(TStatusCode.OK))
                            .setObserved(request.deepCopy()).setBaseUid(new TUniqueId(1, replica))
                            .setCompanionUid(new TUniqueId(2, replica)).setLoadId(new TUniqueId(3, txn))
                            .setRowsetId("base-" + txn + "-" + replica);
                }

                @Override
                public TChangelogDeriveResult derive(TChangelogDeriveRequest request) {
                    long txn = request.getSource().getObserved().getPlan().getWriteTxnId();
                    derived.add(txn);
                    attempts.add(request.deepCopy());
                    // Hold one replica response per transaction while the next stream publishes.
                    if ((!duringRead && !finalPin && derived.size() <= 2 * arrivals && derived.size() % 2 == 1)
                            || (lateFinish && derived.size() == 2 * arrivals + 1)) {
                        entered.release();
                        Assertions.assertTrue(Assertions.assertDoesNotThrow(() -> release.tryAcquire(15,
                                TimeUnit.SECONDS)));
                    }
                    long lastTso = burst || pipeline ? 501L + writers.indexOf(txn) : (delayed ? 503L : 502L);
                    Assertions.assertEquals(txn == first ? 501L : (txn == pending ? 502L : lastTso),
                            request.getEventTso());
                    if (((loseReceipt || missing) && derived.size() == 4) || (lostFinal && derived.size() == 6)) {
                        return null;
                    }
                    return new TChangelogDeriveResult().setStatus(new TStatus(TStatusCode.OK))
                            .setObserved(request.deepCopy()).setEventRows(1)
                            .setEventRowsetId("event-" + request.getSource().getRowsetId());
                }
            };
            var attempt = worker.submit(() -> ChangelogPreparation.resume(leader, table, sender));
            for (int i = 0; i < arrivals; i++) {
                if (!entered.tryAcquire(10, TimeUnit.SECONDS)) {
                    attempt.get(1, TimeUnit.SECONDS);
                    Assertions.fail("No derivation request reached the transport for arrival " + i);
                }
                long writer = joining ? stream : commitBase(global, db, table, "base_during_derivation_" + i);
                if (precommitted && !open) {
                    global.commitTransaction2PC(db, List.of(table), stream, 1000);
                } else if (collecting && !open) {
                    commit(global, db, table, stream);
                } else if (joining && !open) {
                    commitBase(global, db, table, stream);
                }
                if (pipeline) {
                    // The next write is already committed when the previous one becomes visible.
                    Assertions.assertEquals(TransactionStatus.COMMITTED,
                            global.getTransactionState(db.getId(), writer).getTransactionStatus());
                    finishBase(global, db, table, writers.get(writers.size() - 1));
                    Assertions.assertFalse(table.hasChangelog());
                } else if (partial || publishBoth) {
                    finishBase(global, db, table, pending);
                }
                if (!open && (!delayed || publishBoth)) {
                    finishBase(global, db, table, writer);
                }
                Assertions.assertFalse(attempt.isDone());
                writers.add(writer);
                release.release();
            }
            if (lateFinish) {
                if (!entered.tryAcquire(10, TimeUnit.SECONDS)) {
                    attempt.get(1, TimeUnit.SECONDS);
                    Assertions.fail("No derivation request for the newly visible transaction");
                }
                Assertions.assertFalse(table.hasChangelog());
                finishBase(global, db, table, writers.get(writers.size() - 1));
                Assertions.assertFalse(attempt.isDone());
                release.release();
            }
            var pass = attempt.get(10, TimeUnit.SECONDS);
            if (duringRead) {
                Assertions.assertFalse(derived.isEmpty(), "visible head was discarded after publication");
            }
            if (finalPin) {
                Assertions.assertTrue(afterReread.get() >= 4);
                Assertions.assertEquals(2, writers.stream().distinct().count());
                for (long id : writers) {
                    Assertions.assertEquals(TransactionStatus.VISIBLE,
                            global.getTransactionState(db.getId(), id).getTransactionStatus());
                }
            }
            long second = writers.get(1);
            Assertions.assertNotEquals(first, second);
            if (pipeline) {
                Assertions.assertEquals(5, writers.stream().distinct().count());
                Assertions.assertEquals(writers.stream().flatMap(id -> java.util.stream.Stream.of(id, id)).toList(),
                        derived);
                for (long writer : writers) {
                    Assertions.assertEquals(TransactionStatus.VISIBLE,
                            global.getTransactionState(db.getId(), writer).getTransactionStatus());
                }
            } else if (burst) {
                Assertions.assertNull(pass.prepareActivation());
                Assertions.assertFalse(table.hasChangelog());
                Assertions.assertEquals(6, writers.stream().distinct().count());
                List<Long> expected = writers.stream().flatMap(id -> java.util.stream.Stream.of(id, id)).toList();
                Assertions.assertEquals(expected.subList(0, 10), derived);
                for (var part : table.getPartitions()) {
                    Assertions.assertEquals(part.getVisibleVersion(), part.getCommittedVersion());
                    Assertions.assertEquals(part.getVisibleVersion() - 1, pass.cursor.getAfter().get(part.getId()));
                }
                for (long id : writers) {
                    Assertions.assertEquals(TransactionStatus.VISIBLE,
                            global.getTransactionState(db.getId(), id).getTransactionStatus());
                }
                // Lose local scheduling state. Only replica work can repeat after recovery.
                pass = ChangelogPreparation.resume(leader, table, sender);
                Assertions.assertEquals(expected, derived.subList(10, derived.size()));
                Assertions.assertEquals(attempts.subList(0, 10), attempts.subList(10, 20));
            } else if (collectingOpen) {
                Assertions.assertNull(pass.prepareActivation());
                Assertions.assertFalse(table.hasChangelog());
                Assertions.assertEquals(List.of(first, first, pending, pending), derived);
                Assertions.assertEquals(TransactionStatus.VISIBLE,
                        global.getTransactionState(db.getId(), pending).getTransactionStatus());
                Assertions.assertEquals(TransactionStatus.PREPARE,
                        global.getTransactionState(db.getId(), stream).getTransactionStatus());
                commit(global, db, table, stream);
                finishBase(global, db, table, stream);
                Assertions.assertNull(pass.prepareActivation());
                pass = ChangelogPreparation.resume(leader, table, sender);
                Assertions.assertEquals(List.of(first, first, pending, pending, stream, stream),
                        derived.subList(4, derived.size()));
                Assertions.assertEquals(attempts.subList(0, 4), attempts.subList(4, 8));
            } else if (open) {
                Assertions.assertNull(pass.activation);
                Assertions.assertFalse(table.hasChangelog());
                Assertions.assertEquals(List.of(first, first), derived);
                Assertions.assertNull(pass.prepareActivation());
                var status = precommitted ? TransactionStatus.PRECOMMITTED : TransactionStatus.PREPARE;
                Assertions.assertEquals(status, global.getTransactionState(db.getId(), stream).getTransactionStatus());
                if (precommitted) {
                    global.commitTransaction2PC(db, List.of(table), stream, 1000);
                } else {
                    commitBase(global, db, table, stream);
                }
                finishBase(global, db, table, stream);
                pass = ChangelogPreparation.resume(leader, table, sender);
                Assertions.assertEquals(List.of(first, first, first, first, stream, stream), derived);
            } else if (publishBoth || lateFinish) {
                List<Long> all = List.of(first, first, pending, pending, second, second);
                Assertions.assertEquals(all, derived);
                for (long id : List.of(first, pending, second)) {
                    Assertions.assertEquals(TransactionStatus.VISIBLE,
                            global.getTransactionState(db.getId(), id).getTransactionStatus());
                }
                if (lostFinal) {
                    Assertions.assertNull(pass.prepareActivation());
                    Assertions.assertFalse(table.hasChangelog());
                    pass = ChangelogPreparation.resume(leader, table, sender);
                    Assertions.assertEquals(all, derived.subList(6, derived.size()));
                    Assertions.assertEquals(attempts.subList(0, 6), attempts.subList(6, 12));
                }
            } else if (delayed) {
                List<Long> prefix = partial ? List.of(first, first, pending, pending) : List.of(first, first);
                Assertions.assertEquals(prefix, derived);
                Assertions.assertNull(pass.prepareActivation());
                Assertions.assertFalse(table.hasChangelog());
                Assertions.assertEquals(TransactionStatus.COMMITTED,
                        global.getTransactionState(db.getId(), second).getTransactionStatus());
                boolean advanced = partial && !missing;
                for (var part : table.getPartitions()) {
                    long head = pass.cursor.getAfter().get(part.getId());
                    Assertions.assertEquals(head + (missing ? 1 : 0), part.getVisibleVersion());
                    Assertions.assertEquals(head + 1, pass.cursor.getUpper().get(part.getId()));
                    Assertions.assertEquals(head + (advanced ? 1 : 2), part.getCommittedVersion());
                }
                if (!partial) {
                    finishBase(global, db, table, pending);
                }
                finishBase(global, db, table, second);
                // Rebuild from a fresh visit with no local cursor, as after a leader restart.
                pass = ChangelogPreparation.resume(leader, table, sender);
                int offset = prefix.size();
                Assertions.assertEquals(List.of(first, first, pending, pending, second, second),
                        derived.subList(offset, derived.size()));
                Assertions.assertEquals(attempts.subList(0, offset), attempts.subList(offset, offset * 2));
            } else {
                Assertions.assertEquals(List.of(first, first, second, second), derived);
            }
            if (loseReceipt) {
                Assertions.assertNull(pass.activation);
                Assertions.assertFalse(table.hasChangelog());
                for (long id : List.of(first, second)) {
                    Assertions.assertEquals(TransactionStatus.VISIBLE,
                            global.getTransactionState(db.getId(), id).getTransactionStatus());
                }
                pass = ChangelogPreparation.resume(leader, table, sender);
                Assertions.assertEquals(8, attempts.size());
                Assertions.assertEquals(attempts.subList(0, 4), attempts.subList(4, 8));
            }
            Assertions.assertNotNull(pass.activation);
            long last = pipeline ? 505L : (burst ? 506L : (delayed ? 503L : 502L));
            Assertions.assertEquals(Map.of(CatalogTestUtil.testPartitionId2, last, SECOND_PARTITION, last),
                    pass.activation.getLastCommits());
            return pass;
        } finally {
            release.release(arrivals);
            worker.shutdownNow();
        }
    }

    private void commitMapped(GlobalTransactionMgr global, Database db, OlapTable table, long writer)
            throws Exception {
        global.commitTransaction(db, List.of(table), writer, mappedReports(table), 1000, null);
    }

    private List<TabletCommitInfo> mappedReports(OlapTable table) throws Exception {
        var registry = Env.getCurrentEnv().getTabletInvertedIndex();
        var reports = new java.util.ArrayList<TabletCommitInfo>();
        for (var part : table.getPartitions()) {
            for (var bucket : part.getBaseIndex().getTablets()) {
                for (var replica : bucket.getReplicas()) {
                    long be = replica.getBackendIdWithoutException();
                    reports.add(new TabletCommitInfo(bucket.getId(), be));
                    long companion = bucket.getChangelogTabletId();
                    Assertions.assertNotNull(registry.getReplica(companion, be));
                    reports.add(new TabletCommitInfo(companion, be));
                }
            }
        }
        return reports;
    }

    private void recoverInterruptedFlush(List<byte[]> durable, ChangelogSwitchInfo initial,
            ChangelogSwitchInfo prepared, TransactionState original, long a, long b) throws Exception {
        Env successor = CatalogTestUtil.createTestCatalog();
        Database db = successor.getInternalCatalog().getDbOrMetaException(initial.getDbId());
        OlapTable table = (OlapTable) db.getTableOrMetaException(initial.getTableId());
        setupTable(db, table);
        GlobalTransactionMgr global = (GlobalTransactionMgr) successor.getGlobalTransactionMgr();
        global.setEditLog(successor.getEditLog());
        for (var intent : List.of(initial, initial.prepared(), prepared)) {
            successor.replayChangelogSwitchIntent(GsonUtils.GSON.fromJson(
                    GsonUtils.GSON.toJson(intent), ChangelogSwitchInfo.class));
        }
        long logId = 101;
        for (byte[] bytes : durable) {
            var entry = new JournalEntity();
            entry.readFields(new java.io.DataInputStream(new java.io.ByteArrayInputStream(bytes)));
            EditLog.loadJournal(successor, logId++, entry);
        }
        var first = table.getPartition(CatalogTestUtil.testPartitionId2);
        var second = table.getPartition(SECOND_PARTITION);
        Assertions.assertEquals(a, first.getVisibleVersion());
        Assertions.assertEquals(b, second.getVisibleVersion());
        Assertions.assertFalse(table.hasPendingChangelogIntent());
        long writer = original.getTransactionId();
        if (durable.size() < 2) {
            Assertions.assertNull(global.getTransactionState(db.getId(), writer));
            Assertions.assertEquals(a, first.getCommittedVersion());
            Assertions.assertEquals(b, second.getCommittedVersion());
        }
        if (durable.isEmpty()) {
            Assertions.assertFalse(table.hasChangelog());
            Assertions.assertEquals(prepared.getFrozenCut(), table.getChangelogSwitchIntent().getFrozenCut());
            long next = commitBase(global, db, table, "next_base");
            finishBase(global, db, table, next);
        } else {
            var activation = table.captureChangelogActivation(initial.getJobId());
            Assertions.assertNotNull(activation);
            Assertions.assertEquals(prepared.getFrozenCut(), activation.getPrepared().getFrozenCut());
            if (durable.size() == 1) {
                var clock = Mockito.mock(org.apache.doris.tso.TSOService.class);
                Mockito.when(clock.getTSO()).thenReturn(1000L);
                Deencapsulation.setField(successor, "tsoService", clock);
                writer = beginStream(global, db, table, "next_mapped");
                global.registerWriteSchema(db.getId(), writer, plan(db, table, writer));
                commitMapped(global, db, table, writer);
            }
            var pending = global.getTransactionState(db.getId(), writer);
            Assertions.assertEquals(TransactionStatus.COMMITTED, pending.getTransactionStatus());
            Assertions.assertEquals(original.getChangelogWriteMappings(original.getTransactionId()),
                    pending.getChangelogWriteMappings(writer));
            finishMapped(global, db, table, writer, a, b, true);
        }
        Assertions.assertEquals(a + 1, first.getCommittedVersion());
        Assertions.assertEquals(b + 1, second.getCommittedVersion());
        Assertions.assertEquals(a + 1, first.getVisibleVersion());
        Assertions.assertEquals(b + 1, second.getVisibleVersion());
    }

    private void handoff(String mode) throws Exception {
        boolean enabled = Config.enable_feature_changelog;
        try (FakeEditLog log = new FakeEditLog(); FakeEnv fake = new FakeEnv();
                FakeTransactionIDGenerator ids = new FakeTransactionIDGenerator()) {
            Env env = CatalogTestUtil.createTestCatalog();
            GlobalTransactionMgr global = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
            global.setEditLog(env.getEditLog());
            Database db = env.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
            setupTable(db, table);
            boolean sealedOther = "journalScheduleSealedOther".equals(mode);
            OlapTable destination = null;
            long stream = -1;
            long before = -1;
            if (sealedOther) {
                destination = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId1);
                before = destination.getPartition(CatalogTestUtil.testPartitionId1).getCommittedVersion();
                stream = beginStream(global, db, destination, "pending_other_table");
                global.registerWriteSchema(db.getId(), stream, TxnWriteSchemaSnapshot.capture(destination, false));
                precommitOtherTable(global, db, destination, stream);
            }
            OlapTable snapshot = null;
            if ("schemaSnapshot".equals(mode)) {
                table.readLock();
                try {
                    snapshot = table.copyTableMeta();
                } finally {
                    table.readUnlock();
                }
            }
            List<Column> previousColumns = table.getFullSchema();
            boolean queueOnDraft = "queuedDraft".equals(mode);
            boolean drainDraft = "journalDrainDraft".equals(mode);
            boolean drainRegistry = "journalDrainRegistry".equals(mode);
            if (queueOnDraft || drainDraft) {
                // Keep the transaction assertions and the catalog on the same partitions.
                Map<Long, Partition> partitions = Deencapsulation.getField(table, "idToPartition");
                partitions.replaceAll((id, part) -> Mockito.spy(part));
            }
            Partition first = table.getPartition(CatalogTestUtil.testPartitionId2);
            Partition second = table.getPartition(SECOND_PARTITION);
            ChangelogSwitchInfo initial = buildPreparation(db, table);
            ChangelogSwitchInfo job = initial.prepared();
            env.replayChangelogSwitchIntent(initial);
            env.replayChangelogSwitchIntent(job);
            long a = first.getCommittedVersion();
            long b = second.getCommittedVersion();
            env.replayChangelogSwitchIntent(job.withFrozenCut(500, Map.of(first.getId(), a, second.getId(), b)));
            Env leader = Mockito.mock(Env.class);
            Mockito.when(leader.getGlobalTransactionMgr()).thenReturn(global);
            Mockito.when(leader.isReady()).thenReturn(true);
            Mockito.when(leader.isMaster()).thenReturn(true);
            Mockito.when(leader.getInternalCatalog()).thenReturn(env.getInternalCatalog());
            AtomicLong examined = new AtomicLong();
            var waiter = new java.util.concurrent.atomic.AtomicReference<Future<?>>();
            Runnable enqueue = () -> {
                waiter.set(java.util.concurrent.CompletableFuture.runAsync(() -> {
                    table.writeLock();
                    table.writeUnlock();
                }));
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (!table.hasChangelogLockWaiters() && System.nanoTime() < until) {
                    Thread.yield();
                }
                Assertions.assertTrue(table.hasChangelogLockWaiters());
            };
            boolean restart = "journalRegistryRestart".equals(mode);
            boolean diskCycle = "journalRegistryDisk".equals(mode);
            boolean finalWaiter = "journalRegistryQueuedPin".equals(mode);
            boolean finalDrain = "journalRegistryDrainPin".equals(mode);
            boolean checkDestination = restart || diskCycle || finalWaiter || finalDrain;
            if (checkDestination) {
                installHandoffBackend(leader);
            }
            var finalCheck = new java.util.concurrent.atomic.AtomicReference<Runnable>();
            AtomicLong finalReads = new AtomicLong();
            boolean queueOnRead = "queuedReadPin".equals(mode);
            boolean queueOnWrite = "queuedWritePin".equals(mode);
            var drain = new java.util.concurrent.atomic.AtomicReference<Runnable>();
            var armed = new java.util.concurrent.atomic.AtomicBoolean();
            ChangelogPreparation.CatchUpPass pass;
            if (mode.startsWith("journalPublished")) {
                var stagedClock = Mockito.mock(org.apache.doris.tso.TSOService.class);
                Mockito.when(stagedClock.tryAllocateStagedCommitTso(env))
                        .thenReturn(501L, 502L, 503L, 504L, 505L, 506L);
                Deencapsulation.setField(env, "tsoService", stagedClock);
                Config.enable_feature_changelog = true;
                pass = movingPublication(leader, global, db, table, mode);
                int committed = "journalPublishedBurst".equals(mode) ? 6
                        : ("journalPublishedDelayedPipeline".equals(mode) ? 5
                        : (mode.startsWith("journalPublishedDelayed") ? 3 : 2));
                a += committed;
                b += committed;
            } else {
                pass = ChangelogPreparation.resume(leader, table, new ChangelogStagedSchema.PairSender() {
                    @Override
                    public TStatus send(long be, TChangelogPairRequest op) {
                        Assertions.assertEquals(TChangelogPairAction.CATCH_UP, op.getAction());
                        return new TStatus(TStatusCode.OK);
                    }

                    @Override
                    public java.util.function.BooleanSupplier pin(long backendId, long pathHash)
                            throws org.apache.thrift.TException {
                        if (checkDestination) {
                            var pin = ChangelogPreparation.client(leader, null).pin(backendId, pathHash);
                            return () -> {
                                if (examined.get() > 0 && finalCheck.get() != null
                                        && finalReads.incrementAndGet() == 1) {
                                    finalCheck.get().run();
                                }
                                return pin.getAsBoolean();
                            };
                        }
                        return () -> {
                            if (drain.get() != null && table.isWriteLockHeldByCurrentThread()
                                    && examined.incrementAndGet() == 1) {
                                drain.get().run();
                            }
                            if (armed.get() && table.isWriteLockHeldByCurrentThread() == queueOnWrite
                                    && examined.incrementAndGet() == 1) {
                                enqueue.run();
                            }
                            return true;
                        };
                    }
                });
            }
            Assertions.assertNotNull(pass);
            Assertions.assertNotNull(pass.activation);
            boolean live = mode.startsWith("journal");
            var detached = live ? null : pass.prepareActivation();
            if (!live) {
                Assertions.assertNotNull(detached);
            }
            var clock = Mockito.mock(org.apache.doris.tso.TSOService.class);
            Mockito.when(clock.getTSO()).thenReturn(1000L);
            Deencapsulation.setField(env, "tsoService", clock);
            Config.enable_feature_changelog = true;
            var registry = env.getTabletInvertedIndex();
            Mockito.when(leader.getTabletInvertedIndex()).thenReturn(registry);
            boolean restore = mode.startsWith("journalLookup");
            boolean rebuilt = "journalLookupRebuilt".equals(mode);
            var queue = new LinkedBlockingQueue<EditLog.EditLogItem>() {
                @Override
                public boolean offer(EditLog.EditLogItem item) {
                    Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
                    boolean added = super.offer(item);
                    if (restore) {
                        table.writeLock();
                        try {
                            if (!"journalLookupSecond".equals(mode)) {
                                rebuildBaseLookup(first, !rebuilt);
                            }
                            if (!"journalLookupFirst".equals(mode)) {
                                rebuildBaseLookup(second, !rebuilt);
                            }
                        } finally {
                            table.writeUnlock();
                        }
                    }
                    if ("journalPaused".equals(mode)) {
                        Config.forbid_running_alter_job = true;
                    }
                    if ("journalEpoch".equals(mode)) {
                        Mockito.when(leader.getEpoch()).thenReturn(pass.cut.epoch + 1);
                    }
                    if ("drained".equals(mode) || "journalDrained".equals(mode)) {
                        ChangelogActivationDecisionTest.drain(this, null);
                    }
                    return added;
                }
            };
            if ("journalDrainPin".equals(mode) || "journalDrained".equals(mode)) {
                drain.set(() -> ChangelogActivationDecisionTest.drain(queue, null));
            }
            var pairs = job.getPlacement().getPairs();
            if ("collision".equals(mode) || "alias".equals(mode) || "removed".equals(mode)) {
                long alienId = pairs.values().iterator().next().getReplicaId();
                registry.addTablet(700L, new TabletMeta(db.getId(), 701, 702, 703, 1, TStorageMedium.HDD, false));
                registry.addReplica(700L, new LocalReplica(alienId, 98, Replica.ReplicaState.NORMAL, 1, 0));
                registry.addReplica(700L, new LocalReplica(alienId, 97, Replica.ReplicaState.NORMAL, 1, 0));
                registry.addReplica(700L, new LocalReplica(704, 98, Replica.ReplicaState.NORMAL, 1, 0));
                registry.deleteReplica(700L, 98);
                if ("removed".equals(mode)) {
                    registry.deleteTablet(700L);
                } else if ("collision".equals(mode)) {
                    registry.addReplica(700L, new LocalReplica(alienId, 96, Replica.ReplicaState.NORMAL, 1, 0));
                }
            }
            AtomicLong admitted = new AtomicLong();
            if ("lastWriter".equals(mode)) {
                Mockito.when(leader.getTabletInvertedIndex()).thenAnswer(call -> {
                    var joining = new TransactionState.TxnCoordinator(
                            TransactionState.TxnSourceType.FE, 0, "localhost", 1);
                    admitted.set(global.beginTransaction(db.getId(), List.of(table.getId()), "late_admission",
                            joining, LoadJobSourceType.BACKEND_STREAMING, 600));
                    return registry;
                });
            }
            Runnable interruptScan = drainDraft || drainRegistry
                    ? () -> ChangelogActivationDecisionTest.drain(queue, null) : enqueue;
            if (queueOnDraft || drainDraft) {
                for (Partition observed : table.getPartitions()) {
                    Mockito.doAnswer(call -> {
                        if (table.isWriteLockHeldByCurrentThread() && examined.incrementAndGet() == 1) {
                            interruptScan.run();
                        }
                        return call.callRealMethod();
                    }).when(observed).getTso();
                }
            }
            boolean changeEpoch = "journalRegistryEpoch".equals(mode);
            boolean pause = "journalRegistryPaused".equals(mode);
            if (changeEpoch) {
                Mockito.when(leader.getEpoch()).thenAnswer(call ->
                        examined.get() == 0 ? pass.cut.epoch : pass.cut.epoch + 1);
            }
            boolean stopFlusher = "journalRegistryDead".equals(mode);
            boolean closeJournal = "journalRegistryClosed".equals(mode);
            boolean reopen = "journalScheduleReopen".equals(mode);
            if (finalWaiter || finalDrain) {
                finalCheck.set(finalWaiter ? enqueue : () -> ChangelogActivationDecisionTest.drain(queue, null));
            }
            if ("queued".equals(mode) || drainRegistry || changeEpoch || pause || stopFlusher || closeJournal
                    || reopen || checkDestination) {
                Map<Long, TabletMeta> metas = Deencapsulation.getField(registry, "tabletMetaMap");
                for (var part : table.getPartitions()) {
                    for (var tablet : part.getBaseIndex().getTablets()) {
                        var meta = Mockito.spy(metas.get(tablet.getId()));
                        Mockito.doAnswer(call -> {
                            if (table.isWriteLockHeldByCurrentThread() && examined.incrementAndGet() == 1) {
                                // Arrive after the last placement check, during the first registry lookup.
                                if (pause) {
                                    Config.forbid_running_alter_job = true;
                                } else if (stopFlusher) {
                                    Deencapsulation.setField(leader.getEditLog(), "flushThread", new Thread());
                                } else if (closeJournal || reopen) {
                                    leader.getEditLog().close();
                                    if (reopen) {
                                        leader.getEditLog().open();
                                    }
                                } else if (restart || diskCycle) {
                                    var be = leader.getClusterInfo().getBackend(CatalogTestUtil.testBackendId1);
                                    if (restart) {
                                        Mockito.when(be.getProcessEpoch()).thenReturn(5002L);
                                    } else {
                                        DiskInfo disk = be.getDisks().get("/second");
                                        disk.setState(DiskInfo.DiskState.OFFLINE);
                                        disk.setState(DiskInfo.DiskState.ONLINE);
                                    }
                                } else if (!changeEpoch && !checkDestination) {
                                    interruptScan.run();
                                }
                            }
                            return call.callRealMethod();
                        }).when(meta).getStorageMedium();
                        metas.put(tablet.getId(), meta);
                    }
                }
            }
            java.util.concurrent.locks.StampedLock indexLock = Deencapsulation.getField(registry, "lock");
            long stamp = "busy".equals(mode) ? indexLock.readLock() : 0;
            EditLog.EditLogItem accepted;
            try {
                armed.set(queueOnRead || queueOnWrite);
                accepted = live ? offerToJournal(mode, leader, pass, queue) : detached.tryHandoff(queue);
            } finally {
                if (stamp != 0) {
                    indexLock.unlockRead(stamp);
                }
            }
            if (restore && !rebuilt) {
                Assertions.assertEquals(1, queue.size());
                Assertions.assertNull(accepted, "installed a mapping against a stale base lookup");
                // Repair the test catalog before exercising the next ordinary writer.
                table.writeLock();
                try {
                    rebuildBaseLookup(first, false);
                    rebuildBaseLookup(second, false);
                } finally {
                    table.writeUnlock();
                }
            }
            if (checkDestination) {
                Assertions.assertTrue(examined.get() > 0, "did not reach registration");
                Assertions.assertNull(accepted, "activation accepted with stale replica confirmations");
                if (finalWaiter || finalDrain) {
                    Assertions.assertEquals(1, finalReads.get(), "continued checking after losing the slot or lock");
                    if (finalWaiter) {
                        waiter.get().get(5, TimeUnit.SECONDS);
                    } else {
                        Assertions.assertTrue(queue.isEmpty());
                    }
                }
            }
            if (changeEpoch || pause || stopFlusher || closeJournal) {
                Assertions.assertTrue(examined.get() > 0, "did not reach registry validation");
                Assertions.assertNull(accepted, "stale authority installed the mapping");
            }
            if (drainDraft || drainRegistry) {
                Assertions.assertEquals(1, examined.get(), "discarded slot scanned another destination");
                Assertions.assertTrue(queue.isEmpty());
            }
            if (drain.get() != null) {
                Assertions.assertEquals("journalDrainPin".equals(mode) ? 1 : 0, examined.get(),
                        "continued checking a discarded activation under the writer lock");
                Assertions.assertTrue(queue.isEmpty());
            }
            if ("queued".equals(mode) || queueOnRead || queueOnWrite || queueOnDraft) {
                Assertions.assertNotNull(waiter.get());
                waiter.get().get(5, TimeUnit.SECONDS);
                Assertions.assertEquals(1, examined.get());
            }
            if (snapshot != null) {
                Assertions.assertNotNull(accepted);
                Assertions.assertEquals(previousColumns, snapshot.getFullSchema(), "pre-cut schema was overwritten");
                List<Column> installed = table.getFullSchema();
                Assertions.assertTrue(installed.size() > previousColumns.size());
                for (Column column : installed) {
                    Assertions.assertSame(column, table.getColumn(column.getName().toUpperCase(java.util.Locale.ROOT)));
                }
                table.writeLock();
                try {
                    table.rebuildFullSchema();
                    Assertions.assertEquals(installed, table.getFullSchema());
                } finally {
                    table.writeUnlock();
                }
            }
            boolean successful = rebuilt || sealedOther || snapshot != null || mode.startsWith("journalPublished")
                    || mode.startsWith("journalCrash") || "delayed".equals(mode)
                    || "confirmed".equals(mode) || "removed".equals(mode) || "replayCommitted".equals(mode)
                    || "journalReady".equals(mode) || "journalSchedule".equals(mode)
                    || "journalScheduleAbort".equals(mode) || "journalScheduleLateAbort".equals(mode)
                    || "journalScheduleDraftAbort".equals(mode) || "journalSchedulePrefixBudget".equals(mode) || reopen;
            Assertions.assertEquals("lastWriter".equals(mode), admitted.get() > 0);
            if (!successful) {
                Assertions.assertNull(accepted);
                ChangelogActivationDecisionTest.drain(queue, null);
                Assertions.assertFalse(table.hasChangelog());
                Assertions.assertFalse(table.hasPendingChangelogIntent());
                Assertions.assertSame(pass.job, table.getChangelogSwitchIntent());
                for (var pair : pairs.values()) {
                    Assertions.assertNull(registry.getTabletMeta(pair.getCompanionId()));
                }
            } else {
                Assertions.assertNotNull(accepted);
                Assertions.assertTrue(table.hasChangelog());
                Assertions.assertTrue(table.hasPendingChangelogIntent());
                Assertions.assertNull(table.captureChangelogActivation(job.getJobId()));
                if (!live) {
                    Assertions.assertNull(detached.tryHandoff(queue));
                }
                if ("delayed".equals(mode) || "confirmed".equals(mode)) {
                    var rows = env.getSchemaChangeHandler().getAlterJobInfosByDb(db);
                    Assertions.assertEquals(1, rows.size(), "ordered activation vanished before journal confirmation");
                    var pending = rows.get(0);
                    Assertions.assertEquals(job.getJobId(), pending.get(0));
                    Assertions.assertEquals("RUNNING", pending.get(9));
                    Assertions.assertEquals("Awaiting changelog activation journal confirmation", pending.get(10));
                    Assertions.assertNotEquals("100%", pending.get(11));
                    Assertions.assertNull(table.captureChangelogActivation(job.getJobId()));
                    var error = Assertions.assertThrows(AnalysisException.class,
                            () -> ChangelogUtils.validateReadPeriod(table));
                    Assertions.assertTrue(error.getMessage().contains("journal confirmation"));
                }
                if ("confirmed".equals(mode)) {
                    ChangelogActivationDecisionTest.confirm(accepted);
                }
            }
            byte[] raw = ChangelogActivationDecisionTest.drain(queue, accepted);
            var coordinator = new TransactionState.TxnCoordinator(
                    TransactionState.TxnSourceType.FE, 0, "localhost", 1);
            long writer = admitted.get() > 0 ? admitted.get() : global.beginTransaction(db.getId(),
                    List.of(table.getId()), "after_order", coordinator, LoadJobSourceType.BACKEND_STREAMING, 600);
            var schema = plan(db, table, writer);
            global.registerWriteSchema(db.getId(), writer, schema);
            // Only report tablets the schema actually planned. No replay, retry or forced mapping.
            if (!schema.getChangelogMappings().isEmpty()) {
                commitMapped(global, db, table, writer);
            } else {
                commit(global, db, table, writer);
            }
            var txn = log.getTransaction(writer);
            Assertions.assertEquals(TransactionStatus.COMMITTED, txn.getTransactionStatus());
            Assertions.assertEquals(a + 1, first.getCommittedVersion());
            Assertions.assertEquals(b + 1, second.getCommittedVersion());
            Assertions.assertEquals(successful ? 1 : 0, txn.getChangelogWriteMappings(writer).size());
            if (successful) {
                Assertions.assertEquals(1000, txn.getCommitTSO());
                Assertions.assertEquals(schema.getChangelogMappings(), txn.getChangelogWriteMappings(writer));
                if (mode.startsWith("journalCrash")) {
                    int count = "journalCrashBefore".equals(mode) ? 0 : "journalCrashBetween".equals(mode) ? 1 : 2;
                    var durable = ChangelogActivationDecisionTest.interruptFlush(accepted, txn, count);
                    Assertions.assertNull(table.captureChangelogActivation(job.getJobId()));
                    Assertions.assertTrue(table.hasPendingChangelogIntent());
                    recoverInterruptedFlush(durable, initial, pass.job, txn, a, b);
                    return;
                }
                if (!"confirmed".equals(mode)) {
                    Assertions.assertNull(table.captureChangelogActivation(job.getJobId()));
                    ChangelogActivationDecisionTest.confirm(accepted);
                }
                Assertions.assertFalse(table.hasPendingChangelogIntent());
                if ("delayed".equals(mode) || "confirmed".equals(mode)) {
                    ChangelogUtils.validateReadPeriod(table);
                    var rows = env.getSchemaChangeHandler().getAlterJobInfosByDb(db);
                    Assertions.assertEquals(1, rows.size());
                    var finished = rows.get(0);
                    Assertions.assertEquals(job.getJobId(), finished.get(0));
                    Assertions.assertEquals("FINISHED", finished.get(9));
                    Assertions.assertEquals("ACTIVE period " + pass.activation.getPeriodId()
                            + " start TSO " + pass.activation.getStartTso(), finished.get(10));
                    Assertions.assertEquals("100%", finished.get(11));
                }
                if (mode.startsWith("journalSchedule")) {
                    Assertions.assertTrue(pass.activation.sameActivation(
                            table.captureChangelogActivation(job.getJobId())));
                } else {
                    Assertions.assertSame(pass.activation, table.captureChangelogActivation(job.getJobId()));
                }
                if (sealedOther) {
                    // The target writer has already committed on the new mapping. Complete
                    // the other table's original transaction without registering another sink.
                    Assertions.assertEquals(TransactionStatus.PRECOMMITTED,
                            log.getTransaction(stream).getTransactionStatus());
                    global.commitTransaction2PC(db, List.of(destination), stream, 1000);
                    Assertions.assertEquals(TransactionStatus.COMMITTED,
                            log.getTransaction(stream).getTransactionStatus());
                    Assertions.assertTrue(log.getTransaction(stream).getChangelogWriteMappings(stream).isEmpty());
                    Assertions.assertEquals(before + 1,
                            destination.getPartition(CatalogTestUtil.testPartitionId1).getCommittedVersion());
                    Assertions.assertEquals(a + 1, first.getCommittedVersion());
                    Assertions.assertEquals(b + 1, second.getCommittedVersion());
                }
                Assertions.assertArrayEquals(pass.activation.serializeForReplay().getBinaryData(), raw);
                var input = new java.io.DataInputStream(new java.io.ByteArrayInputStream(raw));
                Assertions.assertEquals(org.apache.doris.persist.OperationType.OP_CHANGELOG_ACTIVATION,
                        input.readShort());
                var record = ChangelogSwitchInfo.ActivationRecord.read(input);
                if ("replayCommitted".equals(mode)) {
                    String committed = GsonUtils.GSON.toJson(txn);
                    Env successor = CatalogTestUtil.createTestCatalog();
                    Database recoveredDb = successor.getInternalCatalog().getDbOrMetaException(db.getId());
                    OlapTable recovered = (OlapTable) recoveredDb.getTableOrMetaException(table.getId());
                    setupTable(recoveredDb, recovered);
                    for (var intent : List.of(initial, job, record.getPrepared())) {
                        successor.replayChangelogSwitchIntent(GsonUtils.GSON.fromJson(
                                GsonUtils.GSON.toJson(intent), ChangelogSwitchInfo.class));
                    }
                    successor.replayChangelogActivation(record);
                    GlobalTransactionMgr recoveredMgr = (GlobalTransactionMgr) successor.getGlobalTransactionMgr();
                    recoveredMgr.setEditLog(successor.getEditLog());
                    recoveredMgr.replayUpsertTransactionState(
                            GsonUtils.GSON.fromJson(committed, TransactionState.class));
                    var pending = recoveredMgr.getTransactionState(db.getId(), writer);
                    Assertions.assertEquals(TransactionStatus.COMMITTED, pending.getTransactionStatus());
                    Assertions.assertEquals(schema.getChangelogMappings(), pending.getChangelogWriteMappings(writer));
                    Assertions.assertTrue(pending.getPublishVersionTasks().isEmpty());
                    finishMapped(recoveredMgr, recoveredDb, recovered, writer, a, b, true);
                    // A duplicate activation and a late COMMITTED entry must not resurrect this write.
                    successor.replayChangelogActivation(record);
                    recoveredMgr.replayUpsertTransactionState(
                            GsonUtils.GSON.fromJson(committed, TransactionState.class));
                    Assertions.assertEquals(TransactionStatus.VISIBLE,
                            recoveredMgr.getTransactionState(db.getId(), writer).getTransactionStatus());
                    Assertions.assertEquals(a + 1, recovered.getPartition(first.getId()).getCommittedVersion());
                    Assertions.assertEquals(b + 1, recovered.getPartition(second.getId()).getCommittedVersion());
                    Assertions.assertEquals(a + 1, recovered.getPartition(first.getId()).getVisibleVersion());
                    Assertions.assertEquals(b + 1, recovered.getPartition(second.getId()).getVisibleVersion());
                    Assertions.assertTrue(pass.activation.sameActivation(
                            recovered.captureChangelogActivation(job.getJobId())));
                    return;
                }
                env.replayChangelogActivation(record);
                Assertions.assertEquals(a + 1, first.getCommittedVersion());
                Assertions.assertEquals(b + 1, second.getCommittedVersion());
                if ("delayed".equals(mode) || "confirmed".equals(mode)
                        || mode.startsWith("journalPublished")) {
                    // After a moving cut, require the first mapped transaction to become visible
                    // on both partitions even if one companion acknowledgement arrives late.
                    finishMapped(global, db, table, writer, a, b, !"confirmed".equals(mode));
                    env.replayChangelogActivation(record);
                    Assertions.assertEquals(a + 1, first.getVisibleVersion());
                    Assertions.assertEquals(b + 1, second.getVisibleVersion());
                    Assertions.assertTrue(pass.activation.sameActivation(
                            table.captureChangelogActivation(job.getJobId())));
                }
            }
        } finally {
            Config.enable_feature_changelog = enabled;
        }
    }

    @Test
    void newWriterInvalidatesDetachedJournalBeforeItsFirstPartitionVersion() throws Exception {
        try (FakeEditLog log = new FakeEditLog(); FakeEnv fake = new FakeEnv();
                FakeTransactionIDGenerator ids = new FakeTransactionIDGenerator()) {
            Env env = CatalogTestUtil.createTestCatalog();
            GlobalTransactionMgr global = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
            global.setEditLog(env.getEditLog());
            Database db = env.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
            setupTable(db, table);
            Partition first = table.getPartition(CatalogTestUtil.testPartitionId2);
            Partition second = table.getPartition(SECOND_PARTITION);
            ChangelogSwitchInfo job = replayPreparation(env, db, table);
            long a = first.getCommittedVersion();
            long b = second.getCommittedVersion();
            env.replayChangelogSwitchIntent(job.withFrozenCut(500, Map.of(first.getId(), a, second.getId(), b)));
            Env leader = Mockito.mock(Env.class);
            Mockito.when(leader.getGlobalTransactionMgr()).thenReturn(global);
            Mockito.when(leader.isReady()).thenReturn(true);
            Mockito.when(leader.isMaster()).thenReturn(true);
            Mockito.when(leader.getInternalCatalog()).thenReturn(env.getInternalCatalog());
            ChangelogPreparation.CatchUpPass pass = ChangelogPreparation.resume(leader, table, (be, op) -> {
                Assertions.assertEquals(TChangelogPairAction.CATCH_UP, op.getAction());
                return new TStatus(TStatusCode.OK);
            });
            Assertions.assertNotNull(pass);
            Assertions.assertNotNull(pass.activation);
            var detached = pass.prepareActivation();
            Assertions.assertNotNull(detached);
            TransactionState.TxnCoordinator coordinator = new TransactionState.TxnCoordinator(
                    TransactionState.TxnSourceType.FE, 0, "localhost", 1);
            long writer = global.beginTransaction(db.getId(), List.of(table.getId()), "after_encoding", coordinator,
                    LoadJobSourceType.BACKEND_STREAMING, 600);
            Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            try {
                Assertions.assertEquals(a, first.getCommittedVersion());
                Assertions.assertEquals(b, second.getCommittedVersion());
                Assertions.assertNull(detached.takeForReplay());
                Assertions.assertFalse(table.hasChangelog());
                Assertions.assertSame(pass.job, table.getChangelogSwitchIntent());
            } finally {
                table.writeUnlock();
            }
            global.registerWriteSchema(db.getId(), writer, plan(db, table, writer));
            commit(global, db, table, writer);
            Assertions.assertEquals(TransactionStatus.COMMITTED, log.getTransaction(writer).getTransactionStatus());
            Assertions.assertEquals(a + 1, first.getCommittedVersion());
            Assertions.assertEquals(b + 1, second.getCommittedVersion());
            Assertions.assertEquals(a + 1, table.getBaseOnlyThrough(job.getJobId(), first.getId()));
            Assertions.assertEquals(b + 1, table.getBaseOnlyThrough(job.getJobId(), second.getId()));
        }
    }

    @Test
    void writerBeginsInsideQueueOfferAndCommitsWithoutResubmission() throws Exception {
        verifyWriterDuringOffer(LoadJobSourceType.BACKEND_STREAMING);
    }

    @Test
    void targetBatchDuringOfferInvalidatesOnlyTheCandidate() throws Exception {
        verifyWriterDuringOffer(LoadJobSourceType.BATCH_LOAD_JOB);
    }

    private void verifyWriterDuringOffer(LoadJobSourceType kind) throws Exception {
        try (FakeEditLog log = new FakeEditLog(); FakeEnv fake = new FakeEnv();
                FakeTransactionIDGenerator ids = new FakeTransactionIDGenerator()) {
            Env env = CatalogTestUtil.createTestCatalog();
            GlobalTransactionMgr global = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
            global.setEditLog(env.getEditLog());
            Database db = env.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
            setupTable(db, table);
            Partition first = table.getPartition(CatalogTestUtil.testPartitionId2);
            Partition second = table.getPartition(SECOND_PARTITION);
            ChangelogSwitchInfo job = replayPreparation(env, db, table);
            long a = first.getCommittedVersion();
            long b = second.getCommittedVersion();
            env.replayChangelogSwitchIntent(job.withFrozenCut(500, Map.of(first.getId(), a, second.getId(), b)));
            Env leader = Mockito.mock(Env.class);
            Mockito.when(leader.getGlobalTransactionMgr()).thenReturn(global);
            Mockito.when(leader.isReady()).thenReturn(true);
            Mockito.when(leader.isMaster()).thenReturn(true);
            Mockito.when(leader.getInternalCatalog()).thenReturn(env.getInternalCatalog());
            ChangelogPreparation.CatchUpPass pass = ChangelogPreparation.resume(leader, table, (be, op) -> {
                Assertions.assertEquals(TChangelogPairAction.CATCH_UP, op.getAction());
                return new TStatus(TStatusCode.OK);
            });
            Assertions.assertNotNull(pass);
            Assertions.assertNotNull(pass.activation);
            var detached = pass.prepareActivation();
            Assertions.assertNotNull(detached);
            CountDownLatch offered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            var queue = new LinkedBlockingQueue<EditLog.EditLogItem>() {
                @Override
                public boolean offer(EditLog.EditLogItem item) {
                    Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
                    boolean result = super.offer(item);
                    offered.countDown();
                    try {
                        Assertions.assertTrue(release.await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException ex) {
                        throw new AssertionError(ex);
                    }
                    return result;
                }
            };
            ExecutorService worker = Executors.newSingleThreadExecutor();
            long writer;
            try {
                var order = worker.submit(() -> detached.tryOrder(queue));
                Assertions.assertTrue(offered.await(10, TimeUnit.SECONDS));
                TransactionState.TxnCoordinator coordinator = new TransactionState.TxnCoordinator(
                        TransactionState.TxnSourceType.FE, 0, "localhost", 1);
                writer = global.beginTransaction(db.getId(), List.of(table.getId()), "after_encoding", coordinator,
                        kind, 600);
                Assertions.assertEquals(a, first.getCommittedVersion());
                Assertions.assertEquals(b, second.getCommittedVersion());
                release.countDown();
                Assertions.assertNull(order.get(10, TimeUnit.SECONDS));
                Assertions.assertNull(detached.tryOrder(queue));
                Assertions.assertEquals(1, queue.size());
                Assertions.assertThrows(IllegalStateException.class, queue.remove()::await);
                Assertions.assertFalse(table.hasChangelog());
            } finally {
                release.countDown();
                worker.shutdownNow();
            }
            global.registerWriteSchema(db.getId(), writer, plan(db, table, writer));
            commit(global, db, table, writer);
            Assertions.assertEquals(TransactionStatus.COMMITTED, log.getTransaction(writer).getTransactionStatus());
            Assertions.assertEquals(a + 1, first.getCommittedVersion());
            Assertions.assertEquals(b + 1, second.getCommittedVersion());
            Assertions.assertEquals(a + 1, table.getBaseOnlyThrough(job.getJobId(), first.getId()));
            Assertions.assertEquals(b + 1, table.getBaseOnlyThrough(job.getJobId(), second.getId()));
        }
    }

    private static void precommitOtherTable(GlobalTransactionMgr global, Database db, OlapTable other, long id)
            throws Exception {
        var reports = List.of(new TabletCommitInfo(CatalogTestUtil.testTabletId1, CatalogTestUtil.testBackendId1),
                new TabletCommitInfo(CatalogTestUtil.testTabletId1, CatalogTestUtil.testBackendId2),
                new TabletCommitInfo(CatalogTestUtil.testTabletId1, CatalogTestUtil.testBackendId3));
        global.preCommitTransaction2PC(db, List.of(other), id, reports, 1000, null);
    }

    @Test
    void unrelatedTwoPhaseStreamStopsDeferringCutOnlyAfterItsDestinationIsSealed() throws Exception {
        try (FakeEditLog log = new FakeEditLog(); FakeEnv fake = new FakeEnv();
                FakeTransactionIDGenerator ids = new FakeTransactionIDGenerator()) {
            Env env = CatalogTestUtil.createTestCatalog();
            GlobalTransactionMgr global = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
            global.setEditLog(env.getEditLog());
            Database db = env.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
            OlapTable other = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId1);
            setupTable(db, table);
            var job = replayPreparation(env, db, table);
            long id = beginStream(global, db, other, "sealed_other");
            global.registerWriteSchema(db.getId(), id, TxnWriteSchemaSnapshot.capture(other, false));
            var joining = global.inspectChangelogCommits(job);
            Assertions.assertEquals(ChangelogWritePlan.Status.MAY_JOIN, joining.getPendingWrites().get(id));
            Assertions.assertFalse(joining.canFreeze(job, global));
            var partition = other.getPartition(CatalogTestUtil.testPartitionId1);
            long previous = partition.getCommittedVersion();
            precommitOtherTable(global, db, other, id);
            String image = GsonUtils.GSON.toJson(log.getTransaction(id));
            var sealed = global.inspectChangelogCommits(job);
            Assertions.assertTrue(sealed.stillClearFor(job), "sealed stream only writes the other table");
            Assertions.assertTrue(sealed.canFreeze(job, global));
            Assertions.assertEquals(previous, partition.getCommittedVersion());
            global.commitTransaction2PC(db, List.of(other), id, 1000);
            Assertions.assertEquals(previous + 1, partition.getCommittedVersion());
            Assertions.assertEquals(TransactionStatus.COMMITTED, log.getTransaction(id).getTransactionStatus());
            Assertions.assertFalse(sealed.stillClearFor(job));

            Env successor = CatalogTestUtil.createTestCatalog();
            Database target = successor.getInternalCatalog().getDbOrMetaException(db.getId());
            OlapTable restored = (OlapTable) target.getTableOrMetaException(table.getId());
            setupTable(target, restored);
            var recovered = replayPreparation(successor, target, restored);
            GlobalTransactionMgr manager = (GlobalTransactionMgr) successor.getGlobalTransactionMgr();
            TransactionState replay = GsonUtils.GSON.fromJson(image, TransactionState.class);
            Assertions.assertEquals(ChangelogWritePlan.Status.MAY_JOIN, replay.getChangelogWriteStatus(recovered));
            manager.replayUpsertTransactionState(replay);
            var again = manager.inspectChangelogCommits(recovered);
            Assertions.assertTrue(again.canFreeze(recovered, manager));
            Assertions.assertTrue(again.stillClearFor(recovered));
            replay.setTableIdList(List.of(other.getId(), table.getId()));
            Assertions.assertFalse(again.stillClearFor(recovered));
            Assertions.assertFalse(manager.inspectChangelogCommits(recovered).canFreeze(recovered, manager));
        }
    }

    @FunctionalInterface
    private interface StreamTransition {
        void apply(long replica) throws Exception;
    }

    private static StreamTransition streamTransition(Env env, StreamTransition transition) {
        // Only the synthetic transaction callbacks share history and a test journal.
        // The two incoming requests and evidence lookups may still run concurrently.
        Thread owner = Thread.currentThread();
        Object order = new Object();
        return replica -> {
            synchronized (order) {
                if (Thread.currentThread() == owner) {
                    transition.apply(replica);
                } else {
                    // Mockito static scopes belong to a single thread. Bind the same catalog
                    // on a borrowed RPC worker only for this callback, then release its scope.
                    try (FakeEnv worker = new FakeEnv()) {
                        Assertions.assertSame(env, Env.getCurrentEnv());
                        transition.apply(replica);
                    }
                }
            }
        };
    }

    @Test
    void sealedStreamCanCommitAfterLiveHandoff() throws Exception {
        checkStreamHandoff(false, false);
    }

    @Test
    void changedRowsetRejectsTheSealedHandoff() throws Exception {
        checkStreamHandoff(true, false);
    }

    @Test
    void newWriterInvalidatesAPreparedStreamHandoff() throws Exception {
        checkStreamHandoff(false, true);
    }

    @Test
    void sealedStreamKeepsItsPrecommitBeforeActivationIsDurable() throws Exception {
        checkStreamHandoff(false, false, 0);
    }

    @Test
    void sealedStreamCommitsOnSuccessorAfterOnlyActivationIsDurable() throws Exception {
        checkStreamHandoff(false, false, 1);
    }

    @Test
    void sealedStreamReplaysOnceWhenBothEntriesAreDurable() throws Exception {
        checkStreamHandoff(false, false, 2);
    }

    private void checkStreamHandoff(boolean changed, boolean join) throws Exception {
        checkStreamHandoff(changed, join, null);
    }

    @Test
    void sealedStreamCannotReuseFirstPartitionHistory() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(CatalogTestUtil.testPartitionId2));
    }

    @Test
    void sealedStreamCannotReuseSecondPartitionHistory() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(SECOND_PARTITION));
    }

    @Test
    void sealedStreamCanCrossAfterDistinctVisibleHistory() throws Exception {
        checkStreamHandoff(false, false, null, Set.of());
    }

    private void checkStreamHandoff(boolean changed, boolean join, Integer durableCount) throws Exception {
        checkStreamHandoff(changed, join, durableCount, null);
    }

    private long publishWhileSealed(Env env, GlobalTransactionMgr global, Database db, OlapTable table,
            ChangelogSwitchInfo job) throws Exception {
        var clock = Mockito.mock(org.apache.doris.tso.TSOService.class);
        Mockito.when(clock.tryAllocateStagedCommitTso(env)).thenReturn(501L);
        var original = env.getTSOService();
        Deencapsulation.setField(env, "tsoService", clock);
        try {
            long earlier = commitBase(global, db, table, "visible_while_sealed");
            finishBase(global, db, table, earlier);
            var source = global.getTransactionState(db.getId(), earlier).getPublishedChangelogSource(job);
            Assertions.assertNotNull(source);
            Assertions.assertTrue(source.isBaseOnly());
            Assertions.assertEquals(501L, source.getEventTso());
            return earlier;
        } finally {
            Deencapsulation.setField(env, "tsoService", original);
        }
    }

    @Test
    void refreshSealedStreamWhenFirstPrefixOverlapsCommit() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 1);
    }

    @Test
    void refreshSealedStreamWhenLastPrefixOverlapsCommit() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 2);
    }

    @Test
    void refreshSealedStreamRejectsChangedRowset() throws Exception {
        checkStreamHandoff(true, false, null, Set.of(), 2);
    }

    private void checkStreamHandoff(boolean changed, boolean join, Integer durableCount,
            Set<Long> reusedPartitions) throws Exception {
        checkStreamHandoff(changed, join, durableCount, reusedPartitions, 0);
    }

    @Test
    void refreshSealedStreamOnRollbackDuringFirstEvent() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 0, 1);
    }

    @Test
    void refreshSealedStreamOnRollbackDuringLastEvent() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 0, 2);
    }

    @Test
    void rollbackCannotMaskChangedSealedRowset() throws Exception {
        checkStreamHandoff(true, false, null, Set.of(), 0, 2);
    }

    private void checkStreamHandoff(boolean changed, boolean join, Integer durableCount,
            Set<Long> reusedPartitions, int overlapAt) throws Exception {
        checkStreamHandoff(changed, join, durableCount, reusedPartitions, overlapAt, 0);
    }

    private void checkStreamHandoff(boolean changed, boolean join, Integer durableCount,
            Set<Long> reusedPartitions, int overlapAt, int rollbackAt) throws Exception {
        checkStreamHandoff(changed, join, durableCount, reusedPartitions, overlapAt, rollbackAt, 0);
    }

    @Test
    void refreshAfterCommitDuringFirstSealedReread() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 0, 0, 3);
    }

    @Test
    void refreshAfterCommitDuringLastSealedReread() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 0, 0, 4);
    }

    @Test
    void lateRefreshRejectsChangedSealedSource() throws Exception {
        checkStreamHandoff(true, false, null, Set.of(), 0, 0, 4);
    }

    private void checkStreamHandoff(boolean changed, boolean join, Integer durableCount,
            Set<Long> reusedPartitions, int overlapAt, int rollbackAt, int publishAtRead) throws Exception {
        checkStreamHandoff(changed, join, durableCount, reusedPartitions, overlapAt, rollbackAt, publishAtRead, null);
    }

    @Test
    void collectingStreamSealsDuringFirstHistoricalEvent() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 0, 0, 0, ChangelogWritePlan.Status.COLLECTING);
    }

    @Test
    void joiningStreamSealsDuringLastHistoricalEvent() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 0, 0, 0, ChangelogWritePlan.Status.MAY_JOIN);
    }

    @Test
    void newlySealedStreamStillNeedsTheSameRowset() throws Exception {
        checkStreamHandoff(true, false, null, Set.of(), 0, 0, 0, ChangelogWritePlan.Status.COLLECTING);
    }

    private void sealForHandoff(GlobalTransactionMgr global, Database db, OlapTable table, long id, long be)
            throws Exception {
        global.preCommitTransaction2PC(db, List.of(table), id, List.of(
                new TabletCommitInfo(CatalogTestUtil.testTabletId2, be),
                new TabletCommitInfo(SECOND_TABLET, be)), 1000, null);
    }

    private enum PeerRollback {
        NONE, RETAINED, EXPIRED, LAST_RETAINED, LAST_EXPIRED
    }

    @Test
    void expiredFinalRollbackCannotCertifyHistory() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 0, 0, 0,
                ChangelogWritePlan.Status.COLLECTING, PeerRollback.LAST_EXPIRED);
    }

    @Test
    void expiredLateBindingRollbackCannotCertifyHistory() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 0, 0, 0,
                ChangelogWritePlan.Status.MAY_JOIN, PeerRollback.LAST_EXPIRED);
    }

    @Test
    void retainedFinalRollbackAllowsFreshVerification() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 0, 0, 0,
                ChangelogWritePlan.Status.COLLECTING, PeerRollback.LAST_RETAINED);
    }

    @Test
    void retainedLateBindingRollbackAllowsFreshVerification() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 0, 0, 0,
                ChangelogWritePlan.Status.MAY_JOIN, PeerRollback.LAST_RETAINED);
    }

    @Test
    void sealWhileCollectingPeerRollsBack() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 0, 0, 0,
                ChangelogWritePlan.Status.COLLECTING, PeerRollback.RETAINED);
    }

    @Test
    void lateBindingAndPeerRollbackAtEndOfHistory() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 0, 0, 0,
                ChangelogWritePlan.Status.MAY_JOIN, PeerRollback.RETAINED);
    }

    @Test
    void peerRollbackCannotHideChangedRowset() throws Exception {
        checkStreamHandoff(true, false, null, Set.of(), 0, 0, 0,
                ChangelogWritePlan.Status.COLLECTING, PeerRollback.RETAINED);
    }

    @Test
    void missingRollbackDoesNotAuthorizeTheSurvivor() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 0, 0, 0,
                ChangelogWritePlan.Status.COLLECTING, PeerRollback.EXPIRED);
    }

    private void checkStreamHandoff(boolean changed, boolean join, Integer durableCount, Set<Long> reusedPartitions,
            int overlapAt, int rollbackAt, int publishAtRead, ChangelogWritePlan.Status sealFrom) throws Exception {
        checkStreamHandoff(changed, join, durableCount, reusedPartitions, overlapAt, rollbackAt,
                publishAtRead, sealFrom, PeerRollback.NONE);
    }

    @Test
    void secondStreamSealsOnFirstHistoricalLeg() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 0, 0, 0, null, PeerRollback.NONE, 1);
    }

    @Test
    void secondStreamSealsOnLastHistoricalLeg() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 0, 0, 0, null, PeerRollback.NONE, 2);
    }

    @Test
    void arrivalDoesNotMaskChangedSealedRowset() throws Exception {
        checkStreamHandoff(true, false, null, Set.of(), 0, 0, 0, null, PeerRollback.NONE, 1);
    }

    @Test
    void writerAfterArrivalStillInvalidatesAdmission() throws Exception {
        checkStreamHandoff(false, true, null, Set.of(), 0, 0, 0, null, PeerRollback.NONE, 2);
    }

    private void checkStreamHandoff(boolean changed, boolean join, Integer durableCount, Set<Long> reusedPartitions,
            int overlapAt, int rollbackAt, int publishAtRead, ChangelogWritePlan.Status sealFrom,
            PeerRollback rollback) throws Exception {
        checkStreamHandoff(changed, join, durableCount, reusedPartitions, overlapAt, rollbackAt,
                publishAtRead, sealFrom, rollback, 0);
    }

    private enum TailRace {
        NONE, FIRST, LAST, LOST, CHURN, ARRIVAL_FIRST, ARRIVAL_LAST, ARRIVAL_HELD
    }

    @Test
    void collectorDuringSealedTailFirstRead() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 1, 0, 0, null,
                PeerRollback.NONE, 0, TailRace.ARRIVAL_FIRST);
    }

    @Test
    void collectorDuringSealedTailLastRead() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 1, 0, 0, null,
                PeerRollback.NONE, 0, TailRace.ARRIVAL_LAST);
    }

    @Test
    void collectorDuringSealedTailStillPending() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 1, 0, 0, null,
                PeerRollback.NONE, 0, TailRace.ARRIVAL_HELD);
    }

    @Test
    void collectorDuringSealedTailChangedRowset() throws Exception {
        checkStreamHandoff(true, false, null, Set.of(), 1, 0, 0, null,
                PeerRollback.NONE, 0, TailRace.ARRIVAL_FIRST);
    }

    @Test
    void collectorDuringSealedTailWriterAtOffer() throws Exception {
        checkStreamHandoff(false, true, null, Set.of(), 1, 0, 0, null,
                PeerRollback.NONE, 0, TailRace.ARRIVAL_LAST);
    }

    @Test
    void resampleWhenWriterFinishesDuringFirstTailRead() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 1, 0, 0, null, PeerRollback.NONE, 0, TailRace.FIRST);
    }

    @Test
    void resampleWhenWriterFinishesDuringLastTailRead() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 1, 0, 0, null, PeerRollback.NONE, 0, TailRace.LAST);
    }

    @Test
    void restartedTailStillChecksRowsetIdentity() throws Exception {
        checkStreamHandoff(true, false, null, Set.of(), 1, 0, 0, null, PeerRollback.NONE, 0, TailRace.FIRST);
    }

    @Test
    void restartedTailStillRejectsANewWriter() throws Exception {
        checkStreamHandoff(false, true, null, Set.of(), 1, 0, 0, null, PeerRollback.NONE, 0, TailRace.LAST);
    }

    @Test
    void unconfirmedTailAloneCannotStartAnotherRead() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 1, 0, 0, null, PeerRollback.NONE, 0, TailRace.LOST);
    }

    @Test
    void tailChurnCannotExceedRefreshLimit() throws Exception {
        checkStreamHandoff(false, false, null, Set.of(), 1, 0, 0, null, PeerRollback.NONE, 0, TailRace.CHURN);
    }

    private void checkStreamHandoff(boolean changed, boolean join, Integer durableCount, Set<Long> reusedPartitions,
            int overlapAt, int rollbackAt, int publishAtRead, ChangelogWritePlan.Status sealFrom,
            PeerRollback rollback, int newcomerAt) throws Exception {
        checkStreamHandoff(changed, join, durableCount, reusedPartitions, overlapAt, rollbackAt,
                publishAtRead, sealFrom, rollback, newcomerAt, TailRace.NONE);
    }

    @SuppressWarnings("unchecked")
    private void checkStreamHandoff(boolean changed, boolean join, Integer durableCount, Set<Long> reusedPartitions,
            int overlapAt, int rollbackAt, int publishAtRead, ChangelogWritePlan.Status sealFrom,
            PeerRollback rollback, int newcomerAt, TailRace race) throws Exception {
        boolean enabled = Config.enable_feature_changelog;
        try (FakeEditLog log = new FakeEditLog(); FakeEnv fake = new FakeEnv();
                FakeTransactionIDGenerator ids = new FakeTransactionIDGenerator()) {
            // FE service tests can leave connection metrics initialized in this JVM.
            // Auth reads the serving catalog before createTestCatalog installs its own.
            if (Env.getServingEnv() == null) {
                FakeEnv.setEnv(Mockito.mock(Env.class));
            }
            Env env = CatalogTestUtil.createTestCatalog();
            GlobalTransactionMgr global = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
            global.setEditLog(env.getEditLog());
            Database db = env.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
            setupTable(db, table);
            var initial = buildPreparation(db, table);
            env.replayChangelogSwitchIntent(initial);
            env.replayChangelogSwitchIntent(initial.prepared());
            var prepared = table.getChangelogSwitchIntent();
            long id = beginStream(global, db, table, "cross_cut");
            boolean lateJoin = sealFrom == ChangelogWritePlan.Status.MAY_JOIN;
            if (!lateJoin) {
                registerBase(global, db, table, id);
            }
            long be = CatalogTestUtil.testBackendId1;
            if (sealFrom == null) {
                sealForHandoff(global, db, table, id, be);
            }
            env.replayChangelogSwitchIntent(prepared.withFrozenCut(500, prepared.getPartitionVersions()));
            var job = table.getChangelogSwitchIntent();
            boolean collision = reusedPartitions != null && !reusedPartitions.isEmpty();
            var earlier = new AtomicLong(-1);
            if (reusedPartitions != null && overlapAt == 0 && publishAtRead == 0) {
                earlier.set(publishWhileSealed(env, global, db, table, job));
            }
            boolean last = rollback == PeerRollback.LAST_EXPIRED || rollback == PeerRollback.LAST_RETAINED;
            long abortId = last || rollback == PeerRollback.NONE ? -1 : beginStream(global, db, table, "other_writer");
            if (abortId > 0) {
                registerBase(global, db, table, abortId);
                Assertions.assertEquals(Set.of(id, abortId), global.inspectChangelogCommits(job)
                        .getPendingWrites().keySet());
            }
            var newcomer = new AtomicLong(-1);
            var inspected = new ArrayList<Long>();
            int publishedPair = ((publishAtRead + 1) / 2) * 2;
            int normalReads = overlapAt == 0 && rollbackAt == 0 ? publishedPair + 4 : 6;
            boolean arrival = race == TailRace.ARRIVAL_FIRST || race == TailRace.ARRIVAL_LAST
                    || race == TailRace.ARRIVAL_HELD;
            int interruptedAt = race == TailRace.FIRST ? 3 : race == TailRace.LAST ? 4 : 0;
            int arrivesAt = race == TailRace.ARRIVAL_LAST ? 4 : 3;
            int expectedReads = interruptedAt > 0 || arrival ? 8 : newcomerAt == 0 ? normalReads : 10;
            var history = new ArrayList<Long>();
            Env leader = Mockito.mock(Env.class);
            Mockito.when(leader.getGlobalTransactionMgr()).thenReturn(global);
            Mockito.when(leader.isReady()).thenReturn(true);
            Mockito.when(leader.isMaster()).thenReturn(true);
            Mockito.when(leader.getInternalCatalog()).thenReturn(env.getInternalCatalog());
            Mockito.when(leader.getTabletInvertedIndex()).thenReturn(env.getTabletInvertedIndex());
            installHandoffBackend(leader);
            GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
            var client = Mockito.mock(BackendService.Client.class);
            Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class))).thenReturn(client);
            var peer = new TNetworkAddress("127.0.0.1", 50233);
            var reads = new ArrayList<Long>();
            var prefixes = new ArrayList<Long>();
            // Either RPC may be first. Bind the test catalog only for the injected
            // transaction and order its journal, without serializing dispatch or lookup.
            StreamTransition onPrefix = streamTransition(env, replica -> {
                prefixes.add(replica);
                if (prefixes.size() == overlapAt) {
                    Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
                    earlier.set(publishWhileSealed(env, global, db, table, job));
                }
            });
            Mockito.when(client.switchChangelogPair(Mockito.any())).thenAnswer(call -> {
                TChangelogPairRequest pair = call.getArgument(0);
                Assertions.assertEquals(TChangelogPairAction.CATCH_UP, pair.getAction());
                var ask = new TChangelogReplicaLookup().setDispatchId(pair.getDispatchId().deepCopy())
                        .setLeaderEpoch(pair.getLeaderEpoch()).setBackendId(be).setProcessEpoch(5001L)
                        .setBaseReplicaId(pair.getBaseReplicaId()).setPathHash(pair.getPathHash());
                var receipt = ChangelogPreparation.lookupPreparation(peer, ask);
                Assertions.assertEquals(ask.getDispatchId(), receipt.getDispatchId());
                onPrefix.apply(pair.getBaseReplicaId());
                return new TStatus(TStatusCode.OK);
            });
            // An independent pair must already be in flight when a synthetic writer intervenes.
            // Keep the actual requests concurrent. Only the test journal and read order are serialized.
            var arrived = new CyclicBarrier(2);
            StreamTransition onInspection = streamTransition(env, step -> {
                int ordinal = Math.toIntExact(step);
                if (arrival && ordinal == arrivesAt) {
                    Assertions.assertTrue(history.isEmpty());
                    Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
                    long next = beginStream(global, db, table, "collect_during_sealed_tail");
                    newcomer.set(next);
                    registerBase(global, db, table, next);
                    var writers = global.inspectChangelogCommits(job);
                    Assertions.assertEquals(Set.of(id), writers.getPrecommitted());
                    Assertions.assertEquals(ChangelogWritePlan.Status.COLLECTING, writers.getPendingWrites().get(next));
                    Assertions.assertFalse(writers.canInspectSealed(job, global));
                }
                if (ordinal == 3 && race == TailRace.LOST) {
                    throw new TException("lost reply without an overlapping writer");
                }
                if (ordinal == interruptedAt || (race == TailRace.CHURN && ordinal >= 3 && ordinal % 2 == 1)) {
                    Assertions.assertTrue(history.isEmpty());
                    Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
                    abortDuringPrefix(env, env, job, ordinal);
                }
                if (ordinal == publishAtRead) {
                    Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
                    earlier.set(publishWhileSealed(env, global, db, table, job));
                    Assertions.assertEquals(TransactionStatus.PRECOMMITTED,
                            global.getTransactionState(db.getId(), id).getTransactionStatus());
                }
            });
            Mockito.when(client.inspectChangelogWrite(Mockito.any())).thenAnswer(call -> {
                TChangelogInspectRequest read = call.getArgument(0);
                Assertions.assertEquals(read, handoffReply(peer, read.getDispatch()).getInspection());
                if (read.isSetVisibleVersion()) {
                    Assertions.assertEquals(earlier.get(), read.getPlan().getWriteTxnId());
                    Assertions.assertEquals(job.getPartitionVersions().get(read.getPartitionId()) + 1,
                            read.getVisibleVersion());
                    var copy = read.deepCopy();
                    copy.unsetDispatch();
                    long leg = read.getBaseReplicaId();
                    String label = reusedPartitions.contains(read.getPartitionId()) ? "pending-" : "visible-";
                    return new TChangelogInspectResult().setStatus(new TStatus(TStatusCode.OK)).setObserved(copy)
                            .setBaseUid(new TUniqueId(1, leg)).setCompanionUid(new TUniqueId(2, leg))
                            .setLoadId(new TUniqueId(3, earlier.get())).setRowsetId(label + leg);
                }
                Assertions.assertTrue(read.isVerifyPendingLsns());
                long writer = read.getPlan().getWriteTxnId();
                Assertions.assertTrue(writer == id || (newcomer.get() > 0 && writer == newcomer.get()));
                Assertions.assertFalse(read.isSetCommitTso() || read.isSetVisibleVersion());
                long replica = read.getBaseReplicaId();
                if (race != TailRace.NONE || publishAtRead > 0) {
                    arrived.await(15, TimeUnit.SECONDS);
                }
                int ordinal;
                synchronized (reads) {
                    inspected.add(writer);
                    reads.add(replica);
                    ordinal = reads.size();
                    onInspection.apply(ordinal);
                }
                var observed = read.deepCopy();
                observed.unsetDispatch();
                String prefix = writer == id ? "pending-" : "newcomer-";
                String rowset = (changed && ordinal == expectedReads ? "changed-" : prefix) + replica;
                return new TChangelogInspectResult().setStatus(new TStatus(TStatusCode.OK)).setObserved(observed)
                        .setBaseUid(new TUniqueId(1, replica)).setCompanionUid(new TUniqueId(2, replica))
                        .setLoadId(new TUniqueId(3, writer)).setRowsetId(rowset);
            });
            StreamTransition onDerived = streamTransition(env, replica -> {
                history.add(replica);
                if (arrival && history.size() == 1 && race != TailRace.ARRIVAL_HELD) {
                    Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
                    Assertions.assertEquals(4, reads.size(), "no pending RPC during collection");
                    global.abortTransaction(db.getId(), newcomer.get(), "collector rolled back during derivation");
                    Assertions.assertEquals(TransactionStatus.ABORTED,
                            global.getTransactionState(db.getId(), newcomer.get()).getTransactionStatus());
                }
                if (history.size() == newcomerAt) {
                    Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
                    Assertions.assertEquals(List.of(id, id), inspected);
                    long next = beginStream(global, db, table, "newly_registered");
                    newcomer.set(next);
                    registerBase(global, db, table, next);
                    Assertions.assertFalse(global.inspectChangelogCommits(job).canInspectSealed(job, global));
                    sealForHandoff(global, db, table, next, be);
                    Assertions.assertEquals(Set.of(id, next), global.inspectChangelogCommits(job).getPrecommitted());
                }
                boolean transition = sealFrom != null && history.size() == (lateJoin ? 2 : 1);
                if (transition && last) {
                    Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
                    Assertions.assertEquals(Map.of(id, sealFrom),
                            global.inspectChangelogCommits(job).getPendingWrites());
                    global.abortTransaction(db.getId(), id, "last writer aborted");
                    var aborted = global.getTransactionState(db.getId(), id);
                    Assertions.assertEquals(TransactionStatus.ABORTED, aborted.getTransactionStatus());
                    Assertions.assertNull(aborted.getPublishedChangelogSource(job));
                    if (rollback == PeerRollback.LAST_EXPIRED) {
                        global.cleanLabel(db.getId(), "cross_cut", false);
                        Assertions.assertNull(global.getTransactionState(db.getId(), id));
                    }
                    Assertions.assertTrue(global.inspectChangelogCommits(job).getPendingWrites().isEmpty());
                } else if (transition) {
                    Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
                    Assertions.assertTrue(reads.isEmpty(), "open stream must not grant replica inspection");
                    Assertions.assertEquals(sealFrom, global.inspectChangelogCommits(job).getPendingWrites().get(id));
                    if (lateJoin) {
                        registerBase(global, db, table, id);
                    }
                    sealForHandoff(global, db, table, id, be);
                    if (abortId > 0) {
                        Assertions.assertFalse(global.inspectChangelogCommits(job).canInspectSealed(job, global));
                        global.abortTransaction(db.getId(), abortId, "other writer aborted");
                        var aborted = global.getTransactionState(db.getId(), abortId);
                        Assertions.assertEquals(TransactionStatus.ABORTED, aborted.getTransactionStatus());
                        Assertions.assertNull(aborted.getPublishedChangelogSource(job));
                        if (rollback == PeerRollback.EXPIRED) {
                            global.cleanLabel(db.getId(), "other_writer", false);
                            Assertions.assertNull(global.getTransactionState(db.getId(), abortId));
                        }
                    }
                    Assertions.assertTrue(global.inspectChangelogCommits(job).canInspectSealed(job, global));
                }
                if (history.size() == rollbackAt) {
                    Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
                    abortDuringPrefix(env, env, job, rollbackAt);
                    Assertions.assertEquals(TransactionStatus.PRECOMMITTED,
                            global.getTransactionState(db.getId(), id).getTransactionStatus());
                }
            });
            Mockito.when(client.deriveChangelogEvents(Mockito.any())).thenAnswer(call -> {
                TChangelogDeriveRequest derive = call.getArgument(0);
                Assertions.assertEquals(derive, handoffReply(peer, derive.getDispatch()).getDerivation());
                Assertions.assertEquals(501L, derive.getEventTso());
                var read = derive.getSource().getObserved();
                Assertions.assertEquals(earlier.get(), read.getPlan().getWriteTxnId());
                long replica = read.getBaseReplicaId();
                onDerived.apply(replica);
                var observed = derive.deepCopy();
                observed.unsetDispatch();
                return new TChangelogDeriveResult().setStatus(new TStatus(TStatusCode.OK)).setObserved(observed)
                        .setEventRows(1).setEventRowsetId("event-" + replica);
            });
            var pass = ChangelogPreparation.resume(leader, table, ChangelogPreparation.client(leader, pool));
            Assertions.assertNotNull(pass);
            if (arrival) {
                Assertions.assertTrue(newcomer.get() > 0);
                Assertions.assertEquals(2, history.size(), "missing visible suffix during collection");
                Assertions.assertEquals(job.getPlacement().getPairs().keySet(), Set.copyOf(history));
                if (race == TailRace.ARRIVAL_HELD) {
                    Assertions.assertEquals(4, reads.size());
                    Assertions.assertNull(pass.prepareActivation());
                    Assertions.assertFalse(table.hasChangelog());
                    global.abortTransaction(db.getId(), newcomer.get(), "end held collector");
                    commitSealed(env, global, db, table, id);
                    finishBase(global, db, table, id);
                    verifySealedSource(job, global.getTransactionState(db.getId(), id), table, false, 2);
                    return;
                }
            }
            if (race == TailRace.LOST || race == TailRace.CHURN) {
                // One initial pair. A lost reply exhausts its pair without a new attempt.
                // Repeated rollbacks consume exactly four refresh attempts, two distinct legs each.
                Assertions.assertEquals(race == TailRace.LOST ? 4 : 10, reads.size());
                for (int i = 0; i < reads.size(); i += 2) {
                    Assertions.assertEquals(job.getPlacement().getPairs().keySet(),
                            Set.copyOf(reads.subList(i, i + 2)));
                }
                Assertions.assertTrue(history.isEmpty());
                Assertions.assertNull(pass.prepareActivation());
                Assertions.assertFalse(table.hasChangelog());
                commitSealed(env, global, db, table, id);
                finishBase(global, db, table, id);
                verifySealedSource(job, global.getTransactionState(db.getId(), id), table, false, 2);
                return;
            }
            if (interruptedAt > 0) {
                Assertions.assertEquals(expectedReads, reads.size());
                Assertions.assertEquals(2, history.size(), "derive exactly once per replica");
            }
            if (last) {
                Assertions.assertEquals(2, history.size());
                Assertions.assertEquals(job.getPlacement().getPairs().keySet(), Set.copyOf(history));
                Assertions.assertTrue(reads.isEmpty());
                if (rollback == PeerRollback.LAST_EXPIRED) {
                    Assertions.assertNull(pass.prepareActivation(), "missing last rollback proof");
                } else {
                    Assertions.assertNotNull(pass.prepareActivation());
                }
                Assertions.assertFalse(table.hasChangelog());
                return;
            }
            if (newcomerAt > 0) {
                Assertions.assertEquals(2, history.size(), "a new writer must not duplicate the visible prefix");
                Assertions.assertEquals(10, inspected.size(), "new stream deferred both sealed writes");
                for (int offset : List.of(2, 6)) {
                    for (long stream : List.of(id, newcomer.get())) {
                        var targets = new HashSet<Long>();
                        for (int leg = offset; leg < offset + 4; leg++) {
                            if (inspected.get(leg) == stream) {
                                targets.add(reads.get(leg));
                            }
                        }
                        Assertions.assertEquals(job.getPlacement().getPairs().keySet(), targets);
                    }
                }
            }
            Assertions.assertEquals(ChangelogWritePlan.CommitStatus.PENDING_WRITES, pass.commitStatus);
            Assertions.assertEquals(TransactionStatus.PRECOMMITTED, log.getTransaction(id).getTransactionStatus());
            var replicas = job.getPlacement().getPairs().keySet();
            if (sealFrom != null) {
                Assertions.assertEquals(2, history.size(), "duplicate historical event during stream precommit");
                if (rollback == PeerRollback.EXPIRED) {
                    Assertions.assertTrue(reads.isEmpty());
                    Assertions.assertNull(pass.prepareActivation());
                    Assertions.assertFalse(table.hasChangelog());
                    commitSealed(env, global, db, table, id);
                    finishBase(global, db, table, id);
                    verifySealedSource(job, global.getTransactionState(db.getId(), id), table, false, 2);
                    return;
                }
                Assertions.assertEquals(4, reads.size(), "sealed writer was not resampled during catch-up");
            }
            if (publishAtRead > 0) {
                Assertions.assertTrue(earlier.get() > 0);
                Assertions.assertEquals(expectedReads, reads.size(), "lost refresh during sealed confirmation");
                Assertions.assertEquals(2, history.size(), "commit must be derived once on both replicas");
                Assertions.assertEquals(replicas, Set.copyOf(reads.subList(2, publishedPair)));
            }
            boolean emptyAtStart = earlier.get() == -1 || overlapAt > 0 || publishAtRead > 0;
            Assertions.assertEquals(emptyAtStart ? replicas : Set.of(), Set.copyOf(prefixes));
            Assertions.assertEquals(earlier.get() == -1 ? Set.of() : replicas, Set.copyOf(history));
            if (rollbackAt > 0) {
                Assertions.assertEquals(2, history.size(), "a rollback must not duplicate visible events");
            }
            Assertions.assertEquals(replicas, Set.copyOf(reads.subList(0, 2)));
            Config.enable_feature_changelog = true;
            if (!collision) {
                Assertions.assertEquals(expectedReads, reads.size(), "missing sealed stream reread");
                if (interruptedAt > 0) {
                    Assertions.assertEquals(replicas, Set.copyOf(reads.subList(2, 4)));
                }
                int restart = interruptedAt > 0 ? 4 : publishedPair;
                for (int start = Math.max(2, restart); start < expectedReads; start += 2) {
                    Assertions.assertEquals(replicas, Set.copyOf(reads.subList(start, start + 2)));
                }
            }
            EditLog.EditLogItem pending = null;
            String precommit = GsonUtils.GSON.toJson(log.getTransaction(id));
            if (changed || collision) {
                Assertions.assertNull(pass.prepareActivation(), collision
                        ? "reused pending rowset was accepted" : "changed rowset was accepted");
            } else {
                var detached = pass.prepareActivation();
                Assertions.assertNotNull(detached);
                var queue = new LinkedBlockingQueue<EditLog.EditLogItem>();
                if (join) {
                    beginStream(global, db, table, "arrived_after_verification");
                    Assertions.assertNull(detached.tryHandoff(queue));
                    ChangelogActivationDecisionTest.drain(queue, null);
                } else {
                    var accepted = detached.tryHandoff(queue);
                    Assertions.assertNotNull(accepted);
                    ChangelogActivationDecisionTest.drain(queue, accepted);
                    Assertions.assertTrue(table.hasPendingChangelogIntent());
                    if (durableCount == null) {
                        ChangelogActivationDecisionTest.confirm(accepted);
                        Assertions.assertNotNull(table.captureChangelogActivation(job.getJobId()));
                    } else {
                        pending = accepted;
                    }
                }
            }
            boolean active = !changed && !join && !collision;
            Assertions.assertEquals(active, table.hasChangelog());
            commitSealed(env, global, db, table, id);
            var txn = global.getTransactionState(db.getId(), id);
            Assertions.assertEquals(TransactionStatus.COMMITTED, txn.getTransactionStatus());
            if (durableCount != null) {
                // The original writer did not need the activation acknowledgement to commit.
                Assertions.assertNotNull(pending);
                Assertions.assertTrue(table.hasPendingChangelogIntent());
                Assertions.assertNull(table.captureChangelogActivation(job.getJobId()));
                Assertions.assertEquals(1000L, txn.getCommitTSO());
                var durable = ChangelogActivationDecisionTest.interruptFlush(pending, txn, durableCount);
                recoverSealedStream(precommit, initial, job, durable);
                return;
            }
            finishBase(global, db, table, id);
            if (active || collision || overlapAt > 0 || rollbackAt > 0 || publishAtRead > 0 || sealFrom != null) {
                verifySealedSource(job, txn, table, active, earlier.get() == -1 ? 1 : 2);
            }
            if (newcomerAt > 0) {
                commitSealed(env, global, db, table, newcomer.get(), 1001L);
                finishBase(global, db, table, newcomer.get());
                var successor = global.getTransactionState(db.getId(), newcomer.get());
                verifySealedSource(job, successor, table, active, 3, 1001L);
            }
        } finally {
            Config.enable_feature_changelog = enabled;
        }
    }

    private void commitSealed(Env env, GlobalTransactionMgr global, Database db, OlapTable table, long id)
            throws Exception {
        commitSealed(env, global, db, table, id, 1000L);
    }

    private void commitSealed(Env env, GlobalTransactionMgr global, Database db, OlapTable table, long id,
            long tso) throws Exception {
        var clock = Mockito.mock(org.apache.doris.tso.TSOService.class);
        Mockito.when(clock.getTSO()).thenReturn(tso);
        var oldClock = env.getTSOService();
        Deencapsulation.setField(env, "tsoService", clock);
        try {
            global.commitTransaction2PC(db, List.of(table), id, 1000);
        } finally {
            Deencapsulation.setField(env, "tsoService", oldClock);
        }
    }

    private void recoverSealedStream(String precommit, ChangelogSwitchInfo initial, ChangelogSwitchInfo job,
            List<byte[]> durable) throws Exception {
        Env successor = CatalogTestUtil.createTestCatalog();
        Database db = successor.getInternalCatalog().getDbOrMetaException(job.getDbId());
        OlapTable table = (OlapTable) db.getTableOrMetaException(job.getTableId());
        setupTable(db, table);
        var global = (GlobalTransactionMgr) successor.getGlobalTransactionMgr();
        global.setEditLog(successor.getEditLog());
        // Restore the original intent, including the creation time and frozen placement.
        for (var entry : List.of(initial, initial.prepared())) {
            successor.replayChangelogSwitchIntent(GsonUtils.GSON.fromJson(
                    GsonUtils.GSON.toJson(entry), ChangelogSwitchInfo.class));
        }
        var old = GsonUtils.GSON.fromJson(precommit, TransactionState.class);
        Assertions.assertEquals(TransactionStatus.PRECOMMITTED, old.getTransactionStatus());
        long id = old.getTransactionId();
        global.replayUpsertTransactionState(old);
        successor.replayChangelogSwitchIntent(GsonUtils.GSON.fromJson(
                GsonUtils.GSON.toJson(job), ChangelogSwitchInfo.class));
        Assertions.assertEquals(job.getFrozenCut(), table.getChangelogSwitchIntent().getFrozenCut());
        long logId = 101;
        for (byte[] bytes : durable) {
            var entry = new JournalEntity();
            entry.readFields(new java.io.DataInputStream(new java.io.ByteArrayInputStream(bytes)));
            EditLog.loadJournal(successor, logId++, entry);
        }
        boolean activated = !durable.isEmpty();
        Assertions.assertEquals(activated, table.hasChangelog());
        Assertions.assertFalse(table.hasPendingChangelogIntent());
        var activation = table.captureChangelogActivation(job.getJobId());
        if (activated) {
            Assertions.assertNotNull(activation);
            Assertions.assertEquals(job.getFrozenCut(), activation.getPrepared().getFrozenCut());
        } else {
            Assertions.assertNull(activation);
            Assertions.assertEquals(job.getFrozenCut(), table.getChangelogSwitchIntent().getFrozenCut());
        }
        for (var part : job.getPartitionVersions().entrySet()) {
            var partition = table.getPartition(part.getKey());
            Assertions.assertEquals(part.getValue(), partition.getVisibleVersion());
            Assertions.assertEquals(part.getValue() + (durable.size() == 2 ? 1 : 0), partition.getCommittedVersion());
        }
        if (durable.size() < 2) {
            // Only the final 2PC decision was lost. Never resubmit the original load or its tablet reports.
            Assertions.assertEquals(TransactionStatus.PRECOMMITTED,
                    global.getTransactionState(db.getId(), id).getTransactionStatus());
            commitSealed(successor, global, db, table, id);
        }
        var txn = global.getTransactionState(db.getId(), id);
        Assertions.assertEquals(TransactionStatus.COMMITTED, txn.getTransactionStatus());
        Assertions.assertTrue(txn.getChangelogWriteMappings(id).isEmpty());
        finishBase(global, db, table, id);
        verifySealedSource(job, txn, table, activated, 1);
    }

    private void verifySealedSource(ChangelogSwitchInfo job, TransactionState txn, OlapTable table, boolean active,
            int advances) {
        verifySealedSource(job, txn, table, active, advances, 1000L);
    }

    private void verifySealedSource(ChangelogSwitchInfo job, TransactionState txn, OlapTable table, boolean active,
            int advances, long tso) {
        var source = txn.getPublishedChangelogSource(job);
        Assertions.assertNotNull(source);
        Assertions.assertEquals(active ? tso : -1L, source.getCommitTso());
        Assertions.assertEquals(job.getPartitionVersions().keySet(), source.getVersions().keySet());
        for (var part : source.getVersions().entrySet()) {
            Assertions.assertEquals(job.getPartitionVersions().get(part.getKey()) + advances, part.getValue());
            Assertions.assertEquals(part.getValue(), table.getPartition(part.getKey()).getVisibleVersion());
            Assertions.assertEquals(part.getValue(), table.getPartition(part.getKey()).getCommittedVersion());
        }
    }

    @Test
    void frozenCutRechecksEverySealedStreamReplica() throws Exception {
        checkSealedStream(true, false);
    }

    @Test
    void legacyReplyCannotProveASealedStreamAfterTheCut() throws Exception {
        checkSealedStream(true, true);
    }

    @Test
    void baseQuorumCannotRequestSealedLsnVerification() throws Exception {
        checkSealedStream(false, false);
    }

    private void checkSealedStream(boolean complete, boolean legacy) throws Exception {
        try (FakeEditLog log = new FakeEditLog(); FakeEnv fake = new FakeEnv();
                FakeTransactionIDGenerator ids = new FakeTransactionIDGenerator()) {
            Env env = CatalogTestUtil.createTestCatalog();
            GlobalTransactionMgr global = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
            global.setEditLog(env.getEditLog());
            Database db = env.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
            setupTable(db, table);
            addSecondPartitionReplicas(table);
            var prepared = replayPreparation(env, db, table);
            long id = beginStream(global, db, table, "sealed_crossing");
            registerBase(global, db, table, id);
            env.replayChangelogSwitchIntent(prepared.withFrozenCut(500, prepared.getPartitionVersions()));
            var job = table.getChangelogSwitchIntent();
            List<TabletCommitInfo> reports = new ArrayList<>();
            reports.add(new TabletCommitInfo(CatalogTestUtil.testTabletId2, CatalogTestUtil.testBackendId1));
            reports.add(new TabletCommitInfo(SECOND_TABLET, CatalogTestUtil.testBackendId1));
            reports.add(new TabletCommitInfo(SECOND_TABLET, CatalogTestUtil.testBackendId2));
            if (complete) {
                reports.add(new TabletCommitInfo(SECOND_TABLET, CatalogTestUtil.testBackendId3));
            }
            global.preCommitTransaction2PC(db, List.of(table), id, reports, 1000, null);
            Env leader = Mockito.mock(Env.class);
            Mockito.when(leader.getGlobalTransactionMgr()).thenReturn(global);
            Mockito.when(leader.isReady()).thenReturn(true);
            Mockito.when(leader.isMaster()).thenReturn(true);
            Mockito.when(leader.getInternalCatalog()).thenReturn(env.getInternalCatalog());
            List<Long> verified = new ArrayList<>();
            var sender = new ChangelogStagedSchema.PairSender() {
                @Override
                public TStatus send(long backend, TChangelogPairRequest request) {
                    Assertions.assertEquals(TChangelogPairAction.CATCH_UP, request.getAction());
                    return new TStatus(TStatusCode.OK);
                }

                @Override
                public TChangelogInspectResult inspect(TChangelogInspectRequest request) {
                    Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
                    Assertions.assertEquals(id, request.getPlan().getWriteTxnId());
                    Assertions.assertFalse(request.isSetVisibleVersion() || request.isSetCommitTso()
                            || request.isSetBaseOnly());
                    long replica = request.getBaseReplicaId();
                    var observed = request.deepCopy();
                    if (request.isVerifyPendingLsns()) {
                        verified.add(replica);
                        if (legacy && verified.size() == 4) {
                            observed.unsetVerifyPendingLsns();
                        }
                    }
                    return new TChangelogInspectResult().setStatus(new TStatus(TStatusCode.OK))
                            .setObserved(observed).setBaseUid(new TUniqueId(1, replica))
                            .setCompanionUid(new TUniqueId(2, replica)).setLoadId(new TUniqueId(3, id))
                            .setRowsetId("sealed-" + replica);
                }
            };
            var pass = ChangelogPreparation.resume(leader, table, sender);
            Assertions.assertNotNull(pass);
            Assertions.assertNull(pass.activation);
            Assertions.assertNull(pass.prepareActivation());
            Assertions.assertEquals(ChangelogWritePlan.CommitStatus.PENDING_WRITES, pass.commitStatus);
            Assertions.assertFalse(global.inspectChangelogCommits(job).stillClearFor(job));
            global.commitTransaction2PC(db, List.of(table), id, 1000);
            Assertions.assertEquals(TransactionStatus.COMMITTED, log.getTransaction(id).getTransactionStatus());
            Assertions.assertEquals(complete ? 4 : 0, verified.size(), "wrong frozen LSN request count");
            if (complete) {
                Assertions.assertEquals(job.getPlacement().getPairs().keySet(), Set.copyOf(verified));
                Assertions.assertEquals(legacy ? 0 : 4, pass.observedSources);
            }
        }
    }

    @Test
    void quorumOnOnePartitionCommitsBaseButCannotFreezeAnIncompleteReplicaSet() throws Exception {
        checkReplicaCoverage(false);
        checkReplicaCoverage(true);
    }

    private void addSecondPartitionReplicas(OlapTable table) {
        var partition = table.getPartition(SECOND_PARTITION);
        var tablet = partition.getBaseIndex().getTablet(SECOND_TABLET);
        table.getPartitionInfo().setReplicaAllocation(SECOND_PARTITION, new ReplicaAllocation((short) 3));
        long id = 342;
        for (long be : List.of(CatalogTestUtil.testBackendId2, CatalogTestUtil.testBackendId3)) {
            LocalReplica replica = new LocalReplica(++id, be, Replica.ReplicaState.NORMAL, 30,
                    table.getBaseIndexMeta().getSchemaHash());
            replica.setPathHash(id + 100);
            tablet.addReplica(replica);
        }
    }

    private void checkReplicaCoverage(boolean complete) throws Exception {
        try (FakeEditLog log = new FakeEditLog(); FakeEnv fake = new FakeEnv();
                FakeTransactionIDGenerator ids = new FakeTransactionIDGenerator()) {
            Env env = CatalogTestUtil.createTestCatalog();
            GlobalTransactionMgr global = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
            global.setEditLog(env.getEditLog());
            Database db = env.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
            setupTable(db, table);
            addSecondPartitionReplicas(table);
            var job = replayPreparation(env, db, table);
            long id = beginStream(global, db, table, "replica_coverage");
            registerBase(global, db, table, id);
            Partition first = table.getPartition(CatalogTestUtil.testPartitionId2);
            Partition second = table.getPartition(SECOND_PARTITION);
            long a = first.getCommittedVersion();
            long b = second.getCommittedVersion();
            List<TabletCommitInfo> reports = new ArrayList<>();
            reports.add(new TabletCommitInfo(SECOND_TABLET, CatalogTestUtil.testBackendId1));
            reports.add(new TabletCommitInfo(SECOND_TABLET, CatalogTestUtil.testBackendId2));
            if (complete) {
                reports.add(new TabletCommitInfo(SECOND_TABLET, CatalogTestUtil.testBackendId3));
            }
            global.preCommitTransaction2PC(db, List.of(table), id, reports, 1000, null);
            String image = GsonUtils.GSON.toJson(log.getTransaction(id));
            var check = global.inspectChangelogCommits(job);
            Assertions.assertTrue(check.isPrecommitted(id));
            Assertions.assertEquals(reports.size(), check.getProbes().get(id).getTargets().size());
            boolean eligible = check.canFreeze(job, global);
            global.commitTransaction2PC(db, List.of(table), id, 1000);
            Assertions.assertEquals(TransactionStatus.COMMITTED, log.getTransaction(id).getTransactionStatus());
            Assertions.assertEquals(a, first.getCommittedVersion());
            Assertions.assertEquals(b + 1, second.getCommittedVersion());

            Env successor = CatalogTestUtil.createTestCatalog();
            Database target = successor.getInternalCatalog().getDbOrMetaException(db.getId());
            OlapTable restored = (OlapTable) target.getTableOrMetaException(table.getId());
            setupTable(target, restored);
            addSecondPartitionReplicas(restored);
            var recovered = replayPreparation(successor, target, restored);
            GlobalTransactionMgr manager = (GlobalTransactionMgr) successor.getGlobalTransactionMgr();
            manager.replayUpsertTransactionState(GsonUtils.GSON.fromJson(image, TransactionState.class));
            var replay = manager.inspectChangelogCommits(recovered);
            Assertions.assertTrue(replay.isPrecommitted(id));
            Assertions.assertEquals(complete, eligible, "a base quorum is insufficient to freeze this cut");
            Assertions.assertEquals(complete, replay.canFreeze(recovered, manager));
        }
    }

    @Test
    void overlappingStreamsKeepEachPublishedPairOfVersionsThroughReplay() throws Exception {
        try (FakeEditLog log = new FakeEditLog(); FakeEnv fake = new FakeEnv();
                FakeTransactionIDGenerator ids = new FakeTransactionIDGenerator()) {
            Env env = CatalogTestUtil.createTestCatalog();
            GlobalTransactionMgr global = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
            global.setEditLog(env.getEditLog());
            Database db = env.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
            setupTable(db, table);
            ChangelogSwitchInfo job = replayPreparation(env, db, table);
            Partition first = table.getPartition(CatalogTestUtil.testPartitionId2);
            Partition second = table.getPartition(SECOND_PARTITION);
            long a = first.getCommittedVersion();
            long b = second.getCommittedVersion();
            var clock = Mockito.mock(org.apache.doris.tso.TSOService.class);
            var time = new AtomicLong(500);
            Mockito.when(clock.tryAllocateStagedCommitTso(env)).thenAnswer(ignored -> time.incrementAndGet());
            var original = env.getTSOService();
            Deencapsulation.setField(env, "tsoService", clock);
            try {
                long be = CatalogTestUtil.testBackendId1;
                long current = beginStream(global, db, table, "overlap_0");
                registerBase(global, db, table, current);
                // Start a new stream before committing its predecessor. Delay replay until later versions exist.
                var journal = new java.util.ArrayList<String>();
                for (int i = 1; i <= 16; i++) {
                    long next = beginStream(global, db, table, "overlap_" + i);
                    registerBase(global, db, table, next);
                    if (i % 2 == 0) {
                        global.preCommitTransaction2PC(db, List.of(table), current, List.of(
                                new TabletCommitInfo(CatalogTestUtil.testTabletId2, be),
                                new TabletCommitInfo(SECOND_TABLET, be)), 1000, null);
                        global.commitTransaction2PC(db, List.of(table), current, 1000);
                    } else {
                        commit(global, db, table, current);
                    }
                    var committed = global.getTransactionState(db.getId(), current);
                    Assertions.assertEquals(TransactionStatus.COMMITTED, committed.getTransactionStatus());
                    Assertions.assertEquals(-1L, committed.getCommitTSO());
                    journal.add(GsonUtils.GSON.toJson(log.getTransaction(current)));
                    finishBase(global, db, table, current);
                    var check = global.inspectChangelogCommits(job);
                    Assertions.assertTrue(check.getPendingWrites().containsKey(next));
                    Assertions.assertFalse(check.stillClearFor(job));
                    current = next;
                }
                Assertions.assertEquals(a + 16, first.getVisibleVersion());
                Assertions.assertEquals(b + 16, second.getVisibleVersion());
                for (int i = journal.size() - 1; i >= 0; --i) {
                    TransactionState replay = GsonUtils.GSON.fromJson(journal.get(i), TransactionState.class);
                    long id = replay.getTransactionId();
                    var versions = replay.getTableCommitInfo(table.getId()).generateTPartitionVersionInfos();
                    var task = new PublishVersionTask(be, id, db.getId(), versions, 0);
                    task.setChangelogSnapshot(PublishVersionTask.ChangelogSnapshot.capture(replay, id));
                    var request = task.toThrift();
                    Assertions.assertTrue(request.isSetStagedPublish());
                    Assertions.assertEquals(id, request.getStagedPublish().getPlan().getWriteTxnId());
                    Assertions.assertEquals(501L + i, request.getStagedPublish().getEventTso());
                    Assertions.assertEquals(Map.of(first.getId(), a + i + 1, second.getId(), b + i + 1),
                            request.getStagedPublish().getVersions());
                    Assertions.assertTrue(versions.stream().allMatch(v -> v.getCommitTso() == -1));
                }
                commit(global, db, table, current);
                finishBase(global, db, table, current);
                Assertions.assertEquals(a + 17, first.getVisibleVersion());
                Assertions.assertEquals(b + 17, second.getVisibleVersion());
            } finally {
                Deencapsulation.setField(env, "tsoService", original);
            }
        }
    }

    @Test
    void sealedStreamUsesFinalCommitTimeAfterActivationReplay() throws Exception {
        checkStreamAfterReplay(true, 0);
    }

    @Test
    void streamCollectsBothPartitionReportsWhenCommitFollowsActivation() throws Exception {
        checkStreamAfterReplay(false, 0);
    }

    @Test
    void nextMappedStreamFinishesWithoutCoveringAPreviousHole() throws Exception {
        checkStreamAfterReplay(true, 1);
    }

    @Test
    void consecutiveMappedStreamsKeepTheOriginalSourceThroughReplay() throws Exception {
        checkStreamAfterReplay(true, 3);
    }

    @Test
    void successorPublishesLastCommittedWriterWithoutAdvancingTheGap() throws Exception {
        checkStreamAfterReplay(true, 3, true);
    }

    private void checkStreamAfterReplay(boolean sealed, int followups) throws Exception {
        checkStreamAfterReplay(sealed, followups, false);
    }

    @Test
    void mappedWriteAfterTwoSealedStreamsPreservesBothEvents() throws Exception {
        checkStreamAfterReplay(true, 3, true, 1);
    }

    @Test
    void successorPublishesAcrossInterleavedSealedAndMappedWrites() throws Exception {
        checkStreamAfterReplay(true, 3, true, 2);
    }

    private void checkStreamAfterReplay(boolean sealed, int followups, boolean restart) throws Exception {
        checkStreamAfterReplay(sealed, followups, restart, 0);
    }

    @Test
    void nativeReceiptCannotSubstituteForAnExpiredOrRevokedSource() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.LOSE_SOURCE);
    }

    @Test
    void partialCatchUpMovesOnlyTheReportedPartitionToTheNextSource() throws Exception {
        checkStreamAfterReplay(true, 3, true, 1, Recovery.PARTIAL);
    }

    @Test
    void mixedReplicaWatermarksPreserveEachOutstandingVersion() throws Exception {
        checkStreamAfterReplay(true, 3, true, 1, Recovery.MIXED);
    }

    @Test
    void mappedWriterAfterAnEntirePageOfDelayedStreams() throws Exception {
        checkStreamAfterReplay(true, 128, true, 1, Recovery.BURST);
    }

    @Test
    void mappedWriterAfterMoreThanOnePageOfDelayedStreams() throws Exception {
        checkStreamAfterReplay(true, 129, true, 1, Recovery.BURST);
    }

    @Test
    void revokeExpireAndReplayInsideALongPublishedRun() throws Exception {
        checkStreamAfterReplay(true, 257, true, 1, Recovery.REBUILD);
    }

    @Test
    void imageLoadRebuildsLongStagedRunBeforeMappedPublish() throws Exception {
        checkStreamAfterReplay(true, 193, true, 1, Recovery.IMAGE);
    }

    @Test
    void mappedWriterKeepsFlowingWhenTheNextMissingVersionIsNative() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.NATIVE_GAP);
    }

    @Test
    void trackTwoSuccessiveNativeGapsAcrossLeadershipChange() throws Exception {
        checkStreamAfterReplay(true, 3, true, 0, Recovery.NATIVE_GAP);
    }

    @Test
    void successiveReportedPrefixesAfterOneHundredAndThirtyMappedWrites() throws Exception {
        checkStreamAfterReplay(true, 130, true, 0, Recovery.NATIVE_GAP);
    }

    @Test
    void refreshInMiddleOfNativeReceiptsRevokesTheRange() throws Exception {
        checkStreamAfterReplay(true, 133, true, 0, Recovery.NATIVE_GAP, 66);
    }

    @Test
    void nativeReceiptsWithTwoVersionsOfLagAtLeadershipChange() throws Exception {
        checkStreamAfterReplay(true, 4, true, 0, Recovery.TWO_BEHIND);
    }

    @Test
    void recoverTwoVersionsOfLagBeyondOnePageOfReceipts() throws Exception {
        checkStreamAfterReplay(true, 258, true, 0, Recovery.TWO_BEHIND);
    }

    @Test
    void recheckCoveredReceiptsBeyondOnePageDuringFailover() throws Exception {
        // Two versions of lag leave both paths longer than 128 receipts. The seventh
        // receipt belongs to the summarized tail, not the initial exact lookup.
        checkStreamAfterReplay(true, 278, true, 0, Recovery.TWO_BEHIND, 6);
    }

    @Test
    void stagedGapCanFollowANativeGapAcrossLeadershipChange() throws Exception {
        checkStreamAfterReplay(true, 4, true, 2, Recovery.TWO_BEHIND);
    }

    @Test
    void nativeGapCanFollowADelayedStagedEventAcrossLeadershipChange() throws Exception {
        checkStreamAfterReplay(true, 5, true, 2, Recovery.TWO_BEHIND);
    }

    @Test
    void receiptPathsCanReachStagedVersionsInReverseOrder() throws Exception {
        checkStreamAfterReplay(true, 6, true, 2, Recovery.TWO_BEHIND);
    }

    @Test
    void interveningReceiptRevocationBreaksTheLinkBetweenStagedEvents() throws Exception {
        // Writer 7 links through 5, 3 and 1 to the initial event. Writer 8 points to event 6.
        // Writer 4 is on neither path, but losing it invalidates the interval between them.
        checkStreamAfterReplay(true, 9, true, 6, Recovery.TWO_BEHIND, 3);
    }

    @Test
    void replicasCatchUpIndependentlyAcrossAnInterleavedStagedEvent() throws Exception {
        checkStreamAfterReplay(true, 5, true, 2, Recovery.MIXED);
    }

    @Test
    void olderNativeEdgeAcrossDelayedStagedWriteBeyondOnePage() throws Exception {
        checkStreamAfterReplay(true, 262, true, 2, Recovery.TWO_BEHIND);
    }

    @Test
    void replayAndRevokeDelayedEventInsideLongNativeHistory() throws Exception {
        // Both native paths cross the old writer after the direct receipt budget runs out.
        checkStreamAfterReplay(true, 278, true, 6, Recovery.INTERLEAVED_REBUILD);
    }

    @Test
    void staggeredOldAndNativeWritersCanAlternateBeyondTheReceiptBudget() throws Exception {
        checkStreamAfterReplay(true, 389, true, 2, Recovery.ALTERNATING);
    }

    @Test
    void restoreAlternatingReceiptsAndRevokeAnInteriorEventFromCheckpoint() throws Exception {
        // Rebuild both kinds of leaves from a binary checkpoint, then revoke an old
        // even-numbered event inside the compressed tail on the first partition.
        checkStreamAfterReplay(true, 401, true, 2, Recovery.ALTERNATING_IMAGE, 5);
    }

    @Test
    void recoverOlderCrossPartitionEventBesideANativeReceipt() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.ASYMMETRIC);
    }

    @Test
    void resampleInstalledCatalogBeforeRetryingLostPartitionReply() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_CATALOG);
    }

    @Test
    void retryBothHandoffLegsAfterLosingTheSecondDerivationReply() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_DELIVERY);
    }

    @Test
    void refreshEveryLegWhenLeadershipChangesDuringHandoff() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_LEADER);
    }

    @Test
    void refreshEveryLegWhenBackendRestartsDuringHandoff() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_BACKEND);
    }

    @Test
    void newMappedStreamsBecomeVisibleBeforeTheLostHandoffReply() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_WRITES);
    }

    @Test
    void lateTableBindingCannotRedirectAnAlreadyCommittedStream() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_LATE_TABLE);
    }

    @Test
    void lateBindingCannotRedirectASealedTwoPhaseStream() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_PRECOMMIT);
    }

    @Test
    void staleTableListDuringTimestampAllocationCannotRedirectPublication() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_TSO);
    }

    @Test
    void lateStreamLoadResolutionCannotAddAnUnrelatedPublicationLock() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_RESOLUTION);
    }

    @Test
    void restoreResolvedStreamsBeforePublicationWhilePriorDeliveryIsOutstanding() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_RESOLUTION_IMAGE);
    }

    @Test
    void publishInCommitOrderAfterRestoringThreePrecommittedStreams() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_PRECOMMIT_IMAGE);
    }

    @Test
    void ignoreAReceiptFromAnEarlierReplicaDisplacedDuringDelivery() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_MOVED);
    }

    @Test
    void ignoreRepliesAfterLosingASeparateNativeOrderingReceipt() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_REVOKED);
    }

    @Test
    void stopRemainingHandoffAfterNativeProofIsRevokedBetweenReplies() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_BETWEEN);
    }

    @Test
    void onlyTheInstalledCompanionReportCanAdvanceTheRecoveredHandoff() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_REPORT);
    }

    @Test
    void refreshingThePathBeforeSyncCannotCertifyAStagedEventOnAnotherDisk() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_PATH);
    }

    @Test
    void futureCompanionReportCannotSkipUncommittedVersionsAfterReplay() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_FUTURE);
    }

    @Test
    void retainUnconfirmedStreamWhileAutomaticExpiryRuns() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_EXPIRY);
    }

    @Test
    void keepImplicitNativeOrderDuringLabelCountCleanup() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_COUNT);
    }

    @Test
    void manualCleanupCannotForgetAnUnconfirmedStream() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_LABEL);
    }

    @Test
    void databaseCleanupCannotForgetUnconfirmedNativeOrder() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_ALL_LABELS);
    }

    @Test
    void rejectLoadManagerCleanupBeforeRemovingJob() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_LOAD_LABEL);
    }

    @Test
    void rejectDatabaseCleanupBeforeRemovingJobs() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_LOAD_ALL);
    }

    @Test
    void retainPublishedStreamUntilTheFrozenCutIsInstalled() throws Exception {
        checkFrozenCleanup(false);
    }

    @Test
    void rejectCleanupWhileDerivingAfterTheFrozenCut() throws Exception {
        checkFrozenCleanup(true);
    }

    private void checkFrozenCleanup(boolean explicit) throws Exception {
        try (FakeEditLog log = new FakeEditLog(); FakeEnv fake = new FakeEnv();
                FakeTransactionIDGenerator ids = new FakeTransactionIDGenerator()) {
            Env env = CatalogTestUtil.createTestCatalog();
            GlobalTransactionMgr global = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
            global.setEditLog(env.getEditLog());
            Database db = env.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
            setupTable(db, table);
            var prepared = replayPreparation(env, db, table);
            var clock = Mockito.mock(org.apache.doris.tso.TSOService.class);
            var original = env.getTSOService();
            var time = new AtomicLong(498);
            Mockito.when(clock.tryAllocateStagedCommitTso(env)).thenAnswer(ignored -> time.incrementAndGet());
            Deencapsulation.setField(env, "tsoService", clock);
            try {
                long earlier = commitBase(global, db, table, "earlier");
                finishBase(global, db, table, earlier);
                var first = table.getPartition(CatalogTestUtil.testPartitionId2);
                var second = table.getPartition(SECOND_PARTITION);
                long a = first.getCommittedVersion();
                long b = second.getCommittedVersion();
                var cut = Map.of(first.getId(), a, second.getId(), b);
                env.replayChangelogSwitchIntent(prepared.withFrozenCut(500, cut));
                var job = table.getChangelogSwitchIntent();
                Assertions.assertNotNull(job.getFrozenCut());
                long event = commitBase(global, db, table, "frozen");
                finishBase(global, db, table, event);
                var upper = Map.of(first.getId(), a + 1, second.getId(), b + 1);
                var window = ChangelogSourceWindow.freeze(job, cut, upper, 500);
                Assertions.assertEquals(Set.of(event), global.readChangelogWindow(job, window).getOrdered().keySet());
                Assertions.assertFalse(table.hasChangelog());
                long expired = Long.MAX_VALUE / 2;
                if (explicit) {
                    global.cleanLabel(db.getId(), "earlier", false);
                    Assertions.assertThrows(DdlException.class, () -> global.cleanLabel(db.getId(), "frozen", false),
                            "retired frozen event by label");
                } else {
                    org.apache.doris.transaction.DatabaseTransactionMgr local =
                            Deencapsulation.invoke(global, "getDatabaseTransactionMgr", db.getId());
                    local.removeUselessTxns(expired);
                }
                Assertions.assertNull(global.getTransactionState(db.getId(), earlier));
                Assertions.assertNotNull(global.getTransactionState(db.getId(), event), "expired frozen event");
                // A protected prefix must not block later transactions. Both versions must
                // be reconstructible in commit order before installation on the new leader.
                long later = commitBase(global, db, table, "later");
                finishBase(global, db, table, later);
                var loaded = loadTransactionImage(env, db, table, global);
                var end = Map.of(first.getId(), a + 2, second.getId(), b + 2);
                var range = ChangelogSourceWindow.freeze(job, cut, end, 500);
                var ordered = loaded.readChangelogWindow(job, range).getOrdered();
                Assertions.assertEquals(List.of(event, later), List.copyOf(ordered.keySet()));
                env.replayChangelogSwitchIntent(job.cancelled());
                loaded.cleanLabel(db.getId(), "", false);
                Assertions.assertNull(loaded.getTransactionState(db.getId(), event));
                Assertions.assertNull(loaded.getTransactionState(db.getId(), later));
            } finally {
                Deencapsulation.setField(env, "tsoService", original);
            }
        }
    }

    @Test
    void expiryBetweenUnregisterAndRecycleKeepsHandoff() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_UNREGISTER);
    }

    @Test
    void labelCleanupWhileRecycledKeepsHandoffThroughRecovery() throws Exception {
        checkStreamAfterReplay(true, 2, true, 0, Recovery.RETRY_RECYCLE);
    }

    private enum Recovery {
        STANDARD, LOSE_SOURCE, PARTIAL, MIXED, BURST, REBUILD, IMAGE, NATIVE_GAP, TWO_BEHIND,
        INTERLEAVED_REBUILD, ALTERNATING, ALTERNATING_IMAGE, ASYMMETRIC, RETRY_CATALOG, RETRY_DELIVERY,
        RETRY_LEADER, RETRY_BACKEND, RETRY_WRITES, RETRY_LATE_TABLE, RETRY_PRECOMMIT, RETRY_TSO, RETRY_RESOLUTION,
        RETRY_RESOLUTION_IMAGE, RETRY_PRECOMMIT_IMAGE, RETRY_MOVED, RETRY_REVOKED, RETRY_BETWEEN, RETRY_REPORT,
        RETRY_PATH, RETRY_FUTURE, RETRY_EXPIRY, RETRY_COUNT, RETRY_LABEL, RETRY_ALL_LABELS, RETRY_LOAD_LABEL,
        RETRY_LOAD_ALL, RETRY_UNREGISTER, RETRY_RECYCLE;

        boolean loadCleanup() {
            return this == RETRY_LOAD_LABEL || this == RETRY_LOAD_ALL;
        }

        boolean explicitCleanup() {
            return this == RETRY_LABEL || this == RETRY_ALL_LABELS || loadCleanup();
        }

        boolean expiresLabels() {
            return this == RETRY_EXPIRY || this == RETRY_COUNT || explicitCleanup()
                    || this == RETRY_UNREGISTER || this == RETRY_RECYCLE;
        }

        boolean restoresImage() {
            return this == RETRY_RESOLUTION_IMAGE || this == RETRY_PRECOMMIT_IMAGE;
        }

        boolean resolvesStream() {
            return this == RETRY_RESOLUTION || this == RETRY_RESOLUTION_IMAGE;
        }

        boolean lateBinding() {
            return this == RETRY_LATE_TABLE || this == RETRY_PRECOMMIT || this == RETRY_TSO
                    || resolvesStream() || this == RETRY_PRECOMMIT_IMAGE;
        }

        boolean writesDuringDelivery() {
            return this == RETRY_WRITES || lateBinding();
        }
    }

    private void checkStreamAfterReplay(boolean sealed, int followups, boolean restart, int delayed) throws Exception {
        checkStreamAfterReplay(sealed, followups, restart, delayed, Recovery.STANDARD);
    }

    private void checkStreamAfterReplay(boolean sealed, int followups, boolean restart, int delayed,
            Recovery recovery) throws Exception {
        checkStreamAfterReplay(sealed, followups, restart, delayed, recovery, -1);
    }

    private void checkStreamAfterReplay(boolean sealed, int followups, boolean restart, int delayed,
            Recovery recovery, int probeIndex) throws Exception {
        boolean enabled = Config.enable_feature_changelog;
        try (FakeEditLog log = new FakeEditLog(); FakeEnv fake = new FakeEnv();
                FakeTransactionIDGenerator ids = new FakeTransactionIDGenerator()) {
            Env env = CatalogTestUtil.createTestCatalog();
            GlobalTransactionMgr global = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
            global.setEditLog(env.getEditLog());
            Database db = env.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
            setupTable(db, table);
            boolean mixed = recovery == Recovery.MIXED;
            boolean alternating = recovery == Recovery.ALTERNATING || recovery == Recovery.ALTERNATING_IMAGE;
            boolean checkpointReplay = recovery == Recovery.IMAGE || recovery == Recovery.ALTERNATING_IMAGE;
            boolean twoBehind = alternating || recovery == Recovery.TWO_BEHIND
                    || recovery == Recovery.INTERLEAVED_REBUILD;
            boolean delivery = recovery == Recovery.RETRY_DELIVERY || recovery == Recovery.RETRY_LEADER
                    || recovery == Recovery.RETRY_BACKEND || recovery == Recovery.RETRY_MOVED
                    || recovery == Recovery.RETRY_REVOKED || recovery == Recovery.RETRY_BETWEEN
                    || recovery == Recovery.RETRY_REPORT || recovery == Recovery.RETRY_PATH
                    || recovery == Recovery.RETRY_FUTURE || recovery.expiresLabels()
                    || recovery.writesDuringDelivery();
            boolean nativeGap = recovery == Recovery.NATIVE_GAP || recovery == Recovery.ASYMMETRIC
                    || recovery == Recovery.RETRY_CATALOG || delivery || twoBehind;
            int lag = twoBehind ? 2 : 1;
            if (mixed) {
                addSecondPartitionReplicas(table);
            }
            var initial = buildPreparation(db, table);
            var job = initial.prepared();
            env.replayChangelogSwitchIntent(initial);
            env.replayChangelogSwitchIntent(job);
            Partition first = table.getPartition(CatalogTestUtil.testPartitionId2);
            Partition second = table.getPartition(SECOND_PARTITION);
            long a = first.getCommittedVersion();
            long b = second.getCommittedVersion();
            env.replayChangelogSwitchIntent(job.withFrozenCut(500, Map.of(first.getId(), a, second.getId(), b)));
            Env leader = Mockito.mock(Env.class);
            Mockito.when(leader.getGlobalTransactionMgr()).thenReturn(global);
            Mockito.when(leader.isReady()).thenReturn(true);
            Mockito.when(leader.isMaster()).thenReturn(true);
            Mockito.when(leader.getInternalCatalog()).thenReturn(env.getInternalCatalog());
            ChangelogPreparation.CatchUpPass pass = ChangelogPreparation.resume(leader, table,
                    (be, op) -> new TStatus(TStatusCode.OK));
            Assertions.assertNotNull(pass);
            Assertions.assertNotNull(pass.activation);
            // Exercise recovery of a previously encoded record, independently of live admission.
            byte[] raw = pass.activation.serializeForReplay().getBinaryData();
            var input = new java.io.DataInputStream(new java.io.ByteArrayInputStream(raw));
            Assertions.assertEquals(org.apache.doris.persist.OperationType.OP_CHANGELOG_ACTIVATION, input.readShort());
            var record = ChangelogSwitchInfo.ActivationRecord.read(input);
            var originalSchema = TxnWriteSchemaSnapshot.capture(table, false);
            long id = beginStream(global, db, table, "handoff_replay");
            registerBase(global, db, table, id);
            var commits = new ArrayList<TabletCommitInfo>();
            commits.add(new TabletCommitInfo(CatalogTestUtil.testTabletId2, CatalogTestUtil.testBackendId1));
            for (var replica : second.getBaseIndex().getTablet(SECOND_TABLET).getReplicas()) {
                commits.add(new TabletCommitInfo(SECOND_TABLET, replica.getBackendIdWithoutException()));
            }
            if (sealed) {
                global.preCommitTransaction2PC(db, List.of(table), id, commits, 1000, null);
                Assertions.assertEquals(TransactionStatus.PRECOMMITTED, log.getTransaction(id).getTransactionStatus());
            }
            List<Long> sealedWriters = new ArrayList<>();
            boolean burst = recovery == Recovery.BURST || recovery == Recovery.REBUILD
                    || recovery == Recovery.IMAGE;
            int count = burst ? followups - 1 : (delayed > 0 ? 1 : 0);
            if (alternating) {
                count = followups / 2;
            }
            for (int i = 0; i < count; i++) {
                long participant = beginStream(global, db, table, "delayed_stream_" + i);
                registerBase(global, db, table, participant);
                global.preCommitTransaction2PC(db, List.of(table), participant, commits, 1000, null);
                sealedWriters.add(participant);
            }
            long oldWriter = sealedWriters.isEmpty() ? -1 : sealedWriters.get(0);
            Assertions.assertFalse(global.inspectChangelogCommits(record.getPrepared())
                    .stillClearFor(record.getPrepared()));
            Config.enable_feature_changelog = true;
            var priorGroup = checkpointReplay ? groupSchema(db, table) : null;
            env.replayChangelogActivation(record);
            Assertions.assertTrue(table.hasChangelog());
            var activeGroup = checkpointReplay ? groupSchema(db, table) : null;
            if (checkpointReplay) {
                verifyGroupSuccessor(priorGroup, activeGroup);
            }
            var original = env.getTSOService();
            var clock = Mockito.mock(org.apache.doris.tso.TSOService.class);
            Mockito.when(clock.getTSO()).thenReturn(1000L);
            Deencapsulation.setField(env, "tsoService", clock);
            try {
                if (sealed) {
                    global.commitTransaction2PC(db, List.of(table), id, 1000);
                } else {
                    commit(global, db, table, id);
                }
            } finally {
                Deencapsulation.setField(env, "tsoService", original);
            }
            TransactionState state = global.getTransactionState(db.getId(), id);
            Assertions.assertEquals(TransactionStatus.COMMITTED, state.getTransactionStatus());
            Assertions.assertEquals(1000L, state.getCommitTSO());
            Assertions.assertNull(state.getPublishedChangelogSource(record.getPrepared()));
            finishBase(global, db, table, id);
            Assertions.assertEquals(a + 1, first.getVisibleVersion());
            Assertions.assertEquals(b + 1, second.getVisibleVersion());
            List<TransactionState> following = new ArrayList<>();
            // A delayed old writer never reports the companion. Keep the last explicit
            // report across such commits, even if the next report advances by two.
            int reported = 0;
            for (int step = 1; step <= followups; step++) {
                Mockito.when(clock.getTSO()).thenReturn(1000L + step);
                Deencapsulation.setField(env, "tsoService", clock);
                try {
                    int oldIndex = step - delayed;
                    if (alternating) {
                        oldIndex = step % 2 == 0 ? step / 2 - 1 : -1;
                    }
                    if (oldIndex >= 0 && oldIndex < sealedWriters.size()) {
                        long participant = sealedWriters.get(oldIndex);
                        global.commitTransaction2PC(db, List.of(table), participant, 1000);
                        finishBase(global, db, table, participant);
                        var visible = global.getTransactionState(db.getId(), participant);
                        Assertions.assertEquals(TransactionStatus.VISIBLE, visible.getTransactionStatus());
                        Assertions.assertEquals(1000L + step, visible.getCommitTSO());
                        following.add(visible);
                        continue;
                    }
                    long writer = beginStream(global, db, table, "native_after_old_stream_" + step);
                    global.registerWriteSchema(db.getId(), writer, plan(db, table, writer));
                    commitMapped(global, db, table, writer);
                    var current = global.getTransactionState(db.getId(), writer);
                    Assertions.assertEquals(TransactionStatus.COMMITTED, current.getTransactionStatus());
                    if (!restart || step != followups) {
                        ReplayCheck advance = nativeGap && step > lag
                                ? new NativeGap(step - lag, null, 0, reported) : null;
                        publishNextWriter(global, db, table, a, b, step, writer, advance);
                        if (advance != null) {
                            reported = advance.advance();
                        }
                    }
                    following.add(current);
                } finally {
                    Deencapsulation.setField(env, "tsoService", original);
                }
            }
            // Rebuild the index from the final record on another FE, including a duplicate replay.
            String visibleRecord = GsonUtils.GSON.toJson(state);
            Env successor = CatalogTestUtil.createTestCatalog();
            Database db2 = successor.getInternalCatalog().getDbOrMetaException(db.getId());
            OlapTable restored = (OlapTable) db2.getTableOrMetaException(table.getId());
            setupTable(db2, restored);
            if (mixed) {
                addSecondPartitionReplicas(restored);
            }
            var manager = (GlobalTransactionMgr) successor.getGlobalTransactionMgr();
            manager.setEditLog(successor.getEditLog());
            for (var intent : List.of(initial, job, record.getPrepared())) {
                successor.replayChangelogSwitchIntent(GsonUtils.GSON.fromJson(
                        GsonUtils.GSON.toJson(intent), ChangelogSwitchInfo.class));
            }
            successor.replayChangelogActivation(record);
            if (checkpointReplay) {
                // A delayed pre-activation group must remain a valid input after failover.
                // A second delivery of the decision must not advertise a new generation.
                var replayed = groupSchema(db2, restored);
                verifyGroupSuccessor(priorGroup, replayed);
                Assertions.assertEquals(activeGroup.getIndexes(), replayed.getIndexes());
                Assertions.assertEquals(activeGroup.getChangelogIndexSchemas(), replayed.getChangelogIndexSchemas());
                successor.replayChangelogActivation(record);
                Assertions.assertEquals(replayed, groupSchema(db2, restored));
            }
            manager.replayUpsertTransactionState(GsonUtils.GSON.fromJson(visibleRecord, TransactionState.class));
            manager.replayUpsertTransactionState(GsonUtils.GSON.fromJson(visibleRecord, TransactionState.class));
            for (var later : following) {
                String latest = GsonUtils.GSON.toJson(later);
                manager.replayUpsertTransactionState(GsonUtils.GSON.fromJson(latest, TransactionState.class));
                if (restart && later == following.get(followups - 1)) {
                    long writer = later.getTransactionId();
                    if (checkpointReplay) {
                        // Retain the installed catalog, but rebuild the transaction manager from its
                        // binary checkpoint. No visible transaction is replayed into the new manager.
                        var loaded = loadTransactionImage(successor, db2, restored, manager);
                        long middle = sealedWriters.get(sealedWriters.size() / 2);
                        var before = manager.getTransactionState(db2.getId(), middle);
                        var afterLoad = loaded.getTransactionState(db2.getId(), middle);
                        Assertions.assertNotSame(before, afterLoad);
                        Assertions.assertNotNull(afterLoad.getPublishedChangelogSource(record.getPrepared()));
                        Assertions.assertNotSame(manager.getTransactionState(db2.getId(), writer),
                                loaded.getTransactionState(db2.getId(), writer));
                        manager = loaded;
                    }
                    var recovered = manager.getTransactionState(db2.getId(), writer);
                    Assertions.assertEquals(later.getChangelogWriteMappings(writer),
                            recovered.getChangelogWriteMappings(writer));
                    ReplayCheck loss = switch (recovery) {
                        case REBUILD -> new LostMiddle(id, sealedWriters, sealedWriters.size() / 2,
                                originalSchema, record.getPrepared(), 0);
                        case INTERLEAVED_REBUILD, ALTERNATING_IMAGE -> new LostMiddle(id,
                                following.stream().map(TransactionState::getTransactionId).toList(),
                                alternating ? probeIndex + 1 : delayed, originalSchema,
                                record.getPrepared(), followups - lag);
                        case STANDARD, MIXED, BURST, IMAGE -> null;
                        case NATIVE_GAP, TWO_BEHIND, ALTERNATING, ASYMMETRIC, RETRY_CATALOG, RETRY_DELIVERY,
                                RETRY_LEADER, RETRY_BACKEND, RETRY_WRITES, RETRY_LATE_TABLE, RETRY_PRECOMMIT,
                                RETRY_TSO, RETRY_RESOLUTION, RETRY_RESOLUTION_IMAGE, RETRY_PRECOMMIT_IMAGE,
                                RETRY_MOVED, RETRY_REVOKED, RETRY_BETWEEN, RETRY_REPORT, RETRY_PATH,
                                RETRY_FUTURE, RETRY_EXPIRY, RETRY_COUNT, RETRY_LABEL, RETRY_ALL_LABELS,
                                RETRY_LOAD_LABEL, RETRY_LOAD_ALL, RETRY_UNREGISTER, RETRY_RECYCLE ->
                                new NativeGap(followups - lag, new GapReplay(id, originalSchema, visibleRecord,
                                        following.get(0).getTransactionId(), record.getPrepared(), null),
                                        probeIndex >= 0 ? following.get(probeIndex).getTransactionId() : 0, 0);
                        case LOSE_SOURCE -> new GapReplay(id, originalSchema, visibleRecord,
                                following.get(0).getTransactionId(), record.getPrepared(), null);
                        case PARTIAL -> new GapReplay(oldWriter, originalSchema,
                                GsonUtils.GSON.toJson(following.get(0)), following.get(1).getTransactionId(),
                                record.getPrepared(), visibleRecord);
                    };
                    publishNextWriter(manager, db2, restored, a, b, followups, writer, loss);
                    if (recovery == Recovery.PARTIAL || nativeGap || mixed) {
                        var gaps = GsonUtils.GSON.toJsonTree(recovered).getAsJsonObject()
                                .getAsJsonObject("changelogGapVersions");
                        long gap = nativeGap ? a + followups - lag + 1 : mixed ? a + 1 : a + 2;
                        Assertions.assertEquals(gap, gaps.get(String.valueOf(first.getId())).getAsLong());
                        Assertions.assertEquals(b + 1, gaps.get(String.valueOf(second.getId())).getAsLong());
                    }
                    latest = GsonUtils.GSON.toJson(recovered);
                }
                manager.replayUpsertTransactionState(GsonUtils.GSON.fromJson(latest, TransactionState.class));
            }
            var after = Map.of(first.getId(), a, second.getId(), b);
            var upper = Map.of(first.getId(), a + 1, second.getId(), b + 1);
            for (var owner : List.of(global, manager)) {
                var visible = owner.getTransactionState(db.getId(), id);
                Assertions.assertTrue(visible.getChangelogWriteMappings(id).isEmpty());
                var source = visible.getPublishedChangelogSource(record.getPrepared());
                Assertions.assertNotNull(source);
                Assertions.assertFalse(source.isBaseOnly());
                Assertions.assertEquals(1000L, source.getEventTso());
                Assertions.assertEquals(upper, source.getVersions());
                Assertions.assertEquals(mixed ? 4 : 2, source.getProbe().getTargets().size());
                var cursor = ChangelogSourceWindow.forHandoff(record.getDecision(), after, upper);
                var batch = owner.readChangelogWindow(record.getPrepared(), cursor);
                Assertions.assertEquals(Set.of(id), batch.getOrdered().keySet());
                Assertions.assertEquals(upper, batch.getOrdered().get(id).getVersions());
                Assertions.assertEquals(1000L, batch.getOrdered().get(id).getEventTso());
                Assertions.assertTrue(batch.getNext().isComplete());
                if (nativeGap) {
                    // A publish receipt can explain lag. It must never be returned as a staged event.
                    var next = ChangelogSourceWindow.forHandoff(record.getDecision(), upper,
                            Map.of(first.getId(), a + 2, second.getId(), b + 2));
                    Assertions.assertThrows(org.apache.doris.common.AnalysisException.class,
                            () -> owner.readChangelogWindow(record.getPrepared(), next));
                }
                if (recovery == Recovery.ASYMMETRIC) {
                    // One partition has reported the staged event. Its next head is a native receipt.
                    for (boolean left : List.of(true, false)) {
                        var partial = Map.of(first.getId(), left ? a + 1 : a, second.getId(), left ? b : b + 1);
                        var high = Map.of(first.getId(), left ? a + 2 : a + 1, second.getId(), left ? b + 1 : b + 2);
                        var retry = ChangelogSourceWindow.forHandoff(record.getDecision(), partial, high);
                        var result = Assertions.assertDoesNotThrow(
                                () -> owner.readChangelogWindow(record.getPrepared(), retry), "lost partition reply");
                        Assertions.assertEquals(Set.of(id), result.getOrdered().keySet());
                        Assertions.assertEquals(upper, result.getOrdered().get(id).getVersions());
                        Assertions.assertEquals(upper, result.getNext().getAfter());
                        Assertions.assertFalse(result.getNext().isComplete());
                        Assertions.assertThrows(org.apache.doris.common.AnalysisException.class,
                                () -> owner.readChangelogWindow(record.getPrepared(), result.getNext()));
                    }
                }
                if (burst || alternating) {
                    for (int index = 0; index < sealedWriters.size(); index++) {
                        int i = (index + 1) * (alternating ? 2 : 1);
                        var start = Map.of(first.getId(), a + i, second.getId(), b + i);
                        var end = Map.of(first.getId(), a + i + 1, second.getId(), b + i + 1);
                        var next = ChangelogSourceWindow.forHandoff(record.getDecision(), start, end);
                        var item = owner.readChangelogWindow(record.getPrepared(), next);
                        long writer = sealedWriters.get(index);
                        Assertions.assertEquals(Set.of(writer), item.getOrdered().keySet());
                        Assertions.assertEquals(1000L + i, item.getOrdered().get(writer).getEventTso());
                        Assertions.assertEquals(end, item.getOrdered().get(writer).getVersions());
                    }
                } else if (delayed > 0) {
                    var start = Map.of(first.getId(), a + delayed, second.getId(), b + delayed);
                    var end = Map.of(first.getId(), a + delayed + 1, second.getId(), b + delayed + 1);
                    var next = ChangelogSourceWindow.forHandoff(record.getDecision(), start, end);
                    var event = owner.readChangelogWindow(record.getPrepared(), next);
                    Assertions.assertEquals(Set.of(oldWriter), event.getOrdered().keySet());
                    Assertions.assertEquals(1000L + delayed, event.getOrdered().get(oldWriter).getEventTso());
                    Assertions.assertEquals(end, event.getOrdered().get(oldWriter).getVersions());
                }
            }
            for (var partition : restored.getPartitions()) {
                long childId = record.getDecision().getCompanionIndexId();
                var tablet = partition.getIndex(childId).getTablets().get(0);
                var child = tablet.getReplicaByBackendId(CatalogTestUtil.testBackendId1);
                if (mixed && partition.getId() == SECOND_PARTITION) {
                    var midway = tablet.getReplicaByBackendId(CatalogTestUtil.testBackendId2);
                    var ready = tablet.getReplicaByBackendId(CatalogTestUtil.testBackendId3);
                    long prefix = b + followups - 2;
                    Assertions.assertEquals(prefix, midway.getVersion());
                    Assertions.assertTrue(midway.getLastSuccessVersion() <= prefix);
                    Assertions.assertTrue(midway.getLastFailedVersion() < 0);
                    Assertions.assertEquals(b + followups + 1, ready.getVersion());
                    Assertions.assertTrue(ready.getLastFailedVersion() < 0);
                }
                long version = upper.get(partition.getId());
                Assertions.assertEquals(version + followups, partition.getVisibleVersion());
                int progress = nativeGap ? followups - lag : recovery == Recovery.PARTIAL ? 1 : 0;
                long caught = partition.getId() == first.getId() ? progress : 0;
                Assertions.assertEquals(after.get(partition.getId()) + caught, child.getVersion());
                Assertions.assertTrue(child.getLastSuccessVersion() < version + caught);
                Assertions.assertTrue(child.getLastFailedVersion() < 0);
            }
            if (recovery == Recovery.RETRY_CATALOG || delivery) {
                var elected = Mockito.mock(Env.class);
                Mockito.when(elected.isReady()).thenReturn(true);
                Mockito.when(elected.isMaster()).thenReturn(true);
                Mockito.when(elected.getInternalCatalog()).thenReturn(successor.getInternalCatalog());
                Mockito.when(elected.getGlobalTransactionMgr()).thenReturn(manager);
                Mockito.when(elected.getEpoch()).thenReturn(31L);
                var retry = ChangelogPublish.retryFromCatalog(elected, db2.getId(), restored.getId(), job.getJobId());
                ChangelogSourceWindow sampled = Deencapsulation.invoke(retry, "nextHandoff");
                Assertions.assertNotNull(sampled);
                Assertions.assertEquals(Map.of(first.getId(), a + 1, second.getId(), b), sampled.getAfter());
                Assertions.assertEquals(Map.of(first.getId(), a + 2, second.getId(), b + 1), sampled.getUpper());
                if (delivery) {
                    checkLostDelivery(elected, retry, id, upper, record.getPrepared(), recovery,
                            following.get(0).getTransactionId(),
                            () -> publishDuringHandoff(successor, db2, restored, sampled.getAfter(), recovery));
                } else {
                    checkReceiptBoundary(manager, record.getPrepared(), sampled, id,
                            following.get(0).getTransactionId());
                }
                if (recovery.restoresImage()) {
                    var loaded = (GlobalTransactionMgr) successor.getGlobalTransactionMgr();
                    Assertions.assertNotSame(manager, loaded);
                    manager = loaded;
                    Mockito.when(elected.getGlobalTransactionMgr()).thenReturn(manager);
                    Mockito.when(elected.getEpoch()).thenReturn(32L);
                    retry = ChangelogPublish.retryFromCatalog(elected, db2.getId(), restored.getId(), job.getJobId());
                }
                ChangelogSourceWindow fresh = Deencapsulation.invoke(retry, "nextHandoff");
                Assertions.assertNotNull(fresh);
                Assertions.assertEquals(sampled.getAfter(), fresh.getAfter());
                Assertions.assertEquals(sampled.getUpper(), fresh.getUpper());
                Assertions.assertEquals(Set.of(id), manager.readChangelogWindow(record.getPrepared(), fresh)
                        .getOrdered().keySet());
                if (recovery == Recovery.RETRY_REPORT || recovery == Recovery.RETRY_PATH
                        || recovery == Recovery.RETRY_FUTURE) {
                    checkCompanionReport(db2, restored, record.getDecision().getCompanionIndexId(), retry, fresh,
                            recovery);
                } else if (recovery.expiresLabels()) {
                    checkHandoffExpiry(successor, db2, restored, manager, record.getPrepared(), fresh, id,
                            following.get(0).getTransactionId(), record.getDecision().getCompanionIndexId(), recovery);
                }
            }
        } finally {
            Config.enable_feature_changelog = enabled;
        }
    }

    private void publishDuringHandoff(Env env, Database db, OlapTable table, Map<Long, Long> after,
            Recovery recovery) throws Exception {
        boolean lateBinding = recovery.lateBinding();
        long first = CatalogTestUtil.testPartitionId2;
        long a = table.getPartition(first).getVisibleVersion();
        long b = table.getPartition(SECOND_PARTITION).getVisibleVersion();
        Assertions.assertEquals(Map.of(first, a - 2, SECOND_PARTITION, b - 3), after);
        var original = env.getTSOService();
        var clock = Mockito.mock(org.apache.doris.tso.TSOService.class);
        try {
            Deencapsulation.setField(env, "tsoService", clock);
            if (recovery == Recovery.RETRY_PRECOMMIT_IMAGE) {
                resumePrecommittedStreams(env, db, table, clock, a, b, after);
                return;
            }
            for (int i = 0; i < 2; i++) {
                var manager = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
                long time = 1003L + i;
                Mockito.doReturn(time).when(clock).getTSO();
                long id;
                if (lateBinding) {
                    var coordinator = new TransactionState.TxnCoordinator(
                            TransactionState.TxnSourceType.FE, 0, "localhost", 1);
                    String prefix = recovery == Recovery.RETRY_RESOLUTION_IMAGE
                            ? "restore_late_" : "late_during_delivery_";
                    id = manager.beginTransaction(db.getId(), new ArrayList<>(), prefix + i,
                            coordinator, LoadJobSourceType.BACKEND_STREAMING, 600);
                    Assertions.assertTrue(manager.getTransactionState(db.getId(), id).getTableIdList().isEmpty());
                } else {
                    id = beginStream(manager, db, table, "during_handoff_" + i);
                }
                manager.registerWriteSchema(db.getId(), id, plan(db, table, id));
                if (recovery.resolvesStream()) {
                    commitResolvedStream(manager, db, table, id, clock, time, i == 1);
                    var publisher = recovery == Recovery.RETRY_RESOLUTION_IMAGE
                            ? restorePendingStream(env, db, table, manager, id, i == 1) : manager;
                    finishMapped(publisher, db, table, id, a + i, b + i, false, time, after);
                    continue;
                }
                if (lateBinding) {
                    manager.updateMultiTableRunningTransactionTableIds(db.getId(), id, List.of(table.getId()));
                    Assertions.assertEquals(List.of(table.getId()),
                            manager.getTransactionState(db.getId(), id).getTableIdList());
                }
                if (recovery == Recovery.RETRY_TSO) {
                    // A second request resolves its tables before acquiring the commit locks.
                    // Deliver just that update after report checks but before the state transition.
                    Mockito.doAnswer(call -> {
                        var state = manager.getTransactionState(db.getId(), id);
                        Assertions.assertEquals(TransactionStatus.PREPARE, state.getTransactionStatus());
                        manager.updateMultiTableRunningTransactionTableIds(db.getId(), id,
                                List.of(CatalogTestUtil.testTableId1));
                        Assertions.assertEquals(List.of(CatalogTestUtil.testTableId1), state.getTableIdList());
                        return time;
                    }).when(clock).getTSO();
                }
                Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS),
                        "handoff retained a table lock across delivery");
                try {
                    if (recovery == Recovery.RETRY_PRECOMMIT) {
                        var reports = mappedReports(table);
                        manager.preCommitTransaction2PC(db, List.of(table), id, reports, 1000, null);
                        var preparing = manager.getTransactionState(db.getId(), id);
                        Assertions.assertEquals(TransactionStatus.PRECOMMITTED, preparing.getTransactionStatus());
                        manager.updateMultiTableRunningTransactionTableIds(db.getId(), id,
                                List.of(CatalogTestUtil.testTableId1));
                        Assertions.assertEquals(List.of(table.getId()), preparing.getTableIdList());
                        Assertions.assertEquals(Set.of(table.getId()), preparing.getIdToTableCommitInfos().keySet());
                        manager.commitTransaction2PC(db, List.of(table), id, 1000);
                    } else {
                        commitMapped(manager, db, table, id);
                    }
                } finally {
                    table.writeUnlock();
                }
                Assertions.assertEquals(TransactionStatus.COMMITTED,
                        manager.getTransactionState(db.getId(), id).getTransactionStatus());
                if (recovery == Recovery.RETRY_TSO) {
                    var committed = manager.getTransactionState(db.getId(), id);
                    Assertions.assertEquals(Set.of(table.getId()), committed.getIdToTableCommitInfos().keySet());
                    Assertions.assertEquals(List.of(table.getId()), committed.getTableIdList(),
                            "stale table overtook validated commit");
                }
                if (lateBinding) {
                    // A delayed request must not replace the table set used by finishTransaction.
                    manager.updateMultiTableRunningTransactionTableIds(db.getId(), id,
                            List.of(CatalogTestUtil.testTableId1));
                    Assertions.assertEquals(List.of(table.getId()),
                            manager.getTransactionState(db.getId(), id).getTableIdList(),
                            "late table list changed after commit");
                }
                // Exactly one complete publish report, while the older RPC is still outstanding.
                finishMapped(manager, db, table, id, a + i, b + i, false, time, after);
            }
        } finally {
            Deencapsulation.setField(env, "tsoService", original);
        }
    }

    private void resumePrecommittedStreams(Env env, Database db, OlapTable table,
            org.apache.doris.tso.TSOService clock, long a, long b, Map<Long, Long> after) throws Exception {
        var manager = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
        var coordinator = new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, 0, "localhost", 1);
        List<Long> streams = new ArrayList<>();
        var service = new FrontendServiceImpl(null);
        for (int i = 0; i < 3; i++) {
            long id = manager.beginTransaction(db.getId(), new ArrayList<>(), "restore_pre_" + i,
                    coordinator, LoadJobSourceType.BACKEND_STREAMING, 600);
            streams.add(id);
            manager.registerWriteSchema(db.getId(), id, plan(db, table, id));
            var req = new TLoadTxnCommitRequest();
            req.setTxnId(id);
            req.setTbls(List.of(table.getName()));
            List<Table> targets = Deencapsulation.invoke(service, "queryLoadCommitTables", req, db);
            manager.preCommitTransaction2PC(db, targets, id, mappedReports(table), 1000, null);
            Assertions.assertEquals(TransactionStatus.PRECOMMITTED,
                    manager.getTransactionState(db.getId(), id).getTransactionStatus());
        }
        var loaded = loadTransactionImage(env, db, table, manager);
        Deencapsulation.setField(env, "globalTransactionMgr", loaded);
        Assertions.assertSame(loaded, Env.getCurrentGlobalTransactionMgr());
        for (long id : streams) {
            var state = loaded.getTransactionState(db.getId(), id);
            var original = manager.getTransactionState(db.getId(), id);
            Assertions.assertNotSame(original, state);
            Assertions.assertEquals(TransactionStatus.PRECOMMITTED, state.getTransactionStatus());
            Assertions.assertEquals(original.getChangelogWriteMappings(id), state.getChangelogWriteMappings(id));
            var late = new TLoadTxnCommitRequest();
            late.setTxnId(id);
            late.setTbls(List.of(CatalogTestUtil.testTable1));
            List<Table> other = Deencapsulation.invoke(service, "queryLoadCommitTables", late, db);
            Assertions.assertEquals(List.of(db.getTableOrMetaException(CatalogTestUtil.testTableId1)), other);
            Assertions.assertEquals(List.of(table.getId()), state.getTableIdList());
        }
        // Aborting the middle stream must leave both partition versions available to the other two.
        long canceled = streams.get(1);
        loaded.abortTransaction2PC(db.getId(), canceled, List.of(table));
        Assertions.assertEquals(TransactionStatus.ABORTED,
                loaded.getTransactionState(db.getId(), canceled).getTransactionStatus());
        Assertions.assertEquals(a, table.getPartition(CatalogTestUtil.testPartitionId2).getVisibleVersion());
        Assertions.assertEquals(b, table.getPartition(SECOND_PARTITION).getVisibleVersion());
        // Commit in reverse order while the original derivation response is still unavailable.
        for (int i = 0; i < 2; i++) {
            long id = streams.get(i == 0 ? 2 : 0);
            long time = 1003L + i;
            Mockito.doReturn(time).when(clock).getTSO();
            var state = loaded.getTransactionState(db.getId(), id);
            loaded.commitTransaction2PC(db, db.getTablesOnIdOrderOrThrowException(state.getTableIdList()), id, 1000);
            Assertions.assertEquals(TransactionStatus.COMMITTED, state.getTransactionStatus());
            finishMapped(loaded, db, table, id, a + i, b + i, false, time, after);
            Assertions.assertEquals(TransactionStatus.VISIBLE, state.getTransactionStatus());
        }
    }

    private GlobalTransactionMgr loadTransactionImage(Env successor, Database db2, OlapTable restored,
            GlobalTransactionMgr manager) throws Exception {
        var bytes = new java.io.ByteArrayOutputStream();
        try (var output = new java.io.DataOutputStream(bytes)) {
            manager.write(output);
        }
        var loaded = new GlobalTransactionMgr(successor);
        loaded.addDatabaseTransactionMgr(db2.getId());
        loaded.setEditLog(successor.getEditLog());
        Assertions.assertFalse(restored.isWriteLockHeldByCurrentThread());
        var data = new java.io.ByteArrayInputStream(bytes.toByteArray());
        try (var checkpoint = new java.io.DataInputStream(data)) {
            loaded.readFields(checkpoint);
            Assertions.assertEquals(-1, checkpoint.read());
        }
        return loaded;
    }

    private GlobalTransactionMgr restorePendingStream(Env env, Database db, OlapTable table,
            GlobalTransactionMgr manager, long id, boolean multi) throws Exception {
        var original = manager.getTransactionState(db.getId(), id);
        var loaded = loadTransactionImage(env, db, table, manager);
        var state = loaded.getTransactionState(db.getId(), id);
        Assertions.assertNotSame(original, state);
        Assertions.assertEquals(TransactionStatus.COMMITTED, state.getTransactionStatus());
        Assertions.assertEquals(original.getCommitTSO(), state.getCommitTSO());
        Assertions.assertEquals(original.getChangelogWriteMappings(id), state.getChangelogWriteMappings(id));
        List<Long> expected = multi ? List.of(CatalogTestUtil.testTableId1, table.getId()) : List.of(table.getId());
        Assertions.assertEquals(expected, state.getTableIdList());
        Deencapsulation.setField(env, "globalTransactionMgr", loaded);
        Assertions.assertSame(loaded, Env.getCurrentGlobalTransactionMgr());
        // A delayed request resolves its own table list against the new owner before publication.
        var late = new TLoadTxnCommitRequest();
        late.setTxnId(id);
        late.setTbls(List.of(CatalogTestUtil.testTable1));
        List<Table> resolved = Deencapsulation.invoke(new FrontendServiceImpl(null), "queryLoadCommitTables", late, db);
        Assertions.assertEquals(List.of(db.getTableOrMetaException(CatalogTestUtil.testTableId1)), resolved);
        Assertions.assertEquals(expected, state.getTableIdList());
        return loaded;
    }

    private void commitResolvedStream(GlobalTransactionMgr manager, Database db, OlapTable table, long id,
            org.apache.doris.tso.TSOService clock, long time, boolean multi) throws Exception {
        var service = new FrontendServiceImpl(null);
        Table other = db.getTableOrMetaException(CatalogTestUtil.testTableId1);
        var single = new TLoadTxnCommitRequest();
        single.setTxnId(id);
        single.setTbls(List.of(table.getName()));
        var both = single.deepCopy();
        both.setTbls(List.of(table.getName(), other.getName()));
        List<Table> locked = Deencapsulation.invoke(service, "queryLoadCommitTables", multi ? both : single, db);
        Assertions.assertEquals(multi ? List.of(other, table) : List.of(table), locked);
        List<Long> expected = locked.stream().map(Table::getId).toList();
        var state = manager.getTransactionState(db.getId(), id);
        Assertions.assertEquals(expected, state.getTableIdList());
        var sampled = new java.util.concurrent.atomic.AtomicBoolean();
        Mockito.doAnswer(call -> {
            Assertions.assertEquals(TransactionStatus.PREPARE, state.getTransactionStatus());
            Deencapsulation.invoke(service, "queryLoadCommitTables", multi ? single : both, db);
            Assertions.assertEquals(multi ? List.of(table.getId()) : List.of(other.getId(), table.getId()),
                    state.getTableIdList());
            sampled.set(true);
            return time;
        }).when(clock).getTSO();
        // Only the mapped table receives rows. The requested lock set can still include the other table.
        manager.commitTransaction(db, locked, id, mappedReports(table), 0, null);
        Assertions.assertTrue(sampled.get());
        Assertions.assertEquals(TransactionStatus.COMMITTED, state.getTransactionStatus());
        Assertions.assertEquals(Set.of(table.getId()), state.getIdToTableCommitInfos().keySet());
        Assertions.assertEquals(expected, state.getTableIdList(), "stale request changed publication locks");
    }

    private TChangelogEvidenceGrant handoffReply(TNetworkAddress peer, TChangelogReplicaLookup dispatch)
            throws TException {
        var granted = ChangelogPreparation.lookupEvidence(peer, dispatch);
        var response = new TChangelogEvidenceGrant();
        byte[] encoded = new org.apache.thrift.TSerializer().serialize(granted);
        new org.apache.thrift.TDeserializer().deserialize(response, encoded);
        Assertions.assertEquals(granted, response);
        return response;
    }

    private void installHandoffBackend(Env leader) {
        var nodes = Mockito.mock(SystemInfoService.class);
        var backend = Mockito.mock(Backend.class);
        long id = CatalogTestUtil.testBackendId1;
        Mockito.when(leader.getClusterInfo()).thenReturn(nodes);
        Mockito.when(nodes.getBackend(id)).thenReturn(backend);
        Mockito.when(backend.getId()).thenReturn(id);
        Mockito.when(backend.getHost()).thenReturn("127.0.0.1");
        Mockito.when(backend.getBePort()).thenReturn(9060);
        Mockito.when(backend.getProcessEpoch()).thenReturn(5001L);
        Mockito.when(backend.isScheduleAvailable()).thenReturn(true);
        Mockito.when(backend.supportsOnlineChangelog()).thenReturn(true);
        var first = new DiskInfo("/first");
        first.setPathHash(101);
        var second = new DiskInfo("/second");
        second.setPathHash(102);
        Mockito.when(backend.getDisks()).thenReturn(ImmutableMap.of("/first", first, "/second", second));
    }

    @SuppressWarnings("unchecked")
    private void checkLostDelivery(Env leader, ChangelogPublish.Retry retry, long source, Map<Long, Long> versions,
            ChangelogSwitchInfo job, Recovery recovery, long nativeId,
            org.junit.jupiter.api.function.Executable write)
            throws Exception {
        boolean concurrent = recovery.writesDuringDelivery();
        boolean lostReply = recovery == Recovery.RETRY_DELIVERY || recovery == Recovery.RETRY_REPORT
                || recovery == Recovery.RETRY_PATH || recovery == Recovery.RETRY_FUTURE || recovery.expiresLabels()
                || concurrent;
        boolean relocate = recovery == Recovery.RETRY_MOVED;
        boolean between = recovery == Recovery.RETRY_BETWEEN;
        boolean revoke = recovery == Recovery.RETRY_REVOKED || between;
        var manager = (GlobalTransactionMgr) leader.getGlobalTransactionMgr();
        String saved = revoke ? GsonUtils.GSON.toJson(manager.getTransactionState(job.getDbId(), nativeId)) : null;
        Map<Replica, Long> moved = new HashMap<>();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        installHandoffBackend(leader);
        Backend backend = leader.getClusterInfo().getBackend(CatalogTestUtil.testBackendId1);
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        var client = Mockito.mock(BackendService.Client.class);
        var peer = new TNetworkAddress("127.0.0.1", 9060);
        Mockito.when(pool.borrowObject(peer)).thenReturn(client);
        Map<Long, Integer> published = new HashMap<>();
        List<Long> inspections = new ArrayList<>();
        List<Long> deliveries = new ArrayList<>();
        Map<Long, TChangelogDeriveRequest> durable = new HashMap<>();
        Mockito.when(client.switchChangelogPair(Mockito.any())).thenAnswer(call -> {
            TChangelogPairRequest pair = call.getArgument(0);
            Assertions.assertEquals(TChangelogPairAction.PUBLISH, pair.getAction());
            long id = pair.getBaseReplicaId();
            var ask = new TChangelogReplicaLookup().setDispatchId(pair.getDispatchId().deepCopy())
                    .setLeaderEpoch(pair.getLeaderEpoch()).setBackendId(CatalogTestUtil.testBackendId1)
                    .setProcessEpoch(backend.getProcessEpoch()).setBaseReplicaId(id).setPathHash(pair.getPathHash());
            var record = ChangelogPublish.lookupDispatched(peer, ask);
            Assertions.assertTrue(record.isSetActivationVersion());
            Assertions.assertEquals(id, record.getBaseReplicaId());
            published.merge(id, 1, Integer::sum);
            return new TStatus(TStatusCode.OK);
        });
        Mockito.when(client.inspectChangelogWrite(Mockito.any())).thenAnswer(call -> {
            TChangelogInspectRequest read = call.getArgument(0);
            var grant = handoffReply(peer, read.getDispatch());
            Assertions.assertEquals(read, grant.getInspection());
            Assertions.assertFalse(grant.isSetInstalled());
            Assertions.assertEquals(source, read.getPlan().getWriteTxnId());
            Assertions.assertEquals(1000L, read.getCommitTso());
            Assertions.assertEquals(versions.get(read.getPartitionId()), read.getVisibleVersion());
            long replica = read.getBaseReplicaId();
            inspections.add(replica);
            var observed = read.deepCopy();
            observed.unsetDispatch();
            return new TChangelogInspectResult().setStatus(new TStatus(TStatusCode.OK)).setObserved(observed)
                    .setBaseUid(new TUniqueId(1, replica)).setCompanionUid(new TUniqueId(2, replica))
                    .setLoadId(new TUniqueId(3, source)).setRowsetId("source-" + source + "-" + replica);
        });
        Mockito.when(client.deriveChangelogEvents(Mockito.any())).thenAnswer(call -> {
            TChangelogDeriveRequest derive = call.getArgument(0);
            var grant = handoffReply(peer, derive.getDispatch());
            Assertions.assertEquals(derive, grant.getDerivation());
            Assertions.assertTrue(grant.isSetInstalled());
            var installed = grant.getInstalled();
            var read = derive.getSource().getObserved();
            Assertions.assertEquals(leader.getEpoch(), installed.getLeaderEpoch());
            Assertions.assertEquals(backend.getProcessEpoch(), installed.getProcessEpoch());
            Assertions.assertEquals(read.getPlan().getMapping(), installed.getMapping());
            Assertions.assertEquals(read.getBaseTabletId(), installed.getBaseTabletId());
            Assertions.assertEquals(read.getCompanionTabletId(), installed.getCompanionTabletId());
            Assertions.assertEquals(read.getPathHash(), installed.getPathHash());
            Assertions.assertEquals(read.getPartitionId(), installed.getPartitionId());
            Assertions.assertEquals(derive.getLowerBound(), installed.getStartTso());
            Assertions.assertEquals(installed.getCommitted(), installed.getContinuousThrough());
            Assertions.assertTrue(installed.getCommitted() < read.getVisibleVersion());
            long replica = derive.getSource().getObserved().getBaseReplicaId();
            Assertions.assertEquals(replica, grant.getInstalled().getBaseReplicaId());
            Assertions.assertEquals(1000L, derive.getEventTso());
            Assertions.assertEquals(grant.getInstalled().getCommitted(), derive.getPrefixVersion());
            var observed = derive.deepCopy();
            observed.unsetDispatch();
            deliveries.add(replica);
            var prior = durable.putIfAbsent(replica, observed);
            if (prior != null) {
                Assertions.assertEquals(prior, observed);
            }
            if (deliveries.size() == (between ? 1 : 2)) {
                if (recovery == Recovery.RETRY_LEADER) {
                    Mockito.when(leader.getEpoch()).thenReturn(32L);
                } else if (recovery == Recovery.RETRY_BACKEND) {
                    Mockito.when(backend.getProcessEpoch()).thenReturn(5002L);
                } else if (revoke) {
                    // Keep the staged source intact. Revoke the other partition's native ordering proof.
                    Assertions.assertNotEquals(source, nativeId);
                    var receipt = manager.getTransactionState(job.getDbId(), nativeId);
                    Assertions.assertEquals(1001L, receipt.getCommitTSO());
                    var incomplete = GsonUtils.GSON.toJsonTree(receipt).getAsJsonObject();
                    Assertions.assertNotNull(incomplete.remove("changelogGapVersions"));
                    manager.replayUpsertTransactionState(GsonUtils.GSON.fromJson(incomplete, TransactionState.class));
                } else if (relocate) {
                    // The disk is still online, but the first companion has moved since its reply.
                    var first = durable.get(deliveries.get(0)).getSource().getObserved();
                    Assertions.assertNotEquals(read.getPartitionId(), first.getPartitionId());
                    var db = leader.getInternalCatalog().getDbOrMetaException(job.getDbId());
                    var table = (OlapTable) db.getTableOrMetaException(job.getTableId());
                    Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                    try {
                        var part = table.getPartition(first.getPartitionId());
                        var index = part.getIndex(table.getBaseIndexMeta().getChangelogIndexId());
                        Replica child = index.getTablet(first.getCompanionTabletId())
                                .getReplicaByBackendId(first.getBackendId());
                        Assertions.assertEquals(first.getPathHash(), child.getPathHash());
                        moved.put(child, child.getPathHash());
                        child.setPathHash(child.getPathHash() + 100);
                    } finally {
                        table.writeUnlock();
                    }
                } else {
                    if (concurrent) {
                        entered.countDown();
                        Assertions.assertTrue(release.await(20, TimeUnit.SECONDS), "new writes stalled");
                    }
                    throw new TException("lost reply after both legs were written");
                }
            }
            return new TChangelogDeriveResult().setStatus(new TStatus(TStatusCode.OK)).setObserved(observed)
                    .setEventRows(1).setEventRowsetId("derived-" + source + "-" + replica);
        });
        Assertions.assertEquals(ChangelogPublish.Progress.COMPLETE, retry.attemptBackend(pool));
        Assertions.assertEquals(2, published.size());
        ChangelogPublish.Handoff lost;
        if (concurrent) {
            var worker = Executors.newSingleThreadExecutor();
            try {
                var owner = retry;
                var pending = worker.submit(() -> owner.inspectHandoff(pool));
                if (!entered.await(10, TimeUnit.SECONDS)) {
                    pending.get(1, TimeUnit.SECONDS);
                    Assertions.fail("no second delivery");
                }
                Assertions.assertDoesNotThrow(write);
                Assertions.assertFalse(pending.isDone());
                release.countDown();
                lost = pending.get(10, TimeUnit.SECONDS);
            } finally {
                release.countDown();
                worker.shutdownNow();
                Assertions.assertTrue(worker.awaitTermination(10, TimeUnit.SECONDS));
            }
        } else {
            lost = retry.inspectHandoff(pool);
        }
        if (revoke) {
            try {
                Assertions.assertEquals(between ? 1 : 2, deliveries.size(), "dispatched after revoked ordering proof");
                Assertions.assertFalse(lost != null && lost.confirmed(), "accepted revoked native receipt");
                Assertions.assertNull(retry.inspectHandoff(pool));
                Assertions.assertEquals(2, inspections.size());
            } finally {
                manager.replayUpsertTransactionState(GsonUtils.GSON.fromJson(saved, TransactionState.class));
            }
        } else if (relocate) {
            try {
                Assertions.assertEquals(1, moved.size());
                Assertions.assertFalse(lost != null && lost.confirmed(), "accepted moved companion");
                Assertions.assertNull(retry.inspectHandoff(pool));
                Assertions.assertEquals(2, deliveries.size());
            } finally {
                moved.forEach(Replica::setPathHash);
            }
        } else if (lostReply) {
            Assertions.assertNotNull(lost);
            Assertions.assertFalse(lost.confirmed());
            Assertions.assertEquals(source, lost.transaction());
        } else {
            // The old receipt must not be accepted even when both RPCs returned OK.
            Assertions.assertNull(lost);
            Assertions.assertNull(retry.inspectHandoff(pool));
            if (recovery == Recovery.RETRY_LEADER) {
                Assertions.assertEquals(ChangelogPublish.Progress.STALE, retry.attemptBackend(pool));
                retry = ChangelogPublish.retryFromCatalog(leader, job.getDbId(), job.getTableId(), job.getJobId());
            }
            Assertions.assertEquals(ChangelogPublish.Progress.COMPLETE, retry.attemptBackend(pool));
        }
        boolean sameOwner = lostReply || relocate || revoke;
        for (int count : published.values()) {
            Assertions.assertEquals(sameOwner ? 1 : 2, count);
        }
        int sent = between ? 1 : 2;
        Assertions.assertEquals(sent, deliveries.size());
        Assertions.assertEquals(Set.copyOf(deliveries), durable.keySet());
        Assertions.assertEquals(published.keySet(), Set.copyOf(inspections));
        Assertions.assertEquals(2, inspections.size());
        Mockito.verify(pool, Mockito.times(relocate || revoke ? 0 : 1)).invalidateObject(peer, client);
        var recovered = retry.inspectHandoff(pool);
        Assertions.assertNotNull(recovered);
        Assertions.assertTrue(recovered.confirmed());
        Assertions.assertEquals(source, recovered.transaction());
        if (lost != null) {
            Assertions.assertEquals(lost.reads(), recovered.reads());
        }
        Assertions.assertEquals(4, inspections.size());
        Assertions.assertEquals(sent + 2, deliveries.size());
        Assertions.assertEquals(published.keySet(), Set.copyOf(inspections.subList(2, 4)));
        Assertions.assertEquals(published.keySet(), Set.copyOf(deliveries.subList(sent, sent + 2)));
        Assertions.assertEquals(published.keySet(), durable.keySet());
        Assertions.assertEquals(2, durable.size());
    }

    private void checkHandoffExpiry(Env env, Database db, OlapTable table, GlobalTransactionMgr manager,
            ChangelogSwitchInfo job, ChangelogSourceWindow window, long source, long receipt, long childIndex,
            Recovery recovery) throws Exception {
        org.apache.doris.transaction.DatabaseTransactionMgr local = Deencapsulation.invoke(manager,
                "getDatabaseTransactionMgr", db.getId());
        var threshold = Config.label_num_threshold;
        long expired = Long.MAX_VALUE / 2;
        try {
            Config.label_num_threshold = recovery == Recovery.RETRY_COUNT ? 1 : 0;
            // A response was lost after the first partition advanced. The other partition
            // still needs the exact original source and the subsequent native receipt.
            var loads = env.getLoadManager();
            String target = manager.getTransactionState(db.getId(), source).getLabel();
            String selected = recovery == Recovery.RETRY_LOAD_LABEL ? target : "";
            var accepted = 82012L;
            if (recovery == Recovery.RETRY_UNREGISTER || recovery == Recovery.RETRY_RECYCLE) {
                var bin = env.getRecycleBin();
                db.writeLock();
                table.writeLock();
                try {
                    db.unregisterTable(table.getId());
                    if (recovery == Recovery.RETRY_UNREGISTER) {
                        // DROP has not yet created a recycle entry. Expiry must yield without
                        // waiting behind the DDL locks or treating the absence as final.
                        java.util.concurrent.CompletableFuture.runAsync(() -> local.removeUselessTxns(expired))
                                .get(5, TimeUnit.SECONDS);
                        Assertions.assertNotNull(manager.getTransactionState(db.getId(), source),
                                "lost event during unregister");
                    }
                    Assertions.assertTrue(bin.recycleTable(db.getId(), table, true, false, 101L));
                } finally {
                    table.writeUnlock();
                    db.writeUnlock();
                }
                Assertions.assertSame(table, bin.getRecycledTable(db.getId(), table.getId()));
                if (recovery == Recovery.RETRY_RECYCLE) {
                    Assertions.assertThrows(DdlException.class, () -> manager.cleanLabel(db.getId(), target, false),
                            "retired recoverable handoff");
                }
                db.writeLock();
                try {
                    bin.replayRecoverTable(db, table.getId(), "");
                } finally {
                    db.writeUnlock();
                }
                Assertions.assertSame(table, db.getTableNullable(table.getId()));
                Assertions.assertNull(bin.getRecycledTable(db.getId(), table.getId()));
            }
            if (recovery.loadCleanup()) {
                Assertions.assertSame(manager, Env.getCurrentGlobalTransactionMgr());
                var jobToKeep = Mockito.mock(org.apache.doris.load.loadv2.LoadJob.class);
                Mockito.when(jobToKeep.getId()).thenReturn(accepted);
                Mockito.when(jobToKeep.getDbId()).thenReturn(db.getId());
                Mockito.when(jobToKeep.getLabel()).thenReturn(target);
                Mockito.when(jobToKeep.isCompleted()).thenReturn(true);
                loads.addLoadJob(jobToKeep);
                Assertions.assertSame(jobToKeep, loads.getLoadJob(accepted));
                var failure = Assertions.assertThrows(DdlException.class,
                        () -> loads.cleanLabel(db.getFullName(), selected), "load cleanup hid pending delivery");
                Assertions.assertTrue(failure.getMessage().contains("changelog"));
                Assertions.assertSame(jobToKeep, loads.getLoadJob(accepted));
            } else if (recovery.explicitCleanup()) {
                String label = recovery == Recovery.RETRY_LABEL
                        ? manager.getTransactionState(db.getId(), source).getLabel() : "";
                var failure = Assertions.assertThrows(DdlException.class,
                        () -> manager.cleanLabel(db.getId(), label, false), "cleanup admitted unresolved handoff");
                Assertions.assertTrue(failure.getMessage().contains("changelog"));
            } else {
                local.removeUselessTxns(recovery == Recovery.RETRY_COUNT ? 0 : expired);
            }
            Assertions.assertNotNull(manager.getTransactionState(db.getId(), source), "cleanup retired active source");
            Assertions.assertNotNull(manager.getTransactionState(db.getId(), receipt), "cleanup retired native bound");
            var restored = loadTransactionImage(env, db, table, manager);
            Assertions.assertEquals(Set.of(source), restored.readChangelogWindow(job, window).getOrdered().keySet());

            // Simulate continuous reports for every companion. Retention must then end.
            for (var part : table.getPartitions()) {
                for (var bucket : part.getIndex(childIndex).getTablets()) {
                    for (var replica : bucket.getReplicas()) {
                        replica.updateVersion(part.getVisibleVersion());
                    }
                }
            }
            org.apache.doris.transaction.DatabaseTransactionMgr loaded = Deencapsulation.invoke(restored,
                    "getDatabaseTransactionMgr", db.getId());
            if (recovery.loadCleanup()) {
                loads.cleanLabel(db.getFullName(), selected);
                Assertions.assertNull(loads.getLoadJob(accepted));
                Assertions.assertNull(manager.getTransactionState(db.getId(), source));
                Assertions.assertEquals(recovery == Recovery.RETRY_LOAD_LABEL,
                        manager.getTransactionState(db.getId(), receipt) != null);
                restored.cleanLabel(db.getId(), "", false);
            } else if (recovery.explicitCleanup()) {
                restored.cleanLabel(db.getId(), "", false);
            } else {
                loaded.removeUselessTxns(expired);
            }
            Assertions.assertNull(restored.getTransactionState(db.getId(), source));
            Assertions.assertNull(restored.getTransactionState(db.getId(), receipt));
        } finally {
            Config.label_num_threshold = threshold;
        }
    }

    private void checkCompanionReport(Database db, OlapTable table, long indexId, ChangelogPublish.Retry retry,
            ChangelogSourceWindow before, Recovery recovery) throws Exception {
        boolean refreshPath = recovery == Recovery.RETRY_PATH;
        long be = CatalogTestUtil.testBackendId1;
        var tablet = table.getPartition(SECOND_PARTITION).getIndex(indexId).getTablets().get(0);
        var replica = tablet.getReplicaByBackendId(be);
        long expected = before.getAfter().get(SECOND_PARTITION);
        Assertions.assertEquals(expected, replica.getVersion());
        var info = new org.apache.doris.thrift.TTabletInfo().setTabletId(tablet.getId())
                .setSchemaHash(table.getSchemaHashByIndexId(indexId)).setVersion(expected + 1)
                .setVersionHash(0).setDataSize(0).setRowCount(0).setPartitionId(SECOND_PARTITION)
                .setReplicaId(replica.getId()).setPathHash(replica.getPathHash());
        // A report from a previous physical replica can arrive after a new leader
        // has reattached the staged event. Exercise the real tablet sync path.
        var pending = com.google.common.collect.LinkedListMultimap.<Long, Long>create();
        pending.put(db.getId(), tablet.getId());
        long stamp = Env.getCurrentSystemInfo().getBackendReportVersion(be);
        if (recovery == Recovery.RETRY_FUTURE) {
            // A stale image can have the right tablet, disk and replica but contain a version
            // beyond this leader's committed range. A valid lower report must still be accepted.
            long committed = table.getPartition(SECOND_PARTITION).getCommittedVersion();
            Assertions.assertTrue(committed >= info.getVersion());
            var future = info.deepCopy().setVersion(committed + 1);
            var invalid = new org.apache.doris.thrift.TTablet().setTabletInfos(List.of(future));
            Deencapsulation.invoke(org.apache.doris.master.ReportHandler.class, "sync",
                    Map.of(tablet.getId(), invalid), pending, be, stamp);
            Assertions.assertEquals(expected, replica.getVersion(), "uncommitted version advanced companion");
            ChangelogSourceWindow unchanged = Deencapsulation.invoke(retry, "nextHandoff");
            Assertions.assertNotNull(unchanged);
            Assertions.assertEquals(before.getAfter(), unchanged.getAfter());
        }
        for (var old : List.of(info.deepCopy().setReplicaId(replica.getId() + 1),
                info.deepCopy().setPartitionId(CatalogTestUtil.testPartitionId2),
                info.deepCopy().setTabletId(SECOND_TABLET), info.deepCopy().setUsed(false),
                info.deepCopy().setPathHash(replica.getPathHash() + 1), info)) {
            var report = new org.apache.doris.thrift.TTablet().setTabletInfos(List.of(old));
            // Tablet report processing refreshes the path *before* entering sync. The live path
            // can therefore already match a stale report. Only the installed placement is stable.
            if (refreshPath) {
                Deencapsulation.invoke(Env.getCurrentInvertedIndex(), "updateReplicaBasicInfo", replica, old);
                Assertions.assertEquals(old.getPathHash(), replica.getPathHash());
            }
            Deencapsulation.invoke(org.apache.doris.master.ReportHandler.class, "sync",
                    Map.of(tablet.getId(), report), pending, be, stamp);
            if (refreshPath && old.getPathHash() != info.getPathHash()) {
                Assertions.assertEquals(expected, replica.getVersion(), "refreshed path acknowledged foreign event");
                Deencapsulation.invoke(Env.getCurrentInvertedIndex(), "updateReplicaBasicInfo", replica, info);
            }
            ChangelogSourceWindow next = Deencapsulation.invoke(retry, "nextHandoff");
            Assertions.assertNotNull(next);
            if (old != info) {
                Assertions.assertEquals(expected, replica.getVersion(), "foreign companion report moved cursor");
                Assertions.assertEquals(before.getAfter(), next.getAfter());
            } else {
                Assertions.assertEquals(expected + 1, replica.getVersion());
                Assertions.assertEquals(before.getUpper().get(SECOND_PARTITION), next.getAfter().get(SECOND_PARTITION));
                long first = CatalogTestUtil.testPartitionId2;
                Assertions.assertEquals(before.getAfter().get(first), next.getAfter().get(first));
            }
        }
    }

    private void checkReceiptBoundary(GlobalTransactionMgr manager, ChangelogSwitchInfo job,
            ChangelogSourceWindow sampled, long source, long receiptId) throws Exception {
        Assertions.assertEquals(Set.of(source), manager.readChangelogWindow(job, sampled).getOrdered().keySet());
        var preparing = ChangelogSourceWindow.freeze(job, sampled.getAfter(), sampled.getUpper(), 500);
        Assertions.assertThrows(org.apache.doris.common.AnalysisException.class,
                () -> manager.readChangelogWindow(job, preparing));
        var receipt = manager.getTransactionState(job.getDbId(), receiptId);
        String saved = GsonUtils.GSON.toJson(receipt);
        Assertions.assertEquals(1001L, receipt.getCommitTSO());
        // Reject earlier and tied native heads even when every timestamp in the receipt agrees.
        for (long time : List.of(999L, 1000L)) {
            var changed = GsonUtils.GSON.fromJson(saved, TransactionState.class);
            changed.setCommitTSO(time);
            var table = changed.getTableCommitInfo(job.getTableId());
            table.setCommitTSO(time);
            table.getIdToPartitionCommitInfo().values().forEach(part -> part.setTso(time));
            manager.replayUpsertTransactionState(changed);
            var failure = Assertions.assertThrows(org.apache.doris.common.AnalysisException.class,
                    () -> manager.readChangelogWindow(job, sampled));
            Assertions.assertTrue(failure.getMessage().contains("Missing earlier event"), failure.getMessage());
        }
        var incomplete = GsonUtils.GSON.toJsonTree(receipt).getAsJsonObject();
        Assertions.assertNotNull(incomplete.remove("changelogGapVersions"));
        manager.replayUpsertTransactionState(GsonUtils.GSON.fromJson(incomplete, TransactionState.class));
        Assertions.assertThrows(org.apache.doris.common.AnalysisException.class,
                () -> manager.readChangelogWindow(job, sampled));
        manager.replayUpsertTransactionState(GsonUtils.GSON.fromJson(saved, TransactionState.class));
        Assertions.assertEquals(Set.of(source), manager.readChangelogWindow(job, sampled).getOrdered().keySet());
    }

    private TOlapTableSchemaParam groupSchema(Database db, OlapTable table) throws Exception {
        var descriptors = new org.apache.doris.analysis.DescriptorTable();
        var tuple = descriptors.createTupleDescriptor();
        for (Column column : table.getBaseSchema(true)) {
            descriptors.addSlotDescriptor(tuple).setColumn(column);
        }
        var group = new org.apache.doris.planner.GroupCommitBlockSink(table, tuple, List.of(), "async_mode", 0);
        group.init(new TUniqueId(1, 2), -1, db.getId(), 60, 1, false, false, 60);
        TOlapTableSchemaParam planned = Deencapsulation.invoke(group, "createSchema", db.getId(), table);
        var schema = new TOlapTableSchemaParam();
        byte[] bytes = new org.apache.thrift.TSerializer().serialize(planned);
        new org.apache.thrift.TDeserializer().deserialize(schema, bytes);
        Assertions.assertEquals(db.getId(), schema.getDbId());
        Assertions.assertEquals(table.getId(), schema.getTableId());
        Assertions.assertEquals(table.getBaseSchemaVersion(), schema.getVersion());
        Assertions.assertFalse(schema.isSetStagedChangelogWrite());
        Assertions.assertEquals(1, schema.getIndexesSize());
        return schema;
    }

    private void verifyGroupSuccessor(TOlapTableSchemaParam prior, TOlapTableSchemaParam schema) {
        Assertions.assertFalse(prior.isSetChangelogPreviousSlotCount());
        Assertions.assertEquals(prior.getDbId(), schema.getDbId());
        Assertions.assertEquals(prior.getTableId(), schema.getTableId());
        Assertions.assertEquals(prior.getVersion() + 1, schema.getVersion());
        Assertions.assertEquals(prior.getIndexes().get(0).getId(), schema.getIndexes().get(0).getId());
        Assertions.assertTrue(schema.isSetChangelogPreviousSlotCount());
        Assertions.assertEquals(prior.getSlotDescsSize(), schema.getChangelogPreviousSlotCount());
        for (int i = 0; i < prior.getSlotDescsSize(); i++) {
            var before = prior.getSlotDescs().get(i);
            var after = schema.getSlotDescs().get(i);
            Assertions.assertEquals(before.getColName(), after.getColName());
            Assertions.assertEquals(before.getSlotType(), after.getSlotType());
            Assertions.assertEquals(before.getColUniqueId(), after.getColUniqueId());
        }
        Assertions.assertEquals(1, schema.getChangelogIndexSchemasSize());
        var index = schema.getIndexes().get(0);
        Assertions.assertTrue(index.isSetChangelogColumnMappings());
        Assertions.assertTrue(index.getChangelogIndexId() > 0);
        Assertions.assertEquals(index.getChangelogIndexId(), schema.getChangelogIndexSchemas().get(0).getId());
        Assertions.assertEquals(index.getColumnsSize(), schema.getSlotDescsSize());
        for (int i = 0; i < index.getColumnsSize(); i++) {
            Assertions.assertEquals(index.getColumns().get(i), schema.getSlotDescs().get(i).getColName());
        }
    }

    private interface ReplayCheck {
        void check(GlobalTransactionMgr manager, long db, TransactionState pending) throws Exception;

        default int advance() {
            return 0;
        }
    }

    private record LostMiddle(long first, List<Long> following, int prefix, TxnWriteSchemaSnapshot schema,
            ChangelogSwitchInfo job, int advance) implements ReplayCheck {
        @Override
        public void check(GlobalTransactionMgr manager, long db, TransactionState pending) throws Exception {
            // Expire a prefix through an interior leaf, then rebuild it out of order.
            List<Long> ids = new ArrayList<>();
            ids.add(first);
            ids.addAll(following.subList(0, prefix));
            List<String> records = ids.stream().map(id ->
                    GsonUtils.GSON.toJson(manager.getTransactionState(db, id))).toList();
            int last = ids.size() - 1;
            long middle = ids.get(last);
            // A delayed update to a VISIBLE source must break a previously complete
            // interval, even when the transaction ID and both endpoints are unchanged.
            for (String field : List.of("partitionTso", "partitionVersion", "tableTso", "replacePartition",
                    "tso", "table", "subtransaction")) {
                var changed = manager.getTransactionState(db, middle);
                Assertions.assertNotNull(changed.getPublishedChangelogSource(job));
                var info = changed.getTableCommitInfo(job.getTableId());
                var partition = info.getPartitionCommitInfo(SECOND_PARTITION);
                switch (field) {
                    case "partitionTso" -> partition.setTso(partition.getTso() + 1);
                    case "partitionVersion" -> partition.setVersion(partition.getVersion() + 1);
                    case "tableTso" -> info.setCommitTSO(info.getCommitTSO() + 1);
                    case "replacePartition" -> info.addPartitionCommitInfo(new PartitionCommitInfo(
                            SECOND_PARTITION, "", partition.getVersion(), 0, false, -1));
                    case "tso" -> changed.setCommitTSO(changed.getCommitTSO() + 1);
                    case "table" -> changed.putIdToTableCommitInfo(job.getTableId(),
                            new TableCommitInfo(job.getTableId()));
                    case "subtransaction" -> {
                        var child = Mockito.mock(SubTransactionState.class);
                        Mockito.when(child.getSubTransactionId()).thenReturn(middle + 10000);
                        changed.addSubTxnTableCommitInfo(child, changed.getTableCommitInfo(job.getTableId()));
                    }
                    default -> throw new AssertionError(field);
                }
                var modified = changed.getPublishedChangelogSource(job);
                if ("partitionVersion".equals(field)) {
                    Assertions.assertNotNull(modified);
                    Assertions.assertEquals(partition.getVersion(), modified.getVersion(SECOND_PARTITION));
                } else {
                    Assertions.assertNull(modified);
                }
                Map<Long, Long> moved = new HashMap<>();
                manager.finishTransaction(db, pending.getTransactionId(), moved, new HashMap<>());
                Assertions.assertEquals(TransactionStatus.COMMITTED, pending.getTransactionStatus(),
                        "retired range accepted after changing " + field);
                Assertions.assertTrue(moved.isEmpty());
                var restored = GsonUtils.GSON.fromJson(records.get(last), TransactionState.class);
                manager.replayUpsertTransactionState(restored);
            }
            var stale = manager.getTransactionState(db, middle);
            Assertions.assertNotNull(stale.getPublishedChangelogSource(job));
            var table = stale.getTableCommitInfo(job.getTableId());
            Assertions.assertThrows(UnsupportedOperationException.class,
                    () -> table.getIdToPartitionCommitInfo().remove(SECOND_PARTITION));
            Assertions.assertThrows(UnsupportedOperationException.class,
                    () -> stale.getIdToTableCommitInfos().remove(job.getTableId()));
            Assertions.assertThrows(UnsupportedOperationException.class,
                    () -> stale.getSubTxnIdToTableCommitInfo().put(middle + 1, table));
            Assertions.assertThrows(UnsupportedOperationException.class,
                    () -> stale.getErrorReplicas().add(middle));
            Assertions.assertNotNull(stale.getPublishedChangelogSource(job));
            stale.registerWriteSchema(middle, schema);
            Assertions.assertNull(stale.getPublishedChangelogSource(job));
            assertStillPending(manager, db, pending);
            var valid = GsonUtils.GSON.fromJson(records.get(last), TransactionState.class);
            manager.replayUpsertTransactionState(valid);

            // A different retained state with the same transaction ID and version must
            // invalidate all enclosing groups, even though both endpoints still match.
            var replaced = GsonUtils.GSON.fromJson(records.get(last), TransactionState.class);
            replaced.setErrorReplicas(Set.copyOf(valid.getPublishedChangelogSource(job).getProbe().getTargets()
                    .keySet()));
            Assertions.assertNull(replaced.getPublishedChangelogSource(job));
            manager.replayUpsertTransactionState(replaced);
            assertStillPending(manager, db, pending);
            manager.replayUpsertTransactionState(valid);
            manager.replayBatchRemoveTransactions(new BatchRemoveTransactionsOperation(Map.of(db, ids)));
            Assertions.assertNull(manager.getTransactionState(db, middle));
            Assertions.assertNotNull(manager.getTransactionState(db, following.get(last)));
            for (int pos = last - 1; pos >= 0; pos--) {
                manager.replayUpsertTransactionState(GsonUtils.GSON.fromJson(records.get(pos), TransactionState.class));
            }
            Assertions.assertNotNull(manager.getTransactionState(db, first).getPublishedChangelogSource(job));
            assertStillPending(manager, db, pending);
            manager.replayUpsertTransactionState(GsonUtils.GSON.fromJson(records.get(last), TransactionState.class));
        }
    }

    private record NativeGap(int advance, GapReplay replay, long middle, int reported) implements ReplayCheck {
        @Override
        public void check(GlobalTransactionMgr manager, long db, TransactionState pending) throws Exception {
            // On the new FE, check both the original staged source and the intermediate
            // mapped receipt. The newer receipt cannot substitute for either of them.
            if (replay != null) {
                replay.check(manager, db, pending);
            }
            if (middle > 0) {
                checkMiddle(manager, db, pending);
            }
        }

        private void checkMiddle(GlobalTransactionMgr manager, long db, TransactionState pending) throws Exception {
            long tableId = replay.job().getTableId();
            var receipt = manager.getTransactionState(db, middle);
            String saved = GsonUtils.GSON.toJson(receipt);
            // A backward link can be individually valid while crossing the staged event.
            long part = CatalogTestUtil.testPartitionId2;
            var first = manager.getTransactionState(db, replay.first()).getPublishedChangelogSource(replay.job());
            long original = first.getVersion(part);
            Assertions.assertTrue(original > 1);
            var changedLink = GsonUtils.GSON.toJsonTree(receipt).getAsJsonObject();
            var gaps = changedLink.getAsJsonObject("changelogGapVersions");
            Assertions.assertTrue(gaps.get(String.valueOf(part)).getAsLong() > original);
            gaps.addProperty(String.valueOf(part), original - 1);
            manager.replayUpsertTransactionState(GsonUtils.GSON.fromJson(changedLink, TransactionState.class));
            assertStillPending(manager, db, pending);
            receipt = GsonUtils.GSON.fromJson(saved, TransactionState.class);
            manager.replayUpsertTransactionState(receipt);

            var changed = Mockito.mock(OlapTable.class);
            Mockito.when(changed.getId()).thenReturn(tableId);
            Mockito.when(changed.getIndexIdToMeta(true)).thenReturn(Map.of());
            Assertions.assertFalse(receipt.getLoadedTblIndexes().get(tableId).isEmpty());
            receipt.refreshLoadedTableIndexesAfterVisible(changed);
            Assertions.assertTrue(receipt.getLoadedTblIndexes().get(tableId).isEmpty());
            Map<Long, Long> visible = new HashMap<>();
            manager.finishTransaction(db, pending.getTransactionId(), visible, new HashMap<>());
            Assertions.assertEquals(TransactionStatus.COMMITTED, pending.getTransactionStatus(),
                    "stale native indexes accepted");
            Assertions.assertTrue(visible.isEmpty());
            var restored = GsonUtils.GSON.fromJson(saved, TransactionState.class);
            var alias = restored.getLoadedTblIndexes();
            var indexes = alias.get(tableId);
            manager.replayUpsertTransactionState(restored);
            indexes.clear();
            alias.clear();
            var frozen = restored.getLoadedTblIndexes();
            Assertions.assertFalse(frozen.get(tableId).isEmpty());
            Assertions.assertThrows(UnsupportedOperationException.class, () -> frozen.remove(tableId));
            Assertions.assertThrows(UnsupportedOperationException.class, () -> frozen.get(tableId).clear());
            Deencapsulation.invoke(restored, "deferChangelogReplicas", Set.of(), Map.of());
            assertStillPending(manager, db, pending);
            manager.replayUpsertTransactionState(GsonUtils.GSON.fromJson(saved, TransactionState.class));
        }
    }

    private record GapReplay(long first, TxnWriteSchemaSnapshot schema, String source,
            long prior, ChangelogSwitchInfo job, String prefix) implements ReplayCheck {
        @Override
        public int advance() {
            return prefix != null ? 1 : 0;
        }

        @Override
        public void check(GlobalTransactionMgr manager, long db, TransactionState pending) throws Exception {
            // Simulate a mixed retry losing the staging envelope but retaining its index entry.
            var original = manager.getTransactionState(db, first);
            Assertions.assertNotNull(original.getPublishedChangelogSource(job));
            original.registerWriteSchema(first, schema);
            Assertions.assertNull(original.getPublishedChangelogSource(job));
            assertStillPending(manager, db, pending);

            // Expiry only removes the queue head. Replay the complete final-state prefix.
            var oldest = prefix != null ? GsonUtils.GSON.fromJson(prefix, TransactionState.class) : null;
            var expired = oldest == null ? List.of(first) : List.of(oldest.getTransactionId(), first);
            manager.replayBatchRemoveTransactions(new BatchRemoveTransactionsOperation(Map.of(db, expired)));
            if (oldest != null) {
                Assertions.assertNull(manager.getTransactionState(db, oldest.getTransactionId()));
            }
            Assertions.assertNull(manager.getTransactionState(db, first));
            Assertions.assertNotNull(manager.getTransactionState(db, prior));
            assertStillPending(manager, db, pending);

            // Recover the exact original in the fixture, then replay a prior native
            // receipt without its optional gap evidence. Neither half is sufficient.
            if (oldest != null) {
                manager.replayUpsertTransactionState(oldest);
                assertStillPending(manager, db, pending);
            }
            manager.replayUpsertTransactionState(GsonUtils.GSON.fromJson(source, TransactionState.class));
            Assertions.assertNotNull(manager.getTransactionState(db, first).getPublishedChangelogSource(job));
            var receipt = manager.getTransactionState(db, prior);
            var incomplete = GsonUtils.GSON.toJsonTree(receipt).getAsJsonObject();
            Assertions.assertNotNull(incomplete.remove("changelogGapVersions"));
            manager.replayUpsertTransactionState(GsonUtils.GSON.fromJson(incomplete, TransactionState.class));
            assertStillPending(manager, db, pending);
            manager.replayUpsertTransactionState(receipt);
        }
    }

    private static void assertStillPending(GlobalTransactionMgr manager, long db, TransactionState pending)
            throws Exception {
        Map<Long, Long> visible = new HashMap<>();
        manager.finishTransaction(db, pending.getTransactionId(), visible, new HashMap<>());
        Assertions.assertTrue(visible.isEmpty());
        Assertions.assertEquals(TransactionStatus.COMMITTED, pending.getTransactionStatus());
    }

    private void publishNextWriter(GlobalTransactionMgr global, Database db, OlapTable table,
            long a, long b, int step, long id, ReplayCheck loss) throws Exception {
        var txn = global.getTransactionState(db.getId(), id);
        Assertions.assertEquals(TransactionStatus.COMMITTED, txn.getTransactionStatus());
        Assertions.assertEquals(1000L + step, txn.getCommitTSO());
        Assertions.assertEquals(1, txn.getChangelogWriteMappings(id).size());
        long backend = CatalogTestUtil.testBackendId1;
        var daemon = Mockito.mock(PublishVersionDaemon.class, Mockito.CALLS_REAL_METHODS);
        var batch = new AgentBatchTask();
        var backends = table.getPartition(SECOND_PARTITION).getBaseIndex().getTablet(SECOND_TABLET)
                .getReplicas().stream().map(Replica::getBackendIdWithoutException).toList();
        try (var queue = Mockito.mockStatic(AgentTaskQueue.class)) {
            Deencapsulation.invoke(daemon, "genPublishTask", backends, txn, System.currentTimeMillis(),
                    new HashMap<>(), batch);
        }
        Assertions.assertEquals(backends.size(), batch.getAllTasks().size());
        var report = txn.getPublishVersionTasks().get(backend).get(0);
        var request = report.toThrift();
        Assertions.assertEquals(1, request.getChangelogColumnMappingsSize());
        var prior = Map.of(CatalogTestUtil.testPartitionId2, a, SECOND_PARTITION, b);
        Map<Long, Long> expected = new HashMap<>();
        for (var part : request.getPartitionVersionInfos()) {
            Assertions.assertEquals(1000L + step, part.getCommitTso());
            Assertions.assertEquals(prior.get(part.getPartitionId()) + 1 + step, part.getVersion());
            expected.put(part.getPartitionId(), part.getVersion());
        }
        Assertions.assertEquals(prior.keySet(), expected.keySet());
        Map<Long, Long> successes = new HashMap<>();
        for (var part : table.getPartitions()) {
            var parent = part.getBaseIndex().getTablets().get(0);
            long childId = table.getBaseIndexMeta().getChangelogIndexId();
            var child = part.getIndex(childId).getTablet(parent.getChangelogTabletId());
            long previous = prior.get(part.getId());
            if (loss instanceof NativeGap progress && progress.replay() == null
                    && part.getId() == CatalogTestUtil.testPartitionId2) {
                previous += progress.reported();
            }
            Assertions.assertEquals(previous, child.getReplicaByBackendId(backend).getVersion());
            Assertions.assertEquals(prior.get(part.getId()) + step, part.getVisibleVersion());
            successes.put(parent.getId(), 0L);
            successes.put(child.getId(), 0L);
        }
        Assertions.assertEquals(4, successes.size());
        report.setFinished(true);
        long companion = table.getBaseIndexMeta().getChangelogIndexId();
        var second = table.getPartition(SECOND_PARTITION).getIndex(companion).getTablets().get(0);
        for (long other : backends) {
            if (other != backend) {
                var extra = txn.getPublishVersionTasks().get(other).get(0);
                extra.setSuccTablets(Map.of(SECOND_TABLET, 0L, second.getId(), 0L));
                extra.setFinished(true);
            }
        }
        var partial = new HashMap<>(successes);
        partial.remove(second.getId());
        report.setSuccTablets(partial);
        global.finishTransaction(db.getId(), id, new HashMap<>(), new HashMap<>());
        Assertions.assertEquals(TransactionStatus.COMMITTED, txn.getTransactionStatus());
        report.setSuccTablets(successes);
        var moved = second.getReplicaByBackendId(backend);
        long path = moved.getPathHash();
        try {
            moved.setPathHash(path + 1);
            global.finishTransaction(db.getId(), id, new HashMap<>(), new HashMap<>());
            Assertions.assertEquals(TransactionStatus.COMMITTED, txn.getTransactionStatus());
        } finally {
            moved.setPathHash(path);
        }
        var leg = request.getPartitionVersionInfos().get(0);
        try {
            leg.setCommitTso(1000);
            global.finishTransaction(db.getId(), id, new HashMap<>(), new HashMap<>());
            Assertions.assertEquals(TransactionStatus.COMMITTED, txn.getTransactionStatus());
        } finally {
            leg.setCommitTso(1000L + step);
        }
        if (backends.size() == 3 && (step == 3 || step == 5)) {
            // The second replica still lacks two events. Only the third has a continuous report.
            second.getReplicaByBackendId(CatalogTestUtil.testBackendId2).updateVersion(b + step - 2);
            second.getReplicaByBackendId(CatalogTestUtil.testBackendId3).updateVersion(b + step);
            var extra = txn.getPublishVersionTasks().get(CatalogTestUtil.testBackendId2).get(0);
            extra.setSuccTablets(Map.of(SECOND_TABLET, 0L));
            global.finishTransaction(db.getId(), id, new HashMap<>(), new HashMap<>());
            Assertions.assertEquals(TransactionStatus.COMMITTED, txn.getTransactionStatus());
            extra.setSuccTablets(Map.of(SECOND_TABLET, 0L, second.getId(), 0L));
        }
        if (loss != null && loss.advance() > 0) {
            // Only a continuous report can advance the companion, and only for this partition.
            var first = table.getPartition(CatalogTestUtil.testPartitionId2).getIndex(companion);
            first.getTablets().get(0).getReplicaByBackendId(backend).updateVersion(a + loss.advance());
        }
        if (loss != null) {
            loss.check(global, db.getId(), txn);
        }
        Map<Long, Long> visible = new HashMap<>();
        global.finishTransaction(db.getId(), id, visible, new HashMap<>());
        Assertions.assertEquals(TransactionStatus.VISIBLE, txn.getTransactionStatus(),
                "stalled at mapped writer " + step);
        Assertions.assertEquals(expected, visible);
        for (var part : table.getPartitions()) {
            long childId = table.getBaseIndexMeta().getChangelogIndexId();
            var child = part.getIndex(childId).getTablets().get(0).getReplicaByBackendId(backend);
            long frontier = prior.get(part.getId());
            if (loss != null && part.getId() == CatalogTestUtil.testPartitionId2) {
                frontier += loss.advance();
            }
            Assertions.assertEquals(frontier, child.getVersion(), "newer event hid the missing old version");
            Assertions.assertTrue(child.getLastSuccessVersion() <= frontier);
            Assertions.assertTrue(child.getLastFailedVersion() < 0);
        }
    }

    @Test
    void twoPhasePublicationWaitsForBothFinalVersions() throws Exception {
        try (FakeEditLog log = new FakeEditLog(); FakeEnv fake = new FakeEnv();
                FakeTransactionIDGenerator ids = new FakeTransactionIDGenerator()) {
            Env env = CatalogTestUtil.createTestCatalog();
            GlobalTransactionMgr global = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
            global.setEditLog(env.getEditLog());
            Database db = env.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
            setupTable(db, table);
            replayPreparation(env, db, table);
            long id = beginStream(global, db, table, "publish_2pc");
            registerBase(global, db, table, id);
            Partition first = table.getPartition(CatalogTestUtil.testPartitionId2);
            Partition second = table.getPartition(SECOND_PARTITION);
            long a = first.getCommittedVersion();
            long b = second.getCommittedVersion();
            long be = CatalogTestUtil.testBackendId1;
            global.preCommitTransaction2PC(db, List.of(table), id, List.of(
                    new TabletCommitInfo(CatalogTestUtil.testTabletId2, be),
                    new TabletCommitInfo(SECOND_TABLET, be)), 1000, null);
            var clock = Mockito.mock(org.apache.doris.tso.TSOService.class);
            var observed = new AtomicLong(-1);
            Mockito.when(clock.tryAllocateStagedCommitTso(env)).thenAnswer(invocation -> {
                // The PRECOMMITTED stream is already in the running index. Sample the same list
                // as the publisher while final commit has not yet assigned its partition versions.
                observed.set(java.util.concurrent.CompletableFuture.supplyAsync(() ->
                        global.getReadyToPublishTransactions().stream()
                                .filter(txn -> txn.getTransactionId() == id).count()).get(5, TimeUnit.SECONDS));
                return 501L;
            });
            var oldClock = env.getTSOService();
            Deencapsulation.setField(env, "tsoService", clock);
            try {
                global.commitTransaction2PC(db, List.of(table), id, 1000);
            } finally {
                Deencapsulation.setField(env, "tsoService", oldClock);
            }
            var ready = global.getReadyToPublishTransactions().stream()
                    .filter(txn -> txn.getTransactionId() == id).collect(java.util.stream.Collectors.toList());
            Assertions.assertEquals(1, ready.size());
            var info = ready.get(0).getTableCommitInfo(table.getId());
            Assertions.assertEquals(a + 1, info.getPartitionCommitInfo(first.getId()).getVersion());
            Assertions.assertEquals(b + 1, info.getPartitionCommitInfo(second.getId()).getVersion());
            Assertions.assertEquals(0, observed.get(), "publisher observed a partially assigned 2PC transaction");
        }
    }

    @Test
    void twoPhaseCutRequiresReportsFromEveryWrittenPartition() throws Exception {
        checkPrecommitCoverage(false);
        checkPrecommitCoverage(true);
    }

    private void checkPrecommitCoverage(boolean complete) throws Exception {
        try (FakeEditLog log = new FakeEditLog(); FakeEnv fake = new FakeEnv();
                FakeTransactionIDGenerator ids = new FakeTransactionIDGenerator()) {
            Env env = CatalogTestUtil.createTestCatalog();
            GlobalTransactionMgr global = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
            global.setEditLog(env.getEditLog());
            Database db = env.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
            setupTable(db, table);
            ChangelogSwitchInfo job = replayPreparation(env, db, table);
            long id = beginStream(global, db, table, "partition_coverage");
            registerBase(global, db, table, id);
            Partition first = table.getPartition(CatalogTestUtil.testPartitionId2);
            Partition second = table.getPartition(SECOND_PARTITION);
            long a = first.getCommittedVersion();
            long b = second.getCommittedVersion();
            long be = CatalogTestUtil.testBackendId1;
            Replica replica = second.getBaseIndex().getTablet(SECOND_TABLET).getReplicaByBackendId(be);
            // A moved replica still commits its base rows, but cannot report for the pinned pair.
            if (!complete) {
                replica.setPathHash(103);
            }
            global.preCommitTransaction2PC(db, List.of(table), id, List.of(
                    new TabletCommitInfo(CatalogTestUtil.testTabletId2, be),
                    new TabletCommitInfo(SECOND_TABLET, be)), 1000, null);
            replica.setPathHash(102);
            String precommit = GsonUtils.GSON.toJson(log.getTransaction(id));
            var check = global.inspectChangelogCommits(job);
            Assertions.assertTrue(check.isPrecommitted(id));
            Assertions.assertEquals(complete ? 2 : 1, check.getProbes().get(id).getTargets().size());
            Assertions.assertFalse(check.stillClearFor(job));
            Assertions.assertEquals(complete, check.canFreeze(job, global), "all written partitions must report");
            global.commitTransaction2PC(db, List.of(table), id, 1000);
            Assertions.assertEquals(TransactionStatus.COMMITTED, log.getTransaction(id).getTransactionStatus());
            Assertions.assertEquals(a + 1, first.getCommittedVersion());
            Assertions.assertEquals(b + 1, second.getCommittedVersion());
            Assertions.assertFalse(check.canFreeze(job, global));
            Assertions.assertTrue(global.inspectChangelogCommits(job).canFreeze(job, global));

            Env successor = CatalogTestUtil.createTestCatalog();
            Database target = successor.getInternalCatalog().getDbOrMetaException(db.getId());
            OlapTable restored = (OlapTable) target.getTableOrMetaException(table.getId());
            setupTable(target, restored);
            ChangelogSwitchInfo recovered = replayPreparation(successor, target, restored);
            GlobalTransactionMgr manager = (GlobalTransactionMgr) successor.getGlobalTransactionMgr();
            manager.replayUpsertTransactionState(GsonUtils.GSON.fromJson(precommit, TransactionState.class));
            var replay = manager.inspectChangelogCommits(recovered);
            Assertions.assertTrue(replay.isPrecommitted(id));
            Assertions.assertEquals(complete, replay.canFreeze(recovered, manager));
            Assertions.assertFalse(replay.stillClearFor(recovered));
        }
    }

    @Test
    void originalSinkFinishesOnBothPartitionsBeforeFirstCutClockRead() throws Exception {
        try (FakeEditLog log = new FakeEditLog(); FakeEnv fake = new FakeEnv();
                FakeTransactionIDGenerator ids = new FakeTransactionIDGenerator()) {
            Env env = CatalogTestUtil.createTestCatalog();
            GlobalTransactionMgr global = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
            global.setEditLog(env.getEditLog());
            Database db = env.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
            setupTable(db, table);
            Partition first = table.getPartition(CatalogTestUtil.testPartitionId2);
            Partition second = table.getPartition(SECOND_PARTITION);
            long a = first.getCommittedVersion();
            long b = second.getCommittedVersion();
            TransactionState.TxnCoordinator coordinator = new TransactionState.TxnCoordinator(
                    TransactionState.TxnSourceType.FE, 0, "localhost", 1);
            long old = global.beginTransaction(db.getId(), List.of(table.getId()), "old_sink", coordinator,
                    LoadJobSourceType.BACKEND_STREAMING, 600);
            TxnWriteSchemaSnapshot original = plan(db, table, old);
            var job = replayPreparation(env, db, table);
            Env leader = Mockito.mock(Env.class);
            Mockito.when(leader.getGlobalTransactionMgr()).thenReturn(global);
            Mockito.when(leader.isReady()).thenReturn(true);
            Mockito.when(leader.isMaster()).thenReturn(true);
            Mockito.when(leader.getInternalCatalog()).thenReturn(env.getInternalCatalog());
            var clock = Mockito.mock(org.apache.doris.tso.TSOService.class);
            Mockito.when(leader.getTSOService()).thenReturn(clock);
            // Stop this test at the clock. No replica call or durable cut is needed.
            Mockito.when(clock.tryChangelogLowerBound(leader)).thenReturn(-1L);
            ChangelogStagedSchema.PairSender forbidden = (be, op) -> Assertions.fail("unexpected catch-up");
            Assertions.assertNull(ChangelogPreparation.resume(leader, table, forbidden));
            Mockito.verify(clock, Mockito.never()).tryChangelogLowerBound(leader);
            global.registerWriteSchema(db.getId(), old, original);
            Assertions.assertNull(ChangelogPreparation.resume(leader, table, forbidden));
            Mockito.verify(clock, Mockito.never()).tryChangelogLowerBound(leader);

            commit(global, db, table, old);
            Assertions.assertEquals(TransactionStatus.COMMITTED, log.getTransaction(old).getTransactionStatus());
            Assertions.assertEquals(a + 1, first.getCommittedVersion());
            Assertions.assertEquals(b + 1, second.getCommittedVersion());
            Assertions.assertNull(ChangelogPreparation.resume(leader, table, forbidden));
            Mockito.verify(clock).tryChangelogLowerBound(leader);
            Assertions.assertSame(job, table.getChangelogSwitchIntent());
            Assertions.assertTrue(job.isAwaitingCut());
            Assertions.assertFalse(table.hasChangelog());
        }
    }

    @Test
    void bothPartitionsAcceptActualCommitsWhileReplicaResponseIsDelayed() throws Exception {
        try (FakeEditLog log = new FakeEditLog(); FakeEnv fake = new FakeEnv();
                FakeTransactionIDGenerator ids = new FakeTransactionIDGenerator()) {
            Env env = CatalogTestUtil.createTestCatalog();
            GlobalTransactionMgr global = (GlobalTransactionMgr) env.getGlobalTransactionMgr();
            global.setEditLog(env.getEditLog());
            Database db = env.getInternalCatalog().getDbOrMetaException(CatalogTestUtil.testDbId1);
            OlapTable table = (OlapTable) db.getTableOrMetaException(CatalogTestUtil.testTableId2);
            setupTable(db, table);
            Partition first = table.getPartition(CatalogTestUtil.testPartitionId2);
            Partition second = table.getPartition(SECOND_PARTITION);
            TransactionState.TxnCoordinator coordinator = new TransactionState.TxnCoordinator(
                    TransactionState.TxnSourceType.FE, 0, "localhost", 1);
            long old = global.beginTransaction(db.getId(), List.of(table.getId()), "prior", coordinator,
                    LoadJobSourceType.INSERT_STREAMING, 600);
            TxnWriteSchemaSnapshot oldPlan = plan(db, table, old);
            ChangelogSwitchInfo job = replayPreparation(env, db, table);
            long seed = global.beginTransaction(db.getId(), List.of(table.getId()), "first", coordinator,
                    LoadJobSourceType.BACKEND_STREAMING, 600);
            global.registerWriteSchema(db.getId(), seed, plan(db, table, seed));
            commit(global, db, table, seed);
            // Simulate only the first visibility report. The next two commits stay in flight.
            first.updateVisibleVersion(first.getCommittedVersion());
            second.updateVisibleVersion(second.getCommittedVersion());
            // Restore the durable boundary that covers the first visible commit on both partitions.
            env.replayChangelogSwitchIntent(job.withFrozenCut(500,
                    Map.of(first.getId(), first.getCommittedVersion(), second.getId(), second.getCommittedVersion())));
            Assertions.assertTrue(table.getChangelogSwitchIntent().hasValidFrozenCut());
            Env leader = Mockito.mock(Env.class);
            Mockito.when(leader.getGlobalTransactionMgr()).thenReturn(global);
            Mockito.when(leader.isReady()).thenReturn(true);
            Mockito.when(leader.isMaster()).thenReturn(true);
            Mockito.when(leader.getInternalCatalog()).thenReturn(env.getInternalCatalog());
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            ExecutorService worker = Executors.newSingleThreadExecutor();
            try {
                Future<ChangelogPreparation.CatchUpPass> pass = worker.submit(() ->
                        ChangelogPreparation.resume(leader, table, (be, op) -> {
                            Assertions.assertEquals(TChangelogPairAction.CATCH_UP, op.getAction());
                            Assertions.assertEquals(op.getCompanion().getVersion() + 1, op.getCatchUpVersion());
                            entered.countDown();
                            Assertions.assertTrue(Assertions.assertDoesNotThrow(() -> release.await(10,
                                    TimeUnit.SECONDS)));
                            return new TStatus(TStatusCode.OK);
                        }));
                try {
                    if (!entered.await(5, TimeUnit.SECONDS)) {
                        pass.get(1, TimeUnit.SECONDS);
                        Assertions.fail("No catch-up request reached the transport");
                    }
                    long fresh = global.beginTransaction(db.getId(), List.of(table.getId()), "current", coordinator,
                            LoadJobSourceType.BACKEND_STREAMING, 600);
                    global.registerWriteSchema(db.getId(), fresh, plan(db, table, fresh));
                    global.registerWriteSchema(db.getId(), old, oldPlan);
                    for (long id : List.of(fresh, old)) {
                        commit(global, db, table, id);
                        Assertions.assertEquals(TransactionStatus.COMMITTED,
                                log.getTransaction(id).getTransactionStatus());
                    }
                    Assertions.assertEquals(15, table.getBaseOnlyThrough(job.getJobId(), first.getId()));
                    Assertions.assertEquals(33, table.getBaseOnlyThrough(job.getJobId(), second.getId()));
                    Assertions.assertFalse(pass.isDone());
                    Assertions.assertEquals(15, first.getCommittedVersion());
                    Assertions.assertEquals(33, second.getCommittedVersion());
                    Assertions.assertEquals(ChangelogWritePlan.Status.LEGACY_OR_STALE,
                            log.getTransaction(old).getChangelogWriteStatus(job));
                    Assertions.assertEquals(ChangelogWritePlan.Status.BE_UNVERIFIED,
                            log.getTransaction(fresh).getChangelogWriteStatus(job));
                    for (long id : List.of(old, fresh)) {
                        TransactionState replay = GsonUtils.GSON.fromJson(
                                GsonUtils.GSON.toJson(log.getTransaction(id)), TransactionState.class);
                        Assertions.assertEquals(log.getTransaction(id).getChangelogWriteStatus(job),
                                replay.getChangelogWriteStatus(job));
                        Assertions.assertTrue(replay.getChangelogWriteMappings(id).isEmpty());
                    }
                } finally {
                    release.countDown();
                }
                ChangelogPreparation.CatchUpPass report = pass.get(5, TimeUnit.SECONDS);
                Assertions.assertEquals(ChangelogWritePlan.CommitStatus.CHANGED, report.commitStatus);
                Assertions.assertEquals(Map.of(first.getId(), 13L, second.getId(), 31L), report.confirmedVersions);
                Assertions.assertFalse(table.hasChangelog());
            } finally {
                release.countDown();
                worker.shutdownNow();
            }
        }
    }
}

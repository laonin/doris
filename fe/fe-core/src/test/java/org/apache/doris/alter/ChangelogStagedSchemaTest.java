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

import org.apache.doris.alter.ChangelogPreparation.CommitCut;
import org.apache.doris.catalog.BinlogConfig;
import org.apache.doris.catalog.CatalogRecycleBin;
import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.ColumnToThrift;
import org.apache.doris.catalog.DataProperty;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.DiskInfo;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.LocalReplica;
import org.apache.doris.catalog.LocalTablet;
import org.apache.doris.catalog.LocalTabletInvertedIndex;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MetaIdGenerator;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.ReplicaAllocation;
import org.apache.doris.catalog.SinglePartitionInfo;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.TabletMeta;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.GenericPool;
import org.apache.doris.common.MetaNotFoundException;
import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.common.io.Text;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.journal.JournalEntity;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyTablePropertiesOp;
import org.apache.doris.persist.ChangelogSwitchInfo;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.OperationType;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.statistics.analysis.AnalysisManager;
import org.apache.doris.system.Backend;
import org.apache.doris.system.BackendHbResponse;
import org.apache.doris.system.Frontend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.BackendService;
import org.apache.doris.thrift.TAutoIncrementRangeRequest;
import org.apache.doris.thrift.TChangelogDeriveRequest;
import org.apache.doris.thrift.TChangelogDeriveResult;
import org.apache.doris.thrift.TChangelogInspectRequest;
import org.apache.doris.thrift.TChangelogInspectResult;
import org.apache.doris.thrift.TChangelogPairAction;
import org.apache.doris.thrift.TChangelogPairRequest;
import org.apache.doris.thrift.TChangelogReplicaLookup;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TOlapTableSchemaParam;
import org.apache.doris.thrift.TStagedChangelogWrite;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TStorageMedium;
import org.apache.doris.thrift.TStorageType;
import org.apache.doris.thrift.TTabletRole;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.ChangelogSourceFixture;
import org.apache.doris.transaction.ChangelogSourceWindow;
import org.apache.doris.transaction.ChangelogWriteMapping;
import org.apache.doris.transaction.ChangelogWritePlan;
import org.apache.doris.transaction.DatabaseTransactionMgr;
import org.apache.doris.transaction.GlobalTransactionMgrIface;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TransactionStatus;
import org.apache.doris.transaction.TxnStateCallbackFactory;
import org.apache.doris.transaction.TxnWriteSchemaSnapshot;
import org.apache.doris.tso.TSOService;

import com.google.common.collect.ImmutableMap;
import com.google.gson.JsonObject;
import org.apache.thrift.TException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockSettings;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongPredicate;
import java.util.stream.Collectors;

class ChangelogStagedSchemaTest {
    private OlapTable table(KeysType type) {
        Column key = new Column("k", PrimitiveType.INT);
        key.setIsKey(true);
        key.setUniqueId(3);
        Column value = new Column("v", PrimitiveType.INT);
        value.setUniqueId(7);
        List<Column> base = List.of(key, value);
        OlapTable table = new OlapTable(2, "t", base, type, new SinglePartitionInfo(), new RandomDistributionInfo(1));
        table.setBaseIndexId(3);
        // InternalCatalog persists the compression property even for the default codec.
        table.setCompressionType(org.apache.doris.thrift.TCompressionType.LZ4F);
        table.setIndexMeta(3, "t", base, 7, 42, (short) 1, TStorageType.COLUMN, type);
        table.getBaseIndexMeta().setMaxColUniqueId(12);
        table.setEnableUniqueKeyMergeOnWrite(type == KeysType.UNIQUE_KEYS);
        for (long id : new long[] {4, 5}) {
            MaterializedIndex index = new MaterializedIndex(3, MaterializedIndex.IndexState.NORMAL);
            index.setRowCount(1000 * id);
            Partition partition = new Partition(id, "p" + id, index, new RandomDistributionInfo(1));
            partition.setVisibleVersionAndTime(id * 10, 123456);
            partition.setNextVersion(id * 10 + 1);
            table.addPartition(partition);
        }
        return table;
    }

    private ChangelogStagedSchema stage(OlapTable table, boolean history) throws AnalysisException {
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true", "changelog.need_historical_value", String.valueOf(history)));
        table.readLock();
        try {
            return ChangelogStagedSchema.prepare(table, plan, 20, 1234);
        } finally {
            table.readUnlock();
        }
    }

    @Test
    void preservesColumnIdsAndIndependentPartitionVersions() throws AnalysisException {
        OlapTable table = table(KeysType.DUP_KEYS);
        ChangelogStagedSchema staged = stage(table, false);
        Assertions.assertEquals(List.of(3, 7, 13, 14), staged.getBaseSchema().stream()
                .map(Column::getUniqueId).collect(Collectors.toList()));
        Assertions.assertTrue(staged.getBaseSchema().get(2).isCommitTsoColumn());
        Assertions.assertTrue(staged.getBaseSchema().get(3).isRowLsnColumn());
        Assertions.assertEquals(Map.of(4L, 40L, 5L, 50L), staged.getPartitionVersions());
        Assertions.assertEquals(8, staged.getChangelogIndex().getSchemaVersion());
        Assertions.assertEquals(20, staged.getChangelogIndex().getChangelogIndexId());
        Assertions.assertEquals(2, table.getBaseSchema(true).size());
        Assertions.assertEquals(12, table.getBaseIndexMeta().getMaxColUniqueId());
        Assertions.assertEquals(1, table.getIndexIdToMeta(true).size());
        Assertions.assertFalse(table.hasChangelog());
        for (Partition p : table.getPartitions()) {
            Assertions.assertNull(p.getIndex(20));
            Assertions.assertEquals(1000 * p.getId(), p.getBaseIndex().getRowCount());
            Assertions.assertEquals(10 * p.getId(), p.getVisibleVersion());
        }
        staged.getBaseSchema().get(0).setUniqueId(98);
        Assertions.assertEquals(3, table.getBaseSchema(true).get(0).getUniqueId());
    }

    @Test
    void mowBeforeImagesAreStagedButNotPublished() throws AnalysisException {
        OlapTable table = table(KeysType.UNIQUE_KEYS);
        ChangelogStagedSchema staged = stage(table, true);
        Assertions.assertEquals(3, staged.getBaseSchema().size());
        Assertions.assertTrue(staged.getBaseSchema().get(2).isCommitTsoColumn());
        Assertions.assertTrue(staged.getChangelogIndex().getSchema().stream()
                .anyMatch(c -> c.getName().equals(Column.generateBeforeColName("v"))));
        Assertions.assertFalse(table.getChangelogConfig().getNeedHistoricalValue());
    }

    @Test
    void emptyCompanionsUseFrozenPartitionVersionsAndLocalReplicas() throws Exception {
        OlapTable table = table(KeysType.DUP_KEYS);
        ChangelogStagedSchema staged = stage(table, false);
        ChangelogConfig target = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true")).getTarget();
        ChangelogSwitchInfo job = new ChangelogSwitchInfo(1, 2, 101, 0, 7,
                staged.getPartitionVersions(), table.getChangelogConfig(), target);
        for (long id : new long[] {4, 5}) {
            Partition partition = table.getPartition(id);
            LocalTablet base = new LocalTablet(100 + id);
            LocalReplica replica = new LocalReplica(200 + id, 9, Replica.ReplicaState.NORMAL, id * 10 + 2, 42);
            replica.setPathHash(300 + id);
            base.addReplica(replica, true);
            partition.getBaseIndex().addTablet(base, null, true);
            partition.setVisibleVersionAndTime(id * 10 + 2, 123457);
            table.readLock();
            try {
                TChangelogPairRequest op = staged.prepareReplica(table, job, id, base.getId(), 9, 400 + id, 500 + id);
                Assertions.assertEquals(TChangelogPairAction.PREPARE, op.getAction());
                Assertions.assertEquals(101, op.getPeriodId());
                Assertions.assertEquals(200 + id, op.getBaseReplicaId());
                Assertions.assertEquals(300 + id, op.getPathHash());
                Assertions.assertEquals(id * 10, op.getCompanion().getVersion());
                Assertions.assertEquals(TTabletRole.TABLET_ROLE_CHANGELOG, op.getCompanion().getTabletRole());
                Assertions.assertEquals(1234, op.getCompanion().getTabletSchema().getSchemaHash());
                Assertions.assertNull(partition.getIndex(20));
                Assertions.assertEquals(id * 1000, partition.getBaseIndex().getRowCount());
                Assertions.assertThrows(AnalysisException.class,
                        () -> staged.prepareReplica(table, job, id, base.getId(), 10, 400 + id, 500 + id));
                replica.setPathHash(-1);
                Assertions.assertThrows(AnalysisException.class,
                        () -> staged.prepareReplica(table, job, id, base.getId(), 9, 400 + id, 500 + id));
            } finally {
                table.readUnlock();
            }
        }
    }

    private ChangelogSwitchInfo prepareJob(OlapTable table, ChangelogStagedSchema staged) throws Exception {
        for (long id : new long[] {4, 5}) {
            table.getPartitionInfo().setReplicaAllocation(id, new ReplicaAllocation((short) 2));
            LocalTablet base = new LocalTablet(100 + id);
            for (long be : new long[] {9, 10}) {
                LocalReplica replica = new LocalReplica(100 * id + be, be, Replica.ReplicaState.NORMAL, id * 10, 42);
                replica.setPathHash(300 + be);
                base.addReplica(replica, true);
            }
            table.getPartition(id).getBaseIndex().addTablet(base, null, true);
        }
        ChangelogConfig target = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true")).getTarget();
        return new ChangelogSwitchInfo(1, 2, 101, 0, 7,
                staged.getPartitionVersions(), table.getChangelogConfig(), target);
    }

    private ChangelogSwitchInfo reload(ChangelogSwitchInfo job) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        job.write(new DataOutputStream(bytes));
        return ChangelogSwitchInfo.read(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
    }

    private TransactionState writer(long id) {
        return new TransactionState(1, new ArrayList<>(List.of(2L)), id, "writer_" + id, null,
                TransactionState.LoadJobSourceType.BATCH_LOAD_JOB,
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, 0, "localhost", 1),
                -1, 60000);
    }

    @Test
    void stagedBindingSurvivesReplayWithoutActivatingTheCompanion() throws Exception {
        for (KeysType type : List.of(KeysType.DUP_KEYS, KeysType.UNIQUE_KEYS)) {
            boolean history = type == KeysType.UNIQUE_KEYS;
            OlapTable table = table(type);
            ChangelogStagedSchema staged = stage(table, history);
            ChangelogSwitchInfo initial = prepareJob(table, staged);
            ChangelogConfig target = new ChangelogConfig(true, 86400, history);
            ChangelogSwitchInfo job = new ChangelogSwitchInfo(1, 2, 101, 0, 7,
                    initial.getPartitionVersions(), table.getChangelogConfig(), target);
            job = reload(staged.freezePlacement(table, job, new AtomicLong(1000)::incrementAndGet));
            Env env = leader(table);
            env.replayChangelogSwitchIntent(job);
            TxnWriteSchemaSnapshot snapshot = TxnWriteSchemaSnapshot.captureForSink(1, 73, table, false);
            TransactionState txn = writer(73);
            txn.registerWriteSchema(73, snapshot);
            txn.setTransactionStatus(TransactionStatus.PRECOMMITTED);
            ChangelogSwitchInfo prepared = reload(job.prepared());
            env.replayChangelogSwitchIntent(prepared);
            ChangelogSwitchInfo frozen = reload(prepared.withFrozenCut(500, prepared.getPartitionVersions()));
            env.replayChangelogSwitchIntent(frozen);
            Assertions.assertSame(frozen, table.getChangelogSwitchIntent());
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            txn.write(new DataOutputStream(bytes));
            TransactionState replay = TransactionState.read(new DataInputStream(
                    new ByteArrayInputStream(bytes.toByteArray())));
            Assertions.assertEquals(ChangelogWritePlan.Status.BE_UNVERIFIED, replay.getChangelogWriteStatus(prepared));
            Assertions.assertEquals(ChangelogWritePlan.Status.BE_UNVERIFIED, replay.getChangelogWriteStatus(frozen));
            Assertions.assertTrue(replay.getChangelogWriteMappings(73).isEmpty());
            Assertions.assertFalse(table.hasChangelog());
            JsonObject persisted = GsonUtils.GSON.toJsonTree(replay.getWriteSchema(73, 2)).getAsJsonObject();
            JsonObject binding = persisted.getAsJsonObject("stagedPlan");
            Assertions.assertNotNull(binding);
            ChangelogWriteMapping expected = ChangelogWriteMapping.fromColumns(table.getBaseSchema(true),
                    staged.getChangelogIndex().getSchema(true), history);
            Assertions.assertEquals(expected, GsonUtils.GSON.fromJson(binding.get("mapping"),
                    ChangelogWriteMapping.class));
            binding.addProperty("sourceIndex", 999L);
            TransactionState wrong = writer(73);
            wrong.registerWriteSchema(73, GsonUtils.GSON.fromJson(persisted, TxnWriteSchemaSnapshot.class));
            Assertions.assertEquals(ChangelogWritePlan.Status.LEGACY_OR_STALE, wrong.getChangelogWriteStatus(job));
            replay.registerWriteSchema(73, TxnWriteSchemaSnapshot.capture(table, false));
            replay.registerWriteSchema(73, snapshot);
            Assertions.assertEquals(ChangelogWritePlan.Status.LEGACY_OR_STALE, replay.getChangelogWriteStatus(job));
        }
    }

    @Test
    void mappingFollowsCapturedColumnIdsAndCannotCrossChildTransactions() throws Exception {
        OlapTable table = existingTable();
        Env env = journalLeader(table, new ArrayList<>());
        ChangelogSwitchInfo job = ChangelogPreparation.begin(env, env.getInternalCatalog().getDbNullable(1L),
                table, ChangelogAlterPlan.analyze("t", new ChangelogConfig(), Map.of("changelog.enable", "true")));
        TxnWriteSchemaSnapshot snapshot = TxnWriteSchemaSnapshot.captureForSink(1, 74, table, false);
        JsonObject json = GsonUtils.GSON.toJsonTree(snapshot).getAsJsonObject();
        Assertions.assertTrue(json.has("stagedPlan"));
        TxnWriteSchemaSnapshot restored = GsonUtils.GSON.fromJson(json, TxnWriteSchemaSnapshot.class);
        TransactionState wrong = writer(75);
        wrong.registerWriteSchema(75, restored);
        Assertions.assertEquals(ChangelogWritePlan.Status.LEGACY_OR_STALE, wrong.getChangelogWriteStatus(job));
        JsonObject mapping = json.getAsJsonObject("stagedPlan").getAsJsonObject("mapping");
        mapping.getAsJsonArray("entries").get(0).getAsJsonObject().addProperty("current", 999);
        TransactionState stale = writer(74);
        stale.registerWriteSchema(74, GsonUtils.GSON.fromJson(json, TxnWriteSchemaSnapshot.class));
        Assertions.assertEquals(ChangelogWritePlan.Status.LEGACY_OR_STALE, stale.getChangelogWriteStatus(job));
        Assertions.assertTrue(stale.getChangelogWriteMappings(74).isEmpty());
    }

    @Test
    void recoveryReleasesUndispatchedLegacyEnableWithoutReplicaCalls() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo draft = new ChangelogSwitchInfo(1, 2, 101, 0, 7,
                stage(table, false).getPartitionVersions(), table.getChangelogConfig(),
                new ChangelogConfig(true, 86400, false));
        env.replayChangelogSwitchIntent(reload(draft));
        ChangelogPreparation.Recovery recovery = new ChangelogPreparation.Recovery();
        ChangelogStagedSchema.PairSender sender = (be, op) -> Assertions.fail("No replica was ever assigned");
        Mockito.when(env.isMaster()).thenReturn(false);
        recovery.schedule(env, Runnable::run, sender);
        Assertions.assertTrue(journal.isEmpty());
        Mockito.when(env.isMaster()).thenReturn(true);
        recovery.schedule(env, Runnable::run, sender);
        Assertions.assertEquals(1, journal.size());
        Assertions.assertTrue(journal.get(0).isReleased());
        Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, journal.get(0).getState());
        env.replayChangelogSwitchIntent(reload(draft));
        recovery.schedule(env, Runnable::run, sender);
        Assertions.assertTrue(table.getChangelogSwitchIntent().isReleased());
        Assertions.assertFalse(table.hasChangelog());
        Assertions.assertEquals(1, journal.size());
    }

    @Test
    void legacyPlacementCanOnlyCleanItsOwnReplicasAfterRestart() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogStagedSchema staged = stage(table, false);
        ChangelogSwitchInfo draft = new ChangelogSwitchInfo(1, 2, 101, 0, 7,
                staged.getPartitionVersions(), table.getChangelogConfig(), new ChangelogConfig(true, 86400, false));
        ChangelogSwitchInfo frozen = staged.freezePlacement(table, draft, new AtomicLong(1000)::incrementAndGet);
        JsonObject old = GsonUtils.GSON.toJsonTree(frozen).getAsJsonObject();
        old.getAsJsonObject("placement").remove("sourceIndex");
        old.getAsJsonObject("placement").remove("mapping");
        ChangelogSwitchInfo legacy = GsonUtils.GSON.fromJson(old, ChangelogSwitchInfo.class);
        env.replayChangelogSwitchIntent(legacy);
        env.replayChangelogSwitchIntent(reload(legacy.prepared()));
        TransactionState txn = writer(73);
        txn.registerWriteSchema(73, TxnWriteSchemaSnapshot.captureForSink(1, 73, table, false));
        Assertions.assertFalse(GsonUtils.GSON.toJson(txn).contains("stagedPlan"));
        List<Long> cancelled = new ArrayList<>();
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogPreparation.resume(env, table, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            long base = op.getBaseReplicaId();
            var pair = frozen.getPlacement().getPairs().get(base);
            Assertions.assertEquals(pair.getCompanionId(), op.getCompanion().getTabletId());
            Assertions.assertEquals(pair.getBackendId(), be);
            cancelled.add(base);
            return new TStatus(TStatusCode.OK);
        }));
        Assertions.assertEquals(4, cancelled.stream().distinct().count());
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, table.getChangelogSwitchIntent().getState());
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void rollingPlacementConvertsColumnsOnceOutsidePartitionLocks() throws Exception {
        OlapTable table = table(KeysType.DUP_KEYS);
        ChangelogStagedSchema staged = stage(table, false);
        ChangelogSwitchInfo job = prepareJob(table, staged);
        var ids = new AtomicLong(1000);
        var count = new AtomicLong();
        ChangelogSwitchInfo frozen;
        try (var converter = Mockito.mockStatic(ColumnToThrift.class, Mockito.CALLS_REAL_METHODS)) {
            converter.when(() -> ColumnToThrift.toThrift(Mockito.any(Column.class))).thenAnswer(call -> {
                if (count.getAndIncrement() == 0) {
                    boolean acquired = CompletableFuture.supplyAsync(() -> {
                        if (!table.tryWriteLock(0, TimeUnit.MILLISECONDS)) {
                            return false;
                        }
                        try {
                            commitBase(table, 4, 41);
                            return true;
                        } finally {
                            table.writeUnlock();
                        }
                    }).get(5, TimeUnit.SECONDS);
                    Assertions.assertTrue(acquired, "wire schema conversion held a partition read lock");
                }
                return call.callRealMethod();
            });
            frozen = staged.freezePlacement(table, job, ids::incrementAndGet);
        }
        Assertions.assertEquals(staged.getChangelogIndex().getSchema().size(), count.get());
        Assertions.assertEquals(41, table.getPartition(4).getCommittedVersion());
        Assertions.assertEquals(1006, ids.get());
        var restored = reload(frozen);
        staged.verifyPlacement(table, restored);
        var first = ChangelogStagedSchema.requestFor(restored, 409).getCompanion();
        var second = ChangelogStagedSchema.requestFor(restored, 509).getCompanion();
        Assertions.assertEquals(40, first.getVersion());
        Assertions.assertEquals(50, second.getVersion());
        Assertions.assertEquals(first.getTabletSchema(), second.getTabletSchema());
        Assertions.assertNotSame(first.getTabletSchema(), second.getTabletSchema());
    }

    @Test
    void replayAndCancellationKeepEveryOriginalDestination() throws Exception {
        OlapTable table = table(KeysType.DUP_KEYS);
        ChangelogStagedSchema staged = stage(table, false);
        ChangelogSwitchInfo job = prepareJob(table, staged);
        AtomicLong ids = new AtomicLong(1000);
        ChangelogSwitchInfo frozen = staged.freezePlacement(table, job, ids::incrementAndGet);
        Assertions.assertEquals(1006, ids.get());
        ChangelogSwitchInfo restored = reload(frozen);
        Assertions.assertEquals(frozen.getPlacement(), restored.getPlacement());
        Assertions.assertEquals(4, restored.getPlacement().getPairs().size());
        Assertions.assertThrows(AnalysisException.class, () -> staged.verifyPlacement(table, job));
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogStagedSchema.requestFor(job, 409));
        table.getPartition(4).setVisibleVersionAndTime(45, 123457);
        staged.verifyPlacement(table, restored);
        Assertions.assertThrows(AnalysisException.class, () -> stage(table, false).verifyPlacement(table, restored));
        ChangelogStagedSchema resumed = ChangelogStagedSchema.restore(table, restored);
        Assertions.assertEquals(Map.of(4L, 40L, 5L, 50L), resumed.getPartitionVersions());
        Assertions.assertEquals(20, resumed.getChangelogIndex().getIndexId());
        TChangelogPairRequest original = ChangelogStagedSchema.requestFor(frozen, 409);
        Assertions.assertEquals(40, original.getCompanion().getVersion());
        Assertions.assertEquals(original, ChangelogStagedSchema.requestFor(restored, 409));
        Assertions.assertEquals(original.getCompanion().getTabletId(),
                ChangelogStagedSchema.requestFor(restored, 410).getCompanion().getTabletId());
        Assertions.assertNotEquals(original.getCompanion().getTabletId(),
                ChangelogStagedSchema.requestFor(restored, 509).getCompanion().getTabletId());
        ChangelogSwitchInfo different = staged.freezePlacement(table, job, ids::incrementAndGet);
        Assertions.assertFalse(different.cancelled().follows(frozen));
        table.getPartition(4).getBaseIndex().getTablet(104).getReplicaByBackendId(9).setPathHash(999);
        Assertions.assertThrows(AnalysisException.class, () -> staged.verifyPlacement(table, restored));
        ChangelogSwitchInfo cancelled = reload(restored.cancelled());
        Assertions.assertTrue(cancelled.follows(frozen));
        for (long id : cancelled.getPlacement().getPairs().keySet()) {
            TChangelogPairRequest expected = ChangelogStagedSchema.requestFor(frozen, id);
            expected.setAction(TChangelogPairAction.CANCEL);
            Assertions.assertEquals(expected, ChangelogStagedSchema.requestFor(cancelled, id));
        }
        Assertions.assertEquals(309, ChangelogStagedSchema.requestFor(cancelled, 409).getPathHash());
        Assertions.assertFalse(table.hasChangelog());
    }

    private Env leader(OlapTable table) throws Exception {
        return leader(table, Mockito.withSettings());
    }

    private Env leader(OlapTable table, MockSettings settings) throws Exception {
        Env env = Mockito.mock(Env.class, settings);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class, settings);
        Database db = Mockito.mock(Database.class, settings);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.getRecycleBin()).thenReturn(new CatalogRecycleBin());
        GlobalTransactionMgrIface txns = Mockito.mock(GlobalTransactionMgrIface.class, settings);
        ChangelogWritePlan.CommitCheck check = Mockito.mock(ChangelogWritePlan.CommitCheck.class, settings);
        Mockito.when(env.getGlobalTransactionMgr()).thenReturn(txns);
        Mockito.when(txns.inspectChangelogCommits(Mockito.any())).thenReturn(check);
        Mockito.when(check.canFreeze(Mockito.any(), Mockito.same(txns))).thenReturn(true);
        Mockito.when(txns.recheckChangelogCommits(table, check))
                .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        Mockito.when(catalog.getDbNullable(1L)).thenReturn(db);
        Mockito.when(db.getTableNullable(2L)).thenReturn(table);
        Mockito.when(catalog.getDbOrMetaException(1L)).thenReturn(db);
        Mockito.when(db.getTableOrMetaException(2L, Table.TableType.OLAP)).thenReturn(table);
        Mockito.when(env.isMaster()).thenReturn(true);
        Mockito.when(env.isReady()).thenReturn(true);
        Mockito.when(env.getSchemaChangeHandler()).thenReturn(Mockito.mock(SchemaChangeHandler.class));
        Mockito.when(catalog.getDbIds()).thenReturn(List.of(1L));
        Mockito.doCallRealMethod().when(env).replayChangelogSwitchIntent(Mockito.any());
        return env;
    }

    private Env journalLeader(OlapTable table, List<ChangelogSwitchInfo> journal) throws Exception {
        return journalLeader(table, journal, () -> { });
    }

    private Env journalLeader(OlapTable table, List<ChangelogSwitchInfo> journal, Runnable preparingCleanup)
            throws Exception {
        return journalLeader(table, journal, preparingCleanup, leader(table));
    }

    private Env journalLeader(OlapTable table, List<ChangelogSwitchInfo> journal, Runnable preparingCleanup,
            Env env) throws Exception {
        return journalLeader(table, journal, preparingCleanup, env, () -> { });
    }

    private Env journalLeader(OlapTable table, List<ChangelogSwitchInfo> journal, Runnable preparingCleanup,
            Env env, Runnable preparingReady) throws Exception {
        TSOService clock = Mockito.mock(TSOService.class);
        Mockito.when(env.getTSOService()).thenReturn(clock);
        Mockito.when(clock.tryChangelogLowerBound(env)).thenReturn(500L);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        Mockito.when(db.getId()).thenReturn(1L);
        Mockito.when(db.getTables()).thenReturn(List.of(table));
        Mockito.when(db.getBinlogConfig()).thenReturn(new BinlogConfig());
        MetaIdGenerator generator = new MetaIdGenerator(1000);
        Mockito.when(env.getIdGeneratorBuffer(Mockito.anyLong())).thenAnswer(call ->
                generator.getIdGeneratorBuffer(call.getArgument(0)));
        EditLog log = Mockito.mock(EditLog.class);
        Field field = Env.class.getDeclaredField("editLog");
        field.setAccessible(true);
        field.set(env, log);
        Mockito.doCallRealMethod().when(env).recordChangelogSwitchIntent(Mockito.any());
        Mockito.doCallRealMethod().when(env).recordChangelogReplicaResult(Mockito.any());
        Mockito.doCallRealMethod().when(env).recordChangelogCut(Mockito.any(), Mockito.any());
        Mockito.when(log.prepareChangelogSwitchIntent(Mockito.any())).thenAnswer(call -> {
            Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
            ChangelogSwitchInfo intent = call.getArgument(0);
            if (intent.getState() == ChangelogSwitchInfo.State.CLEANED) {
                preparingCleanup.run();
            } else if (intent.getState() == ChangelogSwitchInfo.State.PREPARED && intent.getFrozenCut() == null) {
                preparingReady.run();
            }
            EditLog.EditLogItem item = Mockito.mock(EditLog.EditLogItem.class);
            Mockito.when(item.await()).thenAnswer(await -> {
                Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
                Assertions.assertNull(table.getChangelogSwitchIntent());
                journal.add(reload(intent));
                return (long) journal.size();
            });
            return (EditLog.ChangelogSubmission) () -> {
                Assertions.assertTrue(table.isWriteLockHeldByCurrentThread());
                return item;
            };
        });
        return env;
    }

    private OlapTable existingTable() throws Exception {
        OlapTable table = table(KeysType.DUP_KEYS);
        table.setEnableLightSchemaChange(true);
        prepareJob(table, stage(table, false));
        return table;
    }

    @Test
    void enableAlterRequiresFullCapabilitiesAndReusesDurablePreparation() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        SchemaChangeHandler handler = new SchemaChangeHandler();
        Mockito.when(env.getSchemaChangeHandler()).thenReturn(handler);
        SystemInfoService cluster = Mockito.mock(SystemInfoService.class);
        Frontend fe = Mockito.mock(Frontend.class);
        Backend be = Mockito.mock(Backend.class);
        Mockito.when(env.getFrontends(null)).thenReturn(List.of(fe));
        Mockito.when(cluster.getAllBackendsByAllCluster()).thenReturn(ImmutableMap.of(9L, be));
        Mockito.when(fe.supportsOnlineChangelog()).thenReturn(true);
        var enable = new ModifyTablePropertiesOp(Map.of("changelog.enable", "true",
                "changelog.ttl_seconds", "604800"));
        boolean enabled = Config.enable_feature_changelog;
        boolean paused = Config.forbid_running_alter_job;
        try (var current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            current.when(Env::getCurrentSystemInfo).thenReturn(cluster);
            Config.enable_feature_changelog = true;
            Config.forbid_running_alter_job = false;
            var unsupported = Assertions.assertThrows(DdlException.class,
                    () -> handler.updateChangelogConfig(db, table, List.of(enable)));
            Assertions.assertTrue(unsupported.getMessage().contains("capability on BE"), unsupported.getMessage());
            Mockito.when(be.supportsOnlineChangelog()).thenReturn(true);
            Config.forbid_running_alter_job = true;
            Assertions.assertThrows(DdlException.class,
                    () -> handler.updateChangelogConfig(db, table, List.of(enable)));
            Assertions.assertTrue(journal.isEmpty());
            Mockito.verify(env, Mockito.never()).getIdGeneratorBuffer(Mockito.anyLong());
            Config.forbid_running_alter_job = false;
            Assertions.assertFalse(handler.updateChangelogConfig(db, table, List.of(enable)));
            var job = table.getChangelogSwitchIntent();
            Assertions.assertEquals(ChangelogSwitchInfo.State.PREPARING, job.getState());
            Assertions.assertEquals(604800L, job.getTarget().getTtlSeconds());
            Assertions.assertFalse(table.hasChangelog());
            // Losing the first reply must not allocate a second tablet family.
            handler.updateChangelogConfig(db, table, List.of(enable));
            Assertions.assertSame(job, table.getChangelogSwitchIntent());
            Assertions.assertThrows(DdlException.class, () -> handler.updateChangelogConfig(db, table,
                    List.of(new ModifyTablePropertiesOp(Map.of("changelog.enable", "true",
                            "changelog.ttl_seconds", "3600")))));
            Assertions.assertThrows(DdlException.class, () -> handler.updateChangelogConfig(db, table,
                    List.of(new ModifyTablePropertiesOp(Map.of("changelog.enable", "false")))));
            Assertions.assertEquals(1, journal.size());
            var rows = handler.getAlterJobInfosByDb(db);
            Assertions.assertEquals(1, rows.size());
            Assertions.assertEquals(job.getJobId(), rows.get(0).get(0));
            Assertions.assertEquals("RUNNING", rows.get(0).get(9));
            Assertions.assertTrue(rows.get(0).get(10).toString().contains("PREPARING"));
            ChangelogPreparation.resume(env, table, (id, request) -> new TStatus(TStatusCode.OK));
            Assertions.assertEquals(ChangelogSwitchInfo.State.PREPARED, table.getChangelogSwitchIntent().getState());
            handler.updateChangelogConfig(db, table, List.of(enable));
            Assertions.assertEquals(2, journal.size());
            Assertions.assertEquals(job.getJobId(), table.getChangelogSwitchIntent().getJobId());
            Mockito.verify(env).getIdGeneratorBuffer(8L);
            Assertions.assertFalse(table.hasChangelog());
        } finally {
            Config.forbid_running_alter_job = paused;
            Config.enable_feature_changelog = enabled;
        }
    }

    @Test
    void newLeaderResumesTheSamePreparationAndShowsUnpublishedStatus() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        ChangelogSwitchInfo job = ChangelogPreparation.begin(env, db, table, plan);
        Assertions.assertSame(job, ChangelogPreparation.begin(env, db, table, plan));
        Mockito.verify(env).getIdGeneratorBuffer(8L);
        AtomicLong calls = new AtomicLong();
        Assertions.assertThrows(TException.class, () -> ChangelogPreparation.resume(env, table, (be, op) -> {
            Assertions.assertEquals(1, journal.size());
            if (calls.incrementAndGet() == 2) {
                throw new TException("lost prepare acknowledgement");
            }
            return new TStatus(TStatusCode.OK);
        }));
        Mockito.when(env.isMaster()).thenReturn(false);
        ChangelogPreparation.resume(env, table, (be, op) -> Assertions.fail("old leader sent an RPC"));
        Assertions.assertEquals(1, journal.size());

        OlapTable recovered = existingTable();
        Env successor = journalLeader(recovered, journal);
        successor.replayChangelogSwitchIntent(journal.get(0));
        ChangelogPreparation.resume(successor, recovered, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.PREPARE, op.getAction());
            calls.incrementAndGet();
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(6, calls.get());
        Assertions.assertEquals(2, journal.size());
        Assertions.assertEquals(ChangelogSwitchInfo.State.PREPARED, journal.get(1).getState());
        Assertions.assertEquals(job.getJobId(), journal.get(1).getJobId());
        Assertions.assertEquals(job.getCreateTimeMs(), journal.get(1).getCreateTimeMs());
        Assertions.assertEquals(job.getPlacement(), journal.get(1).getPlacement());
        OlapTable restarted = existingTable();
        Env next = journalLeader(restarted, journal);
        next.replayChangelogSwitchIntent(journal.get(0));
        next.replayChangelogSwitchIntent(journal.get(1));
        next.replayChangelogSwitchIntent(journal.get(0));
        ChangelogPreparation.resume(next, restarted, (be, op) -> Assertions.fail("unexpected prepare or publish"));
        Database current = next.getInternalCatalog().getDbNullable(1L);
        List<List<Comparable>> rows = new SchemaChangeHandler().getAlterJobInfosByDb(current);
        Assertions.assertEquals(1, rows.size());
        Assertions.assertEquals(13, rows.get(0).size());
        Assertions.assertEquals(job.getJobId(), rows.get(0).get(0));
        Assertions.assertEquals("RUNNING", rows.get(0).get(9));
        Assertions.assertTrue(rows.get(0).get(10).toString().contains("not recording"));
        Assertions.assertEquals("4/4 replicas prepared", rows.get(0).get(11));
        Assertions.assertFalse(restarted.getChangelogConfig().isEnable());
        Assertions.assertEquals(0, restarted.getChangelogPeriodId());
        Assertions.assertEquals(7, restarted.getBaseSchemaVersion());
    }

    @Test
    void discardedSchemaPoolTaskCannotStrandRecovery() throws Exception {
        OlapTable table = existingTable();
        Env env = journalLeader(table, new ArrayList<>());
        var job = startCleanupJob(env, table);
        var recovery = new ChangelogPreparation.Recovery();
        var pool = ThreadPoolManager.newDaemonCacheThreadPool(1, "changelog-saturated", false);
        var occupied = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var sent = new HashSet<Long>();
        ChangelogStagedSchema.PairSender sender = (id, request) -> {
            Assertions.assertEquals(TChangelogPairAction.PREPARE, request.getAction());
            Assertions.assertTrue(sent.add(request.getBaseReplicaId()));
            return new TStatus(TStatusCode.OK);
        };
        try {
            var running = pool.submit(() -> {
                occupied.countDown();
                release.await();
                return null;
            });
            Assertions.assertTrue(occupied.await(10, TimeUnit.SECONDS));
            recovery.schedule(env, pool, sender);
            Assertions.assertTrue(sent.isEmpty());
            Assertions.assertSame(job, table.getChangelogSwitchIntent());
            release.countDown();
            running.get(10, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            pool.shutdownNow();
            Assertions.assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        }
        recovery.schedule(env, Runnable::run, sender);
        Assertions.assertTrue(table.getChangelogSwitchIntent().isAwaitingCut());
        Assertions.assertEquals(job.getPlacement().getPairs().keySet(), sent);
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void activeSchemaPoolWorkerStillOwnsTheOnlyRecoveryPass() throws Exception {
        OlapTable table = existingTable();
        Env env = journalLeader(table, new ArrayList<>());
        var job = startCleanupJob(env, table);
        var recovery = new ChangelogPreparation.Recovery();
        var pool = ThreadPoolManager.newDaemonCacheThreadPool(2, "changelog-running", false);
        var sent = new AtomicLong();
        var nested = new AtomicLong();
        try {
            recovery.schedule(env, pool, (id, request) -> {
                sent.incrementAndGet();
                recovery.schedule(env, Runnable::run, (otherId, otherRequest) -> {
                    nested.incrementAndGet();
                    return new TStatus(TStatusCode.OK);
                });
                return new TStatus(TStatusCode.OK);
            });
        } finally {
            pool.shutdown();
            Assertions.assertTrue(pool.awaitTermination(15, TimeUnit.SECONDS));
        }
        Assertions.assertEquals(0, nested.get());
        Assertions.assertEquals(job.getPlacement().getPairs().size(), sent.get());
        Assertions.assertTrue(table.getChangelogSwitchIntent().isAwaitingCut());
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void queuedRecoveryStillRetriesAfterExplicitRejection() throws Exception {
        OlapTable table = existingTable();
        Env env = journalLeader(table, new ArrayList<>());
        startCleanupJob(env, table);
        var recovery = new ChangelogPreparation.Recovery();
        ChangelogStagedSchema.PairSender sender = (id, request) -> new TStatus(TStatusCode.OK);
        recovery.schedule(env, task -> {
            throw new RejectedExecutionException("test");
        }, sender);
        recovery.schedule(env, Runnable::run, sender);
        Assertions.assertTrue(table.getChangelogSwitchIntent().isAwaitingCut());
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void discoversImageWorkOnceAndDoesNotOverlapRecoveryPasses() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        ChangelogSwitchInfo job = ChangelogPreparation.begin(env, db, table, plan);
        Mockito.verify(env.getSchemaChangeHandler()).trackChangelogPreparation(job);
        ChangelogPreparation.Recovery recovery = new ChangelogPreparation.Recovery();
        List<Runnable> queued = new ArrayList<>();
        AtomicLong sent = new AtomicLong();
        ChangelogStagedSchema.PairSender sender = (id, request) -> {
            Assertions.assertEquals(TChangelogPairAction.PREPARE, request.getAction());
            if (sent.incrementAndGet() == 1) {
                throw new TException("retry on next scheduler pass");
            }
            return new TStatus(TStatusCode.OK);
        };
        Mockito.when(env.isMaster()).thenReturn(false);
        recovery.schedule(env, queued::add, sender);
        Assertions.assertTrue(queued.isEmpty());
        Mockito.when(env.isMaster()).thenReturn(true);
        recovery.schedule(env, queued::add, sender);
        recovery.schedule(env, queued::add, sender);
        Assertions.assertEquals(1, queued.size());
        queued.remove(0).run();
        Assertions.assertEquals(1, sent.get());
        Assertions.assertSame(job, table.getChangelogSwitchIntent());
        recovery.schedule(env, Runnable::run, sender);
        recovery.schedule(env, Runnable::run, sender);
        Assertions.assertEquals(5, sent.get());
        Mockito.verify(env.getInternalCatalog()).getDbIds();
        Assertions.assertEquals(ChangelogSwitchInfo.State.PREPARED, table.getChangelogSwitchIntent().getState());
        Assertions.assertFalse(table.hasChangelog());
    }

    private TChangelogReplicaLookup lookupFor(Backend node, TChangelogPairRequest wire) {
        Assertions.assertTrue(wire.isSetDispatchId() && wire.isSetDispatchDbId() && wire.isSetLeaderEpoch());
        return new TChangelogReplicaLookup().setDispatchId(wire.getDispatchId())
                .setLeaderEpoch(wire.getLeaderEpoch()).setBackendId(node.getId())
                .setProcessEpoch(node.getProcessEpoch()).setBaseReplicaId(wire.getBaseReplicaId())
                .setPathHash(wire.getPathHash());
    }

    private TChangelogPairRequest acknowledge(Backend node, TChangelogPairRequest wire) {
        var ask = lookupFor(node, wire);
        var peer = new TNetworkAddress(node.getHost(), 50233);
        var answer = ChangelogPreparation.lookupPreparation(peer, ask);
        Assertions.assertEquals(ask.getDispatchId(), answer.getDispatchId());
        Assertions.assertEquals(node.getId(), answer.getBackendId());
        Assertions.assertEquals(node.getProcessEpoch(), answer.getProcessEpoch());
        Assertions.assertEquals(ask.getLeaderEpoch(), answer.getLeaderEpoch());
        Assertions.assertEquals(wire.getBaseReplicaId(), answer.getBaseReplicaId());
        Assertions.assertEquals(wire.getPathHash(), answer.getPathHash());
        Assertions.assertEquals(wire.getDispatchDbId(), answer.getDbId());
        Assertions.assertEquals(wire.getJobId(), answer.getJobId());
        Assertions.assertEquals(wire.getPeriodId(), answer.getPeriodId());
        Assertions.assertEquals(wire.getAction().getValue(), answer.getAction());
        Assertions.assertEquals(wire.getCompanion(), answer.getCompanion());
        Assertions.assertEquals(wire.isSetCatchUpVersion(), answer.isSetCatchUpVersion());
        Assertions.assertEquals(wire.getCatchUpVersion(), answer.getCatchUpVersion());
        Assertions.assertFalse(ChangelogPreparation.lookupPreparation(peer, ask).isSetDispatchId());
        TChangelogPairRequest original = wire.deepCopy();
        original.unsetDispatchId();
        original.unsetDispatchDbId();
        original.unsetLeaderEpoch();
        return original;
    }

    @Test
    @SuppressWarnings("unchecked")
    void uncertainPreparationRetriesFrozenReplicaAndRejectsExpiredGrant() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        Backend node = cleanupBackend(9, 11);
        var cluster = Mockito.mock(SystemInfoService.class);
        Mockito.when(env.getClusterInfo()).thenReturn(cluster);
        Mockito.when(cluster.getBackend(9L)).thenReturn(node);
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        var client = Mockito.mock(BackendService.Client.class);
        Mockito.when(pool.borrowObject(Mockito.any())).thenReturn(client);
        var peer = new TNetworkAddress(node.getHost(), 44000);
        List<TChangelogReplicaLookup> callbacks = new ArrayList<>();
        Mockito.when(client.switchChangelogPair(Mockito.any())).thenAnswer(call -> {
            TChangelogPairRequest wire = call.getArgument(0);
            var ask = lookupFor(node, wire);
            callbacks.add(ask);
            if (callbacks.size() == 1) {
                // A remote OK without an independent lookup cannot create evidence.
                return new TStatus(TStatusCode.OK);
            }
            Assertions.assertFalse(ChangelogPreparation.lookupPreparation(peer, callbacks.get(0)).isSetAction());
            Assertions.assertFalse(ChangelogPreparation.lookupPreparation(peer,
                    ask.deepCopy().setPathHash(310L)).isSetAction());
            Assertions.assertFalse(ChangelogPreparation.lookupPreparation(peer,
                    ask.deepCopy().setProcessEpoch(12L)).isSetAction());
            Assertions.assertFalse(ChangelogPreparation.lookupPreparation(peer,
                    ask.deepCopy().setBaseReplicaId(509L)).isSetAction());
            Assertions.assertFalse(ChangelogPreparation.lookupPreparation(peer,
                    ask.deepCopy().setLeaderEpoch(ask.getLeaderEpoch() + 1)).isSetAction());
            Assertions.assertFalse(ChangelogPreparation.lookupPreparation(
                    new TNetworkAddress("127.0.0.10", 44000), ask).isSetAction());
            Assertions.assertFalse(ChangelogPublish.lookupDispatched(peer, ask).isSetActivationVersion());
            Assertions.assertEquals(ChangelogStagedSchema.requestFor(job, 409L), acknowledge(node, wire));
            return new TStatus(callbacks.size() == 2 ? TStatusCode.TIMEOUT : TStatusCode.OK);
        });
        var sender = ChangelogPreparation.client(env, pool).bind(table, job);
        var request = ChangelogStagedSchema.requestFor(job, 409L);
        var altered = request.deepCopy();
        altered.getCompanion().setVersion(101L);
        Assertions.assertThrows(TException.class, () -> sender.send(9L, altered));
        Assertions.assertThrows(TException.class, () -> sender.send(9L, request));
        Assertions.assertFalse(ChangelogPreparation.lookupPreparation(peer, callbacks.get(0)).isSetAction());
        Assertions.assertThrows(TException.class, () -> sender.send(9L, request));
        Assertions.assertEquals(TStatusCode.OK, sender.send(9L, request).getStatusCode());
        Assertions.assertEquals(3, callbacks.stream().map(TChangelogReplicaLookup::getDispatchId).distinct().count());
        Assertions.assertEquals(1, journal.size());
        Assertions.assertEquals(GsonUtils.GSON.toJsonTree(job), GsonUtils.GSON.toJsonTree(journal.get(0)));
        Assertions.assertFalse(request.isSetDispatchId());
    }

    @Test
    void frozenPrefixLookupSurvivesOneLongFlush() throws Exception {
        holdPrefixWriter(false, false, false, false, false);
    }

    @Test
    void frozenPrefixReplySurvivesOneLongFlush() throws Exception {
        holdPrefixWriter(true, false, false, false, false);
    }

    @Test
    void frozenPrefixDoesNotRestartTheFlushBudgetAfterLookup() throws Exception {
        holdPrefixWriter(false, true, false, false, false);
    }

    @Test
    void frozenPrefixDropsAReplyAfterLeaderChangeDuringFlush() throws Exception {
        holdPrefixWriter(true, false, true, false, false);
    }

    @Test
    void frozenPrefixLookupDoesNotOutwaitAContinuousWriter() throws Exception {
        holdPrefixWriter(false, false, false, true, false);
    }

    @Test
    void frozenPrefixStillRejectsLostReplyAfterFlush() throws Exception {
        holdPrefixWriter(false, false, false, false, true);
    }

    @SuppressWarnings("unchecked")
    private void holdPrefixWriter(boolean reply, boolean both, boolean stepDown, boolean persistent, boolean lost)
            throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        Env env = journalLeader(table, new ArrayList<>());
        var original = startCleanupJob(env, table);
        var request = ChangelogStagedSchema.requestFor(original, 409L);
        var prepared = confirmPreparation(env, table, original);
        Assertions.assertTrue(env.recordChangelogCut(prepared.withFrozenCut(500L, original.getPartitionVersions()),
                env.getGlobalTransactionMgr().inspectChangelogCommits(prepared)));
        request.setAction(TChangelogPairAction.CATCH_UP).setCatchUpVersion(request.getCompanion().getVersion());
        Backend node = cleanupBackend(9, 11);
        var cluster = Mockito.mock(SystemInfoService.class);
        Mockito.when(env.getClusterInfo()).thenReturn(cluster);
        Mockito.when(cluster.getBackend(9L)).thenReturn(node);
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        var client = Mockito.mock(BackendService.Client.class);
        Mockito.when(pool.borrowObject(Mockito.any())).thenReturn(client);
        var sender = ChangelogPreparation.client(env, pool).bind(table, table.getChangelogSwitchIntent());
        long epoch = env.getEpoch();
        AtomicBoolean inLookup = new AtomicBoolean();
        AtomicBoolean inReply = new AtomicBoolean();
        AtomicBoolean granted = new AtomicBoolean();
        AtomicLong lookupMisses = new AtomicLong();
        AtomicLong replyMisses = new AtomicLong();
        try (PendingWrite first = new PendingWrite(); PendingWrite second = new PendingWrite()) {
            Mockito.doAnswer(call -> {
                if (inLookup.get() || inReply.get()) {
                    PendingWrite writer = inLookup.get() ? first : second;
                    AtomicLong misses = inLookup.get() ? lookupMisses : replyMisses;
                    if (!persistent && misses.get() == (both ? 6 : 4)) {
                        writer.close();
                    }
                    boolean acquired = (boolean) call.callRealMethod();
                    if (!acquired && misses.incrementAndGet() == 3 && stepDown) {
                        Mockito.when(env.getEpoch()).thenReturn(epoch + 1);
                    }
                    return acquired;
                }
                return call.callRealMethod();
            }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
            Mockito.when(client.switchChangelogPair(Mockito.any())).thenAnswer(call -> {
                TChangelogPairRequest wire = call.getArgument(0);
                var ask = lookupFor(node, wire);
                var peer = new TNetworkAddress(node.getHost(), 45000);
                if (!reply) {
                    first.begin(table);
                    inLookup.set(true);
                }
                var grant = ChangelogPreparation.lookupPreparation(peer, ask);
                inLookup.set(false);
                granted.set(grant.isSetDispatchId());
                if (granted.get()) {
                    Assertions.assertEquals(ask.getDispatchId(), grant.getDispatchId());
                    Assertions.assertFalse(ChangelogPreparation.lookupPreparation(peer, ask).isSetDispatchId());
                    if (reply || both) {
                        second.begin(table);
                        inReply.set(true);
                    }
                }
                return new TStatus(lost ? TStatusCode.TIMEOUT : TStatusCode.OK);
            });
            boolean accepted;
            try {
                accepted = sender.send(9L, request).getStatusCode() == TStatusCode.OK;
            } catch (TException deferred) {
                Assertions.assertEquals("Unconfirmed changelog dispatch", deferred.getMessage());
                accepted = false;
            }
            Mockito.verify(client).switchChangelogPair(Mockito.any());
            Assertions.assertFalse(request.isSetDispatchId());
            Assertions.assertEquals(!persistent, granted.get(), "frozen prefix lookup during one flush");
            Assertions.assertEquals(!(both || stepDown || persistent || lost), accepted, "prefix readback after flush");
            Assertions.assertTrue(lookupMisses.get() + replyMisses.get() <= 12);
            if (both) {
                Assertions.assertEquals(6, lookupMisses.get());
                Assertions.assertTrue(replyMisses.get() > 0 && replyMisses.get() < 6);
            }
            if (stepDown) {
                Assertions.assertEquals(3, replyMisses.get());
            }
        }
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void frozenPrefixLookupSurvivesAShortWriterWithoutRepeatingTheRpc() throws Exception {
        contendOnFrozenPair(true, false, 1, false);
    }

    @Test
    void frozenPrefixReplySurvivesThreeBusyReadsWithoutRepeatingTheRpc() throws Exception {
        contendOnFrozenPair(true, true, 3, false);
    }

    @Test
    void frozenPrefixLookupYieldsAfterThreeBackoffs() throws Exception {
        contendOnFrozenPair(true, false, 5, false);
    }

    @Test
    void frozenPrefixLookupCannotCrossALeaderChange() throws Exception {
        contendOnFrozenPair(true, false, 2, true);
    }

    @Test
    void initialPreparationStillYieldsToTheFirstWriter() throws Exception {
        contendOnFrozenPair(false, false, 2, false);
    }

    @SuppressWarnings("unchecked")
    private void contendOnFrozenPair(boolean frozen, boolean after, int collisions, boolean stepDown)
            throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        Env env = journalLeader(table, new ArrayList<>());
        var job = startCleanupJob(env, table);
        var request = ChangelogStagedSchema.requestFor(job, 409L);
        if (frozen) {
            confirmPreparation(env, table, job);
            var prepared = table.getChangelogSwitchIntent();
            Assertions.assertTrue(env.recordChangelogCut(prepared.withFrozenCut(500L, job.getPartitionVersions()),
                    env.getGlobalTransactionMgr().inspectChangelogCommits(prepared)));
            request.setAction(TChangelogPairAction.CATCH_UP).setCatchUpVersion(request.getCompanion().getVersion());
        }
        Backend node = cleanupBackend(9, 11);
        var cluster = Mockito.mock(SystemInfoService.class);
        Mockito.when(env.getClusterInfo()).thenReturn(cluster);
        Mockito.when(cluster.getBackend(9L)).thenReturn(node);
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        var client = Mockito.mock(BackendService.Client.class);
        Mockito.when(pool.borrowObject(Mockito.any())).thenReturn(client);
        var sender = ChangelogPreparation.client(env, pool).bind(table, table.getChangelogSwitchIntent());
        long epoch = env.getEpoch();
        AtomicBoolean armed = new AtomicBoolean();
        AtomicLong misses = new AtomicLong();
        AtomicLong grants = new AtomicLong();
        Mockito.doAnswer(call -> {
            if (armed.get() && misses.get() < collisions) {
                try (PendingWrite writer = new PendingWrite()) {
                    writer.begin(table);
                    Assertions.assertFalse((boolean) call.callRealMethod());
                    if (misses.incrementAndGet() == collisions && stepDown) {
                        Mockito.when(env.getEpoch()).thenReturn(epoch + 1);
                    }
                    return false;
                }
            }
            return call.callRealMethod();
        }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
        Mockito.when(client.switchChangelogPair(Mockito.any())).thenAnswer(call -> {
            TChangelogPairRequest wire = call.getArgument(0);
            var ask = lookupFor(node, wire);
            var peer = new TNetworkAddress(node.getHost(), 45000);
            armed.set(!after);
            var grant = ChangelogPreparation.lookupPreparation(peer, ask);
            if (grant.isSetDispatchId()) {
                Assertions.assertEquals(ask.getDispatchId(), grant.getDispatchId());
                Assertions.assertEquals(request.getAction().getValue(), grant.getAction());
                Assertions.assertFalse(ChangelogPreparation.lookupPreparation(peer, ask).isSetDispatchId());
                grants.incrementAndGet();
            }
            armed.set(after);
            return new TStatus(TStatusCode.OK);
        });
        boolean success = frozen && collisions <= 3 && !stepDown;
        try {
            Assertions.assertEquals(TStatusCode.OK, sender.send(9L, request).getStatusCode());
            Assertions.assertTrue(success);
        } catch (TException deferred) {
            Assertions.assertEquals("Unconfirmed changelog dispatch", deferred.getMessage());
            Assertions.assertEquals(success ? 1 : 0, grants.get());
            Assertions.assertFalse(success);
        }
        Assertions.assertEquals(success ? 1 : 0, grants.get());
        Assertions.assertEquals(frozen ? Math.min(collisions, 4) : 1, misses.get());
        Mockito.verify(client).switchChangelogPair(Mockito.any());
        Assertions.assertFalse(request.isSetDispatchId());
    }

    @Test
    @SuppressWarnings("unchecked")
    void grantRechecksCurrentTermAndFrozenCatchUpLimit() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        var job = startCleanupJob(env, table);
        confirmPreparation(env, table, job);
        var prepared = table.getChangelogSwitchIntent();
        Assertions.assertTrue(env.recordChangelogCut(prepared.withFrozenCut(500L, job.getPartitionVersions()),
                env.getGlobalTransactionMgr().inspectChangelogCommits(prepared)));
        var frozen = table.getChangelogSwitchIntent();
        Backend node = cleanupBackend(9, 11);
        var cluster = Mockito.mock(SystemInfoService.class);
        Mockito.when(env.getClusterInfo()).thenReturn(cluster);
        Mockito.when(cluster.getBackend(9L)).thenReturn(node);
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        var client = Mockito.mock(BackendService.Client.class);
        Mockito.when(pool.borrowObject(Mockito.any())).thenReturn(client);
        var sender = ChangelogPreparation.client(env, pool).bind(table, frozen);
        // A valid binding must not let a caller supply its own dispatch identity.
        var replay = ChangelogStagedSchema.requestFor(job, 409L).setDispatchId(new TUniqueId(1L, 2L));
        Assertions.assertThrows(TException.class, () -> sender.send(9L, replay));
        replay.setAction(TChangelogPairAction.CANCEL);
        Assertions.assertThrows(TException.class, () -> sender.cancel(9L, replay));
        Mockito.verifyNoInteractions(pool);
        var request = ChangelogStagedSchema.requestFor(job, 409L).setAction(TChangelogPairAction.CATCH_UP);
        long start = request.getCompanion().getVersion();
        Assertions.assertThrows(TException.class, () -> sender.send(9L, request));
        Assertions.assertThrows(TException.class, () -> sender.send(9L, request.setCatchUpVersion(start - 1)));
        commitBase(table, request.getCompanion().getPartitionId(), start + 1);
        table.getPartition(request.getCompanion().getPartitionId()).setVisibleVersionAndTime(start + 1, 123457);
        Assertions.assertThrows(TException.class, () -> sender.send(9L, request.setCatchUpVersion(start + 1)));
        Mockito.verifyNoInteractions(client);
        AtomicLong attempts = new AtomicLong();
        Mockito.when(client.switchChangelogPair(Mockito.any())).thenAnswer(call -> {
            TChangelogPairRequest wire = call.getArgument(0);
            if (attempts.incrementAndGet() == 1) {
                Assertions.assertEquals(request, acknowledge(node, wire));
            } else {
                var ask = lookupFor(node, wire);
                Mockito.when(env.getEpoch()).thenReturn(ask.getLeaderEpoch() + 1);
                var peer = new TNetworkAddress(node.getHost(), 45000);
                Assertions.assertFalse(ChangelogPreparation.lookupPreparation(peer, ask).isSetDispatchId());
            }
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(TStatusCode.OK, sender.send(9L, request.setCatchUpVersion(start)).getStatusCode());
        Assertions.assertThrows(TException.class, () -> sender.send(9L, request));
        Assertions.assertSame(frozen, table.getChangelogSwitchIntent());
        Assertions.assertEquals(2, attempts.get());
    }


    @Test
    @SuppressWarnings("unchecked")
    void transportRechecksCapabilityAfterBorrowAndRefusesPublish() throws Exception {
        OlapTable table = existingTable();
        Env env = journalLeader(table, new ArrayList<>());
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        SystemInfoService cluster = Mockito.mock(SystemInfoService.class);
        Backend backend = Mockito.spy(cleanupBackend(9L, 11L));
        Mockito.when(env.getClusterInfo()).thenReturn(cluster);
        Mockito.when(cluster.getBackend(9L)).thenReturn(backend);
        Mockito.doReturn(false).when(backend).supportsOnlineChangelog();
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        BackendService.Client client = Mockito.mock(BackendService.Client.class);
        TNetworkAddress address = new TNetworkAddress(backend.getHost(), 9060);
        TChangelogPairRequest op = ChangelogStagedSchema.requestFor(job, 409L);
        var sender = ChangelogPreparation.client(env, pool).bind(table, job);
        Assertions.assertThrows(TException.class, () -> sender.send(9, op));
        Mockito.verifyNoInteractions(pool);
        Mockito.when(pool.borrowObject(address)).thenReturn(client);
        Mockito.when(backend.supportsOnlineChangelog()).thenReturn(true, false);
        Assertions.assertThrows(TException.class, () -> sender.send(9, op));
        Mockito.verify(pool).invalidateObject(address, client);
        Mockito.verifyNoInteractions(client);
        Mockito.when(backend.supportsOnlineChangelog()).thenReturn(true);
        Mockito.when(client.switchChangelogPair(Mockito.any())).thenAnswer(call -> {
            Assertions.assertEquals(op, acknowledge(backend, call.getArgument(0)));
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(TStatusCode.OK, sender.send(9, op).getStatusCode());
        Mockito.verify(pool).returnObject(address, client);
        op.setAction(TChangelogPairAction.PUBLISH);
        Assertions.assertThrows(TException.class, () -> sender.send(9, op));
        Mockito.verify(pool, Mockito.times(2)).borrowObject(address);
    }

    private Backend cleanupBackend(long id, long process) {
        Backend backend = new Backend(id, "127.0.0." + id, 9050);
        backend.setBePort(9060);
        BackendHbResponse heartbeat = new BackendHbResponse(id, 9060, 8040, 8060, System.currentTimeMillis(),
                process, "new", "mix", 0, 0, false, 0);
        heartbeat.setOnlineChangelogSupported(true);
        backend.handleHbResponse(heartbeat, false);
        DiskInfo disk = new DiskInfo("/data");
        disk.setPathHash(300 + id);
        backend.setDisks(ImmutableMap.of("/data", disk));
        return backend;
    }

    @Test
    @SuppressWarnings("unchecked")
    void cancellationRejectsOldClientAfterBackendReuseRestartAndDiskChange() throws Exception {
        OlapTable table = existingTable();
        Env env = journalLeader(table, new ArrayList<>());
        ChangelogSwitchInfo job = startCleanupJob(env, table).cancelled();
        env.recordChangelogSwitchIntent(job);
        SystemInfoService cluster = Mockito.mock(SystemInfoService.class);
        Mockito.when(env.getClusterInfo()).thenReturn(cluster);
        Backend original = cleanupBackend(9L, 11L);
        Backend replacement = cleanupBackend(9L, 11L);
        Mockito.when(cluster.getBackend(9L)).thenReturn(original);
        DiskInfo disk = replacement.getDisks().get("/data");
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        BackendService.Client client = Mockito.mock(BackendService.Client.class);
        TNetworkAddress address = new TNetworkAddress(original.getHost(), 9060);
        Mockito.when(pool.borrowObject(address)).thenReturn(client);
        TChangelogPairRequest op = ChangelogStagedSchema.requestFor(job, 409L);
        var sender = ChangelogPreparation.client(env, pool).bind(table, job);
        AtomicLong calls = new AtomicLong();
        Mockito.when(client.switchChangelogPair(Mockito.any())).thenAnswer(call -> {
            Assertions.assertEquals(op, acknowledge(cluster.getBackend(9L), call.getArgument(0)));
            long n = calls.incrementAndGet();
            if (n == 1) {
                Mockito.when(cluster.getBackend(9L)).thenReturn(replacement);
            } else if (n == 2) {
                replacement.setLastStartTime(12L);
            } else if (n == 3) {
                disk.setPathHash(999L);
            } else if (n == 4) {
                replacement.setBePort(9061);
            }
            return new TStatus(TStatusCode.OK);
        });
        for (int attempt = 0; attempt < 3; attempt++) {
            Assertions.assertThrows(TException.class, () -> sender.send(9L, op));
        }
        Assertions.assertThrows(TException.class, () -> sender.send(9L, op));
        Assertions.assertEquals(3, calls.get(), "a different disk must not receive the retry");
        disk.setPathHash(309L);
        Assertions.assertThrows(TException.class, () -> sender.send(9L, op));
        Mockito.verify(pool, Mockito.times(4)).invalidateObject(address, client);
        replacement.setBePort(9060);
        Assertions.assertEquals(TStatusCode.OK, sender.send(9L, op).getStatusCode());
        Mockito.verify(pool).returnObject(address, client);
    }

    @Test
    @SuppressWarnings("unchecked")
    void cleanupRechecksEarlierRepliesAndRetriesFrozenPairsAfterOfflineDiskReturns() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        env.recordChangelogSwitchIntent(job.cancelled());
        table.getPartition(4).getBaseIndex().getTablet(104).getReplicaByBackendId(9).setPathHash(999);
        Map<Long, Backend> nodes = new HashMap<>();
        nodes.put(9L, cleanupBackend(9L, 11L));
        nodes.put(10L, cleanupBackend(10L, 12L));
        SystemInfoService cluster = Mockito.mock(SystemInfoService.class);
        Mockito.when(env.getClusterInfo()).thenReturn(cluster);
        Mockito.when(cluster.getBackend(Mockito.anyLong())).thenAnswer(call -> nodes.get(call.getArgument(0)));
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        BackendService.Client client = Mockito.mock(BackendService.Client.class);
        Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class))).thenReturn(client);
        List<Long> sent = new ArrayList<>();
        AtomicLong calls = new AtomicLong();
        Mockito.when(client.switchChangelogPair(Mockito.any())).thenAnswer(call -> {
            TChangelogPairRequest wire = call.getArgument(0);
            long id = wire.getPathHash() - 300L;
            TChangelogPairRequest op = acknowledge(cluster.getBackend(id), wire);
            var pair = job.getPlacement().getPairs().get(op.getBaseReplicaId());
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            Assertions.assertEquals(job.getJobId(), op.getJobId());
            Assertions.assertEquals(pair.getPathHash(), op.getPathHash());
            Assertions.assertEquals(pair.getCompanionId(), op.getCompanion().getTabletId());
            Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
            sent.add(op.getBaseReplicaId());
            if (calls.incrementAndGet() == 4) {
                // Invalidate only a previous destination. The last RPC endpoint stays unchanged.
                long other = pair.getBackendId() == 9 ? 10L : 9L;
                nodes.put(other, cleanupBackend(other, 13L));
            }
            return new TStatus(TStatusCode.OK);
        });
        var sender = ChangelogPreparation.client(env, pool);
        ChangelogPreparation.Recovery recovery = new ChangelogPreparation.Recovery();
        recovery.schedule(env, Runnable::run, sender);
        Assertions.assertEquals(4, sent.size());
        Assertions.assertEquals(2, journal.size());
        Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, table.getChangelogSwitchIntent().getState());

        Backend returning = nodes.get(9L);
        returning.setAlive(false);
        sent.clear();
        recovery.schedule(env, Runnable::run, sender);
        Assertions.assertEquals(Set.of(410L, 510L), Set.copyOf(sent));
        returning.setAlive(true);
        DiskInfo disk = returning.getDisks().get("/data");
        disk.setState(DiskInfo.DiskState.OFFLINE);
        sent.clear();
        recovery.schedule(env, Runnable::run, sender);
        Assertions.assertEquals(Set.of(410L, 510L), Set.copyOf(sent));
        Assertions.assertEquals(2, journal.size());
        disk.setState(DiskInfo.DiskState.ONLINE);
        sent.clear();
        recovery.schedule(env, Runnable::run, sender);
        Assertions.assertEquals(job.getPlacement().getPairs().keySet(), Set.copyOf(sent));
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, journal.get(2).getState());
        Mockito.verify(pool, Mockito.never()).invalidateObject(Mockito.any(), Mockito.any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void cancelClientReturnFailureStillVisitsEveryFrozenReplica() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        env.recordChangelogSwitchIntent(job.cancelled());
        ChangelogSwitchInfo cancelled = table.getChangelogSwitchIntent();
        Map<Long, Backend> nodes = Map.of(9L, cleanupBackend(9L, 11L), 10L, cleanupBackend(10L, 12L));
        SystemInfoService cluster = Mockito.mock(SystemInfoService.class);
        Mockito.when(env.getClusterInfo()).thenReturn(cluster);
        Mockito.when(cluster.getBackend(Mockito.anyLong())).thenAnswer(call -> nodes.get(call.getArgument(0)));
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        BackendService.Client client = Mockito.mock(BackendService.Client.class);
        Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class))).thenReturn(client);
        List<Long> sent = new ArrayList<>();
        AtomicLong failAt = new AtomicLong(1);
        IllegalStateException lost = new IllegalStateException("client return failed after OK");
        Mockito.when(client.switchChangelogPair(Mockito.any())).thenAnswer(call -> {
            TChangelogPairRequest wire = call.getArgument(0);
            long id = wire.getPathHash() - 300L;
            TChangelogPairRequest op = acknowledge(cluster.getBackend(id), wire);
            Assertions.assertEquals(ChangelogStagedSchema.requestFor(cancelled, op.getBaseReplicaId()), op);
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
            sent.add(op.getBaseReplicaId());
            return new TStatus(TStatusCode.OK);
        });
        Mockito.doAnswer(call -> {
            if (sent.size() == failAt.get()) {
                throw lost;
            }
            return null;
        }).when(pool).returnObject(Mockito.any(TNetworkAddress.class), Mockito.same(client));
        var sender = ChangelogPreparation.client(env, pool);
        var destinations = cancelled.getPlacement().getPairs().keySet();
        for (int failure : new int[] {1, 2}) {
            sent.clear();
            failAt.set(failure);
            Exception error = Assertions.assertThrows(Exception.class,
                    () -> ChangelogStagedSchema.cleanup(env, table, cancelled, sender));
            Assertions.assertEquals(destinations.size(), sent.size());
            Assertions.assertEquals(destinations, Set.copyOf(sent));
            Assertions.assertTrue(error instanceof AnalysisException);
            Assertions.assertSame(lost, error.getCause());
            Assertions.assertTrue(error.getMessage().contains("base replica " + sent.get(failure - 1)));
            Assertions.assertSame(cancelled, table.getChangelogSwitchIntent());
            Assertions.assertEquals(2, journal.size());
        }
        Mockito.verify(env, Mockito.never()).recordChangelogReplicaResult(Mockito.any());
        sent.clear();
        failAt.set(0);
        Assertions.assertTrue(ChangelogStagedSchema.cleanup(env, table, cancelled, sender));
        Assertions.assertEquals(destinations.size(), sent.size());
        Assertions.assertEquals(destinations, Set.copyOf(sent));
        Assertions.assertEquals(3, journal.size());
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, journal.get(2).getState());
    }

    @Test
    void recycledCleanupRejectsRestartDuringFinalCatalogLookup() throws Exception {
        checkRecycledCleanupRetry(backend -> backend.setLastStartTime(99L));
    }

    @Test
    void recycledCleanupRejectsDiskReplacementDuringFinalCatalogLookup() throws Exception {
        checkRecycledCleanupRetry(backend -> {
            DiskInfo replacement = new DiskInfo("/data");
            replacement.setPathHash(309L);
            backend.setDisks(ImmutableMap.of("/data", replacement));
        });
    }

    @Test
    void cleanupRejectsRestartDuringJournalPreparation() throws Exception {
        checkRecycledCleanupRetry((env, backend) -> backend.setLastStartTime(99L), true);
    }

    @Test
    void recycledCleanupRechecksDiskAfterOfflineRoundTrip() throws Exception {
        checkRecycledCleanupRetry((env, backend) -> {
            DiskInfo disk = backend.getDisks().get("/data");
            disk.setState(DiskInfo.DiskState.OFFLINE);
            disk.setState(DiskInfo.DiskState.ONLINE);
        }, true);
    }

    @Test
    void recycledCleanupRechecksDiskAfterPathRoundTrip() throws Exception {
        checkRecycledCleanupRetry((env, backend) -> {
            DiskInfo disk = backend.getDisks().get("/data");
            disk.setPathHash(409L);
            disk.setPathHash(309L);
        }, true);
    }

    @Test
    @SuppressWarnings("unchecked")
    void repeatedOnlineReportKeepsTheSameEndpoint() throws Exception {
        Env env = journalLeader(existingTable(), new ArrayList<>());
        SystemInfoService cluster = Mockito.mock(SystemInfoService.class);
        Mockito.when(env.getClusterInfo()).thenReturn(cluster);
        Backend node = cleanupBackend(9L, 11L);
        Mockito.when(cluster.getBackend(9L)).thenReturn(node);
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        var pin = ChangelogPreparation.client(env, pool).pin(9, 309);
        DiskInfo disk = node.getDisks().get("/data");
        disk.setState(DiskInfo.DiskState.ONLINE);
        disk.setPathHash(309L);
        Assertions.assertTrue(pin.getAsBoolean());
        Mockito.verifyNoInteractions(pool);
    }

    @Test
    void cleanupRejectsDiskChangeDuringJournalPreparation() throws Exception {
        checkRecycledCleanupRetry((env, backend) -> {
            DiskInfo replacement = new DiskInfo("/data");
            replacement.setPathHash(309L);
            backend.setDisks(ImmutableMap.of("/data", replacement));
        }, true);
    }

    @Test
    void cleanupRejectsNewTermDuringJournalPreparation() throws Exception {
        checkRecycledCleanupRetry((env, backend) -> Mockito.when(env.getEpoch()).thenReturn(2L), true);
    }

    @Test
    void cleanupCannotJournalWithoutReceipts() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo cancelled = startCleanupJob(env, table).cancelled();
        env.recordChangelogSwitchIntent(cancelled);
        Assertions.assertThrows(DdlException.class, () -> env.recordChangelogSwitchIntent(cancelled.cleaned()));
        Assertions.assertSame(cancelled, table.getChangelogSwitchIntent());
        Assertions.assertEquals(2, journal.size());
    }

    @Test
    void cleanupRejectsSuccessorDuringJournalPreparation() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Runnable prepare = Mockito.mock(Runnable.class);
        Env env = journalLeader(table, journal, prepare);
        ChangelogSwitchInfo cancelled = startCleanupJob(env, table).cancelled();
        env.recordChangelogSwitchIntent(cancelled);
        ChangelogSwitchInfo next = new ChangelogSwitchInfo(1, 2, cancelled.getJobId() + 1, 0, 7,
                cancelled.getPartitionVersions(), table.getChangelogConfig(), cancelled.getTarget());
        Mockito.doAnswer(call -> {
            env.replayChangelogSwitchIntent(cancelled.cleaned());
            env.replayChangelogSwitchIntent(next);
            return null;
        }).when(prepare).run();
        Assertions.assertFalse(ChangelogStagedSchema.cleanup(env, table, cancelled,
                (be, op) -> new TStatus(TStatusCode.OK)));
        Assertions.assertSame(next, table.getChangelogSwitchIntent());
        Assertions.assertFalse(table.hasPendingChangelogIntent());
        Assertions.assertEquals(2, journal.size());
    }

    private void checkRecycledCleanupRetry(Consumer<Backend> change) throws Exception {
        checkRecycledCleanupRetry((env, backend) -> change.accept(backend), false);
    }

    @SuppressWarnings("unchecked")
    private void checkRecycledCleanupRetry(BiConsumer<Env, Backend> change, boolean duringPreparation)
            throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Runnable prepare = Mockito.mock(Runnable.class);
        Env env = journalLeader(table, journal, prepare);
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        env.recordChangelogSwitchIntent(job.cancelled());
        recycleForCleanup(env, table);
        SystemInfoService cluster = Mockito.mock(SystemInfoService.class);
        Mockito.when(env.getClusterInfo()).thenReturn(cluster);
        Backend nine = cleanupBackend(9L, 11L);
        Backend ten = cleanupBackend(10L, 12L);
        Mockito.when(cluster.getBackend(9L)).thenReturn(nine);
        Mockito.when(cluster.getBackend(10L)).thenReturn(ten);
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        BackendService.Client client = Mockito.mock(BackendService.Client.class);
        Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class))).thenReturn(client);
        List<Long> sent = new ArrayList<>();
        Mockito.when(client.switchChangelogPair(Mockito.any())).thenAnswer(call -> {
            TChangelogPairRequest wire = call.getArgument(0);
            long id = wire.getPathHash() - 300L;
            TChangelogPairRequest op = acknowledge(cluster.getBackend(id), wire);
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            sent.add(op.getBaseReplicaId());
            return new TStatus(TStatusCode.OK);
        });
        AtomicLong changes = new AtomicLong();
        if (duringPreparation) {
            Mockito.doAnswer(call -> {
                Assertions.assertEquals(job.getPlacement().getPairs().keySet(), Set.copyOf(sent));
                if (changes.compareAndSet(0, 1)) {
                    change.accept(env, nine);
                }
                return null;
            }).when(prepare).run();
        } else {
            Database db = env.getInternalCatalog().getDbNullable(1L);
            Mockito.when(db.getTableNullable(2L)).thenAnswer(call -> {
                if (sent.size() == 4 && changes.compareAndSet(0, 1)) {
                    change.accept(env, nine);
                }
                return null;
            });
        }
        var sender = ChangelogPreparation.client(env, pool);
        var recovery = new ChangelogPreparation.Recovery();
        recovery.schedule(env, Runnable::run, sender);
        Assertions.assertEquals(1, changes.get());
        Assertions.assertFalse(table.hasPendingChangelogIntent());
        Assertions.assertEquals(2, journal.size(), "journal accepted a stale disk receipt");
        Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, table.getChangelogSwitchIntent().getState());
        Assertions.assertThrows(DdlException.class,
                () -> env.getInternalCatalog().beforeEraseTable(1L, table, false));

        sent.clear();
        recovery.schedule(env, Runnable::run, sender);
        Assertions.assertEquals(job.getPlacement().getPairs().keySet(), Set.copyOf(sent));
        Assertions.assertEquals(3, journal.size());
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, journal.get(2).getState());
    }

    @Test
    void progressSamplingDefersTheWholeReportWhenAWriterQueues() throws Exception {
        for (int at : List.of(1, 2)) {
            var table = Mockito.spy(existingTable());
            List<ChangelogSwitchInfo> journal = new ArrayList<>();
            Env env = journalLeader(table, journal);
            Database db = env.getInternalCatalog().getDbNullable(1L);
            startCleanupJob(env, table);
            ChangelogPreparation.resume(env, table, (be, op) -> new TStatus(TStatusCode.OK));
            ChangelogSwitchInfo job = table.getChangelogSwitchIntent();
            var handler = new SchemaChangeHandler();
            var writer = new CompletableFuture<Void>();
            var reads = new AtomicLong();
            Mockito.doAnswer(call -> {
                Object through = call.callRealMethod();
                if (reads.incrementAndGet() == at) {
                    queueWriter(table, writer, () -> commitBase(table, 4, 41));
                }
                return through;
            }).when(table).getBaseOnlyThrough(Mockito.eq(job.getJobId()), Mockito.anyLong());

            String deferred = handler.getAlterJobInfosByDb(db).get(0).get(10).toString();
            writer.get(5, TimeUnit.SECONDS);
            Assertions.assertEquals(at, reads.get());
            Assertions.assertTrue(deferred.endsWith("Changelog partition sampling deferred"), deferred);
            Assertions.assertFalse(deferred.contains("partitions advanced"));
            String fresh = handler.getAlterJobInfosByDb(db).get(0).get(10).toString();
            Assertions.assertTrue(fresh.endsWith("1/2 partitions advanced, 1 awaiting visibility"), fresh);
            Assertions.assertEquals(at + 2, reads.get());
            Assertions.assertSame(job, table.getChangelogSwitchIntent());
            Assertions.assertEquals(2, journal.size());
        }
    }

    @Test
    void independentlyTracksVisibleAndPendingCommitsWithoutPublishing() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        ChangelogPreparation.begin(env, db, table, plan);
        ChangelogPreparation.resume(env, table, (be, op) -> new TStatus(TStatusCode.OK));
        ChangelogSwitchInfo job = table.getChangelogSwitchIntent();
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogStagedSchema.requestFor(job, 409));
        commitBase(table, 4, 44);
        table.getPartition(4).setVisibleVersionAndTime(42, 123457);
        AtomicLong attempts = new AtomicLong();
        ChangelogPreparation.resume(env, table, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CATCH_UP, op.getAction());
            Assertions.assertEquals(4, op.getCompanion().getPartitionId());
            Assertions.assertEquals(40, op.getCompanion().getVersion());
            Assertions.assertEquals(42, op.getCatchUpVersion());
            Assertions.assertEquals(job.getJobId(), op.getJobId());
            attempts.incrementAndGet();
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(2, attempts.get(), "one request per replica of the advanced partition");
        table.readLock();
        try {
            Map<Long, ChangelogPreparation.CatchUpTarget> targets = ChangelogPreparation.catchUpTargets(
                    table, table.getChangelogSwitchIntent());
            Assertions.assertEquals(40, targets.get(4L).start);
            Assertions.assertEquals(42, targets.get(4L).visible);
            Assertions.assertEquals(44, targets.get(4L).committed);
            Assertions.assertEquals(50, targets.get(5L).committed);
            Assertions.assertEquals("1/2 partitions advanced, 1 awaiting visibility",
                    ChangelogPreparation.describeTargets(table, table.getChangelogSwitchIntent()));
        } finally {
            table.readUnlock();
        }
        commitBase(table, 5, 51);
        table.getPartition(5).setVisibleVersionAndTime(51, 123458);
        table.getPartition(4).setVisibleVersionAndTime(44, 123459);
        String message = new SchemaChangeHandler().getAlterJobInfosByDb(db).get(0).get(10).toString();
        Assertions.assertTrue(message.contains("2/2 partitions advanced, 0 awaiting visibility"), message);
        Assertions.assertEquals(3, journal.size());
        Assertions.assertFalse(table.hasChangelog());
    }

    private void commitBase(OlapTable table, long id, long through) {
        Partition part = table.getPartition(id);
        for (long version = part.getNextVersion(); version <= through; version++) {
            table.recordBaseOnlyVersion(table.getBaseOnlyChangelogJob(), id, version);
        }
        part.setNextVersion(through + 1);
    }

    private ChangelogWritePlan.Probe pendingProbe(ChangelogSwitchInfo job, long txn, long partition) {
        var placement = job.getPlacement();
        var plan = new TStagedChangelogWrite().setWriteTxnId(txn).setDbId(job.getDbId())
                .setTableId(job.getTableId()).setSchemaVersion(job.getSchemaVersion()).setJobId(job.getJobId())
                .setSourcePeriodId(job.getSourcePeriodId()).setTargetPeriodId(job.getTargetPeriodId())
                .setSourceIndexId(placement.getSourceIndexId()).setCompanionIndexId(placement.getIndexId())
                .setMapping(placement.getMapping().toThrift());
        var targets = new HashMap<>(placement.getPairs());
        targets.values().removeIf(pair -> pair.getPartitionId() != partition);
        var probe = Mockito.mock(ChangelogWritePlan.Probe.class);
        Mockito.when(probe.toThrift()).thenReturn(plan);
        Mockito.when(probe.getTargets()).thenReturn(targets);
        return probe;
    }

    @Test
    void mixedCutYieldsOnlyRecoveryBeforeTheFirstPendingRead() throws Exception {
        exerciseMixedCut(false, false, false);
    }

    @Test
    void mixedCutDeferralsHaveAFiniteBudget() throws Exception {
        exerciseMixedCut(true, false, false);
    }

    @Test
    void mixedCutPreferenceDoesNotCrossLeaderTerms() throws Exception {
        exerciseMixedCut(true, true, false);
    }

    @Test
    void mixedCutCannotUseAnOldWriterSample() throws Exception {
        exerciseMixedCut(false, false, true);
    }

    private void exerciseMixedCut(boolean overlap, boolean newTerm, boolean lost) throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        var job = confirmPreparation(env, table, startCleanupJob(env, table));
        var manager = env.getGlobalTransactionMgr();
        var check = manager.inspectChangelogCommits(job);
        var sealed = pendingProbe(job, 73, 4);
        var state = ChangelogWritePlan.Status.BE_UNVERIFIED;
        Mockito.when(check.getPrecommitted()).thenReturn(Set.of(73L));
        Mockito.when(check.getPendingWrites()).thenReturn(Map.of(73L, state, 74L, ChangelogWritePlan.Status.COLLECTING));
        Mockito.when(check.getProbes()).thenReturn(Map.of(73L, sealed));
        Mockito.when(env.getEpoch()).thenReturn(3L);
        Mockito.when(env.getTSOService().tryChangelogLowerBound(env)).thenReturn(-1L);
        var recovery = new ChangelogPreparation.Recovery();
        var seen = new ArrayList<Long>();
        var observer = new ChangelogStagedSchema.PairSender() {
            @Override
            public TStatus send(long id, TChangelogPairRequest request) {
                return Assertions.fail("the clock cannot authorize a cut");
            }

            @Override
            public TChangelogInspectResult inspect(TChangelogInspectRequest request) {
                Assertions.assertTrue(request.isVerifyPendingLsns());
                Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                table.writeUnlock();
                seen.add(request.getBaseReplicaId());
                return sourceReply(request);
            }
        };
        for (int round = 0; round < (overlap ? 4 : 1); round++) {
            recovery.schedule(env, Runnable::run, observer);
            Assertions.assertEquals(0, seen.size());
            Assertions.assertSame(job, table.getChangelogSwitchIntent());
            Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            table.writeUnlock();
        }
        Mockito.verify(env.getTSOService(), Mockito.never()).tryChangelogLowerBound(env);
        if (newTerm) {
            Mockito.when(env.getEpoch()).thenReturn(4L);
            recovery.schedule(env, Runnable::run, observer);
            Assertions.assertTrue(seen.isEmpty());
        }
        if (!overlap || newTerm) {
            Mockito.when(check.getPendingWrites()).thenReturn(Map.of(73L, state));
        }
        if (lost) {
            Mockito.when(check.canFreeze(job, manager)).thenReturn(false);
            recovery.schedule(env, Runnable::run, observer);
            Assertions.assertTrue(seen.isEmpty());
            Mockito.verify(env.getTSOService(), Mockito.never()).tryChangelogLowerBound(env);
            Mockito.when(check.canFreeze(job, manager)).thenReturn(true);
        }
        recovery.schedule(env, Runnable::run, observer);
        Assertions.assertEquals(sealed.getTargets().size(), seen.size());
        Assertions.assertEquals(sealed.getTargets().keySet(), Set.copyOf(seen));
        Mockito.verify(env.getTSOService()).tryChangelogLowerBound(env);
        Assertions.assertTrue(job.isAwaitingCut());
        Assertions.assertEquals(2, journal.size());
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void firstPendingPairOverlapsBeforeTheClockSample() throws Exception {
        checkFirstPendingPair("ok");
    }

    @Test
    void firstPendingPairDrainsALostReadBeforeReturning() throws Exception {
        checkFirstPendingPair("lost");
    }

    @Test
    void firstPendingPairRejectsAChangedWriter() throws Exception {
        checkFirstPendingPair("changed");
    }

    @Test
    void firstPendingPairRejectsALostEcho() throws Exception {
        checkFirstPendingPair("echo");
    }

    @SuppressWarnings("unchecked")
    private void checkFirstPendingPair(String mode) throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        var job = confirmPreparation(env, table, startCleanupJob(env, table));
        var manager = env.getGlobalTransactionMgr();
        var sample = manager.inspectChangelogCommits(job);
        var probe = pendingProbe(job, 73, 4);
        Mockito.when(probe.getTargets()).thenReturn(new HashMap<>(job.getPlacement().getPairs()));
        Mockito.when(sample.getProbes()).thenReturn(Map.of(73L, probe));
        Mockito.when(sample.getPendingWrites()).thenReturn(Map.of(73L, ChangelogWritePlan.Status.BE_UNVERIFIED));
        Mockito.when(sample.getPrecommitted()).thenReturn(Set.of(73L));
        AtomicBoolean live = new AtomicBoolean(true);
        Mockito.when(sample.canFreeze(job, manager)).thenAnswer(call -> live.get());
        Mockito.when(env.getEpoch()).thenReturn(3L);
        var cluster = Mockito.mock(SystemInfoService.class);
        Mockito.when(env.getClusterInfo()).thenReturn(cluster);
        for (long id : List.of(9L, 10L)) {
            Backend node = cleanupBackend(id, id + 2);
            Mockito.when(cluster.getBackend(id)).thenReturn(node);
        }
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        var client = Mockito.mock(BackendService.Client.class);
        Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class))).thenReturn(client);
        var first = new CountDownLatch(2);
        var active = new AtomicLong();
        var overlap = new AtomicBoolean(true);
        var seen = java.util.concurrent.ConcurrentHashMap.<Long>newKeySet();
        Mockito.when(env.getTSOService().tryChangelogLowerBound(env)).thenAnswer(call -> {
            Assertions.assertEquals(0, active.get());
            Assertions.assertEquals(job.getPlacement().getPairs().keySet(), seen);
            return -1L;
        });
        Mockito.when(client.inspectChangelogWrite(Mockito.any())).thenAnswer(call -> {
            TChangelogInspectRequest wire = call.getArgument(0);
            Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
            var peer = new TNetworkAddress(cluster.getBackend(wire.getBackendId()).getHost(), 50233);
            var grant = ChangelogPreparation.lookupEvidence(peer, wire.getDispatch());
            Assertions.assertEquals(wire, grant.getInspection());
            Assertions.assertTrue(wire.isVerifyPendingLsns());
            Assertions.assertTrue(seen.add(wire.getBaseReplicaId()));
            var clean = wire.deepCopy();
            clean.unsetDispatch();
            active.incrementAndGet();
            try {
                if (wire.getBackendId() == 9) {
                    first.countDown();
                    if (!first.await(3, TimeUnit.SECONDS)) {
                        overlap.set(false);
                    }
                    if (wire.getPartitionId() == 4) {
                        if (mode.equals("lost")) {
                            throw new TException("lost preliminary LSN response");
                        }
                        if (mode.equals("changed")) {
                            live.set(false);
                        }
                        if (mode.equals("echo")) {
                            clean.unsetVerifyPendingLsns();
                        }
                    }
                }
                return sourceReply(clean);
            } finally {
                active.decrementAndGet();
            }
        });
        ChangelogPreparation.resume(env, table, ChangelogPreparation.client(env, pool));
        Assertions.assertTrue(overlap.get());
        Assertions.assertEquals(0, active.get());
        Assertions.assertEquals(0, first.getCount());
        boolean complete = mode.equals("ok");
        Assertions.assertEquals(complete ? job.getPlacement().getPairs().keySet() : Set.of(409L, 509L), seen);
        Mockito.verify(env.getTSOService(), Mockito.times(complete ? 1 : 0)).tryChangelogLowerBound(env);
        Assertions.assertSame(job, table.getChangelogSwitchIntent());
        Assertions.assertTrue(job.isAwaitingCut());
        Assertions.assertEquals(2, journal.size());
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    @SuppressWarnings("unchecked")
    void precommittedLsnsRequireEveryEchoBeforeClockAndCut() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Mockito.doCallRealMethod().when(env).recordChangelogCut(Mockito.any(), Mockito.any(), Mockito.any());
        var job = confirmPreparation(env, table, startCleanupJob(env, table));
        var manager = env.getGlobalTransactionMgr();
        var check = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        Mockito.when(manager.inspectChangelogCommits(Mockito.same(job))).thenReturn(check);
        var first = pendingProbe(job, 73, 4);
        var second = pendingProbe(job, 74, 5);
        var committed = pendingProbe(job, 75, 4);
        var status = ChangelogWritePlan.Status.BE_UNVERIFIED;
        Mockito.when(check.getPendingWrites()).thenReturn(Map.of(73L, status, 74L, status, 75L, status));
        Mockito.when(check.getPrecommitted()).thenReturn(Set.of(73L, 74L));
        Mockito.when(check.getProbes()).thenReturn(Map.of(73L, first, 74L, second, 75L, committed));
        Mockito.when(check.canFreeze(job, manager)).thenReturn(true);
        var cut = job.withFrozenCut(500L, job.getPartitionVersions());
        Assertions.assertFalse(env.recordChangelogCut(cut, check));
        Assertions.assertFalse(env.recordChangelogCut(cut, check, null));

        Mockito.when(env.getEpoch()).thenReturn(3L);
        var cluster = Mockito.mock(SystemInfoService.class);
        Mockito.when(env.getClusterInfo()).thenReturn(cluster);
        for (long id : List.of(9L, 10L)) {
            Backend node = cleanupBackend(id, id + 2);
            Mockito.when(cluster.getBackend(id)).thenReturn(node);
        }
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        var client = Mockito.mock(BackendService.Client.class);
        Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class))).thenReturn(client);
        var sender = ChangelogPreparation.client(env, pool);
        for (String mode : List.of("legacy", "changed", "incomplete", "lost", "writer", "early", "ok")) {
            Set<Long> seen = new HashSet<>();
            var invalidated = new CompletableFuture<Void>();
            Mockito.when(check.canFreeze(job, manager)).thenAnswer(call ->
                    !invalidated.isDone() && (!mode.equals("writer") || seen.size() < 4));
            Mockito.doAnswer(call -> {
                TChangelogInspectRequest wire = call.getArgument(0);
                Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
                Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                table.writeUnlock();
                Assertions.assertTrue(wire.isSetVerifyPendingLsns() && wire.isVerifyPendingLsns());
                Assertions.assertFalse(wire.isSetVisibleVersion() || wire.isSetCommitTso() || wire.isSetBaseOnly());
                Assertions.assertEquals(wire.getPartitionId() == 4 ? 73L : 74L, wire.getPlan().getWriteTxnId());
                Assertions.assertTrue(seen.add(wire.getBaseReplicaId()));
                if (mode.equals("early") && seen.size() == 1) {
                    CompletableFuture.runAsync(() -> {
                        Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                        try {
                            invalidated.complete(null);
                        } finally {
                            table.writeUnlock();
                        }
                    }).get(5, TimeUnit.SECONDS);
                }
                var node = cluster.getBackend(wire.getBackendId());
                var peer = new TNetworkAddress(node.getHost(), 50233);
                var grant = ChangelogPreparation.lookupEvidence(peer, wire.getDispatch());
                Assertions.assertEquals(wire, grant.getInspection());
                var observed = wire.deepCopy();
                observed.unsetDispatch();
                var result = sourceReply(observed);
                if (seen.size() == 4) {
                    if (mode.equals("legacy")) {
                        result.getObserved().unsetVerifyPendingLsns();
                    } else if (mode.equals("changed")) {
                        result.getObserved().setPathHash(1L);
                    } else if (mode.equals("incomplete")) {
                        result.setRowsetId("");
                    } else if (mode.equals("lost")) {
                        throw new TException("lost last response");
                    }
                }
                return result;
            }).when(client).inspectChangelogWrite(Mockito.any());
            ChangelogPreparation.resume(env, table, sender);
            if (mode.equals("early")) {
                Assertions.assertTrue(invalidated.isDone());
                Assertions.assertEquals(1, seen.size(), "discard the stale sample after the first response");
            } else {
                Assertions.assertEquals(job.getPlacement().getPairs().keySet(), seen, mode);
            }
            if (!mode.equals("ok")) {
                Mockito.verify(env.getTSOService(), Mockito.never()).tryChangelogLowerBound(env);
                Assertions.assertSame(job, table.getChangelogSwitchIntent());
                Assertions.assertFalse(table.hasPendingChangelogIntent());
                Assertions.assertEquals(2, journal.size());
            }
        }
        Mockito.verify(env.getTSOService()).tryChangelogLowerBound(env);
        Assertions.assertEquals(3, journal.size());
        Assertions.assertEquals(cut.getFrozenCut(), journal.get(2).getFrozenCut());
        Assertions.assertFalse(table.hasChangelog());
        Mockito.verify(client, Mockito.never()).deriveChangelogEvents(Mockito.any());
    }

    @Test
    void sealedStreamChangeBeforeLookupSuppressesTheGrant() throws Exception {
        verifySealedDispatch(true, false);
    }

    @Test
    void sealedStreamChangeAfterLookupDiscardsTheReply() throws Exception {
        verifySealedDispatch(false, true);
    }

    @Test
    void currentSealedStreamCanConfirmOnePendingRead() throws Exception {
        verifySealedDispatch(false, false);
    }

    @Test
    void sealedLookupSurvivesThreeUnrelatedBusyReads() throws Exception {
        verifySealedDispatch(false, false, false, 3, false, false);
    }

    @Test
    void sealedReplySurvivesThreeUnrelatedBusyReads() throws Exception {
        verifySealedDispatch(false, false, true, 3, false, false);
    }

    @Test
    void sealedLookupStopsWhenWriterChangesDuringBackoff() throws Exception {
        verifySealedDispatch(false, false, false, 2, true, false);
    }

    @Test
    void sealedReplyStopsWhenWriterChangesDuringBackoff() throws Exception {
        verifySealedDispatch(false, false, true, 2, true, false);
    }

    @Test
    void sealedLookupYieldsAfterThreeBackoffs() throws Exception {
        verifySealedDispatch(false, false, false, 5, false, false);
    }

    @Test
    void sealedLookupRechecksAfterLockAcquisition() throws Exception {
        verifySealedDispatch(false, false, false, 1, false, true);
    }

    private void verifySealedDispatch(boolean before, boolean after) throws Exception {
        verifySealedDispatch(before, after, false, 0, false, false);
    }

    @SuppressWarnings("unchecked")
    private void verifySealedDispatch(boolean before, boolean after, boolean atReply, int busy,
            boolean changeDuringBackoff, boolean changeOnLock) throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        Env env = journalLeader(table, new ArrayList<>());
        var prepared = confirmPreparation(env, table, startCleanupJob(env, table));
        var manager = env.getGlobalTransactionMgr();
        Assertions.assertTrue(env.recordChangelogCut(prepared.withFrozenCut(500L, prepared.getPartitionVersions()),
                manager.inspectChangelogCommits(prepared)));
        var job = table.getChangelogSwitchIntent();
        var probe = pendingProbe(job, 73, 4);
        var read = ChangelogInspection.request(job, 73L, probe.toThrift(), 409L, probe.getTargets().get(409L))
                .setVerifyPendingLsns(true);
        var check = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        var changed = new CompletableFuture<Void>();
        Mockito.when(check.canInspectSealed(job, manager)).thenAnswer(call -> !changed.isDone());
        Mockito.when(check.isPrecommitted(73L)).thenReturn(true);
        Mockito.when(check.getProbes()).thenReturn(Map.of(73L, probe));
        Mockito.when(env.getEpoch()).thenReturn(3L);
        var cluster = Mockito.mock(SystemInfoService.class);
        Mockito.when(env.getClusterInfo()).thenReturn(cluster);
        var node = cleanupBackend(read.getBackendId(), read.getBackendId() + 2);
        Mockito.when(cluster.getBackend(read.getBackendId())).thenReturn(node);
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        var client = Mockito.mock(BackendService.Client.class);
        Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class))).thenReturn(client);
        var sender = ChangelogPreparation.client(env, pool).bind(table, job);
        Assertions.assertThrows(TException.class, () -> sender.inspect(read));
        var foreign = read.deepCopy();
        foreign.getPlan().setWriteTxnId(74L);
        Assertions.assertThrows(TException.class, () -> sender.inspectSealed(foreign, check));
        Assertions.assertThrows(TException.class,
                () -> sender.inspectSealed(read.deepCopy().setVisibleVersion(41L).setBaseOnly(true), check));
        Mockito.verifyNoInteractions(pool);
        AtomicBoolean overlap = new AtomicBoolean();
        AtomicLong misses = new AtomicLong();
        Mockito.doAnswer(call -> {
            if (overlap.get() && misses.get() < busy) {
                try (PendingWrite writer = new PendingWrite()) {
                    writer.begin(table);
                    Assertions.assertFalse((boolean) call.callRealMethod());
                    if (misses.incrementAndGet() == busy && changeDuringBackoff) {
                        changed.complete(null);
                    }
                    return false;
                }
            }
            boolean acquired = (boolean) call.callRealMethod();
            if (acquired && overlap.get() && changeOnLock) {
                changed.complete(null);
            }
            return acquired;
        }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
        List<Boolean> granted = new ArrayList<>();
        Mockito.doAnswer(call -> {
            TChangelogInspectRequest wire = call.getArgument(0);
            var peer = new TNetworkAddress(node.getHost(), 50233);
            if (before) {
                changed.complete(null);
            }
            overlap.set(!atReply);
            var reply = ChangelogPreparation.lookupEvidence(peer, wire.getDispatch());
            overlap.set(false);
            granted.add(reply.isSetInspection());
            if (reply.isSetInspection()) {
                Assertions.assertEquals(wire, reply.getInspection());
            }
            if (after) {
                changed.complete(null);
            }
            if (reply.isSetInspection() || busy == 0) {
                Assertions.assertFalse(ChangelogPreparation.lookupEvidence(peer, wire.getDispatch()).isSetInspection());
            }
            overlap.set(atReply);
            return sourceReply(read.deepCopy());
        }).when(client).inspectChangelogWrite(Mockito.any());
        boolean accepted;
        try {
            accepted = ChangelogInspection.matches(read, sender.inspectSealed(read, check));
        } catch (TException deferred) {
            accepted = false;
        }
        boolean interrupted = changeDuringBackoff || changeOnLock || busy > 3;
        Assertions.assertEquals(!before && !after && !interrupted, accepted);
        Assertions.assertEquals(List.of(!before && (atReply || !interrupted)), granted);
        Assertions.assertEquals(Math.min(busy, 4), misses.get());
        Mockito.verify(client, Mockito.times(1)).inspectChangelogWrite(Mockito.any());
        Assertions.assertSame(job, table.getChangelogSwitchIntent());
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    @SuppressWarnings("unchecked")
    void pendingLsnCheckCannotAuthorizeVisibleReadsOrDerivation() throws Exception {
        OlapTable table = existingTable();
        Env env = journalLeader(table, new ArrayList<>());
        var job = confirmPreparation(env, table, startCleanupJob(env, table));
        var probe = pendingProbe(job, 73, 4);
        var read = ChangelogInspection.request(job, 73L, probe.toThrift(), 409L, probe.getTargets().get(409L));
        var pending = read.deepCopy().setVerifyPendingLsns(true);
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        var client = ChangelogPreparation.client(env, pool);
        var sender = client.bind(table, job);
        for (var invalid : List.of(read, read.deepCopy().setVerifyPendingLsns(false),
                pending.deepCopy().setVisibleVersion(41).setBaseOnly(true),
                pending.deepCopy().setCommitTso(500), pending.deepCopy().setBaseOnly(false))) {
            Assertions.assertThrows(TException.class, () -> sender.inspect(invalid));
        }
        var derive = new TChangelogDeriveRequest().setSource(sourceReply(pending));
        Assertions.assertThrows(TException.class, () -> sender.derive(derive));
        Assertions.assertTrue(env.recordChangelogCut(job.withFrozenCut(500L, job.getPartitionVersions()),
                env.getGlobalTransactionMgr().inspectChangelogCommits(job)));
        var frozen = client.bind(table, table.getChangelogSwitchIntent());
        Assertions.assertThrows(TException.class, () -> frozen.inspect(pending));
        Assertions.assertThrows(TException.class, () -> frozen.inspect(read.deepCopy().setVerifyPendingLsns(false)));
        Mockito.verifyNoInteractions(pool);
    }

    @Test
    void onlyCutDefersForPendingOrNewlyArrivedLegacyWriters() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        var ready = confirmPreparation(env, table, startCleanupJob(env, table));
        var manager = env.getGlobalTransactionMgr();
        var inspection = manager.inspectChangelogCommits(ready);
        Mockito.when(inspection.canFreeze(ready, manager)).thenReturn(false, true, false, true);
        var candidate = ready.withFrozenCut(500L, ready.getPartitionVersions());
        Assertions.assertThrows(DdlException.class, () -> env.recordChangelogSwitchIntent(candidate));
        ChangelogStagedSchema.PairSender forbidden = (be, op) -> Assertions.fail("premature replica dispatch");

        Assertions.assertNull(ChangelogPreparation.resume(env, table, forbidden));
        Mockito.verify(env.getTSOService(), Mockito.never()).tryChangelogLowerBound(env);
        Assertions.assertSame(ready, table.getChangelogSwitchIntent());
        Assertions.assertEquals(2, journal.size());
        // A second inspection succeeds, but the generation changes before enqueue.
        Assertions.assertNull(ChangelogPreparation.resume(env, table, forbidden));
        Assertions.assertFalse(table.hasPendingChangelogIntent());
        Assertions.assertSame(ready, table.getChangelogSwitchIntent());
        Assertions.assertEquals(2, journal.size());
        Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
        try {
            commitBase(table, 4, 41);
        } finally {
            table.writeUnlock();
        }
        ChangelogPreparation.resume(env, table, forbidden);
        Assertions.assertEquals(3, journal.size());
        Assertions.assertEquals(41L, journal.get(2).getFrozenCut().getCommitted().get(4L));
        Assertions.assertFalse(table.hasChangelog());
    }

    private TAutoIncrementRangeRequest stagedLsnRequest(long jobId) {
        return new TAutoIncrementRangeRequest().setDbId(1L).setTableId(2L).setStagedChangelogJobId(jobId)
                .setColumnId(Column.CHANGELOG_LSN_AUTO_INC_ID).setLength(3L);
    }

    @Test
    void stagedLsnPrefetchUsesOnlyTheDurablePlanDuringCutAwait() throws Exception {
        OlapTable table = existingTable();
        Env env = leader(table);
        var api = new FrontendServiceImpl(null);
        // journalLeader appends from EditLogItem.await(), after unlock and before confirmation.
        List<ChangelogSwitchInfo> journal = new ArrayList<>() {
            @Override
            public boolean add(ChangelogSwitchInfo entry) {
                Assertions.assertTrue(table.hasPendingChangelogIntent());
                Assertions.assertNull(table.getChangelogSwitchIntent());
                var request = stagedLsnRequest(entry.getJobId());
                var reply = api.getAutoIncrementRange(request);
                if (entry.hasValidFrozenCut()) {
                    Assertions.assertEquals(TStatusCode.OK, reply.getStatus().getStatusCode());
                    Assertions.assertEquals(entry.getJobId(), reply.getStagedChangelogJobId());
                    Assertions.assertEquals(1L, reply.getStart());
                    Assertions.assertEquals(3L, reply.getLength());
                    // A replayed copy of the durable PREPARED record has the same ID but a different identity.
                    Assertions.assertNull(Assertions.assertDoesNotThrow(() ->
                            table.reserveStagedChangelogLsns(env, get(1), 1)));
                    var wrong = api.getAutoIncrementRange(stagedLsnRequest(entry.getJobId() + 1));
                    Assertions.assertEquals(TStatusCode.ANALYSIS_ERROR, wrong.getStatus().getStatusCode());
                    Assertions.assertFalse(wrong.isSetStart());
                    Assertions.assertEquals(TStatusCode.ANALYSIS_ERROR, api.getAutoIncrementRange(
                            request.deepCopy().setLowerBound(1L)).getStatus().getStatusCode());
                    Assertions.assertFalse(table.hasChangelog());
                } else {
                    // Initial preparation, PREPARED awaiting durability, and cancellation.
                    Assertions.assertEquals(TStatusCode.ANALYSIS_ERROR, reply.getStatus().getStatusCode());
                    Assertions.assertFalse(reply.isSetStart());
                }
                return super.add(entry);
            }
        };
        journalLeader(table, journal, () -> { }, env);
        Mockito.when(env.getEditLog()).thenCallRealMethod();
        try (var current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            var ready = confirmPreparation(env, table, startCleanupJob(env, table));
            var frozen = ready.withFrozenCut(500, ready.getPartitionVersions());
            Assertions.assertTrue(env.recordChangelogCut(frozen, env.getGlobalTransactionMgr()
                    .inspectChangelogCommits(ready)));
            Assertions.assertNull(table.reserveStagedChangelogLsns(env, ready, 1));
            var request = stagedLsnRequest(ready.getJobId());
            Assertions.assertEquals(4L, api.getAutoIncrementRange(request).getStart());
            env.recordChangelogSwitchIntent(frozen.cancelled());
            Assertions.assertEquals(4, journal.size());
            Assertions.assertEquals(TStatusCode.ANALYSIS_ERROR, api.getAutoIncrementRange(request)
                    .getStatus().getStatusCode());
        }
    }

    @Test
    void firstActiveLsnRangeWithoutStagedPrefetch() throws Exception {
        verifyActiveLsnRange(1L, false);
    }

    @Test
    void firstActiveLsnRangePreservesReplayedReservation() throws Exception {
        verifyActiveLsnRange(500000L, false);
    }

    @Test
    void activeLsnRangeContinuesPrefetchedBatch() throws Exception {
        verifyActiveLsnRange(4L, true);
    }

    private void verifyActiveLsnRange(long first, boolean prefetch) throws Exception {
        QuietPass quiet = new QuietPass();
        var pass = quiet.observe();
        var env = quiet.env;
        var log = Mockito.mock(EditLog.class);
        Mockito.when(env.getEditLog()).thenReturn(log);
        var api = new FrontendServiceImpl(null);
        try (var current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            var staged = stagedLsnRequest(pass.job.getJobId());
            if (prefetch) {
                Assertions.assertEquals(1L, api.getAutoIncrementRange(staged).getStart());
            } else if (first > 1) {
                quiet.table.replayAutoIncrementRange(Column.CHANGELOG_LSN_AUTO_INC_ID, first);
            }
            Assertions.assertTrue(replayActivation(quiet.table, pass.activation));
            var active = staged.deepCopy();
            active.unsetStagedChangelogJobId();
            active.setLength(40640L);
            var range = api.getAutoIncrementRange(active);
            Assertions.assertEquals(TStatusCode.OK, range.getStatus().getStatusCode(), "first active LSN range");
            Assertions.assertEquals(first, range.getStart());
            Assertions.assertEquals(40640L, range.getLength());
            Assertions.assertFalse(range.isSetStagedChangelogJobId());
            Assertions.assertEquals(TStatusCode.ANALYSIS_ERROR, api.getAutoIncrementRange(staged)
                    .getStatus().getStatusCode());
            Assertions.assertTrue(replayActivation(quiet.table, pass.activation));
            Assertions.assertEquals(first + 40640L, api.getAutoIncrementRange(active).getStart());
            if (first < 500000L) {
                Mockito.verify(log, Mockito.never()).logUpdateAutoIncrementId(Mockito.any());
                // Activation retains the durable PREPARED interval. Crossing its end still
                // requires exactly one separate allocation record.
                active.setLength(500000L);
                Assertions.assertEquals(first + 81280L, api.getAutoIncrementRange(active).getStart());
            }
            Mockito.verify(log, Mockito.times(1)).logUpdateAutoIncrementId(Mockito.any());
        }
    }

    @Test
    void prefetchedInitialRangeStillChecksAuthorityWithoutAnotherLog() throws Exception {
        QuietPass quiet = new QuietPass();
        var pass = quiet.observe();
        var env = quiet.env;
        var log = Mockito.mock(EditLog.class);
        var epoch = new AtomicLong(8);
        Mockito.when(env.getEpoch()).thenAnswer(call -> epoch.get());
        // The generator attaches the log after checking the epoch, before returning the grant.
        Mockito.when(env.getEditLog()).thenAnswer(call -> {
            epoch.incrementAndGet();
            return log;
        }).thenReturn(log);
        var request = stagedLsnRequest(pass.job.getJobId());
        var api = new FrontendServiceImpl(null);
        try (var current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            var stale = api.getAutoIncrementRange(request);
            Assertions.assertEquals(TStatusCode.ANALYSIS_ERROR, stale.getStatus().getStatusCode());
            Assertions.assertFalse(stale.isSetStart());
            Assertions.assertEquals(4L, api.getAutoIncrementRange(request).getStart());
            Mockito.verify(log, Mockito.never()).logUpdateAutoIncrementId(Mockito.any());
        }
    }

    @Test
    void stagedLsnPrefetchRejectsLostAuthorityAndActivation() throws Exception {
        QuietPass quiet = new QuietPass();
        var pass = quiet.observe();
        var env = quiet.env;
        var log = Mockito.mock(EditLog.class);
        Mockito.when(env.getEditLog()).thenReturn(log);
        var epoch = new AtomicLong(7);
        Mockito.when(env.getEpoch()).thenAnswer(call -> epoch.get());
        Mockito.doAnswer(call -> {
            epoch.incrementAndGet();
            return null;
        }).when(log).logUpdateAutoIncrementId(Mockito.any());
        var request = stagedLsnRequest(pass.job.getJobId());
        var api = new FrontendServiceImpl(null);
        try (var current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.isMaster()).thenReturn(false, true);
            Assertions.assertEquals(TStatusCode.NOT_MASTER, api.getAutoIncrementRange(request)
                    .getStatus().getStatusCode());
            Mockito.when(env.isReady()).thenReturn(false, true);
            Assertions.assertEquals(TStatusCode.ANALYSIS_ERROR, api.getAutoIncrementRange(request)
                    .getStatus().getStatusCode());
            // Exhaust the durable interval before injecting loss of authority in the logging path.
            var initial = api.getAutoIncrementRange(request.deepCopy().setLength(499999L));
            Assertions.assertEquals(1L, initial.getStart());
            Assertions.assertEquals(499999L, initial.getLength());
            Mockito.verify(log, Mockito.never()).logUpdateAutoIncrementId(Mockito.any());
            var stale = api.getAutoIncrementRange(request);
            Assertions.assertEquals(TStatusCode.ANALYSIS_ERROR, stale.getStatus().getStatusCode());
            Assertions.assertFalse(stale.isSetStart());
            Mockito.verify(log).logUpdateAutoIncrementId(Mockito.any());
            Assertions.assertEquals(500003L, api.getAutoIncrementRange(request).getStart());
            Assertions.assertTrue(replayActivation(quiet.table, pass.activation));
            Assertions.assertEquals(TStatusCode.ANALYSIS_ERROR, api.getAutoIncrementRange(request)
                    .getStatus().getStatusCode());
        }
    }

    @Test
    void frozenCutValidationDoesNotHoldTheWriterLockOrRepeatAfterFlush() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo ready = confirmPreparation(env, table, startCleanupJob(env, table));
        var frozen = Mockito.spy(reload(ready.withFrozenCut(500, ready.getPartitionVersions())));
        AtomicLong comparisons = new AtomicLong();
        Mockito.doAnswer(call -> {
            comparisons.incrementAndGet();
            boolean acquired = CompletableFuture.supplyAsync(() -> {
                if (!table.tryWriteLock(0, TimeUnit.MILLISECONDS)) {
                    return false;
                }
                try {
                    commitBase(table, 4, 41);
                    return true;
                } finally {
                    table.writeUnlock();
                }
            }).get(5, TimeUnit.SECONDS);
            Assertions.assertTrue(acquired, "partition comparison excluded concurrent commits");
            return call.callRealMethod();
        }).when(frozen).follows(ready);
        Assertions.assertTrue(env.recordChangelogCut(frozen, env.getGlobalTransactionMgr()
                .inspectChangelogCommits(ready)));
        Assertions.assertEquals(1, comparisons.get());
        Assertions.assertSame(frozen, table.getChangelogSwitchIntent());
        Assertions.assertEquals(41, table.getPartition(4).getCommittedVersion());
        Assertions.assertEquals(41, table.getBaseOnlyThrough(frozen.getJobId(), 4));
        Assertions.assertEquals(3, journal.size());
        Assertions.assertTrue(journal.get(2).follows(journal.get(1)));
        Assertions.assertFalse(table.hasPendingChangelogIntent());
    }

    private ChangelogSwitchInfo confirmPreparation(Env env, OlapTable table, ChangelogSwitchInfo first)
            throws Exception {
        Set<Long> sent = new HashSet<>();
        ChangelogPreparation.resume(env, table, (be, request) -> {
            Assertions.assertEquals(TChangelogPairAction.PREPARE, request.getAction());
            Assertions.assertEquals(first.getJobId(), request.getJobId());
            Assertions.assertTrue(sent.add(request.getBaseReplicaId()));
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(first.getPlacement().getPairs().keySet(), sent);
        var ready = table.getChangelogSwitchIntent();
        Assertions.assertTrue(ready.isAwaitingCut());
        return ready;
    }

    @Test
    void barePreparedRecordDoesNotReplaceReplicaReceipts() throws Exception {
        rejectBarePreparation(false);
    }

    @Test
    void reloadedPreparationCannotCertifyANewPass() throws Exception {
        rejectBarePreparation(true);
    }

    private void rejectBarePreparation(boolean reloadRecord) throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        var first = startCleanupJob(env, table);
        var record = reloadRecord ? reload(first.prepared()) : first.prepared();
        var error = Assertions.assertThrows(DdlException.class, () -> env.recordChangelogSwitchIntent(record));
        Assertions.assertTrue(error.getMessage().contains("original replica receipts"));
        Assertions.assertSame(first, table.getChangelogSwitchIntent());
        Assertions.assertFalse(table.hasPendingChangelogIntent());
        Assertions.assertEquals(1, journal.size());
        confirmPreparation(env, table, first);
        Assertions.assertEquals(2, journal.size());
    }

    @Test
    void newVisitCanPrepareAfterStaleReceiptAndReplayCanInstallItsResult() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        var first = startCleanupJob(env, table);
        var staged = ChangelogStagedSchema.resumeDescriptor(table, first);
        var pass = staged.prepareAll(env, table, first, (be, op) -> new TStatus(TStatusCode.OK));
        long nextEpoch = env.getEpoch() + 1;
        Mockito.when(env.getEpoch()).thenReturn(nextEpoch);
        Assertions.assertFalse(env.recordChangelogReplicaResult(pass.receipts()));
        Assertions.assertSame(first, table.getChangelogSwitchIntent());
        Assertions.assertFalse(table.hasPendingChangelogIntent());
        confirmPreparation(env, table, first);
        Assertions.assertEquals(2, journal.size());

        OlapTable recovered = existingTable();
        var next = leader(recovered);
        for (var entry : journal) {
            next.replayChangelogSwitchIntent(reload(entry));
        }
        var restored = recovered.getChangelogSwitchIntent();
        Assertions.assertEquals(first.getJobId(), restored.getJobId());
        Assertions.assertTrue(restored.isAwaitingCut());
        Assertions.assertEquals(first.getPlacement(), restored.getPlacement());
        Assertions.assertFalse(recovered.hasChangelog());
    }

    @Test
    void cancelledPredecessorCannotAcceptAlreadyComparedPreparation() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo first = startCleanupJob(env, table);
        ChangelogSwitchInfo cancelled = first.cancelled();
        ChangelogSwitchInfo prepared = Mockito.spy(first.prepared());
        Mockito.doAnswer(call -> {
            boolean valid = (boolean) call.callRealMethod();
            Assertions.assertTrue(valid);
            env.replayChangelogSwitchIntent(cancelled);
            return true;
        }).when(prepared).follows(first);
        var staged = ChangelogStagedSchema.resumeDescriptor(table, first);
        var pass = staged.prepareAll(env, table, first, (be, op) -> new TStatus(TStatusCode.OK));
        var receipts = Mockito.spy(pass.receipts());
        Mockito.doReturn(prepared).when(receipts).next();
        Assertions.assertFalse(env.recordChangelogReplicaResult(receipts));
        Mockito.verify(prepared).follows(first);
        Assertions.assertSame(cancelled, table.getChangelogSwitchIntent());
        Assertions.assertEquals(1, journal.size());
        Assertions.assertFalse(table.hasPendingChangelogIntent());
    }

    @Test
    void commitsDuringJournalAcknowledgementAreNotLostOrUsedToDispatch() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>() {
            @Override
            public boolean add(ChangelogSwitchInfo info) {
                Assertions.assertTrue(table.hasPendingChangelogIntent());
                Assertions.assertNull(table.getChangelogSwitchIntent());
                Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
                table.writeLock();
                try {
                    Assertions.assertEquals(info.getJobId(), table.getBaseOnlyChangelogJob());
                    commitBase(table, 4, table.getPartition(4).getNextVersion());
                } finally {
                    table.writeUnlock();
                }
                return super.add(info);
            }
        };
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        ChangelogSwitchInfo job = ChangelogPreparation.begin(env, db, table, plan);
        ChangelogPreparation.resume(env, table, (be, op) -> new TStatus(TStatusCode.OK));
        Assertions.assertEquals(2, journal.size());
        Assertions.assertEquals(42, table.getBaseOnlyThrough(job.getJobId(), 4));
        Assertions.assertEquals(42, table.getPartition(4).getCommittedVersion());
        Assertions.assertEquals(40, table.getPartition(4).getVisibleVersion());
        ChangelogPreparation.resume(env, table, (be, op) -> Assertions.fail("invisible commit sent"));
        Assertions.assertEquals(3, journal.size());
        Assertions.assertEquals(Map.of(4L, 42L, 5L, 50L), journal.get(2).getFrozenCut().getCommitted());
        Assertions.assertEquals(43, table.getBaseOnlyThrough(job.getJobId(), 4));
        Assertions.assertEquals(43, table.getPartition(4).getCommittedVersion());
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void unmarkedFirstCommitAndRestoreCannotBecomePreIntentHistory() throws Exception {
        OlapTable table = existingTable();
        Env env = journalLeader(table, new ArrayList<>());
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        ChangelogSwitchInfo job = ChangelogPreparation.begin(env, db, table, plan);
        table.recordBaseOnlyVersion(0, 4, 41);
        table.getPartition(4).setNextVersion(42);
        commitBase(table, 4, 42);
        Assertions.assertEquals(40, table.getBaseOnlyThrough(job.getJobId(), 4));
        Assertions.assertEquals(50, table.getBaseOnlyThrough(job.getJobId(), 5));
        table.setState(OlapTable.OlapTableState.RESTORE);
        table.setState(OlapTable.OlapTableState.NORMAL);
        Assertions.assertEquals(-1, table.getBaseOnlyThrough(job.getJobId(), 5));
        Assertions.assertEquals(42, table.getPartition(4).getCommittedVersion());
    }

    @Test
    void missingCommitOrDifferentJobCannotBeFilledAsEmptyHistory() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        ChangelogPreparation.begin(env, db, table, plan);
        ChangelogPreparation.resume(env, table, (be, op) -> new TStatus(TStatusCode.OK));
        long job = table.getBaseOnlyChangelogJob();
        commitBase(table, 4, 41);
        table.recordBaseOnlyVersion(job, 4, 41);
        table.recordBaseOnlyVersion(job + 1, 4, 42);
        table.recordBaseOnlyVersion(job, 4, 43);
        table.getPartition(4).setNextVersion(44);
        table.getPartition(4).setVisibleVersionAndTime(43, 123457);
        Assertions.assertEquals(41, table.getBaseOnlyThrough(job, 4));
        Assertions.assertEquals(-1, table.getBaseOnlyThrough(job + 1, 4));
        AtomicLong cancels = new AtomicLong();
        AnalysisException failure = Assertions.assertThrows(AnalysisException.class, () ->
                ChangelogPreparation.resume(env, table, (be, op) -> {
                    Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
                    cancels.incrementAndGet();
                    return new TStatus(TStatusCode.OK);
                }));
        Assertions.assertTrue(failure.getMessage().contains("Unproven base-only history"));
        Assertions.assertEquals(4, cancels.get());
        Assertions.assertEquals(43, table.getPartition(4).getVisibleVersion());
        Assertions.assertEquals(-1, table.getBaseOnlyThrough(job, 4));
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void checkpointPreservesPreIntentCommitsAndDoesNotInferMissingProof() throws Exception {
        OlapTable table = existingTable();
        Env env = journalLeader(table, new ArrayList<>());
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        table.getPartition(4).setNextVersion(43);
        ChangelogPreparation.begin(env, db, table, plan);
        commitBase(table, 4, 43);
        ChangelogPreparation.resume(env, table, (be, op) -> new TStatus(TStatusCode.OK));
        long job = table.getBaseOnlyChangelogJob();
        Assertions.assertEquals(43, table.getBaseOnlyThrough(job, 4));
        Assertions.assertEquals(40, table.getPartition(4).getVisibleVersion());
        JsonObject image = GsonUtils.GSON.toJsonTree(table).getAsJsonObject();
        OlapTable restored = GsonUtils.GSON.fromJson(image.deepCopy(), OlapTable.class);
        Assertions.assertEquals(43, restored.getBaseOnlyThrough(job, 4));
        Assertions.assertEquals(50, restored.getBaseOnlyThrough(job, 5));
        image.remove("changelogBaseOnlyThrough");
        OlapTable old = GsonUtils.GSON.fromJson(image, OlapTable.class);
        Assertions.assertEquals(-1, old.getBaseOnlyThrough(job, 4));
        Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogPreparation.catchUpTargets(old, old.getChangelogSwitchIntent()));
    }

    @Test
    void initialPlacementLetsWritesAdvanceBetweenPartitions() throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        AtomicLong scans = new AtomicLong();
        Mockito.doAnswer(call -> {
            if (scans.incrementAndGet() == 2) {
                CompletableFuture.runAsync(() -> {
                    table.writeLock();
                    try {
                        commitBase(table, 4, 41);
                        table.getPartition(4).setVisibleVersionAndTime(41, 123459);
                    } finally {
                        table.writeUnlock();
                    }
                }).orTimeout(5, TimeUnit.SECONDS).join();
            }
            return call.callRealMethod();
        }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
        ChangelogSwitchInfo job = ChangelogPreparation.begin(env, db, table, plan);
        Assertions.assertEquals(41, table.getPartition(4).getCommittedVersion());
        Assertions.assertEquals(40L, job.getPartitionVersions().get(4L));
        Assertions.assertEquals(41, table.getBaseOnlyThrough(job.getJobId(), 4));
        Assertions.assertEquals(4, job.getPlacement().getPairs().size());
        Assertions.assertEquals(1, journal.size());
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void initialReservationYieldsBeforeCountingAnotherPartition() throws Exception {
        verifyReservationHandoff(1);
    }

    @Test
    void reservationRecheckYieldsWithoutAllocatingAnotherRange() throws Exception {
        verifyReservationHandoff(3);
    }

    private void verifyReservationHandoff(long interruptAt) throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        var placement = Mockito.spy(table.getPartitionInfo());
        Mockito.doReturn(placement).when(table).getPartitionInfo();
        var writer = new CompletableFuture<Void>();
        var scanned = new AtomicLong();
        Mockito.doAnswer(call -> {
            long current = scanned.incrementAndGet();
            if (current == interruptAt) {
                queueWriter(table, writer, () -> commitBase(table, 4, 41));
            } else if (current == interruptAt + 1) {
                Assertions.assertEquals(41, table.getPartition(4).getCommittedVersion(),
                        "reservation kept scanning past a queued writer");
            }
            return call.callRealMethod();
        }).when(placement).getReplicaAllocation(Mockito.anyLong());
        ChangelogSwitchInfo job = ChangelogPreparation.begin(env, db, table, plan);
        writer.get(5, TimeUnit.SECONDS);
        Assertions.assertEquals(41, table.getPartition(4).getCommittedVersion());
        Assertions.assertEquals(4, job.getPlacement().getPairs().size());
        Assertions.assertEquals(1, journal.size());
        Assertions.assertEquals(job.getJobId(), journal.get(0).getJobId());
        Assertions.assertEquals(job.getPartitionVersions(), journal.get(0).getPartitionVersions());
        Assertions.assertEquals(job.getPlacement(), journal.get(0).getPlacement());
        Assertions.assertSame(job, table.getChangelogSwitchIntent());
        Mockito.verify(env).getIdGeneratorBuffer(8L);
    }

    @Test
    void initialIndexGenerationAllowsAWriterBeforeBindingColumns() throws Exception {
        checkIndexGenerationHandoff(false);
    }

    @Test
    void competingSchemaChangeDuringIndexGenerationPreventsReservation() throws Exception {
        checkIndexGenerationHandoff(true);
    }

    private void checkIndexGenerationHandoff(boolean competingDdl) throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        AtomicLong generated = new AtomicLong();
        try (var columns = Mockito.mockStatic(Column.class, Mockito.CALLS_REAL_METHODS)) {
            columns.when(() -> Column.generateChangelogKeyColumn(Mockito.any(Column.class))).thenAnswer(call -> {
                if (generated.incrementAndGet() == 1) {
                    boolean acquired = CompletableFuture.supplyAsync(() -> {
                        if (!table.tryWriteLock(0, TimeUnit.MILLISECONDS)) {
                            return false;
                        }
                        try {
                            if (competingDdl) {
                                table.setState(OlapTable.OlapTableState.SCHEMA_CHANGE);
                            } else {
                                commitBase(table, 4, 41);
                            }
                            return true;
                        } finally {
                            table.writeUnlock();
                        }
                    }).get(5, TimeUnit.SECONDS);
                    Assertions.assertTrue(acquired, "index generation held the table lock");
                }
                return call.callRealMethod();
            });
            if (competingDdl) {
                Assertions.assertThrows(AnalysisException.class, () -> startCleanupJob(env, table));
                Assertions.assertTrue(journal.isEmpty());
                Assertions.assertNull(table.getChangelogSwitchIntent());
            } else {
                ChangelogSwitchInfo job = startCleanupJob(env, table);
                Assertions.assertEquals(41, table.getPartition(4).getCommittedVersion());
                Assertions.assertEquals(40, job.getPartitionVersions().get(4L));
                Assertions.assertEquals(1, journal.size());
                Assertions.assertEquals(job.getPlacement(), journal.get(0).getPlacement());
            }
        }
        Assertions.assertEquals(1, generated.get());
        Assertions.assertFalse(table.hasPendingChangelogIntent());
    }

    @Test
    void sameSchemaReplacementCannotReuseStagedSource() throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        new QuietPass(table);
        var job = table.getChangelogSwitchIntent();
        var staged = ChangelogStagedSchema.restoreDescriptor(table, job);
        staged.verifyTableSource(table, job);
        // Preserve schema hash, versions and placement while changing only the catalog identity.
        Mockito.doReturn(78L).when(table).getBaseIndexId();
        Assertions.assertThrows(AnalysisException.class, () -> staged.verifyTableSource(table, job),
                "replacement accepted by live descriptor");
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogStagedSchema.restoreDescriptor(table, job),
                "replacement accepted after descriptor reload");
    }

    @Test
    void rollingScanComparesFrozenVersionsOutsideTableLocks() throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        new QuietPass(table);
        var job = Mockito.spy(table.getChangelogSwitchIntent());
        var staged = ChangelogStagedSchema.restoreDescriptor(table, job);
        Mockito.doReturn(job).when(table).getChangelogSwitchIntent();
        var reads = new AtomicLong();
        Map<Long, Long> versions = new HashMap<>(job.getPartitionVersions()) {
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
                    Assertions.assertTrue(acquired, "frozen version comparison blocked a writer");
                }
                return super.get(key);
            }
        };
        Mockito.doReturn(versions).when(job).getPartitionVersions();
        Assertions.assertTrue(staged.checkRollingPlacement(table, job));
        Assertions.assertEquals(versions.size(), reads.get());
        versions.put(4L, 39L);
        Assertions.assertThrows(AnalysisException.class, () -> staged.checkRollingPlacement(table, job));
    }

    @Test
    void finalVersionCheckYieldsBeforeTheNextPartition() throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        new QuietPass(table);
        var job = Mockito.spy(table.getChangelogSwitchIntent());
        var staged = ChangelogStagedSchema.restoreDescriptor(table, job);
        Mockito.doReturn(job).when(table).getChangelogSwitchIntent();
        var reads = new AtomicLong();
        var writer = new CompletableFuture<Void>();
        Map<Long, Long> versions = new HashMap<>(job.getPartitionVersions()) {
            @Override
            public Long get(Object key) {
                if (reads.incrementAndGet() == 1) {
                    queueWriter(table, writer, () -> commitBase(table, 4, 41));
                }
                return super.get(key);
            }
        };
        Mockito.doReturn(versions).when(job).getPartitionVersions();
        table.writeLock();
        try {
            Assertions.assertFalse(staged.matchesActivationPlacement(table, job,
                    new HashMap<>(job.getPlacement().getPairs())));
        } finally {
            table.writeUnlock();
        }
        writer.get(5, TimeUnit.SECONDS);
        Assertions.assertEquals(1, reads.get(), "activation checked another version while a writer waited");
        Assertions.assertEquals(41, table.getPartition(4).getCommittedVersion());
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void resumeBuildsTheFrozenIndexOutsideTheWriterLock() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        var generated = new AtomicLong();
        try (var columns = Mockito.mockStatic(Column.class, Mockito.CALLS_REAL_METHODS)) {
            columns.when(() -> Column.generateChangelogKeyColumn(Mockito.any(Column.class))).thenAnswer(call -> {
                if (generated.incrementAndGet() == 1) {
                    boolean acquired = CompletableFuture.supplyAsync(() -> {
                        if (!table.tryWriteLock(0, TimeUnit.MILLISECONDS)) {
                            return false;
                        }
                        try {
                            commitBase(table, 4, 41);
                            return true;
                        } finally {
                            table.writeUnlock();
                        }
                    }).get(5, TimeUnit.SECONDS);
                    Assertions.assertTrue(acquired, "resume generated the index under the table lock");
                }
                return call.callRealMethod();
            });
            ChangelogPreparation.resume(env, table, (be, op) -> new TStatus(TStatusCode.OK));
        }
        Assertions.assertTrue(generated.get() > 0);
        Assertions.assertEquals(41, table.getPartition(4).getCommittedVersion());
        Assertions.assertEquals(40, job.getPartitionVersions().get(4L));
        Assertions.assertEquals(2, journal.size());
        Assertions.assertEquals(job.getPlacement(), journal.get(1).getPlacement());
        Assertions.assertEquals(ChangelogSwitchInfo.State.PREPARED, table.getChangelogSwitchIntent().getState());
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void liveResumeStopsCopyingWhenAWriterQueuesButReplayStillCompletes() throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        Partition first = Mockito.spy(table.getPartition(4));
        Partition next = Mockito.spy(table.getPartition(5));
        table.addPartition(first);
        table.addPartition(next);
        Mockito.doReturn(List.of(first, next)).when(table).getPartitions();
        var writer = new CompletableFuture<Void>();
        var reads = new AtomicLong();
        Mockito.doAnswer(call -> {
            if (reads.incrementAndGet() == 1) {
                queueWriter(table, writer, () -> commitBase(table, 4, 41));
            }
            return call.callRealMethod();
        }).when(first).getVisibleVersion();
        Mockito.doAnswer(call -> {
            Assertions.assertEquals(41, first.getCommittedVersion(),
                    "resume continued the frozen scan while a writer waited");
            return call.callRealMethod();
        }).when(next).getState();
        ChangelogPreparation.resume(env, table, (be, op) -> Assertions.fail("deferred scan sent a request"));
        writer.get(5, TimeUnit.SECONDS);
        Assertions.assertSame(job, table.getChangelogSwitchIntent());
        Assertions.assertEquals(1, journal.size());
        Mockito.doReturn(true).when(table).hasChangelogLockWaiters();
        Assertions.assertNotNull(ChangelogStagedSchema.restoreDescriptor(table, job));
        Mockito.doCallRealMethod().when(table).hasChangelogLockWaiters();
        ChangelogPreparation.resume(env, table, (be, op) -> new TStatus(TStatusCode.OK));
        Assertions.assertEquals(job.getPlacement(), journal.get(1).getPlacement());
        Assertions.assertEquals(41, first.getCommittedVersion());
    }

    @Test
    void initialVersionCaptureYieldsBeforeReadingAnotherPartition() throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        Partition first = Mockito.spy(table.getPartition(4));
        Partition next = Mockito.spy(table.getPartition(5));
        table.addPartition(first);
        table.addPartition(next);
        Mockito.doReturn(List.of(first, next)).when(table).getPartitions();
        var writer = new CompletableFuture<Void>();
        var reads = new AtomicLong();
        Mockito.doAnswer(call -> {
            if (reads.incrementAndGet() == 1) {
                queueWriter(table, writer, () -> commitBase(table, 4, 41));
            }
            return call.callRealMethod();
        }).when(first).getVisibleVersion();
        Mockito.doAnswer(call -> {
            Assertions.assertEquals(41, first.getCommittedVersion(),
                    "version capture held the read lock across partitions");
            return call.callRealMethod();
        }).when(next).getState();
        ChangelogSwitchInfo job = ChangelogPreparation.begin(env, db, table, plan);
        writer.get(5, TimeUnit.SECONDS);
        Assertions.assertEquals(41, first.getCommittedVersion());
        Assertions.assertEquals(Map.of(4L, 40L, 5L, 50L), job.getPartitionVersions());
        Assertions.assertEquals(1, journal.size());
        Assertions.assertEquals(job.getPlacement(), journal.get(0).getPlacement());
        Assertions.assertEquals(4, job.getPlacement().getPairs().size());
        Mockito.doReturn(true).when(table).hasChangelogLockWaiters();
        ChangelogStagedSchema replay = ChangelogStagedSchema.restoreDescriptor(table, journal.get(0));
        Assertions.assertEquals(job.getPartitionVersions(), replay.getPartitionVersions());
        Mockito.verify(env).getIdGeneratorBuffer(8L);
    }

    @Test
    void initialCountHandlesBurstBeforeReservation() throws Exception {
        verifyReservationHandoff(false, false);
    }

    @Test
    void initialCountHandlesBurstWithReservedIds() throws Exception {
        verifyReservationHandoff(true, false);
    }

    @Test
    void initialCountRejectsLeaderChangeDuringHandoff() throws Exception {
        verifyReservationHandoff(false, true);
    }

    private void verifyReservationHandoff(boolean afterAllocation, boolean changeLeader) throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        MetaIdGenerator generator = new MetaIdGenerator(1000);
        AtomicLong allocated = new AtomicLong();
        AtomicLong handoffs = new AtomicLong();
        AtomicLong epoch = new AtomicLong(7L);
        Mockito.when(env.getEpoch()).thenAnswer(call -> epoch.get());
        Mockito.doAnswer(call -> {
            allocated.incrementAndGet();
            return generator.getIdGeneratorBuffer(call.getArgument(0));
        }).when(env).getIdGeneratorBuffer(Mockito.anyLong());
        Mockito.doAnswer(call -> {
            if ((allocated.get() > 0) != afterAllocation || handoffs.get() >= 4) {
                return call.callRealMethod();
            }
            handoffs.incrementAndGet();
            if (changeLeader) {
                epoch.incrementAndGet();
            }
            return true;
        }).when(table).hasChangelogLockWaiters();
        if (changeLeader) {
            DdlException stale = Assertions.assertThrows(DdlException.class,
                    () -> ChangelogPreparation.begin(env, db, table, plan));
            Assertions.assertTrue(stale.getMessage().contains("leader"));
            Assertions.assertEquals(1, handoffs.get());
            Assertions.assertEquals(0, allocated.get());
            Assertions.assertTrue(journal.isEmpty());
            Assertions.assertFalse(table.hasPendingChangelogIntent());
            return;
        }
        ChangelogSwitchInfo job = ChangelogPreparation.begin(env, db, table, plan);
        Assertions.assertEquals(4, handoffs.get());
        Assertions.assertEquals(1, allocated.get());
        Mockito.verify(env).getIdGeneratorBuffer(8L);
        Assertions.assertEquals(1, journal.size());
        Assertions.assertEquals(job.getPlacement(), journal.get(0).getPlacement());
        Assertions.assertEquals(4, job.getPlacement().getPairs().size());
    }

    @Test
    void initialSubmissionDoesNotSpendReservationsAgainstAnActiveWriter() throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch locked = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<Thread> owner = new AtomicReference<>();
        AtomicLong probes = new AtomicLong();
        AtomicLong samples = new AtomicLong();
        // The real owner releases on the fourth observation, independent of scheduler latency.
        Runnable observe = () -> {
            if (samples.incrementAndGet() == 4) {
                release.countDown();
                awaitWriter(done);
            }
        };
        Mockito.doAnswer(call -> {
            if (probes.incrementAndGet() == 1) {
                start.countDown();
                awaitWriter(locked);
            }
            observe.run();
            return call.callRealMethod();
        }).when(table).tryWriteLock(0, TimeUnit.MILLISECONDS);
        Mockito.doAnswer(call -> {
            if (locked.getCount() == 0 && done.getCount() != 0 && Thread.currentThread() != owner.get()) {
                observe.run();
            }
            return call.callRealMethod();
        }).when(table).isWriteLocked();
        var writer = CompletableFuture.runAsync(() -> {
            awaitWriter(start);
            owner.set(Thread.currentThread());
            table.writeLock();
            try {
                locked.countDown();
                awaitWriter(release);
            } finally {
                table.writeUnlock();
                done.countDown();
            }
        });
        try {
            ChangelogSwitchInfo intent = startCleanupJob(env, table);
            Assertions.assertSame(intent, table.getChangelogSwitchIntent());
            Assertions.assertEquals(1, journal.size());
            Assertions.assertEquals(intent.getJobId(), journal.get(0).getJobId());
            Assertions.assertFalse(table.hasPendingChangelogIntent());
            Mockito.verify(env).getIdGeneratorBuffer(8L);
            Assertions.assertEquals(2L, probes.get(), "repeated reservation while the writer still owns the lock");
        } finally {
            start.countDown();
            release.countDown();
            writer.get(15, TimeUnit.SECONDS);
        }
    }

    private static void awaitWriter(CountDownLatch latch) {
        try {
            Assertions.assertTrue(latch.await(15, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    @Test
    void initialSubmissionSurvivesWriterAtReservation() throws Exception {
        verifyInitialSubmission(1, false);
    }

    @Test
    void initialSubmissionSurvivesSeveralHandoffs() throws Exception {
        verifyInitialSubmission(4, false);
    }

    @Test
    void initialSubmissionRejectsLeaderChange() throws Exception {
        verifyInitialSubmission(1, true);
    }

    @Test
    void initialSubmissionGivesUpBeforeEnqueue() throws Exception {
        verifyInitialSubmission(10, false);
    }

    private void verifyInitialSubmission(int blocked, boolean changeLeader) throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        AtomicLong attempts = new AtomicLong();
        AtomicLong term = new AtomicLong(7L);
        Mockito.when(env.getEpoch()).thenAnswer(call -> term.get());
        Mockito.doAnswer(call -> {
            Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
            Assertions.assertFalse(table.hasPendingChangelogIntent());
            if (attempts.incrementAndGet() > blocked) {
                return call.callRealMethod();
            }
            if (changeLeader) {
                term.incrementAndGet();
            }
            return false;
        }).when(table).tryWriteLock(0, TimeUnit.MILLISECONDS);
        if (changeLeader || blocked > 8) {
            DdlException ex = Assertions.assertThrows(DdlException.class,
                    () -> ChangelogPreparation.begin(env, db, table, plan));
            Assertions.assertTrue(ex.getMessage().contains(changeLeader ? "leadership" : "busy"));
            Assertions.assertEquals(changeLeader ? 1 : 9, attempts.get());
            Assertions.assertTrue(journal.isEmpty());
            Assertions.assertNull(table.getChangelogSwitchIntent());
        } else {
            ChangelogSwitchInfo intent = ChangelogPreparation.begin(env, db, table, plan);
            Assertions.assertEquals(blocked + 1, attempts.get());
            Assertions.assertEquals(1, journal.size());
            Assertions.assertEquals(intent.getJobId(), journal.get(0).getJobId());
            Assertions.assertSame(intent, table.getChangelogSwitchIntent());
        }
        Assertions.assertFalse(table.hasPendingChangelogIntent());
        Mockito.verify(env).getIdGeneratorBuffer(8L);
    }

    @Test
    void sustainedReservationContentionStopsOnlyTheAlter() throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        Mockito.doReturn(true).when(table).hasChangelogLockWaiters();
        DdlException busy = Assertions.assertThrows(DdlException.class,
                () -> ChangelogPreparation.begin(env, db, table, plan));
        Assertions.assertTrue(busy.getMessage().contains("yielded"));
        Mockito.verify(env, Mockito.never()).getIdGeneratorBuffer(Mockito.anyLong());
        Assertions.assertTrue(journal.isEmpty());
        Assertions.assertFalse(table.hasPendingChangelogIntent());
        Mockito.doCallRealMethod().when(table).hasChangelogLockWaiters();
        Assertions.assertNotNull(ChangelogPreparation.begin(env, db, table, plan));
        Mockito.verify(env).getIdGeneratorBuffer(8L);
        Assertions.assertEquals(1, journal.size());
    }

    @Test
    void initialPlacementRechecksAfterOneWriterOwnsMultipleProbes() throws Exception {
        placementDuringFlush(false, false, false);
    }

    @Test
    void placementStillRequiresTheLockAfterAnInaccurateHint() throws Exception {
        placementDuringFlush(true, false, false);
    }

    @Test
    void placementCannotSurviveTermChangeDuringAWriterFlush() throws Exception {
        placementDuringFlush(false, true, false);
    }

    @Test
    void placementNeverQueuesBehindAPersistentWriter() throws Exception {
        placementDuringFlush(false, false, true);
    }

    private void placementDuringFlush(boolean staleHint, boolean stepDown, boolean persistent) throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        var epoch = new AtomicLong(7);
        Mockito.when(env.getEpoch()).thenAnswer(call -> epoch.get());
        var misses = new AtomicLong();
        var hints = new AtomicLong();
        var armed = new AtomicBoolean();
        try (PendingWrite writer = new PendingWrite()) {
            Mockito.doAnswer(call -> {
                if (armed.compareAndSet(false, true)) {
                    writer.begin(table);
                }
                boolean acquired = (boolean) call.callRealMethod();
                if (!acquired) {
                    misses.incrementAndGet();
                }
                return acquired;
            }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
            Mockito.doAnswer(call -> {
                if (!armed.get()) {
                    return call.callRealMethod();
                }
                long observation = hints.incrementAndGet();
                if (staleHint && observation == 2) {
                    return false;
                }
                if (!persistent && observation == 10) {
                    writer.close();
                    if (stepDown) {
                        epoch.incrementAndGet();
                    }
                }
                return call.callRealMethod();
            }).when(table).isWriteLocked();
            if (persistent || stepDown) {
                if (persistent) {
                    Assertions.assertThrows(AnalysisException.class,
                            () -> ChangelogPreparation.begin(env, db, table, plan));
                } else {
                    Assertions.assertThrows(DdlException.class,
                            () -> ChangelogPreparation.begin(env, db, table, plan));
                }
                Assertions.assertTrue(journal.isEmpty());
                Assertions.assertNull(table.getChangelogSwitchIntent());
                Assertions.assertFalse(table.hasPendingChangelogIntent());
            } else {
                var result = Assertions.assertDoesNotThrow(() -> ChangelogPreparation.begin(env, db, table, plan));
                Assertions.assertEquals(4, result.getPlacement().getPairs().size());
                Assertions.assertEquals(1, journal.size());
                Assertions.assertSame(result, table.getChangelogSwitchIntent());
                Assertions.assertEquals(result.getPlacement(), journal.get(0).getPlacement());
            }
            Assertions.assertTrue(hints.get() >= 10);
            Assertions.assertEquals(staleHint ? 2 : 1, misses.get());
        }
        Mockito.verify(env).getIdGeneratorBuffer(8L);
    }

    @Test
    void initialPlacementKeepsCompletePartitionsAcrossBusyBoundary() throws Exception {
        checkBusyPlacementBoundary(1, false);
    }

    @Test
    void exhaustedPlacementBudgetNeverPublishesAPrefix() throws Exception {
        checkBusyPlacementBoundary(9, false);
    }

    @Test
    void changedEpochCannotPublishAResumedPlacement() throws Exception {
        checkBusyPlacementBoundary(1, true);
    }

    private void checkBusyPlacementBoundary(int busy, boolean changeLeader) throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        AtomicLong templates = new AtomicLong();
        AtomicLong misses = new AtomicLong();
        AtomicLong epoch = new AtomicLong(7L);
        Mockito.when(env.getEpoch()).thenAnswer(call -> epoch.get());
        Mockito.doAnswer(call -> {
            templates.incrementAndGet();
            return call.callRealMethod();
        }).when(table).getInvertedIndexFileStorageFormatForPartition(Mockito.anyLong());
        Mockito.doAnswer(call -> {
            if (templates.get() != 1 || misses.get() >= busy) {
                return call.callRealMethod();
            }
            Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            try {
                commitBase(table, 4, 40 + misses.incrementAndGet());
                if (changeLeader) {
                    epoch.incrementAndGet();
                }
            } finally {
                table.writeUnlock();
            }
            return false;
        }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
        if (changeLeader || busy > 8) {
            if (changeLeader) {
                Assertions.assertThrows(DdlException.class, () -> ChangelogPreparation.begin(env, db, table, plan));
            } else {
                Assertions.assertThrows(AnalysisException.class,
                        () -> ChangelogPreparation.begin(env, db, table, plan));
            }
            Assertions.assertEquals(1, templates.get());
            Assertions.assertTrue(journal.isEmpty());
            Assertions.assertNull(table.getChangelogSwitchIntent());
            Assertions.assertFalse(table.hasPendingChangelogIntent());
        } else {
            ChangelogSwitchInfo result = ChangelogPreparation.begin(env, db, table, plan);
            Assertions.assertEquals(2, templates.get());
            Assertions.assertEquals(1, journal.size());
            Assertions.assertEquals(result.getPlacement(), journal.get(0).getPlacement());
            Assertions.assertEquals(Map.of(4L, 40L, 5L, 50L), result.getPartitionVersions());
            Assertions.assertEquals(41, table.getBaseOnlyThrough(result.getJobId(), 4L));
            Assertions.assertEquals(4, result.getPlacement().getPairs().size());
            Set<Long> ids = new HashSet<>();
            result.getPlacement().getPairs().values().forEach(pair -> {
                ids.add(pair.getCompanionId());
                ids.add(pair.getReplicaId());
            });
            long id = result.getJobId();
            Assertions.assertEquals(Set.of(id + 2, id + 3, id + 4, id + 5, id + 6, id + 7), ids);
        }
        Assertions.assertEquals(busy, misses.get());
        Assertions.assertEquals(40 + busy, table.getPartition(4).getCommittedVersion());
        Mockito.verify(env).getIdGeneratorBuffer(8L);
    }

    @Test
    void initialPlacementSurvivesFirstBusyPartition() throws Exception {
        verifyPlacementHandoff(1, false, false);
    }

    @Test
    void initialPlacementRewindsIdsAfterPartialScan() throws Exception {
        verifyPlacementHandoff(2, false, false);
    }

    @Test
    void placementHandoffRejectsChangedSchema() throws Exception {
        verifyPlacementHandoff(2, true, false);
    }

    @Test
    void placementHandoffRejectsLeaderChange() throws Exception {
        verifyPlacementHandoff(2, false, true);
    }

    private void verifyPlacementHandoff(int busyAt, boolean changeTable, boolean changeLeader) throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        AtomicLong attempts = new AtomicLong();
        AtomicLong epoch = new AtomicLong(7L);
        Mockito.when(env.getEpoch()).thenAnswer(call -> epoch.get());
        Mockito.doAnswer(call -> {
            if (attempts.incrementAndGet() != busyAt) {
                return call.callRealMethod();
            }
            Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            try {
                commitBase(table, 4, 41);
                if (changeTable) {
                    table.setState(OlapTable.OlapTableState.SCHEMA_CHANGE);
                }
                if (changeLeader) {
                    epoch.incrementAndGet();
                }
            } finally {
                table.writeUnlock();
            }
            return false;
        }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
        if (changeTable || changeLeader) {
            if (changeTable) {
                Assertions.assertThrows(AnalysisException.class,
                        () -> ChangelogPreparation.begin(env, db, table, plan));
            } else {
                Assertions.assertThrows(DdlException.class, () -> ChangelogPreparation.begin(env, db, table, plan));
            }
            Assertions.assertTrue(journal.isEmpty());
            Assertions.assertNull(table.getChangelogSwitchIntent());
            Assertions.assertFalse(table.hasPendingChangelogIntent());
        } else {
            ChangelogSwitchInfo result = ChangelogPreparation.begin(env, db, table, plan);
            Assertions.assertEquals(1, journal.size());
            Assertions.assertEquals(result.getPlacement(), journal.get(0).getPlacement());
            Assertions.assertEquals(Map.of(4L, 40L, 5L, 50L), result.getPartitionVersions());
            Assertions.assertEquals(4, result.getPlacement().getPairs().size());
            Set<Long> ids = new HashSet<>();
            result.getPlacement().getPairs().values().forEach(pair -> {
                ids.add(pair.getCompanionId());
                ids.add(pair.getReplicaId());
            });
            long id = result.getJobId();
            Assertions.assertEquals(Set.of(id + 2, id + 3, id + 4, id + 5, id + 6, id + 7), ids);
        }
        Assertions.assertEquals(41, table.getPartition(4).getCommittedVersion());
        Mockito.verify(env).getIdGeneratorBuffer(8L);
    }

    @Test
    void completedPlacementYieldsToWriterOnPartitionFour() throws Exception {
        verifyCompletedPlacementHandoff(4);
    }

    @Test
    void completedPlacementYieldsToWriterOnPartitionFive() throws Exception {
        verifyCompletedPlacementHandoff(5);
    }

    private void verifyCompletedPlacementHandoff(long partitionId) throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        List<CompletableFuture<Void>> writes = new ArrayList<>();
        Thread owner = Thread.currentThread();
        Mockito.doAnswer(call -> {
            Object format = call.callRealMethod();
            // A real writer arrives after the last bucket's yield point. Repeat on
            // every rescan so a discarded template cannot pass via a quiet retry.
            CompletableFuture<Void> writer = new CompletableFuture<>();
            writes.add(writer);
            queueWriter(table, writer, () -> commitBase(table, partitionId,
                    table.getPartition(partitionId).getNextVersion()));
            return format;
        }).when(table).getInvertedIndexFileStorageFormatForPartition(partitionId);
        Mockito.doAnswer(call -> {
            call.callRealMethod();
            // Synchronize the test only after the actual read lock has been released.
            if (Thread.currentThread() == owner && !writes.isEmpty()) {
                writes.get(writes.size() - 1).get(5, TimeUnit.SECONDS);
            }
            return null;
        }).when(table).readUnlock();
        ChangelogSwitchInfo result = ChangelogPreparation.begin(env, db, table, plan);
        Assertions.assertEquals(1, writes.size());
        Assertions.assertTrue(writes.get(0).isDone());
        Assertions.assertEquals(Map.of(4L, 40L, 5L, 50L), result.getPartitionVersions());
        long committed = partitionId * 10 + 1;
        Assertions.assertEquals(committed, table.getPartition(partitionId).getCommittedVersion());
        Assertions.assertEquals(committed, table.getBaseOnlyThrough(result.getJobId(), partitionId));
        Assertions.assertEquals(1, journal.size());
        Assertions.assertEquals(4, result.getPlacement().getPairs().size());
        Assertions.assertEquals(result.getPlacement(), journal.get(0).getPlacement());
        Assertions.assertFalse(table.hasChangelog());
        Mockito.verify(env).getIdGeneratorBuffer(8L);
    }

    @Test
    void initialPlacementContentionCannotJournalAPartialMap() throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        Mockito.doCallRealMethod().doReturn(false).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogPreparation.begin(env, db, table, plan));
        Assertions.assertTrue(journal.isEmpty());
        Assertions.assertNull(table.getChangelogSwitchIntent());
        Assertions.assertFalse(table.hasPendingChangelogIntent());
    }

    @Test
    void widePartitionYieldsBeforeSendingPrepare() throws Exception {
        checkWidePartitionYield(false);
    }

    @Test
    void widePartitionYieldsAfterPrepareAndReusesAllDestinations() throws Exception {
        checkWidePartitionYield(true);
    }

    private void checkWidePartitionYield(boolean afterRpc) throws Exception {
        var table = existingTable();
        var partition = table.getPartition(4);
        partition.getDistributionInfo().setBucketNum(3);
        List<LocalTablet> extra = new ArrayList<>();
        for (long id : List.of(114L, 124L)) {
            LocalTablet base = Mockito.spy(new LocalTablet(id));
            for (long be : List.of(9L, 10L)) {
                LocalReplica replica = new LocalReplica(id * 100 + be, be, Replica.ReplicaState.NORMAL, 40, 42);
                replica.setPathHash(300 + be);
                base.addReplica(replica, true);
            }
            partition.getBaseIndex().addTablet(base, null, true);
            extra.add(base);
        }
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        var pairs = job.getPlacement().getPairs();
        Assertions.assertEquals(8, pairs.size());
        var writer = new CompletableFuture<Void>();
        Set<Long> sent = new HashSet<>();
        AtomicLong touched = new AtomicLong();
        for (var base : extra) {
            Mockito.doAnswer(call -> {
                if ((!afterRpc || !sent.isEmpty()) && touched.incrementAndGet() == 1) {
                    queueWriter(table, writer);
                }
                return call.callRealMethod();
            }).when(base).getReplicas();
        }
        ChangelogStagedSchema.PairSender sender = (be, op) -> {
            Assertions.assertTrue(sent.add(op.getBaseReplicaId()));
            Assertions.assertEquals(pairs.get(op.getBaseReplicaId()).getCompanionId(), op.getCompanion().getTabletId());
            return new TStatus(TStatusCode.OK);
        };
        ChangelogPreparation.resume(env, table, sender);
        writer.get(5, TimeUnit.SECONDS);
        Assertions.assertEquals(1, touched.get());
        Assertions.assertEquals(afterRpc ? 8 : 0, sent.size());
        Assertions.assertEquals(1, journal.size());
        Assertions.assertSame(job, table.getChangelogSwitchIntent());
        sent.clear();
        ChangelogPreparation.resume(env, table, sender);
        Assertions.assertEquals(pairs.keySet(), sent);
        Assertions.assertEquals(2, journal.size());
        Assertions.assertEquals(ChangelogSwitchInfo.State.PREPARED, table.getChangelogSwitchIntent().getState());
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void preparationYieldsToWritersWithoutCancellingOrChangingIds() throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        ChangelogPreparation.begin(env, db, table, plan);
        ChangelogSwitchInfo frozen = table.getChangelogSwitchIntent();
        // Count actual partition scans. Readiness checks also try the lock, but they
        // do not read replica allocations and must not consume an injected collision.
        AtomicLong scanned = new AtomicLong();
        AtomicLong collisions = new AtomicLong();
        var placement = Mockito.spy(table.getPartitionInfo());
        Mockito.doReturn(placement).when(table).getPartitionInfo();
        Mockito.doAnswer(call -> {
            scanned.incrementAndGet();
            return call.callRealMethod();
        }).when(placement).getReplicaAllocation(Mockito.anyLong());
        Mockito.doAnswer(call -> {
            // Contention on the second partition, first before dispatch, then after all replies.
            if ((scanned.get() == 1 && collisions.compareAndSet(0, 1))
                    || (scanned.get() == 4 && collisions.compareAndSet(1, 2))) {
                CompletableFuture.runAsync(() -> {
                    table.writeLock();
                    try {
                        commitBase(table, 4, table.getPartition(4).getNextVersion());
                    } finally {
                        table.writeUnlock();
                    }
                }).orTimeout(5, TimeUnit.SECONDS).join();
                return false;
            }
            return call.callRealMethod();
        }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
        ChangelogPreparation.resume(env, table, (be, op) -> Assertions.fail("incomplete scan sent a request"));
        Assertions.assertSame(frozen, table.getChangelogSwitchIntent());
        List<Long> sent = new ArrayList<>();
        ChangelogStagedSchema.PairSender sender = (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.PREPARE, op.getAction());
            Assertions.assertEquals(frozen.getPlacement().getPairs().get(op.getBaseReplicaId()).getCompanionId(),
                    op.getCompanion().getTabletId());
            sent.add(op.getCompanion().getReplicaId());
            return new TStatus(TStatusCode.OK);
        };
        ChangelogPreparation.resume(env, table, sender);
        Assertions.assertSame(frozen, table.getChangelogSwitchIntent());
        int replicas = frozen.getPlacement().getPairs().size();
        Assertions.assertEquals(4, replicas);
        Assertions.assertEquals(replicas, sent.size());
        Assertions.assertEquals(2, collisions.get());
        Assertions.assertEquals(42, table.getPartition(4).getCommittedVersion());
        ChangelogPreparation.resume(env, table, sender);
        Assertions.assertEquals(2 * replicas, sent.size());
        Assertions.assertEquals(sent.subList(0, replicas), sent.subList(replicas, 2 * replicas));
        Assertions.assertEquals(ChangelogSwitchInfo.State.PREPARED, table.getChangelogSwitchIntent().getState());
        Assertions.assertEquals(2, journal.size());
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void recoveryRechecksMovingWritersWithoutExtendingEmptyHistory() throws Exception {
        OlapTable table = existingTable();
        Env env = journalLeader(table, new ArrayList<>());
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        ChangelogPreparation.begin(env, db, table, plan);
        ChangelogPreparation.resume(env, table, (be, op) -> new TStatus(TStatusCode.OK));
        ChangelogSwitchInfo job = table.getChangelogSwitchIntent();
        ChangelogPreparation.Recovery recovery = new ChangelogPreparation.Recovery();
        recovery.track(job);
        commitBase(table, 4, 41);
        table.getPartition(4).setVisibleVersionAndTime(41, 123457);
        List<Long> targets = new ArrayList<>();
        ChangelogStagedSchema.PairSender moving = (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CATCH_UP, op.getAction());
            targets.add(op.getCatchUpVersion());
            Assertions.assertTrue(targets.size() <= 4, "do not loop until all writers stop");
            if (targets.size() % 2 == 1) {
                long next = table.getPartition(4).getNextVersion();
                table.writeLock();
                try {
                    commitBase(table, 4, next);
                    table.getPartition(4).setVisibleVersionAndTime(next, 123458);
                } finally {
                    table.writeUnlock();
                }
            }
            return new TStatus(TStatusCode.OK);
        };
        recovery.schedule(env, Runnable::run, moving);
        Assertions.assertEquals(List.of(41L, 41L, 41L, 41L), targets);
        Assertions.assertEquals(43, table.getPartition(4).getVisibleVersion());
        Assertions.assertEquals(job.getJobId(), table.getChangelogSwitchIntent().getJobId());
        Assertions.assertTrue(table.getChangelogSwitchIntent().hasValidFrozenCut());
        Assertions.assertFalse(table.hasChangelog());
        targets.clear();
        recovery.schedule(env, Runnable::run, (be, op) -> {
            moving.send(be, op);
            return new TStatus(TStatusCode.INTERNAL_ERROR);
        });
        Assertions.assertEquals(List.of(41L, 41L), targets);
    }

    @Test
    void movingWritesCannotAdvanceTheJournaledCutAcrossLeadershipChanges() throws Exception {
        OlapTable table = existingTable();
        Env env = journalLeader(table, new ArrayList<>());
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        ChangelogPreparation.begin(env, db, table, plan);
        ChangelogPreparation.resume(env, table, (be, op) -> new TStatus(TStatusCode.OK));
        ChangelogSwitchInfo job = table.getChangelogSwitchIntent();
        ChangelogPreparation.Recovery recovery = new ChangelogPreparation.Recovery();
        recovery.track(job);
        TSOService clock = Mockito.mock(TSOService.class);
        Mockito.when(env.getTSOService()).thenReturn(clock);
        Mockito.when(clock.tryChangelogLowerBound(env)).thenReturn(500L, 700L);
        Mockito.when(env.getEpoch()).thenReturn(3L);
        commitBase(table, 4, 42);
        table.getPartition(4).setVisibleVersionAndTime(41, 123457);
        List<Long> targets = new ArrayList<>();
        ChangelogStagedSchema.PairSender moving = (be, op) -> {
            targets.add(op.getCatchUpVersion());
            if (targets.size() == 1) {
                table.writeLock();
                try {
                    commitBase(table, 4, 45);
                    table.getPartition(4).setVisibleVersionAndTime(45, 123458);
                } finally {
                    table.writeUnlock();
                }
            }
            return new TStatus(TStatusCode.OK);
        };
        recovery.schedule(env, Runnable::run, moving);
        Assertions.assertEquals(List.of(41L, 41L, 42L, 42L), targets);
        recovery.schedule(env, Runnable::run, moving);
        Assertions.assertEquals(List.of(41L, 41L, 42L, 42L, 42L, 42L), targets);
        Assertions.assertEquals("", recovery.lastPass(job));
        job = table.getChangelogSwitchIntent();
        Assertions.assertTrue(recovery.lastPass(job).contains("sampled lower bound 500"));
        Assertions.assertTrue(recovery.lastPass(job).contains("partitions missing sampled versions 1"));
        Mockito.verify(clock).tryChangelogLowerBound(env);
        Mockito.when(env.getEpoch()).thenReturn(4L);
        recovery.schedule(env, Runnable::run, moving);
        Assertions.assertEquals(List.of(42L, 42L), targets.subList(6, targets.size()));
        Assertions.assertTrue(recovery.lastPass(job).contains("sampled lower bound 500"));
        Mockito.verify(clock).tryChangelogLowerBound(env);
        Assertions.assertFalse(table.hasChangelog());
    }

    private ChangelogWritePlan.Published source(Map<Long, Long> versions, long tso) {
        // The page and replay assertions check the actual requests. Do not also retain each
        // source lookup for every transaction across all page retries.
        var result = Mockito.mock(ChangelogWritePlan.Published.class, Mockito.withSettings().stubOnly());
        Mockito.when(result.getVersions()).thenReturn(versions);
        Mockito.when(result.getEventTso()).thenReturn(tso);
        return result;
    }

    @Test
    void cutOrdersWholeTransactionsAndRefusesMissingOrConflictingVersions() throws Exception {
        var check = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        var original = Map.of(4L, new ChangelogPreparation.CatchUpTarget(40, 41, 41),
                5L, new ChangelogPreparation.CatchUpTarget(50, 50, 50));
        var latest = Map.of(4L, new ChangelogPreparation.CatchUpTarget(40, 43, 43),
                5L, new ChangelogPreparation.CatchUpTarget(50, 51, 51));
        var first = source(Map.of(4L, 42L, 5L, 51L), 500);
        var second = source(Map.of(4L, 43L), 501);
        var confirmed = Map.of(4L, 41L);
        Mockito.when(check.getPublished()).thenReturn(Map.of(13L, first, 2L, second));
        CommitCut cut = new CommitCut(1, 500, original, confirmed, latest, check);
        Assertions.assertEquals(List.of(13L, 2L), List.copyOf(cut.ordered.keySet()));
        Assertions.assertTrue(cut.missing.isEmpty());
        Assertions.assertThrows(UnsupportedOperationException.class, cut.ordered::clear);
        Assertions.assertThrows(AnalysisException.class, () -> cut.prefix(original));
        Mockito.when(check.getPublished()).thenReturn(Map.of(2L, second));
        CommitCut gap = new CommitCut(1, 500, original, confirmed, latest, check);
        Assertions.assertTrue(gap.ordered.isEmpty());
        Assertions.assertEquals(Map.of(4L, 42L, 5L, 51L), gap.missing);
        var duplicate = source(Map.of(4L, 43L), 500);
        Mockito.when(check.getPublished()).thenReturn(Map.of(13L, first, 2L, duplicate));
        Assertions.assertTrue(new CommitCut(1, 500, original, confirmed, latest, check).ordered.isEmpty());
        var split = source(Map.of(4L, 42L, 5L, 50L), 500);
        Mockito.when(check.getPublished()).thenReturn(Map.of(13L, split));
        Assertions.assertTrue(new CommitCut(1, 500, original, confirmed, latest, check).ordered.isEmpty());
        Mockito.when(check.getPublished()).thenReturn(Map.of(13L, first));
        Mockito.when(check.getPendingWrites()).thenReturn(Map.of(13L, ChangelogWritePlan.Status.BE_UNVERIFIED));
        Assertions.assertTrue(new CommitCut(1, 500, original, confirmed, latest, check).ordered.isEmpty());
    }

    @Test
    void frozenCutCannotBeReplacedSkippedOrInheritedAcrossJobs() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        startCleanupJob(env, table);
        ChangelogPreparation.resume(env, table, (be, op) -> new TStatus(TStatusCode.OK));
        ChangelogSwitchInfo pending = journal.get(1);
        Assertions.assertTrue(pending.isAwaitingCut());
        Map<Long, Long> versions = new HashMap<>(pending.getPartitionVersions());
        ChangelogSwitchInfo frozen = pending.withFrozenCut(500, versions);
        versions.put(4L, 45L);
        Assertions.assertEquals(40L, frozen.getFrozenCut().getCommitted().get(4L));
        Assertions.assertThrows(IllegalArgumentException.class, () -> pending.withFrozenCut(0, versions));
        Assertions.assertThrows(IllegalArgumentException.class, () -> pending.withFrozenCut(500, Map.of(4L, 40L)));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> pending.withFrozenCut(500, Map.of(4L, 39L, 5L, 50L)));
        Assertions.assertFalse(frozen.follows(journal.get(0)));
        JsonObject incomplete = GsonUtils.GSON.toJsonTree(frozen).getAsJsonObject();
        incomplete.getAsJsonObject("frozenCut").remove("committed");
        ChangelogSwitchInfo damaged = GsonUtils.GSON.fromJson(incomplete, ChangelogSwitchInfo.class);
        Assertions.assertFalse(damaged.follows(pending));
        Assertions.assertFalse(damaged.isAwaitingCut());
        Assertions.assertFalse(damaged.hasValidFrozenCut());
        env.replayChangelogSwitchIntent(reload(frozen));
        ChangelogSwitchInfo current = table.getChangelogSwitchIntent();
        Assertions.assertTrue(current.hasValidFrozenCut());
        OlapTable image = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table), OlapTable.class);
        Assertions.assertEquals(current.getFrozenCut(), image.getChangelogSwitchIntent().getFrozenCut());
        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> current.getFrozenCut().getCommitted().put(4L, 45L));
        Assertions.assertThrows(IllegalStateException.class, () -> current.withFrozenCut(700, versions));
        env.replayChangelogSwitchIntent(reload(frozen));
        env.replayChangelogSwitchIntent(reload(pending));
        env.replayChangelogSwitchIntent(pending.withFrozenCut(700, pending.getPartitionVersions()));
        env.replayChangelogSwitchIntent(pending.withFrozenCut(500, versions));
        env.replayChangelogSwitchIntent(pending.cancelled());
        Assertions.assertSame(current, table.getChangelogSwitchIntent());
        ChangelogSwitchInfo cancelled = reload(current.cancelled());
        env.replayChangelogSwitchIntent(cancelled);
        env.replayChangelogSwitchIntent(reload(cancelled.cleaned()));
        ChangelogSwitchInfo next = startCleanupJob(env, table);
        Assertions.assertTrue(next.getJobId() > current.getJobId());
        ChangelogPreparation.resume(env, table, (be, op) -> new TStatus(TStatusCode.OK));
        ChangelogSwitchInfo successor = table.getChangelogSwitchIntent();
        env.replayChangelogSwitchIntent(reload(frozen));
        env.replayChangelogSwitchIntent(cancelled);
        Assertions.assertSame(successor, table.getChangelogSwitchIntent());
        Assertions.assertTrue(successor.isAwaitingCut());
        Mockito.when(env.getTSOService().tryChangelogLowerBound(env)).thenReturn(700L);
        ChangelogPreparation.resume(env, table, (be, op) -> Assertions.fail("no prefix debt"));
        Assertions.assertEquals(700, table.getChangelogSwitchIntent().getFrozenCut().getLowerBound());
    }

    @Test
    void legacyPreparedCannotResampleOrFillAnExistingPrivateSuffix() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo initial = startCleanupJob(env, table);
        JsonObject legacy = GsonUtils.GSON.toJsonTree(initial.prepared()).getAsJsonObject();
        legacy.remove("awaitingCut");
        ChangelogSwitchInfo old = GsonUtils.GSON.fromJson(legacy, ChangelogSwitchInfo.class);
        env.replayChangelogSwitchIntent(old);
        commitBase(table, 4, 45);
        table.getPartition(4).setVisibleVersionAndTime(45, 123458);
        OlapTable restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table), OlapTable.class);
        Env next = journalLeader(restored, journal);
        ChangelogSwitchInfo job = restored.getChangelogSwitchIntent();
        Assertions.assertEquals(ChangelogSwitchInfo.State.PREPARED, job.getState());
        Assertions.assertFalse(job.isAwaitingCut());
        Assertions.assertFalse(initial.prepared().withFrozenCut(700, Map.of(4L, 45L, 5L, 50L)).follows(job));
        Assertions.assertNull(ChangelogPreparation.resume(next, restored, (be, op) -> Assertions.fail("legacy RPC")));
        Mockito.verify(next.getTSOService(), Mockito.never()).tryChangelogLowerBound(next);
        Mockito.verify(next.getGlobalTransactionMgr(), Mockito.never()).inspectChangelogCommits(Mockito.any());
        Assertions.assertSame(job, restored.getChangelogSwitchIntent());
        Assertions.assertEquals(1, journal.size());
    }

    @Test
    void noDispatchUntilDurableAndStillLeader() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        startCleanupJob(env, table);
        ChangelogPreparation.resume(env, table, (be, op) -> new TStatus(TStatusCode.OK));
        commitBase(table, 4, 41);
        table.getPartition(4).setVisibleVersionAndTime(41, 123457);
        Mockito.when(env.getTSOService().tryChangelogLowerBound(env)).thenReturn(-1L, 500L);
        ChangelogStagedSchema.PairSender forbidden = (be, op) -> Assertions.fail("premature catch-up");
        Assertions.assertNull(ChangelogPreparation.resume(env, table, forbidden));
        Assertions.assertEquals(2, journal.size());
        Mockito.doAnswer(call -> {
            Object recorded = call.callRealMethod();
            Mockito.when(env.getEpoch()).thenReturn(4L);
            return recorded;
        }).when(env).recordChangelogCut(Mockito.any(), Mockito.any());
        Assertions.assertNull(ChangelogPreparation.resume(env, table, forbidden));
        Assertions.assertEquals(3, journal.size());
        commitBase(table, 4, 42);
        table.getPartition(4).setVisibleVersionAndTime(42, 123458);
        ChangelogPreparation.CatchUpPass pass = ChangelogPreparation.resume(env, table, (be, op) -> {
            Assertions.assertEquals(41, op.getCatchUpVersion());
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(4, pass.cut.epoch);
        Assertions.assertEquals(2, pass.acknowledged);
        Assertions.assertEquals(3, journal.size());
    }

    @Test
    void commitCutFreezesInvisibleVersionsAndSeparatesLaterWrites() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        ChangelogPreparation.begin(env, db, table, plan);
        ChangelogPreparation.resume(env, table, (be, op) -> new TStatus(TStatusCode.OK));
        TSOService clock = Mockito.mock(TSOService.class);
        Mockito.when(env.getTSOService()).thenReturn(clock);
        Mockito.when(clock.tryChangelogLowerBound(env)).thenReturn(500L, -1L);
        commitBase(table, 4, 42);
        table.getPartition(4).setVisibleVersionAndTime(41, 123457);
        AtomicLong attempts = new AtomicLong();
        ChangelogPreparation.CatchUpPass pass = ChangelogPreparation.resume(env, table, (be, op) -> {
            Assertions.assertEquals(41L, op.getCatchUpVersion());
            if (attempts.incrementAndGet() == 1) {
                CompletableFuture<Void> writer = CompletableFuture.runAsync(() -> {
                    for (long version = 43; version <= 62; version++) {
                        table.writeLock();
                        try {
                            commitBase(table, 4, version);
                            table.getPartition(4).setVisibleVersionAndTime(version, 123457 + version);
                            commitBase(table, 5, version + 8);
                        } finally {
                            table.writeUnlock();
                        }
                    }
                });
                Assertions.assertDoesNotThrow(() -> writer.get(5, TimeUnit.SECONDS));
            }
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(2, attempts.get());
        CommitCut cut = pass.cut;
        Assertions.assertEquals(500L, cut.lowerBound);
        Assertions.assertEquals(Map.of(4L, 42L, 5L, 50L), cut.committed);
        Assertions.assertEquals(Map.of(4L, 42L), cut.prefixDebt);
        Assertions.assertEquals(Map.of(4L, 62L, 5L, 70L), cut.advancedThrough);
        Assertions.assertEquals(CommitCut.Side.BEFORE, cut.classify(Map.of(4L, 42L), -1));
        Assertions.assertEquals(CommitCut.Side.BEFORE, cut.classify(Map.of(4L, 42L, 5L, 50L), 499));
        Assertions.assertEquals(CommitCut.Side.AFTER, cut.classify(Map.of(4L, 43L, 5L, 51L), 500));
        Assertions.assertEquals(CommitCut.Side.UNKNOWN, cut.classify(Map.of(4L, 43L), 499));
        Assertions.assertEquals(CommitCut.Side.UNKNOWN, cut.classify(Map.of(4L, 43L), -1));
        Assertions.assertEquals(CommitCut.Side.UNKNOWN, cut.classify(Map.of(4L, 42L, 5L, 51L), 501));
        Assertions.assertEquals(CommitCut.Side.UNKNOWN, cut.classify(Map.of(6L, 51L), 501));
        Assertions.assertEquals(CommitCut.Side.UNKNOWN, cut.classify(Map.of(4L, 43L), Long.MAX_VALUE));
        Assertions.assertThrows(UnsupportedOperationException.class, () -> cut.committed.put(4L, 62L));
        ChangelogPreparation.CatchUpPass busy = ChangelogPreparation.resume(env, table,
                (be, op) -> new TStatus(TStatusCode.OK));
        Assertions.assertEquals(cut.lowerBound, busy.cut.lowerBound);
        Assertions.assertEquals(cut.committed, busy.cut.committed);
        Mockito.verify(clock).tryChangelogLowerBound(env);
        Assertions.assertEquals(3, journal.size());
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void slowCatchUpDoesNotHoldUpBaseOrMoveAnInflightTarget() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        ChangelogPreparation.begin(env, db, table, plan);
        ChangelogPreparation.resume(env, table, (be, op) -> new TStatus(TStatusCode.OK));
        Partition part = table.getPartition(4);
        commitBase(table, 4, 41);
        part.setVisibleVersionAndTime(41, 123457);
        AtomicLong attempts = new AtomicLong();
        ChangelogPreparation.resume(env, table, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CATCH_UP, op.getAction());
            Assertions.assertEquals(41, op.getCatchUpVersion());
            Assertions.assertEquals(40, op.getCompanion().getVersion());
            if (attempts.incrementAndGet() == 1) {
                CompletableFuture<Void> writer = CompletableFuture.runAsync(() -> {
                    for (long version = 42; version <= 61; version++) {
                        table.writeLock();
                        try {
                            commitBase(table, 4, version);
                            part.setVisibleVersionAndTime(version, 123457 + version);
                        } finally {
                            table.writeUnlock();
                        }
                    }
                });
                Assertions.assertDoesNotThrow(() -> writer.get(5, TimeUnit.SECONDS));
                throw new TException("lost response after catching up");
            }
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(61, part.getVisibleVersion());
        Assertions.assertEquals(2, attempts.get());
        ChangelogPreparation.resume(env, table, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CATCH_UP, op.getAction());
            Assertions.assertEquals(41, op.getCatchUpVersion());
            Assertions.assertEquals(40, op.getCompanion().getVersion());
            attempts.incrementAndGet();
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(4, attempts.get());
        Assertions.assertEquals(3, journal.size());
        Assertions.assertFalse(table.hasChangelog());
    }

    private TChangelogInspectResult sourceReply(TChangelogInspectRequest request) {
        return new TChangelogInspectResult().setStatus(new TStatus(TStatusCode.OK)).setObserved(request.deepCopy())
                .setBaseUid(new TUniqueId(1, 2)).setCompanionUid(new TUniqueId(3, 4))
                .setLoadId(new TUniqueId(5, 6)).setRowsetId("rowset-1");
    }

    private final class EventPass implements ChangelogStagedSchema.PairSender {
        final OlapTable table;
        final List<ChangelogSwitchInfo> journal = new ArrayList<>();
        // EventPass checks the requests, responses and journal directly. Recording
        // every catalog lookup as well retains hundreds of thousands of invocations
        // across chunk retries in the 1 GiB FE test JVM.
        final Env env;
        final ChangelogPreparation.Recovery recovery = new ChangelogPreparation.Recovery();
        final ChangelogSwitchInfo job;
        final ChangelogWritePlan.CommitCheck check;
        final ChangelogWritePlan.Published first;
        final ChangelogWritePlan.Published second;
        final List<TChangelogDeriveRequest> calls = new ArrayList<>();
        Map<Long, ChangelogWritePlan.Published> manifests;
        final List<Map<Long, Long>> starts = new ArrayList<>();
        boolean rejectPrefix;
        boolean replaceTailUid;
        boolean corruptRead;
        int loseReplyAt;
        int reads;
        int prefixes;
        Consumer<TChangelogDeriveResult> change = reply -> {};
        Consumer<TChangelogInspectResult> firstRead = reply -> {};
        Runnable afterWindow = () -> {};
        Runnable appendCommitted = () -> {};
        BooleanSupplier endpoint = () -> true;
        boolean aliasFirstTablet;

        @Override
        public BooleanSupplier pin(long backend, long path) {
            return () -> endpoint.getAsBoolean();
        }

        EventPass() throws Exception {
            this(List.of());
        }

        EventPass(List<ChangelogSwitchInfo> replay) throws Exception {
            this(replay, false);
        }

        boolean loseQuietReplica;
        final List<Long> quietReplies = new ArrayList<>();
        Runnable duringQuietCheck = () -> {};

        EventPass(List<ChangelogSwitchInfo> replay, boolean quietSecond) throws Exception {
            this(replay, quietSecond, false);
        }

        EventPass(List<ChangelogSwitchInfo> replay, boolean quietSecond, boolean idle) throws Exception {
            this(replay, quietSecond, idle, existingTable());
        }

        EventPass(List<ChangelogSwitchInfo> replay, boolean quietSecond, boolean idle, OlapTable table)
                throws Exception {
            this(replay, quietSecond, idle, table, false);
        }

        EventPass(List<ChangelogSwitchInfo> replay, boolean quietSecond, boolean idle, OlapTable table,
                boolean bothAdvanced) throws Exception {
            this.table = table;
            env = journalLeader(table, journal, () -> { }, leader(table, Mockito.withSettings().stubOnly()));
            if (replay.isEmpty()) {
                startCleanupJob(env, table);
                ChangelogPreparation.resume(env, table, (be, op) -> new TStatus(TStatusCode.OK));
                Mockito.when(env.getEpoch()).thenReturn(3L);
            } else {
                Mockito.when(env.getEpoch()).thenReturn(4L);
                Mockito.when(env.getTSOService()).thenReturn(null);
                for (ChangelogSwitchInfo entry : replay) {
                    journal.add(reload(entry));
                }
                env.replayChangelogSwitchIntent(journal.get(0));
                env.replayChangelogSwitchIntent(journal.get(1));
            }
            commitBase(table, 4, 41);
            table.getPartition(4).setVisibleVersionAndTime(41, 123457);
            if (bothAdvanced) {
                commitBase(table, 5, 51);
                table.getPartition(5).setVisibleVersionAndTime(51, 123457);
            }
            if (replay.isEmpty()) {
                recovery.schedule(env, Runnable::run, this);
                Assertions.assertTrue(recovery.lastPass(table.getChangelogSwitchIntent())
                        .contains("sampled lower bound 500"));
            } else {
                env.replayChangelogSwitchIntent(journal.get(2));
            }
            job = table.getChangelogSwitchIntent();
            check = env.getGlobalTransactionMgr().inspectChangelogCommits(job);
            Assertions.assertEquals(journal.get(2).getFrozenCut(), job.getFrozenCut());

            if (!idle) {
                commitBase(table, 4, 43);
                table.getPartition(4).setVisibleVersionAndTime(43, 123458);
            }
            long secondVersion = bothAdvanced ? 52L : 51L;
            if (!quietSecond) {
                commitBase(table, 5, secondVersion);
                table.getPartition(5).setVisibleVersionAndTime(secondVersion, 123459);
            }
            first = published(73, quietSecond ? Map.of(4L, 42L) : Map.of(4L, 42L, 5L, secondVersion), 500);
            second = published(12, Map.of(4L, 43L), 501);
            Mockito.when(check.getPublished()).thenReturn(idle ? Map.of() : Map.of(12L, second, 73L, first));
            Mockito.when(env.getGlobalTransactionMgr().readChangelogWindow(Mockito.same(job), Mockito.any()))
                    .thenAnswer(invocation -> {
                        Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                        table.writeUnlock();
                        ChangelogSourceWindow cursor = invocation.getArgument(1);
                        starts.add(cursor.getAfter());
                        var page = ChangelogSourceFixture.read(job, cursor,
                                manifests == null ? check.getPublished() : manifests);
                        afterWindow.run();
                        return page;
                    });
        }

        private ChangelogWritePlan.Published published(long txn, Map<Long, Long> versions, long tso) {
            var placement = job.getPlacement();
            var plan = new TStagedChangelogWrite().setWriteTxnId(txn).setDbId(job.getDbId())
                    .setTableId(job.getTableId()).setSchemaVersion(job.getSchemaVersion()).setJobId(job.getJobId())
                    .setSourcePeriodId(job.getSourcePeriodId()).setTargetPeriodId(job.getTargetPeriodId())
                    .setSourceIndexId(placement.getSourceIndexId()).setCompanionIndexId(placement.getIndexId())
                    .setMapping(placement.getMapping().toThrift());
            var targets = new HashMap<>(placement.getPairs());
            targets.values().removeIf(pair -> !versions.containsKey(pair.getPartitionId()));
            var probe = Mockito.mock(ChangelogWritePlan.Probe.class, Mockito.withSettings().stubOnly());
            Mockito.when(probe.toThrift()).thenReturn(plan);
            Mockito.when(probe.getTargets()).thenReturn(targets);
            var result = source(versions, tso);
            Mockito.when(result.getProbe()).thenReturn(probe);
            Mockito.when(result.isBaseOnly()).thenReturn(true);
            Mockito.when(result.getCommitTso()).thenReturn(-1L);
            versions.forEach((id, version) -> Mockito.when(result.getVersion(id)).thenReturn(version));
            return result;
        }

        @Override
        public ChangelogStagedSchema.PairSender bind(OlapTable target, ChangelogSwitchInfo intent) {
            prefixes = 0;
            return this;
        }

        @Override
        public TStatus send(long backend, TChangelogPairRequest request) {
            Assertions.assertEquals(TChangelogPairAction.CATCH_UP, request.getAction());
            if (request.getCatchUpVersion() == 50) {
                Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                table.writeUnlock();
                quietReplies.add(request.getBaseReplicaId());
                duringQuietCheck.run();
                return new TStatus(loseQuietReplica && backend == 10
                        ? TStatusCode.INTERNAL_ERROR : TStatusCode.OK);
            }
            Assertions.assertEquals(request.getBaseReplicaId() < 500 ? 41 : 51, request.getCatchUpVersion());
            prefixes++;
            return new TStatus(rejectPrefix && backend == 9 ? TStatusCode.INTERNAL_ERROR : TStatusCode.OK);
        }

        @Override
        public TChangelogInspectResult inspect(TChangelogInspectRequest request) {
            Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            table.writeUnlock();
            return inspectReply(request);
        }

        private TChangelogInspectResult inspectReply(TChangelogInspectRequest request) {
            if (prefixes == 2) {
                Assertions.assertTrue(request.isBaseOnly());
                Assertions.assertFalse(request.isSetCommitTso());
            }
            long id = request.getBaseReplicaId();
            if (prefixes == 2 && corruptRead) {
                request.getPlan().setJobId(-1);
            }
            reads++;
            long txn = request.getPlan().getWriteTxnId();
            var result = sourceReply(request).setBaseUid(new TUniqueId(1, id)).setCompanionUid(new TUniqueId(2, id))
                    .setLoadId(new TUniqueId(5, txn)).setRowsetId("source-" + txn + "-" + id);
            if (aliasFirstTablet && id == 509) {
                result.setBaseUid(new TUniqueId(1, 409));
            }
            if (replaceTailUid && txn == 1172) {
                result.setBaseUid(new TUniqueId(99, id));
            }
            if (prefixes == 0) {
                firstRead.accept(result);
            }
            return result;
        }

        @Override
        public TChangelogDeriveResult derive(TChangelogDeriveRequest request) throws TException {
            Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            table.writeUnlock();
            Assertions.assertEquals(2, prefixes);
            calls.add(request.deepCopy());
            if (calls.size() == loseReplyAt) {
                throw new TException("lost private derivation reply");
            }
            TChangelogDeriveResult reply = new TChangelogDeriveResult().setStatus(new TStatus(TStatusCode.OK))
                    .setObserved(request).setEventRowsetId("event-" + calls.size()).setEventRows(3);
            change.accept(reply);
            return reply;
        }

        ChangelogPreparation.CatchUpPass observe() throws Exception {
            calls.clear();
            prefixes = 0;
            reads = 0;
            var pass = ChangelogPreparation.resume(env, table, this);
            Assertions.assertEquals(3, journal.size());
            Assertions.assertSame(job, table.getChangelogSwitchIntent());
            Assertions.assertFalse(table.hasChangelog());
            return pass;
        }

        void run(int expected) {
            run(expected, ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        }

        void run(int expected, ChangelogWritePlan.CommitStatus status) {
            calls.clear();
            prefixes = 0;
            reads = 0;
            // Pause between pages to inject races at precise cursor boundaries.
            recovery.schedule(env, Runnable::run, this, 0);
            String result = recovery.lastPass(job);
            Assertions.assertTrue(result.contains("privately derived transactions " + expected + ","), result);
            Assertions.assertTrue(result.contains(status.name()), result);
            Assertions.assertEquals(3, journal.size());
            Assertions.assertSame(job, table.getChangelogSwitchIntent());
            Assertions.assertFalse(table.hasChangelog());
        }
    }

    private final class QuietPass implements ChangelogStagedSchema.PairSender {
        final OlapTable table;
        final List<ChangelogSwitchInfo> journal = new ArrayList<>();
        final Env env;
        final Map<Long, Long> replies = new HashMap<>();
        final ChangelogWritePlan.CommitCheck check;
        Consumer<TChangelogPairRequest> mutate = request -> {};
        Runnable onRecheck = () -> {};
        boolean pinned = true;
        long nextPin;
        LongPredicate current = id -> true;
        boolean loseWindow;
        long missing = -1;
        int windows;

        QuietPass() throws Exception {
            this(existingTable());
        }

        QuietPass(OlapTable table) throws Exception {
            this.table = table;
            env = journalLeader(table, journal);
            startCleanupJob(env, table);
            ChangelogPreparation.resume(env, table, (be, op) -> new TStatus(TStatusCode.OK));
            var manager = env.getGlobalTransactionMgr();
            check = manager.inspectChangelogCommits(table.getChangelogSwitchIntent());
            Mockito.when(manager.readChangelogWindow(Mockito.any(), Mockito.any())).thenAnswer(call -> {
                ChangelogSwitchInfo job = call.getArgument(0);
                ChangelogSourceWindow window = call.getArgument(1);
                var page = ChangelogSourceFixture.read(job, window, Map.of());
                if (++windows == 2) {
                    onRecheck.run();
                    if (loseWindow) {
                        throw new AnalysisException("source window unavailable");
                    }
                }
                return page;
            });
        }

        @Override
        public BooleanSupplier pin(long backend, long path) {
            long id = ++nextPin;
            return () -> pinned && current.test(id);
        }

        @Override
        public TStatus send(long backend, TChangelogPairRequest op) {
            Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            table.writeUnlock();
            ChangelogSwitchInfo job = table.getChangelogSwitchIntent();
            long replica = op.getBaseReplicaId();
            var pair = job.getPlacement().getPairs().get(replica);
            Assertions.assertEquals(TChangelogPairAction.CATCH_UP, op.getAction());
            Assertions.assertEquals(job.getJobId(), op.getJobId());
            Assertions.assertEquals(job.getTargetPeriodId(), op.getPeriodId());
            Assertions.assertEquals(pair.getBackendId(), backend);
            Assertions.assertEquals(pair.getPathHash(), op.getPathHash());
            Assertions.assertEquals(pair.getCompanionId(), op.getCompanion().getTabletId());
            Assertions.assertEquals(job.getPartitionVersions().get(pair.getPartitionId()),
                    op.getCompanion().getVersion());
            Assertions.assertEquals(job.getFrozenCut().getCommitted().get(pair.getPartitionId()),
                    op.getCatchUpVersion());
            Assertions.assertNull(replies.put(replica, op.getCatchUpVersion()));
            mutate.accept(op);
            return replica == missing ? null : new TStatus(TStatusCode.OK);
        }

        ChangelogPreparation.CatchUpPass observe() throws Exception {
            replies.clear();
            windows = 0;
            var pass = ChangelogPreparation.resume(env, table, this);
            Assertions.assertEquals(3, journal.size());
            Assertions.assertFalse(table.hasChangelog());
            Assertions.assertSame(table.getChangelogSwitchIntent(), pass.job);
            return pass;
        }
    }

    private static final class PendingWrite implements AutoCloseable {
        private final CompletableFuture<Void> acquired = new CompletableFuture<>();
        private final CompletableFuture<Void> release = new CompletableFuture<>();
        private CompletableFuture<Void> writer;

        void begin(OlapTable table) {
            if (writer != null) {
                return;
            }
            writer = CompletableFuture.runAsync(() -> {
                table.writeLock();
                try {
                    acquired.complete(null);
                    release.orTimeout(15, TimeUnit.SECONDS).join();
                } finally {
                    table.writeUnlock();
                }
            });
            acquired.orTimeout(5, TimeUnit.SECONDS).join();
        }

        @Override
        public void close() {
            release.complete(null);
            if (writer != null) {
                writer.join();
            }
        }
    }

    @Test
    void emptyReverseReadRecoversAfterFlushBeforeRefresh() throws Exception {
        contendAfterEmptyWindow("complete");
    }

    @Test
    void privateRefreshStillRequiresEveryNewPrefixReceipt() throws Exception {
        contendAfterEmptyWindow("lost");
    }

    @Test
    void privateRefreshCannotOutwaitTheVisitBudget() throws Exception {
        contendAfterEmptyWindow("budget");
    }

    @Test
    void privateRefreshCannotFollowANewLeader() throws Exception {
        contendAfterEmptyWindow("leader");
    }

    @Test
    void privateRefreshYieldsToAPersistentWriter() throws Exception {
        contendAfterEmptyWindow("persistent");
    }

    private void contendAfterEmptyWindow(String mode) throws Exception {
        QuietPass quiet = new QuietPass(Mockito.spy(existingTable()));
        var manager = quiet.env.getGlobalTransactionMgr();
        var job = quiet.table.getChangelogSwitchIntent();
        long epoch = quiet.env.getEpoch();
        var fresh = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        var moved = new AtomicBoolean();
        var sampled = new AtomicBoolean();
        var collided = new AtomicBoolean();
        Mockito.when(manager.inspectChangelogCommits(Mockito.any())).thenAnswer(call ->
                moved.get() ? fresh : quiet.check);
        Mockito.when(manager.recheckChangelogCommits(quiet.table, quiet.check)).thenAnswer(call ->
                moved.get() ? ChangelogWritePlan.CommitStatus.CHANGED : ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        Mockito.when(manager.recheckChangelogCommits(quiet.table, fresh)).thenAnswer(call -> {
            sampled.set(true);
            return ChangelogWritePlan.CommitStatus.BE_UNVERIFIED;
        });
        quiet.onRecheck = () -> {
            Assertions.assertEquals(4, quiet.replies.size());
            quiet.replies.clear();
            moved.set(true);
            if (mode.equals("lost")) {
                quiet.missing = 409;
            }
        };
        var recovery = new ChangelogPreparation.Recovery();
        try (PendingWrite writer = new PendingWrite()) {
            Mockito.doAnswer(call -> {
                // The first probe in catchUp after extend returns, before the scheduler
                // can request fresh prefix receipts. Do not disturb the tail snapshot.
                if (sampled.get() && !collided.get() && StackWalker.getInstance().walk(frames ->
                        frames.noneMatch(frame -> frame.getMethodName().equals("extend")))) {
                    collided.set(true);
                    writer.begin(quiet.table);
                    Assertions.assertFalse((boolean) call.callRealMethod());
                    if (!mode.equals("persistent")) {
                        writer.close();
                    }
                    if (mode.equals("leader")) {
                        Mockito.when(quiet.env.getEpoch()).thenReturn(epoch + 1);
                    }
                    return false;
                }
                return call.callRealMethod();
            }).when(quiet.table).tryReadLock(0, TimeUnit.MILLISECONDS);
            recovery.schedule(quiet.env, Runnable::run, quiet, mode.equals("budget") ? 0 : Long.MAX_VALUE);
            Assertions.assertTrue(collided.get());
        }
        // Freezing the cut replaces the intent. Look up the observation for that
        // installed object only, never the object captured before schedule().
        var frozen = quiet.table.getChangelogSwitchIntent();
        Assertions.assertEquals(job.getJobId(), frozen.getJobId());
        Assertions.assertTrue(frozen.hasValidFrozenCut());
        Assertions.assertEquals(quiet.journal.get(2).getFrozenCut(), frozen.getFrozenCut());
        var pass = recovery.lastObservation(frozen);
        Assertions.assertFalse(quiet.table.hasChangelog());
        Assertions.assertEquals(3, quiet.journal.size());
        if (mode.equals("leader") || mode.equals("persistent")) {
            Assertions.assertNull(pass);
            Assertions.assertTrue(quiet.replies.isEmpty());
            return;
        }
        Assertions.assertNotNull(pass, "lost fresh prefix after the writer released");
        if (mode.equals("budget")) {
            Assertions.assertNull(pass.activation);
            Assertions.assertTrue(quiet.replies.isEmpty());
            return;
        }
        Assertions.assertEquals(4, quiet.replies.size());
        Assertions.assertEquals(mode.equals("lost") ? 3 : 4, pass.acknowledged);
        Assertions.assertEquals(mode.equals("complete"), pass.activation != null);
    }

    @Test
    void emptyReverseReadReacquiresAllReceiptsAfterGenerationChange() throws Exception {
        recheckEmptyGeneration("complete");
    }

    @Test
    void emptyReverseReadHonorsTheSharedVisitBudget() throws Exception {
        recheckEmptyGeneration("budget");
    }

    @Test
    void emptyReverseReadCannotReuseAMissingReceipt() throws Exception {
        recheckEmptyGeneration("lost");
    }

    @Test
    void failedReverseReadCannotAuthorizeAnotherPass() throws Exception {
        recheckEmptyGeneration("window");
    }

    private void recheckEmptyGeneration(String mode) throws Exception {
        var quiet = new QuietPass();
        var manager = quiet.env.getGlobalTransactionMgr();
        var fresh = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        var moved = new AtomicBoolean();
        Mockito.when(manager.inspectChangelogCommits(Mockito.any())).thenAnswer(call ->
                moved.get() ? fresh : quiet.check);
        Mockito.when(manager.recheckChangelogCommits(quiet.table, quiet.check)).thenAnswer(call ->
                moved.get() ? ChangelogWritePlan.CommitStatus.CHANGED : ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        Mockito.when(manager.recheckChangelogCommits(quiet.table, fresh))
                .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        quiet.loseWindow = mode.equals("window");
        quiet.onRecheck = () -> {
            Assertions.assertEquals(4, quiet.replies.size());
            quiet.replies.clear();
            moved.set(true);
            if (mode.equals("lost")) {
                quiet.missing = 409;
            }
        };
        var recovery = new ChangelogPreparation.Recovery();
        recovery.schedule(quiet.env, Runnable::run, quiet, mode.equals("budget") ? 0L : TimeUnit.MINUTES.toNanos(1));
        var pass = recovery.lastObservation(quiet.table.getChangelogSwitchIntent());
        Assertions.assertTrue(moved.get());
        Assertions.assertNotNull(pass);
        Assertions.assertFalse(quiet.table.hasChangelog());
        if (mode.equals("budget") || quiet.loseWindow) {
            Assertions.assertNull(pass.activation);
            Assertions.assertTrue(quiet.replies.isEmpty());
            return;
        }
        Assertions.assertEquals(4, quiet.replies.size());
        if (mode.equals("lost")) {
            Assertions.assertNull(pass.activation);
            Assertions.assertEquals(3, pass.acknowledged);
        } else {
            Assertions.assertNotNull(pass.activation);
            Assertions.assertNotNull(pass.prepareActivation());
        }
    }

    @Test
    void writerWinsDuringAnUnlockedReplicaCall() throws Exception {
        QuietPass quiet = new QuietPass();
        var recovery = new ChangelogPreparation.Recovery();
        try (PendingWrite write = new PendingWrite()) {
            quiet.mutate = request -> write.begin(quiet.table);
            CompletableFuture.runAsync(() -> recovery.schedule(quiet.env, Runnable::run, quiet))
                    .get(3, TimeUnit.SECONDS);
            Assertions.assertEquals(1, quiet.replies.size());
        }
        quiet.mutate = request -> {};
        quiet.replies.clear();
        quiet.windows = 0;
        recovery.schedule(quiet.env, Runnable::run, quiet);
        Assertions.assertNotNull(recovery.lastObservation(quiet.table.getChangelogSwitchIntent()).activation);
    }

    @Test
    void writerWinsAtTheStartOfCleanup() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo cancelled = startCleanupJob(env, table).cancelled();
        env.recordChangelogSwitchIntent(cancelled);
        try (PendingWrite write = new PendingWrite()) {
            write.begin(table);
            Assertions.assertFalse(CompletableFuture.supplyAsync(() ->
                    ChangelogStagedSchema.canCleanup(env, table, cancelled)).get(3, TimeUnit.SECONDS));
        }
        Assertions.assertTrue(ChangelogStagedSchema.canCleanup(env, table, cancelled));
    }

    private static void queueWriter(OlapTable table, CompletableFuture<Void> writer) {
        queueWriter(table, writer, () -> { });
    }

    private static void queueWriter(OlapTable table, CompletableFuture<Void> writer, Runnable update) {
        CompletableFuture.runAsync(() -> {
            table.writeLock();
            try {
                update.run();
            } finally {
                table.writeUnlock();
            }
        }).whenComplete((unused, failure) -> {
            // The next probe takes a nonblocking read lock. Signal only after writeUnlock.
            if (failure != null) {
                writer.completeExceptionally(failure);
            } else {
                writer.complete(null);
            }
        });
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!table.hasChangelogLockWaiters() && System.nanoTime() < until) {
            Thread.yield();
        }
        Assertions.assertTrue(table.hasChangelogLockWaiters());
    }

    @Test
    void lastCancellationCheckCannotHideEarlierReplacedDisk() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal, Mockito.mock(Runnable.class));
        ChangelogSwitchInfo cancelled = startCleanupJob(env, table).cancelled();
        env.recordChangelogSwitchIntent(cancelled);
        List<Long> calls = new ArrayList<>();
        AtomicLong generation = new AtomicLong();
        var sender = new ChangelogStagedSchema.PairSender() {
            @Override
            public TStatus send(long backendId, TChangelogPairRequest request) {
                throw new AssertionError("Expected cancellation only");
            }

            @Override
            public BooleanSupplier cancel(long backendId, TChangelogPairRequest request) {
                Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
                calls.add(request.getBaseReplicaId());
                int position = calls.size();
                long pinned = generation.get();
                return () -> {
                    if (table.isWriteLockHeldByCurrentThread() && position == 4) {
                        generation.incrementAndGet();
                    }
                    return position != 1 || generation.get() == pinned;
                };
            }
        };
        Assertions.assertFalse(ChangelogStagedSchema.cleanup(env, table, cancelled, sender));
        Assertions.assertFalse(table.hasPendingChangelogIntent());
        Assertions.assertSame(cancelled, table.getChangelogSwitchIntent());
        Assertions.assertEquals(2, journal.size());
        Assertions.assertTrue(ChangelogStagedSchema.cleanup(env, table, cancelled, sender));
        Assertions.assertEquals(8, calls.size());
        Assertions.assertEquals(calls.subList(0, 4), calls.subList(4, 8));
        Assertions.assertEquals(3, journal.size());
    }

    @Test
    void cleanupYieldsOnFirstOrLastReceiptAndRechecksEveryReplica() throws Exception {
        for (int at : List.of(1, 4, 5, 7)) {
            OlapTable table = existingTable();
            List<ChangelogSwitchInfo> journal = new ArrayList<>();
            Env env = journalLeader(table, journal, Mockito.mock(Runnable.class));
            ChangelogSwitchInfo cancelled = startCleanupJob(env, table).cancelled();
            env.recordChangelogSwitchIntent(cancelled);
            List<Long> calls = new ArrayList<>();
            AtomicLong checked = new AtomicLong();
            var writer = new CompletableFuture<Void>();
            var sender = new ChangelogStagedSchema.PairSender() {
                @Override
                public TStatus send(long backendId, TChangelogPairRequest request) {
                    throw new AssertionError("Expected cancellation only");
                }

                @Override
                public BooleanSupplier cancel(long backendId, TChangelogPairRequest request) {
                    Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
                    calls.add(request.getBaseReplicaId());
                    return () -> {
                        if (table.isWriteLockHeldByCurrentThread() && checked.incrementAndGet() == at) {
                            queueWriter(table, writer);
                        }
                        return true;
                    };
                }
            };
            boolean released = ChangelogStagedSchema.cleanup(env, table, cancelled, sender);
            writer.get(5, TimeUnit.SECONDS);
            Assertions.assertEquals(at, checked.get());
            Assertions.assertFalse(released);
            Assertions.assertFalse(table.hasPendingChangelogIntent());
            Assertions.assertSame(cancelled, table.getChangelogSwitchIntent());
            Assertions.assertEquals(2, journal.size());
            Assertions.assertEquals(4, calls.size());
            Assertions.assertTrue(ChangelogStagedSchema.cleanup(env, table, cancelled, sender));
            Assertions.assertEquals(8, calls.size());
            Assertions.assertEquals(calls.subList(0, 4), calls.subList(4, 8));
            Assertions.assertEquals(at + 7, checked.get());
            Assertions.assertEquals(3, journal.size());
        }
    }

    @Test
    void writerWinsAfterCleanupSerializationBeforeEnqueue() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Runnable serialize = Mockito.mock(Runnable.class);
        Env env = journalLeader(table, journal, serialize);
        ChangelogSwitchInfo cancelled = startCleanupJob(env, table).cancelled();
        env.recordChangelogSwitchIntent(cancelled);
        List<Long> calls = new ArrayList<>();
        ChangelogStagedSchema.PairSender sender = (be, op) -> {
            calls.add(op.getBaseReplicaId());
            return new TStatus(TStatusCode.OK);
        };
        try (PendingWrite write = new PendingWrite()) {
            Mockito.doAnswer(inv -> {
                write.begin(table);
                return null;
            }).when(serialize).run();
            var executor = new java.util.concurrent.FutureTask<>(
                    () -> ChangelogStagedSchema.cleanup(env, table, cancelled, sender));
            CompletableFuture.runAsync(executor);
            Assertions.assertFalse(executor.get(3, TimeUnit.SECONDS));
        }
        Assertions.assertFalse(table.hasPendingChangelogIntent());
        Assertions.assertSame(cancelled, table.getChangelogSwitchIntent());
        Assertions.assertEquals(2, journal.size());
        Assertions.assertEquals(4, calls.size());
        Mockito.doNothing().when(serialize).run();
        Assertions.assertTrue(ChangelogStagedSchema.cleanup(env, table, cancelled, sender));
        Assertions.assertEquals(8, calls.size());
        Assertions.assertEquals(3, journal.size());
    }

    @Test
    void recoverySkipsBusyTablesAtDiscoveryAndVisitWithoutLosingTheJob() throws Exception {
        QuietPass quiet = new QuietPass();
        var recovery = new ChangelogPreparation.Recovery();
        ChangelogSwitchInfo job = quiet.table.getChangelogSwitchIntent();
        for (int pass = 0; pass < 2; pass++) {
            quiet.replies.clear();
            quiet.windows = 0;
            quiet.table.writeLock();
            try {
                CompletableFuture.runAsync(() -> recovery.schedule(quiet.env, Runnable::run, quiet))
                        .get(3, TimeUnit.SECONDS);
                Assertions.assertTrue(quiet.replies.isEmpty());
            } finally {
                quiet.table.writeUnlock();
            }
            recovery.schedule(quiet.env, Runnable::run, quiet);
            Assertions.assertEquals(4, quiet.replies.size());
            ChangelogSwitchInfo frozen = quiet.table.getChangelogSwitchIntent();
            Assertions.assertEquals(job.getJobId(), frozen.getJobId());
            Assertions.assertTrue(frozen.hasValidFrozenCut());
            var observed = recovery.lastObservation(frozen);
            Assertions.assertNotNull(observed);
            Assertions.assertNotNull(observed.activation);
        }
        Mockito.verify(quiet.env.getInternalCatalog(), Mockito.times(1)).getDbIds();
    }

    @Test
    void lostClientReturnDoesNotStarveOtherCatchUpReplicas() throws Exception {
        QuietPass quiet = new QuietPass();
        var pairs = quiet.table.getChangelogSwitchIntent().getPlacement().getPairs();
        var sent = ConcurrentHashMap.<Long>newKeySet();
        var returned = ConcurrentHashMap.<Long>newKeySet();
        // Independent partitions can reach the same backend in either order. Match the
        // client return to its own synchronous RPC, even if its sibling already replied.
        var inFlight = new ThreadLocal<Long>();
        var failed = new AtomicReference<Long>();
        var pool = pairPool(quiet.env, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CATCH_UP, op.getAction());
            Assertions.assertNull(inFlight.get());
            Assertions.assertTrue(sent.add(op.getBaseReplicaId()));
            inFlight.set(op.getBaseReplicaId());
            return new TStatus(TStatusCode.OK);
        });
        Mockito.doAnswer(call -> {
            Long replica = inFlight.get();
            inFlight.remove();
            Assertions.assertNotNull(replica);
            Assertions.assertTrue(returned.add(replica));
            if (failed.compareAndSet(null, replica)) {
                throw new IllegalStateException("failed to return the first catch-up client");
            }
            return null;
        }).when(pool).returnObject(Mockito.any(TNetworkAddress.class), Mockito.any(BackendService.Client.class));
        var sender = ChangelogPreparation.client(quiet.env, pool);
        var partial = ChangelogPreparation.resume(quiet.env, quiet.table, sender);
        Assertions.assertNotNull(partial);
        Assertions.assertEquals(4, partial.requested);
        Assertions.assertEquals(3, partial.acknowledged);
        Assertions.assertEquals(pairs.keySet(), sent);
        Assertions.assertEquals(sent, returned);
        Assertions.assertNotNull(failed.get());
        long missing = pairs.get(failed.get()).getPartitionId();
        Assertions.assertFalse(partial.confirmedVersions.containsKey(missing));
        Assertions.assertEquals(1, partial.confirmedVersions.size());
        Assertions.assertNull(partial.prepareActivation());
        Assertions.assertFalse(quiet.table.hasChangelog());
        sent.clear();
        returned.clear();
        var complete = ChangelogPreparation.resume(quiet.env, quiet.table, sender);
        Assertions.assertEquals(4, complete.requested);
        Assertions.assertEquals(4, complete.acknowledged);
        Assertions.assertEquals(pairs.keySet(), sent);
        Assertions.assertEquals(sent, returned);
        Assertions.assertNotNull(complete.prepareActivation());
    }

    @Test
    void quietActivationRequiresFreshConfirmationEvenAtTheStartVersion() throws Exception {
        QuietPass quiet = new QuietPass();
        var pass = quiet.observe();
        Assertions.assertNotNull(pass.activation);
        Assertions.assertEquals(2, quiet.windows);
        Assertions.assertEquals(0, pass.derivedTransactions);
        Assertions.assertEquals(4, pass.acknowledged);
        Assertions.assertEquals(500, pass.activation.getStartTso());
        Assertions.assertEquals(pass.job.getJobId(), pass.activation.getPeriodId());
        Assertions.assertEquals(Map.of(4L, 40L, 5L, 50L), pass.activation.getCommitted());
        Assertions.assertEquals(Map.of(409L, 40L, 410L, 40L, 509L, 50L, 510L, 50L), quiet.replies);
        Assertions.assertEquals(quiet.replies, pass.activation.getContinuousThrough());
        Assertions.assertTrue(pass.activation.getLastCommits().isEmpty());

        quiet.missing = 409;
        Assertions.assertNull(quiet.observe().activation);
        quiet.missing = 510;
        Assertions.assertNull(quiet.observe().activation);
        quiet.missing = -1;
        quiet.mutate = op -> op.setPeriodId(op.getPeriodId() + 1);
        Assertions.assertNull(quiet.observe().activation);
        quiet.mutate = op -> op.getCompanion().setVersion(op.getCatchUpVersion() - 1);
        Assertions.assertNull(quiet.observe().activation);
        quiet.mutate = op -> op.setCatchUpVersion(op.getCatchUpVersion() + 1);
        Assertions.assertNull(quiet.observe().activation);
    }

    @Test
    void quietActivationWaitsForVisibilityAndRejectsPendingOrChangedCommits() throws Exception {
        QuietPass quiet = new QuietPass();
        commitBase(quiet.table, 4, 41);
        Assertions.assertNull(quiet.observe().activation);
        quiet.table.getPartition(4).setVisibleVersionAndTime(41, 123457);
        var pass = quiet.observe();
        Assertions.assertNotNull(pass.activation);
        Assertions.assertEquals(Map.of(409L, 41L, 410L, 41L, 509L, 50L, 510L, 50L),
                pass.activation.getContinuousThrough());
        Mockito.when(quiet.check.getPendingWrites()).thenReturn(Map.of(73L, ChangelogWritePlan.Status.UNKNOWN));
        Assertions.assertNull(quiet.observe().activation);
        Mockito.when(quiet.check.getPendingWrites()).thenReturn(Map.of());
        Mockito.when(quiet.env.getGlobalTransactionMgr().recheckChangelogCommits(quiet.table, quiet.check))
                .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED, ChangelogWritePlan.CommitStatus.CHANGED);
        Assertions.assertNull(quiet.observe().activation);
        Assertions.assertEquals(2, quiet.windows);
    }

    @Test
    void quietActivationRechecksEndpointsAndLatestCommittedAfterReplies() throws Exception {
        QuietPass quiet = new QuietPass();
        quiet.loseWindow = true;
        Assertions.assertNull(quiet.observe().activation);
        Assertions.assertEquals(4, quiet.replies.size());
        Assertions.assertEquals(2, quiet.windows);
        quiet.loseWindow = false;
        quiet.onRecheck = () -> quiet.pinned = false;
        Assertions.assertNull(quiet.observe().activation);
        Assertions.assertFalse(quiet.pinned);
        quiet.pinned = true;
        quiet.onRecheck = () -> commitBase(quiet.table, 4, 41);
        Assertions.assertNull(quiet.observe().activation);
        Assertions.assertEquals(41, quiet.table.getPartition(4).getCommittedVersion());
        quiet.table.getPartition(4).setVisibleVersionAndTime(41, 123457);
        Assertions.assertNull(quiet.observe().activation);
    }

    private boolean replayActivation(OlapTable table, ChangelogSwitchInfo.ActivationDecision activation)
            throws Exception {
        var method = OlapTable.class.getDeclaredMethod("replayChangelogActivation",
                ChangelogSwitchInfo.ActivationDecision.class);
        method.setAccessible(true);
        table.writeLock();
        try {
            return (boolean) method.invoke(table, activation);
        } finally {
            table.writeUnlock();
        }
    }

    private JournalEntity readActivation(byte[] bytes) throws Exception {
        JournalEntity entry = new JournalEntity();
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes))) {
            entry.readFields(in);
            Assertions.assertEquals(0, in.available());
        }
        return entry;
    }

    @Test
    void preparationYieldsToWriterAndRejectsChangedCommitGeneration() throws Exception {
        QuietPass quiet = new QuietPass();
        var pass = quiet.observe();
        quiet.table.writeLock();
        try {
            Assertions.assertNull(CompletableFuture.supplyAsync(() -> {
                try {
                    return pass.prepareActivation();
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
            }).get(5, TimeUnit.SECONDS));
        } finally {
            quiet.table.writeUnlock();
        }
        Assertions.assertNull(pass.prepareActivation());
        EventPass events = new EventPass();
        var current = events.observe();
        Mockito.when(events.env.getGlobalTransactionMgr().recheckChangelogCommits(events.table, events.check))
                .thenReturn(ChangelogWritePlan.CommitStatus.CHANGED);
        Assertions.assertNull(current.prepareActivation());
    }

    @Test
    void detachedActivationRejectsCommitBetweenPreflightAndSerializationReturn() throws Exception {
        QuietPass quiet = new QuietPass();
        var pass = quiet.observe();
        var txns = quiet.env.getGlobalTransactionMgr();
        Mockito.when(txns.recheckChangelogCommits(quiet.table, quiet.check))
                .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED, ChangelogWritePlan.CommitStatus.CHANGED);
        Assertions.assertNull(pass.prepareActivation());
        Assertions.assertNull(pass.prepareActivation());
        Assertions.assertFalse(quiet.table.hasChangelog());
    }

    @Test
    void detachedActivationExpiresOnCommitEvenWithoutVisibleVersionChange() throws Exception {
        QuietPass quiet = new QuietPass();
        var prepared = quiet.observe().prepareActivation();
        Assertions.assertNotNull(prepared);
        Mockito.when(quiet.env.getGlobalTransactionMgr().recheckChangelogCommits(quiet.table, quiet.check))
                .thenReturn(ChangelogWritePlan.CommitStatus.CHANGED);
        quiet.table.writeLock();
        try {
            Assertions.assertNull(prepared.takeForReplay());
            Mockito.when(quiet.env.getGlobalTransactionMgr().recheckChangelogCommits(quiet.table, quiet.check))
                    .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
            Assertions.assertNull(prepared.takeForReplay());
        } finally {
            quiet.table.writeUnlock();
        }
        Assertions.assertFalse(quiet.table.hasChangelog());
    }

    @Test
    void queuedWriterCompletionMeansTheNextNonblockingProbeCanRun() throws Exception {
        var table = Mockito.spy(existingTable());
        var writer = new CompletableFuture<Void>();
        var signalledBeforeUnlock = new CompletableFuture<Boolean>();
        Mockito.doAnswer(call -> {
            signalledBeforeUnlock.complete(writer.isDone());
            return call.callRealMethod();
        }).when(table).writeUnlock();
        table.readLock();
        try {
            queueWriter(table, writer);
        } finally {
            table.readUnlock();
        }
        writer.get(5, TimeUnit.SECONDS);
        Assertions.assertFalse(signalledBeforeUnlock.get(5, TimeUnit.SECONDS));
        Assertions.assertTrue(table.tryReadLock(0, TimeUnit.MILLISECONDS));
        table.readUnlock();
    }

    @Test
    void cutSamplingYieldsToWritersBeforeFreezingOrSending() throws Exception {
        checkSamplingYields(false);
    }

    @Test
    void firstDescriptorPrecedesTheDurableCut() throws Exception {
        var table = Mockito.spy(existingTable());
        var quiet = new QuietPass(table);
        var observed = new AtomicReference<ChangelogSwitchInfo>();
        Mockito.doAnswer(call -> {
            observed.compareAndSet(null, table.getChangelogSwitchIntent());
            return call.callRealMethod();
        }).when(table).getBaseSchema(true);
        var pass = quiet.observe();
        Assertions.assertTrue(observed.get().isAwaitingCut());
        var persisted = quiet.journal.get(2).getFrozenCut();
        Assertions.assertEquals(persisted.getLowerBound(), pass.job.getFrozenCut().getLowerBound());
        Assertions.assertEquals(persisted.getCommitted(), pass.job.getFrozenCut().getCommitted());
        Assertions.assertTrue(pass.job.hasValidFrozenCut());
        Assertions.assertEquals(4, quiet.replies.size());
        Assertions.assertNotNull(pass.prepareActivation());
    }

    @Test
    void queuedWriterDuringDescriptorBuildLeavesCutUnfrozen() throws Exception {
        var table = Mockito.spy(existingTable());
        var quiet = new QuietPass(table);
        var ready = table.getChangelogSwitchIntent();
        var writer = new CompletableFuture<Void>();
        var reads = new AtomicLong();
        Mockito.doAnswer(call -> {
            if (reads.incrementAndGet() == 1) {
                queueWriter(table, writer);
            }
            return call.callRealMethod();
        }).when(table).getBaseSchema(true);
        Assertions.assertNull(ChangelogPreparation.resume(quiet.env, table, quiet));
        writer.get(5, TimeUnit.SECONDS);
        Assertions.assertSame(ready, table.getChangelogSwitchIntent());
        Assertions.assertTrue(ready.isAwaitingCut());
        Assertions.assertEquals(2, quiet.journal.size());
        Assertions.assertTrue(quiet.replies.isEmpty());
        Mockito.verify(quiet.env.getTSOService(), Mockito.never()).tryChangelogLowerBound(quiet.env);
        Assertions.assertNotNull(quiet.observe().prepareActivation());
    }

    @Test
    void writerGenerationChangeDuringDescriptorBuildDefersTheCut() throws Exception {
        var table = Mockito.spy(existingTable());
        var quiet = new QuietPass(table);
        var ready = table.getChangelogSwitchIntent();
        var manager = quiet.env.getGlobalTransactionMgr();
        var reads = new AtomicLong();
        Mockito.when(quiet.check.canFreeze(ready, manager)).thenAnswer(call -> reads.get() == 0);
        Mockito.doAnswer(call -> {
            reads.incrementAndGet();
            return call.callRealMethod();
        }).when(table).getBaseSchema(true);
        Assertions.assertNull(ChangelogPreparation.resume(quiet.env, table, quiet));
        Assertions.assertTrue(reads.get() > 0);
        Assertions.assertSame(ready, table.getChangelogSwitchIntent());
        Assertions.assertEquals(2, quiet.journal.size());
        Assertions.assertTrue(quiet.replies.isEmpty());
        Mockito.verify(quiet.env.getTSOService(), Mockito.never()).tryChangelogLowerBound(quiet.env);
        Mockito.when(quiet.check.canFreeze(ready, manager)).thenReturn(true);
        Assertions.assertNotNull(quiet.observe().prepareActivation());
    }

    @Test
    void firstPartitionQueueKeepsOnlyThePreviousPrivateCursor() throws Exception {
        interruptPostRpcSample(1, "resume");
    }

    @Test
    void lastPartitionQueueKeepsOnlyThePreviousPrivateCursor() throws Exception {
        interruptPostRpcSample(2, "resume");
    }

    @Test
    void postRpcQueueStillNeedsTheLastDerivedReply() throws Exception {
        interruptPostRpcSample(1, "lost");
    }

    @Test
    void postRpcQueueRetainsAnUnfinishedPositionWithoutAdvancingIt() throws Exception {
        interruptPostRpcSample(2, "unfinished");
    }

    @Test
    void postRpcQueueCannotRetainAnEarlierTerm() throws Exception {
        interruptPostRpcSample(1, "term");
    }

    @Test
    void postRpcQueueCannotRetainAnUnpinnedCursor() throws Exception {
        interruptPostRpcSample(2, "moved");
    }

    @Test
    void postRpcQueueCannotRestoreAnAdmissionProof() throws Exception {
        interruptPostRpcSample(1, "admission");
    }

    @Test
    void postRpcQueueFollowsNewTailAfterFirstPartition() throws Exception {
        interruptPostRpcSample(1, "advance");
    }

    @Test
    void postRpcQueueBeforeLastUnlockStillNeedsEveryReplica() throws Exception {
        interruptPostRpcSample(2, "advanceLost");
    }

    private void interruptPostRpcSample(int at, String mode) throws Exception {
        EventPass pass;
        boolean unfinished = mode.equals("unfinished");
        if (unfinished) {
            pass = new EventPass(List.of(), false, false, Mockito.spy(existingTable()));
            populateTwoPages(pass);
            pass.run(128);
        } else {
            pass = completedPrivateRange();
            if (mode.equals("admission")) {
                pass.run(0);
                Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
            }
        }
        var previous = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(!unfinished, previous.cursor.isComplete());
        var table = pass.table;
        long epoch = pass.env.getEpoch();
        var writer = new CompletableFuture<Void>();
        var owner = Thread.currentThread();
        var visited = new AtomicLong();
        pass.calls.clear();
        pass.starts.clear();
        pass.prefixes = 0;
        pass.reads = 0;
        Mockito.doAnswer(call -> {
            Object through = call.callRealMethod();
            if (pass.prefixes == 2 && visited.incrementAndGet() == at) {
                queueWriter(table, writer);
            }
            return through;
        }).when(table).getBaseOnlyThrough(Mockito.anyLong(), Mockito.anyLong());
        Mockito.doAnswer(call -> {
            call.callRealMethod();
            // Join only in this test, after releasing the real lock. There must
            // be no remaining waiter when recovery decides what to retain.
            if (Thread.currentThread() == owner && visited.get() == at) {
                writer.get(5, TimeUnit.SECONDS);
                if (mode.equals("term")) {
                    Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
                }
                if (mode.equals("moved")) {
                    pass.endpoint = () -> false;
                }
            }
            return null;
        }).when(table).readUnlock();
        pass.recovery.schedule(pass.env, Runnable::run, pass, Long.MAX_VALUE);
        Assertions.assertTrue(writer.isDone());
        Assertions.assertEquals(at, visited.get());
        Assertions.assertEquals(2, pass.prefixes);
        Assertions.assertTrue(pass.calls.isEmpty());
        Assertions.assertFalse(table.hasChangelogLockWaiters());
        Assertions.assertFalse(table.isWriteLocked());
        Assertions.assertEquals(3, pass.journal.size());
        Assertions.assertFalse(table.hasChangelog());
        var saved = pass.recovery.lastObservation(pass.job);
        if (mode.equals("term") || mode.equals("moved") || mode.equals("admission")) {
            Assertions.assertNull(saved);
            return;
        }
        Assertions.assertSame(previous, saved, "queued writer erased prior position after prefix RPCs");
        Assertions.assertNull(saved.prepareActivation());
        if (mode.equals("advance") || mode.equals("advanceLost")) {
            verifyTailAfterYield(pass, saved, mode.equals("advanceLost"));
            return;
        }
        pass.starts.clear();
        if (unfinished) {
            pass.run(2);
            Assertions.assertEquals(saved.cursor.getAfter(), pass.starts.get(0));
            Assertions.assertEquals(4, pass.calls.size());
            Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        } else if (mode.equals("lost")) {
            pass.loseReplyAt = 6;
            pass.run(0);
            Assertions.assertEquals(6, pass.calls.size());
            Assertions.assertNull(pass.recovery.lastObservation(pass.job).prepareActivation());
            pass.loseReplyAt = 0;
        }
        pass.run(0);
        Assertions.assertEquals(2, pass.prefixes);
        Assertions.assertEquals(unfinished ? 262 : 6, pass.calls.size());
        Assertions.assertEquals(unfinished ? 524 : 12, pass.reads);
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void postRpcSamplingYieldsToWritersAndRequiresFreshReceipts() throws Exception {
        checkSamplingYields(true);
    }

    private void checkSamplingYields(boolean afterRpc) throws Exception {
        var table = Mockito.spy(existingTable());
        var quiet = new QuietPass(table);
        List<ChangelogSwitchInfo> observed = new ArrayList<>();
        AtomicLong checked = new AtomicLong();
        var writer = new CompletableFuture<Void>();
        Mockito.doAnswer(call -> {
            Object through = call.callRealMethod();
            if ((!afterRpc || !quiet.replies.isEmpty()) && checked.incrementAndGet() == 1) {
                observed.add(table.getChangelogSwitchIntent());
                queueWriter(table, writer);
            }
            return through;
        }).when(table).getBaseOnlyThrough(Mockito.anyLong(), Mockito.anyLong());
        var interrupted = ChangelogPreparation.resume(quiet.env, table, quiet);
        writer.get(5, TimeUnit.SECONDS);
        Assertions.assertEquals(1, checked.get());
        Assertions.assertNull(interrupted);
        Assertions.assertEquals(afterRpc ? 3 : 2, quiet.journal.size());
        Assertions.assertEquals(afterRpc ? 4 : 0, quiet.replies.size());
        Assertions.assertSame(observed.get(0), table.getChangelogSwitchIntent());
        Assertions.assertEquals(ChangelogSwitchInfo.State.PREPARED, observed.get(0).getState());
        Assertions.assertEquals(quiet.journal.get(1).getJobId(), observed.get(0).getJobId());
        Assertions.assertEquals(!afterRpc, table.getChangelogSwitchIntent().isAwaitingCut());
        Assertions.assertFalse(table.hasChangelog());
        Assertions.assertNotNull(quiet.observe().prepareActivation());
        Assertions.assertEquals(4, quiet.replies.size());
    }

    @Test
    void activationStopsVersionChecksWhenAWriterQueues() throws Exception {
        var table = Mockito.spy(existingTable());
        var quiet = new QuietPass(table);
        var prepared = quiet.observe().prepareActivation();
        Assertions.assertNotNull(prepared);
        AtomicLong checked = new AtomicLong();
        var writer = new CompletableFuture<Void>();
        Mockito.doAnswer(call -> {
            Object through = call.callRealMethod();
            if (checked.incrementAndGet() == 1) {
                queueWriter(table, writer);
            }
            return through;
        }).when(table).getBaseOnlyThrough(Mockito.anyLong(), Mockito.anyLong());
        table.writeLock();
        try {
            Assertions.assertNull(prepared.takeForReplay());
        } finally {
            table.writeUnlock();
        }
        writer.get(5, TimeUnit.SECONDS);
        Assertions.assertEquals(1, checked.get());
        Assertions.assertFalse(table.hasChangelog());
        Assertions.assertEquals(3, quiet.journal.size());
    }

    @Test
    void detachedActivationRejectsNewVersionLostPinOrLeaderChange() throws Exception {
        for (int i = 0; i < 3; i++) {
            QuietPass quiet = new QuietPass();
            var prepared = quiet.observe().prepareActivation();
            Assertions.assertNotNull(prepared);
            if (i == 0) {
                commitBase(quiet.table, 4, 41);
                quiet.table.getPartition(4).setVisibleVersionAndTime(41, 123457);
            } else if (i == 1) {
                quiet.pinned = false;
            } else {
                long nextEpoch = quiet.env.getEpoch() + 1;
                Mockito.when(quiet.env.getEpoch()).thenReturn(nextEpoch);
            }
            quiet.table.writeLock();
            try {
                Assertions.assertNull(prepared.takeForReplay());
            } finally {
                quiet.table.writeUnlock();
            }
            Assertions.assertFalse(quiet.table.hasChangelog());
        }
    }

    @Test
    void queueCannotAcceptFirstEndpointReplacedDuringFinalCheck() throws Exception {
        changeEndpointDuringOrder(0);
    }

    @Test
    void queueCannotAcceptMiddleEndpointReplacedDuringFinalCheck() throws Exception {
        changeEndpointDuringOrder(2);
    }

    private void changeEndpointDuringOrder(int replace) throws Exception {
        var quiet = new QuietPass();
        var sample = quiet.observe();
        var prepared = sample.prepareActivation();
        Assertions.assertNotNull(prepared);
        Assertions.assertEquals(4, sample.pinned.size());
        var checked = new ArrayList<Long>();
        quiet.current = id -> {
            Assertions.assertTrue(quiet.table.isWriteLockHeldByCurrentThread());
            checked.add(id);
            // While reading the last endpoint an earlier disk generation changes.
            return checked.size() < 4 || id != checked.get(replace);
        };
        var queue = new ArrayBlockingQueue<EditLog.EditLogItem>(2);
        Assertions.assertNull(prepared.tryOrder(queue), "ordered a replaced endpoint");
        Assertions.assertEquals(4, new HashSet<>(checked.subList(0, 4)).size());
        Assertions.assertEquals(checked.get(replace), checked.get(checked.size() - 1));
        Assertions.assertNull(prepared.tryOrder(queue));
        Assertions.assertFalse(quiet.table.hasChangelog());
        quiet.current = id -> true;
        var fresh = quiet.observe().prepareActivation();
        Assertions.assertNotNull(fresh);
        Assertions.assertNotNull(fresh.tryOrder(queue));
    }

    @Test
    void activationYieldsToWriterDuringEndpointRecheck() throws Exception {
        var quiet = new QuietPass();
        var prepared = quiet.observe().prepareActivation();
        Assertions.assertNotNull(prepared);
        var writer = new CompletableFuture<Void>();
        AtomicLong checked = new AtomicLong();
        quiet.current = id -> {
            if (checked.incrementAndGet() == 5) {
                queueWriter(quiet.table, writer, () -> commitBase(quiet.table, 4, 41));
            }
            return true;
        };
        var queue = new ArrayBlockingQueue<EditLog.EditLogItem>(1);
        Assertions.assertNull(prepared.tryOrder(queue));
        writer.get(5, TimeUnit.SECONDS);
        Assertions.assertEquals(5, checked.get());
        Assertions.assertEquals(41, quiet.table.getPartition(4).getCommittedVersion());
        Assertions.assertFalse(quiet.table.hasChangelog());
        Assertions.assertEquals(3, quiet.journal.size());
    }

    @Test
    void quietActivationReservesExactlyOneDetachedPositionWithoutInstalling() throws Exception {
        EventPass events = new EventPass();
        var prepared = events.observe().prepareActivation();
        var queue = new ArrayBlockingQueue<EditLog.EditLogItem>(2);
        var accepted = prepared.tryOrder(queue);
        Assertions.assertNotNull(accepted);
        Assertions.assertSame(accepted, queue.remove());
        Assertions.assertNull(prepared.tryOrder(queue));
        Assertions.assertTrue(queue.isEmpty());
        Assertions.assertFalse(events.table.hasChangelog());
        Assertions.assertFalse(events.table.isWriteLockHeldByCurrentThread());
    }

    @Test
    void decodedInspectionSchemaIsLocalToTheExactPreparedOwner() throws Exception {
        var pass = new EventPass();
        var templates = new ChangelogInspection.Templates(pass.job);
        var pair = pass.job.getPlacement().getPairs().get(409L);
        var first = templates.resolve(pass.job, 409L, pair);
        Assertions.assertNotNull(first);
        Assertions.assertSame(first, templates.resolve(pass.job, 409L, pair));
        Assertions.assertNull(templates.resolve(pass.job, 410L, pair));
        var replay = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(pass.job), ChangelogSwitchInfo.class);
        Assertions.assertNull(templates.resolve(replay, 409L, pair));
        var another = new ChangelogInspection.Templates(pass.job);
        Assertions.assertNotSame(first, another.resolve(pass.job, 409L, pair));
    }

    @Test
    void reusedInspectionSchemaStillBuildsIndependentRequestsAndChecksEveryPlan() throws Exception {
        var pass = new EventPass();
        var templates = new ChangelogInspection.Templates(pass.job);
        var pair = pass.job.getPlacement().getPairs().get(409L);
        var plan = pass.first.getProbe().toThrift();
        var original = ChangelogInspection.request(pass.job, 73L, plan, 409L, pair);
        Assertions.assertNotNull(original);
        var request = ChangelogInspection.request(pass.job, 73L, plan.deepCopy(), 409L, pair, templates);
        Assertions.assertEquals(original, request);
        request.setVisibleVersion(42).setBaseOnly(true).setSchemaHash(-1);
        request.getPlan().setWriteTxnId(99L);
        Assertions.assertEquals(original, ChangelogInspection.request(pass.job, 73L, plan, 409L, pair, templates));
        Assertions.assertNull(ChangelogInspection.request(pass.job, 74L, plan, 409L, pair, templates));
        Assertions.assertNull(ChangelogInspection.request(pass.job, 73L, request.getPlan(), 409L, pair, templates));
        var changed = plan.deepCopy().setTargetPeriodId(plan.getTargetPeriodId() + 1);
        Assertions.assertNull(ChangelogInspection.request(pass.job, 73L, changed, 409L, pair, templates));
        var next = plan.deepCopy().setWriteTxnId(74L);
        Assertions.assertEquals(ChangelogInspection.request(pass.job, 74L, next, 409L, pair),
                ChangelogInspection.request(pass.job, 74L, next, 409L, pair, templates));
    }

    @Test
    @SuppressWarnings("unchecked")
    void installedSourceReadRequiresFreshBindingAndTheRetainedOldSink() throws Exception {
        var events = new EventPass();
        var table = events.table;
        var state = beforeSwitch(events, 87);
        var decision = events.observe().activation;
        var env = events.env;
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        var old = ChangelogPreparation.client(env, pool).bind(table, events.job);
        Assertions.assertTrue(replayActivation(table, decision));
        Assertions.assertTrue(ChangelogSourceFixture.reportAfterSwitch(state, table, 4));
        ChangelogSourceFixture.publish(state, 2, 4, 44, 502);
        var replay = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(state), TransactionState.class);
        Mockito.when(env.getGlobalTransactionMgr().getTransactionState(1L, 87L)).thenReturn(replay);
        var job = table.captureChangelogActivation(decision.getPeriodId()).getPrepared();
        var source = ChangelogSourceFixture.retained(replay, job);
        var pair = job.getPlacement().getPairs().get(409L);
        var read = ChangelogInspection.request(job, 87, source.getProbe().toThrift(), 409L, pair)
                .setVisibleVersion(44).setCommitTso(502);
        var sender = ChangelogPreparation.client(env, pool).bind(table, job);
        var node = cleanupBackend(9L, 11L);
        var cluster = Mockito.mock(SystemInfoService.class);
        Mockito.when(cluster.getBackend(9L)).thenReturn(node);
        Mockito.when(env.getClusterInfo()).thenReturn(cluster);
        var client = Mockito.mock(BackendService.Client.class);
        Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class))).thenReturn(client);
        var peer = new TNetworkAddress(node.getHost(), 50301);
        List<TChangelogReplicaLookup> calls = new ArrayList<>();
        Mockito.when(client.inspectChangelogWrite(Mockito.any())).thenAnswer(call -> {
            Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            table.writeUnlock();
            TChangelogInspectRequest wire = call.getArgument(0);
            var ask = wire.getDispatch();
            calls.add(ask.deepCopy());
            var answer = ChangelogPreparation.lookupEvidence(peer, ask);
            Assertions.assertEquals(wire, answer.getInspection());
            Assertions.assertFalse(answer.isSetDerivation());
            Assertions.assertFalse(ChangelogPreparation.lookupEvidence(peer, ask).isSetInspection());
            return sourceReply(read);
        });
        var partition = table.getPartition(4);
        Assertions.assertThrows(TException.class, () -> sender.inspect(read));
        partition.setNextVersion(45);
        partition.setVisibleVersionAndTime(44, 123459);
        Assertions.assertThrows(TException.class, () -> old.inspect(read));
        Assertions.assertThrows(TException.class, () -> sender.inspect(read.deepCopy().setCommitTso(503)));
        Assertions.assertThrows(TException.class, () -> sender.inspect(read.deepCopy().setVisibleVersion(43)));
        var privateRead = read.deepCopy().setBaseOnly(true);
        privateRead.unsetCommitTso();
        Assertions.assertThrows(TException.class, () -> sender.inspect(privateRead));
        Assertions.assertThrows(TException.class, () -> sender.derive(new TChangelogDeriveRequest()
                .setSource(sourceReply(privateRead)).setLowerBound(500).setEventTso(502).setPrefixVersion(43)));
        Assertions.assertTrue(calls.isEmpty());
        Assertions.assertTrue(ChangelogInspection.matches(read, Assertions.assertDoesNotThrow(
                () -> sender.inspect(read))));
        Assertions.assertEquals(1, calls.size());
        Assertions.assertFalse(read.isSetDispatch());
        Mockito.verify(client, Mockito.never()).deriveChangelogEvents(Mockito.any());
        var child = partition.getIndex(decision.getCompanionIndexId()).getTablet(pair.getCompanionId())
                .getReplicaByBackendId(9);
        Assertions.assertEquals(43, child.getVersion());
        child.setPathHash(999);
        Assertions.assertThrows(TException.class, () -> sender.inspect(read));
        child.setPathHash(309);
        Mockito.when(env.getGlobalTransactionMgr().getTransactionState(1L, 87L)).thenReturn(null);
        Assertions.assertThrows(TException.class, () -> sender.inspect(read));
        Assertions.assertEquals(1, calls.size());
    }

    @Test
    @SuppressWarnings("unchecked")
    void installedReadDiscardsReplyOnSourceReplacementAndRereadsAfterReplay() throws Exception {
        var events = new EventPass();
        var table = events.table;
        var state = beforeSwitch(events, 88);
        var decision = events.observe().activation;
        Assertions.assertTrue(replayActivation(table, decision));
        Assertions.assertTrue(ChangelogSourceFixture.reportAfterSwitch(state, table, 4));
        ChangelogSourceFixture.publish(state, 2, 4, 44, 502);
        var copy = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(state), TransactionState.class);
        var job = table.captureChangelogActivation(decision.getPeriodId()).getPrepared();
        var env = events.env;
        var txns = env.getGlobalTransactionMgr();
        Mockito.when(txns.getTransactionState(1L, 88L)).thenReturn(state);
        var plan = ChangelogSourceFixture.retained(state, job).getProbe().toThrift();
        var pair = job.getPlacement().getPairs().get(410L);
        var read = ChangelogInspection.request(job, 88, plan, 410L, pair).setVisibleVersion(44).setCommitTso(502);
        table.getPartition(4).setNextVersion(45);
        table.getPartition(4).setVisibleVersionAndTime(44, 123459);
        var node = cleanupBackend(10L, 12L);
        var cluster = Mockito.mock(SystemInfoService.class);
        Mockito.when(cluster.getBackend(10L)).thenReturn(node);
        Mockito.when(env.getClusterInfo()).thenReturn(cluster);
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        var client = Mockito.mock(BackendService.Client.class);
        Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class))).thenReturn(client);
        var sender = ChangelogPreparation.client(env, pool).bind(table, job);
        var peer = new TNetworkAddress(node.getHost(), 50302);
        List<TChangelogReplicaLookup> calls = new ArrayList<>();
        Mockito.when(client.inspectChangelogWrite(Mockito.any())).thenAnswer(call -> {
            TChangelogInspectRequest wire = call.getArgument(0);
            var ask = wire.getDispatch();
            calls.add(ask.deepCopy());
            Assertions.assertEquals(wire, ChangelogPreparation.lookupEvidence(peer, ask).getInspection());
            if (calls.size() == 1) {
                Mockito.when(txns.getTransactionState(1L, 88L)).thenReturn(copy);
            }
            return sourceReply(read);
        });
        Assertions.assertThrows(TException.class, () -> sender.inspect(read));
        Assertions.assertEquals(1, calls.size(), "missing initial installed read");
        Assertions.assertTrue(ChangelogInspection.matches(read, sender.inspect(read)));
        Assertions.assertEquals(2, calls.size());
        Assertions.assertNotEquals(calls.get(0), calls.get(1));
        Mockito.when(env.getEpoch()).thenReturn(8L);
        Assertions.assertThrows(TException.class, () -> sender.inspect(read));
        Assertions.assertEquals(2, calls.size());
        Assertions.assertTrue(ChangelogInspection.matches(read,
                ChangelogPreparation.client(env, pool).bind(table, job).inspect(read)));
        Assertions.assertEquals(3, calls.size());
    }

    private final class InstalledRecovery {
        final EventPass events;
        final OlapTable table;
        final Env env;
        final ChangelogSwitchInfo job;
        final TransactionState retained;
        final ChangelogPreparation.Recovery recovery;
        final List<Long> reads = new ArrayList<>();
        final List<Long> publishes = new ArrayList<>();
        final List<Long> deliveries = new ArrayList<>();
        final Map<Long, Backend> nodes = new HashMap<>();
        boolean acknowledge;
        boolean duplicate;
        int lostDelivery;
        Runnable beforeGrant = () -> {};
        int loseAt;
        boolean alias;
        Runnable afterRead = () -> {};

        InstalledRecovery() throws Exception {
            this(false);
        }

        boolean reported;
        boolean declined;
        boolean uncertain;
        final Map<Long, TransactionState> states = new HashMap<>();

        InstalledRecovery(boolean split) throws Exception {
            this(split, false);
        }

        void reportSecondPartition() {
            var child = table.getPartition(5).getIndex(job.getPlacement().getIndexId());
            for (var replica : child.getTablets().get(0).getReplicas()) {
                replica.updateVersion(52);
            }
            reported = true;
        }

        InstalledRecovery(boolean split, boolean racingReport) throws Exception {
            this(split, racingReport, new EventPass());
        }

        @SuppressWarnings("unchecked")
        InstalledRecovery(boolean split, boolean racingReport, EventPass events) throws Exception {
            this(split, racingReport, events, false);
        }

        @SuppressWarnings("unchecked")
        InstalledRecovery(boolean split, boolean racingReport, EventPass events, boolean delayed) throws Exception {
            this(split, racingReport, events, delayed ? 1 : 0);
        }

        InstalledRecovery(boolean split, boolean racingReport, EventPass events, int prior) throws Exception {
            boolean delayed = prior > 0;
            this.events = events;
            env = events.env;
            table = events.table;
            var state = beforeSwitch(events, 98);
            var decision = events.observe().activation;
            Assertions.assertTrue(replayActivation(table, decision));
            var versions = delayed ? Map.of(4L, 44L + prior, 5L, 52L + prior)
                    : split ? Map.of(4L, 44L, 5L, 52L) : Map.of(4L, 44L);
            Assertions.assertTrue(ChangelogSourceFixture.reportAfterSwitch(state, table, versions.keySet()));
            ChangelogSourceFixture.publish(state, 2, versions, 502 + prior);
            retained = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(state), TransactionState.class);
            job = table.captureChangelogActivation(decision.getPeriodId()).getPrepared();
            var part = table.getPartition(4);
            part.setNextVersion(45);
            part.setVisibleVersionAndTime(44, 123462, 502);
            if (split) {
                var other = table.getPartition(5);
                other.setNextVersion(53);
                other.setVisibleVersionAndTime(52, 123462, 502);
                if (!racingReport) {
                    reportSecondPartition();
                }
            }
            if (delayed) {
                part.setNextVersion(45 + prior);
                part.setVisibleVersionAndTime(44 + prior, 123462, 502 + prior);
                var other = table.getPartition(5);
                other.setNextVersion(53 + prior);
                other.setVisibleVersionAndTime(52 + prior, 123462, 502 + prior);
                states.put(98L, retained);
            }
            var txns = env.getGlobalTransactionMgr();
            Mockito.when(txns.getTransactionState(1L, 98L)).thenReturn(retained);
            Mockito.doAnswer(call -> {
                Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                table.writeUnlock();
                ChangelogSourceWindow cursor = call.getArgument(1);
                if (delayed) {
                    Assertions.assertEquals(Map.of(4L, 43L, 5L, 51L), cursor.getAfter());
                    return ChangelogSourceFixture.inspectRetained(job, cursor, states);
                }
                Assertions.assertEquals(Map.of(4L, 43L, 5L, reported ? 52L : 51L), cursor.getAfter());
                Assertions.assertEquals(Map.of(4L, 44L, 5L, split ? 52L : 51L), cursor.getUpper());
                return ChangelogSourceFixture.readRetained(job, cursor, retained);
            }).when(txns).readChangelogWindow(Mockito.same(job), Mockito.any());
            var cluster = Mockito.mock(SystemInfoService.class);
            nodes.put(9L, cleanupBackend(9L, 11L));
            nodes.put(10L, cleanupBackend(10L, 12L));
            Mockito.when(cluster.getBackend(Mockito.anyLong())).thenAnswer(call -> nodes.get(call.getArgument(0)));
            Mockito.when(env.getClusterInfo()).thenReturn(cluster);
            GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
            var client = Mockito.mock(BackendService.Client.class);
            Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class))).thenReturn(client);
            Mockito.when(client.switchChangelogPair(Mockito.any())).thenAnswer(call -> {
                TChangelogPairRequest op = call.getArgument(0);
                Assertions.assertEquals(TChangelogPairAction.PUBLISH, op.getAction());
                long id = op.getBaseReplicaId();
                var node = nodes.get(job.getPlacement().getPairs().get(id).getBackendId());
                var ask = new TChangelogReplicaLookup().setDispatchId(op.getDispatchId())
                        .setBaseReplicaId(id).setProcessEpoch(node.getProcessEpoch())
                        .setLeaderEpoch(op.getLeaderEpoch()).setBackendId(node.getId()).setPathHash(op.getPathHash());
                var peer = new TNetworkAddress(node.getHost(), 50303);
                Assertions.assertTrue(ChangelogPublish.lookupDispatched(peer, ask).isSetActivationVersion());
                publishes.add(id);
                if (uncertain && publishes.size() == 1) {
                    throw new TException("lost publication reply");
                }
                return new TStatus(declined ? TStatusCode.ABORTED : TStatusCode.OK);
            });
            Mockito.when(client.inspectChangelogWrite(Mockito.any())).thenAnswer(call -> {
                Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                table.writeUnlock();
                TChangelogInspectRequest wire = call.getArgument(0);
                var node = nodes.get(wire.getBackendId());
                var peer = new TNetworkAddress(node.getHost(), 50304);
                var grant = ChangelogPreparation.lookupEvidence(peer, wire.getDispatch());
                Assertions.assertEquals(wire, grant.getInspection());
                Assertions.assertEquals(versions.get(wire.getPartitionId()).longValue(), wire.getVisibleVersion());
                Assertions.assertEquals(502 + prior, wire.getCommitTso());
                Assertions.assertFalse(wire.isSetBaseOnly());
                long id = wire.getBaseReplicaId();
                reads.add(id);
                if (reads.size() == loseAt) {
                    throw new TException("lost installed source reply");
                }
                var clean = wire.deepCopy();
                clean.unsetDispatch();
                var result = sourceReply(clean).setBaseUid(new TUniqueId(1, id))
                        .setCompanionUid(new TUniqueId(2, id)).setRowsetId("visible-" + (alias ? 0 : id));
                afterRead.run();
                return result;
            });
            Mockito.when(client.deriveChangelogEvents(Mockito.any())).thenAnswer(call -> {
                int replicas = split ? 4 : 2;
                Assertions.assertEquals(racingReport ? 2 * replicas : replicas, reads.size());
                Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                table.writeUnlock();
                TChangelogDeriveRequest wire = call.getArgument(0);
                var read = wire.getSource().getObserved();
                Assertions.assertFalse(read.isSetDispatch());
                Assertions.assertFalse(read.isSetBaseOnly());
                Assertions.assertEquals(502 + prior, wire.getEventTso());
                Assertions.assertEquals(read.getPartitionId() == 4 ? 43 : 51, wire.getPrefixVersion());
                Assertions.assertEquals(decision.getStartTso(), wire.getLowerBound());
                var node = nodes.get(read.getBackendId());
                var peer = new TNetworkAddress(node.getHost(), 50304);
                beforeGrant.run();
                var grant = ChangelogPreparation.lookupEvidence(peer, wire.getDispatch());
                if (!grant.isSetDerivation()) {
                    return new TChangelogDeriveResult().setStatus(new TStatus(TStatusCode.ABORTED));
                }
                Assertions.assertTrue(grant.isSetInstalled());
                Assertions.assertEquals(wire, grant.getDerivation());
                Assertions.assertEquals(node.getProcessEpoch(), grant.getInstalled().getProcessEpoch());
                Assertions.assertEquals(read.getBaseReplicaId(), grant.getInstalled().getBaseReplicaId());
                Assertions.assertEquals(wire.getPrefixVersion(), grant.getInstalled().getCommitted());
                Assertions.assertEquals(wire.getLowerBound(), grant.getInstalled().getStartTso());
                Assertions.assertFalse(ChangelogPreparation.lookupEvidence(peer, wire.getDispatch())
                        .isSetInstalled());
                deliveries.add(read.getBaseReplicaId());
                if (!acknowledge || deliveries.size() == lostDelivery) {
                    throw new TException("lost event receipt");
                }
                var clean = wire.deepCopy();
                clean.unsetDispatch();
                return new TChangelogDeriveResult().setStatus(new TStatus(TStatusCode.OK)).setObserved(clean)
                        .setEventRowsetId("event-" + (duplicate ? 0 : read.getBaseReplicaId())).setEventRows(0);
            });
            recovery = new ChangelogPreparation.Recovery(() -> pool);
        }

        String visit() {
            recovery.schedule(env, Runnable::run, (be, op) -> Assertions.fail("unexpected preparation"));
            Assertions.assertEquals(4, publishes.stream().distinct().count());
            Assertions.assertEquals(2, reads.size(), "installed recovery skipped staged replicas");
            Assertions.assertEquals(Set.of(409L, 410L), Set.copyOf(reads));
            reads.clear();
            var index = table.getPartition(4).getIndex(job.getPlacement().getIndexId());
            for (var replica : index.getTablets().get(0).getReplicas()) {
                Assertions.assertEquals(43, replica.getVersion());
            }
            return recovery.lastPass(job);
        }
    }

    @Test
    void firstEventNeedsAnIndependentSecondVisit() throws Exception {
        verifyFirstOffer("ok");
    }

    @Test
    void firstEventCannotFollowLostSecondRead() throws Exception {
        verifyFirstOffer("lost");
    }

    @Test
    void firstEventCannotUseAnExpiredNativeCommit() throws Exception {
        verifyFirstOffer("expired");
    }

    @Test
    void firstEventStopsAfterLostReceipt() throws Exception {
        verifyFirstOffer("reply");
    }

    @Test
    void firstEventRechecksNativeSiblingAfterEveryGrant() throws Exception {
        verifyFirstOffer("next");
    }

    @Test
    void firstEventStopsOnDuplicateReceipt() throws Exception {
        verifyFirstOffer("alias");
    }

    @Test
    void firstEventCannotUseAChangedLeader() throws Exception {
        verifyFirstOffer("term");
    }

    @Test
    void firstEventCannotInferApprovalFromOneInspection() throws Exception {
        verifyFirstOffer("gap");
    }

    private void verifyFirstOffer(String mode) throws Exception {
        var pass = new InstalledRecovery(true, true, new EventPass(), true);
        pass.declined = true;
        pass.acknowledge = true;
        var nativeWrite = writer(101L);
        nativeWrite.registerWriteSchema(101L, TxnWriteSchemaSnapshot.capture(pass.table, false));
        nativeWrite.refreshLoadedTableIndexesAfterVisible(pass.table);
        ChangelogSourceFixture.publish(nativeWrite, 2, Map.of(4L, 44L, 5L, 52L), 502);
        pass.states.put(101L, nativeWrite);
        Runnable visit = () -> pass.recovery.schedule(pass.env, Runnable::run,
                (be, op) -> Assertions.fail("unexpected preparation"));
        visit.run();
        Assertions.assertEquals(4, pass.reads.size());
        Assertions.assertTrue(pass.deliveries.isEmpty());
        pass.loseAt = mode.equals("lost") || mode.equals("gap") ? 8 : 0;
        pass.lostDelivery = mode.equals("reply") ? 1 : 0;
        pass.duplicate = mode.equals("alias");
        pass.afterRead = () -> {
            if (pass.reads.size() == 8 && mode.equals("expired")) {
                pass.states.remove(101L);
            }
        };
        pass.beforeGrant = () -> {
            if (mode.equals("next")) {
                pass.states.remove(101L);
            } else if (mode.equals("term")) {
                Mockito.when(pass.env.getEpoch()).thenReturn(19L);
            }
        };
        visit.run();
        Assertions.assertEquals(8, pass.reads.size());
        Assertions.assertEquals(8, pass.publishes.size());
        if (mode.equals("ok")) {
            Assertions.assertEquals(4, pass.deliveries.size(), "second visit missed independently granted event");
            Assertions.assertEquals(Set.copyOf(pass.reads), Set.copyOf(pass.deliveries));
            Assertions.assertTrue(pass.recovery.lastPass(pass.job).contains("event publication unconfirmed"));
        } else if (mode.equals("reply") || mode.equals("next")) {
            Assertions.assertEquals(1, pass.deliveries.size());
        } else if (mode.equals("alias")) {
            Assertions.assertEquals(2, pass.deliveries.size());
        } else {
            Assertions.assertTrue(pass.deliveries.isEmpty());
        }
        if (mode.equals("gap")) {
            visit.run();
            Assertions.assertEquals(12, pass.reads.size());
            Assertions.assertTrue(pass.deliveries.isEmpty());
        }
        for (long part : List.of(4L, 5L)) {
            var child = pass.table.getPartition(part).getIndex(pass.job.getPlacement().getIndexId());
            for (var bucket : child.getTablets()) {
                for (var replica : bucket.getReplicas()) {
                    Assertions.assertEquals(part == 4L ? 43L : 51L, replica.getVersion());
                }
            }
        }
    }

    @Test
    void pendingInspectionUsesALaterMappedCommitOnAnIndependentPartitionAsABound() throws Exception {
        checkIndependentBound("later");
    }

    @Test
    void pendingInspectionDoesNotChaseNewerMappedWritesOnOtherPartitions() throws Exception {
        checkIndependentBound("extend");
    }

    @Test
    void pendingInspectionRechecksIdentityOfTheFirstIndependentBound() throws Exception {
        checkIndependentBound("replace");
    }

    @Test
    void pendingInspectionDoesNotUseAnIndependentTiedTimestamp() throws Exception {
        checkIndependentBound("tie");
    }

    @Test
    void pendingInspectionDoesNotUseAnErroredIndependentBound() throws Exception {
        checkIndependentBound("error");
    }

    @Test
    void pendingInspectionRejectsMissingIndependentBoundBeforeLaterCommit() throws Exception {
        checkIndependentBound("gap");
    }

    @Test
    void pendingInspectionDoesNotSkipATiedSecondBoundOnOtherPartition() throws Exception {
        checkIndependentBound("secondTie");
    }

    private void checkIndependentBound(String mode) throws Exception {
        var pass = new InstalledRecovery(false, true);
        pass.declined = true;
        pass.acknowledge = true;
        pass.states.put(98L, pass.retained);
        var other = pass.table.getPartition(5);
        long firstTso = mode.equals("tie") ? 502 : 503;
        var receipt = independentBound(pass, 101L, 52, firstTso);
        if (mode.equals("error")) {
            receipt.setErrorReplicas(Set.of(409L));
        }
        if (!mode.equals("gap")) {
            pass.states.put(101L, receipt);
        }
        other.setNextVersion(53);
        other.setVisibleVersionAndTime(52, 123462, firstTso);
        Runnable append = () -> {
            pass.states.put(102L, independentBound(pass, 102L, 53, 504));
            other.setNextVersion(54);
            other.setVisibleVersionAndTime(53, 123463, 504);
        };
        if (mode.equals("gap") || mode.equals("secondTie")) {
            append.run();
            if (mode.equals("secondTie")) {
                pass.states.put(102L, independentBound(pass, 102L, 53, firstTso));
            }
        }
        pass.afterRead = () -> {
            if (pass.reads.size() == 2 && mode.equals("extend")) {
                append.run();
            } else if (pass.reads.size() == 2 && mode.equals("replace")) {
                pass.states.put(101L, independentBound(pass, 101L, 52, firstTso));
            }
        };
        var txns = pass.env.getGlobalTransactionMgr();
        Mockito.doAnswer(call -> {
            Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            pass.table.writeUnlock();
            ChangelogSourceWindow cursor = call.getArgument(1);
            Assertions.assertEquals(Map.of(4L, 43L, 5L, 51L), cursor.getAfter());
            return ChangelogSourceFixture.inspectRetained(pass.job, cursor, pass.states);
        }).when(txns).readChangelogWindow(Mockito.same(pass.job), Mockito.any());
        Runnable visit = () -> pass.recovery.schedule(pass.env, Runnable::run,
                (be, op) -> Assertions.fail("unexpected preparation"));
        visit.run();
        Assertions.assertTrue(pass.deliveries.isEmpty());
        if (mode.equals("later") || mode.equals("extend")) {
            Assertions.assertEquals(2, pass.reads.size(), "unrelated mapped commit hid the earlier event");
            Assertions.assertTrue(pass.recovery.lastPass(pass.job).contains("transaction 98 on 2 replicas"));
            visit.run();
            Assertions.assertEquals(4, pass.reads.size());
            Assertions.assertEquals(2, pass.deliveries.size());
            Assertions.assertEquals(Set.of(409L, 410L), Set.copyOf(pass.deliveries));
        } else {
            Assertions.assertEquals(mode.equals("replace") ? 2 : 0, pass.reads.size(), "independent bound recheck");
            Assertions.assertEquals("", pass.recovery.lastPass(pass.job));
        }
        var index = other.getIndex(pass.job.getPlacement().getIndexId());
        for (var tablet : index.getTablets()) {
            Assertions.assertTrue(tablet.getReplicas().stream().allMatch(replica -> replica.getVersion() == 51));
        }
    }

    private TransactionState independentBound(InstalledRecovery pass, long id, long version, long tso) {
        var state = writer(id);
        state.registerWriteSchema(id, TxnWriteSchemaSnapshot.capture(pass.table, false));
        state.refreshLoadedTableIndexesAfterVisible(pass.table);
        ChangelogSourceFixture.publish(state, 2, Map.of(5L, version), tso);
        return state;
    }

    @Test
    void pendingInspectionCrossesTwoMappedCommitsBeforeDelayedWrite() throws Exception {
        checkMappedPrefix("complete", 2);
    }

    @Test
    void pendingInspectionCrossesThreeMappedCommitsInVersionOrder() throws Exception {
        checkMappedPrefix("complete", 3);
    }

    @Test
    void pendingInspectionCannotSkipAMissingMiddleReceipt() throws Exception {
        checkMappedPrefix("missing", 3);
    }

    @Test
    void pendingInspectionRejectsConflictingSecondReceipt() throws Exception {
        checkMappedPrefix("duplicate", 2);
    }

    @Test
    void pendingInspectionRejectsSecondReceiptWithEqualTso() throws Exception {
        checkMappedPrefix("tie", 2);
    }

    @Test
    void pendingInspectionRechecksAllMappedStatesAfterRead() throws Exception {
        checkMappedPrefix("replace", 3);
    }

    @Test
    void pendingInspectionRequiresEveryLegOfTheSecondCommit() throws Exception {
        checkMappedPrefix("partial", 2);
    }

    @Test
    void pendingInspectionCountsCommitsInsteadOfPartitionLegs() throws Exception {
        checkMappedPrefix("complete", 65);
    }

    @Test
    void pendingInspectionIncludesDelayedCommitAtEndOfPage() throws Exception {
        checkMappedPrefix("complete", 127);
    }

    @Test
    void pendingInspectionStillRejectsALateMissingCommitAcrossPartitions() throws Exception {
        checkMappedPrefix("lateGap", 127);
    }

    @Test
    void pendingInspectionNeverSkipsAStagedSourceOutsideThePage() throws Exception {
        checkMappedPrefix("limit", 128);
    }

    private void checkMappedPrefix(String mode, int count) throws Exception {
        var pass = new InstalledRecovery(true, true, new EventPass(), count);
        pass.declined = true;
        pass.acknowledge = true;
        for (int pos = count; pos >= 1; pos--) {
            if ((pos == 2 && mode.equals("missing")) || (pos == 65 && mode.equals("lateGap"))) {
                continue;
            }
            int copies = pos == 2 && mode.equals("duplicate") ? 2 : 1;
            for (int copy = 0; copy < copies; copy++) {
                long id = 1000L + pos + 200L * copy;
                var nativeWrite = writer(id);
                nativeWrite.registerWriteSchema(id, TxnWriteSchemaSnapshot.capture(pass.table, false));
                nativeWrite.refreshLoadedTableIndexesAfterVisible(pass.table);
                var legs = pos == 2 && mode.equals("partial") ? Map.of(4L, 43L + pos)
                        : Map.of(4L, 43L + pos, 5L, 51L + pos);
                ChangelogSourceFixture.publish(nativeWrite, 2, legs, pos == 2 && mode.equals("tie") ? 502 : 501 + pos);
                pass.states.put(id, nativeWrite);
            }
        }
        Runnable visit = () -> pass.recovery.schedule(pass.env, Runnable::run,
                (be, op) -> Assertions.fail("unexpected preparation"));
        pass.afterRead = () -> {
            if (pass.reads.size() == 4 && mode.equals("replace")) {
                var value = GsonUtils.GSON.toJson(pass.states.get(1002L));
                pass.states.put(1002L, GsonUtils.GSON.fromJson(value, TransactionState.class));
            }
        };
        visit.run();
        Assertions.assertTrue(pass.deliveries.isEmpty());
        if (mode.equals("complete")) {
            Assertions.assertEquals(4, pass.reads.size(), "mapped prefix hid the delayed transaction");
            Assertions.assertTrue(pass.recovery.lastPass(pass.job).contains("transaction 98 on 4 replicas"));
            visit.run();
            Assertions.assertEquals(8, pass.reads.size());
            Assertions.assertEquals(4, pass.deliveries.size());
            Assertions.assertEquals(Set.copyOf(pass.reads), Set.copyOf(pass.deliveries));
        } else {
            Assertions.assertEquals(mode.equals("replace") ? 4 : 0, pass.reads.size(), "predecessor recheck");
            Assertions.assertEquals("", pass.recovery.lastPass(pass.job));
        }
        for (long part : List.of(4L, 5L)) {
            var child = pass.table.getPartition(part).getIndex(pass.job.getPlacement().getIndexId());
            for (var bucket : child.getTablets()) {
                for (var replica : bucket.getReplicas()) {
                    Assertions.assertEquals(part == 4L ? 43L : 51L, replica.getVersion());
                }
            }
        }
    }

    @Test
    void pendingInspectionCrossesOneRetainedNativeCommit() throws Exception {
        checkPredecessor("ok");
    }

    @Test
    void pendingInspectionCannotGuessAnAbsentPredecessor() throws Exception {
        checkPredecessor("missing");
    }

    @Test
    void pendingInspectionRejectsDuplicatePredecessors() throws Exception {
        checkPredecessor("duplicate");
    }

    @Test
    void pendingInspectionRejectsATiedTimestamp() throws Exception {
        checkPredecessor("tied");
    }

    @Test
    void pendingInspectionRejectsAnIncompletePredecessor() throws Exception {
        checkPredecessor("incomplete");
    }

    @Test
    void pendingInspectionRejectsAReplacedPredecessor() throws Exception {
        checkPredecessor("replaced");
    }

    @Test
    void pendingInspectionRejectsAnExpiredPredecessor() throws Exception {
        checkPredecessor("expired");
    }

    @Test
    void pendingInspectionRejectsAnUnregisteredSink() throws Exception {
        checkPredecessor("unregistered");
    }

    @Test
    void pendingInspectionRejectsAnErroredNativeSink() throws Exception {
        checkPredecessor("error");
    }

    private void checkPredecessor(String mode) throws Exception {
        var pass = new InstalledRecovery(true, true, new EventPass(), true);
        pass.declined = true;
        for (long id : mode.equals("duplicate") ? List.of(101L, 102L) : List.of(101L)) {
            var nativeWrite = writer(id);
            if (!mode.equals("unregistered")) {
                nativeWrite.registerWriteSchema(id, TxnWriteSchemaSnapshot.capture(pass.table, false));
                nativeWrite.refreshLoadedTableIndexesAfterVisible(pass.table);
            }
            var legs = mode.equals("incomplete") ? Map.of(4L, 44L) : Map.of(4L, 44L, 5L, 52L);
            ChangelogSourceFixture.publish(nativeWrite, 2, legs, mode.equals("tied") ? 503 : 502);
            if (mode.equals("error")) {
                nativeWrite.setErrorReplicas(Set.of(409L));
            }
            if (!mode.equals("missing")) {
                pass.states.put(id, nativeWrite);
            }
        }
        pass.afterRead = () -> {
            if (pass.reads.size() == 4 && mode.equals("expired")) {
                pass.states.remove(101L);
            } else if (pass.reads.size() == 4 && mode.equals("replaced")) {
                var copy = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(pass.states.get(101L)), TransactionState.class);
                pass.states.put(101L, copy);
            }
        };
        pass.recovery.schedule(pass.env, Runnable::run, (be, op) -> Assertions.fail("unexpected preparation"));
        Assertions.assertEquals(4, pass.publishes.size());
        Assertions.assertTrue(pass.deliveries.isEmpty());
        String result = pass.recovery.lastPass(pass.job);
        if (mode.equals("ok")) {
            Assertions.assertEquals(4, pass.reads.size(), "delayed transaction hidden by ordinary predecessor");
            Assertions.assertTrue(result.contains("transaction 98 on 4 replicas, event publication unconfirmed"));
        } else {
            Assertions.assertEquals(mode.equals("replaced") || mode.equals("expired") ? 4 : 0, pass.reads.size());
            Assertions.assertEquals("", result);
        }
        for (long part : List.of(4L, 5L)) {
            var child = pass.table.getPartition(part).getIndex(pass.job.getPlacement().getIndexId());
            for (var bucket : child.getTablets()) {
                for (var replica : bucket.getReplicas()) {
                    Assertions.assertEquals(part == 4L ? 43L : 51L, replica.getVersion());
                }
            }
        }
    }

    @Test
    void pendingPublicationInspectsTheFirstStagedTransactionFromTheDecision() throws Exception {
        verifyPendingPublication("normal");
    }

    @Test
    void pendingPublicationCannotSkipAReportedPartition() throws Exception {
        verifyPendingPublication("ahead");
    }

    @Test
    void pendingPublicationRejectsALostSourceReply() throws Exception {
        verifyPendingPublication("lost");
    }

    @Test
    void pendingPublicationRejectsADuplicateSource() throws Exception {
        verifyPendingPublication("alias");
    }

    @Test
    void pendingPublicationCannotUseAChangedEndpoint() throws Exception {
        verifyPendingPublication("node");
    }

    @Test
    void pendingPublicationCannotFollowANewTerm() throws Exception {
        verifyPendingPublication("term");
    }

    @Test
    void lostPublicationReplyDoesNotAuthorizeAPendingInspection() throws Exception {
        verifyPendingPublication("timeout");
    }

    @Test
    void pendingPublicationDoesNotRememberAStaleTransaction() throws Exception {
        verifyPendingPublication("replace");
    }

    @Test
    void pendingPublicationRechecksTheSourceBeforeNormalDelivery() throws Exception {
        verifyPendingPublication("retry");
    }

    private void verifyPendingPublication(String mode) throws Exception {
        var pass = new InstalledRecovery(true, true);
        pass.declined = true;
        pass.uncertain = mode.equals("timeout");
        pass.loseAt = mode.equals("lost") ? 4 : 0;
        pass.alias = mode.equals("alias");
        if (mode.equals("ahead")) {
            for (var bucket : pass.table.getPartition(5).getIndex(pass.job.getPlacement().getIndexId()).getTablets()) {
                bucket.getReplicas().forEach(replica -> replica.updateVersion(52));
            }
        }
        pass.afterRead = () -> {
            if (pass.reads.size() != 4) {
                return;
            }
            if (mode.equals("node")) {
                long backend = pass.job.getPlacement().getPairs().get(pass.reads.get(0)).getBackendId();
                pass.nodes.put(backend, cleanupBackend(backend, 29L));
            } else if (mode.equals("term")) {
                Mockito.when(pass.env.getEpoch()).thenReturn(19L);
            } else if (mode.equals("replace")) {
                var other = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(pass.retained), TransactionState.class);
                Mockito.when(pass.env.getGlobalTransactionMgr().getTransactionState(1L, 98L)).thenReturn(other);
            }
        };
        pass.recovery.schedule(pass.env, Runnable::run, (be, op) -> Assertions.fail("unexpected preparation"));
        Assertions.assertEquals(4, pass.publishes.size());
        Assertions.assertTrue(pass.deliveries.isEmpty());
        String observed = pass.recovery.lastPass(pass.job);
        if (pass.uncertain) {
            Assertions.assertTrue(pass.reads.isEmpty());
            Assertions.assertEquals("", observed);
            return;
        }
        if (pass.alias) {
            Assertions.assertEquals(2, pass.reads.size());
        } else {
            Assertions.assertEquals(4, pass.reads.size(), "declined pair did not inspect the original transaction");
        }
        if (mode.equals("normal") || mode.equals("ahead") || mode.equals("retry")) {
            Assertions.assertTrue(observed.contains("transaction 98 on 4 replicas, event publication unconfirmed"));
        } else {
            Assertions.assertEquals("", observed);
        }
        for (var bucket : pass.table.getPartition(4).getIndex(pass.job.getPlacement().getIndexId()).getTablets()) {
            bucket.getReplicas().forEach(replica -> Assertions.assertEquals(43L, replica.getVersion()));
        }
        if (mode.equals("retry")) {
            pass.declined = false;
            pass.reads.clear();
            pass.afterRead = () -> {
                if (pass.reads.size() == 4) {
                    pass.reportSecondPartition();
                }
            };
            pass.acknowledge = true;
            pass.recovery.schedule(pass.env, Runnable::run, (be, op) -> Assertions.fail("unexpected preparation"));
            Assertions.assertEquals(8, pass.publishes.size());
            Assertions.assertEquals(8, pass.reads.size());
            Assertions.assertEquals(4, pass.deliveries.size());
        }
    }

    @Test
    void installedLookupRecoversAfterSingleWriter() throws Exception {
        raceAtInstalledLookup(3, "release");
    }

    @Test
    void installedLookupRechecksTheLastCatalogSample() throws Exception {
        raceAtInstalledLookup(4, "release");
    }

    @Test
    void installedLookupDoesNotRepeatWithoutWriter() throws Exception {
        raceAtInstalledLookup(4, "absent");
    }

    @Test
    void installedLookupStopsAtNewTerm() throws Exception {
        raceAtInstalledLookup(4, "term");
    }

    @Test
    void installedLookupStopsAtChangedActivation() throws Exception {
        raceAtInstalledLookup(4, "changed");
    }

    @Test
    void installedLookupLeavesLongWriterAlone() throws Exception {
        raceAtInstalledLookup(4, "held");
    }

    private void raceAtInstalledLookup(int conflict, String outcome) throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        var pass = new InstalledRecovery(false, false, new EventPass(List.of(), false, false, table));
        pass.acknowledge = true;
        var samples = new AtomicLong();
        var collision = new AtomicBoolean();
        var owner = table.captureChangelogActivation(pass.job.getJobId());
        var replacement = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(owner), owner.getClass());
        Assertions.assertNotSame(owner, replacement);
        Mockito.doAnswer(call -> {
            long attempt = samples.incrementAndGet();
            if (attempt == conflict) {
                collision.set(true);
                return null;
            }
            if (attempt > conflict && outcome.equals("changed")) {
                return replacement;
            }
            return call.callRealMethod();
        }).when(table).captureChangelogActivation(pass.job.getJobId());
        Mockito.doAnswer(call -> {
            if (collision.getAndSet(false)) {
                if (outcome.equals("term")) {
                    Mockito.when(pass.env.getEpoch()).thenReturn(34L);
                }
                return !outcome.equals("absent");
            }
            return samples.get() >= conflict && outcome.equals("held");
        }).when(table).isWriteLocked();
        pass.recovery.schedule(pass.env, Runnable::run, (be, op) -> Assertions.fail("unexpected preparation"));
        Assertions.assertTrue(samples.get() >= conflict);
        if (outcome.equals("release")) {
            Assertions.assertEquals(4, pass.publishes.size(), "missed installed publication after short writer");
            Assertions.assertEquals(Set.of(409L, 410L), Set.copyOf(pass.reads));
            Assertions.assertEquals(2, pass.deliveries.size());
            Assertions.assertTrue(pass.recovery.lastPass(pass.job).contains("event receipts verified"));
        } else {
            Assertions.assertTrue(pass.publishes.isEmpty());
            Assertions.assertTrue(pass.reads.isEmpty());
            Assertions.assertTrue(pass.deliveries.isEmpty());
            Assertions.assertEquals(conflict + (outcome.equals("changed") ? 1 : 0), samples.get());
        }
    }

    @Test
    void recoveryFindsInstalledEventAfterRecycledTableReturns() throws Exception {
        restoreInstalledHandoff(false, false);
    }

    @Test
    void recoveryRetriesLostDeliveryAfterRecycledTableReturns() throws Exception {
        restoreInstalledHandoff(false, true);
    }

    @Test
    void recoveryFindsInstalledEventAfterRecycledDatabaseReturns() throws Exception {
        restoreInstalledHandoff(true, false);
    }

    @Test
    void recoveryRetriesLostDeliveryAfterRecycledDatabaseReturns() throws Exception {
        restoreInstalledHandoff(true, true);
    }

    private void restoreInstalledHandoff(boolean wholeDb, boolean split) throws Exception {
        var pass = new InstalledRecovery(split);
        var env = pass.env;
        var table = pass.table;
        var db = env.getInternalCatalog().getDbNullable(1L);
        var bin = env.getRecycleBin();
        pass.acknowledge = true;
        if (split) {
            pass.lostDelivery = 1;
            pass.recovery.schedule(env, Runnable::run, (be, op) -> Assertions.fail("unexpected preparation"));
            Assertions.assertTrue(pass.recovery.lastPass(pass.job).contains("event publication unconfirmed"));
            pass.publishes.clear();
            pass.reads.clear();
            pass.deliveries.clear();
            pass.lostDelivery = 0;
        }
        table.markDropped();
        Mockito.when(db.getTables()).thenReturn(List.of());
        Mockito.when(db.getTableNullable(2L)).thenReturn(null);
        Assertions.assertTrue(bin.recycleTable(1L, table, true, false, 101L));
        var restored = new Database(1L, "restore");
        if (wholeDb) {
            restored.markDropped();
            Assertions.assertTrue(bin.recycleDatabase(restored, Set.of(table.getName()), Set.of(table.getId()),
                    true, false, 101L));
            Mockito.when(env.getInternalCatalog().getDbNullable(1L)).thenReturn(null);
        }
        // A new leader has finished its only discovery pass while the table is still dropped.
        Mockito.when(env.getEpoch()).thenReturn(23L);
        pass.recovery.schedule(env, Runnable::run, (be, op) -> Assertions.fail("unexpected preparation"));
        Assertions.assertTrue(pass.publishes.isEmpty());
        Assertions.assertTrue(pass.reads.isEmpty());
        var edit = Mockito.mock(EditLog.class);
        Mockito.when(env.getEditLog()).thenReturn(edit);
        var scheduler = Mockito.mock(org.apache.doris.clone.DynamicPartitionScheduler.class);
        Mockito.when(env.getDynamicPartitionScheduler()).thenReturn(scheduler);
        var handler = env.getSchemaChangeHandler();
        Mockito.doAnswer(call -> {
            if (wholeDb) {
                Mockito.verify(edit).logRecoverDb(Mockito.any());
            } else {
                Mockito.verify(edit).logRecoverTable(Mockito.any());
            }
            Assertions.assertSame(table, restored.getTableNullable(2L));
            Assertions.assertFalse(restored.isDropped());
            Assertions.assertFalse(table.isDropped);
            Assertions.assertSame(pass.job, call.getArgument(0));
            pass.recovery.track(call.getArgument(0));
            return null;
        }).when(handler).trackChangelogPreparation(Mockito.any());
        var catalog = new InternalCatalog();
        try (var current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            current.when(Env::getCurrentRecycleBin).thenReturn(bin);
            if (wholeDb) {
                catalog.recoverDatabase("restore", 1L, "");
                Assertions.assertSame(restored, catalog.getDbNullable(1L));
            } else {
                restored.writeLock();
                try {
                    Assertions.assertTrue(bin.recoverTable(restored, table.getName(), table.getId(), ""));
                } finally {
                    restored.writeUnlock();
                }
            }
        }
        Mockito.when(env.getInternalCatalog().getDbNullable(1L)).thenReturn(db);
        Assertions.assertSame(table, restored.getTableNullable(2L));
        Assertions.assertFalse(table.isDropped);
        Mockito.when(db.getTables()).thenReturn(List.of(table));
        Mockito.when(db.getTableNullable(2L)).thenReturn(table);
        Assertions.assertTrue(pass.publishes.isEmpty(), "RECOVER must not publish under DDL locks");
        pass.recovery.schedule(env, Runnable::run, (be, op) -> Assertions.fail("unexpected preparation"));
        Assertions.assertEquals(4, pass.publishes.stream().distinct().count(), "missing restored publication");
        Assertions.assertEquals(split ? 4 : 2, pass.reads.size());
        Assertions.assertEquals(split ? pass.job.getPlacement().getPairs().keySet() : Set.of(409L, 410L),
                Set.copyOf(pass.deliveries));
        Assertions.assertTrue(pass.recovery.lastPass(pass.job).contains("event receipts verified"));
    }

    @Test
    void committedReportOnQuietPartitionCannotBlockVisibleHandoff() throws Exception {
        handoffWithEarlyReport(false);
    }

    @Test
    void committedReportDuringInspectionCannotStarveVisibleHandoff() throws Exception {
        handoffWithEarlyReport(true);
    }

    private void handoffWithEarlyReport(boolean duringRead) throws Exception {
        var pass = new InstalledRecovery();
        pass.acknowledge = true;
        var other = pass.table.getPartition(5);
        var index = other.getIndex(pass.job.getPlacement().getIndexId());
        var replicas = index.getTablets().get(0).getReplicas();
        Assertions.assertEquals(51, other.getVisibleVersion());
        other.setNextVersion(53);
        Runnable report = () -> replicas.forEach(replica -> replica.updateVersion(52));
        if (duringRead) {
            pass.afterRead = report;
        } else {
            report.run();
        }
        pass.recovery.schedule(pass.env, Runnable::run, (be, op) -> Assertions.fail("unexpected preparation"));
        Assertions.assertTrue(pass.recovery.lastPass(pass.job).contains("event receipts verified"),
                "committed report blocked visible event");
        Assertions.assertEquals(Set.of(409L, 410L), Set.copyOf(pass.reads));
        Assertions.assertEquals(Set.of(409L, 410L), Set.copyOf(pass.deliveries));
        Assertions.assertEquals(51, other.getVisibleVersion());
        Assertions.assertTrue(replicas.stream().allMatch(replica -> replica.getVersion() == 52));

        // A report beyond the commit range must still invalidate the whole sample.
        pass.reads.clear();
        pass.deliveries.clear();
        pass.afterRead = () -> {};
        replicas.get(0).updateVersion(53);
        pass.recovery.schedule(pass.env, Runnable::run, (be, op) -> Assertions.fail("unexpected preparation"));
        Assertions.assertTrue(pass.reads.isEmpty());
        Assertions.assertTrue(pass.deliveries.isEmpty());
    }

    @Test
    void committedReportCannotSupplyAnInvisibleTransactionLeg() throws Exception {
        var pass = new InstalledRecovery(true);
        pass.acknowledge = true;
        var other = pass.table.getPartition(5);
        // The second leg has been reported, but the FE still exposes only version 51.
        other.setVisibleVersionAndTime(51, 123459);
        var txns = pass.env.getGlobalTransactionMgr();
        Mockito.doAnswer(call -> {
            ChangelogSourceWindow cursor = call.getArgument(1);
            long high = other.getVisibleVersion();
            Assertions.assertEquals(Map.of(4L, 43L, 5L, high), cursor.getAfter());
            Assertions.assertEquals(Map.of(4L, 44L, 5L, high), cursor.getUpper());
            return ChangelogSourceFixture.readRetained(pass.job, cursor, pass.retained);
        }).when(txns).readChangelogWindow(Mockito.same(pass.job), Mockito.any());
        pass.recovery.schedule(pass.env, Runnable::run, (be, op) -> Assertions.fail("unexpected preparation"));
        Assertions.assertTrue(pass.reads.isEmpty());
        Assertions.assertTrue(pass.deliveries.isEmpty());
        other.setVisibleVersionAndTime(52, 123462, 502);
        pass.recovery.schedule(pass.env, Runnable::run, (be, op) -> Assertions.fail("unexpected preparation"));
        Assertions.assertEquals(4, pass.reads.size());
        Assertions.assertEquals(pass.job.getPlacement().getPairs().keySet(), Set.copyOf(pass.deliveries));
        Assertions.assertTrue(pass.recovery.lastPass(pass.job).contains("event receipts verified"));
    }

    @Test
    void laterCrossPartitionEventCannotBlockTheFirstCompleteHandoff() throws Exception {
        var pass = new InstalledRecovery();
        pass.acknowledge = true;
        var other = pass.table.getPartition(5);
        other.setNextVersion(53);
        other.setVisibleVersionAndTime(52, 123465, 503);
        var part = pass.table.getPartition(4);
        part.setNextVersion(46);
        part.setVisibleVersionAndTime(45, 123465, 503);
        var later = pass.events.published(99, Map.of(4L, 45L, 5L, 52L), 503);
        Mockito.when(later.isBaseOnly()).thenReturn(false);
        Mockito.when(later.getCommitTso()).thenReturn(503L);
        var original = ChangelogSourceFixture.retained(pass.retained, pass.job);
        var pages = ChangelogSourceFixture.indexed(pass.job, Map.of(98L, original, 99L, later));
        var txns = pass.env.getGlobalTransactionMgr();
        Mockito.doAnswer(call -> {
            ChangelogSourceWindow cursor = call.getArgument(1);
            Assertions.assertEquals(Map.of(4L, 44L, 5L, 52L), cursor.getUpper());
            return pages.read(cursor);
        }).when(txns).readChangelogWindow(Mockito.same(pass.job), Mockito.any());
        Assertions.assertTrue(pass.visit().contains("event receipts verified"));
        Assertions.assertEquals(Set.of(409L, 410L), Set.copyOf(pass.deliveries));
    }

    @Test
    void installedReportCannotHideMissingOrConflictingTransactionLeg() throws Exception {
        var pass = new InstalledRecovery(true);
        var decision = pass.table.captureChangelogActivation(pass.job.getJobId());
        var after = Map.of(4L, 43L, 5L, 53L);
        var upper = Map.of(4L, 44L, 5L, 53L);
        var cursor = ChangelogSourceWindow.forHandoff(decision, after, upper);
        var original = ChangelogSourceFixture.retained(pass.retained, pass.job);
        var batch = ChangelogSourceFixture.read(pass.job, cursor, Map.of(98L, original));
        Assertions.assertEquals(Map.of(98L, original), batch.getOrdered());
        Assertions.assertEquals(upper, batch.getNext().getAfter(), "a later report cannot move backwards");

        var privatePage = ChangelogSourceWindow.freeze(pass.job, after, upper, decision.getStartTso());
        Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogSourceFixture.read(pass.job, privatePage, Map.of(98L, original)));
        var alias = pass.events.published(100, Map.of(5L, 52L), 503);
        Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogSourceFixture.read(pass.job, cursor, Map.of(98L, original, 100L, alias)));
        for (long version : List.of(51L, 54L)) {
            var invalid = pass.events.published(98, Map.of(4L, 44L, 5L, version), 502);
            Mockito.when(invalid.isBaseOnly()).thenReturn(false);
            Mockito.when(invalid.getCommitTso()).thenReturn(502L);
            Assertions.assertThrows(AnalysisException.class,
                    () -> ChangelogSourceFixture.read(pass.job, cursor, Map.of(98L, invalid)));
        }
        Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogSourceWindow.forHandoff(decision, after, Map.of(4L, 45L, 5L, 53L)));
    }

    @Test
    void reportOnFirstInspectionCompletesSplitEvent() throws Exception {
        checkRacingReport(1, false, false);
    }

    @Test
    void reportOnLastInspectionCompletesSplitEvent() throws Exception {
        checkRacingReport(4, false, false);
    }

    @Test
    void splitReportDoesNotRetryMissingInspection() throws Exception {
        checkRacingReport(2, true, false);
    }

    @Test
    void splitReportDoesNotAcceptReplacedRowset() throws Exception {
        checkRacingReport(3, false, true);
    }

    private void checkRacingReport(int reportAt, boolean lose, boolean replace) throws Exception {
        var pass = new InstalledRecovery(true, true);
        pass.acknowledge = true;
        pass.loseAt = lose ? 8 : 0;
        pass.afterRead = () -> {
            if (pass.reads.size() == reportAt) {
                pass.reportSecondPartition();
            }
            // Still unique within the second set, but different from the original rowset.
            pass.alias = replace && pass.reads.size() == 7;
        };
        pass.recovery.schedule(pass.env, Runnable::run, (be, op) -> Assertions.fail("unexpected preparation"));
        Assertions.assertEquals(8, pass.reads.size(), "reported partition stranded the remaining source");
        var pairs = pass.job.getPlacement().getPairs().keySet();
        Assertions.assertEquals(pairs, Set.copyOf(pass.reads.subList(0, 4)));
        Assertions.assertEquals(pairs, Set.copyOf(pass.reads.subList(4, 8)));
        if (lose || replace) {
            Assertions.assertTrue(pass.deliveries.isEmpty());
            Assertions.assertEquals("", pass.recovery.lastPass(pass.job));
        } else {
            Assertions.assertEquals(4, pass.deliveries.size());
            Assertions.assertEquals(pairs, Set.copyOf(pass.deliveries));
            Assertions.assertTrue(pass.recovery.lastPass(pass.job).contains("event receipts verified"));
        }
        for (long id : List.of(4L, 5L)) {
            var child = pass.table.getPartition(id).getIndex(pass.job.getPlacement().getIndexId());
            for (var replica : child.getTablets().get(0).getReplicas()) {
                Assertions.assertEquals(id == 4 ? 43 : 52, replica.getVersion());
            }
        }
    }

    @Test
    void partialPartitionReportStillRequiresAllOriginalEventReceipts() throws Exception {
        var pass = new InstalledRecovery(true);
        pass.acknowledge = true;
        pass.lostDelivery = 2;
        pass.recovery.schedule(pass.env, Runnable::run, (be, op) -> Assertions.fail("unexpected preparation"));
        Assertions.assertEquals(4, pass.reads.size());
        Assertions.assertTrue(pass.recovery.lastPass(pass.job).contains("event publication unconfirmed"));
        pass.reads.clear();
        pass.deliveries.clear();
        pass.lostDelivery = 0;
        pass.recovery.schedule(pass.env, Runnable::run, (be, op) -> Assertions.fail("unexpected preparation"));
        Assertions.assertEquals(4, pass.reads.size());
        Assertions.assertEquals(pass.job.getPlacement().getPairs().keySet(), Set.copyOf(pass.deliveries));
        Assertions.assertTrue(pass.recovery.lastPass(pass.job).contains("event receipts verified"));
        for (long id : List.of(4L, 5L)) {
            var child = pass.table.getPartition(id).getIndex(pass.job.getPlacement().getIndexId());
            for (var replica : child.getTablets().get(0).getReplicas()) {
                Assertions.assertEquals(id == 4 ? 43 : 52, replica.getVersion());
            }
        }
    }

    @Test
    void lateEventDeliveryNeedsEveryOriginalSourceAndEveryReceipt() throws Exception {
        var pass = new InstalledRecovery();
        pass.acknowledge = true;
        pass.loseAt = 2;
        Assertions.assertEquals("", pass.visit());
        Assertions.assertTrue(pass.deliveries.isEmpty());
        pass.loseAt = 0;
        pass.lostDelivery = 2;
        Assertions.assertTrue(pass.visit().contains("event publication unconfirmed"));
        Assertions.assertEquals(Set.of(409L, 410L), Set.copyOf(pass.deliveries));
        pass.duplicate = true;
        Assertions.assertTrue(pass.visit().contains("event publication unconfirmed"));
        pass.duplicate = false;
        Assertions.assertTrue(pass.visit().contains("event receipts verified"));
        Assertions.assertEquals(6, pass.deliveries.size());
        Assertions.assertEquals(Set.of(409L, 410L), Set.copyOf(pass.deliveries.subList(4, 6)));
    }

    @Test
    void interruptedMappingOnQuietPartitionStopsRemainingEventLegs() throws Exception {
        checkQuietLinkDuringDelivery(true);
    }

    @Test
    void lostReverseLinkOnQuietPartitionStopsRemainingEventLegs() throws Exception {
        checkQuietLinkDuringDelivery(false);
    }

    private void checkQuietLinkDuringDelivery(boolean forward) throws Exception {
        var pass = new InstalledRecovery();
        pass.acknowledge = true;
        var quiet = pass.table.getPartition(5);
        var parent = quiet.getBaseIndex().getTablet(105);
        var child = quiet.getIndex(pass.job.getPlacement().getIndexId()).getTablets().get(0);
        var other = pass.table.getPartition(4).getBaseIndex().getTablet(104);
        pass.beforeGrant = () -> {
            Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            try {
                if (forward) {
                    parent.setChangelogTabletId(other.getChangelogTabletId());
                } else {
                    child.setChangelogBaseTabletId(other.getId());
                }
            } finally {
                pass.table.writeUnlock();
            }
        };
        Assertions.assertFalse(pass.visit().contains("event receipts verified"));
        Assertions.assertEquals(1, pass.deliveries.size(), "sent an event on a stale frontier");
        pass.beforeGrant = () -> {};
        parent.setChangelogTabletId(child.getId());
        child.setChangelogBaseTabletId(parent.getId());
        pass.deliveries.clear();
        Assertions.assertTrue(pass.visit().contains("event receipts verified"));
        Assertions.assertEquals(Set.of(409L, 410L), Set.copyOf(pass.deliveries));
        Assertions.assertEquals(51, quiet.getVisibleVersion());
    }

    @Test
    void restoredQuietBaseCannotAuthorizeLaterEventLegs() throws Exception {
        changeQuietIndexDuringDelivery(false, false, false);
    }

    @Test
    void restoredQuietCompanionCannotAuthorizeLaterEventLegs() throws Exception {
        changeQuietIndexDuringDelivery(true, false, false);
    }

    @Test
    void lastReplyCannotHideRekeyedQuietIndex() throws Exception {
        changeQuietIndexDuringDelivery(true, true, false);
    }

    @Test
    void changelogCannotReplaceTheQuietBaseInPlace() throws Exception {
        changeQuietIndexDuringDelivery(false, false, true);
    }

    private void changeQuietIndexDuringDelivery(boolean companion, boolean last, boolean role) throws Exception {
        var pass = new InstalledRecovery();
        pass.acknowledge = true;
        var quiet = pass.table.getPartition(5);
        var index = companion ? quiet.getIndex(pass.job.getPlacement().getIndexId()) : quiet.getBaseIndex();
        long old = index.getId();
        Assertions.assertEquals(companion, index.isChangelog());
        pass.beforeGrant = () -> {
            if (pass.deliveries.size() == (last ? 1 : 0)) {
                Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                try {
                    if (role) {
                        index.setIsChangelog(true);
                    } else {
                        // The map still resolves the old key until restore installs the new layout.
                        index.setIdForRestore(old + 10000);
                    }
                } finally {
                    pass.table.writeUnlock();
                }
            }
        };
        String progress = pass.visit();
        Assertions.assertEquals(last ? 2 : 1, pass.deliveries.size(), "delivery crossed a restored index");
        Assertions.assertFalse(progress.contains("event receipts verified"), "accepted stale index receipts");
        pass.beforeGrant = () -> {};
        Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
        try {
            index.setIdForRestore(old);
            index.setIsChangelog(companion);
        } finally {
            pass.table.writeUnlock();
        }
        pass.deliveries.clear();
        Assertions.assertTrue(pass.visit().contains("event receipts verified"));
        Assertions.assertEquals(Set.of(409L, 410L), Set.copyOf(pass.deliveries));
        Assertions.assertEquals(2, pass.deliveries.size());
        Assertions.assertEquals(51, quiet.getVisibleVersion());
    }

    @Test
    void visibleNativeAdvanceDuringEventDeliveryPreservesOrder() throws Exception {
        var pass = new InstalledRecovery();
        pass.acknowledge = true;
        var part = pass.table.getPartition(4);
        pass.beforeGrant = () -> {
            if (pass.deliveries.isEmpty()) {
                Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                try {
                    part.setNextVersion(46);
                    part.setVisibleVersionAndTime(45, 123467, 503);
                } finally {
                    pass.table.writeUnlock();
                }
            }
        };
        Assertions.assertTrue(pass.visit().contains("event receipts verified"));
        Assertions.assertEquals(45, part.getVisibleVersion());
        Assertions.assertEquals(Set.of(409L, 410L), Set.copyOf(pass.deliveries));
    }

    @Test
    void installedFrontierRejectsUnrelatedReverseLink() throws Exception {
        var pass = new InstalledRecovery();
        pass.acknowledge = true;
        var index = pass.table.getPartition(5).getIndex(pass.job.getPlacement().getIndexId());
        var child = index.getTablets().get(0);
        long owner = child.getChangelogBaseTabletId();
        child.setChangelogBaseTabletId(104);
        pass.recovery.schedule(pass.env, Runnable::run, (be, op) -> Assertions.fail("unexpected preparation"));
        Assertions.assertTrue(pass.reads.isEmpty(), "wrong reverse link supplied a frontier");
        Assertions.assertTrue(pass.deliveries.isEmpty());
        child.setChangelogBaseTabletId(owner);
        Assertions.assertTrue(pass.visit().contains("event receipts verified"));
    }

    @Test
    void installedRecoveryRechecksForwardLinkOnUntouchedPartition() throws Exception {
        var pass = new InstalledRecovery();
        pass.acknowledge = true;
        var base = pass.table.getPartition(5).getBaseIndex().getTablet(105);
        long companion = base.getChangelogTabletId();
        long other = pass.table.getPartition(4).getBaseIndex().getTablet(104).getChangelogTabletId();
        pass.afterRead = () -> base.setChangelogTabletId(other);
        Assertions.assertEquals("", pass.visit(), "changed forward link allowed delivery");
        Assertions.assertTrue(pass.deliveries.isEmpty());
        pass.afterRead = () -> {};
        base.setChangelogTabletId(companion);
        Assertions.assertTrue(pass.visit().contains("event receipts verified"));
        Assertions.assertEquals(Set.of(409L, 410L), Set.copyOf(pass.deliveries));
    }

    @Test
    void installedFrontierRejectsDisplacedBaseReplica() throws Exception {
        var pass = new InstalledRecovery();
        pass.acknowledge = true;
        var replica = pass.table.getPartition(5).getBaseIndex().getTablet(105).getReplicaByBackendId(10);
        long path = replica.getPathHash();
        replica.setPathHash(path + 1);
        pass.recovery.schedule(pass.env, Runnable::run, (be, op) -> Assertions.fail("unexpected preparation"));
        Assertions.assertTrue(pass.reads.isEmpty(), "moved base supplied a frontier");
        Assertions.assertTrue(pass.deliveries.isEmpty());
        replica.setPathHash(path);
        Assertions.assertTrue(pass.visit().contains("event receipts verified"));
    }

    @Test
    void installedFrontierRejectsACloningCompanion() throws Exception {
        var pass = new InstalledRecovery();
        pass.acknowledge = true;
        var child = pass.table.getPartition(4).getIndex(pass.job.getPlacement().getIndexId());
        var replica = child.getTablets().get(0).getReplicas().get(0);
        replica.setState(Replica.ReplicaState.CLONE);
        pass.recovery.schedule(pass.env, Runnable::run, (be, op) -> Assertions.fail("unexpected preparation"));
        Assertions.assertTrue(pass.reads.isEmpty(), "cloning replica supplied a frontier");
        Assertions.assertTrue(pass.deliveries.isEmpty());
        replica.setState(Replica.ReplicaState.NORMAL);
        Assertions.assertTrue(pass.visit().contains("event receipts verified"));
    }

    @Test
    void installedCallbackRejectsRetiringBase() throws Exception {
        checkRetiringReplica(true);
    }

    @Test
    void installedCallbackRejectsRetiringCompanion() throws Exception {
        checkRetiringReplica(false);
    }

    private void checkRetiringReplica(boolean base) throws Exception {
        var pass = new InstalledRecovery();
        pass.acknowledge = true;
        var partition = pass.table.getPartition(4);
        var index = base ? partition.getBaseIndex() : partition.getIndex(pass.job.getPlacement().getIndexId());
        var replicas = index.getTablets().get(0).getReplicas();
        pass.beforeGrant = () -> replicas.forEach(r -> r.setState(Replica.ReplicaState.DECOMMISSION));
        Assertions.assertTrue(pass.visit().contains("event publication unconfirmed"), "retired grant accepted");
        Assertions.assertTrue(pass.deliveries.isEmpty());
        pass.beforeGrant = () -> {};
        replicas.forEach(r -> r.setState(Replica.ReplicaState.NORMAL));
        Assertions.assertTrue(pass.visit().contains("event receipts verified"));
        Assertions.assertEquals(Set.of(409L, 410L), Set.copyOf(pass.deliveries));
    }

    @Test
    void installedGrantRechecksRetainedTransactionAtCallback() throws Exception {
        var pass = new InstalledRecovery();
        pass.acknowledge = true;
        pass.beforeGrant = () -> Mockito.when(pass.env.getGlobalTransactionMgr()
                .getTransactionState(1L, 98L)).thenReturn(null);
        Assertions.assertTrue(pass.visit().isEmpty());
        Assertions.assertTrue(pass.deliveries.isEmpty());
    }

    @Test
    void installedRecoveryRereadsEveryLegAfterLostReplyOrDuplicateSource() throws Exception {
        var pass = new InstalledRecovery();
        pass.loseAt = 2;
        Assertions.assertEquals("", pass.visit());
        pass.loseAt = 0;
        pass.alias = true;
        Assertions.assertEquals("", pass.visit());
        pass.alias = false;
        Assertions.assertTrue(pass.visit().contains("transaction 98 on 2 replicas, event publication unconfirmed"));
        Assertions.assertEquals(4, pass.publishes.size());
        pass.loseAt = 2;
        Assertions.assertEquals("", pass.visit());
    }

    @Test
    void installedRecoveryRechecksEarlierNodeAndSurvivesANativeWriteDuringInspection() throws Exception {
        var pass = new InstalledRecovery();
        pass.afterRead = () -> {
            if (pass.reads.size() == 2) {
                long first = pass.job.getPlacement().getPairs().get(pass.reads.get(0)).getBackendId();
                pass.nodes.put(first, cleanupBackend(first, 16L));
            }
        };
        Assertions.assertEquals("", pass.visit());
        pass.afterRead = () -> {
            if (pass.reads.size() == 2) {
                var part = pass.table.getPartition(4);
                part.setNextVersion(46);
                part.setVisibleVersionAndTime(45, 123467, 503);
            }
        };
        Assertions.assertTrue(pass.visit().contains("transaction 98 on 2 replicas"));
        Assertions.assertEquals(6, pass.publishes.size());
        pass.afterRead = () -> {};
        Mockito.when(pass.env.getEpoch()).thenReturn(8L);
        Assertions.assertTrue(pass.visit().contains("transaction 98 on 2 replicas"));
        Assertions.assertEquals(10, pass.publishes.size());
    }

    private TransactionState beforeSwitch(EventPass events, long id) {
        var table = events.table;
        var wire = new TOlapTableSchemaParam().setDbId(1).setTableId(2).setVersion(table.getBaseSchemaVersion());
        var sink = TxnWriteSchemaSnapshot.captureForSink(1, id, table, false);
        var state = writer(id);
        state.registerWriteSchema(id, sink.attachStagedWrite(wire, id, table));
        Assertions.assertTrue(wire.isSetStagedChangelogWrite());
        return state;
    }

    @Test
    void replayOfStagedWriterDoesNotInventCompanionPublication() throws Exception {
        checkOldPublication(false);
    }

    @Test
    void lateRetryRevokingStagedReportsCannotAdvanceTheCompanionOnReplay() throws Exception {
        checkOldPublication(true);
    }

    private void checkOldPublication(boolean lateRetry) throws Exception {
        var events = new EventPass();
        var table = events.table;
        var original = TxnWriteSchemaSnapshot.capture(table, false);
        var state = beforeSwitch(events, 89);
        var decision = events.observe().activation;
        Assertions.assertTrue(replayActivation(table, decision));
        Assertions.assertTrue(ChangelogSourceFixture.reportAfterSwitch(state, table, 4));
        var partition = table.getPartition(4);
        long previous = partition.getVisibleVersion();
        long childId = decision.getCompanionIndexId();
        var paired = partition.getIndex(childId);
        Assertions.assertTrue(paired.isChangelog());
        var child = paired.getTablets().get(0).getReplicas().get(0);
        Assertions.assertEquals(previous, child.getVersion());
        long priorSuccess = child.getLastSuccessVersion();
        var base = partition.getBaseIndex().getTablets().get(0).getReplicas().get(0);
        base.updateVersionWithFailed(previous, -1, previous);
        ChangelogSourceFixture.publish(state, 2, 4, previous + 1, 502);
        Assertions.assertNotNull(ChangelogSourceFixture.retained(state, decision.getPrepared()));
        if (lateRetry) {
            // An old request repeats the same schema without the optional staging envelope.
            state.registerWriteSchema(89, original);
            Assertions.assertNull(ChangelogSourceFixture.retained(state, decision.getPrepared()));
        }
        var replay = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(state), TransactionState.class);
        var env = events.env;
        var db = env.getInternalCatalog().getDbOrMetaException(1L);
        Mockito.doReturn(List.of(table)).when(db).getTablesOnIdOrderIfExist(Mockito.anyList());
        Mockito.when(env.getAnalysisManager()).thenReturn(Mockito.mock(AnalysisManager.class));
        var txns = env.getGlobalTransactionMgr();
        Mockito.when(txns.getCallbackFactory()).thenReturn(Mockito.mock(TxnStateCallbackFactory.class));
        var manager = new DatabaseTransactionMgr(1, env, null);
        try (var current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            current.when(Env::getCurrentGlobalTransactionMgr).thenReturn(txns);
            manager.replayUpsertTransactionState(replay);
            Assertions.assertEquals(previous + 1, partition.getVisibleVersion());
            Assertions.assertEquals(previous + 1, base.getVersion());
            Assertions.assertEquals(previous, child.getVersion(), "unpublished companion advanced");
            Assertions.assertEquals(priorSuccess, child.getLastSuccessVersion());
            Assertions.assertFalse(replay.getLoadedTblIndexes().get(2L).contains(childId));
            Assertions.assertEquals(!lateRetry,
                    ChangelogSourceFixture.retained(replay, decision.getPrepared()) != null);
            manager.replayUpsertTransactionState(replay);
            Assertions.assertEquals(previous, child.getVersion());
            Assertions.assertFalse(replay.getLoadedTblIndexes().get(2L).contains(childId));
        }
    }

    @Test
    void anUnattachedBaseSchemaCannotPublishANewCompanion() throws Exception {
        var events = new EventPass();
        var old = writer(92);
        old.registerWriteSchema(92, TxnWriteSchemaSnapshot.capture(events.table, false));
        var decision = events.observe().activation;
        Assertions.assertTrue(replayActivation(events.table, decision));
        old.refreshLoadedTableIndexesAfterVisible(events.table);
        Assertions.assertTrue(old.getLoadedTblIndexes().get(2L).contains(events.table.getBaseIndexId()));
        Assertions.assertFalse(old.getLoadedTblIndexes().get(2L).contains(decision.getCompanionIndexId()),
                "unattached sink gained a child");
    }

    @Test
    void visibleIndexRefreshDistinguishesOldAndNativeSinks() throws Exception {
        var events = new EventPass();
        var table = events.table;
        var old = beforeSwitch(events, 90);
        var decision = events.observe().activation;
        Assertions.assertTrue(replayActivation(table, decision));
        long childId = decision.getCompanionIndexId();
        var active = writer(91);
        active.registerWriteSchema(91, TxnWriteSchemaSnapshot.capture(table, false));
        active.refreshLoadedTableIndexesAfterVisible(table);
        Assertions.assertTrue(active.getLoadedTblIndexes().get(2L).contains(childId));
        // Even lost reports cannot retroactively add a second sink to a frozen schema.
        old.refreshLoadedTableIndexesAfterVisible(table);
        Assertions.assertTrue(old.getLoadedTblIndexes().get(2L).contains(table.getBaseIndexId()));
        Assertions.assertFalse(old.getLoadedTblIndexes().get(2L).contains(childId), "old sink gained a child");
    }

    @Test
    void stagedWriterRetainsOriginalReportsAcrossActivationAndReplay() throws Exception {
        var events = new EventPass();
        var state = beforeSwitch(events, 84);
        var decision = events.observe().activation;
        Assertions.assertTrue(replayActivation(events.table, decision));
        Assertions.assertTrue(ChangelogSourceFixture.reportAfterSwitch(state, events.table, 4));
        ChangelogSourceFixture.publish(state, 2, 4, 44, 502);
        String image = GsonUtils.GSON.toJson(state);
        var replayed = GsonUtils.GSON.fromJson(image, TransactionState.class);
        for (var observed : List.of(state, replayed)) {
            var source = ChangelogSourceFixture.retained(observed, decision.getPrepared());
            Assertions.assertNotNull(source);
            Assertions.assertEquals(502, source.getCommitTso());
            Assertions.assertEquals(502, source.getEventTso());
            Assertions.assertFalse(source.isBaseOnly());
            Assertions.assertEquals(Map.of(4L, 44L), source.getVersions());
            Assertions.assertEquals(Set.of(409L, 410L), source.getProbe().getTargets().keySet());
            Assertions.assertTrue(observed.getChangelogWriteMappings(84).isEmpty());
            Assertions.assertNull(observed.getStagedChangelogPublish(84));
        }
    }

    @Test
    void stagedWriterCannotBorrowReportsFromReplacementOrAnotherSchema() throws Exception {
        var events = new EventPass();
        var table = events.table;
        var valid = beforeSwitch(events, 84);
        var stale = beforeSwitch(events, 85);
        var moved = beforeSwitch(events, 86);
        var observation = writer(87);
        observation.registerWriteSchema(87, TxnWriteSchemaSnapshot.captureForSink(1, 87, table, false));
        Assertions.assertTrue(replayActivation(table, events.observe().activation));
        Assertions.assertFalse(ChangelogSourceFixture.reportAfterSwitch(observation, table, 4));
        Assertions.assertTrue(ChangelogSourceFixture.reportAfterSwitch(valid, table, 4));
        var replicas = table.getPartition(4).getBaseIndex().getTablets().get(0).getReplicas();
        for (var replica : replicas) {
            replica.setPathHash(999);
        }
        Assertions.assertFalse(ChangelogSourceFixture.reportAfterSwitch(moved, table, 4));
        for (var replica : replicas) {
            replica.setPathHash(300 + replica.getBackendIdWithoutException());
        }
        table.getBaseIndexMeta().setSchemaVersion(table.getBaseSchemaVersion() + 1);
        Assertions.assertFalse(ChangelogSourceFixture.reportAfterSwitch(stale, table, 4));
    }

    @Test
    void activationJournalDecodesAndReplaysExactlyOnceAfterCheckpoint() throws Exception {
        EventPass events = new EventPass();
        var pass = events.observe();
        var decision = pass.activation;
        var prepared = pass.prepareActivation();
        Assertions.assertNotNull(prepared);
        Assertions.assertNull(pass.prepareActivation());
        Assertions.assertNull(prepared.takeForReplay());
        byte[] wire;
        events.table.writeLock();
        try {
            var encoded = prepared.takeForReplay();
            Assertions.assertNotNull(encoded);
            Assertions.assertNull(prepared.takeForReplay());
            wire = encoded.getBinaryData();
        } finally {
            events.table.writeUnlock();
        }
        JournalEntity entry = new JournalEntity();
        try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(wire))) {
            entry.readFields(input);
        }
        Assertions.assertFalse(events.table.hasChangelog());
        OlapTable restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(events.table), OlapTable.class);
        Env env = leader(restored);
        LocalTabletInvertedIndex global = new LocalTabletInvertedIndex();
        Mockito.when(env.getTabletInvertedIndex()).thenReturn(global);
        for (Partition partition : restored.getPartitions()) {
            long id = partition.getId();
            restored.getPartitionInfo().setDataProperty(id, new DataProperty(TStorageMedium.HDD));
            var source = partition.getBaseIndex().getTablets().get(0);
            global.addTablet(source.getId(), new TabletMeta(1, 2, id, 3, 42, TStorageMedium.HDD, false));
            for (Replica replica : source.getReplicas()) {
                global.addReplica(source.getId(), replica);
            }
        }
        Mockito.doCallRealMethod().when(env).replayChangelogActivation(Mockito.any());
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        Assertions.assertEquals(OperationType.OP_CHANGELOG_ACTIVATION, entry.getOpCode());
        Assertions.assertTrue(entry.getData() instanceof ChangelogSwitchInfo.ActivationRecord);
        long jobId = decision.getPeriodId();
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogPublish.fromCatalog(env, 1, 2, jobId));
        EditLog.loadJournal(env, 102L, entry);
        Assertions.assertTrue(restored.hasChangelog());
        var projection = ChangelogPublish.fromCatalog(env, 1, 2, jobId);
        Assertions.assertEquals(4, projection.baseReplicas.size());
        Assertions.assertEquals(TChangelogPairAction.PUBLISH, projection.request(409, 9).getAction());
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogPublish.fromCatalog(env, 1, 2, jobId + 1));
        Mockito.when(env.getEpoch()).thenReturn(11L, 12L);
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogPublish.fromCatalog(env, 1, 2, jobId));
        Mockito.when(env.getEpoch()).thenReturn(12L);
        OlapTable afterRestart = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(restored), OlapTable.class);
        int width = events.table.getBaseIndexMeta().getSchema(true).size();
        int version = restored.getBaseSchemaVersion();
        Assertions.assertTrue(width > 0);
        Assertions.assertEquals(0, events.table.getChangelogGroupSourceWidth(version));
        Assertions.assertEquals(width, restored.getChangelogGroupSourceWidth(version));
        Assertions.assertEquals(width, afterRestart.getChangelogGroupSourceWidth(version));
        Assertions.assertEquals(0, afterRestart.getChangelogGroupSourceWidth(version - 1));
        Assertions.assertEquals(0, afterRestart.getChangelogGroupSourceWidth(version + 1));
        var recovered = ChangelogPublish.fromCatalog(leader(afterRestart), 1, 2, jobId);
        Assertions.assertEquals(projection.request(409, 9), recovered.request(409, 9));
        Assertions.assertEquals(decision.getPeriodId(), restored.getChangelogPeriodId());
        var index = restored.getPartition(4).getIndex(decision.getCompanionIndexId());
        Assertions.assertNotNull(index);
        for (Partition partition : restored.getPartitions()) {
            var companion = partition.getIndex(decision.getCompanionIndexId()).getTablets().get(0);
            TabletMeta meta = global.getTabletMeta(companion.getId());
            Assertions.assertTrue(meta.isChangelog());
            Assertions.assertEquals(partition.getId(), meta.getPartitionId());
            for (Replica replica : companion.getReplicas()) {
                Assertions.assertSame(replica,
                        global.getReplica(companion.getId(), replica.getBackendIdWithoutException()));
            }
        }
        bytes.reset();
        entry.write(out);
        EditLog.loadJournal(env, 102L, readActivation(bytes.toByteArray()));
        Mockito.verify(env, Mockito.times(1)).onTableChanged(restored);
        Assertions.assertSame(index, restored.getPartition(4).getIndex(decision.getCompanionIndexId()));
        Assertions.assertEquals(501L, restored.getPartition(4).getTso().longValue());
    }

    @Test
    void activationJournalRejectsPreparationAndPartialOrChangedTargets() throws Exception {
        EventPass events = new EventPass();
        var decision = events.observe().activation;
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeShort(OperationType.OP_CHANGELOG_ACTIVATION);
        events.job.write(out);
        Assertions.assertThrows(java.io.IOException.class, () -> readActivation(bytes.toByteArray()));
        bytes.reset();
        out.writeShort(OperationType.OP_CHANGELOG_ACTIVATION);
        Text.writeString(out, GsonUtils.GSON.toJson(decision));
        byte[] truncated = java.util.Arrays.copyOf(bytes.toByteArray(), bytes.size() - 1);
        Assertions.assertThrows(java.io.IOException.class, () -> readActivation(truncated));
        var record = (ChangelogSwitchInfo.ActivationRecord) readActivation(bytes.toByteArray()).getData();
        OlapTable wrong = table(KeysType.DUP_KEYS);
        Env env = leader(wrong);
        Mockito.doCallRealMethod().when(env).replayChangelogActivation(Mockito.any());
        Assertions.assertThrows(java.io.IOException.class, () -> env.replayChangelogActivation(record));
        Assertions.assertFalse(wrong.hasChangelog());
        Mockito.verify(env, Mockito.never()).onTableChanged(wrong);
    }

    @Test
    void activationJournalReplaysAfterPreparedImageWithoutAdmittingAnUnknownLivePath() throws Exception {
        EventPass events = new EventPass();
        var decision = events.observe().activation;
        var json = org.apache.doris.persist.gson.GsonUtils.GSON;
        String image = json.toJson(events.table);
        OlapTable restored = json.fromJson(image, OlapTable.class);
        var job = restored.getChangelogSwitchIntent();
        var staged = ChangelogStagedSchema.restoreDescriptor(restored, job);
        var replica = restored.getPartition(4).getBaseIndex().getTablets().get(0).getReplicas().get(0);
        Assertions.assertEquals(events.table.getCompressionType(), restored.getCompressionType());
        Assertions.assertEquals(-1, replica.getPathHash());
        Assertions.assertThrows(AnalysisException.class, () -> staged.buildCompanions(restored, job, decision));
        Assertions.assertThrows(AnalysisException.class, () -> staged.replayCompanions(restored, job, decision));
        Assertions.assertTrue(replayActivation(restored, decision));
        Assertions.assertEquals(501L, restored.getPartition(4).getTso().longValue());
        Assertions.assertEquals(500L, restored.getPartition(5).getTso().longValue());
        Assertions.assertEquals(-1, replica.getPathHash());

        OlapTable moved = json.fromJson(image, OlapTable.class);
        moved.getPartition(5).getBaseIndex().getTablets().get(0).getReplicas().get(0).setPathHash(1111);
        var failure = Assertions.assertThrows(java.lang.reflect.InvocationTargetException.class,
                () -> replayActivation(moved, decision));
        Assertions.assertTrue(failure.getCause() instanceof AnalysisException);
        Assertions.assertFalse(moved.hasChangelog());
        Assertions.assertFalse(moved.getPartition(4).getBaseIndex().getTablets().get(0).hasChangelogTabletId());
    }

    @Test
    void replayActivationKeepsBaseBucketsAndExactLastCommitsAcrossImage() throws Exception {
        EventPass events = new EventPass();
        var activation = events.observe().activation;
        var table = events.table;
        var bucket = table.getPartition(4).getBaseIndex().getTablets().get(0);
        Assertions.assertTrue(replayActivation(table, activation));
        Assertions.assertTrue(table.hasChangelog());
        Assertions.assertEquals(activation.getPeriodId(), table.getChangelogPeriodId());
        Assertions.assertEquals(500, table.getChangelogPeriodStartTso());
        Assertions.assertEquals(8, table.getBaseSchemaVersion());
        Assertions.assertEquals(42, table.getBaseIndexMeta().getSchemaHash());
        Assertions.assertEquals(14, table.getBaseIndexMeta().getMaxColUniqueId());
        Assertions.assertEquals(4, table.getBaseSchema(true).size());
        Assertions.assertSame(bucket, table.getPartition(4).getBaseIndex().getTablets().get(0));
        Assertions.assertEquals(501L, table.getPartition(4).getTso().longValue());
        Assertions.assertEquals(500L, table.getPartition(5).getTso().longValue());
        var pair = table.getPartition(4).getIndex(activation.getCompanionIndexId()).getTablets().get(0);
        Assertions.assertEquals(bucket.getId(), pair.getChangelogBaseTabletId());
        Assertions.assertEquals(pair.getId(), bucket.getChangelogTabletId());
        Assertions.assertFalse(table.getPartition(4).hasEmptyChangelogPeriod(activation.getPeriodId()));
        Assertions.assertNull(table.getChangelogSwitchIntent());
        var image = org.apache.doris.persist.gson.GsonUtils.GSON;
        OlapTable restored = image.fromJson(image.toJson(table), OlapTable.class);
        restored.getPartition(4).setNextVersion(45);
        restored.getPartition(4).setVisibleVersionAndTime(44, 123460, 502);
        Assertions.assertTrue(replayActivation(restored, activation));
        Assertions.assertEquals(502L, restored.getPartition(4).getTso().longValue());
        Assertions.assertEquals(500, restored.getChangelogPeriodStartTso());
        Assertions.assertEquals(44, restored.getPartition(4).getVisibleVersion());
        Assertions.assertEquals(8, restored.getBaseSchemaVersion());
    }

    @Test
    void installedJobShowsDurableBoundaryOnlyAfterReplayAndImageRestore() throws Exception {
        EventPass events = new EventPass();
        var decision = events.observe().activation;
        var handler = new SchemaChangeHandler();
        Database current = events.env.getInternalCatalog().getDbNullable(1L);
        var rows = handler.getAlterJobInfosByDb(current);
        Assertions.assertEquals(1, rows.size());
        Assertions.assertEquals("RUNNING", rows.get(0).get(9));
        Assertions.assertTrue(rows.get(0).get(10).toString().contains("not recording"));
        Assertions.assertTrue(replayActivation(events.table, decision));
        OlapTable restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(events.table), OlapTable.class);
        for (var installed : List.of(events.table, restored)) {
            Mockito.when(current.getTables()).thenReturn(List.of(installed));
            rows = handler.getAlterJobInfosByDb(current);
            Assertions.assertEquals(1, rows.size());
            var row = rows.get(0);
            Assertions.assertEquals(13, row.size());
            Assertions.assertEquals(events.job.getJobId(), row.get(0));
            Assertions.assertEquals(decision.getCompanionIndexId(), row.get(5));
            Assertions.assertEquals(decision.getBaseIndexId(), row.get(6));
            Assertions.assertEquals("FINISHED", row.get(9));
            Assertions.assertEquals("ACTIVE period " + decision.getPeriodId() + " start TSO "
                    + decision.getStartTso(), row.get(10));
            Assertions.assertEquals("100%", row.get(11));
        }
    }

    @Test
    void installedJobDoesNotReportAnotherDatabaseOrAnUncommittedCandidate() throws Exception {
        QuietPass quiet = new QuietPass();
        var decision = quiet.observe().activation;
        var handler = new SchemaChangeHandler();
        Database current = quiet.env.getInternalCatalog().getDbNullable(1L);
        Assertions.assertEquals("RUNNING", handler.getAlterJobInfosByDb(current).get(0).get(9));
        Assertions.assertTrue(replayActivation(quiet.table, decision));
        Mockito.when(current.getId()).thenReturn(99L);
        Assertions.assertTrue(handler.getAlterJobInfosByDb(current).isEmpty());
        Mockito.when(current.getId()).thenReturn(1L);
        Assertions.assertEquals("FINISHED", handler.getAlterJobInfosByDb(current).get(0).get(9));
    }

    @Test
    void replayQuietActivationCertifiesEmptyOnlyAfterWholeTableValidation() throws Exception {
        QuietPass quiet = new QuietPass();
        var activation = quiet.observe().activation;
        var table = quiet.table;
        table.getPartition(5).setVisibleVersionAndTime(50, 123456, 501);
        Assertions.assertFalse(replayActivation(table, activation));
        Assertions.assertNull(table.getPartition(4).getIndex(activation.getCompanionIndexId()));
        Assertions.assertFalse(table.getPartition(4).getBaseIndex().getTablets().get(0).hasChangelogTabletId());
        Assertions.assertFalse(table.hasChangelog());
        table.getPartition(5).setVisibleVersionAndTime(50, 123456, -1);
        Assertions.assertTrue(replayActivation(table, activation));
        for (var partition : table.getPartitions()) {
            Assertions.assertTrue(partition.hasEmptyChangelogPeriod(activation.getPeriodId()));
            Assertions.assertEquals(-1L, partition.getTso().longValue());
        }
    }

    @Test
    void reconstructCompanionsFromCoverageWithoutChangingAnyBaseTablet() throws Exception {
        EventPass events = new EventPass();
        var decision = events.observe().activation;
        Assertions.assertNotNull(decision);
        var staged = ChangelogStagedSchema.restoreDescriptor(events.table, events.job);
        var indexes = staged.buildCompanions(events.table, events.job, decision);
        Assertions.assertEquals(Set.of(4L, 5L), indexes.keySet());
        for (long partition : indexes.keySet()) {
            var index = indexes.get(partition);
            Assertions.assertTrue(index.isChangelog());
            Assertions.assertEquals(events.job.getPlacement().getIndexId(), index.getId());
            Assertions.assertEquals(1, index.getTablets().size());
            var companion = index.getTablets().get(0);
            Assertions.assertEquals(100 + partition, companion.getChangelogBaseTabletId());
            Assertions.assertEquals(2, companion.getReplicas().size());
            for (var replica : companion.getReplicas()) {
                long backend = replica.getBackendIdWithoutException();
                var pair = events.job.getPlacement().getPairs().get(partition * 100 + backend);
                Assertions.assertEquals(pair.getCompanionId(), companion.getId());
                Assertions.assertEquals(pair.getReplicaId(), replica.getId());
                Assertions.assertEquals(pair.getPathHash(), replica.getPathHash());
                Assertions.assertEquals(staged.getChangelogIndex().getSchemaHash(), replica.getSchemaHash());
                Assertions.assertEquals(decision.getCommitted().get(partition).longValue(), replica.getVersion());
            }
            Partition base = events.table.getPartition(partition);
            Assertions.assertNull(base.getIndex(index.getId()));
            Assertions.assertFalse(base.getBaseIndex().getTablets().get(0).hasChangelogTabletId());
        }
        Assertions.assertFalse(events.table.hasChangelog());
        events.table.getPartition(5).setNextVersion(53);
        Assertions.assertThrows(AnalysisException.class,
                () -> staged.buildCompanions(events.table, events.job, decision));
        Assertions.assertNull(events.table.getPartition(4).getIndex(decision.getCompanionIndexId()));
    }

    @Test
    void activationCandidateUsesEveryFreshReplicaReceiptAndNeverPublishes() throws Exception {
        EventPass events = new EventPass();
        events.change = reply -> reply.setEventRows(0);
        var pass = events.observe();
        Assertions.assertEquals(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED, pass.commitStatus);
        Assertions.assertEquals(2, pass.derivedTransactions);
        Assertions.assertEquals(12, events.reads);
        Assertions.assertEquals(6, events.calls.size());
        Assertions.assertNotNull(pass.activation);
        Assertions.assertEquals(events.job.getJobId(), pass.activation.getPeriodId());
        Assertions.assertEquals(Map.of(4L, 501L, 5L, 500L), pass.activation.getLastCommits());
        Assertions.assertEquals(500, pass.activation.getStartTso());
        Assertions.assertEquals(3, pass.activation.getBaseIndexId());
        Assertions.assertEquals(events.job.getPlacement().getIndexId(), pass.activation.getCompanionIndexId());
        Assertions.assertEquals(Map.of(4L, 43L, 5L, 51L), pass.activation.getCommitted());
        Assertions.assertEquals(Map.of(409L, 43L, 410L, 43L, 509L, 51L, 510L, 51L),
                pass.activation.getContinuousThrough());
        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> pass.activation.getContinuousThrough().clear());
        EventPass replay = new EventPass(events.journal);
        replay.change = reply -> reply.unsetEventRows();
        Assertions.assertNull(replay.observe().activation);
        replay.change = reply -> {};
        Assertions.assertEquals(pass.activation.getContinuousThrough(),
                replay.observe().activation.getContinuousThrough());
    }

    @Test
    void completedCursorOrMixedSourceSnapshotsAreNotActivationEvidence() throws Exception {
        EventPass events = new EventPass();
        events.manifests = events.check.getPublished();
        Mockito.when(events.check.getPublished()).thenReturn(Map.of());
        var page = events.observe();
        Assertions.assertTrue(page.cursor.isComplete());
        Assertions.assertEquals(2, page.derivedTransactions);
        Assertions.assertNull(page.activation);
        Mockito.when(events.check.getPublished()).thenReturn(events.manifests);
        events.firstRead = reply -> reply.setRowsetId("replaced-" + reply.getRowsetId());
        Assertions.assertNull(events.observe().activation);
        events.firstRead = reply -> reply.setLoadId(new TUniqueId(6, 73));
        Assertions.assertNull(events.observe().activation);
        events.firstRead = reply -> reply.setCompanionUid(new TUniqueId(3, 409));
        Assertions.assertNull(events.observe().activation);
        events.firstRead = reply -> {};
        events.change = reply -> {
            if (events.calls.size() == 6) {
                reply.setEventRowsetId(events.calls.get(0).getSource().getRowsetId());
            }
        };
        Assertions.assertNull(events.observe().activation);
        events.change = reply -> {};
        events.rejectPrefix = true;
        Assertions.assertNull(events.observe().activation);
        events.rejectPrefix = false;
        events.change = reply -> {
            if (events.calls.size() == 6) {
                reply.getObserved().setLowerBound(501);
            }
        };
        Assertions.assertNull(events.observe().activation);
        events.change = reply -> {
            if (events.calls.size() == 1) {
                reply.getObserved().getSource().getObserved().setVisibleVersion(43);
            }
        };
        Assertions.assertNull(events.observe().activation);
    }

    @Test
    void activationRechecksRetainedSourcesAndLiveCommitsAfterDerivation() throws Exception {
        EventPass revoked = new EventPass();
        revoked.change = reply -> {
            if (revoked.calls.size() == 6) {
                revoked.manifests = Map.of(12L, revoked.second);
            }
        };
        var pass = revoked.observe();
        Assertions.assertEquals(2, pass.derivedTransactions);
        Assertions.assertNull(pass.activation);
        EventPass changed = new EventPass();
        Mockito.when(changed.env.getGlobalTransactionMgr().recheckChangelogCommits(changed.table, changed.check))
                .thenAnswer(invocation -> changed.calls.size() == 6 ? ChangelogWritePlan.CommitStatus.CHANGED
                        : ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        Assertions.assertNull(changed.observe().activation);
        EventPass moving = new EventPass();
        moving.change = reply -> {
            if (moving.calls.size() == 6) {
                commitBase(moving.table, 4, 44);
                moving.table.getPartition(4).setVisibleVersionAndTime(44, 123460);
            }
        };
        Assertions.assertNull(moving.observe().activation);
    }

    @Test
    void mixedRangeRequiresEveryIdleReplicaWithoutInventingATimestamp() throws Exception {
        EventPass events = new EventPass(List.of(), true);
        var firstPass = events.observe();
        Assertions.assertNotNull(firstPass.activation);
        Assertions.assertEquals(Map.of(4L, 501L), firstPass.activation.getLastCommits());
        Assertions.assertEquals(Map.of(409L, 43L, 410L, 43L, 509L, 50L, 510L, 50L),
                firstPass.activation.getContinuousThrough());
        Assertions.assertEquals(Set.of(509L, 510L), Set.copyOf(events.quietReplies));
        Assertions.assertEquals(2, events.quietReplies.size());
        events.loseQuietReplica = true;
        Assertions.assertNull(events.observe().activation);
        events.loseQuietReplica = false;
        Assertions.assertNotNull(events.observe().activation);
    }

    @Test
    void idlePartitionAdvancingDuringVerificationVetoesMixedActivation() throws Exception {
        EventPass events = new EventPass(List.of(), true);
        events.duringQuietCheck = () -> {
            if (events.quietReplies.size() == 1) {
                commitBase(events.table, 5, 51);
                events.table.getPartition(5).setVisibleVersionAndTime(51, 123461);
            }
        };
        Assertions.assertNull(events.observe().activation);
        Assertions.assertFalse(events.quietReplies.isEmpty());
        Assertions.assertEquals(51, events.table.getPartition(5).getVisibleVersion());
    }

    @Test
    void mixedRangeRechecksIdleReplicasAcrossPages() throws Exception {
        EventPass events = new EventPass(List.of(), true);
        populateTwoPages(events);
        events.run(128);
        events.run(2);
        events.loseQuietReplica = true;
        events.run(0);
        Assertions.assertNull(events.recovery.lastObservation(events.job).activation);
        events.loseQuietReplica = false;
        events.quietReplies.clear();
        events.run(0);
        var activation = events.recovery.lastObservation(events.job).activation;
        Assertions.assertNotNull(activation);
        Assertions.assertEquals(Map.of(4L, 629L), activation.getLastCommits());
        Assertions.assertEquals(Set.of(509L, 510L), Set.copyOf(events.quietReplies));
    }

    private void populateTwoPages(EventPass pass) {
        pass.manifests = new HashMap<>(pass.check.getPublished());
        for (long version = 44; version <= 171; version++) {
            long txn = version + 1000;
            pass.manifests.put(txn, pass.published(txn, Map.of(4L, version), version + 458));
        }
        commitBase(pass.table, 4, 171);
        pass.table.getPartition(4).setVisibleVersionAndTime(171, 123460);
        // No entries from the rolling diagnostic sample. The new index has all 130.
        Mockito.when(pass.check.getPublished()).thenReturn(Map.of());
    }

    private EventPass remainingPrivateTransactions() throws Exception {
        EventPass pass = new EventPass();
        populateTwoPages(pass);
        for (long version = 172; version <= 200; version++) {
            long txn = version + 1000;
            pass.manifests.put(txn, pass.published(txn, Map.of(4L, version), version + 458));
        }
        commitBase(pass.table, 4, 200);
        pass.table.getPartition(4).setVisibleVersionAndTime(200, 123462);
        pass.run(128);
        var first = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(169L, first.cursor.getAfter().get(4L));
        Assertions.assertEquals(200L, first.cursor.getUpper().get(4L));
        Assertions.assertNull(first.activation);
        return pass;
    }

    @Test
    void interruptedFinalPrivatePageKeepsOnlyWholeGroups() throws Exception {
        EventPass pass = remainingPrivateTransactions();
        pass.calls.clear();
        pass.reads = 0;
        pass.prefixes = 0;
        pass.loseReplyAt = 34;
        pass.recovery.schedule(pass.env, Runnable::run, pass, Long.MAX_VALUE);
        var progress = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(34, pass.calls.size());
        Assertions.assertEquals(185L, progress.cursor.getAfter().get(4L));
        Assertions.assertEquals(16, progress.derivedTransactions);
        Assertions.assertEquals(200L, progress.cursor.getUpper().get(4L));
        Assertions.assertNull(progress.activation);
        Assertions.assertNull(progress.prepareActivation());
        Assertions.assertFalse(pass.table.hasChangelog());
        pass.loseReplyAt = 0;
        pass.starts.clear();
        pass.run(15);
        Assertions.assertEquals(progress.cursor.getAfter(), pass.starts.get(0));
        Assertions.assertEquals(30, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.run(0);
        Assertions.assertEquals(320, pass.calls.size());
        Assertions.assertEquals(640, pass.reads);
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void writerAfterDerivationBoundsTheNextPrivateAttempt() throws Exception {
        interruptPrivateDerivation("resume");
    }

    @Test
    void writerAfterDerivationStillNeedsFreshFinalReplies() throws Exception {
        interruptPrivateDerivation("verify");
    }

    @Test
    void writerAfterDerivationCannotSkipTheFirstMissingReply() throws Exception {
        interruptPrivateDerivation("lose");
    }

    @Test
    void writerAfterDerivationCannotAdvanceARevokedSource() throws Exception {
        interruptPrivateDerivation("revoke");
    }

    @Test
    void writerAfterDerivationCannotCrossLeaderTerms() throws Exception {
        interruptPrivateDerivation("leader");
    }

    @Test
    void writerAfterDerivationCannotKeepAnUnpinnedPosition() throws Exception {
        interruptPrivateDerivation("pin");
    }

    private void interruptPrivateDerivation(String mode) throws Exception {
        EventPass pass = remainingPrivateTransactions();
        var prior = pass.recovery.lastObservation(pass.job);
        long epoch = pass.env.getEpoch();
        // Repeatedly let a real writer acquire the table after the second transaction.
        // Only the next visit can recheck and save a smaller prefix before that point.
        for (int i = 0; i < 2; ++i) {
            pass.calls.clear();
            pass.reads = 0;
            pass.prefixes = 0;
            pass.starts.clear();
            pass.loseReplyAt = i == 1 && mode.equals("lose") ? 2 : 0;
            try (PendingWrite writer = new PendingWrite()) {
                pass.change = reply -> {
                    if (pass.calls.size() == 4) {
                        writer.begin(pass.table);
                        if (mode.equals("leader")) {
                            Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
                        } else if (mode.equals("pin")) {
                            pass.endpoint = () -> false;
                        }
                    }
                };
                if (i == 1 && mode.equals("revoke")) {
                    pass.change = reply -> pass.manifests.remove(1170L);
                }
                pass.recovery.schedule(pass.env, Runnable::run, pass, 0);
            }
            Assertions.assertEquals(3, pass.journal.size());
            Assertions.assertFalse(pass.table.hasChangelog());
            var saved = pass.recovery.lastObservation(pass.job);
            if (mode.equals("leader") || mode.equals("pin")) {
                Assertions.assertNull(saved);
                return;
            }
            Assertions.assertNotNull(saved);
            Assertions.assertNull(saved.prepareActivation());
            Assertions.assertEquals(prior.cursor.getAfter(), pass.starts.get(0));
            if (i == 0) {
                Assertions.assertEquals(4, pass.calls.size());
                Assertions.assertSame(prior.cursor, saved.cursor);
            } else if (mode.equals("lose") || mode.equals("revoke")) {
                Assertions.assertEquals(prior.cursor.getAfter(), saved.cursor.getAfter());
                return;
            } else {
                Assertions.assertEquals(170L, saved.cursor.getAfter().get(4L),
                        "writer starved the same private position");
                Assertions.assertEquals(200L, saved.cursor.getUpper().get(4L));
                Assertions.assertEquals(1, saved.derivedTransactions);
                Assertions.assertEquals(2, pass.calls.size());
            }
        }
        pass.change = reply -> {};
        pass.run(30);
        Assertions.assertEquals(60, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).prepareActivation());
        pass.loseReplyAt = mode.equals("verify") ? 320 : 0;
        pass.run(0);
        Assertions.assertEquals(320, pass.calls.size());
        Assertions.assertEquals(640, pass.reads);
        Assertions.assertEquals(mode.equals("verify"),
                pass.recovery.lastObservation(pass.job).prepareActivation() == null);
    }

    @Test
    void interruptedFinalPrivateGroupCannotSkipAMissingReplica() throws Exception {
        EventPass pass = remainingPrivateTransactions();
        pass.loseReplyAt = 32;
        pass.run(0);
        Assertions.assertEquals(32, pass.calls.size());
        var progress = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(169L, progress.cursor.getAfter().get(4L));
        Assertions.assertNull(progress.activation);
    }

    @Test
    void revokedSourceOnFinalPrivatePageInvalidatesItsGroups() throws Exception {
        EventPass pass = remainingPrivateTransactions();
        pass.loseReplyAt = 34;
        pass.change = reply -> {
            if (pass.calls.size() == 33) {
                pass.manifests.remove(1170L);
            }
        };
        pass.run(0);
        Assertions.assertEquals(34, pass.calls.size());
        var progress = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(169L, progress.cursor.getAfter().get(4L));
        Assertions.assertNull(progress.activation);
    }

    @Test
    void missingFinalVerificationCannotReuseSuccessfulPrivateGroups() throws Exception {
        EventPass pass = remainingPrivateTransactions();
        pass.loseReplyAt = 62;
        pass.run(16);
        Assertions.assertEquals(62, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.loseReplyAt = 0;
        pass.run(15);
        Assertions.assertEquals(30, pass.calls.size());
        pass.loseReplyAt = 320;
        pass.run(0);
        Assertions.assertEquals(320, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void longFlushStopsAtACompleteTransactionBeforeTheGroupFills() throws Exception {
        checkFlushBoundary("save");
    }

    @Test
    void savedShortGroupStillRequiresEveryFinalReceipt() throws Exception {
        checkFlushBoundary("verify");
    }

    @Test
    void incompleteTransactionDuringFlushDoesNotAdvance() throws Exception {
        checkFlushBoundary("lose");
    }

    @Test
    void revokedSourceDuringFlushCannotLeaveAShortGroup() throws Exception {
        checkFlushBoundary("revoke");
    }

    @Test
    void lostLeadershipDuringFlushCannotLeaveAShortGroup() throws Exception {
        checkFlushBoundary("epoch");
    }

    @Test
    void briefFlushDoesNotSplitAPrivateGroup() throws Exception {
        checkFlushBoundary("brief");
    }

    @Test
    void firstSmallPageYieldsAfterACompleteTransaction() throws Exception {
        checkFlushBoundary("short");
    }

    private void checkFlushBoundary(String mode) throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        EventPass pass = new EventPass(List.of(), false, false, table);
        boolean small = mode.equals("short");
        boolean brief = mode.equals("brief");
        if (small) {
            pass.manifests = new HashMap<>(pass.check.getPublished());
            for (long version = 44; version <= 48; version++) {
                long txn = version + 1000;
                pass.manifests.put(txn, pass.published(txn, Map.of(4L, version), version + 458));
            }
            commitBase(table, 4, 48);
            table.getPartition(4).setVisibleVersionAndTime(48, 123460);
            Mockito.when(pass.check.getPublished()).thenReturn(Map.of());
        } else {
            populateTwoPages(pass);
        }
        if (mode.equals("lose")) {
            pass.loseReplyAt = 8;
        } else if (mode.equals("revoke")) {
            pass.change = reply -> {
                if (pass.calls.size() == 8) {
                    pass.manifests.remove(73L);
                }
            };
        }
        AtomicBoolean armed = new AtomicBoolean();
        AtomicLong probes = new AtomicLong();
        try (PendingWrite writer = new PendingWrite()) {
            Mockito.doAnswer(call -> {
                if (pass.calls.size() == 7 && armed.compareAndSet(false, true)) {
                    writer.begin(table);
                }
                return call.callRealMethod();
            }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
            Mockito.doAnswer(call -> {
                boolean held = (boolean) call.callRealMethod();
                if (held && armed.get() && probes.incrementAndGet() == (brief ? 1 : 7)) {
                    writer.close();
                    if (mode.equals("epoch")) {
                        Mockito.when(pass.env.getEpoch()).thenReturn(4L);
                    }
                }
                return held;
            }).when(table).isWriteLocked();
            pass.recovery.schedule(pass.env, Runnable::run, pass, 0);
        }
        Assertions.assertEquals(brief ? 1 : 7, probes.get());
        Assertions.assertFalse(table.hasChangelog());
        var observation = pass.recovery.lastObservation(pass.job);
        if (mode.equals("epoch")) {
            Assertions.assertNull(observation);
            Assertions.assertEquals(7, pass.calls.size());
            return;
        }
        Assertions.assertEquals(brief ? 258 : 8, pass.calls.size(), "long flush crossed a transaction boundary");
        Assertions.assertNotNull(observation);
        Assertions.assertNull(observation.prepareActivation());
        Assertions.assertNull(observation.activation);
        if (mode.equals("lose") || mode.equals("revoke")) {
            Assertions.assertEquals(0, observation.derivedTransactions);
            Assertions.assertEquals(pass.job.getFrozenCut().getCommitted(), observation.cursor.getAfter());
            return;
        }
        Assertions.assertEquals(brief ? 128 : 3, observation.derivedTransactions);
        Assertions.assertEquals(brief ? 169L : 44L, observation.cursor.getAfter().get(4L));
        Assertions.assertEquals(51L, observation.cursor.getAfter().get(5L));
        Assertions.assertEquals(small ? 48L : 171L, observation.cursor.getUpper().get(4L));
        pass.starts.clear();
        pass.run(small ? 4 : (brief ? 2 : 127));
        Assertions.assertEquals(observation.cursor.getAfter(), pass.starts.get(0));
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        int legs = small ? 16 : 262;
        boolean lose = mode.equals("verify");
        pass.loseReplyAt = lose ? legs : 0;
        pass.run(0);
        Assertions.assertEquals(legs, pass.calls.size());
        Assertions.assertEquals(lose, pass.recovery.lastObservation(pass.job).activation == null);
    }

    @Test
    void singleBusyPageYieldsBeforeTheNextGroup() throws Exception {
        checkFirstGroup("save");
    }

    @Test
    void singleBusyPageRechecksTheSourceBeforeSavingProgress() throws Exception {
        checkFirstGroup("revoke");
    }

    @Test
    void singleBusyPageLosesItsGroupOnMissingReply() throws Exception {
        checkFirstGroup("lose");
    }

    @Test
    void singleBusyPageStillNeedsAllFinalReceipts() throws Exception {
        checkFirstGroup("verify");
    }

    @Test
    void singleBusyPageCannotAdvanceOnAnUnconfirmedLaterGroup() throws Exception {
        checkFirstGroup("later");
    }

    private void checkFirstGroup(String mode) throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        EventPass pass = new EventPass(List.of(), false, false, table);
        pass.manifests = new HashMap<>(pass.check.getPublished());
        for (long version = 44; version <= 73; version++) {
            long txn = version + 1000;
            pass.manifests.put(txn, pass.published(txn, Map.of(4L, version), version + 458));
        }
        commitBase(table, 4, 73);
        table.getPartition(4).setVisibleVersionAndTime(73, 123460);
        Mockito.when(pass.check.getPublished()).thenReturn(Map.of());
        var misses = new AtomicLong();
        boolean later = mode.equals("later");
        Mockito.doAnswer(call -> {
            if (!later && pass.calls.size() == 1 && misses.get() < 5) {
                misses.incrementAndGet();
                return false;
            }
            return call.callRealMethod();
        }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
        if (mode.equals("lose") || later) {
            pass.loseReplyAt = later ? 36 : 34;
        } else if (mode.equals("revoke")) {
            pass.change = reply -> {
                if (pass.calls.size() == 33) {
                    pass.manifests.remove(73L);
                }
            };
        }
        pass.recovery.schedule(pass.env, Runnable::run, pass, 0);
        Assertions.assertEquals(later ? 0 : 5, misses.get());
        Assertions.assertEquals(later ? 36 : 34, pass.calls.size(), "busy first page passed a verified group");
        var progress = pass.recovery.lastObservation(pass.job);
        Assertions.assertNotNull(progress);
        Assertions.assertNull(progress.activation);
        Assertions.assertNull(progress.prepareActivation());
        Assertions.assertFalse(table.hasChangelog());
        if (mode.equals("revoke") || mode.equals("lose") || later) {
            Assertions.assertEquals(pass.job.getFrozenCut().getCommitted(), progress.cursor.getAfter());
            Assertions.assertEquals(0, progress.derivedTransactions);
            return;
        }
        Assertions.assertEquals(16, progress.derivedTransactions);
        Assertions.assertEquals(57L, progress.cursor.getAfter().get(4L));
        Assertions.assertEquals(51L, progress.cursor.getAfter().get(5L));
        Assertions.assertEquals(73L, progress.cursor.getUpper().get(4L));
        pass.starts.clear();
        pass.run(16);
        Assertions.assertEquals(progress.cursor.getAfter(), pass.starts.get(0));
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        boolean lose = mode.equals("verify");
        pass.loseReplyAt = lose ? 66 : 0;
        pass.run(0);
        Assertions.assertEquals(66, pass.calls.size());
        Assertions.assertEquals(lose, pass.recovery.lastObservation(pass.job).activation == null);
    }

    @Test
    void busyPrivatePageChecksItsCompletedGroupBeforeAnotherRpc() throws Exception {
        verifyPrivateGroupBudget("save");
    }

    @Test
    void briefCollisionStillAllowsTheWholePrivatePage() throws Exception {
        verifyPrivateGroupBudget("short");
    }

    @Test
    void busyPrivateGroupDoesNotRetainARevokedSource() throws Exception {
        verifyPrivateGroupBudget("revoke");
    }

    @Test
    void busyPrivateGroupStillNeedsItsLastReplica() throws Exception {
        verifyPrivateGroupBudget("lose");
    }

    @Test
    void busyPrivateGroupCannotCertifyAMissingFinalReply() throws Exception {
        verifyPrivateGroupBudget("verify");
    }

    private void verifyPrivateGroupBudget(String mode) throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        EventPass pass = new EventPass(List.of(), false, false, table);
        populateTwoPages(pass);
        boolean brief = mode.equals("short");
        int limit = brief ? 1 : 5;
        AtomicLong collisions = new AtomicLong();
        Mockito.doAnswer(call -> {
            if (pass.calls.size() == 1 && collisions.get() < limit) {
                collisions.incrementAndGet();
                return false;
            }
            return call.callRealMethod();
        }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
        if (mode.equals("lose")) {
            pass.loseReplyAt = 34;
        } else if (mode.equals("revoke")) {
            pass.change = reply -> {
                if (pass.calls.size() == 33) {
                    pass.manifests.remove(73L);
                }
            };
        }
        pass.recovery.schedule(pass.env, Runnable::run, pass, 0);
        Assertions.assertEquals(limit, collisions.get());
        Assertions.assertEquals(brief ? 258 : 34, pass.calls.size(),
                "busy page crossed the checked group boundary");
        var partial = pass.recovery.lastObservation(pass.job);
        Assertions.assertNotNull(partial);
        Assertions.assertNull(partial.activation);
        Assertions.assertNull(partial.prepareActivation());
        Assertions.assertFalse(table.hasChangelog());
        if (mode.equals("lose") || mode.equals("revoke")) {
            Assertions.assertEquals(pass.job.getFrozenCut().getCommitted(), partial.cursor.getAfter());
            Assertions.assertEquals(0, partial.derivedTransactions);
            return;
        }
        Assertions.assertEquals(brief ? 128 : 16, partial.derivedTransactions);
        Assertions.assertEquals(brief ? 169L : 57L, partial.cursor.getAfter().get(4L));
        Assertions.assertEquals(51L, partial.cursor.getAfter().get(5L));
        pass.starts.clear();
        pass.run(brief ? 2 : 114);
        Assertions.assertEquals(partial.cursor.getAfter(), pass.starts.get(0));
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        boolean lose = mode.equals("verify");
        pass.loseReplyAt = lose ? 262 : 0;
        pass.run(0);
        Assertions.assertEquals(262, pass.calls.size());
        Assertions.assertEquals(lose, pass.recovery.lastObservation(pass.job).activation == null);
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void resumeCheckedGroupInTheSameVisitAfterWriterContention() throws Exception {
        exerciseGroupContinuation(1, false, 262);
    }

    @Test
    void groupContinuationSharesTheFourPageVisitLimit() throws Exception {
        exerciseGroupContinuation(4, false, 130);
    }

    @Test
    void lostReplicaAfterResumingACheckedGroupEndsTheVisit() throws Exception {
        exerciseGroupContinuation(1, true, 36);
    }

    private void exerciseGroupContinuation(int groups, boolean lose, int expectedCalls) throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        EventPass pass = new EventPass(List.of(), false, false, table);
        populateTwoPages(pass);
        AtomicLong collisions = new AtomicLong();
        Mockito.doAnswer(call -> {
            long at = collisions.get() / 5;
            if (at < groups && pass.calls.size() == (at == 0 ? 1 : 3 + 32 * at)) {
                collisions.incrementAndGet();
                return false;
            }
            return call.callRealMethod();
        }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
        if (lose) {
            pass.loseReplyAt = 36;
        }
        pass.recovery.schedule(pass.env, Runnable::run, pass, Long.MAX_VALUE);
        Assertions.assertEquals(expectedCalls, pass.calls.size(), "checked group did not resume within visit");
        Assertions.assertEquals(5L * groups, collisions.get());
        var progress = pass.recovery.lastObservation(pass.job);
        Assertions.assertNotNull(progress);
        Assertions.assertEquals(lose ? 57L : groups == 4 ? 105L : 171L, progress.cursor.getAfter().get(4L));
        Assertions.assertEquals(51L, progress.cursor.getAfter().get(5L));
        Assertions.assertEquals(171L, progress.cursor.getUpper().get(4L));
        Assertions.assertNull(progress.activation);
        Assertions.assertNull(progress.prepareActivation());
        Assertions.assertFalse(table.hasChangelog());
        if (lose || groups == 4) {
            pass.loseReplyAt = 0;
            pass.starts.clear();
            pass.run(lose ? 114 : 66);
            Assertions.assertEquals(progress.cursor.getAfter(), pass.starts.get(0));
            Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        }
        pass.run(0);
        Assertions.assertEquals(262, pass.calls.size());
        Assertions.assertEquals(524, pass.reads);
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void writerReleasedAtResumeEntryKeepsOnlyTheCheckedPage() throws Exception {
        missResumeEntry(false, false);
    }

    @Test
    void writerReleasedAtResumeEntryCannotPreserveAnotherTerm() throws Exception {
        missResumeEntry(true, false);
    }

    @Test
    void writerReleasedAtResumeEntryCannotPreserveAMovedEndpoint() throws Exception {
        missResumeEntry(false, true);
    }

    private void missResumeEntry(boolean newTerm, boolean moved) throws Exception {
        var table = Mockito.spy(existingTable());
        EventPass pass = new EventPass(List.of(), false, false, table);
        populateTwoPages(pass);
        pass.run(128);
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertFalse(saved.cursor.isComplete());
        pass.calls.clear();
        pass.starts.clear();
        pass.prefixes = 0;
        var probes = new AtomicLong();
        try (PendingWrite writer = new PendingWrite()) {
            Mockito.doAnswer(call -> {
                // visit just identified the exact intent. Release the real writer before
                // resumeAt returns its first failed read, leaving no later lock hint.
                if (probes.incrementAndGet() == 2) {
                    writer.begin(table);
                    boolean acquired = (boolean) call.callRealMethod();
                    writer.close();
                    Assertions.assertFalse(acquired);
                    if (newTerm) {
                        Mockito.when(pass.env.getEpoch()).thenReturn(4L);
                    }
                    if (moved) {
                        pass.endpoint = () -> false;
                    }
                    return false;
                }
                return call.callRealMethod();
            }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
            pass.recovery.schedule(pass.env, Runnable::run, pass, Long.MAX_VALUE);
        }
        Assertions.assertTrue(probes.get() >= 2);
        Assertions.assertFalse(table.isWriteLocked());
        Assertions.assertTrue(pass.calls.isEmpty());
        Assertions.assertEquals(0, pass.prefixes);
        Assertions.assertFalse(table.hasChangelog());
        Assertions.assertEquals(3, pass.journal.size());
        if (newTerm || moved) {
            Assertions.assertNull(pass.recovery.lastObservation(pass.job));
            return;
        }
        Assertions.assertSame(saved, pass.recovery.lastObservation(pass.job), "missed entry lost private page");
        Assertions.assertNull(saved.prepareActivation());
        pass.run(2);
        Assertions.assertEquals(saved.cursor.getAfter(), pass.starts.get(0));
        Assertions.assertEquals(4, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.run(0);
        Assertions.assertEquals(262, pass.calls.size());
        Assertions.assertEquals(524, pass.reads);
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void secondInterruptionKeepsOneCompleteTransactionOnAStalledPage() throws Exception {
        interruptPartialPage("save");
    }

    @Test
    void secondInterruptionCannotSupplyTheLastVerificationReply() throws Exception {
        interruptPartialPage("verify");
    }

    @Test
    void secondInterruptionChecksForDuplicateEventRowsets() throws Exception {
        interruptPartialPage("duplicate");
    }

    @Test
    void secondInterruptionStillRequiresTheFirstTransaction() throws Exception {
        interruptPartialPage("first");
    }

    @Test
    void secondInterruptionCannotAdvancePastARevokedTransaction() throws Exception {
        interruptPartialPage("revoke");
    }

    @Test
    void completePrivateGroupRestoresOrdinaryScheduling() throws Exception {
        EventPass pass = new EventPass();
        populateTwoPages(pass);
        pass.loseReplyAt = 36;
        pass.run(16);
        var saved = pass.recovery.lastObservation(pass.job);
        pass.loseReplyAt = 4;
        pass.run(0);
        var next = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(4, pass.calls.size());
        Assertions.assertEquals(saved.cursor.getAfter(), next.cursor.getAfter());
        Assertions.assertNull(next.activation);
    }

    private void interruptPartialPage(String fault) throws Exception {
        EventPass pass = new EventPass();
        populateTwoPages(pass);
        // The first group fails. The next visit confirms the whole first
        // transaction, but loses the last reply from the second one.
        pass.loseReplyAt = 6;
        pass.run(0);
        pass.run(1);
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(Map.of(4L, 42L, 5L, 51L), saved.cursor.getAfter());
        pass.calls.clear();
        pass.reads = 0;
        pass.prefixes = 0;
        pass.starts.clear();
        pass.loseReplyAt = fault.equals("first") ? 2 : 4;
        pass.change = reply -> {
            if (pass.calls.size() == 3) {
                if (fault.equals("revoke")) {
                    pass.manifests.remove(12L);
                } else if (fault.equals("duplicate")) {
                    reply.setEventRowsetId("event-1");
                }
            }
        };
        pass.recovery.schedule(pass.env, Runnable::run, pass, 0);
        var next = pass.recovery.lastObservation(pass.job);
        Assertions.assertNotNull(next);
        Assertions.assertEquals(fault.equals("duplicate") ? 3 : pass.loseReplyAt, pass.calls.size());
        Assertions.assertEquals(saved.cursor.getAfter(), pass.starts.get(0));
        Assertions.assertEquals(saved.cursor.getUpper(), next.cursor.getUpper());
        Assertions.assertNull(next.activation);
        Assertions.assertNull(next.prepareActivation());
        Assertions.assertFalse(pass.table.hasChangelog());
        Assertions.assertEquals(3, pass.journal.size());
        if (fault.equals("first") || fault.equals("revoke")) {
            Assertions.assertEquals(0, next.derivedTransactions);
            Assertions.assertEquals(saved.cursor.getAfter(), next.cursor.getAfter());
            return;
        }
        Assertions.assertEquals(1, next.derivedTransactions, "another short group lost a complete transaction");
        Assertions.assertEquals(Map.of(4L, 43L, 5L, 51L), next.cursor.getAfter());
        pass.change = reply -> {};
        pass.loseReplyAt = 0;
        pass.starts.clear();
        pass.run(128);
        Assertions.assertEquals(next.cursor.getAfter(), pass.starts.get(0));
        Assertions.assertEquals(256, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.loseReplyAt = fault.equals("verify") ? 262 : 0;
        pass.run(0);
        Assertions.assertEquals(262, pass.calls.size());
        Assertions.assertEquals(524, pass.reads);
        Assertions.assertEquals(fault.equals("verify"),
                pass.recovery.lastObservation(pass.job).activation == null);
    }

    @Test
    void stalledPrivatePageSavesOnlyTheFullyReadTransaction() throws Exception {
        retryStalledGroup("lost");
    }

    @Test
    void stalledPrivatePageStillNeedsEveryPartitionOfTheFirstTransaction() throws Exception {
        retryStalledGroup("first");
    }

    @Test
    void stalledPrivatePageRejectsARevokedSourceBeforeSaving() throws Exception {
        retryStalledGroup("revoke");
    }

    @Test
    void stalledPrivatePageSharesCollisionChecksAcrossTransactions() throws Exception {
        retryStalledGroup("duplicate");
    }

    @Test
    void stalledPrivatePageDoesNotSupplyTheLastVerificationReceipt() throws Exception {
        retryStalledGroup("verification");
    }

    private void retryStalledGroup(String fault) throws Exception {
        EventPass pass = new EventPass();
        populateTwoPages(pass);
        pass.loseReplyAt = 6;
        pass.run(0);
        var previous = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(6, pass.calls.size());
        Assertions.assertEquals(pass.job.getFrozenCut().getCommitted(), previous.cursor.getAfter());
        // The first transaction spans both partitions and has four replicas. A
        // fresh attempt can complete it even when the next transaction fails.
        pass.calls.clear();
        pass.reads = 0;
        pass.prefixes = 0;
        pass.loseReplyAt = fault.equals("first") ? 4 : 6;
        pass.change = reply -> {
            if (pass.calls.size() == 5) {
                if (fault.equals("revoke")) {
                    pass.manifests.remove(73L);
                } else if (fault.equals("duplicate")) {
                    reply.setEventRowsetId("event-1");
                }
            }
        };
        pass.recovery.schedule(pass.env, Runnable::run, pass, Long.MAX_VALUE);
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertNotNull(saved);
        Assertions.assertNull(saved.activation);
        Assertions.assertNull(saved.prepareActivation());
        Assertions.assertFalse(pass.table.hasChangelog());
        Assertions.assertEquals(3, pass.journal.size());
        Assertions.assertEquals(fault.equals("duplicate") ? 5 : pass.loseReplyAt, pass.calls.size());
        Assertions.assertEquals(previous.cursor.getUpper(), saved.cursor.getUpper());
        if (fault.equals("first") || fault.equals("revoke")) {
            Assertions.assertEquals(0, saved.derivedTransactions);
            Assertions.assertEquals(previous.cursor.getAfter(), saved.cursor.getAfter());
            return;
        }
        Assertions.assertEquals(1, saved.derivedTransactions, "stalled page discarded a complete transaction");
        Assertions.assertEquals(Map.of(4L, 42L, 5L, 51L), saved.cursor.getAfter());
        pass.starts.clear();
        pass.loseReplyAt = 0;
        pass.change = reply -> {};
        pass.run(128);
        Assertions.assertEquals(saved.cursor.getAfter(), pass.starts.get(0));
        Assertions.assertEquals(256, pass.calls.size());
        pass.run(1);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.loseReplyAt = fault.equals("verification") ? 262 : 0;
        pass.run(0);
        Assertions.assertEquals(262, pass.calls.size());
        Assertions.assertEquals(524, pass.reads);
        Assertions.assertEquals(fault.equals("verification"),
                pass.recovery.lastObservation(pass.job).activation == null);
    }

    @Test
    void interruptedPrivatePageResumesAtACompleteTransaction() throws Exception {
        EventPass pass = new EventPass();
        populateTwoPages(pass);
        // 34 replies cover the first 16 transactions, including one across both partitions.
        // Only one replica of the next transaction responds before the transport failure.
        pass.loseReplyAt = 36;
        pass.recovery.schedule(pass.env, Runnable::run, pass, Long.MAX_VALUE);
        var partial = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(36, pass.calls.size());
        Assertions.assertEquals(57L, partial.cursor.getAfter().get(4L));
        Assertions.assertEquals(51L, partial.cursor.getAfter().get(5L));
        Assertions.assertEquals(171L, partial.cursor.getUpper().get(4L));
        Assertions.assertEquals(16, partial.derivedTransactions);
        Assertions.assertNull(partial.activation);
        Assertions.assertNull(partial.prepareActivation());
        Assertions.assertFalse(pass.table.hasChangelog());
        pass.loseReplyAt = 0;
        pass.starts.clear();
        pass.run(114);
        Assertions.assertEquals(partial.cursor.getAfter(), pass.starts.get(0));
        Assertions.assertEquals(228, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.run(0);
        Assertions.assertEquals(262, pass.calls.size());
        Assertions.assertEquals(524, pass.reads);
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void privateGroupRequiresEveryReplicaOfItsLastTransaction() throws Exception {
        EventPass pass = new EventPass();
        populateTwoPages(pass);
        pass.loseReplyAt = 34;
        pass.run(0);
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(34, pass.calls.size());
        Assertions.assertEquals(pass.job.getFrozenCut().getCommitted(), result.cursor.getAfter());
        Assertions.assertNull(result.activation);
    }

    @Test
    void revokedOrReplacedSourceCannotAdvanceAnInterruptedPrivatePage() throws Exception {
        for (boolean revoked : List.of(true, false)) {
            EventPass pass = new EventPass();
            populateTwoPages(pass);
            pass.loseReplyAt = 36;
            pass.change = reply -> {
                if (pass.calls.size() == 35) {
                    if (revoked) {
                        pass.manifests.remove(73L);
                    } else {
                        pass.manifests.put(73L, pass.published(73, Map.of(4L, 42L, 5L, 51L), 499));
                    }
                }
            };
            pass.run(0);
            var result = pass.recovery.lastObservation(pass.job);
            Assertions.assertEquals(36, pass.calls.size());
            Assertions.assertEquals(pass.job.getFrozenCut().getCommitted(), result.cursor.getAfter());
            Assertions.assertNull(result.activation);
        }
    }

    @Test
    void privateGroupsShareTheRowsetCollisionCheck() throws Exception {
        EventPass pass = new EventPass();
        populateTwoPages(pass);
        pass.change = reply -> {
            if (pass.calls.size() == 35) {
                reply.setEventRowsetId("event-1");
            }
        };
        pass.run(16);
        Assertions.assertEquals(35, pass.calls.size());
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(57L, result.cursor.getAfter().get(4L));
        Assertions.assertNull(result.activation);
    }

    @Test
    void privateFirstPageRetryUsesItsOwnUpperBoundAfterAnotherCommit() throws Exception {
        EventPass pass = new EventPass();
        populateTwoPages(pass);
        pass.loseReplyAt = 1;
        pass.run(0);
        Assertions.assertEquals(1, pass.calls.size());
        var first = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(171L, first.cursor.getUpper().get(4L));
        Assertions.assertEquals(pass.job.getFrozenCut().getCommitted(), first.cursor.getAfter());
        commitBase(pass.table, 4, 172);
        pass.table.getPartition(4).setVisibleVersionAndTime(172, 123461);
        pass.manifests.put(1172L, pass.published(1172L, Map.of(4L, 172L), 630));
        Mockito.when(pass.check.getPublished()).thenReturn(Map.of(73L, pass.first, 12L, pass.second));
        pass.loseReplyAt = 0;
        pass.run(128);
        Assertions.assertEquals(258, pass.reads);
        Assertions.assertEquals(258, pass.calls.size());
        var next = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(0, next.publishedSources);
        Assertions.assertEquals(169L, next.cursor.getAfter().get(4L));
        Assertions.assertEquals(first.cursor.getUpper(), next.cursor.getUpper());
        Assertions.assertNull(next.activation);
        pass.run(2);
        Assertions.assertEquals(4, pass.reads);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.loseReplyAt = 264;
        pass.run(0);
        Assertions.assertEquals(264, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void growingHeadCannotTurnAShortOriginalWindowIntoAPrivatePage() throws Exception {
        EventPass pass = new EventPass();
        pass.loseReplyAt = 1;
        pass.run(0);
        var first = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(43L, first.cursor.getUpper().get(4L));
        populateTwoPages(pass);
        Mockito.when(pass.check.getPublished()).thenReturn(Map.of(73L, pass.first, 12L, pass.second));
        pass.loseReplyAt = 0;
        pass.run(2);
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(6, result.publishedSources);
        Assertions.assertEquals(12, pass.reads);
        Assertions.assertEquals(first.cursor.getUpper(), result.cursor.getAfter());
        Assertions.assertNull(result.activation);
    }

    @Test
    void missingInitialReplicaStopsTheFullRangeBeforeLaterTransactions() throws Exception {
        EventPass pass = new EventPass();
        populateTwoPages(pass);
        Mockito.when(pass.check.getPublished()).thenReturn(Map.copyOf(pass.manifests));
        pass.run(128);
        pass.run(2);
        var finished = pass.recovery.lastObservation(pass.job).cursor.getAfter();
        pass.firstRead = reply -> {
            if (pass.reads == 1) {
                reply.getObserved().setVisibleVersion(999L);
            }
        };
        pass.run(0);
        // Transaction 73 spans two partitions with two replicas each.
        Assertions.assertEquals(4, pass.first.getProbe().getTargets().size());
        Assertions.assertEquals(4, pass.reads);
        Assertions.assertTrue(pass.calls.isEmpty());
        var partial = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(3, partial.publishedSources);
        Assertions.assertEquals(finished, partial.cursor.getAfter());
        Assertions.assertNull(partial.activation);
        Assertions.assertNull(partial.prepareActivation());
        pass.firstRead = reply -> {};
        pass.run(0);
        Assertions.assertEquals(524, pass.reads);
        Assertions.assertEquals(262, pass.calls.size());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void fullRangeDrainsAllReplicasOfTheRejectedTransaction() throws Exception {
        EventPass pass = completedPrivateRange();
        pass.firstRead = reply -> {
            if (pass.reads == 2) {
                reply.getObserved().setVisibleVersion(999L);
            }
        };
        pass.run(0);
        Assertions.assertEquals(4, pass.reads);
        Assertions.assertTrue(pass.calls.isEmpty());
        var partial = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(3, partial.publishedSources);
        Assertions.assertNull(partial.activation);
        Assertions.assertNull(partial.prepareActivation());
        pass.firstRead = reply -> {};
        pass.run(0);
        Assertions.assertEquals(12, pass.reads);
        Assertions.assertEquals(6, pass.calls.size());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void privatePagingReadsEachSourceOnceBeforeIndependentFullVerification() throws Exception {
        EventPass pass = new EventPass();
        populateTwoPages(pass);
        Mockito.when(pass.check.getPublished()).thenReturn(Map.copyOf(pass.manifests));
        pass.run(128);
        Assertions.assertEquals(258, pass.reads);
        Assertions.assertEquals(258, pass.calls.size());
        Assertions.assertEquals(0, pass.recovery.lastObservation(pass.job).publishedSources);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.run(2);
        Assertions.assertEquals(4, pass.reads);
        Assertions.assertEquals(4, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.run(0);
        Assertions.assertEquals(524, pass.reads);
        Assertions.assertEquals(262, pass.calls.size());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void privatePagingWithRollingSampleCannotCertifyALostFinalReply() throws Exception {
        EventPass pass = new EventPass();
        populateTwoPages(pass);
        Mockito.when(pass.check.getPublished()).thenReturn(Map.copyOf(pass.manifests));
        pass.run(128);
        pass.run(2);
        pass.loseReplyAt = 262;
        pass.run(0);
        Assertions.assertEquals(262, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.loseReplyAt = 0;
        pass.run(0);
        Assertions.assertEquals(524, pass.reads);
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void verifyOvertakenRangeDuringTheSameVisit() throws Exception {
        movingPrivatePages(false, 0, false, 1);
    }

    @Test
    void verifyBothPartitionsWhenTheLastPrivatePageFallsBehind() throws Exception {
        movingPrivatePages(true, 0, false, 1);
    }

    @Test
    void overtakenRangeDoesNotRetryMissingFreshReply() throws Exception {
        movingPrivatePages(true, 263, false, 1);
    }

    @Test
    void overtakenRangeRespectsAnExhaustedVisit() throws Exception {
        movingPrivatePages(false, 0, true, 1);
    }

    @Test
    void overtakenRangeDoesNotRetryMissingPageReply() throws Exception {
        movingPrivatePages(false, 259, false, 1);
    }

    @Test
    void sharedTailFitsTwoPagesWithBothPartitionsAtTheLimit() throws Exception {
        // 130 scheduled transactions plus 126 new ones. The last page can contain
        // 128 transactions even though each new transaction advances two partitions.
        movingPrivatePages(true, 0, false, 126, 262, 262);
    }

    @Test
    void sharedTailFitsWithOnePartitionAndAnEarlierJointTransaction() throws Exception {
        movingPrivatePages(false, 0, false, 126, 259, 259);
    }

    @Test
    void sharedTailAboveTwoPagesMustDeferBeforeReplicaCalls() throws Exception {
        movingPrivatePages(true, 0, false, 127, 262, 262);
    }

    @Test
    void sharedTailWithoutTheLastReplicaCannotCertifyTheRange() throws Exception {
        movingPrivatePages(true, 1028, false, 126, 262, 262);
    }

    @Test
    void sharedTailCannotRetryAMissingPrivateReply() throws Exception {
        movingPrivatePages(true, 262, false, 126, 259, 259);
    }

    @Test
    void largeMovingHistoryDefersItsFullRecheck() throws Exception {
        movingPrivatePages(false, 0, false, 127);
    }

    @Test
    void newCommitOnFirstReplyOfLastPage() throws Exception {
        movingPrivatePages(false, 0, false, 1, 259, 259);
    }

    @Test
    void bothPartitionsAdvanceOnFinalReply() throws Exception {
        movingPrivatePages(true, 0, false, 1, 262, 262);
    }

    @Test
    void missingRecheckAfterLastReply() throws Exception {
        movingPrivatePages(true, 263, false, 1, 262, 262);
    }

    @Test
    void lateBurstOutgrowsRemainingVisit() throws Exception {
        // One new version fits at the start of page two. The next 126 do not.
        movingPrivatePages(false, 0, false, 127, 3, 262);
    }

    @Test
    void onlyLateBurstOutgrowsRemainingVisit() throws Exception {
        movingPrivatePages(false, 0, false, 127, 259, 259);
    }

    private void movingPrivatePages(boolean both, int lose, boolean expired, int count) throws Exception {
        movingPrivatePages(both, lose, expired, count, 3, 3);
    }

    @Test
    void collectingWriterCommitsDuringLastPrivateReply() throws Exception {
        movingPrivatePages(false, 0, false, 1, 262, 262, ChangelogWritePlan.Status.COLLECTING);
    }

    @Test
    void lateJoinCommitsBothPartitionsDuringLastPrivateReply() throws Exception {
        movingPrivatePages(true, 0, false, 1, 262, 262, ChangelogWritePlan.Status.MAY_JOIN);
    }

    @Test
    void collectingWriterStillNeedsFreshReceiptsAcrossBothPartitions() throws Exception {
        movingPrivatePages(true, 263, false, 1, 259, 259, ChangelogWritePlan.Status.COLLECTING);
    }

    @Test
    void lateJoinCannotRetryMissingLastPageReceipt() throws Exception {
        movingPrivatePages(false, 262, false, 1, 259, 259, ChangelogWritePlan.Status.MAY_JOIN);
    }

    @Test
    void collectingWriterCannotExceedPrivatePageBudget() throws Exception {
        movingPrivatePages(true, 0, false, 127, 259, 259, ChangelogWritePlan.Status.COLLECTING);
    }

    @Test
    void unknownWriterDoesNotExtendFinalPage() throws Exception {
        movingPrivatePages(false, 0, false, 1, 262, 262, ChangelogWritePlan.Status.UNKNOWN);
    }

    @Test
    void legacyWriterDoesNotExtendFinalPage() throws Exception {
        movingPrivatePages(true, 0, false, 1, 262, 262, ChangelogWritePlan.Status.LEGACY_OR_STALE);
    }

    private void movingPrivatePages(boolean both, int lose, boolean expired, int count, int firstAt, int lastAt)
            throws Exception {
        movingPrivatePages(both, lose, expired, count, firstAt, lastAt, null);
    }

    @Test
    void precommittedStreamPublishesAsLastPrivateReplyArrives() throws Exception {
        movingPrivatePages(false, 0, false, 1, 262, 262, ChangelogWritePlan.Status.BE_UNVERIFIED);
    }

    @Test
    void precommittedStreamPublishesAcrossPartitionsDuringLastPage() throws Exception {
        movingPrivatePages(true, 0, false, 1, 259, 259, ChangelogWritePlan.Status.BE_UNVERIFIED);
    }

    @Test
    void precommittedTailStillNeedsFreshReplicaReceipts() throws Exception {
        movingPrivatePages(true, 263, false, 1, 262, 262, ChangelogWritePlan.Status.BE_UNVERIFIED);
    }

    @Test
    void precommittedTailCannotReplaceMissingPageReceipt() throws Exception {
        movingPrivatePages(false, 262, false, 1, 259, 259, ChangelogWritePlan.Status.BE_UNVERIFIED);
    }

    @Test
    void precommittedTailCannotExceedTheRemainingVisitBudget() throws Exception {
        movingPrivatePages(false, 0, false, 127, 259, 259, ChangelogWritePlan.Status.BE_UNVERIFIED);
    }

    private void movingPrivatePages(boolean both, int lose, boolean expired, int count, int firstAt, int lastAt,
            ChangelogWritePlan.Status pending) throws Exception {
        EventPass pass = new EventPass();
        populateTwoPages(pass);
        var manager = pass.env.getGlobalTransactionMgr();
        if (pending != null) {
            Mockito.when(pass.check.getPendingWrites()).thenReturn(Map.of(1172L, pending));
        }
        if (pending == ChangelogWritePlan.Status.BE_UNVERIFIED) {
            var versions = both ? Map.of(4L, 172L, 5L, 52L) : Map.of(4L, 172L);
            var probe = pass.published(1172L, versions, 630L).getProbe();
            Mockito.when(pass.check.getProbes()).thenReturn(Map.of(1172L, probe));
            Mockito.when(pass.check.isPrecommitted(1172L)).thenReturn(true);
            Mockito.when(pass.check.getPrecommitted()).thenReturn(Set.of(1172L));
            Mockito.when(pass.check.canInspectSealed(pass.job, manager))
                    .thenAnswer(call -> !pass.manifests.containsKey(1172L));
        }
        var initial = pending == null ? ChangelogWritePlan.CommitStatus.BE_UNVERIFIED
                : ChangelogWritePlan.CommitStatus.PENDING_WRITES;
        var next = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        Mockito.when(manager.recheckChangelogCommits(pass.table, next))
                .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check))
                .thenAnswer(call -> pass.manifests.containsKey(1172L)
                        ? ChangelogWritePlan.CommitStatus.CHANGED : initial);
        Mockito.when(manager.inspectChangelogCommits(pass.job))
                .thenAnswer(call -> pass.manifests.containsKey(1172L) ? next : pass.check);
        pass.starts.clear();
        pass.loseReplyAt = lose;
        pass.change = reply -> {
            int call = pass.calls.size();
            if (call == firstAt || call == lastAt) {
                int start = call == firstAt ? 1 : 2;
                int end = call == lastAt ? count : 1;
                Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                try {
                    for (long n = start; n <= end; n++) {
                        var versions = both ? Map.of(4L, 171 + n, 5L, 51 + n) : Map.of(4L, 171 + n);
                        pass.manifests.put(1171 + n, pass.published(1171 + n, versions, 629 + n));
                    }
                    commitBase(pass.table, 4, 171 + end);
                    pass.table.getPartition(4).setVisibleVersionAndTime(171 + end, 123471);
                    if (both) {
                        commitBase(pass.table, 5, 51 + end);
                        pass.table.getPartition(5).setVisibleVersionAndTime(51 + end, 123471);
                    }
                } finally {
                    pass.table.writeUnlock();
                }
            }
        };
        if (expired) {
            // The commit lands during derivation, after this page sampled the writer generation.
            pass.run(128);
            pass.run(2);
        } else {
            pass.recovery.schedule(pass.env, Runnable::run, pass, Long.MAX_VALUE);
        }
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(171 + count, pass.table.getPartition(4).getVisibleVersion());
        Assertions.assertFalse(pass.table.hasChangelog());
        Assertions.assertEquals(3, pass.journal.size());
        if (expired || lose != 0 || count > 126 || pending == ChangelogWritePlan.Status.UNKNOWN
                || pending == ChangelogWritePlan.Status.LEGACY_OR_STALE) {
            Assertions.assertNull(result.prepareActivation());
            Assertions.assertEquals(expired ? 4 : (lose == 0 ? 262 : lose), pass.calls.size(),
                    "missing tail reply must be checked once");
            Assertions.assertEquals(lose >= 259 && lose <= 262 ? 169L : 171L, result.cursor.getAfter().get(4L));
            return;
        }
        Assertions.assertNotNull(result.activation, "moving range deferred a full scheduler tick");
        var first = Map.of(4L, 41L, 5L, 50L);
        var second = Map.of(4L, 169L, 5L, 51L);
        Assertions.assertEquals(List.of(first, second, first, second, second, first), pass.starts);
        Assertions.assertEquals(524 + count * (both ? 4 : 2), pass.calls.size());
        Assertions.assertEquals(Map.of(4L, 171L + count, 5L, both ? 51L + count : 51L),
                result.activation.getCommitted());
        Assertions.assertEquals(Map.of(4L, 629L + count, 5L, both ? 629L + count : 500L),
                result.activation.getLastCommits());
    }

    @Test
    void firstPartitionMovesAsLastPageSamplesTransactions() throws Exception {
        movingSample(false, 0, true, true);
    }

    @Test
    void bothPartitionsMoveAsLastPageSamplesTransactions() throws Exception {
        movingSample(true, 0, true, true);
    }

    @Test
    void samplingRaceCannotRetryAMissingRecheck() throws Exception {
        movingSample(true, 263, true, true);
    }

    @Test
    void samplingRaceCannotUseAnInvisibleCommit() throws Exception {
        movingSample(true, 0, false, true);
    }

    @Test
    void samplingRaceCannotAdvancePastAnUnknownWriter() throws Exception {
        movingSample(false, 0, true, false);
    }

    @Test
    void samplingRaceCannotRetryAMissingPrivateReply() throws Exception {
        movingSample(false, 259, true, true);
    }

    private void movingSample(boolean both, int lost, boolean visible, boolean compatible) throws Exception {
        EventPass pass = new EventPass();
        populateTwoPages(pass);
        var manager = pass.env.getGlobalTransactionMgr();
        var fresh = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        if (!compatible) {
            Mockito.when(fresh.getPendingWrites()).thenReturn(Map.of(1173L, ChangelogWritePlan.Status.UNKNOWN));
        }
        Mockito.when(manager.recheckChangelogCommits(pass.table, fresh))
                .thenReturn(compatible ? ChangelogWritePlan.CommitStatus.BE_UNVERIFIED
                        : ChangelogWritePlan.CommitStatus.PENDING_WRITES);
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check))
                .thenAnswer(call -> pass.manifests.containsKey(1172L)
                        ? ChangelogWritePlan.CommitStatus.CHANGED : ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        AtomicLong scans = new AtomicLong();
        Mockito.when(manager.inspectChangelogCommits(pass.job)).thenAnswer(invocation -> {
            long scan = scans.incrementAndGet();
            if (scan == 2) {
                // The inspection captured the previous generation. Commit before the
                // table sample, so this page will observe CHANGED on its first recheck.
                Assertions.assertEquals(258, pass.calls.size());
                Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                try {
                    var versions = both ? Map.of(4L, 172L, 5L, 52L) : Map.of(4L, 172L);
                    pass.manifests.put(1172L, pass.published(1172, versions, 630));
                    versions.forEach((id, version) -> {
                        commitBase(pass.table, id, version);
                        if (visible || id == 4L) {
                            pass.table.getPartition(id).setVisibleVersionAndTime(version, 123471);
                        }
                    });
                } finally {
                    pass.table.writeUnlock();
                }
            }
            return scan > 2 ? fresh : pass.check;
        });
        pass.starts.clear();
        pass.loseReplyAt = lost;
        pass.recovery.schedule(pass.env, Runnable::run, pass, Long.MAX_VALUE);
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertFalse(pass.table.hasChangelog());
        Assertions.assertEquals(3, pass.journal.size());
        Assertions.assertEquals(172, pass.table.getPartition(4).getVisibleVersion());
        if (!visible || !compatible || lost != 0) {
            Assertions.assertNull(result.prepareActivation());
            Assertions.assertEquals(lost == 0 ? 262 : lost, pass.calls.size());
            Assertions.assertEquals(lost == 259 ? 169L : 171L, result.cursor.getAfter().get(4L));
            Assertions.assertEquals(lost == 259 ? 2 : 3, scans.get());
            return;
        }
        Assertions.assertNotNull(result.activation, "stale final sample deferred a full scheduler tick");
        Assertions.assertEquals(3, scans.get());
        var first = Map.of(4L, 41L, 5L, 50L);
        var second = Map.of(4L, 169L, 5L, 51L);
        Assertions.assertEquals(List.of(first, second, first, second, second, first), pass.starts);
        Assertions.assertEquals(262 + (both ? 266 : 264), pass.calls.size());
        Assertions.assertEquals(Map.of(4L, 172L, 5L, both ? 52L : 51L), result.activation.getCommitted());
        Assertions.assertEquals(Map.of(4L, 630L, 5L, both ? 630L : 500L), result.activation.getLastCommits());
    }

    @Test
    void backgroundVisitDrainsFrozenPagesButStillNeedsFreshVerification() throws Exception {
        EventPass pass = new EventPass();
        populateTwoPages(pass);
        pass.starts.clear();
        pass.recovery.schedule(pass.env, Runnable::run, pass, Long.MAX_VALUE);
        var tail = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(262, pass.calls.size());
        Assertions.assertEquals(List.of(Map.of(4L, 41L, 5L, 50L), Map.of(4L, 169L, 5L, 51L)), pass.starts);
        Assertions.assertTrue(tail.cursor.isComplete());
        Assertions.assertNull(tail.activation);
        pass.run(0);
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void writerAtAStalledPartialPageDoesNotRewindVerifiedWork() throws Exception {
        EventPass pass = new EventPass();
        commitBase(pass.table, 5, 52);
        pass.run(1);
        var progress = pass.recovery.lastObservation(pass.job).cursor;
        pass.run(0);
        Assertions.assertSame(progress, pass.recovery.lastObservation(pass.job).cursor);
        Assertions.assertEquals(0, pass.reads);
        var manager = pass.env.getGlobalTransactionMgr();
        AtomicLong samples = new AtomicLong();
        try (PendingWrite writer = new PendingWrite()) {
            Mockito.doAnswer(call -> {
                if (samples.incrementAndGet() == 1) {
                    writer.begin(pass.table);
                }
                return pass.check;
            }).when(manager).inspectChangelogCommits(pass.job);
            CompletableFuture.runAsync(() -> pass.recovery.schedule(pass.env, Runnable::run, pass, Long.MAX_VALUE))
                    .get(5, TimeUnit.SECONDS);
            Assertions.assertEquals(1, samples.get());
        }
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertNotNull(saved);
        Assertions.assertSame(progress, saved.cursor);
        Assertions.assertNull(saved.prepareActivation());
        pass.run(0);
        Assertions.assertEquals(0, pass.reads);
        pass.table.getPartition(5).setVisibleVersionAndTime(52, 123470);
        pass.manifests = new HashMap<>(pass.check.getPublished());
        pass.manifests.put(74L, pass.published(74, Map.of(5L, 52L), 502));
        pass.run(2);
        Assertions.assertEquals(List.of(501L, 501L, 502L, 502L),
                pass.calls.stream().map(TChangelogDeriveRequest::getEventTso).toList());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.run(0);
        Assertions.assertEquals(8, pass.calls.size());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    private EventPass completedPrivateRange() throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        EventPass pass = new EventPass(List.of(), false, false, table);
        pass.manifests = new HashMap<>(pass.check.getPublished());
        Mockito.when(pass.check.getPublished()).thenReturn(Map.of());
        pass.run(2);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        Assertions.assertTrue(pass.recovery.lastObservation(pass.job).cursor.isComplete());
        return pass;
    }

    @Test
    void completedPrivateRangeSurvivesTransientEntryWriter() throws Exception {
        missCompletedRangeEntry("retry");
    }

    @Test
    void entryWriterCannotReplaceTheLastDerivationReceipt() throws Exception {
        missCompletedRangeEntry("lost");
    }

    @Test
    void writerAtEntryKeepsOnlyThePositionOfAPendingScan() throws Exception {
        missCompletedRangeEntry("pending");
    }

    @Test
    void entryWriterCannotRetainACompletedRangeAcrossTerms() throws Exception {
        missCompletedRangeEntry("term");
    }

    @Test
    void entryWriterCannotRetainCompletedWorkAfterEndpointChange() throws Exception {
        missCompletedRangeEntry("endpoint");
    }

    @Test
    void entryWriterNeverRestoresAPriorAdmissionProof() throws Exception {
        missCompletedRangeEntry("admission");
    }

    @Test
    void resumeIntentReadKeepsTheCompletedPosition() throws Exception {
        missCompletedRangeEntry("retry", 3, 3);
    }

    @Test
    void resumeIntentReadCannotReplaceTheLastReply() throws Exception {
        missCompletedRangeEntry("lost", 3, 3);
    }

    @Test
    void resumeIntentReadKeepsOnlyThePendingPosition() throws Exception {
        missCompletedRangeEntry("pending", 3, 3);
    }

    @Test
    void finalIntentReadKeepsTheCompletedPosition() throws Exception {
        missCompletedRangeEntry("retry", 2, 3);
    }

    @Test
    void resumeIntentReadRejectsAnotherTerm() throws Exception {
        missCompletedRangeEntry("term", 3, 3);
    }

    @Test
    void resumeIntentReadRejectsAMovedEndpoint() throws Exception {
        missCompletedRangeEntry("endpoint", 3, 3);
    }

    @Test
    void resumeIntentReadCannotKeepAnAdmissionProof() throws Exception {
        missCompletedRangeEntry("admission", 3, 3);
    }

    @Test
    void finalIntentReadCannotKeepAnInvalidEndpoint() throws Exception {
        missCompletedRangeEntry("endpoint", 2, 3);
    }

    @Test
    void finalIntentReadCannotKeepAnotherTerm() throws Exception {
        missCompletedRangeEntry("term", 2, 3);
    }

    @Test
    void finalIntentReadRejectsAChangedSourcePeriod() throws Exception {
        missCompletedRangeEntry("period", 2, 2);
    }

    private void missCompletedRangeEntry(String mode) throws Exception {
        missCompletedRangeEntry(mode, 2, 2);
    }

    private void missCompletedRangeEntry(String mode, int first, int last) throws Exception {
        EventPass pass = completedPrivateRange();
        var table = pass.table;
        long epoch = pass.env.getEpoch();
        if (mode.equals("pending")) {
            collectingWriter(pass);
            pass.run(0, ChangelogWritePlan.CommitStatus.PENDING_WRITES);
            pass.run(0, ChangelogWritePlan.CommitStatus.PENDING_WRITES);
            Assertions.assertTrue(pass.calls.isEmpty());
        } else if (mode.equals("admission")) {
            pass.run(0);
            Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
        }
        var previous = pass.recovery.lastObservation(pass.job);
        Assertions.assertTrue(previous.cursor.isComplete());
        pass.calls.clear();
        pass.prefixes = 0;
        pass.reads = 0;
        AtomicLong probes = new AtomicLong();
        try (PendingWrite writer = new PendingWrite()) {
            Mockito.doAnswer(call -> {
                // Visit checks the job first, then resume reads it. The next probe checks
                // current ownership either in resume or after a deferred resume in visit.
                long probe = probes.incrementAndGet();
                if (probe == first) {
                    writer.begin(table);
                }
                if (first <= probe && probe <= last) {
                    Assertions.assertFalse((boolean) call.callRealMethod());
                    if (probe < last) {
                        return false;
                    }
                    writer.close();
                    if (mode.equals("period")) {
                        Mockito.doReturn(pass.job.getSourcePeriodId() + 1).when(table).getChangelogPeriodId();
                    }
                    if (mode.equals("term")) {
                        Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
                    }
                    if (mode.equals("endpoint")) {
                        pass.endpoint = () -> false;
                    }
                    return false;
                }
                return call.callRealMethod();
            }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
            pass.recovery.schedule(pass.env, Runnable::run, pass, Long.MAX_VALUE);
        }
        Assertions.assertTrue(probes.get() >= last);
        Assertions.assertFalse(table.isWriteLocked());
        Assertions.assertTrue(pass.calls.isEmpty());
        Assertions.assertEquals(0, pass.prefixes);
        Assertions.assertEquals(0, pass.reads);
        Assertions.assertFalse(table.hasChangelog());
        Assertions.assertEquals(3, pass.journal.size());
        var retained = pass.recovery.lastObservation(pass.job);
        if (mode.equals("term") || mode.equals("endpoint") || mode.equals("admission")
                || mode.equals("period")) {
            Assertions.assertNull(retained);
            return;
        }
        Assertions.assertSame(previous, retained, "transient entry writer lost completed position");
        Assertions.assertNull(retained.prepareActivation());
        if (mode.equals("pending")) {
            pass.run(0, ChangelogWritePlan.CommitStatus.PENDING_WRITES);
            Assertions.assertTrue(pass.calls.isEmpty());
            Assertions.assertNull(pass.recovery.lastObservation(pass.job).prepareActivation());
            return;
        }
        if (mode.equals("lost")) {
            pass.loseReplyAt = 6;
            pass.run(0);
            Assertions.assertEquals(6, pass.calls.size());
            Assertions.assertNull(pass.recovery.lastObservation(pass.job).prepareActivation());
            pass.loseReplyAt = 0;
        }
        pass.run(0);
        Assertions.assertEquals(6, pass.calls.size());
        Assertions.assertEquals(12, pass.reads);
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void shortWriterBetweenPublishedReadsKeepsTheBoundedScan() throws Exception {
        checkWriterDuringPublishedScan(1, false);
    }

    @Test
    void shortWriterAtPublishedCommitRecheckKeepsTheBoundedScan() throws Exception {
        checkWriterDuringPublishedScan(2, false);
    }

    @Test
    void shortWriterAtIndependentIntentReadKeepsTheBoundedScan() throws Exception {
        checkWriterDuringPublishedScan(3, false);
    }

    @Test
    void resumedPublishedScanStillRequiresTheLastReply() throws Exception {
        checkWriterDuringPublishedScan(3, true);
    }

    private void checkWriterDuringPublishedScan(int blockAt, boolean loseLast) throws Exception {
        EventPass pass = completedPrivateRange();
        AtomicLong attempts = new AtomicLong();
        AtomicLong misses = new AtomicLong();
        try (PendingWrite writer = new PendingWrite()) {
            Mockito.doAnswer(call -> {
                if (pass.reads == 1 && pass.prefixes == 0 && attempts.incrementAndGet() == blockAt) {
                    writer.begin(pass.table);
                    boolean acquired = (boolean) call.callRealMethod();
                    writer.close();
                    Assertions.assertFalse(acquired);
                    misses.incrementAndGet();
                    return false;
                }
                return call.callRealMethod();
            }).when(pass.table).tryReadLock(0, TimeUnit.MILLISECONDS);
            pass.loseReplyAt = loseLast ? 6 : 0;
            pass.run(0);
            Assertions.assertEquals(1, misses.get());
            Assertions.assertEquals(6, pass.calls.size());
            Assertions.assertEquals(6, new HashSet<>(pass.calls).size());
            Assertions.assertEquals(12, pass.reads);
            Assertions.assertEquals(loseLast, pass.recovery.lastObservation(pass.job).activation == null);
        }
    }

    @Test
    void leadershipChangeAtPublishedIntentReadStopsBeforeAnotherRpc() throws Exception {
        EventPass pass = completedPrivateRange();
        long epoch = pass.env.getEpoch();
        AtomicLong attempts = new AtomicLong();
        AtomicLong retirementChecks = new AtomicLong();
        Mockito.doAnswer(call -> {
            if (pass.reads != 1 || pass.prefixes != 0) {
                return call.callRealMethod();
            }
            // Recovery.visit also checks released jobs once in its finally block.
            // Count it separately so an extra retry in inspectPublished cannot pass.
            String caller = StackWalker.getInstance().walk(frames -> frames
                    .filter(frame -> frame.getClassName().startsWith(ChangelogPreparation.class.getName())
                            || frame.getClassName().equals(ChangelogStagedSchema.class.getName()))
                    .findFirst().orElseThrow().getMethodName());
            if ("visit".equals(caller)) {
                retirementChecks.incrementAndGet();
                return call.callRealMethod();
            }
            if (attempts.incrementAndGet() == 3) {
                Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
                return false;
            }
            return call.callRealMethod();
        }).when(pass.table).tryReadLock(0, TimeUnit.MILLISECONDS);
        pass.calls.clear();
        pass.reads = 0;
        pass.prefixes = 0;
        pass.recovery.schedule(pass.env, Runnable::run, pass, 0);
        Assertions.assertEquals(3, attempts.get());
        Assertions.assertEquals(1, retirementChecks.get());
        Assertions.assertEquals(1, pass.reads);
        Assertions.assertTrue(pass.calls.isEmpty());
        Assertions.assertFalse(pass.table.hasChangelog());
    }

    @Test
    void firstPartitionCheckSurvivesAWriterFinishingBeforeTheRetry() throws Exception {
        verifyFirstPartitionCollision(false, false);
    }

    @Test
    void firstPartitionRetryCannotCertifyAMissingReply() throws Exception {
        verifyFirstPartitionCollision(false, true);
    }

    @Test
    void firstPartitionRetryCannotFollowAChangedTerm() throws Exception {
        verifyFirstPartitionCollision(true, false);
    }

    private void verifyFirstPartitionCollision(boolean stepDown, boolean lose) throws Exception {
        EventPass pass = completedPrivateRange();
        var sender = Mockito.mock(ChangelogStagedSchema.PairSender.class);
        var armed = new AtomicBoolean();
        var missed = new AtomicLong();
        long epoch = pass.env.getEpoch();
        pass.calls.clear();
        pass.reads = 0;
        pass.loseReplyAt = lose ? 6 : 0;
        try (PendingWrite writer = new PendingWrite()) {
            Mockito.doAnswer(call -> {
                var bound = pass.bind(pass.table, pass.job);
                writer.begin(pass.table);
                armed.set(true);
                return bound;
            }).when(sender).bind(pass.table, pass.job);
            Mockito.doAnswer(call -> {
                if (armed.compareAndSet(true, false)) {
                    Assertions.assertFalse((boolean) call.callRealMethod());
                    writer.close();
                    missed.incrementAndGet();
                    if (stepDown) {
                        Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
                    }
                    return false;
                }
                return call.callRealMethod();
            }).when(pass.table).tryReadLock(0, TimeUnit.MILLISECONDS);
            pass.recovery.schedule(pass.env, Runnable::run, sender, 0);
        }
        Assertions.assertEquals(1, missed.get());
        Assertions.assertFalse(pass.table.hasChangelog());
        Assertions.assertEquals(3, pass.journal.size());
        var last = pass.recovery.lastObservation(pass.job);
        if (stepDown) {
            Assertions.assertTrue(last == null || last.activation == null);
            Assertions.assertEquals(0, pass.reads);
            Assertions.assertTrue(pass.calls.isEmpty());
            return;
        }
        Assertions.assertEquals(6, pass.calls.size(), "first partition collision discarded the verified position");
        Assertions.assertEquals(6, new HashSet<>(pass.calls).size());
        Assertions.assertEquals(12, pass.reads);
        Assertions.assertNotNull(last);
        Assertions.assertEquals(lose, last.activation == null);
    }

    @Test
    void briefQueuedWritersCanReleaseDuringTheSamePrivateScan() throws Exception {
        shortQueues("complete");
    }

    @Test
    void briefQueuedWritersStillNeedTheLastDerivation() throws Exception {
        shortQueues("lost");
    }

    @Test
    void briefQueuedWritersCannotCrossAnElection() throws Exception {
        shortQueues("term");
    }

    @Test
    void briefQueuedWritersCannotChangeAnEndpoint() throws Exception {
        shortQueues("restart");
    }

    @Test
    void persistentQueueConsumesTheSharedScanBudget() throws Exception {
        shortQueues("stuck");
    }

    @Test
    void briefQueuedWritersCannotChangeTheSourcePeriod() throws Exception {
        shortQueues("period");
    }

    private void shortQueues(String mode) throws Exception {
        EventPass pass = completedPrivateRange();
        OlapTable table = pass.table;
        Thread observer = Thread.currentThread();
        long epoch = pass.env.getEpoch();
        long period = table.getChangelogPeriodId();
        pass.reads = 0;
        pass.prefixes = 0;
        pass.calls.clear();
        pass.loseReplyAt = mode.equals("lost") ? 6 : 0;
        var count = new AtomicLong();
        var polls = new AtomicLong();
        var unpark = new AtomicReference<Runnable>();
        // An old reader holds the lock. A queued writer wins the next probe
        // even though isWriteLocked() is false throughout the collision.
        Mockito.doAnswer(call -> {
            long n = count.get();
            if (Thread.currentThread() != observer || unpark.get() != null
                    || !((n < 5 && pass.prefixes == 0 && pass.reads == n + 1)
                        || (n == 5 && pass.calls.size() == 1))) {
                return call.callRealMethod();
            }
            var held = new CompletableFuture<Void>();
            var release = new CompletableFuture<Void>();
            var writer = new CompletableFuture<Void>();
            var reader = CompletableFuture.runAsync(() -> {
                table.readLock();
                try {
                    held.complete(null);
                    release.orTimeout(15, TimeUnit.SECONDS).join();
                } finally {
                    table.readUnlock();
                }
            });
            held.get(5, TimeUnit.SECONDS);
            queueWriter(table, writer);
            Assertions.assertFalse((boolean) call.callRealMethod());
            count.incrementAndGet();
            polls.set(0);
            unpark.set(() -> {
                release.complete(null);
                reader.orTimeout(5, TimeUnit.SECONDS).join();
                writer.orTimeout(5, TimeUnit.SECONDS).join();
            });
            return false;
        }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
        Mockito.doAnswer(call -> {
            boolean held = (boolean) call.callRealMethod();
            if (Thread.currentThread() == observer && unpark.get() != null) {
                Assertions.assertFalse(held);
                Assertions.assertTrue(table.hasChangelogLockWaiters());
                if (polls.incrementAndGet() == 2 && !mode.equals("stuck")) {
                    unpark.getAndSet(null).run();
                    if (count.get() == 3) {
                        if (mode.equals("term")) {
                            Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
                        } else if (mode.equals("restart")) {
                            pass.endpoint = () -> false;
                        } else if (mode.equals("period")) {
                            Mockito.doReturn(period + 1).when(table).getChangelogPeriodId();
                        }
                    }
                }
            }
            return held;
        }).when(table).isWriteLocked();
        try {
            pass.recovery.schedule(pass.env, Runnable::run, pass, 0);
        } finally {
            Runnable close = unpark.getAndSet(null);
            if (close != null) {
                close.run();
            }
        }
        Assertions.assertFalse(table.hasChangelogLockWaiters());
        Assertions.assertFalse(table.hasChangelog());
        Assertions.assertEquals(3, pass.journal.size());
        var last = pass.recovery.lastObservation(pass.job);
        if (mode.equals("complete") || mode.equals("lost")) {
            Assertions.assertEquals(6, count.get());
            Assertions.assertEquals(6, pass.calls.size(), "brief queues exhausted the private scan");
            Assertions.assertEquals(6, new HashSet<>(pass.calls).size());
            Assertions.assertEquals(12, pass.reads);
            Assertions.assertNotNull(last);
            Assertions.assertEquals(mode.equals("lost"), last.activation == null);
        } else {
            Assertions.assertTrue(count.get() >= (mode.equals("stuck") ? 1 : 3));
            Assertions.assertTrue(last == null || last.activation == null);
            Assertions.assertTrue(pass.calls.isEmpty());
        }
    }

    @Test
    void briefIndependentFlushesShareTimeAcrossPublishedAndPrivateReads() throws Exception {
        verifyIndependentFlushes(false, false);
    }

    @Test
    void independentFlushesCannotReplaceAMissingFinalDerivation() throws Exception {
        verifyIndependentFlushes(false, true);
    }

    @Test
    void independentFlushesCannotFollowANewTerm() throws Exception {
        verifyIndependentFlushes(true, false);
    }

    private void verifyIndependentFlushes(boolean stepDown, boolean lose) throws Exception {
        EventPass pass = completedPrivateRange();
        var count = new AtomicLong();
        var owner = new AtomicReference<PendingWrite>();
        var observer = Thread.currentThread();
        long epoch = pass.env.getEpoch();
        pass.calls.clear();
        pass.prefixes = 0;
        pass.reads = 0;
        pass.loseReplyAt = lose ? 6 : 0;
        // Five distinct writers during the independent reads, then one during derivation.
        // Each one releases at the first positive lock hint, before the observer sleeps.
        Mockito.doAnswer(call -> {
            long stage = count.get();
            if (Thread.currentThread() == observer && ((stage < 5 && pass.prefixes == 0
                    && pass.reads == stage + 1) || (stage == 5 && pass.calls.size() == 1))) {
                var writer = new PendingWrite();
                Assertions.assertTrue(owner.compareAndSet(null, writer));
                writer.begin(pass.table);
                Assertions.assertFalse((boolean) call.callRealMethod());
                return false;
            }
            return call.callRealMethod();
        }).when(pass.table).tryReadLock(0, TimeUnit.MILLISECONDS);
        Mockito.doAnswer(call -> {
            boolean held = (boolean) call.callRealMethod();
            if (held && Thread.currentThread() == observer) {
                PendingWrite writer = owner.getAndSet(null);
                if (writer != null) {
                    writer.close();
                    if (count.incrementAndGet() == 6 && stepDown) {
                        Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
                    }
                }
            }
            return held;
        }).when(pass.table).isWriteLocked();
        try {
            pass.recovery.schedule(pass.env, Runnable::run, pass, 0);
        } finally {
            PendingWrite writer = owner.getAndSet(null);
            if (writer != null) {
                writer.close();
            }
        }
        Assertions.assertEquals(6, count.get());
        Assertions.assertFalse(pass.table.hasChangelog());
        Assertions.assertEquals(3, pass.journal.size());
        var last = pass.recovery.lastObservation(pass.job);
        if (stepDown) {
            Assertions.assertTrue(last == null || last.activation == null);
            Assertions.assertEquals(1, pass.calls.size());
            return;
        }
        Assertions.assertEquals(6, pass.calls.size(), "short independent flushes discarded the scan");
        Assertions.assertEquals(6, new HashSet<>(pass.calls).size());
        Assertions.assertEquals(12, pass.reads);
        Assertions.assertNotNull(last);
        Assertions.assertEquals(lose, last.activation == null);
    }

    @Test
    void publishedReadsAndPrivateDerivationShareOneBudget() throws Exception {
        EventPass pass = completedPrivateRange();
        AtomicLong misses = new AtomicLong();
        Mockito.doAnswer(call -> {
            if ((pass.reads == 1 && pass.prefixes == 0 && misses.get() < 3)
                    || (pass.calls.size() == 1 && misses.get() < 6)) {
                misses.incrementAndGet();
                return false;
            }
            return call.callRealMethod();
        }).when(pass.table).tryReadLock(0, TimeUnit.MILLISECONDS);
        pass.calls.clear();
        pass.reads = 0;
        pass.prefixes = 0;
        pass.recovery.schedule(pass.env, Runnable::run, pass, 0);
        Assertions.assertEquals(6, misses.get());
        Assertions.assertEquals(1, pass.calls.size());
        var last = pass.recovery.lastObservation(pass.job);
        Assertions.assertTrue(last == null || last.activation == null);
        Assertions.assertFalse(pass.table.hasChangelog());
    }

    @Test
    void shortWriterBetweenDerivationRepliesPreservesConfirmedCalls() throws Exception {
        verifyWriterBetweenDerivations(1);
    }

    @Test
    void shortWriterDuringCommitRecheckPreservesConfirmedCalls() throws Exception {
        verifyWriterBetweenDerivations(2);
    }

    private void verifyWriterBetweenDerivations(int blockAt) throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        EventPass pass = new EventPass(List.of(), false, false, table);
        AtomicLong attempts = new AtomicLong();
        AtomicLong misses = new AtomicLong();
        try (PendingWrite writer = new PendingWrite()) {
            Mockito.doAnswer(call -> {
                if (pass.calls.size() == 1 && attempts.incrementAndGet() == blockAt) {
                    writer.begin(table);
                    boolean acquired = (boolean) call.callRealMethod();
                    writer.close();
                    Assertions.assertFalse(acquired);
                    misses.incrementAndGet();
                    return false;
                }
                return call.callRealMethod();
            }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
            var page = pass.observe();
            Assertions.assertEquals(1, misses.get());
            Assertions.assertEquals(6, pass.calls.size());
            Assertions.assertEquals(6, new HashSet<>(pass.calls).size());
            Assertions.assertEquals(12, pass.reads);
            Assertions.assertNotNull(page);
            Assertions.assertEquals(2, page.derivedTransactions);
        }
    }

    @Test
    void privateScanYieldsToOneFlushWithoutRepeatingAReplica() throws Exception {
        privateScanDuringFlush(false, false, false, false);
    }

    @Test
    void privateScanChecksTheLockAfterAFalseIdleHint() throws Exception {
        privateScanDuringFlush(true, false, false, false);
    }

    @Test
    void privateScanChecksLeadershipAfterTheFlush() throws Exception {
        privateScanDuringFlush(false, true, false, false);
    }

    @Test
    void privateScanCannotOutwaitAPersistentWriter() throws Exception {
        privateScanDuringFlush(false, false, true, false);
    }

    @Test
    void privateScanCannotCertifyALostReplyAfterTheFlush() throws Exception {
        privateScanDuringFlush(false, false, false, true);
    }

    private void privateScanDuringFlush(boolean stale, boolean stepDown, boolean persistent, boolean lost)
            throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        EventPass pass = new EventPass(List.of(), false, false, table);
        long epoch = pass.env.getEpoch();
        var misses = new AtomicLong();
        var hints = new AtomicLong();
        var started = new AtomicBoolean();
        var released = new AtomicBoolean();
        pass.loseReplyAt = lost ? 6 : 0;
        try (PendingWrite writer = new PendingWrite()) {
            Mockito.doAnswer(call -> {
                if (pass.calls.size() == 1 && started.compareAndSet(false, true)) {
                    writer.begin(table);
                }
                boolean acquired = (boolean) call.callRealMethod();
                if (!acquired) {
                    misses.incrementAndGet();
                }
                return acquired;
            }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
            Mockito.doAnswer(call -> {
                if (!started.get() || released.get()) {
                    return call.callRealMethod();
                }
                long hint = hints.incrementAndGet();
                if (stale && hint == 2) {
                    return false;
                }
                if (!persistent && hint == 7) {
                    writer.close();
                    released.set(true);
                    if (stepDown) {
                        Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
                    }
                }
                return call.callRealMethod();
            }).when(table).isWriteLocked();
            var page = pass.observe();
            Assertions.assertEquals(persistent || stepDown ? 1 : 6, pass.calls.size(),
                    "private scan lost the page during one flush");
            Assertions.assertEquals(pass.calls.size(), new HashSet<>(pass.calls).size());
            Assertions.assertTrue(hints.get() >= 7);
            // A persistent writer also refuses the unconditional final intent check.
            // It must not receive a second RPC or leave any usable observation.
            Assertions.assertEquals(stale || persistent ? 2 : 1, misses.get());
            if (persistent) {
                Assertions.assertNull(page);
            }
            if (persistent || stepDown || lost) {
                Assertions.assertTrue(page == null || page.activation == null);
            } else {
                Assertions.assertNotNull(page);
                Assertions.assertEquals(2, page.derivedTransactions);
                Assertions.assertEquals(12, pass.reads);
            }
        }
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void privateDerivationBackoffCannotFollowANewLeader() throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        EventPass pass = new EventPass(List.of(), false, false, table);
        long epoch = pass.env.getEpoch();
        AtomicLong misses = new AtomicLong();
        Mockito.doAnswer(call -> {
            if (pass.calls.size() == 1 && misses.compareAndSet(0, 1)) {
                Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
                return false;
            }
            return call.callRealMethod();
        }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
        Assertions.assertNull(pass.observe());
        Assertions.assertEquals(1, misses.get());
        Assertions.assertEquals(1, pass.calls.size());
    }

    @Test
    void privateDerivationsShareThePrefixBudget() throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        EventPass pass = new EventPass(List.of(), false, false, table);
        AtomicLong misses = new AtomicLong();
        Mockito.doAnswer(call -> {
            if ((pass.prefixes == 1 && misses.get() < 3) || (pass.calls.size() == 1 && misses.get() < 6)) {
                misses.incrementAndGet();
                return false;
            }
            return call.callRealMethod();
        }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
        var page = pass.observe();
        Assertions.assertEquals(6, misses.get());
        Assertions.assertEquals(1, pass.calls.size());
        Assertions.assertTrue(page == null || page.activation == null);
    }

    @Test
    void shortWriterBetweenPrefixCallsDoesNotDiscardThePage() throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        EventPass pass = new EventPass(List.of(), false, false, table);
        AtomicLong misses = new AtomicLong();
        try (PendingWrite writer = new PendingWrite()) {
            Mockito.doAnswer(call -> {
                if (pass.prefixes == 1 && misses.get() == 0) {
                    writer.begin(table);
                    boolean acquired = (boolean) call.callRealMethod();
                    writer.close();
                    Assertions.assertFalse(acquired);
                    misses.incrementAndGet();
                    return false;
                }
                return call.callRealMethod();
            }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
            var page = pass.observe();
            Assertions.assertEquals(1, misses.get());
            Assertions.assertNotNull(page);
            Assertions.assertEquals(2, pass.prefixes);
            Assertions.assertEquals(2, page.derivedTransactions);
        }
    }

    @Test
    void catchUpReadBackoffCannotFollowANewLeader() throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        EventPass pass = new EventPass(List.of(), false, false, table);
        long epoch = pass.env.getEpoch();
        AtomicLong misses = new AtomicLong();
        Mockito.doAnswer(call -> {
            if (pass.prefixes == 1 && misses.compareAndSet(0, 1)) {
                Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
                return false;
            }
            return call.callRealMethod();
        }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
        Assertions.assertNull(pass.observe());
        Assertions.assertEquals(1, misses.get());
        Assertions.assertEquals(1, pass.prefixes);
        Assertions.assertTrue(pass.calls.isEmpty());
    }

    @Test
    void catchUpBackoffIsBoundedAndDoesNotRepeatTheFirstRequest() throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        EventPass pass = new EventPass(List.of(), false, false, table);
        AtomicLong misses = new AtomicLong();
        Mockito.doAnswer(call -> {
            if (pass.prefixes == 1) {
                Assertions.assertTrue(misses.incrementAndGet() <= 6);
                return false;
            }
            return call.callRealMethod();
        }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
        Assertions.assertNull(pass.observe());
        Assertions.assertEquals(6, misses.get());
        Assertions.assertEquals(1, pass.prefixes);
        Assertions.assertTrue(pass.calls.isEmpty());
    }

    @Test
    void shortWriterFinishingBeforeRecoveryChecksTheLockDoesNotRewindThePage() throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        EventPass pass = new EventPass(List.of(), false, false, table);
        populateTwoPages(pass);
        pass.starts.clear();
        AtomicLong samples = new AtomicLong();
        AtomicLong misses = new AtomicLong();
        var manager = pass.env.getGlobalTransactionMgr();
        try (PendingWrite writer = new PendingWrite()) {
            Mockito.doAnswer(call -> {
                if (samples.incrementAndGet() == 2) {
                    writer.begin(table);
                }
                return pass.check;
            }).when(manager).inspectChangelogCommits(pass.job);
            Mockito.doAnswer(call -> {
                boolean acquired = (boolean) call.callRealMethod();
                if (!acquired) {
                    misses.incrementAndGet();
                    // Complete the actual writer before the caller sees its failed try-lock.
                    writer.close();
                }
                return acquired;
            }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
            pass.recovery.schedule(pass.env, Runnable::run, pass, Long.MAX_VALUE);
            Assertions.assertEquals(1, misses.get());
            Assertions.assertEquals(2, samples.get());
            Assertions.assertFalse(table.isWriteLocked());
        }
        Assertions.assertEquals(258, pass.calls.size());
        var retained = pass.recovery.lastObservation(pass.job);
        Assertions.assertNotNull(retained);
        Assertions.assertNull(retained.prepareActivation());
        Assertions.assertEquals(Map.of(4L, 169L, 5L, 51L), retained.cursor.getAfter());
        pass.run(2);
        Assertions.assertEquals(4, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.run(0);
        Assertions.assertEquals(524, pass.reads);
        Assertions.assertEquals(262, pass.calls.size());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void firstPageResumesBeforeScanningTheFirstPartition() throws Exception {
        firstPageAfterPrefix(0, 1, false);
    }

    @Test
    void firstPageResumesBeforeScanningTheLastPartition() throws Exception {
        firstPageAfterPrefix(1, 1, false);
    }

    @Test
    void firstPagePlacementCannotFollowANewTerm() throws Exception {
        firstPageAfterPrefix(1, 1, true);
    }

    @Test
    void firstPageSharesThePrefixBudgetWithPlacement() throws Exception {
        firstPageAfterPrefix(0, 6, false);
    }

    private void firstPageAfterPrefix(int partition, int busy, boolean stepDown) throws Exception {
        var table = Mockito.spy(existingTable());
        EventPass pass = new EventPass(List.of(), false, false, table);
        long epoch = pass.env.getEpoch();
        AtomicLong probes = new AtomicLong();
        AtomicLong misses = new AtomicLong();
        // After both prefix replies, the first read checks ownership. Interrupt
        // a partition boundary before the first page has any saved position.
        Mockito.doAnswer(call -> {
            if (pass.prefixes == 2 && probes.getAndIncrement() >= 1 + partition && misses.get() < busy) {
                try (PendingWrite writer = new PendingWrite()) {
                    writer.begin(table);
                    Assertions.assertFalse((boolean) call.callRealMethod());
                    misses.incrementAndGet();
                    if (stepDown) {
                        Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
                    }
                    return false;
                }
            }
            return call.callRealMethod();
        }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
        var page = pass.observe();
        Assertions.assertEquals(2, pass.prefixes);
        Assertions.assertEquals(3, pass.journal.size());
        Assertions.assertFalse(table.hasChangelog());
        if (stepDown || busy > 1) {
            Assertions.assertNull(page);
            Assertions.assertTrue(pass.calls.isEmpty());
        } else {
            Assertions.assertNotNull(page, "lost the first page before reading the partition");
            Assertions.assertEquals(2, page.derivedTransactions);
            Assertions.assertNotNull(page.activation);
        }
        Assertions.assertEquals(busy, misses.get(), "wrong first page placement budget");
    }

    @Test
    void firstPostPrefixPartitionKeepsTheLastPrivatePage() throws Exception {
        contendOnPostPrefixPartition(0, false, false, false);
    }

    @Test
    void lastPostPrefixPartitionKeepsTheLastPrivatePage() throws Exception {
        contendOnPostPrefixPartition(1, false, false, false);
    }

    @Test
    void shortPostPrefixWriterCannotRepeatThePrefix() throws Exception {
        contendOnPostPrefixPartition(1, true, false, false);
    }

    @Test
    void postPrefixWriterCannotKeepAFormerLeadersPage() throws Exception {
        contendOnPostPrefixPartition(1, false, true, false);
    }

    @Test
    void postPrefixWriterCannotKeepAMovedEndpoint() throws Exception {
        contendOnPostPrefixPartition(0, false, false, true);
    }

    @Test
    void resampledPrivatePageRetriesBeforeReadingItsFirstPartition() throws Exception {
        contendOnPostPrefixPartition(0, true, false, false, true);
    }

    @Test
    void resampledPrivatePageDoesNotRepeatItsFirstPartition() throws Exception {
        contendOnPostPrefixPartition(1, true, false, false, true);
    }

    @Test
    void resampledPrivatePageKeepsOnlyThePriorPositionOnExhaustion() throws Exception {
        contendOnPostPrefixPartition(1, false, false, false, true);
    }

    @Test
    void resampledPrivatePageDropsThePositionOnElection() throws Exception {
        contendOnPostPrefixPartition(0, false, true, false, true);
    }

    @Test
    void resampledPrivatePageDropsThePositionOnReplicaMove() throws Exception {
        contendOnPostPrefixPartition(1, false, false, true, true);
    }

    private void contendOnPostPrefixPartition(int partition, boolean brief, boolean stepDown, boolean moved)
            throws Exception {
        contendOnPostPrefixPartition(partition, brief, stepDown, moved, false);
    }

    private void contendOnPostPrefixPartition(int partition, boolean brief, boolean stepDown, boolean moved,
            boolean afterSample) throws Exception {
        var table = Mockito.spy(existingTable());
        EventPass pass = new EventPass(List.of(), false, false, table);
        populateTwoPages(pass);
        pass.run(128);
        var previous = pass.recovery.lastObservation(pass.job);
        Assertions.assertFalse(previous.cursor.isComplete());
        long epoch = pass.env.getEpoch();
        pass.calls.clear();
        pass.prefixes = 0;
        pass.reads = 0;
        AtomicLong probes = new AtomicLong();
        AtomicLong misses = new AtomicLong();
        // Count only placement probes. Each of the two walks starts at the first
        // partition, with a fresh commit sample separating them.
        long target = (afterSample ? 2 : 0) + partition;
        Mockito.doAnswer(call -> {
            if (pass.prefixes == 2 && pass.calls.isEmpty()
                    && StackWalker.getInstance().walk(frames -> frames.anyMatch(frame ->
                            frame.getClassName().equals(ChangelogStagedSchema.class.getName())
                                    && frame.getMethodName().equals("scanPlacement")))
                    && probes.getAndIncrement() >= target && misses.get() < (brief ? 1 : 6)) {
                try (PendingWrite writer = new PendingWrite()) {
                    writer.begin(table);
                    Assertions.assertFalse((boolean) call.callRealMethod());
                    if (misses.incrementAndGet() == 1) {
                        if (stepDown) {
                            Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
                        }
                        if (moved) {
                            pass.endpoint = () -> false;
                        }
                    }
                    return false;
                }
            }
            return call.callRealMethod();
        }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
        pass.recovery.schedule(pass.env, Runnable::run, pass, 0);
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(2, pass.prefixes);
        Assertions.assertEquals(3, pass.journal.size());
        Assertions.assertFalse(table.hasChangelog());
        Assertions.assertTrue(misses.get() > 0);
        if (stepDown || moved) {
            Assertions.assertNull(saved, "untrusted position after private placement contention");
            Assertions.assertTrue(pass.calls.isEmpty());
            return;
        }
        if (brief) {
            Assertions.assertNotNull(saved, "a short post-prefix writer lost both replies");
            Assertions.assertTrue(saved.cursor.isComplete(), "short writer interrupted private placement");
            Assertions.assertEquals(5, probes.get(), "private placement repeated a partition");
            Assertions.assertEquals(1, misses.get());
        } else {
            Assertions.assertSame(previous, saved, "post-prefix writer erased the saved private page");
            Assertions.assertNull(saved.prepareActivation());
            Assertions.assertTrue(pass.calls.isEmpty());
            Assertions.assertEquals(6, misses.get());
            pass.run(2);
        }
        Assertions.assertEquals(4, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.run(0);
        Assertions.assertEquals(524, pass.reads);
        Assertions.assertEquals(262, pass.calls.size());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void releasedWriterAtFinalIntentKeepsOnlyPriorPrivatePage() throws Exception {
        releaseAfterLastProbe(0, false, false);
    }

    @Test
    void releasedWriterBetweenPrefixesKeepsOnlyPriorPrivatePage() throws Exception {
        releaseAfterLastProbe(1, false, false);
    }

    @Test
    void releasedWriterAfterPrefixesKeepsOnlyPriorPrivatePage() throws Exception {
        releaseAfterLastProbe(2, false, false);
    }

    @Test
    void releasedWriterCannotRestoreAPageAcrossTerms() throws Exception {
        releaseAfterLastProbe(0, true, false);
    }

    @Test
    void releasedWriterCannotRestoreAPageAfterEndpointMoves() throws Exception {
        releaseAfterLastProbe(0, false, true);
    }

    @Test
    void releasedWriterAtCommitSnapshotKeepsOnlyThePriorPage() throws Exception {
        releaseAfterLastProbe(2, false, false, true);
    }

    @Test
    void releasedWriterAtCommitSnapshotCannotChangeTerm() throws Exception {
        releaseAfterLastProbe(2, true, false, true);
    }

    @Test
    void releasedWriterAtCommitSnapshotCannotMoveEndpoints() throws Exception {
        releaseAfterLastProbe(2, false, true, true);
    }

    @Test
    void rejectedPrefixThenBusyIntentKeepsOnlyThePreviousPosition() throws Exception {
        releaseAfterLastProbe(0, false, false, false, true);
    }

    @Test
    void rejectedPrefixThenBusyCommitKeepsOnlyThePreviousPosition() throws Exception {
        releaseAfterLastProbe(2, false, false, true, true);
    }

    @Test
    void rejectedPrefixThenBusyReplicaStillRequiresTheFinalReply() throws Exception {
        releaseAfterLastProbe(1, false, false, false, true);
    }

    @Test
    void rejectedPrefixThenBusyIntentCannotCrossTerms() throws Exception {
        releaseAfterLastProbe(0, true, false, false, true);
    }

    @Test
    void rejectedPrefixThenBusyCommitCannotKeepAMovedEndpoint() throws Exception {
        releaseAfterLastProbe(2, false, true, true, true);
    }

    private void releaseAfterLastProbe(int prefixes, boolean newTerm, boolean moved) throws Exception {
        releaseAfterLastProbe(prefixes, newTerm, moved, false);
    }

    private void releaseAfterLastProbe(int prefixes, boolean newTerm, boolean moved, boolean atCommit)
            throws Exception {
        releaseAfterLastProbe(prefixes, newTerm, moved, atCommit, false);
    }

    private void releaseAfterLastProbe(int prefixes, boolean newTerm, boolean moved, boolean atCommit,
            boolean rejectFirst) throws Exception {
        var table = Mockito.spy(existingTable());
        EventPass pass = new EventPass(List.of(), false, false, table);
        populateTwoPages(pass);
        pass.run(128);
        if (rejectFirst) {
            var first = pass.recovery.lastObservation(pass.job);
            pass.rejectPrefix = true;
            pass.run(0);
            pass.rejectPrefix = false;
            var missing = pass.recovery.lastObservation(pass.job);
            Assertions.assertSame(first.cursor, missing.cursor);
            Assertions.assertEquals(2, missing.requested);
            Assertions.assertEquals(1, missing.acknowledged);
            Assertions.assertNull(missing.prepareActivation());
            Assertions.assertTrue(pass.calls.isEmpty());
        }
        var previous = pass.recovery.lastObservation(pass.job);
        Assertions.assertFalse(previous.cursor.isComplete());
        pass.calls.clear();
        pass.prefixes = 0;
        pass.reads = 0;
        AtomicLong misses = new AtomicLong();
        // A writer holds the table through the last zero-timeout probe and releases
        // before the scheduler checks for contention. No writer waits for the reader.
        int limit = prefixes == 0 ? 7 : 6;
        // Finish the intent lookup and one placement read per partition before
        // contending on the separate commit snapshot. All prefix replies arrived.
        int beforeCommit = 1 + pass.job.getFrozenCut().getCommitted().size();
        AtomicLong successfulProbes = new AtomicLong();
        Mockito.doAnswer(call -> {
            boolean atProbe = prefixes == 0 ? pass.calls.size() == 1 : pass.prefixes == prefixes;
            if (atProbe && atCommit && successfulProbes.get() < beforeCommit) {
                successfulProbes.incrementAndGet();
                return call.callRealMethod();
            }
            if (atProbe && misses.get() < limit) {
                if (misses.incrementAndGet() == limit) {
                    if (newTerm) {
                        Mockito.when(pass.env.getEpoch()).thenReturn(4L);
                    }
                    if (moved) {
                        pass.endpoint = () -> false;
                    }
                }
                return false;
            }
            return call.callRealMethod();
        }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
        pass.recovery.schedule(pass.env, Runnable::run, pass, Long.MAX_VALUE);
        Assertions.assertEquals(limit, misses.get());
        Assertions.assertEquals(prefixes == 0 ? 1 : 0, pass.calls.size());
        Assertions.assertEquals(prefixes == 1 ? 1 : 2, pass.prefixes);
        Assertions.assertFalse(table.hasChangelog());
        Assertions.assertEquals(3, pass.journal.size());
        var saved = pass.recovery.lastObservation(pass.job);
        if (newTerm || moved) {
            Assertions.assertNull(saved);
            return;
        }
        Assertions.assertSame(previous, saved, "released writer erased private position");
        Assertions.assertNull(saved.prepareActivation());
        pass.run(2);
        Assertions.assertEquals(4, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        if (rejectFirst && prefixes == 1) {
            pass.loseReplyAt = 262;
            pass.run(0);
            Assertions.assertEquals(262, pass.calls.size());
            Assertions.assertNull(pass.recovery.lastObservation(pass.job).prepareActivation());
            pass.loseReplyAt = 0;
        }
        pass.run(0);
        Assertions.assertEquals(524, pass.reads);
        Assertions.assertEquals(262, pass.calls.size());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void writerBetweenPagesKeepsOnlyTheLastPrivatePosition() throws Exception {
        interruptNextPage(false, false);
    }

    @Test
    void writerAtNextVisitDoesNotRewindAnUnfinishedRange() throws Exception {
        interruptNextPage(true, false);
    }

    @Test
    void writerBetweenPagesCannotPreserveProgressAcrossTerms() throws Exception {
        interruptNextPage(false, true);
    }

    private void interruptNextPage(boolean separateVisit, boolean newLeader) throws Exception {
        EventPass pass = new EventPass();
        populateTwoPages(pass);
        pass.starts.clear();
        var manager = pass.env.getGlobalTransactionMgr();
        AtomicLong samples = new AtomicLong();
        try (PendingWrite writer = new PendingWrite()) {
            Mockito.doAnswer(call -> {
                if (samples.incrementAndGet() == 2) {
                    writer.begin(pass.table);
                    if (newLeader) {
                        Mockito.when(pass.env.getEpoch()).thenReturn(4L);
                    }
                }
                return pass.check;
            }).when(manager).inspectChangelogCommits(pass.job);
            if (separateVisit) {
                pass.recovery.schedule(pass.env, Runnable::run, pass, 0);
            }
            CompletableFuture.runAsync(() -> pass.recovery.schedule(pass.env, Runnable::run, pass, Long.MAX_VALUE))
                    .get(5, TimeUnit.SECONDS);
            Assertions.assertEquals(2, samples.get());
            Assertions.assertEquals(258, pass.calls.size());
            Assertions.assertEquals(1, pass.starts.size());
        }
        var saved = pass.recovery.lastObservation(pass.job);
        if (newLeader) {
            Assertions.assertNull(saved);
            pass.run(128);
            Assertions.assertEquals(258, pass.calls.size());
        } else {
            Assertions.assertNotNull(saved);
            Assertions.assertNull(saved.prepareActivation());
            Assertions.assertEquals(Map.of(4L, 169L, 5L, 51L), saved.cursor.getAfter());
        }
        pass.run(2);
        Assertions.assertEquals(4, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.starts.clear();
        pass.run(0);
        Assertions.assertEquals(524, pass.reads);
        Assertions.assertEquals(262, pass.calls.size());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void backgroundVisitYieldsAfterFourPagesAndResumesTheSameRange() throws Exception {
        EventPass pass = new EventPass();
        populateTwoPages(pass);
        for (long version = 172; version <= 555; version++) {
            long txn = version + 1000;
            pass.manifests.put(txn, pass.published(txn, Map.of(4L, version), version + 458));
        }
        commitBase(pass.table, 4, 555);
        pass.table.getPartition(4).setVisibleVersionAndTime(555, 123466);
        pass.starts.clear();
        pass.recovery.schedule(pass.env, Runnable::run, pass, Long.MAX_VALUE);
        var page = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(4, pass.starts.size());
        Assertions.assertEquals(553L, page.cursor.getAfter().get(4L));
        Assertions.assertFalse(page.cursor.isComplete());
        Assertions.assertNull(page.activation);
        pass.run(2);
        Assertions.assertEquals(4, pass.calls.size());
        Assertions.assertTrue(pass.recovery.lastObservation(pass.job).cursor.isComplete());
    }

    @Test
    void backgroundVisitNeverRetriesALostPageReplyInTheSameTurn() throws Exception {
        EventPass pass = new EventPass();
        populateTwoPages(pass);
        pass.loseReplyAt = 259;
        pass.recovery.schedule(pass.env, Runnable::run, pass, Long.MAX_VALUE);
        var progress = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(259, pass.calls.size());
        Assertions.assertEquals(169L, progress.cursor.getAfter().get(4L));
        Assertions.assertNull(progress.activation);
        Assertions.assertFalse(pass.table.hasChangelog());
    }

    @Test
    void backgroundVisitDiscardsBothPagesWhenLeadershipChanges() throws Exception {
        EventPass pass = new EventPass();
        populateTwoPages(pass);
        pass.change = reply -> {
            if (pass.calls.size() == 259) {
                Mockito.when(pass.env.getEpoch()).thenReturn(4L);
            }
        };
        pass.recovery.schedule(pass.env, Runnable::run, pass, Long.MAX_VALUE);
        Assertions.assertEquals(259, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job));
        Assertions.assertFalse(pass.table.hasChangelog());
        pass.change = reply -> {};
        pass.run(128);
        Assertions.assertEquals(500, pass.calls.get(0).getEventTso());
    }

    private EventPass completedTwoPages() throws Exception {
        EventPass pass = new EventPass();
        populateTwoPages(pass);
        pass.run(128);
        Assertions.assertEquals(258, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.run(2);
        Assertions.assertEquals(4, pass.calls.size());
        var tail = pass.recovery.lastObservation(pass.job);
        Assertions.assertTrue(tail.cursor.isComplete());
        Assertions.assertNull(tail.activation);
        pass.starts.clear();
        return pass;
    }

    @Test
    void verificationKeepsReceiptsAcrossAShortFirstPlacementMiss() throws Exception {
        contendOnVerificationPlacement(0, "brief");
    }

    @Test
    void verificationKeepsReceiptsAcrossAShortLastPlacementMiss() throws Exception {
        contendOnVerificationPlacement(3, "brief");
    }

    @Test
    void verificationDropsReceiptsOnAnExhaustedFirstScan() throws Exception {
        contendOnVerificationPlacement(1, "exhaust");
    }

    @Test
    void verificationDropsReceiptsOnAnExhaustedSecondScan() throws Exception {
        contendOnVerificationPlacement(2, "exhaust");
    }

    @Test
    void verificationAfterABusyPlacementRequiresEveryDerivation() throws Exception {
        contendOnVerificationPlacement(2, "lost");
    }

    @Test
    void verificationRejectsLeadershipChangeOnPlacementMiss() throws Exception {
        contendOnVerificationPlacement(3, "leader");
    }

    @Test
    void verificationRejectsEndpointChangeOnPlacementMiss() throws Exception {
        contendOnVerificationPlacement(0, "moved");
    }

    private void contendOnVerificationPlacement(int partition, String mode) throws Exception {
        EventPass pass = completedPrivateRange();
        var previous = pass.recovery.lastObservation(pass.job);
        long epoch = pass.env.getEpoch();
        AtomicLong placed = new AtomicLong();
        AtomicLong misses = new AtomicLong();
        int limit = mode.equals("exhaust") ? 6 : 1;
        pass.calls.clear();
        pass.reads = 0;
        pass.prefixes = 0;
        pass.loseReplyAt = mode.equals("lost") ? 6 : 0;
        // Two partitions before the commit sample and two before derivation.
        // Only interrupt a probe before it reads any bucket of the target partition.
        Mockito.doAnswer(call -> {
            if (pass.prefixes == 2 && pass.reads == 6 && pass.calls.isEmpty()
                    && StackWalker.getInstance().walk(frames -> frames.anyMatch(frame ->
                            frame.getClassName().equals(ChangelogStagedSchema.class.getName())
                                    && frame.getMethodName().equals("scanPlacement")))) {
                if (placed.get() == partition && misses.get() < limit) {
                    try (PendingWrite writer = new PendingWrite()) {
                        writer.begin(pass.table);
                        Assertions.assertFalse((boolean) call.callRealMethod());
                        misses.incrementAndGet();
                        if (mode.equals("leader")) {
                            Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
                        }
                        if (mode.equals("moved")) {
                            pass.endpoint = () -> false;
                        }
                        return false;
                    }
                }
                placed.incrementAndGet();
            }
            return call.callRealMethod();
        }).when(pass.table).tryReadLock(0, TimeUnit.MILLISECONDS);
        pass.recovery.schedule(pass.env, Runnable::run, pass, 0);
        Assertions.assertTrue(misses.get() > 0);
        Assertions.assertEquals(2, pass.prefixes);
        Assertions.assertEquals(3, pass.journal.size());
        Assertions.assertFalse(pass.table.hasChangelog());
        var saved = pass.recovery.lastObservation(pass.job);
        if (mode.equals("leader") || mode.equals("moved")) {
            Assertions.assertNull(saved);
            Assertions.assertTrue(pass.calls.isEmpty());
            return;
        }
        if (mode.equals("exhaust")) {
            Assertions.assertSame(previous, saved, "verification placement lost the prior cursor");
            Assertions.assertEquals(limit, misses.get());
            Assertions.assertEquals(6, pass.reads);
            Assertions.assertTrue(pass.calls.isEmpty());
            Assertions.assertNull(saved.prepareActivation());
            pass.run(0);
        } else {
            Assertions.assertEquals(6, pass.calls.size(), "short placement miss discarded the scan");
            Assertions.assertEquals(12, pass.reads);
            Assertions.assertEquals(1, misses.get());
            if (mode.equals("lost")) {
                Assertions.assertNull(saved.prepareActivation());
                pass.loseReplyAt = 0;
                pass.run(0);
            }
        }
        Assertions.assertEquals(6, pass.calls.size());
        Assertions.assertEquals(12, pass.reads);
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void writerBeforeFinalScanDoesNotRewindTheCompletedPages() throws Exception {
        deferCompletedRange(false, false);
    }

    @Test
    void writerCanExtendACompletedRangeBeforeFinalScan() throws Exception {
        deferCompletedRange(true, false);
    }

    @Test
    void deferredCompletedPagesStillRequireEveryFreshReceipt() throws Exception {
        deferCompletedRange(false, true);
    }

    private void deferCompletedRange(boolean advance, boolean lose) throws Exception {
        EventPass pass = completedTwoPages();
        var saved = pass.recovery.lastObservation(pass.job);
        var manager = pass.env.getGlobalTransactionMgr();
        var samples = new AtomicLong();
        pass.calls.clear();
        try (PendingWrite writer = new PendingWrite()) {
            Mockito.doAnswer(call -> {
                if (samples.incrementAndGet() == 1) {
                    writer.begin(pass.table);
                }
                return pass.check;
            }).when(manager).inspectChangelogCommits(pass.job);
            pass.recovery.schedule(pass.env, Runnable::run, pass, Long.MAX_VALUE);
            Assertions.assertEquals(1, samples.get());
            Assertions.assertTrue(pass.starts.isEmpty());
            Assertions.assertTrue(pass.calls.isEmpty());
        }
        var retained = pass.recovery.lastObservation(pass.job);
        Assertions.assertNotNull(retained, "writer rewound completed pages before final verification");
        Assertions.assertSame(saved.cursor, retained.cursor);
        Assertions.assertNull(retained.prepareActivation());
        if (advance) {
            pass.manifests.put(2172L, pass.published(2172, Map.of(4L, 172L), 630));
            commitBase(pass.table, 4, 172);
            pass.table.getPartition(4).setVisibleVersionAndTime(172, 123471);
        }
        if (lose) {
            pass.loseReplyAt = 259;
            pass.run(0);
            Assertions.assertEquals(259, pass.calls.size());
            Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
            pass.loseReplyAt = 0;
            pass.starts.clear();
        }
        pass.run(0);
        var decision = pass.recovery.lastObservation(pass.job).activation;
        Assertions.assertNotNull(decision);
        Assertions.assertEquals(advance ? 172L : 171L, decision.getCommitted().get(4L));
        Assertions.assertEquals(advance ? 630L : 629L, decision.getLastCommits().get(4L));
        Assertions.assertEquals(advance ? 264 : 262, pass.calls.size());
        Assertions.assertEquals(2 * pass.calls.size(), pass.reads);
        var first = Map.of(4L, 41L, 5L, 50L);
        var second = Map.of(4L, 169L, 5L, 51L);
        Assertions.assertEquals(List.of(first, second, second, first), pass.starts);
    }

    @Test
    void completedRangeRechecksAllPagesAndKeepsPartitionCommitTimes() throws Exception {
        EventPass pass = completedTwoPages();
        pass.run(0);
        var decision = pass.recovery.lastObservation(pass.job).activation;
        Assertions.assertNotNull(decision);
        Assertions.assertEquals(500, decision.getStartTso());
        Assertions.assertEquals(Map.of(4L, 171L, 5L, 51L), decision.getCommitted());
        Assertions.assertEquals(Map.of(4L, 629L, 5L, 500L), decision.getLastCommits());
        Assertions.assertEquals(Map.of(409L, 171L, 410L, 171L, 509L, 51L, 510L, 51L),
                decision.getContinuousThrough());
        var head = Map.of(4L, 41L, 5L, 50L);
        var tail = Map.of(4L, 169L, 5L, 51L);
        Assertions.assertEquals(List.of(head, tail, tail, head), pass.starts);
        Assertions.assertEquals(524, pass.reads);
        Assertions.assertEquals(262, pass.calls.size());
        Assertions.assertEquals(627, pass.calls.get(257).getEventTso());
        Assertions.assertEquals(628, pass.calls.get(258).getEventTso());
    }

    @Test
    void lostTailReplyAndRevokedFirstPageRequireFreshEvidence() throws Exception {
        EventPass pass = completedTwoPages();
        pass.loseReplyAt = 259;
        pass.run(0);
        Assertions.assertEquals(259, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.loseReplyAt = 0;
        pass.change = reply -> {
            if (pass.calls.size() == 262) {
                pass.manifests.remove(73L);
            }
        };
        pass.run(0);
        Assertions.assertEquals(262, pass.calls.size());
        Assertions.assertEquals(500, pass.calls.get(0).getEventTso());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.change = reply -> {};
        pass.run(0);
        Assertions.assertTrue(pass.calls.isEmpty());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.manifests.put(73L, pass.first);
        pass.run(0);
        Assertions.assertEquals(262, pass.calls.size());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void shortSuffixRetriesFromIndexWhenRollingSampleIsEmpty() throws Exception {
        EventPass pass = new EventPass();
        pass.manifests = new HashMap<>(pass.check.getPublished());
        Mockito.when(pass.check.getPublished()).thenReturn(Map.of());
        pass.run(2);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        Assertions.assertTrue(pass.recovery.lastObservation(pass.job).cursor.isComplete());
        pass.starts.clear();
        pass.run(0);
        var decision = pass.recovery.lastObservation(pass.job).activation;
        Assertions.assertNotNull(decision);
        Assertions.assertEquals(2, pass.starts.size());
        Assertions.assertEquals(6, pass.calls.size());
        Assertions.assertEquals(Map.of(4L, 501L, 5L, 500L), decision.getLastCommits());
    }

    @Test
    void longHistoryVerifiesInChunksWithoutLosingTheFirstTransaction() throws Exception {
        EventPass pass = new EventPass();
        pass.manifests = new HashMap<>(pass.check.getPublished());
        for (long n = 1; n <= 1023; n++) {
            long txn = n + 1000;
            pass.manifests.put(txn, pass.published(txn, Map.of(4L, 43 + n, 5L, 51 + n), 501 + n));
        }
        var index = ChangelogSourceFixture.indexed(pass.job, pass.manifests);
        var manager = pass.env.getGlobalTransactionMgr();
        Mockito.when(pass.check.getPublished()).thenReturn(Map.of());
        Mockito.doAnswer(call -> {
            Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            pass.table.writeUnlock();
            return index.read(call.getArgument(1));
        }).when(manager).readChangelogWindow(Mockito.same(pass.job), Mockito.any());
        commitBase(pass.table, 4, 1066);
        commitBase(pass.table, 5, 1074);
        pass.table.getPartition(4).setVisibleVersionAndTime(1066, 123463);
        pass.table.getPartition(5).setVisibleVersionAndTime(1074, 123463);
        for (int n = 0; n < 8; n++) {
            pass.run(128);
        }
        pass.run(1);
        Assertions.assertTrue(pass.recovery.lastObservation(pass.job).cursor.isComplete());
        // The final four-leg transaction does not fit after the first 4094.
        // A late event cannot reuse a source rowset from the discarded snapshots.
        pass.change = reply -> {
            if (pass.calls.size() == 1) {
                Assertions.assertEquals(4094 + 4, pass.reads);
            } else if (pass.calls.size() == 4095) {
                reply.setEventRowsetId(pass.calls.get(0).getSource().getRowsetId());
            }
        };
        pass.run(0);
        Assertions.assertEquals(4095, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.change = reply -> {};
        pass.run(0);
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(4098, pass.calls.size());
        Assertions.assertEquals(8196, pass.reads);
        Assertions.assertNotNull(result.activation);
        Assertions.assertEquals(Map.of(4L, 1066L, 5L, 1074L), result.activation.getCommitted());
        Assertions.assertEquals(Map.of(4L, 1524L, 5L, 1524L), result.activation.getLastCommits());
        Assertions.assertNotNull(result.prepareActivation());
    }

    @Test
    void fivePagesUseActualReplicaWorkAndRejectLateDuplicate() throws Exception {
        EventPass pass = new EventPass();
        populateTwoPages(pass);
        for (long version = 172; version <= 554; version++) {
            long txn = version + 1000;
            pass.manifests.put(txn, pass.published(txn, Map.of(4L, version), version + 458));
        }
        commitBase(pass.table, 4, 554);
        pass.table.getPartition(4).setVisibleVersionAndTime(554, 123463);
        for (int i = 0; i < 4; i++) {
            pass.run(128);
        }
        pass.run(1);
        Assertions.assertTrue(pass.recovery.lastObservation(pass.job).cursor.isComplete());
        pass.starts.clear();
        pass.change = reply -> {
            if (pass.calls.size() == 1028) {
                reply.setEventRowsetId("event-1");
            }
        };
        pass.run(0);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        Assertions.assertEquals(1028, pass.calls.size());
        pass.change = reply -> {};
        pass.starts.clear();
        pass.run(0);
        var decision = pass.recovery.lastObservation(pass.job).activation;
        Assertions.assertNotNull(decision);
        Assertions.assertEquals(10, pass.starts.size());
        Assertions.assertEquals(1028, pass.calls.size());
        Assertions.assertEquals(2056, pass.reads);
        Assertions.assertEquals(Map.of(4L, 1012L, 5L, 500L), decision.getLastCommits());
        Assertions.assertEquals(Map.of(4L, 554L, 5L, 51L), decision.getCommitted());
    }

    @Test
    void tailWriterBeforeFirstPartitionPreservesVerifiedReceipts() throws Exception {
        queuedBeforeTail("success");
    }

    @Test
    void tailWriterBeforeFirstPartitionStillNeedsBothEvents() throws Exception {
        queuedBeforeTail("lost");
    }

    @Test
    void tailWriterBeforeFirstPartitionCannotMoveAcrossTerms() throws Exception {
        queuedBeforeTail("epoch");
    }

    @Test
    void tailWriterBeforeFirstPartitionRejectsAStaleSample() throws Exception {
        queuedBeforeTail("stale");
    }

    @Test
    void tailWriterBeforeFirstPartitionCannotUseAnInvisibleCommit() throws Exception {
        queuedBeforeTail("hidden");
    }

    private void queuedBeforeTail(String mode) throws Exception {
        var next = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        EventPass pass = firstArrival(true, !mode.equals("hidden"), next);
        var writer = new CompletableFuture<Void>();
        var checks = new AtomicLong();
        var manager = pass.env.getGlobalTransactionMgr();
        long epoch = pass.env.getEpoch();
        Mockito.doAnswer(call -> {
            long sample = checks.incrementAndGet();
            // First comes the private identity check. The next check and
            // the partition walk share one lock, so a writer can queue here.
            if (sample == 2) {
                queueWriter(pass.table, writer, () -> {
                    if (mode.equals("epoch")) {
                        Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
                    }
                });
            }
            return sample > 2 && mode.equals("stale") ? ChangelogWritePlan.CommitStatus.STALE_JOB
                    : ChangelogWritePlan.CommitStatus.BE_UNVERIFIED;
        }).when(manager).recheckChangelogCommits(pass.table, next);
        pass.loseReplyAt = mode.equals("lost") ? 4 : 0;
        var result = pass.observe();
        writer.get(5, TimeUnit.SECONDS);
        Assertions.assertEquals(2, pass.quietReplies.size());
        Assertions.assertEquals(2, pass.prefixes);
        Assertions.assertFalse(pass.table.hasChangelog());
        if (!mode.equals("success")) {
            Assertions.assertEquals(mode.equals("lost") ? 4 : 0, pass.calls.size());
            if (result != null) {
                Assertions.assertNull(result.activation);
                Assertions.assertNull(result.prepareActivation());
            }
            return;
        }
        Assertions.assertEquals(4, pass.calls.size(), "writer before tail discarded the verified prefix");
        Assertions.assertEquals(4, new HashSet<>(pass.calls).size());
        Assertions.assertTrue(checks.get() >= 4);
        Assertions.assertNotNull(result);
        Assertions.assertNotNull(result.activation);
        Assertions.assertEquals(Map.of(4L, 42L, 5L, 51L), result.activation.getCommitted());
        Assertions.assertNotNull(result.prepareActivation());
    }

    private EventPass firstArrival(boolean idle, boolean visible) throws Exception {
        return firstArrival(idle, visible, Mockito.mock(ChangelogWritePlan.CommitCheck.class));
    }

    private EventPass firstArrival(boolean idle, boolean visible, ChangelogWritePlan.CommitCheck next)
            throws Exception {
        EventPass pass = new EventPass(List.of(), true, idle);
        var manager = pass.env.getGlobalTransactionMgr();
        pass.manifests = new HashMap<>(pass.check.getPublished());
        long version = idle ? 42 : 44;
        var extra = pass.published(1172, Map.of(4L, version, 5L, 51L), 502);
        Mockito.when(next.getPublished()).thenReturn(Map.of(1172L, extra));
        Mockito.when(manager.recheckChangelogCommits(pass.table, next))
                .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check))
                .thenAnswer(call -> pass.manifests.containsKey(1172L)
                        ? ChangelogWritePlan.CommitStatus.CHANGED : ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        Mockito.when(manager.inspectChangelogCommits(pass.job))
                .thenAnswer(call -> pass.manifests.containsKey(1172L) ? next : pass.check);
        pass.duringQuietCheck = () -> {
            if (pass.quietReplies.size() == 1) {
                pass.appendCommitted.run();
            }
        };
        pass.appendCommitted = () -> {
            Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            try {
                pass.manifests.put(1172L, extra);
                commitBase(pass.table, 4, version);
                commitBase(pass.table, 5, 51);
                pass.table.getPartition(4).setVisibleVersionAndTime(version, 123460);
                if (visible) {
                    pass.table.getPartition(5).setVisibleVersionAndTime(51, 123461);
                }
            } finally {
                pass.table.writeUnlock();
            }
        };
        return pass;
    }

    @Test
    void emptyEventWindowConfirmsEveryReplicaWithoutReadingEarlierEvents() throws Exception {
        EventPass pass = new EventPass(List.of(), true, true);
        addRollingReport(pass, Map.of(4L, 41L), -1);
        var result = pass.observe();
        Assertions.assertEquals(0, pass.reads);
        Assertions.assertEquals(0, result.publishedSources);
        Assertions.assertEquals(2, pass.prefixes);
        Assertions.assertEquals(2, pass.quietReplies.size());
        Assertions.assertTrue(pass.calls.isEmpty());
        Assertions.assertNotNull(result.activation);
        Assertions.assertEquals(pass.job.getFrozenCut().getCommitted(), result.activation.getCommitted());
        Assertions.assertNotNull(result.prepareActivation());
    }

    @Test
    void emptyEventWindowStillRejectsLostPrefixAndConflictingTime() throws Exception {
        EventPass lost = new EventPass(List.of(), true, true);
        addRollingReport(lost, Map.of(4L, 41L), 499);
        lost.loseQuietReplica = true;
        Assertions.assertNull(lost.observe().activation);
        Assertions.assertEquals(0, lost.reads);

        EventPass conflict = new EventPass(List.of(), true, true);
        addRollingReport(conflict, Map.of(4L, 41L), 500);
        var result = conflict.observe();
        Assertions.assertFalse(result.cut.completeOrder);
        Assertions.assertNull(result.activation);
    }

    @Test
    void emptyEventWindowStillRequiresAllNewReceiptsDuringTheFirstCommit() throws Exception {
        for (boolean lost : List.of(true, false)) {
            EventPass pass = firstArrival(true, true);
            var earlier = pass.published(70, Map.of(4L, 41L), 499);
            Mockito.when(pass.check.getPublished()).thenReturn(Map.of(70L, earlier));
            pass.loseReplyAt = lost ? 4 : 0;
            var result = pass.observe();
            Assertions.assertEquals(8, pass.reads);
            Assertions.assertEquals(4, pass.calls.size());
            if (lost) {
                Assertions.assertNull(result.activation);
            } else {
                Assertions.assertNotNull(result.activation);
                Assertions.assertEquals(Map.of(4L, 42L, 5L, 51L), result.activation.getCommitted());
                Assertions.assertNotNull(result.prepareActivation());
            }
        }
    }

    @Test
    void queuedFirstCommitResamplesAllPartitionsWithoutRepeatingPrefix() throws Exception {
        queuedFirstCommit("success");
    }

    @Test
    void queuedFirstCommitMustNotAuthorizeAMissingTailReceipt() throws Exception {
        queuedFirstCommit("lost");
    }

    @Test
    void queuedFirstCommitMustNotBridgeAnInvisiblePartition() throws Exception {
        queuedFirstCommit("hidden");
    }

    @Test
    void queuedFirstCommitCannotCrossLeaderTerms() throws Exception {
        queuedFirstCommit("term");
    }

    @Test
    void queuedFirstCommitCannotOutliveItsIntent() throws Exception {
        queuedFirstCommit("stale");
    }

    private void queuedFirstCommit(String mode) throws Exception {
        var pass = firstArrival(true, !mode.equals("hidden"));
        collectingWriter(pass);
        pass.duringQuietCheck = () -> { };
        var writer = new CompletableFuture<Void>();
        var queued = new AtomicBoolean();
        var manager = pass.env.getGlobalTransactionMgr();
        Mockito.doAnswer(call -> {
            if (pass.quietReplies.size() == 2 && queued.compareAndSet(false, true)) {
                // The writer arrives after the status read. It must take the table
                // before a second snapshot can observe its new partition versions.
                queueWriter(pass.table, writer, () -> {
                    pass.appendCommitted.run();
                    if (mode.equals("term")) {
                        Mockito.when(pass.env.getEpoch()).thenReturn(4L);
                    }
                });
                return ChangelogWritePlan.CommitStatus.PENDING_WRITES;
            }
            if (!pass.manifests.containsKey(1172L)) {
                return ChangelogWritePlan.CommitStatus.PENDING_WRITES;
            }
            return mode.equals("stale") ? ChangelogWritePlan.CommitStatus.STALE_JOB
                    : ChangelogWritePlan.CommitStatus.CHANGED;
        }).when(manager).recheckChangelogCommits(pass.table, pass.check);
        pass.loseReplyAt = mode.equals("lost") ? 4 : 0;
        var result = pass.observe();
        Assertions.assertTrue(queued.get());
        writer.get(5, TimeUnit.SECONDS);
        Assertions.assertEquals(2, pass.quietReplies.size());
        Assertions.assertEquals(2, pass.prefixes);
        Assertions.assertEquals(42, pass.table.getPartition(4).getCommittedVersion());
        Assertions.assertEquals(51, pass.table.getPartition(5).getCommittedVersion());
        if (mode.equals("term") || mode.equals("stale")) {
            Assertions.assertNull(result);
            Assertions.assertTrue(pass.calls.isEmpty());
            return;
        }
        Assertions.assertNotNull(result, "queued first commit discarded both prefix receipts");
        if (mode.equals("hidden")) {
            Assertions.assertNull(result.activation);
            Assertions.assertNull(result.prepareActivation());
            return;
        }
        Assertions.assertEquals(4, pass.calls.size());
        Assertions.assertEquals(4, new HashSet<>(pass.calls).size());
        if (mode.equals("lost")) {
            Assertions.assertNull(result.activation);
            Assertions.assertNull(result.prepareActivation());
            return;
        }
        Assertions.assertNotNull(result.activation);
        Assertions.assertEquals(Map.of(4L, 42L, 5L, 51L), result.activation.getCommitted());
        Assertions.assertNotNull(result.prepareActivation());
    }

    @Test
    void firstWaveCanArriveDuringPrefixConfirmation() throws Exception {
        EventPass pass = firstArrival(true, true);
        var result = pass.observe();
        Assertions.assertNotNull(result.activation);
        Assertions.assertEquals(Map.of(4L, 42L, 5L, 51L), result.activation.getCommitted());
        Assertions.assertEquals(Map.of(4L, 502L, 5L, 502L), result.activation.getLastCommits());
        Assertions.assertEquals(4, pass.calls.size());
        Assertions.assertEquals(2, pass.quietReplies.size());
        Assertions.assertNotNull(result.prepareActivation());
    }

    @Test
    void firstWaveInIdlePartitionJoinsExistingCoverage() throws Exception {
        EventPass pass = firstArrival(false, true);
        var result = pass.observe();
        Assertions.assertNotNull(result.activation);
        Assertions.assertEquals(Map.of(4L, 44L, 5L, 51L), result.activation.getCommitted());
        Assertions.assertEquals(8, pass.calls.size());
        Assertions.assertEquals(2, pass.quietReplies.size());
        Assertions.assertNotNull(result.prepareActivation());
    }

    @Test
    void firstWaveStillRequiresVisibilityAndAllReceipts() throws Exception {
        for (boolean idle : List.of(true, false)) {
            EventPass partial = firstArrival(idle, false);
            Assertions.assertNull(partial.observe().activation);
            EventPass lost = firstArrival(idle, true);
            lost.loseQuietReplica = true;
            Assertions.assertNull(lost.observe().activation);
            EventPass lostEvent = firstArrival(idle, true);
            lostEvent.loseReplyAt = idle ? 4 : 8;
            Assertions.assertNull(lostEvent.observe().activation);
        }
    }

    private void collectingWriter(EventPass pass) throws Exception {
        Mockito.when(pass.check.getPendingWrites()).thenReturn(Map.of(1172L, ChangelogWritePlan.Status.COLLECTING));
        Mockito.when(pass.env.getGlobalTransactionMgr().recheckChangelogCommits(pass.table, pass.check))
                .thenAnswer(call -> pass.manifests.containsKey(1172L)
                        ? ChangelogWritePlan.CommitStatus.CHANGED : ChangelogWritePlan.CommitStatus.PENDING_WRITES);
    }

    @Test
    void interruptedFullScanCatchesUpOnlyTheNewTailBeforeVerifyingAgain() throws Exception {
        retryAfterBusyFullScan("advance");
    }

    @Test
    void interruptedFullScanStillChecksTheLastReplicaAfterCatchingUp() throws Exception {
        retryAfterBusyFullScan("lose");
    }

    @Test
    void interruptedFullScanWithoutANewCommitReadsTheWholeRange() throws Exception {
        retryAfterBusyFullScan("same");
    }

    @Test
    void interruptedFullScanDiscardsTheCursorOnLeaderChange() throws Exception {
        retryAfterBusyFullScan("leader");
    }

    @Test
    void interruptedFullScanDiscardsTheCursorOnEndpointChange() throws Exception {
        retryAfterBusyFullScan("restart");
    }

    @Test
    void interruptedInspectionCatchesUpOnlyTheNewTail() throws Exception {
        retryAfterBusyFullScan("advance", true);
    }

    @Test
    void interruptedInspectionStillRequiresTheLastReplica() throws Exception {
        retryAfterBusyFullScan("lose", true);
    }

    @Test
    void interruptedInspectionRechecksAnUnchangedHead() throws Exception {
        retryAfterBusyFullScan("same", true);
    }

    @Test
    void interruptedInspectionLosesPositionOnElection() throws Exception {
        retryAfterBusyFullScan("leader", true);
    }

    @Test
    void interruptedInspectionLosesPositionOnRestart() throws Exception {
        retryAfterBusyFullScan("restart", true);
    }

    @Test
    void writerOnLastDerivationFollowsOnlyANewTail() throws Exception {
        retryAfterBusyFullScan("advance", false, 6);
    }

    @Test
    void writerOnLastDerivationStillNeedsNewReceipts() throws Exception {
        retryAfterBusyFullScan("lose", false, 6);
    }

    @Test
    void writerOnLastDerivationRechecksAnUnchangedRange() throws Exception {
        retryAfterBusyFullScan("same", false, 6);
    }

    @Test
    void writerOnLastDerivationCannotCrossAnElection() throws Exception {
        retryAfterBusyFullScan("leader", false, 6);
    }

    @Test
    void writerOnLastDerivationCannotKeepAStaleEndpoint() throws Exception {
        retryAfterBusyFullScan("restart", false, 6);
    }

    private void retryAfterBusyFullScan(String mode) throws Exception {
        retryAfterBusyFullScan(mode, false);
    }

    private void retryAfterBusyFullScan(String mode, boolean duringInspection) throws Exception {
        retryAfterBusyFullScan(mode, duringInspection, 4);
    }

    private void retryAfterBusyFullScan(String mode, boolean duringInspection, int replyNumber) throws Exception {
        EventPass pass = completedPrivateRange();
        var previous = pass.recovery.lastObservation(pass.job);
        long epoch = pass.env.getEpoch();
        pass.calls.clear();
        pass.reads = 0;
        pass.prefixes = 0;
        // Interfere either with the first published source or with the subsequent
        // derivation. Hold the lock through the final probe of this recovery visit.
        try (PendingWrite writer = new PendingWrite()) {
            Runnable interrupt = () -> {
                writer.begin(pass.table);
                if (mode.equals("leader")) {
                    Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
                } else if (mode.equals("restart")) {
                    pass.endpoint = () -> false;
                }
            };
            if (duringInspection) {
                pass.firstRead = reply -> interrupt.run();
            } else {
                pass.change = reply -> {
                    if (pass.calls.size() == replyNumber) {
                        interrupt.run();
                    }
                };
            }
            pass.recovery.schedule(pass.env, Runnable::run, pass, 0);
            Assertions.assertEquals(duringInspection ? 0 : replyNumber, pass.calls.size());
            if (duringInspection) {
                Assertions.assertEquals(1, pass.reads);
                Assertions.assertEquals(0, pass.prefixes);
            }
        }
        pass.firstRead = reply -> {};
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(3, pass.journal.size());
        Assertions.assertFalse(pass.table.hasChangelog());
        if (mode.equals("leader") || mode.equals("restart")) {
            Assertions.assertNull(saved);
            return;
        }
        Assertions.assertNotNull(saved);
        Assertions.assertSame(previous.cursor, saved.cursor);
        Assertions.assertNull(saved.prepareActivation());
        pass.change = reply -> {};
        if (mode.equals("same")) {
            pass.run(0);
            Assertions.assertEquals(6, pass.calls.size());
            Assertions.assertEquals(12, pass.reads);
            Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).prepareActivation());
            return;
        }

        verifyTailAfterYield(pass, saved, mode.equals("lose"));
    }

    private void verifyTailAfterYield(EventPass pass, ChangelogPreparation.CatchUpPass saved, boolean lose)
            throws Exception {
        commitBase(pass.table, 5, 52);
        pass.table.getPartition(5).setVisibleVersionAndTime(52, 123472);
        pass.manifests.put(74L, pass.published(74, Map.of(5L, 52L), 502));
        pass.starts.clear();
        pass.calls.clear();
        pass.reads = 0;
        pass.prefixes = 0;
        pass.recovery.schedule(pass.env, Runnable::run, pass, 0);
        Assertions.assertEquals(saved.cursor.getAfter(), pass.starts.get(0),
                "interrupted full scan replayed history ahead of the new tail");
        Assertions.assertEquals(List.of(502L, 502L),
                pass.calls.stream().map(TChangelogDeriveRequest::getEventTso).toList());
        var caughtUp = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(1, caughtUp.derivedTransactions);
        Assertions.assertEquals(Map.of(4L, 43L, 5L, 52L), caughtUp.cursor.getAfter());
        Assertions.assertNull(caughtUp.prepareActivation());
        pass.loseReplyAt = lose ? 8 : 0;
        pass.run(0);
        Assertions.assertEquals(8, pass.calls.size());
        Assertions.assertEquals(16, pass.reads);
        Assertions.assertEquals(lose,
                pass.recovery.lastObservation(pass.job).prepareActivation() == null);
    }

    @Test
    void reverseReaderYieldFollowsANewCommit() throws Exception {
        interruptReverseRead("advance");
    }

    @Test
    void reverseReaderYieldStillRequiresTheLastReply() throws Exception {
        interruptReverseRead("lose");
    }

    @Test
    void reverseReaderYieldRechecksAnUnchangedHead() throws Exception {
        interruptReverseRead("same");
    }

    @Test
    void reverseReaderYieldCannotCrossAnElection() throws Exception {
        interruptReverseRead("leader");
    }

    @Test
    void reverseReaderYieldCannotKeepAChangedEndpoint() throws Exception {
        interruptReverseRead("restart");
    }

    private void interruptReverseRead(String mode) throws Exception {
        EventPass pass = completedPrivateRange();
        var previous = pass.recovery.lastObservation(pass.job);
        long epoch = pass.env.getEpoch();
        pass.starts.clear();
        pass.calls.clear();
        pass.reads = 0;
        pass.prefixes = 0;
        try (PendingWrite writer = new PendingWrite()) {
            pass.afterWindow = () -> {
                if (pass.starts.size() == 2) {
                    Assertions.assertEquals(6, pass.calls.size());
                    writer.begin(pass.table);
                    if (mode.equals("leader")) {
                        Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
                    } else if (mode.equals("restart")) {
                        pass.endpoint = () -> false;
                    }
                }
            };
            pass.recovery.schedule(pass.env, Runnable::run, pass, 0);
            Assertions.assertEquals(2, pass.starts.size());
        }
        pass.afterWindow = () -> {};
        Assertions.assertFalse(pass.table.hasChangelog());
        Assertions.assertEquals(3, pass.journal.size());
        var saved = pass.recovery.lastObservation(pass.job);
        if (mode.equals("leader") || mode.equals("restart")) {
            Assertions.assertNull(saved);
            return;
        }
        Assertions.assertNotNull(saved);
        Assertions.assertSame(previous.cursor, saved.cursor);
        Assertions.assertNull(saved.prepareActivation());
        if (mode.equals("same")) {
            pass.run(0);
            Assertions.assertEquals(6, pass.calls.size());
            Assertions.assertEquals(12, pass.reads);
            Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).prepareActivation());
            return;
        }
        verifyTailAfterYield(pass, saved, mode.equals("lose"));
    }

    @Test
    void failedVerificationKeepsItsPositionWhenAnotherWriterArrives() throws Exception {
        interruptFailedVerification("retry");
    }

    @Test
    void newGenerationKeepsOnlyItsPrivatePositionAfterALostReply() throws Exception {
        interruptFailedVerification("changed");
    }

    @Test
    void retainedVerificationCannotSupplyAMissingReceipt() throws Exception {
        interruptFailedVerification("lost");
    }

    @Test
    void retainedVerificationCannotCrossAnElection() throws Exception {
        interruptFailedVerification("leader");
    }

    @Test
    void retainedVerificationCannotCrossAReplicaRestart() throws Exception {
        interruptFailedVerification("restart");
    }

    private void interruptFailedVerification(String mode) throws Exception {
        EventPass pass = completedPrivateRange();
        var manager = pass.env.getGlobalTransactionMgr();
        var status = mode.equals("changed") ? ChangelogWritePlan.CommitStatus.CHANGED
                : ChangelogWritePlan.CommitStatus.BE_UNVERIFIED;
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check)).thenReturn(status);
        pass.loseReplyAt = 6;
        pass.run(0, status);
        var previous = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(6, pass.calls.size());
        Assertions.assertTrue(previous.cursor.isComplete());
        Assertions.assertNull(previous.prepareActivation());
        pass.calls.clear();
        pass.starts.clear();
        AtomicLong probes = new AtomicLong();
        try (PendingWrite writer = new PendingWrite()) {
            Mockito.doAnswer(call -> {
                if (probes.incrementAndGet() == 1) {
                    writer.begin(pass.table);
                    if (mode.equals("leader")) {
                        Mockito.when(pass.env.getEpoch()).thenReturn(4L);
                    }
                    if (mode.equals("restart")) {
                        pass.endpoint = () -> false;
                    }
                }
                return pass.check;
            }).when(manager).inspectChangelogCommits(pass.job);
            pass.recovery.schedule(pass.env, Runnable::run, pass, Long.MAX_VALUE);
            Assertions.assertEquals(1, probes.get());
            Assertions.assertTrue(pass.calls.isEmpty());
            Assertions.assertTrue(pass.starts.isEmpty());
        }
        var retained = pass.recovery.lastObservation(pass.job);
        if (mode.equals("leader") || mode.equals("restart")) {
            Assertions.assertNull(retained);
            return;
        }
        Assertions.assertNotNull(retained, "writer erased the completed private cursor");
        Assertions.assertSame(previous.cursor, retained.cursor);
        Assertions.assertNull(retained.prepareActivation());
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check))
                .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        pass.loseReplyAt = mode.equals("lost") ? 1 : 0;
        pass.run(0);
        var result = pass.recovery.lastObservation(pass.job);
        if (mode.equals("lost")) {
            Assertions.assertNull(result.activation);
            Assertions.assertNull(result.prepareActivation());
        } else {
            Assertions.assertEquals(12, pass.reads);
            Assertions.assertEquals(6, pass.calls.size());
            Assertions.assertNotNull(result.prepareActivation());
        }
    }

    @Test
    void writerBetweenProbesKeepsOnlyTheCompletedPrivatePosition() throws Exception {
        interruptPendingProbe("same");
    }

    @Test
    void interruptedProbeStillNeedsEveryReceiptWhenTheWriterFinishes() throws Exception {
        interruptPendingProbe("lost");
    }

    @Test
    void interruptedProbeCannotCarryItsPositionToAnotherEndpoint() throws Exception {
        interruptPendingProbe("restart");
    }

    @Test
    void interruptedProbeCannotCarryItsPositionAcrossTerms() throws Exception {
        interruptPendingProbe("leader");
    }

    @Test
    void interruptedProbeRescansForADifferentCollectingWriter() throws Exception {
        interruptPendingProbe("changed");
    }

    private void interruptPendingProbe(String mode) throws Exception {
        var pass = completedPrivateRange();
        collectingWriter(pass);
        var manager = pass.env.getGlobalTransactionMgr();
        var pending = ChangelogWritePlan.CommitStatus.PENDING_WRITES;
        pass.run(0, pending);
        Assertions.assertEquals(6, pass.calls.size());
        pass.run(0, pending);
        var previous = pass.recovery.lastObservation(pass.job);
        Assertions.assertTrue(previous.cursor.isComplete());
        Assertions.assertNull(previous.prepareActivation());
        Assertions.assertEquals(0, pass.calls.size());
        pass.starts.clear();
        AtomicLong probes = new AtomicLong();
        try (PendingWrite writer = new PendingWrite()) {
            Mockito.doAnswer(call -> {
                if (probes.incrementAndGet() == 1) {
                    writer.begin(pass.table);
                    if (mode.equals("leader")) {
                        Mockito.when(pass.env.getEpoch()).thenReturn(4L);
                    }
                    if (mode.equals("restart")) {
                        pass.endpoint = () -> false;
                    }
                }
                return pass.check;
            }).when(manager).inspectChangelogCommits(pass.job);
            pass.recovery.schedule(pass.env, Runnable::run, pass, Long.MAX_VALUE);
            Assertions.assertEquals(1, probes.get());
            Assertions.assertTrue(pass.calls.isEmpty());
            Assertions.assertTrue(pass.starts.isEmpty());
        }
        var retained = pass.recovery.lastObservation(pass.job);
        if (mode.equals("restart") || mode.equals("leader")) {
            Assertions.assertNull(retained);
            return;
        }
        Assertions.assertTrue(retained != null);
        Assertions.assertSame(previous.cursor, retained.cursor);
        Assertions.assertNull(retained.prepareActivation());
        if (mode.equals("changed")) {
            Mockito.when(pass.check.getPendingWrites())
                    .thenReturn(Map.of(1173L, ChangelogWritePlan.Status.COLLECTING));
            pass.run(0, pending);
            Assertions.assertEquals(6, pass.calls.size());
            Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
            return;
        }
        pass.run(0, pending);
        Assertions.assertEquals(List.of(0, 0, 0, 0),
                List.of(pass.calls.size(), pass.reads, pass.prefixes, pass.starts.size()));
        Mockito.when(pass.check.getPendingWrites()).thenReturn(Map.of());
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check))
                .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        pass.loseReplyAt = mode.equals("lost") ? 6 : 0;
        pass.run(0);
        Assertions.assertEquals(6, pass.calls.size());
        Assertions.assertEquals(12, pass.reads);
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(!mode.equals("lost"), result.activation != null);
        Assertions.assertEquals(!mode.equals("lost"), result.prepareActivation() != null);
    }

    @Test
    void unchangedCollectingWriterDoesNotReplayACompletedRange() throws Exception {
        EventPass pass = completedTwoPages();
        collectingWriter(pass);
        var manager = pass.env.getGlobalTransactionMgr();
        var pending = ChangelogWritePlan.CommitStatus.PENDING_WRITES;
        pass.run(0, pending);
        Assertions.assertEquals(262, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.starts.clear();
        for (int visit = 0; visit < 3; ++visit) {
            pass.run(0, pending);
            var held = pass.recovery.lastObservation(pass.job);
            Assertions.assertNull(held.prepareActivation());
            Assertions.assertNull(held.activation);
            Assertions.assertEquals(List.of(0, 0, 0, 0),
                    List.of(pass.reads, pass.prefixes, pass.calls.size(), pass.starts.size()));
        }

        // A different writer must get a fresh visit even if no partition version moved.
        Mockito.when(pass.check.getPendingWrites()).thenReturn(Map.of(1173L, ChangelogWritePlan.Status.COLLECTING));
        pass.run(0, pending);
        Assertions.assertEquals(262, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);

        // A second transaction may publish while that same writer is still collecting.
        pass.manifests.put(2172L, pass.published(2172, Map.of(4L, 172L), 630));
        commitBase(pass.table, 4, 172);
        pass.table.getPartition(4).setVisibleVersionAndTime(172, 123471);
        pass.run(1, pending);
        Assertions.assertEquals(2, pass.calls.size());
        Assertions.assertEquals(630, pass.calls.get(1).getEventTso());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);

        // Finishing without a version change still requires the complete history.
        Mockito.when(pass.check.getPendingWrites()).thenReturn(Map.of());
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check))
                .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        pass.loseReplyAt = 264;
        pass.run(0);
        Assertions.assertEquals(264, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.loseReplyAt = 0;
        pass.run(0);
        Assertions.assertEquals(528, pass.reads);
        Assertions.assertEquals(264, pass.calls.size());
        Assertions.assertEquals(Map.of(4L, 172L, 5L, 51L),
                pass.recovery.lastObservation(pass.job).activation.getCommitted());
    }

    @Test
    void firstCollectingWriterCanPublishAfterTheEmptyReverseRead() throws Exception {
        firstPublication(ChangelogWritePlan.Status.COLLECTING, "visible");
    }

    @Test
    void firstJoiningWriterCanPublishAfterTheEmptyReverseRead() throws Exception {
        firstPublication(ChangelogWritePlan.Status.MAY_JOIN, "visible");
    }

    @Test
    void firstPublicationStillNeedsTheLastEventReceipt() throws Exception {
        firstPublication(ChangelogWritePlan.Status.COLLECTING, "lost");
    }

    @Test
    void firstPublicationCannotOutwaitACollectingWriter() throws Exception {
        firstPublication(ChangelogWritePlan.Status.COLLECTING, "unchanged");
    }

    @Test
    void firstPublicationCannotCertifyAnUnchangedWindow() throws Exception {
        firstPublication(ChangelogWritePlan.Status.MAY_JOIN, "empty");
    }

    @Test
    void firstPublicationCannotCrossALeaderChange() throws Exception {
        firstPublication(ChangelogWritePlan.Status.COLLECTING, "leader");
    }

    @Test
    void firstPublicationNeedsAllVisiblePartitions() throws Exception {
        firstPublication(ChangelogWritePlan.Status.MAY_JOIN, "partial");
    }

    @Test
    void firstPublicationMustRecheckTheEndpoint() throws Exception {
        firstPublication(ChangelogWritePlan.Status.COLLECTING, "restart");
    }

    @Test
    void firstPublicationCannotUseAStaleSample() throws Exception {
        firstPublication(ChangelogWritePlan.Status.MAY_JOIN, "stale");
    }

    @Test
    void sameFirstCollectorMayPublishAfterTheEmptyReverseRead() throws Exception {
        firstPublication(ChangelogWritePlan.Status.COLLECTING, "visible", true);
    }

    @Test
    void sameFirstJoiningWriterMayPublishAfterTheEmptyReverseRead() throws Exception {
        firstPublication(ChangelogWritePlan.Status.MAY_JOIN, "visible", true);
    }

    @Test
    void sameFirstCollectorCannotSkipTheLastEventReceipt() throws Exception {
        firstPublication(ChangelogWritePlan.Status.COLLECTING, "lost", true);
    }

    @Test
    void sameFirstCollectorCannotAuthorizeAnUnchangedOrPartialRange() throws Exception {
        for (String mode : List.of("unchanged", "empty", "partial")) {
            firstPublication(ChangelogWritePlan.Status.COLLECTING, mode, true);
        }
    }

    @Test
    void sameFirstJoiningWriterCannotCrossAnIdentityChange() throws Exception {
        for (String mode : List.of("stale", "leader", "restart")) {
            firstPublication(ChangelogWritePlan.Status.MAY_JOIN, mode, true);
        }
    }

    private void firstPublication(ChangelogWritePlan.Status state, String mode) throws Exception {
        firstPublication(state, mode, false);
    }

    private void firstPublication(ChangelogWritePlan.Status state, String mode, boolean presentAtCut)
            throws Exception {
        var next = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        EventPass pass = firstArrival(true, !mode.equals("partial"), next);
        var manager = pass.env.getGlobalTransactionMgr();
        var pending = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        Mockito.when(pending.getPendingWrites()).thenReturn(Map.of(1172L, state));
        var joined = new AtomicBoolean();
        var probes = new AtomicLong();
        var visits = new AtomicLong();
        long epoch = pass.env.getEpoch();
        pass.duringQuietCheck = () -> joined.set(true);
        pass.loseReplyAt = mode.equals("lost") ? 4 : 0;
        if (presentAtCut) {
            Mockito.when(pass.check.getPendingWrites()).thenReturn(Map.of(1172L, state));
            Mockito.doAnswer(call -> probes.get() >= 3 && !mode.equals("unchanged")
                    ? ChangelogWritePlan.CommitStatus.CHANGED : ChangelogWritePlan.CommitStatus.PENDING_WRITES)
                    .when(manager).recheckChangelogCommits(pass.table, pass.check);
        } else {
            Mockito.doAnswer(call -> joined.get() ? ChangelogWritePlan.CommitStatus.CHANGED
                    : ChangelogWritePlan.CommitStatus.BE_UNVERIFIED)
                    .when(manager).recheckChangelogCommits(pass.table, pass.check);
        }
        Mockito.when(manager.recheckChangelogCommits(pass.table, pending)).thenAnswer(call -> {
            long count = probes.incrementAndGet();
            Assertions.assertTrue(count <= 8);
            if (count < 3 || mode.equals("unchanged")) {
                return ChangelogWritePlan.CommitStatus.PENDING_WRITES;
            }
            if (mode.equals("leader")) {
                Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
            }
            return mode.equals("stale") ? ChangelogWritePlan.CommitStatus.STALE_JOB
                    : ChangelogWritePlan.CommitStatus.CHANGED;
        });
        if (mode.equals("empty")) {
            Mockito.when(next.getPublished()).thenReturn(Map.of());
        }
        Mockito.doAnswer(call -> {
            if (!joined.get()) {
                return pass.check;
            }
            if (visits.incrementAndGet() == 1) {
                return pending;
            }
            Assertions.assertEquals(2, visits.get());
            Assertions.assertTrue(probes.get() >= 3);
            Assertions.assertFalse(mode.equals("unchanged") || mode.equals("stale"));
            if (!mode.equals("empty")) {
                // Both partitions commit together, outside any locks held by the private scan.
                pass.appendCommitted.run();
            }
            if (mode.equals("restart")) {
                pass.endpoint = () -> false;
            }
            return next;
        }).when(manager).inspectChangelogCommits(pass.job);
        var result = pass.observe();
        Assertions.assertTrue(joined.get());
        Assertions.assertEquals(2, pass.quietReplies.size());
        if (mode.equals("visible") || mode.equals("lost")) {
            Assertions.assertEquals(4, pass.calls.size(), "first publication was missed after the empty reverse read");
            Assertions.assertEquals(4, new HashSet<>(pass.calls).size());
            Assertions.assertEquals(2, visits.get());
        }
        if (mode.equals("visible")) {
            Assertions.assertNotNull(result);
            Assertions.assertNotNull(result.activation);
            Assertions.assertEquals(Map.of(4L, 42L, 5L, 51L), result.activation.getCommitted());
            Assertions.assertEquals(Map.of(4L, 502L, 5L, 502L), result.activation.getLastCommits());
            Assertions.assertNotNull(result.prepareActivation());
        } else if (result != null) {
            Assertions.assertNull(result.activation);
            Assertions.assertNull(result.prepareActivation());
        }
        Assertions.assertFalse(pass.table.hasChangelog());
    }

    @Test
    void collectingFirstWriterMayFinishDuringFrozenPrefixConfirmation() throws Exception {
        EventPass pass = firstArrival(true, true);
        collectingWriter(pass);
        var result = pass.observe();
        Assertions.assertEquals(2, pass.quietReplies.size());
        Assertions.assertEquals(4, pass.calls.size());
        Assertions.assertNotNull(result.activation);
        Assertions.assertEquals(Map.of(4L, 42L, 5L, 51L), result.activation.getCommitted());
        Assertions.assertEquals(Map.of(4L, 502L, 5L, 502L), result.activation.getLastCommits());
        Assertions.assertNotNull(result.prepareActivation());
    }

    @Test
    void collectingFirstWriterNeverCertifiesTheEmptyCutOrAnIncompleteFirstCommit() throws Exception {
        EventPass running = firstArrival(true, true);
        collectingWriter(running);
        running.duringQuietCheck = () -> {};
        var pending = running.observe();
        Assertions.assertEquals(2, running.quietReplies.size());
        Assertions.assertEquals(ChangelogWritePlan.CommitStatus.PENDING_WRITES, pending.commitStatus);
        Assertions.assertNull(pending.activation);
        Assertions.assertNull(pending.prepareActivation());
        Assertions.assertTrue(running.calls.isEmpty());

        EventPass partial = firstArrival(true, false);
        collectingWriter(partial);
        Assertions.assertNull(partial.observe().activation);
        Assertions.assertEquals(51, partial.table.getPartition(5).getCommittedVersion());

        EventPass lost = firstArrival(true, true);
        collectingWriter(lost);
        lost.loseReplyAt = 4;
        Assertions.assertNull(lost.observe().activation);
        Assertions.assertEquals(4, lost.calls.size());

        EventPass unknown = firstArrival(true, true);
        collectingWriter(unknown);
        Mockito.when(unknown.check.getPendingWrites()).thenReturn(Map.of(1172L, ChangelogWritePlan.Status.UNKNOWN));
        Assertions.assertNull(unknown.observe().activation);
        Assertions.assertTrue(unknown.quietReplies.isEmpty());
    }

    private EventPass pendingOnFirstPage(ChangelogWritePlan.Status state, boolean changes, boolean visible)
            throws Exception {
        EventPass pass = singlePageWithConcurrentCommit(visible);
        pass.change = reply -> {};
        var manager = pass.env.getGlobalTransactionMgr();
        var pending = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        var next = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        Mockito.when(pass.check.getPendingWrites()).thenReturn(Map.of(1172L, state));
        Mockito.when(pending.getPendingWrites()).thenReturn(Map.of(1172L, state));
        Mockito.when(next.getPublished()).thenAnswer(call -> Map.copyOf(pass.manifests));
        var waiting = ChangelogWritePlan.CommitStatus.PENDING_WRITES;
        var changed = ChangelogWritePlan.CommitStatus.CHANGED;
        int[] checks = {0};
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check))
                .thenAnswer(call -> pass.manifests.containsKey(1172L) ? changed : waiting);
        Mockito.when(manager.recheckChangelogCommits(pass.table, pending)).thenAnswer(call -> {
            Assertions.assertTrue(++checks[0] <= 8);
            return changes && checks[0] >= 3 ? changed : waiting;
        });
        Mockito.when(manager.recheckChangelogCommits(pass.table, next))
                .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        Mockito.when(manager.inspectChangelogCommits(pass.job)).thenAnswer(call -> {
            if (pass.manifests.containsKey(1172L)) {
                return next;
            }
            if (pass.calls.size() < 6) {
                return pass.check;
            }
            if (checks[0] == 0) {
                return pending;
            }
            Assertions.assertTrue(changes && checks[0] >= 3);
            pass.appendCommitted.run();
            return next;
        });
        return pass;
    }

    @Test
    void samePendingWriterCanPublishAfterTheFirstPage() throws Exception {
        for (var state : List.of(ChangelogWritePlan.Status.MAY_JOIN, ChangelogWritePlan.Status.COLLECTING)) {
            EventPass pass = pendingOnFirstPage(state, true, true);
            var result = pass.observe();
            Assertions.assertNotNull(result.activation, "did not follow the first page");
            Assertions.assertEquals(Map.of(4L, 44L, 5L, 52L), result.activation.getCommitted());
            Assertions.assertEquals(Map.of(4L, 502L, 5L, 502L), result.activation.getLastCommits());
            Assertions.assertEquals(10, pass.calls.size());
            Assertions.assertNotNull(result.prepareActivation());
        }
    }

    @Test
    void firstPagePublicationStillNeedsBothVisiblePartitions() throws Exception {
        var state = ChangelogWritePlan.Status.COLLECTING;
        EventPass waiting = pendingOnFirstPage(state, false, false);
        Assertions.assertNull(waiting.observe().activation);
        Assertions.assertEquals(6, waiting.calls.size());
        EventPass hidden = pendingOnFirstPage(state, true, false);
        Assertions.assertNull(hidden.observe().activation);
        Assertions.assertTrue(hidden.manifests.containsKey(1172L), "did not follow the hidden commit");
        Assertions.assertEquals(6, hidden.calls.size());
        Assertions.assertEquals(51, hidden.table.getPartition(5).getVisibleVersion());
    }

    @Test
    void firstPagePublicationCannotReuseOnePartitionAfterALostReply() throws Exception {
        EventPass pass = pendingOnFirstPage(ChangelogWritePlan.Status.COLLECTING, true, true);
        pass.loseReplyAt = 10;
        Assertions.assertNull(pass.observe().activation);
        Assertions.assertEquals(10, pass.calls.size(), "did not inspect both sides");
        var before = List.copyOf(pass.calls);
        pass.loseReplyAt = 0;
        var replay = pass.observe();
        Assertions.assertNotNull(replay.activation);
        Assertions.assertEquals(before, pass.calls);
        Assertions.assertEquals(20, pass.reads);
        Assertions.assertNotNull(replay.prepareActivation());
    }

    @Test
    void preparedRecoveryDefersUntilPathReport() throws Exception {
        checkPendingReplicaReport(true, false);
    }

    @Test
    void preparedRecoveryDefersUntilSchemaReport() throws Exception {
        checkPendingReplicaReport(false, true);
    }

    @Test
    void preparedRecoveryRechecksPlacementAfterBothReports() throws Exception {
        checkPendingReplicaReport(true, true);
    }

    private void checkPendingReplicaReport(boolean missingPath, boolean missingSchema) throws Exception {
        QuietPass quiet = new QuietPass();
        var job = quiet.observe().job;
        var replica = quiet.table.getPartition(4).getBaseIndex().getTablet(104).getReplicaByBackendId(9);
        long path = replica.getPathHash();
        int hash = replica.getSchemaHash();
        int journalSize = quiet.journal.size();
        if (missingPath) {
            replica.setPathHash(-1);
        }
        if (missingSchema) {
            replica.setSchemaHash(-1);
        }
        quiet.replies.clear();
        for (int visit = 0; visit < 2; visit++) {
            var pass = Assertions.assertDoesNotThrow(() -> ChangelogPreparation.resume(
                    quiet.env, quiet.table, quiet), "missing report must not cancel the frozen cut");
            Assertions.assertTrue(pass == null || pass.activation == null);
            Assertions.assertTrue(quiet.replies.isEmpty());
            Assertions.assertSame(job, quiet.table.getChangelogSwitchIntent());
            Assertions.assertEquals(journalSize, quiet.journal.size());
            Assertions.assertFalse(quiet.table.hasChangelog());
            if (missingPath && missingSchema) {
                replica.setPathHash(path);
            }
        }
        replica.setPathHash(path);
        replica.setSchemaHash(hash);
        var fresh = quiet.observe();
        Assertions.assertSame(job, fresh.job);
        Assertions.assertEquals(job.getPlacement().getPairs().keySet(), quiet.replies.keySet());
        Assertions.assertNotNull(fresh.activation);
    }

    @Test
    void collectingWriterFinishingDuringDerivationNeedsIndependentTailReceipts() throws Exception {
        EventPass pass = singlePageWithConcurrentCommit(true);
        collectingWriter(pass);
        var result = pass.observe();
        Assertions.assertEquals(44, pass.table.getPartition(4).getCommittedVersion());
        Assertions.assertNotNull(result.activation);
        Assertions.assertEquals(Map.of(4L, 44L, 5L, 52L), result.activation.getCommitted());
        Assertions.assertEquals(Map.of(4L, 502L, 5L, 502L), result.activation.getLastCommits());
        Assertions.assertEquals(10, pass.calls.size());
        Assertions.assertNotNull(result.prepareActivation());
    }

    @Test
    void collectingWriterCanFinishDuringMultiPageVerification() throws Exception {
        EventPass pass = extendingPass();
        collectingWriter(pass);
        pass.run(0);
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertNotNull(result.activation);
        Assertions.assertEquals(Map.of(4L, 172L, 5L, 51L), result.activation.getCommitted());
        Assertions.assertEquals(Map.of(4L, 630L, 5L, 500L), result.activation.getLastCommits());
        Assertions.assertEquals(264, pass.calls.size());
        Assertions.assertNotNull(result.prepareActivation());
    }

    @Test
    void collectingWriterCannotAuthorizeAnOldCutOrSkipTailVerification() throws Exception {
        EventPass running = singlePageWithConcurrentCommit(true);
        collectingWriter(running);
        running.change = reply -> {};
        var pending = running.observe();
        Assertions.assertNull(pending.activation);
        Assertions.assertEquals(ChangelogWritePlan.CommitStatus.PENDING_WRITES, pending.commitStatus);
        Assertions.assertEquals(6, running.calls.size());

        EventPass hidden = singlePageWithConcurrentCommit(false);
        collectingWriter(hidden);
        Assertions.assertNull(hidden.observe().activation);
        Assertions.assertEquals(6, hidden.calls.size());

        EventPass lost = singlePageWithConcurrentCommit(true);
        collectingWriter(lost);
        lost.loseReplyAt = 10;
        Assertions.assertNull(lost.observe().activation);
        Assertions.assertEquals(10, lost.calls.size());

        EventPass revoked = extendingPass();
        collectingWriter(revoked);
        Consumer<TChangelogDeriveResult> append = revoked.change;
        revoked.change = reply -> {
            append.accept(reply);
            if (revoked.calls.size() == 264) {
                revoked.manifests.remove(73L);
            }
        };
        revoked.run(0, ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        Assertions.assertEquals(264, revoked.calls.size());
        Assertions.assertNull(revoked.recovery.lastObservation(revoked.job).activation);
    }

    private EventPass singlePageWithConcurrentCommit(boolean visible) throws Exception {
        return singlePageWithConcurrentCommit(visible, new EventPass(), () -> {});
    }

    private EventPass singlePageWithConcurrentCommit(boolean visible, EventPass pass, Runnable onFresh)
            throws Exception {
        pass.manifests = new HashMap<>(pass.check.getPublished());
        var next = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        var manager = pass.env.getGlobalTransactionMgr();
        var extra = pass.published(1172, Map.of(4L, 44L, 5L, 52L), 502);
        Mockito.when(next.getPublished()).thenReturn(Map.of(1172L, extra));
        Mockito.when(manager.recheckChangelogCommits(pass.table, next))
                .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check))
                .thenAnswer(call -> pass.manifests.containsKey(1172L)
                        ? ChangelogWritePlan.CommitStatus.CHANGED : ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        Mockito.when(manager.inspectChangelogCommits(pass.job))
                .thenAnswer(call -> {
                    if (!pass.manifests.containsKey(1172L)) {
                        return pass.check;
                    }
                    onFresh.run();
                    return next;
                });
        pass.appendCommitted = () -> {
            Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            try {
                pass.manifests.put(1172L, extra);
                commitBase(pass.table, 4, 44);
                commitBase(pass.table, 5, 52);
                pass.table.getPartition(4).setVisibleVersionAndTime(44, 123460);
                if (visible) {
                    pass.table.getPartition(5).setVisibleVersionAndTime(52, 123461);
                }
            } finally {
                pass.table.writeUnlock();
            }
        };
        pass.change = reply -> {
            if (pass.calls.size() == 6) {
                pass.appendCommitted.run();
            }
        };
        return pass;
    }

    @Test
    void shortWriterAtFreshTailIntentDoesNotDiscardThePrefix() throws Exception {
        verifyTailContention(1, false, false);
    }

    @Test
    void shortWriterAtFreshTailRecheckDoesNotRequireAnotherRpc() throws Exception {
        verifyTailContention(2, false, false);
    }

    @Test
    void shortWriterAtFreshTailSnapshotRevalidatesTheIntent() throws Exception {
        verifyTailContention(3, false, false);
    }

    @Test
    void leadershipChangeDuringPrivateTailBackoffDiscardsTheTail() throws Exception {
        verifyTailContention(3, true, false);
    }

    @Test
    void shortWriterAtTailSnapshotDoesNotPermitALostLastReply() throws Exception {
        verifyTailContention(3, false, true);
    }

    @Test
    void forwardScanContentionRetainsCompletedPrivateRange() throws Exception {
        EventPass pass = completedPrivateRange();
        AtomicLong misses = new AtomicLong();
        try (PendingWrite writer = new PendingWrite()) {
            Mockito.doAnswer(call -> {
                if (misses.get() == 0 && StackWalker.getInstance().walk(frames -> frames.anyMatch(frame ->
                        frame.getClassName().equals(ChangelogPreparation.class.getName() + "$Verification")
                                && frame.getMethodName().equals("collect")))) {
                    writer.begin(pass.table);
                    boolean acquired = (boolean) call.callRealMethod();
                    writer.close();
                    Assertions.assertFalse(acquired);
                    misses.incrementAndGet();
                    return false;
                }
                return call.callRealMethod();
            }).when(pass.table).tryReadLock(0, TimeUnit.MILLISECONDS);
            pass.run(0);
            Assertions.assertEquals(1, misses.get());
            Assertions.assertTrue(pass.recovery.lastObservation(pass.job).activation != null);
            Assertions.assertEquals(6, pass.calls.size());
            Assertions.assertEquals(6, new HashSet<>(pass.calls).size());
            Assertions.assertEquals(12, pass.reads);
        }
    }

    @Test
    void shortWriterAtTailForwardIntentRetainsThePrefix() throws Exception {
        verifyTailContention(4, false, false);
    }

    @Test
    void shortWriterAtTailForwardRecheckRetainsThePrefix() throws Exception {
        verifyTailContention(5, false, false);
    }

    @Test
    void termChangeAtTailForwardRecheckCannotBeRetried() throws Exception {
        verifyTailContention(5, true, false);
    }

    @Test
    void lostTailReplyAfterForwardContentionCannotAuthorizeActivation() throws Exception {
        verifyTailContention(4, false, true);
    }

    private void verifyTailContention(int blockAt, boolean newTerm, boolean loseLast) throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        AtomicLong samples = new AtomicLong();
        AtomicLong attempts = new AtomicLong();
        AtomicLong misses = new AtomicLong();
        EventPass pass = singlePageWithConcurrentCommit(true, new EventPass(List.of(), false, false, table),
                samples::incrementAndGet);
        long epoch = pass.env.getEpoch();
        pass.loseReplyAt = loseLast ? 10 : 0;
        try (PendingWrite writer = new PendingWrite()) {
            Mockito.doAnswer(call -> {
                if (samples.get() == 1 && attempts.incrementAndGet() == blockAt) {
                    writer.begin(table);
                    boolean acquired = (boolean) call.callRealMethod();
                    writer.close();
                    Assertions.assertFalse(acquired);
                    misses.incrementAndGet();
                    if (newTerm) {
                        Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
                    }
                    return false;
                }
                return call.callRealMethod();
            }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
            var result = pass.observe();
            Assertions.assertEquals(1, samples.get());
            Assertions.assertEquals(1, misses.get());
            Assertions.assertEquals(newTerm ? 6 : 10, pass.calls.size());
            Assertions.assertEquals(pass.calls.size(), new HashSet<>(pass.calls).size());
            if (newTerm || loseLast) {
                Assertions.assertTrue(result == null || result.activation == null);
                return;
            }
            Assertions.assertNotNull(result.activation);
            Assertions.assertEquals(Map.of(4L, 44L, 5L, 52L), result.activation.getCommitted());
            Assertions.assertNotNull(result.prepareActivation());
        }
    }

    private AtomicLong supplyTailSnapshots(EventPass pass, List<ChangelogWritePlan.CommitCheck> snapshots)
            throws Exception {
        var manager = pass.env.getGlobalTransactionMgr();
        AtomicLong count = new AtomicLong();
        Mockito.doAnswer(call -> {
            if (!pass.manifests.containsKey(1172L)) {
                return pass.check;
            }
            return snapshots.get((int) count.getAndIncrement());
        }).when(manager).inspectChangelogCommits(pass.job);
        return count;
    }

    private ChangelogWritePlan.CommitCheck tailSnapshot(EventPass pass, ChangelogWritePlan.CommitStatus status)
            throws Exception {
        var sample = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        Mockito.when(sample.getPublished()).thenAnswer(call -> Map.of(1172L, pass.manifests.get(1172L)));
        Mockito.when(pass.env.getGlobalTransactionMgr().recheckChangelogCommits(pass.table, sample))
                .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED, status);
        return sample;
    }

    @Test
    void supersededTailSnapshotRechecksTheNewGenerationWithoutReplayingTheHead() throws Exception {
        EventPass pass = singlePageWithConcurrentCommit(true);
        var count = supplyTailSnapshots(pass, List.of(tailSnapshot(pass, ChangelogWritePlan.CommitStatus.CHANGED),
                tailSnapshot(pass, ChangelogWritePlan.CommitStatus.BE_UNVERIFIED)));
        var result = pass.observe();
        Assertions.assertTrue(result.activation != null);
        Assertions.assertEquals(2, count.get());
        Assertions.assertEquals(Map.of(4L, 44L, 5L, 52L), result.activation.getCommitted());
        Assertions.assertEquals(10, pass.calls.size());
        Assertions.assertEquals(10, new HashSet<>(pass.calls).size());
        Assertions.assertNotNull(result.prepareActivation());
    }

    @Test
    void privateTailSurvivesOneBusyFinalRead() throws Exception {
        contendAfterLastTail("release");
    }

    @Test
    void privateTailSharesItsFiniteReadBudget() throws Exception {
        contendAfterLastTail("exhaust");
    }

    @Test
    void privateTailCannotMoveAcrossLeaderTerms() throws Exception {
        contendAfterLastTail("term");
    }

    @Test
    void privateTailCannotSurviveLeadershipLoss() throws Exception {
        contendAfterLastTail("master");
    }

    private void contendAfterLastTail(String mode) throws Exception {
        var table = Mockito.spy(existingTable());
        var fixture = new EventPass(List.of(), false, false, table);
        var pass = singlePageWithConcurrentCommit(true, fixture, () -> {});
        var samples = new ArrayList<ChangelogWritePlan.CommitCheck>();
        for (int i = 0; i < 4; i++) {
            samples.add(tailSnapshot(pass, ChangelogWritePlan.CommitStatus.CHANGED));
        }
        var count = supplyTailSnapshots(pass, samples);
        AtomicLong misses = new AtomicLong();
        Mockito.doAnswer(call -> {
            // Inject only after the fourth superseded tail, outside any extension.
            if (count.get() == 4 && (misses.get() == 0 || mode.equals("exhaust"))
                    && StackWalker.getInstance().walk(frames -> {
                        List<String> names = frames.map(StackWalker.StackFrame::getMethodName).toList();
                        return names.contains("catchUp") && names.contains("matchesIntent")
                                && !names.contains("extend") && !names.contains("reread")
                                && !names.contains("currentSample");
                    })) {
                if (mode.equals("term")) {
                    Mockito.when(pass.env.getEpoch()).thenReturn(4L);
                }
                if (mode.equals("master")) {
                    Mockito.when(pass.env.isMaster()).thenReturn(false);
                }
                misses.incrementAndGet();
                return false;
            }
            return call.callRealMethod();
        }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
        var result = pass.observe();
        Assertions.assertEquals(4, count.get());
        Assertions.assertEquals(6, pass.calls.size());
        Assertions.assertEquals(6, new HashSet<>(pass.calls).size());
        Assertions.assertEquals(mode.equals("exhaust") ? 6 : 1, misses.get());
        if (mode.equals("release")) {
            Assertions.assertNotNull(result, "short flush discarded nonempty tail");
            Assertions.assertNull(result.activation);
            Assertions.assertNull(result.prepareActivation());
            Assertions.assertEquals(Map.of(4L, 43L, 5L, 51L), result.cursor.getAfter());
        } else {
            Assertions.assertNull(result);
        }
    }

    @Test
    void exhaustedSupersededSnapshotsCannotAuthorizeTheTail() throws Exception {
        EventPass pass = singlePageWithConcurrentCommit(true);
        var samples = new ArrayList<ChangelogWritePlan.CommitCheck>();
        for (int i = 0; i < 4; i++) {
            samples.add(tailSnapshot(pass, ChangelogWritePlan.CommitStatus.CHANGED));
        }
        var count = supplyTailSnapshots(pass, samples);
        var result = pass.observe();
        Assertions.assertNull(result.activation);
        Assertions.assertEquals(4, count.get());
        Assertions.assertEquals(6, pass.calls.size());
    }

    @Test
    void staleTailJobMustNotConsumeAnotherSnapshot() throws Exception {
        EventPass pass = singlePageWithConcurrentCommit(true);
        var count = supplyTailSnapshots(pass, List.of(tailSnapshot(pass, ChangelogWritePlan.CommitStatus.STALE_JOB)));
        Assertions.assertNull(pass.observe().activation);
        Assertions.assertEquals(1, count.get());
        Assertions.assertEquals(6, pass.calls.size());
    }

    @Test
    void supersededSnapshotCannotBeReusedOrDropPendingWriters() throws Exception {
        for (boolean repeat : List.of(false, true)) {
            EventPass pass = singlePageWithConcurrentCommit(true);
            var first = tailSnapshot(pass, ChangelogWritePlan.CommitStatus.CHANGED);
            if (!repeat) {
                Mockito.when(first.getPendingWrites()).thenReturn(Map.of(1173L, ChangelogWritePlan.Status.COLLECTING));
            }
            var count = supplyTailSnapshots(pass, List.of(first, repeat ? first
                    : tailSnapshot(pass, ChangelogWritePlan.CommitStatus.BE_UNVERIFIED)));
            Assertions.assertNull(pass.observe().activation);
            Assertions.assertEquals(2, count.get());
            Assertions.assertEquals(6, pass.calls.size());
        }
    }

    @Test
    void lostReplyAfterSupersededSnapshotCannotBeRetried() throws Exception {
        EventPass pass = singlePageWithConcurrentCommit(true);
        pass.loseReplyAt = 10;
        var count = supplyTailSnapshots(pass, List.of(tailSnapshot(pass, ChangelogWritePlan.CommitStatus.CHANGED),
                tailSnapshot(pass, ChangelogWritePlan.CommitStatus.BE_UNVERIFIED)));
        var result = pass.observe();
        Assertions.assertNull(result.activation);
        Assertions.assertEquals(2, count.get());
        Assertions.assertEquals(10, pass.calls.size());
        Assertions.assertEquals(10, new HashSet<>(pass.calls).size());
        Assertions.assertEquals(Map.of(4L, 43L, 5L, 51L), result.cursor.getAfter());
    }

    @Test
    void singlePageExtendsIfTheFirstInspectionOverlapsACommit() throws Exception {
        EventPass pass = singlePageWithConcurrentCommit(true);
        pass.change = reply -> {};
        pass.firstRead = reply -> {
            if (!pass.manifests.containsKey(1172L)) {
                pass.appendCommitted.run();
            }
        };
        var result = pass.observe();
        Assertions.assertNotNull(result.activation);
        Assertions.assertEquals(Map.of(4L, 44L, 5L, 52L), result.activation.getCommitted());
        Assertions.assertEquals(10, pass.calls.size());
        Assertions.assertNotNull(result.prepareActivation());
    }

    @Test
    void singlePageExtendsIfWriterFinishesInsideTheLastWindowRead() throws Exception {
        EventPass pass = singlePageWithConcurrentCommit(true);
        pass.change = reply -> {};
        pass.afterWindow = () -> {
            if (pass.starts.size() == 2) {
                pass.appendCommitted.run();
            }
        };
        var result = pass.observe();
        Assertions.assertNotNull(result.activation);
        Assertions.assertEquals(Map.of(4L, 44L, 5L, 52L), result.activation.getCommitted());
        Assertions.assertEquals(10, pass.calls.size());
        Assertions.assertEquals(4, pass.starts.size());
        Assertions.assertNotNull(result.prepareActivation());
    }

    @Test
    void singlePageCertifiesOneConcurrentMultiPartitionTailWithoutRepeatingTheHead() throws Exception {
        EventPass pass = singlePageWithConcurrentCommit(true);
        var result = pass.observe();
        Assertions.assertNotNull(result.activation);
        Assertions.assertEquals(Map.of(4L, 44L, 5L, 52L), result.activation.getCommitted());
        Assertions.assertEquals(Map.of(4L, 502L, 5L, 502L), result.activation.getLastCommits());
        Assertions.assertEquals(result.activation.getCommitted(), result.cursor.getAfter());
        Assertions.assertEquals(10, pass.calls.size());
        Assertions.assertEquals(4, pass.calls.stream().filter(call -> call.getEventTso() == 502).count());
        Assertions.assertTrue(result.prefixAdvanced);
        var prepared = result.prepareActivation();
        Assertions.assertNotNull(prepared);
        Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
        try {
            Assertions.assertNotNull(prepared.takeForReplay());
        } finally {
            pass.table.writeUnlock();
        }
    }

    @Test
    void singlePageTailMustBeVisibleCompleteAndPreserveTheOriginalReceipts() throws Exception {
        EventPass partial = singlePageWithConcurrentCommit(false);
        Assertions.assertNull(partial.observe().activation);
        Assertions.assertEquals(6, partial.calls.size());

        EventPass lost = singlePageWithConcurrentCommit(true);
        lost.loseReplyAt = 10;
        var incomplete = lost.observe();
        Assertions.assertNull(incomplete.activation);
        Assertions.assertEquals(10, lost.calls.size());
        Assertions.assertEquals(Map.of(4L, 43L, 5L, 51L), incomplete.cursor.getAfter());

        EventPass changed = singlePageWithConcurrentCommit(true);
        changed.replaceTailUid = true;
        Assertions.assertNull(changed.observe().activation);

        EventPass revoked = singlePageWithConcurrentCommit(true);
        Consumer<TChangelogDeriveResult> append = revoked.change;
        revoked.change = reply -> {
            append.accept(reply);
            if (revoked.calls.size() == 10) {
                revoked.manifests.remove(73L);
            }
        };
        Assertions.assertNull(revoked.observe().activation);
        Assertions.assertEquals(10, revoked.calls.size());
    }

    @Test
    void singlePageNeverFollowsASecondWriterOrCertifiesTheEarlierBound() throws Exception {
        EventPass pass = singlePageWithConcurrentCommit(true);
        Consumer<TChangelogDeriveResult> append = pass.change;
        pass.change = reply -> {
            append.accept(reply);
            if (pass.calls.size() == 10) {
                Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                try {
                    commitBase(pass.table, 4, 45);
                    pass.table.getPartition(4).setVisibleVersionAndTime(45, 123462);
                } finally {
                    pass.table.writeUnlock();
                }
            }
        };
        Assertions.assertNull(pass.observe().activation);
        Assertions.assertEquals(10, pass.calls.size());
        Assertions.assertEquals(45, pass.table.getPartition(4).getCommittedVersion());
    }

    private ChangelogWritePlan.CommitCheck finishWithoutNewVersion(EventPass pass) throws Exception {
        var manager = pass.env.getGlobalTransactionMgr();
        var fresh = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        // The two-page recheck models a retained rollback, not just a missing pending entry.
        TransactionState aborted = writer(1172L);
        aborted.setTransactionStatus(TransactionStatus.ABORTED);
        Mockito.when(manager.getTransactionState(pass.job.getDbId(), 1172L)).thenReturn(aborted);
        Mockito.when(pass.check.getPendingWrites()).thenReturn(Map.of(1172L, ChangelogWritePlan.Status.COLLECTING));
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check))
                .thenAnswer(call -> pass.calls.size() >= 3
                        ? ChangelogWritePlan.CommitStatus.CHANGED : ChangelogWritePlan.CommitStatus.PENDING_WRITES);
        Mockito.when(manager.recheckChangelogCommits(pass.table, fresh))
                .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        Mockito.when(manager.inspectChangelogCommits(pass.job)).thenAnswer(call ->
                pass.calls.size() >= 3 ? fresh : pass.check);
        return fresh;
    }

    @Test
    void swappedAbortCannotRetireTheLastPendingWriter() throws Exception {
        refuseUnprovenDeparture(1173L, TransactionStatus.ABORTED);
    }

    @Test
    void preparedLastWriterIsNotAConfirmedRollback() throws Exception {
        refuseUnprovenDeparture(1172L, TransactionStatus.PREPARE);
    }

    private void refuseUnprovenDeparture(long returnedId, TransactionStatus status) throws Exception {
        EventPass pass = completedTwoPages();
        finishWithoutNewVersion(pass);
        TransactionState other = writer(returnedId);
        other.setTransactionStatus(status);
        var manager = pass.env.getGlobalTransactionMgr();
        Mockito.when(manager.getTransactionState(pass.job.getDbId(), 1172L)).thenReturn(other);
        pass.calls.clear();
        pass.recovery.schedule(pass.env, Runnable::run, pass);
        Assertions.assertEquals(262, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        Assertions.assertFalse(pass.table.hasChangelog());
    }

    @Test
    void completedWriterWithoutNewVersionRechecksEveryPageInBothDirections() throws Exception {
        EventPass pass = completedTwoPages();
        finishWithoutNewVersion(pass);
        pass.run(0);
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertNotNull(result.activation);
        Assertions.assertEquals(262, pass.calls.size());
        var head = Map.of(4L, 41L, 5L, 50L);
        var tail = Map.of(4L, 169L, 5L, 51L);
        Assertions.assertEquals(List.of(head, tail, head, tail, tail, head), pass.starts);
        Assertions.assertEquals(Map.of(4L, 171L, 5L, 51L), result.activation.getCommitted());
        Assertions.assertNotNull(result.prepareActivation());
    }

    @Test
    void unchangedRangeStillRequiresAnIdleWriterSetAndMatchingManifests() throws Exception {
        EventPass pending = new EventPass();
        var next = finishWithoutNewVersion(pending);
        Mockito.when(next.getPendingWrites()).thenReturn(Map.of(1173L, ChangelogWritePlan.Status.COLLECTING));
        Mockito.when(pending.env.getGlobalTransactionMgr().recheckChangelogCommits(pending.table, next))
                .thenReturn(ChangelogWritePlan.CommitStatus.PENDING_WRITES);
        Assertions.assertNull(pending.observe().activation);

        EventPass changed = new EventPass();
        var conflict = finishWithoutNewVersion(changed);
        var other = changed.published(12, Map.of(4L, 43L), 520);
        Mockito.when(conflict.getPublished()).thenReturn(Map.of(12L, other));
        Assertions.assertNull(changed.observe().activation);

        EventPass missing = new EventPass();
        finishWithoutNewVersion(missing);
        missing.loseReplyAt = 5;
        Assertions.assertNull(missing.observe().activation);
        Assertions.assertEquals(5, missing.calls.size());
    }

    @Test
    void sameVersionsCannotHideRevocationDuringLastReverseRead() throws Exception {
        EventPass revoked = completedTwoPages();
        finishWithoutNewVersion(revoked);
        revoked.afterWindow = () -> {
            if (revoked.starts.size() == 5) {
                revoked.manifests.remove(73L);
            }
        };
        revoked.calls.clear();
        revoked.recovery.schedule(revoked.env, Runnable::run, revoked);
        Assertions.assertEquals(6, revoked.starts.size());
        Assertions.assertNull(revoked.recovery.lastObservation(revoked.job).activation);
        Assertions.assertFalse(revoked.table.hasChangelog());
    }

    private EventPass extendingPass() throws Exception {
        EventPass pass = completedTwoPages();
        var next = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        var manager = pass.env.getGlobalTransactionMgr();
        Mockito.when(manager.recheckChangelogCommits(pass.table, next))
                .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        var extra = pass.published(1172, Map.of(4L, 172L), 630);
        Mockito.when(next.getPublished()).thenReturn(Map.of(1172L, extra));
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check))
                .thenAnswer(call -> pass.manifests.containsKey(1172L)
                        ? ChangelogWritePlan.CommitStatus.CHANGED : ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        Mockito.when(manager.inspectChangelogCommits(pass.job))
                .thenAnswer(call -> pass.manifests.containsKey(1172L) ? next : pass.check);
        pass.appendCommitted = () -> {
            Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            try {
                pass.manifests.put(1172L, extra);
                commitBase(pass.table, 4, 172);
                pass.table.getPartition(4).setVisibleVersionAndTime(172, 123465);
            } finally {
                pass.table.writeUnlock();
            }
        };
        pass.change = reply -> {
            if (pass.calls.size() == 3) {
                pass.appendCommitted.run();
            }
        };
        return pass;
    }

    private EventPass transientWriter(ChangelogWritePlan.Status state, boolean changes,
            boolean publish, boolean revoke) throws Exception {
        EventPass pass = completedTwoPages();
        var manager = pass.env.getGlobalTransactionMgr();
        var pending = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        var next = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        Mockito.when(pending.getPendingWrites()).thenReturn(Map.of(1172L, state));
        var extra = pass.published(1172, Map.of(4L, 172L), 630);
        if (publish) {
            Mockito.when(next.getPublished()).thenReturn(Map.of(1172L, extra));
        }
        int[] generation = {0};
        int[] probes = {0};
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check))
                .thenAnswer(call -> generation[0] == 0 ? ChangelogWritePlan.CommitStatus.BE_UNVERIFIED
                        : ChangelogWritePlan.CommitStatus.CHANGED);
        Mockito.when(manager.recheckChangelogCommits(pass.table, pending)).thenAnswer(call -> {
            Assertions.assertTrue(++probes[0] <= 8);
            return changes && probes[0] >= 3 ? ChangelogWritePlan.CommitStatus.CHANGED
                    : ChangelogWritePlan.CommitStatus.PENDING_WRITES;
        });
        Mockito.when(manager.recheckChangelogCommits(pass.table, next))
                .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        Mockito.when(manager.inspectChangelogCommits(pass.job)).thenAnswer(call -> {
            if (generation[0] == 0) {
                return pass.check;
            }
            if (generation[0] == 1) {
                generation[0] = 2;
                return pending;
            }
            Assertions.assertTrue(changes && probes[0] >= 3);
            if (generation[0] == 2 && publish) {
                Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                try {
                    pass.manifests.put(1172L, extra);
                    commitBase(pass.table, 4, 172);
                    pass.table.getPartition(4).setVisibleVersionAndTime(172, 123465);
                    if (revoke) {
                        pass.manifests.remove(73L);
                    }
                } finally {
                    pass.table.writeUnlock();
                }
            }
            generation[0] = 3;
            return next;
        });
        pass.change = reply -> {
            if (pass.calls.size() == 3) {
                generation[0] = 1;
            }
        };
        return pass;
    }

    private void verifyPublishedWriter(ChangelogWritePlan.Status state) throws Exception {
        EventPass pass = transientWriter(state, true, true, false);
        pass.run(0);
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertNotNull(result.activation,
                "visible writer after transient sample was not independently checked");
        Assertions.assertEquals(Map.of(4L, 172L, 5L, 51L), result.activation.getCommitted());
        Assertions.assertEquals(Map.of(4L, 630L, 5L, 500L), result.activation.getLastCommits());
        Assertions.assertEquals(264, pass.calls.size());
        Assertions.assertNotNull(result.prepareActivation());
    }

    private EventPass pendingAtVerificationStart(ChangelogWritePlan.Status state, boolean changes,
            boolean revoke) throws Exception {
        EventPass pass = transientWriter(state, changes, true, revoke);
        Mockito.when(pass.check.getPendingWrites()).thenReturn(Map.of(1172L, state));
        Mockito.when(pass.env.getGlobalTransactionMgr().recheckChangelogCommits(pass.table, pass.check))
                .thenAnswer(call -> pass.manifests.containsKey(1172L)
                        ? ChangelogWritePlan.CommitStatus.CHANGED : ChangelogWritePlan.CommitStatus.PENDING_WRITES);
        return pass;
    }

    @Test
    void samePendingWriterCanPublishAfterFullVerification() throws Exception {
        for (var state : List.of(ChangelogWritePlan.Status.COLLECTING, ChangelogWritePlan.Status.MAY_JOIN)) {
            EventPass pass = pendingAtVerificationStart(state, true, false);
            pass.run(0);
            var result = pass.recovery.lastObservation(pass.job);
            Assertions.assertNotNull(result.activation);
            Assertions.assertEquals(Map.of(4L, 172L, 5L, 51L), result.activation.getCommitted());
            Assertions.assertEquals(Map.of(4L, 630L, 5L, 500L), result.activation.getLastCommits());
            Assertions.assertEquals(264, pass.calls.size());
            Assertions.assertNotNull(result.prepareActivation());
        }
    }

    @Test
    void samePendingWriterStillRequiresFreshTailReceipts() throws Exception {
        var state = ChangelogWritePlan.Status.COLLECTING;
        var waiting = ChangelogWritePlan.CommitStatus.PENDING_WRITES;
        EventPass unchanged = pendingAtVerificationStart(state, false, false);
        unchanged.run(0, waiting);
        Assertions.assertNull(unchanged.recovery.lastObservation(unchanged.job).activation);
        Assertions.assertEquals(262, unchanged.calls.size());
        EventPass other = pendingAtVerificationStart(state, true, false);
        Mockito.when(other.check.getPendingWrites()).thenReturn(Map.of(1173L, state));
        other.run(0, waiting);
        Assertions.assertFalse(other.manifests.containsKey(1172L));
        Assertions.assertNull(other.recovery.lastObservation(other.job).activation);
        EventPass lost = pendingAtVerificationStart(state, true, false);
        lost.loseReplyAt = 264;
        lost.run(0, waiting);
        Assertions.assertNull(lost.recovery.lastObservation(lost.job).activation);
        Assertions.assertEquals(264, lost.calls.size(), "missing fresh tail lookup");
    }

    @Test
    void samePendingWriterCannotMaskARevokedPrefix() throws Exception {
        EventPass revoked = pendingAtVerificationStart(ChangelogWritePlan.Status.MAY_JOIN, true, true);
        revoked.run(0, ChangelogWritePlan.CommitStatus.PENDING_WRITES);
        Assertions.assertTrue(revoked.manifests.containsKey(1172L), "tail did not publish");
        Assertions.assertFalse(revoked.manifests.containsKey(73L));
        Assertions.assertEquals(262, revoked.calls.size(), "must reject before deriving a broken extension");
        Assertions.assertNull(revoked.recovery.lastObservation(revoked.job).activation);
    }

    @Test
    void joiningWriterCanFinishBeforeTheLastTailRefresh() throws Exception {
        verifyPublishedWriter(ChangelogWritePlan.Status.MAY_JOIN);
    }

    @Test
    void collectingWriterCanFinishBeforeTheLastTailRefresh() throws Exception {
        verifyPublishedWriter(ChangelogWritePlan.Status.COLLECTING);
    }

    private EventPass publishInTwoSteps(ChangelogWritePlan.Status state, boolean sameWriter,
            boolean publish, boolean revoke) throws Exception {
        return publishInTwoSteps(state, sameWriter, publish, revoke, false);
    }

    private EventPass publishInTwoSteps(ChangelogWritePlan.Status state, boolean sameWriter,
            boolean publish, boolean revoke, boolean registering) throws Exception {
        EventPass pass = completedTwoPages();
        var manager = pass.env.getGlobalTransactionMgr();
        var collecting = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        var committing = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        var visible = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        long id = sameWriter ? 1172L : 1173L;
        var extra = pass.published(id, Map.of(4L, 172L), 630);
        Mockito.when(collecting.getPendingWrites()).thenReturn(Map.of(1172L, state));
        if (registering) {
            Mockito.when(committing.getPendingWrites()).thenReturn(Map.of(id, ChangelogWritePlan.Status.COLLECTING));
        } else {
            var status = ChangelogWritePlan.Status.BE_UNVERIFIED;
            Mockito.when(committing.getPendingWrites()).thenReturn(Map.of(id, status));
            var probe = extra.getProbe();
            Mockito.when(committing.getProbes()).thenReturn(Map.of(id, probe));
        }
        Mockito.when(visible.getPublished()).thenReturn(Map.of(id, extra));
        int[] generation = {0};
        int[] checks = {0, 0};
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check))
                .thenAnswer(call -> generation[0] == 0 ? ChangelogWritePlan.CommitStatus.BE_UNVERIFIED
                        : ChangelogWritePlan.CommitStatus.CHANGED);
        Mockito.when(manager.recheckChangelogCommits(pass.table, collecting))
                .thenAnswer(call -> ++checks[0] >= 3 ? ChangelogWritePlan.CommitStatus.CHANGED
                        : ChangelogWritePlan.CommitStatus.PENDING_WRITES);
        Mockito.when(manager.recheckChangelogCommits(pass.table, committing)).thenAnswer(call -> {
            Assertions.assertTrue(++checks[1] <= 8);
            return publish && checks[1] >= 3 ? ChangelogWritePlan.CommitStatus.CHANGED
                    : ChangelogWritePlan.CommitStatus.PENDING_WRITES;
        });
        Mockito.when(manager.recheckChangelogCommits(pass.table, visible))
                .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        Mockito.when(manager.inspectChangelogCommits(pass.job)).thenAnswer(call -> {
            if (generation[0] == 0) {
                return pass.check;
            }
            if (generation[0] == 1) {
                generation[0] = 2;
                return collecting;
            }
            Assertions.assertTrue(checks[0] >= 3);
            if (generation[0] == 2) {
                generation[0] = 3;
                if (registering) {
                    return committing;
                }
                Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                try {
                    commitBase(pass.table, 4, 172);
                } finally {
                    pass.table.writeUnlock();
                }
                return committing;
            }
            Assertions.assertTrue(sameWriter && publish && checks[1] >= 3,
                    "unrelated or unpublished writer cannot spend another refresh");
            if (generation[0] == 3) {
                generation[0] = 4;
                Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                try {
                    if (registering) {
                        commitBase(pass.table, 4, 172);
                    }
                    pass.manifests.put(id, extra);
                    pass.table.getPartition(4).setVisibleVersionAndTime(172, 123465);
                    if (revoke) {
                        pass.manifests.remove(73L);
                    }
                } finally {
                    pass.table.writeUnlock();
                }
            }
            return visible;
        });
        pass.change = reply -> {
            if (pass.calls.size() == 3) {
                generation[0] = 1;
            }
        };
        return pass;
    }

    private EventPass registerCommitAndPublish(String mode) throws Exception {
        EventPass pass = completedTwoPages();
        var manager = pass.env.getGlobalTransactionMgr();
        var joining = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        var registered = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        var assigned = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        var visible = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        long id = mode.equals("substitute") ? 1173L : 1172L;
        var extra = pass.published(id, Map.of(4L, 172L), 630);
        var pending = ChangelogWritePlan.CommitStatus.PENDING_WRITES;
        var changed = ChangelogWritePlan.CommitStatus.CHANGED;
        var clear = ChangelogWritePlan.CommitStatus.BE_UNVERIFIED;
        Mockito.when(joining.getPendingWrites()).thenReturn(Map.of(1172L, ChangelogWritePlan.Status.MAY_JOIN));
        Mockito.when(registered.getPendingWrites()).thenReturn(Map.of(1172L, ChangelogWritePlan.Status.COLLECTING));
        Mockito.when(assigned.getPendingWrites()).thenReturn(Map.of(id, ChangelogWritePlan.Status.BE_UNVERIFIED));
        var probe = extra.getProbe();
        Mockito.when(assigned.getProbes()).thenReturn(Map.of(id, probe));
        Mockito.when(visible.getPublished()).thenReturn(Map.of(id, extra));
        long epoch = pass.env.getEpoch();
        int[] step = {0};
        int[] checks = {0, 0, 0};
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check))
                .thenAnswer(call -> step[0] == 0 ? clear : changed);
        Mockito.when(manager.recheckChangelogCommits(pass.table, joining))
                .thenAnswer(call -> step[0] == 5 && mode.equals("stale") ? pending
                        : ++checks[0] >= 3 ? changed : pending);
        Mockito.when(manager.recheckChangelogCommits(pass.table, registered))
                .thenAnswer(call -> ++checks[1] >= 3 ? changed : pending);
        Mockito.when(manager.recheckChangelogCommits(pass.table, assigned)).thenAnswer(call -> {
            Assertions.assertTrue(++checks[2] <= 8);
            if (mode.equals("leader") && checks[2] == 3) {
                Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
            }
            return !mode.equals("invisible") && checks[2] >= 3 ? changed : pending;
        });
        Mockito.when(manager.recheckChangelogCommits(pass.table, visible)).thenReturn(clear);
        Mockito.when(manager.inspectChangelogCommits(pass.job)).thenAnswer(call -> {
            if (step[0] == 0) {
                return pass.check;
            }
            if (step[0] == 1) {
                step[0]++;
                return joining;
            }
            Assertions.assertTrue(checks[0] >= 3);
            if (step[0] == 2) {
                step[0]++;
                return registered;
            }
            Assertions.assertTrue(checks[1] >= 3);
            if (step[0] == 3) {
                step[0]++;
                Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                try {
                    commitBase(pass.table, 4, 172);
                } finally {
                    pass.table.writeUnlock();
                }
                return assigned;
            }
            Assertions.assertFalse(mode.equals("substitute") || mode.equals("invisible"));
            Assertions.assertTrue(checks[2] >= 3);
            if (step[0] == 4) {
                step[0]++;
                Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                try {
                    pass.manifests.put(id, extra);
                    pass.table.getPartition(4).setVisibleVersionAndTime(172, 123465);
                    if (mode.equals("revoke")) {
                        pass.manifests.remove(73L);
                    }
                } finally {
                    pass.table.writeUnlock();
                }
            }
            return visible;
        });
        pass.change = reply -> {
            if (pass.calls.size() == 3) {
                step[0] = 1;
            }
        };
        return pass;
    }

    @Test
    void oneWriterRegistersCommitsAndPublishesWithinTheSameBudget() throws Exception {
        EventPass pass = registerCommitAndPublish("normal");
        pass.run(0);
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertNotNull(result.activation, "lost registered commit before visibility");
        Assertions.assertEquals(Map.of(4L, 172L, 5L, 51L), result.activation.getCommitted());
        Assertions.assertEquals(Map.of(4L, 630L, 5L, 500L), result.activation.getLastCommits());
        Assertions.assertEquals(264, pass.calls.size());
        Assertions.assertNotNull(result.prepareActivation());
    }

    @Test
    void registeredCommitStillChecksAllPriorSamplesAndHead() throws Exception {
        for (String mode : List.of("substitute", "invisible", "stale", "revoke", "leader")) {
            EventPass pass = registerCommitAndPublish(mode);
            if (mode.equals("leader")) {
                long term = pass.env.getEpoch();
                pass.calls.clear();
                pass.prefixes = 0;
                pass.reads = 0;
                pass.recovery.schedule(pass.env, Runnable::run, pass, 0);
                Assertions.assertEquals(term + 1, pass.env.getEpoch(), "no term change after registration");
                Assertions.assertEquals("", pass.recovery.lastPass(pass.job));
                Assertions.assertNull(pass.recovery.lastObservation(pass.job));
                Assertions.assertEquals(3, pass.journal.size());
                Assertions.assertSame(pass.job, pass.table.getChangelogSwitchIntent());
                Assertions.assertFalse(pass.table.hasChangelog());
            } else {
                pass.run(0);
            }
            var observation = pass.recovery.lastObservation(pass.job);
            Assertions.assertTrue(observation == null || observation.activation == null, mode);
            Assertions.assertEquals(262, pass.calls.size(), mode);
        }
    }

    @Test
    void registeredCommitWithLostReplyCannotRetryOrActivate() throws Exception {
        EventPass pass = registerCommitAndPublish("normal");
        pass.loseReplyAt = 264;
        pass.run(0);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        Assertions.assertEquals(264, pass.calls.size(), "never inspected the registered tail");
    }

    @Test
    void registeringWriterCanPublishWithinTheSameReadBudget() throws Exception {
        EventPass pass = publishInTwoSteps(ChangelogWritePlan.Status.MAY_JOIN, true, true, false, true);
        pass.run(0);
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertNotNull(result.activation, "registration dropped the visible suffix");
        Assertions.assertEquals(Map.of(4L, 172L, 5L, 51L), result.activation.getCommitted());
        Assertions.assertEquals(Map.of(4L, 630L, 5L, 500L), result.activation.getLastCommits());
        Assertions.assertEquals(264, pass.calls.size());
        Assertions.assertNotNull(result.prepareActivation());
    }

    @Test
    void unrelatedOrUnchangedRegistrationCannotExtendTheReadBudget() throws Exception {
        EventPass different = publishInTwoSteps(ChangelogWritePlan.Status.MAY_JOIN, false, true, false, true);
        EventPass unchanged = publishInTwoSteps(ChangelogWritePlan.Status.COLLECTING, true, true, false, true);
        EventPass pending = publishInTwoSteps(ChangelogWritePlan.Status.MAY_JOIN, true, false, false, true);
        for (var pass : List.of(different, unchanged, pending)) {
            pass.run(0);
            Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
            Assertions.assertEquals(262, pass.calls.size());
        }
    }

    @Test
    void registeredWriterStillNeedsTheOriginalHeadAndLastReceipt() throws Exception {
        EventPass changed = publishInTwoSteps(ChangelogWritePlan.Status.MAY_JOIN, true, true, true, true);
        changed.run(0);
        Assertions.assertNull(changed.recovery.lastObservation(changed.job).activation);
        EventPass lost = publishInTwoSteps(ChangelogWritePlan.Status.MAY_JOIN, true, true, false, true);
        lost.loseReplyAt = 264;
        lost.run(0);
        Assertions.assertNull(lost.recovery.lastObservation(lost.job).activation);
        Assertions.assertEquals(264, lost.calls.size(), "registration dropped the last receipt");
    }

    @Test
    void followCollectingWriterThroughCommitAndPublication() throws Exception {
        for (var status : List.of(ChangelogWritePlan.Status.MAY_JOIN, ChangelogWritePlan.Status.COLLECTING)) {
            EventPass pass = publishInTwoSteps(status, true, true, false);
            pass.run(0);
            var result = pass.recovery.lastObservation(pass.job);
            Assertions.assertNotNull(result.activation, "lost the committed writer before visibility");
            Assertions.assertEquals(Map.of(4L, 172L, 5L, 51L), result.activation.getCommitted());
            Assertions.assertEquals(Map.of(4L, 630L, 5L, 500L), result.activation.getLastCommits());
            Assertions.assertEquals(264, pass.calls.size());
            Assertions.assertNotNull(result.prepareActivation());
        }
    }

    @Test
    void unrelatedPendingCommitCannotExtendThePublicationWait() throws Exception {
        EventPass pass = publishInTwoSteps(ChangelogWritePlan.Status.COLLECTING, false, true, false);
        pass.run(0);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        Assertions.assertEquals(262, pass.calls.size());
    }

    @Test
    void publicationWaitCannotCertifyAnInvisibleVersion() throws Exception {
        EventPass pass = publishInTwoSteps(ChangelogWritePlan.Status.MAY_JOIN, true, false, false);
        pass.run(0);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        Assertions.assertEquals(262, pass.calls.size());
    }

    @Test
    void twoStepPublicationMustRevalidateHeadAndEveryTailReceipt() throws Exception {
        EventPass changed = publishInTwoSteps(ChangelogWritePlan.Status.COLLECTING, true, true, true);
        changed.run(0);
        Assertions.assertNull(changed.recovery.lastObservation(changed.job).activation);
        EventPass lost = publishInTwoSteps(ChangelogWritePlan.Status.MAY_JOIN, true, true, false);
        lost.loseReplyAt = 264;
        lost.run(0);
        Assertions.assertNull(lost.recovery.lastObservation(lost.job).activation);
        Assertions.assertEquals(264, lost.calls.size(), "tail never reached the lost reply");
    }

    @Test
    void publicationHintAloneCannotProveAnUnchangedTail() throws Exception {
        EventPass pass = transientWriter(ChangelogWritePlan.Status.COLLECTING, true, false, false);
        pass.run(0);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void publicationHintCannotReplaceLostTailEvidence() throws Exception {
        EventPass pass = transientWriter(ChangelogWritePlan.Status.MAY_JOIN, true, true, false);
        pass.loseReplyAt = 264;
        pass.run(0);
        Assertions.assertEquals(264, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void unchangedCollectingWriterGetsNoFurtherInspection() throws Exception {
        EventPass pass = transientWriter(ChangelogWritePlan.Status.COLLECTING, false, false, false);
        pass.run(0);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void publicationHintCannotMaskAnEarlierSourceChange() throws Exception {
        EventPass pass = transientWriter(ChangelogWritePlan.Status.MAY_JOIN, true, true, true);
        pass.run(0);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        Assertions.assertFalse(pass.table.hasChangelog());
    }

    private EventPass writeDuringFinalPin(int pin, boolean invalidateEndpoint) throws Exception {
        EventPass pass = extendingPass();
        pass.change = reply -> {};
        AtomicLong pins = new AtomicLong();
        pass.endpoint = () -> {
            // Two forward pages and two reverse reads. Fire outside the table lock,
            // either before the last commit check or on the very last endpoint.
            if (pass.starts.size() == 4 && pins.incrementAndGet() == pin) {
                pass.appendCommitted.run();
                return !invalidateEndpoint;
            }
            return true;
        };
        return pass;
    }

    @Test
    void writeDuringFirstFinalPinExtendsTheVerifiedRange() throws Exception {
        checkWriteDuringFinalPin(1);
    }

    @Test
    void writeDuringLastFinalPinCannotLeaveAnOutdatedDecision() throws Exception {
        checkWriteDuringFinalPin(8);
    }

    private void checkWriteDuringFinalPin(int pin) throws Exception {
        EventPass pass = writeDuringFinalPin(pin, false);
        pass.run(0);
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(172, pass.table.getPartition(4).getCommittedVersion());
        Assertions.assertNotNull(result.activation);
        Assertions.assertEquals(Map.of(4L, 172L, 5L, 51L), result.activation.getCommitted());
        Assertions.assertEquals(Map.of(4L, 630L, 5L, 500L), result.activation.getLastCommits());
        Assertions.assertEquals(264, pass.calls.size());
        Assertions.assertEquals(8, pass.starts.size());
        Assertions.assertNotNull(result.prepareActivation());
    }

    @Test
    void lateWriterCannotMaskLostReceiptOrEndpointChange() throws Exception {
        EventPass lost = writeDuringFinalPin(1, false);
        lost.loseReplyAt = 264;
        lost.run(0);
        Assertions.assertNull(lost.recovery.lastObservation(lost.job).activation);
        Assertions.assertEquals(264, lost.calls.size());
        EventPass invalid = writeDuringFinalPin(8, true);
        invalid.run(0);
        Assertions.assertEquals(172, invalid.table.getPartition(4).getCommittedVersion());
        Assertions.assertNull(invalid.recovery.lastObservation(invalid.job).activation);
        Assertions.assertEquals(262, invalid.calls.size());
    }

    @Test
    void firstWriteDuringFinalPinRequiresDistinctTabletIdentities() throws Exception {
        for (boolean alias : List.of(false, true)) {
            EventPass pass = firstArrival(true, true);
            pass.duringQuietCheck = () -> {};
            pass.aliasFirstTablet = alias;
            pass.endpoint = () -> {
                if (pass.starts.size() == 2 && !pass.manifests.containsKey(1172L)) {
                    pass.appendCommitted.run();
                }
                return true;
            };
            var result = pass.observe();
            Assertions.assertEquals(42, pass.table.getPartition(4).getCommittedVersion());
            Assertions.assertEquals(4, pass.calls.size());
            if (alias) {
                Assertions.assertNull(result.activation);
            } else {
                Assertions.assertNotNull(result.activation);
                Assertions.assertEquals(Map.of(4L, 42L, 5L, 51L), result.activation.getCommitted());
                Assertions.assertNotNull(result.prepareActivation());
            }
        }
    }

    private EventPass writeBetweenReverseReads(boolean revokeHead) throws Exception {
        EventPass pass = extendingPass();
        pass.change = reply -> {};
        pass.afterWindow = () -> {
            // First collect both pages, then reread the tail before the head.
            if (pass.starts.size() == 3) {
                pass.appendCommitted.run();
                if (revokeHead) {
                    pass.manifests.remove(73L);
                }
            }
        };
        return pass;
    }

    @Test
    void multiPageWriterBetweenReverseReadsOnlyNeedsFreshTailReceipts() throws Exception {
        EventPass pass = writeBetweenReverseReads(false);
        pass.run(0);
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(172, pass.table.getPartition(4).getCommittedVersion());
        Assertions.assertNotNull(result.activation);
        Assertions.assertEquals(Map.of(4L, 172L, 5L, 51L), result.activation.getCommitted());
        Assertions.assertEquals(Map.of(4L, 630L, 5L, 500L), result.activation.getLastCommits());
        Assertions.assertEquals(264, pass.calls.size());
        Assertions.assertEquals(630, pass.calls.get(263).getEventTso());
        Assertions.assertEquals(8, pass.starts.size());
        Assertions.assertNotNull(result.prepareActivation());
    }

    @Test
    void reverseReadWriterCannotMaskMissingHeadOrLostTailReceipt() throws Exception {
        EventPass revoked = writeBetweenReverseReads(true);
        revoked.run(0);
        Assertions.assertNull(revoked.recovery.lastObservation(revoked.job).activation);
        Assertions.assertEquals(262, revoked.calls.size());

        EventPass lost = writeBetweenReverseReads(false);
        lost.loseReplyAt = 264;
        lost.run(0);
        Assertions.assertEquals(264, lost.calls.size());
        Assertions.assertNull(lost.recovery.lastObservation(lost.job).activation);
        Assertions.assertFalse(lost.table.hasChangelog());
    }

    @Test
    void concurrentVisibleTailGetsItsOwnFreshCommitCheckAndReceipts() throws Exception {
        EventPass pass = extendingPass();
        pass.run(0);
        var decision = pass.recovery.lastObservation(pass.job).activation;
        Assertions.assertNotNull(decision);
        var prepared = pass.recovery.lastObservation(pass.job).prepareActivation();
        Assertions.assertNotNull(prepared);
        pass.table.writeLock();
        try {
            Assertions.assertNotNull(prepared.takeForReplay());
        } finally {
            pass.table.writeUnlock();
        }
        Assertions.assertEquals(264, pass.calls.size());
        Assertions.assertEquals(630, pass.calls.get(263).getEventTso());
        Assertions.assertEquals(Map.of(4L, 630L, 5L, 500L), decision.getLastCommits());
        Assertions.assertEquals(Map.of(4L, 172L, 5L, 51L), decision.getCommitted());
    }

    @Test
    void tailCannotHideALostReplyRevokedHeadOrChangedTablet() throws Exception {
        EventPass lost = extendingPass();
        lost.loseReplyAt = 264;
        lost.run(0);
        Assertions.assertEquals(264, lost.calls.size());
        Assertions.assertNull(lost.recovery.lastObservation(lost.job).activation);

        EventPass revoked = extendingPass();
        Consumer<TChangelogDeriveResult> append = revoked.change;
        revoked.change = reply -> {
            append.accept(reply);
            if (revoked.calls.size() == 263) {
                revoked.manifests.remove(73L);
            }
        };
        revoked.run(0);
        Assertions.assertEquals(264, revoked.calls.size());
        Assertions.assertNull(revoked.recovery.lastObservation(revoked.job).activation);

        EventPass moved = extendingPass();
        moved.replaceTailUid = true;
        moved.run(0);
        Assertions.assertEquals(262, moved.calls.size());
        Assertions.assertNull(moved.recovery.lastObservation(moved.job).activation);
    }

    // Each arrival has a distinct transaction observation. A repeated observation
    // is deliberately covered separately and must not authorize more work.
    private EventPass movingHead(int arrivals) throws Exception {
        return movingHead(arrivals, 0);
    }

    private EventPass movingHead(int arrivals, int collectingSamples) throws Exception {
        int[] sizes = new int[arrivals];
        java.util.Arrays.fill(sizes, 1);
        return movingBursts(collectingSamples, sizes);
    }

    private EventPass movingBursts(int collectingSamples, int... sizes) throws Exception {
        return movingBursts(false, collectingSamples, sizes);
    }

    private EventPass movingBursts(boolean conflict, int collectingSamples, int... sizes) throws Exception {
        int arrivals = sizes.length;
        EventPass pass = completedTwoPages();
        var manager = pass.env.getGlobalTransactionMgr();
        List<ChangelogWritePlan.CommitCheck> samples = new ArrayList<>();
        samples.add(pass.check);
        for (int i = 1; i <= arrivals; ++i) {
            samples.add(Mockito.mock(ChangelogWritePlan.CommitCheck.class));
        }
        int[] generation = {0};
        for (int i = 0; i <= arrivals; ++i) {
            int sampled = i;
            boolean collecting = i < collectingSamples;
            if (collecting) {
                // The next writer follows all previously committed transactions in every burst.
                long writer = 1172L + (conflict ? i : java.util.Arrays.stream(sizes, 0, i).sum());
                Mockito.when(samples.get(i).getPendingWrites())
                        .thenReturn(Map.of(writer, ChangelogWritePlan.Status.COLLECTING));
            }
            var current = collecting ? ChangelogWritePlan.CommitStatus.PENDING_WRITES
                                     : ChangelogWritePlan.CommitStatus.BE_UNVERIFIED;
            Mockito.when(manager.recheckChangelogCommits(pass.table, samples.get(i)))
                    .thenAnswer(call -> generation[0] == sampled ? current : ChangelogWritePlan.CommitStatus.CHANGED);
        }
        Mockito.when(manager.inspectChangelogCommits(pass.job)).thenAnswer(call -> samples.get(generation[0]));
        pass.change = reply -> {
            int index = generation[0];
            int assigned = java.util.Arrays.stream(sizes, 0, index).sum();
            if (index >= arrivals || pass.calls.size() != (index == 0 ? 3 : 261 + assigned * 2)) {
                return;
            }
            long next = 171L + assigned + sizes[index];
            Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            try {
                for (long v = 172L + assigned; v <= next; v++) {
                    pass.manifests.put(1000 + v, pass.published(1000 + v, Map.of(4L, v), v + 458));
                }
                commitBase(pass.table, 4, next);
                pass.table.getPartition(4).setVisibleVersionAndTime(next, 123470 + next);
                generation[0]++;
            } finally {
                pass.table.writeUnlock();
            }
        };
        return pass;
    }

    @Test
    void assignedSuffixIsReadAfterPublication() throws Exception {
        checkFollowingWriter(ChangelogWritePlan.Status.BE_UNVERIFIED, "visible");
    }

    @Test
    void assignedSuffixStillRequiresEveryReceipt() throws Exception {
        checkFollowingWriter(ChangelogWritePlan.Status.BE_UNVERIFIED, "lost");
    }

    @Test
    void assignedSuffixMustRetainTheOriginalSources() throws Exception {
        checkFollowingWriter(ChangelogWritePlan.Status.BE_UNVERIFIED, "revoke");
    }

    @Test
    void assignedSuffixMayNotWaitForAStalledPublication() throws Exception {
        checkFollowingWriter(ChangelogWritePlan.Status.BE_UNVERIFIED, "stuck");
    }

    @Test
    void assignedSuffixMayNotUseAnUnchangedGeneration() throws Exception {
        checkFollowingWriter(ChangelogWritePlan.Status.BE_UNVERIFIED, "earlier");
    }

    @Test
    void assignedSuffixMayNotFollowAChangedPlan() throws Exception {
        checkFollowingWriter(ChangelogWritePlan.Status.BE_UNVERIFIED, "changedPlan");
    }

    @Test
    void assignedSuffixMayNotFollowAChangedTarget() throws Exception {
        checkFollowingWriter(ChangelogWritePlan.Status.BE_UNVERIFIED, "changedTarget");
    }

    @Test
    void assignedSuffixMayNotUseAStaleObservation() throws Exception {
        checkFollowingWriter(ChangelogWritePlan.Status.BE_UNVERIFIED, "stale");
    }

    @Test
    void assignedSuffixMayNotSubstituteAnUnversionedStream() throws Exception {
        checkFollowingWriter(ChangelogWritePlan.Status.BE_UNVERIFIED, "sealed");
    }

    @Test
    void assignedSuffixMayNotInferPublicationFromALaterGeneration() throws Exception {
        checkFollowingWriter(ChangelogWritePlan.Status.BE_UNVERIFIED, "invisible");
    }

    @Test
    void completedSuffixMayBeFollowedByACollectingWriter() throws Exception {
        checkFollowingWriter(ChangelogWritePlan.Status.COLLECTING, "visible");
    }

    @Test
    void completedSuffixMayBeFollowedByAJoiningWriter() throws Exception {
        checkFollowingWriter(ChangelogWritePlan.Status.MAY_JOIN, "visible");
    }

    @Test
    void completedSuffixStillNeedsTheLastReplicaOfTheFollowingWriter() throws Exception {
        checkFollowingWriter(ChangelogWritePlan.Status.COLLECTING, "lost");
    }

    @Test
    void completedSuffixCannotFollowAPersistentCollector() throws Exception {
        checkFollowingWriter(ChangelogWritePlan.Status.COLLECTING, "stuck");
    }

    @Test
    void completedSuffixMustRevalidateTheOriginalHeadAfterPublication() throws Exception {
        checkFollowingWriter(ChangelogWritePlan.Status.COLLECTING, "revoke");
    }

    @Test
    void completedSuffixCannotReuseAStaleCollector() throws Exception {
        checkFollowingWriter(ChangelogWritePlan.Status.COLLECTING, "stale");
    }

    @Test
    void completedSuffixCannotSubstituteAnotherPendingWriter() throws Exception {
        checkFollowingWriter(ChangelogWritePlan.Status.COLLECTING, "other");
    }

    @Test
    void completedSuffixCannotFollowAnUnchangedEarlierGeneration() throws Exception {
        checkFollowingWriter(ChangelogWritePlan.Status.COLLECTING, "earlier");
    }

    private void checkFollowingWriter(ChangelogWritePlan.Status state, String mode) throws Exception {
        EventPass pass = completedTwoPages();
        var manager = pass.env.getGlobalTransactionMgr();
        var first = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        var again = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        var last = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        var extra = pass.published(1173, Map.of(4L, 173L), 631);
        boolean assigned = state == ChangelogWritePlan.Status.BE_UNVERIFIED;
        if (assigned) {
            var original = extra.getProbe();
            var next = pass.published(mode.equals("changedPlan") ? 1174 : 1173,
                    Map.of(mode.equals("changedTarget") ? 5L : 4L, 173L), 631).getProbe();
            Mockito.when(first.getProbes()).thenReturn(Map.of(1173L, original));
            Mockito.when(again.getProbes()).thenReturn(Map.of(1173L, next));
            if (mode.equals("sealed")) {
                Mockito.when(again.getPrecommitted()).thenReturn(Set.of(1173L));
                Mockito.when(again.isPrecommitted(1173L)).thenReturn(true);
            }
        }
        Mockito.when(first.getPendingWrites()).thenReturn(Map.of(1173L, state));
        Mockito.when(again.getPendingWrites()).thenReturn(Map.of(mode.equals("other") ? 1174L : 1173L, state));
        Mockito.when(last.getPublished()).thenReturn(Map.of(1173L, extra));
        int[] generation = {0};
        int[] probes = {0};
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check)).thenAnswer(call -> generation[0] == 0
                ? ChangelogWritePlan.CommitStatus.BE_UNVERIFIED : ChangelogWritePlan.CommitStatus.CHANGED);
        Mockito.when(manager.recheckChangelogCommits(pass.table, first)).thenAnswer(call ->
                generation[0] == 4 && !mode.equals("earlier")
                        ? ChangelogWritePlan.CommitStatus.CHANGED : ChangelogWritePlan.CommitStatus.PENDING_WRITES);
        Mockito.when(manager.recheckChangelogCommits(pass.table, again)).thenAnswer(call -> {
            Assertions.assertTrue(++probes[0] <= 8);
            if (mode.equals("stale")) {
                return ChangelogWritePlan.CommitStatus.STALE_JOB;
            }
            return !mode.equals("stuck") && probes[0] >= 3
                    ? ChangelogWritePlan.CommitStatus.CHANGED : ChangelogWritePlan.CommitStatus.PENDING_WRITES;
        });
        Mockito.when(manager.recheckChangelogCommits(pass.table, last))
                .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        Mockito.when(manager.inspectChangelogCommits(pass.job)).thenAnswer(call -> {
            if (generation[0] == 0) {
                return pass.check;
            }
            if (generation[0] == 1) {
                generation[0] = 2;
                return first;
            }
            if (generation[0] == 2) {
                generation[0] = 3;
                return again;
            }
            Assertions.assertEquals(3, generation[0]++);
            if (mode.equals("invisible")) {
                return last;
            }
            Assertions.assertFalse(Set.of("other", "stale", "stuck", "changedPlan", "changedTarget", "sealed")
                    .contains(mode));
            Assertions.assertTrue(probes[0] >= 3);
            Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            try {
                pass.manifests.put(1173L, extra);
                commitBase(pass.table, 4, 173);
                pass.table.getPartition(4).setVisibleVersionAndTime(173, 123466);
                if (mode.equals("revoke")) {
                    pass.manifests.remove(73L);
                }
            } finally {
                pass.table.writeUnlock();
            }
            return last;
        });
        pass.change = reply -> {
            if (pass.calls.size() == 3) {
                Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                try {
                    pass.manifests.put(1172L, pass.published(1172, Map.of(4L, 172L), 630));
                    commitBase(pass.table, 4, assigned ? 173 : 172);
                    pass.table.getPartition(4).setVisibleVersionAndTime(172, 123465);
                    generation[0] = 1;
                } finally {
                    pass.table.writeUnlock();
                }
            }
        };
        pass.loseReplyAt = mode.equals("lost") ? 266 : 0;
        pass.calls.clear();
        pass.recovery.schedule(pass.env, Runnable::run, pass, 0);
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertFalse(pass.table.hasChangelog());
        Assertions.assertEquals(3, pass.journal.size());
        Assertions.assertEquals(mode.equals("visible") || mode.equals("lost") ? 266 : 264,
                pass.calls.size(), "following writer receipt count");
        if (mode.equals("visible")) {
            Assertions.assertNotNull(result.activation);
            Assertions.assertEquals(Map.of(4L, 173L, 5L, 51L), result.activation.getCommitted());
            Assertions.assertNotNull(result.prepareActivation());
        } else {
            Assertions.assertNull(result.activation);
            Assertions.assertNull(result.prepareActivation());
        }
    }

    @Test
    void overlappingCollectingWritersVerifyEachTailBeforeTheFinalStableCut() throws Exception {
        EventPass pass = movingHead(3, 3);
        pass.run(0);
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertNotNull(result.activation);
        Assertions.assertEquals(Map.of(4L, 174L, 5L, 51L), result.activation.getCommitted());
        Assertions.assertEquals(268, pass.calls.size());
        Assertions.assertNotNull(result.prepareActivation());
        Assertions.assertFalse(pass.table.hasChangelog());
    }

    @Test
    void overlappingWritersCannotAuthorizeAPendingOrIncompleteTail() throws Exception {
        EventPass pending = movingHead(2, 3);
        pending.run(0, ChangelogWritePlan.CommitStatus.PENDING_WRITES);
        var last = pending.recovery.lastObservation(pending.job);
        Assertions.assertEquals(173, pending.table.getPartition(4).getCommittedVersion());
        Assertions.assertEquals(266, pending.calls.size());
        Assertions.assertNull(last.activation);
        Assertions.assertNull(last.prepareActivation());
        Assertions.assertFalse(pending.table.hasChangelog());

        EventPass lost = movingHead(3, 3);
        lost.loseReplyAt = 266;
        lost.run(0, ChangelogWritePlan.CommitStatus.PENDING_WRITES);
        Assertions.assertEquals(266, lost.calls.size());
        Assertions.assertNull(lost.recovery.lastObservation(lost.job).activation);
        Assertions.assertFalse(lost.table.hasChangelog());
    }

    @Test
    void severalAdvancesDuringReplicaWorkRetainEverySourceAndTheLatestCheck() throws Exception {
        EventPass pass = movingHead(3);
        pass.run(0);
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertNotNull(result.activation);
        Assertions.assertEquals(Map.of(4L, 174L, 5L, 51L), result.activation.getCommitted());
        Assertions.assertEquals(Map.of(4L, 632L, 5L, 500L), result.activation.getLastCommits());
        Assertions.assertEquals(268, pass.calls.size());
        var candidate = result.prepareActivation();
        Assertions.assertNotNull(candidate);
        pass.table.writeLock();
        try {
            Assertions.assertNotNull(candidate.takeForReplay());
        } finally {
            pass.table.writeUnlock();
        }
    }

    @Test
    void lostLaterReceiptCannotUseAnEarlierCompleteRange() throws Exception {
        EventPass pass = movingHead(3);
        pass.loseReplyAt = 266;
        pass.run(0);
        Assertions.assertEquals(266, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        Assertions.assertFalse(pass.table.hasChangelog());
    }

    private enum ScanTail {
        MISSING, REVOKED, LOST, REPEATED, DELAYED, PARTIAL, PARTIAL_REVOKED, FIRST_LOST
    }

    @Test
    void retainFullScanProgressWhenANewerTailIsUnavailable() throws Exception {
        verifyOvertakenFullScan(ScanTail.MISSING);
    }

    @Test
    void revokedFirstSourceDiscardsOvertakenFullScan() throws Exception {
        verifyOvertakenFullScan(ScanTail.REVOKED);
    }

    @Test
    void lostLastReplyDiscardsOvertakenFullScan() throws Exception {
        verifyOvertakenFullScan(ScanTail.LOST);
    }

    @Test
    void repeatedSampleCannotAdvanceOvertakenFullScan() throws Exception {
        verifyOvertakenFullScan(ScanTail.REPEATED);
    }

    @Test
    void delayedCommitKeepsOnlyTheCheckedFullScan() throws Exception {
        verifyOvertakenFullScan(ScanTail.DELAYED);
    }

    @Test
    void keepOnlyTheVerifiedHeadAfterAnIncompleteSecondTransaction() throws Exception {
        verifyOvertakenFullScan(ScanTail.PARTIAL);
    }

    @Test
    void discardTheHeadRevokedDuringAnIncompleteSecondTransaction() throws Exception {
        verifyOvertakenFullScan(ScanTail.PARTIAL_REVOKED);
    }

    @Test
    void keepOnlyTheVerifiedHeadWhenTheFirstTransactionFails() throws Exception {
        verifyOvertakenFullScan(ScanTail.FIRST_LOST);
    }

    private void verifyOvertakenFullScan(ScanTail tail) throws Exception {
        EventPass pass = completedTwoPages();
        var manager = pass.env.getGlobalTransactionMgr();
        var fresh = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        var changed = new AtomicBoolean();
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check))
                .thenAnswer(call -> changed.get() ? ChangelogWritePlan.CommitStatus.CHANGED
                        : ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        Mockito.when(manager.recheckChangelogCommits(pass.table, fresh))
                .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        Mockito.when(manager.inspectChangelogCommits(pass.job))
                .thenAnswer(call -> changed.get() && tail != ScanTail.REPEATED ? fresh : pass.check);
        // 171 was scheduled. 172 is visible when the full verification begins.
        pass.manifests.put(1172L, pass.published(1172, Map.of(4L, 172L), 630));
        commitBase(pass.table, 4, 172);
        pass.table.getPartition(4).setVisibleVersionAndTime(172, 123472);
        boolean added = tail == ScanTail.PARTIAL || tail == ScanTail.PARTIAL_REVOKED || tail == ScanTail.FIRST_LOST;
        pass.change = reply -> {
            if (tail == ScanTail.PARTIAL_REVOKED && pass.calls.size() == 266) {
                Assertions.assertNotNull(pass.manifests.remove(73L));
            }
            if (pass.calls.size() == 3 && changed.compareAndSet(false, true)) {
                Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                try {
                    commitBase(pass.table, 4, 173);
                    if (tail != ScanTail.DELAYED) {
                        pass.table.getPartition(4).setVisibleVersionAndTime(173, 123473);
                    }
                    if (added) {
                        commitBase(pass.table, 4, 174);
                        pass.table.getPartition(4).setVisibleVersionAndTime(174, 123474);
                        pass.manifests.put(1173L, pass.published(1173, Map.of(4L, 173L), 631));
                        pass.manifests.put(1174L, pass.published(1174, Map.of(4L, 174L), 632));
                    }
                    if (tail == ScanTail.REVOKED) {
                        Assertions.assertNotNull(pass.manifests.remove(73L));
                    }
                } finally {
                    pass.table.writeUnlock();
                }
            }
        };
        if (tail == ScanTail.LOST) {
            pass.loseReplyAt = 264;
        } else if (added) {
            pass.loseReplyAt = tail == ScanTail.FIRST_LOST ? 266 : 268;
        }
        pass.run(0);
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertTrue(changed.get());
        Assertions.assertEquals(added ? pass.loseReplyAt : 264, pass.calls.size());
        Assertions.assertNull(saved.activation);
        Assertions.assertNull(saved.prepareActivation());
        boolean keep = tail == ScanTail.MISSING || tail == ScanTail.DELAYED
                || tail == ScanTail.PARTIAL || tail == ScanTail.FIRST_LOST;
        Assertions.assertEquals(keep ? 172L : 171L, saved.cursor.getAfter().get(4L),
                "retain only a fully rechecked head after an interrupted extension");
        if (!keep) {
            return;
        }
        pass.change = reply -> {};
        pass.loseReplyAt = 0;
        pass.starts.clear();
        pass.manifests.put(1173L, pass.published(1173, Map.of(4L, 173L), 631));
        if (tail == ScanTail.DELAYED) {
            pass.table.getPartition(4).setVisibleVersionAndTime(173, 123473);
        }
        pass.run(added ? 2 : 1);
        Assertions.assertEquals(List.of(saved.cursor.getAfter()), pass.starts);
        Assertions.assertEquals(added ? 4 : 2, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).prepareActivation());
        pass.run(0);
        Assertions.assertEquals(added ? 268 : 266, pass.calls.size());
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(Map.of(4L, added ? 174L : 173L, 5L, 51L), result.activation.getCommitted());
        Assertions.assertNotNull(result.prepareActivation());
    }

    @Test
    void laterGenerationWithMissingTailKeepsOnlyTheReverseCheckedCursor() throws Exception {
        verifyDeferredGeneration(false);
    }

    @Test
    void revokedHeadCannotMoveTheCursorDuringAnIncompleteRefresh() throws Exception {
        verifyDeferredGeneration(true);
    }

    private void verifyDeferredGeneration(boolean revoke) throws Exception {
        EventPass pass = movingHead(2);
        var append = pass.change;
        var delayed = new AtomicReference<ChangelogWritePlan.Published>();
        pass.change = reply -> {
            append.accept(reply);
            if (pass.calls.size() == 264) {
                delayed.set(pass.manifests.remove(1173L));
                if (revoke) {
                    Assertions.assertNotNull(pass.manifests.remove(73L));
                }
            }
        };
        pass.run(0);
        Assertions.assertNotNull(delayed.get());
        Assertions.assertEquals(264, pass.calls.size());
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertNull(saved.activation);
        Assertions.assertNull(saved.prepareActivation());
        Assertions.assertEquals(revoke ? 171L : 172L, saved.cursor.getAfter().get(4L));
        if (revoke) {
            return;
        }
        pass.change = reply -> {};
        pass.manifests.put(1173L, delayed.get());
        pass.starts.clear();
        pass.run(1);
        Assertions.assertEquals(List.of(saved.cursor.getAfter()), pass.starts);
        Assertions.assertEquals(2, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.run(0);
        Assertions.assertEquals(266, pass.calls.size());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).prepareActivation());
    }

    @Test
    void shrinkingTailRejectsAnAlreadyPublishedPendingWriter() throws Exception {
        EventPass pass = movingBursts(true, 5, 17, 9, 3, 2, 1);
        pass.run(0, ChangelogWritePlan.CommitStatus.PENDING_WRITES);
        Assertions.assertEquals(262, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).prepareActivation());
    }

    @Test
    void shrinkingTailCanCloseTheLastGenerationWithoutAFullRestart() throws Exception {
        EventPass pass = movingBursts(5, 17, 9, 3, 2, 1);
        pass.run(0);
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertNotNull(result.activation, "strictly shrinking tail was discarded");
        Assertions.assertEquals(Map.of(4L, 203L, 5L, 51L), result.activation.getCommitted());
        Assertions.assertEquals(Map.of(4L, 661L, 5L, 500L), result.activation.getLastCommits());
        Assertions.assertEquals(326, pass.calls.size());
        Assertions.assertNotNull(result.prepareActivation());
    }

    @Test
    void shrinkingTailCanSpendAtMostTwoLastSamples() throws Exception {
        EventPass complete = movingBursts(0, 24, 10, 6, 3, 2, 1);
        complete.run(0);
        Assertions.assertEquals(354, complete.calls.size());
        Assertions.assertNotNull(complete.recovery.lastObservation(complete.job).prepareActivation());

        EventPass moving = movingBursts(0, 24, 10, 6, 4, 3, 2, 1);
        moving.run(0);
        Assertions.assertEquals(360, moving.calls.size());
        var last = moving.recovery.lastObservation(moving.job);
        Assertions.assertEquals(Map.of(4L, 220L, 5L, 51L), last.cursor.getAfter());
        Assertions.assertEquals(221, moving.table.getPartition(4).getCommittedVersion());
        Assertions.assertNull(last.prepareActivation());
    }

    @Test
    void lastSampleCanFinishWhenAConvergingTailRepeatsOneTransaction() throws Exception {
        for (int first : List.of(14, 19)) {
            EventPass pass = movingBursts(0, first, 8, 4, 1, 1, 1);
            pass.run(0);
            var result = pass.recovery.lastObservation(pass.job);
            Assertions.assertNotNull(result.activation, "the final singleton still fits the six-sample budget");
            long through = 171L + first + 15;
            Assertions.assertEquals(Map.of(4L, through, 5L, 51L), result.activation.getCommitted());
            Assertions.assertEquals(Map.of(4L, through + 458, 5L, 500L), result.activation.getLastCommits());
            Assertions.assertEquals(262 + 2 * (first + 15), pass.calls.size());
            Assertions.assertNotNull(result.prepareActivation());
        }
    }

    @Test
    void repeatedSingletonStillStopsBeforeASeventhSample() throws Exception {
        EventPass pass = movingBursts(0, 14, 8, 4, 1, 1, 1, 1);
        pass.run(0);
        var last = pass.recovery.lastObservation(pass.job);
        Assertions.assertNull(last.prepareActivation());
        Assertions.assertEquals(201, pass.table.getPartition(4).getCommittedVersion());
        Assertions.assertEquals(320, pass.calls.size(), "one final sample, no seventh sample");
    }

    @Test
    void finalSingletonDoesNotCertifyALostReceiptOrRevokedHistory() throws Exception {
        for (boolean lose : List.of(true, false)) {
            EventPass pass = movingBursts(0, 14, 8, 4, 1, 1, 1);
            var append = pass.change;
            pass.loseReplyAt = lose ? 320 : 0;
            pass.change = reply -> {
                append.accept(reply);
                if (pass.calls.size() == 320) {
                    Assertions.assertNotNull(pass.manifests.remove(73L));
                }
            };
            pass.run(0);
            Assertions.assertNull(pass.recovery.lastObservation(pass.job).prepareActivation());
            Assertions.assertEquals(320, pass.calls.size(), "a failed final sample must never be retried");
        }
    }

    @Test
    void plateauBeforeTheLastSampleOrAboveOneStillStops() throws Exception {
        EventPass first = movingBursts(0, 14, 8, 1, 1, 1);
        first.run(0);
        Assertions.assertNull(first.recovery.lastObservation(first.job).prepareActivation());
        Assertions.assertEquals(310, first.calls.size());
        EventPass larger = movingBursts(0, 39, 19, 10, 5, 5, 1);
        larger.run(0);
        Assertions.assertNull(larger.recovery.lastObservation(larger.job).prepareActivation());
        Assertions.assertEquals(418, larger.calls.size());
    }

    @Test
    void shrinkingTailCannotRecoverFromFlatOrGrowingArrivals() throws Exception {
        for (int second : List.of(8, 9)) {
            EventPass pass = movingBursts(0, 8, second, 4, 2, 1);
            pass.run(0);
            Assertions.assertEquals(262 + 2 * (14 + second), pass.calls.size());
            Assertions.assertNull(pass.recovery.lastObservation(pass.job).prepareActivation());
        }
    }

    @Test
    void shrinkingTailCannotRetryALostLastReceipt() throws Exception {
        EventPass pass = movingBursts(0, 17, 9, 3, 2, 1);
        pass.loseReplyAt = 326;
        pass.run(0);
        Assertions.assertEquals(326, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).prepareActivation());
    }

    @Test
    void shrinkingTailDoesNotHideARevokedFirstPage() throws Exception {
        EventPass pass = movingBursts(0, 17, 9, 3, 2, 1);
        var append = pass.change;
        pass.change = reply -> {
            append.accept(reply);
            if (pass.calls.size() == 326) {
                Assertions.assertNotNull(pass.manifests.remove(73L));
            }
        };
        pass.run(0);
        Assertions.assertEquals(326, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).prepareActivation());
    }

    @Test
    void shrinkingTailChargesTheOriginalTransactionBudget() throws Exception {
        EventPass pass = movingBursts(0, 80, 32, 12, 4, 1);
        pass.run(0);
        Assertions.assertEquals(262 + 2 * 128, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).prepareActivation());
    }

    @Test
    void constantArrivalsExhaustTheRefreshBudgetWithoutStoppingWriters() throws Exception {
        EventPass pass = movingHead(8);
        pass.run(0);
        Assertions.assertEquals(270, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        Assertions.assertEquals(176, pass.table.getPartition(4).getCommittedVersion());
        Assertions.assertFalse(pass.table.hasChangelog());
    }

    @Test
    void exhaustedRefreshKeepsTheVerifiedPositionButNoActivationProof() throws Exception {
        EventPass pass = movingHead(8);
        pass.run(0);
        var last = pass.recovery.lastObservation(pass.job);
        Assertions.assertNull(last.prepareActivation());
        Assertions.assertEquals(176, pass.table.getPartition(4).getCommittedVersion());
        Assertions.assertEquals(270, pass.calls.size());
        Assertions.assertEquals(Map.of(4L, 175L, 5L, 51L), last.cursor.getAfter());
        pass.change = reply -> {};
        pass.starts.clear();
        pass.run(1);
        Assertions.assertEquals(List.of(last.cursor.getAfter()), pass.starts);
        Assertions.assertEquals(2, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        // Only a fresh full pass can publish, even after the burst stops.
        pass.run(0);
        Assertions.assertEquals(272, pass.calls.size());
        var verified = pass.recovery.lastObservation(pass.job);
        Assertions.assertNotNull(verified.activation);
        Assertions.assertEquals(Map.of(4L, 176L, 5L, 51L), verified.activation.getCommitted());
        Assertions.assertNotNull(verified.prepareActivation());
    }

    @Test
    void revokedHeadAtRefreshLimitCannotAdvanceTheSchedulingCursor() throws Exception {
        EventPass pass = movingHead(8);
        var append = pass.change;
        pass.change = reply -> {
            append.accept(reply);
            if (pass.calls.size() == 270) {
                Assertions.assertNotNull(pass.manifests.remove(73L));
            }
        };
        pass.run(0);
        var last = pass.recovery.lastObservation(pass.job);
        Assertions.assertNull(last.prepareActivation());
        Assertions.assertEquals(270, pass.calls.size());
        Assertions.assertEquals(Map.of(4L, 171L, 5L, 51L), last.cursor.getAfter());
    }

    @Test
    void extensionStopsAtOneFreshRangeAndLeavesNextCommitForOrdinaryPaging() throws Exception {
        EventPass pass = extendingPass();
        var more = pass.published(1173, Map.of(4L, 173L), 631);
        Consumer<TChangelogDeriveResult> append = pass.change;
        pass.change = reply -> {
            append.accept(reply);
            if (pass.calls.size() == 263) {
                Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                try {
                    pass.manifests.put(1173L, more);
                    commitBase(pass.table, 4, 173);
                    pass.table.getPartition(4).setVisibleVersionAndTime(173, 123466);
                } finally {
                    pass.table.writeUnlock();
                }
            }
        };
        pass.run(0);
        Assertions.assertEquals(264, pass.calls.size());
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertNull(result.activation);
        Assertions.assertEquals(171L, result.cursor.getAfter().get(4L));
        pass.change = reply -> {};
        pass.run(2);
        Assertions.assertEquals(4, pass.calls.size());
    }

    private EventPass appendDuringVerification(int count, boolean together) throws Exception {
        EventPass pass = completedTwoPages();
        var manager = pass.env.getGlobalTransactionMgr();
        var fresh = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        AtomicLong generation = new AtomicLong();
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check))
                .thenAnswer(call -> generation.get() == 0 ? ChangelogWritePlan.CommitStatus.BE_UNVERIFIED
                        : ChangelogWritePlan.CommitStatus.CHANGED);
        Mockito.when(manager.recheckChangelogCommits(pass.table, fresh))
                .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        Mockito.when(manager.inspectChangelogCommits(pass.job))
                .thenAnswer(call -> generation.get() == 0 ? pass.check : fresh);
        pass.change = reply -> {
            if (pass.calls.size() != 3 || !generation.compareAndSet(0, 1)) {
                return;
            }
            long a = 171;
            long b = 51;
            for (int n = 1; n <= count; n++) {
                long txn = 2000L + n;
                Map<Long, Long> versions;
                if (together) {
                    versions = Map.of(4L, ++a, 5L, ++b);
                } else {
                    versions = n % 2 == 1 ? Map.of(4L, ++a) : Map.of(5L, ++b);
                }
                pass.manifests.put(txn, pass.published(txn, versions, 629L + n));
            }
            Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            try {
                commitBase(pass.table, 4, a);
                commitBase(pass.table, 5, b);
                pass.table.getPartition(4).setVisibleVersionAndTime(a, 123470);
                pass.table.getPartition(5).setVisibleVersionAndTime(b, 123471);
            } finally {
                pass.table.writeUnlock();
            }
        };
        return pass;
    }

    @Test
    void refreshCannotSplitAnAlreadyScheduledTransactionAcrossPartitions() throws Exception {
        EventPass pass = completedTwoPages();
        // The old cursor already includes 1171 on partition 4. A new report now
        // attributes the next version of partition 5 to the very same transaction.
        pass.manifests.put(1171L, pass.published(1171L, Map.of(4L, 171L, 5L, 52L), 629L));
        commitBase(pass.table, 5, 52);
        pass.table.getPartition(5).setVisibleVersionAndTime(52, 123472);
        pass.run(0);
        Assertions.assertTrue(pass.calls.isEmpty());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void refreshCannotInsertAnArrivalBeforeTheLastScheduledTransaction() throws Exception {
        EventPass pass = completedTwoPages();
        // Both per-partition sequences are contiguous, but their merged order
        // puts the new version of partition 5 before the scheduled end of 4.
        pass.manifests.put(1171L, pass.published(1171L, Map.of(4L, 171L), 630L));
        pass.manifests.put(2001L, pass.published(2001L, Map.of(5L, 52L), 629L));
        commitBase(pass.table, 5, 52);
        pass.table.getPartition(5).setVisibleVersionAndTime(52, 123472);
        pass.run(0);
        Assertions.assertTrue(pass.calls.isEmpty());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void refreshCountsCrossPartitionTransactionsOnlyOnce() throws Exception {
        EventPass pass = appendDuringVerification(128, true);
        pass.run(0);
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(262 + 128 * 4, pass.calls.size());
        Assertions.assertNotNull(result.activation);
        Assertions.assertEquals(Map.of(4L, 299L, 5L, 179L), result.activation.getCommitted());
        Assertions.assertEquals(Map.of(4L, 757L, 5L, 757L), result.activation.getLastCommits());
        Assertions.assertNotNull(result.prepareActivation());
    }

    @Test
    void refreshCannotUseOnlyThreeOfTheLastFourReplicaReplies() throws Exception {
        EventPass pass = appendDuringVerification(65, true);
        pass.loseReplyAt = 262 + 65 * 4;
        pass.run(0);
        Assertions.assertEquals(pass.loseReplyAt, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        Assertions.assertFalse(pass.table.hasChangelog());
    }

    @Test
    void refreshStillDefersMoreThanOnePageSplitAcrossPartitions() throws Exception {
        EventPass pass = appendDuringVerification(129, false);
        pass.run(0);
        Assertions.assertEquals(262, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.run(128);
        Assertions.assertEquals(256, pass.calls.size());
        pass.run(1);
        Assertions.assertEquals(2, pass.calls.size());
        pass.run(0);
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertNotNull(result.activation);
        Assertions.assertEquals(Map.of(4L, 236L, 5L, 115L), result.activation.getCommitted());
        Assertions.assertEquals(Map.of(4L, 758L, 5L, 757L), result.activation.getLastCommits());
    }

    private void appendVisibleBurst(EventPass pass, int first, int last) {
        for (long version = first; version <= last; version++) {
            long txn = version + 1000;
            pass.manifests.put(txn, pass.published(txn, Map.of(4L, version), version + 458));
        }
        commitBase(pass.table, 4, last);
        pass.table.getPartition(4).setVisibleVersionAndTime(last, 123460L + last);
    }

    @Test
    void movingBurstDerivesTheTailBeforeReplayingTheOldRange() throws Exception {
        EventPass pass = completedTwoPages();
        appendVisibleBurst(pass, 172, 187);
        pass.run(16);
        Assertions.assertEquals(32, pass.reads);
        Assertions.assertEquals(32, pass.calls.size());
        Assertions.assertEquals(630L, pass.calls.get(0).getEventTso());
        Assertions.assertEquals(645L, pass.calls.get(31).getEventTso());
        var cursor = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(Map.of(4L, 187L, 5L, 51L), cursor.cursor.getAfter());
        Assertions.assertNull(cursor.prepareActivation());
        // Another equally large burst must not postpone the full verification again.
        appendVisibleBurst(pass, 188, 203);
        pass.run(0);
        Assertions.assertEquals(326, pass.calls.size());
        Assertions.assertEquals(652, pass.reads);
        Assertions.assertEquals(500L, pass.calls.get(0).getEventTso());
        Assertions.assertEquals(661L, pass.calls.get(325).getEventTso());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).prepareActivation());
    }

    @Test
    void movingBurstCannotRetainALostReplicaOrHideAnInvalidEarlierSource() throws Exception {
        EventPass pass = completedTwoPages();
        appendVisibleBurst(pass, 172, 187);
        pass.loseReplyAt = 2;
        pass.run(0);
        Assertions.assertEquals(2, pass.calls.size());
        Assertions.assertEquals(630L, pass.calls.get(0).getEventTso(), "expected private tail before history");
        var failed = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(171L, failed.cursor.getAfter().get(4L));
        Assertions.assertNull(failed.prepareActivation());
        pass.loseReplyAt = 0;
        pass.run(16);
        Assertions.assertEquals(32, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).prepareActivation());
        pass.firstRead = reply -> {
            if (reply.getObserved().getPlan().getWriteTxnId() == 12L) {
                reply.getObserved().getPlan().setJobId(-1);
            }
        };
        pass.run(0);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).prepareActivation());
        pass.firstRead = reply -> {};
        pass.run(0);
        Assertions.assertEquals(294, pass.calls.size());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).prepareActivation());
    }

    @Test
    void movingBurstRejectsAChangedTailBeforeTheFirstDerivation() throws Exception {
        EventPass pass = completedTwoPages();
        appendVisibleBurst(pass, 172, 187);
        pass.afterWindow = () -> {
            if (pass.starts.size() == 2) {
                pass.manifests.put(1187L, pass.published(1187L, Map.of(4L, 187L), 646L));
            }
        };
        pass.run(0);
        Assertions.assertTrue(pass.calls.isEmpty(), "changed tail reached derivation");
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(171L, result.cursor.getAfter().get(4L));
        Assertions.assertNull(result.prepareActivation());
    }

    @Test
    void movingBurstCountsSharedTransactionsJustOnce() throws Exception {
        EventPass pass = completedTwoPages();
        for (long i = 1; i <= 8; i++) {
            long txn = 1171L + i;
            pass.manifests.put(txn, pass.published(txn, Map.of(4L, 171L + i, 5L, 51L + i), 629L + i));
        }
        commitBase(pass.table, 4, 179);
        commitBase(pass.table, 5, 59);
        pass.table.getPartition(4).setVisibleVersionAndTime(179, 123472);
        pass.table.getPartition(5).setVisibleVersionAndTime(59, 123472);
        pass.run(0);
        Assertions.assertEquals(294, pass.calls.size());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).prepareActivation());
    }

    @Test
    void oversizedVerificationStillLetsTheOrdinaryCursorProgress() throws Exception {
        EventPass pass = completedTwoPages();
        // More than one page arrived since the last pass. Prioritize forward progress
        // on the ordinary cursor before considering a fresh verification.
        for (long version = 172; version <= 299; version++) {
            long txn = version + 1000;
            pass.manifests.put(txn, pass.published(txn, Map.of(4L, version), version + 458));
        }
        commitBase(pass.table, 4, 554);
        pass.table.getPartition(4).setVisibleVersionAndTime(554, 123463);
        pass.run(128);
        Assertions.assertEquals(List.of(Map.of(4L, 171L, 5L, 51L)), pass.starts);
        Assertions.assertEquals(256, pass.calls.size());
        var progress = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(Map.of(4L, 299L, 5L, 51L), progress.cursor.getAfter());
        Assertions.assertNull(progress.activation);
    }

    @Test
    void leaderChangeDuringSecondPageDiscardsAllReceipts() throws Exception {
        EventPass pass = completedTwoPages();
        pass.calls.clear();
        pass.prefixes = 0;
        pass.change = reply -> {
            if (pass.calls.size() == 259) {
                Mockito.when(pass.env.getEpoch()).thenReturn(4L);
            }
        };
        pass.recovery.schedule(pass.env, Runnable::run, pass);
        Assertions.assertEquals(259, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job));
        pass.change = reply -> {};
        pass.run(128);
        Assertions.assertEquals(500, pass.calls.get(0).getEventTso());
        pass.run(2);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.run(0);
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void privatePageRetainsCheckedPositionAfterAFlushAtPlacement() throws Exception {
        checkPrivatePagePlacement(true, false);
    }

    @Test
    void privatePagePlacementCannotKeepProgressAcrossTerms() throws Exception {
        checkPrivatePagePlacement(true, true);
    }

    @Test
    void privatePagePlacementCannotOutwaitAnOngoingWriter() throws Exception {
        checkPrivatePagePlacement(false, false);
    }

    private void checkPrivatePagePlacement(boolean release, boolean stepDown) throws Exception {
        EventPass pass = new EventPass(List.of(), false, false, Mockito.spy(existingTable()));
        populateTwoPages(pass);
        long epoch = pass.env.getEpoch();
        var missed = new AtomicBoolean();
        try (PendingWrite writer = new PendingWrite()) {
            Mockito.doAnswer(call -> {
                if (!missed.get() && pass.calls.size() == 258 && StackWalker.getInstance().walk(frames ->
                        frames.anyMatch(frame -> frame.getClassName().equals(ChangelogStagedSchema.class.getName())
                                && frame.getMethodName().equals("scanPlacement")))) {
                    writer.begin(pass.table);
                    Assertions.assertFalse((boolean) call.callRealMethod());
                    missed.set(true);
                    if (release) {
                        writer.close();
                    }
                    if (stepDown) {
                        Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
                    }
                    return false;
                }
                return call.callRealMethod();
            }).when(pass.table).tryReadLock(0, TimeUnit.MILLISECONDS);
            pass.recovery.schedule(pass.env, Runnable::run, pass, 0);
        }
        Assertions.assertTrue(missed.get());
        Assertions.assertEquals(258, pass.calls.size());
        Assertions.assertEquals(258, new HashSet<>(pass.calls).size());
        Assertions.assertEquals(3, pass.journal.size());
        Assertions.assertFalse(pass.table.hasChangelog());
        var last = pass.recovery.lastObservation(pass.job);
        Assertions.assertTrue(last == null || last.activation == null);
        long position = last == null || last.cursor == null ? 41L : last.cursor.getAfter().get(4L);
        Assertions.assertEquals(release && !stepDown ? 169L : 41L, position,
                "private placement must preserve only the verified page under the same leader");
    }

    @Test
    void visiblePagesProgressDuringCommitsAndRetryWithoutSkippingAnyLeg() throws Exception {
        EventPass pass = new EventPass();
        populateTwoPages(pass);
        var manager = pass.env.getGlobalTransactionMgr();
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check))
                .thenReturn(ChangelogWritePlan.CommitStatus.CHANGED);
        pass.change = reply -> {
            if (pass.calls.size() == 2) {
                commitBase(pass.table, 4, 172);
                pass.table.getPartition(4).setVisibleVersionAndTime(172, 123461);
            }
        };
        pass.run(128, ChangelogWritePlan.CommitStatus.CHANGED);
        Assertions.assertEquals(258, pass.calls.size());
        Assertions.assertEquals(627, pass.calls.get(257).getEventTso());
        Assertions.assertEquals(Map.of(4L, 41L, 5L, 50L), pass.starts.get(0));
        // A pending transaction after the range must not starve this page.
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check))
                .thenReturn(ChangelogWritePlan.CommitStatus.PENDING_WRITES);
        Mockito.when(pass.check.getPendingWrites()).thenReturn(Map.of(1172L,
                ChangelogWritePlan.Status.BE_UNVERIFIED));
        pass.change = reply -> {
            if (pass.calls.size() == 4) {
                reply.unsetEventRows();
            }
        };
        pass.run(0, ChangelogWritePlan.CommitStatus.PENDING_WRITES);
        Assertions.assertEquals(4, pass.calls.size());
        var failed = List.copyOf(pass.calls);
        pass.change = reply -> {};
        pass.run(2, ChangelogWritePlan.CommitStatus.PENDING_WRITES);
        Assertions.assertEquals(failed, pass.calls);
        Assertions.assertEquals(Map.of(4L, 169L, 5L, 51L), pass.starts.get(1));
        Assertions.assertEquals(pass.starts.get(1), pass.starts.get(2));
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check))
                .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        Mockito.when(pass.check.getPendingWrites()).thenReturn(Map.of());
        pass.run(0);
        Assertions.assertTrue(pass.calls.isEmpty());
        pass.manifests.put(1172L, pass.published(1172L, Map.of(4L, 172L), 630));
        pass.run(1);
        Assertions.assertEquals(2, pass.calls.size());
        Assertions.assertEquals(630, pass.calls.get(0).getEventTso());
        Assertions.assertEquals(41, pass.calls.get(0).getPrefixVersion());
        // A commit during revalidation cannot move the sampled window or block the writer.
        pass.change = reply -> {
            if (pass.calls.size() == 259) {
                Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                try {
                    commitBase(pass.table, 4, 173);
                    pass.table.getPartition(4).setVisibleVersionAndTime(173, 123462);
                } finally {
                    pass.table.writeUnlock();
                }
            }
        };
        pass.run(0);
        Assertions.assertEquals(264, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.change = reply -> {};
        pass.manifests.put(1173L, pass.published(1173, Map.of(4L, 173L), 631));
        pass.run(1);
        Assertions.assertEquals(631, pass.calls.get(0).getEventTso());
        pass.run(0);
        Assertions.assertEquals(Map.of(4L, 631L, 5L, 500L),
                pass.recovery.lastObservation(pass.job).activation.getLastCommits());
    }

    @Test
    void visiblePrefixStopsBeforeAnUnknownHeadAndKeepsTheOriginalUpperBound() throws Exception {
        EventPass pass = new EventPass();
        commitBase(pass.table, 5, 52);
        // 73 is visible on both partitions. The unpublished 52 might precede
        // transaction 12, so even its visible version 43 cannot be consumed yet.
        pass.run(1);
        var partial = pass.recovery.lastObservation(pass.job);
        Assertions.assertNull(partial.activation);
        Assertions.assertEquals(Map.of(4L, 42L, 5L, 51L), partial.cursor.getAfter());
        Assertions.assertEquals(Map.of(4L, 43L, 5L, 52L), partial.cursor.getUpper());
        Assertions.assertFalse(partial.cursor.isComplete());
        Assertions.assertEquals(4, pass.calls.size());
        Assertions.assertTrue(pass.calls.stream().allMatch(request -> request.getEventTso() == 500));
        int pages = pass.starts.size();
        pass.run(0);
        Assertions.assertEquals(pages, pass.starts.size());
        Assertions.assertTrue(pass.calls.isEmpty());
        // A new commit above the frozen range cannot delay the last two transactions.
        commitBase(pass.table, 4, 44);
        pass.table.getPartition(5).setVisibleVersionAndTime(52, 123470);
        pass.manifests = new HashMap<>(pass.check.getPublished());
        pass.manifests.put(74L, pass.published(74, Map.of(5L, 52L), 502));
        pass.run(2);
        Assertions.assertEquals(4, pass.calls.size());
        Assertions.assertTrue(pass.recovery.lastObservation(pass.job).cursor.isComplete());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.run(0);
        Assertions.assertTrue(pass.calls.isEmpty());
    }

    @Test
    void newlyPublishedHeadResumesTheSavedPageDuringTheSameVisit() throws Exception {
        resumePublishedHead(false, false);
    }

    @Test
    void newlyPublishedHeadCannotSkipALostReplyOrRetryWithinTheVisit() throws Exception {
        resumePublishedHead(true, false);
    }

    @Test
    void newlyPublishedHeadRespectsTheVisitBudget() throws Exception {
        resumePublishedHead(false, true);
    }

    private void resumePublishedHead(boolean lose, boolean exhausted) throws Exception {
        EventPass pass = new EventPass();
        commitBase(pass.table, 5, 52);
        var next = pass.published(74, Map.of(5L, 52L), 502);
        var manager = pass.env.getGlobalTransactionMgr();
        var fresh = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        pass.manifests = new HashMap<>(pass.check.getPublished());
        Mockito.when(pass.check.getPendingWrites()).thenReturn(Map.of(74L, ChangelogWritePlan.Status.BE_UNVERIFIED));
        var probe = next.getProbe();
        Mockito.when(pass.check.getProbes()).thenReturn(Map.of(74L, probe));
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check))
                .thenAnswer(call -> pass.manifests.containsKey(74L)
                        ? ChangelogWritePlan.CommitStatus.CHANGED : ChangelogWritePlan.CommitStatus.PENDING_WRITES);
        Mockito.when(manager.inspectChangelogCommits(pass.job))
                .thenAnswer(call -> pass.manifests.containsKey(74L) ? fresh : pass.check);
        Mockito.when(fresh.getPublished()).thenReturn(pass.manifests);
        Mockito.when(manager.recheckChangelogCommits(pass.table, fresh))
                .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        pass.run(1, ChangelogWritePlan.CommitStatus.PENDING_WRITES);
        var saved = pass.recovery.lastObservation(pass.job).cursor;
        Assertions.assertFalse(saved.isComplete());
        pass.calls.clear();
        pass.prefixes = 0;
        pass.starts.clear();
        pass.loseReplyAt = lose ? 4 : 0;
        pass.firstRead = reply -> {
            if (!pass.manifests.containsKey(74L)) {
                Assertions.assertEquals(74, reply.getObserved().getPlan().getWriteTxnId());
                Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                try {
                    pass.table.getPartition(5).setVisibleVersionAndTime(52, 123470);
                    pass.manifests.put(74L, next);
                } finally {
                    pass.table.writeUnlock();
                }
            }
        };
        pass.recovery.schedule(pass.env, Runnable::run, pass, exhausted ? 0 : Long.MAX_VALUE);
        var resumed = pass.recovery.lastObservation(pass.job);
        Assertions.assertTrue(pass.manifests.containsKey(74L));
        Assertions.assertNull(resumed.prepareActivation());
        Assertions.assertFalse(pass.table.hasChangelog());
        Assertions.assertEquals(3, pass.journal.size());
        Assertions.assertEquals(exhausted ? 0 : 4, pass.calls.size());
        if (!exhausted) {
            Assertions.assertEquals(List.of(saved.getAfter()), pass.starts);
            Assertions.assertEquals(List.of(501L, 501L, 502L, 502L),
                    pass.calls.stream().map(TChangelogDeriveRequest::getEventTso).toList());
        }
        if (lose || exhausted) {
            Assertions.assertSame(saved, resumed.cursor);
            pass.loseReplyAt = 0;
            pass.run(2);
            Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        }
        Assertions.assertTrue(pass.recovery.lastObservation(pass.job).cursor.isComplete());
        pass.run(0);
        Assertions.assertEquals(8, pass.calls.size());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void pendingWriterProbesDoNotReplayHistoryBehindAnUnpublishedHead() throws Exception {
        EventPass pass = new EventPass();
        commitBase(pass.table, 5, 52);
        var next = pass.published(74, Map.of(5L, 52L), 502);
        var probe = next.getProbe();
        var manager = pass.env.getGlobalTransactionMgr();
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check))
                .thenReturn(ChangelogWritePlan.CommitStatus.PENDING_WRITES);
        Mockito.when(pass.check.getPendingWrites()).thenReturn(Map.of(74L, ChangelogWritePlan.Status.BE_UNVERIFIED));
        Mockito.when(pass.check.getProbes()).thenReturn(Map.of(74L, probe));
        pass.run(1, ChangelogWritePlan.CommitStatus.PENDING_WRITES);
        var cursor = pass.recovery.lastObservation(pass.job).cursor;
        int pages = pass.starts.size();
        List<Long> reads = new ArrayList<>();
        pass.firstRead = reply -> reads.add(reply.getObserved().getPlan().getWriteTxnId());
        for (int visit = 0; visit < 3; visit++) {
            reads.clear();
            pass.run(0, ChangelogWritePlan.CommitStatus.PENDING_WRITES);
            var stalled = pass.recovery.lastObservation(pass.job);
            Assertions.assertSame(cursor, stalled.cursor);
            Assertions.assertNull(stalled.activation);
            Assertions.assertEquals(List.of(74L, 74L), reads);
            Assertions.assertEquals(2, stalled.observedSources);
            Assertions.assertEquals(0, stalled.publishedSources);
            Assertions.assertEquals(List.of(2, 0, 0), List.of(pass.reads, pass.prefixes, pass.calls.size()));
            Assertions.assertEquals(pages, pass.starts.size());
            Assertions.assertTrue(stalled.confirmedVersions.isEmpty());
        }
        pass.firstRead = reply -> {};
        Mockito.when(pass.check.getPendingWrites()).thenReturn(Map.of());
        Mockito.when(pass.check.getProbes()).thenReturn(Map.of());
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check))
                .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        pass.table.getPartition(5).setVisibleVersionAndTime(52, 123470);
        pass.manifests = new HashMap<>(pass.check.getPublished());
        pass.manifests.put(74L, next);
        pass.rejectPrefix = true;
        pass.run(0);
        Assertions.assertEquals(2, pass.prefixes);
        Assertions.assertTrue(pass.calls.isEmpty());
        Assertions.assertSame(cursor, pass.recovery.lastObservation(pass.job).cursor);
        pass.rejectPrefix = false;
        pass.run(2);
        Assertions.assertEquals(List.of(501L, 501L, 502L, 502L),
                pass.calls.stream().map(TChangelogDeriveRequest::getEventTso).collect(Collectors.toList()));
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void unpublishedHeadDefersReplicaReadsUntilAWholePageCanAdvance() throws Exception {
        EventPass pass = new EventPass();
        commitBase(pass.table, 5, 52);
        pass.run(1);
        var cursor = pass.recovery.lastObservation(pass.job).cursor;
        int pages = pass.starts.size();
        for (int visit = 0; visit < 3; visit++) {
            pass.run(0);
            var stalled = pass.recovery.lastObservation(pass.job);
            Assertions.assertSame(cursor, stalled.cursor);
            Assertions.assertNull(stalled.activation);
            Assertions.assertEquals(pages, pass.starts.size());
            Assertions.assertEquals(List.of(0, 0, 0), List.of(pass.reads, pass.prefixes, pass.calls.size()));
            Assertions.assertTrue(stalled.confirmedVersions.isEmpty());
            Assertions.assertEquals(0, stalled.publishedSources);
        }
        // Visibility alone cannot supply the skipped replica evidence.
        pass.table.getPartition(5).setVisibleVersionAndTime(52, 123470);
        pass.manifests = new HashMap<>(pass.check.getPublished());
        pass.manifests.put(74L, pass.published(74, Map.of(5L, 52L), 502));
        pass.rejectPrefix = true;
        pass.run(0);
        Assertions.assertTrue(pass.reads > 0);
        Assertions.assertEquals(2, pass.prefixes);
        Assertions.assertTrue(pass.calls.isEmpty());
        Assertions.assertSame(cursor, pass.recovery.lastObservation(pass.job).cursor);
        pass.rejectPrefix = false;
        pass.run(2);
        Assertions.assertEquals(List.of(501L, 501L, 502L, 502L),
                pass.calls.stream().map(TChangelogDeriveRequest::getEventTso).collect(Collectors.toList()));
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void delayedEarlierCommitStaysAheadOfAnAlreadyVisibleLaterPartition() throws Exception {
        EventPass pass = new EventPass();
        pass.manifests = new HashMap<>(pass.check.getPublished());
        pass.manifests.put(12L, pass.published(12, Map.of(4L, 43L), 502));
        Mockito.when(pass.check.getPublished()).thenReturn(Map.of());
        commitBase(pass.table, 5, 52);
        pass.run(1);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.manifests.put(74L, pass.published(74, Map.of(5L, 52L), 501));
        pass.table.getPartition(5).setVisibleVersionAndTime(52, 123470);
        pass.run(2);
        Assertions.assertEquals(List.of(501L, 501L, 502L, 502L),
                pass.calls.stream().map(TChangelogDeriveRequest::getEventTso).toList());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.run(0);
        var verified = pass.recovery.lastObservation(pass.job);
        Assertions.assertNotNull(verified.activation);
        Assertions.assertEquals(Map.of(4L, 502L, 5L, 501L), verified.activation.getLastCommits());
    }

    @Test
    void publicationDuringContinuationKeepsOnlyTheEarlierVisibleVersion() throws Exception {
        publishDuringContinuation(1, false);
    }

    @Test
    void publicationDuringContinuationOnLastReplicaKeepsTheVisibleVersion() throws Exception {
        publishDuringContinuation(2, false);
    }

    @Test
    void publicationDuringContinuationCannotSkipALostEarlierReceipt() throws Exception {
        publishDuringContinuation(2, true);
    }

    private void publishDuringContinuation(int publishAt, boolean lose) throws Exception {
        EventPass pass = new EventPass();
        commitBase(pass.table, 4, 45);
        pass.run(2);
        var saved = pass.recovery.lastObservation(pass.job).cursor;
        Assertions.assertEquals(Map.of(4L, 43L, 5L, 51L), saved.getAfter());
        Assertions.assertFalse(saved.isComplete());
        pass.manifests = new HashMap<>(pass.check.getPublished());
        pass.manifests.put(1172L, pass.published(1172, Map.of(4L, 44L), 502));
        pass.table.getPartition(4).setVisibleVersionAndTime(44, 123470);
        var next = pass.published(1173L, Map.of(4L, 45L), 503);
        var probe = next.getProbe();
        var manager = pass.env.getGlobalTransactionMgr();
        var fresh = Mockito.mock(ChangelogWritePlan.CommitCheck.class);
        Mockito.when(pass.check.getPublished()).thenReturn(Map.copyOf(pass.manifests));
        Mockito.when(pass.check.getPendingWrites())
                .thenReturn(Map.of(1173L, ChangelogWritePlan.Status.BE_UNVERIFIED));
        Mockito.when(pass.check.getProbes()).thenReturn(Map.of(1173L, probe));
        Mockito.when(manager.recheckChangelogCommits(pass.table, pass.check))
                .thenAnswer(call -> pass.manifests.containsKey(1173L)
                        ? ChangelogWritePlan.CommitStatus.CHANGED : ChangelogWritePlan.CommitStatus.PENDING_WRITES);
        Mockito.when(manager.inspectChangelogCommits(pass.job))
                .thenAnswer(call -> pass.manifests.containsKey(1173L) ? fresh : pass.check);
        Mockito.when(fresh.getPublished()).thenReturn(pass.manifests);
        Mockito.when(manager.recheckChangelogCommits(pass.table, fresh))
                .thenReturn(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED);
        var observations = new ArrayList<Long>();
        pass.firstRead = reply -> {
            if (reply.getObserved().getPlan().getWriteTxnId() == 1173L) {
                observations.add(reply.getObserved().getBaseReplicaId());
                if (observations.size() == publishAt) {
                    Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                    try {
                        pass.table.getPartition(4).setVisibleVersionAndTime(45, 123471);
                        pass.manifests.put(1173L, next);
                    } finally {
                        pass.table.writeUnlock();
                    }
                }
            }
        };
        pass.calls.clear();
        pass.loseReplyAt = lose ? 2 : 0;
        pass.recovery.schedule(pass.env, Runnable::run, pass, 0);
        Assertions.assertTrue(pass.manifests.containsKey(1173L));
        var page = pass.recovery.lastObservation(pass.job);
        Assertions.assertNull(page.prepareActivation());
        Assertions.assertFalse(pass.table.hasChangelog());
        Assertions.assertEquals(List.of(502L, 502L),
                pass.calls.stream().map(TChangelogDeriveRequest::getEventTso).toList(),
                "continuation discarded visible transaction");
        Assertions.assertEquals(lose ? saved.getAfter() : Map.of(4L, 44L, 5L, 51L), page.cursor.getAfter());
        Assertions.assertEquals(saved.getUpper(), page.cursor.getUpper());
        pass.firstRead = reply -> {};
        pass.loseReplyAt = 0;
        pass.run(lose ? 2 : 1);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.run(0);
        Assertions.assertEquals(10, pass.calls.size());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void visibleContinuationKeepsBothRepliesAcrossBriefPlacementContention() throws Exception {
        verifyVisibleContinuationPlacement(true, false);
    }

    @Test
    void visibleContinuationCannotOutliveAWriterAtPlacement() throws Exception {
        verifyVisibleContinuationPlacement(false, false);
    }

    @Test
    void visibleContinuationCannotKeepPlacementAcrossTerms() throws Exception {
        verifyVisibleContinuationPlacement(true, true);
    }

    private void verifyVisibleContinuationPlacement(boolean release, boolean stepDown) throws Exception {
        EventPass pass = new EventPass(List.of(), false, false, Mockito.spy(existingTable()));
        commitBase(pass.table, 4, 45);
        pass.run(2);
        var prior = pass.recovery.lastObservation(pass.job).cursor;
        Assertions.assertEquals(Map.of(4L, 43L, 5L, 51L), prior.getAfter());
        pass.manifests = new HashMap<>(pass.check.getPublished());
        pass.manifests.put(1172L, pass.published(1172, Map.of(4L, 44L), 502));
        Mockito.when(pass.check.getPublished()).thenReturn(Map.copyOf(pass.manifests));
        pass.table.getPartition(4).setVisibleVersionAndTime(44, 123470);
        pass.calls.clear();
        pass.reads = 0;
        long epoch = pass.env.getEpoch();
        var missed = new AtomicBoolean();
        try (PendingWrite writer = new PendingWrite()) {
            Mockito.doAnswer(call -> {
                if (!missed.get() && pass.calls.size() == 2 && StackWalker.getInstance().walk(frames ->
                        frames.anyMatch(frame -> frame.getClassName().equals(ChangelogStagedSchema.class.getName())
                                && frame.getMethodName().equals("scanPlacement")))) {
                    writer.begin(pass.table);
                    Assertions.assertFalse((boolean) call.callRealMethod());
                    missed.set(true);
                    if (release) {
                        writer.close();
                    }
                    if (stepDown) {
                        Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
                    }
                    return false;
                }
                return call.callRealMethod();
            }).when(pass.table).tryReadLock(0, TimeUnit.MILLISECONDS);
            pass.recovery.schedule(pass.env, Runnable::run, pass, 0);
        }
        Assertions.assertTrue(missed.get());
        Assertions.assertEquals(2, pass.reads);
        Assertions.assertEquals(List.of(502L, 502L),
                pass.calls.stream().map(TChangelogDeriveRequest::getEventTso).toList());
        Assertions.assertEquals(2, new HashSet<>(pass.calls).size());
        Assertions.assertEquals(3, pass.journal.size());
        Assertions.assertFalse(pass.table.hasChangelog());
        var last = pass.recovery.lastObservation(pass.job);
        Assertions.assertTrue(last == null || last.activation == null);
        if (!release || stepDown) {
            Assertions.assertTrue(last == null || last.cursor == null || last.cursor.getAfter().get(4L) <= 43L);
            return;
        }
        Assertions.assertNotNull(last);
        Assertions.assertEquals(Map.of(4L, 44L, 5L, 51L), last.cursor.getAfter(),
                "brief placement contention discarded the checked visible transaction");
        Assertions.assertEquals(prior.getUpper(), last.cursor.getUpper());
        pass.manifests.put(1173L, pass.published(1173, Map.of(4L, 45L), 503));
        Mockito.when(pass.check.getPublished()).thenReturn(Map.copyOf(pass.manifests));
        pass.table.getPartition(4).setVisibleVersionAndTime(45, 123471);
        pass.run(1);
        Assertions.assertEquals(List.of(503L, 503L),
                pass.calls.stream().map(TChangelogDeriveRequest::getEventTso).toList());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.run(0);
        Assertions.assertEquals(20, pass.reads);
        Assertions.assertEquals(10, pass.calls.size());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void shortenedHeadRetryKeepsSixCompleteTransactionsBeforeTheSameLostReply() throws Exception {
        EventPass pass = stalledVisibleHead();
        pass.run(6);
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(16, pass.calls.size());
        Assertions.assertEquals(Map.of(4L, 47L, 5L, 51L), saved.cursor.getAfter());
        Assertions.assertEquals(Map.of(4L, 65L, 5L, 51L), saved.cursor.getUpper());
        Assertions.assertNull(saved.activation);
        Assertions.assertNull(saved.prepareActivation());
        pass.loseReplyAt = 0;
        pass.run(17);
        Assertions.assertEquals(506L, pass.calls.get(0).getEventTso());
        Assertions.assertEquals(34, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.manifests.put(1065L, pass.published(1065, Map.of(4L, 65L), 523));
        pass.table.getPartition(4).setVisibleVersionAndTime(65, 123480);
        pass.run(1);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.loseReplyAt = 4;
        pass.run(0);
        Assertions.assertEquals(4, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.loseReplyAt = 0;
        pass.run(0);
        Assertions.assertEquals(100, pass.reads);
        Assertions.assertEquals(50, pass.calls.size());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void shortenedHeadRetryKeepsTheOriginalUpperAfterAnotherCommit() throws Exception {
        EventPass pass = stalledVisibleHead();
        commitBase(pass.table, 4, 66);
        pass.loseReplyAt = 6;
        pass.run(1);
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(6, pass.calls.size());
        Assertions.assertEquals(Map.of(4L, 42L, 5L, 51L), saved.cursor.getAfter());
        Assertions.assertEquals(Map.of(4L, 65L, 5L, 51L), saved.cursor.getUpper());
        Assertions.assertNull(saved.activation);
    }

    @Test
    void shortenedHeadRetryCannotSplitItsFirstTransaction() throws Exception {
        EventPass pass = stalledVisibleHead();
        pass.loseReplyAt = 4;
        pass.run(0);
        Assertions.assertEquals(4, pass.calls.size());
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(pass.job.getFrozenCut().getCommitted(), saved.cursor.getAfter());
        Assertions.assertNull(saved.activation);
    }

    @Test
    void shortenedHeadRetryRechecksEachSourceAtTheSameVisibilityLimit() throws Exception {
        EventPass pass = stalledVisibleHead();
        pass.change = reply -> {
            if (pass.calls.size() == 15) {
                pass.manifests.remove(73L);
            }
        };
        pass.run(0);
        Assertions.assertEquals(16, pass.calls.size());
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(pass.job.getFrozenCut().getCommitted(), saved.cursor.getAfter());
        Assertions.assertNull(saved.activation);
    }

    private EventPass stalledVisibleHead() throws Exception {
        EventPass pass = new EventPass();
        pass.manifests = new HashMap<>(pass.check.getPublished());
        appendVisibleBurst(pass, 44, 64);
        commitBase(pass.table, 4, 65);
        // Both partitions of the first transaction and five more transactions
        // are complete when the last replica of the seventh loses its reply.
        pass.loseReplyAt = 16;
        pass.run(0);
        Assertions.assertEquals(16, pass.calls.size());
        var first = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(pass.job.getFrozenCut().getCommitted(), first.cursor.getAfter());
        Assertions.assertNull(first.activation);
        return pass;
    }

    @Test
    void shortenedContinuationRetryKeepsFifteenTransactionsBeforeTheLostReplica() throws Exception {
        EventPass pass = stalledVisibleContinuation();
        pass.run(15);
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(32, pass.calls.size());
        Assertions.assertEquals(Map.of(4L, 58L, 5L, 51L), saved.cursor.getAfter());
        Assertions.assertEquals(Map.of(4L, 65L, 5L, 51L), saved.cursor.getUpper());
        Assertions.assertNull(saved.prepareActivation());
        Assertions.assertNull(saved.activation);
        pass.loseReplyAt = 0;
        pass.run(6);
        Assertions.assertEquals(517L, pass.calls.get(0).getEventTso());
        Assertions.assertEquals(12, pass.calls.size());
        pass.manifests.put(1065L, pass.published(1065, Map.of(4L, 65L), 523));
        pass.table.getPartition(4).setVisibleVersionAndTime(65, 123480);
        pass.run(1);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.loseReplyAt = 36;
        pass.run(0);
        Assertions.assertEquals(36, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.loseReplyAt = 0;
        pass.run(0);
        Assertions.assertEquals(100, pass.reads);
        Assertions.assertEquals(50, pass.calls.size());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void shortenedContinuationRetryDoesNotFollowALaterCommit() throws Exception {
        EventPass pass = stalledVisibleContinuation();
        commitBase(pass.table, 4, 66);
        pass.loseReplyAt = 6;
        pass.run(2);
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(6, pass.calls.size());
        Assertions.assertEquals(Map.of(4L, 45L, 5L, 51L), saved.cursor.getAfter());
        Assertions.assertEquals(Map.of(4L, 65L, 5L, 51L), saved.cursor.getUpper());
        Assertions.assertNull(saved.activation);
    }

    @Test
    void shortenedContinuationRetryCannotKeepASingleReplica() throws Exception {
        EventPass pass = stalledVisibleContinuation();
        pass.loseReplyAt = 2;
        pass.run(0);
        Assertions.assertEquals(2, pass.calls.size());
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(Map.of(4L, 43L, 5L, 51L), saved.cursor.getAfter());
        Assertions.assertNull(saved.activation);
    }

    @Test
    void shortenedContinuationRetryCannotKeepAReplacedSource() throws Exception {
        EventPass pass = stalledVisibleContinuation();
        pass.change = reply -> {
            if (pass.calls.size() == 31) {
                pass.manifests.put(1044L, pass.published(1044, Map.of(4L, 44L), 499));
            }
        };
        pass.run(0);
        Assertions.assertEquals(32, pass.calls.size());
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(Map.of(4L, 43L, 5L, 51L), saved.cursor.getAfter());
        Assertions.assertNull(saved.activation);
    }

    private EventPass stalledVisibleContinuation() throws Exception {
        EventPass pass = shortenedContinuation();
        pass.loseReplyAt = 32;
        pass.run(0);
        Assertions.assertEquals(32, pass.calls.size());
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(Map.of(4L, 43L, 5L, 51L), saved.cursor.getAfter());
        Assertions.assertNull(saved.activation);
        return pass;
    }

    @Test
    void shortenedContinuationKeepsOnlyTheCheckedGroupAfterALostReply() throws Exception {
        EventPass pass = shortenedContinuation();
        pass.loseReplyAt = 34;
        pass.run(16);
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(34, pass.calls.size());
        Assertions.assertEquals(Map.of(4L, 59L, 5L, 51L), saved.cursor.getAfter());
        Assertions.assertEquals(Map.of(4L, 65L, 5L, 51L), saved.cursor.getUpper());
        Assertions.assertNull(saved.prepareActivation());
        Assertions.assertNull(saved.activation);

        pass.loseReplyAt = 0;
        pass.manifests.put(1065L, pass.published(1065, Map.of(4L, 65L), 523));
        pass.table.getPartition(4).setVisibleVersionAndTime(65, 123480);
        pass.run(6);
        Assertions.assertEquals(518L, pass.calls.get(0).getEventTso());
        Assertions.assertEquals(12, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        // A cursor is not evidence. The full verification must still visit the old head
        // and decline activation on a lost reply from the last replica.
        pass.loseReplyAt = 50;
        pass.run(0);
        Assertions.assertEquals(500L, pass.calls.get(0).getEventTso());
        Assertions.assertEquals(50, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.loseReplyAt = 0;
        pass.run(0);
        Assertions.assertEquals(100, pass.reads);
        Assertions.assertEquals(50, pass.calls.size());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void shortenedContinuationNeverSplitsTheNextTwoPartitionTransaction() throws Exception {
        EventPass pass = new EventPass();
        commitBase(pass.table, 4, 65);
        commitBase(pass.table, 5, 73);
        pass.run(1);
        pass.manifests = new HashMap<>(pass.check.getPublished());
        for (long v = 44; v <= 64; v++) {
            pass.manifests.put(v + 1000, pass.published(v + 1000, Map.of(4L, v, 5L, v + 8), v + 458));
        }
        pass.table.getPartition(4).setVisibleVersionAndTime(64, 123470);
        pass.table.getPartition(5).setVisibleVersionAndTime(72, 123471);
        // Version 43 has two legs. The next fifteen transactions have four each.
        pass.loseReplyAt = 66;
        pass.run(16);
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(66, pass.calls.size());
        Assertions.assertEquals(Map.of(4L, 58L, 5L, 66L), saved.cursor.getAfter());
        Assertions.assertEquals(Map.of(4L, 65L, 5L, 73L), saved.cursor.getUpper());
        Assertions.assertNull(saved.prepareActivation());
        pass.loseReplyAt = 0;
        pass.run(6);
        Assertions.assertEquals(24, pass.calls.size());
        Assertions.assertEquals(517L, pass.calls.get(0).getEventTso());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void shortenedContinuationCannotKeepAGroupAfterSourceReplacement() throws Exception {
        EventPass pass = shortenedContinuation();
        pass.loseReplyAt = 34;
        pass.change = reply -> {
            if (pass.calls.size() == 33) {
                pass.manifests.put(1044L, pass.published(1044, Map.of(4L, 44L), 499));
            }
        };
        pass.run(0);
        Assertions.assertEquals(34, pass.calls.size());
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(Map.of(4L, 43L, 5L, 51L), saved.cursor.getAfter());
        Assertions.assertNull(saved.activation);
    }

    @Test
    void shortenedContinuationDiscardsAGroupMissingItsLastReplica() throws Exception {
        EventPass pass = shortenedContinuation();
        pass.loseReplyAt = 32;
        pass.run(0);
        Assertions.assertEquals(32, pass.calls.size());
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(Map.of(4L, 43L, 5L, 51L), saved.cursor.getAfter());
        Assertions.assertNull(saved.activation);
    }

    private EventPass shortenedContinuation() throws Exception {
        EventPass pass = new EventPass();
        commitBase(pass.table, 4, 65);
        pass.run(2);
        pass.manifests = new HashMap<>(pass.check.getPublished());
        for (long v = 44; v <= 64; v++) {
            pass.manifests.put(v + 1000, pass.published(v + 1000, Map.of(4L, v), v + 458));
        }
        pass.table.getPartition(4).setVisibleVersionAndTime(64, 123470);
        return pass;
    }

    @Test
    void privateFirstPageKeepsAWholeGroupBeforeALostReply() throws Exception {
        EventPass pass = pendingAfterVisibleHead(170);
        pass.loseReplyAt = 36;
        pass.run(16);
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(36, pass.calls.size());
        Assertions.assertEquals(Map.of(4L, 57L, 5L, 51L), saved.cursor.getAfter());
        Assertions.assertEquals(Map.of(4L, 172L, 5L, 51L), saved.cursor.getUpper());
        Assertions.assertNull(saved.prepareActivation());
        pass.loseReplyAt = 0;
        pass.run(113);
        Assertions.assertEquals(516L, pass.calls.get(0).getEventTso());
        Assertions.assertEquals(226, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        for (long version = 171; version <= 172; version++) {
            long txn = version + 1000;
            pass.manifests.put(txn, pass.published(txn, Map.of(4L, version), version + 458));
        }
        pass.table.getPartition(4).setVisibleVersionAndTime(172, 123480);
        pass.run(2);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.loseReplyAt = 264;
        pass.run(0);
        Assertions.assertEquals(264, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.loseReplyAt = 0;
        pass.run(0);
        Assertions.assertEquals(528, pass.reads);
        Assertions.assertEquals(264, pass.calls.size());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void privateFirstPageRetainsBothGroupsAtTheOriginalUpperBound() throws Exception {
        EventPass pass = pendingAfterVisibleHead(171);
        pass.loseReplyAt = 68;
        pass.change = reply -> {
            if (pass.calls.size() == 67) {
                commitBase(pass.table, 4, 173);
            }
        };
        pass.run(32);
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(68, pass.calls.size());
        Assertions.assertEquals(Map.of(4L, 73L, 5L, 51L), saved.cursor.getAfter());
        Assertions.assertEquals(Map.of(4L, 172L, 5L, 51L), saved.cursor.getUpper());
        Assertions.assertNull(saved.activation);
    }

    @Test
    void privateFirstPageRejectsAnIncompleteFirstGroup() throws Exception {
        EventPass pass = pendingAfterVisibleHead(170);
        pass.loseReplyAt = 34;
        pass.run(0);
        Assertions.assertEquals(34, pass.calls.size());
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(pass.job.getFrozenCut().getCommitted(), saved.cursor.getAfter());
        Assertions.assertNull(saved.activation);
    }

    @Test
    void privateFirstPageRechecksTheFirstSourceBeforeSavingAGroup() throws Exception {
        EventPass pass = pendingAfterVisibleHead(171);
        pass.loseReplyAt = 36;
        pass.change = reply -> {
            if (pass.calls.size() == 35) {
                pass.manifests.remove(73L);
            }
        };
        pass.run(0);
        Assertions.assertEquals(36, pass.calls.size());
        var saved = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(pass.job.getFrozenCut().getCommitted(), saved.cursor.getAfter());
        Assertions.assertNull(saved.activation);
    }

    @Test
    void pendingTailAfterTwoVisiblePagesDoesNotDuplicateTheRollingScan() throws Exception {
        EventPass pass = pendingAfterVisibleHead(170);
        pass.run(128);
        var firstPage = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(258, pass.calls.size());
        Assertions.assertEquals(169L, firstPage.cursor.getAfter().get(4L));
        Assertions.assertEquals(172L, firstPage.cursor.getUpper().get(4L));
        Assertions.assertNull(firstPage.prepareActivation());
        Assertions.assertEquals(258, pass.reads, "redundant rolling scan before private first page");
        Assertions.assertEquals(0, firstPage.publishedSources);
    }

    @Test
    void pendingTailCannotUseTheRollingSampleToFillAMissingReply() throws Exception {
        EventPass pass = pendingAfterVisibleHead(171);
        pass.loseReplyAt = 2;
        pass.run(0);
        var firstPage = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(2, pass.calls.size());
        Assertions.assertEquals(pass.job.getFrozenCut().getCommitted(), firstPage.cursor.getAfter());
        Assertions.assertNull(firstPage.activation);
        Assertions.assertEquals(0, firstPage.publishedSources, "redundant rolling scan before private first page");
    }

    @Test
    void exactlyOneVisiblePageStillInspectsTheRollingSample() throws Exception {
        EventPass pass = pendingAfterVisibleHead(169);
        pass.run(128);
        var firstPage = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(6, firstPage.publishedSources);
        Assertions.assertEquals(264, pass.reads);
        Assertions.assertNull(firstPage.activation);
    }

    @Test
    void finishingAPrivateVisibleHeadStillRechecksItsEarliestSource() throws Exception {
        EventPass pass = pendingAfterVisibleHead(171);
        pass.run(128);
        pass.run(2);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.manifests.put(1172L, pass.published(1172, Map.of(4L, 172L), 630));
        pass.table.getPartition(4).setVisibleVersionAndTime(172, 123480);
        pass.run(1);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.firstRead = reply -> {
            if (reply.getObserved().getPlan().getWriteTxnId() == 73) {
                reply.getObserved().getPlan().setJobId(-1);
            }
        };
        pass.run(0);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.firstRead = reply -> {};
        pass.run(0);
        Assertions.assertEquals(528, pass.reads);
        Assertions.assertEquals(264, pass.calls.size());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    private EventPass pendingAfterVisibleHead(long visible) throws Exception {
        EventPass pass = new EventPass();
        pass.manifests = new HashMap<>(pass.check.getPublished());
        for (long version = 44; version <= visible; version++) {
            long txn = version + 1000;
            pass.manifests.put(txn, pass.published(txn, Map.of(4L, version), version + 458));
        }
        commitBase(pass.table, 4, 172);
        pass.table.getPartition(4).setVisibleVersionAndTime(visible, 123470);
        return pass;
    }

    @Test
    void visibilityLimitedContinuationReadsOnlyTheNewVisibleTransaction() throws Exception {
        verifyVisibilityLimitedContinuation(false, false);
    }

    @Test
    void visibilityLimitedContinuationCannotAdvanceOnALostReply() throws Exception {
        verifyVisibilityLimitedContinuation(true, false);
    }

    @Test
    void visibilityLimitedContinuationCannotHideACorruptEarlierSource() throws Exception {
        verifyVisibilityLimitedContinuation(false, true);
    }

    private void verifyVisibilityLimitedContinuation(boolean lose, boolean corrupt) throws Exception {
        EventPass pass = new EventPass();
        commitBase(pass.table, 4, 45);
        pass.run(2);
        var prior = pass.recovery.lastObservation(pass.job).cursor;
        Assertions.assertEquals(Map.of(4L, 43L, 5L, 51L), prior.getAfter());
        pass.manifests = new HashMap<>(pass.check.getPublished());
        pass.manifests.put(1172L, pass.published(1172, Map.of(4L, 44L), 502));
        Mockito.when(pass.check.getPublished()).thenReturn(Map.copyOf(pass.manifests));
        pass.table.getPartition(4).setVisibleVersionAndTime(44, 123470);
        pass.loseReplyAt = lose ? 2 : 0;
        pass.run(lose ? 0 : 1);
        var page = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(2, pass.reads, "visibility-limited continuation rescanned rolling history");
        Assertions.assertEquals(0, page.publishedSources);
        Assertions.assertEquals(List.of(502L, 502L),
                pass.calls.stream().map(TChangelogDeriveRequest::getEventTso).toList());
        Assertions.assertEquals(lose ? prior.getAfter() : Map.of(4L, 44L, 5L, 51L), page.cursor.getAfter());
        Assertions.assertEquals(prior.getUpper(), page.cursor.getUpper());
        Assertions.assertNull(page.prepareActivation());

        pass.loseReplyAt = 0;
        pass.manifests.put(1173L, pass.published(1173, Map.of(4L, 45L), 503));
        Mockito.when(pass.check.getPublished()).thenReturn(Map.copyOf(pass.manifests));
        pass.table.getPartition(4).setVisibleVersionAndTime(45, 123471);
        pass.run(lose ? 2 : 1);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        if (corrupt) {
            pass.firstRead = reply -> {
                if (reply.getObserved().getPlan().getWriteTxnId() == 12) {
                    reply.getObserved().getPlan().setJobId(-1);
                }
            };
            pass.run(0);
            Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
            pass.firstRead = reply -> {};
        }
        pass.run(0);
        Assertions.assertEquals(20, pass.reads);
        Assertions.assertEquals(10, pass.calls.size());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void retryOfPrivatePrefixInspectsOnlyTheOutstandingTransaction() throws Exception {
        EventPass pass = missingContinuationPrefix();
        pass.rejectPrefix = false;
        pass.run(1);
        Assertions.assertEquals(2, pass.prefixes);
        Assertions.assertEquals(2, pass.reads, "unexpected rolling scan after a missed prefix");
        Assertions.assertEquals(2, pass.calls.size());
        Assertions.assertEquals(502L, pass.calls.get(0).getEventTso());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).prepareActivation());
        // The private retry did not observe the earlier sources. The full pass must.
        pass.firstRead = reply -> {
            if (reply.getObserved().getPlan().getWriteTxnId() == 73) {
                reply.getObserved().getPlan().setJobId(-1);
            }
        };
        pass.run(0);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.firstRead = reply -> {};
        pass.run(0);
        Assertions.assertEquals(16, pass.reads);
        Assertions.assertEquals(8, pass.calls.size());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void repeatedPrefixLossDoesNotRescanHistoryOrAdvanceTheCursor() throws Exception {
        EventPass pass = missingContinuationPrefix();
        var saved = pass.recovery.lastObservation(pass.job);
        pass.run(0);
        var missed = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(2, pass.prefixes);
        Assertions.assertEquals(0, pass.reads, "unexpected rolling scan after a missed prefix");
        Assertions.assertEquals(1, missed.acknowledged);
        Assertions.assertSame(saved.cursor, missed.cursor);
        Assertions.assertTrue(pass.calls.isEmpty());
        Assertions.assertNull(missed.prepareActivation());
        pass.rejectPrefix = false;
        pass.loseReplyAt = 2;
        pass.run(0);
        Assertions.assertEquals(2, pass.prefixes);
        Assertions.assertEquals(2, pass.calls.size());
        Assertions.assertEquals(2, pass.reads);
        Assertions.assertSame(saved.cursor, pass.recovery.lastObservation(pass.job).cursor);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
    }

    private EventPass missingContinuationPrefix() throws Exception {
        EventPass pass = new EventPass();
        commitBase(pass.table, 4, 44);
        pass.run(2);
        var saved = pass.recovery.lastObservation(pass.job);
        pass.manifests = new HashMap<>(pass.check.getPublished());
        pass.manifests.put(1172L, pass.published(1172, Map.of(4L, 44L), 502));
        Mockito.when(pass.check.getPublished()).thenReturn(Map.copyOf(pass.manifests));
        pass.table.getPartition(4).setVisibleVersionAndTime(44, 123470);
        pass.rejectPrefix = true;
        pass.run(0);
        var missed = pass.recovery.lastObservation(pass.job);
        Assertions.assertSame(saved.cursor, missed.cursor);
        Assertions.assertEquals(2, missed.requested);
        Assertions.assertEquals(1, missed.acknowledged);
        Assertions.assertTrue(pass.calls.isEmpty());
        Assertions.assertNull(missed.activation);
        return pass;
    }

    @Test
    void initialPrefixLossStillInspectsTheRollingSample() throws Exception {
        EventPass pass = new EventPass();
        pass.rejectPrefix = true;
        for (int visit = 0; visit < 2; visit++) {
            pass.run(0);
            var missed = pass.recovery.lastObservation(pass.job);
            Assertions.assertEquals(6, missed.publishedSources);
            Assertions.assertEquals(6, pass.reads);
            Assertions.assertEquals(1, missed.acknowledged);
            Assertions.assertEquals(pass.job.getFrozenCut().getCommitted(), missed.cursor.getAfter());
            Assertions.assertTrue(pass.calls.isEmpty());
            Assertions.assertNull(missed.activation);
        }
    }

    @Test
    void shortContinuationInspectsOnlyTheNewTransactionUntilFinalVerification() throws Exception {
        verifyShortContinuation(false);
    }

    @Test
    void lostShortContinuationDoesNotAdvanceOrReuseTheRollingSample() throws Exception {
        verifyShortContinuation(true);
    }

    private void verifyShortContinuation(boolean lose) throws Exception {
        EventPass pass = new EventPass();
        commitBase(pass.table, 4, 44);
        pass.run(2);
        var prior = pass.recovery.lastObservation(pass.job).cursor.getAfter();
        Assertions.assertEquals(Map.of(4L, 43L, 5L, 51L), prior);
        pass.manifests = new HashMap<>(pass.check.getPublished());
        pass.manifests.put(1172L, pass.published(1172, Map.of(4L, 44L), 502));
        Mockito.when(pass.check.getPublished()).thenReturn(Map.copyOf(pass.manifests));
        pass.table.getPartition(4).setVisibleVersionAndTime(44, 123470);
        if (lose) {
            pass.loseReplyAt = 2;
            pass.run(0);
            Assertions.assertEquals(2, pass.calls.size());
            Assertions.assertEquals(prior, pass.recovery.lastObservation(pass.job).cursor.getAfter());
            Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
            pass.loseReplyAt = 0;
        }
        pass.run(1);
        Assertions.assertEquals(2, pass.reads);
        Assertions.assertEquals(2, pass.calls.size());
        Assertions.assertEquals(0, pass.recovery.lastObservation(pass.job).publishedSources);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.run(0);
        Assertions.assertEquals(16, pass.reads);
        Assertions.assertEquals(8, pass.calls.size());
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void frozenPrefixDoesNotInflateTheFirstPageReceiptCount() throws Exception {
        EventPass pass = new EventPass();
        addRollingReport(pass, Map.of(4L, 41L), 499);
        pass.run(2);
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(12, pass.reads);
        Assertions.assertEquals(6, result.publishedSources);
        Assertions.assertEquals(6, pass.calls.size());
        Assertions.assertNotNull(result.activation);
    }

    @Test
    void frozenPrefixCannotReplaceMissingEventReads() throws Exception {
        EventPass pass = new EventPass();
        addRollingReport(pass, Map.of(4L, 41L), -1);
        pass.firstRead = reply -> {
            if (reply.getObserved().getPlan().getWriteTxnId() == 12) {
                reply.getObserved().getPlan().setJobId(-1);
            }
        };
        pass.run(2);
        var result = pass.recovery.lastObservation(pass.job);
        Assertions.assertEquals(4, result.publishedSources);
        Assertions.assertNull(result.activation);
        pass.firstRead = reply -> {};
        pass.run(0);
        Assertions.assertEquals(12, pass.reads);
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void rollingReportAcrossTheCutStillVetoesTheFirstPage() throws Exception {
        EventPass pass = new EventPass();
        addRollingReport(pass, Map.of(4L, 41L, 5L, 51L), 499);
        pass.run(2);
        Assertions.assertFalse(pass.recovery.lastObservation(pass.job).cut.completeOrder);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void oldVersionWithANewEventTimeStillVetoesTheFirstPage() throws Exception {
        EventPass pass = new EventPass();
        addRollingReport(pass, Map.of(4L, 41L), 502);
        pass.run(2);
        Assertions.assertFalse(pass.recovery.lastObservation(pass.job).cut.completeOrder);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
    }

    private void addRollingReport(EventPass pass, Map<Long, Long> versions, long tso) {
        pass.manifests = pass.check.getPublished();
        var sample = new HashMap<>(pass.manifests);
        sample.put(70L, pass.published(70, versions, tso));
        Mockito.when(pass.check.getPublished()).thenReturn(Map.copyOf(sample));
    }

    @Test
    void lostReplyOnVisiblePrefixCannotAdvanceOrSkipItsFirstTransaction() throws Exception {
        EventPass pass = new EventPass();
        commitBase(pass.table, 4, 44);
        pass.loseReplyAt = 6;
        pass.run(0);
        var first = List.copyOf(pass.calls);
        Assertions.assertEquals(6, first.size());
        Assertions.assertEquals(pass.job.getFrozenCut().getCommitted(),
                pass.recovery.lastObservation(pass.job).cursor.getAfter());
        pass.loseReplyAt = 0;
        pass.run(2);
        Assertions.assertEquals(first, pass.calls);
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.run(0);
        Assertions.assertTrue(pass.calls.isEmpty());
        pass.manifests = new HashMap<>(pass.check.getPublished());
        pass.manifests.put(1172L, pass.published(1172, Map.of(4L, 44L), 502));
        pass.table.getPartition(4).setVisibleVersionAndTime(44, 123470);
        pass.run(1);
        Assertions.assertEquals(2, pass.calls.size());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);
        pass.run(0);
        Assertions.assertNotNull(pass.recovery.lastObservation(pass.job).activation);
    }

    @Test
    void replayDerivesTheSamePrivateSuffixWithoutSamplingAgain() throws Exception {
        EventPass first = new EventPass();
        first.run(2);
        EventPass replay = new EventPass(first.journal);
        Assertions.assertNotSame(first.job, replay.job);
        Assertions.assertEquals("", replay.recovery.lastPass(first.job));
        replay.run(2);
        Assertions.assertEquals(2, replay.prefixes);
        Assertions.assertEquals(6, replay.calls.size());
        Assertions.assertEquals(first.calls, replay.calls);
        Assertions.assertEquals("", replay.recovery.lastPass(first.job));
        Assertions.assertFalse(replay.table.hasChangelog());
    }

    @Test
    void derivesInCommitOrderOnlyAfterAllPrefixReceiptsAndFreshSourceReads() throws Exception {
        EventPass pass = new EventPass();
        pass.rejectPrefix = true;
        pass.run(0);
        Assertions.assertTrue(pass.calls.isEmpty());
        pass.rejectPrefix = false;
        pass.run(2);
        Assertions.assertEquals(12, pass.reads);
        Assertions.assertEquals(6, pass.calls.size());
        Set<Long> firstReplicas = new HashSet<>();
        Set<Long> secondReplicas = new HashSet<>();
        for (int i = 0; i < pass.calls.size(); ++i) {
            var request = pass.calls.get(i);
            var read = request.getSource().getObserved();
            Assertions.assertEquals(i < 4 ? 73 : 12, read.getPlan().getWriteTxnId());
            Assertions.assertEquals(i < 4 ? 500 : 501, request.getEventTso());
            Assertions.assertEquals(500, request.getLowerBound());
            Assertions.assertEquals(read.getPartitionId() == 4 ? 41 : 50, request.getPrefixVersion());
            Assertions.assertEquals(read.getPartitionId() == 5 ? 51 : (i < 4 ? 42 : 43), read.getVisibleVersion());
            Assertions.assertEquals("source-" + read.getPlan().getWriteTxnId() + "-" + read.getBaseReplicaId(),
                    request.getSource().getRowsetId());
            (i < 4 ? firstReplicas : secondReplicas).add(read.getBaseReplicaId());
        }
        Assertions.assertEquals(Set.of(409L, 410L, 509L, 510L), firstReplicas);
        Assertions.assertEquals(Set.of(409L, 410L), secondReplicas);
    }

    @Test
    void missingReplicaGapOrMutatedSourceCannotStartDerivation() throws Exception {
        EventPass pass = new EventPass();
        Mockito.when(pass.check.getPublished()).thenReturn(Map.of(12L, pass.second));
        pass.run(0);
        Assertions.assertTrue(pass.calls.isEmpty());
        Mockito.when(pass.check.getPublished()).thenReturn(Map.of(12L, pass.second, 73L, pass.first));
        var targets = pass.second.getProbe().getTargets();
        var removed = targets.remove(410L);
        pass.run(0);
        Assertions.assertTrue(pass.calls.isEmpty());
        targets.put(410L, removed);
        pass.corruptRead = true;
        pass.run(0);
        Assertions.assertEquals(7, pass.reads);
        Assertions.assertTrue(pass.calls.isEmpty());
        pass.corruptRead = false;
        Mockito.when(pass.second.isBaseOnly()).thenReturn(false);
        pass.run(0);
        Assertions.assertTrue(pass.calls.isEmpty());
    }

    @Test
    void rejectsMutatedNestedEchoAndNeverCombinesPartialEventReceipts() throws Exception {
        EventPass pass = new EventPass();
        pass.change = reply -> reply.getObserved().getSource().getObserved().getPlan().setWriteTxnId(99);
        pass.run(0);
        Assertions.assertEquals(1, pass.calls.size());
        pass.change = reply -> reply.getObserved().setPrefixVersion(999);
        pass.run(0);
        Assertions.assertEquals(1, pass.calls.size());
        pass.change = reply -> reply.setStatus(new TStatus(TStatusCode.INTERNAL_ERROR));
        pass.run(0);
        Assertions.assertEquals(1, pass.calls.size());
        pass.change = reply -> reply.setEventRows(-1);
        pass.run(0);
        Assertions.assertEquals(1, pass.calls.size());
        pass.change = reply -> reply.setEventRowsetId("reused");
        pass.run(0);
        Assertions.assertEquals(2, pass.calls.size());
        pass.change = reply -> reply.unsetEventRows();
        pass.run(0);
        Assertions.assertEquals(1, pass.calls.size());
        pass.change = reply -> {
            if (pass.calls.size() == 2) {
                reply.setObserved(pass.calls.get(0));
            }
        };
        pass.run(0);
        Assertions.assertEquals(2, pass.calls.size());
        pass.change = reply -> {
            if (pass.calls.size() == 6) {
                reply.setEventRowsetId(" ");
            }
        };
        pass.run(0);
        Assertions.assertEquals(6, pass.calls.size());
        pass.change = reply -> reply.setEventRows(pass.calls.size());
        pass.run(0);
        Assertions.assertTrue(pass.calls.size() >= 2 && pass.calls.size() <= 3);
        pass.change = reply -> reply.setEventRows(0);
        pass.run(2);
        Assertions.assertEquals(6, pass.calls.size());
        Assertions.assertEquals(12, pass.reads);
    }

    @Test
    void queuedWriterAtFrozenLookupDoesNotConsumeEveryProbe() throws Exception {
        queuedHistory(false, false, "ok");
    }

    @Test
    void queuedWriterAtFrozenReadReplyKeepsOneDispatch() throws Exception {
        queuedHistory(false, true, "ok");
    }

    @Test
    void queuedWriterAtFrozenDerivationReplyKeepsOneDispatch() throws Exception {
        queuedHistory(true, true, "ok");
    }

    @Test
    void queuedWriterAtFrozenDerivationLookupKeepsOneDispatch() throws Exception {
        queuedHistory(true, false, "ok");
    }

    @Test
    void queuedHistoryCannotCrossTerms() throws Exception {
        queuedHistory(false, false, "term");
    }

    @Test
    void queuedHistoryCannotUseAReplacedBackend() throws Exception {
        queuedHistory(true, true, "restart");
    }

    @Test
    void queuedHistoryCannotOutwaitItsBudget() throws Exception {
        queuedHistory(false, true, "stuck");
    }

    @Test
    void queuedHistoryCannotResendALostReply() throws Exception {
        queuedHistory(true, false, "lost");
    }

    @Test
    void queuedHistoryCannotUseAnotherSourcePeriod() throws Exception {
        queuedHistory(true, false, "period");
    }

    @SuppressWarnings("unchecked")
    private void queuedHistory(boolean derive, boolean after, String mode) throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        EventPass pass = new EventPass(List.of(), false, false, table);
        SystemInfoService cluster = Mockito.mock(SystemInfoService.class);
        Mockito.when(pass.env.getClusterInfo()).thenReturn(cluster);
        Backend node = cleanupBackend(9L, 11L);
        Mockito.when(cluster.getBackend(9L)).thenReturn(node);
        var peer = new TNetworkAddress(node.getHost(), 50233);
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        BackendService.Client client = Mockito.mock(BackendService.Client.class);
        Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class))).thenReturn(client);
        var sender = ChangelogPreparation.client(pass.env, pool).bind(pass.table, pass.job);
        var pair = pass.job.getPlacement().getPairs().get(409L);
        var read = ChangelogInspection.request(pass.job, 73L, pass.first.getProbe().toThrift(), 409L, pair)
                .setVisibleVersion(42).setBaseOnly(true);
        var source = pass.inspect(read.deepCopy());
        var command = new TChangelogDeriveRequest().setSource(source).setLowerBound(500)
                .setPrefixVersion(41).setEventTso(500);
        long epoch = pass.env.getEpoch();
        long period = table.getChangelogPeriodId();
        AtomicLong calls = new AtomicLong();
        AtomicLong probes = new AtomicLong();
        AtomicLong hints = new AtomicLong();
        CompletableFuture<Void> release = new CompletableFuture<>();
        CompletableFuture<Void> writer = new CompletableFuture<>();
        AtomicReference<CompletableFuture<Void>> reader = new AtomicReference<>();
        Runnable queue = () -> {
            CompletableFuture<Void> held = new CompletableFuture<>();
            reader.set(CompletableFuture.runAsync(() -> {
                table.readLock();
                try {
                    held.complete(null);
                    release.orTimeout(15, TimeUnit.SECONDS).join();
                } finally {
                    table.readUnlock();
                }
            }));
            held.orTimeout(5, TimeUnit.SECONDS).join();
            queueWriter(table, writer);
        };
        Mockito.doAnswer(call -> {
            boolean ok = (boolean) call.callRealMethod();
            if (!ok && reader.get() != null) {
                probes.incrementAndGet();
            }
            return ok;
        }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
        Mockito.doAnswer(call -> {
            if (reader.get() != null && !release.isDone()) {
                Assertions.assertFalse((boolean) call.callRealMethod());
                Assertions.assertTrue(table.hasChangelogLockWaiters());
                if (hints.incrementAndGet() == (mode.equals("ok") ? 9 : 3) && !mode.equals("stuck")) {
                    release.complete(null);
                    writer.get(5, TimeUnit.SECONDS);
                    if (mode.equals("term")) {
                        Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
                    } else if (mode.equals("period")) {
                        Mockito.doReturn(period + 1).when(table).getChangelogPeriodId();
                    } else if (mode.equals("restart")) {
                        node.setLastStartTime(12L);
                    }
                }
            }
            return call.callRealMethod();
        }).when(table).isWriteLocked();
        org.mockito.stubbing.Answer<Object> respond = call -> {
            calls.incrementAndGet();
            TChangelogReplicaLookup ask = derive
                    ? ((TChangelogDeriveRequest) call.getArgument(0)).getDispatch()
                    : ((TChangelogInspectRequest) call.getArgument(0)).getDispatch();
            if (!after) {
                queue.run();
            }
            var grant = ChangelogPreparation.lookupEvidence(peer, ask);
            if (!(derive ? grant.isSetDerivation() : grant.isSetInspection())) {
                throw new TException("Deferred source");
            }
            Assertions.assertEquals(call.getArguments()[0],
                    derive ? grant.getDerivation() : grant.getInspection());
            if (mode.equals("lost")) {
                throw new TException("Lost source reply");
            }
            if (after) {
                queue.run();
            }
            return derive ? new TChangelogDeriveResult().setStatus(new TStatus(TStatusCode.OK))
                    .setObserved(command.deepCopy()).setEventRowsetId("event").setEventRows(2) : source.deepCopy();
        };
        Mockito.when(client.inspectChangelogWrite(Mockito.any())).thenAnswer(respond);
        Mockito.when(client.deriveChangelogEvents(Mockito.any())).thenAnswer(respond);
        boolean confirmed;
        try {
            confirmed = derive ? ChangelogInspection.matches(command, sender.derive(command))
                    : ChangelogInspection.matches(read, sender.inspect(read));
        } catch (TException deferred) {
            confirmed = false;
        } finally {
            release.complete(null);
            if (reader.get() != null) {
                reader.get().get(5, TimeUnit.SECONDS);
                writer.get(5, TimeUnit.SECONDS);
            }
        }
        Assertions.assertEquals(1, calls.get());
        Assertions.assertFalse(table.hasChangelogLockWaiters());
        Assertions.assertFalse(read.isSetDispatch() || command.isSetDispatch());
        Assertions.assertTrue(hints.get() >= 3 && hints.get() <= 127);
        Assertions.assertEquals(mode.equals("ok"), confirmed, "queued writer spent the lock probes before release");
        if (confirmed) {
            Assertions.assertEquals(1, probes.get());
        }
    }

    @Test
    void frozenSourceUsesTheWriterGapWithoutRepeatingLookup() throws Exception {
        verifyHistoryWriterGap(false, false, false);
    }

    @Test
    void frozenSourceRechecksLockAfterAnInaccurateWriterHint() throws Exception {
        verifyHistoryWriterGap(true, false, false);
    }

    @Test
    void frozenSourceDoesNotCrossTermsAfterWriterRelease() throws Exception {
        verifyHistoryWriterGap(true, true, false);
    }

    @Test
    void frozenSourceStillDefersOnContinuousWriteOwnership() throws Exception {
        verifyHistoryWriterGap(true, false, true);
    }

    @SuppressWarnings("unchecked")
    private void verifyHistoryWriterGap(boolean after, boolean stepDown, boolean persistent) throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        EventPass pass = new EventPass(List.of(), false, false, table);
        SystemInfoService cluster = Mockito.mock(SystemInfoService.class);
        Mockito.when(pass.env.getClusterInfo()).thenReturn(cluster);
        Backend node = cleanupBackend(9L, 11L);
        Mockito.when(cluster.getBackend(9L)).thenReturn(node);
        var peer = new TNetworkAddress(node.getHost(), 50233);
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        BackendService.Client client = Mockito.mock(BackendService.Client.class);
        Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class))).thenReturn(client);
        var sender = ChangelogPreparation.client(pass.env, pool).bind(pass.table, pass.job);
        var pair = pass.job.getPlacement().getPairs().get(409L);
        var read = ChangelogInspection.request(pass.job, 73L, pass.first.getProbe().toThrift(), 409L, pair)
                .setVisibleVersion(42).setBaseOnly(true);
        long epoch = pass.env.getEpoch();
        AtomicLong calls = new AtomicLong();
        AtomicLong hints = new AtomicLong();
        AtomicLong misses = new AtomicLong();
        AtomicBoolean armed = new AtomicBoolean();
        try (PendingWrite writer = new PendingWrite()) {
            Mockito.doAnswer(call -> {
                if (!armed.get()) {
                    return call.callRealMethod();
                }
                long hint = hints.incrementAndGet();
                if (after && hint == 1) {
                    // A writer may acquire the lock between this hint and the actual read.
                    return false;
                }
                if (!persistent && hint == 3) {
                    writer.close();
                    if (stepDown) {
                        Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
                    }
                }
                return call.callRealMethod();
            }).when(table).isWriteLocked();
            Mockito.doAnswer(call -> {
                boolean acquired = (boolean) call.callRealMethod();
                if (armed.get() && !acquired) {
                    misses.incrementAndGet();
                }
                return acquired;
            }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
            Mockito.when(client.inspectChangelogWrite(Mockito.any())).thenAnswer(call -> {
                calls.incrementAndGet();
                TChangelogInspectRequest wire = call.getArgument(0);
                if (!after) {
                    writer.begin(table);
                    armed.set(true);
                }
                var grant = ChangelogPreparation.lookupEvidence(peer, wire.getDispatch());
                if (!grant.isSetInspection()) {
                    throw new TException("Source deferred");
                }
                Assertions.assertEquals(wire, grant.getInspection());
                var result = pass.inspect(read.deepCopy());
                if (after) {
                    writer.begin(table);
                    armed.set(true);
                }
                return result;
            });
            boolean success;
            try {
                success = ChangelogInspection.matches(read, sender.inspect(read));
            } catch (TException deferred) {
                success = false;
            }
            if (stepDown || persistent) {
                Assertions.assertFalse(success);
            } else {
                Assertions.assertTrue(success);
            }
            Assertions.assertTrue(hints.get() >= 3 && hints.get() <= 127);
            Assertions.assertEquals(after ? 2 : 1, misses.get());
            Assertions.assertEquals(1, calls.get());
            Assertions.assertFalse(read.isSetDispatch());
        }
    }

    @Test
    void writerDuringEvidenceLookupDoesNotRequireAnotherRpc() throws Exception {
        contendOnFrozenHistory(false, false);
    }

    @Test
    void writerAfterEvidenceLookupDoesNotDiscardTheOnlyReply() throws Exception {
        contendOnFrozenHistory(true, false);
    }

    @Test
    void retryingEvidenceLookupCannotGrantWorkForAnOldTerm() throws Exception {
        contendOnFrozenHistory(false, true);
    }

    @Test
    void frozenEvidenceSurvivesSixBusyReadsAfterTheReply() throws Exception {
        contendOnFrozenHistory(true, false, 6);
    }

    @Test
    void frozenEvidenceSurvivesSixBusyReadsAtLookup() throws Exception {
        contendOnFrozenHistory(false, false, 6);
    }

    @Test
    void frozenEvidenceNeverSpinsBeyondItsBudget() throws Exception {
        contendOnFrozenHistory(true, false, 8);
    }

    @Test
    void frozenEvidenceRechecksTermOnExtendedBackoff() throws Exception {
        contendOnFrozenHistory(false, true, 6);
    }

    private void contendOnFrozenHistory(boolean after, boolean stepDown) throws Exception {
        contendOnFrozenHistory(after, stepDown, 1);
    }

    @SuppressWarnings("unchecked")
    private void contendOnFrozenHistory(boolean after, boolean stepDown, int collisions) throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        EventPass pass = new EventPass(List.of(), false, false, table);
        SystemInfoService cluster = Mockito.mock(SystemInfoService.class);
        Mockito.when(pass.env.getClusterInfo()).thenReturn(cluster);
        Backend node = cleanupBackend(9L, 11L);
        Mockito.when(cluster.getBackend(9L)).thenReturn(node);
        var peer = new TNetworkAddress(node.getHost(), 50233);
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        BackendService.Client client = Mockito.mock(BackendService.Client.class);
        Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class))).thenReturn(client);
        var sender = ChangelogPreparation.client(pass.env, pool).bind(pass.table, pass.job);
        var pair = pass.job.getPlacement().getPairs().get(409L);
        var read = ChangelogInspection.request(pass.job, 73L, pass.first.getProbe().toThrift(), 409L, pair)
                .setVisibleVersion(42).setBaseOnly(true);
        long epoch = pass.env.getEpoch();
        AtomicLong calls = new AtomicLong();
        AtomicLong misses = new AtomicLong();
        AtomicBoolean armed = new AtomicBoolean();
        Mockito.doAnswer(call -> {
            if (armed.get() && misses.get() < collisions) {
                try (PendingWrite writer = new PendingWrite()) {
                    writer.begin(table);
                    Assertions.assertFalse((boolean) call.callRealMethod());
                    misses.incrementAndGet();
                    if (stepDown && misses.get() == collisions) {
                        Mockito.when(pass.env.getEpoch()).thenReturn(epoch + 1);
                    }
                    return false;
                }
            }
            return call.callRealMethod();
        }).when(table).tryReadLock(0, TimeUnit.MILLISECONDS);
        Mockito.when(client.inspectChangelogWrite(Mockito.any())).thenAnswer(call -> {
            calls.incrementAndGet();
            TChangelogInspectRequest wire = call.getArgument(0);
            armed.set(!after);
            var grant = ChangelogPreparation.lookupEvidence(peer, wire.getDispatch());
            if (stepDown) {
                Assertions.assertFalse(grant.isSetInspection());
            } else {
                Assertions.assertEquals(wire, grant.getInspection());
            }
            var response = pass.inspect(read.deepCopy());
            armed.set(after);
            return response;
        });
        if (stepDown || collisions == 8) {
            Assertions.assertThrows(TException.class, () -> sender.inspect(read));
        } else {
            Assertions.assertTrue(ChangelogInspection.matches(read, sender.inspect(read)));
        }
        Assertions.assertEquals(1, calls.get());
        Assertions.assertEquals(collisions, misses.get());
        Assertions.assertFalse(read.isSetDispatch());
    }

    @Test
    @SuppressWarnings("unchecked")
    void inspectionNeedsItsOwnLiveCallbackAndRejectsReadReplay() throws Exception {
        EventPass pass = new EventPass();
        SystemInfoService cluster = Mockito.mock(SystemInfoService.class);
        Mockito.when(pass.env.getClusterInfo()).thenReturn(cluster);
        Backend node = cleanupBackend(9L, 11L);
        Mockito.when(cluster.getBackend(9L)).thenReturn(node);
        var peer = new TNetworkAddress(node.getHost(), 50233);
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        BackendService.Client client = Mockito.mock(BackendService.Client.class);
        Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class))).thenReturn(client);
        var sender = ChangelogPreparation.client(pass.env, pool).bind(pass.table, pass.job);
        var pair = pass.job.getPlacement().getPairs().get(409L);
        var read = ChangelogInspection.request(pass.job, 73L, pass.first.getProbe().toThrift(), 409L, pair)
                .setVisibleVersion(42).setBaseOnly(true);
        List<TChangelogReplicaLookup> callbacks = new ArrayList<>();
        Mockito.when(client.inspectChangelogWrite(Mockito.any())).thenAnswer(call -> {
            TChangelogInspectRequest wire = call.getArgument(0);
            var ask = wire.getDispatch();
            callbacks.add(ask.deepCopy());
            if (callbacks.size() > 1) {
                var wrong = ask.deepCopy().setProcessEpoch(ask.getProcessEpoch() + 1);
                Assertions.assertFalse(ChangelogPreparation.lookupEvidence(peer, wrong).isSetInspection());
                var answer = ChangelogPreparation.lookupEvidence(peer, ask);
                Assertions.assertEquals(wire, answer.getInspection());
                Assertions.assertFalse(answer.isSetDerivation());
                Assertions.assertFalse(ChangelogPreparation.lookupEvidence(peer, ask).isSetInspection());
            }
            return pass.inspect(read.deepCopy());
        });
        Assertions.assertThrows(TException.class, () -> sender.inspect(read));
        Assertions.assertFalse(ChangelogPreparation.lookupEvidence(peer, callbacks.get(0)).isSetInspection());
        var result = sender.inspect(read);
        Assertions.assertTrue(ChangelogInspection.matches(read, result));
        Assertions.assertFalse(read.isSetDispatch());
        Assertions.assertNotEquals(callbacks.get(0), callbacks.get(1));
        var injected = read.deepCopy().setDispatch(callbacks.get(1));
        Assertions.assertThrows(TException.class, () -> sender.inspect(injected));
        Assertions.assertThrows(TException.class, () -> sender.inspect(read.deepCopy().setPathHash(1L)));
        var derive = new TChangelogDeriveRequest().setSource(result).setLowerBound(500)
                .setPrefixVersion(41).setEventTso(500);
        Assertions.assertThrows(TException.class, () -> sender.derive(derive.deepCopy().setEventTso(499)));
        Assertions.assertThrows(TException.class, () -> sender.derive(derive.deepCopy().setPrefixVersion(42)));
        Assertions.assertThrows(TException.class, () -> sender.derive(derive.deepCopy().setDispatch(callbacks.get(1))));
        Mockito.verify(client, Mockito.never()).deriveChangelogEvents(Mockito.any());
        Mockito.when(client.deriveChangelogEvents(Mockito.any())).thenAnswer(call -> {
            TChangelogDeriveRequest wire = call.getArgument(0);
            var ask = wire.getDispatch();
            Assertions.assertFalse(wire.getSource().getObserved().isSetDispatch());
            Mockito.when(pass.env.getEpoch()).thenReturn(4L);
            Assertions.assertFalse(ChangelogPreparation.lookupEvidence(peer, ask).isSetDerivation());
            return new TChangelogDeriveResult().setStatus(new TStatus(TStatusCode.OK));
        });
        Assertions.assertThrows(TException.class, () -> sender.derive(derive));
    }

    @Test
    void separatePartitionsCanDeriveTogetherWithoutOvertakingTheTransaction() throws Exception {
        pairedDerivations(false, false, false);
    }

    @Test
    void missingPrivateReplyDrainsTheSiblingWithoutIssuingTheNextTransaction() throws Exception {
        pairedDerivations(true, false, false);
    }

    @Test
    void simultaneousDuplicateRowsetIdsCannotCertifyPrivateProgress() throws Exception {
        pairedDerivations(false, true, false);
    }

    @Test
    void deriveClientCannotCombineReceiptsAcrossBackendRestarts() throws Exception {
        pairedDerivations(false, false, true);
    }

    @Test
    void sealedStreamChecksTwoPartitionsBeforeAndAfterPrefix() throws Exception {
        verifyPendingPartitionPair("ok");
    }

    @Test
    void lostSealedReadDrainsItsSiblingBeforeLeavingTheFirstPair() throws Exception {
        verifyPendingPartitionPair("lost");
    }

    @Test
    void sealedRereadRejectsChangedRowsetWithoutRepeatingEitherRead() throws Exception {
        verifyPendingPartitionPair("changed");
    }

    @Test
    void sealedPairCannotSurviveAConcurrentCommit() throws Exception {
        verifyPendingPartitionPair("commit");
    }

    @Test
    void sealedPairCannotShareARowset() throws Exception {
        verifyPendingPartitionPair("alias");
    }

    @Test
    void independentQuietPrefixesOverlapOnlyBetweenSealedChecks() throws Exception {
        verifyPendingPartitionPair("prefixOk");
    }

    @Test
    void lostQuietWorkerReceiptCannotAdmitOrReplayTheSibling() throws Exception {
        verifyPendingPartitionPair("prefixLost");
    }

    @Test
    void lostQuietCallerReceiptDrainsTheWorker() throws Exception {
        verifyPendingPartitionPair("prefixCaller");
    }

    @Test
    void rejectedQuietWorkerReceiptCannotPass() throws Exception {
        verifyPendingPartitionPair("prefixBad");
    }

    @SuppressWarnings("unchecked")
    private void verifyPendingPartitionPair(String mode) throws Exception {
        EventPass pass = new EventPass(List.of(), true, true);
        var manager = pass.env.getGlobalTransactionMgr();
        var sample = pass.check;
        var probe = pass.published(73L, Map.of(4L, 42L, 5L, 51L), 500L).getProbe();
        AtomicBoolean live = new AtomicBoolean(true);
        Mockito.when(sample.getProbes()).thenReturn(Map.of(73L, probe));
        Mockito.when(sample.getPendingWrites()).thenReturn(Map.of(73L, ChangelogWritePlan.Status.BE_UNVERIFIED));
        Mockito.when(sample.getPrecommitted()).thenReturn(Set.of(73L));
        Mockito.when(sample.isPrecommitted(73L)).thenReturn(true);
        Mockito.when(sample.canInspectSealed(pass.job, manager)).thenAnswer(call -> live.get());
        Mockito.when(manager.recheckChangelogCommits(pass.table, sample)).thenAnswer(call ->
                live.get() ? ChangelogWritePlan.CommitStatus.PENDING_WRITES : ChangelogWritePlan.CommitStatus.CHANGED);
        var cluster = Mockito.mock(SystemInfoService.class);
        Mockito.when(pass.env.getClusterInfo()).thenReturn(cluster);
        for (long id : List.of(9L, 10L)) {
            Backend node = cleanupBackend(id, 11);
            Mockito.when(cluster.getBackend(id)).thenReturn(node);
        }
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        var client = Mockito.mock(BackendService.Client.class);
        Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class))).thenReturn(client);
        var first = new CountDownLatch(2);
        var last = new CountDownLatch(2);
        AtomicLong active = new AtomicLong();
        AtomicLong reads = new AtomicLong();
        AtomicBoolean overlap = new AtomicBoolean(true);
        AtomicLong confirmations = new AtomicLong();
        var inPrefix = new AtomicLong();
        var prefixes = java.util.concurrent.ConcurrentHashMap.<Long>newKeySet();
        var meeting = new CountDownLatch(2);
        var before = java.util.concurrent.ConcurrentHashMap.<Long>newKeySet();
        var after = java.util.concurrent.ConcurrentHashMap.<Long>newKeySet();
        Field field = Table.class.getDeclaredField("rwLock");
        field.setAccessible(true);
        var lock = (java.util.concurrent.locks.ReentrantReadWriteLock) field.get(pass.table);
        Mockito.when(client.switchChangelogPair(Mockito.any())).thenAnswer(call -> {
            TChangelogPairRequest request = call.getArgument(0);
            Assertions.assertEquals(0, active.get());
            confirmations.incrementAndGet();
            var clean = acknowledge(cluster.getBackend(request.getPathHash() - 300L), request);
            // Check this caller's lock state for all modes. Trying to acquire the
            // table for writing here races a sibling performing its own lookup.
            long replica = clean.getBaseReplicaId();
            Assertions.assertEquals(TChangelogPairAction.CATCH_UP, clean.getAction());
            Assertions.assertEquals(replica < 500 ? 41 : 50, clean.getCatchUpVersion());
            Assertions.assertTrue(prefixes.add(replica));
            Assertions.assertEquals(0, lock.getReadHoldCount());
            Assertions.assertFalse(lock.isWriteLocked());
            inPrefix.incrementAndGet();
            try {
                if (mode.startsWith("prefix") && (replica == 409 || replica == 509)) {
                    meeting.countDown();
                    if (!meeting.await(3, TimeUnit.SECONDS)) {
                        overlap.set(false);
                    }
                }
                if ((mode.equals("prefixLost") && replica == 509)
                        || (mode.equals("prefixCaller") && replica == 409)) {
                    throw new TException("lost catch-up receipt");
                }
                return new TStatus(mode.equals("prefixBad") && replica == 509
                        ? TStatusCode.INTERNAL_ERROR : TStatusCode.OK);
            } finally {
                inPrefix.decrementAndGet();
            }
        });
        Mockito.when(client.inspectChangelogWrite(Mockito.any())).thenAnswer(call -> {
            TChangelogInspectRequest wire = call.getArgument(0);
            var peer = new TNetworkAddress(cluster.getBackend(wire.getBackendId()).getHost(), 50233);
            var grant = ChangelogPreparation.lookupEvidence(peer, wire.getDispatch());
            Assertions.assertEquals(wire, grant.getInspection());
            Assertions.assertEquals(0, lock.getReadHoldCount());
            Assertions.assertFalse(lock.isWriteLocked());
            var clean = grant.getInspection();
            clean.unsetDispatch();
            Assertions.assertTrue(clean.isVerifyPendingLsns());
            Assertions.assertEquals(0, inPrefix.get());
            long count = confirmations.get();
            Assertions.assertTrue(count == 0 || count == 4);
            boolean reread = count == 4;
            long replica = clean.getBaseReplicaId();
            Assertions.assertTrue((reread ? after : before).add(replica));
            reads.incrementAndGet();
            active.incrementAndGet();
            try {
                if (clean.getBackendId() == 9) {
                    var both = reread ? last : first;
                    both.countDown();
                    if (!both.await(3, TimeUnit.SECONDS)) {
                        overlap.set(false);
                    }
                    if (clean.getPartitionId() == 4) {
                        if (mode.equals("lost")) {
                            throw new TException("Missing pending response");
                        }
                        if (mode.equals("commit")) {
                            live.set(false);
                        }
                    }
                }
                String row = mode.equals("alias") ? "same" : "pending-" + replica;
                if (reread && mode.equals("changed") && replica == 509) {
                    row += "-replaced";
                }
                return sourceReply(clean).setBaseUid(new TUniqueId(1, replica))
                        .setCompanionUid(new TUniqueId(2, replica)).setRowsetId(row);
            } finally {
                active.decrementAndGet();
            }
        });
        var result = ChangelogPreparation.resume(pass.env, pass.table, ChangelogPreparation.client(pass.env, pool));
        Assertions.assertTrue(overlap.get());
        Assertions.assertEquals(0, active.get());
        Assertions.assertFalse(pass.table.hasChangelog());
        var complete = Set.of(409L, 410L, 509L, 510L);
        var pair = Set.of(409L, 509L);
        if (mode.startsWith("prefix")) {
            Assertions.assertEquals(complete, before);
            Assertions.assertEquals(complete, prefixes);
            Assertions.assertEquals(0, inPrefix.get());
            Assertions.assertEquals(4, confirmations.get());
            if (mode.equals("prefixOk")) {
                Assertions.assertEquals(complete, after);
                Assertions.assertNotNull(result.activation);
                Assertions.assertNotNull(result.prepareActivation());
            } else {
                Assertions.assertNull(result.activation);
                Assertions.assertTrue(after.isEmpty());
            }
            return;
        }
        Assertions.assertEquals(0, inPrefix.get());
        Assertions.assertEquals(prefixes.size(), confirmations.get());
        boolean full = mode.equals("ok") || mode.equals("changed");
        Assertions.assertEquals(full ? complete : pair, before);
        Assertions.assertEquals(mode.equals("ok") ? complete : full ? pair : Set.of(), after);
        Assertions.assertEquals(0, first.getCount());
        Assertions.assertEquals(full ? 0 : 2, last.getCount());
        if (mode.equals("ok")) {
            Assertions.assertEquals(8, reads.get());
            Assertions.assertNotNull(result.activation);
            Assertions.assertNotNull(result.prepareActivation());
        } else {
            Assertions.assertEquals(mode.equals("changed") ? 6 : 2, reads.get());
            Assertions.assertNull(result.activation);
        }
    }

    @Test
    void privateReadCanHandOffAfterRpcBeforeWorkerReturns() throws Exception {
        var launch = ChangelogInspection.class.getDeclaredMethod("startRead",
                ChangelogStagedSchema.PairSender.class, TChangelogInspectRequest.class);
        launch.setAccessible(true);
        var sender = Mockito.mock(ChangelogStagedSchema.PairSender.class);
        var request = new TChangelogInspectRequest();
        var entered = new CountDownLatch(1);
        var returning = new CountDownLatch(1);
        var releaseCall = new CompletableFuture<Void>();
        var releaseWorker = new CompletableFuture<Void>();
        var calls = new AtomicLong();
        Mockito.when(sender.inspect(Mockito.any())).thenAnswer(call -> {
            if (calls.incrementAndGet() == 1) {
                entered.countDown();
                releaseCall.get(10, TimeUnit.SECONDS);
            }
            return new TChangelogInspectResult();
        });
        var first = (CompletableFuture<?>) launch.invoke(null, sender, request);
        Assertions.assertNotNull(first);
        CompletableFuture<?> next;
        try {
            Assertions.assertTrue(entered.await(10, TimeUnit.SECONDS));
            Assertions.assertNull(launch.invoke(null, sender, request));
            first.thenRun(() -> {
                returning.countDown();
                releaseWorker.join();
            });
            releaseCall.complete(null);
            Assertions.assertTrue(returning.await(10, TimeUnit.SECONDS));
            // The first read has returned but its completion callback still owns the worker.
            next = (CompletableFuture<?>) launch.invoke(null, sender, request);
            Assertions.assertTrue(next != null);
            Assertions.assertNull(launch.invoke(null, sender, request));
            Assertions.assertEquals(1, calls.get());
        } finally {
            releaseCall.complete(null);
            releaseWorker.complete(null);
        }
        Assertions.assertNotNull(first.get(10, TimeUnit.SECONDS));
        Assertions.assertNotNull(next.get(10, TimeUnit.SECONDS));
        Assertions.assertEquals(2, calls.get());
    }

    private enum SourceCheck {
        NORMAL, PROBE, LOST, WRONG_VERSION, RESTART, INITIAL, INITIAL_LOST, INITIAL_CHANGED
    }

    @Test
    void independentPublishedReadsDrainBeforePrefixRequests() throws Exception {
        pairedDerivations(false, false, false, SourceCheck.INITIAL);
    }

    @Test
    void missingPublishedReadIsNotCountedOrResent() throws Exception {
        pairedDerivations(false, false, false, SourceCheck.INITIAL_LOST);
    }

    @Test
    void changedPublishedReplyIsNotCredited() throws Exception {
        pairedDerivations(false, false, false, SourceCheck.INITIAL_CHANGED);
    }

    @Test
    void independentSourceRereadsFinishBeforePrivateMutations() throws Exception {
        pairedDerivations(false, false, false, SourceCheck.PROBE);
    }

    @Test
    void lostIndependentReadDrainsOtherReadAndRejectsMutation() throws Exception {
        pairedDerivations(false, false, false, SourceCheck.LOST);
    }

    @Test
    void mismatchedIndependentReadCannotDeriveAnyEvent() throws Exception {
        pairedDerivations(false, false, false, SourceCheck.WRONG_VERSION);
    }

    @Test
    void restartDuringIndependentRereadRejectsBothReceipts() throws Exception {
        pairedDerivations(false, false, false, SourceCheck.RESTART);
    }

    private void pairedDerivations(boolean lose, boolean alias, boolean restart) throws Exception {
        pairedDerivations(lose, alias, restart, SourceCheck.NORMAL);
    }

    @Test
    void advancedPrefixesOverlapBeforeAnyEventDerivation() throws Exception {
        pairedDerivations(false, false, false, SourceCheck.INITIAL, "ok");
    }

    @Test
    void advancedPrefixLossDrainsTheWorker() throws Exception {
        pairedDerivations(false, false, false, SourceCheck.INITIAL, "caller");
    }

    @Test
    void advancedWorkerLossCannotAuthorizeDerivation() throws Exception {
        pairedDerivations(false, false, false, SourceCheck.INITIAL, "worker");
    }

    @Test
    void advancedWorkerVetoCannotAuthorizeDerivation() throws Exception {
        pairedDerivations(false, false, false, SourceCheck.INITIAL, "veto");
    }

    @Test
    void advancedPrefixRequestMutationRejectsThePair() throws Exception {
        pairedDerivations(false, false, false, SourceCheck.INITIAL, "changed");
    }

    private void pairedDerivations(boolean lose, boolean alias, boolean restart, SourceCheck check) throws Exception {
        pairedDerivations(lose, alias, restart, check, "");
    }

    @SuppressWarnings("unchecked")
    private void pairedDerivations(boolean lose, boolean alias, boolean restart, SourceCheck check,
            String prefixCase) throws Exception {
        boolean initial = check == SourceCheck.INITIAL || check == SourceCheck.INITIAL_LOST
                || check == SourceCheck.INITIAL_CHANGED;
        CountDownLatch rereading = new CountDownLatch(2);
        AtomicLong returned = new AtomicLong();
        AtomicLong inRead = new AtomicLong();
        AtomicBoolean together = new AtomicBoolean(true);
        boolean advanced = !prefixCase.isEmpty();
        var meeting = new CountDownLatch(2);
        var activePrefixes = new AtomicLong();
        var prefixOverlap = new AtomicBoolean(true);
        var prefixIds = java.util.concurrent.ConcurrentHashMap.<Long>newKeySet();
        var pass = new EventPass(List.of(), false, false, existingTable(), advanced);
        Field field = Table.class.getDeclaredField("rwLock");
        field.setAccessible(true);
        var lock = (java.util.concurrent.locks.ReentrantReadWriteLock) field.get(pass.table);
        CountDownLatch entered = new CountDownLatch(2);
        AtomicBoolean concurrent = new AtomicBoolean(true);
        AtomicLong completed = new AtomicLong();
        AtomicLong started = new AtomicLong();
        AtomicLong active = new AtomicLong();
        AtomicBoolean overtaken = new AtomicBoolean();
        SystemInfoService cluster = Mockito.mock(SystemInfoService.class);
        Mockito.when(pass.env.getClusterInfo()).thenReturn(cluster);
        Backend nine = cleanupBackend(9L, 11L);
        Backend ten = cleanupBackend(10L, 11L);
        Mockito.when(cluster.getBackend(9L)).thenReturn(nine);
        Mockito.when(cluster.getBackend(10L)).thenReturn(ten);
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        BackendService.Client client = Mockito.mock(BackendService.Client.class);
        Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class))).thenReturn(client);
        Mockito.when(client.switchChangelogPair(Mockito.any())).thenAnswer(call -> {
            TChangelogPairRequest request = call.getArgument(0);
            if (initial && request.isSetCatchUpVersion()) {
                Assertions.assertEquals(2, returned.get());
                Assertions.assertEquals(0, inRead.get());
            }
            var clean = acknowledge(cluster.getBackend(request.getPathHash() - 300L), request);
            if (!advanced) {
                return pass.send(0, clean);
            }
            long id = clean.getBaseReplicaId();
            Assertions.assertTrue(prefixIds.add(id));
            Assertions.assertEquals(id < 500 ? 41 : 51, clean.getCatchUpVersion());
            Assertions.assertEquals(0, lock.getReadHoldCount());
            Assertions.assertFalse(lock.isWriteLocked());
            Assertions.assertEquals(0, started.get());
            activePrefixes.incrementAndGet();
            try {
                if (id == 409 || id == 509) {
                    meeting.countDown();
                    if (!meeting.await(3, TimeUnit.SECONDS)) {
                        prefixOverlap.set(false);
                    }
                }
                if ((id == 409 && prefixCase.equals("caller")) || (id == 509 && prefixCase.equals("worker"))) {
                    throw new TException("lost advanced prefix response");
                }
                if (id == 509 && prefixCase.equals("veto")) {
                    return new TStatus(TStatusCode.INTERNAL_ERROR);
                }
                if (id == 509 && prefixCase.equals("changed")) {
                    request.setCatchUpVersion(52);
                }
                synchronized (pass) {
                    return pass.send(0, clean);
                }
            } finally {
                activePrefixes.decrementAndGet();
            }
        });
        Mockito.when(client.inspectChangelogWrite(Mockito.any())).thenAnswer(call -> {
            TChangelogInspectRequest wire = call.getArgument(0);
            var peer = new TNetworkAddress(cluster.getBackend(wire.getBackendId()).getHost(), 50233);
            var grant = ChangelogPreparation.lookupEvidence(peer, wire.getDispatch());
            Assertions.assertEquals(wire, grant.getInspection());
            Assertions.assertFalse(grant.isSetDerivation());
            var clean = grant.getInspection();
            clean.unsetDispatch();
            // Another RPC can be checking its grant under a read lock. Test the calling
            // thread directly rather than contending with that independent validation.
            Assertions.assertFalse(lock.isWriteLocked());
            Assertions.assertEquals(0, lock.getReadHoldCount());
            boolean probing = check != SourceCheck.NORMAL && (initial == (pass.prefixes == 0))
                    && clean.getPlan().getWriteTxnId() == 73 && clean.getBackendId() == 9;
            if (!probing) {
                synchronized (pass) {
                    return pass.inspectReply(clean);
                }
            }
            inRead.incrementAndGet();
            try {
                rereading.countDown();
                if (!rereading.await(3, TimeUnit.SECONDS)) {
                    together.set(false);
                }
                TChangelogInspectResult result;
                synchronized (pass) {
                    result = pass.inspectReply(clean);
                }
                if (clean.getPartitionId() == 4) {
                    if (check == SourceCheck.LOST || check == SourceCheck.INITIAL_LOST) {
                        throw new TException("lost source reply");
                    } else if (check == SourceCheck.WRONG_VERSION || check == SourceCheck.INITIAL_CHANGED) {
                        result.getObserved().setVisibleVersion(999L);
                    } else if (check == SourceCheck.RESTART) {
                        nine.setLastStartTime(12L);
                    }
                }
                return result;
            } finally {
                returned.incrementAndGet();
                inRead.decrementAndGet();
            }
        });
        Mockito.when(client.deriveChangelogEvents(Mockito.any())).thenAnswer(call -> {
            TChangelogDeriveRequest wire = call.getArgument(0);
            var peer = new TNetworkAddress(cluster.getBackend(wire.getDispatch().getBackendId()).getHost(), 50233);
            var grant = ChangelogPreparation.lookupEvidence(peer, wire.getDispatch());
            Assertions.assertEquals(wire, grant.getDerivation());
            Assertions.assertFalse(grant.isSetInspection());
            Assertions.assertFalse(ChangelogPreparation.lookupEvidence(peer, wire.getDispatch()).isSetDerivation());
            var clean = grant.getDerivation();
            clean.unsetDispatch();
            var read = clean.getSource().getObserved();
            Assertions.assertFalse(lock.isWriteLocked());
            Assertions.assertEquals(0, lock.getReadHoldCount());
            Assertions.assertEquals(0, activePrefixes.get());
            if (advanced) {
                Assertions.assertEquals(4, prefixIds.size());
            }
            long ordinal = started.incrementAndGet();
            if (check != SourceCheck.NORMAL) {
                Assertions.assertEquals(0, inRead.get());
                Assertions.assertEquals(2, returned.get());
            }
            long txn = read.getPlan().getWriteTxnId();
            long inFlight = active.incrementAndGet();
            try {
                if (txn == 73 && read.getBackendId() == 9) {
                    entered.countDown();
                    if (!entered.await(3, TimeUnit.SECONDS)) {
                        concurrent.set(false);
                    }
                    if (lose && read.getPartitionId() == 4) {
                        throw new TException("lost private reply");
                    }
                } else if (txn == 12 && (completed.get() < 4 || inFlight != 1)) {
                    overtaken.set(true);
                }
                if (restart && ordinal == 6) {
                    (read.getBackendId() == 9 ? ten : nine).setLastStartTime(12L);
                }
                return new TChangelogDeriveResult().setStatus(new TStatus(TStatusCode.OK)).setObserved(clean)
                        .setEventRowsetId("event-" + (alias ? 1 : ordinal)).setEventRows(3);
            } finally {
                active.decrementAndGet();
                completed.incrementAndGet();
            }
        });
        pass.prefixes = 0;
        pass.recovery.schedule(pass.env, Runnable::run, ChangelogPreparation.client(pass.env, pool));
        if (advanced) {
            Assertions.assertEquals(Set.of(409L, 410L, 509L, 510L), prefixIds);
            Assertions.assertTrue(prefixOverlap.get(), "advanced partitions serialized their prefix RPCs");
            Assertions.assertEquals(0, activePrefixes.get());
            Assertions.assertFalse(pass.table.hasChangelog());
            if (!prefixCase.equals("ok")) {
                Assertions.assertEquals(0, started.get());
                String detail = pass.recovery.lastPass(pass.job);
                Assertions.assertTrue(detail.contains("3/4 replicas acknowledged"), detail);
                return;
            }
        }
        if (check != SourceCheck.NORMAL) {
            Assertions.assertTrue(together.get());
            Assertions.assertEquals(2, returned.get());
            Assertions.assertEquals(0, inRead.get());
            if (initial) {
                String details = pass.recovery.lastPass(pass.job);
                int observed = check == SourceCheck.INITIAL ? 6 : 5;
                Assertions.assertTrue(details.contains("published sources observed " + observed + ","), details);
                Assertions.assertFalse(pass.table.hasChangelog());
            } else if (check != SourceCheck.PROBE) {
                Assertions.assertEquals(0, started.get());
                Assertions.assertFalse(pass.table.hasChangelog());
                Assertions.assertFalse(pass.recovery.lastPass(pass.job).contains("privately derived transactions 2,"));
                return;
            }
        }
        Assertions.assertTrue(concurrent.get());
        Assertions.assertFalse(overtaken.get());
        Assertions.assertEquals(0, active.get());
        Assertions.assertEquals(lose || alias ? 2 : 6, completed.get());
        Assertions.assertEquals(completed.get(), started.get());
        int expected = lose || alias || restart ? 0 : 2;
        String last = pass.recovery.lastPass(pass.job);
        Assertions.assertTrue(last.contains("privately derived transactions " + expected + ","), last);
        Assertions.assertFalse(pass.table.hasChangelog());
    }

    @Test
    void epochChangeDuringDerivationDropsEvenTheLastReceipt() throws Exception {
        EventPass pass = new EventPass();
        pass.prefixes = 0;
        pass.change = reply -> {
            if (pass.calls.size() == 6) {
                Mockito.when(pass.env.getEpoch()).thenReturn(4L);
            }
        };
        pass.recovery.schedule(pass.env, Runnable::run, pass);
        Assertions.assertEquals(6, pass.calls.size());
        Assertions.assertEquals("", pass.recovery.lastPass(pass.job));
        Assertions.assertSame(pass.job, pass.table.getChangelogSwitchIntent());
        Assertions.assertFalse(pass.table.hasChangelog());
    }

    @Test
    void sourceInspectionCannotTreatStatusOrAnotherIncarnationAsEvidence() {
        TChangelogInspectRequest request = new TChangelogInspectRequest().setBaseReplicaId(409)
                .setPlan(new TStagedChangelogWrite().setWriteTxnId(73));
        Assertions.assertTrue(ChangelogInspection.matches(request, sourceReply(request)));
        Assertions.assertFalse(ChangelogInspection.matches(request, null));
        Assertions.assertFalse(ChangelogInspection.matches(request,
                new TChangelogInspectResult().setStatus(new TStatus(TStatusCode.OK))));
        TChangelogInspectResult old = sourceReply(request);
        old.getObserved().getPlan().setWriteTxnId(72);
        Assertions.assertFalse(ChangelogInspection.matches(request, old));
        Assertions.assertFalse(ChangelogInspection.matches(request,
                sourceReply(request).setObserved(request.deepCopy().setBaseReplicaId(410))));
        Assertions.assertFalse(ChangelogInspection.matches(request,
                sourceReply(request).setCompanionUid(new TUniqueId(1, 2))));
        Assertions.assertFalse(ChangelogInspection.matches(request,
                sourceReply(request).setStatus(new TStatus(TStatusCode.INTERNAL_ERROR))));
        Assertions.assertFalse(ChangelogInspection.matches(request, sourceReply(request).setRowsetId("")));
        Assertions.assertFalse(ChangelogInspection.matches(request, sourceReply(request).setLoadId(null)));
    }

    @Test
    void publishedSourceRequiresExactEchoAndFrozenVisiblePartition() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        ChangelogPreparation.begin(env, db, table, plan);
        ChangelogPreparation.resume(env, table, (be, op) -> new TStatus(TStatusCode.OK));
        ChangelogPreparation.resume(env, table, (be, op) -> Assertions.fail("unexpected empty history"));
        ChangelogSwitchInfo job = table.getChangelogSwitchIntent();
        Assertions.assertTrue(job.hasValidFrozenCut());
        ChangelogSwitchInfo.Placement placement = job.getPlacement();
        ChangelogSwitchInfo.ReplicaPair pair = placement.getPairs().get(409L);
        TStagedChangelogWrite wire = new TStagedChangelogWrite().setWriteTxnId(73)
                .setDbId(job.getDbId()).setTableId(job.getTableId()).setSchemaVersion(job.getSchemaVersion())
                .setJobId(job.getJobId()).setSourcePeriodId(job.getSourcePeriodId())
                .setTargetPeriodId(job.getTargetPeriodId()).setSourceIndexId(placement.getSourceIndexId())
                .setCompanionIndexId(placement.getIndexId()).setMapping(placement.getMapping().toThrift());
        ChangelogWritePlan.CommitCheck check = env.getGlobalTransactionMgr().inspectChangelogCommits(job);
        ChangelogWritePlan.Probe probe = Mockito.mock(ChangelogWritePlan.Probe.class);
        Mockito.when(probe.toThrift()).thenReturn(wire);
        Mockito.when(probe.getTargets()).thenReturn(Map.of(409L, pair));
        ChangelogWritePlan.Published published = Mockito.mock(ChangelogWritePlan.Published.class);
        Mockito.when(published.getProbe()).thenReturn(probe);
        Mockito.when(published.getVersion(pair.getPartitionId())).thenReturn(41L);
        Mockito.when(published.isBaseOnly()).thenReturn(true);
        Mockito.when(check.getPublished()).thenReturn(Map.of(73L, published));
        Map<Long, ChangelogPreparation.CatchUpTarget> targets = new HashMap<>();
        AtomicLong count = new AtomicLong();
        ChangelogStagedSchema.PairSender sender = new ChangelogStagedSchema.PairSender() {
            @Override
            public TStatus send(long id, TChangelogPairRequest op) {
                throw new AssertionError();
            }

            @Override
            public TChangelogInspectResult inspect(TChangelogInspectRequest request) throws TException {
                long n = count.incrementAndGet();
                Assertions.assertEquals(41, request.getVisibleVersion());
                if (n <= 2) {
                    Assertions.assertTrue(request.isBaseOnly());
                    Assertions.assertFalse(request.isSetCommitTso());
                    if (n == 2) {
                        request.unsetBaseOnly();
                        request.unsetVisibleVersion();
                    }
                } else {
                    Assertions.assertFalse(request.isSetBaseOnly());
                    Assertions.assertEquals(500, request.getCommitTso());
                    if (n == 4) {
                        request.setCommitTso(501);
                    }
                }
                return sourceReply(request);
            }
        };
        targets.put(pair.getPartitionId(), new ChangelogPreparation.CatchUpTarget(40, 40, 41));
        Assertions.assertEquals(0, ChangelogInspection.inspectPublished(env, table, job, check, targets, sender));
        Assertions.assertEquals(0, count.get());
        targets.put(pair.getPartitionId(), new ChangelogPreparation.CatchUpTarget(40, 41, 41));
        Assertions.assertEquals(1, ChangelogInspection.inspectPublished(env, table, job, check, targets, sender));
        Assertions.assertEquals(0, ChangelogInspection.inspectPublished(env, table, job, check, targets, sender));
        Mockito.when(published.isBaseOnly()).thenReturn(false);
        Mockito.when(published.getCommitTso()).thenReturn(500L);
        Assertions.assertEquals(1, ChangelogInspection.inspectPublished(env, table, job, check, targets, sender));
        Assertions.assertEquals(0, ChangelogInspection.inspectPublished(env, table, job, check, targets, sender));
        Mockito.when(check.getPendingWrites()).thenReturn(Map.of(73L, ChangelogWritePlan.Status.BE_UNVERIFIED));
        Assertions.assertEquals(0, ChangelogInspection.inspectPublished(env, table, job, check, targets, sender));
        Assertions.assertEquals(4, count.get());
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void onlyReportedSourcesAreReadOutsideLocksAndNeverReleasePublication() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        ChangelogPreparation.begin(env, db, table, plan);
        ChangelogPreparation.resume(env, table, (be, op) -> new TStatus(TStatusCode.OK));
        ChangelogPreparation.resume(env, table, (be, op) -> Assertions.fail("unexpected empty history"));
        ChangelogSwitchInfo job = table.getChangelogSwitchIntent();
        Assertions.assertTrue(job.hasValidFrozenCut());
        ChangelogSwitchInfo.Placement placement = job.getPlacement();
        ChangelogSwitchInfo.ReplicaPair pair = placement.getPairs().get(409L);
        TStagedChangelogWrite wire = new TStagedChangelogWrite().setWriteTxnId(73)
                .setDbId(job.getDbId()).setTableId(job.getTableId()).setSchemaVersion(job.getSchemaVersion())
                .setJobId(job.getJobId()).setSourcePeriodId(job.getSourcePeriodId())
                .setTargetPeriodId(job.getTargetPeriodId()).setSourceIndexId(placement.getSourceIndexId())
                .setCompanionIndexId(placement.getIndexId()).setMapping(placement.getMapping().toThrift());
        ChangelogWritePlan.CommitCheck check = env.getGlobalTransactionMgr().inspectChangelogCommits(job);
        ChangelogWritePlan.Probe probe = Mockito.mock(ChangelogWritePlan.Probe.class);
        Mockito.when(probe.toThrift()).thenReturn(wire);
        Mockito.when(probe.getTargets()).thenReturn(Map.of(409L, pair));
        Mockito.when(check.getProbes()).thenReturn(Map.of(73L, probe));
        Mockito.when(check.getPendingWrites()).thenReturn(Map.of(73L, ChangelogWritePlan.Status.BE_UNVERIFIED));
        Mockito.when(env.getGlobalTransactionMgr().recheckChangelogCommits(table, check))
                .thenReturn(ChangelogWritePlan.CommitStatus.PENDING_WRITES);
        AtomicLong reads = new AtomicLong();
        ChangelogStagedSchema.PairSender endpoint = new ChangelogStagedSchema.PairSender() {
            @Override
            public TStatus send(long id, TChangelogPairRequest op) {
                throw new AssertionError("Source inspection must never use a tablet mutation request");
            }

            @Override
            public TChangelogInspectResult inspect(TChangelogInspectRequest request) throws TException {
                Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
                Assertions.assertEquals(409, request.getBaseReplicaId());
                Assertions.assertEquals(pair.getBackendId(), request.getBackendId());
                Assertions.assertEquals(pair.getCompanionId(), request.getCompanionTabletId());
                Assertions.assertEquals(pair.getPathHash(), request.getPathHash());
                Assertions.assertEquals(40, request.getStartVersion());
                Assertions.assertEquals(wire, request.getPlan());
                long pass = reads.incrementAndGet();
                if (pass == 2) {
                    throw new TException("lost source response");
                }
                if (pass == 3) {
                    request.getPlan().setJobId(-1);
                }
                if (pass == 4) {
                    Mockito.when(env.isMaster()).thenReturn(false);
                }
                return sourceReply(request);
            }
        };
        ChangelogPreparation.CatchUpPass pass = ChangelogPreparation.resume(env, table, endpoint);
        Assertions.assertEquals(1, pass.observedSources);
        Assertions.assertEquals(1, pass.unverifiedTransactions);
        Assertions.assertEquals(ChangelogWritePlan.CommitStatus.PENDING_WRITES, pass.commitStatus);
        Assertions.assertEquals(0, ChangelogPreparation.resume(env, table, endpoint).observedSources);
        Assertions.assertEquals(0, ChangelogPreparation.resume(env, table, endpoint).observedSources);
        Assertions.assertNull(ChangelogPreparation.resume(env, table, endpoint));
        Assertions.assertEquals(4, reads.get());
        Assertions.assertFalse(table.hasChangelog());
        Assertions.assertSame(job, table.getChangelogSwitchIntent());
        Assertions.assertEquals(3, journal.size());
    }

    @Test
    void partialReceiptCannotCoverAnotherReplicaAndOldLeaderDropsItsReceipts() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        ChangelogPreparation.begin(env, db, table, plan);
        ChangelogPreparation.resume(env, table, (be, op) -> new TStatus(TStatusCode.OK));
        for (long id : List.of(4L, 5L)) {
            commitBase(table, id, id * 10 + 1);
            table.getPartition(id).setVisibleVersionAndTime(id * 10 + 1, 123457);
        }
        ChangelogPreparation.CatchUpPass partial = ChangelogPreparation.resume(env, table, (be, op) ->
                new TStatus(op.getBaseReplicaId() == 409 ? TStatusCode.INTERNAL_ERROR : TStatusCode.OK));
        Assertions.assertEquals(4, partial.requested);
        Assertions.assertEquals(3, partial.acknowledged);
        Assertions.assertEquals(Map.of(5L, 51L), partial.confirmedVersions);
        Assertions.assertEquals(ChangelogWritePlan.CommitStatus.BE_UNVERIFIED, partial.commitStatus);
        AtomicLong attempts = new AtomicLong();
        Assertions.assertNull(ChangelogPreparation.resume(env, table, (be, op) -> {
            attempts.incrementAndGet();
            Mockito.when(env.isMaster()).thenReturn(false);
            return new TStatus(TStatusCode.OK);
        }));
        Assertions.assertEquals(1, attempts.get());
        Assertions.assertEquals(3, journal.size());
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void irreversibleVerificationOverflowCancelsOnlyTheSwitchAndRetriesCleanup() throws Exception {
        verifyOverflowCleanup(4137, 4146);
        // The busiest partition alone would overestimate the cost. Count both
        // partitions exactly before cancelling a switch with a skewed history.
        verifyOverflowCleanup(4138, 4145);
    }

    private void verifyOverflowCleanup(long first, long second) throws Exception {
        EventPass pass = new EventPass();
        // The durable prefix ends at 41 and 50. Both partitions have two replicas.
        // Exactly 16384 mandatory observations must still allow ordinary paging.
        commitBase(pass.table, 4, first);
        commitBase(pass.table, 5, second);
        pass.table.getPartition(4).setVisibleVersionAndTime(first, 123471);
        pass.table.getPartition(5).setVisibleVersionAndTime(second, 123472);
        pass.run(0);
        Assertions.assertEquals(2, pass.prefixes);
        Assertions.assertSame(pass.job, pass.table.getChangelogSwitchIntent());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job).activation);

        // The next commit already makes the minimum full verification too large.
        // Its publication need not wait for the cancellation or its missing reply.
        commitBase(pass.table, 5, second + 1);
        Map<Long, TChangelogPairRequest> sent = new HashMap<>();
        pass.recovery.schedule(pass.env, Runnable::run, (backend, request) -> {
            Assertions.assertEquals(TChangelogPairAction.CANCEL, request.getAction());
            Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, pass.journal.get(3).getState());
            Assertions.assertEquals("VERIFICATION_LIMIT", pass.journal.get(3).getCancelReason().name());
            Assertions.assertNull(sent.put(request.getBaseReplicaId(), request.deepCopy()));
            if (sent.size() == 1) {
                Assertions.assertFalse(pass.table.isWriteLockHeldByCurrentThread());
                Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                try {
                    pass.table.getPartition(5).setVisibleVersionAndTime(second + 1, 123473);
                    commitBase(pass.table, 4, first + 1);
                    pass.table.getPartition(4).setVisibleVersionAndTime(first + 1, 123474);
                } finally {
                    pass.table.writeUnlock();
                }
                throw new TException("lost cancellation reply");
            }
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(4, pass.journal.size());
        Assertions.assertEquals(pass.job.getPlacement().getPairs().keySet(), sent.keySet());
        Assertions.assertFalse(pass.table.getChangelogSwitchIntent().isReleased());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job));
        Assertions.assertFalse(pass.table.hasChangelog());
        Assertions.assertEquals(first + 1, pass.table.getPartition(4).getVisibleVersion());
        Assertions.assertEquals(second + 1, pass.table.getPartition(5).getVisibleVersion());

        OlapTable restored = existingTable();
        Env leader = journalLeader(restored, pass.journal);
        for (var entry : pass.journal) {
            leader.replayChangelogSwitchIntent(reload(entry));
        }
        ChangelogPreparation.resume(leader, restored, (backend, request) -> {
            Assertions.assertEquals(sent.remove(request.getBaseReplicaId()), request);
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertTrue(sent.isEmpty());
        Assertions.assertEquals(5, pass.journal.size());
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, pass.journal.get(4).getState());
        Assertions.assertEquals("VERIFICATION_LIMIT", pass.journal.get(4).getCancelReason().name());
        Assertions.assertEquals(pass.job.getFrozenCut(), pass.journal.get(4).getFrozenCut());
        Assertions.assertFalse(restored.hasChangelog());
    }

    @Test
    void timeoutAfterDeferredVerificationKeepsWritersAndRetriesEveryCancellation() throws Exception {
        EventPass pass = completedTwoPages();
        collectingWriter(pass);
        pass.run(0, ChangelogWritePlan.CommitStatus.PENDING_WRITES);
        pass.run(0, ChangelogWritePlan.CommitStatus.PENDING_WRITES);
        Assertions.assertTrue(pass.calls.isEmpty());
        var held = pass.recovery.lastObservation(pass.job);
        Assertions.assertTrue(held.cursor.isComplete());
        Assertions.assertNull(held.prepareActivation());
        long deadline = pass.job.getCreateTimeMs() + pass.job.getTimeoutSeconds() * 1000L;
        Map<Long, TChangelogPairRequest> sent = new HashMap<>();
        ChangelogPreparation.resumeAt(pass.env, pass.table, (backend, request) -> {
            Assertions.assertEquals(TChangelogPairAction.CANCEL, request.getAction());
            Assertions.assertEquals(ChangelogSwitchInfo.CancelReason.TIMEOUT, pass.journal.get(3).getCancelReason());
            Assertions.assertNull(sent.put(request.getBaseReplicaId(), request.deepCopy()));
            if (sent.size() == 1) {
                Assertions.assertFalse(pass.table.isWriteLockHeldByCurrentThread());
                Assertions.assertTrue(pass.table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                try {
                    commitBase(pass.table, 4, 172);
                    pass.table.getPartition(4).setVisibleVersionAndTime(172, 123471);
                } finally {
                    pass.table.writeUnlock();
                }
                throw new TException("lost cancellation reply during write");
            }
            return new TStatus(TStatusCode.OK);
        }, deadline);
        Assertions.assertEquals(pass.job.getPlacement().getPairs().keySet(), sent.keySet());
        Assertions.assertEquals(4, sent.size());
        Assertions.assertEquals(4, pass.journal.size());
        Assertions.assertFalse(pass.table.getChangelogSwitchIntent().isReleased());
        Assertions.assertFalse(pass.table.hasChangelog());
        Assertions.assertEquals(172, pass.table.getPartition(4).getVisibleVersion());

        // The recovery worker still has its previous scheduling hint when it sees CANCELLED.
        pass.recovery.schedule(pass.env, Runnable::run, (backend, request) -> {
            Assertions.assertEquals(sent.remove(request.getBaseReplicaId()), request);
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertTrue(sent.isEmpty());
        Assertions.assertNull(pass.recovery.lastObservation(pass.job));
        Assertions.assertEquals(5, pass.journal.size());
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, pass.journal.get(4).getState());
        Assertions.assertEquals(pass.job.getFrozenCut(), pass.journal.get(4).getFrozenCut());
        Assertions.assertEquals(172, pass.table.getPartition(4).getVisibleVersion());
        Assertions.assertEquals(172, pass.table.getPartition(4).getCommittedVersion());
        Assertions.assertFalse(pass.table.hasChangelog());
    }

    @Test
    void timeoutCancelsOnlyTheUnpublishedSwitchAndKeepsCleaningAcrossRestart() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        ChangelogSwitchInfo initial = ChangelogPreparation.begin(env, db, table, plan);
        ChangelogPreparation.resume(env, table, (be, op) -> new TStatus(TStatusCode.OK));
        ChangelogSwitchInfo job = journal.get(1);
        Assertions.assertTrue(job.getTimeoutSeconds() > 0);
        long deadline = initial.getCreateTimeMs() + initial.getTimeoutSeconds() * 1000L;
        Assertions.assertFalse(job.expiredAt(deadline - 1));
        Assertions.assertTrue(job.expiredAt(deadline));
        commitBase(table, 4, 42);
        table.getPartition(4).setVisibleVersionAndTime(42, 123457);
        ChangelogPreparation.resumeAt(env, table, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CATCH_UP, op.getAction());
            return new TStatus(TStatusCode.INTERNAL_ERROR);
        }, deadline - 1);
        ChangelogPreparation.resumeAt(env, table, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            Assertions.assertEquals(ChangelogSwitchInfo.CancelReason.TIMEOUT, journal.get(3).getCancelReason());
            throw new TException("offline during cleanup");
        }, deadline);
        Assertions.assertFalse(table.getChangelogSwitchIntent().isReleased());
        Assertions.assertEquals(42, table.getPartition(4).getVisibleVersion());
        Assertions.assertFalse(table.hasChangelog());
        OlapTable restored = existingTable();
        Env successor = journalLeader(restored, journal);
        for (ChangelogSwitchInfo entry : journal) {
            successor.replayChangelogSwitchIntent(entry);
        }
        AtomicLong cancels = new AtomicLong();
        ChangelogPreparation.resumeAt(successor, restored, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            cancels.incrementAndGet();
            return new TStatus(TStatusCode.OK);
        }, deadline + 10000);
        Assertions.assertEquals(4, cancels.get());
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, journal.get(4).getState());
        Assertions.assertEquals(ChangelogSwitchInfo.CancelReason.TIMEOUT, journal.get(4).getCancelReason());
        Assertions.assertEquals(journal.get(2).getFrozenCut(), journal.get(4).getFrozenCut());
        Assertions.assertFalse(restored.hasChangelog());
    }

    private ChangelogSwitchInfo startCleanupJob(Env env, OlapTable table) throws Exception {
        return ChangelogPreparation.begin(env, env.getInternalCatalog().getDbNullable(1L), table,
                ChangelogAlterPlan.analyze("t", new ChangelogConfig(), Map.of("changelog.enable", "true")));
    }

    private void recycleForCleanup(Env env, OlapTable table) throws Exception {
        Database db = env.getInternalCatalog().getDbNullable(1L);
        Mockito.when(db.getTableNullable(2L)).thenReturn(null);
        Mockito.when(db.getTables()).thenReturn(List.of());
        Mockito.when(db.getTableOrMetaException(2L, Table.TableType.OLAP))
                .thenThrow(new MetaNotFoundException("dropped"));
        table.markDropped();
        Assertions.assertTrue(env.getRecycleBin().recycleTable(1L, table, true, true, 0));
        InternalCatalog catalog = env.getInternalCatalog();
        Mockito.doCallRealMethod().when(catalog).beforeEraseTable(1L, table, false);
    }

    @Test
    void droppedTableRetriesFrozenPairsAfterLeaderReplayBeforeErase() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        recycleForCleanup(env, table);
        Assertions.assertThrows(DdlException.class,
                () -> env.getInternalCatalog().beforeEraseTable(1L, table, false));
        List<Long> calls = new ArrayList<>();
        new ChangelogPreparation.Recovery().schedule(env, Runnable::run, (be, op) -> {
            Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, journal.get(1).getState());
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
            calls.add(op.getBaseReplicaId());
            return calls.size() == 1 ? null : new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(4, calls.size());
        Assertions.assertEquals(2, journal.size());
        Assertions.assertThrows(DdlException.class,
                () -> env.getInternalCatalog().beforeEraseTable(1L, table, false));

        OlapTable restored = existingTable();
        Env next = journalLeader(restored, journal);
        next.replayChangelogSwitchIntent(reload(journal.get(0)));
        recycleForCleanup(next, restored);
        next.replayChangelogSwitchIntent(reload(journal.get(1)));
        calls.clear();
        ChangelogPreparation.Recovery recovery = new ChangelogPreparation.Recovery();
        recovery.schedule(next, Runnable::run, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            Assertions.assertEquals(job.getJobId(), op.getJobId());
            var pair = job.getPlacement().getPairs().get(op.getBaseReplicaId());
            Assertions.assertEquals(pair.getBackendId(), be);
            Assertions.assertEquals(pair.getPathHash(), op.getPathHash());
            Assertions.assertEquals(pair.getCompanionId(), op.getCompanion().getTabletId());
            calls.add(op.getBaseReplicaId());
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(job.getPlacement().getPairs().keySet(), calls.stream().collect(Collectors.toSet()));
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, journal.get(2).getState());
        next.getInternalCatalog().beforeEraseTable(1L, restored, false);
        recovery.schedule(next, Runnable::run, (be, op) -> Assertions.fail("already cleaned"));
    }

    private Database recycleDatabaseForCleanup(Env env, OlapTable table, boolean replay, Set<Long> members)
            throws Exception {
        recycleForCleanup(env, table);
        return dropDatabaseAfterTable(env, replay, true, Set.of("t"), members);
    }

    private Database dropDatabaseAfterTable(Env env, boolean replay, boolean force, Set<String> names,
            Set<Long> members) throws Exception {
        InternalCatalog catalog = env.getInternalCatalog();
        Database original = catalog.getDbNullable(1L);
        Mockito.when(original.getTableNullable(2L)).thenReturn(null);
        Mockito.when(original.getTables()).thenReturn(List.of());
        Mockito.doThrow(new MetaNotFoundException("dropped")).when(original)
                .getTableOrMetaException(2L, Table.TableType.OLAP);
        Mockito.when(original.getFullName()).thenReturn("orders");
        Mockito.when(original.getTableIds()).thenReturn(List.of());
        Mockito.when(original.isDropped()).thenReturn(true);
        // A regression must fail before an instant erase could touch the process-wide Env.
        Mockito.when(original.getFunctions()).thenAnswer(call -> Assertions.fail("erased original DB"));
        Assertions.assertTrue(env.getRecycleBin().recycleDatabase(original, names, members,
                replay, force, force ? 0L : 150L));
        Mockito.when(catalog.getDbNullable(1L)).thenReturn(null);
        Mockito.when(catalog.getDbOrMetaException(1L)).thenThrow(new MetaNotFoundException("dropped DB"));
        Database replacement = Mockito.mock(Database.class);
        Mockito.when(replacement.getId()).thenReturn(99L);
        Mockito.when(replacement.getFullName()).thenReturn("orders");
        Mockito.when(catalog.getDbNullable("orders")).thenReturn(replacement);
        Mockito.when(catalog.getDbNullable(99L)).thenReturn(replacement);
        Mockito.when(catalog.getDbIds()).thenReturn(List.of(99L));
        return original;
    }

    private void dropBeforeDatabase(Env env, OlapTable table, boolean replay, boolean force, EditLog log)
            throws Exception {
        InternalCatalog catalog = env.getInternalCatalog();
        Database db = catalog.getDbNullable(1L);
        Mockito.when(db.getFullName()).thenReturn("orders");
        Mockito.when(db.writeLockIfExist()).thenReturn(true);
        Mockito.when(db.getTableOrMetaException(2L)).thenReturn(table);
        Mockito.doAnswer(call -> {
            table.markDropped();
            return null;
        }).when(db).unregisterTable(2L);
        Mockito.doCallRealMethod().when(catalog).unprotectDropTable(Mockito.eq(db), Mockito.same(table),
                Mockito.eq(force), Mockito.eq(replay), Mockito.anyLong());
        Env services = Mockito.mock(Env.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(services.getEditLog()).thenReturn(log);
        CatalogRecycleBin bin = env.getRecycleBin();
        try (var current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentEnv).thenReturn(services);
            current.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            current.when(Env::getCurrentRecycleBin).thenReturn(bin);
            if (replay) {
                Mockito.doCallRealMethod().when(catalog).replayDropTable(db, 2L, force, force ? 0L : 101L);
                catalog.replayDropTable(db, 2L, force, force ? 0L : 101L);
            } else {
                Mockito.doCallRealMethod().when(catalog).dropTableWithoutCheck(db, table, false, force);
                catalog.dropTableWithoutCheck(db, table, false, force);
                Mockito.verify(log).logDropTable(Mockito.argThat(info -> info.getDbId() == 1L
                        && info.getTableId() == 2L && info.isForceDrop() == force
                        && info.getRecycleTime().equals(bin.getRecycleTimeById(2L))));
            }
        }
        Assertions.assertSame(table, bin.getRecycledTable(1L, 2L));
    }

    @Test
    void standaloneDropSurvivesImageAndRetriesAfterDatabaseDrop() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        dropBeforeDatabase(env, table, false, false, Mockito.mock(EditLog.class));
        CatalogRecycleBin bin = env.getRecycleBin();
        ByteArrayOutputStream image = new ByteArrayOutputStream();
        bin.write(new DataOutputStream(image));
        Database db = dropDatabaseAfterTable(env, false, false, Set.of(), Set.of());
        ChangelogPreparation.Recovery recovery = new ChangelogPreparation.Recovery();
        recovery.schedule(env, Runnable::run, (be, op) -> Assertions.fail("DROP DATABASE pending"));
        Assertions.assertEquals(1, journal.size());
        bin.confirmDatabaseDrop(db);
        Assertions.assertSame(table, bin.getRecycledChangelogTable(1L, 2L));
        AtomicLong sent = new AtomicLong();
        recovery.schedule(env, Runnable::run, (be, op) -> {
            Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, journal.get(1).getState());
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            return sent.incrementAndGet() == 1 ? null : new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(4, sent.get());
        Assertions.assertEquals(2, journal.size());
        Assertions.assertThrows(DdlException.class, () -> bin.eraseDatabaseInstantly(1L));

        CatalogRecycleBin restored = CatalogRecycleBin.read(new DataInputStream(
                new ByteArrayInputStream(image.toByteArray())));
        OlapTable copy = (OlapTable) restored.getRecycledTable(1L, 2L);
        Assertions.assertNotSame(table, copy);
        Env next = journalLeader(copy, journal);
        Mockito.when(next.getRecycleBin()).thenReturn(restored);
        dropDatabaseAfterTable(next, true, false, Set.of(), Set.of());
        Assertions.assertSame(copy, restored.getRecycledChangelogTable(1L, 2L));
        next.replayChangelogSwitchIntent(reload(journal.get(1)));
        List<Long> retried = new ArrayList<>();
        new ChangelogPreparation.Recovery().schedule(next, Runnable::run, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            Assertions.assertEquals(job.getJobId(), op.getJobId());
            Assertions.assertFalse(copy.isWriteLockHeldByCurrentThread());
            retried.add(op.getBaseReplicaId());
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(job.getPlacement().getPairs().keySet(), Set.copyOf(retried));
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, journal.get(2).getState());
        env.replayChangelogSwitchIntent(reload(journal.get(2)));
        CatalogRecycleBin.checkChangelogTableErasure(table);
        CatalogRecycleBin.checkChangelogTableErasure(copy);
        try (var current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentEnv).thenReturn(next);
            restored.replayEraseTable(2L);
        }
        Assertions.assertTrue(restored.isRecycleDatabase(1L));
        Assertions.assertNull(restored.getRecycledChangelogTable(1L, 2L));
        new ChangelogPreparation.Recovery().schedule(next, Runnable::run,
                (be, op) -> Assertions.fail("erased receipt"));
        Mockito.verify(next.getInternalCatalog(), Mockito.never()).getDbNullable("orders");
    }

    @Test
    void failedDropJournalCannotAuthorizeCleanup() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        startCleanupJob(env, table);
        EditLog log = Mockito.mock(EditLog.class);
        IllegalStateException failed = new IllegalStateException("DROP not committed");
        Mockito.doThrow(failed).when(log).logDropTable(Mockito.any());
        Assertions.assertSame(failed, Assertions.assertThrows(IllegalStateException.class,
                () -> dropBeforeDatabase(env, table, false, true, log)));
        CatalogRecycleBin bin = env.getRecycleBin();
        Assertions.assertSame(table, bin.getRecycledTable(1L, 2L));
        dropDatabaseAfterTable(env, true, false, Set.of("t"), Set.of(7L));
        Assertions.assertNull(bin.getRecycledChangelogTable(1L, 2L));
        new ChangelogPreparation.Recovery().schedule(env, Runnable::run,
                (be, op) -> Assertions.fail("unconfirmed table drop"));
        Assertions.assertEquals(1, journal.size());
        Assertions.assertThrows(DdlException.class, () -> bin.eraseDatabaseInstantly(1L));
    }

    @Test
    void replayMustDropTheRegisteredInstanceToConfirmTheReceipt() throws Exception {
        OlapTable table = existingTable();
        Env env = journalLeader(table, new ArrayList<>());
        startCleanupJob(env, table);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        OlapTable replacement = existingTable();
        Mockito.when(db.getTableNullable(2L)).thenReturn(replacement);
        dropBeforeDatabase(env, table, true, false, Mockito.mock(EditLog.class));
        dropDatabaseAfterTable(env, true, false, Set.of(), Set.of());
        Assertions.assertNull(env.getRecycleBin().getRecycledChangelogTable(1L, 2L));
        Assertions.assertThrows(DdlException.class, () -> env.getRecycleBin().eraseDatabaseInstantly(1L));
    }

    @Test
    void standaloneDropReceiptBindsExactEntryObjectAndJournalTime() throws Exception {
        OlapTable table = existingTable();
        Env env = journalLeader(table, new ArrayList<>());
        startCleanupJob(env, table);
        CatalogRecycleBin bin = env.getRecycleBin();
        table.markDropped();
        Assertions.assertTrue(bin.recycleTable(1L, table, true, false, 101L));
        var old = bin.getTableDropReceipt(1L, table);
        Assertions.assertNotNull(old);
        bin.confirmTableDrop(old, table, 1L, 2L, false, 101L);
        try (var current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            bin.replayEraseTable(2L);
        }
        Assertions.assertNull(bin.getRecycledTable(1L, 2L));
        Assertions.assertNull(bin.getRecycleTimeById(2L));
        Assertions.assertTrue(bin.recycleTable(1L, table, true, false, 101L));
        var fresh = bin.getTableDropReceipt(1L, table);
        Assertions.assertNotNull(fresh);
        Assertions.assertNotSame(old, fresh);
        // Even a matching replay cannot adopt a duplicate entry for this same table instance.
        table.unmarkDropped();
        dropBeforeDatabase(env, table, true, false, Mockito.mock(EditLog.class));
        OlapTable other = existingTable();
        other.markDropped();
        Assertions.assertNull(bin.getTableDropReceipt(1L, other));
        Assertions.assertNull(bin.getTableDropReceipt(99L, table));
        bin.confirmTableDrop(old, table, 1L, 2L, false, 101L);
        bin.confirmTableDrop(fresh, other, 1L, 2L, false, 101L);
        bin.confirmTableDrop(fresh, table, 99L, 2L, false, 101L);
        bin.confirmTableDrop(fresh, table, 1L, 2L, false, 102L);
        bin.confirmTableDrop(fresh, table, 1L, 2L, true, 101L);
        dropDatabaseAfterTable(env, true, false, Set.of(), Set.of());
        Assertions.assertNull(bin.getRecycledChangelogTable(1L, 2L));
        Assertions.assertThrows(DdlException.class, () -> bin.eraseDatabaseInstantly(1L));
    }

    @Test
    void replayedStandaloneDropSurvivesNameCapsWithoutJoiningDatabaseRecovery() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        env.recordChangelogSwitchIntent(job.cancelled());
        dropBeforeDatabase(env, table, true, true, Mockito.mock(EditLog.class));
        CatalogRecycleBin bin = env.getRecycleBin();
        OlapTable newer = Mockito.mock(OlapTable.class);
        Mockito.when(newer.getId()).thenReturn(7L);
        Mockito.when(newer.getName()).thenReturn("t");
        Mockito.when(newer.getType()).thenReturn(Table.TableType.OLAP);
        Mockito.when(newer.tryReadLock(0, TimeUnit.MILLISECONDS)).thenReturn(true);
        Assertions.assertTrue(bin.recycleTable(1L, newer, true, false, 200L));
        Database original = dropDatabaseAfterTable(env, true, false, Set.of("t"), Set.of(7L));
        InternalCatalog catalog = env.getInternalCatalog();
        Database replacement = catalog.getDbNullable(99L);
        Assertions.assertTrue(bin.recycleDatabase(replacement, Set.of(), Set.of(), true, false, 300L));
        Assertions.assertNull(bin.getRecycledChangelogTable(99L, 2L));
        Mockito.doCallRealMethod().when(catalog).beforeEraseTable(1L, table, false);
        var tableCap = CatalogRecycleBin.class.getDeclaredMethod("eraseTableWithSameName", long.class,
                String.class, long.class, int.class, List.class);
        var dbCap = CatalogRecycleBin.class.getDeclaredMethod("eraseDatabaseWithSameName", String.class,
                long.class, int.class, List.class);
        tableCap.setAccessible(true);
        dbCap.setAccessible(true);
        try (var current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            current.when(Env::getCurrentEnv).thenReturn(env);
            tableCap.invoke(bin, 1L, "t", Long.MAX_VALUE, 1, new ArrayList<>(List.of(2L, 7L)));
            dbCap.invoke(bin, "orders", Long.MAX_VALUE, 1, new ArrayList<>(List.of(1L, 99L)));
        }
        Mockito.verify(catalog).beforeEraseTable(1L, table, false);
        bin.setRecycleTimeByIdForReplay(2L, 123L);
        Assertions.assertNull(bin.getRecycledChangelogTable(1L, 2L));
        bin.setRecycleTimeByIdForReplay(2L, 0L);
        Assertions.assertSame(table, bin.getRecycledChangelogTable(1L, 2L));
        Assertions.assertSame(newer, bin.getRecycledChangelogTable(1L, 7L));
        Assertions.assertSame(original, bin.recoverDatabase("orders", 1L));
        Mockito.verify(original).registerTable(newer);
        Mockito.verify(original, Mockito.never()).registerTable(table);
        Assertions.assertNull(bin.getRecycledChangelogTable(1L, 2L));
        Assertions.assertNull(bin.getRecycledTable(1L, 7L));
        Assertions.assertSame(table, bin.getRecycledTable(1L, 2L));
        Mockito.when(original.isDropped()).thenReturn(false);
        Mockito.when(original.getTables()).thenReturn(List.of(newer));
        Mockito.when(original.getTableNullable(7L)).thenReturn(newer);
        Mockito.when(catalog.getDbNullable(1L)).thenReturn(original);
        Mockito.doReturn(original).when(catalog).getDbOrMetaException(1L);
        Mockito.when(catalog.getDbIds()).thenReturn(List.of(1L));
        new ChangelogPreparation.Recovery().schedule(env, Runnable::run, (be, op) -> {
            Assertions.assertEquals(job.getJobId(), op.getJobId());
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, journal.get(2).getState());
        catalog.beforeEraseTable(1L, table, false);
        Mockito.verify(catalog, Mockito.never()).getDbNullable("orders");
    }

    @Test
    void droppedDatabaseWaitsForItsOwnJournalThenRetriesAfterLeaderReplay() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        Database original = recycleDatabaseForCleanup(env, table, false, Set.of(2L));
        CatalogRecycleBin bin = env.getRecycleBin();
        ChangelogPreparation.Recovery recovery = new ChangelogPreparation.Recovery();
        bin.confirmDatabaseDrop(new Database(1L, "orders"));
        recovery.schedule(env, Runnable::run, (be, op) -> Assertions.fail("unconfirmed DROP DATABASE"));
        Assertions.assertEquals(1, journal.size());
        Assertions.assertThrows(DdlException.class, () -> bin.eraseDatabaseInstantly(1L));
        Assertions.assertTrue(bin.isRecycleDatabase(1L));
        bin.confirmDatabaseDrop(original);
        List<Long> sent = new ArrayList<>();
        recovery.schedule(env, Runnable::run, (be, op) -> {
            Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, journal.get(1).getState());
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            Assertions.assertEquals(job.getJobId(), op.getJobId());
            sent.add(op.getBaseReplicaId());
            if (sent.size() == 1) {
                // A different thread can take the table write lock during the RPC.
                CompletableFuture.runAsync(() -> {
                    Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
                    table.writeUnlock();
                }).orTimeout(5, TimeUnit.SECONDS).join();
                throw new TException("reply lost");
            }
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(4, sent.size());
        Assertions.assertEquals(2, journal.size());
        Assertions.assertThrows(DdlException.class, () -> bin.eraseDatabaseInstantly(1L));
        Assertions.assertSame(table, bin.getRecycledChangelogTable(1L, 2L));
        Assertions.assertNotNull(bin.getRecycleTimeById(1L));

        OlapTable copy = existingTable();
        Env leader = journalLeader(copy, journal);
        leader.replayChangelogSwitchIntent(reload(journal.get(0)));
        recycleDatabaseForCleanup(leader, copy, true, Set.of(2L));
        leader.replayChangelogSwitchIntent(reload(journal.get(1)));
        sent.clear();
        new ChangelogPreparation.Recovery().schedule(leader, Runnable::run, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            Assertions.assertEquals(job.getJobId(), op.getJobId());
            var pair = job.getPlacement().getPairs().get(op.getBaseReplicaId());
            Assertions.assertEquals(pair.getBackendId(), be);
            Assertions.assertEquals(pair.getPathHash(), op.getPathHash());
            Assertions.assertEquals(pair.getCompanionId(), op.getCompanion().getTabletId());
            sent.add(op.getBaseReplicaId());
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(job.getPlacement().getPairs().keySet(), Set.copyOf(sent));
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, journal.get(2).getState());
        env.replayChangelogSwitchIntent(reload(journal.get(2)));
        Assertions.assertTrue(table.getChangelogSwitchIntent().isReleased());
        Assertions.assertTrue(copy.getChangelogSwitchIntent().isReleased());
        Mockito.verify(leader.getInternalCatalog(), Mockito.never()).getDbNullable("orders");
    }

    @Test
    void droppedDatabaseRejectsWrongMembershipAndSameNameReplacement() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        env.recordChangelogSwitchIntent(job.cancelled());
        recycleDatabaseForCleanup(env, table, true, Set.of(7L));
        Assertions.assertNull(env.getRecycleBin().getRecycledChangelogTable(1L, 2L));
        Assertions.assertNull(env.getRecycleBin().getRecycledChangelogTable(99L, 2L));
        new ChangelogPreparation.Recovery().schedule(env, Runnable::run,
                (be, op) -> Assertions.fail("table name alone is insufficient"));
        Assertions.assertThrows(MetaNotFoundException.class,
                () -> env.replayChangelogSwitchIntent(journal.get(1).cleaned()));
        Assertions.assertThrows(DdlException.class, () -> env.getRecycleBin().eraseDatabaseInstantly(1L));
        Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, table.getChangelogSwitchIntent().getState());
        Assertions.assertEquals(2, journal.size());
    }

    @Test
    void alreadyCancelledDatabaseDropRejectsOtherJobAndOldTermReceipts() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        env.recordChangelogSwitchIntent(job.cancelled());
        ChangelogSwitchInfo current = table.getChangelogSwitchIntent();
        recycleDatabaseForCleanup(env, table, true, Set.of(2L));
        ChangelogSwitchInfo other = new ChangelogSwitchInfo(1L, 2L, job.getJobId() + 1, 0, 7,
                job.getPartitionVersions(), table.getChangelogConfig(), job.getTarget())
                .withPlacement(job.getPlacement());
        env.replayChangelogSwitchIntent(other.cancelled().cleaned());
        Assertions.assertSame(current, table.getChangelogSwitchIntent());
        Assertions.assertThrows(MetaNotFoundException.class, () -> env.replayChangelogSwitchIntent(other));
        ChangelogPreparation.Recovery recovery = new ChangelogPreparation.Recovery();
        AtomicLong sent = new AtomicLong();
        recovery.schedule(env, Runnable::run, (be, op) -> {
            if (sent.incrementAndGet() == 4) {
                Mockito.when(env.getEpoch()).thenReturn(2L);
            }
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(4, sent.get());
        Assertions.assertSame(current, table.getChangelogSwitchIntent());
        recovery.schedule(env, Runnable::run, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            Assertions.assertEquals(job.getJobId(), op.getJobId());
            sent.incrementAndGet();
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(8, sent.get());
        Assertions.assertEquals(3, journal.size());
        Assertions.assertTrue(table.getChangelogSwitchIntent().isReleased());
    }

    @Test
    void droppedPartitionStillRequiresEveryOriginalReceiptInOneEpoch() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        table.writeLock();
        try {
            table.getPartitionInfo().setDataProperty(4L, new DataProperty(TStorageMedium.HDD));
            table.getPartitionInfo().setIsInMemory(4L, false);
            Assertions.assertNotNull(table.dropPartitionAndReserveTablet("p4"));
        } finally {
            table.writeUnlock();
        }
        List<Long> calls = new ArrayList<>();
        ChangelogPreparation.Recovery recovery = new ChangelogPreparation.Recovery();
        recovery.schedule(env, Runnable::run, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            calls.add(op.getBaseReplicaId());
            if (calls.size() == 4) {
                Mockito.when(env.getEpoch()).thenReturn(2L);
            }
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(4, calls.size());
        Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, table.getChangelogSwitchIntent().getState());
        calls.clear();
        recovery.schedule(env, Runnable::run, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            calls.add(op.getBaseReplicaId());
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(job.getPlacement().getPairs().keySet(), calls.stream().collect(Collectors.toSet()));
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, table.getChangelogSwitchIntent().getState());
    }

    @SuppressWarnings("unchecked")
    private GenericPool<BackendService.Client> pairPool(Env env, ChangelogStagedSchema.PairSender reply)
            throws Exception {
        SystemInfoService cluster = Mockito.mock(SystemInfoService.class);
        Mockito.when(env.getClusterInfo()).thenReturn(cluster);
        ImmutableMap<Long, Backend> nodes = ImmutableMap.of(9L, cleanupBackend(9L, 11L), 10L, cleanupBackend(10L, 12L));
        Mockito.when(cluster.getAllBackendsByAllCluster()).thenReturn(nodes);
        GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        for (Backend node : nodes.values()) {
            Mockito.when(cluster.getBackend(node.getId())).thenReturn(node);
            BackendService.Client client = Mockito.mock(BackendService.Client.class);
            TNetworkAddress address = new TNetworkAddress(node.getHost(), node.getBePort());
            Mockito.when(pool.borrowObject(address)).thenReturn(client);
            Mockito.when(client.switchChangelogPair(Mockito.any())).thenAnswer(call ->
                    reply.send(node.getId(), acknowledge(node, call.getArgument(0))));
        }
        return pool;
    }

    @Test
    void installedCancellationWakesIdleRecoveryInSameEpoch() throws Exception {
        checkCancellationHandoff(false);
    }

    @Test
    void replayedCancellationWakesIdleRecoveryInSameEpoch() throws Exception {
        checkCancellationHandoff(true);
    }

    private void checkCancellationHandoff(boolean replay) throws Exception {
        OlapTable source = existingTable();
        Env producer = journalLeader(source, new ArrayList<>());
        ChangelogSwitchInfo job = startCleanupJob(producer, source);
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        SchemaChangeHandler handler = new SchemaChangeHandler();
        Mockito.when(env.getSchemaChangeHandler()).thenReturn(handler);
        handler.scheduleChangelogRecovery(env, Runnable::run,
                pairPool(env, (be, op) -> Assertions.fail("initial discovery")));
        env.replayChangelogSwitchIntent(reload(job));
        var cancelled = reload(job.cancelled());
        if (replay) {
            env.replayChangelogSwitchIntent(cancelled);
        } else {
            env.recordChangelogSwitchIntent(cancelled);
        }
        int initial = replay ? 0 : 1;
        Assertions.assertEquals(initial, journal.size());
        Assertions.assertSame(cancelled, table.getChangelogSwitchIntent());
        List<Long> sent = new ArrayList<>();
        var pool = pairPool(env, (be, op) -> {
            Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
            Assertions.assertSame(cancelled, table.getChangelogSwitchIntent());
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            Assertions.assertEquals(job.getJobId(), op.getJobId());
            var pair = job.getPlacement().getPairs().get(op.getBaseReplicaId());
            Assertions.assertEquals(pair.getBackendId(), be);
            Assertions.assertEquals(pair.getPathHash(), op.getPathHash());
            Assertions.assertEquals(pair.getCompanionId(), op.getCompanion().getTabletId());
            sent.add(op.getBaseReplicaId());
            if (sent.size() == 1) {
                throw new TException("unconfirmed cancel");
            }
            return new TStatus(TStatusCode.OK);
        });
        var keys = job.getPlacement().getPairs().keySet();
        handler.scheduleChangelogRecovery(env, Runnable::run, pool);
        Assertions.assertEquals(keys.size(), sent.size());
        Assertions.assertEquals(keys, Set.copyOf(sent));
        Assertions.assertSame(cancelled, table.getChangelogSwitchIntent());
        Assertions.assertEquals(initial, journal.size());
        handler.scheduleChangelogRecovery(env, Runnable::run, pool);
        Assertions.assertEquals(2 * keys.size(), sent.size());
        Assertions.assertEquals(keys, Set.copyOf(sent.subList(keys.size(), sent.size())));
        Assertions.assertEquals(initial + 1, journal.size());
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, journal.get(initial).getState());
        Assertions.assertTrue(table.getChangelogSwitchIntent().isReleased());
        Assertions.assertFalse(table.hasChangelog());
        Assertions.assertSame(table, env.getInternalCatalog().getDbNullable(1L).getTableNullable(2L));
        Assertions.assertEquals(job.getSourcePeriodId(), table.getChangelogPeriodId());
        env.replayChangelogSwitchIntent(cancelled);
        handler.scheduleChangelogRecovery(env, Runnable::run,
                pairPool(env, (be, op) -> Assertions.fail("stale cancellation")));
        Mockito.verify(env.getInternalCatalog(), Mockito.times(1)).getDbIds();
    }

    private ChangelogSwitchInfo requestPreparation(SchemaChangeHandler handler, Env env, OlapTable table,
            List<ChangelogSwitchInfo> journal) throws Exception {
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        Frontend fe = Mockito.mock(Frontend.class);
        SystemInfoService cluster = env.getClusterInfo();
        Mockito.when(env.getFrontends(null)).thenReturn(List.of(fe));
        Mockito.when(fe.supportsOnlineChangelog()).thenReturn(false, true);
        try (var current = Mockito.mockStatic(Env.class);
                var gates = Mockito.mockStatic(ChangelogAlterPlan.class)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            current.when(Env::getCurrentSystemInfo).thenReturn(cluster);
            // Stub the feature flag only. Exercise the real cluster capability check.
            gates.when(ChangelogAlterPlan::checkCluster).thenCallRealMethod();
            Assertions.assertThrows(AnalysisException.class,
                    () -> handler.requestChangelogPreparation(db, table, plan));
            Assertions.assertTrue(journal.isEmpty());
            var job = handler.requestChangelogPreparation(db, table, plan);
            gates.verify(ChangelogAlterPlan::checkFeatureEnabled, Mockito.times(2));
            return job;
        }
    }

    @Test
    void beginAndAutomaticCancellationUseTheSameHandlerUntilCleaned() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        SchemaChangeHandler handler = new SchemaChangeHandler();
        Mockito.when(env.getSchemaChangeHandler()).thenReturn(handler);
        handler.scheduleChangelogRecovery(env, Runnable::run,
                pairPool(env, (be, op) -> Assertions.fail("initial discovery")));
        ChangelogSwitchInfo job = requestPreparation(handler, env, table, journal);
        AtomicLong prepares = new AtomicLong();
        List<Long> cancels = new ArrayList<>();
        var pool = pairPool(env, (be, op) -> {
            Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
            Assertions.assertEquals(job.getJobId(), op.getJobId());
            var pair = job.getPlacement().getPairs().get(op.getBaseReplicaId());
            Assertions.assertEquals(pair.getBackendId(), be);
            Assertions.assertEquals(pair.getPathHash(), op.getPathHash());
            Assertions.assertEquals(pair.getCompanionId(), op.getCompanion().getTabletId());
            if (op.getAction() == TChangelogPairAction.PREPARE) {
                Assertions.assertEquals(1, journal.size());
                return new TStatus(prepares.incrementAndGet() == 1 ? TStatusCode.OK : TStatusCode.INTERNAL_ERROR);
            }
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, journal.get(1).getState());
            cancels.add(op.getBaseReplicaId());
            if (cancels.size() == 1) {
                throw new TException("lost cancel");
            }
            return new TStatus(TStatusCode.OK);
        });
        handler.scheduleChangelogRecovery(env, Runnable::run, pool);
        Assertions.assertEquals(2L, prepares.get());
        Assertions.assertEquals(2, journal.size());
        var keys = job.getPlacement().getPairs().keySet();
        Assertions.assertEquals(keys.size(), cancels.size());
        Assertions.assertEquals(keys, Set.copyOf(cancels));
        handler.scheduleChangelogRecovery(env, Runnable::run, pool);
        Assertions.assertEquals(2 * keys.size(), cancels.size());
        Assertions.assertEquals(keys, Set.copyOf(cancels.subList(keys.size(), cancels.size())));
        Assertions.assertEquals(3, journal.size());
        Assertions.assertEquals(ChangelogSwitchInfo.State.PREPARING, journal.get(0).getState());
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, journal.get(2).getState());
        Assertions.assertFalse(table.hasChangelog());
        Assertions.assertSame(table, env.getInternalCatalog().getDbNullable(1L).getTableNullable(2L));
        Assertions.assertEquals(job.getSourcePeriodId(), table.getChangelogPeriodId());
        Mockito.verify(env.getInternalCatalog(), Mockito.times(1)).getDbIds();
    }

    @Test
    void newEpochRediscoversCancelledJobAfterEmptyPassAndRegistrationGap() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogPreparation.Recovery recovery = new ChangelogPreparation.Recovery();
        recovery.schedule(env, Runnable::run, (be, op) -> Assertions.fail("empty"));
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        env.recordChangelogSwitchIntent(job.cancelled());
        Mockito.when(env.getEpoch()).thenReturn(2L);
        AtomicLong sent = new AtomicLong();
        recovery.schedule(env, Runnable::run, (be, op) -> {
            sent.incrementAndGet();
            throw new TException("reply lost");
        });
        Assertions.assertEquals(4, sent.get());
        Database db = env.getInternalCatalog().getDbNullable(1L);
        Mockito.when(db.getTableNullable(2L)).thenReturn(null);
        recovery.schedule(env, Runnable::run, (be, op) -> Assertions.fail("only a hint"));
        Assertions.assertEquals(2, journal.size());
        recycleForCleanup(env, table);
        recovery.schedule(env, Runnable::run, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            sent.incrementAndGet();
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(8, sent.get());
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, table.getChangelogSwitchIntent().getState());
    }

    @Test
    void placementLossAfterPreparationCancelsOnlyOriginalDestinations() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        ChangelogPreparation.begin(env, db, table, plan);
        ChangelogPreparation.resume(env, table, (be, op) -> new TStatus(TStatusCode.OK));
        table.getPartition(4).getBaseIndex().getTablet(104).getReplicaByBackendId(9).setPathHash(999);
        AtomicLong calls = new AtomicLong();
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogPreparation.resume(env, table, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            Assertions.assertEquals(300 + be, op.getPathHash());
            calls.incrementAndGet();
            return new TStatus(TStatusCode.OK);
        }));
        Assertions.assertEquals(4, calls.get());
        Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, journal.get(3).getState());
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, journal.get(4).getState());
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void placementFailureSurvivesBusyCancellationEvenIfOriginalPathReturns() throws Exception {
        OlapTable table = Mockito.spy(existingTable());
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        var recovery = new ChangelogPreparation.Recovery();
        var pairs = job.getPlacement().getPairs();
        var replica = table.getPartition(4).getBaseIndex().getTablet(104).getReplicaByBackendId(9);
        long original = replica.getPathHash();
        Map<Long, TChangelogPairRequest> expected = new HashMap<>();
        try (PendingWrite write = new PendingWrite()) {
            // Lose the cancellation reservation after the final placement scan detected the move.
            Mockito.doAnswer(call -> {
                write.begin(table);
                return call.callRealMethod();
            }).doCallRealMethod().when(table).tryWriteLock(0, TimeUnit.MILLISECONDS);
            recovery.schedule(env, Runnable::run, (be, op) -> {
                Assertions.assertEquals(TChangelogPairAction.PREPARE, op.getAction());
                expected.put(op.getBaseReplicaId(), op.deepCopy().setAction(TChangelogPairAction.CANCEL));
                if (expected.size() == pairs.size()) {
                    replica.setPathHash(999);
                }
                return new TStatus(TStatusCode.OK);
            });
            Assertions.assertTrue(table.isWriteLocked());
        }
        Mockito.verify(env).recordChangelogSwitchIntent(Mockito.argThat(info ->
                info.getState() == ChangelogSwitchInfo.State.CANCELLED));
        Assertions.assertEquals(pairs.keySet(), expected.keySet());
        Assertions.assertSame(job, table.getChangelogSwitchIntent());
        Assertions.assertEquals(1, journal.size());

        // A fresh scan would now succeed. Retry the cancellation before any more PREPARE.
        replica.setPathHash(original);
        List<Long> cancelled = new ArrayList<>();
        recovery.schedule(env, Runnable::run, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, journal.get(1).getState());
            Assertions.assertEquals(pairs.get(op.getBaseReplicaId()).getBackendId(), be);
            Assertions.assertEquals(expected.get(op.getBaseReplicaId()), op);
            cancelled.add(op.getBaseReplicaId());
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(pairs.size(), cancelled.size());
        Assertions.assertEquals(pairs.keySet(), Set.copyOf(cancelled));
        Assertions.assertEquals(3, journal.size());
        Assertions.assertEquals(ChangelogSwitchInfo.CancelReason.PREPARATION_FAILED,
                journal.get(1).getCancelReason());
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, journal.get(2).getState());
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void preparedPlacementFailureRetriesCancellationBeforeCatchUpAndCleansAfterReplay() throws Exception {
        QuietPass quiet = new QuietPass();
        OlapTable table = quiet.table;
        var recovery = new ChangelogPreparation.Recovery();
        var replica = table.getPartition(4).getBaseIndex().getTablet(104).getReplicaByBackendId(9);
        long original = replica.getPathHash();
        var pairs = table.getChangelogSwitchIntent().getPlacement().getPairs();
        quiet.missing = replica.getId();
        quiet.mutate = op -> {
            if (quiet.replies.size() == pairs.size()) {
                replica.setPathHash(999);
            }
        };
        try (PendingWrite write = new PendingWrite()) {
            // A writer wins the reservation after the post-RPC scan detects the move.
            Mockito.doAnswer(call -> {
                ChangelogSwitchInfo intent = call.getArgument(0);
                Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, intent.getState());
                write.begin(table);
                return call.callRealMethod();
            }).doCallRealMethod().when(quiet.env).recordChangelogSwitchIntent(Mockito.any());
            recovery.schedule(quiet.env, Runnable::run, quiet);
            Assertions.assertTrue(table.isWriteLocked());
        }
        Assertions.assertEquals(pairs.keySet(), quiet.replies.keySet());
        Assertions.assertEquals(3, quiet.journal.size());
        ChangelogSwitchInfo prepared = table.getChangelogSwitchIntent();
        Assertions.assertEquals(ChangelogSwitchInfo.State.PREPARED, prepared.getState());

        // Restoring the path must not turn the failed attempt back into a catch-up pass.
        replica.setPathHash(original);
        Map<Long, TChangelogPairRequest> sent = new HashMap<>();
        recovery.schedule(quiet.env, Runnable::run, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, quiet.journal.get(3).getState());
            Assertions.assertEquals(pairs.get(op.getBaseReplicaId()).getBackendId(), be);
            Assertions.assertNull(sent.put(op.getBaseReplicaId(), op.deepCopy()));
            if (sent.size() == 1) {
                throw new TException("lost cancellation reply");
            }
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(pairs.keySet(), sent.keySet());
        Assertions.assertEquals(4, quiet.journal.size());
        Assertions.assertEquals(ChangelogSwitchInfo.CancelReason.PREPARATION_FAILED,
                quiet.journal.get(3).getCancelReason());
        Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, table.getChangelogSwitchIntent().getState());
        var cancelled = prepared.cancelled();
        for (long id : pairs.keySet()) {
            Assertions.assertEquals(ChangelogStagedSchema.requestFor(cancelled, id), sent.get(id));
        }

        OlapTable restored = existingTable();
        Env leader = journalLeader(restored, quiet.journal);
        for (var entry : quiet.journal) {
            leader.replayChangelogSwitchIntent(reload(entry));
        }
        new ChangelogPreparation.Recovery().schedule(leader, Runnable::run, (be, op) -> {
            Assertions.assertEquals(pairs.get(op.getBaseReplicaId()).getBackendId(), be);
            Assertions.assertEquals(sent.remove(op.getBaseReplicaId()), op);
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertTrue(sent.isEmpty());
        Assertions.assertEquals(5, quiet.journal.size());
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, quiet.journal.get(4).getState());
        Assertions.assertEquals(prepared.getSourcePeriodId(), restored.getChangelogPeriodId());
        Assertions.assertFalse(restored.hasChangelog());
    }

    @Test
    void rejectedReplicaSurvivesBusyTableAndLostCancelReply() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        var recovery = new ChangelogPreparation.Recovery();
        List<Long> prepared = new ArrayList<>();
        try (PendingWrite write = new PendingWrite()) {
            recovery.schedule(env, Runnable::run, (be, op) -> {
                Assertions.assertEquals(TChangelogPairAction.PREPARE, op.getAction());
                prepared.add(op.getBaseReplicaId());
                if (prepared.size() == 2) {
                    // The writer wins the first ownership check after a definite rejection.
                    write.begin(table);
                    return new TStatus(TStatusCode.INTERNAL_ERROR);
                }
                return new TStatus(TStatusCode.OK);
            });
        }
        Assertions.assertEquals(2, prepared.size());
        Assertions.assertSame(job, table.getChangelogSwitchIntent());
        Assertions.assertEquals(1, journal.size());

        List<Long> cancelled = new ArrayList<>();
        ChangelogStagedSchema.PairSender cleanup = (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, journal.get(1).getState());
            Assertions.assertEquals(job.getJobId(), op.getJobId());
            var pair = job.getPlacement().getPairs().get(op.getBaseReplicaId());
            Assertions.assertEquals(pair.getBackendId(), be);
            Assertions.assertEquals(pair.getPathHash(), op.getPathHash());
            Assertions.assertEquals(pair.getCompanionId(), op.getCompanion().getTabletId());
            cancelled.add(op.getBaseReplicaId());
            if (cancelled.size() == 1) {
                throw new TException("lost cancellation reply");
            }
            return new TStatus(TStatusCode.OK);
        };
        recovery.schedule(env, Runnable::run, cleanup);
        var pairs = job.getPlacement().getPairs().keySet();
        Assertions.assertEquals(pairs, Set.copyOf(cancelled));
        Assertions.assertEquals(2, journal.size());
        Assertions.assertEquals(ChangelogSwitchInfo.CancelReason.PREPARATION_FAILED,
                journal.get(1).getCancelReason());
        Assertions.assertFalse(table.getChangelogSwitchIntent().isReleased());
        recovery.schedule(env, Runnable::run, cleanup);
        Assertions.assertEquals(2 * pairs.size(), cancelled.size());
        Assertions.assertEquals(pairs, Set.copyOf(cancelled.subList(pairs.size(), cancelled.size())));
        Assertions.assertEquals(3, journal.size());
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, journal.get(2).getState());
        Assertions.assertFalse(table.hasChangelog());
        recovery.schedule(env, Runnable::run, (be, op) -> Assertions.fail("released job"));
        Mockito.verify(env.getInternalCatalog(), Mockito.times(1)).getDbIds();
    }

    @Test
    void prepareRejectionSurvivesClientReturnFailureAndOfflineReplica() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        var pairs = job.getPlacement().getPairs();
        var cancelled = job.cancelled();
        Map<Long, TChangelogPairRequest> expected = new HashMap<>();
        for (long id : pairs.keySet()) {
            expected.put(id, ChangelogStagedSchema.requestFor(cancelled, id));
        }
        List<Long> prepares = new ArrayList<>();
        Set<Long> cancels = new HashSet<>();
        var pool = pairPool(env, (be, op) -> {
            long id = op.getBaseReplicaId();
            Assertions.assertEquals(pairs.get(id).getBackendId(), be);
            if (op.getAction() == TChangelogPairAction.PREPARE) {
                prepares.add(id);
                return new TStatus(prepares.size() == 2 ? TStatusCode.IO_ERROR : TStatusCode.OK);
            }
            Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, journal.get(1).getState());
            Assertions.assertEquals(expected.get(id), op);
            Assertions.assertTrue(cancels.add(id));
            return new TStatus(TStatusCode.OK);
        });
        // Both replies passed the one-shot lookup and endpoint checks. Lose the first
        // prepared disk while returning the client for the second, rejected request.
        Mockito.doNothing().doAnswer(call -> {
            long first = pairs.get(prepares.get(0)).getBackendId();
            env.getClusterInfo().getBackend(first).getDisks().get("/data").setState(DiskInfo.DiskState.OFFLINE);
            throw new IllegalStateException("client return failed after rejection");
        }).doNothing().when(pool).returnObject(Mockito.any(TNetworkAddress.class),
                Mockito.any(BackendService.Client.class));

        var recovery = new ChangelogPreparation.Recovery();
        var sender = ChangelogPreparation.client(env, pool);
        recovery.schedule(env, Runnable::run, sender);
        Assertions.assertEquals(2, prepares.size());
        Assertions.assertEquals(2, journal.size());
        Assertions.assertEquals(ChangelogSwitchInfo.CancelReason.PREPARATION_FAILED, journal.get(1).getCancelReason());
        long offline = pairs.get(prepares.get(0)).getBackendId();
        Assertions.assertEquals(pairs.keySet().stream().filter(id -> pairs.get(id).getBackendId() != offline)
                .collect(Collectors.toSet()), cancels);
        Assertions.assertFalse(table.getChangelogSwitchIntent().isReleased());

        env.getClusterInfo().getBackend(offline).getDisks().get("/data").setState(DiskInfo.DiskState.ONLINE);
        cancels.clear();
        recovery.schedule(env, Runnable::run, sender);
        Assertions.assertEquals(2, prepares.size());
        Assertions.assertEquals(pairs.keySet(), cancels);
        Assertions.assertEquals(3, journal.size());
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, journal.get(2).getState());
        Assertions.assertEquals(job.getSourcePeriodId(), table.getChangelogPeriodId());
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void restartWhileEncodingPreparedDefersJournal() throws Exception {
        checkEndpointAtSerialization(node -> node.setLastStartTime(99L), true);
    }

    @Test
    void diskCycleWhileEncodingPreparedDefersJournal() throws Exception {
        checkEndpointAtSerialization(node -> {
            DiskInfo disk = node.getDisks().get("/data");
            Assertions.assertTrue(disk.setState(DiskInfo.DiskState.OFFLINE));
            Assertions.assertTrue(disk.setState(DiskInfo.DiskState.ONLINE));
        }, true);
    }

    @Test
    void sameDiskWhileEncodingPreparedAllowsJournal() throws Exception {
        checkEndpointAtSerialization(node -> Assertions.assertFalse(
                node.getDisks().get("/data").setState(DiskInfo.DiskState.ONLINE)), false);
    }

    private void checkEndpointAtSerialization(Consumer<Backend> change, boolean retry) throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = leader(table);
        AtomicLong encoded = new AtomicLong();
        List<Long> sent = new ArrayList<>();
        journalLeader(table, journal, () -> { }, env, () -> {
            Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
            if (encoded.incrementAndGet() == 1) {
                Assertions.assertEquals(4, sent.size());
                change.accept(env.getClusterInfo().getBackend(9));
            }
        });
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        var pool = pairPool(env, (be, op) -> {
            Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
            Assertions.assertEquals(TChangelogPairAction.PREPARE, op.getAction());
            Assertions.assertEquals(job.getJobId(), op.getJobId());
            sent.add(op.getBaseReplicaId());
            return new TStatus(TStatusCode.OK);
        });
        var recovery = new ChangelogPreparation.Recovery();
        var sender = ChangelogPreparation.client(env, pool);
        recovery.schedule(env, Runnable::run, sender);
        Assertions.assertEquals(1, encoded.get());
        Assertions.assertEquals(job.getPlacement().getPairs().keySet(), Set.copyOf(sent));
        Assertions.assertFalse(table.hasPendingChangelogIntent());
        if (retry) {
            Assertions.assertEquals(1, journal.size(), "stale preparation reached journal");
            Assertions.assertSame(job, table.getChangelogSwitchIntent());
            recovery.schedule(env, Runnable::run, sender);
            Assertions.assertEquals(2, encoded.get());
            Assertions.assertEquals(8, sent.size());
            Assertions.assertEquals(sent.subList(0, 4), sent.subList(4, 8));
        }
        Assertions.assertEquals(2, journal.size());
        Assertions.assertEquals(ChangelogSwitchInfo.State.PREPARED, journal.get(1).getState());
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void preparedReservationYieldsAtEveryReceipt() throws Exception {
        for (int at = 1; at <= 7; at++) {
            checkPreparedReservation(at);
        }
    }

    @Test
    void earlierPreparationChangedAtLastPinVetoesReservation() throws Exception {
        checkPreparedReservation(0);
    }

    private void checkPreparedReservation(int writerAt) throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        var writer = new CompletableFuture<Void>();
        var sent = new ArrayList<Long>();
        AtomicLong checks = new AtomicLong();
        AtomicLong generation = new AtomicLong();
        var sender = new ChangelogStagedSchema.PairSender() {
            @Override
            public BooleanSupplier pin(long backend, long path) {
                Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
                int ordinal = sent.size() + 1;
                long captured = generation.get();
                return () -> {
                    if (table.isWriteLockHeldByCurrentThread()) {
                        long checked = checks.incrementAndGet();
                        if (checked == writerAt) {
                            queueWriter(table, writer, () -> commitBase(table, 4, 41));
                        } else if (writerAt == 0 && checked == 4) {
                            generation.incrementAndGet();
                        }
                    }
                    return ordinal != 1 || generation.get() == captured;
                };
            }

            @Override
            public TStatus send(long backend, TChangelogPairRequest request) {
                Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
                Assertions.assertEquals(TChangelogPairAction.PREPARE, request.getAction());
                sent.add(request.getBaseReplicaId());
                return new TStatus(TStatusCode.OK);
            }
        };
        ChangelogPreparation.resume(env, table, sender);
        if (writerAt != 0) {
            writer.get(5, TimeUnit.SECONDS);
            Assertions.assertEquals(41, table.getBaseOnlyThrough(job.getJobId(), 4));
        }
        long firstChecks = writerAt == 0 ? 7 : writerAt;
        Assertions.assertEquals(firstChecks, checks.get());
        Assertions.assertEquals(4, sent.size());
        Assertions.assertEquals(1, journal.size());
        Assertions.assertFalse(table.hasPendingChangelogIntent());
        Assertions.assertSame(job, table.getChangelogSwitchIntent());
        ChangelogPreparation.resume(env, table, sender);
        Assertions.assertEquals(firstChecks + 7, checks.get());
        Assertions.assertEquals(8, sent.size());
        Assertions.assertEquals(sent.subList(0, 4), sent.subList(4, 8));
        Assertions.assertEquals(2, journal.size());
        Assertions.assertEquals(ChangelogSwitchInfo.State.PREPARED, journal.get(1).getState());
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void earlierBackendRestartOnLastReplyDefersPreparation() throws Exception {
        checkEndpointOnPrepareReturn((other, last) -> other.setLastStartTime(99L), false, true);
    }

    @Test
    void lastDiskCycleOnClientReturnDefersPreparation() throws Exception {
        checkEndpointOnPrepareReturn((other, last) -> {
            DiskInfo disk = last.getDisks().get("/data");
            Assertions.assertTrue(disk.setState(DiskInfo.DiskState.OFFLINE));
            Assertions.assertTrue(disk.setState(DiskInfo.DiskState.ONLINE));
        }, false, true);
    }

    @Test
    void unchangedDiskOnClientReturnKeepsPreparation() throws Exception {
        checkEndpointOnPrepareReturn((other, last) -> Assertions.assertFalse(
                last.getDisks().get("/data").setState(DiskInfo.DiskState.ONLINE)), false, false);
    }

    @Test
    void rejectionStillCancelsWhenEarlierBackendRestarts() throws Exception {
        checkEndpointOnPrepareReturn((other, last) -> other.setLastStartTime(99L), true, false);
    }

    private void checkEndpointOnPrepareReturn(BiConsumer<Backend, Backend> change, boolean reject, boolean retry)
            throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        var pairs = job.getPlacement().getPairs();
        List<Long> prepares = new ArrayList<>();
        Set<Long> cancels = new HashSet<>();
        var pool = pairPool(env, (be, op) -> {
            long id = op.getBaseReplicaId();
            Assertions.assertEquals(job.getJobId(), op.getJobId());
            Assertions.assertEquals(pairs.get(id).getBackendId(), be);
            if (op.getAction() == TChangelogPairAction.CANCEL) {
                Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, journal.get(1).getState());
                Assertions.assertTrue(cancels.add(id));
                return new TStatus(TStatusCode.OK);
            }
            Assertions.assertEquals(TChangelogPairAction.PREPARE, op.getAction());
            prepares.add(id);
            return new TStatus(reject && prepares.size() == pairs.size() ? TStatusCode.IO_ERROR : TStatusCode.OK);
        });
        // Both RPC checks have passed. Change the last or an earlier destination in the same FE term.
        AtomicLong returns = new AtomicLong();
        Mockito.doAnswer(call -> {
            if (returns.incrementAndGet() == pairs.size()) {
                long last = pairs.get(prepares.get(prepares.size() - 1)).getBackendId();
                long other = last == 9 ? 10 : 9;
                Assertions.assertTrue(prepares.stream().anyMatch(id -> pairs.get(id).getBackendId() == other));
                change.accept(env.getClusterInfo().getBackend(other), env.getClusterInfo().getBackend(last));
            }
            return null;
        }).when(pool).returnObject(Mockito.any(TNetworkAddress.class), Mockito.any(BackendService.Client.class));

        var recovery = new ChangelogPreparation.Recovery();
        var sender = ChangelogPreparation.client(env, pool);
        recovery.schedule(env, Runnable::run, sender);
        Assertions.assertEquals(pairs.size(), prepares.size());
        Assertions.assertEquals(pairs.keySet(), Set.copyOf(prepares));
        Assertions.assertFalse(table.hasChangelog());
        if (reject) {
            Assertions.assertEquals(3, journal.size());
            Assertions.assertEquals(ChangelogSwitchInfo.CancelReason.PREPARATION_FAILED,
                    journal.get(1).getCancelReason());
            Assertions.assertEquals(pairs.keySet(), cancels);
            Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, journal.get(2).getState());
            return;
        }
        Assertions.assertEquals(pairs.size(), returns.get());
        if (retry) {
            Assertions.assertEquals(1, journal.size(), "stale endpoint advanced preparation");
            Assertions.assertSame(job, table.getChangelogSwitchIntent());
            prepares.clear();
            recovery.schedule(env, Runnable::run, sender);
            Assertions.assertEquals(2L * pairs.size(), returns.get());
            Assertions.assertEquals(pairs.size(), prepares.size());
            Assertions.assertEquals(pairs.keySet(), Set.copyOf(prepares));
        }
        Assertions.assertTrue(cancels.isEmpty());
        Assertions.assertEquals(2, journal.size());
        Assertions.assertEquals(ChangelogSwitchInfo.State.PREPARED, journal.get(1).getState());
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void oldPrepareRejectionCannotCancelInNewTerm() throws Exception {
        checkTermChangeOnPrepareReturn(true);
    }

    @Test
    void oldPrepareSuccessCannotAdvanceInNewTerm() throws Exception {
        checkTermChangeOnPrepareReturn(false);
    }

    private void checkTermChangeOnPrepareReturn(boolean reject) throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        var keys = job.getPlacement().getPairs().keySet();
        AtomicLong epoch = new AtomicLong(11L);
        Mockito.when(env.getEpoch()).thenAnswer(call -> epoch.get());
        List<Long> prepares = new ArrayList<>();
        List<Long> cancels = new ArrayList<>();
        var pool = pairPool(env, (be, op) -> {
            Assertions.assertEquals(job.getJobId(), op.getJobId());
            if (op.getAction() == TChangelogPairAction.CANCEL) {
                cancels.add(op.getBaseReplicaId());
                return new TStatus(TStatusCode.OK);
            }
            Assertions.assertEquals(TChangelogPairAction.PREPARE, op.getAction());
            prepares.add(op.getBaseReplicaId());
            boolean fail = epoch.get() == 11L ? reject : !reject;
            return new TStatus(fail ? TStatusCode.INTERNAL_ERROR : TStatusCode.OK);
        });
        // The one-shot lookup and both transport checks have succeeded. Change
        // term while returning the last client, before resumeAt acts on its status.
        int sent = reject ? 1 : keys.size();
        Mockito.doAnswer(call -> {
            if (prepares.size() == sent) {
                epoch.compareAndSet(11L, 12L);
            }
            return null;
        }).when(pool).returnObject(Mockito.any(TNetworkAddress.class), Mockito.any(BackendService.Client.class));
        var recovery = new ChangelogPreparation.Recovery();
        recovery.schedule(env, Runnable::run, ChangelogPreparation.client(env, pool));
        Assertions.assertEquals(12L, epoch.get());
        Assertions.assertEquals(sent, prepares.size());
        Assertions.assertEquals(1, journal.size());
        Assertions.assertSame(job, table.getChangelogSwitchIntent());
        Assertions.assertTrue(cancels.isEmpty());

        // The next leader must decide from a fresh pass, even with the same table and job.
        prepares.clear();
        recovery.schedule(env, Runnable::run, ChangelogPreparation.client(env, pool));
        if (reject) {
            Assertions.assertEquals(keys.size(), prepares.size());
            Assertions.assertEquals(keys, Set.copyOf(prepares));
            Assertions.assertTrue(cancels.isEmpty());
            Assertions.assertEquals(2, journal.size());
            Assertions.assertEquals(ChangelogSwitchInfo.State.PREPARED, journal.get(1).getState());
        } else {
            Assertions.assertEquals(1, prepares.size());
            Assertions.assertEquals(keys.size(), cancels.size());
            Assertions.assertEquals(keys, Set.copyOf(cancels));
            Assertions.assertEquals(3, journal.size());
            Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, journal.get(1).getState());
            Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, journal.get(2).getState());
        }
        Assertions.assertEquals(job.getSourcePeriodId(), table.getChangelogPeriodId());
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void cancelledIntentCannotGrantEarlierPrepareOrCatchUp() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        List<Long> cancelled = new ArrayList<>();
        var pool = pairPool(env, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            cancelled.add(op.getBaseReplicaId());
            return new TStatus(TStatusCode.OK);
        });
        var sender = ChangelogPreparation.client(env, pool);
        var prepare = sender.bind(table, job);
        var request = ChangelogStagedSchema.requestFor(job, 409L);
        confirmPreparation(env, table, job);
        var beforeCut = table.getChangelogSwitchIntent();
        Assertions.assertTrue(env.recordChangelogCut(beforeCut.withFrozenCut(500L, job.getPartitionVersions()),
                env.getGlobalTransactionMgr().inspectChangelogCommits(beforeCut)));
        var frozen = table.getChangelogSwitchIntent();
        var catchUp = sender.bind(table, frozen);
        var prefix = request.deepCopy().setAction(TChangelogPairAction.CATCH_UP)
                .setCatchUpVersion(request.getCompanion().getVersion());
        env.recordChangelogSwitchIntent(frozen.cancelled());
        Assertions.assertThrows(TException.class, () -> prepare.send(9L, request));
        Assertions.assertThrows(TException.class, () -> catchUp.send(9L, prefix));
        Assertions.assertTrue(cancelled.isEmpty());
        ChangelogPreparation.resume(env, table, sender);
        Assertions.assertEquals(job.getPlacement().getPairs().keySet(), Set.copyOf(cancelled));
        Assertions.assertEquals(job.getPlacement().getPairs().size(), cancelled.size());
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, table.getChangelogSwitchIntent().getState());
    }

    @Test
    void rejectedPreparationIsOnlyAHintForTheCurrentLeader() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        var recovery = new ChangelogPreparation.Recovery();
        try (PendingWrite write = new PendingWrite()) {
            recovery.schedule(env, Runnable::run, (be, op) -> {
                write.begin(table);
                return new TStatus(TStatusCode.INTERNAL_ERROR);
            });
        }
        Assertions.assertSame(job, table.getChangelogSwitchIntent());
        Mockito.when(env.getEpoch()).thenReturn(2L);
        recovery.schedule(env, Runnable::run, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.PREPARE, op.getAction());
            Assertions.assertEquals(job.getJobId(), op.getJobId());
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(ChangelogSwitchInfo.State.PREPARED, journal.get(1).getState());
    }

    @Test
    void rejectionJournalsCancellationBeforeCleanupAndDoesNotReleaseOnMissingReceipt() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        ChangelogSwitchInfo job = ChangelogPreparation.begin(env, db, table, plan);
        AtomicLong cancels = new AtomicLong();
        ChangelogPreparation.resume(env, table, (be, op) -> {
            if (op.getAction() == TChangelogPairAction.PREPARE) {
                return new TStatus(TStatusCode.INTERNAL_ERROR);
            }
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, journal.get(1).getState());
            if (cancels.incrementAndGet() == 1) {
                throw new TException("lost cancel acknowledgement");
            }
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(4, cancels.get());
        Assertions.assertThrows(DdlException.class, () -> ChangelogPreparation.begin(env, db, table, plan));
        ChangelogPreparation.resume(env, table, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            cancels.incrementAndGet();
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(8, cancels.get());
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, journal.get(2).getState());
        Assertions.assertTrue(ChangelogPreparation.begin(env, db, table, plan).getJobId() > job.getJobId());
        Assertions.assertFalse(table.getChangelogConfig().isEnable());
    }

    @Test
    void lostPreparationCanResumeWithOriginalVersionsWhileWriterCommits() throws Exception {
        OlapTable table = table(KeysType.DUP_KEYS);
        ChangelogStagedSchema staged = stage(table, false);
        ChangelogSwitchInfo job = prepareJob(table, staged);
        ChangelogSwitchInfo frozen = staged.freezePlacement(table, job, new AtomicLong(1000)::incrementAndGet);
        Env env = leader(table);
        env.replayChangelogSwitchIntent(frozen);
        AtomicLong calls = new AtomicLong();
        Assertions.assertThrows(TException.class, () -> staged.prepareAll(env, table, frozen, (be, op) -> {
            if (calls.incrementAndGet() == 2) {
                throw new TException("reply lost after prepare");
            }
            return new TStatus(TStatusCode.OK);
        }));
        Assertions.assertEquals(2, calls.get());
        Assertions.assertFalse(table.hasChangelog());
        OlapTable recovered = table(KeysType.DUP_KEYS);
        prepareJob(recovered, stage(recovered, false));
        recovered.getPartition(4).setVisibleVersionAndTime(43, 123459);
        Env newLeader = leader(recovered);
        ChangelogSwitchInfo restored = reload(frozen);
        newLeader.replayChangelogSwitchIntent(restored);
        ChangelogStagedSchema resumed = ChangelogStagedSchema.restore(recovered, restored);
        Assertions.assertEquals(ChangelogStagedSchema.PrepareResult.READY,
                resumed.prepareAll(newLeader, recovered, restored, (be, op) -> {
                    calls.incrementAndGet();
                    Assertions.assertEquals(TChangelogPairAction.PREPARE, op.getAction());
                    Assertions.assertEquals(10 * op.getCompanion().getPartitionId(), op.getCompanion().getVersion());
                    CompletableFuture.runAsync(() -> {
                        recovered.writeLock();
                        try {
                            Partition part = recovered.getPartition(4);
                            part.setVisibleVersionAndTime(part.getVisibleVersion() + 1, 123460);
                        } finally {
                            recovered.writeUnlock();
                        }
                    }).orTimeout(5, TimeUnit.SECONDS).join();
                    return new TStatus(TStatusCode.OK);
                }).result());
        Assertions.assertEquals(6, calls.get());
        Assertions.assertEquals(47, recovered.getPartition(4).getVisibleVersion());
        Assertions.assertFalse(recovered.hasChangelog());
        Assertions.assertNull(recovered.getPartition(4).getIndex(20));
        Assertions.assertThrows(AnalysisException.class,
                () -> resumed.prepareAll(newLeader, recovered, restored, (be, op) -> {
                    recovered.getPartition(4).getBaseIndex().getTablet(104).getReplicaByBackendId(9).setPathHash(888);
                    return new TStatus(TStatusCode.OK);
                }));
        Mockito.verify(newLeader, Mockito.never()).recordChangelogSwitchIntent(Mockito.any());
    }

    @Test
    void lateCancelReceiptCannotReleaseReplayedSuccessor() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        Database db = env.getInternalCatalog().getDbNullable(1L);
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        ChangelogSwitchInfo old = ChangelogPreparation.begin(env, db, table, plan);
        ChangelogPreparation.resume(env, table, (be, op) -> new TStatus(
                op.getAction() == TChangelogPairAction.PREPARE ? TStatusCode.INTERNAL_ERROR : TStatusCode.OK));
        ChangelogSwitchInfo next = ChangelogPreparation.begin(env, db, table, plan);
        Assertions.assertTrue(next.getJobId() > old.getJobId());

        OlapTable restored = existingTable();
        List<ChangelogSwitchInfo> writes = new ArrayList<>();
        Env successor = journalLeader(restored, writes);
        successor.replayChangelogSwitchIntent(journal.get(0));
        successor.replayChangelogSwitchIntent(journal.get(1));
        ChangelogSwitchInfo cancelled = restored.getChangelogSwitchIntent();
        AtomicLong calls = new AtomicLong();
        Assertions.assertFalse(ChangelogStagedSchema.cleanup(successor, restored, cancelled, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            Assertions.assertEquals(old.getJobId(), op.getJobId());
            if (calls.incrementAndGet() == 4) {
                // Replay the previous leader's cleanup and new intent before the last old reply arrives.
                Assertions.assertDoesNotThrow(() -> {
                    successor.replayChangelogSwitchIntent(journal.get(2));
                    successor.replayChangelogSwitchIntent(journal.get(3));
                });
            }
            return new TStatus(TStatusCode.OK);
        }));
        Assertions.assertEquals(4, calls.get());
        successor.replayChangelogSwitchIntent(reload(cancelled));
        successor.replayChangelogSwitchIntent(reload(journal.get(2)));
        Assertions.assertSame(journal.get(3), restored.getChangelogSwitchIntent());
        Assertions.assertTrue(writes.isEmpty());
        List<Long> prepared = new ArrayList<>();
        ChangelogPreparation.resume(successor, restored, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.PREPARE, op.getAction());
            Assertions.assertEquals(next.getJobId(), op.getJobId());
            prepared.add(op.getBaseReplicaId());
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(next.getPlacement().getPairs().keySet(), prepared.stream()
                .collect(Collectors.toSet()));
        Assertions.assertEquals(1, writes.size());
        Assertions.assertEquals(next.getJobId(), writes.get(0).getJobId());
        Assertions.assertEquals(ChangelogSwitchInfo.State.PREPARED, writes.get(0).getState());
    }

    @Test
    void lostPlacementCannotReleaseUnfinishedCancellationAfterFailover() throws Exception {
        OlapTable original = existingTable();
        Env first = journalLeader(original, new ArrayList<>());
        startCleanupJob(first, original);
        AtomicLong prepared = new AtomicLong();
        ChangelogPreparation.resume(first, original, (be, op) -> {
            if (op.getAction() == TChangelogPairAction.PREPARE) {
                return new TStatus(prepared.compareAndSet(0, op.getBaseReplicaId())
                        ? TStatusCode.OK : TStatusCode.INTERNAL_ERROR);
            }
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            if (op.getBaseReplicaId() == prepared.get()) {
                throw new TException("No cancellation receipt for the prepared replica");
            }
            return new TStatus(TStatusCode.OK);
        });
        JsonObject image = GsonUtils.GSON.toJsonTree(original).getAsJsonObject();
        JsonObject intent = image.getAsJsonObject("changelogSwitchIntent");
        JsonObject pairs = intent.getAsJsonObject("placement").getAsJsonObject("pairs");
        Assertions.assertTrue(pairs.has(Long.toString(prepared.get())));
        intent.remove("placement");
        OlapTable restored = GsonUtils.GSON.fromJson(image, OlapTable.class);
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env successor = journalLeader(restored, journal);
        ChangelogSwitchInfo pending = restored.getChangelogSwitchIntent();
        Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, pending.getState());
        Assertions.assertEquals(-1L, pending.getFinishTimeMs());
        Assertions.assertThrows(DdlException.class, () -> CatalogRecycleBin.checkChangelogTableErasure(restored));
        Assertions.assertThrows(DdlException.class, () -> startCleanupJob(successor, restored));
        Mockito.verify(successor, Mockito.never()).getIdGeneratorBuffer(Mockito.anyLong());
        Assertions.assertSame(pending, restored.getChangelogSwitchIntent());
        Assertions.assertTrue(journal.isEmpty());
    }

    @Test
    void replayCannotReleaseCancellationWithAnEntirePartitionMissingFromPairs() throws Exception {
        OlapTable original = existingTable();
        Env first = journalLeader(original, new ArrayList<>());
        startCleanupJob(first, original);
        AtomicLong prepares = new AtomicLong();
        ChangelogPreparation.resume(first, original, (be, op) -> {
            if (op.getAction() == TChangelogPairAction.PREPARE) {
                return new TStatus(prepares.incrementAndGet() == 4 ? TStatusCode.INTERNAL_ERROR : TStatusCode.OK);
            }
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            throw new TException("offline during cancellation");
        });
        Assertions.assertEquals(4, prepares.get());
        JsonObject image = GsonUtils.GSON.toJsonTree(original).getAsJsonObject();
        // Fault injection: keep both frozen versions and templates, lose only partition 5's destinations.
        JsonObject pairs = image.getAsJsonObject("changelogSwitchIntent").getAsJsonObject("placement")
                .getAsJsonObject("pairs");
        Assertions.assertNotNull(pairs.remove("509"));
        Assertions.assertNotNull(pairs.remove("510"));
        OlapTable table = GsonUtils.GSON.fromJson(image, OlapTable.class);
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        var cancelled = table.getChangelogSwitchIntent();
        Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, cancelled.getState());
        List<Long> sent = new ArrayList<>();
        ChangelogStagedSchema.PairSender sender = (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            Assertions.assertEquals(4, op.getCompanion().getPartitionId());
            sent.add(op.getBaseReplicaId());
            return new TStatus(TStatusCode.OK);
        };
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogPreparation.resume(env, table, sender));
        Assertions.assertEquals(Set.of(409L, 410L), Set.copyOf(sent));
        sent.clear();
        new ChangelogPreparation.Recovery().schedule(env, Runnable::run, sender);
        Assertions.assertEquals(Set.of(409L, 410L), Set.copyOf(sent));
        Assertions.assertSame(cancelled, table.getChangelogSwitchIntent());
        Assertions.assertFalse(cancelled.isReleased());
        Assertions.assertTrue(journal.isEmpty());
        Mockito.verify(env, Mockito.never()).recordChangelogReplicaResult(Mockito.any());
    }

    @Test
    void duplicateCleanupReplicaCannotReleaseEvenWithAllReplies() throws Exception {
        OlapTable table = existingTable();
        Env env = journalLeader(table, new ArrayList<>());
        ChangelogSwitchInfo job = startCleanupJob(env, table);
        env.recordChangelogSwitchIntent(job.cancelled());
        JsonObject image = GsonUtils.GSON.toJsonTree(table).getAsJsonObject();
        JsonObject placement = image.getAsJsonObject("changelogSwitchIntent").getAsJsonObject("placement");
        var pairs = placement.getAsJsonObject("pairs").entrySet().iterator();
        long duplicate = pairs.next().getValue().getAsJsonObject().get("replica").getAsLong();
        pairs.next().getValue().getAsJsonObject().addProperty("replica", duplicate);
        var restored = GsonUtils.GSON.fromJson(image, OlapTable.class);
        List<ChangelogSwitchInfo> writes = new ArrayList<>();
        Env successor = journalLeader(restored, writes);
        var cancelled = restored.getChangelogSwitchIntent();
        Assertions.assertTrue(cancelled.getPlacement().matchesReplicaCount());
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogPreparation.resume(successor, restored,
                (be, op) -> new TStatus(TStatusCode.OK)), "duplicate destination released cleanup");
        Assertions.assertSame(cancelled, restored.getChangelogSwitchIntent());
        Assertions.assertFalse(cancelled.isReleased());
        Assertions.assertTrue(writes.isEmpty());
        Mockito.verify(successor, Mockito.never()).recordChangelogReplicaResult(Mockito.any());
        Assertions.assertThrows(IllegalStateException.class, cancelled::cleaned);

        JsonObject stale = GsonUtils.GSON.toJsonTree(job.cancelled().cleaned()).getAsJsonObject();
        stale.add("placement", placement.deepCopy());
        Assertions.assertFalse(GsonUtils.GSON.fromJson(stale, ChangelogSwitchInfo.class).follows(cancelled));
    }

    @Test
    void frozenCountRejectsLastDestinationLossEvenWhenEveryPartitionSurvives() throws Exception {
        OlapTable table = existingTable();
        List<ChangelogSwitchInfo> journal = new ArrayList<>();
        Env env = journalLeader(table, journal);
        ChangelogSwitchInfo initial = startCleanupJob(env, table);
        env.recordChangelogSwitchIntent(initial.cancelled());
        JsonObject image = GsonUtils.GSON.toJsonTree(table).getAsJsonObject();
        JsonObject placement = image.getAsJsonObject("changelogSwitchIntent").getAsJsonObject("placement");
        long last = initial.getPlacement().getPairs().entrySet().stream()
                .max(java.util.Comparator.comparingLong(e -> e.getValue().getReplicaId())).orElseThrow().getKey();
        Assertions.assertNotNull(placement.getAsJsonObject("pairs").remove(Long.toString(last)));
        OlapTable restored = GsonUtils.GSON.fromJson(image, OlapTable.class);
        List<ChangelogSwitchInfo> writes = new ArrayList<>();
        Env successor = journalLeader(restored, writes);
        ChangelogSwitchInfo cancelled = restored.getChangelogSwitchIntent();
        List<Long> sent = new ArrayList<>();
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogPreparation.resume(successor, restored,
                (be, op) -> {
                    Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
                    sent.add(op.getBaseReplicaId());
                    return new TStatus(TStatusCode.OK);
                }));
        Assertions.assertEquals(3, sent.size());
        Assertions.assertFalse(sent.contains(last));
        Assertions.assertEquals(cancelled.getPlacement().getPairs().keySet(), Set.copyOf(sent));
        Assertions.assertEquals(4, placement.get("expectedReplicaCount").getAsInt());
        Assertions.assertSame(cancelled, restored.getChangelogSwitchIntent());
        Assertions.assertTrue(writes.isEmpty());
        Assertions.assertThrows(IllegalStateException.class, cancelled::cleaned);
    }

    @Test
    void legacyPlacementRevalidatesWithoutInventingAReplicaCount() throws Exception {
        OlapTable table = existingTable();
        Env env = journalLeader(table, new ArrayList<>());
        ChangelogSwitchInfo job = reload(startCleanupJob(env, table));
        JsonObject image = GsonUtils.GSON.toJsonTree(job).getAsJsonObject();
        JsonObject placement = image.getAsJsonObject("placement");
        Assertions.assertEquals(4, placement.remove("expectedReplicaCount").getAsInt());
        ChangelogSwitchInfo legacy = reload(GsonUtils.GSON.fromJson(image, ChangelogSwitchInfo.class));
        Assertions.assertTrue(legacy.cancelled().follows(job));
        Assertions.assertTrue(job.cancelled().follows(legacy));
        table.readLock();
        try {
            ChangelogStagedSchema.restore(table, legacy);
        } finally {
            table.readUnlock();
        }
        assertLegacyCleanupFenced(legacy);

        // With an independently recorded count the same four destinations can release the job.
        OlapTable restored = existingTable();
        List<ChangelogSwitchInfo> writes = new ArrayList<>();
        Env successor = journalLeader(restored, writes);
        successor.replayChangelogSwitchIntent(job);
        successor.replayChangelogSwitchIntent(reload(job.cancelled()));
        List<Long> sent = new ArrayList<>();
        ChangelogPreparation.resume(successor, restored, (be, op) -> {
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            sent.add(op.getBaseReplicaId());
            return new TStatus(TStatusCode.OK);
        });
        Assertions.assertEquals(legacy.getPlacement().getPairs().keySet(), Set.copyOf(sent));
        Assertions.assertEquals(1, writes.size());
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, writes.get(0).getState());
        Assertions.assertEquals(4, writes.get(0).getPlacement().getExpectedReplicaCount().intValue());

        // Removing an interior ID in the old contiguous reservation is independently detectable.
        long first = legacy.getPlacement().getPairs().entrySet().stream()
                .min(java.util.Comparator.comparingLong(e -> e.getValue().getReplicaId())).orElseThrow().getKey();
        Assertions.assertNotNull(placement.getAsJsonObject("pairs").remove(Long.toString(first)));
        ChangelogSwitchInfo damaged = GsonUtils.GSON.fromJson(image, ChangelogSwitchInfo.class);
        assertLegacyCleanupFenced(damaged);
    }

    @Test
    void legacyCleanupCannotReleaseWithMissingTailOrEmptyPartition() throws Exception {
        OlapTable table = existingTable();
        ChangelogSwitchInfo job = startCleanupJob(journalLeader(table, new ArrayList<>()), table);
        JsonObject image = GsonUtils.GSON.toJsonTree(job).getAsJsonObject();
        JsonObject placement = image.getAsJsonObject("placement");
        Assertions.assertEquals(4, placement.remove("expectedReplicaCount").getAsInt());
        var last = job.getPlacement().getPairs().entrySet().stream()
                .max(java.util.Comparator.comparingLong(e -> e.getValue().getReplicaId())).orElseThrow();
        JsonObject pairs = placement.getAsJsonObject("pairs");
        Assertions.assertNotNull(pairs.remove(Long.toString(last.getKey())));
        ChangelogSwitchInfo prefix = GsonUtils.GSON.fromJson(image.deepCopy(), ChangelogSwitchInfo.class);
        Assertions.assertEquals(3, prefix.getPlacement().getPairs().size());
        Assertions.assertEquals(prefix.getPartitionVersions().keySet(), prefix.getPlacement().getPairs().values()
                .stream().map(pair -> pair.getPartitionId()).collect(Collectors.toSet()));
        assertLegacyCleanupFenced(prefix);

        // Leave the version and template in place, but lose the last partition's other replica too.
        long partition = last.getValue().getPartitionId();
        pairs.entrySet().removeIf(e -> e.getValue().getAsJsonObject().get("partition").getAsLong() == partition);
        ChangelogSwitchInfo empty = GsonUtils.GSON.fromJson(image, ChangelogSwitchInfo.class);
        Assertions.assertEquals(2, empty.getPlacement().getPairs().size());
        Assertions.assertNotNull(empty.getPlacement().getTemplate(partition));
        Assertions.assertTrue(empty.getPartitionVersions().containsKey(partition));
        assertLegacyCleanupFenced(empty);
    }

    private void assertLegacyCleanupFenced(ChangelogSwitchInfo legacy) throws Exception {
        OlapTable restored = existingTable();
        List<ChangelogSwitchInfo> writes = new ArrayList<>();
        Env successor = journalLeader(restored, writes);
        successor.replayChangelogSwitchIntent(legacy);
        ChangelogSwitchInfo cancelled = reload(legacy.cancelled());
        successor.replayChangelogSwitchIntent(cancelled);
        List<Long> sent = new ArrayList<>();
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogPreparation.resume(successor, restored,
                (be, op) -> {
                    Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
                    sent.add(op.getBaseReplicaId());
                    return new TStatus(TStatusCode.OK);
                }));
        Assertions.assertEquals(legacy.getPlacement().getPairs().size(), sent.size());
        Assertions.assertEquals(legacy.getPlacement().getPairs().keySet(), Set.copyOf(sent));
        Assertions.assertSame(cancelled, restored.getChangelogSwitchIntent());
        Assertions.assertNull(cancelled.getPlacement().getExpectedReplicaCount());
        Assertions.assertFalse(cancelled.isReleased());
        Assertions.assertFalse(cancelled.hasCompleteCleanupPlacement());
        Assertions.assertThrows(IllegalStateException.class, cancelled::cleaned);
        Assertions.assertTrue(writes.isEmpty());
        Mockito.verify(successor, Mockito.never()).recordChangelogReplicaResult(Mockito.any());
    }

    @Test
    void unreadableTemplateDoesNotBlockOtherCancellationsAfterReplay() throws Exception {
        // Exercise both partitions so the failure cannot hide at the end of the map.
        for (long bad : new long[] {4, 5}) {
            OlapTable table = table(KeysType.DUP_KEYS);
            ChangelogStagedSchema staged = stage(table, false);
            ChangelogSwitchInfo draft = prepareJob(table, staged);
            ChangelogSwitchInfo.Placement plan = staged.freezePlacement(table, draft,
                    new AtomicLong(1000)::incrementAndGet).getPlacement();
            long good = bad == 4 ? 5 : 4;
            ChangelogSwitchInfo damaged = draft.withPlacement(new ChangelogSwitchInfo.Placement(plan.getIndexId(),
                    Map.of(bad, "!", good, plan.getTemplate(good)), plan.getPairs(),
                    plan.getSourceIndexId(), plan.getMapping()));
            Env env = leader(table);
            env.replayChangelogSwitchIntent(reload(damaged));
            env.replayChangelogSwitchIntent(reload(damaged.cancelled()));
            List<Long> sent = new ArrayList<>();
            Assertions.assertThrows(AnalysisException.class, () -> ChangelogPreparation.resume(env, table, (be, op) -> {
                Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
                Assertions.assertEquals(good, op.getCompanion().getPartitionId());
                sent.add(op.getBaseReplicaId());
                return new TStatus(TStatusCode.OK);
            }));
            Assertions.assertEquals(List.of(100 * good + 9, 100 * good + 10),
                    sent.stream().sorted().collect(Collectors.toList()));
            Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, table.getChangelogSwitchIntent().getState());
            Mockito.verify(env, Mockito.never()).recordChangelogSwitchIntent(Mockito.any());
        }
    }

    @Test
    void lostCancellationAndOfflineReplicaKeepTheJournalFenceUntilRetry() throws Exception {
        OlapTable table = table(KeysType.DUP_KEYS);
        ChangelogStagedSchema staged = stage(table, false);
        ChangelogSwitchInfo draft = prepareJob(table, staged);
        ChangelogSwitchInfo frozen = staged.freezePlacement(table, draft, new AtomicLong(1000)::incrementAndGet);
        ChangelogSwitchInfo next = new ChangelogSwitchInfo(1, 2, 102, 0, 7, staged.getPartitionVersions(),
                table.getChangelogConfig(), frozen.getTarget());
        Env env = journalLeader(table, new ArrayList<>());
        env.replayChangelogSwitchIntent(frozen);
        env.replayChangelogSwitchIntent(reload(frozen.cancelled()));
        ChangelogSwitchInfo cancel = table.getChangelogSwitchIntent();
        Assertions.assertFalse(next.follows(cancel));
        AtomicLong calls = new AtomicLong();
        Assertions.assertFalse(ChangelogStagedSchema.cleanup(env, table, cancel, (be, op) -> {
            calls.incrementAndGet();
            Assertions.assertEquals(TChangelogPairAction.CANCEL, op.getAction());
            Assertions.assertEquals(be, cancel.getPlacement().getPairs().get(op.getBaseReplicaId()).getBackendId());
            if (op.getBaseReplicaId() == 409) {
                throw new TException("lost response");
            }
            return new TStatus(be == 9 ? TStatusCode.OK : TStatusCode.INTERNAL_ERROR);
        }));
        Assertions.assertEquals(4, calls.get());
        Mockito.verify(env, Mockito.never()).recordChangelogSwitchIntent(Mockito.any());
        Assertions.assertFalse(ChangelogStagedSchema.cleanup(env, table, cancel, (be, op) -> {
            Mockito.when(env.isMaster()).thenReturn(false);
            return new TStatus(TStatusCode.OK);
        }));
        Mockito.verify(env, Mockito.never()).recordChangelogSwitchIntent(Mockito.any());
        Mockito.when(env.isMaster()).thenReturn(true);
        Assertions.assertTrue(ChangelogStagedSchema.cleanup(env, table, cancel, (be, op) -> {
            calls.incrementAndGet();
            return new TStatus(TStatusCode.OK);
        }));
        Assertions.assertEquals(8, calls.get());
        ChangelogSwitchInfo cleaned = table.getChangelogSwitchIntent();
        Assertions.assertEquals(ChangelogSwitchInfo.State.CLEANED, cleaned.getState());
        Assertions.assertTrue(next.follows(cleaned));
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogStagedSchema.requestFor(cleaned, 409));
        env.replayChangelogSwitchIntent(next);
        Assertions.assertFalse(ChangelogStagedSchema.cleanup(env, table, cancel, (be, op) -> {
            throw new AssertionError("stale cancellation sent");
        }));
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void incompleteOrAlreadyPairedReplicaSetCannotStartWork() throws Exception {
        OlapTable table = table(KeysType.DUP_KEYS);
        ChangelogStagedSchema staged = stage(table, false);
        ChangelogSwitchInfo job = prepareJob(table, staged);
        AtomicLong ids = new AtomicLong(1000);
        Assertions.assertThrows(AnalysisException.class, () -> staged.freezePlacement(table, job, () -> 777));
        table.getPartitionInfo().setReplicaAllocation(5, new ReplicaAllocation((short) 3));
        Assertions.assertThrows(AnalysisException.class,
                () -> staged.freezePlacement(table, job, ids::incrementAndGet));
        table.getPartitionInfo().setReplicaAllocation(5, new ReplicaAllocation((short) 2));
        table.getPartition(5).getBaseIndex().getTablet(105).setChangelogTabletId(1234);
        Assertions.assertThrows(AnalysisException.class,
                () -> staged.freezePlacement(table, job, ids::incrementAndGet));
        Assertions.assertNull(job.getPlacement());
        Assertions.assertNull(table.getChangelogSwitchIntent());
        Assertions.assertNull(table.getPartition(4).getIndex(20));
    }

    @Test
    void duplicateIdsCannotProduceAnAmbiguousSchema() {
        OlapTable table = table(KeysType.DUP_KEYS);
        table.getBaseSchema(true).get(1).setUniqueId(3);
        Assertions.assertThrows(AnalysisException.class, () -> stage(table, false));
        Assertions.assertEquals(1, table.getIndexIdToMeta(true).size());
    }

    @Test
    void activationRejectsLateReplicaMoveWithoutACommit() throws Exception {
        QuietPass quiet = new QuietPass();
        var prepared = quiet.observe().prepareActivation();
        Assertions.assertNotNull(prepared);
        quiet.table.writeLock();
        try {
            var moved = quiet.table.getPartition(5).getBaseIndex().getTablet(105).getReplicaByBackendId(10);
            long original = moved.getPathHash();
            moved.setPathHash(1111L);
            Assertions.assertNull(prepared.takeForReplay());
            moved.setPathHash(original);
            Assertions.assertNull(prepared.takeForReplay());
        } finally {
            quiet.table.writeUnlock();
        }
        Assertions.assertFalse(quiet.table.hasChangelog());
    }

    @Test
    void activationRejectsLateReplicaFailureWithoutACommit() throws Exception {
        QuietPass quiet = new QuietPass();
        var prepared = quiet.observe().prepareActivation();
        Assertions.assertNotNull(prepared);
        quiet.table.writeLock();
        try {
            quiet.table.getPartition(4).getBaseIndex().getTablet(104).getReplicaByBackendId(9)
                    .setState(Replica.ReplicaState.CLONE);
            Assertions.assertNull(prepared.takeForReplay());
        } finally {
            quiet.table.writeUnlock();
        }
        Assertions.assertFalse(quiet.table.hasChangelog());
    }

    @Test
    void activationRejectsRestoreAfterTheLastObservation() throws Exception {
        QuietPass quiet = new QuietPass();
        var prepared = quiet.observe().prepareActivation();
        Assertions.assertNotNull(prepared);
        quiet.table.writeLock();
        try {
            quiet.table.setState(OlapTable.OlapTableState.RESTORE);
            Assertions.assertNull(prepared.takeForReplay());
        } finally {
            quiet.table.writeUnlock();
        }
        Assertions.assertFalse(quiet.table.hasChangelog());
    }

    @Test
    void activationYieldsToAQueuedWriterAndNeverReusesTheAttempt() throws Exception {
        QuietPass quiet = new QuietPass();
        var prepared = quiet.observe().prepareActivation();
        Assertions.assertNotNull(prepared);
        CompletableFuture<Void> writer;
        quiet.table.writeLock();
        try {
            writer = CompletableFuture.runAsync(() -> {
                quiet.table.writeLock();
                try {
                    commitBase(quiet.table, 4, 41);
                } finally {
                    quiet.table.writeUnlock();
                }
            });
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (!quiet.table.hasChangelogLockWaiters() && System.nanoTime() < until) {
                Thread.yield();
            }
            Assertions.assertTrue(quiet.table.hasChangelogLockWaiters());
            Assertions.assertNull(prepared.takeForReplay());
        } finally {
            quiet.table.writeUnlock();
        }
        writer.get(3, TimeUnit.SECONDS);
        Assertions.assertEquals(41, quiet.table.getPartition(4).getCommittedVersion());
        Assertions.assertFalse(quiet.table.hasChangelog());
        quiet.table.writeLock();
        try {
            Assertions.assertNull(prepared.takeForReplay());
        } finally {
            quiet.table.writeUnlock();
        }
    }
}

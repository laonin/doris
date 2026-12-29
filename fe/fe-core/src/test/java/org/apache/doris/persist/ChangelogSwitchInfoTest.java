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

package org.apache.doris.persist;

import org.apache.doris.alter.ChangelogStagedSchema.ReplicaReceipts;
import org.apache.doris.alter.SchemaChangeHandler;
import org.apache.doris.catalog.AutoIncrementGenerator;
import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.LocalReplica;
import org.apache.doris.catalog.LocalTablet;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapChangelogTableWrapper;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTableWrapper.PartitionScanState;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.SinglePartitionInfo;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.catalog.stream.TableStreamManager;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.Pair;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.lock.MonitoredReentrantLock;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.journal.JournalEntity;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.plans.commands.CreateStreamCommand;
import org.apache.doris.nereids.trees.plans.commands.info.CreateStreamInfo;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.thrift.TAutoIncrementRangeRequest;
import org.apache.doris.thrift.TAutoIncrementRangeResult;
import org.apache.doris.thrift.TChangelogWriteColumnMapping;
import org.apache.doris.thrift.TChangelogWriteColumnMappings;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TStorageType;
import org.apache.doris.transaction.ChangelogWriteMapping;
import org.apache.doris.tso.TSOTimestamp;

import com.google.gson.JsonObject;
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
import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

class ChangelogSwitchInfoTest {
    private static final long START = TSOTimestamp.composeRealTso(10000, 1);
    private static final long LAST = TSOTimestamp.composeRealTso(20000, 1);
    private static final long END = TSOTimestamp.composeRealTso(30000, 1);
    private final Env env = Mockito.mock(Env.class);
    private final SchemaChangeHandler handler = Mockito.mock(SchemaChangeHandler.class);
    private final Database db = Mockito.mock(Database.class);
    private final EditLog log = Mockito.mock(EditLog.class);
    private final OlapTable table = new OlapTable(2, "t", List.of(), KeysType.DUP_KEYS,
            new SinglePartitionInfo(), new RandomDistributionInfo(1));
    private final ChangelogConfig source = new ChangelogConfig();
    private final ChangelogConfig target = new ChangelogConfig(true, 604800, false);

    @BeforeEach
    void setUp() throws Exception {
        table.setBaseIndexId(3);
        table.setIndexMeta(3, "t", List.of(new Column("k", PrimitiveType.INT)), 7, 42, (short) 1,
                TStorageType.COLUMN, KeysType.DUP_KEYS);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(env.isMaster()).thenReturn(true);
        Mockito.when(env.isReady()).thenReturn(true);
        Mockito.when(env.getSchemaChangeHandler()).thenReturn(handler);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(catalog.getDbOrMetaException(1L)).thenReturn(db);
        Mockito.when(db.getTableOrMetaException(2L, Table.TableType.OLAP)).thenReturn(table);
        Mockito.doCallRealMethod().when(env).recordChangelogSwitchIntent(Mockito.any());
        Mockito.doCallRealMethod().when(env).replayChangelogSwitchIntent(Mockito.any());
        Field field = Env.class.getDeclaredField("editLog");
        field.setAccessible(true);
        field.set(env, log);
    }

    private ChangelogSwitchInfo prepare(long jobId) {
        return new ChangelogSwitchInfo(1, 2, jobId, 0, 7, Map.of(4L, 10L, 5L, 81L), source, target);
    }

    private ChangelogSwitchInfo mapped(long id) {
        ChangelogWriteMapping mapping = ChangelogWriteMapping.fromThrift(new TChangelogWriteColumnMappings()
                .setNeedHistoricalValue(false).setEntries(List.of(new TChangelogWriteColumnMapping()
                        .setSourceColumnUniqueId(1).setCurrentColumnUniqueId(8))));
        return new ChangelogSwitchInfo(1, 2, id, 0, 7, Map.of(4L, 10L), source, target)
                .withPlacement(new ChangelogSwitchInfo.Placement(6, Map.of(4L, "template"),
                        Map.of(11L, new ChangelogSwitchInfo.ReplicaPair(4, 12, 13, 14, 15, 16)), 3, mapping));
    }

    @Test
    void cleanupReplayRequiresFrozenCountOnBothRecords() {
        ChangelogSwitchInfo cancelled = mapped(12).cancelled();
        ChangelogSwitchInfo cleaned = cancelled.cleaned();
        Assertions.assertTrue(cleaned.follows(cancelled));
        JsonObject image = GsonUtils.GSON.toJsonTree(cancelled).getAsJsonObject();
        Assertions.assertEquals(1, image.getAsJsonObject("placement").remove("expectedReplicaCount").getAsInt());
        ChangelogSwitchInfo legacy = GsonUtils.GSON.fromJson(image, ChangelogSwitchInfo.class);
        Assertions.assertEquals(cancelled.getPlacement(), legacy.getPlacement());
        Assertions.assertFalse(legacy.hasCompleteCleanupPlacement());
        Assertions.assertThrows(IllegalStateException.class, legacy::cleaned);
        Assertions.assertFalse(cleaned.follows(legacy));

        JsonObject released = GsonUtils.GSON.toJsonTree(cleaned).getAsJsonObject();
        released.getAsJsonObject("placement").remove("expectedReplicaCount");
        ChangelogSwitchInfo uncounted = GsonUtils.GSON.fromJson(released, ChangelogSwitchInfo.class);
        Assertions.assertFalse(uncounted.follows(cancelled));
        Assertions.assertFalse(uncounted.follows(legacy));
    }

    @Test
    void matchingCountCannotReplaceCoverageOfEachFrozenPartition() {
        ChangelogSwitchInfo.Placement placement = new ChangelogSwitchInfo.Placement(6,
                Map.of(4L, "first", 5L, "second"),
                Map.of(11L, new ChangelogSwitchInfo.ReplicaPair(4, 12, 13, 14, 15, 16)));
        ChangelogSwitchInfo cancelled = prepare(20).withPlacement(placement).cancelled();
        Assertions.assertTrue(placement.matchesReplicaCount());
        Assertions.assertFalse(cancelled.hasCompleteCleanupPlacement());
        Assertions.assertThrows(IllegalStateException.class, cancelled::cleaned);
    }

    private ChangelogSwitchInfo installReplicaResult(long jobId) throws Exception {
        Mockito.when(env.getEditLog()).thenReturn(log);
        Mockito.when(env.getInternalCatalog().getDbNullable(1L)).thenReturn(db);
        Mockito.when(db.getTableNullable(2L)).thenReturn(table);
        Mockito.doCallRealMethod().when(env).recordChangelogReplicaResult(Mockito.any());
        ChangelogSwitchInfo job = mapped(jobId);
        env.replayChangelogSwitchIntent(job);
        EditLog.EditLogItem item = Mockito.mock(EditLog.EditLogItem.class);
        Mockito.when(log.prepareChangelogSwitchIntent(Mockito.any())).thenReturn(() -> item);
        Mockito.when(item.await()).thenAnswer(invocation -> {
            Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
            Assertions.assertTrue(table.hasPendingChangelogIntent());
            Assertions.assertNull(table.reserveStagedChangelogLsns(env, job, 2));
            return 43L;
        });
        var receipts = Deencapsulation.newInstance(ReplicaReceipts.class, table, job, env.getEpoch(),
                List.<BooleanSupplier>of(() -> true));
        Assertions.assertTrue(env.recordChangelogReplicaResult(receipts));
        return table.getChangelogSwitchIntent();
    }

    @Test
    void firstStagedBatchUsesTheDurablePreparation() throws Exception {
        ChangelogSwitchInfo ready = installReplicaResult(80);
        Assertions.assertTrue(ready.isAwaitingCut());
        Assertions.assertEquals(1L, table.reserveStagedChangelogLsns(env, ready, 40640).first);
        Assertions.assertEquals(40641L, table.reserveStagedChangelogLsns(env, ready, 40640).first);
        Mockito.verify(log, Mockito.never()).logUpdateAutoIncrementId(Mockito.any());
        Assertions.assertFalse(table.hasChangelog());
        Assertions.assertNull(table.getAutoIncrementGenerator());
    }

    @Test
    void replaySkipsTheEntireInitialStagedBatchEvenWithoutASeparateRangeLog() throws Exception {
        OlapTable follower = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table), OlapTable.class);
        ChangelogSwitchInfo ready = installReplicaResult(81);
        Assertions.assertEquals(1L, table.reserveStagedChangelogLsns(env, ready, 40640).first);
        var journal = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(ready), ChangelogSwitchInfo.class);
        Mockito.when(db.getTableOrMetaException(2L, Table.TableType.OLAP)).thenReturn(follower);
        Mockito.when(db.getTableNullable(2L)).thenReturn(follower);
        var initial = ArgumentCaptor.forClass(ChangelogSwitchInfo.class);
        Mockito.verify(env).replayChangelogSwitchIntent(initial.capture());
        env.replayChangelogSwitchIntent(initial.getValue());
        env.replayChangelogSwitchIntent(journal);
        Assertions.assertSame(journal, follower.getChangelogSwitchIntent());
        Assertions.assertEquals(500000L, follower.reserveStagedChangelogLsns(env, journal, 2).first,
                "replay must skip the prepared range");
        follower.replayAutoIncrementRange(Column.CHANGELOG_LSN_AUTO_INC_ID, 500000L);
        Assertions.assertEquals(500002L, follower.reserveStagedChangelogLsns(env, journal, 1).first);
    }

    @Test
    void replayAtReservedLimitDoesNotRewindOrInvalidateRegularAutoIncrement() throws Exception {
        ChangelogSwitchInfo ready = installReplicaResult(86);
        Assertions.assertEquals(1L, table.reserveStagedChangelogLsns(env, ready, 3).first);
        long column = Column.CHANGELOG_LSN_AUTO_INC_ID;
        table.replayAutoIncrementRange(column, 499999L);
        // No ordinary auto-increment column exists. A replay for it must fail closed.
        Assertions.assertThrows(IllegalStateException.class,
                () -> table.replayAutoIncrementRange(99L, 500000L));
        Assertions.assertEquals(4L, table.reserveStagedChangelogLsns(env, ready, 2).first);
        table.replayAutoIncrementRange(column, 500000L);
        table.replayAutoIncrementRange(column, 500000L);
        Assertions.assertEquals(500000L, table.reserveStagedChangelogLsns(env, ready, 2).first);
        table.replayAutoIncrementRange(column, 500000L);
        Assertions.assertEquals(500002L, table.reserveStagedChangelogLsns(env, ready, 1).first);
        var regular = new AutoIncrementGenerator(1, 2, 99, 1);
        regular.setEditLog(log);
        Assertions.assertEquals(1L, regular.getAutoIncrementRange(99, 2, -1).first);
        regular.applyChange(99, 500000L);
        Assertions.assertEquals(3L, regular.getAutoIncrementRange(99, 2, -1).first);
    }

    @Test
    void firstBatchRolloverStillJournalsAndRestartSkipsIt() throws Exception {
        ChangelogSwitchInfo ready = installReplicaResult(82);
        Assertions.assertEquals(1L, table.reserveStagedChangelogLsns(env, ready, 499999).first);
        Mockito.verify(log, Mockito.never()).logUpdateAutoIncrementId(Mockito.any());
        Assertions.assertEquals(500000L, table.reserveStagedChangelogLsns(env, ready, 2).first);
        ArgumentCaptor<AutoIncrementIdUpdateLog> written =
                ArgumentCaptor.forClass(AutoIncrementIdUpdateLog.class);
        Mockito.verify(log).logUpdateAutoIncrementId(written.capture());
        long limit = written.getValue().getBatchEndId();
        Assertions.assertTrue(limit > 500002L);
        OlapTable image = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table), OlapTable.class);
        Mockito.when(db.getTableOrMetaException(2L, Table.TableType.OLAP)).thenReturn(image);
        Mockito.when(db.getTableNullable(2L)).thenReturn(image);
        Assertions.assertEquals(limit,
                image.reserveStagedChangelogLsns(env, image.getChangelogSwitchIntent(), 1).first);
    }

    @Test
    void cancelledJobCannotRestartAnExistingStagedAllocator() throws Exception {
        ChangelogSwitchInfo first = installReplicaResult(83);
        Assertions.assertEquals(1L, table.reserveStagedChangelogLsns(env, first, 2).first);
        var cancel = first.cancelled();
        env.replayChangelogSwitchIntent(cancel);
        env.replayChangelogSwitchIntent(cancel.cleaned());
        ChangelogSwitchInfo second = installReplicaResult(84);
        Assertions.assertNull(table.reserveStagedChangelogLsns(env, first, 1));
        Assertions.assertEquals(3L, table.reserveStagedChangelogLsns(env, second, 1).first);
        Mockito.verify(log, Mockito.never()).logUpdateAutoIncrementId(Mockito.any());
    }

    @Test
    void stagedBatchRequiresTheMappedPreparationAndExactEnd() throws Exception {
        var job = mapped(85);
        var marker = job.preparedForReplicas();
        var json = GsonUtils.GSON.toJsonTree(marker).getAsJsonObject();
        Assertions.assertTrue(marker.follows(job));
        Assertions.assertEquals(500000L, json.get("initialLsnEnd").getAsLong());
        for (long invalid : List.of(-1L, 0L, 1L, 499999L, 500001L, Long.MAX_VALUE)) {
            json.addProperty("initialLsnEnd", invalid);
            Assertions.assertFalse(GsonUtils.GSON.fromJson(json, ChangelogSwitchInfo.class).follows(job));
        }
        json.remove("initialLsnEnd");
        var legacy = GsonUtils.GSON.fromJson(json, ChangelogSwitchInfo.class);
        Assertions.assertTrue(legacy.follows(job));
        Assertions.assertEquals(1L, legacy.initialStagedLsnEnd());
        for (var other : List.of(job, marker.cancelled(), marker.withFrozenCut(START, Map.of(4L, 10L)))) {
            var damaged = GsonUtils.GSON.toJsonTree(other).getAsJsonObject();
            damaged.addProperty("initialLsnEnd", 500000L);
            var previous = other == job ? null : marker;
            Assertions.assertTrue(other.follows(previous));
            Assertions.assertFalse(GsonUtils.GSON.fromJson(damaged, ChangelogSwitchInfo.class).follows(previous));
        }
    }

    @Test
    void imageOfPartialFirstBatchCannotReissueUnspentIds() throws Exception {
        ChangelogSwitchInfo ready = installReplicaResult(86);
        Assertions.assertEquals(1L, table.reserveStagedChangelogLsns(env, ready, 3).first);
        Mockito.verify(log, Mockito.never()).logUpdateAutoIncrementId(Mockito.any());
        OlapTable image = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table), OlapTable.class);
        Mockito.when(db.getTableOrMetaException(2L, Table.TableType.OLAP)).thenReturn(image);
        Mockito.when(db.getTableNullable(2L)).thenReturn(image);
        Assertions.assertEquals(500000L,
                image.reserveStagedChangelogLsns(env, image.getChangelogSwitchIntent(), 1).first);
        Mockito.verify(log).logUpdateAutoIncrementId(Mockito.any());
    }

    @Test
    void stagedRangeSurvivesCancelRestartAndDuplicateReplay() throws Exception {
        Mockito.when(env.getEditLog()).thenReturn(log);
        Mockito.when(env.getInternalCatalog().getDbNullable(1L)).thenReturn(db);
        Mockito.when(db.getTableNullable(2L)).thenReturn(table);
        ChangelogSwitchInfo first = mapped(12);
        env.replayChangelogSwitchIntent(first);
        Assertions.assertNull(table.reserveStagedChangelogLsns(env, first, 4));
        ChangelogSwitchInfo ready = first.prepared();
        env.replayChangelogSwitchIntent(ready);
        Assertions.assertNull(table.reserveStagedChangelogLsns(env, first.prepared(), 4));
        Assertions.assertNull(table.reserveStagedChangelogLsns(env, ready, 0));
        Assertions.assertNull(table.getAutoIncrementGenerator());
        Assertions.assertEquals(1L, table.reserveStagedChangelogLsns(env, ready, 4).first);
        Assertions.assertEquals(5L, table.reserveStagedChangelogLsns(env, ready, 3).first);
        ArgumentCaptor<AutoIncrementIdUpdateLog> update =
                ArgumentCaptor.forClass(AutoIncrementIdUpdateLog.class);
        Mockito.verify(log).logUpdateAutoIncrementId(update.capture());
        long limit = update.getValue().getBatchEndId();
        Assertions.assertTrue(limit >= 8L);
        ChangelogSwitchInfo cancel = ready.cancelled();
        env.replayChangelogSwitchIntent(cancel);
        Assertions.assertNull(table.reserveStagedChangelogLsns(env, ready, 4));
        env.replayChangelogSwitchIntent(cancel.cleaned());
        Mockito.verify(handler).trackChangelogPreparation(Mockito.same(cancel));
        Mockito.verifyNoMoreInteractions(handler);
        OlapTable restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table), OlapTable.class);
        Mockito.when(db.getTableOrMetaException(2L, Table.TableType.OLAP)).thenReturn(restored);
        Mockito.when(db.getTableNullable(2L)).thenReturn(restored);
        ChangelogSwitchInfo next = mapped(13);
        env.replayChangelogSwitchIntent(next);
        ChangelogSwitchInfo prepared = next.prepared();
        env.replayChangelogSwitchIntent(prepared);
        Assertions.assertEquals(limit, restored.reserveStagedChangelogLsns(env, prepared, 2).first);
        restored.replayAutoIncrementRange(Column.CHANGELOG_LSN_AUTO_INC_ID, limit);
        Assertions.assertEquals(limit + 2, restored.reserveStagedChangelogLsns(env, prepared, 1).first);
        Assertions.assertFalse(restored.hasChangelog());
        Assertions.assertNull(restored.getAutoIncrementGenerator());
    }

    @Test
    void firstPrefetchFollowsOnlyTheInstalledPreparation() throws Exception {
        prefetchDuringInstallation("installed");
    }

    @Test
    void firstPrefetchCannotSpendAnUnconfirmedReservation() throws Exception {
        prefetchDuringInstallation("pending");
    }

    @Test
    void firstPrefetchRejectsAReplacedReservation() throws Exception {
        prefetchDuringInstallation("replaced");
    }

    @Test
    void firstPrefetchCannotCrossAChangedTerm() throws Exception {
        prefetchDuringInstallation("epoch");
    }

    @Test
    void firstPrefetchRejectsAReleasedReservation() throws Exception {
        prefetchDuringInstallation("released");
    }

    private void prefetchDuringInstallation(String outcome) throws Exception {
        ChangelogSwitchInfo job = mapped(62);
        env.replayChangelogSwitchIntent(job);
        ChangelogSwitchInfo ready = job.prepared();
        OlapTable live = Mockito.spy(table);
        live.writeLock();
        try {
            Deencapsulation.invoke(live, "reserveChangelogIntent", ready);
        } finally {
            live.writeUnlock();
        }
        var probes = new AtomicInteger();
        Mockito.doAnswer(call -> {
            call.callRealMethod();
            if (probes.incrementAndGet() == 1 && !outcome.equals("pending")) {
                Assertions.assertTrue(live.tryWriteLock(0, TimeUnit.MILLISECONDS));
                try {
                    if (outcome.equals("replaced")) {
                        Deencapsulation.invoke(live, "releaseChangelogIntent", ready);
                        ChangelogSwitchInfo other = job.prepared();
                        Deencapsulation.invoke(live, "reserveChangelogIntent", other);
                        Assertions.assertTrue((boolean) Deencapsulation.invoke(live,
                                "applyChangelogSwitchIntent", other));
                        Deencapsulation.invoke(live, "releaseChangelogIntent", other);
                    } else {
                        if (!outcome.equals("released")) {
                            Assertions.assertTrue((boolean) Deencapsulation.invoke(live,
                                    "applyChangelogSwitchIntent", ready));
                        }
                        Deencapsulation.invoke(live, "releaseChangelogIntent", ready);
                    }
                } finally {
                    live.writeUnlock();
                }
                if (outcome.equals("epoch")) {
                    Mockito.when(env.getEpoch()).thenReturn(9L);
                }
            }
            return null;
        }).when(live).readUnlock();
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            var observed = live.captureStagedLsnIntent();
            if (outcome.equals("installed")) {
                Assertions.assertSame(ready, observed, "first prefetch missed installed reservation");
            } else {
                Assertions.assertNull(observed);
            }
        }
        Assertions.assertEquals(outcome.equals("pending") ? 6 : 2, probes.get());
        Mockito.verify(log, Mockito.never()).logUpdateAutoIncrementId(Mockito.any());
    }

    @Test
    void firstPrefetchSurvivesOneBusyFlush() throws Exception {
        prefetchDuringFlush("released");
    }

    @Test
    void firstPrefetchRechecksLockAfterStaleWriterHint() throws Exception {
        prefetchDuringFlush("stale");
    }

    @Test
    void firstPrefetchStopsPollingOnTermChange() throws Exception {
        prefetchDuringFlush("term");
    }

    @Test
    void firstPrefetchStopsPollingWhenWriterDoesNotLeave() throws Exception {
        prefetchDuringFlush("persistent");
    }

    @Test
    void firstPrefetchRejectsCancellationAtRelease() throws Exception {
        prefetchDuringFlush("cancel");
    }

    private void prefetchDuringFlush(String outcome) throws Exception {
        ChangelogSwitchInfo job = mapped(62);
        env.replayChangelogSwitchIntent(job);
        ChangelogSwitchInfo ready = job.prepared();
        env.replayChangelogSwitchIntent(ready);
        OlapTable live = Mockito.spy(table);
        Mockito.when(db.getTableNullable(2L)).thenReturn(live);
        Mockito.when(db.getTableOrMetaException(2L, Table.TableType.OLAP)).thenReturn(live);
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger hints = new AtomicInteger();
        var writer = CompletableFuture.runAsync(() -> {
            live.writeLock();
            try {
                held.countDown();
                Assertions.assertTrue(release.await(10, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            } finally {
                live.writeUnlock();
            }
        });
        try {
            Assertions.assertTrue(held.await(10, TimeUnit.SECONDS));
            Mockito.doAnswer(call -> {
                int probe = hints.incrementAndGet();
                if (probe == 2 && outcome.equals("stale")) {
                    return false;
                }
                if (probe == 3 && outcome.equals("term")) {
                    Mockito.when(env.getEpoch()).thenReturn(9L);
                }
                if (probe == 7 && !outcome.equals("persistent")) {
                    release.countDown();
                    writer.get(10, TimeUnit.SECONDS);
                    if (outcome.equals("cancel")) {
                        env.replayChangelogSwitchIntent(ready.cancelled());
                    }
                }
                return call.callRealMethod();
            }).when(live).isWriteLocked();
            try (MockedStatic<Env> current = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
                current.when(Env::getCurrentEnv).thenReturn(env);
                var observed = live.captureStagedLsnIntent();
                if (outcome.equals("released") || outcome.equals("stale")) {
                    Assertions.assertSame(ready, observed, "writer flush consumed the first prefetch");
                } else {
                    Assertions.assertNull(observed);
                }
            }
            int probes = switch (outcome) {
                case "persistent" -> 6;
                case "stale" -> 3;
                case "term" -> 1;
                default -> 2;
            };
            Mockito.verify(live, Mockito.times(probes)).tryReadLock(0, TimeUnit.MILLISECONDS);
            if (outcome.equals("persistent")) {
                Assertions.assertEquals(24, hints.get());
            }
            if (outcome.equals("term")) {
                Assertions.assertEquals(3, hints.get());
            }
            if (outcome.equals("cancel")) {
                Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, live.getChangelogSwitchIntent().getState());
            }
            Mockito.verify(log, Mockito.never()).logUpdateAutoIncrementId(Mockito.any());
        } finally {
            release.countDown();
            writer.get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void speculativeLookupSurvivesAnOverlappingCommitBeforeAllocation() throws Exception {
        ChangelogSwitchInfo job = mapped(60);
        env.replayChangelogSwitchIntent(job);
        ChangelogSwitchInfo ready = job.prepared();
        env.replayChangelogSwitchIntent(ready);
        OlapTable source = Mockito.spy(table);
        Mockito.doReturn(false).doCallRealMethod().when(source).tryReadLock(0, TimeUnit.MILLISECONDS);
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            ChangelogSwitchInfo observed = source.captureStagedLsnIntent();
            Assertions.assertNotNull(observed);
            Assertions.assertSame(ready, observed);
        }
        Mockito.verify(source, Mockito.times(2)).tryReadLock(0, TimeUnit.MILLISECONDS);
        Mockito.verify(log, Mockito.never()).logUpdateAutoIncrementId(Mockito.any());
    }

    @Test
    void speculativeLookupDiscardsNewTermAndBoundsBusyReads() throws Exception {
        ChangelogSwitchInfo job = mapped(61);
        env.replayChangelogSwitchIntent(job);
        env.replayChangelogSwitchIntent(job.prepared());
        OlapTable changed = Mockito.spy(table);
        OlapTable busy = Mockito.spy(table);
        Mockito.doAnswer(call -> {
            Mockito.when(env.getEpoch()).thenReturn(9L);
            return false;
        }).doCallRealMethod().when(changed).tryReadLock(0, TimeUnit.MILLISECONDS);
        Mockito.doReturn(false).when(busy).tryReadLock(0, TimeUnit.MILLISECONDS);
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            Assertions.assertNull(changed.captureStagedLsnIntent());
            Assertions.assertNull(busy.captureStagedLsnIntent());
            Mockito.verify(changed, Mockito.times(2)).tryReadLock(0, TimeUnit.MILLISECONDS);
            Mockito.verify(busy, Mockito.times(6)).tryReadLock(0, TimeUnit.MILLISECONDS);
        }
        Mockito.verify(log, Mockito.never()).logUpdateAutoIncrementId(Mockito.any());
    }

    @Test
    void durableRangeRechecksBeforeTheNextLongBackoff() throws Exception {
        recheckDurableRange("released");
    }

    @Test
    void durableRangeIgnoresAStaleReleaseHint() throws Exception {
        recheckDurableRange("stale");
    }

    @Test
    void durableRangeCannotCrossTermsAtAnEarlyRecheck() throws Exception {
        recheckDurableRange("term");
    }

    @Test
    void durableRangeDoesNotSurviveCancellationAtAnEarlyRecheck() throws Exception {
        recheckDurableRange("cancel");
    }

    @Test
    void durableRangeDoesNotPollForever() throws Exception {
        recheckDurableRange("held");
    }

    private void recheckDurableRange(String outcome) throws Exception {
        Mockito.when(env.getEditLog()).thenReturn(log);
        Mockito.when(env.getInternalCatalog().getDbNullable(1L)).thenReturn(db);
        ChangelogSwitchInfo job = mapped(64);
        env.replayChangelogSwitchIntent(job);
        ChangelogSwitchInfo ready = job.prepared();
        env.replayChangelogSwitchIntent(ready);
        OlapTable live = Mockito.spy(table);
        Mockito.when(db.getTableNullable(2L)).thenReturn(live);
        Mockito.when(db.getTableOrMetaException(2L, Table.TableType.OLAP)).thenReturn(live);
        CountDownLatch durable = new CountDownLatch(1);
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger hints = new AtomicInteger();
        var writer = CompletableFuture.runAsync(() -> {
            try {
                Assertions.assertTrue(durable.await(10, TimeUnit.SECONDS));
                live.writeLock();
                try {
                    held.countDown();
                    Assertions.assertTrue(release.await(10, TimeUnit.SECONDS));
                } finally {
                    live.writeUnlock();
                }
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
        });
        try {
            Mockito.doAnswer(call -> {
                durable.countDown();
                Assertions.assertTrue(held.await(10, TimeUnit.SECONDS));
                return null;
            }).when(log).logUpdateAutoIncrementId(Mockito.any());
            Mockito.doAnswer(call -> {
                int poll = hints.incrementAndGet();
                if (poll == 1 && outcome.equals("stale")) {
                    return false;
                }
                if (poll == 6 && !outcome.equals("held")) {
                    release.countDown();
                    writer.get(10, TimeUnit.SECONDS);
                    if (outcome.equals("term")) {
                        Mockito.when(env.getEpoch()).thenReturn(9L);
                    }
                    if (outcome.equals("cancel")) {
                        env.replayChangelogSwitchIntent(ready.cancelled());
                    }
                }
                return call.callRealMethod();
            }).when(live).isWriteLocked();
            var range = live.reserveStagedChangelogLsns(env, ready, 7);
            if (outcome.equals("released") || outcome.equals("stale")) {
                Assertions.assertNotNull(range, "missed release after durable range");
                Assertions.assertEquals(1L, range.first);
                Assertions.assertEquals(8L, live.reserveStagedChangelogLsns(env, ready, 2).first);
            } else {
                Assertions.assertNull(range);
            }
            Assertions.assertEquals(outcome.equals("held") ? 57 : 6, hints.get());
            Mockito.verify(log).logUpdateAutoIncrementId(Mockito.any());
        } finally {
            durable.countDown();
            release.countDown();
            writer.get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void journalledRangeSurvivesTransientReadContentionWithoutReallocation() throws Exception {
        Mockito.when(env.getEditLog()).thenReturn(log);
        Mockito.when(env.getInternalCatalog().getDbNullable(1L)).thenReturn(db);
        ChangelogSwitchInfo job = mapped(53);
        env.replayChangelogSwitchIntent(job);
        ChangelogSwitchInfo ready = job.prepared();
        env.replayChangelogSwitchIntent(ready);
        OlapTable contended = Mockito.spy(table);
        Mockito.when(db.getTableNullable(2L)).thenReturn(contended);
        Mockito.doCallRealMethod().doCallRealMethod().doReturn(false).doCallRealMethod()
                .when(contended).tryReadLock(0, TimeUnit.MILLISECONDS);
        var range = contended.reserveStagedChangelogLsns(env, ready, 5);
        Assertions.assertNotNull(range);
        Assertions.assertEquals(1L, range.first);
        Assertions.assertEquals(6L, contended.reserveStagedChangelogLsns(env, ready, 3).first);
        Mockito.verify(log).logUpdateAutoIncrementId(Mockito.any());
    }

    @Test
    void leadershipChangeDuringContendedRangeCheckDiscardsReceipt() throws Exception {
        Mockito.when(env.getEditLog()).thenReturn(log);
        Mockito.when(env.getInternalCatalog().getDbNullable(1L)).thenReturn(db);
        ChangelogSwitchInfo job = mapped(54);
        env.replayChangelogSwitchIntent(job);
        ChangelogSwitchInfo ready = job.prepared();
        env.replayChangelogSwitchIntent(ready);
        OlapTable contended = Mockito.spy(table);
        Mockito.when(db.getTableNullable(2L)).thenReturn(contended);
        Mockito.doCallRealMethod().doCallRealMethod().doAnswer(invocation -> {
            Mockito.when(env.getEpoch()).thenReturn(2L);
            return false;
        }).doCallRealMethod().when(contended).tryReadLock(0, TimeUnit.MILLISECONDS);
        Assertions.assertNull(contended.reserveStagedChangelogLsns(env, ready, 5));
        Assertions.assertEquals(6L, contended.reserveStagedChangelogLsns(env, ready, 3).first);
        Mockito.verify(log).logUpdateAutoIncrementId(Mockito.any());
    }

    @Test
    void stagedAllocationDiscardsAnAcknowledgementRacingCancellation() throws Exception {
        Mockito.when(env.getEditLog()).thenReturn(log);
        Mockito.when(env.getInternalCatalog().getDbNullable(1L)).thenReturn(db);
        Mockito.when(db.getTableNullable(2L)).thenReturn(table);
        ChangelogSwitchInfo job = mapped(43);
        env.replayChangelogSwitchIntent(job);
        ChangelogSwitchInfo ready = job.prepared();
        env.replayChangelogSwitchIntent(ready);
        Mockito.doAnswer(call -> {
            Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            table.writeUnlock();
            env.replayChangelogSwitchIntent(ready.cancelled());
            return null;
        }).when(log).logUpdateAutoIncrementId(Mockito.any());
        Assertions.assertNull(table.reserveStagedChangelogLsns(env, ready, 10));
        Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, table.getChangelogSwitchIntent().getState());
        Assertions.assertFalse(table.hasChangelog());
    }

    @Test
    void blockedLsnJournalDoesNotHoldTableAndCannotOutliveItsEpoch() throws Exception {
        Mockito.when(env.getEditLog()).thenReturn(log);
        Mockito.when(env.getInternalCatalog().getDbNullable(1L)).thenReturn(db);
        Mockito.when(db.getTableNullable(2L)).thenReturn(table);
        ChangelogSwitchInfo job = mapped(14);
        env.replayChangelogSwitchIntent(job);
        ChangelogSwitchInfo ready = job.prepared();
        env.replayChangelogSwitchIntent(ready);
        table.readLock();
        try {
            Assertions.assertNull(table.reserveStagedChangelogLsns(env, ready, 2));
        } finally {
            table.readUnlock();
        }
        CountDownLatch writing = new CountDownLatch(1);
        CountDownLatch flush = new CountDownLatch(1);
        Mockito.doAnswer(call -> {
            writing.countDown();
            Assertions.assertTrue(flush.await(10, TimeUnit.SECONDS));
            return null;
        }).when(log).logUpdateAutoIncrementId(Mockito.any());
        CompletableFuture<?> request = CompletableFuture.supplyAsync(() -> {
            try {
                return table.reserveStagedChangelogLsns(env, ready, 3);
            } catch (Exception e) {
                throw new AssertionError(e);
            }
        });
        try {
            Assertions.assertTrue(writing.await(10, TimeUnit.SECONDS));
            Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
            try {
                Mockito.when(env.getEpoch()).thenReturn(2L);
            } finally {
                table.writeUnlock();
            }
        } finally {
            flush.countDown();
        }
        Assertions.assertNull(request.get(10, TimeUnit.SECONDS));
        Assertions.assertEquals(4L, table.reserveStagedChangelogLsns(env, ready, 2).first);
        Mockito.when(db.getTableNullable(2L)).thenReturn(null);
        Assertions.assertNull(table.reserveStagedChangelogLsns(env, ready, 2));
    }

    @Test
    void allocationRpcRequiresCurrentPreparedJobAndEchoesItsIdentity() throws Exception {
        Mockito.when(env.getEditLog()).thenReturn(log);
        Mockito.when(env.getInternalCatalog().getDbNullable(1L)).thenReturn(db);
        Mockito.when(db.getTableNullable(2L)).thenReturn(table);
        ChangelogSwitchInfo first = mapped(15);
        env.replayChangelogSwitchIntent(first);
        FrontendServiceImpl rpc = new FrontendServiceImpl(null);
        TAutoIncrementRangeRequest request = new TAutoIncrementRangeRequest()
                .setDbId(1).setTableId(2).setColumnId(Column.CHANGELOG_LSN_AUTO_INC_ID).setLength(5)
                .setStagedChangelogJobId(15);
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            Assertions.assertFalse(rpc.getAutoIncrementRange(request).isSetStart());
            ChangelogSwitchInfo ready = first.prepared();
            env.replayChangelogSwitchIntent(ready);
            for (TAutoIncrementRangeRequest bad : List.of(request.deepCopy().setStagedChangelogJobId(16),
                    request.deepCopy().setColumnId(7), request.deepCopy().setLength(0),
                    request.deepCopy().setLength(1L << 32), request.deepCopy().setLowerBound(1))) {
                TAutoIncrementRangeResult rejected = rpc.getAutoIncrementRange(bad);
                Assertions.assertEquals(TStatusCode.ANALYSIS_ERROR, rejected.getStatus().getStatusCode());
                Assertions.assertFalse(rejected.isSetStart() || rejected.isSetStagedChangelogJobId());
            }
            TAutoIncrementRangeResult ok = rpc.getAutoIncrementRange(request);
            Assertions.assertEquals(TStatusCode.OK, ok.getStatus().getStatusCode());
            Assertions.assertEquals(15, ok.getStagedChangelogJobId());
            Assertions.assertEquals(1L, ok.getStart());
            Assertions.assertEquals(5L, ok.getLength());
            Assertions.assertEquals(6L, rpc.getAutoIncrementRange(request).getStart());
            env.replayChangelogSwitchIntent(ready.cancelled());
            Assertions.assertFalse(rpc.getAutoIncrementRange(request).isSetStart());
            Assertions.assertFalse(table.hasChangelog());
            Assertions.assertNull(table.getAutoIncrementGenerator());
        }
    }

    private JournalEntity roundTrip(ChangelogSwitchInfo info) throws Exception {
        JournalEntity entry = new JournalEntity();
        entry.setOpCode(OperationType.OP_CHANGELOG_SWITCH_INTENT);
        entry.setData(info);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        entry.write(new DataOutputStream(bytes));
        JournalEntity read = new JournalEntity();
        read.readFields(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
        Assertions.assertEquals(OperationType.OP_CHANGELOG_SWITCH_INTENT, read.getOpCode());
        return read;
    }

    private OlapTable recording(OlapTable previous, long periodId, long start, long indexId) throws Exception {
        JsonObject image = GsonUtils.GSON.toJsonTree(previous).getAsJsonObject();
        image.addProperty("changelogPeriodId", periodId);
        image.addProperty("changelogPeriodStartTso", start);
        image.remove("changelogSwitchIntent");
        OlapTable active = GsonUtils.GSON.fromJson(image, OlapTable.class);
        ChangelogConfig enabled = new ChangelogConfig(true, 10, false);
        enabled.setConfigVersion(8);
        active.setChangelogConfig(enabled);
        active.setIndexMeta(indexId, "changes", List.of(new Column("k", PrimitiveType.INT)), 7, 43, (short) 1,
                TStorageType.COLUMN, KeysType.DUP_KEYS);
        active.setChangelogIndexMeta(active.getIndexMetaByIndexId(indexId), "changes");
        for (long id : List.of(4L, 5L)) {
            Partition partition = active.getPartition(id);
            if (partition == null) {
                partition = new Partition(id, "p" + id, new MaterializedIndex(3, MaterializedIndex.IndexState.NORMAL),
                        new RandomDistributionInfo(1));
                // The restored index must still cover exactly the base buckets.
                partition.getBaseIndex().addTablet(new LocalTablet(10000L + id), null, true);
                active.addPartition(partition);
            }
            MaterializedIndex companion = new MaterializedIndex(indexId, MaterializedIndex.IndexState.NORMAL);
            companion.setIsChangelog(true);
            LocalTablet tablet = new LocalTablet(indexId * 10 + id);
            tablet.addReplica(new LocalReplica(1000 + tablet.getId(), 9, Replica.ReplicaState.NORMAL, 2, 43), true);
            companion.addTablet(tablet, null, true);
            partition.createRollupIndex(companion);
            if (id == 4 && start <= LAST) {
                partition.setVisibleVersionAndTime(2, 20000, LAST);
                partition.setNextVersion(3);
            } else {
                partition.recordEmptyChangelogPeriod(periodId, partition.getVisibleVersion());
            }
        }
        Mockito.when(db.getTableOrMetaException(2L, Table.TableType.OLAP)).thenReturn(active);
        return active;
    }

    private ChangelogSwitchInfo stopping(OlapTable active, long jobId) {
        ChangelogConfig off = new ChangelogConfig(false, 10, false);
        off.setConfigVersion(8);
        return new ChangelogSwitchInfo(1, 2, jobId, active.getChangelogPeriodId(), 7,
                Map.of(4L, 2L, 5L, 1L), active.getChangelogConfig(), off);
    }

    private enum StreamChange {
        NONE, CLOSE, RENAME, REUSE_NAME
    }

    @Test
    void streamCannotFollowRenamedConsumerDatabase() throws Exception {
        createStreamAcrossDatabaseLock(41, StreamChange.RENAME);
    }

    @Test
    void streamCannotSwitchToAnotherConsumerDatabaseWithTheOldName() throws Exception {
        createStreamAcrossDatabaseLock(41, StreamChange.REUSE_NAME);
    }

    @Test
    void streamCannotRegisterAfterCloseWhileWaitingForConsumerDatabase() throws Exception {
        createStreamAcrossDatabaseLock(41, StreamChange.CLOSE);
    }

    @Test
    void streamCannotRegisterAfterCloseWithPeriodZero() throws Exception {
        createStreamAcrossDatabaseLock(0, StreamChange.CLOSE);
    }

    @Test
    void streamRegistersOnUnchangedBaseWithoutHoldingSourceAcrossJournal() throws Exception {
        createStreamAcrossDatabaseLock(41, StreamChange.NONE);
    }

    private void createStreamAcrossDatabaseLock(long period, StreamChange change) throws Exception {
        boolean close = change == StreamChange.CLOSE;
        boolean rename = change == StreamChange.RENAME || change == StreamChange.REUSE_NAME;
        long start = period == 0 ? 0 : START;
        OlapTable active = recording(table, period, start, 16);
        active.setQualifiedDbName("source");
        Database consumers = Mockito.spy(new Database(9, "consumers"));
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn(db).when(catalog).getDbNullable("source");
        Mockito.doReturn(db).when(catalog).getDbNullable(1L);
        Database spare = new Database(10, "spare");
        Deencapsulation.setField(catalog, "fullNameToDb",
                new ConcurrentHashMap<>(Map.of("consumers", consumers, "spare", spare)));
        Mockito.when(db.getCatalog()).thenReturn(catalog);
        Mockito.when(db.getId()).thenReturn(1L);
        Mockito.when(db.getFullName()).thenReturn("source");
        Mockito.when(db.getTableOrDdlException("t")).thenReturn(active);
        Mockito.when(db.getTable(2L)).thenReturn(Optional.of(active));
        CatalogMgr catalogs = Mockito.mock(CatalogMgr.class);
        Mockito.doReturn(catalog).when(catalogs).getCatalog(InternalCatalog.INTERNAL_CATALOG_ID);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.getCatalogMgr()).thenReturn(catalogs);
        Mockito.when(env.getNextId()).thenReturn(80L);
        Mockito.when(env.getEditLog()).thenReturn(log);
        TableStreamManager streams = Mockito.mock(TableStreamManager.class);
        Mockito.when(env.getTableStreamManager()).thenReturn(streams);

        if (close) {
            ChangelogSwitchInfo job = stopping(active, 50);
            JournalEntity decision = roundTrip(job.disabled(new ChangelogSwitchInfo.ClosedPeriod(
                    start, END, 3, 16, active.getNextVersion(), Map.of(4L, LAST))));
            // Finish replay after the initial snapshot, before the destination lock is granted.
            Mockito.doAnswer(call -> {
                // A regression that waits for the database under the source lock must fail, not hang.
                Assertions.assertTrue(active.tryWriteLock(0, TimeUnit.MILLISECONDS));
                active.writeUnlock();
                env.replayChangelogSwitchIntent(job);
                env.replayChangelogSwitchIntent((ChangelogSwitchInfo) decision.getData());
                Assertions.assertFalse(active.hasChangelog());
                return call.callRealMethod();
            }).when(consumers).writeLockOrDdlException();
        } else if (rename) {
            Deencapsulation.setField(catalog, "lock", new MonitoredReentrantLock(true));
            Mockito.doAnswer(call -> {
                // The first lookup selected database 9. Finish RENAME before CREATE obtains its lock.
                catalog.renameDatabase("consumers", "archive");
                if (change == StreamChange.REUSE_NAME) {
                    catalog.renameDatabase("spare", "consumers");
                }
                return call.callRealMethod();
            }).when(consumers).writeLockOrDdlException();
        } else {
            Mockito.doAnswer(call -> {
                Assertions.assertTrue(consumers.isWriteLockHeldByCurrentThread());
                Assertions.assertTrue(active.tryWriteLock(0, TimeUnit.MILLISECONDS));
                active.writeUnlock();
                return null;
            }).when(log).logCreateTable(Mockito.any());
        }
        CreateStreamCommand command = new CreateStreamCommand(new CreateStreamInfo(false, false,
                new TableNameInfo(null, "consumers", "changes"), new TableNameInfo(null, "source", "t"),
                new HashMap<>(), ""));
        boolean enabled = Config.enable_table_stream;
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
            Config.enable_table_stream = true;
            current.when(Env::getCurrentEnv).thenReturn(env);
            current.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            if (close) {
                DdlException failure = Assertions.assertThrows(DdlException.class,
                        () -> catalog.createTableStream(command));
                Assertions.assertTrue(failure.getMessage().contains(period == 0
                        ? "need to enable changelog" : "Changelog period changed"), failure.getMessage());
                Assertions.assertNotNull(active.getRetiredChangelogPeriod(period));
                Assertions.assertNull(consumers.getTableNullable(80L));
                Mockito.verifyNoInteractions(streams, log);
            } else if (rename) {
                DdlException failure = Assertions.assertThrows(DdlException.class,
                        () -> catalog.createTableStream(command));
                Assertions.assertTrue(failure.getMessage().contains("Destination database changed"),
                        failure.getMessage());
                Assertions.assertSame(consumers, catalog.getDbNullable("archive"));
                Assertions.assertSame(change == StreamChange.REUSE_NAME ? spare : null,
                        catalog.getDbNullable("consumers"));
                Assertions.assertNull(consumers.getTableNullable(80L));
                Assertions.assertNull(spare.getTableNullable(80L));
                Mockito.verifyNoInteractions(streams);
                Mockito.verify(log, Mockito.never()).logCreateTable(Mockito.any());
                Mockito.verify(log, Mockito.times(change == StreamChange.REUSE_NAME ? 2 : 1))
                        .logDatabaseRename(Mockito.any());
            } else {
                catalog.createTableStream(command);
                Assertions.assertNotNull(consumers.getTableNullable(80L));
                Mockito.verify(streams).addTableStream(Mockito.any());
                Mockito.verify(log).logCreateTable(Mockito.any());
            }
            Assertions.assertFalse(consumers.isWriteLocked());
        } finally {
            Config.enable_table_stream = enabled;
        }
    }

    @Test
    void disablePreparationMustFollowTheRecordingPeriodBeforeEnqueue() throws Exception {
        OlapTable active = recording(table, 60, START, 16);
        var queue = new LinkedBlockingQueue<EditLog.EditLogItem>();
        // Exercise the real submission without a flusher or a journal wait.
        Deencapsulation.setField(log, "logEditQueue", queue);
        Deencapsulation.setField(log, "flushThread", Thread.currentThread());
        Deencapsulation.setField(log, "changelogSession", new Object());
        Mockito.when(log.getNumEditStreams()).thenReturn(1);
        Mockito.doCallRealMethod().when(log).prepareChangelogSwitchIntent(Mockito.any());

        for (long id : List.of(59L, 60L)) {
            ChangelogSwitchInfo stale = stopping(active, id);
            Assertions.assertThrows(DdlException.class, () -> log.prepareChangelogSwitchIntent(stale).enqueue());
            Assertions.assertTrue(stale.cancelled().follows(stale));
        }
        Assertions.assertTrue(queue.isEmpty());
        EditLog.EditLogItem item = log.prepareChangelogSwitchIntent(stopping(active, 61)).enqueue();
        Assertions.assertSame(item, queue.remove());
        Assertions.assertTrue(queue.isEmpty());
    }

    @Test
    void reopenedPeriodRejectsStaleDisableAtReservationAndReplay() throws Exception {
        OlapTable active = recording(table, 41, START, 16);
        ChangelogSwitchInfo first = stopping(active, 50);
        EditLog.loadJournal(env, 1L, roundTrip(first));
        EditLog.loadJournal(env, 2L, roundTrip(first.disabled(new ChangelogSwitchInfo.ClosedPeriod(
                START, END, 3, 16, active.getNextVersion(), Map.of(4L, LAST)))));
        OlapTable reopened = recording(active, 60, END + 1, 61);
        long epoch = reopened.getChangelogPlanEpoch();
        // Even a submission already prepared outside the table lock must fail reservation.
        EditLog.ChangelogSubmission submission = Mockito.mock(EditLog.ChangelogSubmission.class);
        EditLog.EditLogItem item = Mockito.mock(EditLog.EditLogItem.class);
        Mockito.when(submission.enqueue()).thenReturn(item);
        Mockito.when(log.prepareChangelogSwitchIntent(Mockito.any())).thenReturn(submission);
        long logId = 3;
        for (long id : List.of(59L, 60L)) {
            ChangelogSwitchInfo stale = stopping(reopened, id);
            Assertions.assertThrows(DdlException.class, () -> env.recordChangelogSwitchIntent(stale));
            EditLog.loadJournal(env, logId++, roundTrip(stale));
            Assertions.assertFalse(reopened.hasPendingChangelogIntent());
            Assertions.assertNull(reopened.getChangelogSwitchIntent());
            Assertions.assertEquals(epoch, reopened.getChangelogPlanEpoch());
        }
        Mockito.verifyNoInteractions(submission);
        Assertions.assertEquals(60, reopened.getChangelogPeriodId());
        Assertions.assertEquals(61, reopened.getChangelogIndexMeta().getIndexId());
        Assertions.assertEquals(50, reopened.getRetiredChangelogPeriod(41).getJobId());

        ChangelogSwitchInfo next = stopping(reopened, 70);
        env.recordChangelogSwitchIntent(next);
        Mockito.verify(submission).enqueue();
        Mockito.verify(item).await();
        Assertions.assertSame(next, reopened.getChangelogSwitchIntent());
        EditLog.loadJournal(env, logId++, roundTrip(next));
        Assertions.assertSame(next, reopened.getChangelogSwitchIntent());
        EditLog.loadJournal(env, logId, roundTrip(next.disabled(new ChangelogSwitchInfo.ClosedPeriod(
                END + 1, END + 2, 3, 61, reopened.getNextVersion(), Map.of()))));
        Assertions.assertFalse(reopened.hasChangelog());
        Assertions.assertEquals(70, reopened.getRetiredChangelogPeriod(60).getJobId());
    }

    @Test
    void disableJournalRetiresOnceAndPreservesHistoryAcrossImages() throws Exception {
        OlapTable active = recording(table, 41, START, 16);
        Mockito.when(env.getEditLog()).thenReturn(log);
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            active.initAutoIncrementGenerator(1);
            active.replayAutoIncrementRange(Column.CHANGELOG_LSN_AUTO_INC_ID, 101);
        }
        ChangelogSwitchInfo job = stopping(active, 50);
        ChangelogSwitchInfo closed = job.disabled(new ChangelogSwitchInfo.ClosedPeriod(
                START, END, 3, 16, active.getNextVersion(), Map.of(4L, LAST)));
        Assertions.assertThrows(DdlException.class, () -> env.recordChangelogSwitchIntent(closed));
        EditLog.loadJournal(env, 1L, roundTrip(closed));
        Assertions.assertTrue(active.hasChangelog());
        EditLog.loadJournal(env, 2L, roundTrip(job));
        Assertions.assertTrue(active.hasChangelog());
        EditLog.loadJournal(env, 3L, roundTrip(closed));
        long epoch = active.getChangelogPlanEpoch();
        EditLog.loadJournal(env, 4L, roundTrip(closed));
        EditLog.loadJournal(env, 5L, roundTrip(job.cancelled()));
        Assertions.assertEquals(epoch, active.getChangelogPlanEpoch());
        Mockito.verify(env).onTableChanged(active);
        Mockito.verifyNoInteractions(log);
        Assertions.assertFalse(active.hasChangelog());
        Assertions.assertNull(active.getAutoIncrementGenerator());
        Assertions.assertNull(active.getIndexMetaByIndexId(16));
        Assertions.assertNull(active.getPartition(4L).getIndex(16));
        Assertions.assertFalse(active.getPartition(5L).hasEmptyChangelogPeriod(41));
        Assertions.assertNotNull(active.getPartition(4L).getIndex(3));

        OlapTable restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(active), OlapTable.class);
        Mockito.when(db.getTableOrMetaException(2L, Table.TableType.OLAP)).thenReturn(restored);
        EditLog.loadJournal(env, 6L, roundTrip(closed));
        Assertions.assertEquals(0, restored.getChangelogPlanEpoch());
        Assertions.assertEquals(0, restored.getChangelogPeriodId());
        Assertions.assertEquals(0, restored.getChangelogPeriodStartTso());
        Assertions.assertEquals(closed.getTarget(), restored.getChangelogConfig());
        Assertions.assertEquals(ChangelogSwitchInfo.State.DISABLED, restored.getChangelogSwitchIntent().getState());
        env.replayChangelogSwitchIntent(new ChangelogSwitchInfo(1, 2, 41, 0, 7, job.getPartitionVersions(),
                restored.getChangelogConfig(), target));
        Assertions.assertEquals(50, restored.getChangelogSwitchIntent().getJobId());
        ChangelogSwitchInfo next = new ChangelogSwitchInfo(1, 2, 51, 0, 7, job.getPartitionVersions(),
                restored.getChangelogConfig(), target);
        EditLog.loadJournal(env, 7L, roundTrip(next));
        Assertions.assertEquals(51, restored.getChangelogSwitchIntent().getTargetPeriodId());
        EditLog.loadJournal(env, 8L, roundTrip(next.cancelled()));
        ChangelogSwitchInfo retired = restored.getRetiredChangelogPeriod(41);
        Assertions.assertEquals(START, retired.getClosedPeriod().getStartTso());
        Assertions.assertEquals(END, retired.getClosedPeriod().getEndTso());
        Assertions.assertEquals(Map.of(4L, LAST), retired.getClosedPeriod().getLastCommits());
        Assertions.assertEquals(job.getPartitionVersions(), retired.getPartitionVersions());
        Assertions.assertEquals(List.of(164L), restored.getRetiredChangelogTabletIds(41, 4));
        Assertions.assertEquals(Map.of(1164L, 9L), restored.getRetiredChangelogReplicas(41, 164));
        verifyReopened(restored, job, closed);
    }

    private void verifyReopened(OlapTable restored, ChangelogSwitchInfo job, ChangelogSwitchInfo closed)
            throws Exception {
        OlapTable reopened = recording(restored, 60, END + 1, 61);
        EditLog.loadJournal(env, 9L, roundTrip(job));
        EditLog.loadJournal(env, 10L, roundTrip(closed));
        Assertions.assertEquals(60, reopened.getChangelogPeriodId());
        Assertions.assertEquals(61, reopened.getChangelogIndexMeta().getIndexId());
        Assertions.assertTrue(reopened.getPartition(4L).hasEmptyChangelogPeriod(60));
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            reopened.initAutoIncrementGenerator(1);
            Assertions.assertEquals(101L, reopened.getAutoIncrementGenerator()
                    .getAutoIncrementRange(Column.CHANGELOG_LSN_AUTO_INC_ID, 1, 0).first);
        }
        ChangelogSwitchInfo second = stopping(reopened, 70);
        EditLog.loadJournal(env, 11L, roundTrip(second));
        long stale = reopened.getNextVersion();
        reopened.updateVisibleVersionAndTime(stale, 123456);
        EditLog.loadJournal(env, 12L, roundTrip(second.disabled(
                new ChangelogSwitchInfo.ClosedPeriod(END + 1, END + 2, 3, 61, stale, Map.of()))));
        Assertions.assertTrue(reopened.hasChangelog());
        Assertions.assertNull(reopened.getRetiredChangelogPeriod(60));
        Assertions.assertNotNull(reopened.getPartition(4).getIndex(61));
        EditLog.loadJournal(env, 13L, roundTrip(second.disabled(
                new ChangelogSwitchInfo.ClosedPeriod(END + 1, END + 2, 3, 61,
                        reopened.getNextVersion(), Map.of()))));
        OlapTable twice = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(reopened), OlapTable.class);
        Assertions.assertEquals(END, twice.getRetiredChangelogPeriod(41).getClosedPeriod().getEndTso());
        Assertions.assertEquals(END + 1, twice.getRetiredChangelogPeriod(60).getClosedPeriod().getStartTso());
        Assertions.assertEquals(stale + 1, twice.getRetiredChangelogPeriod(60).getClosedPeriod().getNextTableVersion());
        Assertions.assertEquals(List.of(614L), twice.getRetiredChangelogTabletIds(60, 4));
    }

    @Test
    void replayCannotRedirectAnOldScanToBaseTabletsOrReviveArchivedBounds() throws Exception {
        OlapTable active = recording(table, 41, START, 16);
        OlapChangelogTableWrapper old = new OlapChangelogTableWrapper(active,
                Map.of(4L, new PartitionScanState(Pair.of(START, LAST + 1), null, null)));
        Partition partition = active.getPartition(4L);
        Assertions.assertSame(partition.getIndex(16), old.getPartitionIndex(partition, 16));
        Assertions.assertEquals(Pair.of(START, LAST + 1), old.getPartitionOffset(4));
        ChangelogSwitchInfo job = stopping(active, 50);
        EditLog.loadJournal(env, 1L, roundTrip(job));
        EditLog.loadJournal(env, 2L, roundTrip(job.disabled(
                new ChangelogSwitchInfo.ClosedPeriod(START, END, 3, 16,
                        active.getNextVersion(), Map.of(4L, LAST)))));
        Assertions.assertNull(partition.getIndex(16));
        Assertions.assertNotNull(partition.getIndex(3));
        Assertions.assertThrows(AnalysisException.class, () -> old.getPartitionIndex(partition, 16));
        Assertions.assertThrows(AnalysisException.class, () -> old.getPartitionOffset(4));

        // These images have no latest intent. Only the independently archived close can reject them.
        OlapTable reusedId = recording(active, 41, END + 1, 61);
        OlapTable overlap = recording(active, 60, END - 1, 61);
        OlapTable reusedBoundary = recording(active, 60, END, 61);
        for (OlapTable invalid : List.of(reusedId, overlap, reusedBoundary)) {
            Assertions.assertNull(invalid.getChangelogSwitchIntent());
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> new OlapChangelogTableWrapper(invalid));
            Assertions.assertTrue(error.getMessage().contains("Re-snapshot"));
        }
        OlapTable fresh = recording(active, 60, END + 1, 61);
        OlapChangelogTableWrapper current = new OlapChangelogTableWrapper(fresh);
        Partition live = fresh.getPartition(4L);
        Assertions.assertSame(live.getIndex(61), current.getPartitionIndex(live, 61));
        Assertions.assertThrows(AnalysisException.class, () -> current.getPartitionIndex(partition, 61));
        live.deleteRollupIndex(61);
        Assertions.assertThrows(AnalysisException.class, () -> current.getPartitionIndex(live, 61));
    }

    @Test
    void retiredLegacyPeriodFencesReuseEvenWithoutLastIntent() throws Exception {
        OlapTable active = recording(table, 0, 0, 16);
        ChangelogSwitchInfo job = stopping(active, 50);
        ChangelogSwitchInfo closed = job.disabled(new ChangelogSwitchInfo.ClosedPeriod(
                0, END, 3, 16, active.getNextVersion(), Map.of(4L, LAST)));
        EditLog.loadJournal(env, 1L, roundTrip(job));
        OlapTable prepared = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(active), OlapTable.class);
        Mockito.when(db.getTableOrMetaException(2L, Table.TableType.OLAP)).thenReturn(prepared);
        EditLog.loadJournal(env, 2L, roundTrip(closed));
        JsonObject image = GsonUtils.GSON.toJsonTree(prepared).getAsJsonObject();
        image.remove("changelogSwitchIntent");
        OlapTable restored = GsonUtils.GSON.fromJson(image, OlapTable.class);
        Mockito.when(db.getTableOrMetaException(2L, Table.TableType.OLAP)).thenReturn(restored);
        EditLog.loadJournal(env, 3L, roundTrip(job));
        EditLog.loadJournal(env, 4L, roundTrip(closed));
        EditLog.loadJournal(env, 5L, roundTrip(new ChangelogSwitchInfo(1, 2, 49, 0, 7,
                job.getPartitionVersions(), closed.getTarget(), target)));
        Assertions.assertNull(restored.getChangelogSwitchIntent());
        Assertions.assertEquals(END, restored.getRetiredChangelogPeriod(0).getClosedPeriod().getEndTso());
        Assertions.assertFalse(restored.hasChangelog());
    }

    @Test
    void divergentPartitionOrCancellationCannotPartiallyRetire() throws Exception {
        OlapTable active = recording(table, 41, START, 16);
        ChangelogSwitchInfo job = stopping(active, 50);
        ChangelogSwitchInfo closed = job.disabled(new ChangelogSwitchInfo.ClosedPeriod(
                START, END, 3, 16, active.getNextVersion(), Map.of(4L, LAST)));
        EditLog.loadJournal(env, 1L, roundTrip(job));
        EditLog.loadJournal(env, 2L, roundTrip(job.disabled(
                new ChangelogSwitchInfo.ClosedPeriod(START, END, 3, 16,
                        active.getNextVersion(), Map.of(4L, LAST - 1)))));
        Assertions.assertTrue(active.hasChangelog());
        active.getPartition(5L).setNextVersion(3);
        EditLog.loadJournal(env, 3L, roundTrip(closed));
        Assertions.assertNull(active.getRetiredChangelogPeriod(41));
        Assertions.assertNotNull(active.getPartition(4L).getIndex(16));
        Assertions.assertTrue(active.getPartition(5L).hasEmptyChangelogPeriod(41));
        active.getPartition(5L).setNextVersion(2);
        EditLog.loadJournal(env, 4L, roundTrip(job.cancelled()));
        EditLog.loadJournal(env, 5L, roundTrip(closed));
        Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, active.getChangelogSwitchIntent().getState());
        Assertions.assertTrue(active.hasChangelog());
        Assertions.assertEquals(41, active.getChangelogPeriodId());
        Mockito.verify(env, Mockito.never()).onTableChanged(active);
    }

    @Test
    void journalAndReplayPreserveOnlyIntent() throws Exception {
        ChangelogSwitchInfo first = prepare(11);
        JournalEntity entry = roundTrip(first);
        EditLog.loadJournal(env, 1L, entry);
        EditLog.loadJournal(env, 1L, entry);
        ChangelogSwitchInfo stored = table.getChangelogSwitchIntent();
        Assertions.assertEquals(11, stored.getTargetPeriodId());
        Assertions.assertEquals(Map.of(4L, 10L, 5L, 81L), stored.getPartitionVersions());
        Assertions.assertEquals(target, stored.getTarget());
        Assertions.assertEquals(0, table.getChangelogPeriodId());
        Assertions.assertFalse(table.hasChangelog());
        EditLog.loadJournal(env, 2L, roundTrip(first.cancelled()));
        EditLog.loadJournal(env, 1L, entry);
        Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, table.getChangelogSwitchIntent().getState());
        EditLog.loadJournal(env, 3L, roundTrip(prepare(12)));
        EditLog.loadJournal(env, 2L, roundTrip(first.cancelled()));
        Assertions.assertEquals(12, table.getChangelogSwitchIntent().getJobId());
        Mockito.verifyNoInteractions(log);
    }

    @Test
    void replayCannotInstallPriorPeriodEvenWithHigherJobId() throws Exception {
        JsonObject image = GsonUtils.GSON.toJsonTree(table).getAsJsonObject();
        image.addProperty("changelogPeriodId", 41L);
        image.addProperty("changelogPeriodStartTso", 1000L);
        OlapTable reopened = GsonUtils.GSON.fromJson(image, OlapTable.class);
        reopened.setChangelogConfig(target);
        Mockito.when(db.getTableOrMetaException(2L, Table.TableType.OLAP)).thenReturn(reopened);
        ChangelogSwitchInfo stale = new ChangelogSwitchInfo(1, 2, 53, 19, 7, Map.of(4L, 10L), target, source);
        env.replayChangelogSwitchIntent((ChangelogSwitchInfo) roundTrip(stale).getData());
        Assertions.assertNull(reopened.getChangelogSwitchIntent());
        ChangelogSwitchInfo current = new ChangelogSwitchInfo(1, 2, 54, 41, 7, Map.of(4L, 10L), target, source);
        env.replayChangelogSwitchIntent(current);
        env.replayChangelogSwitchIntent(stale.cancelled());
        Assertions.assertEquals(54, reopened.getChangelogSwitchIntent().getJobId());
        Assertions.assertEquals(ChangelogSwitchInfo.State.PREPARING, reopened.getChangelogSwitchIntent().getState());
        Assertions.assertEquals(41, reopened.getChangelogPeriodId());
        Assertions.assertEquals(1000, reopened.getChangelogPeriodStartTso());
        Assertions.assertEquals(target, reopened.getChangelogConfig());
        Mockito.verifyNoInteractions(log);
    }

    @Test
    void oldAndNewImages() throws Exception {
        JsonObject legacy = GsonUtils.GSON.toJsonTree(table).getAsJsonObject();
        legacy.remove("changelogPeriodId");
        legacy.remove("changelogPeriodStartTso");
        legacy.remove("changelogSwitchIntent");
        OlapTable old = GsonUtils.GSON.fromJson(legacy, OlapTable.class);
        Assertions.assertEquals(0, old.getChangelogPeriodId());
        Assertions.assertEquals(0, old.getChangelogPeriodStartTso());
        Assertions.assertNull(old.getChangelogSwitchIntent());
        Assertions.assertEquals(source, old.getChangelogConfig());
        env.replayChangelogSwitchIntent(prepare(21));
        env.replayChangelogSwitchIntent(prepare(21).cancelled());
        OlapTable recovered = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table), OlapTable.class);
        Assertions.assertEquals(ChangelogSwitchInfo.State.CANCELLED, recovered.getChangelogSwitchIntent().getState());
        Assertions.assertEquals(21, recovered.getChangelogSwitchIntent().getTargetPeriodId());
        Assertions.assertFalse(prepare(21).follows(recovered.getChangelogSwitchIntent()));
    }

    @Test
    void unflushedPreparationIsInvisibleAndCannotBeCancelled() throws Exception {
        EditLog.EditLogItem item = Mockito.mock(EditLog.EditLogItem.class);
        ChangelogSwitchInfo first = prepare(30);
        Mockito.when(log.prepareChangelogSwitchIntent(first)).thenReturn(() -> item);
        Mockito.when(item.await()).thenAnswer(invocation -> {
            Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
            Assertions.assertNull(table.getChangelogSwitchIntent());
            Assertions.assertThrows(DdlException.class, () -> env.recordChangelogSwitchIntent(first.cancelled()));
            return 42L;
        });
        env.recordChangelogSwitchIntent(first);
        Assertions.assertSame(first, table.getChangelogSwitchIntent());
    }

    @Test
    void leaderLossAndFailedSubmissionLeaveNoDispatchableIntent() throws Exception {
        ChangelogSwitchInfo first = prepare(30);
        Mockito.when(log.prepareChangelogSwitchIntent(first)).thenReturn(() -> {
            throw new IllegalStateException("unavailable");
        });
        Assertions.assertThrows(IllegalStateException.class, () -> env.recordChangelogSwitchIntent(first));
        Assertions.assertNull(table.getChangelogSwitchIntent());
        Mockito.when(env.isMaster()).thenReturn(false);
        Assertions.assertThrows(DdlException.class, () -> env.recordChangelogSwitchIntent(prepare(31)));
    }

    @Test
    void newLeaderTermDuringPreparationRequiresFreshSubmission() throws Exception {
        changeOwnerDuringPreparation(false);
    }

    @Test
    void replacingTheJournalDuringPreparationRequiresFreshSubmission() throws Exception {
        changeOwnerDuringPreparation(true);
    }

    private void changeOwnerDuringPreparation(boolean replaceJournal) throws Exception {
        ChangelogSwitchInfo first = prepare(30);
        EditLog current = replaceJournal ? Mockito.mock(EditLog.class) : log;
        EditLog.ChangelogSubmission stale = Mockito.mock(EditLog.ChangelogSubmission.class);
        EditLog.EditLogItem item = Mockito.mock(EditLog.EditLogItem.class);
        Mockito.when(stale.enqueue()).thenReturn(item);
        Mockito.when(env.getEpoch()).thenReturn(4L);
        Mockito.doCallRealMethod().when(env).setEditLog(Mockito.any());
        Mockito.when(log.prepareChangelogSwitchIntent(first)).thenAnswer(call -> {
            Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
            if (replaceJournal) {
                env.setEditLog(current);
            } else {
                Mockito.when(env.getEpoch()).thenReturn(5L);
            }
            return stale;
        });

        Assertions.assertThrows(DdlException.class, () -> env.recordChangelogSwitchIntent(first));
        Mockito.verify(stale, Mockito.never()).enqueue();
        Assertions.assertFalse(table.hasPendingChangelogIntent());
        Assertions.assertNull(table.getChangelogSwitchIntent());
        Mockito.doReturn((EditLog.ChangelogSubmission) () -> item).when(current).prepareChangelogSwitchIntent(first);
        env.recordChangelogSwitchIntent(first);
        Mockito.verify(item).await();
        Assertions.assertSame(first, table.getChangelogSwitchIntent());
    }

    @Test
    void leaderChecksGenerationAndWaitsOutsideTableLock() throws Exception {
        EditLog.EditLogItem item = Mockito.mock(EditLog.EditLogItem.class);
        Mockito.when(log.prepareChangelogSwitchIntent(Mockito.any())).thenAnswer(invocation -> {
            Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
            return (EditLog.ChangelogSubmission) () -> {
                Assertions.assertTrue(table.isWriteLockHeldByCurrentThread());
                return item;
            };
        });
        Mockito.when(item.await()).thenAnswer(invocation -> {
            Assertions.assertFalse(table.isWriteLockHeldByCurrentThread());
            return 42L;
        });
        ChangelogSwitchInfo first = prepare(30);
        env.recordChangelogSwitchIntent(first);
        Assertions.assertThrows(DdlException.class, () -> env.recordChangelogSwitchIntent(prepare(31)));
        env.recordChangelogSwitchIntent(first.cancelled());
        ChangelogSwitchInfo stale = prepare(32);
        table.getChangelogConfig().setConfigVersion(88);
        Assertions.assertThrows(DdlException.class, () -> env.recordChangelogSwitchIntent(stale));
        Mockito.verify(item, Mockito.times(2)).await();
        Assertions.assertEquals(0, table.getChangelogPeriodId());
        Assertions.assertEquals(88, table.getChangelogConfig().getConfigVersion());
    }
}

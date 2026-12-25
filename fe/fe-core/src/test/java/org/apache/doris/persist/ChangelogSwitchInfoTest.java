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

import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.SinglePartitionInfo;
import org.apache.doris.catalog.Table;
import org.apache.doris.common.DdlException;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.journal.JournalEntity;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.service.FrontendServiceImpl;
import org.apache.doris.thrift.TAutoIncrementRangeRequest;
import org.apache.doris.thrift.TAutoIncrementRangeResult;
import org.apache.doris.thrift.TChangelogWriteColumnMapping;
import org.apache.doris.thrift.TChangelogWriteColumnMappings;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TStorageType;
import org.apache.doris.transaction.ChangelogWriteMapping;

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
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

class ChangelogSwitchInfoTest {
    private final Env env = Mockito.mock(Env.class);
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

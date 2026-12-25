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

import org.apache.doris.binlog.BinlogManager;
import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.SinglePartitionInfo;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.journal.JournalEntity;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.OperationType;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.statistics.analysis.AnalysisManager;
import org.apache.doris.thrift.TStorageType;
import org.apache.doris.tso.TSOTimestamp;

import com.google.gson.JsonObject;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.List;

class ChangelogPeriodReplayTest {
    private static final long START = TSOTimestamp.composeRealTso(1700000000000L, 1);

    private OlapTable image(OlapTable table) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        table.write(new DataOutputStream(bytes));
        return OlapTable.read(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
    }

    private JournalEntity visible(long version, long tso) throws Exception {
        return journal(version, tso, TransactionStatus.VISIBLE, 0, -1);
    }

    private JournalEntity journal(long version, long tso, TransactionStatus status,
            long baseOnlyJob, long stagedTso) throws Exception {
        TransactionState txn = new TransactionState(1, List.of(2L), 100 + version, "load_" + version, null,
                TransactionState.LoadJobSourceType.FRONTEND,
                new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, 0, "localhost", 1),
                -1, 60000);
        TableCommitInfo info = new TableCommitInfo(2);
        info.setVersion(version);
        info.setVersionTime(1000 + version);
        info.setCommitTSO(tso);
        if (baseOnlyJob > 0) {
            info.markBaseOnly(baseOnlyJob);
            info.stageCommitTime(stagedTso);
        }
        info.addPartitionCommitInfo(new PartitionCommitInfo(4, "", version, 1000 + version, false, tso));
        txn.putIdToTableCommitInfo(2, info);
        txn.setCommitTSO(tso);
        txn.setTransactionStatus(status);
        JournalEntity entry = new JournalEntity();
        entry.setOpCode(OperationType.OP_UPSERT_TRANSACTION_STATE);
        entry.setData(txn);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        entry.write(new DataOutputStream(bytes));
        JournalEntity read = new JournalEntity();
        read.readFields(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
        return read;
    }

    @FunctionalInterface
    private interface Replay {
        void run(Env env, GlobalTransactionMgr manager, OlapTable restored) throws Exception;
    }

    private void withImage(long baseline, Replay replay) throws Exception {
        Column key = new Column("k", PrimitiveType.INT);
        key.setIsKey(true);
        OlapTable table = new OlapTable(2, "t", List.of(key), KeysType.DUP_KEYS,
                new SinglePartitionInfo(), new RandomDistributionInfo(1));
        table.setBaseIndexId(3);
        table.setIndexMeta(3, "t", List.of(key), 7, 42, (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS);
        table.setChangelogConfig(new ChangelogConfig(true, 10, false));
        table.setIndexMeta(16, "changes", List.of(key), 7, 43, (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS);
        table.setChangelogIndexMeta(table.getIndexMetaByIndexId(16), "changes");
        Partition partition = new Partition(4, "p", new MaterializedIndex(3, MaterializedIndex.IndexState.NORMAL),
                new RandomDistributionInfo(1));
        MaterializedIndex companion = new MaterializedIndex(16, MaterializedIndex.IndexState.NORMAL);
        companion.setIsChangelog(true);
        partition.createRollupIndex(companion);
        partition.setVisibleVersionAndTime(8, 1008, baseline);
        partition.setNextVersion(9);
        partition.recordEmptyChangelogPeriod(27, 8);
        table.addPartition(partition);
        // Seed a published image only. A preparation intent cannot establish an activation boundary.
        JsonObject json = GsonUtils.GSON.toJsonTree(table).getAsJsonObject();
        json.addProperty("changelogPeriodId", 27);
        json.addProperty("changelogPeriodStartTso", START);
        OlapTable restored = image(GsonUtils.GSON.fromJson(json, OlapTable.class));
        Assertions.assertTrue(restored.getPartition(4).hasEmptyChangelogPeriod(27));

        Database db = new Database(1, "db");
        Assertions.assertTrue(db.registerTable(restored));
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(catalog.getDbOrMetaException(1L)).thenReturn(db);
        Mockito.when(env.getAnalysisManager()).thenReturn(Mockito.mock(AnalysisManager.class));
        Mockito.when(env.getBinlogManager()).thenReturn(Mockito.mock(BinlogManager.class));
        GlobalTransactionMgr manager = new GlobalTransactionMgr(env);
        manager.addDatabaseTransactionMgr(1L);
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            current.when(Env::getCurrentGlobalTransactionMgr).thenReturn(manager);
            replay.run(env, manager, restored);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void replayOfBaselinePreservesEmptyPeriodUntilFirstChange(boolean timestamped) throws Exception {
        long baseline = timestamped ? START - 1 : -1L;
        withImage(baseline, (env, manager, restored) -> {
            EditLog.loadJournal(env, 11L, visible(8, baseline));
            OlapTable checkpoint = image(restored);
            Assertions.assertEquals(27, checkpoint.getChangelogPeriodId());
            Assertions.assertEquals(START, checkpoint.getChangelogPeriodStartTso());
            Assertions.assertEquals(baseline, checkpoint.getPartition(4).getTso());
            Assertions.assertTrue(checkpoint.getPartition(4).hasEmptyChangelogPeriod(27));

            // The normal setter must still invalidate the proof even for the identical tuple.
            checkpoint.getPartition(4).updateVisibleVersionAndTime(8, 1008, baseline);
            Assertions.assertFalse(checkpoint.getPartition(4).hasEmptyChangelogPeriod(27));

            restored.getPartition(4).setNextVersion(10);
            EditLog.loadJournal(env, 12L, visible(9, START));
            OlapTable changed = image(restored);
            Assertions.assertEquals(27, changed.getChangelogPeriodId());
            Assertions.assertEquals(START, changed.getChangelogPeriodStartTso());
            Assertions.assertEquals(9, changed.getPartition(4).getVisibleVersion());
            Assertions.assertEquals(START, changed.getPartition(4).getTso());
            Assertions.assertFalse(changed.getPartition(4).hasEmptyChangelogPeriod(27));
        });
    }

    @Test
    void conflictingBaselineInvalidatesOnlyTheEmptyPeriodProof() throws Exception {
        withImage(START - 10, (env, manager, restored) -> {
            EditLog.loadJournal(env, 11L, visible(8, START - 11));
            Partition partition = image(restored).getPartition(4);
            Assertions.assertFalse(partition.hasEmptyChangelogPeriod(27));
            Assertions.assertEquals(8, partition.getVisibleVersion());
            Assertions.assertEquals(1008, partition.getVisibleVersionTime());
            Assertions.assertEquals(START - 10, partition.getTso());
        });
    }

    @Test
    void delayedVisibleCannotMoveNewPeriodBehindItsFirstEvent() throws Exception {
        withImage(START - 10, (env, manager, restored) -> {
            restored.getPartition(4).setNextVersion(10);
            EditLog.loadJournal(env, 12L, visible(9, START));
            EditLog.loadJournal(env, 13L, visible(8, START - 10));
            OlapTable checkpoint = image(restored);
            Assertions.assertAll(
                    () -> Assertions.assertEquals(9, checkpoint.getPartition(4).getVisibleVersion()),
                    () -> Assertions.assertEquals(START, checkpoint.getPartition(4).getTso()),
                    () -> Assertions.assertEquals(10, checkpoint.getNextVersion()),
                    () -> Assertions.assertEquals(10, checkpoint.getPartition(4).getNextVersion()));
            restored.getPartition(4).setNextVersion(11);
            EditLog.loadJournal(env, 14L, visible(10, START + 1));
            Assertions.assertEquals(START + 1, restored.getPartition(4).getTso());
            Assertions.assertEquals(11, restored.getNextVersion());
        });
    }

    @Test
    void delayedBaseOnlyVisibleCannotEraseInstalledPrivateTimestamp() throws Exception {
        withImage(-1, (env, manager, restored) -> {
            // Activation installs the derived timestamp without allocating another base version.
            Partition partition = restored.getPartition(4);
            partition.setVisibleVersionAndTime(8, 1008, START);
            restored.updateVisibleVersionAndTime(8, 1008);
            JournalEntity late = journal(8, -1, TransactionStatus.VISIBLE, 27, START);
            EditLog.loadJournal(env, 15L, late);
            OlapTable checkpoint = image(restored);
            Assertions.assertEquals(START, checkpoint.getPartition(4).getTso());
            Assertions.assertFalse(checkpoint.getPartition(4).hasEmptyChangelogPeriod(27));
            Assertions.assertEquals(8, checkpoint.getPartition(4).getVisibleVersion());
            Assertions.assertEquals(-1, ((TransactionState) late.getData()).getCommitTSO());
        });
    }

    @Test
    void delayedCommitCannotReviveFinishedLoadOrRewindNextVersion() throws Exception {
        withImage(-1, (env, manager, restored) -> {
            EditLog.loadJournal(env, 16L, visible(8, -1));
            restored.getPartition(4).setNextVersion(10);
            EditLog.loadJournal(env, 17L, visible(9, START));
            EditLog.loadJournal(env, 18L, journal(8, -1, TransactionStatus.COMMITTED, 0, -1));
            Assertions.assertAll(
                    () -> Assertions.assertEquals(TransactionStatus.VISIBLE,
                            manager.getTransactionState(1, 108).getTransactionStatus()),
                    () -> Assertions.assertTrue(manager.getUnFinishedPreviousLoad(Long.MAX_VALUE, 1, List.of())
                            .isEmpty()),
                    () -> Assertions.assertEquals(10, restored.getPartition(4).getNextVersion()),
                    () -> Assertions.assertEquals(START, restored.getPartition(4).getTso()));
        });
    }

    @Test
    void unknownOldCommitCannotRewindPartitionOrProveCompletion() throws Exception {
        withImage(START - 10, (env, manager, restored) -> {
            restored.getPartition(4).setNextVersion(10);
            EditLog.loadJournal(env, 19L, visible(9, START));
            EditLog.loadJournal(env, 20L, journal(8, START - 10, TransactionStatus.COMMITTED, 0, -1));
            Assertions.assertEquals(TransactionStatus.COMMITTED, manager.getTransactionState(1, 108)
                    .getTransactionStatus());
            Assertions.assertEquals(10, restored.getPartition(4).getNextVersion());
            Assertions.assertEquals(START, restored.getPartition(4).getTso());
        });
    }
}

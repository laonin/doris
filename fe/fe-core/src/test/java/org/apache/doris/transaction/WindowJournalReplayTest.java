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
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTableFactory;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.SinglePartitionInfo;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.journal.JournalEntity;
import org.apache.doris.mtmv.MTMVPartitionInfo;
import org.apache.doris.mtmv.MTMVService;
import org.apache.doris.mtmv.ivm.window.WatermarkState;
import org.apache.doris.mtmv.ivm.window.WindowCommit;
import org.apache.doris.mtmv.ivm.window.WindowProgress;
import org.apache.doris.mtmv.ivm.window.WindowPublication;
import org.apache.doris.mtmv.ivm.window.WindowRepairState;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Cut;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.OperationType;
import org.apache.doris.statistics.analysis.AnalysisManager;
import org.apache.doris.thrift.TStorageType;
import org.apache.doris.tso.TSOTimestamp;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;

class WindowJournalReplayTest {
    private static final long DB_ID = 1;
    private static final long MV_ID = 2;
    private static final long INDEX_ID = 3;
    private static final long PARTITION_ID = 4;
    private static final long TXN_ID = 100;
    private static final long PREVIOUS_VERSION = 8;
    private static final long RESULT_VERSION = PREVIOUS_VERSION + 1;
    private static final long COMMIT_TIME = 1700000000000L;
    private static final long COMMIT_TSO = TSOTimestamp.composeRealTso(COMMIT_TIME, 1);

    @Test
    void committedWindowBecomesVisibleWithItsResultAfterImageRecovery() throws Exception {
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getMtmvService()).thenReturn(Mockito.mock(MTMVService.class));
        Mockito.when(env.getAnalysisManager()).thenReturn(Mockito.mock(AnalysisManager.class));
        Mockito.when(env.getBinlogManager()).thenReturn(Mockito.mock(BinlogManager.class));

        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            MTMV mv = newView();
            GlobalTransactionMgr manager = register(env, current, mv);

            TransactionState txn = new TransactionState(DB_ID, List.of(MV_ID), TXN_ID, "window_result", null,
                    TransactionState.LoadJobSourceType.FRONTEND,
                    new TransactionState.TxnCoordinator(TransactionState.TxnSourceType.FE, 0, "localhost", 1),
                    -1, 60000);
            Assertions.assertEquals(TransactionStatus.PREPARE, txn.getTransactionStatus());
            EditLog.loadJournal(env, 10L, journal(txn));

            WindowCommit window = windowCommit();
            txn.attachWindowCommit(window);
            TableCommitInfo info = new TableCommitInfo(MV_ID);
            info.setVersion(RESULT_VERSION);
            info.setVersionTime(COMMIT_TIME);
            info.setCommitTSO(COMMIT_TSO);
            info.addPartitionCommitInfo(new PartitionCommitInfo(
                    PARTITION_ID, "", RESULT_VERSION, COMMIT_TIME, false, COMMIT_TSO));
            txn.putIdToTableCommitInfo(MV_ID, info);
            txn.setCommitTSO(COMMIT_TSO);
            txn.setCommitTime(COMMIT_TIME);
            txn.setTransactionStatus(TransactionStatus.COMMITTED);
            EditLog.loadJournal(env, 11L, journal(txn));
            assertPending(mv);

            // Restore both durable images into a fresh catalog and transaction manager before replaying VISIBLE.
            ByteArrayOutputStream mvImage = new ByteArrayOutputStream();
            mv.write(new DataOutputStream(mvImage));
            MTMV restored = (MTMV) OlapTable.read(input(mvImage));
            ByteArrayOutputStream transactionImage = new ByteArrayOutputStream();
            manager.write(new DataOutputStream(transactionImage));
            GlobalTransactionMgr recoveredManager = register(env, current, restored);
            recoveredManager.readFields(input(transactionImage));

            assertPending(restored);
            TransactionState recovered = recoveredManager.getTransactionState(DB_ID, TXN_ID);
            Assertions.assertEquals(TransactionStatus.COMMITTED, recovered.getTransactionStatus());
            Assertions.assertEquals(window.encode(), recovered.getWindowCommit());

            txn.setFinishTime(COMMIT_TIME + 1);
            txn.setTransactionStatus(TransactionStatus.VISIBLE);
            EditLog.loadJournal(env, 12L, journal(txn));

            WindowPublication publication = restored.getWindowPublication();
            WindowCommit visible = publication.visible();
            Assertions.assertNotNull(visible);
            Assertions.assertAll(
                    () -> Assertions.assertFalse(publication.publishing()),
                    () -> Assertions.assertEquals(TXN_ID, visible.transactionId()),
                    () -> Assertions.assertEquals(window.next(), visible.next()),
                    () -> Assertions.assertEquals(RESULT_VERSION,
                            restored.getPartition(PARTITION_ID).getVisibleVersion()),
                    () -> Assertions.assertEquals(TransactionStatus.VISIBLE,
                            recoveredManager.getTransactionState(DB_ID, TXN_ID).getTransactionStatus()));
        }
    }

    private static MTMV newView() {
        Column key = new Column("k", PrimitiveType.INT, true);
        RandomDistributionInfo distribution = new RandomDistributionInfo(1);
        MTMV mv = (MTMV) new OlapTableFactory().init(TableType.MATERIALIZED_VIEW, false)
                .withTableId(MV_ID)
                .withTableName("window_mv")
                .withSchema(List.of(key))
                .withKeysType(KeysType.DUP_KEYS)
                .withPartitionInfo(new SinglePartitionInfo())
                .withDistributionInfo(distribution)
                .withEnableIvm(true)
                .withMvProperties(Map.of())
                .build();
        mv.setMvPartitionInfo(new MTMVPartitionInfo());
        mv.setBaseIndexId(INDEX_ID);
        mv.setIndexMeta(INDEX_ID, mv.getName(), List.of(key), 0, 0, (short) 1,
                TStorageType.COLUMN, KeysType.DUP_KEYS);
        Partition partition = new Partition(PARTITION_ID, mv.getName(),
                new MaterializedIndex(INDEX_ID, MaterializedIndex.IndexState.NORMAL), distribution);
        partition.setVisibleVersionAndTime(PREVIOUS_VERSION, COMMIT_TIME - 1, -1);
        partition.setNextVersion(RESULT_VERSION);
        mv.addPartition(partition);
        return mv;
    }

    private static GlobalTransactionMgr register(Env env, MockedStatic<Env> current, MTMV mv) {
        InternalCatalog catalog = new InternalCatalog();
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        GlobalTransactionMgr manager = new GlobalTransactionMgr(env);
        current.when(Env::getCurrentGlobalTransactionMgr).thenReturn(manager);
        Database db = new Database(DB_ID, "db");
        catalog.replayCreateDb(db, null);
        Assertions.assertTrue(db.registerTable(mv));
        return manager;
    }

    private static WindowCommit windowCommit() {
        WatermarkState watermark = WatermarkState.restore(OptionalLong.of(COMMIT_TIME - 1000),
                Map.of(7L, new WatermarkState.PartitionProgress(
                        1, OptionalLong.of(COMMIT_TIME), false, COMMIT_TIME)));
        WindowProgress progress = new WindowProgress(new Cut(6, 1, COMMIT_TSO), watermark);
        return new WindowCommit(MV_ID, TXN_ID, 0, 1, 0, progress,
                WindowRepairState.restore(1, COMMIT_TSO, Set.of()));
    }

    private static void assertPending(MTMV mv) {
        Assertions.assertTrue(mv.isIvm());
        WindowPublication publication = mv.getWindowPublication();
        Assertions.assertNotNull(publication);
        Assertions.assertAll(
                () -> Assertions.assertTrue(publication.publishing()),
                () -> Assertions.assertNull(publication.visible()),
                () -> Assertions.assertEquals(PREVIOUS_VERSION, mv.getPartition(PARTITION_ID).getVisibleVersion()),
                () -> Assertions.assertEquals(RESULT_VERSION + 1, mv.getPartition(PARTITION_ID).getNextVersion()));
    }

    private static JournalEntity journal(TransactionState txn) throws Exception {
        JournalEntity entry = new JournalEntity();
        entry.setOpCode(OperationType.OP_UPSERT_TRANSACTION_STATE);
        entry.setData(txn);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        entry.write(new DataOutputStream(bytes));
        JournalEntity read = new JournalEntity();
        read.readFields(input(bytes));
        return read;
    }

    private static DataInputStream input(ByteArrayOutputStream bytes) {
        return new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
    }
}

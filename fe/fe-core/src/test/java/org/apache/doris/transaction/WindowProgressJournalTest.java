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

import org.apache.doris.alter.Alter;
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
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.Config;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.journal.Journal;
import org.apache.doris.journal.JournalEntity;
import org.apache.doris.mtmv.MTMVPartitionInfo;
import org.apache.doris.mtmv.MTMVService;
import org.apache.doris.mtmv.ivm.window.WatermarkState;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Key;
import org.apache.doris.mtmv.ivm.window.WindowCommit;
import org.apache.doris.mtmv.ivm.window.WindowProgress;
import org.apache.doris.mtmv.ivm.window.WindowPublication;
import org.apache.doris.mtmv.ivm.window.WindowRefreshBatch.Candidate;
import org.apache.doris.mtmv.ivm.window.WindowRefreshBatch.Replacement;
import org.apache.doris.mtmv.ivm.window.WindowRepairState;
import org.apache.doris.mtmv.ivm.window.WindowRepairState.Component;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Cut;
import org.apache.doris.persist.AlterMTMV;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.EditLog.EditLogItem;
import org.apache.doris.persist.OperationType;
import org.apache.doris.thrift.TStorageType;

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
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.TimeUnit;

class WindowProgressJournalTest {
    private static final long DB_ID = 1;
    private static final long VIEW_ID = 2;
    private static final long EPOCH = 3;
    private static final long INDEX_ID = 30;
    private static final long PARTITION_ID = 31;
    private static final long PREVIOUS_TXN = 100;
    private static final long NEW_TXN = 102;
    private static final WindowProgress START = progress(1, 10);
    private static final WindowProgress NEXT = progress(1, 20);
    private static final WindowRepairState<String> REPAIRS = WindowRepairState.restore(1, 20,
            Set.of(new Component<>(Set.of(new Key<>("late", 0, 100)), 20, 20)));
    private static final Candidate<String> BATCH = new Candidate<>(START, NEXT, REPAIRS, Map.of(), 1);

    @Test
    void realAlterEditRoundTripsFromAnEarlierImage() throws Exception {
        verifyProgressReplay(null);
    }

    @Test
    void progressOnlyEditPreservesTheSourceIdentityOnReplay() throws Exception {
        verifyProgressReplay("f1".repeat(32));
    }

    private void verifyProgressReplay(String identity) throws Exception {
        boolean batchEdit = Config.enable_batch_editlog;
        Config.enable_batch_editlog = false;
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
            Fixture fixture = new Fixture(current, identity);
            EditLog log = Mockito.mock(EditLog.class, Mockito.CALLS_REAL_METHODS);
            Journal journal = Mockito.mock(Journal.class);
            Deencapsulation.setField(log, "journal", journal);
            Deencapsulation.setField(log, "lastEditLogRollTimeMs", System.currentTimeMillis());
            Mockito.doReturn(1).when(log).getNumEditStreams();
            Mockito.when(fixture.env.getEditLog()).thenReturn(log);
            JournalEntity[] recorded = new JournalEntity[1];
            Mockito.when(journal.write(Mockito.eq(OperationType.OP_ALTER_MTMV), Mockito.any(AlterMTMV.class)))
                    .thenAnswer(call -> {
                        recorded[0] = roundTrip(call.getArgument(1));
                        return 7L;
                    });

            MTMV before = image(fixture.view);
            long prefix = fixture.view.getNextSequencePrefix();
            long version = fixture.view.getVisibleVersion();
            long partitionVersion = fixture.view.getPartition(PARTITION_ID).getVisibleVersion();
            WindowCommit published = fixture.view.publishWindowProgress(BATCH, EPOCH, PREVIOUS_TXN);
            Assertions.assertEquals(identity, published.sourceIdentity());
            Assertions.assertEquals(NEW_TXN, published.transactionId());
            Assertions.assertEquals(NEXT, published.next());
            Assertions.assertEquals(REPAIRS.components(), published.repairs().components());
            Assertions.assertEquals(published.encode(), fixture.view.getWindowPublication().visible().encode());
            Assertions.assertEquals(prefix, fixture.view.getNextSequencePrefix());
            Assertions.assertEquals(version, fixture.view.getVisibleVersion());
            Mockito.verify(journal).write(Mockito.eq(OperationType.OP_ALTER_MTMV), Mockito.any(AlterMTMV.class));

            fixture.register(before);
            EditLog.loadJournal(fixture.env, 7L, recorded[0]);
            EditLog.loadJournal(fixture.env, 7L, recorded[0]);
            Assertions.assertEquals(published.encode(), before.getWindowPublication().visible().encode());
            Assertions.assertEquals(prefix, before.getNextSequencePrefix());
            Assertions.assertEquals(version, before.getVisibleVersion());
            Assertions.assertEquals(partitionVersion, before.getPartition(PARTITION_ID).getVisibleVersion());
            Assertions.assertFalse(before.getWindowPublication().publishing());
        } finally {
            Config.enable_batch_editlog = batchEdit;
        }
    }

    @Test
    void acknowledgementGatesVisibilityAndSerializesResultAndProgressWriters() throws Exception {
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
            Fixture fixture = new Fixture(current);
            EditLog log = Mockito.mock(EditLog.class);
            EditLogItem item = Mockito.mock(EditLogItem.class);
            Mockito.when(fixture.env.getEditLog()).thenReturn(log);
            Mockito.when(log.submitEdit(Mockito.eq(OperationType.OP_ALTER_MTMV), Mockito.any(AlterMTMV.class)))
                    .thenReturn(item);
            Mockito.when(item.await()).thenAnswer(call -> {
                MTMV view = fixture.view;
                Assertions.assertFalse(view.isWriteLockHeldByCurrentThread());
                Database db = (Database) view.getDatabase();
                Assertions.assertTrue(db.tryWriteLock(0, TimeUnit.MILLISECONDS));
                db.writeUnlock();
                WindowPublication state = view.getWindowPublication();
                Assertions.assertTrue(state.publishing());
                Assertions.assertEquals(PREVIOUS_TXN, state.visible().transactionId());
                Assertions.assertThrows(IllegalStateException.class, () -> state.checkNext(
                        new WindowCommit(VIEW_ID, NEW_TXN + 1, PREVIOUS_TXN, EPOCH, 10, NEXT, REPAIRS)));
                Assertions.assertThrows(IllegalStateException.class,
                        () -> view.publishWindowProgress(BATCH, EPOCH, PREVIOUS_TXN));
                WindowPublication restored = image(view).getWindowPublication();
                Assertions.assertFalse(restored.publishing());
                Assertions.assertEquals(PREVIOUS_TXN, restored.visible().transactionId());
                return 7L;
            });

            fixture.view.publishWindowProgress(BATCH, EPOCH, PREVIOUS_TXN);
            Assertions.assertFalse(fixture.view.getWindowPublication().publishing());
            Mockito.verify(log).submitEdit(Mockito.eq(OperationType.OP_ALTER_MTMV), Mockito.any(AlterMTMV.class));
        }
    }

    @Test
    void stalePendingAndOrdinaryTargetsCannotPublish() throws Exception {
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class)) {
            Fixture fixture = new Fixture(current);
            MTMV view = fixture.view;
            EditLog log = Mockito.mock(EditLog.class);
            Mockito.when(fixture.env.getEditLog()).thenReturn(log);
            Assertions.assertThrows(IllegalStateException.class,
                    () -> view.publishWindowProgress(BATCH, EPOCH - 1, PREVIOUS_TXN));
            Mockito.when(fixture.env.isMaster()).thenReturn(false);
            Assertions.assertThrows(IllegalStateException.class,
                    () -> view.publishWindowProgress(BATCH, EPOCH, PREVIOUS_TXN));
            Mockito.when(fixture.env.isMaster()).thenReturn(true);
            Assertions.assertThrows(IllegalStateException.class,
                    () -> view.publishWindowProgress(BATCH, EPOCH, PREVIOUS_TXN - 1));
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> view.publishWindowProgress(new Candidate<>(START, NEXT, REPAIRS, Map.of(), 0),
                            EPOCH, PREVIOUS_TXN));
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> view.publishWindowProgress(new Candidate<>(START, NEXT, REPAIRS,
                            Map.of(new Key<>("changed", 0, 100),
                                    new Replacement(Optional.empty(), Optional.empty())), 1), EPOCH, PREVIOUS_TXN));
            Assertions.assertThrows(IllegalStateException.class,
                    () -> view.publishWindowProgress(
                            new Candidate<>(progress(2, 10), NEXT, REPAIRS, Map.of(), 1), EPOCH, PREVIOUS_TXN));

            WindowCommit gap = new WindowCommit(VIEW_ID, NEW_TXN, 99, EPOCH, 10, NEXT, REPAIRS);
            AlterMTMV gapEdit = AlterMTMV.windowProgress(new TableNameInfo("db", view.getName()), DB_ID, gap.encode());
            Assertions.assertThrows(IllegalStateException.class,
                    () -> fixture.env.getAlterInstance().processAlterMTMV(gapEdit, true));
            WindowCommit wrongView = new WindowCommit(VIEW_ID + 1, NEW_TXN, PREVIOUS_TXN, EPOCH, 10, NEXT, REPAIRS);
            Assertions.assertThrows(IllegalStateException.class, () -> view.replayWindowProgress(wrongView.encode()));
            WindowCommit rowCommit = new WindowCommit(VIEW_ID, NEW_TXN, PREVIOUS_TXN, EPOCH, 10, NEXT, REPAIRS);
            install(view, view.getWindowPublication().advance(rowCommit.encode(), NEW_TXN, VIEW_ID, false));
            Assertions.assertThrows(IllegalStateException.class,
                    () -> view.publishWindowProgress(BATCH, EPOCH, PREVIOUS_TXN));
            Assertions.assertThrows(IllegalStateException.class, () -> view.replayWindowProgress(rowCommit.encode()));

            MTMV ordinary = newView();
            fixture.register(ordinary);
            long prefix = ordinary.getNextSequencePrefix();
            Assertions.assertThrows(IllegalStateException.class,
                    () -> ordinary.publishWindowProgress(BATCH, EPOCH, PREVIOUS_TXN));
            Assertions.assertNull(ordinary.getWindowPublication());
            Assertions.assertEquals(prefix, ordinary.getNextSequencePrefix());
            Mockito.verifyNoInteractions(log);
        }
    }

    private static WindowProgress progress(long generation, long tso) {
        WatermarkState watermark = WatermarkState.restore(OptionalLong.of(tso),
                Map.of(5L, new WatermarkState.PartitionProgress(1, OptionalLong.of(tso), false, tso)));
        return new WindowProgress(new Cut(4, generation, tso), watermark);
    }

    private static MTMV newView() {
        Column key = new Column("k", PrimitiveType.INT, true);
        RandomDistributionInfo distribution = new RandomDistributionInfo(1);
        MTMV view = (MTMV) new OlapTableFactory().init(TableType.MATERIALIZED_VIEW, false)
                .withTableId(VIEW_ID)
                .withTableName("window_mv")
                .withSchema(List.of(key))
                .withKeysType(KeysType.DUP_KEYS)
                .withPartitionInfo(new SinglePartitionInfo())
                .withDistributionInfo(distribution)
                .withEnableIvm(true)
                .withMvProperties(Map.of())
                .build();
        view.setMvPartitionInfo(new MTMVPartitionInfo());
        view.setBaseIndexId(INDEX_ID);
        view.setIndexMeta(INDEX_ID, view.getName(), List.of(key), 0, 0, (short) 1,
                TStorageType.COLUMN, KeysType.DUP_KEYS);
        view.addPartition(new Partition(PARTITION_ID, view.getName(),
                new MaterializedIndex(INDEX_ID, MaterializedIndex.IndexState.NORMAL), distribution));
        return view;
    }

    private static void install(MTMV view, WindowPublication state) {
        view.writeLock();
        try {
            view.installWindowPublication(state);
        } finally {
            view.writeUnlock();
        }
    }

    private static MTMV image(MTMV view) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        view.write(new DataOutputStream(bytes));
        return (MTMV) OlapTable.read(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
    }

    private static JournalEntity roundTrip(AlterMTMV operation) throws Exception {
        JournalEntity entry = new JournalEntity();
        entry.setOpCode(OperationType.OP_ALTER_MTMV);
        entry.setData(operation);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        entry.write(new DataOutputStream(bytes));
        JournalEntity read = new JournalEntity();
        read.readFields(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
        return read;
    }

    private static final class Fixture {
        private final Env env = Mockito.mock(Env.class);
        private final MockedStatic<Env> current;
        private final MTMV view;

        private Fixture(MockedStatic<Env> current) throws Exception {
            this(current, null);
        }

        private Fixture(MockedStatic<Env> current, String identity) throws Exception {
            this.current = current;
            current.when(Env::getCurrentEnv).thenReturn(env);
            this.view = newView();
            Mockito.when(env.getAlterInstance()).thenReturn(new Alter());
            Mockito.when(env.getMtmvService()).thenReturn(Mockito.mock(MTMVService.class));
            Mockito.when(env.isMaster()).thenReturn(true);
            Mockito.when(env.isReady()).thenReturn(true);
            Mockito.when(env.getEpoch()).thenReturn(EPOCH);
            GlobalTransactionMgr manager = Mockito.mock(GlobalTransactionMgr.class);
            Mockito.when(env.getGlobalTransactionMgr()).thenReturn(manager);
            current.when(Env::getCurrentGlobalTransactionMgr).thenReturn(manager);
            Mockito.when(manager.getNextTransactionId()).thenReturn(NEW_TXN);
            register(view);
            WindowCommit previous = new WindowCommit(VIEW_ID, PREVIOUS_TXN, 0, EPOCH, 0, START,
                    WindowRepairState.restore(1, 10, Set.of()), identity);
            String payload = previous.encode();
            install(view, WindowPublication.empty().advance(payload, PREVIOUS_TXN, VIEW_ID, false)
                    .advance(payload, PREVIOUS_TXN, VIEW_ID, true));
        }

        private void register(MTMV table) {
            InternalCatalog catalog = new InternalCatalog();
            Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
            current.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            Database db = new Database(DB_ID, "db");
            catalog.replayCreateDb(db, null);
            Assertions.assertTrue(db.registerTable(table));
        }
    }
}

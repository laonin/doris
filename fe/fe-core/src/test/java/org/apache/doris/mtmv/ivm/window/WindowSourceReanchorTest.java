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

package org.apache.doris.mtmv.ivm.window;

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Definition;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Key;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.State;
import org.apache.doris.mtmv.ivm.window.WindowRefreshBatch.Candidate;
import org.apache.doris.mtmv.ivm.window.WindowRefreshBatch.Replacement;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Cut;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.system.Backend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.transaction.GlobalTransactionMgr;
import org.apache.doris.transaction.PartitionCommitInfo;
import org.apache.doris.transaction.TableCommitInfo;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TransactionStatus;
import org.apache.doris.transaction.TxnWriteSchemaSnapshot;
import org.apache.doris.tso.TSOService;
import org.apache.doris.tso.TSOTimestamp;

import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;

class WindowSourceReanchorTest {
    private static final long T = TSOTimestamp.composePhysicalTimestamp(999_000);
    private static final long B = TSOTimestamp.composePhysicalTimestamp(999_001);
    private static final long NOW = TSOTimestamp.composePhysicalTimestamp(1_000_000);
    private static final long TERM = 9L;
    private static final long DB_ID = 8L;
    private static final long VIEW_ID = 101L;
    private static final long TXN_ID = 55L;
    private static final Key<String> GROUP = new Key<>("a", 50, 60);
    private static final State STATE = new State(2, 1, new BigDecimal("1.20"));
    private static final Map<Key<String>, State> GROUPS = Map.of(GROUP, STATE);

    @Test
    void reanchorsTheExactCheckpointWithoutAuthorizingEitherBootstrap() throws Exception {
        withFixture(fixture -> {
            var restored = fixture.reanchor();
            Assertions.assertSame(fixture.checkpoint, restored.checkpoint());
            Assertions.assertEquals(GROUPS, restored.groups());
            var topology = restored.topology();
            Assertions.assertTrue(topology.isReanchored());
            Assertions.assertFalse(topology.hasBaseSnapshot());
            Assertions.assertThrows(IllegalStateException.class, topology::bootstrapTso);
            Assertions.assertThrows(IllegalStateException.class, topology::emptyStartTso);
            Assertions.assertThrows(UserException.class,
                    () -> WindowSourceFence.verifyBaseStart(fixture.db, fixture.table, topology));
            Assertions.assertThrows(UserException.class,
                    () -> WindowSourceFence.resume(fixture.db, fixture.table, fixture.checkpoint));
            fixture.validate(restored);
            Assertions.assertThrows(UserException.class,
                    () -> fixture.validate(new WindowRefreshInput.Snapshot(topology, fixture.checkpoint, Map.of())));
            Assertions.assertThrows(UserException.class, () -> fixture.validate(new WindowRefreshInput.Snapshot(
                    topology, WindowCommit.decode(fixture.checkpoint.encode()), GROUPS)));
            Assertions.assertThrows(UserException.class, () -> fixture.validate(new WindowRefreshInput.Snapshot(
                    fixture.layout, fixture.checkpoint, GROUPS)));
        });
    }

    @Test
    void acceptsAnEmptyPartitionOnlyWithItsNativeEmptyCompanion() throws Exception {
        withFixture(fixture -> {
            Mockito.when(fixture.partition.getVisibleVersion()).thenReturn(Partition.PARTITION_INIT_VERSION);
            Mockito.when(fixture.partition.getCommittedVersion()).thenReturn(Partition.PARTITION_INIT_VERSION);
            Mockito.when(fixture.partition.getTso()).thenReturn(-1L);
            Assertions.assertThrows(UserException.class, fixture::reanchor);
            Mockito.when(fixture.partition.hasEmptyChangelogPeriod(0)).thenReturn(true);
            fixture.input.when(() -> WindowRefreshInput.readBase(Mockito.eq(fixture.context), Mockito.eq(fixture.db),
                    Mockito.eq(fixture.definition), Mockito.any(), Mockito.eq(VIEW_ID), Mockito.eq(B)))
                    .thenReturn(fixture.baseline(Map.of()));
            fixture.result.when(() -> WindowResultReader.read(fixture.context, fixture.view, fixture.definition,
                    fixture.checkpoint)).thenReturn(Map.of());
            Assertions.assertTrue(fixture.reanchor().groups().isEmpty());
        });
    }

    @Test
    void rejectsLegacyWrongLayoutRepairsAndPositivePeriods() throws Exception {
        withFixture(fixture -> {
            var legacy = fixture.commit(null, fixture.checkpoint.repairs());
            var wrong = fixture.commit("0".repeat(64), fixture.checkpoint.repairs());
            var repaired = fixture.commit(fixture.checkpoint.sourceIdentity(), WindowRepairState.restore(VIEW_ID,
                    T, Set.of(new WindowRepairState.Component<>(Set.of(GROUP), T, T))));
            for (var checkpoint : List.of(legacy, wrong, repaired)) {
                Assertions.assertThrows(UserException.class, () -> fixture.reanchor(checkpoint));
            }
            Mockito.when(fixture.table.getChangelogPeriodId()).thenReturn(1L);
            Mockito.when(fixture.table.getChangelogPeriodStartTso()).thenReturn(T - 1);
            var recorded = WindowSourceFence.captureLocked(fixture.table, null, null, NOW);
            var positive = fixture.commit(WindowSourceIdentity.of(recorded.topology()), fixture.checkpoint.repairs());
            Assertions.assertThrows(UserException.class, () -> fixture.reanchor(positive));
        });
    }

    @Test
    void rejectsLateCommitsEvenWhenValuesMatchAndUnsettledOrBusySources() throws Exception {
        withFixture(fixture -> {
            Mockito.when(fixture.partition.getTso()).thenReturn(T + 1);
            Assertions.assertThrows(UserException.class, fixture::reanchor);
            Mockito.when(fixture.partition.getTso()).thenReturn(T);
            Mockito.when(fixture.partition.getCommittedVersion()).thenReturn(3L);
            Assertions.assertThrows(UserException.class, fixture::reanchor);
            Mockito.when(fixture.partition.getCommittedVersion()).thenReturn(2L);
            Mockito.when(fixture.table.tryReadLock(0, TimeUnit.MILLISECONDS)).thenReturn(false);
            Assertions.assertThrows(UserException.class, fixture::reanchor);
            Mockito.when(fixture.table.tryReadLock(0, TimeUnit.MILLISECONDS)).thenReturn(true);

            fixture.result.when(() -> WindowResultReader.read(fixture.context, fixture.view, fixture.definition,
                    fixture.checkpoint)).thenAnswer(invocation -> {
                        Mockito.when(fixture.partition.getVisibleVersion()).thenReturn(3L);
                        Mockito.when(fixture.partition.getCommittedVersion()).thenReturn(3L);
                        return GROUPS;
                    });
            // A different version fails even though the saved values and metadata TSO still match.
            Assertions.assertThrows(UserException.class, fixture::reanchor);
        });
    }

    @Test
    void rejectsDifferentGroupsExpiredTailAndUnavailableResultEvidence() throws Exception {
        withFixture(fixture -> {
            fixture.result.when(() -> WindowResultReader.read(fixture.context, fixture.view, fixture.definition,
                    fixture.checkpoint)).thenReturn(Map.of(GROUP, new State(2, 1, new BigDecimal("1.2"))));
            Assertions.assertThrows(UserException.class, fixture::reanchor);
            fixture.result.when(() -> WindowResultReader.read(fixture.context, fixture.view, fixture.definition,
                    fixture.checkpoint)).thenThrow(new UserException("missing native VISIBLE result"));
            Assertions.assertThrows(UserException.class, fixture::reanchor);
            fixture.result.when(() -> WindowResultReader.read(fixture.context, fixture.view, fixture.definition,
                    fixture.checkpoint)).thenReturn(GROUPS);

            // B+1 would still be readable, but T+1 can no longer resume.
            Mockito.when(fixture.clock.getTSO()).thenReturn(
                    TSOTimestamp.composePhysicalTimestamp(1_009_000));
            Assertions.assertThrows(AnalysisException.class, fixture::reanchor);
            Mockito.when(fixture.clock.getTSO()).thenReturn(NOW);
            Mockito.when(fixture.manager.getTransactionState(DB_ID, TXN_ID)).thenReturn(null);
            Assertions.assertThrows(UserException.class, fixture::reanchor);
        });
    }

    @Test
    void rejectsProofAfterTopologyEpochOrResultMovement() throws Exception {
        withFixture(fixture -> {
            var restored = fixture.reanchor();
            Mockito.when(fixture.view.getBaseIndexId()).thenReturn(53L);
            Assertions.assertThrows(UserException.class, () -> fixture.validate(restored));
            Mockito.when(fixture.view.getBaseIndexId()).thenReturn(52L);
            Mockito.when(fixture.table.getPartitionTopologyVersion()).thenReturn(2L);
            Assertions.assertThrows(UserException.class, () -> fixture.validate(restored));
            Mockito.when(fixture.table.getPartitionTopologyVersion()).thenReturn(0L);
            Mockito.when(fixture.reader.getProcessEpoch()).thenReturn(11L);
            Assertions.assertThrows(UserException.class, () -> fixture.validate(restored));
            Mockito.when(fixture.reader.getProcessEpoch()).thenReturn(10L);
            Mockito.when(fixture.env.getEpoch()).thenReturn(TERM + 1);
            Assertions.assertThrows(UserException.class, () -> fixture.validate(restored));
            Mockito.when(fixture.env.getEpoch()).thenReturn(TERM);
            Mockito.when(fixture.view.getVisibleVersion()).thenReturn(3L);
            Assertions.assertThrows(UserException.class, () -> fixture.validate(restored));
        });
    }

    private static void withFixture(Checked test) throws Exception {
        boolean enabled = Config.enable_feature_changelog;
        Config.enable_feature_changelog = true;
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class);
                MockedStatic<Config> config = Mockito.mockStatic(Config.class);
                MockedStatic<WindowRefreshInput> input = Mockito.mockStatic(WindowRefreshInput.class);
                MockedStatic<WindowResultReader> result = Mockito.mockStatic(
                        WindowResultReader.class, Mockito.CALLS_REAL_METHODS)) {
            config.when(Config::isCloudMode).thenReturn(false);
            Fixture fixture = new Fixture(input, result);
            current.when(Env::getCurrentEnv).thenReturn(fixture.env);
            input.when(() -> WindowRefreshInput.readBase(Mockito.eq(fixture.context), Mockito.eq(fixture.db),
                    Mockito.eq(fixture.definition), Mockito.any(), Mockito.eq(VIEW_ID), Mockito.eq(B)))
                    .thenReturn(fixture.baseline());
            result.when(() -> WindowResultReader.read(fixture.context, fixture.view, fixture.definition,
                    fixture.checkpoint)).thenReturn(GROUPS);
            test.run(fixture);
        } finally {
            Config.enable_feature_changelog = enabled;
        }
    }

    @FunctionalInterface
    private interface Checked {
        void run(Fixture fixture) throws Exception;
    }

    private static final class Fixture {
        final Env env = Mockito.mock(Env.class);
        final ConnectContext context = Mockito.mock(ConnectContext.class);
        final TSOService clock = Mockito.mock(TSOService.class);
        final Database db = Mockito.mock(Database.class);
        final GlobalTransactionMgr manager = Mockito.mock(GlobalTransactionMgr.class);
        final MTMV view = Mockito.mock(MTMV.class);
        final OlapTable table = WindowSourceFenceTest.source(20);
        final Partition partition = table.getPartitions().iterator().next();
        final Backend reader = Mockito.mock(Backend.class);
        final Definition definition = Mockito.mock(Definition.class);
        final WindowSourceFence.Topology layout;
        final WindowCommit checkpoint;
        final MockedStatic<WindowRefreshInput> input;
        final MockedStatic<WindowResultReader> result;

        Fixture(MockedStatic<WindowRefreshInput> input, MockedStatic<WindowResultReader> result) throws Exception {
            this.input = input;
            this.result = result;
            var catalog = Mockito.mock(InternalCatalog.class);
            Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
            Mockito.when(env.getGlobalTransactionMgr()).thenReturn(manager);
            Mockito.when(env.isMaster()).thenReturn(true);
            Mockito.when(env.isReady()).thenReturn(true);
            Mockito.when(env.getEpoch()).thenReturn(TERM);
            Mockito.when(env.getTSOService()).thenReturn(clock);
            Mockito.when(clock.getTSO()).thenReturn(NOW);
            Mockito.when(clock.tryChangelogLowerBound(env)).thenReturn(B + 1);
            Mockito.when(context.getEnv()).thenReturn(env);
            Mockito.when(catalog.getDbNullable(DB_ID)).thenReturn(db);
            Mockito.when(catalog.getDbNullable("db")).thenReturn(db);
            Mockito.when(db.getId()).thenReturn(DB_ID);
            Mockito.when(db.getTableNullable(1L)).thenReturn(table);
            Mockito.when(db.getTableNullable("src")).thenReturn(table);
            Mockito.when(db.getTableNullable(VIEW_ID)).thenReturn(view);
            Mockito.when(table.getName()).thenReturn("src");
            Mockito.when(table.tryReadLock(0, TimeUnit.MILLISECONDS)).thenReturn(true);
            Mockito.when(table.getChangelogPeriodId()).thenReturn(0L);
            Mockito.when(table.getChangelogPeriodStartTso()).thenReturn(0L);
            Mockito.when(partition.getCommittedVersion()).thenReturn(2L);
            Mockito.when(partition.getTso()).thenReturn(T);
            Mockito.when(definition.source()).thenReturn(table);
            var cluster = Mockito.mock(SystemInfoService.class);
            Mockito.when(env.getClusterInfo()).thenReturn(cluster);
            Mockito.when(cluster.getAllBackendsByAllCluster()).thenReturn(ImmutableMap.of(7L, reader));
            Mockito.when(reader.getId()).thenReturn(7L);
            Mockito.when(reader.getProcessEpoch()).thenReturn(10L);
            Mockito.when(reader.supportsCreateTimeRecordingRead()).thenReturn(true);
            layout = WindowSourceFence.captureLocked(table, null, null, NOW).topology();
            checkpoint = commit(WindowSourceIdentity.of(layout), WindowRepairState.restore(VIEW_ID, T, Set.of()));
            initializeResult();
        }

        private void initializeResult() throws Exception {
            Mockito.when(view.getQualifiedDbName()).thenReturn("db");
            Mockito.when(view.getId()).thenReturn(VIEW_ID);
            Mockito.when(view.tryReadLock(0, TimeUnit.MILLISECONDS)).thenReturn(true);
            Mockito.when(view.getState()).thenReturn(OlapTable.OlapTableState.NORMAL);
            var resultIndex = Mockito.mock(MaterializedIndexMeta.class);
            Mockito.when(resultIndex.getSchemaVersion()).thenReturn(1);
            Mockito.when(view.getBaseIndexId()).thenReturn(52L);
            Mockito.when(view.getIndexIdToMeta(true)).thenReturn(Map.of(52L, resultIndex));
            Mockito.when(view.getVisibleVersion()).thenReturn(2L);
            Mockito.when(view.getVisibleVersionTime()).thenReturn(30L);
            String payload = checkpoint.encode();
            Mockito.when(view.getWindowPublication()).thenReturn(WindowPublication.empty()
                    .advance(payload, TXN_ID, VIEW_ID, false).advance(payload, TXN_ID, VIEW_ID, true));

            Partition output = Mockito.mock(Partition.class);
            Mockito.when(output.getId()).thenReturn(51L);
            Mockito.when(output.getState()).thenReturn(Partition.PartitionState.NORMAL);
            Mockito.when(output.getVisibleVersion()).thenReturn(2L);
            Mockito.when(output.getCommittedVersion()).thenReturn(2L);
            Mockito.when(output.getVisibleVersionTime()).thenReturn(20L);
            Mockito.when(output.getTso()).thenReturn(T);
            Mockito.when(view.getPartitions()).thenReturn(List.of(output));
            TableCommitInfo evidence = new TableCommitInfo(VIEW_ID);
            evidence.setVersion(2);
            evidence.setVersionTime(30);
            evidence.addPartitionCommitInfo(new PartitionCommitInfo(51, "", 2, 20, false, T));

            var txn = new TransactionState(DB_ID, List.of(VIEW_ID), TXN_ID, "result", null,
                    TransactionState.LoadJobSourceType.FRONTEND, new TransactionState.TxnCoordinator(
                            TransactionState.TxnSourceType.FE, 0, "localhost", 1), -1, 1000);
            txn.registerWriteSchema(TXN_ID, new TxnWriteSchemaSnapshot(VIEW_ID, Map.of(52L, 1), Map.of(), false));
            txn.attachWindowCommit(checkpoint);
            txn.putIdToTableCommitInfo(VIEW_ID, evidence);
            txn.setTransactionStatus(TransactionStatus.VISIBLE);
            Mockito.when(manager.getTransactionState(DB_ID, TXN_ID)).thenReturn(txn);
        }

        WindowCommit commit(String identity, WindowRepairState<String> repairs) {
            var state = WatermarkState.empty().registerPartition(20, 20, 0);
            var progress = new WindowProgress(new Cut(1, VIEW_ID, T), state);
            return new WindowCommit(VIEW_ID, TXN_ID, 0, TERM - 1, 0, progress, repairs, identity);
        }

        Candidate<String> baseline() {
            return baseline(Map.of(GROUP, new Replacement(Optional.empty(), Optional.of(STATE))));
        }

        Candidate<String> baseline(Map<Key<String>, Replacement> replacements) {
            return new Candidate<>(checkpoint.next(),
                    new WindowProgress(new Cut(1, VIEW_ID, B), checkpoint.next().state()),
                    WindowRepairState.restore(VIEW_ID, B, Set.of()),
                    replacements, 0);
        }

        WindowRefreshInput.Snapshot reanchor() throws Exception {
            return reanchor(checkpoint);
        }

        WindowRefreshInput.Snapshot reanchor(WindowCommit candidate) throws Exception {
            return WindowSourceFence.reanchorUnchanged(context, db, view, definition, candidate, 1000);
        }

        void validate(WindowRefreshInput.Snapshot snapshot) throws Exception {
            WindowSourceFence.validateReanchored(db, table, snapshot);
        }
    }
}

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

import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.TableProperty;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Layout;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Snapshot;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Topology;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Version;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Cut;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.system.Backend;
import org.apache.doris.system.BackendHbResponse;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.transaction.GlobalTransactionMgrIface;
import org.apache.doris.tso.TSOService;
import org.apache.doris.tso.TSOTimestamp;

import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

class WindowSourceFenceTest {
    private static final long NOW = TSOTimestamp.composePhysicalTimestamp(1_000_000);
    private static final long START = TSOTimestamp.composePhysicalTimestamp(998_000);
    private static final long END = TSOTimestamp.composePhysicalTimestamp(999_000);

    @Test
    void newerVisibleVersionDoesNotMoveTheCapturedBaseBoundary() throws Exception {
        OlapTable table = source(20);
        var snapshot = capture(table);
        Assertions.assertTrue(WindowSourceFence.visibleAtCut(Map.of(20L, 2L), snapshot, START));
        Assertions.assertFalse(WindowSourceFence.visibleAtCut(Map.of(20L, 3L), snapshot, START));
        Assertions.assertTrue(WindowSourceFence.visibleAtCut(Map.of(20L, 1L), snapshot, START - 1));
        Assertions.assertThrows(UserException.class,
                () -> WindowSourceFence.visibleAtCut(Map.of(20L, 2L), snapshot, START - 1));
        Assertions.assertThrows(UserException.class,
                () -> WindowSourceFence.visibleAtCut(Map.of(20L, 1L), snapshot, START));
        Assertions.assertThrows(UserException.class,
                () -> WindowSourceFence.visibleAtCut(Map.of(21L, 2L), snapshot, START));
    }

    @Test
    void readerHeartbeatAloneCannotAuthorizeOnlineChangelog() {
        Backend be = new Backend(9, "localhost", 9050);
        BackendHbResponse heartbeat = new BackendHbResponse(9, 9060, 8040, 8060, System.currentTimeMillis(),
                11, "new", "mix", 0, 0, false, 0);
        heartbeat.setRecordingSnapshotSupported(true);
        be.handleHbResponse(heartbeat, false);
        Assertions.assertTrue(be.supportsCreateTimeRecordingRead());
        Assertions.assertFalse(be.supportsRecordingSnapshot());
        Assertions.assertFalse(be.supportsOnlineChangelog());
        be.handleHbResponse(heartbeat, true);
        Assertions.assertFalse(be.supportsCreateTimeRecordingRead());
        heartbeat.setOnlineChangelogSupported(true);
        be.handleHbResponse(heartbeat, false);
        Assertions.assertTrue(be.supportsRecordingSnapshot());
        heartbeat.setRecordingSnapshotSupported(false);
        be.handleHbResponse(heartbeat, false);
        Assertions.assertFalse(be.supportsCreateTimeRecordingRead());
        Assertions.assertFalse(be.supportsRecordingSnapshot());
        BackendHbResponse stale = new BackendHbResponse(9, 9060, 8040, 8060, 1,
                11, "old", "mix", 0, 0, false, 0);
        stale.setRecordingSnapshotSupported(true);
        be.handleHbResponse(stale, false);
        Assertions.assertFalse(be.supportsCreateTimeRecordingRead());
    }

    @Test
    void rejectsExpiredOrWrongPeriodStartEvenWithAnIntactLayout() throws Exception {
        OlapTable table = source(20);
        Assertions.assertEquals(Map.of(10L, 11L), capture(table).topology().partitions().get(20L).baseToChangelogTablet());
        Assertions.assertThrows(AnalysisException.class,
                () -> WindowSourceFence.captureLocked(table, START - 1, END, NOW));
        Mockito.when(table.getTableProperty().getProperties()).thenReturn(Map.of(
                PropertyAnalyzer.PROPERTIES_CHANGELOG_TTL_SECONDS, "10",
                TableProperty.CHANGELOG_EXPIRED_THROUGH, Long.toString(START)));
        Assertions.assertThrows(AnalysisException.class, () -> capture(table));
    }

    @Test
    void rejectsMissingBucketAndNonReciprocalPair() throws Exception {
        OlapTable table = source(20);
        Partition partition = table.getPartitions().iterator().next();
        MaterializedIndex index = partition.getIndex(3);
        Tablet companion = index.getTablets().get(0);
        Mockito.when(index.getTablets()).thenReturn(List.of());
        Assertions.assertThrows(UserException.class, () -> capture(table));
        Mockito.when(index.getTablets()).thenReturn(List.of(companion));
        Mockito.when(companion.getChangelogBaseTabletId()).thenReturn(12L);
        Assertions.assertThrows(UserException.class, () -> capture(table));
    }

    @Test
    void detectsPartitionReplacementAndVersionChange() throws Exception {
        OlapTable table = source(20);
        WindowSourceFence.Snapshot previous = capture(table);
        Assertions.assertThrows(UserException.class,
                () -> WindowSourceFence.validateTopology(previous.topology(), capture(source(21)).topology()));
        Mockito.when(table.getPartitions().iterator().next().getVisibleVersion()).thenReturn(3L);
        Assertions.assertThrows(UserException.class, () -> WindowSourceFence.validateStable(previous, capture(table)));
    }

    @Test
    void detailAcceptsOnlyStrictlyOutOfRangeVisibleAdvances() throws Exception {
        OlapTable table = source(20);
        Partition partition = table.getPartitions().iterator().next();
        var opening = capture(table);
        Mockito.when(partition.getVisibleVersion()).thenReturn(3L);
        Mockito.when(partition.getTso()).thenReturn(END - 1);
        Assertions.assertThrows(UserException.class,
                () -> WindowSourceFence.validateAdvance(opening, capture(table), END));
        Mockito.when(partition.getTso()).thenReturn(END);
        var advanced = capture(table);
        WindowSourceFence.validateAdvance(opening, advanced, END);
        Assertions.assertThrows(UserException.class, () -> WindowSourceFence.validateStable(opening, advanced));
        Assertions.assertThrows(UserException.class, () -> WindowSourceFence.validateAdvance(advanced, opening, END));

        Mockito.when(partition.getTso()).thenReturn(END + 1);
        Assertions.assertThrows(UserException.class,
                () -> WindowSourceFence.validateAdvance(advanced, capture(table), END));
        Mockito.when(partition.getVisibleVersion()).thenReturn(4L);
        var before = advanced;
        Mockito.when(table.getPartitionTopologyVersion()).thenReturn(2L);
        Assertions.assertThrows(UserException.class,
                () -> WindowSourceFence.validateAdvance(before, capture(table), END));
        Mockito.when(table.getPartitionTopologyVersion()).thenReturn(before.topologyVersion());
        Mockito.when(table.getTableProperty().getProperties()).thenReturn(Map.of(
                PropertyAnalyzer.PROPERTIES_CHANGELOG_TTL_SECONDS, "10",
                TableProperty.CHANGELOG_EXPIRED_THROUGH, Long.toString(START - 1)));
        Assertions.assertThrows(UserException.class,
                () -> WindowSourceFence.validateAdvance(before, capture(table), END));
    }

    private static Snapshot reanchorVector(Map<Long, Version> versions) {
        var layout = new Topology(1, 0, 0, 2, 3, 1, 8, Map.of(
                10L, new Layout("a", Map.of(11L, 12L)), 20L, new Layout("b", Map.of(21L, 22L))));
        return new Snapshot(layout, 1, versions, new ChangelogConfig(), null);
    }

    @Test
    void rejectsMatchingButIncompleteReanchorVectors() {
        var valid = new Version(5, 10, END);
        for (var versions : List.of(Map.of(10L, valid), Map.of(20L, valid),
                Map.of(10L, valid, 30L, valid), Map.of(10L, valid, 20L, new Version(0, 10, -1)))) {
            var both = reanchorVector(versions);
            Assertions.assertThrows(UserException.class,
                    () -> WindowSourceFence.validateReanchorVersions(both, both, END), versions::toString);
        }
    }

    @Test
    void verifiesEveryReanchoredPartitionAtTheInclusiveCut() throws Exception {
        var empty = new Version(Partition.PARTITION_INIT_VERSION, -1, -1);
        var pinned = reanchorVector(Map.of(10L, new Version(5, -1, -1), 20L, empty));
        var live = reanchorVector(Map.of(10L, new Version(5, 10, END), 20L, empty));
        WindowSourceFence.validateReanchorVersions(pinned, live, END);
        for (var invalid : List.of(new Version(5, 10, END + 1), new Version(5, 10, 0),
                new Version(5, 10, -1), new Version(6, 10, END))) {
            var changed = reanchorVector(Map.of(10L, invalid, 20L, empty));
            Assertions.assertThrows(UserException.class,
                    () -> WindowSourceFence.validateReanchorVersions(pinned, changed, END), invalid::toString);
        }
    }

    @Test
    void rejectsMixedBackendGenerations() throws Exception {
        Backend current = backend(10, 100, true);
        Backend old = backend(11, 101, false);
        Assertions.assertEquals(Map.of(10L, 100L), WindowSourceFence.backendEpochs(Map.of(10L, current)));
        Assertions.assertThrows(UserException.class, () -> WindowSourceFence.backendEpochs(Map.of(10L, current, 11L, old)));
        Mockito.when(current.getProcessEpoch()).thenReturn(100L, 102L);
        Assertions.assertThrows(UserException.class, () -> WindowSourceFence.backendEpochs(Map.of(10L, current)));
    }

    @Test
    void nativeDrainClosesExactUpperTsoAndRechecksRetentionAfterRead() throws Exception {
        exerciseDrain(Scenario.DETAIL);
    }

    @Test
    void freshCompanionRequiresARealBoundaryAndCannotBeRecreatedFromAnOffset() throws Exception {
        exerciseDrain(Scenario.EMPTY);
    }

    @Test
    void durableResumeRequiresExactLayoutRetainedTailAndFreshReaderEpochs() throws Exception {
        exerciseDrain(Scenario.RESUME);
    }

    private enum Scenario {
        DETAIL, EMPTY, RESUME
    }

    private void exerciseDrain(Scenario scenario) throws Exception {
        OlapTable table = source(20);
        Database db = Mockito.mock(Database.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Env master = Mockito.mock(Env.class);
        TSOService clock = Mockito.mock(TSOService.class);
        SystemInfoService cluster = Mockito.mock(SystemInfoService.class);
        GlobalTransactionMgrIface transactions = Mockito.mock(GlobalTransactionMgrIface.class);
        Mockito.when(table.getName()).thenReturn("t");
        Mockito.when(table.tryReadLock(Mockito.anyLong(), Mockito.eq(TimeUnit.MILLISECONDS))).thenReturn(true);
        Mockito.when(db.getId()).thenReturn(7L);
        Mockito.when(db.getTableNullable(1L)).thenReturn(table);
        Mockito.when(db.getTableNullable("t")).thenReturn(table);
        Mockito.when(db.getTablesOnIdOrderIfExist(List.of(1L))).thenReturn(List.of(table));
        Mockito.when(catalog.getDbNullable(7L)).thenReturn(db);
        Mockito.when(catalog.getDbOrMetaException(7L)).thenReturn(db);
        Mockito.when(master.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(master.isMaster()).thenReturn(true);
        Mockito.when(master.isReady()).thenReturn(true);
        Mockito.when(master.getTSOService()).thenReturn(clock);
        Mockito.when(clock.getTSO()).thenReturn(NOW);
        Mockito.when(clock.getStatusSnapshot()).thenReturn(new TSOService.TSOStatusSnapshot(true, NOW, 1_001_000));
        Mockito.when(master.getClusterInfo()).thenReturn(cluster);
        Backend reader = backend(10, 100, true);
        Mockito.when(cluster.getAllBackendsByAllCluster()).thenReturn(ImmutableMap.of(10L, reader));
        Mockito.when(transactions.getTransactionIdWatermark()).thenReturn(30L);
        Mockito.when(transactions.isPreviousTransactionsFinished(30L, 7L, List.of(1L))).thenReturn(true);

        boolean enabled = Config.enable_feature_changelog;
        Config.enable_feature_changelog = true;
        try (MockedStatic<Env> mockEnv = Mockito.mockStatic(Env.class);
                MockedStatic<Config> mockConfig = Mockito.mockStatic(Config.class)) {
            mockConfig.when(Config::isCloudMode).thenReturn(false);
            mockEnv.when(Env::getCurrentEnv).thenReturn(master);
            mockEnv.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            mockEnv.when(Env::getCurrentGlobalTransactionMgr).thenReturn(transactions);
            if (scenario == Scenario.EMPTY) {
                assertEmptyStart(db, table, clock);
                return;
            }
            if (scenario == Scenario.RESUME) {
                assertResume(db, table, clock, master, reader);
                return;
            }
            var topology = WindowSourceFence.captureTopology(db, table);
            Cut previous = new Cut(1, 6, START - 1);
            WindowSourceFence fence = WindowSourceFence.open(db, table, topology, previous, END - 1, 1000);
            Assertions.assertEquals(START, fence.startTso());
            Assertions.assertEquals(END, fence.endTso());
            Mockito.verify(transactions).isPreviousTransactionsFinished(30L, 7L, List.of(1L));
            fence.validateAfterRead();

            Partition partition = table.getPartitions().iterator().next();
            Mockito.when(partition.getCommittedVersion()).thenReturn(2L);
            Mockito.when(clock.tryChangelogLowerBound(master)).thenReturn(END);
            var baseline = WindowSourceFence.captureBaseStart(db, table, 1000);
            Assertions.assertEquals(END - 1, baseline.bootstrapTso());
            Assertions.assertThrows(IllegalStateException.class, baseline::emptyStartTso);
            Mockito.when(partition.getVisibleVersion()).thenReturn(3L);
            Mockito.when(partition.getTso()).thenReturn(END);
            var pinned = WindowSourceFence.verifyBaseStart(db, table, baseline);
            Assertions.assertEquals(2, pinned.versions().get(20L).number());
            Assertions.assertEquals(3, fence.validateAfterRead().versions().get(20L).number());
            Mockito.when(reader.getProcessEpoch()).thenReturn(101L);
            Assertions.assertThrows(UserException.class, fence::validateAfterRead);
            Mockito.when(reader.getProcessEpoch()).thenReturn(100L);
            Mockito.when(master.getEpoch()).thenReturn(1L);
            Assertions.assertThrows(UserException.class, fence::validateAfterRead);
            Mockito.when(master.getEpoch()).thenReturn(0L);
            Mockito.when(partition.getVisibleVersion()).thenReturn(2L);
            Mockito.when(partition.getTso()).thenReturn(START);

            Assertions.assertThrows(UserException.class,
                    () -> WindowSourceFence.open(db, table, topology, previous, NOW + 1, 1000));
            Mockito.when(clock.getTSO()).thenReturn(TSOTimestamp.composePhysicalTimestamp(1_100_000));
            Assertions.assertThrows(AnalysisException.class, fence::validateAfterRead);
        } finally {
            Config.enable_feature_changelog = enabled;
        }
    }

    private static void assertResume(Database db, OlapTable table, TSOService clock, Env master, Backend reader)
            throws Exception {
        var topology = capture(table).topology();
        String identity = WindowSourceIdentity.of(topology);
        var checkpoint = checkpoint(1, START, 20, 20, identity);
        Assertions.assertEquals(topology, WindowSourceFence.resume(db, table, checkpoint));
        Partition partition = table.getPartitions().iterator().next();
        Mockito.when(partition.getVisibleVersion()).thenReturn(3L);
        Mockito.when(partition.getTso()).thenReturn(END);
        Assertions.assertEquals(topology, WindowSourceFence.resume(db, table, checkpoint));
        Assertions.assertThrows(UserException.class,
                () -> WindowSourceFence.resume(db, table, checkpoint(1, START, 20, 20, null)));
        Assertions.assertThrows(UserException.class,
                () -> WindowSourceFence.resume(db, table, checkpoint(99, START, 20, 20, identity)));
        Assertions.assertThrows(UserException.class,
                () -> WindowSourceFence.resume(db, table, checkpoint(1, START, 22, 22, identity)));
        Assertions.assertThrows(UserException.class,
                () -> WindowSourceFence.resume(db, table, checkpoint(1, START, 20, 22, identity)));
        Assertions.assertThrows(UserException.class,
                () -> WindowSourceFence.resume(db, table, checkpoint(1, NOW + 1, 20, 20, identity)));
        Assertions.assertThrows(AnalysisException.class,
                () -> WindowSourceFence.resume(db, table, checkpoint(1, START - 2, 20, 20, identity)));

        assertRejectedResumeChanges(db, table, clock, master, reader, checkpoint);

        Mockito.when(table.getChangelogPeriodId()).thenReturn(0L);
        Mockito.when(table.getChangelogPeriodStartTso()).thenReturn(0L);
        String creationIdentity = WindowSourceIdentity.of(capture(table).topology());
        UserException zero = Assertions.assertThrows(UserException.class,
                () -> WindowSourceFence.resume(db, table, checkpoint(1, START, 20, 20, creationIdentity)));
        Assertions.assertTrue(zero.getMessage().contains("positive recorded"));
    }

    private static void assertRejectedResumeChanges(Database db, OlapTable table, TSOService clock, Env master,
            Backend reader, WindowCommit checkpoint) throws Exception {
        Mockito.when(table.getChangelogIndexMeta().getSchemaHash()).thenReturn(12);
        Assertions.assertThrows(UserException.class, () -> WindowSourceFence.resume(db, table, checkpoint));
        Mockito.when(table.getChangelogIndexMeta().getSchemaHash()).thenReturn(0);
        Mockito.when(reader.supportsRecordingSnapshot()).thenReturn(false);
        Assertions.assertThrows(UserException.class, () -> WindowSourceFence.resume(db, table, checkpoint));
        Mockito.when(reader.supportsRecordingSnapshot()).thenReturn(true);
        Mockito.when(reader.getProcessEpoch()).thenReturn(100L, 100L, 101L, 101L);
        Assertions.assertThrows(UserException.class, () -> WindowSourceFence.resume(db, table, checkpoint));
        Mockito.when(reader.getProcessEpoch()).thenReturn(100L);
        Mockito.when(master.getEpoch()).thenReturn(0L, 1L);
        Assertions.assertThrows(UserException.class, () -> WindowSourceFence.resume(db, table, checkpoint));
        Mockito.when(master.getEpoch()).thenReturn(0L);

        var property = table.getTableProperty();
        Mockito.when(property.getProperties()).thenReturn(Map.of(
                PropertyAnalyzer.PROPERTIES_CHANGELOG_TTL_SECONDS, "10",
                TableProperty.CHANGELOG_EXPIRED_THROUGH, Long.toString(START)));
        WindowSourceFence.resume(db, table, checkpoint);
        Mockito.when(property.getProperties()).thenReturn(Map.of(
                PropertyAnalyzer.PROPERTIES_CHANGELOG_TTL_SECONDS, "10",
                TableProperty.CHANGELOG_EXPIRED_THROUGH, Long.toString(START + 1)));
        Assertions.assertThrows(AnalysisException.class, () -> WindowSourceFence.resume(db, table, checkpoint));
        Mockito.when(property.getProperties()).thenReturn(Map.of(PropertyAnalyzer.PROPERTIES_CHANGELOG_TTL_SECONDS, "10"));
        Mockito.when(clock.getTSO()).thenReturn(NOW, TSOTimestamp.composePhysicalTimestamp(1_100_000));
        Assertions.assertThrows(AnalysisException.class, () -> WindowSourceFence.resume(db, table, checkpoint));
        Mockito.when(clock.getTSO()).thenReturn(NOW);
    }

    private static WindowCommit checkpoint(long tableId, long tso, long partitionId, long generation,
            String identity) {
        WatermarkState state = WatermarkState.empty().registerPartition(partitionId, generation, 0);
        return new WindowCommit(5, 10, 0, 0, 0, new WindowProgress(new Cut(tableId, 1, tso), state),
                WindowRepairState.restore(1, tso, Set.of()), identity);
    }

    private static void assertEmptyStart(Database db, OlapTable table, TSOService clock) throws Exception {
        Mockito.when(table.getChangelogPeriodId()).thenReturn(0L);
        Mockito.when(table.getChangelogPeriodStartTso()).thenReturn(0L);
        Mockito.when(clock.getTSO()).thenReturn(START);
        Assertions.assertThrows(UserException.class, () -> WindowSourceFence.captureTopology(db, table));
        Assertions.assertThrows(UserException.class, () -> WindowSourceFence.captureEmptyStart(db, table, 1000));

        Partition partition = table.getPartitions().iterator().next();
        Mockito.when(partition.getVisibleVersion()).thenReturn(1L);
        Mockito.when(partition.getCommittedVersion()).thenReturn(1L);
        Mockito.when(partition.getTso()).thenReturn(-1L);
        Assertions.assertThrows(UserException.class, () -> WindowSourceFence.captureEmptyStart(db, table, 1000));
        Mockito.when(partition.hasEmptyChangelogPeriod(0)).thenReturn(true);
        Mockito.when(partition.getCommittedVersion()).thenReturn(2L);
        Assertions.assertThrows(UserException.class, () -> WindowSourceFence.captureEmptyStart(db, table, 1000));
        Mockito.when(partition.getCommittedVersion()).thenReturn(1L);
        var original = WindowSourceFence.captureEmptyStart(db, table, 1000);
        Assertions.assertEquals(START, original.emptyStartTso());

        Mockito.when(clock.getTSO()).thenReturn(NOW);
        Mockito.when(partition.getVisibleVersion()).thenReturn(2L);
        Mockito.when(partition.getCommittedVersion()).thenReturn(2L);
        Mockito.when(partition.getTso()).thenReturn(END - 1);
        Mockito.when(partition.hasEmptyChangelogPeriod(0)).thenReturn(false);
        var observed = capture(table);
        Assertions.assertEquals(WindowSourceIdentity.of(observed.topology()), WindowSourceIdentity.of(original));
        var cut = new Cut(1, 6, START);
        WindowSourceFence exact = WindowSourceFence.open(db, table, original, cut, END - 1, 1000);
        Assertions.assertTrue(exact.matchesEmptyRead(table, START + 1, END));
        Assertions.assertFalse(exact.matchesEmptyRead(table, START, END));
        Assertions.assertFalse(exact.matchesEmptyRead(table, START + 1, null));
        Assertions.assertFalse(WindowSourceReader.matchesEmptyRead(null, table, START + 1, END));
        Assertions.assertThrows(UserException.class,
                () -> WindowSourceFence.open(db, table, observed.topology(), cut, END - 1, 1000));
        Assertions.assertThrows(UserException.class,
                () -> WindowSourceFence.validateOrigin(original, table, 0, START - 1, observed));
        Assertions.assertThrows(UserException.class,
                () -> WindowSourceFence.validateOrigin(original, table, 1, START, observed));
        Assertions.assertThrows(UserException.class,
                () -> WindowSourceFence.validateOrigin(original, source(20), 0, START, observed));
        Mockito.when(table.getPartitionTopologyVersion()).thenReturn(2L);
        Assertions.assertThrows(UserException.class,
                () -> WindowSourceFence.open(db, table, original, cut, END - 1, 1000));
    }

    private static Backend backend(long id, long epoch, boolean supportsRecording) {
        Backend backend = Mockito.mock(Backend.class);
        Mockito.when(backend.getId()).thenReturn(id);
        Mockito.when(backend.getProcessEpoch()).thenReturn(epoch);
        Mockito.when(backend.supportsRecordingSnapshot()).thenReturn(supportsRecording);
        Mockito.when(backend.supportsCreateTimeRecordingRead()).thenReturn(supportsRecording);
        return backend;
    }

    static WindowSourceFence.Snapshot capture(OlapTable table) throws UserException {
        return WindowSourceFence.captureLocked(table, START, END, NOW);
    }

    static OlapTable source(long partitionId) throws Exception {
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getId()).thenReturn(1L);
        Mockito.when(table.getType()).thenReturn(Table.TableType.OLAP);
        Mockito.when(table.getState()).thenReturn(OlapTable.OlapTableState.NORMAL);
        Mockito.when(table.getKeysType()).thenReturn(KeysType.DUP_KEYS);
        Mockito.when(table.isDupKeysOrMergeOnWrite()).thenReturn(true);
        Mockito.when(table.hasChangelog()).thenReturn(true);
        Mockito.when(table.hasChangelogTtl()).thenReturn(true);
        Mockito.when(table.getChangelogPeriodId()).thenReturn(9L);
        Mockito.when(table.getChangelogPeriodStartTso()).thenReturn(START);
        ChangelogConfig config = new ChangelogConfig();
        config.applyExplicitTtl(10);
        Mockito.when(table.getChangelogConfig()).thenReturn(config);
        TableProperty property = Mockito.mock(TableProperty.class);
        Mockito.when(property.getProperties()).thenReturn(Map.of(PropertyAnalyzer.PROPERTIES_CHANGELOG_TTL_SECONDS, "10"));
        Mockito.when(table.getTableProperty()).thenReturn(property);
        MaterializedIndexMeta meta = Mockito.mock(MaterializedIndexMeta.class);
        Mockito.when(meta.getIndexId()).thenReturn(3L);
        Mockito.when(meta.isChangelogIndex()).thenReturn(true);
        Mockito.when(table.getChangelogIndexMeta()).thenReturn(meta);
        Mockito.when(table.getBaseIndexId()).thenReturn(2L);

        Tablet base = Mockito.mock(Tablet.class);
        Mockito.when(base.getId()).thenReturn(10L);
        Mockito.when(base.hasChangelogTabletId()).thenReturn(true);
        Mockito.when(base.getChangelogTabletId()).thenReturn(11L);
        Tablet companion = Mockito.mock(Tablet.class);
        Mockito.when(companion.getId()).thenReturn(11L);
        Mockito.when(companion.hasChangelogBaseTabletId()).thenReturn(true);
        Mockito.when(companion.getChangelogBaseTabletId()).thenReturn(10L);
        MaterializedIndex baseIndex = Mockito.mock(MaterializedIndex.class);
        Mockito.when(baseIndex.getId()).thenReturn(2L);
        Mockito.when(baseIndex.getTablets()).thenReturn(List.of(base));
        MaterializedIndex changelogIndex = Mockito.mock(MaterializedIndex.class);
        Mockito.when(changelogIndex.isChangelog()).thenReturn(true);
        Mockito.when(changelogIndex.getTablets()).thenReturn(List.of(companion));
        Partition partition = Mockito.mock(Partition.class);
        Mockito.when(partition.getId()).thenReturn(partitionId);
        Mockito.when(partition.getName()).thenReturn("p");
        Mockito.when(partition.getState()).thenReturn(Partition.PartitionState.NORMAL);
        Mockito.when(partition.getVisibleVersion()).thenReturn(2L);
        Mockito.when(partition.getTso()).thenReturn(START);
        Mockito.when(partition.getDistributionInfo()).thenReturn(new RandomDistributionInfo(1));
        Mockito.when(partition.getBaseIndex()).thenReturn(baseIndex);
        Mockito.when(partition.getIndex(3)).thenReturn(changelogIndex);
        Mockito.when(table.getPartitions()).thenReturn(List.of(partition));
        return table;
    }
}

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

import org.apache.doris.catalog.BinlogConfig;
import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DataProperty;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.DiskInfo;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.LocalReplica;
import org.apache.doris.catalog.LocalTablet;
import org.apache.doris.catalog.LocalTabletInvertedIndex;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.MetaIdGenerator;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.ReplicaAllocation;
import org.apache.doris.catalog.SinglePartitionInfo;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.TabletInvertedIndex;
import org.apache.doris.catalog.TabletMeta;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.persist.ChangelogSwitchInfo;
import org.apache.doris.persist.ChangelogSwitchInfo.ActivationDecision;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.system.Backend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TChangelogPairAction;
import org.apache.doris.thrift.TChangelogReplicaLookup;
import org.apache.doris.thrift.TCompressionType;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TStorageMedium;
import org.apache.doris.thrift.TStorageType;
import org.apache.doris.thrift.TTablet;
import org.apache.doris.thrift.TTabletInfo;

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.HashMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.gson.JsonElement;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.util.AbstractList;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

class ChangelogTabletRegistryTest {
    private final TabletInvertedIndex registry = new LocalTabletInvertedIndex();
    private OlapTable preparedTable;
    private ChangelogStagedSchema staged;
    private OlapTable restored;
    private ActivationDecision activation;

    @BeforeEach
    void restorePreparedImage() throws Exception {
        prepareAtPath(309);
    }

    private void prepareAtPath(long path) throws Exception {
        Column key = new Column("k", PrimitiveType.INT);
        key.setIsKey(true);
        key.setUniqueId(3);
        Column value = new Column("v", PrimitiveType.INT);
        value.setUniqueId(7);
        List<Column> columns = List.of(key, value);
        OlapTable table = new OlapTable(2, "t", columns, KeysType.DUP_KEYS,
                new SinglePartitionInfo(), new RandomDistributionInfo(2));
        table.setBaseIndexId(3);
        table.setCompressionType(TCompressionType.LZ4F);
        table.setIndexMeta(3, "t", columns, 7, 42, (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS);
        table.getBaseIndexMeta().setMaxColUniqueId(12);
        MaterializedIndex base = new MaterializedIndex(3, MaterializedIndex.IndexState.NORMAL);
        Partition partition = new Partition(4, "p", base, new RandomDistributionInfo(2));
        partition.setVisibleVersionAndTime(40, 123456);
        partition.setNextVersion(41);
        table.addPartition(partition);
        table.getPartitionInfo().setDataProperty(4, new DataProperty(TStorageMedium.SSD));
        table.getPartitionInfo().setReplicaAllocation(4, new ReplicaAllocation((short) 1));
        for (long id : List.of(104L, 105L)) {
            LocalTablet tablet = new LocalTablet(id);
            LocalReplica replica = new LocalReplica(id + 100, 9, Replica.ReplicaState.NORMAL, 40, 42);
            replica.setPathHash(path);
            tablet.addReplica(replica, true);
            base.addTablet(tablet, null, true);
        }
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", new ChangelogConfig(),
                Map.of("changelog.enable", "true"));
        Map<Long, Long> versions = Map.of(4L, 40L);
        ChangelogSwitchInfo draft = new ChangelogSwitchInfo(1, 2, 101, 0, 7, versions,
                table.getChangelogConfig(), plan.getTarget());
        table.readLock();
        try {
            staged = ChangelogStagedSchema.prepare(table, plan, 20, 1234);
        } finally {
            table.readUnlock();
        }
        ChangelogSwitchInfo intent = staged.freezePlacement(table, draft, new AtomicLong(300)::incrementAndGet);
        ChangelogSwitchInfo prepared = intent.prepared();
        ChangelogSwitchInfo frozen = prepared.withFrozenCut(500, versions);
        var constructor = ActivationDecision.class.getDeclaredConstructor(ChangelogSwitchInfo.class,
                long.class, long.class, Map.class, Map.class, Map.class);
        constructor.setAccessible(true);
        activation = constructor.newInstance(frozen, 3L, 20L, versions, Map.of(204L, 40L, 205L, 40L), Map.of());
        table.writeLock();
        try {
            for (ChangelogSwitchInfo record : List.of(intent, prepared, frozen)) {
                Assertions.assertTrue((boolean) Deencapsulation.invoke(table, "applyChangelogSwitchIntent", record));
            }
        } finally {
            table.writeUnlock();
        }
        preparedTable = table;
        restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table), OlapTable.class);
        restored.writeLock();
        try {
            replay();
        } finally {
            restored.writeUnlock();
        }
    }

    private void replay() {
        Assertions.assertTrue((boolean) Deencapsulation.invoke(restored, "replayChangelogActivation", activation));
    }

    private Tablet companion(int n) {
        return restored.getPartition(4).getIndex(20).getTablets().get(n);
    }

    private void register() throws AnalysisException {
        restored.writeLock();
        try {
            registry.registerReplayedChangelog(1, restored);
        } finally {
            restored.writeUnlock();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void draftAllowsWriterDuringSchemaRebuildAndRejectsAnAdvancedCut(boolean commit) throws Exception {
        OlapTable table = preparedTable;
        var job = activation.getPrepared();
        var indexes = staged.buildCompanions(table, job, activation);
        var schema = Mockito.spy(staged);
        var attempts = new AtomicLong();
        var original = table.getBaseIndexMeta();
        Mockito.doAnswer(call -> {
            if (attempts.getAndIncrement() == 0) {
                boolean acquired = CompletableFuture.supplyAsync(() -> {
                    if (!table.tryWriteLock(0, TimeUnit.MILLISECONDS)) {
                        return false;
                    }
                    try {
                        if (commit) {
                            table.getPartition(4).setNextVersion(42);
                        }
                        return true;
                    } finally {
                        table.writeUnlock();
                    }
                }).get(5, TimeUnit.SECONDS);
                Assertions.assertTrue(acquired, "schema rebuild held the table lock");
            }
            return call.callRealMethod();
        }).when(schema).getBaseSchema();
        var draft = table.prepareChangelogDraft(activation, schema, indexes);
        Assertions.assertTrue(attempts.get() > 0);
        if (commit) {
            Assertions.assertNull(draft);
        } else {
            Assertions.assertNotNull(draft);
        }
        Assertions.assertEquals(commit ? 41 : 40, table.getPartition(4).getCommittedVersion());
        Assertions.assertSame(original, table.getBaseIndexMeta());
        Assertions.assertSame(job, table.getChangelogSwitchIntent());
        Assertions.assertFalse(table.hasChangelog());
        Assertions.assertNull(table.getPartition(4).getIndex(20));
    }

    private Tablet registerLiveCompanion() throws Exception {
        var indexes = staged.buildCompanions(preparedTable, activation.getPrepared(), activation);
        Tablet tablet = indexes.get(4L).getTablets().get(0);
        registry.addTablet(tablet.getId(), new TabletMeta(1, 2, 4, 20, 1234, TStorageMedium.SSD, true));
        registry.addReplica(tablet.getId(), tablet.getReplicaByBackendId(9));
        return tablet;
    }

    private TTablet fullReport(long id, long replica, long path) {
        TTablet report = new TTablet();
        report.addToTabletInfos(new TTabletInfo().setTabletId(id).setReplicaId(replica).setPathHash(path)
                .setPartitionId(4).setVersion(40).setSchemaHash(1234).setUsed(true));
        return report;
    }

    private Set<Long> missingFromReport(Map<Long, TTablet> report) {
        var missing = ArrayListMultimap.<Long, Long>create();
        registry.tabletReport(9, report, Map.of(), new HashMap<>(), ArrayListMultimap.create(), missing,
                new HashSet<>(), ArrayListMultimap.create(), new HashMap<>(), new HashMap<>(), HashMultimap.create(),
                ArrayListMultimap.create(), new ArrayList<>(), new ArrayList<>(), new ArrayList<>());
        return Set.copyOf(missing.values());
    }

    @Test
    void reportCollectedDuringPreparationDoesNotImmediatelyLoseTheOnlyReplica() throws Exception {
        Tablet companion = registerLiveCompanion();
        var base = Map.of(104L, fullReport(104, 204, 309));
        Assertions.assertTrue(missingFromReport(base).isEmpty(), "first full report omitted the staged companion");
        Assertions.assertEquals(Set.of(companion.getId()), missingFromReport(base));
    }

    @Test
    void signedPathHashAllowsOneLateCompanionReport() throws Exception {
        long path = Long.parseUnsignedLong("15499974856056196102");
        prepareAtPath(path);
        Tablet companion = registerLiveCompanion();
        var base = Map.of(104L, fullReport(104, 204, path));
        Assertions.assertTrue(missingFromReport(base).isEmpty(), "signed disk identity lost first report protection");
        Assertions.assertEquals(Set.of(companion.getId()), missingFromReport(base));
    }

    @Test
    void anotherSignedPathCannotDelayRecovery() throws Exception {
        prepareAtPath(Long.MIN_VALUE);
        Tablet companion = registerLiveCompanion();
        var base = Map.of(104L, fullReport(104, 204, Long.MIN_VALUE + 1));
        Assertions.assertEquals(Set.of(companion.getId()), missingFromReport(base));
    }

    @Test
    void signedPathWithMissingHashCannotDelayRecovery() throws Exception {
        prepareAtPath(Long.MIN_VALUE);
        Tablet companion = registerLiveCompanion();
        TTablet base = fullReport(104, 204, Long.MIN_VALUE);
        base.getTabletInfos().get(0).unsetPathHash();
        Assertions.assertEquals(Set.of(companion.getId()), missingFromReport(Map.of(104L, base)));
    }

    @Test
    void firstPositiveReportMakesSubsequentLossActionable() throws Exception {
        Tablet tablet = registerLiveCompanion();
        var base = fullReport(104, 204, 309);
        long id = tablet.getId();
        Assertions.assertTrue(missingFromReport(Map.of(104L, base, id,
                fullReport(id, tablet.getReplicaByBackendId(9).getId(), 309))).isEmpty());
        Assertions.assertEquals(Set.of(id), missingFromReport(Map.of(104L, base)));
    }

    @Test
    void missingBaseCannotDelayCompanionRecovery() throws Exception {
        Tablet tablet = registerLiveCompanion();
        Assertions.assertEquals(Set.of(tablet.getId()), missingFromReport(Map.of()));
    }

    @Test
    void differentReplicaOnTheSamePathCannotDelayCompanionRecovery() throws Exception {
        Tablet tablet = registerLiveCompanion();
        var expected = Set.of(tablet.getId());
        Assertions.assertEquals(expected, missingFromReport(Map.of(104L, fullReport(104, 999, 309))));
        Assertions.assertEquals(expected, missingFromReport(Map.of(104L, fullReport(104, 204, 309))));
    }

    @Test
    void differentDiskCannotDelayCompanionRecovery() throws Exception {
        Tablet tablet = registerLiveCompanion();
        Assertions.assertEquals(Set.of(tablet.getId()), missingFromReport(Map.of(104L, fullReport(104, 204, 310))));
    }

    @Test
    void omittedCompanionCanReappearButCannotHideALaterLoss() throws Exception {
        Tablet tablet = registerLiveCompanion();
        long id = tablet.getId();
        var base = fullReport(104, 204, 309);
        Assertions.assertTrue(missingFromReport(Map.of(104L, base)).isEmpty());
        Assertions.assertTrue(missingFromReport(Map.of(104L, base, id,
                fullReport(id, tablet.getReplicaByBackendId(9).getId(), 309))).isEmpty());
        Assertions.assertSame(tablet.getReplicaByBackendId(9), registry.getReplica(id, 9L));
        Assertions.assertEquals(Set.of(id), missingFromReport(Map.of(104L, base)));
    }

    @Test
    void unhealthyBaseCannotDelayRecovery() throws Exception {
        Tablet tablet = registerLiveCompanion();
        var base = fullReport(104, 204, 309);
        base.getTabletInfos().get(0).setUsed(false);
        Assertions.assertEquals(Set.of(tablet.getId()), missingFromReport(Map.of(104L, base)));
    }

    @Test
    void replayedCompanionsRequireTheirFirstReport() throws Exception {
        restored.writeLock();
        try {
            replay();
        } finally {
            restored.writeUnlock();
        }
        register();
        Assertions.assertEquals(Set.of(companion(0).getId(), companion(1).getId()), missingFromReport(
                Map.of(104L, fullReport(104, 204, 309), 105L, fullReport(105, 205, 309))));
    }

    @Test
    void activationDraftDoesNotRescanTheOriginalColumns() throws Exception {
        var indexes = staged.buildCompanions(preparedTable, activation.getPrepared(), activation);
        var original = preparedTable.getBaseIndexMeta();
        var columns = original.getSchema(true);
        var reads = new AtomicLong();
        var field = MaterializedIndexMeta.class.getDeclaredField("schema");
        field.setAccessible(true);
        field.set(original, new AbstractList<Column>() {
            @Override
            public Column get(int index) {
                reads.incrementAndGet();
                return columns.get(index);
            }

            @Override
            public int size() {
                return columns.size();
            }
        });
        OlapTable.ActivationDraft draft;
        try {
            draft = preparedTable.prepareChangelogDraft(activation, staged, indexes);
        } finally {
            field.set(original, columns);
        }
        Assertions.assertNotNull(draft);
        Assertions.assertEquals(0, reads.get(), "activation serialized the superseded schema");
        var baseField = draft.getClass().getDeclaredField("base");
        baseField.setAccessible(true);
        var base = (MaterializedIndexMeta) baseField.get(draft);
        Assertions.assertNotSame(original, base);
        Assertions.assertNotSame(original.getIndexes(), base.getIndexes());
        Assertions.assertEquals(0, base.getChangelogIndexId());
        MaterializedIndexMeta prior = Deencapsulation.invoke(OlapTable.class, "newActivationBase",
                staged, GsonUtils.GSON.toJson(original));
        Assertions.assertEquals(GsonUtils.GSON.toJsonTree(prior), GsonUtils.GSON.toJsonTree(base));
        base.setChangelogIndexId(activation.getCompanionIndexId());
        // Image loading initializes missing column session variables to an empty map.
        Assertions.assertEquals(reloadMeta(restored.getBaseIndexMeta()), reloadMeta(base));
        Assertions.assertSame(original, preparedTable.getBaseIndexMeta());
        Assertions.assertEquals(0, original.getChangelogIndexId());
    }

    private static JsonElement reloadMeta(MaterializedIndexMeta meta) {
        return GsonUtils.GSON.toJsonTree(GsonUtils.GSON.fromJson(
                GsonUtils.GSON.toJson(meta), MaterializedIndexMeta.class));
    }

    @Test
    void draftYieldsBeforeSecondTabletWhenWriterQueuesDuringFirstCapture() throws Exception {
        OlapTable table = preparedTable;
        var job = activation.getPrepared();
        var indexes = staged.buildCompanions(table, job, activation);
        var index = Mockito.spy(indexes.get(4L));
        var targets = index.getTablets();
        Assertions.assertEquals(2, targets.size());
        Tablet first = Mockito.spy(targets.get(0));
        Tablet second = Mockito.spy(targets.get(1));
        Mockito.doReturn(List.of(first, second)).when(index).getTablets();

        // Queue a real writer after the partition check, while examining the first tablet.
        var writer = new AtomicReference<CompletableFuture<Void>>();
        Mockito.doAnswer(call -> {
            if (writer.get() == null) {
                writer.set(CompletableFuture.runAsync(() -> {
                    table.writeLock();
                    table.writeUnlock();
                }));
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (!table.hasChangelogLockWaiters() && System.nanoTime() < until) {
                    Thread.yield();
                }
                Assertions.assertTrue(table.hasChangelogLockWaiters());
            }
            return call.callRealMethod();
        }).when(first).getReplicas();

        long epoch = table.getChangelogPlanEpoch();
        var draft = table.prepareChangelogDraft(activation, staged, Map.of(4L, index));
        Assertions.assertNotNull(writer.get());
        writer.get().get(5, TimeUnit.SECONDS);
        Mockito.verifyNoInteractions(second);
        Assertions.assertNull(draft);
        Assertions.assertTrue(table.tryWriteLock(0, TimeUnit.MILLISECONDS));
        try {
            Assertions.assertSame(job, table.getChangelogSwitchIntent());
            Assertions.assertEquals(epoch, table.getChangelogPlanEpoch());
            Assertions.assertFalse(table.hasPendingChangelogIntent());
            Assertions.assertFalse(table.hasChangelog());
            Assertions.assertEquals(0, table.getChangelogPeriodId());
            Assertions.assertNull(table.getPartition(4).getIndex(20));
            for (Tablet base : table.getPartition(4).getBaseIndex().getTablets()) {
                Assertions.assertFalse(base.hasChangelogTabletId());
            }
        } finally {
            table.writeUnlock();
        }
        // The same placement must still support a complete retry.
        Assertions.assertNotNull(table.prepareChangelogDraft(activation, staged, indexes));
    }

    @Test
    void replayRepairsMissingReplicasAndKeepsBothDirectionsIdempotent() throws Exception {
        register();
        Tablet first = companion(0);
        TabletMeta meta = registry.getTabletMeta(first.getId());
        Assertions.assertEquals(1, meta.getDbId());
        Assertions.assertEquals(2, meta.getTableId());
        Assertions.assertEquals(4, meta.getPartitionId());
        Assertions.assertEquals(20, meta.getIndexId());
        Assertions.assertEquals(1234, meta.getOldSchemaHash());
        Assertions.assertEquals(TStorageMedium.SSD, meta.getStorageMedium());
        Assertions.assertTrue(meta.isChangelog());
        registry.deleteReplica(companion(1).getId(), 9);
        restored.writeLock();
        try {
            replay();
            registry.registerReplayedChangelog(1, restored);
        } finally {
            restored.writeUnlock();
        }
        register();
        Assertions.assertSame(meta, registry.getTabletMeta(first.getId()));
        Assertions.assertEquals(2, registry.getTabletMetaMap().size());
        Assertions.assertEquals(2, registry.getTabletNumByBackendId(9));
        for (Tablet tablet : List.of(first, companion(1))) {
            Replica replica = tablet.getReplicaByBackendId(9);
            Assertions.assertSame(replica, registry.getReplica(tablet.getId(), 9));
            Assertions.assertSame(replica, registry.getBackingReplicaMetaTable().get(9L, tablet.getId()));
        }
    }

    @Test
    void conflictsInSecondBucketCannotInstallFirstOrReplaceExistingObjects() {
        long id = companion(1).getId();
        TabletMeta foreign = new TabletMeta(99, 2, 4, 20, 1234, TStorageMedium.SSD, true);
        registry.addTablet(id, foreign);
        Assertions.assertThrows(AnalysisException.class, this::register);
        Assertions.assertSame(foreign, registry.getTabletMeta(id));
        Assertions.assertNull(registry.getTabletMeta(companion(0).getId()));
        Assertions.assertEquals(0, registry.getTabletNumByBackendId(9));
        registry.deleteTablet(id);
        registry.addTablet(id, new TabletMeta(1, 2, 4, 20, 1234, TStorageMedium.SSD, true));
        Replica foreignReplica = new LocalReplica(999, 9, Replica.ReplicaState.NORMAL, 40, 1234);
        registry.addReplica(id, foreignReplica);
        Assertions.assertThrows(AnalysisException.class, this::register);
        Assertions.assertNull(registry.getTabletMeta(companion(0).getId()));
        Assertions.assertSame(foreignReplica, registry.getReplica(id, 9));
        Assertions.assertSame(foreignReplica, registry.getBackingReplicaMetaTable().get(9L, id));
    }

    @Test
    void replicaIdOwnedByAnotherTabletAndBrokenLinksAreRejected() {
        registry.addTablet(900, new TabletMeta(1, 8, 7, 6, 42, TStorageMedium.HDD, false));
        long id = companion(1).getReplicaByBackendId(9).getId();
        registry.addReplica(900, new LocalReplica(id, 12, Replica.ReplicaState.NORMAL, 40, 42));
        Assertions.assertThrows(AnalysisException.class, this::register);
        Assertions.assertEquals(1, registry.getTabletMetaMap().size());
        Assertions.assertEquals(0, registry.getTabletNumByBackendId(9));
        registry.deleteTablet(900);
        companion(1).setChangelogBaseTabletId(104);
        Assertions.assertThrows(AnalysisException.class, this::register);
        Assertions.assertTrue(registry.getTabletMetaMap().isEmpty());
        Assertions.assertTrue(registry.getBackingReplicaMetaTable().isEmpty());
    }

    @Test
    void requiresTableLockAndRejectsAnotherDatabaseOwningTheBase() {
        Assertions.assertThrows(AnalysisException.class, () -> registry.registerReplayedChangelog(1, restored));
        TabletMeta base = new TabletMeta(99, 2, 4, 3, 42, TStorageMedium.SSD, false);
        registry.addTablet(105, base);
        Assertions.assertThrows(AnalysisException.class, this::register);
        Assertions.assertSame(base, registry.getTabletMeta(105));
        Assertions.assertEquals(1, registry.getTabletMetaMap().size());
        Assertions.assertTrue(registry.getReplicaMetaTable().isEmpty());
        Assertions.assertTrue(registry.getBackingReplicaMetaTable().isEmpty());
    }

    @Test
    void checkpointNeverUpdatesLiveIndex() throws Exception {
        try (var env = Mockito.mockStatic(Env.class)) {
            env.when(Env::isCheckpointThread).thenReturn(true);
            register();
        }
        Assertions.assertTrue(registry.getTabletMetaMap().isEmpty());
        Assertions.assertTrue(registry.getReplicaMetaTable().isEmpty());
        Assertions.assertTrue(registry.getBackingReplicaMetaTable().isEmpty());
    }

    private void reopenOriginalBuckets() throws Exception {
        reopenOriginalBuckets(true);
    }

    private void reopenOriginalBuckets(boolean reload) throws Exception {
        Class<?> periods = Class.forName("org.apache.doris.changelog.ChangelogPeriodTest");
        Assertions.assertTrue((boolean) Deencapsulation.invoke(periods, "disable", restored));
        Assertions.assertFalse(restored.hasChangelog());
        if (reload) {
            restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(restored), OlapTable.class);
        }
        for (Tablet base : restored.getPartition(4).getBaseIndex().getTablets()) {
            Assertions.assertFalse(base.hasChangelogTabletId());
            Replica replica = base.getReplicaByBackendId(9);
            replica.setPathHash(309);
            replica.setSchemaHash(42);
        }
        Deencapsulation.invoke(periods, "activate", restored, Map.of(4L, 40L), Map.of(204L, 40L, 205L, 40L));
        Assertions.assertEquals(103, restored.getChangelogPeriodId());
    }

    @Test
    void unknownReportedDiskCannotStrandCancellationAfterRestart() throws Exception {
        Class<?> periods = Class.forName("org.apache.doris.changelog.ChangelogPeriodTest");
        Assertions.assertTrue((boolean) Deencapsulation.invoke(periods, "disable", restored));
        restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(restored), OlapTable.class);
        restored.setEnableLightSchemaChange(true);
        for (Tablet base : restored.getPartition(4).getBaseIndex().getTablets()) {
            Replica replica = base.getReplicaByBackendId(9);
            replica.setSchemaHash(42);
            replica.setPathHash(309);
        }
        Replica second = restored.getPartition(4).getBaseIndex().getTablet(105).getReplicaByBackendId(9);
        Deencapsulation.invoke(registry, "updateReplicaBasicInfo", second, new TTabletInfo().setPathHash(0));
        Assertions.assertEquals(0, second.getPathHash());

        Env env = publicationEnv();
        Database db = env.getInternalCatalog().getDbNullable(1L);
        Mockito.when(db.getId()).thenReturn(1L);
        Mockito.when(db.getBinlogConfig()).thenReturn(new BinlogConfig());
        Mockito.when(env.getSchemaChangeHandler()).thenReturn(Mockito.mock(SchemaChangeHandler.class));
        MetaIdGenerator ids = new MetaIdGenerator(1000);
        Mockito.when(env.getIdGeneratorBuffer(Mockito.anyLong())).thenAnswer(call ->
                ids.getIdGeneratorBuffer(call.getArgument(0)));
        var plan = ChangelogAlterPlan.analyze("t", restored.getChangelogConfig(), Map.of("changelog.enable", "true"));
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogPreparation.begin(env, db, restored, plan));
        Mockito.verify(env, Mockito.never()).recordChangelogSwitchIntent(Mockito.any());

        // A fresh disk report permits a new attempt. A later move cannot redirect its CANCEL.
        Deencapsulation.invoke(registry, "updateReplicaBasicInfo", second, new TTabletInfo().setPathHash(309));
        var intent = ChangelogPreparation.begin(env, db, restored, plan);
        Mockito.verify(env).recordChangelogSwitchIntent(intent);
        var cancelled = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(intent.cancelled()), ChangelogSwitchInfo.class);
        second.setPathHash(999);
        var request = ChangelogStagedSchema.requestFor(cancelled, second.getId());
        Assertions.assertEquals(TChangelogPairAction.CANCEL, request.getAction());
        Assertions.assertEquals(309, request.getPathHash());
        Assertions.assertEquals(105, request.getCompanion().getBaseTabletId());
    }

    private Env publicationEnv() {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database db = Mockito.mock(Database.class);
        SystemInfoService nodes = Mockito.mock(SystemInfoService.class);
        Backend backend = Mockito.mock(Backend.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(catalog.getDbNullable(1L)).thenReturn(db);
        Mockito.when(db.getTableNullable(2L)).thenReturn(restored);
        Mockito.when(env.isReady()).thenReturn(true);
        Mockito.when(env.isMaster()).thenReturn(true);
        Mockito.when(env.getEpoch()).thenReturn(31L);
        Mockito.when(env.getClusterInfo()).thenReturn(nodes);
        Mockito.when(nodes.getBackend(9L)).thenReturn(backend);
        Mockito.when(backend.getId()).thenReturn(9L);
        Mockito.when(backend.getHost()).thenReturn("127.0.0.1");
        Mockito.when(backend.getBePort()).thenReturn(9060);
        Mockito.when(backend.getProcessEpoch()).thenReturn(5001L);
        Mockito.when(backend.isScheduleAvailable()).thenReturn(true);
        Mockito.when(backend.supportsOnlineChangelog()).thenReturn(true);
        DiskInfo disk = new DiskInfo("/store");
        disk.setPathHash(309);
        Mockito.when(backend.getDisks()).thenReturn(ImmutableMap.of("/store", disk));
        return env;
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void reopenFencesLastPublishBeforeCallbackOrBeforeAck(boolean beforeCallback) throws Exception {
        Env env = publicationEnv();
        var old = ChangelogPublish.retryFromCatalog(env, 1, 2, 101);
        var retiredIds = List.of(companion(0).getId(), companion(1).getId());
        Set<Long> first = new HashSet<>();
        Set<Long> second = new HashSet<>();
        ChangelogPublish.RpcPublisher sender = (target, op) -> {
            long job = restored.getChangelogPeriodId();
            Set<Long> sent = job == 101 ? first : second;
            Assertions.assertTrue(sent.add(op.getBaseReplicaId()));
            boolean last = job == 101 && sent.size() == 2;
            var ask = new TChangelogReplicaLookup().setDispatchId(op.getDispatchId().deepCopy())
                    .setLeaderEpoch(op.getLeaderEpoch()).setBackendId(target.backendId())
                    .setProcessEpoch(target.processEpoch()).setPathHash(target.pathHash())
                    .setBaseReplicaId(op.getBaseReplicaId());
            // Keep the table object, FE term, BE process, disk and both base replicas unchanged.
            if (last && beforeCallback) {
                Assertions.assertDoesNotThrow(() -> reopenOriginalBuckets(false));
            }
            var reply = ChangelogPublish.lookupDispatched(new TNetworkAddress(target.host(), 40001), ask);
            if (last && beforeCallback) {
                Assertions.assertFalse(reply.isSetActivationVersion());
            } else {
                Assertions.assertTrue(reply.isSetActivationVersion());
                Assertions.assertEquals(job, reply.getJobId());
                Assertions.assertEquals(op.getBaseReplicaId(), reply.getBaseReplicaId());
                Assertions.assertEquals(job == 101, retiredIds.contains(reply.getCompanionTabletId()));
            }
            if (last && !beforeCallback) {
                Assertions.assertDoesNotThrow(() -> reopenOriginalBuckets(false));
            }
            return new TStatus(TStatusCode.OK);
        };
        Assertions.assertEquals(ChangelogPublish.Progress.STALE, old.attemptRpc(sender));
        Assertions.assertEquals(Set.of(204L, 205L), first);
        Assertions.assertEquals(ChangelogPublish.Progress.STALE, old.attemptRpc(sender));
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogPublish.retryFromCatalog(env, 1, 2, 101));
        Assertions.assertTrue(second.isEmpty());

        var current = ChangelogPublish.retryFromCatalog(env, 1, 2, 103);
        Assertions.assertEquals(ChangelogPublish.Progress.COMPLETE, current.attemptRpc(sender));
        Assertions.assertEquals(Set.of(204L, 205L), second);
        Assertions.assertEquals(ChangelogPublish.Progress.COMPLETE, current.attemptRpc(sender));
        Assertions.assertEquals(retiredIds, restored.getRetiredChangelogTabletIds(101, 4));
    }

    @Test
    void closingAndReopeningRetainsTheActualOriginalPairOwners() throws Exception {
        reopenOriginalBuckets();
        var image = GsonUtils.GSON.toJsonTree(restored).getAsJsonObject();
        var retired = image.getAsJsonObject("retiredChangelogs").getAsJsonObject("101");
        Assertions.assertTrue(retired.has("originalPreparation"), "original replica ownership was lost");
        ChangelogSwitchInfo original = GsonUtils.GSON.fromJson(
                retired.get("originalPreparation"), ChangelogSwitchInfo.class);
        Assertions.assertTrue(activation.confirms(original));
        Assertions.assertTrue(activation.confirms(restored.getRetiredChangelogPreparation(101)));
        Assertions.assertNull(restored.getRetiredChangelogPreparation(103));
        Assertions.assertNull(restored.getRetiredChangelogPreparation(0));
        Assertions.assertEquals(Map.of(4L, 40L), original.getPartitionVersions());
        Assertions.assertEquals(309L, original.getPlacement().getPairs().get(204L).getPathHash());
        Assertions.assertEquals(104L, original.getPlacement().getPairs().get(204L).getBaseTabletId());
        Assertions.assertNull(restored.captureChangelogActivation(101));
        Assertions.assertNotNull(restored.captureChangelogActivation(103));
    }

    @Test
    void laterBaseRepairCannotRedirectAClosedPeriod() throws Exception {
        reopenOriginalBuckets();
        Tablet base = restored.getPartition(4).getBaseIndex().getTablet(105);
        base.addReplica(new LocalReplica(1205, 9, Replica.ReplicaState.NORMAL, 40, 42), true);
        Assertions.assertEquals(1205, base.getReplicaByBackendId(9).getId());
        OlapTable reloaded = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(restored), OlapTable.class);
        Assertions.assertTrue(activation.confirms(reloaded.getRetiredChangelogPreparation(101)));
        Assertions.assertNull(reloaded.captureChangelogActivation(101));
        Assertions.assertEquals(103, reloaded.getChangelogPeriodId());
    }

    @Test
    void baseReplicaReplacedBeforeCloseCannotRouteTheOriginalPairAfterReload() throws Exception {
        Tablet base = restored.getPartition(4).getBaseIndex().getTablet(105);
        long child = companion(1).getId();
        long childReplica = companion(1).getReplicaByBackendId(9).getId();
        Assertions.assertEquals(205, base.getReplicaByBackendId(9).getId());
        base.addReplica(new LocalReplica(1205, 9, Replica.ReplicaState.NORMAL, 40, 42), true);
        Assertions.assertEquals(1205, base.getReplicaByBackendId(9).getId());
        Assertions.assertEquals(child, base.getChangelogTabletId());

        Class<?> periods = Class.forName("org.apache.doris.changelog.ChangelogPeriodTest");
        Assertions.assertTrue((boolean) Deencapsulation.invoke(periods, "disable", restored));
        Assertions.assertFalse(restored.hasChangelog());
        Assertions.assertFalse(base.hasChangelogTabletId());
        Assertions.assertNull(restored.getRetiredChangelogPreparation(101));

        // Restoring the old ID later cannot change the owners observed at close.
        base.addReplica(new LocalReplica(205, 9, Replica.ReplicaState.NORMAL, 40, 42), true);
        var image = GsonUtils.GSON.toJsonTree(restored).getAsJsonObject();
        var archived = image.getAsJsonObject("retiredChangelogs").getAsJsonObject("101");
        var owner = archived.getAsJsonObject("baseOwners").getAsJsonObject(Long.toString(child));
        Assertions.assertEquals(105, owner.get("tablet").getAsLong());
        Assertions.assertEquals(9, owner.getAsJsonObject("replicas").get("1205").getAsLong());
        OlapTable reloaded = GsonUtils.GSON.fromJson(image, OlapTable.class);
        Assertions.assertEquals(205, reloaded.getPartition(4).getBaseIndex().getTablet(105)
                .getReplicaByBackendId(9).getId());
        Assertions.assertNull(reloaded.getRetiredChangelogPreparation(101));
        Assertions.assertEquals(102, reloaded.getRetiredChangelogPeriod(101).getJobId());
        Assertions.assertEquals(Map.of(childReplica, 9L), reloaded.getRetiredChangelogReplicas(101, child));
    }

    @Test
    void oldImageOrWrongPeriodCannotSupplyARepurposedOwner() throws Exception {
        reopenOriginalBuckets();
        var image = GsonUtils.GSON.toJsonTree(restored).getAsJsonObject();
        var retired = image.getAsJsonObject("retiredChangelogs").getAsJsonObject("101");
        retired.remove("originalPreparation");
        var legacy = GsonUtils.GSON.fromJson(image.deepCopy(), OlapTable.class);
        Assertions.assertNotNull(legacy.getRetiredChangelogPeriod(101));
        Assertions.assertNull(legacy.getRetiredChangelogPreparation(101));
        Assertions.assertNotNull(legacy.captureChangelogActivation(103));
        retired.add("originalPreparation",
                GsonUtils.GSON.toJsonTree(legacy.captureChangelogActivation(103).getPrepared()));
        var mixed = GsonUtils.GSON.fromJson(image, OlapTable.class);
        Assertions.assertNull(mixed.getRetiredChangelogPreparation(101));
        Assertions.assertNull(mixed.captureChangelogActivation(101));
        Assertions.assertNotNull(mixed.captureChangelogActivation(103));
    }

    @ParameterizedTest
    @ValueSource(strings = {"owner", "extra", "missing", "partition", "duplicate", "path",
            "legacyBase", "baseTablet", "baseReplica", "baseBackend", "extraBase"})
    void retirementRequiresAgreementBetweenPlacementAndCloseImage(String drift) throws Exception {
        reopenOriginalBuckets();
        var image = GsonUtils.GSON.toJsonTree(restored).getAsJsonObject();
        var retired = image.getAsJsonObject("retiredChangelogs").getAsJsonObject("101");
        var original = retired.getAsJsonObject("originalPreparation").getAsJsonObject("placement");
        var pairs = original.getAsJsonObject("pairs");
        var pair = pairs.getAsJsonObject("205");
        var owners = retired.getAsJsonObject("replicas").getAsJsonObject(pair.get("tablet").getAsString());
        var buckets = retired.getAsJsonObject("companions");
        var base = retired.getAsJsonObject("baseOwners").getAsJsonObject(pair.get("tablet").getAsString());
        switch (drift) {
            case "legacyBase" -> retired.remove("baseOwners");
            case "baseTablet" -> pair.addProperty("base", 99999L);
            case "baseReplica" -> pairs.add("1205", pairs.remove("205"));
            case "baseBackend" -> base.getAsJsonObject("replicas").addProperty("205", 77L);
            case "extraBase" -> base.getAsJsonObject("replicas").addProperty("1205", 99L);
            case "owner" -> pair.addProperty("be", 77L);
            case "extra" -> owners.addProperty("99999", 7L);
            case "missing" -> owners.remove(pair.get("replica").getAsString());
            case "partition" -> buckets.add("77", buckets.remove("4"));
            case "duplicate" -> buckets.getAsJsonArray("4").add(pair.get("tablet").getAsLong());
            case "path" -> pair.addProperty("path", -1L);
            default -> Assertions.fail(drift);
        }
        OlapTable mixed = GsonUtils.GSON.fromJson(image, OlapTable.class);
        Assertions.assertNull(mixed.getRetiredChangelogPreparation(101), "ambiguous owner: " + drift);
        Assertions.assertNotNull(mixed.getRetiredChangelogPeriod(101));
        Assertions.assertNull(mixed.captureChangelogActivation(101));
        Assertions.assertNotNull(mixed.captureChangelogActivation(103));
    }

    @Test
    void coldReplayRejectsRetiredReplicaInSecondNewBucket() throws Exception {
        long oldTablet = companion(1).getId();
        Replica old = companion(1).getReplicaByBackendId(9);
        reopenOriginalBuckets();
        Assertions.assertEquals(Map.of(old.getId(), 9L), restored.getRetiredChangelogReplicas(101, oldTablet));
        // Image replicas can lack schema/path reports. Matching BE and version do not prove ownership.
        Tablet current = restored.getPartition(4).getIndex(21).getTablets().get(1);
        old.setSchemaHash(-1);
        current.addReplica(old, true);
        Assertions.assertSame(old, current.getReplicaByBackendId(9));
        Assertions.assertThrows(AnalysisException.class, this::register);
        Assertions.assertTrue(registry.getTabletMetaMap().isEmpty());
        Assertions.assertTrue(registry.getReplicaMetaTable().isEmpty());
        Assertions.assertTrue(registry.getBackingReplicaMetaTable().isEmpty());
    }

    @Test
    void coldReplayRejectsRetiredCompanionEvenWithConsistentLinks() throws Exception {
        Tablet old = companion(1);
        reopenOriginalBuckets();
        Partition partition = restored.getPartition(4);
        MaterializedIndex current = partition.getIndex(21);
        Tablet second = current.getTablets().get(1);
        LocalTablet stale = new LocalTablet(old.getId());
        stale.setChangelogBaseTabletId(second.getChangelogBaseTabletId());
        stale.addReplica(second.getReplicaByBackendId(9), true);
        partition.getBaseIndex().getTablets().get(1).setChangelogTabletId(stale.getId());
        MaterializedIndex mixed = new MaterializedIndex(21, MaterializedIndex.IndexState.NORMAL);
        mixed.setIsChangelog(true);
        mixed.appendTablets(List.of(current.getTablets().get(0), stale));
        partition.deleteRollupIndex(21);
        partition.createRollupIndex(mixed);
        Assertions.assertThrows(AnalysisException.class, this::register);
        Assertions.assertTrue(registry.getTabletMetaMap().isEmpty());
        Assertions.assertEquals(0, registry.getTabletNumByBackendId(9));
    }

    @Test
    void delayedActivationCannotOverwriteReopenedBuckets() throws Exception {
        reopenOriginalBuckets(false);
        verifyDelayedActivation();
    }

    @Test
    void delayedActivationCannotOverwriteReopenedBucketsAfterTwoImages() throws Exception {
        reopenOriginalBuckets();
        restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(restored), OlapTable.class);
        verifyDelayedActivation();
    }

    private void verifyDelayedActivation() throws Exception {
        ActivationDecision current = restored.captureChangelogActivation(103);
        Assertions.assertNotNull(current);
        Assertions.assertEquals(101, activation.getPeriodId());
        Partition partition = restored.getPartition(4);
        MaterializedIndex live = partition.getIndex(21);
        List<Tablet> buckets = List.copyOf(live.getTablets());
        Assertions.assertEquals(2, buckets.size());
        restored.writeLock();
        try {
            Assertions.assertFalse((boolean) Deencapsulation.invoke(restored, "replayChangelogActivation", activation));
            Assertions.assertTrue((boolean) Deencapsulation.invoke(restored, "replayChangelogActivation", current));
        } finally {
            restored.writeUnlock();
        }
        Assertions.assertSame(current, restored.captureChangelogActivation(103));
        Assertions.assertNull(restored.captureChangelogActivation(101));
        Assertions.assertEquals(103, restored.getChangelogPeriodId());
        Assertions.assertSame(live, restored.getPartition(4).getIndex(21));
        Assertions.assertNull(restored.getPartition(4).getIndex(20));
        for (int i = 0; i < buckets.size(); i++) {
            Assertions.assertSame(buckets.get(i), live.getTablets().get(i));
            Assertions.assertEquals(buckets.get(i).getId(),
                    partition.getBaseIndex().getTablets().get(i).getChangelogTabletId());
        }
    }

    @Test
    void retiredRegistrationCannotRefillOldSlotsAfterReopen() throws Exception {
        register();
        OlapTable oldImage = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(restored), OlapTable.class);
        Tablet old = companion(0);
        reopenOriginalBuckets();
        register();
        Tablet current = restored.getPartition(4).getIndex(21).getTablets().get(0);
        Replica live = current.getReplicaByBackendId(9);
        Assertions.assertNotEquals(old.getId(), current.getId());
        // A late update keyed by the old tablet must not redirect to the new one.
        Replica late = new LocalReplica(old.getReplicaByBackendId(9).getId(), 9,
                Replica.ReplicaState.NORMAL, 41, 1234);
        registry.addReplica(old.getId(), late);
        Assertions.assertEquals(20, registry.getTabletMeta(old.getId()).getIndexId());
        Assertions.assertEquals(21, registry.getTabletMeta(current.getId()).getIndexId());
        Assertions.assertSame(late, registry.getBackingReplicaMetaTable().get(9L, old.getId()));
        Assertions.assertSame(live, registry.getReplica(current.getId(), 9));
        for (long id : restored.getRetiredChangelogTabletIds(101, 4)) {
            registry.deleteTablet(id);
        }
        oldImage.writeLock();
        try {
            Assertions.assertThrows(AnalysisException.class, () -> registry.registerReplayedChangelog(1, oldImage));
        } finally {
            oldImage.writeUnlock();
        }
        register();
        Assertions.assertEquals(2, registry.getTabletNumByBackendId(9));
        Assertions.assertNull(registry.getTabletMeta(old.getId()));
        Assertions.assertSame(live, registry.getReplica(current.getId(), 9));
        Assertions.assertSame(live, registry.getBackingReplicaMetaTable().get(9L, current.getId()));
    }
}

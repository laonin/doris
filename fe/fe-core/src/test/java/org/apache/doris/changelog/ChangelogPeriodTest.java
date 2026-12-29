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

package org.apache.doris.changelog;

import org.apache.doris.alter.ChangelogStagedSchema;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotId;
import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.DiskInfo;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.LocalReplica;
import org.apache.doris.catalog.LocalTablet;
import org.apache.doris.catalog.LocalTabletInvertedIndex;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapChangelogTableWrapper;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTableWrapper;
import org.apache.doris.catalog.OlapTableWrapper.PartitionScanState;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.RecyclePartitionParam;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.TableProperty;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.TabletMeta;
import org.apache.doris.catalog.View;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.nereids.CTEContext;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.glue.translator.PhysicalPlanTranslator;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.rules.analysis.BindRelation;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.persist.ChangelogSwitchInfo;
import org.apache.doris.persist.ChangelogSwitchInfo.ActivationDecision;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.ModifyTablePropertyOperationLog;
import org.apache.doris.persist.OperationType;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.ScanContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.system.Backend;
import org.apache.doris.system.BackendHbResponse;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.TPlanNode;
import org.apache.doris.thrift.TStorageMedium;
import org.apache.doris.thrift.TTabletInfo;
import org.apache.doris.tso.TSOService;
import org.apache.doris.tso.TSOTimestamp;

import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

class ChangelogPeriodTest {
    private static final long BEFORE = TSOTimestamp.composeRealTso(10_000L, 6L);
    private static final long START = TSOTimestamp.composeRealTso(10_000L, 7L);
    private static final long AFTER = TSOTimestamp.composeRealTso(10_000L, 8L);
    private static final long CUTOFF = TSOTimestamp.calculateCutoff(TSOTimestamp.composePhysicalTimestamp(11_000L), 1L);

    @Test
    void testInclusiveStartPreservesLogicalCounter() {
        Assertions.assertEquals(Pair.of(START, AFTER),
                ChangelogUtils.resolveScanRange(Pair.of(START, AFTER), 2L, START, null, true));
        Assertions.assertEquals(Pair.of(AFTER, null),
                ChangelogUtils.resolveScanRange(Pair.of(AFTER, null), 2L, START, null, false));
        assertRequiresSnapshot(BEFORE, AFTER, null, false);
        assertRequiresSnapshot(0L, null, null, true);
    }

    @Test
    void testGapTakesPrecedenceOverTtlClippingAndExpiry() {
        assertRequiresSnapshot(BEFORE, null, CUTOFF, false);
        assertRequiresSnapshot(BEFORE, null, CUTOFF, true);
    }

    @Test
    void testExclusiveEndMustReachCurrentPeriod() {
        assertRequiresSnapshot(null, BEFORE, null, false);
        assertRequiresSnapshot(null, START, CUTOFF, true);
        assertRequiresSnapshot(BEFORE, START, null, true);
        Assertions.assertEquals(Pair.of(START, AFTER),
                ChangelogUtils.resolveScanRange(Pair.of(null, AFTER), 2L, START, null, true));
    }

    @Test
    void testOmittedStartUsesLaterOfPeriodAndRetention() {
        Assertions.assertEquals(Pair.of(START, null),
                ChangelogUtils.resolveScanRange(Pair.of(null, null), 2L, START, 0L, true));
        Assertions.assertEquals(Pair.of(TSOTimestamp.composePhysicalTimestamp(10_001L), null),
                ChangelogUtils.resolveScanRange(Pair.of(null, null), 2L, START, CUTOFF, true));
    }

    @Test
    void testExpiredOffsetWithinCurrentPeriodUsesScanPolicy() {
        Assertions.assertEquals(Pair.of(TSOTimestamp.nextTso(CUTOFF), null),
                ChangelogUtils.resolveScanRange(Pair.of(START, null), 2L, START, CUTOFF, false));
        AnalysisException expired = Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogUtils.resolveScanRange(Pair.of(START, null), 2L, START, CUTOFF, true));
        Assertions.assertTrue(expired.getMessage().contains(ChangelogUtils.CHANGELOG_OFFSET_EXPIRED));
    }

    @Test
    void testPeriodRequiresRealStart() {
        Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogUtils.resolveScanRange(Pair.of(null, null), 0L, START, null, false));
        Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogUtils.resolveScanRange(Pair.of(null, null), -1L, 0L, null, false));
        for (long invalid : new long[] {-1L, 0L, TSOTimestamp.UNBOUNDED_TSO}) {
            Assertions.assertThrows(AnalysisException.class,
                    () -> ChangelogUtils.resolveScanRange(Pair.of(null, null), 1L, invalid, null, false));
        }
        Assertions.assertEquals(Pair.of(TSOTimestamp.MAX_REAL_TSO, TSOTimestamp.UNBOUNDED_TSO),
                ChangelogUtils.resolveScanRange(Pair.of(null, TSOTimestamp.UNBOUNDED_TSO),
                        1L, TSOTimestamp.MAX_REAL_TSO, null, false));
    }

    @Test
    void testLegacyPeriodKeepsOriginalBoundsAndTtlPolicy() {
        Assertions.assertEquals(Pair.of(0L, BEFORE),
                ChangelogUtils.resolveScanRange(Pair.of(null, BEFORE), 0L, 0L, null, true));
        Assertions.assertEquals(Pair.of(BEFORE, START),
                ChangelogUtils.resolveScanRange(Pair.of(BEFORE, START), 0L, 0L, null, false));
        Assertions.assertEquals(Pair.of(TSOTimestamp.nextTso(CUTOFF), null),
                ChangelogUtils.resolveScanRange(Pair.of(0L, null), 0L, 0L, CUTOFF, false));
        AnalysisException expired = Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogUtils.resolveScanRange(Pair.of(0L, null), 0L, 0L, CUTOFF, true));
        Assertions.assertTrue(expired.getMessage().contains(ChangelogUtils.CHANGELOG_OFFSET_EXPIRED));
    }

    private static void assertRequiresSnapshot(Long start, Long end, Long cutoff, boolean rejectExpiredStart) {
        AnalysisException gap = Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogUtils.resolveScanRange(Pair.of(start, end), 2L, START, cutoff, rejectExpiredStart));
        Assertions.assertTrue(gap.getMessage().contains("Re-snapshot"), gap.getMessage());
        Assertions.assertFalse(gap.getMessage().contains(ChangelogUtils.CHANGELOG_OFFSET_EXPIRED));
    }

    // Only the checkpoint and row TSOs come from rolling5. The FE replay decisions are test inputs.
    private static final long REQUEST = 471368820653031426L;
    private static final long GAP = 471368821743812609L;
    private static final long REOPEN = TSOTimestamp.nextTso(GAP);
    private static final long FOLLOWING = 471368822825418753L;
    private static final long TAIL_REQUEST = 471368878126792706L;

    private static void apply(OlapTable table, ChangelogSwitchInfo job) {
        Assertions.assertTrue((boolean) Deencapsulation.invoke(table, "applyChangelogSwitchIntent", job));
    }

    private static OlapTable recorded() throws Exception {
        Object fixture = Deencapsulation.newInstance(
                Class.forName("org.apache.doris.alter.ChangelogTabletRegistryTest"));
        Deencapsulation.invoke(fixture, "restorePreparedImage");
        return Deencapsulation.getField(fixture, "restored");
    }

    private static boolean disable(OlapTable table) throws Exception {
        return disableAtVersions(table, Map.of(4L, 40L));
    }

    private static boolean disableAtVersions(OlapTable table, Map<Long, Long> versions) throws Exception {
        ChangelogConfig off = new ChangelogConfig(table.getChangelogConfig());
        off.mergeFromProperties(Map.of("changelog.enable", "false"));
        ChangelogSwitchInfo close = new ChangelogSwitchInfo(1, 2, 102, 101, table.getBaseSchemaVersion(),
                versions, table.getChangelogConfig(), off);
        table.writeLock();
        try {
            apply(table, close);
            var cut = Deencapsulation.newInstance(ChangelogSwitchInfo.ClosedPeriod.class,
                    table.getChangelogPeriodStartTso(), GAP - 1, 3L, 20L, table.getNextVersion(), Map.of());
            return Deencapsulation.invoke(table, "applyChangelogSwitchIntent",
                    (ChangelogSwitchInfo) Deencapsulation.invoke(close, "disabled", cut));
        } finally {
            table.writeUnlock();
        }
    }

    private static OlapTable closed() throws Exception {
        OlapTable table = recorded();
        Assertions.assertTrue(disable(table));
        Assertions.assertFalse(table.hasChangelog());
        Assertions.assertEquals(GAP - 1, table.getRetiredChangelogPeriod(101).getClosedPeriod().getEndTso());
        return table;
    }

    private static void reopen(OlapTable table) throws Exception {
        MaterializedIndex base = new MaterializedIndex(3, MaterializedIndex.IndexState.NORMAL);
        LocalTablet tablet = new LocalTablet(106);
        LocalReplica replica = new LocalReplica(206, 9, Replica.ReplicaState.NORMAL, 1, 42);
        replica.setPathHash(309);
        tablet.addReplica(replica, true);
        base.addTablet(tablet, null, true);
        table.writeLock();
        try {
            table.getPartitionInfo().setIsInMemory(4, false);
            Partition retired = table.replacePartition(new Partition(5, "p", base, new RandomDistributionInfo(1)),
                    new RecyclePartitionParam());
            Assertions.assertEquals(4, retired.getId());
        } finally {
            table.writeUnlock();
        }
        activate(table, Map.of(5L, 1L), Map.of(206L, 1L));
    }

    private static void activate(OlapTable table, Map<Long, Long> versions, Map<Long, Long> replicas)
            throws Exception {
        Assertions.assertTrue(activateAt(table, versions, replicas, REOPEN));
    }

    private static boolean activateAt(OlapTable table, Map<Long, Long> versions, Map<Long, Long> replicas,
            long startTso) throws Exception {
        return activateAt(table, versions, replicas, startTso, 103, 21, 500);
    }

    private static boolean activateAt(OlapTable table, Map<Long, Long> versions, Map<Long, Long> replicas,
            long startTso, long period, long index, long firstId) throws Exception {
        Object plan = Deencapsulation.invoke(Class.forName("org.apache.doris.alter.ChangelogAlterPlan"),
                "analyze", table.getName(), table.getChangelogConfig(),
                Map.of("changelog.enable", "true", "changelog.ttl_seconds", "10"));
        ChangelogSwitchInfo job = new ChangelogSwitchInfo(1, 2, period, 0, table.getBaseSchemaVersion(),
                versions, table.getChangelogConfig(), Deencapsulation.invoke(plan, "getTarget"));
        ChangelogStagedSchema schema;
        table.readLock();
        try {
            schema = Deencapsulation.invoke(ChangelogStagedSchema.class, "prepare", table, plan, index, 1235);
        } finally {
            table.readUnlock();
        }
        LongSupplier ids = new AtomicLong(firstId)::incrementAndGet;
        ChangelogSwitchInfo intent = Deencapsulation.invoke(schema, "freezePlacement", table, job, ids);
        var prepared = intent.prepared();
        var frozen = prepared.withFrozenCut(startTso, versions);
        var decision = Deencapsulation.newInstance(ActivationDecision.class, frozen, 3L, index, versions,
                replicas, Map.of());
        table.writeLock();
        try {
            for (var record : List.of(intent, prepared, frozen)) {
                apply(table, record);
            }
            return Deencapsulation.invoke(table, "replayChangelogActivation", decision);
        } finally {
            table.writeUnlock();
        }
    }

    private static Pair<Long, Long> scan(OlapTable table, Map<String, String> params, long reference) {
        return bind(table, new TableScanParams("incr", params, List.of()), reference).getPartitionOffset(5);
    }

    private static OlapChangelogTableWrapper bind(OlapTable table, TableScanParams args, long reference) {
        var relation = new UnboundRelation(new RelationId(1), List.of("t"), List.of(), false,
                List.of(), List.of(), Optional.empty(), Optional.empty(), args, Optional.empty());
        return (OlapChangelogTableWrapper) bindScan(table, relation, reference).getTable();
    }

    private static LogicalOlapScan bindScan(OlapTable table, UnboundRelation relation, long reference) {
        var context = Mockito.mock(CascadesContext.class);
        var statement = Mockito.mock(StatementContext.class);
        Mockito.when(context.getStatementContext()).thenReturn(statement);
        Mockito.when(statement.getChangelogReferenceTso()).thenReturn(reference);
        table.readLock();
        try {
            return Deencapsulation.invoke(new BindRelation(), "makeOlapScan",
                    table, relation, List.of("internal", "db"), context);
        } finally {
            table.readUnlock();
        }
    }

    private static Map<String, String> exact(long period, long start, long end) {
        return Map.of("incrementType", "DETAIL", "periodId", Long.toString(period),
                "startTso", Long.toString(start), "endTso", Long.toString(end));
    }

    private static void rejected(OlapTable table, Map<String, String> params, long reference, String reason) {
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> scan(table, params, reference));
        Assertions.assertTrue(error.getMessage().contains(reason), error.getMessage());
    }

    private static UnboundRelation partitionRead(long partition, long period, long start, long end) {
        String sql = "SELECT k,v FROM t@incr('incrementType'='DETAIL', 'periodId'='" + period
                + "', 'startTso'='" + start + "', 'endTso'='" + end + "') PARTITION (p" + partition + ") ORDER BY k";
        return parseRelation(sql);
    }

    private static UnboundRelation parseRelation(String sql) {
        Plan plan = new NereidsParser().parseSingle(sql);
        while (plan.arity() == 1) {
            plan = plan.child(0);
        }
        return (UnboundRelation) plan;
    }

    @Test
    void viewCannotDropCheckpointOrSnapshotAtReopen() throws Exception {
        OlapTable table = closed();
        reopen(table);
        Assertions.assertEquals(TSOTimestamp.extractPhysicalTime(GAP), TSOTimestamp.extractPhysicalTime(REOPEN));
        String current = "@incr('incrementType'='DETAIL', 'periodId'='103', 'startTso'='" + REOPEN + "')";
        var direct = bindScan(table, parseRelation("SELECT k FROM t" + current), FOLLOWING);
        Assertions.assertEquals(Pair.of(REOPEN, null),
                ((OlapChangelogTableWrapper) direct.getTable()).getPartitionOffset(5));

        var view = new View(6L, "v", table.getBaseSchema());
        view.setInlineViewDefWithSessionVariables("SELECT * FROM db.t", Map.of());
        var context = Mockito.mock(CascadesContext.class);
        var statement = Mockito.mock(StatementContext.class);
        Mockito.when(context.getStatementContext()).thenReturn(statement);
        var name = List.of("internal", "db", "v");
        Mockito.when(statement.getAndCacheViewInfo(name, view))
                .thenThrow(new AssertionError("view expansion lost its read position"));
        for (String suffix : List.of("@incr('periodId'='101', 'startTso'='" + REOPEN + "')",
                "@incr('periodId'='103', 'startTso'='" + GAP + "')", current, " FOR VERSION AS OF " + GAP)) {
            var relation = parseRelation("SELECT k FROM v" + suffix);
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> Deencapsulation.invoke(new BindRelation(), "getLogicalPlan", view, relation, name, context));
            Assertions.assertTrue(error.getMessage().contains("view references"), error.getMessage());
        }
        Mockito.verify(statement, Mockito.never()).getAndCacheViewInfo(name, view);
    }

    @Test
    void cteCannotDiscardSnapshotImmediatelyBeforeReopen() {
        var relation = parseRelation("SELECT k FROM c FOR VERSION AS OF " + GAP);
        var context = Mockito.mock(CascadesContext.class);
        var cte = Mockito.mock(CTEContext.class);
        Mockito.when(context.getCteContext()).thenReturn(cte);
        Mockito.when(cte.findCTEContext("c")).thenReturn(Optional.of(cte));
        Mockito.when(cte.getAnalyzedCTEPlan("c"))
                .thenThrow(new AssertionError("CTE lookup lost its snapshot"));
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> Deencapsulation.invoke(new BindRelation(), "bindWithCurrentDb", context, relation));
        Assertions.assertTrue(error.getMessage().contains("CTE references"), error.getMessage());
        Mockito.verify(cte, Mockito.never()).getAnalyzedCTEPlan("c");
    }

    @Test
    void partitionReplayRechecksTheSameCheckpointAtExpiryAndAfterReopen() throws Exception {
        Object fixture = Deencapsulation.newInstance(Class.forName("org.apache.doris.alter.ChangelogStagedSchemaTest"));
        OlapTable table = Deencapsulation.invoke(fixture, "existingTable");
        var versions = Map.of(4L, 40L, 5L, 50L);
        var replicas = Map.of(409L, 40L, 410L, 40L, 509L, 50L, 510L, 50L);
        // Period and next inclusive TSO from the saved legacy checkpoint. The partition names,
        // exclusive end and statement clocks are test inputs.
        long lower = 445644800000000001L;
        long next = 445644800000000005L;
        long end = TSOTimestamp.nextTso(next);
        Assertions.assertTrue(activateAt(table, versions, replicas, lower, 101, 20, 300));
        long expiry = TSOTimestamp.composePhysicalTimestamp(TSOTimestamp.extractPhysicalTime(next) + 10_000);
        var left = partitionRead(4, 101, next, end);
        var right = partitionRead(5, 101, next, end);
        LogicalOlapScan bound = bindScan(table, left, expiry - 1);
        Assertions.assertEquals(List.of(4L), bound.getSelectedPartitionIds());
        var first = (OlapChangelogTableWrapper) bound.getTable();
        Assertions.assertEquals(Pair.of(next, end), first.getPartitionOffset(4));
        Assertions.assertNull(first.getPartitionOffset(5));
        var second = (OlapChangelogTableWrapper) bindScan(table, right, expiry - 1).getTable();
        Assertions.assertEquals(Pair.of(next, end), second.getPartitionOffset(5));
        Assertions.assertNull(second.getPartitionOffset(4));

        // TTL belongs to the table. Separate reader statements can straddle the inclusive cutoff.
        AnalysisException expired = Assertions.assertThrows(AnalysisException.class,
                () -> bindScan(table, right, expiry));
        Assertions.assertTrue(expired.getMessage().contains(ChangelogUtils.CHANGELOG_OFFSET_EXPIRED));

        // Keep the very same table, partition IDs and names. Construct the physical node only
        // after replay to ensure it cannot capture the new binding for the old logical scan.
        Assertions.assertTrue(disableAtVersions(table, versions));
        activate(table, versions, replicas);
        var tuple = new TupleDescriptor(new TupleId(1));
        tuple.setTable(first);
        var node = new OlapScanNode(new PlanNodeId(1), tuple, "resume", ScanContext.EMPTY);
        node.setSelectedPartitionIds(bound.getSelectedPartitionIds());
        node.setSelectedIndexInfo(bound.getSelectedIndexId(), false, "DETAIL");
        node.setScanParams(left.getScanParams());
        AnalysisException stale = Assertions.assertThrows(AnalysisException.class,
                () -> node.getScanRangeLocations(0));
        Assertions.assertTrue(stale.getMessage().contains("Stale changelog scan"), stale.getMessage());
        Assertions.assertTrue(stale.getMessage().contains("period_id=101"), stale.getMessage());
        AnalysisException mismatch = Assertions.assertThrows(AnalysisException.class,
                () -> bindScan(table, right, FOLLOWING));
        Assertions.assertTrue(mismatch.getMessage().contains("period mismatch"), mismatch.getMessage());
        var current = partitionRead(5, 103, REOPEN, REOPEN + 1);
        var fresh = (OlapChangelogTableWrapper) bindScan(table, current, FOLLOWING).getTable();
        Assertions.assertEquals(Pair.of(REOPEN, REOPEN + 1), fresh.getPartitionOffset(5));
    }

    @Test
    void reopenMustAdvanceOneLogicalTickBeyondClosedPeriod() throws Exception {
        String image = GsonUtils.GSON.toJson(closed());
        long end = GAP - 1;
        long next = TSOTimestamp.nextTso(end);
        Assertions.assertEquals(TSOTimestamp.extractPhysicalTime(end), TSOTimestamp.extractPhysicalTime(next));

        // Independent restores: a rejected frozen cut must never be moved to make it pass.
        for (long start : List.of(end, next)) {
            OlapTable table = GsonUtils.GSON.fromJson(image, OlapTable.class);
            var retired = table.getRetiredChangelogPeriod(101);
            Assertions.assertEquals(end, retired.getClosedPeriod().getEndTso());
            var bases = table.getPartition(4).getBaseIndex().getTablets();
            for (var base : bases) {
                var replica = base.getReplicaByBackendId(9);
                replica.setPathHash(309);
                replica.setSchemaHash(42);
            }
            boolean installed = activateAt(table, Map.of(4L, 40L), Map.of(204L, 40L, 205L, 40L), start);
            Assertions.assertSame(retired, table.getRetiredChangelogPeriod(101));
            if (start == end) {
                Assertions.assertFalse(installed);
                Assertions.assertFalse(table.hasChangelog());
                Assertions.assertTrue(table.getChangelogSwitchIntent().hasValidFrozenCut());
                Assertions.assertNull(table.captureChangelogActivation(103));
                Assertions.assertNull(table.getPartition(4).getIndex(21));
                for (var base : bases) {
                    Assertions.assertFalse(base.hasChangelogTabletId());
                }
            } else {
                Assertions.assertTrue(installed);
                Assertions.assertEquals(next, table.captureChangelogActivation(103).getStartTso());
                rejected(table, exact(101, next, REOPEN), FOLLOWING, "period mismatch");
                rejected(table, exact(103, end, REOPEN), FOLLOWING, "outside the current recording period");
                var range = new TableScanParams("incr", exact(103, next, REOPEN), List.of());
                Assertions.assertEquals(Pair.of(next, REOPEN), bind(table, range, FOLLOWING).getPartitionOffset(4));
            }
        }
    }

    @Test
    void reopenRejectsASecondBucketUsingARetiredTabletAfterImage() throws Exception {
        OlapTable table = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(closed()), OlapTable.class);
        var retired = table.getRetiredChangelogTabletIds(101, 4);
        Assertions.assertTrue(retired.contains(301L));
        var bases = table.getPartition(4).getBaseIndex().getTablets();
        for (var base : bases) {
            var replica = base.getReplicas().get(0);
            replica.setPathHash(309);
            replica.setSchemaHash(42);
        }
        // Allocate 299 and 301 with one intervening replica ID. The first bucket is fresh.
        Assertions.assertFalse(activateAt(table, Map.of(4L, 40L), Map.of(204L, 40L, 205L, 40L),
                REOPEN, 103, 21, 298));
        Assertions.assertFalse(table.hasChangelog());
        Assertions.assertNull(table.getPartition(4).getIndex(21));
        Assertions.assertEquals(retired, table.getRetiredChangelogTabletIds(101, 4));
        for (var base : bases) {
            Assertions.assertFalse(base.hasChangelogTabletId());
        }
    }

    @Test
    void reopenOriginalBucketsAfterImageAndIgnoreLateDisable() throws Exception {
        OlapTable table = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(closed()), OlapTable.class);
        var archived = table.getRetiredChangelogPeriod(101);
        var oldIds = table.getRetiredChangelogTabletIds(101, 4);
        Assertions.assertEquals(2, oldIds.size());
        var bases = table.getPartition(4).getBaseIndex().getTablets();
        for (var base : bases) {
            Assertions.assertFalse(base.hasChangelogTabletId());
        }
        // An image does not contain the live path report. Do not admit placement until the
        // simulated BE report restores the original path and schema for each existing replica.
        Assertions.assertThrows(org.apache.doris.common.AnalysisException.class,
                () -> activate(table, Map.of(4L, 40L), Map.of(204L, 40L, 205L, 40L)));
        for (var base : bases) {
            var replica = base.getReplicas().get(0);
            Assertions.assertEquals(-1, replica.getPathHash());
            replica.setPathHash(309);
            replica.setSchemaHash(42);
        }
        activate(table, Map.of(4L, 40L), Map.of(204L, 40L, 205L, 40L));
        table.writeLock();
        try {
            Deencapsulation.invoke(table, "applyChangelogSwitchIntent", archived);
        } finally {
            table.writeUnlock();
        }
        Assertions.assertEquals(103, table.getChangelogPeriodId());
        Assertions.assertEquals(oldIds, table.getRetiredChangelogTabletIds(101, 4));
        var companions = table.getPartition(4).getIndex(21).getTablets();
        for (int i = 0; i < bases.size(); i++) {
            Assertions.assertFalse(oldIds.contains(bases.get(i).getChangelogTabletId()));
            Assertions.assertEquals(companions.get(i).getId(), bases.get(i).getChangelogTabletId());
            Assertions.assertEquals(bases.get(i).getId(), companions.get(i).getChangelogBaseTabletId());
        }
    }

    @Test
    void longerRetentionDoesNotReviveExpiredCheckpointsAfterReplay() throws Exception {
        OlapTable table = closed();
        for (var base : table.getPartition(4).getBaseIndex().getTablets()) {
            base.getReplicaByBackendId(9).setPathHash(309);
            base.getReplicaByBackendId(9).setSchemaHash(42);
        }
        activate(table, Map.of(4L, 40L), Map.of(204L, 40L, 205L, 40L));
        Env env = Mockito.mock(Env.class);
        Database db = Mockito.mock(Database.class);
        Mockito.when(db.getId()).thenReturn(1L);
        TSOService clock = Mockito.mock(TSOService.class);
        Mockito.when(clock.getTSO()).thenReturn(FOLLOWING);
        Mockito.when(env.getTSOService()).thenReturn(clock);
        EditLog log = Mockito.mock(EditLog.class);
        Mockito.doCallRealMethod().when(env).setEditLog(log);
        env.setEditLog(log);
        Mockito.doCallRealMethod().when(env).updateChangelogConfig(
                Mockito.same(db), Mockito.same(table), Mockito.any(ChangelogConfig.class));

        // Reproduce both journal writes of a retention extension. The first keeps
        // the shorter policy until every tablet has acknowledged the longer one.
        ChangelogConfig staged = new ChangelogConfig(table.getChangelogConfig());
        staged.setTtlSeconds(4);
        staged.setConfigVersion(staged.getConfigVersion() + 1);
        table.writeLock();
        try {
            table.setChangelogConfig(staged);
            staged = new ChangelogConfig(staged);
            staged.setConfigVersion(staged.getConfigVersion() + 1);
            env.updateChangelogConfig(db, table, staged);
        } finally {
            table.writeUnlock();
        }
        rejected(table, exact(103, REOPEN, FOLLOWING), FOLLOWING, ChangelogUtils.CHANGELOG_OFFSET_EXPIRED);
        OlapTable replay = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table), OlapTable.class);
        ChangelogConfig extended = new ChangelogConfig(staged);
        extended.setTtlSeconds(10);
        table.writeLock();
        try {
            env.updateChangelogConfig(db, table, extended);
        } finally {
            table.writeUnlock();
        }

        var records = ArgumentCaptor.forClass(ModifyTablePropertyOperationLog.class);
        Mockito.verify(log, Mockito.times(2)).logUpdateBinlogConfig(records.capture());
        var entry = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(records.getValue()),
                ModifyTablePropertyOperationLog.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(catalog.getDbOrMetaException(1L)).thenReturn(db);
        Mockito.when(db.getTableOrMetaException(table.getId(), TableType.OLAP)).thenReturn(replay);
        Mockito.doCallRealMethod().when(env).replayModifyTableProperty(OperationType.OP_UPDATE_BINLOG_CONFIG, entry);
        env.replayModifyTableProperty(OperationType.OP_UPDATE_BINLOG_CONFIG, entry);
        long cutoff = TSOTimestamp.calculateCutoff(FOLLOWING, 4);
        long first = TSOTimestamp.nextTso(cutoff);
        for (var restored : List.of(table, replay, GsonUtils.GSON.fromJson(
                GsonUtils.GSON.toJson(replay), OlapTable.class))) {
            Assertions.assertEquals(10, restored.getChangelogConfig().getTtlSeconds());
            rejected(restored, exact(103, REOPEN, FOLLOWING), FOLLOWING, ChangelogUtils.CHANGELOG_OFFSET_EXPIRED);
            rejected(restored, exact(103, cutoff, FOLLOWING), FOLLOWING, ChangelogUtils.CHANGELOG_OFFSET_EXPIRED);
            var args = new TableScanParams("incr", exact(103, first, FOLLOWING), List.of());
            Assertions.assertEquals(Pair.of(first, FOLLOWING), bind(restored, args, FOLLOWING).getPartitionOffset(4));
        }
        // A second extension sees a less restrictive computed cutoff. The durable
        // high-water mark must not move backwards even though the clock has advanced.
        Mockito.when(clock.getTSO()).thenReturn(TSOTimestamp.nextTso(FOLLOWING));
        ChangelogConfig again = new ChangelogConfig(extended);
        again.setConfigVersion(again.getConfigVersion() + 1);
        table.writeLock();
        try {
            env.updateChangelogConfig(db, table, again);
            again = new ChangelogConfig(again);
            again.setTtlSeconds(20);
            env.updateChangelogConfig(db, table, again);
        } finally {
            table.writeUnlock();
        }
        Mockito.verify(clock, Mockito.times(2)).getTSO();
        OlapTable latest = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table), OlapTable.class);
        rejected(latest, exact(103, cutoff, FOLLOWING), FOLLOWING, ChangelogUtils.CHANGELOG_OFFSET_EXPIRED);
        var retained = new TableScanParams("incr", exact(103, first, FOLLOWING), List.of());
        Assertions.assertEquals(Pair.of(first, FOLLOWING), bind(latest, retained, FOLLOWING).getPartitionOffset(4));
    }

    @Test
    void reopenedCheckpointCannotOutliveRetentionChange() throws Exception {
        OlapTable table = closed();
        for (var base : table.getPartition(4).getBaseIndex().getTablets()) {
            base.getReplicaByBackendId(9).setPathHash(309);
            base.getReplicaByBackendId(9).setSchemaHash(42);
        }
        activate(table, Map.of(4L, 40L), Map.of(204L, 40L, 205L, 40L));
        checkCheckpointRetention(GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table), OlapTable.class));
    }

    private static void checkCheckpointRetention(OlapTable table) {
        Assertions.assertEquals(103, table.getChangelogPeriodId());
        Assertions.assertEquals(REOPEN, table.getChangelogPeriodStartTso());
        rejected(table, exact(101, REOPEN, FOLLOWING), FOLLOWING, "period mismatch");
        rejected(table, exact(103, GAP, FOLLOWING), FOLLOWING, "outside the current recording period");
        var args = new TableScanParams("incr", exact(103, REOPEN, FOLLOWING), List.of());
        var planned = bind(table, args, FOLLOWING);
        Assertions.assertEquals(Pair.of(REOPEN, FOLLOWING), planned.getPartitionOffset(4));

        // The opening millisecond is retained for ten seconds, but not for four.
        // Keep the statement TSO fixed so only the policy changes.
        ChangelogConfig shorter = new ChangelogConfig(table.getChangelogConfig());
        shorter.setConfigVersion(shorter.getConfigVersion() + 1);
        shorter.setTtlSeconds(4);
        table.writeLock();
        try {
            table.setChangelogConfig(shorter);
        } finally {
            table.writeUnlock();
        }
        rejected(table, exact(103, REOPEN, FOLLOWING), FOLLOWING, ChangelogUtils.CHANGELOG_OFFSET_EXPIRED);
        rejected(table, exact(103, GAP, FOLLOWING), FOLLOWING, "outside the current recording period");
        long retained = TSOTimestamp.nextTso(TSOTimestamp.calculateCutoff(FOLLOWING, 4));
        var fresh = new TableScanParams("incr", exact(103, retained, FOLLOWING), List.of());
        Assertions.assertEquals(Pair.of(retained, FOLLOWING), bind(table, fresh, FOLLOWING).getPartitionOffset(4));
        assertStale(() -> planned.getPartitionOffset(4));

        // Restoring the previous duration cannot restore evicted history.
        ChangelogConfig restored = new ChangelogConfig(shorter);
        restored.setConfigVersion(restored.getConfigVersion() + 1);
        restored.setTtlSeconds(10);
        table.writeLock();
        try {
            table.setChangelogConfig(restored);
        } finally {
            table.writeUnlock();
        }
        assertStale(() -> planned.getPartitionOffset(4));
    }

    @Test
    void reopenedRangeRejectsRetiredTabletsBeforePruning() throws Exception {
        OlapTable table = closed();
        long retired = table.getRetiredChangelogTabletIds(101, 4).get(1);
        for (var base : table.getPartition(4).getBaseIndex().getTablets()) {
            base.getReplicaByBackendId(9).setPathHash(309);
            base.getReplicaByBackendId(9).setSchemaHash(42);
        }
        activate(table, Map.of(4L, 40L), Map.of(204L, 40L, 205L, 40L));
        long current = table.getPartition(4).getIndex(21).getTablets().get(0).getId();
        String sql = "SELECT k,v FROM t@incr('incrementType'='DETAIL', 'periodId'='103', 'startTso'='"
                + REOPEN + "', 'endTso'='" + FOLLOWING + "') TABLET (";

        LogicalOlapScan scan = bindScan(table, parseRelation(sql + current + ")"), FOLLOWING);
        Assertions.assertEquals(List.of(current), scan.getSelectedTabletIds());
        Assertions.assertEquals(21L, scan.getSelectedIndexId());
        Assertions.assertEquals(Pair.of(REOPEN, FOLLOWING),
                ((OlapChangelogTableWrapper) scan.getTable()).getPartitionOffset(4));

        // A valid tablet alongside an old one must not turn an incomplete range into a success.
        for (String ids : List.of(Long.toString(retired), current + ", " + retired)) {
            UnboundRelation relation = parseRelation(sql + ids + ")");
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> bindScan(table, relation, FOLLOWING));
            Assertions.assertTrue(error.getMessage().contains("INCR tablet " + retired), error.getMessage());
        }
    }

    @Test
    void reopenedCheckpointCannotResumeFromPartiallyRestoredBuckets() throws Exception {
        var args = resumeRead(103L, REOPEN).getScanParams();
        withReopenedScan((table, registry, previous, current, node) -> {
            MaterializedIndex index = table.getPartition(4).getIndex(21);
            List<Tablet> buckets = List.copyOf(index.getTablets());
            Assertions.assertEquals(2, buckets.size());
            // Re-plan from the same open-ended checkpoint as the index is restored.
            // The registry still has every replica, even for buckets missing from this index.
            for (int count = 0; count <= buckets.size(); count++) {
                table.writeLock();
                try {
                    index.clearTabletsForRestore();
                    index.appendTablets(buckets.subList(0, count));
                } finally {
                    table.writeUnlock();
                }
                if (count < buckets.size()) {
                    Assertions.assertSame(current.getReplicaByBackendId(9), registry.getReplica(current.getId(), 9));
                    assertStale(() -> newReopenedScan(table, args).init());
                }
            }
            var resumed = newReopenedScan(table, args);
            Assertions.assertDoesNotThrow(resumed::init);
            var ranges = resumed.getScanRangeLocations(0);
            Assertions.assertEquals(2, ranges.size());
            Assertions.assertEquals(REOPEN, ranges.get(1).getScanRange().getPaloScanRange().getStartTso());
        });
    }

    private static void publishFirstReopenedChange(OlapTable table) {
        Partition partition = table.getPartition(4);
        table.writeLock();
        try {
            for (var index : List.of(partition.getBaseIndex(), partition.getIndex(21))) {
                for (var tablet : index.getTablets()) {
                    tablet.getReplicaByBackendId(9).updateVersion(41);
                }
            }
            partition.setNextVersion(42);
            partition.updateVisibleVersionAndTime(41, 123457, REOPEN + 1);
        } finally {
            table.writeUnlock();
        }
    }

    @Test
    void reopenedCheckpointRejectsChangedCutoffWithoutPolicyChange() throws Exception {
        withReopenedScan((table, registry, previous, current, node) -> {
            var policy = new ChangelogConfig(table.getChangelogConfig());
            table.writeLock();
            try {
                table.getTableProperty().getProperties().put(TableProperty.CHANGELOG_EXPIRED_THROUGH,
                        Long.toString(REOPEN));
            } finally {
                table.writeUnlock();
            }
            Assertions.assertEquals(policy, table.getChangelogConfig());
            Assertions.assertEquals(REOPEN, ChangelogUtils.retentionCutoff(table, FOLLOWING));
            assertStaleDispatch(node);
        });
    }

    @Test
    void reopenedCheckpointCannotSkipAnUnavailableBucket() throws Exception {
        var args = resumeRead(103L, REOPEN).getScanParams();
        withReopenedScan((table, registry, previous, current, node) -> {
            publishFirstReopenedChange(table);
            ConnectContext.get().getSessionVariable().skipBadTablet = true;
            var complete = newReopenedScan(table, args);
            Assertions.assertDoesNotThrow(complete::init);
            Assertions.assertEquals(2, complete.getScanRangeLocations(0).size());

            table.writeLock();
            try {
                current.getReplicaByBackendId(9).setBad(true);
            } finally {
                table.writeUnlock();
            }
            var retry = newReopenedScan(table, args);
            var error = Assertions.assertThrows(UserException.class, retry::init);
            Assertions.assertTrue(error.getMessage().contains("no queryable replica found in tablet: "
                    + current.getId()), error.getMessage());
        });
    }

    @Test
    void reopenedCheckpointCannotLowerOneBucketVersion() throws Exception {
        var args = resumeRead(103L, REOPEN).getScanParams();
        withReopenedScan((table, registry, previous, current, node) -> {
            Partition partition = table.getPartition(4);
            publishFirstReopenedChange(table);
            table.writeLock();
            try {
                current.getReplicaByBackendId(9).updateVersionForRestore(40);
            } finally {
                table.writeUnlock();
            }
            // The open-ended read includes the first new commit. Reading versions 41 and 40
            // with the same exclusive end would allow the checkpoint to pass the missing change.
            Assertions.assertEquals(41, partition.getVisibleVersion());
            Assertions.assertEquals(40, registry.getReplica(current.getId(), 9).getVersion());
            ConnectContext.get().getSessionVariable().skipMissingVersion = true;
            var retry = newReopenedScan(table, args);
            var error = Assertions.assertThrows(UserException.class, retry::init);
            Assertions.assertTrue(error.getMessage().contains("skip_missing_version"), error.getMessage());
        });
    }

    @Test
    void reopenedCheckpointRejectsBadReplicaOnRedispatch() throws Exception {
        withReopenedScan((table, registry, previous, current, node) -> {
            Replica live = current.getReplicaByBackendId(9);
            // A report with used=false marks the same replica bad without rewinding its version.
            table.writeLock();
            try {
                Assertions.assertTrue(live.setBad(true));
            } finally {
                table.writeUnlock();
            }
            Assertions.assertSame(live, registry.getReplica(current.getId(), 9));
            Assertions.assertTrue(live.checkVersionCatchUp(40, false));
            assertStaleDispatch(node);
        });
    }

    @Test
    void reopenedCheckpointRequiresReplicaAtPlannedReadVersion() throws Exception {
        var args = resumeRead(103L, REOPEN).getScanParams();
        withReopenedScan((table, registry, previous, current, node) -> {
            Partition partition = table.getPartition(4);
            Replica live = current.getReplicaByBackendId(9);
            // Publish the first change after reopening, then plan a second read of the same bucket.
            publishFirstReopenedChange(table);
            var resumed = newReopenedScan(table, args);
            Assertions.assertDoesNotThrow(resumed::init);
            resumed.finalizeForNereids();
            var range = resumed.getScanRangeLocations(0).get(1).getScanRange().getPaloScanRange();
            Assertions.assertEquals(current.getId(), range.getTabletId());
            Assertions.assertEquals("41", range.getVersion());

            // Restore in place. Only the older plan can still read its complete snapshot.
            table.writeLock();
            try {
                live.updateVersionForRestore(40);
            } finally {
                table.writeUnlock();
            }
            Assertions.assertSame(live, registry.getReplica(current.getId(), 9));
            Assertions.assertSame(live, current.getReplicaByBackendId(9));
            Assertions.assertEquals(40L, live.getVersion());
            Assertions.assertEquals(41L, partition.getVisibleVersion());
            var olderRange = node.getScanRangeLocations(0).get(1).getScanRange().getPaloScanRange();
            Assertions.assertEquals("40", olderRange.getVersion());
            assertStaleDispatch(resumed);
            live.updateVersion(41);
            Assertions.assertEquals(2, resumed.getScanRangeLocations(0).size());
        });
    }

    private static OlapChangelogTableWrapper.RecordingSnapshot bindSnapshot(OlapTable table, long point) {
        var relation = parseRelation("SELECT k, v FROM t FOR VERSION AS OF " + point);
        return (OlapChangelogTableWrapper.RecordingSnapshot) bindScan(table, relation, FOLLOWING).getTable();
    }

    private static void advertiseReader(boolean supported) {
        Backend be = Env.getCurrentSystemInfo().getBackend(9);
        BackendHbResponse reply = new BackendHbResponse(9, 9060, 8040, 8060, System.currentTimeMillis(),
                11, "new", "mix", 0, 0, false, 0);
        reply.setOnlineChangelogSupported(true);
        reply.setRecordingSnapshotSupported(supported);
        be.handleHbResponse(reply, false);
        Assertions.assertEquals(supported, be.supportsRecordingSnapshot());
    }

    private static OlapScanNode snapshotNode(OlapTable table, LocalTabletInvertedIndex registry) {
        for (Tablet base : table.getPartition(4).getBaseIndex().getTablets()) {
            registry.addTablet(base.getId(), new TabletMeta(1, 2, 4, 3, 42, TStorageMedium.SSD, false));
            registry.addReplica(base.getId(), base.getReplicaByBackendId(9));
        }
        var tuple = new TupleDescriptor(new TupleId(1));
        tuple.setTable(bindSnapshot(table, REOPEN));
        var scan = new OlapScanNode(new PlanNodeId(1), tuple, "snapshot", ScanContext.EMPTY);
        scan.setSelectedPartitionIds(List.of(4L));
        scan.setSelectedIndexInfo(3, false, "DETAIL");
        return scan;
    }

    @Test
    void recordingSnapshotProjectsBaseColumnsWithoutCommitTso() throws Exception {
        withReopenedScan((table, registry, previous, current, flink) -> {
            var relation = parseRelation("SELECT k, v FROM t FOR VERSION AS OF " + REOPEN);
            var logical = bindScan(table, relation, FOLLOWING);
            var schema = table.getBaseSchema(true);
            Assertions.assertTrue(schema.stream().anyMatch(Column::isCommitTsoColumn));
            var expected = schema.stream().filter(c -> !c.isCommitTsoColumn()).map(Column::getName).toList();
            Assertions.assertTrue(expected.containsAll(List.of("k", "v")));
            var tuple = new TupleDescriptor(new TupleId(1));
            tuple.setTable(logical.getTable());
            for (var output : logical.getOutput()) {
                var slot = new SlotDescriptor(new SlotId(tuple.getSlots().size()), tuple.getId());
                slot.setColumn(schema.stream().filter(c -> c.getName().equals(output.getName()))
                        .findFirst().orElseThrow());
                tuple.addSlot(slot);
            }
            new OlapScanNode(new PlanNodeId(1), tuple, "snapshot", ScanContext.EMPTY);
            Assertions.assertEquals(expected, logical.getOutput().stream().map(s -> s.getName()).toList());
            Assertions.assertEquals(expected, logical.getOutputByIndex(table.getBaseIndexId()).stream()
                    .map(s -> s.getName()).toList());
            Assertions.assertTrue(table.getBaseSchema(true).stream().anyMatch(Column::isCommitTsoColumn));
        });
    }

    @Test
    void recordingSnapshotDoesNotNeedStorageCommitTso() throws Exception {
        withReopenedScan((table, registry, previous, current, flink) -> {
            var scan = snapshotNode(table, registry);
            for (boolean lazy : List.of(false, true)) {
                var required = new HashSet<SlotId>();
                Deencapsulation.invoke(new PhysicalPlanTranslator(), "preserveStorageSemanticSlots",
                        scan, required, lazy);
                Assertions.assertTrue(required.isEmpty());
            }
        });
    }

    @Test
    void recordingSnapshotRejectsExplicitCommitTsoAndStreamStillRequiresIt() throws Exception {
        withReopenedScan((table, registry, previous, current, flink) -> {
            var tuple = new TupleDescriptor(new TupleId(1));
            tuple.setTable(bindSnapshot(table, REOPEN));
            var slot = new SlotDescriptor(new SlotId(2), tuple.getId());
            slot.setColumn(table.getBaseSchema(true).stream().filter(Column::isCommitTsoColumn)
                    .findFirst().orElseThrow());
            tuple.addSlot(slot);
            var error = Assertions.assertThrows(AnalysisException.class,
                    () -> new OlapScanNode(new PlanNodeId(1), tuple, "snapshot", ScanContext.EMPTY));
            Assertions.assertTrue(error.getMessage().contains("pre-activation commit TSO"));
            tuple.setTable(new OlapTableWrapper(table, Map.of()));
            var stream = new OlapScanNode(new PlanNodeId(2), tuple, "stream", ScanContext.EMPTY);
            var required = new HashSet<SlotId>();
            Deencapsulation.invoke(new PhysicalPlanTranslator(), "preserveStorageSemanticSlots",
                    stream, required, false);
            Assertions.assertEquals(List.of(slot.getId()), List.copyOf(required));
        });
    }

    @Test
    void bindRecordedSnapshotKeepsExclusiveBoundsAndBaseIdentity() throws Exception {
        withReopenedScan((table, registry, previous, current, flink) -> {
            var snapshot = bindSnapshot(table, REOPEN);
            Assertions.assertEquals(103L, snapshot.getRecordingId());
            Assertions.assertEquals(REOPEN, snapshot.getRecordingStart());
            Assertions.assertEquals(REOPEN + 1, snapshot.getEndTso(4, 3));
            Assertions.assertEquals(Long.MAX_VALUE, bindSnapshot(table, Long.MAX_VALUE).getEndTso(4, 3));
            Assertions.assertNotEquals(snapshot, bindSnapshot(table, FOLLOWING));
            Assertions.assertThrows(AnalysisException.class, () -> bindSnapshot(table, REOPEN - 1));
            assertStale(() -> snapshot.getEndTso(4, 21));
            assertStale(() -> snapshot.getEndTso(5, 3));
        });
    }

    @Test
    void sendRecordedSnapshotToEveryBucketAndRecheckCapabilityOnDispatch() throws Exception {
        withReopenedScan((table, registry, previous, current, flink) -> {
            advertiseReader(true);
            var scan = snapshotNode(table, registry);
            Assertions.assertDoesNotThrow(scan::init);
            scan.finalizeForNereids();
            var ranges = scan.getScanRangeLocations(0);
            Assertions.assertEquals(2, ranges.size());
            for (var locations : ranges) {
                var range = locations.getScanRange().getPaloScanRange();
                Assertions.assertTrue(range.isSetRecordingSnapshot());
                Assertions.assertEquals(REOPEN, range.getRecordingSnapshot().getStartTso());
                Assertions.assertEquals(103L, range.getRecordingSnapshot().getPeriodId());
                Assertions.assertEquals(REOPEN + 1, range.getEndTso());
                Assertions.assertFalse(range.isSetStartTso());
            }
            TPlanNode plan = new TPlanNode();
            Deencapsulation.invoke(scan, "toThrift", plan);
            Assertions.assertFalse(plan.getOlapScanNode().isReadChangelog());
            advertiseReader(false);
            assertStaleDispatch(scan);
            Assertions.assertEquals(2, flink.getScanRangeLocations(0).size());
        });
    }

    @Test
    void rejectRecordedSnapshotOnLegacyBackendBeforeDispatch() throws Exception {
        withReopenedScan((table, registry, previous, current, flink) -> {
            var scan = snapshotNode(table, registry);
            var failure = Assertions.assertThrows(Exception.class, () -> {
                scan.init();
                scan.finalizeForNereids();
                scan.getScanRangeLocations(0);
            });
            Assertions.assertTrue(failure.getMessage().contains("cannot read recording snapshots"),
                    failure.getMessage());
        });
    }

    @Test
    void rejectRecordedSnapshotAfterRewiringBaseBucket() throws Exception {
        withReopenedScan((table, registry, previous, current, flink) -> {
            advertiseReader(true);
            var scan = snapshotNode(table, registry);
            Assertions.assertDoesNotThrow(scan::init);
            scan.finalizeForNereids();
            Assertions.assertEquals(2, scan.getScanRangeLocations(0).size());
            table.getPartition(4).getBaseIndex().getTablets().get(1).setChangelogTabletId(previous.getId());
            assertStaleDispatch(scan);
        });
    }

    private static OlapScanNode newReopenedStreamScan(OlapTable table) {
        var state = new PartitionScanState(Pair.of(REOPEN, FOLLOWING), null, null);
        return newChangelogScan(OlapChangelogTableWrapper.forStream(table, Map.of(4L, state)),
                new TableScanParams(TableScanParams.INCREMENTAL_READ,
                        Map.of(OlapScanNode.OLAP_INCREMENT_TYPE, "DETAIL"), List.of()));
    }

    @Test
    void reopenedFlinkRejectsChangedBackendHost() throws Exception {
        withReopenedScan((table, registry, previous, current, node) -> {
            Backend backend = Env.getCurrentSystemInfo().getBackend(9L);
            backend.setHost("127.0.0.2");
            Assertions.assertTrue(backend.isQueryAvailable());
            assertStaleDispatch(node);
            backend.setHost("127.0.0.1");
            Assertions.assertEquals(2, node.getScanRangeLocations(0).size());
        });
    }

    @Test
    void reopenedTableStreamRejectsChangedBackendPort() throws Exception {
        withReopenedScan((table, registry, previous, current, node) -> {
            var stream = newReopenedStreamScan(table);
            Assertions.assertDoesNotThrow(stream::init);
            stream.finalizeForNereids();
            Backend backend = Env.getCurrentSystemInfo().getBackend(9L);
            backend.setBePort(9061);
            Assertions.assertTrue(backend.isQueryAvailable());
            assertStaleDispatch(stream);
            backend.setBePort(9060);
            Assertions.assertEquals(2, stream.getScanRangeLocations(0).size());
        });
    }

    @Test
    void replannedFlinkUsesTheCurrentBackendAddress() throws Exception {
        var args = resumeRead(103L, REOPEN).getScanParams();
        withReopenedScan((table, registry, previous, current, node) -> {
            Backend backend = Env.getCurrentSystemInfo().getBackend(9L);
            backend.setHost("127.0.0.2");
            backend.setBePort(9061);
            var fresh = newReopenedScan(table, args);
            Assertions.assertDoesNotThrow(fresh::init);
            fresh.finalizeForNereids();
            var ranges = fresh.getScanRangeLocations(0);
            Assertions.assertEquals(2, ranges.size());
            for (var range : ranges) {
                var server = range.getLocations().get(0).getServer();
                Assertions.assertEquals("127.0.0.2", server.getHostname());
                Assertions.assertEquals(9061, server.getPort());
                Assertions.assertEquals(REOPEN, range.getScanRange().getPaloScanRange().getStartTso());
            }
            Deencapsulation.invoke(fresh, "toThrift", new TPlanNode());
            assertStaleDispatch(node);
        });
    }

    @Test
    void reopenedScanRejectsUnavailableBackendAfterPlanning() throws Exception {
        withReopenedScan((table, registry, previous, current, node) -> {
            var stream = newReopenedStreamScan(table);
            Assertions.assertDoesNotThrow(stream::init);
            stream.finalizeForNereids();
            Backend backend = Env.getCurrentSystemInfo().getBackend(9L);
            backend.setQueryDisabled(true);
            Assertions.assertFalse(backend.isQueryAvailable());
            assertStaleDispatch(node);
            assertStaleDispatch(stream);
            backend.setQueryDisabled(false);
            Assertions.assertEquals(2, node.getScanRangeLocations(0).size());
            Assertions.assertEquals(2, stream.getScanRangeLocations(0).size());
        });
    }

    @Test
    void reopenedScanRejectsDuplicateDiskHash() throws Exception {
        withReopenedScan((table, registry, previous, current, node) -> {
            Backend backend = Env.getCurrentSystemInfo().getBackend(9L);
            DiskInfo other = new DiskInfo("/other");
            other.setPathHash(309);
            backend.setDisks(ImmutableMap.of("/test", backend.getDisks().get("/test"), "/other", other));
            assertStaleDispatch(node);
            other.setState(DiskInfo.DiskState.OFFLINE);
            assertStaleDispatch(node);
            other.setPathHash(310);
            Assertions.assertEquals(2, node.getScanRangeLocations(0).size());
            Deencapsulation.invoke(node, "toThrift", new TPlanNode());
        });
    }

    @Test
    void reopenedScanChecksReplicaAfterDiskReport() throws Exception {
        withReopenedScan((table, registry, previous, current, node) -> {
            Backend backend = Env.getCurrentSystemInfo().getBackend(9L);
            Replica live = current.getReplicaByBackendId(9);
            DiskInfo disk = Mockito.mock(DiskInfo.class);
            Mockito.when(disk.isAlive()).thenReturn(true);
            Mockito.when(disk.getPathHash()).thenAnswer(ignored -> {
                live.setBad(true);
                return 309L;
            });
            backend.setDisks(ImmutableMap.of("/test", disk));
            Assertions.assertAll(() -> {
                live.setBad(false);
                assertStale(() -> node.getScanRangeLocations(0));
            }, () -> {
                live.setBad(false);
                assertStale(() -> Deencapsulation.invoke(node, "toThrift", new TPlanNode()));
            });
        });
    }

    @Test
    void reopenedFlinkAndStreamRejectRetiredDiskBeforeReplicaReport() throws Exception {
        var args = resumeRead(103L, REOPEN).getScanParams();
        withReopenedScan((table, registry, previous, current, node) -> {
            var flink = newReopenedScan(table, args);
            var stream = newReopenedStreamScan(table);
            for (var scan : List.of(flink, stream)) {
                Assertions.assertDoesNotThrow(scan::init);
                scan.finalizeForNereids();
                Assertions.assertEquals(2, scan.getScanRangeLocations(0).size());
                Deencapsulation.invoke(scan, "toThrift", new TPlanNode());
            }

            // Only the disk report changes. A different live path on this backend cannot serve path 309.
            Backend be = Env.getCurrentSystemInfo().getBackend(9L);
            var original = be.getDisks();
            DiskInfo offline = Mockito.mock(DiskInfo.class);
            Mockito.when(offline.getPathHash()).thenReturn(309L);
            Mockito.when(offline.isAlive()).thenReturn(false);
            DiskInfo other = new DiskInfo("/other");
            other.setPathHash(310);
            be.setDisks(ImmutableMap.of("/test", offline, other.getRootPath(), other));
            Replica live = current.getReplicaByBackendId(9);
            Assertions.assertSame(live, registry.getReplica(current.getId(), 9));
            Assertions.assertEquals(309L, live.getPathHash());
            Assertions.assertTrue(be.isQueryAvailable());
            Assertions.assertTrue(other.isAlive());
            Assertions.assertAll(() -> assertStaleDispatch(flink), () -> assertStaleDispatch(stream));

            be.setDisks(ImmutableMap.of(other.getRootPath(), other));
            Assertions.assertAll(() -> assertStaleDispatch(flink), () -> assertStaleDispatch(stream));
            be.setDisks(ImmutableMap.copyOf(original));
            for (var scan : List.of(flink, stream)) {
                Assertions.assertEquals(2, scan.getScanRangeLocations(0).size());
                Deencapsulation.invoke(scan, "toThrift", new TPlanNode());
            }
        });
    }

    @Test
    void reopenedFlinkAndStreamRejectReplicaPathChangeAfterPlanning() throws Exception {
        var args = resumeRead(103L, REOPEN).getScanParams();
        withReopenedScan((table, registry, previous, current, node) -> {
            var flink = newReopenedScan(table, args);
            var stream = newReopenedStreamScan(table);
            long id = current.getId();
            Replica live = current.getReplicaByBackendId(9);
            Assertions.assertEquals(309L, live.getPathHash());
            for (var scan : List.of(flink, stream)) {
                Assertions.assertDoesNotThrow(scan::init);
                scan.finalizeForNereids();
                var range = scan.getScanRangeLocations(0).get(1).getScanRange().getPaloScanRange();
                Assertions.assertEquals(id, range.getTabletId());
                Assertions.assertEquals(REOPEN, range.getStartTso());
            }

            // Re-register the same replica under a different partition, then restore the original mapping.
            TabletMeta meta = registry.getTabletMeta(id);
            registry.deleteTablet(id);
            registry.addTablet(id, new TabletMeta(meta.getDbId(), meta.getTableId(), 5, meta.getIndexId(),
                    meta.getOldSchemaHash(), meta.getStorageMedium(), true));
            registry.addReplica(id, live);
            assertStaleDispatch(flink);
            assertStaleDispatch(stream);
            table.writeLock();
            try {
                Assertions.assertTrue(current.deleteReplicaByBackendId(9));
                registry.deleteTablet(id);
                registry.addTablet(id, meta);
                current.addReplica(live);
            } finally {
                table.writeUnlock();
            }
            for (var scan : List.of(flink, stream)) {
                Assertions.assertEquals(2, scan.getScanRangeLocations(0).size());
                Deencapsulation.invoke(scan, "toThrift", new TPlanNode());
            }

            // A later backend report changes only the disk on that same object.
            Deencapsulation.invoke(registry, "updateReplicaBasicInfo", live, new TTabletInfo().setPathHash(310));
            Assertions.assertEquals(310L, live.getPathHash());
            Assertions.assertSame(live, current.getReplicaByBackendId(9));
            Assertions.assertSame(live, registry.getReplica(id, 9));
            Assertions.assertAll(() -> assertStaleDispatch(flink), () -> assertStaleDispatch(stream));
        });
    }

    @Test
    void reopenedCheckpointRejectsRetiredReplicaSchemaAfterPlanning() throws Exception {
        var args = resumeRead(103L, REOPEN).getScanParams();
        withReopenedScan((table, registry, previous, current, node) -> {
            Replica live = current.getReplicaByBackendId(9);
            int expected = registry.getTabletMeta(current.getId()).getOldSchemaHash();
            int retired = registry.getTabletMeta(previous.getId()).getOldSchemaHash();
            Assertions.assertNotEquals(expected, retired);

            // A restored replica can lack a schema hash until its first backend report.
            live.setSchemaHash(-1);
            var resumed = newReopenedScan(table, args);
            Assertions.assertDoesNotThrow(resumed::init);
            resumed.finalizeForNereids();
            var range = resumed.getScanRangeLocations(0).get(1).getScanRange().getPaloScanRange();
            Assertions.assertEquals(current.getId(), range.getTabletId());
            Assertions.assertEquals(REOPEN, range.getStartTso());

            // A late report updates the existing replica without changing its read version.
            live.setSchemaHash(retired);
            Assertions.assertSame(live, registry.getReplica(current.getId(), 9));
            Assertions.assertEquals(range.getVersion(), Long.toString(live.getVersion()));
            assertStaleDispatch(resumed);
            live.setSchemaHash(expected);
            Assertions.assertEquals(2, resumed.getScanRangeLocations(0).size());
        });
    }

    @Test
    void reopenedRangeRejectsRetiredSchemaInTabletRegistration() throws Exception {
        withReopenedScan((table, registry, previous, current, node) -> {
            long id = current.getId();
            Replica live = current.getReplicaByBackendId(9);
            TabletMeta meta = registry.getTabletMeta(id);
            int retired = registry.getTabletMeta(previous.getId()).getOldSchemaHash();
            Assertions.assertNotEquals(meta.getOldSchemaHash(), retired);
            Assertions.assertEquals(meta.getOldSchemaHash(), live.getSchemaHash());
            registry.deleteTablet(id);
            registry.addTablet(id, new TabletMeta(meta.getDbId(), meta.getTableId(), meta.getPartitionId(),
                    meta.getIndexId(), retired, meta.getStorageMedium(), true));
            registry.addReplica(id, live);
            Assertions.assertSame(live, registry.getReplica(id, 9));
            assertStaleDispatch(node);

            // Agreement between the report and registration cannot rewrite the planned schema.
            live.setSchemaHash(retired);
            assertStaleDispatch(node);
        });
    }

    @Test
    void retiredReplicaCannotServeAnAlreadyPlannedRangeAfterReopen() throws Exception {
        withReopenedScan((table, registry, previous, current, node) -> {
            Replica retired = previous.getReplicaByBackendId(9);
            Replica live = current.getReplicaByBackendId(9);
            // Simulate a late, misdirected report after the two physical ranges were selected.
            registry.addReplica(current.getId(), retired);
            Assertions.assertSame(retired, registry.getReplica(current.getId(), 9));
            assertStaleDispatch(node);
            registry.addReplica(current.getId(), live);
            Assertions.assertEquals(2, node.getScanRangeLocations(0).size());

            // Even the right replica must not be dispatched under the retired index.
            registry.deleteTablet(current.getId());
            assertStale(() -> node.getScanRangeLocations(0));
            registry.addTablet(current.getId(), registry.getTabletMeta(previous.getId()));
            registry.addReplica(current.getId(), live);
            Assertions.assertSame(live, registry.getReplica(current.getId(), 9));
            assertStale(() -> node.getScanRangeLocations(0));
        });
    }

    @Test
    void reopenedCheckpointRejectsMissingReverseLink() throws Exception {
        checkReopenedPair(false, false);
    }

    @Test
    void reopenedCheckpointRejectsMissingLinkToRetiredBucket() throws Exception {
        checkReopenedPair(true, false);
    }

    @Test
    void reopenedCheckpointRejectsACompanionWithBothRoles() throws Exception {
        checkReopenedPair(false, true);
    }

    private void checkReopenedPair(boolean retired, boolean bothRoles) throws Exception {
        var args = resumeRead(103L, REOPEN).getScanParams();
        withReopenedScan((table, registry, previous, current, node) -> {
            var resumed = newReopenedScan(table, args);
            Assertions.assertDoesNotThrow(resumed::init);
            resumed.finalizeForNereids();
            Assertions.assertEquals(2, resumed.getScanRangeLocations(0).size());
            var base = table.getPartition(4).getBaseIndex().getTablet(current.getChangelogBaseTabletId());
            Assertions.assertEquals(current.getId(), base.getChangelogTabletId());
            table.writeLock();
            try {
                if (retired) {
                    base.setChangelogTabletId(previous.getId());
                }
                if (bothRoles) {
                    current.setChangelogTabletId(previous.getId());
                } else {
                    Deencapsulation.setField(current, "changelogBaseTabletId", null);
                }
            } finally {
                table.writeUnlock();
            }
            Assertions.assertSame(current.getReplicaByBackendId(9), registry.getReplica(current.getId(), 9));
            assertStaleDispatch(resumed);
            assertStaleDispatch(node);
        });
    }

    @Test
    void reopenedRangeCannotFollowARetiredBaseLinkAfterPlanning() throws Exception {
        withReopenedScan((table, registry, previous, current, node) -> {
            var base = table.getPartition(4).getBaseIndex().getTablet(current.getChangelogBaseTabletId());
            Assertions.assertEquals(current.getId(), base.getChangelogTabletId());
            table.writeLock();
            try {
                base.setChangelogTabletId(previous.getId());
            } finally {
                table.writeUnlock();
            }
            Assertions.assertSame(current.getReplicaByBackendId(9), registry.getReplica(current.getId(), 9));
            assertStaleDispatch(node);
        });
    }

    @Test
    void reopenedRangeCannotUseDetachedBucketWithLiveRegistration() throws Exception {
        withReopenedScan((table, registry, previous, current, node) -> {
            // Restore replaces only the last bucket. Even the tablet ID and both links match.
            Partition partition = table.getPartition(4);
            MaterializedIndex replacement = new MaterializedIndex(21, MaterializedIndex.IndexState.NORMAL);
            replacement.setIsChangelog(true);
            String image = GsonUtils.GSON.toJson(partition.getIndex(21));
            Tablet restored = GsonUtils.GSON.fromJson(image, MaterializedIndex.class).getTablet(current.getId());
            Assertions.assertNotSame(current, restored);
            Assertions.assertEquals(current.getChangelogBaseTabletId(), restored.getChangelogBaseTabletId());
            replacement.appendTablets(List.of(partition.getIndex(21).getTablets().get(0), restored));
            table.writeLock();
            try {
                partition.createRollupIndex(replacement);
            } finally {
                table.writeUnlock();
            }
            Assertions.assertSame(restored, partition.getIndex(21).getTablet(current.getId()));
            Assertions.assertSame(current.getReplicaByBackendId(9), registry.getReplica(current.getId(), 9));
            assertStaleDispatch(node);
        });
    }

    @Test
    void reopenedFlinkYieldsToWaitingWriterBeforeDispatch() throws Exception {
        checkQueuedWriter(false);
    }

    @Test
    void reopenedTableStreamYieldsBeforeSerialization() throws Exception {
        checkQueuedWriter(true);
    }

    private static void checkQueuedWriter(boolean stream) throws Exception {
        withReopenedScan(Mockito.spy(recorded()), (table, registry, previous, current, flink) -> {
            OlapScanNode node = stream ? newReopenedStreamScan(table) : flink;
            if (stream) {
                Assertions.assertDoesNotThrow(node::init);
                node.finalizeForNereids();
            }
            var queued = new AtomicBoolean();
            var finished = new CompletableFuture<Void>();
            Mockito.doAnswer(call -> {
                Object partition = call.callRealMethod();
                if (queued.compareAndSet(false, true)) {
                    CompletableFuture.runAsync(() -> {
                        table.writeLock();
                        table.writeUnlock();
                    }).whenComplete((unused, failure) -> {
                        if (failure == null) {
                            finished.complete(null);
                        } else {
                            finished.completeExceptionally(failure);
                        }
                    });
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (!table.hasChangelogLockWaiters() && System.nanoTime() < deadline) {
                        Thread.yield();
                    }
                    Assertions.assertTrue(table.hasChangelogLockWaiters());
                }
                return partition;
            }).when(table).getPartition(4L);
            try {
                var failure = Assertions.assertThrows(AnalysisException.class, () -> {
                    if (stream) {
                        Deencapsulation.invoke(node, "toThrift", new TPlanNode());
                    } else {
                        node.getScanRangeLocations(0);
                    }
                }, "scan kept the table lock across remaining buckets");
                Assertions.assertTrue(failure.getMessage().contains("Retry the query"));
            } finally {
                Assertions.assertTrue(queued.get());
                finished.orTimeout(5, TimeUnit.SECONDS).join();
            }
            Assertions.assertEquals(2, node.getScanRangeLocations(0).size());
            Deencapsulation.invoke(node, "toThrift", new TPlanNode());
        });
    }

    private static void assertStaleDispatch(OlapScanNode node) {
        Assertions.assertAll(
                () -> assertStale(() -> node.getScanRangeLocations(0)),
                () -> assertStale(() -> Deencapsulation.invoke(node, "toThrift", new TPlanNode())));
    }

    @FunctionalInterface
    private interface ReopenedScanCheck {
        void verify(OlapTable table, LocalTabletInvertedIndex registry, Tablet previous, Tablet current,
                OlapScanNode node);
    }

    private static OlapScanNode newReopenedScan(OlapTable table, TableScanParams args) {
        return newChangelogScan(bind(table, args, FOLLOWING), args);
    }

    private static OlapScanNode newChangelogScan(OlapChangelogTableWrapper wrapper, TableScanParams args) {
        var tuple = new TupleDescriptor(new TupleId(1));
        tuple.setTable(wrapper);
        var node = new OlapScanNode(new PlanNodeId(1), tuple, "reopened", ScanContext.EMPTY);
        node.setSelectedPartitionIds(List.of(4L));
        node.setSelectedIndexInfo(21, false, "DETAIL");
        node.setScanParams(args);
        return node;
    }

    private static void withReopenedScan(ReopenedScanCheck check) throws Exception {
        withReopenedScan(recorded(), check);
    }

    private static void withReopenedScan(OlapTable table, ReopenedScanCheck check) throws Exception {
        table.setQualifiedDbName("db");
        var registry = new LocalTabletInvertedIndex();
        var previous = table.getPartition(4).getIndex(20).getTablets().get(1);
        Replica retired = previous.getReplicaByBackendId(9);
        register(table, registry);
        Assertions.assertTrue(disable(table));
        for (var base : table.getPartition(4).getBaseIndex().getTablets()) {
            base.getReplicaByBackendId(9).setPathHash(309);
            base.getReplicaByBackendId(9).setSchemaHash(42);
        }
        activate(table, Map.of(4L, 40L), Map.of(204L, 40L, 205L, 40L));
        register(table, registry);
        var current = table.getPartition(4).getIndex(21).getTablets().get(1);
        Replica live = current.getReplicaByBackendId(9);
        Assertions.assertNotEquals(retired.getId(), live.getId());
        var args = new TableScanParams("incr", exact(103, REOPEN, FOLLOWING), List.of());
        var node = newReopenedScan(table, args);

        Database db = Mockito.mock(Database.class);
        Mockito.when(db.getId()).thenReturn(1L);
        Mockito.when(db.getTableNullable(2L)).thenReturn(table);
        Mockito.when(db.getTableNullable("t")).thenReturn(table);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(catalog.getDbNullable("db")).thenReturn(db);
        Backend be = new Backend(9, "127.0.0.1", 9050);
        be.setAlive(true);
        be.setBePort(9060);
        DiskInfo disk = new DiskInfo("/test");
        disk.setPathHash(309);
        be.setDisks(ImmutableMap.of(disk.getRootPath(), disk));
        SystemInfoService info = Mockito.mock(SystemInfoService.class);
        Mockito.when(info.getAllBackendsByAllCluster()).thenReturn(ImmutableMap.of(9L, be));
        Mockito.when(info.getBackend(9L)).thenReturn(be);
        ConnectContext session = Mockito.mock(ConnectContext.class);
        // Rebinding inside the connected session allocates real expression IDs.
        Mockito.when(session.getStatementContext()).thenReturn(new StatementContext(0));
        Mockito.when(session.getState()).thenReturn(new QueryState());
        Mockito.when(session.getSessionVariable()).thenReturn(new SessionVariable());
        try (var env = Mockito.mockStatic(Env.class); var context = Mockito.mockStatic(ConnectContext.class)) {
            env.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            env.when(Env::getCurrentSystemInfo).thenReturn(info);
            env.when(Env::getCurrentInvertedIndex).thenReturn(registry);
            context.when(ConnectContext::get).thenReturn(session);
            node.init();
            node.finalizeForNereids();
            TPlanNode plan = new TPlanNode();
            Deencapsulation.invoke(node, "toThrift", plan);
            Assertions.assertTrue(plan.getOlapScanNode().isReadChangelog());
            var ranges = node.getScanRangeLocations(0);
            Assertions.assertEquals(2, ranges.size());
            var range = ranges.get(1).getScanRange().getPaloScanRange();
            Assertions.assertEquals(current.getId(), range.getTabletId());
            Assertions.assertEquals(REOPEN, range.getStartTso());
            Assertions.assertEquals(FOLLOWING, range.getEndTso());
            Assertions.assertSame(retired, registry.getReplica(previous.getId(), 9));

            check.verify(table, registry, previous, current, node);
        }
    }

    private static void assertStale(org.junit.jupiter.api.function.Executable read) {
        var error = Assertions.assertThrows(AnalysisException.class, read);
        Assertions.assertTrue(error.getMessage().contains("Stale changelog scan"));
        Assertions.assertTrue(error.getMessage().contains("period_id=103"));
    }

    private static void register(OlapTable table, LocalTabletInvertedIndex registry) throws Exception {
        table.writeLock();
        try {
            registry.registerReplayedChangelog(1, table);
        } finally {
            table.writeUnlock();
        }
    }

    @Test
    void mismatchedLastBucketCannotDetachTheFirstBucket() throws Exception {
        OlapTable table = recorded();
        var bases = table.getPartition(4).getBaseIndex().getTablets();
        long first = bases.get(0).getChangelogTabletId();
        bases.get(1).setChangelogTabletId(9999);
        Assertions.assertFalse(disable(table));
        Assertions.assertEquals(first, bases.get(0).getChangelogTabletId());
        Assertions.assertEquals(9999, bases.get(1).getChangelogTabletId());
        Assertions.assertNull(table.getRetiredChangelogPeriod(101));
        Assertions.assertNotNull(table.getPartition(4).getIndex(20));
        Assertions.assertTrue(table.hasChangelog());
    }

    @Test
    void reverseLinkToAnotherBaseCannotRetireThePeriod() throws Exception {
        OlapTable table = recorded();
        var bases = table.getPartition(4).getBaseIndex().getTablets();
        var companions = table.getPartition(4).getIndex(20).getTablets();
        companions.get(1).setChangelogBaseTabletId(bases.get(0).getId());
        Assertions.assertFalse(disable(table));
        Assertions.assertEquals(101, table.getChangelogPeriodId());
        Assertions.assertNull(table.getRetiredChangelogPeriod(101));
        for (int i = 0; i < bases.size(); i++) {
            Assertions.assertEquals(companions.get(i).getId(), bases.get(i).getChangelogTabletId());
        }
    }

    @Test
    void restoredPeriodWithoutRetentionCannotServeStreamOrUnboundedHistory() throws Exception {
        OlapTable table = closed();
        reopen(table);
        var detail = Map.of("incrementType", "DETAIL");
        Assertions.assertEquals(Pair.of(REOPEN, null), scan(table, detail, FOLLOWING));
        Assertions.assertTrue(OlapChangelogTableWrapper.forStream(table, Map.of()).isStreamScan());
        for (long ttl : List.of(0L, -1L)) {
            var broken = new ChangelogConfig(table.getChangelogConfig());
            broken.setTtlSeconds(ttl);
            table.writeLock();
            try {
                table.setChangelogConfig(broken);
            } finally {
                table.writeUnlock();
            }
            var restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table), OlapTable.class);
            Assertions.assertAll(
                    () -> rejected(restored, detail, FOLLOWING, "Cannot verify changelog retention"),
                    () -> Assertions.assertThrows(AnalysisException.class,
                            () -> OlapChangelogTableWrapper.forStream(restored, Map.of())),
                    () -> Assertions.assertThrows(AnalysisException.class,
                            () -> new OlapChangelogTableWrapper(restored)));
        }
    }

    @Test
    void missingExpirationAfterProvenExtensionCannotReviveCheckpoint() throws Exception {
        OlapTable table = closed();
        reopen(table);
        long now = TSOTimestamp.composePhysicalTimestamp(TSOTimestamp.extractPhysicalTime(FOLLOWING) + 10_000);
        long end = TSOTimestamp.nextTso(FOLLOWING);
        var range = exact(103, FOLLOWING, end);
        var cursor = Map.of("incrementType", "DETAIL", "periodId", "103", "startTso", Long.toString(FOLLOWING));
        String key = TableProperty.CHANGELOG_EXPIRED_THROUGH;
        Assertions.assertFalse(table.getTableProperty().getProperties().containsKey(key));
        Assertions.assertEquals(Pair.of(FOLLOWING, end), scan(table, range, now - 1));

        Env env = Mockito.mock(Env.class);
        Database db = Mockito.mock(Database.class);
        TSOService clock = Mockito.mock(TSOService.class);
        Mockito.when(env.getTSOService()).thenReturn(clock);
        Mockito.when(clock.getTSO()).thenReturn(now);
        EditLog log = Mockito.mock(EditLog.class);
        Mockito.doCallRealMethod().when(env).setEditLog(log);
        env.setEditLog(log);
        Mockito.doCallRealMethod().when(env).updateChangelogConfig(
                Mockito.same(db), Mockito.same(table), Mockito.any(ChangelogConfig.class));

        // The staging record advances the generation without lengthening retention.
        ChangelogConfig staged = new ChangelogConfig(table.getChangelogConfig());
        staged.setConfigVersion(staged.getConfigVersion() + 1);
        table.writeLock();
        try {
            env.updateChangelogConfig(db, table, staged);
        } finally {
            table.writeUnlock();
        }
        OlapTable pending = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table), OlapTable.class);
        Assertions.assertFalse(pending.getTableProperty().getProperties().containsKey(key));
        Assertions.assertEquals(Pair.of(FOLLOWING, end), scan(pending, range, now - 1));
        rejected(pending, cursor, now, ChangelogUtils.CHANGELOG_OFFSET_EXPIRED);

        ChangelogConfig extended = new ChangelogConfig(staged);
        extended.setTtlSeconds(ChangelogConfig.TTL_SECONDS);
        table.writeLock();
        try {
            env.updateChangelogConfig(db, table, extended);
        } finally {
            table.writeUnlock();
        }
        var image = GsonUtils.GSON.toJsonTree(table).getAsJsonObject();
        OlapTable intact = GsonUtils.GSON.fromJson(image.deepCopy(), OlapTable.class);
        rejected(intact, cursor, now, ChangelogUtils.CHANGELOG_OFFSET_EXPIRED);
        long cutoff = TSOTimestamp.calculateCutoff(now, 10);
        long first = TSOTimestamp.nextTso(cutoff);
        Assertions.assertEquals(Pair.of(first, first + 1), scan(intact, exact(103, first, first + 1), now));

        // Remove only the cutoff. The immutable activation and current generation survive reload.
        var properties = image.getAsJsonObject("tp").getAsJsonObject("properties");
        Assertions.assertEquals(Long.toString(cutoff), properties.remove(key).getAsString());
        OlapTable damaged = GsonUtils.GSON.fromJson(image, OlapTable.class);
        Assertions.assertEquals(extended, damaged.getChangelogConfig());
        rejected(damaged, cursor, now, "missing expiration boundary");
        rejected(damaged, range, now, "missing expiration boundary");
        rejected(damaged, exact(101, FOLLOWING, end), now, "period mismatch");
    }

    @Test
    void missingTtlAfterReopenCannotReviveExpiredCheckpoint() throws Exception {
        OlapTable table = closed();
        reopen(table);
        long now = TSOTimestamp.composePhysicalTimestamp(TSOTimestamp.extractPhysicalTime(FOLLOWING) + 10_000);
        var cursor = Map.of("incrementType", "DETAIL", "periodId", "103", "startTso", Long.toString(FOLLOWING));
        long end = TSOTimestamp.nextTso(FOLLOWING);
        var single = exact(103, FOLLOWING, end);
        rejected(table, cursor, now, ChangelogUtils.CHANGELOG_OFFSET_EXPIRED);
        rejected(table, single, now, ChangelogUtils.CHANGELOG_OFFSET_EXPIRED);

        // Remove only the persisted duration. The table, period and checkpoint stay unchanged.
        var image = GsonUtils.GSON.toJsonTree(table).getAsJsonObject();
        var properties = image.getAsJsonObject("tp").getAsJsonObject("properties");
        String key = PropertyAnalyzer.PROPERTIES_CHANGELOG_TTL_SECONDS;
        Assertions.assertEquals("10", properties.remove(key).getAsString());
        OlapTable restored = GsonUtils.GSON.fromJson(image.deepCopy(), OlapTable.class);
        Assertions.assertEquals(ChangelogConfig.TTL_SECONDS, restored.getChangelogConfig().getTtlSeconds());
        rejected(restored, cursor, now, "Cannot verify changelog retention");
        rejected(restored, single, now, "Cannot verify changelog retention");
        rejected(restored, exact(101, FOLLOWING, end), now, "period mismatch");

        // An explicitly recorded one-day policy is valid at exactly the same reference TSO.
        properties.addProperty(key, Long.toString(ChangelogConfig.TTL_SECONDS));
        OlapTable explicit = GsonUtils.GSON.fromJson(image, OlapTable.class);
        Assertions.assertEquals(Pair.of(FOLLOWING, null), scan(explicit, cursor, now));
    }

    @Test
    void exactResumeCannotTreatInvalidRestoredTtlAsUnlimitedHistory() throws Exception {
        OlapTable table = closed();
        reopen(table);
        long now = TSOTimestamp.composePhysicalTimestamp(TSOTimestamp.extractPhysicalTime(REOPEN) + 10_000);
        long firstRetained = TSOTimestamp.nextTso(TSOTimestamp.calculateCutoff(now, 10));
        var cursor = Map.of("incrementType", "DETAIL", "periodId", "103", "startTso", Long.toString(REOPEN));
        rejected(table, cursor, now, ChangelogUtils.CHANGELOG_OFFSET_EXPIRED);
        Assertions.assertEquals(Pair.of(firstRetained, FOLLOWING),
                scan(table, exact(103, firstRetained, FOLLOWING), now));

        // Inject inconsistent image metadata, without changing the period or the checkpoint.
        for (long ttl : List.of(0L, -1L)) {
            ChangelogConfig invalid = new ChangelogConfig(table.getChangelogConfig());
            invalid.setTtlSeconds(ttl);
            table.writeLock();
            try {
                table.setChangelogConfig(invalid);
            } finally {
                table.writeUnlock();
            }
            OlapTable restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table), OlapTable.class);
            Assertions.assertTrue(restored.hasChangelog());
            Assertions.assertEquals(ttl, restored.getChangelogConfig().getTtlSeconds());
            rejected(restored, cursor, now, "Cannot verify exact INCR retention");
            rejected(restored, exact(103, firstRetained, FOLLOWING), now, "Cannot verify exact INCR retention");
            rejected(restored, exact(101, REOPEN, FOLLOWING), now, "period mismatch");
            rejected(restored, exact(103, GAP, FOLLOWING), now, "outside the current recording period");
        }
    }

    @Test
    void restoredStartCannotMoveOneTickBeforeActivation() throws Exception {
        OlapTable table = closed();
        reopen(table);
        var image = GsonUtils.GSON.toJsonTree(table).getAsJsonObject();
        var cursor = Map.of("incrementType", "DETAIL", "periodId", "103", "startTso", Long.toString(GAP));
        OlapTable intact = GsonUtils.GSON.fromJson(image.deepCopy(), OlapTable.class);
        rejected(intact, cursor, FOLLOWING, "outside the current recording period");
        Assertions.assertEquals(Pair.of(REOPEN, REOPEN + 1), scan(intact, exact(103, REOPEN, REOPEN + 1), FOLLOWING));

        // The old period ends at GAP - 1. The archive alone cannot exclude GAP.
        image.addProperty("changelogPeriodStartTso", GAP);
        OlapTable restored = GsonUtils.GSON.fromJson(image, OlapTable.class);
        Assertions.assertFalse(restored.conflictsWithRetiredChangelog());
        rejected(restored, cursor, FOLLOWING, "conflicts with installed activation");
        rejected(restored, exact(103, GAP, REOPEN), FOLLOWING, "conflicts with installed activation");
    }

    @Test
    void restoredPeriodCannotReuseOldCheckpointIdWithoutArchive() throws Exception {
        OlapTable table = closed();
        reopen(table);
        var image = GsonUtils.GSON.toJsonTree(table).getAsJsonObject();
        Assertions.assertNotNull(image.remove("retiredChangelogs"));
        var old = Map.of("incrementType", "DETAIL", "periodId", "101", "startTso", Long.toString(TAIL_REQUEST));
        OlapTable intact = GsonUtils.GSON.fromJson(image.deepCopy(), OlapTable.class);
        rejected(intact, old, TAIL_REQUEST, "period mismatch");
        Assertions.assertEquals(Pair.of(REOPEN, FOLLOWING), scan(intact, exact(103, REOPEN, FOLLOWING), FOLLOWING));

        // The saved TSO is in range. Only the installed decision still identifies period 103.
        image.addProperty("changelogPeriodId", 101L);
        OlapTable restored = GsonUtils.GSON.fromJson(image, OlapTable.class);
        rejected(restored, old, TAIL_REQUEST, "conflicts with installed activation");
    }

    private static UnboundRelation resumeRead(Long period, long start) {
        String id = period == null ? "" : "'periodId'='" + period + "', ";
        return parseRelation("SELECT k,v FROM t@incr('incrementType'='DETAIL', " + id
                + "'startTso'='" + start + "') ORDER BY k");
    }

    @Test
    void openEndedFlinkQueryCannotResumeAcrossARecordingGap() throws Exception {
        OlapTable table = closed();
        reopen(table);
        OlapTable restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table), OlapTable.class);
        // Flink #1 stored REQUEST without a period. Exercise the open-ended JDBC SQL on the
        // restored table. Period IDs and the gap after the checkpoint are replay fixtures.
        var missing = resumeRead(null, REQUEST);
        AnalysisException incomplete = Assertions.assertThrows(AnalysisException.class,
                () -> bindScan(restored, missing, FOLLOWING));
        Assertions.assertTrue(incomplete.getMessage().contains("Exact INCR requires periodId and startTso"),
                incomplete.getMessage());

        // Even a TSO inside the new period cannot make the retired period current.
        for (long start : List.of(REQUEST, TAIL_REQUEST)) {
            var retired = resumeRead(101L, start);
            AnalysisException mismatch = Assertions.assertThrows(AnalysisException.class,
                    () -> bindScan(restored, retired, Math.max(start, FOLLOWING)));
            Assertions.assertTrue(mismatch.getMessage().contains("Changelog period mismatch. Re-snapshot the table:"
                    + " period_id=103, period_start_tso=" + REOPEN + ", requested_period_id=101, start_tso="
                    + start + ", end_tso=null"), mismatch.getMessage());
        }

        // Relabelling the saved TSO must expose the gap, including the original bounds used by JDBC.
        var cursor = resumeRead(103L, REQUEST);
        AnalysisException gap = Assertions.assertThrows(AnalysisException.class,
                () -> bindScan(restored, cursor, FOLLOWING));
        Assertions.assertTrue(gap.getMessage().contains("Changelog range is outside the current recording period."
                + " Re-snapshot the table before resuming incremental reads: period_id=103, period_start_tso="
                + REOPEN + ", start_tso=" + REQUEST + ", end_tso=null"), gap.getMessage());

        for (long start : List.of(REOPEN, FOLLOWING)) {
            var fresh = resumeRead(103L, start);
            var wrapper = (OlapChangelogTableWrapper) bindScan(restored, fresh, FOLLOWING).getTable();
            Assertions.assertEquals(Pair.of(start, null), wrapper.getPartitionOffset(5));
        }
    }

    @Test
    void restoredResumeCannotMoveBothStartCopiesIntoTheGap() throws Exception {
        OlapTable table = closed();
        reopen(table);
        var image = GsonUtils.GSON.toJsonTree(table).getAsJsonObject();
        var decision = image.getAsJsonObject("installedChangelogActivation");
        var cut = decision.getAsJsonObject("prepared").getAsJsonObject("frozenCut");
        Assertions.assertEquals(REOPEN, cut.get("lowerBound").getAsLong());
        var cursor = resumeRead(103L, GAP);
        OlapTable intact = GsonUtils.GSON.fromJson(image.deepCopy(), OlapTable.class);
        AnalysisException gap = Assertions.assertThrows(AnalysisException.class,
                () -> bindScan(intact, cursor, FOLLOWING));
        Assertions.assertTrue(gap.getMessage().contains("outside the current recording period"), gap.getMessage());
        var fresh = bindScan(intact, resumeRead(103L, REOPEN), FOLLOWING);
        Assertions.assertEquals(Pair.of(REOPEN, null),
                ((OlapChangelogTableWrapper) fresh.getTable()).getPartitionOffset(5));

        // Both copies agree and follow the archived end at GAP - 1. Only the frozen cut
        // proves that the requested logical tick was never recorded.
        image.addProperty("changelogPeriodStartTso", GAP);
        decision.addProperty("startTso", GAP);
        OlapTable restored = GsonUtils.GSON.fromJson(image, OlapTable.class);
        Assertions.assertFalse(restored.conflictsWithRetiredChangelog());
        AnalysisException stale = Assertions.assertThrows(AnalysisException.class,
                () -> bindScan(restored, cursor, FOLLOWING));
        Assertions.assertTrue(stale.getMessage().contains("conflicts with installed activation"), stale.getMessage());
        Assertions.assertTrue(stale.getMessage().contains("Re-snapshot"), stale.getMessage());
        rejected(restored, exact(103, GAP, FOLLOWING), FOLLOWING, "conflicts with installed activation");
    }

    @Test
    void restoredResumeCannotRelabelThePreparedJob() throws Exception {
        OlapTable table = closed();
        reopen(table);
        var image = GsonUtils.GSON.toJsonTree(table).getAsJsonObject();
        Assertions.assertNotNull(image.remove("retiredChangelogs"));
        var decision = image.getAsJsonObject("installedChangelogActivation");
        Assertions.assertEquals(103L, decision.getAsJsonObject("prepared").get("job").getAsLong());
        // TAIL_REQUEST is inside the new time range. The old checkpoint must still fail
        // when both outer period IDs say 101 but the prepared job is 103.
        image.addProperty("changelogPeriodId", 101L);
        decision.addProperty("periodId", 101L);
        OlapTable restored = GsonUtils.GSON.fromJson(image, OlapTable.class);
        var cursor = resumeRead(101L, TAIL_REQUEST);
        AnalysisException stale = Assertions.assertThrows(AnalysisException.class,
                () -> bindScan(restored, cursor, TAIL_REQUEST));
        Assertions.assertTrue(stale.getMessage().contains("conflicts with installed activation"), stale.getMessage());
        Assertions.assertTrue(stale.getMessage().contains("Re-snapshot"), stale.getMessage());
    }

    @Test
    void restoredResumeDistinguishesLegacyAndIncompleteDecisions() throws Exception {
        OlapTable table = closed();
        reopen(table);
        var image = GsonUtils.GSON.toJsonTree(table).getAsJsonObject();
        var legacy = image.deepCopy();
        Assertions.assertNotNull(legacy.remove("installedChangelogActivation"));
        OlapTable compatible = GsonUtils.GSON.fromJson(legacy, OlapTable.class);
        var range = exact(103, REOPEN, FOLLOWING);
        Assertions.assertEquals(Pair.of(REOPEN, FOLLOWING), scan(compatible, range, FOLLOWING));
        rejected(compatible, exact(103, GAP, FOLLOWING), FOLLOWING, "outside the current recording period");

        var decision = image.getAsJsonObject("installedChangelogActivation");
        var prepared = decision.getAsJsonObject("prepared");
        prepared.addProperty("table", table.getId() + 1);
        rejected(GsonUtils.GSON.fromJson(image.deepCopy(), OlapTable.class), range, FOLLOWING,
                "conflicts with installed activation");
        prepared.addProperty("table", table.getId());
        Assertions.assertNotNull(prepared.remove("frozenCut"));
        rejected(GsonUtils.GSON.fromJson(image.deepCopy(), OlapTable.class), range, FOLLOWING,
                "conflicts with installed activation");
        Assertions.assertNotNull(decision.remove("prepared"));
        rejected(GsonUtils.GSON.fromJson(image, OlapTable.class), range, FOLLOWING,
                "conflicts with installed activation");
    }

    @Test
    void restoredCheckpointAfterReopen() throws Exception {
        OlapTable table = closed();
        rejected(table, exact(101, REQUEST, FOLLOWING), FOLLOWING, "requires changelog enabled");
        reopen(table);
        OlapTable restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(table), OlapTable.class);
        Assertions.assertEquals(2, restored.getId());
        Assertions.assertEquals(103, restored.getChangelogPeriodId());
        Assertions.assertEquals(REOPEN, restored.getChangelogPeriodStartTso());
        Assertions.assertEquals(GAP - 1, restored.getRetiredChangelogPeriod(101).getClosedPeriod().getEndTso());

        // Even an otherwise valid range cannot resume a different recording on the same table.
        rejected(restored, exact(101, REOPEN, FOLLOWING), FOLLOWING, "period mismatch");
        rejected(restored, exact(0, REOPEN, FOLLOWING), FOLLOWING, "period mismatch");
        // Use the captured open-ended positions. Only the supplied period IDs are synthetic.
        Map<String, String> cursor = Map.of("incrementType", "DETAIL", "periodId", "103",
                "startTso", Long.toString(REQUEST));
        rejected(restored, cursor, FOLLOWING, "outside the current recording period");
        rejected(restored, Map.of("incrementType", "DETAIL", "periodId", "101",
                "startTso", Long.toString(TAIL_REQUEST)), TAIL_REQUEST, "period mismatch");
        Assertions.assertEquals(Pair.of(FOLLOWING, null), scan(restored, Map.of("incrementType", "DETAIL",
                "periodId", "103", "startTso", Long.toString(FOLLOWING)), FOLLOWING));
        rejected(restored, exact(103, GAP, FOLLOWING), FOLLOWING, "outside the current recording period");
        rejected(restored, exact(103, FOLLOWING, REOPEN), FOLLOWING, "Invalid exact INCR range");
        rejected(restored, exact(103, REOPEN, REOPEN), FOLLOWING, "Invalid exact INCR range");
        Assertions.assertEquals(TSOTimestamp.extractPhysicalTime(GAP), TSOTimestamp.extractPhysicalTime(REOPEN));
        Assertions.assertEquals(Pair.of(REOPEN, REOPEN + 1),
                scan(restored, exact(103, REOPEN, REOPEN + 1), FOLLOWING));

        // At exactly ten seconds the inclusive TTL cutoff covers every counter in the opening millisecond.
        long now = TSOTimestamp.composePhysicalTimestamp(TSOTimestamp.extractPhysicalTime(REOPEN) + 10_000);
        long cutoff = TSOTimestamp.calculateCutoff(now, 10);
        long retained = TSOTimestamp.nextTso(cutoff);
        rejected(restored, cursor, now, "outside the current recording period");
        rejected(restored, exact(103, GAP, FOLLOWING), now, "outside the current recording period");
        rejected(restored, exact(103, cutoff, FOLLOWING), now, ChangelogUtils.CHANGELOG_OFFSET_EXPIRED);
        Assertions.assertEquals(Pair.of(retained, FOLLOWING), scan(restored, exact(103, retained, FOLLOWING), now));
        Assertions.assertEquals(Pair.of(retained, null), scan(restored, Map.of("incrementType", "DETAIL"), now));
    }
}

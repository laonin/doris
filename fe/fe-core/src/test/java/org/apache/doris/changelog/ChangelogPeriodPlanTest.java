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

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MaterializedIndex.IndexExtState;
import org.apache.doris.catalog.OlapChangelogTableWrapper;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.TableProperty;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.catalog.stream.OlapTableStreamWrapper;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.rules.rewrite.NormalizeOlapTableStreamScan;
import org.apache.doris.nereids.trees.expressions.GreaterThanEqual;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.tso.TSOTimestamp;
import org.apache.doris.utframe.TestWithFeService;

import com.google.gson.JsonObject;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Field;
import java.util.List;

/** Exercise the SQL binder with the metadata of a reopened table. No live DDL switch is implied. */
public class ChangelogPeriodPlanTest extends TestWithFeService {
    private static final long MILLIS = 1700000000000L;
    private static final long START = TSOTimestamp.composeRealTso(MILLIS, 1);
    private boolean originalChangelog;
    private boolean originalTableStream;

    @Override
    protected void runBeforeAll() throws Exception {
        originalChangelog = Config.enable_feature_changelog;
        originalTableStream = Config.enable_table_stream;
        Config.enable_feature_changelog = true;
        Config.enable_table_stream = true;
        createDatabase("period_test");
        createTable("create table period_test.source_rows (k int, v int) duplicate key(k) "
                + "distributed by hash(k) buckets 1 properties('replication_num'='1', 'changelog.enable'='true')");
        createTable("create table period_test.dup_rows (k int, v int) duplicate key(k) "
                + "distributed by hash(k) buckets 1 properties('replication_num'='1', 'changelog.enable'='true')");
        createTable("create table period_test.mow_rows (k int, v int) unique key(k) "
                + "distributed by hash(k) buckets 1 properties('replication_num'='1', 'changelog.enable'='true', "
                + "'enable_unique_key_merge_on_write'='true', 'changelog.need_historical_value'='true')");
        OlapTable dup = table("dup_rows");
        dup.getPartitions().forEach(p -> p.setVisibleVersionAndTime(2, MILLIS, START - 1));
        createTable("create stream period_test.old_stream on table period_test.dup_rows "
                + "properties('show_initial_rows'='false')");
        reopen(dup, START);
        reopen(table("mow_rows"), START);
        createTable("create stream period_test.first_stream on table period_test.dup_rows "
                + "properties('show_initial_rows'='false')");
        dup.getPartitions().forEach(p -> p.setVisibleVersionAndTime(3, MILLIS, START));
        createTable("create stream period_test.new_stream on table period_test.dup_rows "
                + "properties('show_initial_rows'='false')");
        dup.getPartitions().forEach(p -> p.setVisibleVersionAndTime(4, MILLIS, START + 1));
    }

    @Override
    protected void runAfterAll() {
        Config.enable_feature_changelog = originalChangelog;
        Config.enable_table_stream = originalTableStream;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void cachedEmptyResultCannotBypassReopen(boolean incremental) throws Exception {
        String name = incremental ? "incr_cache" : "snapshot_cache";
        createTable("create table period_test." + name + " (k int) duplicate key(k) "
                + "distributed by hash(k) buckets 1 properties('replication_num'='1', 'changelog.enable'='true')");
        OlapTable base = table(name);
        if (incremental) {
            // Legacy metadata can have no cutoff, so TTL clock registration does not guard this scan.
            base.getChangelogConfig().setTtlSeconds(0);
        }
        long id = base.getId();
        long version = base.getVisibleVersion();
        int schema = base.getBaseSchemaVersion();
        String from = "select k from period_test." + name;
        // Fold to an FE result only after binding. No rows or BE cache entries are needed.
        String control = from + " where 1 = 0";
        String sql = from + (incremental ? "@incr('incrementType'='DETAIL', 'startTimestamp'='0')"
                : " for version as of " + (START - 1)) + " where 1 = 0";
        boolean enabled = connectContext.getSessionVariable().isEnableSqlCache();
        StatementContext previous = connectContext.getStatementContext();
        try {
            connectContext.getSessionVariable().setEnableSqlCache(true);
            Assertions.assertTrue(executeNereidsSql(control).isHandleQueryInFe(), control);
            Assertions.assertTrue(cacheHit(control), control);
            Assertions.assertTrue(executeNereidsSql(sql).isHandleQueryInFe(), sql);
            reopen(base, START);
            Assertions.assertEquals(id, table(name).getId());
            Assertions.assertEquals(version, base.getVisibleVersion());
            Assertions.assertEquals(schema, base.getBaseSchemaVersion());
            Assertions.assertFalse(cacheHit(sql), sql);
            Exception failure = Assertions.assertThrows(Exception.class,
                    () -> executeNereidsSql(sql));
            Assertions.assertTrue(failure.getMessage().contains("Re-snapshot"), failure.getMessage());
            Assertions.assertTrue(failure.getMessage().contains("period_start_tso=" + START), failure.getMessage());
        } finally {
            connectContext.setStatementContext(previous);
            connectContext.getSessionVariable().setEnableSqlCache(enabled);
        }
    }

    private boolean cacheHit(String sql) {
        StatementContext previous = connectContext.getStatementContext();
        try (StatementContext lookup = new StatementContext(connectContext, new OriginStatement(sql, 0))) {
            connectContext.setStatementContext(lookup);
            return Env.getCurrentEnv().getSqlCacheManager().tryParseSql(connectContext, sql).isPresent();
        } finally {
            connectContext.setStatementContext(previous);
        }
    }

    @Test
    void materializedRangesCannotSurviveReopenOrSwap() throws Exception {
        String definition = " (k int) duplicate key(k) distributed by hash(k) buckets 1 "
                + "properties('replication_num'='1', 'changelog.enable'='true')";
        createTable("create table period_test.planned" + definition);
        createTable("create table period_test.replacement" + definition);
        OlapTable original = table("planned");
        OlapTable replacement = table("replacement");
        String sql = "explain select k from period_test.planned@incr('incrementType'='DETAIL')";
        // Keep physical ranges without changing the process-wide empty partition setting.
        for (OlapTable source : List.of(original, replacement)) {
            for (var partition : source.getPartitions()) {
                partition.setVisibleVersionAndTime(2, MILLIS, START + 2);
                partition.setNextVersion(3);
                for (var index : partition.getMaterializedIndices(IndexExtState.VISIBLE, true)) {
                    for (var tablet : index.getTablets()) {
                        tablet.getReplicas().forEach(replica -> replica.updateVersion(2));
                    }
                }
            }
        }
        OlapScanNode old = plannedScan(sql);
        String asOf = "explain select k from period_test.planned for version as of " + (START + 2);
        OlapScanNode oldSnapshot = (OlapScanNode) getSQLPlanner(asOf).getScanNodes().get(0);
        Assertions.assertSame(original, oldSnapshot.getOlapTable());
        Assertions.assertNotNull(oldSnapshot.treeToThrift());
        reopen(original, START);
        Assertions.assertSame(original, table("planned"));
        assertStaleScan(old);
        assertStaleScan(oldSnapshot);
        OlapScanNode current = plannedScan(sql);
        // Change only the lower bound. The table, index and numeric period still match.
        reopen(original, START + 1);
        assertStaleScan(current);
        OlapScanNode beforeSwap = plannedScan(sql);
        // Same start and a valid TSO on both tables. Only the old period distinguishes this cursor.
        String resume = "select k from period_test.planned@incr('incrementType'='DETAIL', 'periodId'='101', "
                + "'startTso'='" + (START + 2) + "')";
        Assertions.assertDoesNotThrow(() -> plan(resume));
        reopen(replacement, 102, START + 1);
        executeNereidsSql("alter table period_test.planned replace with table replacement "
                + "properties('swap'='true')");
        Assertions.assertSame(original, table("replacement"));
        Assertions.assertSame(replacement, table("planned"));
        Assertions.assertTrue(original.hasChangelog());
        assertStaleScan(beforeSwap);
        AnalysisException mismatch = Assertions.assertThrows(AnalysisException.class, () -> plan(resume));
        Assertions.assertTrue(mismatch.getMessage().contains("requested_period_id=101"), mismatch.getMessage());
        Assertions.assertDoesNotThrow(() -> plan(resume.replace("'101'", "'102'")));
        plannedScan(sql);
    }

    private OlapScanNode plannedScan(String sql) throws Exception {
        OlapScanNode scan = (OlapScanNode) getSQLPlanner(sql).getScanNodes().get(0);
        Assertions.assertInstanceOf(OlapChangelogTableWrapper.class, scan.getOlapTable());
        Assertions.assertFalse(scan.getScanRangeLocations(0).isEmpty());
        Assertions.assertNotNull(scan.treeToThrift());
        return scan;
    }

    private void assertStaleScan(OlapScanNode scan) {
        AnalysisException failure = Assertions.assertThrows(AnalysisException.class,
                () -> scan.getScanRangeLocations(0));
        Assertions.assertTrue(failure.getMessage().contains("Re-snapshot"), failure.getMessage());
        Assertions.assertThrows(AnalysisException.class, scan::treeToThrift);
    }

    @Test
    void oldOffsetCannotBeSilentlyClampedAfterReopen() throws Exception {
        OlapTable table = table("source_rows");
        Assertions.assertFalse(table.getPartitions().isEmpty());
        table.getPartitions().forEach(p -> Assertions.assertTrue(p.hasEmptyChangelogPeriod(0)));
        String query = "select k from period_test.source_rows@incr('incrementType'='DETAIL'";
        String previous = query + ", 'startTimestamp'='0')";
        Assertions.assertNotNull(getSQLPlanner(previous));
        reopen(table, TSOTimestamp.composeRealTso(System.currentTimeMillis() - 10000, 1));
        Exception failure = Assertions.assertThrows(Exception.class, () -> getSQLPlanner(previous));
        Assertions.assertTrue(failure.getMessage().contains("Re-snapshot"), failure.getMessage());
        Assertions.assertNotNull(getSQLPlanner(query + ")"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"dup_rows", "mow_rows"})
    void explicitIncrementalResumeCannotRoundAcrossRecordingBoundary(String name) {
        String prefix = "select k, v from period_test." + name + "@incr('incrementType'='DETAIL'";
        String old = TimeUtils.longToTimeString(MILLIS - 1000);
        String rounded = TimeUtils.longToTimeString(MILLIS);
        String after = TimeUtils.longToTimeString(MILLIS + 1000);
        // Millisecond-only offsets cannot identify counter 1. A resumed reader must not
        // silently advance an explicit position across the unrecorded interval.
        assertRequiresSnapshot(prefix + ", 'startTimestamp'='" + old + "', 'endTimestamp'='" + after + "')");
        assertRequiresSnapshot(prefix + ", 'startTimestamp'='" + rounded + "')");
        assertRequiresSnapshot(prefix + ", 'endTimestamp'='" + rounded + "')");
        Assertions.assertDoesNotThrow(() -> plan(prefix + ", 'startTimestamp'='" + after + "')"));
        Assertions.assertDoesNotThrow(() -> plan(prefix + ", 'endTimestamp'='" + after + "')"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"dup_rows", "mow_rows"})
    void exactResumeKeepsBothLogicalCountersAndChecksPeriod(String name) throws Exception {
        String prefix = "select k, v from period_test." + name + "@incr('incrementType'='DETAIL', ";
        String range = "'startTso'='" + START + "', 'endTso'='" + (START + 1) + "'";
        PlanChecker checker = plan(prefix + "'periodId'='101', " + range + ")");
        var scans = checker.getCascadesContext().getRewritePlan()
                .<LogicalOlapScan>collect(node -> node instanceof LogicalOlapScan);
        Assertions.assertEquals(1, scans.size());
        OlapChangelogTableWrapper scan = (OlapChangelogTableWrapper) scans.iterator().next().getTable();
        for (long partition : table(name).getPartitionIds()) {
            Assertions.assertEquals(Pair.of(START, START + 1), scan.getPartitionOffset(partition));
        }
        assertRequiresSnapshot(prefix + "'periodId'='100', " + range + ")");
        assertRequiresSnapshot(prefix + "'periodId'='101', 'startTso'='" + (START - 1) + "')");
        Assertions.assertDoesNotThrow(() -> plan(prefix + "'periodId'='101', 'startTso'='" + START + "')"));
    }

    @Test
    void exactResumeRejectsMixedAndIncompletePositions() {
        String prefix = "select k from period_test.dup_rows@incr('incrementType'='DETAIL', ";
        String valid = "'periodId'='101', 'startTso'='" + START + "'";
        for (String invalid : List.of("'periodId'='101'", "'startTso'='" + START + "'",
                "'endTso'='" + START + "'", valid + ", 'endTso'='" + START + "'",
                valid + ", 'startTimestamp'='2024-01-01 00:00:00'",
                valid + ", 'endTimestamp'='2024-01-01 00:00:00'",
                "'periodId'='101', 'startTso'='9223372036854775808'",
                "'periodId'='101', 'startTso'='-1'", "'periodId'='101', 'startTso'='1e18'")) {
            Assertions.assertThrows(AnalysisException.class, () -> plan(prefix + invalid + ")"), invalid);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"dup_rows", "mow_rows"})
    void snapshotPointMustBelongToCurrentPeriod(String name) {
        String sql = "select k from period_test." + name + " for ";
        Assertions.assertDoesNotThrow(() -> plan(sql + "version as of " + START));
        Assertions.assertDoesNotThrow(() -> plan(sql + "version as of " + TSOTimestamp.UNBOUNDED_TSO));
        // TIME resolves to logical counter zero, immediately before this period's first TSO.
        Assertions.assertAll(
                () -> assertRequiresSnapshot(sql + "version as of " + (START - 1)),
                () -> assertRequiresSnapshot(sql + "time as of '" + TimeUtils.longToTimeString(MILLIS) + "'"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"dup_rows", "mow_rows"})
    void incrementalReadCannotDiscardAnAsOfPoint(String name) {
        String query = "select k from period_test." + name + "@incr('incrementType'='DETAIL'";
        String exact = query + ", 'periodId'='101', 'startTso'='" + START + "')";
        assertRequiresSnapshot(exact + " for version as of " + (START - 1));
        assertRequiresSnapshot(query + ") for time as of '" + TimeUtils.longToTimeString(MILLIS) + "'");
        AnalysisException conflict = Assertions.assertThrows(AnalysisException.class,
                () -> plan(exact + " for version as of " + START));
        Assertions.assertTrue(conflict.getMessage().contains("Cannot combine"), conflict.getMessage());
        Assertions.assertDoesNotThrow(() -> plan(exact));
    }

    @Test
    void tableStreamCannotDiscardAnAsOfPoint() {
        String query = "select * from period_test.new_stream";
        String oldVersion = " for version as of " + (START - 1);
        assertRequiresSnapshot(query + oldVersion);
        assertRequiresSnapshot(query + "@snapshot()" + oldVersion);
        Assertions.assertDoesNotThrow(() -> plan(query + "@snapshot()"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"dup_rows", "mow_rows"})
    void positionalOffsetsCannotBeTreatedAsAnOmittedStart(String name) {
        String prefix = "select k from period_test." + name + "@incr(";
        AnalysisException positional = Assertions.assertThrows(AnalysisException.class,
                () -> plan(prefix + "old_period, old_offset)"));
        Assertions.assertTrue(positional.getMessage().contains("named parameters"), positional.getMessage());
        Assertions.assertDoesNotThrow(() -> plan(prefix + ")"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"dup_rows", "mow_rows"})
    void explicitTimestampRangeMustAdvanceBeforeTtlClipping(String name) throws Exception {
        String prefix = "select k from period_test." + name + "@incr(";
        String first = TimeUtils.longToTimeString(MILLIS + 1000);
        String second = TimeUtils.longToTimeString(MILLIS + 2000);
        String query = prefix + "'incrementType'='DETAIL', 'startTimestamp'='" + second + "', 'endTimestamp'='";
        for (String end : List.of(first, second)) {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> plan(query + end + "')"));
            Assertions.assertTrue(error.getMessage().contains("startTimestamp before endTimestamp"),
                    error.getMessage());
        }
        assertRequiresSnapshot(query + TimeUtils.longToTimeString(MILLIS) + "')");
        String valid = prefix + "'incrementType'='DETAIL', 'startTimestamp'='" + first
                + "', 'endTimestamp'='" + second + "')";
        var scans = plan(valid).getCascadesContext().getRewritePlan()
                .<LogicalOlapScan>collect(node -> node instanceof LogicalOlapScan);
        Assertions.assertEquals(1, scans.size());
        OlapChangelogTableWrapper wrapper = (OlapChangelogTableWrapper) scans.iterator().next().getTable();
        Assertions.assertFalse(table(name).getPartitionIds().isEmpty());
        for (long id : table(name).getPartitionIds()) {
            Assertions.assertEquals(Pair.of(TSOTimestamp.composePhysicalTimestamp(MILLIS + 1000),
                    TSOTimestamp.composePhysicalTimestamp(MILLIS + 2000)), wrapper.getPartitionOffset(id));
        }
        // A valid DETAIL interval can become empty under the existing retention policy.
        Assertions.assertDoesNotThrow(() -> planAt(valid, MILLIS + 86403000L));
    }

    @Test
    void recoveredEmptyStreamCannotSkipTheRecordingGap() throws Exception {
        createTable("create table period_test.empty_origin (k int) duplicate key(k) "
                + "distributed by hash(k) buckets 1 properties('replication_num'='1', 'changelog.enable'='true')");
        OlapTable base = table("empty_origin");
        long id = base.getPartitions().iterator().next().getId();
        var catalog = Env.getCurrentInternalCatalog();
        var db = catalog.getDbOrDdlException("period_test");
        createTable("create stream period_test.old_empty on table period_test.empty_origin "
                + "properties('show_initial_rows'='false')");
        OlapTableStream old = (OlapTableStream) db.getTableOrDdlException("old_empty");
        Assertions.assertEquals(-1L, old.getPartitionState(id).getOffset());
        catalog.dropTable("period_test", "old_empty", false, false, true, false, false, false);

        // A base-only write has no TSO. Start a new period before its first recorded event.
        base.getPartition(id).setVisibleVersionAndTime(2, MILLIS - 1);
        base.getPartition(id).setNextVersion(3);
        reopen(base, START);
        createTable("create stream period_test.fresh_empty on table period_test.empty_origin "
                + "properties('show_initial_rows'='false')");
        OlapTableStream fresh = (OlapTableStream) db.getTableOrDdlException("fresh_empty");
        Assertions.assertEquals(-1L, fresh.getPartitionState(id).getOffset());
        base.getPartition(id).setVisibleVersionAndTime(3, MILLIS, START);
        base.getPartition(id).setNextVersion(4);
        catalog.recoverTable("period_test", "old_empty", "", old.getId());
        Assertions.assertSame(old, db.getTableOrDdlException("old_empty"));
        assertRequiresSnapshot("select * from period_test.old_empty");
        assertRequiresSnapshot("select * from period_test.old_empty@snapshot()");
        Assertions.assertDoesNotThrow(() -> plan("select * from period_test.old_empty@reset()"));

        var scans = plan("select * from period_test.fresh_empty").getCascadesContext().getRewritePlan()
                .<LogicalOlapScan>collect(node -> node instanceof LogicalOlapScan);
        Assertions.assertEquals(1, scans.size());
        OlapChangelogTableWrapper wrapper = (OlapChangelogTableWrapper) scans.iterator().next().getTable();
        Assertions.assertEquals(Pair.of(START, START + 1), wrapper.getPartitionOffset(id));
    }

    @Test
    void freshStreamBeforeFirstChangeDoesNotInheritAnOldPeriod() {
        Assertions.assertDoesNotThrow(() -> plan("select * from period_test.first_stream"));
        Assertions.assertDoesNotThrow(() -> plan("select * from period_test.first_stream@snapshot()"));
        assertRequiresSnapshot("select * from period_test.old_stream");
    }

    @Test
    void freshStreamIncludesFirstEventAfterImageReloadWithoutChangingStoredOffset() throws Exception {
        OlapTable base = table("dup_rows");
        OlapTableStream stream = (OlapTableStream) Env.getCurrentInternalCatalog()
                .getDbOrDdlException("period_test").getTableOrDdlException("first_stream");
        OlapTableStream restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(stream), OlapTableStream.class);
        long id = base.getPartitions().iterator().next().getId();
        OlapTableStreamWrapper view = new OlapTableStreamWrapper(restored, base, List.of(id));
        Assertions.assertEquals(START - 1, view.getOutputUpdate(id).first);
        Assertions.assertTrue(view.startsAtPeriodBoundary(id));
        Assertions.assertEquals(START, view.getPartitionOffsets(List.of(id)).get(id).first);
        Assertions.assertEquals(START + 2, view.getPartitionOffsets(List.of(id)).get(id).second);
        Assertions.assertEquals(START - 1, view.getOutputUpdate(id).first);
    }

    @Test
    void freshStreamWithLongIdleGapMustNotSkipBoundaryOrRebindLegacyMetadata() throws Exception {
        createTable("create table period_test.idle_rows (k int) duplicate key(k) "
                + "distributed by hash(k) buckets 1 properties('replication_num'='1', 'changelog.enable'='true')");
        OlapTable base = table("idle_rows");
        base.getPartitions().forEach(p -> p.setVisibleVersionAndTime(2, MILLIS - 1, START - 77));
        reopen(base, START);
        createTable("create stream period_test.idle_stream on table period_test.idle_rows "
                + "properties('show_initial_rows'='false')");
        base.getPartitions().forEach(p -> p.setVisibleVersionAndTime(3, MILLIS, START));
        OlapTableStream stream = (OlapTableStream) Env.getCurrentInternalCatalog()
                .getDbOrDdlException("period_test").getTableOrDdlException("idle_stream");
        long id = base.getPartitions().iterator().next().getId();
        OlapTableStreamWrapper view = new OlapTableStreamWrapper(stream, base, List.of(id));
        Assertions.assertEquals(START, view.getPartitionOffsets(List.of(id)).get(id).first);
        Assertions.assertEquals(START + 1, view.getPartitionOffsets(List.of(id)).get(id).second);
        Assertions.assertEquals(START - 77, view.getOutputUpdate(id).first);
        Assertions.assertDoesNotThrow(() -> plan("select * from period_test.idle_stream"));

        JsonObject image = GsonUtils.GSON.toJsonTree(stream).getAsJsonObject();
        image.remove("initialChangelogPeriodId");
        OlapTableStream legacy = GsonUtils.GSON.fromJson(image.deepCopy(), OlapTableStream.class);
        Assertions.assertFalse(new OlapTableStreamWrapper(legacy, base, List.of(id)).startsAtPeriodBoundary(id));
        image.addProperty("initialChangelogPeriodId", 100L);
        OlapTableStream prior = GsonUtils.GSON.fromJson(image.deepCopy(), OlapTableStream.class);
        Assertions.assertFalse(new OlapTableStreamWrapper(prior, base, List.of(id)).startsAtPeriodBoundary(id));
    }

    @Test
    void streamMustCheckStoredOffsetBeforeAdvancingToScanStart() {
        Assertions.assertDoesNotThrow(() -> plan("select * from period_test.new_stream"));
        Assertions.assertDoesNotThrow(() -> plan("select * from period_test.old_stream@reset()"));
        assertRequiresSnapshot("select * from period_test.old_stream");
    }

    @Test
    void streamSnapshotCannotBypassPeriodOnBaseTable() {
        Assertions.assertDoesNotThrow(() -> plan("select * from period_test.new_stream@snapshot()"));
        assertRequiresSnapshot("select * from period_test.old_stream@snapshot()");
    }

    private void assertRequiresSnapshot(String sql) {
        AnalysisException failure = Assertions.assertThrows(AnalysisException.class, () -> plan(sql), sql);
        Assertions.assertTrue(failure.getMessage().contains("Re-snapshot"), failure.getMessage());
        Assertions.assertTrue(failure.getMessage().contains("period_start_tso=" + START), failure.getMessage());
    }

    @Test
    void expiredCheckpointMustReportPeriodErrorsBeforeTtl() throws Exception {
        // The old cursor is (MILLIS, 0), one logical tick before the current period.
        long expiredAt = dupRowsExpiryMillis();
        String prefix = "select k, v from period_test.dup_rows@incr(";
        String detail = prefix + "'incrementType'='DETAIL', 'periodId'='";
        String cursor = "', 'startTso'='" + (START - 1) + "')";
        AnalysisException mismatch = Assertions.assertThrows(AnalysisException.class,
                () -> planAt(detail + "100" + cursor, expiredAt));
        Assertions.assertTrue(mismatch.getMessage().contains("Changelog period mismatch. Re-snapshot"),
                mismatch.getMessage());

        // Relabelling the cursor or restoring its timestamp must still expose the recording gap.
        String timestamp = prefix + "'incrementType'='MIN_DELTA', 'startTimestamp'='"
                + TimeUtils.longToTimeString(MILLIS) + "')";
        for (String sql : List.of(detail + "101" + cursor, timestamp)) {
            AnalysisException gap = Assertions.assertThrows(AnalysisException.class,
                    () -> planAt(sql, expiredAt), sql);
            Assertions.assertTrue(gap.getMessage().contains(
                    "Changelog range is outside the current recording period. Re-snapshot"), gap.getMessage());
            Assertions.assertTrue(gap.getMessage().contains("start_tso=" + (START - 1)), gap.getMessage());
        }
    }

    @Test
    void exactDetailResumeMustNotClipExpiredPosition() throws Exception {
        String sql = "select k, v from period_test.dup_rows@incr('incrementType'='DETAIL', "
                + "'periodId'='101', 'startTso'='" + START + "') order by k";
        long expiredAt = dupRowsExpiryMillis();
        Assertions.assertDoesNotThrow(() -> planAt(sql, expiredAt - 1));
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> planAt(sql, expiredAt));
        Assertions.assertTrue(error.getMessage().contains(ChangelogUtils.CHANGELOG_OFFSET_EXPIRED), error.getMessage());
    }

    @Test
    void changelogFunctionHonorsCurrentPeriodAndPriorExpiration() throws Exception {
        createTable("create table period_test.tvf_ttl (k int) duplicate key(k) "
                + "distributed by hash(k) buckets 1 properties('replication_num'='1', 'changelog.enable'='true')");
        OlapTable source = table("tvf_ttl");
        String sql = "select k from changelog('db'='period_test', 'table'='tvf_ttl')";
        var original = plan(sql).getCascadesContext().getRewritePlan();
        Assertions.assertFalse(original.anyMatch(node -> node instanceof LogicalFilter));
        reopen(source, START);
        assertChangelogFunctionStart(sql, MILLIS + 1000, START);
        source.writeLock();
        try {
            source.getTableProperty().getProperties().put(
                    TableProperty.CHANGELOG_EXPIRED_THROUGH, Long.toString(START + 6));
        } finally {
            source.writeUnlock();
        }
        assertChangelogFunctionStart(sql, MILLIS + 1000, START + 7);
        long now = MILLIS + source.getChangelogConfig().getTtlSeconds() * 1000L + 5000L;
        long cutoff = ChangelogUtils.retentionCutoff(source, TSOTimestamp.composePhysicalTimestamp(now));
        Assertions.assertTrue(cutoff > START + 7);
        assertChangelogFunctionStart(sql, now, TSOTimestamp.nextTso(cutoff));
    }

    private void assertChangelogFunctionStart(String sql, long reference, long expected) {
        var filters = planAt(sql, reference).getCascadesContext().getRewritePlan()
                .<LogicalFilter<?>>collect(node -> node instanceof LogicalFilter);
        Assertions.assertEquals(1, filters.size(), "changelog TVF retention predicate");
        var terms = filters.iterator().next().getConjuncts();
        Assertions.assertEquals(1, terms.size());
        var bound = Assertions.assertInstanceOf(GreaterThanEqual.class, terms.iterator().next());
        Assertions.assertEquals(Column.CHANGELOG_TSO_COL, ((Slot) bound.child(0)).getName());
        Assertions.assertEquals(new BigIntLiteral(expected), bound.child(1));
    }

    private static long dupRowsExpiryMillis() throws Exception {
        return MILLIS + table("dup_rows").getChangelogConfig().getTtlSeconds() * 1000L;
    }

    private PlanChecker plan(String sql) {
        return planAt(sql, MILLIS + 1000);
    }

    private PlanChecker planAt(String sql, long referenceMillis) {
        PlanChecker checker = PlanChecker.from(connectContext).parse(sql);
        checker.getCascadesContext().getStatementContext().getOrRegisterChangelogReferenceTso(
                () -> TSOTimestamp.composePhysicalTimestamp(referenceMillis));
        checker.analyze().applyTopDown(new NormalizeOlapTableStreamScan());
        return checker;
    }

    private static OlapTable table(String name) throws Exception {
        return (OlapTable) Env.getCurrentInternalCatalog().getDbOrDdlException("period_test")
                .getTableOrDdlException(name);
    }

    private static void reopen(OlapTable table, long startTso) throws Exception {
        reopen(table, 101, startTso);
    }

    private static void reopen(OlapTable table, long periodId, long startTso) throws Exception {
        Field period = OlapTable.class.getDeclaredField("changelogPeriodId");
        Field start = OlapTable.class.getDeclaredField("changelogPeriodStartTso");
        period.setAccessible(true);
        start.setAccessible(true);
        table.writeLock();
        try {
            period.setLong(table, periodId);
            start.setLong(table, startTso);
        } finally {
            table.writeUnlock();
        }
    }
}

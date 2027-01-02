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

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapTableFactory;
import org.apache.doris.catalog.SinglePartitionInfo;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.TableProperty;
import org.apache.doris.common.Config;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.mtmv.ivm.IvmUtil;
import org.apache.doris.mtmv.ivm.agg.IvmAggStateKey;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Definition;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.OutputKind;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.AlterMTMVCommand;
import org.apache.doris.nereids.trees.plans.commands.Command;
import org.apache.doris.nereids.trees.plans.commands.CreateMTMVCommand;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand;
import org.apache.doris.nereids.trees.plans.commands.info.CreateMTMVInfo;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.ResultSet;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.thrift.TStorageType;
import org.apache.doris.utframe.TestWithFeService;

import com.google.gson.JsonObject;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

class ContinuousWindowAnalyzerTest extends TestWithFeService {
    private static final String DB = "window_analysis";
    private static final String REFRESH = "REFRESH INCREMENTAL ON COMMIT";
    private static final String SELECT = "SELECT event_time AS window_start, account, COUNT(*) AS n,"
            + " SUM(amount) AS revenue FROM orders GROUP BY event_time, account";
    private boolean originalEnableTableStream;

    @Override
    protected void runBeforeAll() throws Exception {
        originalEnableTableStream = Config.enable_table_stream;
        Config.enable_table_stream = true;
        createDatabase(DB);
        connectContext.setDatabase(DB);
        createSource("orders", "DATETIMEV2(3) NOT NULL", "UNIQUE", "true");
        createSource("nullable_events", "DATETIMEV2(3) NULL", "UNIQUE", "true");
        createSource("coarse_events", "DATETIMEV2(2) NOT NULL", "UNIQUE", "true");
        createSource("text_events", "VARCHAR(32) NOT NULL", "UNIQUE", "true");
        createSource("no_old_values", "DATETIMEV2(3) NOT NULL", "UNIQUE", "false");
        createSource("no_changelog", "DATETIMEV2(3) NOT NULL", "UNIQUE", null);
        createSource("duplicate_events", "DATETIMEV2(3) NOT NULL", "DUPLICATE", "false");
    }

    @Override
    protected void runAfterAll() {
        Config.enable_table_stream = originalEnableTableStream;
    }

    @Test
    void bindsTumbleAndHopAndRejectsNativeActivation() throws Exception {
        for (ContinuousWindowPolicy.Kind kind : ContinuousWindowPolicy.Kind.values()) {
            Map<String, String> options = ContinuousWindowPolicyTest.options();
            options.put("ivm_window.type", kind.name());
            if (kind == ContinuousWindowPolicy.Kind.TUMBLE) {
                options.put("ivm_window.slide_ms", "300000");
            }
            ContinuousWindowPolicy policy = ContinuousWindowPolicy.fromProperties(options).orElseThrow();
            resetContext(SELECT);
            Definition definition = ContinuousWindowAnalyzer.analyze(
                    connectContext, new NereidsParser().parseQuery(SELECT), policy);
            Assertions.assertEquals(kind, definition.policy().kind());
            Assertions.assertEquals("orders", definition.source().getName());
            Assertions.assertEquals("event_time", definition.eventTime().getName());
            Assertions.assertEquals(List.of(OutputKind.WINDOW_START, OutputKind.GROUP_KEY,
                    OutputKind.COUNT, OutputKind.SUM),
                    definition.outputs().stream().map(ContinuousWindowAnalyzer.Output::kind).toList());
            Assertions.assertEquals("window_start", definition.outputs().get(0).name());
            Assertions.assertEquals("account", definition.outputs().get(1).input().orElseThrow().getName());
            Assertions.assertEquals("amount", definition.outputs().get(3).input().orElseThrow().getName());
            Assertions.assertTrue(definition.outputs().get(3).type().isDecimalV3Type());

            Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException(DB);
            int tablesBefore = db.getTables().size();
            assertRejected(createSql("guarded_window", REFRESH, options, SELECT),
                    "period zero has no durable recording boundary");
            Assertions.assertNull(db.getTableNullable("guarded_window"));
            Assertions.assertEquals(tablesBefore, db.getTables().size());
        }
    }

    @Test
    void nativeCatalogPersistsThePreparedPolicyWithoutSessionOverrides() throws Exception {
        // Exercise the catalog writer separately from CREATE admission in this isolated FE.
        // The default backend fixture has no numbered recording and must still reject public activation.
        String name = "catalog_window_binding";
        String sql = createSql(name, REFRESH, ContinuousWindowPolicyTest.options(), SELECT);
        resetContext(sql);
        CreateMTMVInfo info = ((CreateMTMVCommand) new NereidsParser().parseSingle(sql)).getCreateMTMVInfo();
        Definition prepared = info.prepareContinuousWindow(connectContext).orElseThrow();
        Assertions.assertFalse(Env.getCurrentEnv().createTable(info));
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException(DB);
        MTMV registered = Assertions.assertInstanceOf(MTMV.class, db.getTableNullable(name));
        MTMV restored = restore(registered);
        Assertions.assertEquals(prepared.policy(),
                ContinuousWindowPolicy.fromProperties(restored.getMvProperties()).orElseThrow());
        Assertions.assertFalse(restored.isUseForRewrite());
        Assertions.assertNull(restored.getWindowPublication());
        resetContext("SELECT 1");
        Definition rebound = ContinuousWindowAnalyzer.rebind(connectContext, restored);
        Assertions.assertEquals(prepared.policy(), rebound.policy());
        Assertions.assertSame(prepared.source(), rebound.source());
        Assertions.assertEquals(prepared.outputs().stream().map(ContinuousWindowAnalyzer.Output::name).toList(),
                rebound.outputs().stream().map(ContinuousWindowAnalyzer.Output::name).toList());
    }

    @Test
    void preparesNativeDescriptorAndRebindsPersistedSql() throws Exception {
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException(DB);
        int before = db.getTables().size();
        for (ContinuousWindowPolicy.Kind kind : ContinuousWindowPolicy.Kind.values()) {
            Map<String, String> options = ContinuousWindowPolicyTest.options();
            options.remove("ivm_window.enabled");
            options.put("IVM_WINDOW.ENABLED", " TRUE ");
            options.put("ivm_window.type", kind.name().toLowerCase(Locale.ROOT));
            options.put("ivm_window.time_zone", "Z");
            if (kind == ContinuousWindowPolicy.Kind.TUMBLE) {
                options.put("ivm_window.slide_ms", "0300000");
            }
            // Put SUM before COUNT to verify that SUM state follows declaration order.
            String query = "SELECT o.event_time AS win, o.account AS grp, SUM(o.amount) AS total, COUNT(*) AS n"
                    + " FROM orders o GROUP BY o.event_time, o.account";
            String sql = createSql("prepared_window", REFRESH, options, query);
            resetContext(sql);
            StatementContext original = connectContext.getStatementContext();
            CreateMTMVCommand command = Assertions.assertInstanceOf(CreateMTMVCommand.class,
                    new NereidsParser().parseSingle(sql));
            CreateMTMVInfo info = command.getCreateMTMVInfo();
            Definition prepared = info.prepareContinuousWindow(connectContext).orElseThrow();
            Assertions.assertSame(original, connectContext.getStatementContext());
            Assertions.assertEquals(kind, prepared.policy().kind());
            Assertions.assertEquals("UTC", info.getMvProperties().get("ivm_window.time_zone"));
            Assertions.assertEquals("true", info.getMvProperties().get("ivm_window.enabled"));
            Assertions.assertEquals("false", info.getMvProperties().get(PropertyAnalyzer.PROPERTIES_USE_FOR_REWRITE));
            Assertions.assertFalse(info.getMvProperties().containsKey("IVM_WINDOW.ENABLED"));
            Assertions.assertEquals("1", info.getProperties().get("replication_num"));
            Assertions.assertTrue(info.getProperties().keySet().stream().noneMatch(
                    key -> key.toLowerCase(Locale.ROOT).startsWith("ivm_window.")));

            MTMV restored = restore(buildUnregisteredView(info));
            Assertions.assertTrue(restored.isIvmUniqueKeysTable());
            Assertions.assertTrue(restored.isUniqKeyMergeOnWrite());
            Assertions.assertFalse(restored.isUseForRewrite());
            Assertions.assertEquals(info.getMvProperties(), restored.getMvProperties());
            Assertions.assertEquals(info.getProperties(), restored.getTableProperty().getProperties());
            Assertions.assertTrue(restored.getColumn(Column.IVM_ROW_ID_COL).isKey());
            Assertions.assertFalse(restored.getColumn(IvmUtil.ivmAggHiddenColumnName(
                    0, IvmAggStateKey.COUNT.name())).isVisible());
            Assertions.assertEquals(List.of("win", "grp", "total", "n"),
                    restored.getBaseSchema(false).stream().map(Column::getName).toList());

            // The qualified defining SQL must rebind even if no default database is selected.
            connectContext.setDatabase("");
            Definition rebound;
            try {
                rebound = ContinuousWindowAnalyzer.rebind(connectContext, restored);
            } finally {
                connectContext.setDatabase(DB);
            }
            Assertions.assertSame(original, connectContext.getStatementContext());
            Assertions.assertSame(connectContext, ConnectContext.get());
            Assertions.assertEquals(prepared.policy(), rebound.policy());
            Assertions.assertSame(prepared.source(), rebound.source());
            Assertions.assertEquals(prepared.outputs().stream().map(ContinuousWindowAnalyzer.Output::name).toList(),
                    rebound.outputs().stream().map(ContinuousWindowAnalyzer.Output::name).toList());

            AnalysisException guard = Assertions.assertThrows(AnalysisException.class,
                    () -> command.run(connectContext, null));
            Assertions.assertTrue(guard.getMessage().contains("activation is unavailable"), guard::getMessage);
        }
        Assertions.assertNull(db.getTableNullable("prepared_window"));
        Assertions.assertEquals(before, db.getTables().size());
    }

    @Test
    void rejectsMalformedRestoredPolicySqlAndSourceGeneration() throws Exception {
        String sql = createSql("invalid_restore", REFRESH, ContinuousWindowPolicyTest.options(), SELECT);
        resetContext(sql);
        CreateMTMVInfo info = ((CreateMTMVCommand) new NereidsParser().parseSingle(sql)).getCreateMTMVInfo();
        info.prepareContinuousWindow(connectContext).orElseThrow();
        MTMV restored = restore(buildUnregisteredView(info));

        Map<String, String> saved = new TreeMap<>(restored.getMvProperties());
        restored.getMvProperties().remove("ivm_window.slide_ms");
        assertRebindRejected(restored, "requires ivm_window.slide_ms");
        restored.getMvProperties().putAll(saved);
        restored.getMvProperties().put("ivm_window.enabled", "false");
        assertRebindRejected(restored, "ivm_window.enabled");
        restored.getMvProperties().putAll(saved);

        String savedSql = restored.getQuerySql();
        restored.setQuerySql("SELECT 1");
        assertRebindRejected(restored, "single SELECT with GROUP BY");
        restored.setQuerySql(SELECT.replace(" AS window_start", " AS other_start"));
        assertRebindRejected(restored, "does not match stored column other_start");
        restored.setQuerySql(SELECT.replace(", SUM(amount) AS revenue", ""));
        assertRebindRejected(restored, "output count does not match stored columns");
        restored.setQuerySql(savedSql);

        JsonObject image = GsonUtils.GSON.toJsonTree(restored).getAsJsonObject();
        JsonObject dependency = image.getAsJsonObject("r").getAsJsonArray("bt").get(0).getAsJsonObject();
        dependency.addProperty("ti", dependency.get("ti").getAsLong() + 1);
        assertRebindRejected(GsonUtils.GSON.fromJson(image, MTMV.class), "source binding or table generation changed");
    }

    private static MTMV buildUnregisteredView(CreateMTMVInfo info) throws Exception {
        List<Column> schema = info.getColumns();
        MTMV view = (MTMV) new OlapTableFactory().init(TableType.MATERIALIZED_VIEW, false)
                .withTableId(42)
                .withTableName(info.getTableName())
                .withSchema(schema)
                .withKeysType(info.getKeysDesc().getKeysType())
                .withPartitionInfo(new SinglePartitionInfo())
                .withDistributionInfo(info.getDistributionDesc().toDistributionInfo(schema))
                .withExtraParams(info)
                .build();
        view.setBaseIndexId(43);
        view.setIndexMeta(43, info.getTableName(), schema, 0, 0, (short) 1, TStorageType.COLUMN,
                info.getKeysDesc().getKeysType());
        view.setTableProperty(new TableProperty(new TreeMap<>(info.getProperties())));
        return view;
    }

    private static MTMV restore(MTMV view) {
        return GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(view), MTMV.class);
    }

    private void assertRebindRejected(MTMV restored, String expected) {
        StatementContext original = connectContext.getStatementContext();
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> ContinuousWindowAnalyzer.rebind(connectContext, restored));
        Assertions.assertTrue(error.getMessage().contains(expected), error::getMessage);
        Assertions.assertSame(original, connectContext.getStatementContext());
    }

    @Test
    void sqlRejectsOrdinaryRefreshAndAlterOfRegisteredWindowDescriptor() throws Exception {
        String target = "window_guard";
        String create = createSql(target, REFRESH, ContinuousWindowPolicyTest.options(), SELECT);
        resetContext(create);
        CreateMTMVInfo info = ((CreateMTMVCommand) new NereidsParser().parseSingle(create)).getCreateMTMVInfo();
        info.prepareContinuousWindow(connectContext).orElseThrow();
        MTMV view = restore(buildUnregisteredView(info));
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException(DB);
        Assertions.assertTrue(db.registerTable(view));
        try {
            String refresh = "REFRESH MATERIALIZED VIEW " + target;
            for (String suffix : List.of(" AUTO", " INCREMENTAL", " COMPLETE", " PARTITIONS",
                    " PARTITION (p1)", " INCREMENTAL WITH DRY RUN")) {
                assertGuardedSql(refresh + suffix, "does not support continuous window views");
            }
            assertGuardedSql("EXPLAIN " + refresh + " INCREMENTAL", "does not support continuous window views");
            assertGuardedSql("EXPLAIN " + refresh + " COMPLETE", "does not support continuous window views");

            String alter = "ALTER MATERIALIZED VIEW " + target;
            for (String suffix : List.of(" REFRESH ON MANUAL", " REFRESH COMPLETE", " REFRESH ON COMMIT")) {
                assertGuardedSql(alter + suffix, "Cannot ALTER REFRESH");
            }
            assertGuardedSql(alter + " SET ('IVM_WINDOW.ENABLED' = 'false')", "fixed at creation time");
            assertGuardedSql(alter + " SET ('use_for_rewrite' = 'true')", "require use_for_rewrite=false");
            assertGuardedSql(alter + " SET ('use_for_rewrite' = '')", "require use_for_rewrite=false");
            assertGuardedSql(alter + " SET ('excluded_trigger_tables' = 'orders')", "requires all source transactions");
            Assertions.assertEquals(info.getMvProperties(), view.getMvProperties());
            Assertions.assertTrue(view.getHistoryTasks().isEmpty());
            Assertions.assertNull(view.getWindowPublication());
            Assertions.assertFalse(view.isUseForRewrite());
        } finally {
            db.unregisterTable(target);
        }
    }

    private void assertGuardedSql(String sql, String expected) {
        resetContext(sql);
        Command command = Assertions.assertInstanceOf(Command.class, new NereidsParser().parseSingle(sql));
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> command.run(connectContext, null));
        Assertions.assertTrue(error.getMessage().contains(expected), error::getMessage);
    }

    @Test
    void explainsRealWindowSnapshotPlansWithoutCreatingTables() throws Exception {
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException(DB);
        int tablesBefore = db.getTables().size();
        Map<String, String> options = ContinuousWindowPolicyTest.options();
        String hopCreate = createSql("preview_hop", REFRESH, options, SELECT);
        options.put("ivm_window.type", "TUMBLE");
        options.put("ivm_window.slide_ms", "300000");
        String tumbleCreate = createSql("preview_tumble", REFRESH, options, SELECT);

        String hop = explainSql("EXPLAIN ANALYZED PLAN " + hopCreate);
        String tumble = explainSql("EXPLAIN ANALYZED PLAN " + tumbleCreate);
        Assertions.assertTrue(hop.contains("explode_numbers(5)"), hop);
        Assertions.assertFalse(tumble.contains("explode_numbers"), tumble);
        for (String analyzed : List.of(hop, tumble)) {
            Assertions.assertTrue(analyzed.contains("orders") && analyzed.contains("sum("), analyzed);
            Assertions.assertTrue(analyzed.contains("milliseconds_diff") && analyzed.contains("milliseconds_add"),
                    analyzed);
        }

        // Physical planning can replace the fixture's empty scan with an empty relation.
        for (String create : List.of(hopCreate, tumbleCreate)) {
            String physical = explainSql("EXPLAIN " + create);
            Assertions.assertTrue(physical.contains("result sink") && physical.contains("window_start"), physical);
        }
        Assertions.assertNull(db.getTableNullable("preview_hop"));
        Assertions.assertNull(db.getTableNullable("preview_tumble"));
        Assertions.assertEquals(tablesBefore, db.getTables().size());
    }

    @Test
    void explainRequiresWindowOptInAndRestoresContextOnBindingFailure() {
        assertExplainRejected(Map.of(), SELECT, "requires ivm_window.enabled=true");
        assertExplainRejected(Map.of("ivm_window.enabled", "false"), SELECT, "requires ivm_window.enabled=true");
        assertExplainRejected(ContinuousWindowPolicyTest.options(),
                SELECT.replace("FROM orders", "FROM nullable_events"), "non-nullable");
    }

    @Test
    void explainRequiresCreateAndSourceSelectPrivileges() throws Exception {
        String user = "window_preview_user";
        addUser(user, true);
        String sql = "EXPLAIN " + createSql("preview_priv", REFRESH, ContinuousWindowPolicyTest.options(), SELECT);
        UserIdentity original = connectContext.getCurrentUserIdentity();
        try {
            useUser(user);
            String createDenied = getSQLPlanOrErrorMsg(sql);
            Assertions.assertTrue(createDenied.contains("CREATE command denied"), createDenied);
            connectContext.setCurrentUserIdentity(original);
            grantPriv("GRANT CREATE_PRIV ON " + DB + ".* TO '" + user + "'");
            useUser(user);
            String selectDenied = getSQLPlanOrErrorMsg(sql);
            Assertions.assertTrue(selectDenied.contains("Select_priv") && selectDenied.contains("orders"), selectDenied);
            connectContext.setCurrentUserIdentity(original);
            grantPriv("GRANT SELECT_PRIV ON " + DB + ".orders TO '" + user + "'");
            useUser(user);
            String allowed = explainSql(sql);
            Assertions.assertTrue(allowed.contains("explode_numbers"), allowed);
        } finally {
            connectContext.setCurrentUserIdentity(original);
        }
    }

    private String explainSql(String sql) throws Exception {
        connectContext.getState().reset();
        List<List<String>> rows = new ArrayList<>();
        StmtExecutor executor = new StmtExecutor(connectContext, sql) {
            @Override
            public void sendResultSet(ResultSet resultSet) {
                rows.addAll(resultSet.getResultRows());
            }
        };
        executor.execute();
        Assertions.assertNotEquals(QueryState.MysqlStateType.ERR, connectContext.getState().getStateType(),
                connectContext.getState()::getErrorMessage);
        return rows.stream().map(row -> row.get(0)).collect(Collectors.joining("\n")).toLowerCase(Locale.ROOT);
    }

    private void assertExplainRejected(Map<String, String> options, String select, String message) {
        String sql = "EXPLAIN " + createSql("bad_preview", REFRESH, options, select);
        resetContext(sql);
        StatementContext original = connectContext.getStatementContext();
        ExplainCommand command = Assertions.assertInstanceOf(ExplainCommand.class, new NereidsParser().parseSingle(sql));
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> command.run(connectContext, null));
        Assertions.assertTrue(error.getMessage().contains(message), error::getMessage);
        Assertions.assertSame(original, connectContext.getStatementContext());
    }

    @Test
    void requiresExplicitPolicyAndStrictIncrementalRefresh() {
        Map<String, String> options = ContinuousWindowPolicyTest.options();
        options.remove("ivm_window.time_zone");
        assertRejected(createSql("bad_window", REFRESH, options, SELECT), "requires ivm_window.time_zone");
        options = ContinuousWindowPolicyTest.options();
        options.put("IVM_WINDOW.ENABLED", "true");
        assertRejected(createSql("bad_window", REFRESH, options, SELECT), "Duplicate continuous window property");
        options = ContinuousWindowPolicyTest.options();
        options.put("ivm_window.enabled", "false");
        assertRejected(createSql("bad_window", REFRESH, options, SELECT), "must be true to set");
        options = ContinuousWindowPolicyTest.options();
        options.put("use_for_rewrite", "true");
        assertRejected(createSql("bad_window", REFRESH, options, SELECT), "do not support use_for_rewrite=true");
        options.remove("use_for_rewrite");
        options.put("function_column.sequence_col", "n");
        assertRejected(createSql("bad_window", REFRESH, options, SELECT), "manages its own sequence column");
        for (String refresh : List.of("REFRESH AUTO ON COMMIT", "REFRESH COMPLETE ON COMMIT",
                "REFRESH INCREMENTAL FALLBACK ON COMMIT", "REFRESH INCREMENTAL ON MANUAL")) {
            assertRejected(createSql("bad_window", refresh, ContinuousWindowPolicyTest.options(), SELECT),
                    "requires REFRESH INCREMENTAL ON COMMIT without FALLBACK");
        }
    }

    @Test
    void rejectsPartialSourceAndPartitionedViewSettings() {
        Map<String, String> options = ContinuousWindowPolicyTest.options();
        assertRejected(createSql("bad_window", REFRESH, options, SELECT)
                .replace(" PROPERTIES", " PARTITION BY(window_start) PROPERTIES"), "does not support PARTITION BY");
        options.put("excluded_trigger_tables", "orders");
        assertRejected(createSql("bad_window", REFRESH, options, SELECT), "requires all source transactions");
    }

    @Test
    void rejectsIncompatibleSourcesAndTimeColumns() {
        assertInvalidQuery(SELECT.replace("FROM orders", "FROM nullable_events"), "non-nullable");
        assertInvalidQuery(SELECT.replace("FROM orders", "FROM coarse_events"), "DATETIMEV2(3)");
        assertInvalidQuery(SELECT.replace("FROM orders", "FROM text_events"), "DATETIMEV2(3)");
        assertInvalidQuery(SELECT.replace("FROM orders", "FROM no_old_values"), "need_historical_value=true");
        assertInvalidQuery(SELECT.replace("FROM orders", "FROM no_changelog"), "need to enable changelog");
        assertInvalidQuery(SELECT.replace("FROM orders", "FROM duplicate_events"), "merge-on-write");
        Map<String, String> options = ContinuousWindowPolicyTest.options();
        options.put("ivm_window.event_time_column", "missing");
        assertRejected(createSql("bad_window", REFRESH, options, SELECT), "must name a base column");
    }

    @Test
    void rejectsUnsupportedGroupingProjectionsAndPlanShapes() {
        assertInvalidQuery(SELECT.replace("COUNT(*)", "COUNT(amount)"), "one COUNT(*)");
        assertInvalidQuery(SELECT.replace("COUNT(*)", "COUNT(1)"), "one COUNT(*)");
        assertInvalidQuery(SELECT.replace("COUNT(*) AS n,", ""), "project every GROUP BY column and COUNT(*)");
        assertInvalidQuery(SELECT.replace("SUM(amount)", "SUM(DISTINCT amount)"), "at most one exact SUM");
        assertInvalidQuery(SELECT.replace("SUM(amount)", "SUM(estimated)"), "requires an exact integer or DECIMAL");
        assertInvalidQuery(SELECT.replace("SUM(amount)", "SUM(amount + 1)"), "SUM requires direct base columns");
        assertInvalidQuery(SELECT.replace("SUM(amount)", "SUM(amount) + 1"), "at most one exact SUM");
        assertInvalidQuery(SELECT.replace("SUM(amount) AS revenue", "SUM(amount) AS a, SUM(id) AS b"),
                "at most one exact SUM");
        assertInvalidQuery(SELECT.replace("event_time AS window_start, ", "")
                .replace("GROUP BY event_time, account", "GROUP BY account"), "GROUP BY must include");
        assertInvalidQuery(SELECT.replace("event_time AS window_start, account,", "event_time AS window_start,"),
                "project every GROUP BY column");
        assertInvalidQuery(SELECT.replace("FROM orders GROUP BY", "FROM orders WHERE id > 0 GROUP BY"),
                "single internal OLAP base table");
        assertInvalidQuery(SELECT + " HAVING COUNT(*) > 0", "single SELECT with GROUP BY");
        assertInvalidQuery(SELECT + " UNION ALL " + SELECT, "single SELECT with GROUP BY");
        assertInvalidQuery(SELECT.replace("GROUP BY event_time, account",
                "GROUP BY GROUPING SETS ((event_time, account), (event_time))"), "single SELECT with GROUP BY");
        assertInvalidQuery(SELECT.replace("FROM orders", "FROM (SELECT * FROM orders) o"),
                "single internal OLAP base table");
        assertInvalidQuery(SELECT.replace("FROM orders", "FROM orders TABLESAMPLE(10 PERCENT)"),
                "unrestricted base table scan");
        assertInvalidQuery("SELECT orders.event_time, COUNT(*) FROM orders JOIN no_old_values b"
                + " ON orders.id = b.id GROUP BY orders.event_time", "single internal OLAP base table");
    }

    @Test
    void distinguishesAnalyzableQueriesFromUnsupportedIncrementalGroupLayouts() {
        assertRejected(createSql("guarded_window", REFRESH, ContinuousWindowPolicyTest.options(),
                "SELECT event_time AS window_start, COUNT(*) AS n FROM orders GROUP BY event_time"),
                "one integral or bounded VARCHAR group key");
        assertRejected(createSql("guarded_window", REFRESH, ContinuousWindowPolicyTest.options(),
                "SELECT o.event_time AS window_start, COUNT(*) AS n, SUM(o.id) AS total"
                + " FROM orders o GROUP BY o.event_time"), "one integral or bounded VARCHAR group key");
    }

    @Test
    void ordinaryIncrementalCreateWithAbsentOrDisabledPolicy() throws Exception {
        runCreate(createSql("ordinary_implicit", "REFRESH INCREMENTAL ON MANUAL", Map.of(), SELECT));
        runCreate(createSql("ordinary_disabled", "REFRESH INCREMENTAL ON MANUAL",
                Map.of("IVM_WINDOW.ENABLED", " FALSE "), SELECT));
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException(DB);
        for (String name : List.of("ordinary_implicit", "ordinary_disabled")) {
            MTMV mv = Assertions.assertInstanceOf(MTMV.class, db.getTableNullable(name));
            Assertions.assertTrue(mv.isIvm());
            Assertions.assertTrue(mv.getMvProperties().keySet().stream().noneMatch(
                    key -> key.toLowerCase(Locale.ROOT).startsWith("ivm_window.")));
            Assertions.assertTrue(mv.getTableProperty().getProperties().keySet().stream().noneMatch(
                    key -> key.toLowerCase(Locale.ROOT).startsWith("ivm_window.")));
            assertRebindRejected(mv, "no enabled continuous window policy");
        }
        String alter = "ALTER MATERIALIZED VIEW ordinary_disabled SET ('ivm_window.enabled' = 'true')";
        resetContext(alter);
        Assertions.assertThrows(AnalysisException.class,
                () -> ((AlterMTMVCommand) new NereidsParser().parseSingle(alter)).run(connectContext, null));
    }

    private void createSource(String name, String timeType, String keyType, String oldValues) throws Exception {
        String changelog = oldValues == null ? "" : ", 'changelog.enable'='true', "
                + "'changelog.need_historical_value'='" + oldValues + "'";
        String mow = "UNIQUE".equals(keyType) ? ", 'enable_unique_key_merge_on_write'='true'" : "";
        createTableWithChangelog("CREATE TABLE " + name + " (id BIGINT NOT NULL, event_time "
                + timeType + ", account INT, amount DECIMAL(12,2), estimated DOUBLE) "
                + keyType + " KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 "
                + "PROPERTIES('replication_num'='1'" + mow + changelog + ")");
    }

    private static String createSql(String name, String refresh, Map<String, String> options, String select) {
        String settings = new TreeMap<>(options).entrySet().stream()
                .map(entry -> ", '" + entry.getKey() + "'='" + entry.getValue() + "'")
                .collect(Collectors.joining());
        return "CREATE MATERIALIZED VIEW " + name + " BUILD DEFERRED " + refresh
                + " PROPERTIES('replication_num'='1'" + settings + ") AS " + select;
    }

    private void resetContext(String sql) {
        connectContext.setStatementContext(new StatementContext(connectContext, new OriginStatement(sql, 0)));
    }

    private void runCreate(String sql) throws Exception {
        resetContext(sql);
        ((CreateMTMVCommand) new NereidsParser().parseSingle(sql)).run(connectContext, null);
    }

    private void assertInvalidQuery(String select, String message) {
        assertRejected(createSql("bad_window", REFRESH, ContinuousWindowPolicyTest.options(), select), message);
    }

    private void assertRejected(String sql, String message) {
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> runCreate(sql));
        Assertions.assertTrue(error.getMessage().contains(message), error::getMessage);
    }
}

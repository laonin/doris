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
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.common.Config;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Definition;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.OutputKind;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.AlterMTMVCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateMTMVCommand;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.ResultSet;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.utframe.TestWithFeService;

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
                    "exact DETAIL requires a positive recording period");
            Assertions.assertNull(db.getTableNullable("guarded_window"));
            Assertions.assertEquals(tablesBefore, db.getTables().size());
        }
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
                Map.of("ivm_window.enabled", "false"), SELECT));
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException(DB);
        for (String name : List.of("ordinary_implicit", "ordinary_disabled")) {
            MTMV mv = Assertions.assertInstanceOf(MTMV.class, db.getTableNullable(name));
            Assertions.assertTrue(mv.isIvm());
            Assertions.assertFalse(mv.getMvProperties().containsKey("ivm_window.enabled"));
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

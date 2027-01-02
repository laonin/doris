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

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.common.Config;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Definition;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundResultSink;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.CreateMTMVCommand;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand.ExplainLevel;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

class WindowResultReaderPlanTest extends TestWithFeService {
    private static final String DB = "window_result_read_plan";
    private static final String QUERY = "SELECT event_time AS window_start, account, COUNT(*) AS n,"
            + " SUM(amount) AS total FROM window_events GROUP BY event_time, account";
    private boolean previousTableStream;

    @Override
    protected void runBeforeAll() throws Exception {
        previousTableStream = Config.enable_table_stream;
        Config.enable_table_stream = true;
        createDatabase(DB);
        connectContext.setDatabase(DB);
        createTableWithChangelog("CREATE TABLE window_events (id BIGINT NOT NULL, event_time DATETIMEV2(3) NOT NULL,"
                + " account INT, amount DECIMAL(10,2)) UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1"
                + " PROPERTIES('replication_num'='1', 'enable_unique_key_merge_on_write'='true',"
                + " 'changelog.enable'='true', 'changelog.need_historical_value'='true')");
    }

    @Override
    protected void runAfterAll() {
        Config.enable_table_stream = previousTableStream;
    }

    @Test
    void nativePlanReadsTheWritersHiddenCountWithTheDeletePredicate() throws Exception {
        NereidsParser parser = new NereidsParser();
        String create = "CREATE MATERIALIZED VIEW window_results BUILD DEFERRED REFRESH INCREMENTAL ON MANUAL"
                + " PROPERTIES('replication_num'='1') AS " + QUERY;
        connectContext.setStatementContext(new StatementContext(connectContext, new OriginStatement(create, 0)));
        ((CreateMTMVCommand) parser.parseSingle(create)).run(connectContext, null);
        MTMV view = (MTMV) Env.getCurrentInternalCatalog().getDbOrAnalysisException(DB)
                .getTableOrAnalysisException("window_results");
        connectContext.setStatementContext(new StatementContext(connectContext, new OriginStatement(QUERY, 0)));
        ContinuousWindowPolicy policy = new ContinuousWindowPolicy(ContinuousWindowPolicy.Kind.HOP,
                "event_time", "UTC", new WindowSpec(2, 1, 2), new EventTimePolicy(0, 0, 1, 0),
                1, 2, 100, 3);
        Definition definition = ContinuousWindowAnalyzer.analyze(connectContext, parser.parseQuery(QUERY), policy);
        WindowResultReader.Layout layout = WindowResultReader.bindLayout(view, definition);
        String sql = WindowResultReader.sql(DB, view.getName(), layout, 3);
        connectContext.getSessionVariable().setShowHiddenColumns(true);
        connectContext.getSessionVariable().setEnableMaterializedViewRewrite(false);
        connectContext.getSessionVariable().setEnableQueryCache(false);
        connectContext.getSessionVariable().setEnableSqlCache(false);
        // The fixture has no backend rows, so only analyze the projection and filter.
        try (StatementContext statement = new StatementContext(connectContext, new OriginStatement(sql, 0))) {
            connectContext.setStatementContext(statement);
            NereidsPlanner planner = new NereidsPlanner(statement);
            Plan plan = planner.planWithLock(new UnboundResultSink<>(parser.parseQuery(sql)),
                    PhysicalProperties.ANY, ExplainLevel.ANALYZED_PLAN);
            Assertions.assertEquals(layout.projection(), plan.getOutput().stream().map(Slot::getName).toList());
            Assertions.assertTrue(plan.treeString().contains(Column.DELETE_SIGN), plan::treeString);
            Assertions.assertEquals(List.of("window_start", "account", "n", Column.IVM_AGG_COUNT_COL,
                    "total", "__DORIS_IVM_AGG_1_COUNT_COL__"), layout.projection());
        }
    }
}

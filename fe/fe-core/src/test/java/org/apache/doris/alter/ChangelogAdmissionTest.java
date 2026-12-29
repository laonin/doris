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

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.trees.plans.commands.AlterTableCommand;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyTablePropertiesOp;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.QueryState;
import org.apache.doris.system.Backend;
import org.apache.doris.system.BackendHbResponse;
import org.apache.doris.system.Frontend;
import org.apache.doris.system.FrontendHbResponse;
import org.apache.doris.system.SystemInfoService;

import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;

class ChangelogAdmissionTest {
    @Test
    void requiresAlterBeforeLookup() {
        ConnectContext ctx = Mockito.mock(ConnectContext.class);
        Env env = Mockito.mock(Env.class);
        AccessControllerManager manager = Mockito.mock(AccessControllerManager.class);
        Mockito.when(ctx.getState()).thenReturn(new QueryState());
        Mockito.when(env.getAccessManager()).thenReturn(manager);
        AlterTableCommand command = new AlterTableCommand(new TableNameInfo("internal", "db", "t"),
                List.of(new ModifyTablePropertiesOp(Map.of("changelog.enable", "true"))));
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                MockedStatic<ConnectContext> mockedContext = Mockito.mockStatic(ConnectContext.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            mockedContext.when(ConnectContext::get).thenReturn(ctx);
            AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> command.run(ctx, null));
            Assertions.assertEquals(ErrorCode.ERR_TABLEACCESS_DENIED_ERROR, error.getMysqlErrorCode());
        }
        Mockito.verify(manager).checkTblPriv(ctx, "internal", "db", "t", PrivPredicate.ALTER);
        Mockito.verify(env, Mockito.never()).getCatalogMgr();
    }

    @Test
    void featureFlagAndCloud() {
        boolean enabled = Config.enable_feature_changelog;
        try (MockedStatic<Config> config = Mockito.mockStatic(Config.class)) {
            Config.enable_feature_changelog = false;
            Assertions.assertThrows(DdlException.class, ChangelogAlterPlan::checkFeatureEnabled);
            Config.enable_feature_changelog = true;
            Assertions.assertDoesNotThrow(ChangelogAlterPlan::checkFeatureEnabled);
            config.when(Config::isCloudMode).thenReturn(true);
            Assertions.assertThrows(AnalysisException.class, ChangelogAlterPlan::checkCluster);
        } finally {
            Config.enable_feature_changelog = enabled;
        }
    }

    @Test
    void allNodesMustBeCapable() throws AnalysisException {
        Env env = Mockito.mock(Env.class);
        SystemInfoService info = Mockito.mock(SystemInfoService.class);
        Frontend fe = Mockito.mock(Frontend.class);
        Backend be = Mockito.mock(Backend.class);
        Mockito.when(env.getFrontends(null)).thenReturn(List.of(fe));
        Mockito.when(info.getAllBackendsByAllCluster()).thenReturn(ImmutableMap.of(1L, be));
        try (MockedStatic<Env> mocked = Mockito.mockStatic(Env.class)) {
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            mocked.when(Env::getCurrentSystemInfo).thenReturn(info);
            assertMissing("on FE");
            Mockito.when(fe.supportsOnlineChangelog()).thenReturn(true);
            assertMissing("on BE");
            Mockito.when(be.supportsOnlineChangelog()).thenReturn(true);
            ChangelogAlterPlan.checkCluster();
            Mockito.when(env.getFrontends(null)).thenReturn(List.of(fe, new Frontend()));
            assertMissing("on FE");
            Mockito.when(env.getFrontends(null)).thenReturn(List.of(fe));
            Mockito.when(info.getAllBackendsByAllCluster()).thenReturn(ImmutableMap.of());
            assertMissing("without both");
        }
    }

    private void assertMissing(String reason) {
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, ChangelogAlterPlan::checkCluster);
        Assertions.assertTrue(error.getMessage().contains(reason), error.getMessage());
    }

    @Test
    void recordingReaderRequiresBothCapabilitiesOnOneLiveBackendProcess() {
        Backend be = new Backend(1, "127.0.0.1", 9050);
        long now = System.currentTimeMillis();
        BackendHbResponse response = new BackendHbResponse(1, 9060, 8040, 8060, now, 11, "new", "mix",
                0, 0, false, 0);
        response.setRecordingSnapshotSupported(true);
        be.handleHbResponse(response, false);
        Assertions.assertFalse(be.supportsRecordingSnapshot());
        response.setOnlineChangelogSupported(true);
        be.handleHbResponse(response, false);
        Assertions.assertTrue(be.supportsRecordingSnapshot());
        be.handleHbResponse(response, true);
        Assertions.assertFalse(be.supportsRecordingSnapshot());
        be.handleHbResponse(response, false);
        Assertions.assertTrue(be.supportsRecordingSnapshot());
        BackendHbResponse old = new BackendHbResponse(1, 9060, 8040, 8060, now, 12, "old", "mix",
                0, 0, false, 0);
        old.setOnlineChangelogSupported(true);
        be.handleHbResponse(old, false);
        Assertions.assertTrue(be.supportsOnlineChangelog());
        Assertions.assertFalse(be.supportsRecordingSnapshot());
        old.setRecordingSnapshotSupported(true);
        be.handleHbResponse(old, false);
        Assertions.assertTrue(be.supportsRecordingSnapshot());
        be.handleHbResponse(new BackendHbResponse(1, "127.0.0.1", now, "lost"), false);
        Assertions.assertFalse(be.supportsRecordingSnapshot());
    }

    @Test
    void recordingReaderRejectsStaleOrUnidentifiedHeartbeats() {
        long now = System.currentTimeMillis();
        long stale = now - 3_000L * Config.heartbeat_interval_second - 1;
        for (long start : new long[] {0, 11}) {
            Backend be = new Backend(1, "127.0.0.1", 9050);
            BackendHbResponse response = new BackendHbResponse(1, 9060, 8040, 8060, start == 0 ? now : stale,
                    start, "new", "mix", 0, 0, false, 0);
            response.setOnlineChangelogSupported(true);
            response.setRecordingSnapshotSupported(true);
            be.handleHbResponse(response, false);
            Assertions.assertFalse(be.supportsRecordingSnapshot());
        }
    }

    @Test
    void leaderMustReceiveFreshCapabilities() {
        Frontend fe = new Frontend();
        fe.setIsAlive(true);
        Backend be = new Backend(1, "127.0.0.1", 9050);
        long now = System.currentTimeMillis();
        long stale = now - 3_000L * Config.heartbeat_interval_second - 1;
        for (long at : new long[] {stale, now}) {
            FrontendHbResponse f = new FrontendHbResponse("fe", 9030, 9020, 0, 1, at, "new", 1, List.of(), 1, "");
            BackendHbResponse b = new BackendHbResponse(1, 9060, 8040, 8060, at, 1, "new", "mix", 0, 0, false, 0);
            fe.handleHbResponse(f, false);
            be.handleHbResponse(b, false);
            Assertions.assertFalse(fe.supportsOnlineChangelog());
            Assertions.assertFalse(be.supportsOnlineChangelog());
            f.setOnlineChangelogSupported(true);
            b.setOnlineChangelogSupported(true);
            fe.handleHbResponse(f, false);
            be.handleHbResponse(b, false);
            Assertions.assertEquals(at == now, fe.supportsOnlineChangelog());
            Assertions.assertEquals(at == now, be.supportsOnlineChangelog());
            f.setOnlineChangelogSupported(false);
            b.setOnlineChangelogSupported(false);
            fe.handleHbResponse(f, false);
            be.handleHbResponse(b, false);
            Assertions.assertFalse(fe.supportsOnlineChangelog());
            Assertions.assertFalse(be.supportsOnlineChangelog());
            f.setOnlineChangelogSupported(true);
            b.setOnlineChangelogSupported(true);
            fe.handleHbResponse(f, false);
            be.handleHbResponse(b, false);
            fe.handleHbResponse(f, true);
            be.handleHbResponse(b, true);
            Assertions.assertFalse(fe.supportsOnlineChangelog());
            Assertions.assertFalse(be.supportsOnlineChangelog());
        }
    }
}

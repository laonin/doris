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

import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.system.Backend;
import org.apache.doris.system.Frontend;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

/** Analyze the whole statement without changing the table or consuming the caller's properties. */
final class ChangelogAlterPlan {
    enum Kind {
        UNCHANGED, UPDATE_TTL, ENABLE, DISABLE
    }

    private final Kind kind;
    private final ChangelogConfig target;

    private ChangelogAlterPlan(Kind kind, ChangelogConfig target) {
        this.kind = kind;
        this.target = target;
    }

    Kind getKind() {
        return kind;
    }

    ChangelogConfig getTarget() {
        return new ChangelogConfig(target);
    }

    // Keep the existing ALTER diagnostic and add the specific reason the switch was rejected.
    DdlException switchError(String reason) {
        return new DdlException("not support change " + PropertyAnalyzer.PROPERTIES_CHANGELOG_ENABLE
                + " from " + !target.isEnable() + " to " + target.isEnable() + ": " + reason);
    }

    static void checkFeatureEnabled() throws DdlException {
        if (!Config.enable_feature_changelog) {
            throw new DdlException("Changelog feature is not enabled");
        }
    }

    static void checkCluster() throws AnalysisException {
        if (Config.isCloudMode()) {
            throw new AnalysisException("Online changelog switching is not supported in cloud mode");
        }
        Collection<Frontend> frontends = Env.getCurrentEnv().getFrontends(null);
        Collection<Backend> backends = Env.getCurrentSystemInfo().getAllBackendsByAllCluster().values();
        if (frontends.isEmpty() || backends.isEmpty()) {
            throw new AnalysisException("Cannot verify online changelog capabilities without both FE and BE nodes");
        }
        for (Frontend fe : frontends) {
            if (!fe.supportsOnlineChangelog()) {
                throw new AnalysisException("Missing online changelog capability on FE " + fe.getNodeName());
            }
        }
        for (Backend be : backends) {
            if (!be.supportsOnlineChangelog()) {
                throw new AnalysisException("Missing online changelog capability on BE " + be.getId());
            }
        }
    }

    // Caller holds the table read lock. Recheck before publishing a structural change.
    void validateTable(Database db, OlapTable table) throws AnalysisException {
        if (kind != Kind.ENABLE && kind != Kind.DISABLE) {
            return;
        }
        if (table.isLegacyChangelog()) {
            throw new AnalysisException(table.getLegacyChangelogMessage());
        }
        if (table.isTemporary()) {
            throw new AnalysisException("Cannot switch changelog on a temporary table");
        }
        if (table.getState() != OlapTable.OlapTableState.NORMAL || !table.getAllTempPartitions().isEmpty()) {
            throw new AnalysisException("Cannot switch changelog during another schema or partition change");
        }
        if (kind == Kind.DISABLE) {
            return;
        }
        if (db.getBinlogConfig().isEnableForCCR() || table.getBinlogConfig().isEnableForCCR()) {
            throw new AnalysisException("Cannot enable changelog when database or table CCR binlog is enabled");
        }
        if (!table.getEnableLightSchemaChange()) {
            throw new AnalysisException("Online changelog activation requires light_schema_change");
        }
        if (table.getIndexIdToMeta().size() > 1) {
            throw new AnalysisException("Online changelog activation does not support rollup indexes");
        }
        target.validateSchema(table.getKeysType(), table.getEnableUniqueKeyMergeOnWrite(),
                table.isUniqKeyMergeOnWriteWithClusterKeys(), table.getBaseSchema(true));
    }

    static ChangelogAlterPlan analyze(String tableName, ChangelogConfig current, Map<String, String> properties)
            throws AnalysisException {
        Map<String, String> remaining = new HashMap<>(properties);
        Map<String, String> values = PropertyAnalyzer.analyzeChangelogConfig(remaining);
        if (!remaining.isEmpty()) {
            throw new AnalysisException("Cannot combine changelog changes with other table properties");
        }
        boolean setTtl = values.containsKey(PropertyAnalyzer.PROPERTIES_CHANGELOG_TTL_SECONDS);
        ChangelogConfig target = new ChangelogConfig(current);
        target.mergeFromProperties(values);
        if (!target.isEnable()) {
            if (setTtl) {
                throw new AnalysisException(PropertyAnalyzer.PROPERTIES_CHANGELOG_TTL_SECONDS
                        + " can not be set because changelog is not enabled for table: " + tableName);
            }
            if (current.isEnable()) {
                if (values.size() != 1) {
                    throw new AnalysisException("Disable changelog separately from other changes");
                }
                return new ChangelogAlterPlan(Kind.DISABLE, target);
            }
        } else if (!current.isEnable()) {
            target.applyExplicitTtl(target.getTtlSeconds());
            return new ChangelogAlterPlan(Kind.ENABLE, target);
        }
        // For the current recording period only retention is mutable. Even an equal TTL
        // must reach the publisher to repair an earlier partially successful fan-out.
        target = new ChangelogConfig(current);
        target.alterFromProperties(values);
        return new ChangelogAlterPlan(setTtl ? Kind.UPDATE_TTL : Kind.UNCHANGED, target);
    }
}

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

import org.apache.doris.alter.ChangelogAlterPlan.Kind;
import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.util.PropertyAnalyzer;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Map;

class ChangelogAlterPlanTest {
    private static final String ENABLE = PropertyAnalyzer.PROPERTIES_CHANGELOG_ENABLE;
    private static final String HISTORY = PropertyAnalyzer.PROPERTIES_CHANGELOG_NEED_HISTORICAL_VALUE;
    private static final String TTL = PropertyAnalyzer.PROPERTIES_CHANGELOG_TTL_SECONDS;
    private final ChangelogConfig off = new ChangelogConfig();
    private final ChangelogConfig on = new ChangelogConfig(true, 600, true);

    @Test
    void enableAndRetry() throws AnalysisException {
        Map<String, String> properties = Map.of(ENABLE, "TrUe", HISTORY, "TRUE", TTL, "604800");
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", off, properties);
        Assertions.assertEquals(Kind.ENABLE, plan.getKind());
        Assertions.assertEquals(new ChangelogConfig(true, 604800, true), plan.getTarget());
        Assertions.assertEquals(new ChangelogConfig(), off);
        Assertions.assertEquals(Kind.UPDATE_TTL,
                ChangelogAlterPlan.analyze("t", plan.getTarget(), properties).getKind());
        Assertions.assertEquals(Kind.UNCHANGED,
                ChangelogAlterPlan.analyze("t", on, Map.of(ENABLE, "true", HISTORY, "true")).getKind());
        Assertions.assertEquals(ChangelogConfig.TTL_SECONDS,
                ChangelogAlterPlan.analyze("t", off, Map.of(ENABLE, "true")).getTarget().getTtlSeconds());
    }

    @Test
    void disableAndRetry() throws AnalysisException {
        ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", on, Map.of(ENABLE, "false"));
        Assertions.assertEquals(Kind.DISABLE, plan.getKind());
        Assertions.assertFalse(plan.getTarget().isEnable());
        Assertions.assertTrue(on.isEnable());
        Assertions.assertEquals(Kind.UNCHANGED,
                ChangelogAlterPlan.analyze("t", off, Map.of(ENABLE, "false")).getKind());
    }

    @Test
    void retentionAndGenerationAreIndependent() throws AnalysisException {
        on.setConfigVersion(8);
        for (long ttl : new long[] {1, 600, Long.MAX_VALUE}) {
            ChangelogAlterPlan plan = ChangelogAlterPlan.analyze("t", on, Map.of(TTL, Long.toString(ttl)));
            Assertions.assertEquals(Kind.UPDATE_TTL, plan.getKind());
            Assertions.assertEquals(ttl, plan.getTarget().getTtlSeconds());
            plan.getTarget().setConfigVersion(9);
            Assertions.assertEquals(8, plan.getTarget().getConfigVersion());
            Assertions.assertEquals(600, on.getTtlSeconds());
        }
    }

    @Test
    void rejectMalformedOrAmbiguousChanges() {
        for (String ttl : new String[] {"", "-1", "0", "1.5", "9223372036854775808"}) {
            reject(off, Map.of(ENABLE, "true", TTL, ttl));
            reject(on, Map.of(TTL, ttl));
        }
        reject(off, Map.of(ENABLE, "1"));
        reject(off, Map.of(ENABLE, "true", HISTORY, "yes"));
        reject(off, Map.of(ENABLE, "true", "replication_num", "2"));
        reject(off, Map.of("changelog.unknown", "true"));
        reject(off, Map.of(TTL, "1"));
        reject(off, Map.of(HISTORY, "true"));
        reject(on, Map.of(ENABLE, "false", TTL, "1"));
        reject(on, Map.of(ENABLE, "false", HISTORY, "true"));
        reject(on, Map.of(HISTORY, "false"));
    }

    private void reject(ChangelogConfig current, Map<String, String> properties) {
        ChangelogConfig original = new ChangelogConfig(current);
        Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogAlterPlan.analyze("t", current, properties));
        Assertions.assertEquals(original, current);
    }
}

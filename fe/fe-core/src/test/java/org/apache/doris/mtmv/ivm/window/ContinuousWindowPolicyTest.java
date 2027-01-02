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

import org.apache.doris.nereids.exceptions.AnalysisException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

class ContinuousWindowPolicyTest {
    static Map<String, String> options() {
        return new HashMap<>(Map.ofEntries(
                Map.entry("ivm_window.enabled", "true"),
                Map.entry("ivm_window.type", "HOP"),
                Map.entry("ivm_window.event_time_column", "event_time"),
                Map.entry("ivm_window.time_zone", "UTC"),
                Map.entry("ivm_window.width_ms", "300000"),
                Map.entry("ivm_window.slide_ms", "60000"),
                Map.entry("ivm_window.max_overlap", "5"),
                Map.entry("ivm_window.disorder_ms", "0"),
                Map.entry("ivm_window.max_future_ms", "300000"),
                Map.entry("ivm_window.idle_ms", "600000"),
                Map.entry("ivm_window.grace_ms", "120000"),
                Map.entry("ivm_window.max_batch_wait_ms", "50"),
                Map.entry("ivm_window.max_batch_images", "10000"),
                Map.entry("ivm_window.max_batch_bytes", "1048576"),
                Map.entry("ivm_window.max_state_keys", "100000")));
    }

    @Test
    void disabledByDefault() {
        Assertions.assertTrue(ContinuousWindowPolicy.fromProperties(null).isEmpty());
        Assertions.assertTrue(ContinuousWindowPolicy.fromProperties(Map.of("replication_num", "1")).isEmpty());
        Map<String, String> properties = new HashMap<>(
                Map.of("ivm_window.enabled", "false", "replication_num", "1"));
        Assertions.assertTrue(ContinuousWindowPolicy.fromProperties(properties).isEmpty());
        Assertions.assertTrue(ContinuousWindowPolicy.extractFromCreateProperties(properties).isEmpty());
        Assertions.assertEquals(Map.of("replication_num", "1"), properties);
    }

    @Test
    void acceptsExplicitTumbleAndHop() {
        Map<String, String> properties = options();
        ContinuousWindowPolicy hop = ContinuousWindowPolicy.fromProperties(properties).orElseThrow();
        Assertions.assertEquals(ContinuousWindowPolicy.Kind.HOP, hop.kind());
        Assertions.assertEquals(new WindowSpec(300000, 60000, 5), hop.window());
        Assertions.assertEquals(new EventTimePolicy(0, 300000, 600000, 120000), hop.eventTime());
        Assertions.assertEquals(100000, hop.maxStateKeys());

        properties.put("ivm_window.type", "tumble");
        properties.put("ivm_window.slide_ms", "300000");
        ContinuousWindowPolicy tumble = ContinuousWindowPolicy.fromProperties(properties).orElseThrow();
        Assertions.assertEquals(ContinuousWindowPolicy.Kind.TUMBLE, tumble.kind());
        Assertions.assertEquals(300000, tumble.window().slideMillis());
    }

    @Test
    void canonicalizesWindowValuesAndRejectsCaseAliasesOfTheSameKey() {
        Map<String, String> properties = options();
        properties.remove("ivm_window.enabled");
        properties.put("IVM_WINDOW.ENABLED", " TRUE ");
        properties.put("ivm_window.type", " hop ");
        properties.put("ivm_window.time_zone", "+00:00");
        properties.put("ivm_window.slide_ms", "060000");
        properties.put("replication_num", "1");
        ContinuousWindowPolicy policy = ContinuousWindowPolicy.fromProperties(properties).orElseThrow();
        Assertions.assertEquals(options(), policy.toProperties());
        Assertions.assertEquals(" TRUE ", properties.get("IVM_WINDOW.ENABLED"));
        Assertions.assertEquals(policy, ContinuousWindowPolicy.fromProperties(policy.toProperties()).orElseThrow());

        properties.put("ivm_window.enabled", "true");
        Assertions.assertThrows(AnalysisException.class,
                () -> ContinuousWindowPolicy.extractFromCreateProperties(properties));
        Assertions.assertEquals("true", properties.remove("ivm_window.enabled"));
        Assertions.assertEquals(policy, ContinuousWindowPolicy.extractFromCreateProperties(properties).orElseThrow());
        Assertions.assertEquals(Map.of("replication_num", "1"), properties);
    }

    @Test
    void requiresEveryPolicySetting() {
        for (String key : options().keySet()) {
            Map<String, String> incomplete = options();
            incomplete.remove(key);
            assertRejected(incomplete, key);
        }
        Map<String, String> disabled = options();
        disabled.put("ivm_window.enabled", "false");
        assertRejected(disabled, "ivm_window.enabled");
    }

    @Test
    void rejectsUnknownAndInvalidSettings() {
        assertInvalid("unknown", "1", "Unknown continuous window property");
        assertInvalid("enabled", "yes", "ivm_window.enabled");
        assertInvalid("type", "SESSION", "ivm_window.type");
        assertInvalid("type", "TUMBLE", "TUMBLE requires");
        assertInvalid("time_zone", "Asia/Taipei", "explicit UTC");
        assertInvalid("slide_ms", "0", "ivm_window.slide_ms");
        assertInvalid("slide_ms", "120000", "multiple of slide");
        assertInvalid("max_overlap", "4", "overlap exceeds");
        assertInvalid("max_overlap", "2147483648", "ivm_window.max_overlap");
        assertInvalid("width_ms", "9223372036854775808", "ivm_window.width_ms");
        assertInvalid("disorder_ms", "-1", "ivm_window.disorder_ms");
        assertInvalid("max_future_ms", "-1", "ivm_window.max_future_ms");
        assertInvalid("idle_ms", "0", "ivm_window.idle_ms");
        assertInvalid("grace_ms", "-1", "ivm_window.grace_ms");
        assertInvalid("max_batch_wait_ms", "0", "ivm_window.max_batch_wait_ms");
        assertInvalid("max_batch_images", "0", "ivm_window.max_batch_images");
        assertInvalid("max_batch_bytes", "0", "ivm_window.max_batch_bytes");
        assertInvalid("max_state_keys", "0", "ivm_window.max_state_keys");
    }

    private static void assertInvalid(String key, String value, String message) {
        Map<String, String> properties = options();
        properties.put("ivm_window." + key, value);
        assertRejected(properties, message);
    }

    private static void assertRejected(Map<String, String> properties, String message) {
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> ContinuousWindowPolicy.fromProperties(properties));
        Assertions.assertTrue(error.getMessage().contains(message), error::getMessage);
    }
}

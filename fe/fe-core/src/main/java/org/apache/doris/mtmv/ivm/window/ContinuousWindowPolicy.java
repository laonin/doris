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

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Explicit CREATE-time settings. These are fixed for a window view generation. */
public record ContinuousWindowPolicy(Kind kind, String eventTimeColumn, String timeZone,
        WindowSpec window, EventTimePolicy eventTime, long maxBatchWaitMillis,
        long maxBatchImages, long maxBatchBytes, long maxStateKeys) {
    private static final String PREFIX = "ivm_window.";
    private static final String ENABLED = "enabled";
    private static final Set<String> KEYS = Set.of(ENABLED, "type", "event_time_column", "time_zone",
            "width_ms", "slide_ms", "max_overlap", "disorder_ms", "max_future_ms", "idle_ms", "grace_ms",
            "max_batch_wait_ms", "max_batch_images", "max_batch_bytes", "max_state_keys");

    public enum Kind {
        TUMBLE, HOP
    }

    /** Whether this key belongs to the CREATE-only continuous window namespace. */
    public static boolean isWindowProperty(String key) {
        return key.regionMatches(true, 0, PREFIX, 0, PREFIX.length());
    }

    /** Parse the reserved namespace while leaving other CREATE properties to the existing analyzer. */
    public static Optional<ContinuousWindowPolicy> fromProperties(Map<String, String> properties) {
        Map<String, String> windowProperties = new HashMap<>();
        if (properties != null) {
            properties.forEach((key, value) -> {
                String normalized = key.toLowerCase(Locale.ROOT);
                if (normalized.startsWith(PREFIX)) {
                    if (!KEYS.contains(normalized.substring(PREFIX.length()))) {
                        throw new AnalysisException("Unknown continuous window property " + key);
                    }
                    if (windowProperties.containsKey(normalized)) {
                        throw new AnalysisException("Duplicate continuous window property " + normalized);
                    }
                    windowProperties.put(normalized, value);
                }
            });
        }
        if (windowProperties.isEmpty()) {
            return Optional.empty();
        }
        String enabled = require(windowProperties, ENABLED).trim();
        if ("false".equalsIgnoreCase(enabled) && windowProperties.size() == 1) {
            return Optional.empty();
        }
        if (!"true".equalsIgnoreCase(enabled)) {
            throw new AnalysisException(PREFIX + ENABLED + " must be true to set continuous window policy"
                    + " (false is allowed by itself)");
        }

        Kind kind;
        try {
            kind = Kind.valueOf(require(windowProperties, "type").trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new AnalysisException(PREFIX + "type must be TUMBLE or HOP", e);
        }
        String column = require(windowProperties, "event_time_column");
        String zone = require(windowProperties, "time_zone").trim();
        long width = readLong(windowProperties, "width_ms", 1, Long.MAX_VALUE);
        long slide = readLong(windowProperties, "slide_ms", 1, Long.MAX_VALUE);
        int maxOverlap = (int) readLong(windowProperties, "max_overlap", 1, Integer.MAX_VALUE);
        if (kind == Kind.TUMBLE && width != slide) {
            throw new AnalysisException("TUMBLE requires ivm_window.width_ms = ivm_window.slide_ms");
        }
        WindowSpec window;
        try {
            EventTimePolicy.validateColumn(false, true, 3, zone);
            window = new WindowSpec(width, slide, maxOverlap);
        } catch (IllegalArgumentException e) {
            throw new AnalysisException("Invalid ivm_window policy: " + e.getMessage(), e);
        }
        EventTimePolicy eventTime = new EventTimePolicy(
                readLong(windowProperties, "disorder_ms", 0, Long.MAX_VALUE),
                readLong(windowProperties, "max_future_ms", 0, Long.MAX_VALUE),
                readLong(windowProperties, "idle_ms", 1, Long.MAX_VALUE),
                readLong(windowProperties, "grace_ms", 0, Long.MAX_VALUE));
        return Optional.of(new ContinuousWindowPolicy(kind, column, "UTC", window, eventTime,
                readLong(windowProperties, "max_batch_wait_ms", 1, Long.MAX_VALUE),
                readLong(windowProperties, "max_batch_images", 1, Long.MAX_VALUE),
                readLong(windowProperties, "max_batch_bytes", 1, Long.MAX_VALUE),
                readLong(windowProperties, "max_state_keys", 1, Long.MAX_VALUE)));
    }

    /** Consumes the reserved namespace only after validation, leaving all table properties intact. */
    public static Optional<ContinuousWindowPolicy> extractFromCreateProperties(Map<String, String> properties) {
        Optional<ContinuousWindowPolicy> policy = fromProperties(properties);
        if (properties != null) {
            properties.keySet().removeIf(ContinuousWindowPolicy::isWindowProperty);
        }
        return policy;
    }

    /** Canonical metadata values for an enabled policy. */
    public Map<String, String> toProperties() {
        return Map.ofEntries(
                Map.entry(PREFIX + ENABLED, "true"),
                Map.entry(PREFIX + "type", kind.name()),
                Map.entry(PREFIX + "event_time_column", eventTimeColumn),
                Map.entry(PREFIX + "time_zone", timeZone),
                Map.entry(PREFIX + "width_ms", Long.toString(window.widthMillis())),
                Map.entry(PREFIX + "slide_ms", Long.toString(window.slideMillis())),
                Map.entry(PREFIX + "max_overlap", Integer.toString(window.maxOverlap())),
                Map.entry(PREFIX + "disorder_ms", Long.toString(eventTime.disorderMillis())),
                Map.entry(PREFIX + "max_future_ms", Long.toString(eventTime.maxFutureMillis())),
                Map.entry(PREFIX + "idle_ms", Long.toString(eventTime.idleMillis())),
                Map.entry(PREFIX + "grace_ms", Long.toString(eventTime.graceMillis())),
                Map.entry(PREFIX + "max_batch_wait_ms", Long.toString(maxBatchWaitMillis)),
                Map.entry(PREFIX + "max_batch_images", Long.toString(maxBatchImages)),
                Map.entry(PREFIX + "max_batch_bytes", Long.toString(maxBatchBytes)),
                Map.entry(PREFIX + "max_state_keys", Long.toString(maxStateKeys)));
    }

    public TransactionBatchLimit batchLimit() {
        return new TransactionBatchLimit(maxBatchWaitMillis, maxBatchImages, maxBatchBytes);
    }

    private static String require(Map<String, String> properties, String key) {
        String value = properties.get(PREFIX + key);
        if (value == null || value.isBlank()) {
            throw new AnalysisException("Continuous window policy requires " + PREFIX + key);
        }
        return value;
    }

    private static long readLong(Map<String, String> properties, String key, long min, long max) {
        long value;
        try {
            value = Long.parseLong(require(properties, key).trim());
        } catch (NumberFormatException e) {
            throw new AnalysisException(PREFIX + key + " must be an integer in [" + min + ", " + max + "]", e);
        }
        if (value < min || value > max) {
            throw new AnalysisException(PREFIX + key + " must be an integer in [" + min + ", " + max + "]");
        }
        return value;
    }
}

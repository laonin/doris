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

    /** Parse the reserved namespace while leaving other CREATE properties to the existing analyzer. */
    public static Optional<ContinuousWindowPolicy> fromProperties(Map<String, String> properties) {
        if (properties == null) {
            return Optional.empty();
        }
        int windowKeys = 0;
        for (String key : properties.keySet()) {
            if (key.startsWith(PREFIX)) {
                if (!KEYS.contains(key.substring(PREFIX.length()))) {
                    throw new AnalysisException("Unknown continuous window property " + key);
                }
                windowKeys++;
            }
        }
        if (windowKeys == 0) {
            return Optional.empty();
        }
        String enabled = require(properties, ENABLED);
        if ("false".equalsIgnoreCase(enabled) && windowKeys == 1) {
            return Optional.empty();
        }
        if (!"true".equalsIgnoreCase(enabled)) {
            throw new AnalysisException(PREFIX + ENABLED + " must be true to set continuous window policy"
                    + " (false is allowed by itself)");
        }

        Kind kind;
        try {
            kind = Kind.valueOf(require(properties, "type").toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new AnalysisException(PREFIX + "type must be TUMBLE or HOP", e);
        }
        String column = require(properties, "event_time_column");
        String zone = require(properties, "time_zone");
        long width = readLong(properties, "width_ms", 1, Long.MAX_VALUE);
        long slide = readLong(properties, "slide_ms", 1, Long.MAX_VALUE);
        int maxOverlap = (int) readLong(properties, "max_overlap", 1, Integer.MAX_VALUE);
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
                readLong(properties, "disorder_ms", 0, Long.MAX_VALUE),
                readLong(properties, "max_future_ms", 0, Long.MAX_VALUE),
                readLong(properties, "idle_ms", 1, Long.MAX_VALUE),
                readLong(properties, "grace_ms", 0, Long.MAX_VALUE));
        return Optional.of(new ContinuousWindowPolicy(kind, column, zone, window, eventTime,
                readLong(properties, "max_batch_wait_ms", 1, Long.MAX_VALUE),
                readLong(properties, "max_batch_images", 1, Long.MAX_VALUE),
                readLong(properties, "max_batch_bytes", 1, Long.MAX_VALUE),
                readLong(properties, "max_state_keys", 1, Long.MAX_VALUE)));
    }

    /** Explicit false is consumed at CREATE time without persisting any new MV properties. */
    public static void removeDisabledOptIn(Map<String, String> properties) {
        if (properties != null && "false".equalsIgnoreCase(properties.get(PREFIX + ENABLED))) {
            properties.remove(PREFIX + ENABLED);
        }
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
            value = Long.parseLong(require(properties, key));
        } catch (NumberFormatException e) {
            throw new AnalysisException(PREFIX + key + " must be an integer in [" + min + ", " + max + "]", e);
        }
        if (value < min || value > max) {
            throw new AnalysisException(PREFIX + key + " must be an integer in [" + min + ", " + max + "]");
        }
        return value;
    }
}

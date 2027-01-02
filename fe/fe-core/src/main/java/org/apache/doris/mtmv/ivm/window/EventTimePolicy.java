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

import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;

/** Event-time calculations use persisted transaction time and never consult the JVM clock. */
public record EventTimePolicy(
        long disorderMillis,
        long maxFutureMillis,
        long idleMillis,
        long graceMillis) {

    private static final Set<String> EXPLICIT_UTC_ZONES = Set.of("UTC", "Z", "+00:00");

    /** State at the start of a source transaction. */
    public enum Phase {
        PROVISIONAL,
        CORRECTABLE,
        FINAL
    }

    public EventTimePolicy {
        if (disorderMillis < 0 || maxFutureMillis < 0 || idleMillis <= 0 || graceMillis < 0) {
            throw new IllegalArgumentException("Invalid policy bounds");
        }
    }

    public static void validateColumn(boolean nullable, boolean dateTimeV2, int scale, String zone) {
        if (nullable) {
            throw new IllegalArgumentException("Event-time column must be non-nullable");
        }
        if (!dateTimeV2 || scale != 3) {
            throw new IllegalArgumentException("Event-time column must be DATETIMEV2(3)");
        }
        if (zone == null || !EXPLICIT_UTC_ZONES.contains(zone)) {
            throw new IllegalArgumentException("Event-time column requires explicit UTC zone");
        }
    }

    public void validateEvent(long eventMillis, long persistedCommitMillis) {
        // A positive distance can span the full unsigned long range.
        if (eventMillis > persistedCommitMillis
                && Long.compareUnsigned(eventMillis - persistedCommitMillis, maxFutureMillis) > 0) {
            throw new IllegalArgumentException("Event time exceeds max future bound");
        }
    }

    public long candidateWatermark(long maxEventMillis) {
        return maxEventMillis < Long.MIN_VALUE + disorderMillis
                ? Long.MIN_VALUE
                : maxEventMillis - disorderMillis;
    }

    public boolean isIdle(long elapsedMillis, boolean caughtUp) {
        if (elapsedMillis < 0) {
            throw new IllegalArgumentException("elapsedMillis must be non-negative");
        }
        return caughtUp && elapsedMillis >= idleMillis;
    }

    public Phase phase(OptionalLong watermark, long endMillis) {
        Objects.requireNonNull(watermark, "watermark");
        if (watermark.isEmpty()) {
            return Phase.PROVISIONAL;
        }
        long w = watermark.getAsLong();
        if (w < endMillis) {
            return Phase.PROVISIONAL;
        }
        return Long.compareUnsigned(w - endMillis, graceMillis) >= 0
                ? Phase.FINAL
                : Phase.CORRECTABLE;
    }
}

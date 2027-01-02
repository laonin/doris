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

import org.apache.doris.mtmv.ivm.window.WindowSnapshotOracle.Interval;
import org.apache.doris.mtmv.ivm.window.WindowSnapshotOracle.Row;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

class WindowSpecTest {
    @Test
    void assignsEachTumblingEventExactlyOnceAcrossUtcMidnight() {
        long midnight = Instant.parse("2026-01-02T00:00:00Z").toEpochMilli();
        long width = 300_000;
        WindowSpec spec = new WindowSpec(width, width, 1);
        List<Interval> intervals = List.of(
                new Interval(midnight - width, midnight), new Interval(midnight, midnight + width));
        assertMatchesOracle(spec, intervals, midnight - width, midnight - 1, midnight, midnight + width - 1);
    }

    @Test
    void floorsNegativeEventsToThePreviousBoundary() {
        WindowSpec spec = new WindowSpec(300_000, 300_000, 1);
        List<Interval> intervals = List.of(
                new Interval(-600_000, -300_000), new Interval(-300_000, 0), new Interval(0, 300_000));
        assertMatchesOracle(spec, intervals, -300_001, -300_000, -1, 0);
        Assertions.assertEquals(List.of(-300_000L), spec.windowStarts(-1));
    }

    @Test
    void rejectsInvalidTumbleAndUnrepresentableBoundaries() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> new WindowSpec(0, 1, 1));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new WindowSpec(1, 0, 1));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new WindowSpec(1, 1, 0));
        WindowSpec spec = new WindowSpec(3, 3, 1);
        Assertions.assertThrows(ArithmeticException.class, () -> spec.windowStarts(Long.MIN_VALUE));
        Assertions.assertThrows(ArithmeticException.class, () -> spec.windowStarts(Long.MAX_VALUE));
        WindowSpec oneMillis = new WindowSpec(1, 1, 1);
        Assertions.assertEquals(List.of(Long.MIN_VALUE), oneMillis.windowStarts(Long.MIN_VALUE));
        Assertions.assertEquals(List.of(Long.MAX_VALUE - 1), oneMillis.windowStarts(Long.MAX_VALUE - 1));
    }

    private static void assertMatchesOracle(WindowSpec spec, List<Interval> intervals, long... eventTimes) {
        for (long eventMillis : eventTimes) {
            List<Long> expected = WindowSnapshotOracle.recompute(
                            intervals, List.of(new Row<>("group", eventMillis, null)))
                    .keySet().stream()
                    .map(key -> key.interval().startMillis())
                    .sorted()
                    .toList();
            Assertions.assertEquals(spec.widthMillis() / spec.slideMillis(), expected.size());
            Assertions.assertEquals(expected, spec.windowStarts(eventMillis), "event " + eventMillis);
        }
    }
}

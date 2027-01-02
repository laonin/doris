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
import org.apache.doris.mtmv.ivm.window.WindowSnapshotOracle.Key;
import org.apache.doris.mtmv.ivm.window.WindowSnapshotOracle.Result;
import org.apache.doris.mtmv.ivm.window.WindowSnapshotOracle.Row;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;

class WindowSnapshotOracleTest {
    @Test
    void recomputesAcrossUtcMidnightAtFixedWatermark() {
        long watermark = Instant.parse("2026-01-02T00:00:00Z").toEpochMilli();
        Interval previous = new Interval(watermark - 300_000, watermark);
        Interval next = new Interval(watermark, watermark + 300_000);
        Interval empty = new Interval(next.endMillis(), next.endMillis() + 300_000);
        List<Interval> intervals = List.of(previous, next, empty);
        List<Row<String>> rows = List.of(
                new Row<>("orders", previous.startMillis(), new BigDecimal("9007199254740993.01")),
                new Row<>("orders", watermark - 1, new BigDecimal("0.09")),
                new Row<>("orders", watermark, new BigDecimal("-2.15")),
                new Row<>(null, watermark, null));

        // A snapshot includes groups on both sides of the fixed watermark.
        Assertions.assertEquals(Map.of(
                new Key<>("orders", previous), new Result(2, new BigDecimal("9007199254740993.10")),
                new Key<>("orders", next), new Result(1, new BigDecimal("-2.15")),
                new Key<>(null, next), new Result(1, null)),
                WindowSnapshotOracle.recompute(intervals, rows));
    }

    @Test
    void recomputesEarlierWindowsAndDropsRetractedGroups() {
        Interval negative = new Interval(-300_000, 0);
        Interval epoch = new Interval(0, 300_000);
        List<Interval> intervals = List.of(negative, epoch);
        Row<String> removed = new Row<>("a", -1, new BigDecimal("7.00"));
        Row<String> retained = new Row<>("a", 0, null);

        Assertions.assertEquals(Map.of(new Key<>("a", negative), new Result(1, new BigDecimal("7.00")),
                new Key<>("a", epoch), new Result(1, null)),
                WindowSnapshotOracle.recompute(intervals, List.of(removed, retained)));
        Assertions.assertEquals(Map.of(new Key<>("a", epoch), new Result(1, null)),
                WindowSnapshotOracle.recompute(intervals, List.of(retained)));
        Assertions.assertEquals(Map.of(), WindowSnapshotOracle.recompute(intervals, List.<Row<String>>of()));
    }
}

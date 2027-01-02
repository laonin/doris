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

import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Key;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Row;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.State;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Cut;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Image;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Operation;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Partition;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Step;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Transaction;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

class WindowTransactionReplayTest {
    private static final Partition A = new Partition(1, 4);
    private static final Partition B = new Partition(2, 1);
    private static final EventTimePolicy POLICY = new EventTimePolicy(0, 0, 50, 10);
    private static final WindowSpec WINDOW = new WindowSpec(100, 100, 1);
    private static final Cut START = cut(0);

    private static Cut cut(long tso) {
        return new Cut(123, 1, tso);
    }

    private static WatermarkState initial() {
        return WatermarkState.empty().registerPartition(1, 4, 0).registerPartition(2, 1, 0);
    }

    private static Image<Integer> row(Partition partition, long lsn, Operation op, long time, long amount) {
        return new Image<>(partition, lsn, op, new Row<>((int) partition.id(), time, BigDecimal.valueOf(amount)));
    }

    // Two-partition DETAIL trace with normalized TSOs, plus explicit event times for window assignment.
    private static List<Transaction<Integer>> fixture() {
        return List.of(
                new Transaction<>(START, cut(11), 100, Map.of(A, 1, B, 1),
                        List.of(row(A, 1, Operation.INSERT, 50, 10), row(B, 2, Operation.INSERT, 60, 20))),
                new Transaction<>(cut(11), cut(27), 300, Map.of(A, 2, B, 2), List.of(
                        row(A, 3, Operation.UPDATE_AFTER, 110, 11), row(B, 4, Operation.UPDATE_BEFORE, 60, 20),
                        row(B, 4, Operation.UPDATE_AFTER, 140, 22), row(A, 3, Operation.UPDATE_BEFORE, 50, 10))),
                new Transaction<>(cut(27), cut(38), 310, Map.of(A, 1),
                        List.of(row(A, 5, Operation.INSERT, 155, 5))),
                new Transaction<>(cut(38), cut(51), 330, Map.of(A, 1),
                        List.of(row(A, 6, Operation.DELETE, 155, 5))));
    }

    @Test
    void batchShapeAndImageOrderDoNotChangeHistory() {
        List<Transaction<Integer>> input = fixture();
        List<Step<Integer>> combined = WindowTransactionReplay.prepare(START, initial(), POLICY, WINDOW, input);
        List<Step<Integer>> first = WindowTransactionReplay.prepare(START, initial(), POLICY, WINDOW,
                input.subList(0, 2));
        Step<Integer> boundary = first.get(1);
        List<Step<Integer>> suffix = WindowTransactionReplay.prepare(boundary.cut(), boundary.progress(),
                POLICY, WINDOW, input.subList(2, 4));
        Assertions.assertEquals(combined.subList(0, 2), first);
        Assertions.assertEquals(combined.subList(2, 4), suffix);
        Assertions.assertEquals(OptionalLong.of(50), boundary.priorWatermark());
        Assertions.assertEquals(OptionalLong.of(110), boundary.progress().watermarkMillis());
        Assertions.assertEquals(OptionalLong.of(140), suffix.get(1).progress().watermarkMillis());
        Assertions.assertEquals(OptionalLong.of(155), suffix.get(1).progress().partitions().get(1L).maxEventMillis());
        Assertions.assertEquals(EventTimePolicy.Phase.PROVISIONAL, POLICY.phase(boundary.priorWatermark(), 100));
        Assertions.assertEquals(EventTimePolicy.Phase.FINAL, POLICY.phase(suffix.get(0).priorWatermark(), 100));
        Transaction<Integer> update = input.get(1);
        List<Image<Integer>> rows = update.images();
        Transaction<Integer> reordered = new Transaction<>(update.previous(), update.next(), update.referenceMillis(),
                update.expectedImages(), List.of(rows.get(3), rows.get(0), rows.get(2), rows.get(1)));
        Assertions.assertEquals(first, WindowTransactionReplay.prepare(START, initial(), POLICY, WINDOW,
                List.of(input.get(0), reordered)));
    }

    @Test
    void compareEachStepToFullSnapshot() {
        List<Step<Integer>> steps = WindowTransactionReplay.prepare(START, initial(), POLICY, WINDOW, fixture());
        List<WindowSnapshotOracle.Interval> intervals = List.of(new WindowSnapshotOracle.Interval(0, 100),
                new WindowSnapshotOracle.Interval(100, 200));
        List<WindowSnapshotOracle.Row<Integer>> original = List.of(snapshot(1, 50, 10), snapshot(2, 60, 20));
        List<WindowSnapshotOracle.Row<Integer>> updated = List.of(snapshot(1, 110, 11), snapshot(2, 140, 22));
        List<WindowSnapshotOracle.Row<Integer>> extra = List.of(updated.get(0), updated.get(1), snapshot(1, 155, 5));
        List<List<WindowSnapshotOracle.Row<Integer>>> snapshots = List.of(original, updated, extra, updated);
        Map<Key<Integer>, State> results = new HashMap<>();
        for (int i = 0; i < steps.size(); i++) {
            steps.get(i).deltas().forEach((key, delta) ->
                    results.compute(key, (k, prior) -> delta.applyTo(prior, 12, 0).orElse(null)));
            var expected = WindowSnapshotOracle.recompute(intervals, snapshots.get(i));
            Assertions.assertEquals(expected.size(), results.size());
            expected.forEach((key, value) -> {
                State actual = results.get(new Key<>(key.group(), key.interval().startMillis(),
                        key.interval().endMillis()));
                Assertions.assertEquals(value.count(), actual.count());
                Assertions.assertEquals(value.sum(), actual.sum());
            });
        }
    }

    private static WindowSnapshotOracle.Row<Integer> snapshot(int group, long time, long amount) {
        return new WindowSnapshotOracle.Row<>(group, time, BigDecimal.valueOf(amount));
    }

    @Test
    void rejectPartialForeignAndDiscontinuousTransactions() {
        List<Transaction<Integer>> rows = fixture();
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> WindowTransactionReplay.prepare(START, initial(), POLICY, WINDOW, rows.subList(1, 4)));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> WindowTransactionReplay.prepare(START, initial(), POLICY, WINDOW, List.of(rows.get(0), rows.get(0))));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new Transaction<>(START, cut(7), 1,
                Map.of(A, 1, B, 1), List.of(row(A, 1, Operation.INSERT, 0, 4))));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new Transaction<>(
                START, new Cut(123, 2, 7), 1, Map.of(), List.of()));
        Image<Integer> orphan = row(A, 1, Operation.UPDATE_AFTER, 0, 4);
        Image<Integer> replaced = row(new Partition(1, 5), 1, Operation.INSERT, 0, 4);
        for (Image<Integer> invalid : List.of(orphan, replaced)) {
            Transaction<Integer> bad = new Transaction<>(START, cut(7), 1, Map.of(invalid.partition(), 1),
                    List.of(invalid));
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> WindowTransactionReplay.prepare(START, initial(), POLICY, WINDOW, List.of(bad)));
        }
    }
}

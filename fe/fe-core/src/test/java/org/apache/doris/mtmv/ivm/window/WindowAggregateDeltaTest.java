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

import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Change;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Delta;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Key;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Row;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.State;
import org.apache.doris.mtmv.ivm.window.WindowSnapshotOracle.Interval;
import org.apache.doris.mtmv.ivm.window.WindowSnapshotOracle.Result;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;

class WindowAggregateDeltaTest {
    @Test
    void retractsAnOrderThatChangesGroupAndWindow() {
        WindowSpec spec = new WindowSpec(300_000, 300_000, 1);
        List<Interval> intervals = List.of(new Interval(0, 300_000), new Interval(300_000, 600_000));
        Row<String> before = new Row<>("a", 120_000, new BigDecimal("12.30"));
        Row<String> after = new Row<>("b", 360_000, new BigDecimal("15.40"));
        Row<String> retained = new Row<>("a", 0, new BigDecimal("9007199254740993.01"));

        Map<Key<String>, State> state = apply(Map.of(), WindowAggregateDelta.compute(spec,
                List.of(Change.insert(before), Change.insert(retained))));
        assertMatchesOracle(intervals, List.of(before, retained), state);
        Map<Key<String>, State> updated = apply(state, WindowAggregateDelta.compute(spec,
                List.of(Change.update(before, after))));
        assertMatchesOracle(intervals, List.of(after, retained), updated);
        Assertions.assertEquals(new State(1, 1, retained.amount()), updated.get(new Key<>("a", 0, 300_000)));
    }

    @Test
    void combinesRetractionAndInsertionInFourSharedHopWindows() {
        WindowSpec spec = new WindowSpec(300_000, 60_000, 5);
        List<Interval> intervals = LongStream.rangeClosed(0, 7)
                .mapToObj(minute -> new Interval(minute * 60_000, minute * 60_000 + 300_000))
                .toList();
        Row<String> before = new Row<>("a", 300_000, new BigDecimal("4.00"));
        Row<String> after = new Row<>("a", 360_000, new BigDecimal("6.00"));
        Map<Key<String>, State> state = apply(Map.of(),
                WindowAggregateDelta.compute(spec, List.of(Change.insert(before))));
        assertMatchesOracle(intervals, List.of(before), state);

        Map<Key<String>, Delta> delta = WindowAggregateDelta.compute(spec, List.of(Change.update(before, after)));
        Assertions.assertEquals(6, delta.size());
        for (long start = 120_000; start <= 300_000; start += 60_000) {
            Assertions.assertEquals(new Delta(0, 0, new BigDecimal("2.00")),
                    delta.get(new Key<>("a", start, start + 300_000)));
        }
        Map<Key<String>, State> updated = apply(state, delta);
        assertMatchesOracle(intervals, List.of(after), updated);
        Assertions.assertFalse(updated.containsKey(new Key<>("a", 60_000, 360_000)));
    }

    @Test
    void preservesCountForNullAmountAndRemovesTheLastRow() {
        WindowSpec spec = new WindowSpec(10, 10, 1);
        List<Interval> intervals = List.of(new Interval(-10, 0));
        Row<String> emptyAmount = new Row<>(null, -1, null);
        Row<String> amount = new Row<>(null, -2, new BigDecimal("-1.25"));
        Map<Key<String>, State> state = apply(Map.of(), WindowAggregateDelta.compute(spec,
                List.of(Change.insert(emptyAmount), Change.insert(amount))));
        assertMatchesOracle(intervals, List.of(emptyAmount, amount), state);

        Map<Key<String>, State> onlyNull = apply(state,
                WindowAggregateDelta.compute(spec, List.of(Change.delete(amount))));
        assertMatchesOracle(intervals, List.of(emptyAmount), onlyNull);
        Assertions.assertEquals(Map.of(new Key<>(null, -10, 0), new State(1, 0, null)), onlyNull);
        Map<Key<String>, State> removed = apply(onlyNull,
                WindowAggregateDelta.compute(spec, List.of(Change.delete(emptyAmount))));
        assertMatchesOracle(intervals, List.of(), removed);
        Assertions.assertTrue(removed.isEmpty());
    }

    @Test
    void rejectsMissingRequiredImagesAndImpossibleRetractions() {
        Row<String> row = new Row<>("a", 0, new BigDecimal("2.00"));
        Assertions.assertThrows(NullPointerException.class, () -> Change.update(null, row));
        Assertions.assertThrows(NullPointerException.class, () -> Change.update(row, null));
        Assertions.assertThrows(NullPointerException.class, () -> Change.delete(null));
        Assertions.assertThrows(NullPointerException.class, () -> Change.insert(null));
        Delta delta = WindowAggregateDelta.compute(new WindowSpec(1, 1, 1), List.of(Change.delete(row)))
                .get(new Key<>("a", 0, 1));
        Assertions.assertThrows(IllegalArgumentException.class, () -> delta.applyTo(null, 5, 2));
        State inconsistent = new State(1, 1, new BigDecimal("1.00"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> delta.applyTo(inconsistent, 5, 2));
    }

    @Test
    void checksFinalDecimalPrecisionAndCountWithoutRounding() {
        WindowSpec spec = new WindowSpec(1, 1, 1);
        Key<String> key = new Key<>("a", 0, 1);
        Row<String> existing = new Row<>("a", 0, new BigDecimal("999.99"));
        Row<String> cent = new Row<>("a", 0, new BigDecimal("0.01"));
        State prior = new State(1, 1, existing.amount());
        Delta insertion = WindowAggregateDelta.compute(spec, List.of(Change.insert(cent))).get(key);
        Assertions.assertThrows(ArithmeticException.class, () -> insertion.applyTo(prior, 5, 2));
        State fullCount = new State(Long.MAX_VALUE, 0, null);
        Assertions.assertThrows(ArithmeticException.class, () -> insertion.applyTo(fullCount, 5, 2));
        Assertions.assertThrows(ArithmeticException.class, () -> insertion.applyTo(null, 5, 1));

        Delta net = WindowAggregateDelta.compute(spec, List.of(Change.insert(cent), Change.delete(existing)))
                .get(key);
        Assertions.assertEquals(new State(1, 1, cent.amount()), net.applyTo(prior, 5, 2).orElseThrow());
    }

    private static <K> Map<Key<K>, State> apply(Map<Key<K>, State> before, Map<Key<K>, Delta> deltas) {
        Map<Key<K>, State> after = new HashMap<>(before);
        deltas.forEach((key, delta) -> delta.applyTo(before.get(key), 38, 2)
                .ifPresentOrElse(value -> after.put(key, value), () -> after.remove(key)));
        return after;
    }

    private static <K> void assertMatchesOracle(List<Interval> intervals, List<Row<K>> rows,
            Map<Key<K>, State> state) {
        List<WindowSnapshotOracle.Row<K>> oracleRows = rows.stream()
                .map(row -> new WindowSnapshotOracle.Row<>(row.group(), row.eventMillis(), row.amount()))
                .toList();
        Map<WindowSnapshotOracle.Key<K>, Result> actual = new HashMap<>();
        state.forEach((key, value) -> actual.put(
                new WindowSnapshotOracle.Key<>(key.group(), new Interval(key.startMillis(), key.endMillis())),
                new Result(value.count(), value.sum())));
        Assertions.assertEquals(WindowSnapshotOracle.recompute(intervals, oracleRows), actual);
    }
}

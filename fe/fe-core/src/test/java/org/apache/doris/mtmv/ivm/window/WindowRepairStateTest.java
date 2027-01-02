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
import org.apache.doris.mtmv.ivm.window.WindowRepairState.Action;
import org.apache.doris.mtmv.ivm.window.WindowRepairState.Attempt;
import org.apache.doris.mtmv.ivm.window.WindowRepairState.Component;
import org.apache.doris.mtmv.ivm.window.WindowRepairState.Decision;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

class WindowRepairStateTest {
    private static final EventTimePolicy POLICY = new EventTimePolicy(0, 0, 1, 10);
    private static final OptionalLong WATERMARK = OptionalLong.of(20);
    private static final Key<String> FINAL_A = new Key<>("a", 0, 10);
    private static final Key<String> FINAL_B = new Key<>("b", 0, 10);
    private static final Key<String> FINAL_C = new Key<>("c", 0, 10);
    private static final Key<String> OPEN_A = new Key<>("a", 20, 30);
    private static final Key<String> OPEN_B = new Key<>("b", 20, 30);
    private static final Key<String> OPEN_C = new Key<>("c", 20, 30);

    @Test
    void defersWholeTransactionAtGraceBoundary() {
        WindowRepairState<String> initial = WindowRepairState.restore(1, 0, Set.of());
        Set<Key<String>> keys = Set.of(FINAL_A, OPEN_B);
        Assertions.assertEquals(Action.APPLY, initial.classify(keys, 1, OptionalLong.empty(), POLICY).action());
        Assertions.assertEquals(Action.APPLY, initial.classify(keys, 1, OptionalLong.of(19), POLICY).action());

        Decision<String> deferred = initial.classify(keys, 1, WATERMARK, POLICY);
        Assertions.assertEquals(Action.DEFER, deferred.action());
        Assertions.assertEquals(Set.of(new Component<>(keys, 1, 1)), deferred.state().components());
        Assertions.assertTrue(initial.components().isEmpty());
    }

    @Test
    void bridgesThroughExistingKeysAndPreservesUnrelatedComponent() {
        WindowRepairState<String> state = WindowRepairState.restore(1, 0, Set.of());
        state = state.classify(Set.of(FINAL_A, OPEN_A), 10, WATERMARK, POLICY).state();
        state = state.classify(Set.of(FINAL_C, OPEN_C), 20, WATERMARK, POLICY).state();
        state = state.classify(Set.of(FINAL_B, OPEN_B), 30, WATERMARK, POLICY).state();

        Key<String> bridge = new Key<>(null, 30, 40);
        Decision<String> merged = state.classify(Set.of(OPEN_B, bridge, OPEN_A), 40, WATERMARK, POLICY);
        Assertions.assertEquals(Action.DEFER, merged.action());
        Set<Component<String>> expected = Set.of(
                new Component<>(Set.of(FINAL_A, OPEN_A, FINAL_B, OPEN_B, bridge), 10, 40),
                new Component<>(Set.of(FINAL_C, OPEN_C), 20, 20));
        Assertions.assertEquals(expected, merged.state().components());

        Decision<String> unrelated = merged.state().classify(Set.of(new Key<>("d", 20, 30)), 50, WATERMARK, POLICY);
        Assertions.assertEquals(Action.APPLY, unrelated.action());
        Assertions.assertEquals(expected, unrelated.state().components());
        Assertions.assertEquals(50, unrelated.state().classifiedThroughTso());
    }

    @Test
    void replayDoesNotEnqueueOrApplyAgain() {
        WindowRepairState<String> state = WindowRepairState.restore(1, 0, Set.of());
        state = state.classify(Set.of(OPEN_A), 10, WATERMARK, POLICY).state();
        state = state.classify(Set.of(FINAL_A), 20, WATERMARK, POLICY).state();
        WindowRepairState<String> restored = WindowRepairState.restore(
                state.generation(), state.classifiedThroughTso(), state.components());

        Decision<String> older = restored.classify(Set.of(OPEN_A), 10, OptionalLong.of(100), POLICY);
        Decision<String> latest = restored.classify(Set.of(FINAL_A), 20, WATERMARK, POLICY);
        Assertions.assertEquals(Action.REPLAY, older.action());
        Assertions.assertSame(restored, older.state());
        Assertions.assertEquals(Action.REPLAY, latest.action());
        Assertions.assertSame(restored, latest.state());
    }

    @Test
    void validatesBoundsAndNonemptyDisjointComponents() {
        WindowRepairState<String> state = WindowRepairState.restore(1, 0, Set.of());
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> state.classify(Set.of(OPEN_A), 0, WATERMARK, POLICY));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new Component<String>(Set.of(), 1, 1));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new Component<>(Set.of(FINAL_A), 0, 1));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new Component<>(Set.of(FINAL_A), 2, 1));
        Component<String> component = new Component<>(Set.of(FINAL_A), 1, 2);
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> WindowRepairState.restore(1, 1, Set.of(component)));
        Assertions.assertThrows(IllegalArgumentException.class, () -> WindowRepairState.restore(1, 2, Set.of(
                component, new Component<>(Set.of(FINAL_A, OPEN_B), 2, 2))));
        Decision<String> empty = state.classify(Set.of(), 1, WATERMARK, POLICY);
        Assertions.assertEquals(Action.APPLY, empty.action());
        Assertions.assertEquals(1, empty.state().classifiedThroughTso());
        Assertions.assertTrue(empty.state().components().isEmpty());
    }

    @Test
    void rejectsOldAttemptEvenWhenKeySetAndEarliestBoundaryStayTheSame() {
        WindowRepairState<String> state = WindowRepairState.restore(1, 0, Set.of());
        state = state.classify(Set.of(FINAL_A, OPEN_A), 10, WATERMARK, POLICY).state();
        Attempt<String> old = state.beginRepair(state.components().iterator().next());
        state = state.classify(Set.of(OPEN_A), 20, WATERMARK, POLICY).state();
        Attempt<String> current = state.beginRepair(state.components().iterator().next());

        Assertions.assertEquals(old.component().keys(), current.component().keys());
        Assertions.assertTrue(state.tryComplete(old, OptionalLong.of(20)).isEmpty());
        Assertions.assertTrue(state.tryComplete(current, OptionalLong.of(19)).isEmpty());
        Assertions.assertTrue(state.tryComplete(current, OptionalLong.of(21)).isEmpty());
        Assertions.assertThrows(IllegalArgumentException.class, () ->
                currentState().beginRepair(old.component()));
    }

    @Test
    void clearsOnlyCurrentComponentAndKeepsReplayBoundary() {
        WindowRepairState<String> state = currentState();
        Component<String> first = new Component<>(Set.of(FINAL_A), 10, 10);
        Component<String> second = new Component<>(Set.of(FINAL_B), 20, 20);
        Attempt<String> attempt = state.beginRepair(first);
        WindowRepairState<String> differentGeneration = WindowRepairState.restore(2, 20, state.components());
        Assertions.assertTrue(differentGeneration.tryComplete(attempt, OptionalLong.of(20)).isEmpty());

        WindowRepairState<String> cleared = state.tryComplete(attempt, OptionalLong.of(10)).orElseThrow();
        Assertions.assertEquals(Set.of(first, second), state.components());
        Assertions.assertEquals(Set.of(second), cleared.components());
        Assertions.assertEquals(20, cleared.classifiedThroughTso());
        Assertions.assertTrue(cleared.tryComplete(attempt, OptionalLong.of(20)).isEmpty());
        Assertions.assertEquals(Action.REPLAY, cleared.classify(Set.of(FINAL_A), 10, WATERMARK, POLICY).action());
        WindowRepairState<String> requeued = cleared.classify(Set.of(FINAL_A), 30, WATERMARK, POLICY).state();
        Assertions.assertTrue(requeued.tryComplete(attempt, OptionalLong.of(30)).isEmpty());
    }

    @Test
    void expiredHistoryAndBridgingBothKeepRepairPending() {
        WindowRepairState<String> state = currentState();
        Attempt<String> attempt = state.beginRepair(new Component<>(Set.of(FINAL_A), 10, 10));
        Assertions.assertTrue(state.tryComplete(attempt, OptionalLong.empty()).isEmpty());
        Assertions.assertEquals(2, state.components().size());

        WindowRepairState<String> merged = state.classify(
                Set.of(FINAL_A, FINAL_B, OPEN_C), 30, WATERMARK, POLICY).state();
        Assertions.assertTrue(merged.tryComplete(attempt, OptionalLong.of(30)).isEmpty());
        Assertions.assertEquals(Set.of(new Component<>(Set.of(FINAL_A, FINAL_B, OPEN_C), 10, 30)),
                merged.components());
    }

    @Test
    void snapshotAndSubsequentMoveAndDeleteMatchFullRecompute() {
        WindowSpec spec = new WindowSpec(10, 10, 1);
        Row<String> before = new Row<>("a", 5, BigDecimal.ONE);
        Row<String> atSnapshot = new Row<>("b", 25, BigDecimal.TEN);
        Row<String> movedAgain = new Row<>("c", 25, BigDecimal.valueOf(2));
        Row<String> survivor = new Row<>("b", 26, BigDecimal.valueOf(7));
        WindowRepairState<String> state = WindowRepairState.restore(1, 0, Set.of());
        state = state.classify(WindowAggregateDelta.compute(spec, List.of(Change.update(before, atSnapshot))).keySet(),
                10, WATERMARK, POLICY).state();
        Attempt<String> snapshotAttempt = state.beginRepair(state.components().iterator().next());

        // Rebuild from source rows at H=10. The old final window has no cached aggregate.
        Map<Key<String>, State> repaired = new HashMap<>();
        applyChanges(spec, repaired, List.of(Change.insert(atSnapshot), Change.insert(survivor)));
        List<Change<String>> later = List.of(Change.update(atSnapshot, movedAgain), Change.delete(movedAgain));
        for (int i = 0; i < later.size(); i++) {
            List<Change<String>> tx = List.of(later.get(i));
            Decision<String> deferred = state.classify(WindowAggregateDelta.compute(spec, tx).keySet(),
                    11 + i, WATERMARK, POLICY);
            Assertions.assertEquals(Action.DEFER, deferred.action());
            state = deferred.state();
            applyChanges(spec, repaired, tx);
        }

        Component<String> component = state.components().iterator().next();
        Assertions.assertEquals(Set.of(FINAL_A, OPEN_B, OPEN_C), component.keys());
        Assertions.assertTrue(state.tryComplete(snapshotAttempt, OptionalLong.of(12)).isEmpty());

        List<WindowSnapshotOracle.Interval> intervals = List.of(
                new WindowSnapshotOracle.Interval(0, 10), new WindowSnapshotOracle.Interval(20, 30));
        Map<WindowSnapshotOracle.Key<String>, WindowSnapshotOracle.Result> expected = WindowSnapshotOracle.recompute(
                intervals, List.of(new WindowSnapshotOracle.Row<>(survivor.group(), survivor.eventMillis(),
                        survivor.amount())));
        Map<WindowSnapshotOracle.Key<String>, WindowSnapshotOracle.Result> actual = new HashMap<>();
        repaired.forEach((key, value) -> actual.put(
                new WindowSnapshotOracle.Key<>(key.group(),
                        new WindowSnapshotOracle.Interval(key.startMillis(), key.endMillis())),
                new WindowSnapshotOracle.Result(value.count(), value.sum())));
        Assertions.assertEquals(expected, actual);
        Assertions.assertTrue(state.tryComplete(state.beginRepair(component), OptionalLong.of(12))
                .orElseThrow().components().isEmpty());
    }

    private static WindowRepairState<String> currentState() {
        return WindowRepairState.restore(1, 20, Set.of(
                new Component<>(Set.of(FINAL_A), 10, 10),
                new Component<>(Set.of(FINAL_B), 20, 20)));
    }

    private static void applyChanges(WindowSpec spec, Map<Key<String>, State> state, List<Change<String>> changes) {
        for (Map.Entry<Key<String>, Delta> entry : WindowAggregateDelta.compute(spec, changes).entrySet()) {
            Key<String> key = entry.getKey();
            Optional<State> next = entry.getValue().applyTo(state.get(key), 12, 0);
            if (next.isPresent()) {
                state.put(key, next.get());
            } else {
                state.remove(key);
            }
        }
    }
}

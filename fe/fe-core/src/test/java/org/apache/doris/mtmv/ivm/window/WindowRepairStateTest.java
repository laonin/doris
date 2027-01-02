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
import org.apache.doris.mtmv.ivm.window.WindowRepairState.Action;
import org.apache.doris.mtmv.ivm.window.WindowRepairState.Component;
import org.apache.doris.mtmv.ivm.window.WindowRepairState.Decision;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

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
}

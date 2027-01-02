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

import java.util.Collections;
import java.util.HashSet;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

/** Immutable pending repair state for one view generation and one ordered source. */
public final class WindowRepairState<K> {
    /** Inclusive bounds of deferred transactions in a connected set of affected result keys. */
    public record Component<K>(Set<Key<K>> keys, long earliestCommitTso, long latestCommitTso) {
        public Component {
            keys = Set.copyOf(keys);
            if (keys.isEmpty() || earliestCommitTso <= 0 || latestCommitTso < earliestCommitTso) {
                throw new IllegalArgumentException("Invalid pending repair component");
            }
        }
    }

    /** What the caller may publish for this transaction. */
    public enum Action {
        APPLY,
        DEFER,
        REPLAY
    }

    /** Transaction decision and the state that must accompany its publication. */
    public record Decision<K>(Action action, WindowRepairState<K> state) {
    }

    /** A repair attempt scoped to the view generation and the exact component it read. */
    public record Attempt<K>(long generation, Component<K> component) {
    }

    private final long generation;
    private final long classifiedThroughTso;
    private final Set<Component<K>> components;

    private WindowRepairState(long generation, long classifiedThroughTso, Set<Component<K>> components) {
        this.generation = generation;
        this.classifiedThroughTso = classifiedThroughTso;
        this.components = components;
    }

    /** Restores a committed checkpoint. A zero source boundary represents an empty initial history. */
    public static <K> WindowRepairState<K> restore(
            long generation, long classifiedThroughTso, Set<Component<K>> components) {
        if (generation < 0 || classifiedThroughTso < 0) {
            throw new IllegalArgumentException("Repair generation and classified source boundary must be nonnegative");
        }
        Set<Component<K>> snapshot = Set.copyOf(components);
        Set<Key<K>> keys = new HashSet<>();
        for (Component<K> component : snapshot) {
            if (component.latestCommitTso() > classifiedThroughTso) {
                throw new IllegalArgumentException("Pending repair extends past the classified source boundary");
            }
            for (Key<K> key : component.keys()) {
                if (!keys.add(key)) {
                    throw new IllegalArgumentException("Pending repair components share a key");
                }
            }
        }
        return new WindowRepairState<>(generation, classifiedThroughTso, snapshot);
    }

    public long generation() {
        return generation;
    }

    public long classifiedThroughTso() {
        return classifiedThroughTso;
    }

    public Set<Component<K>> components() {
        return components;
    }

    /**
     * Classifies a complete transaction against its starting watermark. Supply first-seen transactions in strictly
     * increasing source order, including transactions with no affected keys. The caller validates source continuity
     * and publishes the decision together with the source checkpoint. Replays never apply deltas or enqueue repair.
     * Affected keys include both images even when their net aggregate delta is zero.
     */
    public Decision<K> classify(Set<Key<K>> affectedKeys, long commitTso,
            OptionalLong transactionStartWatermark, EventTimePolicy policy) {
        if (commitTso <= 0) {
            throw new IllegalArgumentException("Source commit TSO must be positive");
        }
        Objects.requireNonNull(affectedKeys, "affectedKeys");
        Objects.requireNonNull(transactionStartWatermark, "transactionStartWatermark");
        Objects.requireNonNull(policy, "policy");
        if (commitTso <= classifiedThroughTso) {
            return new Decision<>(Action.REPLAY, this);
        }

        Set<Component<K>> touched = new HashSet<>();
        for (Component<K> component : components) {
            if (!Collections.disjoint(component.keys(), affectedKeys)) {
                touched.add(component);
            }
        }
        if (touched.isEmpty() && affectedKeys.stream().noneMatch(key ->
                policy.phase(transactionStartWatermark, key.endMillis()) == EventTimePolicy.Phase.FINAL)) {
            return new Decision<>(Action.APPLY, new WindowRepairState<>(generation, commitTso, components));
        }

        Set<Key<K>> mergedKeys = new HashSet<>(affectedKeys);
        long earliestCommitTso = commitTso;
        for (Component<K> component : touched) {
            mergedKeys.addAll(component.keys());
            earliestCommitTso = Math.min(earliestCommitTso, component.earliestCommitTso());
        }
        Set<Component<K>> next = new HashSet<>(components);
        next.removeAll(touched);
        next.add(new Component<>(mergedKeys, earliestCommitTso, commitTso));
        return new Decision<>(Action.DEFER, new WindowRepairState<>(generation, commitTso, Set.copyOf(next)));
    }

    /** Captures a component before reading its repair snapshot. */
    public Attempt<K> beginRepair(Component<K> component) {
        if (!components.contains(component)) {
            throw new IllegalArgumentException("Repair must start from a current component");
        }
        return new Attempt<>(generation, component);
    }

    /**
     * Proposes clearing a component after a successful recomputation. The caller supplies a validated source cut
     * through which the replacement is complete, or an empty cut for failure, including history expiry.
     * Run against current state and publish the returned state atomically with the replacement under the same
     * generation and publication fence. An empty result requires retaining the pending state.
     */
    public Optional<WindowRepairState<K>> tryComplete(Attempt<K> attempt, OptionalLong validatedCutTso) {
        Component<K> component = attempt.component();
        if (attempt.generation() != generation || !components.contains(component) || validatedCutTso.isEmpty()) {
            return Optional.empty();
        }
        long cut = validatedCutTso.getAsLong();
        if (cut < component.latestCommitTso() || cut > classifiedThroughTso) {
            return Optional.empty();
        }
        Set<Component<K>> next = new HashSet<>(components);
        next.remove(component);
        return Optional.of(new WindowRepairState<>(generation, classifiedThroughTso, Set.copyOf(next)));
    }
}

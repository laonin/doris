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

import org.apache.doris.mtmv.ivm.window.TransactionBatchLimit.Ready;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Key;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.State;
import org.apache.doris.mtmv.ivm.window.WindowRepairState.Action;
import org.apache.doris.mtmv.ivm.window.WindowRepairState.Decision;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Step;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Transaction;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

/**
 * Stages a bounded prefix against one consistent view snapshot. No call advances a durable
 * position. The owner must commit the replacements, repair state and progress together.
 */
public final class WindowRefreshBatch {
    private WindowRefreshBatch() {
    }

    /** A complete input transaction with queue accounting independent of event time. */
    public record Queued<K>(Transaction<K> transaction, long bytes, long readyAtMillis) {
        private Ready size() {
            return new Ready(transaction.images().size(), bytes, readyAtMillis);
        }
    }

    /** A missing after image is an explicit removal, distinct from an unchanged key. */
    public record Replacement(Optional<State> before, Optional<State> after) {
    }

    /** The candidate commit must still be fenced against its expected predecessor. */
    public record Candidate<K>(WindowProgress expected, WindowProgress next, WindowRepairState<K> repairs,
            Map<Key<K>, Replacement> replacements, int consumed) {
        public Candidate {
            replacements = Map.copyOf(replacements);
        }
    }

    /** A timer and an input notification use the same prefix selection and transaction ordering. */
    public static <K> Optional<Candidate<K>> poll(List<Queued<K>> queue, long nowMillis, TransactionBatchLimit limit,
            WindowProgress start, WindowRepairState<K> repairs, EventTimePolicy time, WindowSpec spec,
            int precision, int scale, Function<Key<K>, Optional<State>> snapshot) {
        if (repairs.generation() != start.cut().viewGeneration()
                || repairs.classifiedThroughTso() != start.cut().throughTso()) {
            throw new IllegalArgumentException("Repair and event-time checkpoints disagree");
        }
        int count = limit.poll(() -> queue.stream().map(Queued::size).iterator(), nowMillis, false);
        if (count == 0) {
            return Optional.empty();
        }
        List<Transaction<K>> input = queue.subList(0, count).stream().map(Queued::transaction).toList();
        List<Step<K>> steps = WindowTransactionReplay.prepare(start.cut(), start.state(), time, spec, input);
        Map<Key<K>, Optional<State>> before = new HashMap<>();
        Map<Key<K>, Optional<State>> staged = new HashMap<>();
        for (Step<K> step : steps) {
            Decision<K> decision = repairs.classify(step.deltas().keySet(), step.cut().throughTso(),
                    step.priorWatermark(), time);
            repairs = decision.state();
            if (decision.action() == Action.DEFER) {
                continue;
            }
            if (decision.action() != Action.APPLY) {
                throw new IllegalStateException("Unexpected replay after input validation");
            }
            step.deltas().forEach((key, delta) -> {
                Optional<State> prior = staged.computeIfAbsent(key, k -> {
                    Optional<State> original = Objects.requireNonNull(snapshot.apply(k));
                    before.put(k, original);
                    return original;
                });
                staged.put(key, delta.applyTo(prior.orElse(null), precision, scale));
            });
        }
        Map<Key<K>, Replacement> replacements = new HashMap<>();
        staged.forEach((key, after) -> {
            if (!after.equals(before.get(key))) {
                replacements.put(key, new Replacement(before.get(key), after));
            }
        });
        Step<K> last = steps.get(count - 1);
        WindowProgress next = new WindowProgress(last.cut(), last.progress());
        return Optional.of(new Candidate<>(start, next, repairs, replacements, count));
    }
}

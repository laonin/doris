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

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Computes COUNT(*) and exact decimal SUM changes from complete row images. */
public final class WindowAggregateDelta {
    private WindowAggregateDelta() {
    }

    /** A source row image with a nullable grouping key and amount. */
    public record Row<K>(K group, long eventMillis, BigDecimal amount) {
    }

    /** A group within a half-open window. */
    public record Key<K>(K group, long startMillis, long endMillis) {
    }

    /** A complete change with the required images for its operation. */
    public static final class Change<K> {
        private final Row<K> before;
        private final Row<K> after;

        private Change(Row<K> before, Row<K> after) {
            this.before = before;
            this.after = after;
        }

        /** Creates a change for a known insertion. */
        public static <K> Change<K> insert(Row<K> after) {
            return new Change<>(null, Objects.requireNonNull(after, "INSERT requires an after image"));
        }

        /** Creates a change with both the old and the new row. */
        public static <K> Change<K> update(Row<K> before, Row<K> after) {
            return new Change<>(Objects.requireNonNull(before, "UPDATE requires a before image"),
                    Objects.requireNonNull(after, "UPDATE requires an after image"));
        }

        /** Creates a change with the deleted row. */
        public static <K> Change<K> delete(Row<K> before) {
            return new Change<>(Objects.requireNonNull(before, "DELETE requires a before image"), null);
        }
    }

    /** A nonempty aggregate group. SUM is null when every amount in the group is null. */
    public record State(long count, long nonNullCount, BigDecimal sum) {
        /** Validates the count and SQL SUM nullability invariants. */
        public State {
            if (count <= 0 || nonNullCount < 0 || nonNullCount > count || (sum == null) != (nonNullCount == 0)) {
                throw new IllegalArgumentException("Invalid window aggregate state");
            }
        }
    }

    /** Net changes for one result key. The sum change is zero for a null amount. */
    public record Delta(long count, long nonNullCount, BigDecimal sum) {
        /** Requires an exact numeric change, including zero when the sum is unaffected. */
        public Delta {
            Objects.requireNonNull(sum, "Window sum delta");
        }

        private Delta plus(Delta other) {
            return new Delta(Math.addExact(count, other.count), Math.addExact(nonNullCount, other.nonNullCount),
                    sum.add(other.sum));
        }

        /**
         * Applies the net change to a known group state. A null previous state denotes a known absent group.
         * An empty result removes the group. The caller supplies the resolved decimal result precision and scale.
         *
         * @throws ArithmeticException if the new counts or sum cannot be represented
         * @throws IllegalArgumentException if the decimal bounds or resulting group are inconsistent
         */
        public Optional<State> applyTo(State previous, int precision, int scale) {
            if (precision <= 0 || scale < 0 || scale > precision) {
                throw new IllegalArgumentException("Invalid window SUM precision or scale");
            }
            long newCount = Math.addExact(previous == null ? 0 : previous.count(), count);
            long newNonNullCount = Math.addExact(previous == null ? 0 : previous.nonNullCount(), nonNullCount);
            BigDecimal newSum = previous == null || previous.sum() == null ? sum : previous.sum().add(sum);
            if (newCount < 0 || newNonNullCount < 0 || newNonNullCount > newCount
                    || (newNonNullCount == 0 && newSum.signum() != 0)) {
                throw new IllegalArgumentException("Window delta is inconsistent with the prior aggregate");
            }
            if (newCount == 0) {
                return Optional.empty();
            }
            if (newNonNullCount == 0) {
                return Optional.of(new State(newCount, 0, null));
            }
            BigDecimal decimalSum = newSum.setScale(scale, RoundingMode.UNNECESSARY);
            if (decimalSum.precision() > precision) {
                throw new ArithmeticException("Window SUM exceeds precision " + precision);
            }
            return Optional.of(new State(newCount, newNonNullCount, decimalSum));
        }
    }

    /**
     * Coalesces the contributions of all before and after images by result key.
     * The caller must supply a complete set of changes with known images.
     */
    public static <K> Map<Key<K>, Delta> compute(WindowSpec spec, List<Change<K>> changes) {
        Objects.requireNonNull(spec, "Window spec");
        Map<Key<K>, Delta> deltas = new HashMap<>();
        for (Change<K> change : changes) {
            if (change.before != null) {
                addContribution(spec, deltas, change.before, -1);
            }
            if (change.after != null) {
                addContribution(spec, deltas, change.after, 1);
            }
        }
        return Map.copyOf(deltas);
    }

    private static <K> void addContribution(WindowSpec spec, Map<Key<K>, Delta> deltas, Row<K> row, int sign) {
        BigDecimal amount = row.amount();
        Delta contribution = amount == null
                ? new Delta(sign, 0, BigDecimal.ZERO)
                : new Delta(sign, sign, sign < 0 ? amount.negate() : amount);
        for (long start : spec.windowStarts(row.eventMillis())) {
            // The assignment checks the latest end, so every returned end fits in long.
            Key<K> key = new Key<>(row.group(), start, start + spec.widthMillis());
            deltas.merge(key, contribution, Delta::plus);
        }
    }
}

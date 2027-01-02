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
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Reference calculation over a complete snapshot and explicitly supplied candidate intervals. */
final class WindowSnapshotOracle {
    private WindowSnapshotOracle() {
    }

    record Interval(long startMillis, long endMillis) {
    }

    record Row<K>(K group, long eventMillis, BigDecimal amount) {
    }

    record Key<K>(K group, Interval interval) {
    }

    record Result(long count, BigDecimal sum) {
    }

    // Evaluate each interval independently from the assignment algorithm. The caller supplies
    // every interval under comparison, including intervals that should produce no result.
    static <K> Map<Key<K>, Result> recompute(List<Interval> intervals, List<Row<K>> rows) {
        Map<Key<K>, Result> results = new HashMap<>();
        for (Interval interval : intervals) {
            for (Row<K> row : rows) {
                if (interval.startMillis() <= row.eventMillis() && row.eventMillis() < interval.endMillis()) {
                    Key<K> key = new Key<>(row.group(), interval);
                    results.compute(key, (ignored, prior) -> accumulate(prior, row.amount()));
                }
            }
        }
        return Map.copyOf(results);
    }

    private static Result accumulate(Result prior, BigDecimal amount) {
        if (prior == null) {
            return new Result(1, amount);
        }
        BigDecimal sum = prior.sum();
        if (amount != null) {
            sum = sum == null ? amount : sum.add(amount);
        }
        return new Result(prior.count() + 1, sum);
    }
}

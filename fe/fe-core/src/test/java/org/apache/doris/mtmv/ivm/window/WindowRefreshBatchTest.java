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
import org.apache.doris.mtmv.ivm.window.WindowRefreshBatch.Candidate;
import org.apache.doris.mtmv.ivm.window.WindowRefreshBatch.Queued;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Cut;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Image;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Operation;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Partition;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Transaction;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

class WindowRefreshBatchTest {
    private static final Partition P = new Partition(1, 1);
    private static final WindowProgress START = new WindowProgress(new Cut(1, 1, 0),
            WatermarkState.empty().registerPartition(1, 1, 0));
    private static final WindowRepairState<String> EMPTY = WindowRepairState.restore(1, 0, Set.of());
    private static final EventTimePolicy TIME = new EventTimePolicy(0, 0, 50, 10);
    private static final WindowSpec SPEC = new WindowSpec(100, 100, 1);
    private static final TransactionBatchLimit LIMIT = new TransactionBatchLimit(25, 50, 1000);

    private static Image<String> image(String key, Operation op, long timestamp, long amount) {
        return new Image<>(P, 1, op, new Row<>(key, timestamp, BigDecimal.valueOf(amount)));
    }

    @SafeVarargs
    private static Queued<String> queued(long index, Image<String>... images) {
        return new Queued<>(new Transaction<>(new Cut(1, 1, index - 1), new Cut(1, 1, index), 500,
                Map.of(P, images.length), List.of(images)), 80, 100);
    }

    @Test
    void timerFlushesTheTailAndReadsEachGroupOnce() {
        List<Queued<String>> queue = List.of(queued(1, image("A", Operation.INSERT, 5, 10)),
                queued(2, image("A", Operation.UPDATE_BEFORE, 5, 10), image("A", Operation.UPDATE_AFTER, 6, 20)),
                queued(3, image("A", Operation.DELETE, 6, 20)));
        Assertions.assertTrue(WindowRefreshBatch.poll(queue, 124, LIMIT, START, EMPTY, TIME, SPEC,
                10, 0, key -> Assertions.fail("Premature snapshot read")).isEmpty());
        AtomicInteger reads = new AtomicInteger();
        Candidate<String> batch = WindowRefreshBatch.poll(queue, 125, LIMIT, START, EMPTY, TIME, SPEC,
                10, 0, key -> {
                    reads.incrementAndGet();
                    return Optional.empty();
                }).orElseThrow();
        Assertions.assertEquals(1, reads.get());
        Assertions.assertEquals(3, batch.consumed());
        Assertions.assertTrue(batch.replacements().isEmpty());
        Assertions.assertEquals(3, batch.next().cut().throughTso());
        Assertions.assertEquals(3, batch.repairs().classifiedThroughTso());
        Assertions.assertEquals(OptionalLong.of(6), batch.next().state().watermarkMillis());
    }

    @Test
    void deferBothSidesOfLateMoveWhileAnotherGroupAdvances() {
        List<Queued<String>> queue = List.of(queued(1, image("A", Operation.INSERT, 5, 10)),
                queued(2, image("B", Operation.INSERT, 130, 8)),
                queued(3, image("A", Operation.UPDATE_BEFORE, 5, 10), image("C", Operation.UPDATE_AFTER, 150, 7)),
                queued(4, image("B", Operation.DELETE, 130, 8)));
        Candidate<String> batch = WindowRefreshBatch.poll(queue, 125, LIMIT, START, EMPTY, TIME, SPEC,
                10, 0, key -> {
                    Assertions.assertNotEquals("C", key.group());
                    return Optional.empty();
                }).orElseThrow();
        Key<String> old = new Key<>("A", 0, 100);
        Key<String> moved = new Key<>("C", 100, 200);
        Assertions.assertEquals(Set.of(old), batch.replacements().keySet());
        Assertions.assertEquals(new State(1, 1, BigDecimal.TEN), batch.replacements().get(old).after().orElseThrow());
        Assertions.assertEquals(Set.of(new WindowRepairState.Component<>(Set.of(old, moved), 3, 3)),
                batch.repairs().components());
        Assertions.assertEquals(4, batch.repairs().classifiedThroughTso());
    }

    @Test
    void errorDoesNotExposePartialStateOrConsumeTheQueue() {
        List<Queued<String>> queue = List.of(queued(1, image("A", Operation.INSERT, 5, 10)),
                queued(2, image("B", Operation.INSERT, 10, 100)));
        Assertions.assertThrows(ArithmeticException.class, () -> WindowRefreshBatch.poll(queue, 125, LIMIT, START,
                EMPTY, TIME, SPEC, 2, 0, key -> Optional.empty()));
        Assertions.assertTrue(START.state().watermarkMillis().isEmpty());
        Assertions.assertEquals(0, EMPTY.classifiedThroughTso());
        Candidate<String> retried = WindowRefreshBatch.poll(queue, 125, LIMIT, START,
                EMPTY, TIME, SPEC, 3, 0, key -> Optional.empty()).orElseThrow();
        Assertions.assertEquals(2, retried.replacements().size());
        Assertions.assertThrows(IllegalArgumentException.class, () -> WindowRefreshBatch.poll(queue, 125, LIMIT,
                retried.next(), EMPTY, TIME, SPEC, 3, 0, key -> Optional.empty()));
    }
}

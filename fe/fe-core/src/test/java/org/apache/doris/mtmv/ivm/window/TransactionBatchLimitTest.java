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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

class TransactionBatchLimitTest {

    private final TransactionBatchLimit limit = new TransactionBatchLimit(100, 10, 1000);

    @Test
    void waitsWhenBelowAllBounds() {
        Assertions.assertEquals(0, limit.poll(List.of(new Ready(1, 10, 0)), 50, false));
    }

    @Test
    void emptyListWaits() {
        Assertions.assertEquals(0, limit.poll(List.of(), 500, true));
    }

    @Test
    void flushesWhenOldestIsAged() {
        Assertions.assertEquals(1, limit.poll(List.of(new Ready(1, 10, 0)), 100, false));
    }

    @Test
    void flushConsumesPrefix() {
        Assertions.assertEquals(2, limit.poll(List.of(new Ready(1, 10, 0), new Ready(1, 10, 0)), 1, true));
    }

    @Test
    void stopsBeforeImageOverflow() {
        var list = List.of(new Ready(6, 10, 0), new Ready(5, 10, 0), new Ready(1, 10, 0));
        Assertions.assertEquals(1, limit.poll(list, 1, false));
    }

    @Test
    void stopsBeforeByteOverflow() {
        var list = List.of(new Ready(1, 600, 0), new Ready(1, 401, 0));
        Assertions.assertEquals(1, limit.poll(list, 1, false));
    }

    @Test
    void exactFitFlushesImmediately() {
        var list = List.of(new Ready(5, 500, 0), new Ready(5, 500, 0), new Ready(1, 1, 0));
        Assertions.assertEquals(2, limit.poll(list, 1, false));
    }

    @Test
    void oversizedFirstIsNeverSplit() {
        var list = List.of(new Ready(50, 5000, 0), new Ready(1, 1, 0));
        Assertions.assertEquals(1, limit.poll(list, 1, false));
    }

    @Test
    void zeroImagesAdvancesAndCostsOneByte() {
        var small = new TransactionBatchLimit(100, 10, 2);
        var list = List.of(new Ready(0, 0, 0), new Ready(0, 0, 0), new Ready(0, 0, 0));
        Assertions.assertEquals(2, small.poll(list, 1, false));
    }

    @Test
    void longExtremesDoNotOverflow() {
        var big = new TransactionBatchLimit(Long.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE);
        var list = List.of(
                new Ready(Integer.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE),
                new Ready(1, Long.MAX_VALUE, Long.MAX_VALUE));
        Assertions.assertEquals(1, big.poll(list, Long.MAX_VALUE, false));
        Assertions.assertEquals(1, big.poll(list, Long.MAX_VALUE, true));
        List<Ready> tooLarge = List.of(new Ready(1, Long.MAX_VALUE - 1, 0), new Ready(1, 2, 0));
        Assertions.assertEquals(1, big.poll(tooLarge, 1, false));
    }

    @Test
    void rejectsInvalidInputs() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> new TransactionBatchLimit(0, 1, 1));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new TransactionBatchLimit(1, 0, 1));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new TransactionBatchLimit(1, 1, 0));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new Ready(-1, 1, 0));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new Ready(1, -1, 0));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new Ready(1, 1, -1));
        Assertions.assertThrows(IllegalArgumentException.class, () -> limit.poll(List.of(), -1, false));
    }
}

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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;

public class WatermarkStateTest {

    private static final EventTimePolicy POLICY = new EventTimePolicy(10L, 50L, 100L, 20L);

    @Test
    public void testRegisterAndBlockAdvance() {
        WatermarkState s0 = WatermarkState.empty()
                .registerPartition(1L, 0L, 1000L)
                .registerPartition(2L, 1L, 1000L);
        Assertions.assertSame(s0, s0.registerPartition(1L, 0L, 1050L));
        Assertions.assertThrows(IllegalArgumentException.class, () -> s0.registerPartition(1L, 2L, 1000L));
        Assertions.assertThrows(IllegalArgumentException.class, () -> s0.registerPartition(3L, -1L, 1000L));

        WatermarkState s1 = s0.commitTransaction(POLICY, 1010L, Map.of(1L, OptionalLong.of(1000L)));
        Assertions.assertTrue(s0.watermarkMillis().isEmpty());
        Assertions.assertTrue(s1.watermarkMillis().isEmpty());

        WatermarkState s2 = s1.commitTransaction(POLICY, 1020L, Map.of(2L, OptionalLong.of(1020L)));
        Assertions.assertEquals(OptionalLong.of(990L), s2.watermarkMillis());

        WatermarkState s3 = s2.registerPartition(3L, 0L, 1020L)
                .commitTransaction(POLICY, 1030L, Map.of(1L, OptionalLong.of(1050L)));
        Assertions.assertEquals(OptionalLong.of(990L), s3.watermarkMillis());
    }

    @Test
    public void testIdleReactivationDeleteAndNoRegression() {
        WatermarkState s = WatermarkState.empty()
                .registerPartition(1L, 0L, 1000L)
                .registerPartition(2L, 0L, 1000L)
                .commitTransaction(POLICY, 1010L, Map.of(1L, OptionalLong.of(1000L)));

        WatermarkState notCaughtUp = s.advanceIdle(POLICY, 1200L, Set.of());
        Assertions.assertFalse(notCaughtUp.partitions().get(2L).idle());
        Assertions.assertTrue(notCaughtUp.watermarkMillis().isEmpty());

        WatermarkState beforeTimeout = s.advanceIdle(POLICY, 1099L, Set.of(2L));
        Assertions.assertFalse(beforeTimeout.partitions().get(2L).idle());
        Assertions.assertTrue(beforeTimeout.watermarkMillis().isEmpty());

        WatermarkState p2Idle = s.advanceIdle(POLICY, 1100L, Set.of(2L));
        Assertions.assertTrue(p2Idle.partitions().get(2L).idle());
        Assertions.assertEquals(OptionalLong.of(990L), p2Idle.watermarkMillis());

        WatermarkState allIdle = p2Idle.advanceIdle(POLICY, 1300L, Set.of(1L, 2L));
        Assertions.assertTrue(allIdle.partitions().get(1L).idle());
        Assertions.assertEquals(OptionalLong.of(990L), allIdle.watermarkMillis());

        WatermarkState reactivatedByDelete = allIdle.commitTransaction(
                POLICY, 1310L, Map.of(2L, OptionalLong.empty()));
        Assertions.assertFalse(reactivatedByDelete.partitions().get(2L).idle());
        Assertions.assertTrue(reactivatedByDelete.partitions().get(2L).maxEventMillis().isEmpty());
        Assertions.assertEquals(OptionalLong.of(990L), reactivatedByDelete.watermarkMillis());

        WatermarkState reactivatedOlder = reactivatedByDelete.commitTransaction(
                POLICY, 1320L, Map.of(2L, OptionalLong.of(950L)));
        Assertions.assertEquals(OptionalLong.of(950L), reactivatedOlder.partitions().get(2L).maxEventMillis());
        Assertions.assertEquals(OptionalLong.of(990L), reactivatedOlder.watermarkMillis());
    }

    @Test
    public void testValidationLeavesPriorStateUntouched() {
        WatermarkState base = WatermarkState.empty()
                .registerPartition(1L, 0L, 1000L)
                .commitTransaction(POLICY, 1000L, Map.of(1L, OptionalLong.of(1000L)));
        WatermarkState snapshot = WatermarkState.restore(base.watermarkMillis(), base.partitions());

        Assertions.assertThrows(IllegalArgumentException.class,
                () -> base.commitTransaction(POLICY, 1010L, Map.of(99L, OptionalLong.of(1005L))));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> base.advanceIdle(POLICY, 1200L, Set.of(99L)));
        Assertions.assertThrows(IllegalArgumentException.class, () -> base.commitTransaction(
                POLICY, 1010L, Map.of(1L, OptionalLong.of(1200L))));
        Assertions.assertEquals(snapshot, base);
    }

    @Test
    public void testSnapshotRestoreInvariantsAndEquality() {
        Map<Long, WatermarkState.PartitionProgress> mutable = new HashMap<>();
        mutable.put(1L, new WatermarkState.PartitionProgress(0L, OptionalLong.of(1000L), false, 1000L));
        WatermarkState restored = WatermarkState.restore(OptionalLong.of(990L), mutable);
        mutable.clear();

        WatermarkState built = WatermarkState.empty()
                .registerPartition(1L, 0L, 1000L)
                .commitTransaction(POLICY, 1000L, Map.of(1L, OptionalLong.of(1000L)));
        Assertions.assertEquals(built, restored);
        Assertions.assertEquals(built.hashCode(), restored.hashCode());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> restored.partitions().clear());

        Assertions.assertThrows(IllegalArgumentException.class,
                () -> WatermarkState.restore(OptionalLong.of(100L), Map.of()));
        Map<Long, WatermarkState.PartitionProgress> unknownOnly = Map.of(
                1L, new WatermarkState.PartitionProgress(0L, OptionalLong.empty(), false, 1000L));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> WatermarkState.restore(OptionalLong.of(100L), unknownOnly));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> new WatermarkState.PartitionProgress(0L, OptionalLong.empty(), false, -1L));
    }
}

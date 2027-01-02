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

import org.apache.doris.mtmv.ivm.window.EventTimePolicy.Phase;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.OptionalLong;

class EventTimePolicyTest {

    @Test
    void constructorValidation() {
        EventTimePolicy zeroBound = new EventTimePolicy(0, 0, 1, 0);
        Assertions.assertEquals(0, zeroBound.disorderMillis());
        Assertions.assertEquals(1, zeroBound.idleMillis());

        Assertions.assertThrows(IllegalArgumentException.class, () -> new EventTimePolicy(-1, 0, 1, 0));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new EventTimePolicy(0, -1, 1, 0));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new EventTimePolicy(0, 0, 0, 0));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new EventTimePolicy(0, 0, -5, 0));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new EventTimePolicy(0, 0, 1, -1));
    }

    @Test
    void columnValidation() {
        Assertions.assertDoesNotThrow(() -> EventTimePolicy.validateColumn(false, true, 3, "UTC"));
        Assertions.assertDoesNotThrow(() -> EventTimePolicy.validateColumn(false, true, 3, "Z"));
        Assertions.assertDoesNotThrow(() -> EventTimePolicy.validateColumn(false, true, 3, "+00:00"));

        Assertions.assertThrows(IllegalArgumentException.class,
                () -> EventTimePolicy.validateColumn(true, true, 3, "UTC"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> EventTimePolicy.validateColumn(false, false, 3, "UTC"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> EventTimePolicy.validateColumn(false, true, 0, "UTC"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> EventTimePolicy.validateColumn(false, true, 6, "UTC"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> EventTimePolicy.validateColumn(false, true, 3, null));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> EventTimePolicy.validateColumn(false, true, 3, ""));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> EventTimePolicy.validateColumn(false, true, 3, "GMT"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> EventTimePolicy.validateColumn(false, true, 3, "Etc/GMT"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> EventTimePolicy.validateColumn(false, true, 3, "Europe/London"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> EventTimePolicy.validateColumn(false, true, 3, "-00:00"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> EventTimePolicy.validateColumn(false, true, 3, "utc"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> EventTimePolicy.validateColumn(false, true, 3, "+08:00"));
    }

    @Test
    void validateEventThresholdAndOverflow() {
        EventTimePolicy p = new EventTimePolicy(10, 50, 100, 20);
        Assertions.assertDoesNotThrow(() -> p.validateEvent(100, 100));
        Assertions.assertDoesNotThrow(() -> p.validateEvent(150, 100));
        Assertions.assertThrows(IllegalArgumentException.class, () -> p.validateEvent(151, 100));
        Assertions.assertDoesNotThrow(() -> p.validateEvent(Long.MAX_VALUE, Long.MAX_VALUE - 10));
        Assertions.assertThrows(IllegalArgumentException.class, () -> p.validateEvent(Long.MIN_VALUE + 51, Long.MIN_VALUE));
        Assertions.assertDoesNotThrow(() -> p.validateEvent(Long.MIN_VALUE + 50, Long.MIN_VALUE));

        EventTimePolicy maxFuture = new EventTimePolicy(0, Long.MAX_VALUE, 1, 0);
        Assertions.assertDoesNotThrow(() -> maxFuture.validateEvent(-1L, Long.MIN_VALUE));
        Assertions.assertThrows(IllegalArgumentException.class, () -> maxFuture.validateEvent(0L, Long.MIN_VALUE));
        Assertions.assertDoesNotThrow(() -> maxFuture.validateEvent(Long.MAX_VALUE, 1L));
    }

    @Test
    void candidateWatermarkAndSaturation() {
        EventTimePolicy p = new EventTimePolicy(10, 0, 1, 0);
        Assertions.assertEquals(90L, p.candidateWatermark(100L));
        Assertions.assertEquals(Long.MIN_VALUE, p.candidateWatermark(Long.MIN_VALUE + 10));
        Assertions.assertEquals(Long.MIN_VALUE, p.candidateWatermark(Long.MIN_VALUE + 9));
        Assertions.assertEquals(Long.MIN_VALUE, p.candidateWatermark(Long.MIN_VALUE));

        EventTimePolicy maxDisorder = new EventTimePolicy(Long.MAX_VALUE, 0, 1, 0);
        Assertions.assertEquals(Long.MIN_VALUE, maxDisorder.candidateWatermark(-1L));
        Assertions.assertEquals(Long.MIN_VALUE, maxDisorder.candidateWatermark(-2L));
        Assertions.assertEquals(0L, maxDisorder.candidateWatermark(Long.MAX_VALUE));
    }

    @Test
    void idleDetection() {
        EventTimePolicy p = new EventTimePolicy(0, 0, 500, 0);
        Assertions.assertFalse(p.isIdle(499, true));
        Assertions.assertTrue(p.isIdle(500, true));
        Assertions.assertTrue(p.isIdle(501, true));
        Assertions.assertFalse(p.isIdle(500, false));
        Assertions.assertThrows(IllegalArgumentException.class, () -> p.isIdle(-1, true));
    }

    @Test
    void phaseTransitionsGraceZeroAndOverflow() {
        EventTimePolicy p = new EventTimePolicy(0, 0, 1, 30);
        Assertions.assertThrows(NullPointerException.class, () -> p.phase(null, 100));
        Assertions.assertEquals(Phase.PROVISIONAL, p.phase(OptionalLong.empty(), 100));
        Assertions.assertEquals(Phase.PROVISIONAL, p.phase(OptionalLong.of(99), 100));
        Assertions.assertEquals(Phase.CORRECTABLE, p.phase(OptionalLong.of(100), 100));
        Assertions.assertEquals(Phase.CORRECTABLE, p.phase(OptionalLong.of(129), 100));
        Assertions.assertEquals(Phase.FINAL, p.phase(OptionalLong.of(130), 100));
        Assertions.assertEquals(Phase.FINAL, p.phase(OptionalLong.of(200), 100));

        Assertions.assertEquals(Phase.CORRECTABLE, p.phase(OptionalLong.of(Long.MAX_VALUE), Long.MAX_VALUE - 10));

        EventTimePolicy maxGrace = new EventTimePolicy(0, 0, 1, Long.MAX_VALUE);
        Assertions.assertEquals(Phase.CORRECTABLE, maxGrace.phase(OptionalLong.of(-2L), Long.MIN_VALUE));
        Assertions.assertEquals(Phase.FINAL, maxGrace.phase(OptionalLong.of(-1L), Long.MIN_VALUE));
        Assertions.assertEquals(Phase.FINAL, maxGrace.phase(OptionalLong.of(0L), Long.MIN_VALUE));
        Assertions.assertEquals(Phase.FINAL, maxGrace.phase(OptionalLong.of(Long.MAX_VALUE), Long.MIN_VALUE));

        EventTimePolicy zeroGrace = new EventTimePolicy(0, 0, 1, 0);
        Assertions.assertEquals(Phase.PROVISIONAL, zeroGrace.phase(OptionalLong.of(99), 100));
        Assertions.assertEquals(Phase.FINAL, zeroGrace.phase(OptionalLong.of(100), 100));
        Assertions.assertEquals(Phase.FINAL, zeroGrace.phase(OptionalLong.of(101), 100));
        Assertions.assertEquals(Phase.FINAL, zeroGrace.phase(OptionalLong.of(Long.MAX_VALUE), Long.MAX_VALUE));
    }
}

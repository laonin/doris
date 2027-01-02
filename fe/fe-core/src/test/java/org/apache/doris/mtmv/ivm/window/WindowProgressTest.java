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

import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Cut;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.OptionalLong;

class WindowProgressTest {
    private static WindowProgress sample(OptionalLong wm, long ev) {
        Map<Long, WatermarkState.PartitionProgress> m = new HashMap<>();
        m.put(9L, new WatermarkState.PartitionProgress(2, OptionalLong.of(ev), true, 7));
        m.put(3L, new WatermarkState.PartitionProgress(1, OptionalLong.empty(), false, 5));
        return new WindowProgress(new Cut(1, 2, 3), new WatermarkState(wm, m));
    }

    private static byte[] bytes(WindowProgress p, int max) throws IOException {
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        p.write(new DataOutputStream(b), max);
        return b.toByteArray();
    }

    private static WindowProgress read(byte[] b, int max) throws IOException {
        return WindowProgress.read(new DataInputStream(new ByteArrayInputStream(b)), max);
    }

    @Test
    void roundTripIsDeterministicAndKeepsMinValue() throws IOException {
        WindowProgress p = sample(OptionalLong.of(Long.MIN_VALUE), Long.MIN_VALUE);
        byte[] a = bytes(p, 4);
        WindowProgress r = read(a, 4);
        Assertions.assertArrayEquals(a, bytes(r, 4));
        Assertions.assertEquals(Long.MIN_VALUE, r.state().watermarkMillis().getAsLong());
        Assertions.assertEquals(p, r);
    }

    @Test
    void unknownWatermarkStaysUnknown() throws IOException {
        Assertions.assertTrue(read(bytes(sample(OptionalLong.empty(), 4), 4), 4).state().watermarkMillis().isEmpty());
    }

    @Test
    void rejectsWatermarkAboveMaxEvent() {
        Assertions.assertThrows(IOException.class, () -> bytes(sample(OptionalLong.of(5), 4), 4));
    }

    @Test
    void enforcesBoundOnWriteAndRead() throws IOException {
        WindowProgress p = sample(OptionalLong.empty(), 4);
        Assertions.assertThrows(IOException.class, () -> bytes(p, 1));
        byte[] b = bytes(p, 4);
        Assertions.assertThrows(IOException.class, () -> read(b, 1));
    }

    @Test
    void rejectsVersionTruncationAndBadFlags() throws IOException {
        byte[] b = bytes(sample(OptionalLong.empty(), 4), 4);
        byte[] v = b.clone();
        v[0] = 2;
        Assertions.assertThrows(IOException.class, () -> read(v, 4));
        Assertions.assertThrows(IOException.class, () -> read(Arrays.copyOf(b, b.length - 1), 4));
        byte[] f = b.clone();
        f[25] = 2;
        Assertions.assertThrows(IOException.class, () -> read(f, 4));
    }

    @Test
    void recoveryPreservesIdleDecisionAndClassification() throws IOException {
        WindowProgress original = sample(OptionalLong.of(5), 9);
        WindowProgress restored = read(bytes(original, 2), 2);
        EventTimePolicy policy = new EventTimePolicy(1, 5, 10, 20);
        Map<Long, OptionalLong> events = Map.of(9L, OptionalLong.of(2), 3L, OptionalLong.of(14));
        WatermarkState next = restored.state().commitTransaction(policy, 14, events);
        Assertions.assertEquals(original.state().commitTransaction(policy, 14, events), next);
        Assertions.assertEquals(OptionalLong.of(8), next.watermarkMillis());
        Assertions.assertThrows(IllegalArgumentException.class, () -> restored.state().registerPartition(9, 3, 20));
    }

    @Test
    void rejectsDuplicateIds() throws IOException {
        byte[] b = bytes(sample(OptionalLong.empty(), 4), 4);
        byte[] d = b.clone();
        int first = 1 + 24 + 1 + 4;
        // The first partition has no maximum, so the optional value is only its presence byte.
        int second = first + 8 + 8 + 1 + 1 + 8;
        System.arraycopy(d, first, d, second, 8);
        Assertions.assertThrows(IOException.class, () -> read(d, 4));
    }
}

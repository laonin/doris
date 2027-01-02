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
import org.apache.doris.mtmv.ivm.window.WindowRepairState.Component;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Cut;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.zip.CRC32C;

class WindowCommitTest {
    private static WindowCommit commit(long txn, long prev, long from, long to, long generation, long wm) {
        WatermarkState state = WatermarkState.restore(OptionalLong.of(wm), Map.of(3L,
                new WatermarkState.PartitionProgress(generation, OptionalLong.of(100), false, 20)));
        WindowProgress progress = new WindowProgress(new Cut(12, 2, to), state);
        Set<Key<String>> keys = Set.of(new Key<>(null, -5, 0), new Key<>("零\0😀", 1, 4));
        return new WindowCommit(9, txn, prev, 7, from, progress, WindowRepairState.restore(2, to,
                Set.of(new Component<>(keys, 1, to), new Component<>(Set.of(new Key<>("", 1, 4)), 2, 2))));
    }

    @Test
    void preservesProgressAndAllPendingComponents() throws Exception {
        WindowCommit original = commit(21, 0, 0, 80, 1, 2);
        WindowCommit restored = WindowCommit.decode(original.encode());
        Assertions.assertEquals(original.next(), restored.next());
        Assertions.assertEquals(original.repairs().components(), restored.repairs().components());
        Assertions.assertEquals(original.encode(), restored.encode());
    }

    @Test
    void legacyConstructorKeepsTheOriginalV1Bytes() throws Exception {
        String golden = "AQAAAAAAAAAJAAAAAAAAABUAAAAAAAAAAAAAAAAAAAAHAAAAAAAAAAABAAAAAAAAAAwAAAAAAAAAAgAAAAAAAABQAQA"
                + "AAAAAAAACAAAAAQAAAAAAAAADAAAAAAAAAAEBAAAAAAAAAGQAAAAAAAAAABQAAAACAAAAAAAAAAEAAAAAAAAAUAAAAA"
                + "IA//////////sAAAAAAAAAAAEAC+mbtsCA7aC97biAAAAAAAAAAAEAAAAAAAAABAAAAAAAAAACAAAAAAAAAAIAAAABA"
                + "QAAAAAAAAAAAAEAAAAAAAAABNy2PBg=";
        WindowCommit legacy = commit(21, 0, 0, 80, 1, 2);
        Assertions.assertEquals(golden, legacy.encode());
        WindowCommit restored = WindowCommit.decode(golden);
        Assertions.assertNull(restored.sourceIdentity());
        Assertions.assertEquals(golden, restored.encode());
    }

    @Test
    void v2RoundTripsExactlyOneCanonicalIdentity() throws Exception {
        WindowCommit legacy = commit(21, 0, 0, 80, 1, 2);
        WindowCommit current = withIdentity(legacy, "0a".repeat(32));
        String payload = current.encode();
        WindowCommit restored = WindowCommit.decode(payload);
        Assertions.assertEquals(2, Base64.getDecoder().decode(payload)[0]);
        Assertions.assertEquals(current.sourceIdentity(), restored.sourceIdentity());
        Assertions.assertEquals(current.next(), restored.next());
        Assertions.assertEquals(current.repairs().components(), restored.repairs().components());
        Assertions.assertEquals(payload, restored.encode());
        for (String invalid : new String[] {"", "a".repeat(63), "0A".repeat(32), "z".repeat(64)}) {
            Assertions.assertThrows(IllegalArgumentException.class, () -> withIdentity(legacy, invalid));
        }

        byte[] uppercase = Base64.getDecoder().decode(payload);
        uppercase[1 + 5 * Long.BYTES] = 'A';
        Assertions.assertThrows(IOException.class, () -> WindowCommit.decode(withChecksum(uppercase)));
        byte[] missingIdentity = Base64.getDecoder().decode(legacy.encode());
        missingIdentity[0] = 2;
        Assertions.assertThrows(IOException.class, () -> WindowCommit.decode(withChecksum(missingIdentity)));
    }

    @Test
    void predecessorCannotChangeIdentityOrCrossFormats() {
        WindowCommit legacy = commit(21, 0, 0, 80, 1, 2);
        WindowCommit next = commit(22, 21, 80, 85, 1, 5);
        WindowCommit durable = withIdentity(legacy, "a".repeat(64));
        WindowCommit nextDurable = withIdentity(next, durable.sourceIdentity());
        durable.checkPredecessor(null);
        nextDurable.checkPredecessor(durable);
        next.checkPredecessor(legacy);
        Assertions.assertThrows(IllegalStateException.class, () -> next.checkPredecessor(durable));
        Assertions.assertThrows(IllegalStateException.class, () -> nextDurable.checkPredecessor(legacy));
        Assertions.assertThrows(IllegalStateException.class,
                () -> withIdentity(next, "b".repeat(64)).checkPredecessor(durable));
    }

    private static WindowCommit withIdentity(WindowCommit original, String identity) {
        return new WindowCommit(original.viewId(), original.transactionId(), original.previousTransactionId(),
                original.epoch(), original.previousTso(), original.next(), original.repairs(), identity);
    }

    private static String withChecksum(byte[] bytes) {
        CRC32C checksum = new CRC32C();
        int size = bytes.length - Integer.BYTES;
        checksum.update(bytes, 0, size);
        ByteBuffer.wrap(bytes).putInt(size, (int) checksum.getValue());
        return Base64.getEncoder().encodeToString(bytes);
    }

    @Test
    void rejectsTruncationUnknownFormatAndCorruption() throws Exception {
        String value = commit(21, 0, 0, 80, 1, 2).encode();
        Assertions.assertThrows(IOException.class, () -> WindowCommit.decode(value.substring(0, value.length() - 5)));
        for (int offset : new int[] {0, 8, 25, 73, 99}) {
            byte[] bytes = Base64.getDecoder().decode(value);
            bytes[offset] ^= 3;
            Assertions.assertThrows(IOException.class,
                    () -> WindowCommit.decode(Base64.getEncoder().encodeToString(bytes)));
        }
        Assertions.assertThrows(IOException.class, () -> WindowCommit.decode("A".repeat(800000)));
    }

    @Test
    void rejectsGapStaleWriterRecreatedPartitionAndProgressRegression() {
        WindowCommit base = commit(21, 0, 0, 80, 1, 2);
        base.checkPredecessor(null);
        commit(22, 21, 80, 85, 1, 5).checkPredecessor(base);
        Assertions.assertThrows(IllegalStateException.class, () -> base.checkPredecessor(base));
        Assertions.assertThrows(IllegalStateException.class,
                () -> commit(22, 21, 80, 85, 1, 5).checkPredecessor(null));
        Assertions.assertThrows(IllegalStateException.class,
                () -> commit(22, 21, 81, 85, 1, 5).checkPredecessor(base));
        Assertions.assertThrows(IllegalStateException.class,
                () -> commit(22, 19, 80, 85, 1, 5).checkPredecessor(base));
        Assertions.assertThrows(IllegalStateException.class,
                () -> commit(22, 21, 80, 85, 9, 5).checkPredecessor(base));
        Assertions.assertThrows(IllegalStateException.class,
                () -> commit(22, 21, 80, 85, 1, 1).checkPredecessor(base));
    }

    @Test
    void rejectsOversizedKeysAndMismatchedRepairBoundary() {
        WindowCommit base = commit(21, 0, 0, 80, 1, 2);
        Component<String> bad = new Component<>(Set.of(new Key<>("x".repeat(1025), 1, 2)), 1, 80);
        Assertions.assertThrows(IOException.class, () -> new WindowCommit(9, 21, 0, 7, 0, base.next(),
                WindowRepairState.restore(2, 80, Set.of(bad))).encode());
        Assertions.assertThrows(IllegalArgumentException.class, () -> new WindowCommit(9, 21, 0, 7, 0, base.next(),
                WindowRepairState.restore(2, 79, Set.of())));
    }
}

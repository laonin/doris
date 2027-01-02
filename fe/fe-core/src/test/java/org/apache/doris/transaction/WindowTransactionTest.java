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

package org.apache.doris.transaction;

import org.apache.doris.catalog.MTMV;
import org.apache.doris.mtmv.ivm.window.WatermarkState;
import org.apache.doris.mtmv.ivm.window.WindowCommit;
import org.apache.doris.mtmv.ivm.window.WindowProgress;
import org.apache.doris.mtmv.ivm.window.WindowPublication;
import org.apache.doris.mtmv.ivm.window.WindowRepairState;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Cut;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.transaction.TransactionState.LoadJobSourceType;
import org.apache.doris.transaction.TransactionState.TxnCoordinator;
import org.apache.doris.transaction.TransactionState.TxnSourceType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.List;
import java.util.Map;
import java.util.Set;

class WindowTransactionTest {
    private static WindowCommit commit(long txn, long previous, long from, long to) {
        WindowProgress progress = new WindowProgress(new Cut(4, 2, to),
                WatermarkState.empty().registerPartition(5, 1, 0));
        return new WindowCommit(3, txn, previous, 9, from, progress, WindowRepairState.restore(2, to, Set.of()));
    }

    private static TransactionState state(long txn) {
        return new TransactionState(1, List.of(3L), txn, "result", null,
                LoadJobSourceType.FRONTEND, new TxnCoordinator(TxnSourceType.FE, 0, "127.0.0.1", 1), -1, 5000);
    }

    @Test
    void onlyTheOwningTransactionMayStageBeforeCommit() throws Exception {
        TransactionState txn = state(20);
        Assertions.assertThrows(IllegalStateException.class, () -> txn.attachWindowCommit(commit(19, 0, 0, 8)));
        txn.attachWindowCommit(commit(20, 0, 0, 8));
        Assertions.assertThrows(IllegalStateException.class, () -> txn.attachWindowCommit(commit(20, 0, 0, 9)));
        txn.setTransactionStatus(TransactionStatus.COMMITTED);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        txn.write(new DataOutputStream(bytes));
        TransactionState restored = TransactionState.read(new DataInputStream(
                new ByteArrayInputStream(bytes.toByteArray())));
        Assertions.assertEquals(txn.getWindowCommit(), restored.getWindowCommit());
        Assertions.assertEquals(TransactionStatus.COMMITTED, restored.getTransactionStatus());
        TransactionState aborted = state(21);
        aborted.setTransactionStatus(TransactionStatus.ABORTED);
        Assertions.assertThrows(IllegalStateException.class, () -> aborted.attachWindowCommit(commit(21, 0, 0, 8)));
    }

    @Test
    void validatesWriteLockActualSinkEpochAndConcurrentPublication() throws Exception {
        MTMV mv = new MTMV();
        mv.setId(3);
        mv.getIvmInfo().setEnableIvm(true);
        TransactionState txn = state(20);
        txn.attachWindowCommit(commit(20, 0, 0, 8));
        Map<Long, Set<Long>> written = Map.of(3L, Set.of(100L));
        Assertions.assertThrows(TransactionCommitFailedException.class,
                () -> WindowTransaction.validate(txn, List.of(mv), written, 9, false));
        mv.writeLock();
        try {
            WindowTransaction.validate(txn, List.of(mv), written, 9, false);
            Assertions.assertThrows(TransactionCommitFailedException.class,
                    () -> WindowTransaction.validate(txn, List.of(mv), Map.of(), 9, false));
            Assertions.assertThrows(TransactionCommitFailedException.class,
                    () -> WindowTransaction.validate(txn, List.of(mv), written, 10, false));
            Assertions.assertThrows(TransactionCommitFailedException.class,
                    () -> WindowTransaction.validate(txn, List.of(mv), written, 9, true));
            mv.installWindowPublication(WindowPublication.empty().advance(txn.getWindowCommit(), 20, 3, false));
            TransactionState stale = state(21);
            stale.attachWindowCommit(commit(21, 0, 0, 8));
            Assertions.assertThrows(TransactionCommitFailedException.class,
                    () -> WindowTransaction.validate(stale, List.of(mv), written, 9, false));
        } finally {
            mv.writeUnlock();
        }
    }

    @Test
    void consumesOneSequencePrefixPerReservationEvenWithReplay() throws Exception {
        MTMV mv = new MTMV();
        mv.setId(3);
        mv.getIvmInfo().setEnableIvm(true);
        String first = commit(20, 0, 0, 8).encode();
        String second = commit(21, 20, 8, 15).encode();
        mv.writeLock();
        try {
            long prefix = mv.getNextSequencePrefix();
            WindowPublication state = WindowPublication.empty().advance(first, 20, 3, false);
            new WindowTransaction.Transition(mv, state).install();
            Assertions.assertEquals(prefix + 1, mv.getNextSequencePrefix());
            new WindowTransaction.Transition(mv, state.advance(first, 20, 3, false)).install();
            WindowPublication published = state.advance(first, 20, 3, true);
            new WindowTransaction.Transition(mv, published).install();
            Assertions.assertEquals(prefix + 1, mv.getNextSequencePrefix());
            new WindowTransaction.Transition(mv, published.advance(second, 21, 3, false)).install();
            Assertions.assertEquals(prefix + 2, mv.getNextSequencePrefix());
        } finally {
            mv.writeUnlock();
        }
    }

    @Test
    void catalogImagePreservesReservationUntilMatchingVisibleRecord() throws Exception {
        WindowPublication clean = WindowPublication.empty();
        String first = commit(20, 0, 0, 8).encode();
        String second = commit(23, 20, 8, 12).encode();
        Assertions.assertThrows(IllegalStateException.class, () -> clean.advance(first, 20, 3, true));
        WindowPublication pending = clean.advance(first, 20, 3, false);
        Assertions.assertNull(pending.visible());
        WindowPublication image = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(pending), WindowPublication.class);
        Assertions.assertTrue(image.publishing());
        Assertions.assertNull(image.visible());
        Assertions.assertSame(image, image.advance(first, 20, 3, false));
        Assertions.assertThrows(IllegalStateException.class, () -> image.advance(second, 23, 3, false));
        Assertions.assertThrows(IllegalStateException.class,
                () -> image.advance(commit(20, 0, 0, 9).encode(), 20, 3, true));
        WindowPublication published = image.advance(first, 20, 3, true);
        Assertions.assertSame(published, published.advance(first, 20, 3, true));
        Assertions.assertSame(published, published.advance(first, 20, 3, false));
        Assertions.assertFalse(published.publishing());
        WindowPublication next = published.advance(second, 23, 3, false);
        Assertions.assertEquals(8, next.visible().next().cut().throughTso());
        Assertions.assertEquals(12, next.advance(second, 23, 3, true).visible().next().cut().throughTso());
        Assertions.assertThrows(IllegalStateException.class, () -> next.advance(second, 23, 4, true));
    }
}

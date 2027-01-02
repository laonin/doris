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

import org.apache.doris.catalog.MTMV;
import org.apache.doris.load.loadv2.LoadJob;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Key;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.State;
import org.apache.doris.mtmv.ivm.window.WindowRefreshBatch.Candidate;
import org.apache.doris.mtmv.ivm.window.WindowRefreshBatch.Replacement;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Cut;
import org.apache.doris.task.LoadEtlTask;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TransactionState.LoadJobSourceType;
import org.apache.doris.transaction.TransactionState.TxnCoordinator;
import org.apache.doris.transaction.TransactionState.TxnSourceType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

class WindowResultListenerTest {
    private static Candidate<String> candidate(long from) {
        WatermarkState state = WatermarkState.empty().registerPartition(8, 8, 0);
        WindowProgress start = new WindowProgress(new Cut(7, 1, from), state);
        WindowProgress end = new WindowProgress(new Cut(7, 1, 9), state);
        Replacement insert = new Replacement(Optional.empty(), Optional.of(new State(1, 1, BigDecimal.ONE)));
        Replacement delete = new Replacement(insert.after(), Optional.empty());
        return new Candidate<>(start, end, WindowRepairState.restore(1, 9, Set.of()),
                Map.of(new Key<>("first", 0, 100), insert, new Key<>("second", 0, 100), delete), 1);
    }

    private static Map<String, String> counters(int loaded, int filtered, int skipped) {
        return Map.of(LoadEtlTask.DPP_NORMAL_ALL, "" + loaded, LoadEtlTask.DPP_ABNORMAL_ALL,
                "" + filtered, LoadJob.UNSELECTED_ROWS, "" + skipped);
    }

    private static TransactionState txn() {
        return new TransactionState(1, List.of(3L), 11, "result", null,
                LoadJobSourceType.FRONTEND, new TxnCoordinator(TxnSourceType.FE, 0, "127.0.0.1", 1), -1, 5000);
    }

    @Test
    void nativeInsertBindsTheExactSourceLayoutToItsJournal() throws Exception {
        MTMV view = new MTMV();
        view.setId(3);
        var topology = new WindowSourceFence.Topology(7, 42, 1, 9, 10, 3, 5,
                Map.of(8L, new WindowSourceFence.Layout("p1", Map.of(11L, 12L))));
        var listener = new WindowResultListener(view, candidate(0), 6, 0, topology);
        listener.attach(txn(), counters(2, 0, 0));
        var checkpoint = listener.attempt().orElseThrow().checkpoint();
        Assertions.assertEquals(WindowSourceIdentity.of(topology),
                WindowCommit.decode(checkpoint.encode()).sourceIdentity());
        var mismatch = new WindowSourceFence.Topology(7, 42, 1, 9, 10, 3, 5, Map.of());
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> new WindowResultListener(view, candidate(0), 6, 0, mismatch));
    }

    @Test
    void onlyInitialInsertsCanPublishWithoutDetailTransactions() {
        MTMV view = new MTMV();
        view.setId(3);
        Candidate<String> batch = candidate(0);
        Key<String> first = new Key<>("first", 0, 100);
        Candidate<String> base = new Candidate<>(batch.expected(), batch.next(), batch.repairs(),
                Map.of(first, batch.replacements().get(first)), 0);
        Assertions.assertDoesNotThrow(() -> new WindowResultListener(view, base, 6, 0));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new WindowResultListener(view, base, 6, 2));
        var mixed = new Candidate<>(batch.expected(), batch.next(), batch.repairs(), batch.replacements(), 0);
        Assertions.assertThrows(IllegalArgumentException.class, () -> new WindowResultListener(view, mixed, 6, 0));
    }

    @Test
    void countMismatchFilteredRowsAndRetriesCannotAdvance() throws Exception {
        MTMV view = new MTMV();
        view.setId(3);
        Candidate<String> batch = candidate(0);
        WindowResultListener listener = new WindowResultListener(view, batch, 6, 0);
        TransactionState txn = txn();
        Assertions.assertTrue(listener.attempt().isEmpty());
        Assertions.assertThrows(IllegalStateException.class, () -> listener.attach(txn, Map.of()));
        Assertions.assertThrows(IllegalStateException.class, () -> listener.attach(txn, counters(1, 0, 0)));
        Assertions.assertThrows(IllegalStateException.class, () -> listener.attach(txn, counters(2, 1, 0)));
        Assertions.assertThrows(IllegalStateException.class, () -> listener.attach(txn, counters(2, 0, 1)));
        listener.attach(txn, counters(2, 0, 0));
        WindowRecovery.Attempt attempt = listener.attempt().orElseThrow();
        Assertions.assertEquals(txn.getDbId(), attempt.databaseId());
        Assertions.assertEquals(batch.expected(), attempt.predecessor());
        Assertions.assertEquals(txn.getTransactionId(), attempt.checkpoint().transactionId());
        Assertions.assertEquals(batch.next(), attempt.checkpoint().next());
        Assertions.assertThrows(IllegalStateException.class, () -> listener.attach(txn(), counters(2, 0, 0)));
        Assertions.assertThrows(IllegalStateException.class, listener::requireVisible);
        String payload = new WindowCommit(3, 11, 0, 6, 0, batch.next(), batch.repairs()).encode();
        view.writeLock();
        try {
            WindowPublication pending = WindowPublication.empty().advance(payload, 11, 3, false);
            view.installWindowPublication(pending);
            Assertions.assertThrows(IllegalStateException.class, listener::requireVisible);
            view.installWindowPublication(pending.advance(payload, 11, 3, true));
            Assertions.assertEquals(11, listener.requireVisible().transactionId());
            Assertions.assertThrows(IllegalStateException.class, () -> new WindowResultListener(view, batch, 6, 0));
        } finally {
            view.writeUnlock();
        }
    }

    @Test
    void cannotStartFromMissingHistoryOrStaleSequence() {
        MTMV view = new MTMV();
        view.setId(3);
        Assertions.assertThrows(IllegalStateException.class,
                () -> new WindowResultListener(view, candidate(1), 6, 0));
        WindowResultListener listener = new WindowResultListener(view, candidate(0), 6, 0);
        view.getIvmInfo().advanceSequencePrefix();
        Assertions.assertThrows(IllegalStateException.class, () -> listener.attach(txn(), counters(2, 0, 0)));
    }
}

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

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.Table;
import org.apache.doris.common.Config;
import org.apache.doris.mtmv.ivm.window.WindowCommit;
import org.apache.doris.mtmv.ivm.window.WindowPublication;

import java.util.List;
import java.util.Map;
import java.util.Set;

/** The result transaction owns the only copy of the next checkpoint until the catalog is updated. */
final class WindowTransaction {
    private WindowTransaction() {
    }

    static void validate(TransactionState txn, List<Table> tables, Map<Long, Set<Long>> written,
            long epoch, boolean twoPhase) throws TransactionCommitFailedException {
        if (txn.getWindowCommit() == null) {
            return;
        }
        if (twoPhase || Config.isCloudMode() || txn.getSubTxnIds() != null
                || (txn.getStreamUpdateInfos() != null && !txn.getStreamUpdateInfos().isEmpty())
                || tables.size() != 1 || !(tables.get(0) instanceof MTMV view)
                || !view.isIvm() || !view.isWriteLockHeldByCurrentThread()) {
            throw new TransactionCommitFailedException("Unsupported window publication target or transaction");
        }
        WindowCommit commit = WindowPublication.parse(txn.getWindowCommit());
        if (commit.transactionId() != txn.getTransactionId() || commit.viewId() != view.getId()
                || epoch != commit.epoch() || !txn.getTableIdList().equals(List.of(view.getId()))
                || written.size() != 1 || written.getOrDefault(view.getId(), Set.of()).isEmpty()) {
            throw new TransactionCommitFailedException("Window transaction has no matching result or writer epoch");
        }
        try {
            state(view).checkNext(commit);
        } catch (IllegalStateException e) {
            throw new TransactionCommitFailedException("Window publication conflict: " + e.getMessage(), e);
        }
    }

    private static WindowPublication state(MTMV view) {
        WindowPublication current = view.getWindowPublication();
        return current == null ? WindowPublication.empty() : current;
    }

    /** Validate before changing versions. The same table write lock protects both catalog updates. */
    static Transition prepare(TransactionState txn, Database db, boolean visible) {
        if (txn.getWindowCommit() == null) {
            return null;
        }
        if (txn.getTableIdList().size() != 1 || txn.getIdToTableCommitInfos().size() != 1) {
            throw new IllegalStateException("Expected one result table in window transaction");
        }
        long viewId = txn.getTableIdList().get(0);
        Table table = db.getTableNullable(viewId);
        if (table == null) {
            // A force-dropped view must never transfer its progress to a new view with the same name.
            return null;
        }
        TableCommitInfo info = txn.getIdToTableCommitInfos().get(viewId);
        if (!(table instanceof MTMV view) || !view.isIvm() || !view.isWriteLockHeldByCurrentThread()
                || info == null || info.getIdToPartitionCommitInfo().isEmpty()
                || !info.getIdToPartitionCommitInfo().keySet().stream().allMatch(id -> view.getPartition(id) != null)) {
            throw new IllegalStateException("Missing locked window result or partition");
        }
        WindowPublication next = state(view).advance(
                txn.getWindowCommit(), txn.getTransactionId(), viewId, visible);
        return new Transition(view, next);
    }

    record Transition(MTMV view, WindowPublication next) {
        void install() {
            // Only a new COMMITTED reservation consumes a sequence prefix. Replaying the same
            // journal record (even across a restored MTMV image) must never consume another.
            if (next.publishing() && next != view.getWindowPublication()) {
                view.getIvmInfo().advanceSequencePrefix();
            }
            view.installWindowPublication(next);
        }
    }
}

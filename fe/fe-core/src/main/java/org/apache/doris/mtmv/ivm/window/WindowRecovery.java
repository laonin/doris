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

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.common.Config;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TransactionStatus;
import org.apache.doris.transaction.WindowTxnEvidence;

import java.io.IOException;
import java.util.Optional;

/** Read-only reconciliation of a native result INSERT. Source continuity is the caller's responsibility. */
public final class WindowRecovery {
    public enum Status {
        VISIBLE,
        IN_FLIGHT,
        ABORTED,
        UNRESOLVED
    }

    /** Exact checkpoint and original predecessor of a bound result transaction. */
    public record Attempt(long databaseId, WindowProgress predecessor, WindowCommit checkpoint) {
        public Attempt {
            var cut = checkpoint.next().cut();
            if (databaseId <= 0 || (predecessor == null
                    && (checkpoint.previousTransactionId() != 0 || checkpoint.previousTso() != 0))
                    || (predecessor != null && (predecessor.cut().throughTso() != checkpoint.previousTso()
                    || predecessor.cut().sourceTableId() != cut.sourceTableId()
                    || predecessor.cut().viewGeneration() != cut.viewGeneration()))) {
                throw new IllegalArgumentException("Inconsistent window recovery attempt");
            }
        }
    }

    private WindowRecovery() {
    }

    /**
     * Discover a journaled result reservation after restart. An empty result does not authorize a retry.
     * A reservation without its matching COMMITTED transaction is an error.
     */
    public static Optional<Attempt> pendingResult(MTMV view, long ownerEpoch) {
        Env env = Env.getCurrentEnv();
        checkLeader(env, ownerEpoch);
        Database db = env.getInternalCatalog().getDbNullable(view.getQualifiedDbName());
        view.readLock();
        try {
            checkTarget(view, db);
            WindowPublication publication = view.getWindowPublication();
            if (publication == null || !publication.publishing()) {
                checkLeader(env, ownerEpoch);
                return Optional.empty();
            }
            String payload = publication.pendingPayload();
            if (payload == null) {
                throw new IllegalStateException("Window progress edit still awaits acknowledgement");
            }
            WindowCommit pending = WindowPublication.parse(payload);
            if (pending.viewId() != view.getId() || pending.epoch() > ownerEpoch) {
                throw new IllegalStateException("No matching durable window result reservation");
            }
            WindowCommit previous = publication.visible();
            pending.checkPredecessor(previous);
            Attempt attempt = new Attempt(db.getId(), previous == null ? null : previous.next(), pending);
            TransactionState txn = env.getGlobalTransactionMgr().getTransactionState(db.getId(),
                    pending.transactionId());
            if (matchingStatus(attempt, payload, txn) != TransactionStatus.COMMITTED) {
                throw new IllegalStateException("Window reservation lacks matching committed transaction evidence");
            }
            checkLeader(env, ownerEpoch);
            return Optional.of(attempt);
        } finally {
            view.readUnlock();
        }
    }

    /**
     * Reconcile an exact attempt under the current owner epoch. A new leader may observe an older writer.
     * Only ABORTED permits a retry, which must still pass the normal predecessor and owner checks.
     * Call outside metadata locks. No source scan, abort, publish, or journal write is performed.
     */
    public static Status reconcile(MTMV view, long ownerEpoch, Attempt attempt) throws IOException {
        Env env = Env.getCurrentEnv();
        checkLeader(env, ownerEpoch);
        WindowCommit checkpoint = attempt.checkpoint();
        if (checkpoint.viewId() != view.getId() || checkpoint.epoch() > ownerEpoch) {
            throw new IllegalStateException("Window recovery attempt belongs to another view or a later epoch");
        }
        String payload = checkpoint.encode();
        Database db = env.getInternalCatalog().getDbNullable(attempt.databaseId());
        var transactionMgr = env.getGlobalTransactionMgr();
        long id = checkpoint.transactionId();
        TransactionState orderedAbort = orderedAbort(
                transactionMgr.getTransactionState(attempt.databaseId(), id), attempt, payload);

        view.readLock();
        try {
            checkTarget(view, db);
            TransactionState txn = transactionMgr.getTransactionState(attempt.databaseId(), id);
            Status status = classify(view.getWindowPublication(), attempt, payload, txn, orderedAbort);
            checkLeader(env, ownerEpoch);
            return status;
        } finally {
            view.readUnlock();
        }
    }

    private static TransactionState orderedAbort(TransactionState txn, Attempt attempt, String payload) {
        if (txn == null || txn.getTransactionStatus() != TransactionStatus.ABORTED) {
            return null;
        }
        // Abort exposes ABORTED before enqueueing its edit. Wait for that critical section
        // outside table locks so a later retry cannot overtake the abort record.
        synchronized (txn) {
            return matchingStatus(attempt, payload, txn) == TransactionStatus.ABORTED ? txn : null;
        }
    }

    private static Status classify(WindowPublication publication, Attempt attempt, String payload,
            TransactionState txn, TransactionState orderedAbort) {
        TransactionStatus status = matchingStatus(attempt, payload, txn);
        if (publication != null && publication.isVisible(payload)) {
            // Exact durable catalog evidence survives transaction GC. A conflicting retained entry
            // still blocks recovery, as does a newer visible checkpoint below.
            return txn == null || status == TransactionStatus.VISIBLE ? Status.VISIBLE : Status.UNRESOLVED;
        }
        WindowCommit previous = publication == null ? null : publication.visible();
        if (!matchesPredecessor(attempt, previous)) {
            return Status.UNRESOLVED;
        }
        attempt.checkpoint().checkPredecessor(previous);
        if (publication != null && publication.publishing()) {
            return payload.equals(publication.pendingPayload()) && status == TransactionStatus.COMMITTED
                    ? Status.IN_FLIGHT : Status.UNRESOLVED;
        }
        if (status == TransactionStatus.ABORTED && txn == orderedAbort) {
            return Status.ABORTED;
        }
        return status == TransactionStatus.PREPARE ? Status.IN_FLIGHT : Status.UNRESOLVED;
    }

    private static boolean matchesPredecessor(Attempt attempt, WindowCommit previous) {
        WindowCommit checkpoint = attempt.checkpoint();
        if (previous == null) {
            return checkpoint.previousTransactionId() == 0 && checkpoint.previousTso() == 0;
        }
        return previous.viewId() == checkpoint.viewId() && previous.epoch() <= checkpoint.epoch()
                && previous.transactionId() == checkpoint.previousTransactionId()
                && previous.next().equals(attempt.predecessor());
    }

    private static TransactionStatus matchingStatus(Attempt attempt, String payload, TransactionState txn) {
        WindowCommit checkpoint = attempt.checkpoint();
        if (txn == null || txn.getTransactionId() != checkpoint.transactionId()
                || txn.getDbId() != attempt.databaseId()
                || !WindowTxnEvidence.hasPayload(txn, checkpoint.viewId(), payload)) {
            return TransactionStatus.UNKNOWN;
        }
        return txn.getTransactionStatus();
    }

    private static void checkTarget(MTMV view, Database db) {
        if (db == null || db.isDropped() || view.isDropped || db.getTableNullable(view.getId()) != view
                || !view.isIvm()) {
            throw new IllegalStateException("Window result view is no longer registered");
        }
    }

    private static void checkLeader(Env env, long ownerEpoch) {
        if (Config.isCloudMode() || !env.isMaster() || !env.isReady() || env.getEpoch() != ownerEpoch) {
            throw new IllegalStateException("Window recovery requires the current ready master epoch");
        }
    }
}

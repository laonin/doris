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

package org.apache.doris.mtmv.ivm;

import org.apache.doris.catalog.MTMV;
import org.apache.doris.mtmv.ivm.window.WindowRecovery;
import org.apache.doris.mtmv.ivm.window.WindowRecovery.Attempt;
import org.apache.doris.mtmv.ivm.window.WindowRefreshBatch.Candidate;
import org.apache.doris.mtmv.ivm.window.WindowRefreshInput.Snapshot;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Topology;

import java.io.IOException;
import java.util.Optional;

/**
 * A result INSERT passed its precommit listener but its caller did not receive a definitive response.
 * Keep this exact immutable batch with the serial owner until the native transaction is reconciled.
 */
public final class WindowPendingInsert extends Exception {
    private final MTMV view;
    private final Topology topology;
    private final Candidate<String> batch;
    private final Attempt attempt;
    private boolean resolved;

    WindowPendingInsert(MTMV view, Topology topology, Candidate<String> batch, Attempt attempt, Exception cause) {
        super("Window result needs reconciliation for transaction " + attempt.checkpoint().transactionId(), cause);
        this.view = view;
        this.topology = topology;
        this.batch = batch;
        this.attempt = attempt;
    }

    /** Only a confirmed abort permits a new poll without installing the exact acknowledged successor. */
    public Optional<Snapshot> recover(Snapshot previous) throws IOException {
        var checkpoint = attempt.checkpoint();
        if (resolved || (previous == null ? checkpoint.previousTransactionId() != 0
                : previous.checkpoint().transactionId() != checkpoint.previousTransactionId()
                        || !previous.checkpoint().next().equals(attempt.predecessor())
                        || !previous.topology().equals(topology))) {
            throw new IllegalStateException("Window recovery lost the original predecessor", this);
        }
        switch (WindowRecovery.reconcile(view, checkpoint.epoch(), attempt)) {
            case VISIBLE:
                Snapshot next = previous == null ? Snapshot.first(topology, batch, checkpoint)
                        : previous.advance(batch, checkpoint);
                resolved = true;
                return Optional.of(next);
            case ABORTED:
                resolved = true;
                return Optional.empty();
            case IN_FLIGHT:
                return Optional.empty();
            default:
                throw new IllegalStateException("Window transaction has no conclusive recovery evidence", this);
        }
    }

    public boolean isResolved() {
        return resolved;
    }
}

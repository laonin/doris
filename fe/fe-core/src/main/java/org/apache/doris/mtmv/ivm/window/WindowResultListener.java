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

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.common.Config;
import org.apache.doris.load.loadv2.LoadJob;
import org.apache.doris.mtmv.ivm.window.WindowRefreshBatch.Candidate;
import org.apache.doris.nereids.trees.plans.commands.insert.AbstractInsertExecutor;
import org.apache.doris.nereids.trees.plans.commands.insert.AbstractInsertExecutor.InsertExecutorListener;
import org.apache.doris.nereids.trees.plans.commands.insert.OlapInsertExecutor;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.task.LoadEtlTask;
import org.apache.doris.transaction.TransactionState;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Bind a staged batch to the statement-owned result transaction before its native commit. */
public final class WindowResultListener implements InsertExecutorListener {
    private final MTMV view;
    private final Candidate<String> batch;
    private final long previousTxn;
    private final String sourceIdentity;
    private final long epoch;
    private final long sequence;
    private volatile WindowRecovery.Attempt attempt;

    WindowResultListener(MTMV view, Candidate<String> batch, long epoch, long previousTxn) {
        this(view, batch, epoch, previousTxn, null);
    }

    public WindowResultListener(MTMV view, Candidate<String> batch, long epoch, long previousTxn,
            WindowSourceFence.Topology topology) {
        if (topology != null && (topology.tableId() != batch.next().cut().sourceTableId()
                || !topology.partitions().keySet().equals(batch.next().state().partitions().keySet()))) {
            throw new IllegalArgumentException("Window insert has a different source layout");
        }
        this.sourceIdentity = topology == null ? null : WindowSourceIdentity.of(topology);
        this.view = view;
        this.batch = batch;
        this.epoch = epoch;
        this.previousTxn = previousTxn;
        boolean initialBase = batch.consumed() == 0 && previousTxn == 0
                && batch.expected().cut().throughTso() == 0 && batch.next().cut().throughTso() > 0
                && batch.replacements().values().stream().allMatch(r -> r.before().isEmpty() && r.after().isPresent());
        if (batch.replacements().isEmpty() || (!initialBase && batch.consumed() <= 0)
                || batch.expected().cut().sourceTableId() != batch.next().cut().sourceTableId()
                || batch.expected().cut().viewGeneration() != batch.next().cut().viewGeneration()) {
            throw new IllegalArgumentException("Missing result rows or inconsistent window source");
        }
        view.readLock();
        try {
            checkSnapshot();
            sequence = view.getNextSequencePrefix();
        } finally {
            view.readUnlock();
        }
    }

    private void checkSnapshot() {
        WindowPublication state = view.getWindowPublication();
        WindowCommit previous = state == null ? null : state.visible();
        if ((state != null && state.publishing())
                || (previous == null && (previousTxn != 0 || batch.expected().cut().throughTso() != 0))
                || (previous != null && (previous.transactionId() != previousTxn
                || !Objects.equals(previous.sourceIdentity(), sourceIdentity)
                || !previous.next().equals(batch.expected())))) {
            throw new IllegalStateException("Result snapshot is stale or publishing");
        }
    }

    @Override
    public void beforeComplete(AbstractInsertExecutor executor, StmtExecutor stmt, long jobId) throws Exception {
        Env env = Env.getCurrentEnv();
        if (Config.isCloudMode() || !env.isMaster() || !env.isReady() || env.getEpoch() != epoch
                || executor.getClass() != OlapInsertExecutor.class || executor.getTable() != view
                || (executor.getStreamUpdateInfos() != null && !executor.getStreamUpdateInfos().isEmpty())) {
            throw new IllegalStateException("Window insert lost ownership or acquired a different target");
        }
        TransactionState txn = env.getGlobalTransactionMgr()
                .getTransactionState(executor.getDatabase().getId(), executor.getTxnId());
        if (txn == null || txn.getTransactionId() != executor.getTxnId()) {
            throw new IllegalStateException("Missing window result transaction");
        }
        attach(txn, executor.getCoordinator().getLoadCounters());
    }

    void attach(TransactionState txn, Map<String, String> counters) throws Exception {
        if (attempt != null
                || batch.replacements().size() != Long.parseLong(counters.getOrDefault(
                        LoadEtlTask.DPP_NORMAL_ALL, "-1"))
                || Long.parseLong(counters.getOrDefault(LoadEtlTask.DPP_ABNORMAL_ALL, "-1")) != 0
                || Long.parseLong(counters.getOrDefault(LoadJob.UNSELECTED_ROWS, "-1")) != 0) {
            throw new IllegalStateException("Window result insert was retried, incomplete or filtered");
        }
        view.readLock();
        try {
            checkSnapshot();
            if (view.getNextSequencePrefix() != sequence) {
                throw new IllegalStateException("Window result sequence changed while preparing");
            }
            WindowCommit commit = new WindowCommit(view.getId(), txn.getTransactionId(), previousTxn, epoch,
                    batch.expected().cut().throughTso(), batch.next(), batch.repairs(), sourceIdentity);
            WindowRecovery.Attempt bound = new WindowRecovery.Attempt(txn.getDbId(), batch.expected(), commit);
            txn.attachWindowCommit(commit);
            attempt = bound;
        } finally {
            view.readUnlock();
        }
    }

    /** The caller must retain a bound attempt when acknowledgement or visibility is uncertain. */
    public Optional<WindowRecovery.Attempt> attempt() {
        return Optional.ofNullable(attempt);
    }

    /** A successful INSERT response can mean COMMITTED with visibility still pending. */
    public WindowCommit requireVisible() {
        WindowRecovery.Attempt bound = attempt;
        long transactionId = bound == null ? 0 : bound.checkpoint().transactionId();
        view.readLock();
        try {
            WindowPublication state = view.getWindowPublication();
            WindowCommit result = state == null ? null : state.visible();
            if (transactionId == 0 || result == null || result.transactionId() != transactionId
                    || !result.next().equals(batch.next())) {
                throw new IllegalStateException("Window result visibility is unresolved for transaction "
                        + transactionId);
            }
            return result;
        } finally {
            view.readUnlock();
        }
    }
}

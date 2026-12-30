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

package org.apache.doris.alter;

import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.DiskInfo;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MetaIdGenerator.IdGeneratorBuffer;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Table;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.ClientPool;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.GenericPool;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.Util;
import org.apache.doris.journal.JournalBatch;
import org.apache.doris.persist.ChangelogSwitchInfo;
import org.apache.doris.persist.ChangelogSwitchInfo.ActivationDecision;
import org.apache.doris.persist.ChangelogSwitchInfo.CancelReason;
import org.apache.doris.persist.ChangelogSwitchInfo.ReplicaPair;
import org.apache.doris.persist.ChangelogSwitchInfo.State;
import org.apache.doris.persist.EditLog;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.BackendService;
import org.apache.doris.thrift.TChangelogDeriveRequest;
import org.apache.doris.thrift.TChangelogDeriveResult;
import org.apache.doris.thrift.TChangelogEvidenceGrant;
import org.apache.doris.thrift.TChangelogInspectRequest;
import org.apache.doris.thrift.TChangelogInspectResult;
import org.apache.doris.thrift.TChangelogPairAction;
import org.apache.doris.thrift.TChangelogPairRequest;
import org.apache.doris.thrift.TChangelogPreparationGrant;
import org.apache.doris.thrift.TChangelogReplicaActivation;
import org.apache.doris.thrift.TChangelogReplicaLookup;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.ChangelogSourceWindow;
import org.apache.doris.transaction.ChangelogWritePlan.CommitCheck;
import org.apache.doris.transaction.ChangelogWritePlan.CommitStatus;
import org.apache.doris.transaction.ChangelogWritePlan.Published;
import org.apache.doris.transaction.ChangelogWritePlan.Status;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TransactionStatus;
import org.apache.doris.tso.TSOService;
import org.apache.doris.tso.TSOTimestamp;

import com.google.common.collect.Iterators;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TException;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.PrimitiveIterator;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.LongStream;

/** Resumable, pre-publication portion of a changelog enable. No ownership of the writer path. */
public final class ChangelogPreparation {
    private static final Logger LOG = LogManager.getLogger(ChangelogPreparation.class);

    private ChangelogPreparation() {
    }

    private static boolean undispatchedEnable(ChangelogSwitchInfo job) {
        return job.getState() == State.PREPARING && job.getTargetPeriodId() > 0 && job.getPlacement() == null;
    }

    // Use the existing alter worker pool. Discover journal/image work once on leadership,
    // then visit only tracked tables. The registry is a hint, never a source of RPC identities.
    static final class Recovery {
        private static final int MAX_PAGES_PER_VISIT = 4;
        private final Map<Long, ChangelogSwitchInfo> tracked = new ConcurrentHashMap<>();
        private final Map<Long, CatchUpPass> observations = new ConcurrentHashMap<>();
        // Only the single recovery worker accesses this map. A rejection can outlive a
        // failed attempt to journal CANCELLED. It never authorizes a cancellation RPC.
        private final Map<Long, ChangelogSwitchInfo> rejected = new HashMap<>();

        // A sealed stream can span activation. A collecting peer cannot, even when
        // both plans can cross the provisional cut. Prefer sampling the cut before
        // that overlap becomes a durable range that has to be derived and rechecked.
        // Only recovery yields. A long-lived collector must not starve preparation.
        private static final int MAX_MIXED_DEFERRALS = 4;

        private record CutPreference(ChangelogSwitchInfo job, int deferred) {
        }

        private final Map<Long, CutPreference> cutPreferences = new HashMap<>();

        private boolean deferMixedCut(ChangelogSwitchInfo job, CommitCheck writers) {
            if (writers.getPrecommitted().isEmpty()
                    || writers.getPrecommitted().equals(writers.getPendingWrites().keySet())
                    || job.expiredAt(System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(1))) {
                return false;
            }
            long tableId = job.getTableId();
            CutPreference previous = cutPreferences.get(tableId);
            int deferred = previous != null && previous.job() == job ? previous.deferred() : 0;
            if (deferred >= MAX_MIXED_DEFERRALS) {
                return false;
            }
            cutPreferences.put(tableId, new CutPreference(job, deferred + 1));
            return true;
        }

        // A committed activation replaces the preparation intent. Keep only a local
        // retry ledger, rebuilt on leadership changes from the installed catalog.
        private record SourceObservation(ChangelogSwitchInfo job, long txn, int replicas, boolean confirmed) {
        }

        private static final class Publication {
            final long dbId;
            final long jobId;
            ChangelogPublish.Retry retry;
            volatile SourceObservation latest;

            Publication(long dbId, long jobId) {
                this.dbId = dbId;
                this.jobId = jobId;
            }
        }

        private final Map<Long, Publication> publications = new ConcurrentHashMap<>();
        private final Supplier<GenericPool<BackendService.Client>> backendPool;

        Recovery() {
            this(() -> ClientPool.backendPool);
        }

        Recovery(Supplier<GenericPool<BackendService.Client>> backendPool) {
            this.backendPool = backendPool;
        }

        private final AtomicBoolean busy = new AtomicBoolean();
        private volatile long discoveredEpoch = Long.MIN_VALUE;
        // Hints only. Visit always resolves the current table again before any work.
        private volatile List<OlapTable> deferred = List.of();

        CatchUpPass lastObservation(ChangelogSwitchInfo job) {
            CatchUpPass pass = observations.get(job.getTableId());
            return pass != null && pass.job == job ? pass : null;
        }

        String lastPass(ChangelogSwitchInfo job) {
            Publication hint = publications.get(job.getTableId());
            SourceObservation source = hint == null ? null : hint.latest;
            if (hint != null && hint.jobId == job.getJobId() && (source == null || source.job() != job)) {
                return "";
            }
            if (source != null && source.job() == job) {
                return ", last staged source inspection for transaction " + source.txn() + " on "
                        + source.replicas() + " replicas, " + (source.confirmed()
                        ? "event receipts verified" : "event publication unconfirmed");
            }
            CatchUpPass pass = lastObservation(job);
            if (pass == null
                    || (pass.requested == 0 && pass.unverifiedTransactions == 0 && pass.cut == null)) {
                return "";
            }
            return ", last catch-up " + pass.acknowledged + "/" + pass.requested
                    + " replicas acknowledged, transaction check " + pass.commitStatus
                    + ", transactions with unverified replica reports " + pass.unverifiedTransactions
                    + ", committed sources observed " + pass.observedSources
                    + ", published sources observed " + pass.publishedSources
                    + (pass.cut == null ? ", commit boundary unavailable"
                            : ", sampled lower bound " + pass.cut.lowerBound
                            + ", partitions awaiting prefix " + pass.cut.prefixDebt.size()
                            + ", partitions advanced after sample " + pass.cut.advancedThrough.size()
                            + ", ordered source transactions " + pass.cut.ordered.size()
                            + ", privately derived transactions " + pass.derivedTransactions
                            + ", page range complete " + pass.cursor.isComplete()
                            + ", partitions missing sampled versions " + pass.cut.missing.size());
        }

        void track(ChangelogSwitchInfo job) {
            if (job != null && !job.isReleased() && (job.getPlacement() != null || undispatchedEnable(job))) {
                tracked.merge(job.getTableId(), job, (old, next) -> old.getJobId() > next.getJobId() ? old : next);
            }
        }

        void schedule(Env env, Executor executor, ChangelogStagedSchema.PairSender sender) {
            schedule(env, executor, sender, TimeUnit.SECONDS.toNanos(1));
        }

        void schedule(Env env, Executor executor, ChangelogStagedSchema.PairSender sender, long pageBudgetNanos) {
            if (!env.isReady() || !env.isMaster()) {
                discoveredEpoch = Long.MIN_VALUE;
                deferred = List.of();
                observations.clear();
                return;
            }
            long epoch = env.getEpoch();
            // The schema-change pool hands work directly to a worker and discards
            // excess tasks without throwing. Claim only on the worker in this case.
            // An executor with a queue needs the earlier claim to coalesce ticks.
            boolean handoff = executor instanceof ThreadPoolExecutor pool
                    && pool.getQueue() instanceof SynchronousQueue<?>;
            if ((discoveredEpoch == epoch && tracked.isEmpty() && deferred.isEmpty()
                    && publications.isEmpty())
                    || (handoff ? busy.get() : !busy.compareAndSet(false, true))) {
                return;
            }
            try {
                executor.execute(() -> {
                    if (handoff && !busy.compareAndSet(false, true)) {
                        return;
                    }
                    try {
                        if (handoff && (!env.isReady() || !env.isMaster() || env.getEpoch() != epoch)) {
                            return;
                        }
                        if (discoveredEpoch != epoch) {
                            observations.clear();
                            rejected.clear();
                            cutPreferences.clear();
                            publications.clear();
                            discover(env, epoch);
                        } else if (!deferred.isEmpty()) {
                            List<OlapTable> retry = new ArrayList<>();
                            for (OlapTable table : deferred) {
                                discoverTable(table, retry);
                            }
                            deferred = retry;
                        }
                        tracked.forEach((id, hint) -> {
                            if (env.getEpoch() == epoch) {
                                visit(env, epoch, hint, sender, pageBudgetNanos);
                            }
                        });
                        publications.forEach((id, hint) -> {
                            if (env.isMaster() && env.isReady() && env.getEpoch() == epoch) {
                                publishInstalled(env, epoch, id, hint);
                            }
                        });
                    } finally {
                        busy.set(false);
                    }
                });
            } catch (RuntimeException e) {
                if (!handoff) {
                    busy.set(false);
                }
                LOG.warn("Unable to schedule changelog recovery", e);
            }
        }

        private void discover(Env env, long epoch) {
            List<OlapTable> retry = new ArrayList<>();
            for (long id : env.getInternalCatalog().getDbIds()) {
                if (!env.isMaster() || !env.isReady()) {
                    return;
                }
                Database db = env.getInternalCatalog().getDbNullable(id);
                if (db == null || db.isDropped()) {
                    continue;
                }
                for (Table entry : db.getTables()) {
                    if (entry instanceof OlapTable && ((OlapTable) entry).hasChangelogSwitchHistory()) {
                        discoverTable((OlapTable) entry, retry);
                    }
                }
            }
            for (OlapTable table : env.getRecycleBin().getRecycledChangelogTables()) {
                discoverTable(table, retry);
            }
            if (env.isMaster() && env.isReady() && env.getEpoch() == epoch) {
                deferred = retry;
                discoveredEpoch = epoch;
            }
        }

        // Caller holds the short discovery read lock. No lookup RPC or plan decoding here.
        private void trackInstalled(OlapTable table) {
            long period = table.getChangelogPeriodId();
            if (period <= 0 || table.isDropped || !table.hasChangelogSwitchHistory()) {
                return;
            }
            ActivationDecision decision = table.captureChangelogActivation(period);
            if (decision == null || decision.getPrepared() == null) {
                return;
            }
            ChangelogSwitchInfo job = decision.getPrepared();
            if (job.getTableId() == table.getId() && job.getJobId() == period) {
                publications.compute(table.getId(), (ignored, old) -> old != null
                        && old.jobId == period && old.dbId == job.getDbId()
                        ? old : new Publication(job.getDbId(), period));
            }
        }

        // The two catalog samples are independent zero-timeout reads. A writer
        // can win the second race even though the same activation is installed.
        // Only the background lookup may yield once, before any dispatch. Do
        // not carry a lookup or an acknowledgement across a different owner.
        private static ChangelogPublish.Retry firstPublication(Env env, long epoch, Database db,
                OlapTable table, Publication hint, ActivationDecision decision) throws AnalysisException {
            try {
                return ChangelogPublish.retryFromCatalog(env, hint.dbId, table.getId(), hint.jobId);
            } catch (AnalysisException e) {
                if (!table.isWriteLocked() || !new CatchUpReads(4, table).getAsBoolean()
                        || !env.isMaster() || !env.isReady() || env.getEpoch() != epoch
                        || env.getInternalCatalog().getDbNullable(hint.dbId) != db || db.isDropped()
                        || db.getTableNullable(table.getId()) != table || table.hasChangelogLockWaiters()
                        || table.captureChangelogActivation(hint.jobId) != decision) {
                    throw e;
                }
                return ChangelogPublish.retryFromCatalog(env, hint.dbId, table.getId(), hint.jobId);
            }
        }

        private void publishInstalled(Env env, long epoch, long tableId, Publication hint) {
            var prior = hint.latest;
            hint.latest = null;
            try {
                Database db = env.getInternalCatalog().getDbNullable(hint.dbId);
                if (db == null || db.isDropped() || !(db.getTableNullable(tableId) instanceof OlapTable table)) {
                    // Do not hold a dropped table through the ledger or publish to the recycle bin.
                    hint.retry = null;
                    return;
                }
                ActivationDecision decision = null;
                if (!table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
                    return;
                }
                try {
                    if (table.hasPendingChangelogIntent()) {
                        return;
                    }
                    if (table.isDropped || table.getChangelogPeriodId() != hint.jobId
                            || table.getChangelogSwitchIntent() != null || !table.hasChangelogSwitchHistory()) {
                        publications.remove(tableId, hint);
                        track(table.getChangelogSwitchIntent());
                        trackInstalled(table);
                        return;
                    }
                    if (hint.retry == null) {
                        decision = table.captureChangelogActivation(hint.jobId);
                        if (decision == null) {
                            return;
                        }
                    }
                } finally {
                    table.readUnlock();
                }
                if (hint.retry == null) {
                    hint.retry = firstPublication(env, epoch, db, table, hint, decision);
                }
                if (!env.isMaster() || !env.isReady() || env.getEpoch() != epoch) {
                    hint.retry = null;
                    return;
                }
                // Recheck prior acknowledgements on each visit. A new BE process or disk
                // makes only its own replicas pending again. Never await on a writer thread.
                var pool = backendPool.get();
                var progress = hint.retry.attemptBackend(pool);
                if (progress == ChangelogPublish.Progress.STALE) {
                    hint.retry = null;
                } else {
                    // The hint schedules a second visit. It never carries a reusable RPC grant.
                    long revisit = prior != null && !prior.confirmed() && prior.job().getJobId() == hint.jobId
                            ? prior.txn() : -1;
                    var source = progress == ChangelogPublish.Progress.COMPLETE
                            ? hint.retry.inspectHandoff(pool) : hint.retry.inspectBeforePublish(pool, revisit);
                    if (source != null) {
                        // Keep only a description. Repeat every source read on the next visit.
                        hint.latest = new SourceObservation(source.owner(), source.transaction(),
                                source.reads().size(), source.confirmed());
                    }
                }
            } catch (AnalysisException | RuntimeException e) {
                hint.retry = null;
                LOG.warn("Changelog publication deferred for table {}, job {}", tableId, hint.jobId, e);
            }
        }

        private void discoverTable(OlapTable table, List<OlapTable> retry) {
            if (!table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
                retry.add(table);
                return;
            }
            try {
                if (table.hasPendingChangelogIntent()) {
                    retry.add(table);
                } else {
                    track(table.getChangelogSwitchIntent());
                    trackInstalled(table);
                }
            } finally {
                table.readUnlock();
            }
        }

        // The writer may also overtake a serialized observation before a journal slot is requested.
        // Never retry a declined queue offer or a lost confirmation within the same visit.
        private record Admission(EditLog journal, PreparedActivation prepared) {
            EditLog.EditLogItem offer() throws AnalysisException, IOException {
                return prepared == null ? null : journal.tryChangelogActivation(prepared);
            }
        }

        static EditLog.EditLogItem tryActivate(Env env, CatchUpPass pass) throws AnalysisException, IOException {
            Admission admission = admit(env, pass);
            return admission == null ? null : admission.offer();
        }

        private static Admission admit(Env env, CatchUpPass pass) throws AnalysisException, IOException {
            if (pass.proof == null || pass.proof.env != env || !Config.enable_feature_changelog
                    || Config.forbid_running_alter_job || env != Env.getCurrentEnv()
                    || !env.isReady() || !env.isMaster() || env.getEpoch() != pass.cut.epoch) {
                return null;
            }
            ChangelogAlterPlan.checkCluster();
            EditLog journal = env.getEditLog();
            if (journal == null) {
                return null;
            }
            return new Admission(journal, pass.prepareActivation());
        }

        private static boolean hasPrivatePage(Env env, long epoch, ChangelogSwitchInfo hint, CatchUpPass pass) {
            return pass != null && (pass.derivedTransactions == Verification.PAGE_SIZE || pass.resumePrivatePage)
                    && hasPrivatePosition(env, epoch, hint, pass) && !pass.cursor.isComplete();
        }

        // A writer can interrupt the visit after a final page or a failed recheck.
        // The latter may have no fresh derivations. Preserve only its position when
        // every endpoint is still pinned. A later verification must start from the
        // frozen cut, even when just the last replica reply was missing.
        // Never retain an admission proof or continue beyond a complete window.
        private static boolean hasPrivatePosition(Env env, long epoch, ChangelogSwitchInfo hint, CatchUpPass pass) {
            return pass != null && pass.requested == pass.acknowledged && canRetainPosition(env, epoch, hint, pass);
        }

        // A missed prefix reply advances nothing. If the next visit yields to a writer,
        // it may retain the old pinned cursor, but cannot continue within that visit
        // or reuse a replica reply. A fresh sample must check both prefixes again.
        private static boolean canRetainPosition(Env env, long epoch, ChangelogSwitchInfo hint, CatchUpPass pass) {
            return pass != null && pass.cut != null && pass.cut.epoch == epoch && pass.activation == null
                    && pass.cursor != null && !pass.pinned.isEmpty()
                    && !pass.cursor.getAfter().equals(pass.job.getFrozenCut().getCommitted())
                    && pass.proof == null
                    && (!pass.cursor.isComplete() || pass.derivedTransactions > 0
                            || (mayRefreshFinalPage(pass)
                                    && pass.pinned.keySet().equals(pass.job.getPlacement().getPairs().keySet())))
                    && (pass.requested == pass.acknowledged
                            || (pass.requested > pass.acknowledged && !pass.cursor.isComplete()
                                    && pass.derivedTransactions == 0 && !pass.resumePrivatePage
                                    && pass.pinned.keySet().equals(pass.job.getPlacement().getPairs().keySet())))
                    && !Thread.currentThread().isInterrupted() && env.isReady() && env.isMaster()
                    && env.getEpoch() == epoch && pass.job.getJobId() == hint.getJobId()
                    && !pass.job.expiredAt(System.currentTimeMillis())
                    && pass.pinned.values().stream().allMatch(BooleanSupplier::getAsBoolean);
        }

        // The writer may already have released the table by the time visit checks the lock.
        // Preserve only a private position from this exact intent. Returning the same
        // object also stops this visit from immediately retrying a page that yielded.
        private static CatchUpPass deferredPage(Env env, long epoch, ChangelogSwitchInfo job, CatchUpPass prior) {
            return deferredPage(env, epoch, job, prior, false);
        }

        private static CatchUpPass deferredPage(Env env, long epoch, ChangelogSwitchInfo job, CatchUpPass prior,
                boolean verifyingHistory) {
            if (prior == null || prior.job != job || !canRetainPosition(env, epoch, job, prior)) {
                return null;
            }
            // A failed lock probe and a writer queued during the partition walk both
            // interrupt verification. Only schedule the new tail if the head advances.
            if (verifyingHistory) {
                prior.verificationYielded = true;
            }
            return prior;
        }

        private static boolean emptyRefresh(CatchUpPass pass) {
            return (pass.prefixAdvanced || pass.commitStatus == CommitStatus.CHANGED)
                    && pass.derivedTransactions == 0 && pass.cursor.getAfter().equals(pass.cut.committed);
        }

        // A commit can arrive even during the last private replica RPC. In that case
        // the page's own version sample still describes the old upper bound.
        private static boolean finishedRange(CatchUpPass previous, CatchUpPass pass, int pages) {
            return pages < MAX_PAGES_PER_VISIT && previous != null && previous.job == pass.job
                    && previous.cursor != null && !previous.cursor.isComplete() && pass.derivedTransactions > 0
                    && pass.cursor.isComplete() && pass.cursor.getUpper().equals(previous.cursor.getUpper())
                    && mayRefreshFinalPage(pass);
        }

        private static boolean mayRefreshFinalPage(CatchUpPass pass) {
            // The writer can acquire its version after the last FE recheck, while a
            // replica derives this page. Only request a new sample. The range must
            // actually advance and the new inspection must prove the complete tail.
            return pass.commitStatus == CommitStatus.BE_UNVERIFIED || pass.commitStatus == CommitStatus.CHANGED
                    || (pass.commitStatus == CommitStatus.PENDING_WRITES && pass.cut.pendingPrefix);
        }

        // A page contains transactions. A single partition can rule out a refresh, but
        // a sum of partition deltas can count one commit more than once. Return -1 to
        // defer, 0 when the sum fits, or the page limit for an exact forward read.
        private static int refreshPageLimit(CatchUpPass pass, int pages, Map<Long, CatchUpTarget> targets) {
            int remaining = MAX_PAGES_PER_VISIT - pages;
            long capacity = (long) remaining * Verification.PAGE_SIZE;
            long total = 0;
            boolean moved = false;
            for (var part : targets.entrySet()) {
                long id = part.getKey();
                long committed = part.getValue().committed;
                long after = pass.cursor.getAfter().get(id);
                long versions = committed - pass.cut.committed.get(id);
                if (versions < 0 || versions > capacity || part.getValue().visible != committed || committed < after) {
                    return -1;
                }
                total += versions;
                moved |= committed > after;
            }
            if (!moved) {
                return -1;
            }
            return total > capacity ? remaining : 0;
        }

        // matchesIntent also returns false on a failed tryReadLock. Record that
        // outcome at the probe itself, since the writer can finish before we return.
        // Never retry here or treat a changed identity as lock contention.
        private static boolean checkIntent(Env env, OlapTable table, ChangelogSwitchInfo job, AtomicBoolean missed) {
            return ChangelogStagedSchema.isCurrentForCatchUp(env, table, job, () -> {
                missed.set(true);
                return false;
            });
        }

        private boolean rememberCurrent(Env env, long epoch, ChangelogSwitchInfo hint,
                OlapTable table, CatchUpPass pass) {
            AtomicBoolean missed = new AtomicBoolean();
            if (checkIntent(env, table, pass.job, missed)) {
                observations.put(hint.getTableId(), pass);
                return true;
            }
            if (missed.get() && canRetainPosition(env, epoch, hint, pass)) {
                observations.put(hint.getTableId(), pass);
            } else {
                observations.remove(hint.getTableId());
            }
            return false;
        }

        private void visit(Env env, long epoch, ChangelogSwitchInfo hint,
                ChangelogStagedSchema.PairSender sender, long pageBudgetNanos) {
            if (!env.isMaster() || !env.isReady()) {
                return;
            }
            Database db = env.getInternalCatalog().getDbNullable(hint.getDbId());
            Table entry;
            if (db == null) {
                entry = env.getRecycleBin().getRecycledChangelogTable(hint.getDbId(), hint.getTableId());
            } else {
                if (db.isDropped()) {
                    return;
                }
                entry = db.getTableNullable(hint.getTableId());
                if (entry == null) {
                    entry = env.getRecycleBin().getRecycledTable(hint.getDbId(), hint.getTableId());
                }
            }
            if (!(entry instanceof OlapTable)) {
                // DROP unregisters before recycling. A missing entry cannot retire the hint.
                observations.remove(hint.getTableId());
                return;
            }
            CatchUpPass previous;
            OlapTable table = (OlapTable) entry;
            if (!table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
                return;
            }
            try {
                if (table.hasPendingChangelogIntent()) {
                    return;
                }
                ChangelogSwitchInfo current = table.getChangelogSwitchIntent();
                if (current != null && (current.getDbId() != hint.getDbId()
                        || current.getTableId() != table.getId())) {
                    return;
                }
                if (current == null || !current.isAwaitingCut() || current.getJobId() != hint.getJobId()) {
                    cutPreferences.remove(hint.getTableId());
                }
                if (current != rejected.get(hint.getTableId())) {
                    rejected.remove(hint.getTableId());
                }
                if (current == null || current.isReleased() || current.getJobId() != hint.getJobId()) {
                    observations.remove(hint.getTableId());
                    tracked.remove(hint.getTableId(), hint);
                    track(current);
                    trackInstalled(table);
                    return;
                }
                previous = lastObservation(current);
            } finally {
                table.readUnlock();
            }
            try {
                long start = System.nanoTime();
                CatchUpPass pass = resumeAt(env, table, sender, System.currentTimeMillis(), previous, this);
                // Make progress on a finite range without waiting for another scheduler tick.
                // A probe-only visit can observe the last missing head becoming visible.
                // A deliberate pause after a verified group may also resume from its checked
                // position. A lost reply never sets this hint. Each continuation, even a short
                // group, consumes a full visit slot and takes a fresh sample of the same range.
                // Do not extend the private range or retry a lost reply. Only a new
                // observation below can verify a later upper bound.
                int pages = 1;
                for (; pages < MAX_PAGES_PER_VISIT && System.nanoTime() - start < pageBudgetNanos
                        && pass != previous && hasPrivatePage(env, epoch, hint, pass)
                        && ChangelogStagedSchema.isCurrent(env, table, pass.job); pages++) {
                    previous = pass;
                    pass = resumeAt(env, table, sender, System.currentTimeMillis(), previous, this, pages);
                    if (pass == null || pass.cursor == null
                            || !previous.cursor.getUpper().equals(pass.cursor.getUpper())
                            || previous.cursor.getAfter().equals(pass.cursor.getAfter())) {
                        break;
                    }
                }
                // A writer can also roll back during a prefix RPC. The generation
                // then changes without advancing a version. Observe the table once
                // more with a fresh transaction check and fresh replica receipts.
                // Never wait for a writer or loop if the second sample also changes.
                // The extra prefix check and admission retry share one visit budget.
                // An expired visit leaves the next sample to the ordinary scheduler.
                boolean refreshed = pass != null && pass != previous && pass.activation == null
                        && System.nanoTime() - start < pageBudgetNanos
                        && pass.requested == pass.acknowledged && pass.cursor.isComplete()
                        && (emptyRefresh(pass) || (finishedRange(previous, pass, pages)
                                && hasPrivatePosition(env, epoch, hint, pass)))
                        && ChangelogStagedSchema.isCurrent(env, table, pass.job);
                if (refreshed) {
                    previous = pass;
                    pass = resumeAt(env, table, sender, System.currentTimeMillis(), previous, this,
                            emptyRefresh(previous) ? 0 : pages);
                }
                if (pass != null) {
                    if (!rememberCurrent(env, epoch, hint, table, pass)) {
                        return;
                    }
                    // The next visit discovers the installed decision only after the flusher's
                    // durable receipt. Keep tracking the hint even when the offer wins.
                    Admission admission = admit(env, pass);
                    if (admission == null) {
                        return;
                    }
                    EditLog.EditLogItem accepted = admission.offer();
                    if (accepted == null && !refreshed && System.nanoTime() - start < pageBudgetNanos
                            && (admission.prepared() == null || admission.prepared().yieldedBeforeSlot)
                            && admission.journal() == env.getEditLog() && pass.writerChangedBeforeOffer()) {
                        // The writer overtook admission or draft construction. Share the prefix
                        // refresh budget. Use only the cursor to schedule revalidation,
                        // never the old evidence or the prior admission.
                        ChangelogSwitchInfo expectedJob = pass.job;
                        observations.remove(hint.getTableId());
                        pass = resumeAt(env, table, sender, System.currentTimeMillis(), pass, this);
                        if (pass == null || pass.job != expectedJob || pass.cut == null || pass.cut.epoch != epoch
                                || !rememberCurrent(env, epoch, hint, table, pass)) {
                            return;
                        }
                        admission = admit(env, pass);
                        accepted = admission == null ? null : admission.offer();
                    }
                    if (accepted != null) {
                        observations.remove(hint.getTableId());
                    }
                } else {
                    // A writer may still have the table between pages. A later resume
                    // checks the exact intent and term before using the private cursor.
                    if ((table.isWriteLocked() || table.hasChangelogLockWaiters())
                            && canRetainPosition(env, epoch, hint, previous)) {
                        observations.put(hint.getTableId(), previous);
                    } else {
                        observations.remove(hint.getTableId());
                    }
                }
            } catch (UserException | TException | IOException | RuntimeException e) {
                observations.remove(hint.getTableId());
                LOG.warn("Changelog job {} recovery deferred", hint.getJobId(), e);
            } finally {
                // Retire released hints eagerly when possible. Never queue behind a writer.
                if (table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
                    try {
                        ChangelogSwitchInfo current = table.getChangelogSwitchIntent();
                        if (current != null && current.isReleased() && current.getJobId() == hint.getJobId()) {
                            rejected.remove(hint.getTableId());
                            tracked.remove(hint.getTableId(), hint);
                        }
                    } finally {
                        table.readUnlock();
                    }
                }
            }
        }
    }

    private static boolean hasDispatchFields(TChangelogPairRequest request) {
        return request.isSetDispatchId() || request.isSetLeaderEpoch() || request.isSetDispatchDbId();
    }

    // Only the bound RPC client checks both the dispatch lookup and the response.
    // Ordinary source observers cannot certify a handoff of a live stream.
    private interface HandoffInspector extends ChangelogStagedSchema.PairSender {
        @Override
        TChangelogInspectResult inspectSealed(TChangelogInspectRequest request, CommitCheck writers)
                throws TException;
    }

    // Each bound RPC obtains its own client and one-use dispatch. Arbitrary observers may be stateful.
    static boolean canOverlapDerivations(ChangelogStagedSchema.PairSender sender) {
        return sender instanceof HandoffInspector;
    }

    static ChangelogStagedSchema.PairSender client(Env env, GenericPool<BackendService.Client> pool) {
        return client(env, pool, null, null);
    }

    private static ChangelogStagedSchema.PairSender client(Env env, GenericPool<BackendService.Client> pool,
            OlapTable table, ChangelogSwitchInfo job) {
        long epoch = env.getEpoch();
        // A client bound before activation must never follow a different owner during an RPC.
        ActivationDecision installed = job == null || table == null || job.getJobId() != table.getChangelogPeriodId()
                ? null : table.captureChangelogActivation(job.getJobId());
        var templates = new ChangelogInspection.Templates(job);
        return new HandoffInspector() {
            @Override
            public ChangelogStagedSchema.PairSender bind(OlapTable subject, ChangelogSwitchInfo intent) {
                return client(env, pool, subject, intent);
            }

            @Override
            public TStatus send(long backendId, TChangelogPairRequest request) throws TException {
                if (request.getAction() == TChangelogPairAction.PUBLISH || !request.isSetPathHash()
                        || hasDispatchFields(request)) {
                    throw new TException("Missing frozen preparation destination");
                }
                return withClient(env, pool, backendId, request.getPathHash(),
                        (client, current) -> dispatch(env, table, job, epoch, backendId, request, client, current),
                        status -> request.getAction() == TChangelogPairAction.PREPARE
                                && status.getStatusCode() != TStatusCode.OK);
            }

            @Override
            public BooleanSupplier cancel(long backendId, TChangelogPairRequest request) throws TException {
                if (request.getAction() != TChangelogPairAction.CANCEL || !request.isSetPathHash()
                        || hasDispatchFields(request)) {
                    throw new TException("Missing frozen changelog cancellation destination");
                }
                return withClient(env, pool, backendId, request.getPathHash(), (client, current) -> {
                    TStatus status = dispatch(env, table, job, epoch, backendId, request, client, current);
                    return status.getStatusCode() == TStatusCode.OK ? current : () -> false;
                });
            }

            @Override
            public TChangelogInspectResult inspect(TChangelogInspectRequest request) throws TException {
                return inspectSource(request, null);
            }

            @Override
            public TChangelogInspectResult inspectSealed(TChangelogInspectRequest request, CommitCheck writers)
                    throws TException {
                if (writers == null || job == null || installed != null || request == null || !request.isSetPlan()
                        || !request.isVerifyPendingLsns()
                        || !writers.canInspectSealed(job, env.getGlobalTransactionMgr())) {
                    throw new TException("Missing sealed changelog stream sample");
                }
                long txn = request.getPlan().getWriteTxnId();
                var probe = writers.getProbes().get(txn);
                if (!writers.isPrecommitted(txn) || probe == null || !probe.toThrift().equals(request.getPlan())
                        || !probe.getTargets().containsKey(request.getBaseReplicaId())) {
                    throw new TException("Unreported changelog stream replica");
                }
                return inspectSource(request, writers);
            }

            private TChangelogInspectResult inspectSource(TChangelogInspectRequest request, CommitCheck writers)
                    throws TException {
                if (request == null || request.isSetDispatch() || (request.isSetVerifyPendingLsns()
                        && job != null && job.getFrozenCut() != null && writers == null)) {
                    throw new TException("Invalid changelog inspection");
                }
                var grant = new TChangelogEvidenceGrant().setInspection(request.deepCopy());
                TransactionState retained = null;
                if (installed != null) {
                    if (installed.getPrepared() != job || !request.isSetPlan() || !request.isSetCommitTso()
                            || !request.isSetVisibleVersion() || request.isSetBaseOnly()
                            || request.isSetVerifyPendingLsns()) {
                        throw new TException("Invalid installed changelog read");
                    }
                    retained = env.getGlobalTransactionMgr().getTransactionState(job.getDbId(),
                            request.getPlan().getWriteTxnId());
                    if (retained == null) {
                        throw new TException("Expired changelog source transaction");
                    }
                }
                return evidence(env, pool, table, job, epoch, grant, installed, retained, writers, templates,
                        (client, wire) -> client.inspectChangelogWrite(wire.getInspection()));
            }

            @Override
            public TChangelogDeriveResult derive(TChangelogDeriveRequest request) throws TException {
                if (request == null || request.isSetDispatch() || !request.isSetSource()
                        || !request.getSource().isSetObserved()) {
                    throw new TException("Invalid changelog derivation");
                }
                var grant = new TChangelogEvidenceGrant().setDerivation(request.deepCopy());
                if (installed != null) {
                    throw new TException("Cannot derive private events after activation");
                }
                return evidence(env, pool, table, job, epoch, grant, null, null, null, templates,
                        (client, wire) -> client.deriveChangelogEvents(wire.getDerivation()));
            }

            @Override
            public BooleanSupplier pin(long backendId, long pathHash) throws TException {
                return endpoint(env, backendId, pathHash, new TNetworkAddress());
            }
        };
    }

    @FunctionalInterface
    private interface Call<T> {
        T invoke(BackendService.Client client, BooleanSupplier current) throws TException;
    }

    // The durable intent and the FE commit-order scan determine the source. Never grant
    // a new operation from a replica's description of its own history.
    private static final Map<UUID, PendingEvidence> EVIDENCE = new ConcurrentHashMap<>();

    private record PendingEvidence(Env env, OlapTable table, ChangelogSwitchInfo job, String host,
            TChangelogReplicaLookup dispatch, TChangelogEvidenceGrant grant, TChangelogInspectRequest read,
            BooleanSupplier endpoint, AtomicBoolean answered, ActivationDecision installed, TransactionState retained,
            CommitCheck writers) {
        // Rebuild the original report outside the table lock. A native write can also
        // carry a positive TSO. Only a staged full sink retains this exact mapping.
        private boolean retainedSource() {
            long txn = read.getPlan().getWriteTxnId();
            if (!env.isMaster() || !env.isReady() || grant.isSetInspection() == grant.isSetDerivation()
                    || grant.isSetDerivation() != grant.isSetInstalled()
                    || retained == null || retained.getTransactionId() != txn
                    || env.getGlobalTransactionMgr().getTransactionState(job.getDbId(), txn) != retained) {
                return false;
            }
            Database db = env.getInternalCatalog().getDbNullable(job.getDbId());
            if (db == null || db.isDropped() || db.getTableNullable(job.getTableId()) != table) {
                return false;
            }
            Published source = retained.getPublishedChangelogSource(job);
            long partition = read.getPartitionId();
            return source != null && !source.isBaseOnly() && source.getProbe() != null
                    && read.getCommitTso() == source.getCommitTso() && read.getCommitTso() >= installed.getStartTso()
                    && read.getCommitTso() > installed.getLastCommits().getOrDefault(partition, 0L)
                    && read.getVisibleVersion() == source.getVersion(partition)
                    && read.getVisibleVersion() > installed.getCommitted().getOrDefault(partition, Long.MAX_VALUE)
                    && read.getPlan().equals(source.getProbe().toThrift())
                    && job.getPlacement().getPairs().get(read.getBaseReplicaId())
                            .equals(source.getProbe().getTargets().get(read.getBaseReplicaId()));
        }

        private boolean ownerCurrent() {
            if (installed == null) {
                return !job.isReleased() && !job.expiredAt(System.currentTimeMillis())
                        && ChangelogStagedSchema.isCurrent(env, table, job);
            }
            return table.captureChangelogActivation(job.getJobId()) == installed
                    && table.getChangelogGroupSourceWidth(table.getBaseSchemaVersion()) > 0;
        }

        private boolean companionCurrent(Partition part) {
            var child = part.getIndex(installed.getCompanionIndexId());
            var tablet = child == null ? null : child.getTablet(read.getCompanionTabletId());
            var replica = tablet == null ? null : tablet.getReplicaByBackendId(read.getBackendId());
            return replica != null && replica.isAlive() && child.isChangelog()
                    && tablet.hasChangelogBaseTabletId()
                    && tablet.getChangelogBaseTabletId() == read.getBaseTabletId()
                    && replica.getId() == read.getCompanionReplicaId() && replica.getPathHash() == read.getPathHash();
        }

        private boolean tryLockSource() {
            // Only the background observer backs off, without holding a lock or
            // resending the RPC. A sealed stream can finish or abort at any time.
            // Check its generation before each attempt and again under the lock.
            CatchUpReads retry = null;
            while (env.getEpoch() == dispatch.getLeaderEpoch() && endpoint.getAsBoolean()) {
                if ((writers != null && !writers.canInspectSealed(job, env.getGlobalTransactionMgr()))
                        || (installed != null && !retainedSource())) {
                    return false;
                }
                if (table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
                    return true;
                }
                boolean sealed = writers != null && read.isVerifyPendingLsns() && job.getFrozenCut() != null;
                boolean history = writers == null && read.isBaseOnly() && read.isSetVisibleVersion();
                if (installed != null || (!sealed && !history) || job.expiredAt(System.currentTimeMillis())) {
                    return false;
                }
                if (retry == null) {
                    // Sealed reads get only the prefix budget of 1 + 2 + 4 ms.
                    retry = new CatchUpReads(sealed ? 4 : 64);
                }
                if (!(sealed ? retry.getAsBoolean() : retry.retryFrozenSource(table))) {
                    return false;
                }
            }
            return false;
        }

        boolean current() {
            if (!tryLockSource()) {
                return false;
            }
            try {
                if (table.hasPendingChangelogIntent() || !ownerCurrent()
                        || (writers != null && !writers.canInspectSealed(job, env.getGlobalTransactionMgr()))
                        || table.getBaseIndexId() != job.getPlacement().getSourceIndexId()) {
                    return false;
                }
                Partition part = table.getPartition(read.getPartitionId());
                if (part == null || part.getState() != Partition.PartitionState.NORMAL
                        || (read.isSetVisibleVersion() && part.getVisibleVersion() < read.getVisibleVersion())) {
                    return false;
                }
                var tablet = part.getBaseIndex().getTablet(read.getBaseTabletId());
                var replica = tablet == null ? null : tablet.getReplicaByBackendId(read.getBackendId());
                return replica != null && replica.getId() == read.getBaseReplicaId()
                        && (installed == null || (replica.isAlive() && tablet.hasChangelogTabletId()
                            && tablet.getChangelogTabletId() == read.getCompanionTabletId() && companionCurrent(part)))
                        && replica.getPathHash() == read.getPathHash() && env.getEpoch() == dispatch.getLeaderEpoch();
            } finally {
                table.readUnlock();
            }
        }
    }

    public static TChangelogEvidenceGrant lookupEvidence(TNetworkAddress peer, TChangelogReplicaLookup ask) {
        TChangelogEvidenceGrant empty = new TChangelogEvidenceGrant();
        if (peer == null || ask == null || !ask.isSetDispatchId()) {
            return empty;
        }
        UUID id = new UUID(ask.getDispatchId().getHi(), ask.getDispatchId().getLo());
        PendingEvidence pending = EVIDENCE.get(id);
        if (pending == null || !pending.dispatch.equals(ask)
                || !ChangelogPublish.samePeer(pending.host, peer.getHostname()) || !pending.current()) {
            return empty;
        }
        var answer = pending.grant.deepCopy();
        if (!pending.current() || !EVIDENCE.remove(id, pending)) {
            return empty;
        }
        pending.answered.set(true);
        return answer;
    }

    // Only the recovery owner that confirmed all PUBLISH destinations can supply a projection.
    // A regular PairSender still cannot turn an observation into a public event.
    static TChangelogDeriveResult deliverInstalled(Env env, GenericPool<BackendService.Client> pool,
            OlapTable table, ActivationDecision installed, TransactionState retained,
            TChangelogDeriveRequest command, TChangelogReplicaActivation replica) throws TException {
        var grant = new TChangelogEvidenceGrant().setDerivation(command.deepCopy()).setInstalled(replica);
        return evidence(env, pool, table, installed.getPrepared(), replica.getLeaderEpoch(), grant,
                installed, retained, null, new ChangelogInspection.Templates(installed.getPrepared()),
                (client, wire) -> client.deriveChangelogEvents(wire.getDerivation()));
    }

    private static boolean validSource(ChangelogSwitchInfo job, TChangelogInspectRequest read,
            TChangelogDeriveRequest derive, ActivationDecision installed, ChangelogInspection.Templates templates)
            throws AnalysisException {
        if (job == null || job.getPlacement() == null || !read.isSetPlan() || read.isSetDispatch()) {
            return false;
        }
        var pair = job.getPlacement().getPairs().get(read.getBaseReplicaId());
        var expected = pair == null ? null : ChangelogInspection.request(job, read.getPlan().getWriteTxnId(),
                read.getPlan(), read.getBaseReplicaId(), pair, templates);
        if (expected == null) {
            return false;
        }
        if (read.isSetVerifyPendingLsns()) {
            // The exact pending request has no visible version, commit TSO or base-only selector.
            return read.isVerifyPendingLsns() && (job.isAwaitingCut() || job.getFrozenCut() != null)
                    && installed == null && derive == null
                    && expected.setVerifyPendingLsns(true).equals(read);
        }
        if (job.getFrozenCut() == null) {
            return false;
        }
        if (read.isSetVisibleVersion()) {
            if (read.getVisibleVersion() <= expected.getStartVersion()) {
                return false;
            }
            expected.setVisibleVersion(read.getVisibleVersion());
            if (read.isSetBaseOnly() && read.isBaseOnly()) {
                expected.setBaseOnly(true);
            } else if (read.isSetCommitTso() && read.getCommitTso() > 0) {
                expected.setCommitTso(read.getCommitTso());
            } else {
                return false;
            }
        }
        if (installed != null && derive != null) {
            return installed.getPrepared() == job && expected.equals(read) && read.isSetCommitTso()
                    && read.isSetVisibleVersion() && !read.isSetBaseOnly() && !derive.isSetDispatch()
                    && ChangelogInspection.matches(read, derive.getSource()) && derive.isSetPrefixVersion()
                    && derive.getPrefixVersion() == installed.getCommitted().getOrDefault(read.getPartitionId(), -1L)
                    && derive.getPrefixVersion() >= read.getStartVersion()
                    && derive.getPrefixVersion() < read.getVisibleVersion() && derive.isSetLowerBound()
                    && derive.getLowerBound() == installed.getStartTso() && derive.isSetEventTso()
                    && derive.getEventTso() == read.getCommitTso();
        }
        return expected.equals(read) && (derive == null || (read.isBaseOnly()
                && ChangelogInspection.matches(read, derive.getSource()) && derive.isSetPrefixVersion()
                && derive.getPrefixVersion() >= job.getFrozenCut().getCommitted().getOrDefault(
                        read.getPartitionId(), Long.MAX_VALUE)
                && derive.getPrefixVersion() < read.getVisibleVersion() && derive.isSetLowerBound()
                && derive.getLowerBound() == job.getFrozenCut().getLowerBound()
                && derive.isSetEventTso() && derive.getEventTso() >= derive.getLowerBound()));
    }

    @FunctionalInterface
    private interface EvidenceCall<T> {
        T invoke(BackendService.Client client, TChangelogEvidenceGrant wire) throws TException;
    }

    private static <T> T evidence(Env env, GenericPool<BackendService.Client> pool, OlapTable table,
            ChangelogSwitchInfo job, long epoch, TChangelogEvidenceGrant grant, ActivationDecision installed,
            TransactionState retained, CommitCheck writers, ChangelogInspection.Templates templates,
            EvidenceCall<T> call)
            throws TException {
        TChangelogDeriveRequest derive = grant.getDerivation();
        var read = derive == null ? grant.getInspection() : derive.getSource().getObserved();
        try {
            if (table == null || env.getEpoch() != epoch
                    || !validSource(job, read, derive, installed, templates)) {
                throw new TException("Unbound or inconsistent changelog evidence");
            }
        } catch (AnalysisException e) {
            throw new TException("Changed changelog placement", e);
        }
        return withClient(env, pool, read.getBackendId(), read.getPathHash(), (client, current) -> {
            Backend node = env.getClusterInfo().getBackend(read.getBackendId());
            if (node == null || !current.getAsBoolean()) {
                throw new TException("Lost changelog source");
            }
            UUID id = UUID.randomUUID();
            var ask = new TChangelogReplicaLookup()
                    .setDispatchId(new TUniqueId(id.getMostSignificantBits(), id.getLeastSignificantBits()))
                    .setLeaderEpoch(epoch).setBackendId(read.getBackendId()).setProcessEpoch(node.getProcessEpoch())
                    .setBaseReplicaId(read.getBaseReplicaId()).setPathHash(read.getPathHash());
            if (derive == null) {
                read.setDispatch(ask);
            } else {
                derive.setDispatch(ask);
            }
            if (grant.isSetInstalled()) {
                var owner = grant.getInstalled();
                if (installed == null || derive == null || owner.getLeaderEpoch() != epoch
                        || owner.getProcessEpoch() != ask.getProcessEpoch()
                        || owner.getBackendId() != ask.getBackendId() || owner.getPathHash() != ask.getPathHash()
                        || owner.getBaseReplicaId() != ask.getBaseReplicaId()) {
                    throw new TException("Installed changelog endpoint changed");
                }
            }
            var pending = new PendingEvidence(env, table, job, node.getHost(), ask, grant, read,
                    current, new AtomicBoolean(), installed, retained, writers);
            if (!pending.current() || EVIDENCE.putIfAbsent(id, pending) != null) {
                throw new TException("Changelog evidence deferred");
            }
            try {
                var wire = grant.deepCopy();
                T result = call.invoke(client, wire);
                if (!pending.answered.get() || !wire.equals(grant) || !pending.current()) {
                    throw new TException("Unconfirmed changelog evidence");
                }
                return result;
            } finally {
                EVIDENCE.remove(id, pending);
            }
        });
    }

    // A grant is valid only while its originating synchronous RPC is outstanding.
    // Recovery always rebuilds the request from the current, journaled intent.
    private static final Map<UUID, PendingPair> PAIRS = new ConcurrentHashMap<>();

    private record PendingPair(Env env, OlapTable table, ChangelogSwitchInfo job, long epoch,
            long backend, long process, String host, TChangelogPairRequest request,
            BooleanSupplier endpoint, AtomicBoolean answered, AtomicInteger remainingMillis) {
        // One dispatch has four checks: before sending, twice at lookup, then on reply.
        // A single writer may span several probes at one check. Share the original
        // four backoff allowances across the dispatch without repeating any RPC.
        private static final int TOTAL_DELAY_MILLIS = 4 * (1 + 2 + 4);

        private boolean tryLockPair() {
            int delay = 1;
            while (env.getEpoch() == epoch && endpoint.getAsBoolean()) {
                if (table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
                    return true;
                }
                if (request.getAction() != TChangelogPairAction.CATCH_UP || job.getFrozenCut() == null
                        || job.expiredAt(System.currentTimeMillis())) {
                    return false;
                }
                // Unexplained misses still stop after three backoffs. A writer hint
                // can only permit another zero-timeout probe, never confirm a prefix.
                int remaining = remainingMillis.get();
                if (remaining <= 0 || Thread.currentThread().isInterrupted()
                        || (delay > 4 && !table.isWriteLocked())) {
                    return false;
                }
                int pause = Math.min(remaining, Math.min(delay, 4));
                if (!remainingMillis.compareAndSet(remaining, remaining - pause)) {
                    return false;
                }
                try {
                    TimeUnit.MILLISECONDS.sleep(pause);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return false;
                }
                delay = Math.min(delay * 2, 8);
            }
            return false;
        }

        boolean current() {
            if (!tryLockPair()) {
                return false;
            }
            try {
                if (job.isReleased() || table.hasPendingChangelogIntent() || env.getEpoch() != epoch) {
                    return false;
                }
                if (request.getAction() == TChangelogPairAction.CANCEL) {
                    // A recycled or relocated table still owes cleanup on the original disk.
                    return job.getState() == State.CANCELLED && ChangelogStagedSchema.canCleanup(env, table, job);
                }
                if (!ChangelogStagedSchema.isCurrent(env, table, job) || job.expiredAt(System.currentTimeMillis())
                        || table.getBaseIndexId() != job.getPlacement().getSourceIndexId()) {
                    return false;
                }
                var pair = job.getPlacement().getPairs().get(request.getBaseReplicaId());
                Partition part = table.getPartition(pair.getPartitionId());
                if (part == null || part.getState() != Partition.PartitionState.NORMAL) {
                    return false;
                }
                var tablet = part.getBaseIndex().getTablet(pair.getBaseTabletId());
                var replica = tablet == null ? null : tablet.getReplicaByBackendId(backend);
                if (replica == null || replica.getId() != request.getBaseReplicaId()
                        || replica.getPathHash() != request.getPathHash()) {
                    return false;
                }
                long start = request.getCompanion().getVersion();
                if (request.getAction() == TChangelogPairAction.PREPARE) {
                    return job.getState() == State.PREPARING && part.getVisibleVersion() >= start;
                }
                long target = request.getCatchUpVersion();
                return job.getState() == State.PREPARED && job.getFrozenCut() != null
                        && target >= start && target < Long.MAX_VALUE && target <= part.getVisibleVersion()
                        && target <= job.getFrozenCut().getCommitted().getOrDefault(pair.getPartitionId(), -1L);
            } finally {
                table.readUnlock();
            }
        }
    }

    public static TChangelogPreparationGrant lookupPreparation(TNetworkAddress peer, TChangelogReplicaLookup ask) {
        TChangelogPreparationGrant empty = new TChangelogPreparationGrant();
        if (peer == null || ask == null || !ask.isSetDispatchId() || !ask.isSetLeaderEpoch()
                || !ask.isSetBackendId() || !ask.isSetProcessEpoch() || !ask.isSetPathHash()
                || !ask.isSetBaseReplicaId()) {
            return empty;
        }
        UUID id = new UUID(ask.getDispatchId().getHi(), ask.getDispatchId().getLo());
        PendingPair pending = PAIRS.get(id);
        if (pending == null || pending.answered.get() || ask.getLeaderEpoch() != pending.epoch
                || ask.getBackendId() != pending.backend || ask.getProcessEpoch() != pending.process
                || ask.getPathHash() != pending.request.getPathHash()
                || ask.getBaseReplicaId() != pending.request.getBaseReplicaId()
                || !ChangelogPublish.samePeer(pending.host, peer.getHostname()) || !pending.current()) {
            return empty;
        }
        TChangelogPairRequest request = pending.request;
        var grant = new TChangelogPreparationGrant().setDispatchId(ask.getDispatchId().deepCopy())
                .setLeaderEpoch(pending.epoch).setBackendId(pending.backend).setProcessEpoch(pending.process)
                .setDbId(pending.job.getDbId()).setJobId(request.getJobId()).setPeriodId(request.getPeriodId())
                .setBaseReplicaId(request.getBaseReplicaId()).setPathHash(request.getPathHash())
                .setAction(request.getAction().getValue()).setCompanion(request.getCompanion().deepCopy());
        if (request.isSetCatchUpVersion()) {
            grant.setCatchUpVersion(request.getCatchUpVersion());
        }
        if (!pending.current() || !PAIRS.remove(id, pending)) {
            return empty;
        }
        pending.answered.set(true);
        return grant;
    }

    private static TStatus dispatch(Env env, OlapTable table, ChangelogSwitchInfo job, long epoch,
            long backendId, TChangelogPairRequest op, BackendService.Client client, BooleanSupplier current)
            throws TException {
        if (table == null || job == null || job.getPlacement() == null || !op.isSetBaseReplicaId()
                || job.getDbId() <= 0 || env.getEpoch() != epoch || !current.getAsBoolean()) {
            throw new TException("Missing current changelog placement");
        }
        var pair = job.getPlacement().getPairs().get(op.getBaseReplicaId());
        if (pair == null || pair.getBackendId() != backendId) {
            throw new TException("Mismatched changelog backend");
        }
        TChangelogPairRequest expected;
        try {
            if (op.getAction() == TChangelogPairAction.CATCH_UP && op.isSetCatchUpVersion()) {
                expected = new TChangelogPairRequest().setAction(TChangelogPairAction.CATCH_UP)
                        .setJobId(job.getJobId()).setPeriodId(job.getTargetPeriodId())
                        .setBaseReplicaId(op.getBaseReplicaId()).setPathHash(pair.getPathHash())
                        .setCompanion(ChangelogStagedSchema.readCompanion(job, op.getBaseReplicaId()))
                        .setCatchUpVersion(op.getCatchUpVersion());
            } else {
                expected = ChangelogStagedSchema.requestFor(job, op.getBaseReplicaId());
            }
        } catch (AnalysisException invalid) {
            throw new TException("Cannot reconstruct frozen changelog request", invalid);
        }
        if (!expected.equals(op)) {
            throw new TException("Changed changelog operation or placement");
        }
        Backend node = env.getClusterInfo().getBackend(backendId);
        if (node == null || !current.getAsBoolean()) {
            throw new TException("Lost changelog endpoint");
        }
        PendingPair pending = new PendingPair(env, table, job, epoch, backendId, node.getProcessEpoch(),
                node.getHost(), expected, current, new AtomicBoolean(),
                new AtomicInteger(PendingPair.TOTAL_DELAY_MILLIS));
        UUID id = UUID.randomUUID();
        var wire = expected.deepCopy().setLeaderEpoch(epoch).setDispatchDbId(job.getDbId())
                .setDispatchId(new TUniqueId(id.getMostSignificantBits(), id.getLeastSignificantBits()));
        if (!pending.current() || PAIRS.putIfAbsent(id, pending) != null) {
            throw new TException("Changelog dispatch deferred");
        }
        try {
            // Keep the granted request separate from the transport copy. A successful
            // callback cannot confirm a different prefix, tablet or dispatch.
            var sent = wire.deepCopy();
            TStatus status = client.switchChangelogPair(sent);
            if (!wire.equals(sent) || !pending.answered.get() || !pending.current()
                    || status == null || !status.isSetStatusCode()
                    || status.getStatusCode() == TStatusCode.THRIFT_RPC_ERROR
                    || status.getStatusCode() == TStatusCode.TIMEOUT) {
                throw new TException("Unconfirmed changelog dispatch");
            }
            return status;
        } finally {
            PAIRS.remove(id, pending);
        }
    }


    // Called only by the retry owner for its currently dispatched replica. The BE
    // independently resolves the installed decision through the active FE.
    static TStatus publish(Env env, GenericPool<BackendService.Client> pool, ChangelogPublish.Endpoint target,
            TChangelogPairRequest request, BooleanSupplier currentJob) throws TException {
        if (request.getAction() != TChangelogPairAction.PUBLISH || !request.isSetDispatchId()
                || !request.isSetDispatchDbId() || request.getDispatchDbId() <= 0
                || !request.isSetLeaderEpoch() || request.getLeaderEpoch() != env.getEpoch()
                || !request.isSetPathHash() || request.getPathHash() != target.pathHash()
                || request.isSetCatchUpVersion() || !currentJob.getAsBoolean()) {
            throw new TException("Missing or outdated changelog publication");
        }
        try {
            return withClient(env, pool, target.backendId(), target.pathHash(), (client, current) -> {
                if (!currentJob.getAsBoolean() || !current.getAsBoolean()) {
                    throw new TException("Changelog destination changed while borrowing client");
                }
                return client.switchChangelogPair(request);
            });
        } catch (RuntimeException e) {
            // Returning a pooled client may fail after the BE replied. Treat this dispatch
            // as unconfirmed without discarding unrelated acknowledgements in this term.
            LOG.warn("Changelog publication unconfirmed for backend {}, replica {}",
                    target.backendId(), request.getBaseReplicaId(), e);
            throw new TException("Changelog publication did not complete", e);
        }
    }

    // Disk reports are a veto, never a substitute for the BE's durable pair checks.
    private static DiskInfo onlineDisk(Backend backend, long pathHash) {
        Map<String, DiskInfo> disks = backend.getDisks();
        if (disks == null) {
            return null;
        }
        DiskInfo match = null;
        for (DiskInfo disk : disks.values()) {
            if (disk.getPathHash() == pathHash) {
                if (match != null || !disk.hasPathHash() || !disk.isAlive()) {
                    return null;
                }
                match = disk;
            }
        }
        return match;
    }

    private static BooleanSupplier endpoint(Env env, long backendId, Long pathHash, TNetworkAddress address)
            throws TException {
        long epoch = env.getEpoch();
        Backend backend = env.getClusterInfo().getBackend(backendId);
        if (!env.isMaster() || !env.isReady() || backend == null || !backend.supportsOnlineChangelog()) {
            throw new TException("Changelog endpoint unavailable for backend " + backendId);
        }
        address.setHostname(backend.getHost());
        address.setPort(backend.getBePort());
        long process = backend.getProcessEpoch();
        DiskInfo disk = pathHash == null ? null : onlineDisk(backend, pathHash);
        long generation = disk == null ? 0 : disk.getPathGeneration();
        if (pathHash != null && (backend.getId() != backendId || process <= 0
                || pathHash == -1 || disk == null)) {
            throw new TException("Unverified changelog destination " + backendId);
        }
        return () -> env.isMaster() && env.isReady() && env.getEpoch() == epoch
                && env.getClusterInfo().getBackend(backendId) == backend && backend.supportsOnlineChangelog()
                && address.getHostname().equals(backend.getHost()) && address.getPort() == backend.getBePort()
                && backend.getProcessEpoch() == process
                && (pathHash == null || (onlineDisk(backend, pathHash) == disk
                        && disk.getPathGeneration() == generation));
    }

    private static <T> T withClient(Env env, GenericPool<BackendService.Client> pool, long backendId,
            Long pathHash, Call<T> call) throws TException {
        return withClient(env, pool, backendId, pathHash, call, ignored -> false);
    }

    private static <T> T withClient(Env env, GenericPool<BackendService.Client> pool, long backendId,
            Long pathHash, Call<T> call, Predicate<T> rejected) throws TException {
        TNetworkAddress address = new TNetworkAddress();
        BooleanSupplier current = endpoint(env, backendId, pathHash, address);
        BackendService.Client client;
        try {
            client = pool.borrowObject(address);
        } catch (Exception e) {
            throw new TException("Cannot connect to changelog backend " + backendId, e);
        }
        T status;
        boolean completed = false;
        try {
            if (!current.getAsBoolean()) {
                throw new TException("Changelog endpoint changed while borrowing client");
            }
            status = call.invoke(client, current);
            if (!current.getAsBoolean()) {
                throw new TException("Changelog endpoint changed during RPC");
            }
            completed = true;
        } finally {
            if (!completed) {
                pool.invalidateObject(address, client);
            }
        }
        try {
            pool.returnObject(address, client);
        } catch (RuntimeException e) {
            // A confirmed PREPARE rejection still requires cancellation of earlier replicas.
            // Never count a positive receipt when returning the client failed.
            if (!rejected.test(status)) {
                throw e;
            }
            LOG.warn("Failed to return client after backend {} rejected changelog preparation", backendId, e);
        }
        return status;
    }

    // The caller must already have validated ALTER privileges and cluster capabilities.
    // Reserve IDs outside the table lock: extending the range may itself write to the journal.
    static ChangelogSwitchInfo begin(Env env, Database db, OlapTable table, ChangelogAlterPlan plan)
            throws UserException {
        if (plan.getKind() != ChangelogAlterPlan.Kind.ENABLE || !env.isMaster() || !env.isReady()
                || env.getInternalCatalog().getDbNullable(db.getId()) != db
                || db.getTableNullable(table.getId()) != table) {
            throw new DdlException("Cannot start changelog preparation for this table");
        }
        IdGeneratorBuffer ids = null;
        long size = 0;
        long jobId = 0;
        long indexId = 0;
        int hash = Util.generateSchemaHash();
        ChangelogStagedSchema.Snapshot snapshot;
        ChangelogConfig source;
        long sourcePeriod;
        // On either pass, drop the fair read lock for queued writers and discard partial counts.
        // Never reserve a second range or carry a layout across a handoff without rechecking it.
        long epoch = env.getEpoch();
        int yields = 0;
        while (true) {
            boolean interrupted;
            table.readLock();
            try {
                ChangelogSwitchInfo existing = existing(table, plan);
                if (existing != null) {
                    return existing;
                }
                plan.validateTable(db, table);
                long required = reservationSize(table);
                if (required >= 0 && ids != null) {
                    if (size != required) {
                        throw new DdlException("Changelog replica layout changed during id reservation");
                    }
                    snapshot = ChangelogStagedSchema.capture(table, plan, indexId, hash);
                    if (snapshot != null) {
                        source = new ChangelogConfig(table.getChangelogConfig());
                        sourcePeriod = table.getChangelogPeriodId();
                        break;
                    }
                }
                // Only a successful initial count may allocate IDs. Both kinds of interrupted
                // scan share one retry budget, including a writer arriving during version capture.
                interrupted = required < 0 || ids != null;
                if (!interrupted) {
                    size = required;
                }
            } finally {
                table.readUnlock();
            }
            if (interrupted) {
                if (yields >= 8) {
                    throw new DdlException("Changelog preparation yielded to concurrent table operations");
                }
                yieldToWriters(env, db, table, epoch, yields++);
                continue;
            }
            ids = env.getIdGeneratorBuffer(size);
            jobId = ids.getNextId();
            indexId = ids.getNextId();
        }
        // Derive index columns and bind the write mapping without excluding base commits.
        // freezePlacement rechecks the original schema and partitions before any journal entry.
        ChangelogStagedSchema staged = snapshot.build();
        ChangelogSwitchInfo draft = new ChangelogSwitchInfo(db.getId(), snapshot.tableId(), jobId,
                sourcePeriod, snapshot.baseVersion(), staged.getPartitionVersions(), source, snapshot.target());
        ChangelogSwitchInfo intent = reservePlacement(env, db, table, staged, draft, indexId + 1,
                ids.getBatchEndId(), epoch);
        env.recordChangelogSwitchIntent(intent);
        env.getSchemaChangeHandler().trackChangelogPreparation(intent);
        return intent;
    }

    private static ChangelogSwitchInfo reservePlacement(Env env, Database db, OlapTable table,
            ChangelogStagedSchema staged, ChangelogSwitchInfo draft, long first, long last, long epoch)
            throws UserException {
        // Budget all placement handoffs together, including restarts after an interrupted bucket.
        // Only this private ALTER worker yields, for at most 1 + 2 + ... + 128 ms in total.
        CatchUpReads budget = new CatchUpReads(128);
        // A single edit log flush can span multiple backoffs. Do not spend fresh probes
        // on a known writer. Ownership and the actual lock are still checked on every retry.
        BooleanSupplier pause = () -> budget.retryAfterWriter(table, table.isWriteLocked() ? 1 : budget.delayMillis)
                && samePlacementOwner(env, db, table, epoch);
        while (true) {
            // Restart from the original ID range, never from a partially consumed partition.
            PrimitiveIterator.OfLong reserved = LongStream.rangeClosed(first, last).iterator();
            ChangelogSwitchInfo intent = staged.freezePlacement(table, draft,
                    () -> reserved.hasNext() ? reserved.nextLong() : -1L, pause);
            requirePlacementOwner(env, db, table, epoch);
            if (intent != null) {
                if (reserved.hasNext()) {
                    throw new DdlException("Changelog replica layout shrank during preparation");
                }
                return intent;
            }
            if (!pause.getAsBoolean()) {
                requirePlacementOwner(env, db, table, epoch);
                throw new AnalysisException("Changelog placement interrupted before reservation");
            }
        }
    }

    // A fair read lock may immediately admit another reader before an arriving writer.
    // Only the ALTER backs off. Both callers release their lock before reaching this point.
    private static void yieldToWriters(Env env, Database db, OlapTable table, long epoch, int attempt)
            throws DdlException {
        try {
            TimeUnit.MILLISECONDS.sleep(1L << attempt);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new DdlException("Interrupted while preparing changelog placement");
        }
        requirePlacementOwner(env, db, table, epoch);
    }

    private static boolean samePlacementOwner(Env env, Database db, OlapTable table, long epoch) {
        return env.isMaster() && env.isReady() && env.getEpoch() == epoch
                && env.getInternalCatalog().getDbNullable(db.getId()) == db
                && db.getTableNullable(table.getId()) == table;
    }

    private static void requirePlacementOwner(Env env, Database db, OlapTable table, long epoch)
            throws DdlException {
        if (Thread.currentThread().isInterrupted()) {
            throw new DdlException("Interrupted while preparing changelog placement");
        }
        if (!samePlacementOwner(env, db, table, epoch)) {
            throw new DdlException("Changelog placement lost its original table or leader");
        }
    }

    private static long reservationSize(OlapTable table) throws DdlException {
        long size = 2;
        for (Partition partition : table.getPartitions()) {
            if (table.hasChangelogLockWaiters()) {
                return -1;
            }
            long buckets = partition.getDistributionInfo().getBucketNum();
            long replicas = table.getPartitionInfo().getReplicaAllocation(partition.getId()).getTotalReplicaNum();
            if (buckets <= 0 || replicas <= 0) {
                throw new DdlException("Invalid changelog layout for partition " + partition.getId());
            }
            size = Math.addExact(size, Math.multiplyExact(buckets, 1L + replicas));
        }
        return table.hasChangelogLockWaiters() ? -1 : size;
    }

    private static ChangelogSwitchInfo existing(OlapTable table, ChangelogAlterPlan plan) throws DdlException {
        if (table.hasPendingChangelogIntent()) {
            throw new DdlException("Changelog journal acknowledgement pending");
        }
        ChangelogSwitchInfo job = table.getChangelogSwitchIntent();
        if (job == null || job.isReleased()) {
            return null;
        }
        if (job.isPreparing() && job.getPlacement() != null && job.getTarget().equals(plan.getTarget())
                && job.matchesSource(table.getChangelogPeriodId(), table.getBaseSchemaVersion(),
                        table.getChangelogConfig())) {
            return job;
        }
        throw new DdlException("Conflicting changelog job " + job.getJobId() + " in " + job.getState());
    }

    // A base commit can precede visibility. These are per-partition targets only. They are
    // neither receipts from the companion replicas nor authority to publish an empty range.
    static final class CatchUpTarget {
        final long start;
        final long visible;
        final long committed;

        CatchUpTarget(long start, long visible, long committed) {
            this.start = start;
            this.visible = visible;
            this.committed = committed;
        }
    }

    // Caller holds the table read lock. These live observations never extend the journaled prefix.
    // A queued writer invalidates only this sample. Never return a partial partition map.
    static Map<Long, CatchUpTarget> catchUpTargets(OlapTable table, ChangelogSwitchInfo job)
            throws AnalysisException {
        checkTargetSource(table, job);
        Map<Long, CatchUpTarget> targets = new HashMap<>();
        for (var entry : job.getPartitionVersions().entrySet()) {
            if (table.hasChangelogLockWaiters()) {
                return null;
            }
            targets.put(entry.getKey(), catchUpTarget(table, job, entry));
        }
        return table.hasChangelogLockWaiters() ? null : targets;
    }

    private static void checkTargetSource(OlapTable table, ChangelogSwitchInfo job) throws AnalysisException {
        if (table.getChangelogSwitchIntent() != job || job.getState() != State.PREPARED
                || table.getId() != job.getTableId() || job.getPlacement() == null
                || !job.matchesSource(table.getChangelogPeriodId(), table.getBaseSchemaVersion(),
                        table.getChangelogConfig())
                || table.getPartitions().size() != job.getPartitionVersions().size()) {
            throw new AnalysisException("Stale changelog catch-up target");
        }
    }

    private static CatchUpTarget catchUpTarget(OlapTable table, ChangelogSwitchInfo job, Map.Entry<Long, Long> entry)
            throws AnalysisException {
        Partition partition = table.getPartition(entry.getKey());
        if (partition == null || partition.getState() != Partition.PartitionState.NORMAL) {
            throw new AnalysisException("Changelog partition unavailable: " + entry.getKey());
        }
        long start = entry.getValue();
        long visible = partition.getVisibleVersion();
        long committed = partition.getCommittedVersion();
        if (start < 1 || visible < start || committed < visible || partition.getNextVersion() <= 0) {
            throw new AnalysisException("Inconsistent changelog versions for partition " + partition.getId());
        }
        long through = table.getBaseOnlyThrough(job.getJobId(), partition.getId());
        if (through != committed) {
            // Only cancel the preparation. Never ask a writer to retry an ambiguous version.
            throw new AnalysisException("Unproven base-only history for partition " + partition.getId()
                    + ", verified through " + through + ", committed " + committed);
        }
        return new CatchUpTarget(start, visible, committed);
    }

    // A final comparison needs no snapshot. Give up the observation, not the preparation,
    // if a writer queues while a partition is being checked.
    private static boolean matchesVisibleCut(OlapTable table, ChangelogSwitchInfo job, Map<Long, Long> committed,
            BooleanSupplier pending) throws AnalysisException {
        checkTargetSource(table, job);
        for (var entry : job.getPartitionVersions().entrySet()) {
            if (!pending.getAsBoolean() || table.hasChangelogLockWaiters()) {
                return false;
            }
            CatchUpTarget target = catchUpTarget(table, job, entry);
            Long expected = committed.get(entry.getKey());
            if (expected == null || target.visible != target.committed || target.committed != expected) {
                return false;
            }
        }
        return !table.hasChangelogLockWaiters();
    }

    static String describeTargets(OlapTable table, ChangelogSwitchInfo job) {
        try {
            // SHOW runs under the source read lock. Count in one pass without retaining
            // a partition snapshot or scanning it again after a writer has queued.
            checkTargetSource(table, job);
            Map<Long, Long> versions = job.getPartitionVersions();
            int advanced = 0;
            int publishing = 0;
            for (var entry : versions.entrySet()) {
                if (table.hasChangelogLockWaiters()) {
                    return "Changelog partition sampling deferred";
                }
                CatchUpTarget target = catchUpTarget(table, job, entry);
                if (target.committed > target.start) {
                    advanced++;
                }
                if (target.committed > target.visible) {
                    publishing++;
                }
            }
            if (table.hasChangelogLockWaiters()) {
                return "Changelog partition sampling deferred";
            }
            return advanced + "/" + versions.size() + " partitions advanced, " + publishing + " awaiting visibility";
        } catch (AnalysisException e) {
            return e.getMessage();
        }
    }

    // Only freezeCut can issue this proof. It cannot authorize another sample, table or leader term.
    public static final class PendingLsnCheck {
        private final OlapTable table;
        private final long epoch;
        private final CommitCheck writers;
        private final ChangelogSwitchInfo frozen;

        private PendingLsnCheck(OlapTable table, long epoch, CommitCheck writers, ChangelogSwitchInfo frozen) {
            this.table = table;
            this.epoch = epoch;
            this.writers = writers;
            this.frozen = frozen;
        }

        public boolean matches(OlapTable target, long term, CommitCheck sample, ChangelogSwitchInfo cut) {
            return table == target && epoch == term && writers == sample && frozen == cut;
        }
    }

    // A successful base write can still have lost the first batch of staged LSNs. Check the
    // sealed reports on the activation worker, before sampling the clock or taking the table lock.
    // Local to one inspection, never saved in a cursor or reconstructed from a count.
    // Re-read every rowset after prefix verification. A stream which is still sealed
    // has no version and will receive its normal TSO at final commit after installation.
    private static final class SealedStreams {
        private final CommitCheck sample;
        private final Map<Long, Map<Long, TChangelogInspectResult>> reads = new HashMap<>();
        private final Map<Long, TUniqueId> bases = new HashMap<>();
        private final Map<Long, TUniqueId> companions = new HashMap<>();
        private final Set<TUniqueId> tablets = new HashSet<>();
        private final Set<String> rowsets = new HashSet<>();
        private boolean rereading;
        private boolean interrupted;
        // Only a hint for the private tail. Both generations must be
        // superseded before any later snapshot can supply evidence.
        private CatchUpReads publicationReads;
        private CommitCheck collecting;
        private CommitCheck joining;

        private boolean followsCommitOf(CommitCheck prior) {
            for (var entry : prior.getPendingWrites().entrySet()) {
                long id = entry.getKey();
                if ((entry.getValue() == Status.COLLECTING || entry.getValue() == Status.MAY_JOIN)
                        && sample.getPendingWrites().get(id) == Status.BE_UNVERIFIED
                        && !sample.isPrecommitted(id) && sample.getProbes().containsKey(id)) {
                    return true;
                }
            }
            return false;
        }

        private SealedStreams(CommitCheck sample) {
            this.sample = sample;
        }

        private int sourceCount() {
            return reads.values().stream().mapToInt(Map::size).sum();
        }

        private boolean observe(long txn, long replica, TChangelogInspectResult result) {
            if (rereading) {
                return result.equals(reads.getOrDefault(txn, Map.of()).get(replica));
            }
            var copy = result.deepCopy();
            if (!bases.containsKey(replica) && (!tablets.add(copy.getBaseUid())
                    || !tablets.add(copy.getCompanionUid()))) {
                return false;
            }
            return bases.computeIfAbsent(replica, k -> copy.getBaseUid()).equals(copy.getBaseUid())
                    && companions.computeIfAbsent(replica, k -> copy.getCompanionUid()).equals(copy.getCompanionUid())
                    && rowsets.add(copy.getRowsetId())
                    && reads.computeIfAbsent(txn, k -> new HashMap<>()).putIfAbsent(replica, copy) == null;
        }

        private boolean confirm(Env env, OlapTable table, ChangelogSwitchInfo job, long epoch,
                ChangelogStagedSchema.PairSender sender, ChangelogInspection.Evidence evidence) {
            if (rereading || !reads.keySet().equals(sample.getPendingWrites().keySet())
                    || !evidence.matchesSealedSources(bases, companions, rowsets)) {
                return false;
            }
            rereading = true;
            if (!verifyPendingLsns(env, table, job, epoch, sample, sender, this)) {
                return false;
            }
            interrupted = !sample.canInspectSealed(job, env.getGlobalTransactionMgr());
            return !interrupted && env.getEpoch() == epoch;
        }

        private boolean overtaken(Env env, ChangelogSwitchInfo job, long epoch) {
            return interrupted && env.getEpoch() == epoch
                    && !sample.canInspectSealed(job, env.getGlobalTransactionMgr());
        }
    }

    private static boolean matchesPending(SealedStreams sealed, long txn, TChangelogInspectRequest read,
            TChangelogInspectResult result) {
        return ChangelogInspection.matches(read, result)
                && (sealed == null || sealed.observe(txn, read.getBaseReplicaId(), result));
    }

    private static boolean verifyPendingLsns(Env env, OlapTable table, ChangelogSwitchInfo job, long epoch,
            CommitCheck writers, ChangelogStagedSchema.PairSender sender, SealedStreams sealed) {
        boolean frozen = job.getFrozenCut() != null;
        if (!frozen) {
            sender = sender.bind(table, job);
        }
        for (long txn : writers.getPrecommitted()) {
            var probe = writers.getProbes().get(txn);
            if (writers.getPendingWrites().get(txn) != Status.BE_UNVERIFIED
                    || probe == null || probe.getTargets().isEmpty()) {
                return false;
            }
            var plan = probe.toThrift();
            List<TChangelogInspectRequest> batch = new ArrayList<>();
            for (var target : probe.getTargets().entrySet()) {
                try {
                    var read = ChangelogInspection.request(job, txn, plan, target.getKey(), target.getValue());
                    if (read == null) {
                        return false;
                    }
                    batch.add(read.setVerifyPendingLsns(true));
                } catch (AnalysisException e) {
                    LOG.debug("Invalid pending LSN request for transaction {} replica {}", txn, target.getKey(), e);
                    return false;
                }
            }
            boolean parallel = batch.size() > 1 && sender instanceof HandoffInspector;
            if (parallel && batch.size() > 2) {
                batch.sort(Comparator.comparingLong(TChangelogInspectRequest::getBackendId)
                        .thenComparingLong(TChangelogInspectRequest::getPartitionId));
            }
            for (int i = 0; i < batch.size();) {
                // A writer can invalidate this sample while a replica is reading segments.
                // Stop the worker's remaining RPCs, without delaying the original writer.
                var manager = env.getGlobalTransactionMgr();
                if (env.getEpoch() != epoch || !(frozen ? writers.canInspectSealed(job, manager)
                        : writers.canFreeze(job, manager)) || !ChangelogStagedSchema.isCurrent(env, table, job)) {
                    if (sealed != null) {
                        sealed.interrupted = true;
                    }
                    return false;
                }
                var read = batch.get(i++);
                try {
                    if (parallel && i < batch.size()) {
                        var task = ChangelogInspection.startPendingRead(sender, writers, frozen, read,
                                batch.get(i));
                        if (task != null) {
                            var other = batch.get(i++);
                            TChangelogInspectResult left;
                            TChangelogInspectResult right;
                            try {
                                right = frozen ? sender.inspectSealed(other.deepCopy(), writers)
                                        : sender.inspect(other.deepCopy());
                            } finally {
                                left = task.join().checked();
                            }
                            if (!matchesPending(sealed, txn, read, left)
                                    || !matchesPending(sealed, txn, other, right)) {
                                return false;
                            }
                            continue;
                        }
                    }
                    var result = frozen ? sender.inspectSealed(read.deepCopy(), writers)
                            : sender.inspect(read.deepCopy());
                    if (!matchesPending(sealed, txn, read, result)) {
                        return false;
                    }
                } catch (TException e) {
                    if (sealed != null) {
                        sealed.interrupted = true;
                    }
                    LOG.debug("Unconfirmed pending LSNs for transaction {} replica {}",
                            txn, read.getBaseReplicaId(), e);
                    return false;
                }
            }
        }
        return true;
    }

    private record StagedCut(ChangelogSwitchInfo frozen, ChangelogStagedSchema schema) {
    }

    // Sample commits awaiting visibility as well. The clock observation is local and
    // nonblocking. Copying the journal record and waiting for it must not hold the table.
    private static StagedCut freezeCut(Env env, OlapTable table, ChangelogSwitchInfo job, long epoch,
            ChangelogStagedSchema.PairSender sender, Recovery recovery) throws UserException {
        // Classify in-flight sinks before taking a table lock. Old and late-bound
        // plans finish normally. Only the activation worker retries the sample.
        var manager = env.getGlobalTransactionMgr();
        CommitCheck writers = manager.inspectChangelogCommits(job);
        if (!writers.canFreeze(job, manager)) {
            return null;
        }
        if (recovery != null && recovery.deferMixedCut(job, writers)) {
            return null;
        }
        // The placement, schema hash and partition starts predate the cut. Rebuild the
        // descriptor while a queued writer can still defer the clock and the journal.
        ChangelogStagedSchema schema = ChangelogStagedSchema.resumeDescriptor(table, job);
        if (schema == null || env.getEpoch() != epoch || !writers.canFreeze(job, manager)
                || !ChangelogStagedSchema.isCurrent(env, table, job)) {
            return null;
        }
        boolean pending = !writers.getPrecommitted().isEmpty();
        if (pending && (!verifyPendingLsns(env, table, job, epoch, writers, sender, null)
                || !ChangelogStagedSchema.isCurrent(env, table, job))) {
            return null;
        }
        Map<Long, CatchUpTarget> targets;
        long lowerBound;
        if (!table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
            return null;
        }
        try {
            if (table.getChangelogSwitchIntent() != job || env.getEpoch() != epoch) {
                return null;
            }
            targets = catchUpTargets(table, job);
            if (targets == null || (pending && !writers.canFreeze(job, env.getGlobalTransactionMgr()))) {
                return null;
            }
            TSOService clock = env.getTSOService();
            lowerBound = clock == null ? -1 : clock.tryChangelogLowerBound(env);
        } finally {
            table.readUnlock();
        }
        if (lowerBound <= 0 || lowerBound > TSOTimestamp.MAX_REAL_TSO) {
            return null;
        }
        Map<Long, Long> committed = new HashMap<>();
        targets.forEach((id, target) -> committed.put(id, target.committed));
        ChangelogSwitchInfo frozen = job.withFrozenCut(lowerBound, committed);
        if (env.getEpoch() != epoch || !ChangelogStagedSchema.isCurrent(env, table, job)) {
            return null;
        }
        boolean recorded = pending
                ? env.recordChangelogCut(frozen, writers, new PendingLsnCheck(table, epoch, writers, frozen))
                : env.recordChangelogCut(frozen, writers);
        if (!recorded) {
            return null;
        }
        return env.getEpoch() == epoch && ChangelogStagedSchema.isCurrent(env, table, frozen)
                ? new StagedCut(frozen, schema) : null;
    }

    // Per-pass evidence. Only the journaled lower bound and committed versions are reusable.
    static final class CommitCut {
        enum Side { BEFORE, AFTER, UNKNOWN }

        final long epoch;
        final long lowerBound;
        final Map<Long, Long> committed;
        final Map<Long, Long> prefixDebt;
        final Map<Long, Long> advancedThrough;
        private final Map<Long, Status> pendingWrites;
        private final boolean pendingPrefix;

        final boolean completeOrder;
        final Map<Long, Published> ordered;
        final Map<Long, Long> missing;

        CommitCut(long epoch, long lowerBound, Map<Long, CatchUpTarget> sample, Map<Long, Long> confirmed,
                Map<Long, CatchUpTarget> latest, CommitCheck check) {
            this(epoch, lowerBound, sample, confirmed, latest, check, check.getPublished());
        }

        private CommitCut(long epoch, long lowerBound, Map<Long, CatchUpTarget> sample, Map<Long, Long> confirmed,
                Map<Long, CatchUpTarget> latest, CommitCheck check, Map<Long, Published> published) {
            this.epoch = epoch;
            this.lowerBound = lowerBound;
            pendingWrites = Map.copyOf(check.getPendingWrites());
            // An unversioned two-phase writer can finish while the last page is in flight.
            // Preserve only permission to resample, never a pending writer's proof.
            pendingPrefix = !pendingWrites.isEmpty() && Verification.canVerifyPrefix(check);
            Map<Long, Long> versions = new HashMap<>();
            Map<Long, Long> debt = new HashMap<>();
            Map<Long, Long> after = new HashMap<>();
            sample.forEach((id, target) -> {
                versions.put(id, target.committed);
                // Acknowledgements can cover at most the original visible target.
                long through = confirmed.getOrDefault(id, target.start);
                if (through < target.committed) {
                    debt.put(id, through + 1);
                }
                if (latest.get(id).committed > target.committed) {
                    after.put(id, latest.get(id).committed);
                }
            });
            committed = Map.copyOf(versions);
            prefixDebt = Map.copyOf(debt);
            advancedThrough = Map.copyOf(after);

            // Rebuild from this inspection alone. Never merge receipts from other
            // leaders or infer an event from an absent transaction. One incomplete
            // partition invalidates the entire transaction, including its other legs.
            Map<Long, Long> through = new HashMap<>(committed);
            Map<Long, Published> sources = new LinkedHashMap<>();
            Map<Long, Long> byTime = new TreeMap<>();
            boolean conflict = false;
            for (Map.Entry<Long, Published> entry : published.entrySet()) {
                Published source = entry.getValue();
                Side side = classify(source.getVersions(), source.getEventTso());
                if (side == Side.BEFORE) {
                    continue;
                }
                if (side != Side.AFTER || check.getPendingWrites().containsKey(entry.getKey())
                        || byTime.put(source.getEventTso(), entry.getKey()) != null) {
                    conflict = true;
                    break;
                }
            }
            if (!conflict) {
                for (long txnId : byTime.values()) {
                    Published source = published.get(txnId);
                    boolean contiguous = source.getVersions().entrySet().stream().allMatch(entry ->
                            entry.getValue() == through.get(entry.getKey()) + 1
                                    && entry.getValue() <= latest.get(entry.getKey()).visible);
                    if (!contiguous) {
                        break;
                    }
                    through.putAll(source.getVersions());
                    sources.put(txnId, source);
                }
            }
            ordered = java.util.Collections.unmodifiableMap(sources);
            Map<Long, Long> holes = new HashMap<>();
            after.forEach((id, last) -> {
                if (through.get(id) < last) {
                    holes.put(id, through.get(id) + 1);
                }
            });
            missing = Map.copyOf(holes);
            // A second transaction for an already covered version must not look like a complete suffix.
            completeOrder = !conflict && sources.size() == byTime.size() && missing.isEmpty();
        }

        // The original prefix stays fixed even if publication advances during an
        // RPC. Only the portion already visible may be installed as empty history.
        Map<Long, CatchUpTarget> prefix(Map<Long, CatchUpTarget> sample) throws AnalysisException {
            return prefix(sample, committed, advancedThrough);
        }

        private static Map<Long, CatchUpTarget> prefix(Map<Long, CatchUpTarget> sample,
                Map<Long, Long> committed, Map<Long, Long> advancedThrough) throws AnalysisException {
            if (!committed.keySet().equals(sample.keySet())) {
                throw new AnalysisException("Commit cut lost its partition set");
            }
            Map<Long, CatchUpTarget> result = new HashMap<>();
            for (Map.Entry<Long, CatchUpTarget> entry : sample.entrySet()) {
                long id = entry.getKey();
                long end = committed.get(id);
                CatchUpTarget now = entry.getValue();
                if (end < now.start || now.committed < advancedThrough.getOrDefault(id, end)) {
                    throw new AnalysisException("Changelog commit cut regressed");
                }
                result.put(id, new CatchUpTarget(now.start, Math.min(now.visible, end), end));
            }
            return result;
        }

        // Classify all touched partitions together. A mixed or preallocated timestamp
        // cannot excuse a missing event. The caller must still verify durable coverage.
        Side classify(Map<Long, Long> versions, long tso) {
            if (versions.isEmpty() || tso > TSOTimestamp.MAX_REAL_TSO || (tso != -1 && tso <= 0)) {
                return Side.UNKNOWN;
            }
            boolean before = tso == -1 || tso < lowerBound;
            for (Map.Entry<Long, Long> entry : versions.entrySet()) {
                Long cut = committed.get(entry.getKey());
                Long version = entry.getValue();
                if (cut == null || version == null || version <= 0 || (version <= cut) != before) {
                    return Side.UNKNOWN;
                }
            }
            return before ? Side.BEFORE : Side.AFTER;
        }
    }

    // Acknowledgements are volatile observations of one frozen pass. They cannot be combined
    // across leaders, used as a publication fence or substituted for a commit-order decision.
    static final class CatchUpPass {
        final ChangelogSwitchInfo job;
        final int requested;
        final int acknowledged;
        final Map<Long, Long> confirmedVersions;
        final CommitStatus commitStatus;
        final boolean prefixAdvanced;
        private final boolean resumePrivatePage;
        private final boolean deferredFullScan;
        // A verification interrupted by a writer can retain this exact object.
        // Give an advancing tail a turn before repeating the frozen history.
        private volatile boolean verificationYielded;
        // Scheduling only. Never carry a partially checked transaction into the next pass.
        private volatile boolean privatePageYielded;
        final int unverifiedTransactions;
        final int observedSources;
        final int publishedSources;
        final int derivedTransactions;
        final CommitCut cut;
        // Detached evidence for this observation only. Never submitted to the intent journal.
        final ActivationDecision activation;
        private final ActivationProof proof;
        // Scheduling hints only. Never infer publishability from a completed window.
        final ChangelogSourceWindow cursor;
        final Map<Long, BooleanSupplier> pinned;
        private final List<BooleanSupplier> activationPins;

        CatchUpPass(ChangelogSwitchInfo job, int requested, int acknowledged, Map<Long, Long> confirmedVersions,
                CommitStatus commitStatus, boolean prefixAdvanced, int unverifiedTransactions,
                int observedSources, int publishedSources, int derivedTransactions, CommitCut cut,
                ChangelogSourceWindow cursor, Map<Long, BooleanSupplier> pinned, ActivationDecision activation,
                ActivationProof proof, boolean resumePrivatePage, boolean deferredFullScan) {
            this.job = job;
            this.requested = requested;
            this.acknowledged = acknowledged;
            this.confirmedVersions = Map.copyOf(confirmedVersions);
            this.commitStatus = commitStatus;
            this.prefixAdvanced = prefixAdvanced;
            this.resumePrivatePage = resumePrivatePage;
            this.deferredFullScan = deferredFullScan;
            this.unverifiedTransactions = unverifiedTransactions;
            this.observedSources = observedSources;
            this.publishedSources = publishedSources;
            this.derivedTransactions = derivedTransactions;
            this.cut = cut;
            this.cursor = cursor;
            this.pinned = Map.copyOf(pinned);
            this.activationPins = proof == null ? List.of() : List.copyOf(this.pinned.values());
            this.activation = activation;
            this.proof = proof;
        }

        // Preparation may lose a race with a writer. Drop this sample; do not retry the writer.
        PreparedActivation prepareActivation() throws AnalysisException, IOException {
            if (proof == null || proof.table.isWriteLockHeldByCurrentThread()
                    || !proof.claimed.compareAndSet(false, true) || !activation.confirms(job)
                    || !pinned.keySet().equals(job.getPlacement().getPairs().keySet())
                    || !matchesObservation() || !proof.staged.checkRollingPlacement(proof.table, job)) {
                return null;
            }
            JournalBatch.Entity entity = activation.serializeForReplay();
            return matchesObservation() ? new PreparedActivation(this, entity) : null;
        }

        private boolean writerChangedBeforeOffer() throws AnalysisException {
            OlapTable table = proof.table;
            Env env = proof.env;
            if (!env.isReady() || !env.isMaster() || env.getEpoch() != cut.epoch
                    || job.expiredAt(System.currentTimeMillis()) || !table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
                return false;
            }
            try {
                return !table.hasChangelogLockWaiters() && table.getChangelogPlanEpoch() == proof.planEpoch
                        && table.getChangelogSwitchIntent() == job
                        && env.getGlobalTransactionMgr().recheckChangelogCommits(table, proof.check)
                                == CommitStatus.CHANGED;
            } finally {
                table.readUnlock();
            }
        }

        private boolean matchesObservation() throws AnalysisException {
            if (!proof.table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
                return false;
            }
            try {
                return matchesLocked(() -> true, true);
            } finally {
                proof.table.readUnlock();
            }
        }

        private boolean matchesLocked(BooleanSupplier pending, boolean checkEndpoints) throws AnalysisException {
            OlapTable table = proof.table;
            Env env = proof.env;
            if (table.getChangelogSwitchIntent() != job || table.getChangelogPlanEpoch() != proof.planEpoch
                    || table.getBaseIndexId() != job.getPlacement().getSourceIndexId()
                    || env.getEpoch() != cut.epoch || !env.isMaster() || !env.isReady()) {
                return false;
            }
            Database db = env.getInternalCatalog().getDbNullable(job.getDbId());
            if (db == null || db.isDropped() || table.isDropped || db.getTableNullable(job.getTableId()) != table) {
                return false;
            }
            if (!matchesVisibleCut(table, job, activation.getCommitted(), pending)) {
                return false;
            }
            if (checkEndpoints && !matchesEndpoints(pending)) {
                return false;
            }
            return pending.getAsBoolean() && !table.hasChangelogLockWaiters()
                    && !job.expiredAt(System.currentTimeMillis())
                    && env.isMaster() && env.isReady()
                    && env.getEpoch() == cut.epoch
                    && mayOrder(env.getGlobalTransactionMgr().recheckChangelogCommits(table, proof.check),
                            proof.check, proof.sealed);
        }

        private boolean matchesEndpoints(BooleanSupplier pending) {
            OlapTable table = proof.table;
            // A writer can queue during a backend identity check under either lock.
            // Discard this observation before visiting another replica or checking the writer generation.
            for (BooleanSupplier pin : activationPins) {
                if (!pending.getAsBoolean() || table.hasChangelogLockWaiters() || !pin.getAsBoolean()) {
                    return false;
                }
            }
            // Disk reports are independent of the table lock. At final ordering, recheck
            // earlier endpoints around the last observation before sampling writer activity.
            // Reuse the captured predicates only. Never repin or perform an RPC here.
            if (table.isWriteLockHeldByCurrentThread()) {
                for (int i = activationPins.size() - 2; i >= 0; --i) {
                    if (!pending.getAsBoolean() || table.hasChangelogLockWaiters()
                            || !activationPins.get(i).getAsBoolean()) {
                        return false;
                    }
                }
            }
            return pending.getAsBoolean() && !table.hasChangelogLockWaiters();
        }
    }

    static final class ActivationProof {
        private final SealedStreams sealed;
        final Env env;
        final OlapTable table;
        final ChangelogStagedSchema staged;
        final CommitCheck check;
        final long planEpoch;
        final AtomicBoolean claimed = new AtomicBoolean();

        private ActivationProof(Env env, OlapTable table, ChangelogStagedSchema staged, CommitCheck check,
                SealedStreams sealed) {
            this.sealed = sealed;
            this.env = env;
            this.table = table;
            this.staged = staged;
            this.check = check;
            this.planEpoch = table.getChangelogPlanEpoch();
        }

        boolean stillOrderedFor(ChangelogSwitchInfo job) {
            return sealed == null ? check.stillClearFor(job)
                    : sealed.sample == check && sealed.rereading && check.canInspectSealed(job,
                            env.getGlobalTransactionMgr());
        }
    }

    // Only a complete, single-use observation can enter EditLog. Replay data alone
    // cannot construct this object or obtain the live queue.
    public static final class PreparedActivation {
        private final CatchUpPass pass;
        private final JournalBatch.Entity entity;
        private final AtomicBoolean taken = new AtomicBoolean();
        // Read only by the recovery worker after its own synchronous journal call returns.
        private boolean yieldedBeforeSlot;
        // Allocate outside commit order. Removing an id twice rejects duplicate replicas.
        private final Map<Long, ReplicaPair> unverified;

        private PreparedActivation(CatchUpPass pass, JournalBatch.Entity entity) {
            this.pass = pass;
            this.entity = entity;
            this.unverified = new HashMap<>(pass.job.getPlacement().getPairs());
        }

        JournalBatch.Entity takeForReplay() throws AnalysisException {
            return pass.proof.table.isWriteLockHeldByCurrentThread() && taken.compareAndSet(false, true)
                    && matchesUnderLock(() -> true, true) ? entity : null;
        }

        private boolean matchesUnderLock(BooleanSupplier pending, boolean checkEndpoints)
                throws AnalysisException {
            return pass.proof.staged.matchesActivationPlacement(pass.proof.table, pass.job, unverified, pending)
                    && !pass.proof.table.hasChangelogLockWaiters() && pass.matchesLocked(pending, checkEndpoints)
                    && pending.getAsBoolean() && !pass.proof.table.hasChangelogLockWaiters();
        }

        // Ordering-only rehearsal. Does not install a writer schema.
        EditLog.EditLogItem tryOrder(BlockingQueue<EditLog.EditLogItem> queue) throws AnalysisException {
            return order(queue, null, null);
        }

        public EditLog.EditLogItem tryJournalHandoff(EditLog journal, BlockingQueue<EditLog.EditLogItem> queue,
                BooleanSupplier sameSession) throws AnalysisException, IOException {
            Env env = pass.proof.env;
            BooleanSupplier live = () -> journal != null && env == Env.getCurrentEnv() && journal == env.getEditLog()
                    && !Config.forbid_running_alter_job && Config.enable_feature_changelog
                    && sameSession.getAsBoolean();
            if (!live.getAsBoolean()) {
                return null;
            }
            EditLog.EditLogItem entry = tryHandoff(queue, live);
            // taken is set before even attempting to reserve a slot. Once set, the journal
            // owns that attempt, including a full queue or a slot discarded by the flusher.
            yieldedBeforeSlot = entry == null && !taken.get() && live.getAsBoolean();
            return entry;
        }

        // Registry validation runs after the earlier leadership check. Keep this last
        // check local: no placement scans, journal I/O or waiting behind a writer.
        private boolean canAccept(BooleanSupplier live) {
            Env env = pass.proof.env;
            return env.isReady() && env.isMaster() && env.getEpoch() == pass.cut.epoch
                    && !pass.job.expiredAt(System.currentTimeMillis())
                    && (live == null || live.getAsBoolean());
        }

        // Detached queue used to rehearse installation without a live journal.
        EditLog.EditLogItem tryHandoff(BlockingQueue<EditLog.EditLogItem> queue) throws AnalysisException, IOException {
            return tryHandoff(queue, null);
        }

        private EditLog.EditLogItem tryHandoff(BlockingQueue<EditLog.EditLogItem> queue, BooleanSupplier live)
                throws AnalysisException, IOException {
            var table = pass.proof.table;
            if (taken.get() || table.isWriteLockHeldByCurrentThread() || !pass.matchesObservation()) {
                return null;
            }
            var staged = pass.proof.staged;
            var indexes = staged.buildCompanions(table, pass.job, pass.activation);
            var draft = table.prepareChangelogDraft(pass.activation, staged, indexes);
            return draft == null ? null : order(queue, draft, live);
        }

        private EditLog.EditLogItem order(BlockingQueue<EditLog.EditLogItem> queue,
                OlapTable.ActivationDraft draft, BooleanSupplier live) throws AnalysisException {
            OlapTable table = pass.proof.table;
            if (table.isWriteLockHeldByCurrentThread() || !taken.compareAndSet(false, true)) {
                return null;
            }
            // Reserve FIFO position before checking the transaction generation. Never offer or
            // await a journal entry under the table lock. A failed check consumes the proof.
            try (var slot = EditLog.ActivationSlot.offer(queue, entity)) {
                if (slot == null) {
                    return null;
                }
                // Building a large draft may outlive the admission heartbeats. Re-read
                // local membership outside the table lock, including nodes without a
                // replica in this job. The flusher can discard the slot at any time.
                if (live != null) {
                    ChangelogAlterPlan.checkCluster();
                    if (!live.getAsBoolean()) {
                        return null;
                    }
                }
                BooleanSupplier pending = slot::isPending;
                if (!slot.isPending() || !table.tryWriteLock(0, TimeUnit.MILLISECONDS)) {
                    return null;
                }
                try {
                    // A live draft still has to validate both registry directions. Check the original
                    // endpoint pins once, at the last opportunity before accepting the journal slot.
                    if (!matchesUnderLock(pending, draft == null)) {
                        return null;
                    }
                    return draft == null ? slot.accept()
                            : draft.tryInstall(pass.proof.env.getTabletInvertedIndex(),
                                    new ChangelogStagedSchema.WriteOrder(pass.activation, pass.proof, slot,
                                            () -> pass.matchesEndpoints(pending) && canAccept(live)));
                } finally {
                    table.writeUnlock();
                }
            }
        }
    }

    private static final class VerificationLimitExceeded extends Exception {
        private static final long serialVersionUID = 1L;
    }

    // Limit prefix backoff to 31 ms and frozen evidence to 127 ms. Never queue a reader ahead of
    // a writer or repeat an RPC. Share the prefix budget across all private derivations in the pass.
    private static final class CatchUpReads implements BooleanSupplier {
        private final int lastDelayMillis;
        private int delayMillis = 1;
        private int remainingMillis;
        private boolean yielded;
        private boolean pausedAtGroup;
        private boolean sawWriter;

        private final OlapTable backgroundTable;

        private CatchUpReads(OlapTable backgroundTable) {
            this(16, backgroundTable);
        }

        private CatchUpReads(int lastDelayMillis) {
            this(lastDelayMillis, null);
        }

        private CatchUpReads(int lastDelayMillis, OlapTable backgroundTable) {
            this.backgroundTable = backgroundTable;
            this.lastDelayMillis = lastDelayMillis;
            this.remainingMillis = 2 * lastDelayMillis - 1;
        }

        // An edit log flush can outlast several attempts. Spend the same bounded
        // sleep budget checking a hint, instead of using up lock probes while a
        // writer is known to hold the lock. No reader is queued. Only the normal
        // zero-timeout read and full ownership checks can authorize a receipt.
        private boolean retryAfterWriter(OlapTable table, int firstDelay) {
            return retryAfterWriter(table, firstDelay, false);
        }

        private boolean retryFrozenSource(OlapTable table) {
            return retryAfterWriter(table, 1, false, true);
        }

        private boolean retryAfterWriter(OlapTable table, int firstDelay, boolean observedWriter) {
            return retryAfterWriter(table, firstDelay, observedWriter, false);
        }

        private boolean retryAfterWriter(OlapTable table, int firstDelay, boolean observedWriter,
                boolean includeWaiters) {
            if (delayMillis > lastDelayMillis || Thread.currentThread().isInterrupted()) {
                return false;
            }
            // A fair lock also refuses a new reader behind a queued writer. Only
            // frozen evidence spends its existing wait budget on that queue. A
            // quiet hint still requires a new lock and all source checks.
            int pause = firstDelay;
            do {
                if (remainingMillis <= 0) {
                    return false;
                }
                int sleep = Math.min(pause, remainingMillis);
                try {
                    TimeUnit.MILLISECONDS.sleep(sleep);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return false;
                }
                remainingMillis -= sleep;
                pause = Math.min(4, pause * 2);
            } while (table.isWriteLocked() || (includeWaiters && table.hasChangelogLockWaiters()));
            // Distinct short flushes already spend the shared time budget. Escalate the
            // backoff only for unexplained misses, without resetting either budget.
            if (!observedWriter) {
                delayMillis *= 2;
            }
            return true;
        }

        @Override
        public boolean getAsBoolean() {
            // A single flush may span several probes. Share the original 31 ms across
            // the private scan. A fair lock also denies readers behind queued writers.
            // The hint cannot authorize a read. Recheck the lock and source after yielding.
            if (backgroundTable != null) {
                boolean writer = backgroundTable.isWriteLocked() || backgroundTable.hasChangelogLockWaiters();
                sawWriter |= writer;
                yielded = !retryAfterWriter(backgroundTable, writer ? 1 : delayMillis, writer);
                return !yielded;
            }
            if (delayMillis > lastDelayMillis || Thread.currentThread().isInterrupted()) {
                return false;
            }
            try {
                TimeUnit.MILLISECONDS.sleep(delayMillis);
                delayMillis *= 2;
                return true;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }

        // Reserve time for the independent source and endpoint checks at a group boundary.
        // This is a scheduling hint only. No retry budget is renewed and a failed recheck
        // still discards all new work. A final verification never uses this shortcut.
        // A confirmed writer can consume most of the budget before the first group ends.
        // Stop only after all legs of one transaction. Misses without a writer continue
        // to use the group boundary, and never extend the shared retry budget.
        boolean pauseAfterWriter() {
            return sawWriter && pausePrivatePage();
        }

        boolean pausePrivatePage() {
            pausedAtGroup = remainingMillis < lastDelayMillis || delayMillis > lastDelayMillis;
            return pausedAtGroup;
        }

        boolean current(Env env, OlapTable table, ChangelogSwitchInfo job, long epoch) {
            // Only a failed lock probe in this identity check can preserve the old position.
            // An earlier collision cannot excuse a stale intent or a lost master term.
            yielded = false;
            return env.getEpoch() == epoch && ChangelogStagedSchema.isCurrentForCatchUp(env, table, job, this)
                    && env.getEpoch() == epoch;
        }

        // A writer can release the table before visit() sees it. Return only the previous
        // private page, never receipts from the interrupted scan or an admission candidate.
        CatchUpPass deferred(Env env, long epoch, ChangelogSwitchInfo job, CatchUpPass prior) {
            return deferred(env, epoch, job, prior, false);
        }

        CatchUpPass deferred(Env env, long epoch, ChangelogSwitchInfo job, CatchUpPass prior,
                boolean verifyingHistory) {
            return yielded ? Recovery.deferredPage(env, epoch, job, prior, verifyingHistory) : null;
        }

        boolean sample(Env env, OlapTable table, ChangelogSwitchInfo job, long epoch, CommitCheck check) {
            return currentSample(env, table, job, epoch, check, false, null, this);
        }
    }

    private static CatchUpPass catchUp(Env env, OlapTable table, ChangelogSwitchInfo job,
            ChangelogStagedSchema staged, Map<Long, CatchUpTarget> sample, CatchUpPass prior,
            long epoch, CommitCheck check, ChangelogStagedSchema.PairSender sender, int refreshPages)
            throws AnalysisException, VerificationLimitExceeded {
        sender = sender.bind(table, job);
        CommitCut previous = prior == null ? null : prior.cut;
        Map<Long, Long> frozenVersions = job.getFrozenCut().getCommitted();
        Map<Long, CatchUpTarget> targets = CommitCut.prefix(sample, frozenVersions,
                previous == null ? Map.of() : previous.advancedThrough);
        // The first partition can already be busy when the sender is bound. Share the
        // background budget across placement, intent and the following replica checks.
        CatchUpReads reads = new CatchUpReads(table);
        if (env.getEpoch() != epoch || !staged.checkRollingPlacement(table, job, reads)
                || !reads.current(env, table, job, epoch)) {
            return reads.deferred(env, epoch, job, prior);
        }
        // Never hold a writer or table lock during inspection. A positive observation
        // cannot remove a pending transaction or establish durable event coverage.
        ChangelogInspection.Evidence evidence = new ChangelogInspection.Evidence(job);
        int requested = 0;
        int acknowledged = 0;
        // A newly elected leader may already see a suffix on its first pass.
        // Freeze a finite range before the first RPC. Later commits cannot move the
        // finish line. Wait only in the background if visibility trails this range.
        Map<Long, Long> upper = new HashMap<>();
        long largestDelta = 0;
        for (var part : sample.entrySet()) {
            long id = part.getKey();
            long committed = part.getValue().committed;
            upper.put(id, committed);
            largestDelta = Math.max(largestDelta, committed - frozenVersions.get(id));
        }
        // Unlike a per-visit paging limit, the minimum final verification cost
        // cannot shrink: the cut and placement are durable and commits only advance.
        // Check outside the source lock, before any further private work.
        int replicas = job.getPlacement().getPairs().size();
        if (replicas > 0 && largestDelta > Verification.MAX_REPLICA_LEGS / replicas
                && Verification.requiredLegs(job, upper) > Verification.MAX_REPLICA_LEGS) {
            throw new VerificationLimitExceeded();
        }
        ChangelogSourceWindow cursor = prior == null ? null : prior.cursor;
        if (cursor != null && !prior.pinned.values().stream().allMatch(BooleanSupplier::getAsBoolean)) {
            cursor = null;
        }
        // Give a completed range a separate verification turn. Writers may already have
        // moved beyond that range. Sample a finite new upper bound and never chase it in a loop.
        // If verification failed and writers advanced, give ordinary paging the next turn.
        // A still-collecting writer has no published version in this prefix. It can
        // finish while we verify older, visible rows. Keep this work private until
        // a different, stable sample covers its independently verified suffix.
        boolean canVerifyPrefix = Verification.canVerifyPrefix(check);
        // A long-running writer can hold the same completed window for many visits.
        // Defer historical RPCs only. A new writer set, version or endpoint requires
        // a fresh pass, and this scheduling hint never contributes activation evidence.
        boolean inspectSealed = check.canInspectSealed(job, env.getGlobalTransactionMgr());
        boolean awaitingWriter = !inspectSealed && cursor != null && cursor.isComplete()
                && cursor.getAfter().equals(upper)
                && !upper.equals(job.getFrozenCut().getCommitted()) && !prior.pinned.isEmpty()
                && prior.commitStatus == CommitStatus.PENDING_WRITES && !check.getPendingWrites().isEmpty()
                && prior.cut.pendingWrites.equals(check.getPendingWrites());
        Verification verification = null;
        Verification deferred = null;
        if (!awaitingWriter && cursor != null && cursor.isComplete()
                && !cursor.getAfter().equals(job.getFrozenCut().getCommitted())
                && (cursor.getAfter().equals(upper) || (prior.derivedTransactions > 0 && !prior.verificationYielded))
                && canVerifyPrefix && sample.values().stream().allMatch(part -> part.committed == part.visible)) {
            verification = Verification.collect(env, table, job, epoch, check, cursor.getAfter(), upper, reads,
                    refreshPages);
            // A burst can refill the last page faster than we replay its prefix. Give the
            // new suffix one private turn. The next full scan still starts at the cut.
            if (verification != null && refreshPages == 0 && !prior.deferredFullScan
                    && prior.activation == null && prior.derivedTransactions > 0
                    && verification.arrivals >= Math.max(Verification.PRIVATE_GROUP_SIZE, prior.derivedTransactions)
                    && verification.ordered.size() - verification.arrivals >= Verification.PAGE_SIZE) {
                deferred = verification;
                verification = null;
            }
        }
        // Never fall back to ordinary paging for an ambiguous refresh. Without a
        // complete bounded read there is no permission to inspect another replica.
        if (refreshPages > 0 && verification == null) {
            return Recovery.deferredPage(env, epoch, job, prior);
        }
        if (cursor == null) {
            cursor = ChangelogSourceWindow.freeze(job, job.getFrozenCut().getCommitted(), upper,
                    job.getFrozenCut().getLowerBound());
        } else if (verification == null && cursor.isComplete() && !cursor.getAfter().equals(upper)) {
            cursor = cursor.extend(upper);
        }
        // A first writer may already be collecting at the frozen cut. Confirm every
        // replica now, but require a new observation and complete event receipts if
        // that writer commits. A pending writer can never certify an empty history.
        boolean quiet = cursor.isComplete() && cursor.getAfter().equals(upper)
                && upper.equals(job.getFrozenCut().getCommitted()) && visibleThrough(cursor, sample)
                && canVerifyPrefix && unchangedEmptyWindow(cursor, readWindow(env, job, cursor));
        // A previously derived page cannot advance without every unfinished partition's next head.
        // Continue probing pending writers below. Historical and prefix receipts must be
        // collected afresh once the missing head becomes visible.
        boolean awaitingHead = prior != null && cursor == prior.cursor && !prior.pinned.isEmpty()
                && !cursor.isComplete() && awaitingPublication(cursor, sample);
        boolean deferHistory = awaitingHead || awaitingWriter;
        boolean candidate = !deferHistory && (!cursor.isComplete() || quiet || verification != null);
        Map<Long, BooleanSupplier> endpoints = new HashMap<>();
        Map<Long, Long> confirmed = new HashMap<>();
        for (Map.Entry<Long, CatchUpTarget> entry : targets.entrySet()) {
            if (!deferHistory && (quiet || entry.getValue().visible > entry.getValue().start)) {
                confirmed.put(entry.getKey(), entry.getValue().visible);
            }
        }
        if (candidate) {
            for (var entry : job.getPlacement().getPairs().entrySet()) {
                ReplicaPair pair = entry.getValue();
                try {
                    BooleanSupplier endpoint = sender.pin(pair.getBackendId(), pair.getPathHash());
                    if (endpoint == null) {
                        candidate = false;
                        break;
                    }
                    endpoints.put(entry.getKey(), endpoint);
                } catch (TException e) {
                    candidate = false;
                    LOG.debug("Cannot verify changelog endpoint for replica {}", entry.getKey(), e);
                    break;
                }
            }
        }
        // A precommit can span the cut. Require a fresh, complete set of LSN
        // checks even if the same writer was inspected before freezing the cut.
        // This observation cannot certify a version or release a pending writer.
        int sources;
        int probes = check.getProbes().size();
        SealedStreams sealed = null;
        if (inspectSealed) {
            SealedStreams observed = candidate && sender instanceof HandoffInspector ? new SealedStreams(check) : null;
            boolean complete = verifyPendingLsns(env, table, job, epoch, check, sender, observed)
                    && env.getEpoch() == epoch && ChangelogStagedSchema.isCurrent(env, table, job)
                    && check.canInspectSealed(job, env.getGlobalTransactionMgr());
            sources = complete ? check.getProbes().values().stream().mapToInt(p -> p.getTargets().size()).sum() : 0;
            if (complete) {
                sealed = observed;
            }
        } else {
            sources = ChangelogInspection.inspect(env, table, job, check, sender);
        }
        Map<Long, Published> manifest = verification == null ? check.getPublished() : verification.ordered;
        boolean chunked = verification != null && verification.legs > Verification.CHUNK_LEGS;
        // A continuation cannot certify a switch regardless of its size. Only a first
        // page can prove the whole range or the visible head. Do not first rescan a
        // rolling sample for private work. Final verification still reads every leg.
        // A previously deferred head has no acknowledgements. Probe it afresh even
        // if its prefix is subsequently rejected, without advancing the cursor.
        boolean continuation = !cursor.getAfter().equals(frozenVersions) && prior != null
                && prior.requested > 0 && prior.requested == prior.acknowledged;
        // A retry still targets the same finite window even when another writer has extended
        // the live head. Only the retained bounds can tell us whether this page can finish it.
        boolean multiplePages = largestDelta > Verification.PAGE_SIZE && cursor.getUpper().entrySet().stream()
                .anyMatch(entry -> entry.getValue() - frozenVersions.get(entry.getKey()) > Verification.PAGE_SIZE);
        boolean privatePage = verification == null && !cursor.isComplete() && visibleThrough(cursor, sample)
                && (continuation || multiplePages);
        // A continuation shortened by a pending publication cannot certify the head.
        // Probe the pending writers and independently read each visible transaction.
        // Only a later full verification may use historical receipts for activation.
        // A shortened continuation is also private for placement checks. Share only
        // the remaining background read budget, without changing page boundaries.
        // If one partition alone already has more visible versions than a page can
        // hold, this first pass cannot certify even the visible head. Count only
        // versions inside the retained window, never a newer live upper bound.
        boolean longVisibleHead = multiplePages && cursor.getAfter().equals(frozenVersions)
                && cursor.getUpper().entrySet().stream().anyMatch(entry ->
                        Math.min(entry.getValue(), sample.get(entry.getKey()).visible)
                                - frozenVersions.get(entry.getKey()) > Verification.PAGE_SIZE);
        boolean privatePlacement = privatePage || (verification == null && !cursor.isComplete()
                && (continuation || longVisibleHead));
        // After a missed prefix, this continuation still cannot certify the head. Request
        // every prefix again, but do not replay the rolling sample before the new attempts.
        // A deferred head with no attempts and the final full verification still inspect it.
        boolean retryPrivatePrefix = verification == null && !cursor.isComplete()
                && prior != null && prior.cursor == cursor && prior.requested > prior.acknowledged
                && !prior.pinned.isEmpty() && !cursor.getAfter().equals(frozenVersions);
        boolean inspectHistory = !chunked && !deferHistory && !privatePlacement && !retryPrivatePrefix;
        // Keep the full manifest for CommitCut. Count only receipts after the
        // frozen prefix for completePage, including on the first quiet pass.
        Map<Long, Published> inspections = manifest;
        if (verification == null && inspectHistory) {
            inspections = new LinkedHashMap<>(manifest);
            inspections.values().removeIf(source -> Verification.beforeCut(source, job.getFrozenCut()));
        }
        int published = !inspectHistory ? 0 : ChangelogInspection.inspectPublished(
                env, table, job, check, sample, sender, evidence, inspections,
                verification == null ? () -> env.getEpoch() == epoch && !job.expiredAt(System.currentTimeMillis())
                        : () -> reads.sample(env, table, job, epoch, check), reads, verification != null);
        // Pair independent partitions only when every replica has a prefix request.
        // A nonempty window can skip idle partitions. Never consume a skipped peer
        // or overlap a source scan with a prefix RPC. Only the caller folds replies.
        boolean overlap = candidate && sender instanceof HandoffInspector && targets.size() > 1
                && (quiet || targets.values().stream().allMatch(target -> target.visible > target.start));
        var pairs = job.getPlacement().getPairs();
        var order = overlap ? pairs.keySet().stream()
                .sorted(Comparator.comparingLong((Long id) -> pairs.get(id).getBackendId())
                        .thenComparingLong(id -> pairs.get(id).getPartitionId())).iterator()
                : pairs.keySet().iterator();
        var replicasToCheck = Iterators.peekingIterator(order);
        while (replicasToCheck.hasNext()) {
            long replica = replicasToCheck.next();
            ReplicaPair pair = pairs.get(replica);
            CatchUpTarget target = targets.get(pair.getPartitionId());
            if (deferHistory || (target.visible == target.start && !quiet)) {
                continue;
            }
            if (quiet && (!candidate || !endpoints.get(replica).getAsBoolean())) {
                confirmed.remove(pair.getPartitionId());
                continue;
            }
            if (!reads.current(env, table, job, epoch)) {
                return reads.deferred(env, epoch, job, prior, verification != null);
            }
            // Use the visible prefix sampled before the first RPC. New commits belong to
            // the next pass. A lagging BE cannot make a different partition skip its turn.
            Long sibling = overlap && replicasToCheck.hasNext() ? replicasToCheck.peek() : null;
            ReplicaPair peer = sibling == null ? null : pairs.get(sibling);
            long version = peer == null ? 0 : targets.get(peer.getPartitionId()).visible;
            var task = peer != null && endpoints.get(sibling).getAsBoolean()
                    ? evidence.startPrefix(pair, sibling, version, sender) : null;
            requested++;
            try {
                if (evidence.confirmPrefix(replica, target.visible, sender)) {
                    acknowledged++;
                } else {
                    confirmed.remove(pair.getPartitionId());
                }
            } catch (TException e) {
                confirmed.remove(pair.getPartitionId());
                LOG.debug("Changelog catch-up unconfirmed for job {} replica {}", job.getJobId(), replica, e);
            } finally {
                // Even on a failed caller RPC, drain the sibling before sampling writers again.
                if (task != null) {
                    boolean accepted = task.join();
                    replicasToCheck.next();
                    requested++;
                    if (evidence.acceptPrefix(sibling, version, accepted)) {
                        acknowledged++;
                    } else {
                        confirmed.remove(peer.getPartitionId());
                    }
                }
            }
        }
        if (!reads.current(env, table, job, epoch)) {
            return reads.deferred(env, epoch, job, prior, verification != null);
        }
        // Even a single first page still needs a commit sample and independent
        // derivation. A lock miss before entering a partition can spend what remains
        // of the prefix budget. Never repeat a partial partition or a replica RPC.
        boolean scanning = privatePage || verification != null
                || (candidate && !quiet && requested > 0 && requested == acknowledged);
        BooleanSupplier retryPartition = () -> scanning && env.getEpoch() == epoch && reads.getAsBoolean();
        if ((requested > 0 || sources > 0) && !staged.checkRollingPlacement(table, job, retryPartition)) {
            return scanning ? reads.deferred(env, epoch, job, prior, verification != null) : null;
        }
        CommitStatus status;
        Map<Long, CatchUpTarget> current;
        while (true) {
            if (table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
                try {
                    if (env.getEpoch() != epoch || table.getChangelogSwitchIntent() != job) {
                        return null;
                    }
                    status = env.getGlobalTransactionMgr().recheckChangelogCommits(table, check);
                    if (status == null || status == CommitStatus.STALE_JOB) {
                        return null;
                    }
                    if (!table.hasChangelogLockWaiters()) {
                        current = catchUpTargets(table, job);
                        break;
                    }
                } finally {
                    table.readUnlock();
                }
            }
            // Before reading any partition, a queued writer wins just like a
            // failed tryReadLock. Recheck the generation after dropping the lock.
            if (!reads.getAsBoolean()) {
                return reads.deferred(env, epoch, job, prior, verification != null);
            }
        }
        if (current == null) {
            // A queued writer interrupted a partition walk. Discard all responses from
            // this pass, even if the writer has already left. Recheck only the old
            // position's endpoint pins and only after releasing the table lock.
            return Recovery.deferredPage(env, epoch, job, prior, verification != null);
        }
        boolean advanced = false;
        for (Map.Entry<Long, CatchUpTarget> entry : sample.entrySet()) {
            CatchUpTarget now = current.get(entry.getKey());
            advanced |= now.visible > entry.getValue().visible;
            if (now.visible < entry.getValue().visible || now.committed < entry.getValue().committed) {
                throw new AnalysisException("Base version regressed during changelog catch-up");
            }
        }
        // Construct the immutable ranges outside the table lock. Even a fully
        // acknowledged prefix cannot establish event coverage for the new suffix.
        if (env.getEpoch() != epoch || !env.isMaster() || !env.isReady()) {
            return null;
        }
        CommitCut cut = new CommitCut(epoch, job.getFrozenCut().getLowerBound(), targets, confirmed,
                current, check, manifest);
        int derived = 0;
        Verification ready = null;
        CommitCheck verifiedBy = check;
        ActivationDecision activation = null;
        Map<Long, BooleanSupplier> pins = prior == null ? Map.of() : prior.pinned;
        if (!pins.values().stream().allMatch(BooleanSupplier::getAsBoolean)) {
            // An endpoint changed during this pass. Restart from the journal next time.
            return null;
        }
        if (verification != null) {
            // Private work may finish its finite range during a commit. Only a fresh,
            // stable check can certify a later upper bound, never the old cursor.
            CommitCut head = new CommitCut(epoch, cut.lowerBound, targets, confirmed, sample, check, manifest);
            if (candidate && head.completeOrder && head.prefixDebt.isEmpty() && requested == acknowledged) {
                if (!staged.checkRollingPlacement(table, job, retryPartition)) {
                    return reads.deferred(env, epoch, job, prior, true);
                }
                BooleanSupplier currentCheck = () -> reads.sample(env, table, job, epoch, check);
                if (chunked) {
                    if (Verification.deriveChunks(env, table, job, check, sample, sender, evidence, head,
                            manifest, endpoints, reads)) {
                        published = verification.legs;
                        ready = verification;
                    }
                } else if (published == verification.legs && ChangelogInspection.derive(job, head, manifest,
                        sender, endpoints, currentCheck, evidence)) {
                    ready = verification;
                }
                // A full scan can itself advance beyond the scheduled position.
                // Keep its bounded head separate from any later transaction sample.
                if (ready != null) {
                    ready.verifiedCut = head;
                }
            }
            if (!reads.current(env, table, job, epoch)) {
                // Even the last derivation reply precedes the reverse source check.
                // A writer here interrupted verification regardless of the reply.
                return reads.deferred(env, epoch, job, prior, true);
            }
        } else if (quiet && candidate && requested == acknowledged
                && requested == job.getPlacement().getPairs().size()
                && endpoints.keySet().equals(job.getPlacement().getPairs().keySet())
                && (status == CommitStatus.CHANGED || (!advanced && (mayOrder(status, check, sealed)
                        || (status == CommitStatus.PENDING_WRITES && !inspectSealed
                                && Verification.hasCollector(check)))))) {
            // A collector still present at the reverse read may publish within the
            // same private budget. It cannot pass mayOrder or certify the empty cut.
            // A commit can become visible during the first prefix RPC. Acknowledge only
            // the frozen range here. Any later version needs independent event receipts.
            CommitCut head = status == CommitStatus.CHANGED
                    ? new CommitCut(epoch, cut.lowerBound, targets, confirmed, sample, check, manifest) : cut;
            if (head.completeOrder && head.ordered.isEmpty() && head.advancedThrough.isEmpty()
                    && head.prefixDebt.isEmpty()) {
                ready = new Verification();
                ready.end = cursor;
            }
        } else if (!quiet && candidate && cut.prefixDebt.isEmpty() && requested == acknowledged
                && (privatePlacement || staged.checkRollingPlacement(table, job))) {
            // The commit sample separates two placement walks. A writer can win
            // the next partition lock in either walk. Share the remaining budget
            // only on private pages, before reading that partition or deriving rows.
            if (privatePlacement && !staged.checkRollingPlacement(table, job, retryPartition)) {
                return reads.deferred(env, epoch, job, prior);
            }
            // Unlike a final verification, ordinary paging can make progress before
            // every partition publishes its full frozen range.
            // A pending version can publish during the source RPCs. Reading that version
            // against the original pending set would discard a whole page. This includes
            // a continuation that has already verified the preceding range privately.
            // The shortened page cannot certify the tail or authorize activation.
            boolean publishedDuringRead = advanced && status == CommitStatus.CHANGED
                    && (cursor.getAfter().equals(frozenVersions) || continuation) && cursor.getUpper().equals(upper)
                    && !visibleThrough(cursor, sample) && Verification.canVerifyPrefix(check, true);
            Map<Long, CatchUpTarget> visibility = publishedDuringRead ? sample : current;
            ChangelogSourceWindow readable = cursor;
            if (!visibleThrough(cursor, visibility)) {
                Map<Long, Long> visible = new HashMap<>();
                visibility.forEach((id, target) -> visible.put(id, target.visible));
                readable = cursor.visiblePrefix(visible);
            }
            ChangelogSourceWindow.Batch page = readable == null ? null : readWindow(env, job, readable);
            if (page != null && !page.getOrdered().isEmpty()
                    && (deferred == null || deferred.matchesTail(page))
                    && page.getOrdered().keySet().stream().noneMatch(check.getPendingWrites()::containsKey)) {
                // A first window can fit in one page but still outlast a foreground flush.
                // Keep its original bounds and stop only at a complete group. No partial
                // group, missing reply or visibility-limited read can certify this window.
                // An unfinished publication limits which sources can be read, not the
                // committed upper bound. A continuation can save an earlier complete
                // group only after rereading that same visibility-limited window.
                // A shortened page can stall within its first group even after an earlier
                // page advanced. On a fresh visit to the same position, use transaction
                // boundaries and reread the complete prefix before saving a position.
                boolean stalledShortPage = cursor != readable && prior != null && cursor == prior.cursor
                        && (continuation || cursor.getAfter().equals(frozenVersions)) && prior.derivedTransactions == 0
                        && prior.requested > 0 && prior.requested == prior.acknowledged;
                // A pending tail can shorten a first page that cannot certify even
                // the visible head. Preserve complete groups only after the same
                // independent reread used for a private continuation.
                boolean segmented = (cursor == readable || privatePlacement || stalledShortPage)
                        && page.getOrdered().size() > 1;
                // A short, interrupted private group can stall again on the next transaction.
                // Keep using single transactions for scheduling only. Recheck every receipt.
                boolean stalled = privatePage && prior != null && cursor == prior.cursor
                        && prior.derivedTransactions < Verification.PRIVATE_GROUP_SIZE
                        && (prior.derivedTransactions == 0 || !prior.resumePrivatePage)
                        && prior.requested > 0 && prior.requested == prior.acknowledged;
                boolean checkpointFirst = segmented && privatePage && prior != null
                        && cursor == prior.cursor && prior.privatePageYielded;
                int completed = derivePage(job, cut, page.getOrdered(), sender, endpoints,
                        () -> reads.sample(env, table, job, epoch, check), evidence,
                        segmented ? reads : null, stalled || stalledShortPage, checkpointFirst);
                boolean complete = completed == page.getOrdered().size();
                ChangelogSourceWindow partial = !complete && completed > 0
                        && (privatePlacement || stalledShortPage || reads.pausedAtGroup)
                        ? checkedPosition(env, job, readable, page, completed) : null;
                if (!reads.current(env, table, job, epoch)) {
                    CatchUpPass retained = reads.deferred(env, epoch, job, prior);
                    if (retained != null && privatePage && segmented && cursor == retained.cursor && reads.sawWriter) {
                        retained.privatePageYielded = true;
                    }
                    return retained;
                }
                // A private page can yield before reading a partition, using only the time
                // left in this pass. Keep the final placement and activation checks one-shot.
                BooleanSupplier retryPlacement = privatePlacement || partial != null ? reads : () -> false;
                if ((complete || partial != null) && staged.checkRollingPlacement(table, job, retryPlacement)
                        && pins.values().stream().allMatch(BooleanSupplier::getAsBoolean)
                        && endpoints.values().stream().allMatch(BooleanSupplier::getAsBoolean)
                        && reads.sample(env, table, job, epoch, check)) {
                    // The cursor schedules private work. Only a full set of current, independently
                    // checked receipts can form a candidate, even when the last page completed.
                    if (complete && !privatePage && canVerifyPrefix
                            && (status == CommitStatus.CHANGED || !advanced)
                            && page.getNext().isComplete()
                            && cursor.getAfter().equals(job.getFrozenCut().getCommitted())) {
                        // The first RPC can already overlap a commit. Validate the original
                        // head against the original sample, then require an independent tail.
                        CommitCut head = status == CommitStatus.CHANGED
                                ? new CommitCut(epoch, cut.lowerBound, targets, confirmed, sample, check, manifest)
                                : cut;
                        if (head.completeOrder && head.prefixDebt.isEmpty()) {
                            ready = Verification.completePage(job, cursor, page, head, upper, published);
                        }
                    } else if (complete && !page.getNext().isComplete() && !visibleThrough(cursor, sample)
                            && cursor.getAfter().equals(job.getFrozenCut().getCommitted())
                            && !check.getPendingWrites().isEmpty()
                            && (status == CommitStatus.PENDING_WRITES || status == CommitStatus.CHANGED)) {
                        // A delayed publication may finish during the first page RPCs. Keep
                        // the scheduling cursor intact and certify only the visible head here.
                        ready = Verification.publishedHead(env, job, page, cut, targets, confirmed, sample,
                                check, manifest, published);
                    }
                    cursor = complete ? page.getNext() : partial;
                    derived = completed;
                    pins = endpoints;
                }
            }
        }
        // Complete the RPCs before the final source read. This includes the first write
        // to a previously idle partition, which may arrive during its prefix confirmation.
        if (ready != null) {
            try {
                if (!evidence.confirmIdlePartitions(ready.end.getUpper(), sender, endpoints,
                        () -> currentSample(env, table, job, epoch, check))) {
                    ready = null;
                }
            } catch (TException | AnalysisException unavailable) {
                LOG.debug("Cannot verify idle replicas for changelog job {}", job.getJobId(), unavailable);
                ready = null;
            }
        }
        if (ready != null) {
            CommitCheck finalCheck = check;
            // Bound both the number of refreshes and their combined version span.
            // Every refresh needs a new FE observation and a complete source scan.
            // Only private work can overlap another commit. Never reuse an
            // older candidate when a new source, receipt or endpoint cannot be verified.
            int refreshes = 0;
            int priorGrowth = Verification.PAGE_SIZE + 1;
            boolean shrinking = true;
            boolean yieldedForPublication = false;
            // Charge every suffix transaction from the end actually inspected, including
            // versions already committed but not yet visible when this visit began.
            Map<Long, Long> inspectedThrough = ready.end.getUpper();
            while (true) {
                // A collecting writer may finish without committing. Always recheck
                // the complete range against the latest writer generation before activation.
                boolean moved = !mayOrder(status, finalCheck, sealed)
                        || !stableSample(env, table, job, epoch, finalCheck, sealed);
                if (!moved || ready.ordered.isEmpty()) {
                    // An empty first window must be checked even if a commit just arrived.
                    var retained = ready.reread(env, table, job, epoch, finalCheck);
                    if (retained == null) {
                        break;
                    }
                    if (!moved && stableSample(env, table, job, epoch, finalCheck, sealed)) {
                        // A single-page pass has not yet indexed the visible base rowsets. Include
                        // them before comparing pending streams, as the chunked path already does.
                        if (sealed != null && !evidence.fold(cut)) {
                            break;
                        }
                        if (sealed != null && !sealed.confirm(env, table, job, epoch, sender, evidence)) {
                            // A concurrent commit can invalidate an in-flight inspection. Discard
                            // the pending reads and require extend() to prove a changed generation.
                            // A conflicting reply or a transport failure alone ends this pass.
                            if (!sealed.overtaken(env, job, epoch)) {
                                break;
                            }
                        } else {
                            var attempt = finishActivation(env, table, job, staged, epoch, finalCheck, cut,
                                    ready.end.getUpper(), evidence, endpoints, retained, sealed);
                            if (!attempt.changed()) {
                                activation = attempt.decision();
                                break;
                            }
                        }
                        // A writer finished during the last replica checks. Charge it against
                        // this visit's existing refresh budget and reread the extended range.
                    }
                }
                boolean exhausted;
                CommitCheck fresh;
                Verification extension;
                CommitCheck interrupted = null;
                SealedStreams unpublished = null;
                while (true) {
                    // When confirmed suffixes converge, the last one or two
                    // writers can overtake a long scan even as it converges. Keep the original
                    // transaction bound and require a new, fully checked generation each time.
                    exhausted = ++refreshes > Verification.MAX_REFRESHES
                            && (!shrinking || refreshes > Verification.MAX_SHRINKING_REFRESHES);
                    fresh = exhausted ? null : env.getGlobalTransactionMgr().inspectChangelogCommits(job);
                    if (fresh == null || (interrupted != null && !Verification.canResumeTail(interrupted, fresh))) {
                        extension = null;
                        break;
                    }
                    var observed = new SealedStreams(fresh);
                    extension = ready.extend(env, table, job, epoch, finalCheck, observed, interrupted,
                            unpublished, !yieldedForPublication, inspectedThrough, targets, confirmed, evidence,
                            endpoints, sender);
                    if (observed.publicationReads != null) {
                        // Spend a refresh, never a second visit or a repeated inspection of a receipt.
                        unpublished = observed;
                        yieldedForPublication = true;
                        continue;
                    }
                    // A writer may supersede the snapshot before we see the new tail
                    // or during its first sealed read.
                    // No event has been derived for that tail yet. Discard every partial
                    // receipt, charge a refresh and restart at the last confirmed prefix.
                    if (extension != null || !observed.overtaken(env, job, epoch)) {
                        break;
                    }
                    shrinking = false;
                    interrupted = fresh;
                }
                if (extension == null) {
                    // A writer can finish during the reverse read, after the initial status check.
                    // Request fresh prefix receipts under the existing visit budget.
                    if (ready.emptyGenerationChanged) {
                        status = CommitStatus.CHANGED;
                    }
                    // A distinct generation can arrive before its complete tail is readable.
                    // Keep only the previously confirmed position after a full reverse reread,
                    // just as at the refresh limit. Neither a failed tail nor a repeated sample
                    // can certify the switch or contribute new progress.
                    if (ready.verifiedCut != null && (ready != verification || ready.newerCommit)
                            && !ready.end.getAfter().equals(cursor.getAfter())
                            && (exhausted || (fresh != null && fresh != finalCheck
                                    && currentSample(env, table, job, epoch, fresh)))) {
                        var prefix = ready.reread(env, table, job, epoch, finalCheck);
                        if (prefix != null
                                && evidence.verify(job, ready.verifiedCut, ready.end.getUpper(), prefix) != null
                                && endpoints.values().stream().allMatch(BooleanSupplier::getAsBoolean)
                                && staged.checkRollingPlacement(table, job)) {
                            cursor = ready.end;
                            pins = endpoints;
                        }
                    }
                    break;
                }
                int growth = extension.ordered.size() - ready.ordered.size();
                // A strictly decreasing sequence can reach one before the last sample.
                // Only the fifth successful refresh may tie there. Neither an earlier
                // plateau nor a missed observation may buy another refresh.
                boolean lastSingleton = refreshes == Verification.MAX_SHRINKING_REFRESHES - 1
                        && !yieldedForPublication && growth == 1 && priorGrowth == 1;
                shrinking &= growth > 0 && (growth < priorGrowth || lastSingleton);
                priorGrowth = growth;
                advanced |= !ready.end.getUpper().equals(extension.end.getUpper());
                if (extension.extendedEvidence != null) {
                    evidence = extension.extendedEvidence;
                }
                ready = extension;
                // A new generation cannot inherit pending source observations. Its own
                // independently sampled streams must also survive the final reverse read.
                sealed = extension.streams;
                probes = fresh.getProbes().size();
                sources = sealed == null ? 0 : sealed.sourceCount();
                finalCheck = fresh;
                cut = extension.verifiedCut;
                status = Verification.expectedStatus(fresh);
                published = extension.legs;
                if (ready.delayedCursor != null) {
                    // Only a scheduling hint. Activation still requires a new inspection
                    // with no pending transactions and a complete, independently read tail.
                    var prefix = ready.reread(env, table, job, epoch, finalCheck);
                    if (prefix == null || evidence.verify(job, cut, ready.end.getUpper(), prefix) == null
                            || !endpoints.values().stream().allMatch(BooleanSupplier::getAsBoolean)
                            || !staged.checkRollingPlacement(table, job)) {
                        break;
                    }
                    cursor = ready.delayedCursor;
                    pins = endpoints;
                }
                if (derived > 0) {
                    derived = extension.ordered.size();
                }
            }
            if (activation != null) {
                verifiedBy = finalCheck;
                cursor = ready.end;
                pins = endpoints;
            }
            // A writer may still be flushing after a nonempty tail, too. Use only
            // the remaining private read budget to check this exact intent. On a
            // yield discard all new receipts. Never retry activation or a replica RPC.
            if (activation == null) {
                if (!reads.current(env, table, job, epoch)) {
                    // A writer can arrive during the reverse read, after all replicas replied.
                    // On a moving head schedule its tail first. No receipt survives this visit.
                    return reads.deferred(env, epoch, job, prior, verification != null);
                }
            } else if (env.getEpoch() != epoch || !ChangelogStagedSchema.isCurrent(env, table, job)) {
                return null;
            }
        }
        return new CatchUpPass(job, requested, acknowledged, confirmed, status, advanced,
                status == CommitStatus.PENDING_WRITES ? probes : 0,
                status == CommitStatus.PENDING_WRITES ? sources : 0, published, derived, cut, cursor,
                activation == null ? pins : endpoints, activation, activation == null ? null
                        : new ActivationProof(env, table, staged, verifiedBy, sealed),
                (awaitingHead && advanced && status == CommitStatus.CHANGED && !awaitingPublication(cursor, current))
                        || (derived > 0 && reads.pausedAtGroup), deferred != null);
    }

    // A separate, bounded verification pass. No page, receipt or endpoint from an earlier
    // invocation is evidence here. Oversized ranges remain private and can still catch up.
    private static final class Verification {
        private static final int PAGE_SIZE = 128;
        private static final int PRIVATE_GROUP_SIZE = 16;
        // Bound full RPC snapshots separately from the lightweight transaction index.
        // An individual transaction is never split across chunks.
        private static final int CHUNK_LEGS = 4096;
        private static final int MAX_REPLICA_LEGS = 4 * CHUNK_LEGS;
        private static final int MAX_REFRESHES = 4;
        private static final int MAX_SHRINKING_REFRESHES = MAX_REFRESHES + 2;

        private final List<ChangelogSourceWindow> windows = new ArrayList<>();
        private final Map<Long, Published> ordered = new LinkedHashMap<>();
        private ChangelogSourceWindow end;
        private int legs;
        private int arrivals;

        // The original forward read proved the previous cursor split no transaction.
        // Require the independent private page to contain exactly that ordered suffix.
        private boolean matchesTail(ChangelogSourceWindow.Batch page) {
            if (!page.getNext().isComplete() || !end.getAfter().equals(page.getNext().getAfter())
                    || page.getOrdered().size() != arrivals) {
                return false;
            }
            var expected = ordered.entrySet().iterator();
            Iterators.advance(expected, ordered.size() - arrivals);
            for (var entry : page.getOrdered().entrySet()) {
                var prior = expected.next();
                if (!entry.getKey().equals(prior.getKey())
                        || !ChangelogInspection.sameSource(prior.getValue(), entry.getValue())) {
                    return false;
                }
            }
            return true;
        }

        // A final page of a longer walk is not independently sufficient. Require
        // the original boundary, every ordered source and every inspected replica.
        static Verification completePage(ChangelogSwitchInfo job, ChangelogSourceWindow start,
                ChangelogSourceWindow.Batch page, CommitCut cut, Map<Long, Long> upper, int inspected) {
            if (!start.getAfter().equals(job.getFrozenCut().getCommitted())
                    || !start.getUpper().equals(upper) || page.getNext() == null || !page.getNext().isComplete()
                    || !upper.equals(page.getNext().getAfter()) || !upper.equals(page.getNext().getUpper())
                    || page.getOrdered().isEmpty() || page.getOrdered().size() > PAGE_SIZE
                    || !new ArrayList<>(cut.ordered.keySet()).equals(new ArrayList<>(page.getOrdered().keySet()))) {
                return null;
            }
            Verification result = new Verification();
            for (var entry : page.getOrdered().entrySet()) {
                Published source = entry.getValue();
                if (!ChangelogInspection.sameSource(cut.ordered.get(entry.getKey()), source)
                        || source.getProbe().getTargets().size() > CHUNK_LEGS - result.legs) {
                    return null;
                }
                result.legs += source.getProbe().getTargets().size();
                result.ordered.put(entry.getKey(), source);
            }
            if (result.legs != inspected) {
                return null;
            }
            result.windows.add(start);
            result.end = page.getNext();
            return result;
        }

        private static Verification publishedHead(Env env, ChangelogSwitchInfo job, ChangelogSourceWindow.Batch page,
                CommitCut cut, Map<Long, CatchUpTarget> targets, Map<Long, Long> confirmed,
                Map<Long, CatchUpTarget> sample, CommitCheck check, Map<Long, Published> manifest, int published)
                throws AnalysisException {
            // The original sample stays pending. It cannot activate: extend() must observe
            // a new generation, re-read the entire ordered range and derive the remaining legs.
            if (!canVerifyPrefix(check, true)) {
                return null;
            }
            Map<Long, Long> through = page.getNext().getAfter();
            Map<Long, CatchUpTarget> visible = new HashMap<>();
            for (var entry : sample.entrySet()) {
                CatchUpTarget part = entry.getValue();
                if (part.visible != through.getOrDefault(entry.getKey(), -1L)) {
                    return null;
                }
                visible.put(entry.getKey(), new CatchUpTarget(part.start, part.visible, part.visible));
            }
            CommitCut head = new CommitCut(cut.epoch, cut.lowerBound, targets, confirmed, visible, check, manifest);
            if (!head.completeOrder || !head.prefixDebt.isEmpty()) {
                return null;
            }
            var start = ChangelogSourceWindow.freeze(job, head.committed, through, cut.lowerBound);
            var bounded = readWindow(env, job, start);
            return bounded == null ? null : completePage(job, start, bounded, head, through, published);
        }

        // Count replica observations from the durable cut, not from a scheduling
        // cursor. An inconsistent sample is not evidence that the limit was exceeded.
        private static int requiredLegs(ChangelogSwitchInfo job, Map<Long, Long> upper) {
            Map<Long, Long> frozen = job.getFrozenCut().getCommitted();
            if (!frozen.keySet().equals(upper.keySet())) {
                return -1;
            }
            Map<Long, Integer> replicas = new HashMap<>();
            job.getPlacement().getPairs().values().forEach(pair ->
                    replicas.merge(pair.getPartitionId(), 1, Integer::sum));
            int total = 0;
            for (var entry : upper.entrySet()) {
                long start = frozen.get(entry.getKey());
                int count = replicas.getOrDefault(entry.getKey(), 0);
                if (entry.getValue() < start || count == 0) {
                    return -1;
                }
                long delta = entry.getValue() - start;
                if (total > MAX_REPLICA_LEGS) {
                    continue;
                }
                if (delta > (MAX_REPLICA_LEGS - total) / count) {
                    total = MAX_REPLICA_LEGS + 1;
                } else {
                    total += (int) delta * count;
                }
            }
            return total;
        }

        private static boolean beforeCut(Published source, ChangelogSwitchInfo.FrozenCut frozen) {
            long tso = source.getEventTso();
            return (tso == -1 || (tso > 0 && tso < frozen.getLowerBound()))
                    && !source.getVersions().isEmpty() && source.getVersions().entrySet().stream().allMatch(leg ->
                            leg.getValue() > 0
                                    && leg.getValue() <= frozen.getCommitted().getOrDefault(leg.getKey(), -1L));
        }

        static Verification collect(Env env, OlapTable table, ChangelogSwitchInfo job, long epoch,
                CommitCheck check, Map<Long, Long> scheduledThrough, Map<Long, Long> upper, CatchUpReads reads,
                int refreshPages) throws AnalysisException {
            var frozen = job.getFrozenCut();
            Map<Long, Long> frozenVersions = frozen.getCommitted();
            int required = requiredLegs(job, upper);
            if (required <= 0 || required > MAX_REPLICA_LEGS) {
                return null;
            }
            long changes = 0;
            for (var entry : upper.entrySet()) {
                long delta = entry.getValue() - frozenVersions.get(entry.getKey());
                // Each transaction advances a given partition at most once. One partition
                // alone can rule out a refresh, but summing deltas can count a cross-partition write twice.
                long extra = entry.getValue() - scheduledThrough.get(entry.getKey());
                if (extra < 0 || extra > delta || extra > PAGE_SIZE) {
                    return null;
                }
                changes += delta;
            }
            Verification result = new Verification();
            result.end = ChangelogSourceWindow.freeze(job, frozenVersions, upper, frozen.getLowerBound());
            Map<Long, Long> through = new HashMap<>(frozenVersions);
            long last = frozen.getLowerBound() - 1;
            while (!result.end.isComplete()) {
                // These are private forward reads. A writer between pages may use the remaining
                // local read budget, shared with the replica checks. Never retry readWindow,
                // the final reverse scan, a failed receipt or admission.
                if ((refreshPages > 0 && result.windows.size() >= refreshPages)
                        || result.ordered.size() >= changes || !reads.sample(env, table, job, epoch, check)) {
                    return null;
                }
                result.windows.add(result.end);
                var page = readWindow(env, job, result.end);
                if (page == null || page.getNext() == null || !upper.equals(page.getNext().getUpper())
                        || page.getOrdered().isEmpty() || page.getOrdered().size() > PAGE_SIZE
                        || (!page.getNext().isComplete() && page.getOrdered().size() != PAGE_SIZE)) {
                    return null;
                }
                for (var entry : page.getOrdered().entrySet()) {
                    Published source = entry.getValue();
                    if (source == null || !source.isBaseOnly() || source.getProbe() == null
                            || source.getVersions().isEmpty() || source.getEventTso() <= last
                            || source.getEventTso() > TSOTimestamp.MAX_REAL_TSO
                            || source.getProbe().getTargets().size() > CHUNK_LEGS
                            || result.ordered.putIfAbsent(entry.getKey(), source) != null
                            || source.getProbe().getTargets().size() > MAX_REPLICA_LEGS - result.legs) {
                        return null;
                    }
                    last = source.getEventTso();
                    result.legs += source.getProbe().getTargets().size();
                    // The scheduled cursor must end between complete transactions. Count
                    // new transactions once, while still charging every replica above.
                    boolean arrived = false;
                    boolean scheduled = false;
                    for (var leg : source.getVersions().entrySet()) {
                        Long previous = through.get(leg.getKey());
                        if (previous == null || leg.getValue() != previous + 1
                                || leg.getValue() > upper.get(leg.getKey())) {
                            return null;
                        }
                        if (leg.getValue() > scheduledThrough.get(leg.getKey())) {
                            arrived = true;
                        } else {
                            scheduled = true;
                        }
                        through.put(leg.getKey(), leg.getValue());
                    }
                    if (scheduled && (arrived || result.arrivals > 0)) {
                        return null;
                    }
                    if (arrived && ++result.arrivals > PAGE_SIZE) {
                        return null;
                    }
                }
                result.end = page.getNext();
                if (!through.equals(result.end.getAfter())) {
                    return null;
                }
            }
            if (result.windows.isEmpty() || !through.equals(upper) || result.legs != required) {
                return null;
            }
            // The rolling scan may be incomplete. Any contradictory report still vetoes the pass.
            for (var entry : check.getPublished().entrySet()) {
                Published sample = entry.getValue();
                if (beforeCut(sample, frozen)) {
                    continue;
                }
                Published source = result.ordered.get(entry.getKey());
                if (source == null || !ChangelogInspection.sameSource(sample, source)) {
                    return null;
                }
            }
            return result;
        }

        // Read and derive complete transactions in commit order. The first read,
        // independent second read and full reply must agree before releasing a chunk.
        // Never mix receipts from earlier invocations, including after a lost reply.
        private static boolean deriveChunks(Env env, OlapTable table, ChangelogSwitchInfo job,
                CommitCheck check, Map<Long, CatchUpTarget> sample, ChangelogStagedSchema.PairSender sender,
                ChangelogInspection.Evidence evidence, CommitCut cut, Map<Long, Published> manifest,
                Map<Long, BooleanSupplier> endpoints, CatchUpReads reads) throws AnalysisException {
            if (manifest.isEmpty() || !evidence.fold(cut)) {
                return false;
            }
            Map<Long, Published> chunk = new LinkedHashMap<>();
            int legs = 0;
            for (var entry : manifest.entrySet()) {
                int count = entry.getValue().getProbe().getTargets().size();
                if (count <= 0 || count > CHUNK_LEGS) {
                    return false;
                }
                if (count > CHUNK_LEGS - legs) {
                    if (!deriveChunk(env, table, job, check, sample, sender, evidence, cut,
                            chunk, legs, endpoints, reads)) {
                        return false;
                    }
                    chunk.clear();
                    legs = 0;
                }
                chunk.put(entry.getKey(), entry.getValue());
                legs += count;
            }
            return deriveChunk(env, table, job, check, sample, sender, evidence, cut,
                    chunk, legs, endpoints, reads);
        }

        private static boolean deriveChunk(Env env, OlapTable table, ChangelogSwitchInfo job,
                CommitCheck check, Map<Long, CatchUpTarget> sample, ChangelogStagedSchema.PairSender sender,
                ChangelogInspection.Evidence evidence, CommitCut cut, Map<Long, Published> chunk,
                int legs, Map<Long, BooleanSupplier> endpoints, CatchUpReads reads) throws AnalysisException {
            BooleanSupplier current = () -> reads.sample(env, table, job, cut.epoch, check);
            return !job.expiredAt(System.currentTimeMillis()) && current.getAsBoolean()
                    && legs == ChangelogInspection.inspectPublished(env, table, job, check, sample,
                            sender, evidence, chunk, current, reads, true)
                    && ChangelogInspection.derive(job, cut, chunk, sender, endpoints, current, evidence)
                    && evidence.fold(cut);
        }

        private CommitCut verifiedCut;
        private ChangelogInspection.Evidence extendedEvidence;
        private boolean newerCommit;
        private boolean emptyGenerationChanged;
        private SealedStreams streams;
        // Unlike end (the checked prefix), this cursor retains the committed upper bound.
        private ChangelogSourceWindow delayedCursor;

        private static boolean canVerifyPrefix(CommitCheck check) {
            return canVerifyPrefix(check, false);
        }

        private static boolean canVerifyPrefix(CommitCheck check, boolean delayed) {
            // A joining, collecting or precommitted stream cannot contribute to the
            // visible prefix yet. Keep it pending until a fresh sample proves completion
            // and independently verifies the tail. A probe alone cannot establish this.
            for (var entry : check.getPendingWrites().entrySet()) {
                Status status = entry.getValue();
                if (status == Status.COLLECTING || status == Status.MAY_JOIN) {
                    continue;
                }
                if (status != Status.BE_UNVERIFIED || !check.getProbes().containsKey(entry.getKey())) {
                    return false;
                }
            }
            // A truncated window requires a real committed writer, never just a
            // collecting stream or a 2PC prepare without an assigned version.
            return delayed == check.getProbes().keySet().stream().anyMatch(id -> !check.isPrecommitted(id));
        }

        private static boolean reconcilePendingWriters(Env env, ChangelogSwitchInfo job,
                CommitCheck original, CommitCheck fresh) {
            var previous = original.getPendingWrites().keySet();
            var remaining = fresh.getPrecommitted();
            // An arrival has no earlier observation. Require a retained, unversioned root
            // matching the fresh plan. The whole new set is inspected twice below.
            for (long id : remaining) {
                if (previous.contains(id)) {
                    continue;
                }
                var state = env.getGlobalTransactionMgr().getTransactionState(job.getDbId(), id);
                var probe = fresh.getProbes().get(id);
                if (state == null || state.getDbId() != job.getDbId() || state.getTransactionId() != id
                        || state.getTransactionStatus() != TransactionStatus.PRECOMMITTED
                        || probe == null || probe.toThrift().getWriteTxnId() != id) {
                    return false;
                }
            }
            // A transaction disappearing from the pending set is not proof of rollback.
            // Look it up outside the table lock. An expired record or a child alias must
            // defer this visit, even if the visible versions did not advance.
            for (long id : previous) {
                if (remaining.contains(id)) {
                    continue;
                }
                TransactionState state = env.getGlobalTransactionMgr().getTransactionState(job.getDbId(), id);
                if (state == null || state.getDbId() != job.getDbId() || state.getTransactionId() != id
                        || state.getTransactionStatus() != TransactionStatus.ABORTED) {
                    return false;
                }
            }
            return true;
        }

        private static CommitStatus expectedStatus(CommitCheck check) {
            return check.getPendingWrites().isEmpty() ? CommitStatus.BE_UNVERIFIED : CommitStatus.PENDING_WRITES;
        }

        private static boolean sameProbe(CommitCheck original, CommitCheck fresh, long id) {
            var before = original.getProbes().get(id);
            var after = fresh.getProbes().get(id);
            if (before == null || after == null || before.getTargets().isEmpty()
                    || !before.getTargets().equals(after.getTargets())) {
                return false;
            }
            var plan = before.toThrift();
            return plan.getWriteTxnId() == id && plan.equals(after.toThrift());
        }

        private static boolean canResumeTail(CommitCheck interrupted, CommitCheck fresh) {
            var sealed = interrupted.getPrecommitted();
            if (fresh == interrupted || !sealed.equals(fresh.getPrecommitted())) {
                return false;
            }
            var pending = interrupted.getPendingWrites();
            var current = fresh.getPendingWrites();
            if (pending.equals(current)) {
                return true;
            }
            // An arriving writer without a version cannot change the already visible suffix.
            // Preserve only private work, and only if every interrupted stream is still sealed
            // with exactly the same plan. No receipt from the interrupted read is reusable.
            if (sealed.isEmpty() || !sealed.equals(pending.keySet()) || current.size() <= pending.size()
                    || !sealed.equals(interrupted.getProbes().keySet()) || !sealed.equals(fresh.getProbes().keySet())
                    || !canVerifyPrefix(interrupted) || !canVerifyPrefix(fresh)) {
                return false;
            }
            for (long id : sealed) {
                if (pending.get(id) != Status.BE_UNVERIFIED || current.get(id) != Status.BE_UNVERIFIED
                        || !sameProbe(interrupted, fresh, id)) {
                    return false;
                }
            }
            // canVerifyPrefix permits BE_UNVERIFIED only for the exact probe set above.
            return true;
        }

        // A streaming writer can attach its schema before assigning a version. This
        // transition may consume the remaining read budget, never certify a receipt.
        private static boolean followsRegistration(CommitCheck original, CommitCheck fresh) {
            var pending = original.getPendingWrites();
            var current = fresh.getPendingWrites();
            var sealed = original.getPrecommitted();
            if (!pending.keySet().equals(current.keySet()) || !sealed.equals(fresh.getPrecommitted())
                    || !sealed.equals(original.getProbes().keySet()) || !sealed.equals(fresh.getProbes().keySet())
                    || !canVerifyPrefix(original) || !canVerifyPrefix(fresh)) {
                return false;
            }
            for (long id : sealed) {
                if (pending.get(id) != Status.BE_UNVERIFIED || !sameProbe(original, fresh, id)) {
                    return false;
                }
            }
            boolean registered = false;
            for (var entry : pending.entrySet()) {
                Status next = current.get(entry.getKey());
                if (entry.getValue() != next) {
                    if (registered || entry.getValue() != Status.MAY_JOIN || next != Status.COLLECTING) {
                        return false;
                    }
                    registered = true;
                }
            }
            return registered;
        }

        // The same stream may register, commit and become visible in three distinct generations.
        // All three observations share the first read budget. No observation proves visibility.
        private static boolean registeredCommit(SealedStreams prior, CommitCheck fresh) {
            var joining = prior.collecting;
            var registered = prior.sample;
            var pending = registered.getPendingWrites();
            var current = fresh.getPendingWrites();
            var sealed = registered.getPrecommitted();
            if (prior.joining != null || joining == null || !followsRegistration(joining, registered)
                    || !pending.keySet().equals(current.keySet()) || !sealed.equals(fresh.getPrecommitted())
                    || fresh.getProbes().size() != sealed.size() + 1 || !canVerifyPrefix(fresh, true)) {
                return false;
            }
            for (var entry : pending.entrySet()) {
                long id = entry.getKey();
                if (joining.getPendingWrites().get(id) != entry.getValue()) {
                    // followsRegistration proved exactly one MAY_JOIN -> COLLECTING transition.
                    if (current.get(id) != Status.BE_UNVERIFIED || fresh.getProbes().get(id) == null
                            || fresh.isPrecommitted(id)) {
                        return false;
                    }
                } else if (entry.getValue() != current.get(id)
                        || (sealed.contains(id) && !sameProbe(registered, fresh, id))) {
                    return false;
                }
            }
            return true;
        }

        // The first full scan can end just before publication, including when the
        // collector already existed at the empty cut. That cut was independently
        // reread before extend(). Only a changed generation and a fully verified
        // visible tail can supply evidence. Never wait for a writer under a lock.
        private boolean canFollowFirstScan(CommitCheck original, CommitCheck fresh) {
            var sealed = original.getPrecommitted();
            // A complete first page has no scheduling cut to retain. It still covers
            // the entire visible range and must pass the same independent tail checks.
            return end.isComplete() && delayedCursor == null
                    && original.getProbes().keySet().equals(sealed) && fresh.getProbes().keySet().equals(sealed)
                    && sealed.stream().allMatch(id -> sameProbe(original, fresh, id));
        }

        private static boolean hasCollector(CommitCheck check) {
            var pending = check.getPendingWrites();
            return pending.containsValue(Status.COLLECTING) || pending.containsValue(Status.MAY_JOIN);
        }

        private static boolean samePendingTail(CommitCheck original, CommitCheck fresh, boolean delayed) {
            var pending = original.getPendingWrites();
            if (!pending.equals(fresh.getPendingWrites())
                    || !original.getPrecommitted().equals(fresh.getPrecommitted())
                    || !canVerifyPrefix(original, delayed) || !canVerifyPrefix(fresh, delayed)) {
                return false;
            }
            if (!delayed) {
                return hasCollector(original);
            }
            // A visible extension can end just before an assigned version. Only follow
            // the same committed writers. A precommit by itself has no assigned version.
            var probes = original.getProbes();
            if (!probes.keySet().equals(fresh.getProbes().keySet())) {
                return false;
            }
            boolean assigned = false;
            for (long id : probes.keySet()) {
                if (pending.get(id) != Status.BE_UNVERIFIED || !sameProbe(original, fresh, id)) {
                    return false;
                }
                assigned |= !original.isPrecommitted(id) && !fresh.isPrecommitted(id);
            }
            return assigned;
        }

        // Only the private worker yields, before it reads any tail receipts. No table or
        // transaction lock is held while sleeping. Use the remaining local read budget.
        private static boolean publicationChanged(Env env, OlapTable table, ChangelogSwitchInfo job,
                long epoch, CommitCheck sample, CatchUpReads reads) throws AnalysisException {
            while (reads.getAsBoolean()) {
                if (env.getEpoch() != epoch || job.expiredAt(System.currentTimeMillis())) {
                    return false;
                }
                if (!table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
                    continue;
                }
                try {
                    if (table.getChangelogSwitchIntent() != job || env.getEpoch() != epoch) {
                        return false;
                    }
                    if (table.hasChangelogLockWaiters()) {
                        continue;
                    }
                    var status = env.getGlobalTransactionMgr().recheckChangelogCommits(table, sample);
                    if (status != expectedStatus(sample)) {
                        return status == CommitStatus.CHANGED;
                    }
                } finally {
                    table.readUnlock();
                }
            }
            return false;
        }

        private Verification extend(Env env, OlapTable table, ChangelogSwitchInfo job, long epoch,
                CommitCheck original, SealedStreams observed, CommitCheck interrupted,
                SealedStreams unpublished, boolean canYield, Map<Long, Long> previous,
                Map<Long, CatchUpTarget> targets,
                Map<Long, Long> confirmed, ChangelogInspection.Evidence evidence,
                Map<Long, BooleanSupplier> endpoints, ChangelogStagedSchema.PairSender sender)
                throws AnalysisException {
            // New writers may already be collecting while the previous tail becomes
            // visible. Derive that tail privately, never treating it as a stable cut.
            CommitCheck fresh = observed.sample;
            if (fresh == original || (unpublished != null && (fresh == unpublished.sample
                    || fresh == unpublished.collecting || fresh == unpublished.joining))) {
                return null;
            }
            // The source window is still private. A writer between sampling and the local
            // snapshot shares the tail's existing read budget. Never retry an RPC
            // or the final admission. No lock is held during backoff.
            CatchUpReads tailReads = unpublished == null
                    ? new CatchUpReads(table) : unpublished.publicationReads;
            // Compare the immutable pending sets before taking the table lock.
            boolean following = canYield && unpublished == null && interrupted == null
                    && streams == null && samePendingTail(original, fresh, delayedCursor != null)
                    && (extendedEvidence != null || canFollowFirstScan(original, fresh));
            Map<Long, CatchUpTarget> latest;
            while (true) {
                if (!tailReads.sample(env, table, job, epoch, fresh)) {
                    return null;
                }
                if (!table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
                    if (!tailReads.getAsBoolean()) {
                        return null;
                    }
                    continue;
                }
                try {
                    if (env.getEpoch() != epoch || job.expiredAt(System.currentTimeMillis())) {
                        return null;
                    }
                    var priorStatus = env.getGlobalTransactionMgr().recheckChangelogCommits(table, original);
                    if (priorStatus != CommitStatus.CHANGED) {
                        // The current scan can finish before the next writer commits
                        // or publishes. Only the same pending tail can spend the single
                        // publication allowance. Neither observation constitutes evidence.
                        if (priorStatus != CommitStatus.PENDING_WRITES || !following
                                || env.getGlobalTransactionMgr().recheckChangelogCommits(table, fresh)
                                        != CommitStatus.PENDING_WRITES) {
                            return null;
                        }
                        latest = null;
                        break;
                    }
                    if ((unpublished != null && env.getGlobalTransactionMgr()
                                    .recheckChangelogCommits(table, unpublished.sample) != CommitStatus.CHANGED)
                            || (unpublished != null && unpublished.joining != null && env.getGlobalTransactionMgr()
                                    .recheckChangelogCommits(table, unpublished.joining) != CommitStatus.CHANGED)
                            || (unpublished != null && unpublished.collecting != null && env.getGlobalTransactionMgr()
                                    .recheckChangelogCommits(table, unpublished.collecting) != CommitStatus.CHANGED)
                            || (interrupted != null && env.getGlobalTransactionMgr()
                                    .recheckChangelogCommits(table, interrupted) != CommitStatus.CHANGED)) {
                        return null;
                    }
                    CommitStatus status = env.getGlobalTransactionMgr().recheckChangelogCommits(table, fresh);
                    if (status != expectedStatus(fresh)) {
                        // No tail reads yet. Only a superseded snapshot can spend another
                        // refresh. Discard it and require a distinct, fully checked sample.
                        observed.interrupted = status == CommitStatus.CHANGED;
                        return null;
                    }
                    if (!table.hasChangelogLockWaiters()) {
                        latest = catchUpTargets(table, job);
                        if (latest == null) {
                            return null;
                        }
                        break;
                    }
                } finally {
                    table.readUnlock();
                }
                // Recheck the old and new generations only if no partition
                // was read yet. An interrupted walk still needs new receipts.
                if (!tailReads.getAsBoolean()) {
                    return null;
                }
            }
            if (latest == null) {
                // Back off outside the lock. A later refresh must independently prove
                // that both observations were superseded and read the entire extension.
                if (publicationChanged(env, table, job, epoch, fresh, tailReads)) {
                    observed.publicationReads = tailReads;
                }
                return null;
            }
            // Only a distinct, rechecked generation with a later committed version
            // may preserve the position reached by an overtaken full scan.
            newerCommit = latest.entrySet().stream()
                    .anyMatch(e -> e.getValue().committed > end.getUpper().get(e.getKey()));
            boolean delayed = latest.values().stream().anyMatch(p -> p.committed != p.visible);
            boolean privateTail = interrupted != null
                    && fresh.getPendingWrites().size() > interrupted.getPendingWrites().size();
            if (!canVerifyPrefix(fresh, delayed) || (privateTail && (delayed || !newerCommit))) {
                return null;
            }
            Map<Long, Long> upper = new HashMap<>();
            latest.forEach((id, target) -> upper.put(id, target.visible));
            if (end.getUpper().equals(upper)) {
                // Only a newly visible suffix can replace the transient generation.
                // A stale intent, a rollback or a generation change alone cannot.
                if (unpublished != null) {
                    // A separate registration and commit must refer to the same writer.
                    // Only a later sample that supersedes every hint can supply a visible tail.
                    boolean followingWriter = unpublished.collecting == null
                            ? (delayed && newerCommit && observed.followsCommitOf(unpublished.sample))
                                    || (!delayed && !newerCommit && followsRegistration(unpublished.sample, fresh))
                            : delayed && newerCommit && registeredCommit(unpublished, fresh);
                    if (interrupted == null && followingWriter
                            && publicationChanged(env, table, job, epoch, fresh, tailReads)) {
                        observed.joining = unpublished.collecting;
                        observed.collecting = unpublished.sample;
                        observed.publicationReads = tailReads;
                    }
                    return null;
                }
                // A first writer can arrive after the reverse read of an empty range.
                // Give it the same bounded publication check as a nonempty prefix.
                // An empty range still cannot follow an unrelated delayed commit.
                if (canYield && interrupted == null && (delayed ? !ordered.isEmpty()
                        : hasCollector(fresh))) {
                    if (publicationChanged(env, table, job, epoch, fresh, tailReads)) {
                        observed.publicationReads = tailReads;
                    }
                    return null;
                }
            }
            ChangelogSourceWindow.Batch visiblePage = null;
            if (delayed) {
                // Never drop an invisible partition from the merge. The next source
                // of each unfinished partition must be known before advancing any of them.
                Map<Long, Long> committed = new HashMap<>();
                latest.forEach((id, target) -> committed.put(id, target.committed));
                var readable = end.extend(committed).visiblePrefix(upper);
                visiblePage = readable == null ? null : readWindow(env, job, readable);
                if (visiblePage == null || visiblePage.getOrdered().isEmpty()
                        || !visiblePage.getNext().getAfter().equals(upper)
                        || !visiblePage.getNext().getUpper().equals(committed)) {
                    return null;
                }
            }
            // A rollback or a stream precommit may change the generation without a new version.
            // Keep a nonempty prefix only after reconciling all arrivals and rollbacks.
            // Every writer must be sealed. The forward scan, all pending replica checks
            // and the final reverse read belong to the new generation.
            // Empty ranges still require a new round of prefix acknowledgements.
            boolean unchanged = end.getUpper().equals(upper);
            boolean pendingRefresh = unchanged && !fresh.getPendingWrites().isEmpty();
            if (unchanged && ordered.isEmpty()) {
                emptyGenerationChanged = !delayed && (fresh.getPendingWrites().isEmpty()
                        || fresh.getPrecommitted().equals(fresh.getPendingWrites().keySet()));
                return null;
            }
            if (pendingRefresh && (delayed || !(sender instanceof HandoffInspector)
                    || !fresh.getPrecommitted().equals(fresh.getPendingWrites().keySet())
                    || !canVerifyPrefix(original) || !fresh.canInspectSealed(job, env.getGlobalTransactionMgr()))) {
                return null;
            }
            // Even when the last writer left, an unchanged visible range is not a rollback receipt.
            if (unchanged && !reconcilePendingWriters(env, job, original, fresh)) {
                return null;
            }
            Verification next = collect(env, table, job, epoch, fresh, previous, upper, tailReads, 0);
            if (next == null || next.ordered.size() < ordered.size()
                    || unchanged != (next.ordered.size() == ordered.size())) {
                return null;
            }
            // Reconstruct the entire index, including a formerly partial last page. A
            // changed earlier source or a new transaction interleaved into the head vetoes it.
            var entries = next.ordered.entrySet().iterator();
            for (var prior : ordered.entrySet()) {
                var entry = entries.next();
                if (!entry.getKey().equals(prior.getKey())
                        || !ChangelogInspection.sameSource(prior.getValue(), entry.getValue())) {
                    return null;
                }
            }
            Map<Long, Published> tail = new LinkedHashMap<>();
            entries.forEachRemaining(entry -> tail.put(entry.getKey(), entry.getValue()));
            Map<Long, CatchUpTarget> checked = latest;
            if (visiblePage != null) {
                var page = visiblePage.getOrdered();
                if (tail.size() != page.size()) {
                    return null;
                }
                checked = new HashMap<>();
                for (var entry : tail.entrySet()) {
                    Published source = page.get(entry.getKey());
                    if (source == null || !ChangelogInspection.sameSource(entry.getValue(), source)) {
                        return null;
                    }
                }
                for (var entry : latest.entrySet()) {
                    CatchUpTarget part = entry.getValue();
                    checked.put(entry.getKey(), new CatchUpTarget(part.start, part.visible, part.visible));
                }
                next.delayedCursor = visiblePage.getNext();
            }
            var cut = new CommitCut(epoch, job.getFrozenCut().getLowerBound(), targets, confirmed,
                    checked, fresh, next.ordered);
            if (!cut.completeOrder || !cut.prefixDebt.isEmpty()) {
                return null;
            }
            // Only a complete visible extension can enter handoff. Observe the fresh
            // generation before deriving the tail, with no table or transaction lock.
            if (!privateTail && !delayed && sender instanceof HandoffInspector
                    && fresh.canInspectSealed(job, env.getGlobalTransactionMgr())) {
                if (!verifyPendingLsns(env, table, job, epoch, fresh, sender, observed)) {
                    return null;
                }
                observed.interrupted = !fresh.canInspectSealed(job, env.getGlobalTransactionMgr());
                if (observed.interrupted || env.getEpoch() != epoch) {
                    return null;
                }
                next.streams = observed;
            } else if (pendingRefresh) {
                return null;
            }
            // Derivation can finish one transaction and lose a later reply. Keep the
            // verified head separate until every transaction in this extension is folded.
            if (!unchanged) {
                var extended = evidence.forExtension(cut);
                if (extended == null || !deriveChunks(env, table, job, fresh, latest, sender, extended, cut,
                        tail, endpoints, tailReads)) {
                    return null;
                }
                next.extendedEvidence = extended;
            }
            next.verifiedCut = cut;
            return next;
        }

        Map<Long, Published> reread(Env env, OlapTable table, ChangelogSwitchInfo job, long epoch, CommitCheck check) {
            // Read the earliest page last so revocation during later work cannot hide behind
            // a successful tail receipt. Compare all sources again before issuing coverage.
            if (ordered.isEmpty()) {
                return end.isComplete() && unchangedEmptyWindow(end, readWindow(env, job, end)) ? Map.of() : null;
            }
            Map<Long, Published> retained = new HashMap<>();
            List<Long> ids = new ArrayList<>(ordered.keySet());
            ChangelogSourceWindow expected = end;
            for (int n = windows.size() - 1; n >= 0; --n) {
                // Revalidate the frozen pages even if a writer appended a new tail.
                // The caller checks stability after the last read and must obtain a
                // fresh commit check and replica receipts before extending the cut.
                if (!currentSample(env, table, job, epoch, check)) {
                    return null;
                }
                var page = readWindow(env, job, windows.get(n));
                if (page == null || page.getNext() == null || !page.getNext().getAfter().equals(expected.getAfter())
                        || !page.getNext().getUpper().equals(expected.getUpper())
                        || page.getOrdered().size() != Math.min(PAGE_SIZE, ordered.size() - n * PAGE_SIZE)) {
                    return null;
                }
                int offset = n * PAGE_SIZE;
                for (var entry : page.getOrdered().entrySet()) {
                    if (!ids.get(offset++).equals(entry.getKey())
                            || !ChangelogInspection.sameSource(ordered.get(entry.getKey()), entry.getValue())) {
                        return null;
                    }
                    retained.put(entry.getKey(), entry.getValue());
                }
                expected = windows.get(n);
            }
            Map<Long, Published> result = new LinkedHashMap<>();
            ids.forEach(id -> result.put(id, retained.get(id)));
            return result;
        }
    }

    // Any fully visible private page can yield, including the last. A failed group
    // contributes no position. Keep a single collision set across all replies in this visit.
    private static int derivePage(ChangelogSwitchInfo job, CommitCut cut, Map<Long, Published> ordered,
            ChangelogStagedSchema.PairSender sender, Map<Long, BooleanSupplier> endpoints,
            BooleanSupplier current, ChangelogInspection.Evidence evidence, CatchUpReads background,
            boolean stalled, boolean checkpointFirst) throws AnalysisException {
        if (background == null) {
            return ChangelogInspection.derive(job, cut, ordered, sender, endpoints, current, evidence)
                    ? ordered.size() : 0;
        }
        int completed = 0;
        int groupSize = stalled || checkpointFirst ? 1 : Verification.PRIVATE_GROUP_SIZE;
        Map<Long, Published> group = new LinkedHashMap<>();
        for (var entry : ordered.entrySet()) {
            group.put(entry.getKey(), entry.getValue());
            if (group.size() == groupSize || completed + group.size() == ordered.size()) {
                int confirmed = ChangelogInspection.deriveGroup(job, cut, group, sender, endpoints, current,
                        evidence, background::pauseAfterWriter);
                if (confirmed <= 0) {
                    break;
                }
                completed += confirmed;
                // If a writer outlasted the final identity check, establish a fresh
                // boundary before doing more RPCs. The ordinary page budget still applies.
                if (checkpointFirst && completed < ordered.size()) {
                    background.pausedAtGroup = true;
                    break;
                }
                if (confirmed < group.size() || (completed < ordered.size() && background.pausePrivatePage())) {
                    break;
                }
                group.clear();
            }
        }
        return completed;
    }

    // Re-read the same bounded window. Remember only the last complete transaction for scheduling.
    // In particular, neither its receipts nor a partly confirmed transaction can enter admission.
    private static ChangelogSourceWindow checkedPosition(Env env, ChangelogSwitchInfo job,
            ChangelogSourceWindow start, ChangelogSourceWindow.Batch page, int completed) throws AnalysisException {
        var fresh = readWindow(env, job, start);
        if (fresh == null || fresh.getOrdered().size() < completed) {
            return null;
        }
        Map<Long, Long> through = new HashMap<>(start.getAfter());
        var original = page.getOrdered().entrySet().iterator();
        var current = fresh.getOrdered().entrySet().iterator();
        long tso = 0;
        for (int i = 0; i < completed; i++) {
            var before = original.next();
            var after = current.next();
            if (!before.getKey().equals(after.getKey())
                    || !ChangelogInspection.sameSource(before.getValue(), after.getValue())) {
                return null;
            }
            through.putAll(after.getValue().getVersions());
            tso = after.getValue().getEventTso();
        }
        return ChangelogSourceWindow.freeze(job, through, start.getUpper(), tso + 1);
    }

    private static ChangelogSourceWindow.Batch readWindow(Env env, ChangelogSwitchInfo job,
            ChangelogSourceWindow window) {
        try {
            return env.getGlobalTransactionMgr().readChangelogWindow(job, window);
        } catch (AnalysisException unavailable) {
            // Missing manifests can race visibility or expiry. Leave the cursor unchanged.
            LOG.debug("Waiting for changelog sources for job {}", job.getJobId(), unavailable);
            return null;
        }
    }

    private static boolean unchangedEmptyWindow(ChangelogSourceWindow window, ChangelogSourceWindow.Batch page) {
        return page != null && page.getOrdered().isEmpty() && page.getNext() != null
                && page.getNext().isComplete() && page.getNext().getAfter().equals(window.getAfter());
    }

    private record ActivationAttempt(ActivationDecision decision, boolean changed) {
        private static final ActivationAttempt REJECTED = new ActivationAttempt(null, false);
        private static final ActivationAttempt CHANGED = new ActivationAttempt(null, true);
    }

    private static ActivationAttempt finishActivation(Env env, OlapTable table, ChangelogSwitchInfo job,
            ChangelogStagedSchema staged, long epoch, CommitCheck check, CommitCut cut,
            Map<Long, Long> committed, ChangelogInspection.Evidence evidence,
            Map<Long, BooleanSupplier> endpoints, Map<Long, Published> retained, SealedStreams sealed) {
        try {
            var coverage = evidence.verify(job, cut, committed, retained);
            if (coverage == null || !staged.checkRollingPlacement(table, job)
                    || !endpoints.values().stream().allMatch(BooleanSupplier::getAsBoolean)
                    || !ChangelogStagedSchema.isCurrent(env, table, job)) {
                return ActivationAttempt.REJECTED;
            }
            if (!table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
                return ActivationAttempt.REJECTED;
            }
            try {
                if (table.getChangelogSwitchIntent() != job || env.getEpoch() != epoch
                        || table.getBaseIndexId() != job.getPlacement().getSourceIndexId()) {
                    return ActivationAttempt.REJECTED;
                }
                CommitStatus status = env.getGlobalTransactionMgr().recheckChangelogCommits(table, check);
                if (status == CommitStatus.CHANGED) {
                    return ActivationAttempt.CHANGED;
                }
                if (!mayOrder(status, check, sealed) || !matchesVisibleCut(table, job, committed, () -> true)) {
                    return ActivationAttempt.REJECTED;
                }
            } finally {
                table.readUnlock();
            }
            if (env.getEpoch() != epoch || !ChangelogStagedSchema.isCurrent(env, table, job)
                    || !endpoints.values().stream().allMatch(BooleanSupplier::getAsBoolean)
                    || job.expiredAt(System.currentTimeMillis())) {
                return ActivationAttempt.REJECTED;
            }
            var decision = ActivationDecision.fromCoverage(coverage);
            // The last endpoint checks run outside the lock. Never hand out a stale
            // candidate. An extension must independently prove CHANGED under the lock.
            return stableSample(env, table, job, epoch, check, sealed)
                    ? new ActivationAttempt(decision, false) : ActivationAttempt.CHANGED;
        } catch (AnalysisException | IllegalArgumentException unavailable) {
            LOG.debug("No activation evidence for changelog job {}", job.getJobId(), unavailable);
            return ActivationAttempt.REJECTED;
        }
    }

    private static boolean awaitingPublication(ChangelogSourceWindow cursor, Map<Long, CatchUpTarget> sample) {
        for (var entry : cursor.getAfter().entrySet()) {
            long id = entry.getKey();
            long after = entry.getValue();
            if (after < cursor.getUpper().get(id) && sample.get(id).visible == after) {
                return true;
            }
        }
        return false;
    }

    private static boolean visibleThrough(ChangelogSourceWindow cursor, Map<Long, CatchUpTarget> current) {
        return cursor.getUpper().entrySet().stream().allMatch(entry ->
                current.get(entry.getKey()).visible >= entry.getValue());
    }

    private static boolean mayOrder(CommitStatus status, CommitCheck check, SealedStreams sealed) {
        return status == CommitStatus.BE_UNVERIFIED ? check.getPendingWrites().isEmpty()
                : status == CommitStatus.PENDING_WRITES && sealed != null && sealed.sample == check;
    }

    private static boolean stableSample(Env env, OlapTable table, ChangelogSwitchInfo job, long epoch,
            CommitCheck check, SealedStreams sealed) {
        return currentSample(env, table, job, epoch, check, true, sealed, () -> false);
    }

    private static boolean currentSample(Env env, OlapTable table, ChangelogSwitchInfo job, long epoch,
            CommitCheck check) {
        return currentSample(env, table, job, epoch, check, false, null, () -> false);
    }

    private static boolean currentSample(Env env, OlapTable table, ChangelogSwitchInfo job, long epoch,
            CommitCheck check, boolean verifying, SealedStreams sealed, BooleanSupplier retryRead) {
        while (true) {
            if (env.getEpoch() != epoch || job.expiredAt(System.currentTimeMillis())
                    || !ChangelogStagedSchema.isCurrentForCatchUp(env, table, job, retryRead)) {
                return false;
            }
            if (table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
                break;
            }
            // Nothing is held here. Revalidate the intent on every retry. Handoff and
            // final verification always decline on contention.
            if (!retryRead.getAsBoolean()) {
                return false;
            }
        }
        try {
            if (env.getEpoch() != epoch || job.expiredAt(System.currentTimeMillis())) {
                return false;
            }
            // A later writer cannot invalidate an already visible, bounded page.
            // Keep CHANGED and PENDING_WRITES in the report. Neither allows activation.
            CommitStatus live = env.getGlobalTransactionMgr().recheckChangelogCommits(table, check);
            return table.getChangelogSwitchIntent() == job && env.getEpoch() == epoch
                    && live != null && live != CommitStatus.STALE_JOB
                    && (!verifying || mayOrder(live, check, sealed));
        } catch (AnalysisException e) {
            LOG.debug("Cannot revalidate private event sources for job {}", job.getJobId(), e);
            return false;
        } finally {
            table.readUnlock();
        }
    }

    // Each pass starts from the durable catalog, never from a client-side list of receipts.
    // An ambiguous transport failure retains PREPARING so the same requests can be retried.
    static CatchUpPass resume(Env env, OlapTable table, ChangelogStagedSchema.PairSender sender)
            throws UserException, TException {
        return resumeAt(env, table, sender, System.currentTimeMillis());
    }

    static CatchUpPass resumeAt(Env env, OlapTable table, ChangelogStagedSchema.PairSender sender, long nowMs)
            throws UserException, TException {
        return resumeAt(env, table, sender, nowMs, null, null);
    }

    private static CatchUpPass resumeAt(Env env, OlapTable table, ChangelogStagedSchema.PairSender sender,
            long nowMs, CatchUpPass prior, Recovery recovery) throws UserException, TException {
        return resumeAt(env, table, sender, nowMs, prior, recovery, 0);
    }

    private static CatchUpPass resumeAt(Env env, OlapTable table, ChangelogStagedSchema.PairSender sender,
            long nowMs, CatchUpPass prior, Recovery recovery, int pages) throws UserException, TException {
        long epoch = env.getEpoch();
        ChangelogSwitchInfo job;
        if (!table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
            // A writer can finish between this missed read and the scheduler's lock check.
            // The visit already matched the intent under the table lock. Keep only an
            // existing private position, even if its last page is complete. Returning
            // the same object stops this visit. The next one must verify the full range
            // and all endpoints again. An old admission is never eligible.
            return prior != null && Recovery.canRetainPosition(env, epoch, prior.job, prior) ? prior : null;
        }
        try {
            job = table.getChangelogSwitchIntent();
        } finally {
            table.readUnlock();
        }
        if (job == null || job.isReleased()) {
            return null;
        }
        if (pages > 0 && (job != prior.job || epoch != prior.cut.epoch || job.expiredAt(nowMs)
                || !env.isReady() || !env.isMaster())) {
            return null;
        }
        if (job.getState() == State.CANCELLED) {
            ChangelogStagedSchema.cleanup(env, table, job, sender);
            return null;
        }
        AtomicBoolean missed = new AtomicBoolean();
        if (!Recovery.checkIntent(env, table, job, missed)) {
            if (missed.get()) {
                return Recovery.deferredPage(env, epoch, job, prior);
            }
            // Missing live metadata alone cannot authorize cancellation.
            if (env.isMaster() && env.isReady()
                    && env.getRecycleBin().getRecycledTable(job.getDbId(), job.getTableId()) == table) {
                cancel(env, table, job, epoch, sender, CancelReason.PREPARATION_FAILED);
            }
            return null;
        }
        // A legacy enable journaled before placement allocation cannot have sent PREPARE.
        // Never reconstruct replica ownership from the current table or contact a backend here.
        if (undispatchedEnable(job)) {
            cancel(env, table, job, epoch, sender, job.expiredAt(nowMs)
                    ? CancelReason.TIMEOUT : CancelReason.PREPARATION_FAILED);
            return null;
        }
        if (job.getPlacement() == null) {
            throw new DdlException("No placement for changelog job " + job.getJobId());
        }
        // Only the uncommitted switch expires. A cancelled placement must keep retrying
        // cleanup after the deadline, even when no catch-up attempt ever succeeded.
        if (job.expiredAt(nowMs)) {
            cancel(env, table, job, epoch, sender, CancelReason.TIMEOUT);
            return null;
        }
        // Retry the journal transition for this exact intent before further PREPARE or CATCH_UP calls.
        // A replayed intent or a new leader must decide from the durable state alone.
        if (recovery != null && recovery.rejected.get(job.getTableId()) == job) {
            if (recovery.discoveredEpoch == epoch && env.getEpoch() == epoch) {
                cancel(env, table, job, epoch, sender, CancelReason.PREPARATION_FAILED);
            }
            return null;
        }
        ChangelogStagedSchema.PreparePass prepared;
        try {
            CommitCheck check = null;
            ChangelogStagedSchema staged = null;
            if (job.getState() == State.PREPARED) {
                if (job.isAwaitingCut()) {
                    StagedCut cut = freezeCut(env, table, job, epoch, sender, recovery);
                    if (cut == null) {
                        return null;
                    }
                    job = cut.frozen();
                    staged = cut.schema();
                }
                // A legacy PREPARED record may have derived private events before restart.
                // Never infer their boundary from today's visible or committed versions.
                if (!job.hasValidFrozenCut()) {
                    return null;
                }
                // The journal replaces the intent object. Inspect only its durable successor.
                check = env.getGlobalTransactionMgr().inspectChangelogCommits(job);
            }
            if (staged == null) {
                staged = ChangelogStagedSchema.resumeDescriptor(table, job);
            }
            if (env.getEpoch() != epoch) {
                return null;
            }
            if (staged == null) {
                return Recovery.deferredPage(env, epoch, job, prior);
            }
            Map<Long, CatchUpTarget> targets = null;
            CatchUpPass previous = prior != null && prior.job == job && prior.cut != null
                    && prior.cut.epoch == epoch ? prior : null;
            if (!table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
                return Recovery.deferredPage(env, epoch, job, previous);
            }
            try {
                // Index generation ran outside the lock. Revalidate the same intent
                // and sample fresh versions before any replica request.
                if (table.getChangelogSwitchIntent() != job) {
                    return null;
                }
                if (table.hasChangelogLockWaiters()) {
                    if (job.getState() != State.PREPARED) {
                        return null;
                    }
                } else {
                    staged.verifyTableSource(table, job);
                    if (job.getState() == State.PREPARED) {
                        targets = catchUpTargets(table, job);
                    }
                }
            } finally {
                table.readUnlock();
            }
            if (job.getState() == State.PREPARED) {
                // Revalidate endpoint pins only after releasing the table.
                if (targets == null) {
                    return Recovery.deferredPage(env, epoch, job, previous);
                }
                int refreshPages = 0;
                if (pages > 0 && previous.cursor.isComplete()) {
                    if (!Verification.canVerifyPrefix(check)) {
                        return previous;
                    }
                    refreshPages = Recovery.refreshPageLimit(previous, pages, targets);
                    if (refreshPages < 0) {
                        return previous;
                    }
                }
                return catchUp(env, table, job, staged, targets, previous, epoch, check, sender, refreshPages);
            }
            prepared = staged.prepareAll(env, table, job, sender);
        } catch (VerificationLimitExceeded e) {
            cancel(env, table, job, epoch, sender, CancelReason.VERIFICATION_LIMIT);
            return null;
        } catch (AnalysisException e) {
            // A placement failure can disappear on the next report while a writer blocks
            // CANCELLED. The PREPARED intent may already own every staged replica.
            if (job.isPreparing()) {
                rememberRejection(env, job, epoch, recovery);
            }
            cancel(env, table, job, epoch, sender, CancelReason.PREPARATION_FAILED);
            throw e;
        }
        // DEFERRED and transport exceptions still retry the original preparation.
        if (prepared.result() == ChangelogStagedSchema.PrepareResult.REJECTED) {
            rememberRejection(env, job, epoch, recovery);
        }
        // Returning the last client or rechecking placement may outlive the RPC's term.
        // A new leader must obtain its own result, even for the same installed intent.
        if (prepared.result() == ChangelogStagedSchema.PrepareResult.DEFERRED
                || !ChangelogStagedSchema.isCurrent(env, table, job) || env.getEpoch() != epoch) {
            return null;
        }
        if (prepared.result() == ChangelogStagedSchema.PrepareResult.READY) {
            // Serialization can outlive a backend process. Defer stale receipts using
            // the same reservation and writer priority as cancellation cleanup.
            env.recordChangelogReplicaResult(prepared.receipts());
        } else {
            cancel(env, table, job, epoch, sender, CancelReason.PREPARATION_FAILED);
        }
        return null;
    }

    private static void rememberRejection(Env env, ChangelogSwitchInfo job, long epoch, Recovery recovery) {
        if (recovery != null && recovery.discoveredEpoch == epoch && env.getEpoch() == epoch) {
            recovery.rejected.put(job.getTableId(), job);
        }
    }

    private static void cancel(Env env, OlapTable table, ChangelogSwitchInfo job, long epoch,
            ChangelogStagedSchema.PairSender sender, CancelReason reason) throws UserException {
        if (!job.isPreparing() || !ChangelogStagedSchema.canCleanup(env, table, job) || env.getEpoch() != epoch) {
            return;
        }
        ChangelogSwitchInfo cancelled = job.cancelled(reason);
        env.recordChangelogSwitchIntent(cancelled);
        if (cancelled.getPlacement() != null) {
            ChangelogStagedSchema.cleanup(env, table, cancelled, sender);
        }
    }
}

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

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.persist.ChangelogSwitchInfo;
import org.apache.doris.persist.ChangelogSwitchInfo.ReplicaPair;
import org.apache.doris.thrift.TStagedChangelogWrite;

import com.google.gson.annotations.SerializedName;
import lombok.EqualsAndHashCode;

import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;

/**
 * Capture under the sink schema lock. Keep only the identity and immutable UID mapping,
 * never a table or replica placement. This does not certify event availability on the BE.
 */
@EqualsAndHashCode
public final class ChangelogWritePlan {
    /** Diagnostic only. Even a matching frozen plan cannot attest to recoverable writes on the BE. */
    public enum Status {
        FINISHED, UNRELATED, UNKNOWN, MAY_JOIN, COLLECTING, LEGACY_OR_STALE, BE_UNVERIFIED
    }

    /** No result authorizes publication. An unchanged FE sample still lacks proof from the BE. */
    public enum CommitStatus {
        STALE_JOB, CHANGED, PENDING_WRITES, BE_UNVERIFIED
    }

    /**
     * Database-local, in-memory observation. Sample completions before scanning and starts at
     * recheck. An operation spanning either read, or entirely between them, leaves those counts
     * unequal, even with several concurrent writers. No writer waits for a scan or a network call.
     * Disable always observes the whole database. Enable additionally separates known single-table
     * activity from anything that could acquire another table at commit. Collisions only defer a cut.
     */
    static final class Activity {
        private final AtomicLong started = new AtomicLong();
        private final AtomicLong completed = new AtomicLong();

        // Bounded per database, including after arbitrary table churn. Lane zero is shared
        // by ambiguous writers and always participates in every activation observation.
        private static final int LANES = 64;
        private final AtomicLongArray entered = new AtomicLongArray(LANES + 1);
        private final AtomicLongArray exited = new AtomicLongArray(LANES + 1);

        private static int lane(long tableId) {
            return tableId <= 0 ? 0 : 1 + (Long.hashCode(tableId) & (LANES - 1));
        }

        void enter() {
            enter(0);
        }

        void leave() {
            leave(0);
        }

        void enter(long tableId) {
            started.incrementAndGet();
            entered.incrementAndGet(lane(tableId));
        }

        void leave(long tableId) {
            exited.incrementAndGet(lane(tableId));
            completed.incrementAndGet();
        }

        // Both components are monotone. They bracket the same inspection, so even
        // a write completed entirely inside the scan makes the later sum larger.
        long completedFor(long tableId) {
            return exited.get(0) + exited.get(lane(tableId));
        }

        long startedFor(long tableId) {
            return entered.get(0) + entered.get(lane(tableId));
        }

        long completed() {
            return completed.get();
        }
    }

    /** Transaction lists alone miss group sends and fully overlapping writes. */
    public static final class ActivityCheck {
        private final long dbId;
        private final Activity activity;
        private final long before;

        public ActivityCheck(GlobalTransactionMgrIface manager, long dbId) {
            this.dbId = dbId;
            activity = activityFor(manager, dbId);
            before = activity == null ? -1 : activity.completed();
        }

        public boolean unchanged(GlobalTransactionMgrIface manager) {
            return activity != null && activity == activityFor(manager, dbId) && noNewStarts();
        }

        // A final local counter read after checking other observers. This supplements
        // the manager identity check above and never calls back into the catalog.
        public boolean noNewStarts() {
            return activity != null && before == activity.started.get();
        }
    }

    private static Activity localActivity(long dbId) {
        return activityFor(Env.getCurrentGlobalTransactionMgr(), dbId);
    }

    private static Activity activityFor(GlobalTransactionMgrIface manager, long dbId) {
        return manager instanceof GlobalTransactionMgr
                ? ((GlobalTransactionMgr) manager).getChangelogActivity(dbId) : null;
    }

    // GroupCommitBlockSink sends input to a BE queue. Its apparent txn id does not identify
    // the eventual batch, and both HTTP Stream Load and INSERT skip ordinary registration.
    public static void observeGroupPlan(long dbId) {
        observeGroupPlan(dbId, 0);
    }

    public static void observeGroupPlan(long dbId, long tableId) {
        Activity activity = localActivity(dbId);
        if (activity != null) {
            activity.enter(tableId);
            activity.leave(tableId);
        }
    }

    /** A prepared statement can send its cached fragment without constructing another sink. */
    public static final class GroupDispatch implements AutoCloseable {
        private Activity activity;
        private final long tableId;

        public GroupDispatch(long dbId) {
            this(dbId, 0);
        }

        public GroupDispatch(long dbId, long tableId) {
            this.tableId = tableId;
            activity = localActivity(dbId);
            if (activity != null) {
                activity.enter(tableId);
            }
        }

        @Override
        public void close() {
            if (activity != null) {
                activity.leave(tableId);
                activity = null;
            }
        }
    }

    /** Targets for background inspection only. Even a full set is not evidence of stored events. */
    public static final class Probe {
        private final ChangelogWritePlan plan;
        private final Map<Long, ReplicaPair> targets;

        Probe(ChangelogWritePlan plan, Map<Long, ReplicaPair> targets) {
            this.plan = plan;
            this.targets = Map.copyOf(targets);
        }

        public TStagedChangelogWrite toThrift() {
            return plan.toThrift();
        }

        public Map<Long, ReplicaPair> getTargets() {
            return targets;
        }
    }

    /** A retained VISIBLE transaction can locate a source after the pending map is gone. */
    public static final class Published {
        private final Probe probe;
        private final Map<Long, Long> versions;
        private final long commitTso;
        private final long stagedCommitTso;

        Published(Probe probe, Map<Long, Long> versions, long commitTso, long stagedCommitTso) {
            this.stagedCommitTso = stagedCommitTso;
            this.probe = probe;
            this.versions = Map.copyOf(versions);
            this.commitTso = commitTso;
        }

        public Probe getProbe() {
            return probe;
        }

        public long getVersion(long partitionId) {
            return versions.getOrDefault(partitionId, 0L);
        }

        public boolean isBaseOnly() {
            return commitTso == -1;
        }

        public Map<Long, Long> getVersions() {
            return versions;
        }

        public long getEventTso() {
            return isBaseOnly() ? stagedCommitTso : commitTso;
        }

        public long getCommitTso() {
            return commitTso;
        }
    }

    /** Short-lived evidence for one pass over a single job. Never persist or reuse after failover. */
    public static final class CommitCheck {
        private final ChangelogSwitchInfo job;
        private final Activity activity;
        private final long before;
        private final Map<Long, Status> pendingWrites;
        private final Map<Long, Probe> probes;
        private final Set<Long> precommitted;
        private final Map<Long, Published> published;
        private final boolean cutCompatible;

        CommitCheck(ChangelogSwitchInfo job, Activity activity, long before, Map<Long, Status> pendingWrites,
                Map<Long, Probe> probes, Set<Long> precommitted, Map<Long, Published> published,
                boolean cutCompatible) {
            this.cutCompatible = cutCompatible;
            this.job = job;
            this.activity = activity;
            this.before = before;
            this.pendingWrites = Map.copyOf(pendingWrites);
            this.probes = Map.copyOf(probes);
            this.precommitted = Set.copyOf(precommitted);
            this.published = Map.copyOf(published);
        }

        public Map<Long, Published> getPublished() {
            return published;
        }

        public Map<Long, Probe> getProbes() {
            return probes;
        }

        /** A cut may be sampled while compatible writes are still pending. This cannot authorize activation. */
        public boolean canFreeze(ChangelogSwitchInfo expected, GlobalTransactionMgrIface manager) {
            return job == expected && job.isAwaitingCut() && cutCompatible
                    && activity == activityFor(manager, job.getDbId())
                    && activity.startedFor(job.getTableId()) == before;
        }

        /** Permission to inspect sealed streams only. Keep them pending until final commit or abort. */
        public boolean canInspectSealed(ChangelogSwitchInfo expected, GlobalTransactionMgrIface manager) {
            return job == expected && job.getFrozenCut() != null && cutCompatible && !precommitted.isEmpty()
                    && activity == activityFor(manager, job.getDbId())
                    && activity.startedFor(job.getTableId()) == before;
        }

        /** Immutable subset of this sample that has finished sending but has no final version yet. */
        public Set<Long> getPrecommitted() {
            return precommitted;
        }

        public boolean isPrecommitted(long txnId) {
            return precommitted.contains(txnId);
        }

        public Map<Long, Status> getPendingWrites() {
            return pendingWrites;
        }

        long getDbId() {
            return job.getDbId();
        }

        // Last local generation read after checking the inverted index. No catalog
        // lookup, transaction monitor, network access or new locks in this section.
        public boolean stillClearFor(ChangelogSwitchInfo expected) {
            return job == expected && pendingWrites.isEmpty()
                    && activity.startedFor(job.getTableId()) == before;
        }

        CommitStatus recheck(OlapTable table, Activity current) {
            // A pending journal makes the intent invisible. A replayed copy or replacement
            // manager must start a fresh inspection even if IDs and counters happen to match.
            if (activity != current || table == null || table.isDropped || table.getId() != job.getTableId()
                    || table.getChangelogSwitchIntent() != job || job.getState() != ChangelogSwitchInfo.State.PREPARED
                    || table.hasChangelog() || !job.matchesSource(table.getChangelogPeriodId(),
                            table.getBaseSchemaVersion(), table.getChangelogConfig())) {
                return CommitStatus.STALE_JOB;
            }
            if (activity.startedFor(job.getTableId()) != before) {
                return CommitStatus.CHANGED;
            }
            return pendingWrites.isEmpty() ? CommitStatus.BE_UNVERIFIED : CommitStatus.PENDING_WRITES;
        }
    }

    @SerializedName("txn")
    private final long writeTxnId;
    @SerializedName("db")
    private final long dbId;
    @SerializedName("table")
    private final long tableId;
    @SerializedName("job")
    private final long jobId;
    @SerializedName("sourcePeriod")
    private final long sourcePeriodId;
    @SerializedName("targetPeriod")
    private final long targetPeriodId;
    @SerializedName("index")
    private final long indexId;
    @SerializedName("sourceIndex")
    private final long sourceIndexId;
    @SerializedName("version")
    private final int schemaVersion;
    @SerializedName("mapping")
    private final ChangelogWriteMapping mapping;

    private ChangelogWritePlan(long writeTxnId, ChangelogSwitchInfo job) {
        this.writeTxnId = writeTxnId;
        dbId = job.getDbId();
        tableId = job.getTableId();
        jobId = job.getJobId();
        sourcePeriodId = job.getSourcePeriodId();
        targetPeriodId = job.getTargetPeriodId();
        indexId = job.getPlacement().getIndexId();
        sourceIndexId = job.getPlacement().getSourceIndexId();
        schemaVersion = job.getSchemaVersion();
        mapping = job.getPlacement().getMapping();
    }

    boolean legacyObservation() {
        return sourceIndexId == 0 && mapping == null;
    }

    boolean boundTo(long table, Map<Long, Integer> versions) {
        return tableId == table && sourceIndexId > 0 && sourceIndexId != indexId && mapping != null
                && Integer.valueOf(schemaVersion).equals(versions.get(sourceIndexId));
    }

    static boolean isPreparingEnable(ChangelogSwitchInfo job) {
        return job != null && job.isPreparing()
                && job.getTargetPeriodId() > 0 && job.getPlacement() != null;
    }

    // CommitCheck and recovery must continue to see a pending journal as unavailable.
    static ChangelogSwitchInfo writeIntent(OlapTable table) {
        return table.hasPendingChangelogIntent()
                ? table.getChangelogWriteIntentDuringFreeze() : table.getChangelogSwitchIntent();
    }

    static ChangelogWritePlan capture(long dbId, long writeTxnId, OlapTable table) {
        ChangelogSwitchInfo job = writeIntent(table);
        if (!isPreparingEnable(job) || writeTxnId <= 0 || dbId != job.getDbId()
                || table.getId() != job.getTableId() || table.hasChangelog()
                || !job.matchesSource(table.getChangelogPeriodId(), table.getBaseSchemaVersion(),
                        table.getChangelogConfig())) {
            return null;
        }
        if (job.getPlacement().getMapping() != null
                && job.getPlacement().getSourceIndexId() != table.getBaseIndexId()) {
            return null;
        }
        return new ChangelogWritePlan(writeTxnId, job);
    }

    TStagedChangelogWrite toThrift() {
        return new TStagedChangelogWrite().setDbId(dbId).setTableId(tableId).setSchemaVersion(schemaVersion)
                .setWriteTxnId(writeTxnId).setJobId(jobId).setSourcePeriodId(sourcePeriodId)
                .setTargetPeriodId(targetPeriodId).setSourceIndexId(sourceIndexId).setCompanionIndexId(indexId)
                .setMapping(mapping.toThrift());
    }

    boolean matches(long txnId, ChangelogSwitchInfo job) {
        return isPreparingEnable(job) && writeTxnId == txnId && dbId == job.getDbId()
                && tableId == job.getTableId() && jobId == job.getJobId()
                && sourcePeriodId == job.getSourcePeriodId() && targetPeriodId == job.getTargetPeriodId()
                && indexId == job.getPlacement().getIndexId() && schemaVersion == job.getSchemaVersion()
                && sourceIndexId == job.getPlacement().getSourceIndexId()
                && Objects.equals(job.getPlacement().getMapping(), mapping);
    }
}

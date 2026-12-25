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

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.DiskInfo;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MetaIdGenerator.IdGeneratorBuffer;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Table;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.GenericPool;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.Util;
import org.apache.doris.persist.ChangelogSwitchInfo;
import org.apache.doris.persist.ChangelogSwitchInfo.CancelReason;
import org.apache.doris.persist.ChangelogSwitchInfo.ReplicaPair;
import org.apache.doris.persist.ChangelogSwitchInfo.State;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.BackendService;
import org.apache.doris.thrift.TChangelogDeriveRequest;
import org.apache.doris.thrift.TChangelogDeriveResult;
import org.apache.doris.thrift.TChangelogInspectRequest;
import org.apache.doris.thrift.TChangelogInspectResult;
import org.apache.doris.thrift.TChangelogPairAction;
import org.apache.doris.thrift.TChangelogPairRequest;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.transaction.ChangelogWritePlan.CommitCheck;
import org.apache.doris.transaction.ChangelogWritePlan.CommitStatus;
import org.apache.doris.transaction.ChangelogWritePlan.Published;
import org.apache.doris.tso.TSOService;
import org.apache.doris.tso.TSOTimestamp;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TException;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.PrimitiveIterator;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.stream.LongStream;

/** Resumable, pre-publication portion of a changelog enable. No ownership of the writer path. */
final class ChangelogPreparation {
    private static final Logger LOG = LogManager.getLogger(ChangelogPreparation.class);

    private ChangelogPreparation() {
    }

    private static boolean undispatchedEnable(ChangelogSwitchInfo job) {
        return job.getState() == State.PREPARING && job.getTargetPeriodId() > 0 && job.getPlacement() == null;
    }

    // Use the existing alter worker pool. Discover journal/image work once on leadership,
    // then visit only tracked tables. The registry is a hint, never a source of RPC identities.
    static final class Recovery {
        private final Map<Long, ChangelogSwitchInfo> tracked = new ConcurrentHashMap<>();
        private final Map<Long, CatchUpPass> observations = new ConcurrentHashMap<>();
        private final AtomicBoolean busy = new AtomicBoolean();
        private volatile long discoveredEpoch = Long.MIN_VALUE;

        String lastPass(ChangelogSwitchInfo job) {
            CatchUpPass pass = observations.get(job.getTableId());
            if (pass == null || pass.job != job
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
                            + ", partitions missing source versions " + pass.cut.missing.size());
        }

        void track(ChangelogSwitchInfo job) {
            if (job != null && !job.isReleased() && (job.getPlacement() != null || undispatchedEnable(job))) {
                tracked.merge(job.getTableId(), job, (old, next) -> old.getJobId() > next.getJobId() ? old : next);
            }
        }

        void schedule(Env env, Executor executor, ChangelogStagedSchema.PairSender sender) {
            if (!env.isReady() || !env.isMaster()) {
                discoveredEpoch = Long.MIN_VALUE;
                observations.clear();
                return;
            }
            long epoch = env.getEpoch();
            if ((discoveredEpoch == epoch && tracked.isEmpty()) || !busy.compareAndSet(false, true)) {
                return;
            }
            try {
                executor.execute(() -> {
                    try {
                        if (discoveredEpoch != epoch) {
                            observations.clear();
                            discover(env, epoch);
                        }
                        tracked.forEach((id, hint) -> {
                            if (env.getEpoch() == epoch) {
                                visit(env, hint, sender);
                            }
                        });
                    } finally {
                        busy.set(false);
                    }
                });
            } catch (RuntimeException e) {
                busy.set(false);
                LOG.warn("Unable to schedule changelog recovery", e);
            }
        }

        private void discover(Env env, long epoch) {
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
                        discoverTable((OlapTable) entry);
                    }
                }
            }
            for (OlapTable table : env.getRecycleBin().getRecycledChangelogTables()) {
                discoverTable(table);
            }
            if (env.isMaster() && env.isReady() && env.getEpoch() == epoch) {
                discoveredEpoch = epoch;
            }
        }

        private void discoverTable(OlapTable table) {
            table.readLock();
            try {
                track(table.getChangelogSwitchIntent());
            } finally {
                table.readUnlock();
            }
        }

        private void visit(Env env, ChangelogSwitchInfo hint, ChangelogStagedSchema.PairSender sender) {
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
            OlapTable table = (OlapTable) entry;
            table.readLock();
            try {
                if (table.hasPendingChangelogIntent()) {
                    return;
                }
                ChangelogSwitchInfo current = table.getChangelogSwitchIntent();
                if (current != null && (current.getDbId() != hint.getDbId()
                        || current.getTableId() != table.getId())) {
                    return;
                }
                if (current == null || current.isReleased() || current.getJobId() != hint.getJobId()) {
                    observations.remove(hint.getTableId());
                    tracked.remove(hint.getTableId(), hint);
                    track(current);
                    return;
                }
            } finally {
                table.readUnlock();
            }
            try {
                CatchUpPass previous = observations.get(hint.getTableId());
                CatchUpPass pass = resumeAt(env, table, sender, System.currentTimeMillis(), previous);
                // A complete pass may already trail the writers. Take one fresh
                // observation now, without combining receipts or waiting for quiet.
                // Bound this work so one hot table cannot monopolize recovery.
                if (pass != null && pass.prefixAdvanced && pass.requested == pass.acknowledged
                        && ChangelogStagedSchema.isCurrent(env, table, pass.job)) {
                    pass = resumeAt(env, table, sender, System.currentTimeMillis(), pass);
                }
                if (pass != null && ChangelogStagedSchema.isCurrent(env, table, pass.job)) {
                    observations.put(hint.getTableId(), pass);
                } else {
                    observations.remove(hint.getTableId());
                }
            } catch (UserException | TException | RuntimeException e) {
                LOG.warn("Changelog job {} recovery deferred", hint.getJobId(), e);
            } finally {
                // Erasure may remove a CLEANED table before the next scheduler pass.
                table.readLock();
                try {
                    ChangelogSwitchInfo current = table.getChangelogSwitchIntent();
                    if (current != null && current.isReleased() && current.getJobId() == hint.getJobId()) {
                        tracked.remove(hint.getTableId(), hint);
                    }
                } finally {
                    table.readUnlock();
                }
            }
        }
    }

    static ChangelogStagedSchema.PairSender client(Env env, GenericPool<BackendService.Client> pool) {
        return new ChangelogStagedSchema.PairSender() {
            @Override
            public TStatus send(long backendId, TChangelogPairRequest request) throws TException {
                return ChangelogPreparation.send(env, pool, backendId, request);
            }

            @Override
            public BooleanSupplier cancel(long backendId, TChangelogPairRequest request) throws TException {
                if (request.getAction() != TChangelogPairAction.CANCEL || !request.isSetPathHash()) {
                    throw new TException("Missing frozen changelog cancellation destination");
                }
                return withClient(env, pool, backendId, request.getPathHash(), (client, current) -> {
                    TStatus status = client.switchChangelogPair(request);
                    return status != null && status.getStatusCode() == TStatusCode.OK ? current : () -> false;
                });
            }

            @Override
            public TChangelogInspectResult inspect(TChangelogInspectRequest request) throws TException {
                return withClient(env, pool, request.getBackendId(), null,
                        (client, current) -> client.inspectChangelogWrite(request));
            }

            @Override
            public TChangelogDeriveResult derive(TChangelogDeriveRequest request) throws TException {
                TChangelogInspectRequest source = request.getSource().getObserved();
                return withClient(env, pool, source.getBackendId(), source.getPathHash(),
                        (client, current) -> client.deriveChangelogEvents(request));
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

    static TStatus send(Env env, GenericPool<BackendService.Client> pool, long backendId,
            TChangelogPairRequest request) throws TException {
        if (request.getAction() != TChangelogPairAction.PREPARE
                && request.getAction() != TChangelogPairAction.CANCEL
                && request.getAction() != TChangelogPairAction.CATCH_UP) {
            throw new TException("Invalid action for changelog preparation");
        }
        Long cancelPath = request.getAction() == TChangelogPairAction.CANCEL ? request.getPathHash() : null;
        if (cancelPath != null && !request.isSetPathHash()) {
            throw new TException("Missing frozen changelog cancellation path");
        }
        return withClient(env, pool, backendId, cancelPath, (client, current) -> client.switchChangelogPair(request));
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
        if (pathHash != null && (backend.getId() != backendId || process <= 0
                || pathHash == -1 || disk == null)) {
            throw new TException("Unverified changelog destination " + backendId);
        }
        return () -> env.isMaster() && env.isReady() && env.getEpoch() == epoch
                && env.getClusterInfo().getBackend(backendId) == backend && backend.supportsOnlineChangelog()
                && address.getHostname().equals(backend.getHost()) && address.getPort() == backend.getBePort()
                && backend.getProcessEpoch() == process
                && (pathHash == null || onlineDisk(backend, pathHash) == disk);
    }

    private static <T> T withClient(Env env, GenericPool<BackendService.Client> pool, long backendId,
            Long pathHash, Call<T> call) throws TException {
        TNetworkAddress address = new TNetworkAddress();
        BooleanSupplier current = endpoint(env, backendId, pathHash, address);
        BackendService.Client client;
        try {
            client = pool.borrowObject(address);
        } catch (Exception e) {
            throw new TException("Cannot connect to changelog backend " + backendId, e);
        }
        boolean completed = false;
        try {
            if (!current.getAsBoolean()) {
                throw new TException("Changelog endpoint changed while borrowing client");
            }
            T status = call.invoke(client, current);
            if (!current.getAsBoolean()) {
                throw new TException("Changelog endpoint changed during RPC");
            }
            completed = true;
            return status;
        } finally {
            if (completed) {
                pool.returnObject(address, client);
            } else {
                pool.invalidateObject(address, client);
            }
        }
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
        long size;
        table.readLock();
        try {
            ChangelogSwitchInfo existing = existing(table, plan);
            if (existing != null) {
                return existing;
            }
            plan.validateTable(db, table);
            size = reservationSize(table);
        } finally {
            table.readUnlock();
        }
        IdGeneratorBuffer ids = env.getIdGeneratorBuffer(size);
        long jobId = ids.getNextId();
        long indexId = ids.getNextId();
        int hash = Util.generateSchemaHash();
        ChangelogStagedSchema staged;
        ChangelogSwitchInfo draft;
        table.readLock();
        try {
            ChangelogSwitchInfo existing = existing(table, plan);
            if (existing != null) {
                return existing;
            }
            plan.validateTable(db, table);
            if (size != reservationSize(table)) {
                throw new DdlException("Changelog replica layout changed during id reservation");
            }
            staged = ChangelogStagedSchema.prepare(table, plan, indexId, hash);
            draft = new ChangelogSwitchInfo(db.getId(), table.getId(), jobId,
                    table.getChangelogPeriodId(), table.getBaseSchemaVersion(), staged.getPartitionVersions(),
                    table.getChangelogConfig(), plan.getTarget());
        } finally {
            table.readUnlock();
        }
        // A concurrent layout change must never exhaust the buffer or borrow another job's IDs.
        PrimitiveIterator.OfLong reserved = LongStream.rangeClosed(indexId + 1, ids.getBatchEndId()).iterator();
        ChangelogSwitchInfo intent = staged.freezePlacement(table, draft,
                () -> reserved.hasNext() ? reserved.nextLong() : -1L);
        if (reserved.hasNext()) {
            throw new DdlException("Changelog replica layout shrank during preparation");
        }
        env.recordChangelogSwitchIntent(intent);
        env.getSchemaChangeHandler().trackChangelogPreparation(intent);
        return intent;
    }

    private static long reservationSize(OlapTable table) throws DdlException {
        long size = 2;
        for (Partition partition : table.getPartitions()) {
            long buckets = partition.getDistributionInfo().getBucketNum();
            long replicas = table.getPartitionInfo().getReplicaAllocation(partition.getId()).getTotalReplicaNum();
            if (buckets <= 0 || replicas <= 0) {
                throw new DdlException("Invalid changelog layout for partition " + partition.getId());
            }
            size = Math.addExact(size, Math.multiplyExact(buckets, 1L + replicas));
        }
        return size;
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

    // Caller holds the table read lock. Recompute after failover rather than persisting observations.
    static Map<Long, CatchUpTarget> catchUpTargets(OlapTable table, ChangelogSwitchInfo job)
            throws AnalysisException {
        if (table.getChangelogSwitchIntent() != job || job.getState() != State.PREPARED
                || table.getId() != job.getTableId() || job.getPlacement() == null
                || !job.matchesSource(table.getChangelogPeriodId(), table.getBaseSchemaVersion(),
                        table.getChangelogConfig())
                || table.getPartitions().size() != job.getPartitionVersions().size()) {
            throw new AnalysisException("Stale changelog catch-up target");
        }
        Map<Long, CatchUpTarget> targets = new HashMap<>();
        for (Map.Entry<Long, Long> entry : job.getPartitionVersions().entrySet()) {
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
            targets.put(entry.getKey(), new CatchUpTarget(start, visible, committed));
        }
        return targets;
    }

    static String describeTargets(OlapTable table, ChangelogSwitchInfo job) {
        try {
            Map<Long, CatchUpTarget> targets = catchUpTargets(table, job);
            long advanced = targets.values().stream().filter(t -> t.committed > t.start).count();
            long publishing = targets.values().stream().filter(t -> t.committed > t.visible).count();
            return advanced + "/" + targets.size() + " partitions advanced, " + publishing + " awaiting visibility";
        } catch (AnalysisException e) {
            return e.getMessage();
        }
    }

    // Capture committed versions, including commits awaiting visibility, under the
    // same table read lock as the clock observation. Neither the earlier inspection
    // nor a later RPC acknowledgement determines which side a commit belongs to.
    static final class CommitCut {
        enum Side { BEFORE, AFTER, UNKNOWN }

        final long epoch;
        final long lowerBound;
        final Map<Long, Long> committed;
        final Map<Long, Long> prefixDebt;
        final Map<Long, Long> advancedThrough;

        final boolean completeOrder;
        final Map<Long, Published> ordered;
        final Map<Long, Long> missing;

        CommitCut(long epoch, long lowerBound, Map<Long, CatchUpTarget> sample, Map<Long, Long> confirmed,
                Map<Long, CatchUpTarget> latest, CommitCheck check) {
            this.epoch = epoch;
            this.lowerBound = lowerBound;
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
            for (Map.Entry<Long, Published> entry : check.getPublished().entrySet()) {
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
                    Published source = check.getPublished().get(txnId);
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
        final int unverifiedTransactions;
        final int observedSources;
        final int publishedSources;
        final int derivedTransactions;
        final CommitCut cut;

        CatchUpPass(ChangelogSwitchInfo job, int requested, int acknowledged, Map<Long, Long> confirmedVersions,
                CommitStatus commitStatus, boolean prefixAdvanced, int unverifiedTransactions,
                int observedSources, int publishedSources, int derivedTransactions, CommitCut cut) {
            this.job = job;
            this.requested = requested;
            this.acknowledged = acknowledged;
            this.confirmedVersions = Map.copyOf(confirmedVersions);
            this.commitStatus = commitStatus;
            this.prefixAdvanced = prefixAdvanced;
            this.unverifiedTransactions = unverifiedTransactions;
            this.observedSources = observedSources;
            this.publishedSources = publishedSources;
            this.derivedTransactions = derivedTransactions;
            this.cut = cut;
        }
    }

    private static CatchUpPass catchUp(Env env, OlapTable table, ChangelogSwitchInfo job,
            ChangelogStagedSchema staged, Map<Long, CatchUpTarget> sample, CommitCut previous,
            long epoch, long lowerBound, CommitCheck check,
            ChangelogStagedSchema.PairSender sender)
            throws AnalysisException {
        if (!staged.checkRollingPlacement(table, job)) {
            return null;
        }
        // Never hold a writer or table lock during inspection. A positive observation
        // cannot remove a pending transaction or establish durable event coverage.
        int sources = ChangelogInspection.inspect(env, table, job, check, sender);
        int published = ChangelogInspection.inspectPublished(env, table, job, check, sample, sender);
        Map<Long, CatchUpTarget> targets = previous == null ? sample : previous.prefix(sample);
        int requested = 0;
        int acknowledged = 0;
        // Only a later pass can observe committed sources beyond the original cut.
        boolean candidate = previous != null && !check.getPublished().isEmpty();
        Map<Long, BooleanSupplier> endpoints = new HashMap<>();
        Map<Long, Long> confirmed = new HashMap<>();
        for (Map.Entry<Long, CatchUpTarget> entry : targets.entrySet()) {
            if (entry.getValue().visible > entry.getValue().start) {
                confirmed.put(entry.getKey(), entry.getValue().visible);
            }
        }
        for (Map.Entry<Long, ReplicaPair> entry : job.getPlacement().getPairs().entrySet()) {
            ReplicaPair pair = entry.getValue();
            CatchUpTarget target = targets.get(pair.getPartitionId());
            if (candidate) {
                try {
                    endpoints.put(entry.getKey(), sender.pin(pair.getBackendId(), pair.getPathHash()));
                } catch (TException e) {
                    candidate = false;
                    LOG.debug("Cannot verify changelog endpoint for replica {}", entry.getKey(), e);
                }
            }
            if (target.visible == target.start) {
                continue;
            }
            if (env.getEpoch() != epoch || !ChangelogStagedSchema.isCurrent(env, table, job)) {
                return null;
            }
            // Use the visible prefix sampled before the first RPC. New commits belong to
            // the next pass. A lagging BE cannot make a different partition skip its turn.
            TChangelogPairRequest op = ChangelogStagedSchema.catchUpRequest(job, entry.getKey(), target.visible);
            requested++;
            try {
                TStatus result = sender.send(pair.getBackendId(), op);
                if (result != null && result.getStatusCode() == TStatusCode.OK) {
                    acknowledged++;
                    continue;
                }
            } catch (TException e) {
                LOG.debug("Changelog catch-up unconfirmed for job {} replica {}", job.getJobId(), entry.getKey(), e);
            }
            confirmed.remove(pair.getPartitionId());
        }
        if (!ChangelogStagedSchema.isCurrent(env, table, job)) {
            return null;
        }
        if ((requested > 0 || sources > 0) && !staged.checkRollingPlacement(table, job)) {
            return null;
        }
        CommitStatus status;
        Map<Long, CatchUpTarget> current = sample;
        boolean advanced = false;
        table.readLock();
        try {
            if (table.getChangelogSwitchIntent() != job) {
                return null;
            }
            status = env.getGlobalTransactionMgr().recheckChangelogCommits(table, check);
            if (status == null || status == CommitStatus.STALE_JOB) {
                return null;
            }
            if (requested > 0 || lowerBound > 0) {
                current = catchUpTargets(table, job);
                for (Map.Entry<Long, CatchUpTarget> entry : sample.entrySet()) {
                    CatchUpTarget now = current.get(entry.getKey());
                    advanced |= now.visible > entry.getValue().visible;
                    if (now.visible < entry.getValue().visible || now.committed < entry.getValue().committed) {
                        throw new AnalysisException("Base version regressed during changelog catch-up");
                    }
                }
            }
        } finally {
            table.readUnlock();
        }
        // Construct the immutable ranges outside the table lock. Even a fully
        // acknowledged prefix cannot establish event coverage for the new suffix.
        if (env.getEpoch() != epoch || !env.isMaster() || !env.isReady()) {
            return null;
        }
        CommitCut cut = lowerBound > 0
                ? new CommitCut(epoch, lowerBound, targets, confirmed, current, check) : null;
        int derived = 0;
        if (candidate && cut != null && cut.completeOrder && !cut.ordered.isEmpty() && cut.prefixDebt.isEmpty()
                && requested == acknowledged && status == CommitStatus.BE_UNVERIFIED
                && check.getPendingWrites().isEmpty() && staged.checkRollingPlacement(table, job)) {
            boolean complete = ChangelogInspection.derive(job, cut, sender, endpoints,
                    () -> currentSample(env, table, job, epoch, check));
            if (env.getEpoch() != epoch || !ChangelogStagedSchema.isCurrent(env, table, job)) {
                return null;
            }
            // Private materialization is diagnostic only. Never promote the commit check or publish a pair.
            if (complete && staged.checkRollingPlacement(table, job)
                    && endpoints.values().stream().allMatch(BooleanSupplier::getAsBoolean)
                    && currentSample(env, table, job, epoch, check)) {
                derived = cut.ordered.size();
            }
        }
        return new CatchUpPass(job, requested, acknowledged, confirmed, status, advanced,
                status == CommitStatus.PENDING_WRITES ? check.getProbes().size() : 0,
                status == CommitStatus.PENDING_WRITES ? sources : 0, published, derived, cut);
    }

    private static boolean currentSample(Env env, OlapTable table, ChangelogSwitchInfo job, long epoch,
            CommitCheck check) {
        if (env.getEpoch() != epoch || job.expiredAt(System.currentTimeMillis())
                || !ChangelogStagedSchema.isCurrent(env, table, job)) {
            return false;
        }
        table.readLock();
        try {
            return table.getChangelogSwitchIntent() == job && env.getEpoch() == epoch
                    && env.getGlobalTransactionMgr().recheckChangelogCommits(table, check)
                            == CommitStatus.BE_UNVERIFIED;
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
        return resumeAt(env, table, sender, nowMs, null);
    }

    private static CatchUpPass resumeAt(Env env, OlapTable table, ChangelogStagedSchema.PairSender sender,
            long nowMs, CatchUpPass prior) throws UserException, TException {
        long epoch = env.getEpoch();
        ChangelogSwitchInfo job;
        table.readLock();
        try {
            job = table.getChangelogSwitchIntent();
        } finally {
            table.readUnlock();
        }
        if (job == null || job.isReleased()) {
            return null;
        }
        if (job.getState() == State.CANCELLED) {
            ChangelogStagedSchema.cleanup(env, table, job, sender);
            return null;
        }
        if (!ChangelogStagedSchema.isCurrent(env, table, job)) {
            // Missing live metadata alone cannot authorize cancellation.
            if (env.isMaster() && env.isReady()
                    && env.getRecycleBin().getRecycledTable(job.getDbId(), job.getTableId()) == table) {
                cancel(env, table, job, sender, CancelReason.PREPARATION_FAILED);
            }
            return null;
        }
        // A legacy enable journaled before placement allocation cannot have sent PREPARE.
        // Never reconstruct replica ownership from the current table or contact a backend here.
        if (undispatchedEnable(job)) {
            cancel(env, table, job, sender, job.expiredAt(nowMs)
                    ? CancelReason.TIMEOUT : CancelReason.PREPARATION_FAILED);
            return null;
        }
        if (job.getPlacement() == null) {
            throw new DdlException("No placement for changelog job " + job.getJobId());
        }
        // Only the uncommitted switch expires. A cancelled placement must keep retrying
        // cleanup after the deadline, even when no catch-up attempt ever succeeded.
        if (job.expiredAt(nowMs)) {
            cancel(env, table, job, sender, CancelReason.TIMEOUT);
            return null;
        }
        // A transaction may join this table while an RPC is outstanding. Never make
        // writers wait for the observation or use a quiet scan as a publication point.
        CommitCheck check = job.getState() == State.PREPARED
                ? env.getGlobalTransactionMgr().inspectChangelogCommits(job) : null;
        ChangelogStagedSchema.PrepareResult prepared;
        try {
            ChangelogStagedSchema staged;
            Map<Long, CatchUpTarget> targets = null;
            CommitCut previous = prior != null && prior.job == job && prior.cut != null
                    && prior.cut.epoch == epoch ? prior.cut : null;
            long lowerBound = previous == null ? -1 : previous.lowerBound;
            table.readLock();
            try {
                if (table.getChangelogSwitchIntent() != job) {
                    return null;
                }
                // Verify replicas one partition at a time after releasing this descriptor lock.
                staged = ChangelogStagedSchema.restoreDescriptor(table, job);
                if (job.getState() == State.PREPARED) {
                    targets = catchUpTargets(table, job);
                    TSOService clock = env.getTSOService();
                    if (previous == null && clock != null) {
                        lowerBound = clock.tryChangelogLowerBound(env);
                    }
                }
            } finally {
                table.readUnlock();
            }
            if (targets != null) {
                return catchUp(env, table, job, staged, targets, previous, epoch, lowerBound, check, sender);
            }
            prepared = staged.prepareAll(env, table, job, sender);
        } catch (AnalysisException e) {
            cancel(env, table, job, sender, CancelReason.PREPARATION_FAILED);
            throw e;
        }
        if (prepared == ChangelogStagedSchema.PrepareResult.DEFERRED
                || !ChangelogStagedSchema.isCurrent(env, table, job)) {
            return null;
        }
        if (prepared == ChangelogStagedSchema.PrepareResult.READY) {
            env.recordChangelogSwitchIntent(job.prepared());
        } else {
            cancel(env, table, job, sender, CancelReason.PREPARATION_FAILED);
        }
        return null;
    }

    private static void cancel(Env env, OlapTable table, ChangelogSwitchInfo job,
            ChangelogStagedSchema.PairSender sender, CancelReason reason) throws UserException {
        if (!job.isPreparing() || !ChangelogStagedSchema.canCleanup(env, table, job)) {
            return;
        }
        ChangelogSwitchInfo cancelled = job.cancelled(reason);
        env.recordChangelogSwitchIntent(cancelled);
        if (cancelled.getPlacement() != null) {
            ChangelogStagedSchema.cleanup(env, table, cancelled, sender);
        }
    }
}

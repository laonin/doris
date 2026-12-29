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
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.ClientPool;
import org.apache.doris.common.GenericPool;
import org.apache.doris.journal.JournalEntity;
import org.apache.doris.persist.ChangelogSwitchInfo;
import org.apache.doris.persist.ChangelogSwitchInfo.ActivationDecision;
import org.apache.doris.persist.ChangelogSwitchInfo.ActivationRecord;
import org.apache.doris.persist.ChangelogSwitchInfo.ReplicaPair;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.BackendService;
import org.apache.doris.thrift.TChangelogDeriveRequest;
import org.apache.doris.thrift.TChangelogInspectResult;
import org.apache.doris.thrift.TChangelogPairAction;
import org.apache.doris.thrift.TChangelogPairRequest;
import org.apache.doris.thrift.TChangelogReplicaActivation;
import org.apache.doris.thrift.TChangelogReplicaLookup;
import org.apache.doris.thrift.TChangelogWriteColumnMappings;
import org.apache.doris.thrift.TCreateTabletReq;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.ChangelogSourceWindow;
import org.apache.doris.transaction.ChangelogWriteMapping;
import org.apache.doris.transaction.ChangelogWritePlan.Published;
import org.apache.doris.transaction.TransactionState;

import com.google.common.net.InetAddresses;
import org.apache.thrift.TException;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Local projection of an applied v2 journal record for TabletManager::ChangelogActivation. */
public final class ChangelogPublish {
    // Only an authoritative reader of committed, applied and still active records
    // may implement this. Decoding bytes or observing PREPARED is not that proof.
    @FunctionalInterface
    interface AppliedLookup {
        ActivationRecord find(long dbId, long tableId, long jobId) throws AnalysisException;
    }

    record Range(long frozen, long committed, OptionalLong lastEventTso) {
    }

    static final class Replica {
        final long partitionId;
        final long backendId;
        final int baseSchemaHash;
        final long continuousThrough;
        private final long jobId;
        private final long baseReplicaId;
        private final ReplicaPair pair;
        private final TCreateTabletReq template;

        private Replica(long jobId, long baseReplicaId, ReplicaPair pair, long continuousThrough,
                TCreateTabletReq template) {
            this.jobId = jobId;
            this.baseReplicaId = baseReplicaId;
            this.pair = pair;
            this.partitionId = pair.getPartitionId();
            this.backendId = pair.getBackendId();
            this.baseSchemaHash = template.getBaseSchemaHash();
            this.continuousThrough = continuousThrough;
            this.template = template;
        }

        // Reconstruct the original identity independently of any outgoing RPC.
        // A PREPARE action denotes the PREPARED tag in the trusted projection.
        TChangelogPairRequest prepared() {
            TCreateTabletReq create = template.deepCopy();
            create.setBaseTabletId(pair.getBaseTabletId());
            create.setTabletId(pair.getCompanionId());
            create.setReplicaId(pair.getReplicaId());
            return new TChangelogPairRequest().setAction(TChangelogPairAction.PREPARE)
                    .setJobId(jobId).setPeriodId(jobId).setBaseReplicaId(baseReplicaId)
                    .setPathHash(pair.getPathHash()).setCompanion(create);
        }
    }

    final int version = 2;
    final long dbId;
    final long tableId;
    final long jobId;
    final long sourcePeriodId;
    final long startTso;
    final long baseIndexId;
    final long companionIndexId;
    final Map<Long, Range> partitions;
    final Map<Long, Replica> baseReplicas;
    private final ChangelogWriteMapping mapping;

    static ChangelogPublish load(AppliedLookup lookup, long dbId, long tableId, long jobId)
            throws AnalysisException {
        if (lookup == null || dbId <= 0 || tableId <= 0 || jobId <= 0) {
            throw new AnalysisException("Missing changelog activation lookup or identity");
        }
        ActivationRecord record = lookup.find(dbId, tableId, jobId);
        if (record == null || record.getDecision() == null || record.getPrepared() == null) {
            throw new AnalysisException("Missing applied changelog activation");
        }
        return checked(record.getDecision(), dbId, tableId, jobId);
    }

    // Detached projections (including load()) have no dispatch authority.
    static ChangelogPublish fromCatalog(Env env, long dbId, long tableId, long jobId) throws AnalysisException {
        return retryFromCatalog(env, dbId, tableId, jobId).projection;
    }

    static Retry retryFromCatalog(Env env, long dbId, long tableId, long jobId) throws AnalysisException {
        long epoch = env.getEpoch();
        Database db = env.getInternalCatalog().getDbNullable(dbId);
        if (!env.isReady() || !env.isMaster() || db == null || db.isDropped()
                || !(db.getTableNullable(tableId) instanceof OlapTable table) || table.getId() != tableId) {
            throw new AnalysisException("Missing active changelog table");
        }
        ActivationDecision installed = table.captureChangelogActivation(jobId);
        if (installed == null || installed.getPrepared() == null) {
            throw new AnalysisException("Missing installed changelog activation");
        }
        Retry retry = new Retry(env, epoch, db, table, installed, checked(installed, dbId, tableId, jobId));
        if (!retry.current()) {
            throw new AnalysisException("Changelog activation changed during lookup");
        }
        return retry;
    }

    record Endpoint(long backendId, String host, int port, long processEpoch, long pathHash, String root) {
    }

    // The wire address can stay identical across an outage or a replacement. Only the
    // original, continuously available local path can carry a publication receipt forward.
    private record Location(Endpoint endpoint, Backend backend, DiskInfo disk, long generation) {
        boolean matches(Location other) {
            return other != null && disk == other.disk && backend == other.backend
                    && generation == other.generation && endpoint.equals(other.endpoint);
        }
    }

    record Authorization(Endpoint endpoint, long epoch, ActivationRecord record) {
    }

    // Read-only half of the independent BE check. The caller must bind the
    // requester to its authenticated peer. No decision comes from the request.
    static Authorization lookupInstalled(Env env, Endpoint requester, long epoch,
            long dbId, long tableId, long jobId) throws AnalysisException {
        if (requester == null || env.getEpoch() != epoch) {
            throw new AnalysisException("Missing changelog requester or stale leader term");
        }
        Retry snapshot = retryFromCatalog(env, dbId, tableId, jobId);
        Replica replica = snapshot.projection.baseReplicas.values().stream()
                .filter(r -> r.backendId == requester.backendId() && r.pair.getPathHash() == requester.pathHash())
                .findFirst().orElse(null);
        Location pin = replica == null ? null : snapshot.location(replica);
        if (snapshot.epoch != epoch || pin == null || !requester.equals(pin.endpoint())) {
            throw new AnalysisException("Unrelated changelog activation requester");
        }

        // Detach the installed value with the existing journal codec, outside
        // the table lock. No journal append, replay side effects or RPC.
        JournalEntity entity = new JournalEntity();
        try {
            byte[] bytes = snapshot.installed.serializeForReplay().getBinaryData();
            entity.readFields(new DataInputStream(new ByteArrayInputStream(bytes)));
        } catch (IOException e) {
            throw new AnalysisException("Cannot decode installed changelog activation", e);
        }
        if (!(entity.getData() instanceof ActivationRecord record)
                || !snapshot.installed.sameActivation(record.getDecision())
                || !pin.matches(snapshot.location(replica)) || !snapshot.current()) {
            throw new AnalysisException("Changelog activation changed during verification");
        }
        return new Authorization(pin.endpoint(), snapshot.epoch, record);
    }

    // Project only the requested replica from the installed catalog. Never use the
    // caller's PUBLISH request as evidence, or return templates for sibling replicas.
    static TChangelogReplicaActivation lookupReplica(Env env, Endpoint requester, long epoch,
            long dbId, long tableId, long jobId, long baseReplicaId) throws AnalysisException {
        if (requester == null || epoch != env.getEpoch() || baseReplicaId <= 0) {
            throw new AnalysisException("Invalid changelog replica lookup");
        }
        Retry snapshot = retryFromCatalog(env, dbId, tableId, jobId);
        ChangelogPublish applied = snapshot.projection;
        Replica replica = applied.baseReplicas.get(baseReplicaId);
        Location pin = replica == null ? null : snapshot.location(replica);
        if (snapshot.epoch != epoch || pin == null || !requester.equals(pin.endpoint())) {
            throw new AnalysisException("Changelog replica does not belong to this requester");
        }
        TChangelogReplicaActivation result = projectReplica(applied, replica, requester, epoch, baseReplicaId);
        if (!pin.matches(snapshot.location(replica)) || !snapshot.current()) {
            throw new AnalysisException("Changelog activation changed during replica lookup");
        }
        return result;
    }

    private static TChangelogReplicaActivation projectReplica(ChangelogPublish applied, Replica replica,
            Endpoint requester, long epoch, long baseReplicaId) {
        Range range = applied.partitions.get(replica.partitionId);
        TChangelogReplicaActivation result = new TChangelogReplicaActivation()
                .setActivationVersion(applied.version).setLeaderEpoch(epoch).setBackendId(replica.backendId)
                .setProcessEpoch(requester.processEpoch()).setPathHash(replica.pair.getPathHash())
                .setDbId(applied.dbId).setTableId(applied.tableId).setJobId(applied.jobId)
                .setSourcePeriodId(applied.sourcePeriodId).setStartTso(applied.startTso)
                .setBaseIndexId(applied.baseIndexId).setCompanionIndexId(applied.companionIndexId)
                .setBaseReplicaId(baseReplicaId).setBaseTabletId(replica.pair.getBaseTabletId())
                .setPartitionId(replica.partitionId).setCompanionTabletId(replica.pair.getCompanionId())
                .setCompanionReplicaId(replica.pair.getReplicaId()).setBaseSchemaHash(replica.baseSchemaHash)
                .setCompanionSchemaHash(replica.template.getTabletSchema().getSchemaHash())
                .setStartVersion(replica.template.getVersion())
                .setMapping(applied.mapping()).setFrozen(range.frozen()).setCommitted(range.committed())
                .setContinuousThrough(replica.continuousThrough);
        range.lastEventTso().ifPresent(result::setLastEventTso);
        return result;
    }

    @FunctionalInterface
    interface RpcPublisher {
        TStatus publish(Endpoint target, TChangelogPairRequest request) throws TException;
    }

    private record Dispatch(Retry owner, Location pin, long replicaId, AtomicBoolean answered) {
    }

    // The callback is valid only for the lifetime of one outbound RPC. Never restore a
    // dispatch after failover or reuse its id for a retry after an ambiguous response.
    private static final ConcurrentMap<UUID, Dispatch> DISPATCHES = new ConcurrentHashMap<>();

    static boolean samePeer(String host, String client) {
        if (client == null || !InetAddresses.isInetAddress(client)) {
            return false;
        }
        InetAddress actual = InetAddresses.forString(client);
        try {
            for (InetAddress address : InetAddress.getAllByName(host)) {
                if (address.equals(actual)) {
                    return true;
                }
            }
        } catch (UnknownHostException unavailable) {
            return false;
        }
        return false;
    }

    public static TChangelogReplicaActivation lookupDispatched(TNetworkAddress peer,
            TChangelogReplicaLookup request) {
        TChangelogReplicaActivation unavailable = new TChangelogReplicaActivation();
        if (peer == null || request == null || !request.isSetDispatchId() || !request.isSetLeaderEpoch()
                || !request.isSetBackendId() || !request.isSetProcessEpoch()
                || !request.isSetBaseReplicaId() || !request.isSetPathHash()) {
            return unavailable;
        }
        TUniqueId key = request.getDispatchId();
        UUID id = new UUID(key.getHi(), key.getLo());
        Dispatch pending = DISPATCHES.get(id);
        if (pending == null || pending.answered().get()) {
            return unavailable;
        }
        Retry owner = pending.owner();
        Endpoint target = pending.pin().endpoint();
        if (request.getLeaderEpoch() != owner.epoch || request.getBackendId() != target.backendId()
                || request.getProcessEpoch() != target.processEpoch() || request.getPathHash() != target.pathHash()
                || request.getBaseReplicaId() != pending.replicaId() || !samePeer(target.host(), peer.getHostname())) {
            return unavailable;
        }
        // The callback may run on another thread. Do not touch the sender's retry ledger.
        Replica replica = owner.projection.baseReplicas.get(pending.replicaId());
        if (!owner.sameCatalog() || !pending.pin().matches(owner.location(replica))) {
            return unavailable;
        }
        TChangelogReplicaActivation reply = projectReplica(owner.projection, replica, target,
                owner.epoch, pending.replicaId());
        if (!pending.pin().matches(owner.location(replica)) || !owner.sameCatalog()
                || DISPATCHES.get(id) != pending || !pending.answered().compareAndSet(false, true)) {
            return unavailable;
        }
        return reply;
    }

    record Reply(Endpoint endpoint, long epoch, TChangelogPairRequest pair, TStatus status) {
    }

    // Isolated transport only. PairSender.send and its default pin do not prove
    // independent BE authorization. No production RPC adapter is registered.
    interface VerifiedTransport {
        Authorization lookup(Endpoint endpoint, long epoch, long dbId, long tableId, long jobId) throws TException;

        Reply publish(Endpoint endpoint, long epoch, TChangelogPairRequest request) throws TException;
    }

    enum Progress {
        PENDING, COMPLETE, STALE
    }

    record Handoff(ChangelogSwitchInfo owner, long transaction, Map<Long, TChangelogInspectResult> reads,
            boolean confirmed) {
    }

    // One owner, one installed object and one leader term. Receipts are local
    // hints for this retry only. A new leader must replay all original pairs.
    static final class Retry {
        private final Env env;
        private final long epoch;
        private final Database db;
        private final OlapTable table;
        private final ActivationDecision installed;
        private final ChangelogPublish projection;
        private final Map<Long, Location> confirmed = new HashMap<>();
        // A negative, authenticated response may prompt source inspection, never delivery.
        // Discard the pins on the next attempt, even if nobody consumed them.
        private final Map<Long, Location> declined = new HashMap<>();
        private boolean stale;

        private Retry(Env env, long epoch, Database db, OlapTable table, ActivationDecision installed,
                ChangelogPublish projection) {
            this.env = env;
            this.epoch = epoch;
            this.db = db;
            this.table = table;
            this.installed = installed;
            this.projection = projection;
        }

        private boolean sameCatalog() {
            return env.getInternalCatalog().getDbNullable(projection.dbId) == db && !db.isDropped()
                    && db.getTableNullable(projection.tableId) == table
                    && table.captureChangelogActivation(projection.jobId) == installed
                    && env.isReady() && env.isMaster() && env.getEpoch() == epoch;
        }

        private boolean current() {
            if (!stale && sameCatalog()) {
                return true;
            }
            stale = true;
            confirmed.clear();
            return false;
        }

        private Location location(Replica replica) {
            Backend be = env.getClusterInfo().getBackend(replica.backendId);
            if (be == null || be.getId() != replica.backendId || !be.isScheduleAvailable()
                    || !be.supportsOnlineChangelog() || be.isDecommissioning()) {
                return null;
            }
            String host = be.getHost();
            int port = be.getBePort();
            long process = be.getProcessEpoch();
            if (host == null || host.isBlank() || port <= 0 || port > 65535 || process <= 0) {
                return null;
            }
            long path = replica.pair.getPathHash();
            Location found = null;
            for (DiskInfo disk : be.getDisks().values()) {
                long generation = disk.getPathGeneration();
                if (disk.getPathHash() == path) {
                    if (found != null || !disk.hasPathHash() || !disk.isAlive()
                            || disk.getRootPath() == null || disk.getRootPath().isBlank()) {
                        return null;
                    }
                    var endpoint = new Endpoint(replica.backendId, host, port, process, path, disk.getRootPath());
                    if (generation != disk.getPathGeneration()) {
                        return null;
                    }
                    found = new Location(endpoint, be, disk, generation);
                }
            }
            return found;
        }

        // Sample only the next missing version on each partition. Replica versions
        // bound the search. They cannot certify that a staged rowset was materialized.
        private ChangelogSourceWindow nextHandoff() throws AnalysisException {
            return nextHandoff(false);
        }

        private ChangelogSourceWindow nextHandoff(boolean fromDecision) throws AnalysisException {
            Map<Long, Long> after = new HashMap<>();
            Map<Long, Long> visible = new HashMap<>();
            for (Replica replica : projection.baseReplicas.values()) {
                if (table.hasChangelogLockWaiters() || !table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
                    return null;
                }
                try {
                    long id = replica.partitionId;
                    var part = table.getPartition(id);
                    if (part == null || part.getState() != Partition.PartitionState.NORMAL
                            || table.captureChangelogActivation(projection.jobId) != installed) {
                        return null;
                    }
                    // During restore the old lookup key can still resolve a rekeyed index.
                    // Quiet partitions contribute to the ordered frontier as well.
                    var parentIndex = part.getBaseIndex();
                    if (parentIndex == null || parentIndex.getId() != projection.baseIndexId
                            || parentIndex.isChangelog()) {
                        return null;
                    }
                    var index = part.getIndex(projection.companionIndexId);
                    if (index == null || index.getId() != projection.companionIndexId || !index.isChangelog()) {
                        return null;
                    }
                    // Even a partition with no pending reads contributes a bound to the
                    // commit-ordered window. Do not use a report from a displaced pair.
                    var base = parentIndex.getTablet(replica.pair.getBaseTabletId());
                    var parent = base == null ? null : base.getReplicaByBackendId(replica.backendId);
                    if (parent == null || parent.getId() != replica.baseReplicaId || !parent.isAlive()
                            || parent.getPathHash() != replica.pair.getPathHash()
                            || !base.hasChangelogTabletId()
                            || base.getChangelogTabletId() != replica.pair.getCompanionId()) {
                        return null;
                    }
                    var bucket = index.getTablet(replica.pair.getCompanionId());
                    var child = bucket == null ? null : bucket.getReplicaByBackendId(replica.backendId);
                    if (child == null || child.getId() != replica.pair.getReplicaId() || !child.isAlive()
                            || child.getPathHash() != replica.pair.getPathHash()
                            || !bucket.hasChangelogBaseTabletId()
                            || bucket.getChangelogBaseTabletId() != replica.pair.getBaseTabletId()) {
                        return null;
                    }
                    long version = child.getVersion();
                    long high = part.getVisibleVersion();
                    long committed = part.getCommittedVersion();
                    if (version < replica.continuousThrough || version > committed || high > committed
                            || visible.getOrDefault(id, high) != high) {
                        return null;
                    }
                    // A continuous report can reach a committed version before FE visibility.
                    // Bound it to this snapshot: never consume the invisible leg, or let a
                    // busy partition stall unrelated visible events merely by reporting early.
                    visible.put(id, high);
                    if (fromDecision) {
                        long cut = installed.getCommitted().getOrDefault(id, -1L);
                        if (cut < 0 || high < cut || replica.continuousThrough != cut) {
                            return null;
                        }
                        after.put(id, cut);
                    } else {
                        after.merge(id, Math.min(version, high), Math::min);
                    }
                } finally {
                    table.readUnlock();
                }
            }
            if (after.equals(visible)) {
                return null;
            }
            if (fromDecision) {
                return ChangelogSourceWindow.forPendingInspection(installed, visible);
            }
            // A later native dual write is not in the staged-source index. Do not
            // scan across it or mistake its success for a receipt for the gap.
            visible.replaceAll((id, high) -> high.equals(after.get(id)) ? high : after.get(id) + 1);
            return ChangelogSourceWindow.forHandoff(installed, after, visible);
        }

        private boolean stillPublished() {
            if (!current() || confirmed.size() != projection.baseReplicas.size()) {
                return false;
            }
            return confirmed.entrySet().stream().allMatch(entry ->
                    entry.getValue().matches(location(projection.baseReplicas.get(entry.getKey()))));
        }

        // Never advance a replica from the RPC result. Reports must independently show the
        // attached version. A partial delivery is retried with fresh reads of every replica.
        private boolean deliver(GenericPool<BackendService.Client> pool, TransactionState state,
                Map<Long, TChangelogInspectResult> reads, ChangelogSourceWindow window, Published event)
                throws AnalysisException {
            var ids = new HashSet<String>();
            reads.values().forEach(source -> ids.add(source.getRowsetId()));
            try {
                boolean first = true;
                for (var entry : reads.entrySet()) {
                    // The caller checked the first leg. Replay can revoke an ordering receipt on a
                    // different partition during any RPC. Stop before sending the remaining legs.
                    if (!first) {
                        var txns = env.getGlobalTransactionMgr();
                        long txn = state.getTransactionId();
                        // The old cursor cannot detect a displaced pair on a quiet partition.
                        // Resample without waiting on a writer and keep the original lower bounds.
                        var latest = nextHandoff();
                        if (latest == null || !window.getAfter().equals(latest.getAfter())) {
                            return false;
                        }
                        var next = txns.readChangelogWindow(installed.getPrepared(), latest);
                        if (!sameSource(next, txn, event) || txns.getTransactionState(projection.dbId, txn) != state) {
                            return false;
                        }
                    }
                    first = false;
                    if (!stillPublished()) {
                        return false;
                    }
                    long id = entry.getKey();
                    Replica replica = projection.baseReplicas.get(id);
                    var local = projectReplica(projection, replica, confirmed.get(id).endpoint(), epoch, id);
                    var expected = new TChangelogDeriveRequest().setSource(entry.getValue())
                            .setPrefixVersion(local.getCommitted()).setLowerBound(local.getStartTso())
                            .setEventTso(entry.getValue().getObserved().getCommitTso());
                    var result = ChangelogPreparation.deliverInstalled(env, pool, table, installed,
                            state, expected, local);
                    if (!ChangelogInspection.matches(expected, result) || !ids.add(result.getEventRowsetId())) {
                        return false;
                    }
                }
                return !reads.isEmpty() && stillPublished();
            } catch (TException unavailable) {
                return false;
            }
        }

        private static boolean sameSource(ChangelogSourceWindow.Batch batch, long txn, Published source) {
            return batch != null && batch.getOrdered().size() == 1
                    && ChangelogInspection.sameHandoff(source, batch.getOrdered().get(txn));
        }

        // Only an original leg reaching its exact version can justify a second inspection.
        // A rewind, a jump or progress on an unrelated partition needs a separate visit.
        private static boolean partialReport(ChangelogSourceWindow before, ChangelogSourceWindow after,
                Published source) {
            boolean pending = false;
            for (var entry : before.getAfter().entrySet()) {
                long id = entry.getKey();
                long previous = entry.getValue();
                long current = after.getAfter().get(id);
                Long version = source.getVersions().get(id);
                if (previous != current) {
                    if (current <= previous || current != before.getUpper().get(id)
                            || version == null || current != version) {
                        return false;
                    }
                } else if (version != null && current < version) {
                    pending = true;
                }
            }
            return pending;
        }

        private boolean pinnedForInspection(Map<Long, Location> pins) {
            return current() && pins.keySet().equals(projection.baseReplicas.keySet())
                    && pins.entrySet().stream().allMatch(entry ->
                            entry.getValue().matches(location(projection.baseReplicas.get(entry.getKey()))));
        }

        private void offerFirstEvent(GenericPool<BackendService.Client> pool, TransactionState state,
                Published source, Map<Long, TChangelogInspectResult> reads, Map<Long, Location> pins,
                ChangelogSourceWindow window, ChangelogSourceWindow.Batch observed)
                throws AnalysisException, TException {
            var job = installed.getPrepared();
            var txns = env.getGlobalTransactionMgr();
            long txn = state.getTransactionId();
            var ids = new HashSet<String>();
            reads.values().forEach(read -> ids.add(read.getRowsetId()));
            for (var entry : reads.entrySet()) {
                long id = entry.getKey();
                if (confirmed.containsKey(id)) {
                    continue;
                }
                // Transactions can expire and a prior replica may restart during an RPC.
                // Rebuild both partition bounds without holding a lock across the callback.
                var current = nextHandoff(true);
                if (current == null || !window.getAfter().equals(current.getAfter())) {
                    return;
                }
                var next = txns.readChangelogWindow(job, current);
                if (!sameSource(next, txn, source) || !observed.samePredecessors(next)
                        || txns.getTransactionState(projection.dbId, txn) != state
                        || !ChangelogInspection.sameHandoff(source, state.getPublishedChangelogSource(job))
                        || !pins.containsKey(id) || !pinnedForInspection(pins)) {
                    return;
                }
                Replica replica = projection.baseReplicas.get(id);
                var local = projectReplica(projection, replica, pins.get(id).endpoint(), epoch, id);
                var expected = new TChangelogDeriveRequest().setSource(entry.getValue())
                        .setPrefixVersion(local.getCommitted()).setLowerBound(local.getStartTso())
                        .setEventTso(entry.getValue().getObserved().getCommitTso());
                var result = ChangelogPreparation.deliverInstalled(env, pool, table, installed,
                        state, expected, local);
                if (!ChangelogInspection.matches(expected, result) || !ids.add(result.getEventRowsetId())) {
                    return;
                }
            }
        }

        // The first staged transaction may already be visible on the base while the BE
        // cannot publish a continuous pair yet. Read strictly from the journal cut. A
        // later native write or a report ahead of the cut cannot supply a missing leg.
        Handoff inspectBeforePublish(GenericPool<BackendService.Client> pool, long revisit) {
            if (pool == null || declined.isEmpty()) {
                return null;
            }
            Map<Long, Location> pins = new HashMap<>(confirmed);
            pins.putAll(declined);
            declined.clear();
            if (!pinnedForInspection(pins)) {
                return null;
            }
            try {
                var window = nextHandoff(true);
                if (window == null) {
                    return null;
                }
                var txns = env.getGlobalTransactionMgr();
                var job = installed.getPrepared();
                var batch = txns.readChangelogWindow(job, window);
                if (batch == null || batch.getOrdered().size() != 1) {
                    return null;
                }
                var entry = batch.getOrdered().entrySet().iterator().next();
                long txn = entry.getKey();
                var source = entry.getValue();
                var state = txns.getTransactionState(projection.dbId, txn);
                if (state == null || source == null || source.isBaseOnly() || source.getProbe() == null
                        || source.getCommitTso() < installed.getStartTso()
                        || !ChangelogInspection.sameHandoff(source, state.getPublishedChangelogSource(job))
                        || source.getProbe().getTargets().keySet().stream().allMatch(confirmed::containsKey)) {
                    return null;
                }
                for (var leg : source.getVersions().entrySet()) {
                    long id = leg.getKey();
                    long cut = installed.getCommitted().getOrDefault(id, -1L);
                    if (cut < 0 || !batch.follows(id, leg.getValue(), cut, source.getCommitTso())
                            || leg.getValue() > window.getUpper().getOrDefault(id, -1L)
                            || source.getCommitTso() <= installed.getLastCommits().getOrDefault(id, 0L)) {
                        return null;
                    }
                }
                var sender = ChangelogPreparation.client(env, pool).bind(table, job);
                var reads = ChangelogInspection.inspectHandoff(job, txn, source, sender,
                        () -> pinnedForInspection(pins) && txns.getTransactionState(projection.dbId, txn) == state);
                var latest = reads == null ? null : nextHandoff(true);
                var again = latest == null ? null : txns.readChangelogWindow(job, latest);
                if (latest == null || !window.getAfter().equals(latest.getAfter())
                        || !sameSource(again, txn, source) || !batch.samePredecessors(again)
                        || txns.getTransactionState(projection.dbId, txn) != state
                        || !ChangelogInspection.sameHandoff(source, state.getPublishedChangelogSource(job))
                        || !pinnedForInspection(pins)) {
                    return null;
                }
                // No negative PUBLISH response can authorize a write. A repeat observation
                // schedules a separate derivation for the exact installed journal decision.
                // Only a later PUBLISH and a continuous report can confirm the pair.
                if (revisit == txn) {
                    offerFirstEvent(pool, state, source, reads, pins, window, batch);
                }
                return new Handoff(job, txn, reads, false);
            } catch (AnalysisException | TException unavailable) {
                return null;
            }
        }

        // A complete set of inspections is local to this visit. Never cache a source
        // across a lost reply or use it to advance either the catalog or a reader.
        Handoff inspectHandoff(GenericPool<BackendService.Client> pool) {
            if (pool == null || !stillPublished()) {
                return null;
            }
            try {
                ChangelogSwitchInfo job = installed.getPrepared();
                ChangelogSourceWindow window = nextHandoff();
                if (window == null || !current()) {
                    return null;
                }
                var txns = env.getGlobalTransactionMgr();
                var batch = txns.readChangelogWindow(job, window);
                if (batch == null || batch.getOrdered().isEmpty()) {
                    return null;
                }
                var first = batch.getOrdered().entrySet().iterator().next();
                long txn = first.getKey();
                var state = txns.getTransactionState(projection.dbId, txn);
                var source = first.getValue();
                if (state == null || source.isBaseOnly() || source.getProbe() == null
                        || !ChangelogInspection.sameHandoff(source, state.getPublishedChangelogSource(job))) {
                    return null;
                }
                var sender = ChangelogPreparation.client(env, pool).bind(table, job);
                Map<Long, TChangelogInspectResult> reads = null;
                ChangelogSourceWindow latest;
                while (true) {
                    var observed = ChangelogInspection.inspectHandoff(job, txn, source, sender,
                            () -> current() && txns.getTransactionState(projection.dbId, txn) == state);
                    if (observed == null || (reads != null && !reads.equals(observed)) || !stillPublished()
                            || txns.getTransactionState(projection.dbId, txn) != state
                            || !ChangelogInspection.sameHandoff(source, state.getPublishedChangelogSource(job))) {
                        return null;
                    }
                    latest = nextHandoff();
                    if (latest == null) {
                        return null;
                    }
                    // At most one full resample, before any event RPC. Never retry a lost reply here.
                    boolean moved = !window.getAfter().equals(latest.getAfter());
                    if (moved && (reads != null || !partialReport(window, latest, source))) {
                        return null;
                    }
                    if (!sameSource(txns.readChangelogWindow(job, latest), txn, source)
                            || txns.getTransactionState(projection.dbId, txn) != state || !stillPublished()) {
                        return null;
                    }
                    reads = observed;
                    if (!moved) {
                        break;
                    }
                    window = latest;
                }
                boolean complete = deliver(pool, state, reads, latest, source);
                if (complete) {
                    // Each RPC checks its own pair. A previous companion can move while
                    // a later RPC is outstanding, even if its old disk is still online.
                    var confirmedWindow = nextHandoff();
                    // The position can also stay unchanged while a different partition loses
                    // the native receipt that proved this staged event was next in commit order.
                    if (confirmedWindow == null || !latest.getAfter().equals(confirmedWindow.getAfter())
                            || !sameSource(txns.readChangelogWindow(job, confirmedWindow), txn, source)) {
                        return null;
                    }
                }
                return stillPublished() && txns.getTransactionState(projection.dbId, txn) == state
                        && ChangelogInspection.sameHandoff(source, state.getPublishedChangelogSource(job))
                        ? new Handoff(job, txn, reads, complete) : null;
            } catch (AnalysisException | TException unavailable) {
                // A hole, an expired manifest or an unconfirmed RPC requires another visit.
                return null;
            }
        }

        // Invoked by a background retry owner, never a commit or journal replay thread.
        Progress attemptBackend() {
            return attemptBackend(ClientPool.backendPool);
        }

        Progress attemptBackend(GenericPool<BackendService.Client> pool) {
            if (pool == null) {
                return current() ? Progress.PENDING : Progress.STALE;
            }
            return attemptRpc((target, wire) -> {
                Replica replica = projection.baseReplicas.get(wire.getBaseReplicaId());
                TUniqueId key = wire.getDispatchId();
                Dispatch pending = DISPATCHES.get(new UUID(key.getHi(), key.getLo()));
                if (pending == null || pending.owner() != this) {
                    return null;
                }
                return ChangelogPreparation.publish(env, pool, target, wire,
                        () -> sameCatalog() && pending.pin().matches(location(replica)));
            });
        }

        // The BE must call the FE back before acknowledging publication. A bare OK from
        // an old handler, a dispatch timeout or a lost callback response cannot confirm a pair.
        Progress attemptRpc(RpcPublisher sender) {
            if (sender == null) {
                return current() ? Progress.PENDING : Progress.STALE;
            }
            return attempt(null, sender);
        }

        private Reply dispatch(RpcPublisher sender, Location pin, TChangelogPairRequest request)
                throws TException {
            UUID id = UUID.randomUUID();
            Endpoint target = pin.endpoint();
            Dispatch pending = new Dispatch(this, pin, request.getBaseReplicaId(), new AtomicBoolean());
            TChangelogPairRequest wire = request.deepCopy().setLeaderEpoch(epoch)
                    .setDispatchDbId(projection.dbId)
                    .setDispatchId(new TUniqueId(id.getMostSignificantBits(), id.getLeastSignificantBits()));
            if (DISPATCHES.putIfAbsent(id, pending) != null) {
                return null;
            }
            try {
                TChangelogPairRequest sent = wire.deepCopy();
                TStatus status = sender.publish(target, wire);
                return pending.answered().get() && sent.equals(wire)
                        ? new Reply(target, epoch, request, status) : null;
            } finally {
                DISPATCHES.remove(id, pending);
            }
        }

        // At most one attempt per outstanding replica. Neither lookup nor publish
        // runs inside captureChangelogActivation's short, nonblocking read lock.
        Progress attempt(VerifiedTransport transport) {
            return attempt(transport, null);
        }

        private Progress attempt(VerifiedTransport transport, RpcPublisher sender) {
            declined.clear();
            if (!current()) {
                return Progress.STALE;
            }
            if (transport == null && sender == null) {
                return Progress.PENDING;
            }
            for (var entry : projection.baseReplicas.entrySet()) {
                long id = entry.getKey();
                Replica replica = entry.getValue();
                Location pin = location(replica);
                if (pin != null && pin.matches(confirmed.get(id))) {
                    continue;
                }
                confirmed.remove(id);
                if (!current()) {
                    return Progress.STALE;
                }
                if (pin == null) {
                    continue;
                }
                Endpoint target = pin.endpoint();
                try {
                    if (transport != null) {
                        Authorization proof = transport.lookup(target, epoch, projection.dbId,
                                projection.tableId, projection.jobId);
                        if (proof == null || proof.epoch() != epoch || !target.equals(proof.endpoint())
                                || proof.record() == null || !installed.sameActivation(proof.record().getDecision())) {
                            continue;
                        }
                    }
                    TChangelogPairRequest expected = replica.prepared().setAction(TChangelogPairAction.PUBLISH);
                    TChangelogPairRequest outgoing = expected.deepCopy();
                    if (!pin.matches(location(replica))) {
                        continue;
                    }
                    if (!current()) {
                        return Progress.STALE;
                    }
                    Reply reply = sender == null ? transport.publish(target, epoch, outgoing)
                            : dispatch(sender, pin, outgoing);
                    if (reply != null && reply.epoch() == epoch && target.equals(reply.endpoint())
                            && expected.equals(reply.pair()) && reply.status() != null
                            && pin.matches(location(replica)) && current()) {
                        if (reply.status().getStatusCode() == TStatusCode.OK) {
                            confirmed.put(id, pin);
                        } else if (sender != null && reply.status().getStatusCode() == TStatusCode.ABORTED) {
                            declined.put(id, pin);
                        }
                    }
                } catch (TException lost) {
                    // A timed out request may already be durable. Retry this same pair.
                }
            }
            // A later call may have outlived an earlier acknowledged BE process.
            confirmed.entrySet().removeIf(entry ->
                    !entry.getValue().matches(location(projection.baseReplicas.get(entry.getKey()))));
            if (!current()) {
                return Progress.STALE;
            }
            return confirmed.size() == projection.baseReplicas.size() ? Progress.COMPLETE : Progress.PENDING;
        }
    }

    private static ChangelogPublish checked(ActivationDecision decision, long dbId, long tableId, long jobId)
            throws AnalysisException {
        ChangelogSwitchInfo job = decision.getPrepared();
        // confirms validates format v2, the frozen cut, all partitions, the exact
        // replica key set, per-replica coverage, mapping, period and event times.
        if (job.getDbId() != dbId || job.getTableId() != tableId || job.getJobId() != jobId
                || !decision.confirms(job)) {
            throw new AnalysisException("Unrelated or incomplete changelog activation");
        }
        return new ChangelogPublish(decision);
    }

    private ChangelogPublish(ActivationDecision decision) throws AnalysisException {
        ChangelogSwitchInfo job = decision.getPrepared();
        dbId = job.getDbId();
        tableId = job.getTableId();
        jobId = job.getJobId();
        sourcePeriodId = job.getSourcePeriodId();
        startTso = decision.getStartTso();
        baseIndexId = decision.getBaseIndexId();
        companionIndexId = decision.getCompanionIndexId();
        mapping = job.getPlacement().getMapping();

        Map<Long, Range> ranges = new HashMap<>();
        Map<Long, Replica> replicas = new HashMap<>();
        Map<Long, TCreateTabletReq> templates = new HashMap<>();
        for (var entry : job.getPlacement().getPairs().entrySet()) {
            long id = entry.getKey();
            ReplicaPair pair = entry.getValue();
            long partition = pair.getPartitionId();
            TCreateTabletReq template = templates.get(partition);
            if (template == null) {
                // Decode once per partition, including quiet partitions. Reject
                // the entire batch before exposing even one unrelated replica.
                template = ChangelogStagedSchema.readCompanion(job, id);
                if (!template.isSetBaseSchemaHash() || template.getTabletSchema().getColumnsSize() == 0
                        || template.isInRestoreMode() || template.isIsEcoMode()) {
                    throw new AnalysisException("Invalid changelog publish template for partition " + partition);
                }
                templates.put(partition, template);
                Long last = decision.getLastCommits().get(partition);
                ranges.put(partition, new Range(job.getFrozenCut().getCommitted().get(partition),
                        decision.getCommitted().get(partition),
                        last == null ? OptionalLong.empty() : OptionalLong.of(last)));
            }
            replicas.put(id, new Replica(jobId, id, pair, decision.getContinuousThrough().get(id), template));
        }
        partitions = Map.copyOf(ranges);
        baseReplicas = Map.copyOf(replicas);
    }

    TChangelogWriteColumnMappings mapping() {
        return mapping.toThrift();
    }

    TChangelogPairRequest request(long baseReplicaId, long backendId) throws AnalysisException {
        Replica replica = baseReplicas.get(baseReplicaId);
        if (replica == null || replica.backendId != backendId) {
            throw new AnalysisException("Unknown or relocated changelog replica " + baseReplicaId);
        }
        return replica.prepared().setAction(TChangelogPairAction.PUBLISH);
    }
}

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
import org.apache.doris.common.AnalysisException;
import org.apache.doris.journal.JournalEntity;
import org.apache.doris.persist.ChangelogSwitchInfo;
import org.apache.doris.persist.ChangelogSwitchInfo.ActivationDecision;
import org.apache.doris.persist.ChangelogSwitchInfo.ActivationRecord;
import org.apache.doris.persist.ChangelogSwitchInfo.ReplicaPair;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TChangelogPairAction;
import org.apache.doris.thrift.TChangelogPairRequest;
import org.apache.doris.thrift.TChangelogReplicaActivation;
import org.apache.doris.thrift.TChangelogWriteColumnMappings;
import org.apache.doris.thrift.TCreateTabletReq;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.transaction.ChangelogWriteMapping;

import org.apache.thrift.TException;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.OptionalLong;

/** Local projection of an applied v2 journal record for TabletManager::ChangelogActivation. */
final class ChangelogPublish {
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
        if (snapshot.epoch != epoch || replica == null || !requester.equals(snapshot.endpoint(replica))) {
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
        Endpoint current = snapshot.endpoint(replica);
        if (!(entity.getData() instanceof ActivationRecord record)
                || !snapshot.installed.sameActivation(record.getDecision())
                || !requester.equals(current) || !snapshot.current()) {
            throw new AnalysisException("Changelog activation changed during verification");
        }
        return new Authorization(current, snapshot.epoch, record);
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
        if (replica == null || epoch != snapshot.epoch || !requester.equals(snapshot.endpoint(replica))) {
            throw new AnalysisException("Changelog replica does not belong to this requester");
        }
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
        if (!requester.equals(snapshot.endpoint(replica)) || !snapshot.current()) {
            throw new AnalysisException("Changelog activation changed during replica lookup");
        }
        return result;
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

    // One owner, one installed object and one leader term. Receipts are local
    // hints for this retry only. A new leader must replay all original pairs.
    static final class Retry {
        private final Env env;
        private final long epoch;
        private final Database db;
        private final OlapTable table;
        private final ActivationDecision installed;
        private final ChangelogPublish projection;
        private final Map<Long, Endpoint> confirmed = new HashMap<>();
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

        private boolean current() {
            if (!stale && env.getInternalCatalog().getDbNullable(projection.dbId) == db && !db.isDropped()
                    && db.getTableNullable(projection.tableId) == table
                    && table.captureChangelogActivation(projection.jobId) == installed
                    && env.isReady() && env.isMaster() && env.getEpoch() == epoch) {
                return true;
            }
            stale = true;
            confirmed.clear();
            return false;
        }

        private Endpoint endpoint(Replica replica) {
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
            String root = null;
            for (DiskInfo disk : be.getDisks().values()) {
                if (disk.getPathHash() == path) {
                    if (root != null || !disk.hasPathHash() || !disk.isAlive()
                            || disk.getRootPath() == null || disk.getRootPath().isBlank()) {
                        return null;
                    }
                    root = disk.getRootPath();
                }
            }
            return root == null ? null : new Endpoint(replica.backendId, host, port, process, path, root);
        }

        // At most one attempt per outstanding replica. Neither lookup nor publish
        // runs inside captureChangelogActivation's short, nonblocking read lock.
        Progress attempt(VerifiedTransport transport) {
            if (!current()) {
                return Progress.STALE;
            }
            if (transport == null) {
                return Progress.PENDING;
            }
            for (var entry : projection.baseReplicas.entrySet()) {
                long id = entry.getKey();
                Replica replica = entry.getValue();
                Endpoint target = endpoint(replica);
                if (target != null && target.equals(confirmed.get(id))) {
                    continue;
                }
                confirmed.remove(id);
                if (!current()) {
                    return Progress.STALE;
                }
                if (target == null) {
                    continue;
                }
                try {
                    Authorization proof = transport.lookup(target, epoch, projection.dbId,
                            projection.tableId, projection.jobId);
                    if (proof == null || proof.epoch() != epoch || !target.equals(proof.endpoint())
                            || proof.record() == null || !installed.sameActivation(proof.record().getDecision())) {
                        continue;
                    }
                    TChangelogPairRequest expected = replica.prepared().setAction(TChangelogPairAction.PUBLISH);
                    TChangelogPairRequest outgoing = expected.deepCopy();
                    if (!target.equals(endpoint(replica))) {
                        continue;
                    }
                    if (!current()) {
                        return Progress.STALE;
                    }
                    Reply reply = transport.publish(target, epoch, outgoing);
                    if (reply != null && reply.epoch() == epoch && target.equals(reply.endpoint())
                            && expected.equals(reply.pair()) && reply.status() != null
                            && reply.status().getStatusCode() == TStatusCode.OK
                            && target.equals(endpoint(replica)) && current()) {
                        confirmed.put(id, target);
                    }
                } catch (TException lost) {
                    // A timed out request may already be durable. Retry this same pair.
                }
            }
            // A later call may have outlived an earlier acknowledged BE process.
            confirmed.entrySet().removeIf(entry ->
                    !entry.getValue().equals(endpoint(projection.baseReplicas.get(entry.getKey()))));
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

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

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.persist.ChangelogSwitchInfo;
import org.apache.doris.persist.ChangelogSwitchInfo.ActivationDecision;
import org.apache.doris.persist.ChangelogSwitchInfo.ActivationRecord;
import org.apache.doris.persist.ChangelogSwitchInfo.ReplicaPair;
import org.apache.doris.thrift.TChangelogPairAction;
import org.apache.doris.thrift.TChangelogPairRequest;
import org.apache.doris.thrift.TChangelogWriteColumnMappings;
import org.apache.doris.thrift.TCreateTabletReq;
import org.apache.doris.transaction.ChangelogWriteMapping;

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

    // The result is a detached snapshot, not authority to send after an epoch change.
    static ChangelogPublish fromCatalog(Env env, long dbId, long tableId, long jobId) throws AnalysisException {
        long epoch = env.getEpoch();
        var db = env.getInternalCatalog().getDbNullable(dbId);
        if (!env.isReady() || !env.isMaster() || db == null || db.isDropped()
                || !(db.getTableNullable(tableId) instanceof OlapTable table) || table.getId() != tableId) {
            throw new AnalysisException("Missing active changelog table");
        }
        ActivationDecision installed = table.captureChangelogActivation(jobId);
        if (installed == null || installed.getPrepared() == null) {
            throw new AnalysisException("Missing installed changelog activation");
        }
        ChangelogPublish result = checked(installed, dbId, tableId, jobId);
        if (env.getInternalCatalog().getDbNullable(dbId) != db || db.isDropped()
                || db.getTableNullable(tableId) != table || table.captureChangelogActivation(jobId) != installed
                || !env.isReady() || !env.isMaster() || env.getEpoch() != epoch) {
            throw new AnalysisException("Changelog activation changed during lookup");
        }
        return result;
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

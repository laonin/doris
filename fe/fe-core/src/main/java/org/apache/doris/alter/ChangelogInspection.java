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
import org.apache.doris.persist.ChangelogSwitchInfo.ReplicaPair;
import org.apache.doris.thrift.TChangelogDeriveRequest;
import org.apache.doris.thrift.TChangelogDeriveResult;
import org.apache.doris.thrift.TChangelogInspectRequest;
import org.apache.doris.thrift.TChangelogInspectResult;
import org.apache.doris.thrift.TCreateTabletReq;
import org.apache.doris.thrift.TStagedChangelogWrite;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.ChangelogWritePlan.CommitCheck;
import org.apache.doris.transaction.ChangelogWritePlan.Probe;
import org.apache.doris.transaction.ChangelogWritePlan.Published;
import org.apache.doris.transaction.ChangelogWritePlan.Status;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TException;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;

/** Pass-local inspection and private derivation. Neither authorizes publication. */
final class ChangelogInspection {
    private static final Logger LOG = LogManager.getLogger(ChangelogInspection.class);

    private ChangelogInspection() {
    }

    static int inspect(Env env, OlapTable table, ChangelogSwitchInfo job, CommitCheck check,
            ChangelogStagedSchema.PairSender sender) throws AnalysisException {
        int observed = 0;
        for (Map.Entry<Long, Probe> entry : check.getProbes().entrySet()) {
            long txnId = entry.getKey();
            if (check.getPendingWrites().get(txnId) != Status.BE_UNVERIFIED) {
                continue;
            }
            Probe probe = entry.getValue();
            TStagedChangelogWrite plan = probe.toThrift();
            for (Map.Entry<Long, ReplicaPair> target : probe.getTargets().entrySet()) {
                if (!ChangelogStagedSchema.isCurrent(env, table, job)) {
                    return 0;
                }
                TChangelogInspectRequest request = request(job, txnId, plan, target.getKey(), target.getValue());
                if (request == null) {
                    continue;
                }
                try {
                    if (matches(request, sender.inspect(request.deepCopy()))) {
                        observed++;
                    }
                } catch (TException e) {
                    // An older endpoint, a lost response or a published rowset cannot delay a commit.
                    LOG.debug("Unconfirmed changelog source for transaction {} replica {}", txnId, target.getKey(), e);
                }
            }
        }
        return observed;
    }

    // Compare retained transactions against the frozen per-partition prefix. A late
    // publication or a rowset already lost to compaction is never an event receipt.
    static int inspectPublished(Env env, OlapTable table, ChangelogSwitchInfo job, CommitCheck check,
            Map<Long, ChangelogPreparation.CatchUpTarget> targets, ChangelogStagedSchema.PairSender sender)
            throws AnalysisException {
        int observed = 0;
        for (Map.Entry<Long, Published> entry : check.getPublished().entrySet()) {
            long txnId = entry.getKey();
            Published published = entry.getValue();
            if (check.getPendingWrites().containsKey(txnId)) {
                continue;
            }
            Probe probe = published.getProbe();
            TStagedChangelogWrite plan = probe.toThrift();
            for (Map.Entry<Long, ReplicaPair> target : probe.getTargets().entrySet()) {
                long partition = target.getValue().getPartitionId();
                long version = published.getVersion(partition);
                ChangelogPreparation.CatchUpTarget range = targets.get(partition);
                if (range == null || version <= range.start || version > range.visible) {
                    continue;
                }
                if (!ChangelogStagedSchema.isCurrent(env, table, job)) {
                    return 0;
                }
                TChangelogInspectRequest request = request(job, txnId, plan, target.getKey(), target.getValue());
                if (request == null) {
                    continue;
                }
                request.setVisibleVersion(version);
                if (published.isBaseOnly()) {
                    request.setBaseOnly(true);
                } else {
                    request.setCommitTso(published.getCommitTso());
                }
                try {
                    if (matches(request, sender.inspect(request.deepCopy()))) {
                        observed++;
                    }
                } catch (TException e) {
                    LOG.debug("Unconfirmed visible source for transaction {} replica {}", txnId, target.getKey(), e);
                }
            }
        }
        return observed;
    }

    // Collect all actual replicas of each touched partition. A quorum is enough to commit
    // the base transaction, but cannot stand in for its missing changelog destinations.
    private static boolean coversReplicas(ChangelogSwitchInfo job, Published source, Map<Long, Integer> counts) {
        if (!source.isBaseOnly() || source.getProbe() == null || source.getVersions().isEmpty()) {
            return false;
        }
        Map<Long, ReplicaPair> targets = source.getProbe().getTargets();
        int expected = 0;
        for (long partition : source.getVersions().keySet()) {
            Integer count = counts.get(partition);
            if (count == null) {
                return false;
            }
            expected += count;
        }
        return targets.size() == expected && targets.entrySet().stream().allMatch(entry ->
                source.getVersions().containsKey(entry.getValue().getPartitionId())
                        && entry.getValue().equals(job.getPlacement().getPairs().get(entry.getKey())));
    }

    // Discard the entire observation on any error. A retry must inspect again, including
    // replicas whose installation may have succeeded before a lost reply.
    static boolean derive(ChangelogSwitchInfo job, ChangelogPreparation.CommitCut cut,
            Map<Long, Published> ordered,
            ChangelogStagedSchema.PairSender sender, Map<Long, BooleanSupplier> endpoints,
            BooleanSupplier current) throws AnalysisException {
        Map<Long, Integer> counts = new HashMap<>();
        job.getPlacement().getPairs().values().forEach(pair -> counts.merge(pair.getPartitionId(), 1, Integer::sum));
        if (!endpoints.keySet().equals(job.getPlacement().getPairs().keySet())
                || !endpoints.values().stream().allMatch(BooleanSupplier::getAsBoolean)
                || !ordered.values().stream().allMatch(source -> coversReplicas(job, source, counts))) {
            return false;
        }
        Map<Long, TUniqueId> baseUids = new HashMap<>();
        Map<Long, TUniqueId> companionUids = new HashMap<>();
        Set<String> events = new HashSet<>();
        for (Map.Entry<Long, Published> entry : ordered.entrySet()) {
            Published source = entry.getValue();
            Probe probe = source.getProbe();
            TStagedChangelogWrite plan = probe.toThrift();
            List<TChangelogDeriveRequest> requests = new ArrayList<>();
            try {
                // Re-inspect every leg before sending the first mutation for this transaction.
                for (Map.Entry<Long, ReplicaPair> target : probe.getTargets().entrySet()) {
                    long replica = target.getKey();
                    long partition = target.getValue().getPartitionId();
                    TChangelogInspectRequest read = request(job, entry.getKey(), plan, replica, target.getValue());
                    if (read == null || !current.getAsBoolean() || !endpoints.get(replica).getAsBoolean()) {
                        return false;
                    }
                    read.setVisibleVersion(source.getVersions().get(partition)).setBaseOnly(true);
                    TChangelogInspectResult result = sender.inspect(read.deepCopy());
                    if (result == null) {
                        return false;
                    }
                    // The sender may retain or mutate both arguments and responses. Keep a private snapshot.
                    TChangelogInspectResult snapshot = result.deepCopy();
                    if (!matches(read, snapshot)
                            || !baseUids.computeIfAbsent(replica, k -> snapshot.getBaseUid())
                                    .equals(snapshot.getBaseUid())
                            || !companionUids.computeIfAbsent(replica, k -> snapshot.getCompanionUid())
                                    .equals(snapshot.getCompanionUid())) {
                        return false;
                    }
                    requests.add(new TChangelogDeriveRequest().setSource(snapshot)
                            .setPrefixVersion(cut.committed.get(partition)).setLowerBound(cut.lowerBound)
                            .setEventTso(source.getEventTso()));
                }
                Map<Long, Long> rows = new HashMap<>();
                for (TChangelogDeriveRequest expected : requests) {
                    TChangelogInspectRequest read = expected.getSource().getObserved();
                    if (!current.getAsBoolean() || !endpoints.get(read.getBaseReplicaId()).getAsBoolean()) {
                        return false;
                    }
                    TChangelogDeriveResult receipt = sender.derive(expected.deepCopy());
                    if (!matches(expected, receipt) || !events.add(receipt.getEventRowsetId())) {
                        return false;
                    }
                    Long previous = rows.putIfAbsent(read.getBaseTabletId(), receipt.getEventRows());
                    if (previous != null && previous != receipt.getEventRows()) {
                        return false;
                    }
                }
            } catch (TException e) {
                LOG.debug("Unconfirmed private changelog events for transaction {}", entry.getKey(), e);
                return false;
            }
        }
        return true;
    }

    static boolean matches(TChangelogDeriveRequest expected, TChangelogDeriveResult receipt) {
        return receipt != null && receipt.isSetStatus() && receipt.getStatus().getStatusCode() == TStatusCode.OK
                && expected.equals(receipt.getObserved()) && receipt.isSetEventRowsetId()
                && !receipt.getEventRowsetId().isBlank()
                && !receipt.getEventRowsetId().equals(expected.getSource().getRowsetId())
                && receipt.isSetEventRows() && receipt.getEventRows() >= 0;
    }

    static TChangelogInspectRequest request(ChangelogSwitchInfo job, long txnId, TStagedChangelogWrite plan,
            long replica, ReplicaPair pair) throws AnalysisException {
        ChangelogSwitchInfo.Placement placement = job.getPlacement();
        if (job.getState() != ChangelogSwitchInfo.State.PREPARED || placement == null || placement.getMapping() == null
                || !pair.equals(placement.getPairs().get(replica)) || plan.getDbId() != job.getDbId()
                || plan.getTableId() != job.getTableId() || plan.getWriteTxnId() != txnId || txnId <= 0
                || plan.getJobId() != job.getJobId() || !plan.isSetSourcePeriodId()
                || plan.getSourcePeriodId() != job.getSourcePeriodId()
                || plan.getTargetPeriodId() != job.getTargetPeriodId()
                || !plan.isSetSchemaVersion() || plan.getSchemaVersion() != job.getSchemaVersion()
                || plan.getSourceIndexId() != placement.getSourceIndexId()
                || plan.getCompanionIndexId() != placement.getIndexId()
                || !placement.getMapping().toThrift().equals(plan.getMapping())) {
            return null;
        }
        TCreateTabletReq create = ChangelogStagedSchema.readCompanion(job, replica);
        if (!create.isSetBaseSchemaHash()) {
            return null;
        }
        return new TChangelogInspectRequest().setPlan(plan).setBackendId(pair.getBackendId())
                .setPartitionId(pair.getPartitionId()).setBaseTabletId(pair.getBaseTabletId())
                .setBaseReplicaId(replica).setCompanionTabletId(pair.getCompanionId())
                .setCompanionReplicaId(pair.getReplicaId()).setPathHash(pair.getPathHash())
                .setSchemaHash(create.getTabletSchema().getSchemaHash()).setStartVersion(create.getVersion())
                .setBaseSchemaHash(create.getBaseSchemaHash());
    }

    private static boolean present(TUniqueId id) {
        return id != null && id.isSetHi() && id.isSetLo();
    }

    private static boolean nonzero(TUniqueId id) {
        return present(id) && (id.getHi() != 0 || id.getLo() != 0);
    }

    static boolean matches(TChangelogInspectRequest request, TChangelogInspectResult result) {
        return result != null && result.isSetStatus() && result.getStatus().getStatusCode() == TStatusCode.OK
                && request.equals(result.getObserved()) && nonzero(result.getBaseUid())
                && nonzero(result.getCompanionUid()) && !result.getBaseUid().equals(result.getCompanionUid())
                && present(result.getLoadId()) && result.isSetRowsetId() && !result.getRowsetId().isBlank();
    }
}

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

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.LocalReplica;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Replica;
import org.apache.doris.persist.ChangelogSwitchInfo;
import org.apache.doris.persist.ChangelogSwitchInfo.ReplicaPair;
import org.apache.doris.persist.gson.GsonPostProcessable;
import org.apache.doris.thrift.TOlapTableSchemaParam;
import org.apache.doris.thrift.TStagedChangelogPublish;
import org.apache.doris.tso.TSOTimestamp;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.gson.annotations.SerializedName;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;

/** Schema identity captured under the table read lock while preparing a write. */
public final class TxnWriteSchemaSnapshot implements GsonPostProcessable {
    @SerializedName("tableId")
    private final long tableId;
    @SerializedName("versions")
    private Map<Long, Integer> indexSchemaVersions;
    @SerializedName("mappings")
    private Map<Long, ChangelogWriteMapping> changelogMappings;
    @SerializedName("partialUpdate")
    private final boolean partialUpdate;
    private transient PartialUpdateSchema partialSchema;
    // Keep a candidate separate from active publish mappings and schema equality.
    // A retry during a switch can lose eligibility, never fail the original write.
    @SerializedName("stagedPlan")
    private ChangelogWritePlan stagedPlan;
    // Observing a job and including it in a sink are distinct, even with identical schema IDs.
    // This bit never attests to delivery or durable events. Old images default to observation only.
    @SerializedName("stagedAttached")
    private boolean stagedAttached;
    // Populated only by FE commit validation. Never copy from a sink registration.
    @SerializedName("stagedReports")
    private Map<Long, ReplicaPair> stagedReports;
    // Older placements have no UID evidence. Never upgrade one on replay.
    private transient ChangelogWritePlan observedPlan;

    // Width checks are the only commit-time consumers of the original columns. Freeze the
    // scalar values so a later change to a Column or its ScalarType cannot affect this write.
    static final class PartialUpdateSchema {
        private final int version;
        private final ImmutableListMultimap<Integer, Integer> stringWidths;

        private PartialUpdateSchema(MaterializedIndexMeta base) {
            version = base.getSchemaVersion();
            ImmutableListMultimap.Builder<Integer, Integer> widths = ImmutableListMultimap.builder();
            for (Column column : base.getSchema()) {
                if (column.isVisible() && column.getType().isStringType()) {
                    widths.put(column.getUniqueId(), column.getStrLen());
                }
            }
            stringWidths = widths.build();
        }

        boolean isCompatibleWith(MaterializedIndexMeta current) {
            if (current.getSchemaVersion() <= version || stringWidths.isEmpty()) {
                return true;
            }
            // Schemas without allocated UIDs can repeat an ID. Preserve the first-match
            // lookup used by the commit check, including when that column is not a string.
            Map<Integer, Column> columnsById = new HashMap<>();
            for (Column column : current.getSchema()) {
                columnsById.putIfAbsent(column.getUniqueId(), column);
            }
            for (Map.Entry<Integer, Integer> width : stringWidths.entries()) {
                Column column = columnsById.get(width.getKey());
                if (column != null && column.getType().isStringType() && column.getStrLen() != width.getValue()) {
                    return false;
                }
            }
            return true;
        }
    }

    public TxnWriteSchemaSnapshot(long tableId, Map<Long, Integer> indexSchemaVersions,
            Map<Long, ChangelogWriteMapping> changelogMappings, boolean partialUpdate) {
        Preconditions.checkArgument(!indexSchemaVersions.isEmpty(), "Write schema requires at least one index");
        Preconditions.checkArgument(indexSchemaVersions.keySet().containsAll(changelogMappings.keySet()),
                "Changelog source indexes must belong to the write schema");
        this.tableId = tableId;
        this.indexSchemaVersions = ImmutableMap.copyOf(indexSchemaVersions);
        this.changelogMappings = ImmutableMap.copyOf(changelogMappings);
        this.partialUpdate = partialUpdate;
    }

    // A VALUES begin or a standalone schema capture is not evidence of the plan eventually sent.
    public static TxnWriteSchemaSnapshot captureForSink(long dbId, long writeTxnId, OlapTable table,
            boolean partialUpdate) {
        TxnWriteSchemaSnapshot snapshot = capture(table, partialUpdate);
        snapshot.bindPlan(ChangelogWritePlan.capture(dbId, writeTxnId, table));
        return snapshot;
    }

    public static TxnWriteSchemaSnapshot capture(OlapTable table, boolean partialUpdate) {
        Map<Long, Integer> versions = schemaVersions(table);
        Map<Long, ChangelogWriteMapping> mappings = new TreeMap<>();
        table.getIndexIdToMeta().forEach((id, meta) -> {
            if (meta.getChangelogIndexId() > 0) {
                mappings.put(id, ChangelogWriteMapping.fromColumns(meta.getSchema(true),
                        table.getIndexMetaByIndexId(meta.getChangelogIndexId()).getSchema(true),
                        table.getChangelogConfig().getNeedHistoricalValue()));
            }
        });
        TxnWriteSchemaSnapshot snapshot = new TxnWriteSchemaSnapshot(table.getId(), versions, mappings, partialUpdate);
        if (partialUpdate) {
            snapshot.partialSchema = new PartialUpdateSchema(table.getIndexMetaByIndexId(table.getBaseIndexId()));
        }
        return snapshot;
    }

    public static Map<Long, Integer> schemaVersions(OlapTable table) {
        Map<Long, Integer> versions = new TreeMap<>();
        table.getIndexIdToMeta(true).forEach((id, meta) -> versions.put(id, meta.getSchemaVersion()));
        return ImmutableMap.copyOf(versions);
    }

    TxnWriteSchemaSnapshot forRegistration(ChangelogWritePlan plan) {
        TxnWriteSchemaSnapshot copy = new TxnWriteSchemaSnapshot(tableId, indexSchemaVersions,
                changelogMappings, partialUpdate);
        copy.bindPlan(plan);
        copy.stagedAttached = stagedAttached && copy.stagedPlan != null;
        return copy;
    }

    /** One validation pass. Publish its result only if this exact registration is still current. */
    static final class Reports {
        private final TxnWriteSchemaSnapshot original;
        private final long sourceIndex;
        private final Map<Long, Long> startVersions;
        private final Map<Long, ReplicaPair> placement;
        private final Map<Long, ReplicaPair> successful = new HashMap<>();
        private TxnWriteSchemaSnapshot result;

        Reports(TxnWriteSchemaSnapshot original, ChangelogSwitchInfo job) {
            this.original = original;
            this.startVersions = job.getPartitionVersions();
            this.sourceIndex = job.getPlacement().getSourceIndexId();
            this.placement = job.getPlacement().getPairs();
        }

        void add(long index, long partition, long tablet, long backend, Replica replica) {
            if (index != sourceIndex || !(replica instanceof LocalReplica) || replica.isBad()
                    || replica.getState() != Replica.ReplicaState.NORMAL
                    || replica.getBackendIdWithoutException() != backend) {
                return;
            }
            Long start = startVersions.get(partition);
            if (start == null || replica.getVersion() < start) {
                return;
            }
            ReplicaPair pair = placement.get(replica.getId());
            if (pair != null && replica.getId() > 0 && pair.getReplicaId() > 0 && pair.getReplicaId() != replica.getId()
                    && pair.getCompanionId() > 0 && pair.getCompanionId() != tablet
                    && pair.getBaseTabletId() == tablet && pair.getPartitionId() == partition
                    && pair.getBackendId() == backend && pair.getPathHash() != -1
                    && pair.getPathHash() == replica.getPathHash()) {
                successful.put(replica.getId(), pair);
            }
        }

        void finish() {
            if (!successful.isEmpty()) {
                result = original.forRegistration(original.stagedPlan);
                result.stagedReports = Map.copyOf(successful);
            }
        }

        TxnWriteSchemaSnapshot original() {
            return original;
        }

        TxnWriteSchemaSnapshot result() {
            return result;
        }
    }

    // Constant work under the original commit locks. Background inspection
    // separately revalidates every report and all partition versions.
    boolean hasStagedReports() {
        return stagedAttached && stagedPlan != null && stagedReports != null && !stagedReports.isEmpty();
    }

    // A staged rowset belongs only to the job captured at the sink. Never infer
    // its owner or the private event timestamp from the current catalog.
    TStagedChangelogPublish stagedPublish(long dbId, long txnId, TableCommitInfo info) {
        long eventTso = info.getStagedCommitTso();
        if (!hasStagedReports() || partialUpdate || !changelogMappings.isEmpty()
                || tableId != info.getTableId() || !stagedPlan.boundTo(tableId, indexSchemaVersions)
                || eventTso <= 0 || eventTso > TSOTimestamp.MAX_REAL_TSO
                || info.getIdToPartitionCommitInfo() == null) {
            return null;
        }
        var plan = stagedPlan.toThrift();
        if (plan.getDbId() != dbId || plan.getTableId() != tableId || plan.getWriteTxnId() != txnId
                || plan.getJobId() != info.getBaseOnlyJob() || plan.getTargetPeriodId() <= 0
                || plan.getSourcePeriodId() < 0 || plan.getTargetPeriodId() == plan.getSourcePeriodId()) {
            return null;
        }
        Map<Long, Long> versions = new TreeMap<>();
        for (ReplicaPair pair : stagedReports.values()) {
            long id = pair.getPartitionId();
            PartitionCommitInfo part = info.getPartitionCommitInfo(id);
            if (id <= 0 || part == null || part.getPartitionId() != id || part.getVersion() <= 0
                    || part.isTempPartition() || part.getTso() != info.getCommitTSO()) {
                return null;
            }
            versions.put(id, part.getVersion());
        }
        if (!versions.keySet().equals(info.getIdToPartitionCommitInfo().keySet())) {
            return null;
        }
        return new TStagedChangelogPublish().setPlan(plan).setEventTso(eventTso).setVersions(versions);
    }

    ChangelogWritePlan.Probe probe(long txnId, ChangelogSwitchInfo job) {
        if (!stagedAttached || stagedReports == null || stagedReports.isEmpty()
                || job.getState() != ChangelogSwitchInfo.State.PREPARED || !stagedPlan.matches(txnId, job)
                || !job.getPlacement().getPairs().entrySet().containsAll(stagedReports.entrySet())) {
            return null;
        }
        return new ChangelogWritePlan.Probe(stagedPlan, stagedReports);
    }

    private void bindPlan(ChangelogWritePlan plan) {
        if (plan != null && plan.boundTo(tableId, indexSchemaVersions)) {
            stagedPlan = plan;
        } else if (plan != null && plan.legacyObservation()) {
            observedPlan = plan;
        }
    }

    ChangelogWritePlan getChangelogWritePlan() {
        return stagedPlan == null ? observedPlan : stagedPlan;
    }

    boolean hasStagedAttachment() {
        return stagedAttached;
    }

    /** Only a prepared, full-row sink can carry a candidate. Never add it to live index routing. */
    public TxnWriteSchemaSnapshot attachStagedWrite(TOlapTableSchemaParam schema, long txnId, OlapTable table) {
        if (stagedPlan == null || partialUpdate || !changelogMappings.isEmpty() || table.hasChangelog()) {
            return this;
        }
        ChangelogSwitchInfo job = ChangelogWritePlan.writeIntent(table);
        if (job != null && job.getState() == ChangelogSwitchInfo.State.PREPARED
                && job.getDbId() == schema.getDbId() && job.getTableId() == schema.getTableId()
                && job.getSchemaVersion() == schema.getVersion() && table.getId() == tableId
                && job.getPlacement() != null && table.getBaseIndexId() == job.getPlacement().getSourceIndexId()
                && stagedPlan.matches(txnId, job)) {
            schema.setStagedChangelogWrite(stagedPlan.toThrift());
            TxnWriteSchemaSnapshot attached = forRegistration(stagedPlan);
            attached.stagedAttached = true;
            return attached;
        }
        return this;
    }

    public long getTableId() {
        return tableId;
    }

    public Set<Long> getIndexIds() {
        return indexSchemaVersions.keySet();
    }

    public Map<Long, Integer> getIndexSchemaVersions() {
        return indexSchemaVersions;
    }

    public Map<Long, ChangelogWriteMapping> getChangelogMappings() {
        return changelogMappings;
    }

    public boolean isPartialUpdate() {
        return partialUpdate;
    }

    PartialUpdateSchema getPartialSchema() {
        return partialSchema;
    }

    @Override
    public void gsonPostProcess() throws IOException {
        indexSchemaVersions = ImmutableMap.copyOf(indexSchemaVersions);
        changelogMappings = ImmutableMap.copyOf(changelogMappings);
        if (stagedPlan != null && !stagedPlan.boundTo(tableId, indexSchemaVersions)) {
            stagedPlan = null;
        }
        if (stagedPlan == null || partialUpdate || !changelogMappings.isEmpty()) {
            stagedAttached = false;
        }
        if (!stagedAttached) {
            stagedReports = null;
        } else if (stagedReports != null) {
            stagedReports = Map.copyOf(stagedReports);
        }
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof TxnWriteSchemaSnapshot)) {
            return false;
        }
        TxnWriteSchemaSnapshot snapshot = (TxnWriteSchemaSnapshot) other;
        return tableId == snapshot.tableId && partialUpdate == snapshot.partialUpdate
                && indexSchemaVersions.equals(snapshot.indexSchemaVersions)
                && changelogMappings.equals(snapshot.changelogMappings);
    }

    @Override
    public int hashCode() {
        return Objects.hash(tableId, indexSchemaVersions, changelogMappings, partialUpdate);
    }
}

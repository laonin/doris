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
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.ColumnToThrift;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.LocalReplica;
import org.apache.doris.catalog.LocalTablet;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.TabletBinlogConfig;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.nereids.trees.plans.commands.info.ColumnDefinition;
import org.apache.doris.nereids.trees.plans.commands.info.CreateTableInfo;
import org.apache.doris.persist.ChangelogSwitchInfo;
import org.apache.doris.persist.ChangelogSwitchInfo.ActivationDecision;
import org.apache.doris.persist.ChangelogSwitchInfo.Placement;
import org.apache.doris.persist.ChangelogSwitchInfo.ReplicaPair;
import org.apache.doris.persist.EditLog;
import org.apache.doris.thrift.TChangelogDeriveRequest;
import org.apache.doris.thrift.TChangelogDeriveResult;
import org.apache.doris.thrift.TChangelogInspectRequest;
import org.apache.doris.thrift.TChangelogInspectResult;
import org.apache.doris.thrift.TChangelogPairAction;
import org.apache.doris.thrift.TChangelogPairRequest;
import org.apache.doris.thrift.TCreateTabletReq;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TTabletRole;
import org.apache.doris.thrift.TTabletSchema;
import org.apache.doris.transaction.ChangelogWriteMapping;
import org.apache.doris.transaction.ChangelogWritePlan.CommitCheck;

import org.apache.thrift.TDeserializer;
import org.apache.thrift.TException;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TCompactProtocol;

import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

/** Detached metadata only. Preparing a schema does not install an index or schedule historical row copies. */
public final class ChangelogStagedSchema {
    private final long tableId;
    private final int baseSchemaHash;
    private final long sourceIndexId;
    private final ChangelogWriteMapping writeMapping;
    private final ChangelogConfig target;
    private final List<Column> baseSchema;
    private final MaterializedIndexMeta changelogIndex;
    private final Map<Long, Long> partitionVersions;

    // Captured under a read lock. Only the copied original columns feed the companion;
    // the additional hidden columns belong to the staged base alone.
    record Snapshot(long tableId, long baseIndexId, int baseHash, int baseVersion,
            OlapTable.ChangelogIndexSource source, long indexId, int schemaHash, ChangelogConfig target,
            List<Column> columns, int originalCount, Map<Long, Long> versions) {
        ChangelogStagedSchema build() throws AnalysisException {
            MaterializedIndexMeta meta = source.build(indexId, Math.incrementExact(baseVersion), schemaHash,
                    columns.subList(0, originalCount));
            return new ChangelogStagedSchema(this, meta);
        }
    }

    private ChangelogStagedSchema(Snapshot snapshot, MaterializedIndexMeta changelogIndex) throws AnalysisException {
        this.tableId = snapshot.tableId();
        this.sourceIndexId = snapshot.baseIndexId();
        this.baseSchemaHash = snapshot.baseHash();
        this.target = new ChangelogConfig(snapshot.target());
        this.baseSchema = List.copyOf(snapshot.columns());
        // Freeze once per descriptor. No writer should reconstruct a placement
        // or resolve column names against a possibly newer schema at commit.
        try {
            this.writeMapping = ChangelogWriteMapping.fromColumns(baseSchema,
                    changelogIndex.getSchema(true), target.getNeedHistoricalValue());
        } catch (IllegalArgumentException | IllegalStateException e) {
            throw new AnalysisException("Cannot bind staged changelog columns", e);
        }
        this.changelogIndex = changelogIndex;
        this.partitionVersions = Map.copyOf(snapshot.versions());
    }

    // Only the preparation code in this package can associate an ordered journal slot
    // with its checked decision. A caller holding just an image cannot install it live.
    public static final class WriteOrder {
        private final ActivationDecision decision;
        private final ChangelogPreparation.ActivationProof proof;
        private final EditLog.ActivationSlot slot;
        private final BooleanSupplier canAccept;

        WriteOrder(ActivationDecision decision, ChangelogPreparation.ActivationProof proof,
                EditLog.ActivationSlot slot, BooleanSupplier canAccept) {
            this.decision = decision;
            this.proof = proof;
            this.slot = slot;
            this.canAccept = canAccept;
        }

        // A hint for abandoning expensive checks. Only tryAccept can claim the slot.
        public boolean isPending() {
            return slot.isPending();
        }

        public boolean matches(ActivationDecision expected) {
            return expected == decision;
        }

        public EditLog.ActivationReceipt receipt() {
            return slot.receipt();
        }

        public EditLog.EditLogItem tryAccept() {
            return isPending() && canAccept.getAsBoolean() && proof.stillOrderedFor(decision.getPrepared())
                    ? slot.accept() : null;
        }
    }

    // Caller holds the table read lock and supplies stable ids and hashes for this job.
    // A null result asks the initiator to drop the lock and retry the whole snapshot.
    static ChangelogStagedSchema prepare(OlapTable table, ChangelogAlterPlan plan, long indexId, int schemaHash)
            throws AnalysisException {
        Snapshot snapshot = capture(table, plan, indexId, schemaHash);
        return snapshot == null ? null : snapshot.build();
    }

    static Snapshot capture(OlapTable table, ChangelogAlterPlan plan, long indexId, int schemaHash)
            throws AnalysisException {
        if (plan.getKind() != ChangelogAlterPlan.Kind.ENABLE) {
            throw new AnalysisException("Expected an enable plan");
        }
        return capture(table, plan.getTarget(), indexId, schemaHash, null, true);
    }

    // A new leader must use the original start versions even if writes have
    // advanced the base. Rebuild hidden columns and compare all stored requests.
    static ChangelogStagedSchema restore(OlapTable table, ChangelogSwitchInfo job) throws AnalysisException {
        ChangelogStagedSchema staged = restoreDescriptor(table, job);
        staged.verifyPlacement(table, job);
        return staged;
    }

    public static ChangelogStagedSchema restoreDescriptor(OlapTable table, ChangelogSwitchInfo job)
            throws AnalysisException {
        int hash = frozenSchemaHash(job);
        ChangelogStagedSchema staged = capture(table, job.getTarget(), job.getPlacement().getIndexId(),
                hash, job.getPartitionVersions(), false).build();
        staged.verifySource(table, job);
        return staged;
    }

    private static int frozenSchemaHash(ChangelogSwitchInfo job) throws AnalysisException {
        Placement saved = job.getPlacement();
        if (saved == null || saved.getPairs().isEmpty() || !job.isPreparing()) {
            throw new AnalysisException("No changelog preparation to resume");
        }
        long first = saved.getPairs().keySet().iterator().next();
        return readCompanion(job, first).getTabletSchema().getSchemaHash();
    }

    // Only a live worker may abandon this sample. Durable replay above must always
    // reconstruct the complete descriptor, even if the table lock has waiters.
    static ChangelogStagedSchema resumeDescriptor(OlapTable table, ChangelogSwitchInfo job)
            throws AnalysisException {
        int hash = frozenSchemaHash(job);
        if (!table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
            return null;
        }
        Snapshot snapshot;
        try {
            if (table.getChangelogSwitchIntent() != job) {
                return null;
            }
            snapshot = capture(table, job.getTarget(), job.getPlacement().getIndexId(),
                    hash, job.getPartitionVersions(), true);
        } finally {
            table.readUnlock();
        }
        if (snapshot == null) {
            return null;
        }
        ChangelogStagedSchema staged = snapshot.build();
        staged.verifyFrozenVersions(job);
        return staged;
    }

    private static Snapshot capture(OlapTable table, ChangelogConfig config, long indexId,
            int schemaHash, Map<Long, Long> frozen, boolean yieldToWriters) throws AnalysisException {
        if (!config.isEnable() || table.hasChangelog() || indexId <= 0
                || table.getIndexIdToMeta(true).containsKey(indexId)) {
            throw new AnalysisException("Expected a new changelog index on a disabled table");
        }
        List<Column> columns = new ArrayList<>();
        Set<Integer> ids = new HashSet<>();
        int maxId = table.getBaseIndexMeta().getMaxColUniqueId();
        for (Column column : table.getBaseSchema(true)) {
            if (yieldToWriters && table.hasChangelogLockWaiters()) {
                return null;
            }
            int id = column.getUniqueId();
            if (id < 0 || !ids.add(id)) {
                throw new AnalysisException("Missing or duplicate base column id: " + column.getName());
            }
            maxId = Math.max(maxId, id);
            columns.add(new Column(column));
        }
        int originalCount = columns.size();
        List<ColumnDefinition> additions = new ArrayList<>();
        CreateTableInfo.addChangelogHiddenColumns(additions, table.getKeysType(),
                table.getEnableUniqueKeyMergeOnWrite(), config);
        for (ColumnDefinition definition : additions) {
            if (yieldToWriters && table.hasChangelogLockWaiters()) {
                return null;
            }
            Column hidden = definition.translateToCatalogStyle();
            Column existing = columns.stream().filter(c -> c.getName().equalsIgnoreCase(hidden.getName()))
                    .findFirst().orElse(null);
            if (existing != null) {
                if (!existing.getType().equals(hidden.getType()) || existing.isKey()
                        || existing.isAllowNull() != hidden.isAllowNull()
                        || !(existing.isCommitTsoColumn() || existing.isRowLsnColumn())) {
                    throw new AnalysisException("Incompatible hidden column: " + existing.getName());
                }
                continue;
            }
            maxId = Math.incrementExact(maxId);
            hidden.setUniqueId(maxId);
            columns.add(hidden);
        }
        Map<Long, Long> versions = new HashMap<>();
        for (Partition partition : table.getPartitions()) {
            if (yieldToWriters && table.hasChangelogLockWaiters()) {
                return null;
            }
            if (partition.getState() != Partition.PartitionState.NORMAL) {
                throw new AnalysisException("Partition is not ready: " + partition.getId());
            }
            long start = frozen == null ? partition.getVisibleVersion() : frozen.getOrDefault(partition.getId(), -1L);
            if (start < 1 || start == Long.MAX_VALUE || start > partition.getVisibleVersion()
                    || versions.put(partition.getId(), start) != null) {
                throw new AnalysisException("Invalid changelog start version for partition " + partition.getId());
            }
        }
        if (yieldToWriters && table.hasChangelogLockWaiters()) {
            return null;
        }
        return new Snapshot(table.getId(), table.getBaseIndexId(), table.getBaseIndexMeta().getSchemaHash(),
                table.getBaseSchemaVersion(), table.captureChangelogIndexSource(config), indexId, schemaHash,
                config, columns, originalCount, versions);
    }

    // Under the table read lock. Use the frozen partition version even when the
    // base has advanced. The companion starts empty, without an ALTER backfill.
    TChangelogPairRequest prepareReplica(OlapTable table, ChangelogSwitchInfo job, long partitionId,
            long baseTabletId, long backendId, long companionId, long replicaId) throws AnalysisException {
        if (job.getState() != ChangelogSwitchInfo.State.PREPARING) {
            throw new AnalysisException("Changelog preparation is no longer dispatchable");
        }
        verifySource(table, job);
        return createRequest(table, job, partitionId, baseTabletId, backendId, companionId, replicaId, false,
                tabletSchema());
    }

    private TTabletSchema tabletSchema() {
        TTabletSchema schema = new TTabletSchema();
        schema.setSchemaHash(changelogIndex.getSchemaHash());
        schema.setShortKeyColumnCount(changelogIndex.getShortKeyColumnCount());
        schema.setKeysType(changelogIndex.getKeysType().toThrift());
        schema.setStorageType(changelogIndex.getStorageType());
        for (Column column : changelogIndex.getSchema()) {
            schema.addToColumns(ColumnToThrift.toThrift(column));
        }
        return schema;
    }

    private TChangelogPairRequest createRequest(OlapTable table, ChangelogSwitchInfo job, long partitionId,
            long baseTabletId, long backendId, long companionId, long replicaId, boolean replay,
            TTabletSchema schema) throws AnalysisException {
        Long start = partitionVersions.get(partitionId);
        Partition partition = table.getPartition(partitionId);
        if (start == null || start < 1 || start == Long.MAX_VALUE || partition == null
                || partition.getVisibleVersion() < start
                || partition.getState() != Partition.PartitionState.NORMAL
                || companionId <= 0 || companionId == baseTabletId || replicaId <= 0 || backendId <= 0) {
            throw new AnalysisException("Invalid changelog preparation for partition " + partitionId);
        }
        Tablet base = partition.getBaseIndex().getTablet(baseTabletId);
        Replica replica = base == null ? null : base.getReplicaByBackendId(backendId);
        long path = verifiedReplicaPath(replica, start, replicaId, replay);
        TCreateTabletReq create = new TCreateTabletReq(companionId, schema);
        create.setTableId(tableId);
        create.setPartitionId(partitionId);
        create.setReplicaId(replicaId);
        create.setBaseTabletId(baseTabletId);
        create.setBaseSchemaHash(baseSchemaHash);
        create.setVersion(start);
        create.setTabletRole(TTabletRole.TABLET_ROLE_CHANGELOG);
        create.setStorageFormat(table.getStorageFormat());
        create.setInvertedIndexFileStorageFormat(table.getInvertedIndexFileStorageFormatForPartition(partitionId));
        create.setCompressionType(table.getCompressionType());
        create.setCompactionPolicy(PropertyAnalyzer.CHANGELOG_COMPACTION_POLICY);
        create.setBinlogConfig(TabletBinlogConfig.of(table.getBinlogConfig(), target).toThrift());
        TChangelogPairRequest request = new TChangelogPairRequest();
        request.setAction(TChangelogPairAction.PREPARE);
        request.setJobId(job.getJobId());
        request.setPeriodId(job.getTargetPeriodId());
        request.setBaseReplicaId(replica.getId());
        request.setPathHash(path);
        request.setCompanion(create);
        return request;
    }

    private void verifySource(OlapTable table, ChangelogSwitchInfo job) throws AnalysisException {
        verifyFrozenVersions(job);
        verifyTableSource(table, job);
    }

    // Both maps are immutable. Live scans compare them once before locking the
    // table, then validate the mutable catalog against the same intent under lock.
    private void verifyFrozenVersions(ChangelogSwitchInfo job) throws AnalysisException {
        if (!partitionVersions.equals(job.getPartitionVersions())) {
            throw new AnalysisException("Staged schema does not match the changelog preparation");
        }
    }

    void verifyTableSource(OlapTable table, ChangelogSwitchInfo job) throws AnalysisException {
        Placement saved = job.getPlacement();
        if (!job.isPreparing() || job.getTableId() != tableId
                || table.getBaseIndexId() != sourceIndexId
                || (saved != null && saved.getSourceIndexId() != sourceIndexId)
                || table.hasChangelog() || table.getIndexIdToMeta(true).containsKey(changelogIndex.getIndexId())
                || table.getId() != tableId || !target.equals(job.getTarget())
                || !job.matchesSource(table.getChangelogPeriodId(), table.getBaseSchemaVersion(),
                        table.getChangelogConfig())
                || table.getBaseSchemaVersion() != changelogIndex.getSchemaVersion() - 1
                || table.getBaseIndexMeta().getSchemaHash() != baseSchemaHash) {
            throw new AnalysisException("Staged schema does not match the changelog preparation");
        }
    }

    private boolean pendingReport(Replica replica, ReplicaPair saved) {
        long path = replica.getPathHash();
        return (path == -1 || replica.getSchemaHash() == -1)
                && (path == -1 || path == saved.getPathHash())
                && replicaReady(replica, partitionVersions.get(saved.getPartitionId()), saved.getReplicaId(),
                        true, path);
    }

    private long verifiedReplicaPath(Replica replica, long start, long replicaId, boolean replay)
            throws AnalysisException {
        // Reports can update the path independently of the table lock. Freeze the value checked here.
        long path = replica == null ? -1 : replica.getPathHash();
        if (!replicaReady(replica, start, replicaId, replay, path)) {
            throw new AnalysisException("Base replica is not ready for changelog preparation");
        }
        return path;
    }

    private boolean replicaReady(Replica replica, long start, long replicaId, boolean replay, long path) {
        return replica != null && replica.getId() > 0 && replica.getId() != replicaId
                // DiskInfo.hasPathHash() rejects zero. A frozen zero could never receive CANCEL.
                && (replay || (path != -1 && path != 0))
                && replica.getState() == Replica.ReplicaState.NORMAL && replica.getVersion() >= start
                && (replica.getSchemaHash() == baseSchemaHash || (replay && replica.getSchemaHash() == -1))
                && !replica.isBad() && replica.getLastFailedVersion() <= 0;
    }

    // The last rolling scan precedes serialization. A local replica can move without advancing
    // any partition version or the transaction generation. Do not repeat RPCs or build Thrift
    // templates in the commit section. Abandon the observation if another writer arrives.
    boolean matchesActivationPlacement(OlapTable table, ChangelogSwitchInfo job,
            Map<Long, ReplicaPair> unverified) throws AnalysisException {
        return matchesActivationPlacement(table, job, unverified, () -> true);
    }

    boolean matchesActivationPlacement(OlapTable table, ChangelogSwitchInfo job,
            Map<Long, ReplicaPair> unverified, BooleanSupplier pending) throws AnalysisException {
        if (!table.isWriteLockHeldByCurrentThread() || table.hasChangelogLockWaiters()
                || table.getState() != OlapTable.OlapTableState.NORMAL || !table.getAllTempPartitions().isEmpty()
                || table.getChangelogSwitchIntent() != job || table.getBaseIndexId() != sourceIndexId
                || table.getPartitions().size() != partitionVersions.size()) {
            return false;
        }
        verifyTableSource(table, job);
        Map<Long, Long> starts = job.getPartitionVersions();
        if (starts.size() != partitionVersions.size()) {
            return false;
        }
        // Fold the version check into the final placement scan. A writer can
        // arrive even while checking the first version of a large table.
        for (var part : partitionVersions.entrySet()) {
            long id = part.getKey();
            if (!pending.getAsBoolean() || table.hasChangelogLockWaiters()
                    || !part.getValue().equals(starts.get(id))
                    || table.hasChangelogLockWaiters()) {
                return false;
            }
            Partition partition = table.getPartition(id);
            if (partition == null || partition.getIndex(changelogIndex.getIndexId()) != null
                    || partition.getBaseIndex().getState() != MaterializedIndex.IndexState.NORMAL
                    || partition.getBaseIndex().getId() != sourceIndexId) {
                return false;
            }
            int expected = table.getPartitionInfo().getReplicaAllocation(id).getTotalReplicaNum();
            List<Tablet> tablets = partition.getBaseIndex().getTablets();
            if (expected <= 0 || tablets.isEmpty()
                    || tablets.size() != partition.getDistributionInfo().getBucketNum()) {
                return false;
            }
            for (Tablet tablet : tablets) {
                // Writers resolve a bucket by ID. A restore can reuse the object and its replicas
                // while the base index still maps the old ID. Never install against that split.
                if (!pending.getAsBoolean() || table.hasChangelogLockWaiters()
                        || partition.getBaseIndex().getTablet(tablet.getId()) != tablet
                        || tablet.hasChangelogTabletId() || tablet.hasChangelogBaseTabletId()) {
                    return false;
                }
                List<Replica> replicas = tablet.getReplicas();
                if (replicas.size() != expected) {
                    return false;
                }
                for (Replica replica : replicas) {
                    ReplicaPair saved = unverified.remove(replica.getId());
                    if (saved == null || saved.getPartitionId() != id || saved.getBaseTabletId() != tablet.getId()
                            || saved.getBackendId() != replica.getBackendIdWithoutException()
                            || saved.getPathHash() != replica.getPathHash()
                            || !replicaReady(replica, part.getValue(), saved.getReplicaId(), false,
                                    saved.getPathHash())) {
                        return false;
                    }
                }
            }
        }
        return unverified.isEmpty() && pending.getAsBoolean() && !table.hasChangelogLockWaiters();
    }

    // The supplied ids must be reserved before acquiring the table lock.
    // No network calls, edit log waits or id allocation under the lock.
    // A null result discards the entire scan. The caller must rewind the private ID range
    // before retrying. No partial mapping has been journaled or sent to a backend.
    ChangelogSwitchInfo freezePlacement(OlapTable table, ChangelogSwitchInfo job, LongSupplier reservedIds)
            throws AnalysisException {
        return freezePlacement(table, job, reservedIds, () -> false);
    }

    ChangelogSwitchInfo freezePlacement(OlapTable table, ChangelogSwitchInfo job, LongSupplier reservedIds,
            BooleanSupplier retryPartition) throws AnalysisException {
        if (job.getPlacement() != null || reservedIds == null) {
            throw new AnalysisException("Cannot replace frozen changelog placement");
        }
        Placement frozen = scanPlacement(table, job, reservedIds, null, null, false, retryPartition);
        return frozen == null ? null : job.withPlacement(frozen);
    }

    void verifyPlacement(OlapTable table, ChangelogSwitchInfo job) throws AnalysisException {
        if (job.getPlacement() == null || !job.getPlacement().equals(capture(table, job))) {
            throw new AnalysisException("Changelog placement changed since preparation");
        }
    }

    private Placement capture(OlapTable table, ChangelogSwitchInfo job)
            throws AnalysisException {
        if (table.getState() != OlapTable.OlapTableState.NORMAL || !table.getAllTempPartitions().isEmpty()
                || partitionVersions.isEmpty() || table.getPartitions().size() != partitionVersions.size()) {
            throw new AnalysisException("Unexpected changelog partition layout");
        }
        verifySource(table, job);
        PlacementScan scan = new PlacementScan();
        for (long partitionId : partitionVersions.keySet()) {
            TCreateTabletReq template = capturePartition(table, job, partitionId, null, scan, null, false);
            scan.templates.put(partitionId, encodeTemplate(template));
        }
        return scan.finish();
    }

    private final class PlacementScan {
        // Only the staged columns are common to every partition. Convert them once before
        // the rolling scan acquires any table lock. Each request is serialized separately.
        private final TTabletSchema schema = tabletSchema();
        private final Map<Long, String> templates = new HashMap<>();
        private final Map<Long, ReplicaPair> pairs = new HashMap<>();
        private final Set<Long> ids = new HashSet<>();

        private final boolean replay;

        PlacementScan() {
            this(false);
        }

        PlacementScan(boolean replay) {
            this.replay = replay;
            ids.add(changelogIndex.getIndexId());
        }

        Placement finish() {
            return new Placement(changelogIndex.getIndexId(), templates, pairs, sourceIndexId, writeMapping);
        }
    }

    // A rolling observation, never an atomic snapshot for publication. Yield to a queued
    // writer between buckets and do serialization and map comparisons outside the lock.
    boolean checkRollingPlacement(OlapTable table, ChangelogSwitchInfo job) throws AnalysisException {
        return checkRollingPlacement(table, job, () -> false);
    }

    boolean checkRollingPlacement(OlapTable table, ChangelogSwitchInfo job, BooleanSupplier retryPartition)
            throws AnalysisException {
        Placement current = scanPlacement(table, job, null, null, null, false, retryPartition);
        if (current == null) {
            return false;
        }
        if (!job.getPlacement().equals(current)) {
            throw new AnalysisException("Changelog placement changed during scan");
        }
        return true;
    }

    // Build the exact partition indexes needed for replay. Do not register tablets or
    // mutate the base while the leader can still abandon a rolling observation.
    Map<Long, MaterializedIndex> buildCompanions(OlapTable table, ChangelogSwitchInfo job,
            ActivationDecision decision) throws AnalysisException {
        return buildCompanions(table, job, decision, false);
    }

    // Only reapply a recorded decision to a catalog image. Local replica path and
    // schema hashes are transient. A known mismatch still vetoes reconstruction.
    public Map<Long, MaterializedIndex> replayCompanions(OlapTable table, ChangelogSwitchInfo job,
            ActivationDecision decision) throws AnalysisException {
        if (!table.isWriteLockHeldByCurrentThread()) {
            throw new AnalysisException("Catalog replay requires the table write lock");
        }
        return buildCompanions(table, job, decision, true);
    }

    private Map<Long, MaterializedIndex> buildCompanions(OlapTable table, ChangelogSwitchInfo job,
            ActivationDecision decision, boolean replay) throws AnalysisException {
        if (decision == null || !decision.confirms(job)) {
            throw new AnalysisException("Unrelated changelog activation");
        }
        Map<Long, List<Long>> buckets = new HashMap<>();
        Placement current = scanPlacement(table, job, null, decision.getCommitted(), buckets, replay,
                () -> false);
        if (current == null || !job.getPlacement().equals(current)) {
            throw new AnalysisException("Changelog placement or version changed before activation");
        }
        // Placement is keyed by replica, not by bucket. Iterating it directly would
        // scramble bucket order across FEs and duplicate multi-replica tablets.
        Map<Long, LocalTablet> tablets = new HashMap<>();
        int hash = changelogIndex.getSchemaHash();
        for (var entry : current.getPairs().entrySet()) {
            ReplicaPair pair = entry.getValue();
            LocalTablet tablet = tablets.computeIfAbsent(pair.getBaseTabletId(), id -> {
                LocalTablet companion = new LocalTablet(pair.getCompanionId());
                companion.setChangelogBaseTabletId(id);
                return companion;
            });
            long covered = decision.getContinuousThrough().get(entry.getKey());
            LocalReplica replica = new LocalReplica(pair.getReplicaId(), pair.getBackendId(),
                    Replica.ReplicaState.NORMAL, covered, hash);
            replica.setPathHash(pair.getPathHash());
            if (!replay) {
                replica.expectFirstCompanionReport(pair.getBaseTabletId(), entry.getKey());
            }
            tablet.addReplica(replica, true);
        }
        Map<Long, MaterializedIndex> result = new HashMap<>();
        for (var entry : buckets.entrySet()) {
            MaterializedIndex index = new MaterializedIndex(changelogIndex.getIndexId(),
                    MaterializedIndex.IndexState.NORMAL);
            index.setIsChangelog(true);
            List<Tablet> ordered = new ArrayList<>(entry.getValue().size());
            for (long id : entry.getValue()) {
                Tablet next = tablets.remove(id);
                if (next == null) {
                    throw new AnalysisException("Missing changelog companion for bucket " + id);
                }
                ordered.add(next);
            }
            index.appendTablets(ordered);
            result.put(entry.getKey(), index);
        }
        if (!tablets.isEmpty() || !result.keySet().equals(decision.getCommitted().keySet())) {
            throw new AnalysisException("Incomplete changelog catalog");
        }
        return Map.copyOf(result);
    }

    private Placement scanPlacement(OlapTable table, ChangelogSwitchInfo job, LongSupplier reservedIds,
            Map<Long, Long> committed, Map<Long, List<Long>> buckets, boolean replay, BooleanSupplier retryPartition)
            throws AnalysisException {
        if (partitionVersions.isEmpty()) {
            throw new AnalysisException("No changelog partitions to scan");
        }
        verifyFrozenVersions(job);
        PlacementScan scan = new PlacementScan(replay);
        for (long partitionId : partitionVersions.keySet()) {
            TCreateTabletReq template;
            // An initial lock miss has consumed no ids or buckets in this partition.
            // Only a draft or private catch-up scan can retry before reading this partition.
            // A partial bucket, dispatch or activation still requires a fresh observation.
            while (!table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
                if (!retryPartition.getAsBoolean()) {
                    return null;
                }
            }
            try {
                ChangelogSwitchInfo current = table.getChangelogSwitchIntent();
                boolean conflict = reservedIds == null ? current != job : current != null && !current.isReleased();
                if (conflict || table.hasPendingChangelogIntent() || table.isDropped) {
                    if (reservedIds != null) {
                        throw new AnalysisException("Changelog placement superseded before reservation");
                    }
                    return null;
                }
                if (table.getState() != OlapTable.OlapTableState.NORMAL || !table.getAllTempPartitions().isEmpty()
                        || table.getPartitions().size() != partitionVersions.size()
                        || !job.matchesSource(table.getChangelogPeriodId(), table.getBaseSchemaVersion(),
                                table.getChangelogConfig())) {
                    throw new AnalysisException("Changed base table during changelog placement scan");
                }
                if (scan.templates.isEmpty() || scan.templates.size() + 1 == partitionVersions.size()) {
                    verifyTableSource(table, job);
                }
                List<Long> order = buckets == null ? null : new ArrayList<>();
                template = capturePartition(table, job, partitionId, reservedIds, scan, order, !replay);
                // A private reservation has no further work under this lock. Hand it back
                // immediately, but keep the completed partition. An interrupted bucket still
                // discards the entire draft. Dispatch rechecks all placements independently.
                if (template == null || (reservedIds == null && !replay && table.hasChangelogLockWaiters())) {
                    return null;
                }
                if (committed != null) {
                    Partition partition = table.getPartition(partitionId);
                    long expected = committed.get(partitionId);
                    if (partition.getCommittedVersion() != expected || partition.getVisibleVersion() != expected
                            || partition.getIndex(changelogIndex.getIndexId()) != null) {
                        return null;
                    }
                    buckets.put(partitionId, order);
                }
            } finally {
                table.readUnlock();
            }
            scan.templates.put(partitionId, encodeTemplate(template));
        }
        return scan.finish();
    }

    private TCreateTabletReq capturePartition(OlapTable table, ChangelogSwitchInfo job, long partitionId,
            LongSupplier reservedIds, PlacementScan scan, List<Long> order, boolean yieldToWriters)
            throws AnalysisException {
        Set<Long> ids = scan.ids;
        Map<Long, ReplicaPair> pairs = scan.pairs;
        TCreateTabletReq template = null;
        Partition partition = table.getPartition(partitionId);
        if (partition == null || partition.getBaseIndex().getState() != MaterializedIndex.IndexState.NORMAL
                || table.getBaseIndexId() != sourceIndexId || partition.getBaseIndex().getId() != sourceIndexId) {
            throw new AnalysisException("Missing or changed base index for partition " + partitionId);
        }
        List<Tablet> tablets = partition.getBaseIndex().getTablets();
        int expected = table.getPartitionInfo().getReplicaAllocation(partitionId).getTotalReplicaNum();
        if (expected <= 0 || tablets.isEmpty()
                || tablets.size() != partition.getDistributionInfo().getBucketNum()) {
            throw new AnalysisException("Incomplete changelog buckets for partition " + partitionId);
        }
        for (Tablet base : tablets) {
            // A wide partition can monopolize the read lock even with one lock per partition.
            // Replay must finish an accepted decision. Only a rolling draft can be abandoned.
            if (yieldToWriters && table.hasChangelogLockWaiters()) {
                return null;
            }
            if (order != null) {
                order.add(base.getId());
            }
            List<Replica> replicas = base.getReplicas();
            if (base.hasChangelogTabletId() || base.hasChangelogBaseTabletId() || !ids.add(base.getId())
                    || base.getId() <= 0 || replicas.size() != expected) {
                throw new AnalysisException("Unexpected pairing or replica count for tablet " + base.getId());
            }
            Set<Long> backends = new HashSet<>();
            long companion = 0;
            for (Replica replica : replicas) {
                long be = replica.getBackendIdWithoutException();
                long replicaId;
                if (reservedIds == null) {
                    ReplicaPair saved = job.getPlacement().getPairs().get(replica.getId());
                    if (saved == null) {
                        throw new AnalysisException("Unknown base replica " + replica.getId());
                    }
                    if (companion == 0) {
                        companion = saved.getCompanionId();
                    }
                    replicaId = saved.getReplicaId();
                    // Local replicas lose report-only fields on FE replay. A missing
                    // value cannot prove a move or authorize a request to the old disk.
                    // Defer this live pass and recapture every partition after the report.
                    if (yieldToWriters && !scan.replay && job.getState() == ChangelogSwitchInfo.State.PREPARED
                            && saved.getPartitionId() == partitionId && saved.getBaseTabletId() == base.getId()
                            && saved.getBackendId() == be && pendingReport(replica, saved)) {
                        return null;
                    }
                } else {
                    if (companion == 0) {
                        companion = reservedIds.getAsLong();
                    }
                    replicaId = reservedIds.getAsLong();
                }
                if (be <= 0 || companion <= 0 || replicaId <= 0 || !backends.add(be)
                        || !ids.add(replica.getId()) || !ids.add(replicaId)) {
                    throw new AnalysisException("Invalid backend or replica for tablet " + base.getId());
                }
                long path = verifiedReplicaPath(replica, partitionVersions.get(partitionId), replicaId, scan.replay);
                if (scan.replay && path == -1) {
                    path = job.getPlacement().getPairs().get(replica.getId()).getPathHash();
                }
                pairs.put(replica.getId(), new ReplicaPair(partitionId, base.getId(), be,
                        path, companion, replicaId));
                if (template == null) {
                    TChangelogPairRequest op = createRequest(table, job, partitionId, base.getId(), be,
                            companion, replicaId, scan.replay, scan.schema);
                    if (op.getBaseReplicaId() != replica.getId()) {
                        throw new AnalysisException("Base replica changed during placement");
                    }
                    template = op.getCompanion();
                }
            }
            if (!ids.add(companion)) {
                throw new AnalysisException("Duplicate changelog tablet id " + companion);
            }
        }
        return template;
    }

    private static String encodeTemplate(TCreateTabletReq create) throws AnalysisException {
        create.setTabletId(0);
        create.setBaseTabletId(0);
        create.setReplicaId(0);
        try {
            byte[] bytes = new TSerializer(new TCompactProtocol.Factory()).serialize(create);
            return Base64.getEncoder().encodeToString(bytes);
        } catch (TException e) {
            throw new AnalysisException("Cannot persist changelog preparation", e);
        }
    }

    // A cancelled job targets every original replica, including lost PREPARE replies.
    // There is deliberately no PUBLISH path from a preparation intent.
    static TChangelogPairRequest requestFor(ChangelogSwitchInfo job, long baseReplicaId) throws AnalysisException {
        if (job.getState() != ChangelogSwitchInfo.State.PREPARING
                && job.getState() != ChangelogSwitchInfo.State.CANCELLED) {
            throw new AnalysisException("Changelog job does not permit prepare or cancel");
        }
        return pairRequest(job, baseReplicaId, job.getState() == ChangelogSwitchInfo.State.CANCELLED
                ? TChangelogPairAction.CANCEL : TChangelogPairAction.PREPARE);
    }

    static TChangelogPairRequest catchUpRequest(ChangelogSwitchInfo job, long baseReplicaId, long visible)
            throws AnalysisException {
        if (job.getState() != ChangelogSwitchInfo.State.PREPARED || job.getPlacement() == null) {
            throw new AnalysisException("Changelog catch-up requires a prepared placement");
        }
        TChangelogPairRequest request = pairRequest(job, baseReplicaId, TChangelogPairAction.CATCH_UP);
        if (visible <= request.getCompanion().getVersion() || visible == Long.MAX_VALUE) {
            throw new AnalysisException("Invalid changelog catch-up target");
        }
        request.setCatchUpVersion(visible);
        return request;
    }

    private static TChangelogPairRequest pairRequest(ChangelogSwitchInfo job, long baseReplicaId,
            TChangelogPairAction action) throws AnalysisException {
        TCreateTabletReq create = readCompanion(job, baseReplicaId);
        ReplicaPair pair = job.getPlacement().getPairs().get(baseReplicaId);
        TChangelogPairRequest op = new TChangelogPairRequest();
        op.setAction(action);
        op.setJobId(job.getJobId());
        op.setPeriodId(job.getTargetPeriodId());
        op.setBaseReplicaId(baseReplicaId);
        op.setPathHash(pair.getPathHash());
        op.setCompanion(create);
        return op;
    }

    static TCreateTabletReq readCompanion(ChangelogSwitchInfo job, long baseReplicaId)
            throws AnalysisException {
        Placement plan = job.getPlacement();
        ReplicaPair pair = plan == null ? null : plan.getPairs().get(baseReplicaId);
        if (pair == null || job.getTargetPeriodId() <= 0 || plan.getTemplate(pair.getPartitionId()) == null) {
            throw new AnalysisException("No frozen changelog pair for replica " + baseReplicaId);
        }
        TCreateTabletReq create = new TCreateTabletReq();
        try {
            byte[] bytes = Base64.getDecoder().decode(plan.getTemplate(pair.getPartitionId()));
            new TDeserializer(new TCompactProtocol.Factory()).deserialize(create, bytes);
        } catch (TException | IllegalArgumentException e) {
            throw new AnalysisException("Unreadable changelog template", e);
        }
        if (create.getTableId() != job.getTableId() || create.getPartitionId() != pair.getPartitionId()
                || create.getTabletSchema() == null || !create.getTabletSchema().isSetSchemaHash()
                || create.getTabletId() != 0 || create.getBaseTabletId() != 0 || create.getReplicaId() != 0
                || baseReplicaId <= 0 || pair.getPathHash() == -1 || pair.getBackendId() <= 0
                || pair.getBaseTabletId() <= 0 || pair.getCompanionId() <= 0 || pair.getReplicaId() <= 0
                || pair.getBaseTabletId() == pair.getCompanionId() || baseReplicaId == pair.getReplicaId()
                || create.getVersion() != job.getPartitionVersions().getOrDefault(pair.getPartitionId(), -1L)
                || create.getTabletRole() != TTabletRole.TABLET_ROLE_CHANGELOG) {
            throw new AnalysisException("Changelog template does not match preparation");
        }
        create.setTabletId(pair.getCompanionId());
        create.setReplicaId(pair.getReplicaId());
        create.setBaseTabletId(pair.getBaseTabletId());
        return create;
    }

    @FunctionalInterface
    interface PairSender {
        TStatus send(long backendId, TChangelogPairRequest request) throws TException;

        // The RPC sender must correlate callbacks with this exact durable intent.
        default PairSender bind(OlapTable table, ChangelogSwitchInfo job) {
            return this;
        }

        // The returned check must be local and nonblocking: it also runs under the table
        // write lock immediately before enqueue. Only cancel itself may perform an RPC.
        default BooleanSupplier cancel(long backendId, TChangelogPairRequest request) throws TException {
            TStatus status = send(backendId, request);
            boolean accepted = status != null && status.getStatusCode() == TStatusCode.OK;
            return () -> accepted;
        }

        default TChangelogInspectResult inspect(TChangelogInspectRequest request) throws TException {
            throw new TException("No staged source inspection endpoint");
        }

        default TChangelogInspectResult inspectSealed(TChangelogInspectRequest request, CommitCheck writers)
                throws TException {
            return inspect(request);
        }

        default TChangelogDeriveResult derive(TChangelogDeriveRequest request) throws TException {
            throw new TException("No private changelog derivation endpoint");
        }

        // Local senders have no remote process. The RPC sender pins the process and disk for this pass.
        default BooleanSupplier pin(long backendId, long pathHash) throws TException {
            return () -> true;
        }
    }

    static boolean isCurrent(Env env, OlapTable table, ChangelogSwitchInfo job) {
        return matchesIntent(env, table, job, false, () -> false);
    }

    static boolean canCleanup(Env env, OlapTable table, ChangelogSwitchInfo job) {
        return matchesIntent(env, table, job, true, () -> false);
    }

    static boolean isCurrentForCatchUp(Env env, OlapTable table, ChangelogSwitchInfo job,
            BooleanSupplier retryRead) {
        return matchesIntent(env, table, job, false, retryRead);
    }

    private static boolean matchesIntent(Env env, OlapTable table, ChangelogSwitchInfo job, boolean allowRecycled,
            BooleanSupplier retryRead) {
        while (!table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
            if (!retryRead.getAsBoolean()) {
                return false;
            }
        }
        try {
            if (!env.isMaster() || !env.isReady() || table.getId() != job.getTableId()
                    || table.getChangelogSwitchIntent() != job
                    || table.getChangelogPeriodId() != job.getSourcePeriodId()) {
                return false;
            }
            Database db = env.getInternalCatalog().getDbNullable(job.getDbId());
            if (db == null) {
                return allowRecycled && env.getRecycleBin()
                        .getRecycledChangelogTable(job.getDbId(), job.getTableId()) == table;
            }
            if (db.isDropped()) {
                return false;
            }
            Table active = db.getTableNullable(job.getTableId());
            return (active == table && !table.isDropped) || (allowRecycled && active == null
                    && env.getRecycleBin().getRecycledTable(job.getDbId(), job.getTableId()) == table);
        } finally {
            table.readUnlock();
        }
    }

    enum PrepareResult {
        READY, DEFERRED, REJECTED
    }

    record PreparePass(PrepareResult result, ReplicaReceipts receipts) {
        private static final PreparePass DEFERRED = new PreparePass(PrepareResult.DEFERRED, null);
        private static final PreparePass REJECTED = new PreparePass(PrepareResult.REJECTED, null);
    }

    // A busy partition before or after dispatch defers only the preparation.
    // Keep the original intent so that even lost replies reuse the same IDs.
    PreparePass prepareAll(Env env, OlapTable table, ChangelogSwitchInfo job, PairSender sender)
            throws AnalysisException, TException {
        long epoch = env.getEpoch();
        if (job.getState() != ChangelogSwitchInfo.State.PREPARING || !isCurrent(env, table, job)
                || !checkRollingPlacement(table, job)) {
            return PreparePass.DEFERRED;
        }
        sender = sender.bind(table, job);
        List<BooleanSupplier> receipts = new ArrayList<>();
        for (Map.Entry<Long, ReplicaPair> entry : job.getPlacement().getPairs().entrySet()) {
            if (!isCurrent(env, table, job)) {
                return PreparePass.DEFERRED;
            }
            ReplicaPair pair = entry.getValue();
            BooleanSupplier endpoint = sender.pin(pair.getBackendId(), pair.getPathHash());
            if (endpoint == null) {
                return PreparePass.DEFERRED;
            }
            TStatus status = sender.send(pair.getBackendId(), requestFor(job, entry.getKey()));
            if (status == null || status.getStatusCode() != TStatusCode.OK) {
                return PreparePass.REJECTED;
            }
            receipts.add(endpoint);
        }
        // A restart or disk cycle during another reply or client return can leave placement unchanged.
        // Retry the original intent on stale success. An explicit rejection still requires cancellation.
        if (!isCurrent(env, table, job) || !checkRollingPlacement(table, job)
                || !receipts.stream().allMatch(BooleanSupplier::getAsBoolean) || !isCurrent(env, table, job)) {
            return PreparePass.DEFERRED;
        }
        return new PreparePass(PrepareResult.READY, new ReplicaReceipts(table, job, epoch, receipts));
    }

    // Only a complete PREPARE or CANCEL pass may supply the original destinations.
    // Never re-pin the latest backend after encoding a journal record.
    public static final class ReplicaReceipts {
        private final OlapTable table;
        private final ChangelogSwitchInfo previous;
        private final long epoch;
        private final List<BooleanSupplier> receipts;

        private ReplicaReceipts(OlapTable table, ChangelogSwitchInfo previous, long epoch,
                List<BooleanSupplier> receipts) {
            this.table = table;
            this.previous = previous;
            this.epoch = epoch;
            this.receipts = List.copyOf(receipts);
        }

        public ChangelogSwitchInfo next() {
            if (previous.getState() == ChangelogSwitchInfo.State.PREPARING) {
                return previous.preparedForReplicas();
            }
            if (previous.getState() == ChangelogSwitchInfo.State.CANCELLED) {
                return previous.cleaned();
            }
            throw new IllegalStateException("Unexpected changelog replica transition");
        }

        // A reservation hides the installed intent, so check identity just before reserving.
        public boolean matches(OlapTable current) {
            return current == table && table.getChangelogSwitchIntent() == previous
                    && table.getChangelogPeriodId() == previous.getSourcePeriodId();
        }

        // Called under the table write lock. Receipt checks only read local FE metadata.
        public boolean stillCurrent(Env env) {
            // A large placement can take many local checks. Before enqueue we can still
            // drop the reservation and retry with fresh receipts rather than hold up a writer.
            for (BooleanSupplier receipt : receipts) {
                if (table.hasChangelogLockWaiters() || !receipt.getAsBoolean()) {
                    return false;
                }
            }
            // The table lock does not serialize process or disk replacement.
            // Check earlier pins again around the final observation. Never
            // acquire a new pin, perform an RPC or wait behind a writer here.
            for (int i = receipts.size() - 2; i >= 0; i--) {
                if (table.hasChangelogLockWaiters() || !receipts.get(i).getAsBoolean()) {
                    return false;
                }
            }
            return !table.hasChangelogLockWaiters() && env.isMaster() && env.isReady() && env.getEpoch() == epoch;
        }
    }

    // Only called after the CANCELLED journal entry is durable. A timeout is
    // ambiguous, so retry all original destinations on the next pass. The
    // journal transition checks job identity again after the unlocked calls.
    static boolean cleanup(Env env, OlapTable table, ChangelogSwitchInfo job, PairSender sender)
            throws UserException {
        if (job.getState() != ChangelogSwitchInfo.State.CANCELLED || job.getPlacement() == null
                || job.getPlacement().getPairs().isEmpty()) {
            throw new AnalysisException("Missing cancelled changelog placement");
        }
        long epoch = env.getEpoch();
        sender = sender.bind(table, job);
        List<BooleanSupplier> receipts = new ArrayList<>();
        Set<Long> destinationPartitions = new HashSet<>();
        AnalysisException firstFailure = null;
        for (Map.Entry<Long, ReplicaPair> entry : job.getPlacement().getPairs().entrySet()) {
            if (!canCleanup(env, table, job) || env.getEpoch() != epoch) {
                return false;
            }
            TChangelogPairRequest request;
            try {
                request = requestFor(job, entry.getKey());
            } catch (AnalysisException e) {
                // Keep the fence and report the error after attempting the other frozen destinations.
                if (firstFailure == null) {
                    firstFailure = e;
                }
                continue;
            }
            destinationPartitions.add(entry.getValue().getPartitionId());
            try {
                receipts.add(sender.cancel(entry.getValue().getBackendId(), request));
            } catch (RuntimeException e) {
                // Even after remote OK, returning the client can fail before we receive the endpoint check.
                // Do not strand later replicas or allow this pass to release the cancelled placement.
                if (firstFailure == null) {
                    firstFailure = new AnalysisException("Missing changelog cancellation receipt for job "
                            + job.getJobId() + ", base replica " + entry.getKey(), e);
                }
            } catch (TException e) {
                // No receipt. Still attempt the remaining original destinations.
            }
        }
        if (firstFailure != null) {
            throw firstFailure;
        }
        // A replayed placement may still have every template but no pairs for a whole partition.
        // Cancel all known destinations first. Never infer the missing ones from live tablets.
        if (!destinationPartitions.equals(job.getPartitionVersions().keySet())) {
            throw new AnalysisException("Incomplete partition coverage for cancelled job " + job.getJobId());
        }
        // Even a contiguous legacy ID range can be missing its tail. Only the frozen
        // count and distinct original destinations can establish coverage after replay.
        if (!job.hasCompleteCleanupPlacement()) {
            throw new AnalysisException("Incomplete replica coverage for cancelled job " + job.getJobId());
        }
        // The ownership check can wait for the table lock. Recheck every
        // endpoint afterwards so a restart or disk change during that wait invalidates the pass.
        if (receipts.size() != job.getPlacement().getPairs().size()
                || !canCleanup(env, table, job)
                || !receipts.stream().allMatch(BooleanSupplier::getAsBoolean)
                || env.getEpoch() != epoch) {
            return false;
        }
        return env.recordChangelogReplicaResult(new ReplicaReceipts(table, job, epoch, receipts));
    }

    public List<Column> getBaseSchema() {
        return baseSchema;
    }

    public MaterializedIndexMeta getChangelogIndex() {
        return changelogIndex;
    }

    Map<Long, Long> getPartitionVersions() {
        return partitionVersions;
    }
}

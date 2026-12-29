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

package org.apache.doris.catalog;

import org.apache.doris.catalog.stream.StreamReadMode;
import org.apache.doris.changelog.ChangelogUtils;
import org.apache.doris.cloud.catalog.CloudPartition;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.exceptions.AnalysisException;

import com.google.common.base.Preconditions;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * A changelog scan wrapper. Stream reads provide partition estimates for their resolved offset
 * ranges; other changelog reads delegate to the corresponding changelog index statistics.
 * These are approximate scales and can lag writes or retention changes.
 */
public class OlapChangelogTableWrapper extends OlapTableWrapper {

    private final MaterializedIndexMeta changelogIndexMeta;
    private final boolean streamScan;
    private final ScanBinding binding;

    /** Selected by the physical scan, never shared across plans using the same wrapper. */
    public record ScanReplica(long partitionId, Tablet tablet, long backendId, Replica replica, long readVersion,
            long pathHash) {
    }

    /** A base scan. Rows written before activation do not have a commit TSO to filter on. */
    public static final class RecordingSnapshot extends OlapTableWrapper {
        private final ScanBinding snapshotBinding;
        private final Set<Long> partitions;
        private final long end;

        public RecordingSnapshot(OlapTable origin, List<Long> selected, long end) {
            super(origin);
            snapshotBinding = new ScanBinding(origin, false, true);
            if (origin.getKeysType() != KeysType.DUP_KEYS || !snapshotBinding.hasRecordingPeriod()) {
                throw snapshotBinding.staleScan();
            }
            ChangelogUtils.validatePeriodBounds(null, end, snapshotBinding.period, snapshotBinding.start);
            this.partitions = Set.copyOf(selected);
            this.end = end;
        }

        @Override
        public Long getIndexIdByName(String indexName) {
            return originTable.getIndexIdByName(indexName);
        }

        public ScanBinding getScanBinding() {
            return snapshotBinding;
        }

        public long getEndTso(long partition, long index) {
            snapshotBinding.validateLocal();
            if (index != snapshotBinding.baseIndex || !partitions.contains(partition)) {
                throw snapshotBinding.staleScan();
            }
            return end;
        }

        public long getRecordingId() {
            return snapshotBinding.period;
        }

        public long getRecordingStart() {
            return snapshotBinding.start;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof RecordingSnapshot other && super.equals(other)
                    && getRecordingId() == other.getRecordingId() && getRecordingStart() == other.getRecordingStart()
                    && end == other.end && partitions.equals(other.partitions);
        }

        @Override
        public int hashCode() {
            return Objects.hash(super.hashCode(), getRecordingId(), getRecordingStart(), end, partitions);
        }
    }

    /** Shared by changelog scans and the base-table branch of a time-travel or stream snapshot. */
    public static final class ScanBinding {
        private final OlapTable origin;
        private final long tableId;
        private final String database;
        private final String name;
        private final long period;
        private final long start;
        private final long baseIndex;
        private final long companionId;
        private final boolean baseSnapshot;
        private final int scanSchemaHash;
        private final ChangelogConfig retention;
        private final String expiredThrough;

        public ScanBinding(OlapTable origin) {
            this(origin, false);
        }

        private ScanBinding(OlapTable origin, boolean readsChangelog) {
            this(origin, readsChangelog, false);
        }

        private ScanBinding(OlapTable origin, boolean readsChangelog, boolean baseSnapshot) {
            ChangelogUtils.validateReadPeriod(origin);
            this.baseSnapshot = baseSnapshot;
            this.origin = origin;
            tableId = origin.getId();
            database = origin.getQualifiedDbName();
            name = origin.getName();
            period = origin.getChangelogPeriodId();
            start = origin.getChangelogPeriodStartTso();
            // A shorter TTL can delete history before dispatch. Restoring the old TTL
            // cannot restore those rows, so retain the policy generation as well.
            retention = readsChangelog && period > 0 ? new ChangelogConfig(origin.getChangelogConfig()) : null;
            // All recorded periods require a positive TTL. A missing cutoff in a
            // restored image cannot turn a stream or an unbounded scan into a full history.
            if (retention != null && !retention.isTtlEnabled()) {
                throw new AnalysisException("Cannot verify changelog retention without positive changelog.ttl_seconds"
                        + " for period_id=" + period);
            }
            expiredThrough = storedCutoff();
            baseIndex = origin.getBaseIndexId();
            MaterializedIndexMeta meta = origin.getChangelogIndexMeta();
            if (meta == null) {
                throw staleScan();
            }
            companionId = meta.getIndexId();
            scanSchemaHash = baseSnapshot ? origin.getSchemaHashByIndexId(baseIndex) : meta.getSchemaHash();
        }

        // The persisted cutoff can move independently of the effective TTL
        // during metadata recovery. Bind it to the same plan as the period.
        private String storedCutoff() {
            if (retention == null) {
                return null;
            }
            var property = origin.getTableProperty();
            if (property == null) {
                throw staleScan();
            }
            return property.getProperties().get(TableProperty.CHANGELOG_EXPIRED_THROUGH);
        }

        private AnalysisException staleScan() {
            return new AnalysisException("Stale changelog scan. Re-snapshot the table before resuming: table_id="
                    + tableId + ", period_id=" + period + ", period_start_tso=" + start);
        }

        // The origin object is mutable. Its current values cannot stand in for the binding.
        private void validateLocal() {
            if (origin.isDropped || !origin.hasChangelog() || origin.getId() != tableId
                    || !Objects.equals(name, origin.getName()) || !Objects.equals(database, origin.getQualifiedDbName())
                    || origin.getChangelogPeriodId() != period || origin.getChangelogPeriodStartTso() != start
                    || origin.getBaseIndexId() != baseIndex
                    || (retention != null && !retention.equals(origin.getChangelogConfig()))
                    || !Objects.equals(expiredThrough, storedCutoff())) {
                throw staleScan();
            }
            // A light schema change can replace the metadata while preserving the physical index.
            MaterializedIndexMeta current = origin.getChangelogIndexMeta();
            if (current == null || current.getIndexId() != companionId
                    || (baseSnapshot && origin.getSchemaHashByIndexId(baseIndex) != scanSchemaHash)) {
                throw staleScan();
            }
        }

        public boolean hasRecordingPeriod() {
            return period != 0;
        }

        public void validateForDispatch() {
            validateForDispatch(List.of());
        }

        public void validateForDispatch(List<ScanReplica> selected) {
            long dbId = validateTableForDispatch();
            if (selected.isEmpty()) {
                return;
            }
            // The registration can change without changing the table, period or companion index.
            // Do not hold the table lock while walking the local inverted index.
            TabletInvertedIndex registry = Env.getCurrentInvertedIndex();
            if (registry == null) {
                throw staleScan();
            }
            for (ScanReplica route : selected) {
                long id = route.tablet().getId();
                TabletMeta meta = registry.getTabletMeta(id);
                // Restored images can lack a reported schema or path (-1). A path known at
                // planning must still match, even if the same replica object was re-registered.
                int replicaSchemaHash = route.replica().getSchemaHash();
                if (meta == null || meta.isChangelog() == baseSnapshot
                        || meta.getDbId() != dbId || meta.getTableId() != tableId
                        || meta.getPartitionId() != route.partitionId()
                        || meta.getIndexId() != (baseSnapshot ? baseIndex : companionId)
                        || meta.getOldSchemaHash() != scanSchemaHash
                        || (replicaSchemaHash != -1 && replicaSchemaHash != scanSchemaHash)
                        || (route.pathHash() != -1 && route.replica().getPathHash() != route.pathHash())
                        || route.tablet().getReplicaByBackendId(route.backendId()) != route.replica()
                        || route.replica().isBad()
                        || !route.replica().checkVersionCatchUp(route.readVersion(), false)) {
                    throw staleScan();
                }
                try {
                    if (registry.getReplica(id, route.backendId()) != route.replica()
                            || registry.getTabletMeta(id) != meta) {
                        throw staleScan();
                    }
                } catch (IllegalStateException removed) {
                    // deleteTablet may have run between the two index lookups.
                    throw staleScan();
                }
            }
            if (validateTableForDispatch() != dbId) {
                throw staleScan();
            }
        }

        // Precomputed ranges can outlive planning. Never wait for DDL or hold a lock over RPC.
        private long validateTableForDispatch() {
            if (!origin.tryReadLock(0, TimeUnit.MILLISECONDS)) {
                throw new AnalysisException("Cannot verify changelog scan during table change. Retry the query.");
            }
            try {
                validateLocal();
                ChangelogUtils.validateReadPeriod(origin);
                Database db = Env.getCurrentInternalCatalog().getDbNullable(database);
                if (db == null || db.isDropped() || db.getTableNullable(tableId) != origin
                        || db.getTableNullable(name) != origin) {
                    throw staleScan();
                }
                return db.getId();
            } finally {
                origin.readUnlock();
            }
        }
    }

    public OlapChangelogTableWrapper(OlapTable originTable) {
        this(originTable, Collections.emptyMap());
    }

    public OlapChangelogTableWrapper(OlapTable originTable, Map<Long, PartitionScanState> partitionScanStates) {
        this(originTable, partitionScanStates, false);
    }

    /** Build the changelog branch of a stream read or its snapshot reconstruction. */
    public static OlapChangelogTableWrapper forStream(OlapTable originTable,
            Map<Long, PartitionScanState> partitionScanStates) {
        return new OlapChangelogTableWrapper(originTable, partitionScanStates, true);
    }

    private OlapChangelogTableWrapper(OlapTable originTable, Map<Long, PartitionScanState> partitionScanStates,
            boolean streamScan) {
        super(originTable, originTable.getName(), originTable.getChangelogIndexMeta().getSchema(), KeysType.DUP_KEYS,
                partitionScanStates);
        this.binding = new ScanBinding(originTable, true);
        this.changelogIndexMeta = originTable.getChangelogIndexMeta();
        this.streamScan = streamScan;
        Preconditions.checkNotNull(changelogIndexMeta, "changelog meta is null, table=%s", originTable.getName());
        this.setBaseIndexId(changelogIndexMeta.getIndexId());
    }

    public ScanBinding getScanBinding() {
        return binding;
    }

    @Override
    public Pair<Long, Long> getPartitionOffset(long partitionId) {
        binding.validateLocal();
        return super.getPartitionOffset(partitionId);
    }

    public boolean isStreamScan() {
        return streamScan;
    }

    /**
     * Discover relationships once at the catalog boundary. Both scan-slot preservation and
     * final tuple serialization use these same column identities, never tuple positions.
     */
    public List<Pair<Column, Column>> getChangelogReadColumnPairs() {
        if (!originTable.getChangelogConfig().getNeedHistoricalValue()) {
            return Collections.emptyList();
        }
        List<Pair<Column, Column>> pairs = new ArrayList<>();
        for (Column source : originTable.getBaseSchema()) {
            if (source.isKey() || !source.isVisible()) {
                continue;
            }
            Column current = getColumn(source.getName());
            Column before = getColumn(Column.generateBeforeColName(source.getName()));
            Preconditions.checkState(current != null && before != null,
                    "Missing changelog read pair for column %s", source.getName());
            pairs.add(Pair.of(current, before));
        }
        return Collections.unmodifiableList(pairs);
    }

    @Override
    public long getBaseIndexId() {
        return changelogIndexMeta.getIndexId();
    }

    public static boolean isChangelogSyntheticColumn(Column column) {
        return column.getName().equals(Column.CHANGELOG_TSO_COL)
                || column.getName().equals(Column.CHANGELOG_LSN_COL);
    }

    @Override
    public MaterializedIndex getPartitionIndex(Partition partition, long indexId) {
        binding.validateLocal();
        if (originTable.getPartition(partition.getId()) != partition) {
            throw binding.staleScan();
        }
        MaterializedIndex index = partition.getIndex(indexId);
        if (indexId != binding.companionId) {
            return index;
        }
        // Only legacy metadata can represent a changelog without a physical companion.
        if (!binding.hasRecordingPeriod()) {
            return index != null ? index : partition.getIndex(originTable.getBaseIndexId());
        }
        // Check the full layout before pruning. A partially restored index can produce valid
        // routes for every remaining tablet while silently skipping a bucket on resume.
        int buckets = partition.getDistributionInfo().getBucketNum();
        if (index == null || !index.isChangelog() || buckets <= 0
                || index.getTablets().size() != buckets || partition.getBaseIndex().getTablets().size() != buckets) {
            throw binding.staleScan();
        }
        return index;
    }

    @Override
    public KeysType getKeysType() {
        return KeysType.DUP_KEYS;
    }

    @Override
    public List<Long> selectNonEmptyPartitionIds(Collection<Long> partitionIds,
            Optional<StreamReadMode> streamReadMode) {
        if (Config.isCloudMode() && !hasFixedVisibleVersions()) {
            // A changelog scan can start immediately after its target transaction becomes visible. Refresh
            // cached-empty or unknown partitions so an older cache entry cannot prune newly visible changelog data.
            List<CloudPartition> partitions = partitionIds.stream()
                    .map(this::getPartition)
                    .filter(Objects::nonNull)
                    .map(partition -> (CloudPartition) partition)
                    .collect(Collectors.toList());
            return CloudPartition.selectNonEmptyPartitionIdsFromMs(partitions);
        }
        return super.selectNonEmptyPartitionIds(partitionIds, streamReadMode);
    }

    @Override
    public boolean equals(Object obj) {
        if (!super.equals(obj)) {
            return false;
        }
        OlapChangelogTableWrapper other = (OlapChangelogTableWrapper) obj;
        return streamScan == other.streamScan && binding.period == other.binding.period
                && binding.start == other.binding.start && binding.baseIndex == other.binding.baseIndex
                && Objects.equals(binding.retention, other.binding.retention)
                && Objects.equals(binding.expiredThrough, other.binding.expiredThrough)
                && changelogIndexMeta.equals(other.changelogIndexMeta);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), changelogIndexMeta.getChangelogIndexId(), streamScan,
                binding.period, binding.start, binding.baseIndex, binding.retention, binding.expiredThrough);
    }
}

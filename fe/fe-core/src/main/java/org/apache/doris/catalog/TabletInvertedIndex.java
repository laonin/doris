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

import org.apache.doris.alter.ChangelogStagedSchema.WriteOrder;
import org.apache.doris.clone.PartitionRebalancer.TabletMove;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Pair;
import org.apache.doris.cooldown.CooldownConf;
import org.apache.doris.master.PartitionInfoCollector.PartitionCollectInfo;
import org.apache.doris.persist.ChangelogSwitchInfo.ReplicaPair;
import org.apache.doris.persist.EditLog;
import org.apache.doris.task.PublishVersionTask.RepublishInfo;
import org.apache.doris.thrift.TStorageMedium;
import org.apache.doris.thrift.TTablet;
import org.apache.doris.thrift.TTabletMetaInfo;

import com.google.common.collect.HashBasedTable;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ListMultimap;
import com.google.common.collect.SetMultimap;
import com.google.common.collect.Table;
import com.google.common.collect.TreeMultimap;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.StampedLock;
import java.util.stream.Collectors;

/*
 * this class stores a inverted index
 * key is tablet id. value is the related ids of this tablet
 * Checkpoint thread is no need to modify this inverted index, because this inverted index will not be wrote
 * into images, all meta data are in catalog, and the inverted index will be rebuild when FE restart.
 */
public abstract class TabletInvertedIndex {
    private static final Logger LOG = LogManager.getLogger(TabletInvertedIndex.class);

    public static final int NOT_EXIST_VALUE = -1;

    public static final TabletMeta NOT_EXIST_TABLET_META = new TabletMeta(NOT_EXIST_VALUE, NOT_EXIST_VALUE,
            NOT_EXIST_VALUE, NOT_EXIST_VALUE, NOT_EXIST_VALUE, TStorageMedium.HDD, false /* isChangelog */);

    private StampedLock lock = new StampedLock();

    // tablet id -> tablet meta
    protected Long2ObjectOpenHashMap<TabletMeta> tabletMetaMap = new Long2ObjectOpenHashMap<>();

    // A detached image has a different table lock. Remember only successful replay owners,
    // not mutable catalog objects. Removing a tablet must not allow an older replay to refill it.
    private record ReplayOwner(long dbId, long period, long start, long indexId) {
    }

    private final ReentrantLock ownerLock = new ReentrantLock();
    private final Map<Long, ReplayOwner> replayOwners = new HashMap<>();

    public TabletInvertedIndex() {
    }

    protected long readLock() {
        return this.lock.readLock();
    }

    protected void readUnlock(long stamp) {
        this.lock.unlockRead(stamp);
    }

    protected long writeLock() {
        return this.lock.writeLock();
    }

    protected void writeUnlock(long stamp) {
        this.lock.unlockWrite(stamp);
    }

    public void tabletReport(long backendId, Map<Long, TTablet> backendTablets,
                             Map<Long, Long> backendPartitionsVersion,
                             final HashMap<Long, TStorageMedium> storageMediumMap,
                             ListMultimap<Long, Long> tabletSyncMap,
                             ListMultimap<Long, Long> tabletDeleteFromMeta,
                             Set<Long> tabletFoundInMeta,
                             ListMultimap<TStorageMedium, Long> tabletMigrationMap,
                             Map<Long, Long> partitionVersionSyncMap,
                             Map<Long, Map<Long, RepublishInfo>> transactionsToPublish,
                             SetMultimap<Long, Long> transactionsToClear,
                             ListMultimap<Long, Long> tabletRecoveryMap,
                             List<TTabletMetaInfo> tabletToUpdate,
                             List<CooldownConf> cooldownConfToPush,
                             List<CooldownConf> cooldownConfToUpdate) {
        throw new UnsupportedOperationException("tabletReport is not supported in TabletInvertedIndex");
    }

    public TabletMeta getTabletMeta(long tabletId) {
        long stamp = readLock();
        try {
            return tabletMetaMap.get(tabletId);
        } finally {
            readUnlock(stamp);
        }
    }

    public List<TabletMeta> getTabletMetaList(List<Long> tabletIdList) {
        List<TabletMeta> tabletMetaList = new ArrayList<>(tabletIdList.size());
        long stamp = readLock();
        try {
            for (Long tabletId : tabletIdList) {
                tabletMetaList.add(tabletMetaMap.getOrDefault(tabletId, NOT_EXIST_TABLET_META));
            }
            return tabletMetaList;
        } finally {
            readUnlock(stamp);
        }
    }

    public abstract List<Replica> getReplicas(Long tabletId);

    // always add tablet before adding replicas
    public void addTablet(long tabletId, TabletMeta tabletMeta) {
        long stamp = writeLock();
        try {
            if (tabletMetaMap.containsKey(tabletId)) {
                return;
            }
            tabletMetaMap.put(tabletId, tabletMeta);
            if (LOG.isDebugEnabled()) {
                LOG.debug("add tablet: {}", tabletId);
            }
        } finally {
            writeUnlock(stamp);
        }
    }

    /**
     * Call immediately after successful activation replay, including an idempotent replay,
     * before releasing the table write lock. A checkpoint rebuilds its own catalog only.
     */
    public final void registerReplayedChangelog(long dbId, OlapTable table) throws AnalysisException {
        if (Env.isCheckpointThread()) {
            return;
        }
        if (dbId <= 0 || table == null || !table.isWriteLockHeldByCurrentThread() || table.isDropped
                || table.getId() <= 0 || !table.hasChangelog() || table.getChangelogPeriodId() <= 0
                || table.getChangelogPeriodStartTso() <= 0 || !table.hasChangelogSwitchHistory()
                || table.getBaseIndexId() <= 0 || table.getBaseIndexMeta() == null
                || table.getBaseIndexMeta().getIndexId() != table.getBaseIndexId() || table.getPartitionInfo() == null
                || table.getPartitions().isEmpty()) {
            throw new AnalysisException("Expected a locked, restored changelog table in database " + dbId);
        }
        MaterializedIndexMeta meta = table.getChangelogIndexMeta();
        if (meta == null || !meta.isChangelogIndex() || meta.getIndexId() <= 0
                || meta.getIndexId() == table.getBaseIndexId()
                || meta.getIndexId() != table.getBaseIndexMeta().getChangelogIndexId()) {
            throw new AnalysisException("Invalid restored changelog index on table " + table.getId());
        }

        var activation = table.captureChangelogActivation(table.getChangelogPeriodId());
        if (activation == null || table.conflictsWithRetiredChangelog()
                || !activation.confirms(activation.getPrepared())
                || activation.getPrepared().getDbId() != dbId
                || activation.getPrepared().getTableId() != table.getId()) {
            throw new AnalysisException("Missing or conflicting changelog activation for table " + table.getId());
        }
        Map<Long, ReplicaPair> remaining = new HashMap<>(activation.getPrepared().getPlacement().getPairs());

        // Snapshot only this table. No catalog calls while holding the global index stamp.
        Map<Long, TabletMeta> tablets = new HashMap<>();
        Table<Long, Long, Replica> replicas = HashBasedTable.create();
        Map<Long, TabletMeta> pairs = new HashMap<>();
        Set<Long> ids = new HashSet<>();
        ids.add(table.getBaseIndexId());
        ids.add(meta.getIndexId());
        for (Partition partition : table.getPartitions()) {
            long id = partition.getId();
            DataProperty property = table.getPartitionInfo().getDataProperty(id);
            MaterializedIndex base = partition.getBaseIndex();
            MaterializedIndex index = base == null ? null : partition.getIndex(meta.getIndexId());
            ReplicaAllocation allocation = table.getPartitionInfo().getReplicaAllocation(id);
            if (id <= 0 || property == null || property.getStorageMedium() == null
                    || allocation == null || partition.getDistributionInfo() == null
                    || base == null || base.getId() != table.getBaseIndexId() || base.isChangelog()
                    || base.getState() != MaterializedIndex.IndexState.NORMAL
                    || base.getTablets().size() != partition.getDistributionInfo().getBucketNum()
                    || index == null || !index.isChangelog() || index.getId() != meta.getIndexId()
                    || index.getState() != MaterializedIndex.IndexState.NORMAL
                    || base.getTablets().isEmpty() || base.getTablets().size() != index.getTablets().size()) {
                throw new AnalysisException("Invalid restored changelog partition " + id);
            }
            List<Tablet> buckets = base.getTablets();
            List<Tablet> companions = index.getTablets();
            for (int n = 0; n < buckets.size(); n++) {
                Tablet source = buckets.get(n);
                Tablet target = companions.get(n);
                if (!(source instanceof LocalTablet) || !(target instanceof LocalTablet)
                        || source.getReplicas().size() != allocation.getTotalReplicaNum()
                        || source.getId() <= 0 || target.getId() <= 0
                        || !ids.add(source.getId()) || !ids.add(target.getId())
                        || !source.hasChangelogTabletId() || source.getChangelogTabletId() != target.getId()
                        || !target.hasChangelogBaseTabletId() || target.getChangelogBaseTabletId() != source.getId()
                        || source.hasChangelogBaseTabletId() || target.hasChangelogTabletId()) {
                    throw new AnalysisException("Invalid changelog pair in partition " + id + " bucket " + n);
                }
                TabletMeta expected = new TabletMeta(dbId, table.getId(), id, index.getId(), meta.getSchemaHash(),
                        property.getStorageMedium(), true);
                pairs.put(source.getId(), expected);
                tablets.put(target.getId(), expected);
                collectChangelogReplicas(source, target, expected, ids, replicas, remaining);
            }
        }
        if (!remaining.isEmpty()) {
            throw new AnalysisException("Incomplete changelog placement for table " + table.getId());
        }
        var owner = new ReplayOwner(dbId, activation.getPeriodId(), activation.getStartTso(), meta.getIndexId());
        // Keep the period check and installation ordered even across distinct restored table instances.
        // Never delete archived entries here. Their physical retirement needs separate proof.
        ownerLock.lock();
        try {
            checkChangelogOwner(table, owner);
            installReplayedChangelog(table.getBaseIndexId(), pairs, tablets, replicas);
            replayOwners.put(table.getId(), owner);
        } finally {
            ownerLock.unlock();
        }
    }

    private void checkChangelogOwner(OlapTable table, ReplayOwner owner) throws AnalysisException {
        long dbId = owner.dbId();
        ReplayOwner prior = replayOwners.get(table.getId());
        if (prior != null && !prior.equals(owner)) {
            var retired = table.getRetiredChangelogPeriod(prior.period());
            if (prior.dbId() != dbId || prior.period() >= owner.period() || prior.indexId() == owner.indexId()
                    || retired == null || retired.getClosedPeriod() == null
                    || retired.getDbId() != dbId || retired.getTableId() != table.getId()
                    || retired.getSourcePeriodId() != prior.period()
                    || retired.getClosedPeriod().getIndexId() != prior.indexId()
                    || retired.getClosedPeriod().getStartTso() != prior.start()) {
                throw new AnalysisException("Stale changelog registration for table " + table.getId());
            }
        }
    }

    // The objects staged here are the very same replicas that the table will expose.
    // No inverted-index lock is taken while building or checking the catalog image.
    static final class Registration {
        final Map<Long, TabletMeta> bases = new HashMap<>();
        final Map<Long, TabletMeta> tablets = new HashMap<>();
        final Table<Long, Long, Replica> replicas = HashBasedTable.create();
        final Table<Long, Long, Replica> originals = HashBasedTable.create();
        final Set<Long> ids = new HashSet<>();

        boolean capture(long dbId, OlapTable table, Partition partition, MaterializedIndex index,
                int hash, TStorageMedium medium, Map<Long, ReplicaPair> remaining) throws AnalysisException {
            long tableId = table.getId();
            var sources = partition.getBaseIndex().getTablets();
            var targets = index.getTablets();
            if (sources.size() != targets.size() || sources.isEmpty()) {
                return false;
            }
            for (int n = 0; n < sources.size(); n++) {
                Tablet source = sources.get(n);
                Tablet target = targets.get(n);
                if (!(source instanceof LocalTablet) || !(target instanceof LocalTablet)
                        || !ids.add(source.getId()) || !ids.add(target.getId())
                        || target.getChangelogBaseTabletId() != source.getId()
                        || target.hasChangelogTabletId() || source.hasChangelogTabletId()
                        || source.hasChangelogBaseTabletId()) {
                    return false;
                }
                var expected = new TabletMeta(dbId, tableId, partition.getId(), index.getId(), hash, medium, true);
                bases.put(source.getId(), expected);
                tablets.put(target.getId(), expected);
                collectChangelogReplicas(source, target, expected, ids, replicas, remaining);
                for (Replica replica : source.getReplicas()) {
                    originals.put(source.getId(), replica.getBackendIdWithoutException(), replica);
                }
                // A writer may have queued during this tablet. Discard the draft before scanning another.
                if (table.hasChangelogLockWaiters()) {
                    return false;
                }
            }
            return true;
        }
    }

    final EditLog.EditLogItem tryOrderRegistration(OlapTable table, Registration plan,
            WriteOrder order, long dbId, long period, long start, long indexId) throws AnalysisException {
        if (!order.isPending() || !(this instanceof LocalTabletInvertedIndex)
                || !table.isWriteLockHeldByCurrentThread() || Env.isCheckpointThread() || !ownerLock.tryLock()) {
            return null;
        }
        try {
            var owner = new ReplayOwner(dbId, period, start, indexId);
            checkChangelogOwner(table, owner);
            long stamp = lock.tryWriteLock();
            if (stamp == 0) {
                return null;
            }
            try {
                var local = (LocalTabletInvertedIndex) this;
                if (!local.isRegistrationFree(table, table.getBaseIndexId(), plan, order)
                        || table.hasChangelogLockWaiters()) {
                    return null;
                }
                EditLog.EditLogItem accepted = order.tryAccept();
                if (accepted != null) {
                    local.installRegistration(plan.tablets, plan.replicas);
                    replayOwners.put(table.getId(), owner);
                }
                return accepted;
            } finally {
                writeUnlock(stamp);
            }
        } finally {
            ownerLock.unlock();
        }
    }

    private static void collectChangelogReplicas(Tablet source, Tablet target, TabletMeta expected, Set<Long> ids,
            Table<Long, Long, Replica> replicas, Map<Long, ReplicaPair> remaining) throws AnalysisException {
        Map<Long, Replica> backends = new HashMap<>();
        for (Replica base : source.getReplicas()) {
            if (!(base instanceof LocalReplica) || base.getId() <= 0 || !ids.add(base.getId())
                    || backends.put(base.getBackendIdWithoutException(), base) != null) {
                throw new AnalysisException("Invalid base replicas for tablet " + source.getId());
            }
        }
        if (backends.isEmpty() || backends.size() != target.getReplicas().size()) {
            throw new AnalysisException("Incomplete changelog replicas for tablet " + target.getId());
        }
        for (Replica replica : target.getReplicas()) {
            long backend = replica == null ? -1 : replica.getBackendIdWithoutException();
            Replica base = backends.remove(backend);
            // Schema and path hashes can be absent in an image. Never invent a path or mutate the replica.
            if (!(replica instanceof LocalReplica) || backend <= 0 || base == null
                    || (base.getPathHash() != -1 && replica.getPathHash() != -1
                            && base.getPathHash() != replica.getPathHash())
                    || replica.getId() <= 0 || !ids.add(replica.getId())
                    || (replica.getSchemaHash() != -1 && replica.getSchemaHash() != expected.getOldSchemaHash())) {
                throw new AnalysisException("Invalid changelog replica for tablet " + target.getId());
            }
            ReplicaPair pair = remaining.remove(base.getId());
            if (pair == null || pair.getPartitionId() != expected.getPartitionId()
                    || pair.getBaseTabletId() != source.getId() || pair.getBackendId() != backend
                    || pair.getCompanionId() != target.getId() || pair.getReplicaId() != replica.getId()) {
                throw new AnalysisException("Changelog placement mismatch for tablet " + target.getId());
            }
            replicas.put(target.getId(), backend, replica);
        }
    }

    protected void installReplayedChangelog(long baseIndexId, Map<Long, TabletMeta> pairs,
            Map<Long, TabletMeta> tablets, Table<Long, Long, Replica> replicas) throws AnalysisException {
        throw new AnalysisException("Changelog activation replay requires a local tablet index");
    }

    public abstract void deleteTablet(long tabletId);

    public abstract void addReplica(long tabletId, Replica replica);

    public abstract void deleteReplica(long tabletId, long backendId);

    public abstract Replica getReplica(long tabletId, long backendId);

    public abstract List<Replica> getReplicasByTabletId(long tabletId);

    public Long getTabletSizeByBackendId(long backendId) {
        throw new UnsupportedOperationException(
                "getTabletSizeByBackendId is not supported in TabletInvertedIndex");
    }

    public List<Long> getTabletIdsByBackendId(long backendId) {
        throw new UnsupportedOperationException(
                "getTabletIdsByBackendId is not supported in TabletInvertedIndex");
    }

    public List<Pair<Long, Long>> getTabletSizeByBackendIdAndStorageMedium(long backendId,
            TStorageMedium storageMedium) {
        throw new UnsupportedOperationException(
                "getTabletSizeByBackendIdAndStorageMedium is not supported in TabletInvertedIndex");
    }

    public List<Long> getTabletIdsByBackendIdAndStorageMedium(long backendId,
            TStorageMedium storageMedium) {
        return getTabletSizeByBackendIdAndStorageMedium(backendId, storageMedium).stream()
                .map(Pair::key).collect(Collectors.toList());
    }

    public int getTabletNumByBackendId(long backendId) {
        throw new UnsupportedOperationException(
                "getTabletNumByBackendId is not supported in TabletInvertedIndex");
    }

    public Map<TStorageMedium, Long> getReplicaNumByBeIdAndStorageMedium(long backendId) {
        throw new UnsupportedOperationException(
                "getReplicaNumByBeIdAndStorageMedium is not supported in TabletInvertedIndex");
    }

    protected abstract void innerClear();

    // just for test
    public void clear() {
        ownerLock.lock();
        try {
            long stamp = writeLock();
            try {
                tabletMetaMap.clear();
                innerClear();
                replayOwners.clear();
            } finally {
                writeUnlock(stamp);
            }
        } finally {
            ownerLock.unlock();
        }
    }

    public void setPartitionCollectInfoMap(ImmutableMap<Long, PartitionCollectInfo> partitionCollectInfoMap) {
        throw new UnsupportedOperationException(
                "setPartitionCollectInfoMap is not supported in TabletInvertedIndex");
    }

    public Map<TStorageMedium, TreeMultimap<Long, PartitionBalanceInfo>> buildPartitionInfoBySkew(
            List<Long> availableBeIds,
            Map<TStorageMedium, List<Long>> availableBeIdsByMedium,
            Map<Long, Pair<TabletMove, Long>> movesInProgress) {
        throw new UnsupportedOperationException("buildPartitionInfoBySkew is not supported in TabletInvertedIndex");
    }

    public static class PartitionBalanceInfo {
        public Long partitionId;
        public Long indexId;
        // Natural ordering
        public TreeMultimap<Long, Long> beByReplicaCount = TreeMultimap.create();

        public PartitionBalanceInfo(Long partitionId, Long indexId) {
            this.partitionId = partitionId;
            this.indexId = indexId;
        }

        public PartitionBalanceInfo(PartitionBalanceInfo info) {
            this.partitionId = info.partitionId;
            this.indexId = info.indexId;
            this.beByReplicaCount = TreeMultimap.create(info.beByReplicaCount);
        }

        @Override
        public String toString() {
            return "[partition=" + partitionId + ", index=" + indexId + ", replicaNum2BeId=" + beByReplicaCount + "]";
        }
    }

    // just for ut
    public Table<Long, Long, Replica> getReplicaMetaTable() {
        throw new UnsupportedOperationException("getReplicaMetaTable is not supported in TabletInvertedIndex");
    }

    // just for ut
    public Table<Long, Long, Replica> getBackingReplicaMetaTable() {
        throw new UnsupportedOperationException("getBackingReplicaMetaTable is not supported in TabletInvertedIndex");
    }

    // just for ut
    public Map<Long, TabletMeta> getTabletMetaMap() {
        long stamp = readLock();
        try {
            return new HashMap(tabletMetaMap);
        } finally {
            readUnlock(stamp);
        }
    }

}

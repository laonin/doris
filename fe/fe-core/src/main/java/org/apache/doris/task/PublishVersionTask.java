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

package org.apache.doris.task;

import org.apache.doris.thrift.TPartitionVersionInfo;
import org.apache.doris.thrift.TPublishVersionRequest;
import org.apache.doris.thrift.TStagedChangelogPublish;
import org.apache.doris.thrift.TTaskType;
import org.apache.doris.transaction.ChangelogWriteMapping;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.tso.TSOTimestamp;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import lombok.Getter;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class PublishVersionTask extends AgentTask {
    private static final Logger LOG = LogManager.getLogger(PublishVersionTask.class);

    /** Capture once per write, before fan-out. Never retain the transaction or consult the current table. */
    public static final class ChangelogSnapshot {
        private final Map<Long, ChangelogWriteMapping> mappings;
        private final TStagedChangelogPublish staged;

        private ChangelogSnapshot(Map<Long, ChangelogWriteMapping> mappings, TStagedChangelogPublish staged) {
            this.mappings = ImmutableMap.copyOf(mappings);
            this.staged = staged;
        }

        public static ChangelogSnapshot capture(TransactionState state, long txnId) {
            Map<Long, ChangelogWriteMapping> mappings = state.getChangelogWriteMappings(txnId);
            if (!mappings.isEmpty()) {
                return new ChangelogSnapshot(mappings, null);
            }
            if (state.getSubTxnIds() != null || state.getTransactionId() != txnId) {
                return EMPTY;
            }
            try {
                TStagedChangelogPublish candidate = state.getStagedChangelogPublish(txnId);
                if (candidate == null || !candidate.isSetPlan() || !candidate.isSetEventTso()
                        || candidate.getEventTso() <= 0 || candidate.getEventTso() > TSOTimestamp.MAX_REAL_TSO
                        || candidate.getVersionsSize() == 0) {
                    return EMPTY;
                }
                var plan = candidate.getPlan();
                var tables = state.getIdToTableCommitInfos();
                if (!plan.isSetMapping() || plan.getDbId() != state.getDbId() || plan.getWriteTxnId() != txnId
                        || tables == null || tables.size() != 1 || !tables.containsKey(plan.getTableId())) {
                    return EMPTY;
                }
                return new ChangelogSnapshot(mappings, candidate.deepCopy());
            } catch (RuntimeException e) {
                // Optional staging must not block the original publish, including replay of older records.
                LOG.warn("Skipping staged publish for transaction {}", txnId, e);
                return EMPTY;
            }
        }

        private TStagedChangelogPublish forRequest(long dbId, long txnId, List<TPartitionVersionInfo> partitions,
                boolean republish) {
            if (staged == null || staged.getPlan().getDbId() != dbId || staged.getPlan().getWriteTxnId() != txnId
                    || partitions == null || partitions.isEmpty()
                    || (!republish && partitions.size() != staged.getVersionsSize())) {
                return null;
            }
            // Reports may cover a subset. A mismatch invalidates the entire optional payload, never the base write.
            Map<Long, Long> versions = Maps.newHashMap();
            for (TPartitionVersionInfo part : partitions) {
                if (part == null || part.getPartitionId() <= 0 || part.getCommitTso() != -1) {
                    return null;
                }
                long partitionId = part.getPartitionId();
                Long original = staged.getVersions().get(partitionId);
                if (original == null || original <= 0 || original != part.getVersion()
                        || versions.put(partitionId, original) != null) {
                    return null;
                }
            }
            return new TStagedChangelogPublish().setPlan(staged.getPlan().deepCopy())
                    .setEventTso(staged.getEventTso()).setVersions(versions);
        }
    }

    /** Partitions reported by one backend for one actual write transaction (including a child). */
    public static final class RepublishInfo {
        private final Set<TPartitionVersionInfo> partitions = new LinkedHashSet<>();
        private final ChangelogSnapshot changelog;

        public RepublishInfo(Map<Long, ChangelogWriteMapping> mappings) {
            this.changelog = new ChangelogSnapshot(mappings, null);
        }

        public RepublishInfo(TransactionState state, long txnId) {
            this.changelog = ChangelogSnapshot.capture(state, txnId);
        }

        public void addPartition(TPartitionVersionInfo partition) {
            partitions.add(partition);
        }

        public int partitionCount() {
            return partitions.size();
        }

        public PublishVersionTask createTask(long backendId, long txnId, long dbId, long createTime) {
            PublishVersionTask task = new PublishVersionTask(backendId, txnId, dbId, new ArrayList<>(partitions),
                    createTime);
            task.setChangelogSnapshot(changelog);
            task.republish = true;
            return task;
        }
    }

    private static final ChangelogSnapshot EMPTY = new ChangelogSnapshot(ImmutableMap.of(), null);
    private ChangelogSnapshot changelog = EMPTY;
    private boolean republish;
    private long transactionId;
    @Getter
    private List<TPartitionVersionInfo> partitionVersionInfos;

    /**
     * for delta rows statistics to exclude rollup tablets
     */
    private Set<Long> baseTabletsIds = Sets.newHashSet();

    private List<Long> errorTablets;

    // tabletId => version, current version = 0
    // Initialized to an empty map (not null) so that getSuccTablets() never returns null
    // even when the task is force-finished without a real BE response.
    private Map<Long, Long> succTablets = Maps.newHashMap();

    /**
     * To collect loaded rows for each tablet from each BE
     */
    private final Map<Long, Map<Long, Long>> tableIdToTabletDeltaRows = Maps.newHashMap();

    public PublishVersionTask(long backendId, long transactionId, long dbId,
            List<TPartitionVersionInfo> partitionVersionInfos, long createTime) {
        super(null, backendId, TTaskType.PUBLISH_VERSION, dbId, -1L, -1L, -1L, -1L, transactionId, createTime);
        this.transactionId = transactionId;
        this.partitionVersionInfos = partitionVersionInfos;
        this.errorTablets = new ArrayList<>();
        this.isFinished = false;
    }

    public TPublishVersionRequest toThrift() {
        TPublishVersionRequest publishVersionRequest = new TPublishVersionRequest(transactionId,
                partitionVersionInfos);
        publishVersionRequest.setBaseTabletIds(baseTabletsIds);
        publishVersionRequest.setChangelogColumnMappings(ChangelogWriteMapping.toThrift(changelog.mappings));
        TStagedChangelogPublish staged = changelog.forRequest(dbId, transactionId, partitionVersionInfos, republish);
        if (staged != null) {
            publishVersionRequest.setStagedPublish(staged);
        }
        return publishVersionRequest;
    }

    public void setChangelogWriteMappings(Map<Long, ChangelogWriteMapping> mappings) {
        changelog = new ChangelogSnapshot(mappings, null);
    }

    public void setChangelogSnapshot(ChangelogSnapshot snapshot) {
        changelog = snapshot;
    }

    public void setBaseTabletsIds(Set<Long> rollupTabletIds) {
        this.baseTabletsIds = rollupTabletIds;
    }

    public long getTransactionId() {
        return transactionId;
    }

    public Map<Long, Long> getSuccTablets() {
        return succTablets;
    }

    public void setSuccTablets(Map<Long, Long> succTablets) {
        this.succTablets = (succTablets == null) ? Maps.newHashMap() : succTablets;
    }

    public synchronized List<Long> getErrorTablets() {
        return errorTablets;
    }

    public synchronized void addErrorTablets(List<Long> errorTablets) {
        this.errorTablets.clear();
        if (errorTablets == null) {
            return;
        }
        this.errorTablets.addAll(errorTablets);
    }

    public void setTableIdTabletsDeltaRows(Map<Long, Map<Long, Long>> tableIdToTabletDeltaRows) {
        this.tableIdToTabletDeltaRows.putAll(tableIdToTabletDeltaRows);
    }

    public Map<Long, Map<Long, Long>> getTableIdToTabletDeltaRows() {
        return tableIdToTabletDeltaRows;
    }

    @Override
    public String toString() {
        return super.toString() + ", txnId=" + transactionId;
    }
}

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

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.stream.TableStreamUpdateInfo;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.io.Writable;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.mtmv.ivm.window.WindowCommit;
import org.apache.doris.persist.ChangelogSwitchInfo;
import org.apache.doris.persist.gson.GsonPostProcessable;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.task.PublishVersionTask;
import org.apache.doris.thrift.TStagedChangelogPublish;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.ChangelogWritePlan.Status;
import org.apache.doris.transaction.TxnWriteSchemaSnapshot.PartialUpdateSchema;
import org.apache.doris.transaction.TxnWriteSchemaSnapshot.Reports;
import org.apache.doris.tso.TSOService;
import org.apache.doris.tso.TSOTimestamp;

import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.gson.annotations.SerializedName;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class TransactionState implements Writable, GsonPostProcessable {
    private static final Logger LOG = LogManager.getLogger(TransactionState.class);

    // compare the TransactionState by txn id, desc
    public static class TxnStateComparator implements Comparator<TransactionState> {
        @Override
        public int compare(TransactionState t1, TransactionState t2) {
            return Long.compare(t2.getTransactionId(), t1.getTransactionId());
        }
    }

    public static final TxnStateComparator TXN_ID_COMPARATOR = new TxnStateComparator();

    public enum LoadJobSourceType {
        FRONTEND(1),        // old dpp load, mini load, insert stmt(not streaming type) use this type
        BACKEND_STREAMING(2),         // streaming load use this type
        INSERT_STREAMING(3), // insert stmt (streaming type), update stmt use this type
        ROUTINE_LOAD_TASK(4), // routine load task use this type
        BATCH_LOAD_JOB(5), // load job v2 for broker load
        STREAMING_JOB(6); // streaming job use this type

        @SerializedName("f")
        private final int flag;

        private LoadJobSourceType(int flag) {
            this.flag = flag;
        }

        public int value() {
            return flag;
        }

        public static LoadJobSourceType valueOf(int flag) {
            switch (flag) {
                case 1:
                    return FRONTEND;
                case 2:
                    return BACKEND_STREAMING;
                case 3:
                    return INSERT_STREAMING;
                case 4:
                    return ROUTINE_LOAD_TASK;
                case 5:
                    return BATCH_LOAD_JOB;
                case 6:
                    return STREAMING_JOB;
                default:
                    return null;
            }
        }
    }

    public enum TxnStatusChangeReason {
        DB_DROPPED,
        TIMEOUT,
        OFFSET_OUT_OF_RANGE,
        PAUSE,
        NO_PARTITIONS,
        INVALID_JSON_PATH;

        public static TxnStatusChangeReason fromString(String reasonString) {
            for (TxnStatusChangeReason txnStatusChangeReason : TxnStatusChangeReason.values()) {
                if (reasonString.contains(txnStatusChangeReason.toString())) {
                    return txnStatusChangeReason;
                }
            }
            return null;
        }

        @Override
        public String toString() {
            switch (this) {
                case OFFSET_OUT_OF_RANGE:
                    return "Offset out of range";
                case NO_PARTITIONS:
                    return "all partitions have no load data";
                default:
                    return this.name();
            }
        }
    }

    public enum TxnSourceType {
        FE(1),
        BE(2);

        public int value() {
            return flag;
        }

        private int flag;

        TxnSourceType(int flag) {
            this.flag = flag;
        }

        public static TxnSourceType valueOf(int flag) {
            switch (flag) {
                case 1:
                    return FE;
                case 2:
                    return BE;
                default:
                    return null;
            }
        }
    }

    public static class TxnCoordinator {
        @SerializedName(value = "sourceType")
        public TxnSourceType sourceType;
        // backendId for backend, 0 for frontend
        @SerializedName(value = "id")
        public long id = 0;
        @SerializedName(value = "ip")
        public String ip;
        // frontend/backend start time
        @SerializedName(value = "st")
        public long startTime = 0;
        // True if this txn if created by system(such as writing data to audit table)
        @SerializedName(value = "ii")
        public boolean isFromInternal = false;

        public TxnCoordinator() {
        }

        public TxnCoordinator(TxnSourceType sourceType, long id, String ip, long startTime) {
            this.sourceType = sourceType;
            this.id = id;
            this.ip = ip;
            this.startTime = startTime;
        }

        @Override
        public String toString() {
            return sourceType.toString() + ": " + ip;
        }
    }

    @SerializedName(value = "dbId")
    private long dbId;
    @SerializedName(value = "tableIdList")
    private List<Long> tableIdList;
    @SerializedName(value = "txnId")
    private long transactionId;
    @SerializedName(value = "label")
    private String label;
    // requestId is used to judge whether a begin request is a internal retry request.
    // no need to persist it.
    private TUniqueId requestId;
    @SerializedName(value = "idToTableCommitInfos")
    private Map<Long, TableCommitInfo> idToTableCommitInfos;
    // coordinator is show who begin this txn (FE, or one of BE, etc...)
    @SerializedName(value = "txnCoordinator")
    private TxnCoordinator txnCoordinator;
    @SerializedName(value = "txnStatus")
    private volatile TransactionStatus transactionStatus;
    @SerializedName(value = "sourceType")
    private LoadJobSourceType sourceType;
    @SerializedName(value = "prepareTime")
    private long prepareTime;
    @SerializedName(value = "preCommitTime")
    private long preCommitTime;
    @SerializedName(value = "commitTime")
    private long commitTime;
    @SerializedName(value = "finishTime")
    private long finishTime;
    @SerializedName(value = "reason")
    private String reason = "";
    // error replica ids
    @SerializedName(value = "errorReplicas")
    private Set<Long> errorReplicas;
    // A later rowset was acknowledged, but the preceding event is still outstanding.
    // Replay must not turn that acknowledgement into a continuous replica watermark.
    @SerializedName("deferredChangelogReplicas")
    private Set<Long> deferredChangelogReplicas;
    @SerializedName("changelogGapVersions")
    private Map<Long, Long> changelogGapVersions;
    // this latch will be counted down when txn status change to VISIBLE
    private CountDownLatch visibleLatch;

    // this state need not be serialized. the map key is backend_id
    private Map<Long, List<PublishVersionTask>> publishVersionTasks;
    private boolean hasSendTask;
    private TransactionStatus preStatus = null;

    // When publish txn, if every tablet has at least 1 replica published succ, but not quorum replicas succ,
    // and time since firstPublishVersionTime has exceeds Config.publish_wait_time_second,
    // then this transaction will become visible.
    private long firstPublishVersionTime = -1;

    private long lastPublishVersionTime = -1;

    private long publishCount = 0;

    // txn may try finish many times and generate a lot of log.
    // use lastPublishLogTime to reduce log.
    private long lastPublishLogTime = 0;

    @SerializedName(value = "callbackId")
    private long callbackId = -1;

    // In the beforeStateTransform() phase, we will get the callback object through the callbackId,
    // and if we get it, we will save it in this variable.
    // The main function of this variable is to retain a reference to this callback object.
    // In order to prevent in the afterStateTransform() phase the callback object may have been removed
    // from the CallbackFactory, resulting in the inability to obtain the object, causing some bugs
    // such as
    // 1. the write lock of callback object has been called in beforeStateTransform()
    // 2. callback object has been removed from CallbackFactory
    // 3. in afterStateTransform(), callback object can not be found, so the write lock can not be released.
    private TxnStateChangeCallback callback = null;
    @SerializedName(value = "timeoutMs")
    private long timeoutMs = Config.stream_load_default_timeout_second * 1000;
    private long preCommittedTimeoutMs = Config.stream_load_default_precommit_timeout_second * 1000;

    // is set to true, we will double the publish timeout
    private boolean prolongPublishTimeout = false;

    // optional
    @SerializedName(value = "txnCommitAttachment")
    private TxnCommitAttachment txnCommitAttachment;

    // this map should be set when load execution begin, so that when the txn commit, it will know
    // which tables and rollups it loaded.
    // tbl id -> (index ids)
    @SerializedName(value = "loadedTblIndexes")
    private Map<Long, Set<Long>> loadedTblIndexes = Maps.newHashMap();

    /**
     * the value is the num delta rows of all replicas in each tablet
     */
    @SerializedName(value = "deltaRows")
    private final Map<Long, Map<Long, Long>> tableIdToTabletDeltaRows = Maps.newHashMap();

    private String errorLogUrl = null;

    // record some error msgs during the transaction operation.
    // this msg will be shown in show proc "/transactions/dbId/";
    // no need to persist.
    private String errMsg = "";

    private boolean isPartialUpdate = false;
    // table id -> schema info
    private transient Map<Long, PartialUpdateSchema> txnSchemas = new HashMap<>();

    @Getter
    @SerializedName(value = "sti")
    private volatile List<Long> subTxnIds;
    @SerializedName(value = "stot")
    private Map<Long, TableCommitInfo> subTxnIdToTableCommitInfo = new TreeMap<>();
    @Getter
    @Setter
    private Set<Long> involvedBackends = Sets.newHashSet();

    // commit tso of this transaction
    @SerializedName(value = "commitTSO")
    @Getter
    private long commitTSO = -1;

    // stream update infos of this transaction
    @Getter
    @Setter
    @SerializedName(value = "sui")
    private List<TableStreamUpdateInfo> streamUpdateInfos;

    @SerializedName("windowCommit")
    private volatile String windowCommit;

    public synchronized void attachWindowCommit(WindowCommit commit) throws IOException {
        if (transactionStatus != TransactionStatus.PREPARE || windowCommit != null || subTxnIds != null
                || commit.transactionId() != transactionId || !List.of(commit.viewId()).equals(tableIdList)) {
            throw new IllegalStateException("Window publication requires its own prepared result transaction");
        }
        windowCommit = commit.encode();
    }

    String getWindowCommit() {
        return windowCommit;
    }

    // Actual write transaction id (including subtransactions) -> table -> prepared schema.
    @SerializedName("writeSchemas")
    private volatile Map<Long, Map<Long, TxnWriteSchemaSnapshot>> writeSchemas = ImmutableMap.of();

    // Only a staged two-phase transaction needs this view. Final commit can prune
    // the mutable commit maps, so background inspection must never traverse them.
    private transient volatile Map<Long, Set<Long>> precommitPartitions = Map.of();

    // A PREPARE stream may still add tables. After 2PC precommit, final commit can
    // only prune the recorded destinations. Rebuild this hint on replay.
    private transient volatile long sealedStreamTableId;

    // Installed before the transaction enters its manager's running index. Reattached on replay.
    private transient volatile ChangelogWritePlan.Activity changelogActivity;
    // A VISIBLE state can lose its optional staged binding on a mixed retry. No journal field.
    private transient volatile Runnable invalidateStagedRange;
    private transient volatile boolean stagedRangeRevoked;

    // Pair the volatile publications. A late update can start just before the
    // observer is registered during replay. Neither side needs the other's lock.
    void watchStagedRange(Runnable invalidation) {
        // Only single-table VISIBLE sources or deferred native receipts reach this path.
        // Preserve the mutable commit and quorum collections for ordinary writers.
        if (transactionStatus != TransactionStatus.VISIBLE || idToTableCommitInfos.size() != 1
                || errorReplicas == null || !subTxnIdToTableCommitInfo.isEmpty()) {
            invalidation.run();
            return;
        }
        var committed = new HashMap<Long, TableCommitInfo>();
        idToTableCommitInfos.forEach((id, info) -> committed.put(id, info.copyForStagedRange(invalidation)));
        idToTableCommitInfos = committed;
        subTxnIdToTableCommitInfo = new TreeMap<>(subTxnIdToTableCommitInfo);
        errorReplicas = Sets.newHashSet(errorReplicas);
        if (hasDeferredChangelog()) {
            // References obtained before replay must not change the sink behind a cached receipt.
            Map<Long, Set<Long>> detached = new HashMap<>();
            loadedTblIndexes.forEach((id, indexes) -> detached.put(id, Sets.newHashSet(indexes)));
            loadedTblIndexes = detached;
        }
        invalidateStagedRange = invalidation;
        if (stagedRangeRevoked) {
            revokeStagedRange();
        }
    }

    private void revokeStagedRange() {
        if (transactionStatus == TransactionStatus.VISIBLE) {
            stagedRangeRevoked = true;
        }
        Runnable invalidate = invalidateStagedRange;
        if (invalidate != null) {
            invalidate.run();
            invalidateStagedRange = null;
        }
    }

    // Used only at the writer's own index/registration/commit boundaries. Do not derive a
    // scope for INSERT or Stream Load from their initial table lists. Child and list mutations
    // use the database-wide path even if a previous observation had a known destination.
    long fixedChangelogTarget() {
        if ((sourceType != LoadJobSourceType.BATCH_LOAD_JOB && sourceType != LoadJobSourceType.ROUTINE_LOAD_TASK)
                || transactionStatus == null || transactionStatus == TransactionStatus.UNKNOWN
                || subTxnIds != null || subTxnIdToTableCommitInfo == null || !subTxnIdToTableCommitInfo.isEmpty()) {
            return 0;
        }
        List<Long> ids = tableIdList;
        if (ids == null || ids.size() != 1) {
            return 0;
        }
        Long target;
        try {
            target = ids.get(0);
        } catch (IndexOutOfBoundsException changed) {
            return 0;
        }
        if (target == null || target <= 0 || idToTableCommitInfos == null) {
            return 0;
        }
        if (!idToTableCommitInfos.isEmpty()) {
            TableCommitInfo info = idToTableCommitInfos.get(target);
            if (idToTableCommitInfos.size() != 1 || info == null || info.getTableId() != target) {
                return 0;
            }
        }
        var schemas = writeSchemas;
        if (!schemas.isEmpty()) {
            var root = schemas.get(transactionId);
            TxnWriteSchemaSnapshot snapshot = root == null ? null : root.get(target);
            if (schemas.size() != 1 || snapshot == null || root.size() != 1 || snapshot.getTableId() != target) {
                return 0;
            }
        }
        return target;
    }

    void trackChangelogActivity(ChangelogWritePlan.Activity activity) {
        changelogActivity = activity;
    }

    // A reader can finish while a mutable table list is changing, even when the
    // writer eventually throws. Pair both samples with the same manager instance.
    private void changeTrackedWrite(Runnable update) {
        changeTrackedWrite(0, update);
    }

    private void changeTrackedWrite(long target, Runnable update) {
        revokeStagedRange();
        ChangelogWritePlan.Activity activity = changelogActivity;
        if (activity == null) {
            update.run();
            return;
        }
        activity.enter(target);
        try {
            sealedStreamTableId = 0;
            update.run();
        } finally {
            activity.leave(target);
        }
    }

    // Forwarded children can supply table IDs absent from the parent's initial list.
    // The list itself may change. Only test its presence and read immutable registrations.
    public boolean hasSubTransactionsOrWriteSchema(long tableId) {
        return subTxnIds != null || writeSchemas.values().stream().anyMatch(tables -> tables.containsKey(tableId));
    }

    // Only a registered root write can pass getPublishedChangelogSource. Avoid even
    // opening the table commit map for unregistered loads and subtransactions.
    boolean mayHaveStagedSource() {
        Map<Long, Map<Long, TxnWriteSchemaSnapshot>> schemas = writeSchemas;
        return subTxnIds == null && schemas.size() == 1 && schemas.containsKey(transactionId);
    }

    // Do not acquire the transaction monitor during replay or label cleanup.
    boolean hasStagedSource(long tableId) {
        TxnWriteSchemaSnapshot snapshot = writeSchemas.getOrDefault(transactionId, Map.of()).get(tableId);
        return snapshot != null && snapshot.hasStagedReports();
    }

    void deferChangelogReplicas(Set<Long> replicas, Map<Long, Long> gaps) {
        revokeStagedRange();
        deferredChangelogReplicas = replicas.isEmpty() ? null : Set.copyOf(replicas);
        changelogGapVersions = gaps.isEmpty() ? null : Map.copyOf(gaps);
    }

    long changelogGap(long partition) {
        return changelogGapVersions == null ? 0 : changelogGapVersions.getOrDefault(partition, 0L);
    }

    boolean hasDeferredChangelog() {
        return deferredChangelogReplicas != null && !deferredChangelogReplicas.isEmpty()
                && changelogGapVersions != null && !changelogGapVersions.isEmpty();
    }

    boolean defersChangelogReplica(long replica) {
        return deferredChangelogReplicas != null && deferredChangelogReplicas.contains(replica);
    }

    boolean matchesHandoffSink(ChangelogSwitchInfo job, TransactionStatus expected) {
        var schemas = writeSchemas;
        var tables = schemas.get(transactionId);
        if (schemas.size() != 1 || tables == null || tables.size() != 1 || subTxnIds != null
                || !subTxnIdToTableCommitInfo.isEmpty() || dbId != job.getDbId() || idToTableCommitInfos.size() != 1
                || transactionStatus != expected || commitTSO <= 0) {
            return false;
        }
        var snapshot = tables.get(job.getTableId());
        var placement = job.getPlacement();
        return snapshot != null && snapshot.getTableId() == job.getTableId() && !snapshot.isPartialUpdate()
                && snapshot.getIndexIds().equals(loadedTblIndexes.get(job.getTableId()))
                && snapshot.getIndexIds().contains(placement.getSourceIndexId())
                && snapshot.getIndexIds().contains(placement.getIndexId()) && placement.getMapping() != null
                && snapshot.getChangelogMappings().equals(Map.of(placement.getSourceIndexId(), placement.getMapping()));
    }

    public boolean hasChangelogWriteMappings() {
        return writeSchemas.values().stream().flatMap(tables -> tables.values().stream())
                .anyMatch(snapshot -> !snapshot.getChangelogMappings().isEmpty());
    }

    // Called during final version assignment, under the existing transaction and
    // table locks. Zero means no attempt yet, -1 means the single attempt missed.
    // Never infer eligibility from a positive TSO belonging to another table.
    long tryStageCommitTime(Env env, OlapTable table, TableCommitInfo info, long sharedTime) {
        if (info.getBaseOnlyJob() <= 0 || sharedTime == -1 || subTxnIds != null
                || !table.isWriteLockHeldByCurrentThread() || !Thread.holdsLock(this)) {
            return sharedTime;
        }
        TxnWriteSchemaSnapshot snapshot = writeSchemas.getOrDefault(transactionId, Map.of()).get(info.getTableId());
        ChangelogSwitchInfo job = ChangelogWritePlan.writeIntent(table);
        if (snapshot == null || !snapshot.hasStagedReports() || snapshot.isPartialUpdate()
                || !snapshot.getChangelogMappings().isEmpty() || job == null
                || job.getState() != ChangelogSwitchInfo.State.PREPARED || job.getDbId() != dbId
                || job.getJobId() != info.getBaseOnlyJob() || job.getTableId() != info.getTableId()
                || !snapshot.getChangelogWritePlan().matches(transactionId, job)) {
            return sharedTime;
        }
        if (sharedTime == 0) {
            if (commitTSO > 0) {
                sharedTime = commitTSO;
            } else {
                try {
                    TSOService clock = env.getTSOService();
                    sharedTime = clock == null ? -1 : clock.tryAllocateStagedCommitTso(env);
                } catch (RuntimeException unavailable) {
                    return -1;
                }
            }
        }
        if (sharedTime <= 0 || sharedTime > TSOTimestamp.MAX_REAL_TSO) {
            return -1;
        }
        info.stageCommitTime(sharedTime);
        return sharedTime;
    }

    // Consult the same per-child, per-table snapshot used by PublishVersionDaemon.
    // A mapping is evidence against empty history, not a receipt for a durable event.
    // Never suppress publication or make a writer retry on account of the switch.
    void markBaseOnlyCommit(long writeTxnId, TableCommitInfo info, long jobId) {
        if (jobId <= 0) {
            return;
        }
        TxnWriteSchemaSnapshot snapshot = writeSchemas.getOrDefault(writeTxnId, ImmutableMap.of())
                .get(info.getTableId());
        boolean mapped = snapshot != null && !snapshot.getChangelogMappings().isEmpty();
        info.markBaseOnly(mapped ? 0 : jobId);
    }

    public synchronized TxnWriteSchemaSnapshot getWriteSchema(long writeTxnId, long tableId) {
        return writeSchemas.getOrDefault(writeTxnId, ImmutableMap.of()).get(tableId);
    }

    /**
     * Recreate a private hint from this exact root commit, also after journal replay.
     * It is never an activation proof. Missing or stale hints must not prevent base publication.
     */
    public TStagedChangelogPublish getStagedChangelogPublish(long writeTxnId) {
        TransactionStatus status = transactionStatus;
        if ((status != TransactionStatus.COMMITTED && status != TransactionStatus.VISIBLE)
                || writeTxnId != transactionId || writeTxnId <= 0 || !mayHaveStagedSource()
                || !subTxnIdToTableCommitInfo.isEmpty() || idToTableCommitInfos == null
                || idToTableCommitInfos.size() != 1 || errorReplicas == null || !errorReplicas.isEmpty()) {
            return null;
        }
        var root = writeSchemas.get(writeTxnId);
        if (root.size() != 1) {
            return null;
        }
        var entry = root.entrySet().iterator().next();
        var info = idToTableCommitInfos.get(entry.getKey());
        if (info == null || info.getTableId() != entry.getKey() || info.getBaseOnlyJob() <= 0
                || (commitTSO != -1 && commitTSO != info.getStagedCommitTso())) {
            return null;
        }
        return entry.getValue().stagedPublish(dbId, writeTxnId, info);
    }

    public synchronized Map<Long, ChangelogWriteMapping> getChangelogWriteMappings(long writeTxnId) {
        Map<Long, ChangelogWriteMapping> mappings = new TreeMap<>();
        writeSchemas.getOrDefault(writeTxnId, ImmutableMap.of()).values()
                .forEach(snapshot -> mappings.putAll(snapshot.getChangelogMappings()));
        return ImmutableMap.copyOf(mappings);
    }

    public synchronized void registerWriteSchema(long writeTxnId, TxnWriteSchemaSnapshot snapshot) {
        checkWriteSchemaRegistrationStatus();
        TxnWriteSchemaSnapshot previous = getWriteSchema(writeTxnId, snapshot.getTableId());
        if (previous != null) {
            Preconditions.checkState(previous.equals(snapshot),
                    "Write schema changed for transaction %s, table %s", writeTxnId, snapshot.getTableId());
            // Multiple plans can share one schema. A mixed retry permanently loses its binding,
            // regardless of arrival order, without rejecting either write.
            ChangelogWritePlan plan = previous.getChangelogWritePlan();
            if (plan != null && (!plan.equals(snapshot.getChangelogWritePlan())
                    || previous.hasStagedAttachment() != snapshot.hasStagedAttachment())) {
                putWriteSchema(writeTxnId, previous.forRegistration(null));
            }
            return;
        }
        Preconditions.checkState(transactionStatus == TransactionStatus.PREPARE,
                "Write schemas frozen for transaction %s (%s)", writeTxnId, transactionStatus);
        putWriteSchema(writeTxnId, snapshot.forRegistration(snapshot.getChangelogWritePlan()));
        loadedTblIndexes.computeIfAbsent(snapshot.getTableId(), id -> Sets.newHashSet(snapshot.getIndexIds()));
        if (snapshot.isPartialUpdate()) {
            isPartialUpdate = true;
            if (snapshot.getPartialSchema() != null) {
                txnSchemas.put(snapshot.getTableId(), snapshot.getPartialSchema());
            }
        }
    }

    Reports collectChangelogReports(OlapTable table) {
        TxnWriteSchemaSnapshot snapshot = writeSchemas.getOrDefault(transactionId, Map.of()).get(table.getId());
        if (snapshot == null || !snapshot.hasStagedAttachment() || subTxnIds != null
                || snapshot.isPartialUpdate() || !snapshot.getChangelogMappings().isEmpty()) {
            return null;
        }
        // A full-row sink can finish after its exact plan was installed. Keep
        // its original reports without manufacturing an active writer mapping.
        boolean installed = table.hasChangelog();
        ChangelogSwitchInfo job = installed ? table.getChangelogHandoffSource() : ChangelogWritePlan.writeIntent(table);
        ChangelogWritePlan plan = snapshot.getChangelogWritePlan();
        if (job == null || job.getState() != ChangelogSwitchInfo.State.PREPARED || job.getDbId() != dbId
                || (!installed && !job.matchesSource(table.getChangelogPeriodId(), table.getBaseSchemaVersion(),
                        table.getChangelogConfig()))
                || plan == null || !plan.matches(transactionId, job)
                || (installed && !plan.boundTo(table.getId(), snapshot.getIndexSchemaVersions()))
                || job.getPlacement().getSourceIndexId() != table.getBaseIndexId()) {
            return null;
        }
        return new Reports(snapshot, job);
    }

    // Called under the existing transaction monitor immediately before sealing the transaction.
    void installChangelogReports(List<Reports> reports) {
        if (transactionStatus != TransactionStatus.PREPARE || subTxnIds != null) {
            return;
        }
        for (Reports report : reports) {
            TxnWriteSchemaSnapshot result = report.result();
            if (result != null && writeSchemas.getOrDefault(transactionId, Map.of())
                    .get(result.getTableId()) == report.original()) {
                putWriteSchema(transactionId, result);
            }
        }
    }

    // Called before indexing a PRECOMMITTED record, including replay. Keep the
    // original report subset for diagnostics even when a partition is missing.
    void capturePrecommitPartitions() {
        sealedStreamTableId = sealedStreamTable();
        if (!mayHaveStagedSource() || idToTableCommitInfos == null) {
            return;
        }
        Map<Long, Set<Long>> partitions = new HashMap<>();
        writeSchemas.get(transactionId).forEach((tableId, snapshot) -> {
            TableCommitInfo info = idToTableCommitInfos.get(tableId);
            if (snapshot.hasStagedReports() && info != null && info.getTableId() == tableId
                    && info.getIdToPartitionCommitInfo() != null) {
                partitions.put(tableId, Set.copyOf(info.getIdToPartitionCommitInfo().keySet()));
            }
        });
        precommitPartitions = Map.copyOf(partitions);
    }

    // Called under the writer monitor or while reconstructing the running index.
    // Never inspect a mutable commit map from the activation worker. Require one
    // root sink, one declared destination and one matching nonempty commit entry.
    private long sealedStreamTable() {
        if (transactionStatus != TransactionStatus.PRECOMMITTED || sourceType != LoadJobSourceType.BACKEND_STREAMING
                || !mayHaveStagedSource() || subTxnIdToTableCommitInfo == null || !subTxnIdToTableCommitInfo.isEmpty()
                || idToTableCommitInfos == null || idToTableCommitInfos.size() != 1
                || tableIdList == null || tableIdList.size() != 1) {
            return 0;
        }
        var root = writeSchemas.get(transactionId);
        if (root.size() != 1) {
            return 0;
        }
        long id = root.values().iterator().next().getTableId();
        TableCommitInfo info = idToTableCommitInfos.get(id);
        return id > 0 && root.containsKey(id) && tableIdList.contains(id)
                && info != null && info.getTableId() == id && info.getIdToPartitionCommitInfo() != null
                && !info.getIdToPartitionCommitInfo().isEmpty() ? id : 0;
    }

    // Only a sealed root stream can be checked as an unversioned handoff candidate.
    // Read the immutable registration captured at precommit, never the live commit map.
    boolean isSealedChangelogStream(ChangelogSwitchInfo job) {
        return transactionStatus == TransactionStatus.PRECOMMITTED && sealedStreamTableId == job.getTableId()
                && subTxnIds == null && canCrossChangelogCut(job);
    }

    // A committed transaction at the provisional cut already
    // must be covered by the subsequent table-locked prefix sample. An open sink needs an attachment,
    // not just an observation of the job. It must still prove the events later.
    boolean canCrossChangelogCut(ChangelogSwitchInfo job) {
        TransactionStatus state = transactionStatus;
        if (state == TransactionStatus.COMMITTED) {
            return true;
        }
        if (state == TransactionStatus.PRECOMMITTED) {
            // After the sink has finished, no later report can fill a missing partition.
            Set<Long> expected = precommitPartitions.get(job.getTableId());
            ChangelogWritePlan.Probe probe = getChangelogProbe(job);
            if (expected == null || probe == null) {
                return false;
            }
            Set<Long> reported = Sets.newHashSet();
            probe.getTargets().values().forEach(pair -> reported.add(pair.getPartitionId()));
            return reported.equals(expected);
        }
        if (state != TransactionStatus.PREPARE || subTxnIds != null || sourceType == null
                || dbId != job.getDbId()) {
            return false;
        }
        Map<Long, Map<Long, TxnWriteSchemaSnapshot>> schemas = writeSchemas;
        if (schemas.size() != 1) {
            return false;
        }
        TxnWriteSchemaSnapshot snapshot = schemas.getOrDefault(transactionId, Map.of()).get(job.getTableId());
        return snapshot != null && snapshot.hasStagedAttachment()
                && snapshot.getChangelogWritePlan() != null
                && snapshot.getChangelogWritePlan().matches(transactionId, job);
    }

    ChangelogWritePlan.Probe getChangelogProbe(ChangelogSwitchInfo job) {
        if (getChangelogWriteStatus(job) != Status.BE_UNVERIFIED) {
            return null;
        }
        TxnWriteSchemaSnapshot snapshot = writeSchemas.getOrDefault(transactionId, Map.of()).get(job.getTableId());
        return snapshot == null ? null : snapshot.probe(transactionId, job);
    }

    // Final state is retained in the transaction journal and image. Do not recover a
    // version from the latest partition, a transaction id, or the publication time.
    public ChangelogWritePlan.Published getPublishedChangelogSource(ChangelogSwitchInfo job) {
        if (transactionStatus != TransactionStatus.VISIBLE || subTxnIds != null
                || !subTxnIdToTableCommitInfo.isEmpty() || !ChangelogWritePlan.isPreparingEnable(job)
                || job.getDbId() != dbId || writeSchemas.size() != 1 || errorReplicas == null
                || idToTableCommitInfos == null) {
            return null;
        }
        TxnWriteSchemaSnapshot snapshot = writeSchemas.getOrDefault(transactionId, Map.of()).get(job.getTableId());
        if (snapshot == null || snapshot.getChangelogWritePlan() == null) {
            return null;
        }
        ChangelogWritePlan.Probe probe = snapshot.probe(transactionId, job);
        TableCommitInfo info = idToTableCommitInfos.get(job.getTableId());
        if (probe == null || info == null || info.getTableId() != job.getTableId()
                || info.getIdToPartitionCommitInfo() == null) {
            return null;
        }
        long timestamp = info.getCommitTSO();
        // Another table in the same transaction may have a positive TSO. Only
        // the per-table marker authorizes inspection of pre-activation history.
        if (timestamp == -1 ? info.getBaseOnlyJob() != job.getJobId()
                : timestamp <= 0 || timestamp > TSOTimestamp.MAX_REAL_TSO || timestamp != commitTSO) {
            return null;
        }
        Map<Long, Long> versions = new HashMap<>();
        for (var entry : probe.getTargets().entrySet()) {
            long partitionId = entry.getValue().getPartitionId();
            Long start = job.getPartitionVersions().get(partitionId);
            PartitionCommitInfo partition = info.getPartitionCommitInfo(partitionId);
            if (errorReplicas.contains(entry.getKey()) || partition == null || start == null
                    || partition.getPartitionId() != partitionId || partition.isTempPartition()
                    || partition.getVersion() <= start || partition.getTso() != timestamp) {
                return null;
            }
            versions.put(partitionId, partition.getVersion());
        }
        // An unreported partition cannot be silently dropped from a multi-partition
        // transaction. The per-replica scan is necessary but not sufficient.
        if (!versions.keySet().equals(info.getIdToPartitionCommitInfo().keySet())) {
            return null;
        }
        long staged = info.getStagedCommitTso();
        if (staged != -1 && (staged <= 0 || staged > TSOTimestamp.MAX_REAL_TSO
                || (commitTSO != -1 && commitTSO != staged))) {
            return null;
        }
        return new ChangelogWritePlan.Published(probe, versions, timestamp, staged);
    }

    private void putWriteSchema(long writeTxnId, TxnWriteSchemaSnapshot snapshot) {
        Map<Long, TxnWriteSchemaSnapshot> tables = new TreeMap<>(
                writeSchemas.getOrDefault(writeTxnId, ImmutableMap.of()));
        tables.put(snapshot.getTableId(), snapshot);
        Map<Long, Map<Long, TxnWriteSchemaSnapshot>> all = new TreeMap<>(writeSchemas);
        all.put(writeTxnId, ImmutableMap.copyOf(tables));
        long target = fixedChangelogTarget();
        changeTrackedWrite(writeTxnId == transactionId && snapshot.getTableId() == target ? target : 0,
                () -> writeSchemas = ImmutableMap.copyOf(all));
    }

    // Read a single immutable schema map without taking the writer's monitor. A PREPARE can
    // register more writes even after the first matching sink. There is no txn-id watermark.
    public Status getChangelogWriteStatus(ChangelogSwitchInfo job) {
        TransactionStatus status = transactionStatus;
        if (status != null && status.isFinalStatus()) {
            return Status.FINISHED;
        }
        if (!ChangelogWritePlan.isPreparingEnable(job) || job.getDbId() != dbId
                || status == null || status == TransactionStatus.UNKNOWN || sourceType == null) {
            return Status.UNKNOWN;
        }
        boolean found = false;
        Map<Long, Map<Long, TxnWriteSchemaSnapshot>> schemas = writeSchemas;
        for (Map.Entry<Long, Map<Long, TxnWriteSchemaSnapshot>> entry : schemas.entrySet()) {
            TxnWriteSchemaSnapshot snapshot = entry.getValue().get(job.getTableId());
            if (snapshot != null) {
                ChangelogWritePlan plan = snapshot.getChangelogWritePlan();
                if (plan == null || !plan.matches(entry.getKey(), job)) {
                    return Status.LEGACY_OR_STALE;
                }
                found = true;
            }
        }
        if (!found) {
            long sealed = sealedStreamTableId;
            if (status == TransactionStatus.PRECOMMITTED && sealed > 0 && sealed != job.getTableId()
                    && subTxnIds == null) {
                return Status.UNRELATED;
            }
            // TransactionEntry appends tables and multi-table Stream Load replaces the list
            // at commit. Never traverse the mutable list to exclude these transactions.
            if (status != TransactionStatus.COMMITTED && (sourceType == LoadJobSourceType.INSERT_STREAMING
                    || sourceType == LoadJobSourceType.BACKEND_STREAMING)) {
                return Status.MAY_JOIN;
            }
            // Forwarded multi-statement INSERT can supply child table IDs only in the
            // commit request. The parent's original list is then incomplete, also on replay.
            if (subTxnIds != null) {
                return Status.UNKNOWN;
            }
            List<Long> tables = tableIdList;
            if (tables == null || tables.isEmpty() || tables.contains(job.getTableId())) {
                return Status.UNKNOWN;
            }
            return Status.UNRELATED;
        }
        if (status == TransactionStatus.PREPARE) {
            return Status.COLLECTING;
        }
        // Publish may prune the child list concurrently. A snapshot of registrations alone
        // cannot prove the set of children complete, so never enumerate that mutable list.
        if (subTxnIds != null || schemas.size() != 1 || !schemas.containsKey(transactionId)) {
            return Status.UNKNOWN;
        }
        return Status.BE_UNVERIFIED;
    }

    private void checkWriteSchemaRegistrationStatus() {
        Preconditions.checkState(transactionStatus == TransactionStatus.PREPARE
                        || transactionStatus == TransactionStatus.PRECOMMITTED
                        || transactionStatus == TransactionStatus.COMMITTED
                        || transactionStatus == TransactionStatus.VISIBLE,
                "Cannot register write schemas for transaction %s (%s)", transactionId, transactionStatus);
    }

    @Override
    public void gsonPostProcess() throws IOException {
        Map<Long, Map<Long, TxnWriteSchemaSnapshot>> snapshots = new TreeMap<>();
        writeSchemas.forEach((txnId, tables) -> snapshots.put(txnId, ImmutableMap.copyOf(tables)));
        writeSchemas = ImmutableMap.copyOf(snapshots);
        // Mixed-version logs can contain the old base-only marker alongside a
        // dispatch mapping. On recovery only revoke a marker, never infer one.
        if (!writeSchemas.isEmpty()) {
            if (idToTableCommitInfos != null) {
                for (TableCommitInfo info : idToTableCommitInfos.values()) {
                    if (info != null) {
                        markBaseOnlyCommit(transactionId, info, info.getBaseOnlyJob());
                    }
                }
            }
            subTxnIdToTableCommitInfo.forEach((id, info) -> markBaseOnlyCommit(id, info, info.getBaseOnlyJob()));
        }
    }

    public TransactionState() {
        this.dbId = -1;
        this.tableIdList = Lists.newArrayList();
        this.transactionId = -1;
        this.label = "";
        this.idToTableCommitInfos = Maps.newHashMap();
        // mocked, to avoid NPE
        this.txnCoordinator = new TxnCoordinator(TxnSourceType.FE, 0, "127.0.0.1", System.currentTimeMillis());
        this.transactionStatus = TransactionStatus.PREPARE;
        this.sourceType = LoadJobSourceType.FRONTEND;
        this.prepareTime = -1;
        this.preCommitTime = -1;
        this.commitTime = -1;
        this.finishTime = -1;
        this.reason = "";
        this.errorReplicas = Sets.newHashSet();
        this.publishVersionTasks = Maps.newHashMap();
        this.hasSendTask = false;
        this.visibleLatch = new CountDownLatch(1);
        this.commitTSO = -1;
    }

    public TransactionState(long dbId, List<Long> tableIdList, long transactionId, String label, TUniqueId requestId,
            LoadJobSourceType sourceType, TxnCoordinator txnCoordinator, long callbackId, long timeoutMs) {
        this.dbId = dbId;
        this.tableIdList = (tableIdList == null ? Lists.newArrayList() : tableIdList);
        this.transactionId = transactionId;
        this.label = label;
        this.requestId = requestId;
        this.idToTableCommitInfos = Maps.newHashMap();
        this.txnCoordinator = txnCoordinator;
        this.transactionStatus = TransactionStatus.PREPARE;
        this.sourceType = sourceType;
        this.prepareTime = -1;
        this.preCommitTime = -1;
        this.commitTime = -1;
        this.finishTime = -1;
        this.reason = "";
        this.errorReplicas = Sets.newHashSet();
        this.publishVersionTasks = Maps.newHashMap();
        this.hasSendTask = false;
        this.visibleLatch = new CountDownLatch(1);
        this.callbackId = callbackId;
        this.timeoutMs = timeoutMs;
        this.commitTSO = -1;
    }

    //for TxnInfoPB convert to TransactionState
    public TransactionState(long dbId, List<Long> tableIdList, long transactionId, String label, TUniqueId requestId,
            LoadJobSourceType sourceType, TxnCoordinator txnCoordinator, TransactionStatus transactionStatus,
            String reason, long callbackId, long timeoutMs, TxnCommitAttachment txnCommitAttachment, long prepareTime,
            long preCommitTime, long commitTime, long finishTime) {
        this(dbId, tableIdList, transactionId, label, requestId, sourceType, txnCoordinator, callbackId, timeoutMs);

        this.transactionStatus = transactionStatus;
        this.prepareTime = prepareTime;
        this.preCommitTime = preCommitTime;
        this.commitTime = commitTime;
        this.finishTime = finishTime;
        this.reason = reason;
        this.txnCommitAttachment = txnCommitAttachment;
    }

    public void setCommitTSO(long commitTSO) {
        revokeStagedRange();
        this.commitTSO = commitTSO;
    }

    public void addSubTxnTableCommitInfo(SubTransactionState subTransactionState, TableCommitInfo tableCommitInfo) {
        revokeStagedRange();
        subTxnIdToTableCommitInfo.put(subTransactionState.getSubTransactionId(), tableCommitInfo);
    }

    public void setErrorReplicas(Set<Long> newErrorReplicas) {
        revokeStagedRange();
        this.errorReplicas = newErrorReplicas;
    }

    public void addPublishVersionTask(Long backendId, PublishVersionTask task) {
        if (this.subTxnIds == null) {
            this.publishVersionTasks.put(backendId, Lists.newArrayList(task));
        } else {
            this.publishVersionTasks.computeIfAbsent(backendId, k -> Lists.newArrayList()).add(task);
        }
    }

    public void setSendedTask() {
        this.hasSendTask = true;
        updateSendTaskTime();
    }

    public void updateSendTaskTime() {
        this.publishCount++;
        this.lastPublishVersionTime = System.currentTimeMillis();
        if (this.firstPublishVersionTime <= 0) {
            this.firstPublishVersionTime = lastPublishVersionTime;
        }
    }

    public long getFirstPublishVersionTime() {
        return firstPublishVersionTime;
    }

    public long getLastPublishVersionTime() {
        return this.lastPublishVersionTime;
    }

    public long getPublishCount() {
        return publishCount;
    }

    public boolean hasSendTask() {
        return this.hasSendTask;
    }

    public TUniqueId getRequestId() {
        return requestId;
    }

    public void setTransactionId(long transactionId) {
        this.transactionId = transactionId;
    }

    public long getTransactionId() {
        return transactionId;
    }

    public String getLabel() {
        return this.label;
    }

    public TxnCoordinator getCoordinator() {
        return txnCoordinator;
    }

    public TransactionStatus getTransactionStatus() {
        return transactionStatus;
    }

    public long getPrepareTime() {
        return prepareTime;
    }

    public long getPreCommitTime() {
        return preCommitTime;
    }

    public long getCommitTime() {
        return commitTime;
    }

    public long getFinishTime() {
        return finishTime;
    }

    public String getReason() {
        return reason;
    }

    public TransactionStatus getPreStatus() {
        return this.preStatus;
    }

    public TxnCommitAttachment getTxnCommitAttachment() {
        return txnCommitAttachment;
    }

    public long getCallbackId() {
        return callbackId;
    }

    public void setCallbackId(long callbackId) {
        this.callbackId = callbackId;
    }

    public long getTimeoutMs() {
        return timeoutMs;
    }

    public void setErrorLogUrl(String errorLogUrl) {
        this.errorLogUrl = errorLogUrl;
    }

    public String getErrorLogUrl() {
        return errorLogUrl;
    }

    public long getLastPublishLogTime() {
        return lastPublishLogTime;
    }

    public void setLastPublishLogTime(long lastPublishLogTime) {
        this.lastPublishLogTime = lastPublishLogTime;
    }

    public synchronized void setTransactionStatus(TransactionStatus transactionStatus) {
        revokeStagedRange();
        // status changed
        this.preStatus = this.transactionStatus;
        this.transactionStatus = transactionStatus;
        if (preStatus == TransactionStatus.PRECOMMITTED && transactionStatus != TransactionStatus.PRECOMMITTED) {
            precommitPartitions = Map.of();
            sealedStreamTableId = 0;
        }

        // after status changed
        if (transactionStatus == TransactionStatus.VISIBLE) {
            if (MetricRepo.isInit) {
                MetricRepo.COUNTER_TXN_SUCCESS.increase(1L);
            }
        } else if (transactionStatus == TransactionStatus.ABORTED) {
            if (MetricRepo.isInit) {
                MetricRepo.COUNTER_TXN_FAILED.increase(1L);
            }
        }
    }

    public void beforeStateTransform(TransactionStatus transactionStatus) throws TransactionException {
        // before status changed
        callback = Env.getCurrentGlobalTransactionMgr().getCallbackFactory().getCallback(callbackId);
        if (callback != null) {
            switch (transactionStatus) {
                case ABORTED:
                    callback.beforeAborted(this);
                    break;
                case COMMITTED:
                    callback.beforeCommitted(this);
                    break;
                default:
                    break;
            }
        } else if (callback == null && callbackId > 0) {
            switch (transactionStatus) {
                case COMMITTED:
                    // Maybe listener has been deleted. The txn need to be aborted later.
                    throw new TransactionException(
                            "Failed to commit txn when callback " + callbackId + "could not be found");
                default:
                    break;
            }
        }
    }

    public void afterStateTransform(TransactionStatus transactionStatus, boolean txnOperated) throws UserException {
        afterStateTransform(transactionStatus, txnOperated, null);
    }

    public void afterStateTransform(TransactionStatus transactionStatus,
            boolean txnOperated, String txnStatusChangeReason) throws UserException {
        // after status changed
        if (callback == null) {
            callback = Env.getCurrentGlobalTransactionMgr().getCallbackFactory().getCallback(callbackId);
        }
        if (callback != null) {
            switch (transactionStatus) {
                case ABORTED:
                    callback.afterAborted(this, txnOperated, txnStatusChangeReason);
                    break;
                case COMMITTED:
                    callback.afterCommitted(this, txnOperated);
                    break;
                case VISIBLE:
                    callback.afterVisible(this, txnOperated);
                    break;
                default:
                    break;
            }
        }
    }

    public void replaySetTransactionStatus() {
        TxnStateChangeCallback callback = Env.getCurrentGlobalTransactionMgr().getCallbackFactory()
                .getCallback(callbackId);
        if (callback != null) {
            if (transactionStatus == TransactionStatus.ABORTED) {
                callback.replayOnAborted(this);
            } else if (transactionStatus == TransactionStatus.COMMITTED) {
                callback.replayOnCommitted(this);
            } else if (transactionStatus == TransactionStatus.VISIBLE) {
                callback.replayOnVisible(this);
            }
        }
    }

    public void countdownVisibleLatch() {
        this.visibleLatch.countDown();
    }

    public void waitTransactionVisible(long timeoutMillis) throws InterruptedException {
        this.visibleLatch.await(timeoutMillis, TimeUnit.MILLISECONDS);
    }

    public void setPrepareTime(long prepareTime) {
        this.prepareTime = prepareTime;
    }

    public void setPreCommitTime(long preCommitTime) {
        this.preCommitTime = preCommitTime;
    }

    public void setCommitTime(long commitTime) {
        this.commitTime = commitTime;
    }

    public void setFinishTime(long finishTime) {
        this.finishTime = finishTime;
    }

    public void setReason(String reason) {
        this.reason = Strings.nullToEmpty(reason);
    }

    public Set<Long> getErrorReplicas() {
        return invalidateStagedRange == null ? errorReplicas : Collections.unmodifiableSet(errorReplicas);
    }

    public long getDbId() {
        return dbId;
    }

    // TODO should we add a lock between addTableId, removeTableId and getTableIdList?
    public void addTableId(long tableId) {
        changeTrackedWrite(() -> this.tableIdList.add(tableId));
    }

    public void removeTableId(long tableId) {
        Preconditions.checkState(this.tableIdList.size() > 0, "table id list is empty");
        Preconditions.checkState(this.tableIdList.get(this.tableIdList.size() - 1) == tableId,
                "table id is not match, expect: %s, actual: %s", tableId,
                this.tableIdList.get(this.tableIdList.size() - 1));
        changeTrackedWrite(() -> this.tableIdList.remove(this.tableIdList.size() - 1));
    }

    public void setTableIdList(List<Long> tableIdList) {
        changeTrackedWrite(() -> this.tableIdList = tableIdList);
    }

    public List<Long> getTableIdList() {
        return tableIdList;
    }

    public Map<Long, TableCommitInfo> getIdToTableCommitInfos() {
        return invalidateStagedRange == null ? idToTableCommitInfos : Collections.unmodifiableMap(idToTableCommitInfos);
    }

    public Map<Long, TableCommitInfo> getSubTxnIdToTableCommitInfo() {
        return invalidateStagedRange == null ? subTxnIdToTableCommitInfo
                : Collections.unmodifiableMap(subTxnIdToTableCommitInfo);
    }

    public void putIdToTableCommitInfo(long tableId, TableCommitInfo tableCommitInfo) {
        if (sealedStreamTableId != 0) {
            changeTrackedWrite(() -> idToTableCommitInfos.put(tableId, tableCommitInfo));
        } else {
            revokeStagedRange();
            idToTableCommitInfos.put(tableId, tableCommitInfo);
        }
    }

    public TableCommitInfo getTableCommitInfo(long tableId) {
        return this.idToTableCommitInfos.get(tableId);
    }

    public void setTxnCommitAttachment(TxnCommitAttachment txnCommitAttachment) {
        this.txnCommitAttachment = txnCommitAttachment;
    }

    // return true if txn is in final status and label is expired
    public boolean isExpired(long currentMillis) {
        if (!transactionStatus.isFinalStatus()) {
            return false;
        }
        long expireTime = Config.label_keep_max_second;
        if (isShortTxn()) {
            expireTime = Config.streaming_label_keep_max_second;
        }
        return (currentMillis - finishTime) / 1000 > expireTime;
    }

    // Return true if this txn is related to streaming load/insert/routine load task.
    // We call these tasks "Short" tasks because they will be cleaned up in a short time after they are finished.
    public boolean isShortTxn() {
        return sourceType == LoadJobSourceType.BACKEND_STREAMING || sourceType == LoadJobSourceType.INSERT_STREAMING
                || sourceType == LoadJobSourceType.ROUTINE_LOAD_TASK;
    }

    // return true if txn is running but timeout
    public boolean isTimeout(long currentMillis) {
        return (transactionStatus == TransactionStatus.PREPARE
                && currentMillis - prepareTime > timeoutMs)
                || (transactionStatus == TransactionStatus.PRECOMMITTED
                && currentMillis - preCommitTime > preCommittedTimeoutMs);
    }

    public synchronized void refreshLoadedTableIndexesAfterVisible(OlapTable table) {
        // Ordinary visibility processing refreshes these indexes immediately after registration.
        // An identical refresh must leave the range available. A different set retires it first.
        boolean watched = invalidateStagedRange != null && hasDeferredChangelog();
        Set<Long> indexIds = watched ? Sets.newHashSet()
                : loadedTblIndexes.computeIfAbsent(table.getId(), k -> Sets.newHashSet());
        indexIds.clear();
        indexIds.addAll(table.getIndexIdToMeta(true).keySet());
        // Use the original sink schema. A retry can revoke the staged plan and its reports
        // without adding the new companion to the set of indexes this transaction wrote.
        if (table.getChangelogPeriodId() > 0 && subTxnIds == null && table.getBaseIndexMeta() != null) {
            var snapshot = writeSchemas.getOrDefault(transactionId, Map.of()).get(table.getId());
            long companion = table.getBaseIndexMeta().getChangelogIndexId();
            if (companion > 0 && snapshot != null
                    && snapshot.getIndexIds().contains(table.getBaseIndexId())
                    && !snapshot.getIndexIds().contains(companion) && snapshot.getChangelogMappings().isEmpty()) {
                indexIds.remove(companion);
            }
        }
        if (watched && !indexIds.equals(loadedTblIndexes.get(table.getId()))) {
            revokeStagedRange();
            loadedTblIndexes.put(table.getId(), indexIds);
        }
    }

    public Map<Long, Set<Long>> getLoadedTblIndexes() {
        if (invalidateStagedRange == null || !hasDeferredChangelog()) {
            return loadedTblIndexes;
        }
        Map<Long, Set<Long>> copy = new HashMap<>();
        loadedTblIndexes.forEach((id, indexes) -> copy.put(id, Set.copyOf(indexes)));
        return Map.copyOf(copy);
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder("TransactionState. ");
        sb.append("transaction id: ").append(transactionId);
        sb.append(", label: ").append(label);
        sb.append(", db id: ").append(dbId);
        sb.append(", table id list: ").append(StringUtils.join(tableIdList, ","));
        sb.append(", callback id: ").append(callbackId);
        sb.append(", coordinator: ").append(txnCoordinator);
        sb.append(", transaction status: ").append(transactionStatus);
        sb.append(", error replicas num: ").append(errorReplicas.size());
        sb.append(", replica ids: ").append(Joiner.on(",").join(errorReplicas.stream().limit(5).toArray()));
        sb.append(", prepare time: ").append(prepareTime);
        sb.append(", commit time: ").append(commitTime);
        sb.append(", finish time: ").append(finishTime);
        sb.append(", reason: ").append(reason);
        if (txnCommitAttachment != null) {
            sb.append(", attachment: ").append(txnCommitAttachment);
        }
        if (idToTableCommitInfos != null && !idToTableCommitInfos.isEmpty()) {
            sb.append(", table commit info: ").append(idToTableCommitInfos);
        }
        if (subTxnIds != null) {
            sb.append(", sub txn ids: ").append(subTxnIds);
        }
        if (!subTxnIdToTableCommitInfo.isEmpty()) {
            sb.append(", sub txn table commit info: ").append(subTxnIdToTableCommitInfo);
        }
        if (commitTSO > 0) {
            sb.append(", commit tso: ").append(commitTSO);
        }
        return sb.toString();
    }

    public String toJson() {
        return GsonUtils.GSON.toJson(this);
    }

    public LoadJobSourceType getSourceType() {
        return sourceType;
    }

    public Map<Long, List<PublishVersionTask>> getPublishVersionTasks() {
        return publishVersionTasks;
    }

    public boolean isPublishTimeout() {
        // the max timeout is Config.publish_version_timeout_second * 2;
        long timeoutMillis = Config.publish_version_timeout_second * 1000;
        if (prolongPublishTimeout) {
            timeoutMillis *= 2;
        }
        return System.currentTimeMillis() - lastPublishVersionTime > timeoutMillis;
    }

    public void prolongPublishTimeout() {
        this.prolongPublishTimeout = true;
        LOG.info("prolong the timeout of publish version task for transaction: {}", transactionId);
    }

    @Override
    public void write(DataOutput out) throws IOException {
        Text.writeString(out, GsonUtils.GSON.toJson(this));
    }

    public static TransactionState read(DataInput in) throws IOException {
        String json = Text.readString(in);
        return GsonUtils.GSON.fromJson(json, TransactionState.class);
    }

    public Map<Long, Map<Long, Long>> getTableIdToTabletDeltaRows() {
        return tableIdToTabletDeltaRows;
    }

    // PublishVersionDaemon calls this without any other lock. The monitor keeps it from changing the map
    // while a commit or finish is serializing this state for the edit log under the same monitor.
    public synchronized void setTableIdToTabletDeltaRows(Map<Long, Map<Long, Long>> tableIdToTabletDeltaRows) {
        this.tableIdToTabletDeltaRows.putAll(tableIdToTabletDeltaRows);
    }

    public void setErrorMsg(String errMsg) {
        this.errMsg = errMsg;
    }

    public void clearErrorMsg() {
        this.errMsg = "";
    }

    public String getErrMsg() {
        return this.errMsg;
    }

    // reduce memory
    public synchronized void pruneAfterVisible() {
        publishVersionTasks.clear();
        tableIdToTabletDeltaRows.clear();
        involvedBackends.clear();
        txnSchemas.clear();
    }

    public boolean isPartialUpdate() {
        return isPartialUpdate;
    }

    PartialUpdateSchema getTxnSchema(long id) {
        return txnSchemas.get(id);
    }

    public boolean checkSchemaCompatibility(OlapTable olapTable) {
        PartialUpdateSchema schema = txnSchemas.get(olapTable.getId());
        if (schema == null || schema.isCompatibleWith(olapTable.getIndexMetaByIndexId(olapTable.getBaseIndexId()))) {
            return true;
        }
        LOG.warn("Check schema compatibility failed, txnId={}, table={}", transactionId, olapTable.getName());
        return false;
    }

    public void setSubTxnIds(List<Long> subTxnIds) {
        changeTrackedWrite(() -> this.subTxnIds = subTxnIds);
    }

    public TableCommitInfo getTableCommitInfoBySubTxnId(long subTxnId) {
        return subTxnIdToTableCommitInfo.get(subTxnId);
    }

    public List<TableCommitInfo> getSubTxnTableCommitInfos() {
        List<TableCommitInfo> tableCommitInfos = new ArrayList<>();
        for (Long subTxnId : subTxnIds) {
            TableCommitInfo tableCommitInfo = subTxnIdToTableCommitInfo.get(subTxnId);
            if (tableCommitInfo != null) {
                tableCommitInfos.add(tableCommitInfo);
            }
        }
        return tableCommitInfos;
    }
}

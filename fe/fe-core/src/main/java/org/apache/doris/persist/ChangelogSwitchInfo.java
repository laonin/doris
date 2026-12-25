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

package org.apache.doris.persist;

import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.common.Config;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.io.Writable;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.transaction.ChangelogWriteMapping;
import org.apache.doris.tso.TSOTimestamp;

import com.google.common.base.Preconditions;
import com.google.gson.annotations.SerializedName;
import lombok.AllArgsConstructor;
import lombok.EqualsAndHashCode;
import lombok.Getter;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;

/**
 * Preparation and cancellation never change recording. Only a distinct durable DISABLED
 * decision can retire a period on replay. The preparation writer cannot submit that decision.
 * Job ids are allocated by the FE id generator, independently of retention generations.
 * A cancelled intent remains as a fence against late replies, including after a checkpoint.
 */
public final class ChangelogSwitchInfo implements Writable {
    public enum State {
        PREPARING, PREPARED, CANCELLED, CLEANED, DISABLED
    }

    /** Exact bounds of the retired period. An absent commit denotes a proven empty partition. */
    public static final class ClosedPeriod {
        @Getter
        @SerializedName("start")
        private final long startTso;
        @Getter
        @SerializedName("end")
        private final long endTso;
        @Getter
        @SerializedName("baseIndex")
        private final long baseIndexId;
        @Getter
        @SerializedName("index")
        private final long indexId;
        @SerializedName("commits")
        private final Map<Long, Long> lastCommits;

        ClosedPeriod(long startTso, long endTso, long baseIndexId, long indexId, Map<Long, Long> lastCommits) {
            this.startTso = startTso;
            this.endTso = endTso;
            this.baseIndexId = baseIndexId;
            this.indexId = indexId;
            this.lastCommits = Map.copyOf(lastCommits);
        }

        public Map<Long, Long> getLastCommits() {
            return Collections.unmodifiableMap(lastCommits);
        }
    }

    @Getter
    @SerializedName("closedPeriod")
    private final ClosedPeriod closedPeriod;

    public enum CancelReason {
        PREPARATION_FAILED, TIMEOUT
    }

    /** The base replica id is the key. Never redirect a retry to the current replica owner. */
    @Getter
    @AllArgsConstructor
    @EqualsAndHashCode
    public static final class ReplicaPair {
        @SerializedName("partition")
        private final long partitionId;
        @SerializedName("base")
        private final long baseTabletId;
        @SerializedName("be")
        private final long backendId;
        @SerializedName("path")
        private final long pathHash;
        @SerializedName("tablet")
        private final long companionId;
        @SerializedName("replica")
        private final long replicaId;
    }

    // One compact Thrift create template per partition, shared by all of its replicas.
    // Keeping it after cancellation lets a new leader clean up without the old table schema.
    @EqualsAndHashCode
    public static final class Placement {
        @SerializedName("index")
        @Getter
        private final long indexId;
        @SerializedName("templates")
        private final Map<Long, String> templates;
        @SerializedName("pairs")
        private final Map<Long, ReplicaPair> pairs;

        @Getter
        @SerializedName("sourceIndex")
        private final long sourceIndexId;
        @Getter
        @SerializedName("mapping")
        private final ChangelogWriteMapping mapping;

        public Placement(long indexId, Map<Long, String> templates, Map<Long, ReplicaPair> pairs) {
            this(indexId, templates, pairs, 0, null);
        }

        public Placement(long indexId, Map<Long, String> templates, Map<Long, ReplicaPair> pairs,
                long sourceIndexId, ChangelogWriteMapping mapping) {
            Preconditions.checkArgument((sourceIndexId == 0 && mapping == null)
                    || (sourceIndexId > 0 && sourceIndexId != indexId && mapping != null));
            this.sourceIndexId = sourceIndexId;
            this.mapping = mapping;
            Preconditions.checkArgument(indexId > 0 && !templates.isEmpty() && !pairs.isEmpty());
            this.indexId = indexId;
            this.templates = Map.copyOf(templates);
            this.pairs = Map.copyOf(pairs);
        }

        public String getTemplate(long partitionId) {
            return templates.get(partitionId);
        }

        public Map<Long, ReplicaPair> getPairs() {
            return Collections.unmodifiableMap(pairs);
        }
    }

    // Only the boundary survives a change of leader. Replica receipts and transaction
    // observations must be collected again against the current table and placement.
    @EqualsAndHashCode
    public static final class FrozenCut {
        @Getter
        @SerializedName("lowerBound")
        private final long lowerBound;
        @SerializedName("committed")
        private final Map<Long, Long> committed;

        private FrozenCut(long lowerBound, Map<Long, Long> committed) {
            this.lowerBound = lowerBound;
            this.committed = Map.copyOf(committed);
        }

        public Map<Long, Long> getCommitted() {
            return Collections.unmodifiableMap(committed);
        }

        private boolean validFor(Map<Long, Long> starts) {
            if (lowerBound <= 0 || lowerBound > TSOTimestamp.MAX_REAL_TSO || committed == null
                    || starts == null || starts.isEmpty() || !committed.keySet().equals(starts.keySet())) {
                return false;
            }
            for (Map.Entry<Long, Long> entry : starts.entrySet()) {
                Long end = committed.get(entry.getKey());
                if (entry.getKey() == null || entry.getKey() <= 0 || entry.getValue() == null
                        || entry.getValue() < 1 || end == null || end < entry.getValue() || end == Long.MAX_VALUE) {
                    return false;
                }
            }
            return true;
        }
    }

    // Legacy PREPARED records have neither field and may already have materialized private events.
    @SerializedName("awaitingCut")
    private final boolean awaitingCut;
    @Getter
    @SerializedName("frozenCut")
    private final FrozenCut frozenCut;

    @SerializedName("placement")
    @Getter
    private final Placement placement;
    @SerializedName("db")
    private final long dbId;
    @SerializedName("table")
    private final long tableId;
    @SerializedName("job")
    private final long jobId;
    @SerializedName("period")
    private final long sourcePeriodId;
    @Getter
    @SerializedName("created")
    private final long createTimeMs;
    @Getter
    @SerializedName("timeoutSeconds")
    private final int timeoutSeconds;
    @Getter
    @SerializedName("cancelReason")
    private final CancelReason cancelReason;
    @Getter
    @SerializedName("finished")
    private final long finishTimeMs;
    @Getter
    @SerializedName("schemaVersion")
    private final int schemaVersion;
    @SerializedName("partitionVersions")
    private final Map<Long, Long> partitionVersions;
    @SerializedName("source")
    private final ChangelogConfig source;
    @SerializedName("target")
    private final ChangelogConfig target;
    @SerializedName("state")
    private final State state;

    public ChangelogSwitchInfo(long dbId, long tableId, long jobId, long sourcePeriodId, int schemaVersion,
            Map<Long, Long> partitionVersions, ChangelogConfig source, ChangelogConfig target) {
        this(dbId, tableId, jobId, sourcePeriodId, schemaVersion, partitionVersions,
                source, target, State.PREPARING, null, System.currentTimeMillis(), -1,
                Config.alter_table_timeout_second, null);
    }

    private ChangelogSwitchInfo(long dbId, long tableId, long jobId, long sourcePeriodId, int schemaVersion,
            Map<Long, Long> partitionVersions, ChangelogConfig source, ChangelogConfig target, State state,
            Placement placement, long createTimeMs, long finishTimeMs, int timeoutSeconds, CancelReason cancelReason) {
        this(dbId, tableId, jobId, sourcePeriodId, schemaVersion, partitionVersions, source, target, state,
                placement, createTimeMs, finishTimeMs, timeoutSeconds, cancelReason, null, false, null);
    }

    private ChangelogSwitchInfo(long dbId, long tableId, long jobId, long sourcePeriodId, int schemaVersion,
            Map<Long, Long> partitionVersions, ChangelogConfig source, ChangelogConfig target, State state,
            Placement placement, long createTimeMs, long finishTimeMs, int timeoutSeconds, CancelReason cancelReason,
            ClosedPeriod closedPeriod, boolean awaitingCut, FrozenCut frozenCut) {
        this.closedPeriod = closedPeriod;
        this.awaitingCut = awaitingCut;
        this.frozenCut = frozenCut;
        Preconditions.checkArgument(dbId > 0 && tableId > 0 && jobId > 0 && sourcePeriodId >= 0);
        Preconditions.checkArgument(source.isEnable() != target.isEnable());
        Preconditions.checkArgument(!target.isEnable() || target.getTtlSeconds() > 0);
        this.dbId = dbId;
        this.tableId = tableId;
        this.jobId = jobId;
        this.sourcePeriodId = sourcePeriodId;
        this.schemaVersion = schemaVersion;
        this.partitionVersions = Map.copyOf(partitionVersions);
        this.source = new ChangelogConfig(source);
        this.target = new ChangelogConfig(target);
        this.state = state;
        this.placement = placement;
        this.createTimeMs = createTimeMs;
        this.timeoutSeconds = timeoutSeconds;
        this.cancelReason = cancelReason;
        this.finishTimeMs = finishTimeMs;
    }

    public ChangelogSwitchInfo withPlacement(Placement plan) {
        Preconditions.checkState(state == State.PREPARING && target.isEnable() && placement == null);
        Preconditions.checkArgument(plan.templates.keySet().equals(partitionVersions.keySet()));
        return new ChangelogSwitchInfo(dbId, tableId, jobId, sourcePeriodId, schemaVersion,
                partitionVersions, source, target, state, plan, createTimeMs, finishTimeMs,
                timeoutSeconds, cancelReason);
    }

    public ChangelogSwitchInfo cleaned() {
        Preconditions.checkState(state == State.CANCELLED && placement != null);
        return new ChangelogSwitchInfo(dbId, tableId, jobId, sourcePeriodId, schemaVersion,
                partitionVersions, source, target, State.CLEANED, placement, createTimeMs,
                System.currentTimeMillis(), timeoutSeconds, cancelReason, null, false, frozenCut);
    }

    public boolean isPreparing() {
        return state == State.PREPARING || state == State.PREPARED;
    }

    public boolean isReleased() {
        return state == State.DISABLED || state == State.CLEANED || (state == State.CANCELLED && placement == null);
    }

    public ChangelogSwitchInfo prepared() {
        Preconditions.checkState(state == State.PREPARING && placement != null && target.isEnable());
        return new ChangelogSwitchInfo(dbId, tableId, jobId, sourcePeriodId, schemaVersion,
                partitionVersions, source, target, State.PREPARED, placement, createTimeMs, -1,
                timeoutSeconds, null, null, true, null);
    }

    public boolean isAwaitingCut() {
        return state == State.PREPARED && awaitingCut && frozenCut == null;
    }

    public boolean hasValidFrozenCut() {
        return state == State.PREPARED && !awaitingCut && frozenCut != null && frozenCut.validFor(partitionVersions);
    }

    public ChangelogSwitchInfo withFrozenCut(long lowerBound, Map<Long, Long> committed) {
        Preconditions.checkState(isAwaitingCut());
        FrozenCut cut = new FrozenCut(lowerBound, committed);
        Preconditions.checkArgument(cut.validFor(partitionVersions));
        return new ChangelogSwitchInfo(dbId, tableId, jobId, sourcePeriodId, schemaVersion,
                partitionVersions, source, target, state, placement, createTimeMs, finishTimeMs,
                timeoutSeconds, null, null, false, cut);
    }

    public boolean expiredAt(long nowMs) {
        // Older journals have no deadline. Never infer one from the new leader's configuration.
        return isPreparing() && timeoutSeconds > 0 && createTimeMs > 0 && nowMs >= createTimeMs
                && nowMs - createTimeMs >= timeoutSeconds * 1000L;
    }

    public ChangelogSwitchInfo cancelled() {
        return cancelled(CancelReason.PREPARATION_FAILED);
    }

    public ChangelogSwitchInfo cancelled(CancelReason reason) {
        Preconditions.checkState(isPreparing());
        return new ChangelogSwitchInfo(dbId, tableId, jobId, sourcePeriodId, schemaVersion,
                partitionVersions, source, target, State.CANCELLED, placement, createTimeMs,
                placement == null ? System.currentTimeMillis() : -1, timeoutSeconds,
                Objects.requireNonNull(reason), null, false, frozenCut);
    }

    public long getDbId() {
        return dbId;
    }

    public long getTableId() {
        return tableId;
    }

    public long getJobId() {
        return jobId;
    }

    public State getState() {
        return state;
    }

    public long getSourcePeriodId() {
        return sourcePeriodId;
    }

    public long getTargetPeriodId() {
        return target.isEnable() ? jobId : 0;
    }

    public Map<Long, Long> getPartitionVersions() {
        return Collections.unmodifiableMap(partitionVersions);
    }

    public ChangelogConfig getTarget() {
        return new ChangelogConfig(target);
    }

    public boolean matchesSource(long periodId, int version, ChangelogConfig config) {
        return periodId == sourcePeriodId && schemaVersion == version && source.equals(config);
    }

    // Journal representation only. Never turn a preflight result into a live disable operation.
    ChangelogSwitchInfo disabled(ClosedPeriod period) {
        Preconditions.checkState(state == State.PREPARING && !target.isEnable() && placement == null);
        ChangelogSwitchInfo decision = new ChangelogSwitchInfo(dbId, tableId, jobId, sourcePeriodId,
                schemaVersion, partitionVersions, source, target, State.DISABLED, null, createTimeMs,
                TSOTimestamp.extractPhysicalTime(period.endTso), timeoutSeconds, null, period, false, null);
        Preconditions.checkArgument(decision.follows(this));
        return decision;
    }

    // Gson can restore records without invoking constructors. Check the persisted target as well.
    private boolean validDisable() {
        return closedPeriod != null && closedPeriod.lastCommits != null && placement == null && cancelReason == null
                && sourcePeriodId >= 0 && jobId > sourcePeriodId && source != null && source.isTtlEnabled()
                && target != null && !target.isEnable() && target.getTtlSeconds() == source.getTtlSeconds()
                && target.getConfigVersion() == source.getConfigVersion()
                && target.getNeedHistoricalValue() == source.getNeedHistoricalValue()
                && closedPeriod.baseIndexId > 0 && closedPeriod.indexId > 0
                && closedPeriod.indexId != closedPeriod.baseIndexId
                && closedPeriod.startTso >= 0 && (sourcePeriodId == 0) == (closedPeriod.startTso == 0)
                && closedPeriod.endTso > closedPeriod.startTso && closedPeriod.endTso <= TSOTimestamp.MAX_REAL_TSO
                && finishTimeMs == TSOTimestamp.extractPhysicalTime(closedPeriod.endTso)
                && partitionVersions != null && !partitionVersions.isEmpty()
                && partitionVersions.keySet().containsAll(closedPeriod.lastCommits.keySet());
    }

    /** Idempotent replay must not replace a newer intent or revive a cancelled job. */
    public boolean follows(ChangelogSwitchInfo previous) {
        if (jobId <= 0 || state == null || (state == State.DISABLED ? !validDisable() : closedPeriod != null)) {
            return false;
        }
        if ((awaitingCut && !isAwaitingCut()) || (frozenCut != null
                && (state == State.PREPARING || state == State.DISABLED || !frozenCut.validFor(partitionVersions)))) {
            return false;
        }
        if (previous == null) {
            return state == State.PREPARING;
        }
        if (jobId != previous.jobId) {
            // Legacy intents without placement could not dispatch any replicas.
            return previous.isReleased() && jobId > previous.jobId && state == State.PREPARING
                    && dbId == previous.dbId && tableId == previous.tableId;
        }
        boolean freezing = previous.isAwaitingCut() && state == State.PREPARED && frozenCut != null
                && placement != null && target.isEnable() && createTimeMs == previous.createTimeMs
                && finishTimeMs == previous.finishTimeMs && cancelReason == null;
        if (!freezing && !Objects.equals(frozenCut, previous.frozenCut)) {
            return false;
        }
        boolean advancing = freezing || (state == State.DISABLED && previous.state == State.PREPARING
                && createTimeMs == previous.createTimeMs)
                || (previous.isPreparing() && state == State.CANCELLED)
                || (previous.state == State.PREPARING && state == State.PREPARED && placement != null)
                || (previous.state == State.CANCELLED && state == State.CLEANED && placement != null);
        return advancing && timeoutSeconds == previous.timeoutSeconds
                && (state != State.CLEANED || cancelReason == previous.cancelReason)
                && dbId == previous.dbId && tableId == previous.tableId
                && matchesSource(previous.sourcePeriodId, previous.schemaVersion, previous.source)
                && target.equals(previous.target) && partitionVersions.equals(previous.partitionVersions)
                && Objects.equals(placement, previous.placement);
    }

    @Override
    public void write(DataOutput out) throws IOException {
        Text.writeString(out, GsonUtils.GSON.toJson(this));
    }

    public static ChangelogSwitchInfo read(DataInput in) throws IOException {
        return GsonUtils.GSON.fromJson(Text.readString(in), ChangelogSwitchInfo.class);
    }
}

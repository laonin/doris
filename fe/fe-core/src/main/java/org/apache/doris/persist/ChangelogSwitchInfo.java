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

import org.apache.doris.alter.ChangelogInspection;
import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.common.Config;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.io.Writable;
import org.apache.doris.journal.JournalBatch;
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
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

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
        @Getter
        @SerializedName("nextTableVersion")
        private final long nextTableVersion;
        @SerializedName("commits")
        private final Map<Long, Long> lastCommits;

        ClosedPeriod(long startTso, long endTso, long baseIndexId, long indexId, long nextTableVersion,
                Map<Long, Long> lastCommits) {
            this.nextTableVersion = nextTableVersion;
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
        PREPARATION_FAILED, TIMEOUT, VERIFICATION_LIMIT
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
        // Absent in pre-upgrade images. Never derive this field from a deserialized pair map.
        @Getter
        @SerializedName("expectedReplicaCount")
        private final Integer expectedReplicaCount;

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
            this.expectedReplicaCount = this.pairs.size();
        }

        // The pair map itself participates in equality. For identical maps a legacy record
        // without a count must match a complete new record, but never a count mismatch.
        @EqualsAndHashCode.Include(replaces = "expectedReplicaCount")
        public boolean matchesReplicaCount() {
            return pairs != null && !pairs.isEmpty()
                    && (expectedReplicaCount == null || expectedReplicaCount == pairs.size());
        }

        // Cancellation has no publication offsets. It still needs a distinct
        // replica at each destination and one companion per original tablet.
        private boolean coversPartitions(Map<Long, Long> versions, Map<Long, Long> continuousThrough) {
            Set<Long> partitions = new HashSet<>();
            Set<Long> ids = new HashSet<>();
            ids.add(sourceIndexId);
            ids.add(indexId);
            Map<Long, ReplicaPair> tablets = new HashMap<>();
            Map<Long, Set<Long>> backends = new HashMap<>();
            for (Map.Entry<Long, ReplicaPair> entry : pairs.entrySet()) {
                Long replica = entry.getKey();
                ReplicaPair pair = entry.getValue();
                if (replica == null || replica <= 0 || pair == null || pair.baseTabletId <= 0
                        || pair.companionId <= 0 || pair.replicaId <= 0 || pair.backendId <= 0 || pair.pathHash == -1
                        || !ids.add(replica) || !ids.add(pair.replicaId) || !versions.containsKey(pair.partitionId)
                        || (continuousThrough != null
                                && !versions.get(pair.partitionId).equals(continuousThrough.get(replica)))
                        || !backends.computeIfAbsent(pair.baseTabletId, k -> new HashSet<>()).add(pair.backendId)) {
                    return false;
                }
                ReplicaPair first = tablets.putIfAbsent(pair.baseTabletId, pair);
                if (first == null) {
                    if (!ids.add(pair.baseTabletId) || !ids.add(pair.companionId)) {
                        return false;
                    }
                } else if (pair.partitionId != first.partitionId || pair.companionId != first.companionId) {
                    return false;
                }
                partitions.add(pair.partitionId);
            }
            return partitions.equals(versions.keySet());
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

    // Only the decoder constructs this journal payload. A coverage sample cannot
    // itself be submitted as a preparation intent or as an arbitrary Writable.
    @Getter
    public static final class ActivationRecord implements Writable {
        private final ActivationDecision decision;

        private ActivationRecord(ActivationDecision decision) {
            this.decision = decision;
        }

        public ChangelogSwitchInfo getPrepared() {
            return decision.prepared;
        }

        public static ActivationRecord read(DataInput in) throws IOException {
            return new ActivationRecord(ActivationDecision.read(in));
        }

        @Override
        public void write(DataOutput out) throws IOException {
            decision.write(out);
        }
    }

    /**
     * Detached activation record. It is neither an intent nor a Writable and has no journal opcode.
     * The caller must independently prove continuous coverage in commit order. This format only
     * checks that the supplied watermarks describe the entire frozen placement at that instant.
     */
    public static final class ActivationDecision {
        @SerializedName("activationVersion")
        private final int version;
        @Getter
        @SerializedName("prepared")
        private final ChangelogSwitchInfo prepared;
        @Getter
        @SerializedName("periodId")
        private final long periodId;
        @Getter
        @SerializedName("startTso")
        private final long startTso;
        @Getter
        @SerializedName("baseIndexId")
        private final long baseIndexId;
        @Getter
        @SerializedName("companionIndexId")
        private final long companionIndexId;
        @SerializedName("committed")
        private final Map<Long, Long> committed;
        // Keyed by base replica id, just like Placement.pairs. A partition maximum loses holes.
        @SerializedName("continuousThrough")
        private final Map<Long, Long> continuousThrough;
        // A version after the frozen cut carries its own TSO. The partition's base
        // commit may have had no public timestamp while recording was still disabled.
        @SerializedName("lastCommits")
        private final Map<Long, Long> lastCommits;

        ActivationDecision(ChangelogSwitchInfo prepared, long baseIndexId, long companionIndexId,
                Map<Long, Long> committed, Map<Long, Long> continuousThrough, Map<Long, Long> lastCommits) {
            this.lastCommits = Map.copyOf(lastCommits);
            Preconditions.checkArgument(prepared != null && prepared.hasValidFrozenCut());
            this.version = 2;
            this.prepared = prepared;
            this.periodId = prepared.jobId;
            this.startTso = prepared.frozenCut.lowerBound;
            this.baseIndexId = baseIndexId;
            this.companionIndexId = companionIndexId;
            this.committed = Map.copyOf(committed);
            this.continuousThrough = Map.copyOf(continuousThrough);
            Preconditions.checkArgument(valid(), "Incomplete changelog activation decision");
        }

        // The alter path cannot submit an arbitrary map of high watermarks.
        public static ActivationDecision fromCoverage(ChangelogInspection.Coverage coverage) {
            ChangelogSwitchInfo job = coverage.getJob();
            return new ActivationDecision(job, job.placement.sourceIndexId, job.placement.indexId,
                    coverage.getCommitted(), coverage.getContinuousThrough(), coverage.getLastCommits());
        }

        public Map<Long, Long> getLastCommits() {
            return Collections.unmodifiableMap(lastCommits);
        }

        public Map<Long, Long> getCommitted() {
            return Collections.unmodifiableMap(committed);
        }

        public Map<Long, Long> getContinuousThrough() {
            return Collections.unmodifiableMap(continuousThrough);
        }

        Placement getPlacement() {
            return prepared.placement;
        }

        ChangelogConfig getTarget() {
            return prepared.getTarget();
        }

        private boolean valid() {
            if (version != 2 || prepared == null || !prepared.hasValidFrozenCut()
                    || prepared.dbId <= 0 || prepared.tableId <= 0 || prepared.jobId <= 0
                    || prepared.sourcePeriodId != 0 || periodId != prepared.jobId
                    || startTso != prepared.frozenCut.lowerBound || prepared.closedPeriod != null
                    || prepared.cancelReason != null || prepared.finishTimeMs != -1
                    || prepared.source == null || prepared.source.isEnable() || prepared.target == null
                    || !prepared.target.isTtlEnabled()
                    || prepared.source.getConfigVersion() != prepared.target.getConfigVersion()) {
                return false;
            }
            Placement plan = prepared.placement;
            if (plan == null || baseIndexId <= 0 || companionIndexId <= 0 || baseIndexId == companionIndexId
                    || baseIndexId != plan.sourceIndexId || companionIndexId != plan.indexId || plan.mapping == null
                    || plan.templates == null || !plan.matchesReplicaCount() || committed == null
                    || continuousThrough == null || lastCommits == null
                    || !committed.keySet().containsAll(lastCommits.keySet())
                    || !committed.keySet().equals(prepared.partitionVersions.keySet())
                    || !committed.keySet().equals(plan.templates.keySet())
                    || !continuousThrough.keySet().equals(plan.pairs.keySet())) {
                return false;
            }
            var mapping = plan.mapping.toThrift();
            if (mapping.getEntries().isEmpty() || !plan.mapping.equals(ChangelogWriteMapping.fromThrift(mapping))
                    || mapping.isNeedHistoricalValue() != prepared.target.getNeedHistoricalValue()) {
                return false;
            }
            for (Map.Entry<Long, Long> entry : committed.entrySet()) {
                String template = plan.templates.get(entry.getKey());
                Long end = entry.getValue();
                Long last = lastCommits.get(entry.getKey());
                boolean advanced = !Objects.equals(end, prepared.frozenCut.committed.get(entry.getKey()));
                if (advanced != lastCommits.containsKey(entry.getKey())
                        || (advanced && (last == null || last < startTso || last > TSOTimestamp.MAX_REAL_TSO))) {
                    return false;
                }
                if (template == null || template.isBlank() || end == null || end == Long.MAX_VALUE
                        || end < prepared.frozenCut.committed.get(entry.getKey())) {
                    return false;
                }
            }
            return plan.coversPartitions(committed, continuousThrough);
        }

        // A restored partition may carry an empty marker from a different version.
        // Compare only this partition under the table lock, never the full placement.
        public boolean matchesPartitionHistory(long id, long visible, Long latest, boolean empty) {
            if (version != 2 || prepared == null || prepared.partitionVersions == null || prepared.frozenCut == null
                    || prepared.frozenCut.committed == null || committed == null || lastCommits == null) {
                return false;
            }
            Long cut = prepared.frozenCut.committed.get(id);
            Long end = committed.get(id);
            Long last = lastCommits.get(id);
            if (!prepared.partitionVersions.containsKey(id)) {
                // ADD PARTITION after activation has no original watermark.
                return !prepared.frozenCut.committed.containsKey(id) && !committed.containsKey(id)
                        && !lastCommits.containsKey(id);
            }
            if (cut == null || end == null || end < cut || visible < end
                    || (end > cut) != lastCommits.containsKey(id)
                    || (end > cut && (last == null || last < startTso || last > TSOTimestamp.MAX_REAL_TSO))) {
                return false;
            }
            if (visible == end) {
                return last == null ? empty : !empty && last.equals(latest);
            }
            return !empty && latest != null && (last == null || latest > last);
        }

        public boolean sameActivation(ActivationDecision other) {
            return other != null && valid() && other.valid() && matches(other.prepared)
                    && committed.equals(other.committed) && continuousThrough.equals(other.continuousThrough)
                    && lastCommits.equals(other.lastCommits);
        }

        public boolean confirms(ChangelogSwitchInfo current) {
            return valid() && matches(current);
        }

        private boolean matches(ChangelogSwitchInfo current) {
            return current != null && current.hasValidFrozenCut() && current.cancelReason == null
                    && current.closedPeriod == null && current.finishTimeMs == prepared.finishTimeMs
                    && current.dbId == prepared.dbId && current.tableId == prepared.tableId
                    && current.jobId == prepared.jobId && current.createTimeMs == prepared.createTimeMs
                    && current.timeoutSeconds == prepared.timeoutSeconds
                    && current.sourcePeriodId == prepared.sourcePeriodId
                    && current.schemaVersion == prepared.schemaVersion && prepared.source.equals(current.source)
                    && prepared.target.equals(current.target) && prepared.placement.equals(current.placement)
                    && prepared.partitionVersions.equals(current.partitionVersions)
                    && prepared.frozenCut.equals(current.frozenCut);
        }

        // Encoding is detached. Only replay can construct an ActivationRecord.
        public JournalBatch.Entity serializeForReplay() throws IOException {
            if (!valid()) {
                throw new IOException("Invalid changelog activation decision");
            }
            return JournalBatch.serialize(OperationType.OP_CHANGELOG_ACTIVATION, this::write);
        }

        void write(DataOutput out) throws IOException {
            Text.writeString(out, GsonUtils.GSON.toJson(this));
        }

        static ActivationDecision read(DataInput in) throws IOException {
            String json = Text.readString(in);
            try {
                ActivationDecision value = GsonUtils.GSON.fromJson(json, ActivationDecision.class);
                if (value != null && value.valid()) {
                    return value;
                }
            } catch (RuntimeException e) {
                throw new IOException("Malformed changelog activation decision", e);
            }
            throw new IOException("Invalid changelog activation decision");
        }

        // Detached transition check only. After activation, no preparation record (including
        // a previously issued cancellation) can replace the decision. Closing a period is separate.
        static final class Replay {
            private ChangelogSwitchInfo intent;
            @Getter
            private ActivationDecision decision;

            Replay(ChangelogSwitchInfo intent) {
                this.intent = Objects.requireNonNull(intent);
            }

            // Restore the terminal value from an image without sampling the now newer base versions.
            Replay(ActivationDecision installed) {
                Preconditions.checkArgument(installed.valid());
                this.intent = installed.prepared;
                this.decision = installed;
            }

            boolean apply(ChangelogSwitchInfo next) {
                if (decision != null || !next.follows(intent)) {
                    return false;
                }
                intent = next;
                return true;
            }

            boolean apply(ActivationDecision next, Map<Long, Long> currentCommitted) {
                if (!next.valid() || !next.matches(intent)) {
                    return false;
                }
                if (decision != null) {
                    // Later commits must not change the original decision on duplicate replay.
                    return decision.committed.equals(next.committed)
                            && decision.continuousThrough.equals(next.continuousThrough)
                            && decision.lastCommits.equals(next.lastCommits);
                }
                if (!next.committed.equals(currentCommitted)) {
                    return false;
                }
                decision = next;
                return true;
            }
        }
    }

    // Legacy PREPARED records have neither field and may already have materialized private events.
    @SerializedName("awaitingCut")
    private final boolean awaitingCut;
    @Getter
    @SerializedName("frozenCut")
    private final FrozenCut frozenCut;

    // Exclusive high-water mark for a newly created allocator only. Older preparations
    // have no reservation and still journal the first allocation separately.
    private static final long FIRST_STAGED_LSN_END = 500000L;
    @SerializedName("initialLsnEnd")
    private final Long initialLsnEnd;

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
        this(dbId, tableId, jobId, sourcePeriodId, schemaVersion, partitionVersions, source, target, state,
                placement, createTimeMs, finishTimeMs, timeoutSeconds, cancelReason, closedPeriod, awaitingCut,
                frozenCut, null);
    }

    private ChangelogSwitchInfo(long dbId, long tableId, long jobId, long sourcePeriodId, int schemaVersion,
            Map<Long, Long> partitionVersions, ChangelogConfig source, ChangelogConfig target, State state,
            Placement placement, long createTimeMs, long finishTimeMs, int timeoutSeconds, CancelReason cancelReason,
            ClosedPeriod closedPeriod, boolean awaitingCut, FrozenCut frozenCut, Long initialLsnEnd) {
        this.initialLsnEnd = initialLsnEnd;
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

    // Equality accepts a legacy placement for revalidation. Cleanup needs independent
    // evidence of the original size: a truncated prefix can still have contiguous IDs.
    private boolean hasFrozenReplicaCount() {
        return placement != null && placement.expectedReplicaCount != null;
    }

    public boolean hasCompleteCleanupPlacement() {
        return hasFrozenReplicaCount() && placement.matchesReplicaCount() && placement.templates != null
                && partitionVersions != null && placement.templates.keySet().equals(partitionVersions.keySet())
                && placement.coversPartitions(partitionVersions, null);
    }

    public ChangelogSwitchInfo cleaned() {
        Preconditions.checkState(state == State.CANCELLED && hasCompleteCleanupPlacement());
        return new ChangelogSwitchInfo(dbId, tableId, jobId, sourcePeriodId, schemaVersion,
                partitionVersions, source, target, State.CLEANED, placement, createTimeMs,
                System.currentTimeMillis(), timeoutSeconds, cancelReason, null, false, frozenCut);
    }

    public boolean isPreparing() {
        return state == State.PREPARING || state == State.PREPARED;
    }

    public boolean isReleased() {
        // cancelled() records -1 while replica cleanup is pending. Losing placement in an
        // image must not turn that job into an undispatched legacy cancellation.
        return state == State.DISABLED || state == State.CLEANED
                || (state == State.CANCELLED && placement == null && finishTimeMs != -1);
    }

    public ChangelogSwitchInfo prepared() {
        return prepared(null);
    }

    // Submit the initial allocation in the same edit as the complete replica receipts.
    // Its presence in a pending edit does not authorize any lookup before installation.
    public ChangelogSwitchInfo preparedForReplicas() {
        return prepared(placement != null && placement.getMapping() != null ? FIRST_STAGED_LSN_END : null);
    }

    public long initialStagedLsnEnd() {
        return initialLsnEnd == null ? 1L : initialLsnEnd;
    }

    private ChangelogSwitchInfo prepared(Long end) {
        Preconditions.checkState(state == State.PREPARING && placement != null && target.isEnable());
        return new ChangelogSwitchInfo(dbId, tableId, jobId, sourcePeriodId, schemaVersion,
                partitionVersions, source, target, State.PREPARED, placement, createTimeMs, -1,
                timeoutSeconds, null, null, true, null, end);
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
                && closedPeriod.nextTableVersion > 1
                && closedPeriod.baseIndexId > 0 && closedPeriod.indexId > 0
                && closedPeriod.indexId != closedPeriod.baseIndexId
                && closedPeriod.startTso >= 0 && (sourcePeriodId == 0) == (closedPeriod.startTso == 0)
                && closedPeriod.endTso > closedPeriod.startTso && closedPeriod.endTso <= TSOTimestamp.MAX_REAL_TSO
                && finishTimeMs == TSOTimestamp.extractPhysicalTime(closedPeriod.endTso)
                && partitionVersions != null && !partitionVersions.isEmpty()
                && partitionVersions.keySet().containsAll(closedPeriod.lastCommits.keySet());
    }

    // Activation clears the last intent but its job ID remains the recording period.
    // Fence new preparations only so an already persisted stale job can still be cancelled.
    boolean hasStalePreparationId() {
        return state == State.PREPARING && jobId <= sourcePeriodId;
    }

    /** Idempotent replay must not replace a newer intent or revive a cancelled job. */
    public boolean follows(ChangelogSwitchInfo previous) {
        if (initialLsnEnd != null && (initialLsnEnd != FIRST_STAGED_LSN_END || !isAwaitingCut()
                || placement == null || placement.getMapping() == null)) {
            return false;
        }
        if (jobId <= 0 || state == null || hasStalePreparationId()
                || (state == State.DISABLED ? !validDisable() : closedPeriod != null)) {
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
                || (previous.state == State.CANCELLED && state == State.CLEANED
                        && previous.hasFrozenReplicaCount() && hasCompleteCleanupPlacement());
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

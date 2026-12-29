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
import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.persist.ChangelogSwitchInfo;
import org.apache.doris.persist.ChangelogSwitchInfo.ReplicaPair;
import org.apache.doris.thrift.TChangelogDeriveRequest;
import org.apache.doris.thrift.TChangelogDeriveResult;
import org.apache.doris.thrift.TChangelogInspectRequest;
import org.apache.doris.thrift.TChangelogInspectResult;
import org.apache.doris.thrift.TChangelogPairAction;
import org.apache.doris.thrift.TChangelogPairRequest;
import org.apache.doris.thrift.TCreateTabletReq;
import org.apache.doris.thrift.TStagedChangelogWrite;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.ChangelogWritePlan.CommitCheck;
import org.apache.doris.transaction.ChangelogWritePlan.Probe;
import org.apache.doris.transaction.ChangelogWritePlan.Published;
import org.apache.doris.transaction.ChangelogWritePlan.Status;

import lombok.Getter;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TException;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/** Pass-local inspection and private derivation. Neither authorizes publication. */
public final class ChangelogInspection {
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

    /** Only a complete, independently checked set of receipts can cross into the decision format. */
    @Getter
    public static final class Coverage {
        private final ChangelogSwitchInfo job;
        private final Map<Long, Long> committed;
        private final Map<Long, Long> continuousThrough;
        private final Map<Long, Long> lastCommits;

        private Coverage(ChangelogSwitchInfo job, Map<Long, Long> committed,
                Map<Long, Long> continuousThrough, Map<Long, Long> lastCommits) {
            this.lastCommits = Map.copyOf(lastCommits);
            this.job = job;
            this.committed = Map.copyOf(committed);
            this.continuousThrough = Map.copyOf(continuousThrough);
        }
    }

    // Never stored in the cursor or shared between passes. Keep private copies of both
    // reads until their transaction is checked, including zero-row events.
    static final class Evidence {
        private final ChangelogSwitchInfo owner;
        private final Templates templates;
        private final Map<Long, Map<Long, TChangelogInspectResult>> reads = new HashMap<>();
        private final Map<Long, Map<Long, TChangelogDeriveRequest>> receipts = new HashMap<>();
        private final Map<Long, Long> prefixes = new HashMap<>();
        private final List<Long> order = new ArrayList<>();
        // A bounded extension in this same pass must keep the same tablets as its head.
        private final Map<Long, TUniqueId> baseUids = new HashMap<>();
        private final Map<Long, TUniqueId> companionUids = new HashMap<>();
        private final Set<String> rowsetIds = new HashSet<>();

        // Keep continuity and collision checks across chunks in this invocation only.
        // A fresh invocation must inspect every source again. No cursor carries these proofs.
        private final Map<Long, Long> through = new HashMap<>();
        private final Map<Long, Long> lastCommits = new HashMap<>();
        private final Set<TUniqueId> tablets = new HashSet<>();
        private final Map<Long, TStagedChangelogWrite> checkedPlans = new HashMap<>();
        private long lastTso;

        Evidence(ChangelogSwitchInfo owner) {
            this(owner, new Templates(owner));
        }

        private Evidence(ChangelogSwitchInfo owner, Templates templates) {
            this.owner = owner;
            this.templates = templates;
        }

        // Pending streams cannot reuse a rowset in the prefix or change the identity of a
        // replica already inspected in this pass. No pending version enters the visible range.
        boolean matchesSealedSources(Map<Long, TUniqueId> bases, Map<Long, TUniqueId> companions,
                Set<String> pending) {
            for (var entry : bases.entrySet()) {
                long id = entry.getKey();
                if (!entry.getValue().equals(baseUids.getOrDefault(id, entry.getValue()))
                        || !companions.get(id).equals(companionUids.getOrDefault(id, companions.get(id)))
                        || (!baseUids.containsKey(id) && (tablets.contains(entry.getValue())
                                || tablets.contains(companions.get(id))))) {
                    return false;
                }
            }
            return pending.stream().noneMatch(rowsetIds::contains);
        }

        boolean confirmPrefix(long replica, long version, ChangelogStagedSchema.PairSender sender)
                throws AnalysisException, TException {
            return acceptPrefix(replica, version, readPrefix(replica, version, sender));
        }

        // The recovery thread owns all maps. A worker only performs its own bound RPC.
        boolean acceptPrefix(long replica, long version, boolean accepted) {
            return accepted && prefixes.putIfAbsent(replica, version) == null;
        }

        CompletableFuture<Boolean> startPrefix(ReplicaPair first, long replica, long version,
                ChangelogStagedSchema.PairSender sender) {
            ReplicaPair next = owner.getPlacement().getPairs().get(replica);
            if (!ChangelogPreparation.canOverlapDerivations(sender)
                    || first.getPartitionId() == next.getPartitionId()
                    || first.getBaseTabletId() == next.getBaseTabletId()
                    || first.getCompanionId() == next.getCompanionId()
                    || first.getBaseTabletId() == next.getCompanionId()
                    || first.getCompanionId() == next.getBaseTabletId()) {
                return null;
            }
            return PrivateWorker.tryStart(() -> {
                try {
                    return readPrefix(replica, version, sender);
                } catch (AnalysisException | TException e) {
                    LOG.debug("Unconfirmed changelog prefix for replica {}", replica, e);
                    return false;
                }
            });
        }

        private boolean readPrefix(long replica, long version, ChangelogStagedSchema.PairSender sender)
                throws AnalysisException, TException {
            ReplicaPair pair = owner.getPlacement().getPairs().get(replica);
            long start = owner.getPartitionVersions().get(pair.getPartitionId());
            TChangelogPairRequest expected;
            if (version == start) {
                // The ordinary catch-up builder requires progress. At equality ask the BE to
                // recheck the prepared pair and its continuous prefix without appending rows.
                expected = new TChangelogPairRequest().setAction(TChangelogPairAction.CATCH_UP)
                        .setJobId(owner.getJobId()).setPeriodId(owner.getTargetPeriodId())
                        .setBaseReplicaId(replica).setPathHash(pair.getPathHash())
                        .setCompanion(ChangelogStagedSchema.readCompanion(owner, replica)).setCatchUpVersion(start);
            } else {
                expected = ChangelogStagedSchema.catchUpRequest(owner, replica, version);
            }
            TChangelogPairRequest sent = expected.deepCopy();
            TStatus reply;
            try {
                reply = sender.send(pair.getBackendId(), sent);
            } catch (RuntimeException e) {
                // A pool failure after the RPC leaves this replica unconfirmed. Let the
                // caller continue checking other partitions without certifying this one.
                throw new TException("Missing changelog catch-up reply for replica " + replica, e);
            }
            return reply != null && reply.getStatusCode() == TStatusCode.OK && expected.equals(sent);
        }

        // Only the final activation attempt needs fresh receipts for idle partitions.
        // Prefixes above the start must already have succeeded during normal catch-up.
        boolean confirmIdlePartitions(Map<Long, Long> committed, ChangelogStagedSchema.PairSender sender,
                Map<Long, BooleanSupplier> endpoints, BooleanSupplier current) throws AnalysisException, TException {
            for (var entry : owner.getPlacement().getPairs().entrySet()) {
                long replica = entry.getKey();
                long partition = entry.getValue().getPartitionId();
                Long frozen = owner.getFrozenCut().getCommitted().get(partition);
                if (frozen == null || !frozen.equals(committed.get(partition)) || prefixes.containsKey(replica)) {
                    continue;
                }
                BooleanSupplier pinned = endpoints.get(replica);
                if (!frozen.equals(owner.getPartitionVersions().get(partition))
                        || pinned == null || !pinned.getAsBoolean() || !current.getAsBoolean()
                        || !confirmPrefix(replica, frozen, sender)) {
                    return false;
                }
            }
            return true;
        }

        // Only a fully folded prefix can seed a private extension. Its saved plans
        // and tablet identities are read-only. No mutable receipt or pending read
        // may leak into the next attempt, or be used to certify the earlier range.
        Evidence forExtension(ChangelogPreparation.CommitCut cut) {
            if (!fold(cut) || !reads.isEmpty() || !receipts.isEmpty()) {
                return null;
            }
            Evidence next = new Evidence(owner, templates);
            next.prefixes.putAll(prefixes);
            next.order.addAll(order);
            next.baseUids.putAll(baseUids);
            next.companionUids.putAll(companionUids);
            next.rowsetIds.addAll(rowsetIds);
            next.through.putAll(through);
            next.lastCommits.putAll(lastCommits);
            next.tablets.addAll(tablets);
            next.checkedPlans.putAll(checkedPlans);
            next.lastTso = lastTso;
            return next;
        }

        boolean fold(ChangelogPreparation.CommitCut cut) {
            ChangelogSwitchInfo job = owner;
            if (!job.hasValidFrozenCut() || !cut.completeOrder || !cut.prefixDebt.isEmpty()
                    || !cut.committed.equals(job.getFrozenCut().getCommitted())
                    || cut.lowerBound != job.getFrozenCut().getLowerBound()) {
                return false;
            }
            if (checkedPlans.isEmpty()) {
                lastTso = cut.lowerBound - 1;
            }
            for (int i = checkedPlans.size(); i < order.size(); ++i) {
                long txn = order.get(i);
                Published source = cut.ordered.get(txn);
                Map<Long, TChangelogDeriveRequest> legs = receipts.get(txn);
                Map<Long, TChangelogInspectResult> observed = reads.get(txn);
                if (observed == null || legs == null || source == null || source.getProbe() == null
                        || !source.isBaseOnly()
                        || source.getEventTso() <= lastTso
                        || !legs.keySet().equals(observed.keySet())
                        || !legs.keySet().equals(source.getProbe().getTargets().keySet())) {
                    return false;
                }
                lastTso = source.getEventTso();
                for (long partition : source.getVersions().keySet()) {
                    lastCommits.put(partition, lastTso);
                }
                TStagedChangelogWrite plan = source.getProbe().toThrift();
                for (var leg : legs.entrySet()) {
                    long replica = leg.getKey();
                    TChangelogDeriveRequest event = leg.getValue();
                    TChangelogInspectResult snapshot = event.getSource();
                    TChangelogInspectRequest read = snapshot.getObserved();
                    long partition = read.getPartitionId();
                    long prefix = cut.committed.get(partition);
                    long version = read.getVisibleVersion();
                    if (!snapshot.equals(observed.get(replica)) || !plan.equals(read.getPlan())
                            || read.getBaseReplicaId() != replica || plan.getWriteTxnId() != txn
                            || read.getStartVersion() != job.getPartitionVersions().get(partition)
                            || !job.getPlacement().getPairs().get(replica)
                                    .equals(source.getProbe().getTargets().get(replica))
                            || source.getVersion(partition) != version || event.getEventTso() != lastTso
                            || event.getLowerBound() != cut.lowerBound || event.getPrefixVersion() != prefix
                            || !rowsetIds.add(snapshot.getRowsetId())) {
                        return false;
                    }
                    if (!through.containsKey(replica)) {
                        // Filling any part of the prefix requires this replica's own acknowledgement.
                        if ((prefix != read.getStartVersion() && prefixes.getOrDefault(replica, -1L) != prefix)
                                || !tablets.add(snapshot.getBaseUid()) || !tablets.add(snapshot.getCompanionUid())) {
                            return false;
                        }
                    }
                    if (version != through.getOrDefault(replica, prefix) + 1) {
                        return false;
                    }
                    through.put(replica, version);
                }
                if (checkedPlans.putIfAbsent(txn, plan.deepCopy()) != null) {
                    return false;
                }
                reads.remove(txn);
                receipts.remove(txn);
            }
            return true;
        }

        Coverage verify(ChangelogSwitchInfo job, ChangelogPreparation.CommitCut cut,
                Map<Long, Long> committed, Map<Long, Published> retained) {
            if (job != owner || !job.hasValidFrozenCut() || !cut.completeOrder || !cut.prefixDebt.isEmpty()
                    || !cut.committed.equals(job.getFrozenCut().getCommitted())
                    || cut.lowerBound != job.getFrozenCut().getLowerBound()
                    || !order.equals(new ArrayList<>(cut.ordered.keySet()))
                    || !order.equals(new ArrayList<>(retained.keySet()))) {
                return null;
            }
            if (order.isEmpty()) {
                if (prefixes.isEmpty() || !committed.equals(cut.committed) || !cut.advancedThrough.isEmpty()
                        || !reads.isEmpty() || !receipts.isEmpty() || !rowsetIds.isEmpty()
                        || !prefixes.keySet().equals(job.getPlacement().getPairs().keySet())) {
                    return null;
                }
            }
            if (!fold(cut)) {
                return null;
            }
            // Compare even the earliest folded transaction to the reverse reread.
            for (long txn : order) {
                Published source = retained.get(txn);
                if (!sameSource(cut.ordered.get(txn), source)
                        || !checkedPlans.get(txn).equals(source.getProbe().toThrift())) {
                    return null;
                }
            }
            // A first write to an idle partition can arrive during final validation.
            // Keep prefix-only replicas out of the event ledger so fold() still checks
            // both tablet identities when this pass extends to include that write.
            Map<Long, Long> covered = through;
            for (var pair : job.getPlacement().getPairs().entrySet()) {
                long partition = pair.getValue().getPartitionId();
                Long end = through.get(pair.getKey());
                if (end == null && !lastCommits.containsKey(partition)
                        && cut.committed.get(partition).equals(committed.get(partition))) {
                    end = prefixes.get(pair.getKey());
                    if (end != null) {
                        if (covered == through) {
                            covered = new HashMap<>(through);
                        }
                        covered.put(pair.getKey(), end);
                    }
                }
                if (end == null || !end.equals(committed.get(pair.getValue().getPartitionId()))) {
                    return null;
                }
            }
            return new Coverage(job, committed, covered, lastCommits);
        }
    }

    // Compare retained transactions against the frozen per-partition prefix. A late
    // publication or a rowset already lost to compaction is never an event receipt.
    static int inspectPublished(Env env, OlapTable table, ChangelogSwitchInfo job, CommitCheck check,
            Map<Long, ChangelogPreparation.CatchUpTarget> targets, ChangelogStagedSchema.PairSender sender)
            throws AnalysisException {
        return inspectPublished(env, table, job, check, targets, sender, new Evidence(job),
                check.getPublished(), () -> true, () -> false, false);
    }

    static int inspectPublished(Env env, OlapTable table, ChangelogSwitchInfo job, CommitCheck check,
            Map<Long, ChangelogPreparation.CatchUpTarget> targets, ChangelogStagedSchema.PairSender sender,
            Evidence evidence, Map<Long, Published> manifest, BooleanSupplier current, BooleanSupplier retryRead,
            boolean requireComplete)
            throws AnalysisException {
        // A writer may arrive between the transaction sample and the separate intent check.
        // Revalidate both after yielding. A missed reply is never retried in this pass.
        BooleanSupplier retry = () -> retryRead.getAsBoolean() && current.getAsBoolean();
        int observed = 0;
        Map<Long, Long> frozen = job.hasValidFrozenCut() ? job.getFrozenCut().getCommitted() : Map.of();
        for (Map.Entry<Long, Published> entry : manifest.entrySet()) {
            long txnId = entry.getKey();
            Published published = entry.getValue();
            if (check.getPendingWrites().containsKey(txnId)) {
                if (requireComplete) {
                    return observed;
                }
                continue;
            }
            int before = observed;
            Probe probe = published.getProbe();
            TStagedChangelogWrite plan = probe.toThrift();
            List<TChangelogInspectRequest> batch = new ArrayList<>();
            for (Map.Entry<Long, ReplicaPair> target : probe.getTargets().entrySet()) {
                long partition = target.getValue().getPartitionId();
                long version = published.getVersion(partition);
                ChangelogPreparation.CatchUpTarget range = targets.get(partition);
                if (range == null || version <= range.start || version > range.visible) {
                    continue;
                }
                TChangelogInspectRequest request = request(job, txnId, plan, target.getKey(), target.getValue(),
                        evidence.templates);
                if (request == null) {
                    continue;
                }
                request.setVisibleVersion(version);
                if (published.isBaseOnly()) {
                    request.setBaseOnly(true);
                } else {
                    request.setCommitTso(published.getCommitTso());
                }
                batch.add(request);
            }
            // Only the bound client issues independent, single-use dispatches. Keep stateful
            // senders serial and update diagnostics and receipts on the recovery thread.
            boolean parallel = published.isBaseOnly() && batch.size() > 1
                    && ChangelogPreparation.canOverlapDerivations(sender);
            if (parallel && batch.size() > 2) {
                batch.sort(Comparator.comparingLong(TChangelogInspectRequest::getBackendId)
                        .thenComparingLong(TChangelogInspectRequest::getPartitionId));
            }
            for (int i = 0; i < batch.size();) {
                var first = batch.get(i++);
                if (!current.getAsBoolean()
                        || !ChangelogStagedSchema.isCurrentForCatchUp(env, table, job, retry)) {
                    return 0;
                }
                if (parallel && i < batch.size() && independent(first, batch.get(i))) {
                    if (!current.getAsBoolean()
                            || !ChangelogStagedSchema.isCurrentForCatchUp(env, table, job, retry)) {
                        return 0;
                    }
                    var pending = startRead(sender, first);
                    if (pending != null) {
                        var other = batch.get(i++);
                        TChangelogInspectResult left;
                        TChangelogInspectResult right;
                        try {
                            right = inspectOne(sender, other);
                        } finally {
                            left = pending.join();
                        }
                        observed += recordPublished(txnId, first, left, frozen, evidence);
                        observed += recordPublished(txnId, other, right, frozen, evidence);
                        continue;
                    }
                    parallel = false;
                }
                observed += recordPublished(txnId, first, inspectOne(sender, first), frozen, evidence);
            }
            // Drain the current transaction, including both concurrent reads. A full
            // scan cannot admit any later transaction after a missing replica. A
            // rolling observation still reports the other independently visible legs.
            if (requireComplete && observed - before != probe.getTargets().size()) {
                return observed;
            }
        }
        return observed;
    }

    private static int recordPublished(long txnId, TChangelogInspectRequest request, TChangelogInspectResult snapshot,
            Map<Long, Long> frozen, Evidence evidence) {
        if (!matches(request, snapshot)) {
            return 0;
        }
        if (request.getVisibleVersion() > frozen.getOrDefault(request.getPartitionId(), Long.MAX_VALUE)) {
            evidence.reads.computeIfAbsent(txnId, ignored -> new HashMap<>())
                    .put(request.getBaseReplicaId(), snapshot);
        }
        return 1;
    }

    private static CompletableFuture<TChangelogInspectResult> startRead(ChangelogStagedSchema.PairSender sender,
            TChangelogInspectRequest first) {
        return PrivateWorker.tryStart(() -> inspectOne(sender, first));
    }

    static boolean sameSource(Published first, Published second) {
        return first != null && second != null && first.getProbe() != null && second.getProbe() != null
                && first.isBaseOnly() && second.isBaseOnly() && first.getEventTso() == second.getEventTso()
                && first.getVersions().equals(second.getVersions())
                && first.getProbe().getTargets().equals(second.getProbe().getTargets())
                && first.getProbe().toThrift().equals(second.getProbe().toThrift());
    }

    static boolean sameHandoff(Published first, Published second) {
        return first != null && second != null && !first.isBaseOnly() && !second.isBaseOnly()
                && first.getCommitTso() > 0 && first.getCommitTso() == second.getCommitTso()
                && first.getProbe() != null && second.getProbe() != null
                && first.getVersions().equals(second.getVersions())
                && first.getProbe().getTargets().equals(second.getProbe().getTargets())
                && first.getProbe().toThrift().equals(second.getProbe().toThrift());
    }

    static Map<Long, TChangelogInspectResult> inspectHandoff(ChangelogSwitchInfo job, long txn, Published source,
            ChangelogStagedSchema.PairSender sender, BooleanSupplier current) throws AnalysisException, TException {
        Map<Long, Integer> counts = new HashMap<>();
        job.getPlacement().getPairs().values().forEach(pair -> counts.merge(pair.getPartitionId(), 1, Integer::sum));
        if (source.isBaseOnly() || source.getCommitTso() <= 0 || !coversReplicas(job, source, counts)) {
            return null;
        }
        var plan = source.getProbe().toThrift();
        Map<Long, TChangelogInspectResult> reads = new HashMap<>();
        Set<TUniqueId> tablets = new HashSet<>();
        Set<String> rows = new HashSet<>();
        for (var entry : source.getProbe().getTargets().entrySet()) {
            long id = entry.getKey();
            var pair = entry.getValue();
            var read = request(job, txn, plan, id, pair);
            if (read == null || !current.getAsBoolean()) {
                return null;
            }
            read.setVisibleVersion(source.getVersion(pair.getPartitionId())).setCommitTso(source.getCommitTso());
            var result = sender.inspect(read.deepCopy());
            var copy = result == null ? null : result.deepCopy();
            if (!matches(read, copy) || !tablets.add(copy.getBaseUid()) || !tablets.add(copy.getCompanionUid())
                    || !rows.add(copy.getRowsetId())) {
                return null;
            }
            reads.put(id, copy);
        }
        return current.getAsBoolean() ? Map.copyOf(reads) : null;
    }

    // Collect all actual replicas of each touched partition. A quorum is enough to commit
    // the base transaction, but cannot stand in for its missing changelog destinations.
    private static boolean coversReplicas(ChangelogSwitchInfo job, Published source, Map<Long, Integer> counts) {
        if (source.getProbe() == null || source.getVersions().isEmpty()) {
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
            BooleanSupplier current, Evidence evidence) throws AnalysisException {
        return deriveGroup(job, cut, ordered, sender, endpoints, current, evidence, () -> false) == ordered.size();
    }

    // A failed or missing response invalidates the entire group. Only an intentional
    // pause at a transaction boundary may return a positive, incomplete count.
    static int deriveGroup(ChangelogSwitchInfo job, ChangelogPreparation.CommitCut cut,
            Map<Long, Published> ordered,
            ChangelogStagedSchema.PairSender sender, Map<Long, BooleanSupplier> endpoints,
            BooleanSupplier current, Evidence evidence, BooleanSupplier pause)
            throws AnalysisException {
        Map<Long, Integer> counts = new HashMap<>();
        job.getPlacement().getPairs().values().forEach(pair -> counts.merge(pair.getPartitionId(), 1, Integer::sum));
        if (!endpoints.keySet().equals(job.getPlacement().getPairs().keySet())
                || !endpoints.values().stream().allMatch(BooleanSupplier::getAsBoolean)
                || !ordered.values().stream().allMatch(source -> source.isBaseOnly()
                        && coversReplicas(job, source, counts))) {
            return -1;
        }
        int completed = 0;
        for (Map.Entry<Long, Published> entry : ordered.entrySet()) {
            Published source = entry.getValue();
            Probe probe = source.getProbe();
            TStagedChangelogWrite plan = probe.toThrift();
            List<TChangelogDeriveRequest> requests = new ArrayList<>();
            List<TChangelogInspectRequest> checks = new ArrayList<>();
            for (Map.Entry<Long, ReplicaPair> target : probe.getTargets().entrySet()) {
                TChangelogInspectRequest read = request(job, entry.getKey(), plan, target.getKey(),
                        target.getValue(), evidence.templates);
                if (read == null) {
                    return -1;
                }
                checks.add(read.setVisibleVersion(source.getVersions().get(read.getPartitionId())).setBaseOnly(true));
            }
            // No mutation before every leg of this transaction has been independently re-read.
            if (!reinspect(source, checks, requests, sender, endpoints, current, evidence, cut)
                    || !deriveTransaction(entry.getKey(), requests, sender, endpoints, current, evidence)) {
                return -1;
            }
            evidence.order.add(entry.getKey());
            completed++;
            // Avoid another full visit for one remaining transaction. It still needs
            // all its receipts and must fit the original shared read budget.
            if (ordered.size() - completed > 1 && pause.getAsBoolean()) {
                break;
            }
        }
        return completed;
    }

    private static TChangelogInspectResult inspectOne(ChangelogStagedSchema.PairSender sender,
            TChangelogInspectRequest read) {
        try {
            var reply = sender.inspect(read.deepCopy());
            return reply == null ? null : reply.deepCopy();
        } catch (TException e) {
            LOG.debug("Unconfirmed private changelog source for replica {}", read.getBaseReplicaId(), e);
            return null;
        }
    }

    private static boolean reinspect(Published source, List<TChangelogInspectRequest> checks,
            List<TChangelogDeriveRequest> requests, ChangelogStagedSchema.PairSender sender,
            Map<Long, BooleanSupplier> endpoints, BooleanSupplier current, Evidence evidence,
            ChangelogPreparation.CommitCut cut) {
        boolean parallel = checks.size() > 1 && ChangelogPreparation.canOverlapDerivations(sender);
        if (parallel && checks.size() > 2) {
            checks.sort(Comparator.comparingLong(TChangelogInspectRequest::getBackendId)
                    .thenComparingLong(TChangelogInspectRequest::getPartitionId));
        }
        for (int i = 0; i < checks.size();) {
            var first = checks.get(i++);
            if (!current.getAsBoolean() || !endpoints.get(first.getBaseReplicaId()).getAsBoolean()) {
                return false;
            }
            if (parallel && i < checks.size() && independent(first, checks.get(i))) {
                var other = checks.get(i);
                if (!current.getAsBoolean() || !endpoints.get(other.getBaseReplicaId()).getAsBoolean()) {
                    return false;
                }
                var pending = startRead(sender, first);
                if (pending == null) {
                    parallel = false;
                }
                if (pending != null) {
                    TChangelogInspectResult left;
                    TChangelogInspectResult right;
                    try {
                        right = inspectOne(sender, other);
                    } finally {
                        left = pending.join();
                    }
                    if (!endpoints.get(first.getBaseReplicaId()).getAsBoolean()
                            || !endpoints.get(other.getBaseReplicaId()).getAsBoolean()
                            || !acceptRead(first, left, evidence, cut, source, requests)
                            || !acceptRead(other, right, evidence, cut, source, requests)) {
                        return false;
                    }
                    i++;
                    continue;
                }
            }
            if (!acceptRead(first, inspectOne(sender, first), evidence, cut, source, requests)) {
                return false;
            }
        }
        return true;
    }

    private static boolean acceptRead(TChangelogInspectRequest read, TChangelogInspectResult snapshot,
            Evidence evidence, ChangelogPreparation.CommitCut cut, Published source,
            List<TChangelogDeriveRequest> requests) {
        long replica = read.getBaseReplicaId();
        if (snapshot == null || !matches(read, snapshot)
                || !evidence.baseUids.computeIfAbsent(replica, k -> snapshot.getBaseUid())
                        .equals(snapshot.getBaseUid())
                || !evidence.companionUids.computeIfAbsent(replica, k -> snapshot.getCompanionUid())
                        .equals(snapshot.getCompanionUid())) {
            return false;
        }
        requests.add(new TChangelogDeriveRequest().setSource(snapshot)
                .setPrefixVersion(cut.committed.get(read.getPartitionId())).setLowerBound(cut.lowerBound)
                .setEventTso(source.getEventTso()));
        return true;
    }

    // Completing a future may wake the caller before the worker polls again. Permit that
    // handoff, but reserve at most one outstanding RPC across all tables. A competing
    // recovery never waits behind another RPC and uses the original serial path.
    private static final class PrivateWorker {
        private static final AtomicBoolean BUSY = new AtomicBoolean();
        private static final Executor INSTANCE = ThreadPoolManager.newDaemonThreadPool(0, 1, 30, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(1), new ThreadPoolExecutor.AbortPolicy(), "changelog-private-derive", false);

        private static <T> CompletableFuture<T> tryStart(Supplier<T> task) {
            if (!BUSY.compareAndSet(false, true)) {
                return null;
            }
            try {
                return CompletableFuture.supplyAsync(() -> {
                    try {
                        return task.get();
                    } finally {
                        BUSY.set(false);
                    }
                }, INSTANCE);
            } catch (RejectedExecutionException busy) {
                BUSY.set(false);
                return null;
            } catch (RuntimeException | Error failure) {
                BUSY.set(false);
                throw failure;
            }
        }
    }

    // A sealed transaction has no assigned version. Read at most two independent
    // partitions under the same sample. Never fold either response on the worker.
    record SealedReply(TChangelogInspectResult result, TException failure) {
        TChangelogInspectResult checked() throws TException {
            if (failure != null) {
                throw failure;
            }
            return result;
        }
    }

    static CompletableFuture<SealedReply> startPendingRead(ChangelogStagedSchema.PairSender sender,
            CommitCheck writers, boolean frozen, TChangelogInspectRequest first, TChangelogInspectRequest next) {
        if (!ChangelogPreparation.canOverlapDerivations(sender) || !independent(first, next)) {
            return null;
        }
        return PrivateWorker.tryStart(() -> {
            try {
                // The first sample predates the frozen cut and has no sealed-stream grant yet.
                var reply = frozen ? sender.inspectSealed(first.deepCopy(), writers) : sender.inspect(first.deepCopy());
                return new SealedReply(reply == null ? null : reply.deepCopy(), null);
            } catch (TException failure) {
                return new SealedReply(null, failure);
            }
        });
    }

    private static boolean independent(TChangelogInspectRequest a, TChangelogInspectRequest b) {
        return a.getPartitionId() != b.getPartitionId() && a.getBaseTabletId() != b.getBaseTabletId()
                && a.getCompanionTabletId() != b.getCompanionTabletId()
                && a.getBaseTabletId() != b.getCompanionTabletId()
                && b.getBaseTabletId() != a.getCompanionTabletId();
    }

    private static TChangelogDeriveResult deriveOne(ChangelogStagedSchema.PairSender sender,
            TChangelogDeriveRequest request) {
        try {
            var result = sender.derive(request.deepCopy());
            return result == null ? null : result.deepCopy();
        } catch (TException e) {
            LOG.debug("Unconfirmed private changelog event for replica {}",
                    request.getSource().getObserved().getBaseReplicaId(), e);
            return null;
        }
    }

    // Only the recovery thread samples the writer, spends its read budget and folds receipts.
    // Both legs have already been independently inspected. Drain every issued RPC before
    // leaving this transaction, including when one side loses its reply or throws.
    private static boolean deriveTransaction(long transaction, List<TChangelogDeriveRequest> requests,
            ChangelogStagedSchema.PairSender sender, Map<Long, BooleanSupplier> endpoints,
            BooleanSupplier current, Evidence evidence) {
        boolean parallel = requests.size() > 1 && ChangelogPreparation.canOverlapDerivations(sender);
        Map<Long, Long> rows = new HashMap<>();
        int i = 0;
        while (i < requests.size()) {
            var first = requests.get(i++);
            var a = first.getSource().getObserved();
            if (!current.getAsBoolean() || !endpoints.get(a.getBaseReplicaId()).getAsBoolean()) {
                return false;
            }
            if (parallel && i < requests.size()) {
                var other = requests.get(i);
                var b = other.getSource().getObserved();
                if (independent(a, b)) {
                    if (!current.getAsBoolean() || !endpoints.get(b.getBaseReplicaId()).getAsBoolean()) {
                        return false;
                    }
                    var pending = PrivateWorker.tryStart(() -> deriveOne(sender, first));
                    if (pending == null) {
                        // No task accepted. Never fall back on an RPC or receipt failure.
                        parallel = false;
                    }
                    if (pending != null) {
                        TChangelogDeriveResult left;
                        TChangelogDeriveResult right;
                        try {
                            right = deriveOne(sender, other);
                        } finally {
                            left = pending.join();
                        }
                        if (!endpoints.get(a.getBaseReplicaId()).getAsBoolean()
                                || !endpoints.get(b.getBaseReplicaId()).getAsBoolean()
                                || !record(transaction, first, left, rows, evidence)
                                || !record(transaction, other, right, rows, evidence)) {
                            return false;
                        }
                        i++;
                        continue;
                    }
                }
            }
            if (!record(transaction, first, deriveOne(sender, first), rows, evidence)) {
                return false;
            }
        }
        return true;
    }

    private static boolean record(long transaction, TChangelogDeriveRequest expected,
            TChangelogDeriveResult receipt, Map<Long, Long> rows, Evidence evidence) {
        TChangelogInspectRequest read = expected.getSource().getObserved();
        if (!matches(expected, receipt) || !evidence.rowsetIds.add(receipt.getEventRowsetId())) {
            return false;
        }
        evidence.receipts.computeIfAbsent(transaction, ignored -> new HashMap<>())
                .put(read.getBaseReplicaId(), expected);
        Long previous = rows.putIfAbsent(read.getBaseTabletId(), receipt.getEventRows());
        if (previous != null && previous != receipt.getEventRows()) {
            return false;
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

    // Decode only the immutable tablet descriptor, never a transaction, endpoint,
    // grant, or observation. Each visit and each bound sender has its own instance.
    static final class Templates {
        private final ChangelogSwitchInfo owner;
        private final Map<Long, Schema> schemas = new ConcurrentHashMap<>();

        Templates(ChangelogSwitchInfo owner) {
            this.owner = owner;
        }

        Schema resolve(ChangelogSwitchInfo job, long replica, ReplicaPair pair) throws AnalysisException {
            if (owner != job || job == null || job.getPlacement() == null
                    || !pair.equals(job.getPlacement().getPairs().get(replica))) {
                return null;
            }
            String encoded = job.getPlacement().getTemplate(pair.getPartitionId());
            Schema schema = schemas.get(replica);
            if (schema == null) {
                TCreateTabletReq create = ChangelogStagedSchema.readCompanion(job, replica);
                if (!create.isSetBaseSchemaHash()) {
                    return null;
                }
                var decoded = new Schema(encoded, pair, create.getVersion(), create.getBaseSchemaHash(),
                        create.getTabletSchema().getSchemaHash());
                Schema previous = schemas.putIfAbsent(replica, decoded);
                schema = previous == null ? decoded : previous;
            }
            if (encoded == null || !encoded.equals(schema.encoded()) || !pair.equals(schema.pair())
                    || schema.start() != job.getPartitionVersions().getOrDefault(pair.getPartitionId(), -1L)) {
                return null;
            }
            return schema;
        }

        record Schema(String encoded, ReplicaPair pair, long start, int baseHash, int schemaHash) {
        }
    }

    static TChangelogInspectRequest request(ChangelogSwitchInfo job, long txnId, TStagedChangelogWrite plan,
            long replica, ReplicaPair pair) throws AnalysisException {
        return request(job, txnId, plan, replica, pair, new Templates(job));
    }

    static TChangelogInspectRequest request(ChangelogSwitchInfo job, long txnId, TStagedChangelogWrite plan,
            long replica, ReplicaPair pair, Templates templates) throws AnalysisException {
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
        var schema = templates.resolve(job, replica, pair);
        if (schema == null) {
            return null;
        }
        return new TChangelogInspectRequest().setPlan(plan).setBackendId(pair.getBackendId())
                .setPartitionId(pair.getPartitionId()).setBaseTabletId(pair.getBaseTabletId())
                .setBaseReplicaId(replica).setCompanionTabletId(pair.getCompanionId())
                .setCompanionReplicaId(pair.getReplicaId()).setPathHash(pair.getPathHash())
                .setSchemaHash(schema.schemaHash()).setStartVersion(schema.start())
                .setBaseSchemaHash(schema.baseHash());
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

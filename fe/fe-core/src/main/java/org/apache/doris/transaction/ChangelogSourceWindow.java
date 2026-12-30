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

import org.apache.doris.common.AnalysisException;
import org.apache.doris.persist.ChangelogSwitchInfo;
import org.apache.doris.transaction.ChangelogWritePlan.Published;
import org.apache.doris.tso.TSOTimestamp;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.LongPredicate;
import java.util.function.LongUnaryOperator;

/**
 * One leader's immutable (cut, upper] range. Advance only after the whole returned page
 * has durable coverage. An FE source is never a BE receipt or permission to publish.
 */
public final class ChangelogSourceWindow {
    private static final int PAGE_SIZE = 128;
    private static final int PENDING_SAMPLE_LIMIT = PAGE_SIZE * 32;

    private final ChangelogSwitchInfo job;
    private final Map<Long, Long> after;
    private final Map<Long, Long> upper;
    private final long lastTso;
    private final Map<Long, Long> visibilityLimits;
    private final Map<Long, Long> installedCut;
    private final boolean pendingInspection;

    private ChangelogSourceWindow(ChangelogSwitchInfo job, Map<Long, Long> after, Map<Long, Long> upper,
            long lastTso) {
        this(job, after, upper, lastTso, Map.of(), Map.of());
    }

    private ChangelogSourceWindow(ChangelogSwitchInfo job, Map<Long, Long> after, Map<Long, Long> upper,
            long lastTso, Map<Long, Long> visibilityLimits, Map<Long, Long> installedCut) {
        this(job, after, upper, lastTso, visibilityLimits, installedCut, false);
    }

    private ChangelogSourceWindow(ChangelogSwitchInfo job, Map<Long, Long> after, Map<Long, Long> upper,
            long lastTso, Map<Long, Long> visibilityLimits, Map<Long, Long> installedCut, boolean pendingInspection) {
        this.pendingInspection = pendingInspection;
        this.installedCut = Map.copyOf(installedCut);
        this.visibilityLimits = Map.copyOf(visibilityLimits);
        this.job = job;
        this.after = Map.copyOf(after);
        this.upper = Map.copyOf(upper);
        this.lastTso = lastTso;
    }

    public static ChangelogSourceWindow freeze(ChangelogSwitchInfo job, Map<Long, Long> cut,
            Map<Long, Long> upper, long lowerBound) throws AnalysisException {
        if (!ChangelogWritePlan.isPreparingEnable(job) || job.getState() != ChangelogSwitchInfo.State.PREPARED
                || lowerBound <= 0 || lowerBound > TSOTimestamp.MAX_REAL_TSO || cut == null || upper == null
                || !job.getPartitionVersions().keySet().equals(cut.keySet()) || !cut.keySet().equals(upper.keySet())) {
            throw new AnalysisException("Invalid changelog source window or incomplete partition set");
        }
        for (var start : job.getPartitionVersions().entrySet()) {
            Long from = cut.get(start.getKey());
            Long end = upper.get(start.getKey());
            if (from == null || end == null || from < start.getValue() || end < from) {
                throw new AnalysisException("Invalid changelog bounds for partition " + start.getKey());
            }
        }
        return new ChangelogSourceWindow(job, cut, upper, lowerBound - 1);
    }

    // Sample one head per partition. Reading a second transaction could require
    // another version beyond this sample, even when the first is fully known.
    public static ChangelogSourceWindow forHandoff(ChangelogSwitchInfo.ActivationDecision decision,
            Map<Long, Long> after, Map<Long, Long> upper) throws AnalysisException {
        long lower = decision.getStartTso();
        for (long last : decision.getLastCommits().values()) {
            lower = Math.max(lower, Math.addExact(last, 1L));
        }
        var window = freeze(decision.getPrepared(), after, upper, lower);
        var cut = decision.getCommitted();
        if (cut.isEmpty() || !cut.keySet().equals(window.after.keySet())) {
            throw new AnalysisException("Incomplete installed changelog cut");
        }
        for (var entry : window.after.entrySet()) {
            if (entry.getValue() < cut.get(entry.getKey()) || window.upper.get(entry.getKey()) - entry.getValue() > 1) {
                throw new AnalysisException("Invalid installed changelog frontier");
            }
        }
        return new ChangelogSourceWindow(window.job, window.after, window.upper, window.lastTso, Map.of(), cut);
    }

    // A prepared writer can finish after several ordinary mapped commits. Bound
    // the search by one page and prove every intervening version independently.
    // Keep the original journal frontier. An observation cannot advance a reader.
    public static ChangelogSourceWindow forPendingInspection(ChangelogSwitchInfo.ActivationDecision decision,
            Map<Long, Long> visible) throws AnalysisException {
        var cut = decision.getCommitted();
        var anchor = forHandoff(decision, cut, cut);
        Map<Long, Long> high = new HashMap<>();
        if (!cut.keySet().equals(visible.keySet())) {
            throw new AnalysisException("Missing pending publication partition");
        }
        for (var leg : cut.entrySet()) {
            long from = leg.getValue();
            long current = visible.get(leg.getKey());
            if (current < from) {
                throw new AnalysisException("Pending publication precedes installed cut");
            }
            high.put(leg.getKey(), current - from > PAGE_SIZE ? from + PAGE_SIZE : current);
        }
        return new ChangelogSourceWindow(anchor.job, cut, high, anchor.lastTso, Map.of(), cut, true);
    }

    /** Extend a fully acknowledged range without moving the lower cut or resetting event order. */
    public ChangelogSourceWindow extend(Map<Long, Long> newUpper) throws AnalysisException {
        if (!isComplete()) {
            throw new AnalysisException("Cannot extend an unfinished changelog source window");
        }
        return freeze(job, after, newUpper, lastTso + 1);
    }

    /**
     * Limit one private page to visible versions, without truncating the committed range.
     * The merge needs a known head from every unfinished partition. Its next cursor must
     * sample visibility again, including after a partial page or publication delay.
     */
    public ChangelogSourceWindow visiblePrefix(Map<Long, Long> visible) {
        if (!upper.keySet().equals(visible.keySet())) {
            return null;
        }
        Map<Long, Long> limits = new HashMap<>();
        for (var entry : upper.entrySet()) {
            long id = entry.getKey();
            Long version = visible.get(id);
            if (version == null || version < after.get(id)) {
                return null;
            }
            if (version < entry.getValue()) {
                if (version.equals(after.get(id))) {
                    return null;
                }
                limits.put(id, version);
            }
        }
        return limits.isEmpty() && visibilityLimits.isEmpty() ? this
                : new ChangelogSourceWindow(job, after, upper, lastTso, limits, installedCut);
    }

    public Map<Long, Long> getAfter() {
        return after;
    }

    public Map<Long, Long> getUpper() {
        return upper;
    }

    public boolean isComplete() {
        return after.equals(upper);
    }

    public static final class Batch {
        private final Map<Long, Published> ordered;
        private final ChangelogSourceWindow next;
        private final Map<Long, List<Predecessor>> preceding;

        private Batch(Map<Long, Published> ordered, ChangelogSourceWindow next) {
            this(ordered, next, Map.of());
        }

        private Batch(Map<Long, Published> ordered, ChangelogSourceWindow next,
                Map<Long, List<Predecessor>> preceding) {
            this.preceding = Map.copyOf(preceding);
            this.ordered = Collections.unmodifiableMap(ordered);
            this.next = next;
        }

        public Map<Long, Published> getOrdered() {
            return ordered;
        }

        public boolean samePredecessors(Batch other) {
            return other != null && preceding.keySet().equals(other.preceding.keySet())
                    && preceding.entrySet().stream().allMatch(e -> {
                        var old = e.getValue();
                        var now = other.preceding.get(e.getKey());
                        if (old.size() != now.size()) {
                            return false;
                        }
                        for (int i = 0; i < old.size(); i++) {
                            if (!old.get(i).sameReceipt(now.get(i))) {
                                return false;
                            }
                        }
                        return true;
                    });
        }

        public boolean follows(long partition, long version, long cut, long tso) {
            var candidate = preceding.get(partition);
            return version > cut && (candidate == null ? version - cut == 1
                    : version - cut == candidate.size() + 1 && candidate.get(candidate.size() - 1).tso < tso);
        }

        public ChangelogSourceWindow getNext() {
            return next;
        }
    }

    private record Key(long table, long partition, long version) {
    }

    private record Slot(long txn, long tso, int owners, boolean deferred) {
    }

    // Rebuilt by ordinary final-state replay. Store no state, job, or probe references.
    // Expiry and both label-cleaning paths retire the same keys. Ambiguous keys remain
    // unusable until all conflicting owners expire, even if one of them expires first.
    static final class Index {
        private final ConcurrentHashMap<Key, Slot> slots = new ConcurrentHashMap<>();

        // A late mixed schema retry can revoke the staged reports even on a VISIBLE
        // transaction. Remove the original keys, never reconstruct them from its current schema.
        // Conditional removal must compare installation identity. A replacement can have
        // exactly the same transaction ID and partition versions after replay.
        private static final class Registration {
            private final List<Key> keys;
            private volatile boolean revoked;

            private Registration(int size) {
                keys = new ArrayList<>(size);
            }
        }

        private final ConcurrentHashMap<Long, Registration> byTransaction = new ConcurrentHashMap<>();

        // Sample the two FIFO prefixes before acquiring the transaction manager write lock.
        // Replay can replace a registration with the same transaction ID while we sample.
        // Only the exact sampled registration is eligible for retirement.
        final class Expiry {
            private final Set<Registration> released = new HashSet<>();

            void inspect(Iterable<TransactionState> queue, int budget, Function<Long, LongUnaryOperator> read) {
                if (byTransaction.isEmpty()) {
                    return;
                }
                List<Registration> snapshot = new ArrayList<>();
                for (TransactionState state : queue) {
                    if (budget-- <= 0) {
                        break;
                    }
                    Registration current = byTransaction.get(state.getTransactionId());
                    if (current != null) {
                        snapshot.add(current);
                    }
                }
                evaluate(snapshot, read);
            }

            void inspectLabels(LongPredicate selected, Function<Long, LongUnaryOperator> read) {
                List<Registration> snapshot = new ArrayList<>();
                byTransaction.forEach((id, current) -> {
                    if (selected.test(id)) {
                        snapshot.add(current);
                    }
                });
                evaluate(snapshot, read);
            }

            // Collect identities before the first catalog lookup. A queue or label traversal
            // may otherwise pick up a later write and release it using a pre-cut frontier.
            // The other FIFO has its own snapshot and must sample its own frontiers.
            private void evaluate(List<Registration> snapshot, Function<Long, LongUnaryOperator> read) {
                Map<Long, LongUnaryOperator> frontiers = new HashMap<>();
                for (Registration current : snapshot) {
                    for (Key key : current.keys) {
                        long end = frontiers.computeIfAbsent(key.table, read).applyAsLong(key.partition);
                        if (key.version > end) {
                            // V2 journals a prefix. Explicit cleanup also requires every selected registration.
                            return;
                        }
                    }
                    released.add(current);
                }
            }

            boolean allowsAll() {
                return released.containsAll(byTransaction.values());
            }

            boolean allows(long txn) {
                Registration current = byTransaction.get(txn);
                return current == null || released.contains(current);
            }
        }

        void remove(long txn) {
            Registration removed = byTransaction.remove(txn);
            if (removed != null) {
                removed.revoked = true;
                discard(removed.keys);
            }
        }

        private void discard(List<Key> keys) {
            for (Key key : keys) {
                invalidate(key);
                slots.computeIfPresent(key, (ignored, old) ->
                        old.owners == 1 ? null : new Slot(0, 0, old.owners - 1, false));
            }
        }

        void add(TransactionState state, Map<Long, TransactionState> retained) {
            if (state.getTransactionStatus() != TransactionStatus.VISIBLE) {
                return;
            }
            Map<Long, TableCommitInfo> tables = state.getIdToTableCommitInfos();
            if (tables == null || tables.isEmpty()) {
                return;
            }
            long txn = state.getTransactionId();
            // Materialize only scalar keys and times before touching either index. In particular,
            // a failing second partition cannot leave a first leg with no reverse entry.
            Map<Key, Slot> pending = null;
            for (var entry : tables.entrySet()) {
                Long tableId = entry.getKey();
                boolean deferred = state.hasDeferredChangelog();
                if (tableId == null || (!state.hasStagedSource(tableId) && !deferred)) {
                    continue;
                }
                TableCommitInfo table = entry.getValue();
                if (table == null || table.getTableId() != tableId) {
                    return;
                }
                Map<Long, PartitionCommitInfo> parts = table.getIdToPartitionCommitInfo();
                if (parts == null || parts.isEmpty()) {
                    return;
                }
                long tso = table.getCommitTSO() == -1 ? table.getStagedCommitTso() : table.getCommitTSO();
                Slot slot = new Slot(txn, tso, 1, deferred);
                if (pending == null) {
                    pending = new HashMap<>();
                }
                for (var leg : parts.entrySet()) {
                    PartitionCommitInfo part = leg.getValue();
                    if (part == null || leg.getKey() == null || part.getPartitionId() != leg.getKey()) {
                        return;
                    }
                    if (!deferred || state.changelogGap(part.getPartitionId()) > 0) {
                        pending.put(new Key(tableId, leg.getKey(), part.getVersion()), slot);
                    }
                }
            }
            if (pending == null || pending.isEmpty() || retained.get(txn) != state || byTransaction.containsKey(txn)) {
                return;
            }
            Registration registration = new Registration(pending.size());
            boolean installed = false;
            try {
                for (var entry : pending.entrySet()) {
                    slots.merge(entry.getKey(), entry.getValue(), (old, ignored) -> {
                        invalidate(entry.getKey());
                        return new Slot(0, 0, old.owners + 1, false);
                    });
                    registration.keys.add(entry.getKey());
                }
                installed = byTransaction.putIfAbsent(txn, registration) == null;
            } finally {
                if (!installed) {
                    discard(registration.keys);
                }
            }
            if (installed && retained.get(txn) != state && byTransaction.remove(txn, registration)) {
                discard(registration.keys);
            }
        }

        // Aligned groups of staged events and native receipts. The only shared objects are
        // immutable physical pairs from the installed placement. No transaction, job,
        // probe or row data is kept here. Replay can insert the leaves in any order.
        private record Block(long table, long partition, long start, long width) {
            static Block at(Key key, long width) {
                return new Block(key.table, key.partition, key.version & -width, width);
            }
        }

        private record Span(long job, long low, long high, long earliestGap, boolean hasEvent,
                Map<Long, ChangelogSwitchInfo.ReplicaPair> pairs) {
            static Span merge(Span left, Span right) {
                if (left == null || right == null || left.job != right.job || left.high >= right.low) {
                    return null;
                }
                // Only parents present in both halves with the same installed pair
                // can use the summary. Never splice a different placement into it.
                var common = new HashMap<>(left.pairs);
                common.entrySet().removeIf(e -> right.pairs.get(e.getKey()) != e.getValue());
                // A staged event has no outgoing dependency. Its zero must never
                // mask a native edge that reaches outside this group.
                long gap = left.earliestGap == 0 ? right.earliestGap : right.includeGap(left.earliestGap);
                return common.isEmpty() ? null
                        : new Span(left.job, left.low, right.high, gap, left.hasEvent || right.hasEvent,
                                Map.copyOf(common));
            }

            long includeGap(long required) {
                return earliestGap == 0 ? required : Math.min(required, earliestGap);
            }
        }

        private final ConcurrentHashMap<Block, Span> spans = new ConcurrentHashMap<>();

        private void invalidate(Key key) {
            // A parent can only exist if both children exist. Removal runs bottom up.
            for (long width = 1; width > 0; width <<= 1) {
                if (spans.remove(Block.at(key, width)) == null) {
                    break;
                }
            }
        }

        void cover(TransactionState state, ChangelogSwitchInfo job, Map<Long, TransactionState> retained) {
            long txn = state.getTransactionId();
            Registration owner = byTransaction.get(txn);
            if (owner == null || owner.revoked || retained.get(txn) != state) {
                return;
            }
            state.watchStagedRange(() -> {
                owner.revoked = true;
                if (byTransaction.get(txn) == owner) {
                    owner.keys.forEach(this::invalidate);
                }
            });
            if (state.hasDeferredChangelog()) {
                coverNativeReceipts(state, job, retained, owner);
                return;
            }
            Published source = state.getPublishedChangelogSource(job);
            if (source == null || source.isBaseOnly() || source.getEventTso() < job.getFrozenCut().getLowerBound()) {
                return;
            }
            Map<Long, Map<Long, ChangelogSwitchInfo.ReplicaPair>> targets = new HashMap<>();
            var installed = job.getPlacement().getPairs();
            source.getProbe().getTargets().forEach((parent, pair) ->
                    targets.computeIfAbsent(pair.getPartitionId(), ignored -> new HashMap<>())
                            .put(parent, installed.get(parent)));
            for (Key key : owner.keys) {
                if (key.table != job.getTableId() || source.getVersion(key.partition) != key.version) {
                    continue;
                }
                long tso = source.getEventTso();
                var leaf = new Span(job.getJobId(), tso, tso, 0, true,
                        Map.copyOf(targets.get(key.partition)));
                var ready = spans.compute(Block.at(key, 1), (block, ignored) -> {
                    Slot slot = slots.get(key);
                    return !owner.revoked && byTransaction.get(txn) == owner && retained.get(txn) == state
                            && slot != null && !slot.deferred && slot.owners == 1 && slot.txn == txn && slot.tso == tso
                            ? leaf : null;
                });
                if (ready != null) {
                    join(key);
                }
            }
        }

        // Zero identifies a staged span. Every native edge must point strictly backwards.
        // Keep its earliest dependency so a jump cannot skip a missing event.
        private void coverNativeReceipts(TransactionState state, ChangelogSwitchInfo job,
                Map<Long, TransactionState> retained, Registration owner) {
            long txn = state.getTransactionId();
            long tso = state.getCommitTSO();
            for (Key key : owner.keys) {
                if (key.table != job.getTableId() || key.version <= 1
                        || priorReceipt(job, key.partition, key.version, tso, retained) != state) {
                    continue;
                }
                Map<Long, ChangelogSwitchInfo.ReplicaPair> pairs = new HashMap<>();
                job.getPlacement().getPairs().forEach((parent, pair) -> {
                    if (pair.getPartitionId() == key.partition && state.defersChangelogReplica(pair.getReplicaId())) {
                        pairs.put(parent, pair);
                    }
                });
                if (pairs.isEmpty()) {
                    continue;
                }
                var leaf = new Span(job.getJobId(), tso, tso, state.changelogGap(key.partition), false,
                        Map.copyOf(pairs));
                var ready = spans.compute(Block.at(key, 1), (block, ignored) -> {
                    Slot slot = slots.get(key);
                    return !owner.revoked && byTransaction.get(txn) == owner && retained.get(txn) == state
                            && slot != null && slot.deferred && slot.owners == 1 && slot.txn == txn && slot.tso == tso
                            ? leaf : null;
                });
                if (ready != null) {
                    join(key);
                }
            }
        }

        private void join(Key key) {
            for (long width = 2; width > 0; width <<= 1) {
                Block block = Block.at(key, width);
                long half = width / 2;
                var left = new Block(key.table, key.partition, block.start, half);
                var right = new Block(key.table, key.partition, block.start + half, half);
                if (spans.compute(block, (k, old) -> Span.merge(spans.get(left), spans.get(right))) == null) {
                    break;
                }
            }
        }

        record Pending(List<Published> staged, List<TransactionState> receipts, Map<Block, Span> groups, Index owner) {
            boolean covers(long parent, ChangelogSwitchInfo.ReplicaPair pair) {
                for (var receipt : receipts) {
                    if (!receipt.defersChangelogReplica(pair.getReplicaId())) {
                        return false;
                    }
                }
                for (var entry : groups.entrySet()) {
                    Span span = entry.getValue();
                    if (span.pairs.get(parent) != pair || owner.spans.get(entry.getKey()) != span) {
                        return false;
                    }
                }
                for (Published source : staged) {
                    if (!pair.equals(source.getProbe().getTargets().get(parent))) {
                        return false;
                    }
                }
                return true;
            }
        }

        // Old sinks can commit on either side of an ordinary mapped write. Follow
        // only the consecutive staged suffix in descending commit order. A native
        // receipt can precede a continuous report. It never proves a source.
        Pending pending(ChangelogSwitchInfo job, long partition, long gap, long visible, long visibleTso,
                long currentTso, Map<Long, TransactionState> retained, Map<TransactionState, Published> sources) {
            List<Published> staged = new ArrayList<>();
            Map<Block, Span> groups = new HashMap<>();
            long before = currentTso;
            int budget = PAGE_SIZE;
            for (long version = visible; version >= gap && budget-- > 0; version--) {
                // The two ends always go through the exact retained source checks.
                // A contiguous run needs at most two aligned groups per bit of a long.
                if (visible - gap >= PAGE_SIZE && version < visible && version > gap) {
                    long width = Math.min(Long.lowestOneBit(version + 1), Long.highestOneBit(version - gap));
                    for (; width > 1; width >>= 1) {
                        var block = new Block(job.getTableId(), partition, version - width + 1, width);
                        Span span = spans.get(block);
                        if (span != null && span.earliestGap == 0 && span.job == job.getJobId() && span.high < before
                                && span.low >= job.getFrozenCut().getLowerBound()) {
                            groups.put(block, span);
                            before = span.low;
                            version -= width - 1;
                            break;
                        }
                    }
                    if (width > 1) {
                        continue;
                    }
                }
                Slot slot = slots.get(new Key(job.getTableId(), partition, version));
                if (slot == null || slot.owners != 1 || slot.txn <= 0 || slot.tso <= 0 || slot.tso >= before
                        || (version == visible && slot.tso != visibleTso)) {
                    return null;
                }
                if (slot.deferred) {
                    TransactionState receipt = priorReceipt(job, partition, version, slot.tso, retained);
                    if (receipt == null || receipt.changelogGap(partition) > gap) {
                        return null;
                    }
                    Published first = predecessor(job, partition, gap, slot.tso, retained, sources);
                    if (first == null) {
                        // A continuous report may end immediately before a mapped version.
                        // Prove that exact native gap separately, without moving the watermark
                        // or allowing a native receipt to become a staged event.
                        return nativeGap(job, partition, gap, version, slot.tso, receipt,
                                retained, sources, staged, groups);
                    }
                    long prior = receipt.changelogGap(partition);
                    List<TransactionState> receipts = new ArrayList<>();
                    receipts.add(receipt);
                    if (prior < gap) {
                        // An old prepared writer can finish after a mapped writer. The preceding
                        // hole may be a receipt, so trace it back to its earlier staged event.
                        Published anchor = nativeOrigin(job, partition, prior, first.getEventTso(),
                                retained, sources, receipts, groups);
                        if (anchor == null) {
                            return null;
                        }
                        staged.add(anchor);
                    }
                    staged.add(first);
                    return new Pending(staged, receipts, groups, this);
                }
                Published source = predecessor(job, partition, version, before, retained, sources);
                if (source == null || source.getEventTso() != slot.tso) {
                    return null;
                }
                staged.add(source);
                if (version == gap) {
                    return new Pending(staged, List.of(), groups, this);
                }
                before = slot.tso;
            }
            // Never perform an unbounded history scan under a writer lock.
            return null;
        }

        private Pending nativeGap(ChangelogSwitchInfo job, long partition, long gap, long version, long tso,
                TransactionState latest, Map<Long, TransactionState> retained, Map<TransactionState, Published> sources,
                List<Published> staged, Map<Block, Span> groups) {
            Slot slot = slots.get(new Key(job.getTableId(), partition, gap));
            if (slot == null || !slot.deferred || slot.tso <= 0 || (gap < version && slot.tso >= tso)) {
                return null;
            }
            TransactionState head = priorReceipt(job, partition, gap, slot.tso, retained);
            if (head == null || (gap == version && head != latest)) {
                return null;
            }
            // Require the original retained source even after it has been reported. A
            // subsequent receipt may point at this same gap, but not at an unrelated one.
            long origin = head.changelogGap(partition);
            long prior = latest.changelogGap(partition);
            if (prior < origin || prior > gap) {
                return null;
            }
            List<TransactionState> receipts = new ArrayList<>();
            receipts.add(latest);
            if (head != latest) {
                receipts.add(head);
            }
            Published source = nativeOrigin(job, partition, origin, slot.tso, retained, sources, receipts, groups);
            if (source == null) {
                return null;
            }
            // A delayed prepared transaction may separate two chains of native receipts.
            // In that case prove the entire interval between the two original events.
            if (prior != gap && prior != origin) {
                Published other = nativeOrigin(job, partition, prior, slot.tso, retained, sources, receipts, groups);
                if (other == null) {
                    return null;
                }
                if (other != source) {
                    boolean forward = source.getVersion(partition) < other.getVersion(partition);
                    if (!connects(job, partition, forward ? source : other, forward ? other : source, groups)) {
                        return null;
                    }
                    staged.add(other);
                }
            }
            staged.add(source);
            return new Pending(staged, receipts, groups, this);
        }

        // The endpoints have already passed the exact retained-source checks. The interior
        // must be complete, ordered and on the same placement. Keep the summaries for the
        // identity check in Pending.covers so that expiry or replay revokes this proof too.
        private boolean connects(ChangelogSwitchInfo job, long partition, Published earlier, Published later,
                Map<Block, Span> groups) {
            long lower = earlier.getVersion(partition);
            long cursor = later.getVersion(partition) - 1;
            long before = later.getEventTso();
            if (cursor < lower || before <= earlier.getEventTso()) {
                return false;
            }
            for (int remaining = Long.SIZE * 2; remaining > 0 && cursor > lower; remaining--) {
                long width = Math.min(Long.lowestOneBit(cursor + 1), Long.highestOneBit(cursor - lower));
                for (; width > 0; width >>= 1) {
                    var block = new Block(job.getTableId(), partition, cursor - width + 1, width);
                    Span span = spans.get(block);
                    if (span != null && span.job == job.getJobId() && span.high < before
                            && span.low > earlier.getEventTso()
                            && (span.earliestGap == 0 || span.earliestGap >= lower)) {
                        groups.put(block, span);
                        before = span.low;
                        cursor -= width;
                        break;
                    }
                }
                if (width == 0) {
                    return false;
                }
            }
            return cursor == lower;
        }

        private Published nativeOrigin(ChangelogSwitchInfo job, long partition, long origin, long before,
                Map<Long, TransactionState> retained, Map<TransactionState, Published> sources,
                List<TransactionState> receipts, Map<Block, Span> groups) {
            // Each independently advanced prefix can expose another deferred native
            // version. Recheck every earlier receipt on the way back to an actual event.
            // Never scan an unbounded history on the transaction finishing thread.
            for (int remaining = PAGE_SIZE; remaining > 0; remaining--) {
                Published source = predecessor(job, partition, origin, before, retained, sources);
                if (source != null) {
                    return source;
                }
                // When all links end within this block or at its immediate predecessor,
                // only that predecessor is left to prove. Preserve exact sparse lookups.
                long width = Math.min(Long.lowestOneBit(origin + 1), Long.highestOneBit(origin));
                for (; width > 1; width >>= 1) {
                    var block = new Block(job.getTableId(), partition, origin - width + 1, width);
                    Span span = spans.get(block);
                    if (span != null && !span.hasEvent && span.earliestGap > 0
                            && span.earliestGap == block.start - 1
                            && span.job == job.getJobId() && span.high < before
                            && span.low >= job.getFrozenCut().getLowerBound()) {
                        groups.put(block, span);
                        before = span.low;
                        origin -= width;
                        break;
                    }
                }
                if (width > 1) {
                    continue;
                }
                Slot earlier = slots.get(new Key(job.getTableId(), partition, origin));
                if (earlier == null || !earlier.deferred || earlier.tso <= 0 || earlier.tso >= before) {
                    return null;
                }
                TransactionState previous = priorReceipt(job, partition, origin, earlier.tso, retained);
                if (previous == null) {
                    return null;
                }
                receipts.add(previous);
                before = earlier.tso;
                origin = previous.changelogGap(partition);
            }
            return coveredOrigin(job, partition, origin, before, retained, sources, groups);
        }

        // A replica can stay several versions behind for more than one page. Prove every
        // intervening receipt down to the earliest edge, including links crossing a block
        // boundary. A delayed staged event may be inside the range. It cannot terminate
        // verification while an earlier edge is outstanding.
        private Published coveredOrigin(ChangelogSwitchInfo job, long partition, long cursor, long before,
                Map<Long, TransactionState> retained, Map<TransactionState, Published> sources,
                Map<Block, Span> groups) {
            long earliest = cursor;
            // Bound work even if many delayed events interrupt otherwise contiguous native blocks.
            for (int remaining = Long.SIZE * 2; remaining > 0 && cursor > 0; remaining--) {
                Published source = predecessor(job, partition, cursor, before, retained, sources);
                if (source != null && earliest == cursor) {
                    return source;
                }
                // Only skip a complete group when there is a required version
                // strictly before it. Always validate the final staged event exactly.
                Slot slot = slots.get(new Key(job.getTableId(), partition, cursor));
                if (slot == null || (!slot.deferred && source == null)) {
                    return null;
                }
                long width = Math.min(Long.lowestOneBit(cursor + 1), Long.highestOneBit(cursor));
                for (; width > 0; width >>= 1) {
                    var block = new Block(job.getTableId(), partition, cursor - width + 1, width);
                    Span span = spans.get(block);
                    if (span != null && span.job == job.getJobId() && span.high < before
                            && span.includeGap(earliest) < block.start
                            && span.low >= job.getFrozenCut().getLowerBound()) {
                        groups.put(block, span);
                        before = span.low;
                        earliest = span.includeGap(earliest);
                        cursor -= width;
                        break;
                    }
                }
                if (width == 0) {
                    return null;
                }
            }
            return null;
        }

        private TransactionState priorReceipt(ChangelogSwitchInfo job, long partition, long version, long tso,
                Map<Long, TransactionState> retained) {
            Key key = new Key(job.getTableId(), partition, version);
            Slot slot = slots.get(key);
            if (slot == null || !slot.deferred || slot.owners != 1 || slot.txn <= 0 || slot.tso != tso) {
                return null;
            }
            Registration registration = byTransaction.get(slot.txn);
            TransactionState state = retained.get(slot.txn);
            if (registration == null || state == null || !state.hasDeferredChangelog()
                    || !state.matchesHandoffSink(job, TransactionStatus.VISIBLE) || state.getCommitTSO() != tso
                    || state.changelogGap(partition) <= 0 || state.changelogGap(partition) >= version) {
                return null;
            }
            var info = state.getIdToTableCommitInfos().get(job.getTableId());
            if (info == null || info.getTableId() != job.getTableId() || info.getCommitTSO() != tso) {
                return null;
            }
            var commit = info.getPartitionCommitInfo(partition);
            return commit != null && !commit.isTempPartition() && commit.getPartitionId() == partition
                    && commit.getVersion() == version && commit.getTso() == tso && retained.get(slot.txn) == state
                    && slots.get(key) == slot && byTransaction.get(slot.txn) == registration ? state : null;
        }

        // A missing historical event may explain a lagging companion. This lookup
        // never proves its durability and never moves the read cursor.
        private Published predecessor(ChangelogSwitchInfo job, long partition, long version, long nextTso,
                Map<Long, TransactionState> retained, Map<TransactionState, Published> sources) {
            Key key = new Key(job.getTableId(), partition, version);
            Slot slot = slots.get(key);
            if (slot == null || slot.deferred || slot.owners != 1 || slot.txn <= 0 || job.getFrozenCut() == null
                    || slot.tso < job.getFrozenCut().getLowerBound() || slot.tso >= nextTso) {
                return null;
            }
            Registration registration = byTransaction.get(slot.txn);
            TransactionState previous = retained.get(slot.txn);
            if (registration == null || previous == null || !previous.hasStagedSource(job.getTableId())) {
                return null;
            }
            Published source = sources.computeIfAbsent(previous, txn -> txn.getPublishedChangelogSource(job));
            return source != null && !source.isBaseOnly() && source.getEventTso() == slot.tso
                    && source.getVersion(partition) == version && retained.get(slot.txn) == previous
                    && slots.get(key) == slot && byTransaction.get(slot.txn) == registration ? source : null;
        }

        Slot require(Key key) throws AnalysisException {
            Slot slot = slots.get(key);
            if (slot == null || slot.deferred || slot.txn <= 0 || !byTransaction.containsKey(slot.txn)) {
                throw new AnalysisException("Missing, expired or ambiguous changelog source for partition "
                        + key.partition + " version " + key.version);
            }
            return slot;
        }
    }

    private record NativeHead(Slot slot, TransactionState state) {
    }

    // Merge only the exact next version of every unfinished partition. A missing head
    // blocks the whole merge because it might precede even the smallest known TSO.
    private void enqueue(Index index, TreeMap<Long, Set<Long>> heads, long partition, long through, long previous)
            throws AnalysisException {
        if (through == upper.get(partition)) {
            return;
        }
        Slot head = index.require(new Key(job.getTableId(), partition, through + 1));
        if (head.tso <= previous || head.tso > TSOTimestamp.MAX_REAL_TSO) {
            throw new AnalysisException("Invalid changelog event time for partition " + partition
                    + " version " + (through + 1));
        }
        heads.computeIfAbsent(head.tso, ignored -> new HashSet<>()).add(partition);
    }

    // A lost reply can leave some partitions reporting the event and others
    // still one version behind. Revisit every original leg, including the ones
    // already reported. Only those at the frontier can move the cursor.
    private boolean matchesHeads(Published source, Set<Long> heads) {
        Map<Long, Long> versions = source.getVersions();
        if (installedCut.isEmpty()) {
            return versions.keySet().equals(heads);
        }
        if (source.isBaseOnly() || !versions.keySet().containsAll(heads)) {
            return false;
        }
        for (var leg : versions.entrySet()) {
            long id = leg.getKey();
            Long cut = installedCut.get(id);
            if (cut == null || leg.getValue() <= cut || (!heads.contains(id) && leg.getValue() > after.get(id))) {
                return false;
            }
        }
        return true;
    }

    private record Predecessor(long txn, long tso, TransactionState state) {
        private boolean sameReceipt(Predecessor other) {
            return state == other.state && txn == other.txn && tso == other.tso;
        }
    }

    // A native full-row sink has no staged slot. Inspect retained final states
    // off the write path. Never infer an ordinary write from an empty index.
    private Map<Long, List<Predecessor>> predecessors(Index index, Map<Long, TransactionState> retained)
            throws AnalysisException {
        Map<Long, Long> through = new HashMap<>();
        // A single commit may touch several partitions. Bound the work of locating
        // each leg independently of the page limit on distinct transactions.
        int remaining = PENDING_SAMPLE_LIMIT;
        for (var e : after.entrySet()) {
            long id = e.getKey();
            long end = e.getValue();
            while (end < upper.get(id) && !index.slots.containsKey(new Key(job.getTableId(), id, end + 1))) {
                if (--remaining < 0) {
                    throw new AnalysisException("Too many pending native predecessors");
                }
                end++;
            }
            if (end > e.getValue()) {
                through.put(id, end);
            }
        }
        if (through.isEmpty()) {
            return Map.of();
        }
        // Sample retained states once for the whole page, even for a multi-partition sink.
        Map<Key, Predecessor> receipts = new HashMap<>();
        int budget = PENDING_SAMPLE_LIMIT;
        Set<Long> commits = new HashSet<>();
        for (var entry : retained.entrySet()) {
            if (--budget < 0) {
                throw new AnalysisException("Pending native observation exceeded its bounded sample");
            }
            TransactionState state = entry.getValue();
            var info = state.getIdToTableCommitInfos().get(job.getTableId());
            if (info == null) {
                continue;
            }
            for (var part : info.getIdToPartitionCommitInfo().entrySet()) {
                long id = part.getKey();
                var leg = part.getValue();
                if (!through.containsKey(id) || leg.getVersion() <= after.get(id)
                        || leg.getVersion() > through.get(id)) {
                    continue;
                }
                long tso = state.getCommitTSO();
                long txn = state.getTransactionId();
                var key = new Key(job.getTableId(), id, leg.getVersion());
                if (txn <= 0 || entry.getKey() != txn || !state.matchesHandoffSink(job, TransactionStatus.VISIBLE)
                        || state.hasDeferredChangelog() || state.hasStagedSource(job.getTableId())
                        || state.getErrorReplicas() == null || !state.getErrorReplicas().isEmpty()
                        || info.getTableId() != job.getTableId() || info.getCommitTSO() != tso
                        || leg.isTempPartition() || leg.getPartitionId() != id || leg.getTso() != tso
                        || tso <= lastTso || tso > TSOTimestamp.MAX_REAL_TSO || retained.get(txn) != state
                        || receipts.putIfAbsent(key, new Predecessor(txn, tso, state)) != null) {
                    throw new AnalysisException("Incomplete or ambiguous native predecessor");
                }
                if (commits.add(txn) && commits.size() > PAGE_SIZE) {
                    throw new AnalysisException("Too many pending native commits");
                }
            }
        }
        Map<Long, List<Predecessor>> result = new HashMap<>();
        for (var entry : through.entrySet()) {
            long id = entry.getKey();
            long previous = lastTso;
            List<Predecessor> ordered = new ArrayList<>();
            for (long version = after.get(id); version < entry.getValue(); version++) {
                var receipt = receipts.get(new Key(job.getTableId(), id, version + 1));
                if (receipt == null || receipt.tso <= previous) {
                    throw new AnalysisException("Missing or unordered native predecessor");
                }
                ordered.add(receipt);
                previous = receipt.tso;
            }
            result.put(id, List.copyOf(ordered));
        }
        return result;
    }

    private Batch inspectPending(Index index, Map<Long, TransactionState> retained) throws AnalysisException {
        var preceding = predecessors(index, retained);
        Map<Long, Long> head = new HashMap<>(after);
        Map<Long, Long> limits = new HashMap<>(upper);
        preceding.forEach((id, value) -> head.put(id, after.get(id) + value.size()));
        limits.replaceAll((id, high) -> high.equals(head.get(id)) ? high : head.get(id) + 1);
        var probe = new ChangelogSourceWindow(job, head, limits, lastTso, Map.of(), installedCut);
        var result = probe.read(job, index, retained);
        if (result.ordered.size() != 1) {
            throw new AnalysisException("No unique delayed source");
        }
        var source = result.ordered.values().iterator().next();
        Map<Long, List<Predecessor>> observed = new HashMap<>();
        for (var e : preceding.entrySet()) {
            long id = e.getKey();
            var receipts = e.getValue();
            int count = 0;
            for (var prior : receipts) {
                count++;
                long version = after.get(id) + count;
                if (prior.tso == source.getCommitTso() || retained.get(prior.txn) != prior.state
                        || index.slots.containsKey(new Key(job.getTableId(), id, version))) {
                    throw new AnalysisException("Native predecessor changed during inspection");
                }
                if (prior.tso > source.getCommitTso()) {
                    if (source.getVersions().containsKey(id)) {
                        throw new AnalysisException("Native predecessor overtook its delayed source");
                    }
                    // This partition did not take part in the delayed write. Pin the first
                    // later receipt as an upper bound across reads, without chasing newer
                    // arrivals or advancing the installed cursor on that partition.
                    break;
                }
            }
            observed.put(id, count == receipts.size() ? receipts : List.copyOf(receipts.subList(0, count)));
        }
        return new Batch(result.ordered, this, observed);
    }

    Batch read(ChangelogSwitchInfo current, Index index, Map<Long, TransactionState> retained)
            throws AnalysisException {
        if (current != job) {
            throw new AnalysisException("Stale changelog source window");
        }
        if (pendingInspection) {
            return inspectPending(index, retained);
        }
        Map<Long, Long> through = new HashMap<>(after);
        TreeMap<Long, Set<Long>> heads = new TreeMap<>();
        long previous = lastTso;
        Map<Key, NativeHead> bounds = installedCut.isEmpty() ? Map.of() : new HashMap<>();
        for (var entry : through.entrySet()) {
            long partition = entry.getKey();
            long version = entry.getValue();
            if (!installedCut.isEmpty() && version < upper.get(partition)) {
                // A partition that already reported a staged event may now face a native receipt.
                // It bounds the merge by time but can neither supply an event nor advance a cursor.
                Key key = new Key(job.getTableId(), partition, version + 1);
                Slot slot = index.slots.get(key);
                if (slot != null && slot.deferred) {
                    var state = index.priorReceipt(job, partition, key.version, slot.tso, retained);
                    if (state == null || slot.tso <= previous || slot.tso > TSOTimestamp.MAX_REAL_TSO) {
                        throw new AnalysisException("Invalid native changelog receipt for partition " + partition);
                    }
                    bounds.put(key, new NativeHead(slot, state));
                    continue;
                }
            }
            enqueue(index, heads, partition, version, previous);
        }
        Map<Long, Published> ordered = new LinkedHashMap<>();
        Map<Long, TransactionState> sampled = new HashMap<>();
        while (!heads.isEmpty()) {
            var first = heads.pollFirstEntry();
            long partition = first.getValue().iterator().next();
            long txn = index.require(new Key(job.getTableId(), partition, through.get(partition) + 1)).txn;
            TransactionState state = retained.get(txn);
            Published source = state == null ? null : state.getPublishedChangelogSource(job);
            // Require the entire original transaction with one unique TSO.
            if (source == null || source.getEventTso() != first.getKey()
                    || !matchesHeads(source, first.getValue()) || ordered.containsKey(txn)) {
                throw new AnalysisException("Missing or inconsistent changelog manifest for transaction " + txn);
            }
            boolean atLimit = false;
            for (var leg : source.getVersions().entrySet()) {
                boolean head = first.getValue().contains(leg.getKey());
                if ((head && leg.getValue() != through.get(leg.getKey()) + 1)
                        || index.require(new Key(job.getTableId(), leg.getKey(), leg.getValue())).txn != txn) {
                    throw new AnalysisException("Non-contiguous changelog transaction " + txn);
                }
                atLimit |= leg.getValue().equals(visibilityLimits.get(leg.getKey()));
            }
            ordered.put(txn, source);
            sampled.put(txn, state);
            previous = first.getKey();
            for (long id : first.getValue()) {
                through.put(id, source.getVersions().get(id));
            }
            // Stop only after consuming the complete transaction. Once a partition's
            // next head is invisible it could precede every other known head.
            if (!installedCut.isEmpty() || ordered.size() == PAGE_SIZE || atLimit) {
                break;
            }
            for (var leg : source.getVersions().entrySet()) {
                enqueue(index, heads, leg.getKey(), leg.getValue(), previous);
            }
        }
        for (var entry : sampled.entrySet()) {
            if (retained.get(entry.getKey()) != entry.getValue()) {
                throw new AnalysisException("Changelog source expired during lookup for transaction " + entry.getKey());
            }
            // A mixed retry can revoke the original reports without replacing the transaction.
            if (!entry.getValue().hasStagedSource(job.getTableId())) {
                throw new AnalysisException("Changelog reports revoked during lookup for transaction "
                        + entry.getKey());
            }
            Published source = ordered.get(entry.getKey());
            for (var leg : source.getVersions().entrySet()) {
                Slot slot = index.require(new Key(job.getTableId(), leg.getKey(), leg.getValue()));
                if (slot.txn != entry.getKey() || slot.tso != source.getEventTso()) {
                    throw new AnalysisException("Changelog source changed during lookup for transaction "
                            + entry.getKey());
                }
            }
        }
        for (var entry : bounds.entrySet()) {
            Key key = entry.getKey();
            NativeHead bound = entry.getValue();
            long tso = bound.slot.tso;
            if (ordered.size() != 1 || previous >= tso || index.slots.get(key) != bound.slot
                    || index.priorReceipt(job, key.partition, key.version, tso, retained) != bound.state) {
                throw new AnalysisException("Missing earlier event or stale receipt for partition " + key.partition);
            }
        }
        return new Batch(ordered, new ChangelogSourceWindow(job, through, upper, previous));
    }
}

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

/**
 * One leader's immutable (cut, upper] range. Advance only after the whole returned page
 * has durable coverage. An FE source is never a BE receipt or permission to publish.
 */
public final class ChangelogSourceWindow {
    private static final int PAGE_SIZE = 128;

    private final ChangelogSwitchInfo job;
    private final Map<Long, Long> after;
    private final Map<Long, Long> upper;
    private final long lastTso;

    private ChangelogSourceWindow(ChangelogSwitchInfo job, Map<Long, Long> after, Map<Long, Long> upper,
            long lastTso) {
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

    /** Extend a fully acknowledged range without moving the lower cut or resetting event order. */
    public ChangelogSourceWindow extend(Map<Long, Long> newUpper) throws AnalysisException {
        if (!isComplete()) {
            throw new AnalysisException("Cannot extend an unfinished changelog source window");
        }
        return freeze(job, after, newUpper, lastTso + 1);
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

        private Batch(Map<Long, Published> ordered, ChangelogSourceWindow next) {
            this.ordered = Collections.unmodifiableMap(ordered);
            this.next = next;
        }

        public Map<Long, Published> getOrdered() {
            return ordered;
        }

        public ChangelogSourceWindow getNext() {
            return next;
        }
    }

    private record Key(long table, long partition, long version) {
    }

    private record Slot(long txn, long tso, int owners) {
    }

    // Rebuilt by ordinary final-state replay. Store no state, job, or probe references.
    // Expiry and both label-cleaning paths retire the same keys. Ambiguous keys remain
    // unusable until all conflicting owners expire, even if one of them expires first.
    static final class Index {
        private final ConcurrentHashMap<Key, Slot> slots = new ConcurrentHashMap<>();

        // A late mixed schema retry can revoke the staged reports even on a VISIBLE
        // transaction. Remove the original keys, never reconstruct them from its current schema.
        private final ConcurrentHashMap<Long, List<Key>> byTransaction = new ConcurrentHashMap<>();

        void remove(long txn) {
            List<Key> keys = byTransaction.remove(txn);
            if (keys != null) {
                discard(keys);
            }
        }

        private void discard(List<Key> keys) {
            for (Key key : keys) {
                slots.computeIfPresent(key, (ignored, old) ->
                        old.owners == 1 ? null : new Slot(0, 0, old.owners - 1));
            }
        }

        void add(TransactionState state, Map<Long, TransactionState> retained) {
            if (state.getTransactionStatus() != TransactionStatus.VISIBLE) {
                return;
            }
            long txn = state.getTransactionId();
            List<Key> keys = null;
            for (TableCommitInfo table : state.getIdToTableCommitInfos().values()) {
                if (table == null || !state.hasStagedSource(table.getTableId())
                        || table.getIdToPartitionCommitInfo() == null) {
                    continue;
                }
                long tso = table.getCommitTSO() == -1 ? table.getStagedCommitTso() : table.getCommitTSO();
                Slot slot = new Slot(txn, tso, 1);
                if (keys == null) {
                    keys = new ArrayList<>();
                }
                for (PartitionCommitInfo part : table.getIdToPartitionCommitInfo().values()) {
                    if (part != null) {
                        Key key = new Key(table.getTableId(), part.getPartitionId(), part.getVersion());
                        keys.add(key);
                        slots.merge(key, slot, (old, ignored) -> new Slot(0, 0, old.owners + 1));
                    }
                }
            }
            if (keys != null) {
                // An expiry concurrent with installation must not leave a dangling index.
                if (byTransaction.putIfAbsent(txn, keys) != null
                        || (retained.get(txn) != state && byTransaction.remove(txn, keys))) {
                    discard(keys);
                }
            }
        }

        Slot require(Key key) throws AnalysisException {
            Slot slot = slots.get(key);
            if (slot == null || slot.txn <= 0) {
                throw new AnalysisException("Missing, expired or ambiguous changelog source for partition "
                        + key.partition + " version " + key.version);
            }
            return slot;
        }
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

    Batch read(ChangelogSwitchInfo current, Index index, Map<Long, TransactionState> retained)
            throws AnalysisException {
        if (current != job) {
            throw new AnalysisException("Stale changelog source window");
        }
        Map<Long, Long> through = new HashMap<>(after);
        TreeMap<Long, Set<Long>> heads = new TreeMap<>();
        long previous = lastTso;
        for (var entry : through.entrySet()) {
            enqueue(index, heads, entry.getKey(), entry.getValue(), previous);
        }
        Map<Long, Published> ordered = new LinkedHashMap<>();
        Map<Long, TransactionState> sampled = new HashMap<>();
        while (!heads.isEmpty()) {
            var first = heads.pollFirstEntry();
            long partition = first.getValue().iterator().next();
            long txn = index.require(new Key(job.getTableId(), partition, through.get(partition) + 1)).txn;
            TransactionState state = retained.get(txn);
            Published source = state == null ? null : state.getPublishedChangelogSource(job);
            // All legs must be at the frontier, inside the same cut, with one unique TSO.
            if (source == null || source.getEventTso() != first.getKey()
                    || !source.getVersions().keySet().equals(first.getValue()) || ordered.containsKey(txn)) {
                throw new AnalysisException("Missing or inconsistent changelog manifest for transaction " + txn);
            }
            for (var leg : source.getVersions().entrySet()) {
                if (leg.getValue() != through.get(leg.getKey()) + 1
                        || index.require(new Key(job.getTableId(), leg.getKey(), leg.getValue())).txn != txn) {
                    throw new AnalysisException("Non-contiguous changelog transaction " + txn);
                }
            }
            ordered.put(txn, source);
            sampled.put(txn, state);
            previous = first.getKey();
            through.putAll(source.getVersions());
            if (ordered.size() == PAGE_SIZE) {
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
        }
        return new Batch(ordered, new ChangelogSourceWindow(job, through, upper, previous));
    }
}

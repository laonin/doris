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

package org.apache.doris.mtmv.ivm.window;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;

/** Immutable event progress. Apply only complete transactions after validating source generations. */
public record WatermarkState(OptionalLong watermarkMillis, Map<Long, PartitionProgress> partitions) {

    /** Keeps the high water mark even when a newer row is subsequently deleted. */
    public record PartitionProgress(
            long generation,
            OptionalLong maxEventMillis,
            boolean idle,
            long lastActivityCommitMillis) {
        public PartitionProgress {
            if (generation < 0) {
                throw new IllegalArgumentException("generation must be non-negative: " + generation);
            }
            Objects.requireNonNull(maxEventMillis, "maxEventMillis");
            if (lastActivityCommitMillis < 0) {
                throw new IllegalArgumentException(
                        "lastActivityCommitMillis must be non-negative: " + lastActivityCommitMillis);
            }
        }
    }

    public WatermarkState {
        Objects.requireNonNull(watermarkMillis, "watermarkMillis");
        Objects.requireNonNull(partitions, "partitions");
        partitions = Map.copyOf(partitions);
        if (watermarkMillis.isPresent()
                && partitions.values().stream().noneMatch(p -> p.maxEventMillis().isPresent())) {
            throw new IllegalArgumentException("watermarkMillis requires at least one known partition");
        }
    }

    public static WatermarkState empty() {
        return new WatermarkState(OptionalLong.empty(), Map.of());
    }

    public static WatermarkState restore(
            OptionalLong watermarkMillis, Map<Long, PartitionProgress> partitions) {
        return new WatermarkState(watermarkMillis, partitions);
    }

    public WatermarkState registerPartition(long partitionId, long generation, long commitMillis) {
        PartitionProgress initial = new PartitionProgress(generation, OptionalLong.empty(), false, commitMillis);
        PartitionProgress existing = partitions.get(partitionId);
        if (existing != null) {
            if (existing.generation() != generation) {
                throw new IllegalArgumentException("Partition " + partitionId
                        + " generation mismatch: " + existing.generation() + " vs " + generation);
            }
            return this;
        }
        Map<Long, PartitionProgress> next = new HashMap<>(partitions);
        next.put(partitionId, initial);
        return new WatermarkState(watermarkMillis, next);
    }

    /**
     * One entry per touched partition. An empty maximum represents a delete-only transaction.
     * Classify every row against this snapshot before using the returned snapshot.
     */
    public WatermarkState commitTransaction(
            EventTimePolicy policy,
            long persistedCommitMillis,
            Map<Long, OptionalLong> touchedPartitionMaxEvents) {
        return commitTransaction(policy, persistedCommitMillis, touchedPartitionMaxEvents, Set.of());
    }

    /** Only partitions caught up at this recorded source boundary are eligible for idleness. */
    public WatermarkState advanceIdle(
            EventTimePolicy policy, long persistedCommitMillis, Set<Long> caughtUpPartitions) {
        return commitTransaction(policy, persistedCommitMillis, Map.of(), caughtUpPartitions);
    }

    private WatermarkState commitTransaction(
            EventTimePolicy policy,
            long persistedCommitMillis,
            Map<Long, OptionalLong> touchedPartitionMaxEvents,
            Set<Long> caughtUpPartitions) {
        Objects.requireNonNull(policy, "policy");
        Objects.requireNonNull(touchedPartitionMaxEvents, "touchedPartitionMaxEvents");
        Objects.requireNonNull(caughtUpPartitions, "caughtUpPartitions");
        if (persistedCommitMillis < 0) {
            throw new IllegalArgumentException(
                    "persistedCommitMillis must be non-negative: " + persistedCommitMillis);
        }
        for (Map.Entry<Long, OptionalLong> entry : touchedPartitionMaxEvents.entrySet()) {
            Long pid = Objects.requireNonNull(entry.getKey(), "partitionId");
            OptionalLong maxEvent = Objects.requireNonNull(entry.getValue(), "maxEventMillis");
            if (!partitions.containsKey(pid)) {
                throw new IllegalArgumentException("Unregistered partition: " + pid);
            }
            if (maxEvent.isPresent()) {
                policy.validateEvent(maxEvent.getAsLong(), persistedCommitMillis);
            }
        }
        for (Long pid : caughtUpPartitions) {
            Objects.requireNonNull(pid, "caughtUpPartitionId");
            if (!partitions.containsKey(pid)) {
                throw new IllegalArgumentException("Unregistered partition: " + pid);
            }
        }
        Map<Long, PartitionProgress> next = new HashMap<>(partitions);
        for (Map.Entry<Long, OptionalLong> entry : touchedPartitionMaxEvents.entrySet()) {
            long pid = entry.getKey();
            PartitionProgress cur = next.get(pid);
            OptionalLong incoming = entry.getValue();
            OptionalLong nextMax = cur.maxEventMillis();
            if (incoming.isPresent()) {
                long val = incoming.getAsLong();
                nextMax = nextMax.isPresent()
                        ? OptionalLong.of(Math.max(nextMax.getAsLong(), val))
                        : OptionalLong.of(val);
            }
            long nextActivity = Math.max(cur.lastActivityCommitMillis(), persistedCommitMillis);
            next.put(pid, new PartitionProgress(cur.generation(), nextMax, false, nextActivity));
        }
        for (Map.Entry<Long, PartitionProgress> entry : next.entrySet()) {
            long pid = entry.getKey();
            PartitionProgress cur = entry.getValue();
            if (!cur.idle() && !touchedPartitionMaxEvents.containsKey(pid)) {
                long elapsed = persistedCommitMillis - cur.lastActivityCommitMillis();
                if (caughtUpPartitions.contains(pid) && elapsed >= 0 && policy.isIdle(elapsed, true)) {
                    entry.setValue(new PartitionProgress(
                            cur.generation(), cur.maxEventMillis(), true, cur.lastActivityCommitMillis()));
                }
            }
        }
        return new WatermarkState(computeWatermark(policy, watermarkMillis, next), next);
    }

    private static OptionalLong computeWatermark(
            EventTimePolicy policy,
            OptionalLong currentWatermark,
            Map<Long, PartitionProgress> parts) {
        long minCandidate = Long.MAX_VALUE;
        boolean hasActive = false;
        for (PartitionProgress p : parts.values()) {
            if (p.idle()) {
                continue;
            }
            hasActive = true;
            if (p.maxEventMillis().isEmpty()) {
                return currentWatermark;
            }
            minCandidate = Math.min(minCandidate, policy.candidateWatermark(p.maxEventMillis().getAsLong()));
        }
        if (!hasActive) {
            return currentWatermark;
        }
        return currentWatermark.isPresent()
                ? OptionalLong.of(Math.max(currentWatermark.getAsLong(), minCandidate))
                : OptionalLong.of(minCandidate);
    }
}

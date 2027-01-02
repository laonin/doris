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

import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Change;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Delta;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Key;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Row;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;

/**
 * Normalizes a certified sequence of complete DETAIL transactions for a single window view.
 * The reader must supply the visible boundaries and image counts independently of the rows read.
 * Neither a batch's maximum LSN nor the number of returned rows certifies completeness.
 */
public final class WindowTransactionReplay {
    private WindowTransactionReplay() {
    }

    /** The partition identity includes its incarnation. LSNs do not identify a transaction. */
    public record Partition(long id, long generation) {
        public Partition {
            if (id < 0 || generation < 0) {
                throw new IllegalArgumentException("Invalid source partition");
            }
        }
    }

    /** A cut is scoped to one source and one view generation, including for repair publication. */
    public record Cut(long sourceTableId, long viewGeneration, long throughTso) {
        public Cut {
            if (sourceTableId < 0 || viewGeneration < 0 || throughTso < 0 || throughTso == Long.MAX_VALUE) {
                throw new IllegalArgumentException("Invalid window source cut");
            }
        }
    }

    /** A reader translates the native operation into one of these four images. */
    public enum Operation {
        INSERT, DELETE, UPDATE_BEFORE, UPDATE_AFTER
    }

    /** A single row image in a specific transaction. A pair shares an LSN within its partition. */
    public record Image<K>(Partition partition, long lsn, Operation operation, Row<K> row) {
        public Image {
            Objects.requireNonNull(partition);
            Objects.requireNonNull(operation);
            Objects.requireNonNull(row);
            if (lsn < 0) {
                throw new IllegalArgumentException("Invalid source LSN");
            }
        }
    }

    /** The previous cut comes from the reader, never from subtracting one from a TSO. */
    public record Transaction<K>(Cut previous, Cut next, long referenceMillis,
            Map<Partition, Integer> expectedImages, List<Image<K>> images) {
        public Transaction {
            if (previous.sourceTableId() != next.sourceTableId()
                    || previous.viewGeneration() != next.viewGeneration()
                    || previous.throughTso() >= next.throughTso() || referenceMillis < 0) {
                throw new IllegalArgumentException("Invalid transaction identity or time reference");
            }
            expectedImages = Map.copyOf(expectedImages);
            images = List.copyOf(images);
            Map<Partition, Integer> counts = new HashMap<>();
            for (Image<K> image : images) {
                counts.merge(image.partition(), 1, Math::addExact);
            }
            if (!expectedImages.equals(counts)) {
                throw new IllegalArgumentException("Incomplete or unexpected partition images");
            }
        }
    }

    /** Classify all affected keys against the same pre-transaction watermark. */
    public record Step<K>(Cut cut, OptionalLong priorWatermark, WatermarkState progress, Map<Key<K>, Delta> deltas) {
        public Step {
            deltas = Map.copyOf(deltas);
        }
    }

    private record ImageId(Partition partition, long lsn) {
    }

    /** Produce immutable candidate steps without publishing or mutating the caller's checkpoint. */
    public static <K> List<Step<K>> prepare(Cut start, WatermarkState progress, EventTimePolicy policy,
            WindowSpec spec, List<Transaction<K>> transactions) {
        List<Step<K>> result = new ArrayList<>();
        Cut cursor = start;
        for (Transaction<K> transaction : transactions) {
            if (!cursor.equals(transaction.previous())) {
                throw new IllegalArgumentException("Source boundary mismatch, expected " + cursor);
            }
            Step<K> step = prepareOne(transaction, progress, policy, spec);
            result.add(step);
            progress = step.progress();
            cursor = step.cut();
        }
        return List.copyOf(result);
    }

    private static <K> Step<K> prepareOne(Transaction<K> transaction, WatermarkState progress,
            EventTimePolicy policy, WindowSpec spec) {
        Map<Long, OptionalLong> maxima = new HashMap<>();
        for (Image<K> image : transaction.images()) {
            Partition partition = image.partition();
            WatermarkState.PartitionProgress current = progress.partitions().get(partition.id());
            if (current == null || current.generation() != partition.generation()) {
                throw new IllegalArgumentException("Unrecognized source partition " + partition);
            }
            maxima.putIfAbsent(partition.id(), OptionalLong.empty());
            if (image.operation() == Operation.INSERT || image.operation() == Operation.UPDATE_AFTER) {
                long event = image.row().eventMillis();
                maxima.compute(partition.id(), (id, old) -> OptionalLong.of(Math.max(event, old.orElse(event))));
            }
        }
        List<Change<K>> changes = decodeImages(transaction);
        WatermarkState next = progress.commitTransaction(policy, transaction.referenceMillis(), maxima);
        return new Step<>(transaction.next(), progress.watermarkMillis(), next,
                WindowAggregateDelta.compute(spec, changes));
    }

    static <K> void validateImages(Transaction<K> transaction) {
        decodeImages(transaction);
    }

    private static <K> List<Change<K>> decodeImages(Transaction<K> transaction) {
        Map<ImageId, List<Image<K>>> groups = new HashMap<>();
        for (Image<K> image : transaction.images()) {
            groups.computeIfAbsent(new ImageId(image.partition(), image.lsn()), ignored -> new ArrayList<>())
                    .add(image);
        }
        return groups.values().stream().map(WindowTransactionReplay::decode).toList();
    }

    private static <K> Change<K> decode(List<Image<K>> images) {
        Image<K> first = images.get(0);
        if (images.size() == 1) {
            if (first.operation() == Operation.INSERT) {
                return Change.insert(first.row());
            }
            if (first.operation() == Operation.DELETE) {
                return Change.delete(first.row());
            }
        } else if (images.size() == 2) {
            Image<K> second = images.get(1);
            if (first.operation() == Operation.UPDATE_BEFORE && second.operation() == Operation.UPDATE_AFTER) {
                return Change.update(first.row(), second.row());
            }
            if (first.operation() == Operation.UPDATE_AFTER && second.operation() == Operation.UPDATE_BEFORE) {
                return Change.update(second.row(), first.row());
            }
        }
        throw new IllegalArgumentException("Inconsistent images for partition " + first.partition()
                + " at LSN " + first.lsn());
    }
}

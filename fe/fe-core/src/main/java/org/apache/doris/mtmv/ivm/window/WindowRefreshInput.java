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

import org.apache.doris.catalog.Database;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Definition;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Output;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.OutputKind;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Delta;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Key;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Row;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.State;
import org.apache.doris.mtmv.ivm.window.WindowRefreshBatch.Candidate;
import org.apache.doris.mtmv.ivm.window.WindowRefreshBatch.Queued;
import org.apache.doris.mtmv.ivm.window.WindowRefreshBatch.Replacement;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Topology;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Cut;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Transaction;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.tso.TSOTimestamp;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.ResolverStyle;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

/** Reads exactly the columns bound by CREATE and stages changes against a visible result snapshot. */
public final class WindowRefreshInput {
    private static final DateTimeFormatter UTC_MILLIS = new DateTimeFormatterBuilder()
            .appendPattern("uuuu-MM-dd HH:mm:ss")
            .appendFraction(ChronoField.NANO_OF_SECOND, 0, 3, true)
            .toFormatter(Locale.ROOT).withResolverStyle(ResolverStyle.STRICT);

    private WindowRefreshInput() {
    }

    /** The owner obtains the topology at snapshot creation and retains the verified result version. */
    public record Snapshot(Topology topology, WindowCommit checkpoint, Map<Key<String>, State> groups) {
        public Snapshot {
            groups = Map.copyOf(groups);
            WindowProgress progress = checkpoint.next();
            if (topology.tableId() != progress.cut().sourceTableId()
                    || !topology.partitions().keySet().equals(progress.state().partitions().keySet())
                    || progress.state().partitions().entrySet().stream()
                            .anyMatch(e -> e.getKey() != e.getValue().generation())) {
                throw new IllegalArgumentException("Window snapshot has a different source or partition layout");
            }
        }

        /** Apply only the rows that were acknowledged by this exact visible publication. */
        public Snapshot advance(Candidate<String> batch, WindowCommit visible) {
            visible.checkPredecessor(checkpoint);
            return install(topology, checkpoint.next(), groups, batch, visible);
        }

        public static Snapshot first(Topology topology, Candidate<String> batch, WindowCommit visible) {
            visible.checkPredecessor(null);
            long through = batch.next().cut().throughTso();
            boolean invalidStart = topology.hasBaseSnapshot()
                    ? through != topology.bootstrapTso() || batch.consumed() != 0
                    : through <= topology.emptyStartTso() || batch.consumed() <= 0;
            if (invalidStart || batch.next().cut().viewGeneration() != visible.viewId()) {
                throw new IllegalStateException("Window bootstrap does not match the first visible publication");
            }
            return install(topology, emptyProgress(topology, visible.viewId(), 0), Map.of(), batch, visible);
        }

        private static Snapshot install(Topology topology, WindowProgress previous, Map<Key<String>, State> groups,
                Candidate<String> batch, WindowCommit visible) {
            if (!previous.equals(batch.expected()) || !visible.next().equals(batch.next())
                    || !visible.repairs().components().equals(batch.repairs().components())
                    || visible.repairs().generation() != batch.repairs().generation()
                    || visible.repairs().classifiedThroughTso() != batch.repairs().classifiedThroughTso()) {
                throw new IllegalStateException("Window publication differs from the staged batch");
            }
            Map<Key<String>, State> next = new HashMap<>(groups);
            batch.replacements().forEach((key, value) -> {
                if (!value.before().equals(Optional.ofNullable(groups.get(key)))) {
                    throw new IllegalStateException("Result changed since reading the window snapshot");
                }
                value.after().ifPresentOrElse(state -> next.put(key, state), () -> next.remove(key));
            });
            return new Snapshot(topology, visible, next);
        }
    }

    private record Cursor(Topology topology, WindowProgress progress, WindowRepairState<String> repairs,
            Map<Key<String>, State> groups) {
        Cursor(Snapshot snapshot) {
            this(snapshot.topology(), snapshot.checkpoint().next(), snapshot.checkpoint().repairs(), snapshot.groups());
        }
    }

    private static WindowProgress emptyProgress(Topology topology, long generation, long through) {
        Map<Long, WatermarkState.PartitionProgress> parts = new HashMap<>();
        long registered = TSOTimestamp.extractPhysicalTime(
                topology.hasBaseSnapshot() ? topology.bootstrapTso() : topology.emptyStartTso());
        for (long id : topology.partitions().keySet()) {
            parts.put(id, new WatermarkState.PartitionProgress(id, OptionalLong.empty(), false, registered));
        }
        return new WindowProgress(new Cut(topology.tableId(), generation, through),
                new WatermarkState(OptionalLong.empty(), parts));
    }

    /** Read at the pinned origin even if writes have advanced the source since registration. */
    public static Candidate<String> readBase(ConnectContext owner, Database db, Definition definition,
            Topology topology, long generation, long throughTso) throws Exception {
        if (!topology.hasBaseSnapshot() || throughTso < topology.bootstrapTso()) {
            throw new IllegalStateException("No eligible window base cut");
        }
        var pins = WindowSourceFence.verifyBaseStart(db, definition.source(), topology);
        WindowBaseReader.Read rows = WindowBaseReader.read(owner, definition, pins);
        WindowSourceFence.verifyBaseStart(db, definition.source(), topology);
        var sum = definition.outputs().stream().filter(o -> o.kind() == OutputKind.SUM).findFirst();
        var decimal = sum.map(Output::type).filter(DecimalV3Type.class::isInstance).map(DecimalV3Type.class::cast);
        return stageBase(topology, generation, definition.policy(), rows.groupsByPartition(),
                rows.maxEventMillisByPartition(), decimal.map(DecimalV3Type::getPrecision).orElse(39),
                decimal.map(DecimalV3Type::getScale).orElse(0));
    }

    /** A snapshot consumes no DETAIL transactions. Its first successor starts strictly after the certified cut. */
    static Candidate<String> stageBase(Topology topology, long generation, ContinuousWindowPolicy policy,
            Map<Long, Map<Key<String>, State>> partitions, Map<Long, OptionalLong> maxima, int precision, int scale) {
        if (!topology.hasBaseSnapshot() || !topology.partitions().keySet().equals(partitions.keySet())
                || !partitions.keySet().equals(maxima.keySet())) {
            throw new IllegalStateException("Incomplete window base partition coverage");
        }
        long through = topology.bootstrapTso();
        WindowProgress start = emptyProgress(topology, generation, 0);
        WatermarkState progress = start.state().commitTransaction(policy.eventTime(),
                TSOTimestamp.extractPhysicalTime(through), maxima);
        Map<Key<String>, Delta> totals = new HashMap<>();
        for (var partition : partitions.entrySet()) {
            if (partition.getValue().isEmpty() != maxima.get(partition.getKey()).isEmpty()) {
                throw new IllegalStateException("Window partition progress disagrees with its baseline");
            }
            for (var row : partition.getValue().entrySet()) {
                State state = row.getValue();
                BigDecimal sum = state.sum() == null ? BigDecimal.ZERO : state.sum();
                totals.merge(row.getKey(), new Delta(state.count(), state.nonNullCount(), sum), Delta::plus);
                if (totals.size() > policy.maxStateKeys()) {
                    throw new IllegalStateException("Window base exceeds max_state_keys");
                }
            }
        }
        Map<Key<String>, Replacement> rows = new HashMap<>();
        totals.forEach((key, delta) -> rows.put(key, new Replacement(Optional.empty(),
                delta.applyTo(null, precision, scale))));
        WindowProgress next = new WindowProgress(new Cut(topology.tableId(), generation, through), progress);
        return new Candidate<>(start, next, WindowRepairState.restore(generation, through, Set.of()), rows, 0);
    }

    /** Read from the witnessed cut. The first journal entry has no predecessor transaction. */
    public static Optional<Candidate<String>> readFirst(ConnectContext owner, Database db, Definition definition,
            Topology topology, long generation, long throughTso, long timeoutMs, long readyAtMillis, long nowMillis)
            throws Exception {
        long start = topology.emptyStartTso();
        Cursor initial = new Cursor(topology, emptyProgress(topology, generation, start),
                WindowRepairState.restore(generation, start, Set.of()), Map.of());
        return read(owner, db, definition, initial, throughTso, timeoutMs, readyAtMillis, nowMillis)
                .map(batch -> new Candidate<>(emptyProgress(topology, generation, 0), batch.next(), batch.repairs(),
                        batch.replacements(), batch.consumed()));
    }

    public static Optional<Candidate<String>> read(ConnectContext owner, Database db, Definition definition,
            Snapshot snapshot, long throughTso, long timeoutMs, long readyAtMillis, long nowMillis) throws Exception {
        return read(owner, db, definition, new Cursor(snapshot), throughTso, timeoutMs, readyAtMillis, nowMillis);
    }

    private static Optional<Candidate<String>> read(ConnectContext owner, Database db, Definition definition,
            Cursor snapshot, long throughTso, long timeoutMs, long readyAtMillis, long nowMillis) throws Exception {
        ContinuousWindowPolicy policy = definition.policy();
        Output group = definition.runtimeGroup();
        List<String> columns = new ArrayList<>();
        columns.add(definition.eventTime().getOriginalColumn().orElseThrow().getName());
        columns.add(inputName(group));
        Optional<Output> sum = definition.outputs().stream().filter(o -> o.kind() == OutputKind.SUM).findFirst();
        sum.ifPresent(o -> columns.add(inputName(o)));
        int precision = 39;
        int scale = 0;
        if (sum.isPresent() && sum.get().type() instanceof DecimalV3Type decimal) {
            precision = decimal.getPrecision();
            scale = decimal.getScale();
        }
        int cap = Math.toIntExact(Math.min(Integer.MAX_VALUE, policy.maxBatchImages()));
        WindowSourceReader.Read<String> input = WindowSourceReader.read(owner, db, definition.source(),
                snapshot.topology(), snapshot.progress().cut(), throughTso, timeoutMs, cap, columns,
                values -> decode(values, sum.isPresent()));
        return stage(input.transactions(), policy, snapshot, precision, scale, readyAtMillis, nowMillis);
    }

    private static String inputName(Output output) {
        return output.input().orElseThrow().getOriginalColumn().orElseThrow().getName();
    }

    static Row<String> decode(List<String> values, boolean sum) {
        if (values.size() != (sum ? 3 : 2) || values.get(0) == null) {
            throw new IllegalArgumentException("Missing window source image");
        }
        long event = LocalDateTime.parse(values.get(0), UTC_MILLIS).toInstant(ZoneOffset.UTC).toEpochMilli();
        BigDecimal amount = sum && values.get(2) != null ? new BigDecimal(values.get(2)) : null;
        return new Row<>(values.get(1), event, amount);
    }

    static Optional<Candidate<String>> stage(List<Transaction<String>> transactions, ContinuousWindowPolicy policy,
            Snapshot snapshot, int precision, int scale, long readyAtMillis, long nowMillis) {
        return stage(transactions, policy, new Cursor(snapshot), precision, scale, readyAtMillis, nowMillis);
    }

    private static Optional<Candidate<String>> stage(List<Transaction<String>> transactions,
            ContinuousWindowPolicy policy, Cursor snapshot, int precision, int scale, long readyAtMillis,
            long nowMillis) {
        long overlap = policy.window().widthMillis() / policy.window().slideMillis();
        List<Queued<String>> queue = new ArrayList<>();
        long images = 0;
        for (Transaction<String> txn : transactions) {
            long bytes = 0;
            for (var image : txn.images()) {
                Row<String> row = image.row();
                // Conservative queue accounting includes metadata and the projected UTF-8 payload.
                bytes = Math.addExact(bytes, 64L + (row.group() == null ? 0
                        : row.group().getBytes(StandardCharsets.UTF_8).length)
                        + (row.amount() == null ? 0 : row.amount().toPlainString().length()));
            }
            images = Math.addExact(images, txn.images().size());
            if (images > policy.maxStateKeys() / overlap) {
                throw new IllegalStateException("Window expansion exceeds the staging budget");
            }
            queue.add(new Queued<>(txn, bytes, readyAtMillis));
        }
        TransactionBatchLimit limit = new TransactionBatchLimit(policy.maxBatchWaitMillis(),
                policy.maxBatchImages(), policy.maxBatchBytes());
        Optional<Candidate<String>> staged = WindowRefreshBatch.poll(queue, nowMillis, limit, snapshot.progress(),
                snapshot.repairs(), policy.eventTime(), policy.window(), precision, scale,
                key -> Optional.ofNullable(snapshot.groups().get(key)));
        if (staged.isPresent()) {
            long keys = snapshot.groups().size();
            for (var replacement : staged.get().replacements().values()) {
                keys += replacement.before().isEmpty() ? 1 : 0;
                keys -= replacement.after().isEmpty() ? 1 : 0;
            }
            for (var component : staged.get().repairs().components()) {
                keys = Math.addExact(keys, component.keys().size());
            }
            if (keys > policy.maxStateKeys()) {
                throw new IllegalStateException("Pending repairs and window results exceed max_state_keys");
            }
        }
        return staged;
    }
}

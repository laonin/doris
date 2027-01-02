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

import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Definition;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.OutputKind;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Key;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.State;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Snapshot;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Version;
import org.apache.doris.mysql.FieldInfo;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.util.Utils;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.planner.ScanNode;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.ResultSet;
import org.apache.doris.qe.protocol.ResultSender;
import org.apache.doris.statistics.util.InternalQueryBuffer;
import org.apache.doris.thrift.TPaloScanRange;
import org.apache.doris.thrift.TPushAggOp;
import org.apache.doris.thrift.TScanRangeLocations;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.TreeMap;
import java.util.stream.Collectors;

/** Native partition-level aggregates at a certified classic MoW version vector. */
public final class WindowBaseReader {
    private static final String EPOCH = "CAST('1970-01-01 00:00:00.000' AS DATETIMEV2(3))";
    private static final int RESULT_COLUMNS = 7;

    private WindowBaseReader() {
    }

    record Read(Map<Long, Map<Key<String>, State>> groupsByPartition,
            Map<Long, OptionalLong> maxEventMillisByPartition) {
    }

    private static final class BaseContext extends StatementContext {
        final OlapTable source;
        final Snapshot snapshot;

        BaseContext(ConnectContext context, OriginStatement origin, OlapTable source, Snapshot snapshot) {
            super(context, origin);
            this.source = source;
            this.snapshot = snapshot;
        }
    }

    /** Planner hook for the private statement. The ordinary SQL path has no way to supply a pin. */
    public static OptionalLong pinnedVersion(StatementContext context, OlapTable table, long indexId,
            long partitionId) throws UserException {
        if (!(context instanceof BaseContext base)) {
            return OptionalLong.empty();
        }
        Version version = base.snapshot.versions().get(partitionId);
        if (table != base.source || indexId != base.snapshot.topology().baseIndexId()
                || version == null || version.number() <= Partition.PARTITION_INIT_VERSION) {
            throw new UserException("Window base scan is outside its certified populated partitions");
        }
        return OptionalLong.of(version.number());
    }

    /**
     * Read partition-local state. Version-one partitions are certified empty by the caller's snapshot
     * and represented by empty groups and absent maxima. The result budget applies before merging
     * equal keys from different source partitions.
     */
    static Read read(ConnectContext owner, Definition definition, Snapshot snapshot) throws Exception {
        OlapTable source = definition.source();
        if (Config.isCloudMode() || !source.isUniqKeyMergeOnWrite() || source.getId() != snapshot.topology().tableId()
                || !snapshot.versions().keySet().equals(snapshot.topology().partitions().keySet())) {
            throw new UserException("Window base read requires a classic MoW source and its complete version vector");
        }
        Map<Long, Route> expected = expectedRoutes(snapshot);
        Rows rows = new Rows(snapshot, definition.policy().window().widthMillis(),
                definition.policy().maxStateKeys());
        if (!expected.isEmpty()) {
            List<ScanNode> scans = WindowSourceReader.execute(owner, sql(definition, snapshot), rows,
                    (context, origin) -> new BaseContext(context, origin, source, snapshot),
                    session -> session.enableDecimal256 = true);
            validateScans(source, snapshot, scans, expected);
        }
        return rows.result();
    }

    static String sql(Definition definition, Snapshot snapshot) {
        WindowSpec window = definition.policy().window();
        String slide = Long.toString(window.slideMillis());
        long overlap = window.widthMillis() / window.slideMillis();
        String event = "CAST(milliseconds_diff(" + column(definition.eventTime()) + ", " + EPOCH + ") AS LARGEINT)";
        String start = event + " - ((" + event + " % " + slide + " + " + slide + ") % " + slide + ")";
        String lateral = "";
        if (overlap > 1) {
            start += " - CAST(hop.i AS LARGEINT) * " + slide;
            lateral = " LATERAL VIEW explode_numbers(" + overlap + ") hop AS i";
        }
        String group = column(definition.runtimeGroup().input().orElseThrow());
        var amount = definition.outputs().stream().filter(o -> o.kind() == OutputKind.SUM).findFirst();
        String amountColumn = amount.map(output -> column(output.input().orElseThrow())).orElse("NULL");
        int scale = amount.map(output -> output.input().orElseThrow().getDataType())
                .filter(DecimalV3Type.class::isInstance).map(DecimalV3Type.class::cast)
                .map(DecimalV3Type::getScale).orElse(0);
        String source = Utils.qualifiedNameWithBackquote(definition.source().getFullQualifiers());
        String projection = ", w.group_key, w.start_ms, COUNT(*), COUNT(w.amount), "
                + "SUM(CAST(w.amount AS DECIMAL(76, " + scale + "))), MAX(w.event_ms)";
        String input = "(SELECT " + group + " AS group_key, " + start + " AS start_ms, "
                + amountColumn + " AS amount, " + event + " AS event_ms FROM " + source;
        String fromTail = " AS src" + lateral + ") w GROUP BY w.group_key, w.start_ms";
        return new TreeMap<>(snapshot.topology().partitions()).entrySet().stream()
                .filter(entry -> snapshot.versions().get(entry.getKey()).number() > Partition.PARTITION_INIT_VERSION)
                .map(entry -> "SELECT " + entry.getKey() + projection + " FROM " + input + " PARTITION ("
                        + Utils.qualifiedNameWithBackquote(List.of(entry.getValue().name())) + ")" + fromTail)
                .collect(Collectors.joining(" UNION ALL "))
                + " LIMIT " + (Math.min(Integer.MAX_VALUE, definition.policy().maxStateKeys()) + 1);
    }

    private static String column(SlotReference slot) {
        return Utils.qualifiedNameWithBackquote(List.of("src", slot.getOriginalColumn().orElseThrow().getName()));
    }

    private record Route(long partition, String version) {
    }

    private static Map<Long, Route> expectedRoutes(Snapshot snapshot) throws UserException {
        Map<Long, Route> routes = new HashMap<>();
        for (var entry : snapshot.topology().partitions().entrySet()) {
            long version = snapshot.versions().get(entry.getKey()).number();
            if (version < Partition.PARTITION_INIT_VERSION || entry.getValue().baseToChangelogTablet().isEmpty()) {
                throw new UserException("Window base read has an invalid partition version or tablet layout");
            }
            if (version > Partition.PARTITION_INIT_VERSION) {
                for (long tablet : entry.getValue().baseToChangelogTablet().keySet()) {
                    if (routes.put(tablet, new Route(entry.getKey(), Long.toString(version))) != null) {
                        throw new UserException("Window base read has a duplicate source tablet");
                    }
                }
            }
        }
        return routes;
    }

    static void validateScans(OlapTable source, Snapshot snapshot, List<ScanNode> scans) throws UserException {
        validateScans(source, snapshot, scans, expectedRoutes(snapshot));
    }

    private static void validateScans(OlapTable source, Snapshot snapshot, List<ScanNode> scans,
            Map<Long, Route> expected) throws UserException {
        for (ScanNode node : scans) {
            if (!(node instanceof OlapScanNode scan) || scan.getOlapTable() != source
                    || scan.getSelectedIndexId() != snapshot.topology().baseIndexId()
                    || scan.getSelectedPartitionIds().size() != 1 || scan.isReadChangelog()
                    || scan.isPreAggregation() || scan.getPushDownAggNoGroupingOp() != TPushAggOp.NONE) {
                throw new UserException("Window base read planned a scan outside its certified base partitions");
            }
            long partition = scan.getSelectedPartitionIds().iterator().next();
            for (TScanRangeLocations range : scan.getScanRangeLocations(0)) {
                TPaloScanRange palo = range.getScanRange().getPaloScanRange();
                Route route = palo == null ? null : expected.remove(palo.getTabletId());
                if (route == null || route.partition() != partition || !route.version().equals(palo.getVersion())
                        || palo.isSetStartTso() || palo.isSetEndTso() || palo.isSetRecordingSnapshot()
                        || range.getLocations().isEmpty()) {
                    throw new UserException("Window base read planned an unexpected tablet or version");
                }
            }
        }
        if (!expected.isEmpty()) {
            throw new UserException("Window base read omitted certified tablets " + expected.keySet());
        }
    }

    static final class Rows implements ResultSender {
        private final Snapshot snapshot;
        private final long width;
        private final long cap;
        private final Map<Long, Map<Key<String>, State>> groups = new HashMap<>();
        private final Map<Long, OptionalLong> maxEventMillis = new HashMap<>();
        private long received;

        Rows(Snapshot snapshot, long width, long cap) {
            this.snapshot = snapshot;
            this.width = width;
            this.cap = Math.min(Integer.MAX_VALUE, cap);
            reset();
        }

        @Override
        public void sendResultSet(ResultSet resultSet, List<FieldInfo> fields, boolean binaryRows) throws IOException {
            throw new IOException("Window base read expected native aggregate results");
        }

        @Override
        public void sendFields(List<String> names, List<FieldInfo> fields, List<Type> types) throws IOException {
            if (names.size() != RESULT_COLUMNS) {
                throw new IOException("Window base aggregate projection does not match");
            }
        }

        @Override
        public void sendRow(ByteBuffer row) throws IOException {
            ByteBuffer bytes = row.slice();
            InternalQueryBuffer input = new InternalQueryBuffer(bytes);
            long partition = Long.parseLong(input.readStringWithLength());
            String group = input.readStringWithLength();
            long start = Long.parseLong(input.readStringWithLength());
            long count = Long.parseLong(input.readStringWithLength());
            long countAmount = Long.parseLong(input.readStringWithLength());
            String total = input.readStringWithLength();
            long maxEvent = Long.parseLong(input.readStringWithLength());
            if (bytes.hasRemaining()) {
                throw new IOException("Window base aggregate has trailing data");
            }
            accept(partition, group, start, new State(count, countAmount, total == null ? null : new BigDecimal(total)),
                    maxEvent);
        }

        void accept(long partition, String group, long start, State state, long maxEvent) throws IOException {
            if (received >= cap) {
                throw new IOException("Window base aggregate exceeded max_state_keys");
            }
            Version version = snapshot.versions().get(partition);
            long end = Math.addExact(start, width);
            if (version == null || version.number() <= Partition.PARTITION_INIT_VERSION
                    || maxEvent < start || maxEvent >= end) {
                throw new IOException("Window base aggregate outside its certified partition or window");
            }
            if (groups.get(partition).putIfAbsent(new Key<>(group, start, end), state) != null) {
                throw new IOException("Duplicate window base aggregate group");
            }
            maxEventMillis.compute(partition, (id, old) -> OptionalLong.of(Math.max(old.orElse(Long.MIN_VALUE),
                    maxEvent)));
            received++;
        }

        @Override
        public void reset() {
            received = 0;
            groups.clear();
            maxEventMillis.clear();
            snapshot.topology().partitions().keySet().forEach(id -> {
                groups.put(id, new HashMap<>());
                maxEventMillis.put(id, OptionalLong.empty());
            });
        }

        Read result() {
            return new Read(groups.entrySet().stream().collect(Collectors.toUnmodifiableMap(Map.Entry::getKey,
                    entry -> Map.copyOf(entry.getValue()))), Map.copyOf(maxEventMillis));
        }
    }
}

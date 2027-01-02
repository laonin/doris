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

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.NameSpaceContext;
import org.apache.doris.catalog.OlapChangelogTableWrapper;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.UserException;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Row;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Snapshot;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Topology;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Cut;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Image;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Operation;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Transaction;
import org.apache.doris.mysql.FieldInfo;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.util.Utils;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.planner.ScanNode;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.QueryState.MysqlStateType;
import org.apache.doris.qe.ResultSet;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.qe.protocol.ResultSender;
import org.apache.doris.statistics.util.InternalQueryBuffer;
import org.apache.doris.thrift.TChangelogScanType;
import org.apache.doris.thrift.TPaloScanRange;
import org.apache.doris.thrift.TScanRangeLocations;
import org.apache.doris.tso.TSOTimestamp;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Read-only native DETAIL input for window replay. DDL and publication own the checkpoint lifecycle. */
public final class WindowSourceReader {
    private static final int METADATA_COLUMNS = 5;

    private WindowSourceReader() {
    }

    /**
     * One certified read. The scan may end after the final transaction or contain no changes.
     * scannedThroughTso proves coverage of that suffix without manufacturing a replay transaction.
     */
    public static final class Read<K> {
        private final long scannedThroughTso;
        private final List<Transaction<K>> transactions;

        private Read(long scannedThroughTso, List<Transaction<K>> transactions) {
            this.scannedThroughTso = scannedThroughTso;
            this.transactions = List.copyOf(transactions);
        }

        public long scannedThroughTso() {
            return scannedThroughTso;
        }

        public List<Transaction<K>> transactions() {
            return transactions;
        }
    }

    /**
     * Scan all permanent source partitions in one exact INCR statement. Each UNION branch labels
     * its partition and computes image counts from the same native DETAIL scan before transport.
     * The decoder receives projected visible columns in order, including nulls, in MySQL text format
     * with UTC timestamp formatting. It must be side-effect free and supplies business values only.
     *
     * <p>The supplied topology must come from the initial source snapshot. A cap hit, failed
     * query or unstable fence discards the entire candidate. The caller can retry a shorter TSO
     * interval. A single transaction larger than the cap requires a higher cap.
     */
    public static <K> Read<K> read(ConnectContext owner, Database db, OlapTable table, Topology topology, Cut previous,
            long throughTso, long visibilityTimeoutMs, int maxImages, List<String> columns,
            Function<List<String>, Row<K>> decoder) throws Exception {
        if (maxImages <= 0 || columns.isEmpty()) {
            throw new IllegalArgumentException("Window source requires a positive image cap and a projection");
        }
        columns = List.copyOf(columns);
        WindowSourceFence fence = WindowSourceFence.open(
                db, table, topology, previous, throughTso, visibilityTimeoutMs);
        validateProjection(table, columns);
        if (fence.snapshot().versions().values().stream()
                .allMatch(version -> version.number() == Partition.PARTITION_INIT_VERSION)) {
            // Capture required native empty-companion evidence for each partition.
            fence.validateAfterRead();
            return new Read<>(throughTso, List.of());
        }
        String sql = detailSql(db.getFullName(), table.getName(), fence.snapshot(), fence.startTso(),
                fence.endTso(), maxImages, columns);
        DetailRows<K> rows = new DetailRows<>(topology, fence.startTso(), fence.endTso(), columns.size(), maxImages,
                decoder);
        List<ScanNode> scans = execute(owner, sql, rows, fence);
        Map<Long, List<TScanRangeLocations>> ranges = scanRanges(table, scans);
        Snapshot after = fence.validateAfterRead();
        validateRanges(fence.snapshot(), after, fence.startTso(), fence.endTso(), fence.backendIds(), ranges);
        return rows.complete(previous, throughTso);
    }

    private static void validateProjection(OlapTable table, List<String> columns) throws UserException {
        // Schema identity is tied to the same source fence and checked again after the scan.
        if (!table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
            throw new UserException("Window source schema is busy");
        }
        try {
            for (String name : columns) {
                Column column = table.getColumn(name);
                if (column == null || !column.isVisible() || !isTextScalar(column.getType())) {
                    throw new UserException("Window source projection requires visible scalar columns: " + name);
                }
            }
        } finally {
            table.readUnlock();
        }
    }

    private static boolean isTextScalar(Type type) {
        return type.isStringType() || type.isNumericType() || type.isBoolean() || type.isDateType();
    }

    static String detailSql(String db, String table, Snapshot opening, long start, long end, int maxImages,
            List<String> columns) {
        Topology topology = opening.topology();
        String source = Utils.qualifiedNameWithBackquote(List.of(NameSpaceContext.INTERNAL_CATALOG_NAME, db, table))
                + "@incr('incrementType'='DETAIL','periodId'='" + topology.periodId()
                + "','startTso'='" + start + "','endTso'='" + end + "')";
        String payload = columns.stream().map(name -> Utils.qualifiedNameWithBackquote(List.of(name)))
                .collect(Collectors.joining(", "));
        return new TreeMap<>(topology.partitions()).entrySet().stream()
                .filter(partition -> opening.versions().get(partition.getKey()).number()
                        > Partition.PARTITION_INIT_VERSION)
                .map(partition -> "SELECT " + partition.getKey()
                        + ", " + Column.CHANGELOG_TSO_COL + ", " + Column.CHANGELOG_LSN_COL
                        + ", " + Column.CHANGELOG_OP_COL
                        + ", COUNT(*) OVER (PARTITION BY " + Column.CHANGELOG_TSO_COL + "), " + payload
                        + " FROM " + source + " PARTITION ("
                        + Utils.qualifiedNameWithBackquote(List.of(partition.getValue().name())) + ")")
                .collect(Collectors.joining(" UNION ALL ")) + " LIMIT " + ((long) maxImages + 1);
    }

    /** Exact period-zero positions are valid only within this reader's witnessed, bounded query. */
    private static final class DetailContext extends StatementContext {
        private final WindowSourceFence fence;

        private DetailContext(ConnectContext context, OriginStatement origin, WindowSourceFence fence) {
            super(context, origin);
            this.fence = fence;
        }
    }

    public static boolean matchesEmptyRead(StatementContext context, OlapTable source, long start, Long end) {
        return context instanceof DetailContext detail && detail.fence.matchesEmptyRead(source, start, end);
    }

    private static List<ScanNode> execute(ConnectContext owner, String sql, ResultSender output,
            WindowSourceFence fence) throws Exception {
        // The native waiter already closed the exact upper TSO.
        return execute(owner, sql, output, (context, origin) -> new DetailContext(context, origin, fence),
                session -> session.setEnableEventualConsistentChange(true));
    }

    static List<ScanNode> execute(ConnectContext owner, String sql, ResultSender output,
            BiFunction<ConnectContext, OriginStatement, StatementContext> statementFactory,
            Consumer<SessionVariable> configureSession) throws Exception {
        ConnectContext context = owner.createInternalQueryContext();
        SessionVariable session = new SessionVariable();
        session.setQueryTimeoutS(owner.getExecTimeoutS());
        session.setTimeZone("UTC");
        session.setEnableMaterializedViewRewrite(false);
        session.setEnableQueryCache(false);
        session.setEnableSqlCache(false);
        configureSession.accept(session);
        context.setSessionVariable(session);
        ConnectContext prior = ConnectContext.get();
        context.setThreadLocalInfo();
        OriginStatement origin = new OriginStatement(sql, 0);
        try (StatementContext statement = statementFactory.apply(context, origin)) {
            LogicalPlanAdapter plan = new LogicalPlanAdapter(new NereidsParser().parseSingle(sql), statement);
            plan.setOrigStmt(origin);
            StmtExecutor executor = new StmtExecutor(context, plan);
            executor.executeInternalQueryAndSend(plan, output);
            if (context.getState().getStateType() != MysqlStateType.EOF
                    || executor.getCoord() == null || !executor.getCoord().getExecStatus().ok()) {
                throw new UserException("Window source query did not finish successfully");
            }
            return executor.planner().getScanNodes();
        } finally {
            if (prior == null) {
                ConnectContext.remove();
            } else {
                prior.setThreadLocalInfo();
            }
        }
    }

    private static Map<Long, List<TScanRangeLocations>> scanRanges(OlapTable table, List<ScanNode> scans)
            throws UserException {
        Map<Long, List<TScanRangeLocations>> ranges = new HashMap<>();
        for (ScanNode scan : scans) {
            if (!(scan instanceof OlapScanNode olap)
                    || !(olap.getOlapTable() instanceof OlapChangelogTableWrapper changelog)
                    || changelog.getOriginTable() != table || olap.getSelectedPartitionIds().size() != 1) {
                throw new UserException("Window source query planned a scan outside the recorded partition");
            }
            long partition = olap.getSelectedPartitionIds().iterator().next();
            if (ranges.putIfAbsent(partition, olap.getScanRangeLocations(0)) != null) {
                throw new UserException("Window source query planned duplicate scans for partition " + partition);
            }
        }
        return ranges;
    }

    static void validateRanges(Snapshot opening, Snapshot closing, long start, long end, Set<Long> backends,
            Map<Long, List<TScanRangeLocations>> byPartition) throws UserException {
        Map<Long, List<TScanRangeLocations>> remaining = new HashMap<>(byPartition);
        for (var entry : opening.topology().partitions().entrySet()) {
            long partition = entry.getKey();
            long lower = opening.versions().get(partition).number();
            if (lower == Partition.PARTITION_INIT_VERSION) {
                // The empty proof was taken after closing the interval, before SQL planning.
                continue;
            }
            List<TScanRangeLocations> ranges = remaining.remove(partition);
            Set<Long> required = new HashSet<>(entry.getValue().baseToChangelogTablet().values());
            if (ranges == null || ranges.size() != required.size()) {
                throw new UserException("Window source query omitted or duplicated DETAIL routes for " + partition);
            }
            long upper = closing.versions().get(partition).number();
            String partitionVersion = null;
            for (TScanRangeLocations locations : ranges) {
                TPaloScanRange range = locations.getScanRange().getPaloScanRange();
                if (range == null || !required.remove(range.getTabletId())
                        || !range.isSetStartTso() || range.getStartTso() != start
                        || !range.isSetEndTso() || range.getEndTso() != end
                        || range.getChangelogScanType() != TChangelogScanType.DETAIL
                        || locations.getLocations().isEmpty()
                        || locations.getLocations().stream()
                                .anyMatch(location -> !backends.contains(location.getBackendId()))) {
                    throw new UserException("Window source query has an unexpected DETAIL tablet route");
                }
                // A scan may have planned after further publishes. Prove a complete version
                // of this partition, never different versions of individual tablets.
                if (partitionVersion == null) {
                    partitionVersion = range.getVersion();
                    long planned;
                    try {
                        planned = Long.parseLong(partitionVersion);
                    } catch (NumberFormatException e) {
                        throw new UserException("Window source query planned an invalid DETAIL version", e);
                    }
                    if (planned < lower || planned > upper) {
                        throw new UserException("Window source query planned outside the fenced DETAIL versions");
                    }
                } else if (!partitionVersion.equals(range.getVersion())) {
                    throw new UserException("Window source query planned mixed DETAIL versions for " + partition);
                }
            }
        }
        if (!remaining.isEmpty()) {
            throw new UserException("Window source query scanned unexpected DETAIL partitions " + remaining.keySet());
        }
    }

    static final class DetailRows<K> implements ResultSender {
        private final Topology topology;
        private final long start;
        private final long end;
        private final int columns;
        private final int cap;
        private final Function<List<String>, Row<K>> decoder;
        private final Map<Long, List<Image<K>>> transactions = new TreeMap<>();
        private final Map<Long, Map<WindowTransactionReplay.Partition, Integer>> counts = new HashMap<>();
        private int received;

        DetailRows(Topology topology, long start, long end, int columns, int cap,
                Function<List<String>, Row<K>> decoder) {
            this.topology = topology;
            this.start = start;
            this.end = end;
            this.columns = columns;
            this.cap = cap;
            this.decoder = Objects.requireNonNull(decoder);
        }

        @Override
        public void sendResultSet(ResultSet resultSet, List<FieldInfo> fields, boolean binaryRows) throws IOException {
            throw new IOException("Window source expected native DETAIL results");
        }

        @Override
        public void sendFields(List<String> names, List<FieldInfo> fields, List<Type> types) throws IOException {
            if (names.size() != METADATA_COLUMNS + columns) {
                throw new IOException("Window source result does not match the DETAIL projection");
            }
        }

        @Override
        public void sendRow(ByteBuffer row) throws IOException {
            ByteBuffer packet = row.slice();
            InternalQueryBuffer input = new InternalQueryBuffer(packet);
            long partitionId = Long.parseLong(input.readStringWithLength());
            long tso = Long.parseLong(input.readStringWithLength());
            long lsn = Long.parseLong(input.readStringWithLength());
            int operation = Integer.parseInt(input.readStringWithLength());
            int count = Integer.parseInt(input.readStringWithLength());
            List<String> payload = new ArrayList<>(columns);
            for (int i = 0; i < columns; i++) {
                payload.add(input.readStringWithLength());
            }
            if (packet.hasRemaining()) {
                throw new IOException("Window source row has unexpected trailing data");
            }
            accept(partitionId, tso, lsn, operation, count, payload);
        }

        void accept(long partitionId, long tso, long lsn, int op, int count, List<String> payload) throws IOException {
            if (received >= cap || count > cap) {
                throw new IOException("Window source exceeded the image cap");
            }
            if (count <= 0 || tso < start || tso >= end || !topology.partitions().containsKey(partitionId)) {
                throw new IOException("Window source row lies outside the certified range or partition layout");
            }
            // The native DETAIL reader emits StreamChangeOp, not the stored changelog opcode.
            Operation operation = switch (op) {
                case 0 -> Operation.INSERT;
                case 1 -> Operation.DELETE;
                case 2 -> Operation.UPDATE_BEFORE;
                case 3 -> Operation.UPDATE_AFTER;
                default -> throw new IOException("Unknown native DETAIL operation " + op);
            };
            WindowTransactionReplay.Partition partition = new WindowTransactionReplay.Partition(
                    partitionId, partitionId);
            Integer old = counts.computeIfAbsent(tso, ignored -> new HashMap<>()).putIfAbsent(partition, count);
            if (old != null && old != count) {
                throw new IOException("Conflicting native DETAIL image counts for TSO " + tso);
            }
            transactions.computeIfAbsent(tso, ignored -> new ArrayList<>()).add(
                    new Image<>(partition, lsn, operation, decoder.apply(Collections.unmodifiableList(payload))));
            received++;
        }

        @Override
        public void reset() {
            received = 0;
            transactions.clear();
            counts.clear();
        }

        Read<K> complete(Cut previous, long throughTso) {
            List<Transaction<K>> result = new ArrayList<>();
            Cut cursor = previous;
            for (var entry : transactions.entrySet()) {
                long tso = entry.getKey();
                Cut next = new Cut(previous.sourceTableId(), previous.viewGeneration(), tso);
                Transaction<K> transaction = new Transaction<>(cursor, next, TSOTimestamp.extractPhysicalTime(tso),
                        counts.get(tso), entry.getValue());
                WindowTransactionReplay.validateImages(transaction);
                result.add(transaction);
                cursor = next;
            }
            return new Read<>(throughTso, result);
        }
    }
}

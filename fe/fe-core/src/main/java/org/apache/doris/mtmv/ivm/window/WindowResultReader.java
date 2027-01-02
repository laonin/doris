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
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable.OlapTableState;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mtmv.ivm.IvmUtil;
import org.apache.doris.mtmv.ivm.agg.IvmAggStateKey;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Definition;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Output;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.OutputKind;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Key;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.State;
import org.apache.doris.mysql.FieldInfo;
import org.apache.doris.mysql.MysqlProto;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.util.Utils;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.planner.ScanNode;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ResultSet;
import org.apache.doris.qe.protocol.ResultSender;
import org.apache.doris.thrift.TPushAggOp;
import org.apache.doris.transaction.PartitionCommitInfo;
import org.apache.doris.transaction.TableCommitInfo;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TransactionStatus;
import org.apache.doris.transaction.TxnWriteSchemaSnapshot;
import org.apache.doris.transaction.WindowTxnEvidence;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.ResolverStyle;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/** Read an exact, still-attested native window result without changing the target or its checkpoint. */
public final class WindowResultReader {
    private static final DateTimeFormatter UTC_MILLIS = new DateTimeFormatterBuilder()
            .appendPattern("uuuu-MM-dd HH:mm:ss").appendFraction(ChronoField.NANO_OF_SECOND, 0, 6, true)
            .toFormatter(Locale.ROOT).withResolverStyle(ResolverStyle.STRICT);

    private WindowResultReader() {
    }

    /**
     * Requires the retained VISIBLE row transaction and its write schema. A progress-only checkpoint,
     * expired transaction, or partial target version vector cannot attest to the current result.
     */
    public static Map<Key<String>, State> read(ConnectContext owner, MTMV view, Definition definition,
            WindowCommit checkpoint) throws Exception {
        Env env = Env.getCurrentEnv();
        long epoch = env.getEpoch();
        if (owner.getEnv() != env || owner.getCurrentUserIdentity() == null
                || !owner.getCurrentUserIdentity().isSystemUser()) {
            throw new UserException("Window result read requires an unfiltered internal refresh identity");
        }
        String payload = checkpoint.encode();
        Target before = capture(env, epoch, view, definition, checkpoint, payload);
        long repairKeys = checkpoint.repairs().components().stream().mapToLong(c -> c.keys().size()).sum();
        long cap = Math.min(Integer.MAX_VALUE, definition.policy().maxStateKeys() - repairKeys);
        if (cap < 0) {
            throw new UserException("Window repairs exceed max_state_keys");
        }
        Rows rows = new Rows(before.layout(), definition.policy().window(), cap);
        List<ScanNode> scans = WindowSourceReader.execute(owner, sql(before.dbName(), before.name(),
                before.layout(), cap), rows, StatementContext::new, session -> {
                    // Explicit named projection of native aggregate state. Add the standard delete
                    // predicate ourselves because showing hidden columns suppresses its implicit injection.
                    session.setShowHiddenColumns(true);
                    session.enableDecimal256 = true;
                });
        validateScans(view, before.indexId(), before.versions().keySet(), before.routes(), scans);
        if (!before.equals(capture(env, epoch, view, definition, checkpoint, payload))) {
            throw new UserException("Window result target changed during read");
        }
        return rows.result();
    }

    private static Target capture(Env env, long epoch, MTMV view, Definition definition, WindowCommit checkpoint,
            String payload) throws Exception {
        if (!view.tryReadLock(0, TimeUnit.MILLISECONDS)) {
            throw new UserException("Window result target is busy");
        }
        try {
            Database db = env.getInternalCatalog().getDbNullable(view.getQualifiedDbName());
            WindowPublication publication = view.getWindowPublication();
            if (Config.isCloudMode() || !env.isMaster() || !env.isReady() || env.getEpoch() != epoch
                    || checkpoint.epoch() > epoch || checkpoint.viewId() != view.getId()
                    || checkpoint.next().cut().sourceTableId() != definition.source().getId()
                    || db == null || db.isDropped() || db.getTableNullable(view.getId()) != view
                    || view.isDropped || view.isTemporary() || view.getState() != OlapTableState.NORMAL
                    || view.isInAtomicRestore() || view.hasRowTtl() || !view.getAllTempPartitions().isEmpty()
                    || publication == null || publication.publishing() || !publication.isVisible(payload)) {
                throw new UserException("Window result read requires the matching idle visible target");
            }
            ViewMetadata metadata = metadata(view);
            if (!ContinuousWindowPolicy.fromProperties(metadata.properties()).equals(
                    Optional.of(definition.policy()))) {
                throw new UserException("Window result definition does not match the target policy");
            }
            TransactionState txn = env.getGlobalTransactionMgr().getTransactionState(db.getId(),
                    checkpoint.transactionId());
            TableCommitInfo evidence = visibleResult(txn, db.getId(), view.getId(), checkpoint.transactionId(),
                    payload);
            return captureTarget(db, view, definition, txn, evidence, metadata);
        } finally {
            view.readUnlock();
        }
    }

    private static ViewMetadata metadata(MTMV view) {
        view.readMvLock();
        try {
            return new ViewMetadata(view.getSchemaChangeVersion(), view.getNextSequencePrefix(), view.getQuerySql(),
                    Map.copyOf(view.getMvProperties()));
        } finally {
            view.readMvUnlock();
        }
    }

    private record ViewMetadata(long schemaChangeVersion, long sequencePrefix, String query,
            Map<String, String> properties) {
    }

    static TableCommitInfo visibleResult(TransactionState txn, long dbId, long viewId, long txnId, String payload)
            throws UserException {
        if (txn == null || txn.getDbId() != dbId || txn.getTransactionId() != txnId
                || txn.getTransactionStatus() != TransactionStatus.VISIBLE
                || !WindowTxnEvidence.hasPayload(txn, viewId, payload)
                || txn.getIdToTableCommitInfos().size() != 1) {
            throw new UserException("Window result read requires its retained native VISIBLE transaction");
        }
        TableCommitInfo evidence = txn.getIdToTableCommitInfos().get(viewId);
        if (evidence == null || evidence.getTableId() != viewId) {
            throw new UserException("Window result transaction did not write the target");
        }
        return evidence;
    }

    private static Target captureTarget(Database db, MTMV view, Definition definition, TransactionState txn,
            TableCommitInfo evidence, ViewMetadata metadata) throws Exception {
        Layout layout = bindLayout(view, definition);
        Map<Long, Integer> schema = TxnWriteSchemaSnapshot.schemaVersions(view);
        TxnWriteSchemaSnapshot writeSchema = txn.getWriteSchema(txn.getTransactionId(), view.getId());
        long version = view.getVisibleVersion();
        long indexId = view.getBaseIndexId();
        if (writeSchema == null || writeSchema.isPartialUpdate() || !writeSchema.getIndexIds().contains(indexId)
                || !writeSchema.getIndexSchemaVersions().equals(schema)
                || version != evidence.getVersion() || view.getVisibleVersionTime() != evidence.getVersionTime()) {
            throw new UserException("Window result versions or write schema changed after publication");
        }
        Map<Long, String> routes = new HashMap<>();
        Map<Long, Version> versions = new HashMap<>();
        for (Partition partition : view.getPartitions()) {
            long id = partition.getId();
            PartitionCommitInfo written = evidence.getPartitionCommitInfo(id);
            validateVersion(partition, written);
            versions.put(id, new Version(partition.getVisibleVersion(), partition.getVisibleVersionTime(),
                    partition.getTso()));
            MaterializedIndex base = partition.getBaseIndex();
            if (base.getId() != indexId || base.getTablets().isEmpty()) {
                throw new UserException("Window result has no matching base tablet layout");
            }
            for (Tablet tablet : base.getTablets()) {
                if (routes.putIfAbsent(tablet.getId(), Long.toString(partition.getVisibleVersion())) != null) {
                    throw new UserException("Window result contains a duplicate tablet");
                }
            }
        }
        if (versions.isEmpty() || !versions.keySet().equals(evidence.getIdToPartitionCommitInfo().keySet())) {
            throw new UserException("Window result transaction did not attest every target partition");
        }
        return new Target(db.getId(), db.getFullName(), view.getName(), indexId, version, evidence.getVersionTime(),
                metadata, schema, Map.copyOf(versions), Map.copyOf(routes), layout);
    }

    static void validateVersion(Partition partition, PartitionCommitInfo written) throws UserException {
        long version = partition.getVisibleVersion();
        if (written == null || written.isTempPartition() || written.getPartitionId() != partition.getId()
                || partition.getState() != Partition.PartitionState.NORMAL
                || version <= Partition.PARTITION_INIT_VERSION || partition.getCommittedVersion() != version
                || written.getVersion() != version || written.getVersionTime() != partition.getVisibleVersionTime()
                || written.getTso() != partition.getTso()) {
            throw new UserException("Window result partition is outside the certified visible version");
        }
    }

    private record Target(long dbId, String dbName, String name, long indexId, long version, long versionTime,
            ViewMetadata metadata, Map<Long, Integer> schema, Map<Long, Version> versions,
            Map<Long, String> routes, Layout layout) {
    }

    private record Version(long number, long time, long tso) {
    }

    static void validateScans(MTMV view, long indexId, Set<Long> partitions, Map<Long, String> routes,
            List<ScanNode> scans) throws UserException {
        if (scans.size() != 1 || !(scans.get(0) instanceof OlapScanNode scan) || scan.getOlapTable() != view
                || scan.getSelectedIndexId() != indexId || scan.isReadChangelog()
                || !Set.copyOf(scan.getSelectedPartitionIds()).equals(partitions)
                || scan.getPushDownAggNoGroupingOp() != TPushAggOp.NONE) {
            throw new UserException("Window result read planned a different table, index or partition set");
        }
        Map<Long, String> missing = new HashMap<>(routes);
        for (var locations : scan.getScanRangeLocations(0)) {
            var range = locations.getScanRange().getPaloScanRange();
            String expected = range == null ? null : missing.remove(range.getTabletId());
            if (expected == null || !expected.equals(range.getVersion())
                    || range.isSetStartTso() || range.isSetEndTso() || range.isSetRecordingSnapshot()
                    || locations.getLocations().isEmpty()) {
                throw new UserException("Window result read planned an unexpected tablet route");
            }
        }
        if (!missing.isEmpty()) {
            throw new UserException("Window result read omitted certified tablets");
        }
    }

    // WindowResultPlan assigns hidden COUNT state by the ordinal of the SUM within
    // the aggregate outputs, including any preceding COUNT(*).
    static Layout bindLayout(MTMV view, Definition definition) throws UserException {
        if (!view.isIvmUniqueKeysTable() || !view.isUniqKeyMergeOnWrite() || view.getSequenceMapCol() != null) {
            throw new UserException("Window result requires a native IVM merge-on-write layout");
        }

        Map<OutputKind, Output> outputs = new EnumMap<>(OutputKind.class);
        Set<String> expected = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        int ordinal = 0;
        String sumCount = null;
        for (Output output : definition.outputs()) {
            if (outputs.putIfAbsent(output.kind(), output) != null || !expected.add(output.name())
                    || IvmUtil.isIvmHiddenColumn(output.name()) || IvmUtil.isCommonHiddenSlot(output.name())) {
                throw new UserException("Unsupported window result output " + output.name());
            }
            column(view, output.name(), output.type(), true);
            if (output.kind() == OutputKind.SUM) {
                sumCount = IvmUtil.ivmAggHiddenColumnName(ordinal++, IvmAggStateKey.COUNT.name());
            } else if (output.kind() == OutputKind.COUNT) {
                ordinal++;
            }
        }
        Output start = outputs.get(OutputKind.WINDOW_START);
        Output group = outputs.get(OutputKind.GROUP_KEY);
        Output count = outputs.get(OutputKind.COUNT);
        Output sum = outputs.get(OutputKind.SUM);
        if (start == null || !start.type().equals(DateTimeV2Type.of(3)) || group == null
                || !(group.type().isIntegralType() || (group.type() instanceof VarcharType v && v.getLen() > 0))
                || count == null || !count.type().equals(BigIntType.INSTANCE)
                || (sum != null && !(sum.type().isIntegralType() || sum.type() instanceof DecimalV3Type))) {
            throw new UserException("Window result layout cannot recover exact groups and measures");
        }
        if (!column(view, Column.IVM_ROW_ID_COL, LargeIntType.INSTANCE, false).isKey()
                || !view.getBaseSchema(true).stream().filter(Column::isKey)
                        .map(Column::getName).toList().equals(List.of(Column.IVM_ROW_ID_COL))) {
            throw new UserException("Window result must use the native start-and-group row identity");
        }
        expected.add(Column.IVM_ROW_ID_COL);
        column(view, Column.IVM_AGG_COUNT_COL, BigIntType.INSTANCE, false);
        expected.add(Column.IVM_AGG_COUNT_COL);
        if (sum != null) {
            column(view, sumCount, BigIntType.INSTANCE, false);
            expected.add(sumCount);
        }
        if (view.getColumn(Column.IVM_DML_FACTOR_COL) != null) {
            column(view, Column.IVM_DML_FACTOR_COL, TinyIntType.INSTANCE, false);
            expected.add(Column.IVM_DML_FACTOR_COL);
        }
        column(view, Column.DELETE_SIGN, TinyIntType.INSTANCE, false);
        Column sequence = view.getColumn(Column.SEQUENCE_COL);
        DataType sequenceType = sequence == null ? null : DataType.fromCatalogType(sequence.getType());
        if (!(sequenceType instanceof BigIntType || sequenceType instanceof LargeIntType)) {
            throw new UserException("Window result lacks its native IVM sequence type");
        }
        column(view, Column.SEQUENCE_COL, sequenceType, false);
        List<String> columns = view.getInsertedColumnNames();
        if (columns.size() != expected.size() || !expected.containsAll(columns)) {
            throw new UserException("Window result columns do not round-trip the native IVM layout");
        }
        return new Layout(start.name(), group.name(), group.type(), view.getColumn(group.name()).isAllowNull(),
                count.name(), sum == null ? null : sum.name(), sum == null ? null : sum.type(), sumCount,
                sum != null && view.getColumn(sum.name()).isAllowNull());
    }

    private static Column column(MTMV view, String name, DataType type, boolean visible) throws UserException {
        Column column = view.getColumn(name);
        if (column == null || column.isVisible() != visible || column.isGeneratedColumn()
                || !type.equals(DataType.fromCatalogType(column.getType()))) {
            throw new UserException("Missing or incompatible native window result column " + name);
        }
        return column;
    }

    record Layout(String start, String group, DataType groupType, boolean groupNullable, String count, String sum,
            DataType sumType, String sumCount, boolean sumNullable) {
        List<String> projection() {
            if (sum == null) {
                return List.of(start, group, count, Column.IVM_AGG_COUNT_COL);
            }
            return List.of(start, group, count, Column.IVM_AGG_COUNT_COL, sum, sumCount);
        }

        List<DataType> types() {
            List<DataType> types = new ArrayList<>(List.of(DateTimeV2Type.of(3), groupType,
                    BigIntType.INSTANCE, BigIntType.INSTANCE));
            if (sum != null) {
                types.add(sumType);
                types.add(BigIntType.INSTANCE);
            }
            return types;
        }
    }

    static String sql(String db, String table, Layout layout, long cap) {
        String projection = layout.projection().stream().map(WindowResultReader::quoted)
                .collect(Collectors.joining(", "));
        String target = Utils.qualifiedNameWithBackquote(List.of(InternalCatalog.INTERNAL_CATALOG_NAME, db, table));
        return "SELECT " + projection + " FROM " + target
                + " WHERE " + quoted(Column.DELETE_SIGN) + " = 0 LIMIT " + (cap + 1);
    }

    private static String quoted(String column) {
        return Utils.qualifiedNameWithBackquote(List.of(column));
    }

    static final class Rows implements ResultSender {
        private final Layout layout;
        private final WindowSpec window;
        private final long cap;
        private final Map<Key<String>, State> groups = new HashMap<>();
        private boolean fields;

        Rows(Layout layout, WindowSpec window, long cap) {
            this.layout = layout;
            this.window = window;
            this.cap = cap;
        }

        @Override
        public void sendResultSet(ResultSet resultSet, List<FieldInfo> info, boolean binaryRows) throws IOException {
            throw new IOException("Window result read requires native backend rows");
        }

        @Override
        public void sendFields(List<String> names, List<FieldInfo> info, List<Type> types) throws IOException {
            if (!names.equals(layout.projection()) || !types.stream().map(DataType::fromCatalogType)
                    .toList().equals(layout.types())) {
                throw new IOException("Native window result projection changed");
            }
            fields = true;
        }

        @Override
        public void sendRow(ByteBuffer row) throws IOException {
            if (!fields || groups.size() >= cap) {
                throw new IOException("Window result read exceeds max_state_keys or lacks field metadata");
            }
            ByteBuffer bytes = row.slice();
            try {
                LocalDateTime start = LocalDateTime.parse(cell(bytes), UTC_MILLIS);
                long millis = start.toInstant(ZoneOffset.UTC).toEpochMilli();
                if (start.getYear() < 0 || start.getNano() % 1_000_000 != 0
                        || Math.floorMod(millis, window.slideMillis()) != 0) {
                    throw new IllegalArgumentException("Noncanonical window start");
                }
                String group = cell(bytes);
                if (group == null) {
                    if (!layout.groupNullable()) {
                        throw new IllegalArgumentException("NULL window group");
                    }
                } else if (layout.groupType() instanceof VarcharType varchar) {
                    if (group.getBytes(StandardCharsets.UTF_8).length > varchar.getLen()) {
                        throw new IllegalArgumentException("Window group exceeds its VARCHAR width");
                    }
                } else {
                    integral(group, layout.groupType());
                }
                long count = integral(cell(bytes), BigIntType.INSTANCE).longValueExact();
                long hiddenCount = integral(cell(bytes), BigIntType.INSTANCE).longValueExact();
                long nonNullCount = 0;
                BigDecimal sum = null;
                if (layout.sum() != null) {
                    String amount = cell(bytes);
                    nonNullCount = integral(cell(bytes), BigIntType.INSTANCE).longValueExact();
                    sum = amount == null ? null : exactSum(amount, layout.sumType());
                    if (sum == null && !layout.sumNullable()) {
                        throw new IllegalArgumentException("NULL from a non-null SUM");
                    }
                }
                if (count != hiddenCount || bytes.hasRemaining()) {
                    throw new IllegalArgumentException("Inconsistent native window result row");
                }
                Key<String> key = new Key<>(group, millis, Math.addExact(millis, window.widthMillis()));
                if (groups.putIfAbsent(key, new State(count, nonNullCount, sum)) != null) {
                    throw new IllegalArgumentException("Duplicate native window result key");
                }
            } catch (BufferUnderflowException | NullPointerException | IllegalArgumentException
                    | DateTimeException | ArithmeticException e) {
                throw new IOException("Invalid native window result row", e);
            }
        }

        @Override
        public void reset() {
            groups.clear();
            fields = false;
        }

        Map<Key<String>, State> result() throws IOException {
            if (!fields) {
                throw new IOException("Native window result field metadata was not received");
            }
            return Map.copyOf(groups);
        }
    }

    private static String cell(ByteBuffer bytes) throws IOException {
        int start = bytes.position();
        int tag = Byte.toUnsignedInt(bytes.get());
        if (tag == 251) {
            return null;
        }
        if (tag == 255) {
            throw new IOException("Invalid native window result length tag");
        }
        bytes.position(start);
        byte[] value = MysqlProto.readLenEncodedString(bytes);
        return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(value)).toString();
    }

    private static BigInteger integral(String text, DataType type) {
        BigInteger value = new BigInteger(text);
        int signedBits = type.isTinyIntType() ? 8 : type.isSmallIntType() ? 16
                : type.isIntegerType() ? 32 : type.isBigIntType() ? 64 : 128;
        if (value.bitLength() >= signedBits || !value.toString().equals(text)) {
            throw new IllegalArgumentException("Window result integral value does not round-trip");
        }
        return value;
    }

    private static BigDecimal exactSum(String text, DataType type) {
        if (type instanceof DecimalV3Type decimal) {
            BigDecimal result = new BigDecimal(text).setScale(decimal.getScale(), RoundingMode.UNNECESSARY);
            if (result.precision() > decimal.getPrecision()) {
                throw new IllegalArgumentException("Window result SUM exceeds its precision");
            }
            return result;
        }
        return new BigDecimal(integral(text, type));
    }
}

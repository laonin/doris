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

import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.TableProperty;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.changelog.ChangelogUtils;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Cut;
import org.apache.doris.qe.TimeBasedChangeVisibleWaiter;
import org.apache.doris.system.Backend;
import org.apache.doris.tso.TSOTimestamp;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/** Master-local source evidence for an exact, whole-table DETAIL scan. */
public final class WindowSourceFence {
    /** The catalog partition ID is the incarnation. Truncate and replacement allocate new IDs. */
    public record Layout(String name, Map<Long, Long> baseToChangelogTablet) {
        public Layout {
            baseToChangelogTablet = Map.copyOf(baseToChangelogTablet);
        }
    }

    /** Keep this with the initial snapshot and subsequent checkpoints. */
    public record Topology(long tableId, long periodId, long periodStartTso, long baseIndexId, long changelogIndexId,
            int baseSchemaVersion, int changelogSchemaHash, Map<Long, Layout> partitions, SourceOrigin origin) {
        public Topology {
            partitions = Map.copyOf(partitions);
        }

        public Topology(long tableId, long periodId, long periodStartTso, long baseIndexId, long changelogIndexId,
                int baseSchemaVersion, int changelogSchemaHash, Map<Long, Layout> partitions) {
            this(tableId, periodId, periodStartTso, baseIndexId, changelogIndexId, baseSchemaVersion,
                    changelogSchemaHash, partitions, null);
        }

        public long bootstrapTso() {
            if (origin == null) {
                throw new IllegalStateException("Missing window bootstrap proof");
            }
            return origin.cut;
        }

        public boolean hasBaseSnapshot() {
            return origin != null && origin.readers != null;
        }

        public long emptyStartTso() {
            if (origin == null || hasBaseSnapshot()) {
                throw new IllegalStateException("No empty window source witness");
            }
            return origin.cut;
        }

        private Topology layout() {
            return origin == null ? this : new Topology(tableId, periodId, periodStartTso, baseIndexId,
                    changelogIndexId, baseSchemaVersion, changelogSchemaHash, partitions);
        }
    }

    /** Process-local proof. Never reconstruct it from a recorded offset or a table name. */
    public static final class SourceOrigin {
        private final OlapTable table;
        private final long term;
        private final long cut;
        private final Snapshot initial;

        private final Map<Long, Long> readers;

        private SourceOrigin(OlapTable table, long term, long cut, Snapshot initial, Map<Long, Long> readers) {
            this.readers = readers;
            this.table = table;
            this.term = term;
            this.cut = cut;
            this.initial = initial;
        }
    }

    record Version(long number, long time, long tso) {
    }

    record Snapshot(Topology topology, long topologyVersion, Map<Long, Version> versions,
            ChangelogConfig retention, String expiredThrough) {
    }

    private final Env env;
    private final Database db;
    private final OlapTable table;
    private final long term;
    private final Snapshot snapshot;
    private final Map<Long, Long> backendEpochs;
    private final long startTso;
    private final long endTso;

    private WindowSourceFence(Env env, Database db, OlapTable table, long term, Snapshot snapshot,
            Map<Long, Long> backendEpochs, long startTso, long endTso) {
        this.env = env;
        this.db = db;
        this.table = table;
        this.term = term;
        this.snapshot = snapshot;
        this.backendEpochs = backendEpochs;
        this.startTso = startTso;
        this.endTso = endTso;
    }

    /** Capture the metadata identity for bootstrap. The bootstrap reader must validate its own snapshot. */
    public static Topology captureTopology(Database db, OlapTable table) throws UserException {
        Env env = Env.getCurrentEnv();
        validateMaster(env, env.getEpoch());
        Topology topology = capture(env, db, table, null, null, env.getTSOService().getTSO()).topology();
        if (topology.periodId() == 0) {
            throw new UserException("Period zero requires a witnessed empty window source");
        }
        return topology;
    }

    /**
     * Revalidate a durable checkpoint against the current classic master and recorded source.
     * Returns the current layout without a process-local bootstrap witness.
     */
    public static Topology resume(Database db, OlapTable table, WindowCommit checkpoint) throws UserException {
        Cut cut = checkpoint.next().cut();
        if (checkpoint.sourceIdentity() == null || cut.sourceTableId() != table.getId()
                || cut.throughTso() >= TSOTimestamp.MAX_REAL_TSO) {
            throw new UserException("Window resume requires a durable source identity and a valid retained cut");
        }
        Env env = Env.getCurrentEnv();
        long term = env.getEpoch();
        validateMaster(env, term);
        long start = TSOTimestamp.nextTso(cut.throughTso());
        long reference = env.getTSOService().getTSO();
        if (cut.throughTso() > reference) {
            throw new UserException("Window resume cut is ahead of the master TSO");
        }

        Snapshot before = capture(env, db, table, start, null, reference);
        Topology topology = before.topology();
        if (topology.periodId() <= 0) {
            throw new UserException("Window resume requires a positive recorded source period");
        }
        var partitions = checkpoint.next().state().partitions();
        if (!topology.partitions().keySet().equals(partitions.keySet())
                || partitions.entrySet().stream().anyMatch(entry -> entry.getKey() != entry.getValue().generation())
                || !checkpoint.sourceIdentity().equals(WindowSourceIdentity.of(topology))) {
            throw new UserException("Window resume checkpoint does not match the recorded source layout");
        }

        Map<Long, Long> epochs = backendEpochs(env.getClusterInfo().getAllBackendsByAllCluster());
        Snapshot after = capture(env, db, table, start, null, env.getTSOService().getTSO());
        validateLayout(before, after);
        if (!epochs.equals(backendEpochs(env.getClusterInfo().getAllBackendsByAllCluster()))) {
            throw new UserException("Window readers changed while validating the resume checkpoint");
        }
        validateMaster(env, term);
        return after.topology();
    }

    /** Establish an initial cut only while every base and changelog companion is still pristine. */
    public static Topology captureEmptyStart(Database db, OlapTable table, long timeoutMs) throws UserException {
        Env env = Env.getCurrentEnv();
        long term = env.getEpoch();
        validateMaster(env, term);
        if (timeoutMs <= 0) {
            throw new IllegalArgumentException("Invalid window bootstrap timeout");
        }
        Map<Long, Long> epochs = backendEpochs(env.getClusterInfo().getAllBackendsByAllCluster(), true);
        long cut = env.getTSOService().getTSO();
        Snapshot before = capture(env, db, table, null, null, cut);
        TimeBasedChangeVisibleWaiter.ChangeReadFence visible = TimeBasedChangeVisibleWaiter.acquireFenceOnMaster(
                Map.of(db.getId(), List.of(table.getId())), TSOTimestamp.extractPhysicalTime(cut), timeoutMs, true);
        Snapshot after = capture(env, db, table, null, null, env.getTSOService().getTSO());
        validateStable(before, after);
        validateMaster(env, term);
        Topology t = after.topology();
        if (cut <= 0 || cut >= TSOTimestamp.MAX_REAL_TSO || visible.getCurrentTso() < cut || t.periodId() != 0
                || !epochs.equals(backendEpochs(env.getClusterInfo().getAllBackendsByAllCluster(), true))
                || after.versions().values().stream().anyMatch(v -> v.number() != Partition.PARTITION_INIT_VERSION)) {
            throw new UserException("A stable empty window source at creation is required");
        }
        return new Topology(t.tableId(), 0, 0, t.baseIndexId(), t.changelogIndexId(), t.baseSchemaVersion(),
                t.changelogSchemaHash(), t.partitions(), new SourceOrigin(table, term, cut, after, null));
    }

    /**
     * Capture a cut in the same commit order as native transactions. The clock observation
     * and partition committed versions share one metadata sample. Only the reader retries.
     * Waiting for visibility and scanning rowsets must both happen outside the table lock.
     */
    public static Topology captureBaseStart(Database db, OlapTable table, long timeoutMs) throws UserException {
        if (timeoutMs <= 0) {
            throw new IllegalArgumentException("Invalid window snapshot timeout");
        }
        Env env = Env.getCurrentEnv();
        long term = env.getEpoch();
        validateMaster(env, term);
        long started = System.nanoTime();
        long budget = TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        Snapshot layout = captureForBase(env, db, table, null, started, budget);
        Topology t = layout.topology();
        Map<Long, Long> readers = backendEpochs(env.getClusterInfo().getAllBackendsByAllCluster(), t.periodId() == 0);
        Map<Long, Long> targets = new HashMap<>();
        long lower = -1;
        while (lower <= 0) {
            if (table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
                try {
                    targets.clear();
                    for (Partition partition : table.getPartitions()) {
                        long committed = partition.getCommittedVersion();
                        if (committed < partition.getVisibleVersion()
                                || targets.put(partition.getId(), committed) != null) {
                            throw new UserException("Invalid window committed version vector");
                        }
                    }
                    lower = env.getTSOService().tryChangelogLowerBound(env);
                } finally {
                    table.readUnlock();
                }
            }
            if (lower <= 0) {
                waitForSnapshot(started, budget);
            }
        }
        if (lower <= 1 || lower > TSOTimestamp.MAX_REAL_TSO || !targets.keySet().equals(t.partitions().keySet())) {
            throw new UserException("Source layout or master clock changed before the window cut");
        }
        // The lower bound is the first possible TSO of a later commit, not an allocated transaction ID.
        long cut = lower - 1;
        while (true) {
            validateMaster(env, term);
            Snapshot current = captureForBase(env, db, table, lower, started, budget);
            validateLayout(layout, current);
            if (visibleAtCut(targets, current, cut)) {
                Map<Long, Version> pins = new HashMap<>();
                targets.forEach((id, version) -> pins.put(id, new Version(version, -1, -1)));
                Snapshot pinned = new Snapshot(t, layout.topologyVersion(), Map.copyOf(pins),
                        layout.retention(), layout.expiredThrough());
                SourceOrigin origin = new SourceOrigin(table, term, cut, pinned, readers);
                Topology result = new Topology(t.tableId(), t.periodId(), t.periodStartTso(), t.baseIndexId(),
                        t.changelogIndexId(), t.baseSchemaVersion(), t.changelogSchemaHash(), t.partitions(), origin);
                verifyBaseStart(db, table, result);
                return result;
            }
            waitForSnapshot(started, budget);
        }
    }

    private static void waitForSnapshot(long started, long budget) throws UserException {
        if (System.nanoTime() - started >= budget) {
            throw new UserException("Window bootstrap timed out before the committed versions became visible");
        }
        try {
            Thread.sleep(5);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new UserException("Interrupted while waiting for window versions");
        }
    }

    static boolean visibleAtCut(Map<Long, Long> targets, Snapshot current, long cut) throws UserException {
        if (!targets.keySet().equals(current.versions().keySet())) {
            throw new UserException("Missing partition at window cut");
        }
        boolean ready = true;
        for (var entry : targets.entrySet()) {
            Version seen = current.versions().get(entry.getKey());
            long target = entry.getValue();
            if (seen.number() < target) {
                ready = false;
            } else if (seen.number() > target ? seen.tso() <= cut : seen.tso() > cut) {
                throw new UserException("Visible source version disagrees with the window cut");
            }
        }
        return ready;
    }

    /** Check the same layout, recording period and retained tail on both sides of the native scan. */
    static Snapshot verifyBaseStart(Database db, OlapTable table, Topology topology) throws UserException {
        SourceOrigin origin = topology.origin();
        if (!topology.hasBaseSnapshot() || table != origin.table
                || !origin.initial.topology().equals(topology.layout())) {
            throw new UserException("Unverified window base snapshot");
        }
        Env env = Env.getCurrentEnv();
        validateMaster(env, origin.term);
        Snapshot after = captureForBase(env, db, table, TSOTimestamp.nextTso(origin.cut),
                System.nanoTime(), TimeUnit.SECONDS.toNanos(1));
        validateLayout(origin.initial, after);
        for (var pin : origin.initial.versions().entrySet()) {
            Version actual = after.versions().get(pin.getKey());
            long target = pin.getValue().number();
            if (actual == null || actual.number() < target
                    || (actual.number() > target ? actual.tso() <= origin.cut : actual.tso() > origin.cut)) {
                throw new UserException("Base snapshot no longer has a consistent window boundary");
            }
        }
        if (!origin.readers.equals(backendEpochs(env.getClusterInfo().getAllBackendsByAllCluster(),
                topology.periodId() == 0))) {
            throw new UserException("Window readers changed while scanning the base snapshot");
        }
        validateMaster(env, origin.term);
        return origin.initial;
    }

    static void validateOrigin(Topology topology, OlapTable table, long term, long previousTso, Snapshot current)
            throws UserException {
        validateTopology(topology.layout(), current.topology());
        SourceOrigin origin = topology.origin();
        if ((topology.periodId() == 0 || origin != null) && (origin == null || origin.table != table
                || origin.term != term || previousTso < origin.cut
                || !origin.initial.topology().equals(current.topology())
                || origin.initial.topologyVersion() != current.topologyVersion())) {
            throw new UserException("Missing or stale empty window source witness");
        }
    }

    boolean matchesEmptyRead(OlapTable source, long start, Long end) {
        return source == table && snapshot.topology().periodId() == 0 && startTso == start
                && end != null && endTso == end;
    }

    static WindowSourceFence open(Database db, OlapTable table, Topology expected, Cut previous,
            long throughTso, long visibilityTimeoutMs) throws UserException {
        if (previous.sourceTableId() != table.getId() || previous.throughTso() >= throughTso
                || throughTso > TSOTimestamp.MAX_REAL_TSO || visibilityTimeoutMs <= 0) {
            throw new IllegalArgumentException("Invalid window source bounds");
        }
        long start = TSOTimestamp.nextTso(previous.throughTso());
        long end = TSOTimestamp.nextTso(throughTso);
        Env env = Env.getCurrentEnv();
        long term = env.getEpoch();
        validateMaster(env, term);
        // Check eligibility before waiting. Take the version snapshot only after the drain.
        Snapshot before = capture(env, db, table, start, end, env.getTSOService().getTSO());
        validateOrigin(expected, table, term, previous.throughTso(), before);
        Map<Long, Long> epochs = backendEpochs(env.getClusterInfo().getAllBackendsByAllCluster(),
                expected.periodId() == 0);
        TimeBasedChangeVisibleWaiter.ChangeReadFence visible = TimeBasedChangeVisibleWaiter.acquireFenceOnMaster(
                Map.of(db.getId(), List.of(table.getId())), TSOTimestamp.extractPhysicalTime(throughTso),
                visibilityTimeoutMs, true);
        if (visible.getCurrentTso() < throughTso) {
            throw new UserException("Window source upper bound is ahead of the master TSO");
        }
        validateMaster(env, term);
        Snapshot pinned = capture(env, db, table, start, end, env.getTSOService().getTSO());
        validateOrigin(expected, table, term, previous.throughTso(), pinned);
        validateLayout(before, pinned);
        return new WindowSourceFence(env, db, table, term, pinned, epochs, start, end);
    }

    Snapshot validateAfterRead() throws UserException {
        validateMaster(env, term);
        // BE GC uses the TSO heartbeat, never its wall clock. A fresh master TSO after EOS
        // bounds the cutoff any backend in this term could have used during the scan.
        Snapshot after = capture(env, db, table, startTso, endTso, env.getTSOService().getTSO(),
                true, false, 0, 0);
        validateAdvance(snapshot, after, endTso);
        if (!backendEpochs.equals(backendEpochs(env.getClusterInfo().getAllBackendsByAllCluster(),
                snapshot.topology().periodId() == 0))) {
            throw new UserException("Window source backend membership or process epoch changed");
        }
        validateMaster(env, term);
        return after;
    }

    Snapshot snapshot() {
        return snapshot;
    }

    long startTso() {
        return startTso;
    }

    long endTso() {
        return endTso;
    }

    Set<Long> backendIds() {
        return backendEpochs.keySet();
    }

    private static void validateMaster(Env env, long term) throws UserException {
        if (Config.isCloudMode() || !Config.enable_feature_changelog || !env.isMaster() || !env.isReady()
                || env.getEpoch() != term) {
            throw new UserException("Window sources require a stable classic master with changelog enabled");
        }
    }

    static Map<Long, Long> backendEpochs(Map<Long, Backend> backends) throws UserException {
        return backendEpochs(backends, false);
    }

    private static Map<Long, Long> backendEpochs(Map<Long, Backend> backends, boolean fromCreation)
            throws UserException {
        if (backends.isEmpty()) {
            throw new UserException("Window source has no backends");
        }
        Map<Long, Long> epochs = new HashMap<>();
        for (Backend backend : backends.values()) {
            long epoch = backend.getProcessEpoch();
            // Require the current recorded-reader generation even if a given BE is not picked.
            boolean supported = fromCreation ? backend.supportsCreateTimeRecordingRead()
                    : backend.supportsRecordingSnapshot();
            if (epoch <= 0 || !supported || backend.getProcessEpoch() != epoch) {
                throw new UserException("Window source has an unsupported or restarting backend " + backend.getId());
            }
            epochs.put(backend.getId(), epoch);
        }
        return Map.copyOf(epochs);
    }

    private static Snapshot capture(Env env, Database db, OlapTable table, Long start, Long end, long referenceTso)
            throws UserException {
        return capture(env, db, table, start, end, referenceTso, false, false, 0, 0);
    }

    private static Snapshot captureForBase(Env env, Database db, OlapTable table, Long start, long started,
            long budget) throws UserException {
        return capture(env, db, table, start, null, env.getTSOService().getTSO(), true, true, started, budget);
    }

    private static Snapshot capture(Env env, Database db, OlapTable table, Long start, Long end, long referenceTso,
            boolean allowPendingEmpty, boolean waitForLock, long started, long budget) throws UserException {
        while (!table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
            if (!waitForLock) {
                throw new UserException("Window source metadata is busy");
            }
            waitForSnapshot(started, budget);
        }
        try {
            if (env.getInternalCatalog().getDbNullable(db.getId()) != db || db.isDropped()
                    || db.getTableNullable(table.getId()) != table || db.getTableNullable(table.getName()) != table) {
                throw new UserException("Window source table identity changed");
            }
            return captureLocked(table, start, end, referenceTso, allowPendingEmpty);
        } finally {
            table.readUnlock();
        }
    }

    static Snapshot captureLocked(OlapTable table, Long start, Long end, long referenceTso) throws UserException {
        return captureLocked(table, start, end, referenceTso, false);
    }

    private static Snapshot captureLocked(OlapTable table, Long start, Long end, long referenceTso,
            boolean allowPendingEmpty) throws UserException {
        if (table.getType() != Table.TableType.OLAP || table.isTemporary() || table.hasRowTtl()
                || table.getState() != OlapTable.OlapTableState.NORMAL || !table.getAllTempPartitions().isEmpty()
                || !table.hasChangelog() || table.isLegacyChangelog() || !table.hasChangelogTtl()
                || !table.isDupKeysOrMergeOnWrite()
                || (table.getKeysType() != KeysType.DUP_KEYS && !table.getChangelogConfig().getNeedHistoricalValue())) {
            throw new UserException("Window source requires a recorded DUP or MoW table with full DETAIL history");
        }
        long period = table.getChangelogPeriodId();
        long periodStart = table.getChangelogPeriodStartTso();
        ChangelogUtils.validateReadPeriod(table);
        long cutoff = ChangelogUtils.retentionCutoff(table, referenceTso);
        ChangelogUtils.resolveScanRange(Pair.of(start, end), period, periodStart, cutoff, true);

        MaterializedIndexMeta changes = table.getChangelogIndexMeta();
        if (changes == null || !changes.isChangelogIndex() || table.getPartitions().isEmpty()) {
            throw new UserException("Window source has no complete changelog index");
        }
        Map<Long, Layout> partitions = new HashMap<>();
        Map<Long, Version> versions = new HashMap<>();
        Set<Long> tabletIds = new HashSet<>();
        for (Partition partition : table.getPartitions()) {
            long id = partition.getId();
            long version = partition.getVisibleVersion();
            long tso = partition.getTso();
            if (partition.getState() != Partition.PartitionState.NORMAL || version < Partition.PARTITION_INIT_VERSION
                    || (!allowPendingEmpty && version == Partition.PARTITION_INIT_VERSION
                            && partition.getCommittedVersion() != version)
                    || ((version == Partition.PARTITION_INIT_VERSION || tso < periodStart)
                            && !partition.hasEmptyChangelogPeriod(period))) {
                throw new UserException("Window source partition has no verified visible version: " + id);
            }
            partitions.put(id, new Layout(partition.getName(),
                    tabletPairs(partition, table.getBaseIndexId(), changes.getIndexId(), tabletIds)));
            versions.put(id, new Version(version, partition.getVisibleVersionTime(), tso));
        }
        Topology topology = new Topology(table.getId(), period, periodStart, table.getBaseIndexId(),
                changes.getIndexId(), table.getBaseSchemaVersion(), changes.getSchemaHash(), partitions);
        return new Snapshot(topology, table.getPartitionTopologyVersion(), Map.copyOf(versions),
                new ChangelogConfig(table.getChangelogConfig()),
                table.getTableProperty().getProperties().get(TableProperty.CHANGELOG_EXPIRED_THROUGH));
    }

    private static Map<Long, Long> tabletPairs(Partition partition, long baseId, long changelogId, Set<Long> allIds)
            throws UserException {
        MaterializedIndex base = partition.getBaseIndex();
        MaterializedIndex changes = partition.getIndex(changelogId);
        int buckets = partition.getDistributionInfo().getBucketNum();
        if (base == null || base.getId() != baseId || base.isChangelog() || changes == null || !changes.isChangelog()
                || buckets <= 0 || base.getTablets().size() != buckets || changes.getTablets().size() != buckets) {
            throw new UserException("Window source changelog layout is incomplete for partition " + partition.getId());
        }
        Map<Long, Long> pairs = new HashMap<>();
        for (int i = 0; i < buckets; i++) {
            Tablet root = base.getTablets().get(i);
            Tablet log = changes.getTablets().get(i);
            if (!root.hasChangelogTabletId() || !log.hasChangelogBaseTabletId()
                    || root.hasChangelogBaseTabletId() || log.hasChangelogTabletId()
                    || root.getChangelogTabletId() != log.getId() || log.getChangelogBaseTabletId() != root.getId()
                    || !allIds.add(root.getId()) || !allIds.add(log.getId())) {
                throw new UserException("Window source changelog tablet pairing changed in partition "
                        + partition.getId());
            }
            pairs.put(root.getId(), log.getId());
        }
        return pairs;
    }

    static void validateTopology(Topology expected, Topology actual) throws UserException {
        if (!actual.equals(expected)) {
            throw new UserException("Window source topology or recording period changed. Re-snapshot the source");
        }
    }

    static void validateStable(Snapshot before, Snapshot after) throws UserException {
        if (!before.versions().equals(after.versions())) {
            throw new UserException("Window source versions changed during DETAIL read");
        }
        validateLayout(before, after);
    }

    static void validateAdvance(Snapshot before, Snapshot after, long exclusiveEnd) throws UserException {
        validateLayout(before, after);
        if (!before.versions().keySet().equals(after.versions().keySet())) {
            throw new UserException("Window source partition versions are incomplete");
        }
        for (var entry : before.versions().entrySet()) {
            Version initial = entry.getValue();
            Version current = after.versions().get(entry.getKey());
            if (initial.equals(current)) {
                continue;
            }
            // The opening drain already made every in-range transaction visible. A later
            // version must move forward in both version and commit TSO, outside the scan.
            if (current.number() <= initial.number() || current.tso() < exclusiveEnd
                    || current.tso() <= initial.tso()) {
                throw new UserException("Window source changed inside the DETAIL bound for partition "
                        + entry.getKey());
            }
        }
    }

    private static void validateLayout(Snapshot before, Snapshot after) throws UserException {
        validateTopology(before.topology(), after.topology());
        if (before.topologyVersion() != after.topologyVersion()
                || !before.retention().equals(after.retention())
                || !Objects.equals(before.expiredThrough(), after.expiredThrough())) {
            throw new UserException("Window source versions or retention changed during DETAIL read");
        }
    }
}

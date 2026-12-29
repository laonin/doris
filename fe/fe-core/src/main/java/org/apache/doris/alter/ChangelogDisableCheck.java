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

import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapChangelogTableWrapper;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.TableProperty;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.changelog.ChangelogUtils;
import org.apache.doris.cloud.catalog.CloudPartition;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.persist.ChangelogSwitchInfo;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.qe.QeProcessorImpl;
import org.apache.doris.transaction.ChangelogWritePlan.ActivityCheck;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TransactionState.LoadJobSourceType;
import org.apache.doris.transaction.TransactionStatus;
import org.apache.doris.tso.TSOTimestamp;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Read-only disable checks. A snapshot is not permission to stop recording.
 * Only a publisher ordered with both transactions and dependency changes can
 * consume a fresh check. Never hold the source table lock across catalog scans.
 */
public final class ChangelogDisableCheck {
    enum ExternalConsumers {
        UNKNOWN, ACTIVE, DETACHED
    }

    private static final class CatalogCheck {
        private final InternalCatalog catalog;
        private final Database sourceDb;
        private final long epoch;
        private final long drops;
        private final long consumerSequence;
        private final long readerVersion;

        CatalogCheck(Env env, Database db, long tableId) throws AnalysisException {
            consumerSequence = Database.getConsumerChangeSequence();
            readerVersion = QeProcessorImpl.getChangelogReaderVersion(tableId);
            sourceDb = db;
            epoch = env.getEpoch();
            catalog = env.getInternalCatalog();
            drops = catalog.getConsumerDbDropVersion();
            if (drops < 0) {
                throw new AnalysisException("Cannot verify changelog consumers during an unresolved database drop");
            }
        }

        void verify(Env env) throws AnalysisException {
            if (!env.isMaster() || !env.isReady() || epoch != env.getEpoch() || catalog != env.getInternalCatalog()
                    || drops != catalog.getConsumerDbDropVersion()) {
                throw new AnalysisException("Leader or consumer database changed during changelog disable");
            }
        }
    }

    private final CatalogCheck catalogCheck;
    private final long dbId;
    private final long tableId;
    private final long periodId;
    private final long periodStart;
    private final long topology;
    private final OlapTable sourceTable;
    private final long nextTableVersion;
    private final long baseIndexId;
    private final long companionId;
    private final int schemaVersion;
    private final long referenceTso;
    private final ChangelogConfig config;
    private final String expiredThrough;
    // These are local identity guards, never persisted or compared by mutable value.
    private final Map<Long, Partition> partitions = new HashMap<>();
    private final Map<Long, MaterializedIndex> bases = new HashMap<>();
    private final Map<Long, MaterializedIndex> companions = new HashMap<>();

    // The list is immutable, but restore can change a tablet ID on the same object.
    // Capture both identities so rebuilt, mutually consistent links cannot certify an old cut.
    private record Buckets(List<Tablet> tablets, long[] ids) {
        static Buckets capture(OlapTable table, MaterializedIndex index) throws AnalysisException {
            List<Tablet> tablets = index.getTablets();
            long[] ids = new long[tablets.size()];
            for (int i = 0; i < ids.length; i++) {
                checkScanAvailable(table, false);
                Tablet bucket = tablets.get(i);
                ids[i] = bucket.getId();
                if (index.getTablet(ids[i]) != bucket) {
                    throw new AnalysisException("Changelog tablet pairing disagrees with index " + index.getId());
                }
            }
            return new Buckets(tablets, ids);
        }

        boolean matches(MaterializedIndex index, int offset, Tablet current) {
            return tablets.get(offset) == current && ids[offset] == current.getId()
                    && index.getTablet(ids[offset]) == current;
        }
    }

    private final Map<Long, Buckets> baseBuckets = new HashMap<>();
    private final Map<Long, Buckets> companionBuckets = new HashMap<>();
    private final Map<Long, Long> versions = new HashMap<>();
    private final Map<Long, Long> lastCommits = new HashMap<>();
    // Empty companions can retain an older base TSO. Pin it locally without recording
    // a business event in the closed period or extending that period's retention.
    private final Map<Long, Long> emptyTimestamps = new HashMap<>();

    private ChangelogDisableCheck(long dbId, OlapTable table, long referenceTso, CatalogCheck catalogCheck,
            boolean replay) throws AnalysisException {
        this.catalogCheck = catalogCheck;
        this.dbId = dbId;
        tableId = table.getId();
        periodId = table.getChangelogPeriodId();
        periodStart = table.getChangelogPeriodStartTso();
        if (Config.isCloudMode() || table.getBaseIndexMeta() == null) {
            throw new AnalysisException("Cannot verify local changelog versions for table " + tableId);
        }
        // Retirement clears the installed activation. Do not archive a restored period
        // that disagrees with its original job or frozen cut, even if every partition is empty.
        if (table.conflictsWithChangelogActivation()) {
            throw new AnalysisException("Changelog period conflicts with installed activation for table " + tableId);
        }
        sourceTable = table;
        // In local mode this is the next business version assigned by DatabaseTransactionMgr.
        nextTableVersion = table.getNextVersion();
        baseIndexId = table.getBaseIndexId();
        topology = table.getPartitionTopologyVersion();
        schemaVersion = table.getBaseSchemaVersion();
        config = new ChangelogConfig(table.getChangelogConfig());
        this.referenceTso = referenceTso;
        if (baseIndexId <= 0 || nextTableVersion <= 1 || table.conflictsWithRetiredChangelog()
                || dbId <= 0 || tableId <= 0 || !config.isTtlEnabled() || config.getConfigVersion() < 0
                || referenceTso <= 0 || referenceTso > TSOTimestamp.MAX_REAL_TSO
                || periodId < 0 || periodStart < 0 || periodStart > referenceTso
                || (periodId == 0) != (periodStart == 0)) {
            throw new AnalysisException("Missing or invalid changelog period, TTL or leader timestamp");
        }
        if (table.getState() != OlapTable.OlapTableState.NORMAL || !table.getAllTempPartitions().isEmpty()) {
            throw new AnalysisException("Cannot verify changelog retention during a table change");
        }
        MaterializedIndexMeta meta = table.getChangelogIndexMeta();
        if (meta == null || !meta.isChangelogIndex() || meta.getIndexId() <= 0
                || meta.getIndexId() == table.getBaseIndexId()) {
            throw new AnalysisException("Cannot verify the changelog index for table " + tableId);
        }
        companionId = meta.getIndexId();
        expiredThrough = expirationBoundary(table);
        verifyRetention(table);
        // Extending retention cannot make an expired offset readable again. Use the
        // same persisted boundary on the leader and when checking the closed period on replay.
        long cutoff;
        try {
            cutoff = ChangelogUtils.retentionCutoff(table, referenceTso);
        } catch (RuntimeException invalid) {
            throw new AnalysisException("Cannot verify changelog expiration boundary for table " + tableId, invalid);
        }
        if (cutoff >= referenceTso) {
            throw new AnalysisException("Invalid changelog expiration boundary for table " + tableId);
        }
        for (Partition partition : table.getPartitions()) {
            // A partial scan cannot prove expiry. Journal replay must depend only on persisted state.
            checkScanAvailable(table, replay);
            long id = partition.getId();
            MaterializedIndex base = partition.getBaseIndex();
            if (partition instanceof CloudPartition || !matchesIndex(base, baseIndexId, false)) {
                throw new AnalysisException("Cannot verify local base index for partition " + id);
            }
            bases.put(id, base);
            long visible = partition.getVisibleVersion();
            if (id <= 0 || partition.getState() != Partition.PartitionState.NORMAL
                    || visible < Partition.PARTITION_INIT_VERSION || visible != partition.getCommittedVersion()
                    || versions.put(id, visible) != null) {
                throw new AnalysisException("Missing or unsettled changelog version for partition " + id);
            }
            MaterializedIndex companion = partition.getIndex(companionId);
            if (!matchesIndex(companion, companionId, true)) {
                throw new AnalysisException("Cannot verify the changelog index for partition " + id);
            }
            partitions.put(id, partition);
            companions.put(id, companion);
            // Only the original live preflight supplies the final comparison. Replay
            // and version-only snapshots need neither the extra memory nor the walk.
            if (catalogCheck != null) {
                baseBuckets.put(id, Buckets.capture(table, base));
                companionBuckets.put(id, Buckets.capture(table, companion));
            }
            Long latest = partition.getTso();
            boolean empty = partition.hasEmptyChangelogPeriod(periodId);
            if (!table.matchesChangelogActivationHistory(id, visible, latest, empty)) {
                throw new AnalysisException("Changelog history conflicts with activation for partition " + id);
            }
            // A version reset can reproduce version 1 with TSO -1. Only an explicit
            // empty companion from this period proves that no events have been written.
            if (empty) {
                if (latest == null || (latest != -1 && (latest <= 0 || latest >= periodStart))) {
                    throw new AnalysisException("Inconsistent empty changelog period for partition " + id);
                }
                emptyTimestamps.put(id, latest);
                continue;
            }
            if (latest == null || latest <= 0 || latest > referenceTso || latest < periodStart
                    || visible == Partition.PARTITION_INIT_VERSION) {
                throw new AnalysisException("Cannot verify last changelog commit for partition " + id);
            }
            if (latest > cutoff) {
                throw new AnalysisException("Changelog still retained for partition " + id
                        + " at TSO " + latest + " (inclusive expiration cutoff " + cutoff + ")");
            }
            lastCommits.put(id, latest);
        }
        checkScanAvailable(table, replay);
        if (versions.isEmpty()) {
            throw new AnalysisException("No partition versions available to verify changelog retention");
        }
    }

    // Restore can rekey an index in place before the old lookup key is removed.
    // Validate the object behind that key both at sampling and at the final lock.
    private static boolean matchesIndex(MaterializedIndex index, long id, boolean companion) {
        return index != null && index.getId() == id && index.isChangelog() == companion
                && index.getState() == MaterializedIndex.IndexState.NORMAL;
    }

    private static void checkScanAvailable(OlapTable table, boolean replay) throws AnalysisException {
        if (!replay && table.hasChangelogLockWaiters()) {
            throw new AnalysisException("Changelog retention scan deferred for a waiting writer");
        }
    }

    // Replay checks only deterministic source metadata at the journaled TSO. It cannot
    // grant permission for a live disable or infer detachment from a follower's catalog.
    public static boolean matchesReplay(OlapTable table, ChangelogSwitchInfo info) {
        ChangelogSwitchInfo.ClosedPeriod closed = info.getClosedPeriod();
        if (!table.isWriteLockHeldByCurrentThread() || closed == null || table.getId() != info.getTableId()
                || table.getBaseIndexId() != closed.getBaseIndexId() || !table.hasChangelog()
                || table.getChangelogPeriodStartTso() != closed.getStartTso()
                || !info.matchesSource(table.getChangelogPeriodId(), table.getBaseSchemaVersion(),
                        table.getChangelogConfig())) {
            return false;
        }
        try {
            ChangelogDisableCheck snapshot = new ChangelogDisableCheck(
                    info.getDbId(), table, closed.getEndTso(), null, true);
            return snapshot.nextTableVersion == closed.getNextTableVersion()
                    && snapshot.companionId == closed.getIndexId()
                    && snapshot.versions.equals(info.getPartitionVersions())
                    && snapshot.lastCommits.equals(closed.getLastCommits());
        } catch (AnalysisException inconsistent) {
            return false;
        }
    }

    static ChangelogDisableCheck inspect(long dbId, OlapTable table, long referenceTso) throws AnalysisException {
        return inspect(dbId, table, referenceTso, null);
    }

    private static ChangelogDisableCheck inspect(long dbId, OlapTable table, long referenceTso,
            CatalogCheck catalogCheck) throws AnalysisException {
        if (!table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
            throw new AnalysisException("Cannot inspect changelog during a table change");
        }
        try {
            return new ChangelogDisableCheck(dbId, table, referenceTso, catalogCheck, false);
        } finally {
            table.readUnlock();
        }
    }

    static void preflight(Env env, Database db, OlapTable table) throws UserException {
        prepareDisable(env, db, table);
    }

    static ChangelogDisableCheck prepareDisable(Env env, Database db, OlapTable table) throws UserException {
        // A reader can start and finish while the external detachment proof is in flight.
        CatalogCheck catalogCheck = new CatalogCheck(env, db, table.getId());
        return check(env, db, table, externalConsumers(env, db, table), catalogCheck);
    }

    // Preserve a positive observation even if the query finishes before the next scan.
    // An empty local query map cannot prove retirement of external checkpoints.
    static ExternalConsumers externalConsumers(Env env, Database db, OlapTable table) throws AnalysisException {
        return findLocalReader(table.getId()) == null ? ExternalConsumers.UNKNOWN : ExternalConsumers.ACTIVE;
    }

    static ChangelogDisableCheck check(Env env, Database db, OlapTable table, ExternalConsumers consumers)
            throws UserException {
        return check(env, db, table, consumers, new CatalogCheck(env, db, table.getId()));
    }

    private static ChangelogDisableCheck check(Env env, Database db, OlapTable table, ExternalConsumers consumers,
            CatalogCheck catalogCheck) throws UserException {
        verifyIdentity(env, db, table);
        ChangelogDisableCheck snapshot = inspect(db.getId(), table, leaderTso(env), catalogCheck);
        verifyTransactions(env, db.getId(), table.getId());
        ChangelogDependencies.checkInternal(db.getId(), table.getId(), env.getInternalCatalog().getDbs());
        verifyNoLocalReaders(table.getId());
        catalogCheck.verify(env);
        requireDetached(consumers);
        snapshot.verifyConsumerActivity();
        return snapshot;
    }

    private static long leaderTso(Env env) throws AnalysisException {
        try {
            // Never consult a remote clock under a table lock.
            return env.getTSOService().getTSO();
        } catch (RuntimeException e) {
            throw new AnalysisException("Cannot obtain a current changelog retention timestamp", e);
        }
    }

    // A restored JDBC reader can be active without a Table Stream or any output rows.
    // A local scan vetoes even a previous detachment observation. Its absence cannot
    // establish retirement of a checkpoint, or rule out a reader on another FE.
    private static void verifyNoLocalReaders(long tableId) throws AnalysisException {
        String reader = findLocalReader(tableId);
        if (reader != null) {
            throw new AnalysisException("Changelog reader " + reader + " still depends on table " + tableId);
        }
    }

    private static String findLocalReader(long tableId) throws AnalysisException {
        for (var query : QeProcessorImpl.INSTANCE.getQueryInfoMap().entrySet()) {
            try {
                var coordinator = query.getValue().getCoord();
                var context = coordinator == null ? null : coordinator.getCoordinatorContext();
                if (context == null || context.scanNodes == null) {
                    throw new AnalysisException("Cannot verify changelog reads for query " + query.getKey());
                }
                for (var node : context.scanNodes) {
                    if (node == null) {
                        throw new AnalysisException("Cannot verify changelog reads for query " + query.getKey());
                    }
                    if (!(node instanceof OlapScanNode scan)) {
                        continue;
                    }
                    OlapTable source = scan.getOlapTable();
                    if (source == null) {
                        throw new AnalysisException("Cannot verify changelog reads for query " + query.getKey());
                    }
                    // Match the planner's read flag even when the tuple still names the base
                    // table. A selected companion index or INCR parameters also consume the log.
                    if (source.getId() == tableId
                            && (source instanceof OlapChangelogTableWrapper
                                    || source instanceof OlapChangelogTableWrapper.RecordingSnapshot
                                    || scan.isReadChangelog())) {
                        return query.getKey();
                    }
                }
                // A released plan no longer names the original table. A slot match
                // can also be a collision, so report uncertainty rather than activity.
                if (query.getValue().mayHaveReadChangelog(tableId)) {
                    throw new AnalysisException("Cannot verify changelog reads for query " + query.getKey());
                }
            } catch (RuntimeException unavailable) {
                // The reader may predate this preflight. Its registration sequence
                // alone cannot rule out a dependency when the plan is unavailable.
                throw new AnalysisException("Cannot verify changelog reads for query " + query.getKey(),
                        unavailable);
            }
        }
        return null;
    }

    private static void requireDetached(ExternalConsumers consumers) throws AnalysisException {
        if (consumers == ExternalConsumers.ACTIVE) {
            throw new AnalysisException("An external consumer still depends on the changelog");
        }
        if (consumers != ExternalConsumers.DETACHED) {
            throw new AnalysisException("Cannot verify that external changelog consumers have detached"
                    + " and retired their restorable checkpoints");
        }
    }

    private static void verifyIdentity(Env env, Database db, OlapTable table) throws AnalysisException {
        if (!env.isMaster() || !env.isReady() || env.getInternalCatalog().getDbNullable(db.getId()) != db
                || db.isDropped() || db.getTableNullable(table.getId()) != table) {
            throw new AnalysisException("Cannot verify the leader or changelog table identity");
        }
    }

    private static void verifyTransactions(Env env, long dbId, long tableId) throws UserException {
        // An empty table filter includes the entire database in DatabaseTransactionMgr.
        // Include transactions that started after preflight, without allocating an ID.
        List<TransactionState> running = env.getGlobalTransactionMgr()
                .getUnFinishedPreviousLoad(Long.MAX_VALUE, dbId, List.of());
        if (running == null || running.stream().anyMatch(txn -> mayWrite(txn, tableId))) {
            throw new AnalysisException("Cannot disable changelog with pending transactions");
        }
    }

    private static boolean mayWrite(TransactionState txn, long tableId) {
        if (txn == null) {
            return true;
        }
        TransactionStatus status = txn.getTransactionStatus();
        LoadJobSourceType source = txn.getSourceType();
        if (status == null || status == TransactionStatus.UNKNOWN || source == null) {
            return true;
        }
        // TransactionEntry can append tables and multi-table Stream Load can
        // replace the list at commit. Do not inspect a still mutable list.
        if ((status == TransactionStatus.PREPARE || status == TransactionStatus.PRECOMMITTED)
                && (source == LoadJobSourceType.INSERT_STREAMING || source == LoadJobSourceType.BACKEND_STREAMING)) {
            return true;
        }
        if (txn.hasSubTransactionsOrWriteSchema(tableId)) {
            return true;
        }
        List<Long> tables = txn.getTableIdList();
        return tables == null || tables.isEmpty()
                || tables.stream().anyMatch(id -> id == null || id <= 0 || id == tableId);
    }

    // The existing diagnostic API never yields a decision, even for a simulated DETACHED.
    void recheck(Env env, Database db, OlapTable table, ExternalConsumers consumers) throws UserException {
        recheck(env, db, table, consumers, null);
    }

    // These observations are local to the leader. Retain them across journal encoding:
    // starting a second independent scan would miss a completed write or a transient registration.
    public final class Boundary {
        private final Env env;
        private final ChangelogSwitchInfo job;
        private final long endTso;
        private final long intentEpoch;
        private final ActivityCheck activity;
        private final ChangelogDependencies.Registrations registrations;

        private Boundary(Env env, ChangelogSwitchInfo job, long endTso, long intentEpoch,
                ActivityCheck activity, ChangelogDependencies.Registrations registrations) {
            this.env = env;
            this.job = job;
            this.endTso = endTso;
            this.intentEpoch = intentEpoch;
            this.activity = activity;
            this.registrations = registrations;
        }

        public long startTso() {
            return periodStart;
        }

        public long endTso() {
            return endTso;
        }

        public long baseIndexId() {
            return baseIndexId;
        }

        public long companionId() {
            return companionId;
        }

        public long nextTableVersion() {
            return nextTableVersion;
        }

        public Map<Long, Long> lastCommits() {
            return Map.copyOf(lastCommits);
        }

        // This never reserves a log slot. A future publisher still needs ordering with
        // transaction admission, policy updates and dependency changes at enqueue.
        public void verifyAfterSerialization() throws UserException {
            Database db = catalogCheck.sourceDb;
            if (sourceTable.isWriteLockHeldByCurrentThread() || db.isWriteLockHeldByCurrentThread()) {
                throw new AnalysisException("Cannot verify changelog disable under catalog or table write locks");
            }
            catalogCheck.verify(env);
            verifyIdentity(env, db, sourceTable);
            verifySourceAt(sourceTable, job, endTso);
            registrations.verify(catalogCheck.catalog.getDbs());
            ChangelogDependencies.checkInternal(dbId, tableId, catalogCheck.catalog.getDbs());
            verifyTransactions(env, dbId, tableId);
            long now = leaderTso(env);
            if (now <= endTso || now > TSOTimestamp.MAX_REAL_TSO
                    || job.expiredAt(TSOTimestamp.extractPhysicalTime(now))) {
                throw new AnalysisException("Stale changelog disable boundary after serialization");
            }
            requireDetached(externalConsumers(env, db, sourceTable));
            verifyTransactions(env, dbId, tableId);
            verifyIdentity(env, db, sourceTable);
            registrations.verify(catalogCheck.catalog.getDbs());
            catalogCheck.verify(env);
            // Reuse the encoded cutoff. Elapsed time must never make a stale decision admissible.
            verifyFinalState(env, job, endTso, intentEpoch, activity, registrations);
        }
    }

    // Only ChangelogDisableDecision consumes this snapshot. Its caller must order the decision
    // with commits and registrations. A returned boundary is not a reservation or a journal write.
    public Boundary recheckForCommit(Env env, Database db, OlapTable table, ChangelogSwitchInfo job)
            throws UserException {
        if (job == null || table.isWriteLockHeldByCurrentThread() || db.isWriteLockHeldByCurrentThread()) {
            throw new AnalysisException("Expected a disable preparation outside catalog and table write locks");
        }
        return recheck(env, db, table, null, job);
    }

    private Boundary recheck(Env env, Database db, OlapTable table, ExternalConsumers diagnostic,
            ChangelogSwitchInfo job) throws UserException {
        if (catalogCheck == null || catalogCheck.sourceDb != db) {
            throw new AnalysisException("Missing changelog dependency preflight");
        }
        catalogCheck.verify(env);
        long intentEpoch = table.getChangelogPlanEpoch();
        // A group send can finish during the first external check, before a transaction is registered.
        // Keep the same activity sample from before that check through journal encoding.
        ActivityCheck activity = new ActivityCheck(env.getGlobalTransactionMgr(), dbId);
        ExternalConsumers consumers = job == null ? diagnostic : externalConsumers(env, db, table);
        ChangelogDependencies.Registrations registrations =
                new ChangelogDependencies.Registrations(env.getInternalCatalog().getDbs());
        ChangelogDisableCheck current = check(env, db, table, consumers);
        verifyUnchanged(current);
        // Catalog enumeration is intentionally unlocked. Re-read after the scan
        // using the same cutoff so elapsed time cannot validate a changed source.
        verifyTransactions(env, dbId, tableId);
        // A stream can be registered during the transaction scan. Neither scan
        // substitutes for ordering the actual publication with registrations.
        ChangelogDependencies.checkInternal(dbId, tableId, env.getInternalCatalog().getDbs());
        verifyTransactions(env, dbId, tableId);
        registrations.verify(env.getInternalCatalog().getDbs());
        // The close TSO must fall inside the activity and registration observations.
        // The second external read and the clock must run outside the source lock.
        long endTso = current.referenceTso;
        if (job != null) {
            endTso = leaderTso(env);
            if (endTso <= current.referenceTso || endTso <= periodStart) {
                throw new AnalysisException("Missing advancing changelog disable boundary");
            }
            requireDetached(externalConsumers(env, db, table));
            verifyTransactions(env, dbId, tableId);
        }
        // Bracket the same source snapshot with registration generations. An earlier
        // database can register a Stream while a later database is being verified.
        verifySourceAt(table, job, endTso);
        verifyIdentity(env, db, table);
        catalogCheck.verify(env);
        registrations.verify(env.getInternalCatalog().getDbs());
        catalogCheck.verify(env);
        verifyFinalState(env, job, endTso, intentEpoch, activity, registrations);
        return job == null ? null : new Boundary(env, job, endTso, intentEpoch, activity, registrations);
    }

    private void verifyFinalState(Env env, ChangelogSwitchInfo job, long endTso, long intentEpoch,
            ActivityCheck activity, ChangelogDependencies.Registrations registrations) throws AnalysisException {
        // Never walk the catalog while holding the source lock.
        registrations.verify(catalogCheck.catalog.getDbs());
        verifyNoLocalReaders(tableId);
        // Sample the whole source after the final catalog walk, using the original
        // cutoff. Even a version that already expired can invalidate the encoded cut.
        verifySourceAt(sourceTable, job, endTso);
        if (!sourceTable.tryReadLock(0, TimeUnit.MILLISECONDS)) {
            throw new AnalysisException("Cannot verify final changelog retention for table " + tableId);
        }
        try {
            // A staged TTL extension can finish during the registration walk without
            // advancing the config generation, plan epoch or transaction activity.
            verifyRetention(sourceTable);
            // The full snapshot was unlocked for comparison. A table version advance
            // in that interval invalidates the encoded cut even with unchanged TTL.
            if (sourceTable.getNextVersion() != nextTableVersion) {
                throw new AnalysisException("Changelog table version changed during disable for table " + tableId);
            }
            // ADD PARTITION can publish after the scan without advancing the table version.
            // Temporary partitions are excluded from the formal topology counter.
            if (sourceTable.getPartitionTopologyVersion() != topology || sourceTable.existTempPartitions()) {
                throw new AnalysisException("Changelog partition set changed during disable for table " + tableId);
            }
            if (job != null) {
                verifyFinalPartitionHistory();
            }
            if (job != null && sourceTable.getChangelogPlanEpoch() != intentEpoch) {
                throw new AnalysisException("Changelog preparation changed during disable");
            }
            if (!activity.unchanged(env.getGlobalTransactionMgr())) {
                throw new AnalysisException("Cannot verify stable transaction activity during changelog disable");
            }
            // DROP DATABASE marks the catalog before unregistering its first consumer.
            // Recheck the original leader and drop marker after the last activity read.
            // This only reads local state and does not enumerate the catalog under the lock.
            catalogCheck.verify(env);
            // Keep the verified TTL stable through the final local counters. A staged
            // extension can otherwise publish while the reader version is sampled.
            verifyConsumerActivity();
            // A group dispatch can start and finish during either counter read.
            if (!activity.noNewStarts()) {
                throw new AnalysisException("Cannot verify stable transaction activity during changelog disable");
            }
        } finally {
            sourceTable.readUnlock();
        }
    }

    // A partition restore or version reset can leave the table version and topology
    // unchanged between the last scan and the final read lock. Reuse the captured
    // identities and cutoff. Yield the lock as soon as a writer queues.
    private void verifyFinalPartitionHistory() throws AnalysisException {
        // A restored bucket can keep its version and index object but lose a link.
        // Replay requires all buckets to be paired once any link exists. Preserve
        // images from before pairing only when every tablet lacks both links.
        Set<Long> tabletIds = new HashSet<>();
        boolean paired = sourceTable.requiresChangelogTabletLinks();
        boolean unpaired = false;
        for (var entry : partitions.entrySet()) {
            checkScanAvailable(sourceTable, false);
            long id = entry.getKey();
            Partition partition = entry.getValue();
            long expected = versions.get(id);
            Long last = lastCommits.get(id);
            Long expectedTso = last == null ? emptyTimestamps.get(id) : last;
            if (sourceTable.getPartition(id) != partition || partition.getId() != id
                    || partition.getState() != Partition.PartitionState.NORMAL
                    || partition.getBaseIndex() != bases.get(id) || !matchesIndex(bases.get(id), baseIndexId, false)
                    || partition.getIndex(companionId) != companions.get(id)
                    || !matchesIndex(companions.get(id), companionId, true)
                    || partition.getVisibleVersion() != expected || partition.getCommittedVersion() != expected
                    || partition.hasEmptyChangelogPeriod(periodId) != (last == null)
                    || expectedTso == null || !expectedTso.equals(partition.getTso())
                    || !sourceTable.matchesChangelogActivationHistory(id, expected, last, last == null)) {
                throw new AnalysisException("Changelog partition history changed during disable for partition " + id);
            }
            var baseIndex = bases.get(id);
            var companionIndex = companions.get(id);
            var left = baseIndex.getTablets();
            var right = companionIndex.getTablets();
            var previousLeft = baseBuckets.get(id);
            var previousRight = companionBuckets.get(id);
            if (left.size() != previousLeft.ids().length || right.size() != previousRight.ids().length) {
                throw new AnalysisException("Changelog tablet pairing changed in partition " + id);
            }
            for (int i = 0; i < Math.max(left.size(), right.size()); i++) {
                checkScanAvailable(sourceTable, false);
                var base = i < left.size() ? left.get(i) : null;
                var companion = i < right.size() ? right.get(i) : null;
                if ((base != null && !previousLeft.matches(baseIndex, i, base))
                        || (companion != null && !previousRight.matches(companionIndex, i, companion))) {
                    throw new AnalysisException("Changelog tablet pairing changed in partition " + id);
                }
                if ((base == null || (!base.hasChangelogTabletId() && !base.hasChangelogBaseTabletId()))
                        && (companion == null || (!companion.hasChangelogBaseTabletId()
                                && !companion.hasChangelogTabletId()))) {
                    unpaired = true;
                } else {
                    paired = true;
                    if (base == null || companion == null || base.getId() <= 0 || companion.getId() <= 0
                            || !tabletIds.add(base.getId()) || !tabletIds.add(companion.getId())
                            || base.hasChangelogBaseTabletId() || companion.hasChangelogTabletId()
                            || !base.hasChangelogTabletId() || base.getChangelogTabletId() != companion.getId()
                            || !companion.hasChangelogBaseTabletId()
                            || companion.getChangelogBaseTabletId() != base.getId()) {
                        throw new AnalysisException("Changelog tablet pairing changed in partition " + id);
                    }
                }
                if (paired && unpaired) {
                    throw new AnalysisException("Incomplete changelog tablet pairing for table " + tableId);
                }
            }
        }
        checkScanAvailable(sourceTable, false);
    }

    // Compare with the original preflight even after encoding. A completed reader is
    // absent from both query snapshots and cannot establish checkpoint retirement.
    private void verifyConsumerActivity() throws AnalysisException {
        if (!QeProcessorImpl.unchangedChangelogReaders(tableId, catalogCheck.readerVersion)) {
            throw new AnalysisException("Changelog reader activity changed during disable for table " + tableId);
        }
        // Keep the same sequence across scans. Replay can enable and disable IVM on
        // an existing view without changing the DB registration or final MV generation.
        if (catalogCheck.consumerSequence != Database.getConsumerChangeSequence()) {
            throw new AnalysisException("Consumer registration changed or IVM relation updated during disable");
        }
    }

    private void verifySourceAt(OlapTable table, ChangelogSwitchInfo job, long endTso)
            throws AnalysisException {
        // Compare only the two frozen maps here. The live intent and every current
        // partition are still checked together under the source lock below.
        if (job != null && !versions.equals(job.getPartitionVersions())) {
            throw new AnalysisException("Missing or stale changelog disable preparation for table " + tableId);
        }
        if (!table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
            throw new AnalysisException("Cannot verify final changelog retention for table " + tableId);
        }
        ChangelogDisableCheck snapshot;
        try {
            verifyRetention(table);
            if (job != null) {
                verifyIntent(table, job, endTso);
            }
            snapshot = new ChangelogDisableCheck(dbId, table, endTso, null, false);
        } finally {
            table.readUnlock();
        }
        verifyUnchanged(snapshot);
    }

    private void verifyIntent(OlapTable table, ChangelogSwitchInfo job, long endTso) throws AnalysisException {
        if (table.isDropped || table.hasPendingChangelogIntent() || table.getChangelogSwitchIntent() != job
                || job.getState() != ChangelogSwitchInfo.State.PREPARING || job.getPlacement() != null
                || job.getDbId() != dbId || job.getTableId() != tableId || job.getJobId() <= periodId
                || job.getTargetPeriodId() != 0 || !job.matchesSource(periodId, schemaVersion, config)
                || job.expiredAt(TSOTimestamp.extractPhysicalTime(endTso))
                || table.isTemporary() || table.isLegacyChangelog() || table.getIndexNameById(companionId) == null) {
            throw new AnalysisException("Missing or stale changelog disable preparation for table " + tableId);
        }
    }

    private String expirationBoundary(OlapTable table) {
        var property = periodId == 0 ? null : table.getTableProperty();
        return property == null ? null : property.getProperties().get(TableProperty.CHANGELOG_EXPIRED_THROUGH);
    }

    private void verifyRetention(OlapTable table) throws AnalysisException {
        if (!Objects.equals(expiredThrough, expirationBoundary(table))) {
            throw new AnalysisException("Changelog expiration boundary changed during disable for table " + tableId);
        }
        if (!config.equals(table.getChangelogConfig())) {
            throw new AnalysisException("Changelog retention changed during disable for table " + tableId);
        }
        if (periodId > 0) {
            // A restored default cannot prove that an explicitly longer policy expired.
            var property = table.getTableProperty();
            String stored = property == null ? null
                    : property.getProperties().get(PropertyAnalyzer.PROPERTIES_CHANGELOG_TTL_SECONDS);
            try {
                if (stored == null || Long.parseLong(stored) != config.getTtlSeconds()) {
                    throw new AnalysisException("Cannot verify stored changelog retention for table " + tableId);
                }
            } catch (NumberFormatException invalid) {
                throw new AnalysisException("Invalid stored changelog retention for table " + tableId);
            }
        }
    }

    private void verifyUnchanged(ChangelogDisableCheck current) throws AnalysisException {
        if (dbId != current.dbId || tableId != current.tableId || periodId != current.periodId
                || periodStart != current.periodStart || topology != current.topology
                || sourceTable != current.sourceTable || nextTableVersion != current.nextTableVersion
                || baseIndexId != current.baseIndexId || companionId != current.companionId
                || schemaVersion != current.schemaVersion || !config.equals(current.config)
                || !Objects.equals(expiredThrough, current.expiredThrough)
                || current.referenceTso < referenceTso || !versions.equals(current.versions)
                || !lastCommits.equals(current.lastCommits) || !emptyTimestamps.equals(current.emptyTimestamps)
                || versions.keySet().stream().anyMatch(id -> partitions.get(id) != current.partitions.get(id)
                        || bases.get(id) != current.bases.get(id)
                        || companions.get(id) != current.companions.get(id))) {
            throw new AnalysisException("Changelog state changed since preflight, recheck required");
        }
    }
}

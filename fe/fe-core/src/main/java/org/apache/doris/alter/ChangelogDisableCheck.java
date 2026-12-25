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
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.UserException;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.persist.ChangelogSwitchInfo;
import org.apache.doris.transaction.ChangelogWritePlan.ActivityCheck;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TransactionState.LoadJobSourceType;
import org.apache.doris.transaction.TransactionStatus;
import org.apache.doris.tso.TSOTimestamp;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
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
        private final long epoch;
        private final long drops;

        CatalogCheck(Env env) throws AnalysisException {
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
    private final long companionId;
    private final int schemaVersion;
    private final long referenceTso;
    private final ChangelogConfig config;
    // These are local identity guards, never persisted or compared by mutable value.
    private final Map<Long, Partition> partitions = new HashMap<>();
    private final Map<Long, MaterializedIndex> companions = new HashMap<>();
    private final Map<Long, Long> versions = new HashMap<>();
    private final Map<Long, Long> lastCommits = new HashMap<>();

    private ChangelogDisableCheck(long dbId, OlapTable table, long referenceTso, CatalogCheck catalogCheck)
            throws AnalysisException {
        this.catalogCheck = catalogCheck;
        this.dbId = dbId;
        tableId = table.getId();
        periodId = table.getChangelogPeriodId();
        periodStart = table.getChangelogPeriodStartTso();
        topology = table.getPartitionTopologyVersion();
        schemaVersion = table.getBaseSchemaVersion();
        config = new ChangelogConfig(table.getChangelogConfig());
        this.referenceTso = referenceTso;
        if (dbId <= 0 || tableId <= 0 || !config.isTtlEnabled() || config.getConfigVersion() < 0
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
        long cutoff = TSOTimestamp.calculateCutoff(referenceTso, config.getTtlSeconds());
        for (Partition partition : table.getPartitions()) {
            long id = partition.getId();
            long visible = partition.getVisibleVersion();
            if (id <= 0 || partition.getState() != Partition.PartitionState.NORMAL
                    || visible < Partition.PARTITION_INIT_VERSION || visible != partition.getCommittedVersion()
                    || versions.put(id, visible) != null) {
                throw new AnalysisException("Missing or unsettled changelog version for partition " + id);
            }
            MaterializedIndex companion = partition.getIndex(companionId);
            if (companion == null || !companion.isChangelog() || companion.getId() != companionId
                    || companion.getState() != MaterializedIndex.IndexState.NORMAL) {
                throw new AnalysisException("Cannot verify the changelog index for partition " + id);
            }
            partitions.put(id, partition);
            companions.put(id, companion);
            Long latest = partition.getTso();
            // A version reset can reproduce version 1 with TSO -1. Only an explicit
            // empty companion from this period proves that no events have been written.
            if (partition.hasEmptyChangelogPeriod(periodId)) {
                if (latest == null || (latest != -1 && (latest <= 0 || latest >= periodStart))) {
                    throw new AnalysisException("Inconsistent empty changelog period for partition " + id);
                }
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
        if (versions.isEmpty()) {
            throw new AnalysisException("No partition versions available to verify changelog retention");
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
            ChangelogDisableCheck snapshot = new ChangelogDisableCheck(info.getDbId(), table, closed.getEndTso(), null);
            return snapshot.companionId == closed.getIndexId()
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
        table.readLock();
        try {
            return new ChangelogDisableCheck(dbId, table, referenceTso, catalogCheck);
        } finally {
            table.readUnlock();
        }
    }

    static void preflight(Env env, Database db, OlapTable table) throws UserException {
        // Doris has no complete registry of external readers. An empty list of
        // Table Streams cannot establish that a Flink checkpoint was retired.
        check(env, db, table, ExternalConsumers.UNKNOWN);
    }

    static ChangelogDisableCheck check(Env env, Database db, OlapTable table, ExternalConsumers consumers)
            throws UserException {
        CatalogCheck catalogCheck = new CatalogCheck(env);
        verifyIdentity(env, db, table);
        long referenceTso;
        try {
            // Allocate on the leader, outside the table lock. A cached clock may be uncalibrated.
            referenceTso = env.getTSOService().getTSO();
        } catch (RuntimeException e) {
            throw new AnalysisException("Cannot obtain a current changelog retention timestamp", e);
        }
        ChangelogDisableCheck snapshot = inspect(db.getId(), table, referenceTso, catalogCheck);
        verifyTransactions(env, db.getId(), table.getId());
        ChangelogDependencies.checkInternal(db.getId(), table.getId(), env.getInternalCatalog().getDbs());
        catalogCheck.verify(env);
        if (consumers == ExternalConsumers.ACTIVE) {
            throw new AnalysisException("An external consumer still depends on the changelog");
        }
        if (consumers != ExternalConsumers.DETACHED) {
            throw new AnalysisException("Cannot verify that external changelog consumers have detached");
        }
        return snapshot;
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

    // Re-read rather than relying on the preflight's TTL or dependency snapshot.
    // The caller must already serialize the decision with commits and registrations.
    void recheck(Env env, Database db, OlapTable table, ExternalConsumers consumers) throws UserException {
        if (catalogCheck == null) {
            throw new AnalysisException("Missing changelog dependency preflight");
        }
        catalogCheck.verify(env);
        ActivityCheck activity = new ActivityCheck(env.getGlobalTransactionMgr(), dbId);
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
        // A partition can advance during registration checks. Sample it together with
        // the full TTL policy (an extension can publish twice at the same generation).
        ChangelogDisableCheck last;
        if (!table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
            throw new AnalysisException("Cannot verify final changelog retention for table " + tableId);
        }
        try {
            verifyRetention(table);
            last = new ChangelogDisableCheck(dbId, table, current.referenceTso, null);
        } finally {
            table.readUnlock();
        }
        verifyUnchanged(last);
        verifyIdentity(env, db, table);
        catalogCheck.verify(env);
        // Use the locked partition snapshot as the common observation point. An earlier
        // database can register a Stream while a later database is being verified. Reuse
        // the original generations on both sides of the snapshot, including for a
        // create followed by a drop. Never acquire a database or MV lock under the table.
        registrations.verify(env.getInternalCatalog().getDbs());
        catalogCheck.verify(env);
        // A TTL-only publication need not advance the transaction counter.
        if (!table.tryReadLock(0, TimeUnit.MILLISECONDS)) {
            throw new AnalysisException("Cannot verify final changelog retention for table " + tableId);
        }
        try {
            verifyRetention(table);
        } finally {
            table.readUnlock();
        }
        // A writer can join after the last transaction scan, even without a visible version.
        // Close the observation interval only after all table and catalog reads.
        if (!activity.unchanged(env.getGlobalTransactionMgr())) {
            throw new AnalysisException("Cannot verify stable transaction activity during changelog disable");
        }
    }

    private void verifyRetention(OlapTable table) throws AnalysisException {
        if (!config.equals(table.getChangelogConfig())) {
            throw new AnalysisException("Changelog retention changed during disable for table " + tableId);
        }
    }

    private void verifyUnchanged(ChangelogDisableCheck current) throws AnalysisException {
        if (dbId != current.dbId || tableId != current.tableId || periodId != current.periodId
                || periodStart != current.periodStart || topology != current.topology
                || companionId != current.companionId
                || schemaVersion != current.schemaVersion || !config.equals(current.config)
                || current.referenceTso < referenceTso || !versions.equals(current.versions)
                || !lastCommits.equals(current.lastCommits)
                || versions.keySet().stream().anyMatch(id -> partitions.get(id) != current.partitions.get(id)
                        || companions.get(id) != current.companions.get(id))) {
            throw new AnalysisException("Changelog state changed since preflight, recheck required");
        }
    }
}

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

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.catalog.stream.TableStreamBaseTableInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mtmv.MTMVRefreshEnum.MTMVState;
import org.apache.doris.mtmv.MTMVRelation;

import java.util.Collection;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Set;

/** Internal consumers that must be detached before disabling a table's changelog. */
final class ChangelogDependencies {
    private ChangelogDependencies() {
    }

    // A Stream in another database can be registered after that database has been scanned.
    // Compare database instances, not just names or IDs, across both unlocked inspections.
    static final class Registrations {
        private final Map<Database, Long> versions = new IdentityHashMap<>();
        private final Map<MTMV, Long> relations = new IdentityHashMap<>();

        Registrations(Collection<Database> databases) throws AnalysisException {
            if (databases == null) {
                throw new AnalysisException("Cannot inspect changelog consumer registrations");
            }
            for (Database db : databases) {
                if (db == null || db.isDropped()) {
                    throw new AnalysisException("Cannot inspect consumer registrations in a missing database");
                }
                long version = db.getConsumerRegistrationVersion();
                if (version < 0 || versions.put(db, version) != null) {
                    throw new AnalysisException("Unstable consumer registration in database " + db.getFullName());
                }
                // Refreshing an existing IVM does not register a new table. Observe it before
                // either dependency scan, without retaining an MV lock across catalog calls.
                for (Table table : db.getTables()) {
                    if (table instanceof MTMV) {
                        MTMV mv = (MTMV) table;
                        long generation = mv.getChangelogRelationVersion();
                        if (relations.put(mv, generation) != null) {
                            throw new AnalysisException("Cannot verify IVM relation for view " + mv.getId());
                        }
                    }
                }
            }
        }

        void verify(Collection<Database> databases) throws AnalysisException {
            long changes = Database.getConsumerChangeSequence();
            if (databases == null || databases.size() != versions.size()) {
                throw new AnalysisException("Database membership changed during changelog disable");
            }
            Map<Database, Long> remaining = new IdentityHashMap<>(versions);
            for (Database db : databases) {
                Long version = remaining.remove(db);
                if (version == null || db.isDropped() || version != db.getConsumerRegistrationVersion()) {
                    throw new AnalysisException("Consumer registration changed during changelog disable");
                }
            }
            for (Map.Entry<MTMV, Long> entry : relations.entrySet()) {
                MTMV mv = entry.getKey();
                if (mv.isDropped || mv.getChangelogRelationVersion() != entry.getValue()) {
                    throw new AnalysisException("IVM relation changed or unavailable for view " + mv.getId());
                }
            }
            // Reading a later DB or view may overlap a mutation in an earlier one.
            // Another walk of the same maps would only move that race.
            if (changes != Database.getConsumerChangeSequence()) {
                throw new AnalysisException(
                        "Consumer registration changed or IVM relation updated during verification");
            }
        }
    }

    // Scan all internal databases afresh. The caller must repeat this check at the disable boundary
    // under the ordering used for dependency creation, since these snapshots are per database.
    static void checkInternal(long dbId, long tableId, Collection<Database> databases) throws AnalysisException {
        if (databases == null) {
            throw new AnalysisException("Cannot verify changelog dependencies without the internal catalog");
        }
        // getTables() copies each database independently. A CREATE can finish
        // after that copy and release its write lock before we check the lock.
        long changes = Database.getConsumerChangeSequence();
        Map<String, Database> databasesByName = new HashMap<>();
        for (Database db : databases) {
            if (db == null || db.isDropped()) {
                throw new AnalysisException("Cannot verify changelog dependencies with a missing database");
            }
            // A writer already active at the first sequence sample may have
            // advanced it before publishing the new table in the map.
            verifyDatabaseIdle(db);
            if (databasesByName.put(db.getFullName(), db) != null) {
                throw new AnalysisException("Ambiguous internal database " + db.getFullName());
            }
        }
        boolean foundTarget = false;
        for (Database db : databasesByName.values()) {
            for (Table table : db.getTables()) {
                if (db.getId() == dbId && table.getId() == tableId) {
                    foundTarget = true;
                }
                if (table instanceof OlapTableStream) {
                    checkStream(dbId, tableId, db, (OlapTableStream) table);
                } else if (table instanceof MTMV mv) {
                    // Replay can advance the consumer sequence before publishing IVM mode.
                    // Only a stable non-IVM observation (-1) lets us skip the relation.
                    if (mv.getChangelogRelationVersion() >= 0) {
                        checkIvm(dbId, tableId, db, mv, databasesByName);
                    }
                }
            }
            // Sample after reading the map: a DROP can remove a Stream during enumeration.
            verifyDatabaseIdle(db);
        }
        if (changes != Database.getConsumerChangeSequence()) {
            throw new AnalysisException("Consumer registration changed or IVM relation updated during dependency scan");
        }
        if (!foundTarget) {
            throw new AnalysisException("Cannot verify changelog dependencies for missing table "
                    + dbId + "." + tableId);
        }
    }

    private static void verifyDatabaseIdle(Database db) throws AnalysisException {
        if (db.isWriteLocked()) {
            throw new AnalysisException("Cannot verify changelog dependencies during a database write in "
                    + db.getFullName());
        }
    }

    private static void checkStream(long dbId, long tableId, Database db, OlapTableStream stream)
            throws AnalysisException {
        String consumer = "Table Stream " + db.getFullName() + "." + stream.getName()
                + " (id " + stream.getId() + ")";
        TableStreamBaseTableInfo base = stream.getBaseTableInfo();
        if (base == null) {
            throw new AnalysisException("Cannot verify base table for " + consumer);
        }
        if (base.isInternalTable()) {
            checkBase(dbId, tableId, base.getDbId(), base.getTableId(), consumer);
        }
    }

    @SuppressWarnings("deprecation")
    private static void checkIvm(long dbId, long tableId, Database db, MTMV mv, Map<String, Database> databasesByName)
            throws AnalysisException {
        String consumer = "incremental materialized view (IVM) " + db.getFullName() + "." + mv.getName()
                + " (id " + mv.getId() + ")";
        MTMVRelation relation = mv.getRelation();
        Set<BaseTableInfo> bases = relation == null ? null : relation.getBaseTables();
        if (bases == null || bases.isEmpty()) {
            throw new AnalysisException("Cannot verify base table relation for " + consumer);
        }
        // Refresh can use the direct or view-expanded relation. Inspect all recorded
        // identities independently, including stale entries that compare equal by name.
        checkIvmBases(dbId, tableId, consumer, bases, databasesByName);
        Set<BaseTableInfo> direct = relation.getBaseTablesOneLevel();
        if (direct != null && direct != bases) {
            checkIvmBases(dbId, tableId, consumer, direct, databasesByName);
        }
        Set<BaseTableInfo> expanded = relation.getBaseTablesOneLevelAndFromView();
        if (expanded != null && expanded != direct && expanded != bases) {
            checkIvmBases(dbId, tableId, consumer, expanded, databasesByName);
        }
        // ALTER VIEW invalidates the expansion without replacing the stored relation.
        // A new registration snapshot can already include that invalidation.
        Set<BaseTableInfo> views = relation.getBaseViews();
        Set<BaseTableInfo> directViews = relation.getBaseViewsOneLevel();
        if ((views != null && !views.isEmpty()) || (directViews != null && !directViews.isEmpty())) {
            var status = mv.getStatus();
            MTMVState state = status == null ? null : status.getState();
            if (state != MTMVState.INIT && state != MTMVState.NORMAL) {
                throw new AnalysisException("Cannot verify base view expansion for " + consumer);
            }
            if (views != null) {
                checkIvmBases(dbId, tableId, consumer, views, databasesByName);
            }
            if (directViews != null && directViews != views) {
                checkIvmBases(dbId, tableId, consumer, directViews, databasesByName);
            }
        }
    }

    private static void checkIvmBases(long dbId, long tableId, String consumer, Set<BaseTableInfo> bases,
            Map<String, Database> databasesByName) throws AnalysisException {
        for (BaseTableInfo base : bases) {
            if (base == null) {
                throw new AnalysisException("Cannot verify base table for " + consumer);
            }
            if (!base.isInternalTable()) {
                continue;
            }
            checkBase(dbId, tableId, base.getDbId(), base.getTableId(), consumer);
            // MTMVUtil.getTable resolves named bases by name on refresh. A replacement can
            // therefore consume the changelog before the stored relation has been refreshed.
            if (base.getCtlName() == null || base.getCtlName().isEmpty()) {
                continue;
            }
            Database currentDb = databasesByName.get(base.getDbName());
            if (base.getCtlId() != InternalCatalog.INTERNAL_CATALOG_ID || !base.isValid()
                    || currentDb == null || currentDb.getId() != base.getDbId()) {
                throw new AnalysisException("Cannot verify base database " + base.getDbName() + " for " + consumer);
            }
            Table current = currentDb.getTableNullable(base.getTableName());
            if (current == null || current.isTemporary() || current.getId() != base.getTableId()
                    || currentDb.getTableNullable(base.getTableId()) != current) {
                throw new AnalysisException("Cannot verify base table identity for " + consumer
                        + " at " + base.getDbName() + "." + base.getTableName());
            }
        }
    }

    private static void checkBase(long dbId, long tableId, long baseDbId, long baseTableId, String consumer)
            throws AnalysisException {
        if (baseDbId <= 0 || baseTableId <= 0) {
            throw new AnalysisException("Cannot verify base table IDs for " + consumer);
        }
        if (dbId == baseDbId && tableId == baseTableId) {
            throw new AnalysisException("Cannot disable changelog because " + consumer + " depends on this table");
        }
    }
}

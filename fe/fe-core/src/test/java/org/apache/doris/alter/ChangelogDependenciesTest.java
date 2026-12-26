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
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mtmv.MTMVRelation;
import org.apache.doris.mtmv.ivm.IvmInfo;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

class ChangelogDependenciesTest {
    private final Database source = new Database(10, "source");
    private final Database consumers = new Database(20, "consumers");
    private final List<Database> databases = List.of(source, consumers);

    @BeforeEach
    void setUp() {
        Assertions.assertTrue(source.registerTable(base(10, 11, "orders")));
    }

    private OlapTable base(long dbId, long tableId, String name) {
        return base(dbId, "source", tableId, name);
    }

    private OlapTable base(long dbId, String dbName, long tableId, String name) {
        CatalogIf catalog = Mockito.mock(CatalogIf.class);
        Mockito.when(catalog.getId()).thenReturn(InternalCatalog.INTERNAL_CATALOG_ID);
        Mockito.when(catalog.getName()).thenReturn(InternalCatalog.INTERNAL_CATALOG_NAME);
        Database db = Mockito.mock(Database.class);
        Mockito.when(db.getCatalog()).thenReturn(catalog);
        Mockito.when(db.getId()).thenReturn(dbId);
        Mockito.when(db.getFullName()).thenReturn(dbName);
        OlapTable table = Mockito.mock(OlapTable.class);
        Mockito.when(table.getDatabase()).thenReturn(db);
        Mockito.when(table.getId()).thenReturn(tableId);
        Mockito.when(table.getName()).thenReturn(name);
        return table;
    }

    private void check() throws AnalysisException {
        ChangelogDependencies.checkInternal(10, 11, databases);
    }

    private void assertBlocked(String reason) {
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, this::check);
        Assertions.assertTrue(error.getMessage().contains(reason), error.getMessage());
    }

    @Test
    void rechecksCrossDatabaseStreamAfterCreateAndDrop() throws AnalysisException {
        check();
        OlapTableStream stream = new OlapTableStream(21, "changes", base(10, 11, "old_name"));
        Assertions.assertTrue(consumers.registerTable(stream));
        assertBlocked("consumers.changes");
        stream.setDisabled(true);
        stream.setStale(true);
        assertBlocked("Table Stream");
        consumers.unregisterTable(21L);
        check();
    }

    @Test
    void streamCreatedAfterTableSnapshotInvalidatesScan() throws Exception {
        checkCreateAfterSnapshot(new OlapTableStream(21, "changes", base(10, 11, "orders")));
    }

    @Test
    void incrementalViewCreatedAfterTableSnapshotInvalidatesScan() throws Exception {
        MTMV mv = Mockito.spy(new MTMV());
        mv.setId(23);
        // The deserialization constructor has no base index to rename.
        Mockito.doReturn("new_ivm").when(mv).getName();
        mv.getIvmInfo().setEnableIvm(true);
        BaseTableInfo target = new BaseTableInfo(base(10, 11, "orders"));
        mv.setRelation(new MTMVRelation(Set.of(target), null, null, null, null));
        checkCreateAfterSnapshot(mv);
    }

    private void checkCreateAfterSnapshot(Table consumer) throws Exception {
        Database target = Mockito.spy(consumers);
        List<Database> catalog = List.of(source, target);
        Env env = Mockito.mock(Env.class, Mockito.RETURNS_DEEP_STUBS);
        // Finish a real registration after getTables has copied the old map.
        // By the time the scan checks the database lock, the writer is gone.
        Mockito.doAnswer(call -> {
            Object snapshot = call.callRealMethod();
            try (var current = Mockito.mockStatic(Env.class)) {
                current.when(Env::getCurrentEnv).thenReturn(env);
                Assertions.assertTrue(target.createTableWithLock(consumer, false, false).first);
            }
            Assertions.assertFalse(target.isWriteLocked());
            return snapshot;
        }).doCallRealMethod().when(target).getTables();

        AnalysisException stale = Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogDependencies.checkInternal(10, 11, catalog));
        Assertions.assertTrue(stale.getMessage().contains("Consumer registration changed"), stale.getMessage());
        Assertions.assertSame(consumer, target.getTableNullable(consumer.getId()));
        Mockito.verify(env.getEditLog()).logCreateTable(Mockito.argThat(info -> info.getTable() == consumer));
        AnalysisException active = Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogDependencies.checkInternal(10, 11, catalog));
        Assertions.assertTrue(active.getMessage().contains("consumers." + consumer.getName()), active.getMessage());

        try (var current = Mockito.mockStatic(Env.class)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            target.unregisterTable(consumer.getId());
        }
        ChangelogDependencies.checkInternal(10, 11, catalog);
    }

    @Test
    void unjournaledDropCannotProveDetachment() throws Exception {
        OlapTableStream stream = new OlapTableStream(21, "changes", base(10, 11, "orders"));
        Assertions.assertTrue(consumers.registerTable(stream));
        assertBlocked("consumers.changes");
        ChangelogDependencies.Registrations prior = new ChangelogDependencies.Registrations(databases);
        consumers.writeLock();
        try {
            // InternalCatalog.dropTableInternal has removed the Stream but has not logged DROP yet.
            consumers.unregisterTable(21L);
            Assertions.assertTrue(consumers.getTables().isEmpty());
            CompletableFuture.runAsync(() -> {
                assertBlocked("consumers");
                Assertions.assertThrows(AnalysisException.class,
                        () -> new ChangelogDependencies.Registrations(databases));
                Assertions.assertThrows(AnalysisException.class, () -> prior.verify(databases));
            }).get(5, TimeUnit.SECONDS);
        } finally {
            consumers.writeUnlock();
        }
        check();
        // A finished unregister must invalidate the old observation even after the lock is released.
        Assertions.assertThrows(AnalysisException.class, () -> prior.verify(databases));
        new ChangelogDependencies.Registrations(databases).verify(databases);
    }

    @Test
    void refreshAfterReadingTheLastViewInvalidatesTheWholeScan() throws Exception {
        MTMV mv = Mockito.spy(new MTMV());
        mv.setId(24);
        mv.getIvmInfo().setEnableIvm(true);
        consumers.getIdToTableRef().put(mv.getId(), mv);
        var before = new ChangelogDependencies.Registrations(databases);
        BaseTableInfo orders = new BaseTableInfo(new TableNameInfo("internal", "source", "orders"));
        MTMVRelation updated = new MTMVRelation(Set.of(orders), null, null, null, null);
        Mockito.doAnswer(call -> {
            Object version = call.callRealMethod();
            mv.setRelation(updated);
            return version;
        }).doCallRealMethod().when(mv).getChangelogRelationVersion();
        AnalysisException failure = Assertions.assertThrows(AnalysisException.class, () -> before.verify(databases));
        Assertions.assertTrue(failure.getMessage().contains("IVM relation"), failure.getMessage());
        Assertions.assertSame(updated, mv.getRelation());
        new ChangelogDependencies.Registrations(databases).verify(databases);
    }

    @Test
    void ignoresStreamsWithDifferentBaseIdsDespiteMatchingNames() throws AnalysisException {
        consumers.registerTable(new OlapTableStream(21, "other_table", base(10, 12, "orders")));
        consumers.registerTable(new OlapTableStream(22, "other_db", base(30, 11, "orders")));
        check();
    }

    @Test
    void rejectsMissingStreamMetadata() {
        OlapTableStream stream = new OlapTableStream();
        stream.setId(21);
        stream.setName("incomplete");
        consumers.registerTable(stream);
        assertBlocked("Cannot verify base table for Table Stream consumers.incomplete");
    }

    @Test
    void rejectsStreamWithIncompleteBaseIds() {
        consumers.registerTable(new OlapTableStream(21, "missing_id", base(10, 0, "orders")));
        assertBlocked("base table IDs");
    }

    private MTMV addView() {
        MTMV mv = new MTMV();
        mv.setId(23);
        // Avoid registering a refresh job with the global MTMV service in this catalog-only test.
        consumers.getIdToTableRef().put(mv.getId(), mv);
        return mv;
    }

    @Test
    void replayEnablingIvmBeforeFirstSequenceSampleCannotHideDependency() throws Exception {
        MTMV mv = addView();
        BaseTableInfo target = new BaseTableInfo(base(10, 11, "orders"));
        mv.setRelation(new MTMVRelation(Set.of(target), null, null, null, null));
        check();

        IvmInfo enabled = new IvmInfo();
        enabled.setEnableIvm(true);
        AtomicBoolean scanned = new AtomicBoolean();
        // Pause replay after the sequence increment but before it publishes the new mode.
        // The scanner sees the same sequence throughout and must reject the busy MV.
        try (var ignored = Mockito.mockStatic(Database.class, call -> {
            Object result = call.callRealMethod();
            if ("changingConsumer".equals(call.getMethod().getName())) {
                Assertions.assertFalse(mv.isIvm());
                CompletableFuture.runAsync(() -> assertBlocked("busy IVM relation")).get(5, TimeUnit.SECONDS);
                scanned.set(true);
            }
            return result;
        })) {
            mv.alterIvmInfo(enabled);
        }
        Assertions.assertTrue(scanned.get());
        assertBlocked("depends on this table");
    }

    @Test
    void checksOnlyIncrementalViewsAndIncludesTransitiveBases() throws AnalysisException {
        MTMV mv = addView();
        OlapTable other = base(10, 12, "items");
        Assertions.assertTrue(source.registerTable(other));
        BaseTableInfo direct = new BaseTableInfo(other);
        BaseTableInfo target = new BaseTableInfo(base(10, 11, "old_name"));
        mv.setRelation(new MTMVRelation(Set.of(direct, target), Set.of(direct), Set.of(direct), Set.of(), Set.of()));
        check();
        mv.getIvmInfo().setEnableIvm(true);
        assertBlocked("depends on this table");
        mv.setRelation(new MTMVRelation(Set.of(direct), Set.of(direct), Set.of(direct), Set.of(), Set.of()));
        check();
    }

    @Test
    void checksBothDirectAndViewExpandedRefreshBases() throws AnalysisException {
        MTMV mv = addView();
        mv.getIvmInfo().setEnableIvm(true);
        OlapTable other = base(10, 12, "items");
        Assertions.assertTrue(source.registerTable(other));
        BaseTableInfo direct = new BaseTableInfo(other);
        BaseTableInfo target = new BaseTableInfo(base(10, 11, "orders"));
        mv.setRelation(new MTMVRelation(Set.of(direct), Set.of(direct), Set.of(target), Set.of(), Set.of()));
        assertBlocked("depends on this table");
        mv.setRelation(new MTMVRelation(Set.of(direct), Set.of(target), Set.of(direct), Set.of(), Set.of()));
        assertBlocked("depends on this table");
        mv.setRelation(new MTMVRelation(Set.of(direct), null, null, null, null));
        check();
    }

    @Test
    void rejectsMissingAndReplacedIvmBaseUntilRelationIsRefreshed() throws AnalysisException {
        MTMV mv = addView();
        mv.getIvmInfo().setEnableIvm(true);
        OlapTable original = base(10, 12, "items");
        Assertions.assertTrue(source.registerTable(original));
        mv.setRelation(new MTMVRelation(Set.of(new BaseTableInfo(original)), null, null, null, null));
        check();

        source.unregisterTable(12L);
        assertBlocked("source.items");
        OlapTable replacement = base(10, 13, "items");
        Assertions.assertTrue(source.registerTable(replacement));
        assertBlocked("base table identity");
        AnalysisException stale = Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogDependencies.checkInternal(10, 13, databases));
        Assertions.assertTrue(stale.getMessage().contains("base table identity"), stale.getMessage());

        mv.setRelation(new MTMVRelation(Set.of(new BaseTableInfo(replacement)), null, null, null, null));
        check();
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogDependencies.checkInternal(10, 13, databases));
        Assertions.assertTrue(error.getMessage().contains("depends on this table"), error.getMessage());
    }

    @Test
    void validatesNamedIvmDatabaseAcrossDatabases() throws AnalysisException {
        MTMV mv = addView();
        mv.getIvmInfo().setEnableIvm(true);
        OlapTable other = base(30, "other", 11, "orders");
        mv.setRelation(new MTMVRelation(Set.of(new BaseTableInfo(other)), null, null, null, null));
        assertBlocked("base database other");

        Database original = new Database(30, "other");
        Assertions.assertTrue(original.registerTable(other));
        ChangelogDependencies.checkInternal(10, 11, List.of(consumers, source, original));
        Database replacement = new Database(31, "other");
        Assertions.assertTrue(replacement.registerTable(base(31, "other", 11, "orders")));
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogDependencies.checkInternal(10, 11, List.of(consumers, source, replacement)));
        Assertions.assertTrue(error.getMessage().contains("base database other"), error.getMessage());
    }

    @Test
    void rejectsMissingOrNameOnlyIvmMetadata() throws AnalysisException {
        MTMV mv = addView();
        mv.getIvmInfo().setEnableIvm(true);
        assertBlocked("relation");
        mv.setRelation(new MTMVRelation(null, null, null, null, null));
        assertBlocked("relation");
        mv.setRelation(new MTMVRelation(Set.of(), Set.of(), Set.of(), Set.of(), Set.of()));
        assertBlocked("relation");
        BaseTableInfo external = new BaseTableInfo(new TableNameInfo("other_catalog", "source", "orders"));
        mv.setRelation(new MTMVRelation(Set.of(external), null, null, null, null));
        check();
        BaseTableInfo unresolved = new BaseTableInfo(new TableNameInfo("internal", "source", "orders"));
        mv.setRelation(new MTMVRelation(Set.of(unresolved), null, null, null, null));
        assertBlocked("base table IDs");
    }

    @Test
    void rejectsIncompleteCatalog() {
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogDependencies.checkInternal(10, 11, null));
        Assertions.assertThrows(AnalysisException.class, () -> ChangelogDependencies.checkInternal(10, 11, List.of()));
        source.unregisterTable(11L);
        assertBlocked("missing table");
    }
}

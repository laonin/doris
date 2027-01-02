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

package org.apache.doris.mtmv.ivm;

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.Table;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mtmv.ivm.WindowRefreshService.Registration;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.stubbing.OngoingStubbing;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

class WindowCatalogOnboardingTest {
    private static final long DB_ID = 1;
    private static final long VIEW_ID = 200;
    private static final long TIMEOUT_MILLIS = 30000;
    private static final String DB_NAME = "window_catalog";
    private static final String VIEW_NAME = "window_mv";

    private final Env env = Mockito.mock(Env.class);
    private final InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
    private final Database db = Mockito.mock(Database.class);
    private final ScheduledExecutorService coordinator = Mockito.mock(ScheduledExecutorService.class);
    private final ScheduledExecutorService workers = Mockito.mock(ScheduledExecutorService.class);
    private final AtomicLong now = new AtomicLong();
    private final Queue<Runnable> work = new ArrayDeque<>();
    private final WindowRefreshService service = new WindowRefreshService(env, coordinator, workers, now::get,
            Duration.ofSeconds(10));

    @BeforeEach
    void start() {
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.isMaster()).thenReturn(true);
        Mockito.when(env.isReady()).thenReturn(true);
        Mockito.when(env.getEpoch()).thenReturn(21L);
        Mockito.when(catalog.getDbNullable(DB_NAME)).thenReturn(db);
        Mockito.when(catalog.getDbNullable(DB_ID)).thenReturn(db);
        Mockito.when(db.getId()).thenReturn(DB_ID);
        Mockito.doAnswer(call -> {
            work.add(call.getArgument(0, Runnable.class));
            return null;
        }).when(workers).execute(Mockito.any(Runnable.class));
        service.start();
    }

    @AfterEach
    void stop() {
        service.stop();
    }

    @Test
    void discoversReplayedViewsOnceAndSkipsOrdinaryObjectsInBoundedSteps() {
        MTMV window = addView(VIEW_ID, VIEW_NAME, true);
        MTMV ordinary = addView(VIEW_ID + 1, "ordinary_mv", false);
        Map<Long, Table> replayed = new LinkedHashMap<>();
        Table ordinaryTable = Mockito.mock(Table.class);
        for (long id = 10; id < 145; id++) {
            replayed.put(id, ordinaryTable);
        }
        replayed.put(ordinary.getId(), ordinary);
        replayed.put(window.getId(), window);
        Mockito.when(catalog.getDbs()).thenReturn(List.of(db));
        Mockito.when(db.getIdToTableRef()).thenReturn(replayed);

        try (MockedStatic<WindowCatalogRecovery> recovery = Mockito.mockStatic(WindowCatalogRecovery.class)) {
            simulateRecovery(recovery, window).thenAnswer(call -> {
                Mockito.verify(db).readUnlock();
                return false;
            });
            service.reconcile();
            Assertions.assertTrue(work.isEmpty());
            service.reconcile();
            Assertions.assertEquals(1, work.size());
            recovery.verifyNoInteractions();
            work.remove().run();
            service.onCatalogCreate(window);
            service.reconcile();
            Assertions.assertTrue(work.isEmpty());
            verifyRecovery(recovery, window, 1);
            verifyRecovery(recovery, ordinary, 0);
            Mockito.verify(catalog).getDbs();
            Mockito.verify(db).getIdToTableRef();
        }
    }

    @Test
    void replayWaitsForFreshHeartbeatsAndBoundsUnsupportedReaderRetries() throws Exception {
        MTMV view = addView(VIEW_ID, VIEW_NAME, true);
        try (var recovery = Mockito.mockStatic(WindowCatalogRecovery.class)) {
            simulateRecovery(recovery, view).thenThrow(new WindowCatalogRecovery.ReadersPending());
            service.onCatalogCreate(view);
            service.reconcile();
            work.remove().run();
            service.reconcile();
            Assertions.assertTrue(work.isEmpty());
            now.set(TimeUnit.SECONDS.toNanos(31));
            service.reconcile();
            work.remove().run();
            now.set(TimeUnit.SECONDS.toNanos(35));
            service.reconcile();
            Assertions.assertTrue(work.isEmpty());
            verifyRecovery(recovery, view, 2);
        }
    }

    @Test
    void postCreateQueuesOffThreadAndOnlyPendingGetsRetried() {
        MTMV waiting = addView(VIEW_ID, VIEW_NAME, true);
        MTMV broken = addView(VIEW_ID + 1, "broken_mv", true);
        try (MockedStatic<WindowCatalogRecovery> recovery = Mockito.mockStatic(WindowCatalogRecovery.class)) {
            simulateRecovery(recovery, waiting).thenThrow(new WindowCatalogRecovery.Pending(42)).thenReturn(true);
            simulateRecovery(recovery, broken).thenThrow(new IllegalStateException("invalid checkpoint"));
            service.onCatalogCreate(waiting);
            service.onCatalogCreate(waiting);
            service.onCatalogCreate(broken);
            Assertions.assertTrue(work.isEmpty());
            Mockito.verify(coordinator).execute(Mockito.any(Runnable.class));
            recovery.verifyNoInteractions();

            service.reconcile();
            service.reconcile();
            Assertions.assertEquals(1, work.size());
            work.remove().run();
            service.reconcile();
            work.remove().run();
            service.reconcile();
            Assertions.assertTrue(work.isEmpty());
            now.set(TimeUnit.SECONDS.toNanos(1));
            service.reconcile();
            work.remove().run();
            service.onCatalogCreate(waiting);
            service.onCatalogCreate(broken);
            service.reconcile();
            Assertions.assertTrue(work.isEmpty());
            verifyRecovery(recovery, waiting, 2);
            verifyRecovery(recovery, broken, 1);
        }
    }

    @Test
    void dropsAndSchemaChangesInvalidateQueuedWork() {
        MTMV stale = addView(VIEW_ID, VIEW_NAME, true);
        MTMV dropped = addView(VIEW_ID + 1, "dropped_mv", true);
        try (MockedStatic<WindowCatalogRecovery> recovery = Mockito.mockStatic(WindowCatalogRecovery.class)) {
            service.onCatalogCreate(stale);
            service.onCatalogCreate(dropped);
            service.reconcile();
            Mockito.when(stale.getSchemaChangeVersion()).thenReturn(5L);
            work.remove().run();
            dropped.isDropped = true;
            service.onCatalogDrop(dropped);
            service.reconcile();
            Assertions.assertTrue(work.isEmpty());
            recovery.verifyNoInteractions();
        }
    }

    @Test
    void dropFencesAnInFlightHandoffAndClosesTheNewOwnerOnItsOwnDrop() {
        MTMV view = addView(VIEW_ID, VIEW_NAME, true);
        WindowRefreshLoop loop = Mockito.mock(WindowRefreshLoop.class);
        try (MockedStatic<WindowCatalogRecovery> recovery = Mockito.mockStatic(WindowCatalogRecovery.class)) {
            simulateRecovery(recovery, view).thenAnswer(call -> {
                view.isDropped = true;
                service.onCatalogDrop(view);
                view.isDropped = false;
                service.onCatalogCreate(view);
                Assertions.assertFalse(install(view, loop));
                return false;
            }).thenAnswer(call -> install(view, loop));

            service.onCatalogCreate(view);
            service.reconcile();
            work.remove().run();
            Mockito.verifyNoInteractions(loop);

            service.reconcile();
            work.remove().run();
            service.reconcile();
            Mockito.verify(loop).start(workers);
            MTMV staleDrop = Mockito.mock(MTMV.class);
            Mockito.when(staleDrop.getId()).thenReturn(VIEW_ID);
            service.onCatalogDrop(staleDrop);
            Mockito.verify(loop, Mockito.never()).close();
            view.isDropped = true;
            service.onCatalogDrop(view);
            Mockito.verify(loop).close();
        }
    }

    private boolean install(MTMV view, WindowRefreshLoop loop) {
        return service.register(new Registration(view.getId(), view.getId(), 55, () -> true,
                admitted -> loop, false, view, view.getSchemaChangeVersion()));
    }

    private MTMV addView(long id, String name, boolean optedIn) {
        MTMV view = Mockito.mock(MTMV.class);
        Mockito.when(view.getId()).thenReturn(id);
        Mockito.when(view.getName()).thenReturn(name);
        Mockito.when(view.getQualifiedDbName()).thenReturn(DB_NAME);
        Mockito.when(view.getSchemaChangeVersion()).thenReturn(4L);
        Mockito.when(view.getMvProperties()).thenReturn(optedIn ? Map.of("ivm_window.enabled", "true") : Map.of());
        Mockito.when(db.getTableNullable(id)).thenReturn(view);
        Mockito.when(db.getTableNullable(name)).thenReturn(view);
        return view;
    }

    private OngoingStubbing<Boolean> simulateRecovery(
            MockedStatic<WindowCatalogRecovery> recovery, MTMV view) {
        return recovery.when(() -> WindowCatalogRecovery.register(Mockito.same(env), Mockito.same(db),
                Mockito.same(view), Mockito.eq(TIMEOUT_MILLIS), Mockito.any()));
    }

    private void verifyRecovery(MockedStatic<WindowCatalogRecovery> recovery, MTMV view, int count) {
        recovery.verify(() -> WindowCatalogRecovery.register(Mockito.same(env), Mockito.same(db),
                Mockito.same(view), Mockito.eq(TIMEOUT_MILLIS), Mockito.any()), Mockito.times(count));
    }
}

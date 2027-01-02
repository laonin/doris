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
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.event.DataChangeEvent;
import org.apache.doris.event.EventProcessor;
import org.apache.doris.mtmv.ivm.WindowRefreshService.Registration;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Definition;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowPolicy;
import org.apache.doris.mtmv.ivm.window.EventTimePolicy;
import org.apache.doris.mtmv.ivm.window.WindowCommit;
import org.apache.doris.mtmv.ivm.window.WindowProgress;
import org.apache.doris.mtmv.ivm.window.WindowPublication;
import org.apache.doris.mtmv.ivm.window.WindowRefreshInput.Snapshot;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Topology;
import org.apache.doris.mtmv.ivm.window.WindowSpec;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Cut;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

class WindowRefreshServiceTest {
    private static final long VIEW_ID = 11;
    private static final long SOURCE_ID = 33;
    private static final Duration TIMEOUT = Duration.ofSeconds(1);

    private final Env env = Mockito.mock(Env.class);
    private final ScheduledExecutorService coordinator = Mockito.mock(ScheduledExecutorService.class);
    private final ScheduledExecutorService workers = Mockito.mock(ScheduledExecutorService.class);
    private final AtomicBoolean master = new AtomicBoolean(true);
    private final AtomicLong epoch = new AtomicLong(21);
    private final AtomicLong now = new AtomicLong();
    private final AtomicInteger created = new AtomicInteger();
    private final WindowRefreshService service = new WindowRefreshService(env, coordinator, workers, now::get, TIMEOUT);

    @BeforeEach
    void startMaster() {
        Mockito.when(env.isReady()).thenReturn(true);
        Mockito.when(env.getInternalCatalog()).thenReturn(Mockito.mock(InternalCatalog.class));
        Mockito.when(env.isMaster()).thenAnswer(ignored -> master.get());
        Mockito.when(env.getEpoch()).thenAnswer(ignored -> epoch.get());
        Mockito.verifyNoInteractions(coordinator, workers);
        service.start();
    }

    @AfterEach
    void stopMaster() {
        service.stop();
    }

    @Test
    void generationSwitchWaitsForDrainAndIgnoresStaleChanges() {
        WindowRefreshLoop oldOwner = Mockito.mock(WindowRefreshLoop.class);
        WindowRefreshLoop replacement = Mockito.mock(WindowRefreshLoop.class);
        CompletableFuture<Void> drain = new CompletableFuture<>();
        Mockito.when(oldOwner.drain()).thenReturn(drain);
        Assertions.assertTrue(service.register(registration(1, oldOwner)));
        service.reconcile();
        Mockito.verify(oldOwner).start(workers);
        Assertions.assertTrue(service.register(registration(2, replacement)));
        Assertions.assertFalse(service.register(registration(1, oldOwner)));
        service.unregister(VIEW_ID, 1);
        service.reconcile();
        Mockito.verify(oldOwner).drain();
        Mockito.verifyNoInteractions(replacement);
        Assertions.assertEquals(1, created.get());

        drain.complete(null);
        service.reconcile();
        service.reconcile();
        Mockito.verify(replacement).start(workers);
        Assertions.assertEquals(2, created.get());
    }

    @Test
    void concurrentTicksAndVisibleEventsDoNotDuplicateOwners() throws Exception {
        ExecutorService callers = Executors.newFixedThreadPool(8);
        CountDownLatch factoryEntered = new CountDownLatch(1);
        CountDownLatch factoryRelease = new CountDownLatch(1);
        WindowRefreshLoop owner = Mockito.mock(WindowRefreshLoop.class);
        EventProcessor events = new EventProcessor(service);
        DataChangeEvent change = change(SOURCE_ID, InternalCatalog.INTERNAL_CATALOG_ID);
        try {
            Assertions.assertTrue(service.register(new Registration(VIEW_ID, 1, SOURCE_ID, () -> true, admitted -> {
                created.incrementAndGet();
                factoryEntered.countDown();
                await(factoryRelease);
                return owner;
            })));
            Future<?> first = callers.submit(service::reconcile);
            await(factoryEntered);
            List<Future<?>> others = new ArrayList<>();
            for (int i = 0; i < 7; i++) {
                others.add(callers.submit(() -> {
                    events.processEvent(change);
                    service.reconcile();
                }));
            }
            for (Future<?> other : others) {
                other.get(5, TimeUnit.SECONDS);
            }
            factoryRelease.countDown();
            first.get(5, TimeUnit.SECONDS);
            Mockito.verify(owner).start(workers);
            Mockito.clearInvocations(env);
            events.processEvent(change(SOURCE_ID + 1, InternalCatalog.INTERNAL_CATALOG_ID));
            events.processEvent(change(SOURCE_ID, 99));
            events.processEvent(change);
            Mockito.verify(owner).signal();
            Mockito.verifyNoInteractions(env);
            Assertions.assertEquals(1, created.get());
        } finally {
            factoryRelease.countDown();
            callers.shutdownNow();
        }
    }

    @Test
    void masterLossStopsAdmissionAndCannotRestartTheSameService() {
        WindowRefreshLoop owner = Mockito.mock(WindowRefreshLoop.class);
        Assertions.assertTrue(service.register(registration(1, owner)));
        service.reconcile();
        master.set(false);
        service.reconcile();
        Mockito.verify(owner).close();
        Mockito.verify(coordinator).shutdown();
        Mockito.verify(workers).shutdown();
        EventProcessor events = new EventProcessor(service);
        events.processEvent(change(SOURCE_ID, InternalCatalog.INTERNAL_CATALOG_ID));
        Mockito.verify(owner, Mockito.never()).signal();
        master.set(true);
        epoch.incrementAndGet();
        Assertions.assertThrows(IllegalStateException.class, service::start);
        Assertions.assertFalse(service.register(registration(2, owner)));
        service.reconcile();
        Assertions.assertEquals(1, created.get());
    }

    @Test
    void changedEpochDiscardsAnOwnerPreparedUnderTheOldEpoch() {
        WindowRefreshLoop owner = Mockito.mock(WindowRefreshLoop.class);
        Assertions.assertTrue(service.register(new Registration(VIEW_ID, 1, SOURCE_ID, () -> true, admitted -> {
            Assertions.assertTrue(admitted.getAsBoolean());
            epoch.incrementAndGet();
            Assertions.assertFalse(admitted.getAsBoolean());
            return owner;
        })));
        service.reconcile();
        Mockito.verify(owner).close();
        Mockito.verify(owner, Mockito.never()).start(workers);
        service.reconcile();
        Mockito.verify(workers).shutdown();
    }

    @Test
    void uncertainPublicationPreventsRestartEvenWithANewerRegistration() {
        WindowRefreshLoop owner = Mockito.mock(WindowRefreshLoop.class);
        Assertions.assertTrue(service.register(registration(1, owner)));
        service.reconcile();
        Mockito.when(owner.failure()).thenReturn(Optional.of(new IllegalStateException("visibility unknown")));
        service.reconcile();
        Assertions.assertTrue(service.isQuarantined(VIEW_ID));
        Mockito.verify(owner).close();
        Assertions.assertFalse(service.register(registration(1, owner)));
        Assertions.assertFalse(service.register(registration(2, owner)));
        service.reconcile();
        Assertions.assertEquals(1, created.get());
    }

    @Test
    void drainFailureQuarantinesAnAlreadyPendingReplacement() {
        CompletableFuture<Void> drain = new CompletableFuture<>();
        WindowRefreshLoop owner = Mockito.mock(WindowRefreshLoop.class);
        Mockito.when(owner.drain()).thenReturn(drain);
        Assertions.assertTrue(service.register(registration(1, owner)));
        service.reconcile();
        WindowRefreshLoop replacement = Mockito.mock(WindowRefreshLoop.class);
        Assertions.assertTrue(service.register(registration(2, replacement)));
        service.reconcile();
        drain.completeExceptionally(new IllegalStateException("drain failed"));
        service.reconcile();
        Assertions.assertTrue(service.isQuarantined(VIEW_ID));
        Mockito.verify(owner).close();
        Mockito.verifyNoInteractions(replacement);
    }

    @Test
    void drainTimeoutCannotBeClearedByLateCompletion() {
        WindowRefreshLoop owner = Mockito.mock(WindowRefreshLoop.class);
        CompletableFuture<Void> drain = new CompletableFuture<>();
        Mockito.when(owner.drain()).thenReturn(drain);
        Assertions.assertTrue(service.register(registration(1, owner)));
        service.reconcile();
        service.unregister(VIEW_ID, 1);
        service.reconcile();
        now.set(TIMEOUT.toNanos());
        service.reconcile();
        Assertions.assertTrue(service.isQuarantined(VIEW_ID));
        drain.complete(null);
        Assertions.assertFalse(service.register(registration(2, owner)));
        service.reconcile();
        Assertions.assertEquals(1, created.get());
    }

    @Test
    void recoveryRequiresADurableSnapshotAndExplicitOptIn() {
        Database db = Mockito.mock(Database.class);
        MTMV view = Mockito.mock(MTMV.class);
        Definition definition = Mockito.mock(Definition.class);
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> service.registerRecovered(db, view, db, definition, null, 1, ignored -> { }));
        Snapshot processLocal = snapshot(0);
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> service.registerRecovered(db, view, db, definition, processLocal, 1, ignored -> { }));
        Mockito.verifyNoInteractions(db, view, definition);

        long dbId = 72;
        Mockito.when(db.getId()).thenReturn(dbId);
        OlapTable source = Mockito.mock(OlapTable.class);
        Mockito.when(source.getId()).thenReturn(SOURCE_ID);
        Mockito.when(source.getChangelogPeriodId()).thenReturn(2L);
        Mockito.when(view.getId()).thenReturn(VIEW_ID);
        Mockito.when(view.isIvmUniqueKeysTable()).thenReturn(true);
        Mockito.when(view.isUniqKeyMergeOnWrite()).thenReturn(true);
        Mockito.when(view.getMvProperties()).thenReturn(Map.of());
        Mockito.when(definition.source()).thenReturn(source);
        Mockito.when(definition.policy()).thenReturn(new ContinuousWindowPolicy(ContinuousWindowPolicy.Kind.TUMBLE,
                "event_time", "UTC", new WindowSpec(1000, 1000, 1), new EventTimePolicy(0, 0, 1, 0),
                5, 10, 100, 10));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> service.registerRecovered(db, view, db, definition, snapshot(2), 1, ignored -> { }));
        Mockito.verifyNoInteractions(workers);
    }

    @ParameterizedTest
    @ValueSource(longs = {0L, 2L})
    void optedInViewOnlyStartsAfterRecoveryMatchesTheVisibleCheckpoint(long period) throws Exception {
        Database db = Mockito.mock(Database.class);
        OlapTable source = Mockito.mock(OlapTable.class);
        MTMV view = Mockito.mock(MTMV.class);
        Definition definition = Mockito.mock(Definition.class);
        long dbId = 72;
        Mockito.when(db.getId()).thenReturn(dbId);
        Mockito.when(source.getId()).thenReturn(SOURCE_ID);
        Mockito.when(source.getChangelogPeriodId()).thenReturn(period);
        Mockito.when(view.getId()).thenReturn(VIEW_ID);
        Mockito.when(view.isIvmUniqueKeysTable()).thenReturn(true);
        Mockito.when(view.isUniqKeyMergeOnWrite()).thenReturn(true);
        Map<String, String> properties = windowProperties();
        ContinuousWindowPolicy policy = ContinuousWindowPolicy.fromProperties(properties).orElseThrow();
        Mockito.when(view.getMvProperties()).thenReturn(properties);
        Mockito.when(definition.policy()).thenReturn(policy);
        Mockito.when(definition.source()).thenReturn(source);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(catalog.getDbNullable(dbId)).thenReturn(db);
        Mockito.when(db.getTableNullable(VIEW_ID)).thenReturn(view);
        Mockito.when(db.getTableNullable(SOURCE_ID)).thenReturn(source);
        Snapshot restored = snapshot(period);
        if (period == 0) {
            Topology reanchored = Mockito.mock(Topology.class);
            Mockito.when(reanchored.tableId()).thenReturn(SOURCE_ID);
            Mockito.when(reanchored.isReanchored()).thenReturn(true);
            Mockito.when(restored.topology()).thenReturn(reanchored);
        }
        Assertions.assertTrue(service.registerRecovered(db, view, db, definition, restored, 1, ignored -> { }));
        service.reconcile();
        service.reconcile();
        Mockito.verifyNoInteractions(workers);
        Mockito.verify(view).getWindowPublication();
        Assertions.assertFalse(service.isQuarantined(VIEW_ID));

        WindowPublication publication = Mockito.mock(WindowPublication.class);
        WindowCommit checkpoint = restored.checkpoint();
        Mockito.when(checkpoint.encode()).thenReturn("restored checkpoint");
        Mockito.when(publication.visible()).thenReturn(checkpoint);
        Mockito.when(view.getWindowPublication()).thenReturn(publication);
        try (MockedStatic<WindowSourceFence> sourceFence = Mockito.mockStatic(WindowSourceFence.class)) {
            Topology topology = restored.topology();
            sourceFence.when(() -> WindowSourceFence.captureTopology(db, source)).thenReturn(topology);
            Assertions.assertTrue(service.registerRecovered(db, view, db, definition, restored, 1, ignored -> { }));
            service.reconcile();
            service.reconcile();
            if (period == 0) {
                sourceFence.verify(() -> WindowSourceFence.validateReanchored(db, source, restored));
            } else {
                sourceFence.verify(() -> WindowSourceFence.captureTopology(db, source));
            }
        }
        Mockito.verify(workers).scheduleWithFixedDelay(Mockito.any(Runnable.class), Mockito.eq(1L),
                Mockito.eq(1L), Mockito.eq(TimeUnit.MILLISECONDS));
        Assertions.assertFalse(service.registerRecovered(db, view, db, definition, restored, 1, ignored -> { }));
    }

    @Test
    void bootstrapQueuesOneOwnerAndWakesItWithoutWaitingForAnotherCommit() {
        Bootstrap fixture = bootstrapFixture();
        ArgumentCaptor<Runnable> reconcile = ArgumentCaptor.forClass(Runnable.class);
        try (MockedStatic<WindowSourceFence> fence = Mockito.mockStatic(WindowSourceFence.class)) {
            fence.when(() -> WindowSourceFence.captureTopology(fixture.db(), fixture.source()))
                    .thenReturn(fixture.layout());
            Assertions.assertTrue(registerBootstrap(fixture, fixture.topology()));
            Assertions.assertFalse(registerBootstrap(fixture, fixture.topology()));
            Mockito.verify(coordinator).execute(reconcile.capture());
            Mockito.verifyNoInteractions(workers);
            fence.verifyNoInteractions();
            reconcile.getValue().run();
            service.reconcile();
            fence.verify(() -> WindowSourceFence.captureTopology(fixture.db(), fixture.source()));
        }

        Mockito.verify(workers).scheduleWithFixedDelay(Mockito.any(Runnable.class), Mockito.eq(1L),
                Mockito.eq(1L), Mockito.eq(TimeUnit.MILLISECONDS));
        ArgumentCaptor<Runnable> firstPoll = ArgumentCaptor.forClass(Runnable.class);
        Mockito.verify(workers).execute(firstPoll.capture());
        service.unregister(VIEW_ID, VIEW_ID);
        firstPoll.getValue().run();
        Mockito.verify(fixture.source(), Mockito.never()).tryReadLock(0, TimeUnit.MILLISECONDS);
        service.reconcile();
        Assertions.assertFalse(registerBootstrap(fixture, fixture.topology()));
    }

    @Test
    void bootstrapRejectsUncertifiedOrUnsupportedSourceAndView() {
        Bootstrap fixture = bootstrapFixture();
        Topology layout = fixture.layout();
        Topology zero = certifiedTopology(new Topology(SOURCE_ID, 0, 0, 1, 2, 0, 0, Map.of()));
        Assertions.assertThrows(IllegalArgumentException.class, () -> registerBootstrap(fixture, zero));
        Assertions.assertThrows(IllegalArgumentException.class, () -> registerBootstrap(fixture, layout));
        Mockito.when(fixture.view().getMvProperties()).thenReturn(Map.of());
        Assertions.assertThrows(IllegalArgumentException.class, () -> registerBootstrap(fixture, fixture.topology()));
        Mockito.when(fixture.view().getMvProperties()).thenReturn(windowProperties());
        Mockito.when(fixture.view().isUniqKeyMergeOnWrite()).thenReturn(false);
        Assertions.assertThrows(IllegalArgumentException.class, () -> registerBootstrap(fixture, fixture.topology()));
        Mockito.verify(coordinator, Mockito.never()).execute(Mockito.any());
        Mockito.verifyNoInteractions(workers);
    }

    @Test
    void bootstrapRejectsStaleCatalogIdentityAndPendingOrVisibleTargets() {
        Bootstrap fixture = bootstrapFixture();
        WindowPublication publication = Mockito.mock(WindowPublication.class);
        try (MockedStatic<WindowSourceFence> fence = Mockito.mockStatic(WindowSourceFence.class)) {
            Assertions.assertTrue(registerBootstrap(fixture, fixture.topology()));
            Mockito.when(fixture.db().getTableNullable("source")).thenReturn(Mockito.mock(OlapTable.class));
            service.reconcile();
            Mockito.when(fixture.db().getTableNullable("source")).thenReturn(fixture.source());

            Assertions.assertTrue(registerBootstrap(fixture, fixture.topology()));
            Mockito.when(fixture.view().getWindowPublication()).thenReturn(publication);
            Mockito.when(publication.publishing()).thenReturn(true);
            service.reconcile();
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> registerBootstrap(fixture, fixture.topology()));

            Mockito.when(fixture.view().getWindowPublication()).thenReturn(null);
            Assertions.assertTrue(registerBootstrap(fixture, fixture.topology()));
            Mockito.when(fixture.view().getWindowPublication()).thenReturn(publication);
            Mockito.when(publication.publishing()).thenReturn(false);
            Mockito.when(publication.visible()).thenReturn(Mockito.mock(WindowCommit.class));
            service.reconcile();
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> registerBootstrap(fixture, fixture.topology()));
            fence.verifyNoInteractions();
        }
        Mockito.verifyNoInteractions(workers);
    }

    @Test
    void bootstrapRechecksPristineStateAndOwnershipAfterTheSourceRead() {
        Bootstrap fixture = bootstrapFixture();
        Partition partition = fixture.view().getPartitions().iterator().next();
        try (MockedStatic<WindowSourceFence> fence = Mockito.mockStatic(WindowSourceFence.class)) {
            fence.when(() -> WindowSourceFence.captureTopology(fixture.db(), fixture.source())).thenAnswer(ignored -> {
                Mockito.when(partition.getCommittedVersion()).thenReturn(Partition.PARTITION_INIT_VERSION + 1);
                return fixture.layout();
            });
            Assertions.assertTrue(registerBootstrap(fixture, fixture.topology()));
            service.reconcile();
            Mockito.when(partition.getCommittedVersion()).thenReturn(Partition.PARTITION_INIT_VERSION);

            fence.when(() -> WindowSourceFence.captureTopology(fixture.db(), fixture.source())).thenAnswer(ignored -> {
                service.unregister(VIEW_ID, VIEW_ID);
                return fixture.layout();
            });
            Assertions.assertTrue(registerBootstrap(fixture, fixture.topology()));
            service.reconcile();
        }
        service.reconcile();
        Mockito.verifyNoInteractions(workers);
    }

    private record Bootstrap(Database db, MTMV view, OlapTable source, Definition definition, Topology layout,
            Topology topology) {
    }

    private Bootstrap bootstrapFixture() {
        Database db = Mockito.mock(Database.class);
        MTMV view = Mockito.mock(MTMV.class);
        OlapTable source = Mockito.mock(OlapTable.class);
        Definition definition = Mockito.mock(Definition.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(db.getId()).thenReturn(72L);
        Mockito.when(catalog.getDbNullable(72L)).thenReturn(db);
        Mockito.when(db.getTableNullable(VIEW_ID)).thenReturn(view);
        Mockito.when(db.getTableNullable("view")).thenReturn(view);
        Mockito.when(db.getTableNullable(SOURCE_ID)).thenReturn(source);
        Mockito.when(db.getTableNullable("source")).thenReturn(source);
        Mockito.when(view.getId()).thenReturn(VIEW_ID);
        Mockito.when(view.getName()).thenReturn("view");
        Mockito.when(view.isIvmUniqueKeysTable()).thenReturn(true);
        Mockito.when(view.isUniqKeyMergeOnWrite()).thenReturn(true);
        Mockito.when(view.getMvProperties()).thenReturn(windowProperties());
        Partition partition = Mockito.mock(Partition.class);
        Mockito.when(partition.getVisibleVersion()).thenReturn(Partition.PARTITION_INIT_VERSION);
        Mockito.when(partition.getCommittedVersion()).thenReturn(Partition.PARTITION_INIT_VERSION);
        Mockito.when(view.getPartitions()).thenReturn(List.of(partition));
        Mockito.when(source.getId()).thenReturn(SOURCE_ID);
        Mockito.when(source.getName()).thenReturn("source");
        Mockito.when(source.getChangelogPeriodId()).thenReturn(2L);
        Mockito.when(definition.source()).thenReturn(source);
        Mockito.when(definition.policy()).thenReturn(ContinuousWindowPolicy.fromProperties(windowProperties())
                .orElseThrow());
        Topology layout = new Topology(SOURCE_ID, 2, 20, 1, 2, 0, 0, Map.of());
        return new Bootstrap(db, view, source, definition, layout, certifiedTopology(layout));
    }

    private static Topology certifiedTopology(Topology layout) {
        // Treat the witness as opaque. Only the source fence constructs and interprets it.
        return Mockito.mock(Topology.class, invocation -> switch (invocation.getMethod().getName()) {
            case "origin" -> Mockito.mock(invocation.getMethod().getReturnType());
            case "hasBaseSnapshot" -> layout.periodId() > 0;
            case "bootstrapTso", "emptyStartTso" -> 22L;
            default -> invocation.getMethod().invoke(layout, invocation.getArguments());
        });
    }

    private boolean registerBootstrap(Bootstrap fixture, Topology topology) {
        return service.registerBootstrap(fixture.db(), fixture.view(), fixture.db(), fixture.definition(), topology,
                1, ignored -> { });
    }

    private static Map<String, String> windowProperties() {
        return Map.ofEntries(
                Map.entry("ivm_window.enabled", "true"), Map.entry("ivm_window.type", "TUMBLE"),
                Map.entry("ivm_window.event_time_column", "event_time"), Map.entry("ivm_window.time_zone", "UTC"),
                Map.entry("ivm_window.width_ms", "1000"), Map.entry("ivm_window.slide_ms", "1000"),
                Map.entry("ivm_window.max_overlap", "1"), Map.entry("ivm_window.disorder_ms", "0"),
                Map.entry("ivm_window.max_future_ms", "0"), Map.entry("ivm_window.idle_ms", "1"),
                Map.entry("ivm_window.grace_ms", "0"), Map.entry("ivm_window.max_batch_wait_ms", "1"),
                Map.entry("ivm_window.max_batch_images", "5"), Map.entry("ivm_window.max_batch_bytes", "100"),
                Map.entry("ivm_window.max_state_keys", "10"));
    }

    @Test
    void loopDrainWaitsForThePollAndRetainsItsLateFailure() throws Exception {
        CountDownLatch pollEntered = new CountDownLatch(1);
        CountDownLatch pollRelease = new CountDownLatch(1);
        IllegalStateException failure = new IllegalStateException("commit outcome unknown");
        WindowRefreshLoop loop = new WindowRefreshLoop(10, (snapshot, ready, now) -> {
            pollEntered.countDown();
            await(pollRelease);
            throw failure;
        });
        ArgumentCaptor<Runnable> timer = ArgumentCaptor.forClass(Runnable.class);
        Mockito.doReturn(Mockito.mock(ScheduledFuture.class)).when(workers).scheduleWithFixedDelay(timer.capture(),
                Mockito.eq(10L), Mockito.eq(10L), Mockito.eq(TimeUnit.MILLISECONDS));
        loop.start(workers);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> poll = executor.submit(timer.getValue());
            await(pollEntered);
            CompletableFuture<Void> drain = loop.drain();
            Assertions.assertFalse(drain.isDone());
            pollRelease.countDown();
            poll.get(5, TimeUnit.SECONDS);
            drain.get(5, TimeUnit.SECONDS);
            Assertions.assertSame(failure, loop.failure().orElseThrow());
        } finally {
            pollRelease.countDown();
            executor.shutdownNow();
        }
    }

    private Registration registration(long generation, WindowRefreshLoop owner) {
        return new Registration(VIEW_ID, generation, SOURCE_ID, () -> true, admitted -> {
            created.incrementAndGet();
            return owner;
        });
    }

    private static DataChangeEvent change(long tableId, long catalogId) {
        DataChangeEvent change = Mockito.mock(DataChangeEvent.class);
        Mockito.when(change.getTableId()).thenReturn(tableId);
        Mockito.when(change.getCtlId()).thenReturn(catalogId);
        return change;
    }

    private static Snapshot snapshot(long periodId) {
        Snapshot snapshot = Mockito.mock(Snapshot.class);
        WindowCommit checkpoint = Mockito.mock(WindowCommit.class);
        WindowProgress progress = Mockito.mock(WindowProgress.class);
        Mockito.when(checkpoint.viewId()).thenReturn(VIEW_ID);
        Mockito.when(checkpoint.next()).thenReturn(progress);
        Mockito.when(progress.cut()).thenReturn(new Cut(SOURCE_ID, 1, 22));
        Mockito.when(snapshot.checkpoint()).thenReturn(checkpoint);
        Mockito.when(snapshot.topology()).thenReturn(
                new Topology(SOURCE_ID, periodId, 1, 1, 2, 0, 0, Map.of()));
        return snapshot;
    }

    private static void await(CountDownLatch latch) throws InterruptedException {
        Assertions.assertTrue(latch.await(5, TimeUnit.SECONDS));
    }
}

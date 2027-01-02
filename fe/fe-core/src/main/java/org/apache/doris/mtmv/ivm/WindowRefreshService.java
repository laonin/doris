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
import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.event.DataChangeEvent;
import org.apache.doris.event.Event;
import org.apache.doris.event.EventListener;
import org.apache.doris.mtmv.MTMVUtil;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Definition;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowPolicy;
import org.apache.doris.mtmv.ivm.window.WindowRefreshInput.Snapshot;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Topology;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/** Master-local ownership of explicitly registered continuous window views. */
public final class WindowRefreshService implements EventListener {
    private static final Logger LOG = LogManager.getLogger(WindowRefreshService.class);
    private static final long RECONCILE_MILLIS = 100;
    private static final int CATALOG_SCAN_BUDGET = 128;
    private static final int MAX_CATALOG_PENDING = 256;
    private static final long CATALOG_TIMEOUT_MILLIS = TimeUnit.SECONDS.toMillis(30);
    private static final long CATALOG_RETRY_NANOS = TimeUnit.SECONDS.toNanos(1);

    @FunctionalInterface
    interface OwnerFactory {
        WindowRefreshLoop open(BooleanSupplier admitted) throws Exception;
    }

    record Registration(long viewId, long generation, long sourceId, BooleanSupplier current, OwnerFactory factory,
            boolean bootstrap, MTMV view, long schemaVersion) {
        Registration(long viewId, long generation, long sourceId, BooleanSupplier current, OwnerFactory factory) {
            this(viewId, generation, sourceId, current, factory, false, null, -1);
        }
    }

    private record CatalogCandidate(MTMV view, long schemaVersion, long enqueuedAt) {
    }

    private record Generation(long id, boolean started) {
    }

    private static final class Owner {
        final Registration registration;
        final WindowRefreshLoop loop;
        CompletableFuture<Void> drain;
        long drainingSince;

        Owner(Registration registration, WindowRefreshLoop loop) {
            this.registration = registration;
            this.loop = loop;
        }
    }

    private final Env env;
    private final ScheduledExecutorService coordinator;
    private final ScheduledExecutorService workers;
    private final LongSupplier clock;
    private final long drainTimeoutNanos;
    private final AtomicBoolean reconcileQueued = new AtomicBoolean();
    private final ReentrantLock reconcileLock = new ReentrantLock();
    private final Map<Long, Registration> desired = new ConcurrentHashMap<>();
    private final Map<Long, Owner> owners = new ConcurrentHashMap<>();
    private final Map<Long, Generation> latestGeneration = new HashMap<>();
    private final Map<Long, Long> quarantined = new ConcurrentHashMap<>();
    // Deduplicate discovery and post-create by catalog object and schema version, including terminal outcomes.
    private final Map<Long, CatalogCandidate> catalogCandidates = new HashMap<>();
    private final Map<CatalogCandidate, Long> catalogPending = new LinkedHashMap<>();
    private final ThreadLocal<CatalogCandidate> catalogAttempt = new ThreadLocal<>();
    private CatalogCandidate catalogInFlight;
    private Iterator<Database> discoveryDatabases;
    private Iterator<Table> discoveryTables = Collections.emptyIterator();
    private volatile Map<Long, List<WindowRefreshLoop>> wakeups = Map.of();
    private volatile long masterEpoch = -1;
    private volatile boolean stopped;

    public WindowRefreshService(Env env) {
        this(env, newPool(1, "window-refresh-coordinator"), newPool(2, "window-refresh-worker"),
                System::nanoTime, Duration.ofSeconds(30));
    }

    WindowRefreshService(Env env, ScheduledExecutorService coordinator, ScheduledExecutorService workers,
            LongSupplier clock, Duration drainTimeout) {
        this.env = env;
        this.coordinator = coordinator;
        this.workers = workers;
        this.clock = clock;
        this.drainTimeoutNanos = drainTimeout.toNanos();
    }

    private static ScheduledThreadPoolExecutor newPool(int size, String name) {
        ScheduledThreadPoolExecutor pool = ThreadPoolManager.newDaemonScheduledThreadPool(size, name, false);
        pool.setRemoveOnCancelPolicy(true);
        pool.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        return pool;
    }

    /** Called once after Env publishes the ready MASTER role. An Env that loses this term is terminal. */
    public synchronized void start() {
        if (stopped || masterEpoch >= 0 || !env.isMaster() || !env.isReady()) {
            throw new IllegalStateException("Window refresh service requires an initialized master");
        }
        masterEpoch = env.getEpoch();
        coordinator.scheduleWithFixedDelay(this::reconcile, 0, RECONCILE_MILLIS, TimeUnit.MILLISECONDS);
    }

    /**
     * Submit a snapshot whose group state has been restored from the same durable publication as its checkpoint.
     * The recovery caller owns that proof. A retained in-memory snapshot or a period-zero witness is insufficient.
     * Returns whether the generation was queued. The coordinator checks catalog identity and the visible checkpoint.
     * A generation that never opened can be resubmitted with fresh recovery proof.
     */
    public boolean registerRecovered(Database viewDb, MTMV view, Database sourceDb, Definition definition,
            Snapshot snapshot, long timeoutMs, Consumer<String> queryIds) {
        Objects.requireNonNull(queryIds);
        if (snapshot == null || !isRecoverable(snapshot.topology())
                || timeoutMs <= 0 || snapshot.checkpoint().viewId() != view.getId()
                || snapshot.topology().tableId() != definition.source().getId()) {
            throw new IllegalArgumentException("Window registration requires a matching durable bootstrap");
        }
        if (!isEligibleView(view, definition)) {
            throw new IllegalArgumentException("Window registration requires an opted-in merge-on-write IVM view");
        }
        long schemaVersion = view.getSchemaChangeVersion();
        long periodId = snapshot.topology().periodId();
        AtomicReference<Snapshot> recovery = new AtomicReference<>(snapshot);
        return register(new Registration(view.getId(), snapshot.checkpoint().next().cut().viewGeneration(),
                definition.source().getId(),
                () -> env.getInternalCatalog().getDbNullable(viewDb.getId()) == viewDb
                        && viewDb.getTableNullable(view.getId()) == view
                        && view.getSchemaChangeVersion() == schemaVersion
                        && env.getInternalCatalog().getDbNullable(sourceDb.getId()) == sourceDb
                        && sourceDb.getTableNullable(definition.source().getId()) == definition.source()
                        && definition.source().getChangelogPeriodId() == periodId
                        && isEligibleView(view, definition),
                admitted -> {
                    Snapshot restored = recovery.getAndSet(null);
                    definition.runtimeGroup();
                    IvmIncrRefreshManager.validateWindowSnapshot(view, definition, restored);
                    if (restored.topology().isReanchored()) {
                        WindowSourceFence.validateReanchored(sourceDb, definition.source(), restored);
                    } else if (!restored.topology().equals(
                            WindowSourceFence.captureTopology(sourceDb, definition.source()))
                            || restored.checkpoint().next().cut().throughTso() < restored.topology().periodStartTso()) {
                        throw new IllegalStateException("Recovered window topology or cut does not match the source");
                    }
                    return WindowRefreshLoop.resume(view, definition, sourceDb, restored, timeoutMs,
                            queryIds, admitted);
                }, false, view, schemaVersion));
    }

    /**
     * Queue the first owner of an opted-in pristine result using a cut certified by the current master.
     * The bootstrap caller owns the source witness. The coordinator validates the live catalog and target
     * before handing the witness to the loop. This entry point is independent of CREATE and recovery.
     */
    public boolean registerBootstrap(Database viewDb, MTMV view, Database sourceDb, Definition definition,
            Topology topology, long timeoutMs, Consumer<String> queryIds) {
        Objects.requireNonNull(queryIds);
        if (topology == null || topology.periodId() <= 0 || topology.origin() == null
                || topology.periodStartTso() <= 0
                || topology.tableId() != definition.source().getId() || timeoutMs <= 0) {
            throw new IllegalArgumentException(
                    "Window bootstrap requires a certified cut in a positive recording period");
        }
        if (!isEligibleView(view, definition)) {
            throw new IllegalArgumentException("Window bootstrap requires an opted-in merge-on-write IVM view");
        }
        if (view.getWindowPublication() != null) {
            throw new IllegalArgumentException("Window bootstrap requires a target without a publication");
        }
        long schemaVersion = view.getSchemaChangeVersion();
        long viewId = view.getId();
        long sourceId = definition.source().getId();
        Topology layout = new Topology(topology.tableId(), topology.periodId(), topology.periodStartTso(),
                topology.baseIndexId(), topology.changelogIndexId(), topology.baseSchemaVersion(),
                topology.changelogSchemaHash(), topology.partitions());
        boolean accepted = register(new Registration(viewId, viewId, sourceId,
                () -> hasCatalogIdentity(viewDb, view) && hasCatalogIdentity(sourceDb, definition.source())
                        && view.getSchemaChangeVersion() == schemaVersion
                        && definition.source().getChangelogPeriodId() == topology.periodId()
                        && isEligibleView(view, definition),
                admitted -> {
                    definition.runtimeGroup();
                    IvmIncrRefreshManager.validateInitialTarget(view, definition, topology);
                    if (!layout.equals(WindowSourceFence.captureTopology(sourceDb, definition.source()))
                            || !admitted.getAsBoolean()) {
                        throw new IllegalStateException("Window bootstrap topology or ownership changed");
                    }
                    // The constructor rechecks the pristine target after the source topology read.
                    return new WindowRefreshLoop(view, definition, sourceDb, topology, timeoutMs, queryIds);
                }, true, view, schemaVersion));
        if (accepted) {
            requestReconcile();
        }
        return accepted;
    }

    private static boolean isRecoverable(Topology topology) {
        return topology.periodId() == 0 ? topology.isReanchored()
                : topology.periodId() > 0 && topology.origin() == null;
    }

    private boolean hasCatalogIdentity(Database db, Table table) {
        return env.getInternalCatalog().getDbNullable(db.getId()) == db && !db.isDropped()
                && db.getTableNullable(table.getId()) == table && db.getTableNullable(table.getName()) == table;
    }

    /** Called after CREATE has released its catalog locks and recorded the table. */
    public void onCatalogCreate(MTMV view) {
        if (enqueueCatalogView(view, false)) {
            requestReconcile();
        }
    }

    /** Revoke only this catalog object. This hook can run under DROP's metadata locks. */
    public synchronized void onCatalogDrop(MTMV view) {
        long viewId = view.getId();
        CatalogCandidate candidate = catalogCandidates.get(viewId);
        if (candidate != null && candidate.view() == view) {
            catalogCandidates.remove(viewId);
            catalogPending.remove(candidate);
        }
        Registration registration = desired.get(viewId);
        if (registration != null && registration.view() == view) {
            desired.remove(viewId, registration);
        }
        Owner owner = owners.get(viewId);
        if (owner != null && owner.registration.view() == view) {
            owner.loop.close();
        }
    }

    private boolean enqueueCatalogView(MTMV view, boolean discovery) {
        if (!isCurrentMaster() || view.isDropped || !MTMVUtil.isContinuousWindow(view)) {
            return false;
        }
        CatalogCandidate candidate = new CatalogCandidate(view, view.getSchemaChangeVersion(), clock.getAsLong());
        synchronized (this) {
            if (!isCurrentMaster() || view.isDropped) {
                return false;
            }
            long viewId = view.getId();
            CatalogCandidate previous = catalogCandidates.get(viewId);
            if (previous != null && previous.view() == view && previous.schemaVersion() >= candidate.schemaVersion()) {
                return false;
            }
            // Leave one slot available for the discovery cursor even if CREATE enqueues concurrently.
            int limit = discovery ? MAX_CATALOG_PENDING : MAX_CATALOG_PENDING - 1;
            if (catalogQueueSize() >= limit && !catalogPending.containsKey(previous)) {
                LOG.warn("Window catalog onboarding queue is full at view {}", viewId);
                return false;
            }
            catalogPending.remove(previous);
            catalogCandidates.put(viewId, candidate);
            catalogPending.put(candidate, clock.getAsLong());
            return true;
        }
    }

    private int catalogQueueSize() {
        return catalogPending.size() + (catalogInFlight == null ? 0 : 1);
    }

    /** A single bounded pass over the replayed internal catalog, with CREATE covering live additions. */
    private void discoverCatalogViews() {
        if (discoveryDatabases == null) {
            discoveryDatabases = env.getInternalCatalog().getDbs().iterator();
        }
        for (int i = 0; i < CATALOG_SCAN_BUDGET; i++) {
            synchronized (this) {
                if (stopped || catalogQueueSize() >= MAX_CATALOG_PENDING) {
                    return;
                }
            }
            if (discoveryTables.hasNext()) {
                if (discoveryTables.next() instanceof MTMV view) {
                    enqueueCatalogView(view, true);
                }
            } else if (discoveryDatabases.hasNext()) {
                discoveryTables = discoveryDatabases.next().getIdToTableRef().values().iterator();
            } else {
                discoveryDatabases = Collections.emptyIterator();
                discoveryTables = Collections.emptyIterator();
                return;
            }
        }
    }

    /** Use at most one shared worker for recovery so catalog IO does not occupy the coordinator. */
    private synchronized void scheduleCatalogRecovery() {
        if (!isCurrentMaster() || catalogInFlight != null) {
            return;
        }
        long now = clock.getAsLong();
        Iterator<Map.Entry<CatalogCandidate, Long>> candidates = catalogPending.entrySet().iterator();
        while (candidates.hasNext()) {
            Map.Entry<CatalogCandidate, Long> next = candidates.next();
            if (now - next.getValue() < 0) {
                continue;
            }
            CatalogCandidate candidate = next.getKey();
            candidates.remove();
            catalogInFlight = candidate;
            try {
                workers.execute(() -> recoverCatalogView(candidate));
            } catch (RejectedExecutionException e) {
                catalogInFlight = null;
                LOG.warn("Window catalog recovery could not queue view {}", candidate.view().getId(), e);
            }
            return;
        }
    }

    private void recoverCatalogView(CatalogCandidate candidate) {
        MTMV view = candidate.view();
        boolean pending = false;
        try {
            Database db = env.getInternalCatalog().getDbNullable(view.getQualifiedDbName());
            if (!catalogCandidateCurrent(candidate) || db == null || !currentCatalogTarget(db, view)
                    || view.getSchemaChangeVersion() != candidate.schemaVersion()
                    || !catalogCandidateCurrent(candidate)) {
                return;
            }
            catalogAttempt.set(candidate);
            // Both a completed registration and a definitive skip are terminal for this catalog generation.
            WindowCatalogRecovery.register(env, db, view, CATALOG_TIMEOUT_MILLIS,
                    id -> LOG.debug("Window refresh view {} query {}", view.getId(), id));
        } catch (WindowCatalogRecovery.ReadersPending e) {
            pending = clock.getAsLong() - candidate.enqueuedAt()
                    < TimeUnit.MILLISECONDS.toNanos(CATALOG_TIMEOUT_MILLIS);
            if (!pending) {
                LOG.warn("Window catalog recovery stopped awaiting live reader capabilities for view {}",
                        view.getId());
            }
        } catch (WindowCatalogRecovery.Pending e) {
            pending = true;
            LOG.debug("Window catalog recovery is awaiting visibility for view {}", view.getId(), e);
        } catch (Exception e) {
            LOG.warn("Window catalog recovery stopped for view {}", view.getId(), e);
        } finally {
            catalogAttempt.remove();
            finishCatalogAttempt(candidate, pending);
        }
    }

    private boolean currentCatalogTarget(Database db, MTMV view) {
        // CREATE installs the object and journals it while holding this database's write lock.
        // Fence that work here, then release the lock before any recovery or owner creation.
        db.readLock();
        try {
            return hasCatalogIdentity(db, view);
        } finally {
            db.readUnlock();
        }
    }

    private synchronized boolean catalogCandidateCurrent(CatalogCandidate candidate) {
        return isCurrentMaster() && !candidate.view().isDropped
                && catalogCandidates.get(candidate.view().getId()) == candidate;
    }

    private synchronized void finishCatalogAttempt(CatalogCandidate candidate, boolean pending) {
        catalogInFlight = null;
        if (pending && catalogCandidateCurrent(candidate)) {
            catalogPending.put(candidate, clock.getAsLong() + CATALOG_RETRY_NANOS);
        }
    }

    private void requestReconcile() {
        if (reconcileQueued.compareAndSet(false, true)) {
            try {
                coordinator.execute(() -> {
                    reconcileQueued.set(false);
                    reconcile();
                });
            } catch (RejectedExecutionException e) {
                // Shutdown can win after accepting a registration. The periodic tick also covers lost hints.
                reconcileQueued.set(false);
            }
        }
    }

    private static boolean isEligibleView(MTMV view, Definition definition) {
        view.readMvLock();
        try {
            return view.isIvmUniqueKeysTable() && view.isUniqKeyMergeOnWrite()
                    && ContinuousWindowPolicy.fromProperties(view.getMvProperties())
                            .equals(Optional.of(definition.policy()));
        } finally {
            view.readMvUnlock();
        }
    }

    synchronized boolean register(Registration registration) {
        long viewId = registration.viewId();
        long generation = registration.generation();
        if (!isCurrentMaster() || generation <= 0 || quarantined.containsKey(viewId)) {
            return false;
        }
        CatalogCandidate attempt = catalogAttempt.get();
        if (attempt != null && (!catalogCandidateCurrent(attempt) || attempt.view() != registration.view()
                || attempt.schemaVersion() != registration.schemaVersion())) {
            return false;
        }
        Generation latest = latestGeneration.get(viewId);
        if (latest != null && (generation < latest.id() || (registration.bootstrap() && generation != latest.id())
                || (generation == latest.id() && (latest.started() || desired.containsKey(viewId))))) {
            return false;
        }
        latestGeneration.put(viewId, new Generation(generation, false));
        Registration replaced = desired.put(viewId, registration);
        closeBootstrapOwner(replaced);
        return true;
    }

    /** Revoke this generation only. A delayed unregister cannot revoke its replacement. */
    public synchronized void unregister(long viewId, long generation) {
        Registration registration = desired.get(viewId);
        if (registration != null && registration.generation() == generation) {
            desired.remove(viewId, registration);
            closeBootstrapOwner(registration);
        }
    }

    private void closeBootstrapOwner(Registration registration) {
        if (registration != null && registration.bootstrap()) {
            Owner owner = owners.get(registration.viewId());
            if (owner != null && owner.registration == registration) {
                owner.loop.close();
            }
        }
    }

    public boolean isQuarantined(long viewId) {
        return quarantined.containsKey(viewId);
    }

    /** The transaction publisher delivers this after visibility. No catalog or database access here. */
    @Override
    public void processEvent(Event event) {
        if (event instanceof DataChangeEvent change && change.getCtlId() == InternalCatalog.INTERNAL_CATALOG_ID) {
            wakeups.getOrDefault(change.getTableId(), List.of()).forEach(WindowRefreshLoop::signal);
        }
    }

    void reconcile() {
        if (masterEpoch < 0 || stopped || !reconcileLock.tryLock()) {
            return;
        }
        try {
            if (!isCurrentMaster()) {
                stop();
                return;
            }
            for (Owner owner : owners.values()) {
                try {
                    reconcileOwner(owner);
                } catch (RuntimeException e) {
                    quarantine(owner, "owner validation failed: " + e.getMessage());
                }
            }
            for (Registration registration : desired.values()) {
                if (!owners.containsKey(registration.viewId()) && !isQuarantined(registration.viewId())) {
                    open(registration);
                }
            }
            publishWakeups();
            discoverCatalogViews();
            scheduleCatalogRecovery();
        } finally {
            reconcileLock.unlock();
        }
    }

    private void reconcileOwner(Owner owner) {
        Registration registration = owner.registration;
        long viewId = registration.viewId();
        if (owner.loop.failure().isPresent()) {
            quarantine(owner, "poll failed");
            return;
        }

        if (owner.drain == null) {
            if (admitted(registration)) {
                return;
            }
            desired.remove(viewId, registration);
            owner.drainingSince = clock.getAsLong();
            owner.drain = owner.loop.drain();
        }
        if (owner.drain.isCompletedExceptionally() || owner.loop.failure().isPresent()) {
            quarantine(owner, "drain failed");
        } else if (owner.drain.isDone()) {
            owners.remove(viewId, owner);
        } else if (clock.getAsLong() - owner.drainingSince >= drainTimeoutNanos) {
            quarantine(owner, "drain timed out");
        }
    }

    private void quarantine(Owner owner, String reason) {
        long viewId = owner.registration.viewId();
        long generation = owner.registration.generation();
        synchronized (this) {
            quarantined.put(viewId, generation);
            desired.remove(viewId);
        }
        owner.loop.close();
        owners.remove(viewId, owner);
        LOG.warn("Window refresh quarantined view {} generation {}: {}", viewId, generation, reason,
                owner.loop.failure().orElse(null));
    }

    private void open(Registration registration) {
        WindowRefreshLoop loop = null;
        try {
            if (!admitted(registration)) {
                desired.remove(registration.viewId(), registration);
                return;
            }
            loop = registration.factory().open(() -> admitted(registration));
            if (!admitted(registration) || !install(registration, loop)) {
                loop.close();
                desired.remove(registration.viewId(), registration);
            }
        } catch (Exception e) {
            if (loop != null) {
                loop.close();
            }
            // Require a fresh recovery proof before retrying a generation that never started.
            desired.remove(registration.viewId(), registration);
            LOG.warn("Window refresh could not open view {} generation {}",
                    registration.viewId(), registration.generation(), e);
        }
    }

    private synchronized boolean install(Registration registration, WindowRefreshLoop loop) {
        if (!isCurrentMaster() || desired.get(registration.viewId()) != registration) {
            return false;
        }
        loop.start(workers);
        latestGeneration.put(registration.viewId(), new Generation(registration.generation(), true));
        owners.put(registration.viewId(), new Owner(registration, loop));
        if (registration.bootstrap()) {
            loop.signal();
        }
        return true;
    }

    private boolean admitted(Registration registration) {
        long viewId = registration.viewId();
        return isCurrentMaster() && desired.get(viewId) == registration && registration.current().getAsBoolean()
                && isCurrentMaster() && desired.get(viewId) == registration;
    }

    private boolean isCurrentMaster() {
        return !stopped && masterEpoch >= 0 && env.isReady() && env.isMaster() && env.getEpoch() == masterEpoch;
    }

    private synchronized void publishWakeups() {
        if (stopped) {
            return;
        }
        Map<Long, List<WindowRefreshLoop>> routes = new HashMap<>();
        for (Owner owner : owners.values()) {
            if (owner.drain == null && desired.get(owner.registration.viewId()) == owner.registration) {
                routes.computeIfAbsent(owner.registration.sourceId(), ignored -> new ArrayList<>()).add(owner.loop);
            }
        }
        routes.replaceAll((id, loops) -> List.copyOf(loops));
        wakeups = Map.copyOf(routes);
    }

    /** Stop admitting work without interrupting a publication already checking visibility. */
    public synchronized void stop() {
        if (stopped) {
            return;
        }
        stopped = true;
        wakeups = Map.of();
        desired.clear();
        catalogCandidates.clear();
        catalogPending.clear();
        owners.values().forEach(owner -> owner.loop.close());
        owners.clear();
        coordinator.shutdown();
        workers.shutdown();
    }
}

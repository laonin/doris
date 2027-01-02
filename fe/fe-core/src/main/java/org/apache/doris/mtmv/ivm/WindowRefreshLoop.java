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
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.mtmv.MTMVPlanUtil;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Definition;
import org.apache.doris.mtmv.ivm.window.WindowRefreshInput.Snapshot;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Topology;
import org.apache.doris.qe.ConnectContext;

import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * A single window owner's timer and commit notifications share one cursor. The caller owns
 * the executor. Losing the owner terminates the empty-origin proof, so a new owner must
 * establish continuity before consuming more input.
 */
public final class WindowRefreshLoop implements AutoCloseable {
    @FunctionalInterface
    interface Poll {
        Optional<Snapshot> run(Snapshot current, long readyMillis, long nowMillis) throws Exception;
    }

    private final Poll poll;
    private final long interval;
    private final AtomicBoolean running = new AtomicBoolean();
    private final AtomicBoolean queued = new AtomicBoolean();
    private final CompletableFuture<Void> drained = new CompletableFuture<>();
    private final long started = System.nanoTime();
    private long lastPublication;
    private WindowPendingInsert pending;
    private volatile Snapshot snapshot;
    private volatile Exception failure;
    private volatile boolean closed;
    private volatile ScheduledExecutorService executor;
    private ScheduledFuture<?> timer;

    public WindowRefreshLoop(MTMV view, Definition definition, Database db, Topology topology,
            long timeoutMs, Consumer<String> queryIds) {
        this(definition.policy().maxBatchWaitMillis(), (previous, ready, now) ->
                read(view, definition, db, topology, timeoutMs, queryIds, previous, ready, now));
        if (timeoutMs <= 0 || definition.source().getId() != topology.tableId()) {
            throw new IllegalArgumentException("Window refresh requires a matching source and a positive timeout");
        }
        Objects.requireNonNull(queryIds);
        IvmIncrRefreshManager.validateInitialTarget(view, definition, topology);
    }

    /** Start after a resident owner has validated an externally recovered durable snapshot. */
    static WindowRefreshLoop resume(MTMV view, Definition definition, Database db, Snapshot restored,
            long timeoutMs, Consumer<String> queryIds, BooleanSupplier admitted) {
        Topology topology = restored.topology();
        WindowRefreshLoop loop = new WindowRefreshLoop(definition.policy().maxBatchWaitMillis(),
                (previous, ready, now) -> admitted.getAsBoolean()
                        ? read(view, definition, db, topology, timeoutMs, queryIds, previous, ready, now)
                        : Optional.empty());
        loop.snapshot = restored;
        return loop;
    }

    WindowRefreshLoop(long interval, Poll poll) {
        if (interval <= 0) {
            throw new IllegalArgumentException("Invalid window poll interval");
        }
        this.interval = interval;
        this.poll = Objects.requireNonNull(poll);
    }

    public synchronized void start(ScheduledExecutorService service) {
        if (closed || executor != null) {
            throw new IllegalStateException("Window polling has stopped or was already started");
        }
        timer = service.scheduleWithFixedDelay(this::tick, interval, interval, TimeUnit.MILLISECONDS);
        executor = service;
    }

    /** Called after a commit. No scan, wait or publication is performed on the committing thread. */
    public void signal() {
        ScheduledExecutorService service = executor;
        if (service == null || closed || running.get() || !queued.compareAndSet(false, true)) {
            return;
        }
        try {
            service.execute(() -> {
                queued.set(false);
                tick();
            });
        } catch (RuntimeException e) {
            queued.set(false);
            synchronized (this) {
                if (!closed) {
                    stopOnFailure(e);
                }
            }
        }
    }

    private void tick() {
        if (closed || !running.compareAndSet(false, true)) {
            return;
        }
        try {
            if (!closed) {
                long now = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
                Optional<Snapshot> next;
                if (pending == null) {
                    next = poll.run(snapshot, lastPublication, now);
                } else {
                    next = pending.recover(snapshot);
                    if (pending.isResolved()) {
                        pending = null;
                    }
                }
                if (next.isPresent()) {
                    snapshot = next.get();
                    lastPublication = now;
                }
            }
        } catch (WindowPendingInsert e) {
            // Poll only the original receipt on the next wake-up, never run a second INSERT in this tick.
            pending = e;
        } catch (Exception e) {
            // A failed insert may already be committed. Never submit a blind retry.
            stopOnFailure(e);
        } catch (Error e) {
            stopOnFailure(new IllegalStateException("Window polling failed", e));
            throw e;
        } finally {
            running.set(false);
            if (closed) {
                finishDrain();
            }
        }
    }

    private void finishDrain() {
        if (pending != null) {
            drained.completeExceptionally(pending);
        } else {
            drained.complete(null);
        }
    }

    private synchronized void stopOnFailure(Exception error) {
        failure = error;
        close();
    }

    public Optional<Snapshot> visible() {
        return Optional.ofNullable(snapshot);
    }

    public Optional<Exception> failure() {
        return Optional.ofNullable(failure);
    }

    /** Stop admission and observe completion of any in-flight visibility check. */
    CompletableFuture<Void> drain() {
        close();
        return drained;
    }

    /** Reject further wake-ups. Leave an in-flight publication to finish its visibility check. */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        if (timer != null) {
            timer.cancel(false);
        }
        if (!running.get()) {
            finishDrain();
        }
    }

    static OptionalLong nextBoundary(OlapTable source, Topology topology, Snapshot previous) {
        if (previous == null && topology.hasBaseSnapshot()) {
            // A populated base is already work. It must not depend on a later commit to wake the loop.
            return OptionalLong.of(topology.bootstrapTso());
        }
        long last = previous == null ? topology.emptyStartTso() : previous.checkpoint().next().cut().throughTso();
        if (!source.tryReadLock(0, TimeUnit.MILLISECONDS)) {
            return OptionalLong.empty();
        }
        try {
            // This cheap probe is only a wake-up hint. The actual scan drains and certifies all partitions.
            long through = source.getPartitions().stream().mapToLong(Partition::getTso).max().orElse(-1L);
            return through > last ? OptionalLong.of(through) : OptionalLong.empty();
        } finally {
            source.readUnlock();
        }
    }

    private static Optional<Snapshot> read(MTMV view, Definition definition, Database db, Topology topology,
            long timeoutMs, Consumer<String> queryIds, Snapshot previous, long ready, long now) throws Exception {
        OptionalLong boundary = nextBoundary(definition.source(), topology, previous);
        if (boundary.isEmpty()) {
            return Optional.empty();
        }
        long through = boundary.getAsLong();
        ConnectContext prior = ConnectContext.get();
        try {
            ConnectContext ctx = MTMVPlanUtil.createMTMVRefreshContext(view,
                    MTMVPlanUtil.DISABLE_RULES_WHEN_RUN_MTMV_TASK, null);
            ctx.setDatabase(view.getQualifiedDbName());
            IvmIncrRefreshContext attempt = new IvmIncrRefreshContext(view, ctx,
                    "REFRESH MATERIALIZED VIEW " + view.getName() + " INCREMENTAL", queryIds, null);
            IvmIncrRefreshManager manager = new IvmIncrRefreshManager();
            return previous == null
                    ? manager.startWindow(attempt, definition, db, topology, through, timeoutMs, ready, now)
                    : manager.refreshWindow(attempt, definition, db, previous, through, timeoutMs, ready, now);
        } finally {
            if (prior == null) {
                ConnectContext.remove();
            } else {
                prior.setThreadLocalInfo();
            }
        }
    }
}

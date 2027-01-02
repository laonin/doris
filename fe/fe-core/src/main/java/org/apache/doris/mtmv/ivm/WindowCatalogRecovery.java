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
import org.apache.doris.common.Config;
import org.apache.doris.mtmv.MTMVPlanUtil;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Definition;
import org.apache.doris.mtmv.ivm.window.WindowCommit;
import org.apache.doris.mtmv.ivm.window.WindowPublication;
import org.apache.doris.mtmv.ivm.window.WindowRecovery;
import org.apache.doris.mtmv.ivm.window.WindowRefreshInput.Snapshot;
import org.apache.doris.mtmv.ivm.window.WindowResultReader;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence;
import org.apache.doris.qe.ConnectContext;

import java.util.function.Consumer;

/** Bind one catalog generation outside catalog locks, prior to handing its cursor to the master service. */
public final class WindowCatalogRecovery {
    /** A matching COMMITTED reservation is still waiting for native publication. Do not reissue the INSERT. */
    public static final class Pending extends Exception {
        Pending(long transactionId) {
            super("Awaiting native visibility of window transaction " + transactionId);
        }
    }

    /** Heartbeat capability observations are transient and are never inferred from a replayed image. */
    static final class ReadersPending extends Exception {
        ReadersPending() {
            super("Waiting for live window reader capability heartbeats");
        }
    }

    static void requireReaders(Env env) throws Exception {
        var backends = env.getClusterInfo().getAllBackendsByAllCluster();
        if (backends.isEmpty() || backends.values().stream().anyMatch(be -> !be.supportsCreateTimeRecordingRead())) {
            throw new ReadersPending();
        }
    }

    private WindowCatalogRecovery() {
    }

    public static boolean register(Env env, Database viewDb, MTMV view, long timeoutMs,
            Consumer<String> queryIds) throws Exception {
        long epoch = env.getEpoch();
        long schema = view.getSchemaChangeVersion();
        checkOwner(env, viewDb, view, epoch, schema);
        // This readiness check cannot authorize a numbered period. The full source fence still checks it.
        requireReaders(env);
        ConnectContext previous = ConnectContext.get();
        try {
            ConnectContext ctx = MTMVPlanUtil.createMTMVRefreshContext(view,
                    MTMVPlanUtil.DISABLE_RULES_WHEN_RUN_MTMV_TASK, null);
            ctx.setDatabase(view.getQualifiedDbName());
            ctx.setThreadLocalInfo();
            Definition definition = ContinuousWindowAnalyzer.rebind(ctx, view);
            if (!(definition.source().getDatabase() instanceof Database db)) {
                throw new IllegalStateException("Missing window source database");
            }
            WindowCommit checkpoint = checkpoint(view, epoch);
            WindowRefreshService service = env.getWindowRefreshService();
            if (checkpoint != null && definition.source().getChangelogPeriodId() == 0) {
                // No generic period-zero cursor restore: re-read both sides and prove no intervening writes.
                Snapshot restored = WindowSourceFence.reanchorUnchanged(ctx, db, view, definition,
                        checkpoint, timeoutMs);
                IvmIncrRefreshManager.validateWindowSnapshot(view, definition, restored);
                checkOwner(env, viewDb, view, epoch, schema);
                return service.registerRecovered(viewDb, view, db, definition, restored, timeoutMs, queryIds);
            }
            ContinuousWindowAnalyzer.validateRuntimeSource(definition);
            if (checkpoint == null) {
                var topology = WindowSourceFence.captureBaseStart(db, definition.source(), timeoutMs);
                IvmIncrRefreshManager.validateInitialTarget(view, definition, topology);
                checkOwner(env, viewDb, view, epoch, schema);
                return service.registerBootstrap(viewDb, view, db, definition, topology, timeoutMs, queryIds);
            }

            var topology = WindowSourceFence.resume(db, definition.source(), checkpoint);
            var groups = WindowResultReader.read(ctx, view, definition, checkpoint);
            Snapshot restored = new Snapshot(topology, checkpoint, groups);
            if (!topology.equals(WindowSourceFence.resume(db, definition.source(), checkpoint))) {
                throw new IllegalStateException("Window source changed while restoring the output");
            }
            IvmIncrRefreshManager.validateWindowSnapshot(view, definition, restored);
            checkOwner(env, viewDb, view, epoch, schema);
            return service.registerRecovered(viewDb, view, db, definition, restored, timeoutMs, queryIds);
        } finally {
            if (previous == null) {
                ConnectContext.remove();
            } else {
                previous.setThreadLocalInfo();
            }
        }
    }

    static WindowCommit checkpoint(MTMV view, long epoch) throws Pending {
        var pending = WindowRecovery.pendingResult(view, epoch);
        if (pending.isPresent()) {
            throw new Pending(pending.get().checkpoint().transactionId());
        }
        view.readLock();
        try {
            WindowPublication publication = view.getWindowPublication();
            if (publication == null) {
                return null;
            }
            WindowCommit visible = publication.visible();
            if (publication.publishing() || visible == null || visible.epoch() > epoch
                    || visible.viewId() != view.getId() || visible.next().cut().viewGeneration() != view.getId()
                    || visible.sourceIdentity() == null) {
                throw new IllegalStateException("Unconfirmed window result generation");
            }
            return visible;
        } finally {
            view.readUnlock();
        }
    }

    private static void checkOwner(Env env, Database viewDb, MTMV view, long epoch, long schema) {
        if (Config.isCloudMode() || env != Env.getCurrentEnv() || !env.isMaster() || !env.isReady()
                || env.getEpoch() != epoch || view.getSchemaChangeVersion() != schema || view.isDropped
                || viewDb.isDropped() || env.getInternalCatalog().getDbNullable(viewDb.getId()) != viewDb
                || viewDb.getTableNullable(view.getId()) != view) {
            throw new IllegalStateException("Window catalog recovery lost the current target or owner");
        }
    }
}

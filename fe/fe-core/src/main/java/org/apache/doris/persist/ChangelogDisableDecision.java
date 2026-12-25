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

package org.apache.doris.persist;

import org.apache.doris.alter.ChangelogDisableCheck;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.UserException;
import org.apache.doris.journal.JournalBatch;

import java.io.IOException;

/** Build only the replay payload. No SQL, journal submission, or local table mutation. */
public final class ChangelogDisableDecision {
    private ChangelogDisableDecision() {
    }

    // Keep the package-private terminal transition behind a fresh check. Never accept a
    // precomputed boundary, externally supplied timestamp or caller's detachment status.
    public static ChangelogSwitchInfo atCommit(ChangelogDisableCheck preflight, Env env, Database db,
            OlapTable table, ChangelogSwitchInfo job) throws UserException {
        return prepareForPersistence(preflight, env, db, table, job).decision();
    }

    // Package-local candidate only. The existing EditLog preparation API rejects DISABLED.
    record Prepared(ChangelogSwitchInfo decision, JournalBatch.Entity entity) {
    }

    static Prepared prepareForPersistence(ChangelogDisableCheck preflight, Env env, Database db,
            OlapTable table, ChangelogSwitchInfo job) throws UserException {
        if (preflight == null) {
            throw new AnalysisException("Missing changelog disable preflight");
        }
        ChangelogDisableCheck.Boundary cut = preflight.recheckForCommit(env, db, table, job);
        try {
            ChangelogSwitchInfo decision = job.disabled(new ChangelogSwitchInfo.ClosedPeriod(
                    cut.startTso(), cut.endTso(), cut.baseIndexId(), cut.companionId(),
                    cut.nextTableVersion(), cut.lastCommits()));
            JournalBatch.Entity entity = JournalBatch.serialize(OperationType.OP_CHANGELOG_SWITCH_INTENT, decision);
            cut.verifyAfterSerialization();
            return new Prepared(decision, entity);
        } catch (IOException failure) {
            throw new AnalysisException("Cannot serialize changelog disable decision", failure);
        } catch (IllegalStateException | IllegalArgumentException inconsistent) {
            throw new AnalysisException("Invalid changelog disable decision for table " + job.getTableId(),
                    inconsistent);
        }
    }
}

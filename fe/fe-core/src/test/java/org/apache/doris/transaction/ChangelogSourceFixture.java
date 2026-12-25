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

package org.apache.doris.transaction;

import org.apache.doris.common.AnalysisException;
import org.apache.doris.persist.ChangelogSwitchInfo;

import org.mockito.Mockito;

import java.util.HashMap;
import java.util.Map;

/** Feed the actual version index and ordered merge from simulated publication manifests. */
public final class ChangelogSourceFixture {
    private ChangelogSourceFixture() {
    }

    public static ChangelogSourceWindow.Batch read(ChangelogSwitchInfo job, ChangelogSourceWindow cursor,
            Map<Long, ChangelogWritePlan.Published> sources) throws AnalysisException {
        return indexed(job, sources).read(cursor);
    }

    public interface Pages {
        ChangelogSourceWindow.Batch read(ChangelogSourceWindow cursor) throws AnalysisException;
    }

    // A fixed history can share the same real index across all page reads.
    public static Pages indexed(ChangelogSwitchInfo job, Map<Long, ChangelogWritePlan.Published> sources) {
        var retained = new HashMap<Long, TransactionState>();
        var index = new ChangelogSourceWindow.Index();
        for (var entry : sources.entrySet()) {
            var source = entry.getValue();
            TableCommitInfo commit = new TableCommitInfo(job.getTableId());
            commit.markBaseOnly(job.getJobId());
            commit.stageCommitTime(source.getEventTso());
            source.getVersions().forEach((part, version) ->
                    commit.addPartitionCommitInfo(new PartitionCommitInfo(part, "", version, 1, false)));
            TransactionState state = Mockito.mock(TransactionState.class);
            Mockito.when(state.getTransactionId()).thenReturn(entry.getKey());
            Mockito.when(state.getTransactionStatus()).thenReturn(TransactionStatus.VISIBLE);
            Mockito.when(state.hasStagedSource(job.getTableId())).thenReturn(true);
            Mockito.when(state.getIdToTableCommitInfos()).thenReturn(Map.of(job.getTableId(), commit));
            Mockito.when(state.getPublishedChangelogSource(job)).thenReturn(source);
            retained.put(entry.getKey(), state);
            index.add(state, retained);
        }
        return cursor -> cursor.read(job, index, retained);
    }
}

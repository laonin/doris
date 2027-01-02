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

package org.apache.doris.mtmv.ivm.window;

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.mtmv.ivm.IvmIncrRefreshContext;
import org.apache.doris.mtmv.ivm.IvmIncrRefreshManager;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Definition;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Key;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Row;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.State;
import org.apache.doris.mtmv.ivm.window.WindowRefreshBatch.Candidate;
import org.apache.doris.mtmv.ivm.window.WindowRefreshBatch.Replacement;
import org.apache.doris.mtmv.ivm.window.WindowRefreshInput.Snapshot;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Layout;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Topology;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Cut;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Image;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Operation;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Partition;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Transaction;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.math.BigDecimal;
import java.time.format.DateTimeParseException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

class WindowRefreshInputTest {
    private static final Cut START = new Cut(1, 2, 8);
    private static final Partition PART = new Partition(6, 6);

    private Snapshot initial() {
        Topology topology = new Topology(1, 4, 1, 2, 3, 1, 1, Map.of(6L, new Layout("a", Map.of(31L, 32L))));
        WindowProgress start = new WindowProgress(START, WatermarkState.empty().registerPartition(6, 6, 0));
        WindowCommit commit = new WindowCommit(3, 9, 0, 1, 0, start, WindowRepairState.restore(2, 8, Set.of()));
        return new Snapshot(topology, commit, Map.of());
    }

    private Transaction<String> insert() {
        Row<String> row = WindowRefreshInput.decode(List.of("1970-01-01 00:01:00.001", "甲", "1.25"), true);
        return new Transaction<>(START, new Cut(1, 2, 12), 60001, Map.of(PART, 1),
                List.of(new Image<>(PART, 17, Operation.INSERT, row)));
    }

    @Test
    void firstSnapshotRequiresEmptyProofAndMatchingVisibleResult() {
        Snapshot start = initial();
        ContinuousWindowPolicy policy = ContinuousWindowPolicy.fromProperties(
                ContinuousWindowPolicyTest.options()).orElseThrow();
        var staged = WindowRefreshInput.stage(List.of(insert()), policy, start, 18, 2, 0, 50).orElseThrow();
        var empty = new WindowProgress(new Cut(1, 2, 0), start.checkpoint().next().state());
        var first = new Candidate<>(empty, staged.next(), staged.repairs(), staged.replacements(), 1);
        WindowCommit visible = new WindowCommit(2, 10, 0, 1, 0, first.next(), first.repairs());
        Assertions.assertThrows(IllegalStateException.class, () -> Snapshot.first(start.topology(), first, visible));
        Topology topology = Mockito.spy(start.topology());
        Mockito.doReturn(8L).when(topology).emptyStartTso();
        Snapshot snapshot = Snapshot.first(topology, first, visible);
        Assertions.assertEquals(5, snapshot.groups().size());
        Assertions.assertEquals(12, snapshot.checkpoint().next().cut().throughTso());
        Assertions.assertThrows(IllegalStateException.class, () -> Snapshot.first(topology, staged, visible));
        var wrongView = new WindowCommit(3, 10, 0, 1, 0, first.next(), first.repairs());
        Assertions.assertThrows(IllegalStateException.class, () -> Snapshot.first(topology, first, wrongView));
        var replay = new WindowCommit(2, 11, 10, 1, 8, first.next(), first.repairs());
        Assertions.assertThrows(IllegalStateException.class, () -> Snapshot.first(topology, first, replay));
        Mockito.doReturn(12L).when(topology).emptyStartTso();
        Assertions.assertThrows(IllegalStateException.class, () -> Snapshot.first(topology, first, visible));
    }

    @Test
    void refreshManagerPublishesOnlyMetadataForConsumedInputWithNoResultChanges() throws Exception {
        Snapshot start = initial();
        var options = ContinuousWindowPolicyTest.options();
        OlapTable source = Mockito.mock(OlapTable.class);
        Mockito.when(source.getId()).thenReturn(1L);
        Definition definition = new Definition(ContinuousWindowPolicy.fromProperties(options).orElseThrow(),
                source, null, List.of());
        Database db = Mockito.mock(Database.class);
        WindowProgress end = new WindowProgress(new Cut(1, 2, 12), start.checkpoint().next().state());
        Candidate<String> batch = new Candidate<>(start.checkpoint().next(), end,
                WindowRepairState.restore(2, 12, Set.of()), Map.of(), 1);
        WindowCommit visible = new WindowCommit(3, 10, 9, 1, 8, end, batch.repairs());
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.isReady()).thenReturn(true);
        Mockito.when(env.isMaster()).thenReturn(true);
        Mockito.when(env.getEpoch()).thenReturn(1L);
        MTMV view = Mockito.mock(MTMV.class);
        Mockito.when(view.getId()).thenReturn(3L);
        Mockito.when(view.getMvProperties()).thenReturn(options);
        Mockito.when(view.isIvmUniqueKeysTable()).thenReturn(true);
        WindowPublication pub = Mockito.mock(WindowPublication.class);
        Mockito.when(pub.visible()).thenReturn(start.checkpoint());
        Mockito.when(view.getWindowPublication()).thenReturn(pub);
        Mockito.when(view.publishWindowProgress(batch, 1, 9)).thenReturn(visible)
                .thenThrow(new IllegalStateException("journal unavailable"));
        IvmIncrRefreshContext context = Mockito.mock(IvmIncrRefreshContext.class);
        Mockito.when(context.getMtmv()).thenReturn(view);
        Mockito.when(context.getAuditStmt()).thenReturn("REFRESH");
        Mockito.when(context.getQueryIdConsumer()).thenReturn(id -> Assertions.fail("Unexpected result DML"));
        try (MockedStatic<Env> current = Mockito.mockStatic(Env.class);
                MockedStatic<WindowRefreshInput> input = Mockito.mockStatic(WindowRefreshInput.class)) {
            current.when(Env::getCurrentEnv).thenReturn(env);
            input.when(() -> WindowRefreshInput.read(null, db, definition, start, 12, 100, 0, 50))
                    .thenReturn(Optional.of(batch));
            IvmIncrRefreshManager manager = new IvmIncrRefreshManager();
            Snapshot next = manager.refreshWindow(context, definition, db, start, 12, 100, 0, 50).orElseThrow();
            Assertions.assertEquals(visible, next.checkpoint());
            Assertions.assertEquals(start.groups(), next.groups());
            Assertions.assertThrows(IllegalStateException.class,
                    () -> manager.refreshWindow(context, definition, db, start, 12, 100, 0, 50));
            Assertions.assertEquals(8, start.checkpoint().next().cut().throughTso());
            Mockito.verify(view, Mockito.never()).getNextSequencePrefix();
        }
    }

    @Test
    void preservesUtcNullAndExactDecimalImages() {
        Row<String> row = WindowRefreshInput.decode(Arrays.asList("1969-12-31 23:59:59.999", null, null), true);
        Assertions.assertEquals(new Row<String>(null, -1, null), row);
        Assertions.assertEquals(new Row<>("001", 0, null),
                WindowRefreshInput.decode(List.of("1970-01-01 00:00:00", "001"), false));
        Assertions.assertThrows(DateTimeParseException.class, () -> WindowRefreshInput.decode(
                List.of("2026-02-29 00:00:00.000", "x"), false));
        Assertions.assertThrows(DateTimeParseException.class, () -> WindowRefreshInput.decode(
                List.of("2024-02-29 00:00:00.0001", "x"), false));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> WindowRefreshInput.decode(Arrays.asList(null, "k", "0"), true));
    }

    @Test
    void pollingStagesAllHopsWithoutChangingVisibleSnapshot() {
        Snapshot snapshot = initial();
        ContinuousWindowPolicy policy = ContinuousWindowPolicy.fromProperties(
                ContinuousWindowPolicyTest.options()).orElseThrow();
        List<Transaction<String>> input = List.of(insert());
        Assertions.assertTrue(WindowRefreshInput.stage(input, policy, snapshot, 18, 2, 5, 54).isEmpty());
        var batch = WindowRefreshInput.stage(input, policy, snapshot, 18, 2, 5, 55).orElseThrow();
        Assertions.assertEquals(5, batch.replacements().size());
        Assertions.assertEquals(new State(1, 1, new BigDecimal("1.25")),
                batch.replacements().get(new Key<>("甲", 60000, 360000)).after().orElseThrow());
        Assertions.assertEquals(12, batch.next().cut().throughTso());
        Assertions.assertEquals(8, snapshot.checkpoint().next().cut().throughTso());
        Assertions.assertTrue(snapshot.groups().isEmpty());
    }

    @Test
    void onlyVisibleMatchingPublicationAdvancesCachedGroups() {
        ContinuousWindowPolicy policy = ContinuousWindowPolicy.fromProperties(
                ContinuousWindowPolicyTest.options()).orElseThrow();
        Snapshot start = initial();
        Candidate<String> batch = WindowRefreshInput.stage(List.of(insert()), policy, start, 18, 2, 0, 50)
                .orElseThrow();
        WindowCommit visible = new WindowCommit(3, 10, 9, 1, 8, batch.next(), batch.repairs());
        Snapshot updated = start.advance(batch, visible);
        Assertions.assertEquals(5, updated.groups().size());
        Assertions.assertTrue(start.groups().isEmpty());
        Assertions.assertThrows(IllegalStateException.class, () -> updated.advance(batch, visible));
        Snapshot inconsistent = new Snapshot(start.topology(), start.checkpoint(), updated.groups());
        Assertions.assertThrows(IllegalStateException.class, () -> inconsistent.advance(batch, visible));
        Key<String> key = updated.groups().keySet().iterator().next();
        WindowProgress end = new WindowProgress(new Cut(1, 2, 16), batch.next().state());
        WindowRepairState<String> repairs = WindowRepairState.restore(2, 16, Set.of());
        var removal = new Replacement(Optional.of(updated.groups().get(key)), Optional.empty());
        var deleted = new Candidate<>(batch.next(), end, repairs, Map.of(key, removal), 1);
        WindowCommit confirmed = new WindowCommit(3, 12, 10, 1, 12, end, repairs);
        Assertions.assertFalse(updated.advance(deleted, confirmed).groups().containsKey(key));
        Assertions.assertTrue(updated.groups().containsKey(key));
    }

    @Test
    void rejectsDifferentTopologyAndExpansionOverBudget() {
        Snapshot snapshot = initial();
        Assertions.assertThrows(IllegalArgumentException.class, () -> new Snapshot(
                new Topology(1, 4, 1, 2, 3, 1, 1, Map.of()), snapshot.checkpoint(), Map.of()));
        Map<String, String> options = ContinuousWindowPolicyTest.options();
        options.put("ivm_window.max_state_keys", "4");
        ContinuousWindowPolicy policy = ContinuousWindowPolicy.fromProperties(options).orElseThrow();
        Assertions.assertThrows(IllegalStateException.class,
                () -> WindowRefreshInput.stage(List.of(insert()), policy, snapshot, 18, 2, 0, 100));
    }
}

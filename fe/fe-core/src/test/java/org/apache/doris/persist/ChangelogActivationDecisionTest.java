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

import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.common.Config;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.io.Writable;
import org.apache.doris.persist.ChangelogSwitchInfo.ActivationDecision;
import org.apache.doris.journal.Journal;
import org.apache.doris.journal.JournalBatch;
import org.apache.doris.persist.ChangelogSwitchInfo.ActivationDecision.Replay;
import org.apache.doris.persist.ChangelogSwitchInfo.Placement;
import org.apache.doris.persist.ChangelogSwitchInfo.ReplicaPair;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.thrift.TChangelogWriteColumnMapping;
import org.apache.doris.thrift.TChangelogWriteColumnMappings;
import org.apache.doris.transaction.ChangelogWriteMapping;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.tso.TSOTimestamp;

import com.google.gson.JsonObject;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;

public class ChangelogActivationDecisionTest {
    public static byte[] drain(java.util.concurrent.BlockingQueue<EditLog.EditLogItem> queue,
            EditLog.EditLogItem expected) {
        var batch = new ArrayList<EditLog.EditLogItem>();
        queue.drainTo(batch);
        EditLog.ActivationSlot.filter(batch);
        if (expected == null) {
            Assertions.assertTrue(batch.isEmpty());
            return null;
        }
        Assertions.assertEquals(List.of(expected), batch);
        return expected.entity.getBinaryData();
    }

    public static void confirm(EditLog.EditLogItem item) throws Exception {
        Journal journal = Mockito.mock(Journal.class);
        Mockito.when(journal.write(Mockito.any(JournalBatch.class))).thenReturn(101L);
        EditLog.persistEditBatch(journal, List.of(item));
        Assertions.assertTrue(item.finished);
        Assertions.assertEquals(101L, item.await());
    }

    // Force two physical writes. The exception can precede either write or follow
    // the last durable write, before the flusher acknowledges either producer.
    public static List<byte[]> interruptFlush(EditLog.EditLogItem activation, TransactionState txn,
            int durableEntries) throws Exception {
        var entity = JournalBatch.serialize(OperationType.OP_UPSERT_TRANSACTION_STATE, txn);
        var commit = new EditLog.EditLogItem(entity.getOpCode(), entity);
        List<byte[]> durable = new ArrayList<>();
        Journal journal = Mockito.mock(Journal.class);
        Mockito.when(journal.write(Mockito.any(JournalBatch.class))).thenAnswer(call -> {
            JournalBatch batch = call.getArgument(0);
            Assertions.assertEquals(1, batch.getJournalEntities().size());
            var expected = durable.isEmpty() ? activation : commit;
            Assertions.assertSame(expected.entity, batch.getJournalEntities().get(0));
            if (durable.size() < durableEntries) {
                durable.add(expected.entity.getBinaryData().clone());
            }
            if (expected == commit || durableEntries == 0) {
                throw new IOException("interrupted journal confirmation");
            }
            return 101L;
        });
        int limit = Config.batch_edit_log_max_item_num;
        try {
            Config.batch_edit_log_max_item_num = 1;
            Assertions.assertThrows(IOException.class,
                    () -> EditLog.persistEditBatch(journal, List.of(activation, commit)));
        } finally {
            Config.batch_edit_log_max_item_num = limit;
        }
        Assertions.assertEquals(durableEntries, durable.size());
        for (var item : List.of(activation, commit)) {
            Assertions.assertFalse(item.finished);
            Assertions.assertEquals(-1, item.logId);
        }
        return durable;
    }

    @Test
    void inFlightFlushKeepsReceiptPrivateAndAssignsAdjacentIds() throws Exception {
        var queue = new ArrayBlockingQueue<EditLog.EditLogItem>(4);
        var activation = JournalBatch.serialize(OperationType.OP_CHANGELOG_ACTIVATION, out -> out.writeLong(1));
        var ordinary = JournalBatch.serialize(OperationType.OP_CHANGELOG_SWITCH_INTENT, out -> out.writeLong(2));
        var first = new EditLog.EditLogItem(ordinary.getOpCode(), ordinary);
        var last = new EditLog.EditLogItem(ordinary.getOpCode(), ordinary);
        queue.add(first);
        var entered = new java.util.concurrent.CountDownLatch(1);
        var resume = new java.util.concurrent.CountDownLatch(1);
        var worker = java.util.concurrent.Executors.newSingleThreadExecutor();
        try (var pending = EditLog.ActivationSlot.offer(queue, activation);
                var accepted = EditLog.ActivationSlot.offer(queue, activation)) {
            var item = accepted.accept();
            queue.add(last);
            var batch = new ArrayList<EditLog.EditLogItem>();
            queue.drainTo(batch);
            EditLog.ActivationSlot.filter(batch);
            Journal journal = Mockito.mock(Journal.class);
            Mockito.when(journal.write(Mockito.any(JournalBatch.class))).thenAnswer(call -> {
                JournalBatch write = call.getArgument(0);
                Assertions.assertEquals(List.of(ordinary, activation, ordinary), write.getJournalEntities());
                entered.countDown();
                Assertions.assertTrue(resume.await(10, java.util.concurrent.TimeUnit.SECONDS));
                return 100L;
            });
            var flush = worker.submit(() -> {
                EditLog.persistEditBatch(journal, batch);
                return true;
            });
            Assertions.assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS));
            Assertions.assertFalse(accepted.receipt().isDurable());
            Assertions.assertFalse(item.finished);
            Assertions.assertNull(pending.accept());
            resume.countDown();
            Assertions.assertTrue(flush.get(5, java.util.concurrent.TimeUnit.SECONDS));
            Assertions.assertTrue(accepted.receipt().isDurable());
            Assertions.assertFalse(pending.receipt().isDurable());
            Assertions.assertEquals(100, first.await());
            Assertions.assertEquals(101, item.await());
            Assertions.assertEquals(102, last.await());
        } finally {
            resume.countDown();
            worker.shutdownNow();
        }
    }

    @Test
    void journalFailureNeverPublishesOrAssignsAnId() throws Exception {
        var queue = new ArrayBlockingQueue<EditLog.EditLogItem>(1);
        var activation = JournalBatch.serialize(OperationType.OP_CHANGELOG_ACTIVATION, out -> out.writeLong(1));
        try (var slot = EditLog.ActivationSlot.offer(queue, activation)) {
            var item = slot.accept();
            Journal journal = Mockito.mock(Journal.class);
            Mockito.when(journal.write(Mockito.any(JournalBatch.class))).thenThrow(new java.io.IOException("lost"));
            Assertions.assertThrows(java.io.IOException.class,
                    () -> EditLog.persistEditBatch(journal, List.of(queue.remove())));
            Assertions.assertFalse(slot.receipt().isDurable());
            Assertions.assertFalse(item.finished);
            Assertions.assertEquals(-1, item.logId);
        }
    }

    @Test
    void idleFlushDoesNotPreemptTheOnlyActivationBeforeItsWriterArrives() throws Exception {
        var queue = new ArrayBlockingQueue<EditLog.EditLogItem>(2);
        var activation = JournalBatch.serialize(OperationType.OP_CHANGELOG_ACTIVATION, out -> out.writeLong(1));
        var ordinary = JournalBatch.serialize(OperationType.OP_CHANGELOG_SWITCH_INTENT, out -> out.writeLong(2));
        var first = new EditLog.EditLogItem(ordinary.getOpCode(), ordinary);
        var next = new EditLog.EditLogItem(ordinary.getOpCode(), ordinary);
        var batch = new ArrayList<EditLog.EditLogItem>();
        queue.add(first);
        try (var slot = EditLog.ActivationSlot.offer(queue, activation)) {
            var tail = EditLog.collectEdits(queue, batch, null, 2);
            Assertions.assertEquals(List.of(first), batch);
            Assertions.assertNotNull(tail);
            Assertions.assertSame(tail, slot.accept());
            Assertions.assertFalse(slot.receipt().isDurable());
            queue.add(next);
            batch.clear();
            Assertions.assertNull(EditLog.collectEdits(queue, batch, tail, 2));
            Assertions.assertEquals(List.of(tail, next), batch);
            Journal journal = Mockito.mock(Journal.class);
            Mockito.when(journal.write(Mockito.any(JournalBatch.class))).thenReturn(101L);
            EditLog.persistEditBatch(journal, batch);
            Assertions.assertTrue(slot.receipt().isDurable());
            Assertions.assertEquals(101, tail.await());
            Assertions.assertEquals(102, next.await());
        }
    }

    @Test
    void arrivingWriterDiscardsPendingTailWithoutWaitingForActivation() throws Exception {
        var queue = new ArrayBlockingQueue<EditLog.EditLogItem>(1);
        var activation = JournalBatch.serialize(OperationType.OP_CHANGELOG_ACTIVATION, out -> out.writeLong(1));
        var ordinary = JournalBatch.serialize(OperationType.OP_CHANGELOG_SWITCH_INTENT, out -> out.writeLong(2));
        var writer = new EditLog.EditLogItem(ordinary.getOpCode(), ordinary);
        var batch = new ArrayList<EditLog.EditLogItem>();
        try (var slot = EditLog.ActivationSlot.offer(queue, activation)) {
            var tail = EditLog.collectEdits(queue, batch, null, 1);
            Assertions.assertNotNull(tail);
            Assertions.assertTrue(batch.isEmpty());
            queue.add(writer);
            Assertions.assertNull(EditLog.collectEdits(queue, batch, tail, 1));
            Assertions.assertEquals(List.of(writer), batch);
            Assertions.assertNull(slot.accept());
            Assertions.assertFalse(slot.receipt().isDurable());
        }
    }

    @Test
    void idleTailExpiresAfterOneEmptyPollAndCannotResurrect() throws Exception {
        var queue = new ArrayBlockingQueue<EditLog.EditLogItem>(1);
        var activation = JournalBatch.serialize(OperationType.OP_CHANGELOG_ACTIVATION, out -> out.writeLong(1));
        var batch = new ArrayList<EditLog.EditLogItem>();
        try (var slot = EditLog.ActivationSlot.offer(queue, activation)) {
            var tail = EditLog.collectEdits(queue, batch, null, 1);
            Assertions.assertNotNull(tail);
            Assertions.assertNull(EditLog.collectEdits(queue, batch, tail, 1));
            Assertions.assertTrue(batch.isEmpty());
            Assertions.assertNull(slot.accept());
        }
    }

    @Test
    void flusherCancelsOnlyUnconfirmedEntriesAndPreservesWriterOrder() throws Exception {
        var queue = new ArrayBlockingQueue<EditLog.EditLogItem>(5);
        var activation = JournalBatch.serialize(OperationType.OP_CHANGELOG_ACTIVATION, out -> out.writeLong(1));
        var ordinary = JournalBatch.serialize(OperationType.OP_CHANGELOG_SWITCH_INTENT, out -> out.writeLong(2));
        var first = new EditLog.EditLogItem(ordinary.getOpCode(), ordinary);
        var last = new EditLog.EditLogItem(ordinary.getOpCode(), ordinary);
        Assertions.assertThrows(IllegalArgumentException.class, () -> EditLog.ActivationSlot.offer(queue, ordinary));
        queue.add(first);
        try (var pending = EditLog.ActivationSlot.offer(queue, activation);
                var accepted = EditLog.ActivationSlot.offer(queue, activation)) {
            var item = accepted.accept();
            Assertions.assertNotNull(item);
            Assertions.assertNull(accepted.accept());
            var cancelled = EditLog.ActivationSlot.offer(queue, activation);
            cancelled.close();
            queue.add(last);
            Assertions.assertNull(EditLog.ActivationSlot.offer(queue, activation));
            var batch = new ArrayList<EditLog.EditLogItem>();
            queue.drainTo(batch);
            var unconfirmed = batch.get(1);
            EditLog.ActivationSlot.filter(batch);
            Assertions.assertEquals(List.of(first, item, last), batch);
            Assertions.assertNull(pending.accept());
            Assertions.assertNull(cancelled.accept());
            Assertions.assertThrows(IllegalStateException.class, unconfirmed::await);
        }
    }

    private static final long START = TSOTimestamp.composeRealTso(10000, 1);
    private static final Map<Long, Long> CUT = Map.of(4L, 12L, 5L, 81L);
    private static final Map<Long, Long> COMMITTED = Map.of(4L, 15L, 5L, 81L);
    private static final Map<Long, Long> COVERAGE = Map.of(41L, 15L, 42L, 15L, 51L, 81L);

    private static final Map<Long, Long> LAST = Map.of(4L, START + 3);

    private ChangelogSwitchInfo preparing(long job) {
        ChangelogWriteMapping mapping = ChangelogWriteMapping.fromThrift(new TChangelogWriteColumnMappings()
                .setNeedHistoricalValue(false).setEntries(List.of(new TChangelogWriteColumnMapping()
                        .setSourceColumnUniqueId(1).setCurrentColumnUniqueId(8))));
        Placement placement = new Placement(6, Map.of(4L, "p4", 5L, "p5"), Map.of(
                41L, new ReplicaPair(4, 40, 9, 309, 140, 141),
                42L, new ReplicaPair(4, 40, 10, 310, 140, 142),
                51L, new ReplicaPair(5, 50, 9, 309, 150, 151)), 3, mapping);
        return new ChangelogSwitchInfo(1, 2, job, 0, 7, Map.of(4L, 10L, 5L, 81L),
                new ChangelogConfig(), new ChangelogConfig(true, 86400, false)).withPlacement(placement);
    }

    private ChangelogSwitchInfo frozen() {
        return preparing(20).prepared().withFrozenCut(START, CUT);
    }

    private ActivationDecision decision(ChangelogSwitchInfo job) {
        return new ActivationDecision(job, 3, 6, COMMITTED, COVERAGE, LAST);
    }

    private DataInputStream input(ByteArrayOutputStream bytes) {
        return new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
    }

    private ActivationDecision reload(ActivationDecision decision) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        decision.write(new DataOutputStream(bytes));
        return ActivationDecision.read(input(bytes));
    }

    @Test
    void duplicateReplayKeepsTheOriginalTimeAndRejectsCancellationAndReplacement() throws Exception {
        ChangelogSwitchInfo job = frozen();
        Map<Long, Long> committed = new HashMap<>(COMMITTED);
        Map<Long, Long> coverage = new HashMap<>(COVERAGE);
        ActivationDecision first = new ActivationDecision(job, 3, 6, committed, coverage, LAST);
        committed.put(4L, 16L);
        coverage.put(41L, 16L);
        coverage.put(42L, 16L);
        ChangelogSwitchInfo restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(job), ChangelogSwitchInfo.class);
        Replay replay = new Replay(restored);
        ActivationDecision durable = reload(first);
        Assertions.assertFalse(replay.apply(durable, committed));
        Assertions.assertNull(replay.getDecision());
        Assertions.assertTrue(replay.apply(durable, COMMITTED));
        Assertions.assertEquals(START, durable.getStartTso());
        Assertions.assertEquals(LAST, durable.getLastCommits());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> durable.getLastCommits().clear());
        Assertions.assertFalse(replay.apply(new ActivationDecision(job, 3, 6, COMMITTED, COVERAGE,
                Map.of(4L, START + 4)), COMMITTED));
        Assertions.assertEquals(20, durable.getPeriodId());
        Assertions.assertEquals(3, durable.getBaseIndexId());
        Assertions.assertEquals(6, durable.getCompanionIndexId());
        Assertions.assertEquals(job.getPlacement(), durable.getPlacement());
        Assertions.assertEquals(job.getTarget(), durable.getTarget());
        Assertions.assertEquals(COMMITTED, durable.getCommitted());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> durable.getCommitted().clear());
        Assertions.assertTrue(replay.apply(reload(first), committed));
        Assertions.assertFalse(replay.apply(new ActivationDecision(job, 3, 6, committed, coverage, LAST), committed));
        Assertions.assertFalse(replay.apply(job.cancelled()));
        Assertions.assertFalse(replay.apply(job.cancelled(ChangelogSwitchInfo.CancelReason.TIMEOUT)));
        Assertions.assertSame(durable, replay.getDecision());
    }

    @Test
    void restoredActivationRejectsLateCleanupAndKeepsItsBoundaryAfterMoreCommits() throws Exception {
        ChangelogSwitchInfo job = frozen();
        ActivationDecision image = reload(decision(job));
        Replay restored = new Replay(image);
        Map<Long, Long> latest = Map.of(4L, 27L, 5L, 92L);
        Assertions.assertTrue(restored.apply(reload(decision(job)), latest));
        Assertions.assertFalse(restored.apply(job.cancelled()));
        Assertions.assertFalse(restored.apply(job.cancelled().cleaned()));
        Assertions.assertFalse(restored.apply(preparing(21)));
        Assertions.assertSame(image, restored.getDecision());
        Assertions.assertEquals(START, restored.getDecision().getStartTso());
        Assertions.assertEquals(COMMITTED, restored.getDecision().getCommitted());
    }

    @Test
    void activationRequiresTheExactPreparedJobAndCut() throws Exception {
        ChangelogSwitchInfo initial = preparing(20);
        ChangelogSwitchInfo pending = initial.prepared();
        ChangelogSwitchInfo job = pending.withFrozenCut(START, CUT);
        ActivationDecision value = reload(decision(job));
        Assertions.assertThrows(IllegalArgumentException.class, () -> decision(initial));
        Assertions.assertThrows(IllegalArgumentException.class, () -> decision(pending));
        Assertions.assertThrows(IllegalArgumentException.class, () -> decision(job.cancelled()));
        Replay replay = new Replay(initial);
        Assertions.assertFalse(replay.apply(value, COMMITTED));
        Assertions.assertTrue(replay.apply(pending));
        Assertions.assertFalse(replay.apply(value, COMMITTED));
        Assertions.assertTrue(replay.apply(job));
        Assertions.assertFalse(replay.apply(decision(pending.withFrozenCut(START + 1, CUT)), COMMITTED));
        Assertions.assertFalse(replay.apply(new ActivationDecision(pending.withFrozenCut(START, COMMITTED),
                3, 6, COMMITTED, COVERAGE, Map.of()), COMMITTED));
        Assertions.assertTrue(replay.apply(job.cancelled()));
        Assertions.assertFalse(replay.apply(value, COMMITTED));
        Assertions.assertTrue(replay.apply(job.cancelled().cleaned()));
        ChangelogSwitchInfo next = preparing(21);
        Assertions.assertTrue(replay.apply(next));
        Assertions.assertTrue(replay.apply(next.prepared()));
        Assertions.assertTrue(replay.apply(next.prepared().withFrozenCut(START + 1, CUT)));
        Assertions.assertFalse(replay.apply(value, COMMITTED));
        Assertions.assertNull(replay.getDecision());
    }

    @Test
    void everyPartitionAndEveryFrozenReplicaMustCoverExactlyTheCommittedVersion() {
        ChangelogSwitchInfo job = frozen();
        Assertions.assertThrows(IllegalArgumentException.class, () -> new ActivationDecision(job, 7, 6,
                COMMITTED, COVERAGE, LAST));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new ActivationDecision(job, 3, 7,
                COMMITTED, COVERAGE, LAST));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new ActivationDecision(job, 3, 6,
                Map.of(4L, 15L), COVERAGE, LAST));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new ActivationDecision(job, 3, 6,
                Map.of(4L, 11L, 5L, 81L), Map.of(41L, 11L, 42L, 11L, 51L, 81L), LAST));
        for (Map<Long, Long> incomplete : List.of(Map.of(41L, 15L, 51L, 81L),
                Map.of(41L, 15L, 42L, 14L, 51L, 81L), Map.of(41L, 15L, 42L, 16L, 51L, 81L),
                Map.of(41L, 15L, 42L, 15L, 51L, 81L, 52L, 81L))) {
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> new ActivationDecision(job, 3, 6, COMMITTED, incomplete, LAST));
        }
    }

    private ActivationDecision readJson(JsonObject json) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        Text.writeString(new DataOutputStream(bytes), json.toString());
        return ActivationDecision.read(input(bytes));
    }

    @Test
    void malformedImagesCannotBypassValidationOrChangeReplicaOwnership() throws Exception {
        ChangelogSwitchInfo job = frozen();
        JsonObject image = GsonUtils.GSON.toJsonTree(decision(job)).getAsJsonObject();
        for (String field : List.of("activationVersion", "startTso", "periodId", "baseIndexId", "companionIndexId")) {
            JsonObject edited = image.deepCopy();
            edited.addProperty(field, 99L);
            Assertions.assertThrows(IOException.class, () -> readJson(edited));
        }
        for (Map<Long, Long> invalid : List.of(Map.<Long, Long>of(), Map.of(4L, START - 1),
                Map.of(4L, Long.MAX_VALUE), Map.of(4L, START, 5L, START), Map.of(4L, START, 6L, START))) {
            JsonObject stale = image.deepCopy();
            stale.add("lastCommits", GsonUtils.GSON.toJsonTree(invalid));
            Assertions.assertThrows(IOException.class, () -> readJson(stale));
        }
        JsonObject old = image.deepCopy();
        old.getAsJsonObject("prepared").remove("frozenCut");
        Assertions.assertThrows(IOException.class, () -> readJson(old));
        JsonObject wrongPeriod = image.deepCopy();
        wrongPeriod.getAsJsonObject("prepared").addProperty("period", 19L);
        Assertions.assertThrows(IOException.class, () -> readJson(wrongPeriod));
        JsonObject missing = image.deepCopy();
        missing.getAsJsonObject("continuousThrough").remove("42");
        Assertions.assertThrows(IOException.class, () -> readJson(missing));
        JsonObject moved = image.deepCopy();
        moved.getAsJsonObject("prepared").getAsJsonObject("placement").getAsJsonObject("pairs")
                .getAsJsonObject("41").addProperty("path", 999L);
        Assertions.assertFalse(new Replay(job).apply(readJson(moved), COMMITTED));
        JsonObject changed = image.deepCopy();
        changed.addProperty("startTso", START + 1);
        changed.getAsJsonObject("prepared").getAsJsonObject("frozenCut").addProperty("lowerBound", START + 1);
        Assertions.assertFalse(new Replay(job).apply(readJson(changed), COMMITTED));
    }

    @Test
    void activationIsNotAnIntentOrAnExistingJournalPayload() throws Exception {
        Assertions.assertFalse(Writable.class.isAssignableFrom(ActivationDecision.class));
        Assertions.assertFalse(ChangelogSwitchInfo.class.isAssignableFrom(ActivationDecision.class));
        ChangelogSwitchInfo job = frozen();
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        decision(job).write(new DataOutputStream(bytes));
        ChangelogSwitchInfo wrongType = ChangelogSwitchInfo.read(input(bytes));
        Assertions.assertFalse(wrongType.follows(null));
        Assertions.assertFalse(wrongType.follows(job));
        bytes.reset();
        job.write(new DataOutputStream(bytes));
        Assertions.assertThrows(IOException.class, () -> ActivationDecision.read(input(bytes)));
    }
}

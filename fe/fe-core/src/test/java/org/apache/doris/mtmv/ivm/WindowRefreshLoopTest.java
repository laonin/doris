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

import org.apache.doris.mtmv.ivm.window.WindowRefreshInput.Snapshot;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.Optional;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

class WindowRefreshLoopTest {
    private final ScheduledExecutorService executor = Mockito.mock(ScheduledExecutorService.class);
    private final ScheduledFuture<?> future = Mockito.mock(ScheduledFuture.class);

    private Runnable start(WindowRefreshLoop loop) {
        ArgumentCaptor<Runnable> timer = ArgumentCaptor.forClass(Runnable.class);
        Mockito.doReturn(future).when(executor).scheduleWithFixedDelay(timer.capture(),
                Mockito.eq(50L), Mockito.eq(50L), Mockito.eq(TimeUnit.MILLISECONDS));
        loop.start(executor);
        return timer.getValue();
    }

    @Test
    void cannotRelinquishAnUnacknowledgedAttemptAsClean() {
        WindowPendingInsert pending = Mockito.mock(WindowPendingInsert.class);
        WindowRefreshLoop loop = new WindowRefreshLoop(50, (previous, ready, now) -> {
            throw pending;
        });
        start(loop).run();
        Assertions.assertTrue(loop.drain().isCompletedExceptionally());
    }

    @Test
    void lostAcknowledgementPollsOnlyTheOriginalReceipt() throws Exception {
        WindowPendingInsert pending = Mockito.mock(WindowPendingInsert.class);
        Snapshot next = Mockito.mock(Snapshot.class);
        Mockito.when(pending.recover(null)).thenReturn(Optional.empty()).thenReturn(Optional.of(next));
        Mockito.when(pending.isResolved()).thenReturn(false, true);
        AtomicInteger polls = new AtomicInteger();
        WindowRefreshLoop loop = new WindowRefreshLoop(50, (previous, ready, now) -> {
            if (polls.incrementAndGet() == 1) {
                throw pending;
            }
            Assertions.assertSame(next, previous);
            return Optional.empty();
        });
        Runnable timer = start(loop);
        timer.run();
        timer.run();
        Assertions.assertTrue(loop.visible().isEmpty());
        timer.run();
        Assertions.assertSame(next, loop.visible().orElseThrow());
        Assertions.assertEquals(1, polls.get());
        timer.run();
        Assertions.assertEquals(2, polls.get());
        Mockito.verify(pending, Mockito.times(2)).recover(null);
        Assertions.assertTrue(loop.failure().isEmpty());
    }

    @Test
    void unresolvedAttemptStopsWithoutResubmission() throws Exception {
        WindowPendingInsert pending = Mockito.mock(WindowPendingInsert.class);
        Mockito.when(pending.recover(null)).thenThrow(new IllegalStateException("unknown"));
        AtomicInteger polls = new AtomicInteger();
        WindowRefreshLoop loop = new WindowRefreshLoop(50, (previous, ready, now) -> {
            polls.incrementAndGet();
            throw pending;
        });
        Runnable timer = start(loop);
        timer.run();
        timer.run();
        timer.run();
        Assertions.assertEquals(1, polls.get());
        Assertions.assertTrue(loop.failure().isPresent());
    }

    @Test
    void lostFinalNotificationIsRecoveredWithoutReplayingThePreviousBatch() {
        Snapshot first = Mockito.mock(Snapshot.class);
        Snapshot second = Mockito.mock(Snapshot.class);
        AtomicInteger calls = new AtomicInteger();
        Runnable[] timer = new Runnable[1];
        WindowRefreshLoop loop = new WindowRefreshLoop(50, (previous, ready, now) -> {
            Assertions.assertTrue(ready <= now);
            if (calls.getAndIncrement() == 0) {
                Assertions.assertNull(previous);
                timer[0].run();
                return Optional.of(first);
            }
            Assertions.assertSame(first, previous);
            return Optional.of(second);
        });
        timer[0] = start(loop);
        Assertions.assertThrows(IllegalStateException.class, () -> loop.start(executor));
        loop.signal();
        loop.signal();
        ArgumentCaptor<Runnable> wake = ArgumentCaptor.forClass(Runnable.class);
        Mockito.verify(executor).execute(wake.capture());
        Assertions.assertEquals(0, calls.get());
        wake.getValue().run();
        Assertions.assertSame(first, loop.visible().orElseThrow());
        timer[0].run();
        Assertions.assertSame(second, loop.visible().orElseThrow());
        loop.close();
        loop.signal();
        timer[0].run();
        Assertions.assertEquals(2, calls.get());
        Assertions.assertTrue(loop.failure().isEmpty());
        Mockito.verify(future).cancel(false);
    }

    @Test
    void anUncertainCommitStopsBothTriggersAndPreservesTheLastKnownSnapshot() {
        Snapshot first = Mockito.mock(Snapshot.class);
        Exception error = new Exception("visibility unknown");
        AtomicInteger calls = new AtomicInteger();
        WindowRefreshLoop loop = new WindowRefreshLoop(50, (previous, ready, now) -> {
            if (calls.getAndIncrement() == 0) {
                return Optional.of(first);
            }
            throw error;
        });
        Runnable timer = start(loop);
        timer.run();
        timer.run();
        timer.run();
        loop.signal();
        Mockito.verify(executor, Mockito.never()).execute(Mockito.any());
        Assertions.assertEquals(2, calls.get());
        Assertions.assertSame(first, loop.visible().orElseThrow());
        Assertions.assertSame(error, loop.failure().orElseThrow());
        Mockito.verify(future).cancel(false);
    }

    @Test
    void closedExecutorCannotFailTheSourceCommit() {
        Mockito.doThrow(new RejectedExecutionException()).when(executor).execute(Mockito.any());
        WindowRefreshLoop loop = new WindowRefreshLoop(50, (previous, ready, now) -> Assertions.fail());
        Runnable timer = start(loop);
        Assertions.assertDoesNotThrow(loop::signal);
        timer.run();
        Assertions.assertInstanceOf(RejectedExecutionException.class, loop.failure().orElseThrow());
        Assertions.assertThrows(IllegalStateException.class, () -> loop.start(executor));
    }
}

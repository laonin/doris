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

import org.apache.doris.catalog.MTMV;
import org.apache.doris.mtmv.ivm.window.WatermarkState;
import org.apache.doris.mtmv.ivm.window.WindowCommit;
import org.apache.doris.mtmv.ivm.window.WindowProgress;
import org.apache.doris.mtmv.ivm.window.WindowPublication;
import org.apache.doris.mtmv.ivm.window.WindowRecovery;
import org.apache.doris.mtmv.ivm.window.WindowRepairState;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Cut;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Optional;
import java.util.Set;

class WindowCatalogRecoveryTest {
    private static void install(MTMV view, WindowPublication publication) {
        view.writeLock();
        try {
            view.installWindowPublication(publication);
        } finally {
            view.writeUnlock();
        }
    }

    private static WindowCommit result(String identity) {
        WindowProgress next = new WindowProgress(new Cut(5, 3, 8),
                WatermarkState.empty().registerPartition(9, 9, 0));
        return new WindowCommit(3, 11, 0, 6, 0, next, WindowRepairState.restore(3, 8, Set.of()), identity);
    }

    @Test
    void distinguishPristineRegisteredPendingAndVisibleTargets() throws Exception {
        MTMV view = new MTMV();
        view.setId(3);
        WindowCommit result = result("a1".repeat(32));
        try (var recovery = Mockito.mockStatic(WindowRecovery.class)) {
            recovery.when(() -> WindowRecovery.pendingResult(view, 7)).thenReturn(Optional.empty());
            Assertions.assertNull(WindowCatalogRecovery.checkpoint(view, 7));
            WindowPublication publishing = WindowPublication.empty().advance(result.encode(), 11, 3, false);
            install(view, publishing);
            Assertions.assertThrows(IllegalStateException.class, () -> WindowCatalogRecovery.checkpoint(view, 7));
            recovery.when(() -> WindowRecovery.pendingResult(view, 7))
                    .thenReturn(Optional.of(new WindowRecovery.Attempt(1, null, result)));
            Assertions.assertThrows(WindowCatalogRecovery.Pending.class,
                    () -> WindowCatalogRecovery.checkpoint(view, 7));
            recovery.when(() -> WindowRecovery.pendingResult(view, 7)).thenReturn(Optional.empty());
            install(view, publishing.advance(result.encode(), 11, 3, true));
            Assertions.assertEquals(result.encode(), WindowCatalogRecovery.checkpoint(view, 7).encode());
            Assertions.assertThrows(IllegalStateException.class, () -> WindowCatalogRecovery.checkpoint(view, 5));
        }
    }

    @Test
    void legacyCheckpointCannotBeMistakenForANewTarget() throws Exception {
        MTMV view = new MTMV();
        view.setId(3);
        String legacy = result(null).encode();
        try (var recovery = Mockito.mockStatic(WindowRecovery.class)) {
            recovery.when(() -> WindowRecovery.pendingResult(view, 7)).thenReturn(Optional.empty());
            install(view, WindowPublication.empty().advance(legacy, 11, 3, false)
                    .advance(legacy, 11, 3, true));
            Assertions.assertThrows(IllegalStateException.class, () -> WindowCatalogRecovery.checkpoint(view, 7));
        }
    }
}

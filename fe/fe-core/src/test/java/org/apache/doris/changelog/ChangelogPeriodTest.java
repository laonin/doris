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

package org.apache.doris.changelog;

import org.apache.doris.common.Pair;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.tso.TSOTimestamp;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class ChangelogPeriodTest {
    private static final long BEFORE = TSOTimestamp.composeRealTso(10_000L, 6L);
    private static final long START = TSOTimestamp.composeRealTso(10_000L, 7L);
    private static final long AFTER = TSOTimestamp.composeRealTso(10_000L, 8L);
    private static final long CUTOFF = TSOTimestamp.calculateCutoff(TSOTimestamp.composePhysicalTimestamp(11_000L), 1L);

    @Test
    void testInclusiveStartPreservesLogicalCounter() {
        Assertions.assertEquals(Pair.of(START, AFTER),
                ChangelogUtils.resolveScanRange(Pair.of(START, AFTER), 2L, START, null, true));
        Assertions.assertEquals(Pair.of(AFTER, null),
                ChangelogUtils.resolveScanRange(Pair.of(AFTER, null), 2L, START, null, false));
        assertRequiresSnapshot(BEFORE, AFTER, null, false);
        assertRequiresSnapshot(0L, null, null, true);
    }

    @Test
    void testGapTakesPrecedenceOverTtlClippingAndExpiry() {
        assertRequiresSnapshot(BEFORE, null, CUTOFF, false);
        assertRequiresSnapshot(BEFORE, null, CUTOFF, true);
    }

    @Test
    void testExclusiveEndMustReachCurrentPeriod() {
        assertRequiresSnapshot(null, BEFORE, null, false);
        assertRequiresSnapshot(null, START, CUTOFF, true);
        assertRequiresSnapshot(BEFORE, START, null, true);
        Assertions.assertEquals(Pair.of(START, AFTER),
                ChangelogUtils.resolveScanRange(Pair.of(null, AFTER), 2L, START, null, true));
    }

    @Test
    void testOmittedStartUsesLaterOfPeriodAndRetention() {
        Assertions.assertEquals(Pair.of(START, null),
                ChangelogUtils.resolveScanRange(Pair.of(null, null), 2L, START, 0L, true));
        Assertions.assertEquals(Pair.of(TSOTimestamp.composePhysicalTimestamp(10_001L), null),
                ChangelogUtils.resolveScanRange(Pair.of(null, null), 2L, START, CUTOFF, true));
    }

    @Test
    void testExpiredOffsetWithinCurrentPeriodUsesScanPolicy() {
        Assertions.assertEquals(Pair.of(TSOTimestamp.nextTso(CUTOFF), null),
                ChangelogUtils.resolveScanRange(Pair.of(START, null), 2L, START, CUTOFF, false));
        AnalysisException expired = Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogUtils.resolveScanRange(Pair.of(START, null), 2L, START, CUTOFF, true));
        Assertions.assertTrue(expired.getMessage().contains(ChangelogUtils.CHANGELOG_OFFSET_EXPIRED));
    }

    @Test
    void testPeriodRequiresRealStart() {
        Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogUtils.resolveScanRange(Pair.of(null, null), 0L, START, null, false));
        Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogUtils.resolveScanRange(Pair.of(null, null), -1L, 0L, null, false));
        for (long invalid : new long[] {-1L, 0L, TSOTimestamp.UNBOUNDED_TSO}) {
            Assertions.assertThrows(AnalysisException.class,
                    () -> ChangelogUtils.resolveScanRange(Pair.of(null, null), 1L, invalid, null, false));
        }
        Assertions.assertEquals(Pair.of(TSOTimestamp.MAX_REAL_TSO, TSOTimestamp.UNBOUNDED_TSO),
                ChangelogUtils.resolveScanRange(Pair.of(null, TSOTimestamp.UNBOUNDED_TSO),
                        1L, TSOTimestamp.MAX_REAL_TSO, null, false));
    }

    @Test
    void testLegacyPeriodKeepsOriginalBoundsAndTtlPolicy() {
        Assertions.assertEquals(Pair.of(0L, BEFORE),
                ChangelogUtils.resolveScanRange(Pair.of(null, BEFORE), 0L, 0L, null, true));
        Assertions.assertEquals(Pair.of(BEFORE, START),
                ChangelogUtils.resolveScanRange(Pair.of(BEFORE, START), 0L, 0L, null, false));
        Assertions.assertEquals(Pair.of(TSOTimestamp.nextTso(CUTOFF), null),
                ChangelogUtils.resolveScanRange(Pair.of(0L, null), 0L, 0L, CUTOFF, false));
        AnalysisException expired = Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogUtils.resolveScanRange(Pair.of(0L, null), 0L, 0L, CUTOFF, true));
        Assertions.assertTrue(expired.getMessage().contains(ChangelogUtils.CHANGELOG_OFFSET_EXPIRED));
    }

    private static void assertRequiresSnapshot(Long start, Long end, Long cutoff, boolean rejectExpiredStart) {
        AnalysisException gap = Assertions.assertThrows(AnalysisException.class,
                () -> ChangelogUtils.resolveScanRange(Pair.of(start, end), 2L, START, cutoff, rejectExpiredStart));
        Assertions.assertTrue(gap.getMessage().contains("Re-snapshot"), gap.getMessage());
        Assertions.assertFalse(gap.getMessage().contains(ChangelogUtils.CHANGELOG_OFFSET_EXPIRED));
    }
}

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

import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.TableProperty;
import org.apache.doris.common.Pair;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.tso.TSOTimestamp;

public class ChangelogUtils {
    // ATTN(changelog-rename): formerly "binlog<Row>"
    private static final String CHANGELOG_INDEX_NAME = "changelog";

    // Stream change types read from a changelog. Must match BE changelog_block_reader_utils.h
    // (STREAM_CHANGE_*), not the persisted changelog op codes (CHANGELOG_OP_*).
    public static final long CHANGE_TYPE_APPEND = 0;
    public static final long CHANGE_TYPE_DELETE = 1;
    public static final long CHANGE_TYPE_UPDATE_BEFORE = 2;
    public static final long CHANGE_TYPE_UPDATE_AFTER = 3;
    public static final String CHANGELOG_OFFSET_EXPIRED =
            "Changelog offset has expired according to changelog.ttl_seconds";

    public static String wrapChangelogIndexName(String originTableName) {
        return CHANGELOG_INDEX_NAME + "(" + originTableName + ")";
    }

    /** Include any irreversible expiration under an earlier retention policy. */
    public static long retentionCutoff(OlapTable table, long referenceTso) {
        long cutoff = TSOTimestamp.calculateCutoff(referenceTso, table.getChangelogConfig().getTtlSeconds());
        if (table.getChangelogPeriodId() == 0) {
            return cutoff;
        }
        // Activation persists the TTL even when it equals the default. A missing key on restore
        // would otherwise turn a shorter retention window into the one-day creation default.
        TableProperty property = table.getTableProperty();
        if (property == null
                || property.getProperties().get(PropertyAnalyzer.PROPERTIES_CHANGELOG_TTL_SECONDS) == null) {
            throw new AnalysisException("Cannot verify changelog retention without stored changelog.ttl_seconds"
                    + " for period_id=" + table.getChangelogPeriodId());
        }
        String stored = property.getProperties().get(TableProperty.CHANGELOG_EXPIRED_THROUGH);
        if (stored == null) {
            if (table.changelogRetentionExceedsActivation()) {
                throw new AnalysisException("Cannot verify changelog retention after extension: missing expiration"
                        + " boundary for period_id=" + table.getChangelogPeriodId());
            }
            return cutoff;
        }
        long expired = Long.parseLong(stored);
        if (expired < 0 || expired > TSOTimestamp.MAX_REAL_TSO) {
            throw new AnalysisException("Invalid changelog expiration boundary");
        }
        return Math.max(cutoff, expired);
    }

    /** A matching checkpoint alone cannot make a retired period readable again. */
    public static void validateReadPeriod(OlapTable table) {
        // Writers already follow the ordered mapping. An external reader must
        // not persist an offset into a period that may disappear on failover.
        if (table.hasUnconfirmedChangelogActivation()) {
            throw new AnalysisException("Changelog activation awaits journal confirmation for table "
                    + table.getId() + ". Retry the read after confirmation.");
        }
        if (table.conflictsWithRetiredChangelog()) {
            throw new AnalysisException("Changelog period conflicts with a retired recording. Re-snapshot the table"
                    + " after a new recording starts: period_id=" + table.getChangelogPeriodId()
                    + ", period_start_tso=" + table.getChangelogPeriodStartTso());
        }
        if (table.conflictsWithChangelogActivation()) {
            throw new AnalysisException("Stale changelog scan. Recording period conflicts with installed activation."
                    + " Re-snapshot the table before resuming: period_id=" + table.getChangelogPeriodId()
                    + ", period_start_tso=" + table.getChangelogPeriodStartTso());
        }
        validatePeriodBounds(null, null, table.getChangelogPeriodId(), table.getChangelogPeriodStartTso());
    }

    /**
     * Check an inclusive start or exclusive end before TTL clipping or advancing a stored offset.
     * Period zero is the original format without a recorded boundary.
     */
    public static void validatePeriodBounds(Long startTso, Long endTso, long periodId, long periodStartTso) {
        if (periodId < 0 || (periodId == 0 && periodStartTso != 0)) {
            throw new AnalysisException("Inconsistent changelog period metadata");
        }
        if (periodId > 0) {
            if (periodStartTso <= 0 || periodStartTso > TSOTimestamp.MAX_REAL_TSO) {
                throw new AnalysisException("Invalid start TSO for changelog period " + periodId
                        + ": period_start_tso=" + periodStartTso);
            }
            if ((startTso != null && startTso < periodStartTso)
                    || (endTso != null && endTso <= periodStartTso)) {
                throw new AnalysisException("Changelog range is outside the current recording period."
                        + " Re-snapshot the table before resuming incremental reads: period_id=" + periodId
                        + ", period_start_tso=" + periodStartTso + ", start_tso=" + startTso
                        + ", end_tso=" + endTso);
            }
        }
    }

    /**
     * Resolve [startTso, endTso) against the current recording period and optional inclusive TTL cutoff.
     * Check the original bounds first: clipping an old offset to the TTL window could hide a recording gap.
     */
    public static Pair<Long, Long> resolveScanRange(Pair<Long, Long> range, long periodId, long periodStartTso,
            Long cutoffTso, boolean rejectExpiredStart) {
        validatePeriodBounds(range.first, range.second, periodId, periodStartTso);

        // An omitted start requests all retained changes in this period, even for MIN_DELTA.
        long startTso = range.first == null ? 0L : range.first;
        if (cutoffTso != null) {
            startTso = effectiveStartTso(range.first, cutoffTso, rejectExpiredStart);
        }
        if (periodId > 0 && range.first == null) {
            startTso = Math.max(startTso, periodStartTso);
        }
        return Pair.of(startTso, range.second);
    }

    /**
     * Apply an inclusive changelog expiration cutoff to a scan's inclusive start TSO.
     */
    public static long effectiveStartTso(Long startTso, long cutoffTso, boolean rejectExpiredStart) {
        long firstRetainedTso = TSOTimestamp.nextTso(cutoffTso);
        if (startTso == null) {
            return firstRetainedTso;
        }
        if (rejectExpiredStart && startTso < firstRetainedTso) {
            throw new AnalysisException(CHANGELOG_OFFSET_EXPIRED
                    + ": start_tso=" + startTso + ", cutoff_tso=" + cutoffTso);
        }
        return Math.max(startTso, firstRetainedTso);
    }
}

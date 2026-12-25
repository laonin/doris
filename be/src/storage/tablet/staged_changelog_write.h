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

#pragma once

#include <gen_cpp/descriptors.pb.h>

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "storage/tablet/changelog_pair.h"

namespace doris::changelog_pair {

// A background reader can lose the base rowset to publication, or either tablet to
// migration, between reads. Bind the exact incarnations and retry identity. This is
// evidence for reading a source only, never an event receipt or a publication decision.
class StagedWriteSource {
public:
    // Both headers and the committed rowset must come from the same local data directory.
    // The plan and pair are independently frozen by the sink and the preparation job.
    static std::optional<StagedWriteSource> capture(const PStagedChangelogWrite& plan,
                                                    const ChangelogPairPB& pair,
                                                    int64_t partition_id, int64_t path_hash,
                                                    const TabletMetaPB& base,
                                                    const TabletMetaPB& companion,
                                                    const RowsetMetaPB& rows) {
        if (partition_id <= 0 || pair.phase() != ChangelogPairPB::PREPARED ||
            pair.path_hash() != path_hash || pair.job_id() != plan.job_id() ||
            pair.period_id() != plan.target_period_id() ||
            plan.job_id() != plan.target_period_id() || !plan.has_source_period_id() ||
            plan.source_period_id() < 0 || plan.source_period_id() == plan.target_period_id() ||
            plan.db_id() <= 0 || plan.table_id() <= 0 || plan.write_txn_id() <= 0 ||
            plan.source_index_id() <= 0 || plan.companion_index_id() <= 0 ||
            plan.companion_index_id() == plan.source_index_id() || !plan.has_schema_version() ||
            plan.schema_version() < 0 || plan.mapping().entries_size() == 0) {
            return std::nullopt;
        }

        if (!owns(base, pair, plan.table_id(), partition_id, TABLET_ROLE_DATA) ||
            !owns(companion, pair, plan.table_id(), partition_id, TABLET_ROLE_CHANGELOG) ||
            base.tablet_id() != pair.base_tablet_id() ||
            base.replica_id() != pair.base_replica_id() ||
            companion.tablet_id() != pair.companion_tablet_id() ||
            companion.replica_id() != pair.companion_replica_id() ||
            companion.schema_hash() != pair.schema_hash() ||
            same_uid(base.tablet_uid(), companion.tablet_uid())) {
            return std::nullopt;
        }

        if (!rows.has_rowset_id() || !rows.has_rowset_state() || rows.rowset_state() != COMMITTED ||
            rows.txn_id() != plan.write_txn_id() || rows.partition_id() != partition_id ||
            rows.db_id() != plan.db_id() || rows.table_id() != plan.table_id() ||
            rows.index_id() != plan.source_index_id() || !rows.has_schema_version() ||
            rows.schema_version() != plan.schema_version() ||
            rows.tablet_id() != base.tablet_id() || !rows.has_tablet_schema_hash() ||
            rows.tablet_schema_hash() != base.schema_hash() || !rows.has_tablet_uid() ||
            !rows.tablet_uid().IsInitialized() || !same_uid(base.tablet_uid(), rows.tablet_uid()) ||
            !rows.has_load_id() || !rows.load_id().IsInitialized() || rows.rowset_id_v2().empty() ||
            rows.is_recycled()) {
            return std::nullopt;
        }
        return StagedWriteSource(plan, pair, base, companion, rows);
    }

    // Compare a single physical snapshot with the earlier observation, including the load
    // retry and the companion UID. Never authorize a different incarnation at the same key.
    bool matches_snapshot(const PStagedChangelogWrite& plan, const ChangelogPairPB& pair,
                          int64_t partition_id, int64_t path_hash,
                          const std::vector<std::string>& values) const {
        TabletMetaPB base;
        TabletMetaPB companion;
        RowsetMetaPB rows;
        if (values.size() != 3 || !base.ParseFromString(values[0]) ||
            !companion.ParseFromString(values[1]) || !rows.ParseFromString(values[2])) {
            return false;
        }
        auto current = capture(plan, pair, partition_id, path_hash, base, companion, rows);
        return current && *current == *this;
    }

    // Export the exact physical identities from the same disk snapshot. A request
    // cannot supply these values, and a replacement rowset must never inherit them.
    bool describe(int32_t expected_hash, PUniqueId* base, PUniqueId* companion, PUniqueId* load,
                  std::string* rowset) const {
        if (expected_hash != _schema_hash || !companion->ParseFromString(_companion_uid) ||
            !load->ParseFromString(_load_id)) {
            return false;
        }
        base->set_hi(_base_uid_hi);
        base->set_lo(_base_uid_lo);
        *rowset = _rowset_id;
        return true;
    }

    bool operator==(const StagedWriteSource&) const = default;

private:
    static bool same_uid(const PUniqueId& a, const PUniqueId& b) {
        return a.hi() == b.hi() && a.lo() == b.lo();
    }

    static bool owns(const TabletMetaPB& tablet, const ChangelogPairPB& pair, int64_t table_id,
                     int64_t partition_id, TabletRolePB role) {
        const auto& tag = tablet.changelog_pair();
        return tablet.tablet_state() == PB_RUNNING && !tablet.in_restore_mode() &&
               tablet.tablet_role() == role && tablet.changelog_tablet_id() == 0 &&
               tablet.table_id() == table_id && tablet.partition_id() == partition_id &&
               tablet.has_schema_hash() && tablet.has_tablet_uid() &&
               tablet.tablet_uid().IsInitialized() &&
               (tablet.tablet_uid().hi() != 0 || tablet.tablet_uid().lo() != 0) &&
               tag.phase() == ChangelogPairPB::PREPARED && matches(tag, pair);
    }

    StagedWriteSource(const PStagedChangelogWrite& plan, const ChangelogPairPB& pair,
                      const TabletMetaPB& base, const TabletMetaPB& companion,
                      const RowsetMetaPB& rows)
            : _plan(plan.SerializeAsString()),
              _pair(pair.SerializeAsString()),
              _partition_id(base.partition_id()),
              _schema_hash(base.schema_hash()),
              _base_uid_hi(base.tablet_uid().hi()),
              _base_uid_lo(base.tablet_uid().lo()),
              _companion_uid(companion.tablet_uid().SerializeAsString()),
              _load_id(rows.load_id().SerializeAsString()),
              _rowset_id(rows.rowset_id_v2()) {}

    // Exact comparison is deliberately conservative. A different encoding may invalidate
    // an observation, but must never make a different mapping or rowset interchangeable.
    std::string _plan;
    std::string _pair;
    int64_t _partition_id;
    int32_t _schema_hash;
    int64_t _base_uid_hi;
    int64_t _base_uid_lo;
    std::string _companion_uid;
    std::string _load_id;
    std::string _rowset_id;
};
} // namespace doris::changelog_pair

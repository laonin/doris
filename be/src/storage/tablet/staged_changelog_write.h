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

#include <fmt/format.h>
#include <gen_cpp/descriptors.pb.h>

#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "storage/tablet/changelog_pair.h"
#include "storage/tablet/changelog_suffix.h"
#include "storage/tablet/staged_rowset.h"

namespace doris::changelog_pair {

inline constexpr std::string_view ACTIVATION_PREFIX = "changelog_activation_v1_";

inline std::string activation_key(const ChangelogPairPB& pair, const PUniqueId& uid) {
    return fmt::format("{}{}_{}_{}_{}_{}", ACTIVATION_PREFIX, pair.base_tablet_id(), uid.hi(),
                       uid.lo(), pair.job_id(), pair.period_id());
}

// A synced decision can precede the next tablet checkpoint. Project it only
// onto the local inspection copy. capture_visible must still check both physical
// headers, the activation boundary, the exact mapping and the original rowset.
inline bool project_inspection_owner(const std::optional<std::string>& decision,
                                     const ChangelogPairPB& pair, TabletMetaPB* base) {
    if (!decision) {
        return true;
    }
    ChangelogPairPB published;
    const auto& tag = base->changelog_pair();
    if (!published.ParseFromString(*decision) || !published.has_activation() ||
        published.phase() != ChangelogPairPB::PUBLISHED || !matches(published, pair) ||
        !matches(published, tag) ||
        !same_id(published.activation().base_uid(), base->tablet_uid()) ||
        base->tablet_id() != published.base_tablet_id()) {
        return false;
    }
    if (tag.phase() == ChangelogPairPB::PUBLISHED) {
        return base->changelog_tablet_id() == published.companion_tablet_id() &&
               tag.SerializeAsString() == published.SerializeAsString();
    }
    if (tag.phase() != ChangelogPairPB::PREPARED || tag.has_activation() ||
        base->changelog_tablet_id() != 0) {
        return false;
    }
    base->set_changelog_tablet_id(published.companion_tablet_id());
    *base->mutable_changelog_pair() = std::move(published);
    return true;
}

// The receipt is part of the rowset header, not a second independently
// committed key. A foreign, compacted or unstamped rowset is never disposable
// as the result of this job.
inline bool owns_private_event(const RowsetMetaPB& row, const ChangelogPairPB& pair,
                               const PUniqueId& uid, int64_t table, int64_t partition) {
    if (!row.has_staged_event() || row.has_staged_publish() || row.has_staged_changelog() ||
        row.has_changelog_group() || !row.has_rowset_state() || row.rowset_state() != VISIBLE ||
        !row.is_changelog() || row.has_delete_predicate() || row.is_recycled() ||
        row.tablet_id() != pair.companion_tablet_id() || row.partition_id() != partition ||
        !row.has_tablet_uid() || !uid.IsInitialized() || row.tablet_uid().hi() != uid.hi() ||
        row.tablet_uid().lo() != uid.lo()) {
        return false;
    }
    const auto& proof = row.staged_event();
    const auto& source = proof.source();
    const auto& plan = source.plan();
    return proof.has_pair() && proof.pair().phase() == ChangelogPairPB::PREPARED &&
           matches(proof.pair(), pair) && proof.has_companion_uid() &&
           proof.companion_uid().hi() == uid.hi() && proof.companion_uid().lo() == uid.lo() &&
           proof.prefix_version() >= pair.start_version() && proof.version() > proof.prefix_version() &&
           proof.version() == row.start_version() && proof.version() == row.end_version() &&
           proof.lower_bound() > 0 && proof.event_tso() >= proof.lower_bound() &&
           proof.event_tso() < std::numeric_limits<int64_t>::max() &&
           row.commit_tso().start_tso() == proof.event_tso() &&
           row.commit_tso().end_tso() == proof.event_tso() && proof.has_event_rows() &&
           proof.event_rows() == row.num_rows() && !proof.event_rowset_id().empty() &&
           proof.event_rowset_id() == row.rowset_id_v2() && !source.rowset_id().empty() &&
           source.has_tablet_uid() && source.has_load_id() && row.has_load_id() &&
           source.load_id().hi() == row.load_id().hi() && source.load_id().lo() == row.load_id().lo() &&
           source.tablet_id() == pair.base_tablet_id() && source.partition_id() == partition &&
           plan.write_txn_id() > 0 && plan.write_txn_id() == row.txn_id() &&
           plan.table_id() == table && plan.job_id() == pair.job_id() &&
           plan.target_period_id() == pair.period_id();
}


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
        if (!rows.has_rowset_state() || rows.rowset_state() != COMMITTED ||
            rows.has_staged_publish()) {
            return std::nullopt;
        }
        return verify(plan, pair, partition_id, path_hash, base, companion, rows);
    }

    // After checkpoint the only copy may be in the tablet header. Never
    // accept stale/compacted history or fall back from a malformed standalone key.
    static bool visible_rows(const TabletMetaPB& base, const std::vector<std::string>& values,
                             int64_t version, const std::string& rowset_id, RowsetMetaPB* rows) {
        if (version <= 0 || rowset_id.empty() || (values.size() != 2 && values.size() != 3)) {
            return false;
        }
        const RowsetMetaPB* checkpoint = nullptr;
        for (const auto& entry : base.rs_metas()) {
            if (!entry.has_start_version() || !entry.has_end_version() ||
                entry.start_version() > entry.end_version()) {
                return false;
            }
            if (entry.start_version() <= version && entry.end_version() >= version) {
                if (checkpoint || entry.start_version() != version || entry.end_version() != version ||
                    entry.rowset_id_v2() != rowset_id) {
                    return false;
                }
                checkpoint = &entry;
            } else if (entry.rowset_id_v2() == rowset_id) {
                return false;
            }
        }
        for (const auto& entry : base.stale_rs_metas()) {
            if (entry.rowset_id_v2() == rowset_id) {
                return false;
            }
        }
        if (values.size() == 2) {
            if (!checkpoint) {
                return false;
            }
            *rows = *checkpoint;
        } else if (!rows->ParseFromString(values[2]) ||
                   (checkpoint && checkpoint->SerializeAsString() != rows->SerializeAsString())) {
            return false;
        }
        return rows->rowset_id_v2() == rowset_id && rows->rowset_state() == VISIBLE &&
               rows->start_version() == version && rows->end_version() == version;
    }

    // History only. Native tables without a TSO publish an explicit [-1, -1].
    // Never infer that marker from a missing field or lend it to event derivation.
    static std::optional<StagedWriteSource> capture_base_only(
            const PStagedChangelogWrite& plan, const ChangelogPairPB& pair,
            int64_t partition_id, int64_t path_hash, const TabletMetaPB& base,
            const TabletMetaPB& companion, const RowsetMetaPB& rows, int64_t version) {
        // Old journals can be the only source of private order. A persisted
        // stamp, if present, must still describe this exact base publication.
        if (rows.has_staged_publish()) {
            const auto& stamp = rows.staged_publish();
            if (stamp.version() != version || stamp.event_tso() <= 0 ||
                stamp.event_tso() == std::numeric_limits<int64_t>::max()) {
                return std::nullopt;
            }
        }
        const auto& tso = rows.commit_tso();
        if (rows.rowset_state() != VISIBLE || !pair.has_start_version() ||
            version <= pair.start_version() || version <= 0 || rows.start_version() != version ||
            rows.end_version() != version || !tso.has_start_tso() || !tso.has_end_tso() ||
            tso.start_tso() != -1 || tso.end_tso() != -1) {
            return std::nullopt;
        }
        return verify(plan, pair, partition_id, path_hash, base, companion, rows);
    }

    // The base marker is never an event time. A separate transaction-journal
    // stamp and the frozen version cut must both place this write after B.
    static std::optional<StagedWriteSource> capture_ordered(
            const PStagedChangelogWrite& plan, const ChangelogPairPB& pair,
            int64_t partition_id, int64_t path_hash, const TabletMetaPB& base,
            const TabletMetaPB& companion, const RowsetMetaPB& rows, int64_t version,
            int64_t prefix, int64_t lower_bound, int64_t event_tso) {
        // Older base rowsets may only have the independent journal observation.
        // If the publish also persisted an order, the two sources must agree.
        if (rows.has_staged_publish() && (rows.staged_publish().version() != version ||
                                          rows.staged_publish().event_tso() != event_tso)) {
            return std::nullopt;
        }
        if (!pair.has_start_version() || prefix < pair.start_version() || version <= prefix ||
            lower_bound <= 0 || event_tso < lower_bound ||
            event_tso == std::numeric_limits<int64_t>::max() || rows.rowset_state() != VISIBLE ||
            rows.start_version() != version || rows.end_version() != version ||
            !rows.commit_tso().has_start_tso() || !rows.commit_tso().has_end_tso() ||
            rows.commit_tso().start_tso() != -1 || rows.commit_tso().end_tso() != -1) {
            return std::nullopt;
        }
        return verify(plan, pair, partition_id, path_hash, base, companion, rows);
    }

    // A base publish can outrun the preparation worker. Only a single original
    // version at the independently recorded commit TSO can extend the same proof.
    static std::optional<StagedWriteSource> capture_visible(
            const PStagedChangelogWrite& plan, const ChangelogPairPB& pair,
            int64_t partition_id, int64_t path_hash, const TabletMetaPB& base,
            const TabletMetaPB& companion, const RowsetMetaPB& rows, int64_t version,
            int64_t commit_tso) {
        if (rows.rowset_state() != VISIBLE || !pair.has_start_version() ||
            version <= pair.start_version() || version <= 0 || rows.start_version() != version ||
            rows.end_version() != version || rows.has_staged_publish() || commit_tso <= 0 ||
            commit_tso == std::numeric_limits<int64_t>::max() ||
            rows.commit_tso().start_tso() != commit_tso ||
            rows.commit_tso().end_tso() != commit_tso) {
            return std::nullopt;
        }
        // A full-row sink can finish after its PREPARED owner has been installed.
        // The source is still the original load, never proof that its child exists.
        const auto& owner = base.changelog_pair();
        const bool installed = owner.phase() == ChangelogPairPB::PUBLISHED;
        if (installed) {
            const auto& cut = owner.activation();
            if (!owner.has_activation() || !suffix_detail::valid_cut(pair, cut) ||
                version <= cut.committed() || version == std::numeric_limits<int64_t>::max() ||
                commit_tso < cut.start_tso() ||
                (cut.has_last_event_tso() && commit_tso <= cut.last_event_tso()) ||
                cut.db_id() != plan.db_id() || cut.table_id() != plan.table_id() ||
                cut.partition_id() != partition_id ||
                cut.source_period_id() != plan.source_period_id() ||
                cut.base_index_id() != plan.source_index_id() ||
                cut.companion_index_id() != plan.companion_index_id() ||
                cut.base_schema_hash() != base.schema_hash() ||
                !same_id(cut.base_uid(), base.tablet_uid()) ||
                !same_id(cut.companion_uid(), companion.tablet_uid()) ||
                cut.mapping().SerializeAsString() != plan.mapping().SerializeAsString() ||
                rows.has_source_tablet_id() || rows.has_source_rowset_id()) {
                return std::nullopt;
            }
        }
        return verify(plan, pair, partition_id, path_hash, base, companion, rows, installed);
    }

private:
    static std::optional<StagedWriteSource> verify(
            const PStagedChangelogWrite& plan, const ChangelogPairPB& pair, int64_t partition_id,
            int64_t path_hash, const TabletMetaPB& base, const TabletMetaPB& companion,
            const RowsetMetaPB& rows, bool installed = false) {
        if (partition_id <= 0 || pair.phase() != ChangelogPairPB::PREPARED ||
            pair.has_activation() || pair.path_hash() != path_hash ||
            pair.job_id() != plan.job_id() || pair.period_id() != plan.target_period_id() ||
            plan.job_id() != plan.target_period_id() || !plan.has_source_period_id() ||
            plan.source_period_id() < 0 || plan.source_period_id() == plan.target_period_id() ||
            plan.db_id() <= 0 || plan.table_id() <= 0 || plan.write_txn_id() <= 0 ||
            plan.source_index_id() <= 0 || plan.companion_index_id() <= 0 ||
            plan.companion_index_id() == plan.source_index_id() || !plan.has_schema_version() ||
            plan.schema_version() < 0 || plan.mapping().entries_size() == 0) {
            return std::nullopt;
        }

        if (!owns(base, pair, plan.table_id(), partition_id, TABLET_ROLE_DATA, installed) ||
            !owns(companion, pair, plan.table_id(), partition_id, TABLET_ROLE_CHANGELOG) ||
            base.tablet_id() != pair.base_tablet_id() ||
            base.replica_id() != pair.base_replica_id() ||
            companion.tablet_id() != pair.companion_tablet_id() ||
            companion.replica_id() != pair.companion_replica_id() ||
            companion.schema_hash() != pair.schema_hash() ||
            same_uid(base.tablet_uid(), companion.tablet_uid())) {
            return std::nullopt;
        }

        if (!rows.has_rowset_id() || !matches_staged_rowset(plan, rows) ||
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

public:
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
                     int64_t partition_id, TabletRolePB role, bool installed = false) {
        const auto& tag = tablet.changelog_pair();
        return tablet.tablet_state() == PB_RUNNING && !tablet.in_restore_mode() &&
               tablet.tablet_role() == role &&
               tablet.changelog_tablet_id() == (installed ? pair.companion_tablet_id() : 0) &&
               tablet.table_id() == table_id && tablet.partition_id() == partition_id &&
               tablet.has_schema_hash() && tablet.has_tablet_uid() &&
               tablet.tablet_uid().IsInitialized() &&
               (tablet.tablet_uid().hi() != 0 || tablet.tablet_uid().lo() != 0) &&
               tag.phase() ==
                       (installed ? ChangelogPairPB::PUBLISHED : ChangelogPairPB::PREPARED) &&
               tag.has_activation() == installed && matches(tag, pair);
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

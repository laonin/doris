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
#include <rocksdb/db.h>
#include <rocksdb/snapshot.h>
#include <rocksdb/write_batch.h>

#include <cstdint>
#include <limits>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "storage/tablet/changelog_activation_tail.h"
#include "storage/tablet/changelog_pair.h"
#include "storage/tablet/changelog_suffix.h"
#include "storage/tablet/staged_rowset.h"

namespace doris::changelog_pair {

inline constexpr std::string_view ACTIVATION_PREFIX = "changelog_activation_v1_";

inline std::string activation_key(const ChangelogPairPB& pair, const PUniqueId& uid) {
    return fmt::format("{}{}_{}_{}_{}_{}", ACTIVATION_PREFIX, pair.base_tablet_id(), uid.hi(),
                       uid.lo(), pair.job_id(), pair.period_id());
}

inline std::string preparation_slot(int64_t tablet, const PUniqueId& uid) {
    return fmt::format("changelog_prepare_v1_{}_{}_{}", tablet, uid.hi(), uid.lo());
}

// PREPARE deliberately avoids checkpointing the owner's rowsets. Resolve the
// same durable chain as cold recovery before evaluating any later publication.
// A synced cancellation cannot be hidden by a stale PREPARED checkpoint.
inline bool project_inspection_preparation(const std::optional<std::string>& value,
                                           const ChangelogPairPB& pair, TabletMetaPB* base) {
    if (!value) {
        return true;
    }
    ChangelogPreparationPB record;
    if (!record.ParseFromString(*value) || !same_preparation(record.prepared(), pair)) {
        return false;
    }
    const auto state = resolve_preparation(record, *base, static_cast<uint64_t>(pair.path_hash()));
    if (state == PreparationState::CONFLICT) {
        return false;
    }
    if (state == PreparationState::INSTALL) {
        *base->mutable_changelog_pair() = record.prepared();
    }
    return base->changelog_pair().phase() != ChangelogPairPB::CANCELLED;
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

// A pre-period compaction can start at zero and carries the compactor's
// sentinel db/table/index ids. A range alone proves nothing. Require the
// exact current header entry and reject replaced, overlapping or stale input.
inline bool recorded_base_compaction(const TabletMetaPB& base, const RowsetMetaPB& row) {
    if (!row.has_start_version() || !row.has_end_version() || row.start_version() < 0 ||
        row.start_version() >= row.end_version() || !row.has_db_id() || row.db_id() != -1 ||
        !row.has_table_id() || row.table_id() != -1 || !row.has_index_id() || row.index_id() != 0 ||
        !row.has_rowset_type() || row.rowset_type() != BETA_ROWSET || row.has_txn_id() ||
        row.has_load_id() || !row.has_segments_overlap_pb() ||
        row.segments_overlap_pb() != NONOVERLAPPING || !row.has_num_segments() ||
        row.num_segments() <= 0 || row.num_rows() <= 0 || !row.IsInitialized()) {
        return false;
    }
    bool installed = false;
    for (const auto& current : base.rs_metas()) {
        if (!current.has_start_version() || !current.has_end_version() ||
            current.start_version() < 0 || current.end_version() < current.start_version()) {
            return false;
        }
        if (current.rowset_id_v2() == row.rowset_id_v2()) {
            if (installed || !current.IsInitialized() ||
                current.SerializeAsString() != row.SerializeAsString()) {
                return false;
            }
            installed = true;
        } else if (current.start_version() <= row.end_version() &&
                   current.end_version() >= row.start_version()) {
            return false;
        }
    }
    for (const auto& old : base.stale_rs_metas()) {
        if (old.rowset_id_v2() == row.rowset_id_v2()) {
            return false;
        }
    }
    return installed;
}

// A DUP AS OF scan may need only the truth of commit_tso < exclusive_end.
// Bind that fact to the current physical activation, never manufacture a TSO.
// This does not cover the privately derived interval (frozen, committed].
// The caller must hold a verified, pinned pair and an unmodified AS OF filter.
inline bool before_recording_period(const TabletMetaPB& base, const TabletMetaPB& companion,
                                    const RowsetMetaPB& row, int64_t period, int64_t exclusive_end) {
    const auto& owner = base.changelog_pair();
    const auto& pair = companion.changelog_pair();
    const auto& cut = owner.activation();
    return period > 0 && owner.period_id() == period && owner.phase() == ChangelogPairPB::PUBLISHED &&
           owner.has_activation() && suffix_detail::valid_cut(pair, cut) && matches(owner, pair) &&
           exclusive_end > cut.start_tso() && base.tablet_role() == TABLET_ROLE_DATA &&
           companion.tablet_role() == TABLET_ROLE_CHANGELOG && !base.in_restore_mode() &&
           !companion.in_restore_mode() && base.tablet_state() == PB_RUNNING &&
           companion.tablet_state() == PB_RUNNING && base.table_id() == cut.table_id() &&
           companion.table_id() == cut.table_id() && base.partition_id() == cut.partition_id() &&
           companion.partition_id() == cut.partition_id() && base.tablet_id() == pair.base_tablet_id() &&
           companion.tablet_id() == pair.companion_tablet_id() &&
           base.changelog_tablet_id() == companion.tablet_id() && companion.changelog_tablet_id() == 0 &&
           base.replica_id() == pair.base_replica_id() && companion.replica_id() == pair.companion_replica_id() &&
           same_id(base.tablet_uid(), cut.base_uid()) && same_id(companion.tablet_uid(), cut.companion_uid()) &&
           base.schema_hash() == cut.base_schema_hash() && companion.schema_hash() == pair.schema_hash() &&
           row.IsInitialized() && row.has_rowset_state() && row.rowset_state() == VISIBLE &&
           row.has_start_version() && row.has_end_version() && row.end_version() <= cut.frozen() &&
           row.has_tablet_uid() && same_id(row.tablet_uid(), base.tablet_uid()) &&
           row.tablet_id() == base.tablet_id() && row.partition_id() == cut.partition_id() &&
           ((row.start_version() > 0 && row.end_version() == row.start_version() &&
             (!row.has_table_id() || row.table_id() == cut.table_id()) &&
             (!row.has_index_id() || row.index_id() == cut.base_index_id())) ||
            recorded_base_compaction(base, row)) &&
           row.has_tablet_schema_hash() && row.tablet_schema_hash() == cut.base_schema_hash() &&
           row.has_commit_tso() && row.commit_tso().has_start_tso() && row.commit_tso().has_end_tso() &&
           row.commit_tso().start_tso() == -1 && row.commit_tso().end_tso() == -1 &&
           !row.is_changelog() && !row.is_recycled() && !row.has_delete_predicate() && !row.delete_flag() &&
           !row.has_changelog_group() && !has_private_evidence(row) && !row.has_source_tablet_id() &&
           !row.has_source_rowset_id() && !row.rowset_id_v2().empty();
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

    static bool find_checkpoint(const TabletMetaPB& base, int64_t version,
                                const std::string& rowset_id, const RowsetMetaPB** result) {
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
        *result = checkpoint;
        return true;
    }

    // After checkpoint the only copy may be in the tablet header. Never
    // accept stale/compacted history or fall back from a malformed standalone key.
    static bool visible_rows(const TabletMetaPB& base, const std::vector<std::string>& values,
                             int64_t version, const std::string& rowset_id, RowsetMetaPB* rows) {
        if (version <= 0 || rowset_id.empty() || (values.size() != 2 && values.size() != 3)) {
            return false;
        }
        const RowsetMetaPB* checkpoint = nullptr;
        if (!find_checkpoint(base, version, rowset_id, &checkpoint)) {
            return false;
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

    // A historical, pre-install event stays private even after the owner has
    // become public. Validate its original order without producing a new draft.
    static bool matches_private_prefix(const ChangelogPairPB& pair, const TabletMetaPB& base,
                                       const TabletMetaPB& child, const RowsetMetaPB& source,
                                       const PStagedEventReceipt& receipt) {
        const auto& owner = base.changelog_pair();
        const auto& cut = owner.activation();
        const auto& plan = source.staged_changelog().plan();
        const auto& tso = source.commit_tso();
        return owner.phase() == ChangelogPairPB::PUBLISHED && owner.has_activation() &&
               receipt.version() > cut.frozen() && receipt.version() <= cut.committed() &&
               receipt.prefix_version() == cut.frozen() &&
               receipt.lower_bound() == cut.start_tso() && source.rowset_state() == VISIBLE &&
               source.start_version() == receipt.version() &&
               source.end_version() == receipt.version() && tso.has_start_tso() &&
               tso.has_end_tso() && tso.start_tso() == -1 && tso.end_tso() == -1 &&
               !source.has_source_tablet_id() && !source.has_source_rowset_id() &&
               (!source.has_staged_publish() ||
                (source.staged_publish().version() == receipt.version() &&
                 source.staged_publish().event_tso() == receipt.event_tso())) &&
               verify(plan, pair, cut.partition_id(), owner.path_hash(), base, child, source, true)
                       .has_value();
    }

    // During preparation, ordinary writes can already carry a plan and
    // a publish stamp. Prove that both belong to this cut, and that the write
    // was published before its lower bound. It cannot generate an event.
    static bool matches_frozen_write(const TabletMetaPB& base, const TabletMetaPB& child,
                                     const RowsetMetaPB& row) {
        const auto& owner = base.changelog_pair();
        const auto& pair = child.changelog_pair();
        const auto& cut = owner.activation();
        const auto& plan = row.staged_changelog().plan();
        const auto& stamp = row.staged_publish();
        const auto& tso = row.commit_tso();
        return owner.phase() == ChangelogPairPB::PUBLISHED && owner.has_activation() &&
               matches(owner, pair) && suffix_detail::valid_cut(pair, cut) &&
               row.IsInitialized() && row.has_staged_changelog() && row.has_staged_publish() &&
               !row.has_changelog_group() && !row.has_staged_event() && !row.is_changelog() &&
               !row.has_source_tablet_id() && !row.has_source_rowset_id() &&
               !row.has_delete_predicate() && !row.delete_flag() && row.has_rowset_state() &&
               row.rowset_state() == VISIBLE && row.has_start_version() && row.has_end_version() &&
               pair.has_start_version() && row.start_version() > pair.start_version() &&
               row.start_version() == row.end_version() && row.end_version() <= cut.frozen() &&
               stamp.version() == row.start_version() && stamp.event_tso() > 0 &&
               stamp.event_tso() < cut.start_tso() && tso.has_start_tso() && tso.has_end_tso() &&
               tso.start_tso() == -1 && tso.end_tso() == -1 &&
               cut.db_id() == plan.db_id() && cut.table_id() == plan.table_id() &&
               cut.source_period_id() == plan.source_period_id() &&
               cut.base_index_id() == plan.source_index_id() &&
               cut.companion_index_id() == plan.companion_index_id() &&
               cut.base_schema_hash() == base.schema_hash() &&
               same_id(cut.base_uid(), base.tablet_uid()) &&
               same_id(cut.companion_uid(), child.tablet_uid()) &&
               cut.mapping().SerializeAsString() == plan.mapping().SerializeAsString() &&
               verify(plan, pair, cut.partition_id(), owner.path_hash(), base, child, row, true)
                       .has_value();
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
              _rowset_id(rows.rowset_id_v2()),
              _num_rows(rows.has_num_rows() ? std::optional(rows.num_rows()) : std::nullopt),
              _segments(rows.has_num_segments() ? std::optional(rows.num_segments())
                                                : std::nullopt),
              _empty(rows.has_empty() ? std::optional(rows.empty()) : std::nullopt) {}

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
    // A COMMITTED source may become VISIBLE. Its physical counts cannot change.
    std::optional<int64_t> _num_rows;
    std::optional<int64_t> _segments;
    std::optional<bool> _empty;
};
inline bool empty_staged_manifest(const RowsetMetaPB& rows) {
    return rows.has_empty() && rows.empty() && rows.has_num_rows() && rows.num_rows() == 0 &&
           rows.has_num_segments() && rows.num_segments() == 0 && rows.has_total_disk_size() &&
           rows.total_disk_size() == 0 && rows.has_data_disk_size() && rows.data_disk_size() == 0 &&
           rows.has_index_disk_size() && rows.index_disk_size() == 0 &&
           rows.segment_ids_size() == 0 && rows.num_segment_rows_size() == 0 &&
           rows.segments_file_size_size() == 0 && rows.segments_key_bounds_size() == 0 &&
           rows.segment_group_sizes_size() == 0 && rows.inverted_index_file_info_size() == 0 &&
           rows.zone_maps_size() == 0 && rows.packed_slice_locations_size() == 0 &&
           rows.has_rowset_type() && rows.rowset_type() == BETA_ROWSET && !rows.has_resource_id() &&
           !rows.has_delete_predicate() && !rows.delete_flag() && !rows.is_recycled() &&
           !rows.has_changelog_group() && !rows.has_source_tablet_id() &&
           !rows.has_source_rowset_id();
}

// A full-row writer planned before activation has no native group. Its original
// visible rowset stays intact. The child must refer to that exact load, the
// independently installed activation and the same public version and timestamp.
// The caller pins both placements and verifies the contiguous preceding history.
inline std::optional<PStagedEventReceipt> installed_receipt(
        const ChangelogPairPB& pair, const ChangelogPairPB& owner,
        const StagedWriteSource& observed, int64_t path_hash, int64_t backend_id,
        const TabletMetaPB& base, const TabletMetaPB& companion, const RowsetMetaPB& source,
        const RowsetMetaPB& event) {
    const auto& cut = owner.activation();
    const auto& plan = source.staged_changelog().plan();
    const auto version = source.start_version();
    const auto tso = source.commit_tso().start_tso();
    if (owner.phase() != ChangelogPairPB::PUBLISHED || !owner.has_activation() ||
        !owner.IsInitialized() || !base.changelog_pair().IsInitialized() ||
        owner.SerializeAsString() != base.changelog_pair().SerializeAsString() || backend_id <= 0 ||
        cut.backend_id() != backend_id || !source.IsInitialized() || !event.IsInitialized() ||
        !source.has_staged_changelog() || !source.has_num_rows() || source.num_rows() < 0 ||
        !event.has_empty() || !source.has_empty() || !event.has_rowset_type() ||
        event.rowset_type() != BETA_ROWSET || !source.has_rowset_type() ||
        source.rowset_type() != BETA_ROWSET || !event.has_rowset_state() ||
        event.rowset_state() != VISIBLE || !event.is_changelog() || event.is_recycled() ||
        event.has_changelog_group() || event.has_staged_changelog() || event.has_staged_publish() ||
        event.has_source_tablet_id() || event.has_source_rowset_id() ||
        event.has_delete_predicate() || event.delete_flag() || source.delete_flag() ||
        event.has_resource_id() || source.has_resource_id() || !event.has_num_rows() ||
        event.num_rows() != source.num_rows() || !event.has_num_segments() ||
        !source.has_num_segments() || event.rowset_id_v2().empty() ||
        event.rowset_id_v2() == source.rowset_id_v2() || event.db_id() != cut.db_id() ||
        event.table_id() != cut.table_id() || event.index_id() != cut.companion_index_id() ||
        event.tablet_id() != pair.companion_tablet_id() ||
        event.partition_id() != cut.partition_id() || event.txn_id() != source.txn_id() ||
        !event.has_tablet_schema_hash() || event.tablet_schema_hash() != pair.schema_hash() ||
        !same_id(event.tablet_uid(), cut.companion_uid()) ||
        !same_id(event.load_id(), source.load_id()) || event.start_version() != version ||
        event.end_version() != version || event.commit_tso().start_tso() != tso ||
        event.commit_tso().end_tso() != tso) {
        return std::nullopt;
    }
    if (source.num_rows() == 0 ? !empty_staged_manifest(source) || !empty_staged_manifest(event)
                               : source.empty() || event.empty() || source.num_segments() <= 0 ||
                                         event.num_segments() <= 0) {
        return std::nullopt;
    }
    const RowsetMetaPB* checkpoint = nullptr;
    if (base.inc_rs_metas_size() || companion.inc_rs_metas_size() ||
        !StagedWriteSource::find_checkpoint(base, version, source.rowset_id_v2(), &checkpoint) ||
        (checkpoint && (!checkpoint->IsInitialized() ||
                        checkpoint->SerializeAsString() != source.SerializeAsString()))) {
        return std::nullopt;
    }
    for (const auto& stale : companion.stale_rs_metas()) {
        if (stale.rowset_id_v2() == event.rowset_id_v2() ||
            stale.rowset_id_v2() == source.rowset_id_v2()) {
            return std::nullopt;
        }
    }
    auto physical = StagedWriteSource::capture_visible(plan, pair, cut.partition_id(), path_hash,
                                                       base, companion, source, version, tso);
    if (!physical || *physical != observed) {
        return std::nullopt;
    }
    PStagedEventReceipt proof;
    *proof.mutable_source() = source.staged_changelog();
    *proof.mutable_pair() = owner;
    *proof.mutable_companion_uid() = cut.companion_uid();
    proof.set_prefix_version(cut.committed());
    proof.set_lower_bound(cut.start_tso());
    proof.set_event_tso(tso);
    proof.set_version(version);
    proof.set_event_rows(source.num_rows());
    proof.set_event_rowset_id(event.rowset_id_v2());
    if (event.has_staged_event() &&
        proof.SerializeAsString() != event.staged_event().SerializeAsString()) {
        return std::nullopt;
    }
    return proof;
}

struct InstalledAppend {
    std::string decision_key;
    std::string decision;
    std::string slot_key;
    std::string receipt;
    std::string child_key;
    std::string previous;
    std::string next;
    std::string source;
};

// Only build a new append at the exact end of the checked child prefix. Never
// turn an arbitrary existing child's metadata into an acknowledgement.
inline std::optional<InstalledAppend> prepare_installed_append(
        const ChangelogPairPB& pair, const ChangelogPairPB& owner,
        const StagedWriteSource& observed, int64_t path_hash, int64_t backend_id,
        const TabletMetaPB& base, const std::string& child_key, const std::string& previous,
        const RowsetMetaPB& source, const RowsetMetaPB& event) {
    TabletMetaPB child;
    if (event.has_staged_event() || !child.ParseFromString(previous) ||
        child_key != fmt::format("tabletmeta_{}_{}", child.tablet_id(), child.schema_hash())) {
        return std::nullopt;
    }
    auto proof = installed_receipt(pair, owner, observed, path_hash, backend_id, base, child,
                                   source, event);
    if (!proof) {
        return std::nullopt;
    }
    const auto& cut = owner.activation();
    std::map<int64_t, const RowsetMetaPB*> history;
    for (const auto& row : child.rs_metas()) {
        if (!row.has_start_version() || !row.has_end_version() || row.start_version() < 0 ||
            row.start_version() > row.end_version() || row.end_version() >= proof->version() ||
            !row.has_rowset_state() || row.rowset_state() != VISIBLE || row.is_recycled() ||
            row.has_delete_predicate() || row.rowset_id_v2().empty() ||
            !history.emplace(row.start_version(), &row).second ||
            (row.end_version() > cut.frozen() && row.start_version() != row.end_version()) ||
            row.rowset_id_v2() == event.rowset_id_v2() ||
            row.rowset_id_v2() == source.rowset_id_v2() ||
            (row.has_staged_event() &&
             (row.staged_event().source().rowset_id() == source.rowset_id_v2() ||
              row.staged_event().source().rowset_id() == event.rowset_id_v2()))) {
            return std::nullopt;
        }
    }
    int64_t next = 0;
    int64_t last_tso = cut.start_tso() - 1;
    for (const auto& [start, row] : history) {
        if (start != next) {
            return std::nullopt;
        }
        next = row->end_version() + 1;
        if (start <= cut.frozen()) {
            if (!row->empty() || row->num_rows() || row->num_segments() ||
                has_private_evidence(*row) || row->has_changelog_group()) {
                return std::nullopt;
            }
            continue;
        }
        const auto tso = row->commit_tso().start_tso();
        if (tso <= last_tso || tso >= proof->event_tso() || row->commit_tso().end_tso() != tso ||
            row->txn_id() == source.txn_id() ||
            (start == cut.committed() && tso != cut.last_event_tso())) {
            return std::nullopt;
        }
        last_tso = tso;
    }
    if (next != proof->version()) {
        return std::nullopt;
    }
    auto* stored = child.add_rs_metas();
    *stored = event;
    *stored->mutable_staged_event() = *proof;
    return InstalledAppend {activation_key(pair, base.tablet_uid()),
                            owner.SerializeAsString(),
                            visible_slot(source, pair),
                            "installed1:" + proof->SerializeAsString(),
                            child_key,
                            previous,
                            child.SerializeAsString(),
                            source.SerializeAsString()};
}

// Read-only validation of one prepared pair from a pinned, complete prefix.
// The caller verifies slot absence, uniqueness, contiguity and the journal cut.
// A staged event is not interchangeable with an ordinary commit timestamp.
inline std::optional<int64_t> recording_prefix_tso(
        const TabletMetaPB& base, const TabletMetaPB& child, const RowsetMetaPB& source,
        const RowsetMetaPB& event, int64_t period, int64_t version, int64_t previous) {
    const auto& owner = base.changelog_pair();
    const auto& pair = child.changelog_pair();
    const auto& cut = owner.activation();
    const auto& proof = event.staged_event();
    const auto& plan = source.staged_changelog().plan();
    if (period <= 0 || owner.period_id() != period || owner.phase() != ChangelogPairPB::PUBLISHED ||
        !owner.has_activation() || !matches(owner, pair) || !suffix_detail::valid_cut(pair, cut) ||
        !cut.has_last_event_tso() || version <= cut.frozen() || version > cut.committed() ||
        base.in_restore_mode() || child.in_restore_mode() || base.tablet_state() != PB_RUNNING ||
        child.tablet_state() != PB_RUNNING || !same_id(base.tablet_uid(), cut.base_uid()) ||
        !same_id(child.tablet_uid(), cut.companion_uid()) || !event.IsInitialized() ||
        !source.IsInitialized() || !source.has_staged_publish() || !source.has_staged_changelog() ||
        !owns_private_event(event, pair, child.tablet_uid(), cut.table_id(), cut.partition_id()) ||
        proof.version() != version || proof.event_tso() > cut.last_event_tso() ||
        (version == cut.committed()) != (proof.event_tso() == cut.last_event_tso()) ||
        (version == cut.frozen() + 1 ? previous != cut.start_tso() - 1
                                     : previous < cut.start_tso()) ||
        proof.event_tso() <= previous || source.rowset_id_v2() != proof.source().rowset_id() ||
        proof.source().SerializeAsString() != source.staged_changelog().SerializeAsString() ||
        source.num_rows() != event.num_rows() || plan.db_id() != cut.db_id() ||
        plan.source_period_id() != cut.source_period_id() ||
        plan.source_index_id() != cut.base_index_id() ||
        plan.companion_index_id() != cut.companion_index_id() ||
        plan.mapping().SerializeAsString() != cut.mapping().SerializeAsString() ||
        !StagedWriteSource::matches_private_prefix(pair, base, child, source, proof)) {
        return std::nullopt;
    }
    return proof.event_tso();
}

// Restoring a publication always requires both pieces of persisted evidence.
// In particular, never synthesize an acknowledgement from a matching row count.
inline bool verify_installed_event(const ChangelogPairPB& pair, const ChangelogPairPB& owner,
                                   const StagedWriteSource& observed, int64_t path_hash,
                                   int64_t backend_id, const TabletMetaPB& base,
                                   const TabletMetaPB& companion, const RowsetMetaPB& source,
                                   const RowsetMetaPB& event, const std::string& key,
                                   const std::string& value) {
    if (!event.has_staged_event() || key != visible_slot(source, pair)) {
        return false;
    }
    auto proof = installed_receipt(pair, owner, observed, path_hash, backend_id, base, companion,
                                   source, event);
    return proof && value == "installed1:" + proof->SerializeAsString();
}

inline std::string installed_row_key(const PUniqueId& uid, const std::string& id) {
    return fmt::format("rst_{:016x}-{:016x}_{}", static_cast<uint64_t>(uid.hi()),
                       static_cast<uint64_t>(uid.lo()), id);
}

// Pin both kinds of publication to the same RocksDB sequence as the candidate.
// Entries are indexed by actual rows, never by a potentially corrupt high-water
// mark. A checkpointed source and an individual key must agree byte for byte.
class InstalledHistory {
public:
    bool collect(const ChangelogPairPB& owner, const TabletMetaPB& child, const RowsetMetaPB& next,
                 const RowsetMetaPB& event, std::vector<std::string>* keys) {
        const auto& cut = owner.activation();
        std::map<int64_t, const RowsetMetaPB*> ordered;
        std::unordered_set<int64_t> transactions {next.txn_id()};
        std::unordered_set<std::string_view> ids {next.rowset_id_v2(), event.rowset_id_v2()};
        if (ids.size() != 2 || next.start_version() <= cut.committed() ||
            !suffix_detail::valid_cut(child.changelog_pair(), cut)) {
            return false;
        }
        for (const auto& row : child.rs_metas()) {
            if (!row.has_start_version() || !row.has_end_version() || row.start_version() < 0 ||
                row.start_version() > row.end_version() ||
                row.end_version() >= next.start_version() || !row.has_rowset_state() ||
                row.rowset_state() != VISIBLE || row.is_recycled() || row.has_delete_predicate() ||
                row.rowset_id_v2().empty() || !ids.insert(row.rowset_id_v2()).second ||
                !ordered.emplace(row.start_version(), &row).second) {
                return false;
            }
        }
        int64_t expected = 0;
        int64_t previous = cut.start_tso() - 1;
        for (const auto& [version, row] : ordered) {
            if (version != expected) {
                return false;
            }
            expected = row->end_version() + 1;
            if (version <= cut.frozen()) {
                if (row->end_version() > cut.frozen() || !row->empty() || row->num_rows() ||
                    row->num_segments() || has_private_evidence(*row) ||
                    row->has_changelog_group()) {
                    return false;
                }
                continue;
            }
            const auto tso = row->commit_tso().start_tso();
            if (version != row->end_version() || !row->is_changelog() ||
                row->has_staged_event() == row->has_changelog_group() ||
                row->has_staged_changelog() || row->has_staged_publish() || row->txn_id() <= 0 ||
                !transactions.insert(row->txn_id()).second || !row->commit_tso().has_start_tso() ||
                !row->commit_tso().has_end_tso() || tso <= previous ||
                tso >= next.commit_tso().start_tso() || tso != row->commit_tso().end_tso() ||
                (version == cut.committed() && tso != cut.last_event_tso())) {
                return false;
            }
            previous = tso;
            const auto& id = source_id(*row);
            if (id.empty() || !ids.insert(id).second) {
                return false;
            }
            _rows.emplace_back(row, keys->size());
            const auto& uid = cut.base_uid();
            keys->push_back(installed_row_key(uid, id));
            keys->push_back(fmt::format("pui_{}_{}_{}", owner.base_tablet_id(), cut.partition_id(),
                                        row->txn_id()));
            keys->push_back(visible_slot(uid, owner, version));
            keys->push_back(installed_row_key(cut.companion_uid(), row->rowset_id_v2()));
        }
        return expected == next.start_version();
    }

    // A checkpoint may fold any preceding visible rowsets while a worker is
    // building the next one. Validate the logical prefix against BOTH sources
    // at this snapshot. Never reinstall an older tablet header over a writer.
    bool destination(const TabletMetaPB& expected, const RowsetMetaPB& event,
                     const std::vector<rocksdb::Status>& status,
                     const std::vector<std::string>& values, bool* exists) const {
        TabletMetaPB disk;
        if (!disk.ParseFromString(values[1]) || disk.inc_rs_metas_size() ||
            disk.stale_rs_metas_size() || expected.stale_rs_metas_size()) {
            return false;
        }
        TabletMetaPB identity = expected;
        identity.clear_rs_metas();
        std::map<int64_t, const RowsetMetaPB*> remaining;
        for (const auto& row : expected.rs_metas()) {
            remaining.emplace(row.start_version(), &row);
        }
        bool folded = false;
        for (const auto& row : disk.rs_metas()) {
            if (!row.has_start_version() || !row.has_end_version() ||
                row.start_version() > row.end_version()) {
                return false;
            }
            if (row.start_version() > event.start_version()) {
                // A checkpoint may already include a later native event. It cannot
                // prove this gap, and inserting here must preserve commit order.
                const auto& later = row.commit_tso();
                if (row.rowset_id_v2() == event.rowset_id_v2() || row.txn_id() == event.txn_id() ||
                    !later.has_start_tso() || !later.has_end_tso() ||
                    later.start_tso() <= event.commit_tso().end_tso() ||
                    later.end_tso() < later.start_tso() ||
                    later.end_tso() == std::numeric_limits<int64_t>::max()) {
                    return false;
                }
                continue;
            }
            if (row.start_version() == event.start_version()) {
                if (folded || row.SerializeAsString() != event.SerializeAsString()) {
                    return false;
                }
                folded = true;
                continue;
            }
            auto it = remaining.find(row.start_version());
            if (it == remaining.end() ||
                it->second->SerializeAsString() != row.SerializeAsString()) {
                return false;
            }
            remaining.erase(it);
        }
        disk.clear_rs_metas();
        if (identity.SerializeAsString() != disk.SerializeAsString()) {
            return false;
        }
        for (const auto& [prior, index] : _rows) {
            if (status[index + 3].ok()) {
                if (values[index + 3] != prior->SerializeAsString()) {
                    return false;
                }
                remaining.erase(prior->start_version());
            }
        }
        if (!remaining.empty() || (status[6].ok() && values[6] != event.SerializeAsString())) {
            return false;
        }
        *exists = folded || status[6].ok();
        return true;
    }

    bool verify(const ChangelogPairPB& owner, const TabletMetaPB& base, const TabletMetaPB& child,
                const std::vector<rocksdb::Status>& status,
                const std::vector<std::string>& values) const {
        const auto& pair = child.changelog_pair();
        const auto& cut = owner.activation();
        for (const auto& [event, index] : _rows) {
            if (index + 2 >= values.size() || status.size() != values.size() ||
                !status[index + 1].IsNotFound()) {
                return false;
            }
            const auto version = event->start_version();
            const auto tso = event->commit_tso().start_tso();
            const auto& id = source_id(*event);
            const RowsetMetaPB* checkpoint = nullptr;
            if (!StagedWriteSource::find_checkpoint(base, version, id, &checkpoint)) {
                return false;
            }
            RowsetMetaPB standalone;
            const RowsetMetaPB* selected = checkpoint;
            if (status[index].ok()) {
                if (!standalone.ParseFromString(values[index]) ||
                    (checkpoint &&
                     checkpoint->SerializeAsString() != standalone.SerializeAsString())) {
                    return false;
                }
                selected = &standalone;
            }
            if (!selected || selected->rowset_id_v2() != id ||
                selected->start_version() != version || selected->end_version() != version) {
                return false;
            }
            const auto& source = *selected;
            const auto& plan = source.staged_changelog().plan();
            const auto& slot = values[index + 2];
            if (version <= cut.committed()) {
                const auto& proof = event->staged_event();
                if (!status[index + 2].IsNotFound() ||
                    !owns_private_event(*event, pair, child.tablet_uid(), cut.table_id(),
                                        cut.partition_id()) ||
                    proof.prefix_version() != cut.frozen() ||
                    proof.lower_bound() != cut.start_tso() ||
                    proof.source().SerializeAsString() !=
                            source.staged_changelog().SerializeAsString() ||
                    source.num_rows() != event->num_rows() || plan.db_id() != cut.db_id() ||
                    plan.source_period_id() != cut.source_period_id() ||
                    plan.source_index_id() != cut.base_index_id() ||
                    plan.companion_index_id() != cut.companion_index_id() ||
                    plan.mapping().SerializeAsString() != cut.mapping().SerializeAsString() ||
                    !StagedWriteSource::matches_private_prefix(pair, base, child, source, proof)) {
                    return false;
                }
            } else if (!status[index + 2].ok()) {
                return false;
            } else if (event->has_staged_event()) {
                auto observed = StagedWriteSource::capture_visible(plan, pair, cut.partition_id(),
                                                                   owner.path_hash(), base, child,
                                                                   source, version, tso);
                if (!observed ||
                    !verify_installed_event(pair, owner, *observed, owner.path_hash(),
                                            cut.backend_id(), base, child, source, *event,
                                            visible_slot(source, pair), slot)) {
                    return false;
                }
            } else {
                PendingPublishInfoPB info;
                const auto& group = source.changelog_group();
                if (!visible_detail::valid_rows(source, *event) ||
                    !matches(pair, group.prepared()) ||
                    !visible_detail::decode(source, *event, slot, &info) ||
                    info.changelog_column_mappings().SerializeAsString() !=
                            cut.mapping().SerializeAsString() ||
                    !suffix_detail::visible_half(source, pair, cut, group, tso, false) ||
                    !suffix_detail::visible_half(*event, pair, cut, group, tso, true)) {
                    return false;
                }
            }
        }
        return true;
    }

private:
    static const std::string& source_id(const RowsetMetaPB& event) {
        return event.has_staged_event() ? event.staged_event().source().rowset_id()
                                        : event.changelog_group().base_rowset();
    }

    std::vector<std::pair<const RowsetMetaPB*, size_t>> _rows;
};

// Never infer an activation from a source row or a gap. The caller must
// independently confirm the FE command, pin the same source, backend and
// transition, and serialize with publication and cleanup through the sync.
struct FirstHandoff {
    const ChangelogPairPB& decision;
    const PStagedChangelogWrite& plan;
    const StagedWriteSource& inspected;
    int64_t version;
    int64_t event_tso;
    int64_t through;
};

// Match the bounded pending-inspection page in ChangelogSourceWindow. A version
// inside this page is only a candidate. The same snapshot must still prove every
// intervening native pair and its publication slot, in commit order.
inline bool in_first_handoff_page(int64_t committed, int64_t version) {
    constexpr int64_t page_size = 128;
    return committed >= 0 && version > committed && version != std::numeric_limits<int64_t>::max() &&
           version - committed <= page_size;
}

// Check the pre-existing native suffix, including any event after the missing
// one, at the very same sequence as the prefix and the delayed transaction.
// Never replace a checkpoint. Competing writer registrations are a reason to
// defer this background attempt, not a reason to wait on a writer.
inline bool first_handoff_history(rocksdb::DB& db, rocksdb::ColumnFamilyHandle* family,
                                  const rocksdb::ReadOptions& options, const FirstHandoff& first,
                                  const TabletMetaPB& base, TabletMetaPB child,
                                  const RowsetMetaPB& source, const RowsetMetaPB& event) {
    const auto& pair = child.changelog_pair();
    const auto& cut = first.decision.activation();
    if (!options.snapshot || !suffix_detail::valid_cut(pair, cut) ||
        !matches(first.decision, pair) || !matches(base.changelog_pair(), pair) ||
        base.changelog_pair().phase() != ChangelogPairPB::PREPARED ||
        base.changelog_pair().has_activation() || base.changelog_tablet_id() != 0 ||
        !in_first_handoff_page(cut.committed(), first.version) ||
        first.through < first.version || first.through == std::numeric_limits<int64_t>::max() ||
        base.inc_rs_metas_size() || child.inc_rs_metas_size() ||
        base.in_restore_mode() || child.in_restore_mode()) {
        return false;
    }
    const auto physical = StagedWriteSource::capture_visible(
            first.plan, pair, cut.partition_id(), pair.path_hash(), base, child, source,
            first.version, first.event_tso);
    if (!physical || *physical != first.inspected) {
        return false;
    }
    ActivationTail tail(cut.committed());
    bool found = false;
    auto add = [&](const RowsetMetaPB& row, bool right, bool standalone) {
        if (!row.IsInitialized() || !row.has_rowset_state() || row.rowset_state() != VISIBLE ||
            !row.has_start_version() || !row.has_end_version() ||
            row.start_version() > row.end_version() || row.rowset_id_v2().empty() ||
            row.rowset_id_v2() == event.rowset_id_v2() || row.is_recycled()) {
            return false;
        }
        if (row.end_version() <= cut.committed()) {
            return row.txn_id() != source.txn_id() && row.rowset_id_v2() != source.rowset_id_v2();
        }
        if (row.start_version() == first.version) {
            if (right || (found && !standalone) ||
                row.SerializeAsString() != source.SerializeAsString()) {
                return false;
            }
            found = true;
            return true;
        }
        return tail.add(row, right, standalone);
    };
    for (const auto& row : base.rs_metas()) {
        if (!add(row, false, false)) {
            return false;
        }
    }
    for (const auto& row : child.rs_metas()) {
        if (row.rowset_id_v2() == event.rowset_id_v2()) {
            return false;
        }
    }
    if (!tail.split_child(&child)) {
        return false;
    }
    std::unique_ptr<rocksdb::Iterator> it(db.NewIterator(options, family));
    for (bool right : {false, true}) {
        const auto& header = right ? child : base;
        auto partial = fmt::format("pui_{}_", header.tablet_id());
        it->Seek(partial);
        if (!it->status().ok() || (it->Valid() && it->key().starts_with(partial))) {
            return false;
        }
        auto prefix = installed_row_key(header.tablet_uid(), "");
        for (it->Seek(prefix); it->Valid() && it->key().starts_with(prefix); it->Next()) {
            RowsetMetaPB row;
            if (!row.ParseFromString(it->value().ToString()) ||
                it->key().ToString() != prefix + row.rowset_id_v2() ||
                row.tablet_id() != header.tablet_id() || !row.has_tablet_uid() ||
                !same_id(row.tablet_uid(), header.tablet_uid()) ||
                row.partition_id() != cut.partition_id() || !add(row, right, true)) {
                return false;
            }
        }
        if (!it->status().ok()) {
            return false;
        }
    }
    auto lookup = [&](const std::string& key, std::optional<std::string>* out) {
        std::string value;
        auto s = db.Get(options, family, key, &value);
        if (s.ok()) {
            *out = std::move(value);
        }
        return s.ok() || s.IsNotFound();
    };
    return found && tail.inspect_first_handoff(pair, cut, first.plan, first.version,
                                               first.event_tso, first.through, source, child,
                                               lookup) ==
                            ActivationTail::HandoffObservation::MISSING_FIRST_EVENT;
}

// Only competing late-event workers serialize with each other. Ordinary
// publishers and checkpointing do not take the worker mutex. The original
// visible base version identifies its sole writer. Its staged tag excludes
// a native group for this version. Never hold a tablet write lock for sync.
// A reboot folds the decision into the base header and removes its separate
// key. If both exist they must agree. A malformed standalone row is a veto.
inline rocksdb::Status check_installed(rocksdb::DB& db, rocksdb::ColumnFamilyHandle* family,
                                       const InstalledAppend& entry, rocksdb::WriteBatch* batch,
                                       const FirstHandoff* first = nullptr,
                                       const rocksdb::Snapshot* snapshot = nullptr) {
    ChangelogPairPB owner;
    RowsetMetaPB original;
    TabletMetaPB before;
    TabletMetaPB after;
    if (!family || !owner.ParseFromString(entry.decision) ||
        !original.ParseFromString(entry.source) || !before.ParseFromString(entry.previous) ||
        !after.ParseFromString(entry.next) || after.rs_metas_size() == 0 ||
        owner.phase() != ChangelogPairPB::PUBLISHED || !owner.has_activation() ||
        entry.decision_key != activation_key(owner, owner.activation().base_uid()) ||
        entry.slot_key != visible_slot(original, owner) ||
        entry.child_key !=
                fmt::format("tabletmeta_{}_{}", owner.companion_tablet_id(), owner.schema_hash())) {
        return rocksdb::Status::InvalidArgument("Incomplete installed changelog append");
    }
    const auto& cut = owner.activation();
    const auto& uid = cut.base_uid();
    const auto& pair = before.changelog_pair();
    const auto& plan = original.staged_changelog().plan();
    const auto header =
            fmt::format("tabletmeta_{}_{}", owner.base_tablet_id(), cut.base_schema_hash());
    const auto row = installed_row_key(uid, original.rowset_id_v2());
    const auto partial = fmt::format("pui_{}_{}_{}", owner.base_tablet_id(), cut.partition_id(),
                                     original.txn_id());
    const auto& event = after.rs_metas(after.rs_metas_size() - 1);
    const auto target = installed_row_key(cut.companion_uid(), event.rowset_id_v2());
    InstalledHistory prior;
    std::vector<std::string> requested {header,
                                        entry.child_key,
                                        entry.decision_key,
                                        entry.slot_key,
                                        row,
                                        partial,
                                        target,
                                        preparation_slot(owner.base_tablet_id(), uid)};
    if (!prior.collect(owner, before, original, event, &requested)) {
        return rocksdb::Status::Aborted("Invalid installed changelog version sequence");
    }
    const std::vector<rocksdb::Slice> keys(requested.begin(), requested.end());
    std::vector<rocksdb::ColumnFamilyHandle*> families(keys.size(), family);
    std::vector<std::string> values;
    rocksdb::ReadOptions options;
    options.snapshot = snapshot;
    const auto status = db.MultiGet(options, families, keys, &values);
    if (status.size() != keys.size() || values.size() != keys.size()) {
        return rocksdb::Status::Corruption("Incomplete installed changelog snapshot");
    }
    for (size_t i = 0; i < keys.size(); ++i) {
        if (!status[i].ok() && !(i >= 2 && status[i].IsNotFound())) {
            return status[i];
        }
    }
    TabletMetaPB base;
    if (status[5].ok() || !base.ParseFromString(values[0]) ||
        (status[7].ok() && !project_inspection_preparation(values[7], pair, &base)) ||
        (status[2].ok() &&
         (values[2] != entry.decision || !project_inspection_owner(values[2], pair, &base))) ||
        (!first && base.changelog_pair().SerializeAsString() != entry.decision)) {
        return rocksdb::Status::Aborted("Installed changelog decision changed");
    }
    if (first) {
        TabletMetaPB durable;
        if (!batch || batch->Count() || !snapshot || status[2].ok() || status[3].ok() ||
            status[6].ok() || first->decision.SerializeAsString() != entry.decision ||
            !durable.ParseFromString(values[1]) ||
            !first_handoff_history(db, family, options, *first, base, std::move(durable),
                                    original, event) ||
            !project_inspection_owner(entry.decision, pair, &base)) {
            return rocksdb::Status::Aborted("Unverified first changelog handoff");
        }
    }
    // Only the original source must match. Unrelated newer base versions can
    // advance before this check without forcing a retry of the writer.
    RowsetMetaPB source;
    if (status[4].ok()) {
        if (values[4] != entry.source) {
            return rocksdb::Status::Aborted("Conflicting installed changelog source");
        }
        source = original;
    } else {
        const RowsetMetaPB* checkpoint = nullptr;
        if (!StagedWriteSource::find_checkpoint(base, original.start_version(),
                                                original.rowset_id_v2(), &checkpoint) ||
            !checkpoint || checkpoint->SerializeAsString() != entry.source) {
            return rocksdb::Status::Aborted("Missing installed changelog source");
        }
        source = *checkpoint;
    }
    auto physical = StagedWriteSource::capture_visible(
            plan, pair, cut.partition_id(), owner.path_hash(), base, before, source,
            source.start_version(), source.commit_tso().start_tso());
    if (!physical || !prior.verify(owner, base, before, status, values) ||
        !verify_installed_event(pair, owner, *physical, owner.path_hash(), cut.backend_id(), base,
                                after, source, event, entry.slot_key, entry.receipt)) {
        return rocksdb::Status::Aborted("Unverified installed changelog rowset");
    }
    bool exists = false;
    if (!prior.destination(before, event, status, values, &exists)) {
        return rocksdb::Status::Aborted("Conflicting installed destination snapshot");
    }
    const auto encoded = event.SerializeAsString();
    after.mutable_rs_metas()->RemoveLast();
    if (before.SerializeAsString() != after.SerializeAsString()) {
        return rocksdb::Status::Aborted("Installed changelog append changed prior history");
    }
    if (status[3].ok()) {
        if (values[3] == entry.receipt && exists) {
            return rocksdb::Status::OK();
        }
        return rocksdb::Status::Aborted("Conflicting installed changelog receipt");
    }
    if (exists) {
        return rocksdb::Status::Aborted("Installed changelog destination changed");
    }
    if (!batch) {
        return rocksdb::Status::NotFound("No installed receipt");
    }
    if (first) {
        auto bind = batch->Put(family, entry.decision_key, entry.decision);
        if (!bind.ok()) {
            return bind;
        }
    }
    auto add = batch->Put(family, target, encoded);
    return add.ok() ? batch->Put(family, entry.slot_key, entry.receipt) : add;
}

// Only the separately authorized first handoff may create an activation.
// A missing decision remains a hard error for every ordinary append.
inline rocksdb::Status sync_first_handoff(rocksdb::DB& db, rocksdb::ColumnFamilyHandle* family,
                                          const InstalledAppend& entry,
                                          const FirstHandoff& first, bool& submitted) {
    submitted = false;
    rocksdb::WriteBatch batch;
    {
        rocksdb::ManagedSnapshot pinned(&db);
        auto check = check_installed(db, family, entry, &batch, &first, pinned.snapshot());
        if (!check.ok()) {
            return check;
        }
    }
    if (batch.Count() != 3) {
        return rocksdb::Status::Aborted("Incomplete first changelog handoff");
    }
    rocksdb::WriteOptions options;
    options.sync = true;
    submitted = true;
    return db.Write(options, &batch);
}

// A failed snapshot has no durable side effects. Once Write is called, its
// status alone cannot tell the caller whether it is safe to discard event files.
inline rocksdb::Status sync_installed(rocksdb::DB& db, rocksdb::ColumnFamilyHandle* family,
                                      const InstalledAppend& entry, bool& submitted) {
    submitted = false;
    rocksdb::WriteBatch batch;
    auto checked = check_installed(db, family, entry, &batch);
    if (!checked.ok() || !batch.Count()) {
        return checked;
    }
    rocksdb::WriteOptions options;
    options.sync = true;
    submitted = true;
    return db.Write(options, &batch);
}

// After a restart there is no pending writer or remembered event ID. Start
// with a freshly observed base row and the logical child prefix before that
// version. The slot only locates a candidate. The last MultiGet must still
// prove the complete pair at one sequence number, even across a checkpoint.
struct InstalledLookup {
    const StagedWriteSource& observed;
    int64_t path_hash;
    int64_t backend_id;
    const TabletMetaPB& base;
    const TabletMetaPB& prefix;
    const RowsetMetaPB& source;
};

inline rocksdb::Status read_installed(rocksdb::DB& db, rocksdb::ColumnFamilyHandle* family,
                                      const InstalledLookup& lookup, RowsetMetaPB* result) {
    if (!result) {
        return rocksdb::Status::InvalidArgument("Missing installed event output");
    }
    result->Clear();
    const auto& [observed, path, backend, base, prefix, source] = lookup;
    const auto& pair = prefix.changelog_pair();
    const auto& owner = base.changelog_pair();
    if (!family || !base.IsInitialized() || !prefix.IsInitialized() || !source.IsInitialized() ||
        !source.has_staged_changelog() || !owner.has_activation() ||
        owner.phase() != ChangelogPairPB::PUBLISHED || !matches(owner, pair) ||
        owner.activation().backend_id() != backend || owner.path_hash() != path) {
        return rocksdb::Status::InvalidArgument("Invalid installed lookup");
    }
    const auto slot = visible_slot(source, pair);
    std::string receipt;
    auto status = db.Get({}, family, slot, &receipt);
    if (!status.ok()) {
        return status;
    }
    constexpr std::string_view marker = "installed1:";
    PStagedEventReceipt proof;
    if (!receipt.starts_with(marker) || !proof.ParseFromString(receipt.substr(marker.size())) ||
        proof.pair().SerializeAsString() != owner.SerializeAsString() ||
        proof.source().SerializeAsString() != source.staged_changelog().SerializeAsString() ||
        proof.version() != source.start_version() || proof.event_rowset_id().empty()) {
        return rocksdb::Status::Aborted("Unexpected installed receipt");
    }
    const auto header = fmt::format("tabletmeta_{}_{}", prefix.tablet_id(), prefix.schema_hash());
    const auto target =
            installed_row_key(owner.activation().companion_uid(), proof.event_rowset_id());
    std::string bytes;
    RowsetMetaPB event;
    status = db.Get({}, family, target, &bytes);
    if (status.ok()) {
        if (!event.ParseFromString(bytes)) {
            return rocksdb::Status::Aborted("Unreadable installed event");
        }
    } else if (status.IsNotFound()) {
        status = db.Get({}, family, header, &bytes);
        if (!status.ok() && !status.IsNotFound()) {
            return status;
        }
        TabletMetaPB checkpoint;
        const RowsetMetaPB* row = nullptr;
        if (!status.ok() || !checkpoint.ParseFromString(bytes) ||
            !StagedWriteSource::find_checkpoint(checkpoint, proof.version(),
                                                proof.event_rowset_id(), &row) ||
            !row) {
            return rocksdb::Status::Aborted("Installed receipt lost its event");
        }
        event = *row;
    } else {
        return status;
    }
    if (!verify_installed_event(pair, owner, observed, path, backend, base, prefix, source, event,
                                slot, receipt)) {
        return rocksdb::Status::Aborted("Installed event identity changed");
    }
    RowsetMetaPB bare = event;
    bare.clear_staged_event();
    auto request = prepare_installed_append(pair, owner, observed, path, backend, base, header,
                                            prefix.SerializeAsString(), source, bare);
    if (!request || request->receipt != receipt) {
        return rocksdb::Status::Aborted("Installed prefix changed");
    }
    status = check_installed(db, family, *request, nullptr);
    if (status.ok()) {
        result->Swap(&event);
    } else if (status.IsNotFound()) {
        return rocksdb::Status::Aborted("Installed evidence disappeared during verification");
    }
    return status;
}

} // namespace doris::changelog_pair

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

#include "storage/tablet/recording_range.h"
#include "storage/tablet/staged_changelog_write.h"

namespace doris::changelog_pair {

// Resolve old, private and native intervals of a DUP snapshot. The caller pins both tablets
// and compares the original FE period again before exposing any scan ranges.
// Nothing here relaxes the ordinary segment reader's missing-TSO check.
class RecordingPrefix {
public:
    using Rows = std::map<int64_t, const RowsetMetaPB*>;

    // Exclusive boundary. This is a bound on the private interval only, never
    // a replacement for native predicates or a fabricated timestamp on old data.
    std::optional<int64_t> through(const ChangelogPairPB& current, int64_t exclusive) const {
        if (!current.IsInitialized() || !current.has_activation() ||
            exclusive <= current.activation().start_tso() || current.SerializeAsString() != _decision) {
            return std::nullopt;
        }
        auto stop = _order.lower_bound(exclusive);
        if (stop == _order.begin()) {
            return current.activation().frozen();
        }
        return (--stop)->second;
    }

    // Split only an unmodified DUP AS OF scan of this period. The result is indexed
    // by the caller's pinned reader list; the reader order need not be version order.
    // Native predicates stay on native rowsets. Nothing here supplies a column value.
    using Route = RecordingRoute;
    using Bound = RecordingBound;

    static std::optional<std::vector<Route>> route(rocksdb::DB& db, rocksdb::ColumnFamilyHandle* family,
                                                   const ChangelogPairPB& decision, const Bound& bound,
                                                   const std::vector<RowsetMetaPB>& captured,
                                                   const Rows& events) {
        return classify(db, family, decision, bound, captured, &events);
    }

    // A base scanner pins base readers only. Obtain the private event identities
    // from the companion header at the very same sequence as the owner and rows.
    static std::optional<std::vector<Route>> route(rocksdb::DB& db, rocksdb::ColumnFamilyHandle* family,
                                                   const ChangelogPairPB& decision, const Bound& bound,
                                                   const std::vector<RowsetMetaPB>& captured) {
        return classify(db, family, decision, bound, captured, nullptr);
    }

private:
    static std::optional<std::vector<Route>> classify(
            rocksdb::DB& db, rocksdb::ColumnFamilyHandle* family, const ChangelogPairPB& decision,
            const Bound& bound, const std::vector<RowsetMetaPB>& captured, const Rows* events) {
        const auto& cut = decision.activation();
        if (!decision.IsInitialized() || !decision.has_activation() || bound.period <= 0 ||
            decision.period_id() != bound.period || bound.start_tso != cut.start_tso() ||
            bound.exclusive <= bound.start_tso || bound.version < cut.committed() ||
            bound.version == std::numeric_limits<int64_t>::max() || captured.empty()) {
            return std::nullopt;
        }

        Rows base_rows;
        Rows sources;
        std::map<int64_t, int64_t> versions;
        std::unordered_set<std::string_view> identities;
        for (const auto& row : captured) {
            if (!row.IsInitialized() || !row.has_rowset_state() || row.rowset_state() != VISIBLE ||
                !row.has_start_version() || !row.has_end_version() || row.start_version() < 0 ||
                row.end_version() < row.start_version() || row.end_version() > bound.version ||
                row.is_recycled() || row.is_changelog() || row.delete_flag() ||
                row.has_delete_predicate() || row.rowset_id_v2().empty() ||
                !identities.insert(row.rowset_id_v2()).second ||
                row.tablet_id() != decision.base_tablet_id() || row.partition_id() != cut.partition_id() ||
                !row.has_tablet_uid() || !same_id(row.tablet_uid(), cut.base_uid()) ||
                !row.has_tablet_schema_hash() || row.tablet_schema_hash() != cut.base_schema_hash() ||
                !versions.emplace(row.start_version(), row.end_version()).second) {
                return std::nullopt;
            }
            // Both sides of the private interval must match a durable
            // rowset. Only private sources have a matching event receipt.
            if (row.end_version() <= cut.frozen() || row.start_version() > cut.committed()) {
                base_rows.emplace(row.start_version(), &row);
            } else {
                if (row.start_version() != row.end_version()) {
                    return std::nullopt;
                }
                sources.emplace(row.start_version(), &row);
            }
        }
        int64_t next = 0;
        for (const auto& [first, last] : versions) {
            if (first != next) {
                return std::nullopt;
            }
            next = last + 1;
        }
        if (next != bound.version + 1) {
            return std::nullopt;
        }
        auto prefix = read_checked(db, family, decision, bound.backend, sources, events, &base_rows,
                                   bound.exclusive);
        if (!prefix) {
            return std::nullopt;
        }
        const auto through_version = prefix->through(decision, bound.exclusive);
        if (!through_version) {
            return std::nullopt;
        }
        std::vector<Route> routes;
        routes.reserve(captured.size());
        for (const auto& row : captured) {
            if (row.end_version() <= cut.frozen()) {
                routes.push_back(Route::BASELINE);
            } else if (row.end_version() <= cut.committed()) {
                routes.push_back(row.end_version() <= *through_version ? Route::STAGED : Route::EXCLUDED);
            } else {
                const auto& tso = row.commit_tso();
                if (row.start_version() <= cut.committed() || !tso.has_start_tso() ||
                    !tso.has_end_tso() || tso.start_tso() < bound.start_tso ||
                    (cut.has_last_event_tso() && tso.start_tso() <= cut.last_event_tso()) ||
                    tso.end_tso() < tso.start_tso() ||
                    (row.start_version() == row.end_version() && tso.start_tso() != tso.end_tso())) {
                    return std::nullopt;
                }
                routes.push_back(Route::NATIVE);
            }
        }
        return routes;
    }

public:
    static std::optional<RecordingPrefix> read(rocksdb::DB& db, rocksdb::ColumnFamilyHandle* family,
                                                const ChangelogPairPB& decision, int64_t backend,
                                                const Rows& sources, const Rows& events) {
        return read_checked(db, family, decision, backend, sources, &events, nullptr, 0);
    }

private:
    static std::optional<RecordingPrefix> read_checked(
            rocksdb::DB& db, rocksdb::ColumnFamilyHandle* family, const ChangelogPairPB& decision,
            int64_t backend, const Rows& sources, const Rows* supplied, const Rows* base_rows,
            int64_t exclusive) {
        if (!family || !decision.IsInitialized() || !decision.has_activation() ||
            decision.phase() != ChangelogPairPB::PUBLISHED || !valid(decision)) {
            return std::nullopt;
        }
        const auto& cut = decision.activation();
        if (backend <= 0 || cut.backend_id() != backend || cut.start_tso() <= 0 || cut.frozen() < 0 ||
            cut.committed() < cut.frozen() ||
            cut.committed() == std::numeric_limits<int64_t>::max() ||
            static_cast<uint64_t>(cut.committed() - cut.frozen()) != sources.size() ||
            (supplied && supplied->size() != sources.size())) {
            return std::nullopt;
        }
        rocksdb::ManagedSnapshot pinned(&db);
        rocksdb::ReadOptions options;
        options.snapshot = pinned.snapshot();
        if (!options.snapshot) {
            return std::nullopt;
        }
        options.fill_cache = false;
        auto load = [&](const std::string& key, std::optional<std::string>* out) {
            std::string value;
            auto status = db.Get(options, family, key, &value);
            if (status.ok()) {
                *out = std::move(value);
            }
            return status.ok() || status.IsNotFound();
        };
        auto header = [&](int64_t id, int32_t hash, TabletMetaPB* output) {
            std::string data;
            const auto key = fmt::format("tabletmeta_{}_{}", id, hash);
            return db.Get(options, family, key, &data).ok() && output->ParseFromString(data) &&
                   output->tablet_id() == id && output->schema_hash() == hash &&
                   output->tablet_state() == PB_RUNNING && !output->in_restore_mode() &&
                   output->table_id() == cut.table_id() && output->partition_id() == cut.partition_id() &&
                   output->inc_rs_metas_size() == 0;
        };
        TabletMetaPB base;
        TabletMetaPB child;
        std::optional<std::string> prep;
        std::optional<std::string> activation;
        if (!header(decision.base_tablet_id(), cut.base_schema_hash(), &base) ||
            !header(decision.companion_tablet_id(), decision.schema_hash(), &child) ||
            base.tablet_role() != TABLET_ROLE_DATA || child.tablet_role() != TABLET_ROLE_CHANGELOG ||
            !same_id(base.tablet_uid(), cut.base_uid()) ||
            !same_id(child.tablet_uid(), cut.companion_uid()) ||
            base.replica_id() != decision.base_replica_id() ||
            child.replica_id() != decision.companion_replica_id()) {
            return std::nullopt;
        }
        const auto& pair = child.changelog_pair();
        if (!matches(decision, pair) || !suffix_detail::valid_cut(pair, cut) ||
            !load(preparation_slot(base.tablet_id(), base.tablet_uid()), &prep) ||
            !load(activation_key(pair, base.tablet_uid()), &activation) ||
            !project_inspection_preparation(prep, pair, &base) ||
            !project_inspection_owner(activation, pair, &base) ||
            base.changelog_pair().SerializeAsString() != decision.SerializeAsString() ||
            base.changelog_tablet_id() != child.tablet_id() || child.changelog_tablet_id() != 0) {
            return std::nullopt;
        }

        Rows installed;
        if (!supplied) {
            // Private events are installed with the companion header. Never
            // recover missing receipts from stale entries or native compactions.
            for (const auto& row : child.rs_metas()) {
                if (cut.frozen() == cut.committed() || row.end_version() <= cut.frozen() ||
                    row.start_version() > cut.committed()) {
                    continue;
                }
                if (!row.has_start_version() || !row.has_end_version() ||
                    row.start_version() != row.end_version() ||
                    !installed.emplace(row.start_version(), &row).second) {
                    return std::nullopt;
                }
            }
            if (installed.size() != sources.size()) {
                return std::nullopt;
            }
        }
        const auto& events = supplied ? *supplied : installed;
        RecordingPrefix verified;
        verified._decision = decision.SerializeAsString();
        // The complete reader list must be backed by this exact snapshot. An
        // installed singleton can live outside the tablet header until checkpoint.
        std::unordered_set<std::string_view> base_ids;
        std::unordered_set<int64_t> base_seen;
        int64_t captured_end = cut.committed();
        if (base_rows) {
            for (const auto& [first, record] : *base_rows) {
                if (!record || first != record->start_version() ||
                    !base_ids.insert(record->rowset_id_v2()).second) {
                    return std::nullopt;
                }
                const auto& row = *record;
                if (first > cut.committed()) {
                    // The timestamp range is checked separately during routing.
                    // Neither endpoint alone proves this is the captured rowset.
                    captured_end = row.end_version();
                    continue;
                }
                if (row.end_version() > cut.frozen()) {
                    return std::nullopt;
                }
                // The bootstrap has no timestamp and no data. A nonempty
                // interval must always have an explicit historical marker.
                const bool bootstrap = first == 0 && row.end_version() == 1 && row.empty() &&
                                       row.has_num_rows() && row.num_rows() == 0 &&
                                       row.has_num_segments() && row.num_segments() == 0 &&
                                       row.txn_id() == 0 && !row.has_commit_tso() &&
                                       !row.has_changelog_group() && !has_private_evidence(row) &&
                                       !row.has_source_tablet_id() && !row.has_source_rowset_id();
                if (!bootstrap &&
                    !before_recording_period(base, child, row, decision.period_id(), exclusive) &&
                    !StagedWriteSource::matches_frozen_write(base, child, row)) {
                    return std::nullopt;
                }
                if (row.has_staged_changelog()) {
                    std::optional<std::string> conflict;
                    if (!load(visible_slot(row, pair), &conflict) || conflict ||
                        !load(fmt::format("pui_{}_{}_{}", base.tablet_id(), cut.partition_id(),
                                          row.txn_id()), &conflict) || conflict) {
                        return std::nullopt;
                    }
                }
            }
        }
        if (sources.empty() && !base_rows) {
            return verified;
        }
        std::unordered_set<std::string_view> ids;
        std::unordered_set<int64_t> txns;
        int64_t previous = cut.start_tso() - 1;
        int64_t cursor = cut.frozen();
        for (const auto& [version, source] : sources) {
            auto match = events.find(version);
            if (version != ++cursor || !source || match == events.end() || !match->second) {
                return std::nullopt;
            }
            const auto& event = *match->second;
            auto stamp = recording_prefix_tso(base, child, *source, event, decision.period_id(),
                                               version, previous);
            std::optional<std::string> conflict;
            if (!stamp || !ids.insert(source->rowset_id_v2()).second ||
                !ids.insert(event.rowset_id_v2()).second || !txns.insert(source->txn_id()).second ||
                !load(visible_slot(*source, pair), &conflict) || conflict ||
                !load(fmt::format("pui_{}_{}_{}", base.tablet_id(), cut.partition_id(),
                                  source->txn_id()), &conflict) || conflict) {
                return std::nullopt;
            }
            verified._order.emplace(*stamp, version);
            previous = *stamp;
        }
        // Both checkpoints and not-yet-folded manifests can describe the same
        // visible row. They must agree byte for byte. A second owner is a veto.
        auto verify = [&](const TabletMetaPB& h, const Rows& rows) {
            std::unordered_set<int64_t> folded;
            std::unordered_set<int64_t> present;
            auto check = [&](const RowsetMetaPB& row, bool checkpoint) {
                if (!row.has_rowset_state() || row.rowset_state() != VISIBLE ||
                    !row.has_start_version() || !row.has_end_version() ||
                    row.start_version() > row.end_version() || row.is_recycled()) {
                    return false;
                }
                if (base_rows && &h == &base &&
                    (row.end_version() <= cut.frozen() ||
                     (row.start_version() > cut.committed() && row.start_version() <= captured_end))) {
                    if (ids.contains(row.rowset_id_v2()) || txns.contains(row.txn_id())) {
                        return false;
                    }
                    auto expected = base_rows->upper_bound(row.start_version());
                    if (expected == base_rows->begin()) {
                        return false;
                    }
                    const auto& pinned_row = *std::prev(expected)->second;
                    // A lingering singleton cannot replace or contribute to a
                    // compaction whose exact identity the checkpoint confirms.
                    if (!checkpoint && pinned_row.start_version() < pinned_row.end_version() &&
                        folded.contains(pinned_row.start_version()) &&
                        row.start_version() == row.end_version() &&
                        row.end_version() <= pinned_row.end_version() &&
                        !base_ids.contains(row.rowset_id_v2())) {
                        return true;
                    }
                    if (row.SerializeAsString() != pinned_row.SerializeAsString() ||
                        (checkpoint && !folded.insert(row.start_version()).second) ||
                        (!checkpoint && row.start_version() != row.end_version() &&
                         !folded.contains(row.start_version()))) {
                        return false;
                    }
                    base_seen.insert(row.start_version());
                    return true;
                }
                if (base_ids.contains(row.rowset_id_v2())) {
                    return false;
                }
                // With no private versions the companion may compact the empty
                // bootstrap together with native events. No private event may be
                // inferred from that range, even when the range spans the cut.
                if ((&h == &child && cut.committed() == cut.frozen()) ||
                    row.end_version() <= cut.frozen() || row.start_version() > cut.committed()) {
                    return !ids.contains(row.rowset_id_v2()) && !txns.contains(row.txn_id());
                }
                const auto version = row.start_version();
                auto expected = rows.find(version);
                if (version != row.end_version() || expected == rows.end() ||
                    (checkpoint && !folded.insert(version).second) ||
                    row.SerializeAsString() != expected->second->SerializeAsString()) {
                    return false;
                }
                present.insert(version);
                return true;
            };
            for (const auto& row : h.stale_rs_metas()) {
                if (ids.contains(row.rowset_id_v2()) || txns.contains(row.txn_id()) ||
                    base_ids.contains(row.rowset_id_v2())) {
                    return false;
                }
            }
            for (const auto& row : h.rs_metas()) {
                if (!check(row, true)) {
                    return false;
                }
            }
            std::unique_ptr<rocksdb::Iterator> it(db.NewIterator(options, family));
            auto prefix = installed_row_key(h.tablet_uid(), "");
            for (it->Seek(prefix); it->Valid() && it->key().starts_with(prefix); it->Next()) {
                RowsetMetaPB row;
                if (!row.ParseFromString(it->value().ToString()) ||
                    it->key().ToString() != prefix + row.rowset_id_v2() ||
                    !same_id(row.tablet_uid(), h.tablet_uid()) || row.tablet_id() != h.tablet_id() ||
                    row.partition_id() != cut.partition_id()) {
                    return false;
                }
                // An unrelated, non-visible writer is outside this immutable interval.
                if (row.has_rowset_state() && row.rowset_state() == COMMITTED &&
                    !ids.contains(row.rowset_id_v2()) && !txns.contains(row.txn_id()) &&
                    !base_ids.contains(row.rowset_id_v2())) {
                    continue;
                }
                if (!check(row, false)) {
                    return false;
                }
            }
            return it->status().ok() && present.size() == rows.size();
        };
        if ((!sources.empty() && previous != cut.last_event_tso()) || !verify(base, sources) ||
            (base_rows && base_seen.size() != base_rows->size()) || !verify(child, events)) {
            return std::nullopt;
        }
        return verified;
    }

    RecordingPrefix() = default;
    std::string _decision;
    std::map<int64_t, int64_t> _order;
};

} // namespace doris::changelog_pair

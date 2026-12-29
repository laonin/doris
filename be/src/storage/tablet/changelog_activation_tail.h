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

#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "storage/tablet/changelog_suffix.h"
#include "storage/tablet/staged_rowset.h"

namespace doris::changelog_pair {

// A precommitted staged writer has one base key and no event yet. Keep its
// exact disk manifest and a plan allocated once per registration. Holding the
// latter across observations also detects a byte-identical re-registration.
struct PendingStagedSources {
    struct Source {
        std::shared_ptr<const PStagedChangelogWrite> plan;
        std::string manifest;
        bool operator==(const Source&) const = default;
    };
    std::map<int64_t, Source> rows;
};

// COMMITTED groups do not extend the visible interval. They are admissible
// only when both individual keys agree with the exact live transaction snapshot.
// No opaque transaction id, attachment alone, or empty history is sufficient.
class ActivationPending {
public:
    using Groups = std::map<int64_t, PChangelogGroupBinding>;

    bool begin(Groups groups, const ChangelogPairPB& owner, PendingStagedSources staged = {}) {
        const auto& cut = owner.activation();
        if (owner.phase() != ChangelogPairPB::PUBLISHED || !owner.has_activation()) {
            return false;
        }
        for (const auto& [txn, g] : groups) {
            if (txn <= 0 || g.txn_id() != txn || g.version() != 1 || !g.IsInitialized() ||
                !suffix_detail::valid_cut(g.prepared(), cut) || !matches(owner, g.prepared()) ||
                g.table_id() != cut.table_id() || g.partition_id() != cut.partition_id() ||
                !same_id(g.base_uid(), cut.base_uid()) ||
                !same_id(g.companion_uid(), cut.companion_uid()) ||
                g.base_rowset().empty() || g.companion_rowset().empty() ||
                !_ids.insert(g.base_rowset()).second || !_ids.insert(g.companion_rowset()).second) {
                return false;
            }
        }
        if (!staged.rows.empty()) {
            auto prepared = owner;
            prepared.clear_activation();
            prepared.set_phase(ChangelogPairPB::PREPARED);
            if (!suffix_detail::valid_cut(prepared, cut)) {
                return false;
            }
            for (const auto& [txn, source] : staged.rows) {
                RowsetMetaPB row;
                if (txn <= 0 || groups.contains(txn) || !source.plan ||
                    !row.ParseFromString(source.manifest) || !row.IsInitialized() ||
                    !valid_staged(txn, *source.plan, row, owner) ||
                    !_ids.insert(row.rowset_id_v2()).second) {
                    return false;
                }
            }
        }
        _staged = std::move(staged);
        _db = cut.db_id();
        _base_index = cut.base_index_id();
        _child_index = cut.companion_index_id();
        _base_schema = cut.base_schema_hash();
        _groups = std::move(groups);
        return true;
    }

    bool disjoint(const RowsetMetaPB& row) const {
        return !_groups.contains(row.txn_id()) && !_staged.rows.contains(row.txn_id()) &&
               !_ids.contains(row.rowset_id_v2()) &&
               (!row.has_staged_event() ||
                !_ids.contains(row.staged_event().source().rowset_id()));
    }

    // A delayed prepared writer can become visible at the first version after
    // the installed cut. Identify its source against a separate FE observation.
    // This is never a paired row or a receipt. Do not insert it into the visible
    // suffix, consume a pending registration or advance any reader.
    bool matches_first_handoff(const ChangelogPairPB& prepared,
                               const ChangelogPairPB::Activation& cut,
                               const PStagedChangelogWrite& expected, int64_t version,
                               int64_t commit_tso, const RowsetMetaPB& row) const {
        return version > 0 && version - 1 == cut.committed() &&
               matches_delayed_source(prepared, cut, expected, version, commit_tso, row);
    }

private:
    friend class ActivationTail;

    bool matches_delayed_source(const ChangelogPairPB& prepared,
                                const ChangelogPairPB::Activation& cut,
                                const PStagedChangelogWrite& expected, int64_t version,
                                int64_t commit_tso, const RowsetMetaPB& row) const {
        constexpr auto sentinel = std::numeric_limits<int64_t>::max();
        if (!suffix_detail::valid_cut(prepared, cut) || version <= 0 || version == sentinel ||
            version <= cut.committed() || commit_tso < cut.start_tso() ||
            commit_tso == sentinel || (cut.has_last_event_tso() && commit_tso <= cut.last_event_tso()) ||
            !row.IsInitialized() || !row.has_rowset_state() || row.rowset_state() != VISIBLE ||
            !row.has_start_version() || !row.has_end_version() || row.start_version() != version ||
            row.end_version() != version || !row.has_commit_tso() ||
            !row.commit_tso().has_start_tso() || !row.commit_tso().has_end_tso() ||
            row.commit_tso().start_tso() != commit_tso || row.commit_tso().end_tso() != commit_tso ||
            row.txn_id() <= 0 || !disjoint(row)) {
            return false;
        }
        return same_staged_source(row.txn_id(), expected, row, prepared, cut);
    }

public:
    bool add(const RowsetMetaPB& row, bool child) {
        auto s = _staged.rows.find(row.txn_id());
        if (s != _staged.rows.end()) {
            return !child && row.IsInitialized() && row.SerializeAsString() == s->second.manifest &&
                   _staged_seen.insert(row.txn_id()).second;
        }
        auto i = _groups.find(row.txn_id());
        if (i == _groups.end() || !row.IsInitialized() || !row.has_changelog_group() ||
            row.has_source_tablet_id() || row.has_source_rowset_id() ||
            row.db_id() != _db || row.index_id() != (child ? _child_index : _base_index) ||
            !row.has_tablet_schema_hash() || (!child && row.tablet_schema_hash() != _base_schema) ||
            !group_half(i->second, row, child) ||
            row.changelog_group().SerializeAsString() != i->second.SerializeAsString()) {
            return false;
        }
        return (child ? _right : _left).insert(row.txn_id()).second;
    }

    bool confirm(const Groups& current, const PendingStagedSources& staged = {}) const {
        if (_staged_seen.size() != _staged.rows.size() || staged.rows != _staged.rows) {
            return false;
        }
        if (_left.size() != _groups.size() || _right.size() != _groups.size() ||
            current.size() != _groups.size()) {
            return false;
        }
        for (const auto& [txn, g] : _groups) {
            auto i = current.find(txn);
            if (i == current.end() || g.SerializeAsString() != i->second.SerializeAsString()) {
                return false;
            }
        }
        return true;
    }

private:
    static bool valid_staged(int64_t txn, const PStagedChangelogWrite& plan,
                             const RowsetMetaPB& row, const ChangelogPairPB& owner) {
        return row.has_rowset_state() && row.rowset_state() == COMMITTED &&
               !row.has_start_version() && !row.has_end_version() &&
               same_staged_source(txn, plan, row, owner, owner.activation());
    }

    static bool same_staged_source(int64_t txn, const PStagedChangelogWrite& plan,
                                   const RowsetMetaPB& row, const ChangelogPairPB& owner,
                                   const ChangelogPairPB::Activation& cut) {
        return plan.IsInitialized() && plan.write_txn_id() == txn && plan.job_id() == owner.job_id() &&
               plan.target_period_id() == owner.period_id() && plan.has_source_period_id() &&
               plan.source_period_id() == cut.source_period_id() && plan.db_id() == cut.db_id() &&
               plan.table_id() == cut.table_id() && plan.source_index_id() == cut.base_index_id() &&
               plan.companion_index_id() == cut.companion_index_id() && plan.has_schema_version() &&
               plan.mapping().SerializeAsString() == cut.mapping().SerializeAsString() &&
               !row.is_recycled() && !row.has_staged_publish() &&
               !row.has_source_tablet_id() && !row.has_source_rowset_id() &&
               row.has_rowset_id() && !row.rowset_id_v2().empty() && row.txn_id() == txn &&
               row.db_id() == cut.db_id() && row.table_id() == cut.table_id() &&
               row.partition_id() == cut.partition_id() && row.index_id() == cut.base_index_id() &&
               row.tablet_id() == owner.base_tablet_id() && row.has_tablet_uid() &&
               same_id(row.tablet_uid(), cut.base_uid()) && row.has_tablet_schema_hash() &&
               row.tablet_schema_hash() == cut.base_schema_hash() && row.has_load_id() &&
               (!row.has_schema_version() || row.schema_version() == plan.schema_version()) &&
               matches_staged_rowset(plan, row);
    }

    PendingStagedSources _staged;
    std::set<int64_t> _staged_seen;
    int64_t _db = 0;
    int64_t _base_index = 0;
    int64_t _child_index = 0;
    int32_t _base_schema = 0;
    Groups _groups;
    std::set<int64_t> _left;
    std::set<int64_t> _right;
    std::set<std::string> _ids;
};

// Transient view of one observation. Checkpointed rowsets can also have an
// individual key. They count only once, and the two identities must agree.
// Never change the FE cut to the observed high-water mark.
class ActivationTail {
public:
    explicit ActivationTail(int64_t cut) : _cut(cut) {}

    ActivationPending& pending() { return _pending; }

    bool add(const RowsetMetaPB& row, bool child, bool individual) {
        if (individual && row.has_rowset_state() && row.rowset_state() == COMMITTED) {
            return _pending.add(row, child);
        }
        if (!_pending.disjoint(row)) {
            return false;
        }
        if (!row.has_start_version() || !row.has_end_version() || row.start_version() <= _cut ||
            row.start_version() != row.end_version() || !row.has_rowset_state() ||
            row.rowset_state() != VISIBLE || row.rowset_id_v2().empty() ||
            !row.has_changelog_group() || row.is_changelog() != child ||
            has_private_evidence(row) || row.is_recycled()) {
            return false;
        }
        auto& rows = child ? _child : _base;
        auto [i, inserted] = rows.try_emplace(row.start_version(), row);
        if (inserted) {
            return true;
        }
        return individual && same_row(i->second, row);
    }

    // Diagnostic only. The caller supplies the original FE cut, an independently
    // retained writer plan, a verified child prefix, and all other rows from the
    // same stable observation. A gap is never proof of delivery or publication.
    enum class HandoffObservation { REJECTED, MISSING_FIRST_EVENT };

    template <class Lookup>
    HandoffObservation inspect_first_handoff(const ChangelogPairPB& prepared,
                                             const ChangelogPairPB::Activation& cut,
                                             const PStagedChangelogWrite& expected,
                                             int64_t version, int64_t commit_tso, int64_t end,
                                             const RowsetMetaPB& first, const TabletMetaPB& prefix,
                                             Lookup&& lookup) const {
        constexpr auto rejected = HandoffObservation::REJECTED;
        constexpr auto sentinel = std::numeric_limits<int64_t>::max();
        if (_cut != cut.committed() || first.is_changelog() || first.has_changelog_group() ||
            first.has_staged_event() ||
            !_pending.matches_delayed_source(prepared, cut, expected, version, commit_tso, first) ||
            end < version || end == sentinel || _base.size() != _child.size() ||
            static_cast<uint64_t>(end - _cut - 1) != _base.size() ||
            !prefix.has_changelog_pair() || !matches(prepared, prefix.changelog_pair()) ||
            prefix.changelog_pair().phase() != ChangelogPairPB::PREPARED ||
            prefix.changelog_pair().has_activation() ||
            prefix.tablet_id() != prepared.companion_tablet_id() ||
            !same_id(prefix.tablet_uid(), cut.companion_uid())) {
            return rejected;
        }
        // Storage errors are distinct from a confirmed absence.
        std::optional<std::string> value;
        if (!lookup(visible_slot(first, prepared), &value) || value) {
            return rejected;
        }
        std::set<int64_t> txns {first.txn_id()};
        std::set<std::string> ids {first.rowset_id_v2()};
        for (const auto& row : prefix.rs_metas()) {
            if (!row.has_end_version() || row.end_version() > _cut ||
                !ids.insert(row.rowset_id_v2()).second ||
                (row.has_staged_event() &&
                 (!txns.insert(row.txn_id()).second ||
                  !ids.insert(row.staged_event().source().rowset_id()).second))) {
                return rejected;
            }
        }
        auto previous = cut.has_last_event_tso() ? cut.last_event_tso() : cut.start_tso() - 1;
        const auto mapping = cut.mapping().SerializeAsString();
        // Ordinary native groups may have committed between the FE decision and
        // the first delayed source. Require both legs and a durable slot at every
        // such version. Never advance the cut or use a replica watermark instead.
        for (auto v = _cut + 1; v <= end; ++v) {
            if (v == version) {
                if (commit_tso <= previous) {
                    return rejected;
                }
                previous = commit_tso;
                continue;
            }
            auto left = _base.find(v);
            auto it = _child.find(v);
            if (left == _base.end() || it == _child.end()) {
                return rejected;
            }
            const auto& base = left->second;
            if (!visible_detail::valid_rows(base, it->second)) {
                return rejected;
            }
            const auto& child = it->second;
            const auto& group = base.changelog_group();
            const auto tso = base.commit_tso().start_tso();
            if (tso <= previous || tso == sentinel || !matches(prepared, group.prepared()) ||
                !txns.insert(base.txn_id()).second || !ids.insert(base.rowset_id_v2()).second ||
                !ids.insert(child.rowset_id_v2()).second ||
                !suffix_detail::visible_half(base, prepared, cut, group, tso, false) ||
                !suffix_detail::visible_half(child, prepared, cut, group, tso, true)) {
                return rejected;
            }
            value.reset();
            PendingPublishInfoPB proof;
            if (!lookup(visible_detail::key(base), &value) || !value ||
                !visible_detail::decode(base, child, *value, &proof) ||
                proof.changelog_column_mappings().SerializeAsString() != mapping) {
                return rejected;
            }
            previous = tso;
        }
        return HandoffObservation::MISSING_FIRST_EVENT;
    }

    // The private prefix must still satisfy all old checks. In particular
    // a rowset straddling the cut cannot serve as a receipt on either side.
    bool split_child(TabletMetaPB* header) {
        auto* rows = header->mutable_rs_metas();
        for (int n = rows->size(); n > 0; --n) {
            const auto& row = rows->Get(n - 1);
            if (row.end_version() <= _cut) {
                if (row.has_changelog_group() || !_pending.disjoint(row)) {
                    return false;
                }
                continue;
            }
            if (!add(row, true, false)) {
                return false;
            }
            rows->SwapElements(n - 1, rows->size() - 1);
            rows->RemoveLast();
        }
        return true;
    }

    int64_t cut() const { return _cut; }
    int64_t through() const { return _base.empty() ? _cut : _base.rbegin()->first; }
    size_t size() const { return _base.size(); }

    bool live(const RowsetMetaPB& row, bool child) const {
        const auto& rows = child ? _child : _base;
        auto i = rows.find(row.start_version());
        return i != rows.end() && same_row(i->second, row);
    }

    template <class Read>
    bool verify(const ChangelogPairPB& prepared, const ChangelogPairPB::Activation& activation,
                const TabletMetaPB& prefix, Read&& read) const {
        if (_cut != activation.committed() || _base.size() != _child.size()) {
            return false;
        }
        if (_base.empty()) {
            return true;
        }
        std::set<int64_t> prior_txns;
        std::set<std::string> prior_ids;
        for (const auto& row : prefix.rs_metas()) {
            prior_ids.insert(row.rowset_id_v2());
            if (row.has_staged_event()) {
                prior_txns.insert(row.txn_id());
                prior_ids.insert(row.staged_event().source().rowset_id());
            }
        }
        std::vector<const RowsetMetaPB*> left;
        std::vector<const RowsetMetaPB*> right;
        std::vector<PendingPublishInfoPB> records(size());
        std::vector<SuffixPublish> publications;
        for (const auto& [version, a] : _base) {
            auto b = _child.find(version);
            if (b == _child.end() || prior_txns.contains(a.txn_id()) ||
                prior_ids.contains(a.rowset_id_v2()) ||
                prior_ids.contains(b->second.rowset_id_v2())) {
                return false;
            }
            auto& proof = records[left.size()];
            if (!read(a, b->second, &proof)) {
                return false;
            }
            left.push_back(&a);
            right.push_back(&b->second);
            publications.push_back({prepared.base_tablet_id(), version, &proof});
        }
        return verify_visible_suffix(prepared, activation, through(), left, right, publications);
    }

private:
    // Exclude storage-local schema serialization and checkpoint flags. Include
    // every field used to establish a visible pair plus the physical counts.
    static bool same_row(const RowsetMetaPB& ref, const RowsetMetaPB& row) {
        const auto& g = ref.changelog_group();
        return row.IsInitialized() && row.has_changelog_group() &&
               g.SerializeAsString() == row.changelog_group().SerializeAsString() &&
               row.has_rowset_state() && row.rowset_state() == VISIBLE && !row.is_recycled() &&
               !has_private_evidence(row) && !row.has_source_tablet_id() &&
               !row.has_source_rowset_id() && row.has_start_version() &&
               row.start_version() == ref.start_version() && row.has_end_version() &&
               row.end_version() == ref.end_version() && row.is_changelog() == ref.is_changelog() &&
               row.db_id() == ref.db_id() && row.table_id() == ref.table_id() &&
               row.index_id() == ref.index_id() && row.tablet_id() == ref.tablet_id() &&
               row.partition_id() == ref.partition_id() && row.has_tablet_schema_hash() &&
               row.tablet_schema_hash() == ref.tablet_schema_hash() &&
               same_id(row.tablet_uid(), ref.tablet_uid()) &&
               same_id(row.load_id(), ref.load_id()) && row.txn_id() == ref.txn_id() &&
               row.rowset_id_v2() == ref.rowset_id_v2() &&
               row.commit_tso().SerializeAsString() == ref.commit_tso().SerializeAsString() &&
               row.empty() == ref.empty() && row.num_rows() == ref.num_rows() &&
               row.num_segments() == ref.num_segments() &&
               row.has_delete_predicate() == ref.has_delete_predicate();
    }

    ActivationPending _pending;
    int64_t _cut;
    std::map<int64_t, RowsetMetaPB> _base;
    std::map<int64_t, RowsetMetaPB> _child;
};

} // namespace doris::changelog_pair

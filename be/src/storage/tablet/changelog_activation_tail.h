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
#include <set>
#include <string>
#include <vector>

#include "storage/tablet/changelog_suffix.h"

namespace doris::changelog_pair {

// COMMITTED groups do not extend the visible interval. They are admissible
// only when both individual keys agree with the exact live transaction snapshot.
// No opaque transaction id, attachment alone, or empty history is sufficient.
class ActivationPending {
public:
    using Groups = std::map<int64_t, PChangelogGroupBinding>;

    bool begin(Groups groups, const ChangelogPairPB& owner) {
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
        _db = cut.db_id();
        _base_index = cut.base_index_id();
        _child_index = cut.companion_index_id();
        _base_schema = cut.base_schema_hash();
        _groups = std::move(groups);
        return true;
    }

    bool disjoint(const RowsetMetaPB& row) const {
        return !_groups.contains(row.txn_id()) && !_ids.contains(row.rowset_id_v2()) &&
               (!row.has_staged_event() ||
                !_ids.contains(row.staged_event().source().rowset_id()));
    }

    bool add(const RowsetMetaPB& row, bool child) {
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

    bool confirm(const Groups& current) const {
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
        if (!row.has_start_version() || !row.has_end_version() ||
            row.start_version() <= _cut || row.start_version() != row.end_version() ||
            !row.has_rowset_state() || row.rowset_state() != VISIBLE ||
            row.rowset_id_v2().empty() || !row.has_changelog_group() ||
            row.is_changelog() != child || row.has_staged_changelog() ||
            row.has_staged_event() || row.is_recycled()) {
            return false;
        }
        auto& rows = child ? _child : _base;
        auto [i, inserted] = rows.try_emplace(row.start_version(), row);
        if (inserted) {
            return true;
        }
        return individual && same_row(i->second, row);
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
               row.has_rowset_state() && row.rowset_state() == VISIBLE &&
               !row.is_recycled() && !row.has_staged_changelog() && !row.has_staged_event() &&
               !row.has_source_tablet_id() && !row.has_source_rowset_id() &&
               row.has_start_version() && row.start_version() == ref.start_version() &&
               row.has_end_version() && row.end_version() == ref.end_version() &&
               row.is_changelog() == ref.is_changelog() && row.db_id() == ref.db_id() &&
               row.table_id() == ref.table_id() && row.index_id() == ref.index_id() &&
               row.tablet_id() == ref.tablet_id() && row.partition_id() == ref.partition_id() &&
               row.has_tablet_schema_hash() && row.tablet_schema_hash() == ref.tablet_schema_hash() &&
               same_id(row.tablet_uid(), ref.tablet_uid()) && same_id(row.load_id(), ref.load_id()) &&
               row.txn_id() == ref.txn_id() && row.rowset_id_v2() == ref.rowset_id_v2() &&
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

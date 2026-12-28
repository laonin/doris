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

#include <cstdint>
#include <limits>
#include <span>
#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>

#include "storage/tablet/changelog_group.h"

namespace doris::changelog_pair {

// Borrowed publication snapshot keyed as in DataDir's pending publish traversal.
// Neither RowsetMetaPB nor PChangelogGroupBinding records the column mapping.
// Supply independent publication evidence, never a copy inferred from the cut.
struct SuffixPublish {
    int64_t base_tablet_id;
    int64_t version;
    const PendingPublishInfoPB* info;
};

namespace suffix_detail {

// Same UID constraints as changelog::validate_mapping, without linking the storage engine.
inline bool valid_mapping(const PChangelogWriteColumnMappings& mapping) {
    if (!mapping.has_need_historical_value() || mapping.entries_size() == 0) {
        return false;
    }
    std::unordered_set<int32_t> sources;
    std::unordered_set<int32_t> targets;
    for (const auto& entry : mapping.entries()) {
        if (!entry.has_source_column_unique_id() || !entry.has_current_column_unique_id() ||
            !sources.insert(entry.source_column_unique_id()).second ||
            !targets.insert(entry.current_column_unique_id()).second ||
            (entry.has_before_column_unique_id() &&
             (!mapping.need_historical_value() ||
              !targets.insert(entry.before_column_unique_id()).second))) {
            return false;
        }
    }
    return true;
}

inline bool valid_cut(const ChangelogPairPB& pair, const ChangelogPairPB::Activation& cut) {
    constexpr auto sentinel = std::numeric_limits<int64_t>::max();
    return valid(pair) && pair.phase() == ChangelogPairPB::PREPARED && !pair.has_activation() &&
           pair.job_id() == pair.period_id() && cut.version() == 2 && cut.db_id() > 0 &&
           cut.table_id() > 0 && cut.partition_id() > 0 && cut.backend_id() > 0 &&
           cut.has_source_period_id() && cut.source_period_id() == 0 &&
           cut.has_base_schema_hash() &&
           cut.base_index_id() > 0 && cut.companion_index_id() > 0 &&
           cut.base_index_id() != cut.companion_index_id() && cut.start_tso() > 0 &&
           cut.start_tso() < sentinel && cut.frozen() >= pair.start_version() &&
           cut.committed() >= cut.frozen() &&
           cut.has_last_event_tso() == (cut.committed() > cut.frozen()) &&
           (!cut.has_last_event_tso() ||
            (cut.last_event_tso() >= cut.start_tso() && cut.last_event_tso() < sentinel)) &&
           cut.base_uid().IsInitialized() && cut.companion_uid().IsInitialized() &&
           (cut.base_uid().hi() || cut.base_uid().lo()) &&
           (cut.companion_uid().hi() || cut.companion_uid().lo()) &&
           !same_id(cut.base_uid(), cut.companion_uid()) && valid_mapping(cut.mapping());
}

// group_half is deliberately COMMITTED-only. Check the VISIBLE projection in place,
// including both explicit TSO bounds written by Rowset::make_visible.
inline bool visible_half(const RowsetMetaPB& row, const ChangelogPairPB& pair,
                         const ChangelogPairPB::Activation& cut, const PChangelogGroupBinding& g,
                         int64_t tso, bool child) {
    return row.IsInitialized() && row.has_rowset_state() && row.rowset_state() == VISIBLE &&
           !row.is_recycled() && !has_private_evidence(row) && !row.has_source_tablet_id() &&
           !row.has_source_rowset_id() && row.is_changelog() == child &&
           row.db_id() == cut.db_id() && row.table_id() == cut.table_id() &&
           row.partition_id() == cut.partition_id() &&
           row.index_id() == (child ? cut.companion_index_id() : cut.base_index_id()) &&
           row.tablet_id() == (child ? pair.companion_tablet_id() : pair.base_tablet_id()) &&
           same_id(row.tablet_uid(), child ? cut.companion_uid() : cut.base_uid()) &&
           row.has_tablet_schema_hash() &&
           row.tablet_schema_hash() == (child ? pair.schema_hash() : cut.base_schema_hash()) &&
           row.txn_id() == g.txn_id() && same_id(row.load_id(), g.load_id()) &&
           row.rowset_id_v2() == (child ? g.companion_rowset() : g.base_rowset()) &&
           row.commit_tso().has_start_tso() && row.commit_tso().has_end_tso() &&
           row.commit_tso().start_tso() == tso && row.commit_tso().end_tso() == tso;
}

struct Slot {
    const RowsetMetaPB* base = nullptr;
    const RowsetMetaPB* child = nullptr;
    const PendingPublishInfoPB* publish = nullptr;
};

} // namespace suffix_detail

// Check only (cut.committed(), through]. The caller must verify the original prefix,
// obtain the exact prepared placement and activation projection independently, and
// provide both complete suffixes from a stable snapshot. No empty or compacted proof.
inline bool verify_visible_suffix(const ChangelogPairPB& pair,
                                  const ChangelogPairPB::Activation& cut, int64_t through,
                                  std::span<const RowsetMetaPB* const> base,
                                  std::span<const RowsetMetaPB* const> child,
                                  std::span<const SuffixPublish> publications) {
    constexpr auto sentinel = std::numeric_limits<int64_t>::max();
    if (!suffix_detail::valid_cut(pair, cut) || through <= cut.committed() || through == sentinel ||
        static_cast<uint64_t>(through - cut.committed()) != base.size() ||
        child.size() != base.size() || publications.size() != base.size()) {
        return false;
    }
    // Bound allocations by actual input size, never by an untrusted version alone.
    std::vector<suffix_detail::Slot> slots(base.size());
    auto index = [&](auto rows, auto member) {
        for (const auto* row : rows) {
            if (!row || !row->has_start_version() || !row->has_end_version() ||
                row->start_version() != row->end_version() ||
                row->start_version() <= cut.committed() || row->start_version() > through) {
                return false;
            }
            auto& dest = slots[row->start_version() - cut.committed() - 1].*member;
            if (dest) {
                return false;
            }
            dest = row;
        }
        return true;
    };
    if (!index(base, &suffix_detail::Slot::base) || !index(child, &suffix_detail::Slot::child)) {
        return false;
    }
    for (const auto& pub : publications) {
        if (!pub.info || pub.base_tablet_id != pair.base_tablet_id() ||
            pub.version <= cut.committed() || pub.version > through) {
            return false;
        }
        auto& dest = slots[pub.version - cut.committed() - 1].publish;
        if (dest) {
            return false;
        }
        dest = pub.info;
    }

    const auto mapping = cut.mapping().SerializeAsString();
    std::unordered_set<int64_t> transactions;
    std::unordered_set<std::string_view> rowsets;
    // The lower bound is inclusive. A recorded last event is already consumed.
    // Without parent-transaction evidence we cannot certify a tie between versions.
    int64_t previous = cut.has_last_event_tso() ? cut.last_event_tso() : cut.start_tso() - 1;
    for (const auto& slot : slots) {
        // Each input is a bijection onto the same dense version interval.
        const auto& a = *slot.base;
        const auto& b = *slot.child;
        const auto& pub = *slot.publish;
        const auto& g = a.changelog_group();
        const auto tso = pub.commit_tso();
        if (!a.has_changelog_group() || !b.has_changelog_group() || !g.IsInitialized() ||
            !b.changelog_group().IsInitialized() || g.version() != 1 ||
            g.prepared().phase() != ChangelogPairPB::PREPARED || g.prepared().has_activation() ||
            !matches(pair, g.prepared()) || g.table_id() != cut.table_id() ||
            g.partition_id() != cut.partition_id() || !same_id(g.base_uid(), cut.base_uid()) ||
            !same_id(g.companion_uid(), cut.companion_uid()) || g.txn_id() <= 0 ||
            !transactions.insert(g.txn_id()).second || g.base_rowset().empty() ||
            g.companion_rowset().empty() || !rowsets.insert(g.base_rowset()).second ||
            !rowsets.insert(g.companion_rowset()).second ||
            g.SerializeAsString() != b.changelog_group().SerializeAsString() ||
            pub.partition_id() != cut.partition_id() || pub.transaction_id() != g.txn_id() ||
            !pub.has_commit_tso() || tso <= previous || tso == sentinel ||
            pub.has_staged_publish() || !pub.has_changelog_column_mappings() ||
            pub.changelog_column_mappings().SerializeAsString() != mapping ||
            !suffix_detail::visible_half(a, pair, cut, g, tso, false) ||
            !suffix_detail::visible_half(b, pair, cut, g, tso, true)) {
            return false;
        }
        previous = tso;
    }
    return true;
}

// Decode independent native publications identically during normal reads
// and late event recovery. Do not translate a staged receipt into a group.
namespace visible_detail {

inline bool valid_version(const ChangelogPairPB& p, int64_t version, int64_t tso) {
    constexpr auto sentinel = std::numeric_limits<int64_t>::max();
    return valid(p) && p.phase() == ChangelogPairPB::PREPARED && !p.has_activation() &&
           p.job_id() == p.period_id() && version > p.start_version() && version < sentinel &&
           tso > 0 && tso < sentinel;
}

// Validate the exact published projection before looking up a key. The caller still
// checks placement, ownership and the whole suffix against the independent FE cut.
inline bool valid_rows(const RowsetMetaPB& a, const RowsetMetaPB& b) {
    const auto& g = a.changelog_group();
    const auto& p = g.prepared();
    const auto v = a.start_version();
    const auto tso = a.commit_tso().start_tso();
    auto half = [&](const RowsetMetaPB& row, bool child) {
        return row.IsInitialized() && row.has_rowset_state() && row.rowset_state() == VISIBLE &&
               !row.is_recycled() && !has_private_evidence(row) && !row.has_source_tablet_id() &&
               !row.has_source_rowset_id() && row.is_changelog() == child &&
               row.table_id() == g.table_id() && row.partition_id() == g.partition_id() &&
               row.txn_id() == g.txn_id() && same_id(row.load_id(), g.load_id()) &&
               row.has_tablet_schema_hash() &&
               row.tablet_id() == (child ? p.companion_tablet_id() : p.base_tablet_id()) &&
               same_id(row.tablet_uid(), child ? g.companion_uid() : g.base_uid()) &&
               row.rowset_id_v2() == (child ? g.companion_rowset() : g.base_rowset()) &&
               row.has_start_version() && row.has_end_version() && row.start_version() == v &&
               row.end_version() == v && row.commit_tso().has_start_tso() &&
               row.commit_tso().has_end_tso() && row.commit_tso().start_tso() == tso &&
               row.commit_tso().end_tso() == tso;
    };
    return a.has_changelog_group() && b.has_changelog_group() && g.version() == 1 &&
           valid_version(p, v, tso) && g.table_id() > 0 && g.partition_id() > 0 && g.txn_id() > 0 &&
           g.has_load_id() && (g.base_uid().hi() || g.base_uid().lo()) &&
           (g.companion_uid().hi() || g.companion_uid().lo()) &&
           !same_id(g.base_uid(), g.companion_uid()) && !g.base_rowset().empty() &&
           !g.companion_rowset().empty() && g.base_rowset() != g.companion_rowset() &&
           a.db_id() > 0 && a.db_id() == b.db_id() && a.index_id() > 0 && b.index_id() > 0 &&
           a.index_id() != b.index_id() && b.tablet_schema_hash() == p.schema_hash() &&
           half(a, false) && half(b, true) &&
           g.SerializeAsString() == b.changelog_group().SerializeAsString();
}

// Keep one slot per physical owner, activation and version. Never use ppi_.
inline std::string key(const RowsetMetaPB& a) {
    const auto& p = a.changelog_group().prepared();
    return visible_slot(a, p);
}

// PendingPublishInfoPB lacks version, rowset identities and index provenance.
// Bind them in the value as well so even a relocated value cannot prove this slot.
inline std::string binding(const RowsetMetaPB& a, const RowsetMetaPB& b) {
    auto group = a.changelog_group().SerializeAsString();
    return fmt::format("{}:{}:{}:{}:{}:{}:", a.start_version(), a.db_id(), a.index_id(),
                       b.index_id(), a.tablet_schema_hash(), group.size()) +
           group;
}

inline bool matches_publish(const RowsetMetaPB& a, const PendingPublishInfoPB& info) {
    return info.partition_id() == a.partition_id() && info.transaction_id() == a.txn_id() &&
           info.has_commit_tso() && info.commit_tso() == a.commit_tso().start_tso() &&
           !info.has_staged_publish() && info.has_changelog_column_mappings() &&
           suffix_detail::valid_mapping(info.changelog_column_mappings());
}

inline bool decode(const RowsetMetaPB& base, const RowsetMetaPB& companion,
                   const std::string& value, PendingPublishInfoPB* out) {
    const auto prefix = visible_detail::binding(base, companion);
    PendingPublishInfoPB info;
    if (!value.starts_with(prefix) || !info.ParseFromString(value.substr(prefix.size())) ||
        !visible_detail::matches_publish(base, info) ||
        info.SerializeAsString() != std::string_view(value).substr(prefix.size())) {
        return false;
    }
    out->Swap(&info);
    return true;
}

} // namespace visible_detail

} // namespace doris::changelog_pair

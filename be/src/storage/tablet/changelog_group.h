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

#include <map>
#include <string>
#include <utility>

#include "storage/tablet/changelog_pair.h"

namespace doris::changelog_pair {

// Both native and late staged writers contend for the same physical version.
// A distinct key per writer would allow conflicting histories after a retry.
inline std::string visible_slot(const PUniqueId& uid, const ChangelogPairPB& p, int64_t version) {
    return fmt::format("clv1_{}_{}_{}_{}_{}_{}", uid.hi(), uid.lo(), p.base_tablet_id(), p.job_id(),
                       p.period_id(), version);
}

inline std::string visible_slot(const RowsetMetaPB& a, const ChangelogPairPB& p) {
    return visible_slot(a.tablet_uid(), p, a.start_version());
}

inline bool same_id(const PUniqueId& a, const PUniqueId& b) {
    return a.IsInitialized() && b.IsInitialized() && a.hi() == b.hi() && a.lo() == b.lo();
}

// Private source order must never double as proof of a grouped writer,
// even if the private plan was lost and only its publish stamp survived.
inline bool has_private_evidence(const RowsetMetaPB& row) {
    return row.has_staged_event() || row.has_staged_changelog() || row.has_staged_publish();
}

// Neither a transaction number nor the existence of a companion proves that a
// COMMITTED rowset was sent by a grouped writer. Validate both persisted halves.
inline bool group_half(const PChangelogGroupBinding& g, const RowsetMetaPB& row, bool child) {
    const auto& p = g.prepared();
    return g.version() == 1 && valid(p) && p.phase() == ChangelogPairPB::PREPARED &&
           !p.has_activation() && g.table_id() > 0 && g.partition_id() > 0 && g.txn_id() > 0 &&
           !g.base_rowset().empty() && !g.companion_rowset().empty() &&
           g.base_rowset() != g.companion_rowset() && (g.base_uid().hi() || g.base_uid().lo()) &&
           (g.companion_uid().hi() || g.companion_uid().lo()) &&
           !same_id(g.base_uid(), g.companion_uid()) && row.has_rowset_state() &&
           row.rowset_state() == COMMITTED && !row.is_recycled() && !has_private_evidence(row) &&
           row.is_changelog() == child && row.table_id() == g.table_id() &&
           row.partition_id() == g.partition_id() && row.txn_id() == g.txn_id() &&
           same_id(row.load_id(), g.load_id()) &&
           row.tablet_id() == (child ? p.companion_tablet_id() : p.base_tablet_id()) &&
           same_id(row.tablet_uid(), child ? g.companion_uid() : g.base_uid()) &&
           row.rowset_id_v2() == (child ? g.companion_rowset() : g.base_rowset()) &&
           (!child ||
            (row.has_tablet_schema_hash() && row.tablet_schema_hash() == p.schema_hash()));
}

inline bool bind_group(const ChangelogPairPB& prepared, const RowsetMetaPB& base,
                       const RowsetMetaPB& companion, PChangelogGroupBinding* g) {
    g->Clear();
    g->set_version(1);
    *g->mutable_prepared() = prepared;
    g->set_table_id(base.table_id());
    g->set_partition_id(base.partition_id());
    g->set_txn_id(base.txn_id());
    *g->mutable_load_id() = base.load_id();
    *g->mutable_base_uid() = base.tablet_uid();
    *g->mutable_companion_uid() = companion.tablet_uid();
    g->set_base_rowset(base.rowset_id_v2());
    g->set_companion_rowset(companion.rowset_id_v2());
    return group_half(*g, base, false) && group_half(*g, companion, true);
}

inline bool committed_group(const RowsetMetaPB& base, const RowsetMetaPB& child) {
    const auto& g = base.changelog_group();
    return base.has_changelog_group() && child.has_changelog_group() &&
           group_half(g, base, false) && group_half(g, child, true) &&
           g.SerializeAsString() == child.changelog_group().SerializeAsString();
}

inline bool recovery_owner(const ChangelogPairPB& owner, const ChangelogPairPB& child,
                           const PChangelogGroupBinding& g, int64_t link) {
    if (!matches(owner, g.prepared()) || !matches(child, g.prepared()) ||
        child.phase() != ChangelogPairPB::PREPARED || child.has_activation()) {
        return false;
    }
    if (owner.phase() == ChangelogPairPB::PREPARED) {
        return link == 0 && !owner.has_activation();
    }
    const auto& receipt = owner.activation();
    return owner.phase() == ChangelogPairPB::PUBLISHED && link == child.companion_tablet_id() &&
           owner.has_activation() && receipt.version() == 2 &&
           receipt.table_id() == g.table_id() && receipt.partition_id() == g.partition_id() &&
           same_id(receipt.base_uid(), g.base_uid()) &&
           same_id(receipt.companion_uid(), g.companion_uid());
}

// Built before restoring any transaction. Index all candidates, including
// duplicates without proofs, so traversal order cannot decide ownership.
template <typename Ptr>
class GroupRecovery {
public:
    using Key = std::pair<int64_t, int64_t>;

    void add(const Ptr& row) {
        if (row->rowset_state() != COMMITTED) {
            return;
        }
        auto [it, inserted] = _pending.emplace(Key {row->txn_id(), row->tablet_id()}, row);
        if (!inserted) {
            it->second = nullptr;
        }
    }

    template <typename OwnerCheck>
    bool check(const Ptr& row, OwnerCheck&& owner_check) const {
        if (row->rowset_state() != COMMITTED || !row->changelog_group()) {
            return true;
        }
        const auto& g = *row->changelog_group();
        auto a = _pending.find({g.txn_id(), g.prepared().base_tablet_id()});
        auto b = _pending.find({g.txn_id(), g.prepared().companion_tablet_id()});
        if (a == _pending.end() || b == _pending.end() || !a->second || !b->second ||
            (row != a->second && row != b->second)) {
            return false;
        }
        return committed_group(a->second->get_rowset_pb(true), b->second->get_rowset_pb(true)) &&
               owner_check(g);
    }

    Ptr companion(const Ptr& base) const {
        const auto& g = *base->changelog_group();
        auto it = _pending.find({g.txn_id(), g.prepared().companion_tablet_id()});
        return it == _pending.end() ? nullptr : it->second;
    }

private:
    std::map<Key, Ptr> _pending;
};

} // namespace doris::changelog_pair

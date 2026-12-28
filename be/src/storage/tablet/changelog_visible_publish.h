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
#include <rocksdb/write_batch.h>

#include <limits>
#include <string>
#include <string_view>

#include "storage/olap_define.h"
#include "storage/olap_meta.h"
#include "storage/rowset/rowset_meta_manager.h"
#include "storage/tablet/changelog_suffix.h"

namespace doris::changelog_pair {
namespace visible_detail {

inline constexpr auto META = ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX;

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
           valid_version(p, v, tso) && g.table_id() > 0 && g.partition_id() > 0 &&
           g.txn_id() > 0 && g.has_load_id() && (g.base_uid().hi() || g.base_uid().lo()) &&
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
    return fmt::format("clv1_{}_{}_{}_{}_{}_{}", a.tablet_uid().hi(), a.tablet_uid().lo(),
                       a.tablet_id(), p.job_id(), p.period_id(), a.start_version());
}

// PendingPublishInfoPB lacks version, rowset identities and index provenance.
// Bind them in the value as well so even a relocated value cannot prove this slot.
inline std::string binding(const RowsetMetaPB& a, const RowsetMetaPB& b) {
    auto group = a.changelog_group().SerializeAsString();
    return fmt::format("{}:{}:{}:{}:{}:{}:", a.start_version(), a.db_id(), a.index_id(),
                       b.index_id(), a.tablet_schema_hash(), group.size()) + group;
}

inline bool matches_publish(const RowsetMetaPB& a, const PendingPublishInfoPB& info) {
    return info.partition_id() == a.partition_id() && info.transaction_id() == a.txn_id() &&
           info.has_commit_tso() && info.commit_tso() == a.commit_tso().start_tso() &&
           !info.has_staged_publish() && info.has_changelog_column_mappings() &&
           suffix_detail::valid_mapping(info.changelog_column_mappings());
}

} // namespace visible_detail

inline Status read_visible_publish(OlapMeta* meta, const RowsetMetaPB& base,
                                   const RowsetMetaPB& companion, PendingPublishInfoPB* out) {
    if (!out) {
        return Status::InvalidArgument("Missing visible publication output");
    }
    out->Clear();
    if (!meta || !visible_detail::valid_rows(base, companion)) {
        return Status::Aborted("Invalid visible changelog pair");
    }
    std::string value;
    RETURN_IF_ERROR(meta->get(visible_detail::META, visible_detail::key(base), &value));
    const auto prefix = visible_detail::binding(base, companion);
    PendingPublishInfoPB info;
    if (!value.starts_with(prefix) || !info.ParseFromString(value.substr(prefix.size())) ||
        !visible_detail::matches_publish(base, info) ||
        info.SerializeAsString() != std::string_view(value).substr(prefix.size())) {
        return Status::Aborted("Unbound or malformed visible changelog publication");
    }
    out->Swap(&info);
    return Status::OK();
}

// Both sync and async publish tasks already hold the companion rowset update lock.
// Keep the conflict read and the single META batch inside that critical section.
inline Status save_visible_publish(OlapMeta* meta, const RowsetMetaPB& base,
                                   const RowsetMetaPB& companion, const PendingPublishInfoPB& info) {
    if (!meta || !visible_detail::valid_rows(base, companion) ||
        !visible_detail::matches_publish(base, info)) {
        return Status::Aborted("Invalid visible changelog publication");
    }
    const auto key = visible_detail::key(base);
    const auto value = visible_detail::binding(base, companion) + info.SerializeAsString();
    std::string old;
    auto status = meta->get(visible_detail::META, key, &old);
    if (status.ok()) {
        if (old != value) {
            return Status::Aborted("Conflicting visible changelog publication");
        }
    } else if (!status.is<ErrorCode::META_KEY_NOT_FOUND>()) {
        return status;
    }

    // Same rst_ keys as RowsetMetaManager::_save_with_changelog. The caller
    // has already checked both rowset_id_v2 strings against the live RowsetIds.
    auto* cf = meta->get_handle(visible_detail::META);
    rocksdb::WriteBatch batch;
    auto add = [&](const RowsetMetaPB& row) {
        const auto k = ROWSET_PREFIX + TabletUid(row.tablet_uid()).to_string() + "_" +
                       row.rowset_id_v2();
        std::string bytes;
        return row.SerializeToString(&bytes) && batch.Put(cf, k, bytes).ok();
    };
    if (!add(base) || !add(companion) || !batch.Put(cf, key, value).ok()) {
        return Status::Aborted("Failed to stage visible changelog batch");
    }
    return meta->put(&batch);
}

} // namespace doris::changelog_pair

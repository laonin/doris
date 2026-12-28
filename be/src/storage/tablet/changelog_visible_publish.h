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
    if (!visible_detail::decode(base, companion, value, out)) {
        return Status::Aborted("Unbound or malformed visible changelog publication");
    }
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

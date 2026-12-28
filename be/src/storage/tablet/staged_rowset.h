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

#include <gen_cpp/olap_file.pb.h>

#include <cstdint>
#include <limits>

namespace doris::changelog_pair {

// Attach only while building a full, local base rowset. The ordinary rowset save
// carries this evidence, without another write or an acknowledgement on the load path.
inline bool bind_staged_rowset(const PStagedChangelogWrite& plan, int32_t schema_version,
                               RowsetMetaPB* rows) {
    if (rows->has_staged_changelog() || rows->has_staged_publish() || rows->has_staged_event() ||
        rows->has_changelog_group() || rows->is_changelog() || rows->rowset_state() != COMMITTED ||
        !rows->has_rowset_id() || rows->rowset_id_v2().empty() || rows->partition_id() <= 0 ||
        rows->tablet_id() <= 0 || !rows->has_tablet_schema_hash() || !rows->has_tablet_uid() ||
        !rows->tablet_uid().IsInitialized() || !rows->has_load_id() ||
        !rows->load_id().IsInitialized() || rows->is_recycled() || rows->has_delete_predicate() ||
        rows->txn_id() != plan.write_txn_id() || rows->db_id() != plan.db_id() ||
        rows->table_id() != plan.table_id() || rows->index_id() != plan.source_index_id() ||
        !plan.has_schema_version() || plan.schema_version() != schema_version ||
        plan.mapping().entries_size() == 0) {
        return false;
    }
    auto* tag = rows->mutable_staged_changelog();
    *tag->mutable_plan() = plan;
    tag->set_partition_id(rows->partition_id());
    tag->set_tablet_id(rows->tablet_id());
    tag->set_schema_hash(rows->tablet_schema_hash());
    *tag->mutable_tablet_uid() = rows->tablet_uid();
    *tag->mutable_load_id() = rows->load_id();
    tag->set_rowset_id(rows->rowset_id_v2());
    return true;
}

inline bool matches_staged_rowset(const PStagedChangelogWrite& plan, const RowsetMetaPB& rows) {
    const auto& tag = rows.staged_changelog();
    return !rows.is_changelog() && !rows.has_changelog_group() && !rows.has_staged_event() &&
           tag.has_plan() && tag.has_schema_hash() && !rows.has_delete_predicate() &&
           tag.schema_hash() == rows.tablet_schema_hash() && tag.tablet_id() == rows.tablet_id() &&
           tag.partition_id() == rows.partition_id() && tag.rowset_id() == rows.rowset_id_v2() &&
           tag.has_tablet_uid() && tag.tablet_uid().IsInitialized() &&
           tag.tablet_uid().hi() == rows.tablet_uid().hi() &&
           tag.tablet_uid().lo() == rows.tablet_uid().lo() && tag.has_load_id() &&
           tag.load_id().IsInitialized() && tag.load_id().hi() == rows.load_id().hi() &&
           tag.load_id().lo() == rows.load_id().lo() &&
           tag.plan().SerializeAsString() == plan.SerializeAsString();
}

// A version gap may be replayed after the load has gone away. Require the
// original sink identity as well as the exact published version. For example,
// a retry of v11 cannot lend its timestamp to v12 even on the same tablet.
inline bool stamp_staged_publish(const PStagedPendingPublish& pending, int32_t schema_version,
                                 RowsetMetaPB* rows) {
    const auto& plan = pending.plan();
    const auto& stamp = pending.stamp();
    if (!pending.has_plan() || !pending.has_stamp() || pending.partition_id() <= 0 ||
        pending.partition_id() != rows->partition_id() || stamp.version() <= 0 ||
        stamp.version() != rows->start_version() || stamp.version() != rows->end_version() ||
        stamp.event_tso() <= 0 || stamp.event_tso() == std::numeric_limits<int64_t>::max() ||
        !rows->has_rowset_state() || rows->rowset_state() != VISIBLE || rows->is_recycled() ||
        !rows->commit_tso().has_start_tso() || !rows->commit_tso().has_end_tso() ||
        rows->commit_tso().start_tso() != -1 || rows->commit_tso().end_tso() != -1 ||
        !rows->has_rowset_id() || rows->rowset_id_v2().empty() || rows->tablet_id() <= 0 ||
        !rows->has_tablet_schema_hash() || !rows->has_tablet_uid() || !rows->has_load_id() ||
        !rows->tablet_uid().IsInitialized() || !rows->load_id().IsInitialized() ||
        plan.db_id() <= 0 || plan.db_id() != rows->db_id() || plan.table_id() <= 0 ||
        plan.table_id() != rows->table_id() || plan.write_txn_id() <= 0 ||
        plan.write_txn_id() != rows->txn_id() || plan.source_index_id() <= 0 ||
        plan.source_index_id() != rows->index_id() || plan.companion_index_id() <= 0 ||
        plan.companion_index_id() == plan.source_index_id() || !plan.has_schema_version() ||
        schema_version < 0 || plan.schema_version() != schema_version ||
        (rows->has_schema_version() && rows->schema_version() != schema_version) ||
        plan.job_id() <= 0 || plan.job_id() != plan.target_period_id() ||
        !plan.has_source_period_id() || plan.source_period_id() < 0 ||
        plan.source_period_id() == plan.target_period_id() || plan.mapping().entries_size() == 0 ||
        !matches_staged_rowset(plan, *rows)) {
        return false;
    }
    // A failed metadata save may leave a stamped rowset in memory. Do not
    // replace the first timestamp when retrying the ordinary base publish.
    if (rows->has_staged_publish()) {
        const auto& prior = rows->staged_publish();
        return prior.version() == stamp.version() && prior.event_tso() == stamp.event_tso();
    }
    rows->mutable_staged_publish()->CopyFrom(stamp);
    return true;
}

} // namespace doris::changelog_pair

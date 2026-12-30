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

#include "storage/txn/txn_manager.h"

#include <bvar/bvar.h>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <google/protobuf/arena.h>
#include <thrift/protocol/TDebugProtocol.h>
#include <time.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <filesystem>
#include <iterator>
#include <limits>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <ostream>
#include <queue>
#include <set>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/logging.h"
#include "common/status.h"
#include "core/block/block.h"
#include "cpp/sync_point.h"
#include "load/delta_writer/delta_writer.h"
#include "service/backend_options.h"
#include "storage/changelog.h"
#include "storage/data_dir.h"
#include "storage/iterators.h"
#include "storage/meta_snapshot.h"
#include "storage/olap_common.h"
#include "storage/olap_define.h"
#include "storage/olap_meta.h"
#include "storage/partial_update_info.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/pending_rowset_helper.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/rowset/rowset_meta_manager.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/schema.h"
#include "storage/schema_change/schema_change.h"
#include "storage/segment/segment.h"
#include "storage/segment/segment_loader.h"
#include "storage/segment/staged_segment_lsns.h"
#include "storage/storage_engine.h"
#include "storage/tablet/changelog_group.h"
#include "storage/tablet/changelog_activation_tail.h"
#include "storage/tablet/changelog_suffix.h"
#include "storage/tablet/changelog_visible_publish.h"
#include "storage/tablet/staged_changelog_write.h"
#include "storage/tablet/tablet_manager.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_meta_manager.h"
#include "storage/task/engine_publish_version_task.h"
#include "storage/transform/changelog_derive.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/time.h"

namespace doris {
class OlapMeta;
} // namespace doris

using std::map;
using std::pair;
using std::set;
using std::string;
using std::stringstream;
using std::vector;

namespace doris {
using namespace ErrorCode;

bvar::Adder<int64_t> g_tablet_txn_info_txn_partitions_count("tablet_txn_info_txn_partitions_count");

TxnManager::TxnManager(StorageEngine& engine, int32_t txn_map_shard_size, int32_t txn_shard_size)
        : _engine(engine),
          _txn_map_shard_size(txn_map_shard_size),
          _txn_shard_size(txn_shard_size) {
    DCHECK_GT(_txn_map_shard_size, 0);
    DCHECK_GT(_txn_shard_size, 0);
    DCHECK_EQ(_txn_map_shard_size & (_txn_map_shard_size - 1), 0);
    DCHECK_EQ(_txn_shard_size & (_txn_shard_size - 1), 0);
    _txn_map_locks = new std::shared_mutex[_txn_map_shard_size];
    _txn_tablet_maps = new txn_tablet_map_t[_txn_map_shard_size];
    _txn_partition_maps = new txn_partition_map_t[_txn_map_shard_size];
    _txn_mutex = new std::shared_mutex[_txn_shard_size];
    // For debugging
    _tablet_version_cache = std::make_unique<TabletVersionCache>(100000);
}

// prepare txn should always be allowed because ingest task will be retried
// could not distinguish rollup, schema change or base table, prepare txn successfully will allow
// ingest retried
Status TxnManager::prepare_txn(TPartitionId partition_id, const Tablet& tablet,
                               TTransactionId transaction_id, const PUniqueId& load_id,
                               bool ingest) {
    // check if the tablet has already been shutdown. If it has, it indicates that
    // it is an old tablet, and data should not be imported into the old tablet.
    // Otherwise, it may lead to data loss during migration.
    if (tablet.tablet_state() == TabletState::TABLET_SHUTDOWN) {
        return Status::InternalError<false>(
                "The tablet's state is shutdown, tablet_id: {}. The tablet may have been dropped "
                "or migrationed. Please check if the table has been dropped or try again.",
                tablet.tablet_id());
    }
    return prepare_txn(partition_id, transaction_id, tablet.tablet_id(), tablet.tablet_uid(),
                       load_id, ingest);
}

// most used for ut
Status TxnManager::prepare_txn(TPartitionId partition_id, TTransactionId transaction_id,
                               TTabletId tablet_id, TabletUid tablet_uid, const PUniqueId& load_id,
                               bool ingest) {
    TxnKey key(partition_id, transaction_id);
    TabletInfo tablet_info(tablet_id, tablet_uid);
    std::lock_guard<std::shared_mutex> txn_wrlock(_get_txn_map_lock(transaction_id));
    txn_tablet_map_t& txn_tablet_map = _get_txn_tablet_map(transaction_id);

    DBUG_EXECUTE_IF("TxnManager.prepare_txn.random_failed", {
        if (rand() % 100 < (100 * dp->param("percent", 0.5))) {
            LOG_WARNING("TxnManager.prepare_txn.random_failed random failed")
                    .tag("txn_id", transaction_id)
                    .tag("tablet_id", tablet_id);
            return Status::InternalError("debug prepare txn random failed");
        }
    });
    DBUG_EXECUTE_IF("TxnManager.prepare_txn.wait", {
        if (auto wait = dp->param<int>("duration", 0); wait > 0) {
            LOG_WARNING("TxnManager.prepare_txn.wait")
                    .tag("txn_id", transaction_id)
                    .tag("tablet_id", tablet_id)
                    .tag("wait ms", wait);
            std::this_thread::sleep_for(std::chrono::milliseconds(wait));
        }
    });

    /// Step 1: check if the transaction is already exist
    do {
        auto iter = txn_tablet_map.find(key);
        if (iter == txn_tablet_map.end()) {
            break;
        }

        // exist TxnKey
        auto& txn_tablet_info_map = iter->second;
        auto load_itr = txn_tablet_info_map.find(tablet_info);
        if (load_itr == txn_tablet_info_map.end()) {
            break;
        }

        // found load for txn,tablet
        auto& load_info = load_itr->second;
        // case 1: user commit rowset, then the load id must be equal
        // check if load id is equal
        if (load_info->load_id.hi() == load_id.hi() && load_info->load_id.lo() == load_id.lo() &&
            load_info->rowset != nullptr) {
            LOG(WARNING) << "find transaction exists when add to engine."
                         << "partition_id: " << key.first << ", transaction_id: " << key.second
                         << ", tablet: " << tablet_info.to_string();
            return Status::OK();
        }
    } while (false);

    /// Step 2: check if there are too many transactions on running.
    // check if there are too many transactions on running.
    // if yes, reject the request.
    txn_partition_map_t& txn_partition_map = _get_txn_partition_map(transaction_id);
    if (txn_partition_map.size() > config::max_runnings_transactions_per_txn_map) {
        return Status::Error<TOO_MANY_TRANSACTIONS>("too many transactions: {}, limit: {}",
                                                    txn_tablet_map.size(),
                                                    config::max_runnings_transactions_per_txn_map);
    }

    /// Step 3: Add transaction to engine
    // not found load id
    // case 1: user start a new txn, rowset = null
    // case 2: loading txn from meta env
    auto load_info = std::make_shared<TabletTxnInfo>(load_id, nullptr, ingest);
    load_info->prepare();
    if (!txn_tablet_map.contains(key)) {
        g_tablet_txn_info_txn_partitions_count << 1;
    }
    txn_tablet_map[key][tablet_info] = std::move(load_info);
    _insert_txn_partition_map_unlocked(transaction_id, partition_id);
    VLOG_NOTICE << "add transaction to engine successfully."
                << "partition_id: " << key.first << ", transaction_id: " << key.second
                << ", tablet: " << tablet_info.to_string();
    return Status::OK();
}

Status TxnManager::attach_changelog_tablet_to_txn(TPartitionId partition_id,
                                                  TTransactionId transaction_id,
                                                  const TabletInfo& base_tablet_info,
                                                  const BaseTabletSPtr& changelog_tablet) {
    DCHECK(changelog_tablet != nullptr);
    TxnKey key(partition_id, transaction_id);
    std::lock_guard<std::shared_mutex> txn_lock(_get_txn_lock(transaction_id));
    std::lock_guard<std::shared_mutex> txn_map_lock(_get_txn_map_lock(transaction_id));
    txn_tablet_map_t& txn_tablet_map = _get_txn_tablet_map(transaction_id);

    auto txn_it = txn_tablet_map.find(key);
    if (txn_it == txn_tablet_map.end()) {
        return Status::Error<TRANSACTION_NOT_EXIST>(
                "failed to attach changelog tablet because transaction does not exist. "
                "partition_id: {}, transaction_id: {}, base tablet: {}",
                partition_id, transaction_id, base_tablet_info.to_string());
    }
    auto base_tablet_it = txn_it->second.find(base_tablet_info);
    if (base_tablet_it == txn_it->second.end()) {
        return Status::Error<TRANSACTION_NOT_EXIST>(
                "failed to attach changelog tablet because base tablet transaction does not "
                "exist. partition_id: {}, transaction_id: {}, base tablet: {}",
                partition_id, transaction_id, base_tablet_info.to_string());
    }

    auto& attached_tablet = base_tablet_it->second->attach_changelog.tablet;
    if (attached_tablet == nullptr) {
        attached_tablet = changelog_tablet;
        return Status::OK();
    }
    if (attached_tablet->tablet_id() != changelog_tablet->tablet_id() ||
        attached_tablet->tablet_uid() != changelog_tablet->tablet_uid()) {
        return Status::Error<PUSH_TRANSACTION_ALREADY_EXIST>(
                "base tablet transaction already attaches a different changelog tablet. "
                "partition_id: {}, transaction_id: {}, base tablet: {}, existing changelog "
                "tablet: {}, new changelog tablet: {}",
                partition_id, transaction_id, base_tablet_info.to_string(),
                attached_tablet->get_tablet_info().to_string(),
                changelog_tablet->get_tablet_info().to_string());
    }
    return Status::OK();
}

Status TxnManager::commit_txn(TPartitionId partition_id, const Tablet& tablet,
                              TTransactionId transaction_id, const PUniqueId& load_id,
                              const RowsetSharedPtr& rowset_ptr, PendingRowsetGuard guard,
                              bool is_recovery,
                              std::shared_ptr<PartialUpdateInfo> partial_update_info,
                              const ChangelogTxnInfo& attach_changelog) {
    return commit_txn(tablet.data_dir()->get_meta(), partition_id, transaction_id,
                      tablet.tablet_id(), tablet.tablet_uid(), load_id, rowset_ptr,
                      std::move(guard), is_recovery, partial_update_info, attach_changelog);
}

Status TxnManager::publish_txn(TPartitionId partition_id, const TabletSharedPtr& tablet,
                               TTransactionId transaction_id, const Version& version,
                               TabletPublishStatistics* stats,
                               std::shared_ptr<TabletTxnInfo>& extend_tablet_txn_info,
                               const int64_t commit_tso,
                               std::shared_ptr<const PChangelogWriteColumnMappings> column_mappings,
                               const PStagedPendingPublish* staged_publish) {
    return publish_txn(tablet->data_dir()->get_meta(), partition_id, transaction_id,
                       tablet->tablet_id(), tablet->tablet_uid(), version, stats,
                       extend_tablet_txn_info, commit_tso, std::move(column_mappings),
                       staged_publish);
}

void TxnManager::abort_txn(TPartitionId partition_id, TTransactionId transaction_id,
                           TTabletId tablet_id, TabletUid tablet_uid) {
    pair<int64_t, int64_t> key(partition_id, transaction_id);
    TabletInfo tablet_info(tablet_id, tablet_uid);

    std::shared_lock txn_rdlock(_get_txn_map_lock(transaction_id));

    auto& txn_tablet_map = _get_txn_tablet_map(transaction_id);
    auto it = txn_tablet_map.find(key);
    if (it == txn_tablet_map.end()) {
        return;
    }

    auto& tablet_txn_info_map = it->second;
    auto tablet_txn_info_iter = tablet_txn_info_map.find(tablet_info);
    if (tablet_txn_info_iter == tablet_txn_info_map.end()) {
        return;
    }

    auto& txn_info = tablet_txn_info_iter->second;
    txn_info->abort();
}

// delete the txn from manager if it is not committed(not have a valid rowset)
Status TxnManager::rollback_txn(TPartitionId partition_id, const Tablet& tablet,
                                TTransactionId transaction_id) {
    return rollback_txn(partition_id, transaction_id, tablet.tablet_id(), tablet.tablet_uid());
}

Status TxnManager::delete_txn(TPartitionId partition_id, const TabletSharedPtr& tablet,
                              TTransactionId transaction_id) {
    return delete_txn(tablet->data_dir()->get_meta(), partition_id, transaction_id,
                      tablet->tablet_id(), tablet->tablet_uid());
}

void TxnManager::set_txn_related_delete_bitmap(
        TPartitionId partition_id, TTransactionId transaction_id, TTabletId tablet_id,
        TabletUid tablet_uid, bool unique_key_merge_on_write, DeleteBitmapPtr delete_bitmap,
        const RowsetIdUnorderedSet& rowset_ids,
        std::shared_ptr<PartialUpdateInfo> partial_update_info) {
    pair<int64_t, int64_t> key(partition_id, transaction_id);
    TabletInfo tablet_info(tablet_id, tablet_uid);

    std::lock_guard<std::shared_mutex> txn_lock(_get_txn_lock(transaction_id));
    {
        // get tx
        std::lock_guard<std::shared_mutex> wrlock(_get_txn_map_lock(transaction_id));
        txn_tablet_map_t& txn_tablet_map = _get_txn_tablet_map(transaction_id);
        auto it = txn_tablet_map.find(key);
        if (it == txn_tablet_map.end()) {
            LOG(WARNING) << "transaction_id: " << transaction_id
                         << " partition_id: " << partition_id << " may be cleared";
            return;
        }
        auto load_itr = it->second.find(tablet_info);
        if (load_itr == it->second.end()) {
            LOG(WARNING) << "transaction_id: " << transaction_id
                         << " partition_id: " << partition_id << " tablet_id: " << tablet_id
                         << " may be cleared";
            return;
        }
        auto& load_info = load_itr->second;
        load_info->unique_key_merge_on_write = unique_key_merge_on_write;
        load_info->delete_bitmap = delete_bitmap;
        load_info->rowset_ids = rowset_ids;
        load_info->partial_update_info = partial_update_info;
    }
}

// Capture only after validating both COMMITTED protobufs. Publish mutates live
// rowsets outside the transaction map lock, even on a failed save. Never read
// their mutable protobufs from an activation observer.
struct changelog_pair::PendingGroup {
    PChangelogGroupBinding binding;
    int64_t db_id;
    int64_t base_index;
    int64_t child_index;
    int32_t base_hash;
    std::shared_ptr<const PChangelogWriteColumnMappings> mapping;
    std::weak_ptr<Rowset> left;
    std::weak_ptr<Rowset> right;
    mutable std::atomic<bool> publishing {false};
};

// A direct writer closed without a flush explicitly records an empty bucket.
// Missing protobuf counters and leftover segment metadata cannot prove emptiness.
using changelog_pair::empty_staged_manifest;

static bool empty_staged_bucket(const RowsetMetaPB& rows) {
    return empty_staged_manifest(rows) && rows.has_staged_changelog() && !rows.is_changelog() &&
           !rows.has_staged_event();
}

// A zero-row event still occupies a version. Never substitute an unreceipted
// prefix rowset or accept protobuf defaults for a stored event.
static bool empty_staged_event(const RowsetMetaPB& rows) {
    if (!empty_staged_manifest(rows) || !rows.is_changelog() || rows.has_staged_changelog()) {
        return false;
    }
    if (rows.rowset_state() == COMMITTED) {
        return !rows.has_staged_event();
    }
    return rows.rowset_state() == VISIBLE && rows.has_staged_event() &&
           rows.staged_event().has_event_rows() && rows.staged_event().event_rows() == 0;
}

// Keep only the committed manifest dimensions and identity. Reading the live
// rowset protobuf, even under the txn map lock, can race with make_visible().
struct changelog_pair::PendingStagedWrite {
    std::shared_ptr<const PStagedChangelogWrite> plan;
    RowsetSharedPtr rowset;
    int64_t job_id;
    int64_t num_segments;
    int64_t num_rows;
    mutable std::atomic<bool> publishing {false};
};

static std::shared_ptr<const changelog_pair::PendingGroup> capture_pending_group(
        const RowsetMetaPB& a, const RowsetMetaPB& b, const RowsetSharedPtr& base,
        const ChangelogTxnInfo& attached,
        const std::shared_ptr<PartialUpdateInfo>& update) {
    const auto& g = a.changelog_group();
    auto full = [](const RowsetMetaPB& row) {
        return row.IsInitialized() && row.has_load_id() && row.has_tablet_schema_hash() &&
               !row.has_start_version() && !row.has_end_version() && !row.has_commit_tso() &&
               !row.has_source_tablet_id() && !row.has_source_rowset_id() &&
               !row.has_delete_predicate();
    };
    if (!attached.tablet || !attached.column_mappings || !update || update->is_partial_update() ||
        !g.has_load_id() || g.prepared().job_id() != g.prepared().period_id() ||
        !full(a) || !full(b) || a.db_id() != b.db_id() ||
        base->rowset_id().to_string() != g.base_rowset() ||
        attached.rowset->rowset_id().to_string() != g.companion_rowset()) {
        return nullptr;
    }
    auto proof = std::make_shared<changelog_pair::PendingGroup>();
    proof->binding = g;
    proof->db_id = a.db_id();
    proof->base_index = a.index_id();
    proof->child_index = b.index_id();
    proof->base_hash = a.tablet_schema_hash();
    proof->mapping = attached.column_mappings;
    proof->left = base;
    proof->right = attached.rowset;
    return proof;
}

Status TxnManager::commit_txn(OlapMeta* meta, TPartitionId partition_id,
                              TTransactionId transaction_id, TTabletId tablet_id,
                              TabletUid tablet_uid, const PUniqueId& load_id,
                              const RowsetSharedPtr& rowset_ptr, PendingRowsetGuard guard,
                              bool is_recovery,
                              std::shared_ptr<PartialUpdateInfo> partial_update_info,
                              const ChangelogTxnInfo& attach_changelog) {
    if (partition_id < 1 || transaction_id < 1 || tablet_id < 1) {
        LOG(WARNING) << "invalid commit req "
                     << " partition_id=" << partition_id << " transaction_id=" << transaction_id
                     << " tablet_id=" << tablet_id;
        return Status::InternalError("invalid partition id");
    }

    pair<int64_t, int64_t> key(partition_id, transaction_id);
    TabletInfo tablet_info(tablet_id, tablet_uid);
    if (rowset_ptr == nullptr) {
        return Status::Error<ROWSET_INVALID>(
                "could not commit txn because rowset ptr is null. partition_id: {}, "
                "transaction_id: {}, tablet: {}",
                key.first, key.second, tablet_info.to_string());
    }

    std::shared_ptr<const changelog_pair::PendingGroup> pending;
    std::shared_ptr<changelog_pair::PendingStagedWrite> staged;
    const auto* group = rowset_ptr->rowset_meta()->changelog_group();
    const auto& companion = attach_changelog.rowset;
    if (group || (companion && companion->rowset_meta()->changelog_group())) {
        if (!group || !companion || group->txn_id() != transaction_id ||
            group->partition_id() != partition_id || group->prepared().base_tablet_id() != tablet_id ||
            !(tablet_uid == group->base_uid()) || !changelog_pair::same_id(load_id, group->load_id())) {
            return Status::Aborted("Incomplete changelog transaction group");
        }
        const auto a = rowset_ptr->rowset_meta()->get_rowset_pb(true);
        const auto b = companion->rowset_meta()->get_rowset_pb(true);
        if (!changelog_pair::committed_group(a, b)) {
            return Status::Aborted("Incomplete changelog transaction group");
        }
        if (!is_recovery) {
            pending = capture_pending_group(a, b, rowset_ptr, attach_changelog, partial_update_info);
        }
    }

    DBUG_EXECUTE_IF("TxnManager.commit_txn.random_failed", {
        if (rand() % 100 < (100 * dp->param("percent", 0.5))) {
            LOG_WARNING("TxnManager.commit_txn.random_failed")
                    .tag("txn_id", transaction_id)
                    .tag("tablet_id", tablet_id);
            return Status::InternalError("debug commit txn random failed");
        }
    });
    DBUG_EXECUTE_IF("TxnManager.commit_txn.wait", {
        if (auto wait = dp->param<int>("duration", 0); wait > 0) {
            LOG_WARNING("TxnManager.commit_txn.wait")
                    .tag("txn_id", transaction_id)
                    .tag("tablet_id", tablet_id)
                    .tag("wait ms", wait);
            std::this_thread::sleep_for(std::chrono::milliseconds(wait));
        }
    });

    std::lock_guard<std::shared_mutex> txn_lock(_get_txn_lock(transaction_id));
    // this while loop just run only once, just for if break
    do {
        // get tx
        std::shared_lock rdlock(_get_txn_map_lock(transaction_id));
        auto rs_pb = rowset_ptr->rowset_meta()->get_rowset_pb();
        if (rs_pb.has_staged_changelog() && rs_pb.rowset_state() == COMMITTED &&
            !rs_pb.has_resource_id() && rs_pb.rowset_type() == BETA_ROWSET &&
            rs_pb.segment_ids_size() == 0 &&
            (rs_pb.num_segments() > 0 ? !rs_pb.empty() : empty_staged_bucket(rs_pb))) {
            staged = std::make_shared<changelog_pair::PendingStagedWrite>();
            staged->rowset = rowset_ptr;
            staged->plan = std::make_shared<const PStagedChangelogWrite>(
                    rs_pb.staged_changelog().plan());
            staged->job_id = staged->plan->job_id();
            staged->num_segments = rs_pb.num_segments();
            staged->num_rows = rs_pb.num_rows();
        }
        // TODO(dx): remove log after fix partition id eq 0 bug
        if (!rs_pb.has_partition_id() || rs_pb.partition_id() == 0) {
            rowset_ptr->rowset_meta()->set_partition_id(partition_id);
            LOG(WARNING) << "cant get partition id from rs pb, get from func arg partition_id="
                         << partition_id;
        }
        txn_tablet_map_t& txn_tablet_map = _get_txn_tablet_map(transaction_id);
        auto it = txn_tablet_map.find(key);
        if (it == txn_tablet_map.end()) {
            break;
        }

        auto load_itr = it->second.find(tablet_info);
        if (load_itr == it->second.end()) {
            break;
        }

        // found load for txn,tablet
        // case 1: user commit rowset, then the load id must be equal
        auto& load_info = load_itr->second;
        // check if load id is equal
        if (load_info->rowset == nullptr) {
            break;
        }

        if (load_info->load_id.hi() != load_id.hi() || load_info->load_id.lo() != load_id.lo()) {
            break;
        }

        // find a rowset with same rowset id, then it means a duplicate call
        if (load_info->rowset->rowset_id() == rowset_ptr->rowset_id()) {
            LOG(INFO) << "find rowset exists when commit transaction to engine."
                      << "partition_id: " << key.first << ", transaction_id: " << key.second
                      << ", tablet: " << tablet_info.to_string()
                      << ", rowset_id: " << load_info->rowset->rowset_id();
            // Should not remove this rowset from pending rowsets
            load_info->pending_rs_guard = std::move(guard);
            return Status::OK();
        }

        // find a rowset with different rowset id, then it should not happen, just return errors
        return Status::Error<PUSH_TRANSACTION_ALREADY_EXIST>(
                "find rowset exists when commit transaction to engine. but rowset ids are not "
                "same. partition_id: {}, transaction_id: {}, tablet: {}, exist rowset_id: {}, new "
                "rowset_id: {}",
                key.first, key.second, tablet_info.to_string(),
                load_info->rowset->rowset_id().to_string(), rowset_ptr->rowset_id().to_string());
    } while (false);

    // if not in recovery mode, then should persist the meta to meta env
    // save meta need access disk, it maybe very slow, so that it is not in global txn lock
    // it is under a single txn lock
    if (!is_recovery) {
        std::optional<BinlogFormatPB> binlog_format;
        std::optional<RowsetMetaPB> attach_changelog_rowset_meta;
        if (attach_changelog.rowset != nullptr) {
            attach_changelog_rowset_meta = attach_changelog.rowset->rowset_meta()->get_rowset_pb();
            binlog_format = BinlogFormatPB::CHANGELOG;
        }
        Status save_status = RowsetMetaManager::save(meta, tablet_uid, rowset_ptr->rowset_id(),
                                                     rowset_ptr->rowset_meta()->get_rowset_pb(),
                                                     binlog_format, attach_changelog_rowset_meta);
        DBUG_EXECUTE_IF("TxnManager.RowsetMetaManager.save_wait", {
            if (auto wait = dp->param<int>("duration", 0); wait > 0) {
                LOG_WARNING("TxnManager.RowsetMetaManager.save_wait")
                        .tag("txn_id", transaction_id)
                        .tag("tablet_id", tablet_id)
                        .tag("wait ms", wait);
                std::this_thread::sleep_for(std::chrono::milliseconds(wait));
            }
        });
        if (!save_status.ok()) {
            save_status.append(fmt::format(", txn id: {}", transaction_id));
            return save_status;
        }

        if (partial_update_info && partial_update_info->is_partial_update()) {
            PartialUpdateInfoPB partial_update_info_pb;
            partial_update_info->to_pb(&partial_update_info_pb);
            save_status = RowsetMetaManager::save_partial_update_info(
                    meta, tablet_id, partition_id, transaction_id, partial_update_info_pb);
            if (!save_status.ok()) {
                save_status.append(fmt::format(", txn_id: {}", transaction_id));
                return save_status;
            }
        }
    }

    TabletSharedPtr tablet;
    std::shared_ptr<PartialUpdateInfo> decoded_partial_update_info {nullptr};
    if (is_recovery) {
        tablet = _engine.tablet_manager()->get_tablet(tablet_id, tablet_uid);
        if (tablet != nullptr && tablet->enable_unique_key_merge_on_write()) {
            PartialUpdateInfoPB partial_update_info_pb;
            auto st = RowsetMetaManager::try_get_partial_update_info(
                    meta, tablet_id, partition_id, transaction_id, &partial_update_info_pb);
            if (st.ok()) {
                decoded_partial_update_info = std::make_shared<PartialUpdateInfo>();
                decoded_partial_update_info->from_pb(&partial_update_info_pb);
                DCHECK(decoded_partial_update_info->is_partial_update());
            } else if (!st.is<META_KEY_NOT_FOUND>()) {
                // the load is not a partial update
                return st;
            }
        }
    }

    {
        std::lock_guard<std::shared_mutex> wrlock(_get_txn_map_lock(transaction_id));
        auto load_info = std::make_shared<TabletTxnInfo>(load_id, rowset_ptr);
        load_info->attach_changelog = attach_changelog;
        // resolve the independent changelog tablet in advance for the later publish phase.
        if (load_info->attach_changelog.rowset != nullptr &&
            load_info->attach_changelog.tablet == nullptr) {
            int64_t changelog_tablet_id =
                    load_info->attach_changelog.rowset->rowset_meta()->tablet_id();
            load_info->attach_changelog.tablet =
                    _engine.tablet_manager()->get_tablet(changelog_tablet_id);
            if (load_info->attach_changelog.tablet == nullptr) {
                return Status::Error<TABLE_NOT_FOUND>(
                        "changelog tablet not found when commit txn, changelog_tablet_id={}, "
                        "txn_id={}",
                        changelog_tablet_id, transaction_id);
            }
        }
        load_info->pending_rs_guard = std::move(guard);
        if (is_recovery) {
            if (tablet != nullptr && tablet->enable_unique_key_merge_on_write()) {
                load_info->unique_key_merge_on_write = true;
                load_info->delete_bitmap.reset(new DeleteBitmap(tablet->tablet_id()));
                if (decoded_partial_update_info) {
                    LOG_INFO(
                            "get partial update info from RocksDB during recovery. txn_id={}, "
                            "partition_id={}, tablet_id={}, partial_update_info=[{}]",
                            transaction_id, partition_id, tablet_id,
                            decoded_partial_update_info->summary());
                    load_info->partial_update_info = decoded_partial_update_info;
                }
            }
        }

        // For changelog txn, the changelog delete bitmap is only needed in the publish phase to
        // copy delete bitmap deltas onto the independent changelog tablet.
        if (load_info->attach_changelog.rowset != nullptr) {
            TabletSharedPtr t = _engine.tablet_manager()->get_tablet(tablet_id, tablet_uid);
            if (t != nullptr && t->enable_unique_key_merge_on_write()) {
                load_info->attach_changelog.delete_bitmap.reset(
                        new DeleteBitmap(load_info->attach_changelog.tablet->tablet_id()));
            }
        }
        load_info->pending_staged = std::move(staged);
        load_info->commit();

        txn_tablet_map_t& txn_tablet_map = _get_txn_tablet_map(transaction_id);
        auto& slot = txn_tablet_map[key][tablet_info];
        // Only the same PREPARED registration observed by GroupRowsetBuilder
        // can become evidence. Missing proof never changes the write outcome.
        if (pending && slot && slot->state == TxnState::PREPARED && !slot->ingest &&
            !slot->rowset && !slot->attach_changelog.rowset &&
            slot->attach_changelog.tablet == attach_changelog.tablet &&
            changelog_pair::same_id(slot->load_id, load_id)) {
            load_info->pending_changelog = std::move(pending);
        }
        slot = std::move(load_info);
        _insert_txn_partition_map_unlocked(transaction_id, partition_id);
        VLOG_NOTICE << "commit transaction to engine successfully."
                    << " partition_id: " << key.first << ", transaction_id: " << key.second
                    << ", tablet: " << tablet_info.to_string()
                    << ", rowsetid: " << rowset_ptr->rowset_id()
                    << ", version: " << rowset_ptr->version().first;
    }
    return Status::OK();
}

// Collect immutable lookup keys only. Publication can mutate the rowset after the transaction
// map lock is released, so never inspect the live rowset metadata or the current schema here.
Status TxnManager::inspect_staged_write(
        const PStagedChangelogWrite& plan, const ChangelogPairPB& pair, TPartitionId partition_id,
        std::shared_ptr<const changelog_pair::StagedWriteSource>* result,
        bool verify_pending_lsns) {
    return _inspect_staged_write(plan, pair, partition_id, 0, 0, result, nullptr, nullptr, nullptr,
                                 verify_pending_lsns);
}

Status TxnManager::inspect_base_only_write(
        const PStagedChangelogWrite& plan, const ChangelogPairPB& pair, TPartitionId partition_id,
        int64_t version, std::shared_ptr<const changelog_pair::StagedWriteSource>* result) {
    result->reset();
    if (version <= pair.start_version() || version <= 0) {
        return Status::Aborted("Missing staged changelog history version");
    }
    RowsetSharedPtr local;
    return _inspect_staged_write(plan, pair, partition_id, version, -1, result, &local);
}

// Read local files only through a pinned visible rowset or a detached pending snapshot.
// A checkpoint may have absorbed the rowset metadata, but that does not prove that
// every physical row retained its original identity during flush or segcompaction.
static Status verify_staged_segments(const RowsetSharedPtr& visible, const RowsetMetaPB& rows,
                                     int64_t job) {
    if (!visible->rowset_meta()->is_local() || rows.rowset_type() != BETA_ROWSET ||
        rows.segment_ids_size() != 0 || !rows.has_num_segments() || rows.num_segments() < 0 ||
        !rows.has_num_rows() || rows.num_rows() < rows.num_segments() ||
        rows.num_rows() > segment_v2::StagedSegmentLsns::MAX_ROWS ||
        visible->num_segments() != rows.num_segments() || visible->num_rows() != static_cast<size_t>(rows.num_rows())) {
        return Status::Aborted("Incomplete staged segment manifest");
    }
    auto beta = std::dynamic_pointer_cast<BetaRowset>(visible);
    if (!beta) {
        return Status::Aborted("Unsupported staged rowset");
    }
    if (rows.num_segments() == 0 || rows.empty() || visible->empty()) {
        // Pending uses a detached snapshot plus the registration checked at commit.
        // For a published bucket the pinned rowset must independently agree.
        if (!empty_staged_bucket(rows) ||
            !empty_staged_bucket(visible->rowset_meta()->get_rowset_pb(true))) {
            return Status::Aborted("Unverified empty staged bucket");
        }
        return Status::OK();
    }
    std::vector<int64_t> seen;
    for (int64_t i = 0; i < rows.num_segments(); ++i) {
        segment_v2::SegmentSharedPtr segment;
        RETURN_IF_ERROR(beta->load_segment(i, nullptr, &segment));
        if (!segment || segment->id() != i || segment->rowset_id() != visible->rowset_id() ||
            segment->num_rows() > visible->num_rows() - seen.size()) {
            return Status::Aborted("Staged segment identity changed");
        }
        auto ids = segment->read_staged_lsns(job, rows.tablet_id(), rows.txn_id());
        if (!ids || ids->size() != segment->num_rows()) {
            return Status::Aborted("Missing row order for staged segment {}", i);
        }
        seen.insert(seen.end(), ids->begin(), ids->end());
    }
    std::sort(seen.begin(), seen.end());
    if (seen.size() != visible->num_rows() ||
        std::adjacent_find(seen.begin(), seen.end()) != seen.end()) {
        return Status::Aborted("Staged row identifiers incomplete or repeated");
    }
    return Status::OK();
}

Status TxnManager::inspect_visible_staged_write(
        const PStagedChangelogWrite& plan, const ChangelogPairPB& pair, TPartitionId partition_id,
        int64_t version, int64_t commit_tso,
        std::shared_ptr<const changelog_pair::StagedWriteSource>* result, RowsetSharedPtr* pinned) {
    result->reset();
    if (!pinned) {
        return Status::InvalidArgument("A visible changelog source must stay pinned");
    }
    pinned->reset();
    if (version <= pair.start_version() || version <= 0 || commit_tso <= 0) {
        return Status::Aborted("Missing staged changelog commit identity");
    }
    return _inspect_staged_write(plan, pair, partition_id, version, commit_tso, result, pinned,
                                 nullptr, nullptr, false, BackendOptions::get_backend_id());
}

TxnManager::PendingChangelogEvents::~PendingChangelogEvents() {
    if (events) {
        engine.add_unused_rowset(events);
    }
}

// No query predicates, delete bitmap, ordering or merge across segments. Each
// physical row must consume its own saved ID, including tombstones. A batch
// is written only to the private changelog writer, never to the base writer.
static Status replay_staged_segment(const segment_v2::SegmentSharedPtr& segment,
                                    const RowsetWriterContext& context, int64_t job,
                                    int64_t base_id, RowsetWriter* writer) {
    const auto& source = context.write_changelog_opt().write_changelog_config().source;
    auto ids = segment->read_staged_lsns(job, base_id, context.txn_id);
    if (!ids || ids->size() != segment->num_rows()) {
        return Status::Aborted("Staged segment order changed during replay");
    }
    OlapReaderStatistics stats;
    StorageReadOptions options(stats);
    auto schema = std::make_shared<ReadSchema>(source.tablet_schema->columns());
    std::unique_ptr<RowwiseIterator> iterator;
    RETURN_IF_ERROR(segment->new_iterator(schema, options, &iterator));
    size_t offset = 0;
    while (true) {
        Block block = source.tablet_schema->create_storage_block();
        auto status = iterator->next_batch(&block);
        if (status.is<ErrorCode::END_OF_FILE>()) {
            break;
        }
        RETURN_IF_ERROR(status);
        const auto count = block.rows();
        if (count == 0 || count > ids->size() - offset ||
            block.columns() != source.tablet_schema->num_columns()) {
            return Status::Aborted("Staged replay did not preserve source shape");
        }
        auto batch = std::make_shared<const std::vector<int64_t>>(ids->begin() + offset,
                                                                  ids->begin() + offset + count);
        const auto dest = DORIS_TRY(writer->allocate_segment_id());
        context.allocated_lsn_map->insert_segment_allocated_lsns(dest, std::move(batch));
        RETURN_IF_ERROR(writer->flush_single_block(&block, dest));
        if (context.allocated_lsn_map->contains_segment(dest)) {
            return Status::Aborted("Changelog writer skipped staged row identifiers");
        }
        offset += count;
    }
    if (offset != ids->size()) {
        return Status::Aborted("Staged replay missed physical rows");
    }
    return Status::OK();
}

static Status build_private_events(const PStagedChangelogWrite& plan,
                                   const TabletSharedPtr& base, const TabletSharedPtr& companion,
                                   const RowsetSharedPtr& visible,
                                   const std::shared_ptr<const changelog::ResolvedChangelogLayout>& layout,
                                   TxnManager::PendingChangelogEvents* draft) {
    const auto& schema = layout->source_schema;
    // The caller verified the disk manifest and the pinned source. There
    // are no keys to look up at V-1 for an explicitly empty source.
    const bool empty = visible->num_segments() == 0;
    // A before-image probe must use version V-1. Do not let the normal direct
    // writer probe a newer tablet snapshot. Sequence suppression needs its own
    // publication bitmap as well.
    if ((layout->need_historical_value && schema->keys_type() != UNIQUE_KEYS) ||
        schema->sequence_col_idx() >= 0 ||
        (schema->keys_type() != DUP_KEYS &&
         (schema->keys_type() != UNIQUE_KEYS || !base->enable_unique_key_merge_on_write() ||
          (!empty && visible->num_segments() != 1)))) {
        return Status::Aborted("Staged replay needs historical or sequence resolution");
    }

    RowsetWriterContext context;
    context.txn_id = plan.write_txn_id();
    context.load_id = visible->load_id();
    context.db_id = plan.db_id();
    context.table_id = plan.table_id();
    context.index_id = plan.companion_index_id();
    context.tablet = companion;
    context.tablet_id = companion->tablet_id();
    context.tablet_schema = layout->target_schema;
    context.rowset_state = PREPARED;
    context.segments_overlap = OVERLAPPING;
    context.newest_write_timestamp = visible->newest_write_timestamp();
    context.write_type = DataWriteType::TYPE_DIRECT;
    context.enable_segcompaction = false;
    context.allocated_lsn_map = std::make_shared<segment_v2::SegmentAllocatedLsnMap>();
    context.write_changelog_opt().enable = true;
    auto& cfg = context.write_changelog_opt().write_changelog_config();
    cfg.write_before = layout->need_historical_value;
    cfg.layout = layout;
    cfg.source.tablet_schema = schema;
    cfg.source.source_write_type = DataWriteType::TYPE_DIRECT;
    cfg.source.base_tablet = base;
    if (cfg.write_before && !empty) {
        RETURN_IF_ERROR(changelog::pin_staged_before_image(context, visible));
    }
    auto writer = DORIS_TRY(companion->create_rowset_writer(context, false));
    draft->guard = draft->engine.pending_local_rowsets().add(context.rowset_id);
    auto beta = std::dynamic_pointer_cast<BetaRowset>(visible);
    if (!beta) {
        return Status::Aborted("Staged source is not a local beta rowset");
    }
    for (int64_t i = 0; i < visible->num_segments(); ++i) {
        segment_v2::SegmentSharedPtr segment;
        RETURN_IF_ERROR(beta->load_segment(i, nullptr, &segment));
        if (!segment || segment->id() != i || segment->rowset_id() != visible->rowset_id()) {
            return Status::Aborted("Staged physical source changed");
        }
        RETURN_IF_ERROR(replay_staged_segment(segment, context, plan.job_id(), base->tablet_id(),
                                               writer.get()));
    }
    RETURN_IF_ERROR(writer->build(draft->events));
    const auto& events = draft->events;
    if (!events || !events->rowset_meta()->is_changelog() ||
        events->rowset_meta_state() != COMMITTED || events->num_rows() != visible->num_rows() ||
        events->txn_id() != plan.write_txn_id() || events->rowset_id() != context.rowset_id ||
        events->rowset_meta()->tablet_id() != companion->tablet_id() ||
        (empty && !empty_staged_event(events->rowset_meta()->get_rowset_pb(true)))) {
        return Status::Aborted("Staged derived rowset is inconsistent");
    }
    return Status::OK();
}

Status TxnManager::build_staged_changelog_events(
        const PStagedChangelogWrite& plan, const ChangelogPairPB& pair, TPartitionId partition_id,
        int64_t version, int64_t commit_tso, std::unique_ptr<PendingChangelogEvents>* result,
        const StagedCommitOrder* order, const InstalledSource* handoff) {
    return _build_staged_changelog_events(plan, pair, partition_id, version, commit_tso, result,
                                          order, handoff, nullptr);
}

Status TxnManager::_build_staged_changelog_events(
        const PStagedChangelogWrite& plan, const ChangelogPairPB& pair, TPartitionId partition_id,
        int64_t version, int64_t commit_tso, std::unique_ptr<PendingChangelogEvents>* result,
        const StagedCommitOrder* order, const InstalledSource* handoff, PrivateHeader* header) {
    if (header && (!order || handoff || !result || *result)) {
        return Status::InvalidArgument("Unexpected header for a private event draft");
    }
    const int64_t backend = handoff ? BackendOptions::get_backend_id() : 0;
    if (handoff &&
        (order || backend <= 0 || handoff->owner.phase() != ChangelogPairPB::PUBLISHED ||
         !handoff->owner.has_activation() || handoff->owner.activation().backend_id() != backend)) {
        return Status::InvalidArgument("Invalid installed changelog source");
    }
    const auto owner = handoff ? handoff->owner.SerializeAsString() : std::string {};
    if (order && (order->txn_id != plan.write_txn_id() || order->partition_id != partition_id ||
                  order->version != version || order->event_tso != commit_tso ||
                  order->lower_bound <= 0 || order->event_tso < order->lower_bound ||
                  order->prefix < pair.start_version() || order->prefix >= version)) {
        return Status::InvalidArgument("Staged commit is outside its journal order");
    }
    if (!result || version <= pair.start_version() || version <= 0 || commit_tso <= 0) {
        return Status::InvalidArgument("Invalid staged event request");
    }
    if (*result) {
        // The same preparation worker can retry after losing its completion
        // notification. A matching version alone says nothing about a replaced
        // source, cancelled pair, new job or a second load of the same txn.
        const auto& saved = **result;
        if (&saved.engine != &_engine || !saved.identity || !saved.events ||
            saved.installed_owner != owner || saved.version != version ||
            saved.commit_tso != commit_tso || saved.prefix != (order ? order->prefix : 0) ||
            saved.lower_bound != (order ? order->lower_bound : 0) ||
            saved.events->rowset_meta_state() != COMMITTED ||
            !saved.events->rowset_meta()->is_changelog() ||
            !_engine.pending_local_rowsets().contains(saved.events->rowset_id())) {
            return Status::Aborted("Conflicting staged event retry");
        }
        RowsetSharedPtr source;
        std::shared_ptr<const changelog_pair::StagedWriteSource> current;
        RETURN_IF_ERROR(_inspect_staged_write(plan, pair, partition_id, version, commit_tso,
                                              &current, &source, nullptr, order, false, backend,
                                              handoff));
        if (!source || source != saved.source || !current || *current != *saved.identity ||
            saved.events->num_rows() != source->num_rows() ||
            (source->num_segments() == 0 &&
             !empty_staged_event(saved.events->rowset_meta()->get_rowset_pb(true))) ||
            !saved.events->check_rowset_segment()) {
            return Status::Aborted("Staged event retry lost its original source or files");
        }
        return Status::OK();
    }
    auto draft = std::make_unique<PendingChangelogEvents>(_engine);
    RETURN_IF_ERROR(_inspect_staged_write(plan, pair, partition_id, version, commit_tso,
                                          &draft->identity, &draft->source, draft.get(), order,
                                          false, backend, handoff, nullptr, nullptr, header));
    draft->installed_owner = owner;
    if (order) {
        draft->prefix = order->prefix;
        draft->lower_bound = order->lower_bound;
    }
    draft->version = version;
    draft->commit_tso = commit_tso;
    *result = std::move(draft);
    return Status::OK();
}

// The source snapshot and the locked destination reads belong to one install.
// Keep only the private header decoded, never the validation or the receipt.
struct TxnManager::PrivateHeader {
    TabletMetaPB& decoded;
    std::string encoded;
    std::shared_ptr<const TabletMetaPB> observed;
};

// Every call supplies freshly read bytes. After append, SerializeToString replaces
// the comparison bytes before readback, so an old prefix can never match the draft.
static bool decode_staged_header(std::string data, TabletMetaPB* disk, std::string* encoded) {
    if (!encoded->empty() && *encoded == data) {
        return true;
    }
    if (!disk->ParseFromString(data)) {
        encoded->clear();
        return false;
    }
    *encoded = std::move(data);
    return true;
}

// An observation may already have decoded a complete private history. A
// duplicate can borrow that immutable view only if a second, locked read is
// identical. A miss restores the local decode path, including invalid input.
static const TabletMetaPB* select_staged_header(std::string data, TabletMetaPB* local,
                                                std::string* encoded,
                                                std::shared_ptr<const TabletMetaPB>* observed) {
    if (observed && *observed) {
        if (!encoded->empty() && data == *encoded) {
            return observed->get();
        }
        observed->reset();
        encoded->clear();
    }
    return decode_staged_header(std::move(data), local, encoded) ? local : nullptr;
}

// Only the unpublished destination header is locked here. Read back the exact
// persisted header, including on retry after a lost reply or process restart.
static Status staged_event_header(Tablet* tablet, const ChangelogPairPB& pair,
                                  TabletMetaPB* local, std::string* encoded,
                                  std::shared_ptr<const TabletMetaPB>* observed = nullptr) {
    const auto& tag = tablet->tablet_meta()->changelog_pair();
    if (!tablet->is_used() || !tag || tag->phase() != ChangelogPairPB::PREPARED ||
        !changelog_pair::matches(*tag, pair) || !tablet->is_changelog_tablet() ||
        tablet->tablet_meta()->changelog_tablet_id() != 0 ||
        tablet->tablet_state() != TabletState::TABLET_RUNNING) {
        return Status::Aborted("Staged event destination is no longer private");
    }
    std::string data;
    auto key = fmt::format("{}{}_{}", HEADER_PREFIX, tablet->tablet_id(), tablet->schema_hash());
    RETURN_IF_ERROR(tablet->data_dir()->get_meta()->get(ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX,
                                                       key, &data));
    const auto* disk = select_staged_header(std::move(data), local, encoded, observed);
    if (!disk || !disk->has_changelog_pair() ||
        disk->changelog_pair().phase() != ChangelogPairPB::PREPARED ||
        !changelog_pair::matches(disk->changelog_pair(), pair) ||
        !(tablet->tablet_uid() == disk->tablet_uid()) || disk->tablet_id() != tablet->tablet_id() ||
        disk->tablet_state() != PB_RUNNING || disk->changelog_tablet_id() != 0 ||
        disk->table_id() != tablet->table_id() || disk->partition_id() != tablet->partition_id() ||
        disk->tablet_role() != TABLET_ROLE_CHANGELOG || disk->in_restore_mode() ||
        static_cast<size_t>(disk->rs_metas_size()) != tablet->rowset_map().size()) {
        return Status::Aborted("Private event header changed");
    }
    return Status::OK();
}

// A prefix covers [0, B_version]. Suffix entries must be individual versions
// ordered by increasing event TSO. Compare every persisted rowset to its live ID.
static Status verify_event_prefix(Tablet* tablet, const TabletMetaPB& disk,
                                  const ChangelogPairPB& pair,
                                  const TxnManager::StagedCommitOrder& order,
                                  const PStagedEventReceipt& wanted,
                                  PStagedEventReceipt* existing) {
    // Appends usually keep the header ordered. Index this read only, without a tree
    // allocation per rowset. Still reject duplicate starts before accepting any receipt.
    using Entry = std::pair<int64_t, const RowsetMetaPB*>;
    std::vector<Entry> by_version;
    by_version.reserve(disk.rs_metas_size());
    for (const auto& row : disk.rs_metas()) {
        auto active = tablet->get_rowset_by_version({row.start_version(), row.end_version()});
        if (!active || active->rowset_id().to_string() != row.rowset_id_v2() ||
            (row.has_staged_event() && row.staged_event().event_rows() == 0 &&
             (!empty_staged_event(row) ||
              !empty_staged_event(active->rowset_meta()->get_rowset_pb(true)))) ||
            !row.has_start_version() || !row.has_end_version() || row.end_version() < row.start_version() ||
            row.end_version() == std::numeric_limits<int64_t>::max()) {
            return Status::Aborted("Divergent event rowset");
        }
        by_version.emplace_back(row.start_version(), &row);
    }
    if (!std::ranges::is_sorted(by_version, {}, &Entry::first)) {
        std::ranges::sort(by_version, {}, &Entry::first);
    }
    if (std::ranges::adjacent_find(by_version, {}, &Entry::first) != by_version.end()) {
        return Status::Aborted("Divergent event rowset");
    }
    int64_t next = 0;
    int64_t last = order.lower_bound - 1;
    for (const auto& [start, row] : by_version) {
        if (start != next || row->rowset_state() != VISIBLE || row->has_delete_predicate()) {
            return Status::Aborted("Private event version gap");
        }
        next = row->end_version() + 1;
        if (row->end_version() <= order.prefix) {
            if (!row->empty() || row->num_rows() || row->num_segments() || row->has_staged_event() ||
                (start > pair.start_version() && row->has_commit_tso() &&
                 (row->commit_tso().start_tso() != -1 || row->commit_tso().end_tso() != -1))) {
                return Status::Aborted("Unexpected rowset in empty changelog prefix");
            }
            continue;
        }
        const auto& proof = row->staged_event();
        if (!changelog_pair::owns_private_event(*row, pair, disk.tablet_uid(), disk.table_id(),
                                                disk.partition_id()) ||
            proof.prefix_version() != order.prefix || proof.lower_bound() != order.lower_bound ||
            proof.event_tso() <= last ||
            (start != order.version &&
             proof.source().plan().write_txn_id() == order.txn_id)) {
            return Status::Aborted("Unverified staged event history");
        }
        last = proof.event_tso();
        if (start == order.version) {
            PStagedEventReceipt expected = wanted;
            expected.set_event_rowset_id(proof.event_rowset_id());
            auto active = tablet->get_rowset_by_version({start, start});
            const auto* live = active ? active->rowset_meta()->staged_event() : nullptr;
            if (!live || live->SerializeAsString() != expected.SerializeAsString() ||
                proof.SerializeAsString() != expected.SerializeAsString() ||
                !active->check_rowset_segment()) {
                return Status::Aborted("Conflicting event at requested version");
            }
            *existing = proof;
        }
    }
    if (!existing->has_event_rowset_id() && (next != order.version || order.event_tso <= last)) {
        return Status::Aborted("Staged event must follow its complete prefix");
    }
    return Status::OK();
}

Status TxnManager::install_staged_changelog_events(
        const PStagedChangelogWrite& plan, const ChangelogPairPB& pair,
        const StagedCommitOrder& order, const changelog_pair::StagedWriteSource& observed,
        PStagedEventReceipt* receipt) {
    if (!receipt || order.txn_id != plan.write_txn_id() || order.version <= order.prefix ||
        order.prefix < pair.start_version() || order.lower_bound <= 0 ||
        order.event_tso < order.lower_bound || order.version == std::numeric_limits<int64_t>::max() ||
        order.event_tso == std::numeric_limits<int64_t>::max() || !changelog_pair::valid(pair)) {
        return Status::InvalidArgument("Invalid staged event order");
    }
    receipt->Clear();
    auto* manager = _engine.tablet_manager();
    RETURN_IF_ERROR(manager->register_transition_tablet(pair.base_tablet_id(), "derive changelog"));
    Defer release_base([&] {
        manager->unregister_transition_tablet(pair.base_tablet_id(), "derive changelog");
    });
    RETURN_IF_ERROR(manager->register_transition_tablet(pair.companion_tablet_id(), "derive changelog"));
    Defer release_dest([&] {
        manager->unregister_transition_tablet(pair.companion_tablet_id(), "derive changelog");
    });
    auto tablet = manager->get_tablet(pair.companion_tablet_id());
    if (!tablet) {
        return Status::Aborted("Missing staged event destination");
    }
    std::shared_ptr<const changelog_pair::StagedWriteSource> current;
    RowsetSharedPtr source;
    google::protobuf::Arena header_arena;
    auto& disk = *google::protobuf::Arena::CreateMessage<TabletMetaPB>(&header_arena);
    PrivateHeader header_image {disk, {}, {}};
    RETURN_IF_ERROR(_inspect_staged_write(plan, pair, order.partition_id, order.version,
                                         order.event_tso, &current, &source, nullptr, &order, false,
                                         0, nullptr, nullptr, nullptr, &header_image));
    if (!current || *current != observed || !source) {
        return Status::Aborted("Staged event source replaced");
    }
    PStagedEventReceipt wanted;
    wanted.mutable_source()->CopyFrom(source->rowset_meta()->get_rowset_pb().staged_changelog());
    wanted.mutable_pair()->CopyFrom(pair);
    wanted.mutable_companion_uid()->set_hi(tablet->tablet_uid().hi);
    wanted.mutable_companion_uid()->set_lo(tablet->tablet_uid().lo);
    wanted.set_prefix_version(order.prefix);
    wanted.set_lower_bound(order.lower_bound);
    wanted.set_event_tso(order.event_tso);
    wanted.set_version(order.version);
    wanted.set_event_rows(source->num_rows());
    std::unique_ptr<PendingChangelogEvents> draft;
    // Still check the full prefix and live rowsets on every visit. Only the
    // immutable view can be shared. A draft always owns its mutable header.
    for (;;) {
        {
            std::unique_lock migration(tablet->get_migration_lock(), std::try_to_lock);
            if (!migration) {
                return Status::Aborted("Private destination migration busy");
            }
            std::unique_lock header(tablet->get_header_lock(), std::try_to_lock);
            if (!header) {
                return Status::Aborted("Private destination busy");
            }
            RETURN_IF_ERROR(staged_event_header(tablet.get(), pair, &disk, &header_image.encoded,
                                                &header_image.observed));
            PStagedEventReceipt found;
            const auto& view = header_image.observed ? *header_image.observed : disk;
            RETURN_IF_ERROR(verify_event_prefix(tablet.get(), view, pair, order, wanted, &found));
            if (found.has_event_rowset_id()) {
                *receipt = std::move(found);
                return Status::OK();
            }
            if (header_image.observed) {
                // A borrowed image never seeds an append. Reset both halves so the
                // draft must independently decode the destination from its snapshot.
                header_image.observed.reset();
                header_image.encoded.clear();
            }
            if (draft) {
                auto rows = draft->events;
                wanted.set_event_rowset_id(rows->rowset_id().to_string());
                rows->make_visible({order.version, order.version}, order.event_tso);
                rows->rowset_meta()->set_staged_event(wanted);
                auto* stored = disk.add_rs_metas();
                rows->rowset_meta()->to_rowset_pb(stored);
                if (!changelog_pair::owns_private_event(*stored, pair, disk.tablet_uid(),
                                                        disk.table_id(), disk.partition_id()) ||
                    (wanted.event_rows() == 0 && !empty_staged_event(*stored)) ||
                    !rows->check_rowset_segment()) {
                    return Status::Aborted("Derived event lost binding or files");
                }
                auto& bytes = header_image.encoded;
                if (!disk.SerializeToString(&bytes)) {
                    return Status::InternalError("Cannot serialize private event");
                }
                TEST_SYNC_POINT_RETURN_WITH_VALUE("TxnManager::derive:before_save", Status::OK());
                const auto key = fmt::format("{}{}_{}", HEADER_PREFIX, tablet->tablet_id(),
                                             tablet->schema_hash());
                RETURN_IF_ERROR(tablet->data_dir()->get_meta()->put(
                        ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX, key, bytes, true));
                // The header now owns the files, even if the acknowledgement is lost.
                draft->events.reset();
                std::vector<RowsetSharedPtr> additions {rows};
                std::vector<RowsetSharedPtr> removals;
                RETURN_IF_ERROR(tablet->modify_rowsets(additions, removals));
                TEST_SYNC_POINT_RETURN_WITH_VALUE("TxnManager::derive:after_save", Status::OK());
                // disk still owns the protobuf just serialized into bytes. Read
                // storage again and verify the live prefix even on an exact match.
                RETURN_IF_ERROR(staged_event_header(tablet.get(), pair, &disk, &bytes));
                RETURN_IF_ERROR(verify_event_prefix(tablet.get(), disk, pair, order, wanted,
                                                    &found));
                if (!found.has_event_rowset_id()) {
                    return Status::Aborted("Private event did not survive readback");
                }
                *receipt = std::move(found);
                return Status::OK();
            }
        }
        // Re-read the source and destination for the draft. Only the decoding of
        // identical private bytes can be shared with the just-checked prefix.
        RETURN_IF_ERROR(_build_staged_changelog_events(plan, pair, order.partition_id, order.version,
                                                       order.event_tso, &draft, &order, nullptr,
                                                       &header_image));
        if (!draft->identity || *draft->identity != observed || draft->source != source) {
            return Status::Aborted("Private event input changed during build");
        }
    }
}

struct TxnManager::InstalledSnapshot {
    // Nonzero only when journal authorization arrived before the first PUBLISH ack.
    int64_t through = 0;
    std::string prepared;
    TabletSharedPtr base;
    TabletSharedPtr child;
    TabletMetaPB owner;
    TabletMetaPB prefix;
    RowsetMetaPB input;
    RowsetSharedPtr existing;
    std::vector<RowsetSharedPtr> pinned;

    // The checkpoint may lag published rows, or already contain a newer
    // version. Pin only the live prefix. check_installed verifies its exact
    // contents against the checkpoint and the standalone keys before use.
    Status pin_prefix(const ChangelogPairPB& pair, int64_t version) {
        {
            std::shared_lock lock(child->get_header_lock(), std::try_to_lock);
            if (!lock || !child->is_used() ||
                child->tablet_state() != TabletState::TABLET_RUNNING ||
                !child->is_changelog_tablet() || !child->tablet_meta()->changelog_pair() ||
                !changelog_pair::same_preparation(*child->tablet_meta()->changelog_pair(), pair) ||
                !(child->tablet_uid() == prefix.tablet_uid())) {
                return Status::Aborted("Installed changelog destination changed or busy");
            }
            for (const auto& [range, row] : child->rowset_map()) {
                if (!row || range != row->version()) {
                    return Status::Aborted("Invalid live changelog version");
                }
                if (range.second < version) {
                    pinned.push_back(row);
                } else if (range.first <= version) {
                    if (range.first != version || range.second != version || existing) {
                        return Status::Aborted("Overlapping installed changelog event");
                    }
                    existing = row;
                }
            }
        }
        prefix.clear_rs_metas();
        for (const auto& row : pinned) {
            row->rowset_meta()->to_rowset_pb(prefix.add_rs_metas());
        }
        return Status::OK();
    }

    Status attach(int64_t version, const RowsetMetaPB& saved, RowsetSharedPtr event) const {
        if (!event) {
            const auto& id = saved.rowset_id_v2();
            if (id.size() != 48 || id.find_first_not_of("0123456789abcdef") != std::string::npos) {
                return Status::Aborted("Invalid recovered changelog rowset id");
            }
            auto manifest = std::make_shared<RowsetMeta>();
            if (!manifest->init_from_pb(saved) || manifest->rowset_id().to_string() != id) {
                return Status::Aborted("Unusable installed changelog manifest");
            }
            RETURN_IF_ERROR(child->create_rowset(manifest, &event));
        }
        if (!event ||
            event->rowset_meta()->get_rowset_pb().SerializeAsString() !=
                    saved.SerializeAsString() ||
            !event->check_rowset_segment()) {
            return Status::Aborted("Installed changelog event or files changed");
        }
        // Never hold a publication lock during disk access or segment checks.
        std::unique_lock publish(child->get_rowset_update_lock(), std::try_to_lock);
        if (!publish) {
            return Status::Aborted("Installed changelog publisher busy");
        }
        std::unique_lock lock(child->get_header_lock(), std::try_to_lock);
        if (!lock || !child->is_used() || !child->tablet_meta()->changelog_pair() ||
            !changelog_pair::same_preparation(*child->tablet_meta()->changelog_pair(),
                                              prefix.changelog_pair()) ||
            !(child->tablet_uid() == prefix.tablet_uid())) {
            return Status::Aborted("Installed changelog destination unavailable");
        }
        for (const auto& row : pinned) {
            if (child->get_rowset_by_version(row->version()) != row) {
                return Status::Aborted("Installed changelog prefix changed");
            }
        }
        const Version target(version, version);
        if (existing) {
            if (child->get_rowset_by_version(target) != existing || existing != event) {
                return Status::Aborted("Installed changelog event replaced");
            }
            return Status::OK();
        }
        for (const auto& [range, row] : child->rowset_map()) {
            if ((range.first <= version && range.second >= version) ||
                row->rowset_id() == event->rowset_id()) {
                return Status::Aborted("Installed changelog event already occupied");
            }
        }
        std::vector<RowsetSharedPtr> additions {event};
        std::vector<RowsetSharedPtr> removals;
        return child->modify_rowsets(additions, removals);
    }
};

Status TxnManager::install_published_changelog_events(const PStagedChangelogWrite& plan,
                                                      const ChangelogPairPB& pair,
                                                      TPartitionId partition_id, int64_t version,
                                                      int64_t commit_tso,
                                                      const InstalledSource& handoff,
                                                      PStagedEventReceipt* receipt) {
    if (!receipt) {
        return Status::InvalidArgument("Missing installed changelog receipt output");
    }
    receipt->Clear();
    const auto& owner = handoff.owner;
    const auto backend = BackendOptions::get_backend_id();
    if (!changelog_pair::valid(pair) || pair.phase() != ChangelogPairPB::PREPARED ||
        !changelog_pair::matches(pair, owner) || owner.phase() != ChangelogPairPB::PUBLISHED ||
        !owner.has_activation() || backend <= 0 || owner.activation().backend_id() != backend ||
        partition_id != owner.activation().partition_id() ||
        version <= owner.activation().committed() ||
        version == std::numeric_limits<int64_t>::max() || commit_tso <= 0 ||
        commit_tso == std::numeric_limits<int64_t>::max()) {
        return Status::InvalidArgument("Invalid published changelog handoff");
    }

    auto* manager = _engine.tablet_manager();
    RETURN_IF_ERROR(manager->register_transition_tablet(pair.base_tablet_id(), "late changelog"));
    Defer release_base([&] {
        manager->unregister_transition_tablet(pair.base_tablet_id(), "late changelog");
    });
    RETURN_IF_ERROR(
            manager->register_transition_tablet(pair.companion_tablet_id(), "late changelog"));
    Defer release_child([&] {
        manager->unregister_transition_tablet(pair.companion_tablet_id(), "late changelog");
    });
    InstalledSnapshot view;
    std::shared_ptr<const changelog_pair::StagedWriteSource> identity;
    RowsetSharedPtr source;
    RETURN_IF_ERROR(_inspect_staged_write(plan, pair, partition_id, version, commit_tso, &identity,
                                          &source, nullptr, nullptr, false, backend, &handoff,
                                          &view));
    RETURN_IF_ERROR(view.pin_prefix(pair, version));
    const auto path = static_cast<int64_t>(view.base->data_dir()->path_hash());
    auto* meta = view.base->data_dir()->get_meta();
    const changelog_pair::InstalledLookup lookup {*identity,  path,        backend,
                                                  view.owner, view.prefix, view.input};
    RowsetMetaPB saved;
    auto status = meta->read_installed_event(lookup, &saved);
    auto event = view.existing;
    std::unique_ptr<PendingChangelogEvents> draft;
    if (status.is<META_KEY_NOT_FOUND>()) {
        if (event) {
            return Status::Aborted("Live installed event has no durable receipt");
        }
        RETURN_IF_ERROR(build_staged_changelog_events(plan, pair, partition_id, version, commit_tso,
                                                      &draft, nullptr, &handoff));
        if (!draft->identity || *draft->identity != *identity || draft->source != source ||
            !draft->events || !draft->events->check_rowset_segment()) {
            return Status::Aborted("Installed event derivation changed");
        }
        event = draft->events;
        event->make_visible({version, version}, commit_tso);
        const auto key = fmt::format("{}{}_{}", HEADER_PREFIX, view.child->tablet_id(),
                                     view.child->schema_hash());
        auto append = changelog_pair::prepare_installed_append(
                pair, owner, *identity, path, backend, view.owner, key,
                view.prefix.SerializeAsString(), view.input, event->rowset_meta()->get_rowset_pb());
        if (!append) {
            return Status::Aborted("Installed event cannot extend this prefix");
        }
        TabletMetaPB encoded;
        if (!encoded.ParseFromString(append->next) || encoded.rs_metas_size() == 0) {
            return Status::InternalError("Invalid installed event encoding");
        }
        const auto& last = encoded.rs_metas(encoded.rs_metas_size() - 1);
        event->rowset_meta()->set_staged_event(last.staged_event());
        TEST_SYNC_POINT_RETURN_WITH_VALUE("TxnManager::late:before_save", Status::OK());
        if (view.through) {
            changelog_pair::ActivationPending::Groups pending;
            changelog_pair::PendingStagedSources staged;
            RETURN_IF_ERROR(try_get_pending_changelog_groups(view.base.get(), view.child.get(),
                                                               owner, &pending, &staged));
            if (!pending.empty() || !staged.rows.empty()) {
                return Status::Aborted("Pending writes during first changelog handoff");
            }
            const changelog_pair::FirstHandoff first {owner, plan, handoff.source, version,
                                                       commit_tso, view.through};
            status = meta->append_installed_event(*append, &first);
        } else {
            status = meta->append_installed_event(*append);
        }
        // After an ambiguous storage error we cannot discard files which
        // might already belong to a durable event. Retry from the slot.
        if (status.ok() || status.is<META_PUT_ERROR>()) {
            draft->events.reset();
        }
        RETURN_IF_ERROR(status);
        TEST_SYNC_POINT_RETURN_WITH_VALUE("TxnManager::late:after_save", Status::OK());
        RETURN_IF_ERROR(meta->read_installed_event(lookup, &saved));
    } else {
        RETURN_IF_ERROR(status);
    }
    {
        std::shared_lock lock(view.base->get_header_lock(), std::try_to_lock);
        if (!lock || !view.base->is_used() ||
            view.base->get_rowset_by_version({version, version}) != source ||
            !view.base->tablet_meta()->changelog_pair() ||
            view.base->tablet_meta()->changelog_pair()->SerializeAsString() !=
                    (view.through ? view.prepared : owner.SerializeAsString()) ||
            (view.through && view.base->tablet_meta()->changelog_tablet_id() != 0) ||
            BackendOptions::get_backend_id() != backend) {
            return Status::Aborted("Published changelog source changed before attachment");
        }
    }
    RETURN_IF_ERROR(view.attach(version, saved, event));
    *receipt = saved.staged_event();
    return Status::OK();
}

// Base-only history scans repeatedly inspect different rowsets against the same
// large private tablet header. Reuse only an immutable protobuf decode of those
// exact bytes. No transaction, placement, source, or authorization is cached.
// Only the history scan populates the slots. Private inspection may look
// up an exact match. The write path, replay and activation never populate them.
static std::shared_ptr<const TabletMetaPB> read_history_header(int64_t id, const std::string& bytes,
                                                               bool lookup_only = false) {
    struct Image {
        google::protobuf::Arena arena;
        TabletMetaPB* header = google::protobuf::Arena::CreateMessage<TabletMetaPB>(&arena);
        std::string encoded;
    };
    // Bound retained data per backend, independent of tablet and worker counts.
    // Hold the lock only to copy or exchange pointers. A busy slot is a miss.
    static std::mutex lock;
    static std::array<std::shared_ptr<const Image>, 2> images;
    std::shared_ptr<const Image> previous;
    {
        std::unique_lock guard(lock, std::try_to_lock);
        if (guard) {
            for (const auto& image : images) {
                if (image && image->header->tablet_id() == id) {
                    previous = image;
                    break;
                }
            }
        }
    }
    if (previous && previous->encoded == bytes) {
        return {previous, previous->header};
    }
    if (lookup_only) {
        return {};
    }
    auto image = std::make_shared<Image>();
    auto* header = image->header;
    if (!header->ParseFromString(bytes)) {
        return {};
    }
    constexpr size_t limit = 8 * 1024 * 1024;
    if (header->tablet_id() == id && header->has_changelog_pair() &&
        header->changelog_pair().phase() == ChangelogPairPB::PREPARED &&
        image->arena.SpaceAllocated() + header->SpaceUsedLong() + bytes.size() <= limit) {
        image->encoded = bytes;
        std::shared_ptr<const Image> replacement = image;
        std::unique_lock guard(lock, std::try_to_lock);
        if (guard) {
            auto& slot = images[0] && images[0]->header->tablet_id() == id ? images[0] : images[1];
            slot.swap(replacement);
            if (&slot == &images[1]) {
                images[0].swap(images[1]);
            }
        }
    }
    return {image, header};
}

// Reuse only a byte-for-byte match from the same private tablet. A possible
// duplicate may borrow the image; an append needs its own mutable copy. The
// locked read below still validates the exact bytes and the entire prefix.
static std::shared_ptr<const TabletMetaPB> private_history_header(
        int64_t id, int64_t version, std::string* bytes, TabletMetaPB* local,
        std::string* encoded, std::shared_ptr<const TabletMetaPB>* observed) {
    auto history = read_history_header(id, *bytes, true);
    if (!history) {
        return {};
    }
    if (history->rs_metas_size() > 0 &&
        history->rs_metas(history->rs_metas_size() - 1).end_version() >= version) {
        *observed = history;
    } else {
        local->CopyFrom(*history);
    }
    *encoded = std::move(*bytes);
    return history;
}

Status TxnManager::_inspect_staged_write(
        const PStagedChangelogWrite& plan, const ChangelogPairPB& pair, TPartitionId partition_id,
        int64_t version, int64_t commit_tso,
        std::shared_ptr<const changelog_pair::StagedWriteSource>* result, RowsetSharedPtr* pinned,
        PendingChangelogEvents* draft, const StagedCommitOrder* order, bool verify_pending_lsns,
        int64_t inspection_backend, const InstalledSource* handoff, InstalledSnapshot* installed,
        std::string* pending_manifest, PrivateHeader* private_header) {
    result->reset();
    if (private_header && (!order || !pinned || handoff || installed || pending_manifest)) {
        return Status::InvalidArgument("Unexpected private changelog header");
    }
    const auto txn_id = plan.write_txn_id();
    if (txn_id <= 0 || partition_id <= 0 || !changelog_pair::valid(pair) ||
        pair.phase() != ChangelogPairPB::PREPARED || pair.job_id() != plan.job_id() ||
        pair.period_id() != plan.target_period_id()) {
        return Status::Aborted("Invalid staged changelog source for transaction {}", txn_id);
    }

    auto base = _engine.tablet_manager()->get_tablet(pair.base_tablet_id());
    auto companion = _engine.tablet_manager()->get_tablet(pair.companion_tablet_id());
    if (!base || !companion || !base->is_used() || !companion->is_used() ||
        base->data_dir() != companion->data_dir() || !base->data_dir() ||
        static_cast<int64_t>(base->data_dir()->path_hash()) != pair.path_hash()) {
        return Status::Aborted("Missing or relocated staged changelog tablets");
    }
    auto* meta = base->data_dir()->get_meta();
    if (!meta) {
        return Status::Aborted("Staged changelog metadata unavailable");
    }
    const auto uid = base->tablet_uid();
    const auto companion_uid = companion->tablet_uid();
    const auto schema_hash = base->schema_hash();
    PUniqueId load_id;
    RowsetId rowset_id;
    RowsetSharedPtr visible;
    // Pending writers, native commits and installed handoffs stay single-shot.
    const bool prepared_history = !handoff && (commit_tso == -1 || order != nullptr);
    if (pinned) {
        auto lock = changelog_pair::try_source_header(base->get_header_lock(), prepared_history);
        if (!lock) {
            return Status::Aborted("Busy base header for staged changelog");
        }
        visible = base->get_rowset_by_version(Version(version, version));
        if (!visible) {
            return Status::Aborted("No single active rowset for staged changelog version {}", version);
        }
        rowset_id = visible->rowset_id();
        load_id = visible->load_id();
    }
    std::shared_ptr<const TabletTxnInfo> registration;
    auto check_pending = [&]() -> Status {
        std::shared_lock lock(_get_txn_map_lock(txn_id), std::try_to_lock);
        if (!lock) {
            return Status::Aborted("Busy transaction map for staged changelog");
        }
        auto& txns = _get_txn_tablet_map(txn_id);
        const auto txn = txns.find({partition_id, txn_id});
        if (txn == txns.end()) {
            return Status::Aborted("Missing staged changelog transaction {}", txn_id);
        }
        const auto entry = txn->second.find(TabletInfo(pair.base_tablet_id(), uid));
        if (entry == txn->second.end() || !entry->second) {
            return Status::Aborted("Missing staged changelog source replica");
        }
        const auto& info = *entry->second;
        // PREPARED entries have no rowset and can be aborted under a shared map lock.
        if (!info.rowset || info.state != TxnState::COMMITTED || info.attach_changelog.rowset ||
            info.attach_changelog.tablet || info.ingest ||
            (info.partial_update_info && info.partial_update_info->is_partial_update())) {
            return Status::Aborted("No eligible committed full-row write for transaction {}",
                                   txn_id);
        }
        if (verify_pending_lsns) {
            const auto& staged = info.pending_staged;
            if (registration &&
                (registration != entry->second || rowset_id != info.rowset->rowset_id() ||
                 !changelog_pair::same_id(load_id, info.load_id))) {
                return Status::Aborted("Pending staged write changed during inspection");
            }
            if (!staged || staged->rowset != info.rowset || staged->job_id != plan.job_id() ||
                staged->publishing.load()) {
                return Status::Aborted("Missing or publishing staged rowset");
            }
            if (registration) {
                return Status::OK();
            }
            registration = entry->second;
        }
        load_id = info.load_id;
        rowset_id = info.rowset->rowset_id();
        return Status::OK();
    };
    if (!pinned) {
        RETURN_IF_ERROR(check_pending());
    }

    // No tablet or transaction lock is held during disk I/O, decoding or UID resolution.
    std::vector<std::string> keys {
            fmt::format("{}{}_{}", HEADER_PREFIX, pair.base_tablet_id(), schema_hash),
            fmt::format("{}{}_{}", HEADER_PREFIX, pair.companion_tablet_id(), pair.schema_hash()),
            fmt::format("{}{}_{}", ROWSET_PREFIX, uid.to_string(), rowset_id.to_string())};
    std::vector<std::string> values;
    // A full-row registration can race installation of the in-memory partial-update info.
    // Check the durable marker at the same sequence number as the pending rowset.
    auto partial = fmt::format("{}{}_{}_{}", PARTIAL_UPDATE_INFO_PREFIX, pair.base_tablet_id(),
                               partition_id, txn_id);
    meta_snapshot::OptionalEntry preparation {
            changelog_pair::preparation_slot(pair.base_tablet_id(), uid.to_proto()), std::nullopt};
    meta_snapshot::OptionalEntry decision;
    // The synced decision can precede the folded header. An ordinary private
    // build or retry must not fall back to PREPARED in that interval.
    if (pinned) {
        decision.key = changelog_pair::activation_key(pair, uid.to_proto());
    }
    RETURN_IF_ERROR(meta->get_snapshot(ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX, keys, partial,
                                       &values, pinned != nullptr, pinned ? &decision : nullptr,
                                       &preparation));
    // Re-read every key at one snapshot. Only the private destination can use
    // an exact immutable decode. The source and rowset are always local.
    google::protobuf::Arena arena;
    TabletMetaPB owner;
    TabletMetaPB prefix;
    auto& source = installed ? owner : *google::protobuf::Arena::CreateMessage<TabletMetaPB>(&arena);
    if (values.size() < 2 || !source.ParseFromString(values[0])) {
        return Status::Aborted("Unreadable staged changelog headers");
    }
    auto& local = private_header ? private_header->decoded
                                 : installed ? prefix
                                             : *google::protobuf::Arena::CreateMessage<TabletMetaPB>(&arena);
    std::shared_ptr<const TabletMetaPB> history;
    if (pinned && commit_tso == -1 && !order && !private_header && !draft && !installed &&
        !handoff && !pending_manifest && !verify_pending_lsns && values[1].size() >= 64 * 1024 &&
        values[1].size() <= 2 * 1024 * 1024) {
        history = read_history_header(pair.companion_tablet_id(), values[1]);
        if (!history) {
            return Status::Aborted("Unreadable staged changelog headers");
        }
    } else if (private_header && !draft && pinned && order && !handoff && !installed &&
               !pending_manifest && !verify_pending_lsns && values[1].size() >= 64 * 1024 &&
               values[1].size() <= 2 * 1024 * 1024) {
        history = private_history_header(pair.companion_tablet_id(), version, &values[1], &local,
                                         &private_header->encoded, &private_header->observed);
    }
    if (!history && !(private_header ? decode_staged_header(std::move(values[1]), &local,
                                                             &private_header->encoded)
                                      : local.ParseFromString(values[1]))) {
        return Status::Aborted("Unreadable staged changelog headers");
    }
    const auto& destination = history ? *history : local;
    RowsetMetaPB rows;
    if (!changelog_pair::project_inspection_preparation(preparation.value, pair, &source)) {
        return Status::Aborted("Conflicting staged changelog preparation");
    }
    if (pinned && !changelog_pair::project_inspection_owner(decision.value, pair, &source)) {
        return Status::Aborted("Conflicting staged changelog activation decision");
    }
    const bool decoded = pinned ? changelog_pair::StagedWriteSource::visible_rows(
                                         source, values, version, rowset_id.to_string(), &rows)
                                : values.size() == 3 && rows.ParseFromString(values[2]);
    if (!decoded ||
        !(uid == source.tablet_uid()) || !(companion_uid == destination.tablet_uid()) ||
        source.schema_hash() != schema_hash || rows.rowset_id_v2() != rowset_id.to_string() ||
        !load_id.IsInitialized() || rows.load_id().hi() != load_id.hi() ||
        rows.load_id().lo() != load_id.lo() || !rows.has_tablet_schema() ||
        !destination.has_schema() ||
        rows.tablet_schema().schema_version() != plan.schema_version()) {
        return Status::Aborted("Staged changelog disk source changed for transaction {}", txn_id);
    }
    using Source = changelog_pair::StagedWriteSource;
    const auto path = static_cast<int64_t>(base->data_dir()->path_hash());
    std::optional<Source> observed;
    if (!pinned) {
        observed = Source::capture(plan, pair, partition_id, path, source, destination, rows);
    } else if (order) {
        observed = Source::capture_ordered(plan, pair, partition_id, path, source, destination,
                                           rows, version, order->prefix, order->lower_bound,
                                           commit_tso);
    } else if (commit_tso == -1) {
        observed = Source::capture_base_only(plan, pair, partition_id, path, source, destination,
                                             rows, version);
    } else {
        // A published owner permits observation or a detached draft bound to
        // that exact decision. The private installer still uses capture_ordered.
        if (source.changelog_pair().phase() == ChangelogPairPB::PUBLISHED &&
            ((draft && !handoff) || inspection_backend <= 0 ||
             source.changelog_pair().activation().backend_id() != inspection_backend)) {
            return Status::Aborted("No matching backend for installed changelog inspection");
        }
        observed = Source::capture_visible(plan, pair, partition_id, path, source, destination,
                                           rows, version, commit_tso);
    }
    const bool opening = handoff && handoff->confirmed_dispatch && pinned && !order &&
                         inspection_backend > 0 && !decision.value && commit_tso > 0 &&
                         source.changelog_pair().phase() == ChangelogPairPB::PREPARED &&
                         !source.changelog_pair().has_activation() && !source.changelog_tablet_id() &&
                         handoff->owner.has_activation() &&
                         handoff->owner.activation().backend_id() == inspection_backend &&
                         version > handoff->owner.activation().committed() &&
                         handoff->owner.activation().committed() >= 0 &&
                         version - handoff->owner.activation().committed() <= 2;
    if (handoff &&
        (!observed || *observed != handoff->source ||
         (!opening && handoff->owner.SerializeAsString() !=
                              source.changelog_pair().SerializeAsString()))) {
        return Status::Aborted("Installed changelog source or decision changed");
    }
    if (!observed) {
        return Status::Aborted("Unverified staged changelog source for transaction {}", txn_id);
    }
    auto input = std::make_shared<TabletSchema>();
    auto output = std::make_shared<TabletSchema>();
    input->init_from_pb(rows.tablet_schema());
    output->init_from_pb(destination.schema());
    std::shared_ptr<const changelog::ResolvedChangelogLayout> layout;
    RETURN_IF_ERROR(changelog::resolve_layout(input, output, plan.mapping(), &layout));
    if (registration) {
        // Open the files from the same COMMITTED snapshot, without blocking publish.
        const auto& staged = *registration->pending_staged;
        auto snapshot = std::make_shared<RowsetMeta>();
        const auto& tablet_path = staged.rowset->tablet_path();
        if (tablet_path != base->tablet_path() || rows.has_resource_id() ||
            rows.segment_ids_size() != 0 || rows.has_start_version() || rows.has_end_version() ||
            rows.num_segments() != staged.num_segments || rows.num_rows() != staged.num_rows ||
            (rows.segments_file_size_size() != 0 &&
             rows.segments_file_size_size() != rows.num_segments()) ||
            !snapshot->init_from_pb(rows) || snapshot->rowset_id() != rowset_id) {
            return Status::Aborted("Pending staged rowset manifest changed");
        }
        RowsetSharedPtr detached;
        RETURN_IF_ERROR(RowsetFactory::create_rowset(input, tablet_path, snapshot, &detached));
        RETURN_IF_ERROR(verify_staged_segments(detached, rows, plan.job_id()));
        TEST_SYNC_POINT("TxnManager::inspect_staged_write:before_recheck");
        if (!base->is_used() || !companion->is_used()) {
            return Status::Aborted("Pending staged tablets changed during inspection");
        }
        RETURN_IF_ERROR(check_pending());
    }
    // Pre-cut base-only history need not carry LSNs. A claimed empty bucket
    // must still agree with the pinned source, including after checkpoint.
    if (pinned && (commit_tso > 0 || rows.empty() || visible->empty() ||
                   rows.num_segments() <= 0 || visible->num_segments() == 0 ||
                   rows.num_rows() <= 0 || visible->num_rows() == 0)) {
        RETURN_IF_ERROR(verify_staged_segments(visible, rows, plan.job_id()));
        if (draft) {
            // Building files must not change either tablet or its visible interval.
            std::shared_lock migration(companion->get_migration_lock(), std::try_to_lock);
            if (!migration || !companion->is_used() ||
                companion->data_dir()->reach_capacity_limit(visible->data_disk_size())) {
                return Status::Aborted("Staged destination is unavailable or full");
            }
            RETURN_IF_ERROR(build_private_events(plan, base, companion, visible, layout, draft));
            // A later installer must recheck the same identities and version
            // under the destination header lock before publishing any event.
            std::shared_lock header(companion->get_header_lock(), std::try_to_lock);
            if (!header || !companion->tablet_meta()->changelog_pair() ||
                companion->tablet_meta()->changelog_pair()->phase() != ChangelogPairPB::PREPARED ||
                !changelog_pair::matches(*companion->tablet_meta()->changelog_pair(), pair)) {
                return Status::Aborted("Staged destination changed during derivation");
            }
        }
    }
    if (pinned) {
        // The disk read can race with compaction. Do not hand a stale source to
        // the derivation worker, even when the standalone metadata is still present.
        auto lock = changelog_pair::try_source_header(base->get_header_lock(), prepared_history);
        if (!lock || !base->is_used() || !companion->is_used() ||
            visible != base->get_rowset_by_version(Version(version, version))) {
            return Status::Aborted("Staged changelog source changed during inspection");
        }
        // A synced decision alone does not establish that the live owner has switched.
        const auto& live = base->tablet_meta()->changelog_pair();
        if (!live || live->SerializeAsString() != source.changelog_pair().SerializeAsString() ||
            base->tablet_meta()->changelog_tablet_id() != source.changelog_tablet_id() ||
            (handoff && BackendOptions::get_backend_id() != inspection_backend)) {
            return Status::Aborted("Staged owner changed during inspection");
        }
        if (opening && installed) {
            installed->through = base->max_version_unlocked();
            if (installed->through < version) {
                return Status::Aborted("First changelog handoff exceeds visible source");
            }
        }
        *pinned = std::move(visible);
    }
    if (opening) {
        // The live header above must still be PREPARED. Project the FE decision
        // only on this detached copy, then independently check both identities.
        if (installed) {
            installed->prepared = source.changelog_pair().SerializeAsString();
        }
        if (!changelog_pair::project_inspection_owner(handoff->owner.SerializeAsString(), pair,
                                                       &source)) {
            return Status::Aborted("Incompatible first changelog handoff");
        }
        auto verified = Source::capture_visible(plan, pair, partition_id, path, source,
                                                destination, rows, version, commit_tso);
        if (!verified || *verified != *observed) {
            return Status::Aborted("First changelog handoff changed source");
        }
    }
    if (pending_manifest) {
        if (!registration || pinned || !rows.SerializeToString(pending_manifest)) {
            return Status::Aborted("Missing verified staged manifest");
        }
    }
    if (installed) {
        installed->base = std::move(base);
        installed->child = std::move(companion);
        installed->owner = std::move(source);
        installed->prefix = std::move(local);
        installed->input = std::move(rows);
    }
    *result = std::make_shared<const changelog_pair::StagedWriteSource>(std::move(*observed));
    return Status::OK();
}

// remove a txn from txn manager
Status TxnManager::publish_txn(OlapMeta* meta, TPartitionId partition_id,
                               TTransactionId transaction_id, TTabletId tablet_id,
                               TabletUid tablet_uid, const Version& version,
                               TabletPublishStatistics* stats,
                               std::shared_ptr<TabletTxnInfo>& extend_tablet_txn_info,
                               const int64_t commit_tso,
                               std::shared_ptr<const PChangelogWriteColumnMappings> column_mappings,
                               const PStagedPendingPublish* staged_publish) {
    auto tablet = _engine.tablet_manager()->get_tablet(tablet_id);
    if (tablet == nullptr) {
        return Status::OK();
    }
    DCHECK(stats != nullptr);

    pair<int64_t, int64_t> key(partition_id, transaction_id);
    TabletInfo tablet_info(tablet_id, tablet_uid);
    RowsetSharedPtr rowset;
    std::shared_ptr<TabletTxnInfo> tablet_txn_info;
    int64_t t1 = MonotonicMicros();
    /// Step 1: get rowset, tablet_txn_info by key
    {
        std::shared_lock txn_rlock(_get_txn_lock(transaction_id));
        std::shared_lock txn_map_rlock(_get_txn_map_lock(transaction_id));
        stats->lock_wait_time_us += MonotonicMicros() - t1;

        txn_tablet_map_t& txn_tablet_map = _get_txn_tablet_map(transaction_id);
        if (auto it = txn_tablet_map.find(key); it != txn_tablet_map.end()) {
            auto& tablet_map = it->second;
            if (auto txn_info_iter = tablet_map.find(tablet_info);
                txn_info_iter != tablet_map.end()) {
                // found load for txn,tablet
                // case 1: user commit rowset, then the load id must be equal
                tablet_txn_info = txn_info_iter->second;
                extend_tablet_txn_info = tablet_txn_info;
                rowset = tablet_txn_info->rowset;
            }
        }
    }
    if (rowset == nullptr) {
        return Status::Error<TRANSACTION_NOT_EXIST>(
                "publish txn failed, rowset not found. partition_id={}, transaction_id={}, "
                "tablet={}, commit_tso={}",
                partition_id, transaction_id, tablet_info.to_string(), commit_tso);
    }
    const auto& attached_changelog = tablet_txn_info->attach_changelog.rowset;
    if (!rowset->rowset_meta()->changelog_group() && attached_changelog &&
        attached_changelog->rowset_meta()->changelog_group()) {
        return Status::Aborted("Missing changelog group on base rowset");
    }
    const auto* group = rowset->rowset_meta()->changelog_group();
    const bool record_publish = group && group->prepared().job_id() == group->prepared().period_id();
    if (group) {
        if (!attached_changelog || !attached_changelog->rowset_meta()->changelog_group() ||
            !tablet_txn_info->attach_changelog.tablet ||
            group->txn_id() != transaction_id || group->partition_id() != partition_id ||
            group->prepared().base_tablet_id() != tablet_id ||
            group->prepared().companion_tablet_id() != attached_changelog->rowset_meta()->tablet_id() ||
            !(tablet_uid == group->base_uid()) ||
            !(attached_changelog->rowset_meta()->tablet_uid() == group->companion_uid()) ||
            !(tablet_txn_info->attach_changelog.tablet->tablet_uid() == group->companion_uid()) ||
            group->base_rowset() != rowset->rowset_id().to_string() ||
            group->companion_rowset() != attached_changelog->rowset_id().to_string() ||
            group->SerializeAsString() !=
                    attached_changelog->rowset_meta()->changelog_group()->SerializeAsString()) {
            return Status::Aborted("Changelog group changed before transaction publish");
        }
        if (record_publish) {
            const auto& writer_mapping = tablet_txn_info->attach_changelog.column_mappings;
            auto consistent_retry = [&](const RowsetSharedPtr& rows) {
                const auto& m = rows->rowset_meta();
                return m->rowset_state() == COMMITTED ||
                       (m->rowset_state() == VISIBLE && m->start_version() == version.first &&
                        m->end_version() == version.second && m->has_commit_tso() &&
                        m->commit_tso().start_tso() == commit_tso &&
                        m->commit_tso().end_tso() == commit_tso);
            };
            if (version.first != version.second ||
                !changelog_pair::visible_detail::valid_version(group->prepared(), version.first,
                                                               commit_tso) ||
                !consistent_retry(rowset) || !consistent_retry(attached_changelog) ||
                !column_mappings ||
                (writer_mapping && writer_mapping->SerializeAsString() !=
                                           column_mappings->SerializeAsString())) {
                return Status::Aborted("Inconsistent grouped changelog publish request");
            }
        }
    }
    std::shared_ptr<const changelog::ResolvedChangelogLayout> changelog_layout;
    if (attached_changelog != nullptr) {
        // Recovery has the rowsets but no in-memory writer. The transaction's FE
        // snapshot must arrive with publish, before either rowset becomes visible.
        if (column_mappings == nullptr) {
            return Status::InvalidArgument("publish txn {} tablet {} misses changelog mappings",
                                           transaction_id, tablet_id);
        }
        RETURN_IF_ERROR(changelog::resolve_layout(rowset->tablet_schema(),
                                                  attached_changelog->tablet_schema(),
                                                  *column_mappings, &changelog_layout));
    }
    const bool requires_commit_tso = rowset->tablet_schema()->is_tso_enabled() ||
                                     (attached_changelog != nullptr &&
                                      attached_changelog->tablet_schema()->is_tso_enabled());
    // A published TSO-enabled rowset must not retain the pre-publish -1 sentinel. For example,
    // publishing version [12-12] without a commit TSO would make COMMIT_TSO_COL unreadable after
    // the rowset becomes visible.
    if (requires_commit_tso && commit_tso < 0) {
        return Status::InvalidArgument(
                "publishing TSO-enabled rowset requires a valid commit tso, tablet={}, rowset={}, "
                "version={}, commit_tso={}",
                tablet_id, rowset->rowset_id().to_string(), version.to_string(), commit_tso);
    }
    DBUG_EXECUTE_IF("TxnManager.publish_txn.random_failed_before_save_rs_meta", {
        if (rand() % 100 < (100 * dp->param("percent", 0.5))) {
            LOG_WARNING("TxnManager.publish_txn.random_failed_before_save_rs_meta")
                    .tag("txn_id", transaction_id)
                    .tag("tablet_id", tablet_id);
            return Status::InternalError("debug publish txn before save rs meta random failed");
        }
    });
    DBUG_EXECUTE_IF("TxnManager.publish_txn.wait_before_save_rs_meta", {
        if (auto wait = dp->param<int>("duration", 0); wait > 0) {
            LOG_WARNING("TxnManager.publish_txn.wait_before_save_rs_meta")
                    .tag("txn_id", transaction_id)
                    .tag("tablet_id", tablet_id)
                    .tag("wait ms", wait);
            std::this_thread::sleep_for(std::chrono::milliseconds(wait));
        }
    });

    /// Step 2: make rowset visible
    // save meta need access disk, it maybe very slow, so that it is not in global txn lock
    // it is under a single txn lock
    // TODO(ygl): rowset is already set version here, memory is changed, if save failed
    // it maybe a fatal error
    // A failed publish can leave VISIBLE memory over COMMITTED disk. Never
    // re-enable the old registration as evidence, including on retry.
    if (const auto& pending = tablet_txn_info->pending_changelog) {
        pending->publishing.store(true);
    }
    if (const auto& staged = tablet_txn_info->pending_staged) {
        staged->publishing.store(true);
    }
    rowset->make_visible(version, commit_tso);
    // Only the original full base write may carry a private timestamp. A
    // stale report must not delay the base publish or change its public TSO.
    if (staged_publish && commit_tso == -1 && !attached_changelog && !column_mappings &&
        !tablet_txn_info->attach_changelog.tablet && !tablet_txn_info->ingest &&
        tablet_txn_info->state == TxnState::COMMITTED &&
        (!tablet_txn_info->partial_update_info ||
         !tablet_txn_info->partial_update_info->is_partial_update()) &&
        staged_publish->partition_id() == partition_id &&
        staged_publish->plan().write_txn_id() == transaction_id &&
        rowset->rowset_meta()->tablet_id() == tablet_id &&
        rowset->rowset_meta()->tablet_uid() == tablet_uid &&
        changelog_pair::same_id(rowset->rowset_meta()->load_id(), tablet_txn_info->load_id)) {
        rowset->rowset_meta()->stamp_staged_publish(*staged_publish);
    }

    // Make the attached changelog rowset visible together.
    if (attached_changelog != nullptr) {
        attached_changelog->make_visible(version, commit_tso);
    }

    DBUG_EXECUTE_IF("TxnManager.publish_txn.random_failed_after_save_rs_meta", {
        if (rand() % 100 < (100 * dp->param("percent", 0.5))) {
            LOG_WARNING("TxnManager.publish_txn.random_failed_after_save_rs_meta")
                    .tag("txn_id", transaction_id)
                    .tag("tablet_id", tablet_id);
            return Status::InternalError("debug publish txn after save rs meta random failed");
        }
    });
    DBUG_EXECUTE_IF("TxnManager.publish_txn.wait_after_save_rs_meta", {
        if (auto wait = dp->param<int>("duration", 0); wait > 0) {
            LOG_WARNING("TxnManager.publish_txn.wait_after_save_rs_meta")
                    .tag("txn_id", transaction_id)
                    .tag("tablet_id", tablet_id)
                    .tag("wait ms", wait);
            std::this_thread::sleep_for(std::chrono::milliseconds(wait));
        }
    });
    // update delete_bitmap
    if (tablet_txn_info->unique_key_merge_on_write) {
        int64_t t2 = MonotonicMicros();
        if (rowset->num_segments() > 1 &&
            !tablet_txn_info->delete_bitmap->has_calculated_for_multi_segments(
                    rowset->rowset_id())) {
            // delete bitmap is empty, should re-calculate delete bitmaps between segments
            std::vector<segment_v2::SegmentSharedPtr> segments;
            RETURN_IF_ERROR(std::static_pointer_cast<BetaRowset>(rowset)->load_segments(&segments));
            RETURN_IF_ERROR(tablet->calc_delete_bitmap_between_segments(
                    rowset->tablet_schema(), rowset->rowset_id(), segments,
                    tablet_txn_info->delete_bitmap));
        }

        RETURN_IF_ERROR(Tablet::update_delete_bitmap(tablet, tablet_txn_info.get(), transaction_id,
                                                     0, nullptr, changelog_layout));
        int64_t t3 = MonotonicMicros();
        stats->calc_delete_bitmap_time_us = t3 - t2;
        RETURN_IF_ERROR(TabletMetaManager::save_delete_bitmap(
                tablet->data_dir(), tablet->tablet_id(), tablet_txn_info->delete_bitmap,
                version.second));
        if (tablet_txn_info->attach_changelog.rowset != nullptr) {
            DCHECK(tablet_txn_info->attach_changelog.tablet != nullptr);
            if (tablet_txn_info->attach_changelog.delete_bitmap != nullptr) {
                auto changelog_tablet =
                        std::static_pointer_cast<Tablet>(tablet_txn_info->attach_changelog.tablet);
                changelog_tablet->merge_delete_bitmap(
                        *tablet_txn_info->attach_changelog.delete_bitmap);
                RETURN_IF_ERROR(TabletMetaManager::save_delete_bitmap(
                        changelog_tablet->data_dir(), changelog_tablet->tablet_id(),
                        tablet_txn_info->attach_changelog.delete_bitmap, version.second));
            }
        }
        stats->save_meta_time_us = MonotonicMicros() - t3;
    }

    /// Step 3:  add to binlog
    std::optional<BinlogFormatPB> binlog_format;
    if (tablet->enable_ccr_binlog()) {
        binlog_format = BinlogFormatPB::STATEMENT_AND_SNAPSHOT;
        auto status = rowset->add_to_binlog();
        if (!status.ok()) {
            return Status::Error<ROWSET_ADD_TO_BINLOG_FAILED>(
                    "add rowset to binlog failed. when publish txn rowset_id: {}, tablet id: {}, "
                    "txn id: {}, status: {}",
                    rowset->rowset_id().to_string(), tablet_id, transaction_id,
                    status.to_string_no_stack());
        }
    }

    std::optional<RowsetMetaPB> attach_changelog_rowset_meta;
    if (tablet_txn_info->attach_changelog.rowset != nullptr) {
        attach_changelog_rowset_meta =
                tablet_txn_info->attach_changelog.rowset->rowset_meta()->get_rowset_pb();
        binlog_format = BinlogFormatPB::CHANGELOG;
    }

    /// Step 4: save meta
    int64_t t5 = MonotonicMicros();
    Status status;
    if (record_publish) {
        // Persist exactly the transaction snapshot resolved above, including on recovery.
        PendingPublishInfoPB info;
        info.set_partition_id(partition_id);
        info.set_transaction_id(transaction_id);
        info.set_commit_tso(commit_tso);
        *info.mutable_changelog_column_mappings() = *column_mappings;
        status = changelog_pair::save_visible_publish(meta, rowset->rowset_meta()->get_rowset_pb(),
                                                     *attach_changelog_rowset_meta, info);
    } else {
        status = RowsetMetaManager::save(meta, tablet_uid, rowset->rowset_id(),
                                         rowset->rowset_meta()->get_rowset_pb(), binlog_format,
                                         attach_changelog_rowset_meta);
    }
    stats->save_meta_time_us += MonotonicMicros() - t5;
    if (!status.ok()) {
        status.append(fmt::format(", txn id: {}", transaction_id));
        return status;
    }

    if (tablet_txn_info->unique_key_merge_on_write && tablet_txn_info->partial_update_info &&
        tablet_txn_info->partial_update_info->is_partial_update()) {
        status = RowsetMetaManager::remove_partial_update_info(meta, tablet_id, partition_id,
                                                               transaction_id);
        if (!status) {
            // discard the error status and print the warning log
            LOG_WARNING(
                    "fail to remove partial update info from RocksDB. txn_id={}, rowset_id={}, "
                    "tablet_id={}, tablet_uid={}",
                    transaction_id, rowset->rowset_id().to_string(), tablet_id,
                    tablet_uid.to_string());
        }
    }

    // TODO(Drogon): remove these test codes
    if (tablet->enable_ccr_binlog()) {
        auto version_str = fmt::format("{}", version.first);
        VLOG_DEBUG << fmt::format("tabletid: {}, version: {}, binlog filepath: {}", tablet_id,
                                  version_str, tablet->get_binlog_filepath(version_str));
    }

    /// Step 5: remove tablet_info from tnx_tablet_map
    // txn_tablet_map[key] empty, remove key from txn_tablet_map
    int64_t t6 = MonotonicMicros();
    std::lock_guard<std::shared_mutex> txn_lock(_get_txn_lock(transaction_id));
    std::lock_guard<std::shared_mutex> wrlock(_get_txn_map_lock(transaction_id));
    stats->lock_wait_time_us += MonotonicMicros() - t6;
    _remove_txn_tablet_info_unlocked(partition_id, transaction_id, tablet_id, tablet_uid, txn_lock,
                                     wrlock);
    VLOG_NOTICE << "publish txn successfully."
                << " partition_id: " << key.first << ", txn_id: " << key.second
                << ", tablet_id: " << tablet_info.tablet_id << ", rowsetid: " << rowset->rowset_id()
                << ", version: " << version.first << "," << version.second;
    return status;
}

void TxnManager::_remove_txn_tablet_info_unlocked(TPartitionId partition_id,
                                                  TTransactionId transaction_id,
                                                  TTabletId tablet_id, TabletUid tablet_uid,
                                                  std::lock_guard<std::shared_mutex>& txn_lock,
                                                  std::lock_guard<std::shared_mutex>& wrlock) {
    std::pair<int64_t, int64_t> key {partition_id, transaction_id};
    TabletInfo tablet_info {tablet_id, tablet_uid};
    txn_tablet_map_t& txn_tablet_map = _get_txn_tablet_map(transaction_id);
    if (auto it = txn_tablet_map.find(key); it != txn_tablet_map.end()) {
        it->second.erase(tablet_info);
        if (it->second.empty()) {
            txn_tablet_map.erase(it);
            g_tablet_txn_info_txn_partitions_count << -1;
            _clear_txn_partition_map_unlocked(transaction_id, partition_id);
        }
    }
}

void TxnManager::remove_txn_tablet_info(TPartitionId partition_id, TTransactionId transaction_id,
                                        TTabletId tablet_id, TabletUid tablet_uid) {
    std::lock_guard<std::shared_mutex> txn_lock(_get_txn_lock(transaction_id));
    std::lock_guard<std::shared_mutex> wrlock(_get_txn_map_lock(transaction_id));
    _remove_txn_tablet_info_unlocked(partition_id, transaction_id, tablet_id, tablet_uid, txn_lock,
                                     wrlock);
}

// txn could be rollbacked if it does not have related rowset
// if the txn has related rowset then could not rollback it, because it
// may be committed in another thread and our current thread meets errors when writing to data file
// BE has to wait for fe call clear txn api
Status TxnManager::rollback_txn(TPartitionId partition_id, TTransactionId transaction_id,
                                TTabletId tablet_id, TabletUid tablet_uid) {
    pair<int64_t, int64_t> key(partition_id, transaction_id);
    TabletInfo tablet_info(tablet_id, tablet_uid);

    std::lock_guard<std::shared_mutex> wrlock(_get_txn_map_lock(transaction_id));
    txn_tablet_map_t& txn_tablet_map = _get_txn_tablet_map(transaction_id);

    auto it = txn_tablet_map.find(key);
    if (it == txn_tablet_map.end()) {
        return Status::OK();
    }

    auto& tablet_txn_info_map = it->second;
    if (auto load_itr = tablet_txn_info_map.find(tablet_info);
        load_itr != tablet_txn_info_map.end()) {
        // found load for txn,tablet
        // case 1: user commit rowset, then the load id must be equal
        const auto& load_info = load_itr->second;
        if (load_info->rowset != nullptr) {
            return Status::Error<TRANSACTION_ALREADY_COMMITTED>(
                    "if rowset is not null, it means other thread may commit the rowset should "
                    "not delete txn any more");
        }
    }

    tablet_txn_info_map.erase(tablet_info);
    LOG(INFO) << "rollback transaction from engine successfully."
              << " partition_id: " << key.first << ", transaction_id: " << key.second
              << ", tablet: " << tablet_info.to_string();
    if (tablet_txn_info_map.empty()) {
        txn_tablet_map.erase(it);
        g_tablet_txn_info_txn_partitions_count << -1;
        _clear_txn_partition_map_unlocked(transaction_id, partition_id);
    }
    return Status::OK();
}

// fe call this api to clear unused rowsets in be
// could not delete the rowset if it already has a valid version
Status TxnManager::delete_txn(OlapMeta* meta, TPartitionId partition_id,
                              TTransactionId transaction_id, TTabletId tablet_id,
                              TabletUid tablet_uid) {
    pair<int64_t, int64_t> key(partition_id, transaction_id);
    TabletInfo tablet_info(tablet_id, tablet_uid);
    std::lock_guard<std::shared_mutex> txn_wrlock(_get_txn_map_lock(transaction_id));
    txn_tablet_map_t& txn_tablet_map = _get_txn_tablet_map(transaction_id);
    auto it = txn_tablet_map.find(key);
    if (it == txn_tablet_map.end()) {
        return Status::Error<TRANSACTION_NOT_EXIST>("key not founded from txn_tablet_map");
    }
    Status st = Status::OK();
    auto load_itr = it->second.find(tablet_info);
    if (load_itr != it->second.end()) {
        // found load for txn,tablet
        // case 1: user commit rowset, then the load id must be equal
        auto& load_info = load_itr->second;
        auto& rowset = load_info->rowset;
        if (rowset != nullptr && meta != nullptr) {
            if (!rowset->is_pending()) {
                st = Status::Error<TRANSACTION_ALREADY_COMMITTED>(
                        "could not delete transaction from engine, just remove it from memory not "
                        "delete from disk, because related rowset already published. partition_id: "
                        "{}, transaction_id: {}, tablet: {}, rowset id: {}, version: {}, state: {}",
                        key.first, key.second, tablet_info.to_string(),
                        rowset->rowset_id().to_string(), rowset->version().to_string(),
                        RowsetStatePB_Name(rowset->rowset_meta_state()));
            } else {
                const auto& attach_changelog_rowset = load_info->attach_changelog.rowset;
                if (attach_changelog_rowset != nullptr) {
                    static_cast<void>(RowsetMetaManager::remove(
                            meta, attach_changelog_rowset->rowset_meta()->tablet_uid(),
                            attach_changelog_rowset->rowset_id()));
                    _engine.add_unused_rowset(attach_changelog_rowset);
                }
                static_cast<void>(RowsetMetaManager::remove(meta, tablet_uid, rowset->rowset_id()));
#ifndef BE_TEST
                _engine.add_unused_rowset(rowset);
#endif
                VLOG_NOTICE << "delete transaction from engine successfully."
                            << " partition_id: " << key.first << ", transaction_id: " << key.second
                            << ", tablet: " << tablet_info.to_string() << ", rowset: "
                            << (rowset != nullptr ? rowset->rowset_id().to_string() : "0")
                            << ", changelog rowset: "
                            << (attach_changelog_rowset != nullptr
                                        ? attach_changelog_rowset->rowset_id().to_string()
                                        : "0");
            }
        }
        it->second.erase(load_itr);
    }
    if (it->second.empty()) {
        txn_tablet_map.erase(it);
        g_tablet_txn_info_txn_partitions_count << -1;
        _clear_txn_partition_map_unlocked(transaction_id, partition_id);
    }
    return st;
}

Status TxnManager::try_get_pending_changelog_groups(
        const Tablet* base, const Tablet* child, const ChangelogPairPB& published,
        std::map<int64_t, PChangelogGroupBinding>* groups,
        changelog_pair::PendingStagedSources* sources) {
    if (!groups || !sources) {
        return Status::InvalidArgument("Missing pending changelog output");
    }
    groups->clear();
    sources->rows.clear();
    const auto& cut = published.activation();
    auto prepared = published;
    prepared.clear_activation();
    prepared.set_phase(ChangelogPairPB::PREPARED);
    if (!base || !child || published.phase() != ChangelogPairPB::PUBLISHED ||
        !published.has_activation() || !changelog_pair::suffix_detail::valid_cut(prepared, cut) ||
        !base->data_dir() || base->data_dir() != child->data_dir() ||
        static_cast<int64_t>(base->data_dir()->path_hash()) != prepared.path_hash() ||
        base->tablet_id() != prepared.base_tablet_id() ||
        child->tablet_id() != prepared.companion_tablet_id() ||
        base->replica_id() != prepared.base_replica_id() ||
        child->replica_id() != prepared.companion_replica_id() ||
        base->schema_hash() != cut.base_schema_hash() || child->schema_hash() != prepared.schema_hash() ||
        base->partition_id() != cut.partition_id() || child->partition_id() != cut.partition_id() ||
        base->table_id() != cut.table_id() || child->table_id() != cut.table_id() ||
        !(base->tablet_uid() == cut.base_uid()) || !(child->tablet_uid() == cut.companion_uid())) {
        return Status::Aborted("Changed pending changelog placement");
    }

    using Proof = std::shared_ptr<const changelog_pair::PendingGroup>;
    using Snapshot = std::map<int64_t, Proof>;
    auto related = [&](int64_t id) {
        return id == prepared.base_tablet_id() || id == prepared.companion_tablet_id();
    };
    // One try-lock at a time. No rowset update lock, protobuf serialization,
    // disk lookup or tablet manager lookup while observing a transaction shard.
    using Singles = std::map<int64_t, std::shared_ptr<const changelog_pair::PendingStagedWrite>>;
    auto collect = [&](Snapshot* snapshot, Singles* singles) {
        for (int32_t i = 0; i < _txn_map_shard_size; ++i) {
            std::shared_lock lock(_txn_map_locks[i], std::try_to_lock);
            if (!lock) {
                return false;
            }
            for (const auto& [key, tablets] : _txn_tablet_maps[i]) {
                for (const auto& [id, info] : tablets) {
                    if (!info) {
                        return false;
                    }
                    const auto& attached = info->attach_changelog;
                    if (!related(id.tablet_id) &&
                        !(attached.tablet && related(attached.tablet->tablet_id()))) {
                        continue;
                    }
                    if (const auto& staged = info->pending_staged) {
                        if (id.tablet_id != prepared.base_tablet_id() ||
                            !(id.tablet_uid == cut.base_uid()) || key.first != cut.partition_id() ||
                            key.second <= 0 || !info->rowset || info->rowset != staged->rowset ||
                            info->pending_changelog || attached.tablet || attached.rowset ||
                            attached.column_mappings || info->state != TxnState::COMMITTED ||
                            info->ingest || (info->partial_update_info &&
                                             info->partial_update_info->is_partial_update()) ||
                            !staged->plan || staged->publishing.load() ||
                            !singles->emplace(key.second, staged).second) {
                            return false;
                        }
                        continue;
                    }
                    const auto& proof = info->pending_changelog;
                    if (id.tablet_id != prepared.base_tablet_id() ||
                        !(id.tablet_uid == cut.base_uid()) || key.first != cut.partition_id() ||
                        !info->rowset || !attached.rowset || attached.tablet.get() != child ||
                        !proof || proof->publishing.load() || info->state != TxnState::COMMITTED ||
                        info->ingest || (info->partial_update_info &&
                                         info->partial_update_info->is_partial_update()) ||
                        attached.column_mappings != proof->mapping ||
                        key.second != proof->binding.txn_id() ||
                        !changelog_pair::same_id(info->load_id, proof->binding.load_id()) ||
                        info->rowset != proof->left.lock() || attached.rowset != proof->right.lock() ||
                        !snapshot->emplace(key.second, proof).second) {
                        return false;
                    }
                }
            }
        }
        return true;
    };

    Snapshot first;
    Singles initial;
    if (!collect(&first, &initial)) {
        return Status::Aborted("Busy or unpaired pending changelog transaction");
    }
    std::map<int64_t, PChangelogGroupBinding> verified;
    std::set<std::string> ids;
    const auto mapping = cut.mapping().SerializeAsString();
    for (const auto& [txn, proof] : first) {
        const auto& g = proof->binding;
        if (!changelog_pair::matches(prepared, g.prepared()) ||
            g.table_id() != cut.table_id() || g.partition_id() != cut.partition_id() ||
            !changelog_pair::same_id(g.base_uid(), cut.base_uid()) ||
            !changelog_pair::same_id(g.companion_uid(), cut.companion_uid()) ||
            proof->db_id != cut.db_id() || proof->base_index != cut.base_index_id() ||
            proof->child_index != cut.companion_index_id() || proof->base_hash != cut.base_schema_hash() ||
            !proof->mapping || proof->mapping->SerializeAsString() != mapping ||
            !ids.insert(g.base_rowset()).second || !ids.insert(g.companion_rowset()).second) {
            return Status::Aborted("Pending changelog group differs from activation");
        }
        verified.emplace(txn, g);
    }
    // Outside all transaction shards, verify the physical segments and load
    // identity against the detached COMMITTED rowset, just as for FE inspection.
    changelog_pair::PendingStagedSources staged;
    for (const auto& [txn, proof] : initial) {
        if (first.contains(txn) || proof->plan->write_txn_id() != txn) {
            return Status::Aborted("Conflicting staged changelog registration");
        }
        std::shared_ptr<const changelog_pair::StagedWriteSource> observed;
        auto& source = staged.rows[txn];
        source.plan = proof->plan;
        RETURN_IF_ERROR(_inspect_staged_write(*source.plan, prepared, cut.partition_id(), 0, 0,
                                              &observed, nullptr, nullptr, nullptr, true, 0,
                                              nullptr, nullptr, &source.manifest));
    }
    // Identity comparison detects replacement even with identical transaction
    // numbers. This is an observation, never a reservation across the switch.
    Snapshot again;
    Singles final_sources;
    if (!collect(&again, &final_sources) || again != first || final_sources != initial) {
        return Status::Aborted("Pending changelog registration changed");
    }
    for (const auto& [txn, proof] : first) {
        if (proof->publishing.load()) {
            return Status::Aborted("Pending changelog publish started");
        }
    }
    for (const auto& [txn, proof] : initial) {
        if (proof->publishing.load()) {
            return Status::Aborted("Pending staged changelog publish started");
        }
    }
    sources->rows.swap(staged.rows);
    groups->swap(verified);
    return Status::OK();
}

void TxnManager::get_tablet_related_txns(TTabletId tablet_id, TabletUid tablet_uid,
                                         int64_t* partition_id,
                                         std::set<int64_t>* transaction_ids) {
    if (partition_id == nullptr || transaction_ids == nullptr) {
        LOG(WARNING) << "parameter is null when get transactions by tablet";
        return;
    }

    TabletInfo tablet_info(tablet_id, tablet_uid);
    for (int32_t i = 0; i < _txn_map_shard_size; i++) {
        std::shared_lock txn_rdlock(_txn_map_locks[i]);
        txn_tablet_map_t& txn_tablet_map = _txn_tablet_maps[i];
        for (auto& it : txn_tablet_map) {
            bool is_related = it.second.find(tablet_info) != it.second.end();
            if (!is_related) {
                for (const auto& tablet_txn : it.second) {
                    const auto& attached_tablet = tablet_txn.second->attach_changelog.tablet;
                    if (attached_tablet != nullptr &&
                        attached_tablet->tablet_id() == tablet_info.tablet_id &&
                        attached_tablet->tablet_uid() == tablet_info.tablet_uid) {
                        is_related = true;
                        break;
                    }
                }
            }
            if (is_related) {
                *partition_id = it.first.first;
                transaction_ids->insert(it.first.second);
                VLOG_NOTICE << "find transaction on tablet."
                            << "partition_id: " << it.first.first
                            << ", transaction_id: " << it.first.second
                            << ", tablet: " << tablet_info.to_string();
            }
        }
    }
}

// force drop all txns related with the tablet
// maybe lock error, because not get txn lock before remove from meta
void TxnManager::force_rollback_tablet_related_txns(OlapMeta* meta, TTabletId tablet_id,
                                                    TabletUid tablet_uid) {
    TabletInfo tablet_info(tablet_id, tablet_uid);
    for (int32_t i = 0; i < _txn_map_shard_size; i++) {
        std::lock_guard<std::shared_mutex> txn_wrlock(_txn_map_locks[i]);
        txn_tablet_map_t& txn_tablet_map = _txn_tablet_maps[i];
        for (auto it = txn_tablet_map.begin(); it != txn_tablet_map.end();) {
            auto load_itr = it->second.find(tablet_info);
            if (load_itr != it->second.end()) {
                auto& load_info = load_itr->second;
                auto& rowset = load_info->rowset;
                const auto& attach_changelog_rowset = load_info->attach_changelog.rowset;
                if (rowset != nullptr && meta != nullptr) {
                    LOG(INFO) << " delete transaction from engine "
                              << ", tablet: " << tablet_info.to_string()
                              << ", rowset id: " << rowset->rowset_id();
                    // clean the attached changelog rowset first
                    if (attach_changelog_rowset != nullptr) {
                        Status status = RowsetMetaManager::remove(
                                meta, attach_changelog_rowset->rowset_meta()->tablet_uid(),
                                attach_changelog_rowset->rowset_id());
                        if (!status.ok() && !status.is<META_KEY_NOT_FOUND>()) {
                            LOG(WARNING) << "failed to remove changelog rowset meta, rowset_id="
                                         << attach_changelog_rowset->rowset_id()
                                         << ", status=" << status;
                        }
                    }
                    static_cast<void>(
                            RowsetMetaManager::remove(meta, tablet_uid, rowset->rowset_id()));
                }
                LOG(INFO) << "remove tablet related txn."
                          << " partition_id: " << it->first.first
                          << ", transaction_id: " << it->first.second
                          << ", tablet: " << tablet_info.to_string() << ", rowset: "
                          << (rowset != nullptr ? rowset->rowset_id().to_string() : "0")
                          << ", changelog rowset: "
                          << (attach_changelog_rowset != nullptr
                                      ? attach_changelog_rowset->rowset_id().to_string()
                                      : "0");
                it->second.erase(load_itr);
            }
            if (it->second.empty()) {
                _clear_txn_partition_map_unlocked(it->first.second, it->first.first);
                it = txn_tablet_map.erase(it);
                g_tablet_txn_info_txn_partitions_count << -1;
            } else {
                ++it;
            }
        }
    }
    if (meta != nullptr) {
        Status st = RowsetMetaManager::remove_tablet_related_partial_update_info(meta, tablet_id);
        if (!st.ok()) {
            LOG_WARNING("failed to partial update info, tablet_id={}, err={}", tablet_id,
                        st.to_string());
        }
    }
}

void TxnManager::get_txn_related_tablets(
        const TTransactionId transaction_id, TPartitionId partition_id,
        std::map<TabletInfo, RowsetSharedPtr>* tablet_infos,
        std::map<TabletInfo, std::shared_ptr<TabletTxnInfo>>* tablet_txn_infos) {
    // get tablets in this transaction
    pair<int64_t, int64_t> key(partition_id, transaction_id);
    std::shared_lock txn_rdlock(_get_txn_map_lock(transaction_id));
    txn_tablet_map_t& txn_tablet_map = _get_txn_tablet_map(transaction_id);
    auto it = txn_tablet_map.find(key);
    if (it == txn_tablet_map.end()) {
        VLOG_NOTICE << "could not find tablet for"
                    << " partition_id=" << partition_id << ", transaction_id=" << transaction_id;
        return;
    }
    auto& load_info_map = it->second;

    // each tablet
    for (auto& load_info : load_info_map) {
        const TabletInfo& tablet_info = load_info.first;
        // must not check rowset == null here, because if rowset == null
        // publish version should failed
        tablet_infos->emplace(tablet_info, load_info.second->rowset);
        if (tablet_txn_infos != nullptr) {
            tablet_txn_infos->emplace(tablet_info, load_info.second);
        }
    }
}

void TxnManager::get_all_related_tablets(std::set<TabletInfo>* tablet_infos) {
    for (int32_t i = 0; i < _txn_map_shard_size; i++) {
        std::shared_lock txn_rdlock(_txn_map_locks[i]);
        for (auto& it : _txn_tablet_maps[i]) {
            for (auto& tablet_load_it : it.second) {
                tablet_infos->emplace(tablet_load_it.first);
            }
        }
    }
}

void TxnManager::get_all_commit_tablet_txn_info_by_tablet(
        const Tablet& tablet, CommitTabletTxnInfoVec* commit_tablet_txn_info_vec) {
    for (int32_t i = 0; i < _txn_map_shard_size; i++) {
        std::shared_lock txn_rdlock(_txn_map_locks[i]);
        for (const auto& [txn_key, load_info_map] : _txn_tablet_maps[i]) {
            auto tablet_load_it = load_info_map.find(tablet.get_tablet_info());
            if (tablet_load_it != load_info_map.end()) {
                const auto& [_, load_info] = *tablet_load_it;
                const auto& rowset = load_info->rowset;
                const auto& delete_bitmap = load_info->delete_bitmap;
                if (!rowset || !delete_bitmap) {
                    continue;
                }
                commit_tablet_txn_info_vec->push_back({
                        .transaction_id = txn_key.second,
                        .partition_id = txn_key.first,
                        .delete_bitmap = delete_bitmap,
                        .rowset_ids = load_info->rowset_ids,
                        .partial_update_info = load_info->partial_update_info,
                });
            }
        }
    }
}

void TxnManager::build_expire_txn_map(std::map<TabletInfo, std::vector<int64_t>>* expire_txn_map) {
    int64_t now = UnixSeconds();
    // traverse the txn map, and get all expired txns
    for (int32_t i = 0; i < _txn_map_shard_size; i++) {
        std::shared_lock txn_rdlock(_txn_map_locks[i]);
        for (auto&& [txn_key, tablet_txn_infos] : _txn_tablet_maps[i]) {
            auto txn_id = txn_key.second;
            for (auto&& [tablet_info, txn_info] : tablet_txn_infos) {
                double diff = difftime(now, txn_info->creation_time);
                if (diff < config::pending_data_expire_time_sec) {
                    continue;
                }

                (*expire_txn_map)[tablet_info].push_back(txn_id);
                if (VLOG_IS_ON(3)) {
                    VLOG_NOTICE << "find expired txn."
                                << " tablet=" << tablet_info.to_string()
                                << " transaction_id=" << txn_id << " exist_sec=" << diff;
                }
            }
        }
    }
}

void TxnManager::get_partition_ids(const TTransactionId transaction_id,
                                   std::vector<TPartitionId>* partition_ids) {
    std::shared_lock txn_rdlock(_get_txn_map_lock(transaction_id));
    txn_partition_map_t& txn_partition_map = _get_txn_partition_map(transaction_id);
    auto it = txn_partition_map.find(transaction_id);
    if (it != txn_partition_map.end()) {
        for (int64_t partition_id : it->second) {
            partition_ids->push_back(partition_id);
        }
    }
}

void TxnManager::_insert_txn_partition_map_unlocked(int64_t transaction_id, int64_t partition_id) {
    txn_partition_map_t& txn_partition_map = _get_txn_partition_map(transaction_id);
    auto find = txn_partition_map.find(transaction_id);
    if (find == txn_partition_map.end()) {
        txn_partition_map[transaction_id] = std::unordered_set<int64_t>();
    }
    txn_partition_map[transaction_id].insert(partition_id);
}

void TxnManager::_clear_txn_partition_map_unlocked(int64_t transaction_id, int64_t partition_id) {
    txn_partition_map_t& txn_partition_map = _get_txn_partition_map(transaction_id);
    auto it = txn_partition_map.find(transaction_id);
    if (it != txn_partition_map.end()) {
        it->second.erase(partition_id);
        if (it->second.empty()) {
            txn_partition_map.erase(it);
        }
    }
}

int64_t TxnManager::get_txn_by_tablet_version(int64_t tablet_id, int64_t version) {
    char key[16];
    memcpy(key, &tablet_id, sizeof(int64_t));
    memcpy(key + sizeof(int64_t), &version, sizeof(int64_t));
    CacheKey cache_key((const char*)&key, sizeof(key));

    auto* handle = _tablet_version_cache->lookup(cache_key);
    if (handle == nullptr) {
        return -1;
    }
    int64_t res = ((CacheValue*)_tablet_version_cache->value(handle))->value;
    _tablet_version_cache->release(handle);
    return res;
}

void TxnManager::update_tablet_version_txn(int64_t tablet_id, int64_t version, int64_t txn_id) {
    char key[16];
    memcpy(key, &tablet_id, sizeof(int64_t));
    memcpy(key + sizeof(int64_t), &version, sizeof(int64_t));
    CacheKey cache_key((const char*)&key, sizeof(key));

    auto* value = new CacheValue;
    value->value = txn_id;
    auto* handle = _tablet_version_cache->insert(cache_key, value, 1, sizeof(txn_id),
                                                 CachePriority::NORMAL);
    _tablet_version_cache->release(handle);
}

TxnState TxnManager::get_txn_state(TPartitionId partition_id, TTransactionId transaction_id,
                                   TTabletId tablet_id, TabletUid tablet_uid) {
    pair<int64_t, int64_t> key(partition_id, transaction_id);
    TabletInfo tablet_info(tablet_id, tablet_uid);

    std::shared_lock txn_rdlock(_get_txn_map_lock(transaction_id));

    auto& txn_tablet_map = _get_txn_tablet_map(transaction_id);
    auto it = txn_tablet_map.find(key);
    if (it == txn_tablet_map.end()) {
        return TxnState::NOT_FOUND;
    }

    auto& tablet_txn_info_map = it->second;
    auto tablet_txn_info_iter = tablet_txn_info_map.find(tablet_info);
    if (tablet_txn_info_iter == tablet_txn_info_map.end()) {
        return TxnState::NOT_FOUND;
    }

    const auto& txn_info = tablet_txn_info_iter->second;
    return txn_info->state;
}

} // namespace doris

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

#include "storage/tablet/tablet_manager.h"

#include <fmt/format.h>
#include <gen_cpp/AgentService_types.h>
#include <gen_cpp/BackendService_types.h>
#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/FrontendService_types.h>
#include <gen_cpp/MasterService_types.h>
#include <gen_cpp/Types_types.h>
#include <gen_cpp/olap_file.pb.h>
#include <re2/re2.h>
#include <unistd.h>

#include <algorithm>
#include <limits>
#include <list>
#include <map>
#include <mutex>
#include <optional>
#include <ostream>
#include <set>
#include <shared_mutex>
#include <string_view>

#include "absl/strings/substitute.h"
#include "bvar/bvar.h"
#include "common/compiler_util.h" // IWYU pragma: keep
#include "common/config.h"
#include "common/logging.h"
#include "common/metrics/doris_metrics.h"
#include "common/metrics/metrics.h"
#include "cpp/sync_point.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "service/backend_options.h"
#include "storage/active_tablet_stats.h"
#include "storage/changelog.h"
#include "storage/compaction/cumulative_compaction_policy.h"
#include "storage/compaction/cumulative_compaction_time_series_policy.h"
#include "storage/data_dir.h"
#include "storage/olap_common.h"
#include "storage/olap_define.h"
#include "storage/olap_meta.h"
#include "storage/pb_helper.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/rowset.h"
#include "storage/rowset/rowset_meta_manager.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/storage_engine.h"
#include "storage/tablet/changelog_activation_tail.h"
#include "storage/tablet/changelog_compacted_prefix.h"
#include "storage/tablet/changelog_pair.h"
#include "storage/tablet/changelog_visible_publish.h"
#include "storage/tablet/staged_changelog_write.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_meta_manager.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/txn/txn_manager.h"
#include "util/bthread_shared_mutex.h"
#include "util/defer_op.h"
#include "util/histogram.h"
#include "util/path_util.h"
#include "util/stopwatch.hpp"
#include "util/time.h"
#include "util/trace.h"
#include "util/uid_util.h"

namespace doris {
class CumulativeCompactionPolicy;
} // namespace doris

using std::map;
using std::set;
using std::string;
using std::vector;

namespace doris {
using namespace ErrorCode;

bvar::Adder<int64_t> g_tablet_meta_schema_columns_count("tablet_meta_schema_columns_count");

TabletManager::TabletManager(StorageEngine& engine, int32_t tablet_map_lock_shard_size)
        : _engine(engine),
          _tablets_shards_size(tablet_map_lock_shard_size),
          _tablets_shards_mask(tablet_map_lock_shard_size - 1),
          _tablet_stat_list_cache(std::make_shared<std::vector<TTabletStat>>()) {
    CHECK_GT(_tablets_shards_size, 0);
    CHECK_EQ(_tablets_shards_size & _tablets_shards_mask, 0);
    _tablets_shards.resize(_tablets_shards_size);
}

TabletManager::~TabletManager() = default;

Status TabletManager::_add_tablet_unlocked(TTabletId tablet_id, const TabletSharedPtr& tablet,
                                           bool update_meta, bool force, RuntimeProfile* profile) {
    if (profile->get_counter("AddTablet") == nullptr) {
        ADD_TIMER(profile, "AddTablet");
    }
    Status res = Status::OK();
    VLOG_NOTICE << "begin to add tablet to TabletManager. "
                << "tablet_id=" << tablet_id << ", force=" << force;

    TabletSharedPtr existed_tablet = nullptr;
    tablet_map_t& tablet_map = _get_tablet_map(tablet_id);
    const auto& iter = tablet_map.find(tablet_id);
    if (iter != tablet_map.end()) {
        existed_tablet = iter->second;
    }

    if (existed_tablet == nullptr) {
        return _add_tablet_to_map_unlocked(tablet_id, tablet, update_meta, false /*keep_files*/,
                                           false /*drop_old*/, profile);
    }
    // During restore process, the tablet is exist and snapshot loader will replace the tablet's rowsets
    // and then reload the tablet, the tablet's path will the same
    if (!force) {
        if (existed_tablet->tablet_path() == tablet->tablet_path()) {
            return Status::Error<ENGINE_INSERT_EXISTS_TABLE>(
                    "add the same tablet twice! tablet_id={}, tablet_path={}", tablet_id,
                    tablet->tablet_path());
        }
        if (existed_tablet->data_dir() == tablet->data_dir()) {
            return Status::Error<ENGINE_INSERT_EXISTS_TABLE>(
                    "add tablet with same data dir twice! tablet_id={}", tablet_id);
        }
    }

    MonotonicStopWatch watch;
    watch.start();

    // During storage migration, the tablet is moved to another disk, have to check
    // if the new tablet's rowset version is larger than the old one to prevent losting data during
    // migration
    int64_t old_time, new_time;
    int64_t old_version, new_version;
    {
        std::shared_lock rdlock(existed_tablet->get_header_lock());
        const auto& previous = existed_tablet->tablet_meta()->changelog_pair();
        if (update_meta && previous &&
            (previous->phase() == ChangelogPairPB::PREPARED || previous->has_activation())) {
            return Status::Aborted("Refusing to overwrite changelog owner before handoff");
        }
        const RowsetSharedPtr old_rowset = existed_tablet->get_rowset_with_max_version();
        const RowsetSharedPtr new_rowset = tablet->get_rowset_with_max_version();
        // If new tablet is empty, it is a newly created schema change tablet.
        // the old tablet is dropped before add tablet. it should not exist old tablet
        if (new_rowset == nullptr) {
            // it seems useless to call unlock and return here.
            // it could prevent error when log level is changed in the future.
            return Status::Error<ENGINE_INSERT_EXISTS_TABLE>(
                    "new tablet is empty and old tablet exists. it should not happen. tablet_id={}",
                    tablet_id);
        }
        old_time = old_rowset == nullptr ? -1 : old_rowset->creation_time();
        new_time = new_rowset->creation_time();
        old_version = old_rowset == nullptr ? -1 : old_rowset->end_version();
        new_version = new_rowset->end_version();
    }
    COUNTER_UPDATE(ADD_CHILD_TIMER(profile, "GetExistTabletVersion", "AddTablet"),
                   static_cast<int64_t>(watch.reset()));

    // In restore process, we replace all origin files in tablet dir with
    // the downloaded snapshot files. Then we try to reload tablet header.
    // force == true means we forcibly replace the Tablet in tablet_map
    // with the new one. But if we do so, the files in the tablet dir will be
    // dropped when the origin Tablet deconstruct.
    // So we set keep_files == true to not delete files when the
    // origin Tablet deconstruct.
    // During restore process, snapshot loader
    // replaced the old tablet's rowset with new rowsets, but the tablet path is reused, if drop files
    // here, the new rowset's file will also be dropped, so use keep files here
    bool keep_files = force;
    if (force ||
        (new_version > old_version || (new_version == old_version && new_time >= old_time))) {
        // Direct meta loads also save the replacement before dropping its predecessor.
        RETURN_IF_ERROR(check_changelog_replacement(existed_tablet.get()));
        res = _add_tablet_to_map_unlocked(tablet_id, tablet, update_meta, keep_files,
                                          true /*drop_old*/, profile);
    } else {
        RETURN_IF_ERROR(tablet->set_tablet_state(TabletState::TABLET_SHUTDOWN));
        tablet->save_meta();
        COUNTER_UPDATE(ADD_CHILD_TIMER(profile, "SaveMeta", "AddTablet"),
                       static_cast<int64_t>(watch.reset()));
        {
            std::lock_guard<std::shared_mutex> shutdown_tablets_wrlock(_shutdown_tablets_lock);
            _shutdown_tablets.push_back(tablet);
        }

        res = Status::Error<ENGINE_INSERT_OLD_TABLET>(
                "set tablet to shutdown state. tablet_id={}, tablet_path={}", tablet->tablet_id(),
                tablet->tablet_path());
    }
    LOG(WARNING) << "add duplicated tablet. force=" << force << ", res=" << res
                 << ", tablet_id=" << tablet_id << ", old_version=" << old_version
                 << ", new_version=" << new_version << ", old_time=" << old_time
                 << ", new_time=" << new_time
                 << ", old_tablet_path=" << existed_tablet->tablet_path()
                 << ", new_tablet_path=" << tablet->tablet_path();

    return res;
}

Status TabletManager::_add_tablet_to_map_unlocked(TTabletId tablet_id,
                                                  const TabletSharedPtr& tablet, bool update_meta,
                                                  bool keep_files, bool drop_old,
                                                  RuntimeProfile* profile) {
    // check if new tablet's meta is in store and add new tablet's meta to meta store
    Status res = Status::OK();
    MonotonicStopWatch watch;
    watch.start();
    if (update_meta) {
        // call tablet save meta in order to valid the meta
        tablet->save_meta();
        COUNTER_UPDATE(ADD_CHILD_TIMER(profile, "SaveMeta", "AddTablet"),
                       static_cast<int64_t>(watch.reset()));
    }
    if (drop_old) {
        // If the new tablet is fresher than the existing one, then replace
        // the existing tablet with the new one.
        // Use default replica_id to ignore whether replica_id is match when drop tablet.
        Status status = _drop_tablet(tablet_id, /* replica_id */ 0, keep_files, false, true);
        COUNTER_UPDATE(ADD_CHILD_TIMER(profile, "DropOldTablet", "AddTablet"),
                       static_cast<int64_t>(watch.reset()));
        RETURN_NOT_OK_STATUS_WITH_WARN(
                status, absl::Substitute("failed to drop old tablet when add new tablet. "
                                         "tablet_id=$0",
                                         tablet_id));
    }
    // Register tablet into DataDir, so that we can manage tablet from
    // the perspective of root path.
    // Example: unregister all tables when a bad disk found.
    tablet->register_tablet_into_dir();
    tablet_map_t& tablet_map = _get_tablet_map(tablet_id);
    tablet_map[tablet_id] = tablet;
    _engine.register_changelog_tablet(tablet);
    _add_tablet_to_partition(tablet);
    g_tablet_meta_schema_columns_count << tablet->tablet_meta()->tablet_columns_num();
    COUNTER_UPDATE(ADD_CHILD_TIMER(profile, "RegisterTabletInfo", "AddTablet"),
                   static_cast<int64_t>(watch.reset()));

    VLOG_NOTICE << "add tablet to map successfully."
                << " tablet_id=" << tablet_id;

    return res;
}

bool TabletManager::check_tablet_id_exist(TTabletId tablet_id) {
    std::shared_lock rdlock(_get_tablets_shard_lock(tablet_id));
    return _check_tablet_id_exist_unlocked(tablet_id);
}

bool TabletManager::_check_tablet_id_exist_unlocked(TTabletId tablet_id) {
    tablet_map_t& tablet_map = _get_tablet_map(tablet_id);
    return tablet_map.find(tablet_id) != tablet_map.end();
}

// A missing pair must not turn a private rowset into legacy history.
static bool has_private_receipt(const TabletMeta& meta) {
    auto contains = [](const auto& rows) {
        return std::any_of(rows.begin(), rows.end(), [](const auto& entry) {
            return entry.second->staged_event() != nullptr;
        });
    };
    return meta.is_changelog_tablet() &&
           (contains(meta.all_rs_metas()) || contains(meta.all_stale_rs_metas()));
}

static bool has_private_receipt(const TabletMetaPB& disk) {
    auto contains = [](const auto& rows) {
        return std::any_of(rows.begin(), rows.end(), [](const auto& row) {
            return row.has_staged_event();
        });
    };
    return contains(disk.rs_metas()) || contains(disk.stale_rs_metas()) ||
           contains(disk.inc_rs_metas());
}

// Read the original protobuf. Reload may collapse duplicate versions into a map
// or omit stale rowsets. Neither transformation is proof that data is disposable.
static Status read_cleanup_header(DataDir* dir, const ChangelogPairPB& pair, TabletMetaPB* disk) {
    auto key = fmt::format("{}{}_{}", HEADER_PREFIX, pair.companion_tablet_id(), pair.schema_hash());
    std::string bytes;
    RETURN_IF_ERROR(dir->get_meta()->get(ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX, key, &bytes));
    if (!disk->ParseFromString(bytes) || disk->tablet_role() != TABLET_ROLE_CHANGELOG ||
        disk->tablet_id() != pair.companion_tablet_id() || disk->in_restore_mode() ||
        disk->replica_id() != pair.companion_replica_id() || disk->schema_hash() != pair.schema_hash() ||
        disk->changelog_tablet_id() != 0 || !disk->has_tablet_uid() ||
        !TabletUid(disk->tablet_uid()).initialized() || !disk->has_tablet_state() ||
        disk->changelog_pair().phase() != ChangelogPairPB::PREPARED ||
        !changelog_pair::matches(disk->changelog_pair(), pair) ||
        dir->path_hash() != static_cast<size_t>(pair.path_hash())) {
        return Status::Aborted("Unverified changelog cleanup header");
    }
    return Status::OK();
}

// The synchronous record contains only the verified decision. Never serialize a
// snapshot of the entire base while another writer can advance it. Only a cold
// directory load may fold this record into an existing physical header.
using changelog_pair::ACTIVATION_PREFIX;
using changelog_pair::activation_key;

static bool activation_identity(const ChangelogPairPB& p, const TabletMetaPB& a,
                                const TabletMetaPB& b) {
    const auto& r = p.activation();
    const auto& tag = a.changelog_pair();
    const auto& child = b.changelog_pair();
    if (!p.has_activation() || p.phase() != ChangelogPairPB::PUBLISHED ||
        !changelog_pair::matches(p, tag) || !changelog_pair::matches(p, child) ||
        child.phase() != ChangelogPairPB::PREPARED || child.has_activation() ||
        b.changelog_tablet_id() != 0 || a.in_restore_mode() || b.in_restore_mode() ||
        a.tablet_role() != TABLET_ROLE_DATA || b.tablet_role() != TABLET_ROLE_CHANGELOG ||
        a.tablet_id() != p.base_tablet_id() || b.tablet_id() != p.companion_tablet_id() ||
        a.replica_id() != p.base_replica_id() || b.replica_id() != p.companion_replica_id() ||
        !a.has_schema_hash() || !b.has_schema_hash() || b.schema_hash() != p.schema_hash() ||
        !r.has_base_schema_hash() || r.base_schema_hash() != a.schema_hash() ||
        !a.has_tablet_uid() || !b.has_tablet_uid() || !r.has_base_uid() || !r.has_companion_uid() ||
        !TabletUid(a.tablet_uid()).initialized() || !TabletUid(b.tablet_uid()).initialized() ||
        !(TabletUid(a.tablet_uid()) == r.base_uid()) || !(TabletUid(b.tablet_uid()) == r.companion_uid()) ||
        TabletUid(a.tablet_uid()) == b.tablet_uid()) {
        return false;
    }
    return r.version() == 2 && r.db_id() > 0 && r.table_id() > 0 && r.partition_id() > 0 &&
           r.table_id() == a.table_id() && r.table_id() == b.table_id() &&
           r.partition_id() == a.partition_id() && r.partition_id() == b.partition_id() &&
           r.backend_id() > 0 && r.has_source_period_id() && r.source_period_id() == 0 &&
           r.base_index_id() > 0 && r.companion_index_id() > 0 &&
           r.base_index_id() != r.companion_index_id() && p.period_id() == p.job_id() &&
           r.start_tso() > 0 && r.start_tso() < std::numeric_limits<int64_t>::max() &&
           r.frozen() >= p.start_version() && r.committed() >= r.frozen() &&
           r.committed() < std::numeric_limits<int64_t>::max() &&
           r.has_last_event_tso() == (r.committed() > r.frozen()) &&
           (!r.has_last_event_tso() || (r.last_event_tso() >= r.start_tso() &&
                                         r.last_event_tso() < std::numeric_limits<int64_t>::max())) &&
           r.mapping().entries_size() && changelog::validate_mapping(r.mapping()).ok();
}

static Status overlay_activation(const ChangelogPairPB& p, const TabletMetaPB& child,
                                 TabletMetaPB* owner) {
    if (!activation_identity(p, *owner, child)) {
        return Status::Aborted("Mismatched changelog activation record");
    }
    const auto& tag = owner->changelog_pair();
    if (tag.phase() == ChangelogPairPB::PUBLISHED && tag.has_activation() &&
        owner->changelog_tablet_id() == p.companion_tablet_id() &&
        tag.activation().SerializeAsString() == p.activation().SerializeAsString()) {
        return Status::OK();
    }
    if (tag.phase() != ChangelogPairPB::PREPARED || tag.has_activation() ||
        owner->changelog_tablet_id() != 0 || owner->tablet_state() != PB_RUNNING ||
        child.tablet_state() != PB_RUNNING) {
        return Status::Aborted("Conflicting changelog activation record");
    }
    *owner->mutable_changelog_pair() = p;
    owner->set_changelog_tablet_id(p.companion_tablet_id());
    return Status::OK();
}

static Status read_activation(DataDir* dir, const TabletMetaPB& child, TabletMetaPB* owner,
                              bool superseded = false) {
    auto apply = [&](const ChangelogPairPB& published) -> Status {
        if (!superseded) {
            return overlay_activation(published, child, owner);
        }
        // Only a shutdown sweep can observe an older child here. Validate the
        // publication against its own physical companion, never the trash candidate.
        TabletMetaPB current;
        RETURN_IF_ERROR(read_cleanup_header(dir, owner->changelog_pair(), &current));
        if (child.tablet_state() != PB_SHUTDOWN || child.changelog_pair().has_activation() ||
            current.tablet_state() != owner->tablet_state() ||
            TabletUid(current.tablet_uid()) == child.tablet_uid()) {
            return Status::Aborted("Conflicting companion during changelog sweep");
        }
        return overlay_activation(published, current, owner);
    };
    // A normal subsequent checkpoint includes the receipt in the header.
    const auto& tag = owner->changelog_pair();
    if (tag.has_activation()) {
        if (tag.phase() != ChangelogPairPB::PUBLISHED) {
            return Status::Aborted("Unexpected activation on unpublished owner");
        }
        return apply(tag);
    }
    if (owner->changelog_pair().phase() != ChangelogPairPB::PREPARED) {
        return Status::OK();
    }
    auto key = activation_key(owner->changelog_pair(), owner->tablet_uid());
    std::string bytes;
    auto s = dir->get_meta()->get(ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX, key, &bytes);
    if (s.is<META_KEY_NOT_FOUND>()) {
        return Status::OK();
    }
    RETURN_IF_ERROR(s);
    ChangelogPairPB p;
    if (!p.ParseFromString(bytes) || key != activation_key(p, p.activation().base_uid())) {
        return Status::Aborted("Invalid changelog activation key");
    }
    return apply(p);
}

// Caller pins the base transition. A synced activation may not yet be visible
// in memory. Neither a late CANCEL nor a DROP may strand its PREPARED owner.
static Status check_pending_activation(DataDir* dir, const ChangelogPairPB& tag,
                                       const PUniqueId& uid) {
    std::string bytes;
    auto st = dir->get_meta()->get(ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX,
                                   activation_key(tag, uid), &bytes);
    if (!st.is<META_KEY_NOT_FOUND>()) {
        return Status::Aborted("Changelog activation pending or unverified");
    }
    return Status::OK();
}

static void collect_cold_publications(DataDir* dir);

Status TabletManager::recover_changelog_activations(DataDir* dir) {
    // Publication depends on PREPARED. Neither receipt owns base rowsets.
    RETURN_IF_ERROR(TabletMetaManager::recover_preparations(dir));
    constexpr auto cf = ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX;
    auto* store = dir->get_meta();
    // Before loading any tablet. One pass over receipt keys only. Never wait for
    // a remote FE or derive a missing decision from the latest visible version.
    std::vector<ChangelogPairPB> records;
    bool valid = true;
    RETURN_IF_ERROR(store->iterate(cf, std::string(ACTIVATION_PREFIX),
            [&](std::string_view key, std::string_view value) {
                ChangelogPairPB p;
                valid = value.size() <= std::numeric_limits<int>::max() &&
                        p.ParseFromArray(value.data(), static_cast<int>(value.size())) &&
                        changelog_pair::valid(p) && p.has_activation() &&
                        p.phase() == ChangelogPairPB::PUBLISHED &&
                        p.activation().has_base_schema_hash() &&
                        key == activation_key(p, p.activation().base_uid()) &&
                        dir->path_hash() == static_cast<size_t>(p.path_hash());
                if (valid) {
                    records.push_back(std::move(p));
                }
                return valid;
            }));
    if (!valid) {
        return Status::Aborted("Unrecognized changelog activation record");
    }
    for (const auto& p : records) {
        const auto& r = p.activation();
        const auto key = fmt::format("{}{}_{}", HEADER_PREFIX, p.base_tablet_id(), r.base_schema_hash());
        std::string bytes;
        auto s = store->get(cf, key, &bytes);
        if (s.is<META_KEY_NOT_FOUND>()) {
            continue; // Never recreate a dropped tablet from a receipt.
        }
        RETURN_IF_ERROR(s);
        TabletMetaPB owner;
        if (!owner.ParseFromString(bytes) || !owner.has_tablet_uid()) {
            return Status::Aborted("Invalid owner for changelog activation");
        }
        if (!(TabletUid(owner.tablet_uid()) == r.base_uid())) {
            continue; // Different incarnation.
        }
        TabletMetaPB child;
        if (owner.tablet_state() == PB_SHUTDOWN) {
            // Only discard a redundant copy. Never install a link on a retired
            // owner. Sync its original bytes below before removing the exact key.
            if (!owner.has_tablet_role() || owner.changelog_tablet_id() != p.companion_tablet_id() ||
                owner.changelog_pair().SerializeAsString() != p.SerializeAsString() ||
                !read_cleanup_header(dir, p, &child).ok() || child.tablet_state() != PB_SHUTDOWN ||
                !activation_identity(p, owner, child)) {
                continue;
            }
        } else {
            RETURN_IF_ERROR(read_cleanup_header(dir, p, &child));
            RETURN_IF_ERROR(overlay_activation(p, child, &owner));
            // An already folded header can pass overlay even during a partial
            // shutdown. Leave the independent proof until both states agree.
            if (owner.tablet_state() != PB_RUNNING || child.tablet_state() != PB_RUNNING) {
                continue;
            }
            if (!owner.SerializeToString(&bytes)) {
                return Status::Aborted("Cannot encode recovered changelog activation");
            }
        }
        // Replay is idempotent even after a crash between these writes.
        RETURN_IF_ERROR(store->put(cf, key, bytes, true));
        RETURN_IF_ERROR(store->remove(cf, activation_key(p, r.base_uid())));
    }
    collect_cold_publications(dir);
    return Status::OK();
}

// Only the empty prefix and this job's ordered private suffix are disposable.
// Event installation checks the journal order against the original base write.
// Recheck it when the source is still available after a restart or checkpoint.
// Old writes may only have the journal proof; never invent a stamp for them.
static bool agrees_with_private_order(const RowsetMetaPB& source,
                                      const PStagedEventReceipt& event) {
    if (!source.has_staged_publish()) {
        return true;
    }
    const auto& stamp = source.staged_publish();
    return stamp.version() == event.version() && stamp.event_tso() == event.event_tso() &&
           source.commit_tso().has_start_tso() && source.commit_tso().has_end_tso() &&
           source.commit_tso().start_tso() == -1 && source.commit_tso().end_tso() == -1;
}

// Never admit an independent VISIBLE key as an installed event. The installer
// commits event receipts to the tablet header, not to the rowset key space.
static bool owns_cleanup_history(const TabletMetaPB& disk, const TabletUid& base_uid,
                                 int32_t base_schema) {
    const auto& pair = disk.changelog_pair();
    if (disk.stale_rs_metas_size() || disk.inc_rs_metas_size() || !base_uid.initialized() ||
        base_uid == disk.tablet_uid()) {
        return false;
    }
    std::map<int64_t, const RowsetMetaPB*> rows;
    std::set<std::string> ids;
    for (const auto& row : disk.rs_metas()) {
        if (!row.has_start_version() || !row.has_end_version() ||
            row.end_version() < row.start_version() || !row.has_rowset_state() ||
            row.rowset_state() != VISIBLE || row.has_delete_predicate() || row.is_recycled() ||
            row.has_staged_changelog() || row.has_staged_publish() || row.rowset_id_v2().empty() ||
            !ids.insert(row.rowset_id_v2()).second ||
            !rows.emplace(row.start_version(), &row).second) {
            return false;
        }
    }
    int64_t end = -1;
    int64_t prefix = -1;
    int64_t lower = 0;
    int64_t tso = 0;
    std::set<int64_t> txns;
    std::set<std::string> sources;
    for (const auto& [start, row] : rows) {
        if (end == std::numeric_limits<int64_t>::max() || start != end + 1) {
            return false;
        }
        end = row->end_version();
        if (!row->has_staged_event()) {
            if (lower || !row->empty() || row->num_rows() || row->num_segments() ||
                row->data_disk_size() || row->index_disk_size() || row->segment_ids_size() ||
                (row->has_tablet_uid() && !(TabletUid(disk.tablet_uid()) == row->tablet_uid())) ||
                (row->has_tablet_id() && row->tablet_id() != disk.tablet_id()) ||
                (row->has_partition_id() && row->partition_id() != disk.partition_id()) ||
                (end > pair.start_version() && row->has_commit_tso() &&
                 (row->commit_tso().start_tso() != -1 || row->commit_tso().end_tso() != -1))) {
                return false;
            }
            prefix = end;
            continue;
        }
        const auto& proof = row->staged_event();
        const auto& source = proof.source();
        const auto& plan = source.plan();
        if (!changelog_pair::owns_private_event(*row, pair, disk.tablet_uid(), disk.table_id(),
                                                 disk.partition_id()) ||
            !source.has_schema_hash() || source.schema_hash() != base_schema ||
            !row->has_tablet_schema_hash() || row->tablet_schema_hash() != pair.schema_hash() ||
            !(base_uid == source.tablet_uid()) || !row->has_num_rows() || row->num_rows() < 0 ||
            !row->has_empty() || row->empty() != (row->num_rows() == 0) ||
            !row->has_num_segments() || row->num_segments() < 0 ||
            (row->num_rows() == 0) != (row->num_segments() == 0) ||
            plan.job_id() != plan.target_period_id() || !plan.has_source_period_id() ||
            plan.source_period_id() < 0 || plan.source_period_id() == plan.target_period_id() ||
            plan.db_id() <= 0 || plan.db_id() != row->db_id() || plan.table_id() != row->table_id() ||
            plan.companion_index_id() <= 0 || plan.companion_index_id() != row->index_id() ||
            plan.source_index_id() <= 0 || plan.companion_index_id() == plan.source_index_id() ||
            !plan.has_schema_version() || plan.schema_version() < 0 || !plan.mapping().entries_size() ||
            proof.prefix_version() != prefix || (lower && lower != proof.lower_bound()) ||
            proof.event_tso() <= tso || !txns.insert(row->txn_id()).second ||
            ids.contains(source.rowset_id()) || !sources.insert(source.rowset_id()).second ||
            !changelog::validate_mapping(plan.mapping()).ok()) {
            return false;
        }
        lower = proof.lower_bound();
        tso = proof.event_tso();
    }
    return prefix >= pair.start_version();
}

// Cold load only, after all activation folds, before transaction recovery.
// A committed replay uses the full header receipt. Never infer a previous GC
// from a missing publication: the last deleted binding travels in the same batch.
static void collect_checkpointed_publications(DataDir* dir, const std::string& id, size_t count) {
    using namespace changelog_pair;
    constexpr auto cf = ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX;
    auto* meta = dir->get_meta();
    auto unique_header = [&](const std::string& tablet, TabletMetaPB* out) {
        auto prefix = fmt::format("{}{}_", HEADER_PREFIX, tablet);
        size_t seen = 0;
        bool valid = false;
        auto st = meta->iterate(cf, prefix, [&](std::string_view key, std::string_view value) {
            valid = ++seen == 1 && value.size() <= std::numeric_limits<int>::max() &&
                    out->ParseFromArray(value.data(), static_cast<int>(value.size())) &&
                    out->has_tablet_role() && out->has_tablet_state() &&
                    out->tablet_state() == PB_RUNNING &&
                    key == fmt::format("{}{}_{}", HEADER_PREFIX, out->tablet_id(), out->schema_hash());
            return valid;
        });
        return st.ok() && valid;
    };
    TabletMetaPB owner, child;
    if (!unique_header(id, &owner)) {
        return;
    }
    const auto& published = owner.changelog_pair();
    const auto& cut = published.activation();
    if (!published.has_activation() || owner.changelog_tablet_id() != published.companion_tablet_id() ||
        dir->path_hash() != static_cast<size_t>(published.path_hash()) ||
        !unique_header(std::to_string(published.companion_tablet_id()), &child) ||
        !activation_identity(published, owner, child) ||
        !suffix_detail::valid_cut(child.changelog_pair(), cut)) {
        return;
    }

    auto empty = [&](const std::string& prefix) {
        bool found = false;
        auto st = meta->iterate(cf, prefix, [&](std::string_view, std::string_view) {
            found = true;
            return false;
        });
        return st.ok() && !found;
    };
    if (!empty(fmt::format("{}{}_", ACTIVATION_PREFIX, owner.tablet_id()))) {
        return;
    }
    using Rows = std::map<int64_t, const RowsetMetaPB*>;
    std::set<std::string_view> ids;
    std::set<int64_t> txns;
    const auto mapping = cut.mapping().SerializeAsString();
    Rows originals;
    TabletMetaPB prefix;
    // The ownership check compares each checkpointed row with its physical tablet.
    prefix.set_tablet_id(child.tablet_id());
    prefix.set_table_id(child.table_id());
    prefix.set_partition_id(child.partition_id());
    *prefix.mutable_tablet_uid() = child.tablet_uid();
    *prefix.mutable_changelog_pair() = child.changelog_pair();
    auto checkpoint = [&](const TabletMetaPB& header, Rows* tail) {
        // Even one standalone rowset may represent an unfinished publish.
        if (header.inc_rs_metas_size() || header.stale_rs_metas_size() ||
            !empty(ROWSET_PREFIX + TabletUid(header.tablet_uid()).to_string() + "_") ||
            !empty(fmt::format("{}{}_", PENDING_PUBLISH_INFO, header.tablet_id())) ||
            !empty(fmt::format("{}{}_", PARTIAL_UPDATE_INFO_PREFIX, header.tablet_id()))) {
            return false;
        }
        Rows ordered;
        for (const auto& row : header.rs_metas()) {
            if (!row.has_start_version() || !row.has_end_version() || !row.has_rowset_state() ||
                row.rowset_state() != VISIBLE || row.is_recycled() || row.rowset_id_v2().empty() ||
                (row.has_tablet_uid() && !same_id(row.tablet_uid(), header.tablet_uid())) ||
                (row.has_tablet_id() && row.tablet_id() != header.tablet_id()) ||
                (row.has_partition_id() && row.partition_id() != header.partition_id()) ||
                !ids.insert(row.rowset_id_v2()).second ||
                !ordered.emplace(row.start_version(), &row).second) {
                return false;
            }
        }
        int64_t last = -1;
        for (const auto& [v, row] : ordered) {
            if (v != last + 1 || row->end_version() < v ||
                row->end_version() == std::numeric_limits<int64_t>::max()) {
                return false;
            }
            last = row->end_version();
            if (last <= cut.committed()) {
                if (row->has_changelog_group()) {
                    return false;
                }
                if (&header == &owner) {
                    if (row->has_staged_event()) {
                        return false;
                    }
                    if (v == last) {
                        originals.emplace(v, row);
                    }
                    continue;
                }
                *prefix.add_rs_metas() = *row;
                if (row->has_staged_event() != (last > cut.frozen())) {
                    return false;
                }
                if (!row->has_staged_event()) {
                    continue;
                }
                const auto& event = row->staged_event();
                const auto& plan = event.source().plan();
                auto it = originals.find(v);
                if (event.prefix_version() != cut.frozen() ||
                    event.lower_bound() != cut.start_tso() ||
                    (last == cut.committed() && event.event_tso() != cut.last_event_tso()) ||
                    plan.db_id() != cut.db_id() ||
                    plan.source_period_id() != cut.source_period_id() ||
                    plan.source_index_id() != cut.base_index_id() ||
                    plan.companion_index_id() != cut.companion_index_id() ||
                    plan.mapping().SerializeAsString() != mapping || it == originals.end() ||
                    !matches_staged_rowset(plan, *it->second) ||
                    !agrees_with_private_order(*it->second, event) ||
                    it->second->staged_changelog().SerializeAsString() !=
                            event.source().SerializeAsString() ||
                    it->second->txn_id() != row->txn_id() ||
                    it->second->num_rows() != event.event_rows() ||
                    it->second->table_id() != cut.table_id() ||
                    it->second->db_id() != cut.db_id() ||
                    it->second->index_id() != cut.base_index_id() ||
                    !txns.insert(row->txn_id()).second) {
                    return false;
                }
            } else if (v != last) {
                return false;
            } else {
                tail->emplace(v, row);
            }
        }
        return last > cut.committed();
    };

    Rows left, right;
    if (!checkpoint(owner, &left) || !checkpoint(child, &right) || left.size() != right.size() ||
        count > left.size() || !owns_cleanup_history(prefix, TabletUid(cut.base_uid()),
                                                     cut.base_schema_hash())) {
        return;
    }
    const auto cursor = "clgc1_" + activation_key(published, cut.base_uid());
    std::string previous;
    auto status = meta->get(cf, cursor, &previous);
    const size_t skipped = left.size() - count;
    if (skipped ? !status.ok() : !status.is<META_KEY_NOT_FOUND>()) {
        return;
    }

    rocksdb::WriteBatch batch;
    auto* handle = meta->get_handle(cf);
    int64_t tso = cut.has_last_event_tso() ? cut.last_event_tso() : cut.start_tso() - 1;
    size_t index = 0;
    for (const auto& [version, row] : left) {
        auto it = right.find(version);
        if (it == right.end()) {
            return;
        }
        const auto& a = *row;
        const auto& b = *it->second;
        const auto& group = a.changelog_group();
        auto current = a.commit_tso().start_tso();
        if (!visible_detail::valid_rows(a, b) || !matches(published, group.prepared()) ||
            !same_id(group.base_uid(), cut.base_uid()) ||
            !same_id(group.companion_uid(), cut.companion_uid()) ||
            current <= tso || !txns.insert(a.txn_id()).second ||
            !suffix_detail::visible_half(a, published, cut, group, current, false) ||
            !suffix_detail::visible_half(b, published, cut, group, current, true)) {
            return;
        }
        tso = current;
        auto anchor = [&] {
            return fmt::format("{}:", tso) + visible_detail::binding(a, b) + published.SerializeAsString();
        };
        if (++index <= skipped) {
            if (index == skipped && previous != anchor()) {
                return;
            }
            continue;
        }
        PendingPublishInfoPB proof;
        if (!read_visible_publish(meta, a, b, &proof).ok() ||
            proof.changelog_column_mappings().SerializeAsString() != mapping ||
            !batch.Delete(handle, visible_detail::key(a)).ok()) {
            return;
        }
        if (index == left.size() && !batch.Put(handle, cursor, anchor()).ok()) {
            return;
        }
    }
    // Failure retains the old cursor and all keys for a later cold load.
    if (!meta->put(&batch).ok()) {
        LOG(WARNING) << "Failed to collect changelog publications for tablet " << id;
    }
}

static void collect_cold_publications(DataDir* dir) {
    // Count every slot for the tablet, including conflicting owners or periods.
    // Only exact regenerated keys are deleted. Version order is numeric in the headers.
    std::map<std::string, size_t> counts;
    bool identified = true;
    auto st = dir->get_meta()->iterate(ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX, "clv1_",
            [&](std::string_view key, std::string_view) {
                key.remove_prefix(5);
                for (int i = 0; i < 2; ++i) {
                    auto pos = key.find('_');
                    if (pos == std::string_view::npos || pos == 0) {
                        identified = false;
                        return false;
                    }
                    key.remove_prefix(pos + 1);
                }
                auto id = key.substr(0, key.find('_'));
                identified = !id.empty() && id.front() != '0' && id.size() <= 19 &&
                             id.find_first_not_of("0123456789") == std::string_view::npos;
                if (identified) {
                    ++counts[std::string(id)];
                }
                return identified;
            });
    if (st.ok() && identified) {
        for (const auto& [id, count] : counts) {
            collect_checkpointed_publications(dir, id, count);
        }
    }
}

// A sweep may have detached both tablets in one batch. Look up only this
// base's exact key prefix, rejecting ambiguous incarnations even on restart.
// Caller holds the migration pin, no shard or header lock.
static Status read_physical_owner(DataDir* dir, const ChangelogPairPB& pair, int64_t table_id,
                                  int64_t partition_id, TabletMetaPB* owner) {
    auto prefix = fmt::format("{}{}_", HEADER_PREFIX, pair.base_tablet_id());
    int count = 0;
    bool valid = false;
    RETURN_IF_ERROR(dir->get_meta()->iterate(
            ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX, prefix,
            [&](std::string_view key, std::string_view bytes) {
                if (++count > 1) {
                    return false;
                }
                valid = bytes.size() <= std::numeric_limits<int>::max() &&
                        owner->ParseFromArray(bytes.data(), static_cast<int>(bytes.size())) &&
                        owner->has_schema_hash() && key == fmt::format("{}{}", prefix, owner->schema_hash());
                return valid;
            }));
    if (!valid || count != 1 || !owner->has_tablet_uid() || owner->in_restore_mode() ||
        owner->tablet_role() != TABLET_ROLE_DATA || owner->tablet_id() != pair.base_tablet_id() ||
        owner->replica_id() != pair.base_replica_id() || owner->table_id() != table_id ||
        owner->partition_id() != partition_id || !owner->has_tablet_state() ||
        (owner->tablet_state() != PB_SHUTDOWN && owner->tablet_state() != PB_RUNNING)) {
        return Status::Aborted("Missing or conflicting changelog cleanup owner");
    }
    return Status::OK();
}

static Status read_pair_owner(DataDir* dir, const ChangelogPairPB& pair, int64_t table_id,
                              int64_t partition_id, TabletMetaPB* owner) {
    RETURN_IF_ERROR(read_physical_owner(dir, pair, table_id, partition_id, owner));
    RETURN_IF_ERROR(TabletMetaManager::overlay_preparation(dir, owner));
    if (!changelog_pair::valid(owner->changelog_pair())) {
        return Status::Aborted("Missing or conflicting changelog cleanup owner");
    }
    return Status::OK();
}

static Status read_cleanup_owner(Tablet* tablet, const TabletMetaPB& disk, TabletMetaPB* owner) {
    RETURN_IF_ERROR(read_pair_owner(tablet->data_dir(), disk.changelog_pair(), disk.table_id(),
                                    disk.partition_id(), owner));
    return read_activation(tablet->data_dir(), disk, owner);
}

static bool published_cleanup_owner(const TabletMetaPB& owner, const ChangelogPairPB& pair) {
    return owner.changelog_pair().phase() == ChangelogPairPB::PUBLISHED &&
           owner.changelog_tablet_id() == pair.companion_tablet_id() &&
           changelog_pair::matches(owner.changelog_pair(), pair);
}

// Startup can load the base before its companion. A missing map entry alone
// cannot authorize overwriting the persisted header or acknowledging cleanup.
static Status check_changelog_companion_absent(Tablet* base, const ChangelogPairPB& pair,
                                               bool allow_shutdown) {
    auto* dir = base->data_dir();
    if (dir->path_hash() != static_cast<size_t>(pair.path_hash())) {
        return Status::Aborted("Changelog companion path changed");
    }
    TabletMetaPB disk;
    auto st = read_cleanup_header(dir, pair, &disk);
    if (st.is<META_KEY_NOT_FOUND>()) {
        return Status::OK();
    }
    RETURN_IF_ERROR(st);
    if (allow_shutdown && disk.tablet_state() == PB_SHUTDOWN &&
        disk.table_id() == base->table_id() && disk.partition_id() == base->partition_id() &&
        owns_cleanup_history(disk, base->tablet_uid(), base->schema_hash())) {
        return Status::OK();
    }
    return Status::Aborted("Changelog companion still present on disk");
}

static Status parse_changelog_pair(const TChangelogPairRequest& op, ChangelogPairPB* identity) {
    const auto& req = op.companion;
    if (!op.__isset.companion || !op.__isset.action || !op.__isset.path_hash ||
        !op.__isset.job_id || !op.__isset.period_id || !op.__isset.base_replica_id ||
        !req.__isset.tablet_role || req.tablet_role != TTabletRole::TABLET_ROLE_CHANGELOG ||
        !req.__isset.base_tablet_id || !req.__isset.base_schema_hash || !req.__isset.version ||
        !req.__isset.table_id || !req.__isset.partition_id || !req.__isset.replica_id ||
        req.in_restore_mode || req.is_eco_mode || req.tablet_schema.columns.empty() ||
        req.table_id <= 0 || req.partition_id <= 0) {
        return Status::InvalidArgument("Invalid changelog companion request");
    }
    // The original version is part of the ownership token, even on a retry.
    if (op.__isset.catch_up_version != (op.action == TChangelogPairAction::CATCH_UP) ||
        (op.__isset.catch_up_version &&
         (op.catch_up_version < req.version ||
          op.catch_up_version == std::numeric_limits<int64_t>::max()))) {
        return Status::InvalidArgument("Invalid changelog catch-up version");
    }
    identity->set_job_id(op.job_id);
    identity->set_period_id(op.period_id);
    identity->set_base_tablet_id(req.base_tablet_id);
    identity->set_base_replica_id(op.base_replica_id);
    identity->set_companion_tablet_id(req.tablet_id);
    identity->set_companion_replica_id(req.replica_id);
    identity->set_path_hash(op.path_hash);
    identity->set_schema_hash(req.tablet_schema.schema_hash);
    identity->set_start_version(req.version);
    switch (op.action) {
    case TChangelogPairAction::CATCH_UP:
    case TChangelogPairAction::PREPARE:
        identity->set_phase(ChangelogPairPB::PREPARED);
        break;
    case TChangelogPairAction::PUBLISH:
        identity->set_phase(ChangelogPairPB::PUBLISHED);
        break;
    case TChangelogPairAction::CANCEL:
        identity->set_phase(ChangelogPairPB::CANCELLED);
        break;
    default:
        return Status::InvalidArgument("Unknown changelog pair action");
    }

    if (!changelog_pair::valid(*identity)) {
        return Status::InvalidArgument("Invalid changelog pair identity");
    }
    return Status::OK();
}

// Read the previous intent without holding the base header during the disk lookup.
// The base transition registration prevents another job from replacing it.
static Status get_pending_changelog_cleanup(Tablet* base, int64_t destination_id,
                                            std::optional<ChangelogPairPB>* pending) {
    std::shared_lock lock(base->get_header_lock(), std::try_to_lock);
    if (!lock) {
        return Status::Aborted("Base tablet busy");
    }
    const auto& previous = base->tablet_meta()->changelog_pair();
    if (previous && previous->phase() == ChangelogPairPB::CANCELLED &&
        previous->companion_tablet_id() != destination_id) {
        if (!changelog_pair::valid(*previous)) {
            return Status::Aborted("Incomplete changelog cancellation");
        }
        *pending = previous;
    }
    return Status::OK();
}

// Callers pin the corresponding tablet header while checking ownership.
static Status check_changelog_companion(const TCreateTabletReq& req,
                                        const ChangelogPairPB& identity, DataDir* dir,
                                        Tablet* companion) {
    const auto& tag = companion->tablet_meta()->changelog_pair();
    if (!companion->is_used() || !tag || !changelog_pair::matches(*tag, identity) ||
        tag->phase() != ChangelogPairPB::PREPARED ||
        !companion->tablet_meta()->is_changelog_tablet() ||
        companion->tablet_meta()->changelog_tablet_id() != 0 ||
        companion->replica_id() != req.replica_id || companion->table_id() != req.table_id ||
        companion->partition_id() != req.partition_id ||
        companion->schema_hash() != req.tablet_schema.schema_hash || companion->data_dir() != dir ||
        companion->tablet_state() != TabletState::TABLET_RUNNING) {
        return Status::Aborted("Unrelated or unavailable changelog companion");
    }
    return Status::OK();
}

static Status check_changelog_base(const TChangelogPairRequest& op, Tablet* base) {
    const auto& req = op.companion;
    if (base->tablet_state() != TabletState::TABLET_RUNNING ||
        base->replica_id() != op.base_replica_id || base->table_id() != req.table_id ||
        base->partition_id() != req.partition_id || base->schema_hash() != req.base_schema_hash ||
        base->tablet_meta()->is_changelog_tablet()) {
        return Status::Aborted("Base replica unavailable or changed");
    }
    return Status::OK();
}

// The preparation protocol can only certify empty history. A stamped source rowset
// after the frozen start contradicts that claim, including a compacted range that
// straddles the boundary. A missing stamp alone never proves event completeness.
static bool conflicts_with_empty_history(const Version& version, const RowsetSharedPtr& rows,
                                         int64_t start_version) {
    if (version.second <= start_version || !rows->rowset_meta()->has_commit_tso()) {
        return false;
    }
    const auto tso = rows->commit_tso();
    return tso.start_tso() != -1 || tso.end_tso() != -1;
}

// The empty prefix can be followed only by receipts from this unpublished job.
// CATCH_UP may acknowledge that prefix again but must never fill over events.
// PUBLISH still requires a separate completeness proof and refuses this suffix.
static Status check_prepared_history(Tablet* companion, const ChangelogPairPB& pair,
                                     bool allow_events, Versions* versions = nullptr,
                                     int64_t* frozen_prefix = nullptr,
                                     const changelog_pair::ActivationTail* tail = nullptr) {
    PUniqueId uid;
    uid.set_hi(companion->tablet_uid().hi);
    uid.set_lo(companion->tablet_uid().lo);
    std::map<int64_t, const PStagedEventReceipt*> events;
    int64_t prefix_end = -1;
    for (const auto& [version, rowset] : companion->rowset_map()) {
        if (tail && version.first > tail->cut()) {
            // These versions have independent group and publication evidence.
            if (version.first != version.second ||
                !tail->live(rowset->rowset_meta()->get_rowset_pb(true), true)) {
                return Status::Aborted("Changed visible changelog companion");
            }
            continue;
        }
        if (const auto* proof = rowset->rowset_meta()->staged_event()) {
            if (!allow_events || version.first != proof->version() || version.second != version.first ||
                !changelog_pair::owns_private_event(rowset->rowset_meta()->get_rowset_pb(true),
                                                    pair, uid, companion->table_id(),
                                                    companion->partition_id()) ||
                !events.emplace(version.first, proof).second) {
                return Status::Aborted("Foreign private changelog event");
            }
        } else {
            if (rowset->rowset_meta_state() != VISIBLE || !rowset->empty() || rowset->num_rows() != 0 ||
                rowset->num_segments() != 0 || rowset->rowset_meta()->has_delete_predicate() ||
                conflicts_with_empty_history(version, rowset, pair.start_version())) {
                return Status::Aborted("Changelog companion has unverified event history");
            }
            prefix_end = std::max(prefix_end, version.second);
        }
        if (versions) {
            versions->push_back(version);
        }
    }
    if (!events.empty()) {
        int64_t last = prefix_end;
        int64_t tso = 0;
        const auto lower = events.begin()->second->lower_bound();
        for (const auto& [version, proof] : events) {
            if (last >= version || version - 1 != last || proof->prefix_version() != prefix_end ||
                proof->lower_bound() != lower || proof->event_tso() <= tso) {
                return Status::Aborted("Non-contiguous private changelog events");
            }
            last = version;
            tso = proof->event_tso();
        }
        if (frozen_prefix) {
            *frozen_prefix = prefix_end;
        }
    }
    return Status::OK();
}

// Call with the companion header pinned, or on a detached shutdown object.
// Match receipts in both directions before a live save can overwrite disk-only
// data. Reloaded SHUTDOWN tablets have meta but no initialized rowset map.
static bool matches_cleanup_copy(Tablet* tablet, const TabletMetaPB& disk,
                                 const changelog_pair::ActivationTail* tail = nullptr) {
    const auto& meta = tablet->tablet_meta();
    if (!(tablet->tablet_uid() == disk.tablet_uid()) || meta->shard_id() != disk.shard_id() ||
        tablet->table_id() != disk.table_id() || tablet->partition_id() != disk.partition_id() ||
        !meta->all_stale_rs_metas().empty()) {
        return false;
    }
    const auto& live = meta->all_rs_metas();
    size_t events = 0;
    for (const auto& row : disk.rs_metas()) {
        auto it = live.find(Version(row.start_version(), row.end_version()));
        if (it == live.end() || it->second->rowset_id().to_string() != row.rowset_id_v2()) {
            return false;
        }
        if (row.has_staged_event()) {
            const auto* receipt = it->second->staged_event();
            if (!receipt || receipt->SerializeAsString() != row.staged_event().SerializeAsString()) {
                return false;
            }
            ++events;
        }
    }
    for (const auto& [version, row] : live) {
        if (tail && version.first > tail->cut()) {
            if (version.first != version.second || !tail->live(row->get_rowset_pb(true), true)) {
                return false;
            }
            continue;
        }
        if (row->staged_event()) {
            if (events == 0) {
                return false;
            }
            --events;
        } else if (!row->empty() || row->num_rows() || row->num_segments() ||
                   row->has_delete_predicate() || row->rowset_state() != VISIBLE) {
            return false;
        }
    }
    return events == 0;
}

static Status verify_live_private_history(Tablet* tablet, const ChangelogPairPB& pair,
                                        const TabletMetaPB& disk, Tablet* base) {
    if (disk.tablet_state() != PB_RUNNING || !changelog_pair::matches(disk.changelog_pair(), pair) ||
        !owns_cleanup_history(disk, base->tablet_uid(), base->schema_hash()) ||
        !matches_cleanup_copy(tablet, disk)) {
        return Status::Aborted("Unverified changelog cleanup history");
    }
    return check_prepared_history(tablet, pair, true);
}

// A lost singleton is insufficient. Require exactly one checkpointed range covering
// the requested version. Do this scan outside both headers, including on large bases.
static const RowsetMetaPB* compacted_source(const TabletMetaPB& owner, int64_t version) {
    const RowsetMetaPB* found = nullptr;
    for (const auto& row : owner.rs_metas()) {
        if (!row.has_start_version() || !row.has_end_version() || row.start_version() < 0 ||
            row.start_version() > row.end_version()) {
            return nullptr;
        }
        if (row.start_version() <= version && version <= row.end_version()) {
            if (found || row.start_version() == row.end_version() || row.rowset_id_v2().empty() ||
                !row.has_rowset_state() || row.rowset_state() != VISIBLE || row.is_recycled() ||
                row.has_staged_event() || row.has_changelog_group()) {
                return nullptr;
            }
            found = &row;
        }
    }
    return found;
}

// A completed install survives base compaction. The source rowset can be stale
// or gone, but the two tablet incarnations and their durable decisions must agree.
// Call under the transition registrations and companion migration pin. No shard
// or tablet header lock is held across the owner lookup.
static Status verify_live_event_owner(Tablet* base, Tablet* companion, const TabletMetaPB& disk,
                                      bool cancelling, int64_t compacted_version = 0) {
    TabletMetaPB owner;
    RETURN_IF_ERROR(read_cleanup_owner(companion, disk, &owner));
    const auto* range = compacted_version ? compacted_source(owner, compacted_version) : nullptr;
    if (compacted_version && !range) {
        return Status::Aborted("Missing or ambiguous compacted source");
    }
    const auto& pair = disk.changelog_pair();
    const auto& saved = owner.changelog_pair();
    std::shared_lock lock(base->get_header_lock(), std::try_to_lock);
    if (!lock) {
        return Status::Aborted("Busy private event owner");
    }
    const auto& meta = base->tablet_meta();
    const auto& live = meta->changelog_pair();
    if (!live || !changelog_pair::matches(*live, pair) || !changelog_pair::matches(saved, pair) ||
        live->phase() != saved.phase() ||
        (saved.phase() != ChangelogPairPB::PREPARED &&
         !(cancelling && saved.phase() == ChangelogPairPB::CANCELLED)) ||
        owner.tablet_state() != PB_RUNNING || base->tablet_state() != TabletState::TABLET_RUNNING ||
        owner.changelog_tablet_id() != 0 || meta->changelog_tablet_id() != 0 ||
        !base->is_used() || base->is_changelog_tablet() || base->data_dir() != companion->data_dir() ||
        owner.tablet_id() != base->tablet_id() || owner.replica_id() != base->replica_id() ||
        owner.table_id() != base->table_id() || owner.partition_id() != base->partition_id() ||
        owner.schema_hash() != base->schema_hash() || owner.shard_id() != meta->shard_id() ||
        !(base->tablet_uid() == owner.tablet_uid())) {
        return Status::Aborted("Changed private event owner");
    }
    if (range) {
        Version span(range->start_version(), range->end_version());
        auto rows = base->get_rowset_by_version(span);
        if (!rows || rows->rowset_meta_state() != VISIBLE ||
            rows->rowset_id().to_string() != range->rowset_id_v2() ||
            base->get_rowset_by_version({compacted_version, compacted_version}) ||
            conflicts_with_empty_history(span, rows, pair.start_version())) {
            return Status::Aborted("Compacted source no longer matches disk");
        }
    }
    return Status::OK();
}

// Check ranges instead of enumerating missing versions. A single out-of-order
// rowset at version N must not allocate N entries or hide a gap before N.
static bool covers_changelog_prefix(Versions& versions, int64_t target) {
    std::sort(versions.begin(), versions.end(),
              [](const Version& a, const Version& b) { return a.first < b.first; });
    int64_t end = -1;
    for (const auto& version : versions) {
        if (end >= target || version.first != end + 1 || version.second < version.first) {
            return false;
        }
        end = version.second;
    }
    return end >= target;
}

// Caller holds the tablet header. Check only the requested prefix: newer base
// writes need not wait for PREPARE. The clone helper materializes one entry per
// missing version under this lock and treats non-visible metadata as coverage.
static bool has_visible_changelog_prefix(Tablet* tablet, int64_t target) {
    const auto& metadata = tablet->tablet_meta()->all_rs_metas();
    const auto& live = tablet->rowset_map();
    Versions versions;
    versions.reserve(live.size());
    for (const auto& [version, rows] : live) {
        if (version.first > target) {
            continue;
        }
        auto it = metadata.find(version);
        if (!rows || rows->rowset_meta_state() != VISIBLE || rows->version() != version ||
            it == metadata.end() || !it->second || it->second->rowset_state() != VISIBLE ||
            it->second->version() != version || it->second->rowset_id() != rows->rowset_id()) {
            return false;
        }
        versions.push_back(version);
    }
    // Exclude a different prefix represented only in the header, including an
    // overlapping range. A missing or uncommitted later version is immaterial.
    const auto count = std::count_if(metadata.begin(), metadata.end(), [target](const auto& entry) {
        return entry.first.first <= target;
    });
    return versions.size() == static_cast<size_t>(count) && covers_changelog_prefix(versions, target);
}

// A synced intent may outlive a busy installation or a lost reply. Read it
// outside tablet locks. The transition registration excludes a new decision.
Status TabletManager::_resume_preparation(Tablet* base, const ChangelogPreparationPB* synced) {
    std::optional<ChangelogPreparationPB> pending;
    if (!synced) {
        PUniqueId uid;
        {
            std::shared_lock header(base->get_header_lock(), std::try_to_lock);
            if (!header) {
                return Status::Aborted("Busy changelog preparation owner");
            }
            if (base->is_changelog_tablet()) {
                return Status::OK();
            }
            uid = base->tablet_uid().to_proto();
        }
        RETURN_IF_ERROR(TabletMetaManager::read_preparation(base->data_dir(), base->tablet_id(),
                                                            uid, &pending));
        if (!pending) {
            return Status::OK();
        }
        // Cold load has already applied the full chain. With both transition
        // registrations held, only the final live installation can be pending.
        // Discard the verified prefix before acquiring any tablet lock.
        if (int count = pending->pending_size(); count > 0) {
            *pending->mutable_previous() = pending->pending(count - 1);
            pending->clear_pending();
            pending->set_verified_move(pending->has_initial_migration() &&
                                       pending->previous().path_hash() !=
                                               pending->prepared().path_hash());
            pending->clear_initial_migration();
        }
        synced = &*pending;
    }
    // Never wait for a checkpoint or publish. Only the switch has to retry.
    std::unique_lock header(base->get_header_lock(), std::try_to_lock);
    if (!header || !base->is_used() || base->tablet_state() != TabletState::TABLET_RUNNING ||
        base->is_changelog_tablet()) {
        return Status::Aborted("Unavailable changelog preparation owner");
    }
    const auto& meta = base->tablet_meta();
    std::unique_lock metadata(meta->_meta_lock, std::try_to_lock);
    if (!metadata) {
        return Status::Aborted("Changelog preparation checkpoint busy");
    }
    TabletMetaPB owner;
    *owner.mutable_tablet_uid() = base->tablet_uid().to_proto();
    owner.set_table_id(base->table_id());
    owner.set_partition_id(base->partition_id());
    owner.set_tablet_id(base->tablet_id());
    owner.set_replica_id(base->replica_id());
    owner.set_schema_hash(base->schema_hash());
    owner.set_tablet_state(PB_RUNNING);
    owner.set_tablet_role(TABLET_ROLE_DATA);
    owner.set_in_restore_mode(meta->in_restore_mode());
    owner.set_changelog_tablet_id(meta->changelog_tablet_id());
    if (meta->_changelog_migration) {
        *owner.mutable_changelog_migration() = *meta->_changelog_migration;
    }
    if (meta->changelog_pair()) {
        *owner.mutable_changelog_pair() = *meta->changelog_pair();
    }
    using State = changelog_pair::PreparationState;
    auto state = changelog_pair::resolve_preparation(*synced, owner, base->data_dir()->path_hash());
    if (state == State::CONFLICT || (!pending && state == State::SUPERSEDED)) {
        return Status::Aborted("Changelog preparation superseded or conflicting");
    }
    if (state == State::INSTALL) {
        meta->set_changelog_pair(synced->prepared());
    }
    return Status::OK();
}

static Status record_changelog_decision(const TChangelogPairRequest& op,
                                        const ChangelogPairPB& identity, Tablet* base,
                                        Tablet* companion, bool pending_companion_write,
                                        const ChangelogPairPB* swept_origin,
                                        std::optional<ChangelogPreparationPB>* prepare) {
    using changelog_pair::Decision;
    const auto& req = op.companion;
    auto* dir = base->data_dir();
    // Keep the companion stable through the decision, including the version
    // check. Release both headers before creating or dropping a tablet.
    Status empty_history = Status::OK();
    std::shared_lock<BthreadSharedMutex> companion_lock;
    if (companion) {
        companion_lock = std::shared_lock(companion->get_header_lock(), std::try_to_lock);
        if (!companion_lock) {
            return Status::Aborted("Changelog companion busy");
        }
        RETURN_IF_ERROR(check_changelog_companion(req, identity, dir, companion));
        empty_history = check_prepared_history(companion, identity,
                                               op.action != TChangelogPairAction::PUBLISH);
    }
    std::unique_lock base_lock(base->get_header_lock(), std::try_to_lock);
    if (!base_lock) {
        return Status::Aborted("Base tablet busy");
    }
    RETURN_IF_ERROR(check_changelog_base(op, base));
    const auto& meta = base->tablet_meta();
    auto decision = changelog_pair::decide(meta->changelog_pair(), meta->changelog_tablet_id(),
                                           identity, companion != nullptr, swept_origin);
    if (decision == Decision::REJECT ||
        (meta->changelog_pair() && meta->changelog_pair()->has_activation())) {
        return Status::Aborted("Stale or conflicting changelog pair");
    }
    // A lost publish reply may be retried after legitimate events have arrived.
    // Only a durable, matching PUBLISHED decision can skip the empty-history check.
    if (decision != Decision::REPLAY || op.action != TChangelogPairAction::PUBLISH) {
        if (pending_companion_write) {
            return Status::Aborted("Changelog companion still attached to a transaction");
        }
        RETURN_IF_ERROR(empty_history);
    }
    // Never reserve a job on a full disk. Cancellation must still be able
    // to reclaim space, and an acknowledged publication is already final.
    if (op.action == TChangelogPairAction::PREPARE || decision == Decision::PUBLISH) {
        if (dir->reach_capacity_limit(0)) {
            return Status::Aborted("Base disk full for changelog pair");
        }
        // E.g. versions [0,5] and [7,7] do not prove a start at 7. PREPARE
        // may lag the base, but the first PUBLISH must have caught up.
        const auto end = base->max_version_unlocked();
        const auto required = decision == Decision::PUBLISH ? end : req.version;
        if (end < req.version || !has_visible_changelog_prefix(base, required)) {
            return Status::Aborted("Base replica has not reached a continuous version");
        }
        // An older BE might already have acknowledged an empty range. Do not
        // accept it on first publication. A committed decision remains replayable.
        if (decision == Decision::PUBLISH) {
            for (const auto& [version, rows] : base->rowset_map()) {
                if (conflicts_with_empty_history(version, rows, identity.start_version())) {
                    return Status::Aborted(
                            "Timestamped write conflicts with empty changelog history");
                }
            }
        }
        if (companion) {
            const auto staged_end = companion->max_version_unlocked();
            if (staged_end < required || staged_end > end ||
                !has_visible_changelog_prefix(companion, required)) {
                return Status::Aborted("Inconsistent changelog companion versions");
            }
        }
    }
    if (decision == Decision::PREPARE || decision == Decision::CANCEL) {
        // Retry after a failed child Put reuses the original durable intent.
        // An early cancellation must also fence a subsequent late PREPARE.
        const auto& previous = meta->changelog_pair();
        if (decision == Decision::CANCEL || !previous ||
            previous->phase() != ChangelogPairPB::PREPARED) {
            auto& record = prepare->emplace();
            *record.mutable_base_uid() = base->tablet_uid().to_proto();
            record.set_table_id(base->table_id());
            record.set_partition_id(base->partition_id());
            record.set_base_schema_hash(base->schema_hash());
            *record.mutable_prepared() = identity;
            if (previous) {
                *record.mutable_previous() = *previous;
            }
            record.set_verified_move(swept_origin != nullptr);
        }
    } else if (decision != Decision::REPLAY) {
        RETURN_IF_ERROR(meta->save_changelog_pair(dir, identity));
    }
    return Status::OK();
}

static Status check_changelog_source(const TChangelogPairRequest& op,
                                     const ChangelogPairPB& identity, Tablet* base,
                                     int64_t target) {
    Versions versions;
    {
        std::shared_lock lock(base->get_header_lock(), std::try_to_lock);
        if (!lock) {
            return Status::Aborted("Base tablet busy");
        }
        RETURN_IF_ERROR(check_changelog_base(op, base));
        const auto& meta = base->tablet_meta();
        const auto& pair = meta->changelog_pair();
        if (meta->changelog_tablet_id() != 0 || !pair ||
            pair->phase() != ChangelogPairPB::PREPARED ||
            !changelog_pair::matches(*pair, identity)) {
            return Status::Aborted("Changelog pair is no longer prepared");
        }
        // Only snapshot visible versions. Sorting and all destination I/O happen
        // after releasing the base header, so a writer can publish the next version.
        versions.reserve(base->rowset_map().size());
        for (const auto& [version, rowset] : base->rowset_map()) {
            if (version.first <= target && rowset->rowset_meta_state() == VISIBLE) {
                if (conflicts_with_empty_history(version, rowset, identity.start_version())) {
                    return Status::Aborted("Cannot fill changelog over timestamped version {}",
                                           version.second);
                }
                versions.push_back(version);
            }
        }
    }
    if (!covers_changelog_prefix(versions, target)) {
        return Status::Aborted("Base replica has not reached continuous version {}", target);
    }
    return Status::OK();
}

// Only the unpublished companion header is held here. Persist the new range
// before installing it in memory, so a failed save cannot become a successful retry.
static Status append_empty_changelog_range(Tablet* companion, const Version& version) {
    RowsetWriterContext context;
    context.version = version;
    context.rowset_state = VISIBLE;
    context.segments_overlap = OVERLAP_UNKNOWN;
    context.tablet_schema = companion->tablet_schema_unlocked();
    context.newest_write_timestamp = UnixSeconds();
    auto writer = DORIS_TRY(companion->create_rowset_writer(context, false));
    RETURN_IF_ERROR(writer->flush());
    RowsetSharedPtr empty;
    RETURN_IF_ERROR(writer->build(empty));

    TabletMetaPB header;
    companion->tablet_meta()->to_meta_pb(&header, false);
    empty->rowset_meta()->to_rowset_pb(header.add_rs_metas());
    std::string bytes;
    if (!header.SerializeToString(&bytes)) {
        return Status::InternalError("Failed to serialize changelog catch-up header");
    }
    TEST_SYNC_POINT_RETURN_WITH_VALUE("TabletManager::catch_up:before_save", Status::OK());
    const auto key = fmt::format("{}{}_{}", HEADER_PREFIX, companion->tablet_id(),
                                 companion->schema_hash());
    RETURN_IF_ERROR(companion->data_dir()->get_meta()->put(
            ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX, key, bytes, true));
    std::vector<RowsetSharedPtr> additions {empty};
    std::vector<RowsetSharedPtr> removals;
    return companion->modify_rowsets(additions, removals);
}

static Status inspect_companion_writes(StorageEngine& engine, Tablet* tablet, bool allow_visible,
                                       bool* pending);

static Status catch_up_changelog_pair(StorageEngine& engine, const TChangelogPairRequest& op,
                                      const ChangelogPairPB& identity, Tablet* base,
                                      Tablet* companion) {
    // A lost install reply can leave an older map than the durable header.
    // Never save an empty range over such an event, even after the base was
    // compacted and no singleton source is available to derive it again.
    TabletMetaPB disk;
    RETURN_IF_ERROR(read_cleanup_header(companion->data_dir(), identity, &disk));
    const bool installed = has_private_receipt(disk);
    // The FE also uses an equal bound to confirm each replica at its original
    // start. A live empty map alone cannot certify a durable prepared prefix.
    const bool at_start = op.catch_up_version == identity.start_version();
    std::unique_lock<std::shared_timed_mutex> pin;
    if (installed || at_start) {
        pin = std::unique_lock(companion->get_migration_lock(), std::try_to_lock);
        if (!pin) {
            return Status::Aborted("Busy private event history");
        }
        RETURN_IF_ERROR(verify_live_event_owner(base, companion, disk, false));
        if (at_start) {
            bool pending = false;
            RETURN_IF_ERROR(inspect_companion_writes(engine, companion, false, &pending));
            if (pending) {
                return Status::Aborted("Pending changelog write at start version");
            }
        }
    }
    std::unique_lock lock(companion->get_header_lock(), std::try_to_lock);
    if (!lock) {
        return Status::Aborted("Changelog companion busy");
    }
    RETURN_IF_ERROR(check_changelog_companion(op.companion, identity, base->data_dir(), companion));
    const auto current = companion->max_version_unlocked();
    Versions versions;
    int64_t frozen = -1;
    RETURN_IF_ERROR(check_prepared_history(companion, identity, true, &versions, &frozen));
    if (installed != (frozen >= 0) ||
        ((installed || at_start) &&
         (disk.tablet_state() != PB_RUNNING ||
          !owns_cleanup_history(disk, base->tablet_uid(), base->schema_hash()) ||
          !matches_cleanup_copy(companion, disk)))) {
        return Status::Aborted("Prepared catch-up history differs from disk");
    }
    if (at_start) {
        if (versions.size() != static_cast<size_t>(disk.rs_metas_size()) ||
            versions.size() != companion->tablet_meta()->all_rs_metas().size()) {
            return Status::Aborted("Incomplete durable changelog prefix");
        }
        for (const auto& row : disk.rs_metas()) {
            auto live = companion->get_rowset_by_version({row.start_version(), row.end_version()});
            if (!live || live->rowset_id().to_string() != row.rowset_id_v2() ||
                live->rowset_meta()->get_rowset_pb(true).has_staged_changelog()) {
                return Status::Aborted("Changed prepared changelog rowset");
            }
        }
    }
    if (frozen >= 0 && op.catch_up_version > frozen) {
        return Status::Aborted("Cannot extend an empty prefix through private events");
    }
    if (current < identity.start_version() || !covers_changelog_prefix(versions, current)) {
        return Status::Aborted("Incomplete prepared changelog history");
    }
    // Even an old retry must prove ownership and continuity before acknowledging it.
    const auto target = frozen >= 0 ? frozen : std::max(current, op.catch_up_version);
    RETURN_IF_ERROR(check_changelog_source(op, identity, base, target));
    if (current >= op.catch_up_version) {
        return Status::OK();
    }
    if (companion->data_dir()->reach_capacity_limit(0)) {
        return Status::Aborted("Companion disk full for changelog catch-up");
    }
    return append_empty_changelog_range(companion, Version(current + 1, op.catch_up_version));
}

// Caller pins registration with the exclusive migration lock. Never look up transactions
// or read RocksDB under a tablet map shard or header. A COMMITTED companion can survive
// restart without an in-memory transaction when the base link was never published.
static Status check_companion_rowsets(Tablet* tablet, bool allow_visible) {
    const auto prefix = ROWSET_PREFIX + tablet->tablet_uid().to_string() + "_";
    bool unresolved = false;
    RETURN_IF_ERROR(tablet->data_dir()->get_meta()->iterate(
            ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX, prefix,
            [&](std::string_view, std::string_view value) {
                // A published companion retains its PREPARED tag. Ordinary DROP can reclaim
                // its visible history and migration copies it. Switch decisions veto all keys.
                if (allow_visible && value.size() <= std::numeric_limits<int>::max()) {
                    RowsetMetaPB row;
                    if (row.ParseFromArray(value.data(), static_cast<int>(value.size())) &&
                        row.has_rowset_state() && row.rowset_state() == RowsetStatePB::VISIBLE) {
                        return true;
                    }
                }
                unresolved = true;
                return false;
            }));
    if (unresolved) {
        return Status::Aborted("Unresolved durable changelog rowset on tablet {}", tablet->tablet_id());
    }
    return Status::OK();
}

static Status inspect_companion_writes(StorageEngine& engine, Tablet* tablet, bool allow_visible,
                                       bool* pending) {
    int64_t partition_id = 0;
    std::set<int64_t> txns;
    engine.txn_manager()->get_tablet_related_txns(tablet->tablet_id(), tablet->tablet_uid(),
                                                  &partition_id, &txns);
    *pending = !txns.empty();
    return check_companion_rowsets(tablet, allow_visible);
}

namespace changelog_pair {

// Match the original, successful source observation, not a new observation of
// a compacted range. The request cannot supply a replacement event rowset.
static bool matches_installed_request(const TChangelogInspectRequest& req,
                                      const TChangelogDeriveRequest* command,
                                      const PStagedEventReceipt& proof) {
    const auto& f = req.__isset;
    const auto& wire = req.plan;
    const auto& fields = wire.__isset;
    const auto& source = proof.source();
    const auto& plan = source.plan();
    const auto& pair = proof.pair();
    if (command) {
        const auto& observed = command->source;
        auto same_uid = [](const TUniqueId& id, const PUniqueId& uid) {
            return id.hi == uid.hi() && id.lo == uid.lo();
        };
        if (!command->__isset.source || !command->__isset.prefix_version ||
            !command->__isset.lower_bound || !command->__isset.event_tso ||
            command->prefix_version != proof.prefix_version() ||
            command->lower_bound != proof.lower_bound() || command->event_tso != proof.event_tso() ||
            !observed.__isset.status || observed.status.status_code != TStatusCode::OK ||
            !observed.__isset.observed || !(observed.observed == req) || !observed.__isset.base_uid ||
            !observed.__isset.companion_uid || !observed.__isset.load_id || !observed.__isset.rowset_id ||
            !same_uid(observed.base_uid, source.tablet_uid()) ||
            !same_uid(observed.companion_uid, proof.companion_uid()) ||
            !same_uid(observed.load_id, source.load_id()) || observed.rowset_id != source.rowset_id()) {
            return false;
        }
    }
    PChangelogWriteColumnMappings mapping;
    return !f.dispatch &&
           f.backend_id && req.backend_id > 0 && req.backend_id == BackendOptions::get_backend_id() &&
           f.visible_version && req.visible_version == proof.version() &&
           f.base_only && req.base_only && !f.commit_tso &&
           f.partition_id && req.partition_id == source.partition_id() &&
           f.base_schema_hash && req.base_schema_hash == source.schema_hash() &&
           f.base_tablet_id && req.base_tablet_id == pair.base_tablet_id() &&
           f.base_replica_id && req.base_replica_id == pair.base_replica_id() &&
           f.companion_tablet_id && req.companion_tablet_id == pair.companion_tablet_id() &&
           f.companion_replica_id && req.companion_replica_id == pair.companion_replica_id() &&
           f.start_version && req.start_version == pair.start_version() &&
           f.path_hash && req.path_hash == pair.path_hash() &&
           f.schema_hash && req.schema_hash == pair.schema_hash() &&
           f.plan && fields.db_id && wire.db_id == plan.db_id() &&
           fields.table_id && wire.table_id == plan.table_id() &&
           fields.job_id && wire.job_id == plan.job_id() &&
           fields.write_txn_id && wire.write_txn_id == plan.write_txn_id() &&
           fields.schema_version && wire.schema_version == plan.schema_version() &&
           fields.source_period_id && wire.source_period_id == plan.source_period_id() &&
           fields.target_period_id && wire.target_period_id == plan.target_period_id() &&
           fields.source_index_id && wire.source_index_id == plan.source_index_id() &&
           fields.companion_index_id && wire.companion_index_id == plan.companion_index_id() &&
           fields.mapping && changelog::mapping_from_thrift(wire.mapping, &mapping).ok() &&
           mapping.SerializeAsString() == plan.mapping().SerializeAsString();
}

} // namespace changelog_pair

// Read-only recovery for an already installed private event. Never generate an
// event, publish a pair, or treat absence of a source version as a receipt.
Status TabletManager::read_compacted_event(const TChangelogInspectRequest& req,
                                           const TChangelogDeriveRequest* command,
                                           PStagedEventReceipt* receipt) {
    if (!receipt) {
        return Status::InvalidArgument("Missing private receipt output");
    }
    receipt->Clear();
    if (!req.__isset.base_tablet_id || !req.__isset.companion_tablet_id ||
        req.base_tablet_id <= 0 || req.companion_tablet_id <= 0 ||
        req.base_tablet_id == req.companion_tablet_id || !req.__isset.visible_version ||
        req.visible_version <= 0) {
        return Status::InvalidArgument("Invalid installed event request");
    }
    const std::string reason = "read installed changelog event";
    RETURN_IF_ERROR(register_transition_tablet(req.base_tablet_id, reason));
    Defer release_base([&] { unregister_transition_tablet(req.base_tablet_id, reason); });
    RETURN_IF_ERROR(register_transition_tablet(req.companion_tablet_id, reason));
    Defer release_child([&] { unregister_transition_tablet(req.companion_tablet_id, reason); });
    auto base = get_tablet(req.base_tablet_id);
    auto child = get_tablet(req.companion_tablet_id);
    if (!base || !child || base->data_dir() != child->data_dir() || !child->is_used()) {
        return Status::Aborted("Missing installed event pair");
    }
    std::unique_lock pin(child->get_migration_lock(), std::try_to_lock);
    if (!pin) {
        return Status::Aborted("Busy installed event destination");
    }
    ChangelogPairPB pair;
    {
        std::shared_lock header(child->get_header_lock(), std::try_to_lock);
        if (!header || !child->tablet_meta()->changelog_pair()) {
            return Status::Aborted("No private event identity");
        }
        pair = *child->tablet_meta()->changelog_pair();
    }
    if (!changelog_pair::valid(pair) || pair.phase() != ChangelogPairPB::PREPARED ||
        pair.base_tablet_id() != req.base_tablet_id || pair.companion_tablet_id() != child->tablet_id() ||
        pair.companion_replica_id() != child->replica_id() || pair.schema_hash() != child->schema_hash()) {
        return Status::Aborted("Wrong installed event pair");
    }
    TabletMetaPB disk;
    RETURN_IF_ERROR(read_cleanup_header(child->data_dir(), pair, &disk));
    RETURN_IF_ERROR(verify_live_event_owner(base.get(), child.get(), disk, false, req.visible_version));
    RETURN_IF_ERROR(check_companion_rowsets(child.get(), false));
    RowsetSharedPtr rows;
    PStagedEventReceipt found;
    {
        std::shared_lock header(child->get_header_lock(), std::try_to_lock);
        if (!header || !child->is_changelog_tablet() ||
            child->tablet_state() != TabletState::TABLET_RUNNING ||
            child->tablet_meta()->changelog_tablet_id() != 0 ||
            !child->tablet_meta()->changelog_pair() ||
            child->tablet_meta()->changelog_pair()->phase() != ChangelogPairPB::PREPARED ||
            !changelog_pair::matches(*child->tablet_meta()->changelog_pair(), pair)) {
            return Status::Aborted("Changed installed event destination");
        }
        RETURN_IF_ERROR(verify_live_private_history(child.get(), pair, disk, base.get()));
        rows = child->get_rowset_by_version({req.visible_version, req.visible_version});
        const auto* proof = rows ? rows->rowset_meta()->staged_event() : nullptr;
        if (!proof || rows->rowset_id().to_string() != proof->event_rowset_id() ||
            !changelog_pair::matches_installed_request(req, command, *proof)) {
            return Status::Aborted("Installed event does not match original observation");
        }
        found = *proof;
    }
    if (!rows->check_rowset_segment()) {
        return Status::Aborted("Unreadable installed event");
    }
    *receipt = std::move(found);
    return Status::OK();
}

// A legacy PUBLISH never gets to infer a durable FE decision from local events.
static Status check_activation_scope(const TabletManager::ChangelogActivation& decision,
                                     const TChangelogPairRequest& op, const ChangelogPairPB& pair) {
    const auto& req = op.companion;
    const auto replica = decision.base_replicas.find(op.base_replica_id);
    const auto part = decision.partitions.find(req.partition_id);
    if (decision.version != 2 || decision.db_id <= 0 || decision.table_id != req.table_id ||
        decision.job_id != op.job_id || decision.job_id != op.period_id ||
        decision.source_period_id != 0 || decision.mapping.entries_size() == 0 ||
        decision.base_index_id <= 0 ||
        decision.companion_index_id <= 0 || decision.base_index_id == decision.companion_index_id ||
        decision.start_tso <= 0 || decision.start_tso == std::numeric_limits<int64_t>::max() ||
        replica == decision.base_replicas.end() || part == decision.partitions.end()) {
        return Status::Aborted("Missing or unrelated changelog activation");
    }
    const auto& placement = replica->second;
    const auto& range = part->second;
    if (placement.partition_id != req.partition_id || placement.backend_id <= 0 ||
        placement.backend_id != BackendOptions::get_backend_id() ||
        placement.base_schema_hash != req.base_schema_hash ||
        placement.prepared.phase() != ChangelogPairPB::PREPARED ||
        placement.prepared.has_activation() ||
        !changelog_pair::matches(placement.prepared, pair) ||
        range.frozen < pair.start_version() || range.committed < range.frozen ||
        range.committed == std::numeric_limits<int64_t>::max() ||
        placement.continuous_through != range.committed ||
        range.last_event_tso.has_value() != (range.committed > range.frozen) ||
        (range.last_event_tso && (*range.last_event_tso < decision.start_tso ||
                                  *range.last_event_tso == std::numeric_limits<int64_t>::max()))) {
        return Status::Aborted("Wrong changelog activation replica or range");
    }
    return changelog::validate_mapping(decision.mapping);
}

// Decode an independent FE lookup only. The incoming PUBLISH cannot supply this reply.
// An incomplete response, or a response from a different term or BE incarnation, is unusable.
std::shared_ptr<const TabletManager::ChangelogActivation> TabletManager::decode_changelog_activation(
        const TChangelogReplicaActivation& wire, int64_t leader_epoch, int64_t process_epoch,
        int64_t db_id, const TChangelogPairRequest& request) {
    const auto& f = wire.__isset;
    if (!f.activation_version || !f.leader_epoch || !f.backend_id || !f.process_epoch ||
        !f.path_hash || !f.db_id || !f.table_id || !f.job_id || !f.source_period_id ||
        !f.start_tso || !f.base_index_id || !f.companion_index_id || !f.base_replica_id ||
        !f.base_tablet_id || !f.mapping || !f.frozen || !f.committed || !f.continuous_through ||
        !f.partition_id || !f.companion_tablet_id || !f.companion_replica_id ||
        !f.base_schema_hash || !f.companion_schema_hash || !f.start_version ||
        leader_epoch <= 0 || wire.leader_epoch != leader_epoch || process_epoch <= 0 ||
        wire.process_epoch != process_epoch || wire.db_id != db_id ||
        request.action != TChangelogPairAction::PUBLISH) {
        return {};
    }
    ChangelogPairPB requested;
    if (!parse_changelog_pair(request, &requested).ok()) {
        return {};
    }
    auto decision = std::make_shared<ChangelogActivation>();
    decision->version = wire.activation_version;
    decision->db_id = wire.db_id;
    decision->table_id = wire.table_id;
    decision->job_id = wire.job_id;
    decision->source_period_id = wire.source_period_id;
    decision->start_tso = wire.start_tso;
    decision->base_index_id = wire.base_index_id;
    decision->companion_index_id = wire.companion_index_id;
    if (!changelog::mapping_from_thrift(wire.mapping, &decision->mapping).ok()) {
        return {};
    }
    auto& range = decision->partitions[wire.partition_id];
    range.frozen = wire.frozen;
    range.committed = wire.committed;
    if (f.last_event_tso) {
        range.last_event_tso = wire.last_event_tso;
    }
    auto& placement = decision->base_replicas[wire.base_replica_id];
    placement.partition_id = wire.partition_id;
    placement.backend_id = wire.backend_id;
    placement.base_schema_hash = wire.base_schema_hash;
    placement.continuous_through = wire.continuous_through;
    auto& pair = placement.prepared;
    pair.set_job_id(wire.job_id);
    pair.set_period_id(wire.job_id);
    pair.set_base_tablet_id(wire.base_tablet_id);
    pair.set_base_replica_id(wire.base_replica_id);
    pair.set_companion_tablet_id(wire.companion_tablet_id);
    pair.set_companion_replica_id(wire.companion_replica_id);
    pair.set_path_hash(wire.path_hash);
    pair.set_schema_hash(wire.companion_schema_hash);
    pair.set_start_version(wire.start_version);
    pair.set_phase(ChangelogPairPB::PREPARED);
    if (!check_activation_scope(*decision, request, requested).ok()) {
        return {};
    }
    return decision;
}

// Before checkpoint a visible base version may only have a standalone key.
// Admit the same version in both places only when its physical binding agrees.
struct PublishBaseRow {
    int64_t end;
    std::string id;
    std::string binding;
    std::optional<std::string> order;

    static std::optional<std::string> private_order(const RowsetMetaPB& row) {
        if (!row.has_staged_publish()) {
            return std::nullopt;
        }
        return row.staged_publish().SerializeAsString();
    }

    bool operator==(const PublishBaseRow&) const = default;
};

static Status read_publish_base_rows(Tablet* base, const TabletMetaPB& owner, int64_t through,
                                     std::map<int64_t, PublishBaseRow>* rows,
                                     changelog_pair::ActivationTail* tail) {
    if (owner.inc_rs_metas_size()) {
        return Status::Aborted("Ambiguous changelog base history");
    }
    const changelog_pair::CompactedPrefix prefix_history(owner);
    auto add = [&](const RowsetMetaPB& row, bool standalone) {
        if (row.end_version() > through ||
            (standalone && row.has_rowset_state() && row.rowset_state() == COMMITTED)) {
            return tail->add(row, false, standalone);
        }
        if (!tail->pending().disjoint(row)) {
            return false;
        }
        if (row.has_changelog_group() || !row.has_rowset_state() || row.rowset_state() != VISIBLE || !row.has_start_version() ||
            !row.has_end_version() || row.start_version() < 0 || row.end_version() > through ||
            row.end_version() < row.start_version() || row.rowset_id_v2().empty() ||
            row.is_recycled() || row.has_staged_event() ||
            (row.end_version() > owner.changelog_pair().start_version() && row.has_commit_tso() &&
             (row.commit_tso().start_tso() != -1 || row.commit_tso().end_tso() != -1)) ||
            (row.has_tablet_id() && row.tablet_id() != base->tablet_id()) ||
            (row.has_partition_id() && row.partition_id() != base->partition_id()) ||
            (row.has_tablet_uid() && !(base->tablet_uid() == row.tablet_uid()))) {
            return false;
        }
        // Preserve all pending and post-cut evidence checks above. A retired input is
        // never itself a source for the prefix or a substitute for its live replacement.
        if (standalone && prefix_history.retired(row)) {
            return true;
        }
        PublishBaseRow ref {row.end_version(), row.rowset_id_v2(),
                            row.staged_changelog().SerializeAsString(),
                            PublishBaseRow::private_order(row)};
        auto [it, fresh] = rows->emplace(row.start_version(), ref);
        return fresh || (standalone && it->second == ref);
    };
    for (const auto& row : owner.rs_metas()) {
        if (!add(row, false)) {
            return Status::Aborted("Invalid durable changelog base version");
        }
    }
    bool valid = true;
    auto prefix = ROWSET_PREFIX + base->tablet_uid().to_string() + "_";
    RETURN_IF_ERROR(base->data_dir()->get_meta()->iterate(
            ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX, prefix,
            [&](std::string_view key, std::string_view value) {
                RowsetMetaPB row;
                valid = value.size() <= std::numeric_limits<int>::max() &&
                        row.ParseFromArray(value.data(), static_cast<int>(value.size())) &&
                        key == prefix + row.rowset_id_v2() && row.has_tablet_uid() &&
                        row.has_tablet_id() && row.has_partition_id() && add(row, true);
                return valid;
            }));
    return valid ? Status::OK() : Status::Aborted("Unresolved changelog base write");
}

// During activation only, accept individual companion keys after the cut
// when the corresponding base and independent publication are durable too.
// Cancellation, catch-up and ordinary cleanup retain their existing vetoes.
static Status read_activation_tail(Tablet* child, TabletMetaPB* prefix_header,
                                   const ChangelogPairPB& published,
                                   changelog_pair::ActivationTail* tail) {
    if (!tail->split_child(prefix_header)) {
        return Status::Aborted("Conflicting checkpointed changelog suffix");
    }
    auto* meta = child->data_dir()->get_meta();
    const auto prefix = ROWSET_PREFIX + child->tablet_uid().to_string() + "_";
    bool valid = true;
    RETURN_IF_ERROR(meta->iterate(ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX, prefix,
            [&](std::string_view key, std::string_view value) {
                RowsetMetaPB row;
                valid = value.size() <= std::numeric_limits<int>::max() &&
                        row.ParseFromArray(value.data(), static_cast<int>(value.size())) &&
                        key == prefix + row.rowset_id_v2() && tail->add(row, true, true);
                return valid;
            }));
    if (!valid || !tail->verify(prefix_header->changelog_pair(), published.activation(),
                               *prefix_header, [&](const auto& a, const auto& b, auto* proof) {
                                   return changelog_pair::read_visible_publish(meta, a, b, proof).ok();
                               })) {
        return Status::Aborted("Unverified changelog publications after activation cut");
    }
    return Status::OK();
}

using LiveTail = std::map<int64_t, std::pair<RowsetSharedPtr, RowsetSharedPtr>>;

// Both headers are pinned. check_prepared_history orders the events and checks
// the empty prefix. The durable decision supplies the independent upper bound,
// frozen boundary and last TSO for this partition, including zero-row events.
static Status check_activation_history(const TabletManager::ChangelogActivation& decision,
                                       const ChangelogPairPB& pair, Tablet* base, Tablet* child,
                                       const TabletMetaPB& disk,
                                       const std::map<int64_t, PublishBaseRow>& persisted,
                                       const changelog_pair::ActivationTail& tail, LiveTail* visible,
                                       std::vector<RowsetSharedPtr>* events) {
    const auto& range = decision.partitions.at(child->partition_id());
    const auto end = range.committed;
    Versions source;
    for (const auto& [version, rows] : base->rowset_map()) {
        auto it = persisted.find(version.first);
        const auto live = rows->rowset_meta()->get_rowset_pb(true);
        if (version.first > end) {
            auto companion = child->get_rowset_by_version(version);
            if (version.first != version.second || !tail.live(live, false) || !companion ||
                !tail.live(companion->rowset_meta()->get_rowset_pb(true), true) ||
                !visible->emplace(version.first, std::make_pair(rows, companion)).second) {
                return Status::Aborted("Missing live changelog group after cut");
            }
            continue;
        }
        if (live.has_changelog_group() || it == persisted.end() ||
            it->second.end != version.second || it->second.id != rows->rowset_id().to_string() ||
            rows->rowset_meta_state() != VISIBLE || live.has_staged_event() ||
            it->second.binding != live.staged_changelog().SerializeAsString() ||
            it->second.order != PublishBaseRow::private_order(live) ||
            conflicts_with_empty_history(version, rows, pair.start_version())) {
            return Status::Aborted("Changed changelog activation source");
        }
        source.push_back(version);
    }
    if (source.size() != persisted.size() || visible->size() != tail.size() ||
        base->max_version_unlocked() != tail.through() ||
        !covers_changelog_prefix(source, end) || child->max_version_unlocked() != tail.through() ||
        disk.tablet_state() != PB_RUNNING ||
        !owns_cleanup_history(disk, base->tablet_uid(), base->schema_hash()) ||
        !matches_cleanup_copy(child, disk, &tail) ||
        child->rowset_map().size() != static_cast<size_t>(disk.rs_metas_size()) + tail.size() ||
        child->tablet_meta()->all_rs_metas().size() != child->rowset_map().size()) {
        return Status::Aborted("Incomplete changelog activation history");
    }
    Versions versions;
    int64_t frozen = -1;
    RETURN_IF_ERROR(check_prepared_history(child, pair, true, &versions, &frozen, &tail));
    if (!covers_changelog_prefix(versions, end) ||
        (frozen < 0 ? end : frozen) != range.frozen) {
        return Status::Aborted("Changed frozen changelog prefix");
    }
    std::shared_ptr<const changelog::ResolvedChangelogLayout> layout;
    RETURN_IF_ERROR(changelog::resolve_layout(base->tablet_schema_unlocked(),
                                              child->tablet_schema_unlocked(), decision.mapping,
                                              &layout));
    const auto mapping = decision.mapping.SerializeAsString();
    std::optional<int64_t> last;
    for (const auto& row : disk.rs_metas()) {
        auto live = child->get_rowset_by_version({row.start_version(), row.end_version()});
        if (!live || live->rowset_id().to_string() != row.rowset_id_v2() ||
            live->rowset_meta()->get_rowset_pb(true).has_staged_changelog()) {
            return Status::Aborted("Wrong changelog activation rowset");
        }
        if (!row.has_staged_event()) {
            continue;
        }
        const auto& proof = row.staged_event();
        const auto& plan = proof.source().plan();
        const auto* current = live->rowset_meta()->staged_event();
        if (!current || current->SerializeAsString() != proof.SerializeAsString() ||
            proof.prefix_version() != range.frozen || proof.lower_bound() != decision.start_tso ||
            proof.version() > end || plan.db_id() != decision.db_id ||
            plan.source_period_id() != decision.source_period_id ||
            plan.schema_version() != base->tablet_schema_unlocked()->schema_version() ||
            plan.source_index_id() != decision.base_index_id ||
            plan.companion_index_id() != decision.companion_index_id ||
            plan.mapping().SerializeAsString() != mapping) {
            return Status::Aborted("Foreign changelog activation receipt");
        }
        // A compacted base can lose the singleton. Never substitute the compacted
        // rowset as its source, or ignore a conflicting singleton still present.
        auto original = base->get_rowset_by_version({proof.version(), proof.version()});
        if (original) {
            auto pb = original->rowset_meta()->get_rowset_pb(true);
            if (!changelog_pair::matches_staged_rowset(plan, pb) ||
                !agrees_with_private_order(pb, proof) ||
                pb.staged_changelog().SerializeAsString() != proof.source().SerializeAsString() ||
                pb.db_id() != decision.db_id || pb.table_id() != decision.table_id ||
                pb.index_id() != decision.base_index_id || pb.txn_id() != plan.write_txn_id() ||
                pb.num_rows() != proof.event_rows()) {
                return Status::Aborted("Changelog activation source binding changed");
            }
        }
        if (proof.version() == end) {
            last = proof.event_tso();
        }
        events->push_back(std::move(live));
    }
    if (static_cast<int64_t>(events->size()) != end - range.frozen || last != range.last_event_tso) {
        return Status::Aborted("Incomplete changelog events or wrong final TSO");
    }
    return Status::OK();
}

// The synchronous receipt is the commit record. Its activation covers the exact local
// projection, including the immutable cut and both physical tablet incarnations.
static ChangelogPairPB bind_activation(const TabletManager::ChangelogActivation& decision,
                                       ChangelogPairPB pair, const PUniqueId& base_uid,
                                       const PUniqueId& child_uid) {
    const auto& replica = decision.base_replicas.at(pair.base_replica_id());
    const auto& range = decision.partitions.at(replica.partition_id);
    auto* receipt = pair.mutable_activation();
    receipt->set_version(decision.version);
    receipt->set_db_id(decision.db_id);
    receipt->set_table_id(decision.table_id);
    receipt->set_partition_id(replica.partition_id);
    receipt->set_backend_id(replica.backend_id);
    receipt->set_base_schema_hash(*replica.base_schema_hash);
    receipt->set_source_period_id(decision.source_period_id);
    receipt->set_base_index_id(decision.base_index_id);
    receipt->set_companion_index_id(decision.companion_index_id);
    receipt->set_start_tso(decision.start_tso);
    receipt->set_frozen(range.frozen);
    receipt->set_committed(range.committed);
    if (range.last_event_tso) {
        receipt->set_last_event_tso(*range.last_event_tso);
    }
    *receipt->mutable_mapping() = decision.mapping;
    *receipt->mutable_base_uid() = base_uid;
    *receipt->mutable_companion_uid() = child_uid;
    return pair;
}

// A historical PUBLISHED link without a receipt cannot prove this activation.
// Compare the complete projected receipt, never just the job or current version.
static bool matches_activation(const ChangelogPairPB& tag, const ChangelogPairPB& expected) {
    return tag.phase() == ChangelogPairPB::PUBLISHED && tag.has_activation() &&
           changelog_pair::matches(tag, expected) &&
           tag.activation().SerializeAsString() == expected.activation().SerializeAsString();
}

Status TabletManager::verify_changelog_publish(const TChangelogPairRequest& op,
                                               const ActivationLookup& lookup) {
    return _apply_changelog_publish(op, lookup, false);
}

Status TabletManager::switch_changelog_pair(const TChangelogPairRequest& op,
                                            const ActivationLookup& lookup) {
    return _apply_changelog_publish(op, lookup, true);
}

Status TabletManager::_apply_changelog_publish(const TChangelogPairRequest& op,
                                             const ActivationLookup& lookup, bool commit) {
    ChangelogPairPB pair;
    RETURN_IF_ERROR(parse_changelog_pair(op, &pair));
    if (op.action != TChangelogPairAction::PUBLISH || !lookup) {
        return Status::InvalidArgument("Changelog publish requires a durable activation");
    }
    const auto& req = op.companion;
    const auto durable = lookup(req.table_id, op.job_id);
    if (!durable) {
        return Status::Aborted("No durable changelog activation");
    }
    // Snapshot the projection before any transition. No callbacks under BE locks.
    const auto decision = *durable;
    RETURN_IF_ERROR(check_activation_scope(decision, op, pair));

    const std::string reason = "verify changelog publish";
    RETURN_IF_ERROR(register_transition_tablet(req.base_tablet_id, reason));
    Defer release_base([&] { unregister_transition_tablet(req.base_tablet_id, reason); });
    RETURN_IF_ERROR(register_transition_tablet(req.tablet_id, reason));
    Defer release_child([&] { unregister_transition_tablet(req.tablet_id, reason); });
    auto base = get_tablet(req.base_tablet_id);
    auto child = get_tablet(req.tablet_id);
    if (!base || !child || !base->is_used() || base->data_dir() != child->data_dir() ||
        (req.__isset.storage_medium && req.storage_medium != base->data_dir()->storage_medium())) {
        return Status::Aborted("Missing or relocated changelog activation pair");
    }
    // A lost CANCEL reply can leave PREPARED in memory after the durable
    // cancellation. Resolve it before certifying a publication.
    RETURN_IF_ERROR(_resume_preparation(base.get()));
    // Exclude relocation, not writer registrations. Transition guards serialize
    // competing switches and cleanup, including the final receipt write.
    std::shared_lock base_pin(base->get_migration_lock(), std::try_to_lock);
    std::shared_lock child_pin(child->get_migration_lock(), std::try_to_lock);
    if (!base_pin || !child_pin) {
        return Status::Aborted("Changelog activation registration busy");
    }
    std::vector<RowsetSharedPtr> events;
    LiveTail visible;
    bool replayed = false;
    bool durable_only = false;
    ChangelogPairPB ready;
    auto observe = [&](bool install) -> Status {
        TabletMetaPB disk;
        TabletMetaPB owner;
        RETURN_IF_ERROR(read_cleanup_header(child->data_dir(), pair, &disk));
        RETURN_IF_ERROR(read_cleanup_owner(child.get(), disk, &owner));
        const auto published = bind_activation(decision, pair, owner.tablet_uid(), disk.tablet_uid());
        const bool replay = commit && owner.changelog_pair().phase() == ChangelogPairPB::PUBLISHED;
        std::map<int64_t, PublishBaseRow> persisted;
        changelog_pair::ActivationTail tail(published.activation().committed());
        if (!replay) {
            changelog_pair::ActivationPending::Groups registered;
            changelog_pair::PendingStagedSources sources;
            auto snapshot = [&]() {
                return _engine.txn_manager()->try_get_pending_changelog_groups(
                        base.get(), child.get(), published, &registered, &sources);
            };
            RETURN_IF_ERROR(snapshot());
            if (!tail.pending().begin(std::move(registered), published, std::move(sources))) {
                return Status::Aborted("Foreign in-flight changelog transaction");
            }
            bool pending = false;
            // A durable partial-update marker can precede in-memory registration.
            // Use a delimited tablet prefix so a different tablet cannot veto this one.
            for (auto id : {base->tablet_id(), child->tablet_id()}) {
                auto prefix = fmt::format("{}{}_", PARTIAL_UPDATE_INFO_PREFIX, id);
                RETURN_IF_ERROR(base->data_dir()->get_meta()->iterate(
                        ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX, prefix,
                        [&](std::string_view, std::string_view) {
                            pending = true;
                            return false;
                        }));
            }
            if (pending) {
                return Status::Aborted("Changelog activation has in-flight writes");
            }
            RETURN_IF_ERROR(read_publish_base_rows(
                    base.get(), owner, decision.partitions.at(req.partition_id).committed,
                    &persisted, &tail));
            RETURN_IF_ERROR(read_activation_tail(child.get(), &disk, published, &tail));
            registered.clear();
            RETURN_IF_ERROR(snapshot());
            if (!tail.pending().confirm(registered, sources)) {
                return Status::Aborted("Changed or incomplete in-flight changelog group");
            }
        }

        std::shared_lock child_header(child->get_header_lock(), std::try_to_lock);
        std::shared_lock read(base->get_header_lock(), std::try_to_lock);
        if (!child_header || !read) {
            return Status::Aborted("Changelog activation headers busy");
        }
        RETURN_IF_ERROR(check_changelog_companion(req, pair, base->data_dir(), child.get()));
        RETURN_IF_ERROR(check_changelog_base(op, base.get()));
        const auto& meta = base->tablet_meta();
        const auto& tag = meta->changelog_pair();
        const auto state = changelog_pair::decide(tag, meta->changelog_tablet_id(), pair, true);
        if ((state != changelog_pair::Decision::PUBLISH &&
             state != changelog_pair::Decision::REPLAY) ||
            !tag || (!replay && (owner.changelog_pair().SerializeAsString() != tag->SerializeAsString() ||
                                 owner.changelog_tablet_id() != meta->changelog_tablet_id())) ||
            owner.tablet_state() != PB_RUNNING || owner.schema_hash() != base->schema_hash() ||
            owner.shard_id() != meta->shard_id() || !(base->tablet_uid() == owner.tablet_uid()) ||
            !base->tablet_uid().initialized() || base->tablet_uid() == disk.tablet_uid() ||
            disk.tablet_state() != PB_RUNNING || disk.table_id() != req.table_id ||
            disk.partition_id() != req.partition_id || !(child->tablet_uid() == disk.tablet_uid()) ||
            disk.shard_id() != child->tablet_meta()->shard_id() ||
            disk.changelog_pair().has_activation() ||
            child->tablet_meta()->changelog_pair()->has_activation() ||
            (tag->has_activation() && !matches_activation(*tag, published))) {
            return Status::Aborted("Conflicting changelog activation owner");
        }
        if (replay) {
            if (!matches_activation(owner.changelog_pair(), published) ||
                owner.changelog_tablet_id() != pair.companion_tablet_id()) {
                return Status::Aborted("Missing or mismatched changelog activation receipt");
            }
            if (state == changelog_pair::Decision::REPLAY && matches_activation(*tag, published)) {
                replayed = true;
            } else if (state == changelog_pair::Decision::PUBLISH && !tag->has_activation()) {
                // Lost the final try-lock after sync. Only an identical independent
                // FE decision may finish the in-memory installation.
                ready = published;
                durable_only = true;
            } else {
                return Status::Aborted("Conflicting live changelog activation");
            }
            return Status::OK();
        }
        std::vector<RowsetSharedPtr> current;
        LiveTail observed;
        RETURN_IF_ERROR(check_activation_history(decision, pair, base.get(), child.get(), disk,
                                                 persisted, tail, &observed, &current));
        // A newer verified extension may arrive during segment checks. Never
        // require the head to stop advancing, or accept a replaced earlier pair.
        if (install && (observed.size() < visible.size() ||
                        !std::equal(visible.begin(), visible.end(), observed.begin()))) {
            return Status::Aborted("Replaced changelog group during activation");
        }
        visible = std::move(observed);
        if (!install) {
            events = std::move(current);
            return Status::OK();
        }
        if (state != changelog_pair::Decision::PUBLISH || events != current ||
            base->data_dir()->reach_capacity_limit(0)) {
            return Status::Aborted("Changelog activation changed or disk full");
        }
        if (!activation_identity(published, owner, disk)) {
            return Status::Aborted("Invalid activation snapshot");
        }
        ready = published;
        return Status::OK();
    };
    RETURN_IF_ERROR(observe(false));
    if (replayed) {
        return Status::OK();
    }
    for (const auto& rows : events) {
        if (!rows->check_rowset_segment()) {
            return Status::Aborted("Unreadable changelog activation event");
        }
    }
    auto check_files = [&](int64_t after) {
        for (auto i = visible.upper_bound(after); i != visible.end(); ++i) {
            if (!i->second.first->check_rowset_segment() ||
                !i->second.second->check_rowset_segment()) {
                return Status::Aborted("Unreadable changelog group after cut");
            }
        }
        return Status::OK();
    };
    RETURN_IF_ERROR(check_files(-1));
    if (!commit) {
        return Status::OK();
    }
    if (!durable_only) {
        const auto checked = visible.empty() ? -1 : visible.rbegin()->first;
        RETURN_IF_ERROR(observe(true));
        RETURN_IF_ERROR(check_files(checked));
        if (replayed) {
            return Status::OK();
        }
    }
    if (!durable_only) {
        // Persist the immutable receipt, never a stale copy of all rowsets.
        // No tablet header, metadata mutex or exclusive registration lock here.
        const auto key = activation_key(ready, ready.activation().base_uid());
        RETURN_IF_ERROR(base->data_dir()->get_meta()->put(
                ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX, key, ready.SerializeAsString(), true));
    }
    if (get_tablet(req.base_tablet_id) != base || get_tablet(req.tablet_id) != child ||
        !base->is_used() || base->data_dir() != child->data_dir()) {
        return Status::Aborted("Changelog activation registration changed");
    }
    std::shared_lock child_header(child->get_header_lock(), std::try_to_lock);
    std::unique_lock header(base->get_header_lock(), std::try_to_lock);
    if (!child_header || !header) {
        return Status::Aborted("Changelog link pending after durable activation");
    }
    RETURN_IF_ERROR(check_changelog_companion(req, pair, base->data_dir(), child.get()));
    RETURN_IF_ERROR(check_changelog_base(op, base.get()));
    const auto& meta = base->tablet_meta();
    const auto& tag = meta->changelog_pair();
    if (!tag || !changelog_pair::matches(*tag, ready) || tag->has_activation() ||
        !(child->tablet_uid() == ready.activation().companion_uid()) ||
        !(base->tablet_uid() == ready.activation().base_uid())) {
        return Status::Aborted("Changed activation owner after sync");
    }
    return meta->_install_changelog_pair(ready);
}

Status TabletManager::check_changelog_replacement(Tablet* old_tablet) {
    RETURN_IF_ERROR(_resume_preparation(old_tablet));
    std::shared_lock lock(old_tablet->get_header_lock(), std::try_to_lock);
    if (!lock) {
        return Status::Aborted("Busy tablet before replacement");
    }
    const auto& tag = old_tablet->tablet_meta()->changelog_pair();
    if (tag && (tag->has_activation() || tag->phase() == ChangelogPairPB::PREPARED)) {
        return Status::Aborted("Changelog pair requires coordinated replacement");
    }
    return Status::OK();
}

// CANCELLED is saved before the companion is retired. Moving the owner at
// that point would leave the original CANCEL retry on the wrong disk. The
// transition registration excludes new pair operations throughout migration.
Status TabletManager::check_cancelled_changelog_migration(Tablet* base) {
    RETURN_IF_ERROR(_resume_preparation(base));
    ChangelogPairPB pair;
    {
        std::shared_lock lock(base->get_header_lock(), std::try_to_lock);
        if (!lock) {
            return Status::Aborted("Busy tablet before changelog migration check");
        }
        const auto& meta = base->tablet_meta();
        const auto& tag = meta->changelog_pair();
        if (!tag || tag->phase() != ChangelogPairPB::CANCELLED) {
            return Status::OK();
        }
        if (!changelog_pair::valid(*tag) || tag->has_activation() || meta->is_changelog_tablet() ||
            meta->changelog_tablet_id() != 0 || tag->base_tablet_id() != base->tablet_id() ||
            tag->base_replica_id() != base->replica_id() || !base->is_used()) {
            return Status::Aborted("Invalid cancelled changelog owner before migration");
        }
        pair = *tag;
    }
    if (check_tablet_id_exist(pair.companion_tablet_id())) {
        return Status::Aborted("Changelog companion cleanup pending before migration");
    }
    // The companion may not have loaded yet. Even SHUTDOWN can have unresolved
    // rowsets, so require the same on-disk absence as the owner trash sweep.
    return check_changelog_companion_absent(base, pair, false);
}

Status TabletManager::check_migration_rowsets(Tablet* tablet) {
    if (!tablet->is_changelog_tablet()) {
        return check_changelog_replacement(tablet);
    }
    {
        std::shared_lock header(tablet->get_header_lock());
        if (!tablet->tablet_meta()->changelog_pair()) {
            return Status::OK();
        }
    }
    // Migration copies visible versions and assigns a fresh UID. A standalone commit
    // on the source disk cannot be recovered through the replacement tablet.
    RETURN_IF_ERROR(check_companion_rowsets(tablet, true));
    return check_changelog_replacement(tablet);
}

static Status check_moved_child_absent(Tablet* base, const ChangelogPairPB& identity) {
    bool found = false;
    RETURN_IF_ERROR(base->data_dir()->get_meta()->iterate(
            ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX,
            fmt::format("{}{}_", HEADER_PREFIX, identity.companion_tablet_id()),
            [&](std::string_view, std::string_view) {
                found = true;
                return false;
            }));
    if (found || !base->is_used()) {
        return Status::Aborted("Cannot prove migrated changelog companion was swept");
    }
    return Status::OK();
}

// Require a unique physical header on each disk before writing EITHER side.
// Only a failed second Put can leave the live side already fenced.
static Status check_unprepared_move(Tablet* base, const TChangelogPairRequest& op,
                                    const ChangelogPairPB& fence, const ChangelogMigrationPB& move,
                                    bool retired, TabletMetaPB* disk) {
    const auto& req = op.companion;
    auto* dir = base->data_dir();
    const auto& uid = retired ? move.source_uid() : move.destination_uid();
    const auto path = retired ? move.source_path() : move.destination_path();
    if (!base->is_used() || dir->path_hash() != static_cast<size_t>(path) ||
        !(base->tablet_uid() == uid) ||
        (retired && req.__isset.storage_medium && req.storage_medium != dir->storage_medium())) {
        return Status::Aborted("Unexpected pre-prepare migration endpoint");
    }
    RETURN_IF_ERROR(read_physical_owner(dir, fence, req.table_id, req.partition_id, disk));
    if (!(base->tablet_uid() == disk->tablet_uid()) || !disk->has_tablet_role() ||
        !disk->has_shard_id() || disk->shard_id() != base->tablet_meta()->shard_id() ||
        disk->schema_hash() != req.base_schema_hash || disk->changelog_tablet_id() ||
        disk->tablet_state() != (retired ? PB_SHUTDOWN : PB_RUNNING) ||
        has_private_receipt(*disk)) {
        return Status::Aborted("Changed pre-prepare migration header");
    }
    if (retired) {
        std::optional<ChangelogPreparationPB> prior;
        RETURN_IF_ERROR(TabletMetaManager::read_preparation(dir, base->tablet_id(), uid, &prior));
        if (prior || disk->has_changelog_pair() || disk->has_changelog_migration()) {
            return Status::Aborted("Original changelog owner already has a decision");
        }
    } else {
        if (!disk->has_changelog_migration() ||
            disk->changelog_migration().SerializeAsString() != move.SerializeAsString()) {
            return Status::Aborted("Unverified local changelog migration");
        }
        RETURN_IF_ERROR(TabletMetaManager::overlay_preparation(dir, disk));
    }
    RETURN_IF_ERROR(check_pending_activation(dir, fence, uid));
    RETURN_IF_ERROR(check_moved_child_absent(base, fence));
    std::shared_lock header(base->get_header_lock(), std::try_to_lock);
    if (!header) {
        return Status::Aborted("Busy pre-prepare migration owner");
    }
    const auto& meta = base->tablet_meta();
    const auto& tag = meta->changelog_pair();
    if (!base->is_used() || meta->is_changelog_tablet() || meta->in_restore_mode() ||
        meta->changelog_tablet_id() || base->replica_id() != op.base_replica_id ||
        base->table_id() != req.table_id || base->partition_id() != req.partition_id ||
        base->schema_hash() != req.base_schema_hash ||
        base->tablet_state() != (retired ? TabletState::TABLET_SHUTDOWN
                                         : TabletState::TABLET_RUNNING) ||
        tag.has_value() != disk->has_changelog_pair() ||
        (tag && (retired || !changelog_pair::same_preparation(*tag, fence) ||
                 !changelog_pair::same_preparation(disk->changelog_pair(), fence))) ||
        (retired ? base->max_version_unlocked() != move.version()
                 : !has_visible_changelog_prefix(base, move.version()))) {
        return Status::Aborted("Unverified pre-prepare migration owner");
    }
    return Status::OK();
}

// The transition registrations pin both tablet IDs. Neither a moved copy nor
// the absence of its companion proves that the original CANCEL finished. Require
// the same durable fence on both physical owners, with no live or retired child.
static Status verify_moved_cancellation(Tablet* base, const TChangelogPairRequest& op,
                                        const ChangelogPairPB& identity, bool retired,
                                        const ChangelogMigrationPB* move = nullptr) {
    const auto& req = op.companion;
    auto* dir = base->data_dir();
    if (!base->is_used() || !base->tablet_uid().initialized() ||
        (req.__isset.storage_medium && static_cast<size_t>(op.path_hash) == dir->path_hash() &&
         req.storage_medium != dir->storage_medium())) {
        return Status::Aborted("Unverified changelog cancellation disk");
    }
    {
        std::shared_lock lock(base->get_header_lock(), std::try_to_lock);
        if (!lock) {
            return Status::Aborted("Busy changelog cancellation owner");
        }
        const auto& meta = base->tablet_meta();
        const auto& fence = meta->changelog_pair();
        if (!fence || fence->phase() != ChangelogPairPB::CANCELLED || fence->has_activation() ||
            !changelog_pair::matches(*fence, identity) || meta->changelog_tablet_id() != 0 ||
            meta->is_changelog_tablet() || base->schema_hash() != req.base_schema_hash ||
            base->replica_id() != op.base_replica_id || base->table_id() != req.table_id ||
            base->partition_id() != req.partition_id ||
            base->tablet_state() != (retired ? TabletState::TABLET_SHUTDOWN
                                             : TabletState::TABLET_RUNNING)) {
            return Status::Aborted("Changelog cancellation owner changed");
        }
    }
    TabletMetaPB disk;
    RETURN_IF_ERROR(read_pair_owner(dir, identity, req.table_id, req.partition_id, &disk));
    if (TabletUid(disk.tablet_uid()) != base->tablet_uid() ||
        disk.schema_hash() != req.base_schema_hash || disk.changelog_tablet_id() != 0 ||
        disk.tablet_state() != (retired ? PB_SHUTDOWN : PB_RUNNING) ||
        disk.changelog_pair().phase() != ChangelogPairPB::CANCELLED ||
        disk.changelog_pair().has_activation() ||
        !changelog_pair::matches(disk.changelog_pair(), identity)) {
        return Status::Aborted("Unverified durable changelog cancellation");
    }
    if (move && (!disk.has_changelog_migration() ||
                 disk.changelog_migration().SerializeAsString() != move->SerializeAsString())) {
        return Status::Aborted("Moved cancellation lost its migration proof");
    }
    RETURN_IF_ERROR(check_pending_activation(dir, identity, disk.tablet_uid()));
    // A second schema hash is also a conflict. Never delete or update either disk on replay.
    return check_moved_child_absent(base, identity);
}

static constexpr char kPairMapChange[] = "install or retire changelog pair";

// The shard is exclusive here. During the shared-to-exclusive handoff, direct
// CREATE and metadata reload must not claim either reserved ID. Drop, clone
// and migration already acquire the transition registration themselves.
Status TabletManager::_check_changelog_map_change(TTabletId id) {
    auto& shard = _get_tablets_shard(id);
    std::lock_guard lock(shard.lock_for_transition);
    auto it = shard.tablets_under_transition.find(id);
    if (it != shard.tablets_under_transition.end() &&
        std::get<0>(it->second) == kPairMapChange) {
        return Status::Aborted("Changelog map change owns this tablet");
    }
    return Status::OK();
}

// Staged companions are never created through the legacy CREATE path: it binds
// immediately. Hold both transition registrations through map installation.
Status TabletManager::switch_changelog_pair(const TChangelogPairRequest& op) {
    ChangelogPairPB identity;
    RETURN_IF_ERROR(parse_changelog_pair(op, &identity));
#if !defined(BE_TEST) || defined(BE_BENCHMARK)
    // The historical empty-only PUBLISH is exercised by internal pair tests.
    // Never allow a decision-less request to publish even a quiet production pair.
    if (op.action == TChangelogPairAction::PUBLISH) {
        return Status::Aborted("Changelog publish requires a durable activation");
    }
#endif
    const auto& req = op.companion;
    // Serialize jobs targeting different destinations on the same base and
    // refuse concurrent clone, migration or drop instead of waiting for them.
    const bool prepare = op.action == TChangelogPairAction::PREPARE;
    const bool cancel = op.action == TChangelogPairAction::CANCEL;
    const char* reason = (prepare || cancel) ? kPairMapChange : "switch changelog pair";
    RETURN_IF_ERROR(register_transition_tablet(req.base_tablet_id, reason));
    Defer release_base([&] { unregister_transition_tablet(req.base_tablet_id, reason); });
    RETURN_IF_ERROR(register_transition_tablet(req.tablet_id, reason));
    Defer release_companion([&] { unregister_transition_tablet(req.tablet_id, reason); });

    // Keep the retired owner pinned against trash sweep until the decision is saved.
    // Both the old CANCEL retry and its successor must prove the original sweep.
    TabletSharedPtr retired;
    std::vector<TabletSharedPtr> earlier;
    std::vector<TTabletId> earlier_children;
    Defer release_earlier([&] {
        for (const auto child : earlier_children) {
            unregister_transition_tablet(child, kPairMapChange);
        }
    });
    auto verify_move = [&](Tablet* live, const ChangelogPairPB& fence,
                           bool original_cancel) -> Status {
        {
            // A sweep temporarily removes candidates from the list. Never infer uniqueness
            // from a partial batch, and release both locks before inspecting any header.
            std::unique_lock sweep(_gc_tablets_lock, std::try_to_lock);
            if (!sweep) {
                return Status::Aborted("Changelog owner sweep in progress");
            }
            std::shared_lock lock(_shutdown_tablets_lock, std::try_to_lock);
            if (!lock) {
                return Status::Aborted("Changelog shutdown list busy");
            }
            for (const auto& old : _shutdown_tablets) {
                if (old->tablet_id() == fence.companion_tablet_id()) {
                    return Status::Aborted("Changelog companion sweep pending");
                }
                if (old->tablet_id() == fence.base_tablet_id()) {
                    // After A -> B -> C, only B can prove B's CANCEL. A may still
                    // be on the shutdown list while C owns the same tablet ID.
                    if (old->data_dir()->path_hash() != static_cast<size_t>(fence.path_hash())) {
                        earlier.push_back(old);
                        continue;
                    }
                    if (retired) {
                        return Status::Aborted("Ambiguous migrated changelog owner");
                    }
                    retired = old;
                }
            }
        }
        if (!retired || retired->tablet_uid() == live->tablet_uid()) {
            return Status::Aborted("Missing original changelog cancellation owner");
        }
        const auto move = live->tablet_meta()->_changelog_migration;
        std::shared_ptr<const ChangelogMigrationPB> origin_move;
        bool untagged;
        {
            std::shared_lock header(retired->get_header_lock(), std::try_to_lock);
            if (!header) {
                return Status::Aborted("Busy original migration owner");
            }
            origin_move = retired->tablet_meta()->_changelog_migration;
            untagged = !retired->tablet_meta()->changelog_pair();
        }
        if (origin_move && retired->tablet_uid() == origin_move->source_uid() &&
            (!move || origin_move->SerializeAsString() != move->SerializeAsString())) {
            return Status::Aborted("Replacement cannot inherit a moved cancellation");
        }
        if (move && move->source_path() == fence.path_hash()) {
            if (!changelog_pair::moved_cancel(*move, fence, live->tablet_uid().to_proto()) ||
                !(retired->tablet_uid() == move->source_uid()) ||
                live->data_dir()->path_hash() != static_cast<size_t>(move->destination_path())) {
                return Status::Aborted("Changelog migration identity changed");
            }
            if (untagged && original_cancel && !origin_move && earlier.empty()) {
                TabletMetaPB origin;
                TabletMetaPB destination;
                RETURN_IF_ERROR(check_unprepared_move(retired.get(), op, fence, *move, true,
                                                      &origin));
                RETURN_IF_ERROR(check_unprepared_move(live, op, fence, *move, false, &destination));
                // Fence the live replica first. A concurrent checkpoint cannot undo the
                // UID-bound WAL, and neither a successor nor a retry can skip the old disk.
                if (!destination.has_changelog_pair()) {
                    ChangelogPreparationPB record;
                    *record.mutable_base_uid() = move->destination_uid();
                    record.set_table_id(req.table_id);
                    record.set_partition_id(req.partition_id);
                    record.set_base_schema_hash(req.base_schema_hash);
                    *record.mutable_prepared() = fence;
                    *record.mutable_initial_migration() = *move;
                    RETURN_IF_ERROR(TabletMetaManager::save_preparation(live->data_dir(), record));
                    RETURN_IF_ERROR(_resume_preparation(live, &record));
                }
                RETURN_IF_ERROR(verify_moved_cancellation(live, op, fence, false, move.get()));
                // Only the retired tablet is locked over I/O. Preserve its exact raw
                // shutdown header, including rowsets omitted by a cold load.
                std::unique_lock header(retired->get_header_lock(), std::try_to_lock);
                if (!header) {
                    return Status::Aborted("Busy retired migration owner");
                }
                const auto& meta = retired->tablet_meta();
                std::unique_lock metadata(meta->_meta_lock, std::try_to_lock);
                if (!metadata || !retired->is_used() || meta->changelog_pair() ||
                    meta->tablet_state() != TabletState::TABLET_SHUTDOWN ||
                    !(meta->tablet_uid() == move->source_uid())) {
                    return Status::Aborted("Retired migration owner changed");
                }
                // Re-read under the retired metadata lock: never write back the
                // preflight snapshot over an intervening checkpoint or replacement.
                TabletMetaPB latest;
                RETURN_IF_ERROR(read_physical_owner(retired->data_dir(), fence, req.table_id,
                                                    req.partition_id, &latest));
                if (latest.SerializeAsString() != origin.SerializeAsString()) {
                    return Status::Aborted("Original changelog header changed during cancellation");
                }
                RETURN_IF_ERROR(check_moved_child_absent(retired.get(), fence));
                *latest.mutable_changelog_pair() = fence;
                *latest.mutable_changelog_migration() = *move;
                std::string bytes;
                if (!latest.SerializeToString(&bytes)) {
                    return Status::InternalError("Cannot encode original cancellation");
                }
                auto key = fmt::format("{}{}_{}", HEADER_PREFIX, req.base_tablet_id,
                                       req.base_schema_hash);
                RETURN_IF_ERROR(retired->data_dir()->get_meta()->put(
                        ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX, key, bytes, true));
                meta->_changelog_migration = move;
                meta->set_changelog_pair(fence);
            }
        }
        const auto* proof = move && move->source_path() == fence.path_hash() ? move.get() : nullptr;
        RETURN_IF_ERROR(verify_moved_cancellation(retired.get(), op, fence, true, proof));
        RETURN_IF_ERROR(verify_moved_cancellation(live, op, fence, false, proof));
        if (earlier.empty()) {
            return Status::OK();
        }

        // A different path alone cannot prove an older cancellation. Check each
        // physical owner and its swept child. Job order is independent of load order.
        std::set<TabletUid> uids {live->tablet_uid(), retired->tablet_uid()};
        std::set<size_t> paths {live->data_dir()->path_hash(), retired->data_dir()->path_hash()};
        std::map<int64_t, ChangelogPairPB> history;
        std::set<TTabletId> children {fence.companion_tablet_id(), identity.companion_tablet_id()};
        std::set<int64_t> replicas {fence.companion_replica_id(), identity.companion_replica_id()};
        earlier_children.reserve(earlier.size());
        for (const auto& old : earlier) {
            std::shared_lock lock(old->get_header_lock(), std::try_to_lock);
            if (!lock) {
                return Status::Aborted("Busy earlier changelog owner");
            }
            const auto& tag = old->tablet_meta()->changelog_pair();
            const auto path = old->data_dir()->path_hash();
            if (!tag || !changelog_pair::valid(*tag) ||
                tag->base_tablet_id() != fence.base_tablet_id() ||
                static_cast<size_t>(tag->path_hash()) != path || !paths.insert(path).second ||
                !uids.insert(old->tablet_uid()).second || history.contains(tag->job_id()) ||
                !children.insert(tag->companion_tablet_id()).second ||
                !replicas.insert(tag->companion_replica_id()).second) {
                return Status::Aborted("Ambiguous earlier changelog owner");
            }
            auto& prior = history.emplace(tag->job_id(), *tag).first->second;
            lock.unlock();
            const auto child = prior.companion_tablet_id();
            RETURN_IF_ERROR(register_transition_tablet(child, kPairMapChange));
            earlier_children.push_back(child);
            {
                std::shared_lock shard(_get_tablets_shard_lock(child), std::try_to_lock);
                if (!shard || _get_tablet_unlocked(child)) {
                    return Status::Aborted("Earlier changelog companion not retired");
                }
            }
            RETURN_IF_ERROR(verify_moved_cancellation(old.get(), op, prior, true));
        }
        const auto* newer = &fence;
        for (auto it = history.rbegin(); it != history.rend(); ++it) {
            const auto& prior = it->second;
            if (changelog_pair::decide(prior, 0, *newer, false, &prior) !=
                changelog_pair::Decision::CANCEL) {
                return Status::Aborted("Conflicting migrated changelog cancellations");
            }
            newer = &prior;
        }
        // Header absence alone is insufficient. The shutdown queue can still
        // contain an older child. All child transitions are now registered.
        std::unique_lock sweep(_gc_tablets_lock, std::try_to_lock);
        if (!sweep) {
            return Status::Aborted("Changelog owner sweep in progress");
        }
        std::shared_lock shutdown(_shutdown_tablets_lock, std::try_to_lock);
        if (!shutdown) {
            return Status::Aborted("Changelog shutdown list busy");
        }
        for (const auto& old : _shutdown_tablets) {
            if (children.contains(old->tablet_id())) {
                return Status::Aborted("Migrated changelog companion sweep pending");
            }
        }
        return Status::OK();
    };
    TabletSharedPtr migrated;
    std::optional<ChangelogPairPB> swept_origin;
    Defer release_previous([&] {
        if (swept_origin) {
            unregister_transition_tablet(swept_origin->companion_tablet_id(), "check migrated pair");
        }
    });

    // A synced decision must also fence a late CANCEL while the publisher
    // waits for its next installation opportunity. No tablet lock across I/O.
    if (auto current = get_tablet(req.base_tablet_id)) {
        RETURN_IF_ERROR(_resume_preparation(current.get()));
        std::optional<ChangelogPairPB> tag;
        {
            std::shared_lock lock(current->get_header_lock(), std::try_to_lock);
            if (!lock) {
                return Status::Aborted("Changelog owner busy");
            }
            tag = current->tablet_meta()->changelog_pair();
        }
        if (tag && tag->phase() == ChangelogPairPB::PREPARED) {
            RETURN_IF_ERROR(check_pending_activation(current->data_dir(), *tag,
                                                      current->tablet_uid().to_proto()));
        } else if (tag && tag->phase() == ChangelogPairPB::CANCELLED &&
                   tag->path_hash() != op.path_hash &&
                   current->data_dir()->path_hash() == static_cast<size_t>(op.path_hash)) {
            // Neither an empty destination disk nor the copied tag proves cleanup.
            // Take the old child registration before any owner I/O or map locks.
            if (!changelog_pair::valid(*tag) || tag->base_tablet_id() != req.base_tablet_id ||
                tag->companion_tablet_id() == req.tablet_id ||
                (op.action != TChangelogPairAction::PREPARE &&
                 op.action != TChangelogPairAction::CANCEL)) {
                return Status::Aborted("Invalid successor for migrated changelog owner");
            }
            RETURN_IF_ERROR(register_transition_tablet(tag->companion_tablet_id(),
                                                        "check migrated pair"));
            swept_origin = std::move(tag);
            migrated = current;
            RETURN_IF_ERROR(verify_move(current.get(), *swept_origin, false));
        }
    }

    auto& source = _get_tablets_shard_lock(req.base_tablet_id);
    auto& dest = _get_tablets_shard_lock(req.tablet_id);
    // An attached transaction can precede the first visible event, including during
    // recovery. Consult the transaction manager outside shard and header locks. Never
    // drain transactions from the base. The sample only vetoes unsafe switch work.
    const bool inspect_writes = op.action == TChangelogPairAction::PUBLISH ||
                                op.action == TChangelogPairAction::CANCEL;
    TabletSharedPtr observed_base;
    TabletSharedPtr observed;
    std::unique_lock<std::shared_timed_mutex> registration;
    bool pending_companion_write = false;
    TabletMetaPB cancellation_header;
    if (inspect_writes) {
        bool linked = false;
        {
            std::shared_lock snapshot(dest, std::try_to_lock);
            std::shared_lock origin(source, std::defer_lock);
            if (!snapshot || (&source != &dest && !origin.try_lock())) {
                return Status::Aborted("Changelog pair shard busy during inspection");
            }
            observed_base = _get_tablet_unlocked(req.base_tablet_id);
            observed = _get_tablet_unlocked(req.tablet_id);
            if (!observed_base) {
                return Status::Aborted("Missing changelog base during inspection");
            }
            std::shared_lock header(observed_base->get_header_lock(), std::try_to_lock);
            if (!header) {
                return Status::Aborted("Changelog base busy during inspection");
            }
            RETURN_IF_ERROR(check_changelog_base(op, observed_base.get()));
            linked = observed_base->tablet_meta()->changelog_tablet_id() != 0;
        }
        if (op.action == TChangelogPairAction::CANCEL && !observed && !linked &&
            observed_base->data_dir()->path_hash() != static_cast<size_t>(op.path_hash)) {
            return verify_move(observed_base.get(), identity, true);
        }
        if (observed && !linked) {
            {
                std::shared_lock header(observed->get_header_lock(), std::try_to_lock);
                if (!header) {
                    return Status::Aborted("Changelog companion busy during inspection");
                }
                RETURN_IF_ERROR(check_changelog_companion(req, identity, observed_base->data_dir(),
                                                          observed.get()));
            }
            // GroupRowsetBuilder holds the shared migration lock until its attachment
            // is visible. Try only on an unpublished companion, never the base or a
            // published replay. Retain the pin through the decision and retirement.
            registration = std::unique_lock(observed->get_migration_lock(), std::try_to_lock);
            if (!registration) {
                return Status::Aborted("Changelog companion registration in progress");
            }
            RETURN_IF_ERROR(inspect_companion_writes(_engine, observed.get(), false,
                                                     &pending_companion_write));
            if (op.action == TChangelogPairAction::CANCEL) {
                RETURN_IF_ERROR(read_cleanup_header(observed->data_dir(), identity, &cancellation_header));
                if (has_private_receipt(cancellation_header)) {
                    RETURN_IF_ERROR(verify_live_event_owner(observed_base.get(), observed.get(),
                                                            cancellation_header, true));
                }
                std::shared_lock header(observed->get_header_lock(), std::try_to_lock);
                if (!header) {
                    return Status::Aborted("Changelog companion busy before cancellation");
                }
                RETURN_IF_ERROR(verify_live_private_history(observed.get(), identity,
                                                          cancellation_header, observed_base.get()));
            }
        }
    }
    // Preparing or shutting down a private tablet needs only a shared pin.
    // Take the exclusive shard for the map change, never the synchronous Put.
    std::unique_lock destination(dest, std::defer_lock);
    std::shared_lock lookup(dest, std::defer_lock);
    std::shared_lock origin(source, std::defer_lock);
    if (!lookup.try_lock() || (&source != &dest && !origin.try_lock())) {
        return Status::Aborted("Changelog pair shard busy");
    }
    auto base = _get_tablet_unlocked(req.base_tablet_id);
    auto companion = _get_tablet_unlocked(req.tablet_id);
    if (!base || !base->is_used() ||
        base->data_dir()->path_hash() != static_cast<size_t>(op.path_hash) ||
        (req.__isset.storage_medium && req.storage_medium != base->data_dir()->storage_medium())) {
        return Status::Aborted("Base tablet unavailable or disk changed");
    }

    if (op.action == TChangelogPairAction::CATCH_UP) {
        if (!companion) {
            return Status::Aborted("Changelog companion not loaded");
        }
        // Both transition registrations remain live through the save. Never hold
        // a tablet map shard over catch-up I/O, including when both IDs share it.
        lookup.unlock();
        if (origin.owns_lock()) {
            origin.unlock();
        }
        return catch_up_changelog_pair(_engine, op, identity, base.get(), companion.get());
    }

    auto* dir = base->data_dir();
    if (!companion) {
        RETURN_IF_ERROR(check_changelog_companion_absent(base.get(), identity, cancel));
    }

    // Keep the old cleanup identity until replay finishes the interrupted drop.
    std::optional<ChangelogPairPB> previous;
    RETURN_IF_ERROR(get_pending_changelog_cleanup(base.get(), req.tablet_id, &previous));
    std::shared_lock<std::shared_mutex> old_shard;
    if (previous) {
        auto old_id = previous->companion_tablet_id();
        auto& old = _get_tablets_shard_lock(old_id);
        if (&old != &source && &old != &dest) {
            old_shard = std::shared_lock(old, std::try_to_lock);
            if (!old_shard) {
                return Status::Aborted("Previous changelog shard busy");
            }
        }
        if (_get_tablet_unlocked(old_id)) {
            return Status::Aborted("Previous changelog cancellation still pending");
        }
        if (swept_origin) {
            if (base != migrated || !changelog_pair::matches(*previous, *swept_origin)) {
                return Status::Aborted("Migrated changelog owner changed");
            }
        } else {
            RETURN_IF_ERROR(check_changelog_companion_absent(base.get(), *previous, true));
        }
    } else if (swept_origin) {
        return Status::Aborted("Migrated changelog cancellation changed");
    }

    if (inspect_writes && (observed != companion || observed_base != base)) {
        return Status::Aborted("Changelog companion changed during transaction inspection");
    }
    // A skipped registration check can authorize only a durable publish replay.
    const bool unverified = inspect_writes && companion && !registration.owns_lock();
    std::optional<ChangelogPreparationPB> receipt;
    RETURN_IF_ERROR(record_changelog_decision(op, identity, base.get(), companion.get(),
                                             pending_companion_write || unverified,
                                             swept_origin ? &*swept_origin : nullptr, &receipt));
    if (receipt) {
        // Only shared map pins and transition registrations remain. An ordinary
        // checkpoint during the Put cannot be overwritten by a stale snapshot.
        RETURN_IF_ERROR(TabletMetaManager::save_preparation(dir, *receipt));
        if (cancel) {
            TEST_SYNC_POINT_RETURN_WITH_VALUE("TabletManager::cancel:after_intent", Status::OK());
        } else {
            TEST_SYNC_POINT_RETURN_WITH_VALUE("TabletManager::prepare:after_intent", Status::OK());
        }
        RETURN_IF_ERROR(_resume_preparation(base.get(), &*receipt));
    }
    if (cancel && companion) {
        TEST_SYNC_POINT_RETURN_WITH_VALUE("TabletManager::cancel:before_drop", Status::OK());
        // A previous holder of the companion pointer may have installed a rowset
        // after the cancellation was recorded. Recheck under the exclusive header,
        // then persist SHUTDOWN before removing the map entry. An I/O error leaves
        // the same RUNNING companion available for a retry of the durable CANCELLED.
        {
            std::unique_lock retire(companion->get_header_lock(), std::try_to_lock);
            if (!retire) {
                return Status::Aborted("Changelog companion busy during cancellation");
            }
            RETURN_IF_ERROR(check_changelog_companion(req, identity, dir, companion.get()));
            RETURN_IF_ERROR(verify_live_private_history(companion.get(), identity,
                                                      cancellation_header, base.get()));
            RETURN_IF_ERROR(companion->tablet_meta()->save_changelog_companion(dir, true));
        }
        // Keep both transition registrations and the companion migration pin.
        // Recheck the exact object under the exclusive shard, then release the
        // shard before cache eviction and shutdown-list maintenance.
        if (old_shard.owns_lock()) {
            old_shard.unlock();
        }
        if (origin.owns_lock()) {
            origin.unlock();
        }
        lookup.unlock();
        TEST_SYNC_POINT("TabletManager::cancel:before_erase");
        return _drop_tablet(req.tablet_id, req.replica_id, false, false, false, companion.get());
    }
    if (prepare && !companion) {
        RuntimeProfile profile("PrepareChangelog");
        // A single empty rowset covers [0, start_version]. No schema conversion
        // or scan of the base rowsets is scheduled.
        auto staged = _internal_create_tablet_unlocked(req, false, true, base.get(), {dir},
                                                       &profile, &identity);
        if (!staged || staged->num_rows() != 0 || staged->max_version().second != req.version) {
            return Status::Aborted("Failed to initialize empty changelog companion");
        }

        // The child header is durable. Release every shared map lock before
        // taking the exclusive one, including a previous cancellation shard.
        // No try-lock failure may strand a durable child outside the map.
        if (old_shard.owns_lock()) {
            old_shard.unlock();
        }
        if (origin.owns_lock()) {
            origin.unlock();
        }
        lookup.unlock();
        TEST_SYNC_POINT("TabletManager::prepare:before_install");
        if (&source == &dest) {
            destination.lock();
        } else {
            std::lock(destination, origin);
        }
        if (_get_tablet_unlocked(req.base_tablet_id) != base || !base->is_used() ||
            base->data_dir() != dir || _check_tablet_id_exist_unlocked(req.tablet_id)) {
            return Status::Aborted("Changelog pair changed before installation");
        }
        RETURN_IF_ERROR(_add_tablet_unlocked(req.tablet_id, staged, /*update_meta=*/false,
                                             /*force=*/false, &profile));
        destination.unlock();
        // A busy writer can defer acknowledgement, never installation. A retry
        // will find the private child and verify both identities again.
        std::shared_lock header(base->get_header_lock(), std::try_to_lock);
        if (!header) {
            return Status::Aborted("Changelog base busy after installation");
        }
        RETURN_IF_ERROR(check_changelog_base(op, base.get()));
        const auto& owner = base->tablet_meta()->changelog_pair();
        if (!owner || owner->phase() != ChangelogPairPB::PREPARED ||
            !changelog_pair::matches(*owner, identity)) {
            return Status::Aborted("Changelog owner changed after installation");
        }
    }
    return Status::OK();
}

// A legacy request has no job token. It cannot adopt a staged companion,
// including one whose header has not yet been loaded during recovery.
static Status check_legacy_changelog_target(const TCreateTabletReq& request, Tablet* base,
                                            Tablet* existing) {
    if (existing) {
        std::shared_lock lock(existing->get_header_lock());
        if (existing->tablet_meta()->changelog_pair() || !existing->is_changelog_tablet() ||
            existing->data_dir() != base->data_dir() ||
            existing->schema_hash() != request.tablet_schema.schema_hash ||
            existing->table_id() != base->table_id() ||
            existing->partition_id() != base->partition_id() ||
            (request.replica_id != 0 && existing->replica_id() != request.replica_id)) {
            return Status::Aborted("Legacy CREATE cannot adopt unrelated changelog tablet");
        }
        return Status::OK();
    }
    auto stored = std::make_shared<TabletMeta>();
    auto st = TabletMetaManager::get_meta(base->data_dir(), request.tablet_id,
                                          request.tablet_schema.schema_hash, stored);
    if (st.is<META_KEY_NOT_FOUND>()) {
        return Status::OK();
    }
    RETURN_IF_ERROR(st);
    if (stored->changelog_pair()) {
        return Status::Aborted("Legacy CREATE conflicts with staged tablet on disk");
    }
    return Status::OK();
}

Status TabletManager::create_tablet(const TCreateTabletReq& request, std::vector<DataDir*> stores,
                                    RuntimeProfile* profile) {
    DorisMetrics::instance()->create_tablet_requests_total->increment(1);

    int64_t tablet_id = request.tablet_id;
    LOG(INFO) << "begin to create tablet. tablet_id=" << tablet_id
              << ", table_id=" << request.table_id << ", partition_id=" << request.partition_id
              << ", replica_id=" << request.replica_id << ", stores.size=" << stores.size()
              << ", first store=" << stores[0]->path();

    // when we create rollup tablet A(assume on shard-1) from tablet B(assume on shard-2)
    // we need use write lock on shard-1 and then use read lock on shard-2
    // if there have create rollup tablet C(assume on shard-2) from tablet D(assume on shard-1) at the same time, we will meet deadlock
    std::unique_lock two_tablet_lock(_two_tablet_mtx, std::defer_lock);
    bool in_restore_mode = request.__isset.in_restore_mode && request.in_restore_mode;
    bool has_base_tablet = request.__isset.base_tablet_id && request.base_tablet_id > 0;
    bool is_colocated_changelog = has_base_tablet && request.__isset.tablet_role &&
                                  request.tablet_role == TTabletRole::TABLET_ROLE_CHANGELOG;
    // A staged PREPARE for another destination must not slip between the
    // legacy base check and binding, leaving an unowned tablet on disk.
    if (is_colocated_changelog) {
        RETURN_IF_ERROR(register_transition_tablet(request.base_tablet_id, "create changelog"));
    }
    Defer release_base([&] {
        if (is_colocated_changelog) {
            unregister_transition_tablet(request.base_tablet_id, "create changelog");
        }
    });
    if (is_colocated_changelog) {
        if (auto owner = get_tablet(request.base_tablet_id)) {
            RETURN_IF_ERROR(_resume_preparation(owner.get()));
        }
    }
    bool is_schema_change_or_atomic_restore = has_base_tablet && !is_colocated_changelog;
    bool need_two_lock = has_base_tablet && ((_tablets_shards_mask & request.base_tablet_id) !=
                                             (_tablets_shards_mask & tablet_id));
    if (need_two_lock) {
        SCOPED_TIMER(ADD_TIMER(profile, "GetTwoTableLock"));
        two_tablet_lock.lock();
    }

    MonotonicStopWatch shard_lock_watch;
    shard_lock_watch.start();
    std::lock_guard wrlock(_get_tablets_shard_lock(tablet_id));
    shard_lock_watch.stop();
    COUNTER_UPDATE(ADD_TIMER(profile, "GetShardLock"),
                   static_cast<int64_t>(shard_lock_watch.elapsed_time()));
    // Make create_tablet operation to be idempotent:
    // 1. Return true if tablet with same tablet_id and schema_hash exist;
    //           false if tablet with same tablet_id but different schema_hash exist.
    // 2. When this is an alter task, if the tablet(both tablet_id and schema_hash are
    // same) already exist, then just return true(an duplicate request). But if
    // tablet_id exist but with different schema_hash, return an error(report task will
    // eventually trigger its deletion).
    bool tablet_exists = false;
    {
        SCOPED_TIMER(ADD_TIMER(profile, "GetTabletUnlocked"));
        tablet_exists = _get_tablet_unlocked(tablet_id) != nullptr;
        if (tablet_exists && !is_colocated_changelog) {
            LOG(INFO) << "success to create tablet. tablet already exist. tablet_id=" << tablet_id;
            return Status::OK();
        }
    }

    RETURN_IF_ERROR(_check_changelog_map_change(tablet_id));
    TabletSharedPtr base_tablet = nullptr;
    // base_tablet_id is used by alter/restore and colocated changelog creation.
    if (has_base_tablet) {
        // if base_tablet_id's lock diffrent with new_tablet_id, we need lock it.
        if (need_two_lock) {
            SCOPED_TIMER(ADD_TIMER(profile, "GetBaseTablet"));
            base_tablet = get_tablet(request.base_tablet_id);
            two_tablet_lock.unlock();
        } else {
            SCOPED_TIMER(ADD_TIMER(profile, "GetBaseTabletUnlocked"));
            base_tablet = _get_tablet_unlocked(request.base_tablet_id);
        }
        if (base_tablet == nullptr) {
            DorisMetrics::instance()->create_tablet_requests_failed->increment(1);
            return Status::Error<TABLE_CREATE_META_ERROR>(
                    "fail to create tablet(change schema/atomic restore), base tablet does not "
                    "exist. new_tablet_id={}, base_tablet_id={}",
                    tablet_id, request.base_tablet_id);
        }
        // If we are doing schema-change or atomic-restore, we should use the same data dir
        // TODO(lingbin): A litter trick here, the directory should be determined before
        // entering this method
        //
        // ATTN: Since all restored replicas will be saved to HDD, so no storage_medium check here.
        // Changelog tablet must be on the same disk as its base tablet.
        if (in_restore_mode || is_colocated_changelog ||
            request.storage_medium == base_tablet->data_dir()->storage_medium()) {
            LOG(INFO) << "create tablet use the base tablet data dir. tablet_id=" << tablet_id
                      << ", base tablet_id=" << request.base_tablet_id
                      << ", data dir=" << base_tablet->data_dir()->path();
            stores.clear();
            stores.push_back(base_tablet->data_dir());
        }
    }

    if (is_colocated_changelog) {
        RETURN_IF_ERROR(check_legacy_changelog_target(request, base_tablet.get(),
                                                      _get_tablet_unlocked(tablet_id).get()));
        std::shared_lock read_lock(base_tablet->get_header_lock());
        const auto& meta = base_tablet->tablet_meta();
        if (meta->changelog_pair() ||
            (meta->changelog_tablet_id() != 0 && meta->changelog_tablet_id() != tablet_id)) {
            return Status::Aborted("Legacy CREATE conflicts with a changelog pair");
        }
    }
    auto persist_changelog_pair = [&]() -> Status {
        std::lock_guard base_tablet_wlock(base_tablet->get_header_lock());
        const auto& meta = base_tablet->tablet_meta();
        if (meta->changelog_pair() ||
            (meta->changelog_tablet_id() != 0 && meta->changelog_tablet_id() != tablet_id)) {
            return Status::Aborted("Legacy CREATE cannot replace a changelog pair");
        }
        base_tablet->tablet_meta()->set_changelog_tablet_id(tablet_id);
        base_tablet->save_meta();
        return Status::OK();
    };
    if (tablet_exists) {
        RETURN_IF_ERROR(persist_changelog_pair());
        LOG(INFO) << "success to create tablet. tablet already exist. tablet_id=" << tablet_id;
        return Status::OK();
    }

    TabletSharedPtr tablet = _internal_create_tablet_unlocked(
            request, is_schema_change_or_atomic_restore, is_colocated_changelog, base_tablet.get(),
            stores, profile);
    if (tablet == nullptr) {
        DorisMetrics::instance()->create_tablet_requests_failed->increment(1);
        return Status::Error<CE_CMD_PARAMS_ERROR>("fail to create tablet. tablet_id={}",
                                                  request.tablet_id);
    }
    if (is_colocated_changelog) {
        RETURN_IF_ERROR(persist_changelog_pair());
    }

    LOG(INFO) << "success to create tablet. tablet_id=" << tablet_id
              << ", tablet_path=" << tablet->tablet_path();
    return Status::OK();
}

TabletSharedPtr TabletManager::_internal_create_tablet_unlocked(
        const TCreateTabletReq& request, const bool is_schema_change,
        const bool is_colocated_changelog, const Tablet* base_tablet,
        const std::vector<DataDir*>& data_dirs, RuntimeProfile* profile,
        const ChangelogPairPB* pair) {
    DCHECK((is_schema_change && base_tablet) ||
           (!is_schema_change && (base_tablet == nullptr || is_colocated_changelog)));

    // NOTE: The existence of tablet_id and schema_hash has already been checked,
    // no need check again here.

    const std::string parent_timer_name = "InternalCreateTablet";
    SCOPED_TIMER(ADD_TIMER(profile, parent_timer_name));

    MonotonicStopWatch watch;
    watch.start();
    auto create_meta_timer = ADD_CHILD_TIMER(profile, "CreateMeta", parent_timer_name);
    auto tablet = _create_tablet_meta_and_dir_unlocked(request, is_schema_change, base_tablet,
                                                       data_dirs, profile);
    COUNTER_UPDATE(create_meta_timer, static_cast<int64_t>(watch.reset()));
    if (tablet == nullptr) {
        return nullptr;
    }

    if (pair) {
        tablet->tablet_meta()->set_changelog_pair(*pair);
    }
    int64_t new_tablet_id = request.tablet_id;
    int32_t new_schema_hash = request.tablet_schema.schema_hash;

    // should remove the tablet's pending_id no matter create-tablet success or not
    DataDir* data_dir = tablet->data_dir();

    // TODO(yiguolei)
    // the following code is very difficult to understand because it mixed alter tablet v2
    // and alter tablet v1 should remove alter tablet v1 code after v0.12
    Status res = Status::OK();
    bool is_tablet_added = false;
    do {
        res = tablet->init();
        COUNTER_UPDATE(ADD_CHILD_TIMER(profile, "TabletInit", parent_timer_name),
                       static_cast<int64_t>(watch.reset()));
        if (!res.ok()) {
            LOG(WARNING) << "tablet init failed. tablet:" << tablet->tablet_id();
            break;
        }

        // Create init version if this is not a restore mode replica and request.version is set
        // bool in_restore_mode = request.__isset.in_restore_mode && request.in_restore_mode;
        // if (!in_restore_mode && request.__isset.version) {
        // create initial rowset before add it to storage engine could omit many locks
        res = tablet->create_initial_rowset(request.version);
        COUNTER_UPDATE(ADD_CHILD_TIMER(profile, "InitRowset", parent_timer_name),
                       static_cast<int64_t>(watch.reset()));
        if (!res.ok()) {
            LOG(WARNING) << "fail to create initial version for tablet. res=" << res;
            break;
        }

        if (is_schema_change) {
            // if this is a new alter tablet, has to set its state to not ready
            // because schema change handler depends on it to check whether history data
            // convert finished
            static_cast<void>(tablet->set_tablet_state(TabletState::TABLET_NOTREADY));
        }
        // Add tablet to StorageEngine will make it visible to user
        // Will persist tablet meta
        auto add_tablet_timer = ADD_CHILD_TIMER(profile, "AddTablet", parent_timer_name);
        if (pair) {
            // A failed Put can have an indeterminate outcome. Do not run the generic
            // failed-create deletion over a header which recovery might still load.
            res = tablet->tablet_meta()->save_changelog_companion(data_dir, false);
            if (!res.ok()) {
                LOG(WARNING) << "failed to persist changelog companion " << new_tablet_id << ": " << res;
                return nullptr;
            }
            // Still private. PREPARE installs it under a short exclusive map lock.
            return tablet;
        }
        res = _add_tablet_unlocked(new_tablet_id, tablet, /*update_meta=*/true, false, profile);
        COUNTER_UPDATE(add_tablet_timer, static_cast<int64_t>(watch.reset()));
        if (!res.ok()) {
            LOG(WARNING) << "fail to add tablet to StorageEngine. res=" << res;
            break;
        }
        is_tablet_added = true;

        // TODO(lingbin): The following logic seems useless, can be removed?
        // Because if _add_tablet_unlocked() return OK, we must can get it from map.
        TabletSharedPtr tablet_ptr = _get_tablet_unlocked(new_tablet_id);
        COUNTER_UPDATE(ADD_CHILD_TIMER(profile, "GetTablet", parent_timer_name),
                       static_cast<int64_t>(watch.reset()));
        if (tablet_ptr == nullptr) {
            res = Status::Error<TABLE_NOT_FOUND>("fail to get tablet. res={}", res);
            break;
        }
    } while (false);

    if (res.ok()) {
        return tablet;
    }
    // something is wrong, we need clear environment
    if (is_tablet_added) {
        Status status = _drop_tablet(new_tablet_id, request.replica_id, false, false, true);
        COUNTER_UPDATE(ADD_CHILD_TIMER(profile, "DropTablet", parent_timer_name),
                       static_cast<int64_t>(watch.reset()));
        if (!status.ok()) {
            LOG(WARNING) << "fail to drop tablet when create tablet failed. res=" << res;
        }
    } else {
        tablet->delete_all_files();
        static_cast<void>(TabletMetaManager::remove(data_dir, new_tablet_id, new_schema_hash));
        COUNTER_UPDATE(ADD_CHILD_TIMER(profile, "RemoveTabletFiles", parent_timer_name),
                       static_cast<int64_t>(watch.reset()));
    }
    return nullptr;
}

static string _gen_tablet_dir(const string& dir, int32_t shard_id, int64_t tablet_id) {
    string path = dir;
    path = path_util::join_path_segments(path, DATA_PREFIX);
    path = path_util::join_path_segments(path, std::to_string(shard_id));
    path = path_util::join_path_segments(path, std::to_string(tablet_id));
    return path;
}

TabletSharedPtr TabletManager::_create_tablet_meta_and_dir_unlocked(
        const TCreateTabletReq& request, const bool is_schema_change, const Tablet* base_tablet,
        const std::vector<DataDir*>& data_dirs, RuntimeProfile* profile) {
    string pending_id = TABLET_ID_PREFIX + std::to_string(request.tablet_id);
    // Many attempts are made here in the hope that even if a disk fails, it can still continue.
    std::string parent_timer_name = "CreateMeta";
    MonotonicStopWatch watch;
    watch.start();
    for (auto& data_dir : data_dirs) {
        COUNTER_UPDATE(ADD_CHILD_TIMER(profile, "RemovePendingIds", parent_timer_name),
                       static_cast<int64_t>(watch.reset()));

        TabletMetaSharedPtr tablet_meta;
        // if create meta failed, do not need to clean dir, because it is only in memory
        Status res = _create_tablet_meta_unlocked(request, data_dir, is_schema_change, base_tablet,
                                                  &tablet_meta);
        COUNTER_UPDATE(ADD_CHILD_TIMER(profile, "CreateMetaUnlock", parent_timer_name),
                       static_cast<int64_t>(watch.reset()));
        if (!res.ok()) {
            LOG(WARNING) << "fail to create tablet meta. res=" << res
                         << ", root=" << data_dir->path();
            continue;
        }

        string tablet_dir =
                _gen_tablet_dir(data_dir->path(), tablet_meta->shard_id(), request.tablet_id);
        string schema_hash_dir = path_util::join_path_segments(
                tablet_dir, std::to_string(request.tablet_schema.schema_hash));
        // Because the tablet is removed asynchronously, so that the dir may still exist when BE
        // receive create-tablet request again, For example retried schema-change request
        bool exists = true;
        res = io::global_local_filesystem()->exists(schema_hash_dir, &exists);
        if (!res.ok()) {
            continue;
        }
        if (exists) {
            LOG(WARNING) << "skip this dir because tablet path exist, path=" << schema_hash_dir;
            continue;
        } else {
            Status st = io::global_local_filesystem()->create_directory(schema_hash_dir);
            if (!st.ok()) {
                continue;
            }
        }

        if (tablet_meta->partition_id() <= 0) {
            LOG(WARNING) << "invalid partition id " << tablet_meta->partition_id() << ", tablet "
                         << tablet_meta->tablet_id();
        }
        TabletSharedPtr new_tablet =
                std::make_shared<Tablet>(_engine, std::move(tablet_meta), data_dir);
        COUNTER_UPDATE(ADD_CHILD_TIMER(profile, "CreateTabletFromMeta", parent_timer_name),
                       static_cast<int64_t>(watch.reset()));
        return new_tablet;
    }
    return nullptr;
}

struct StagedCompanionIdentity {
    ChangelogPairPB pair;
    int64_t table_id;
    int64_t partition_id;
};

// Caller holds the companion header. Untagged companions follow normal orphan handling.
static bool read_staged_companion(Tablet* tablet, StagedCompanionIdentity* id) {
    const auto& tag = tablet->tablet_meta()->changelog_pair();
    if (!tag || tag->phase() != ChangelogPairPB::PREPARED || !changelog_pair::valid(*tag) ||
        tag->companion_tablet_id() != tablet->tablet_id() ||
        tag->companion_replica_id() != tablet->replica_id() ||
        tag->schema_hash() != tablet->schema_hash() ||
        static_cast<size_t>(tag->path_hash()) != tablet->data_dir()->path_hash()) {
        return false;
    }
    id->pair = *tag;
    id->table_id = tablet->table_id();
    id->partition_id = tablet->partition_id();
    return true;
}

// Caller holds only the base header. The pair identity includes both replicas.
static bool matches_companion_owner(Tablet* base, const StagedCompanionIdentity& id) {
    const auto& meta = base->tablet_meta();
    const auto& owner = meta->changelog_pair();
    return owner && !meta->is_changelog_tablet() && base->replica_id() == id.pair.base_replica_id() &&
           base->table_id() == id.table_id && base->partition_id() == id.partition_id &&
           changelog_pair::matches(*owner, id.pair);
}

static bool owns_staged_companion(Tablet* base, const StagedCompanionIdentity& id) {
    const auto& meta = base->tablet_meta();
    const auto& owner = meta->changelog_pair();
    return matches_companion_owner(base, id) && meta->changelog_tablet_id() == 0 &&
           (owner->phase() == ChangelogPairPB::PREPARED ||
            owner->phase() == ChangelogPairPB::CANCELLED);
}

Status TabletManager::drop_tablet(TTabletId tablet_id, TReplicaId replica_id,
                                  bool is_drop_table_or_partition) {
    return _drop_tablet(tablet_id, replica_id, false, is_drop_table_or_partition, false);
}

// Drop specified tablet.
Status TabletManager::_drop_tablet(TTabletId tablet_id, TReplicaId replica_id, bool keep_files,
                                   bool is_drop_table_or_partition, bool had_held_shard_lock,
                                   const Tablet* cancelled) {
    bool shutdown_saved = cancelled != nullptr;
    LOG(INFO) << "begin drop tablet. tablet_id=" << tablet_id << ", replica_id=" << replica_id
              << ", is_drop_table_or_partition=" << is_drop_table_or_partition
              << ", keep_files=" << keep_files;
    DorisMetrics::instance()->drop_tablet_requests_total->increment(1);

    RETURN_IF_ERROR(register_transition_tablet(tablet_id, "drop tablet"));
    Defer defer {[&]() { unregister_transition_tablet(tablet_id, "drop tablet"); }};

    if (!had_held_shard_lock && !cancelled) {
        if (auto owner = get_tablet(tablet_id)) {
            RETURN_IF_ERROR(_resume_preparation(owner.get()));
        }
    }

    // Fetch tablet which need to be dropped
    TabletSharedPtr to_drop_tablet;
    std::unique_lock<std::shared_timed_mutex> registration;
    {
        std::unique_lock<std::shared_mutex> wlock(_get_tablets_shard_lock(tablet_id),
                                                  std::defer_lock);
        if (!had_held_shard_lock) {
            wlock.lock();
        }
        to_drop_tablet = _get_tablet_unlocked(tablet_id);
        if (cancelled &&
            (to_drop_tablet.get() != cancelled || !cancelled->is_changelog_tablet() ||
             cancelled->tablet_state() != TabletState::TABLET_SHUTDOWN)) {
            return Status::Aborted("Changelog companion changed before removal");
        }
        if (to_drop_tablet == nullptr) {
            LOG(WARNING) << "fail to drop tablet because it does not exist. "
                         << "tablet_id=" << tablet_id;
            return Status::OK();
        }

        // We should compare replica id to avoid dropping new cloned tablet.
        // Iff request replica id is 0, FE may be an older release, then we drop this tablet as before.
        if (to_drop_tablet->replica_id() != replica_id && replica_id != 0) {
            return Status::Aborted("replica_id not match({} vs {})", to_drop_tablet->replica_id(),
                                   replica_id);
        }

        if (!had_held_shard_lock && !cancelled && !to_drop_tablet->is_changelog_tablet()) {
            std::shared_lock header(to_drop_tablet->get_header_lock(), std::try_to_lock);
            if (!header) {
                return Status::Aborted("Busy owner before drop");
            }
            const auto& tag = to_drop_tablet->tablet_meta()->changelog_pair();
            if (tag && tag->phase() == ChangelogPairPB::PREPARED) {
                auto prepared = *tag;
                header.unlock();
                wlock.unlock();
                RETURN_IF_ERROR(check_pending_activation(to_drop_tablet->data_dir(), prepared,
                                                          to_drop_tablet->tablet_uid().to_proto()));
                if (!wlock.try_lock() || _get_tablet_unlocked(tablet_id) != to_drop_tablet) {
                    return Status::Aborted("Changelog owner changed or busy during drop");
                }
            }
        }

        // FE drops may arrive after a report, including a legacy request with no
        // replica ID. Internal cancellation already checked writes under its migration pin.
        if (!had_held_shard_lock && !cancelled && to_drop_tablet->is_changelog_tablet()) {
            StagedCompanionIdentity id;
            std::shared_lock tag_lock(to_drop_tablet->get_header_lock(), std::try_to_lock);
            if (!tag_lock) {
                return Status::Aborted("Changelog companion busy during drop");
            }
            // After base DROP or migration, the owner can be absent or on another path.
            // Check the tag before matching paths. Keep the migration pin through shutdown
            // so a writer that already looked up this object cannot attach after the check.
            const bool has_events = has_private_receipt(*to_drop_tablet->tablet_meta());
            if (has_events && !to_drop_tablet->tablet_meta()->changelog_pair()) {
                return Status::Aborted("Missing owner tag on private changelog history");
            }
            if (to_drop_tablet->tablet_meta()->changelog_pair()) {
                if (!read_staged_companion(to_drop_tablet.get(), &id)) {
                    return Status::Aborted("Invalid changelog cleanup identity");
                }
                tag_lock.unlock();
                wlock.unlock();
                registration = std::unique_lock(to_drop_tablet->get_migration_lock(), std::try_to_lock);
                if (!registration || !to_drop_tablet->is_used()) {
                    return Status::Aborted("Changelog companion busy or unavailable during drop");
                }
                TabletMetaPB disk;
                TabletMetaPB owner_disk;
                RETURN_IF_ERROR(read_cleanup_header(to_drop_tablet->data_dir(), id.pair, &disk));
                RETURN_IF_ERROR(read_cleanup_owner(to_drop_tablet.get(), disk, &owner_disk));
                const bool on_disk_published = published_cleanup_owner(owner_disk, id.pair);
                if (on_disk_published && (has_events || has_private_receipt(disk))) {
                    return Status::Aborted("Unexpected private receipt on published companion");
                }
                bool pending = false;
                RETURN_IF_ERROR(inspect_companion_writes(_engine, to_drop_tablet.get(),
                                                         on_disk_published, &pending));
                if (pending) {
                    return Status::Aborted("Changelog companion still attached to a transaction");
                }
                // The unlocked lookup cannot authorize removal of a replacement replica.
                if (!wlock.try_lock() || _get_tablet_unlocked(tablet_id) != to_drop_tablet ||
                    !tag_lock.try_lock() ||
                    (replica_id != 0 && to_drop_tablet->replica_id() != replica_id)) {
                    return Status::Aborted("Changelog companion changed or busy during drop");
                }
                // A relocated or inconsistent tag is not an untagged orphan. A queued
                // generic DROP must not bypass the frozen path check in CANCEL.
                if (!read_staged_companion(to_drop_tablet.get(), &id)) {
                    return Status::Aborted("Unverified changelog companion identity or path");
                }
                tag_lock.unlock();
                auto& shard = _get_tablets_shard_lock(id.pair.base_tablet_id());
                std::shared_lock owner_shard(shard, std::defer_lock);
                if (&shard != wlock.mutex() && !owner_shard.try_lock()) {
                    return Status::Aborted("Changelog base shard busy during drop");
                }
                auto base = _get_tablet_unlocked(id.pair.base_tablet_id());
                const bool retired = !base;
                if (retired) {
                    // A companion can load first. Only a matching shutdown header proves
                    // the original owner was dropped. Never wait for GC under the shards.
                    std::shared_lock shutdown(_shutdown_tablets_lock, std::try_to_lock);
                    if (!shutdown) {
                        return Status::Aborted("Changelog shutdown list busy");
                    }
                    for (const auto& candidate : _shutdown_tablets) {
                        if (candidate->tablet_id() == id.pair.base_tablet_id()) {
                            if (base) {
                                return Status::Aborted("Ambiguous retired changelog owner");
                            }
                            base = candidate;
                        }
                    }
                }
                if (!base || base->data_dir() != to_drop_tablet->data_dir()) {
                    return Status::Aborted("Missing or relocated changelog owner");
                }
                std::shared_lock owner(base->get_header_lock(), std::try_to_lock);
                if (!owner || !matches_companion_owner(base.get(), id) ||
                    (retired && base->tablet_state() != TabletState::TABLET_SHUTDOWN)) {
                    return Status::Aborted("Unverified changelog owner");
                }
                // A published companion retains its PREPARED tag. Check the base link.
                const auto& meta = base->tablet_meta();
                const bool published = meta->changelog_pair()->phase() == ChangelogPairPB::PUBLISHED &&
                                       meta->changelog_tablet_id() == tablet_id;
                if (!published && !(retired && owns_staged_companion(base.get(), id))) {
                    return Status::Aborted("Changelog preparation may still own companion");
                }
                if (published != on_disk_published || !(base->tablet_uid() == owner_disk.tablet_uid()) ||
                    owner_disk.schema_hash() != base->schema_hash() ||
                    owner_disk.shard_id() != meta->shard_id() ||
                    owner_disk.tablet_state() != (retired ? PB_SHUTDOWN : PB_RUNNING) ||
                    !changelog_pair::matches(owner_disk.changelog_pair(), id.pair) ||
                    owner_disk.changelog_pair().phase() != meta->changelog_pair()->phase() ||
                    owner_disk.changelog_tablet_id() != meta->changelog_tablet_id() ||
                    !(to_drop_tablet->tablet_uid() == disk.tablet_uid()) ||
                    disk.tablet_state() != PB_RUNNING) {
                    return Status::Aborted("Changelog cleanup owner changed");
                }
                // Even an empty activation owns its companion until the base retires.
                // owner_disk includes a synced receipt before it is folded into the header.
                if (published && !retired && (meta->changelog_pair()->has_activation() ||
                                              owner_disk.changelog_pair().has_activation())) {
                    return Status::Aborted("Changelog companion still owned by live base activation");
                }
                // Both report DROP and explicit partition DROP must verify the
                // original private history before detaching the map entry.
                if (!published) {
                    owner.unlock();
                    std::unique_lock retire(to_drop_tablet->get_header_lock(), std::try_to_lock);
                    StagedCompanionIdentity current;
                    if (!retire || !read_staged_companion(to_drop_tablet.get(), &current) ||
                        !changelog_pair::matches(current.pair, id.pair) ||
                        current.table_id != id.table_id || current.partition_id != id.partition_id) {
                        return Status::Aborted("Changelog orphan changed before shutdown");
                    }
                    RETURN_IF_ERROR(verify_live_private_history(to_drop_tablet.get(), id.pair,
                                                              disk, base.get()));
                    if (!is_drop_table_or_partition && !keep_files) {
                        RETURN_IF_ERROR(to_drop_tablet->tablet_meta()->save_changelog_companion(
                                to_drop_tablet->data_dir(), true));
                        shutdown_saved = true;
                    } else {
                        // Fence late writers, retaining remote deletion before persistence.
                        RETURN_IF_ERROR(to_drop_tablet->set_tablet_state(TabletState::TABLET_SHUTDOWN));
                    }
                }
            }
        }

        _remove_tablet_from_partition(to_drop_tablet);
        tablet_map_t& tablet_map = _get_tablet_map(tablet_id);
        tablet_map.erase(tablet_id);
    }

    to_drop_tablet->clear_cache();

    {
        // drop tablet will update tablet meta, should lock
        std::lock_guard wrlock(to_drop_tablet->get_header_lock());
        SCOPED_SIMPLE_TRACE_IF_TIMEOUT(TRACE_TABLET_LOCK_THRESHOLD);
        // NOTE: has to update tablet here, but must not update tablet meta directly.
        // because other thread may hold the tablet object, they may save meta too.
        // If update meta directly here, other thread may override the meta
        // and the tablet will be loaded at restart time.
        // To avoid this exception, we first set the state of the tablet to `SHUTDOWN`.
        //
        // Until now, only the restore task uses keep files.
        RETURN_IF_ERROR(to_drop_tablet->set_tablet_state(TabletState::TABLET_SHUTDOWN));
        if (!keep_files) {
            LOG(INFO) << "set tablet to shutdown state and remove it from memory. "
                      << "tablet_id=" << tablet_id
                      << ", tablet_path=" << to_drop_tablet->tablet_path();
            // We must record unused remote rowsets path info to OlapMeta before tablet state is marked as TABLET_SHUTDOWN in OlapMeta,
            // otherwise if BE shutdown after saving tablet state, these remote rowsets path info will lost.
            if (is_drop_table_or_partition) {
                RETURN_IF_ERROR(to_drop_tablet->remove_all_remote_rowsets());
            }
            if (!shutdown_saved) {
                to_drop_tablet->save_meta();
            }
            {
                std::lock_guard<std::shared_mutex> wrdlock(_shutdown_tablets_lock);
                _shutdown_tablets.push_back(to_drop_tablet);
            }
        }
    }

    to_drop_tablet->deregister_tablet_from_dir();
    g_tablet_meta_schema_columns_count << -to_drop_tablet->tablet_meta()->tablet_columns_num();
    return Status::OK();
}

TabletSharedPtr TabletManager::get_tablet(TTabletId tablet_id, bool include_deleted, string* err,
                                          bool* missing) {
    std::shared_lock rdlock(_get_tablets_shard_lock(tablet_id));
    return _get_tablet_unlocked(tablet_id, include_deleted, err, missing);
}

std::vector<TabletSharedPtr> TabletManager::get_all_tablet(std::function<bool(Tablet*)>&& filter) {
    std::vector<TabletSharedPtr> res;
    for_each_tablet([&](const TabletSharedPtr& tablet) { res.emplace_back(tablet); },
                    std::move(filter));
    return res;
}

void TabletManager::for_each_tablet(std::function<void(const TabletSharedPtr&)>&& handler,
                                    std::function<bool(Tablet*)>&& filter) {
    std::vector<TabletSharedPtr> tablets;
    for (const auto& tablets_shard : _tablets_shards) {
        tablets.clear();
        {
            std::shared_lock rdlock(tablets_shard.lock);
            for (const auto& [id, tablet] : tablets_shard.tablet_map) {
                if (filter(tablet.get())) {
                    tablets.emplace_back(tablet);
                }
            }
        }
        for (const auto& tablet : tablets) {
            handler(tablet);
        }
    }
}

TabletSharedPtr TabletManager::_get_tablet_unlocked(TTabletId tablet_id, bool include_deleted,
                                                    string* err, bool* missing) {
    TabletSharedPtr tablet;
    tablet = _get_tablet_unlocked(tablet_id);
    if (tablet == nullptr && include_deleted) {
        std::shared_lock rdlock(_shutdown_tablets_lock);
        for (auto& deleted_tablet : _shutdown_tablets) {
            CHECK(deleted_tablet != nullptr) << "deleted tablet is nullptr";
            if (deleted_tablet->tablet_id() == tablet_id) {
                tablet = deleted_tablet;
                break;
            }
        }
    }

    // A known tablet on an unusable disk is different from a missing replica.
    if (missing != nullptr) {
        *missing = tablet == nullptr;
    }
    if (tablet == nullptr) {
        if (err != nullptr) {
            *err = "tablet does not exist. " + BackendOptions::get_localhost();
        }
        return nullptr;
    }
#ifndef BE_TEST
    if (!tablet->is_used()) {
        LOG(WARNING) << "tablet cannot be used. tablet=" << tablet_id;
        if (err != nullptr) {
            *err = "tablet cannot be used. " + BackendOptions::get_localhost();
        }
        return nullptr;
    }
#endif

    return tablet;
}

TabletSharedPtr TabletManager::get_tablet(TTabletId tablet_id, TabletUid tablet_uid,
                                          bool include_deleted, string* err) {
    std::shared_lock rdlock(_get_tablets_shard_lock(tablet_id));
    TabletSharedPtr tablet = _get_tablet_unlocked(tablet_id, include_deleted, err);
    if (tablet != nullptr && tablet->tablet_uid() == tablet_uid) {
        return tablet;
    }
    return nullptr;
}

uint64_t TabletManager::get_rowset_nums() {
    uint64_t rowset_nums = 0;
    for_each_tablet([&](const TabletSharedPtr& tablet) { rowset_nums += tablet->version_count(); },
                    filter_all_tablets);
    return rowset_nums;
}

uint64_t TabletManager::get_segment_nums() {
    uint64_t segment_nums = 0;
    for_each_tablet([&](const TabletSharedPtr& tablet) { segment_nums += tablet->segment_count(); },
                    filter_all_tablets);
    return segment_nums;
}

bool TabletManager::get_tablet_id_and_schema_hash_from_path(const string& path,
                                                            TTabletId* tablet_id,
                                                            TSchemaHash* schema_hash) {
    // the path like: /data/14/10080/964828783/
    static re2::RE2 normal_re("/data/\\d+/(\\d+)/(\\d+)($|/)");
    // match tablet schema hash data path, for example, the path is /data/1/16791/29998
    // 1 is shard id , 16791 is tablet id, 29998 is schema hash
    if (RE2::PartialMatch(path, normal_re, tablet_id, schema_hash)) {
        return true;
    }

    // If we can't match normal path pattern, this may be a path which is a empty tablet
    // directory. Use this pattern to match empty tablet directory. In this case schema_hash
    // will be set to zero.
    static re2::RE2 empty_tablet_re("/data/\\d+/(\\d+)($|/$)");
    if (!RE2::PartialMatch(path, empty_tablet_re, tablet_id)) {
        return false;
    }
    *schema_hash = 0;
    return true;
}

bool TabletManager::get_rowset_id_from_path(const string& path, RowsetId* rowset_id) {
    // the path like: /data/14/10080/964828783/02000000000000969144d8725cb62765f9af6cd3125d5a91_0.dat
    static re2::RE2 re("/data/\\d+/\\d+/\\d+/([A-Fa-f0-9]+)_.*");
    string id_str;
    bool ret = RE2::PartialMatch(path, re, &id_str);
    if (ret) {
        rowset_id->init(id_str);
        return true;
    }
    return false;
}

void TabletManager::get_tablet_stat(TTabletStatResult* result) {
    std::shared_ptr<std::vector<TTabletStat>> local_cache;
    {
        std::lock_guard<std::mutex> guard(_tablet_stat_cache_mutex);
        local_cache = _tablet_stat_list_cache;
    }
    result->__set_tablet_stat_list(*local_cache);
}

struct TabletScore {
    TabletSharedPtr tablet_ptr;
    uint32_t score = 0;
};

std::vector<TabletCompactionContext> TabletManager::find_best_tablets_to_compaction(
        CompactionType compaction_type, DataDir* data_dir,
        const std::unordered_set<TabletSharedPtr>& tablet_submitted_compaction,
        CompactionScoreStats* score_stats,
        const std::unordered_map<std::string_view, std::shared_ptr<CumulativeCompactionPolicy>>&
                all_cumulative_compaction_policies) {
    DCHECK(score_stats != nullptr);
    *score_stats = {};
    score_stats->scanned = true;
    int64_t now_ms = UnixMillis();
    const string& compaction_type_str = compaction_type == CompactionType::BASE_COMPACTION ? "base"
                                        : compaction_type == CompactionType::CHANGELOG_COMPACTION
                                                ? "changelog"
                                                : "cumulative";
    uint32_t highest_score = 0;
    TabletScore best_tablet_context;
    int64_t compaction_num_per_round =
            ExecEnv::GetInstance()->storage_engine().to_local().get_compaction_num_per_round();
    auto cmp = [](TabletScore left, TabletScore right) { return left.score > right.score; };
    std::priority_queue<TabletScore, std::vector<TabletScore>, decltype(cmp)> top_tablets(cmp);

    auto handler = [&](const TabletSharedPtr& tablet_ptr) {
        if (tablet_ptr->tablet_meta()->disable_auto_compaction()) {
            LOG_EVERY_N(INFO, 500) << "Tablet " << tablet_ptr->tablet_id()
                                   << " will be ignored by automatic compaction tasks since it's "
                                   << "set to disabled automatic compaction.";
            return;
        }

        if (config::enable_skip_tablet_compaction &&
            tablet_ptr->should_skip_compaction(compaction_type, UnixSeconds())) {
            return;
        }
        if (!tablet_ptr->can_do_compaction(data_dir->path_hash(), compaction_type)) {
            return;
        }

        auto search = tablet_submitted_compaction.find(tablet_ptr);
        if (search != tablet_submitted_compaction.end()) {
            return;
        }

        int64_t last_failure_ms = tablet_ptr->last_cumu_compaction_failure_time();
        if (compaction_type == CompactionType::BASE_COMPACTION) {
            last_failure_ms = tablet_ptr->last_base_compaction_failure_time();
        }
        if (now_ms - last_failure_ms <= config::tablet_sched_delay_time_ms) {
            VLOG_DEBUG << "Too often to check compaction, skip it. "
                       << "compaction_type=" << compaction_type_str
                       << ", last_failure_time_ms=" << last_failure_ms
                       << ", tablet_id=" << tablet_ptr->tablet_id();
            return;
        }

        if (compaction_type == CompactionType::BASE_COMPACTION) {
            std::unique_lock<std::mutex> lock(tablet_ptr->get_base_compaction_lock(),
                                              std::try_to_lock);
            if (!lock.owns_lock()) {
                LOG(INFO) << "can not get base lock: " << tablet_ptr->tablet_id();
                return;
            }
        } else {
            std::unique_lock<std::mutex> lock(tablet_ptr->get_cumulative_compaction_lock(),
                                              std::try_to_lock);
            if (!lock.owns_lock()) {
                LOG(INFO) << "can not get cumu lock: " << tablet_ptr->tablet_id();
                return;
            }
        }
        const auto& compaction_policy = tablet_ptr->tablet_meta()->compaction_policy();
        auto cumulative_compaction_policy =
                CumulativeCompactionPolicyFactory::get_cumulative_compaction_policy(
                        all_cumulative_compaction_policies, compaction_policy,
                        tablet_ptr->tablet_id());
        uint32_t current_compaction_score = tablet_ptr->calc_compaction_score(compaction_type);
        if (current_compaction_score < 5) {
            tablet_ptr->set_skip_compaction(true, compaction_type, UnixSeconds());
        }

        if (current_compaction_score <= 0) {
            return;
        }

        std::optional<bool> suitable_for_compaction;
        auto is_suitable = [&]() {
            if (!suitable_for_compaction.has_value()) {
                suitable_for_compaction = tablet_ptr->suitable_for_compaction(
                        compaction_type, cumulative_compaction_policy);
            }
            return suitable_for_compaction.value();
        };

        if (compaction_type == CompactionType::CUMULATIVE_COMPACTION) {
            int64_t* policy_max_score = compaction_policy == CUMULATIVE_TIME_SERIES_POLICY
                                                ? &score_stats->time_series_max_score
                                                : &score_stats->size_based_max_score;
            if (current_compaction_score > *policy_max_score && is_suitable()) {
                *policy_max_score = current_compaction_score;
            }
        }

        if (compaction_num_per_round > 1) {
            TabletScore ts;
            ts.score = current_compaction_score;
            ts.tablet_ptr = tablet_ptr;
            if ((top_tablets.size() >= compaction_num_per_round &&
                 current_compaction_score > top_tablets.top().score) ||
                top_tablets.size() < compaction_num_per_round) {
                if (is_suitable()) {
                    top_tablets.push(ts);
                    if (top_tablets.size() > compaction_num_per_round) {
                        top_tablets.pop();
                    }
                    highest_score = std::max(current_compaction_score, highest_score);
                }
            }
        } else {
            if (current_compaction_score > highest_score) {
                if (is_suitable()) {
                    highest_score = current_compaction_score;
                    best_tablet_context = {.tablet_ptr = tablet_ptr,
                                           .score = current_compaction_score};
                }
            }
        }
    };

    for_each_tablet(handler, filter_all_tablets);
    std::vector<TabletCompactionContext> picked_tablet_contexts;
    if (best_tablet_context.tablet_ptr != nullptr) {
        VLOG_CRITICAL << "Found the best tablet for compaction. "
                      << "compaction_type=" << compaction_type_str
                      << ", tablet_id=" << best_tablet_context.tablet_ptr->tablet_id()
                      << ", path=" << data_dir->path() << ", highest_score=" << highest_score;
        picked_tablet_contexts.emplace_back(
                TabletCompactionContext {.tablet = std::move(best_tablet_context.tablet_ptr)});
    }

    std::vector<TabletScore> reverse_top_tablets;
    while (!top_tablets.empty()) {
        reverse_top_tablets.emplace_back(top_tablets.top());
        top_tablets.pop();
    }

    for (auto it = reverse_top_tablets.rbegin(); it != reverse_top_tablets.rend(); ++it) {
        picked_tablet_contexts.emplace_back(TabletCompactionContext {.tablet = it->tablet_ptr});
    }

    score_stats->max_score = highest_score;
    return picked_tablet_contexts;
}

Status TabletManager::load_tablet_from_meta(DataDir* data_dir, TTabletId tablet_id,
                                            TSchemaHash schema_hash, std::string_view meta_binary,
                                            bool update_meta, bool force, bool restore,
                                            bool check_path) {
    TabletMetaSharedPtr tablet_meta(new TabletMeta());
    Status status = tablet_meta->deserialize(meta_binary);
    if (!status.ok()) {
        return Status::Error<HEADER_PB_PARSE_FAILED>(
                "fail to load tablet because can not parse meta_binary string. tablet_id={}, "
                "schema_hash={}, path={}, status={}",
                tablet_id, schema_hash, data_dir->path(), status);
    }

    if (update_meta && tablet_meta->changelog_pair() &&
        (tablet_meta->changelog_pair()->has_activation() ||
         tablet_meta->changelog_pair()->phase() == ChangelogPairPB::PREPARED)) {
        return Status::Aborted("Cannot assign a new UID to a staged or published changelog pair");
    }

    // check if tablet meta is valid
    if (tablet_meta->tablet_id() != tablet_id || tablet_meta->schema_hash() != schema_hash) {
        return Status::Error<HEADER_PB_PARSE_FAILED>(
                "fail to load tablet because meet invalid tablet meta. trying to load "
                "tablet(tablet_id={}, schema_hash={}), but meet tablet={}, path={}",
                tablet_id, schema_hash, tablet_meta->tablet_id(), data_dir->path());
    }
    if (tablet_meta->tablet_uid().hi == 0 && tablet_meta->tablet_uid().lo == 0) {
        return Status::Error<HEADER_PB_PARSE_FAILED>(
                "fail to load tablet because its uid == 0. tablet={}, path={}",
                tablet_meta->tablet_id(), data_dir->path());
    }

    if (restore) {
        // we're restoring tablet from trash, tablet state should be changed from shutdown back to running
        tablet_meta->set_tablet_state(TabletState::TABLET_RUNNING);
    }

    if (tablet_meta->partition_id() == 0) {
        LOG(WARNING) << "tablet=" << tablet_id << " load from meta but partition id eq 0";
    }

    TabletSharedPtr tablet = std::make_shared<Tablet>(_engine, std::move(tablet_meta), data_dir);

    // NOTE: method load_tablet_from_meta could be called by two cases as below
    // case 1: BE start;
    // case 2: Clone Task/Restore
    // For case 1 doesn't need path check because BE is just starting and not ready,
    // just check tablet meta status to judge whether tablet is delete is enough.
    // For case 2, If a tablet has just been copied to local BE,
    // it may be cleared by gc-thread(see perform_tablet_gc) because the tablet meta may not be loaded to memory.
    // So clone task should check path and then failed and retry in this case.
    if (check_path) {
        bool exists = true;
        RETURN_IF_ERROR(io::global_local_filesystem()->exists(tablet->tablet_path(), &exists));
        if (!exists) {
            return Status::Error<TABLE_ALREADY_DELETED_ERROR>(
                    "tablet path not exists, create tablet failed, path={}", tablet->tablet_path());
        }
    }

    if (tablet->tablet_meta()->tablet_state() == TabletState::TABLET_SHUTDOWN) {
        {
            std::lock_guard<std::shared_mutex> shutdown_tablets_wrlock(_shutdown_tablets_lock);
            // A reload during cancellation must not enqueue the same shutdown twice.
            RETURN_IF_ERROR(_check_changelog_map_change(tablet_id));
            _shutdown_tablets.push_back(tablet);
        }
        return Status::Error<TABLE_ALREADY_DELETED_ERROR>(
                "fail to load tablet because it is to be deleted. tablet_id={}, schema_hash={}, "
                "path={}",
                tablet_id, schema_hash, data_dir->path());
    }
    // NOTE: We do not check tablet's initial version here, because if BE restarts when
    // one tablet is doing schema-change, we may meet empty tablet.
    if (tablet->max_version().first == -1 &&
        tablet->tablet_state() == TabletState::TABLET_RUNNING) {
        // tablet state is invalid, drop tablet
        return Status::Error<TABLE_INDEX_VALIDATE_ERROR>(
                "fail to load tablet. it is in running state but without delta. tablet={}, path={}",
                tablet->tablet_id(), data_dir->path());
    }

    RETURN_NOT_OK_STATUS_WITH_WARN(
            tablet->init(), absl::Substitute("tablet init failed. tablet=$0", tablet->tablet_id()));

    RuntimeProfile profile("CreateTablet");
    std::lock_guard<std::shared_mutex> wrlock(_get_tablets_shard_lock(tablet_id));
    RETURN_IF_ERROR(_check_changelog_map_change(tablet_id));
    RETURN_NOT_OK_STATUS_WITH_WARN(
            _add_tablet_unlocked(tablet_id, tablet, update_meta, force, &profile),
            absl::Substitute("fail to add tablet. tablet=$0", tablet->tablet_id()));

    return Status::OK();
}

Status TabletManager::load_tablet_from_dir(DataDir* store, TTabletId tablet_id,
                                           SchemaHash schema_hash, const string& schema_hash_path,
                                           bool force, bool restore, Tablet* migration_source) {
    LOG(INFO) << "begin to load tablet from dir. "
              << " tablet_id=" << tablet_id << " schema_hash=" << schema_hash
              << " path = " << schema_hash_path << " force = " << force << " restore = " << restore;
    // Reserve before changing binlog files or replacing an existing header.
    RETURN_IF_ERROR(register_transition_tablet(tablet_id, "load tablet directory"));
    Defer release([&] { unregister_transition_tablet(tablet_id, "load tablet directory"); });
    if (auto current = get_tablet(tablet_id)) {
        RETURN_IF_ERROR(check_changelog_replacement(current.get()));
    }
    std::string header_path = TabletMeta::construct_header_file_path(schema_hash_path, tablet_id);
    // should change shard id before load tablet
    std::string shard_path =
            path_util::dir_name(path_util::dir_name(path_util::dir_name(header_path)));
    std::string shard_str = shard_path.substr(shard_path.find_last_of('/') + 1);
    int32_t shard = static_cast<int32_t>(stol(shard_str));

    bool exists = false;
    RETURN_IF_ERROR(io::global_local_filesystem()->exists(header_path, &exists));
    if (!exists) {
        return Status::Error<NOT_FOUND>("fail to find header file. [header_path={}]", header_path);
    }

    TabletMetaSharedPtr tablet_meta(new TabletMeta());
    if (!tablet_meta->create_from_file(header_path).ok()) {
        return Status::Error<ENGINE_LOAD_INDEX_TABLE_ERROR>(
                "fail to load tablet_meta. file_path={}", header_path);
    }
    TabletUid tablet_uid = TabletUid::gen_uid();

    // remove rowset binlog metas
    auto binlog_metas_file = fmt::format("{}/rowset_binlog_metas.pb", schema_hash_path);
    bool binlog_metas_file_exists = false;
    auto file_exists_status =
            io::global_local_filesystem()->exists(binlog_metas_file, &binlog_metas_file_exists);
    if (!file_exists_status.ok()) {
        return file_exists_status;
    }
    bool contain_binlog = false;
    RowsetBinlogMetasPB rowset_binlog_metas_pb;
    if (binlog_metas_file_exists) {
        auto binlog_meta_filesize = std::filesystem::file_size(binlog_metas_file);
        if (binlog_meta_filesize > 0) {
            contain_binlog = true;
            RETURN_IF_ERROR(read_pb(binlog_metas_file, &rowset_binlog_metas_pb));
            VLOG_DEBUG << "load rowset binlog metas from file. file_path=" << binlog_metas_file;
        }
        RETURN_IF_ERROR(io::global_local_filesystem()->delete_file(binlog_metas_file));
    }
    if (contain_binlog) {
        auto binlog_dir = fmt::format("{}/_binlog", schema_hash_path);
        RETURN_IF_ERROR(io::global_local_filesystem()->create_directory(binlog_dir));

        std::vector<io::FileInfo> files;
        RETURN_IF_ERROR(
                io::global_local_filesystem()->list(schema_hash_path, true, &files, &exists));
        for (auto& file : files) {
            auto& filename = file.file_name;
            std::string new_suffix;
            std::string old_suffix;

            if (filename.ends_with(".binlog")) {
                old_suffix = ".binlog";
                new_suffix = ".dat";
            } else if (filename.ends_with(".binlog-index")) {
                old_suffix = ".binlog-index";
                new_suffix = ".idx";
            } else {
                continue;
            }

            std::string new_filename = filename;
            new_filename.replace(filename.size() - old_suffix.size(), old_suffix.size(),
                                 new_suffix);
            auto from = fmt::format("{}/{}", schema_hash_path, filename);
            auto to = fmt::format("{}/_binlog/{}", schema_hash_path, new_filename);
            RETURN_IF_ERROR(io::global_local_filesystem()->rename(from, to));
        }

        auto* meta = store->get_meta();
        // if ingest binlog metas error, it will be gc in gc_unused_binlog_metas
        RETURN_IF_ERROR(
                RowsetMetaManager::ingest_binlog_metas(meta, tablet_uid, &rowset_binlog_metas_pb));
    }

    // has to change shard id here, because meta file maybe copied from other source
    // its shard is different from local shard
    tablet_meta->set_shard_id(shard);
    // load dir is called by clone, restore, storage migration
    // should change tablet uid when tablet object changed
    tablet_meta->set_tablet_uid(std::move(tablet_uid));
    // Only the local migration task can attest to the handoff. Clone, restore
    // and loading a second header with the same IDs must never mint this proof.
    tablet_meta->_changelog_migration.reset();
    if (migration_source && !force && !restore && !tablet_meta->is_changelog_tablet() &&
        !tablet_meta->changelog_pair() && tablet_meta->changelog_tablet_id() == 0) {
        if (get_tablet(tablet_id).get() != migration_source) {
            return Status::Aborted("Migration source changed before handoff");
        }
        std::shared_lock header(migration_source->get_header_lock());
        const auto& from = migration_source->tablet_meta();
        if (from->tablet_state() == TabletState::TABLET_RUNNING && !from->in_restore_mode() &&
            !from->is_changelog_tablet() && !from->changelog_pair() &&
            from->changelog_tablet_id() == 0 && from->replica_id() == tablet_meta->replica_id() &&
            from->table_id() == tablet_meta->table_id() &&
            from->partition_id() == tablet_meta->partition_id() &&
            from->schema_hash() == tablet_meta->schema_hash() &&
            from->max_version() == tablet_meta->max_version()) {
            auto move = std::make_shared<ChangelogMigrationPB>();
            *move->mutable_source_uid() = from->tablet_uid().to_proto();
            *move->mutable_destination_uid() = tablet_meta->tablet_uid().to_proto();
            move->set_source_path(migration_source->data_dir()->path_hash());
            move->set_destination_path(store->path_hash());
            move->set_version(from->max_version().second);
            tablet_meta->_changelog_migration = std::move(move);
        }
    }
    std::string meta_binary;
    tablet_meta->serialize(&meta_binary);
    RETURN_NOT_OK_STATUS_WITH_WARN(
            load_tablet_from_meta(store, tablet_id, schema_hash, meta_binary, true, force, restore,
                                  true),
            absl::Substitute("fail to load tablet. header_path=$0", header_path));

    return Status::OK();
}

Status TabletManager::report_tablet_info(TTabletInfo* tablet_info) {
    LOG(INFO) << "begin to process report tablet info."
              << "tablet_id=" << tablet_info->tablet_id;

    Status res = Status::OK();

    TabletSharedPtr tablet = get_tablet(tablet_info->tablet_id);
    if (tablet == nullptr) {
        return Status::Error<TABLE_NOT_FOUND>("can't find tablet={}", tablet_info->tablet_id);
    }

    tablet->build_tablet_report_info(tablet_info);
    VLOG_TRACE << "success to process report tablet info.";
    return res;
}

// Full reports should not enqueue generic drops for an in-flight preparation.
// The drop path independently rechecks ownership in case a task is already queued.
static bool is_pending_changelog_companion(TabletManager& manager, Tablet* tablet) {
    StagedCompanionIdentity id;
    {
        std::shared_lock lock(tablet->get_header_lock());
        if (!read_staged_companion(tablet, &id)) {
            return false;
        }
    }
    auto base = manager.get_tablet(id.pair.base_tablet_id());
    if (!base || base->data_dir() != tablet->data_dir()) {
        return false;
    }
    std::shared_lock lock(base->get_header_lock());
    return owns_staged_companion(base.get(), id);
}

void TabletManager::build_all_report_tablets_info(std::map<TTabletId, TTablet>* tablets_info,
                                                  ActiveTabletCollector* active) {
    DCHECK(tablets_info != nullptr);
    if (active) {
        active->start();
    }
    VLOG_NOTICE << "begin to build all report tablets info";

    // build the expired txn map first, outside the tablet map lock
    std::map<TabletInfo, std::vector<int64_t>> expire_txn_map;
    _engine.txn_manager()->build_expire_txn_map(&expire_txn_map);
    LOG(INFO) << "find expired transactions for " << expire_txn_map.size() << " tablets";

    HistogramStat tablet_version_num_hist;
    auto local_cache = std::make_shared<std::vector<TTabletStat>>();
    auto handler = [&](const TabletSharedPtr& tablet) {
        // Only the owning switch can retire an unpublished companion.
        if (tablet->is_changelog_tablet() && is_pending_changelog_companion(*this, tablet.get())) {
            return;
        }
        if (active) {
            active->collect(tablet);
        }
        auto& t_tablet = (*tablets_info)[tablet->tablet_id()];
        TTabletInfo& tablet_info = t_tablet.tablet_infos.emplace_back();
        tablet->build_tablet_report_info(&tablet_info, true, true);
        // find expired transaction corresponding to this tablet
        TabletInfo tinfo(tablet->tablet_id(), tablet->tablet_uid());
        auto find = expire_txn_map.find(tinfo);
        if (find != expire_txn_map.end()) {
            tablet_info.__set_transaction_ids(find->second);
            expire_txn_map.erase(find);
        }
        tablet_version_num_hist.add(tablet_info.total_version_count);
        auto& t_tablet_stat = local_cache->emplace_back();
        t_tablet_stat.__set_tablet_id(tablet_info.tablet_id);
        t_tablet_stat.__set_data_size(tablet_info.data_size);
        t_tablet_stat.__set_remote_data_size(tablet_info.remote_data_size);
        t_tablet_stat.__set_row_count(tablet_info.row_count);
        t_tablet_stat.__set_total_version_count(tablet_info.total_version_count);
        t_tablet_stat.__set_visible_version_count(tablet_info.visible_version_count);
        t_tablet_stat.__set_visible_version(tablet_info.version);
        t_tablet_stat.__set_local_index_size(tablet_info.local_index_size);
        t_tablet_stat.__set_local_segment_size(tablet_info.local_segment_size);
        t_tablet_stat.__set_remote_index_size(tablet_info.remote_index_size);
        t_tablet_stat.__set_remote_segment_size(tablet_info.remote_segment_size);
    };
    for_each_tablet(handler, filter_all_tablets);

    {
        std::lock_guard<std::mutex> guard(_tablet_stat_cache_mutex);
        _tablet_stat_list_cache.swap(local_cache);
    }
    DorisMetrics::instance()->tablet_version_num_distribution->set_histogram(
            tablet_version_num_hist);
    LOG(INFO) << "success to build all report tablets info. tablet_count=" << tablets_info->size();
}

Status TabletManager::start_trash_sweep() {
    DBUG_EXECUTE_IF("TabletManager.start_trash_sweep.sleep", DBUG_BLOCK);
    std::unique_lock<std::mutex> lock(_gc_tablets_lock, std::defer_lock);
    if (!lock.try_lock()) {
        return Status::OK();
    }

    for_each_tablet([](const TabletSharedPtr& tablet) { tablet->delete_expired_stale_rowset(); },
                    filter_all_tablets);

    if (config::enable_check_agg_and_remove_pre_rowsets_delete_bitmap) {
        int64_t max_useless_rowset_count = 0;
        int64_t tablet_id_with_max_useless_rowset_count = 0;
        int64_t max_useless_rowset_version_count = 0;
        int64_t tablet_id_with_max_useless_rowset_version_count = 0;
        OlapStopWatch watch;
        for_each_tablet(
                [&](const TabletSharedPtr& tablet) {
                    int64_t useless_rowset_count = 0;
                    int64_t useless_rowset_version_count = 0;
                    tablet->check_agg_delete_bitmap_for_stale_rowsets(useless_rowset_count,
                                                                      useless_rowset_version_count);
                    if (useless_rowset_count > max_useless_rowset_count) {
                        max_useless_rowset_count = useless_rowset_count;
                        tablet_id_with_max_useless_rowset_count = tablet->tablet_id();
                    }
                    if (useless_rowset_version_count > max_useless_rowset_version_count) {
                        max_useless_rowset_version_count = useless_rowset_version_count;
                        tablet_id_with_max_useless_rowset_version_count = tablet->tablet_id();
                    }
                },
                filter_all_tablets);
        g_max_rowsets_with_useless_delete_bitmap.set_value(max_useless_rowset_count);
        g_max_rowsets_with_useless_delete_bitmap_version.set_value(
                max_useless_rowset_version_count);
        LOG(INFO) << "finish check_agg_delete_bitmap_for_stale_rowsets, cost(us)="
                  << watch.get_elapse_time_us()
                  << ". max useless rowset count=" << max_useless_rowset_count
                  << ", tablet_id=" << tablet_id_with_max_useless_rowset_count
                  << ", max useless rowset version count=" << max_useless_rowset_version_count
                  << ", tablet_id=" << tablet_id_with_max_useless_rowset_version_count;
    }

    std::list<TabletSharedPtr>::iterator last_it;
    {
        std::shared_lock rdlock(_shutdown_tablets_lock);
        last_it = _shutdown_tablets.begin();
        if (last_it == _shutdown_tablets.end()) {
            return Status::OK();
        }
    }

    auto get_batch_tablets = [this, &last_it](int limit) {
        std::vector<TabletSharedPtr> batch_tablets;
        std::lock_guard<std::shared_mutex> wrdlock(_shutdown_tablets_lock);
        while (last_it != _shutdown_tablets.end() && batch_tablets.size() < limit) {
            // it means current tablet is referenced by other thread
            if (last_it->use_count() > 1) {
                last_it++;
            } else {
                batch_tablets.push_back(*last_it);
                last_it = _shutdown_tablets.erase(last_it);
            }
        }

        return batch_tablets;
    };

    std::list<TabletSharedPtr> failed_tablets;
    // return true if need continue delete
    auto delete_one_batch = [this, get_batch_tablets, &failed_tablets]() -> bool {
        int limit = 200;
        for (;;) {
            auto batch_tablets = get_batch_tablets(limit);
            for (const auto& tablet : batch_tablets) {
                if (_move_tablet_to_trash(tablet)) {
                    limit--;
                } else {
                    failed_tablets.push_back(tablet);
                }
            }
            if (limit <= 0) {
                return true;
            }
            if (batch_tablets.empty()) {
                return false;
            }
        }

        return false;
    };

    while (delete_one_batch()) {
#ifndef BE_TEST
        sleep(1);
#endif
    }

    if (!failed_tablets.empty()) {
        std::lock_guard<std::shared_mutex> wrlock(_shutdown_tablets_lock);
        _shutdown_tablets.splice(_shutdown_tablets.end(), failed_tablets);
    }

    return Status::OK();
}

// The shutdown list is the last ownership proof used by generic DROP. Keep the
// base through recovery even when only the companion's RocksDB header is visible.
// Called on a detached sweep candidate, outside the shutdown list and tablet locks.
static bool can_sweep_changelog_header(TabletManager& manager, Tablet* tablet,
                                       const TabletMeta& stored) {
    const auto& tag = tablet->tablet_meta()->changelog_pair();
    const auto& disk = stored.changelog_pair();
    if (!tag && !disk) {
        return !has_private_receipt(stored) && !has_private_receipt(*tablet->tablet_meta());
    }
    if (!tag || !disk || !changelog_pair::matches(*tag, *disk) || tag->phase() != disk->phase() ||
        !tablet->is_used() || tablet->data_dir()->path_hash() != static_cast<size_t>(tag->path_hash()) ||
        stored.tablet_id() != tablet->tablet_id() || stored.replica_id() != tablet->replica_id() ||
        stored.table_id() != tablet->table_id() || stored.partition_id() != tablet->partition_id() ||
        stored.schema_hash() != tablet->schema_hash() ||
        stored.shard_id() != tablet->tablet_meta()->shard_id() ||
        stored.changelog_tablet_id() != tablet->tablet_meta()->changelog_tablet_id() ||
        stored.is_changelog_tablet() != tablet->is_changelog_tablet()) {
        return false;
    }
    if (stored.is_changelog_tablet()) {
        // A crash can leave a committed attachment only in RocksDB.
        std::unique_lock pin(tablet->get_migration_lock(), std::try_to_lock);
        TabletMetaPB header;
        TabletMetaPB owner;
        if (!pin || tag->phase() != ChangelogPairPB::PREPARED || stored.changelog_tablet_id() != 0 ||
            stored.tablet_id() != tag->companion_tablet_id() ||
            stored.replica_id() != tag->companion_replica_id() ||
            stored.schema_hash() != tag->schema_hash() ||
            !read_cleanup_header(tablet->data_dir(), *tag, &header).ok() ||
            header.tablet_state() != PB_SHUTDOWN || !(tablet->tablet_uid() == header.tablet_uid()) ||
            !read_pair_owner(tablet->data_dir(), *tag, header.table_id(), header.partition_id(),
                             &owner).ok()) {
            return false;
        }
        const auto& prior = owner.changelog_pair();
        // A newer job may already have replaced the cancellation fence.
        // It cannot authorize any of its own rows in this retired tablet.
        const bool superseded = prior.job_id() > tag->job_id() &&
                                prior.period_id() > tag->period_id() &&
                                prior.base_tablet_id() == tag->base_tablet_id() &&
                                prior.base_replica_id() == tag->base_replica_id() &&
                                prior.path_hash() == tag->path_hash() &&
                                prior.companion_tablet_id() != tag->companion_tablet_id() &&
                                prior.companion_replica_id() != tag->companion_replica_id();
        if (superseded && (tag->has_activation() || disk->has_activation())) {
            return false;
        }
        if (!read_activation(tablet->data_dir(), header, &owner, superseded).ok()) {
            return false;
        }
        if (published_cleanup_owner(owner, *tag)) {
            return !has_private_receipt(header) && !has_private_receipt(*tablet->tablet_meta()) &&
                   check_companion_rowsets(tablet, true).ok();
        }
        const auto& decision = owner.changelog_pair();
        const bool retired = changelog_pair::matches(decision, *tag) &&
                             owner.changelog_tablet_id() == 0 &&
                             (decision.phase() == ChangelogPairPB::CANCELLED ||
                              (decision.phase() == ChangelogPairPB::PREPARED &&
                               owner.tablet_state() == PB_SHUTDOWN));
        return (retired || superseded) && check_companion_rowsets(tablet, false).ok() &&
               owns_cleanup_history(header, TabletUid(owner.tablet_uid()), owner.schema_hash()) &&
               matches_cleanup_copy(tablet, header);
    }
    if (stored.tablet_id() != tag->base_tablet_id() || stored.replica_id() != tag->base_replica_id() ||
        manager.check_tablet_id_exist(tag->companion_tablet_id())) {
        return false;
    }
    // SHUTDOWN alone is not a completed sweep. A failed move or an unresolved
    // durable rowset can still defer the companion, so wait for header removal.
    return check_changelog_companion_absent(tablet, *tag, false).ok();
}

bool TabletManager::_move_tablet_to_trash(const TabletSharedPtr& tablet) {
    RETURN_IF_ERROR(register_transition_tablet(tablet->tablet_id(), "move to trash"));
    Defer defer {[&]() { unregister_transition_tablet(tablet->tablet_id(), "move to trash"); }};

    const bool tagged = tablet->tablet_meta()->changelog_pair().has_value() ||
                        has_private_receipt(*tablet->tablet_meta());
    if (tagged && check_tablet_id_exist(tablet->tablet_id())) {
        return false;
    }
    TabletSharedPtr tablet_in_not_shutdown = tagged ? nullptr : get_tablet(tablet->tablet_id());
    if (tablet_in_not_shutdown) {
        // A crash or failed second Put may leave only the live cancellation.
        // Do not sweep the exact retired source before the retry can finish.
        const auto& move = tablet_in_not_shutdown->tablet_meta()->_changelog_migration;
        if (move && tablet->tablet_uid() == move->source_uid()) {
            if (!_resume_preparation(tablet_in_not_shutdown.get()).ok()) {
                return false;
            }
            std::shared_lock lock(tablet_in_not_shutdown->get_header_lock(), std::try_to_lock);
            if (!lock) {
                return false;
            }
            const auto& pair = tablet_in_not_shutdown->tablet_meta()->changelog_pair();
            if (pair && pair->path_hash() == move->source_path()) {
                return false;
            }
        }
        TSchemaHash schema_hash_not_shutdown = tablet_in_not_shutdown->schema_hash();
        size_t path_hash_not_shutdown = tablet_in_not_shutdown->data_dir()->path_hash();
        if (tablet->schema_hash() == schema_hash_not_shutdown &&
            tablet->data_dir()->path_hash() == path_hash_not_shutdown) {
            tablet->clear_cache();
            // shard_id in memory not eq shard_id in shutdown
            if (tablet_in_not_shutdown->tablet_path() != tablet->tablet_path()) {
                LOG(INFO) << "tablet path not eq shutdown tablet path, move it to trash, tablet_id="
                          << tablet_in_not_shutdown->tablet_id()
                          << ", mem manager tablet path=" << tablet_in_not_shutdown->tablet_path()
                          << ", shutdown tablet path=" << tablet->tablet_path();
                return tablet->data_dir()->move_to_trash(tablet->tablet_path());
            } else {
                LOG(INFO) << "tablet path eq shutdown tablet path, not move to trash, tablet_id="
                          << tablet_in_not_shutdown->tablet_id()
                          << ", mem manager tablet path=" << tablet_in_not_shutdown->tablet_path()
                          << ", shutdown tablet path=" << tablet->tablet_path();
                return true;
            }
        }
    }

    TabletMetaSharedPtr tablet_meta(new TabletMeta());
    int64_t get_meta_ts = MonotonicMicros();
    Status check_st = TabletMetaManager::get_meta(tablet->data_dir(), tablet->tablet_id(),
                                                  tablet->schema_hash(), tablet_meta);
    if (tagged && !check_st.ok()) {
        // A missing header cannot authorize deleting a tagged directory.
        return false;
    }
    if (check_st.ok()) {
        if (tablet_meta->tablet_state() != TabletState::TABLET_SHUTDOWN ||
            tablet_meta->tablet_uid() != tablet->tablet_uid()) {
            LOG(WARNING) << "tablet's state changed to normal, skip remove dirs"
                         << " tablet id = " << tablet_meta->tablet_id()
                         << " schema hash = " << tablet_meta->schema_hash()
                         << " old tablet_uid=" << tablet->tablet_uid()
                         << " cur tablet_uid=" << tablet_meta->tablet_uid();
            return !tagged;
        }
        if (!can_sweep_changelog_header(*this, tablet.get(), *tablet_meta)) {
            return false;
        }

        tablet->clear_cache();

        // move data to trash
        const auto& tablet_path = tablet->tablet_path();
        bool exists = false;
        Status exists_st = io::global_local_filesystem()->exists(tablet_path, &exists);
        if (!exists_st) {
            return false;
        }
        if (exists) {
            // take snapshot of tablet meta
            auto meta_file_path = fmt::format("{}/{}.hdr", tablet_path, tablet->tablet_id());
            int64_t save_meta_ts = MonotonicMicros();
            auto save_st = tablet->tablet_meta()->save(meta_file_path);
            if (!save_st.ok()) {
                LOG(WARNING) << "failed to save meta, tablet_id=" << tablet_meta->tablet_id()
                             << ", tablet_uid=" << tablet_meta->tablet_uid()
                             << ", error=" << save_st;
                return false;
            }
            int64_t now = MonotonicMicros();
            LOG(INFO) << "start to move tablet to trash. " << tablet_path
                      << ". rocksdb get meta cost " << (save_meta_ts - get_meta_ts)
                      << " us, rocksdb save meta cost " << (now - save_meta_ts) << " us";
            Status rm_st = tablet->data_dir()->move_to_trash(tablet_path);
            if (!rm_st.ok()) {
                LOG(WARNING) << "fail to move dir to trash. " << tablet_path;
                return false;
            }
        }
        // remove tablet meta
        auto remove_st = TabletMetaManager::remove(tablet->data_dir(), tablet->tablet_id(),
                                                   tablet->schema_hash());
        if (!remove_st.ok()) {
            LOG(WARNING) << "failed to remove meta, tablet_id=" << tablet_meta->tablet_id()
                         << ", tablet_uid=" << tablet_meta->tablet_uid() << ", error=" << remove_st;
            return false;
        }
        LOG(INFO) << "successfully move tablet to trash. "
                  << "tablet_id=" << tablet->tablet_id()
                  << ", schema_hash=" << tablet->schema_hash() << ", tablet_path=" << tablet_path;
        return true;
    } else {
        tablet->clear_cache();
        // if could not find tablet info in meta store, then check if dir existed
        const auto& tablet_path = tablet->tablet_path();
        bool exists = false;
        Status exists_st = io::global_local_filesystem()->exists(tablet_path, &exists);
        if (!exists_st) {
            return false;
        }
        if (exists) {
            if (check_st.is<META_KEY_NOT_FOUND>()) {
                LOG(INFO) << "could not find tablet meta in rocksdb, so just delete it path "
                          << "tablet_id=" << tablet->tablet_id()
                          << ", schema_hash=" << tablet->schema_hash()
                          << ", delete tablet_path=" << tablet_path;
                RETURN_IF_ERROR(io::global_local_filesystem()->delete_directory(tablet_path));
                RETURN_IF_ERROR(DataDir::delete_tablet_parent_path_if_empty(tablet_path));
                return true;
            }
            LOG(WARNING) << "errors while load meta from store, skip this tablet. "
                         << "tablet_id=" << tablet->tablet_id()
                         << ", schema_hash=" << tablet->schema_hash();
            return false;
        } else {
            LOG(INFO) << "could not find tablet dir, skip it and remove it from gc-queue. "
                      << "tablet_id=" << tablet->tablet_id()
                      << ", schema_hash=" << tablet->schema_hash()
                      << ", tablet_path=" << tablet_path;
            return true;
        }
    }
}

Status TabletManager::register_transition_tablet(int64_t tablet_id, std::string reason) {
    tablets_shard& shard = _get_tablets_shard(tablet_id);
    std::thread::id thread_id = std::this_thread::get_id();
    std::lock_guard<std::mutex> lk(shard.lock_for_transition);
    if (auto search = shard.tablets_under_transition.find(tablet_id);
        search == shard.tablets_under_transition.end()) {
        // not found
        shard.tablets_under_transition[tablet_id] = std::make_tuple(reason, thread_id, 1);
        LOG(INFO) << "add tablet_id= " << tablet_id << " to map, reason=" << reason
                  << ", lock times=1, thread_id_in_map=" << thread_id;
        return Status::OK();
    } else {
        // found
        auto& [r, thread_id_in_map, lock_times] = search->second;
        if (thread_id != thread_id_in_map) {
            // other thread, failed
            LOG(INFO) << "tablet_id = " << tablet_id << " is doing " << r
                      << ", thread_id_in_map=" << thread_id_in_map << " , add reason=" << reason
                      << ", thread_id=" << thread_id;
            return Status::InternalError<false>("{} failed try later, tablet_id={}", reason,
                                                tablet_id);
        }
        // add lock times
        ++lock_times;
        LOG(INFO) << "add tablet_id= " << tablet_id << " to map, reason=" << reason
                  << ", lock times=" << lock_times << ", thread_id_in_map=" << thread_id_in_map;
        return Status::OK();
    }
}

void TabletManager::unregister_transition_tablet(int64_t tablet_id, std::string reason) {
    tablets_shard& shard = _get_tablets_shard(tablet_id);
    std::thread::id thread_id = std::this_thread::get_id();
    std::lock_guard<std::mutex> lk(shard.lock_for_transition);
    if (auto search = shard.tablets_under_transition.find(tablet_id);
        search == shard.tablets_under_transition.end()) {
        // impossible, bug
        DCHECK(false) << "tablet " << tablet_id
                      << " must be found, before unreg must have been reg";
    } else {
        auto& [r, thread_id_in_map, lock_times] = search->second;
        if (thread_id_in_map != thread_id) {
            // impossible, bug
            DCHECK(false) << "tablet " << tablet_id << " unreg thread must same reg thread";
        }
        // sub lock times
        --lock_times;
        if (lock_times != 0) {
            LOG(INFO) << "erase tablet_id= " << tablet_id << " from map, reason=" << reason
                      << ", left=" << lock_times << ", thread_id_in_map=" << thread_id_in_map;
        } else {
            LOG(INFO) << "erase tablet_id= " << tablet_id << " from map, reason=" << reason
                      << ", thread_id_in_map=" << thread_id_in_map;
            shard.tablets_under_transition.erase(tablet_id);
        }
    }
}

void TabletManager::try_delete_unused_tablet_path(DataDir* data_dir, TTabletId tablet_id,
                                                  SchemaHash schema_hash,
                                                  const string& schema_hash_path,
                                                  int16_t shard_id) {
    // acquire the read lock, so that there is no creating tablet or load tablet from meta tasks
    // create tablet and load tablet task should check whether the dir exists
    tablets_shard& shard = _get_tablets_shard(tablet_id);
    std::shared_lock rdlock(shard.lock);

    // check if meta already exists
    TabletMetaSharedPtr tablet_meta(new TabletMeta());
    Status check_st = TabletMetaManager::get_meta(data_dir, tablet_id, schema_hash, tablet_meta);
    if (check_st.ok() && (tablet_meta->shard_id() == shard_id || tablet_meta->changelog_pair() ||
                          has_private_receipt(*tablet_meta))) {
        return;
    }
    if (!check_st.ok() && !check_st.is<META_KEY_NOT_FOUND>()) {
        // I/O and decode errors cannot establish that the tablet has no owner.
        return;
    }

    LOG(INFO) << "tablet meta not exists, try delete tablet path " << schema_hash_path;

    bool succ = register_transition_tablet(tablet_id, "path gc");
    if (!succ) {
        return;
    }
    Defer defer {[&]() { unregister_transition_tablet(tablet_id, "path gc"); }};

    // A sweep temporarily detaches candidates from the shutdown list. Never
    // wait for the sweep while holding the shard, or mistake that gap for GC proof.
    {
        std::unique_lock sweep(_gc_tablets_lock, std::try_to_lock);
        if (!sweep) {
            return;
        }
        std::shared_lock shutdown(_shutdown_tablets_lock, std::try_to_lock);
        if (!shutdown) {
            return;
        }
        for (const auto& old : _shutdown_tablets) {
            if (old->tablet_id() == tablet_id && old->tablet_path() == schema_hash_path &&
                (old->tablet_meta()->changelog_pair() || has_private_receipt(*old->tablet_meta()))) {
                return;
            }
        }
    }
    TabletSharedPtr tablet = _get_tablet_unlocked(tablet_id);
    if (tablet != nullptr && tablet->tablet_path() == schema_hash_path) {
        LOG(INFO) << "tablet exists, skip delete the path " << schema_hash_path;
        return;
    }

    // TODO(ygl): may do other checks in the future
    bool exists = false;
    Status exists_st = io::global_local_filesystem()->exists(schema_hash_path, &exists);
    if (exists_st && exists) {
        LOG(INFO) << "start to move tablet to trash. tablet_path = " << schema_hash_path;
        Status rm_st = data_dir->move_to_trash(schema_hash_path);
        if (!rm_st.ok()) {
            LOG(WARNING) << "fail to move dir to trash. dir=" << schema_hash_path;
        } else {
            LOG(INFO) << "move path " << schema_hash_path << " to trash successfully";
        }
    }
}

void TabletManager::update_root_path_info(std::map<string, DataDirInfo>* path_map,
                                          size_t* tablet_count) {
    DCHECK(tablet_count);
    *tablet_count = 0;
    auto filter = [path_map, tablet_count](Tablet* t) -> bool {
        ++(*tablet_count);
        auto iter = path_map->find(t->data_dir()->path());
        return iter != path_map->end() && iter->second.is_used;
    };

    auto handler = [&](const TabletSharedPtr& tablet) {
        auto& data_dir_info = (*path_map)[tablet->data_dir()->path()];
        data_dir_info.local_used_capacity += tablet->tablet_local_size();
        data_dir_info.remote_used_capacity += tablet->tablet_remote_size();
    };

    for_each_tablet(handler, filter);
}

// PREPARE puts the private tablet in the partition map before any dual write.
// Its PREPARED tag survives publication, so never classify it by that tag alone.
// Only omit it for a proven, already visible base-only write. Contention or
// missing evidence falls back to the normal version check.
bool TabletManager::is_private_changelog_for_publish(
        const TabletSharedPtr& child, int64_t txn_id, const Version& version,
        const std::set<TTabletId>& base_ids, const ChangelogPublishMappings& mappings) {
    if (txn_id <= 0 || !child || !child->is_changelog_tablet() || version.first != version.second) {
        return false;
    }
    auto& dest = _get_tablets_shard_lock(child->tablet_id());
    std::shared_lock dest_lock(dest, std::try_to_lock);
    if (!dest_lock || _get_tablet_unlocked(child->tablet_id()) != child || !child->is_used()) {
        return false;
    }
    std::shared_lock child_header(child->get_header_lock(), std::try_to_lock);
    if (!child_header) {
        return false;
    }
    const auto& pair = child->tablet_meta()->changelog_pair();
    if (!pair || pair->phase() != ChangelogPairPB::PREPARED || pair->has_activation() ||
        !changelog_pair::valid(*pair) || !base_ids.contains(pair->base_tablet_id()) ||
        pair->companion_tablet_id() != child->tablet_id() ||
        pair->companion_replica_id() != child->replica_id() ||
        pair->schema_hash() != child->schema_hash() ||
        pair->path_hash() != static_cast<int64_t>(child->data_dir()->path_hash()) ||
        child->tablet_state() != TabletState::TABLET_RUNNING ||
        child->tablet_meta()->changelog_tablet_id() != 0 || version.first <= pair->start_version()) {
        return false;
    }
    auto& origin = _get_tablets_shard_lock(pair->base_tablet_id());
    std::shared_lock origin_lock(origin, std::defer_lock);
    if (&origin != &dest && !origin_lock.try_lock()) {
        return false;
    }
    auto base = _get_tablet_unlocked(pair->base_tablet_id());
    if (!base || !base->is_used() || base->data_dir() != child->data_dir()) {
        return false;
    }
    std::shared_lock base_header(base->get_header_lock(), std::try_to_lock);
    if (!base_header || base->is_changelog_tablet() ||
        base->tablet_meta()->changelog_tablet_id() != 0 ||
        base->tablet_state() != TabletState::TABLET_RUNNING || base->table_id() != child->table_id() ||
        base->partition_id() != child->partition_id() ||
        base->replica_id() != pair->base_replica_id()) {
        return false;
    }
    const auto& owner = base->tablet_meta()->changelog_pair();
    if (!owner || owner->has_activation() || !changelog_pair::matches(*owner, *pair) ||
        (owner->phase() != ChangelogPairPB::PREPARED &&
         owner->phase() != ChangelogPairPB::CANCELLED)) {
        return false;
    }
    // A retry can arrive after TxnManager has erased its entry. Do not infer
    // the original transaction from a compacted version range.
    auto rows = base->get_rowset_by_version(version);
    if (!rows || rows->rowset_meta_state() != VISIBLE || rows->txn_id() != txn_id ||
        rows->rowset_meta()->tablet_id() != base->tablet_id() ||
        rows->rowset_meta()->tablet_uid() != base->tablet_uid() ||
        rows->rowset_meta()->changelog_group()) {
        return false;
    }
    if (mappings.empty()) {
        return true;
    }

    // Mappings span all tables in the transaction. In a mixed publish only
    // the original staged rowset can identify both indexes for this pair.
    const auto pb = rows->rowset_meta()->get_rowset_pb(true);
    const auto& plan = pb.staged_changelog().plan();
    return plan.source_index_id() > 0 && plan.companion_index_id() > 0 &&
           plan.source_index_id() != plan.companion_index_id() &&
           pb.index_id() == plan.source_index_id() && plan.write_txn_id() == txn_id &&
           plan.job_id() == pair->job_id() && plan.target_period_id() == pair->period_id() &&
           plan.db_id() > 0 && plan.db_id() == pb.db_id() && plan.table_id() == base->table_id() &&
           pb.table_id() == base->table_id() && pb.partition_id() == base->partition_id() &&
           pb.tablet_schema_hash() == base->schema_hash() && plan.mapping().entries_size() > 0 &&
           !mappings.contains(plan.source_index_id()) &&
           !mappings.contains(plan.companion_index_id()) &&
           changelog_pair::matches_staged_rowset(plan, pb);
}

void TabletManager::get_partition_related_tablets(int64_t partition_id,
                                                  std::set<TabletInfo>* tablet_infos) {
    std::shared_lock rdlock(_partitions_lock);
    auto it = _partitions.find(partition_id);
    if (it != _partitions.end()) {
        *tablet_infos = it->second.tablets;
    }
}

void TabletManager::get_partitions_visible_version(std::map<int64_t, int64_t>* partitions_version) {
    std::shared_lock rdlock(_partitions_lock);
    for (const auto& [partition_id, partition] : _partitions) {
        partitions_version->insert(
                {partition_id, partition.visible_version->version.load(std::memory_order_relaxed)});
    }
}

void TabletManager::update_partitions_visible_version(
        const std::map<int64_t, int64_t>& partitions_version) {
    std::shared_lock rdlock(_partitions_lock);
    for (auto [partition_id, version] : partitions_version) {
        auto it = _partitions.find(partition_id);
        if (it != _partitions.end()) {
            it->second.visible_version->update_version_monoto(version);
        }
    }
}

void TabletManager::do_tablet_meta_checkpoint(DataDir* data_dir) {
    auto filter = [data_dir](Tablet* tablet) -> bool {
        return tablet->tablet_state() == TabletState::TABLET_RUNNING &&
               tablet->data_dir()->path_hash() == data_dir->path_hash() && tablet->is_used() &&
               tablet->init_succeeded();
    };

    std::vector<TabletSharedPtr> related_tablets = get_all_tablet(filter);
    int counter = 0;
    MonotonicStopWatch watch;
    watch.start();
    for (TabletSharedPtr tablet : related_tablets) {
        if (tablet->do_tablet_meta_checkpoint()) {
            ++counter;
        }
    }
    int64_t cost = watch.elapsed_time() / 1000 / 1000;
    LOG(INFO) << "finish to do meta checkpoint on dir: " << data_dir->path()
              << ", number: " << counter << ", cost(ms): " << cost;
}

Status TabletManager::_create_tablet_meta_unlocked(const TCreateTabletReq& request, DataDir* store,
                                                   const bool is_schema_change,
                                                   const Tablet* base_tablet,
                                                   TabletMetaSharedPtr* tablet_meta) {
    uint32_t next_unique_id = 0;
    std::unordered_map<uint32_t, uint32_t> col_idx_to_unique_id;
    if (!is_schema_change) {
        for (uint32_t col_idx = 0; col_idx < request.tablet_schema.columns.size(); ++col_idx) {
            col_idx_to_unique_id[col_idx] = col_idx;
        }
        next_unique_id = cast_set<int32_t>(request.tablet_schema.columns.size());
    } else {
        next_unique_id = cast_set<int32_t>(base_tablet->next_unique_id());
        auto& new_columns = request.tablet_schema.columns;
        for (uint32_t new_col_idx = 0; new_col_idx < new_columns.size(); ++new_col_idx) {
            const TColumn& column = new_columns[new_col_idx];
            // For schema change, compare old_tablet and new_tablet:
            // 1. if column exist in both new_tablet and old_tablet, choose the column's
            //    unique_id in old_tablet to be the column's ordinal number in new_tablet
            // 2. if column exists only in new_tablet, assign next_unique_id of old_tablet
            //    to the new column
            int32_t old_col_idx = base_tablet->tablet_schema()->field_index(column.column_name);
            if (old_col_idx != -1) {
                uint32_t old_unique_id =
                        base_tablet->tablet_schema()->column(old_col_idx).unique_id();
                col_idx_to_unique_id[new_col_idx] = old_unique_id;
            } else {
                // Not exist in old tablet, it is a new added column
                col_idx_to_unique_id[new_col_idx] = next_unique_id++;
            }
        }
    }
    VLOG_NOTICE << "creating tablet meta. next_unique_id=" << next_unique_id;

    // We generate a new tablet_uid for this new tablet.
    uint64_t shard_id = store->get_shard();
    *tablet_meta = TabletMeta::create(request, TabletUid::gen_uid(), shard_id, next_unique_id,
                                      col_idx_to_unique_id);
    if (request.__isset.storage_format) {
        if (request.storage_format == TStorageFormat::DEFAULT) {
            (*tablet_meta)->set_preferred_rowset_type(_engine.default_rowset_type());
        } else if (request.storage_format == TStorageFormat::V1) {
            (*tablet_meta)->set_preferred_rowset_type(ALPHA_ROWSET);
        } else if (request.storage_format == TStorageFormat::V2 ||
                   request.storage_format == TStorageFormat::V3) {
            (*tablet_meta)->set_preferred_rowset_type(BETA_ROWSET);
        } else {
            return Status::Error<CE_CMD_PARAMS_ERROR>("invalid TStorageFormat: {}",
                                                      request.storage_format);
        }
    }
    return Status::OK();
}

TabletSharedPtr TabletManager::_get_tablet_unlocked(TTabletId tablet_id) {
    VLOG_NOTICE << "begin to get tablet. tablet_id=" << tablet_id;
    tablet_map_t& tablet_map = _get_tablet_map(tablet_id);
    const auto& iter = tablet_map.find(tablet_id);
    if (iter != tablet_map.end()) {
        return iter->second;
    }
    return nullptr;
}

void TabletManager::_add_tablet_to_partition(const TabletSharedPtr& tablet) {
    std::lock_guard<std::shared_mutex> wrlock(_partitions_lock);
    auto& partition = _partitions[tablet->partition_id()];
    partition.tablets.insert(tablet->get_tablet_info());
    tablet->set_visible_version(
            std::static_pointer_cast<const VersionWithTime>(partition.visible_version));
}

void TabletManager::_remove_tablet_from_partition(const TabletSharedPtr& tablet) {
    tablet->set_visible_version(nullptr);
    std::lock_guard<std::shared_mutex> wrlock(_partitions_lock);
    auto it = _partitions.find(tablet->partition_id());
    if (it == _partitions.end()) {
        return;
    }

    auto& tablets = it->second.tablets;
    tablets.erase(tablet->get_tablet_info());
    if (tablets.empty()) {
        _partitions.erase(it);
    }
}

void TabletManager::obtain_specific_quantity_tablets(vector<TabletInfo>& tablets_info,
                                                     int64_t num) {
    for (const auto& tablets_shard : _tablets_shards) {
        std::shared_lock rdlock(tablets_shard.lock);
        for (const auto& item : tablets_shard.tablet_map) {
            TabletSharedPtr tablet = item.second;
            if (tablets_info.size() >= num) {
                return;
            }
            if (tablet == nullptr) {
                continue;
            }
            tablets_info.push_back(tablet->get_tablet_info());
        }
    }
}

std::shared_mutex& TabletManager::_get_tablets_shard_lock(TTabletId tabletId) {
    return _get_tablets_shard(tabletId).lock;
}

TabletManager::tablet_map_t& TabletManager::_get_tablet_map(TTabletId tabletId) {
    return _get_tablets_shard(tabletId).tablet_map;
}

TabletManager::tablets_shard& TabletManager::_get_tablets_shard(TTabletId tabletId) {
    return _tablets_shards[tabletId & _tablets_shards_mask];
}

void TabletManager::get_tablets_distribution_on_different_disks(
        std::map<int64_t, std::map<DataDir*, int64_t>>& tablets_num_on_disk,
        std::map<int64_t, std::map<DataDir*, std::vector<TabletSize>>>& tablets_info_on_disk) {
    std::vector<DataDir*> data_dirs = _engine.get_stores();
    std::map<int64_t, Partition> partitions;
    {
        // When drop tablet, '_partitions_lock' is locked in 'tablet_shard_lock'.
        // To avoid locking 'tablet_shard_lock' in '_partitions_lock', we lock and
        // copy _partitions here.
        std::shared_lock rdlock(_partitions_lock);
        partitions = _partitions;
    }

    for (const auto& [partition_id, partition] : partitions) {
        std::map<DataDir*, int64_t> tablets_num;
        std::map<DataDir*, std::vector<TabletSize>> tablets_info;
        for (auto* data_dir : data_dirs) {
            tablets_num[data_dir] = 0;
        }

        for (const auto& tablet_info : partition.tablets) {
            // get_tablet() will hold 'tablet_shard_lock'
            TabletSharedPtr tablet = get_tablet(tablet_info.tablet_id);
            if (tablet == nullptr) {
                continue;
            }
            DataDir* data_dir = tablet->data_dir();
            size_t tablet_footprint = tablet->tablet_footprint();
            tablets_num[data_dir]++;
            TabletSize tablet_size(tablet_info.tablet_id, tablet_footprint);
            tablets_info[data_dir].push_back(tablet_size);
        }
        tablets_num_on_disk[partition_id] = tablets_num;
        tablets_info_on_disk[partition_id] = tablets_info;
    }
}

struct SortCtx {
    SortCtx(TabletSharedPtr tablet, RowsetSharedPtr rowset, int64_t cooldown_timestamp,
            int64_t file_size)
            : tablet(tablet), cooldown_timestamp(cooldown_timestamp), file_size(file_size) {}
    TabletSharedPtr tablet;
    RowsetSharedPtr rowset;
    // to ensure the tablet with -1 would always be greater than other
    uint64_t cooldown_timestamp;
    int64_t file_size;
    bool operator<(const SortCtx& other) const {
        if (this->cooldown_timestamp == other.cooldown_timestamp) {
            return this->file_size > other.file_size;
        }
        return this->cooldown_timestamp < other.cooldown_timestamp;
    }
};

void TabletManager::get_cooldown_tablets(std::vector<TabletSharedPtr>* tablets,
                                         std::vector<RowsetSharedPtr>* rowsets,
                                         std::function<bool(const TabletSharedPtr&)> skip_tablet) {
    std::vector<SortCtx> sort_ctx_vec;
    std::vector<std::weak_ptr<Tablet>> candidates;
    for_each_tablet([&](const TabletSharedPtr& tablet) { candidates.emplace_back(tablet); },
                    filter_all_tablets);
    auto get_cooldown_tablet = [&sort_ctx_vec, &skip_tablet](std::weak_ptr<Tablet>& t) {
        const TabletSharedPtr& tablet = t.lock();
        RowsetSharedPtr rowset = nullptr;
        if (UNLIKELY(nullptr == tablet)) {
            return;
        }
        int64_t cooldown_timestamp = -1;
        size_t file_size = -1;
        if (!skip_tablet(tablet) &&
            (rowset = tablet->need_cooldown(&cooldown_timestamp, &file_size))) {
            sort_ctx_vec.emplace_back(tablet, rowset, cooldown_timestamp, file_size);
        }
    };
    std::for_each(candidates.begin(), candidates.end(), get_cooldown_tablet);

    std::sort(sort_ctx_vec.begin(), sort_ctx_vec.end());

    for (SortCtx& ctx : sort_ctx_vec) {
        VLOG_DEBUG << "get cooldown tablet: " << ctx.tablet->tablet_id();
        tablets->push_back(std::move(ctx.tablet));
        rowsets->push_back(std::move(ctx.rowset));
    }
}

void TabletManager::get_all_tablets_storage_format(TCheckStorageFormatResult* result) {
    DCHECK(result != nullptr);
    auto handler = [result](const TabletSharedPtr& tablet) {
        if (tablet->all_beta()) {
            result->v2_tablets.push_back(tablet->tablet_id());
        } else {
            result->v1_tablets.push_back(tablet->tablet_id());
        }
    };

    for_each_tablet(handler, filter_all_tablets);
    result->__isset.v1_tablets = true;
    result->__isset.v2_tablets = true;
}

std::set<int64_t> TabletManager::check_all_tablet_segment(bool repair) {
    std::set<int64_t> bad_tablets;
    std::map<int64_t, std::vector<int64_t>> repair_shard_bad_tablets;
    auto handler = [&](const TabletSharedPtr& tablet) {
        if (!tablet->check_all_rowset_segment()) {
            int64_t tablet_id = tablet->tablet_id();
            bad_tablets.insert(tablet_id);
            if (repair) {
                repair_shard_bad_tablets[tablet_id & _tablets_shards_mask].push_back(tablet_id);
            }
        }
    };
    for_each_tablet(handler, filter_all_tablets);

    for (const auto& [shard_index, shard_tablets] : repair_shard_bad_tablets) {
        auto& tablets_shard = _tablets_shards[shard_index];
        auto& tablet_map = tablets_shard.tablet_map;
        std::lock_guard<std::shared_mutex> wrlock(tablets_shard.lock);
        for (auto tablet_id : shard_tablets) {
            auto it = tablet_map.find(tablet_id);
            if (it == tablet_map.end()) {
                bad_tablets.erase(tablet_id);
                LOG(WARNING) << "Bad tablet has be removed. tablet_id=" << tablet_id;
            } else {
                const auto& tablet = it->second;
                static_cast<void>(tablet->set_tablet_state(TabletState::TABLET_SHUTDOWN));
                tablet->save_meta();
                {
                    std::lock_guard<std::shared_mutex> shutdown_tablets_wrlock(
                            _shutdown_tablets_lock);
                    _shutdown_tablets.push_back(tablet);
                }
                LOG(WARNING) << "There are some segments lost, set tablet to shutdown state."
                             << "tablet_id=" << tablet->tablet_id()
                             << ", tablet_path=" << tablet->tablet_path();
            }
        }
    }

    return bad_tablets;
}

bool TabletManager::update_tablet_partition_id(::doris::TPartitionId partition_id,
                                               ::doris::TTabletId tablet_id) {
    std::shared_lock rdlock(_get_tablets_shard_lock(tablet_id));
    TabletSharedPtr tablet = _get_tablet_unlocked(tablet_id);
    if (tablet == nullptr) {
        LOG(WARNING) << "get tablet err partition_id: " << partition_id
                     << " tablet_id:" << tablet_id;
        return false;
    }
    _remove_tablet_from_partition(tablet);
    auto st = tablet->tablet_meta()->set_partition_id(partition_id);
    if (!st.ok()) {
        LOG(WARNING) << "set partition id err partition_id: " << partition_id
                     << " tablet_id:" << tablet_id;
        return false;
    }
    _add_tablet_to_partition(tablet);
    return true;
}

void TabletManager::get_topn_tablet_delete_bitmap_score(
        uint64_t* max_delete_bitmap_score, uint64_t* max_base_rowset_delete_bitmap_score) {
    int64_t max_delete_bitmap_score_tablet_id = 0;
    int64_t max_base_rowset_delete_bitmap_score_tablet_id = 0;
    OlapStopWatch watch;
    uint64_t total_delete_map_count = 0;
    int n = config::check_tablet_delete_bitmap_score_top_n;
    std::vector<std::pair<std::shared_ptr<Tablet>, int64_t>> buf;
    buf.reserve(n + 1);
    auto handler = [&](const TabletSharedPtr& tablet) {
        uint64_t delete_bitmap_count =
                tablet->tablet_meta()->delete_bitmap().get_delete_bitmap_count();
        total_delete_map_count += delete_bitmap_count;
        if (delete_bitmap_count > *max_delete_bitmap_score) {
            max_delete_bitmap_score_tablet_id = tablet->tablet_id();
            *max_delete_bitmap_score = delete_bitmap_count;
        }
        buf.emplace_back(std::move(tablet), delete_bitmap_count);
        std::sort(buf.begin(), buf.end(), [](auto& a, auto& b) { return a.second > b.second; });
        if (buf.size() > n) {
            buf.pop_back();
        }
    };
    for_each_tablet(handler, filter_all_tablets);
    for (auto& [t, _] : buf) {
        t->get_base_rowset_delete_bitmap_count(max_base_rowset_delete_bitmap_score,
                                               &max_base_rowset_delete_bitmap_score_tablet_id);
    }
    std::stringstream ss;
    for (auto& i : buf) {
        ss << i.first->tablet_id() << ": " << i.second << ", ";
    }
    LOG(INFO) << "get_topn_tablet_delete_bitmap_score, n=" << n
              << ", tablet size=" << _tablets_shards.size()
              << ", total_delete_map_count=" << total_delete_map_count
              << ", cost(us)=" << watch.get_elapse_time_us()
              << ", max_delete_bitmap_score=" << *max_delete_bitmap_score
              << ", max_delete_bitmap_score_tablet_id=" << max_delete_bitmap_score_tablet_id
              << ", max_base_rowset_delete_bitmap_score=" << *max_base_rowset_delete_bitmap_score
              << ", max_base_rowset_delete_bitmap_score_tablet_id="
              << max_base_rowset_delete_bitmap_score_tablet_id << ", tablets=[" << ss.str() << "]";
}

} // end namespace doris

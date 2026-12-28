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

#include <gen_cpp/AgentService_types.h>
#include <gen_cpp/BackendService_types.h>
#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/FrontendService_types.h>
#include <gen_cpp/MasterService_types.h>
#include <gen_cpp/Types_types.h>
#include <fmt/format.h>
#include <gmock/gmock-actions.h>
#include <gmock/gmock-matchers.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <thrift/protocol/TBinaryProtocol.h>
#include <thrift/transport/TBufferTransports.h>

#include <algorithm>
#include <chrono>
#include <fstream>
#include <future>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <vector>

#include "common/config.h"
#include "common/metrics/doris_metrics.h"
#include "common/status.h"
#include "core/block/block.h"
#include "cpp/sync_point.h"
#include "gtest/gtest_pred_impl.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "storage/changelog.h"
#include "storage/compaction/base_compaction.h"
#include "storage/compaction/cumulative_compaction_policy.h"
#include "storage/compaction/cumulative_compaction_time_series_policy.h"
#include "service/backend_options.h"
#include "service/backend_service.h"
#include "service/changelog_activation.h"
#include "storage/data_dir.h"
#include "storage/olap_common.h"
#include "storage/olap_define.h"
#include "storage/olap_meta.h"
#include "storage/options.h"
#include "storage/partial_update_info.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/rowset.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/rowset/rowset_meta_manager.h"
#include "storage/tablet/staged_changelog_write.h"
#include "storage/task/engine_publish_version_task.h"
#include "storage/task/engine_storage_migration_task.h"
#include "storage/rowset/rowset_reader.h"
#include "storage/rowset/rowset_reader_context.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/rowset_id.h"
#include "storage/changelog_types.h"
#include "storage/iterators.h"
#include "storage/schema.h"
#include "storage/storage_engine.h"
#include "storage/tablet/changelog_group.h"
#include "storage/tablet/changelog_visible_publish.h"
#include "storage/tablet/tablet.h"
#include "storage/txn/txn_manager.h"
#include "storage/utils.h"
#include "testutil/index_storage_test_util.h"
#include "storage/tablet/tablet_manager.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_meta_manager.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/scoped_temp_dir.h"
#include "testutil/test_config.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/threadpool.h"
#include "util/uid_util.h"

using ::testing::_;
using ::testing::Return;
using ::testing::SetArgPointee;
using std::string;

namespace doris {

class TabletMgrTest : public testing::Test {
public:
    virtual void SetUp() {
        _engine_data_path = "./ut_dir/tablet_mgr_test";
        auto st = io::global_local_filesystem()->delete_directory(_engine_data_path);
        ASSERT_TRUE(st.ok()) << st;
        st = io::global_local_filesystem()->create_directory(_engine_data_path);
        ASSERT_TRUE(st.ok()) << st;
        EXPECT_TRUE(
                io::global_local_filesystem()->create_directory(_engine_data_path + "/meta").ok());

        EngineOptions options;
        // won't open engine, options.path is needless
        options.backend_uid = UniqueId::gen_uid();
        auto engine = std::make_unique<StorageEngine>(options);
        ExecEnv::GetInstance()->set_storage_engine(std::move(engine));
        k_engine = &ExecEnv::GetInstance()->storage_engine().to_local();
        _data_dir = new DataDir(*k_engine, _engine_data_path, 1000000000);
        static_cast<void>(_data_dir->init());
        _tablet_mgr = k_engine->tablet_manager();
    }

    virtual void TearDown() {
        SAFE_DELETE(_data_dir);
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_engine_data_path).ok());
        ExecEnv::GetInstance()->set_storage_engine(nullptr);
        _tablet_mgr = nullptr;
    }

    TabletSharedPtr create_compaction_tablet(
            int64_t tablet_id, int rowset_size,
            std::string_view compaction_policy = CUMULATIVE_SIZE_BASED_POLICY,
            DataDir* data_dir = nullptr) {
        data_dir = data_dir == nullptr ? _data_dir : data_dir;
        std::vector<TColumn> cols;
        TColumn col1;
        col1.column_type.type = TPrimitiveType::SMALLINT;
        col1.__set_column_name("col1");
        col1.__set_is_key(true);
        cols.push_back(col1);

        TColumn col2;
        col2.column_type.type = TPrimitiveType::INT;
        col2.__set_column_name(SEQUENCE_COL);
        col2.__set_is_key(false);
        col2.__set_aggregation_type(TAggregationType::REPLACE);
        cols.push_back(col2);

        TColumn col3;
        col3.column_type.type = TPrimitiveType::INT;
        col3.__set_column_name("v1");
        col3.__set_is_key(false);
        col3.__set_aggregation_type(TAggregationType::REPLACE);
        cols.push_back(col3);

        RuntimeProfile profile("CreateTablet");
        TTabletSchema tablet_schema;
        tablet_schema.__set_short_key_column_count(1);
        tablet_schema.__set_schema_hash(3333);
        tablet_schema.__set_keys_type(TKeysType::UNIQUE_KEYS);
        tablet_schema.__set_storage_type(TStorageType::COLUMN);
        tablet_schema.__set_columns(cols);
        tablet_schema.__set_sequence_col_idx(1);
        TCreateTabletReq create_tablet_req;
        create_tablet_req.__set_tablet_schema(tablet_schema);
        create_tablet_req.__set_tablet_id(tablet_id);
        create_tablet_req.__set_version(1);
        create_tablet_req.__set_replica_id(tablet_id * 10);
        create_tablet_req.__set_compaction_policy(std::string(compaction_policy));
        if (compaction_policy == CUMULATIVE_TIME_SERIES_POLICY) {
            create_tablet_req.__set_time_series_compaction_file_count_threshold(1);
        }
        std::vector<DataDir*> data_dirs;
        data_dirs.push_back(data_dir);
        Status create_st = _tablet_mgr->create_tablet(create_tablet_req, data_dirs, &profile);
        if (!create_st.ok()) {
            ADD_FAILURE() << create_st;
            return nullptr;
        }

        TabletSharedPtr tablet = _tablet_mgr->get_tablet(tablet_id);
        if (tablet == nullptr) {
            ADD_FAILURE() << "failed to get tablet " << tablet_id;
            return nullptr;
        }

        auto create_rowset = [=, this](int64_t start, int64_t end) {
            auto rowset_meta = std::make_shared<RowsetMeta>();
            Version version(start, end);
            rowset_meta->set_version(version);
            rowset_meta->set_tablet_id(tablet->tablet_id());
            rowset_meta->set_tablet_uid(tablet->tablet_uid());
            rowset_meta->set_rowset_id(k_engine->next_rowset_id());
            return std::make_shared<BetaRowset>(tablet->tablet_schema(), std::move(rowset_meta),
                                                tablet->tablet_path());
        };
        auto st = tablet->init();
        if (!st.ok()) {
            ADD_FAILURE() << st;
            return nullptr;
        }
        for (int i = 2; i <= rowset_size; ++i) {
            auto rs = create_rowset(i, i);
            st = tablet->add_inc_rowset(rs);
            if (!st.ok()) {
                ADD_FAILURE() << st;
                return nullptr;
            }
        }
        return tablet;
    }

    void verify_cancel_retry(int64_t id, TChangelogPairRequest& op) {
        op.__set_action(TChangelogPairAction::CANCEL);
        ASSERT_TRUE(_tablet_mgr->switch_changelog_pair(op).ok());
        ASSERT_TRUE(_tablet_mgr->switch_changelog_pair(op).ok());
        EXPECT_EQ(nullptr, _tablet_mgr->get_tablet(id + 3));
        op.__set_action(TChangelogPairAction::PREPARE);
        EXPECT_FALSE(_tablet_mgr->switch_changelog_pair(op).ok());
    }

    void verify_publish_retry(int64_t id, TChangelogPairRequest& op, const TabletSharedPtr& base,
                              const TabletSharedPtr& companion) {
        op.__set_action(TChangelogPairAction::PUBLISH);
        ASSERT_TRUE(_tablet_mgr->switch_changelog_pair(op).ok());
        ASSERT_TRUE(_tablet_mgr->switch_changelog_pair(op).ok());
        op.__set_action(TChangelogPairAction::CANCEL);
        EXPECT_FALSE(_tablet_mgr->switch_changelog_pair(op).ok());
        EXPECT_EQ(id + 3, base->tablet_meta()->changelog_tablet_id());
        EXPECT_EQ(companion, _tablet_mgr->get_tablet(id + 3));
    }

    void check_empty_companion(int64_t id, TChangelogPairRequest& op, const TabletSharedPtr& base,
                               RuntimeProfile& profile) {
        const auto& req = op.companion;
        op.__set_path_hash(static_cast<int64_t>(_data_dir->path_hash()) ^ 1);
        EXPECT_FALSE(_tablet_mgr->switch_changelog_pair(op).ok());
        EXPECT_EQ(nullptr, _tablet_mgr->get_tablet(id + 3));
        op.__set_path_hash(static_cast<int64_t>(_data_dir->path_hash()));
        ASSERT_TRUE(_tablet_mgr->switch_changelog_pair(op).ok());
        auto companion = _tablet_mgr->get_tablet(id + 3);
        ASSERT_NE(nullptr, companion);
        EXPECT_EQ(_data_dir, companion->data_dir());
        EXPECT_EQ(0, companion->num_rows());
        EXPECT_EQ(Version(0, id), companion->max_version());
        EXPECT_EQ(0, base->tablet_meta()->changelog_tablet_id());
        EXPECT_TRUE(_tablet_mgr->switch_changelog_pair(op).ok());
        EXPECT_EQ(companion, _tablet_mgr->get_tablet(id + 3));
        EXPECT_FALSE(_tablet_mgr->create_tablet(req, {_data_dir}, &profile).ok());
        EXPECT_EQ(0, base->tablet_meta()->changelog_tablet_id());
        if (id == 40) {
            verify_cancel_retry(id, op);
        } else {
            verify_publish_retry(id, op, base, companion);
        }
    }

    void check_existing_history(int64_t id, const TTabletSchema& schema) {
        RuntimeProfile profile("ChangelogPairTest");
        TCreateTabletReq req;
        req.__set_table_id(123);
        req.__set_partition_id(id);
        req.__set_tablet_id(id + 1);
        req.__set_replica_id(id + 2);
        req.__set_tablet_schema(schema);
        req.__set_version(id - 1);
        ASSERT_TRUE(_tablet_mgr->create_tablet(req, {_data_dir}, &profile).ok());
        auto base = _tablet_mgr->get_tablet(id + 1);
        ASSERT_NE(nullptr, base);
        auto rows = std::make_shared<RowsetMeta>();
        rows->set_version(Version(id, id));
        rows->set_tablet_id(base->tablet_id());
        rows->set_tablet_uid(base->tablet_uid());
        rows->set_rowset_id(k_engine->next_rowset_id());
        rows->set_num_rows(100 * id);
        ASSERT_TRUE(base->add_inc_rowset(std::make_shared<BetaRowset>(base->tablet_schema(), rows,
                                                                      base->tablet_path()))
                            .ok());
        ASSERT_EQ(id * 100, base->num_rows());

        req.__set_version(id);
        req.__set_base_tablet_id(base->tablet_id());
        req.__set_base_schema_hash(base->schema_hash());
        req.__set_tablet_id(id + 3);
        req.__set_replica_id(id + 4);
        req.__set_tablet_role(TTabletRole::TABLET_ROLE_CHANGELOG);
        TChangelogPairRequest op;
        op.__set_job_id(12345);
        op.__set_period_id(12345);
        op.__set_action(TChangelogPairAction::PREPARE);
        op.__set_base_replica_id(base->replica_id());
        op.__set_companion(req);
        check_empty_companion(id, op, base, profile);
        EXPECT_EQ(100 * id, base->num_rows());
        EXPECT_EQ(id, base->max_version().second);
    }

    StorageEngine* k_engine;

private:
    DataDir* _data_dir = nullptr;
    std::string _engine_data_path;
    TabletManager* _tablet_mgr = nullptr;
};

// The engine SetUp() builds reads the shard sizes.
DORIS_TEST_SUITE_CONFIG(TabletMgrTest) {
    config::tablet_map_shard_size = 1;
    config::txn_map_shard_size = 1;
    config::txn_shard_size = 1;
}

TEST_F(TabletMgrTest, ChangelogPairEmptyHistoryAndRetry) {
    TColumn column;
    column.column_type.type = TPrimitiveType::INT;
    column.__set_column_name("k");
    column.__set_is_key(true);
    TTabletSchema schema;
    schema.__set_short_key_column_count(1);
    schema.__set_schema_hash(3333);
    schema.__set_keys_type(TKeysType::DUP_KEYS);
    schema.__set_storage_type(TStorageType::COLUMN);
    schema.__set_columns({column});
    check_existing_history(40, schema);
    check_existing_history(50, schema);
}

class ChangelogPairManagerTest : public testing::Test {
protected:
    using Action = TChangelogPairAction;

    void SetUp() override { set_up_pair(false); }

    void set_up_pair(bool mow) {
        previous = std::move(ExecEnv::GetInstance()->_storage_engine);
        ASSERT_TRUE(open_store().ok());
        ASSERT_TRUE(create_base(dir.get(), 456, 101, 201, 5, &op, mow).ok());
    }

    Status create_base(DataDir* store, int64_t partition, int64_t id, int64_t replica,
                       int64_t version, TChangelogPairRequest* request, bool mow = false) {
        TColumn key;
        key.column_type.type = TPrimitiveType::INT;
        key.__set_column_name("k");
        key.__set_is_key(true);
        TTabletSchema schema;
        schema.__set_short_key_column_count(1);
        schema.__set_schema_hash(3333);
        schema.__set_keys_type(TKeysType::DUP_KEYS);
        schema.__set_storage_type(TStorageType::COLUMN);
        schema.__set_columns({key});
        TCreateTabletReq req;
        req.__set_table_id(123);
        req.__set_partition_id(partition);
        req.__set_tablet_id(id);
        req.__set_replica_id(replica);
        req.__set_tablet_schema(schema);
        req.__set_version(version);
        RuntimeProfile profile("CreateBase");
        if (mow) {
            // Only the base is UNIQUE_KEYS. Its hidden delete sign has no event mapping.
            auto source = req;
            TColumn sign;
            sign.__set_column_name("__DORIS_DELETE_SIGN__");
            sign.column_type.type = TPrimitiveType::TINYINT;
            sign.__set_is_key(false);
            sign.__set_is_allow_null(false);
            sign.__set_visible(false);
            sign.__set_aggregation_type(TAggregationType::NONE);
            source.tablet_schema.__set_columns({key, sign});
            source.tablet_schema.__set_delete_sign_idx(1);
            source.tablet_schema.__set_keys_type(TKeysType::UNIQUE_KEYS);
            source.__set_enable_unique_key_merge_on_write(true);
            RETURN_IF_ERROR(mgr->create_tablet(source, {store}, &profile));
        } else {
            RETURN_IF_ERROR(mgr->create_tablet(req, {store}, &profile));
        }
        req.__set_base_tablet_id(id);
        req.__set_base_schema_hash(3333);
        req.__set_tablet_id(id + 1);
        req.__set_replica_id(replica + 1);
        req.__set_tablet_role(TTabletRole::TABLET_ROLE_CHANGELOG);
        req.tablet_schema.__set_schema_hash(4444);
        request->__set_job_id(11);
        request->__set_period_id(21);
        request->__set_base_replica_id(replica);
        request->__set_path_hash(static_cast<int64_t>(store->path_hash()));
        request->__set_companion(req);
        request->__set_action(Action::PREPARE);
        return Status::OK();
    }

    void TearDown() override {
        ExecEnv::GetInstance()->set_storage_engine(std::move(previous));
        dir.reset();
        second_dir.reset();
        third_dir.reset();
    }

    Status open_store() {
        auto* env = ExecEnv::GetInstance();
        env->set_storage_engine(nullptr);
        dir.reset();
        second_dir.reset();
        third_dir.reset();
        EngineOptions options;
        options.backend_uid = UniqueId::gen_uid();
        auto installed = std::make_unique<StorageEngine>(options);
        auto& engine = *installed;
        env->set_storage_engine(std::move(installed));
        mgr = engine.tablet_manager();
        dir = std::make_unique<DataDir>(engine, root.path().string(), 1000000000);
        return dir->init();
    }

    Status open_second_dir(const std::string& name = "second") {
        return open_extra_dir(name, second_dir);
    }

    Status open_extra_dir(const std::string& name, std::unique_ptr<DataDir>& target) {
        auto path = (root.path() / name).string();
        RETURN_IF_ERROR(io::global_local_filesystem()->create_directory(path));
        auto& engine = ExecEnv::GetInstance()->storage_engine().to_local();
        target = std::make_unique<DataDir>(engine, path);
        return target->init();
    }

    struct History {
        TabletUid uid;
        RowsetId rowset_id {};
        int32_t column_id = 0;
        std::vector<int32_t> keys;
    };

    Status write_history(TChangelogPairRequest& request, History* history) {
        auto base = mgr->get_tablet(request.companion.base_tablet_id);
        auto version = request.companion.version + 1;
        RowsetWriterContext context;
        context.version = Version(version, version);
        context.rowset_state = VISIBLE;
        context.tablet_schema = base->tablet_schema();
        auto writer = DORIS_TRY(base->create_rowset_writer(context, false));
        auto block = context.tablet_schema->create_storage_block();
        {
            auto columns = block.mutate_columns_scoped();
            for (int32_t key : history->keys) {
                columns.mutable_columns()[0]->insert_data(reinterpret_cast<const char*>(&key),
                                                          sizeof(key));
            }
        }
        RETURN_IF_ERROR(writer->add_block(&block));
        RETURN_IF_ERROR(writer->flush());
        RowsetSharedPtr rows;
        RETURN_IF_ERROR(writer->build(rows));
        RETURN_IF_ERROR(base->add_rowset(rows));
        std::lock_guard lock(base->get_header_lock());
        base->save_meta();
        history->column_id = context.tablet_schema->column(0).unique_id();
        history->uid = base->tablet_uid();
        history->rowset_id = rows->rowset_id();
        request.companion.__set_version(version);
        return Status::OK();
    }

    static void check_cancelled_identity(const TChangelogPairRequest& request,
                                         const ChangelogPairPB& pair) {
        const auto& req = request.companion;
        EXPECT_EQ(ChangelogPairPB::CANCELLED, pair.phase());
        EXPECT_EQ(request.job_id, pair.job_id());
        EXPECT_EQ(request.period_id, pair.period_id());
        EXPECT_EQ(req.base_tablet_id, pair.base_tablet_id());
        EXPECT_EQ(request.base_replica_id, pair.base_replica_id());
        EXPECT_EQ(req.tablet_id, pair.companion_tablet_id());
        EXPECT_EQ(req.replica_id, pair.companion_replica_id());
        EXPECT_EQ(req.version, pair.start_version());
        EXPECT_EQ(request.path_hash, pair.path_hash());
    }

    void check_delayed_prepare(DataDir* store, const TChangelogPairRequest& request) {
        const auto& req = request.companion;
        // A delayed PREPARE must still be fenced after capacity recovers and GC runs.
        ASSERT_FALSE(store->reach_capacity_limit(0));
        EXPECT_FALSE(mgr->switch_changelog_pair(request).ok());
        EXPECT_EQ(nullptr, mgr->get_tablet(req.tablet_id, true));
        std::vector<int64_t> ids;
        auto collect = [&](int64_t id, int32_t, std::string_view) {
            ids.push_back(id);
            return true;
        };
        ASSERT_TRUE(TabletMetaManager::traverse_headers(store->get_meta(), collect).ok());
        EXPECT_EQ(std::vector<int64_t> {req.base_tablet_id}, ids);
    }

    static void check_base_identity(const TabletSharedPtr& base,
                                    const TChangelogPairRequest& request, const History& history) {
        const auto& req = request.companion;
        EXPECT_EQ(history.uid, base->tablet_uid());
        EXPECT_EQ(history.column_id, base->tablet_schema()->column(0).unique_id());
        EXPECT_EQ(req.table_id, base->table_id());
        EXPECT_EQ(req.partition_id, base->partition_id());
        EXPECT_EQ(request.base_replica_id, base->replica_id());
        EXPECT_EQ(req.base_schema_hash, base->schema_hash());
        EXPECT_EQ(request.path_hash, static_cast<int64_t>(base->data_dir()->path_hash()));
        EXPECT_EQ(0, base->tablet_meta()->changelog_tablet_id());
        EXPECT_EQ(static_cast<int64_t>(history.keys.size()), base->num_rows());
        const Version version(req.version, req.version);
        EXPECT_EQ(version, base->max_version());
    }

    static void check_history(const TabletSharedPtr& base, const Version& version,
                              const History& history) {
        RowsetSharedPtr rows;
        {
            std::shared_lock lock(base->get_header_lock());
            rows = base->get_rowset_by_version(version);
        }
        ASSERT_NE(nullptr, rows);
        EXPECT_EQ(history.rowset_id, rows->rowset_id());
        OlapReaderStatistics stats;
        RowsetReaderContext context;
        context.stats = &stats;
        auto schema = base->tablet_schema();
        context.read_schema = std::make_shared<ReadSchema>(schema->columns());
        ASSERT_TRUE(context.read_schema->init_from_tablet_schema(*schema, false).ok());
        RowsetReaderSharedPtr reader;
        ASSERT_TRUE(rows->create_reader(&reader).ok());
        ASSERT_TRUE(reader->init(&context).ok());
        std::vector<int32_t> keys;
        Status st;
        do {
            auto block = context.read_schema->create_read_block();
            st = reader->next_batch(&block);
            for (size_t i = 0; i < block.rows(); ++i) {
                keys.push_back(static_cast<int32_t>(block.get_by_position(0).column->get_int(i)));
            }
        } while (st.ok());
        ASSERT_TRUE(st.is<ErrorCode::END_OF_FILE>()) << st;
        EXPECT_EQ(history.keys, keys);
    }

    void check_partition(DataDir* store, const TChangelogPairRequest& request,
                         const History& history) {
        const auto& req = request.companion;
        auto base = mgr->get_tablet(req.base_tablet_id);
        ASSERT_NE(nullptr, base);
        const auto& pair = base->tablet_meta()->changelog_pair();
        ASSERT_TRUE(pair);
        check_cancelled_identity(request, *pair);
        ASSERT_NO_FATAL_FAILURE(check_delayed_prepare(store, request));
        ASSERT_EQ(base, mgr->get_tablet(req.base_tablet_id));
        check_base_identity(base, request, history);
        ASSERT_NO_FATAL_FAILURE(check_history(base, Version(req.version, req.version), history));
    }

    struct PartialPrepare {
        TChangelogPairRequest other;
        History first;
        History second;
        std::string staged_path;
    };

    void prepare_first(PartialPrepare* job) {
        ASSERT_TRUE(open_second_dir().ok());
        ASSERT_TRUE(create_base(second_dir.get(), 457, 103, 203, 9, &job->other).ok());
        ASSERT_NE(op.path_hash, job->other.path_hash);
        job->first.keys = {10, 11};
        job->second.keys = {20, 21};
        ASSERT_TRUE(write_history(op, &job->first).ok());
        ASSERT_TRUE(write_history(job->other, &job->second).ok());

        ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
        auto staged = mgr->get_tablet(102);
        ASSERT_NE(nullptr, staged);
        EXPECT_EQ(dir.get(), staged->data_dir());
        EXPECT_EQ(Version(0, 6), staged->max_version());
        EXPECT_EQ(0, staged->num_rows());
        EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
        job->staged_path = staged->tablet_path();
    }

    void save_unpublished_group(bool both) {
        ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
        auto base = mgr->get_tablet(101);
        auto child = mgr->get_tablet(102);
        ASSERT_TRUE(base && child);
        ASSERT_TRUE(child->tablet_meta()->changelog_pair());
        PUniqueId load;
        load.set_hi(13);
        load.set_lo(14);
        auto make = [&](const TabletSharedPtr& tablet) {
            RowsetMeta row;
            row.set_tablet_id(tablet->tablet_id());
            row.set_tablet_uid(tablet->tablet_uid());
            row.set_tablet_schema_hash(tablet->schema_hash());
            row.set_partition_id(tablet->partition_id());
            row.set_table_id(tablet->table_id());
            row.set_rowset_type(BETA_ROWSET);
            row.set_tablet_schema(tablet->tablet_schema());
            row.set_txn_id(73);
            row.set_load_id(load);
            row.set_rowset_state(COMMITTED);
            row.set_rowset_id(ExecEnv::GetInstance()->storage_engine().to_local().next_rowset_id());
            if (tablet->is_changelog_tablet()) {
                row.mark_changelog();
            }
            return row.get_rowset_pb();
        };
        auto a = make(base);
        auto b = make(child);
        PChangelogGroupBinding binding;
        ASSERT_TRUE(changelog_pair::bind_group(*child->tablet_meta()->changelog_pair(), a, b,
                                                &binding));
        *a.mutable_changelog_group() = binding;
        *b.mutable_changelog_group() = binding;
        RowsetId id;
        id.init(a.rowset_id_v2());
        if (both) {
            ASSERT_TRUE(RowsetMetaManager::save(dir->get_meta(), base->tablet_uid(), id, a,
                                                BinlogFormatPB::CHANGELOG, b).ok());
        } else {
            ASSERT_TRUE(RowsetMetaManager::save(dir->get_meta(), base->tablet_uid(), id, a).ok());
        }
    }


    Status persist_unlinked_rowset() {
        auto staged = mgr->get_tablet(102);
        RowsetMeta row;
        row.set_tablet_id(102);
        row.set_tablet_uid(staged->tablet_uid());
        row.set_partition_id(staged->partition_id());
        row.set_txn_id(73);
        row.set_rowset_state(COMMITTED);
        row.mark_changelog();
        row.set_rowset_id(ExecEnv::GetInstance()->storage_engine().to_local().next_rowset_id());
        return RowsetMetaManager::save(dir->get_meta(), staged->tablet_uid(), row.rowset_id(),
                                       row.get_rowset_pb());
    }

    Status prepare_writer(bool attach) {
        auto* txns = ExecEnv::GetInstance()->storage_engine().to_local().txn_manager();
        auto base = mgr->get_tablet(101);
        PUniqueId load;
        load.set_hi(13);
        load.set_lo(14);
        RETURN_IF_ERROR(txns->prepare_txn(456, *base, 73, load));
        if (attach) {
            return txns->attach_changelog_tablet_to_txn(456, 73, base->get_tablet_info(),
                                                        mgr->get_tablet(102));
        }
        return Status::OK();
    }

    Status rollback_writer() {
        auto* txns = ExecEnv::GetInstance()->storage_engine().to_local().txn_manager();
        return txns->rollback_txn(456, *mgr->get_tablet(101), 73);
    }

    Status cancel(TChangelogPairRequest request) {
        request.__set_action(Action::CANCEL);
        return mgr->switch_changelog_pair(request);
    }

    Status fail_pair_put(TChangelogPairRequest request, int ordinal,
                         const TabletManager::ActivationLookup& lookup = {}) {
        auto* sync = SyncPoint::get_instance();
        const bool enabled = sync->get_enable();
        int writes = 0;
        SyncPoint::CallbackGuard guard;
        sync->set_call_back(
                "OlapMeta::put:before_sync_header",
                [&](auto&& args) {
                    if (++writes == ordinal) {
                        *try_any_cast_ret<Status>(args) = {
                                Status::IOError("injected no space for pair header"), true};
                    }
                },
                &guard);
        sync->enable_processing();
        Defer restore([&] {
            sync->clear_call_back("OlapMeta::put:before_sync_header");
            if (!enabled) {
                sync->disable_processing();
            }
        });
        auto status = lookup ? mgr->switch_changelog_pair(request, lookup)
                             : mgr->switch_changelog_pair(request);
        EXPECT_EQ(ordinal, writes);
        return status;
    }

    Status relocate_second_dir(const std::string& from, const std::string& to) {
        RETURN_IF_ERROR(open_store());
        RETURN_IF_ERROR(
                io::global_local_filesystem()->rename(root.path() / from, root.path() / to));
        RETURN_IF_ERROR(open_second_dir(to));
        RETURN_IF_ERROR(dir->load());
        return second_dir->load();
    }

    void reload_and_sweep(const std::string& staged_path) {
        ASSERT_TRUE(open_store().ok());
        ASSERT_TRUE(open_second_dir().ok());
        ASSERT_TRUE(dir->load().ok());
        ASSERT_TRUE(second_dir->load().ok());
        ASSERT_EQ(nullptr, mgr->get_tablet(102));
        ASSERT_NE(nullptr, mgr->get_tablet(102, true));
        EXPECT_EQ(nullptr, mgr->get_tablet(104, true));
        ASSERT_TRUE(mgr->start_trash_sweep().ok());
        bool exists = true;
        ASSERT_TRUE(io::global_local_filesystem()->exists(staged_path, &exists).ok());
        EXPECT_FALSE(exists);
    }

    void check_cleanup_after_restart(const PartialPrepare& job) {
        ASSERT_NO_FATAL_FAILURE(reload_and_sweep(job.staged_path));
        ASSERT_NO_FATAL_FAILURE(check_partition(dir.get(), op, job.first));
        ASSERT_NO_FATAL_FAILURE(check_partition(second_dir.get(), job.other, job.second));
    }

    // Reload only persisted headers. The old engine and RocksDB handle are gone.
    Status load(int64_t id, int32_t hash) {
        auto meta = std::make_shared<TabletMeta>();
        RETURN_IF_ERROR(TabletMetaManager::get_meta(dir.get(), id, hash, meta));
        std::string bytes;
        meta->serialize(&bytes);
        return mgr->load_tablet_from_meta(dir.get(), id, hash, bytes, false);
    }

    void check_prepare_child_save(int64_t child, bool fail) {
        op.companion.__set_tablet_id(child);
        auto* sync = SyncPoint::get_instance();
        const bool enabled = sync->get_enable();
        std::promise<void> saving;
        std::promise<void> written;
        int puts = 0;
        SyncPoint::CallbackGuard guard;
        sync->set_call_back(
                "OlapMeta::put:before_sync_header",
                [&](auto&& args) {
                    if (++puts != 2) {
                        return;
                    }
                    saving.set_value();
                    EXPECT_EQ(std::future_status::ready,
                              written.get_future().wait_for(std::chrono::seconds(5)));
                    if (fail) {
                        *try_any_cast_ret<Status>(args) = {
                                Status::IOError("injected companion save failure"), true};
                    }
                },
                &guard);
        sync->enable_processing();
        Defer restore([&] {
            if (!enabled) {
                sync->disable_processing();
            }
        });
        auto result = std::async(std::launch::async, [&] { return mgr->switch_changelog_pair(op); });
        ASSERT_EQ(std::future_status::ready, saving.get_future().wait_for(std::chrono::seconds(5)));
        auto write = advance(101, 6);
        EXPECT_EQ(nullptr, mgr->get_tablet(child));
        written.set_value();
        ASSERT_TRUE(write.ok());
        ASSERT_EQ(!fail, result.get().ok());
        EXPECT_EQ(2, puts);
        sync->clear_call_back("OlapMeta::put:before_sync_header");
        if (fail) {
            ASSERT_EQ(nullptr, mgr->get_tablet(child));
            ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
        }
        auto staged = mgr->get_tablet(child);
        ASSERT_NE(nullptr, staged);
        EXPECT_EQ(Version(0, 5), staged->max_version());
        EXPECT_EQ(Version(6, 6), mgr->get_tablet(101)->max_version());
        EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
        ASSERT_TRUE(mgr->switch_changelog_pair(catch_up(6)).ok());
        EXPECT_EQ(Version(6, 6), staged->max_version());
    }

    void check_cancel_child_save(int64_t child, bool fail) {
        op.companion.__set_tablet_id(child);
        ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
        auto original = mgr->get_tablet(child);
        ASSERT_NE(nullptr, original);
        auto* sync = SyncPoint::get_instance();
        const bool enabled = sync->get_enable();
        std::promise<void> saving;
        std::promise<void> written;
        int puts = 0;
        SyncPoint::CallbackGuard guard;
        sync->set_call_back(
                "OlapMeta::put:before_sync_header",
                [&](auto&& args) {
                    if (++puts != 2) {
                        return;
                    }
                    saving.set_value();
                    EXPECT_EQ(std::future_status::ready,
                              written.get_future().wait_for(std::chrono::seconds(5)));
                    if (fail) {
                        *try_any_cast_ret<Status>(args) = {
                                Status::IOError("injected companion shutdown failure"), true};
                    }
                },
                &guard);
        sync->enable_processing();
        Defer restore([&] {
            if (!enabled) {
                sync->disable_processing();
            }
        });
        auto result = std::async(std::launch::async, [&] { return cancel(op); });
        ASSERT_EQ(std::future_status::ready, saving.get_future().wait_for(std::chrono::seconds(5)));
        auto write = advance(101, 6);
        written.set_value();
        ASSERT_TRUE(write.ok());
        ASSERT_EQ(!fail, result.get().ok());
        EXPECT_EQ(2, puts);
        sync->clear_call_back("OlapMeta::put:before_sync_header");
        if (fail) {
            ASSERT_EQ(original, mgr->get_tablet(child));
            EXPECT_EQ(TabletState::TABLET_RUNNING, original->tablet_state());
            ASSERT_TRUE(cancel(op).ok());
        }
        EXPECT_EQ(nullptr, mgr->get_tablet(child));
        EXPECT_EQ(TabletState::TABLET_SHUTDOWN, original->tablet_state());
        EXPECT_EQ(Version(6, 6), mgr->get_tablet(101)->max_version());
        EXPECT_TRUE(cancel(op).ok());
    }

    void check_owner_sync(bool cancelling, bool prepared) {
        op.companion.__set_tablet_id(105); // Same map shard as the base.
        if (cancelling && prepared) {
            ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
        }
        auto writer = op;
        History history;
        history.keys = {51, 52, 53};
        auto* sync = SyncPoint::get_instance();
        const bool enabled = sync->get_enable();
        Defer restore([&] {
            if (!enabled) {
                sync->disable_processing();
            }
        });
        std::promise<void> saving;
        std::promise<void> written;
        int puts = 0;
        SyncPoint::CallbackGuard guard;
        sync->set_call_back(
                "OlapMeta::put:before_sync_header",
                [&](auto&&) {
                    if (++puts == 1) {
                        saving.set_value();
                        EXPECT_EQ(std::future_status::ready,
                                  written.get_future().wait_for(std::chrono::seconds(15)));
                    }
                },
                &guard);
        sync->enable_processing();
        auto result = std::async(std::launch::async, [&] {
            return cancelling ? cancel(op) : mgr->switch_changelog_pair(op);
        });
        ASSERT_EQ(std::future_status::ready, saving.get_future().wait_for(std::chrono::seconds(5)));
        auto status = write_history(writer, &history);
        written.set_value();
        ASSERT_TRUE(status.ok());
        ASSERT_TRUE(result.get().ok());
        EXPECT_EQ(cancelling && !prepared ? 1 : 2, puts);
        sync->clear_call_back("OlapMeta::put:before_sync_header");
        for (int i = 0; i < 2; ++i) {
            ASSERT_TRUE(open_store().ok());
            ASSERT_TRUE(dir->load().ok());
            auto base = mgr->get_tablet(101);
            ASSERT_NE(nullptr, base);
            ASSERT_TRUE(base->tablet_meta()->changelog_pair());
            EXPECT_EQ(5, base->tablet_meta()->changelog_pair()->start_version());
            ASSERT_NO_FATAL_FAILURE(check_base_identity(base, writer, history));
            ASSERT_NO_FATAL_FAILURE(check_history(base, Version(6, 6), history));
            if (cancelling) {
                check_cancelled_identity(op, *base->tablet_meta()->changelog_pair());
                EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
                EXPECT_EQ(nullptr, mgr->get_tablet(105));
                EXPECT_TRUE(cancel(op).ok());
            } else {
                EXPECT_TRUE(mgr->switch_changelog_pair(op).ok());
                ASSERT_NE(nullptr, mgr->get_tablet(105));
            }
        }
        if (!cancelling) {
            ASSERT_TRUE(mgr->switch_changelog_pair(catch_up(6)).ok());
        }
    }

    Status save_intent(const ChangelogPairPB& intent) {
        auto base = mgr->get_tablet(101);
        std::lock_guard lock(base->get_header_lock());
        return base->tablet_meta()->save_changelog_pair(dir.get(), intent);
    }

    TChangelogPairRequest catch_up(int64_t target) const {
        auto request = op;
        request.__set_action(Action::CATCH_UP);
        request.__set_catch_up_version(target);
        return request;
    }

    Status advance(int64_t id, int64_t version, RowsetStatePB state = VISIBLE,
                   std::optional<int64_t> tso = std::nullopt) {
        auto tablet = mgr->get_tablet(id);
        auto rows = std::make_shared<RowsetMeta>();
        rows->set_version(Version(version, version));
        rows->set_rowset_state(state);
        if (tso.has_value()) {
            rows->set_commit_tso(*tso);
        }
        rows->set_empty(true);
        rows->set_tablet_id(id);
        rows->set_tablet_uid(tablet->tablet_uid());
        rows->set_rowset_id(ExecEnv::GetInstance()->storage_engine().to_local().next_rowset_id());
        return tablet->add_inc_rowset(
                std::make_shared<BetaRowset>(tablet->tablet_schema(), rows, tablet->tablet_path()));
    }

    void expect_relocated_companion_rejected(const TabletSharedPtr& relocated) {
        for (auto action : {Action::PREPARE, Action::PUBLISH, Action::CANCEL}) {
            op.__set_action(action);
            EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
            EXPECT_EQ(relocated, mgr->get_tablet(102));
            EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
        }
    }

    void migrate_before_prepare() {
        op.__set_period_id(op.job_id);
        ASSERT_TRUE(open_second_dir().ok());
        {
            auto& engine = ExecEnv::GetInstance()->storage_engine().to_local();
            EngineStorageMigrationTask task(engine, mgr->get_tablet(101), second_dir.get());
            ASSERT_TRUE(task.execute().ok());
        }
        ASSERT_NE(nullptr, mgr->get_tablet(101));
    }

    TChangelogPairRequest next_job() const {
        auto next = op;
        next.__set_job_id(12);
        next.__set_period_id(22);
        next.companion.__set_tablet_id(103);
        next.companion.__set_replica_id(203);
        return next;
    }

    void prepare_mapped_pair(TChangelogWriteColumnMappings& mapping);
    void check_reopened_private_event(bool empty_bucket);

    struct DeferredPublish {
        TPublishVersionRequest request;
        PStagedPendingPublish order;
    };

    void check_deferred_publish(bool conflicting_version);
    void check_published_source(bool history, bool incomplete = false, bool overlap = false,
                                bool derive = false, bool install = false,
                                bool leave_private = false, TChangelogDeriveResult* lost = nullptr,
                                TChangelogInspectResult* ready = nullptr, bool empty_bucket = false,
                                DeferredPublish* deferred = nullptr, bool installed = false);

    // Install through the normal derive path, lose the reply, then compact
    // the real two-segment source into [0,6]. Reopen without a stale index so
    // no read can accidentally depend on either copy of [6,6] on the base.
    void reopen_compacted_install(TChangelogDeriveResult* lost) {
        ASSERT_NO_FATAL_FAILURE(check_published_source(true, false, false, true, true, false, lost));
        ASSERT_TRUE(lost->__isset.observed);
        ASSERT_EQ(2, lost->event_rows);
        {
            auto base = mgr->get_tablet(101);
            ASSERT_TRUE(base);
            auto visible = std::make_shared<VersionWithTime>();
            visible->version.store(6);
            base->set_visible_version(visible);
            base->set_cumulative_layer_point(7);
            auto& engine = ExecEnv::GetInstance()->storage_engine().to_local();
            BaseCompaction merge(engine, base);
            auto status = merge.prepare_compact();
            ASSERT_TRUE(status.ok()) << status;
            ASSERT_EQ(2, merge.input_rowsets_count());
            status = merge.execute_compact();
            ASSERT_TRUE(status.ok()) << status;
            ASSERT_EQ(Version(0, 6), base->max_version());
            ASSERT_EQ(2, base->num_rows());
            auto compacted = std::make_shared<TabletMeta>();
            ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 101, 3333, compacted).ok());
            ASSERT_EQ(1, compacted->all_rs_metas().size());
            // Model expiry of the compaction inputs in the isolated store only.
            compacted->clear_stale_rs_metas();
            ASSERT_TRUE(TabletMetaManager::save(dir.get(), 101, 3333, compacted).ok());
        }
        ASSERT_TRUE(open_store().ok());
        ASSERT_TRUE(dir->load().ok());
        auto base = mgr->get_tablet(101);
        ASSERT_TRUE(base);
        ASSERT_TRUE(mgr->get_tablet(102));
        ASSERT_TRUE(base->tablet_uid() == TabletUid(lost->observed.source.base_uid));
        std::shared_lock header(base->get_header_lock());
        ASSERT_FALSE(base->get_rowset_by_version({6, 6}, true));
        auto compacted = base->get_rowset_by_version({0, 6});
        ASSERT_TRUE(compacted);
        ASSERT_NE(lost->observed.source.rowset_id, compacted->rowset_id().to_string());
        ASSERT_TRUE(compacted->check_rowset_segment());
    }

    void private_header(TabletMetaPB* disk) {
        auto meta = std::make_shared<TabletMeta>();
        ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 102, 4444, meta).ok());
        meta->to_meta_pb(disk, false);
        ASSERT_EQ(2, disk->rs_metas_size());
        ASSERT_NE(disk->rs_metas(0).has_staged_event(), disk->rs_metas(1).has_staged_event());
    }

    static RowsetMetaPB* private_event(TabletMetaPB* disk) {
        return disk->mutable_rs_metas(disk->rs_metas(0).has_staged_event() ? 0 : 1);
    }

    Status store_companion(const TabletMetaPB& disk) {
        return TabletMetaManager::save(dir.get(), 102, 4444, disk.SerializeAsString());
    }

    static void check_empty_manifest(const RowsetMetaPB& row) {
        EXPECT_TRUE(row.has_empty() && row.empty());
        EXPECT_TRUE(row.has_num_rows() && row.num_rows() == 0);
        EXPECT_TRUE(row.has_num_segments() && row.num_segments() == 0);
        EXPECT_TRUE(row.has_total_disk_size() && row.total_disk_size() == 0);
        EXPECT_TRUE(row.has_data_disk_size() && row.data_disk_size() == 0);
        EXPECT_TRUE(row.has_index_disk_size() && row.index_disk_size() == 0);
        EXPECT_EQ(0, row.segment_ids_size());
        EXPECT_EQ(0, row.num_segment_rows_size());
        EXPECT_EQ(0, row.segments_file_size_size());
    }

    template <typename Reject>
    static void reject_missing_empty_fields(Reject reject) {
        reject("clear_empty", [](auto& pb) { pb.clear_empty(); });
        reject("clear_num_rows", [](auto& pb) { pb.clear_num_rows(); });
        reject("clear_num_segments", [](auto& pb) { pb.clear_num_segments(); });
        reject("clear_total_disk_size", [](auto& pb) { pb.clear_total_disk_size(); });
        reject("clear_data_disk_size", [](auto& pb) { pb.clear_data_disk_size(); });
        reject("clear_index_disk_size", [](auto& pb) { pb.clear_index_disk_size(); });
    }

    // After checkpoint the headers are authoritative. Neither the live rowset nor a
    // previously accepted receipt may supply a missing zero on disk.
    template <typename Retry>
    void check_empty_retry(const TabletSharedPtr& tablet, const std::string& rowset_id,
                           bool event, Retry retry) {
        const auto id = tablet->tablet_id();
        const auto hash = tablet->schema_hash();
        SCOPED_TRACE(id);
        const auto key = fmt::format("{}{}_{}", HEADER_PREFIX, id, hash);
        std::string bytes;
        constexpr auto cf = ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX;
        ASSERT_TRUE(dir->get_meta()->get(cf, key, &bytes).ok());
        TabletMetaPB disk;
        ASSERT_TRUE(disk.ParseFromString(bytes));
        auto* metas = disk.mutable_rs_metas();
        auto it = std::find_if(metas->begin(), metas->end(), [&](const auto& row) {
            return row.rowset_id_v2() == rowset_id;
        });
        ASSERT_TRUE(it != metas->end());
        const auto original = *it;
        check_empty_manifest(original);
        ASSERT_EQ(event, original.has_staged_event());
        auto reject = [&](const char* field, auto clear) {
            SCOPED_TRACE(field);
            *it = original;
            clear(*it);
            auto saved = TabletMetaManager::save(dir.get(), id, hash, disk.SerializeAsString());
            ASSERT_TRUE(saved.ok()) << saved;
            auto denied = retry();
            ASSERT_TRUE(TabletMetaManager::save(dir.get(), id, hash, bytes).ok());
            EXPECT_NE(TStatusCode::OK, denied.status.status_code);
            EXPECT_FALSE(denied.__isset.observed);
            EXPECT_FALSE(denied.__isset.event_rowset_id);
            EXPECT_FALSE(denied.__isset.event_rows);
        };
        reject_missing_empty_fields(reject);
        reject("clear_start_tso", [](auto& pb) { pb.mutable_commit_tso()->clear_start_tso(); });
        reject("clear_end_tso", [](auto& pb) { pb.mutable_commit_tso()->clear_end_tso(); });
        if (event) {
            reject("clear_event_rows", [](auto& pb) {
                pb.mutable_staged_event()->clear_event_rows();
            });
        }
    }

    static void verify_private_events(const TxnManager::PendingChangelogEvents& pending,
                                      const TabletSharedPtr& staged, bool empty_bucket) {
        ASSERT_EQ(6, pending.version);
        ASSERT_EQ(500, pending.commit_tso);
        ASSERT_TRUE(pending.identity);
        ASSERT_TRUE(pending.source);
        ASSERT_TRUE(pending.events);
        EXPECT_EQ(73, pending.events->txn_id());
        EXPECT_EQ(COMMITTED, pending.events->rowset_meta_state());
        EXPECT_TRUE(pending.events->rowset_meta()->is_changelog());
        const int count = empty_bucket ? 0 : 2;
        EXPECT_EQ(count, pending.events->num_rows());
        EXPECT_EQ(count, pending.events->num_segments());
        if (empty_bucket) {
            check_empty_manifest(pending.source->rowset_meta()->get_rowset_pb(true));
            check_empty_manifest(pending.events->rowset_meta()->get_rowset_pb(true));
            EXPECT_NE(pending.source->rowset_id(), pending.events->rowset_id());
        }
        auto beta = std::dynamic_pointer_cast<BetaRowset>(pending.events);
        ASSERT_TRUE(beta);
        auto schema = pending.events->tablet_schema();
        auto read_schema = std::make_shared<ReadSchema>(schema->columns());
        for (int i = 0; i < count; ++i) {
            segment_v2::SegmentSharedPtr segment;
            ASSERT_TRUE(beta->load_segment(i, nullptr, &segment).ok());
            OlapReaderStatistics stats;
            StorageReadOptions options(stats);
            std::unique_ptr<RowwiseIterator> iter;
            ASSERT_TRUE(segment->new_iterator(read_schema, options, &iter).ok());
            auto block = schema->create_storage_block();
            auto st = iter->next_batch(&block);
            ASSERT_TRUE(st.ok()) << st;
            ASSERT_EQ(1, block.rows());
            EXPECT_EQ(10 + i, block.get_by_position(0).column->get_int(0));
            EXPECT_EQ(57 - i, block.get_by_position(schema->changelog_lsn_col_idx()).column->get_int(0));
            EXPECT_EQ(static_cast<int64_t>(ChangelogOp::APPEND),
                      block.get_by_position(schema->changelog_op_col_idx()).column->get_int(0));
            EXPECT_TRUE(block.get_by_position(schema->changelog_tso_col_idx()).column->is_null_at(0));
        }
        std::shared_lock lock(staged->get_header_lock());
        EXPECT_FALSE(staged->get_rowset_by_version(Version(6, 6)));
        EXPECT_EQ(0, staged->tablet_meta()->changelog_tablet_id());
    }

    using Activation = TabletManager::ChangelogActivation;

    // Only the FE journal lookup is substituted. The fixture stores real pair
    // headers and builds the events via the normal source and install paths.
    void activation_fixture(Activation* record, bool compact = false) {
        TChangelogDeriveResult lost;
        if (compact) {
            ASSERT_NO_FATAL_FAILURE(reopen_compacted_install(&lost));
        } else {
            ASSERT_NO_FATAL_FAILURE(check_published_source(true, false, false, true, true, false,
                                                           &lost));
        }
        ASSERT_TRUE(lost.__isset.observed);
        make_activation(record, lost.observed.source.observed.plan.mapping, {5, 6, 500});
    }

    void make_activation(Activation* record, const TChangelogWriteColumnMappings& mapping,
                         Activation::Range range) {
        auto& d = *record;
        d.version = 2;
        d.db_id = 7;
        d.table_id = 123;
        d.job_id = 11;
        d.source_period_id = 0;
        d.start_tso = 500;
        d.base_index_id = 81;
        d.companion_index_id = 82;
        ASSERT_TRUE(changelog::mapping_from_thrift(mapping, &d.mapping).ok());
        d.partitions[456] = range;
        auto& placement = d.base_replicas[201];
        placement.prepared = *mgr->get_tablet(101)->tablet_meta()->changelog_pair();
        placement.partition_id = 456;
        placement.backend_id = 91;
        placement.base_schema_hash = 3333;
        placement.continuous_through = range.committed;
    }

    void sweep_after_replacement_publish(bool reload) {
        // Leave the cancelled child on the shutdown list through the next publication.
        auto first = op;
        first.__set_job_id(10);
        first.__set_period_id(10);
        first.companion.__set_tablet_id(103);
        first.companion.__set_replica_id(203);
        ASSERT_TRUE(mgr->switch_changelog_pair(first).ok());
        ASSERT_TRUE(cancel(first).ok());
        ASSERT_NE(nullptr, mgr->get_tablet(103, true));
        const auto path = mgr->get_tablet(103, true)->tablet_path();

        Activation d;
        ASSERT_NO_FATAL_FAILURE(activation_fixture(&d));
        const auto old = BackendOptions::get_backend_id();
        Defer restore([&] { BackendOptions::set_backend_id(old); });
        BackendOptions::set_backend_id(91);
        auto request = op;
        request.__set_action(Action::PUBLISH);
        auto lookup = [&](auto, auto) { return std::make_shared<const Activation>(d); };
        ASSERT_TRUE(mgr->switch_changelog_pair(request, lookup).ok());
        const auto uid = mgr->get_tablet(102)->tablet_uid();
        if (reload) {
            ASSERT_TRUE(open_store().ok());
            ASSERT_TRUE(dir->load().ok());
        }
        auto owner = std::make_shared<TabletMeta>();
        ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 101, 3333, owner).ok());
        ASSERT_TRUE(owner->changelog_pair());
        ASSERT_EQ(reload, owner->changelog_pair()->has_activation());
        ASSERT_NE(nullptr, mgr->get_tablet(103, true));

        // The replacement needs both the exact preparation and its physical UID.
        constexpr auto cf = ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX;
        std::string bytes;
        const auto key = fmt::format("{}102_4444", HEADER_PREFIX);
        ASSERT_TRUE(dir->get_meta()->get(cf, key, &bytes).ok());
        for (bool change_uid : {false, true}) {
            TabletMetaPB foreign;
            ASSERT_TRUE(foreign.ParseFromString(bytes));
            if (change_uid) {
                foreign.mutable_tablet_uid()->set_lo(foreign.tablet_uid().lo() ^ 1);
            } else {
                foreign.mutable_changelog_pair()->set_start_version(4);
            }
            ASSERT_TRUE(store_companion(foreign).ok());
            ASSERT_TRUE(mgr->start_trash_sweep().ok());
            ASSERT_NE(nullptr, mgr->get_tablet(103, true));
        }
        ASSERT_TRUE(TabletMetaManager::save(dir.get(), 102, 4444, bytes).ok());

        // The new activation cannot authorize a standalone rowset on the old child.
        const auto retired = mgr->get_tablet(103, true)->tablet_uid();
        RowsetMeta row;
        row.set_tablet_id(103);
        row.set_tablet_uid(retired);
        row.set_partition_id(456);
        row.set_version(Version(6, 6));
        row.set_rowset_state(VISIBLE);
        row.set_num_rows(1);
        row.set_rowset_id(ExecEnv::GetInstance()->storage_engine().to_local().next_rowset_id());
        ASSERT_TRUE(RowsetMetaManager::save(dir->get_meta(), retired, row.rowset_id(),
                                            row.get_rowset_pb()).ok());
        ASSERT_TRUE(mgr->start_trash_sweep().ok());
        ASSERT_NE(nullptr, mgr->get_tablet(103, true));
        ASSERT_TRUE(RowsetMetaManager::remove(dir->get_meta(), retired, row.rowset_id()).ok());

        ASSERT_TRUE(mgr->start_trash_sweep().ok());
        EXPECT_EQ(nullptr, mgr->get_tablet(103, true));
        const auto retired_key = fmt::format("{}103_4444", HEADER_PREFIX);
        auto status = dir->get_meta()->get(cf, retired_key, &bytes);
        EXPECT_TRUE(status.is<ErrorCode::META_KEY_NOT_FOUND>());
        bool exists = true;
        ASSERT_TRUE(io::global_local_filesystem()->exists(path, &exists).ok());
        EXPECT_FALSE(exists);
        ASSERT_TRUE(fail_pair_put(request, 0, lookup).ok());
        ASSERT_NE(nullptr, mgr->get_tablet(101));
        ASSERT_NE(nullptr, mgr->get_tablet(102));
        EXPECT_EQ(102, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
        EXPECT_EQ(uid, mgr->get_tablet(102)->tablet_uid());
        EXPECT_EQ(2, mgr->get_tablet(102)->num_rows());
    }

    static TChangelogReplicaActivation activation_reply(const Activation& d) {
        const auto& entry = d.mapping.entries(0);
        TChangelogWriteColumnMapping column;
        column.__set_source_column_unique_id(entry.source_column_unique_id());
        column.__set_current_column_unique_id(entry.current_column_unique_id());
        TChangelogWriteColumnMappings mapping;
        mapping.__set_entries({column});
        mapping.__set_need_historical_value(false);
        TChangelogReplicaActivation wire;
        wire.__set_activation_version(2);
        wire.__set_leader_epoch(31);
        wire.__set_backend_id(91);
        wire.__set_process_epoch(5001);
        wire.__set_path_hash(d.base_replicas.at(201).prepared.path_hash());
        wire.__set_db_id(7);
        wire.__set_table_id(123);
        wire.__set_job_id(11);
        wire.__set_source_period_id(0);
        wire.__set_start_tso(500);
        wire.__set_base_index_id(81);
        wire.__set_companion_index_id(82);
        wire.__set_base_replica_id(201);
        wire.__set_base_tablet_id(101);
        wire.__set_mapping(mapping);
        wire.__set_frozen(5);
        wire.__set_committed(6);
        wire.__set_continuous_through(6);
        wire.__set_last_event_tso(500);
        wire.__set_partition_id(456);
        wire.__set_companion_tablet_id(102);
        wire.__set_companion_replica_id(202);
        wire.__set_base_schema_hash(3333);
        wire.__set_companion_schema_hash(4444);
        wire.__set_start_version(5);
        return wire;
    }

    // Publish via the transaction manager with an independently supplied mapping.
    // Keep the standalone keys until a normal checkpoint. Zero-row transactions
    // are still versions; neither tablet may be inferred from the other.
    Status publish_after_cut(const Activation& d, int64_t version, bool add_child = true,
                             bool switch_after_commit = false) {
        auto& engine = ExecEnv::GetInstance()->storage_engine().to_local();
        auto* txns = engine.txn_manager();
        const int64_t txn = 67 + version;
        PUniqueId load;
        load.set_hi(15);
        load.set_lo(txn);
        auto base = mgr->get_tablet(101);
        auto child = mgr->get_tablet(102);
        auto make = [&](const TabletSharedPtr& tablet) -> RowsetSharedPtr {
            auto meta = std::make_shared<RowsetMeta>();
            meta->set_tablet_id(tablet->tablet_id());
            meta->set_tablet_uid(tablet->tablet_uid());
            meta->set_tablet_schema_hash(tablet->schema_hash());
            meta->set_partition_id(tablet->partition_id());
            meta->set_db_id(7);
            meta->set_table_id(123);
            meta->set_index_id(tablet->is_changelog_tablet() ? 82 : 81);
            meta->set_rowset_type(BETA_ROWSET);
            meta->set_tablet_schema(tablet->tablet_schema());
            meta->set_txn_id(txn);
            meta->set_load_id(load);
            meta->set_empty(true);
            meta->set_num_rows(0);
            meta->set_num_segments(0);
            meta->set_rowset_state(COMMITTED);
            meta->set_rowset_id(engine.next_rowset_id());
            if (tablet->is_changelog_tablet()) {
                meta->mark_changelog();
            }
            return std::make_shared<BetaRowset>(tablet->tablet_schema(), meta, tablet->tablet_path());
        };
        auto left = make(base);
        auto right = make(child);
        PChangelogGroupBinding group;
        if (!changelog_pair::bind_group(d.base_replicas.at(201).prepared,
                                        left->rowset_meta()->get_rowset_pb(true),
                                        right->rowset_meta()->get_rowset_pb(true), &group)) {
            return Status::InternalError("Unable to bind first grouped write");
        }
        left->rowset_meta()->set_changelog_group(group);
        right->rowset_meta()->set_changelog_group(group);
        ChangelogTxnInfo attached;
        attached.column_mappings = std::make_shared<const PChangelogWriteColumnMappings>(d.mapping);
        attached.tablet = child;
        attached.rowset = right;
        RETURN_IF_ERROR(txns->prepare_txn(456, *base, txn, load));
        auto guard = engine.pending_local_rowsets().add(left->rowset_id());
        RETURN_IF_ERROR(txns->commit_txn(456, *base, txn, load, left, std::move(guard),
                                         false, std::make_shared<PartialUpdateInfo>(), attached));
        if (switch_after_commit) {
            RETURN_IF_ERROR(verify_activation(d));
            auto request = op;
            request.__set_action(Action::PUBLISH);
            auto lookup = [&](auto, auto) { return std::make_shared<const Activation>(d); };
            RETURN_IF_ERROR(mgr->switch_changelog_pair(request, lookup));
            for (const auto& tablet : {base, child}) {
                std::shared_lock header(tablet->get_header_lock());
                EXPECT_EQ(version - 1, tablet->max_version_unlocked());
            }
        }
        TabletPublishStatistics stats;
        std::shared_ptr<TabletTxnInfo> lifetime;
        RETURN_IF_ERROR(txns->publish_txn(456, base, txn, {version, version}, &stats, lifetime,
                                          500 + version - 6, attached.column_mappings));
        RETURN_IF_ERROR(base->add_inc_rowset(left));
        if (add_child) {
            RETURN_IF_ERROR(child->add_inc_rowset(right));
        }
        return Status::OK();
    }

    Status verify_activation(const Activation& record) {
        auto request = op;
        request.__set_action(Action::PUBLISH);
        return mgr->verify_changelog_publish(request, [&](int64_t table, int64_t job) {
            EXPECT_EQ(123, table);
            EXPECT_EQ(11, job);
            return std::make_shared<const Activation>(record);
        });
    }

    // A second original full write. Keep this base rowset in its standalone
    // durable key until checkpoint so verification also covers that window.
    Status append_activation_event(const Activation& d) {
        auto base = mgr->get_tablet(101);
        auto& engine = ExecEnv::GetInstance()->storage_engine().to_local();
        auto* txns = engine.txn_manager();
        const auto& pair = d.base_replicas.at(201).prepared;
        PStagedChangelogWrite plan;
        {
            auto child = mgr->get_tablet(102);
            std::shared_lock lock(child->get_header_lock());
            auto first = child->get_rowset_by_version({6, 6});
            plan = first->rowset_meta()->staged_event()->source().plan();
        }
        plan.set_write_txn_id(74);
        RowsetWriterContext context;
        context.txn_id = 74;
        context.write_type = DataWriteType::TYPE_DIRECT;
        context.enable_segcompaction = false;
        context.db_id = 7;
        context.table_id = 123;
        context.index_id = 81;
        context.load_id.set_hi(15);
        context.load_id.set_lo(16);
        context.rowset_state = PREPARED;
        context.tablet_schema = base->tablet_schema();
        RETURN_IF_ERROR(txns->prepare_txn(456, *base, 74, context.load_id));
        auto writer = DORIS_TRY(base->create_rowset_writer(context, false));
        auto block = context.tablet_schema->create_storage_block();
        {
            auto cols = block.mutate_columns_scoped();
            int32_t key = 12;
            cols.mutable_columns()[0]->insert_data(reinterpret_cast<const char*>(&key), sizeof(key));
        }
        auto segment = DORIS_TRY(writer->allocate_segment_id());
        int64_t bytes = 0;
        auto lsns = std::make_shared<const std::vector<int64_t>>(1, 58);
        RETURN_IF_ERROR(writer->flush_staged_memtable(&block, segment, &bytes, plan.job_id(),
                                                      std::move(lsns)));
        RowsetSharedPtr rows;
        RETURN_IF_ERROR(writer->build(rows));
        if (!rows->rowset_meta()->bind_staged_changelog(plan)) {
            return Status::InternalError("Missing second changelog source");
        }
        auto guard = engine.pending_local_rowsets().add(rows->rowset_id());
        RETURN_IF_ERROR(txns->commit_txn(456, *base, 74, context.load_id, rows,
                                         std::move(guard), false));
        TabletPublishStatistics stats;
        std::shared_ptr<TabletTxnInfo> lifetime;
        RETURN_IF_ERROR(txns->publish_txn(dir->get_meta(), 456, 74, 101, base->tablet_uid(),
                                          {7, 7}, &stats, lifetime, -1));
        RETURN_IF_ERROR(base->add_inc_rowset(rows));
        std::shared_ptr<const changelog_pair::StagedWriteSource> observed;
        RETURN_IF_ERROR(txns->inspect_base_only_write(plan, pair, 456, 7, &observed));
        PStagedEventReceipt receipt;
        return txns->install_staged_changelog_events(plan, pair, {74, 456, 7, 5, 500, 510},
                                                      *observed, &receipt);
    }

    test::ScopedTempDirectory root {"ChangelogPairManagerTest"};
    std::unique_ptr<BaseStorageEngine> previous;
    std::unique_ptr<DataDir> dir;
    std::unique_ptr<DataDir> second_dir;
    std::unique_ptr<DataDir> third_dir;
    TabletManager* mgr = nullptr;
    TChangelogPairRequest op;
};

DORIS_TEST_SUITE_CONFIG(ChangelogPairManagerTest) {
    // The local store has no FileCacheFactory for rowset eviction during drop.
    config::enable_file_cache = false;
    config::tablet_map_shard_size = 4;
    config::txn_map_shard_size = 1;
    config::txn_shard_size = 1;
}

TEST_F(ChangelogPairManagerTest, DispatchPublicationRequiresLiveDecisionAndSurvivesLostReply) {
    Activation d;
    ASSERT_NO_FATAL_FAILURE(activation_fixture(&d, true));
    const auto old = BackendOptions::get_backend_id();
    Defer restore([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    ClusterInfo cluster;
    TNetworkAddress leader;
    leader.__set_hostname("localhost");
    leader.__set_port(9020);
    cluster.update_changelog_route(leader, 31, 91, 5001);
    auto wire = activation_reply(d);
    auto request = op;
    request.__set_action(Action::PUBLISH);
    request.__set_dispatch_db_id(7);
    request.__set_leader_epoch(31);
    int calls = 0;
    auto apply = [&](int64_t dispatch, bool change_leader = false) {
        TUniqueId id;
        id.__set_hi(71);
        id.__set_lo(dispatch);
        request.__set_dispatch_id(id);
        return changelog_pair::apply_publication(
                *mgr, cluster, request, [&](const auto& target, const auto& ask, auto& answer) {
                    ++calls;
                    EXPECT_EQ(leader, target);
                    EXPECT_EQ(id, ask.dispatch_id);
                    EXPECT_EQ(91, ask.backend_id);
                    EXPECT_EQ(5001, ask.process_epoch);
                    EXPECT_EQ(201, ask.base_replica_id);
                    answer = wire;
                    if (change_leader) {
                        cluster.update_changelog_route(leader, 32, 91, 5001);
                    }
                    return Status::OK();
                });
    };
    request.__set_catch_up_version(6);
    EXPECT_FALSE(apply(1).ok());
    request.__isset.catch_up_version = false;
    EXPECT_EQ(0, calls);
    wire.__set_process_epoch(5002);
    EXPECT_FALSE(apply(2).ok());
    wire.__set_process_epoch(5001);
    EXPECT_FALSE(apply(3, true).ok());
    EXPECT_FALSE(apply(4).ok());
    EXPECT_EQ(2, calls);
    EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());

    request.__set_leader_epoch(32);
    wire.__set_leader_epoch(32);
    ASSERT_TRUE(prepare_writer(false).ok());
    EXPECT_FALSE(apply(5).ok());
    ASSERT_TRUE(rollback_writer().ok());
    const auto uid = mgr->get_tablet(102)->tablet_uid();
    ASSERT_TRUE(apply(6).ok());
    // Lose the response and restart before the FE sends a fresh dispatch.
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(apply(7).ok());
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    EXPECT_TRUE(uid == mgr->get_tablet(102)->tablet_uid());
    EXPECT_EQ(102, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
    EXPECT_FALSE(cancel(op).ok());
    wire.__set_start_tso(499);
    EXPECT_FALSE(apply(8).ok());
    EXPECT_EQ(6, calls);
}

TEST_F(ChangelogPairManagerTest, DecodeInstalledReplicaOnlyForCurrentProcessAndRequest) {
    Activation d;
    ASSERT_NO_FATAL_FAILURE(activation_fixture(&d));
    const auto old = BackendOptions::get_backend_id();
    Defer restore([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    auto request = op;
    request.__set_action(Action::PUBLISH);
    auto wire = activation_reply(d);
    {
        ClusterInfo cluster;
        TNetworkAddress leader;
        leader.__set_hostname("localhost");
        leader.__set_port(9020);
        TUniqueId dispatch;
        dispatch.__set_hi(41);
        dispatch.__set_lo(42);
        auto rpc = request;
        rpc.__set_dispatch_id(dispatch);
        rpc.__set_dispatch_db_id(7);
        rpc.__set_leader_epoch(31);
        int calls = 0;
        auto fetch = [&](const auto& dest, const auto& ask, auto& answer) {
            ++calls;
            EXPECT_EQ(leader, dest);
            EXPECT_EQ(dispatch, ask.dispatch_id);
            EXPECT_EQ(31, ask.leader_epoch);
            EXPECT_EQ(91, ask.backend_id);
            EXPECT_EQ(5001, ask.process_epoch);
            EXPECT_EQ(201, ask.base_replica_id);
            EXPECT_EQ(rpc.path_hash, ask.path_hash);
            answer = wire;
            return Status::OK();
        };
        EXPECT_FALSE(changelog_pair::lookup_dispatched(cluster, rpc, fetch));
        cluster.update_changelog_route(leader, 31, 91, 5001);
        EXPECT_FALSE(changelog_pair::lookup_dispatched(cluster, request, fetch));
        EXPECT_EQ(0, calls);
        ASSERT_TRUE(changelog_pair::lookup_dispatched(cluster, rpc, fetch));
        auto wrong_db = rpc;
        wrong_db.__set_dispatch_db_id(8);
        EXPECT_FALSE(changelog_pair::lookup_dispatched(cluster, wrong_db, fetch));
        EXPECT_FALSE(changelog_pair::lookup_dispatched(cluster, rpc, [&](auto& dest, auto& ask,
                                                                        auto& answer) {
            auto status = fetch(dest, ask, answer);
            cluster.update_changelog_route(leader, 32, 91, 5001);
            return status;
        }));
        cluster.update_changelog_route(leader, 31, 91, 5001);
        EXPECT_FALSE(changelog_pair::lookup_dispatched(cluster, rpc, fetch));
        EXPECT_EQ(3, calls);
    }
    auto decoded = TabletManager::decode_changelog_activation(wire, 31, 5001, 7, request);
    ASSERT_NE(nullptr, decoded);
    ASSERT_TRUE(verify_activation(*decoded).ok());
    auto reject = [&](auto change) {
        auto wrong = wire;
        change(wrong);
        EXPECT_EQ(nullptr, TabletManager::decode_changelog_activation(wrong, 31, 5001, 7, request));
    };
    reject([](auto& x) { ++x.leader_epoch; });
    reject([](auto& x) { ++x.process_epoch; });
    reject([](auto& x) { ++x.db_id; });
    reject([](auto& x) { ++x.backend_id; });
    reject([](auto& x) { ++x.path_hash; });
    reject([](auto& x) { x.__isset.source_period_id = false; });
    reject([](auto& x) { x.__isset.last_event_tso = false; });
    reject([](auto& x) { x.__isset.base_schema_hash = false; });
    reject([](auto& x) { ++x.companion_replica_id; });
    reject([](auto& x) { ++x.continuous_through; });
    reject([](auto& x) { x.mapping.entries.clear(); });
    request.__set_action(Action::PREPARE);
    EXPECT_EQ(nullptr, TabletManager::decode_changelog_activation(wire, 31, 5001, 7, request));
}

TEST_F(ChangelogPairManagerTest, CommitPublishNeedsDecisionAndRejectsUnsealedReplay) {
    Activation d;
    ASSERT_NO_FATAL_FAILURE(activation_fixture(&d));
    const auto old = BackendOptions::get_backend_id();
    Defer restore([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    auto request = op;
    request.__set_action(Action::PUBLISH);
    auto lookup = [&](auto, auto) { return std::make_shared<const Activation>(d); };
    EXPECT_FALSE(mgr->switch_changelog_pair(request, {}).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(request, [](auto, auto) {
        return std::shared_ptr<const Activation> {};
    }).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(request).ok());
    auto stale = request;
    stale.__set_action(Action::CANCEL);
    EXPECT_FALSE(mgr->switch_changelog_pair(stale, lookup).ok());
    ASSERT_TRUE(prepare_writer(false).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(request, lookup).ok());
    ASSERT_TRUE(rollback_writer().ok());
    EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
    auto legacy = d.base_replicas.at(201).prepared;
    legacy.set_phase(ChangelogPairPB::PUBLISHED);
    ASSERT_TRUE(save_intent(legacy).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(verify_activation(d).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(request, lookup).ok());
    EXPECT_FALSE(mgr->get_tablet(101)->tablet_meta()->changelog_pair()->has_activation());
}

TEST_F(ChangelogPairManagerTest, CommitPublishLostReplyReopensWithoutWritingAgain) {
    Activation d;
    ASSERT_NO_FATAL_FAILURE(activation_fixture(&d, true));
    const auto old = BackendOptions::get_backend_id();
    Defer restore([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    auto request = op;
    request.__set_action(Action::PUBLISH);
    auto lookup = [&](int64_t table, int64_t job) {
        EXPECT_EQ(123, table);
        EXPECT_EQ(11, job);
        return std::make_shared<const Activation>(d);
    };
    const auto uid = mgr->get_tablet(102)->tablet_uid();
    ASSERT_TRUE(mgr->switch_changelog_pair(request, lookup).ok());
    // Discard the first reply. Only the persisted base header can prove success.
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    EXPECT_TRUE(uid == mgr->get_tablet(102)->tablet_uid());
    ASSERT_TRUE(fail_pair_put(request, 0, lookup).ok());
    EXPECT_FALSE(cancel(op).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(request).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(request, {}).ok());
    ASSERT_TRUE(advance(101, 7).ok());
    ASSERT_TRUE(advance(102, 7).ok());
    ASSERT_TRUE(fail_pair_put(request, 0, lookup).ok());
    --d.start_tso;
    EXPECT_FALSE(mgr->switch_changelog_pair(request, lookup).ok());
    ++d.start_tso;
    d.partitions.at(456).last_event_tso = 501;
    EXPECT_FALSE(mgr->switch_changelog_pair(request, lookup).ok());
    d.partitions.at(456) = {5, 7, 510};
    d.base_replicas.at(201).continuous_through = 7;
    EXPECT_FALSE(mgr->switch_changelog_pair(request, lookup).ok());
    auto disk = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 101, 3333, disk).ok());
    ASSERT_TRUE(disk->changelog_pair());
    const auto& pair = *disk->changelog_pair();
    EXPECT_EQ(ChangelogPairPB::PUBLISHED, pair.phase());
    EXPECT_EQ(102, disk->changelog_tablet_id());
    EXPECT_EQ(500, pair.activation().start_tso());
    EXPECT_EQ(5, pair.activation().frozen());
    EXPECT_EQ(6, pair.activation().committed());
    EXPECT_EQ(500, pair.activation().last_event_tso());
    EXPECT_TRUE(uid == pair.activation().companion_uid());
    EXPECT_EQ(2, mgr->get_tablet(102)->num_rows());
}

TEST_F(ChangelogPairManagerTest, PublishHeaderSyncLeavesRegistrationOpenForGroupedWrites) {
    Activation d;
    ASSERT_NO_FATAL_FAILURE(activation_fixture(&d));
    const auto old = BackendOptions::get_backend_id();
    Defer restore_backend([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    auto request = op;
    request.__set_action(Action::PUBLISH);
    auto lookup = [&](auto, auto) { return std::make_shared<const Activation>(d); };
    auto base = mgr->get_tablet(101);
    auto child = mgr->get_tablet(102);
    auto probe = [&] {
        // Use a different thread. A recursive shared attempt by the publisher
        // would not exercise the registration path of a concurrent writer.
        return std::async(std::launch::async, [&] {
            std::shared_lock child_pin(child->get_migration_lock(), std::try_to_lock);
            std::shared_lock base_pin(base->get_migration_lock(), std::try_to_lock);
            std::unique_lock header(base->get_header_lock(), std::try_to_lock);
            return std::make_pair(child_pin.owns_lock(), base_pin.owns_lock() && header.owns_lock());
        }).get();
    };
    const auto clear = std::make_pair(true, true);
    ASSERT_EQ(clear, probe());
    auto* sync = SyncPoint::get_instance();
    const bool enabled = sync->get_enable();
    SyncPoint::CallbackGuard guard;
    int writes = 0;
    sync->set_call_back(
            "OlapMeta::put:before_sync_header",
            [&](auto&&) {
                ++writes;
                EXPECT_EQ(clear, probe());
            },
            &guard);
    sync->enable_processing();
    Defer restore([&] {
        sync->clear_call_back("OlapMeta::put:before_sync_header");
        if (!enabled) {
            sync->disable_processing();
        }
    });
    ASSERT_TRUE(mgr->switch_changelog_pair(request, lookup).ok());
    EXPECT_EQ(1, writes);
    EXPECT_EQ(clear, probe());
    ASSERT_TRUE(mgr->switch_changelog_pair(request, lookup).ok());
    EXPECT_EQ(1, writes);
}

TEST_F(ChangelogPairManagerTest, ActivateWithVisibleAndCommittedGroupsWithoutResending) {
    Activation d;
    ASSERT_NO_FATAL_FAILURE(activation_fixture(&d));
    const auto old = BackendOptions::get_backend_id();
    Defer restore_backend([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    ASSERT_TRUE(publish_after_cut(d, 7).ok());
    // Switch after both COMMITTED rows for version 8 were saved, before publish.
    // There is one prepare, one commit and one publish per group.
    auto result = publish_after_cut(d, 8, true, true);
    ASSERT_TRUE(result.ok()) << result;
    for (auto id : {101, 102}) {
        auto tablet = mgr->get_tablet(id);
        std::shared_lock header(tablet->get_header_lock());
        EXPECT_EQ(8, tablet->max_version_unlocked());
        ASSERT_TRUE(tablet->get_rowset_by_version({7, 7}));
        auto final = tablet->get_rowset_by_version({8, 8});
        ASSERT_TRUE(final);
        EXPECT_EQ(75, final->txn_id());
        EXPECT_EQ(502, final->commit_tso().start_tso());
        if (id == 101) {
            ASSERT_TRUE(tablet->tablet_meta()->changelog_pair());
            EXPECT_EQ(6, tablet->tablet_meta()->changelog_pair()->activation().committed());
            EXPECT_EQ(102, tablet->tablet_meta()->changelog_tablet_id());
        }
    }
}

TEST_F(ChangelogPairManagerTest, ActivateBehindTwoVisibleGroupsKeepsOriginalCut) {
    Activation d;
    ASSERT_NO_FATAL_FAILURE(activation_fixture(&d));
    const auto old = BackendOptions::get_backend_id();
    Defer restore_backend([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    ASSERT_TRUE(publish_after_cut(d, 7).ok());
    EXPECT_TRUE(verify_activation(d).ok());
    ASSERT_TRUE(publish_after_cut(d, 8).ok());
    EXPECT_TRUE(verify_activation(d).ok());
    auto request = op;
    request.__set_action(Action::PUBLISH);
    auto lookup = [&](auto, auto) { return std::make_shared<const Activation>(d); };
    ASSERT_TRUE(mgr->switch_changelog_pair(request, lookup).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(request, lookup).ok());
    for (auto id : {101, 102}) {
        auto tablet = mgr->get_tablet(id);
        std::shared_lock header(tablet->get_header_lock());
        EXPECT_EQ(8, tablet->max_version_unlocked());
        for (int v : {7, 8}) {
            auto row = tablet->get_rowset_by_version({v, v});
            ASSERT_TRUE(row);
            EXPECT_EQ(500 + v - 6, row->commit_tso().start_tso());
        }
        if (id == 101) {
            ASSERT_TRUE(tablet->tablet_meta()->changelog_pair());
            const auto& cut = tablet->tablet_meta()->changelog_pair()->activation();
            EXPECT_EQ(6, cut.committed());
            EXPECT_EQ(500, cut.last_event_tso());
            EXPECT_EQ(102, tablet->tablet_meta()->changelog_tablet_id());
        }
    }
}

TEST_F(ChangelogPairManagerTest, ColdGcRequiresBothCheckpointsAndPreservesPublishReplay) {
    Activation d;
    ASSERT_NO_FATAL_FAILURE(activation_fixture(&d));
    const auto old = BackendOptions::get_backend_id();
    Defer restore_backend([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    ASSERT_TRUE(publish_after_cut(d, 7).ok());
    ASSERT_TRUE(publish_after_cut(d, 8).ok());
    auto request = op;
    request.__set_action(Action::PUBLISH);
    auto lookup = [&](auto, auto) { return std::make_shared<const Activation>(d); };
    ASSERT_TRUE(mgr->switch_changelog_pair(request, lookup).ok());

    std::vector<std::string> keys;
    auto checkpoint = [&](int64_t id) {
        auto tablet = mgr->get_tablet(id);
        ASSERT_TRUE(tablet);
        std::unique_lock lock(tablet->get_header_lock());
        tablet->save_meta();
        for (auto v : {7, 8}) {
            auto row = tablet->get_rowset_by_version({v, v});
            ASSERT_TRUE(row);
            if (id == 101) {
                keys.push_back(changelog_pair::visible_detail::key(row->rowset_meta()->get_rowset_pb()));
            }
            ASSERT_TRUE(RowsetMetaManager::remove(dir->get_meta(), tablet->tablet_uid(),
                                                   row->rowset_id()).ok());
        }
    };
    ASSERT_NO_FATAL_FAILURE(checkpoint(101));
    ASSERT_EQ(2, keys.size());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    constexpr auto cf = ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX;
    std::string bytes;
    for (const auto& key : keys) {
        ASSERT_TRUE(dir->get_meta()->get(cf, key, &bytes).ok());
    }
    ASSERT_NO_FATAL_FAILURE(checkpoint(102));
    for (int retry = 0; retry < 2; ++retry) {
        ASSERT_TRUE(open_store().ok());
        ASSERT_TRUE(dir->load().ok());
        for (const auto& key : keys) {
            EXPECT_TRUE(dir->get_meta()->get(cf, key, &bytes).is<ErrorCode::META_KEY_NOT_FOUND>());
        }
        ASSERT_TRUE(mgr->switch_changelog_pair(request, lookup).ok());
        for (auto id : {101, 102}) {
            ASSERT_TRUE(mgr->get_tablet(id));
            EXPECT_EQ(8, mgr->get_tablet(id)->max_version().second);
        }
        const auto& owner = mgr->get_tablet(101)->tablet_meta();
        ASSERT_TRUE(owner->changelog_pair());
        EXPECT_EQ(6, owner->changelog_pair()->activation().committed());
        EXPECT_EQ(102, owner->changelog_tablet_id());
    }
}

TEST_F(ChangelogPairManagerTest, RejectIncompleteLiveGroupEvenWithDurablePublication) {
    Activation d;
    ASSERT_NO_FATAL_FAILURE(activation_fixture(&d));
    const auto old = BackendOptions::get_backend_id();
    Defer restore_backend([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    ASSERT_TRUE(publish_after_cut(d, 7, false).ok());
    EXPECT_FALSE(verify_activation(d).ok());
    auto request = op;
    request.__set_action(Action::PUBLISH);
    auto lookup = [&](auto, auto) { return std::make_shared<const Activation>(d); };
    EXPECT_FALSE(mgr->switch_changelog_pair(request, lookup).ok());
    EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
    EXPECT_FALSE(cancel(op).ok());
}

TEST_F(ChangelogPairManagerTest, ResumeSyncedDecisionWhenLiveHeaderBusy) {
    Activation d;
    ASSERT_NO_FATAL_FAILURE(activation_fixture(&d));
    const auto old = BackendOptions::get_backend_id();
    Defer restore_backend([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    auto request = op;
    request.__set_action(Action::PUBLISH);
    auto lookup = [&](auto, auto) { return std::make_shared<const Activation>(d); };
    auto base = mgr->get_tablet(101);
    auto* sync = SyncPoint::get_instance();
    const bool enabled = sync->get_enable();
    SyncPoint::CallbackGuard guard;
    std::promise<bool> obtained;
    auto ready = obtained.get_future();
    std::promise<void> release;
    auto released = release.get_future();
    std::future<void> writer;
    int calls = 0;
    bool held = false;
    sync->set_call_back(
            "OlapMeta::put:before_sync_header",
            [&](auto&&) {
                if (++calls == 1) {
                    writer = std::async(std::launch::async, [&] {
                        std::unique_lock lock(base->get_header_lock(), std::try_to_lock);
                        obtained.set_value(lock.owns_lock());
                        released.wait();
                    });
                    held = ready.get();
                }
            },
            &guard);
    sync->enable_processing();
    auto result = mgr->switch_changelog_pair(request, lookup);
    release.set_value();
    if (writer.valid()) {
        writer.get();
    }
    sync->clear_call_back("OlapMeta::put:before_sync_header");
    if (!enabled) {
        sync->disable_processing();
    }
    ASSERT_EQ(1, calls);
    ASSERT_TRUE(held);
    ASSERT_FALSE(result.ok());
    EXPECT_EQ(0, base->tablet_meta()->changelog_tablet_id());
    EXPECT_FALSE(cancel(op).ok());
    auto replacement = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 101, 3333, replacement).ok());
    replacement->set_tablet_uid(TabletUid::gen_uid());
    std::string bytes;
    replacement->serialize(&bytes);
    EXPECT_FALSE(mgr->load_tablet_from_meta(dir.get(), 101, 3333, bytes, true, true).ok());
    ASSERT_EQ(base, mgr->get_tablet(101));
    // Neither a queued legacy DROP nor an explicit partition DROP may turn
    // this durable decision into a SHUTDOWN header with no installed link.
    EXPECT_FALSE(mgr->drop_tablet(101, 0, false).ok());
    EXPECT_FALSE(mgr->drop_tablet(101, 201, true).ok());
    ASSERT_EQ(base, mgr->get_tablet(101));
    EXPECT_EQ(TabletState::TABLET_RUNNING, base->tablet_state());
    --d.start_tso;
    EXPECT_FALSE(mgr->switch_changelog_pair(request, lookup).ok());
    ++d.start_tso;
    ASSERT_TRUE(fail_pair_put(request, 0, lookup).ok());
    EXPECT_EQ(102, base->tablet_meta()->changelog_tablet_id());
}

TEST_F(ChangelogPairManagerTest, SweepCancelledChildWithReplacementActivationReceipt) {
    sweep_after_replacement_publish(false);
}

TEST_F(ChangelogPairManagerTest, SweepCancelledChildAfterReplacementActivationReload) {
    sweep_after_replacement_publish(true);
}

TEST_F(ChangelogPairManagerTest, GenericDropProtectsEmptyActivationAcrossRestart) {
    TChangelogWriteColumnMappings mapping;
    ASSERT_NO_FATAL_FAILURE(prepare_mapped_pair(mapping));
    Activation d;
    ASSERT_NO_FATAL_FAILURE(make_activation(&d, mapping, {5, 5, std::nullopt}));
    const auto old = BackendOptions::get_backend_id();
    Defer restore([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    auto request = op;
    request.__set_action(Action::PUBLISH);
    auto lookup = [&](auto, auto) { return std::make_shared<const Activation>(d); };
    ASSERT_TRUE(mgr->switch_changelog_pair(request, lookup).ok());
    const auto uid = mgr->get_tablet(102)->tablet_uid();

    for (bool reload : {false, true}) {
        SCOPED_TRACE(reload);
        if (reload) {
            ASSERT_TRUE(open_store().ok());
            ASSERT_TRUE(dir->load().ok());
        }
        auto disk = std::make_shared<TabletMeta>();
        ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 101, 3333, disk).ok());
        ASSERT_TRUE(disk->changelog_pair());
        ASSERT_EQ(reload, disk->changelog_pair()->has_activation());
        auto child = mgr->get_tablet(102);
        ASSERT_TRUE(child);
        ASSERT_EQ(uid, child->tablet_uid());
        ASSERT_EQ(0, child->num_rows());
        for (bool drop_partition : {true, false}) {
            auto status = mgr->drop_tablet(102, drop_partition ? 202 : 0, drop_partition);
            ASSERT_TRUE(status.is<ErrorCode::ABORTED>()) << status;
            EXPECT_NE(std::string::npos, status.to_string().find("live base activation")) << status;
            EXPECT_EQ(child, mgr->get_tablet(102));
            EXPECT_EQ(TabletState::TABLET_RUNNING, child->tablet_state());
        }
        ASSERT_TRUE(mgr->get_tablet(101));
        EXPECT_EQ(102, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
        ASSERT_TRUE(mgr->switch_changelog_pair(request, lookup).ok());
    }

    ASSERT_TRUE(mgr->drop_tablet(101, 201, true).ok());
    ASSERT_TRUE(mgr->drop_tablet(102, 202, false).ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(102, true));
    EXPECT_EQ(nullptr, mgr->get_tablet(101, true));
}

TEST_F(ChangelogPairManagerTest, ColdLoadFoldsReceiptWithoutRevertingNewerHeader) {
    Activation d;
    ASSERT_NO_FATAL_FAILURE(activation_fixture(&d));
    const auto old = BackendOptions::get_backend_id();
    Defer restore_backend([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    auto request = op;
    request.__set_action(Action::PUBLISH);
    auto lookup = [&](auto, auto) { return std::make_shared<const Activation>(d); };
    ASSERT_TRUE(mgr->switch_changelog_pair(request, lookup).ok());
    auto disk = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 101, 3333, disk).ok());
    ASSERT_TRUE(disk->changelog_pair());
    ASSERT_EQ(ChangelogPairPB::PREPARED, disk->changelog_pair()->phase());
    ASSERT_EQ(0, disk->changelog_tablet_id());
    // Preserve a distinct, later on-disk header. The old PUBLISH snapshot
    // must never overwrite these changes.
    disk->set_cumulative_layer_point(4);
    ASSERT_TRUE(TabletMetaManager::save(dir.get(), 101, 3333, disk).ok());
    for (int i = 0; i < 2; ++i) {
        ASSERT_TRUE(open_store().ok());
        ASSERT_TRUE(dir->load().ok());
        auto reloaded = std::make_shared<TabletMeta>();
        ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 101, 3333, reloaded).ok());
        ASSERT_TRUE(reloaded->changelog_pair());
        EXPECT_EQ(102, reloaded->changelog_tablet_id());
        EXPECT_EQ(6, reloaded->changelog_pair()->activation().committed());
        EXPECT_EQ(4, reloaded->cumulative_layer_point());
        EXPECT_TRUE(fail_pair_put(request, 0, lookup).ok());
    }
}

TEST_F(ChangelogPairManagerTest, ColdLoadRetiresOnlyDuplicateShutdownReceipt) {
    Activation d;
    ASSERT_NO_FATAL_FAILURE(activation_fixture(&d));
    const auto old = BackendOptions::get_backend_id();
    Defer restore([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    auto request = op;
    request.__set_action(Action::PUBLISH);
    auto lookup = [&](auto, auto) { return std::make_shared<const Activation>(d); };
    ASSERT_TRUE(mgr->switch_changelog_pair(request, lookup).ok());
    const auto uid = mgr->get_tablet(101)->tablet_uid();
    const auto key = fmt::format("changelog_activation_v1_101_{}_{}_{}_{}", uid.hi, uid.lo,
                                 op.job_id, op.period_id);
    constexpr auto cf = ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX;
    std::string receipt;
    ASSERT_TRUE(dir->get_meta()->get(cf, key, &receipt).ok());
    ASSERT_TRUE(mgr->drop_tablet(101, 201, true).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    std::string bytes;
    ASSERT_TRUE(dir->get_meta()->get(cf, key, &bytes).ok());
    ASSERT_EQ(receipt, bytes);
    // Supply the second physical shutdown header in the isolated store.
    // No authorization to sweep private events is inferred from it.
    ASSERT_TRUE(mgr->get_tablet(102));
    ASSERT_TRUE(mgr->get_tablet(102)->tablet_meta()->save_changelog_companion(dir.get(), true).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    EXPECT_TRUE(dir->get_meta()->get(cf, key, &bytes).is<ErrorCode::META_KEY_NOT_FOUND>());
    auto owner = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 101, 3333, owner).ok());
    ASSERT_TRUE(owner->changelog_pair());
    EXPECT_EQ(receipt, owner->changelog_pair()->SerializeAsString());
    EXPECT_EQ(uid, owner->tablet_uid());
    EXPECT_EQ(TabletState::TABLET_SHUTDOWN, owner->tablet_state());
    EXPECT_EQ(nullptr, mgr->get_tablet(101));
    EXPECT_EQ(nullptr, mgr->get_tablet(102));
}

TEST_F(ChangelogPairManagerTest, FailedForceReloadCannotOrphanPublishedReceipt) {
    Activation d;
    ASSERT_NO_FATAL_FAILURE(activation_fixture(&d, true));
    const auto old = BackendOptions::get_backend_id();
    Defer restore([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    const auto base_uid = mgr->get_tablet(101)->tablet_uid();
    const auto child_uid = mgr->get_tablet(102)->tablet_uid();
    const auto path = mgr->get_tablet(101)->tablet_path();
    // Freeze an actual PREPARED snapshot. Do not fabricate a publish key or rewrite RocksDB.
    auto snapshot = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 101, 3333, snapshot).ok());
    ASSERT_TRUE(snapshot->changelog_pair());
    ASSERT_EQ(ChangelogPairPB::PREPARED, snapshot->changelog_pair()->phase());
    ASSERT_EQ(0, snapshot->changelog_tablet_id());
    ASSERT_EQ(base_uid, snapshot->tablet_uid());
    ASSERT_TRUE(snapshot->save(TabletMeta::construct_header_file_path(path, 101)).ok());

    auto publish = op;
    publish.__set_action(Action::PUBLISH);
    auto lookup = [&](auto, auto) { return std::make_shared<const Activation>(d); };
    ASSERT_TRUE(mgr->switch_changelog_pair(publish, lookup).ok());
    const auto published = *mgr->get_tablet(101)->tablet_meta()->changelog_pair();
    ASSERT_EQ(ChangelogPairPB::PUBLISHED, published.phase());
    ASSERT_TRUE(published.has_activation());
    ASSERT_TRUE(base_uid == published.activation().base_uid());
    ASSERT_TRUE(child_uid == published.activation().companion_uid());

    {
        // The transition is reentrant on the same thread. Force a real conflict from a
        // second thread while reloading the old .hdr into the same (tablet, schema) key.
        ASSERT_TRUE(mgr->register_transition_tablet(101, "pin published owner").ok());
        Defer unpin([&] { mgr->unregister_transition_tablet(101, "pin published owner"); });
        auto reload = std::async(std::launch::async, [&] {
            return mgr->load_tablet_from_dir(dir.get(), 101, 3333, path, /*force=*/true);
        });
        ASSERT_FALSE(reload.get().ok());
    }
    // After the transition is released the saved snapshot is still stale.
    EXPECT_FALSE(mgr->load_tablet_from_dir(dir.get(), 101, 3333, path, true).ok());
    ASSERT_TRUE(mgr->get_tablet(101));
    EXPECT_EQ(base_uid, mgr->get_tablet(101)->tablet_uid());
    EXPECT_EQ(102, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
    // The ordinary header may still be PREPARED. Even then its UID must survive failure.
    auto disk = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 101, 3333, disk).ok());
    EXPECT_EQ(base_uid, disk->tablet_uid()) << "failed replacement rewrote the owner key";

    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(mgr->get_tablet(101));
    ASSERT_TRUE(mgr->get_tablet(102));
    ASSERT_EQ(base_uid, mgr->get_tablet(101)->tablet_uid());
    ASSERT_EQ(child_uid, mgr->get_tablet(102)->tablet_uid());
    const auto& owner = mgr->get_tablet(101)->tablet_meta();
    ASSERT_TRUE(owner->changelog_pair());
    EXPECT_EQ(published.SerializeAsString(), owner->changelog_pair()->SerializeAsString());
    EXPECT_EQ(102, owner->changelog_tablet_id());
    EXPECT_FALSE(cancel(op).ok());
    EXPECT_TRUE(mgr->switch_changelog_pair(publish, lookup).ok());
}

TEST_F(ChangelogPairManagerTest, CommitPublishSyncFailureLeavesPreparedAndCanRetry) {
    Activation d;
    ASSERT_NO_FATAL_FAILURE(activation_fixture(&d));
    const auto old = BackendOptions::get_backend_id();
    Defer restore([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    auto request = op;
    request.__set_action(Action::PUBLISH);
    auto lookup = [&](auto, auto) { return std::make_shared<const Activation>(d); };
    EXPECT_FALSE(fail_pair_put(request, 1, lookup).ok());
    EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
    EXPECT_EQ(ChangelogPairPB::PREPARED,
              mgr->get_tablet(101)->tablet_meta()->changelog_pair()->phase());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(verify_activation(d).ok());
    EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
    ASSERT_TRUE(mgr->switch_changelog_pair(request, lookup).ok());
    EXPECT_EQ(102, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
    EXPECT_FALSE(cancel(op).ok());
    EXPECT_TRUE(fail_pair_put(request, 0, lookup).ok());
}

TEST_F(ChangelogPairManagerTest, CommitPublishRejectsCancelledJobAndIncompleteSuffix) {
    Activation d;
    ASSERT_NO_FATAL_FAILURE(activation_fixture(&d));
    const auto old = BackendOptions::get_backend_id();
    Defer restore([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    auto request = op;
    request.__set_action(Action::PUBLISH);
    auto lookup = [&](auto, auto) { return std::make_shared<const Activation>(d); };
    ASSERT_TRUE(append_activation_event(d).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(request, lookup).ok());
    d.partitions.at(456) = {5, 7, 510};
    d.base_replicas.at(201).continuous_through = 7;
    ASSERT_TRUE(verify_activation(d).ok());
    ASSERT_TRUE(cancel(op).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(request, lookup).ok());
    EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
    EXPECT_EQ(nullptr, mgr->get_tablet(102));
}

TEST_F(ChangelogPairManagerTest, VerifyPublishRequiresDurableDecisionAndKeepsLegacyClosed) {
    Activation d;
    ASSERT_NO_FATAL_FAILURE(activation_fixture(&d));
    const auto old = BackendOptions::get_backend_id();
    Defer restore([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    auto publish = op;
    publish.__set_action(Action::PUBLISH);
    EXPECT_FALSE(mgr->verify_changelog_publish(publish, {}).ok());
    EXPECT_FALSE(mgr->verify_changelog_publish(publish, [](auto, auto) {
        return std::shared_ptr<const Activation> {};
    }).ok());
    auto lookup = [&](auto, auto) { return std::make_shared<const Activation>(d); };
    EXPECT_FALSE(mgr->verify_changelog_publish(op, lookup).ok());
    auto overloaded = publish;
    overloaded.__set_catch_up_version(6);
    EXPECT_FALSE(mgr->verify_changelog_publish(overloaded, lookup).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(publish).ok());
    {
        index_storage_test::ScopedDebugPoint allow("BackendService.changelog_pair.11.11");
        BackendService service(ExecEnv::GetInstance()->storage_engine().to_local());
        TStatus reply;
        service.switch_changelog_pair(reply, publish);
        EXPECT_EQ(TStatusCode::NOT_IMPLEMENTED_ERROR, reply.status_code);
    }
    auto st = verify_activation(d);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_TRUE(verify_activation(d).ok());
    EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
    EXPECT_FALSE(mgr->switch_changelog_pair(publish).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(verify_activation(d).ok());
    EXPECT_EQ(2, mgr->get_tablet(102)->num_rows());
    // Simulate a durable local link after a lost acknowledgement. An existing
    // PUBLISHED tag alone must not turn a different decision into a success.
    auto linked = d.base_replicas.at(201).prepared;
    linked.set_phase(ChangelogPairPB::PUBLISHED);
    ASSERT_TRUE(save_intent(linked).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    EXPECT_TRUE(verify_activation(d).ok());
    EXPECT_TRUE(verify_activation(d).ok());
    d.partitions.at(456).last_event_tso = 501;
    EXPECT_FALSE(verify_activation(d).ok());
    EXPECT_EQ(102, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
}

TEST_F(ChangelogPairManagerTest, ActivationRechecksPrivateOrderOnStandaloneBaseRow) {
    Activation d;
    ASSERT_NO_FATAL_FAILURE(activation_fixture(&d));
    const auto old = BackendOptions::get_backend_id();
    Defer restore([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    ASSERT_TRUE(verify_activation(d).ok());
    auto base = mgr->get_tablet(101);
    RowsetSharedPtr live;
    {
        std::shared_lock lock(base->get_header_lock());
        live = base->get_rowset_by_version({6, 6});
    }
    ASSERT_TRUE(live);
    // The fixture checkpointed this version and removed the standalone key.
    // Recreate the duplicate that can exist before checkpoint cleanup finishes.
    const auto original = live->rowset_meta()->get_rowset_pb();
    ASSERT_TRUE(original.has_staged_publish());
    ASSERT_EQ(500, original.staged_publish().event_tso());
    auto save = [&](const RowsetMetaPB& row) {
        return RowsetMetaManager::save(dir->get_meta(), base->tablet_uid(), live->rowset_id(), row);
    };
    ASSERT_TRUE(save(original).ok());
    ASSERT_TRUE(verify_activation(d).ok());
    auto other = original;
    other.mutable_staged_publish()->set_event_tso(501);
    ASSERT_TRUE(save(other).ok());
    EXPECT_FALSE(verify_activation(d).ok());
    other = original;
    other.mutable_staged_publish()->set_version(7);
    ASSERT_TRUE(save(other).ok());
    EXPECT_FALSE(verify_activation(d).ok());
    other.clear_staged_publish();
    ASSERT_TRUE(save(other).ok());
    EXPECT_FALSE(verify_activation(d).ok());
    ASSERT_TRUE(save(original).ok());
    EXPECT_TRUE(verify_activation(d).ok());
    ASSERT_TRUE(
            RowsetMetaManager::remove(dir->get_meta(), base->tablet_uid(), live->rowset_id()).ok());
    EXPECT_TRUE(verify_activation(d).ok());
}

TEST_F(ChangelogPairManagerTest, VerifyPublishBindsReplicaCutMappingAndPartitionLastTso) {
    Activation d;
    ASSERT_NO_FATAL_FAILURE(activation_fixture(&d, true));
    const auto old = BackendOptions::get_backend_id();
    Defer restore([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    ASSERT_TRUE(verify_activation(d).ok());
    auto reject = [&](auto change) {
        auto bad = d;
        change(bad);
        EXPECT_FALSE(verify_activation(bad).ok());
    };
    reject([](auto& x) { ++x.version; });
    reject([](auto& x) { ++x.db_id; });
    reject([](auto& x) { ++x.job_id; });
    reject([](auto& x) { ++x.table_id; });
    reject([](auto& x) { ++x.source_period_id; });
    reject([](auto& x) { ++x.base_index_id; ++x.companion_index_id; });
    reject([](auto& x) { x.mapping.mutable_entries(0)->set_current_column_unique_id(999); });
    reject([](auto& x) { x.base_replicas.clear(); });
    reject([](auto& x) { ++x.base_replicas.at(201).backend_id; });
    reject([](auto& x) { ++x.base_replicas.at(201).partition_id; });
    reject([](auto& x) { x.base_replicas.at(201).base_schema_hash.reset(); });
    reject([](auto& x) { x.base_replicas.at(201).prepared.set_base_replica_id(203); });
    reject([](auto& x) { x.base_replicas.at(201).prepared.set_companion_replica_id(204); });
    reject([](auto& x) { x.base_replicas.at(201).prepared.set_start_version(4); });
    reject([](auto& x) { ++x.base_replicas.at(201).continuous_through; });
    reject([](auto& x) { --x.start_tso; });
    reject([](auto& x) { x.partitions.clear(); });
    reject([](auto& x) { x.partitions.at(456).frozen = 4; });
    reject([](auto& x) { x.partitions.at(456) = {6, 6, std::nullopt}; });
    reject([](auto& x) { x.partitions.at(456).last_event_tso.reset(); });
    reject([](auto& x) { x.partitions.at(456).last_event_tso = 499; });
    reject([](auto& x) {
        x.partitions[457] = x.partitions.at(456);
        x.partitions.at(456).last_event_tso = 501;
    });
    reject([](auto& x) {
        x.partitions.at(456).committed = 7;
        x.base_replicas.at(201).continuous_through = 7;
    });
    ASSERT_TRUE(verify_activation(d).ok());
    ASSERT_TRUE(cancel(op).ok());
    EXPECT_FALSE(verify_activation(d).ok());
}

TEST_F(ChangelogPairManagerTest, VerifyPublishRequiresEveryEventThroughTheFinalVersion) {
    Activation d;
    ASSERT_NO_FATAL_FAILURE(activation_fixture(&d));
    const auto old = BackendOptions::get_backend_id();
    Defer restore([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    auto st = append_activation_event(d);
    ASSERT_TRUE(st.ok()) << st;
    EXPECT_FALSE(verify_activation(d).ok());
    d.partitions.at(456).committed = 7;
    d.base_replicas.at(201).continuous_through = 7;
    EXPECT_FALSE(verify_activation(d).ok());
    d.partitions.at(456).last_event_tso = 510;
    st = verify_activation(d);
    ASSERT_TRUE(st.ok()) << st;
    auto meta = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 102, 4444, meta).ok());
    TabletMetaPB disk;
    meta->to_meta_pb(&disk, false);
    ASSERT_EQ(3, disk.rs_metas_size());
    auto gap = disk;
    for (int i = 0; i < gap.rs_metas_size(); ++i) {
        if (gap.rs_metas(i).start_version() == 6) {
            gap.mutable_rs_metas()->DeleteSubrange(i, 1);
            break;
        }
    }
    ASSERT_EQ(2, gap.rs_metas_size());
    ASSERT_TRUE(store_companion(gap).ok());
    EXPECT_FALSE(verify_activation(d).ok());
    auto foreign = disk;
    for (auto& row : *foreign.mutable_rs_metas()) {
        if (row.start_version() == 6) {
            row.mutable_staged_event()->mutable_pair()->set_companion_replica_id(999);
        }
    }
    ASSERT_TRUE(store_companion(foreign).ok());
    EXPECT_FALSE(verify_activation(d).ok());
    ASSERT_TRUE(store_companion(disk).ok());
    EXPECT_TRUE(verify_activation(d).ok());
}

TEST_F(ChangelogPairManagerTest, VerifyPublishUsesTheRequestedPartitionOnly) {
    Activation d;
    ASSERT_NO_FATAL_FAILURE(activation_fixture(&d));
    const auto old = BackendOptions::get_backend_id();
    Defer restore([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    TChangelogPairRequest second;
    ASSERT_TRUE(create_base(dir.get(), 457, 103, 203, 9, &second).ok());
    second.__set_period_id(op.period_id);
    second.companion.__set_tablet_schema(op.companion.tablet_schema);
    ASSERT_TRUE(mgr->switch_changelog_pair(second).ok());
    d.partitions[457] = {9, 9, std::nullopt};
    auto& replica = d.base_replicas[203];
    replica.prepared = *mgr->get_tablet(103)->tablet_meta()->changelog_pair();
    replica.partition_id = 457;
    replica.backend_id = 91;
    replica.base_schema_hash = 3333;
    replica.continuous_through = 9;
    second.__set_action(Action::PUBLISH);
    auto lookup = [&](auto, auto) { return std::make_shared<const Activation>(d); };
    EXPECT_TRUE(verify_activation(d).ok());
    EXPECT_TRUE(mgr->verify_changelog_publish(second, lookup).ok());
    std::swap(d.partitions.at(456).last_event_tso, d.partitions.at(457).last_event_tso);
    EXPECT_FALSE(verify_activation(d).ok());
    EXPECT_FALSE(mgr->verify_changelog_publish(second, lookup).ok());
    EXPECT_EQ(0, mgr->get_tablet(103)->tablet_meta()->changelog_tablet_id());
}

TEST_F(ChangelogPairManagerTest, VerifyPublishRejectsBaseAndCompanionWritesInFlight) {
    Activation d;
    ASSERT_NO_FATAL_FAILURE(activation_fixture(&d));
    const auto old = BackendOptions::get_backend_id();
    Defer restore([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    ASSERT_TRUE(verify_activation(d).ok());
    ASSERT_TRUE(prepare_writer(false).ok());
    EXPECT_FALSE(verify_activation(d).ok());
    ASSERT_TRUE(rollback_writer().ok());
    ASSERT_TRUE(prepare_writer(true).ok());
    EXPECT_FALSE(verify_activation(d).ok());
    ASSERT_TRUE(rollback_writer().ok());
    EXPECT_TRUE(verify_activation(d).ok());
    ASSERT_TRUE(RowsetMetaManager::save_partial_update_info(dir->get_meta(), 101, 456, 75,
                                                           PartialUpdateInfoPB {}).ok());
    EXPECT_FALSE(verify_activation(d).ok());
    ASSERT_TRUE(RowsetMetaManager::remove_partial_update_info(dir->get_meta(), 101, 456, 75).ok());
    EXPECT_TRUE(verify_activation(d).ok());
    ASSERT_TRUE(persist_unlinked_rowset().ok());
    EXPECT_FALSE(verify_activation(d).ok());
    EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
}

TEST_F(ChangelogPairManagerTest, InspectPendingFullWriteThroughService) {
    check_published_source(false);
}

TEST_F(ChangelogPairManagerTest, InspectPublishedBaseOnlyThroughService) {
    check_published_source(true);
}

TEST_F(ChangelogPairManagerTest, QueuedOrderSurvivesReopenUntilBasePublication) {
    DeferredPublish pending;
    ASSERT_NO_FATAL_FAILURE(check_published_source(true, false, false, true, false, false, nullptr,
                                                   nullptr, false, &pending));
    const auto& expected = pending.order;
    {
        auto& engine = ExecEnv::GetInstance()->storage_engine().to_local();
        engine.add_async_publish_task(456, 101, 6, 73, false, -1, nullptr,
                                      std::make_shared<const PStagedPendingPublish>(expected));
        ASSERT_EQ(6, engine.get_pending_publish_min_version(101));
    }
    auto count_pending = [&] {
        int found = 0;
        auto st = TabletMetaManager::traverse_pending_publish(
                dir->get_meta(), [&](int64_t id, int64_t version, std::string_view info) {
                    if (id == 101 && version == 6) {
                        PendingPublishInfoPB record;
                        EXPECT_TRUE(
                                record.ParseFromArray(info.data(), static_cast<int>(info.size())));
                        EXPECT_EQ(73, record.transaction_id());
                        EXPECT_EQ(456, record.partition_id());
                        EXPECT_EQ(-1, record.commit_tso());
                        EXPECT_EQ(expected.SerializeAsString(),
                                  record.staged_publish().SerializeAsString());
                        ++found;
                    }
                    return true;
                });
        EXPECT_TRUE(st.ok()) << st;
        return found;
    };
    ASSERT_EQ(1, count_pending());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    {
        auto& engine = ExecEnv::GetInstance()->storage_engine().to_local();
        ASSERT_EQ(6, engine.get_pending_publish_min_version(101));
        ASSERT_TRUE(ThreadPoolBuilder("RecoveredChangelogOrder")
                            .set_min_threads(0)
                            .set_max_threads(1)
                            .build(&engine._tablet_publish_txn_thread_pool)
                            .ok());
        auto* pool = engine.tablet_publish_txn_thread_pool();
        // Queue the publish behind a deliberately occupied worker. The pending
        // record must still be present after dispatch, before any worker I/O.
        std::promise<void> release;
        ASSERT_TRUE(pool->submit_func([ready = release.get_future().share()] {
                            EXPECT_EQ(std::future_status::ready,
                                      ready.wait_for(std::chrono::seconds(30)));
                        }).ok());
        engine._process_async_publish();
        EXPECT_EQ(1, count_pending());
        EXPECT_EQ(INT64_MAX, engine.get_pending_publish_min_version(101));
        release.set_value();
        ASSERT_TRUE(pool->wait_for(std::chrono::seconds(30)));
        ASSERT_EQ(0, count_pending());
    }
    std::string first;
    for (int reopen = 0; reopen <= 1; ++reopen) {
        if (reopen) {
            ASSERT_TRUE(open_store().ok());
            ASSERT_TRUE(dir->load().ok());
        }
        auto& engine = ExecEnv::GetInstance()->storage_engine().to_local();
        EXPECT_EQ(INT64_MAX, engine.get_pending_publish_min_version(101));
        EXPECT_EQ(0, count_pending());
        auto base = mgr->get_tablet(101);
        ASSERT_TRUE(base);
        EXPECT_EQ(Version(6, 6), base->max_version());
        std::shared_lock lock(base->get_header_lock());
        auto rows = base->get_rowset_by_version({6, 6});
        ASSERT_TRUE(rows);
        const auto record = rows->rowset_meta()->get_rowset_pb();
        EXPECT_EQ(73, record.txn_id());
        EXPECT_EQ(-1, record.commit_tso().start_tso());
        EXPECT_EQ(-1, record.commit_tso().end_tso());
        ASSERT_TRUE(record.has_staged_publish());
        EXPECT_EQ(expected.stamp().SerializeAsString(),
                  record.staged_publish().SerializeAsString());
        if (reopen) {
            EXPECT_EQ(first, record.rowset_id_v2());
        } else {
            first = record.rowset_id_v2();
            ASSERT_FALSE(first.empty());
        }
    }
}

TEST_F(ChangelogPairManagerTest, InspectEmptyBucketBeforeAndAfterPublish) {
    check_published_source(false, false, false, true, false, false, nullptr, nullptr,
                           /*empty_bucket=*/true);
}

TEST_F(ChangelogPairManagerTest, EmptyBaseOnlyBucketRequiresOrderedEvents) {
    check_published_source(true, false, false, true, true, false, nullptr, nullptr,
                           /*empty_bucket=*/true);
}

TEST_F(ChangelogPairManagerTest, NoActivationProofForVisibleRowsWithoutOrder) {
    check_published_source(false, true);
}

TEST_F(ChangelogPairManagerTest, ReusedIdInSecondSegmentRejectsOnlyActivation) {
    check_published_source(false, false, true);
}

TEST_F(ChangelogPairManagerTest, BuildDetachedEventsForSinkArrivingAfterActivation) {
    check_published_source(false, false, false, true, false, false, nullptr, nullptr, false,
                           nullptr, true);
}

TEST_F(ChangelogPairManagerTest, BuildDetachedEmptyBucketAfterActivation) {
    check_published_source(false, false, false, true, false, false, nullptr, nullptr, true, nullptr,
                           true);
}

TEST_F(ChangelogPairManagerTest, RecoverPrivateEventsAfterBaseCheckpoint) {
    check_published_source(false, false, false, true);
}

TEST_F(ChangelogPairManagerTest, RecoverOrderedEventsFromUnstampedBase) {
    check_published_source(true, false, false, true);
}

TEST_F(ChangelogPairManagerTest, PrivateEventSaveAndLostReplyReplayThroughService) {
    check_published_source(true, false, false, true, true);
}

TEST_F(ChangelogPairManagerTest, RecoverPrivateEventAfterReopeningStoreWithLostReply) {
    check_reopened_private_event(false);
}

class ChangelogEmptyMowTest : public ChangelogPairManagerTest {
protected:
    void SetUp() override { set_up_pair(true); }
};

// Suite configuration is keyed by suite name and is not inherited.
DORIS_TEST_SUITE_CONFIG(ChangelogEmptyMowTest) {
    config::enable_file_cache = false;
}

TEST_F(ChangelogEmptyMowTest, RecoverOrderedEmptyEventAfterLostReply) {
    auto base = mgr->get_tablet(101);
    ASSERT_TRUE(base);
    ASSERT_EQ(UNIQUE_KEYS, base->keys_type());
    ASSERT_TRUE(base->enable_unique_key_merge_on_write());
    base.reset();
    check_reopened_private_event(true);
}

void ChangelogPairManagerTest::check_reopened_private_event(bool empty_bucket) {
    TChangelogDeriveResult lost;
    ASSERT_NO_FATAL_FAILURE(check_published_source(true, false, false, true, true, false, &lost,
                                                  nullptr, empty_bucket));
    ASSERT_TRUE(lost.__isset.observed);
    ASSERT_FALSE(lost.event_rowset_id.empty());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    auto base = mgr->get_tablet(101);
    auto companion = mgr->get_tablet(102);
    ASSERT_TRUE(base);
    ASSERT_TRUE(companion);
    ASSERT_EQ(0, base->tablet_meta()->changelog_tablet_id());
    ASSERT_EQ(Version(6, 6), companion->max_version());
    const auto old_backend = BackendOptions::get_backend_id();
    Defer restore_id([&] { BackendOptions::set_backend_id(old_backend); });
    BackendOptions::set_backend_id(91);
    index_storage_test::ScopedDebugPoint allow("BackendService.changelog_pair.11.11");
    BackendService service(ExecEnv::GetInstance()->storage_engine().to_local());
    TChangelogDeriveResult reply;
    auto different = lost.observed;
    ++different.lower_bound;
    ++different.event_tso;
    service.derive_changelog_events(reply, different);
    EXPECT_NE(TStatusCode::OK, reply.status.status_code);
    EXPECT_FALSE(reply.__isset.observed);
    service.derive_changelog_events(reply, lost.observed);
    ASSERT_EQ(TStatusCode::OK, reply.status.status_code);
    EXPECT_EQ(lost.observed, reply.observed);
    EXPECT_EQ(lost.event_rowset_id, reply.event_rowset_id);
    EXPECT_EQ(lost.event_rows, reply.event_rows);
    if (empty_bucket) {
        ASSERT_TRUE(reply.__isset.observed);
        ASSERT_TRUE(reply.__isset.event_rowset_id);
        ASSERT_TRUE(reply.__isset.event_rows);
        EXPECT_EQ(0, reply.event_rows);
        History empty;
        empty.rowset_id.init(lost.event_rowset_id);
        ASSERT_NO_FATAL_FAILURE(check_history(companion, Version(6, 6), empty));
        TChangelogDeriveResult retry;
        service.derive_changelog_events(retry, lost.observed);
        EXPECT_EQ(reply, retry);
    }
    {
        std::shared_lock lock(companion->get_header_lock());
        EXPECT_EQ(2, companion->rowset_map().size());
        auto rows = companion->get_rowset_by_version({6, 6});
        ASSERT_TRUE(rows);
        EXPECT_EQ(lost.event_rowset_id, rows->rowset_id().to_string());
        ASSERT_TRUE(rows->check_rowset_segment());
        if (empty_bucket) {
            const auto stored = rows->rowset_meta()->get_rowset_pb(true);
            check_empty_manifest(stored);
            ASSERT_TRUE(stored.has_staged_event() && stored.staged_event().has_event_rows());
            EXPECT_EQ(0, stored.staged_event().event_rows());
            EXPECT_EQ(lost.event_rowset_id, stored.staged_event().event_rowset_id());
        }
    }
    {
        std::shared_lock lock(base->get_header_lock());
        auto rows = base->get_rowset_by_version({6, 6});
        ASSERT_TRUE(rows);
        EXPECT_EQ(lost.observed.source.rowset_id, rows->rowset_id().to_string());
        EXPECT_EQ(-1, rows->rowset_meta()->commit_tso().start_tso());
    }
    EXPECT_FALSE(mgr->switch_changelog_pair(catch_up(6)).ok());
    ASSERT_TRUE(cancel(op).ok());
    service.derive_changelog_events(reply, lost.observed);
    EXPECT_FALSE(reply.__isset.observed);
    EXPECT_FALSE(reply.__isset.event_rowset_id);
    EXPECT_EQ(0, base->tablet_meta()->changelog_tablet_id());
}

TEST_F(ChangelogPairManagerTest, ReadInstalledReceiptAfterBaseCompactionThenFinishCancel) {
    TChangelogDeriveResult lost;
    ASSERT_NO_FATAL_FAILURE(reopen_compacted_install(&lost));
    const auto old = BackendOptions::get_backend_id();
    Defer restore([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    {
        // Derivation still needs a physical source. Do not use a compacted range
        // as a substitute or turn successful receipt recovery into publication.
        index_storage_test::ScopedDebugPoint allow("BackendService.changelog_pair.11.11");
        BackendService service(ExecEnv::GetInstance()->storage_engine().to_local());
        TChangelogDeriveResult retry;
        service.derive_changelog_events(retry, lost.observed);
        EXPECT_NE(TStatusCode::OK, retry.status.status_code);
        EXPECT_FALSE(retry.__isset.observed);
    }
    PStagedEventReceipt receipt;
    for (int attempt = 0; attempt < 2; ++attempt) {
        auto st = mgr->read_compacted_event(lost.observed.source.observed, &lost.observed, &receipt);
        ASSERT_TRUE(st.ok()) << st;
        EXPECT_EQ(lost.event_rowset_id, receipt.event_rowset_id());
        EXPECT_EQ(lost.event_rows, receipt.event_rows());
        EXPECT_EQ(lost.observed.source.rowset_id, receipt.source().rowset_id());
        EXPECT_EQ(lost.observed.event_tso, receipt.event_tso());
    }
    EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
    EXPECT_EQ(2, mgr->get_tablet(102)->rowset_map().size());
    EXPECT_TRUE(mgr->switch_changelog_pair(catch_up(5)).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(catch_up(6)).ok());
    auto publish = op;
    publish.__set_action(Action::PUBLISH);
    EXPECT_FALSE(mgr->switch_changelog_pair(publish).ok());

    auto request = op;
    request.__set_action(Action::CANCEL);
    ASSERT_TRUE(fail_pair_put(request, 2).is<ErrorCode::IO_ERROR>());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    EXPECT_FALSE(mgr->read_compacted_event(lost.observed.source.observed, &lost.observed, &receipt).ok());
    EXPECT_FALSE(receipt.has_event_rowset_id());
    ASSERT_TRUE(cancel(op).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(102, true));
    EXPECT_TRUE(cancel(op).ok());
    EXPECT_EQ(Version(0, 6), mgr->get_tablet(101)->max_version());
    EXPECT_EQ(2, mgr->get_tablet(101)->num_rows());
    EXPECT_TRUE(mgr->switch_changelog_pair(next_job()).ok());
}

TEST_F(ChangelogPairManagerTest, CompactedReceiptRejectsDifferentObservationAndOwner) {
    TChangelogDeriveResult lost;
    ASSERT_NO_FATAL_FAILURE(reopen_compacted_install(&lost));
    const auto old = BackendOptions::get_backend_id();
    Defer restore([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    PStagedEventReceipt receipt;
    auto reject = [&](auto change) {
        auto bad = lost.observed;
        change(bad);
        receipt.set_event_rowset_id("old reply");
        EXPECT_FALSE(mgr->read_compacted_event(bad.source.observed, &bad, &receipt).ok());
        EXPECT_FALSE(receipt.has_event_rowset_id());
    };
    reject([](auto& r) { ++r.source.observed.plan.job_id; });
    reject([](auto& r) { ++r.source.observed.plan.target_period_id; });
    reject([](auto& r) { ++r.source.observed.plan.write_txn_id; });
    reject([](auto& r) { ++r.source.observed.plan.mapping.entries.front().current_column_unique_id; });
    reject([](auto& r) { ++r.source.observed.path_hash; });
    reject([](auto& r) { ++r.source.base_uid.lo; });
    reject([](auto& r) { ++r.source.companion_uid.lo; });
    reject([](auto& r) { ++r.source.load_id.lo; });
    reject([](auto& r) { r.source.rowset_id = "different"; });
    reject([](auto& r) { r.source.observed.__set_commit_tso(500); });
    reject([](auto& r) { r.source.observed.__isset.base_schema_hash = false; });
    reject([](auto& r) { ++r.prefix_version; });
    reject([](auto& r) { ++r.lower_bound; });
    reject([](auto& r) { ++r.event_tso; });

    // A stale in-memory PREPARED must never overwrite another job on disk.
    auto owner = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 101, 3333, owner).ok());
    const auto original = *owner->changelog_pair();
    auto other = original;
    other.set_job_id(original.job_id() + 1);
    owner->set_changelog_pair(other);
    ASSERT_TRUE(TabletMetaManager::save(dir.get(), 101, 3333, owner).ok());
    EXPECT_FALSE(mgr->read_compacted_event(lost.observed.source.observed, &lost.observed, &receipt).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(catch_up(5)).ok());
    EXPECT_FALSE(cancel(op).ok());
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    auto preserved = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 101, 3333, preserved).ok());
    ASSERT_TRUE(preserved->changelog_pair());
    EXPECT_EQ(other.job_id(), preserved->changelog_pair()->job_id());
    owner->set_changelog_pair(original);
    ASSERT_TRUE(TabletMetaManager::save(dir.get(), 101, 3333, owner).ok());
    EXPECT_TRUE(mgr->read_compacted_event(lost.observed.source.observed, &lost.observed, &receipt).ok());
    EXPECT_TRUE(cancel(op).ok());
}

TEST_F(ChangelogPairManagerTest, CompactedBaseCannotFillOverDiskOnlyEvent) {
    TChangelogDeriveResult lost;
    ASSERT_NO_FATAL_FAILURE(reopen_compacted_install(&lost));
    TabletMetaPB older;
    ASSERT_NO_FATAL_FAILURE(private_header(&older));
    older.mutable_rs_metas()->DeleteSubrange(older.rs_metas(0).has_staged_event() ? 0 : 1, 1);
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(load(101, 3333).ok());
    ASSERT_TRUE(mgr->load_tablet_from_meta(dir.get(), 102, 4444, older.SerializeAsString(), false).ok());
    ASSERT_EQ(Version(0, 5), mgr->get_tablet(102)->max_version());
    EXPECT_FALSE(mgr->switch_changelog_pair(catch_up(5)).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(catch_up(6)).ok());
    EXPECT_FALSE(cancel(op).ok());
    TabletMetaPB retained;
    ASSERT_NO_FATAL_FAILURE(private_header(&retained));
    EXPECT_EQ(lost.event_rowset_id, private_event(&retained)->staged_event().event_rowset_id());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(cancel(op).ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(102, true));
}

TEST_F(ChangelogPairManagerTest, CompactedOrphanRequiresUnambiguousPrivateReceipt) {
    TChangelogDeriveResult lost;
    ASSERT_NO_FATAL_FAILURE(reopen_compacted_install(&lost));
    TabletMetaPB disk;
    ASSERT_NO_FATAL_FAILURE(private_header(&disk));
    ASSERT_TRUE(mgr->drop_tablet(101, 201, true).ok());
    for (int fault = 0; fault < 3; ++fault) {
        auto bad = disk;
        auto* row = private_event(&bad);
        if (fault == 0) {
            row->mutable_staged_event()->mutable_source()->set_rowset_id(row->rowset_id_v2());
        } else if (fault == 1) {
            row->mutable_staged_event()->mutable_source()->mutable_plan()->set_job_id(12);
        } else {
            row->clear_staged_event();
        }
        ASSERT_TRUE(store_companion(bad).ok());
        ASSERT_TRUE(open_store().ok());
        ASSERT_TRUE(dir->load().ok());
        ASSERT_NE(nullptr, mgr->get_tablet(102));
        EXPECT_FALSE(mgr->drop_tablet(102, 202, false).ok());
        EXPECT_FALSE(mgr->drop_tablet(102, 0, true).ok());
        ASSERT_TRUE(mgr->start_trash_sweep().ok());
        ASSERT_NE(nullptr, mgr->get_tablet(101, true));
        ASSERT_NE(nullptr, mgr->get_tablet(102));
        EXPECT_EQ(2, mgr->get_tablet(102)->num_rows());
    }
    ASSERT_TRUE(store_companion(disk).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(mgr->drop_tablet(102, 202, false).ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(102, true));
    EXPECT_EQ(nullptr, mgr->get_tablet(101, true));
}

void ChangelogPairManagerTest::prepare_mapped_pair(TChangelogWriteColumnMappings& mapping) {
    op.__set_period_id(op.job_id);
    auto columns = op.companion.tablet_schema.columns;
    for (const auto& name : {CHANGELOG_TSO_COL, CHANGELOG_LSN_COL, CHANGELOG_OP_COL}) {
        TColumn column;
        column.__set_column_name(name);
        column.column_type.type = TPrimitiveType::BIGINT;
        column.__set_is_key(false);
        column.__set_is_allow_null(name == CHANGELOG_TSO_COL);
        column.__set_aggregation_type(TAggregationType::NONE);
        columns.push_back(column);
    }
    op.companion.tablet_schema.__set_columns(columns);
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    auto base = mgr->get_tablet(101);
    auto staged = mgr->get_tablet(102);
    ASSERT_NE(nullptr, base);
    ASSERT_NE(nullptr, staged);
    TChangelogWriteColumnMapping column;
    column.__set_source_column_unique_id(base->tablet_schema()->column(0).unique_id());
    column.__set_current_column_unique_id(staged->tablet_schema()->column(0).unique_id());
    mapping.__set_entries({column});
    mapping.__set_need_historical_value(false);
}

static TChangelogReplicaLookup evidence_dispatch(const TChangelogInspectRequest& source,
                                                 int64_t serial);

void ChangelogPairManagerTest::check_published_source(bool history, bool incomplete, bool overlap,
                                                      bool derive, bool install, bool leave_private,
                                                      TChangelogDeriveResult* lost,
                                                      TChangelogInspectResult* ready,
                                                      bool empty_bucket, DeferredPublish* deferred,
                                                      bool installed) {
    auto& engine = ExecEnv::GetInstance()->storage_engine().to_local();
    auto service = std::make_shared<BackendService>(engine);
    BackendServiceProcessor processor(service);
    auto round_trip = [&](const TChangelogInspectRequest& request) {
        using apache::thrift::protocol::TBinaryProtocol;
        using apache::thrift::transport::TMemoryBuffer;
        auto input = std::make_shared<TBinaryProtocol>(std::make_shared<TMemoryBuffer>());
        auto output = std::make_shared<TBinaryProtocol>(std::make_shared<TMemoryBuffer>());
        BackendServiceClient client(output, input);
        client.send_inspect_changelog_write(request);
        processor.process(input, output, nullptr);
        TChangelogInspectResult result;
        client.recv_inspect_changelog_write(result);
        return result;
    };

    auto install_rpc = [&](const TChangelogDeriveRequest& request) {
        using apache::thrift::protocol::TBinaryProtocol;
        using apache::thrift::transport::TMemoryBuffer;
        auto input = std::make_shared<TBinaryProtocol>(std::make_shared<TMemoryBuffer>());
        auto output = std::make_shared<TBinaryProtocol>(std::make_shared<TMemoryBuffer>());
        BackendServiceClient client(output, input);
        client.send_derive_changelog_events(request);
        processor.process(input, output, nullptr);
        TChangelogDeriveResult result;
        client.recv_derive_changelog_events(result);
        return result;
    };

    TChangelogWriteColumnMappings mapping;
    ASSERT_NO_FATAL_FAILURE(prepare_mapped_pair(mapping));
    auto base = mgr->get_tablet(101);
    auto staged = mgr->get_tablet(102);
    TStagedChangelogWrite plan;
    plan.__set_db_id(7);
    plan.__set_table_id(123);
    plan.__set_schema_version(base->tablet_schema()->schema_version());
    plan.__set_write_txn_id(73);
    plan.__set_job_id(op.job_id);
    plan.__set_source_period_id(0);
    plan.__set_target_period_id(op.period_id);
    plan.__set_source_index_id(81);
    plan.__set_companion_index_id(82);
    plan.__set_mapping(mapping);
    TChangelogInspectRequest request;
    request.__set_plan(plan);
    request.__set_partition_id(456);
    request.__set_base_tablet_id(101);
    request.__set_base_replica_id(201);
    request.__set_companion_tablet_id(102);
    request.__set_companion_replica_id(202);
    request.__set_base_schema_hash(3333);
    request.__set_schema_hash(4444);
    request.__set_path_hash(op.path_hash);
    request.__set_start_version(5);
    request.__set_backend_id(91);
    EXPECT_EQ(TStatusCode::NOT_IMPLEMENTED_ERROR, round_trip(request).status.status_code);
    const auto old_backend = BackendOptions::get_backend_id();
    Defer restore_id([&] { BackendOptions::set_backend_id(old_backend); });
    BackendOptions::set_backend_id(91);
    index_storage_test::ScopedDebugPoint allow("BackendService.changelog_pair.11.11");
    const auto prepared = *base->tablet_meta()->changelog_pair();
    Activation record;
    if (installed) {
        ASSERT_NO_FATAL_FAILURE(make_activation(&record, mapping, {5, 5, std::nullopt}));
        auto activate = op;
        activate.__set_action(Action::PUBLISH);
        auto lookup = [&](auto, auto) { return std::make_shared<const Activation>(record); };
        ASSERT_TRUE(mgr->switch_changelog_pair(activate, lookup).ok());
    }
    ASSERT_TRUE(prepare_writer(false).ok());
    EXPECT_NE(TStatusCode::OK, round_trip(request).status.status_code);
    auto strict = request;
    strict.__set_verify_pending_lsns(true);
    EXPECT_FALSE(round_trip(strict).__isset.observed);
    RowsetSharedPtr rows;
    PStagedChangelogWrite received;
    auto write = [&]() -> Status {
        RowsetWriterContext context;
        context.txn_id = 73;
        context.write_type = DataWriteType::TYPE_DIRECT;
        context.enable_segcompaction = false;
        context.db_id = 7;
        context.table_id = 123;
        context.index_id = 81;
        context.load_id.set_hi(13);
        context.load_id.set_lo(14);
        context.rowset_state = PREPARED;
        context.tablet_schema = base->tablet_schema();
        auto writer = DORIS_TRY(base->create_rowset_writer(context, false));
        auto block = context.tablet_schema->create_storage_block();
        if (!empty_bucket) {
            auto cols = block.mutate_columns_scoped();
            int32_t key = 10;
            cols.mutable_columns()[0]->insert_data(reinterpret_cast<const char*>(&key), sizeof(key));
        }
        if (empty_bucket) {
            // DeltaWriter closes an untouched bucket without flushing a segment.
            EXPECT_EQ(0, writer->num_rows());
        } else if ((history && !derive) || incomplete) {
            RETURN_IF_ERROR(writer->add_block(&block));
            RETURN_IF_ERROR(writer->flush());
        } else {
            for (int i = 0; i < 2; ++i) {
                if (derive && i == 1) {
                    block = context.tablet_schema->create_storage_block();
                    auto cols = block.mutate_columns_scoped();
                    int32_t next = 11;
                    cols.mutable_columns()[0]->insert_data(reinterpret_cast<const char*>(&next),
                                                           sizeof(next));
                }
                auto id = DORIS_TRY(writer->allocate_segment_id());
                int64_t bytes = 0;
                auto lsns = std::make_shared<const std::vector<int64_t>>(1, overlap ? 57 : 57 - i);
                RETURN_IF_ERROR(writer->flush_staged_memtable(&block, id, &bytes, plan.job_id,
                                                               std::move(lsns)));
            }
        }
        RETURN_IF_ERROR(writer->build(rows));
        // This fixture builds the original rowset directly, without RowsetBuilder.
        received.set_db_id(plan.db_id);
        received.set_table_id(plan.table_id);
        received.set_schema_version(plan.schema_version);
        received.set_write_txn_id(plan.write_txn_id);
        received.set_job_id(plan.job_id);
        received.set_source_period_id(plan.source_period_id);
        received.set_target_period_id(plan.target_period_id);
        received.set_source_index_id(plan.source_index_id);
        received.set_companion_index_id(plan.companion_index_id);
        RETURN_IF_ERROR(changelog::mapping_from_thrift(mapping, received.mutable_mapping()));
        if (!rows->rowset_meta()->bind_staged_changelog(received)) {
            return Status::InternalError("could not bind original rowset");
        }
        auto guard = engine.pending_local_rowsets().add(rows->rowset_id());
        return engine.txn_manager()->commit_txn(456, *base, 73, context.load_id, rows,
                                                 std::move(guard), false);
    };
    ASSERT_TRUE(write().ok());
    if (empty_bucket && base->enable_unique_key_merge_on_write()) {
        engine.txn_manager()->set_txn_related_delete_bitmap(
                456, 73, 101, base->tablet_uid(), true, std::make_shared<DeleteBitmap>(101), {},
                nullptr);
    }
    if (installed) {
        // The sink froze its PREPARED plan before the switch but arrived on
        // this backend only after the activation journal had been applied.
        auto* manager = engine.txn_manager();
        TabletPublishStatistics stats;
        std::shared_ptr<TabletTxnInfo> lifetime;
        auto status = manager->publish_txn(dir->get_meta(), 456, 73, 101, base->tablet_uid(),
                                           Version(6, 6), &stats, lifetime, 500, nullptr, nullptr);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_TRUE(base->add_inc_rowset(rows).ok());
        auto visible = request;
        visible.__set_visible_version(6);
        visible.__set_commit_tso(500);
        auto reply = round_trip(visible);
        ASSERT_TRUE(reply.__isset.observed);
        ASSERT_EQ(rows->rowset_id().to_string(), reply.rowset_id);
        std::shared_ptr<const changelog_pair::StagedWriteSource> observed;
        RowsetSharedPtr pinned;
        ASSERT_TRUE(manager->inspect_visible_staged_write(received, prepared, 456, 6, 500,
                                                          &observed, &pinned)
                            .ok());
        ASSERT_EQ(rows, pinned);
        ASSERT_TRUE(observed);
        const auto owner = *base->tablet_meta()->changelog_pair();
        ASSERT_EQ(ChangelogPairPB::PUBLISHED, owner.phase());
        const TxnManager::InstalledSource source {owner, *observed};
        std::unique_ptr<TxnManager::PendingChangelogEvents> draft;
        auto build = [&](const TxnManager::InstalledSource* expected) {
            return manager->build_staged_changelog_events(received, prepared, 456, 6, 500, &draft,
                                                          nullptr, expected);
        };
        EXPECT_FALSE(build(nullptr).ok());
        auto other = owner;
        other.mutable_activation()->set_start_tso(499);
        const TxnManager::InstalledSource wrong {other, *observed};
        EXPECT_FALSE(build(&wrong).ok());
        EXPECT_FALSE(draft);
        status = build(&source);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_TRUE(draft);
        ASSERT_NO_FATAL_FAILURE(verify_private_events(*draft, staged, empty_bucket));
        const auto id = draft->events->rowset_id();
        EXPECT_TRUE(engine.pending_local_rowsets().contains(id));
        EXPECT_FALSE(build(nullptr).ok());
        EXPECT_FALSE(build(&wrong).ok());
        {
            std::unique_lock lock(base->get_header_lock());
            base->save_meta();
        }
        ASSERT_TRUE(
                RowsetMetaManager::remove(dir->get_meta(), base->tablet_uid(), rows->rowset_id())
                        .ok());
        EXPECT_EQ(reply, round_trip(visible));
        ASSERT_TRUE(build(&source).ok());
        ASSERT_EQ(id, draft->events->rowset_id());
        draft.reset();
        EXPECT_FALSE(engine.pending_local_rowsets().contains(id));
        EXPECT_EQ(500, rows->rowset_meta()->commit_tso().start_tso());
        EXPECT_EQ(102, base->tablet_meta()->changelog_tablet_id());
        {
            std::shared_lock lock(staged->get_header_lock());
            EXPECT_FALSE(staged->get_rowset_by_version(Version(6, 6)));
        }
        PStagedEventReceipt receipt;
        auto install = [&](const TxnManager::InstalledSource& expected) {
            return manager->install_published_changelog_events(received, prepared, 456, 6, 500,
                                                               expected, &receipt);
        };
        // Drive the normal callback path too. The pre-cut private RPC and an
        // inspection alone must not authorize writes to the public companion.
        ClusterInfo cluster;
        TNetworkAddress leader;
        leader.__set_hostname("leader");
        leader.__set_port(9020);
        cluster.update_changelog_route(leader, 31, 91, 5001);
        TChangelogDeriveRequest command;
        command.__set_source(reply);
        command.__set_prefix_version(5);
        command.__set_lower_bound(500);
        command.__set_event_tso(500);
        command.__set_dispatch(evidence_dispatch(visible, 7));
        auto projected = activation_reply(record);
        projected.__set_mapping(visible.plan.mapping);
        projected.__set_committed(5);
        projected.__set_continuous_through(5);
        projected.__isset.last_event_tso = false;
        auto rpc = [&](const TChangelogDeriveRequest& attempt,
                       const TChangelogReplicaActivation* proof) {
            return changelog_pair::derive_evidence(
                    engine, &cluster, attempt,
                    [&](const auto& address, const auto& ask, auto& grant) {
                        EXPECT_EQ(leader, address);
                        EXPECT_EQ(attempt.dispatch, ask);
                        grant.__set_derivation(attempt);
                        if (proof) {
                            grant.__set_installed(*proof);
                        }
                        return Status::OK();
                    });
        };
        auto reject = [&](auto change) {
            auto altered = projected;
            change(altered);
            auto denied = rpc(command, &altered);
            EXPECT_NE(TStatusCode::OK, denied.status.status_code);
            EXPECT_FALSE(denied.__isset.event_rowset_id);
        };
        EXPECT_NE(TStatusCode::OK, rpc(command, nullptr).status.status_code);
        reject([](auto& p) { p.process_epoch++; });
        reject([](auto& p) { p.leader_epoch++; });
        reject([](auto& p) { p.__isset.mapping = false; });
        reject([](auto& p) { p.activation_version++; });
        reject([](auto& p) { p.companion_replica_id++; });
        reject([](auto& p) { p.__set_last_event_tso(499); });
        reject([](auto& p) { p.base_schema_hash++; });
        auto stale = command;
        stale.source.companion_uid.lo++;
        EXPECT_NE(TStatusCode::OK, rpc(stale, &projected).status.status_code);
        stale = command;
        stale.event_tso++;
        EXPECT_NE(TStatusCode::OK, rpc(stale, &projected).status.status_code);
        EXPECT_FALSE(install(wrong).ok());
        EXPECT_FALSE(receipt.has_event_rowset_id());
        auto* sync = SyncPoint::get_instance();
        const auto enabled = sync->get_enable();
        Defer restore([&] {
            if (!enabled) {
                sync->disable_processing();
            }
        });
        sync->enable_processing();
        {
            bool reached = false;
            SyncPoint::CallbackGuard guard;
            sync->set_call_back(
                    "TxnManager::late:after_save",
                    [&](auto&& args) {
                        reached = true;
                        // A missing response leaves the original rowset and the
                        // publish locks alone. The event is only on disk so far.
                        std::unique_lock primary(base->get_rowset_update_lock(), std::try_to_lock);
                        std::unique_lock secondary(staged->get_rowset_update_lock(),
                                                   std::try_to_lock);
                        EXPECT_TRUE(primary.owns_lock());
                        EXPECT_TRUE(secondary.owns_lock());
                        *try_any_cast_ret<Status>(args) = {Status::IOError("lost late reply"),
                                                           true};
                    },
                    &guard);
            auto interrupted = rpc(command, &projected);
            ASSERT_TRUE(reached);
            ASSERT_NE(TStatusCode::OK, interrupted.status.status_code);
            EXPECT_FALSE(interrupted.__isset.event_rowset_id);
            EXPECT_FALSE(receipt.has_event_rowset_id());
        }
        {
            std::shared_lock lock(staged->get_header_lock());
            EXPECT_FALSE(staged->get_rowset_by_version(Version(6, 6)));
        }
        {
            SyncPoint::CallbackGuard guard;
            sync->set_call_back(
                    "TxnManager::late:before_save",
                    [&](auto&& args) {
                        ADD_FAILURE() << "Retry must not build or store a second event";
                        *try_any_cast_ret<Status>(args) = {Status::IOError("duplicate"), true};
                    },
                    &guard);
            command.__set_dispatch(evidence_dispatch(visible, 8));
            auto restored = rpc(command, &projected);
            ASSERT_EQ(TStatusCode::OK, restored.status.status_code);
            ASSERT_TRUE(restored.__isset.observed);
            EXPECT_FALSE(restored.observed.__isset.dispatch);
            EXPECT_EQ(command.source, restored.observed.source);
            auto recovered = install(source);
            ASSERT_TRUE(recovered.ok()) << recovered;
            ASSERT_TRUE(receipt.has_event_rowset_id());
            EXPECT_EQ(500, receipt.event_tso());
            EXPECT_EQ(6, receipt.version());
            EXPECT_EQ(rows->rowset_id().to_string(), receipt.source().rowset_id());
            EXPECT_EQ(rows->num_rows(), receipt.event_rows());
            EXPECT_EQ(owner.SerializeAsString(), receipt.pair().SerializeAsString());
            EXPECT_EQ(receipt.event_rowset_id(), restored.event_rowset_id);
            EXPECT_EQ(receipt.event_rows(), restored.event_rows);
            const auto first = receipt.SerializeAsString();
            RowsetSharedPtr attached;
            {
                std::unique_lock lock(staged->get_header_lock());
                attached = staged->get_rowset_by_version(Version(6, 6));
                ASSERT_TRUE(attached);
                EXPECT_EQ(receipt.event_rowset_id(), attached->rowset_id().to_string());
                staged->save_meta();
            }
            ASSERT_TRUE(RowsetMetaManager::remove(dir->get_meta(), staged->tablet_uid(),
                                                  attached->rowset_id())
                                .ok());
            auto folded = install(source);
            ASSERT_TRUE(folded.ok()) << folded;
            EXPECT_EQ(first, receipt.SerializeAsString());
            std::shared_lock lock(base->get_header_lock());
            EXPECT_EQ(rows, base->get_rowset_by_version(Version(6, 6)));
        }
        return;
    }
    auto check_manifest = [&](const TChangelogInspectRequest& read) {
        const auto original = rows->rowset_meta()->get_rowset_pb();
        auto save = [&](const RowsetMetaPB& pb) {
            return RowsetMetaManager::save(dir->get_meta(), base->tablet_uid(),
                                           rows->rowset_id(), pb);
        };
        auto reject = [&](const char* change, auto corrupt) {
            SCOPED_TRACE(change);
            auto bad = original;
            corrupt(bad);
            ASSERT_TRUE(save(bad).ok());
            auto reply = round_trip(read);
            EXPECT_NE(TStatusCode::OK, reply.status.status_code);
            EXPECT_FALSE(reply.__isset.observed);
        };
        if (empty_bucket) {
            check_empty_manifest(original);
            reject_missing_empty_fields(reject);
            reject("set_empty", [](auto& pb) { pb.set_empty(false); });
            reject("set_num_rows", [](auto& pb) { pb.set_num_rows(1); });
            reject("set_num_segments", [](auto& pb) { pb.set_num_segments(1); });
            reject("set_data_disk_size", [](auto& pb) { pb.set_data_disk_size(1); });
            reject("add_segment_ids", [](auto& pb) { pb.add_segment_ids(0); });
            reject("add_num_segment_rows", [](auto& pb) { pb.add_num_segment_rows(1); });
            reject("add_segments_file_size", [](auto& pb) { pb.add_segments_file_size(1); });
        } else {
            // A real nonempty rowset cannot acquire an empty proof by flipping one flag.
            reject("set_empty", [](auto& pb) { pb.set_empty(true); });
        }
        ASSERT_TRUE(save(original).ok());
        EXPECT_EQ(TStatusCode::OK, round_trip(read).status.status_code);
    };
    auto result = round_trip(request);
    ASSERT_TRUE(result.__isset.status);
    ASSERT_EQ(TStatusCode::OK, result.status.status_code) << result.status;
    EXPECT_EQ(request, result.observed);
    EXPECT_EQ(rows->rowset_id().to_string(), result.rowset_id);
    EXPECT_EQ(13, result.load_id.hi);
    EXPECT_EQ(14, result.load_id.lo);
    EXPECT_EQ(result, round_trip(request));
    if (!derive || empty_bucket) {
        auto disabled = request;
        disabled.__set_verify_pending_lsns(false);
        auto rejected = round_trip(disabled);
        EXPECT_EQ(TStatusCode::INVALID_ARGUMENT, rejected.status.status_code);
        EXPECT_FALSE(rejected.__isset.observed);

        auto checked = round_trip(strict);
        if ((history && !empty_bucket) || incomplete || overlap) {
            // Ordinary flush has no LSNs. The overlap case repeats 57 in segment 1.
            EXPECT_NE(TStatusCode::OK, checked.status.status_code);
            EXPECT_FALSE(checked.__isset.observed);
        } else {
            // Either two real segments (57, 56) or an explicitly empty bucket.
            auto expected = result;
            expected.__set_observed(strict);
            ASSERT_EQ(expected, checked);
            ASSERT_NO_FATAL_FAILURE(check_manifest(strict));
            TChangelogDeriveRequest invalid;
            invalid.__set_source(checked);
            invalid.__set_prefix_version(5);
            invalid.__set_lower_bound(500);
            invalid.__set_event_tso(500);
            auto reply = install_rpc(invalid);
            EXPECT_EQ(TStatusCode::INVALID_ARGUMENT, reply.status.status_code);
            EXPECT_FALSE(reply.__isset.observed);
        }
    }
    auto wrong = request;
    wrong.__set_base_schema_hash(3334);
    EXPECT_FALSE(round_trip(wrong).__isset.observed);
    wrong = request;
    wrong.__set_backend_id(92);
    EXPECT_FALSE(round_trip(wrong).__isset.observed);
    wrong = request;
    wrong.plan.__set_write_txn_id(74);
    EXPECT_FALSE(round_trip(wrong).__isset.observed);
    wrong = request;
    wrong.plan.__set_source_period_id(6);
    EXPECT_FALSE(round_trip(wrong).__isset.observed);
    wrong = request;
    wrong.plan.mapping.entries.front().__set_current_column_unique_id(999);
    EXPECT_FALSE(round_trip(wrong).__isset.observed);
    const auto pair = *base->tablet_meta()->changelog_pair();
    std::shared_ptr<const changelog_pair::StagedWriteSource> pending;
    auto* txns = engine.txn_manager();
    ASSERT_TRUE(txns->inspect_staged_write(received, pair, 456, &pending).ok());
    ASSERT_TRUE(pending);
    std::shared_ptr<const changelog_pair::StagedWriteSource> observed;
    RowsetSharedPtr pinned;
    auto inspect = [&](int64_t tso) {
        return txns->inspect_visible_staged_write(received, pair, 456, 6, tso, &observed, &pinned);
    };
    EXPECT_FALSE(inspect(500).ok());
    TabletPublishStatistics stats;
    std::shared_ptr<TabletTxnInfo> lifetime;
    PStagedPendingPublish publish_order;
    if (history && derive) {
        TPartitionVersionInfo partition;
        partition.__set_partition_id(456);
        partition.__set_version(6);
        partition.__set_version_hash(0);
        partition.__set_commit_tso(-1);
        TStagedChangelogPublish hint;
        hint.__set_plan(plan);
        hint.__set_event_tso(500);
        hint.__set_versions({{456, 6}});
        TPublishVersionRequest wire;
        wire.__set_transaction_id(73);
        wire.__set_partition_version_infos({partition});
        EXPECT_FALSE(staged_publish_plan(wire));
        wire.__set_staged_publish(hint);
        auto parsed = staged_publish_plan(wire);
        ASSERT_TRUE(parsed);
        ASSERT_EQ(received.SerializeAsString(), parsed->SerializeAsString());

        auto reject = [&](auto change) {
            auto other = wire;
            change(other);
            EXPECT_FALSE(staged_publish_plan(other));
        };
        reject([](auto& r) { r.transaction_id = 74; });
        reject([](auto& r) { r.staged_publish.plan.__isset.source_period_id = false; });
        reject([](auto& r) { r.staged_publish.__isset.event_tso = false; });
        reject([](auto& r) { r.staged_publish.event_tso = INT64_MAX; });
        reject([](auto& r) { r.staged_publish.versions[456] = 7; });
        reject([](auto& r) { r.partition_version_infos.front().commit_tso = 500; });
        reject([](auto& r) { r.changelog_column_mappings.emplace_back(); });
        reject([&](auto& r) {
            r.partition_version_infos.push_back(partition);
            r.staged_publish.versions[457] = 6;
        });
        *publish_order.mutable_plan() = *parsed;
        publish_order.set_partition_id(partition.partition_id);
        publish_order.mutable_stamp()->set_version(partition.version);
        publish_order.mutable_stamp()->set_event_tso(hint.event_tso);
        if (deferred != nullptr) {
            wire.__set_base_tablet_ids({101});
            wire.__set_changelog_column_mappings({});
            deferred->request = wire;
            deferred->order = publish_order;
            return;
        }
    }
    ASSERT_EQ(nullptr, deferred);
    auto publish = [&] {
        return txns->publish_txn(dir->get_meta(), 456, 73, 101, base->tablet_uid(), Version(6, 6),
                                 &stats, lifetime, history ? -1 : 500, nullptr,
                                 history && derive ? &publish_order : nullptr);
    };
    if (!history && !incomplete && !overlap && (!derive || empty_bucket)) {
        // Publish after segment I/O, then fail before saving. The transaction and
        // COMMITTED disk record survive, but the live rowset is already VISIBLE.
        auto* sync = SyncPoint::get_instance();
        const bool enabled = sync->get_enable();
        Defer restore([&] {
            if (!enabled) {
                sync->disable_processing();
            }
        });
        sync->enable_processing();
        SyncPoint::CallbackGuard guard;
        bool hit = false;
        sync->set_call_back("TxnManager::inspect_staged_write:before_recheck", [&](auto&&) {
            hit = true;
            index_storage_test::ScopedDebugPoint fail(
                    "TxnManager.publish_txn.random_failed_after_save_rs_meta", {{"percent", "1"}});
            EXPECT_FALSE(publish().ok());
        }, &guard);
        auto raced = round_trip(strict);
        ASSERT_TRUE(hit);
        EXPECT_FALSE(rows->is_pending());
        EXPECT_NE(TStatusCode::OK, raced.status.status_code);
        EXPECT_FALSE(raced.__isset.observed);
        EXPECT_EQ(result, round_trip(request));
        EXPECT_FALSE(round_trip(strict).__isset.observed);
    }
    auto published = publish();
    ASSERT_TRUE(published.ok()) << published;
    if (history && derive) {
        auto reloaded = std::make_shared<RowsetMeta>();
        ASSERT_TRUE(RowsetMetaManager::get_rowset_meta(dir->get_meta(), base->tablet_uid(),
                                                       rows->rowset_id(), reloaded)
                            .ok());
        const auto saved = reloaded->get_rowset_pb();
        ASSERT_TRUE(saved.has_staged_publish());
        EXPECT_EQ(6, saved.staged_publish().version());
        EXPECT_EQ(500, saved.staged_publish().event_tso());
        EXPECT_EQ(-1, saved.commit_tso().start_tso());
        EXPECT_EQ(-1, saved.commit_tso().end_tso());
    } else {
        EXPECT_FALSE(rows->rowset_meta()->get_rowset_pb().has_staged_publish());
    }
    ASSERT_TRUE(base->add_inc_rowset(rows).ok());
    EXPECT_FALSE(round_trip(request).__isset.observed);
    auto visible = request;
    visible.__set_visible_version(6);
    EXPECT_FALSE(round_trip(visible).__isset.observed);
    visible.__set_base_only(false);
    EXPECT_FALSE(round_trip(visible).__isset.observed);
    visible.__set_base_only(true);
    EXPECT_EQ(history, round_trip(visible).__isset.observed);
    visible.__set_commit_tso(500);
    EXPECT_FALSE(round_trip(visible).__isset.observed);
    visible = request;
    visible.__set_commit_tso(500);
    EXPECT_FALSE(round_trip(visible).__isset.observed);
    visible.__set_visible_version(6);
    if (history) {
        EXPECT_FALSE(round_trip(visible).__isset.observed);
        visible = request;
        visible.__set_visible_version(6);
        visible.__set_base_only(true);
        EXPECT_FALSE(inspect(500).ok());
        EXPECT_FALSE(pinned);
    }
    std::unique_ptr<TxnManager::PendingChangelogEvents> draft;
    TxnManager::StagedCommitOrder order {73, 456, 6, 5, 500, 500};
    auto build_events = [&](int64_t tso) {
        return txns->build_staged_changelog_events(received, pair, 456, 6, tso, &draft,
                                                    history && derive ? &order : nullptr);
    };
    if (history || incomplete || overlap) {
        EXPECT_FALSE(txns->build_staged_changelog_events(received, pair, 456, 6, 500, &draft).ok());
        if (!derive) {
            EXPECT_FALSE(txns->build_staged_changelog_events(received, pair, 456, 6, 500, &draft,
                                                             &order).ok());
        }
        EXPECT_FALSE(draft);
    } else if (empty_bucket) {
        // A stamped source cannot be reinterpreted as base-only history.
        EXPECT_FALSE(txns->build_staged_changelog_events(received, pair, 456, 6, 500, &draft,
                                                         &order).ok());
        EXPECT_FALSE(draft);
    }
    if (incomplete || overlap) {
        EXPECT_FALSE(round_trip(visible).__isset.observed);
        EXPECT_FALSE(inspect(500).ok());
        EXPECT_FALSE(pinned);
        EXPECT_FALSE(observed);
        std::shared_lock lock(base->get_header_lock());
        EXPECT_EQ(rows, base->get_rowset_by_version(Version(6, 6)));
        EXPECT_EQ(incomplete ? 1 : 2, rows->num_rows());
        return;
    }
    auto published_reply = round_trip(visible);
    ASSERT_TRUE(published_reply.__isset.observed);
    EXPECT_EQ(visible, published_reply.observed);
    if (empty_bucket) {
        ASSERT_NO_FATAL_FAILURE(check_manifest(visible));
    }
    if (!derive || empty_bucket) {
        auto invalid = visible;
        invalid.__set_verify_pending_lsns(true);
        auto rejected = round_trip(invalid);
        EXPECT_EQ(TStatusCode::INVALID_ARGUMENT, rejected.status.status_code);
        EXPECT_FALSE(rejected.__isset.observed);
    }
    EXPECT_EQ(result.rowset_id, published_reply.rowset_id);
    EXPECT_EQ(result.load_id, published_reply.load_id);
    auto verify_source = [&]() {
        return history ? txns->inspect_base_only_write(received, pair, 456, 6, &observed)
                       : inspect(500);
    };
    auto before_checkpoint = verify_source();
    ASSERT_TRUE(before_checkpoint.ok()) << before_checkpoint;
    ASSERT_TRUE(observed);
    EXPECT_EQ(*pending, *observed);
    EXPECT_EQ(history ? RowsetSharedPtr {} : rows, pinned);
    EXPECT_FALSE(inspect(501).ok());
    EXPECT_FALSE(observed);
    EXPECT_FALSE(pinned);
    {
        std::unique_lock lock(base->get_header_lock());
        base->save_meta();
    }
    ASSERT_TRUE(RowsetMetaManager::remove(dir->get_meta(), base->tablet_uid(), rows->rowset_id()).ok());
    EXPECT_EQ(published_reply, round_trip(visible));
    if (derive) {
        ASSERT_FALSE(build_events(501).ok());
        ASSERT_FALSE(draft);
        if (history) {
            order.prefix = 6;
            EXPECT_FALSE(build_events(500).ok());
            order.prefix = 5;
            order.lower_bound = 501;
            EXPECT_FALSE(build_events(500).ok());
            order.lower_bound = 500;
            order.txn_id = 74;
            EXPECT_FALSE(build_events(500).ok());
            order.txn_id = 73;
            ASSERT_FALSE(draft);
        }
        auto st = build_events(500);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_TRUE(draft);
        ASSERT_NO_FATAL_FAILURE(verify_private_events(*draft, staged, empty_bucket));
        if (history) {
            EXPECT_EQ(-1, rows->rowset_meta()->commit_tso().start_tso());
            EXPECT_EQ(500, draft->lower_bound);
            EXPECT_EQ(5, draft->prefix);
            order.lower_bound = 499;
            EXPECT_FALSE(build_events(500).ok());
            order.lower_bound = 500;
            EXPECT_FALSE(txns->build_staged_changelog_events(received, pair, 456, 6, 500, &draft).ok());
        }
        auto id = draft->events->rowset_id();
        EXPECT_TRUE(engine.pending_local_rowsets().contains(id));
        EXPECT_FALSE(build_events(501).ok());
        auto changed = received;
        changed.set_write_txn_id(74);
        EXPECT_FALSE(txns->build_staged_changelog_events(changed, pair, 456, 6, 500, &draft).ok());
        ASSERT_TRUE(build_events(500).ok());
        EXPECT_EQ(id, draft->events->rowset_id());
        {
            std::shared_lock lock(base->get_header_lock());
            ASSERT_EQ(rows, base->get_rowset_by_version(Version(6, 6)));
        }
        draft.reset();
        EXPECT_FALSE(engine.pending_local_rowsets().contains(id));
    }
    auto checkpoint = verify_source();
    ASSERT_TRUE(checkpoint.ok()) << checkpoint;
    ASSERT_TRUE(observed);
    EXPECT_EQ(*pending, *observed);
    EXPECT_EQ(history ? RowsetSharedPtr {} : rows, pinned);
    EXPECT_EQ(0, base->tablet_meta()->changelog_tablet_id());
    if (ready) {
        // Leave the real published source and empty companion for the dispatch tests.
        *ready = published_reply;
        return;
    }
    if (install) {
        TChangelogDeriveRequest command;
        command.__set_source(published_reply);
        command.__set_prefix_version(5);
        command.__set_lower_bound(500);
        command.__set_event_tso(500);
        auto stale = command;
        if (empty_bucket) {
            auto reject_order = [&](auto omit) {
                auto missing_order = command;
                omit(missing_order.__isset);
                auto denied = install_rpc(missing_order);
                EXPECT_NE(TStatusCode::OK, denied.status.status_code);
                EXPECT_FALSE(denied.__isset.observed);
                EXPECT_FALSE(denied.__isset.event_rowset_id);
                EXPECT_FALSE(denied.__isset.event_rows);
            };
            reject_order([](auto& fields) { fields.prefix_version = false; });
            reject_order([](auto& fields) { fields.lower_bound = false; });
            reject_order([](auto& fields) { fields.event_tso = false; });
        }
        stale.source.observed.__set_verify_pending_lsns(true);
        EXPECT_FALSE(install_rpc(stale).__isset.observed);
        stale = command;
        ++stale.source.base_uid.lo;
        EXPECT_FALSE(install_rpc(stale).__isset.observed);
        stale = command;
        stale.__set_prefix_version(6);
        EXPECT_FALSE(install_rpc(stale).__isset.observed);
        auto* sync = SyncPoint::get_instance();
        const bool enabled = sync->get_enable();
        Defer restore([&] {
            if (!enabled) {
                sync->disable_processing();
            }
        });
        sync->enable_processing();
        auto fail = [&](const std::string& point) {
            SyncPoint::CallbackGuard guard;
            bool hit = false;
            sync->set_call_back(point, [&](auto&& args) {
                hit = true;
                *try_any_cast_ret<Status>(args) = {Status::IOError("private save"), true};
            }, &guard);
            auto response = install_rpc(command);
            EXPECT_TRUE(hit);
            EXPECT_NE(TStatusCode::OK, response.status.status_code);
            EXPECT_FALSE(response.__isset.observed);
            EXPECT_FALSE(response.__isset.event_rowset_id);
        };
        auto disk_receipt = [&](PStagedEventReceipt* receipt, int count) {
            auto meta = std::make_shared<TabletMeta>();
            ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 102, 4444, meta).ok());
            TabletMetaPB disk;
            meta->to_meta_pb(&disk, false);
            ASSERT_EQ(1 + count, disk.rs_metas_size());
            int found = 0;
            for (const auto& stored : disk.rs_metas()) {
                if (stored.has_staged_event()) {
                    ++found;
                    EXPECT_TRUE(changelog_pair::owns_private_event(stored, pair, disk.tablet_uid(),
                                                                  disk.table_id(), disk.partition_id()));
                    *receipt = stored.staged_event();
                    if (empty_bucket) {
                        check_empty_manifest(stored);
                        ASSERT_TRUE(receipt->has_event_rows());
                        EXPECT_EQ(0, receipt->event_rows());
                        EXPECT_EQ(6, receipt->version());
                        EXPECT_EQ(5, receipt->prefix_version());
                        EXPECT_EQ(500, receipt->lower_bound());
                        EXPECT_EQ(stored.rowset_id_v2(), receipt->event_rowset_id());
                        EXPECT_NE(published_reply.rowset_id, receipt->event_rowset_id());
                    }
                }
            }
            ASSERT_EQ(count, found);
        };
        PStagedEventReceipt receipt;
        ASSERT_NO_FATAL_FAILURE(fail("TxnManager::derive:before_save"));
        ASSERT_NO_FATAL_FAILURE(disk_receipt(&receipt, 0));
        EXPECT_EQ(Version(0, 5), staged->max_version());
        ASSERT_NO_FATAL_FAILURE(fail("OlapMeta::put:before_sync_header"));
        ASSERT_NO_FATAL_FAILURE(disk_receipt(&receipt, 0));
        EXPECT_EQ(Version(0, 5), staged->max_version());
        TChangelogDeriveResult first;
        if (empty_bucket && !lost) {
            // Exercise the first install's readback as well as the receipt retry.
            first = install_rpc(command);
            ASSERT_EQ(TStatusCode::OK, first.status.status_code);
            ASSERT_TRUE(first.__isset.observed);
            ASSERT_TRUE(first.__isset.event_rows);
            EXPECT_EQ(0, first.event_rows);
        } else {
            ASSERT_NO_FATAL_FAILURE(fail("TxnManager::derive:after_save"));
        }
        ASSERT_NO_FATAL_FAILURE(disk_receipt(&receipt, 1));
        EXPECT_EQ(Version(6, 6), staged->max_version());
        EXPECT_EQ(500, receipt.event_tso());
        EXPECT_EQ(empty_bucket ? 0 : 2, receipt.event_rows());
        EXPECT_EQ(published_reply.rowset_id, receipt.source().rowset_id());
        if (lost) {
            // Return only wire values. Release all references to the old engine
            // before reopening the directory and reconstructing the pair.
            lost->__set_observed(command);
            lost->__set_event_rowset_id(receipt.event_rowset_id());
            lost->__set_event_rows(receipt.event_rows());
            return;
        }
        auto replay = install_rpc(command);
        ASSERT_EQ(TStatusCode::OK, replay.status.status_code);
        EXPECT_EQ(command, replay.observed);
        EXPECT_EQ(receipt.event_rowset_id(), replay.event_rowset_id);
        EXPECT_EQ(empty_bucket ? 0 : 2, replay.event_rows);
        if (empty_bucket) {
            ASSERT_TRUE(replay.__isset.event_rows);
            ASSERT_TRUE(replay.__isset.event_rowset_id);
            ASSERT_FALSE(replay.event_rowset_id.empty());
            EXPECT_EQ(first, replay);
            History empty;
            empty.rowset_id.init(replay.event_rowset_id);
            ASSERT_NO_FATAL_FAILURE(check_history(staged, Version(6, 6), empty));
            auto retry = [&] { return install_rpc(command); };
            ASSERT_NO_FATAL_FAILURE(check_empty_retry(base, published_reply.rowset_id, false,
                                                      retry));
            ASSERT_NO_FATAL_FAILURE(check_empty_retry(staged, replay.event_rowset_id, true,
                                                      retry));
            EXPECT_EQ(replay, retry());
        }
        stale = command;
        stale.__set_event_tso(501);
        EXPECT_FALSE(install_rpc(stale).__isset.observed);
        EXPECT_TRUE(mgr->switch_changelog_pair(catch_up(5)).ok());
        EXPECT_FALSE(mgr->switch_changelog_pair(catch_up(6)).ok());
        auto publish = op;
        publish.__set_action(TChangelogPairAction::PUBLISH);
        EXPECT_FALSE(mgr->switch_changelog_pair(publish).ok());
        EXPECT_EQ(replay, install_rpc(command));
        ASSERT_NO_FATAL_FAILURE(disk_receipt(&receipt, 1));
        EXPECT_EQ(replay.event_rowset_id, receipt.event_rowset_id());
        EXPECT_EQ(-1, rows->rowset_meta()->commit_tso().start_tso());
        EXPECT_EQ(0, base->tablet_meta()->changelog_tablet_id());
        if (leave_private) {
            return;
        }
    }
    ASSERT_TRUE(cancel(op).ok());
    if (derive) {
        EXPECT_FALSE(build_events(500).ok());
        EXPECT_FALSE(draft);
    }
    EXPECT_FALSE(verify_source().ok());
    EXPECT_FALSE(round_trip(visible).__isset.observed);
    EXPECT_FALSE(pinned);
    EXPECT_FALSE(observed);
    EXPECT_FALSE(round_trip(request).__isset.observed);
    EXPECT_EQ(0, base->tablet_meta()->changelog_tablet_id());
}

static TChangelogReplicaLookup evidence_dispatch(const TChangelogInspectRequest& source,
                                                 int64_t serial) {
    TUniqueId id;
    id.__set_hi(41);
    id.__set_lo(serial);
    TChangelogReplicaLookup ask;
    ask.__set_dispatch_id(id);
    ask.__set_leader_epoch(31);
    ask.__set_backend_id(source.backend_id);
    ask.__set_process_epoch(5001);
    ask.__set_base_replica_id(source.base_replica_id);
    ask.__set_path_hash(source.path_hash);
    return ask;
}

TEST_F(ChangelogPairManagerTest, EvidenceDispatchRejectsWrongWireActionAndRouteBeforeInstall) {
    TChangelogInspectResult source;
    ASSERT_NO_FATAL_FAILURE(check_published_source(true, false, false, true, false, false, nullptr,
                                                   &source));
    auto& engine = ExecEnv::GetInstance()->storage_engine().to_local();
    const auto old = BackendOptions::get_backend_id();
    Defer restore([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    TNetworkAddress master;
    master.__set_hostname("leader");
    master.__set_port(9020);
    ClusterInfo cluster;
    cluster.update_changelog_route(master, 31, 91, 5001);
    TChangelogDeriveRequest wire;
    wire.__set_source(source);
    wire.__set_prefix_version(5);
    wire.__set_lower_bound(500);
    wire.__set_event_tso(500);
    wire.__set_dispatch(evidence_dispatch(source.observed, 1));
    int calls = 0;
    auto reject = [&](const TChangelogDeriveRequest& request, TChangelogEvidenceGrant grant,
                      bool change_route = false, bool lost = false) {
        auto result = changelog_pair::derive_evidence(
                engine, &cluster, request, [&](const auto& dest, const auto& ask, auto& answer) {
                    ++calls;
                    EXPECT_EQ(master, dest);
                    EXPECT_EQ(request.dispatch, ask);
                    answer = grant;
                    if (change_route) {
                        cluster.update_changelog_route(master, 32, 91, 5001);
                    }
                    return lost ? Status::RpcError("lost grant") : Status::OK();
                });
        EXPECT_EQ(TStatusCode::THRIFT_RPC_ERROR, result.status.status_code);
        EXPECT_FALSE(result.__isset.observed);
        EXPECT_FALSE(result.__isset.event_rowset_id);
        EXPECT_EQ(Version(0, 5), mgr->get_tablet(102)->max_version());
    };
    TChangelogEvidenceGrant exact;
    exact.__set_derivation(wire);
    auto invalid = [&](auto change) {
        auto req = wire;
        change(req);
        TChangelogEvidenceGrant matching;
        matching.__set_derivation(req);
        reject(req, matching);
    };
    invalid([](auto& r) { r.__isset.dispatch = false; });
    invalid([](auto& r) { r.dispatch.process_epoch++; });
    invalid([](auto& r) { r.dispatch.backend_id++; });
    invalid([](auto& r) { r.dispatch.base_replica_id++; });
    invalid([](auto& r) { r.dispatch.path_hash ^= 1; });
    invalid([](auto& r) { r.source.observed.__set_dispatch(r.dispatch); });
    EXPECT_EQ(0, calls);
    auto changed = exact;
    changed.derivation.source.load_id.lo++;
    reject(wire, changed);
    changed = exact;
    changed.derivation.event_tso++;
    reject(wire, changed);
    changed = exact;
    changed.derivation.dispatch.dispatch_id.lo++;
    reject(wire, changed);
    changed = exact;
    changed.__set_inspection(source.observed);
    reject(wire, changed);
    changed.__isset.derivation = false;
    reject(wire, changed);
    reject(wire, TChangelogEvidenceGrant());
    reject(wire, exact, false, true);
    reject(wire, exact, true);
    reject(wire, exact); // stale term is now rejected without a callback
    EXPECT_EQ(8, calls);
    auto disk = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 102, 4444, disk).ok());
    TabletMetaPB header;
    disk->to_meta_pb(&header, false);
    ASSERT_EQ(1, header.rs_metas_size());
    EXPECT_FALSE(header.rs_metas(0).has_staged_event());
}

TEST_F(ChangelogPairManagerTest, EvidenceDispatchReturnsOriginalObservationAndPrivateReceipt) {
    TChangelogInspectResult source;
    ASSERT_NO_FATAL_FAILURE(check_published_source(true, false, false, true, false, false, nullptr,
                                                   &source));
    auto& engine = ExecEnv::GetInstance()->storage_engine().to_local();
    const auto old = BackendOptions::get_backend_id();
    Defer restore([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    TNetworkAddress master;
    master.__set_hostname("leader");
    master.__set_port(9020);
    ClusterInfo cluster;
    cluster.update_changelog_route(master, 31, 91, 5001);
    auto read = source.observed;
    read.__set_dispatch(evidence_dispatch(read, 1));
    int calls = 0;
    TChangelogEvidenceGrant grant;
    auto fetch = [&](const auto& dest, const auto& ask, auto& answer) {
        EXPECT_EQ(master, dest);
        EXPECT_EQ(++calls, ask.dispatch_id.lo);
        answer = grant;
        return Status::OK();
    };
    grant.__set_inspection(read);
    grant.inspection.plan.mapping.entries.front().current_column_unique_id++;
    auto denied = changelog_pair::inspect_evidence(engine, &cluster, read, fetch);
    EXPECT_EQ(TStatusCode::THRIFT_RPC_ERROR, denied.status.status_code);
    EXPECT_FALSE(denied.__isset.observed);
    read.__set_dispatch(evidence_dispatch(read, 2));
    grant.__set_inspection(read);
    auto observed = changelog_pair::inspect_evidence(engine, &cluster, read, fetch);
    ASSERT_EQ(source, observed);
    EXPECT_FALSE(observed.observed.__isset.dispatch);
    EXPECT_TRUE(read.__isset.dispatch);

    TChangelogDeriveRequest command;
    command.__set_source(observed);
    command.__set_prefix_version(5);
    command.__set_lower_bound(500);
    command.__set_event_tso(500);
    auto write = command;
    write.__set_dispatch(evidence_dispatch(read, 3));
    grant = TChangelogEvidenceGrant();
    grant.__set_derivation(write);
    auto result = changelog_pair::derive_evidence(engine, &cluster, write, fetch);
    ASSERT_EQ(TStatusCode::OK, result.status.status_code) << result.status;
    ASSERT_TRUE(result.__isset.observed);
    EXPECT_EQ(command, result.observed);
    EXPECT_FALSE(result.observed.__isset.dispatch);
    EXPECT_FALSE(result.observed.source.observed.__isset.dispatch);
    EXPECT_TRUE(write.__isset.dispatch);
    EXPECT_EQ(2, result.event_rows);
    EXPECT_FALSE(result.event_rowset_id.empty());
    EXPECT_EQ(Version(6, 6), mgr->get_tablet(102)->max_version());
    EXPECT_EQ(3, calls);
}

TEST_F(ChangelogPairManagerTest, ReinspectAndRetryLostEventAfterCompactionAndRestart) {
    TChangelogDeriveResult lost;
    ASSERT_NO_FATAL_FAILURE(reopen_compacted_install(&lost));
    auto& engine = ExecEnv::GetInstance()->storage_engine().to_local();
    const auto old = BackendOptions::get_backend_id();
    Defer restore([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    TNetworkAddress master;
    master.__set_hostname("leader");
    master.__set_port(9020);
    ClusterInfo cluster;
    cluster.update_changelog_route(master, 31, 91, 5001);
    int calls = 0;
    TChangelogEvidenceGrant grant;
    auto fetch = [&](const auto& dest, const auto& ask, auto& answer) {
        EXPECT_EQ(master, dest);
        EXPECT_EQ(++calls, ask.dispatch_id.lo);
        answer = grant;
        return Status::OK();
    };
    auto inspect = [&](TChangelogInspectRequest read) {
        read.__set_dispatch(evidence_dispatch(read, calls + 1));
        grant = TChangelogEvidenceGrant();
        grant.__set_inspection(read);
        return changelog_pair::inspect_evidence(engine, &cluster, read, fetch);
    };
    auto retry = [&](TChangelogDeriveRequest write) {
        write.__set_dispatch(evidence_dispatch(write.source.observed, calls + 1));
        grant = TChangelogEvidenceGrant();
        grant.__set_derivation(write);
        return changelog_pair::derive_evidence(engine, &cluster, write, fetch);
    };
    auto read = lost.observed.source.observed;
    auto owner = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 101, 3333, owner).ok());
    TabletMetaPB checkpoint;
    owner->to_meta_pb(&checkpoint, false);
    ASSERT_EQ(1, checkpoint.rs_metas_size());
    auto stale = checkpoint;
    stale.mutable_rs_metas(0)->set_rowset_id_v2(lost.observed.source.rowset_id);
    ASSERT_TRUE(TabletMetaManager::save(dir.get(), 101, 3333, stale.SerializeAsString()).ok());
    EXPECT_FALSE(inspect(read).__isset.observed);
    EXPECT_FALSE(retry(lost.observed).__isset.event_rowset_id);
    auto overlap = checkpoint;
    *overlap.add_rs_metas() = checkpoint.rs_metas(0);
    ASSERT_TRUE(TabletMetaManager::save(dir.get(), 101, 3333, overlap.SerializeAsString()).ok());
    EXPECT_FALSE(inspect(read).__isset.observed);
    ASSERT_TRUE(TabletMetaManager::save(dir.get(), 101, 3333, owner).ok());
    auto different = read;
    ++different.plan.write_txn_id;
    EXPECT_FALSE(inspect(different).__isset.observed);
    different = read;
    ++different.visible_version;
    EXPECT_FALSE(inspect(different).__isset.observed);
    auto bad = lost.observed;
    ++bad.event_tso;
    EXPECT_FALSE(retry(bad).__isset.event_rowset_id);
    bad = lost.observed;
    ++bad.source.load_id.lo;
    EXPECT_FALSE(retry(bad).__isset.event_rowset_id);

    for (int i = 0; i < 2; ++i) {
        auto observed = inspect(read);
        ASSERT_EQ(lost.observed.source, observed);
        auto command = lost.observed;
        command.__set_source(observed);
        auto result = retry(command);
        ASSERT_EQ(TStatusCode::OK, result.status.status_code) << result.status;
        EXPECT_EQ(lost.observed, result.observed);
        EXPECT_EQ(lost.event_rowset_id, result.event_rowset_id);
        EXPECT_EQ(lost.event_rows, result.event_rows);
        EXPECT_EQ(Version(0, 6), mgr->get_tablet(101)->max_version());
        EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
        EXPECT_EQ(2, mgr->get_tablet(102)->rowset_map().size());
    }
    ASSERT_TRUE(cancel(op).ok());
    EXPECT_FALSE(inspect(read).__isset.observed);
    EXPECT_FALSE(retry(lost.observed).__isset.event_rowset_id);
    EXPECT_EQ(13, calls);
}

TEST_F(ChangelogPairManagerTest, RejectUnavailableDiskBeforeRecordingIntent) {
    dir->set_capacity_for_test(100, 0);
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(102));
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(load(101, 3333).ok());
    EXPECT_FALSE(mgr->get_tablet(101)->tablet_meta()->changelog_pair());
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    auto companion = mgr->get_tablet(102);
    ASSERT_NE(nullptr, companion);
    companion->set_bad(true);
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    op.__set_action(Action::PUBLISH);
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    companion->set_bad(false);
    dir->set_capacity_for_test(100, 0);
    op.__set_action(Action::PREPARE);
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    op.__set_action(Action::PUBLISH);
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
    op.__set_action(Action::CANCEL);
    EXPECT_TRUE(mgr->switch_changelog_pair(op).ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(102));
}

TEST_F(ChangelogPairManagerTest, CancelPartialPrepareOnFullDiskAndReloadBothPartitions) {
    PartialPrepare job;
    ASSERT_NO_FATAL_FAILURE(prepare_first(&job));
    second_dir->set_capacity_for_test(100, 0);
    auto failure = mgr->switch_changelog_pair(job.other);
    ASSERT_TRUE(failure.is<ErrorCode::ABORTED>()) << failure;
    EXPECT_NE(std::string::npos, failure.to_string().find("disk full")) << failure;
    EXPECT_EQ(nullptr, mgr->get_tablet(104));
    EXPECT_FALSE(mgr->get_tablet(103)->tablet_meta()->changelog_pair());

    // Even the full destination must fence a delayed PREPARE.
    ASSERT_TRUE(cancel(op).ok());
    ASSERT_TRUE(cancel(job.other).ok());
    ASSERT_NO_FATAL_FAILURE(check_cleanup_after_restart(job));
}

TEST_F(ChangelogPairManagerTest, MovedPreparedDiskRejectsGenericDropUntilOriginalPathReturns) {
    PartialPrepare job;
    ASSERT_NO_FATAL_FAILURE(prepare_first(&job));
    ASSERT_TRUE(mgr->switch_changelog_pair(job.other).ok());
    ASSERT_NE(nullptr, mgr->get_tablet(104));
    const auto uid = mgr->get_tablet(104)->tablet_uid();
    const auto base_uid = job.second.uid.to_proto();
    const auto key = fmt::format("changelog_prepare_v1_103_{}_{}", base_uid.hi(), base_uid.lo());
    constexpr auto cf = ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX;
    std::string receipt;
    ASSERT_TRUE(second_dir->get_meta()->get(cf, key, &receipt).ok());
    ASSERT_TRUE(relocate_second_dir("second", "moved").ok());
    ASSERT_NE(job.other.path_hash, static_cast<int64_t>(second_dir->path_hash()));
    ASSERT_NE(nullptr, mgr->get_tablet(104));
    ASSERT_NE(nullptr, mgr->get_tablet(103));
    EXPECT_EQ(job.second.uid, mgr->get_tablet(103)->tablet_uid());
    EXPECT_FALSE(mgr->get_tablet(103)->tablet_meta()->changelog_pair());
    std::string bytes;
    ASSERT_TRUE(second_dir->get_meta()->get(cf, key, &bytes).ok());
    EXPECT_EQ(receipt, bytes);
    std::optional<ChangelogPreparationPB> pending;
    auto read = TabletMetaManager::read_preparation(second_dir.get(), 103, base_uid, &pending);
    EXPECT_FALSE(read.ok());
    EXPECT_FALSE(pending);
    auto relabelled = job.other;
    relabelled.__set_path_hash(static_cast<int64_t>(second_dir->path_hash()));
    EXPECT_FALSE(mgr->switch_changelog_pair(relabelled).ok());
    EXPECT_FALSE(cancel(relabelled).ok());
    ASSERT_FALSE(cancel(job.other).ok());
    EXPECT_FALSE(mgr->drop_tablet(104, 204, false).ok());
    EXPECT_FALSE(mgr->drop_tablet(104, 0, true).ok());
    ASSERT_NE(nullptr, mgr->get_tablet(104));
    EXPECT_EQ(uid, mgr->get_tablet(104)->tablet_uid());
    ASSERT_TRUE(cancel(op).ok());
    ASSERT_TRUE(relocate_second_dir("moved", "second").ok());
    ASSERT_NE(nullptr, mgr->get_tablet(103));
    const auto& restored = mgr->get_tablet(103)->tablet_meta()->changelog_pair();
    ASSERT_TRUE(restored);
    EXPECT_EQ(ChangelogPairPB::PREPARED, restored->phase());
    EXPECT_EQ(job.other.path_hash, restored->path_hash());
    EXPECT_EQ(job.other.job_id, restored->job_id());
    EXPECT_TRUE(second_dir->get_meta()->get(cf, key, &bytes).is<ErrorCode::META_KEY_NOT_FOUND>());
    ASSERT_NE(nullptr, mgr->get_tablet(104));
    EXPECT_EQ(uid, mgr->get_tablet(104)->tablet_uid());
    ASSERT_TRUE(cancel(job.other).ok());
    ASSERT_TRUE(cancel(job.other).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(job.other).ok());
    ASSERT_NE(nullptr, mgr->get_tablet(103));
    ASSERT_NO_FATAL_FAILURE(check_base_identity(mgr->get_tablet(103), job.other, job.second));
    EXPECT_EQ(nullptr, mgr->get_tablet(104));
}

TEST_F(ChangelogPairManagerTest, MovedDiskKeepsUncheckpointedCancellationUntilOriginalPathReturns) {
    ASSERT_TRUE(open_second_dir().ok());
    TChangelogPairRequest request;
    ASSERT_TRUE(create_base(second_dir.get(), 457, 103, 203, 9, &request).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(request).ok());
    ASSERT_TRUE(cancel(request).ok());
    ASSERT_TRUE(relocate_second_dir("second", "moved").ok());
    ASSERT_NE(nullptr, mgr->get_tablet(103));
    EXPECT_FALSE(mgr->get_tablet(103)->tablet_meta()->changelog_pair());
    EXPECT_FALSE(cancel(request).ok());
    // A new destination must not bypass the outstanding cancellation on this base.
    auto next = request;
    next.__set_job_id(request.job_id + 1);
    next.__set_period_id(request.period_id + 1);
    next.__set_path_hash(static_cast<int64_t>(second_dir->path_hash()));
    next.companion.__set_tablet_id(105);
    next.companion.__set_replica_id(205);
    EXPECT_FALSE(mgr->switch_changelog_pair(next).ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(105));
    ASSERT_TRUE(relocate_second_dir("moved", "second").ok());
    ASSERT_NE(nullptr, mgr->get_tablet(103));
    const auto& pair = mgr->get_tablet(103)->tablet_meta()->changelog_pair();
    ASSERT_TRUE(pair);
    check_cancelled_identity(request, *pair);
    EXPECT_FALSE(mgr->switch_changelog_pair(request).ok());
    EXPECT_TRUE(cancel(request).ok());
}

TEST_F(ChangelogPairManagerTest, MovedDiskStillRejectsCorruptOrConflictingPreparation) {
    ASSERT_TRUE(open_second_dir().ok());
    TChangelogPairRequest request;
    ASSERT_TRUE(create_base(second_dir.get(), 457, 103, 203, 9, &request).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(request).ok());
    const auto uid = mgr->get_tablet(103)->tablet_uid().to_proto();
    const auto key = fmt::format("changelog_prepare_v1_103_{}_{}", uid.hi(), uid.lo());
    constexpr auto cf = ColumnFamilyIndex::META_COLUMN_FAMILY_INDEX;
    std::string receipt;
    ASSERT_TRUE(second_dir->get_meta()->get(cf, key, &receipt).ok());
    ChangelogPreparationPB wrong;
    ASSERT_TRUE(wrong.ParseFromString(receipt));
    wrong.mutable_prepared()->set_base_replica_id(999);
    ASSERT_TRUE(second_dir->get_meta()->put(cf, key, wrong.SerializeAsString(), true).ok());
    auto status = relocate_second_dir("second", "moved");
    ASSERT_TRUE(status.is<ErrorCode::ABORTED>()) << status;
    EXPECT_NE(std::string::npos,
              status.to_string().find("Conflicting changelog preparation owner"));

    // A truncated protobuf on the same moved disk must still stop cold load.
    ASSERT_TRUE(second_dir->get_meta()->put(cf, key, std::string(1, '\x80'), true).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(open_second_dir("moved").ok());
    status = second_dir->load();
    ASSERT_TRUE(status.is<ErrorCode::ABORTED>()) << status;
    EXPECT_NE(std::string::npos,
              status.to_string().find("Malformed changelog preparation receipt"));
}

TEST_F(ChangelogPairManagerTest, CancelPartialPrepareAfterOriginalPathReturns) {
    PartialPrepare job;
    ASSERT_NO_FATAL_FAILURE(prepare_first(&job));
    // Reopen the same RocksDB and segments at a different path between requests.
    ASSERT_TRUE(relocate_second_dir("second", "moved").ok());
    ASSERT_NE(job.other.path_hash, static_cast<int64_t>(second_dir->path_hash()));
    ASSERT_NE(nullptr, mgr->get_tablet(103));
    ASSERT_EQ(job.second.uid, mgr->get_tablet(103)->tablet_uid());
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    EXPECT_FALSE(mgr->switch_changelog_pair(job.other).ok());
    EXPECT_FALSE(cancel(job.other).ok());
    EXPECT_FALSE(mgr->get_tablet(103)->tablet_meta()->changelog_pair());
    EXPECT_EQ(nullptr, mgr->get_tablet(104));
    ASSERT_TRUE(cancel(op).ok());

    // Retry both original requests. The first cancellation already survived a restart.
    ASSERT_TRUE(relocate_second_dir("moved", "second").ok());
    ASSERT_TRUE(cancel(op).ok());
    ASSERT_TRUE(cancel(job.other).ok());
    ASSERT_NO_FATAL_FAILURE(check_cleanup_after_restart(job));
}

TEST_F(ChangelogPairManagerTest, PrepareNeedsVisibleStartButDoesNotWaitForLaterWrites) {
    auto base = mgr->get_tablet(101);
    auto set_state = [&](RowsetStatePB state) {
        std::unique_lock lock(base->get_header_lock());
        auto row = base->get_rowset_by_version({0, 5});
        ASSERT_TRUE(row);
        row->rowset_meta()->set_rowset_state(state);
    };
    ASSERT_NO_FATAL_FAILURE(set_state(COMMITTED));
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    EXPECT_FALSE(base->tablet_meta()->changelog_pair());
    EXPECT_EQ(nullptr, mgr->get_tablet(102));
    ASSERT_NO_FATAL_FAILURE(set_state(VISIBLE));
    // A later write may exist before earlier versions reach this replica.
    ASSERT_TRUE(advance(101, 8, COMMITTED).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    EXPECT_EQ(Version(0, 5), mgr->get_tablet(102)->max_version());
    op.__set_action(Action::PUBLISH);
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    EXPECT_EQ(0, base->tablet_meta()->changelog_tablet_id());
}

TEST_F(ChangelogPairManagerTest, RequireContinuousStartVersion) {
    ASSERT_TRUE(advance(101, 7).ok());
    op.companion.__set_version(7);
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    ASSERT_EQ(nullptr, mgr->get_tablet(102));
    ASSERT_TRUE(advance(101, 6).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
}

TEST_F(ChangelogPairManagerTest, PublishWaitsForMissingCompanionVersion) {
    ASSERT_TRUE(advance(101, 6).ok());
    ASSERT_TRUE(advance(101, 7).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    op.__set_action(Action::PUBLISH);
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(advance(102, 7).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
    ASSERT_TRUE(advance(102, 6).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    EXPECT_EQ(102, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
}

// The fixture has real base/companion storage. Substitute only the FE callback.
struct PreparationLeader {
    ClusterInfo cluster;
    TNetworkAddress master;
    TChangelogPreparationGrant grant;
    int calls = 0;

    PreparationLeader() {
        master.__set_hostname("leader");
        master.__set_port(9020);
    }

    TChangelogPairRequest dispatch(TChangelogPairRequest request, int64_t serial) {
        TUniqueId id;
        id.__set_hi(41);
        id.__set_lo(serial);
        request.__set_dispatch_id(id);
        request.__set_leader_epoch(31);
        request.__set_dispatch_db_id(7);
        request.__set_period_id(request.job_id);
        grant = TChangelogPreparationGrant();
        grant.__set_dispatch_id(id);
        grant.__set_leader_epoch(31);
        grant.__set_backend_id(91);
        grant.__set_process_epoch(5001);
        grant.__set_path_hash(request.path_hash);
        grant.__set_db_id(7);
        grant.__set_job_id(request.job_id);
        grant.__set_period_id(request.period_id);
        grant.__set_base_replica_id(request.base_replica_id);
        grant.__set_action(static_cast<int32_t>(request.action));
        grant.__set_companion(request.companion);
        if (request.__isset.catch_up_version) {
            grant.__set_catch_up_version(request.catch_up_version);
        }
        return request;
    }

    Status run(TabletManager* manager, const TChangelogPairRequest& request) {
        return changelog_pair::apply_preparation(
                *manager, &cluster, request,
                [&](const TNetworkAddress& dest, const TChangelogReplicaLookup& ask,
                    TChangelogPreparationGrant& answer) {
                    ++calls;
                    EXPECT_EQ(master, dest);
                    EXPECT_EQ(request.dispatch_id, ask.dispatch_id);
                    EXPECT_EQ(31, ask.leader_epoch);
                    EXPECT_EQ(91, ask.backend_id);
                    EXPECT_EQ(5001, ask.process_epoch);
                    EXPECT_EQ(201, ask.base_replica_id);
                    EXPECT_EQ(request.path_hash, ask.path_hash);
                    answer = grant;
                    grant = TChangelogPreparationGrant(); // the FE consumes this dispatch once
                    return Status::OK();
                });
    }
};

TEST_F(ChangelogPairManagerTest, PreparationGrantRequiresExactDispatchAndFullTemplate) {
    PreparationLeader leader;
    auto request = leader.dispatch(op, 1);
    const auto expected = leader.grant;
    auto retry = [&] {
        EXPECT_EQ(TStatusCode::THRIFT_RPC_ERROR, leader.run(mgr, request).to_thrift().status_code);
        EXPECT_FALSE(mgr->get_tablet(101)->tablet_meta()->changelog_pair());
        EXPECT_FALSE(mgr->get_tablet(102));
    };
    retry();
    leader.cluster.update_changelog_route(leader.master, 31, 91, 5001);
    request.__isset.dispatch_db_id = false;
    retry();
    request.__isset.dispatch_db_id = true;
    request.__set_action(Action::PUBLISH);
    EXPECT_FALSE(leader.run(mgr, request).ok());
    request.__set_action(Action::PREPARE);
    EXPECT_EQ(0, leader.calls);

    auto reject = [&](auto change) {
        leader.grant = expected;
        change(leader.grant);
        int before = leader.calls;
        retry();
        EXPECT_EQ(before + 1, leader.calls);
    };
    reject([](auto& g) { g.__isset.dispatch_id = false; });
    reject([](auto& g) { g.dispatch_id.lo++; });
    reject([](auto& g) { g.leader_epoch++; });
    reject([](auto& g) { g.backend_id++; });
    reject([](auto& g) { g.process_epoch++; });
    reject([](auto& g) { g.path_hash ^= 1; });
    reject([](auto& g) { g.db_id++; });
    reject([](auto& g) { g.job_id++; });
    reject([](auto& g) { g.period_id++; });
    reject([](auto& g) { g.base_replica_id++; });
    reject([](auto& g) { g.__isset.action = false; });
    reject([](auto& g) { g.action = static_cast<int32_t>(Action::CANCEL); });
    reject([](auto& g) { g.__isset.companion = false; });
    reject([](auto& g) { g.__set_catch_up_version(5); });
    reject([](auto& g) { g.companion.__set_in_restore_mode(false); });
    reject([](auto& g) { g.companion.tablet_schema.columns.front().__set_column_name("other"); });
    reject([](auto& g) { g.companion.replica_id++; });
    reject([](auto& g) { g.companion.version++; });
}

TEST_F(ChangelogPairManagerTest, PreparationGrantLostReplyAndHeartbeatChangeDoNotWrite) {
    PreparationLeader leader;
    leader.cluster.update_changelog_route(leader.master, 31, 91, 5001);
    const auto request = leader.dispatch(op, 1);
    int calls = 0;
    auto attempt = [&](bool lost) {
        return changelog_pair::apply_preparation(
                *mgr, &leader.cluster, request, [&](const auto&, const auto&, auto& answer) {
                    ++calls;
                    answer = leader.grant;
                    if (lost) {
                        return Status::InternalError("lost callback response");
                    }
                    leader.cluster.update_changelog_route(leader.master, 32, 91, 5001);
                    return Status::OK();
                });
    };
    EXPECT_EQ(TStatusCode::THRIFT_RPC_ERROR, attempt(true).to_thrift().status_code);
    EXPECT_EQ(1, calls);
    EXPECT_EQ(TStatusCode::THRIFT_RPC_ERROR, attempt(false).to_thrift().status_code);
    EXPECT_EQ(TStatusCode::THRIFT_RPC_ERROR, attempt(false).to_thrift().status_code);
    EXPECT_EQ(2, calls);
    EXPECT_FALSE(mgr->get_tablet(101)->tablet_meta()->changelog_pair());
    EXPECT_FALSE(mgr->get_tablet(102));
}

TEST_F(ChangelogPairManagerTest, PreparationGrantPreservesVersionAndCancellationFences) {
    PreparationLeader leader;
    leader.cluster.update_changelog_route(leader.master, 31, 91, 5001);
    auto prepare = leader.dispatch(op, 1);
    ASSERT_TRUE(leader.run(mgr, prepare).ok());
    ASSERT_TRUE(mgr->get_tablet(102));
    EXPECT_EQ(TStatusCode::THRIFT_RPC_ERROR, leader.run(mgr, prepare).to_thrift().status_code);
    ASSERT_TRUE(leader.run(mgr, leader.dispatch(op, 2)).ok());
    ASSERT_TRUE(leader.run(mgr, leader.dispatch(catch_up(5), 3)).ok());
    // Matching FE authorization cannot substitute for missing local base history.
    EXPECT_FALSE(leader.run(mgr, leader.dispatch(catch_up(6), 4)).ok());
    ASSERT_TRUE(advance(101, 6).ok());
    auto next = leader.dispatch(catch_up(6), 5);
    leader.grant.__set_catch_up_version(5);
    EXPECT_EQ(TStatusCode::THRIFT_RPC_ERROR, leader.run(mgr, next).to_thrift().status_code);
    next = leader.dispatch(catch_up(6), 6);
    leader.grant.__isset.catch_up_version = false;
    EXPECT_EQ(TStatusCode::THRIFT_RPC_ERROR, leader.run(mgr, next).to_thrift().status_code);
    EXPECT_EQ(Version(0, 5), mgr->get_tablet(102)->max_version());
    ASSERT_TRUE(leader.run(mgr, leader.dispatch(catch_up(6), 7)).ok());
    EXPECT_EQ(Version(6, 6), mgr->get_tablet(102)->max_version());

    auto cancel = op;
    cancel.__set_action(Action::CANCEL);
    auto wrong = leader.dispatch(cancel, 8);
    leader.grant.__set_action(static_cast<int32_t>(Action::PREPARE));
    EXPECT_EQ(TStatusCode::THRIFT_RPC_ERROR, leader.run(mgr, wrong).to_thrift().status_code);
    ASSERT_TRUE(mgr->get_tablet(102));
    ASSERT_TRUE(leader.run(mgr, leader.dispatch(cancel, 9)).ok());
    EXPECT_FALSE(mgr->get_tablet(102));
    EXPECT_FALSE(leader.run(mgr, leader.dispatch(op, 10)).ok());
    EXPECT_FALSE(mgr->get_tablet(102));
}

TEST_F(ChangelogPairManagerTest, CatchUpAtStartConfirmsEachPartitionThroughPairRpc) {
    TChangelogPairRequest other;
    ASSERT_TRUE(create_base(dir.get(), 457, 103, 203, 9, &other).ok());
    index_storage_test::ScopedDebugPoint allow("BackendService.changelog_pair.11.21");
    auto send = [](const TChangelogPairRequest& request) {
        using apache::thrift::protocol::TBinaryProtocol;
        using apache::thrift::transport::TMemoryBuffer;
        auto& engine = ExecEnv::GetInstance()->storage_engine().to_local();
        BackendServiceProcessor processor(std::make_shared<BackendService>(engine));
        auto input = std::make_shared<TBinaryProtocol>(std::make_shared<TMemoryBuffer>());
        auto output = std::make_shared<TBinaryProtocol>(std::make_shared<TMemoryBuffer>());
        BackendServiceClient client(output, input);
        client.send_switch_changelog_pair(request);
        processor.process(input, output, nullptr);
        TStatus reply;
        client.recv_switch_changelog_pair(reply);
        return reply.status_code;
    };
    auto first = catch_up(5);
    auto second = other;
    second.__set_action(Action::CATCH_UP);
    second.__set_catch_up_version(9);
    EXPECT_NE(TStatusCode::OK, send(first));
    ASSERT_EQ(TStatusCode::OK, send(op));
    ASSERT_EQ(TStatusCode::OK, send(other));
    auto snapshot = [&](int64_t id) {
        auto tablet = mgr->get_tablet(id);
        EXPECT_TRUE(tablet);
        if (!tablet) {
            return RowsetId {};
        }
        EXPECT_EQ(0, tablet->num_rows());
        std::shared_lock lock(tablet->get_header_lock());
        EXPECT_EQ(1, tablet->rowset_map().size());
        return tablet->rowset_map().empty() ? RowsetId {}
                                            : tablet->rowset_map().begin()->second->rowset_id();
    };
    const auto first_id = snapshot(102);
    const auto second_id = snapshot(104);
    EXPECT_EQ(TStatusCode::OK, send(first));
    EXPECT_EQ(TStatusCode::OK, send(second));
    auto wrong = second;
    wrong.__set_catch_up_version(5);
    EXPECT_NE(TStatusCode::OK, send(wrong));
    wrong = first;
    wrong.companion.__set_partition_id(457);
    EXPECT_NE(TStatusCode::OK, send(wrong));
    wrong = first;
    wrong.__set_path_hash(first.path_hash ^ 1);
    EXPECT_NE(TStatusCode::OK, send(wrong));
    wrong = first;
    wrong.__set_base_replica_id(203);
    EXPECT_NE(TStatusCode::OK, send(wrong));
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    EXPECT_EQ(TStatusCode::OK, send(second));
    EXPECT_EQ(TStatusCode::OK, send(first));
    EXPECT_EQ(first_id, snapshot(102));
    EXPECT_EQ(second_id, snapshot(104));
    EXPECT_EQ(Version(0, 5), mgr->get_tablet(102)->max_version());
    EXPECT_EQ(Version(0, 9), mgr->get_tablet(104)->max_version());
    EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
    EXPECT_EQ(0, mgr->get_tablet(103)->tablet_meta()->changelog_tablet_id());
    ASSERT_EQ(TStatusCode::OK, send(op));
    ASSERT_TRUE(cancel(op).ok());
    EXPECT_NE(TStatusCode::OK, send(first));
    EXPECT_EQ(TStatusCode::OK, send(second));
}

TEST_F(ChangelogPairManagerTest, CatchUpAtStartRechecksBothDurableHeadersOnEveryRetry) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    const auto request = catch_up(5);
    ASSERT_TRUE(mgr->switch_changelog_pair(request).ok());
    auto owner = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 101, 3333, owner).ok());
    ASSERT_TRUE(owner->changelog_pair());
    const auto original = *owner->changelog_pair();
    auto decision = original;
    decision.set_phase(ChangelogPairPB::CANCELLED);
    owner->set_changelog_pair(decision);
    ASSERT_TRUE(TabletMetaManager::save(dir.get(), 101, 3333, owner).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(request).ok());
    decision = original;
    decision.set_job_id(12);
    owner->set_changelog_pair(decision);
    ASSERT_TRUE(TabletMetaManager::save(dir.get(), 101, 3333, owner).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(request).ok());
    owner->set_changelog_pair(original);
    ASSERT_TRUE(TabletMetaManager::save(dir.get(), 101, 3333, owner).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(request).ok());

    auto meta = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 102, 4444, meta).ok());
    TabletMetaPB disk;
    meta->to_meta_pb(&disk, false);
    ASSERT_EQ(1, disk.rs_metas_size());
    auto reject = [&](auto change) {
        auto bad = disk;
        change(&bad);
        ASSERT_TRUE(store_companion(bad).ok());
        EXPECT_FALSE(mgr->switch_changelog_pair(request).ok());
    };
    reject([](auto* d) { d->set_tablet_state(PB_SHUTDOWN); });
    reject([](auto* d) { d->mutable_tablet_uid()->set_lo(d->tablet_uid().lo() ^ 1); });
    reject([](auto* d) { d->mutable_changelog_pair()->set_period_id(22); });
    reject([](auto* d) { d->clear_rs_metas(); });
    reject([](auto* d) { d->mutable_rs_metas(0)->set_rowset_id_v2("other"); });
    reject([](auto* d) { d->mutable_rs_metas(0)->set_num_rows(1); });
    reject([](auto* d) {
        d->mutable_rs_metas(0)->mutable_staged_changelog()->mutable_plan()->set_job_id(12);
    });
    ASSERT_TRUE(store_companion(disk).ok());
    EXPECT_TRUE(mgr->switch_changelog_pair(request).ok());
}

TEST_F(ChangelogPairManagerTest, CatchUpAtStartDefersPendingAndUnlinkedCompanionWrites) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    const auto request = catch_up(5);
    ASSERT_TRUE(prepare_writer(true).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(request).ok());
    ASSERT_TRUE(rollback_writer().ok());
    EXPECT_TRUE(mgr->switch_changelog_pair(request).ok());
    ASSERT_TRUE(persist_unlinked_rowset().ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(request).ok());
    EXPECT_EQ(Version(0, 5), mgr->get_tablet(102)->max_version());
}

TEST_F(ChangelogPairManagerTest, CatchUpAtStartStillRequiresVisibleContinuousVersions) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    const auto request = catch_up(5);
    auto base = mgr->get_tablet(101);
    auto set_state = [&](RowsetStatePB state) {
        std::unique_lock lock(base->get_header_lock());
        auto row = base->get_rowset_by_version({0, 5});
        ASSERT_TRUE(row);
        row->rowset_meta()->set_rowset_state(state);
    };
    ASSERT_NO_FATAL_FAILURE(set_state(COMMITTED));
    EXPECT_FALSE(mgr->switch_changelog_pair(request).ok());
    ASSERT_NO_FATAL_FAILURE(set_state(VISIBLE));
    EXPECT_TRUE(mgr->switch_changelog_pair(request).ok());
    ASSERT_TRUE(advance(102, 7).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(request).ok());
}

TEST_F(ChangelogPairManagerTest, CatchUpPersistsEmptyRangeAndFrozenStart) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    auto source = op;
    History history;
    history.keys = {10, 11};
    ASSERT_TRUE(write_history(source, &history).ok());
    history.keys = {20, 21};
    ASSERT_TRUE(write_history(source, &history).ok());
    ASSERT_EQ(7, source.companion.version);
    ASSERT_TRUE(mgr->switch_changelog_pair(catch_up(7)).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    const auto base = mgr->get_tablet(101);
    const auto staged = mgr->get_tablet(102);
    ASSERT_NE(nullptr, base);
    ASSERT_NE(nullptr, staged);
    EXPECT_EQ(4, base->num_rows());
    EXPECT_EQ(0, base->tablet_meta()->changelog_tablet_id());
    ASSERT_TRUE(staged->tablet_meta()->changelog_pair());
    EXPECT_EQ(5, staged->tablet_meta()->changelog_pair()->start_version());
    EXPECT_EQ(Version(6, 7), staged->max_version());
    EXPECT_EQ(0, staged->num_rows());
}

TEST_F(ChangelogPairManagerTest, CatchUpRetriesOnlyToVisibleBoundAndFencesPublication) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(advance(101, 7).ok());
    ASSERT_FALSE(mgr->switch_changelog_pair(catch_up(7)).ok());
    EXPECT_EQ(Version(0, 5), mgr->get_tablet(102)->max_version());
    ASSERT_TRUE(advance(101, 6).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(catch_up(6)).ok());
    EXPECT_EQ(Version(6, 6), mgr->get_tablet(102)->max_version());
    auto publish = op;
    publish.__set_action(Action::PUBLISH);
    EXPECT_FALSE(mgr->switch_changelog_pair(publish).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(catch_up(7)).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(publish).ok());
    ASSERT_TRUE(advance(101, 8).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(catch_up(8)).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(catch_up(7)).ok());
    EXPECT_EQ(Version(7, 7), mgr->get_tablet(102)->max_version());
}

TEST_F(ChangelogPairManagerTest, CatchUpReplayAfterRestartPreservesRowsetAndCancelFence) {
    auto source = op;
    History history;
    history.keys = {10};
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(write_history(source, &history).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(catch_up(6)).ok());
    auto staged = mgr->get_tablet(102);
    RowsetId id;
    {
        std::shared_lock lock(staged->get_header_lock());
        id = staged->get_rowset_by_version(Version(6, 6))->rowset_id();
    }
    staged.reset();
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(catch_up(6)).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(catch_up(5)).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    staged = mgr->get_tablet(102);
    {
        std::shared_lock lock(staged->get_header_lock());
        EXPECT_EQ(2, staged->rowset_map().size());
        EXPECT_EQ(id, staged->get_rowset_by_version(Version(6, 6))->rowset_id());
    }
    ASSERT_TRUE(cancel(op).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(catch_up(6)).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(next_job()).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(catch_up(6)).ok());
    EXPECT_EQ(Version(0, 5), mgr->get_tablet(103)->max_version());
}

TEST_F(ChangelogPairManagerTest, CatchUpRequiresOriginalPreparedPairAndTarget) {
    ASSERT_TRUE(advance(101, 6).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(catch_up(6)).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    auto wrong = op;
    wrong.__set_action(Action::CATCH_UP);
    EXPECT_FALSE(mgr->switch_changelog_pair(wrong).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(catch_up(4)).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(catch_up(std::numeric_limits<int64_t>::max())).ok());
    wrong = catch_up(6);
    wrong.__set_job_id(10);
    EXPECT_FALSE(mgr->switch_changelog_pair(wrong).ok());
    wrong = catch_up(6);
    wrong.__set_period_id(20);
    EXPECT_FALSE(mgr->switch_changelog_pair(wrong).ok());
    wrong = catch_up(6);
    wrong.__set_path_hash(op.path_hash ^ 1);
    EXPECT_FALSE(mgr->switch_changelog_pair(wrong).ok());
    wrong = catch_up(6);
    wrong.companion.__set_version(6);
    EXPECT_FALSE(mgr->switch_changelog_pair(wrong).ok());
    wrong = catch_up(6);
    wrong.companion.__set_replica_id(999);
    EXPECT_FALSE(mgr->switch_changelog_pair(wrong).ok());
    EXPECT_EQ(Version(0, 5), mgr->get_tablet(102)->max_version());
}

TEST_F(ChangelogPairManagerTest, CatchUpRejectsIncompleteOrNonVisibleVersions) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(catch_up(6)).ok());
    ASSERT_TRUE(advance(101, 6).ok());
    ASSERT_TRUE(advance(101, 7, COMMITTED).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(catch_up(7)).ok());
    dir->set_capacity_for_test(100, 0);
    EXPECT_FALSE(mgr->switch_changelog_pair(catch_up(6)).ok());
    ASSERT_TRUE(dir->update_capacity().ok());
    ASSERT_TRUE(advance(102, 7).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(catch_up(6)).ok());
    EXPECT_EQ(Version(7, 7), mgr->get_tablet(102)->max_version());
}

TEST_F(ChangelogPairManagerTest, CatchUpCannotCoverTimestampedWrite) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    // Rowset::make_visible also writes the -1 sentinel for ordinary base-only commits.
    ASSERT_TRUE(advance(101, 6, VISIBLE, -1).ok());
    ASSERT_TRUE(advance(101, 7, VISIBLE, 1001).ok());
    ASSERT_TRUE(advance(101, 8, VISIBLE, -1).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(catch_up(6)).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(catch_up(7)).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(catch_up(8)).ok());
    EXPECT_EQ(Version(6, 6), mgr->get_tablet(102)->max_version());
    auto publish = op;
    publish.__set_action(Action::PUBLISH);
    EXPECT_FALSE(mgr->switch_changelog_pair(publish).ok());
    EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
    ASSERT_TRUE(advance(101, 9).ok());
    EXPECT_EQ(Version(9, 9), mgr->get_tablet(101)->max_version());
}

TEST_F(ChangelogPairManagerTest, RejectStaleEmptyReceiptOnFirstPublish) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(advance(101, 6, VISIBLE, 1000).ok());
    // Simulate an empty range already persisted by an older implementation.
    ASSERT_TRUE(advance(102, 6).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(catch_up(6)).ok());
    auto publish = op;
    publish.__set_action(Action::PUBLISH);
    EXPECT_FALSE(mgr->switch_changelog_pair(publish).ok());
    EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
    EXPECT_TRUE(cancel(op).ok());
    EXPECT_EQ(Version(6, 6), mgr->get_tablet(101)->max_version());
}

TEST_F(ChangelogPairManagerTest, CatchUpIgnoresTsoBeforeFrozenStart) {
    ASSERT_TRUE(advance(101, 6, VISIBLE, 1000).ok());
    op.companion.__set_version(6);
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(advance(101, 7, VISIBLE, -1).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(catch_up(7)).ok());
    EXPECT_EQ(Version(7, 7), mgr->get_tablet(102)->max_version());
}

TEST_F(ChangelogPairManagerTest, CatchUpRejectsNonEmptyCompanionEvenOnRetry) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(advance(101, 6).ok());
    ASSERT_TRUE(advance(101, 7).ok());
    auto write = op;
    write.companion.__set_base_tablet_id(102);
    History history;
    history.keys = {123};
    ASSERT_TRUE(write_history(write, &history).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(catch_up(6)).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(catch_up(7)).ok());
    EXPECT_EQ(1, mgr->get_tablet(102)->num_rows());
    EXPECT_EQ(Version(6, 6), mgr->get_tablet(102)->max_version());
}

TEST_F(ChangelogPairManagerTest, RejectUnexpectedEventOnFirstPublish) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(advance(101, 6).ok());
    auto write = op;
    write.companion.__set_base_tablet_id(102);
    History history;
    history.keys = {123};
    ASSERT_TRUE(write_history(write, &history).ok());
    op.__set_action(Action::PUBLISH);
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
    EXPECT_EQ(1, mgr->get_tablet(102)->num_rows());
    EXPECT_TRUE(advance(101, 7).ok());
}

TEST_F(ChangelogPairManagerTest, CancelPreservesUnprovenCompanionData) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    auto write = op;
    write.companion.__set_base_tablet_id(102);
    History history;
    history.keys = {123};
    ASSERT_TRUE(write_history(write, &history).ok());
    EXPECT_FALSE(cancel(op).ok());
    auto retained = mgr->get_tablet(102);
    ASSERT_TRUE(retained != nullptr);
    if (retained) {
        EXPECT_EQ(1, retained->num_rows());
    }
    EXPECT_EQ(ChangelogPairPB::PREPARED,
              mgr->get_tablet(101)->tablet_meta()->changelog_pair()->phase());
    EXPECT_TRUE(advance(101, 6).ok());
}

TEST_F(ChangelogPairManagerTest, RejectTimestampedCompanionEvenWithoutRows) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(advance(101, 6, VISIBLE, -1).ok());
    ASSERT_TRUE(advance(102, 6, VISIBLE, 1000).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(catch_up(6)).ok());
    auto publish = op;
    publish.__set_action(Action::PUBLISH);
    EXPECT_FALSE(mgr->switch_changelog_pair(publish).ok());
    EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
}

TEST_F(ChangelogPairManagerTest, ReplayPublishedPairAfterRealWrite) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    op.__set_action(Action::PUBLISH);
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(advance(101, 6, VISIBLE, 1000).ok());
    auto write = op;
    write.companion.__set_base_tablet_id(102);
    History history;
    history.keys = {123};
    ASSERT_TRUE(write_history(write, &history).ok());
    EXPECT_TRUE(mgr->switch_changelog_pair(op).ok());
    EXPECT_FALSE(cancel(op).ok());
    EXPECT_EQ(102, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
    EXPECT_EQ(1, mgr->get_tablet(102)->num_rows());
}

TEST_F(ChangelogPairManagerTest, PendingAttachmentDefersFirstPublish) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(prepare_writer(true).ok());
    op.__set_action(Action::PUBLISH);
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
    ASSERT_TRUE(rollback_writer().ok());
    EXPECT_TRUE(mgr->switch_changelog_pair(op).ok());
}

TEST_F(ChangelogPairManagerTest, PendingAttachmentDefersCancel) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(prepare_writer(true).ok());
    EXPECT_FALSE(cancel(op).ok());
    EXPECT_NE(nullptr, mgr->get_tablet(102));
    ASSERT_TRUE(rollback_writer().ok());
    EXPECT_TRUE(cancel(op).ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(102));
}

static void check_base_republish(const TPublishVersionRequest& req, bool child_success,
                                 bool child_error) {
    auto& engine = ExecEnv::GetInstance()->storage_engine().to_local();
    if (!engine.tablet_publish_txn_thread_pool()) {
        ASSERT_TRUE(ThreadPoolBuilder("BaseOnlyRepublish")
                            .set_min_threads(0)
                            .set_max_threads(1)
                            .build(&engine._tablet_publish_txn_thread_pool)
                            .ok());
    }
    std::set<TTabletId> errors;
    std::map<TTabletId, TVersion> success;
    std::vector<DiscontinuousVersionTablet> gaps;
    std::map<TTableId, std::map<TTabletId, int64_t>> deltas;
    EnginePublishVersionTask task(engine, req, &errors, &success, &gaps, &deltas);
    ASSERT_TRUE(task.execute().ok());
    EXPECT_TRUE(success.contains(101));
    EXPECT_FALSE(errors.contains(101));
    EXPECT_EQ(child_success, success.contains(102));
    EXPECT_EQ(child_error, errors.contains(102));
}

void ChangelogPairManagerTest::check_deferred_publish(bool conflicting_version) {
    DeferredPublish pending;
    ASSERT_NO_FATAL_FAILURE(check_published_source(true, false, false, true, false, false, nullptr,
                                                   nullptr, false, &pending));
    if (conflicting_version) {
        pending.request.staged_publish.versions.at(456) = 7;
    }
    // Restart after commit but before the first publish arrives. Exercise the
    // real Thrift request and worker, not only the transaction helper.
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    auto transport = std::make_shared<apache::thrift::transport::TMemoryBuffer>();
    apache::thrift::protocol::TBinaryProtocol protocol(transport);
    pending.request.write(&protocol);
    TPublishVersionRequest request;
    request.read(&protocol);
    ASSERT_TRUE(request.__isset.staged_publish);
    ASSERT_NO_FATAL_FAILURE(check_base_republish(request, false, false));
    auto base = mgr->get_tablet(101);
    ASSERT_TRUE(base);
    ASSERT_EQ(Version(6, 6), base->max_version());
    auto visible = [&]() -> RowsetSharedPtr {
        std::shared_lock lock(base->get_header_lock());
        return base->get_rowset_by_version({6, 6});
    };
    auto rows = visible();
    ASSERT_TRUE(rows);
    auto read_back = [&]() {
        auto restored = std::make_shared<RowsetMeta>();
        auto st = RowsetMetaManager::get_rowset_meta(dir->get_meta(), base->tablet_uid(),
                                                     rows->rowset_id(), restored);
        EXPECT_TRUE(st.ok()) << st;
        if (!st.ok()) {
            return RowsetMetaPB();
        }
        return restored->get_rowset_pb();
    };
    auto saved = read_back();
    ASSERT_EQ(73, saved.txn_id());
    ASSERT_EQ(-1, saved.commit_tso().start_tso());
    ASSERT_EQ(-1, saved.commit_tso().end_tso());
    ASSERT_EQ(!conflicting_version, saved.has_staged_publish());
    if (!conflicting_version) {
        EXPECT_EQ(pending.order.stamp().SerializeAsString(),
                  saved.staged_publish().SerializeAsString());
    }
    // A late retry has no pending transaction. It may acknowledge the base
    // version but cannot attach a new time or replace an existing one.
    request.staged_publish.versions.at(456) = 6;
    request.staged_publish.__set_event_tso(501);
    ASSERT_NO_FATAL_FAILURE(check_base_republish(request, false, false));
    EXPECT_EQ(rows, visible());
    EXPECT_EQ(saved.SerializeAsString(), read_back().SerializeAsString());
}

TEST_F(ChangelogPairManagerTest, NativePublishRestoresOriginalOrderAfterCommitRestart) {
    check_deferred_publish(false);
}

TEST_F(ChangelogPairManagerTest, ConflictingOrderDoesNotRejectOrRestampBasePublish) {
    check_deferred_publish(true);
}

static TPublishVersionRequest base_republish_request() {
    TPartitionVersionInfo part;
    part.__set_partition_id(456);
    part.__set_version(6);
    part.__set_version_hash(0);
    part.__set_commit_tso(-1);
    TPublishVersionRequest req;
    req.__set_transaction_id(73);
    req.__set_partition_version_infos({part});
    req.__set_base_tablet_ids({101});
    req.__set_changelog_column_mappings({});
    return req;
}

TEST_F(ChangelogPairManagerTest, RepublishBaseOnlyVersionWhilePreparationOrCleanupIsPending) {
    // Real staged source, published by TxnManager at version 6. The companion
    // still has only [0,5]. A retry no longer has a transaction-map entry.
    TChangelogInspectResult source;
    ASSERT_NO_FATAL_FAILURE(check_published_source(true, false, false, true, false, false, nullptr,
                                                   &source));
    auto req = base_republish_request();
    check_base_republish(req, false, false);
    req.__set_transaction_id(74);
    check_base_republish(req, false, true);
    req.__set_transaction_id(73);
    req.__isset.changelog_column_mappings = false;
    check_base_republish(req, false, true);
    TChangelogIndexWriteSnapshot snapshot;
    snapshot.__set_source_index_id(81);
    snapshot.__set_mappings(source.observed.plan.mapping);
    req.__set_changelog_column_mappings({snapshot});
    check_base_republish(req, false, true);
    req.__set_changelog_column_mappings({});
    auto stop = op;
    stop.__set_action(Action::CANCEL);
    ASSERT_TRUE(fail_pair_put(stop, 2).is<ErrorCode::IO_ERROR>());
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    ASSERT_EQ(ChangelogPairPB::CANCELLED,
              mgr->get_tablet(101)->tablet_meta()->changelog_pair()->phase());
    check_base_republish(req, false, false);
    EXPECT_EQ(Version(0, 5), mgr->get_tablet(102)->max_version());
    ASSERT_TRUE(cancel(op).ok());
}

TEST_F(ChangelogPairManagerTest, MixedTablePublishIgnoresOnlyAnUnmappedPrivateCompanion) {
    TChangelogInspectResult source;
    ASSERT_NO_FATAL_FAILURE(check_published_source(true, false, false, true, false, false, nullptr,
                                                   &source));
    auto req = base_republish_request();
    TChangelogIndexWriteSnapshot other;
    other.__set_source_index_id(901);
    other.__set_mappings(source.observed.plan.mapping);
    req.__set_changelog_column_mappings({other});
    check_base_republish(req, false, false);

    auto local = other;
    for (auto id : {source.observed.plan.source_index_id, source.observed.plan.companion_index_id}) {
        local.__set_source_index_id(id);
        req.__set_changelog_column_mappings({other, local});
        check_base_republish(req, false, true);
    }
    req.__set_changelog_column_mappings({other});
    req.__set_transaction_id(74);
    check_base_republish(req, false, true);
    req.__set_transaction_id(73);
    req.__isset.base_tablet_ids = false;
    check_base_republish(req, false, true);
}

TEST_F(ChangelogPairManagerTest, PublishedOwnerKeepsCompanionInVersionReport) {
    Activation decision;
    ASSERT_NO_FATAL_FAILURE(activation_fixture(&decision));
    const auto old = BackendOptions::get_backend_id();
    Defer restore([&] { BackendOptions::set_backend_id(old); });
    BackendOptions::set_backend_id(91);
    const auto child = mgr->get_tablet(102);
    ASSERT_TRUE(child);
    check_base_republish(base_republish_request(), false, false);
    auto publish = op;
    publish.__set_action(Action::PUBLISH);
    auto lookup = [&](int64_t, int64_t) { return std::make_shared<const Activation>(decision); };
    ASSERT_TRUE(mgr->switch_changelog_pair(publish, lookup).ok());
    ASSERT_EQ(ChangelogPairPB::PREPARED, child->tablet_meta()->changelog_pair()->phase());
    check_base_republish(base_republish_request(), true, false);
}

TEST_F(ChangelogPairManagerTest, BaseOnlyTxnDoesNotBlockPreparation) {
    ASSERT_TRUE(prepare_writer(false).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(advance(101, 6).ok());
    EXPECT_TRUE(mgr->switch_changelog_pair(catch_up(6)).ok());
    ASSERT_TRUE(rollback_writer().ok());
}

TEST_F(ChangelogPairManagerTest, CancelRechecksLateCompanionBeforeDrop) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    auto staged = mgr->get_tablet(102);
    auto* sync = SyncPoint::get_instance();
    const bool enabled = sync->get_enable();
    Defer restore([&] {
        if (!enabled) {
            sync->disable_processing();
        }
    });
    SyncPoint::CallbackGuard guard;
    bool inserted = false;
    sync->set_call_back(
            "TabletManager::cancel:before_drop",
            [&](auto&&) {
                auto rows = std::make_shared<RowsetMeta>();
                rows->set_version(Version(6, 6));
                rows->set_rowset_state(VISIBLE);
                rows->set_commit_tso(1001);
                rows->set_empty(true);
                rows->set_tablet_id(102);
                rows->set_tablet_uid(staged->tablet_uid());
                rows->set_rowset_id(
                        ExecEnv::GetInstance()->storage_engine().to_local().next_rowset_id());
                inserted = staged->add_inc_rowset(std::make_shared<BetaRowset>(
                        staged->tablet_schema(), rows, staged->tablet_path())).ok();
            },
            &guard);
    sync->enable_processing();
    EXPECT_FALSE(cancel(op).ok());
    sync->clear_call_back("TabletManager::cancel:before_drop");
    ASSERT_TRUE(inserted);
    EXPECT_EQ(staged, mgr->get_tablet(102));
    EXPECT_EQ(Version(6, 6), staged->max_version());
    EXPECT_FALSE(cancel(op).ok());
    EXPECT_TRUE(advance(101, 6).ok());
}

TEST_F(ChangelogPairManagerTest, RecoversCommittedGroupBeforeActivationLink) {
    ASSERT_NO_FATAL_FAILURE(save_unpublished_group(true));
    for (int reboot = 0; reboot < 2; ++reboot) {
        ASSERT_TRUE(open_store().ok());
        ASSERT_TRUE(dir->load().ok());
        auto& engine = ExecEnv::GetInstance()->storage_engine().to_local();
        for (auto id : {101, 102}) {
            auto tablet = mgr->get_tablet(id);
            ASSERT_TRUE(tablet);
            EXPECT_EQ(0, tablet->tablet_meta()->changelog_tablet_id());
            int64_t partition_id = 0;
            std::set<int64_t> txns;
            engine.txn_manager()->get_tablet_related_txns(id, tablet->tablet_uid(), &partition_id,
                                                         &txns);
            EXPECT_EQ(456, partition_id);
            EXPECT_EQ(std::set<int64_t> {73}, txns);
        }
        EXPECT_FALSE(cancel(op).ok());
    }
}

TEST_F(ChangelogPairManagerTest, MissingGroupMemberCannotRestoreBaseTransactionAlone) {
    ASSERT_NO_FATAL_FAILURE(save_unpublished_group(false));
    ASSERT_TRUE(open_store().ok());
    auto status = dir->load();
    ASSERT_FALSE(status.ok());
    EXPECT_NE(std::string::npos, status.to_string().find("committed changelog group")) << status;
    auto base = mgr->get_tablet(101);
    ASSERT_TRUE(base);
    int64_t partition_id = 0;
    std::set<int64_t> txns;
    auto& engine = ExecEnv::GetInstance()->storage_engine().to_local();
    engine.txn_manager()->get_tablet_related_txns(101, base->tablet_uid(), &partition_id, &txns);
    EXPECT_TRUE(txns.empty());
}


TEST_F(ChangelogPairManagerTest, DurableAttachmentDefersSwitchAfterRestart) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(persist_unlinked_rowset().ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    op.__set_action(Action::PUBLISH);
    auto failure = mgr->switch_changelog_pair(op);
    EXPECT_FALSE(failure.ok());
    EXPECT_NE(std::string::npos, failure.to_string().find("durable changelog rowset")) << failure;
    EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
}

TEST_F(ChangelogPairManagerTest, DurableAttachmentDefersCancelAfterRestart) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(persist_unlinked_rowset().ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    auto staged = mgr->get_tablet(102);
    ASSERT_NE(nullptr, staged);
    auto failure = cancel(op);
    EXPECT_FALSE(failure.ok());
    EXPECT_NE(std::string::npos, failure.to_string().find("durable changelog rowset")) << failure;
    EXPECT_EQ(staged, mgr->get_tablet(102));
}

TEST_F(ChangelogPairManagerTest, WriterRegistrationDefersSwitch) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    auto staged = mgr->get_tablet(102);
    std::shared_lock writer(staged->get_migration_lock());
    op.__set_action(Action::PUBLISH);
    auto result = std::async(std::launch::async, [&] { return mgr->switch_changelog_pair(op); });
    auto ready = result.wait_for(std::chrono::seconds(5));
    writer.unlock();
    EXPECT_EQ(std::future_status::ready, ready);
    EXPECT_FALSE(result.get().ok());
    EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
    ASSERT_TRUE(advance(101, 6).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(catch_up(6)).ok());
    EXPECT_TRUE(mgr->switch_changelog_pair(op).ok());
}

TEST_F(ChangelogPairManagerTest, WriterRegistrationDefersCancel) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    auto staged = mgr->get_tablet(102);
    std::shared_lock writer(staged->get_migration_lock());
    auto result = std::async(std::launch::async, [&] { return cancel(op); });
    auto ready = result.wait_for(std::chrono::seconds(5));
    writer.unlock();
    EXPECT_EQ(std::future_status::ready, ready);
    EXPECT_FALSE(result.get().ok());
    EXPECT_EQ(staged, mgr->get_tablet(102));
    EXPECT_TRUE(cancel(op).ok());
}

TEST_F(ChangelogPairManagerTest, PublishedReplayDoesNotTakeWriterLock) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    op.__set_action(Action::PUBLISH);
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    auto active = mgr->get_tablet(102);
    std::shared_lock writer(active->get_migration_lock());
    auto result = std::async(std::launch::async, [&] { return mgr->switch_changelog_pair(op); });
    auto ready = result.wait_for(std::chrono::seconds(5));
    writer.unlock();
    EXPECT_EQ(std::future_status::ready, ready);
    EXPECT_TRUE(result.get().ok());
    EXPECT_EQ(active, mgr->get_tablet(102));
}

TEST_F(ChangelogPairManagerTest, CatchUpSaveFailureDoesNotHoldBaseOrAdvanceMemory) {
    op.companion.__set_tablet_id(105); // Same shard as the base.
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(advance(101, 6).ok());
    auto* sync = SyncPoint::get_instance();
    const bool enabled = sync->get_enable();
    Defer restore([&] {
        if (!enabled) {
            sync->disable_processing();
        }
    });
    std::promise<void> saving;
    std::promise<void> written;
    SyncPoint::CallbackGuard guard;
    sync->set_call_back(
            "TabletManager::catch_up:before_save",
            [&](auto&& args) {
                saving.set_value();
                EXPECT_EQ(std::future_status::ready,
                          written.get_future().wait_for(std::chrono::seconds(5)));
                *try_any_cast_ret<Status>(args) = {Status::IOError("injected save failure"), true};
            },
            &guard);
    sync->enable_processing();
    auto result =
            std::async(std::launch::async, [&] { return mgr->switch_changelog_pair(catch_up(6)); });
    ASSERT_EQ(std::future_status::ready, saving.get_future().wait_for(std::chrono::seconds(5)));
    auto write = advance(101, 7);
    written.set_value();
    ASSERT_TRUE(write.ok());
    EXPECT_TRUE(result.get().is<ErrorCode::IO_ERROR>());
    EXPECT_EQ(Version(0, 5), mgr->get_tablet(105)->max_version());
    sync->clear_call_back("TabletManager::catch_up:before_save");
    ASSERT_TRUE(mgr->switch_changelog_pair(catch_up(6)).ok());
    EXPECT_EQ(Version(6, 6), mgr->get_tablet(105)->max_version());
}

TEST_F(ChangelogPairManagerTest, CancelChildSaveAllowsSameShardWrite) {
    check_cancel_child_save(105, false);
}

TEST_F(ChangelogPairManagerTest, CancelChildSaveFailureAllowsSameShardWriteAndRetry) {
    check_cancel_child_save(105, true);
}

TEST_F(ChangelogPairManagerTest, CancelChildSaveAllowsCrossShardWrite) {
    check_cancel_child_save(102, false);
}

TEST_F(ChangelogPairManagerTest, CancelReservesChildThroughMapHandoff) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    auto original = mgr->get_tablet(102);
    ASSERT_NE(nullptr, original);
    auto* sync = SyncPoint::get_instance();
    const bool enabled = sync->get_enable();
    Defer restore([&] {
        if (!enabled) {
            sync->disable_processing();
        }
    });
    SyncPoint::CallbackGuard guard;
    bool observed = false;
    sync->set_call_back(
            "TabletManager::cancel:before_erase",
            [&](auto&&) {
                observed = true;
                EXPECT_EQ(TabletState::TABLET_SHUTDOWN, original->tablet_state());
                EXPECT_FALSE(load(102, 4444).ok());
                EXPECT_TRUE(advance(101, 6).ok());
            },
            &guard);
    sync->enable_processing();
    ASSERT_TRUE(cancel(op).ok());
    ASSERT_TRUE(observed);
    EXPECT_EQ(nullptr, mgr->get_tablet(102));
    EXPECT_EQ(original, mgr->get_tablet(102, true));
    EXPECT_TRUE(cancel(op).ok());
}

TEST_F(ChangelogPairManagerTest, PrepareChildSaveAllowsSameShardWrite) {
    check_prepare_child_save(105, false);
}

TEST_F(ChangelogPairManagerTest, PrepareChildSaveFailureAllowsSameShardWriteAndRetry) {
    check_prepare_child_save(105, true);
}

TEST_F(ChangelogPairManagerTest, PrepareChildSaveAllowsCrossShardWrite) {
    check_prepare_child_save(102, false);
}

TEST_F(ChangelogPairManagerTest, PrepareReservesChildThroughMapHandoff) {
    auto* sync = SyncPoint::get_instance();
    const bool enabled = sync->get_enable();
    Defer restore([&] {
        if (!enabled) {
            sync->disable_processing();
        }
    });
    SyncPoint::CallbackGuard guard;
    bool observed = false;
    sync->set_call_back(
            "TabletManager::prepare:before_install",
            [&](auto&&) {
                observed = true;
                EXPECT_EQ(nullptr, mgr->get_tablet(102));
                TChangelogPairRequest conflicting;
                EXPECT_FALSE(create_base(dir.get(), 457, 102, 203, 5, &conflicting).ok());
                EXPECT_FALSE(load(102, 4444).ok());
                EXPECT_EQ(nullptr, mgr->get_tablet(102));
                EXPECT_TRUE(advance(101, 6).ok());
            },
            &guard);
    sync->enable_processing();
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(observed);
    auto staged = mgr->get_tablet(102);
    ASSERT_NE(nullptr, staged);
    EXPECT_TRUE(staged->is_changelog_tablet());
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    EXPECT_EQ(staged, mgr->get_tablet(102));
    EXPECT_TRUE(mgr->switch_changelog_pair(catch_up(6)).ok());
}

TEST_F(ChangelogPairManagerTest, PrepareIntentRequiresMatchingDurableOwner) {
    auto owner = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 101, 3333, owner).ok());
    const auto original = owner->tablet_uid();
    owner->set_tablet_uid(TabletUid::gen_uid());
    ASSERT_TRUE(TabletMetaManager::save(dir.get(), 101, 3333, owner).ok());
    ASSERT_FALSE(mgr->switch_changelog_pair(op).ok());
    ASSERT_EQ(nullptr, mgr->get_tablet(102));
    ASSERT_FALSE(mgr->get_tablet(101)->tablet_meta()->changelog_pair());
    for (const auto& uid : {original, owner->tablet_uid()}) {
        std::optional<ChangelogPreparationPB> pending;
        ASSERT_TRUE(TabletMetaManager::read_preparation(dir.get(), 101, uid.to_proto(), &pending)
                            .ok());
        EXPECT_FALSE(pending);
    }
    owner->set_tablet_uid(original);
    ASSERT_TRUE(TabletMetaManager::save(dir.get(), 101, 3333, owner).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    EXPECT_NE(nullptr, mgr->get_tablet(102));
}

TEST_F(ChangelogPairManagerTest, PrepareIntentSyncAllowsCheckpointAndColdReplay) {
    check_owner_sync(false, false);
}

TEST_F(ChangelogPairManagerTest, CancelIntentSyncAllowsCheckpointAndColdReplay) {
    check_owner_sync(true, true);
}

TEST_F(ChangelogPairManagerTest, EarlyCancelIntentSyncAllowsCheckpointAndColdReplay) {
    check_owner_sync(true, false);
}

TEST_F(ChangelogPairManagerTest, LostCancellationFencesPublishBeforeCompanionDrop) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    const auto original = mgr->get_tablet(102);
    ASSERT_NE(nullptr, original);
    auto* sync = SyncPoint::get_instance();
    const bool enabled = sync->get_enable();
    Defer restore([&] {
        if (!enabled) {
            sync->disable_processing();
        }
    });
    SyncPoint::CallbackGuard guard;
    sync->set_call_back(
            "TabletManager::cancel:after_intent",
            [&](auto&& args) {
                *try_any_cast_ret<Status>(args) = {Status::IOError("lost cancel install"), true};
            },
            &guard);
    sync->enable_processing();
    ASSERT_TRUE(cancel(op).is<ErrorCode::IO_ERROR>());
    sync->clear_call_back("TabletManager::cancel:after_intent");
    ASSERT_EQ(ChangelogPairPB::PREPARED, mgr->get_tablet(101)->tablet_meta()->changelog_pair()->phase());
    auto publish = op;
    publish.__set_action(Action::PUBLISH);
    EXPECT_FALSE(mgr->switch_changelog_pair(publish).ok());
    EXPECT_EQ(original, mgr->get_tablet(102));
    ASSERT_TRUE(cancel(op).ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(102));
    EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
}

TEST_F(ChangelogPairManagerTest, ConsecutiveCancellationsKeepOnlyTheLastFenceAfterReopen) {
    auto next = next_job();
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(cancel(op).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(next).ok());
    ASSERT_TRUE(cancel(next).ok());
    for (int i = 0; i < 2; ++i) {
        ASSERT_TRUE(open_store().ok());
        ASSERT_TRUE(dir->load().ok());
        auto owner = mgr->get_tablet(101);
        ASSERT_NE(nullptr, owner);
        ASSERT_TRUE(owner->tablet_meta()->changelog_pair());
        check_cancelled_identity(next, *owner->tablet_meta()->changelog_pair());
        EXPECT_FALSE(cancel(op).ok());
        EXPECT_FALSE(mgr->switch_changelog_pair(next).ok());
        EXPECT_TRUE(cancel(next).ok());
        EXPECT_EQ(nullptr, mgr->get_tablet(102));
        EXPECT_EQ(nullptr, mgr->get_tablet(103));
    }
}

TEST_F(ChangelogPairManagerTest, LostIntentInstallKeepsOriginalOwnerAndBlocksLegacyCreate) {
    auto* sync = SyncPoint::get_instance();
    const bool enabled = sync->get_enable();
    Defer restore([&] {
        if (!enabled) {
            sync->disable_processing();
        }
    });
    SyncPoint::CallbackGuard guard;
    sync->set_call_back(
            "TabletManager::prepare:after_intent",
            [&](auto&& args) {
                *try_any_cast_ret<Status>(args) = {Status::IOError("lost install"), true};
            },
            &guard);
    sync->enable_processing();
    ASSERT_TRUE(mgr->switch_changelog_pair(op).is<ErrorCode::IO_ERROR>());
    sync->clear_call_back("TabletManager::prepare:after_intent");
    ASSERT_FALSE(mgr->get_tablet(101)->tablet_meta()->changelog_pair());
    ASSERT_EQ(nullptr, mgr->get_tablet(102));
    RuntimeProfile profile("ConflictingCreate");
    EXPECT_FALSE(mgr->create_tablet(op.companion, {dir.get()}, &profile).ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(102));
    EXPECT_FALSE(mgr->switch_changelog_pair(next_job()).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    ASSERT_TRUE(cancel(op).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(mgr->get_tablet(101)->tablet_meta()->changelog_pair());
    check_cancelled_identity(op, *mgr->get_tablet(101)->tablet_meta()->changelog_pair());
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
}

TEST_F(ChangelogPairManagerTest, RestartWithUninstalledIntentDoesNotNeedChild) {
    auto* sync = SyncPoint::get_instance();
    const bool enabled = sync->get_enable();
    Defer restore([&] {
        if (!enabled) {
            sync->disable_processing();
        }
    });
    SyncPoint::CallbackGuard guard;
    sync->set_call_back(
            "TabletManager::prepare:after_intent",
            [&](auto&& args) {
                *try_any_cast_ret<Status>(args) = {Status::IOError("restart before install"), true};
            },
            &guard);
    sync->enable_processing();
    ASSERT_TRUE(mgr->switch_changelog_pair(op).is<ErrorCode::IO_ERROR>());
    sync->clear_call_back("TabletManager::prepare:after_intent");
    const auto uid = mgr->get_tablet(101)->tablet_uid();
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    auto owner = mgr->get_tablet(101);
    ASSERT_NE(nullptr, owner);
    EXPECT_EQ(uid, owner->tablet_uid());
    ASSERT_TRUE(owner->tablet_meta()->changelog_pair());
    EXPECT_EQ(ChangelogPairPB::PREPARED, owner->tablet_meta()->changelog_pair()->phase());
    EXPECT_EQ(nullptr, mgr->get_tablet(102));
    EXPECT_TRUE(mgr->switch_changelog_pair(op).ok());
    EXPECT_NE(nullptr, mgr->get_tablet(102));
}

TEST_F(ChangelogPairManagerTest, PreparePutFailureLeavesOnlyDurableBaseIntent) {
    const auto uid = mgr->get_tablet(101)->tablet_uid();
    ASSERT_FALSE(fail_pair_put(op, 1).ok());
    EXPECT_FALSE(mgr->get_tablet(101)->tablet_meta()->changelog_pair());
    ASSERT_EQ(nullptr, mgr->get_tablet(102));
    ASSERT_FALSE(fail_pair_put(op, 2).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_NE(nullptr, mgr->get_tablet(101));
    EXPECT_EQ(uid, mgr->get_tablet(101)->tablet_uid());
    const auto& intent = mgr->get_tablet(101)->tablet_meta()->changelog_pair();
    ASSERT_TRUE(intent);
    EXPECT_EQ(ChangelogPairPB::PREPARED, intent->phase());
    ASSERT_EQ(nullptr, mgr->get_tablet(102, true));
    dir->set_capacity_for_test(100, 0);
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(cancel(op).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(cancel(op).ok());
    EXPECT_EQ(uid, mgr->get_tablet(101)->tablet_uid());
}

TEST_F(ChangelogPairManagerTest, CancelAfterMigrationBeforeFirstPrepare) {
    // FE journaled A, but the local migration finished before A received PREPARE.
    const auto original = mgr->get_tablet(101)->tablet_uid();
    ASSERT_NO_FATAL_FAILURE(migrate_before_prepare());
    ASSERT_NE(nullptr, mgr->get_tablet(101));
    const auto migrated = mgr->get_tablet(101)->tablet_uid();
    ASSERT_NE(original, migrated);
    ASSERT_EQ(second_dir.get(), mgr->get_tablet(101)->data_dir());
    ASSERT_FALSE(mgr->get_tablet(101)->tablet_meta()->changelog_pair());
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    ASSERT_EQ(nullptr, mgr->get_tablet(102, true));

    auto status = cancel(op);
    ASSERT_TRUE(status.ok()) << status;
    auto retry = op;
    retry.__set_action(Action::CANCEL);
    ASSERT_TRUE(fail_pair_put(retry, 0).ok());
    for (auto* store : {dir.get(), second_dir.get()}) {
        auto owner = std::make_shared<TabletMeta>();
        ASSERT_TRUE(TabletMetaManager::get_meta(store, 101, 3333, owner).ok());
        EXPECT_EQ(store == dir.get() ? original : migrated, owner->tablet_uid());
        EXPECT_EQ(store == dir.get() ? TabletState::TABLET_SHUTDOWN : TabletState::TABLET_RUNNING,
                  owner->tablet_state());
        ASSERT_TRUE(owner->changelog_pair());
        check_cancelled_identity(op, *owner->changelog_pair());
        EXPECT_EQ(0, owner->changelog_tablet_id());
    }
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    auto relabelled = op;
    relabelled.__set_path_hash(second_dir->path_hash());
    EXPECT_FALSE(mgr->switch_changelog_pair(relabelled).ok());
    EXPECT_FALSE(cancel(relabelled).ok());
    auto wrong = op;
    wrong.companion.__set_version(4);
    EXPECT_FALSE(cancel(wrong).ok());
    wrong = op;
    wrong.companion.__set_replica_id(999);
    EXPECT_FALSE(cancel(wrong).ok());
    ASSERT_EQ(nullptr, mgr->get_tablet(102, true));

    // Extend the live WAL before checkpoint. Cold load must preserve the successor.
    auto next = next_job();
    next.__set_period_id(next.job_id);
    next.__set_path_hash(second_dir->path_hash());
    ASSERT_TRUE(mgr->switch_changelog_pair(next).ok());
    ASSERT_NE(nullptr, mgr->get_tablet(103));
    const auto child = mgr->get_tablet(103)->tablet_uid();
    EXPECT_FALSE(cancel(op).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(open_second_dir().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(second_dir->load().ok());
    ASSERT_NE(nullptr, mgr->get_tablet(101));
    ASSERT_NE(nullptr, mgr->get_tablet(103));
    EXPECT_FALSE(cancel(op).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    EXPECT_EQ(migrated, mgr->get_tablet(101)->tablet_uid());
    EXPECT_EQ(child, mgr->get_tablet(103)->tablet_uid());
    EXPECT_EQ(nullptr, mgr->get_tablet(102, true));
    ASSERT_TRUE(cancel(next).ok());
}

TEST_F(ChangelogPairManagerTest, RetryEarlyMovedCancelAfterEitherPutFails) {
    ASSERT_NO_FATAL_FAILURE(migrate_before_prepare());
    const auto moved = mgr->get_tablet(101)->tablet_uid();
    auto request = op;
    request.__set_action(Action::CANCEL);
    EXPECT_TRUE(fail_pair_put(request, 1).is<ErrorCode::IO_ERROR>());
    EXPECT_FALSE(mgr->get_tablet(101)->tablet_meta()->changelog_pair());
    ASSERT_TRUE(fail_pair_put(request, 2).is<ErrorCode::IO_ERROR>());
    ASSERT_TRUE(mgr->get_tablet(101)->tablet_meta()->changelog_pair());
    check_cancelled_identity(op, *mgr->get_tablet(101)->tablet_meta()->changelog_pair());
    auto old = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 101, 3333, old).ok());
    EXPECT_FALSE(old->changelog_pair());
    auto next = next_job();
    next.__set_period_id(next.job_id);
    next.__set_path_hash(second_dir->path_hash());
    EXPECT_FALSE(mgr->switch_changelog_pair(next).ok());
    EXPECT_FALSE(cancel(next).ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    History concurrent;
    concurrent.keys = {30, 31};
    auto write = op;
    ASSERT_TRUE(write_history(write, &concurrent).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(open_second_dir().ok());
    ASSERT_TRUE(second_dir->load().ok());
    EXPECT_FALSE(cancel(op).ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(cancel(op).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(open_second_dir().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(second_dir->load().ok());
    ASSERT_TRUE(fail_pair_put(request, 0).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(102, true));
    EXPECT_EQ(moved, mgr->get_tablet(101)->tablet_uid());
    EXPECT_EQ(Version(6, 6), mgr->get_tablet(101)->max_version());
    ASSERT_NO_FATAL_FAILURE(check_history(mgr->get_tablet(101), Version(6, 6), concurrent));
}

TEST_F(ChangelogPairManagerTest, EarlyMovedCancelRequiresBothOwnersAndNoChild) {
    ASSERT_NO_FATAL_FAILURE(migrate_before_prepare());
    auto invalid = op;
    invalid.__set_base_replica_id(999);
    EXPECT_FALSE(cancel(invalid).ok());
    invalid = op;
    invalid.companion.__set_version(6);
    EXPECT_FALSE(cancel(invalid).ok());
    invalid = op;
    invalid.companion.__set_base_schema_hash(3334);
    EXPECT_FALSE(cancel(invalid).ok());
    for (auto* store : {dir.get(), second_dir.get()}) {
        // Never interpret missing in-memory maps as proof of absence on either disk.
        auto other = op.companion;
        other.tablet_schema.__set_schema_hash(5555);
        auto orphan = TabletMeta::create(other, TabletUid::gen_uid(), 0, 1, {{0, 0}});
        ASSERT_TRUE(orphan);
        ASSERT_TRUE(TabletMetaManager::save(store, 102, 5555, orphan).ok());
        EXPECT_FALSE(cancel(op).ok());
        auto retained = std::make_shared<TabletMeta>();
        ASSERT_TRUE(TabletMetaManager::get_meta(store, 102, 5555, retained).ok());
        EXPECT_EQ(orphan->tablet_uid(), retained->tablet_uid());
        ASSERT_TRUE(TabletMetaManager::remove(store, 102, 5555).ok());
        auto owner = std::make_shared<TabletMeta>();
        ASSERT_TRUE(TabletMetaManager::get_meta(store, 101, 3333, owner).ok());
        ASSERT_FALSE(owner->changelog_pair());
        const auto uid = owner->tablet_uid();
        auto replacement = std::make_shared<TabletMeta>(*owner);
        replacement->set_tablet_uid(TabletUid::gen_uid());
        ASSERT_TRUE(TabletMetaManager::save(store, 101, 3333, replacement).ok());
        EXPECT_FALSE(cancel(op).ok());
        ASSERT_TRUE(TabletMetaManager::save(store, 101, 3333, owner).ok());
        EXPECT_EQ(uid, owner->tablet_uid());
    }
    EXPECT_FALSE(mgr->get_tablet(101)->tablet_meta()->changelog_pair());
    ASSERT_TRUE(cancel(op).ok());
}

TEST_F(ChangelogPairManagerTest, EarlyMovedCancelRejectsUnrelatedReplacement) {
    // Identical logical IDs, paths and versions, but no migration linked these UIDs.
    op.__set_period_id(op.job_id);
    const auto original = mgr->get_tablet(101)->tablet_uid();
    ASSERT_TRUE(mgr->drop_tablet(101, 201, true).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(open_second_dir().ok());
    TChangelogPairRequest unrelated;
    ASSERT_TRUE(create_base(second_dir.get(), 456, 101, 201, 5, &unrelated).ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_NE(nullptr, mgr->get_tablet(101));
    ASSERT_NE(original, mgr->get_tablet(101)->tablet_uid());
    op.__set_action(Action::CANCEL);
    EXPECT_FALSE(fail_pair_put(op, 0).ok());
    for (auto* store : {dir.get(), second_dir.get()}) {
        auto owner = std::make_shared<TabletMeta>();
        ASSERT_TRUE(TabletMetaManager::get_meta(store, 101, 3333, owner).ok());
        EXPECT_FALSE(owner->changelog_pair());
    }
    EXPECT_EQ(nullptr, mgr->get_tablet(102, true));
}

TEST_F(ChangelogPairManagerTest, EarlyMovedCancelNeedsRetiredHeaderAfterColdLoad) {
    ASSERT_NO_FATAL_FAILURE(migrate_before_prepare());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(open_second_dir().ok());
    ASSERT_TRUE(second_dir->load().ok());
    ASSERT_NE(nullptr, mgr->get_tablet(101));
    EXPECT_FALSE(cancel(op).ok());
    EXPECT_FALSE(mgr->get_tablet(101)->tablet_meta()->changelog_pair());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(cancel(op).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(open_second_dir().ok());
    ASSERT_TRUE(second_dir->load().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(cancel(op).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    auto next = next_job();
    next.__set_period_id(next.job_id);
    next.__set_path_hash(second_dir->path_hash());
    ASSERT_TRUE(mgr->switch_changelog_pair(next).ok());
    EXPECT_FALSE(cancel(op).ok());
    EXPECT_NE(nullptr, mgr->get_tablet(103));
    ASSERT_TRUE(cancel(next).ok());
}

TEST_F(ChangelogPairManagerTest, LostCancelReplyAfterMigrationNeedsBothDurableOwners) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    const auto original = mgr->get_tablet(101)->tablet_uid();
    // The FE never received the response. Migration is permitted only after the sweep.
    ASSERT_TRUE(cancel(op).ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    ASSERT_EQ(nullptr, mgr->get_tablet(102, true));
    ASSERT_TRUE(open_second_dir().ok());
    {
        auto& engine = ExecEnv::GetInstance()->storage_engine().to_local();
        EngineStorageMigrationTask task(engine, mgr->get_tablet(101), second_dir.get());
        auto status = task.execute();
        ASSERT_TRUE(status.ok()) << status;
    }
    ASSERT_NE(nullptr, mgr->get_tablet(101));
    ASSERT_EQ(second_dir.get(), mgr->get_tablet(101)->data_dir());
    const auto migrated = mgr->get_tablet(101)->tablet_uid();
    ASSERT_NE(original, migrated);
    ASSERT_TRUE(cancel(op).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(open_second_dir().ok());
    ASSERT_TRUE(second_dir->load().ok());
    ASSERT_NE(nullptr, mgr->get_tablet(101));
    ASSERT_EQ(migrated, mgr->get_tablet(101)->tablet_uid());
    EXPECT_FALSE(cancel(op).ok()); // The original SHUTDOWN owner has not loaded yet.
    auto next = next_job();
    next.__set_path_hash(second_dir->path_hash());
    EXPECT_FALSE(mgr->switch_changelog_pair(next).ok());
    EXPECT_FALSE(cancel(next).ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(cancel(op).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    auto wrong = op;
    wrong.__set_job_id(op.job_id + 1);
    EXPECT_FALSE(cancel(wrong).ok());
    wrong = op;
    wrong.companion.__set_version(op.companion.version + 1);
    EXPECT_FALSE(cancel(wrong).ok());

    // A matching in-memory tag cannot override a changed fence on either disk.
    for (auto* store : {dir.get(), second_dir.get()}) {
        auto owner = std::make_shared<TabletMeta>();
        ASSERT_TRUE(TabletMetaManager::get_meta(store, 101, 3333, owner).ok());
        ASSERT_TRUE(owner->changelog_pair());
        const auto saved = *owner->changelog_pair();
        auto altered = saved;
        altered.set_phase(ChangelogPairPB::PREPARED);
        owner->set_changelog_pair(altered);
        ASSERT_TRUE(TabletMetaManager::save(store, 101, 3333, owner).ok());
        EXPECT_FALSE(cancel(op).ok());
        EXPECT_FALSE(mgr->switch_changelog_pair(next).ok());
        EXPECT_FALSE(cancel(next).ok());
        owner->set_changelog_pair(saved);
        ASSERT_TRUE(TabletMetaManager::save(store, 101, 3333, owner).ok());
        ASSERT_TRUE(cancel(op).ok());
        // A conflicting schema hash is not proof of an absent companion.
        ASSERT_TRUE(TabletMetaManager::save(store, 102, 5555, std::string("conflict")).ok());
        EXPECT_FALSE(cancel(op).ok());
        EXPECT_FALSE(mgr->switch_changelog_pair(next).ok());
        EXPECT_FALSE(cancel(next).ok());
        ASSERT_TRUE(TabletMetaManager::remove(store, 102, 5555).ok());
    }
    ASSERT_TRUE(advance(101, 6).ok());
    {
        // advance() only changes the in-memory version map. PREPARE now syncs
        // a separate receipt and is not a checkpoint for unrelated base rows.
        auto live = mgr->get_tablet(101);
        std::unique_lock lock(live->get_header_lock());
        live->save_meta();
    }
    ASSERT_TRUE(cancel(op).ok());
    EXPECT_EQ(migrated, mgr->get_tablet(101)->tablet_uid());
    EXPECT_EQ(Version(6, 6), mgr->get_tablet(101)->max_version());
    EXPECT_EQ(nullptr, mgr->get_tablet(102, true));

    // The new job uses the live disk, never a relabelled original CANCEL.
    next.companion.__set_version(6);
    auto stale = next;
    stale.__set_period_id(op.period_id);
    EXPECT_FALSE(mgr->switch_changelog_pair(stale).ok());
    EXPECT_FALSE(cancel(stale).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(next).ok());
    ASSERT_NE(nullptr, mgr->get_tablet(103));
    EXPECT_EQ(second_dir.get(), mgr->get_tablet(103)->data_dir());
    EXPECT_FALSE(cancel(op).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(open_second_dir().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(second_dir->load().ok());
    ASSERT_NE(nullptr, mgr->get_tablet(101));
    ASSERT_EQ(Version(6, 6), mgr->get_tablet(101)->max_version());
    auto successor = mgr->switch_changelog_pair(next);
    ASSERT_TRUE(successor.ok()) << successor;
    EXPECT_FALSE(cancel(op).ok());
    ASSERT_TRUE(cancel(next).ok());
    EXPECT_EQ(migrated, mgr->get_tablet(101)->tablet_uid());
    EXPECT_EQ(Version(6, 6), mgr->get_tablet(101)->max_version());
}

TEST_F(ChangelogPairManagerTest, CancelReplayAndSuccessorAfterTwoMigrations) {
    auto migrate = [&](DataDir* destination) {
        auto& engine = ExecEnv::GetInstance()->storage_engine().to_local();
        EngineStorageMigrationTask task(engine, mgr->get_tablet(101), destination);
        return task.execute();
    };
    ASSERT_TRUE(open_second_dir().ok());
    ASSERT_TRUE(open_extra_dir("third", third_dir).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(cancel(op).ok());
    std::string first_child;
    {
        auto child = std::make_shared<TabletMeta>();
        ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 102, 4444, child).ok());
        ASSERT_EQ(TabletState::TABLET_SHUTDOWN, child->tablet_state());
        child->serialize(&first_child);
    }
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    ASSERT_EQ(nullptr, mgr->get_tablet(102, true));
    ASSERT_TRUE(migrate(second_dir.get()).ok());

    // B needs its own cancellation and sweep before it can move to C.
    auto second = next_job();
    second.__set_path_hash(second_dir->path_hash());
    ASSERT_TRUE(mgr->switch_changelog_pair(second).ok());
    ASSERT_TRUE(cancel(second).ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    ASSERT_EQ(nullptr, mgr->get_tablet(103, true));
    ASSERT_TRUE(migrate(third_dir.get()).ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    ASSERT_NE(nullptr, mgr->get_tablet(101));
    ASSERT_EQ(third_dir.get(), mgr->get_tablet(101)->data_dir());
    const auto live_uid = mgr->get_tablet(101)->tablet_uid();
    for (auto* store : {dir.get(), second_dir.get()}) {
        auto old = std::make_shared<TabletMeta>();
        ASSERT_TRUE(TabletMetaManager::get_meta(store, 101, 3333, old).ok());
        ASSERT_EQ(TabletState::TABLET_SHUTDOWN, old->tablet_state());
        ASSERT_TRUE(old->changelog_pair());
        check_cancelled_identity(store == dir.get() ? op : second, *old->changelog_pair());
    }
    EXPECT_FALSE(cancel(op).ok());
    EXPECT_TRUE(cancel(second).ok());

    auto third = second;
    third.__set_job_id(13);
    third.__set_period_id(23);
    third.__set_path_hash(third_dir->path_hash());
    third.companion.__set_tablet_id(104);
    third.companion.__set_replica_id(204);

    // A cannot stand in for B, even though C carries B's cancellation.
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(open_second_dir().ok());
    ASSERT_TRUE(open_extra_dir("third", third_dir).ok());
    ASSERT_TRUE(third_dir->load().ok());
    ASSERT_TRUE(dir->load().ok());
    EXPECT_FALSE(cancel(second).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(third).ok());
    ASSERT_TRUE(second_dir->load().ok());
    ASSERT_TRUE(cancel(second).ok());

    // A must still prove cleanup, including the absence of other child schema hashes.
    ASSERT_TRUE(TabletMetaManager::save(dir.get(), 102, 5555, std::string("conflict")).ok());
    EXPECT_FALSE(cancel(second).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(third).ok());
    ASSERT_TRUE(TabletMetaManager::remove(dir.get(), 102, 5555).ok());
    ASSERT_TRUE(cancel(second).ok());

    // A shutdown child can still be queued even after the disk key has gone.
    auto delayed = mgr->load_tablet_from_meta(dir.get(), 102, 4444, first_child, false, false,
                                              false, false);
    ASSERT_TRUE(delayed.is<ErrorCode::TABLE_ALREADY_DELETED_ERROR>()) << delayed;
    EXPECT_FALSE(cancel(second).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(third).ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(104));
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(open_second_dir().ok());
    ASSERT_TRUE(open_extra_dir("third", third_dir).ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(second_dir->load().ok());
    ASSERT_TRUE(third_dir->load().ok());
    ASSERT_TRUE(cancel(second).ok());

    // A duplicate B is ambiguous even with an identical durable cancellation.
    auto copy = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(second_dir.get(), 101, 3333, copy).ok());
    std::string bytes;
    copy->serialize(&bytes);
    auto duplicate = mgr->load_tablet_from_meta(second_dir.get(), 101, 3333, bytes, false, false,
                                                false, false);
    ASSERT_TRUE(duplicate.is<ErrorCode::TABLE_ALREADY_DELETED_ERROR>()) << duplicate;
    EXPECT_FALSE(cancel(second).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(third).ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(104));

    // Reload the real headers in reverse order to discard the injected duplicate.
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(open_second_dir().ok());
    ASSERT_TRUE(open_extra_dir("third", third_dir).ok());
    ASSERT_TRUE(second_dir->load().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(third_dir->load().ok());
    ASSERT_TRUE(cancel(second).ok());
    EXPECT_FALSE(cancel(op).ok());
    // Reusing either A identifier must also fail in reverse load order.
    auto reused = third;
    reused.companion.__set_tablet_id(102);
    EXPECT_FALSE(mgr->switch_changelog_pair(reused).ok());
    reused = third;
    reused.companion.__set_replica_id(202);
    EXPECT_FALSE(mgr->switch_changelog_pair(reused).ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(104));
    ASSERT_TRUE(mgr->switch_changelog_pair(third).ok());
    ASSERT_NE(nullptr, mgr->get_tablet(104));
    EXPECT_EQ(third_dir.get(), mgr->get_tablet(104)->data_dir());
    EXPECT_FALSE(cancel(second).ok());
    EXPECT_EQ(live_uid, mgr->get_tablet(101)->tablet_uid());
    ASSERT_TRUE(cancel(third).ok());
}

TEST_F(ChangelogPairManagerTest, MigrationWaitsForInterruptedCancellationAndCompanionSweep) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    auto request = op;
    request.__set_action(Action::CANCEL);
    const auto uid = mgr->get_tablet(101)->tablet_uid();
    ASSERT_TRUE(fail_pair_put(request, 2).is<ErrorCode::IO_ERROR>());
    ASSERT_EQ(ChangelogPairPB::CANCELLED, mgr->get_tablet(101)->tablet_meta()->changelog_pair()->phase());
    ASSERT_EQ(TabletState::TABLET_RUNNING, mgr->get_tablet(102)->tablet_state());
    ASSERT_TRUE(open_second_dir().ok());
    {
        auto& engine = ExecEnv::GetInstance()->storage_engine().to_local();
        EngineStorageMigrationTask task(engine, mgr->get_tablet(101), second_dir.get());
        auto status = task.execute();
        ASSERT_FALSE(status.ok());
        EXPECT_NE(std::string::npos, status.to_string().find("companion cleanup pending")) << status;
    }
    EXPECT_EQ(dir.get(), mgr->get_tablet(101)->data_dir());
    EXPECT_EQ(uid, mgr->get_tablet(101)->tablet_uid());
    ASSERT_TRUE(advance(101, 6).ok());

    // The base can load first. The missing map entry alone proves nothing.
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(load(101, 3333).ok());
    ASSERT_EQ(nullptr, mgr->get_tablet(102));
    EXPECT_FALSE(mgr->check_cancelled_changelog_migration(mgr->get_tablet(101).get()).ok());
    ASSERT_TRUE(load(102, 4444).ok());
    ASSERT_TRUE(cancel(op).ok());
    ASSERT_EQ(nullptr, mgr->get_tablet(102));
    EXPECT_FALSE(mgr->check_cancelled_changelog_migration(mgr->get_tablet(101).get()).ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    ASSERT_EQ(nullptr, mgr->get_tablet(102, true));
    EXPECT_TRUE(mgr->check_cancelled_changelog_migration(mgr->get_tablet(101).get()).ok());
    EXPECT_EQ(uid, mgr->get_tablet(101)->tablet_uid());
}

TEST_F(ChangelogPairManagerTest, FailedCancelAndShutdownPutsRetrySameCompanionAfterReload) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    const auto uid = mgr->get_tablet(102)->tablet_uid();
    auto request = op;
    request.__set_action(Action::CANCEL);
    dir->set_capacity_for_test(100, 0);
    ASSERT_TRUE(fail_pair_put(request, 1).is<ErrorCode::IO_ERROR>());
    ASSERT_EQ(ChangelogPairPB::PREPARED, mgr->get_tablet(101)->tablet_meta()->changelog_pair()->phase());
    ASSERT_TRUE(fail_pair_put(request, 2).is<ErrorCode::IO_ERROR>());
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    EXPECT_EQ(TabletState::TABLET_RUNNING, mgr->get_tablet(102)->tablet_state());
    ASSERT_EQ(ChangelogPairPB::CANCELLED, mgr->get_tablet(101)->tablet_meta()->changelog_pair()->phase());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(load(101, 3333).ok());
    EXPECT_FALSE(cancel(op).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(next_job()).ok());
    ASSERT_TRUE(load(102, 4444).ok());
    EXPECT_EQ(uid, mgr->get_tablet(102)->tablet_uid());
    ASSERT_TRUE(fail_pair_put(request, 1).is<ErrorCode::IO_ERROR>());
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    EXPECT_EQ(uid, mgr->get_tablet(102)->tablet_uid());
    dir->set_capacity_for_test(100, 0);
    ASSERT_TRUE(cancel(op).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    ASSERT_EQ(nullptr, mgr->get_tablet(102, true));
    ASSERT_TRUE(cancel(op).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(next_job()).ok());
}

TEST_F(ChangelogPairManagerTest, CompanionTagAloneCannotRebuildBaseOwnership) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    const auto uid = mgr->get_tablet(102)->tablet_uid();
    // Fold and retire the independent intent before removing the only
    // remaining base evidence. The companion alone cannot authorize replay.
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    std::optional<ChangelogPreparationPB> pending;
    ASSERT_TRUE(TabletMetaManager::read_preparation(
                        dir.get(), 101, mgr->get_tablet(101)->tablet_uid().to_proto(), &pending)
                        .ok());
    ASSERT_FALSE(pending);
    auto incomplete = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 101, 3333, incomplete).ok());
    incomplete->set_changelog_pair(std::nullopt);
    ASSERT_TRUE(TabletMetaManager::save(dir.get(), 101, 3333, incomplete).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    EXPECT_FALSE(cancel(op).ok());
    EXPECT_FALSE(mgr->drop_tablet(102, 202, false).ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    EXPECT_EQ(uid, mgr->get_tablet(102)->tablet_uid());
    EXPECT_FALSE(mgr->get_tablet(101)->tablet_meta()->changelog_pair());
}

TEST_F(ChangelogPairManagerTest, RecoverIntentAndLostPublishReply) {
    // Crash after saving the intent but before the empty companion is registered.
    ChangelogPairPB intent;
    intent.set_job_id(11);
    intent.set_period_id(21);
    intent.set_base_tablet_id(101);
    intent.set_base_replica_id(201);
    intent.set_companion_tablet_id(102);
    intent.set_companion_replica_id(202);
    intent.set_schema_hash(4444);
    intent.set_path_hash(op.path_hash);
    intent.set_start_version(5);
    intent.set_phase(ChangelogPairPB::PREPARED);
    const auto uid = mgr->get_tablet(101)->tablet_uid();
    ASSERT_TRUE(save_intent(intent).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(load(101, 3333).ok());
    op.__set_action(Action::PUBLISH);
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    op.__set_action(Action::PREPARE);
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    const auto staged_uid = mgr->get_tablet(102)->tablet_uid();
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(load(101, 3333).ok());
    // An unloaded persisted companion must not be recreated over its own header.
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(load(102, 4444).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_EQ(staged_uid, mgr->get_tablet(102)->tablet_uid());
    op.__set_action(Action::PUBLISH);
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(load(102, 4444).ok());
    ASSERT_TRUE(load(101, 3333).ok());
    EXPECT_EQ(102, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
    // The decision is final. Do not require headroom again for a lost reply.
    dir->set_capacity_for_test(100, 0);
    EXPECT_TRUE(mgr->switch_changelog_pair(op).ok());
    op.__set_action(Action::CANCEL);
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    EXPECT_EQ(uid, mgr->get_tablet(101)->tablet_uid());
    EXPECT_EQ(staged_uid, mgr->get_tablet(102)->tablet_uid());
}

TEST_F(ChangelogPairManagerTest, CompanionLoadedFirstDoesNotProveBaseRetired) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    const auto uid = mgr->get_tablet(102)->tablet_uid();
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(load(102, 4444).ok());
    ASSERT_EQ(nullptr, mgr->get_tablet(101, true));
    EXPECT_FALSE(mgr->drop_tablet(102, 202, false).ok());
    EXPECT_FALSE(mgr->drop_tablet(102, 0, true).ok());
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    EXPECT_EQ(uid, mgr->get_tablet(102)->tablet_uid());
    ASSERT_TRUE(load(101, 3333).ok());
    EXPECT_FALSE(mgr->drop_tablet(102, 202, false).ok());
    ASSERT_TRUE(cancel(op).ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(102));
}

TEST_F(ChangelogPairManagerTest, RetiredBaseWithDifferentJobCannotAuthorizeGenericDrop) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    auto staged = mgr->get_tablet(102);
    ASSERT_NE(nullptr, staged);
    const auto original = *mgr->get_tablet(101)->tablet_meta()->changelog_pair();
    auto other = original;
    other.set_job_id(op.job_id + 1);
    ASSERT_TRUE(save_intent(other).ok());
    EXPECT_FALSE(mgr->drop_tablet(102, 202, false).ok());
    // A live owner with a conflicting header and preparation receipt cannot
    // retire. Restore its identity before exercising the shutdown-owner path.
    EXPECT_FALSE(mgr->drop_tablet(101, 201, true).ok());
    ASSERT_NE(nullptr, mgr->get_tablet(101));
    ASSERT_TRUE(save_intent(original).ok());
    auto dropped = mgr->drop_tablet(101, 201, true);
    ASSERT_TRUE(dropped.ok()) << dropped;
    ASSERT_EQ(nullptr, mgr->get_tablet(101));
    auto retired = mgr->get_tablet(101, true);
    ASSERT_NE(nullptr, retired);
    ASSERT_EQ(TabletState::TABLET_SHUTDOWN, retired->tablet_state());
    {
        std::unique_lock lock(retired->get_header_lock());
        ASSERT_TRUE(retired->tablet_meta()->save_changelog_pair(dir.get(), other).ok());
    }
    EXPECT_FALSE(mgr->drop_tablet(102, 202, false).ok());
    EXPECT_FALSE(mgr->drop_tablet(102, 0, true).ok());
    EXPECT_EQ(staged, mgr->get_tablet(102));
}

TEST_F(ChangelogPairManagerTest, QueuedGenericDropCannotRetireOwnedCompanion) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    auto original = mgr->get_tablet(102);
    ASSERT_NE(nullptr, original);
    EXPECT_FALSE(mgr->drop_tablet(102, 202, false).ok());
    EXPECT_FALSE(mgr->drop_tablet(102, 0, true).ok());
    EXPECT_EQ(original, mgr->get_tablet(102));
    ASSERT_TRUE(cancel(op).ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(102));
}

TEST_F(ChangelogPairManagerTest, ReportRespectsInterruptedCancelAndReplacementAfterRestart) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    const auto base_uid = mgr->get_tablet(101)->tablet_uid();
    const auto staged_uid = mgr->get_tablet(102)->tablet_uid();
    auto interrupted = *mgr->get_tablet(101)->tablet_meta()->changelog_pair();
    interrupted.set_phase(ChangelogPairPB::CANCELLED);
    ASSERT_TRUE(save_intent(interrupted).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    EXPECT_FALSE(mgr->drop_tablet(102, 202, false).ok());
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    ASSERT_EQ(staged_uid, mgr->get_tablet(102)->tablet_uid());
    std::map<TTabletId, TTablet> report;
    mgr->build_all_report_tablets_info(&report);
    EXPECT_EQ(1, report.count(101));
    EXPECT_EQ(0, report.count(102));

    ASSERT_TRUE(cancel(op).ok());
    ASSERT_TRUE(cancel(op).ok());
    auto next = next_job();
    ASSERT_TRUE(mgr->switch_changelog_pair(next).ok());
    const auto replacement_uid = mgr->get_tablet(103)->tablet_uid();
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(102, true));
    EXPECT_FALSE(cancel(op).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(next).ok());
    report.clear();
    mgr->build_all_report_tablets_info(&report);
    EXPECT_EQ(1, report.count(101));
    EXPECT_EQ(0, report.count(102));
    EXPECT_EQ(0, report.count(103));

    // PUBLISH updates only the base. The companion still carries its PREPARED tag.
    next.__set_action(Action::PUBLISH);
    ASSERT_TRUE(mgr->switch_changelog_pair(next).ok());
    report.clear();
    mgr->build_all_report_tablets_info(&report);
    EXPECT_EQ(1, report.count(101));
    EXPECT_EQ(1, report.count(103));
    EXPECT_EQ(base_uid, mgr->get_tablet(101)->tablet_uid());
    EXPECT_EQ(replacement_uid, mgr->get_tablet(103)->tablet_uid());
}

TEST_F(ChangelogPairManagerTest, ReportCannotBypassDurableRowsetVetoAfterRestart) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(persist_unlinked_rowset().ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    auto failure = cancel(op);
    ASSERT_NE(std::string::npos, failure.to_string().find("durable changelog rowset")) << failure;
    std::map<TTabletId, TTablet> report;
    mgr->build_all_report_tablets_info(&report);
    EXPECT_EQ(1, report.count(101));
    EXPECT_EQ(0, report.count(102));
    EXPECT_NE(nullptr, mgr->get_tablet(102));
}

TEST_F(ChangelogPairManagerTest, GenericDropKeepsUnlinkedCommittedRowsAfterBaseDrop) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(persist_unlinked_rowset().ok());
    ASSERT_TRUE(mgr->drop_tablet(101, 201, true).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_EQ(nullptr, mgr->get_tablet(101));
    auto staged = mgr->get_tablet(102);
    ASSERT_NE(nullptr, staged);
    for (int replica : {202, 0}) {
        auto status = mgr->drop_tablet(102, replica, true);
        EXPECT_NE(std::string::npos, status.to_string().find("durable changelog rowset")) << status;
        EXPECT_EQ(staged, mgr->get_tablet(102));
    }
}

TEST_F(ChangelogPairManagerTest, MigrationKeepsUnlinkedCommittedRowsAfterBaseDrop) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(persist_unlinked_rowset().ok());
    ASSERT_TRUE(mgr->drop_tablet(101, 201, true).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(open_second_dir().ok());
    ASSERT_EQ(nullptr, mgr->get_tablet(101));
    auto staged = mgr->get_tablet(102);
    ASSERT_NE(nullptr, staged);
    auto& engine = ExecEnv::GetInstance()->storage_engine().to_local();
    int64_t partition_id = 0;
    std::set<int64_t> txns;
    engine.txn_manager()->get_tablet_related_txns(102, staged->tablet_uid(), &partition_id, &txns);
    ASSERT_TRUE(txns.empty());

    EngineStorageMigrationTask task(engine, staged, second_dir.get());
    auto status = task.execute();
    ASSERT_FALSE(status.ok());
    EXPECT_NE(std::string::npos, status.to_string().find("durable changelog rowset")) << status;
    EXPECT_EQ(staged, mgr->get_tablet(102));
    EXPECT_EQ(dir.get(), staged->data_dir());
}

TEST_F(ChangelogPairManagerTest, GenericDropDefersOrphanUntilAttachedWriterRollsBack) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    auto base = mgr->get_tablet(101);
    auto staged = mgr->get_tablet(102);
    ASSERT_TRUE(prepare_writer(true).ok());
    ASSERT_TRUE(mgr->drop_tablet(101, 201, true).ok());
    auto status = mgr->drop_tablet(102, 202, false);
    EXPECT_NE(std::string::npos, status.to_string().find("attached to a transaction")) << status;
    EXPECT_EQ(staged, mgr->get_tablet(102));
    auto* txns = ExecEnv::GetInstance()->storage_engine().to_local().txn_manager();
    ASSERT_TRUE(txns->rollback_txn(456, *base, 73).ok());
    ASSERT_TRUE(mgr->drop_tablet(102, 202, false).ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(102));
}

TEST_F(ChangelogPairManagerTest, SweepKeepsShutdownOwnerUntilOrphanCanRetire) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    const auto uid = mgr->get_tablet(101)->tablet_uid();
    ASSERT_TRUE(mgr->drop_tablet(101, 201, true).ok());
    ASSERT_TRUE(open_store().ok());
    // A shutdown header joins the sweep list, not the live tablet map.
    ASSERT_FALSE(load(101, 3333).ok());
    ASSERT_NE(nullptr, mgr->get_tablet(101, true));
    ASSERT_EQ(nullptr, mgr->get_tablet(102, true));
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    ASSERT_NE(nullptr, mgr->get_tablet(101, true));
    EXPECT_EQ(uid, mgr->get_tablet(101, true)->tablet_uid());
    ASSERT_TRUE(load(102, 4444).ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    ASSERT_NE(nullptr, mgr->get_tablet(101, true));
    ASSERT_TRUE(mgr->drop_tablet(102, 202, false).ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    // If the owner was visited first, it must await the next sweep.
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(101, true));
    EXPECT_EQ(nullptr, mgr->get_tablet(102, true));
}

TEST_F(ChangelogPairManagerTest, LostRetiredOwnerReceiptDoesNotAuthorizeCompanionGc) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    const auto uid = mgr->get_tablet(102)->tablet_uid();
    ASSERT_TRUE(mgr->drop_tablet(101, 201, true).ok());
    // Simulate a previous version already sweeping the shutdown owner.
    ASSERT_TRUE(TabletMetaManager::remove(dir.get(), 101, 3333).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_EQ(nullptr, mgr->get_tablet(101, true));
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    EXPECT_FALSE(cancel(op).ok());
    EXPECT_FALSE(mgr->drop_tablet(102, 202, false).ok());
    EXPECT_FALSE(mgr->drop_tablet(102, 0, true).ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    EXPECT_EQ(uid, mgr->get_tablet(102)->tablet_uid());
}

TEST_F(ChangelogPairManagerTest, ShutdownSweepRetainsUnresolvedCommitAndOwnerAfterRestart) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(persist_unlinked_rowset().ok());
    ASSERT_TRUE(mgr->drop_tablet(101, 201, true).ok());
    auto stored = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 102, 4444, stored).ok());
    stored->set_tablet_state(TabletState::TABLET_SHUTDOWN);
    ASSERT_TRUE(TabletMetaManager::save(dir.get(), 102, 4444, stored).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_FALSE(load(102, 4444).ok());
    ASSERT_FALSE(load(101, 3333).ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    ASSERT_NE(nullptr, mgr->get_tablet(102, true));
    ASSERT_NE(nullptr, mgr->get_tablet(101, true));
    EXPECT_EQ(stored->tablet_uid(), mgr->get_tablet(102, true)->tablet_uid());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    EXPECT_NE(nullptr, mgr->get_tablet(102, true));
    EXPECT_NE(nullptr, mgr->get_tablet(101, true));
}

TEST_F(ChangelogPairManagerTest, DeferredShutdownCannotBeBypassedByPathGc) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(cancel(op).ok());
    auto saved = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 102, 4444, saved).ok());
    ASSERT_EQ(TabletState::TABLET_SHUTDOWN, saved->tablet_state());
    const auto path = mgr->get_tablet(102, true)->tablet_path();
    ASSERT_TRUE(TabletMetaManager::remove(dir.get(), 102, 4444).ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    mgr->try_delete_unused_tablet_path(dir.get(), 102, 4444, path,
                                       static_cast<int16_t>(saved->shard_id()));
    bool exists = false;
    ASSERT_TRUE(io::global_local_filesystem()->exists(path, &exists).ok());
    ASSERT_TRUE(exists);
    ASSERT_NE(nullptr, mgr->get_tablet(102, true));
    ASSERT_TRUE(TabletMetaManager::save(dir.get(), 102, 4444, saved).ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(102, true));
    EXPECT_TRUE(cancel(op).ok());
}

TEST_F(ChangelogPairManagerTest, PathGcDefersUnreadableUnloadedCompanion) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    const auto path = mgr->get_tablet(102)->tablet_path();
    auto saved = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 102, 4444, saved).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(load(101, 3333).ok());
    ASSERT_TRUE(TabletMetaManager::save(dir.get(), 102, 4444, std::string(1, '\xff')).ok());
    mgr->try_delete_unused_tablet_path(dir.get(), 102, 4444, path,
                                       static_cast<int16_t>(saved->shard_id()));
    bool exists = false;
    ASSERT_TRUE(io::global_local_filesystem()->exists(path, &exists).ok());
    ASSERT_TRUE(exists);
    EXPECT_FALSE(cancel(op).ok());
    ASSERT_TRUE(TabletMetaManager::save(dir.get(), 102, 4444, saved).ok());
    ASSERT_TRUE(load(102, 4444).ok());
    EXPECT_TRUE(cancel(op).ok());
}

TEST_F(ChangelogPairManagerTest, OrphanDropRetainsUnreceiptedDataAfterReload) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    auto write = op;
    write.companion.__set_base_tablet_id(102);
    History history;
    history.keys = {123};
    ASSERT_TRUE(write_history(write, &history).ok());
    ASSERT_TRUE(mgr->drop_tablet(101, 201, true).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    EXPECT_FALSE(mgr->drop_tablet(102, 202, false).ok());
    EXPECT_FALSE(mgr->drop_tablet(102, 0, true).ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    EXPECT_EQ(history.uid, mgr->get_tablet(102)->tablet_uid());
    EXPECT_EQ(1, mgr->get_tablet(102)->num_rows());
    EXPECT_NE(nullptr, mgr->get_tablet(101, true));
}

TEST_F(ChangelogPairManagerTest, OrphanDropAcceptsInstalledPrivateEventsAfterReload) {
    ASSERT_NO_FATAL_FAILURE(check_published_source(true, false, false, true, true, true));
    ASSERT_TRUE(mgr->drop_tablet(101, 201, true).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(load(102, 4444).ok());
    EXPECT_FALSE(mgr->drop_tablet(102, 202, false).ok());
    ASSERT_FALSE(load(101, 3333).ok());
    ASSERT_EQ(2, mgr->get_tablet(102)->num_rows());
    ASSERT_TRUE(mgr->drop_tablet(102, 202, false).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(102, true));
    EXPECT_EQ(nullptr, mgr->get_tablet(101, true));
}

TEST_F(ChangelogPairManagerTest, CancelAndOrphanDropRejectForeignDiskReceipt) {
    ASSERT_NO_FATAL_FAILURE(check_published_source(true, false, false, true, true, true));
    TabletMetaPB disk;
    ASSERT_NO_FATAL_FAILURE(private_header(&disk));
    auto bad = disk;
    private_event(&bad)->mutable_staged_event()->mutable_pair()->set_job_id(op.job_id + 1);
    ASSERT_TRUE(store_companion(bad).ok());
    // The map still holds the good receipt. It must not overwrite the foreign one.
    EXPECT_FALSE(cancel(op).ok());
    ASSERT_EQ(ChangelogPairPB::PREPARED, mgr->get_tablet(101)->tablet_meta()->changelog_pair()->phase());
    ASSERT_TRUE(mgr->drop_tablet(101, 201, true).ok());
    EXPECT_FALSE(mgr->drop_tablet(102, 202, false).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    EXPECT_FALSE(mgr->drop_tablet(102, 0, true).ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    EXPECT_EQ(2, mgr->get_tablet(102)->num_rows());
    EXPECT_NE(nullptr, mgr->get_tablet(101, true));
}

TEST_F(ChangelogPairManagerTest, ShutdownReplayRejectsDifferentSourceUidAndRetriesExactReceipt) {
    ASSERT_NO_FATAL_FAILURE(check_published_source(true, false, false, true, true, true));
    ASSERT_TRUE(cancel(op).ok());
    TabletMetaPB disk;
    ASSERT_NO_FATAL_FAILURE(private_header(&disk));
    ASSERT_EQ(PB_SHUTDOWN, disk.tablet_state());
    auto bad = disk;
    auto* uid = private_event(&bad)->mutable_staged_event()->mutable_source()->mutable_tablet_uid();
    uid->set_lo(uid->lo() ^ 1);
    ASSERT_TRUE(store_companion(bad).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(load(101, 3333).ok());
    EXPECT_FALSE(cancel(op).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(next_job()).ok());
    ASSERT_FALSE(load(102, 4444).ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    ASSERT_NE(nullptr, mgr->get_tablet(102, true));
    ASSERT_TRUE(store_companion(disk).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(cancel(op).ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(102, true));
    EXPECT_TRUE(mgr->switch_changelog_pair(next_job()).ok());
}

TEST_F(ChangelogPairManagerTest, ShutdownSweepChecksRawDuplicateAndStaleRows) {
    ASSERT_NO_FATAL_FAILURE(check_published_source(true, false, false, true, true, true));
    ASSERT_TRUE(cancel(op).ok());
    TabletMetaPB disk;
    ASSERT_NO_FATAL_FAILURE(private_header(&disk));
    for (bool stale : {false, true}) {
        auto bad = disk;
        auto* extra = stale ? bad.add_stale_rs_metas() : bad.add_rs_metas();
        extra->CopyFrom(*private_event(&disk));
        extra->clear_staged_event();
        ASSERT_TRUE(store_companion(bad).ok());
        ASSERT_TRUE(open_store().ok());
        ASSERT_TRUE(load(101, 3333).ok());
        // load() serializes a normalized TabletMeta, which can hide duplicate versions.
        ASSERT_FALSE(load(102, 4444).ok());
        EXPECT_FALSE(cancel(op).ok());
        ASSERT_TRUE(mgr->start_trash_sweep().ok());
        EXPECT_NE(nullptr, mgr->get_tablet(102, true));
    }
}

TEST_F(ChangelogPairManagerTest, StandaloneVisibleRowCannotAuthorizePrivateOrphanDropOrSweep) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    auto staged = mgr->get_tablet(102);
    RowsetMeta row;
    row.set_tablet_id(102);
    row.set_tablet_uid(staged->tablet_uid());
    row.set_partition_id(456);
    row.set_version(Version(6, 6));
    row.set_rowset_state(VISIBLE);
    row.set_num_rows(1);
    row.set_rowset_id(ExecEnv::GetInstance()->storage_engine().to_local().next_rowset_id());
    ASSERT_TRUE(RowsetMetaManager::save(dir->get_meta(), staged->tablet_uid(), row.rowset_id(),
                                        row.get_rowset_pb()).ok());
    staged.reset();
    ASSERT_TRUE(mgr->drop_tablet(101, 201, true).ok());
    EXPECT_FALSE(mgr->drop_tablet(102, 0, true).ok());
    auto meta = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 102, 4444, meta).ok());
    meta->set_tablet_state(TabletState::TABLET_SHUTDOWN);
    ASSERT_TRUE(TabletMetaManager::save(dir.get(), 102, 4444, meta).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_FALSE(load(101, 3333).ok());
    ASSERT_FALSE(load(102, 4444).ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    EXPECT_NE(nullptr, mgr->get_tablet(102, true));
    EXPECT_NE(nullptr, mgr->get_tablet(101, true));
}

TEST_F(ChangelogPairManagerTest, MissingPairTagDoesNotConvertPrivateEventsToLegacyHistory) {
    ASSERT_NO_FATAL_FAILURE(check_published_source(true, false, false, true, true, true));
    TabletMetaPB disk;
    ASSERT_NO_FATAL_FAILURE(private_header(&disk));
    disk.clear_changelog_pair();
    ASSERT_TRUE(store_companion(disk).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(load(102, 4444).ok());
    EXPECT_FALSE(mgr->drop_tablet(102, 0, true).ok());
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    disk.set_tablet_state(PB_SHUTDOWN);
    ASSERT_TRUE(store_companion(disk).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_FALSE(load(102, 4444).ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    EXPECT_NE(nullptr, mgr->get_tablet(102, true));
}

TEST_F(ChangelogPairManagerTest, PathGcProtectsHeaderOnlyEventWithAnOlderLoadedMap) {
    ASSERT_NO_FATAL_FAILURE(check_published_source(true, false, false, true, true, true));
    TabletMetaPB disk;
    ASSERT_NO_FATAL_FAILURE(private_header(&disk));
    const auto path = mgr->get_tablet(102)->tablet_path() + "/";
    const auto segment = path + private_event(&disk)->rowset_id_v2() + "_0.dat";
    bool exists = false;
    auto fs = io::global_local_filesystem();
    ASSERT_TRUE(fs->exists(segment, &exists).ok());
    ASSERT_TRUE(exists);
    auto older = disk;
    older.mutable_rs_metas()->DeleteSubrange(older.rs_metas(0).has_staged_event() ? 0 : 1, 1);
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(mgr->load_tablet_from_meta(dir.get(), 102, 4444, older.SerializeAsString(), false).ok());
    ASSERT_EQ(Version(0, 5), mgr->get_tablet(102)->max_version());
    auto& engine = ExecEnv::GetInstance()->storage_engine().to_local();
    const auto unused = path + engine.next_rowset_id().to_string() + "_0.dat";
    ASSERT_TRUE(std::ofstream(unused).good());
    ASSERT_TRUE(TabletMetaManager::save(dir.get(), 102, 4444, std::string(1, '\xff')).ok());
    dir->perform_path_gc();
    ASSERT_TRUE(fs->exists(segment, &exists).ok());
    EXPECT_TRUE(exists);
    ASSERT_TRUE(fs->exists(unused, &exists).ok());
    EXPECT_TRUE(exists);
    ASSERT_TRUE(store_companion(disk).ok());
    dir->perform_path_gc();
    ASSERT_TRUE(fs->exists(segment, &exists).ok());
    EXPECT_TRUE(exists);
    ASSERT_TRUE(fs->exists(unused, &exists).ok());
    EXPECT_FALSE(exists);
}

TEST_F(ChangelogPairManagerTest, PublishedDropStillSweepsOrdinaryVisibleHistory) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    op.__set_action(Action::PUBLISH);
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    auto write = op;
    write.companion.__set_base_tablet_id(102);
    History history;
    history.keys = {123};
    ASSERT_TRUE(write_history(write, &history).ok());
    ASSERT_TRUE(mgr->drop_tablet(101, 201, true).ok());
    ASSERT_TRUE(mgr->drop_tablet(102, 202, false).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    ASSERT_TRUE(mgr->start_trash_sweep().ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(102, true));
    EXPECT_EQ(nullptr, mgr->get_tablet(101, true));
}

TEST_F(ChangelogPairManagerTest, ReportKeepsOrphanedCompanionVisible) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(mgr->drop_tablet(101, 201, true).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(dir->load().ok());
    ASSERT_EQ(nullptr, mgr->get_tablet(101));
    ASSERT_NE(nullptr, mgr->get_tablet(102));
    std::map<TTabletId, TTablet> report;
    mgr->build_all_report_tablets_info(&report);
    EXPECT_EQ(1, report.count(102));
    EXPECT_TRUE(mgr->drop_tablet(102, 202, false).ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(102));
}

TEST_F(ChangelogPairManagerTest, FinishInterruptedCancelBeforeNewJob) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    // Stop between writing CANCELLED and marking the old companion SHUTDOWN.
    auto cancelled = *mgr->get_tablet(101)->tablet_meta()->changelog_pair();
    cancelled.set_phase(ChangelogPairPB::CANCELLED);
    ASSERT_TRUE(save_intent(cancelled).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(load(101, 3333).ok());
    auto next = next_job();
    op.__set_action(Action::CANCEL);
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    EXPECT_FALSE(mgr->switch_changelog_pair(next).ok());
    ASSERT_TRUE(load(102, 4444).ok());
    ASSERT_FALSE(mgr->switch_changelog_pair(next).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_EQ(nullptr, mgr->get_tablet(102));
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(load(101, 3333).ok());
    auto old = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 102, 4444, old).ok());
    EXPECT_EQ(TabletState::TABLET_SHUTDOWN, old->tablet_state());
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(next).ok());
    const auto replacement = mgr->get_tablet(103);
    ASSERT_NE(nullptr, replacement);
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    op.__set_action(Action::PUBLISH);
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    next.__set_action(Action::PUBLISH);
    ASSERT_TRUE(mgr->switch_changelog_pair(next).ok());
    EXPECT_EQ(replacement, mgr->get_tablet(103));
    EXPECT_EQ(103, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
}

TEST_F(ChangelogPairManagerTest, RejectDuplicateReplicaId) {
    auto invalid = op;
    invalid.companion.__set_replica_id(op.base_replica_id);
    EXPECT_FALSE(mgr->switch_changelog_pair(invalid).ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(102));
}

TEST_F(ChangelogPairManagerTest, RejectWrongOwnerAndLegacyAdoption) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    const auto companion = mgr->get_tablet(102);
    for (auto action : {Action::PREPARE, Action::PUBLISH, Action::CANCEL}) {
        auto wrong = op;
        wrong.__set_action(action);
        wrong.__set_job_id(12);
        EXPECT_FALSE(mgr->switch_changelog_pair(wrong).ok());
        wrong.__set_job_id(11);
        wrong.__set_period_id(22);
        EXPECT_FALSE(mgr->switch_changelog_pair(wrong).ok());
        wrong.__set_period_id(21);
        wrong.companion.__set_replica_id(203);
        EXPECT_FALSE(mgr->switch_changelog_pair(wrong).ok());
    }
    // A delayed legacy CREATE targets a different data tablet on the same disk.
    auto other = op.companion;
    other.__isset.base_tablet_id = false;
    other.__set_tablet_role(TTabletRole::TABLET_ROLE_DATA);
    other.__set_tablet_id(105);
    other.__set_replica_id(205);
    RuntimeProfile profile("LegacyCreate");
    ASSERT_TRUE(mgr->create_tablet(other, {dir.get()}, &profile).ok());
    auto legacy = op.companion;
    legacy.__set_base_tablet_id(105);
    legacy.__set_base_schema_hash(4444);
    EXPECT_FALSE(mgr->create_tablet(legacy, {dir.get()}, &profile).ok());
    EXPECT_EQ(0, mgr->get_tablet(105)->tablet_meta()->changelog_tablet_id());
    EXPECT_EQ(0, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
    EXPECT_EQ(companion, mgr->get_tablet(102));
}

TEST_F(ChangelogPairManagerTest, RejectRelocatedCompanionEvenWithMatchingTag) {
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    auto moved = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(dir.get(), 102, 4444, moved).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(load(101, 3333).ok());
    ASSERT_TRUE(open_second_dir().ok());
    auto& other = *second_dir;
    ASSERT_NE(dir->path_hash(), other.path_hash());
    std::string bytes;
    moved->serialize(&bytes);
    auto path = other.get_absolute_tablet_path(moved->shard_id(), 102, 4444);
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(path).ok());
    // A clone must not assign a new UID to a prepared companion. A cold load
    // can still find the original header on a different disk.
    auto clone = mgr->load_tablet_from_meta(&other, 102, 4444, bytes, true);
    ASSERT_TRUE(clone.is<ErrorCode::ABORTED>()) << clone;
    ASSERT_EQ(nullptr, mgr->get_tablet(102));
    ASSERT_TRUE(TabletMetaManager::save(&other, 102, 4444, bytes).ok());
    auto disk = std::make_shared<TabletMeta>();
    ASSERT_TRUE(TabletMetaManager::get_meta(&other, 102, 4444, disk).ok());
    ASSERT_EQ(moved->tablet_uid(), disk->tablet_uid());
    disk->serialize(&bytes);
    auto loaded = mgr->load_tablet_from_meta(&other, 102, 4444, bytes, false);
    ASSERT_TRUE(loaded.ok()) << loaded;
    const auto relocated = mgr->get_tablet(102);
    ASSERT_NE(nullptr, relocated);
    ASSERT_EQ(&other, relocated->data_dir());
    ASSERT_EQ(moved->tablet_uid(), relocated->tablet_uid());
    expect_relocated_companion_rejected(relocated);
    EXPECT_FALSE(mgr->drop_tablet(102, 202, false).ok());
    EXPECT_EQ(relocated, mgr->get_tablet(102));
}

TEST_F(ChangelogPairManagerTest, CancelBeforePrepareSurvivesReopen) {
    op.__set_action(Action::CANCEL);
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(load(101, 3333).ok());
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
    op.__set_action(Action::PREPARE);
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(102));
    auto next = next_job();
    next.companion.__set_tablet_id(105); // Same manager shard as 101.
    ASSERT_TRUE(mgr->switch_changelog_pair(next).ok());
    op.__set_action(Action::CANCEL);
    EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    next.__set_action(Action::PUBLISH);
    ASSERT_TRUE(mgr->switch_changelog_pair(next).ok());
    EXPECT_EQ(105, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
}

TEST_F(ChangelogPairManagerTest, LegacyRetryKeepsOriginalPair) {
    RuntimeProfile profile("LegacyRetry");
    ASSERT_TRUE(mgr->create_tablet(op.companion, {dir.get()}, &profile).ok());
    const auto uid = mgr->get_tablet(102)->tablet_uid();
    ASSERT_TRUE(open_store().ok());
    ASSERT_TRUE(load(101, 3333).ok());
    ASSERT_TRUE(load(102, 4444).ok());
    ASSERT_TRUE(mgr->create_tablet(op.companion, {dir.get()}, &profile).ok());
    for (auto action : {Action::PREPARE, Action::PUBLISH, Action::CANCEL}) {
        op.__set_action(action);
        EXPECT_FALSE(mgr->switch_changelog_pair(op).ok());
    }
    EXPECT_FALSE(mgr->switch_changelog_pair(next_job()).ok());
    EXPECT_EQ(102, mgr->get_tablet(101)->tablet_meta()->changelog_tablet_id());
    EXPECT_EQ(uid, mgr->get_tablet(102)->tablet_uid());
    EXPECT_FALSE(mgr->get_tablet(101)->tablet_meta()->changelog_pair());
}

TEST_F(ChangelogPairManagerTest, RejectInvalidLocationAndMissingFields) {
    auto wrong = op;
    wrong.companion.__set_storage_medium(TStorageMedium::SSD);
    ASSERT_EQ(TStorageMedium::HDD, dir->storage_medium());
    EXPECT_FALSE(mgr->switch_changelog_pair(wrong).ok());
    wrong = op;
    wrong.__isset.path_hash = false;
    EXPECT_FALSE(mgr->switch_changelog_pair(wrong).ok());
    wrong = op;
    wrong.companion.__set_base_schema_hash(4444);
    EXPECT_FALSE(mgr->switch_changelog_pair(wrong).ok());
    wrong = op;
    wrong.companion.__set_partition_id(457);
    EXPECT_FALSE(mgr->switch_changelog_pair(wrong).ok());
    wrong = op;
    wrong.__isset.action = false;
    EXPECT_FALSE(mgr->switch_changelog_pair(wrong).ok());
    EXPECT_EQ(nullptr, mgr->get_tablet(102));
    EXPECT_FALSE(mgr->get_tablet(101)->tablet_meta()->changelog_pair());
    ASSERT_TRUE(mgr->switch_changelog_pair(op).ok());
}

TEST_F(TabletMgrTest, CreateTablet) {
    TColumnType col_type;
    col_type.__set_type(TPrimitiveType::SMALLINT);
    TColumn col1;
    col1.__set_column_name("col1");
    col1.__set_column_type(col_type);
    col1.__set_is_key(true);
    std::vector<TColumn> cols;
    cols.push_back(col1);
    TTabletSchema tablet_schema;
    tablet_schema.__set_short_key_column_count(1);
    tablet_schema.__set_schema_hash(3333);
    tablet_schema.__set_keys_type(TKeysType::AGG_KEYS);
    tablet_schema.__set_storage_type(TStorageType::COLUMN);
    tablet_schema.__set_columns(cols);
    TCreateTabletReq create_tablet_req;
    create_tablet_req.__set_tablet_schema(tablet_schema);
    create_tablet_req.__set_tablet_id(111);
    create_tablet_req.__set_version(2);
    std::vector<DataDir*> data_dirs;
    data_dirs.push_back(_data_dir);
    RuntimeProfile profile("CreateTablet");
    Status create_st = _tablet_mgr->create_tablet(create_tablet_req, data_dirs, &profile);
    EXPECT_TRUE(create_st == Status::OK());
    TabletSharedPtr tablet = _tablet_mgr->get_tablet(111);
    EXPECT_TRUE(tablet != nullptr);
    // check dir exist
    bool dir_exist = false;
    EXPECT_TRUE(io::global_local_filesystem()->exists(tablet->tablet_path(), &dir_exist).ok());
    EXPECT_TRUE(dir_exist);
    // check meta has this tablet
    TabletMetaSharedPtr new_tablet_meta(new TabletMeta());
    Status check_meta_st = TabletMetaManager::get_meta(_data_dir, 111, 3333, new_tablet_meta);
    EXPECT_TRUE(check_meta_st == Status::OK());

    // retry create should be successfully
    create_st = _tablet_mgr->create_tablet(create_tablet_req, data_dirs, &profile);
    EXPECT_TRUE(create_st == Status::OK());

    Status drop_st = _tablet_mgr->drop_tablet(111, create_tablet_req.replica_id, false);
    EXPECT_TRUE(drop_st == Status::OK());
    tablet.reset();
    Status trash_st = _tablet_mgr->start_trash_sweep();
    EXPECT_TRUE(trash_st == Status::OK());
}

TEST_F(TabletMgrTest, CreateTabletWithSequence) {
    std::vector<TColumn> cols;
    TColumn col1;
    col1.column_type.type = TPrimitiveType::SMALLINT;
    col1.__set_column_name("col1");
    col1.__set_is_key(true);
    cols.push_back(col1);

    TColumn col2;
    col2.column_type.type = TPrimitiveType::INT;
    col2.__set_column_name(SEQUENCE_COL);
    col2.__set_is_key(false);
    col2.__set_aggregation_type(TAggregationType::REPLACE);
    cols.push_back(col2);

    TColumn col3;
    col3.column_type.type = TPrimitiveType::INT;
    col3.__set_column_name("v1");
    col3.__set_is_key(false);
    col3.__set_aggregation_type(TAggregationType::REPLACE);
    cols.push_back(col3);

    RuntimeProfile profile("CreateTablet");
    TTabletSchema tablet_schema;
    tablet_schema.__set_short_key_column_count(1);
    tablet_schema.__set_schema_hash(3333);
    tablet_schema.__set_keys_type(TKeysType::UNIQUE_KEYS);
    tablet_schema.__set_storage_type(TStorageType::COLUMN);
    tablet_schema.__set_columns(cols);
    tablet_schema.__set_sequence_col_idx(1);
    TCreateTabletReq create_tablet_req;
    create_tablet_req.__set_tablet_schema(tablet_schema);
    create_tablet_req.__set_tablet_id(111);
    create_tablet_req.__set_version(2);
    std::vector<DataDir*> data_dirs;
    data_dirs.push_back(_data_dir);
    Status create_st = _tablet_mgr->create_tablet(create_tablet_req, data_dirs, &profile);
    EXPECT_TRUE(create_st == Status::OK());

    TabletSharedPtr tablet = _tablet_mgr->get_tablet(111);
    EXPECT_TRUE(tablet != nullptr);
    // check dir exist
    bool dir_exist = false;
    EXPECT_TRUE(io::global_local_filesystem()->exists(tablet->tablet_path(), &dir_exist).ok());
    EXPECT_TRUE(dir_exist);
    // check meta has this tablet
    TabletMetaSharedPtr new_tablet_meta(new TabletMeta());
    Status check_meta_st = TabletMetaManager::get_meta(_data_dir, 111, 3333, new_tablet_meta);
    EXPECT_TRUE(check_meta_st == Status::OK());

    Status drop_st = _tablet_mgr->drop_tablet(111, create_tablet_req.replica_id, false);
    EXPECT_TRUE(drop_st == Status::OK());
    tablet.reset();
    Status trash_st = _tablet_mgr->start_trash_sweep();
    EXPECT_TRUE(trash_st == Status::OK());
}

TEST_F(TabletMgrTest, DropTablet) {
    RuntimeProfile profile("CreateTablet");
    TColumnType col_type;
    col_type.__set_type(TPrimitiveType::SMALLINT);
    TColumn col1;
    col1.__set_column_name("col1");
    col1.__set_column_type(col_type);
    col1.__set_is_key(true);
    std::vector<TColumn> cols;
    cols.push_back(col1);
    TTabletSchema tablet_schema;
    tablet_schema.__set_short_key_column_count(1);
    tablet_schema.__set_schema_hash(3333);
    tablet_schema.__set_keys_type(TKeysType::AGG_KEYS);
    tablet_schema.__set_storage_type(TStorageType::COLUMN);
    tablet_schema.__set_columns(cols);
    TCreateTabletReq create_tablet_req;
    create_tablet_req.__set_tablet_schema(tablet_schema);
    create_tablet_req.__set_tablet_id(111);
    create_tablet_req.__set_version(2);
    std::vector<DataDir*> data_dirs;
    data_dirs.push_back(_data_dir);
    Status create_st = _tablet_mgr->create_tablet(create_tablet_req, data_dirs, &profile);
    EXPECT_TRUE(create_st == Status::OK());
    TabletSharedPtr tablet = _tablet_mgr->get_tablet(111);
    EXPECT_TRUE(tablet != nullptr);

    // drop unexist tablet will be success
    Status drop_st = _tablet_mgr->drop_tablet(1121, create_tablet_req.replica_id, false);
    EXPECT_TRUE(drop_st == Status::OK());
    tablet = _tablet_mgr->get_tablet(111);
    EXPECT_TRUE(tablet != nullptr);

    // drop exist tablet will be success
    drop_st = _tablet_mgr->drop_tablet(111, create_tablet_req.replica_id, false);
    EXPECT_TRUE(drop_st == Status::OK());
    tablet = _tablet_mgr->get_tablet(111);
    EXPECT_TRUE(tablet == nullptr);
    tablet = _tablet_mgr->get_tablet(111, true);
    EXPECT_TRUE(tablet != nullptr);

    // check dir exist
    std::string tablet_path = tablet->tablet_path();
    bool dir_exist = false;
    EXPECT_TRUE(io::global_local_filesystem()->exists(tablet_path, &dir_exist).ok());
    EXPECT_TRUE(dir_exist);

    // do trash sweep, tablet will not be garbage collected
    // because tablet ptr referenced it
    Status trash_st = _tablet_mgr->start_trash_sweep();
    EXPECT_TRUE(trash_st == Status::OK());
    tablet = _tablet_mgr->get_tablet(111, true);
    EXPECT_TRUE(tablet != nullptr);
    EXPECT_TRUE(io::global_local_filesystem()->exists(tablet_path, &dir_exist).ok());
    EXPECT_TRUE(dir_exist);

    // reset tablet ptr
    tablet.reset();
    trash_st = _tablet_mgr->start_trash_sweep();
    EXPECT_TRUE(trash_st == Status::OK());
    tablet = _tablet_mgr->get_tablet(111, true);
    EXPECT_TRUE(tablet == nullptr);
    EXPECT_TRUE(io::global_local_filesystem()->exists(tablet_path, &dir_exist).ok());
    EXPECT_FALSE(dir_exist);
}

TEST_F(TabletMgrTest, GetRowsetId) {
    // normal case
    {
        std::string path = _engine_data_path + "/data/0/15007/368169781";
        TTabletId tid;
        TSchemaHash schema_hash;
        EXPECT_TRUE(_tablet_mgr->get_tablet_id_and_schema_hash_from_path(path, &tid, &schema_hash));
        EXPECT_EQ(15007, tid);
        EXPECT_EQ(368169781, schema_hash);
    }
    {
        std::string path = _engine_data_path + "/data/0/15007/368169781/";
        TTabletId tid;
        TSchemaHash schema_hash;
        EXPECT_TRUE(_tablet_mgr->get_tablet_id_and_schema_hash_from_path(path, &tid, &schema_hash));
        EXPECT_EQ(15007, tid);
        EXPECT_EQ(368169781, schema_hash);
    }
    // normal case
    {
        std::string path =
                _engine_data_path +
                "/data/0/15007/368169781/020000000000000100000000000000020000000000000003_0_0.dat";
        TTabletId tid;
        TSchemaHash schema_hash;
        EXPECT_TRUE(_tablet_mgr->get_tablet_id_and_schema_hash_from_path(path, &tid, &schema_hash));
        EXPECT_EQ(15007, tid);
        EXPECT_EQ(368169781, schema_hash);

        RowsetId id;
        EXPECT_TRUE(_tablet_mgr->get_rowset_id_from_path(path, &id));
        EXPECT_EQ(2UL << 56 | 1, id.hi);
        EXPECT_EQ(2, id.mi);
        EXPECT_EQ(3, id.lo);
    }
    // empty tablet directory
    {
        std::string path = _engine_data_path + "/data/0/15007";
        TTabletId tid;
        TSchemaHash schema_hash;
        EXPECT_TRUE(_tablet_mgr->get_tablet_id_and_schema_hash_from_path(path, &tid, &schema_hash));
        EXPECT_EQ(15007, tid);
        EXPECT_EQ(0, schema_hash);

        RowsetId id;
        EXPECT_FALSE(_tablet_mgr->get_rowset_id_from_path(path, &id));
    }
    // empty tablet directory
    {
        std::string path = _engine_data_path + "/data/0/15007/";
        TTabletId tid;
        TSchemaHash schema_hash;
        EXPECT_TRUE(_tablet_mgr->get_tablet_id_and_schema_hash_from_path(path, &tid, &schema_hash));
        EXPECT_EQ(15007, tid);
        EXPECT_EQ(0, schema_hash);
    }
    // empty tablet directory
    {
        std::string path = _engine_data_path + "/data/0/15007abc";
        TTabletId tid;
        TSchemaHash schema_hash;
        EXPECT_FALSE(
                _tablet_mgr->get_tablet_id_and_schema_hash_from_path(path, &tid, &schema_hash));
    }
    // not match pattern
    {
        std::string path =
                _engine_data_path +
                "/data/0/15007/123abc/020000000000000100000000000000020000000000000003_0_0.dat";
        TTabletId tid;
        TSchemaHash schema_hash;
        EXPECT_FALSE(
                _tablet_mgr->get_tablet_id_and_schema_hash_from_path(path, &tid, &schema_hash));

        RowsetId id;
        EXPECT_FALSE(_tablet_mgr->get_rowset_id_from_path(path, &id));
    }
}

TEST_F(TabletMgrTest, FindTabletWithCompact) {
    auto create_tablet = [this](int64_t tablet_id, int rowset_size,
                                std::string_view compaction_policy = CUMULATIVE_SIZE_BASED_POLICY) {
        std::vector<TColumn> cols;
        TColumn col1;
        col1.column_type.type = TPrimitiveType::SMALLINT;
        col1.__set_column_name("col1");
        col1.__set_is_key(true);
        cols.push_back(col1);

        TColumn col2;
        col2.column_type.type = TPrimitiveType::INT;
        col2.__set_column_name(SEQUENCE_COL);
        col2.__set_is_key(false);
        col2.__set_aggregation_type(TAggregationType::REPLACE);
        cols.push_back(col2);

        TColumn col3;
        col3.column_type.type = TPrimitiveType::INT;
        col3.__set_column_name("v1");
        col3.__set_is_key(false);
        col3.__set_aggregation_type(TAggregationType::REPLACE);
        cols.push_back(col3);

        RuntimeProfile profile("CreateTablet");
        TTabletSchema tablet_schema;
        tablet_schema.__set_short_key_column_count(1);
        tablet_schema.__set_schema_hash(3333);
        tablet_schema.__set_keys_type(TKeysType::UNIQUE_KEYS);
        tablet_schema.__set_storage_type(TStorageType::COLUMN);
        tablet_schema.__set_columns(cols);
        tablet_schema.__set_sequence_col_idx(1);
        TCreateTabletReq create_tablet_req;
        create_tablet_req.__set_tablet_schema(tablet_schema);
        create_tablet_req.__set_tablet_id(tablet_id);
        create_tablet_req.__set_version(1);
        create_tablet_req.__set_replica_id(tablet_id * 10);
        create_tablet_req.__set_compaction_policy(std::string(compaction_policy));
        if (compaction_policy == CUMULATIVE_TIME_SERIES_POLICY) {
            create_tablet_req.__set_time_series_compaction_file_count_threshold(1);
        }
        std::vector<DataDir*> data_dirs;
        data_dirs.push_back(_data_dir);
        Status create_st = _tablet_mgr->create_tablet(create_tablet_req, data_dirs, &profile);
        ASSERT_TRUE(create_st.ok()) << create_st;

        TabletSharedPtr tablet = _tablet_mgr->get_tablet(tablet_id);
        ASSERT_TRUE(tablet);
        // check dir exist
        bool dir_exist = false;
        Status exist_st = io::global_local_filesystem()->exists(tablet->tablet_path(), &dir_exist);
        ASSERT_TRUE(exist_st.ok()) << exist_st;
        ASSERT_TRUE(dir_exist);
        // check meta has this tablet
        TabletMetaSharedPtr new_tablet_meta(new TabletMeta());
        Status check_meta_st =
                TabletMetaManager::get_meta(_data_dir, tablet_id, 3333, new_tablet_meta);
        ASSERT_TRUE(check_meta_st.ok()) << check_meta_st;
        // insert into rowset
        auto create_rowset = [=, this](int64_t start, int64_t end) {
            auto rowset_meta = std::make_shared<RowsetMeta>();
            Version version(start, end);
            rowset_meta->set_version(version);
            rowset_meta->set_tablet_id(tablet->tablet_id());
            rowset_meta->set_tablet_uid(tablet->tablet_uid());
            rowset_meta->set_rowset_id(k_engine->next_rowset_id());
            return std::make_shared<BetaRowset>(tablet->tablet_schema(), std::move(rowset_meta),
                                                tablet->tablet_path());
        };
        auto st = tablet->init();
        ASSERT_TRUE(st.ok()) << st;
        for (int i = 2; i <= rowset_size; ++i) {
            auto rs = create_rowset(i, i);
            auto st = tablet->add_inc_rowset(rs);
            ASSERT_TRUE(st.ok()) << st;
        }
    };

    int rowset_size = 5;

    // create 10 tablets
    for (int64_t id = 1; id <= 10; ++id) {
        create_tablet(id, rowset_size++);
    }

    std::unordered_set<TabletSharedPtr> cumu_set;
    std::unordered_map<std::string_view, std::shared_ptr<CumulativeCompactionPolicy>>
            cumulative_compaction_policies;
    cumulative_compaction_policies[CUMULATIVE_SIZE_BASED_POLICY] =
            CumulativeCompactionPolicyFactory::create_cumulative_compaction_policy(
                    CUMULATIVE_SIZE_BASED_POLICY);
    cumulative_compaction_policies[CUMULATIVE_TIME_SERIES_POLICY] =
            CumulativeCompactionPolicyFactory::create_cumulative_compaction_policy(
                    CUMULATIVE_TIME_SERIES_POLICY);
    CompactionScoreStats score_stats;
    auto compact_tablets = _tablet_mgr->find_best_tablets_to_compaction(
            CompactionType::CUMULATIVE_COMPACTION, _data_dir, cumu_set, &score_stats,
            cumulative_compaction_policies);
    ASSERT_EQ(compact_tablets.size(), 1);
    ASSERT_EQ(compact_tablets[0].tablet->tablet_id(), 10);
    ASSERT_TRUE(score_stats.scanned);
    ASSERT_EQ(score_stats.max_score, 14);
    ASSERT_EQ(score_stats.size_based_max_score, 14);
    ASSERT_EQ(score_stats.time_series_max_score, 0);

    // create 10 more tablets with higher compaction scores
    for (int64_t id = 11; id <= 20; ++id) {
        create_tablet(id, rowset_size++);
    }

    compact_tablets = _tablet_mgr->find_best_tablets_to_compaction(
            CompactionType::CUMULATIVE_COMPACTION, _data_dir, cumu_set, &score_stats,
            cumulative_compaction_policies);
    ASSERT_EQ(compact_tablets.size(), 1);
    ASSERT_EQ(compact_tablets[0].tablet->tablet_id(), 20);
    ASSERT_EQ(score_stats.max_score, 24);
    ASSERT_EQ(score_stats.size_based_max_score, 24);
    ASSERT_EQ(score_stats.time_series_max_score, 0);

    create_tablet(21, rowset_size++);

    compact_tablets = _tablet_mgr->find_best_tablets_to_compaction(
            CompactionType::CUMULATIVE_COMPACTION, _data_dir, cumu_set, &score_stats,
            cumulative_compaction_policies);
    ASSERT_EQ(compact_tablets.size(), 1);
    ASSERT_EQ(compact_tablets[0].tablet->tablet_id(), 21);
    ASSERT_EQ(score_stats.max_score, 25);
    ASSERT_EQ(score_stats.size_based_max_score, 25);
    ASSERT_EQ(score_stats.time_series_max_score, 0);

    // drop all tablets
    for (int64_t id = 1; id <= 21; ++id) {
        Status drop_st = _tablet_mgr->drop_tablet(id, id * 10, false);
        ASSERT_TRUE(drop_st.ok()) << drop_st;
    }

    {
        create_tablet(40001, 8, CUMULATIVE_SIZE_BASED_POLICY);
        create_tablet(40002, 12, CUMULATIVE_TIME_SERIES_POLICY);

        compact_tablets = _tablet_mgr->find_best_tablets_to_compaction(
                CompactionType::CUMULATIVE_COMPACTION, _data_dir, cumu_set, &score_stats,
                cumulative_compaction_policies);
        ASSERT_TRUE(score_stats.scanned);
        ASSERT_EQ(score_stats.max_score, 12);
        ASSERT_EQ(score_stats.size_based_max_score, 8);
        ASSERT_EQ(score_stats.time_series_max_score, 12);
        ASSERT_EQ(compact_tablets.size(), 1);
        ASSERT_EQ(compact_tablets[0].tablet->tablet_id(), 40002);

        Status drop_st = _tablet_mgr->drop_tablet(40001, 400010, false);
        ASSERT_TRUE(drop_st.ok()) << drop_st;
        drop_st = _tablet_mgr->drop_tablet(40002, 400020, false);
        ASSERT_TRUE(drop_st.ok()) << drop_st;
    }

    {
        k_engine->_compaction_num_per_round = 10;
        for (int64_t i = 1; i <= 100; ++i) {
            create_tablet(10000 + i, i);
        }

        compact_tablets = _tablet_mgr->find_best_tablets_to_compaction(
                CompactionType::CUMULATIVE_COMPACTION, _data_dir, cumu_set, &score_stats,
                cumulative_compaction_policies);
        ASSERT_EQ(compact_tablets.size(), 10);
        int index = 0;
        for (auto& t : compact_tablets) {
            ASSERT_EQ(t.tablet->tablet_id(), 10100 - index);
            ASSERT_EQ(t.tablet->calc_compaction_score(CompactionType::CUMULATIVE_COMPACTION),
                      100 - index);
            index++;
        }
        k_engine->_compaction_num_per_round = 1;
        // drop all tablets
        for (int64_t id = 10001; id <= 10100; ++id) {
            Status drop_st = _tablet_mgr->drop_tablet(id, id * 10, false);
            ASSERT_TRUE(drop_st.ok()) << drop_st;
        }
    }

    {
        k_engine->_compaction_num_per_round = 10;
        for (int64_t i = 1; i <= 5; ++i) {
            create_tablet(30000 + i, i + 5);
        }

        compact_tablets = _tablet_mgr->find_best_tablets_to_compaction(
                CompactionType::CUMULATIVE_COMPACTION, _data_dir, cumu_set, &score_stats,
                cumulative_compaction_policies);
        ASSERT_EQ(compact_tablets.size(), 5);
        for (int i = 0; i < 5; ++i) {
            ASSERT_EQ(compact_tablets[i].tablet->tablet_id(), 30000 + 5 - i);
            ASSERT_EQ(compact_tablets[i].tablet->calc_compaction_score(
                              CompactionType::CUMULATIVE_COMPACTION),
                      10 - i);
        }

        k_engine->_compaction_num_per_round = 1;
        // drop all tablets
        for (int64_t id = 30001; id <= 30005; ++id) {
            Status drop_st = _tablet_mgr->drop_tablet(id, id * 10, false);
            ASSERT_TRUE(drop_st.ok()) << drop_st;
        }
    }

    Status trash_st = _tablet_mgr->start_trash_sweep();
    ASSERT_TRUE(trash_st.ok()) << trash_st;
}

TEST_F(TabletMgrTest, FindBestTabletsIgnoresUnsuitablePolicyScore) {
    auto tablet = create_compaction_tablet(50001, 12, CUMULATIVE_TIME_SERIES_POLICY);
    ASSERT_TRUE(tablet != nullptr);
    ASSERT_GT(tablet->calc_compaction_score(CompactionType::CUMULATIVE_COMPACTION), 5);

    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->add("Tablet._calc_cumulative_compaction_score.return");
    Defer clear_debug_point([] { DebugPoints::instance()->clear(); });

    std::unordered_set<TabletSharedPtr> cumu_set;
    std::unordered_map<std::string_view, std::shared_ptr<CumulativeCompactionPolicy>>
            cumulative_compaction_policies;
    cumulative_compaction_policies[CUMULATIVE_SIZE_BASED_POLICY] =
            CumulativeCompactionPolicyFactory::create_cumulative_compaction_policy(
                    CUMULATIVE_SIZE_BASED_POLICY);
    cumulative_compaction_policies[CUMULATIVE_TIME_SERIES_POLICY] =
            CumulativeCompactionPolicyFactory::create_cumulative_compaction_policy(
                    CUMULATIVE_TIME_SERIES_POLICY);

    CompactionScoreStats score_stats;
    auto compact_tablets = _tablet_mgr->find_best_tablets_to_compaction(
            CompactionType::CUMULATIVE_COMPACTION, _data_dir, cumu_set, &score_stats,
            cumulative_compaction_policies);
    ASSERT_TRUE(score_stats.scanned);
    ASSERT_EQ(score_stats.max_score, 0);
    ASSERT_EQ(score_stats.size_based_max_score, 0);
    ASSERT_EQ(score_stats.time_series_max_score, 0);
    ASSERT_TRUE(compact_tablets.empty());
}

TEST_F(TabletMgrTest, GenerateCompactionTasksClearsMissingPolicyScoreOnCheck) {
    auto tablet = create_compaction_tablet(51001, 8, CUMULATIVE_SIZE_BASED_POLICY);
    ASSERT_TRUE(tablet != nullptr);
    auto* metrics = DorisMetrics::instance();
    metrics->tablet_cumulative_max_compaction_score->set_value(101);
    metrics->tablet_size_based_max_compaction_score->set_value(102);
    metrics->tablet_time_series_max_compaction_score->set_value(200);

    std::vector<DataDir*> data_dirs {_data_dir};
    auto tasks = k_engine->generate_compaction_tasks_for_test(CompactionType::CUMULATIVE_COMPACTION,
                                                              data_dirs, true);

    ASSERT_EQ(tasks.size(), 1);
    ASSERT_EQ(tasks[0]->tablet_id(), 51001);
    ASSERT_EQ(metrics->tablet_cumulative_max_compaction_score->value(), 8);
    ASSERT_EQ(metrics->tablet_size_based_max_compaction_score->value(), 8);
    ASSERT_EQ(metrics->tablet_time_series_max_compaction_score->value(), 0);
}

TEST_F(TabletMgrTest, GenerateCompactionTasksKeepsMissingPolicyScoreWithoutCheck) {
    auto tablet = create_compaction_tablet(52001, 8, CUMULATIVE_SIZE_BASED_POLICY);
    ASSERT_TRUE(tablet != nullptr);
    auto* metrics = DorisMetrics::instance();
    metrics->tablet_cumulative_max_compaction_score->set_value(101);
    metrics->tablet_size_based_max_compaction_score->set_value(102);
    metrics->tablet_time_series_max_compaction_score->set_value(200);

    std::vector<DataDir*> data_dirs {_data_dir};
    auto tasks = k_engine->generate_compaction_tasks_for_test(CompactionType::CUMULATIVE_COMPACTION,
                                                              data_dirs, false);

    ASSERT_EQ(tasks.size(), 1);
    ASSERT_EQ(tasks[0]->tablet_id(), 52001);
    ASSERT_EQ(metrics->tablet_cumulative_max_compaction_score->value(), 8);
    ASSERT_EQ(metrics->tablet_size_based_max_compaction_score->value(), 8);
    ASSERT_EQ(metrics->tablet_time_series_max_compaction_score->value(), 200);
}

TEST_F(TabletMgrTest, GenerateCompactionTasksDoesNotUpdateMetricWhenNoDirScanned) {
    auto* metrics = DorisMetrics::instance();
    metrics->tablet_cumulative_max_compaction_score->set_value(101);
    metrics->tablet_size_based_max_compaction_score->set_value(102);
    metrics->tablet_time_series_max_compaction_score->set_value(200);

    std::vector<DataDir*> data_dirs;
    auto tasks = k_engine->generate_compaction_tasks_for_test(CompactionType::CUMULATIVE_COMPACTION,
                                                              data_dirs, true);

    ASSERT_TRUE(tasks.empty());
    ASSERT_EQ(metrics->tablet_cumulative_max_compaction_score->value(), 101);
    ASSERT_EQ(metrics->tablet_size_based_max_compaction_score->value(), 102);
    ASSERT_EQ(metrics->tablet_time_series_max_compaction_score->value(), 200);
}

TEST_F(TabletMgrTest, GenerateCompactionTasksAggregatesScoreWhenNoSlot) {
    // Two executing compactions fill the disk's slots: two is the fewest slots a disk can have.
    auto dummy = create_compaction_tablet(53000, 5, CUMULATIVE_SIZE_BASED_POLICY);
    auto dummy2 = create_compaction_tablet(53003, 5, CUMULATIVE_SIZE_BASED_POLICY);
    auto size_based = create_compaction_tablet(53001, 8, CUMULATIVE_SIZE_BASED_POLICY);
    auto time_series = create_compaction_tablet(53002, 12, CUMULATIVE_TIME_SERIES_POLICY);
    ASSERT_TRUE(dummy != nullptr);
    ASSERT_TRUE(dummy2 != nullptr);
    ASSERT_TRUE(size_based != nullptr);
    ASSERT_TRUE(time_series != nullptr);

    std::vector<DataDir*> data_dirs {_data_dir};
    auto& registry = k_engine->compaction_submit_registry_for_test();
    registry.reset(data_dirs);
    Defer reset_registry([&] { registry.reset(data_dirs); });
    for (const auto& executing : {dummy, dummy2}) {
        executing->compaction_stage = CompactionStage::EXECUTING;
        ASSERT_FALSE(registry.insert(executing, CompactionType::CUMULATIVE_COMPACTION));
    }

    test::set_config(config::compaction_task_num_per_disk, 2);
    test::set_config(config::enable_compaction_priority_scheduling, false);

    auto* metrics = DorisMetrics::instance();
    metrics->tablet_cumulative_max_compaction_score->set_value(0);
    metrics->tablet_size_based_max_compaction_score->set_value(0);
    metrics->tablet_time_series_max_compaction_score->set_value(0);

    auto tasks = k_engine->generate_compaction_tasks_for_test(CompactionType::CUMULATIVE_COMPACTION,
                                                              data_dirs, true);

    ASSERT_TRUE(tasks.empty());
    ASSERT_EQ(metrics->tablet_cumulative_max_compaction_score->value(), 12);
    ASSERT_EQ(metrics->tablet_size_based_max_compaction_score->value(), 8);
    ASSERT_EQ(metrics->tablet_time_series_max_compaction_score->value(), 12);
}

TEST_F(TabletMgrTest, GenerateCompactionTasksDoesNotLowerPolicyScoreWhenDirFull) {
    std::string full_dir_path = "./ut_dir/tablet_mgr_test_full";
    ASSERT_TRUE(io::global_local_filesystem()->delete_directory(full_dir_path).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(full_dir_path).ok());
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(full_dir_path + "/meta").ok());
    Defer cleanup_full_dir([&] {
        static_cast<void>(io::global_local_filesystem()->delete_directory(full_dir_path));
    });

    auto full_data_dir = std::make_unique<DataDir>(*k_engine, full_dir_path, 1000000000);
    ASSERT_TRUE(full_data_dir->init().ok());
    auto full_time_series =
            create_compaction_tablet(54001, 12, CUMULATIVE_TIME_SERIES_POLICY, full_data_dir.get());
    auto size_based = create_compaction_tablet(54002, 8, CUMULATIVE_SIZE_BASED_POLICY);
    ASSERT_TRUE(full_time_series != nullptr);
    ASSERT_TRUE(size_based != nullptr);
    Defer drop_full_tablet(
            [&] { static_cast<void>(_tablet_mgr->drop_tablet(54001, 540010, false)); });
    full_data_dir->set_capacity_for_test(100, 0);

    auto* metrics = DorisMetrics::instance();
    metrics->tablet_cumulative_max_compaction_score->set_value(200);
    metrics->tablet_size_based_max_compaction_score->set_value(0);
    metrics->tablet_time_series_max_compaction_score->set_value(200);

    std::vector<DataDir*> data_dirs {_data_dir, full_data_dir.get()};
    auto tasks = k_engine->generate_compaction_tasks_for_test(CompactionType::CUMULATIVE_COMPACTION,
                                                              data_dirs, true);

    ASSERT_EQ(tasks.size(), 1);
    ASSERT_EQ(tasks[0]->tablet_id(), 54002);
    ASSERT_EQ(metrics->tablet_cumulative_max_compaction_score->value(), 200);
    ASSERT_EQ(metrics->tablet_size_based_max_compaction_score->value(), 8);
    ASSERT_EQ(metrics->tablet_time_series_max_compaction_score->value(), 200);
}

TEST_F(TabletMgrTest, LoadTabletFromMeta) {
    TTabletId tablet_id = 111;
    TSchemaHash schema_hash = 3333;
    TColumnType col_type;
    col_type.__set_type(TPrimitiveType::SMALLINT);
    TColumn col1;
    col1.__set_column_name("col1");
    col1.__set_column_type(col_type);
    col1.__set_is_key(true);
    std::vector<TColumn> cols;
    cols.push_back(col1);
    TTabletSchema tablet_schema;
    tablet_schema.__set_short_key_column_count(1);
    tablet_schema.__set_schema_hash(3333);
    tablet_schema.__set_keys_type(TKeysType::AGG_KEYS);
    tablet_schema.__set_storage_type(TStorageType::COLUMN);
    tablet_schema.__set_columns(cols);
    TCreateTabletReq create_tablet_req;
    create_tablet_req.__set_tablet_schema(tablet_schema);
    create_tablet_req.__set_tablet_id(111);
    create_tablet_req.__set_version(2);
    std::vector<DataDir*> data_dirs;
    data_dirs.push_back(_data_dir);
    RuntimeProfile profile("CreateTablet");
    Status create_st =
            k_engine->tablet_manager()->create_tablet(create_tablet_req, data_dirs, &profile);
    EXPECT_TRUE(create_st == Status::OK());
    TabletSharedPtr tablet = k_engine->tablet_manager()->get_tablet(111);
    EXPECT_TRUE(tablet != nullptr);

    std::string serialized_tablet_meta;
    tablet->tablet_meta()->serialize(&serialized_tablet_meta);
    bool update_meta = true;
    bool force = true;
    bool restore = false;
    bool check_path = true;
    Status st = _tablet_mgr->load_tablet_from_meta(_data_dir, tablet_id, schema_hash,
                                                   serialized_tablet_meta, update_meta, force,
                                                   restore, check_path);
    ASSERT_TRUE(st.ok()) << st.to_string();

    // After reload, the original tablet should not be allowed to save meta.
    ASSERT_FALSE(tablet->do_tablet_meta_checkpoint());
}

} // namespace doris

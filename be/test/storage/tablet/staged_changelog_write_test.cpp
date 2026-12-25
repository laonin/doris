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

#include "storage/tablet/staged_changelog_write.h"

#include <gtest/gtest.h>
#include <rocksdb/options.h>
#include <rocksdb/write_batch.h>

#include <atomic>
#include <cstdlib>
#include <latch>
#include <memory>
#include <thread>

#include "storage/meta_snapshot.h"

namespace doris::changelog_pair {
namespace {
class StagedWriteSourceTest : public testing::Test {
protected:
    PStagedChangelogWrite plan;
    ChangelogPairPB pair;
    TabletMetaPB base;
    TabletMetaPB companion;
    RowsetMetaPB rows;

    void SetUp() override {
        plan.set_db_id(1);
        plan.set_table_id(2);
        plan.set_schema_version(4);
        plan.set_write_txn_id(20);
        plan.set_job_id(40);
        plan.set_source_period_id(7);
        plan.set_target_period_id(40);
        plan.set_source_index_id(3);
        plan.set_companion_index_id(6);
        plan.mutable_mapping()->set_need_historical_value(false);
        auto* column = plan.mutable_mapping()->add_entries();
        column->set_source_column_unique_id(1);
        column->set_current_column_unique_id(8);
        pair.set_job_id(40);
        pair.set_period_id(40);
        pair.set_phase(ChangelogPairPB::PREPARED);
        pair.set_start_version(10);
        pair.set_base_tablet_id(12);
        pair.set_base_replica_id(11);
        pair.set_companion_tablet_id(15);
        pair.set_companion_replica_id(16);
        pair.set_path_hash(-70);
        pair.set_schema_hash(0);
        base.set_table_id(2);
        base.set_partition_id(5);
        base.set_tablet_id(12);
        base.set_replica_id(11);
        base.set_tablet_state(PB_RUNNING);
        base.set_schema_hash(17);
        base.set_tablet_role(TABLET_ROLE_DATA);
        base.mutable_tablet_uid()->set_hi(70);
        base.mutable_tablet_uid()->set_lo(80);
        *base.mutable_changelog_pair() = pair;
        companion = base;
        companion.set_tablet_id(15);
        companion.set_replica_id(16);
        companion.set_schema_hash(0);
        companion.set_tablet_role(TABLET_ROLE_CHANGELOG);
        companion.mutable_tablet_uid()->set_lo(81);
        rows.set_db_id(1);
        rows.set_table_id(2);
        rows.set_index_id(3);
        rows.set_partition_id(5);
        rows.set_tablet_id(12);
        rows.set_tablet_schema_hash(17);
        rows.set_schema_version(4);
        rows.set_txn_id(20);
        rows.set_rowset_id(0);
        rows.set_rowset_id_v2("0200000000000001000000000000000200000000000000030000000000000004");
        rows.set_rowset_state(COMMITTED);
        *rows.mutable_tablet_uid() = base.tablet_uid();
        rows.mutable_load_id()->set_hi(41);
        rows.mutable_load_id()->set_lo(42);
    }

    auto capture() const {
        return StagedWriteSource::capture(plan, pair, 5, -70, base, companion, rows);
    }
};

TEST_F(StagedWriteSourceTest, ReloadedMetadataPreservesIdentityOnly) {
    auto frozen = capture();
    ASSERT_TRUE(frozen);
    ASSERT_TRUE(base.ParseFromString(base.SerializeAsString()));
    ASSERT_TRUE(companion.ParseFromString(companion.SerializeAsString()));
    ASSERT_TRUE(rows.ParseFromString(rows.SerializeAsString()));
    ASSERT_TRUE(plan.ParseFromString(plan.SerializeAsString()));
    EXPECT_EQ(frozen, capture());
    rows.set_rowset_state(VISIBLE);
    EXPECT_FALSE(capture());
}

TEST_F(StagedWriteSourceTest, RejectMixedReplicaAndWrongDisk) {
    ASSERT_TRUE(capture());
    EXPECT_FALSE(StagedWriteSource::capture(plan, pair, 5, -71, base, companion, rows));
    EXPECT_FALSE(StagedWriteSource::capture(plan, pair, 6, -70, base, companion, rows));
    companion.set_replica_id(17);
    EXPECT_FALSE(capture());
    companion.set_replica_id(16);
    companion.clear_schema_hash();
    EXPECT_FALSE(capture());
    companion.set_schema_hash(0);
    companion.mutable_changelog_pair()->set_start_version(11);
    EXPECT_FALSE(capture());
    *companion.mutable_changelog_pair() = pair;
    base.mutable_changelog_pair()->set_phase(ChangelogPairPB::CANCELLED);
    EXPECT_FALSE(capture());
    *base.mutable_changelog_pair() = pair;
    companion.set_tablet_state(PB_SHUTDOWN);
    EXPECT_FALSE(capture());
}

TEST_F(StagedWriteSourceTest, SameNumericIdsDoNotAuthorizeNewIncarnation) {
    auto frozen = capture();
    ASSERT_TRUE(frozen);
    companion.mutable_tablet_uid()->set_hi(74);
    EXPECT_NE(frozen, capture());
    companion.mutable_tablet_uid()->set_hi(70);
    base.mutable_tablet_uid()->set_hi(75);
    EXPECT_FALSE(capture());
    *rows.mutable_tablet_uid() = base.tablet_uid();
    EXPECT_NE(frozen, capture());
}

TEST_F(StagedWriteSourceTest, JobAndSourceMustMatchTheCommittedRowset) {
    ASSERT_TRUE(capture());
    rows.set_txn_id(21);
    EXPECT_FALSE(capture());
    rows.set_txn_id(20);
    plan.set_source_index_id(9);
    EXPECT_FALSE(capture());
    plan.set_source_index_id(3);
    rows.set_schema_version(3);
    EXPECT_FALSE(capture());
    rows.set_schema_version(4);
    plan.set_job_id(41);
    EXPECT_FALSE(capture());
    plan.set_job_id(40);
    plan.set_target_period_id(41);
    EXPECT_FALSE(capture());
    plan.set_target_period_id(40);
    rows.clear_rowset_id_v2();
    EXPECT_FALSE(capture());
}

TEST_F(StagedWriteSourceTest, RetryAndMappingArePartOfFrozenEvidence) {
    auto frozen = capture();
    ASSERT_TRUE(frozen);
    rows.mutable_load_id()->set_lo(43);
    EXPECT_NE(frozen, capture());
    rows.mutable_load_id()->set_lo(42);
    rows.set_rowset_id_v2(rows.rowset_id_v2() + "0");
    EXPECT_NE(frozen, capture());
    rows.set_rowset_id_v2(rows.rowset_id_v2().substr(0, 64));
    ASSERT_EQ(frozen, capture());
    plan.mutable_mapping()->mutable_entries(0)->set_current_column_unique_id(9);
    EXPECT_NE(frozen, capture());
    plan.clear_mapping();
    EXPECT_FALSE(capture());
}

TEST_F(StagedWriteSourceTest, PublishedOrDetachedPairCannotSupplyCandidate) {
    ASSERT_TRUE(capture());
    companion.mutable_changelog_pair()->set_phase(ChangelogPairPB::PUBLISHED);
    EXPECT_FALSE(capture());
    *companion.mutable_changelog_pair() = pair;
    base.set_changelog_tablet_id(15);
    EXPECT_FALSE(capture());
    base.set_changelog_tablet_id(0);
    base.clear_changelog_pair();
    EXPECT_FALSE(capture());
}
TEST_F(StagedWriteSourceTest, DiskReopenAndConcurrentReplacementUseOneSnapshot) {
    auto expected = capture();
    ASSERT_TRUE(expected);
    std::string path = testing::TempDir() + "staged-source-XXXXXX";
    ASSERT_NE(nullptr, mkdtemp(path.data()));
    rocksdb::Options options;
    options.create_if_missing = true;
    options.max_background_jobs = 1;
    rocksdb::DB* raw = nullptr;
    ASSERT_TRUE(rocksdb::DB::Open(options, path, &raw).ok());
    std::unique_ptr<rocksdb::DB> db(raw);
    const std::vector<std::string> keys {
            "tabletmeta_12_17", "tabletmeta_15_0",
            "rst_0000000000000046-0000000000000050_" + rows.rowset_id_v2()};
    auto batch = [&]() {
        rocksdb::WriteBatch update;
        update.Put(keys[0], base.SerializeAsString());
        update.Put(keys[1], companion.SerializeAsString());
        update.Put(keys[2], rows.SerializeAsString());
        return update;
    };
    auto good = batch();
    rocksdb::WriteOptions sync;
    sync.sync = true;
    ASSERT_TRUE(db->Write(sync, &good).ok());
    db.reset();
    options.create_if_missing = false;
    raw = nullptr;
    ASSERT_TRUE(rocksdb::DB::Open(options, path, &raw).ok());
    db.reset(raw);
    std::vector<std::string> values;
    const std::string partial = "pui_12_5_20";
    auto read = [&]() {
        return meta_snapshot::read(*db, db->DefaultColumnFamily(), keys, partial, &values);
    };
    auto matches = [&]() { return expected->matches_snapshot(plan, pair, 5, -70, values); };
    ASSERT_TRUE(read().ok());
    EXPECT_TRUE(matches());
    ASSERT_TRUE(db->Put(sync, partial, "partial update").ok());
    EXPECT_FALSE(read().ok());
    EXPECT_TRUE(values.empty());
    EXPECT_FALSE(matches());
    ASSERT_TRUE(db->Delete(sync, partial).ok());
    ASSERT_TRUE(read().ok());
    EXPECT_TRUE(matches());
    ASSERT_TRUE(db->Delete(sync, keys[1]).ok());
    EXPECT_TRUE(read().IsNotFound());
    EXPECT_TRUE(values.empty());
    EXPECT_FALSE(matches());
    ASSERT_TRUE(db->Put(sync, keys[1], "broken").ok());
    ASSERT_TRUE(read().ok());
    EXPECT_FALSE(matches());

    // Neither of the two batches is admissible. Mixing their keys could fake the original.
    companion.mutable_tablet_uid()->set_lo(999);
    auto replaced = batch();
    companion.mutable_tablet_uid()->set_lo(81);
    rows.mutable_load_id()->set_lo(999);
    auto retried = batch();
    ASSERT_TRUE(db->Write(sync, &replaced).ok());
    std::latch started(1);
    std::atomic<bool> stop {false};
    std::atomic<int> writes {0};
    std::thread writer([&]() {
        for (int i = 0; !stop.load() && i < 20000; ++i) {
            if (!db->Write(rocksdb::WriteOptions(), i % 2 ? &replaced : &retried).ok()) {
                if (i < 2) started.count_down();
                writes = -1;
                break;
            }
            ++writes;
            if (i == 1) started.count_down();
        }
    });
    started.wait();
    int bad = 0;
    for (int i = 0; i < 1000; ++i) {
        if (!read().ok() || matches()) ++bad;
    }
    stop = true;
    writer.join();
    EXPECT_GT(writes.load(), 1);
    EXPECT_EQ(0, bad);
    ASSERT_TRUE(db->Write(sync, &good).ok());
    ASSERT_TRUE(read().ok());
    EXPECT_TRUE(matches());
    db.reset();
    EXPECT_TRUE(rocksdb::DestroyDB(path, options).ok());
}

} // namespace
} // namespace doris::changelog_pair

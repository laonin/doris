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
#include <rocksdb/utilities/stackable_db.h>
#include <rocksdb/write_batch.h>

#include <atomic>
#include <cstdlib>
#include <latch>
#include <limits>
#include <memory>
#include <thread>

#include "exec/sink/staged_changelog_lsns.h"
#include "storage/meta_snapshot.h"
#include "storage/segment/staged_segment_lsns.h"
#include "storage/tablet/changelog_activation_tail.h"
#include "storage/tablet/recording_range.h"
#include "storage/tablet/recording_snapshot.h"

namespace doris::changelog_pair {
namespace {
TEST(RecordingGroupsTest, BoundsDelayedHandoffByThePendingInspectionPage) {
    constexpr int64_t cut = 350;
    constexpr int64_t end = std::numeric_limits<int64_t>::max();
    EXPECT_TRUE(in_first_handoff_page(cut, cut + 1));
    EXPECT_TRUE(in_first_handoff_page(cut, cut + 2));
    EXPECT_TRUE(in_first_handoff_page(cut, cut + 3));
    EXPECT_TRUE(in_first_handoff_page(cut, cut + 128));
    EXPECT_FALSE(in_first_handoff_page(cut, cut + 129));
    EXPECT_FALSE(in_first_handoff_page(cut, cut));
    EXPECT_FALSE(in_first_handoff_page(cut, cut - 1));
    EXPECT_FALSE(in_first_handoff_page(-1, 1));
    EXPECT_FALSE(in_first_handoff_page(std::numeric_limits<int64_t>::min(), end - 1));
    EXPECT_FALSE(in_first_handoff_page(end - 1, end));
    EXPECT_TRUE(in_first_handoff_page(end - 2, end - 1));
}

TEST(RecordingGroupsTest, PreservesOriginalReaderPositionsAndDropsExcludedRows) {
    using R = RecordingRoute;
    auto groups = RecordingGroups::split(
            {R::NATIVE, R::STAGED, R::EXCLUDED, R::BASELINE, R::NATIVE, R::EXCLUDED}, 6);
    ASSERT_TRUE(groups);
    EXPECT_EQ((std::vector<size_t> {1, 3}), groups->prefix);
    EXPECT_EQ((std::vector<size_t> {0, 4}), groups->native);
    auto early = RecordingGroups::split({R::EXCLUDED, R::BASELINE}, 2);
    ASSERT_TRUE(early);
    EXPECT_EQ((std::vector<size_t> {1}), early->prefix);
    EXPECT_TRUE(early->native.empty());
}

TEST(RecordingGroupsTest, RejectsInconsistentOrIncompleteRoutes) {
    using R = RecordingRoute;
    EXPECT_FALSE(RecordingGroups::split({}, 0));
    EXPECT_FALSE(RecordingGroups::split({R::BASELINE}, 2));
    EXPECT_FALSE(RecordingGroups::split({R::BASELINE, R::NATIVE}, 1));
    EXPECT_FALSE(RecordingGroups::split({R::NATIVE, R::STAGED}, 2));
    EXPECT_FALSE(RecordingGroups::split({R::BASELINE, static_cast<R>(99)}, 2));
}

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
        ASSERT_TRUE(bind_staged_rowset(plan, 4, &rows));
    }

    ChangelogPairPB installed_owner() const {
        auto published = pair;
        published.set_phase(ChangelogPairPB::PUBLISHED);
        auto* cut = published.mutable_activation();
        cut->set_version(2);
        cut->set_db_id(plan.db_id());
        cut->set_table_id(plan.table_id());
        cut->set_partition_id(rows.partition_id());
        cut->set_backend_id(9);
        cut->set_source_period_id(0);
        cut->set_base_schema_hash(base.schema_hash());
        cut->set_base_index_id(plan.source_index_id());
        cut->set_companion_index_id(plan.companion_index_id());
        cut->set_frozen(10);
        cut->set_committed(10);
        cut->set_start_tso(500);
        *cut->mutable_base_uid() = base.tablet_uid();
        *cut->mutable_companion_uid() = companion.tablet_uid();
        *cut->mutable_mapping() = plan.mapping();
        return published;
    }

    auto capture() const {
        return StagedWriteSource::capture(plan, pair, 5, -70, base, companion, rows);
    }
};

TEST_F(StagedWriteSourceTest, SegmentIdsSurviveReopenOnlyAtTheirPhysicalAddress) {
    using namespace segment_v2;
    std::vector<int64_t> original {1234, 7, 87, 8388608};
    StagedSegmentLsns staged {110, 43, 71, "98765", 2,
                              std::make_shared<const std::vector<int64_t>>(original)};
    SegmentFooterPB footer;
    footer.set_num_rows(4);
    std::string file("base rows");
    file.append(staged.attach(&footer, file.size()));
    file.append(footer.SerializeAsString());
    staged.ids.reset();
    SegmentFooterPB reopened;
    ASSERT_TRUE(reopened.ParseFromString(file.substr(9 + 4 * sizeof(int64_t))));
    auto read = [&](uint64_t offset, char* bytes, size_t size) {
        return file.copy(bytes, size, offset) == size;
    };
    const auto restored = staged.restore(reopened, file.size(), read);
    ASSERT_TRUE(restored);
    EXPECT_EQ(original, *restored);
    for (auto* field : {&staged.job, &staged.tablet, &staged.txn}) {
        ++*field;
        EXPECT_FALSE(staged.restore(reopened, file.size(), read));
        --*field;
    }
    staged.rowset = "98766";
    EXPECT_FALSE(staged.restore(reopened, file.size(), read));
    staged.rowset = "98765";
    staged.segment++;
    EXPECT_FALSE(staged.restore(reopened, file.size(), read));
    staged.segment--;
    EXPECT_FALSE(staged.restore(reopened, 40, read));
    EXPECT_FALSE(staged.restore(reopened, file.size(), [](auto...) { return false; }));
    file[12] ^= 1;
    EXPECT_FALSE(staged.restore(reopened, file.size(), read));
    file[12] ^= 1;
    *reopened.add_file_meta_datas() = footer.file_meta_datas(0);
    EXPECT_FALSE(staged.restore(reopened, file.size(), read));
}

TEST_F(StagedWriteSourceTest, InvalidStagingNeverAuthorizesAnIncompleteSegment) {
    using namespace segment_v2;
    StagedSegmentLsns staged {110, 43, 71, "98765", 0, nullptr};
    SegmentFooterPB footer;
    footer.set_num_rows(3);
    EXPECT_TRUE(staged.attach(&footer, 0).empty());
    staged.ids = std::make_shared<const std::vector<int64_t>>(2, 1);
    EXPECT_TRUE(staged.attach(&footer, 0).empty());
    EXPECT_EQ(0, footer.file_meta_datas_size());
    for (int64_t invalid : {0, -1, 2}) {
        staged.ids = std::make_shared<const std::vector<int64_t>>(
                std::vector<int64_t> {1, 2, invalid});
        auto copy = footer;
        auto payload = staged.attach(&copy, 0);
        EXPECT_FALSE(staged.restore(copy, 100, [&](auto offset, char* bytes, size_t size) {
            return payload.copy(bytes, size, offset) == size;
        }));
    }
    footer.set_num_rows(StagedSegmentLsns::MAX_ROWS + 1);
    EXPECT_FALSE(staged.restore(footer, UINT64_MAX, [](auto...) {
        ADD_FAILURE() << "must bound untrusted row count before reading";
        return false;
    }));
}

TEST_F(StagedWriteSourceTest, RequestAloneCannotAuthorizeALegacyRowset) {
    rows.clear_staged_changelog();
    EXPECT_FALSE(capture());
}

TEST_F(StagedWriteSourceTest, OriginalPlanIsWriteOnceAndBoundToPhysicalIdentity) {
    auto initial = rows;
    plan.set_source_period_id(8);
    EXPECT_FALSE(bind_staged_rowset(plan, 4, &rows));
    EXPECT_FALSE(capture());
    plan.set_source_period_id(7);
    ASSERT_TRUE(capture());
    rows.clear_staged_changelog();
    EXPECT_FALSE(bind_staged_rowset(plan, 5, &rows));
    EXPECT_FALSE(rows.has_staged_changelog());
    rows.set_txn_id(21);
    EXPECT_FALSE(bind_staged_rowset(plan, 4, &rows));
    rows = initial;
    rows.mutable_staged_changelog()->clear_schema_hash();
    EXPECT_FALSE(capture());
    rows = initial;
    rows.mutable_load_id()->set_lo(77);
    EXPECT_FALSE(capture());
    rows = initial;
    rows.set_rowset_id_v2("other");
    EXPECT_FALSE(capture());
    rows = initial;
    rows.mutable_tablet_uid()->set_hi(81);
    *base.mutable_tablet_uid() = rows.tablet_uid();
    EXPECT_FALSE(capture());
}

TEST_F(StagedWriteSourceTest, VisibleBasePreservesEvidenceOnlyForTheOriginalPublishedVersion) {
    auto pending = capture();
    ASSERT_TRUE(pending);
    auto read = [&](int64_t version, int64_t tso) {
        return StagedWriteSource::capture_visible(plan, pair, 5, -70, base, companion, rows,
                                                   version, tso);
    };
    EXPECT_FALSE(read(11, 500));
    rows.set_rowset_state(VISIBLE);
    rows.set_start_version(11);
    rows.set_end_version(11);
    EXPECT_FALSE(read(11, 500));
    rows.mutable_commit_tso()->set_start_tso(500);
    rows.mutable_commit_tso()->set_end_tso(500);
    ASSERT_TRUE(rows.ParseFromString(rows.SerializeAsString()));
    EXPECT_FALSE(capture());
    EXPECT_EQ(pending, read(11, 500));
    EXPECT_FALSE(read(11, 501));
    EXPECT_FALSE(read(12, 500));
    rows.set_start_version(10);
    EXPECT_FALSE(read(11, 500));
    rows.set_end_version(10);
    EXPECT_FALSE(read(10, 500));
    rows.set_start_version(11);
    rows.set_end_version(11);
    rows.mutable_commit_tso()->set_end_tso(501);
    EXPECT_FALSE(read(11, 500));
    rows.mutable_commit_tso()->set_end_tso(500);
    plan.mutable_mapping()->mutable_entries(0)->set_current_column_unique_id(9);
    EXPECT_FALSE(read(11, 500));
}

TEST_F(StagedWriteSourceTest, OriginalStagedSinkCanBeInspectedAfterActivation) {
    plan.set_source_period_id(0);
    rows.clear_staged_changelog();
    ASSERT_TRUE(bind_staged_rowset(plan, 4, &rows));
    const auto prepared = capture();
    ASSERT_TRUE(prepared);
    auto* owner = base.mutable_changelog_pair();
    owner->set_phase(ChangelogPairPB::PUBLISHED);
    auto* cut = owner->mutable_activation();
    cut->set_version(2);
    cut->set_db_id(plan.db_id());
    cut->set_table_id(plan.table_id());
    cut->set_partition_id(rows.partition_id());
    cut->set_backend_id(9);
    cut->set_source_period_id(0);
    cut->set_base_schema_hash(base.schema_hash());
    cut->set_base_index_id(plan.source_index_id());
    cut->set_companion_index_id(plan.companion_index_id());
    cut->set_frozen(10);
    cut->set_committed(10);
    cut->set_start_tso(500);
    *cut->mutable_base_uid() = base.tablet_uid();
    *cut->mutable_companion_uid() = companion.tablet_uid();
    *cut->mutable_mapping() = plan.mapping();
    base.set_changelog_tablet_id(pair.companion_tablet_id());
    EXPECT_FALSE(capture());
    auto visible = [&](int64_t version, int64_t tso) {
        rows.set_rowset_state(VISIBLE);
        rows.set_start_version(version);
        rows.set_end_version(version);
        rows.mutable_commit_tso()->set_start_tso(tso);
        rows.mutable_commit_tso()->set_end_tso(tso);
        return StagedWriteSource::capture_visible(plan, pair, 5, -70, base, companion, rows,
                                                  version, tso);
    };
    EXPECT_FALSE(visible(11, 499));
    EXPECT_FALSE(visible(11, -1));
    EXPECT_FALSE(
            StagedWriteSource::capture_base_only(plan, pair, 5, -70, base, companion, rows, 11));
    EXPECT_FALSE(StagedWriteSource::capture_ordered(plan, pair, 5, -70, base, companion, rows, 11,
                                                    10, 500, 500));
    ASSERT_TRUE(visible(11, 500));
    EXPECT_EQ(prepared, visible(11, 500));
    cut->set_committed(11);
    cut->set_last_event_tso(501);
    EXPECT_FALSE(visible(11, 502));
    EXPECT_FALSE(visible(12, 501));
    ASSERT_TRUE(visible(12, 502));
    *base.add_rs_metas() = rows;
    const std::vector<std::string> headers {base.SerializeAsString(),
                                            companion.SerializeAsString()};
    ASSERT_TRUE(base.ParseFromString(headers[0]));
    ASSERT_TRUE(companion.ParseFromString(headers[1]));
    const auto id = rows.rowset_id_v2();
    ASSERT_TRUE(StagedWriteSource::visible_rows(base, headers, 12, id, &rows));
    EXPECT_EQ(prepared, StagedWriteSource::capture_visible(plan, pair, 5, -70, base, companion,
                                                           rows, 12, 502));
    auto reject = [&](auto change) {
        auto other = base;
        change(other, *other.mutable_changelog_pair()->mutable_activation());
        EXPECT_FALSE(StagedWriteSource::capture_visible(plan, pair, 5, -70, other, companion, rows,
                                                        12, 502));
    };
    reject([](auto& header, auto&) { header.clear_changelog_tablet_id(); });
    reject([](auto& header, auto&) { header.mutable_changelog_pair()->clear_activation(); });
    reject([](auto&, auto& a) { a.mutable_companion_uid()->set_lo(777); });
    reject([](auto&, auto& a) { a.mutable_base_uid()->set_hi(777); });
    reject([](auto&, auto& a) { a.set_companion_index_id(777); });
    reject([](auto&, auto& a) { a.set_base_schema_hash(777); });
    reject([](auto&, auto& a) { a.set_db_id(777); });
    reject([](auto&, auto& a) { a.set_partition_id(777); });
    reject([](auto&, auto& a) { a.clear_last_event_tso(); });
    reject([](auto&, auto& a) {
        a.mutable_mapping()->mutable_entries(0)->set_current_column_unique_id(3);
    });
    auto mixed = rows;
    mixed.mutable_staged_publish()->set_version(12);
    EXPECT_FALSE(StagedWriteSource::capture_visible(plan, pair, 5, -70, base, companion, mixed, 12,
                                                    502));
    companion.mutable_changelog_pair()->mutable_activation();
    EXPECT_FALSE(visible(12, 502));
}

TEST_F(StagedWriteSourceTest, InstalledReceiptSurvivesLostReplyWithoutRewritingBase) {
    plan.set_source_period_id(0);
    rows.clear_staged_changelog();
    ASSERT_TRUE(bind_staged_rowset(plan, 4, &rows));
    rows.set_start_version(11);
    rows.set_end_version(11);
    rows.set_num_rows(3);
    rows.set_num_segments(1);
    rows.set_rowset_type(BETA_ROWSET);
    rows.set_empty(false);
    auto observed = capture();
    ASSERT_TRUE(observed);
    rows.set_rowset_state(VISIBLE);
    rows.mutable_commit_tso()->set_start_tso(500);
    rows.mutable_commit_tso()->set_end_tso(500);
    const auto published = installed_owner();
    base.set_changelog_tablet_id(pair.companion_tablet_id());
    *base.mutable_changelog_pair() = published;
    *base.add_rs_metas() = rows;
    auto* prefix = companion.add_rs_metas();
    prefix->set_rowset_id(0);
    prefix->set_rowset_id_v2("prefix");
    prefix->set_start_version(0);
    prefix->set_end_version(10);
    prefix->set_empty(true);
    prefix->set_rowset_state(VISIBLE);
    auto event = rows;
    event.clear_staged_changelog();
    event.set_tablet_schema_hash(0);
    event.set_index_id(plan.companion_index_id());
    event.set_tablet_id(companion.tablet_id());
    *event.mutable_tablet_uid() = companion.tablet_uid();
    event.set_rowset_id_v2("0200000000000001000000000000000200000000000000030000000000000005");
    event.set_is_changelog(true);
    auto append = [&] {
        return prepare_installed_append(pair, published, *observed, -70, 9, base, "tabletmeta_15_0",
                                        companion.SerializeAsString(), rows, event);
    };
    const auto valid = append();
    ASSERT_TRUE(valid);
    EXPECT_EQ("clv1_70_80_12_40_40_11", valid->slot_key);
    auto reject = [&](auto change) {
        auto saved = event;
        change(event);
        EXPECT_FALSE(append());
        event = saved;
    };
    reject([](auto& r) { r.clear_tablet_schema_hash(); });
    reject([](auto& r) { r.mutable_tablet_uid()->set_lo(101); });
    reject([](auto& r) { r.mutable_load_id()->set_lo(101); });
    reject([](auto& r) { r.set_num_rows(4); });
    reject([](auto& r) { r.set_num_segments(-1); });
    reject([](auto& r) { r.mutable_staged_publish(); });
    reject([](auto& r) { r.mutable_changelog_group(); });
    reject([](auto& r) { r.set_txn_id(100); });
    reject([](auto& r) { r.set_end_version(12); });
    reject([](auto& r) { r.mutable_commit_tso()->set_start_tso(501); });
    reject([&](auto& r) { r.set_rowset_id_v2(rows.rowset_id_v2()); });
    prefix->set_start_version(1);
    EXPECT_FALSE(append());
    prefix->set_start_version(0);
    base.mutable_changelog_pair()->mutable_activation()->set_backend_id(3);
    EXPECT_FALSE(append());
    *base.mutable_changelog_pair() = published;
    auto duplicate = *prefix;
    *companion.add_rs_metas() = duplicate;
    EXPECT_FALSE(append());
    companion.mutable_rs_metas()->RemoveLast();

    auto previous_rows = rows;
    auto previous_event = event;
    for (auto* manifest : {&rows, &event}) {
        manifest->set_num_rows(0);
        manifest->set_num_segments(0);
        manifest->set_empty(true);
        manifest->set_total_disk_size(0);
        manifest->set_data_disk_size(0);
        manifest->set_index_disk_size(0);
    }
    // An old header still reports three rows. Then even with the header
    // refreshed, the original observation cannot authorize an empty event.
    auto nonempty = observed;
    EXPECT_FALSE(append());
    *base.mutable_rs_metas(0) = rows;
    EXPECT_FALSE(append());
    observed =
            StagedWriteSource::capture_visible(plan, pair, 5, -70, base, companion, rows, 11, 500);
    ASSERT_TRUE(observed);
    auto empty = append();
    ASSERT_TRUE(empty);
    EXPECT_NE(empty->receipt, valid->receipt);
    event.clear_total_disk_size();
    EXPECT_FALSE(append());
    rows = previous_rows;
    event = previous_event;
    observed = nonempty;
    EXPECT_FALSE(append());
    *base.mutable_rs_metas(0) = rows;
    EXPECT_TRUE(append());
    *companion.add_stale_rs_metas() = event;
    EXPECT_FALSE(append());
    companion.clear_stale_rs_metas();
    *base.add_stale_rs_metas() = rows;
    EXPECT_FALSE(append());
    base.clear_stale_rs_metas();
    EXPECT_TRUE(append());

    std::string path = testing::TempDir() + "installed-late-XXXXXX";
    ASSERT_NE(nullptr, mkdtemp(path.data()));
    rocksdb::Options options;
    options.create_if_missing = true;
    options.max_background_jobs = 1;
    rocksdb::DB* raw = nullptr;
    ASSERT_TRUE(rocksdb::DB::Open(options, path, &raw).ok());
    std::shared_ptr<rocksdb::DB> db(raw);
    rocksdb::WriteOptions sync;
    sync.sync = true;
    bool submitted = true;
    auto persist = [&] {
        return sync_installed(*db, db->DefaultColumnFamily(), *valid, submitted);
    };
    std::string bytes;
    const std::string base_key = "tabletmeta_12_17";
    const auto row_key = "rst_0000000000000046-0000000000000050_" + rows.rowset_id_v2();
    const std::string partial_key = "pui_12_5_20";
    RowsetMetaPB fetched;
    const InstalledLookup lookup {*observed, -70, 9, base, companion, rows};
    auto recover = [&] {
        const auto sequence = db->GetLatestSequenceNumber();
        auto status = read_installed(*db, db->DefaultColumnFamily(), lookup, &fetched);
        EXPECT_EQ(sequence, db->GetLatestSequenceNumber());
        if (!status.ok()) {
            EXPECT_EQ(0, fetched.ByteSizeLong());
        }
        return status;
    };
    EXPECT_TRUE(recover().IsNotFound());
    const auto event_key = "rst_0000000000000046-0000000000000051_" + event.rowset_id_v2();
    auto unlinked = base;
    unlinked.set_changelog_tablet_id(0);
    *unlinked.mutable_changelog_pair() = pair;
    ASSERT_TRUE(db->Put(sync, valid->child_key, valid->previous).ok());
    EXPECT_TRUE(persist().IsNotFound());
    ASSERT_TRUE(db->Put(sync, base_key, unlinked.SerializeAsString()).ok());
    EXPECT_TRUE(persist().IsAborted());
    ASSERT_TRUE(db->Put(sync, valid->decision_key, pair.SerializeAsString()).ok());
    EXPECT_TRUE(persist().IsAborted());
    ASSERT_TRUE(db->Put(sync, valid->decision_key, valid->decision).ok());
    ASSERT_TRUE(db->Put(sync, row_key, "broken").ok());
    EXPECT_TRUE(persist().IsAborted());
    ASSERT_TRUE(db->Delete(sync, row_key).ok());
    ASSERT_TRUE(db->Put(sync, partial_key, "").ok());
    EXPECT_TRUE(persist().IsAborted());
    ASSERT_TRUE(db->Delete(sync, partial_key).ok());
    auto displaced = base;
    displaced.mutable_tablet_uid()->set_lo(82);
    ASSERT_TRUE(db->Put(sync, base_key, displaced.SerializeAsString()).ok());
    EXPECT_TRUE(persist().IsAborted());
    auto wrong = *valid;
    wrong.slot_key += "7";
    submitted = true;
    EXPECT_TRUE(
            sync_installed(*db, db->DefaultColumnFamily(), wrong, submitted).IsInvalidArgument());
    EXPECT_FALSE(submitted);
    wrong = *valid;
    auto damaged = companion;
    ASSERT_TRUE(damaged.ParseFromString(wrong.next));
    damaged.mutable_rs_metas(0)->set_rowset_id_v2("displaced");
    wrong.next = damaged.SerializeAsString();
    ASSERT_TRUE(db->Put(sync, base_key, unlinked.SerializeAsString()).ok());
    EXPECT_TRUE(sync_installed(*db, db->DefaultColumnFamily(), wrong, submitted).IsAborted());
    EXPECT_FALSE(submitted);
    ASSERT_TRUE(db->Put(sync, valid->slot_key, "native").ok());
    EXPECT_TRUE(persist().IsAborted());
    ASSERT_TRUE(db->Get({}, valid->child_key, &bytes).ok());
    EXPECT_EQ(valid->previous, bytes);
    ASSERT_TRUE(db->Delete(sync, valid->slot_key).ok());
    ASSERT_TRUE(db->Put(sync, valid->child_key, "other").ok());
    EXPECT_TRUE(persist().IsAborted());
    EXPECT_TRUE(db->Get({}, valid->slot_key, &bytes).IsNotFound());
    ASSERT_TRUE(db->Put(sync, valid->child_key, valid->previous).ok());
    // The independent decision can be newer than the base header.
    unlinked.clear_rs_metas();
    ASSERT_TRUE(db->Put(sync, base_key, unlinked.SerializeAsString()).ok());
    EXPECT_TRUE(persist().IsAborted());
    ASSERT_TRUE(db->Put(sync, row_key, rows.SerializeAsString()).ok());
    // A failed validation and a lost write reply can both report an error.
    // Only the former allows removing the files built by this attempt.
    {
        class LostReply final : public rocksdb::StackableDB {
        public:
            using rocksdb::StackableDB::StackableDB;
            using rocksdb::StackableDB::MultiGet;
            bool fail_read = true;

            std::vector<rocksdb::Status> MultiGet(
                    const rocksdb::ReadOptions& options,
                    const std::vector<rocksdb::ColumnFamilyHandle*>& families,
                    const std::vector<rocksdb::Slice>& keys,
                    std::vector<std::string>* values) override {
                if (fail_read) {
                    values->resize(keys.size());
                    return std::vector<rocksdb::Status>(keys.size(),
                                                        rocksdb::Status::IOError("read"));
                }
                return StackableDB::MultiGet(options, families, keys, values);
            }

            rocksdb::Status Write(const rocksdb::WriteOptions& options,
                                  rocksdb::WriteBatch* batch) override {
                auto result = StackableDB::Write(options, batch);
                return result.ok() ? rocksdb::Status::Aborted("lost reply") : result;
            }
        };
        LostReply interrupted(db);
        const auto prior = db->GetLatestSequenceNumber();
        submitted = true;
        EXPECT_TRUE(sync_installed(interrupted, db->DefaultColumnFamily(), *valid, submitted)
                            .IsIOError());
        EXPECT_FALSE(submitted);
        EXPECT_EQ(prior, db->GetLatestSequenceNumber());
        interrupted.fail_read = false;
        EXPECT_TRUE(sync_installed(interrupted, db->DefaultColumnFamily(), *valid, submitted)
                            .IsAborted());
        EXPECT_TRUE(submitted);
        EXPECT_GT(db->GetLatestSequenceNumber(), prior);
    }
    const auto written = db->GetLatestSequenceNumber();
    ASSERT_TRUE(recover().ok());
    ASSERT_TRUE(persist().ok());
    EXPECT_FALSE(submitted);
    EXPECT_EQ(written, db->GetLatestSequenceNumber());
    ASSERT_TRUE(db->Get({}, base_key, &bytes).ok());
    EXPECT_EQ(unlinked.SerializeAsString(), bytes);
    ASSERT_TRUE(db->Get({}, valid->child_key, &bytes).ok());
    EXPECT_EQ(valid->previous, bytes);
    std::string row_bytes;
    ASSERT_TRUE(db->Get({}, event_key, &row_bytes).ok());
    RowsetMetaPB standalone;
    ASSERT_TRUE(standalone.ParseFromString(row_bytes));
    ASSERT_TRUE(standalone.has_staged_event());
    ASSERT_TRUE(recover().ok());
    EXPECT_EQ(row_bytes, fetched.SerializeAsString());
    ASSERT_TRUE(db->Delete(sync, event_key).ok());
    EXPECT_TRUE(recover().IsAborted());
    ASSERT_TRUE(db->Put(sync, event_key, row_bytes).ok());
    ASSERT_TRUE(db->Put(sync, partial_key, "").ok());
    EXPECT_TRUE(recover().IsAborted());
    ASSERT_TRUE(db->Delete(sync, partial_key).ok());
    ASSERT_TRUE(db->Put(sync, valid->slot_key, "native").ok());
    EXPECT_TRUE(recover().IsAborted());
    ASSERT_TRUE(db->Put(sync, valid->slot_key, valid->receipt).ok());
    EXPECT_EQ(event.rowset_id_v2(), standalone.rowset_id_v2());
    // Reproduce the recovery sequence: fold the link, then drop its redundant key.
    ASSERT_TRUE(db->Put(sync, base_key, base.SerializeAsString()).ok());
    ASSERT_TRUE(db->Delete(sync, row_key).ok());
    EXPECT_TRUE(persist().ok());
    ASSERT_TRUE(db->Delete(sync, valid->decision_key).ok());
    db.reset();
    raw = nullptr;
    options.create_if_missing = false;
    ASSERT_TRUE(rocksdb::DB::Open(options, path, &raw).ok());
    db.reset(raw);
    const auto seq = db->GetLatestSequenceNumber();
    ASSERT_TRUE(recover().ok());
    EXPECT_EQ(row_bytes, fetched.SerializeAsString());
    ASSERT_TRUE(persist().ok());
    EXPECT_EQ(seq, db->GetLatestSequenceNumber());
    ASSERT_TRUE(db->Get({}, base_key, &bytes).ok());
    EXPECT_EQ(base.SerializeAsString(), bytes);
    ASSERT_TRUE(db->Put(sync, valid->decision_key, "").ok());
    EXPECT_TRUE(persist().IsAborted());
    ASSERT_TRUE(db->Delete(sync, valid->decision_key).ok());
    ASSERT_TRUE(db->Put(sync, base_key, displaced.SerializeAsString()).ok());
    EXPECT_TRUE(persist().IsAborted());
    ASSERT_TRUE(db->Put(sync, base_key, base.SerializeAsString()).ok());
    // A worker starting for the first time after restart can append as well.
    rocksdb::WriteBatch reset;
    ASSERT_TRUE(reset.Delete(valid->slot_key).ok());
    ASSERT_TRUE(reset.Delete(event_key).ok());
    ASSERT_TRUE(reset.Put(valid->child_key, valid->previous).ok());
    ASSERT_TRUE(db->Write(sync, &reset).ok());
    ASSERT_TRUE(persist().ok());
    EXPECT_TRUE(db->Get({}, valid->decision_key, &bytes).IsNotFound());
    EXPECT_TRUE(db->Get({}, row_key, &bytes).IsNotFound());
    ASSERT_TRUE(db->Get({}, valid->slot_key, &bytes).ok());
    EXPECT_EQ(valid->receipt, bytes);
    // A checkpoint can write its header, then delete the redundant row key.
    ASSERT_TRUE(db->Put(sync, valid->child_key, valid->next).ok());
    ASSERT_TRUE(persist().ok());
    ASSERT_TRUE(db->Put(sync, event_key, "conflict").ok());
    EXPECT_TRUE(recover().IsAborted());
    EXPECT_TRUE(persist().IsAborted());
    ASSERT_TRUE(db->Delete(sync, event_key).ok());
    ASSERT_TRUE(persist().ok());
    ASSERT_TRUE(db->Get({}, valid->child_key, &bytes).ok());
    ASSERT_TRUE(recover().ok());
    EXPECT_EQ(row_bytes, fetched.SerializeAsString());
    TabletMetaPB restored;
    ASSERT_TRUE(restored.ParseFromString(bytes));
    ASSERT_EQ(2, restored.rs_metas_size());
    auto stored = restored.rs_metas(1);
    ASSERT_TRUE(stored.has_staged_event());
    auto verify = [&](const std::string& k, const std::string& v) {
        return verify_installed_event(pair, published, *observed, -70, 9, base, restored, rows,
                                      stored, k, v);
    };
    ASSERT_TRUE(verify(valid->slot_key, valid->receipt));
    EXPECT_FALSE(verify(valid->slot_key, ""));
    EXPECT_FALSE(verify(valid->slot_key + "0", valid->receipt));
    EXPECT_FALSE(verify(valid->slot_key, valid->receipt + "0"));
    stored.clear_staged_event();
    EXPECT_FALSE(verify(valid->slot_key, valid->receipt));
    stored = restored.rs_metas(1);
    EXPECT_FALSE(owns_private_event(stored, pair, companion.tablet_uid(), 2, 5));
    *stored.mutable_staged_event()->mutable_pair() = pair;
    EXPECT_FALSE(verify(valid->slot_key, valid->receipt));
    ASSERT_TRUE(db->Put(sync, valid->child_key, valid->previous).ok());
    EXPECT_TRUE(persist().IsAborted());
    ASSERT_TRUE(db->Put(sync, valid->child_key, valid->next).ok());
    ASSERT_TRUE(db->Delete(sync, valid->slot_key).ok());
    EXPECT_TRUE(recover().IsNotFound());
    EXPECT_TRUE(persist().IsAborted());
    db.reset();
    ASSERT_TRUE(rocksdb::DestroyDB(path, options).ok());
}

TEST_F(StagedWriteSourceTest, ReopenWithPrivateNativeAndLateEventsRequiresEveryReceipt) {
    plan.set_source_period_id(0);
    auto owner = installed_owner();
    owner.mutable_activation()->set_committed(11);
    owner.mutable_activation()->set_last_event_tso(500);
    base.set_changelog_tablet_id(pair.companion_tablet_id());
    *base.mutable_changelog_pair() = owner;
    auto* empty = companion.add_rs_metas();
    empty->set_rowset_id(0);
    empty->set_rowset_id_v2("prefix");
    empty->set_rowset_state(VISIBLE);
    empty->set_start_version(0);
    empty->set_end_version(10);
    empty->set_empty(true);
    auto publish = [](RowsetMetaPB& row, int64_t version, int64_t tso) {
        row.set_rowset_state(VISIBLE);
        row.set_start_version(version);
        row.set_end_version(version);
        row.mutable_commit_tso()->set_start_tso(tso);
        row.mutable_commit_tso()->set_end_tso(tso);
    };
    auto source = [&](int64_t version) {
        auto row = rows;
        row.clear_staged_changelog();
        row.set_txn_id(100 + version);
        row.set_rowset_id_v2("source" + std::to_string(version));
        row.mutable_load_id()->set_lo(version);
        row.set_num_rows(3);
        row.set_num_segments(1);
        row.set_empty(false);
        row.set_rowset_type(BETA_ROWSET);
        return row;
    };
    auto derived = [&](const RowsetMetaPB& row) {
        auto event = row;
        event.clear_staged_changelog();
        event.set_tablet_id(companion.tablet_id());
        event.set_tablet_schema_hash(companion.schema_hash());
        *event.mutable_tablet_uid() = companion.tablet_uid();
        event.set_index_id(plan.companion_index_id());
        event.set_is_changelog(true);
        event.set_rowset_id_v2("event" + row.rowset_id_v2());
        return event;
    };
    auto history = source(11);
    plan.set_write_txn_id(history.txn_id());
    ASSERT_TRUE(bind_staged_rowset(plan, 4, &history));
    auto first = derived(history);
    publish(history, 11, -1);
    publish(first, 11, 500);
    auto* proof = first.mutable_staged_event();
    *proof->mutable_source() = history.staged_changelog();
    *proof->mutable_pair() = pair;
    *proof->mutable_companion_uid() = companion.tablet_uid();
    proof->set_prefix_version(10);
    proof->set_lower_bound(500);
    proof->set_version(11);
    proof->set_event_tso(500);
    proof->set_event_rowset_id(first.rowset_id_v2());
    proof->set_event_rows(3);
    *base.add_rs_metas() = history;
    *companion.add_rs_metas() = first;

    std::string path = testing::TempDir() + "mixed-history-XXXXXX";
    ASSERT_NE(nullptr, mkdtemp(path.data()));
    rocksdb::Options options;
    options.create_if_missing = true;
    options.max_background_jobs = 1;
    rocksdb::DB* raw = nullptr;
    ASSERT_TRUE(rocksdb::DB::Open(options, path, &raw).ok());
    std::unique_ptr<rocksdb::DB> db(raw);
    const std::string base_key = "tabletmeta_12_17";
    const std::string child_key = "tabletmeta_15_0";
    rocksdb::WriteOptions sync;
    sync.sync = true;
    auto late = [&](int64_t version) -> std::optional<InstalledAppend> {
        auto row = source(version);
        plan.set_write_txn_id(row.txn_id());
        if (!bind_staged_rowset(plan, 4, &row)) {
            return std::nullopt;
        }
        auto event = derived(row);
        publish(row, version, 489 + version);
        publish(event, version, 489 + version);
        *base.add_rs_metas() = row;
        auto observed = StagedWriteSource::capture_visible(plan, pair, 5, -70, base, companion, row,
                                                           version, 489 + version);
        if (!observed) {
            return std::nullopt;
        }
        return prepare_installed_append(pair, owner, *observed, -70, 9, base, child_key,
                                        companion.SerializeAsString(), row, event);
    };
    auto first_late = late(12);
    ASSERT_TRUE(first_late);
    ASSERT_TRUE(db->Put(sync, base_key, base.SerializeAsString()).ok());
    ASSERT_TRUE(db->Put(sync, child_key, first_late->previous).ok());
    bool submitted = false;
    auto result = sync_installed(*db, db->DefaultColumnFamily(), *first_late, submitted);
    EXPECT_TRUE(submitted);
    ASSERT_TRUE(result.ok()) << result.ToString();
    ASSERT_TRUE(companion.ParseFromString(first_late->next));
    auto native = source(13);
    auto child = derived(native);
    PChangelogGroupBinding group;
    ASSERT_TRUE(bind_group(pair, native, child, &group));
    *native.mutable_changelog_group() = group;
    *child.mutable_changelog_group() = group;
    publish(native, 13, 502);
    publish(child, 13, 502);
    *base.add_rs_metas() = native;
    *companion.add_rs_metas() = child;
    PendingPublishInfoPB info;
    info.set_partition_id(native.partition_id());
    info.set_transaction_id(native.txn_id());
    info.set_commit_tso(502);
    *info.mutable_changelog_column_mappings() = plan.mapping();
    const auto key = visible_detail::key(native);
    const auto value = visible_detail::binding(native, child) + info.SerializeAsString();
    auto second_late = late(14);
    ASSERT_TRUE(second_late);
    ASSERT_TRUE(db->Put(sync, base_key, base.SerializeAsString()).ok());
    // No checkpoint of v12 or v13 yet. The native publication and the
    // first late event are both visible only through their individual keys.
    const auto child13 = "rst_0000000000000046-0000000000000051_" + child.rowset_id_v2();
    ASSERT_TRUE(db->Put(sync, child13, child.SerializeAsString()).ok());
    auto save = [&] {
        return sync_installed(*db, db->DefaultColumnFamily(), *second_late, submitted);
    };
    EXPECT_TRUE(save().IsAborted());
    ASSERT_TRUE(db->Put(sync, key, first_late->receipt).ok());
    EXPECT_TRUE(save().IsAborted());
    ASSERT_TRUE(db->Put(sync, key, value).ok());
    ASSERT_TRUE(db->Delete(sync, first_late->slot_key).ok());
    EXPECT_TRUE(save().IsAborted());
    ASSERT_TRUE(db->Put(sync, first_late->slot_key, first_late->receipt).ok());
    auto conflict = base;
    conflict.mutable_rs_metas(0)->mutable_staged_publish()->set_event_tso(499);
    ASSERT_TRUE(db->Put(sync, base_key, conflict.SerializeAsString()).ok());
    EXPECT_TRUE(save().IsAborted());
    conflict = base;
    conflict.mutable_rs_metas(1)->set_num_rows(4);
    ASSERT_TRUE(db->Put(sync, base_key, conflict.SerializeAsString()).ok());
    EXPECT_TRUE(save().IsAborted());
    ASSERT_TRUE(db->Put(sync, base_key, base.SerializeAsString()).ok());
    const auto partial = "pui_12_5_113";
    ASSERT_TRUE(db->Put(sync, partial, "pending").ok());
    EXPECT_TRUE(save().IsAborted());
    ASSERT_TRUE(db->Delete(sync, partial).ok());
    std::string stored;
    ASSERT_TRUE(db->Get({}, child_key, &stored).ok());
    EXPECT_EQ(first_late->previous, stored);
    EXPECT_TRUE(db->Get({}, second_late->slot_key, &stored).IsNotFound());
    ASSERT_TRUE(db->Delete(sync, child13).ok());
    EXPECT_TRUE(save().IsAborted());
    ASSERT_TRUE(db->Put(sync, child13, child.SerializeAsString()).ok());
    auto newer = companion;
    auto future_base = source(15);
    auto extra = derived(future_base);
    PChangelogGroupBinding future_group;
    ASSERT_TRUE(bind_group(pair, future_base, extra, &future_group));
    *extra.mutable_changelog_group() = future_group;
    publish(extra, 15, 504);
    auto* future = newer.add_rs_metas();
    *future = extra;
    future->set_rowset_id_v2("eventsource14");
    ASSERT_TRUE(db->Put(sync, child_key, newer.SerializeAsString()).ok());
    EXPECT_TRUE(save().IsAborted());
    *future = extra;
    future->set_txn_id(114);
    ASSERT_TRUE(db->Put(sync, child_key, newer.SerializeAsString()).ok());
    EXPECT_TRUE(save().IsAborted());
    // Version 14 belongs at TSO 503. An out-of-order later checkpoint must
    // reject even the proposed batch without rewriting the native version.
    auto reject_later = [&](const RowsetMetaPB& later, const char* reason) {
        *future = later;
        ASSERT_TRUE(db->Put(sync, child_key, newer.SerializeAsString()).ok());
        rocksdb::WriteBatch proposed;
        auto checked = check_installed(*db, db->DefaultColumnFamily(), *second_late, &proposed);
        EXPECT_TRUE(checked.IsAborted() && proposed.Count() == 0) << reason;
        EXPECT_TRUE(db->Get({}, second_late->slot_key, &stored).IsNotFound());
    };
    auto reordered = extra;
    publish(reordered, 15, 502);
    reject_later(reordered, "later checkpoint precedes repair");
    publish(reordered, 15, 503);
    reject_later(reordered, "later checkpoint repeats repair time");
    publish(reordered, 15, 504);
    reordered.mutable_commit_tso()->set_end_tso(503);
    reject_later(reordered, "later checkpoint reverses interval");
    reordered.mutable_commit_tso()->clear_end_tso();
    reject_later(reordered, "later checkpoint lacks upper time");
    reordered.clear_commit_tso();
    reject_later(reordered, "later checkpoint lacks event time");
    publish(reordered, 15, std::numeric_limits<int64_t>::max());
    reject_later(reordered, "later checkpoint uses a sentinel");
    *future = extra;
    ASSERT_TRUE(db->Put(sync, child_key, newer.SerializeAsString()).ok());
    result = save();
    ASSERT_TRUE(result.ok()) << result.ToString();
    db.reset();
    options.create_if_missing = false;
    raw = nullptr;
    ASSERT_TRUE(rocksdb::DB::Open(options, path, &raw).ok());
    db.reset(raw);
    const auto seq = db->GetLatestSequenceNumber();
    EXPECT_TRUE(save().ok());
    EXPECT_EQ(seq, db->GetLatestSequenceNumber());
    const auto& latest = base.rs_metas(base.rs_metas_size() - 1);
    auto observed = StagedWriteSource::capture_visible(plan, pair, 5, -70, base, companion, latest,
                                                       14, 503);
    ASSERT_TRUE(observed);
    const InstalledLookup lookup {*observed, -70, 9, base, companion, latest};
    RowsetMetaPB fetched;
    ASSERT_TRUE(read_installed(*db, db->DefaultColumnFamily(), lookup, &fetched).ok());
    EXPECT_EQ(14, fetched.start_version());
    EXPECT_EQ(seq, db->GetLatestSequenceNumber());
    publish(*future, 15, 503);
    ASSERT_TRUE(db->Put(sync, child_key, newer.SerializeAsString()).ok());
    auto retry = read_installed(*db, db->DefaultColumnFamily(), lookup, &fetched);
    EXPECT_TRUE(retry.IsAborted() && fetched.ByteSizeLong() == 0) << "reopen must reject tied time";
    *future = extra;
    ASSERT_TRUE(db->Put(sync, child_key, newer.SerializeAsString()).ok());
    ASSERT_TRUE(read_installed(*db, db->DefaultColumnFamily(), lookup, &fetched).ok());
    EXPECT_EQ(14, fetched.start_version());
    ASSERT_TRUE(db->Delete(sync, key).ok());
    EXPECT_TRUE(read_installed(*db, db->DefaultColumnFamily(), lookup, &fetched).IsAborted());
    EXPECT_EQ(0, fetched.ByteSizeLong());
    EXPECT_TRUE(save().IsAborted());
    ASSERT_TRUE(db->Get({}, child_key, &stored).ok());
    EXPECT_EQ(newer.SerializeAsString(), stored);
    const std::string child14 = "rst_0000000000000046-0000000000000051_eventsource14";
    ASSERT_TRUE(db->Get({}, child14, &stored).ok());
    RowsetMetaPB final_event;
    ASSERT_TRUE(final_event.ParseFromString(stored));
    EXPECT_EQ(14, final_event.start_version());
    EXPECT_EQ(114, final_event.txn_id());
    db.reset();
    ASSERT_TRUE(rocksdb::DestroyDB(path, options).ok());
}

TEST_F(StagedWriteSourceTest, SyncedPreparationPrecedesCheckpointAndCannotHideCancel) {
    const auto expected = capture();
    ASSERT_TRUE(expected);
    ChangelogPreparationPB prepare;
    *prepare.mutable_base_uid() = base.tablet_uid();
    prepare.set_partition_id(base.partition_id());
    prepare.set_table_id(base.table_id());
    prepare.set_base_schema_hash(base.schema_hash());
    *prepare.mutable_prepared() = pair;
    ASSERT_TRUE(valid_preparation(prepare));
    auto unlinked = base;
    unlinked.clear_changelog_pair();
    EXPECT_FALSE(StagedWriteSource::capture(plan, pair, 5, -70, unlinked, companion, rows));
    const auto key = preparation_slot(12, base.tablet_uid());
    EXPECT_EQ("changelog_prepare_v1_12_70_80", key);
    std::string path = testing::TempDir() + "synced-prepare-XXXXXX";
    ASSERT_NE(nullptr, mkdtemp(path.data()));
    rocksdb::Options options;
    options.create_if_missing = true;
    options.max_background_jobs = 1;
    rocksdb::DB* raw = nullptr;
    ASSERT_TRUE(rocksdb::DB::Open(options, path, &raw).ok());
    std::unique_ptr<rocksdb::DB> db(raw);
    const std::vector<std::string> keys {"base", "companion", "rows"};
    rocksdb::WriteOptions sync;
    sync.sync = true;
    rocksdb::WriteBatch initial;
    initial.Put(keys[0], unlinked.SerializeAsString());
    initial.Put(keys[1], companion.SerializeAsString());
    initial.Put(keys[2], rows.SerializeAsString());
    initial.Put(key, prepare.SerializeAsString());
    ASSERT_TRUE(db->Write(sync, &initial).ok());
    meta_snapshot::OptionalEntry prep {key, std::nullopt};
    auto inspected = [&]() -> std::optional<StagedWriteSource> {
        std::vector<std::string> values;
        TabletMetaPB owner;
        TabletMetaPB target;
        RowsetMetaPB input;
        if (!meta_snapshot::read(*db, db->DefaultColumnFamily(), keys, "partial", &values, false,
                                 nullptr, &prep)
                     .ok() ||
            !owner.ParseFromString(values[0]) || !target.ParseFromString(values[1]) ||
            !input.ParseFromString(values[2]) ||
            !project_inspection_preparation(prep.value, pair, &owner)) {
            return std::nullopt;
        }
        return StagedWriteSource::capture(plan, pair, 5, -70, owner, target, input);
    };
    const auto seq = db->GetLatestSequenceNumber();
    EXPECT_EQ(expected, inspected());
    EXPECT_EQ(seq, db->GetLatestSequenceNumber());
    ASSERT_TRUE(db->Delete(sync, key).ok());
    EXPECT_FALSE(inspected());
    EXPECT_FALSE(prep.value);
    ASSERT_TRUE(db->Put(sync, keys[0], base.SerializeAsString()).ok());
    EXPECT_EQ(expected, inspected());
    ASSERT_TRUE(db->Put(sync, key, "").ok());
    EXPECT_FALSE(inspected());
    auto changed = prepare;
    changed.mutable_base_uid()->set_lo(85);
    ASSERT_TRUE(db->Put(sync, key, changed.SerializeAsString()).ok());
    EXPECT_FALSE(inspected());
    changed = prepare;
    changed.mutable_prepared()->set_path_hash(90);
    ASSERT_TRUE(db->Put(sync, key, changed.SerializeAsString()).ok());
    EXPECT_FALSE(inspected());
    changed = prepare;
    *changed.mutable_previous() = pair;
    changed.mutable_prepared()->set_phase(ChangelogPairPB::CANCELLED);
    ASSERT_TRUE(valid_preparation(changed));
    ASSERT_TRUE(db->Put(sync, key, changed.SerializeAsString()).ok());
    EXPECT_FALSE(inspected());
    ASSERT_TRUE(db->Put(sync, "partial", "").ok());
    EXPECT_FALSE(inspected());
    EXPECT_FALSE(prep.value);
    db.reset();
    ASSERT_TRUE(rocksdb::DestroyDB(path, options).ok());
}

TEST_F(StagedWriteSourceTest, SyncedActivationAndSourceShareOneMetadataSnapshot) {
    plan.set_source_period_id(0);
    rows.clear_staged_changelog();
    ASSERT_TRUE(bind_staged_rowset(plan, 4, &rows));
    const auto original = capture();
    ASSERT_TRUE(original);
    rows.set_rowset_state(VISIBLE);
    rows.set_start_version(11);
    rows.set_end_version(11);
    rows.mutable_commit_tso()->set_start_tso(500);
    rows.mutable_commit_tso()->set_end_tso(500);
    auto published = installed_owner();

    std::string path = testing::TempDir() + "staged-switch-XXXXXX";
    ASSERT_NE(nullptr, mkdtemp(path.data()));
    rocksdb::Options options;
    options.create_if_missing = true;
    options.max_background_jobs = 1;
    rocksdb::DB* raw = nullptr;
    ASSERT_TRUE(rocksdb::DB::Open(options, path, &raw).ok());
    std::unique_ptr<rocksdb::DB> db(raw);
    const std::vector<std::string> keys {"base", "child", "rows"};
    meta_snapshot::OptionalEntry decision {activation_key(pair, base.tablet_uid()), std::nullopt};
    EXPECT_EQ("changelog_activation_v1_12_70_80_40_40", decision.key);
    meta_snapshot::OptionalEntry prep {preparation_slot(12, base.tablet_uid()), std::nullopt};
    rocksdb::WriteOptions sync;
    sync.sync = true;
    rocksdb::WriteBatch initial;
    initial.Put(keys[0], base.SerializeAsString());
    initial.Put(keys[1], companion.SerializeAsString());
    initial.Put(keys[2], rows.SerializeAsString());
    initial.Put(decision.key, published.SerializeAsString());
    ASSERT_TRUE(db->Write(sync, &initial).ok());
    db.reset();
    options.create_if_missing = false;
    raw = nullptr;
    ASSERT_TRUE(rocksdb::DB::Open(options, path, &raw).ok());
    db.reset(raw);

    std::vector<std::string> values;
    auto snapshot = [&] {
        return meta_snapshot::read(*db, db->DefaultColumnFamily(), keys, "partial", &values, true,
                                   &decision, &prep);
    };
    auto inspect = [&]() -> std::optional<StagedWriteSource> {
        TabletMetaPB owner;
        TabletMetaPB target;
        RowsetMetaPB selected;
        if (!snapshot().ok() || !owner.ParseFromString(values[0]) ||
            !target.ParseFromString(values[1]) ||
            !project_inspection_preparation(prep.value, pair, &owner) ||
            !project_inspection_owner(decision.value, pair, &owner) ||
            owner.changelog_pair().SerializeAsString() != published.SerializeAsString() ||
            !StagedWriteSource::visible_rows(owner, values, 11, rows.rowset_id_v2(), &selected)) {
            return std::nullopt;
        }
        return StagedWriteSource::capture_visible(plan, pair, 5, -70, owner, target, selected, 11,
                                                  500);
    };
    ASSERT_EQ(original, inspect());
    EXPECT_EQ(base.SerializeAsString(), values[0]);
    ASSERT_EQ(3, values.size());
    auto plain = base;
    plain.clear_changelog_pair();
    ASSERT_TRUE(db->Put(sync, keys[0], plain.SerializeAsString()).ok());
    EXPECT_FALSE(inspect());
    ChangelogPreparationPB record;
    *record.mutable_base_uid() = base.tablet_uid();
    record.set_partition_id(base.partition_id());
    record.set_table_id(base.table_id());
    record.set_base_schema_hash(base.schema_hash());
    *record.mutable_prepared() = pair;
    ASSERT_TRUE(db->Put(sync, prep.key, record.SerializeAsString()).ok());
    ASSERT_EQ(original, inspect());
    ASSERT_TRUE(db->Put(sync, prep.key, "").ok());
    EXPECT_FALSE(inspect());
    ASSERT_TRUE(db->Put(sync, prep.key, record.SerializeAsString()).ok());
    ASSERT_TRUE(db->Put(sync, "partial", "conflict").ok());
    EXPECT_TRUE(snapshot().IsAborted());
    EXPECT_FALSE(decision.value);
    EXPECT_FALSE(prep.value);
    EXPECT_TRUE(values.empty());
    ASSERT_TRUE(db->Delete(sync, "partial").ok());
    ASSERT_TRUE(db->Delete(sync, decision.key).ok());
    EXPECT_FALSE(inspect());
    EXPECT_FALSE(decision.value);
    ASSERT_TRUE(db->Put(sync, decision.key, "").ok());
    EXPECT_FALSE(inspect());
    ASSERT_TRUE(decision.value);
    EXPECT_TRUE(decision.value->empty());
    auto conflict = published;
    conflict.mutable_activation()->mutable_base_uid()->set_lo(123);
    ASSERT_TRUE(db->Put(sync, decision.key, conflict.SerializeAsString()).ok());
    EXPECT_FALSE(inspect());
    auto folded = base;
    *folded.add_rs_metas() = rows;
    *folded.mutable_changelog_pair() = published;
    folded.set_changelog_tablet_id(pair.companion_tablet_id());
    rocksdb::WriteBatch update;
    update.Put(keys[0], folded.SerializeAsString());
    update.Delete(keys[2]);
    update.Put(decision.key, published.SerializeAsString());
    ASSERT_TRUE(db->Write(sync, &update).ok());
    ASSERT_EQ(original, inspect());
    ASSERT_EQ(2, values.size());
    conflict = published;
    conflict.mutable_activation()->set_start_tso(499);
    ASSERT_TRUE(db->Put(sync, decision.key, conflict.SerializeAsString()).ok());
    EXPECT_FALSE(inspect());
    ASSERT_TRUE(db->Delete(sync, decision.key).ok());
    EXPECT_EQ(original, inspect());
    EXPECT_FALSE(decision.value);
    ASSERT_TRUE(db->Delete(sync, keys[1]).ok());
    EXPECT_TRUE(snapshot().IsNotFound());
    EXPECT_TRUE(values.empty());
    EXPECT_FALSE(decision.value);
    db.reset();
    ASSERT_TRUE(rocksdb::DestroyDB(path, options).ok());
}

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
TEST_F(StagedWriteSourceTest, FrozenPreparationNeedsAnExactPlanAndEarlierStamp) {
    auto published = installed_owner();
    published.mutable_activation()->set_frozen(11);
    published.mutable_activation()->set_committed(11);
    *base.mutable_changelog_pair() = published;
    base.set_changelog_tablet_id(companion.tablet_id());
    rows.mutable_staged_changelog()->mutable_plan()->set_source_period_id(0);
    rows.set_start_version(11);
    rows.set_end_version(11);
    rows.set_rowset_state(VISIBLE);
    rows.mutable_commit_tso()->set_start_tso(-1);
    rows.mutable_commit_tso()->set_end_tso(-1);
    rows.mutable_staged_publish()->set_version(11);
    rows.mutable_staged_publish()->set_event_tso(499);
    const auto accepts = [&](const RowsetMetaPB& row) {
        return StagedWriteSource::matches_frozen_write(base, companion, row);
    };
    ASSERT_TRUE(accepts(rows));
    EXPECT_FALSE(before_recording_period(base, companion, rows, 40, 501));
    auto reject = [&](auto mutate) {
        auto other = rows;
        mutate(other);
        EXPECT_FALSE(accepts(other));
    };
    reject([](auto& r) { r.mutable_staged_publish()->set_event_tso(500); });
    reject([](auto& r) { r.mutable_staged_publish()->set_version(10); });
    reject([](auto& r) { r.clear_staged_publish(); });
    reject([](auto& r) { r.mutable_commit_tso()->set_start_tso(1); });
    reject([](auto& r) { r.mutable_staged_changelog()->mutable_plan()->set_source_period_id(7); });
    reject([](auto& r) { r.set_txn_id(21); });
    reject([](auto& r) { r.mutable_tablet_uid()->set_lo(34); });
    reject([](auto& r) { r.mutable_staged_changelog()->mutable_plan()->clear_mapping(); });
    *base.mutable_changelog_pair() = installed_owner();
    EXPECT_FALSE(accepts(rows));
}

TEST_F(StagedWriteSourceTest, SnapshotRequiresTheInstalledRangeAndKeepsNativePredicate) {
    auto published = installed_owner();
    *base.mutable_changelog_pair() = published;
    base.set_changelog_tablet_id(companion.tablet_id());
    auto old = rows;
    old.clear_staged_changelog();
    old.clear_load_id();
    old.clear_txn_id();
    old.set_rowset_state(VISIBLE);
    old.set_rowset_type(BETA_ROWSET);
    old.set_segments_overlap_pb(NONOVERLAPPING);
    old.set_db_id(-1);
    old.set_table_id(-1);
    old.set_index_id(0);
    old.set_start_version(0);
    old.set_end_version(10);
    old.set_num_segments(1);
    old.set_num_rows(4);
    old.mutable_commit_tso()->set_start_tso(-1);
    old.mutable_commit_tso()->set_end_tso(-1);
    *base.add_rs_metas() = old;
    auto fresh = rows;
    fresh.clear_staged_changelog();
    fresh.set_rowset_id_v2("0200000000000001000000000000000200000000000000030000000000000005");
    fresh.set_rowset_state(VISIBLE);
    fresh.set_start_version(11);
    fresh.set_end_version(11);
    fresh.mutable_commit_tso()->set_start_tso(505);
    fresh.mutable_commit_tso()->set_end_tso(505);
    *base.add_rs_metas() = fresh;
    auto* merged = companion.add_rs_metas();
    *merged = old;
    merged->set_tablet_id(companion.tablet_id());
    *merged->mutable_tablet_uid() = companion.tablet_uid();
    merged->set_rowset_id_v2("0200000000000001000000000000000200000000000000030000000000000006");
    merged->set_end_version(11);
    merged->set_is_changelog(true);

    std::string path = testing::TempDir() + "snapshot-frozen-XXXXXX";
    ASSERT_NE(nullptr, mkdtemp(path.data()));
    rocksdb::Options options;
    options.create_if_missing = true;
    options.max_background_jobs = 1;
    rocksdb::DB* raw = nullptr;
    ASSERT_TRUE(rocksdb::DB::Open(options, path, &raw).ok());
    std::unique_ptr<rocksdb::DB> db(raw);
    ASSERT_TRUE(db->Put({}, "tabletmeta_12_17", base.SerializeAsString()).ok());
    ASSERT_TRUE(db->Put({}, "tabletmeta_15_0", companion.SerializeAsString()).ok());
    RecordingPrefix::Bound bound {9, 40, 500, 501, 11};
    std::vector<RowsetMetaPB> captured {fresh, old};
    auto read = [&] {
        return RecordingPrefix::route(*db, db->DefaultColumnFamily(), published, bound, captured, {});
    };
    const auto seq = db->GetLatestSequenceNumber();
    auto result = read();
    ASSERT_TRUE(result);
    ASSERT_EQ(2, result->size());
    EXPECT_EQ(RecordingPrefix::Route::NATIVE, result->at(0));
    EXPECT_EQ(RecordingPrefix::Route::BASELINE, result->at(1));
    bound.exclusive = 500;
    EXPECT_FALSE(read());
    bound.exclusive = 506;
    EXPECT_EQ(result, read());
    captured[1].set_num_rows(5);
    EXPECT_FALSE(read());
    captured[1] = old;
    captured[0].clear_commit_tso();
    EXPECT_FALSE(read());
    captured[0] = fresh;
    captured.push_back(old);
    EXPECT_FALSE(read());
    captured.pop_back();
    bound.period = 41;
    EXPECT_FALSE(read());
    EXPECT_EQ(seq, db->GetLatestSequenceNumber());
    db.reset();
    ASSERT_TRUE(rocksdb::DestroyDB(path, options).ok());
}

TEST_F(StagedWriteSourceTest, SnapshotIncludesOnlyTheInstalledPrePeriodCompaction) {
    *base.mutable_changelog_pair() = installed_owner();
    base.set_changelog_tablet_id(companion.tablet_id());
    RowsetMetaPB range = rows;
    range.clear_staged_changelog();
    range.clear_load_id();
    range.clear_txn_id();
    range.set_start_version(0);
    range.set_end_version(10);
    range.set_rowset_type(BETA_ROWSET);
    range.set_rowset_state(VISIBLE);
    range.set_num_segments(1);
    range.set_num_rows(4);
    range.set_segments_overlap_pb(NONOVERLAPPING);
    range.set_db_id(-1);
    range.set_table_id(-1);
    range.set_index_id(0);
    range.mutable_commit_tso()->set_start_tso(-1);
    range.mutable_commit_tso()->set_end_tso(-1);
    const auto accepts = [&](const TabletMetaPB& current, const RowsetMetaPB& row) {
        return before_recording_period(current, companion, row, 40, 501);
    };
    EXPECT_FALSE(accepts(base, range));
    *base.add_rs_metas() = range;
    ASSERT_TRUE(accepts(base, range));
    EXPECT_FALSE(before_recording_period(base, companion, range, 41, 501));
    EXPECT_FALSE(before_recording_period(base, companion, range, 40, 500));
    auto changed = range;
    changed.set_num_rows(3);
    EXPECT_FALSE(accepts(base, changed));
    auto header = base;
    *header.add_stale_rs_metas() = range;
    EXPECT_FALSE(accepts(header, range));
    header = base;
    *header.add_rs_metas() = range;
    EXPECT_FALSE(accepts(header, range));
    header.mutable_rs_metas(1)->set_rowset_id_v2("overlap");
    EXPECT_FALSE(accepts(header, range));
    header.mutable_rs_metas(1)->set_start_version(11);
    header.mutable_rs_metas(1)->set_end_version(12);
    EXPECT_TRUE(accepts(header, range));
    const auto rejects = [&](const auto& mutate) {
        auto copy = base;
        auto* row = copy.mutable_rs_metas(0);
        mutate(row);
        EXPECT_FALSE(accepts(copy, *row));
    };
    rejects([](auto* r) { r->set_end_version(11); });
    rejects([](auto* r) { r->set_start_version(-1); });
    rejects([](auto* r) { r->set_table_id(7); });
    rejects([](auto* r) { r->set_index_id(3); });
    rejects([](auto* r) { r->set_db_id(1); });
    rejects([](auto* r) { r->set_tablet_id(4); });
    rejects([](auto* r) { r->mutable_tablet_uid()->set_hi(42); });
    rejects([](auto* r) { r->set_txn_id(5); });
    rejects([](auto* r) { r->set_is_recycled(true); });
    rejects([](auto* r) { r->clear_commit_tso(); });
    rejects([](auto* r) { r->mutable_commit_tso()->set_end_tso(503); });
    rejects([](auto* r) { r->mutable_staged_publish(); });
    rejects([](auto* r) { r->mutable_changelog_group(); });
    EXPECT_EQ(-1, range.commit_tso().start_tso());
}

TEST_F(StagedWriteSourceTest, BaselineRequiresExplicitNativeMarkerAndCannotSupplyEvent) {
    auto pending = capture();
    ASSERT_TRUE(pending);
    auto baseline = [&]() {
        return StagedWriteSource::capture_base_only(plan, pair, 5, -70, base, companion, rows, 11);
    };
    rows.set_start_version(11);
    rows.set_end_version(11);
    rows.mutable_commit_tso()->set_start_tso(-1);
    rows.mutable_commit_tso()->set_end_tso(-1);
    EXPECT_FALSE(baseline());
    rows.set_rowset_state(VISIBLE);
    EXPECT_EQ(pending, baseline());
    EXPECT_FALSE(StagedWriteSource::capture_visible(plan, pair, 5, -70, base, companion, rows, 11, -1));
    EXPECT_FALSE(StagedWriteSource::capture_visible(plan, pair, 5, -70, base, companion, rows, 11, 500));
    rows.mutable_commit_tso()->clear_end_tso();
    EXPECT_FALSE(baseline());
    rows.clear_commit_tso();
    EXPECT_FALSE(baseline());
    rows.mutable_commit_tso()->set_start_tso(500);
    rows.mutable_commit_tso()->set_end_tso(500);
    EXPECT_FALSE(baseline());
    rows.mutable_commit_tso()->set_start_tso(-1);
    rows.mutable_commit_tso()->set_end_tso(-1);
    rows.set_start_version(10);
    EXPECT_FALSE(baseline());
    rows.set_start_version(11);
    plan.set_source_period_id(0);
    EXPECT_FALSE(baseline());
}

TEST_F(StagedWriteSourceTest, PrivatePublishOnlyBelongsToTheOriginalBaseVersion) {
    auto baseline = [&] {
        return StagedWriteSource::capture_base_only(plan, pair, 5, -70, base, companion, rows, 11);
    };
    auto published = [&] {
        return StagedWriteSource::capture_visible(plan, pair, 5, -70, base, companion, rows, 11,
                                                  500);
    };
    ASSERT_TRUE(capture());
    rows.mutable_staged_publish()->set_version(11);
    rows.mutable_staged_publish()->set_event_tso(500);
    EXPECT_FALSE(capture());
    rows.set_rowset_state(VISIBLE);
    rows.set_start_version(11);
    rows.set_end_version(11);
    rows.mutable_commit_tso()->set_start_tso(-1);
    rows.mutable_commit_tso()->set_end_tso(-1);
    ASSERT_TRUE(baseline());
    auto saved = rows.SerializeAsString();
    rows.mutable_staged_publish()->set_version(12);
    EXPECT_FALSE(baseline());
    rows.mutable_staged_publish()->set_version(11);
    rows.mutable_staged_publish()->clear_event_tso();
    EXPECT_FALSE(baseline());
    rows.mutable_staged_publish()->set_event_tso(INT64_MAX);
    EXPECT_FALSE(baseline());
    ASSERT_TRUE(rows.ParseFromString(saved));
    rows.mutable_commit_tso()->set_start_tso(500);
    rows.mutable_commit_tso()->set_end_tso(500);
    EXPECT_FALSE(published());
    rows.clear_staged_publish();
    EXPECT_TRUE(published());
}

TEST_F(StagedWriteSourceTest, MixedReceiptsCannotChangeTheWriterAfterRestart) {
    const auto original = rows.SerializeAsString();
    auto reject = [&](auto set_receipt) {
        ASSERT_TRUE(rows.ParseFromString(original));
        set_receipt(rows);
        EXPECT_FALSE(capture());
        rows.clear_staged_changelog();
        const auto before = rows.SerializeAsString();
        EXPECT_FALSE(bind_staged_rowset(plan, 4, &rows));
        EXPECT_EQ(before, rows.SerializeAsString());
    };
    reject([](auto& r) { r.set_is_changelog(true); });
    reject([](auto& r) { r.mutable_staged_event(); });
    reject([](auto& r) { r.mutable_changelog_group(); });
    ASSERT_TRUE(rows.ParseFromString(original));
    rows.clear_staged_changelog();
    rows.mutable_staged_publish()->set_version(11);
    rows.mutable_staged_publish()->set_event_tso(500);
    EXPECT_FALSE(bind_staged_rowset(plan, 4, &rows));
    rows.clear_staged_publish();
    ASSERT_TRUE(bind_staged_rowset(plan, 4, &rows));
    EXPECT_EQ(original, rows.SerializeAsString());
}

TEST_F(StagedWriteSourceTest, PrivateEventCleanupRejectsAnOverlappingBaseOrGroupReceipt) {
    auto event = rows;
    event.clear_staged_changelog();
    event.set_rowset_state(VISIBLE);
    event.set_is_changelog(true);
    event.set_tablet_id(companion.tablet_id());
    event.set_tablet_schema_hash(companion.schema_hash());
    event.set_index_id(plan.companion_index_id());
    *event.mutable_tablet_uid() = companion.tablet_uid();
    event.set_rowset_id_v2("0200000000000001000000000000000200000000000000030000000000000005");
    event.set_start_version(11);
    event.set_end_version(11);
    event.set_num_rows(1);
    event.mutable_commit_tso()->set_start_tso(500);
    event.mutable_commit_tso()->set_end_tso(500);
    auto* proof = event.mutable_staged_event();
    *proof->mutable_source() = rows.staged_changelog();
    *proof->mutable_pair() = pair;
    *proof->mutable_companion_uid() = companion.tablet_uid();
    proof->set_prefix_version(10);
    proof->set_lower_bound(490);
    proof->set_event_tso(500);
    proof->set_version(11);
    proof->set_event_rowset_id(event.rowset_id_v2());
    proof->set_event_rows(1);
    auto owns = [&] { return owns_private_event(event, pair, companion.tablet_uid(), 2, 5); };
    ASSERT_TRUE(owns());
    event.mutable_staged_publish()->set_version(11);
    event.mutable_staged_publish()->set_event_tso(500);
    EXPECT_FALSE(owns());
    event.clear_staged_publish();
    *event.mutable_staged_changelog() = rows.staged_changelog();
    EXPECT_FALSE(owns());
    event.clear_staged_changelog();
    event.mutable_changelog_group();
    EXPECT_FALSE(owns());
    event.clear_changelog_group();
    EXPECT_TRUE(owns());
}

TEST_F(StagedWriteSourceTest, GroupRecoveryAndActivationRejectMixedPublicationReceipts) {
    rows.clear_staged_changelog();
    auto child = rows;
    child.set_tablet_id(companion.tablet_id());
    child.set_tablet_schema_hash(companion.schema_hash());
    *child.mutable_tablet_uid() = companion.tablet_uid();
    child.set_index_id(plan.companion_index_id());
    child.set_is_changelog(true);
    child.set_rowset_id_v2("0200000000000001000000000000000200000000000000030000000000000005");
    PChangelogGroupBinding group;
    ASSERT_TRUE(bind_group(pair, rows, child, &group));
    *rows.mutable_changelog_group() = group;
    *child.mutable_changelog_group() = group;
    ASSERT_TRUE(committed_group(rows, child));

    auto owner = pair;
    owner.set_phase(ChangelogPairPB::PUBLISHED);
    auto* cut = owner.mutable_activation();
    cut->set_version(2);
    cut->set_db_id(plan.db_id());
    cut->set_table_id(plan.table_id());
    cut->set_partition_id(rows.partition_id());
    cut->set_backend_id(9);
    cut->set_source_period_id(0);
    cut->set_base_schema_hash(base.schema_hash());
    cut->set_base_index_id(plan.source_index_id());
    cut->set_companion_index_id(plan.companion_index_id());
    cut->set_frozen(10);
    cut->set_committed(10);
    cut->set_start_tso(490);
    *cut->mutable_base_uid() = base.tablet_uid();
    *cut->mutable_companion_uid() = companion.tablet_uid();
    *cut->mutable_mapping() = plan.mapping();
    ActivationPending::Groups live {{rows.txn_id(), group}};
    ActivationTail pending(10);
    ASSERT_TRUE(pending.pending().begin(live, owner));
    auto with_stamp = [](const RowsetMetaPB& row) {
        auto other = row;
        other.mutable_staged_publish()->set_version(11);
        other.mutable_staged_publish()->set_event_tso(500);
        return other;
    };
    EXPECT_FALSE(committed_group(with_stamp(rows), child));
    EXPECT_FALSE(committed_group(rows, with_stamp(child)));
    ASSERT_TRUE(pending.add(rows, false, true));
    ASSERT_TRUE(pending.add(child, true, true));
    ASSERT_TRUE(pending.pending().confirm(live));

    for (auto* row : {&rows, &child}) {
        row->set_rowset_state(VISIBLE);
        row->set_start_version(11);
        row->set_end_version(11);
        row->mutable_commit_tso()->set_start_tso(500);
        row->mutable_commit_tso()->set_end_tso(500);
    }
    ActivationTail visible(10);
    ASSERT_TRUE(visible.add(rows, false, false));
    ASSERT_TRUE(visible.add(child, true, false));
    EXPECT_TRUE(visible.live(rows, false));
    EXPECT_FALSE(visible.live(with_stamp(rows), false));
    EXPECT_FALSE(visible.add(with_stamp(child), true, true));
    ActivationTail mixed(10);
    EXPECT_FALSE(mixed.add(with_stamp(rows), false, false));
    EXPECT_FALSE(mixed.add(with_stamp(child), true, false));
    PendingPublishInfoPB receipt;
    receipt.set_transaction_id(rows.txn_id());
    receipt.set_partition_id(rows.partition_id());
    receipt.set_commit_tso(500);
    *receipt.mutable_changelog_column_mappings() = plan.mapping();
    auto verify = [&] {
        return visible.verify(pair, *cut, companion, [&](const auto&, const auto&, auto* result) {
            *result = receipt;
            return true;
        });
    };
    ASSERT_TRUE(verify());
    receipt.mutable_staged_publish()->mutable_stamp()->set_version(11);
    EXPECT_FALSE(verify());
    receipt.clear_staged_publish();
    EXPECT_TRUE(verify());
}

TEST_F(StagedWriteSourceTest, PrivateOrderSurvivesReopenAndCannotBeRetimed) {
    PendingPublishInfoPB record;
    record.set_partition_id(5);
    record.set_transaction_id(20);
    record.set_commit_tso(-1);
    auto* pending = record.mutable_staged_publish();
    *pending->mutable_plan() = plan;
    pending->set_partition_id(5);
    pending->mutable_stamp()->set_version(11);
    pending->mutable_stamp()->set_event_tso(500);
    PendingPublishInfoPB recovered;
    ASSERT_TRUE(recovered.ParseFromString(record.SerializeAsString()));
    auto retry = recovered.staged_publish();
    auto ordered = [&](int64_t event) {
        return StagedWriteSource::capture_ordered(plan, pair, 5, -70, base, companion, rows, 11, 10,
                                                  490, event);
    };
    const auto identity = rows.staged_changelog().SerializeAsString();
    rows.set_start_version(11);
    rows.set_end_version(11);
    rows.mutable_commit_tso()->set_start_tso(-1);
    rows.mutable_commit_tso()->set_end_tso(-1);
    EXPECT_FALSE(stamp_staged_publish(retry, 4, &rows));
    rows.set_rowset_state(VISIBLE);
    EXPECT_TRUE(ordered(500));
    ASSERT_TRUE(stamp_staged_publish(retry, 4, &rows));
    std::string serialized = rows.SerializeAsString();
    rows.Clear();
    ASSERT_TRUE(rows.ParseFromString(serialized));
    ASSERT_TRUE(rows.has_staged_publish());
    EXPECT_EQ(identity, rows.staged_changelog().SerializeAsString());
    EXPECT_EQ(-1, rows.commit_tso().start_tso());
    EXPECT_EQ(-1, rows.commit_tso().end_tso());
    EXPECT_TRUE(stamp_staged_publish(retry, 4, &rows));
    EXPECT_TRUE(ordered(500));
    EXPECT_FALSE(ordered(501));
    retry.mutable_stamp()->set_event_tso(501);
    EXPECT_FALSE(stamp_staged_publish(retry, 4, &rows));
    EXPECT_EQ(serialized, rows.SerializeAsString());
    rows.mutable_staged_publish()->set_version(12);
    EXPECT_FALSE(ordered(500));
    rows.mutable_staged_publish()->clear_version();
    EXPECT_FALSE(ordered(500));
    rows.mutable_staged_publish()->set_version(11);
    rows.mutable_staged_publish()->clear_event_tso();
    EXPECT_FALSE(ordered(500));
}

TEST_F(StagedWriteSourceTest, RejectForeignPublishEvidenceWithoutChangingBaseRows) {
    rows.set_start_version(11);
    rows.set_end_version(11);
    rows.set_rowset_state(VISIBLE);
    rows.mutable_commit_tso()->set_start_tso(-1);
    rows.mutable_commit_tso()->set_end_tso(-1);
    PStagedPendingPublish pending;
    *pending.mutable_plan() = plan;
    pending.set_partition_id(5);
    pending.mutable_stamp()->set_version(11);
    pending.mutable_stamp()->set_event_tso(500);
    auto reject = [&](auto change) {
        auto request = pending;
        auto candidate = rows;
        change(request, candidate);
        auto before = candidate.SerializeAsString();
        EXPECT_FALSE(stamp_staged_publish(request, 4, &candidate));
        EXPECT_EQ(before, candidate.SerializeAsString());
    };
    reject([](auto& p, auto&) { p.set_partition_id(6); });
    reject([](auto& p, auto&) { p.mutable_stamp()->set_version(12); });
    reject([](auto& p, auto&) { p.mutable_stamp()->clear_event_tso(); });
    reject([](auto& p, auto&) { p.mutable_stamp()->set_event_tso(INT64_MAX); });
    reject([](auto& p, auto&) { p.mutable_plan()->set_job_id(41); });
    reject([](auto& p, auto&) { p.mutable_plan()->set_source_period_id(8); });
    reject([](auto& p, auto&) { p.mutable_plan()->set_companion_index_id(9); });
    reject([](auto& p, auto&) { p.mutable_plan()->clear_mapping(); });
    reject([](auto&, auto& r) { r.set_rowset_id_v2("other"); });
    reject([](auto&, auto& r) { r.set_tablet_id(13); });
    reject([](auto&, auto& r) { r.mutable_tablet_uid()->set_lo(81); });
    reject([](auto&, auto& r) { r.mutable_load_id()->set_hi(44); });
    reject([](auto&, auto& r) { r.set_table_id(9); });
    reject([](auto&, auto& r) { r.set_txn_id(21); });
    reject([](auto&, auto& r) { r.set_start_version(10); });
    reject([](auto&, auto& r) { r.set_schema_version(5); });
    reject([](auto&, auto& r) { r.clear_staged_changelog(); });
    reject([](auto&, auto& r) { r.mutable_commit_tso()->set_start_tso(500); });
    reject([](auto&, auto& r) { r.mutable_commit_tso()->clear_end_tso(); });
    EXPECT_FALSE(stamp_staged_publish(pending, 5, &rows));
    EXPECT_TRUE(stamp_staged_publish(pending, 4, &rows));
}

TEST_F(StagedWriteSourceTest, CheckpointRequiresUniqueActiveVersionAndConsistentStandaloneCopy) {
    rows.set_rowset_state(VISIBLE);
    rows.set_start_version(11);
    rows.set_end_version(11);
    std::vector<std::string> values(2);
    RowsetMetaPB selected;
    auto read = [&]() {
        return StagedWriteSource::visible_rows(base, values, 11, rows.rowset_id_v2(), &selected);
    };
    EXPECT_FALSE(read());
    values.push_back(rows.SerializeAsString());
    EXPECT_TRUE(read());
    *base.add_rs_metas() = rows;
    EXPECT_TRUE(read());
    values.back().clear();
    EXPECT_FALSE(read());
    auto conflicting = rows;
    conflicting.mutable_load_id()->set_hi(81);
    values.back() = conflicting.SerializeAsString();
    EXPECT_FALSE(read());
    values.pop_back();
    ASSERT_TRUE(read());
    EXPECT_EQ(rows.SerializeAsString(), selected.SerializeAsString());
    *base.add_rs_metas() = rows;
    EXPECT_FALSE(read());
    base.mutable_rs_metas()->RemoveLast();
    base.mutable_rs_metas(0)->set_end_version(12);
    EXPECT_FALSE(read());
    base.clear_rs_metas();
    *base.add_stale_rs_metas() = rows;
    values.push_back(rows.SerializeAsString());
    EXPECT_FALSE(read());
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

    // Publish a full rowset directly into the checkpoint and retire its separate
    // metadata. Reopen the store so no in-memory transaction can supply evidence.
    rows.mutable_load_id()->set_lo(42);
    rows.set_rowset_state(VISIBLE);
    rows.set_start_version(11);
    rows.set_end_version(11);
    rows.mutable_commit_tso()->set_start_tso(500);
    rows.mutable_commit_tso()->set_end_tso(500);
    *base.add_rs_metas() = rows;
    auto checkpoint = batch();
    checkpoint.Delete(keys[2]);
    ASSERT_TRUE(db->Write(sync, &checkpoint).ok());
    db.reset();
    raw = nullptr;
    ASSERT_TRUE(rocksdb::DB::Open(options, path, &raw).ok());
    db.reset(raw);
    auto snapshot = [&]() {
        return meta_snapshot::read(*db, db->DefaultColumnFamily(), keys, partial, &values, true);
    };
    EXPECT_TRUE(read().IsNotFound());
    ASSERT_TRUE(snapshot().ok());
    ASSERT_EQ(2, values.size());
    TabletMetaPB reloaded;
    TabletMetaPB target;
    RowsetMetaPB selected;
    ASSERT_TRUE(reloaded.ParseFromString(values[0]));
    ASSERT_TRUE(target.ParseFromString(values[1]));
    ASSERT_TRUE(StagedWriteSource::visible_rows(reloaded, values, 11, rows.rowset_id_v2(), &selected));
    EXPECT_EQ(expected, StagedWriteSource::capture_visible(plan, pair, 5, -70, reloaded, target,
                                                            selected, 11, 500));
    ASSERT_TRUE(db->Put(sync, partial, "late").ok());
    EXPECT_TRUE(snapshot().IsAborted());
    EXPECT_TRUE(values.empty());
    ASSERT_TRUE(db->Delete(sync, partial).ok());
    ASSERT_TRUE(db->Delete(sync, keys[0]).ok());
    EXPECT_TRUE(snapshot().IsNotFound());
    EXPECT_TRUE(values.empty());
    db.reset();
    EXPECT_TRUE(rocksdb::DestroyDB(path, options).ok());
}

TEST_F(StagedWriteSourceTest, SpeculativePrefetchReacquiresAfterEarlyRefusal) {
    StagedChangelogLsns pool;
    std::vector<int64_t> ids;
    auto first = pool.take(11, 0, 8, &ids);
    std::vector<int> pauses;
    uint64_t last = 0;
    auto fetch = [&](StagedChangelogLsns::Request req) -> StagedLsnReply {
        EXPECT_GT(req.ticket, last);
        EXPECT_EQ(req.job, 11);
        EXPECT_EQ(req.length, 8);
        last = req.ticket;
        if (pauses.size() < 2) {
            return {0, 0, 0, StagedLsnReply::Retry::TRANSPORT};
        }
        pool.finish(first, 11, 5, 8);
        EXPECT_EQ(0, pool.take(11, 1, 8, &ids).ticket);
        EXPECT_TRUE(ids.empty());
        return {11, 90, 8};
    };
    fetch_staged_range(pool, first, true, fetch, [&](int ms) { pauses.push_back(ms); });
    EXPECT_EQ((std::vector<int> {8, 16}), pauses);
    pool.take(11, 2, 8, &ids);
    EXPECT_EQ((std::vector<int64_t> {90, 91}), ids);
}

TEST_F(StagedWriteSourceTest, SpeculativePrefetchYieldsToFreshSenderAndReplacementJob) {
    for (int64_t job : {11, 12}) {
        StagedChangelogLsns pool;
        std::vector<int64_t> ids;
        auto first = pool.take(11, 0, 8, &ids);
        int calls = 0;
        auto reject = [&](auto) {
            ++calls;
            return StagedLsnReply {0, 0, 0, StagedLsnReply::Retry::TRANSPORT};
        };
        fetch_staged_range(pool, first, true, reject, [&](int) {
            auto fresh = pool.take(job, 0, 8, &ids);
            ASSERT_GT(fresh.ticket, first.ticket);
            pool.finish(fresh, job, 80, 8);
        });
        EXPECT_EQ(calls, 1);
        pool.take(job, 2, 8, &ids);
        EXPECT_EQ((std::vector<int64_t> {80, 81}), ids);
    }
}

TEST_F(StagedWriteSourceTest, FailedStagingPrefetchIsBoundedAndNeverRetriesPayload) {
    for (bool speculative : {true, false}) {
        StagedChangelogLsns pool;
        std::vector<int64_t> ids;
        int attempts = 0;
        int elapsed = 0;
        auto reject = [&](auto) {
            ++attempts;
            return StagedLsnReply {0, 0, 0, StagedLsnReply::Retry::TRANSPORT};
        };
        auto first = pool.take(11, speculative ? 0 : 1, 8, &ids);
        fetch_staged_range(pool, first, speculative, reject, [&](int ms) { elapsed += ms; });
        EXPECT_EQ(attempts, speculative ? 6 : 1);
        EXPECT_EQ(elapsed, speculative ? 248 : 0);
        auto next = pool.take(11, 2, 8, &ids);
        EXPECT_TRUE(ids.empty());
        EXPECT_GT(next.ticket, first.ticket);
        fetch_staged_range(pool, next, true, [](auto) { return StagedLsnReply {12, 70, 8}; },
                           [](int) { ADD_FAILURE(); });
        EXPECT_GT(pool.take(11, 2, 8, &ids).ticket, next.ticket);
        EXPECT_TRUE(ids.empty());
    }
}

TEST_F(StagedWriteSourceTest, ColdRangeSurvivesSlowPreparationWithoutResendingRows) {
    StagedChangelogLsns pool;
    std::vector<int64_t> ids;
    auto first = pool.take(11, 0, 8, &ids);
    int elapsed = 0;
    int calls = 0;
    auto fetch = [&](auto request) -> StagedLsnReply {
        EXPECT_EQ(11, request.job);
        EXPECT_EQ(8, request.length);
        ++calls;
        if (elapsed < 1500) {
            return {0, 0, 0, StagedLsnReply::Retry::PREPARATION};
        }
        return {11, 90, 8};
    };
    fetch_staged_range(pool, first, true, fetch, [&](int ms) {
        EXPECT_LE(ms, 128);
        elapsed += ms;
    });
    // The first sender opens after the leader installs its job. It must not retry its batch.
    EXPECT_GT(calls, 6);
    EXPECT_EQ(0, pool.take(11, 2, 8, &ids).ticket);
    EXPECT_EQ((std::vector<int64_t> {90, 91}), ids);
    pool.finish(first, 11, 200, 8);
    pool.take(11, 2, 8, &ids);
    EXPECT_EQ((std::vector<int64_t> {92, 93}), ids);
}

TEST_F(StagedWriteSourceTest, RefusedPreparationCannotBlockSendersOrRecycleOldTickets) {
    for (bool speculative : {false, true}) {
        StagedChangelogLsns pool;
        std::vector<int64_t> ids;
        auto first = pool.take(11, 0, 8, &ids);
        int calls = 0;
        int elapsed = 0;
        auto refused = [&](auto) {
            ++calls;
            EXPECT_EQ(0, pool.take(11, 1, 8, &ids).ticket);
            EXPECT_TRUE(ids.empty());
            return StagedLsnReply {0, 0, 0, StagedLsnReply::Retry::PREPARATION};
        };
        fetch_staged_range(pool, first, speculative, refused, [&](int ms) { elapsed += ms; });
        EXPECT_EQ(speculative ? 20 : 1, calls);
        EXPECT_EQ(speculative ? 2040 : 0, elapsed);
        auto next = pool.take(11, 2, 8, &ids);
        EXPECT_GT(next.ticket, first.ticket);
        EXPECT_TRUE(ids.empty());
    }
}

TEST_F(StagedWriteSourceTest, ReplacementDuringExtendedPrefetchWinsImmediately) {
    StagedChangelogLsns pool;
    std::vector<int64_t> ids;
    auto first = pool.take(11, 0, 8, &ids);
    int attempts = 0;
    auto refused = [&](auto) {
        ++attempts;
        return StagedLsnReply {0, 0, 0, StagedLsnReply::Retry::PREPARATION};
    };
    fetch_staged_range(pool, first, true, refused, [&](int) {
        if (attempts == 7) {
            auto fresh = pool.take(12, 0, 8, &ids);
            ASSERT_GT(fresh.ticket, first.ticket);
            pool.finish(fresh, 12, 100, 8);
        }
    });
    EXPECT_EQ(7, attempts);
    pool.finish(first, 11, 50, 8);
    pool.take(12, 2, 8, &ids);
    EXPECT_EQ((std::vector<int64_t> {100, 101}), ids);
}

TEST_F(StagedWriteSourceTest, FetchInFlightNeverBlocksOrReusesIssuedRows) {
    StagedChangelogLsns pool;
    std::vector<int64_t> ids {987};
    auto first = pool.take(11, 0, 8, &ids);
    ASSERT_GT(first.ticket, 0);
    ASSERT_TRUE(ids.empty());
    std::thread sender([&] {
        EXPECT_EQ(0, pool.take(11, 2, 8, &ids).ticket);
        EXPECT_TRUE(ids.empty());
    });
    sender.join();
    pool.finish(first, 11, 50, 8);
    auto next = pool.take(11, 5, 8, &ids);
    ASSERT_EQ((std::vector<int64_t> {50, 51, 52, 53, 54}), ids);
    ASSERT_NE(0, next.ticket);
    pool.finish(first, 11, 50, 8);
    EXPECT_EQ(0, pool.take(11, 4, 8, &ids).ticket);
    EXPECT_TRUE(ids.empty());
    pool.finish(next, 11, 58, 8);
    pool.take(11, 4, 8, &ids);
    EXPECT_EQ((std::vector<int64_t> {55, 56, 57, 58}), ids);
}

TEST_F(StagedWriteSourceTest, StaleOrIncompleteStagingReplyCannotAllocate) {
    StagedChangelogLsns pool;
    std::vector<int64_t> ids;
    auto old = pool.take(14, 2, 8, &ids);
    auto current = pool.take(15, 2, 8, &ids);
    ASSERT_TRUE(ids.empty());
    ASSERT_GT(current.ticket, old.ticket);
    pool.finish(old, 14, 100, 8);
    EXPECT_EQ(0, pool.take(15, 2, 8, &ids).ticket);
    ASSERT_TRUE(ids.empty());
    pool.finish(current, 14, 100, 8);
    auto again = pool.take(15, 2, 8, &ids);
    ASSERT_TRUE(ids.empty());
    pool.finish(again, 15, 120, 7);
    auto retry = pool.take(15, 2, 8, &ids);
    ASSERT_TRUE(ids.empty());
    pool.finish(retry, 15, std::numeric_limits<int64_t>::max() - 1, 8);
    auto last = pool.take(15, 2, 8, &ids);
    ASSERT_TRUE(ids.empty());
    pool.finish(last, 15, 120, 8);
    EXPECT_EQ(0, pool.take(14, 2, 8, &ids).ticket);
    ASSERT_TRUE(ids.empty());
    pool.take(15, 2, 8, &ids);
    EXPECT_EQ((std::vector<int64_t> {120, 121}), ids);
}

TEST_F(StagedWriteSourceTest, NewSinkPrefetchSurvivesBothOrdersOfLateCompletion) {
    for (bool old_first : {true, false}) {
        StagedChangelogLsns pool;
        std::vector<int64_t> ids;
        auto stale = pool.take(11, 0, 8, &ids);
        ASSERT_GT(stale.ticket, 0);
        auto fresh = pool.take(12, 0, 8, &ids);
        ASSERT_GT(fresh.ticket, stale.ticket);
        ASSERT_TRUE(ids.empty());
        ASSERT_EQ(0, pool.take(12, 0, 8, &ids).ticket);
        if (old_first) {
            pool.finish(stale, 11, 10, 8);
        }
        pool.finish(fresh, 12, 30, 8);
        if (!old_first) {
            pool.finish(stale, 11, 10, 8);
        }
        ASSERT_EQ(0, pool.take(11, 2, 8, &ids).ticket);
        ASSERT_TRUE(ids.empty());
        ASSERT_EQ(0, pool.take(12, 2, 8, &ids).ticket);
        EXPECT_EQ((std::vector<int64_t> {30, 31}), ids);
        pool.finish(stale, 11, 10, 8);
        pool.finish(fresh, 12, 30, 8);
        pool.take(12, 2, 8, &ids);
        EXPECT_EQ((std::vector<int64_t> {32, 33}), ids);
    }
}

TEST_F(StagedWriteSourceTest, ConcurrentSendersUseDisjointStagingRanges) {
    StagedChangelogLsns pool;
    std::vector<int64_t> ids;
    auto first = pool.take(11, 0, 64, &ids);
    pool.finish(first, 11, 90, 64);
    std::vector<std::vector<int64_t>> issued(8);
    std::latch ready(8);
    std::vector<std::thread> senders;
    for (size_t i = 0; i < issued.size(); ++i) {
        senders.emplace_back([&, i] {
            ready.arrive_and_wait();
            pool.take(11, 4, 64, &issued[i]);
        });
    }
    for (auto& t : senders) {
        t.join();
    }
    for (const auto& chunk : issued) {
        ASSERT_TRUE(chunk.empty() || chunk.size() == 4);
        ids.insert(ids.end(), chunk.begin(), chunk.end());
    }
    ASSERT_FALSE(ids.empty());
    std::sort(ids.begin(), ids.end());
    for (size_t i = 0; i < ids.size(); ++i) {
        EXPECT_EQ(90 + i, ids[i]);
    }
}

} // namespace
} // namespace doris::changelog_pair

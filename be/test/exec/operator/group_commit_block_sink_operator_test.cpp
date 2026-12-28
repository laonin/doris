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

#include "exec/operator/group_commit_block_sink_operator.h"

#include <gen_cpp/Descriptors_types.h>
#include <gtest/gtest.h>

#include "common/config.h"
#include "core/column/column_array.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "exec/sink/vtablet_block_convertor.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/mock/mock_descriptors.h"
#include "testutil/test_config.h"

namespace doris {

DORIS_TEST_CONFIG(GroupCommitBlockSinkTest, AsyncEosAfterInternalCancellation) {
    config::group_commit_wal_sync_before_ack = false;
}

TEST(GroupCommitBlockSinkTest, AsyncEosAfterInternalCancellation) {
    RowDescriptor row_desc;
    std::vector<TExpr> expressions;
    GroupCommitBlockSinkOperatorX sink(0, row_desc, expressions);
    RuntimeState state;
    GroupCommitBlockSinkLocalState local(&sink, &state);
    std::string label = "async_eos";
    auto queue = std::make_shared<LoadBlockQueue>(
            UniqueId(), label, 1, 0, 1, std::make_shared<std::atomic_size_t>(0), false, 60000, 1);
    local._load_block_queue = queue;
    local._group_commit_mode = TGroupCommitMode::ASYNC_MODE;
    const UniqueId id(0, 1);
    ASSERT_TRUE(queue->add_load_id(id, std::make_shared<Dependency>(0, 0, label)).ok());
    queue->cancel(Status::Cancelled("internal load cancelled after append"));
    EXPECT_TRUE(local._finish_load(id).ok());
    EXPECT_FALSE(queue->contain_load_id(id));
}

TEST(GroupCommitBlockSinkTest, KeepOwnerAndFindCompatibleQueueAcrossVersions) {
    auto bytes = std::make_shared<std::atomic_size_t>(0);
    GroupCommitTable table(nullptr, nullptr, 1, 2, bytes, nullptr);
    std::string label = "overlap";
    auto dep = std::make_shared<Dependency>(0, 0, label);
    for (int i = 1; i <= 2; ++i) {
        UniqueId id(1, i);
        table._load_block_queues.emplace(
                id, std::make_shared<LoadBlockQueue>(id, label, i, i, i, bytes, false, 60000, 1));
    }
    // Exercise both orders without assuming a particular unordered_map iteration order.
    auto it = table._load_block_queues.begin();
    auto first = it++->second;
    auto second = it->second;
    std::shared_ptr<LoadBlockQueue> selected;
    auto route = [&](int64_t version, int64_t indexes, const UniqueId& id) {
        selected.reset();
        return table.get_first_block_load_queue(2, version, indexes, id, selected, 0,
                                                TGroupCommitMode::SYNC_MODE, dep, dep);
    };
    const UniqueId old_load(2, 1);
    const UniqueId new_load(2, 2);
    ASSERT_TRUE(route(first->schema_version, first->index_size, old_load).ok());
    ASSERT_EQ(selected, first);
    ASSERT_TRUE(route(second->schema_version, second->index_size, new_load).ok());
    ASSERT_EQ(selected, second);
    ASSERT_FALSE(first->contain_load_id(new_load));
    ASSERT_TRUE(route(first->schema_version, first->index_size, new_load).ok());
    EXPECT_EQ(selected, second);
    EXPECT_EQ(1, second->group_commit_load_count.load());
    EXPECT_TRUE(table._create_plan_deps.empty());
    // A version match alone cannot authorize a different index layout.
    const UniqueId incompatible(2, 3);
    EXPECT_FALSE(route(first->schema_version, second->index_size, incompatible).ok());
    EXPECT_EQ(nullptr, selected);
    EXPECT_FALSE(first->contain_load_id(incompatible));
    EXPECT_FALSE(second->contain_load_id(incompatible));

    // Opening a companion index can change just the index count.
    second->schema_version = first->schema_version;
    ASSERT_TRUE(route(first->schema_version, second->index_size, incompatible).ok());
    EXPECT_EQ(selected, second);
    EXPECT_FALSE(first->contain_load_id(incompatible));
    EXPECT_TRUE(table._create_plan_deps.empty());
}

TEST(GroupCommitBlockSinkTest, OldGroupUsesActivatedQueueWithoutReplanning) {
    auto bytes = std::make_shared<std::atomic_size_t>(0);
    GroupCommitTable table(nullptr, nullptr, 1, 2, bytes, nullptr);
    std::string label = "activation";
    auto dep = std::make_shared<Dependency>(0, 0, label);
    UniqueId instance(1, 1);
    auto queue = std::make_shared<LoadBlockQueue>(instance, label, 9, 12, 1, bytes, false, 60000, 1);
    table._load_block_queues.emplace(instance, queue);
    std::shared_ptr<LoadBlockQueue> selected;
    auto route = [&](int64_t version, int64_t indexes, int64_t id) {
        selected.reset();
        return table.get_first_block_load_queue(2, version, indexes, UniqueId(2, id), selected, 0,
                                                TGroupCommitMode::SYNC_MODE, dep, dep);
    };
    EXPECT_FALSE(route(11, 1, 1).ok());
    EXPECT_EQ(nullptr, selected);
    queue->previous_slot_count = 2;
    queue->added_slots = {"__DORIS_COMMIT_TSO_COL__", "__DORIS_ROW_LSN_COL__"};
    ASSERT_TRUE(route(11, 1, 2).ok());
    ASSERT_EQ(selected, queue);
    EXPECT_TRUE(route(12, 1, 3).ok());
    EXPECT_EQ(selected, queue);
    EXPECT_FALSE(route(10, 1, 4).ok());
    EXPECT_FALSE(route(13, 1, 5).ok());
    EXPECT_FALSE(route(11, 2, 6).ok());
    ASSERT_TRUE(route(11, 1, 2).ok());
    EXPECT_EQ(selected, queue);
    EXPECT_EQ(2, queue->group_commit_load_count.load());
    EXPECT_TRUE(table._create_plan_deps.empty());
}

TEST(GroupCommitBlockSinkTest, ActivatedLoadPlansAlongsideThePreviousOpenQueue) {
    auto bytes = std::make_shared<std::atomic_size_t>(0);
    GroupCommitTable table(nullptr, nullptr, 1, 2, bytes, nullptr);
    table._is_creating_plan_fragment = true;
    std::string label = "activation_overlap";
    auto create = std::make_shared<Dependency>(0, 0, label);
    auto put = std::make_shared<Dependency>(0, 0, label);
    auto prior = std::make_shared<LoadBlockQueue>(UniqueId(1, 1), label, 9, 11, 1, bytes, false,
                                                  60000, 1);
    table._load_block_queues.emplace(UniqueId(1, 1), prior);
    const UniqueId old_id(2, 1);
    const UniqueId new_id(2, 2);
    std::shared_ptr<LoadBlockQueue> selected;
    auto route = [&](int64_t version, int64_t indexes, const UniqueId& id, bool activated) {
        selected.reset();
        return table.get_first_block_load_queue(2, version, indexes, id, selected, 0,
                                                TGroupCommitMode::SYNC_MODE, create, put,
                                                activated);
    };
    ASSERT_TRUE(route(11, 1, old_id, false).ok());
    ASSERT_EQ(prior, selected);
    EXPECT_FALSE(route(12, 1, new_id, false).ok());
    EXPECT_FALSE(route(13, 1, new_id, true).ok());
    EXPECT_FALSE(route(12, 2, new_id, true).ok());
    EXPECT_TRUE(table._create_plan_deps.empty());

    // open() uses the ordinary asynchronous plan dependency. No owner has been
    // assigned yet. The existing load can still write to its original queue.
    auto pending = route(12, 1, new_id, true);
    ASSERT_EQ(1, table._create_plan_deps.count(new_id));
    EXPECT_FALSE(pending.is<ErrorCode::DATA_QUALITY_ERROR>());
    EXPECT_EQ(nullptr, selected);
    EXPECT_FALSE(prior->contain_load_id(new_id));
    ASSERT_TRUE(route(11, 1, old_id, false).ok());
    EXPECT_EQ(prior, selected);
    EXPECT_FALSE(prior->need_commit());

    // Model the normal async completion assigning the ID before waking the sink.
    auto current = std::make_shared<LoadBlockQueue>(UniqueId(1, 2), label, 10, 12, 1, bytes, false,
                                                    60000, 1);
    table._load_block_queues.emplace(UniqueId(1, 2), current);
    const auto& request = table._create_plan_deps.at(new_id);
    ASSERT_TRUE(current->accepts_input(std::get<2>(request), std::get<3>(request)));
    ASSERT_TRUE(current->add_load_id(new_id, std::get<1>(request)).ok());
    std::get<0>(request)->set_ready();
    table._create_plan_deps.erase(new_id);
    ASSERT_TRUE(route(12, 1, new_id, true).ok());
    EXPECT_EQ(current, selected);
    EXPECT_EQ(1, current->group_commit_load_count.load());
    EXPECT_EQ(1, prior->group_commit_load_count.load());
}

TEST(GroupCommitBlockSinkTest, RequireAnInstalledLayoutForSuccessorPlanning) {
    TOlapTableSchemaParam schema;
    schema.db_id = 1;
    schema.table_id = 2;
    schema.version = 12;
    schema.__set_changelog_previous_slot_count(1);
    schema.indexes.resize(1);
    schema.changelog_index_schemas.resize(1);
    schema.indexes.front().changelog_index_id = 20;
    schema.indexes.front().__isset.changelog_column_mappings = true;
    schema.changelog_index_schemas.front().id = 20;
    schema.indexes.front().columns = {"k", "__DORIS_COMMIT_TSO_COL__"};
    schema.slot_descs.resize(2);
    schema.slot_descs.front().colName = "k";
    auto& tail = schema.slot_descs.back();
    tail.colName = "__DORIS_COMMIT_TSO_COL__";
    tail.slotType.types.resize(1);
    tail.slotType.types.front().scalar_type.type = TPrimitiveType::BIGINT;
    auto& columns = schema.indexes.front().columns_desc;
    columns.resize(2);
    columns.front().__set_col_unique_id(0);
    columns.back().__set_col_unique_id(9);
    schema.slot_descs.front().__set_col_unique_id(0);
    tail.__set_col_unique_id(9);
    auto suffix = LoadBlockQueue::changelog_suffix(schema, 1, 2);
    ASSERT_TRUE(suffix.has_value());
    ASSERT_EQ(1, suffix->size());
    EXPECT_EQ(tail.colName, suffix->front());
    tail.__set_col_unique_id(-1);
    columns.back().__set_col_unique_id(-1);
    EXPECT_FALSE(LoadBlockQueue::changelog_suffix(schema, 1, 2));
    tail.__set_col_unique_id(0);
    columns.back().__set_col_unique_id(0);
    EXPECT_FALSE(LoadBlockQueue::changelog_suffix(schema, 1, 2));
    tail.__set_col_unique_id(9);
    EXPECT_FALSE(LoadBlockQueue::changelog_suffix(schema, 1, 2));
    columns.pop_back();
    EXPECT_FALSE(LoadBlockQueue::changelog_suffix(schema, 1, 2));
    columns.emplace_back().__set_col_unique_id(9);
    EXPECT_TRUE(LoadBlockQueue::changelog_suffix(schema, 1, 2).has_value());
    EXPECT_FALSE(LoadBlockQueue::changelog_suffix(schema, 1, 3));
    schema.__isset.staged_changelog_write = true;
    EXPECT_FALSE(LoadBlockQueue::changelog_suffix(schema, 1, 2));
    schema.__isset.staged_changelog_write = false;
    schema.is_partial_update = true;
    EXPECT_FALSE(LoadBlockQueue::changelog_suffix(schema, 1, 2));
    schema.is_partial_update = false;
    schema.changelog_index_schemas.front().id = 21;
    EXPECT_FALSE(LoadBlockQueue::changelog_suffix(schema, 1, 2));
    schema.changelog_index_schemas.front().id = 20;
    tail.is_key = true;
    EXPECT_FALSE(LoadBlockQueue::changelog_suffix(schema, 1, 2));
    tail.is_key = false;
    schema.__isset.changelog_previous_slot_count = false;
    EXPECT_FALSE(LoadBlockQueue::changelog_suffix(schema, 1, 2));
}

TEST(GroupCommitBlockSinkTest, ActivationPadsOnlyTheMissingHiddenTailBeforeBuffering) {
    RowDescriptor row_desc;
    std::vector<TExpr> expressions;
    GroupCommitBlockSinkOperatorX sink(0, row_desc, expressions);
    OlapTableIndexSchema schema {};
    sink._schema = std::make_shared<OlapTableSchemaParam>();
    sink._schema->_indexes = {&schema};
    sink._base_schema_version = 11;
    RuntimeState state;
    GroupCommitBlockSinkLocalState local(&sink, &state);
    std::string label = "pad_tail";
    auto queue = std::make_shared<LoadBlockQueue>(
            UniqueId(), label, 9, 12, 1, std::make_shared<std::atomic_size_t>(0), false, 60000, 1);
    local._load_block_queue = queue;
    local._load_id_removed = true;
    queue->previous_slot_count = 2;
    queue->added_slots = {"__DORIS_COMMIT_TSO_COL__", "__DORIS_ROW_LSN_COL__"};
    auto input = Block::create_shared();
    input->insert({ColumnInt64::create(2, 7), std::make_shared<DataTypeInt64>(), "k"});
    ASSERT_FALSE(local._add_block(&state, input).ok());
    ASSERT_EQ(input->columns(), 1);
    ASSERT_TRUE(local._blocks.empty());
    input->insert({ColumnInt64::create(2, 10), std::make_shared<DataTypeInt64>(), "v"});
    ASSERT_TRUE(local._add_block(&state, input).ok());
    ASSERT_EQ(local._blocks.size(), 1);
    const auto& result = *local._blocks.front();
    ASSERT_EQ(result.columns(), 4);
    ASSERT_EQ(result.rows(), 2);
    EXPECT_EQ(result.get_by_position(2).name, queue->added_slots[0]);
    EXPECT_EQ(result.get_by_position(3).name, queue->added_slots[1]);
    const int64_t expected[] = {7, 10, 0, 0};
    for (size_t col = 0; col < result.columns(); ++col) {
        const auto& values = result.get_by_position(col);
        ASSERT_TRUE(values.type->is_nullable());
        const auto& data = assert_cast<const ColumnInt64&>(*remove_nullable(values.column));
        for (size_t row = 0; row < result.rows(); ++row) {
            EXPECT_FALSE(values.column->is_null_at(row));
            EXPECT_EQ(data.get_data()[row], expected[col]);
        }
    }
}


class GroupCommitAnnValidationTest : public testing::Test {
protected:
    RowDescriptor row_desc;
    std::vector<TExpr> expressions;
    GroupCommitBlockSinkOperatorX sink {0, row_desc, expressions};

    static ColumnWithTypeAndName array_column(const std::vector<size_t>& dimensions,
                                              const std::string& name,
                                              const std::vector<size_t>& null_positions = {}) {
        auto values = ColumnFloat32::create();
        auto offsets = ColumnArray::ColumnOffsets::create();
        size_t total = 0;
        for (auto dimension : dimensions) {
            values->insert_many_defaults(dimension);
            total += dimension;
            offsets->insert_value(total);
        }
        auto nulls = ColumnUInt8::create(total, 0);
        for (auto position : null_positions) {
            nulls->get_data()[position] = 1;
        }
        return {ColumnArray::create(ColumnNullable::create(std::move(values), std::move(nulls)),
                                    std::move(offsets)),
                std::make_shared<DataTypeArray>(std::make_shared<DataTypeFloat32>()), name};
    }
};

TEST_F(GroupCommitAnnValidationTest, ValidateEveryRowAndEveryBlock) {
    sink._ann_columns = {{0, 3, "vec"}};
    Block valid {array_column({3, 3}, "vec")};
    ASSERT_TRUE(sink._validate_ann_vectors(valid).ok());
    for (size_t dimension : {2, 4}) {
        Block invalid {array_column({3, dimension}, "vec")};
        auto status = sink._validate_ann_vectors(invalid);
        ASSERT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("row: 1"), std::string::npos);
    }
    Block sparse {array_column({0, 3, 0, 3, 0}, "vec")};
    test::set_config(config::enable_ann_index_empty_array, false);
    auto status = sink._validate_ann_vectors(sparse);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("enable_ann_index_empty_array=true"), std::string::npos);
    test::set_config(config::enable_ann_index_empty_array, true);
    EXPECT_TRUE(sink._validate_ann_vectors(sparse).ok());
    test::set_config(config::enable_ann_index_empty_array, false);
    EXPECT_FALSE(sink._validate_ann_vectors(sparse).ok());
    // An empty retained batch can occur after ordinary load filtering.
    Block empty {array_column({}, "vec")};
    EXPECT_TRUE(sink._validate_ann_vectors(empty).ok());
}

TEST_F(GroupCommitAnnValidationTest, OnlyIndexedColumnsHaveFixedDimensions) {
    Block block {array_column({0, 1}, "ordinary_array"), array_column({3, 3}, "vec"),
                 array_column({2, 1}, "vec2")};
    EXPECT_TRUE(sink._validate_ann_vectors(block).ok());
    sink._ann_columns = {{1, 3, "vec"}};
    EXPECT_TRUE(sink._validate_ann_vectors(block).ok());
    sink._ann_columns.push_back({2, 2, "vec2"});
    auto status = sink._validate_ann_vectors(block);
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("Column: vec2"), std::string::npos);
}

TEST_F(GroupCommitAnnValidationTest, ConstantAndNullableWrappers) {
    sink._ann_columns = {{0, 3, "vec"}};
    auto column = array_column({3}, "vec");
    column.column = ColumnConst::create(column.column, 2);
    Block constant {column};
    EXPECT_TRUE(sink._validate_ann_vectors(constant).ok());

    column = array_column({3, 2}, "vec");
    column.column = make_nullable(column.column);
    column.type = make_nullable(column.type);
    Block nullable {column};
    EXPECT_FALSE(sink._validate_ann_vectors(nullable).ok());

    column = array_column({3}, "vec", {1});
    column.column = ColumnConst::create(column.column, 2);
    Block constant_null_element {column};
    auto status = sink._validate_ann_vectors(constant_null_element);
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("NULL elements"), std::string::npos);
}

TEST_F(GroupCommitAnnValidationTest, RejectNullElementsOnlyInIndexedColumns) {
    for (bool allow_empty : {false, true}) {
        test::set_config(config::enable_ann_index_empty_array, allow_empty);
        sink._ann_columns = {{1, 3, "vec"}, {2, 2, "vec2"}};
        Block valid {array_column({3, 3}, "ordinary_array", {1, 4}), array_column({3, 3}, "vec"),
                     array_column({2, 2}, "vec2")};
        EXPECT_TRUE(sink._validate_ann_vectors(valid).ok());
        // Check the first/last coordinate of both rows, including the second ANN index.
        for (size_t position : {0, 1, 2, 3, 4, 5}) {
            Block invalid {array_column({3, 3}, "ordinary_array"),
                           array_column({3, 3}, "vec", {position}), array_column({2, 2}, "vec2")};
            auto status = sink._validate_ann_vectors(invalid);
            ASSERT_FALSE(status.ok());
            EXPECT_NE(status.to_string().find("NULL elements. Column: vec, row: " +
                                              std::to_string(position / 3)),
                      std::string::npos);
        }
        Block invalid_second {array_column({3, 3}, "ordinary_array"), array_column({3, 3}, "vec"),
                              array_column({2, 2}, "vec2", {3})};
        auto status = sink._validate_ann_vectors(invalid_second);
        ASSERT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("Column: vec2, row: 1"), std::string::npos);
    }
    test::set_config(config::enable_ann_index_empty_array, true);
    sink._ann_columns = {{0, 3, "vec"}};
    Block sparse {array_column({0, 3, 0, 3, 0}, "vec", {4})};
    auto status = sink._validate_ann_vectors(sparse);
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("NULL elements. Column: vec, row: 3"), std::string::npos);
}

TEST_F(GroupCommitAnnValidationTest, ResolveIndexMetadataByName) {
    TSlotDescriptor slot_desc;
    slot_desc.colName = "vec";
    slot_desc.nullIndicatorBit = -1;
    TTypeNode array_type;
    array_type.type = TTypeNodeType::ARRAY;
    array_type.__set_contains_nulls({true});
    TTypeNode float_type;
    float_type.type = TTypeNodeType::SCALAR;
    float_type.__isset.scalar_type = true;
    float_type.scalar_type.type = TPrimitiveType::FLOAT;
    slot_desc.slotType.types = {array_type, float_type};
    SlotDescriptor slot(slot_desc);
    MockTupleDescriptor tuple;
    tuple.Slots = {&slot};
    sink._output_tuple_desc = &tuple;

    TabletColumn column;
    column.set_name("VeC");
    column.set_unique_id(17);
    TOlapTableIndex thrift_index;
    thrift_index.__set_index_type(TIndexType::ANN);
    thrift_index.__set_index_name("ann_vec");
    thrift_index.__set_properties({{"dim", "3"}});
    TabletIndex index;
    index.init_from_thrift(thrift_index, std::vector<int32_t> {17});
    OlapTableIndexSchema schema {};
    schema.columns = {&column};
    schema.indexes = {&index};
    sink._schema = std::make_shared<OlapTableSchemaParam>();
    sink._schema->_indexes = {&schema};

    ASSERT_TRUE(sink._init_ann_validation().ok());
    ASSERT_EQ(sink._ann_columns.size(), 1);
    EXPECT_EQ(sink._ann_columns[0].position, 0);
    EXPECT_EQ(sink._ann_columns[0].dimension, 3);

    // Match the writer's std::stoi parsing, including leading signs and numeric prefixes.
    for (const auto* dimension : {"+3", "3bad"}) {
        thrift_index.__set_properties({{"dim", dimension}});
        index.init_from_thrift(thrift_index, std::vector<int32_t> {17});
        ASSERT_TRUE(sink._init_ann_validation().ok());
        ASSERT_EQ(sink._ann_columns.size(), 1);
        EXPECT_EQ(sink._ann_columns[0].dimension, 3);
    }
    thrift_index.__set_properties({});
    TabletIndex missing_dimension_index;
    missing_dimension_index.init_from_thrift(thrift_index, std::vector<int32_t> {17});
    schema.indexes = {&missing_dimension_index};
    auto status = sink._init_ann_validation();
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("Missing dim property for ANN index: ann_vec"),
              std::string::npos);
    EXPECT_TRUE(sink._ann_columns.empty());

    schema.indexes = {&index};
    column.set_unique_id(18);
    EXPECT_FALSE(sink._init_ann_validation().ok());
}

} // namespace doris

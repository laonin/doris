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
#include <gen_cpp/BackendService.h>
#include <gen_cpp/BackendService_types.h>
#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/Status_types.h>
#include <gen_cpp/Types_types.h>
#include <gtest/gtest.h>
#include <thrift/TApplicationException.h>
#include <thrift/protocol/TBinaryProtocol.h>
#include <thrift/transport/TBufferTransports.h>

#include <cstdint>
#include <memory>
#include <string>

#include "service/backend_service.h"
#include "storage/options.h"
#include "storage/storage_engine.h"
#include "testutil/index_storage_test_util.h"

namespace doris {
namespace {

std::shared_ptr<apache::thrift::transport::TMemoryBuffer> process_request(const std::string& method,
                                                                          bool scanner_request) {
    using namespace apache::thrift::protocol;
    using apache::thrift::transport::TMemoryBuffer;
    auto input = std::make_shared<TMemoryBuffer>();
    auto output = std::make_shared<TMemoryBuffer>();
    auto request = std::make_shared<TBinaryProtocol>(input);
    request->writeMessageBegin(method, T_CALL, 1);
    request->writeStructBegin("args");
    if (scanner_request) {
        // Supply the retired open request's required fields so the baseline can dispatch it.
        request->writeFieldBegin("params", T_STRUCT, 1);
        request->writeStructBegin("params");
        for (int16_t field = 1; field <= 3; ++field) {
            request->writeFieldBegin("", T_STRING, field);
            request->writeString(std::string());
            request->writeFieldEnd();
        }
        request->writeFieldBegin("tablet_ids", T_LIST, 4);
        request->writeListBegin(T_I64, 0);
        request->writeListEnd();
        request->writeFieldEnd();
        request->writeFieldBegin("opaqued_query_plan", T_STRING, 5);
        request->writeString(std::string());
        request->writeFieldEnd();
        request->writeFieldStop();
        request->writeStructEnd();
        request->writeFieldEnd();
    }
    request->writeFieldStop();
    request->writeStructEnd();
    request->writeMessageEnd();
    BackendServiceProcessor processor(std::make_shared<BackendServiceNull>());
    processor.process(request, std::make_shared<TBinaryProtocol>(output), nullptr);
    return output;
}

} // namespace

TEST(BackendServiceProcessorTest, RemovedExternalScannerMethods) {
    using namespace apache::thrift;
    for (const auto* method : {"open_scanner", "get_next", "close_scanner"}) {
        SCOPED_TRACE(method);
        auto response = process_request(method, true);
        protocol::TBinaryProtocol protocol(response);
        std::string name;
        protocol::TMessageType type;
        int32_t sequence;
        protocol.readMessageBegin(name, type, sequence);
        ASSERT_EQ(protocol::T_EXCEPTION, type);
        TApplicationException exception;
        exception.read(&protocol);
        EXPECT_EQ(TApplicationException::UNKNOWN_METHOD, exception.getType());
        EXPECT_EQ(method, name);
        EXPECT_EQ(1, sequence);
    }
}

TEST(BackendServiceProcessorTest, TabletStatStillRegistered) {
    auto response = process_request("get_tablet_stat", false);
    apache::thrift::protocol::TBinaryProtocol protocol(response);
    std::string name;
    apache::thrift::protocol::TMessageType type;
    int32_t sequence;
    protocol.readMessageBegin(name, type, sequence);
    ASSERT_EQ(apache::thrift::protocol::T_REPLY, type);
    BackendService_get_tablet_stat_result result;
    result.read(&protocol);
    EXPECT_TRUE(result.__isset.success);
    EXPECT_EQ("get_tablet_stat", name);
    EXPECT_EQ(1, sequence);
}

TEST(BackendServiceProcessorTest, ChangelogPairPreparationOnly) {
    using apache::thrift::protocol::TBinaryProtocol;
    using apache::thrift::transport::TMemoryBuffer;
    using Action = TChangelogPairAction;

    // No listener, global engine installation or worker threads. The empty manager
    // must reject a well-formed request at base tablet lookup, after RPC dispatch.
    StorageEngine engine(EngineOptions {});
    auto service = std::make_shared<BackendService>(engine);
    BackendServiceProcessor processor(service);
    auto round_trip = [&](const TChangelogPairRequest& request) {
        auto input = std::make_shared<TBinaryProtocol>(std::make_shared<TMemoryBuffer>());
        auto output = std::make_shared<TBinaryProtocol>(std::make_shared<TMemoryBuffer>());
        BackendServiceClient client(output, input);
        client.send_switch_changelog_pair(request);
        processor.process(input, output, nullptr);
        TStatus result;
        client.recv_switch_changelog_pair(result);
        return result;
    };

    TColumn key;
    key.__set_column_name("k");
    key.column_type.type = TPrimitiveType::INT;
    key.__set_is_key(true);
    TCreateTabletReq companion;
    companion.tablet_schema.__set_columns({key});
    companion.tablet_schema.__set_keys_type(TKeysType::DUP_KEYS);
    companion.tablet_schema.__set_storage_type(TStorageType::COLUMN);
    companion.tablet_schema.__set_short_key_column_count(1);
    companion.tablet_schema.__set_schema_hash(4444);
    companion.__set_tablet_role(TTabletRole::TABLET_ROLE_CHANGELOG);
    companion.__set_table_id(123);
    companion.__set_partition_id(456);
    companion.__set_base_tablet_id(101);
    companion.__set_base_schema_hash(3333);
    companion.__set_tablet_id(102);
    companion.__set_replica_id(202);
    companion.__set_version(5);
    TChangelogPairRequest op;
    op.__set_job_id(11);
    op.__set_period_id(21);
    op.__set_base_replica_id(201);
    op.__set_path_hash(42);
    op.__set_companion(companion);
    op.__set_action(Action::PREPARE);
    EXPECT_EQ(TStatusCode::NOT_IMPLEMENTED_ERROR, round_trip(op).status_code);

    {
        index_storage_test::ScopedDebugPoint allow("BackendService.changelog_pair.11.21");
        TStatus fallback;
        service->BaseBackendService::switch_changelog_pair(fallback, op);
        EXPECT_EQ(TStatusCode::NOT_IMPLEMENTED_ERROR, fallback.status_code);
        auto other = op;
        other.__set_job_id(12);
        EXPECT_EQ(TStatusCode::NOT_IMPLEMENTED_ERROR, round_trip(other).status_code);
        other = op;
        other.__set_period_id(22);
        EXPECT_EQ(TStatusCode::NOT_IMPLEMENTED_ERROR, round_trip(other).status_code);

        for (auto action : {Action::PREPARE, Action::CATCH_UP, Action::CANCEL}) {
            SCOPED_TRACE(static_cast<int>(action));
            auto request = op;
            request.__set_action(action);
            if (action == Action::CATCH_UP) {
                request.__set_catch_up_version(7);
            }
            EXPECT_EQ(TStatusCode::ABORTED, round_trip(request).status_code);
            request.__isset.catch_up_version = !request.__isset.catch_up_version;
            EXPECT_EQ(TStatusCode::INVALID_ARGUMENT, round_trip(request).status_code);
        }

        auto invalid = op;
        invalid.__isset.action = false;
        EXPECT_EQ(TStatusCode::INVALID_ARGUMENT, round_trip(invalid).status_code);
        invalid.__set_action(Action::PUBLISH);
        EXPECT_EQ(TStatusCode::NOT_IMPLEMENTED_ERROR, round_trip(invalid).status_code);
        invalid.__set_action(static_cast<Action::type>(0));
        EXPECT_EQ(TStatusCode::NOT_IMPLEMENTED_ERROR, round_trip(invalid).status_code);
    }
    EXPECT_EQ(TStatusCode::NOT_IMPLEMENTED_ERROR, round_trip(op).status_code);
}

} // namespace doris

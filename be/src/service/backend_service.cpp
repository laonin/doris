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

#include "service/backend_service.h"

#include <exception>
#include <limits>

#include <absl/strings/str_split.h>
#include <fmt/format.h>
#include <gen_cpp/BackendService.h>
#include <gen_cpp/BackendService_types.h>
#include <gen_cpp/Data_types.h>
#include <gen_cpp/FrontendService.h>
#include <gen_cpp/FrontendService_types.h>
#include <gen_cpp/Metrics_types.h>
#include <gen_cpp/PaloInternalService_types.h>
#include <gen_cpp/Planner_types.h>
#include <gen_cpp/Status_types.h>
#include <gen_cpp/Types_types.h>
#include <sys/types.h>
#include <thrift/concurrency/ThreadFactory.h>
#include <thrift/protocol/TDebugProtocol.h>
#include <time.h>

#include <cstdint>
#include <map>
#include <memory>
#include <ostream>
#include <ranges>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "absl/strings/substitute.h"
#include "cloud/config.h"
#include "common/config.h"
#include "common/logging.h"
#include "common/status.h"
#include "exec/sink/autoinc_buffer.h"
#include "exprs/function/dictionary_factory.h"
#include "io/fs/connectivity/storage_connectivity_tester.h"
#include "io/fs/local_file_system.h"
#include "load/routine_load/routine_load_task_executor.h"
#include "load/stream_load/stream_load_context.h"
#include "load/stream_load/stream_load_recorder.h"
#include "runtime/exec_env.h"
#include "runtime/fragment_mgr.h"
#include "runtime/runtime_profile.h"
#include "runtime/thread_context.h"
#include "service/http/http_client.h"
#include "storage/data_dir_info.h"
#include "storage/olap_common.h"
#include "storage/olap_define.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/pending_rowset_helper.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/snapshot/snapshot_manager.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet_manager.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/txn/txn_manager.h"
#include "udf/python/python_env.h"
#include "service/changelog_activation.h"
#include "util/client_cache.h"
#include "service/backend_options.h"
#include "storage/changelog.h"
#include "storage/tablet/staged_changelog_write.h"
#if defined(BE_TEST) && !defined(BE_BENCHMARK)
#include "util/debug_points.h"
#endif
#include "util/defer_op.h"
#include "util/threadpool.h"
#include "util/thrift_server.h"
#include "util/uid_util.h"
#include "util/url_coding.h"

namespace apache {
namespace thrift {
class TException;
class TMultiplexedProcessor;
class TProcessor;
namespace transport {
class TTransportException;
} // namespace transport
} // namespace thrift
} // namespace apache

namespace doris {
namespace {

bvar::LatencyRecorder g_ingest_binlog_latency("doris_backend_service", "ingest_binlog");

struct IngestBinlogArg {
    int64_t txn_id;
    int64_t partition_id;
    int64_t local_tablet_id;
    TabletSharedPtr local_tablet;
    TIngestBinlogRequest request;
    TStatus* tstatus;
};

Status _exec_http_req(std::optional<HttpClient>& client, int retry_times, int sleep_time,
                      const std::function<Status(HttpClient*)>& callback) {
    if (client.has_value()) {
        return client->execute(retry_times, sleep_time, callback);
    } else {
        return HttpClient::execute_with_retry(retry_times, sleep_time, callback);
    }
}

Status _download_binlog_segment_file(HttpClient* client, const std::string& get_segment_file_url,
                                     const std::string& segment_path, uint64_t segment_file_size,
                                     uint64_t estimate_timeout,
                                     std::vector<std::string>& download_success_files) {
    RETURN_IF_ERROR(client->init(get_segment_file_url));
    client->set_timeout_ms(estimate_timeout * 1000);
    RETURN_IF_ERROR(client->download(segment_path));
    download_success_files.push_back(segment_path);

    std::string remote_file_md5;
    RETURN_IF_ERROR(client->get_content_md5(&remote_file_md5));
    LOG(INFO) << "download segment file to " << segment_path << ", remote md5: " << remote_file_md5
              << ", remote size: " << segment_file_size;

    std::error_code ec;
    // Check file length
    uint64_t local_file_size = std::filesystem::file_size(segment_path, ec);
    if (ec) {
        LOG(WARNING) << "download file error" << ec.message();
        return Status::IOError("can't retrive file_size of {}, due to {}", segment_path,
                               ec.message());
    }

    if (local_file_size != segment_file_size) {
        LOG(WARNING) << "download file length error"
                     << ", get_segment_file_url=" << get_segment_file_url
                     << ", file_size=" << segment_file_size
                     << ", local_file_size=" << local_file_size;
        return Status::RuntimeError("downloaded file size is not equal, local={}, remote={}",
                                    local_file_size, segment_file_size);
    }

    if (!remote_file_md5.empty()) { // keep compatibility
        std::string local_file_md5;
        RETURN_IF_ERROR(io::global_local_filesystem()->md5sum(segment_path, &local_file_md5));
        if (local_file_md5 != remote_file_md5) {
            LOG(WARNING) << "download file md5 error"
                         << ", get_segment_file_url=" << get_segment_file_url
                         << ", remote_file_md5=" << remote_file_md5
                         << ", local_file_md5=" << local_file_md5;
            return Status::RuntimeError("download file md5 is not equal, local={}, remote={}",
                                        local_file_md5, remote_file_md5);
        }
    }

    return io::global_local_filesystem()->permission(segment_path,
                                                     io::LocalFileSystem::PERMS_OWNER_RW);
}

Status _download_binlog_index_file(HttpClient* client,
                                   const std::string& get_segment_index_file_url,
                                   const std::string& local_segment_index_path,
                                   uint64_t segment_index_file_size, uint64_t estimate_timeout,
                                   std::vector<std::string>& download_success_files) {
    RETURN_IF_ERROR(client->init(get_segment_index_file_url));
    client->set_timeout_ms(estimate_timeout * 1000);
    RETURN_IF_ERROR(client->download(local_segment_index_path));
    download_success_files.push_back(local_segment_index_path);

    std::string remote_file_md5;
    RETURN_IF_ERROR(client->get_content_md5(&remote_file_md5));

    LOG(INFO) << "download segment index file to " << local_segment_index_path
              << ", remote md5: " << remote_file_md5
              << ", remote size: " << segment_index_file_size;

    std::error_code ec;
    // Check file length
    uint64_t local_index_file_size = std::filesystem::file_size(local_segment_index_path, ec);
    if (ec) {
        LOG(WARNING) << "download index file error" << ec.message();
        return Status::IOError("can't retrive file_size of {}, due to {}", local_segment_index_path,
                               ec.message());
    }
    if (local_index_file_size != segment_index_file_size) {
        LOG(WARNING) << "download index file length error"
                     << ", get_segment_index_file_url=" << get_segment_index_file_url
                     << ", index_file_size=" << segment_index_file_size
                     << ", local_index_file_size=" << local_index_file_size;
        return Status::RuntimeError("downloaded index file size is not equal, local={}, remote={}",
                                    local_index_file_size, segment_index_file_size);
    }

    if (!remote_file_md5.empty()) { // keep compatibility
        std::string local_file_md5;
        RETURN_IF_ERROR(
                io::global_local_filesystem()->md5sum(local_segment_index_path, &local_file_md5));
        if (local_file_md5 != remote_file_md5) {
            LOG(WARNING) << "download file md5 error"
                         << ", get_segment_index_file_url=" << get_segment_index_file_url
                         << ", remote_file_md5=" << remote_file_md5
                         << ", local_file_md5=" << local_file_md5;
            return Status::RuntimeError("download file md5 is not equal, local={}, remote={}",
                                        local_file_md5, remote_file_md5);
        }
    }

    return io::global_local_filesystem()->permission(local_segment_index_path,
                                                     io::LocalFileSystem::PERMS_OWNER_RW);
}

void _ingest_binlog(StorageEngine& engine, IngestBinlogArg* arg) {
    std::optional<HttpClient> client;
    if (config::enable_ingest_binlog_with_persistent_connection) {
        // Save the http client instance for persistent connection
        client = std::make_optional<HttpClient>();
    }

    auto txn_id = arg->txn_id;
    auto partition_id = arg->partition_id;
    auto local_tablet_id = arg->local_tablet_id;
    const auto& local_tablet = arg->local_tablet;
    const auto& local_tablet_uid = local_tablet->tablet_uid();

    std::shared_ptr<MemTrackerLimiter> mem_tracker = MemTrackerLimiter::create_shared(
            MemTrackerLimiter::Type::OTHER, fmt::format("IngestBinlog#TxnId={}", txn_id));
    SCOPED_ATTACH_TASK(mem_tracker);

    auto& request = arg->request;

    MonotonicStopWatch watch(true);
    int64_t total_download_bytes = 0;
    int64_t total_download_files = 0;
    TStatus tstatus;
    std::vector<std::string> download_success_files;
    std::unordered_map<std::string_view, uint64_t> elapsed_time_map;
    Defer defer {[=, &engine, &tstatus, ingest_binlog_tstatus = arg->tstatus, &watch,
                  &total_download_bytes, &total_download_files, &elapsed_time_map]() {
        g_ingest_binlog_latency << watch.elapsed_time_microseconds();
        auto elapsed_time_ms = watch.elapsed_time_milliseconds();
        double copy_rate = 0.0;
        if (elapsed_time_ms > 0) {
            copy_rate = (double)total_download_bytes / ((double)elapsed_time_ms) / 1000;
        }
        LOG(INFO) << "ingest binlog elapsed " << elapsed_time_ms << " ms, download "
                  << total_download_files << " files, total " << total_download_bytes
                  << " bytes, avg rate " << copy_rate
                  << " MB/s. result: " << apache::thrift::ThriftDebugString(tstatus);
        if (config::ingest_binlog_elapsed_threshold_ms >= 0 &&
            elapsed_time_ms > config::ingest_binlog_elapsed_threshold_ms) {
            auto elapsed_details_view =
                    elapsed_time_map | std::views::transform([](const auto& pair) {
                        return fmt::format("{}:{}", pair.first, pair.second);
                    });
            std::string elapsed_details = fmt::format("{}", fmt::join(elapsed_details_view, ", "));
            LOG(WARNING) << "ingest binlog elapsed " << elapsed_time_ms << " ms, "
                         << elapsed_details;
        }
        if (tstatus.status_code != TStatusCode::OK) {
            // abort txn
            engine.txn_manager()->abort_txn(partition_id, txn_id, local_tablet_id,
                                            local_tablet_uid);
            // delete all successfully downloaded files
            LOG(WARNING) << "will delete downloaded success files due to error " << tstatus;
            std::vector<io::Path> paths;
            for (const auto& file : download_success_files) {
                paths.emplace_back(file);
                LOG(WARNING) << "will delete downloaded success file " << file << " due to error";
            }
            static_cast<void>(io::global_local_filesystem()->batch_delete(paths));
            LOG(WARNING) << "done delete downloaded success files due to error " << tstatus;
        }

        if (ingest_binlog_tstatus) {
            *ingest_binlog_tstatus = std::move(tstatus);
        }
    }};

    auto set_tstatus = [&tstatus](TStatusCode::type code, std::string error_msg) {
        tstatus.__set_status_code(code);
        tstatus.__isset.error_msgs = true;
        tstatus.error_msgs.push_back(std::move(error_msg));
    };

    auto estimate_download_timeout = [](int64_t file_size) {
        uint64_t estimate_timeout = file_size / config::download_low_speed_limit_kbps / 1024;
        if (estimate_timeout < config::download_low_speed_time) {
            estimate_timeout = config::download_low_speed_time;
        }
        return estimate_timeout;
    };

    // Step 3: get binlog info
    auto binlog_api_url = fmt::format("http://{}:{}/api/_binlog/_download", request.remote_host,
                                      request.remote_port);
    constexpr int max_retry = 3;

    auto get_binlog_info_url =
            fmt::format("{}?method={}&tablet_id={}&binlog_version={}", binlog_api_url,
                        "get_binlog_info", request.remote_tablet_id, request.binlog_version);
    std::string binlog_info;
    auto get_binlog_info_cb = [&get_binlog_info_url, &binlog_info](HttpClient* client) {
        RETURN_IF_ERROR(client->init(get_binlog_info_url));
        client->set_timeout_ms(config::download_binlog_meta_timeout_ms);
        return client->execute(&binlog_info);
    };
    auto status = _exec_http_req(client, max_retry, 1, get_binlog_info_cb);
    if (!status.ok()) {
        LOG(WARNING) << "failed to get binlog info from " << get_binlog_info_url
                     << ", status=" << status.to_string();
        status.to_thrift(&tstatus);
        return;
    }
    elapsed_time_map.emplace("get_binlog_info", watch.elapsed_time_microseconds());

    std::vector<std::string> binlog_info_parts = absl::StrSplit(binlog_info, ":");
    if (binlog_info_parts.size() != 2) {
        status = Status::RuntimeError("failed to parse binlog info into 2 parts: {}", binlog_info);
        LOG(WARNING) << "failed to get binlog info from " << get_binlog_info_url
                     << ", status=" << status.to_string();
        status.to_thrift(&tstatus);
        return;
    }
    std::string remote_rowset_id = std::move(binlog_info_parts[0]);
    int64_t num_segments = -1;
    try {
        num_segments = std::stoll(binlog_info_parts[1]);
    } catch (std::exception& e) {
        status = Status::RuntimeError("failed to parse num segments from binlog info {}: {}",
                                      binlog_info, e.what());
        LOG(WARNING) << "failed to get binlog info from " << get_binlog_info_url
                     << ", status=" << status;
        status.to_thrift(&tstatus);
        return;
    }

    // Step 4: get rowset meta
    auto get_rowset_meta_url = fmt::format(
            "{}?method={}&tablet_id={}&rowset_id={}&binlog_version={}", binlog_api_url,
            "get_rowset_meta", request.remote_tablet_id, remote_rowset_id, request.binlog_version);
    std::string rowset_meta_str;
    auto get_rowset_meta_cb = [&get_rowset_meta_url, &rowset_meta_str](HttpClient* client) {
        RETURN_IF_ERROR(client->init(get_rowset_meta_url));
        client->set_timeout_ms(config::download_binlog_meta_timeout_ms);
        return client->execute(&rowset_meta_str);
    };
    status = _exec_http_req(client, max_retry, 1, get_rowset_meta_cb);
    if (!status.ok()) {
        LOG(WARNING) << "failed to get rowset meta from " << get_rowset_meta_url
                     << ", status=" << status.to_string();
        status.to_thrift(&tstatus);
        return;
    }
    elapsed_time_map.emplace("get_rowset_meta", watch.elapsed_time_microseconds());

    RowsetMetaPB rowset_meta_pb;
    if (!rowset_meta_pb.ParseFromString(rowset_meta_str)) {
        LOG(WARNING) << "failed to parse rowset meta from " << get_rowset_meta_url;
        status = Status::InternalError("failed to parse rowset meta");
        status.to_thrift(&tstatus);
        return;
    }
    // save source rowset id and tablet id
    rowset_meta_pb.set_source_rowset_id(remote_rowset_id);
    rowset_meta_pb.set_source_tablet_id(request.remote_tablet_id);
    // rewrite rowset meta
    rowset_meta_pb.set_tablet_id(local_tablet_id);
    rowset_meta_pb.set_partition_id(partition_id);
    rowset_meta_pb.set_tablet_schema_hash(local_tablet->tablet_meta()->schema_hash());
    rowset_meta_pb.set_txn_id(txn_id);
    rowset_meta_pb.set_rowset_state(RowsetStatePB::COMMITTED);
    auto rowset_meta = std::make_shared<RowsetMeta>();
    if (!rowset_meta->init_from_pb(rowset_meta_pb)) {
        LOG(WARNING) << "failed to init rowset meta from " << get_rowset_meta_url;
        status = Status::InternalError("failed to init rowset meta");
        status.to_thrift(&tstatus);
        return;
    }
    RowsetId new_rowset_id = engine.next_rowset_id();
    auto pending_rs_guard = engine.pending_local_rowsets().add(new_rowset_id);
    rowset_meta->set_rowset_id(new_rowset_id);
    rowset_meta->set_tablet_uid(local_tablet->tablet_uid());

    // Binlog is only supported in local mode. Segment-list rowsets are cloud-only, so binlog files
    // are still named by contiguous segment indexes rather than persisted segment_ids.
    // Step 5: get all segment files
    // Step 5.1: get all segment files size
    std::vector<std::string> segment_file_urls;
    segment_file_urls.reserve(num_segments);
    std::vector<uint64_t> segment_file_sizes;
    segment_file_sizes.reserve(num_segments);
    for (int64_t segment_index = 0; segment_index < num_segments; ++segment_index) {
        auto get_segment_file_size_url = fmt::format(
                "{}?method={}&tablet_id={}&rowset_id={}&segment_index={}", binlog_api_url,
                "get_segment_file", request.remote_tablet_id, remote_rowset_id, segment_index);
        uint64_t segment_file_size;
        auto get_segment_file_size_cb = [&get_segment_file_size_url,
                                         &segment_file_size](HttpClient* client) {
            RETURN_IF_ERROR(client->init(get_segment_file_size_url));
            client->set_timeout_ms(config::download_binlog_meta_timeout_ms);
            RETURN_IF_ERROR(client->head());
            return client->get_content_length(&segment_file_size);
        };

        status = _exec_http_req(client, max_retry, 1, get_segment_file_size_cb);
        if (!status.ok()) {
            LOG(WARNING) << "failed to get segment file size from " << get_segment_file_size_url
                         << ", status=" << status.to_string();
            status.to_thrift(&tstatus);
            return;
        }

        segment_file_sizes.push_back(segment_file_size);
        segment_file_urls.push_back(std::move(get_segment_file_size_url));
    }
    elapsed_time_map.emplace("get_segment_file_size", watch.elapsed_time_microseconds());

    // Step 5.2: check data capacity
    uint64_t total_size = std::accumulate(segment_file_sizes.begin(), segment_file_sizes.end(),
                                          0ULL); // NOLINT(bugprone-fold-init-type)
    if (!local_tablet->can_add_binlog(total_size)) {
        LOG(WARNING) << "failed to add binlog, no enough space, total_size=" << total_size
                     << ", tablet=" << local_tablet->tablet_id();
        status = Status::InternalError("no enough space");
        status.to_thrift(&tstatus);
        return;
    }
    total_download_bytes = total_size;
    total_download_files = num_segments;

    // Step 5.3: get all segment files
    for (int64_t segment_index = 0; segment_index < num_segments; ++segment_index) {
        auto segment_file_size = segment_file_sizes[segment_index];
        auto get_segment_file_url = segment_file_urls[segment_index];
        if (config::enable_download_md5sum_check) {
            get_segment_file_url = fmt::format("{}&acquire_md5=true", get_segment_file_url);
        }

        auto segment_path = local_segment_path(local_tablet->tablet_path(),
                                               rowset_meta->rowset_id().to_string(), segment_index);
        LOG(INFO) << "download segment file from " << get_segment_file_url << " to "
                  << segment_path;
        uint64_t estimate_timeout = estimate_download_timeout(segment_file_size);
        auto get_segment_file_cb = [&get_segment_file_url, &segment_path, segment_file_size,
                                    estimate_timeout, &download_success_files](HttpClient* client) {
            return _download_binlog_segment_file(client, get_segment_file_url, segment_path,
                                                 segment_file_size, estimate_timeout,
                                                 download_success_files);
        };

        status = _exec_http_req(client, max_retry, 1, get_segment_file_cb);
        if (!status.ok()) {
            LOG(WARNING) << "failed to get segment file from " << get_segment_file_url
                         << ", status=" << status.to_string();
            status.to_thrift(&tstatus);
            return;
        }
    }
    elapsed_time_map.emplace("get_segment_files", watch.elapsed_time_microseconds());

    // Step 6: get all segment index files
    // Step 6.1: get all segment index files size
    std::vector<std::string> segment_index_file_urls;
    std::vector<uint64_t> segment_index_file_sizes;
    std::vector<std::string> segment_index_file_names;
    auto tablet_schema = rowset_meta->tablet_schema();
    if (tablet_schema->get_inverted_index_storage_format() == InvertedIndexStorageFormatPB::V1) {
        for (const auto& index : tablet_schema->inverted_indexes()) {
            auto index_id = index->index_id();
            for (int64_t segment_index = 0; segment_index < num_segments; ++segment_index) {
                auto get_segment_index_file_size_url = fmt::format(
                        "{}?method={}&tablet_id={}&rowset_id={}&segment_index={}&segment_index_id={"
                        "}",
                        binlog_api_url, "get_segment_index_file", request.remote_tablet_id,
                        remote_rowset_id, segment_index, index_id);
                uint64_t segment_index_file_size;
                auto get_segment_index_file_size_cb =
                        [&get_segment_index_file_size_url,
                         &segment_index_file_size](HttpClient* client) {
                            RETURN_IF_ERROR(client->init(get_segment_index_file_size_url));
                            client->set_timeout_ms(config::download_binlog_meta_timeout_ms);
                            RETURN_IF_ERROR(client->head());
                            return client->get_content_length(&segment_index_file_size);
                        };

                auto segment_path =
                        local_segment_path(local_tablet->tablet_path(),
                                           rowset_meta->rowset_id().to_string(), segment_index);
                segment_index_file_names.push_back(InvertedIndexDescriptor::get_index_file_path_v1(
                        InvertedIndexDescriptor::get_index_file_path_prefix(segment_path), index_id,
                        index->get_index_suffix()));

                status = _exec_http_req(client, max_retry, 1, get_segment_index_file_size_cb);
                if (!status.ok()) {
                    LOG(WARNING) << "failed to get segment file size from "
                                 << get_segment_index_file_size_url
                                 << ", status=" << status.to_string();
                    status.to_thrift(&tstatus);
                    return;
                }

                segment_index_file_sizes.push_back(segment_index_file_size);
                segment_index_file_urls.push_back(std::move(get_segment_index_file_size_url));
            }
        }
    } else {
        for (int64_t segment_index = 0; segment_index < num_segments; ++segment_index) {
            if (tablet_schema->has_inverted_or_ann_index()) {
                auto get_segment_index_file_size_url = fmt::format(
                        "{}?method={}&tablet_id={}&rowset_id={}&segment_index={}&segment_index_id={"
                        "}",
                        binlog_api_url, "get_segment_index_file", request.remote_tablet_id,
                        remote_rowset_id, segment_index, -1);
                uint64_t segment_index_file_size;
                auto get_segment_index_file_size_cb =
                        [&get_segment_index_file_size_url,
                         &segment_index_file_size](HttpClient* client) {
                            RETURN_IF_ERROR(client->init(get_segment_index_file_size_url));
                            client->set_timeout_ms(config::download_binlog_meta_timeout_ms);
                            RETURN_IF_ERROR(client->head());
                            return client->get_content_length(&segment_index_file_size);
                        };
                auto segment_path =
                        local_segment_path(local_tablet->tablet_path(),
                                           rowset_meta->rowset_id().to_string(), segment_index);
                segment_index_file_names.push_back(InvertedIndexDescriptor::get_index_file_path_v2(
                        InvertedIndexDescriptor::get_index_file_path_prefix(segment_path)));

                status = _exec_http_req(client, max_retry, 1, get_segment_index_file_size_cb);
                if (!status.ok()) {
                    LOG(WARNING) << "failed to get segment file size from "
                                 << get_segment_index_file_size_url
                                 << ", status=" << status.to_string();
                    status.to_thrift(&tstatus);
                    return;
                }

                segment_index_file_sizes.push_back(segment_index_file_size);
                segment_index_file_urls.push_back(std::move(get_segment_index_file_size_url));
            }
        }
    }
    elapsed_time_map.emplace("get_segment_index_file_size", watch.elapsed_time_microseconds());

    // Step 6.2: check data capacity
    uint64_t total_index_size =
            std::accumulate(segment_index_file_sizes.begin(), segment_index_file_sizes.end(),
                            0ULL); // NOLINT(bugprone-fold-init-type)
    if (!local_tablet->can_add_binlog(total_index_size)) {
        LOG(WARNING) << "failed to add binlog, no enough space, total_index_size="
                     << total_index_size << ", tablet=" << local_tablet->tablet_id();
        status = Status::InternalError("no enough space");
        status.to_thrift(&tstatus);
        return;
    }
    total_download_bytes += total_index_size;
    total_download_files += segment_index_file_urls.size();

    // Step 6.3: get all segment index files
    DCHECK(segment_index_file_sizes.size() == segment_index_file_names.size());
    DCHECK(segment_index_file_names.size() == segment_index_file_urls.size());
    for (int64_t i = 0; i < segment_index_file_urls.size(); ++i) {
        auto segment_index_file_size = segment_index_file_sizes[i];
        auto get_segment_index_file_url = segment_index_file_urls[i];
        if (config::enable_download_md5sum_check) {
            get_segment_index_file_url =
                    fmt::format("{}&acquire_md5=true", get_segment_index_file_url);
        }

        uint64_t estimate_timeout = estimate_download_timeout(segment_index_file_size);
        auto local_segment_index_path = segment_index_file_names[i];
        LOG(INFO) << fmt::format("download segment index file from {} to {}",
                                 get_segment_index_file_url, local_segment_index_path);
        auto get_segment_index_file_cb = [&get_segment_index_file_url, &local_segment_index_path,
                                          segment_index_file_size, estimate_timeout,
                                          &download_success_files](HttpClient* client) {
            return _download_binlog_index_file(client, get_segment_index_file_url,
                                               local_segment_index_path, segment_index_file_size,
                                               estimate_timeout, download_success_files);
        };

        status = _exec_http_req(client, max_retry, 1, get_segment_index_file_cb);
        if (!status.ok()) {
            LOG(WARNING) << "failed to get segment index file from " << get_segment_index_file_url
                         << ", status=" << status.to_string();
            status.to_thrift(&tstatus);
            return;
        }
    }
    elapsed_time_map.emplace("get_segment_index_files", watch.elapsed_time_microseconds());

    // Step 7: create rowset && calculate delete bitmap && commit
    // Step 7.1: create rowset
    RowsetSharedPtr rowset;
    status = RowsetFactory::create_rowset(local_tablet->tablet_schema(),
                                          local_tablet->tablet_path(), rowset_meta, &rowset);
    if (!status) {
        LOG(WARNING) << "failed to create rowset from rowset meta for remote tablet"
                     << ". rowset_id: " << rowset_meta_pb.rowset_id()
                     << ", rowset_type: " << rowset_meta_pb.rowset_type()
                     << ", remote_tablet_id=" << rowset_meta_pb.tablet_id() << ", txn_id=" << txn_id
                     << ", status=" << status.to_string();
        status.to_thrift(&tstatus);
        return;
    }

    // Step 7.2 calculate delete bitmap before commit
    auto calc_delete_bitmap_token = engine.calc_delete_bitmap_executor()->create_token();
    DeleteBitmapPtr delete_bitmap = std::make_shared<DeleteBitmap>(local_tablet_id);
    RowsetIdUnorderedSet pre_rowset_ids;
    if (local_tablet->enable_unique_key_merge_on_write()) {
        auto beta_rowset = reinterpret_cast<BetaRowset*>(rowset.get());
        std::vector<segment_v2::SegmentSharedPtr> segments;
        status = beta_rowset->load_segments(&segments);
        if (!status) {
            LOG(WARNING) << "failed to load segments from rowset"
                         << ". rowset_id: " << beta_rowset->rowset_id() << ", txn_id=" << txn_id
                         << ", status=" << status.to_string();
            status.to_thrift(&tstatus);
            return;
        }
        elapsed_time_map.emplace("load_segments", watch.elapsed_time_microseconds());
        if (segments.size() > 1) {
            // calculate delete bitmap between segments
            status = local_tablet->calc_delete_bitmap_between_segments(
                    rowset->tablet_schema(), rowset->rowset_id(), segments, delete_bitmap);
            if (!status) {
                LOG(WARNING) << "failed to calculate delete bitmap"
                             << ". tablet_id: " << local_tablet->tablet_id()
                             << ". rowset_id: " << rowset->rowset_id() << ", txn_id=" << txn_id
                             << ", status=" << status.to_string();
                status.to_thrift(&tstatus);
                return;
            }
            elapsed_time_map.emplace("calc_delete_bitmap", watch.elapsed_time_microseconds());
        }

        static_cast<void>(BaseTablet::commit_phase_update_delete_bitmap(
                local_tablet, rowset, pre_rowset_ids, delete_bitmap, segments, txn_id,
                calc_delete_bitmap_token.get(), nullptr));
        elapsed_time_map.emplace("commit_phase_update_delete_bitmap",
                                 watch.elapsed_time_microseconds());
        static_cast<void>(calc_delete_bitmap_token->wait());
        elapsed_time_map.emplace("wait_delete_bitmap", watch.elapsed_time_microseconds());
    }

    // Step 7.3: commit txn
    Status commit_txn_status = engine.txn_manager()->commit_txn(
            local_tablet->data_dir()->get_meta(), rowset_meta->partition_id(),
            rowset_meta->txn_id(), rowset_meta->tablet_id(), local_tablet->tablet_uid(),
            rowset_meta->load_id(), rowset, std::move(pending_rs_guard), false);
    if (!commit_txn_status && !commit_txn_status.is<ErrorCode::PUSH_TRANSACTION_ALREADY_EXIST>()) {
        auto err_msg = fmt::format(
                "failed to commit txn for remote tablet. rowset_id: {}, remote_tablet_id={}, "
                "txn_id={}, status={}",
                rowset_meta->rowset_id().to_string(), rowset_meta->tablet_id(),
                rowset_meta->txn_id(), commit_txn_status.to_string());
        LOG(WARNING) << err_msg;
        set_tstatus(TStatusCode::RUNTIME_ERROR, std::move(err_msg));
        return;
    }
    elapsed_time_map.emplace("commit_txn", watch.elapsed_time_microseconds());

    if (local_tablet->enable_unique_key_merge_on_write()) {
        engine.txn_manager()->set_txn_related_delete_bitmap(partition_id, txn_id, local_tablet_id,
                                                            local_tablet->tablet_uid(), true,
                                                            delete_bitmap, pre_rowset_ids, nullptr);
        elapsed_time_map.emplace("set_txn_related_delete_bitmap",
                                 watch.elapsed_time_microseconds());
    }

    tstatus.__set_status_code(TStatusCode::OK);
}
} // namespace

BaseBackendService::BaseBackendService(ExecEnv* exec_env)
        : _exec_env(exec_env), _agent_server(new AgentServer(exec_env, exec_env->cluster_info())) {}

BaseBackendService::~BaseBackendService() = default;

// Backends without local evidence support must reject these requests.
// A master heartbeat alone does not establish who sent this request.
void BaseBackendService::derive_changelog_events(TChangelogDeriveResult& result,
                                                const TChangelogDeriveRequest&) {
    result = TChangelogDeriveResult();
    TStatus status;
    Status::NotSupported("Private changelog derivation is unavailable").to_thrift(&status);
    result.__set_status(status);
}

void BaseBackendService::inspect_changelog_write(TChangelogInspectResult& result,
                                                const TChangelogInspectRequest&) {
    result = TChangelogInspectResult();
    TStatus status;
    Status::NotSupported("Changelog source inspection is unavailable").to_thrift(&status);
    result.__set_status(status);
}

void BaseBackendService::switch_changelog_pair(TStatus& result, const TChangelogPairRequest&) {
    Status::NotSupported("Online changelog switching is unavailable").to_thrift(&result);
}

BackendService::BackendService(StorageEngine& engine, ExecEnv* exec_env)
        : BaseBackendService(exec_env), _engine(engine) {}

BackendService::~BackendService() = default;

#if defined(BE_TEST) && !defined(BE_BENCHMARK)
BaseBackendService::BaseBackendService() = default;

BackendService::BackendService(StorageEngine& engine) : _engine(engine) {}

#endif

// For a sink that straddled publication, the FE supplies its installed decision
// on the callback. Bind the two independently inspected physical UIDs to it.
// The installer compares this whole projection with the durable local owner.
static Status installed_changelog_owner(const TChangelogReplicaActivation& wire,
                                        const TChangelogInspectRequest& req,
                                        const TChangelogDeriveRequest& command,
                                        const ChangelogPairPB& pair, const PUniqueId& base,
                                        const PUniqueId& companion, ChangelogPairPB* owner) {
    const auto& f = wire.__isset;
    const auto& plan = req.plan;
    if (!f.activation_version || !f.backend_id || wire.backend_id != req.backend_id ||
        !f.path_hash || wire.path_hash != req.path_hash || !f.db_id || wire.db_id != plan.db_id ||
        !f.table_id || wire.table_id != plan.table_id || !f.job_id || wire.job_id != plan.job_id ||
        !f.source_period_id || wire.source_period_id != plan.source_period_id || !f.base_index_id ||
        wire.base_index_id != plan.source_index_id || !f.companion_index_id ||
        wire.companion_index_id != plan.companion_index_id || !f.base_replica_id ||
        wire.base_replica_id != req.base_replica_id || !f.companion_replica_id ||
        wire.companion_replica_id != req.companion_replica_id || !f.base_tablet_id ||
        wire.base_tablet_id != req.base_tablet_id || !f.companion_tablet_id ||
        wire.companion_tablet_id != req.companion_tablet_id || !f.partition_id ||
        wire.partition_id != req.partition_id || !f.base_schema_hash ||
        wire.base_schema_hash != req.base_schema_hash || !f.companion_schema_hash ||
        wire.companion_schema_hash != req.schema_hash || !f.mapping ||
        !(wire.mapping == plan.mapping) || !f.start_version ||
        wire.start_version != req.start_version || !f.frozen || wire.frozen < wire.start_version ||
        !f.committed || wire.committed < wire.frozen || wire.committed >= req.visible_version ||
        wire.committed != command.prefix_version || !f.continuous_through ||
        wire.continuous_through != wire.committed || !f.start_tso || wire.start_tso <= 0 ||
        wire.start_tso != command.lower_bound || req.commit_tso != command.event_tso ||
        req.commit_tso < wire.start_tso || f.last_event_tso != (wire.committed > wire.frozen) ||
        (f.last_event_tso &&
         (wire.last_event_tso < wire.start_tso || wire.last_event_tso >= req.commit_tso))) {
        return Status::Aborted("Installed changelog assignment changed");
    }
    *owner = pair;
    owner->set_phase(ChangelogPairPB::PUBLISHED);
    auto* cut = owner->mutable_activation();
    cut->set_version(wire.activation_version);
    cut->set_db_id(wire.db_id);
    cut->set_table_id(wire.table_id);
    cut->set_partition_id(wire.partition_id);
    cut->set_backend_id(wire.backend_id);
    cut->set_base_schema_hash(wire.base_schema_hash);
    cut->set_source_period_id(wire.source_period_id);
    cut->set_base_index_id(wire.base_index_id);
    cut->set_companion_index_id(wire.companion_index_id);
    cut->set_start_tso(wire.start_tso);
    cut->set_frozen(wire.frozen);
    cut->set_committed(wire.committed);
    if (f.last_event_tso) {
        cut->set_last_event_tso(wire.last_event_tso);
    }
    RETURN_IF_ERROR(changelog::mapping_from_thrift(wire.mapping, cut->mutable_mapping()));
    *cut->mutable_base_uid() = base;
    *cut->mutable_companion_uid() = companion;
    return Status::OK();
}

static Status inspect_changelog_source(TxnManager& manager, const TChangelogInspectRequest& req,
                                       TChangelogInspectResult* result,
                                       const TChangelogDeriveRequest* derive = nullptr,
                                       TChangelogDeriveResult* installed = nullptr,
                                       TabletManager* recovery = nullptr,
                                       const TChangelogReplicaActivation* decision = nullptr) {
    const auto& f = req.__isset;
    const auto& wire = req.plan;
    const auto& fields = wire.__isset;
    if (!f.plan || !f.backend_id || req.backend_id <= 0 ||
        req.backend_id != BackendOptions::get_backend_id() || !f.partition_id ||
        req.partition_id <= 0 || !f.base_tablet_id || !f.base_replica_id ||
        !f.companion_tablet_id || !f.companion_replica_id || !f.path_hash || !f.schema_hash ||
        !f.start_version || !f.base_schema_hash || !fields.db_id || !fields.table_id ||
        !fields.schema_version || !fields.write_txn_id || !fields.job_id ||
        !fields.source_period_id || !fields.target_period_id || !fields.source_index_id ||
        !fields.companion_index_id || !fields.mapping || wire.job_id != wire.target_period_id ||
        wire.schema_version < 0 || wire.schema_version > std::numeric_limits<int32_t>::max()) {
        return Status::InvalidArgument("Invalid changelog source request");
    }
    PStagedChangelogWrite plan;
    plan.set_db_id(wire.db_id);
    plan.set_table_id(wire.table_id);
    plan.set_schema_version(wire.schema_version);
    plan.set_write_txn_id(wire.write_txn_id);
    plan.set_job_id(wire.job_id);
    plan.set_source_period_id(wire.source_period_id);
    plan.set_target_period_id(wire.target_period_id);
    plan.set_source_index_id(wire.source_index_id);
    plan.set_companion_index_id(wire.companion_index_id);
    RETURN_IF_ERROR(changelog::mapping_from_thrift(wire.mapping, plan.mutable_mapping()));
    ChangelogPairPB pair;
    pair.set_phase(ChangelogPairPB::PREPARED);
    pair.set_job_id(plan.job_id());
    pair.set_period_id(plan.target_period_id());
    pair.set_base_tablet_id(req.base_tablet_id);
    pair.set_base_replica_id(req.base_replica_id);
    pair.set_companion_tablet_id(req.companion_tablet_id);
    pair.set_companion_replica_id(req.companion_replica_id);
    pair.set_path_hash(req.path_hash);
    pair.set_schema_hash(req.schema_hash);
    pair.set_start_version(req.start_version);

    // Thrift workers have no query task. Opening a staged segment still needs a
    // thread context for local scan accounting, including during recovery.
    SCOPED_INIT_THREAD_CONTEXT();
    std::shared_ptr<const changelog_pair::StagedWriteSource> source;
    RowsetSharedPtr pinned;
    PStagedEventReceipt recovered;
    const bool pending = !f.visible_version && !f.commit_tso && !f.base_only;
    if (f.verify_pending_lsns && (!req.verify_pending_lsns || !pending || derive)) {
        return Status::InvalidArgument("LSN verification requires a pending inspection");
    }
    if (pending) {
        RETURN_IF_ERROR(manager.inspect_staged_write(plan, pair, req.partition_id, &source,
                                                     f.verify_pending_lsns));
    } else if (f.visible_version && f.base_only && req.base_only && !f.commit_tso) {
        auto status = manager.inspect_base_only_write(plan, pair, req.partition_id,
                                                       req.visible_version, &source);
        if (!status.ok()) {
            // Only a confirmed FE request can reach recovery. Never retry a failed install here.
            if (!recovery || !recovery->read_compacted_event(req, derive, &recovered).ok()) {
                return status;
            }
        }
    } else if (f.visible_version && f.commit_tso && !f.base_only && req.commit_tso > 0) {
        RETURN_IF_ERROR(manager.inspect_visible_staged_write(plan, pair, req.partition_id,
                                                            req.visible_version, req.commit_tso,
                                                            &source, &pinned));
    } else {
        return Status::InvalidArgument("Ambiguous staged changelog publication identity");
    }
    PUniqueId base;
    PUniqueId companion;
    PUniqueId load;
    std::string rowset;
    if (recovered.has_event_rowset_id()) {
        base = recovered.source().tablet_uid();
        companion = recovered.companion_uid();
        load = recovered.source().load_id();
        rowset = recovered.source().rowset_id();
    } else if (!source || !source->describe(req.base_schema_hash, &base, &companion, &load, &rowset)) {
        return Status::Aborted("Changed changelog source schema or identity");
    }
    auto to_id = [](const PUniqueId& uid) {
        TUniqueId id;
        id.__set_hi(uid.hi());
        id.__set_lo(uid.lo());
        return id;
    };
    result->__set_observed(req);
    result->__set_base_uid(to_id(base));
    result->__set_companion_uid(to_id(companion));
    result->__set_load_id(to_id(load));
    result->__set_rowset_id(rowset);
    if (derive) {
        TStatus ok;
        Status::OK().to_thrift(&ok);
        result->__set_status(ok);
        const bool late = f.commit_tso && !f.base_only && req.commit_tso > 0;
        const bool history = f.base_only && req.base_only && !f.commit_tso;
        if (!installed || !f.visible_version || (decision ? !late : !history) ||
            !derive->__isset.prefix_version || !derive->__isset.lower_bound ||
            !derive->__isset.event_tso || !(*result == derive->source)) {
            return Status::Aborted("Staged source or commit order changed");
        }
        TxnManager::StagedCommitOrder order {plan.write_txn_id(), req.partition_id,
                                             req.visible_version, derive->prefix_version,
                                             derive->lower_bound, derive->event_tso};
        PStagedEventReceipt receipt;
        if (decision) {
            ChangelogPairPB owner;
            RETURN_IF_ERROR(installed_changelog_owner(*decision, req, *derive, pair, base,
                                                      companion, &owner));
            RETURN_IF_ERROR(manager.install_published_changelog_events(
                    plan, pair, req.partition_id, req.visible_version, req.commit_tso,
                    TxnManager::InstalledSource {owner, *source, true}, &receipt));
        } else if (recovered.has_event_rowset_id()) {
            receipt = std::move(recovered);
        } else {
            RETURN_IF_ERROR(manager.install_staged_changelog_events(plan, pair, order, *source, &receipt));
        }
        installed->__set_observed(*derive);
        installed->__set_event_rowset_id(receipt.event_rowset_id());
        installed->__set_event_rows(receipt.event_rows());
    }
    return Status::OK();
}

// Authenticate the entire original wire before any local inspection or installation.
// Derivation consumes its own dispatch, never the one that produced the observation.
static Status confirm_evidence(const ClusterInfo* cluster, const TChangelogInspectRequest& req,
                               const TChangelogDeriveRequest* derive,
                               const changelog_pair::EvidenceLookup& lookup,
                               TChangelogReplicaActivation* decision = nullptr) {
    if (!cluster || !lookup ||
        (derive ? (!derive->__isset.dispatch || !derive->__isset.source ||
                   !derive->source.__isset.observed || req.__isset.dispatch)
                : !req.__isset.dispatch)) {
        return Status::RpcError("Missing or ambiguous changelog evidence dispatch");
    }
    const auto& ask = derive ? derive->dispatch : req.dispatch;
    const auto& f = ask.__isset;
    const auto route = cluster->changelog_route();
    if (!route || !f.dispatch_id || (ask.dispatch_id.hi == 0 && ask.dispatch_id.lo == 0) ||
        !f.leader_epoch || ask.leader_epoch != route->leader_epoch || !f.process_epoch ||
        ask.process_epoch != route->process_epoch || !f.backend_id ||
        ask.backend_id != route->backend || !req.__isset.backend_id ||
        req.backend_id != route->backend || !f.base_replica_id || ask.base_replica_id <= 0 ||
        !req.__isset.base_replica_id || ask.base_replica_id != req.base_replica_id ||
        !f.path_hash || ask.path_hash == -1 || !req.__isset.path_hash ||
        ask.path_hash != req.path_hash) {
        return Status::RpcError("Changelog evidence endpoint changed");
    }
    TChangelogEvidenceGrant grant;
    if (!lookup(route->master, ask, grant).ok() ||
        grant.__isset.inspection == grant.__isset.derivation ||
        (derive ? (!grant.__isset.derivation || !(grant.derivation == *derive))
                : (!grant.__isset.inspection || !(grant.inspection == req))) ||
        cluster->changelog_route() != route) {
        return Status::RpcError("Unconfirmed changelog evidence dispatch");
    }
    const bool late = derive && req.__isset.commit_tso;
    if (grant.__isset.installed != late) {
        return Status::Aborted("Missing or unexpected changelog activation");
    }
    if (late) {
        const auto& wire = grant.installed;
        if (!decision || !wire.__isset.leader_epoch || !wire.__isset.process_epoch ||
            wire.leader_epoch != route->leader_epoch ||
            wire.process_epoch != route->process_epoch || !wire.__isset.backend_id ||
            wire.backend_id != route->backend) {
            return Status::Aborted("Stale changelog activation route");
        }
        *decision = std::move(grant.installed);
    }
    return Status::OK();
}

TChangelogInspectResult changelog_pair::inspect_evidence(
        StorageEngine& engine, const ClusterInfo* cluster, const TChangelogInspectRequest& wire,
        const EvidenceLookup& lookup) {
    TChangelogInspectResult result;
    auto status = confirm_evidence(cluster, wire, nullptr, lookup);
    if (status.ok()) {
        auto local = wire;
        local.dispatch = TChangelogReplicaLookup();
        local.__isset.dispatch = false;
        status = inspect_changelog_source(*engine.txn_manager(), local, &result, nullptr, nullptr,
                                          engine.tablet_manager());
    }
    result.__set_status(status.to_thrift());
    return result;
}

TChangelogDeriveResult changelog_pair::derive_evidence(
        StorageEngine& engine, const ClusterInfo* cluster, const TChangelogDeriveRequest& wire,
        const EvidenceLookup& lookup) {
    TChangelogDeriveResult result;
    TChangelogReplicaActivation decision;
    auto status = confirm_evidence(cluster, wire.source.observed, &wire, lookup, &decision);
    if (status.ok()) {
        auto local = wire;
        local.dispatch = TChangelogReplicaLookup();
        local.__isset.dispatch = false;
        TChangelogInspectResult observed;
        status = inspect_changelog_source(
                *engine.txn_manager(), local.source.observed, &observed, &local, &result,
                engine.tablet_manager(),
                local.source.observed.__isset.commit_tso ? &decision : nullptr);
    }
    result.__set_status(status.to_thrift());
    return result;
}

template <typename Lookup>
static Status lookup_once(ExecEnv* env, const TNetworkAddress& master, Lookup&& lookup) {
    auto* cache = env ? env->frontend_client_cache() : nullptr;
    if (!cache) {
        return Status::RpcError("Missing frontend client cache");
    }
    // Each callback consumes a single dispatch. Only the FE may start a new attempt.
    Status status;
    FrontendServiceConnection client(cache, master, config::thrift_rpc_timeout_ms, &status,
                                     /*max_retries=*/0);
    if (!status.ok()) {
        return status;
    }
    try {
        lookup(client);
    } catch (const std::exception&) {
        client.discard();
        return Status::RpcError("Changelog decision lookup failed");
    }
    return Status::OK();
}

#if !defined(BE_TEST) || defined(BE_BENCHMARK)
static changelog_pair::EvidenceLookup evidence_lookup(ExecEnv* env) {
    return [env](const TNetworkAddress& master, const TChangelogReplicaLookup& ask,
                 TChangelogEvidenceGrant& answer) {
        return lookup_once(env, master, [&](FrontendServiceConnection& client) {
            client->lookupChangelogEvidence(answer, ask);
        });
    };
}
#endif

void BackendService::derive_changelog_events(TChangelogDeriveResult& result,
                                             const TChangelogDeriveRequest& request) {
#if defined(BE_TEST) && !defined(BE_BENCHMARK)
    const auto& req = request.source.observed;
    if (config::is_cloud_mode() || request.__isset.dispatch || req.__isset.dispatch ||
        !request.__isset.source || !request.source.__isset.observed ||
        !req.__isset.plan || !req.plan.__isset.job_id || !req.plan.__isset.target_period_id ||
        !DebugPoints::instance()->is_enable(fmt::format("BackendService.changelog_pair.{}.{}",
                                                        req.plan.job_id, req.plan.target_period_id))) {
        BaseBackendService::derive_changelog_events(result, request);
        return;
    }
    result = TChangelogDeriveResult();
    TChangelogInspectResult observed;
    TStatus status;
    inspect_changelog_source(*_engine.txn_manager(), req, &observed, &request, &result)
            .to_thrift(&status);
    result.__set_status(status);
#else
    if (config::is_cloud_mode() || !config::enable_feature_changelog) {
        BaseBackendService::derive_changelog_events(result, request);
        return;
    }
    result = changelog_pair::derive_evidence(
            _engine, _exec_env ? _exec_env->cluster_info() : nullptr, request,
            evidence_lookup(_exec_env));
#endif
}

void BackendService::inspect_changelog_write(TChangelogInspectResult& result,
                                            const TChangelogInspectRequest& request) {
#if defined(BE_TEST) && !defined(BE_BENCHMARK)
    if (config::is_cloud_mode() || request.__isset.dispatch || !request.__isset.plan ||
        !request.plan.__isset.job_id ||
        !request.plan.__isset.target_period_id ||
        !DebugPoints::instance()->is_enable(fmt::format("BackendService.changelog_pair.{}.{}",
                                                        request.plan.job_id,
                                                        request.plan.target_period_id))) {
        BaseBackendService::inspect_changelog_write(result, request);
        return;
    }
    result = TChangelogInspectResult();
    TStatus status;
    inspect_changelog_source(*_engine.txn_manager(), request, &result).to_thrift(&status);
    result.__set_status(status);
#else
    if (config::is_cloud_mode() || !config::enable_feature_changelog) {
        BaseBackendService::inspect_changelog_write(result, request);
        return;
    }
    result = changelog_pair::inspect_evidence(
            _engine, _exec_env ? _exec_env->cluster_info() : nullptr, request,
            evidence_lookup(_exec_env));
#endif
}

void BackendService::switch_changelog_pair(TStatus& result, const TChangelogPairRequest& request) {
#if defined(BE_TEST) && !defined(BE_BENCHMARK)
    // Scope the opt-in to one test job and period. Publication additionally
    // requires an in-flight lookup against the heartbeat-selected master.
    if (config::is_cloud_mode() || !request.__isset.job_id || !request.__isset.period_id ||
        !DebugPoints::instance()->is_enable(fmt::format("BackendService.changelog_pair.{}.{}",
                                                        request.job_id, request.period_id))) {
        BaseBackendService::switch_changelog_pair(result, request);
        return;
    }
    if (!request.__isset.action) {
        Status::InvalidArgument("Missing changelog pair action").to_thrift(&result);
        return;
    }
#else
    if (config::is_cloud_mode() || !config::enable_feature_changelog || !request.__isset.action) {
        BaseBackendService::switch_changelog_pair(result, request);
        return;
    }
#endif
    if (request.action == TChangelogPairAction::PUBLISH) {
        if (!_exec_env || !_exec_env->cluster_info() || !request.__isset.dispatch_id ||
            !request.__isset.leader_epoch || !request.__isset.dispatch_db_id) {
            BaseBackendService::switch_changelog_pair(result, request);
            return;
        }
        auto fetch = [&](const TNetworkAddress& master, const TChangelogReplicaLookup& ask,
                         TChangelogReplicaActivation& answer) {
            return lookup_once(_exec_env, master, [&](FrontendServiceConnection& client) {
                client->lookupChangelogReplica(answer, ask);
            });
        };
        SCOPED_INIT_THREAD_CONTEXT();
        changelog_pair::apply_publication(*_engine.tablet_manager(), *_exec_env->cluster_info(),
                                          request, fetch)
                .to_thrift(&result);
        return;
    }
#if defined(BE_TEST) && !defined(BE_BENCHMARK)
    if (request.__isset.dispatch_id || request.__isset.leader_epoch ||
        request.__isset.dispatch_db_id) {
        Status::InvalidArgument("Unexpected changelog dispatch fields").to_thrift(&result);
        return;
    }
    switch (request.action) {
    case TChangelogPairAction::PREPARE:
    case TChangelogPairAction::CANCEL:
    case TChangelogPairAction::CATCH_UP:
        break;
    default:
        BaseBackendService::switch_changelog_pair(result, request);
        return;
    }
    if (request.__isset.catch_up_version != (request.action == TChangelogPairAction::CATCH_UP)) {
        Status::InvalidArgument("Only CATCH_UP requires catch_up_version").to_thrift(&result);
        return;
    }
    _engine.tablet_manager()->switch_changelog_pair(request).to_thrift(&result);
#else
    auto fetch = [&](const TNetworkAddress& master, const TChangelogReplicaLookup& ask,
                     TChangelogPreparationGrant& grant) {
        return lookup_once(_exec_env, master, [&](FrontendServiceConnection& client) {
            client->lookupChangelogPreparation(grant, ask);
        });
    };
    auto status = changelog_pair::apply_preparation(
            *_engine.tablet_manager(), _exec_env ? _exec_env->cluster_info() : nullptr, request, fetch);
    status.to_thrift(&result);
    if (status.ok() && request.action == TChangelogPairAction::PREPARE &&
        request.companion.__isset.table_id && request.companion.table_id > 0) {
        // Only an accepted local pair can prime the sender. A cold first 2PC load may
        // otherwise finish before the asynchronous range arrives. Never consume an ID
        // or wait for FE here. A grant still requires the durable PREPARED job.
        std::vector<int64_t> unused;
        GlobalAutoIncBuffers::GetInstance()->try_staged_lsns(
                request.dispatch_db_id, request.companion.table_id, request.job_id, 0, &unused);
    }
#endif
}

Status BackendService::start_thrift_dependencies() {
    _agent_server->start_workers(_engine, _exec_env);

    auto thread_num = config::ingest_binlog_work_pool_size;
    if (thread_num < 0) {
        LOG(INFO) << fmt::format("ingest binlog thread pool size is {}, so we will in sync mode",
                                 thread_num);
        return Status::OK();
    }

    if (thread_num == 0) {
        thread_num = std::thread::hardware_concurrency();
    }
    static_cast<void>(doris::ThreadPoolBuilder("IngestBinlog")
                              .set_min_threads(thread_num)
                              .set_max_threads(thread_num * 2)
                              .build(&_ingest_binlog_workers));
    LOG(INFO) << fmt::format("ingest binlog thread pool size is {}, in async mode", thread_num);
    return Status::OK();
}

void BackendService::get_tablet_stat(TTabletStatResult& result) {
    _engine.tablet_manager()->get_tablet_stat(&result);
}

int64_t BackendService::get_trash_used_capacity() {
    int64_t result = 0;

    std::vector<DataDirInfo> data_dir_infos;
    static_cast<void>(_engine.get_all_data_dir_info(&data_dir_infos, false /*do not update */));

    // uses excute sql `show trash`, then update backend trash capacity too.
    _engine.notify_listener("REPORT_DISK_STATE");

    for (const auto& root_path_info : data_dir_infos) {
        result += root_path_info.trash_used_capacity;
    }

    return result;
}

void BackendService::get_disk_trash_used_capacity(std::vector<TDiskTrashInfo>& diskTrashInfos) {
    std::vector<DataDirInfo> data_dir_infos;
    static_cast<void>(_engine.get_all_data_dir_info(&data_dir_infos, false /*do not update */));

    // uses excute sql `show trash on <be>`, then update backend trash capacity too.
    _engine.notify_listener("REPORT_DISK_STATE");

    for (const auto& root_path_info : data_dir_infos) {
        TDiskTrashInfo diskTrashInfo;
        diskTrashInfo.__set_root_path(root_path_info.path);
        diskTrashInfo.__set_state(root_path_info.is_used ? "ONLINE" : "OFFLINE");
        diskTrashInfo.__set_trash_used_capacity(root_path_info.trash_used_capacity);
        diskTrashInfos.push_back(diskTrashInfo);
    }
}

void BaseBackendService::submit_routine_load_task(TStatus& t_status,
                                                  const std::vector<TRoutineLoadTask>& tasks) {
    for (auto& task : tasks) {
        Status st = _exec_env->routine_load_task_executor()->submit_task(task);
        if (!st.ok()) {
            LOG(WARNING) << "failed to submit routine load task. job id: " << task.job_id
                         << " task id: " << task.id;
            return st.to_thrift(&t_status);
        }
    }

    return Status::OK().to_thrift(&t_status);
}

void BackendService::get_stream_load_record(TStreamLoadRecordResult& result,
                                            int64_t last_stream_record_time) {
    BaseBackendService::get_stream_load_record(result, last_stream_record_time,
                                               _engine.get_stream_load_recorder());
}

void BackendService::check_storage_format(TCheckStorageFormatResult& result) {
    _engine.tablet_manager()->get_all_tablets_storage_format(&result);
}

void BackendService::make_snapshot(TAgentResult& return_value,
                                   const TSnapshotRequest& snapshot_request) {
    std::string snapshot_path;
    bool allow_incremental_clone = false;
    Status status = _engine.snapshot_mgr()->make_snapshot(snapshot_request, &snapshot_path,
                                                          &allow_incremental_clone);
    if (!status) {
        LOG_WARNING("failed to make snapshot")
                .tag("tablet_id", snapshot_request.tablet_id)
                .tag("schema_hash", snapshot_request.schema_hash)
                .error(status);
    } else {
        LOG_INFO("successfully make snapshot")
                .tag("tablet_id", snapshot_request.tablet_id)
                .tag("schema_hash", snapshot_request.schema_hash)
                .tag("snapshot_path", snapshot_path);
        return_value.__set_snapshot_path(snapshot_path);
        return_value.__set_allow_incremental_clone(allow_incremental_clone);
    }

    status.to_thrift(&return_value.status);
    return_value.__set_snapshot_version(snapshot_request.preferred_snapshot_version);
}

void BackendService::release_snapshot(TAgentResult& return_value,
                                      const std::string& snapshot_path) {
    Status status = _engine.snapshot_mgr()->release_snapshot(snapshot_path);
    if (!status) {
        LOG_WARNING("failed to release snapshot").tag("snapshot_path", snapshot_path).error(status);
    } else {
        LOG_INFO("successfully release snapshot").tag("snapshot_path", snapshot_path);
    }
    status.to_thrift(&return_value.status);
}

void BackendService::ingest_binlog(TIngestBinlogResult& result,
                                   const TIngestBinlogRequest& request) {
    LOG(INFO) << "ingest binlog. request: " << apache::thrift::ThriftDebugString(request);

    TStatus tstatus;
    Defer defer {[&result, &tstatus]() {
        result.__set_status(tstatus);
        LOG(INFO) << "ingest binlog. result: " << apache::thrift::ThriftDebugString(result);
    }};

    auto set_tstatus = [&tstatus](TStatusCode::type code, std::string error_msg) {
        tstatus.__set_status_code(code);
        tstatus.__isset.error_msgs = true;
        tstatus.error_msgs.push_back(std::move(error_msg));
    };

    if (!config::enable_feature_binlog) {
        set_tstatus(TStatusCode::RUNTIME_ERROR, "enable feature binlog is false");
        return;
    }

    /// Check args: txn_id, remote_tablet_id, binlog_version, remote_host, remote_port, partition_id, load_id
    if (!request.__isset.txn_id) {
        auto error_msg = "txn_id is empty";
        LOG(WARNING) << error_msg;
        set_tstatus(TStatusCode::ANALYSIS_ERROR, error_msg);
        return;
    }
    if (!request.__isset.remote_tablet_id) {
        auto error_msg = "remote_tablet_id is empty";
        LOG(WARNING) << error_msg;
        set_tstatus(TStatusCode::ANALYSIS_ERROR, error_msg);
        return;
    }
    if (!request.__isset.binlog_version) {
        auto error_msg = "binlog_version is empty";
        LOG(WARNING) << error_msg;
        set_tstatus(TStatusCode::ANALYSIS_ERROR, error_msg);
        return;
    }
    if (!request.__isset.remote_host) {
        auto error_msg = "remote_host is empty";
        LOG(WARNING) << error_msg;
        set_tstatus(TStatusCode::ANALYSIS_ERROR, error_msg);
        return;
    }
    if (!request.__isset.remote_port) {
        auto error_msg = "remote_port is empty";
        LOG(WARNING) << error_msg;
        set_tstatus(TStatusCode::ANALYSIS_ERROR, error_msg);
        return;
    }
    if (!request.__isset.partition_id) {
        auto error_msg = "partition_id is empty";
        LOG(WARNING) << error_msg;
        set_tstatus(TStatusCode::ANALYSIS_ERROR, error_msg);
        return;
    }
    if (!request.__isset.local_tablet_id) {
        auto error_msg = "local_tablet_id is empty";
        LOG(WARNING) << error_msg;
        set_tstatus(TStatusCode::ANALYSIS_ERROR, error_msg);
        return;
    }
    if (!request.__isset.load_id) {
        auto error_msg = "load_id is empty";
        LOG(WARNING) << error_msg;
        set_tstatus(TStatusCode::ANALYSIS_ERROR, error_msg);
        return;
    }

    auto txn_id = request.txn_id;
    // Step 1: get local tablet
    auto const& local_tablet_id = request.local_tablet_id;
    auto local_tablet = _engine.tablet_manager()->get_tablet(local_tablet_id);
    if (local_tablet == nullptr) {
        auto error_msg = fmt::format("tablet {} not found", local_tablet_id);
        LOG(WARNING) << error_msg;
        set_tstatus(TStatusCode::TABLET_MISSING, std::move(error_msg));
        return;
    }

    // Step 2: check txn, create txn, prepare_txn will check it
    auto partition_id = request.partition_id;
    auto& load_id = request.load_id;
    auto is_ingrest = true;
    PUniqueId p_load_id;
    p_load_id.set_hi(load_id.hi);
    p_load_id.set_lo(load_id.lo);

    {
        // TODO: Before push_lock is not held, but I think it should hold.
        auto status = local_tablet->prepare_txn(partition_id, txn_id, p_load_id, is_ingrest);
        if (!status.ok()) {
            LOG(WARNING) << "prepare txn failed. txn_id=" << txn_id
                         << ", status=" << status.to_string();
            status.to_thrift(&tstatus);
            return;
        }
    }

    bool is_async = (_ingest_binlog_workers != nullptr);
    result.__set_is_async(is_async);

    auto ingest_binlog_func = [=, this, tstatus = &tstatus]() {
        IngestBinlogArg ingest_binlog_arg = {
                .txn_id = txn_id,
                .partition_id = partition_id,
                .local_tablet_id = local_tablet_id,
                .local_tablet = local_tablet,

                .request = request,
                .tstatus = is_async ? nullptr : tstatus,
        };

        _ingest_binlog(_engine, &ingest_binlog_arg);
    };

    if (is_async) {
        auto status = _ingest_binlog_workers->submit_func(std::move(ingest_binlog_func));
        if (!status.ok()) {
            status.to_thrift(&tstatus);
            return;
        }
    } else {
        ingest_binlog_func();
    }
}

void BackendService::query_ingest_binlog(TQueryIngestBinlogResult& result,
                                         const TQueryIngestBinlogRequest& request) {
    LOG(INFO) << "query ingest binlog. request: " << apache::thrift::ThriftDebugString(request);

    auto set_result = [&](TIngestBinlogStatus::type status, std::string error_msg) {
        result.__set_status(status);
        result.__set_err_msg(std::move(error_msg));
    };

    /// Check args: txn_id, partition_id, tablet_id, load_id
    if (!request.__isset.txn_id) {
        auto error_msg = "txn_id is empty";
        LOG(WARNING) << error_msg;
        set_result(TIngestBinlogStatus::ANALYSIS_ERROR, error_msg);
        return;
    }
    if (!request.__isset.partition_id) {
        auto error_msg = "partition_id is empty";
        LOG(WARNING) << error_msg;
        set_result(TIngestBinlogStatus::ANALYSIS_ERROR, error_msg);
        return;
    }
    if (!request.__isset.tablet_id) {
        auto error_msg = "tablet_id is empty";
        LOG(WARNING) << error_msg;
        set_result(TIngestBinlogStatus::ANALYSIS_ERROR, error_msg);
        return;
    }
    if (!request.__isset.load_id) {
        auto error_msg = "load_id is empty";
        LOG(WARNING) << error_msg;
        set_result(TIngestBinlogStatus::ANALYSIS_ERROR, error_msg);
        return;
    }

    auto partition_id = request.partition_id;
    auto txn_id = request.txn_id;
    auto tablet_id = request.tablet_id;

    // Step 1: get local tablet
    auto local_tablet = _engine.tablet_manager()->get_tablet(tablet_id);
    if (local_tablet == nullptr) {
        auto error_msg = fmt::format("tablet {} not found", tablet_id);
        LOG(WARNING) << error_msg;
        set_result(TIngestBinlogStatus::NOT_FOUND, std::move(error_msg));
        return;
    }

    // Step 2: get txn state
    auto tablet_uid = local_tablet->tablet_uid();
    auto txn_state =
            _engine.txn_manager()->get_txn_state(partition_id, txn_id, tablet_id, tablet_uid);
    switch (txn_state) {
    case TxnState::NOT_FOUND:
        result.__set_status(TIngestBinlogStatus::NOT_FOUND);
        break;
    case TxnState::PREPARED:
        result.__set_status(TIngestBinlogStatus::DOING);
        break;
    case TxnState::COMMITTED:
        result.__set_status(TIngestBinlogStatus::OK);
        break;
    case TxnState::ROLLEDBACK:
        result.__set_status(TIngestBinlogStatus::FAILED);
        break;
    case TxnState::ABORTED:
        result.__set_status(TIngestBinlogStatus::FAILED);
        break;
    case TxnState::DELETED:
        result.__set_status(TIngestBinlogStatus::FAILED);
        break;
    }
}

void BaseBackendService::get_tablet_stat(TTabletStatResult& result) {
    LOG(ERROR) << "get_tablet_stat is not implemented";
}

int64_t BaseBackendService::get_trash_used_capacity() {
    LOG(ERROR) << "get_trash_used_capacity is not implemented";
    return 0;
}

void BaseBackendService::get_stream_load_record(TStreamLoadRecordResult& result,
                                                int64_t last_stream_record_time) {
    LOG(ERROR) << "get_stream_load_record is not implemented";
}

void BaseBackendService::get_stream_load_record(
        TStreamLoadRecordResult& result, int64_t last_stream_record_time,
        std::shared_ptr<StreamLoadRecorder> stream_load_recorder) {
    if (stream_load_recorder != nullptr) {
        std::map<std::string, std::string> records;
        auto st = stream_load_recorder->get_batch(std::to_string(last_stream_record_time),
                                                  config::stream_load_record_batch_size, &records);
        if (st.ok()) {
            LOG(INFO) << "get_batch stream_load_record rocksdb successfully. records size: "
                      << records.size()
                      << ", last_stream_load_timestamp: " << last_stream_record_time;
            std::map<std::string, TStreamLoadRecord> stream_load_record_batch;
            auto it = records.begin();
            for (; it != records.end(); ++it) {
                TStreamLoadRecord stream_load_item;
                StreamLoadContext::parse_stream_load_record(it->second, stream_load_item);
                stream_load_record_batch.emplace(it->first.c_str(), stream_load_item);
            }
            result.__set_stream_load_record(stream_load_record_batch);
        }
    } else {
        LOG(WARNING) << "stream_load_recorder is null.";
    }
}

void BaseBackendService::get_disk_trash_used_capacity(std::vector<TDiskTrashInfo>& diskTrashInfos) {
    LOG(ERROR) << "get_disk_trash_used_capacity is not implemented";
}

void BaseBackendService::make_snapshot(TAgentResult& return_value,
                                       const TSnapshotRequest& snapshot_request) {
    LOG(ERROR) << "make_snapshot is not implemented";
    return_value.__set_status(Status::NotSupported("make_snapshot is not implemented").to_thrift());
}

void BaseBackendService::release_snapshot(TAgentResult& return_value,
                                          const std::string& snapshot_path) {
    LOG(ERROR) << "release_snapshot is not implemented";
    return_value.__set_status(
            Status::NotSupported("release_snapshot is not implemented").to_thrift());
}

void BaseBackendService::check_storage_format(TCheckStorageFormatResult& result) {
    LOG(ERROR) << "check_storage_format is not implemented";
}

void BaseBackendService::ingest_binlog(TIngestBinlogResult& result,
                                       const TIngestBinlogRequest& request) {
    LOG(ERROR) << "ingest_binlog is not implemented";
    result.__set_status(Status::NotSupported("ingest_binlog is not implemented").to_thrift());
}

void BaseBackendService::query_ingest_binlog(TQueryIngestBinlogResult& result,
                                             const TQueryIngestBinlogRequest& request) {
    LOG(ERROR) << "query_ingest_binlog is not implemented";
    result.__set_status(TIngestBinlogStatus::UNKNOWN);
    result.__set_err_msg("query_ingest_binlog is not implemented");
}

void BaseBackendService::warm_up_cache_async(TWarmUpCacheAsyncResponse& response,
                                             const TWarmUpCacheAsyncRequest& request) {
    LOG(ERROR) << "warm_up_cache_async is not implemented";
    response.__set_status(
            Status::NotSupported("warm_up_cache_async is not implemented").to_thrift());
}

void BaseBackendService::check_warm_up_cache_async(TCheckWarmUpCacheAsyncResponse& response,
                                                   const TCheckWarmUpCacheAsyncRequest& request) {
    LOG(ERROR) << "check_warm_up_cache_async is not implemented";
    response.__set_status(
            Status::NotSupported("check_warm_up_cache_async is not implemented").to_thrift());
}

void BaseBackendService::sync_load_for_tablets(TSyncLoadForTabletsResponse& response,
                                               const TSyncLoadForTabletsRequest& request) {
    LOG(ERROR) << "sync_load_for_tablets is not implemented";
}

void BaseBackendService::get_top_n_hot_partitions(TGetTopNHotPartitionsResponse& response,
                                                  const TGetTopNHotPartitionsRequest& request) {
    LOG(ERROR) << "get_top_n_hot_partitions is not implemented";
}

void BaseBackendService::warm_up_tablets(TWarmUpTabletsResponse& response,
                                         const TWarmUpTabletsRequest& request) {
    LOG(ERROR) << "warm_up_tablets is not implemented";
    response.__set_status(Status::NotSupported("warm_up_tablets is not implemented").to_thrift());
}

void BaseBackendService::get_realtime_exec_status(TGetRealtimeExecStatusResponse& response,
                                                  const TGetRealtimeExecStatusRequest& request) {
    if (!request.__isset.id) {
        LOG_WARNING("Invalidate argument, id is empty");
        response.__set_status(Status::InvalidArgument("id is empty").to_thrift());
        return;
    }

    RuntimeProfile::Counter get_realtime_timer {TUnit::TIME_NS};

    Defer _print_log([&]() {
        LOG_INFO("Getting realtime exec status of query {} , cost time {}", print_id(request.id),
                 PrettyPrinter::print(get_realtime_timer.value(), get_realtime_timer.type()));
    });

    SCOPED_TIMER(&get_realtime_timer);

    std::unique_ptr<TReportExecStatusParams> report_exec_status_params =
            std::make_unique<TReportExecStatusParams>();
    std::unique_ptr<TQueryStatistics> query_stats = std::make_unique<TQueryStatistics>();

    std::string req_type = request.__isset.req_type ? request.req_type : "profile";
    Status st;
    if (req_type == "stats") {
        st = ExecEnv::GetInstance()->fragment_mgr()->get_query_statistics(request.id,
                                                                          query_stats.get());
        if (st.ok()) {
            response.__set_query_stats(*query_stats);
        }
    } else {
        // default is "profile"
        st = ExecEnv::GetInstance()->fragment_mgr()->get_realtime_exec_status(
                request.id, report_exec_status_params.get());
        if (st.ok()) {
            response.__set_report_exec_status_params(*report_exec_status_params);
        }
    }

    report_exec_status_params->__set_query_id(TUniqueId());
    report_exec_status_params->__set_done(false);
    response.__set_status(st.to_thrift());
}

void BaseBackendService::get_dictionary_status(TDictionaryStatusList& result,
                                               const std::vector<int64_t>& dictionary_ids) {
    std::vector<TDictionaryStatus> dictionary_status;
    ExecEnv::GetInstance()->dict_factory()->get_dictionary_status(dictionary_status,
                                                                  dictionary_ids);
    result.__set_dictionary_status_list(dictionary_status);
    LOG(INFO) << "query for dictionary status, return " << result.dictionary_status_list.size()
              << " rows";
}

void BaseBackendService::test_storage_connectivity(TTestStorageConnectivityResponse& response,
                                                   const TTestStorageConnectivityRequest& request) {
    Status status = io::StorageConnectivityTester::test(request.type, request.properties);
    response.__set_status(status.to_thrift());
}

void BaseBackendService::get_python_envs(std::vector<TPythonEnvInfo>& result) {
    result = PythonVersionManager::instance().env_infos_to_thrift();
}

void BaseBackendService::get_python_packages(std::vector<TPythonPackageInfo>& result,
                                             const std::string& python_version) {
    PythonVersion version;
    auto& manager = PythonVersionManager::instance();
    THROW_IF_ERROR(manager.get_version(python_version, &version));

    std::vector<std::pair<std::string, std::string>> packages;
    THROW_IF_ERROR(list_installed_packages(version, &packages));
    result = manager.package_infos_to_thrift(packages);
}

} // namespace doris

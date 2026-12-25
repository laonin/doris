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

#include <gen_cpp/Types_types.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <string>

namespace doris {

// This class is used to save the cluster info
// like cluster id, epoch, cloud_unique_id, etc.
// These info are usually in heartbeat from Master FE.
class ClusterInfo {
public:
    struct ChangelogRoute {
        TNetworkAddress master;
        int64_t leader_epoch;
        int64_t backend;
        int64_t process_epoch;
    };

    // Publish one coherent heartbeat snapshot. A new master at the same address
    // or a fresh process invalidates a lookup that is still in flight.
    void update_changelog_route(const TNetworkAddress& master, int64_t epoch, int64_t backend,
                                int64_t process) {
        std::lock_guard lock(_changelog_route_lock);
        if (epoch < _changelog_route_epoch) {
            return;
        }
        _changelog_route_epoch = epoch;
        if (master.hostname.empty() || master.port <= 0 || master.port > 65535 || epoch <= 0 ||
            backend <= 0 || process <= 0) {
            _changelog_route.reset();
            return;
        }
        const auto& prev = _changelog_route;
        if (prev && prev->master == master && prev->leader_epoch == epoch &&
            prev->backend == backend && prev->process_epoch == process) {
            return;
        }
        _changelog_route = std::make_shared<const ChangelogRoute>(
                ChangelogRoute {master, epoch, backend, process});
    }

    std::shared_ptr<const ChangelogRoute> changelog_route() const {
        std::lock_guard lock(_changelog_route_lock);
        return _changelog_route;
    }

    int64_t changelog_ttl_reference_tso() const {
        return _changelog_ttl_reference_tso.load(std::memory_order_acquire);
    }

    // Heartbeat identity validation must precede this call. Never persist this value:
    // after a restart cleanup waits for a fresh, authenticated master heartbeat.
    void advance_changelog_ttl_reference_tso(int64_t tso) {
        auto previous = _changelog_ttl_reference_tso.load(std::memory_order_acquire);
        while (tso > previous && !_changelog_ttl_reference_tso.compare_exchange_weak(
                                         previous, tso, std::memory_order_acq_rel)) {
        }
    }

    // Unique cluster id
    int32_t cluster_id = 0;
    // Master FE addr: ip:rpc_port
    TNetworkAddress master_fe_addr;
    // Master FE http_port
    int32_t master_fe_http_port = 0;
    // Unique cluster token
    std::string token = "";
    // Backend ID
    int64_t backend_id = 0;

    // Auth token for internal authentication
    // Save the last 2 tokens to avoid token invalid during token update
    std::string curr_auth_token = "";
    std::string last_auth_token = "";

private:
    mutable std::mutex _changelog_route_lock;
    std::shared_ptr<const ChangelogRoute> _changelog_route;
    int64_t _changelog_route_epoch = 0;
    std::atomic<int64_t> _changelog_ttl_reference_tso {0};
};

} // namespace doris

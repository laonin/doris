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

#include <gen_cpp/BackendService_types.h>
#include <gen_cpp/FrontendService_types.h>

#include "runtime/cluster_info.h"
#include "storage/tablet/tablet_manager.h"

namespace doris::changelog_pair {

// The sender cannot select the callback address or supply its own activation.
// TabletManager invokes this before acquiring any tablet or migration lock.
template <typename Fetch>
std::shared_ptr<const TabletManager::ChangelogActivation> lookup_dispatched(
        const ClusterInfo& cluster, const TChangelogPairRequest& op, Fetch&& fetch) {
    const auto& f = op.__isset;
    if (!f.action || op.action != TChangelogPairAction::PUBLISH || !f.dispatch_id ||
        !f.leader_epoch || !f.dispatch_db_id || op.dispatch_db_id <= 0 || !f.base_replica_id ||
        op.base_replica_id <= 0 || !f.path_hash || op.path_hash == -1 || f.catch_up_version ||
        !f.companion || !f.job_id || !f.period_id || op.job_id <= 0 || op.period_id != op.job_id) {
        return {};
    }
    auto route = cluster.changelog_route();
    if (!route || route->leader_epoch != op.leader_epoch) {
        return {};
    }
    TChangelogReplicaLookup ask;
    ask.__set_dispatch_id(op.dispatch_id);
    ask.__set_leader_epoch(route->leader_epoch);
    ask.__set_backend_id(route->backend);
    ask.__set_process_epoch(route->process_epoch);
    ask.__set_base_replica_id(op.base_replica_id);
    ask.__set_path_hash(op.path_hash);
    TChangelogReplicaActivation answer;
    if (!fetch(route->master, ask, answer).ok() || !answer.__isset.backend_id ||
        answer.backend_id != route->backend || cluster.changelog_route() != route) {
        return {};
    }
    auto result = TabletManager::decode_changelog_activation(
            answer, route->leader_epoch, route->process_epoch, op.dispatch_db_id, op);
    return cluster.changelog_route() == route ? result : nullptr;
}

} // namespace doris::changelog_pair

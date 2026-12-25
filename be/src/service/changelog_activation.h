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

#include <cstdint>
#include <functional>
#include <limits>

#include "runtime/cluster_info.h"
#include "storage/tablet/tablet_manager.h"

namespace doris {
class StorageEngine;
}

namespace doris::changelog_pair {

using EvidenceLookup = std::function<Status(const TNetworkAddress&, const TChangelogReplicaLookup&,
                                            TChangelogEvidenceGrant&)>;

TChangelogInspectResult inspect_evidence(StorageEngine& engine, const ClusterInfo* cluster,
                                         const TChangelogInspectRequest& wire,
                                         const EvidenceLookup& lookup);
TChangelogDeriveResult derive_evidence(StorageEngine& engine, const ClusterInfo* cluster,
                                       const TChangelogDeriveRequest& wire,
                                       const EvidenceLookup& lookup);

// A preparation grant covers one request, never a published activation. Consume it
// before registering either tablet. Even a valid grant must pass all local checks.
template <typename Fetch>
Status apply_preparation(TabletManager& manager, const ClusterInfo* cluster,
                         const TChangelogPairRequest& op, Fetch&& fetch) {
    const auto& f = op.__isset;
    if (!f.action || (op.action != TChangelogPairAction::PREPARE &&
                      op.action != TChangelogPairAction::CANCEL &&
                      op.action != TChangelogPairAction::CATCH_UP)) {
        return Status::InvalidArgument("Expected a changelog preparation action");
    }
    const bool catch_up = op.action == TChangelogPairAction::CATCH_UP;
    if (f.catch_up_version != catch_up || !f.companion || !op.companion.__isset.version ||
        (catch_up && (op.catch_up_version < op.companion.version ||
                      op.catch_up_version == std::numeric_limits<int64_t>::max()))) {
        return Status::InvalidArgument("Invalid changelog preparation range");
    }
    if (!cluster || !f.dispatch_id || (op.dispatch_id.hi == 0 && op.dispatch_id.lo == 0) ||
        !f.leader_epoch || !f.dispatch_db_id || op.dispatch_db_id <= 0 || !f.job_id ||
        op.job_id <= 0 || !f.period_id || op.period_id != op.job_id || !f.base_replica_id ||
        op.base_replica_id <= 0 || !f.path_hash || op.path_hash == -1) {
        return Status::RpcError("Missing changelog preparation identity or route");
    }
    const auto route = cluster->changelog_route();
    if (!route || route->leader_epoch != op.leader_epoch) {
        return Status::RpcError("No matching changelog leader heartbeat");
    }
    TChangelogReplicaLookup ask;
    ask.__set_dispatch_id(op.dispatch_id);
    ask.__set_leader_epoch(route->leader_epoch);
    ask.__set_backend_id(route->backend);
    ask.__set_process_epoch(route->process_epoch);
    ask.__set_base_replica_id(op.base_replica_id);
    ask.__set_path_hash(op.path_hash);
    TChangelogPreparationGrant grant;
    if (!fetch(route->master, ask, grant).ok()) {
        return Status::RpcError("Changelog preparation lookup failed");
    }
    const auto& g = grant.__isset;
    if (!g.dispatch_id || !(grant.dispatch_id == op.dispatch_id) || !g.leader_epoch ||
        grant.leader_epoch != route->leader_epoch || !g.backend_id ||
        grant.backend_id != route->backend || !g.process_epoch ||
        grant.process_epoch != route->process_epoch || !g.path_hash ||
        grant.path_hash != op.path_hash || !g.db_id || grant.db_id != op.dispatch_db_id ||
        !g.job_id || grant.job_id != op.job_id || !g.period_id || grant.period_id != op.period_id ||
        !g.base_replica_id || grant.base_replica_id != op.base_replica_id || !g.action ||
        grant.action != static_cast<int32_t>(op.action) || g.catch_up_version != catch_up ||
        (catch_up && grant.catch_up_version != op.catch_up_version) || !g.companion ||
        !(grant.companion == op.companion) || cluster->changelog_route() != route) {
        return Status::RpcError("Unconfirmed or stale changelog preparation grant");
    }
    return manager.switch_changelog_pair(op);
}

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

// Route PUBLISH exclusively through the durable-decision overload. The lookup
// runs before either tablet is reserved, including on a retry after a lost reply.
template <typename Fetch>
Status apply_publication(TabletManager& manager, const ClusterInfo& cluster,
                         const TChangelogPairRequest& op, Fetch&& fetch) {
    return manager.switch_changelog_pair(op, [&](int64_t, int64_t) {
        return lookup_dispatched(cluster, op, fetch);
    });
}

} // namespace doris::changelog_pair

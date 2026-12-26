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

#include <gen_cpp/olap_file.pb.h>

#include <cstdint>
#include <limits>
#include <optional>

namespace doris::changelog_pair {

enum class Decision { REJECT, PREPARE, PUBLISH, CANCEL, REPLAY };

// Optional hashes decode to zero when absent. Do not let a partial disk record
// authorize a request whose hash actually is zero.
inline bool valid(const ChangelogPairPB& pair) {
    return pair.job_id() > 0 && pair.period_id() > 0 && pair.base_tablet_id() > 0 &&
           pair.companion_tablet_id() > 0 && pair.base_tablet_id() != pair.companion_tablet_id() &&
           pair.base_replica_id() > 0 && pair.companion_replica_id() > 0 &&
           pair.base_replica_id() != pair.companion_replica_id() && pair.start_version() > 0 &&
           pair.start_version() < std::numeric_limits<int64_t>::max() && pair.has_schema_hash() &&
           pair.has_path_hash() && pair.path_hash() != -1 &&
           pair.phase() != ChangelogPairPB::UNKNOWN;
}

inline bool matches(const ChangelogPairPB& a, const ChangelogPairPB& b) {
    return valid(a) && valid(b) && a.job_id() == b.job_id() && a.period_id() == b.period_id() &&
           a.base_tablet_id() == b.base_tablet_id() && a.base_replica_id() == b.base_replica_id() &&
           a.companion_tablet_id() == b.companion_tablet_id() &&
           a.companion_replica_id() == b.companion_replica_id() &&
           a.schema_hash() == b.schema_hash() && a.start_version() == b.start_version() &&
           a.path_hash() == b.path_hash();
}

// Called with the base header locked. Never infer ownership from a tablet id alone.
// A cancellation may arrive before PREPARE. Persist that decision too.
inline Decision decide(const std::optional<ChangelogPairPB>& previous, int64_t active_id,
                       const ChangelogPairPB& request, bool companion_present,
                       const ChangelogPairPB* swept_origin = nullptr) {
    using Pair = ChangelogPairPB;
    if (!valid(request) || (previous && !valid(*previous))) {
        return Decision::REJECT;
    }
    // Only the manager can supply this witness, after checking both physical
    // owners and the absence of the old companion. Reject a superseded fence.
    if (swept_origin &&
        (!previous || previous->phase() != Pair::CANCELLED || previous->has_activation() ||
         swept_origin->phase() != Pair::CANCELLED || swept_origin->has_activation() ||
         !matches(*previous, *swept_origin) || previous->path_hash() == request.path_hash())) {
        return Decision::REJECT;
    }
    if (active_id != 0) {
        if (previous && matches(*previous, request) && active_id == request.companion_tablet_id() &&
            previous->phase() == Pair::PUBLISHED && request.phase() == Pair::PUBLISHED &&
            companion_present) {
            return Decision::REPLAY;
        }
        return Decision::REJECT;
    }
    if (previous && matches(*previous, request)) {
        if (previous->phase() == Pair::CANCELLED) {
            return request.phase() == Pair::CANCELLED ? Decision::REPLAY : Decision::REJECT;
        }
        if (previous->phase() != Pair::PREPARED) {
            return Decision::REJECT;
        }
        if (request.phase() == Pair::PUBLISHED) {
            return companion_present ? Decision::PUBLISH : Decision::REJECT;
        }
        if (request.phase() == Pair::PREPARED) {
            return companion_present ? Decision::REPLAY : Decision::PREPARE;
        }
    } else {
        if (companion_present ||
            (previous &&
             (previous->phase() != Pair::CANCELLED || request.job_id() <= previous->job_id() ||
              request.period_id() <= previous->period_id() ||
              request.base_tablet_id() != previous->base_tablet_id() ||
              request.base_replica_id() != previous->base_replica_id() ||
              (request.path_hash() != previous->path_hash() && !swept_origin) ||
              request.companion_tablet_id() == previous->companion_tablet_id() ||
              request.companion_replica_id() == previous->companion_replica_id()))) {
            return Decision::REJECT;
        }
        if (request.phase() == Pair::PREPARED) {
            return Decision::PREPARE;
        }
    }
    return request.phase() == Pair::CANCELLED ? Decision::CANCEL : Decision::REJECT;
}

} // namespace doris::changelog_pair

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

#include <chrono>
#include <cstdint>
#include <limits>
#include <optional>
#include <shared_mutex>
#include <thread>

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

// Only the background reader of an immutable pre-cut source can back off.
// Never queue a reader ahead of a writer. Retry the lock alone, before pinning
// or validating the rowset, without repeating any I/O or event installation.
template <typename Mutex>
std::shared_lock<Mutex> try_source_header(Mutex& mutex, bool prepared_history) {
    std::shared_lock<Mutex> lock(mutex, std::try_to_lock);
    for (int delay = 1; prepared_history && !lock && delay <= 4; delay *= 2) {
        std::this_thread::sleep_for(std::chrono::milliseconds(delay));
        if (lock.try_lock()) {
            break;
        }
    }
    return lock;
}

// An inspection addresses one physical source per version after the preparation
// boundary. Even a singleton rewrite can replace its rowset ID. The older prefix
// can still compact, and cancellation or publication ends this preparation fence.
inline bool protects_prepared_source(const std::optional<ChangelogPairPB>& pair,
                                     int64_t tablet_id, int64_t end_version) {
    return pair && pair->phase() == ChangelogPairPB::PREPARED &&
           pair->base_tablet_id() == tablet_id && end_version > pair->start_version();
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

// A cancellation still names the FE's original path. Only an explicit
// migration receipt can place its initial WAL entry on the destination.
inline uint64_t preparation_path(const ChangelogPreparationPB& record) {
    return static_cast<uint64_t>(record.has_initial_migration()
                                         ? record.initial_migration().destination_path()
                                         : record.prepared().path_hash());
}

inline bool moved_cancel(const ChangelogMigrationPB& move, const ChangelogPairPB& cancel,
                         const PUniqueId& uid) {
    const auto& src = move.source_uid();
    const auto& dst = move.destination_uid();
    return valid(cancel) && cancel.phase() == ChangelogPairPB::CANCELLED &&
           !cancel.has_activation() && move.has_version() &&
           move.version() >= cancel.start_version() && move.has_source_path() &&
           move.source_path() == cancel.path_hash() && move.source_path() != 0 &&
           move.has_destination_path() &&
           move.destination_path() != 0 && move.destination_path() != -1 &&
           move.destination_path() != move.source_path() &&
           move.has_source_uid() && src.IsInitialized() && (src.hi() || src.lo()) &&
           move.has_destination_uid() && dst.IsInitialized() && (dst.hi() || dst.lo()) &&
           (src.hi() != dst.hi() || src.lo() != dst.lo()) &&
           uid.hi() == dst.hi() && uid.lo() == dst.lo();
}

// The predecessor of a cancellation may be a matching PREPARE, a
// completed earlier job, or no job at all (CANCEL arrived first).
inline bool valid_preparation(const ChangelogPreparationPB& record) {
    using Pair = ChangelogPairPB;
    const auto& uid = record.base_uid();
    if (!record.has_base_uid() || !uid.IsInitialized() || (uid.hi() == 0 && uid.lo() == 0) ||
        record.table_id() <= 0 || record.partition_id() <= 0 || !record.has_base_schema_hash()) {
        return false;
    }
    const Pair* previous = record.has_previous() ? &record.previous() : nullptr;
    bool moved = record.verified_move();
    if (record.has_initial_migration()) {
        const auto& first = record.pending_size() ? record.pending(0) : record.prepared();
        if (previous || moved || !moved_cancel(record.initial_migration(), first, uid) ||
            (record.pending_size() && record.prepared().path_hash() !=
                                              record.initial_migration().destination_path())) {
            return false;
        }
    }
    auto step = [&](const Pair& next) {
        if (next.has_activation() ||
            (next.phase() != Pair::PREPARED && next.phase() != Pair::CANCELLED) ||
            moved != (previous && previous->path_hash() != next.path_hash())) {
            return false;
        }
        if (previous && (previous->has_activation() ||
                         (previous->phase() == Pair::PREPARED && next.phase() != Pair::CANCELLED))) {
            return false;
        }
        auto expected = next.phase() == Pair::PREPARED ? Decision::PREPARE : Decision::CANCEL;
        auto result = decide(previous ? std::optional<Pair>(*previous) : std::nullopt, 0, next,
                             false, moved ? previous : nullptr);
        // A successor on the live disk must still pass decide() against the
        // exact cancelled predecessor and have strictly increasing IDs.
        moved = !previous && record.has_initial_migration();
        previous = &next;
        return result == expected;
    };
    for (const auto& pending : record.pending()) {
        if (!step(pending)) {
            return false;
        }
    }
    return step(record.prepared());
}

inline bool same_preparation(const ChangelogPairPB& a, const ChangelogPairPB& b) {
    return !a.has_activation() && !b.has_activation() && a.phase() == b.phase() && matches(a, b);
}

enum class PreparationState { INSTALL, PRESENT, SUPERSEDED, CONFLICT };

// Project only the pair onto the latest owner, never its versions or other
// mutable fields. A checkpoint, cancellation or publication may have won the
// race with a crash just before retirement of the separate receipt.
inline PreparationState resolve_preparation(const ChangelogPreparationPB& record,
                                             const TabletMetaPB& owner, uint64_t path) {
    using State = PreparationState;
    using Pair = ChangelogPairPB;
    const auto& p = record.prepared();
    if (!valid_preparation(record) || preparation_path(record) != path ||
        (record.has_initial_migration() &&
         (!owner.has_changelog_migration() ||
          owner.changelog_migration().SerializeAsString() !=
                  record.initial_migration().SerializeAsString())) ||
        !owner.has_tablet_uid() || !owner.tablet_uid().IsInitialized() ||
        owner.tablet_uid().hi() != record.base_uid().hi() ||
        owner.tablet_uid().lo() != record.base_uid().lo() || !owner.has_schema_hash() ||
        owner.schema_hash() != record.base_schema_hash() || owner.table_id() != record.table_id() ||
        owner.partition_id() != record.partition_id() || owner.tablet_id() != p.base_tablet_id() ||
        owner.replica_id() != p.base_replica_id() || owner.tablet_role() != TABLET_ROLE_DATA ||
        owner.in_restore_mode() || !owner.has_tablet_state() ||
        (owner.tablet_state() != PB_RUNNING && owner.tablet_state() != PB_SHUTDOWN)) {
        return State::CONFLICT;
    }
    const bool live = owner.tablet_state() == PB_RUNNING && owner.changelog_tablet_id() == 0;
    if (!owner.has_changelog_pair()) {
        return live && !record.has_previous() ? State::INSTALL : State::CONFLICT;
    }
    const auto& at = owner.changelog_pair();
    if (!valid(at) || at.base_tablet_id() != p.base_tablet_id() ||
        at.base_replica_id() != p.base_replica_id()) {
        return State::CONFLICT;
    }
    if (at.phase() == Pair::PUBLISHED) {
        return p.phase() == Pair::PREPARED && matches(at, p) &&
                               owner.changelog_tablet_id() == p.companion_tablet_id()
                       ? State::SUPERSEDED
                       : State::CONFLICT;
    }
    if (owner.changelog_tablet_id() != 0 || at.has_activation()) {
        return State::CONFLICT;
    }
    if (same_preparation(at, p)) {
        return State::PRESENT;
    }
    if (at.phase() == Pair::CANCELLED &&
        (matches(at, p) || (at.job_id() > p.job_id() && at.period_id() > p.period_id()))) {
        return State::SUPERSEDED;
    }
    if (live) {
        if (record.has_previous() && same_preparation(at, record.previous())) {
            return State::INSTALL;
        }
        for (const auto& pending : record.pending()) {
            if (same_preparation(at, pending)) {
                return State::INSTALL;
            }
        }
    }
    return State::CONFLICT;
}

// Only the transition owner may extend a receipt. A delayed checkpoint can
// publish the previous live pair during the Put. Retain each still possible
// predecessor, starting at the actual physical header, never a rowset copy.
inline std::optional<ChangelogPreparationPB> extend_preparation(
        const ChangelogPreparationPB& next, const TabletMetaPB& disk, uint64_t path,
        const std::optional<ChangelogPreparationPB>& prior) {
    using State = PreparationState;
    if (next.pending_size() != 0 || disk.tablet_state() != PB_RUNNING ||
        !valid_preparation(next) || preparation_path(next) != path) {
        return std::nullopt;
    }
    if (prior) {
        auto state = resolve_preparation(*prior, disk, path);
        if (state == State::CONFLICT) {
            return std::nullopt;
        }
        if (state == State::INSTALL) {
            if (same_preparation(prior->prepared(), next.prepared())) {
                const auto n = prior->pending_size();
                const auto& before = n ? prior->pending(n - 1) : prior->previous();
                if (next.has_previous() != (n > 0 || prior->has_previous()) ||
                    (next.has_previous() && !same_preparation(before, next.previous())) ||
                    next.table_id() != prior->table_id() ||
                    next.partition_id() != prior->partition_id() ||
                    next.base_schema_hash() != prior->base_schema_hash() ||
                    next.base_uid().hi() != prior->base_uid().hi() ||
                    next.base_uid().lo() != prior->base_uid().lo()) {
                    return std::nullopt;
                }
                return prior;
            }
            if (!next.has_previous() || !same_preparation(next.previous(), prior->prepared())) {
                return std::nullopt;
            }
            auto merged = next;
            merged.clear_previous();
            if (disk.has_changelog_pair()) {
                *merged.mutable_previous() = disk.changelog_pair();
            }
            bool copy = !disk.has_changelog_pair() ||
                        (prior->has_previous() &&
                         same_preparation(disk.changelog_pair(), prior->previous()));
            merged.set_verified_move(copy && prior->verified_move());
            if (prior->has_initial_migration()) {
                if (!disk.has_changelog_pair()) {
                    *merged.mutable_initial_migration() = prior->initial_migration();
                } else if (disk.changelog_pair().path_hash() != next.prepared().path_hash()) {
                    // The first cancellation was checkpointed during the Put.
                    merged.set_verified_move(true);
                }
            }
            for (const auto& pending : prior->pending()) {
                if (copy) {
                    *merged.add_pending() = pending;
                } else if (same_preparation(disk.changelog_pair(), pending)) {
                    copy = true;
                }
            }
            *merged.add_pending() = prior->prepared();
            if (!copy || resolve_preparation(merged, disk, path) != State::INSTALL) {
                return std::nullopt;
            }
            return merged;
        }
    }
    auto state = resolve_preparation(next, disk, path);
    if (state != State::INSTALL && state != State::PRESENT) {
        return std::nullopt;
    }
    return next;
}

} // namespace doris::changelog_pair

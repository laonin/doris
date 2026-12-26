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

#include "storage/tablet/changelog_pair.h"

#include <gtest/gtest.h>

namespace doris::changelog_pair {
namespace {
using Pair = ChangelogPairPB;
Pair request(Pair::Phase phase) {
    Pair p;
    p.set_job_id(10);
    p.set_period_id(12);
    p.set_base_tablet_id(20);
    p.set_base_replica_id(21);
    p.set_companion_tablet_id(30);
    p.set_companion_replica_id(31);
    p.set_schema_hash(42);
    p.set_start_version(40);
    p.set_path_hash(-70);
    p.set_phase(phase);
    return p;
}

TEST(ChangelogPairTest, FenceIncompletePersistedIdentity) {
    auto prepare = request(Pair::PREPARED);
    for (auto clear : {&Pair::clear_path_hash, &Pair::clear_schema_hash}) {
        auto publish = request(Pair::PUBLISHED);
        // A missing optional field decodes to zero, which can also be a real hash.
        prepare.set_path_hash(0);
        prepare.set_schema_hash(0);
        publish.set_path_hash(0);
        publish.set_schema_hash(0);
        auto damaged = prepare;
        (damaged.*clear)();
        EXPECT_EQ(Decision::REJECT, decide(damaged, 0, publish, true));
    }
    auto cancel = request(Pair::CANCELLED);
    cancel.clear_base_replica_id();
    prepare = request(Pair::PREPARED);
    prepare.set_job_id(20);
    prepare.set_period_id(22);
    prepare.set_companion_tablet_id(40);
    prepare.set_companion_replica_id(41);
    EXPECT_EQ(Decision::REJECT, decide(cancel, 0, prepare, false));
}

TEST(ChangelogPairTest, FenceReplicaReuseAndStalePeriods) {
    auto prepare = request(Pair::PREPARED);
    prepare.set_companion_replica_id(prepare.base_replica_id());
    EXPECT_EQ(Decision::REJECT, decide({}, 0, prepare, false));
    auto cancel = request(Pair::CANCELLED);
    prepare.set_companion_tablet_id(50);
    prepare.set_companion_replica_id(51);
    prepare.set_job_id(20);
    EXPECT_EQ(Decision::REJECT, decide(cancel, 0, prepare, false));
    prepare.set_period_id(22);
    prepare.set_job_id(9);
    EXPECT_EQ(Decision::REJECT, decide(cancel, 0, prepare, false));
    prepare.set_job_id(20);
    EXPECT_EQ(Decision::PREPARE, decide(cancel, 0, prepare, false));
    prepare.set_path_hash(-1);
    EXPECT_EQ(Decision::REJECT, decide({}, 0, prepare, false));
    prepare.set_path_hash(-70);
    prepare.set_companion_replica_id(cancel.companion_replica_id());
    EXPECT_EQ(Decision::REJECT, decide(cancel, 0, prepare, false));
}

TEST(ChangelogPairTest, NewJobOnMigratedReplicaRequiresTheVerifiedCancellation) {
    auto previous = request(Pair::CANCELLED);
    auto next = request(Pair::PREPARED);
    next.set_job_id(20);
    next.set_period_id(22);
    next.set_companion_tablet_id(50);
    next.set_companion_replica_id(51);
    next.set_path_hash(82);
    for (auto phase : {Pair::PREPARED, Pair::CANCELLED}) {
        next.set_phase(phase);
        const auto expected = phase == Pair::PREPARED ? Decision::PREPARE : Decision::CANCEL;
        EXPECT_EQ(Decision::REJECT, decide(previous, 0, next, false));
        EXPECT_EQ(expected, decide(previous, 0, next, false, &previous));
        EXPECT_EQ(Decision::REJECT, decide(previous, 30, next, false, &previous));
        EXPECT_EQ(Decision::REJECT, decide(previous, 0, next, true, &previous));
        EXPECT_EQ(Decision::REJECT, decide({}, 0, next, false, &previous));
        auto invalid = previous;
        invalid.set_phase(Pair::PREPARED);
        EXPECT_EQ(Decision::REJECT, decide(previous, 0, next, false, &invalid));
        invalid = previous;
        invalid.set_path_hash(82);
        EXPECT_EQ(Decision::REJECT, decide(previous, 0, next, false, &invalid));
        invalid = previous;
        invalid.mutable_activation();
        EXPECT_EQ(Decision::REJECT, decide(previous, 0, next, false, &invalid));
        EXPECT_EQ(Decision::REJECT, decide(invalid, 0, next, false, &previous));
        auto reuse = next;
        reuse.set_period_id(previous.period_id());
        EXPECT_EQ(Decision::REJECT, decide(previous, 0, reuse, false, &previous));
        reuse = next;
        reuse.set_companion_tablet_id(previous.companion_tablet_id());
        EXPECT_EQ(Decision::REJECT, decide(previous, 0, reuse, false, &previous));
    }
}

TEST(ChangelogPairTest, RetryAcrossMetaReload) {
    auto prepare = request(Pair::PREPARED);
    auto publish = request(Pair::PUBLISHED);
    EXPECT_EQ(Decision::PREPARE, decide({}, 0, prepare, false));
    TabletMetaPB disk;
    *disk.mutable_changelog_pair() = prepare;
    TabletMetaPB restored;
    ASSERT_TRUE(restored.ParseFromString(disk.SerializeAsString()));
    auto old = restored.changelog_pair();
    EXPECT_EQ(0, restored.changelog_tablet_id());
    EXPECT_EQ(Decision::PREPARE, decide(old, 0, prepare, false));
    EXPECT_EQ(Decision::REPLAY, decide(old, 0, prepare, true));
    EXPECT_EQ(Decision::REJECT, decide(old, 0, publish, false));
    EXPECT_EQ(Decision::PUBLISH, decide(old, 0, publish, true));
    EXPECT_EQ(Decision::REPLAY, decide(publish, 30, publish, true));
    EXPECT_EQ(Decision::REJECT, decide(publish, 30, publish, false));
    EXPECT_EQ(Decision::REJECT, decide(publish, 30, request(Pair::CANCELLED), true));
}

TEST(ChangelogPairTest, CancelBeforePrepareAndAfterLostReply) {
    auto cancel = request(Pair::CANCELLED);
    auto prepare = request(Pair::PREPARED);
    EXPECT_EQ(Decision::CANCEL, decide({}, 0, cancel, false));
    EXPECT_EQ(Decision::CANCEL, decide(prepare, 0, cancel, true));
    EXPECT_EQ(Decision::REPLAY, decide(cancel, 0, cancel, true));
    EXPECT_EQ(Decision::REPLAY, decide(cancel, 0, cancel, false));
    EXPECT_EQ(Decision::REJECT, decide(cancel, 0, prepare, false));
    auto next = prepare;
    next.set_job_id(15);
    next.set_period_id(16);
    EXPECT_EQ(Decision::REJECT, decide(cancel, 0, next, false));
    next.set_companion_tablet_id(32);
    next.set_companion_replica_id(33);
    EXPECT_EQ(Decision::PREPARE, decide(cancel, 0, next, false));
    EXPECT_EQ(Decision::REJECT, decide(next, 0, cancel, false));
    EXPECT_EQ(Decision::REJECT, decide(next, 0, prepare, true));
}

TEST(ChangelogPairTest, RejectUnownedAndConflictingCompanions) {
    auto old = request(Pair::PREPARED);
    EXPECT_EQ(Decision::REJECT, decide({}, 30, old, true));
    EXPECT_EQ(Decision::REJECT, decide({}, 0, old, true));
    EXPECT_EQ(Decision::REJECT, decide({}, 0, request(Pair::PUBLISHED), false));
    EXPECT_EQ(Decision::REJECT, decide({}, 0, request(Pair::UNKNOWN), false));
    for (auto change :
         {&Pair::set_base_replica_id, &Pair::set_base_tablet_id, &Pair::set_companion_replica_id,
          &Pair::set_companion_tablet_id, &Pair::set_start_version, &Pair::set_job_id,
          &Pair::set_period_id, &Pair::set_path_hash}) {
        auto p = request(Pair::PUBLISHED);
        (p.*change)(99);
        EXPECT_EQ(Decision::REJECT, decide(old, 0, p, true));
    }
    auto p = request(Pair::PUBLISHED);
    p.set_schema_hash(43);
    EXPECT_EQ(Decision::REJECT, decide(old, 0, p, true));
    EXPECT_EQ(Decision::REJECT, decide(old, 97, request(Pair::PUBLISHED), true));
}
ChangelogPreparationPB preparation() {
    ChangelogPreparationPB record;
    record.mutable_base_uid()->set_hi(66);
    record.mutable_base_uid()->set_lo(67);
    record.set_table_id(12);
    record.set_partition_id(13);
    record.set_base_schema_hash(0);
    *record.mutable_prepared() = request(Pair::PREPARED);
    return record;
}

TabletMetaPB base_owner(const ChangelogPreparationPB& record) {
    TabletMetaPB owner;
    *owner.mutable_tablet_uid() = record.base_uid();
    owner.set_table_id(record.table_id());
    owner.set_partition_id(record.partition_id());
    owner.set_tablet_id(record.prepared().base_tablet_id());
    owner.set_replica_id(record.prepared().base_replica_id());
    owner.set_schema_hash(record.base_schema_hash());
    owner.set_tablet_state(PB_RUNNING);
    owner.set_tablet_role(TABLET_ROLE_DATA);
    return owner;
}

TEST(ChangelogPairTest, PreparationReplayRetainsConcurrentCheckpoint) {
    auto record = preparation();
    auto owner = base_owner(record);
    const auto path = static_cast<uint64_t>(record.prepared().path_hash());
    const auto bytes = record.SerializeAsString();
    owner.set_cumulative_layer_point(43);
    auto* row = owner.add_rs_metas();
    row->set_start_version(41);
    row->set_end_version(41);
    row->set_rowset_id(21);
    auto original = owner.SerializeAsString();
    ChangelogPreparationPB saved;
    ASSERT_TRUE(saved.ParseFromString(bytes));
    EXPECT_EQ(PreparationState::INSTALL, resolve_preparation(saved, owner, path));
    *owner.mutable_changelog_pair() = saved.prepared();
    EXPECT_EQ(PreparationState::PRESENT, resolve_preparation(saved, owner, path));
    owner.clear_changelog_pair();
    EXPECT_EQ(original, owner.SerializeAsString());
}

TEST(ChangelogPairTest, PreparationFailsClosedForDifferentOrIncompleteOwner) {
    auto record = preparation();
    auto owner = base_owner(record);
    const auto path = static_cast<uint64_t>(record.prepared().path_hash());
    auto reject = [&](auto change) {
        auto other = owner;
        change(other);
        EXPECT_EQ(PreparationState::CONFLICT, resolve_preparation(record, other, path));
    };
    reject([](auto& o) { o.clear_schema_hash(); });
    reject([](auto& o) { o.set_schema_hash(1); });
    reject([](auto& o) { o.set_table_id(22); });
    reject([](auto& o) { o.set_partition_id(21); });
    reject([](auto& o) { o.set_tablet_id(9); });
    reject([](auto& o) { o.set_replica_id(41); });
    reject([](auto& o) { o.mutable_tablet_uid()->set_hi(100); });
    reject([](auto& o) { o.set_tablet_role(TABLET_ROLE_CHANGELOG); });
    reject([](auto& o) { o.set_in_restore_mode(true); });
    reject([](auto& o) { o.set_changelog_tablet_id(30); });
    reject([](auto& o) { o.set_tablet_state(PB_SHUTDOWN); });
    EXPECT_EQ(PreparationState::CONFLICT, resolve_preparation(record, owner, path + 1));
    record.clear_base_schema_hash();
    EXPECT_FALSE(valid_preparation(record));
    record = preparation();
    record.mutable_prepared()->mutable_activation();
    EXPECT_FALSE(valid_preparation(record));
    record = preparation();
    record.mutable_base_uid()->clear_hi();
    EXPECT_FALSE(valid_preparation(record));
}

TEST(ChangelogPairTest, PreparationDoesNotUndoCancellationOrPublication) {
    auto record = preparation();
    auto owner = base_owner(record);
    const auto path = static_cast<uint64_t>(record.prepared().path_hash());
    auto* at = owner.mutable_changelog_pair();
    *at = request(Pair::CANCELLED);
    EXPECT_EQ(PreparationState::SUPERSEDED, resolve_preparation(record, owner, path));
    at->set_job_id(11);
    EXPECT_EQ(PreparationState::CONFLICT, resolve_preparation(record, owner, path));
    at->set_period_id(13);
    EXPECT_EQ(PreparationState::SUPERSEDED, resolve_preparation(record, owner, path));
    *at = request(Pair::PUBLISHED);
    EXPECT_EQ(PreparationState::CONFLICT, resolve_preparation(record, owner, path));
    owner.set_changelog_tablet_id(30);
    EXPECT_EQ(PreparationState::SUPERSEDED, resolve_preparation(record, owner, path));
    at->set_companion_replica_id(32);
    EXPECT_EQ(PreparationState::CONFLICT, resolve_preparation(record, owner, path));
}

TEST(ChangelogPairTest, PreparationRequiresExactSweptPredecessor) {
    auto record = preparation();
    auto owner = base_owner(record);
    const auto path = static_cast<uint64_t>(record.prepared().path_hash());
    auto* old = record.mutable_previous();
    *old = request(Pair::CANCELLED);
    old->set_job_id(8);
    old->set_period_id(9);
    old->set_companion_tablet_id(50);
    old->set_companion_replica_id(51);
    EXPECT_EQ(PreparationState::CONFLICT, resolve_preparation(record, owner, path));
    *owner.mutable_changelog_pair() = *old;
    EXPECT_EQ(PreparationState::INSTALL, resolve_preparation(record, owner, path));
    old->set_path_hash(711);
    *owner.mutable_changelog_pair() = *old;
    EXPECT_EQ(PreparationState::CONFLICT, resolve_preparation(record, owner, path));
    record.set_verified_move(true);
    EXPECT_EQ(PreparationState::INSTALL, resolve_preparation(record, owner, path));
    owner.mutable_changelog_pair()->set_start_version(39);
    EXPECT_EQ(PreparationState::CONFLICT, resolve_preparation(record, owner, path));
    old->set_companion_tablet_id(30);
    EXPECT_FALSE(valid_preparation(record));
}

TEST(ChangelogPairTest, CancelRequiresTheExactPreparedOwnerOrAnEarlyFence) {
    auto record = preparation();
    auto owner = base_owner(record);
    auto path = static_cast<uint64_t>(record.prepared().path_hash());
    auto cancel = record;
    cancel.mutable_prepared()->set_phase(Pair::CANCELLED);
    auto early = extend_preparation(cancel, owner, path, std::nullopt);
    ASSERT_TRUE(early);
    EXPECT_FALSE(extend_preparation(record, owner, path, early));
    EXPECT_FALSE(extend_preparation(cancel, owner, path, record));
    *cancel.mutable_previous() = record.prepared();
    EXPECT_FALSE(extend_preparation(cancel, owner, path, std::nullopt));
    auto synced = extend_preparation(cancel, owner, path, record);
    ASSERT_TRUE(synced);
    ASSERT_EQ(1, synced->pending_size());
    EXPECT_EQ(PreparationState::INSTALL, resolve_preparation(*synced, owner, path));
    *owner.mutable_changelog_pair() = record.prepared();
    EXPECT_EQ(PreparationState::CONFLICT, resolve_preparation(*early, owner, path));
    EXPECT_EQ(PreparationState::INSTALL, resolve_preparation(*synced, owner, path));
    *owner.mutable_changelog_pair() = cancel.prepared();
    EXPECT_EQ(PreparationState::PRESENT, resolve_preparation(*synced, owner, path));
    *owner.mutable_changelog_pair() = request(Pair::PUBLISHED);
    owner.set_changelog_tablet_id(30);
    EXPECT_EQ(PreparationState::CONFLICT, resolve_preparation(*synced, owner, path));
    EXPECT_FALSE(extend_preparation(cancel, owner, path, record));
}

TEST(ChangelogPairTest, ReplayMultipleCancellationsFromEveryCheckpoint) {
    auto record = preparation();
    auto owner = base_owner(record);
    const auto path = static_cast<uint64_t>(record.prepared().path_hash());
    std::optional<ChangelogPreparationPB> stored;
    for (int i = 0; i < 4; ++i) {
        if (stored) {
            *record.mutable_previous() = stored->prepared();
        }
        auto* pair = record.mutable_prepared();
        pair->set_phase(i % 2 ? Pair::CANCELLED : Pair::PREPARED);
        pair->set_job_id(10 + i / 2);
        pair->set_period_id(12 + i / 2);
        pair->set_companion_tablet_id(30 + 2 * (i / 2));
        pair->set_companion_replica_id(31 + 2 * (i / 2));
        auto saved = extend_preparation(record, owner, path, stored);
        ASSERT_TRUE(saved);
        ASSERT_EQ(i, saved->pending_size());
        stored = saved;
        auto repeated = extend_preparation(record, owner, path, stored);
        ASSERT_TRUE(repeated);
        EXPECT_EQ(stored->SerializeAsString(), repeated->SerializeAsString());
    }
    ChangelogPreparationPB restored;
    ASSERT_TRUE(restored.ParseFromString(stored->SerializeAsString()));
    EXPECT_EQ(PreparationState::INSTALL, resolve_preparation(restored, owner, path));
    for (const auto& checkpoint : restored.pending()) {
        *owner.mutable_changelog_pair() = checkpoint;
        EXPECT_EQ(PreparationState::INSTALL, resolve_preparation(restored, owner, path));
        owner.mutable_changelog_pair()->set_schema_hash(1);
        EXPECT_EQ(PreparationState::CONFLICT, resolve_preparation(restored, owner, path));
    }
    auto next = preparation();
    *next.mutable_previous() = restored.prepared();
    next.mutable_prepared()->set_job_id(16);
    next.mutable_prepared()->set_period_id(18);
    next.mutable_prepared()->set_companion_tablet_id(34);
    next.mutable_prepared()->set_companion_replica_id(35);
    for (int i = 0; i <= 3; ++i) {
        *owner.mutable_changelog_pair() = i == 3 ? restored.prepared() : restored.pending(i);
        auto trimmed = extend_preparation(next, owner, path, restored);
        ASSERT_TRUE(trimmed);
        EXPECT_EQ(3 - i, trimmed->pending_size());
        EXPECT_TRUE(same_preparation(trimmed->previous(), owner.changelog_pair()));
        EXPECT_EQ(PreparationState::INSTALL, resolve_preparation(*trimmed, owner, path));
    }
}

TEST(ChangelogPairTest, CancelRejectsBrokenChainAndForeignOwner) {
    auto record = preparation();
    auto owner = base_owner(record);
    const auto path = static_cast<uint64_t>(record.prepared().path_hash());
    auto cancel = record;
    *cancel.mutable_previous() = record.prepared();
    cancel.mutable_prepared()->set_phase(Pair::CANCELLED);
    auto saved = extend_preparation(cancel, owner, path, record);
    ASSERT_TRUE(saved);
    for (auto change : {&Pair::set_base_replica_id, &Pair::set_job_id, &Pair::set_start_version,
                        &Pair::set_companion_replica_id, &Pair::set_path_hash}) {
        auto bad = *saved;
        (bad.mutable_pending(0)->*change)(999);
        EXPECT_FALSE(valid_preparation(bad));
    }
    auto foreign = cancel;
    foreign.mutable_base_uid()->set_lo(1);
    EXPECT_FALSE(extend_preparation(foreign, owner, path, saved));
    EXPECT_FALSE(extend_preparation(foreign, owner, path, record));
    auto bad = *saved;
    bad.mutable_pending(0)->mutable_activation();
    EXPECT_FALSE(valid_preparation(bad));
    bad = *saved;
    bad.mutable_pending(0)->set_phase(Pair::CANCELLED);
    EXPECT_FALSE(valid_preparation(bad));
    bad = *saved;
    bad.mutable_prepared()->set_phase(Pair::PUBLISHED);
    EXPECT_FALSE(valid_preparation(bad));
}

TEST(ChangelogPairTest, CancelPreservesVerifiedMoveUntilCheckpoint) {
    auto next = preparation();
    auto owner = base_owner(next);
    auto path = static_cast<uint64_t>(next.prepared().path_hash());
    auto* origin = next.mutable_previous();
    *origin = request(Pair::CANCELLED);
    origin->set_job_id(8);
    origin->set_period_id(9);
    origin->set_companion_tablet_id(50);
    origin->set_companion_replica_id(51);
    origin->set_path_hash(711);
    *owner.mutable_changelog_pair() = *origin;
    next.set_verified_move(true);
    auto cancel = preparation();
    *cancel.mutable_previous() = next.prepared();
    cancel.mutable_prepared()->set_phase(Pair::CANCELLED);
    auto saved = extend_preparation(cancel, owner, path, next);
    ASSERT_TRUE(saved);
    EXPECT_TRUE(saved->verified_move());
    EXPECT_EQ(PreparationState::INSTALL, resolve_preparation(*saved, owner, path));
    saved->set_verified_move(false);
    EXPECT_FALSE(valid_preparation(*saved));
    *owner.mutable_changelog_pair() = next.prepared();
    auto trimmed = extend_preparation(cancel, owner, path, next);
    ASSERT_TRUE(trimmed);
    EXPECT_FALSE(trimmed->verified_move());
    EXPECT_EQ(0, trimmed->pending_size());
}

} // namespace
} // namespace doris::changelog_pair

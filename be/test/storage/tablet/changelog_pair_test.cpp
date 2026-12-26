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
} // namespace
} // namespace doris::changelog_pair

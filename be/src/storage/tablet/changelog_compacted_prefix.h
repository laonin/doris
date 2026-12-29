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
#include <iterator>
#include <map>
#include <string_view>
#include <unordered_map>

namespace doris::changelog_pair {

// A base compaction saves the merged header before the next checkpoint
// removes individual rowset keys. A key can describe retired input only if
// the same header proves both its identity and its replacement. The header
// must remain immutable for the lifetime of this index.
class CompactedPrefix {
public:
    explicit CompactedPrefix(const TabletMetaPB& owner) : _owner(owner) {
        const auto& pair = owner.changelog_pair();
        if (owner.stale_rs_metas().empty() || pair.phase() != ChangelogPairPB::PREPARED ||
            !pair.has_start_version() || pair.base_tablet_id() != owner.tablet_id() ||
            pair.base_replica_id() != owner.replica_id() || owner.changelog_tablet_id() != 0) {
            return;
        }
        for (const auto& old : owner.stale_rs_metas()) {
            if (!old.rowset_id_v2().empty()) {
                auto [it, unique] = _stale.emplace(old.rowset_id_v2(), &old);
                if (!unique) {
                    it->second = nullptr;
                }
            }
        }
        for (const auto& current : owner.rs_metas()) {
            _stale.erase(current.rowset_id_v2());
            if (eligible(current) && current.start_version() < current.end_version()) {
                _merged.emplace(current.start_version(), current.end_version());
            }
        }
    }

    bool retired(const RowsetMetaPB& row) const {
        auto match = _stale.find(row.rowset_id_v2());
        if (match == _stale.end() || !match->second || !eligible(row)) {
            return false;
        }
        auto next = _merged.upper_bound(row.start_version());
        if (next == _merged.begin()) {
            return false;
        }
        const auto& [first, last] = *std::prev(next);
        return last >= row.end_version() &&
               (first < row.start_version() || last > row.end_version()) &&
               match->second->SerializeAsString() == row.SerializeAsString();
    }

private:
    bool eligible(const RowsetMetaPB& row) const {
        return row.has_rowset_state() && row.rowset_state() == VISIBLE && !row.is_recycled() &&
               !row.has_staged_event() && !row.has_changelog_group() && !row.rowset_id_v2().empty() &&
               row.has_start_version() && row.has_end_version() && row.start_version() >= 0 &&
               row.end_version() >= row.start_version() &&
               row.end_version() <= _owner.changelog_pair().start_version() &&
               row.has_tablet_id() && row.tablet_id() == _owner.tablet_id() &&
               row.has_partition_id() && row.partition_id() == _owner.partition_id() &&
               row.has_tablet_uid() && _owner.has_tablet_uid() &&
               row.tablet_uid().hi() == _owner.tablet_uid().hi() &&
               row.tablet_uid().lo() == _owner.tablet_uid().lo();
    }

    const TabletMetaPB& _owner;
    std::unordered_map<std::string_view, const RowsetMetaPB*> _stale;
    std::map<int64_t, int64_t> _merged;
};

} // namespace doris::changelog_pair

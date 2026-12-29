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

#include <rocksdb/iterator.h>

#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "common/status.h"
#include "storage/tablet/recording_range.h"

namespace rocksdb {
class ColumnFamilyHandle;
class DB;
class WriteBatch;
} // namespace rocksdb

namespace doris {

enum class ColumnFamilyIndex;

namespace meta_snapshot {
struct OptionalEntry;
} // namespace meta_snapshot

class ChangelogPairPB;
class RowsetMetaPB;

namespace changelog_pair {
struct FirstHandoff;
struct InstalledAppend;
struct InstalledLookup;
} // namespace changelog_pair

class OlapMeta final {
public:
    struct BatchEntry {
        const std::string& key;
        const std::string& value;

        BatchEntry(const std::string& key_arg, const std::string& value_arg)
                : key(key_arg), value(value_arg) {}
    };

    OlapMeta(const std::string& root_path);
    ~OlapMeta();

    Status init();

    Status get(ColumnFamilyIndex column_family_index, const std::string& key, std::string* value);

    Status get_snapshot(ColumnFamilyIndex column_family_index, const std::vector<std::string>& keys,
                        const std::string& absent_key, std::vector<std::string>* values,
                        bool allow_checkpointed_rowset = false,
                        meta_snapshot::OptionalEntry* extra = nullptr,
                        meta_snapshot::OptionalEntry* preparation = nullptr);

    Status route_recording_snapshot(const ChangelogPairPB& owner,
                                    const changelog_pair::RecordingBound& bound,
                                    const std::vector<RowsetMetaPB>& captured,
                                    std::vector<changelog_pair::RecordingRoute>* routes);

    Status read_installed_event(const changelog_pair::InstalledLookup& lookup,
                                RowsetMetaPB* result);

    Status append_installed_event(const changelog_pair::InstalledAppend& entry,
                                  const changelog_pair::FirstHandoff* first = nullptr);

    bool key_may_exist(ColumnFamilyIndex column_family_index, const std::string& key,
                       std::string* value);

    Status put(ColumnFamilyIndex column_family_index, const std::string& key,
               const std::string& value);
    Status put(ColumnFamilyIndex column_family_index, const std::string& key,
               const std::string& value, bool force_sync);
    Status put(ColumnFamilyIndex column_family_index, const std::vector<BatchEntry>& entries);
    Status put(rocksdb::WriteBatch* batch);

    Status remove(ColumnFamilyIndex column_family_index, const std::string& key);
    Status remove(ColumnFamilyIndex column_family_index, const std::vector<std::string>& keys);

    Status iterate(ColumnFamilyIndex column_family_index, std::string_view prefix,
                   std::function<bool(std::string_view, std::string_view)> const& func);

    Status iterate(ColumnFamilyIndex column_family_index, std::string_view seek_key,
                   std::string_view prefix,
                   std::function<bool(std::string_view, std::string_view)> const& func);

    [[nodiscard]] std::string get_root_path() const { return _root_path; }

    rocksdb::ColumnFamilyHandle* get_handle(ColumnFamilyIndex column_family_index) {
        return _handles[static_cast<size_t>(column_family_index)].get();
    }

private:
    // Background handoffs only. No foreground publish waits for this lock.
    std::mutex _installed_append_lock;
    std::string _root_path;
    // keep order of _db && _handles, we need destroy _handles before _db
    std::unique_ptr<rocksdb::DB, std::function<void(rocksdb::DB*)>> _db;
    std::vector<std::unique_ptr<rocksdb::ColumnFamilyHandle>> _handles;
};

} // namespace doris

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

#include <rocksdb/db.h>
#include <rocksdb/write_batch.h>

#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace doris::meta_snapshot {

// Read an optional, independently persisted record at the same sequence as the
// required keys. A stored empty value is distinct from a missing key.
struct OptionalEntry {
    std::string key;
    std::optional<std::string> value;
};

// One MultiGet sees a single sequence number across keys, including under concurrent writes.
// Do not expose arbitrary values for missing keys or retain an earlier successful observation.
inline rocksdb::Status read(rocksdb::DB& db, rocksdb::ColumnFamilyHandle* family,
                            const std::vector<std::string>& keys, const std::string& absent_key,
                            std::vector<std::string>* values,
                            bool allow_checkpointed_rowset = false,
                            OptionalEntry* extra = nullptr) {
    values->clear();
    if (extra) {
        extra->value.reset();
        if (extra->key.empty()) {
            return rocksdb::Status::InvalidArgument("Empty optional metadata key");
        }
    }
    if (!family || keys.empty() || absent_key.empty()) {
        return rocksdb::Status::InvalidArgument("Missing metadata family or keys");
    }
    std::vector<rocksdb::Slice> slices(keys.begin(), keys.end());
    if (extra) {
        slices.emplace_back(extra->key);
    }
    slices.emplace_back(absent_key);
    std::vector<rocksdb::ColumnFamilyHandle*> families(slices.size(), family);
    std::vector<std::string> result;
    const auto statuses = db.MultiGet(rocksdb::ReadOptions(), families, slices, &result);
    if (statuses.size() != slices.size() || result.size() != slices.size()) {
        return rocksdb::Status::Corruption("Incomplete metadata snapshot");
    }
    // A tablet checkpoint may remove only the standalone rowset key. Never
    // relax either header or the partial-update veto. A stored empty value
    // still counts as present and must be decoded by the caller.
    const bool checkpointed = allow_checkpointed_rowset && keys.size() == 3 &&
                              statuses[2].IsNotFound();
    const size_t count = keys.size() - (checkpointed ? 1 : 0);
    for (size_t i = 0; i < count; ++i) {
        if (!statuses[i].ok()) {
            return statuses[i];
        }
    }
    if (statuses.back().ok()) {
        return rocksdb::Status::Aborted("Conflicting metadata entry");
    }
    if (!statuses.back().IsNotFound()) {
        return statuses.back();
    }
    if (extra) {
        const auto& status = statuses[keys.size()];
        if (status.ok()) {
            extra->value = std::move(result[keys.size()]);
        } else if (!status.IsNotFound()) {
            return status;
        }
    }
    result.resize(count);
    values->swap(result);
    return rocksdb::Status::OK();
}

// Caller serializes with companion publication and checkpointing. This is not
// a compare-and-swap. Never hold a source write lock during the sync. The base
// can already be checkpointed and is not rewritten or put back into rst_.
struct InstalledAppend {
    std::string decision_key;
    std::string decision;
    std::string slot_key;
    std::string receipt;
    std::string child_key;
    std::string previous;
    std::string next;
};

inline rocksdb::Status sync_installed(rocksdb::DB& db, rocksdb::ColumnFamilyHandle* family,
                                      const InstalledAppend& entry) {
    if (!family || entry.decision_key.empty() || entry.decision.empty() || entry.slot_key.empty() ||
        entry.receipt.empty() || entry.child_key.empty() || entry.previous.empty() ||
        entry.next.empty() || entry.child_key == entry.slot_key ||
        entry.decision_key == entry.slot_key || entry.decision_key == entry.child_key) {
        return rocksdb::Status::InvalidArgument("Incomplete installed changelog append");
    }
    const std::vector<rocksdb::Slice> keys {entry.decision_key, entry.child_key, entry.slot_key};
    std::vector<rocksdb::ColumnFamilyHandle*> families(keys.size(), family);
    std::vector<std::string> values;
    const auto status = db.MultiGet(rocksdb::ReadOptions(), families, keys, &values);
    if (status.size() != keys.size() || values.size() != keys.size()) {
        return rocksdb::Status::Corruption("Incomplete installed changelog snapshot");
    }
    for (size_t i = 0; i < keys.size(); ++i) {
        if (!status[i].ok() && !(i == 2 && status[i].IsNotFound())) {
            return status[i];
        }
    }
    if (values[0] != entry.decision) {
        return rocksdb::Status::Aborted("Installed changelog decision changed");
    }
    if (status[2].ok()) {
        // An acknowledgement may have been lost. A detached marker alone
        // cannot prove the child. Re-read a newer header before retrying.
        if (values[2] == entry.receipt && values[1] == entry.next) {
            return rocksdb::Status::OK();
        }
        return rocksdb::Status::Aborted("Conflicting installed changelog receipt");
    }
    if (values[1] != entry.previous || entry.previous == entry.next) {
        return rocksdb::Status::Aborted("Installed changelog destination changed");
    }
    rocksdb::WriteBatch batch;
    auto add = batch.Put(family, entry.child_key, entry.next);
    if (add.ok()) {
        add = batch.Put(family, entry.slot_key, entry.receipt);
    }
    if (!add.ok()) {
        return add;
    }
    rocksdb::WriteOptions options;
    options.sync = true;
    return db.Write(options, &batch);
}

} // namespace doris::meta_snapshot

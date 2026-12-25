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

#include <string>
#include <vector>

namespace doris::meta_snapshot {

// One MultiGet sees a single sequence number across keys, including under concurrent writes.
// Do not expose arbitrary values for missing keys or retain an earlier successful observation.
inline rocksdb::Status read(rocksdb::DB& db, rocksdb::ColumnFamilyHandle* family,
                            const std::vector<std::string>& keys, const std::string& absent_key,
                            std::vector<std::string>* values) {
    values->clear();
    if (!family || keys.empty() || absent_key.empty()) {
        return rocksdb::Status::InvalidArgument("Missing metadata family or keys");
    }
    std::vector<rocksdb::Slice> slices(keys.begin(), keys.end());
    slices.emplace_back(absent_key);
    std::vector<rocksdb::ColumnFamilyHandle*> families(slices.size(), family);
    std::vector<std::string> result;
    const auto statuses = db.MultiGet(rocksdb::ReadOptions(), families, slices, &result);
    if (statuses.size() != slices.size() || result.size() != slices.size()) {
        return rocksdb::Status::Corruption("Incomplete metadata snapshot");
    }
    for (size_t i = 0; i < keys.size(); ++i) {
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
    result.pop_back();
    values->swap(result);
    return rocksdb::Status::OK();
}
} // namespace doris::meta_snapshot

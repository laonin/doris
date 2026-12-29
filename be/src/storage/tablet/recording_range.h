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

#include <cstddef>
#include <cstdint>
#include <optional>
#include <vector>

namespace doris::changelog_pair {

enum class RecordingRoute { BASELINE, STAGED, EXCLUDED, NATIVE };

struct RecordingBound {
    int64_t backend;
    int64_t period;
    int64_t start_tso;
    int64_t exclusive;
    int64_t version;
};

// Routes are in capture order, which need not be version order. Keep the
// indices of the original readers, including empty bootstrap rowsets.
struct RecordingGroups {
    std::vector<size_t> prefix;
    std::vector<size_t> native;

    static std::optional<RecordingGroups> split(const std::vector<RecordingRoute>& routes,
                                                 size_t count) {
        if (routes.size() != count) {
            return std::nullopt;
        }
        RecordingGroups groups;
        bool baseline = false;
        for (size_t i = 0; i < count; ++i) {
            switch (routes[i]) {
            case RecordingRoute::BASELINE:
                baseline = true;
                [[fallthrough]];
            case RecordingRoute::STAGED:
                groups.prefix.push_back(i);
                break;
            case RecordingRoute::NATIVE:
                groups.native.push_back(i);
                break;
            case RecordingRoute::EXCLUDED:
                break;
            default:
                return std::nullopt;
            }
        }
        if (!baseline) {
            return std::nullopt;
        }
        return groups;
    }
};

} // namespace doris::changelog_pair

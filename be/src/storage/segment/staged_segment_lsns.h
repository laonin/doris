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

#include <crc32c/crc32c.h>
#include <gen_cpp/segment_v2.pb.h>

#include <algorithm>
#include <bit>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace doris::segment_v2 {

// A single direct full-row flush preserves physical order. Keep its LSNs outside the
// protobuf and footer cache, immediately before the footer in the same appendv.
// Base reads never interpret this optional entry. Rewritten/renumbered segments
// without an exact binding cannot be used for online activation.
struct StagedSegmentLsns {
    int64_t job = 0;
    int64_t tablet = 0;
    int64_t txn = 0;
    std::string rowset;
    uint32_t segment = 0;
    std::shared_ptr<const std::vector<int64_t>> ids;

    static constexpr char KEY[] = "doris.staged_lsn.v1";
    // Bound allocations from untrusted on-disk lengths. Oversize batches fall
    // back to ordinary base writes and are ineligible for the switch.
    static constexpr uint32_t MAX_ROWS = 16U * 1024 * 1024;

    bool eligible(uint32_t rows) const {
        return std::endian::native == std::endian::little && job > 0 && tablet > 0 && txn > 0 &&
               !rowset.empty() && rowset.size() <= 64 && rows > 0 && rows <= MAX_ROWS;
    }

    std::string binding(uint32_t rows) const {
        std::string value;
        for (int64_t id : {job, tablet, txn}) {
            value.append(reinterpret_cast<const char*>(&id), sizeof(id));
        }
        value.append(reinterpret_cast<const char*>(&segment), sizeof(segment));
        value.append(reinterpret_cast<const char*>(&rows), sizeof(rows));
        value.append(rowset);
        return value;
    }

    std::string_view attach(SegmentFooterPB* footer, uint64_t offset) const {
        const auto rows = footer->num_rows();
        if (!ids || !eligible(rows) || ids->size() != rows) {
            return {};
        }
        for (const auto& item : footer->file_meta_datas()) {
            if (item.key() == KEY) {
                return {};
            }
        }
        std::string_view bytes(reinterpret_cast<const char*>(ids->data()), rows * sizeof(int64_t));
        auto value = binding(rows);
        value.append(reinterpret_cast<const char*>(&offset), sizeof(offset));
        const uint32_t crc = crc32c::Crc32c(bytes.data(), bytes.size());
        value.append(reinterpret_cast<const char*>(&crc), sizeof(crc));
        auto* item = footer->add_file_meta_datas();
        item->set_key(KEY);
        item->set_value(std::move(value));
        return bytes;
    }

    // Only the background reader pays for I/O and uniqueness checks. The caller
    // must additionally check disjointness across all segments of the same load.
    template <typename Read>
    std::shared_ptr<const std::vector<int64_t>> restore(const SegmentFooterPB& footer,
                                                       uint64_t file_size, Read read) const {
        const auto rows = footer.num_rows();
        if (!eligible(rows)) {
            return {};
        }
        const std::string* value = nullptr;
        for (const auto& item : footer.file_meta_datas()) {
            if (item.key() == KEY) {
                if (value) {
                    return {};
                }
                value = &item.value();
            }
        }
        const auto prefix = binding(rows);
        uint64_t offset;
        uint32_t crc;
        if (!value || value->size() != prefix.size() + sizeof(offset) + sizeof(crc) ||
            !value->starts_with(prefix)) {
            return {};
        }
        std::memcpy(&offset, value->data() + prefix.size(), sizeof(offset));
        std::memcpy(&crc, value->data() + prefix.size() + sizeof(offset), sizeof(crc));
        const uint64_t size = rows * sizeof(int64_t);
        if (offset > file_size || file_size - offset < size + 12) {
            return {};
        }
        auto result = std::make_shared<std::vector<int64_t>>(rows);
        auto* bytes = reinterpret_cast<char*>(result->data());
        if (!read(offset, bytes, size) || crc32c::Crc32c(bytes, size) != crc) {
            return {};
        }
        auto sorted = *result;
        std::sort(sorted.begin(), sorted.end());
        if (sorted.front() <= 0 || std::adjacent_find(sorted.begin(), sorted.end()) != sorted.end()) {
            return {};
        }
        return result;
    }
};

} // namespace doris::segment_v2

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

#include <algorithm>
#include <cstdint>
#include <limits>
#include <mutex>
#include <vector>

namespace doris {

// One sink-side pool per table. Only the current preparation job can consume
// these IDs. A miss invalidates staging for this batch, never the base load.
class StagedChangelogLsns {
public:
    struct Request {
        int64_t job = 0;
        int64_t length = 0;
        uint64_t ticket = 0;
    };

    // Called by a sender before fan-out. Never wait for another sender or FE.
    Request take(int64_t job, size_t count, size_t prefetch, std::vector<int64_t>* ids) {
        ids->clear();
        if (job <= 0 || count > std::numeric_limits<int32_t>::max() ||
            prefetch > std::numeric_limits<int32_t>::max()) {
            return {};
        }
        std::unique_lock lock(_mutex, std::try_to_lock);
        if (!lock || job < _job) {
            return {};
        }
        if (job > _job) {
            _job = job;
            _next = _end = 0;
            // A range still in flight belongs to the superseded preparation. Let
            // the new sink prefetch on open, before its first batch. Keep _ticket
            // monotonic so a late completion cannot consume the new request.
            _pending = {};
        }
        const auto needed = static_cast<int64_t>(count);
        if (needed > 0 && _end - _next >= needed) {
            ids->reserve(count);
            for (int64_t i = 0; i < needed; ++i) {
                ids->push_back(_next + i);
            }
            _next += needed;
        }
        auto length = std::max(needed, static_cast<int64_t>(prefetch));
        if (_pending.ticket || length == 0 || _end - _next >= std::max<int64_t>(needed, length / 2)) {
            return {};
        }
        _pending = {_job, length, ++_ticket};
        return _pending;
    }

    // Called on the fetch worker. A duplicate completion cannot refill spent IDs.
    void finish(Request request, int64_t echoed_job, int64_t start, int64_t length) {
        std::lock_guard lock(_mutex);
        if (!request.ticket || request.ticket != _pending.ticket || request.job != _pending.job ||
            request.length != _pending.length) {
            return;
        }
        _pending = {};
        if (echoed_job != _job || request.job != _job || start <= 0 || length != request.length ||
            start < _end || start > std::numeric_limits<int64_t>::max() - length) {
            return;
        }
        // Contiguous ranges extend the buffer. A gap can belong to a different BE.
        if (start != _end) {
            _next = start;
        }
        _end = start + length;
    }

private:
    std::mutex _mutex;
    int64_t _job = 0;
    int64_t _next = 0;
    int64_t _end = 0;
    uint64_t _ticket = 0;
    Request _pending;
};

// A replica can acknowledge PREPARE before the FE has journaled PREPARED.
// Only the speculative fetch worker retries. A load never waits for a grant.
// Retire a rejected ticket before yielding so a fresh sender or newer job can
// win. Each retry must acquire a new ticket for the original job.
struct StagedLsnReply {
    int64_t job = 0;
    int64_t start = 0;
    int64_t length = 0;
    enum class Retry { NONE, TRANSPORT, PREPARATION };
    Retry retry = Retry::NONE;
};

template <typename Fetch, typename Pause>
void fetch_staged_range(StagedChangelogLsns& pool, StagedChangelogLsns::Request request,
                        bool speculative, Fetch fetch, Pause pause) {
    // A busy leader can still be persisting PREPARED after the transport retry window.
    // Allow only the dedicated prefetch worker to bridge that gap. Bound both the number
    // of lookups and the total sleep (2040 ms for FE refusals, 248 ms for RPC failures).
    constexpr int preparation_retries = 19;
    constexpr int transport_retries = 5;
    for (int retries = 0, delay = 8; request.ticket; ++retries, delay = std::min(128, delay * 2)) {
        const auto result = fetch(request);
        if (result.retry == StagedLsnReply::Retry::NONE) {
            pool.finish(request, result.job, result.start, result.length);
            return;
        }
        pool.finish(request, 0, 0, 0);
        const int limit = result.retry == StagedLsnReply::Retry::PREPARATION ? preparation_retries
                                                                            : transport_retries;
        if (!speculative || retries >= limit) {
            return;
        }
        pause(delay);
        std::vector<int64_t> unused;
        request = pool.take(request.job, 0, request.length, &unused);
    }
}

} // namespace doris

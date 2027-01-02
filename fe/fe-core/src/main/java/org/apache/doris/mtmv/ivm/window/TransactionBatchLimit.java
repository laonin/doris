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

package org.apache.doris.mtmv.ivm.window;

/** Chooses a prefix of whole, source-ordered transactions on a timer tick or a wakeup. */
public final class TransactionBatchLimit {

    /** Local queue age and accounted input size, independent of event timestamps. */
    public record Ready(int imageCount, long bytes, long readyAtMillis) {
        public Ready {
            if (imageCount < 0 || bytes < 0 || readyAtMillis < 0) {
                throw new IllegalArgumentException("negative transaction field");
            }
        }
    }

    private final long maxWaitMillis;
    private final long maxImages;
    private final long maxBytes;

    public TransactionBatchLimit(long maxWaitMillis, long maxImages, long maxBytes) {
        if (maxWaitMillis <= 0 || maxImages <= 0 || maxBytes <= 0) {
            throw new IllegalArgumentException("limits must be positive");
        }
        this.maxWaitMillis = maxWaitMillis;
        this.maxImages = maxImages;
        this.maxBytes = maxBytes;
    }

    /** Poll on timer ticks even if there has been no further notification. */
    public int poll(Iterable<Ready> ordered, long nowMillis, boolean flush) {
        if (nowMillis < 0) {
            throw new IllegalArgumentException("negative now");
        }
        long oldest = 0;
        long images = 0;
        long bytes = 0;
        int count = 0;
        for (Ready transaction : ordered) {
            if (count == 0) {
                oldest = transaction.readyAtMillis();
            }
            long cost = Math.max(1L, transaction.bytes());
            if (transaction.imageCount() > maxImages - images || cost > maxBytes - bytes) {
                // An oversized head must run alone or every subsequent poll would stall.
                return Math.max(count, 1);
            }
            images += transaction.imageCount();
            bytes += cost;
            count++;
            if (images == maxImages || bytes == maxBytes) {
                return count;
            }
        }
        long age = Math.max(0L, nowMillis - oldest);
        return flush || age >= maxWaitMillis ? count : 0;
    }
}

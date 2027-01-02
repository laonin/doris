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

import java.util.ArrayList;
import java.util.List;

/** Fixed-duration windows aligned to the UTC Unix epoch, with half-open intervals. */
public record WindowSpec(long widthMillis, long slideMillis, int maxOverlap) {
    /** Validates the duration and expansion limit before assigning any event. */
    public WindowSpec {
        if (widthMillis <= 0 || slideMillis <= 0) {
            throw new IllegalArgumentException("Window width and slide must be positive");
        }
        if (widthMillis % slideMillis != 0) {
            throw new IllegalArgumentException("Window width must be a multiple of slide");
        }
        if (maxOverlap <= 0) {
            throw new IllegalArgumentException("Window overlap limit must be positive");
        }
        if (widthMillis / slideMillis > maxOverlap) {
            throw new IllegalArgumentException("Window overlap exceeds limit " + maxOverlap);
        }
    }

    /**
     * Returns the aligned starts of all windows containing the event, in ascending order.
     *
     * @throws ArithmeticException if any containing window boundary is outside the long range
     */
    public List<Long> windowStarts(long eventMillis) {
        long latest = Math.subtractExact(eventMillis, Math.floorMod(eventMillis, slideMillis));
        // Check both extremes before allocating. All other starts and ends lie between them.
        Math.addExact(latest, widthMillis);
        long earliest = Math.subtractExact(latest, widthMillis - slideMillis);
        if (earliest == latest) {
            return List.of(latest);
        }

        int overlap = (int) (widthMillis / slideMillis);
        List<Long> starts = new ArrayList<>(overlap);
        for (long start = earliest; start < latest; start += slideMillis) {
            starts.add(start);
        }
        starts.add(latest);
        return List.copyOf(starts);
    }
}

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

import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Layout;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Topology;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

class WindowSourceIdentityTest {
    private static final Layout A = new Layout("p1", Map.of(111L, 211L, 112L, 212L));
    private static final Layout B = new Layout("p2", Map.of(121L, 221L));
    private static final Map<Long, Layout> PARTITIONS = Map.of(11L, A, 12L, B);

    @Test
    void usesDeterministicEncodingIndependentOfMapOrder() {
        var tablets = new LinkedHashMap<Long, Long>();
        tablets.put(112L, 212L);
        tablets.put(111L, 211L);
        var reversed = new LinkedHashMap<Long, Layout>();
        reversed.put(12L, B);
        reversed.put(11L, new Layout("p1", tablets));
        String identity = WindowSourceIdentity.of(topology(PARTITIONS));
        Assertions.assertEquals("18a589a74809c2fcc61e3737a101f1c4f41d8a1249e8cdfee26231641b42eac9", identity);
        Assertions.assertEquals(identity, WindowSourceIdentity.of(topology(reversed)));
    }

    @Test
    void includesEachFieldAndTheAssociationOfTabletsToPartitions() {
        String identity = WindowSourceIdentity.of(topology(PARTITIONS));
        for (Topology changed : List.of(
                new Topology(8, 2, 3, 4, 5, 6, 7, PARTITIONS),
                new Topology(1, 8, 3, 4, 5, 6, 7, PARTITIONS),
                new Topology(1, 2, 8, 4, 5, 6, 7, PARTITIONS),
                new Topology(1, 2, 3, 5, 4, 6, 7, PARTITIONS),
                new Topology(1, 2, 3, 8, 5, 6, 7, PARTITIONS),
                new Topology(1, 2, 3, 4, 8, 6, 7, PARTITIONS),
                new Topology(1, 2, 3, 4, 5, 8, 7, PARTITIONS),
                new Topology(1, 2, 3, 4, 5, 6, 8, PARTITIONS),
                topology(Map.of(13L, A, 12L, B)),
                topology(Map.of(11L, new Layout("p一", A.baseToChangelogTablet()), 12L, B)),
                topology(Map.of(11L, new Layout("p1", Map.of(113L, 211L, 112L, 212L)), 12L, B)),
                topology(Map.of(11L, new Layout("p1", Map.of(111L, 212L, 112L, 211L)), 12L, B)),
                topology(Map.of(11L, new Layout("p1", Map.of(111L, 211L)), 12L,
                        new Layout("p2", Map.of(121L, 221L, 112L, 212L)))),
                topology(Map.of(11L, A)))) {
            Assertions.assertNotEquals(identity, WindowSourceIdentity.of(changed));
        }
    }

    private static Topology topology(Map<Long, Layout> partitions) {
        return new Topology(1, 2, 3, 4, 5, 6, 7, partitions);
    }
}

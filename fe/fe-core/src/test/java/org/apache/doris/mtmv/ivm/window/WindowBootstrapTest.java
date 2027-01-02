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

import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Key;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.State;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Layout;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Topology;
import org.apache.doris.tso.TSOTimestamp;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.math.BigDecimal;
import java.util.Map;
import java.util.OptionalLong;

class WindowBootstrapTest {
    private final long cut = TSOTimestamp.composePhysicalTimestamp(120000L);
    private final ContinuousWindowPolicy policy = ContinuousWindowPolicy.fromProperties(
            ContinuousWindowPolicyTest.options()).orElseThrow();
    private final Key<String> key = new Key<>("key", 0, 300000);
    private final State nulls = new State(3, 0, null);
    private final State amount = new State(2, 1, new BigDecimal("1.20"));
    private final Map<Long, OptionalLong> times = Map.of(6L, OptionalLong.of(50000), 7L, OptionalLong.of(70000));

    private Topology topology() {
        Topology topology = Mockito.spy(new Topology(1, 4, 1, 2, 3, 1, 1, Map.of(
                6L, new Layout("p1", Map.of(31L, 32L)), 7L, new Layout("p2", Map.of(41L, 42L)))));
        Mockito.doReturn(true).when(topology).hasBaseSnapshot();
        Mockito.doReturn(cut).when(topology).bootstrapTso();
        return topology;
    }

    @Test
    void sharedGroupsCombineBeforePublicationAtTheExactCut() {
        Topology topology = topology();
        var batch = WindowRefreshInput.stageBase(topology, 2, policy,
                Map.of(6L, Map.of(key, nulls), 7L, Map.of(key, amount)), times, 18, 2);
        Assertions.assertEquals(0L, batch.expected().cut().throughTso());
        Assertions.assertEquals(0, batch.consumed());
        Assertions.assertEquals(cut, batch.repairs().classifiedThroughTso());
        Assertions.assertEquals(OptionalLong.of(50000), batch.next().state().watermarkMillis());
        var visible = new WindowCommit(2, 10, 0, 1, 0, batch.next(), batch.repairs());
        var result = WindowRefreshInput.Snapshot.first(topology, batch, visible);
        Assertions.assertEquals(Map.of(key, new State(5, 1, new BigDecimal("1.20"))), result.groups());
        Mockito.doReturn(cut + 1).when(topology).bootstrapTso();
        Assertions.assertThrows(IllegalStateException.class,
                () -> WindowRefreshInput.Snapshot.first(topology, batch, visible));
    }

    @Test
    void emptyPartitionRetainsUnknownWatermarkAndAllNullSum() {
        var batch = WindowRefreshInput.stageBase(topology(), 2, policy,
                Map.of(6L, Map.of(key, nulls), 7L, Map.of()),
                Map.of(6L, OptionalLong.of(1000), 7L, OptionalLong.empty()), 18, 2);
        Assertions.assertEquals(OptionalLong.empty(), batch.next().state().watermarkMillis());
        Assertions.assertEquals(nulls, batch.replacements().get(key).after().orElseThrow());
    }

    @Test
    void inconsistentCoverageAndOverflowCannotProduceAFirstResult() {
        Topology topology = topology();
        Assertions.assertThrows(IllegalStateException.class, () -> WindowRefreshInput.stageBase(topology, 2,
                policy, Map.of(6L, Map.of(key, nulls)), times, 18, 2));
        Assertions.assertThrows(IllegalStateException.class, () -> WindowRefreshInput.stageBase(topology, 2,
                policy, Map.of(6L, Map.of(key, nulls), 7L, Map.of()), times, 18, 2));
        Assertions.assertThrows(ArithmeticException.class, () -> WindowRefreshInput.stageBase(topology, 2,
                policy, Map.of(6L, Map.of(key, amount), 7L, Map.of(key, amount)), times, 2, 2));
    }
}

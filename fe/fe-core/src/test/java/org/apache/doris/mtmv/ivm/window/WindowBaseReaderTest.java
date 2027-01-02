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

import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.UserException;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Key;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.State;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Layout;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Snapshot;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Topology;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Version;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.thrift.TPaloScanRange;
import org.apache.doris.thrift.TPushAggOp;
import org.apache.doris.thrift.TScanRange;
import org.apache.doris.thrift.TScanRangeLocation;
import org.apache.doris.thrift.TScanRangeLocations;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

class WindowBaseReaderTest {
    private static final Snapshot SNAPSHOT = new Snapshot(new Topology(1, 9, 100, 2, 3, 1, 8,
            Map.of(20L, new Layout("a", Map.of(10L, 11L, 14L, 15L)),
                    21L, new Layout("b", Map.of(12L, 13L)),
                    22L, new Layout("empty", Map.of(16L, 17L)))),
            1, Map.of(20L, new Version(9, 50, 100), 21L, new Version(3, 40, 99),
                    22L, new Version(1, 10, 0)), null, null);

    @Test
    void provesEveryPopulatedBaseTabletAtItsPartitionVersion() throws Exception {
        OlapTable table = Mockito.mock(OlapTable.class);
        var a = scan(table, 20, route(10, 9), route(14, 9));
        var b = scan(table, 21, route(12, 3));
        WindowBaseReader.validateScans(table, SNAPSHOT, List.of(a, b));
        for (List<OlapScanNode> invalid : List.of(List.of(a), List.of(a, b, b),
                List.of(a, scan(table, 21, route(12, 4))),
                List.of(a, scan(table, 21, route(13, 3))),
                List.of(a, scan(table, 22, route(12, 3))),
                List.of(a, scan(table, 21, route(12, 3), route(16, 1))))) {
            Assertions.assertThrows(UserException.class,
                    () -> WindowBaseReader.validateScans(table, SNAPSHOT, List.copyOf(invalid)));
        }
        Mockito.when(b.isPreAggregation()).thenReturn(true);
        Assertions.assertThrows(UserException.class,
                () -> WindowBaseReader.validateScans(table, SNAPSHOT, List.of(a, b)));
        Mockito.when(b.isPreAggregation()).thenReturn(false);
        Mockito.when(b.getPushDownAggNoGroupingOp()).thenReturn(TPushAggOp.COUNT);
        Assertions.assertThrows(UserException.class,
                () -> WindowBaseReader.validateScans(table, SNAPSHOT, List.of(a, b)));
        Assertions.assertTrue(WindowBaseReader.pinnedVersion(null, table, 2, 20).isEmpty());
    }

    @Test
    void boundsAggregateRowsAndPreservesNullableGroupsAndPartitionMaxima() throws Exception {
        var rows = new WindowBaseReader.Rows(SNAPSHOT, 250, 3);
        State allNull = new State(2, 0, null);
        State mixed = new State(3, 2, new BigDecimal("1.25"));
        rows.accept(20, null, -250, allNull, -1);
        rows.accept(20, "a", 250, mixed, 499);
        rows.accept(21, "a", 250, allNull, 251);
        var read = rows.result();
        Assertions.assertEquals(Map.of(20L, Map.of(new Key<>(null, -250, 0), allNull,
                        new Key<>("a", 250, 500), mixed),
                21L, Map.of(new Key<>("a", 250, 500), allNull), 22L, Map.of()), read.groupsByPartition());
        Assertions.assertEquals(Map.of(20L, OptionalLong.of(499), 21L, OptionalLong.of(251),
                22L, OptionalLong.empty()), read.maxEventMillisByPartition());
        Assertions.assertThrows(IOException.class, () -> rows.accept(21, "b", 250, allNull, 251));
        rows.reset();
        Assertions.assertThrows(IOException.class, () -> rows.accept(20, null, 250, allNull, 500));
        Assertions.assertThrows(IOException.class, () -> rows.accept(22, null, 250, allNull, 251));
        rows.accept(20, null, 250, allNull, 251);
        Assertions.assertThrows(IOException.class, () -> rows.accept(20, null, 250, allNull, 251));
    }

    private static OlapScanNode scan(OlapTable table, long partition, TScanRangeLocations... ranges) {
        OlapScanNode scan = Mockito.mock(OlapScanNode.class);
        Mockito.when(scan.getOlapTable()).thenReturn(table);
        Mockito.when(scan.getSelectedIndexId()).thenReturn(2L);
        Mockito.when(scan.getSelectedPartitionIds()).thenReturn(List.of(partition));
        Mockito.when(scan.getPushDownAggNoGroupingOp()).thenReturn(TPushAggOp.NONE);
        Mockito.when(scan.getScanRangeLocations(0)).thenReturn(List.of(ranges));
        return scan;
    }

    private static TScanRangeLocations route(long tablet, long version) {
        var palo = new TPaloScanRange();
        palo.setTabletId(tablet);
        palo.setVersion(Long.toString(version));
        var range = new TScanRange();
        range.setPaloScanRange(palo);
        var locations = new TScanRangeLocations();
        locations.setScanRange(range);
        locations.setLocations(List.of(new TScanRangeLocation()));
        return locations;
    }
}

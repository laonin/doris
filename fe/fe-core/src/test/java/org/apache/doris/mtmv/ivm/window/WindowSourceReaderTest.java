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

import org.apache.doris.common.UserException;
import org.apache.doris.mtmv.ivm.window.WindowAggregateDelta.Row;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Layout;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Snapshot;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Topology;
import org.apache.doris.mtmv.ivm.window.WindowSourceFence.Version;
import org.apache.doris.mtmv.ivm.window.WindowSourceReader.DetailRows;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Cut;
import org.apache.doris.mtmv.ivm.window.WindowTransactionReplay.Operation;
import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.thrift.TChangelogScanType;
import org.apache.doris.thrift.TPaloScanRange;
import org.apache.doris.thrift.TScanRange;
import org.apache.doris.thrift.TScanRangeLocation;
import org.apache.doris.thrift.TScanRangeLocations;
import org.apache.doris.tso.TSOTimestamp;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

class WindowSourceReaderTest {
    private static final long START = TSOTimestamp.composePhysicalTimestamp(100);
    private static final long END = TSOTimestamp.composePhysicalTimestamp(102);
    private static final Cut PRIOR = new Cut(1, 6, START - 1);
    private static final Topology TOPOLOGY = new Topology(1, 9, START, 2, 3, 1, 8,
            Map.of(20L, new Layout("p0", Map.of(10L, 11L, 14L, 15L)),
                    21L, new Layout("p1", Map.of(12L, 13L)),
                    22L, new Layout("initially_empty", Map.of(16L, 17L))));
    private static final Snapshot OPEN = new Snapshot(TOPOLOGY, 1,
            Map.of(20L, new Version(9, 50, START), 21L, new Version(3, 50, START),
                    22L, new Version(1, 50, -1)), null, null);
    private static final Snapshot CLOSE = new Snapshot(TOPOLOGY, 1,
            Map.of(20L, new Version(11, 51, END), 21L, new Version(3, 50, START),
                    22L, new Version(2, 51, END)), null, null);

    @Test
    void exactNativeSqlParsesOneDetailBranchPerPartition() {
        String sql = WindowSourceReader.detailSql("source_db", "t", OPEN, START, END, 3, List.of("event time"));
        List<UnboundRelation> relations = new ArrayList<>();
        new NereidsParser().parseSingle(sql).foreach(node -> {
            if (node instanceof UnboundRelation relation) {
                relations.add(relation);
            }
        });
        Assertions.assertEquals(2, relations.size());
        for (UnboundRelation relation : relations) {
            Assertions.assertEquals(List.of("internal", "source_db", "t"), relation.getNameParts());
            Assertions.assertEquals(Map.of("incrementType", "DETAIL", "periodId", "9",
                    "startTso", Long.toString(START), "endTso", Long.toString(END)),
                    relation.getScanParams().getMapParams());
        }
        Assertions.assertEquals(List.of(List.of("p0"), List.of("p1")),
                relations.stream().map(UnboundRelation::getPartNames).toList());
        Assertions.assertTrue(sql.endsWith("LIMIT 4"));
    }

    @Test
    void acceptsACompletePartitionVersionBetweenBothFences() throws Exception {
        WindowSourceReader.validateRanges(OPEN, CLOSE, START, END, Set.of(1L, 2L),
                Map.of(20L, List.of(route(11, 9, 1), route(15, 9, 1)), 21L, List.of(route(13, 3, 2))));
        WindowSourceReader.validateRanges(OPEN, CLOSE, START, END, Set.of(1L, 2L),
                Map.of(20L, List.of(route(11, 10, 1), route(15, 10, 2)), 21L, List.of(route(13, 3, 2))));
    }

    @Test
    void rejectsPhysicalGapsDuplicateRoutesMixedVersionsAndWrongMode() {
        TScanRangeLocations p1 = route(13, 3, 2);
        for (List<TScanRangeLocations> invalid : List.of(List.of(route(11, 9, 1)),
                List.of(route(11, 9, 1), route(11, 9, 1)),
                List.of(route(11, 9, 1), route(15, 10, 1)),
                List.of(route(11, 8, 1), route(15, 8, 1)),
                List.of(route(11, 12, 1), route(15, 12, 1)),
                List.of(route(11, 9, 1), route(15, 9, 3)),
                List.of(route(11, 9, 1), route(13, 9, 1)))) {
            assertRoutesRejected(Map.of(20L, invalid, 21L, List.of(p1)));
        }
        List<TScanRangeLocations> p0 = List.of(route(11, 9, 1), route(15, 9, 1));
        assertRoutesRejected(Map.of(20L, p0));
        assertRoutesRejected(Map.of(20L, p0, 21L, List.of(p1), 22L, List.of(route(17, 2, 1))));
        p1.getScanRange().getPaloScanRange().setChangelogScanType(TChangelogScanType.MIN_DELTA);
        assertRoutesRejected(Map.of(20L, p0, 21L, List.of(p1)));
        p1.getScanRange().getPaloScanRange().setChangelogScanType(TChangelogScanType.DETAIL);
        p1.getScanRange().getPaloScanRange().setEndTso(END + 1);
        assertRoutesRejected(Map.of(20L, p0, 21L, List.of(p1)));
    }

    private static void assertRoutesRejected(Map<Long, List<TScanRangeLocations>> ranges) {
        Assertions.assertThrows(UserException.class,
                () -> WindowSourceReader.validateRanges(OPEN, CLOSE, START, END, Set.of(1L, 2L), ranges));
    }

    @Test
    void replaysCrossPartitionTransactionsInExactTsoOrder() throws Exception {
        DetailRows<String> rows = rows(4);
        rows.sendRow(packet("21", Long.toString(START + 1), "5", "1", "1", null));
        rows.sendRow(packet("20", Long.toString(START), "4", "3", "2", "after"));
        rows.sendRow(packet("21", Long.toString(START), "4", "0", "1", "other"));
        rows.sendRow(packet("20", Long.toString(START), "4", "2", "2", "before"));
        var read = rows.complete(PRIOR, END - 1);

        Assertions.assertEquals(2, read.transactions().size());
        var first = read.transactions().get(0);
        var second = read.transactions().get(1);
        Assertions.assertEquals(PRIOR, first.previous());
        Assertions.assertEquals(START, first.next().throughTso());
        Assertions.assertEquals(100, first.referenceMillis());
        Assertions.assertEquals(3, first.images().size());
        Assertions.assertEquals(first.next(), second.previous());
        Assertions.assertEquals(START + 1, second.next().throughTso());
        Assertions.assertEquals(Operation.DELETE, second.images().get(0).operation());
        Assertions.assertNull(second.images().get(0).row().group());
        Assertions.assertEquals(END - 1, read.scannedThroughTso());
        WatermarkState progress = WatermarkState.empty().registerPartition(20, 20, 0).registerPartition(21, 21, 0);
        var steps = WindowTransactionReplay.prepare(PRIOR, progress, new EventTimePolicy(0, 0, 50, 10),
                new WindowSpec(100, 100, 1), read.transactions());
        Assertions.assertEquals(second.next(), steps.get(1).cut());
        Assertions.assertEquals(1, steps.get(0).deltas().get(new WindowAggregateDelta.Key<>("after", 0, 100)).count());
        Assertions.assertEquals(-1, steps.get(0).deltas().get(new WindowAggregateDelta.Key<>("before", 0, 100)).count());
    }

    @Test
    void rejectsShortTransportAndUnpairedNativeUpdates() throws Exception {
        DetailRows<String> shortRead = rows(3);
        shortRead.sendRow(packet("20", Long.toString(START), "4", "0", "2", "a"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> shortRead.complete(PRIOR, END - 1));

        DetailRows<String> updateWithoutBefore = rows(3);
        updateWithoutBefore.sendRow(packet("20", Long.toString(START), "4", "3", "1", "after"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> updateWithoutBefore.complete(PRIOR, END - 1));
    }

    @Test
    void rejectsRowsOutsideFenceAndCapSentinel() throws Exception {
        DetailRows<String> rows = rows(1);
        Assertions.assertThrows(IOException.class,
                () -> rows.sendRow(packet("20", Long.toString(END), "5", "0", "1", "out of range")));
        Assertions.assertThrows(IOException.class,
                () -> rows.sendRow(packet("23", Long.toString(START), "5", "0", "1", "wrong partition")));
        rows.sendRow(packet("20", Long.toString(START), "5", "0", "1", "first"));
        Assertions.assertThrows(IOException.class,
                () -> rows.sendRow(packet("21", Long.toString(START), "5", "0", "1", "over cap")));
    }

    private static TScanRangeLocations route(long tablet, long version, long backend) {
        TPaloScanRange palo = new TPaloScanRange();
        palo.setTabletId(tablet);
        palo.setVersion(Long.toString(version));
        palo.setStartTso(START);
        palo.setEndTso(END);
        palo.setChangelogScanType(TChangelogScanType.DETAIL);
        TScanRange range = new TScanRange();
        range.setPaloScanRange(palo);
        TScanRangeLocation location = new TScanRangeLocation();
        location.setBackendId(backend);
        return new TScanRangeLocations(range, List.of(location));
    }

    private static DetailRows<String> rows(int cap) {
        return new DetailRows<>(TOPOLOGY, START, END, 1, cap, values -> new Row<>(values.get(0), 0, null));
    }

    private static ByteBuffer packet(String... fields) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        for (String field : fields) {
            if (field == null) {
                bytes.write(251);
            } else {
                byte[] encoded = field.getBytes(StandardCharsets.UTF_8);
                bytes.write(encoded.length);
                bytes.writeBytes(encoded);
            }
        }
        return ByteBuffer.wrap(bytes.toByteArray());
    }
}

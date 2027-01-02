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

import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Definition;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.Output;
import org.apache.doris.mtmv.ivm.window.ContinuousWindowAnalyzer.OutputKind;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.util.Utils;

import java.util.ArrayList;
import java.util.List;

/** Builds the full-source aggregate used for continuous window snapshots and repair. */
public final class WindowSnapshotPlan {
    private static final String EPOCH = "CAST('1970-01-01 00:00:00.000' AS DATETIMEV2(3))";
    private static final String SOURCE = "src";
    private static final String START = "w.start_ms";

    private WindowSnapshotPlan() {
    }

    /** Builds an unbound query without a sink from an analyzed continuous window definition. */
    public static LogicalPlan build(Definition definition) {
        WindowSpec window = definition.policy().window();
        int overlap = Math.toIntExact(window.widthMillis() / window.slideMillis());
        String event = "CAST(milliseconds_diff(" + sourceColumn(definition.eventTime())
                + ", " + EPOCH + ") AS LARGEINT)";
        // A widened positive remainder gives floor alignment even before the epoch or for a very large slide.
        String slide = Long.toString(window.slideMillis());
        String start = event + " - ((" + event + " % " + slide + " + " + slide + ") % " + slide + ")";
        String lateral = "";
        if (overlap > 1) {
            start += " - CAST(hop.i AS LARGEINT) * " + slide;
            lateral = " LATERAL VIEW explode_numbers(" + overlap + ") hop AS i";
        }

        List<String> inputs = new ArrayList<>();
        inputs.add(start + " AS start_ms");
        List<String> groups = new ArrayList<>();
        groups.add(START);
        List<String> results = new ArrayList<>();
        for (int i = 0; i < definition.outputs().size(); i++) {
            Output output = definition.outputs().get(i);
            String input = "input_" + i;
            if (output.kind() == OutputKind.GROUP_KEY || output.kind() == OutputKind.SUM) {
                inputs.add(sourceColumn(output.input().orElseThrow()) + " AS " + input);
            }
            String value = switch (output.kind()) {
                case WINDOW_START -> datetimeStart(window);
                case GROUP_KEY -> {
                    groups.add("w." + input);
                    yield "w." + input;
                }
                case COUNT -> "COUNT(*)";
                case SUM -> "SUM(w." + input + ")";
            };
            results.add(value + " AS " + Utils.qualifiedNameWithBackquote(List.of(output.name())));
        }

        String from = Utils.qualifiedNameWithBackquote(definition.source().getFullQualifiers());
        String sql = "SELECT " + String.join(", ", results)
                + " FROM (SELECT " + String.join(", ", inputs) + " FROM " + from + " AS " + SOURCE + lateral + ") w"
                + " GROUP BY " + String.join(", ", groups);
        return new NereidsParser().parseQuery(sql);
    }

    private static String datetimeStart(WindowSpec window) {
        // Bound the end to BIGINT like WindowSpec and keep the milliseconds-to-microseconds
        // conversion in range. DATETIMEV2 addition itself checks the calendar range.
        String valid = START + " BETWEEN " + (Long.MIN_VALUE / 1000L)
                + " AND " + (Long.MAX_VALUE - window.widthMillis());
        return "CAST(milliseconds_add(" + EPOCH + ", CAST(IF(assert_true(" + valid
                + ", 'Continuous window boundary is out of range'), " + START + ", 0) AS BIGINT)) AS DATETIMEV2(3))";
    }

    private static String sourceColumn(SlotReference slot) {
        return Utils.qualifiedNameWithBackquote(List.of(SOURCE), slot.getOriginalColumn().orElseThrow().getName());
    }
}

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

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableDescriptor;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

/** Local Flink smoke reader for an aggregate IVM with columns grp, n and total. */
public final class ProjectionSmoke {
    private ProjectionSmoke() {
    }

    static void observe(TableDescriptor descriptor, int maxRows) throws Exception {
        Configuration conf = new Configuration();
        conf.set(RestOptions.PORT, 0);
        conf.setString("execution.checkpointing.interval", "2s");
        conf.set(TaskManagerOptions.MANAGED_MEMORY_SIZE, MemorySize.parse("64m"));
        conf.set(TaskManagerOptions.NETWORK_MEMORY_MIN, MemorySize.parse("32m"));
        conf.set(TaskManagerOptions.NETWORK_MEMORY_MAX, MemorySize.parse("32m"));
        conf.setString("parallelism.default", "1");

        TableEnvironment env = TableEnvironment.create(
                EnvironmentSettings.newInstance().inStreamingMode().withConfiguration(conf).build());
        env.createTemporaryTable("src", descriptor);

        int seen = 0;
        try (CloseableIterator<Row> it = env.executeSql("SELECT grp, n, total FROM src").collect()) {
            while (seen < maxRows && it.hasNext()) {
                Row r = it.next();
                System.out.println("EVENT " + System.currentTimeMillis() + " "
                        + r.getKind().shortString() + " " + r.getField(0) + "," + r.getField(1) + "," + r.getField(2));
                System.out.flush();
                seen++;
            }
        }
        if (seen != maxRows) {
            throw new IllegalStateException("Source ended after " + seen + " events");
        }
    }

    private static String required(String key) {
        String value = System.getenv(key);
        if (value == null) {
            throw new IllegalArgumentException("Missing environment variable " + key);
        }
        return value;
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 1 || args.length > 2 || Integer.parseInt(args[0]) <= 0) {
            throw new IllegalArgumentException("Expected a positive event count and optional poll interval");
        }
        TableDescriptor d = TableDescriptor.forConnector("doris")
                .schema(Schema.newBuilder()
                        .column("grp", DataTypes.INT())
                        .column("n", DataTypes.BIGINT())
                        .column("total", DataTypes.BIGINT())
                        .build())
                .option("source.scan.mode", "initial")
                .option("source.changelog.increment-type", "DETAIL")
                .option("source.changelog.poll-interval", args.length == 2 ? args[1] : "1s")
                .option("fenodes", required("DORIS_FENODES"))
                .option("table.identifier", required("DORIS_TABLE"))
                .option("username", required("DORIS_USER"))
                .option("password", required("DORIS_PASSWORD"))
                .build();
        observe(d, Integer.parseInt(args[0]));
    }
}

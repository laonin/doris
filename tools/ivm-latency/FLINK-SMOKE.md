<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Aggregate result Changelog smoke test

Use a disposable single-replica test cluster. This diagnostic runs an in-process
Flink job against an aggregate IVM with its own Changelog. It observes row kinds,
not an exactly-once delivery guarantee. No checkpoint data is retained on exit.

## Run

1. Run the fixture in
   `regression-test/suites/mtmv_p0/ivm/test_ivm_aggregate_result_changelog.groovy`.
   Verify that the result has columns `grp INT, n BIGINT, total BIGINT`. Count the
   initial groups. Choose a fresh test ID and group, absent in the source and result.
2. Set `FLINK_HOME` to a Flink distribution with the matching Doris connector
   in its lib directory. Supply `DORIS_FENODES`, `DORIS_TABLE` (database.view),
   `DORIS_USER` and `DORIS_PASSWORD` in the test process environment. Use an
   isolated test account. Do not put connection secrets in arguments or logs.
3. Run the following from this directory, with the event count equal to the
   initial group count plus four. Bound the run to fail if events never arrive.
   The example assumes four initial groups.

```sh
classes=$(mktemp -d)
javac -proc:none -d "$classes" -cp "$FLINK_HOME/lib/*" ProjectionSmoke.java
timeout 150 java -XX:ActiveProcessorCount=2 -Xmx1200m -XX:MaxDirectMemorySize=512m \
  --add-opens java.base/java.nio=ALL-UNNAMED --add-opens java.base/java.lang=ALL-UNNAMED \
  --add-opens java.base/java.util=ALL-UNNAMED --add-opens java.base/java.util.concurrent=ALL-UNNAMED \
  --add-opens java.base/java.time=ALL-UNNAMED --add-opens java.base/sun.nio.ch=ALL-UNNAMED \
  -cp "$classes:$FLINK_HOME/lib/*" ProjectionSmoke 8 1s
```

4. Wait for the initial rows and a successful checkpoint. In a separate SQL
   session execute each statement only after observing the preceding change.
   Here 91 is the fresh ID and group. The reader uses DETAIL and a two-second
   checkpoint interval. Without a checkpoint covering the initial snapshot the
   incremental phase does not start.

```sql
INSERT INTO test_ivm_aggregate_result_changelog_base VALUES (91,91,32);
INSERT INTO test_ivm_aggregate_result_changelog_base VALUES (91,91,47);
DELETE FROM test_ivm_aggregate_result_changelog_base WHERE id=91;
```

5. Check the last four EVENT records, ignoring the local observation timestamps.
   Expect `+I 91,1,32`, `-U 91,1,32`, `+U 91,1,47` and `-D 91,1,47`.
   Apply them in order to the initial snapshot and compare all groups to
   `SELECT grp,n,total FROM test_ivm_aggregate_result_changelog_mv ORDER BY grp`.
   Repeat with a 3s interval and a fresh ID. Stopping after a fixed count does
   not verify semantic correctness on its own.

## Limits

The consumer timestamp includes buffering in Flink's collect sink. It is
unsuitable for timing server commit to query visibility. The projected rows
expose the group and change kind, without a durable per-change replay identity.
A downstream sink still needs an ordering and recovery contract. Testing a
restart requires durable Flink state, a separate sink and retention checks.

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

# ALTER TABLE changelog regression cases

Use a disposable, non-cloud regression cluster with changelog already available.
Each suite drops and recreates its own table at the start and leaves it for inspection.
Use a regression account that can inspect FE configuration, table IDs and tablets.
Set `ISOLATED_CONF` to the absolute path of a regression configuration pointing only
to that cluster. Run the commands from the repository root.

## Extend retention on an enabled table

[test_changelog_alter_ttl](test_changelog_alter_ttl.groovy) creates a Unique Key
Merge-on-Write table with before images and one day of retention. Its only ALTER is

```sql
ALTER TABLE test_changelog_alter_ttl SET ("changelog.ttl_seconds" = "604800");
```

The test compares the table ID, base and changelog tablet IDs, and the first
event's commit timestamp and sequence number across the change. After an update,
the original commit timestamp must still select the old value with `FOR VERSION AS OF`.
The full DETAIL stream must contain the insert and both update images.

```bash
test -f "$ISOLATED_CONF" && taskset -c 0,1 ./run-regression-test.sh --conf "$ISOLATED_CONF" \
    --run -d changelog_p0 -s test_changelog_alter_ttl
```

A cloud deployment or a disabled FE changelog feature skips this case.
Check that the suite reached its final DETAIL query before counting it as verified.

## First activation on an existing table (opt-in only)

[test_changelog_alter_enable](test_changelog_alter_enable.groovy) requires a build
that supports online activation. The suite records existing job IDs before ALTER,
then polls SHOW ALTER TABLE COLUMN for up to 180 seconds. It requires a new
CHANGELOG job to finish with its own period ID and a positive start TSO.
Cancellation, a changed job ID, or an unconfirmed journal entry at timeout fails
the test. Only the test observer waits. The server continues to accept writes.
The current branch rejects activation. Leave this test unselected until the
cluster supports it. The environment variable only registers the test. It changes
no server settings or capability checks. An ALTER rejection fails the selected case.

The fixture starts with changelog explicitly disabled and rows `(1, 10)` and
`(2, 20)`. The SQL below shows the key steps in the suite.

```sql
ALTER TABLE test_changelog_alter_enable SET (
    "changelog.enable" = "true",
    "changelog.need_historical_value" = "true",
    "changelog.ttl_seconds" = "604800"
);
SHOW CREATE TABLE test_changelog_alter_enable;
SELECT k, v FROM changelog("table" = "test_changelog_alter_enable") ORDER BY k;
UPDATE test_changelog_alter_enable SET v = 11 WHERE k = 1;
SELECT CAST(__DORIS_CHANGELOG_OP__ AS INT), k, __DORIS_CHANGELOG_BEFORE_v__, v
FROM changelog("table" = "test_changelog_alter_enable")
ORDER BY __DORIS_CHANGELOG_TSO__, __DORIS_CHANGELOG_LSN__;
```

The original table ID, base tablet and both rows must survive activation.
Before the update, both the raw changelog and DETAIL stream must be empty.
Afterwards the raw log must contain exactly one update with old value 10 and
new value 11. DETAIL must expose only its before and after images for key 1.
Neither query supplies a start time or filters out key 2.

```bash
test -f "$ISOLATED_CONF" && DORIS_TEST_CHANGELOG_ALTER_ENABLE=true \
    taskset -c 0,1 ./run-regression-test.sh --conf "$ISOLATED_CONF" \
    --run -d changelog_p0 -g changelog_alter -s test_changelog_alter_enable
```

These are acceptance criteria. The suites use inline result checks and compare
runtime IDs directly. Neither needs a generated output file. They do not measure
concurrent write progress, crash recovery or physical cleanup after seven days.

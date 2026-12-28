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

// Register only on explicit request. This selects a test, never enables a server capability.
if (System.getenv("DORIS_TEST_CHANGELOG_ALTER_ENABLE") != "true") {
    logger.info("skip test_changelog_alter_enable unless DORIS_TEST_CHANGELOG_ALTER_ENABLE=true")
    return
}

suite("test_changelog_alter_enable", "changelog_alter,p2") {
    assertFalse(isCloudMode(), "Online changelog activation requires an integrated cluster")
    def feature = sql("SHOW FRONTEND CONFIG LIKE '%enable_feature_changelog'").find {
        it[0] == "enable_feature_changelog" || it[0] == "experimental_enable_feature_changelog"
    }
    assertTrue(feature != null && feature[1] == "true", "Changelog must already be enabled on the FE")

    sql "DROP TABLE IF EXISTS test_changelog_alter_enable FORCE"
    sql """
        CREATE TABLE test_changelog_alter_enable (k INT NOT NULL, v INT)
        UNIQUE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "light_schema_change" = "true",
            "changelog.enable" = "false"
        )
    """
    sql "INSERT INTO test_changelog_alter_enable VALUES (1, 10), (2, 20)"
    def tableId = getTableId("test_changelog_alter_enable")
    assertTrue(tableId > 0)
    def tablets = { sql_return_maparray("SHOW TABLETS FROM test_changelog_alter_enable") }
    def original = tablets()
    assertEquals(["false"], original.collect { it.IsChangelog })
    def baseTabletId = original[0].TabletId.toLong()
    assertTrue(baseTabletId > 0)
    def checkOriginalRows = {
        test {
            sql "SELECT k, v FROM test_changelog_alter_enable ORDER BY k"
            result([[1, 10], [2, 20]])
        }
    }
    checkOriginalRows()

    // ALTER records a preparation. A previous job with the same table name cannot prove activation.
    def jobs = {
        def rows = sql_return_maparray("SHOW ALTER TABLE COLUMN WHERE TableName = 'test_changelog_alter_enable'")
        rows.findAll { it.IndexName == "CHANGELOG" && it.TableName == "test_changelog_alter_enable" }
    }
    def previousIds = jobs().collect { it.JobId.toLong() }.toSet()
    sql """
        ALTER TABLE test_changelog_alter_enable SET (
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true",
            "changelog.ttl_seconds" = "604800"
        )
    """
    def started = System.nanoTime()
    def activation = null
    def outstanding = [] as Set
    Long startTso = null
    boolean confirmed = false
    while (System.nanoTime() - started < 180_000_000_000L) {
        def currentJobs = jobs().findAll { !previousIds.contains(it.JobId.toLong()) }
        assertTrue(currentJobs.size() <= 1, "Ambiguous changelog jobs: " + currentJobs)
        if (!currentJobs.isEmpty()) {
            def current = currentJobs[0]
            assertTrue(activation == null || activation.JobId == current.JobId, "Activation job changed")
            activation = current
            assertTrue(current.State in ["RUNNING", "FINISHED"], "Changelog activation failed: " + current)
            if (current.State == "FINISHED") {
                // SHOW appends recovery diagnostics to the durable boundary while a staged
                // source is being published. Keep the numeric TSO separate from that detail.
                def prefix = "ACTIVE period " + current.JobId + " start TSO "
                assertTrue(current.Msg?.startsWith(prefix) == true, "Unexpected changelog boundary: " + current)
                def fields = current.Msg.substring(prefix.length()).split(", ", 2)
                assertTrue(fields[0] ==~ /[1-9][0-9]*/ && fields[0].isLong(), "Invalid start TSO: " + current)
                long observed = fields[0].toLong()
                // Long.MAX_VALUE denotes an unbounded range, never a commit timestamp.
                assertTrue(observed < Long.MAX_VALUE, "Invalid start TSO: " + current)
                assertTrue(startTso == null || startTso == observed, "Activation boundary changed: " + current)
                startTso = observed
                if (fields.length == 2) {
                    def detail = fields[1]
                    def inspection = detail =~ ("last staged source inspection for transaction ([1-9][0-9]*) " +
                            "on ([1-9][0-9]*) replicas, event (receipts verified|publication unconfirmed)")
                    if (inspection.matches()) {
                        String txn = inspection.group(1)
                        if (inspection.group(3) == "publication unconfirmed") {
                            outstanding.add(txn)
                        } else {
                            outstanding.remove(txn)
                        }
                    } else {
                        assertTrue(detail.startsWith("last catch-up "), "Unexpected changelog detail: " + current)
                    }
                }
                // An empty diagnostic during another visit cannot confirm a missing receipt.
                if (!outstanding.isEmpty()) {
                    sleep(200)
                    continue
                }
                confirmed = true
                break
            }
            assertTrue(startTso == null, "Finished activation regressed: " + current)
        }
        sleep(200)
    }
    assertTrue(confirmed, "No confirmed changelog activation: " + activation)
    def ddl = sql("SHOW CREATE TABLE test_changelog_alter_enable")[0][1].toString()
    assertTrue(ddl.contains('"changelog.enable" = "true"'), ddl)
    assertTrue(ddl.contains('"changelog.need_historical_value" = "true"'), ddl)
    assertTrue(ddl.contains('"changelog.ttl_seconds" = "604800"'), ddl)
    assertEquals(tableId, getTableId("test_changelog_alter_enable"))
    def current = tablets()
    assertEquals(["false", "true"], current.collect { it.IsChangelog }.sort())
    assertEquals(baseTabletId, current.find { it.IsChangelog == "false" }.TabletId.toLong())
    checkOriginalRows()

    // Do not supply a lower bound that could hide backfilled rows.
    test {
        sql """SELECT k, v FROM changelog("table" = "test_changelog_alter_enable") ORDER BY k"""
        result([])
    }
    test {
        sql """SELECT k, v FROM test_changelog_alter_enable@incr("incrementType" = "DETAIL") ORDER BY k"""
        result([])
    }

    sql "UPDATE test_changelog_alter_enable SET v = 11 WHERE k = 1"
    test {
        sql "SELECT k, v FROM test_changelog_alter_enable ORDER BY k"
        result([[1, 11], [2, 20]])
    }
    // One raw UPDATE carries both images. DETAIL expands it into UPDATE_BEFORE and UPDATE_AFTER.
    test {
        sql """
            SELECT CAST(__DORIS_CHANGELOG_OP__ AS INT), k, __DORIS_CHANGELOG_BEFORE_v__, v
            FROM changelog("table" = "test_changelog_alter_enable")
            ORDER BY __DORIS_CHANGELOG_TSO__, __DORIS_CHANGELOG_LSN__
        """
        result([[1, 1, 10, 11]])
    }
    test {
        sql """
            SELECT CAST(__DORIS_CHANGELOG_OP__ AS INT) AS op, k, v
            FROM test_changelog_alter_enable@incr("incrementType" = "DETAIL")
            ORDER BY op, k
        """
        result([[2, 1, 10], [3, 1, 11]])
    }
}

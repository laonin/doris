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
    logger.info("skip test_changelog_alter_snapshot unless DORIS_TEST_CHANGELOG_ALTER_ENABLE=true")
    return
}

suite("test_changelog_alter_snapshot", "changelog_alter,p2") {
    assertFalse(isCloudMode(), "Recording snapshots require an integrated cluster")
    def table = "test_changelog_alter_snapshot"
    sql "DROP TABLE IF EXISTS ${table} FORCE"
    sql """
        CREATE TABLE ${table} (k INT NOT NULL, v INT)
        DUPLICATE KEY(k)
        PARTITION BY RANGE(k) (
            PARTITION p1 VALUES LESS THAN (50000),
            PARTITION p2 VALUES LESS THAN (MAXVALUE)
        )
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ("replication_num" = "1", "light_schema_change" = "true", "changelog.enable" = "false")
    """
    sql "INSERT INTO ${table} VALUES (1, 10), (50001, 20)"
    def jobs = {
        sql_return_maparray("SHOW ALTER TABLE COLUMN WHERE TableName = '${table}'").findAll {
            it.IndexName == "CHANGELOG" && it.TableName == table
        }
    }
    def previous = jobs().collect { it.JobId.toLong() }.toSet()
    sql """ALTER TABLE ${table} SET ("changelog.enable" = "true", "changelog.ttl_seconds" = "604800")"""
    def started = System.nanoTime()
    def active = false
    while (!active && System.nanoTime() - started < 180_000_000_000L) {
        def current = jobs().findAll { !previous.contains(it.JobId.toLong()) }
        assertTrue(current.size() <= 1, "Ambiguous activation: " + current)
        if (!current.isEmpty()) {
            def job = current[0]
            assertTrue(job.State in ["RUNNING", "FINISHED"], "Activation failed: " + job)
            if (job.State == "FINISHED") {
                assertTrue(job.Msg.startsWith("ACTIVE period " + job.JobId + " start TSO "), job.Msg)
                active = true
            }
        }
        if (!active) {
            sleep(200)
        }
    }
    assertTrue(active, "No active recording period")

    // The baseline predates recording. Only the new rows have a native commit timestamp.
    sql "INSERT INTO ${table} VALUES (2, 30), (50002, 40)"
    def events = sql """SELECT k, __DORIS_CHANGELOG_TSO__ FROM changelog("table" = "${table}") ORDER BY k"""
    assertEquals([2, 50002], events.collect { it[0].toString().toInteger() })
    long point = events[0][1].toString().toLong()
    assertTrue(point > 0 && point < Long.MAX_VALUE, "Invalid snapshot time")
    assertEquals(point, events[1][1].toString().toLong())
    def checkSnapshot = {
        test {
            sql "SELECT k, v FROM ${table} FOR VERSION AS OF ${point} ORDER BY k"
            result([[1, 10], [2, 30], [50001, 20], [50002, 40]])
        }
    }
    checkSnapshot()
    sql "INSERT INTO ${table} VALUES (3, 50), (50003, 60)"
    checkSnapshot()
    test {
        sql "SELECT k FROM ${table} FOR VERSION AS OF ${point} ORDER BY k"
        result([[1], [2], [50001], [50002]])
    }
    test {
        sql "SELECT v FROM ${table} FOR VERSION AS OF ${point} WHERE k >= 50000 ORDER BY v"
        result([[20], [40]])
    }
    test {
        sql "SELECT k, v FROM ${table} ORDER BY k"
        result([[1, 10], [2, 30], [3, 50], [50001, 20], [50002, 40], [50003, 60]])
    }

    // The same row must be absent immediately before its transaction. Neither
    // partition may leak later commits through pushed-down predicates or counts.
    long beforeFirst = point - 1
    test {
        sql "SELECT k, v FROM ${table} FOR VERSION AS OF ${beforeFirst} ORDER BY k"
        result([[1, 10], [50001, 20]])
    }
    test {
        sql "SELECT k FROM ${table} FOR VERSION AS OF ${point} WHERE v > 40"
        result([])
    }
    test {
        sql "SELECT COUNT(*) FROM ${table} FOR VERSION AS OF ${point}"
        result([[4]])
    }
    test {
        sql "SELECT MIN(k), MAX(k), SUM(v) FROM ${table} FOR VERSION AS OF ${point}"
        result([[1, 50002, 100]])
    }
    def recent = sql """SELECT k, __DORIS_CHANGELOG_TSO__ FROM changelog("table" = "${table}") ORDER BY k"""
    assertEquals([2, 3, 50002, 50003], recent.collect { it[0].toString().toInteger() })
    long second = recent[1][1].toString().toLong()
    assertTrue(second > point, "Non-increasing commit timestamp")
    assertEquals([point, second, point, second], recent.collect { it[1].toString().toLong() })
    test {
        sql "SELECT k, v FROM ${table} FOR VERSION AS OF ${second - 1} ORDER BY k"
        result([[1, 10], [2, 30], [50001, 20], [50002, 40]])
    }
    test {
        sql "SELECT k, v FROM ${table} FOR VERSION AS OF ${second} ORDER BY k"
        result([[1, 10], [2, 30], [3, 50], [50001, 20], [50002, 40], [50003, 60]])
    }
    test {
        sql "SELECT COUNT(*) FROM ${table} FOR VERSION AS OF ${beforeFirst} WHERE k >= 50000"
        result([[1]])
    }
    test {
        sql "SELECT k, v FROM ${table} WHERE v > 40 ORDER BY k"
        result([[3, 50], [50003, 60]])
    }
}

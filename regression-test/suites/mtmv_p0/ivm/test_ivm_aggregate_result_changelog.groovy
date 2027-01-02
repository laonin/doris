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

suite("test_ivm_aggregate_result_changelog") {
    sql "SET time_zone = '+00:00'"
    sql "DROP MATERIALIZED VIEW IF EXISTS test_ivm_aggregate_result_changelog_mv"
    sql "DROP TABLE IF EXISTS test_ivm_aggregate_result_changelog_base"

    sql """
        CREATE TABLE test_ivm_aggregate_result_changelog_base (
            id INT NOT NULL,
            grp INT NOT NULL,
            amount INT NOT NULL
        )
        UNIQUE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        )
    """
    sql """
        INSERT INTO test_ivm_aggregate_result_changelog_base VALUES
            (1, 10, 10), (2, 10, 20), (3, 20, 7), (5, 40, 60)
    """

    sql """
        CREATE MATERIALIZED VIEW test_ivm_aggregate_result_changelog_mv
        BUILD DEFERRED REFRESH INCREMENTAL ON COMMIT
        DISTRIBUTED BY HASH(grp) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        )
        AS SELECT grp, COUNT(*) AS n, SUM(amount) AS total
           FROM test_ivm_aggregate_result_changelog_base
           GROUP BY grp
    """

    def taskQuery = """
        SELECT TaskId, Status, TaskContext, IvmRefreshMethod, ErrorMsg
        FROM tasks('type' = 'mv')
        WHERE MvDatabaseName = '${context.dbName}' AND MvName = 'test_ivm_aggregate_result_changelog_mv'
    """
    def seenTaskIds = [] as Set
    def waitForRefresh = { String trigger, String method ->
        def task
        awaitUntil(120, 0.2) {
            def newTasks = (sql_return_maparray taskQuery).findAll { !seenTaskIds.contains(it.TaskId) }
            assertTrue(newTasks.size() <= 1, "Expected at most one new task: ${newTasks}")
            task = newTasks ? newTasks[0] : null
            task != null && task.Status in ["SUCCESS", "FAILED", "CANCELED"]
        }
        assertEquals("SUCCESS", task.Status, task.toString())
        assertTrue(task.TaskContext.contains('"triggerMode":"' + trigger + '"'), task.toString())
        assertEquals(method, task.IvmRefreshMethod, task.toString())
        seenTaskIds.add(task.TaskId)
    }

    def snapshot = "SELECT grp, n, total FROM test_ivm_aggregate_result_changelog_mv ORDER BY grp"
    def recomputed = """
        SELECT /*+ SET_VAR(enable_materialized_view_rewrite=false) */ grp, COUNT(*) AS n, SUM(amount) AS total
        FROM test_ivm_aggregate_result_changelog_base GROUP BY grp ORDER BY grp
    """
    sql "REFRESH MATERIALIZED VIEW test_ivm_aggregate_result_changelog_mv COMPLETE"
    waitForRefresh("MANUAL", "COMPLETE")
    check_sqls_result_equal snapshot, recomputed

    def commitAndCheck = { String statement ->
        sql statement
        waitForRefresh("COMMIT", "INCREMENTAL")
        check_sqls_result_equal snapshot, recomputed
    }

    // Timestamp INCR bounds are [start, end). Wait for the next whole second to
    // be readable before returning a bound strictly after the preceding refresh.
    def nextBoundary = {
        long current = sql("SELECT CURRENT_TSO_PHYSICAL_TIME FROM information_schema.tso_status")[0][0] as long
        long boundarySeconds = Math.floorDiv(current, 1000L) + 1L
        String column = isCloudMode() ? "COMMITTED_TSO_PHYSICAL_TIME" : "CURRENT_TSO_PHYSICAL_TIME"
        awaitUntil(60, 0.1) {
            def readable = sql("SELECT ${column} FROM information_schema.tso_status")[0][0]
            readable != null && (readable as long) >= boundarySeconds * 1000L
        }
        sql("SELECT FROM_UNIXTIME(${boundarySeconds}, '%Y-%m-%d %H:%i:%s')")[0][0].toString()
    }

    def start = nextBoundary()
    check_sqls_result_equal """
        SELECT grp, n, total, __DORIS_CHANGELOG_OP__
        FROM test_ivm_aggregate_result_changelog_mv@incr('endTimestamp' = '${start}', 'incrementType' = 'DETAIL')
        ORDER BY grp
    """, """
        SELECT grp, n, total, 0 AS op
        FROM (
            SELECT 10 AS grp, 2 AS n, 30 AS total
            UNION ALL SELECT 20, 1, 7
            UNION ALL SELECT 40, 1, 60
        ) expected
        ORDER BY grp
    """

    commitAndCheck "INSERT INTO test_ivm_aggregate_result_changelog_base VALUES (4, 30, 8)"
    commitAndCheck "INSERT INTO test_ivm_aggregate_result_changelog_base VALUES (1, 10, 13)"
    commitAndCheck "INSERT INTO test_ivm_aggregate_result_changelog_base VALUES (2, 20, 20)"
    commitAndCheck "DELETE FROM test_ivm_aggregate_result_changelog_base WHERE id IN (4, 5)"

    def end = nextBoundary()
    logger.info("Aggregate result Changelog window: [${start}, ${end})")

    // Publish another group beyond the fixed end so both reads must exclude it.
    commitAndCheck "INSERT INTO test_ivm_aggregate_result_changelog_base VALUES (6, 50, 99)"

    // DETAIL retains the intermediate group 10 values and the lifetime of group 30.
    // MIN_DELTA folds the repeated updates, cancels group 30, and keeps the deletion of group 40.
    check_sqls_result_equal """
        SELECT grp, n, total, __DORIS_CHANGELOG_OP__
        FROM test_ivm_aggregate_result_changelog_mv@incr(
            'startTimestamp' = '${start}', 'endTimestamp' = '${end}', 'incrementType' = 'DETAIL')
        ORDER BY __DORIS_CHANGELOG_TSO__, grp, __DORIS_CHANGELOG_LSN__, __DORIS_CHANGELOG_OP__
    """, """
        SELECT grp, n, total, op
        FROM (
            SELECT 1 AS event_position, 30 AS grp, 1 AS n, 8 AS total, 0 AS op
            UNION ALL SELECT 2, 10, 2, 30, 2
            UNION ALL SELECT 3, 10, 2, 33, 3
            UNION ALL SELECT 4, 10, 2, 33, 2
            UNION ALL SELECT 5, 10, 1, 13, 3
            UNION ALL SELECT 6, 20, 1, 7, 2
            UNION ALL SELECT 7, 20, 2, 27, 3
            UNION ALL SELECT 8, 30, 1, 8, 1
            UNION ALL SELECT 9, 40, 1, 60, 1
        ) expected
        ORDER BY event_position
    """

    check_sqls_result_equal """
        SELECT grp, n, total, __DORIS_CHANGELOG_OP__
        FROM test_ivm_aggregate_result_changelog_mv@incr(
            'startTimestamp' = '${start}', 'endTimestamp' = '${end}', 'incrementType' = 'MIN_DELTA')
        ORDER BY grp, __DORIS_CHANGELOG_OP__
    """, """
        SELECT grp, n, total, op
        FROM (
            SELECT 10 AS grp, 2 AS n, 30 AS total, 2 AS op
            UNION ALL SELECT 10, 1, 13, 3
            UNION ALL SELECT 20, 1, 7, 2
            UNION ALL SELECT 20, 2, 27, 3
            UNION ALL SELECT 40, 1, 60, 1
        ) expected
        ORDER BY grp, op
    """
}

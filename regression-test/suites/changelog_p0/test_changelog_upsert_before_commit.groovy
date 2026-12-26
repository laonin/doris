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

import java.util.concurrent.TimeUnit

import org.apache.doris.regression.util.Http
import org.apache.doris.regression.util.NodeType
import org.apache.doris.regression.util.WarmupMetricsUtils

suite("test_changelog_upsert_before_commit", "nonConcurrent") {
    if (isCloudMode()) {
        return
    }

    sql "DROP TABLE IF EXISTS test_changelog_upsert_before_commit FORCE"
    sql """
        CREATE TABLE test_changelog_upsert_before_commit (k INT, v INT)
        UNIQUE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "disable_auto_compaction" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true"
        )
    """

    def hosts = [:]
    def httpPorts = [:]
    def brpcPorts = [:]
    getBackendIpHttpAndBrpcPort(hosts, httpPorts, brpcPorts)
    def tablets = sql "SHOW TABLETS FROM test_changelog_upsert_before_commit"
    def backend = tablets.first()[2].toString()
    def host = hosts[backend]
    def port = httpPorts[backend] as int
    def flushing = {
        WarmupMetricsUtils.getBrpcMetric(host, brpcPorts[backend], "memtable_flush_task_num")
    }
    def write = { value ->
        sql """
            INSERT INTO test_changelog_upsert_before_commit
            SELECT number, ${value} FROM numbers("number"="18")
        """
    }
    def readBase = {
        sql "SELECT k, v FROM test_changelog_upsert_before_commit ORDER BY k"
    }

    write(0)
    def initial = readBase()
    assertEquals(18, initial.size())
    awaitUntil(10, 0.1) { flushing() == 0 }

    // Let the writer of 2 take its snapshot while 0 is visible. Only its first
    // flush waits, so the writer of 1 can publish before 2 reaches precommit.
    def point = "FlushToken.flush_memtable.wait_before_first_shutdown"
    def debugPoint = { action ->
        def url = "http://${host}:${port}/api/debug_point/${action}/${point}"
        if (action == "add") {
            url += "?execute=1&timeout=15"
        }
        def result = Http.POST(url, null, true, context.config.feHttpUser, context.config.feHttpPassword)
        Http.checkHttpResult(result, NodeType.BE)
    }
    def pending
    def intervening
    try {
        debugPoint("add")
        pending = thread { write(2) }
        awaitUntil(8, 0.1) { flushing() > 0 && !pending.isDone() }
        write(1)
        intervening = readBase()
        assertEquals(initial.size(), intervening.size())
        assertTrue(intervening.every { it[1] == 1 })
        assertFalse(pending.isDone())
    } finally {
        try {
            debugPoint("remove")
        } finally {
            pending?.get(30, TimeUnit.SECONDS)
        }
    }

    def finalRows = readBase()
    assertEquals(initial.size(), finalRows.size())
    assertTrue(finalRows.every { it[1] == 2 })
    // Check each before image against the preceding visible base row.
    def expected = []
    initial.eachWithIndex { row, i ->
        expected.add([row[0], row[1], null])
        expected.add([row[0], intervening[i][1], row[1]])
        expected.add([row[0], finalRows[i][1], intervening[i][1]])
    }
    def history = sql """
        SELECT k, v, __DORIS_CHANGELOG_BEFORE_v__
        FROM changelog('table'='test_changelog_upsert_before_commit')
        ORDER BY k, v
    """
    assertEquals(expected, history)

    // Repeat with compaction after the snapshot. Keep the first case above so
    // an implementation that consumes an intervening rowset still fails there.
    def table = "test_changelog_upsert_before_commit"
    def dataTablets = sql_return_maparray("SHOW TABLETS FROM ${table}").findAll {
        it.IsChangelog.toString() == "false"
    }
    assertEquals(1, dataTablets.size())
    def tablet = dataTablets.first()
    assertEquals(backend, tablet.BackendId.toString())
    def activeVersions = {
        def (code, out, err) = be_show_tablet_status(host, port.toString(), tablet.TabletId.toString())
        assertEquals(0, code)
        def status = parseJson(out.trim())
        assertTrue(status.missing_rowsets.isEmpty())
        status.rowsets.collect { it.tokenize().first() }.toSet()
    }
    def beforeCompaction = activeVersions()
    assertTrue(beforeCompaction.containsAll(["[2-2]", "[3-3]", "[4-4]"]))
    awaitUntil(10, 0.1) { flushing() == 0 }

    def lastWrite
    try {
        debugPoint("add")
        def start = System.nanoTime()
        lastWrite = thread { write(4) }
        awaitUntil(8, 0.1) { flushing() > 0 && !lastWrite.isDone() }
        write(3)
        def middle = readBase()
        assertEquals(initial.size(), middle.size())
        assertTrue(middle.every { it[1] == 3 })
        trigger_and_wait_compaction(table, "cumulative", 6, [] as String[], [tablet.TabletId])
        def compacted = activeVersions()
        // A completion timestamp alone does not prove the input rowsets disappeared.
        assertTrue(compacted.contains("[2-5]") || compacted.contains("[0-5]"))
        assertTrue(compacted.intersect(["[2-2]", "[3-3]", "[4-4]", "[5-5]"]).isEmpty())
        assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(10))
        assertFalse(lastWrite.isDone())
        assertTrue(flushing() > 0)
        logger.info("Compaction before flush on tablet ${tablet.TabletId}: ${beforeCompaction} -> ${compacted}")
    } finally {
        try {
            debugPoint("remove")
        } finally {
            lastWrite?.get(30, TimeUnit.SECONDS)
        }
    }

    assertEquals(initial.collect { row -> [row[0], 4] }, readBase())
    def compactedHistory = sql """
        SELECT k, v, __DORIS_CHANGELOG_BEFORE_v__
        FROM changelog('table'='test_changelog_upsert_before_commit')
        ORDER BY k, v
    """
    def expectedHistory = initial.collectMany { row ->
        (0..4).collect { value -> [row[0], value, value == 0 ? null : value - 1] }
    }
    assertEquals(expectedHistory, compactedHistory)
}

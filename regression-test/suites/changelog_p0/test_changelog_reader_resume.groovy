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

// Two independent regression runner invocations. No registration in ordinary runs.
def stage = System.getenv("DORIS_READER_STAGE")
if (!stage) {
    return
}
suite("test_changelog_reader_resume", "changelog_alter,p2") {
    assertTrue(stage in ["save", "resume", "save-old", "reopened"])
    assertFalse(isCloudMode(), "Use a disposable integrated cluster")
    boolean exact = stage in ["save-old", "reopened"]
    String tbl = exact ? "reader_resume_period" : "reader_resume_time"
    def boundary = {
        long now = sql("SELECT CURRENT_TSO_PHYSICAL_TIME FROM information_schema.tso_status")[0][0] as long
        long ms = (Math.floorDiv(now, 1000L) + 1L) * 1000L
        awaitUntil(60, 0.1) {
            (sql("SELECT CURRENT_TSO_PHYSICAL_TIME FROM information_schema.tso_status")[0][0] as long) >= ms
        }
        return ms
    }
    def formatTime = { long ms ->
        sql("SELECT DATE_FORMAT(FROM_MILLISECOND(${ms}), '%Y-%m-%d %H:%i:%s')")[0][0].toString()
    }
    def commit = { int key ->
        def rows = sql """SELECT __DORIS_CHANGELOG_TSO__ FROM changelog('table'='${tbl}') WHERE k=${key}"""
        assertEquals(1, rows.size())
        long tso = rows[0][0] as long
        assertTrue(tso > 0)
        return tso
    }

    if (stage == "save") {
        sql "DROP TABLE IF EXISTS reader_resume_time FORCE"
        sql """CREATE TABLE reader_resume_time (k INT NOT NULL, v INT)
               DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
               PROPERTIES ("replication_num"="1", "changelog.enable"="true", "changelog.ttl_seconds"="86400")"""
        sql "INSERT INTO reader_resume_time VALUES (1,10)"
        long savedMs = boundary()
        String end = formatTime(savedMs)
        test {
            sql """SELECT k,v FROM reader_resume_time@incr('incrementType'='DETAIL','endTimestamp'='${end}') ORDER BY k"""
            result([[1,10]])
        }
        long id = getTableId(tbl)
        assertTrue(id > 0)
        logger.info("DORIS_READER_CURSOR=${id}:0:${savedMs}")
        return
    }

    // Exact stages use an explicitly provisioned table. Never infer its period from wall time.
    long id = getTableId(tbl)
    assertTrue(id > 0)
    long period = exact ? Long.parseLong(System.getenv("DORIS_READER_PERIOD")) : 0L
    if (exact) {
        assertTrue(period > 0)
        assertEquals(Long.parseLong(System.getenv("DORIS_READER_TABLE_ID")), id)
    }
    if (stage == "save-old") {
        test {
            sql "SELECT k,v FROM reader_resume_period ORDER BY k"
            result([])
        }
        sql "INSERT INTO reader_resume_period VALUES (1,10)"
        long first = commit(1)
        long next = Math.addExact(first, 1L)
        test {
            sql """SELECT k,v FROM reader_resume_period@incr('incrementType'='DETAIL',
                   'periodId'='${period}','startTso'='${first}','endTso'='${next}') ORDER BY k"""
            result([[1,10]])
        }
        logger.info("DORIS_READER_CURSOR=${id}:${period}:${next}")
        return
    }

    String saved = System.getenv("DORIS_READER_CURSOR")
    assertTrue(saved != null && saved ==~ /[1-9][0-9]*:[0-9]+:[1-9][0-9]*/)
    def fields = saved.split(":").collect { Long.parseLong(it) }
    assertEquals(id, fields[0])
    long oldPeriod = fields[1]
    long start = fields[2]
    String expired = "Changelog offset has expired according to changelog.ttl_seconds"
    if (stage == "resume") {
        assertEquals(0L, oldPeriod)
        String from = formatTime(start)
        sql "INSERT INTO reader_resume_time VALUES (2,20),(3,30)"
        String until = formatTime(boundary())
        sql "INSERT INTO reader_resume_time VALUES (4,40)"
        test {
            sql """SELECT k,v FROM reader_resume_time@incr('incrementType'='DETAIL',
                   'startTimestamp'='${from}','endTimestamp'='${until}') ORDER BY k"""
            result([[2,20],[3,30]])
        }
        test {
            sql """SELECT k,v FROM reader_resume_time@incr('incrementType'='DETAIL',
                   'startTimestamp'='${until}') ORDER BY k"""
            result([[4,40]])
        }
        sql """ALTER TABLE reader_resume_time SET ("changelog.ttl_seconds"="1")"""
        awaitUntil(30, 1) {
            (sql("SELECT count(*) FROM reader_resume_time@incr('incrementType'='DETAIL')")[0][0] as long) == 0L
        }
        test {
            sql """SELECT k,v FROM reader_resume_time@incr('incrementType'='DETAIL','startTimestamp'='${from}') ORDER BY k"""
            result([])
        }
        // Timestamp DETAIL clips expired history. MIN_DELTA must explicitly reject the same cursor.
        test {
            sql """SELECT k,v FROM reader_resume_time@incr('incrementType'='MIN_DELTA','startTimestamp'='${from}')"""
            exception expired
        }
        return
    }

    assertTrue(oldPeriod > 0 && oldPeriod != period)
    long lower = Long.parseLong(System.getenv("DORIS_READER_PERIOD_START_TSO"))
    assertTrue(start < lower)
    // Key 2 was committed during the recording gap. Fail before writing if the fixture is wrong.
    test {
        sql "SELECT k,v FROM reader_resume_period ORDER BY k"
        result([[1,10],[2,20]])
    }
    // Both negative reads now span a real post-reopen commit.
    sql "INSERT INTO reader_resume_period VALUES (3,30)"
    long snapshot = commit(3)
    assertTrue(snapshot >= lower)
    test {
        sql """SELECT k,v FROM reader_resume_period@incr('incrementType'='DETAIL',
               'periodId'='${oldPeriod}','startTso'='${start}')"""
        exception "Changelog period mismatch. Re-snapshot"
    }
    test {
        sql """SELECT k,v FROM reader_resume_period@incr('incrementType'='DETAIL',
               'periodId'='${period}','startTso'='${start}')"""
        exception "Changelog range is outside the current recording period. Re-snapshot"
    }

    long next = Math.addExact(snapshot, 1L)
    sql "INSERT INTO reader_resume_period VALUES (4,40),(5,50)"
    sql "INSERT INTO reader_resume_period VALUES (6,60)"
    long end = commit(6)
    long batch = commit(4)
    assertTrue(next <= batch && batch == commit(5) && batch < end)
    test {
        sql "SELECT k,v FROM reader_resume_period FOR VERSION AS OF ${snapshot} ORDER BY k"
        result([[1,10],[2,20],[3,30]])
    }
    test {
        sql """SELECT k,v FROM reader_resume_period@incr('incrementType'='DETAIL',
               'periodId'='${period}','startTso'='${next}','endTso'='${end}') ORDER BY k"""
        result([[4,40],[5,50]])
    }
    test {
        sql """SELECT k,v FROM reader_resume_period@incr('incrementType'='DETAIL',
               'periodId'='${period}','startTso'='${end}') ORDER BY k"""
        result([[6,60]])
    }
    // Let the provisioned retention expire naturally. No ALTER on the reopened fixture.
    awaitUntil(120, 1) {
        (sql("SELECT count(*) FROM reader_resume_period@incr('incrementType'='DETAIL')")[0][0] as long) == 0L
    }
    test {
        sql """SELECT k,v FROM reader_resume_period@incr('incrementType'='DETAIL',
               'periodId'='${period}','startTso'='${end}') ORDER BY k"""
        exception expired
    }
}

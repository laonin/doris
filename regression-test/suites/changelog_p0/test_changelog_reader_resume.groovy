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
    boolean splitRead = stage in ["save-old-split", "reopened-split"]
    assertTrue(splitRead || (stage in ["save", "resume", "save-old", "reopened"]))
    assertFalse(isCloudMode(), "Use a disposable integrated cluster")
    boolean exact = splitRead || (stage in ["save-old", "reopened"])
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

    // Opt in with save-old-split, then reopened-split on the same externally reopened
    // reader_resume_period(k INT, v INT). Use two RANGE(k) partitions (<100, <200)
    // and HASH(k) BUCKETS 2. Insert only (2,20) during the gap, as for reopened.
    // Pass BOTH logged DORIS_READER_CURSOR and DORIS_READER_LAYOUT to the second run.
    // Table ID and period inputs are the usual exact-stage variables above.
    def layout = []
    if (splitRead) {
        def partitions = sql_return_maparray("SHOW PARTITIONS FROM ${tbl}")
        assertEquals(2, partitions.size())
        partitions.each { part ->
            String name = part.PartitionName.toString()
            assertTrue(name ==~ /[A-Za-z_][A-Za-z_0-9]*/)
            long partId = part.PartitionId as long
            assertTrue(partId > 0)
            assertEquals(2, part.Buckets as int)
            String clause = "PARTITION (`${name}`)"
            def replicas = sql_return_maparray("SHOW TABLETS FROM ${tbl} ${clause}")
            // SHOW TABLETS returns one row per replica. Read each logical tablet once.
            def ids = { boolean companion ->
                def tablets = replicas.findAll { it.IsChangelog.toString() == companion.toString() }
                        .collect { it.TabletId as long }.unique().sort()
                assertEquals(2, tablets.size())
                assertTrue(tablets.first() > 0)
                return tablets
            }
            layout.add([name: name, partId: partId, clause: clause, base: ids(false), logIds: ids(true)])
        }
        layout.sort { it.partId }
        assertTrue(layout[0].partId != layout[1].partId)
        assertEquals(8, layout.collectMany { it.base + it.logIds }.toSet().size())
    }
    if (stage == "save-old" || stage == "save-old-split") {
        // An empty table with the same ID can belong to a later recording period.
        // Verify the confirmed activation before inserting the first checkpoint row.
        def jobs = sql_return_maparray("SHOW ALTER TABLE COLUMN WHERE TableName = '${tbl}'")
                .findAll { it.TableName == tbl && it.IndexName == "CHANGELOG" }
        assertEquals(1, jobs.size())
        def job = jobs[0]
        assertEquals("FINISHED", job.State)
        assertEquals(period, job.JobId as long)
        String prefix = "ACTIVE period ${period} start TSO "
        assertTrue(job.Msg?.startsWith(prefix) == true)
        String observed = job.Msg.substring(prefix.length()).split(", ", 2)[0]
        assertTrue(observed ==~ /[1-9][0-9]*/ && observed.isLong())
        long recordingStart = observed.toLong()
        assertTrue(recordingStart < Long.MAX_VALUE)
        test {
            sql "SELECT k,v FROM reader_resume_period ORDER BY k"
            result([])
        }
        sql "INSERT INTO reader_resume_period VALUES (1,10)"
        long first = commit(1)
        assertTrue(first >= recordingStart)
        long next = Math.addExact(first, 1L)
        test {
            sql """SELECT k,v FROM reader_resume_period@incr('incrementType'='DETAIL',
                   'periodId'='${period}','startTso'='${first}','endTso'='${next}') ORDER BY k"""
            result([[1,10]])
        }
        logger.info("DORIS_READER_CURSOR=${id}:${period}:${next}")
        if (splitRead) {
            def groups = layout.collect { ([it.partId] + it.base + it.logIds).join(",") }
            logger.info("DORIS_READER_LAYOUT=${id}:${period}:${next}|${groups.join('|')}")
        }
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
    assertTrue(start < lower && lower < Long.MAX_VALUE)
    // Key 2 was committed during the recording gap. Fail before writing if the fixture is wrong.
    test {
        sql "SELECT k,v FROM reader_resume_period ORDER BY k"
        result([[1,10],[2,20]])
    }
    // The table ID and rows survive a restart or another recording period. Require the FE
    // to identify this exact new period and the saved cursor before either fixture writes.
    test {
        sql """SELECT k FROM ${tbl}@incr('incrementType'='DETAIL',
               'periodId'='${oldPeriod}','startTso'='${start}')"""
        exception "period_id=${period}, period_start_tso=${lower}, requested_period_id=${oldPeriod}, " +
                "start_tso=${start}, end_tso=null"
    }
    if (splitRead) {
        // Bind the old physical IDs to this exact checkpoint before writing anything.
        assertTrue(period > oldPeriod)
        String previous = System.getenv("DORIS_READER_LAYOUT")
        assertTrue(previous != null)
        def groups = previous.split(/[|]/, -1)
        assertEquals(3, groups.length)
        assertEquals(saved, groups[0])
        def oldIds = []
        layout.eachWithIndex { part, i ->
            assertTrue(groups[i + 1] ==~ /[1-9][0-9]*(,[1-9][0-9]*){4}/)
            def values = groups[i + 1].split(",").collect { Long.parseLong(it) }
            assertEquals([part.partId] + part.base, values.take(3))
            oldIds.addAll(values.drop(3))
        }
        def activeIds = layout.collectMany { it.base + it.logIds }
        assertEquals(4, oldIds.toSet().size())
        assertTrue(oldIds.intersect(activeIds).isEmpty())
        // Both commits must reach every split. A single batch cannot expose a dropped range.
        def insertBatch = { batchKeys ->
            String tuples = batchKeys.collect { "(${it},${it * 10})" }.join(",")
            sql "INSERT INTO ${tbl} VALUES ${tuples}"
            return commit(batchKeys.first())
        }
        def keys = (3..18).toList() + (103..118).toList()
        def nextKeys = keys.collect { it + 20 }
        long batchTso = insertBatch(keys)
        assertTrue(batchTso >= lower)
        long nextTso = insertBatch(nextKeys)
        assertTrue(nextTso > batchTso)
        def exactScan = { long fromTso, long untilTso ->
            """${tbl}@incr('incrementType'='DETAIL','periodId'='${period}',
                           'startTso'='${fromTso}','endTso'='${untilTso}')"""
        }
        String scan = exactScan(batchTso, Math.addExact(batchTso, 1L))
        String beforeNext = exactScan(batchTso, nextTso)
        String resume = exactScan(nextTso, Math.addExact(nextTso, 1L))
        def events = { String source ->
            sql("""SELECT k,v,__DORIS_CHANGELOG_TSO__,__DORIS_CHANGELOG_LSN__
                   FROM ${source} ORDER BY k""").collect { row -> row.collect { it as long } }
        }
        def read = { String suffix ->
            // The second commit is excluded at endTso and included at the identical startTso.
            def firstRows = events("${scan} ${suffix}")
            assertEquals(firstRows, events("${beforeNext} ${suffix}"))
            def nextRows = events("${resume} ${suffix}")
            assertFalse(firstRows.isEmpty(), "Missing first batch for ${suffix}")
            assertFalse(nextRows.isEmpty(), "Missing resumed batch for ${suffix}")
            assertTrue(firstRows.every { it[2] == batchTso })
            assertTrue(nextRows.every { it[2] == nextTso })
            return (firstRows + nextRows).sort { it[0] }
        }
        def whole = read("")
        // A multi-tablet list spanning both partitions must succeed with only current IDs.
        def allLogIds = layout.collectMany { it.logIds }
        assertEquals(whole, read("TABLET (${allLogIds.join(',')})"))
        def expected = keys.collect { [it as long, it * 10L, batchTso] } +
                nextKeys.collect { [it as long, it * 10L, nextTso] }
        assertEquals(expected.sort { it[0] }, whole.collect { it.take(3) })
        String invalid = "does not belong to the selected partitions of the current changelog period"
        def byPartition = []
        layout.eachWithIndex { part, i ->
            // A restored split can be assigned a valid new tablet while retaining its old offset.
            // Neither a new assignment nor relabeling the checkpoint may bridge the recording gap.
            String target = "${part.clause} TABLET (${part.logIds.first()})"
            test {
                sql """SELECT k FROM ${tbl}@incr('incrementType'='DETAIL','periodId'='${oldPeriod}',
                       'startTso'='${start}','endTso'='${nextTso}') ${target}"""
                exception "Changelog period mismatch. Re-snapshot"
            }
            test {
                sql "SELECT k FROM ${exactScan(start, nextTso)} ${target}"
                exception "Changelog range is outside the current recording period. Re-snapshot"
            }
            def rows = read(part.clause)
            def baseKeys = sql("SELECT k FROM ${tbl} ${part.clause} WHERE k >= 3 ORDER BY k")
                    .collect { it[0] as long }
            assertEquals(baseKeys, rows.collect { it[0] })
            byPartition.addAll(rows)
            def byTablet = []
            part.logIds.each { tablet ->
                String selector = "TABLET (${tablet})"
                def bucket = read("${part.clause} ${selector}")
                assertEquals(bucket, read(selector))
                // Compare both windows with the full raw split, independently of the INCR bounds.
                String raw = "changelog('table'='${tbl}','partition'='${part.name}','tablet'='${tablet}')"
                assertEquals(bucket, events(raw))
                byTablet.addAll(bucket)
            }
            assertEquals(rows, byTablet.sort { it[0] })
            // Keep a valid tablet in each list so silent intersection cannot pass.
            long current = part.logIds.first()
            long foreign = layout[1 - i].logIds.first()
            test {
                sql "SELECT k FROM ${scan} ${part.clause} TABLET (${current},${foreign})"
                exception "INCR tablet ${foreign} ${invalid}"
            }
        }
        assertEquals(whole, byPartition.sort { it[0] })
        long validId = layout.first().logIds.first()
        oldIds.each { retired ->
            test {
                sql "SELECT k FROM ${scan} TABLET (${validId},${retired})"
                exception "INCR tablet ${retired} ${invalid}"
            }
        }
        return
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

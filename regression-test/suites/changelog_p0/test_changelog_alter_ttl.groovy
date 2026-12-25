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

// The TTL-only path works independently of online changelog activation.
suite("test_changelog_alter_ttl") {
    if (isCloudMode()) {
        logger.info("skip test_changelog_alter_ttl in cloud mode")
        return
    }
    def feature = sql("SHOW FRONTEND CONFIG LIKE '%enable_feature_changelog'").find {
        it[0] == "enable_feature_changelog" || it[0] == "experimental_enable_feature_changelog"
    }
    if (feature == null || feature[1] != "true") {
        logger.info("skip test_changelog_alter_ttl because enable_feature_changelog is off")
        return
    }

    sql "DROP TABLE IF EXISTS test_changelog_alter_ttl FORCE"
    sql """
        CREATE TABLE test_changelog_alter_ttl (k INT NOT NULL, v INT)
        UNIQUE KEY(k)
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "enable_unique_key_merge_on_write" = "true",
            "changelog.enable" = "true",
            "changelog.need_historical_value" = "true",
            "changelog.ttl_seconds" = "86400"
        )
    """
    sql "INSERT INTO test_changelog_alter_ttl VALUES (1, 10)"
    def checkDdl = { String ttl ->
        def ddl = sql("SHOW CREATE TABLE test_changelog_alter_ttl")[0][1].toString()
        assertTrue(ddl.contains('"changelog.enable" = "true"'), ddl)
        assertTrue(ddl.contains('"changelog.need_historical_value" = "true"'), ddl)
        assertTrue(ddl.contains("\"changelog.ttl_seconds\" = \"${ttl}\""), ddl)
    }
    def tabletIds = {
        sql_return_maparray("SHOW TABLETS FROM test_changelog_alter_ttl ORDER BY TabletId").collect {
            [it.IsChangelog, it.TabletId]
        }
    }
    def positions = {
        sql """
            SELECT __DORIS_CHANGELOG_TSO__, __DORIS_CHANGELOG_LSN__
            FROM changelog("table" = "test_changelog_alter_ttl")
            ORDER BY __DORIS_CHANGELOG_TSO__, __DORIS_CHANGELOG_LSN__
        """
    }
    checkDdl("86400")
    def tableId = getTableId("test_changelog_alter_ttl")
    assertTrue(tableId > 0)
    def originalTablets = tabletIds()
    assertEquals(["false", "true"], originalTablets.collect { it[0] }.sort())
    def originalPositions = positions()
    assertEquals(1, originalPositions.size())
    def snapshotTso = originalPositions[0][0] as long
    assertTrue(snapshotTso > 0)

    sql """ALTER TABLE test_changelog_alter_ttl SET ("changelog.ttl_seconds" = "604800")"""
    checkDdl("604800")
    assertEquals(tableId, getTableId("test_changelog_alter_ttl"))
    assertEquals(originalTablets, tabletIds())
    assertEquals(originalPositions, positions())

    // A version captured under the old TTL must still reconstruct the old value after a new write.
    sql "UPDATE test_changelog_alter_ttl SET v = 11 WHERE k = 1"
    test {
        sql "SELECT k, v FROM test_changelog_alter_ttl FOR VERSION AS OF ${snapshotTso} ORDER BY k"
        result([[1, 10]])
    }
    test {
        sql """
            SELECT CAST(__DORIS_CHANGELOG_OP__ AS INT) AS op, k, v
            FROM test_changelog_alter_ttl@incr("incrementType" = "DETAIL")
            ORDER BY op, k
        """
        result([[0, 1, 10], [2, 1, 10], [3, 1, 11]])
    }
}

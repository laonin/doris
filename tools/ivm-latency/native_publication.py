# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.


"""Exercise native result, checkpoint and DETAIL visibility on a disposable classic Doris FE."""

import argparse
from contextlib import ExitStack, contextmanager
from configparser import ConfigParser
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
import base64
import json
import time
from urllib.parse import urlencode
from uuid import uuid4

import pymysql


RESULTS = """
    SELECT COALESCE(r.k, c.k), r.amount, c.epoch, c.source_offset, c.watermark, c.pending_repair
    FROM window_result r FULL OUTER JOIN checkpoint c ON r.k = c.k ORDER BY 1
"""
DETAIL = """
    SELECT k, amount, __DORIS_CHANGELOG_OP__, __DORIS_CHANGELOG_TSO__
    FROM window_result@incr('incrementType'='DETAIL') ORDER BY 4, 1, 3
"""
BLOCK_VISIBLE = "DatabaseTransactionMgr.finishTransaction.block_visible"
FAIL_COMMIT = "DatabaseTransactionMgr.commitTransaction.failed"


def query(cursor, sql, parameters=None):
    cursor.execute(sql, parameters)
    return cursor.fetchall()


def expect(label, actual, expected):
    if actual != expected:
        raise AssertionError(f"{label}: expected {expected!r}, got {actual!r}")


@contextmanager
def debug_point(port, client, point, **parameters):
    auth = base64.b64encode(f"{client['user']}:{client['password']}".encode()).decode()
    headers = {"Authorization": f"Basic {auth}"}

    def request(action, params):
        connection = HTTPConnection("127.0.0.1", port, timeout=5)
        try:
            path = f"/api/debug_point/{action}/{point}?{urlencode(params)}"
            connection.request("POST", path, headers=headers)
            response = connection.getresponse()
            status = json.loads(response.read())
            expect(f"debug point {action} HTTP status", response.status, 200)
            expect(f"debug point {action} API status", status["code"], 0)
        finally:
            connection.close()

    request("add", {"timeout": 45, **parameters})
    try:
        yield
    finally:
        request("remove", {})


def expect_error(cursor, sql, message):
    try:
        cursor.execute(sql)
    except pymysql.MySQLError as error:
        if message not in str(error):
            raise
    else:
        raise AssertionError(f"{sql}: expected error containing {message!r}")


def wait_for(label, ready):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if ready():
            return
        time.sleep(0.05)
    raise AssertionError(f"timed out waiting for {label}")


def check_publication(writer, reader, subscriber, client, http_port):
    writer.execute("""
        CREATE TABLE window_result (k INT NOT NULL, amount INT NOT NULL)
        UNIQUE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num'='1', 'enable_unique_key_merge_on_write'='true',
                    'changelog.enable'='true', 'changelog.need_historical_value'='true')
    """)
    writer.execute("""
        CREATE TABLE checkpoint (k INT NOT NULL, epoch INT NOT NULL, source_offset BIGINT NOT NULL,
                                 watermark BIGINT NOT NULL, pending_repair INT NOT NULL)
        UNIQUE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES ('replication_num'='1', 'enable_unique_key_merge_on_write'='true')
    """)
    subscriber.execute("SET enable_eventual_consistent_change = false, change_visible_timeout_ms = 1000")

    def observe(label, rows, changes):
        expect(f"{label} result and checkpoint", query(reader, RESULTS), rows)
        expect(f"{label} DETAIL", query(subscriber, DETAIL), changes)
        print(f"PASS {label}", flush=True)

    def stage(label, epoch):
        writer.execute(f"BEGIN WITH LABEL {label}")
        writer.execute("INSERT INTO window_result SELECT 1, %s", (epoch * 10,))
        writer.execute("INSERT INTO checkpoint SELECT 1, %s, %s, %s, %s",
                       (epoch, epoch * 100, epoch * 1000, epoch % 2))

    def txn_status(label):
        rows = query(reader, "SHOW TRANSACTION WHERE LABEL = %s", (label,))
        expect(f"{label} parent transaction count", len(rows), 1)
        return dict(zip((column[0] for column in reader.description), rows[0]))["TransactionStatus"]

    observe("empty fixture", (), ())
    stage("seed", 1)
    expect_error(subscriber, DETAIL, "timeout waiting previous transactions finish")
    print("PASS strict DETAIL waits for an open transaction", flush=True)
    subscriber.execute("SET enable_eventual_consistent_change = true")
    observe("seed prepared", (), ())
    writer.execute("COMMIT")
    expect("seed status", txn_status("seed"), "VISIBLE")
    before = ((1, 10, 1, 100, 1000, 1),)
    initial = query(subscriber, DETAIL)
    expect("initial DETAIL insert", tuple(row[:3] for row in initial), ((1, 10, 0),))
    observe("seed visible", before, initial)

    after = ((1, 20, 2, 200, 2000, 0),)
    stage("update_epoch", 2)
    observe("update prepared", before, initial)
    with ThreadPoolExecutor(max_workers=1) as worker:
        with debug_point(http_port, client, BLOCK_VISIBLE, value="window_result"):
            commit = worker.submit(writer.execute, "COMMIT")
            wait_for("COMMITTED transaction", lambda: txn_status("update_epoch") == "COMMITTED")
            observe("update committed with publication blocked", before, initial)

        def read_update():
            rows = query(reader, RESULTS)
            if rows == after:
                return True
            expect("result and checkpoint at publication", rows, before)
            return False

        wait_for("joint result and checkpoint visibility", read_update)
        commit.result(timeout=15)
    expect("update status", txn_status("update_epoch"), "VISIBLE")
    published = query(subscriber, DETAIL)
    expect("DETAIL insert and historical update images", tuple(row[:3] for row in published),
           ((1, 10, 0), (1, 10, 2), (1, 20, 3)))
    expect("original DETAIL entry preserved", published[:1], initial)
    expect("both update images share one TSO", published[1][3], published[2][3])
    expect("update TSO follows seed", published[1][3] > initial[0][3] > 0, True)
    observe("update visible", after, published)

    stage("explicit_rollback", 3)
    observe("rollback prepared", after, published)
    writer.execute("ROLLBACK")
    expect("rollback status", txn_status("explicit_rollback"), "ABORTED")
    observe("rollback complete", after, published)

    stage("commit_failure", 4)
    with debug_point(http_port, client, FAIL_COMMIT, execute=1):
        expect_error(writer, "COMMIT", FAIL_COMMIT)
    expect("failed commit status", txn_status("commit_failure"), "ABORTED")
    observe("failed commit", after, published)
    subscriber.execute("SET enable_eventual_consistent_change = false")
    observe("strict DETAIL after all transactions finish", after, published)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--defaults-file", required=True, help="Private [client] file with port, user and password")
    parser.add_argument("--fe-http-port", required=True, type=int, help="Loopback HTTP port of the disposable FE")
    args = parser.parse_args()
    defaults = ConfigParser(interpolation=None)
    if not defaults.read(args.defaults_file):
        parser.error("could not read --defaults-file")
    client = defaults["client"]
    database = f"native_publication_{uuid4().hex}"
    with ExitStack() as stack:
        sessions = [stack.enter_context(pymysql.connect(
            host="127.0.0.1", port=client.getint("port"), user=client["user"], password=client["password"],
            autocommit=True, connect_timeout=5, read_timeout=40, write_timeout=5,
        )) for _ in range(3)]
        writer, reader, subscriber = [stack.enter_context(session.cursor()) for session in sessions]
        ids = {query(cursor, "SELECT CONNECTION_ID()")[0][0] for cursor in (writer, reader, subscriber)}
        expect("independent sessions", len(ids), 3)
        writer.execute(f"CREATE DATABASE {database}")
        print(f"Fixture database {database}", flush=True)
        for cursor in (writer, reader, subscriber):
            cursor.execute(f"USE {database}")
            cursor.execute("SET enable_sql_cache = false, enable_query_cache = false")
        check_publication(writer, reader, subscriber, client, args.fe_http_port)


if __name__ == "__main__":
    main()

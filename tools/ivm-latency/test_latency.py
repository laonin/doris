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

import json
import sqlite3
import subprocess
import sys
import unittest
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

import probe
import workload


class WorkloadTest(unittest.TestCase):
    def test_reproducible_schedule_and_row_lifecycle(self):
        txns = list(workload.generate("trial", 300_000, 1, 2))
        self.assertEqual(txns, list(workload.generate("trial", 300_000, 1, 2)))
        self.assertEqual(len(txns), 64)
        active = {}
        probes = {}
        for txn in txns[:4]:
            for row in txn["rows"]:
                active[row["id"]] = (txn["writer"], row["group_id"])
        for slot, txn in enumerate(txns[4:]):
            self.assertEqual(txn["scheduled_ms"], 300_000 + slot * 50)
            self.assertEqual(txn["writer"], slot % 4)
            self.assertEqual(Counter(row["op"] for row in txn["rows"]),
                             {"insert": 80, "update": 15, "delete": 5})
            self.assertEqual("sample" in txn, slot >= 20)
            sample_row = txn["rows"][0]
            self.assertNotIn(sample_row["group_id"], probes)
            probes[sample_row["group_id"]] = sample_row
            hot = 0
            for row in txn["rows"]:
                row_id = row["id"]
                if row["op"] != "insert":
                    writer, old_group = active.pop(row_id)
                    self.assertEqual(writer, txn["writer"])
                    self.assertNotEqual(row_id, probes.get(old_group, {}).get("id"))
                else:
                    self.assertNotIn(row_id, active)
                if row["op"] == "delete":
                    hot += old_group < 100
                else:
                    hot += row["group_id"] < 100
                    active[row_id] = txn["writer"], row["group_id"]
                    if row is not sample_row:
                        self.assertNotIn(row["group_id"], probes)
            self.assertEqual(hot, 10)

    def test_window_boundary_uses_distinct_result_keys(self):
        seen = set()
        for txn in workload.generate("trial", 300_000, 0, 301):
            if "sample" in txn:
                pair = probe.key(txn["sample"])
                self.assertNotIn(pair, seen)
                seen.add(pair)
        self.assertEqual(Counter(window for window, _ in seen), {300_000: 6000, 600_000: 20})


class ProbeTest(unittest.TestCase):
    def test_fresh_read_waits_for_matching_values(self):
        cursor = Mock()
        cursor.fetchall.side_effect = [[], [(300_000, 100, 9, 55)]]
        sample = dict(label="tx", scheduled_ms=310_000, window_ms=300_000, group_id=100, version=9, amount=55)
        with patch.object(probe, "wall_ms", side_effect=[310_000, 310_002, 310_010, 310_012]):
            with patch.object(probe.time, "sleep"):
                capture = probe.collect(cursor, "db.mv", [sample], 2000)
        self.assertEqual(capture["results"], {"tx": {"status": "visible", "completed_ms": 310_012}})
        self.assertEqual(cursor.execute.call_args_list[0].args, (probe.CACHE_OFF,))
        self.assertEqual(cursor.execute.call_args_list[1:], [cursor.execute.call_args] * 2)
        self.assertIn("FROM db.mv WHERE (window_ms = %s AND group_id IN (%s))",
                      cursor.execute.call_args.args[0])
        self.assertEqual(cursor.execute.call_args.args[1], [300_000, 100])

    def test_new_select_reads_a_newly_published_row(self):
        with sqlite3.connect(":memory:") as db:
            db.execute("CREATE TABLE published (window_ms INTEGER, group_id INTEGER,"
                       "version INTEGER, amount INTEGER)")
            db_cursor = db.cursor()
            cursor = Mock()
            cursor.execute.side_effect = lambda sql, args: db_cursor.execute(sql.replace("%s", "?"), args)
            cursor.fetchall.side_effect = db_cursor.fetchall
            pending = {(0, 100): dict(version=9, amount=55), (1, 101): dict(version=10, amount=56)}
            db.execute("INSERT INTO published VALUES (0, 101, 9, 55)")
            self.assertEqual(probe.read_batch(cursor, "published", pending), {})
            db.execute("INSERT INTO published VALUES (1, 101, 10, 56)")
            observed = probe.read_batch(cursor, "published", pending)
            self.assertEqual(set(observed), {(1, 101)})
            self.assertEqual(observed[(1, 101)]["status"], "visible")

    def test_wrong_value_or_duplicate_is_not_visible(self):
        sample = dict(window_ms=0, group_id=100, version=9, amount=55)
        cursor = Mock()
        for rows in ([(0, 100, 8, 55)], [(0, 100, 9, 50)], [(0, 100, 9, 55)] * 2):
            with self.subTest(rows=rows):
                cursor.fetchall.return_value = rows
                self.assertEqual(probe.read_batch(cursor, "db.mv", {(0, 100): sample})[(0, 100)]["status"],
                                 "bad_read")

    def test_pending_read_expires(self):
        cursor = Mock()
        cursor.fetchall.return_value = []
        sample = dict(label="tx", scheduled_ms=1000, window_ms=0, group_id=100)
        with patch.object(probe, "wall_ms", side_effect=[1000, 1001, 1500]):
            with patch.object(probe.time, "sleep"):
                capture = probe.collect(cursor, "db.mv", [sample], 500)
        self.assertEqual(capture["results"], {"tx": {"status": "timeout"}})


    def test_correct_read_completing_after_deadline_times_out(self):
        cursor = Mock()
        cursor.fetchall.return_value = [(0, 100, 9, 55)]
        sample = dict(label="tx", scheduled_ms=1000, window_ms=0, group_id=100, version=9, amount=55)
        with patch.object(probe, "wall_ms", side_effect=[1000, 1501]):
            capture = probe.collect(cursor, "db.mv", [sample], 500)
        self.assertEqual(capture["results"], {"tx": {"status": "timeout", "completed_ms": 1501}})
        report = probe.score([sample], capture, {}, 0)
        self.assertEqual(report["counts"], {"missing_commit": 1})
        self.assertEqual(report["read_counts"], {"timeout": 1})
        self.assertEqual(report["failures"][0]["read_status"], "timeout")
        self.assertEqual(report["latency_ms"]["p99"], "infinity")


class ReportTest(unittest.TestCase):
    def fixture(self, size):
        samples = [dict(label=f"tx{i}", scheduled_ms=1000, window_ms=0, group_id=i) for i in range(size)]
        commits = {s["label"]: dict(label=s["label"], txn_id=i + 1, commit_ms=1010)
                   for i, s in enumerate(samples)}
        return samples, commits

    def test_nearest_rank_and_service_origin(self):
        samples, commits = self.fixture(100)
        capture = dict(timeout_ms=2000, results={
            s["label"]: dict(status="visible", completed_ms=1010 + i) for i, s in enumerate(samples, 1)
        })
        report = probe.score(samples, capture, commits, 1)
        self.assertEqual(report["latency_ms"], dict(p50=50, p95=95, p99=99, max=100))
        self.assertTrue(report["pass_100ms"])
        self.assertFalse(probe.score(samples, capture, commits, 2)["pass_100ms"])

    def test_150_timeouts_in_10000_fail_cli(self):
        samples, commits = self.fixture(10_000)
        results = {s["label"]: dict(status="visible", completed_ms=1060) for s in samples}
        for s in samples[-150:]:
            results[s["label"]] = dict(status="timeout")
        with TemporaryDirectory(dir=Path(__file__).parent) as directory:
            manifest, capture, source = [Path(directory, name) for name in ("manifest", "capture", "commits")]
            manifest.write_text(json.dumps(samples))
            capture.write_text(json.dumps(dict(timeout_ms=2000, results=results)))
            source.write_text("".join(json.dumps(c) + "\n" for c in commits.values()))
            cli = Path(__file__).with_name("probe.py")
            result = subprocess.run(
                [sys.executable, str(cli), "report", str(manifest), str(capture), str(source),
                 "--clock-error-ms", "0"], check=False, capture_output=True, text=True,
            )
        self.assertEqual(result.returncode, 1, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["samples"], 10_000)
        self.assertEqual(report["counts"], dict(visible=9850, timeout=150))
        self.assertEqual(report["latency_ms"], dict(p50=50, p95=50, p99="infinity", max="infinity"))
        self.assertEqual(report["failures"][0]["txn_id"], 9851)
        self.assertEqual(len(report["failures"]), 150)
        self.assertFalse(report["pass_500ms"])

    def test_missing_and_impossible_origin_fail(self):
        samples, commits = self.fixture(3)
        del commits["tx0"]
        capture = dict(timeout_ms=2000, results={"tx2": dict(status="visible", completed_ms=1000)})
        report = probe.score(samples, capture, commits, 0)
        self.assertEqual(report["counts"], dict(missing_commit=1, missing_read=1, invalid_clock_or_correlation=1))
        self.assertEqual(report["latency_ms"]["p50"], "infinity")
        self.assertFalse(report["pass_500ms"])

    def test_commit_correlation_rejects_duplicates_and_foreign_labels(self):
        samples, commits = self.fixture(2)
        with TemporaryDirectory(dir=Path(__file__).parent) as directory:
            source = Path(directory, "commits")
            source.write_text(json.dumps(commits["tx0"]) + "\n")
            self.assertEqual(probe.read_commits(source, {"tx0", "tx1"}), {"tx0": commits["tx0"]})
            for entries in ([commits["tx0"]] * 2, [commits["tx0"], dict(commits["tx1"], txn_id=1)],
                            [dict(commits["tx0"], label="another_run")]):
                source.write_text("".join(json.dumps(c) + "\n" for c in entries))
                with self.assertRaises(ValueError):
                    probe.read_commits(source, {s["label"] for s in samples})


if __name__ == "__main__":
    unittest.main()

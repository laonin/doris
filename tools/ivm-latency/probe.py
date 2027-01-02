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

"""Read published IVM rows with fresh SQL and score them against FE commit evidence."""

import argparse
import json
import re
import time
from collections import Counter, defaultdict, deque
from pathlib import Path

INTERVAL_MS = 10
CACHE_OFF = "SET enable_sql_cache=false, enable_query_cache=false"


def wall_ms():
    return time.time_ns() // 1_000_000


def key(sample):
    return sample["window_ms"], sample["group_id"]


def load_manifest(path):
    samples = json.loads(path.read_text())
    if not samples:
        raise ValueError("empty sample manifest")
    if len({s["label"] for s in samples}) != len(samples) or len({key(s) for s in samples}) != len(samples):
        raise ValueError("duplicate labels or result keys in manifest")
    return sorted(samples, key=lambda sample: sample["scheduled_ms"])


def read_batch(cursor, relation, pending):
    groups = defaultdict(list)
    for window, group in pending:
        groups[window].append(group)
    predicates = []
    params = []
    for window, group_ids in groups.items():
        placeholders = ", ".join(["%s"] * len(group_ids))
        predicates.append(f"(window_ms = %s AND group_id IN ({placeholders}))")
        params.extend((window, *group_ids))
    cursor.execute(
        f"SELECT window_ms, group_id, version, amount FROM {relation} WHERE "
        + " OR ".join(predicates),
        params,
    )
    rows = cursor.fetchall()
    completed_ms = wall_ms()
    results = {}
    for window, group, version, amount in rows:
        pair = window, group
        sample = pending[pair]
        if pair in results or (version, amount) != (sample["version"], sample["amount"]):
            results[pair] = dict(status="bad_read", completed_ms=completed_ms)
        else:
            results[pair] = dict(status="visible", completed_ms=completed_ms)
    return results


def collect(cursor, relation, samples, timeout_ms):
    cursor.execute(CACHE_OFF)
    remaining = deque(samples)
    pending = {}
    results = {}
    polls = []
    while remaining or pending:
        now = wall_ms()
        while remaining and remaining[0]["scheduled_ms"] <= now:
            sample = remaining.popleft()
            pending[key(sample)] = sample
        for pair, sample in list(pending.items()):
            if now >= sample["scheduled_ms"] + timeout_ms:
                results[sample["label"]] = dict(status="timeout")
                del pending[pair]
        tick = time.monotonic_ns()
        if pending:
            observations = read_batch(cursor, relation, pending)
            polls.append(dict(start_ms=now, cost_us=(time.monotonic_ns() - tick) // 1000,
                              batch_size=len(pending)))
            for pair, observation in observations.items():
                sample = pending.pop(pair)
                if (observation["status"] == "visible"
                        and observation["completed_ms"] > sample["scheduled_ms"] + timeout_ms):
                    observation["status"] = "timeout"
                results[sample["label"]] = observation
        delay = INTERVAL_MS / 1000 - (time.monotonic_ns() - tick) / 1_000_000_000
        if delay > 0 and (remaining or pending):
            time.sleep(delay)
    return dict(results=results, polls=polls, timeout_ms=timeout_ms)


def read_commits(path, labels):
    commits = {}
    txn_ids = set()
    with path.open() as source:
        for line in source:
            entry = json.loads(line)
            label, txn_id, stamp = entry["label"], entry["txn_id"], entry["commit_ms"]
            if label not in labels or label in commits or txn_id in txn_ids:
                raise ValueError(f"unknown or duplicate commit correlation for {label}")
            if type(stamp) is not int or stamp <= 0 or type(txn_id) is not int or txn_id <= 0:
                raise ValueError(f"expected positive integer FE commit_ms and txn_id for {label}")
            commits[label] = entry
            txn_ids.add(txn_id)
    return commits


def score(samples, capture, commits, clock_error_ms):
    points = []
    failures = []
    counts = Counter()
    read_counts = Counter()
    for sample in samples:
        label = sample["label"]
        commit = commits.get(label)
        observation = capture["results"].get(label, {})
        read_status = observation.get("status", "missing_read")
        read_counts[read_status] += 1
        status = read_status
        latency = float("inf")
        if status == "visible" and commit is not None:
            elapsed = observation["completed_ms"] - commit["commit_ms"]
            if elapsed < 0:
                status = "invalid_clock_or_correlation"
            elif (elapsed > capture["timeout_ms"]
                  or observation["completed_ms"] > sample["scheduled_ms"] + capture["timeout_ms"]):
                status = "timeout"
            else:
                latency = elapsed
        if commit is None and status != "bad_read":
            status = "missing_commit"
        counts[status] += 1
        if status != "visible":
            failures.append(dict(label=label, window_ms=sample["window_ms"], group_id=sample["group_id"],
                                 txn_id=commit["txn_id"] if commit else None,
                                 commit_ms=commit["commit_ms"] if commit else None,
                                 completed_ms=observation.get("completed_ms"), status=status,
                                 read_status=read_status))
        points.append(latency)
    points.sort()
    stats = {f"p{p}": points[(p * len(points) + 99) // 100 - 1] for p in (50, 95, 99)}
    stats["max"] = points[-1]
    valid = counts["visible"] + counts["timeout"] == len(points)
    return dict(samples=len(points), counts=dict(counts), read_counts=dict(read_counts), failures=failures,
                latency_ms={k: "infinity" if v == float("inf") else v for k, v in stats.items()},
                clock_error_ms=clock_error_ms,
                pass_500ms=valid and stats["p99"] + clock_error_ms <= 500,
                pass_100ms=valid and stats["p99"] + clock_error_ms <= 100)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    live = commands.add_parser("collect")
    live.add_argument("manifest", type=Path)
    live.add_argument("relation", help="Qualified database.published_view")
    live.add_argument("--client-file", required=True, help="Existing MySQL client option file")
    live.add_argument("--host", help="FE host when omitted from the client file")
    live.add_argument("--port", type=int, help="FE query port when omitted from the client file")
    live.add_argument("--user", help="MySQL user when omitted from the client file")
    live.add_argument("--timeout-ms", type=int, default=2000)
    report = commands.add_parser("report")
    report.add_argument("manifest", type=Path)
    report.add_argument("capture", type=Path)
    report.add_argument("commits", type=Path)
    report.add_argument("--clock-error-ms", type=int, required=True)
    args = parser.parse_args()
    samples = load_manifest(args.manifest)
    if args.command == "collect":
        import pymysql

        if not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*\.[A-Za-z_][A-Za-z_0-9]*", args.relation):
            parser.error("expected an unquoted database.relation")
        if args.timeout_ms < 500:
            parser.error("--timeout-ms must be at least 500")
        relation = ".".join(f"`{part}`" for part in args.relation.split("."))
        with pymysql.connect(read_default_file=args.client_file, host=args.host, port=args.port or 0,
                             user=args.user, autocommit=True,
                             read_timeout=args.timeout_ms / 1000) as connection:
            with connection.cursor() as cursor:
                if wall_ms() > samples[0]["scheduled_ms"]:
                    parser.error("connect before the first measured slot")
                result = collect(cursor, relation, samples, args.timeout_ms)
    else:
        if args.clock_error_ms < 0:
            parser.error("--clock-error-ms must be nonnegative")
        commits = read_commits(args.commits, {s["label"] for s in samples})
        result = score(samples, json.loads(args.capture.read_text()), commits, args.clock_error_ms)
    print(json.dumps(result, allow_nan=False))
    return int(args.command == "report" and not result["pass_500ms"])


if __name__ == "__main__":
    raise SystemExit(main())

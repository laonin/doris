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

import argparse
import json
import random
import sys
from pathlib import Path

WINDOW_MS = 300_000
STEP_MS = 50
WRITERS = 4
HOT_GROUPS = 100
GROUPS = 10_000
SEED = 42
PROBES_PER_WINDOW = WINDOW_MS // STEP_MS


def generate(run, start_ms, warmup_seconds, seconds):
    """Yield transactions with an embedded expectation for each measured probe."""
    rng = random.Random(SEED)
    next_id = 0

    def allocate_id():
        nonlocal next_id
        next_id += 1
        return next_id

    def row(op, row_id, group, event_ms, version=0, amount=None):
        return dict(op=op, id=row_id, group_id=group, event_ms=event_ms,
                    version=version, amount=rng.randint(1, 10_000) if amount is None else amount)

    # Seed the rows used for the first updates and deletes outside all measured windows.
    pools = []
    for writer in range(WRITERS):
        hot = [allocate_id() for _ in range(2)]
        cold = [allocate_id() for _ in range(18)]
        pools.append((hot, cold))
        rows = [row("insert", k, rng.randrange(HOT_GROUPS), start_ms - WINDOW_MS) for k in hot]
        rows += [row("insert", k, rng.randrange(HOT_GROUPS, GROUPS), start_ms - WINDOW_MS) for k in cold]
        yield dict(label=f"{run}_seed_{writer}", writer=writer, rows=rows)

    window = None
    for slot in range((warmup_seconds + seconds) * 20):
        event_ms = start_ms + slot * STEP_MS
        window_start = event_ms // WINDOW_MS * WINDOW_MS
        if window != window_start:
            window = window_start
            groups = list(range(HOT_GROUPS, GROUPS))
            rng.shuffle(groups)
            reserved, background = groups[:PROBES_PER_WINDOW], groups[PROBES_PER_WINDOW:]

        writer = slot % WRITERS
        label = f"{run}_{slot:08d}"
        version = slot + 1
        group = reserved[(event_ms - window) // STEP_MS]
        probe = row("insert", allocate_id(), group, event_ms, version)
        rows = [probe]
        hot, cold = pools[writer]
        # 80 inserts (including the probe), 15 updates, and 5 deletes.
        # Each transaction has 8 hot inserts, 1 hot update and 1 hot delete.
        for previous, candidates, inserts, updates, deletes in (
            (hot, range(HOT_GROUPS), 8, 1, 1),
            (cold, background, 71, 14, 4),
        ):
            rows.extend(row("update", k, rng.choice(candidates), event_ms)
                        for k in previous[:updates])
            rows.extend(dict(op="delete", id=k) for k in previous[updates:updates + deletes])
            new_ids = [allocate_id() for _ in range(inserts)]
            rows.extend(row("insert", k, rng.choice(candidates), event_ms) for k in new_ids)
            previous[:] = new_ids

        tx = dict(label=label, writer=writer, scheduled_ms=event_ms, rows=rows)
        if slot >= warmup_seconds * 20:
            tx["sample"] = dict(label=label, scheduled_ms=event_ms, window_ms=window,
                                group_id=group, version=version, amount=probe["amount"])
        yield tx


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", required=True, help="Unique short label prefix for this run")
    parser.add_argument("--start-ms", type=int, required=True, help="First warmup slot in Unix ms")
    parser.add_argument("--warmup-seconds", type=int, default=600)
    parser.add_argument("--seconds", type=int, default=1800)
    parser.add_argument("--manifest", type=Path, required=True)
    args = parser.parse_args()
    if not args.run.isascii() or not args.run.isalnum() or len(args.run) > 48:
        parser.error("--run must be 1–48 ASCII letters or digits")
    if args.start_ms < WINDOW_MS or args.start_ms % WINDOW_MS:
        parser.error("--start-ms must be a positive five-minute UTC boundary")
    if args.warmup_seconds < 0 or args.seconds <= 0:
        parser.error("expected nonnegative warmup and positive measurement duration")

    samples = []
    for tx in generate(args.run, args.start_ms, args.warmup_seconds, args.seconds):
        sample = tx.pop("sample", None)
        if sample is not None:
            samples.append(sample)
        print(json.dumps(tx, separators=(",", ":")))
    sys.stdout.flush()
    with args.manifest.open("x") as output:
        json.dump(samples, output, separators=(",", ":"))
        output.write("\n")


if __name__ == "__main__":
    main()

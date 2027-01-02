<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Continuous window IVM latency probe

Generate a fixed transaction stream and check when fresh Doris queries first
return the correct provisional window result. The live operator supplies the
disposable cluster, transaction writer, published IVM relation, and export of
FE commit evidence. Generation only writes local data files.

```sh
python3 workload.py --run trial01 --start-ms "$START_MS" --manifest samples.json > workload.jsonl
```

Choose a unique alphanumeric run prefix and a five-minute UTC boundary in
Unix milliseconds. Defaults are 600 seconds of warmup and 1,800 seconds of
measurement. Use `--warmup-seconds 0 --seconds 1` for a small inspection file.

Commit and publish the first four bootstrap transactions before the schedule.
For each later line, apply all operations in **one** transaction using its
`label`, `writer` (source partition 0–3) and `scheduled_ms`. Use `id` as the
base primary key, replace fields on update, and delete by key. Preserve
per-writer order and record actual submission times and returned transaction
IDs. Start from an empty dataset. The plan has 20 transactions/s across four
writers, with 80 inserts, 15 updates and 5 deletes per transaction. Exactly 10
operations per transaction address hot groups 0–99. With seed 42 and 10,000
groups, the plan reserves one cold group per slot in each aligned five-minute
window for an immutable probe. That reservation changes the per-window
cold-key distribution. Each probe counts toward the 100 operations.

## Collect and score

Expose `window_ms` (UTC start in Unix milliseconds), `group_id`, `version`
(MAX of source version) and `amount` (SUM of source amount) as integer-valued
columns over the actual published result. Use a five-minute TUMBLE or
five-minute HOP with one-minute step. The probe checks the aligned start for
HOP. Reconcile all window starts and non-probe rows against a fixed snapshot
separately.

Start with the existing PyMySQL client and a locally configured MySQL client
option file before the first measured slot. When the file omits connection
details, pass `--host`, `--port` and `--user` to `collect` as needed. Keep
credentials in the client file.

```sh
python3 probe.py collect samples.json ivm_db.published_window --client-file "$CLIENT_FILE" > capture.json
python3 probe.py report samples.json capture.json commits.jsonl --clock-error-ms "$CLOCK_ERROR_MS" > report.json
```

The collector uses autocommit, disables SQL and query caches, and issues new
batched SELECTs targeting 10 ms intervals while probes are pending. Empty
results remain pending. Wrong values and duplicate rows fail the run. A
connection or query error stops collection with a nonzero exit.

Export each measured base transaction as one JSON line of the form
`{"label":"trial01_00012000","txn_id":123,"commit_ms":1798877400042}`.
Join each writer label and transaction ID to its actual FE transaction
record. The timestamp is the millisecond value of
`TransactionState.getCommitTime()` aligned to the probe clock. Preserve the
source export and producer identity. Seconds-only displays, client timestamps
and publish timestamps cannot supply this input. Unexpected or duplicate
labels and duplicate transaction IDs are rejected. Missing records count
against the manifest population.

Collection ends a sample's search 2,000 ms after its scheduled slot by default.
A correct response completing after that deadline or more than that timeout
after actual commit counts as a timeout. A response before commit is invalid.
The report uses query fetch completion as the endpoint. It reports P50, P95,
P99 and maximum in milliseconds. Nearest rank includes the entire manifest,
with missing, timed-out and invalid samples contributing `"infinity"`. Failure
records include the label and available transaction metadata. The report
preserves readback statuses and counts independently of missing commit
evidence. Target flags
require complete evidence and compare P99 plus the supplied clock error
bound with 500 ms and 100 ms. The report exits 1 when the 500 ms flag fails.
Whole-run acceptance also requires the live protocol's validity checks.

## Local tests

```sh
cd tools/ivm-latency
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest -v
```

The suite checks reproducible row lifecycles, window keys, fresh readback and
wrong values, commit correlation, and nearest rank. In the CLI case with
9,850 results at 50 ms and 150 timeouts, P99 is `"infinity"` and the 500 ms
target fails. Local fixtures and SQLite verify the tooling logic. Live Doris
compatibility, commit extraction, clock alignment, and latency remain to be
checked on a cluster.

## Native result and checkpoint publication regression

Run this on a disposable, network-isolated shared-nothing Doris instance with
one FE and one BE, changelog enabled, and the FE started with
`enable_debug_points = true`. The commit failure injection can affect any
commit on that FE while armed. Give the test exclusive use of the instance.
Use a private INI file with a `[client]` section and unquoted `port`, `user`
and `password` entries for a local FE administrator. Both clients connect on
loopback. Each invocation creates and retains a fresh fixture database.

```sh
python3 tools/ivm-latency/native_publication.py \
    --defaults-file "$CLIENT_FILE" --fe-http-port "$FE_HTTP_PORT"
```

The writer uses two `INSERT ... SELECT` statements in one native transaction
in the same database. A second connection reads the two tables in one SQL
statement so a result and checkpoint mismatch fails the test. A third
connection reads the result table's own `DETAIL` changelog. Strict DETAIL can
wait for an open transaction and reach its visibility timeout. The test uses
eventual-consistent DETAIL to inspect only currently visible rows while a
transaction is open or publication is paused. It checks strict DETAIL again
when all transactions have finished. The update must produce the before and
after images at the same TSO. Explicit rollback and an injected parent COMMIT
failure must preserve the previous result, checkpoint and changelog.

### Applicability to incremental MTMV

The regular incremental refresh in `IvmIncrRefreshManager` builds a
single-target `InsertIntoTableCommand` under the internal MTMV context.
`InsertIntoTableCommand` can choose `OlapTxnInsertExecutor` with an active
transaction, which makes it a candidate for a coordinator that stages both
writes in the same transaction. The existing refresh uses
`OlapInsertExecutor` to commit its result directly. Its stream updates travel
with that commit and the classic transaction manager advances those offsets
at `COMMITTED`, before table visibility. Those offsets alone cannot serve as
the jointly visible checkpoint tested here. Internal refresh authorization,
stream-offset checks and the sink's hidden-column and delete semantics still
need to be exercised end to end. Complete and partition refresh use
`UpdateMvByPartitionCommand` and the overwrite path, which requires separate
validation.

The fixture verifies the native publication path on ordinary merge-on-write
tables in one shared-nothing FE and BE. Activation of continuous MTMV requires
live evidence for the integrated sink and subscriber. The fixture leaves
multi-FE replay, multi-BE failures, writer fencing, retry after a lost COMMIT
response and cross-statement snapshot consistency outside its coverage.

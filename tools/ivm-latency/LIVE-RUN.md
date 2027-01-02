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

# Live measurement protocol

Use the [workload and collector](README.md) on an isolated test cluster. Freeze
the following inputs before collecting results, and retain the raw artifacts
for each round.

- Git revision and build type, hardware and WSL quotas, FE/BE counts and hosts,
  replication, disks, network, background activity, and session settings.
- Four writers and source partitions, 20 transactions/s, 100 rows/transaction,
  seed 42, 10,000 groups, 10% of operations on the hottest 1%, and
  80% insert, 15% update, 5% delete. Record the workload and manifest hashes.
- TUMBLE 5 minutes and HOP 5 minutes with 1-minute step. Set out-of-order bound
  D to 30 seconds, grace G to 2 minutes, idle threshold I to 1 minute, and
  maximum future skew F to 5 minutes. Save the effective values and SQL.
- Confirm catch-up before warmup. Warm up 10 minutes and measure 30 minutes.
  Capture three separate rounds for each window, native first and then
  continuous. Run the no-view write control with equivalent resources,
  source data and schedule. Report overload, lateness, recovery and backfill
  separately.

## Before evaluating latency

1. **Clock alignment.** Take synchronization readings for the probe host and
   each FE that actually records commits, before, during, and after the run.
   Record the clock source, sampled offsets, uncertainty, resolution and drift
   or step evidence. If using clock samples from the actual FE, bracket each
   sample with probe times and include the full uncertainty of that bracket.
   Confirm where any sampled clock expression executes. Build a conservative
   bound for the difference between the FE commit timestamp and the probe
   completion timestamp, including timestamp granularity. Round up to
   milliseconds and pass it to `--clock-error-ms`. An unbounded offset, clock
   step, lost precision, or unknown commit producer invalidates the timing.
2. **Query overhead.** Confirm the direct readback plan and cache settings.
   In a separate calibration interval, issue the same SELECT shape with
   representative batch sizes against already-published rows. Report query
   round-trip cost and probe-host utilization. During the timed run, retain
   `capture.json` and summarize its `polls[].cost_us`, `start_ms`, and
   `batch_size`. Report P50/P95/P99/max of poll cost and active-poll gaps
   (exclude separately identified idle periods with no pending keys), plus
   active batch-size trend. Compare with the 10 ms target and assess the
   read load with a comparable probe-disabled interval. Query cost belongs
   in the visibility latency. Mark the round invalid if the probe cannot keep
   pace under the frozen criteria or materially distorts the workload.
3. **No-view write baseline.** Replay the same writer schedule and base-table
   settings with no view and no view probe. Capture actual send times, server
   commit times and IDs, and client response times. Report committed
   transactions/s and rows/s, failed writes, schedule slippage, and
   submit-to-commit and submit-to-ack latency distributions separately.
   Capture CPU, memory, disk writes, compaction/version growth and backlog
   for the control and the view runs. Clock calibration also applies to the
   cross-host submit-to-commit measurement.
4. **Round validity.** Preserve exact label-to-transaction correlation and
   check the achieved ingest rate, schedule slippage, clock bound, and active
   poll cadence against thresholds chosen before running. Retain the observed
   and expected sample counts and timeout/source positions. Reconcile every
   result against a fixed base snapshot and verify backlog drains. Wrong
   results, missing evidence, sustained backlog, or a failed reconciliation
   invalidate acceptance. A percentile flag alone cannot validate a round.

## Per-round report template

| Field | Record |
| --- | --- |
| Run identity | Mode, window, replicate, start/stop UTC, code/build, resource and SQL configuration |
| Reproducibility | Workload parameters, manifest hash, writer loss/slippage, source export and provenance |
| Clock | FE and probe clock sources, offset samples and uncertainty, drift/steps, bound in ms |
| Probe | Poll cost and active poll gap P50/P95/P99/max, batch sizes, resource impact |
| Provisional visibility | P50/P95/P99/max in ms, full sample count, missing, wrong, timeout labels and transaction IDs |
| Correctness and backlog | Fixed-snapshot comparison, covered windows, backlog trend and drain |
| Write cost | No-view and view ingest rates, write failures, submit-to-commit and submit-to-ack percentiles, resource deltas |
| Other latency | Window finalization, backfill and downstream apply, with their own timestamps and distributions |
| Disposition | Round validity and reason, P99 ≤ 500 ms, P99 ≤ 100 ms, unmeasured fields |

This protocol is preparation for live execution. Calibration, baseline capture
and performance numbers require operator measurements.

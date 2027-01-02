# Continuous window IVM CREATE preview

The native CREATE analyzer recognizes the opt-in settings below. An otherwise valid definition reaches
the `Continuous window IVM activation is unavailable` error before the MV or any source stream is created.
The error identifies the first failed runtime check. The writer accepts one integral or bounded
VARCHAR group key. SQL activation requires a durable source boundary, complete history and compatible
backends. A successful preview checks the query shape but cannot certify these requirements.

### Native execution status

The internal refresh owner can start with a pristine, separately provisioned test view and a source
that recorded changes from creation. It witnesses every empty companion after draining earlier
transactions, binds the source identity and leader term, then reads exact DETAIL intervals. Public
INCR queries cannot resume from period zero using a bare timestamp or numeric offset. Losing the
in-memory witness requires a new bootstrap. Never reset a consumed table to recreate this proof.

The first batch must produce at least one result. Subsequent batches can publish a metadata-only
change. A timer checks for a missed commit notification. An unconfirmed transaction stops the owner
and leaves its last acknowledged snapshot available for diagnosis. After a read exceeds the image
cap, the owner stops before publishing anything from that read. A smaller complete interval or more
capacity is required for recovery.

The examples below run only the preview. They do not provision a refresh owner. Persistent scheduling,
an initial snapshot of a populated source, and recovery after losing the owner remain required for
SQL activation.

Existing asynchronous materialized views can omit the namespace or specify
`"ivm_window.enabled" = "false"` by itself.

## Supported definition

| Part | Validation |
| --- | --- |
| Refresh | `REFRESH INCREMENTAL ON COMMIT` with fallback disabled. |
| Source | One permanent internal merge-on-write OLAP base table with DETAIL-compatible row changelog and `changelog.need_historical_value=true`. FE table streams must be enabled. |
| Event time | A direct, non-nullable `DATETIMEV2(3)` source column. Declare that values are UTC with `time_zone = UTC` (also accepts `Z` and `+00:00`). Doris DATETIMEV2 carries no time zone. |
| Grouping | Group by the event-time column and optionally direct dimension columns of integer, boolean, DECIMAL, CHAR, VARCHAR, or date/datetime type. Project each grouping column once. |
| Projection | Include exactly one `COUNT(*)`. Optionally include one `SUM(column)` over a direct integer or DECIMAL source column. A nullable SUM input is allowed. |
| Scope | Whole table only. Filters, joins, subqueries, HAVING, grouping sets, query hints, sampling, scan restrictions, explicit MV keys, MV column lists, and MV partition clauses are outside this shape. |
| Lifecycle | The settings apply at CREATE. A different policy requires a new view generation. |

The grouped event-time projection names the window start in the window definition. Window end is start
plus the configured width. The aggregate SELECT is a binding template for the dedicated window plan.
For HOP, the plan expands each source row across its containing windows before aggregation.

All keys below use the `ivm_window.` prefix and are required when enabled.

| Settings | Values |
| --- | --- |
| `enabled`, `type` | `true` and `TUMBLE` or `HOP`. |
| `event_time_column`, `time_zone` | Event time column name and explicit UTC zone. |
| `width_ms`, `slide_ms`, `max_overlap` | Positive integers. TUMBLE uses equal width and slide. HOP requires width divisible by slide. Width divided by slide must be at most max_overlap. |
| `disorder_ms`, `max_future_ms`, `grace_ms`, `idle_ms` | Nonnegative disorder, future skew, and correction durations. Idle duration must be positive. |
| `max_batch_wait_ms`, `max_batch_images`, `max_batch_bytes`, `max_state_keys` | Positive batch wait and staging budgets plus a positive aggregate state key budget. These are inputs for the future runtime. |

## Check the definitions

In an isolated database on a build with table streams and row changelog support, create the source
and run each EXPLAIN. The preview checks CREATE on the target and SELECT on the source, validates
the window policy and query, and explains the full-source snapshot query. It scans no rows and
creates no materialized view or source stream. The HOP plan includes an `explode_numbers` expansion.

Use `EXPLAIN ANALYZED PLAN CREATE MATERIALIZED VIEW ...` to inspect the bound snapshot query.
Changing the HOP slide to 120000 fails validation because it does not divide 300000. Omitting the time
zone fails with `Continuous window policy requires ivm_window.time_zone`. Running either definition
as an ordinary CREATE reaches the activation error above.

```sql
CREATE TABLE orders (
    id BIGINT NOT NULL,
    event_time DATETIMEV2(3) NOT NULL,
    account INT,
    amount DECIMAL(12,2)
)
UNIQUE KEY (id)
DISTRIBUTED BY HASH (id) BUCKETS 1
PROPERTIES (
    "replication_num" = "1",
    "enable_unique_key_merge_on_write" = "true",
    "changelog.enable" = "true",
    "changelog.need_historical_value" = "true"
);

EXPLAIN CREATE MATERIALIZED VIEW orders_tumble
BUILD DEFERRED REFRESH INCREMENTAL ON COMMIT
PROPERTIES (
    "replication_num" = "1",
    "ivm_window.enabled" = "true",
    "ivm_window.type" = "TUMBLE",
    "ivm_window.event_time_column" = "event_time",
    "ivm_window.time_zone" = "UTC",
    "ivm_window.width_ms" = "300000",
    "ivm_window.slide_ms" = "300000",
    "ivm_window.max_overlap" = "5",
    "ivm_window.disorder_ms" = "0",
    "ivm_window.max_future_ms" = "300000",
    "ivm_window.idle_ms" = "600000",
    "ivm_window.grace_ms" = "120000",
    "ivm_window.max_batch_wait_ms" = "50",
    "ivm_window.max_batch_images" = "10000",
    "ivm_window.max_batch_bytes" = "1048576",
    "ivm_window.max_state_keys" = "100000"
)
AS SELECT event_time AS window_start, account, COUNT(*) AS n, SUM(amount) AS revenue
FROM orders GROUP BY event_time, account;

EXPLAIN CREATE MATERIALIZED VIEW orders_hop
BUILD DEFERRED REFRESH INCREMENTAL ON COMMIT
PROPERTIES (
    "replication_num" = "1",
    "ivm_window.enabled" = "true",
    "ivm_window.type" = "HOP",
    "ivm_window.event_time_column" = "event_time",
    "ivm_window.time_zone" = "UTC",
    "ivm_window.width_ms" = "300000",
    "ivm_window.slide_ms" = "60000",
    "ivm_window.max_overlap" = "5",
    "ivm_window.disorder_ms" = "0",
    "ivm_window.max_future_ms" = "300000",
    "ivm_window.idle_ms" = "600000",
    "ivm_window.grace_ms" = "120000",
    "ivm_window.max_batch_wait_ms" = "50",
    "ivm_window.max_batch_images" = "10000",
    "ivm_window.max_batch_bytes" = "1048576",
    "ivm_window.max_state_keys" = "100000"
)
AS SELECT event_time AS window_start, account, COUNT(*) AS n, SUM(amount) AS revenue
FROM orders GROUP BY event_time, account;
```

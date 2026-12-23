# Cost and data residency

## What leaves the database

- `Model.from_catalog`, `Design.validate` and ordinary `preview` inspect metadata,
  not example rows. Metadata/schema resolution can contact the caller's database.
- Frame materialization executes integrity checks and selected queries in an
  owned snapshot session. `materialize`, `to_pyarrow`, `to_pandas` and `to_polars`
  explicitly bring the selected output into the caller's Python process.
- Dataset staging retains input snapshots and bounded Arrow task artifacts in
  the owner's local filesystem, then publishes immutable tables in the owner's
  file-backed DuckDB database. Configure retention and filesystem permissions;
  these artifacts contain customer data, not just metadata.
- `Dataset.to_arrow_batches` reads the pinned generation into bounded client
  batches. Local Parquet export writes only to the explicit owner-selected path.
  It does not make an arbitrary object-storage URI a supported destination.
- Approximate quantile sidecars stream matched event values to the caller's
  DataSketches process; they are not warehouse-only aggregates. Same-connection
  duckreg is the documented aggregate-only downstream route.
- Terrine supplies no hosted row service. Optional telemetry exports only its
  documented redacted lifecycle attributes through an owner-supplied exporter;
  that exporter and its destination are the owner's responsibility. Agent row
  previews and export are separately authorized, never implied by inspection.

Catalogs, designs and owner error context can contain source names or source SQL.
Keep them within the owner's trust boundary. Agent envelopes deliberately omit
raw SQL, source snapshots and connection details; that is not permission to log
arbitrary backend exceptions or Dataset rows.

## What staging keeps

Inspect `preview(design, model).staging_footprint` before staging. Each root
lists its physical table or admitted result, logical uses, and all columns the
default capture would retain. A `check_only` root still gets copied. Aliases of
one physical root share one copy. Fact uses show the **declared** coverage;
`row_scope` describes what is copied, not which rows are known complete.

Staging copies **all rows of each selected root**, even outside the output
window or declared coverage. For a user-bound view or SQL result, it copies
all rows and columns of that result, not the underlying tables. See
[how to narrow an input](ml-staging.md#narrow-an-input-before-staging).
`described` does not authorize staging or guarantee the eventual write.
`unavailable` means staging cannot use the inspected route; `unknown` or a
`None` field means the preview cannot establish that metadata. Retained and
scan bytes stay unknown. Preview does not read source rows or create files.

| Artifact | Location and lifetime |
| --- | --- |
| Capture Parquet | Temporary transfer files; removed after copying into the input image |
| Raw snapshot | `inputs.duckdb` and its receipt under the owner's snapshot root; live run, retry, saved-plan and publication pins protect referenced inputs. Unpinned files become eligible for explicit owner GC, not automatic expiry. |
| Arrow tasks | Owner snapshot storage; bounded intermediates for execution and retry, distinct from raw input capture |
| Generation tables | Owner DuckDB database; a pinned dataset reads the recorded generation |
| Verified backup | Separate owner-selected storage and lifecycle; independent of source snapshot GC |

The snapshot root defaults to `<database-parent>/.terrine/snapshots`
and can be configured through `TERRINE_RUNTIME_SNAPSHOT_ROOT`. Explicit Parquet
exports are not capture transfers and remain at the export destination.

## Four different bounds

| Control | Bounds | Does not certify |
| --- | --- | --- |
| `Budget.max_output_bytes` | Cumulative Arrow bytes emitted by the selected output, checked before writing each export batch | Compressed Parquet size or peak query memory |
| `Budget.max_scan_bytes` with strict policy | Independently verified scan bounds/enforceable caps for every read phase | A guessed estimate derived from output size |
| Bounded Arrow batches/shards | Transfer/writer buffering | Backend query memory or total disk space |
| [`maximum_bytes_billed` on the BigQuery client](#limit-and-inspect-warehouse-queries) | Bytes billed for each statement | The total for a build, or a strict `Budget.max_scan_bytes` request |

Export manifests retain physical Parquet `byte_count` for storage and integrity;
that value does not satisfy an Arrow-output budget. A capped export replay
re-reads the pinned Arrow stream to enforce the same byte limit before returning
the verified export. An uncapped replay does not add this read.


Native DuckDB scan cost is unknown. A strict scan-byte request refuses with
`terrine.budget.scan_unknown` before integrity/source reads; use an independently
verified owner cost provider or explicitly choose non-strict scan policy after
reviewing the upstream work. Non-strict policy does not turn an unknown cost
into zero. Reducing an output limit is not a route to a strict scan guarantee.
No output limit returns truncated success.

For ordinary fixed-date or scheduled additive windows, Terrine can restrict
compatible DuckDB and BigQuery fact reads to the half-open span covering the
requested windows. It still checks each fact against its own window and runs
independent integrity checks over their original inputs. Ranked event anchors,
re-anchored windows and clocks without an exact literal comparison keep their
ordinary reads.

In Python, `preview(...).source_reads` describes each shared additive fact
read used to produce study values: the source, lowering family, applied UTC
event span (if any), and a physical partition key or the reason none was
proven. For example, a binned state panel can report separate reads for
scheduled features, period metrics and baseline features. The list does not
describe direct event queries or integrity checks. A BigQuery table natively
time-partitioned on the bound event timestamp can use the event predicate itself
to prune. Missing or changed layout metadata, ingestion-time partitions, and
separate date columns with no enforced event lineage do not prove pruning.
An old event can still arrive in a newer ingestion partition. Terrine does not
read rows to infer partition lineage or disclose these keys in agent previews.

The event span is not declared source coverage. A known partition key describes
an eligible filter, not which partitions the engine actually read, bytes
estimated or billed, or a verified bound on all study reads.

`preview(..., bounded_count=N)` is an opt-in capped diagnostic read, not a
metadata-only preview. A cap does not establish complete cohort totals, and
integrity checks can still scan upstream data. The runtime records estimates,
authorization and observed completed-artifact costs separately; absent values
remain unknown. See [runtime cost evidence](materialization-runtime.md#cost-evidence-and-scan-budgets).

Retained execution stores anchors and final results, not cumulative numeric
prefixes. Its task estimates and observed intermediate-byte counters therefore
cover only the remaining graph. This removes prefix-spool transfer/storage; it
does not certify a lower source scan bound. A reduced or no-change refresh
requires complete current-revision evidence from the exact base generation,
checked again under the dataset lease. Older/unknown evidence keeps the full
graph and its ordinary unknown-cost refusals, even with an empty ChangeSet.

## Limit and inspect warehouse queries

### Cap what a BigQuery query can bill

Set the cap, and any job labels, on the BigQuery client before you give the
connection to the Model:

```python
import ibis
from google.cloud import bigquery

client = bigquery.Client(
    project="my-project",
    default_query_job_config=bigquery.QueryJobConfig(
        maximum_bytes_billed=100 * 10**9,  # 100 GB for each statement
        labels={"team": "growth"},
    ),
)
con = ibis.bigquery.from_connection(client, dataset_id="shop")
# Pass con to Model.from_tables or Model.from_catalog as usual.
```

Every statement Terrine submits to read data keeps the cap and the labels.
Terrine ignores the client's other default job settings. A statement over the
cap fails with BigQuery's own error, and the build returns no dataset.

The cap applies to **each statement, not the whole build**. A build submits
several statements, so its total can exceed the cap. Integrity checks read an
event table's key columns over its full history, so leave room for them. To cap
Terrine separately from your other queries, give it its own client.

The cap and labels are tested offline only, not against live BigQuery.

### Find the statement that failed

When the database raises an error, you get its original exception with a note
added at the end of the traceback. This is a DuckDB example, with DuckDB's SQL
excerpt omitted:

```text
ConversionException: Conversion Error: Could not convert string 'oops' to DOUBLE when casting from source column raw
...
Terrine statement 2 (dataset rows) failed: 13,938 bytes of duckdb SQL. To see the SQL, set logging.getLogger("terrine.sql") to DEBUG and run again.
```

The note gives the statement's number, what it was for and the size of its SQL.
Terrine's own refusals have no note. BigQuery and Snowflake also keep the SQL in
their job or query history, so you may not need to run the build again.

### Log the submitted SQL

Nothing is logged by default. Turn it on with Python's standard logging:

```python
import logging

logging.basicConfig()
logging.getLogger("terrine.sql").setLevel(logging.DEBUG)
```

Each statement is logged just before it is submitted, with the same number as in
the failure note:

```text
DEBUG:terrine.sql:statement 2 (dataset rows), duckdb:
WITH ...
```

Logged SQL contains table and column names and **literal values from your
design**, such as filter values. Check where your logs go before you turn it on.
The log contains no result rows.

Two cases differ:

- **Staging:** the queries that copy its inputs, and the integrity checks on that
  local copy, are not numbered or logged. Their failures have no note.
- **Unverified backends:** statements are logged, but the text may not exactly
  match what is sent. A database error becomes a
  `terrine.backend.capability_unavailable` refusal with no note; the original
  error is its `__cause__`.

## Recovery and measured evidence

The [runtime guide](materialization-runtime.md) explains destination-scoped
request replay, retained inputs, fencing and exact-generation reads. Executed
local recovery cases live in
[publication recovery](../../integration/warehouse_execution/test_duckdb_runtime_recovery.py)
and [fresh-process dataset refresh](../../integration/warehouse_execution/test_ml_staging_exports.py).
The [benchmark guide](../../benchmarks/README.md) links bounded local compiler
measurements and the [saved local record](../../benchmarks/results/duckdb-scale-v2-small.json).
These are measured workloads, not a promise of billion-row performance. Remote
warehouse runs require owner authorization, credentials and separate measured
backend evidence; none is inferred from SQL compilation.

## Generated SQL budget and query-time targets

The scheduled scale tier ([cost budget](../../integration/test_cost_budget.py))
builds one ordinary Design per recipe over the synthetic workload at 10,000
units and 300,000 events, and a hand-written query of the same semantics
([reference queries](../../benchmarks/workloads.py)). On that workload every
window lies inside declared coverage, so completeness flags are constant; the
check asserts that each recipe returns the hand-written query's values on
DuckDB and on PostgreSQL 16. The recipe and README checks count characters in
formatted `Frame.expr` SQL. The BigQuery check instead measures UTF-8 bytes at
the owned client's submission boundary, including integrity checks and the final
guarded statement with its output limit.

| Checked budget | Ceiling |
| --- | --- |
| Recipe SQL | 30,000 characters per feature (declared features and outcomes, plus one for the measurement the recipe's shape adds) |
| README design SQL | 20,000 characters |
| 5 metrics by 10 windows, BigQuery | 1,000,000 UTF-8 bytes per submitted statement |

A size above its ceiling fails the check. The `life_table` SQL budget remains
a strict expected failure until it passes the actual budget check. Other failures
are not automatically reclassified.

BigQuery admits and submits the same compact SQL. The offline wide fixture's
guarded output statement is 549,201 bytes, down from 1,218,531 bytes with the
previous submission path. This measures SQL length, not warehouse acceptance,
bytes scanned or billing.

Query time is a tracked target, not a guarantee or a test gate: a recipe should
evaluate within 3 times (DuckDB) or 10 times (PostgreSQL 16) the time of its
hand-written query. `uv run python -m benchmarks.run_cost` prints both times and
their ratio per recipe; add `--postgres-url postgres://...` to measure a
PostgreSQL database too, in a schema it creates and drops. Each time is the
fastest of seven evaluations of the statement into a temporary table on the
server; struct columns (the `event_panel` anchor identifier) are stored as text,
since a PostgreSQL table cannot store an anonymous record. Python-side
compilation and validation are measured separately by the
[overhead benchmark](../../benchmarks/README.md#fixed-compiler-overhead).

Historical measurements from 2026-11-07 (Apple M3 Pro; DuckDB 1.5.6; PostgreSQL
16.15), before the current lowering changes; these are not current timings:

| Recipe | Features | SQL characters | DuckDB time ratio (target 3) | PostgreSQL time ratio (target 10) |
| --- | ---: | ---: | ---: | ---: |
| `time_series` | 3 | 21,555 | 2.6 | 5.8 |
| `trial_panel` | 3 | 17,922 | 4.0 | 4.6 |
| `event_panel` | 2 | 14,589 | 6.0–7.0 | 11.4–13.3 |
| `ltv` | 1 | 79,098 | 6.9 | 7.2 |
| `survival` | 3 | 65,663 | 6.3 | 21.6 |
| `life_table` | 1 | 49,345 | 3.7–4.7 | 16.3 |
| `state_panel` | 1 | 27,336 | 4.5 | 41.4 |
| `event_sequence` | 3 | 21,685 | 4.2 | 4.7 |

That historical run measured README SQL at 19,663 characters and the BigQuery
5-metric by 10-window design at 1,050,208 formatted characters.

### Current bounded comparison (2026-11-09)

The [archived compact generated SQL report](https://github.com/kylejcaron/terrine/blob/771e9d55ba62bca5b6d512f9109e598a32a0e9cd/docs/research/2026-11-09-compact-generated-sql.md)
preserves the same literal inputs, schemas and quality columns for a separate
five-repeat SQL-to-Arrow comparator, not the historical fastest-of-seven CTAS
method above. At production `24e0573`, one-thread DuckDB query/literal median
ratios are 3.459× (README), 4.412× (scaled monthly) and 1.839× (five metrics by
ten windows). Only wide meets the 3× waypoint; its public call is 30.013× the literal
query and includes additional validation, compilation and output metadata.
These are observed fixtures, not all-recipe or warehouse guarantees.

That historical selection measured:

| Consumer | Formatted characters | Ceiling | Result |
| --- | ---: | ---: | --- |
| README | 19,520 | 20,000 | Passed, unchanged actual consumer |
| `state_panel` | 18,525 | 30,000 | Passed, combined daily/state implementation |
| `ltv` | — | 30,000 | Existing strict expected failure retained |
| `life_table` | — | 30,000 | Existing strict expected failure retained |
| BigQuery 5 metrics × 10 windows | 514,334 | 1,000,000 | Passed, metadata-only compilation |

The selection reports eight passing checks and the two existing strict xfails.
Earlier failed README/state-panel budgets and their unchanged ceilings are
preserved in the research report; no new xfail or threshold waiver was used.
The private README consumer's 19,520 characters must not be inferred from the
comparator's differently formatted 19,522-byte full expression.

A separate same-source state A/B experiment before the daily changes reduced
formatted SQL from 32,387 to 22,767 characters, but increased construction and
public-call medians; overlapping query ranges establish no runtime gain.
Those timings are not measurements of the final 18,525-character combined graph.
PostgreSQL 16.15 native, forced-portable and actual public daily-boundary probes
passed locally. No new PostgreSQL performance result or live BigQuery/Snowflake
execution is claimed; metadata compilation establishes no cloud runtime parity.

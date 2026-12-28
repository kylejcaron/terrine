# Changelog

## Unreleased

- **Breaking:** `Model.from_increment` and its `terrine.increment.*` refusal codes
  are removed. It needed the `increment.semantics` module of increment 0.1, which
  increment 0.2 does not have. Use `Model.from_metric_definitions(...)` for a metrics file that
  both packages read, or `Model.from_catalog(...)` for SQL relations, historical
  properties, minimums, maximums and distinct counts. To keep existing definitions,
  save them once as a catalog with Terrine 0.1.0a6: see
  [Using Terrine with increment](docs/guides/increment-compatibility.md#if-you-used-modelfrom_increment).
- **Breaking:** the `increment` extra installs increment 0.2 (`>=0.2.0a2,<0.3`)
  instead of 0.1. Its calls are new; pass a Terrine frame to `incr.analyze` as it is.
- The package's Documentation link now opens the guides on GitHub. It pointed to
  a hosted site that was never published.

## 0.1.0a6

- Incomplete survival records now have null `duration`, `event` and
  `event_time`. Previously they published partial values, such as a negative
  duration or an event after missing history, which `values_only=True` returned
  without their completeness flags. `duration__reason` and `censor_reason`
  still say why. Life tables are unchanged: they keep partial counts and mark
  them incomplete.
- Execution revision advances from 3 to 4 for **all** definitions. Replan old
  saved requests before executing or replaying them. A refresh rebuilds instead
  of reusing a revision-3 generation. Historical generations remain readable
  with their original values.
- **Behavior change on BigQuery:** reads now keep the `maximum_bytes_billed` cap
  and the labels from the client's `default_query_job_config`. Terrine ignored
  both before. If your client already sets a cap, a query over it now fails with
  BigQuery's own error. See
  [Limit and inspect warehouse queries](docs/guides/cost-and-residency.md#limit-and-inspect-warehouse-queries).
- Builds submit fewer warehouse statements. Null and duplicate keys in an event,
  fact or roster table are checked in one query instead of several, and a check
  that several parts of a design share runs once. Counted offline for BigQuery on
  small example designs, an event panel drops from 7 statements to 4, a survival
  design from 11 to 7 and an event sequence from 13 to 6. Refusals are unchanged.
- Survival datasets now keep the same column order on every run. The columns that
  record when each feature was observed could change places between Python
  processes. Values are unchanged.
- When a warehouse query fails, the original exception now carries a note naming
  the statement that failed. Set the `terrine.sql` logger to `DEBUG` to record
  the SQL that Terrine submits.

## 0.1.0a5

- Ambiguous event-column bindings now refuse instead of silently using another
  column's values. Event sequences preserve the configured event ID and reject
  property names that would overwrite an output or its support fields.
- Execution revision advances from 2 to 3 for **all** definitions. Replan old
  saved requests before executing or replaying them. A refresh cannot reuse
  a revision-2 generation: a valid definition rebuilds; an ambiguous binding
  refuses. Historical generations remain readable with their original values.
- Training views retain shared approximate-quantile outputs when another alias
  is omitted. Dropping unusable labels counts their reasons and applies output
  row and byte budgets to the surviving rows.
- Interrupting a DuckDB capture or publication before commit releases its
  transaction for retry. Interrupting after commit leaves the generation intact.
  File-backed staging and reopening now also work when the runtime schema has
  the same name as its DuckDB catalog.
- Explicitly closing a PostgreSQL or Snowflake batch reader releases its
  cursor without waiting for garbage collection. Failed BigQuery session
  startup cleans up the private clients it acquired, not the caller's client.
- Event panels require signed 64-bit integer period indices and reference
  periods; booleans are not indices. Binned state panels with a fixed day
  boundary now export their start timestamps as UTC instants.
- The survival guide explains why `source_coverage` can refer to a unit's
  observation limit. The runtime guide distinguishes an unverifiable
  publication from a run cancelled before recovery.
- Request survival population counts or calendar contrast evidence with
  `Frame.materialize(include_population=True)`. Ordinary materialization
  does not run the additional population query.
- `terrine backup` and `terrine restore` copy one stopped, checkpointed DuckDB
  owner with its retained inputs to a new directory and verify it against a
  trusted digest. Historical receipts and saved plans resolve at the restored
  owner.
- Exact float windows, cumulative trajectories and cohort summaries on Snowflake
  no longer reach its statement timeout while compiling. Floats quantize with
  one native cast, decimals narrow by an exact NUMBER product, running totals
  are computed once, and cohort summaries read their trajectory once.

## 0.1.0a4

- Terrine submits fewer training-label queries, bounds eligible fact reads,
  and uses a more compact query for eligible LTV trajectories. Both LTV
  paths now reject a period that disagrees with the metric declaration.
- DuckDB stages anchor and Frame jobs separately, shows which inputs staging
  retains, and can skip a refresh when the owner verifies unchanged inputs.
- Use `OwnerPlanner.plan()` for built-in DuckDB jobs. It captures and pins the
  inputs or accepts an existing snapshot receipt. `plan_refresh()` keeps its
  logical schedule for custom callbacks and no longer takes `execution_mode`.
  Before upgrading, finish legacy built-in jobs saved with runtime plan
  version 3 on their original version.
- Save a bound Frame definition without staging, or reopen a trusted Parquet
  export with its typed schema and provenance, including older list columns.
- Values-only training exports omit realized, post-anchor treatment initiation
  timestamps to avoid leaking future information. Typed imports refuse
  missing or incompatible fields required by their saved metadata.
- Show static roster attribute assumptions separately from membership and
  observation bounds. Historical availability remains unknown.

## 0.1.0a3

- Install `terrine[metric-definitions]` and call `Model.from_metric_definitions(...)`
  to reuse metric YAML from Increment Metrics in a Terrine Design. Formulas
  evaluate over the selected window; roster and data completeness stay explicit.
  Existing catalogs and the `Model.from_increment(...)` bridge are unchanged.

## 0.1.0a2

### Internal aggregation

- Compile additive features, outcomes and eligibility through shared local
  multi-output window reduction in ordinary and retained execution. Collect
  dependency-ready leaves by actual origin, resolve shared/nested selectors
  once per invocation, reduce each source before cross-source ratios, and join
  each batch and its checks once at null-safe `(unit, anchor_id)` identity.
  Duplicate anchors, output order, roles, timing, availability and reasons are
  preserved; candidate validation still precedes eligibility filtering, and
  interleaved additive/nonadditive outputs retain logical refusal order. Source
  histories register at their first consuming expression, not during batch preparation.
- Require the DuckDB arithmetic witness for exact measure coefficients, not
  decimal-valued timestamp coordinates. Count-only retained plans keep native
  integer arithmetic without depending on an unrelated coefficient witness.
- Preserve exact-overflow refusals in mixed native/exact ratios by masking
  withheld zero divisors before backend division, without relabeling them as
  genuine zero denominators.
- Choose raw contributions for single, relative, partial-day or unproven origins;
  repeated declaration-proven aligned fixed/scheduled origins can share
  noncumulative unit/day payloads. Primitive-specific masks precede numerical
  conversion, checks and sums, including in unused gaps or buckets needed only
  by another count. Raw/day inputs share contribution reduction and finalization
  without lifetime prefixes, a persisted summary cache or a public strategy knob.
- Ordinary native sums use selected backend binary64 contributions, so excluded
  large history no longer erases a small recent window. Rounding, order
  dependence, underflow and backend arithmetic errors remain possible; there is
  no magnitude certificate or universal relative-error bound. Selected nonfinite
  inputs and returned nonfinite results still refuse. Exact coefficient domains,
  per-input scale-9 float quantization, checked output narrowing and
  `below_resolution` notes remain intact. Nonadditive/selector algorithms and the
  separate cumulative/cohort magnitude, quotient, product and underflow
  safeguards are unchanged.
- Share independent contexts, contributions and finalizers at their named-column
  dependency depth, without a projection chain per output. Keep bounded exact
  arithmetic private to each source before independent summaries join.
- Preserve original event/filter values when a physical column is named
  `local_day`, fixed-offset/pre-epoch nanosecond bucket membership, and exact
  half-open bounds at finite timestamp endpoints. Unused timestamps become typed
  NULLs before local-day conversion; exact consumption masks still exclude gaps.
  DuckDB mixed naive/aware comparisons use exact timestamp parts, and
  microsecond extraction uses native epoch ticks rather than calendar
  differences, avoiding overflow or loss of adjacent endpoint instants.
- Reuse prepared exact timestamp keys and compatible window contexts, and narrow
  each aggregate finalization branch to its own dependencies while preserving
  original anchor fields. Declaration-proven UTC microsecond origins can use
  DuckDB native shifted comparisons; other domains retain exact comparisons.
  Unshifted portable comparisons retain integer timestamp parts, so string
  as-of reads do not acquire an unrelated decimal-arithmetic admission requirement.
- The metadata-only BigQuery five-metric, ten-window SQL budget now passes its
  existing 1,000,000-character ceiling; live cloud execution is not inferred.
- Compact daily envelope masking with guarded native keys or exact integer
  timestamp parts, retaining nanosecond/pre-epoch ordering and wide-endpoint
  fallback. Finite point-only normalization never casts source clocks. Share
  compatible support/count payloads only within full membership identities;
  preserve original anchor multiplicity, availability, reasons and checks.
- Compact eligible exact scale-zero binned-state query relations while keeping
  the original scheduled and endpoint validation studies separate. Whole-day
  host-clock/count proof and the active unbounded-coefficient policy are required;
  float, bounded and other declined paths retain their original union.
- Meet unchanged README/state-panel formatted SQL budgets at 19,520/18,525
  characters in the final combined implementation; metadata-only BigQuery
  compilation measures 514,334. Local PostgreSQL and DuckDB 1.5.0 public boundary
  proofs pass without a dependency/floor change. A separate state A/B comparison
  reduces SQL compilation but increases construction/public-call medians; no
  query-runtime gain or live cloud parity is inferred from text reduction.

- `tr.preview` reports `local_event/native_float`, `local_day/native_float`,
  `local_event/exact` or `local_day/exact`, according to the declaration-derived
  input and arithmetic. Column and cohort metadata retain their arithmetic mode.

### Breaking changes

- Retained execution no longer produces or substitutes daily/prefix
  intermediates. New saved plans use envelope version 2, runtime plan
  definition version 3 and execution revision 2. Revision-1 plans cannot execute
  or replay; even no-change refresh recomputes a revision-1 generation. Historical
  plans retain original checksum verification for inspection,
  status/events/cancellation and snapshot-pin cleanup, but refuse
  execution or request-key replay with `terrine.runtime.saved_plan_mismatch`.
- Published partition schemas carry immutable execution-revision evidence,
  including plain Arrow and typed-empty output. Reduced/no-change refresh,
  replay and recovery require matching complete evidence for the exact base
  or committed generation, with fenced reuse. Unknown or older bases rebuild;
  historical final data and metadata remain readable without relabeling.
  Runtime namespaces and DatasetManifest schemas remain version 1; no runtime
  schema upgrade is required.
  Verified no-change dataset refreshes reuse the identical manifest under a
  lease without recapturing sources or applying recomputation scan checks.
  Reopening that result preserves its explicitly selected runtime namespace
  even when the environment default differs.
  Restart recovery admits stored owner, dataset-request or direct-execution
  identity under the current revision. Obsolete or unverifiable interrupted
  runs terminate with a saved-plan mismatch instead of becoming successful
  or remaining running; historical publications remain unchanged.
  Recovery and snapshot collection release active-run pins for verified obsolete
  execution identities, while missing identity, invalid publication evidence
  and ordinary retryable failures retain their input snapshots.
  Cleanup ignores unpinned failed history and shares one invocation-local
  stored-identity pass with startup recovery.
  Opaque or malformed active references are not decoded as run owners, and
  ambiguous bare/fenced references remain pinned while any owner can still run
  or retry. Exact historical run IDs remain supported even when they are JSON.

### Fixed

- Release-upgrade checks preserve declared output schemas, column order and
  values without treating compiler-only support-column order as a stored-format
  contract.

## 0.1.0a1

### Breaking changes

- Python 3.12 is the minimum supported version; CPython 3.12, 3.13 and 3.14
  are supported.
- Float sums and means use native arithmetic unless `exact=True`.
  `tr.sum`, `tr.mean`, `tr.min` and `tr.max` accept `exact=` (default
  `False`); a Catalog measure declares native float arithmetic with
  `exact: false`. Counts, distinct counts and integer or decimal values are
  always exact; `exact: false` on them refuses with
  `terrine.catalog.invalid_definition`.
- Bare nonzero integer durations are refused: use unit-bearing strings such as
  `"30d"` and `"0s"` instead of integer seconds; bare `0` remains accepted.
- `MaterializedFrame.to_arrow()` is removed: use `.to_pyarrow()`.
- `DatasetManifest.to_json()` returns JSON text, not a mapping: use
  `json.loads(manifest.to_json())` when a dictionary is needed.
- `EventAnchor(which=...)` becomes `EventAnchor(occurrence=...)`: rename the keyword.
- `TimeToEvent(event=..., exit=..., entry=...)` becomes
  `TimeToEvent(end_event=..., exit_event=..., entry_event=...)`: rename the keywords.
- `LifeTable(interval=...)` becomes `LifeTable(bin=...)`: rename the keyword.
- `StatePanel(max_periods=...)` becomes `StatePanel(periods=...)`: rename the keyword.
- `EventPanel` and `EventPanelSpec` take `period` instead of `period_seconds`:
  use a duration string such as `period="7d"`.
- `SequentialSpec` takes `anticipation` and `reference_period` instead of
  `anticipation_seconds` and `reference_period_seconds`: use duration strings
  such as `anticipation="0s"` and `reference_period="-1d"`.
- `eq(left=...)` and `Eq.left` become `eq(expr=...)` and `Eq.expr`:
  rename the keyword and attribute.
- `Coverage(through=...)` becomes `Coverage(end=...)`: rename the keyword;
  both calendar-day bounds remain inclusive.
- Design and dataset-definition documents require `schema_version: 4` and write
  durations as canonical text such as `gap: 1w` and `every: 1mo`; version 3 and
  older documents refuse: reconstruct and save the design or definition.
  Catalog documents use version 3; manifest and saved-plan outer envelopes stay
  at version 1, with version-4 nested designs and definitions.
- Design, dataset-definition and Catalog documents omit fields equal to their
  defaults (a minimal Design saves only `unit` and `anchor`), including the
  training and scoring views, split policies and winsorization records inside a
  definition, so an optional field added later keeps existing documents and
  identities. Column `transformation` metadata uses the same winsorization
  record: decode it with `Winsorization.from_record`. `spec_hash`, definition
  digests, `model_hash` and model references therefore differ from earlier
  builds; documents that spell out default values still load. The agent Design
  and definition schemas mark those fields optional, and adding the first entry
  to an omitted mapping reports the mapping's path (for example
  `/design/features`) in `changed_paths`.
- The package root is limited to the everyday workflow: import
  `DatasetDefinition`, `EventSequence`, `EventTime`, `FunnelSpec`, `SessionSpec`,
  `Treatment`, `retention`, `quantile`, `approx_quantile`, `approx_distinct`,
  `BinnedMetricState`, `StateObservations`, `StatePanel`, `CohortGrouping`,
  `CohortSpec`, `LifeTable`, `Trajectory` and `TimeToEvent` from `terrine.spec`.
  Import `Window` from `terrine.windows` and `Frame` from `terrine.frame`;
  create frames with `design.build(model)`.
- `SketchRequest` and `approx_quantile(sketch=...)` are removed: call
  `terrine.spec.approx_quantile(metric, probability, window=...)` without sketch
  settings. Approximate quantiles use the installed DataSketches t-digest with
  fixed compression 200; metadata records its version and empirical error model,
  not a guaranteed rank-error bound.
- Direct `Model(...)` construction is private: use `Model.from_tables(...)` or
  `Model.from_catalog(...)`.
- `DatasetDefinition` no longer accepts `schema_version`: omit it when constructing
  the record; serialization supplies the version.
- Records store durations as `terrine.windows.Duration` values and calendar
  steps as `terrine.windows.Months`, so `dataclasses.replace(design, unit="customer")`
  round-trips without re-encoding: read `.seconds` or `.months` for integers and
  `str()` for canonical text. Every duration parameter also accepts a `Duration`.
  `Schedule.months` is removed (`Schedule.every` is a `Duration` or `Months`), and
  `SessionSpec.gap_seconds`, `FunnelSpec.within_seconds` and
  `RetentionMetric.finite_horizon_seconds` become `gap`, `within` and `horizon`.
  `terrine.windows.seconds`, `seconds_text` and `format_duration` are removed;
  `terrine.windows.duration` returns a `Duration`.
- Catalog documents require version 3. Version 2 documents still load, with
  every measure exact and their model hash, model references and retained-snapshot
  identities unchanged. A native measure has its own identity, so switching a
  metric's mode rebuilds its persisted layers. `Catalog.model_validate` accepts
  version 3 only; load version 2 mappings with `Model.from_catalog` or load
  catalog files with `load_catalog`.
- `Events` replaces `keys=` and `values=` with one `key=` and named `metrics=`:
  declare each metric explicitly; generated metric names are removed. Labels,
  histories and events share a namespace, and `__` and `<source>_<column>`
  value-event names are reserved against conflicting declarations.
- `Model.from_tables` no longer accepts `readiness=`: declare completeness on
  each `Events.complete` and `History.complete`; `Model.from_catalog` retains
  `readiness=`.
- Unit, event and history keys must share one type family: matching dtypes, or
  integers of any width. Cast string/integer mismatches to one type before
  binding (`terrine.semantic.schema_mismatch`, `field="unit key"`).
- Metric and source filter values must match their label or column type: use
  correctly typed comparison values or cast the column before binding
  (`terrine.semantic.schema_mismatch`, `field="where"`).
- Roster attribute names must be unique and not collide with labels, events or
  history: rename conflicting declarations before binding
  (`terrine.model.invalid_binding`, `reason="name_collision"`).
- Event selectors and sequence metadata use `event`, not `fact`: rename the
  field. `Initiation` and `PersistentAdoption` no longer take `source`: pass
  the declared event or label name, whose source is resolved from the model.
- Calendar-date `Schedule.end` and `AnchorRange.end` are inclusive: account for
  the final day's anchors. Aware datetime ends remain exact exclusive instants;
  relative windows and `TimeSplit` are unchanged.
- `life_table(features=...)` becomes `life_table(group_by=...)`: rename the
  keyword. `state_panel(periods=None)` derives whole periods from the schedule;
  use an explicit count only as a cap, not permission to truncate.
- Bound descriptors and definition hashes use `time_column`, `units`, `events`,
  `unit`, `unit_columns`, `event` and `key`: update descriptor readers and
  regenerate stored feature-definition hashes and `Model.model_hash` identities.
- `terrine.model.generated_metric_collision` and
  `terrine.model.multiple_event_units` are removed: declare named metrics and
  one unit key per event source instead of relying on generated metrics or
  multi-unit event declarations.
- Invalid constructor inputs raise coded `TerrineError`, still a `ValueError`:
  catch it and inspect immutable `code` and `context` rather than relying on
  bare `TypeError`, `RuntimeError` or `FileExistsError`. Pydantic records retain
  `ValidationError`.
- DuckDB runtime prefix layers store counts as Arrow `decimal128(38, 0)`:
  read newly written layers with this version or newer; older layers still
  restore and compose.
- Runtime owner namespaces record metadata schema version 1. Databases created
  by earlier pre-releases without a version refuse with
  `terrine.runtime.schema_unsupported` (`reason="unversioned"`) before any write,
  including when reopening their datasets: stage into a new namespace or owner
  database. A database from a newer release also refuses before writes. Stored
  timestamp and column layouts are not upgraded in place.
- `Dataset`, the runtime, the CLI, panel transforms and result metadata are
  provisional.
- Stable facades expose the types named by their signatures, and signature
  checks reject unclassified Terrine types.
- Result metadata records are keyword-only; pass field names when constructing
  them.
- Recipe argument names distinguish event-panel `reference_index` from
  duration-valued trial-panel `reference_period`, and integer recipe caps use
  `max_periods`; `Frame.materialize` takes `budget` by keyword.
- Elapsed minutes are spelled `min` instead of `m`; public duration inputs that
  use `m` are refused with guidance to use `min` or calendar months `mo`.
  Schema-4 design and definition documents still read legacy `m` and save
  canonical `min`.

### Additions

- Discover every package and recipe export through `dir()`. Models, frames,
  datasets and table inputs have concise representations; windows display
  readable elapsed units.
- Read frames, `MaterializedFrame` results and `Dataset` objects with
  `to_pyarrow`, `to_pandas` and `to_polars`, with consistent dataframe views and
  dataset read budgets. `values_only=True` on pandas and Polars readers retains
  identity, role and structural values while omitting completeness, reason and
  bookkeeping columns; incomplete values remain null and Arrow stays lossless.
  Output-byte limits on collected reads apply to the final identity-ordered
  table; runtime byte observations continue to describe stored task artifacts.
- Declare static roster attributes with `UnitSource(attributes=...)` and read
  them as of t0, independently of event-table completeness.
- Use `tr.since` for elapsed time since a selected event, preserving completeness,
  selected-instant provenance and staged dataset values.
- Split mixed-kind event tables with `Events(where=...)`. Typed source filters
  apply to every event read and refuse unknown membership; unordered membership
  sets are preserved and refused as ordered range bounds.
- Model binding refuses source and roster keys of incompatible types (integer
  widths may differ, including for history lookups), and filter values that do
  not match their declared label type.
- Pass the YAML text returned by `Model.to_catalog()` directly to
  `Model.from_catalog()` for an equivalent catalog round trip.
- `EventTime` selectors accept tied timestamps when the selected value is
  independent of tie order. Anchors and event sequences without event IDs refuse
  ties with the event name and guidance to declare `event_ids`.
- Input refusals include rejected values, accepted forms, close declared-name
  suggestions and routes forward, including `Events(metrics=...)` for event
  metrics. Structured context identifies the parameter and stable reason;
  unsupported document versions include the supplied version.
  New codes cover ambiguous units (`terrine.model.ambiguous_unit`), invalid splits
  (`terrine.dataset.invalid_split`), budgets (`terrine.budget.invalid_limit`),
  runtime settings (`terrine.runtime.invalid_configuration`), exports
  (`terrine.export.invalid_input`) and simulations (`terrine.simulate.invalid_config`).
- Materialized frames and dataset reads use deterministic identity order: unit,
  snapshot time and anchor ID, followed by shape positions or periods. Life
  tables use grouping columns and time bin; event-sequence headers follow their
  events. A feature named `time_bin` does not change ordinary identity ordering.
- Supplementary output ordering follows the declared shape, so ordinary features
  named `age`, `event_period`, `period_index`, `trial_id` or `sequence_position`
  remain values rather than sorting keys, including list-valued roster attributes
  in materialized frames and staged dataset reads.
- `Design.describe(model)` lists every shape's dataframe columns and summarizes
  rows, anchors, expressions, treatment and completeness without querying source
  rows. Internal baseline and panel-start timestamps no longer leak into
  state-panel dataframes; naive source timestamps are documented as UTC instants.
- Interpret missing values through `terrine.reasons.REASONS` and discover
  package-wide refusal codes through `terrine.errors.REFUSAL_CODES`.
- Declare metrics with `tr.count`, `tr.sum`, `tr.mean` (per event or `per="day"`),
  `tr.min`, `tr.max`, `tr.count_distinct` and `tr.ratio`. Their `where=` mappings
  accept declared labels, equality, membership and ordered comparisons;
  multiple keys are a conjunction.
- Bind event-time properties with `Events(labels=...)` for filtering,
  `event_time`, `asof` and treatment. Bind as-of history with `History` using
  validity ranges or a change log.
- Bind pandas or Polars DataFrames and Arrow tables with `UnitSource`, `Events`
  and `History`. With no connection, tables stay in a private in-process DuckDB
  for materialization; durable staging, reopening and refresh require a
  file-backed DuckDB.
- Omit `unit` from recipes and `Design` for a single-unit model. Multiple units
  require an explicit choice; inferred and explicit units share dataset identity.
- Use calendar `"1mo"`, `"3mo"` and `"1y"` steps with `Schedule`, `time_series`
  and `trial_panel`. Anchors advance from the original start, clamping to
  month-end without cumulative drift. Other elapsed fields retain fixed units;
  state and calendar-comparison panels require fixed elapsed cadence.
- The API stability guide (`docs/guides/stability.md`) defines stable,
  provisional and internal APIs, the deprecation rule and which saved artifacts
  every 1.x release reads. `terrine.runtime`, `terrine.execution`,
  `terrine.agent`, `terrine.orchestration`, `terrine.adapters`,
  `terrine.export`, `terrine.simulate`, `approx_distinct`, `approx_quantile` and
  `Model.from_increment` are provisional. Signature checks use final 0.x tags
  and enforce compatibility only within the current release line.
- Save stable callable signatures in versioned release snapshots. Compatibility
  differences are reported during 0.x and enforced within the current release
  line.
- Release candidates and final tags require successful CI, PostgreSQL and scale
  checks; 0.x tags require successful CI.
- Publish a hosted documentation site with API reference pages for stable
  facades.
- Declare macOS and Linux support for Python 3.12–3.14; Parquet export and the
  owner control server provide coded refusals on Windows.
- `tr.count_distinct` accepts string, date and boolean columns as well as
  integers.
- Design predicates `tr.lt`, `tr.lte`, `tr.gte`, `tr.ne`, `tr.isin`,
  `tr.between`, `tr.any_of` and `tr.not_` join `tr.eq`, `tr.gt`, `tr.is_null`
  and `tr.all_of`. For example,
  `tr.lt(tr.agg("orders", window=("-30d", "0s")), 3)` expresses fewer than three
  orders in 30 days without a dataframe post-filter. Comparisons use the same
  operators and typed literals as `where=` filters and compile to the same
  predicate; `any_of` and `not_` follow SQL three-valued logic with the unknown
  term's reason. Their records (`Lt`, `Lte`, `Gte`, `Ne`, `IsIn`, `Between`,
  `Or`, `Not`, and now `Gt`, `Eq`, `IsNull`, `And`) are stable exports of
  `terrine.spec`, and Design documents stay at version 4 with new node tags.
- Native float sums and means are evaluated as differences of binary64 running
  sums, without `DECIMAL(38, 9)` quantization or exact backend state, and their
  generated SQL is smaller (the README design drops from about 86k to 66k
  characters). Non-finite inputs and running sums beyond binary64's range
  still refuse with `terrine.temporal.float64_precision`.
  `ColumnMeta.arithmetic` records each metric column's declared arithmetic
  (`"native"` or `"exact"`; `None` for other columns) through Arrow and JSON
  metadata; metadata saved without it reads as `None`. `tr.preview` names
  native float windows' strategies
  `sparse_day_prefix/native_float` and `sparse_event_prefix/native_float`.
- On PostgreSQL and the portable expression policy, whose float arithmetic
  raises on overflow and underflow, native sums are withheld by a magnitude
  bound once a unit's accumulated history could leave half of binary64's range,
  and means and ratios are withheld when their divisor-dependent guard allows
  a quotient to round to zero (below `2**-1020` with divisor magnitude at least
  one) or overflow (above `2**1020` with a divisor below one).
  Cohort totals and cumulative trajectory values of native metrics are bounded
  the same way. Affected windows and summaries refuse
  `terrine.temporal.float64_precision` (`bound_overflow`) instead of failing
  with a driver error; DuckDB results are unchanged. Cohort summaries record
  the value column's `arithmetic` in their metadata.
- An exact float window that discards a nonzero contribution below its `1e-9`
  resolution publishes the sum of retained contributions with
  `__reason = "below_resolution"` and `__complete` unchanged; means, ratios,
  cumulative trajectory values and complete cohort summaries carry the note.
  The numerical contract documents both arithmetic modes: the native bound
  against the history prefix (`2·n_P·2^-53·Σ_P|x|`), the exact window bound,
  and when to choose exact. PostgreSQL and the portable policy also refuse
  `bound_overflow` for histories reaching half the binary64 range, quotients
  that could round to zero (below `2^-1020` with a divisor of magnitude at
  least one) or overflow (above `2^1020` with a divisor below one), and cohort
  means whose scaled quotient or product the engine would raise on. Prefix
  state format is part of every layer identity, rebuilding earlier layers;
  portable prefix lookup aligns an unscaled anchor instant with microsecond
  state.
- Generated study SQL is smaller and faster with unchanged results: columns no
  later step reads are dropped from every nested projection, prefix lookups for
  one window join in a single chain, windows over the same anchors, bounds and
  coverage share one relation of request points, and DuckDB compares
  microsecond timestamps natively. The README design compiles to about 19.7k
  characters (from 66k); time-to-event and trial designs shrink by roughly
  three to five times. The scheduled scale tier checks each recipe's SQL size
  and results against hand-written queries of the same values (see the cost
  guide's budget table). Query-time comparisons are tracked separately; run
  `uv run python -m benchmarks.run_cost` to measure them.
- Warehouse exports retain scoring rows when there are no outcome windows.
### Fixed

- Catalog filter operators load with the minimum supported Pydantic version.
- PostgreSQL address keys (`macaddr`, `macaddr8`, `inet` and `cidr`) are read as
  text consistently across table and SQL relations, including event-panel results.
- Temporal union/window lookups refuse incompatible unit-key types with
  `terrine.compile.incompatible_unit_keys` and a route to align source key types,
  instead of exposing internal set-operation errors.
- Stored records keep the digests recorded with them: manifests, definition
  references and saved plans verify those digests by hashing the stored JSON
  rather than re-encoding the decoded object, so an encoder change cannot
  invalidate a published generation, and a loaded manifest writes back the
  stored definition its digest verifies. Reopening compares the decoded stored
  publication with the manifest as objects, so a manifest edited with `replace`
  still refuses with `terrine.dataset.invalid_generation`. Agent dataset
  references carry the recorded definition digest and the digest of the stored
  publication text.

- Refusals for registered DataFrame views and malformed materialized-frame
  metadata include actionable guidance, and wrong-typed event times and design
  units report the correct reason.
- Streamed Arrow results use a supported reader and close cleanly when
  consumption ends early; catalog serialization preserves declared list fields.
- Benchmark workload definitions use the current EventPanel `period` parameter.
- Panel transforms preserve the base design's administrative cutoff, anchor
  range and sampling policy.
- Event panels run on PostgreSQL. Their `{event_id, period}` anchor identifiers
  are anonymous records there: portable period lookup no longer casts NULL to
  a struct type PostgreSQL cannot name, anchor joins compare records directly,
  and results holding records are read in binary so the identifiers publish as
  the same Arrow struct DuckDB returns.

- PostgreSQL prefix and first-occurrence lookups use set-based union/window
  evaluation instead of correlated top-one scans. Anchor assembly uses
  hash/merge-joinable, null-preserving keys, retaining strict window boundaries,
  event tie ordering and duplicate request multiplicity. DuckDB's native lookup
  path is unchanged; portable union timelines also normalize key nullability
  and compatible integer widths without changing output key types.

## 0.1.0.dev2

### Performance

- Run a build's integrity checks, eligibility summary and output in one
  statement. Window checks are boolean flag columns of the study's audit
  relation instead of one statement per check that recomputed the metric
  from the source tables; the deferred checks form one schedule in
  registration order, folded into gate statements, and the final run's
  counts and the eligibility summary ride on the output statement as a
  one-row cross join that is decoded before the first batch leaves. Refusal
  codes, their context (`failed_count` included) and the first refusal for a
  given dataset are unchanged; an empty output still refuses a failing check
  on an excluded candidate, and `Budget.max_rows` and `max_output_bytes`
  count output rows and bytes only. On the repro (DuckDB 1.5.6; 10,000
  units, 300,000 events, ten snapshots, three metrics; Apple M3 Pro, 12
  cores) a warm build went from 14.0 s and eight statements over the source
  tables to 0.8 s and one. Designs with as-of attributes or event-history
  checks keep one statement per such check between gate statements.
  Composition for runtime staging runs the schedule once and each staging
  task reads its output with the summary alone;
  `preview(..., bounded_count=N)` still runs every check unrestricted and
  caps only its eligibility read.
- Compare DuckDB lookup timestamps natively: a microsecond cutoff and state
  are their own as-of keys, a naive side is attached to UTC explicitly so
  the session `TimeZone` cannot shift it, and a nanosecond axis keeps the
  structured order key. Hold counts in native integers there: `BIGINT` 0/1
  terms accumulated in `HUGEINT` and narrowed by `TRY_CAST`, so a count
  beyond `int64` refuses `terrine.temporal.exact_overflow` rather than
  wrapping; integer, decimal and float sums keep their `BIGNUM`
  coefficients. A window's state carries only the fields its measure reads,
  and an unfiltered measure's state no longer holds the five constant
  unknown-filter counters. PostgreSQL, BigQuery, Snowflake and the portable
  policy keep their numeric and timestamp state; their compiled statements
  change only in the gate shape, the pruned state columns and integer count
  literals.

### Documentation

- Public constructors, recipes and readers document parameters, defaults, closed
  choices and returned attributes with runnable examples. Duration syntax,
  strict as-of cutoffs, session transitions, zero-length gaps, funnel step counts,
  split fractions and uncapped budgets are explicit.
- The README builds a customer spend forecasting table directly from DataFrames,
  shows its identity-ordered output, and demonstrates leakage-safe training and
  validation splits. In-memory materialization and file-backed staging are distinct.
- Guides cover static and historical attributes, metric and filter declarations,
  catalog text round trips, calendar schedules, values-only readers, training
  sets and coded refusals.
- The library hand-off guide builds catalog-backed trial-panel grids for DoubleML,
  preserving repeated-unit clusters and distinct nullable event labels. DoWhy's
  one-row-per-unit and weight restrictions remain explicit; Terrine makes no
  causal claims.


## 0.1.0.dev1

### Backend compatibility

- Admit any other genuine Ibis backend for read-only use only after an
  explicit `allow_unverified=True` on `Model.from_catalog`, `Model.from_tables`
  or `Model.from_increment`. By default such a backend refuses with
  `terrine.backend.capability_unavailable` (`operation="query"`,
  `status="unverified"`, a route naming the flag and the verified engines)
  before its schema is read; a non-Boolean choice refuses with
  `terrine.model.invalid_binding`. Admission emits the new filterable
  `terrine.UnverifiedBackendWarning` once at the caller's line and binds
  consent to that Model, not the connection. Registered identity failures,
  raw drivers and name-only connections remain refused with or without the
  flag. The separate `GENERIC` engine record is read-only: retained input
  capture, staging, publication, published Dataset reopening, native Parquet
  unload and transaction snapshots refuse before any write, and strict scan
  budgets still refuse unknown source costs. `Catalog.dialect` keeps the
  connection's real SQL dialect; the expression policy is `generic`.
- Execute admitted reads on the caller's borrowed connection, one independent
  statement at a time: Terrine issues no transaction control, session
  settings, temporary objects, cloning or disconnection, but Ibis schema
  inspection may end an open caller transaction, so pass a connection with no
  pending writes or a dedicated read connection. The execution snapshot has
  no identity and `replay_equivalence="unverified"`. Admitted SQL and every
  compiled statement are parsed for read-only safety in the real dialect and
  fail closed with `terrine.sql.invalid_read_query`. Every SQL verification
  step on every engine (parsing, rendering, scope analysis, the PostgreSQL
  function check, the BigQuery and Snowflake routine checks and Snowflake's
  Time Travel pinning) runs on a fresh thread, whose recursion depth is
  counted separately, so a deeply nested compiled statement is verified
  whatever the caller's own stack depth without changing the interpreter's
  recursion limit, and relation discovery reads the verified scope graph
  rather than traversing nested derived tables again; a statement too deep to
  verify even then refuses with `terrine.sql.invalid_read_query` and
  `reason="too_deep_to_verify"`, never as unsafe SQL or a raw
  `RecursionError`. Unsupported primitives
  refuse with `capability_unavailable` naming the backend and operation,
  chained from the backend's exception; owned Arrow readers are released on
  exhaustion, error, early close or context closure, and a failure during
  batch consumption carries the same code.
- Run lazy scalar known-answer witnesses once per execution context, before
  any source row and only when a relation needs them; materialization and the
  bounded preview submit every relation they will run (output, audit and each
  integrity check) as soon as the study is compiled, so an unsupported
  primitive refuses before its roster and event checks scan, while an
  independent statement on an execution context is admitted when issued:
  exact decimal arithmetic
  (scale-9 low digits at a large offset, cancellation, the domain edges,
  signed quotients, both `int64` endpoints and a 38-digit coefficient), which
  refuses `operation="exact_state"` on a backend such as SQLite that stores
  decimals by affinity, and UTC wall clocks of aware-timestamp deltas at four
  instants across daylight-saving, pre-epoch and local-mean-time offsets,
  which refuses `operation="utc_wall_clock"` where Ibis lowers the delta
  through session wall clocks (PostgreSQL-family backends in a non-UTC
  session) rather than answering by the session offset. Nanosecond
  timestamps refuse the portable UTC conversions (`utc_wall_clock`,
  `utc_instant`) while the expression is built; sub-second parts keep
  nanosecond support.
- Complete the portable base expression policy used after unverified
  admission, so every study expression is an ordinary Ibis expression without
  native bindings. Float facts enter as `DECIMAL(38, 9)` state by truncating
  the backend's decimal text toward zero at nine places (`|Q9(t) - t| <
  10**-9`; magnitudes at or above `10**29` and non-finite values refuse with
  the existing `float64_precision` failures); counts and source-decimal
  coefficients stay in a separate `DECIMAL(38, 0)` domain whose literals,
  typed NULLs and narrowing bounds take the coefficient's type. Prefix
  differences leaving the fixed domain and outputs leaving their target type
  refuse with the existing codes. Accumulations are admitted only when a
  binary64 bound on their magnitudes proves the exact sum fits: with `n`
  contributing values the computed bound `B` lies within
  `e = (1 + u)(1 + γ_{n-1}) - 1` of the true magnitude sum (`u = 2**-53`,
  `γ_k = k·u / (1 - k·u)`), so a partition is admitted iff
  `B < limit · (1 - e)`, evaluated with its own rounding on the conservative
  side; otherwise its values are withheld before the backend adds them and
  every consumer of the state (sums, averages, ratios, cohort totals and
  means, cumulative trajectories) refuses with `float64_precision`
  (`bound_overflow`) for float facts or `exact_overflow` for coefficients,
  never a backend error, a narrowed value or a silent NULL. The bound is
  deliberately conservative: opposite-sign history whose magnitudes alone
  exceed the domain is refused even where the exact difference would fit.
  Exact-state ratios divide correctly rounded binary64 operands once (within
  `3.1u` before later rounding); integer quotients truncate toward zero
  through a certified decimal residual correction and are NULL beyond int64
  or for a zero divisor. Timestamps use native order, typed UTC epoch deltas
  and signed parts; fixed-offset local days and their start instants derive
  from one epoch delta and one floor quotient (`Dialect.local_day`,
  `Dialect.day_start`) with every intermediate inside `int64` at both
  endpoints under the extreme offsets, which keeps day buckets and endpoint
  alignment shallow where chained conversions would nest (registered engines
  keep their cast-based forms, compiled unchanged); the union/window as-of
  fallback, coalesced extrema and portable integer sequences are the
  defaults. Measured on DuckDB and
  PostgreSQL 16 with the policy forced: shortest round-trip float text within
  half an ulp, exact `0.1 + 0.2` and scale-2 cancellation, both signed
  `int64` quotient endpoints, and nested quotients within `8u`. Registered
  engines keep their native state and every previously refused operation
  (`exact_ratio` and `exact_is_nonfinite` on DuckDB and Snowflake; normalized
  significand division on PostgreSQL and BigQuery) through explicit
  overrides; their native conversions, refusals and session lifetimes are
  unchanged.
- Record the engine stamp on every result: required `Provenance.engine_name`
  (actual backend), `dialect` (admitted expression policy) and `engine_status`
  (its registered status), written by direct materialization, the staged
  runtime and every fixture builder, and retained through views, cohorts,
  life tables, Arrow, JSON, manifests and exports. Arrow metadata stays
  version 2 under `terrine.materialized_frame.v2` and JSON metadata version 1.
  Payloads saved before the stamp existed decode as their recorded verified
  execution dialect; a partial stamp, one contradicting the registered policy
  or the execution snapshot's backend, or an absent stamp with an unregistered
  execution backend, refuses with the new
  `terrine.metadata.invalid_engine_stamp` (`reason`, present `fields`) instead
  of acquiring verified status.
- Centralize verified engine admission, capability records and expression
  selection without changing engine execution behavior, supported builds,
  session lifetimes or connection ownership.
  Unsupported-operation refusal routes now name registered verified engines
  implementing the operation, correcting stale DuckDB/PostgreSQL-only advice;
  exact-ratio routes name PostgreSQL and BigQuery. Refusal codes and non-route
  context are unchanged.
  Admission gates and static inspection both honor the selected provider's
  effective capability evidence; unavailable dialect admission still refuses
  before materialization.
- Encapsulate native numeric types, exact arithmetic and float conversion in
  each engine's expression policy. Shared normalization retains the existing
  coefficient bounds, NULL/nonfinite flags, overflow behavior and rounding
  tolerances.
- Encapsulate timestamp precision, UTC conversion, infinity ordering and exact
  output narrowing in each engine's expression policy. Explicit timestamp
  selection also governs nested operations without changing the enclosing
  expression scope; temporal windows and cohort bucket remainders are unchanged.
- Centralize as-of joins, NULL-ignoring extrema, integer sequences and feature
  admission in the registered engine policies. Strict/inclusive cutoffs, duplicate
  requests, aliases and existing feature/build boundaries are unchanged.

### Fixed

- The registered DuckDB, PostgreSQL and Snowflake UTC conversions treated a
  naive timestamp as a value to attach UTC to, so the wall clock they returned
  was zone-aware and any date read from it followed the session time zone: the
  start of the day containing naive `2025-01-01 00:00:00` came out as
  `2024-12-31` in an `America/New_York` session. A naive value is its own UTC
  wall clock and is now returned unchanged, and a UTC-aware value is its own
  instant. Dataset features were not affected: anchors are UTC-aware and naive
  source timestamps enter through the instant conversion; the wrong answer was
  reachable only by applying the wall-clock conversion directly to a naive
  value, as endpoint alignment on naive values now does.
- Source distributions no longer include internal planning documents or local
  build and test output.

### Tests

- Centralize known-answer engine conformance cases for whole-day schedules,
  NULL-ignoring extrema, cancellation-safe float and exact decimal windows,
  UTC timestamp conversion, tied event ordering, censor times and strict as-of
  cutoffs. Run the same cases on DuckDB and live PostgreSQL. Add the day
  start of a naive timestamp in a non-UTC session, with a day-aligned feature
  over naive source events.
- Compile the same known answers with the portable base expression policy on
  each real connection under `--generic-dialect` (DuckDB by default, PostgreSQL
  with `-m postgres`), about twenty seconds per backend inside the existing
  integration and `make test-postgres` checks, and check the policy's
  numerical and relational contracts against independent oracles on both, plus
  real unregistered-backend reads and refusals on the Ibis SQLite backend.

### Documentation

- Describe the verified, opted-in unverified and refused backend tiers, the
  portable numerical contract and its admission witnesses, and the engine
  stamp in the compatibility, capabilities and public API guides. Add
  `examples/unverified_backend.py`, which opts in to the Ibis SQLite backend,
  shows the default refusal, a coded operation refusal, a real read and its
  stamp.
- Rewrite the README around a customer spend forecasting table built from
  pandas DataFrames, with the shapes Terrine builds and how to read its output.
  The first-dataset guide follows the same example.

### Public API

- `EventAnchor(..., offset="1d")` shifts analysis time zero by a non-negative
  elapsed duration for landmark datasets, including survival after a baseline
  feature period. First/nth selection and `anchor_range` retain original-event
  semantics. Nonzero offsets participate in anchor identity, provenance and
  Design hashes; zero-offset serialization and hashes remain unchanged.
  Negative offsets refuse with `terrine.design.invalid`; persisted-layer
  substitution for shifted anchors refuses before source access with
  `terrine.compile.runtime_shape_unsupported`. Recipes are unchanged.

### Breaking changes

- Constructing `Provenance` requires `engine_name`, `dialect` and
  `engine_status`; saved payloads without them still decode as their recorded
  verified execution dialect.

## 0.1.0.dev0

### Documentation

- Start the README with a runnable table-first dataset and its completeness
  columns, then choose a dataset type. Add executable feature patterns for
  rolling windows, conditional events, eligibility, as-of attributes, recency
  and Boolean labels. Keep output budgets, staging, owned inputs and development
  details in their guides.

### Public API

- Construct common dataset types with `terrine.recipes`: time series, trial
  panels, event panels, cumulative LTV, survival, life tables, state panels and
  bounded event sequences. Each returns a plain low-level `Design`, retains
  supported row/role options and refuses unsupported keywords. Life-table
  features must exactly match its explicit grouping names.
  Start with these constructors for common row meanings; the unchanged public
  Design, anchor, expression and shape API remains their full-flexibility layer.
  Constructor-first guides include equivalent low-level Designs.
  LTV requires an untransformed native metric with exactly one SUM measure;
  generated count and mean metrics are not accepted by that shape.
- Recipe examples use the same adjacent per-value completeness columns as their
  materialized datasets, including LTV values and empty event-sequence counts.
- Bind table-backed events with immutable `Events` descriptors and
  `Model.from_tables`, retaining explicit unit rosters and completeness.
  Generate event/value facts and count, sum and event-mean metrics; refuse
  ambiguous names and direct multi-unit sources to `Model.from_catalog`.
  Run `examples/table_first_dataset.py` for zero-activity roster retention,
  generated metrics, bounded materialization and event-origin LTV; all dataset
  constructors have executable examples in CI.
- `Model.from_catalog` accepts plain Catalog mappings and validates them with
  the same coded refusal contract as YAML-loaded definitions. `GroupSplit` and
  `TimeSplit` are public through `terrine.dataset` for training-set workflows.

### Breaking changes

- Publish per-value completeness as adjacent `<name>__complete` and
  `<name>__reason` columns across every dataset shape, including boolean outputs
  and eligibility. Life-table reason columns retain lists of exact reasons.
  Event properties such as `kind_complete` remain values, not status evidence.
  User output names ending in either suffix now refuse during Design validation
  with `terrine.spec.reserved_output_name`.
- Default Frame dataframe conversions are compact, lossy views that omit
  observation bounds, resolved times and anchor provenance. Pass
  `include_observation_metadata=True` to keep them. Arrow conversions, staged
  datasets, manifests and saved fixtures retain every column, with identity
  first, adjacent value/support triples next, and bookkeeping last. Missing
  required observation columns refuse Arrow reconstruction with
  `terrine.metadata.missing_columns`. Anchor provenance and frame observation-bound
  names are reserved at Design validation.
- Rename the saved recipe family without compatibility aliases:
  `DatasetRecipe` → `DatasetDefinition`,
  `DatasetRecipeStore` → `DatasetDefinitionStore`,
  `DatasetRecipeReference` → `DatasetDefinitionReference`, and
  `SavedPlanRecipe` → `SavedPlan`. The canonical runtime `PlanRecipe` becomes
  `PlanDefinition`, available through `RefreshPlan.definition`.
- Move `terrine.runtime.recipe` to `terrine.runtime.saved_plan` and
  `terrine.agent.recipes` to `terrine.agent.definitions`.
- Rename refusal codes `terrine.dataset.invalid_recipe` →
  `terrine.dataset.invalid_definition` and `terrine.runtime.plan_recipe_mismatch`
  → `terrine.runtime.saved_plan_mismatch`. Malformed, unknown-field and old-format
  manifest JSON now refuses with `terrine.dataset.invalid_manifest`.
- Rename saved-plan wire fields `dataset_recipe_json` → `dataset_definition_json`
  and `recipe_hash` → `plan_hash`. Manifest fields become `definition`,
  `definition_reference` and `definition_hash` instead of `recipe`,
  `recipe_reference` and `recipe_hash`. Owner requests use `dataset_definition`
  instead of `dataset_recipe`; invocations use `saved_plan_json` instead of
  `recipe_json`. Fitted winsorization identities use `definition_hash` instead of
  `recipe_hash`. Agent receipts and dataset references use the matching
  `plan_hash`, `definition_reference` and `definition_digest` names.
- Rename agent tools `get_dataset_recipe_schema` →
  `get_dataset_definition_schema`, `propose_recipe` → `propose_definition`, and
  `validate_recipe` → `validate_definition`.
- Keep canonical bare definitions without transforms readable with identical
  bytes and digest. Old manifest and saved-plan envelopes refuse with the codes
  above; old owner planning requests refuse with
  `terrine.runtime.plan_request_invalid` rather than dropping their saved view.
  Definitions and fitted transforms carrying the old fitted `recipe_hash` refuse
  with `terrine.dataset.invalid_definition`; refit from the declared training
  population and save a new definition. No artifact migration is performed.
- Preserve persisted owner SQL identifiers: table `runtime_dataset_recipes` and
  the `recipe_json` columns in `runtime_dataset_requests` and
  `runtime_dataset_recipes` are unchanged. Existing owner databases still open
  and accept new generations even when their old manifests cannot be reopened.
- Resolve agent receipts by persisted invocation identity before decoding their
  saved plans. Unrelated historical invocations do not block new execution or
  staging; directly resolving an old receipt still refuses with
  `terrine.runtime.saved_plan_mismatch`.

### Dataset construction

- Build typed, point-in-time analytical and ML datasets with a standalone native
  Model → Design → Frame → Dataset workflow and a complete executable tutorial.
- Lead onboarding with consumer installation, bounded collection and a real
  output-refusal recovery; stream common-stack batches incrementally.
- Describe sources, entities, dimensions, facts and metrics in a strict native
  Catalog; bind existing tables or admitted read-only SQL without requiring a
  semantic adapter or sibling checkout.
- Preserve exact fixed, scheduled and event anchors, stable event identities,
  roster membership and independent observation bounds. First/nth events are
  selected before cohort range filtering.
- Construct named half-open features/outcomes, strict as-of attributes,
  three-valued eligibility and descriptive treatment/cluster/weight roles.
- Preserve source-specific completeness, numeric nulls and exact unavailable
  reasons; distinguish fully observed zero activity from missing follow-up.
- Accept `gt`, `eq`, `is_null` and `all_of` rules as boolean features and
  outcomes, preserving incomplete-window nulls and reasons, three-valued
  conjunctions and full temporal support for follow-up and training splits.
- Refuse approximate-quantile operands in boolean outputs before reading data;
  reuse `terrine.metric.approx_eligibility_unavailable` across predicate roles
  and ordinary/persisted-runtime admission.
  Use exact quantiles or output the approximate value without a predicate.
- Include every nested event-selector dependency in sequential outcome
  follow-up, even when a plain or boolean outcome measures before its selector.
  Preserve sustained-control initiation checks through the full search horizon.
- Preserve evaluated null reasons on event-relative results after a selector
  resolves, independently of completeness.
- Select the last matching event in event-time selector windows with deterministic
  timestamp and event-ID ordering; keep complete empty lookbacks as null.
- Build sequential/calendar/event panels, bounded state pairs, LTV trajectories,
  cohort summaries, per-unit time-to-event records and risk-set counts/plain
  rates. Retain row identity, temporal support and typed shape provenance.
- Refuse exact cumulative LTV totals that exceed the declared decimal output
  type; preserve unavailable cumulative values and their reasons.
- Retain declared treatment values and support metadata in time-to-event output.
- **Breaking:** `TimeToEvent.duration` is now an elapsed Arrow duration from
  `t0`, not a terminal timestamp. `event_time` and `censor_time` remain the
  absolute timestamps; lifelines and LifeTable consume elapsed durations.
- Build deterministic bounded event sequences, sessions, funnels, transitions
  and event-relative selectors with explicit tie, missing-predecessor and
  temporal-leakage rules.
- Support exact retention occurrence bands, exact min/max/distinct/type-7
  quantiles, explicit native approximate distinct, and optional cross-sectional
  DataSketches quantile sidecars.
- Admit PostgreSQL execution only when `pg_catalog.version()` identifies the
  measured PostgreSQL 16 server; PostgreSQL-wire-compatible forks and unverified
  PostgreSQL versions refuse before source schema access.

### Reproducibility and ML

- Stage immutable DuckDB generations with bounded Arrow transfers and pinned
  reads. Preserve logical types, column roles, coverage, completeness, precision
  metadata and construction definitions through manifests and Arrow serialization.
- Reopen and refresh saved training/scoring definitions in a fresh process. Explicit
  source corrections publish a new generation without mutating existing readers.
- Select training features/labels with exact incomplete-label exclusions and
  leakage-aware group/time splits, purging, embargo and unassigned-row reasons.
- Resolve scoring instants once, select an explicit eligible roster and omit
  unused labels, treatment and label-source reads.
- Apply fixed or train-only fitted post-aggregation winsorization, retain exact
  frozen limits and require matching feature/definition/snapshot identities on reuse.
- Export resumable checksum-verified local Parquet shards with semantic metadata,
  exact decimal/timestamp/null values and typed empty outputs.
- Enforce output-byte budgets against cumulative Arrow batches before Parquet
  writes; capped export replays re-read the pinned stream while manifests retain
  physical Parquet byte counts.
- Preserve selected event-relative timing bounds, trial identity and sampling
  weights in surrogate Arrow projections and their portable metadata.

### Execution and integrations

- Materialize Frames directly from PostgreSQL (`terrine[postgres]`, Ibis 12+):
  each run reads one consistent `REPEATABLE READ READ ONLY` snapshot on a private
  connection. Counts, exact integer/decimal sums, as-of attributes and fixed,
  scheduled, event-anchored, time-to-event, cohort-trajectory and state-panel
  designs match DuckDB. Averages, ratios and float windows are computed exactly
  in `NUMERIC` and rounded once, matching DuckDB within a tight tolerance
  relative to each window's absolute sum (`numeric_policy=None`). Dataset staging
  refuses with a route.
- Materialize Frames directly from BigQuery (`terrine[bigquery]`): each run reads
  one snapshot transaction in a private session on a new client, never the
  caller's. The PostgreSQL coverage and tolerance contract carry over, with exact
  state in `BIGNUMERIC` (sums and float facts beyond its range refuse with a
  code). Views calling dataset-qualified routines refuse. Live BigQuery probes run
  weekly and on dispatch (`make test-bigquery`).
- Materialize Frames directly from Snowflake (`terrine[snowflake]`): each run
  pins every table and view read to one Time Travel instant on the caller's
  connection (reads only; tables need `DATA_RETENTION_TIME_IN_DAYS >= 1`, the
  session `TIMEZONE` must be `UTC`) and re-verifies every relation's `CREATED`
  and `LAST_DDL` once each statement completes, before any row reaches the
  caller, so a table swapped, renamed or replaced into place during a run
  refuses, and one without identity metadata refuses with a route. Row access
  and masking policies are evaluated for the reading role at query time and
  are not pinned; views calling user routines refuse, while built-ins inside
  views are evaluated per query. Names follow Snowflake's identifier rules,
  inside admitted SQL too,
  and every physical reference is rewritten fully qualified at binding, so a
  later `USE SCHEMA` cannot redirect a pinned read. `NUMBER(p, 0)` columns
  beyond int64's 18 digits resolve as `decimal(p, 0)`, so wide integer keys
  and properties reach the output (integer properties accept scale-zero
  decimal columns on every backend). The PostgreSQL coverage and tolerance
  contract carry over with exact state in `NUMBER(38, 0)`: float facts follow
  the DuckDB design (per-unit scale, one correctly rounded `TRY_TO_DOUBLE`
  rounding) from each value's 18-digit `DECFLOAT` text, since Snowflake's
  row-wise text renderings of a double are lossy, so float windows match
  DuckDB within `2⁻⁵¹ · Σ|x| + (n + 1) · 2⁻¹⁰⁷⁴` (`n` subnormal inputs) rather
  than bit for bit; coefficients or sums beyond 38 digits and results beyond
  binary64's range refuse with a code; integer filters compare `NUMBER(p, 0)`
  columns against their physical range; event-anchor identities render
  timestamps at full precision; timestamp scales other than 6 and 9 promote
  losslessly for time-to-event and first-event lookups; and nanosecond
  timestamps are exact in SQL while Arrow outputs outside 1677-2262 refuse
  (`terrine.execution.arrow_timestamp_range`). Live Snowflake probes run
  weekly and on dispatch (`make test-snowflake`).
- Refuse decimal sources without a declared precision and scale
  (`terrine.semantic.decimal_scale_required`) and non-finite PostgreSQL numerics
  (`terrine.backend.nonfinite_decimal`).
- Compile Designs entirely from Ibis expressions: building a Frame sends no SQL,
  and a shadowed native function in a compiled query refuses
  (`terrine.execution.snapshot_unavailable`) when the Frame runs, before any
  user function executes.
- Execute in owned private transaction sessions or retained immutable inputs;
  keep caller connections open and preserve exact UTC output instants under
  non-UTC SQL sessions.
- Reuse read-only input schemas within each execution and native relation
  metadata within each admission/capture operation, while revalidating live
  bindings before cached relations are returned.
- Share namespace, relation and function metadata across nested read operations;
  discard those facts after session changes and before a later operation.
- Preserve live input-binding validation when retained snapshots reopen an
  execution, including reads through already-resolved relations.
- Execute admitted SQL directly for Arrow tables and streams rather than
  compiling each expression again after validation.
- Stage window-arithmetic intermediates in shared projections and resolve the
  compile dialect from the Design's scope, so one-row float averages, ratios and
  multi-column Frames materialize in roughly half the time with identical
  values, metadata and refusals (`benchmarks/run_overhead.py`).
- Save destination-bound plans and track authoritative run status, bounded event
  pages, request-key replay, cancellation requests, renewable fences and atomic
  generation publication through Python, CLI and owner-local IPC.
- Keep scan estimates, owner authorization and observed completed-artifact costs
  distinct. Unknown strict scan bounds refuse before source work; output limits
  abort rather than returning truncated success.
- Provide optional Airflow/Dagster triggers and a local dbt Core after-build
  recipe over the same owner planning, execution and publication contracts.
- Preserve Arrow metadata through optional pandas/Polars conversions. Add
  preflight-backed DoubleML, DoWhy and same-connection duckreg recipes, and
  lifelines/diff-diff dataset conversions with real integration examples.
- Keep increment as an optional semantic-definition adapter with explicit
  compatibility and shared-dataset evidence, never a native dependency.
- Offer separately authorized dataset agent discovery, Design/recipe edits,
  preparation, staging/refresh, pinned run reads, redacted previews and exports.
  Bound requests and budgets without exposing raw SQL or granting permissions
  through inspection. Telemetry is an optional owner-configured projection.

### Correctness and support

- **Breaking:** compute DuckDB float windows from exact state. Each input now
  enters as its shortest decimal (at most half an ulp from its binary value) at
  a scale derived per unit from the data, the window's exact difference is
  rounded to binary64 once, and averages and ratios divide before that
  rounding, so a published quotient `r` of exact `p/q` satisfies
  `|r − p/q| ≤ 6·2⁻⁵³·|p/q| + 2⁻¹⁰⁷⁵`; PostgreSQL and BigQuery keep their
  exact division and single rounding. Results no longer carry
  earlier floating-point accumulation error, so they can differ from earlier
  DuckDB results (`0.1 + 0.2 − 0.3` is `0.0`), and long histories no longer
  refuse. The certified-interval machinery is removed: `absolute_error_column`
  and the `checked_float64_v1` numeric policy leave `ColumnMeta` and saved
  frame metadata (float outputs carry `numeric_policy=None`; metadata saved
  with the removed fields does not decode), `terrine.temporal.float64_unsupported`
  and the `float64_precision` failure kinds other than `nonfinite_input` and
  `bound_overflow` are gone, the state-panel reason `ambiguous_state_bin` and
  the eligibility reason `uncertain_comparison` no longer occur because bins
  and predicates compare the rounded value, and runtime plans no longer carry
  a prefix-certificate layer (`benchmarks/README.md` records the cost).
- Preserve integer/decimal scale; reject unrepresentable temporal/numeric
  results instead of narrowing or overflowing.
- Report native Catalog schema errors as `terrine.catalog.invalid_definition`
  with immutable, field-located validation categories and recovery hints.
- Retain snapshot-scoped integrity, exact boundary, source-identity and treatment
  history checks across ordinary, retained and downstream export paths.
- Capture event-anchor and recursive event-selector sources even when the
  analysis unit has no separate roster.
- Build time-to-event designs that declare both an entry and an exit fact;
  they previously failed with a column name collision.
- Read retained run-event pages and their cursor-gap boundary from one consistent
  snapshot so concurrent retention cannot silently skip events.
- Create the complete run-tracking schema when the runtime owner starts, so a
  request-key lookup or status read that overlaps the namespace's first run is no
  longer refused by a DuckDB catalog conflict.
- Share export refusals for incomplete outcomes, unknown eligibility, missing
  repeated-unit clusters and grace-defined baseline treatment. DoWhy additionally
  refuses repeated units and declared weights rather than forwarding ignored
  arguments.
- Keep implementation records out of ordinary public facades and isolate all
  optional backend, dataframe, orchestration and modeling imports.
- Document capability/compatibility evidence, inherent information limits,
  recovery routes and data residency. Supply independent expected-row worlds,
  bounded local scale measurements and an owner-gated live warehouse tier.
- Terrine delivers datasets and descriptive summaries, not native effect
  estimators, inferential diagnostics, survival curves or causal guarantees.

### License

- Terrine is licensed under the Apache License 2.0 (`LICENSE`, `NOTICE`).
  Contributions require signing the Contributor License Agreement
  (`.github/CLA.md`); see `CONTRIBUTING.md`.

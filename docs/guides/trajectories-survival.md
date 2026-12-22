# Trajectories and time-to-event datasets

Start with `terrine.recipes` for cumulative LTV, survival records, and grouped
life tables. These return ordinary Designs; build and materialize them with an
explicit output budget. The low-level shapes remain available for other cohort
and trajectory choices. See [synthetic worlds](synthetic-worlds.md) for raw-source
workflows and run `uv run python examples/trajectories_survival.py` for all three
constructors with assertions on values and materialized roles.

## Cumulative LTV

`recipes.ltv` returns one row per unit/cohort origin and age. Required arguments
are `start_event`, `metric`, `period`, and positive `max_periods`; `unit` is the
model's only unit unless named (see [unit inference](design-specs.md#unit-inference)). `metric`
must be an untransformed native metric backed by exactly one SUM measure.
With `Model.from_tables`, that is a `tr.sum(column)` metric declared on the
`Events`; counts, means and ratios are not accepted by this shape.
Other aggregations, multi-measure metrics, and transforms refuse with
`terrine.design.invalid` (reason `trajectory_metric_must_be_additive`).
If the measure declares `window_days`, the period must match it.
The first start event is the origin; each age represents a period of elapsed
time from it. For ages `a = 0, ..., max_periods - 1` and positive period width `p`,
let `m_j` be the metric value in `[t0 + j*p, t0 + (j+1)*p)`. The cumulative
value is `m_0 + ... + m_a`, the total in `[t0, t0 + (a+1)*p)`.
**Age 0 includes the origin event**, rather than starting
after it. An event declared by
[`Model.from_tables`](temporal-engine.md#binding-event-tables) can be the origin.

On DuckDB, a trajectory with a native UTC microsecond clock and an unfiltered
SUM measure can assign each event directly to one age per origin. The query
keeps empty ages. Trajectories with baseline features, eligibility, treatment,
keyed or dimension-backed sources, or other time axes use the regular window
compiler. This does not change age boundaries, arithmetic policy, or support metadata.
Native floating-point sums remain order-dependent.

Supported options are `features`, `eligibility`, `treatment`, `anchor_range`,
`gap="0d"`, and `administrative_cutoff=None`. Other optional inputs default to
`None`. Arbitrary `outcomes` are not accepted: the trajectory defines the value
columns. The absolute cutoff bounds observation without changing source
readiness.

```python
from datetime import UTC, datetime
from terrine import recipes

cutoff = datetime(2025, 1, 22, tzinfo=UTC)
ltv = recipes.ltv(
    start_event="purchase", metric="net_revenue", period="7d", max_periods=3,
    administrative_cutoff=cutoff,
)
```

Read materialized values directly with `frame.to_pandas(values_only=True)` or
`frame.to_polars(values_only=True)`; use `frame.to_pyarrow()` when completeness,
null reasons, and the lossless schema metadata are needed.

### Under the hood

```python
from terrine import Design, EventAnchor
from terrine.spec import CohortSpec, Trajectory

equivalent_ltv = Design(
    None, EventAnchor("purchase"),
    shape=CohortSpec("purchase", Trajectory("net_revenue", "7d", 3, cumulative=True)),
    administrative_cutoff=cutoff,
)
assert ltv == equivalent_ltv
```

A `Trajectory` also supports period-only values through the low-level API. A
`CohortTable`, returned by `frame.cohorts(grouping=..., value_column=...)`,
aggregates values by cohort age. Both preserve observation completeness, null
reasons, and cohort denominators. Exact decimal cumulative values retain their
declared precision and scale. If all contributing periods are present but the
cumulative total cannot fit that exact output type, materialization refuses with
`terrine.temporal.exact_overflow` rather than returning a null value. When an
earlier period is unavailable, its null and reason remain visible in cumulative
outputs instead of being reported as arithmetic overflow.
The value/support triples are `period_value, period_value__complete,
period_value__reason` and `cumulative_value, cumulative_value__complete,
cumulative_value__reason`. Cohort summaries use `value__complete` and
`value__reason`, with the same adjacency rule.


## Survival records

`recipes.survival` requires `start_event` and `end_event`. It returns one
per-unit start record with elapsed `duration`, terminal `event_time` or
`censor_time`, entry time, and completeness/reason metadata. Start occurrence
defaults to `"first"`; use `occurrence="nth", n=2` for the second start. `n` must
be positive and is omitted for `"first"`; `"each"` is not supported.

Supported options are `features`, `eligibility`, `treatment`, `anchor_range`,
`gap="0d"`, and `administrative_cutoff=None`. There is **no relative duration
horizon**: observation coverage or the optional absolute cutoff ends follow-up.
No arbitrary `outcomes` are accepted. `duration` is an Arrow duration measured
from `t0`; delayed entry does not change its origin. These are observed dataset
rows: Terrine does not fit a curve or infer a survival probability. Use a
downstream package such as lifelines when a model or curve is required.

```python
survival = recipes.survival(
    start_event="purchase", end_event="churn",
    administrative_cutoff=cutoff,
)
```

### Under the hood

```python
from terrine.spec import TimeToEvent

equivalent_survival = Design(
    None, EventAnchor("purchase"), shape=TimeToEvent("churn"),
    administrative_cutoff=cutoff,
)
assert survival == equivalent_survival
```

Per-unit survival columns use `duration__complete`/`duration__reason`,
`event__complete`/`event__reason`, and `event_time__complete`/`event_time__reason`.
An incomplete record has null `duration`, `event` and `event_time`, even if an
end event was observed; `duration__reason` and `censor_reason` say why. For
example, a record whose earlier history is missing has reason
`incomplete_initial_history`.

For complete records, `censor_reason` describes why follow-up ended without an
end event. `source_coverage` can mean that the endpoint source stopped covering
events **or** that the unit reached its own `observed_until`. The code does not
distinguish the two. For example, if the source covers nine days after entry but
the unit is observed for only two, a unit with no endpoint event is censored at
two days, not nine.

Nanosecond axes retain nanoseconds in the Arrow duration. DuckDB's lazy
published-generation relation cannot express nanosecond intervals and refuses
that read with `terrine.runtime.lazy_duration_unsupported`; use
`open_published_frame` or `read_partition` to keep the exact Arrow values.

When a design declares a treatment, each retained survival row includes the
`treatment` value and its support metadata. The `treatment` role refers to that
output column; event and censoring rules are unchanged.

Call `frame.materialize(include_population=True)` and read
`provenance.survival_flow` for the number of eligible subjects, the number
excluded for an event before entry, and the remaining person records. Retained records
include incomplete follow-up. `emitted_rows` counts the final rows after view
filters; for survival records, `emitted_grain` is `"person_records"`.
The separate `eligibility_summary` still reports the original eligibility
decisions, not prevalence exclusions. Population counts use one extra read in
the same verified view. They are absent by default and unknown on
statement-scoped backends or in older results without this metadata.

### Landmark survival

To begin follow-up after a baseline period, use an offset event anchor with the
low-level Design. The recipes keep their original start-event behavior.

```python
from terrine import Design, EventAnchor, agg
from terrine.spec import TimeToEvent

landmark_survival = Design(
    "user",
    EventAnchor("purchase", occurrence="first", offset="1d"),
    features={"day_one_sessions": agg("sessions", window=("-1d", "0s"))},
    shape=TimeToEvent("churn"),
    administrative_cutoff=cutoff,
)
```

Here `t0 = purchase + 1d`, and the half-open feature window covers
`[purchase, purchase + 1d)`, excluding the landmark instant. `duration` is
measured from the landmark, not from purchase. A churn event strictly before
the landmark excludes that unit as prevalent; an event exactly at the
landmark remains eligible. This conditions the dataset on being at risk at
the landmark; it is not survival from purchase.

Offsets are non-negative elapsed durations, not calendar-day shifts.
`anchor_range` filters original purchase instants after first/nth selection,
before the offset is applied. Nonzero offsets participate in saved Design
hashes, anchor identity and provenance; zero-offset serialization is unchanged.
Use ordinary Frame materialization or a full rebuild: persisted-layer
substitution for shifted anchors refuses before source access with
`terrine.compile.runtime_shape_unsupported`.


## Grouped life tables

`recipes.life_table` requires `start_event`, `end_event`, and `bin`. A
row is a descriptive risk-set summary for one declared feature group and
elapsed-time bin. Start selection has the same `occurrence="first"` / `"nth"`
and positive `n` rules as survival. Supported options are `group_by`,
`eligibility`, `anchor_range`, `gap="0d"`, and `administrative_cutoff=None`.
Follow-up uses coverage or the absolute cutoff, not a relative duration horizon.
Neither `treatment` nor `outcomes` is accepted.

`group_by` maps each grouping column's name to its expression or predicate; those
names are the design's features and the life table's groups, so nothing can be
declared as a feature without grouping by it. With no groups, omit it.

For a life table, `provenance.survival_flow.emitted_rows` counts group-bins
(`emitted_grain="group_bins"`), not people. If you declare `group_by`, the
flow also reports the subject and person-record counts for each tuple of group
values in the declared column order, after any winsorization of those values.
Groups with only prevalent subjects remain in the flow even though they emit
no bins. If all eligible subjects are prevalent, the result has no rows but
still reports the exclusions.
For group labels outside the portable scalar format, such as lists or
intervals, the flow reports only population totals. The life table still
uses the declared labels.

Grouping features may be expressions or Boolean predicates. Their timing support
is the conservative interval from the earliest contributing start to the latest
contributing end across the group, not the elapsed-time bin identity. These
absolute bounds are retained when selecting grouping features for surrogate Arrow
export.

```python
from terrine import asof

life = recipes.life_table(
    start_event="purchase", end_event="churn", bin="7d",
    group_by={"region": asof("region", before="-1d")}, administrative_cutoff=cutoff,
)
```

### Under the hood

```python
from terrine.spec import LifeTable

equivalent_life = Design(
    None, EventAnchor("purchase"),
    shape=LifeTable(TimeToEvent("churn"), "7d", group_by=("region",)),
    features={"region": asof("region", before="-1d")}, administrative_cutoff=cutoff,
)
assert life == equivalent_life
```

Materialized grouping columns remain visible: this example has
`roles.features == ("region", "time_bin")`. The outcome roles are
`("at_risk", "events", "censored", "delayed_entries", "event_rate", "censor_rate")`,
and `roles.treatment is None`. Life tables summarize counts and plain rates;
they do not multiply interval survival probabilities, assume independent
censoring, or attach intervals.

Bins are half-open elapsed-time intervals from each row's analysis origin.
Delayed entry contributes to the risk set starting at its actual entry bin;
events and censoring are recorded in their terminal-time bin. `censored_by_reason`
counts both source and unit observation limits under `source_coverage`; no
incomplete record is zero-filled or reclassified as an event.

Each group emits all bins from zero through its last terminal bin, including
bins before anyone enters. `Budget.max_rows` and `Budget.max_output_bytes`
apply to the final life table, not the individual follow-up records. Frame
materialization can reduce those records in batches, but the budget does not
cap process memory. For bounded reads of an ordinary pinned dataset, use
[`Dataset.to_arrow_batches`](ml-staging.md). Event and censor rates are null
wherever no one is at risk.

Every risk-set value has its own adjacent support columns, such as
`events__complete` and `events__reason`. The latter is `list<string>` and retains
all distinct exact incompleteness reasons for the trajectory, not just one.
Unlike survival records, life tables keep partial counts and mark them
incomplete, so check `<name>__complete` before using `values_only=True`.


Arrow dataset export is available independently of any survival calculation:
`to_surrogate_arrow(frame, features=..., outcomes=...)` returns an
`ArrowSurrogate` with selected values, identity, null-reason support, and
portable provenance metadata. It does not imply any survival-times-value
product.

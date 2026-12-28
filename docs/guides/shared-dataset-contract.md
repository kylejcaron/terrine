# Shared-dataset contract: increment and Terrine

[increment](https://getincrement.io/docs/) analyzes experiments: it compares the
arms and says how sure you can be. Terrine builds the table to analyze. This page
shows that a Terrine frame goes into `incr.analyze` as it is, that the result
equals the one increment gets from its own day table, and where the two count
time differently. It was measured with increment 0.2.0a2.

## Run the comparison

```sh
uv sync --extra increment --extra duckdb
uv run pytest tests/parity integration/parity -q
uv run python examples/increment_parity.py
```

[The example](../../examples/increment_parity.py) starts from eight users, their
exposures and their orders, small enough to check by hand. It analyzes them twice:

- **From a Terrine frame:** one row per user. `t0` is the exposure, the arm is the
  frame's `treatment`, and the windows have already been applied.
- **From a day table:** one row per user and day, made with one SQL query. Here
  increment applies the window: `incr.mean("revenue", days=2)`.

The frame needs no conversion. Its Arrow, pandas and Polars forms gave the same
result:

```python
incr.analyze(
    frame.to_pyarrow(),
    unit="unit",
    arm="treatment",
    control="old",
    metrics=[incr.mean("revenue"), incr.ratio("revenue", "items")],
)
```

The example prints:

```text
Two days from exposure, from the Terrine frame:
metric         arm  control  treatment  effect  effect_lower  effect_upper  scale  p_value  finding       reason
revenue        new  14.2500  25.2500    0.7719  -0.3843       4.0997        lift   0.23     inconclusive  null
orders         new  1.2500   1.5000     0.2500  -1.6348       2.1348        diff   0.735    inconclusive  unreliable_lift
revenue/items  new  3.8000   10.1000    1.6579  0.5939        3.4321        lift   0.0071   higher        null
adjusted       new  14.2500  25.2500    0.9192  -0.2925       4.2059        lift   0.155    inconclusive  null
95% intervals
unreliable_lift: an arm's value is too close to zero for its noise
note: revenue/items new: a mean denominator is imprecise, so the ratio's interval may be unreliable
note: adjusted new: an arm has fewer than 30 units: adjusting for 'before' then makes intervals too narrow

Two days from exposure, from the day table:
metric         arm  control  treatment  effect  effect_lower  effect_upper  scale  p_value  finding       reason
revenue        new  14.2500  25.2500    0.7719  -0.3843       4.0997        lift   0.23     inconclusive  null
orders         new  1.2500   1.5000     0.2500  -1.6348       2.1348        diff   0.735    inconclusive  unreliable_lift
revenue/items  new  3.8000   10.1000    1.6579  0.5939        3.4321        lift   0.0071   higher        null
adjusted       new  14.2500  25.2500    0.9192  -0.2925       4.2059        lift   0.155    inconclusive  null
95% intervals
unreliable_lift: an arm's value is too close to zero for its noise
note: revenue/items new: a mean denominator is imprecise, so the ratio's interval may be unreliable
note: adjusted new: an arm has fewer than 30 units: adjusting for 'before' then makes intervals too narrow

Three days, which only users exposed on January 3 have completed:
  a1 21 None
  a2 17 None
  a3 None incomplete_coverage
  a4 None incomplete_coverage
  b1 42 None
  b2 31 None
  b3 None incomplete_coverage
  b4 None incomplete_coverage
metric      arm  control  treatment  effect  effect_lower  effect_upper  p_value  finding
revenue_3d  new  19.0000  36.5000    0.9211  -0.2093       3.6675        0.0833   inconclusive
effects are lifts, relative to control; 95% intervals
note: revenue_3d: units without a value are left out: 2 of 4 in 'new', 2 of 4 in 'old'
metric   arm  control  treatment  effect  effect_lower  effect_upper  p_value  finding
revenue  new  19.0000  36.5000    0.9211  -0.2093       3.6675        0.0833   inconclusive
effects are lifts, relative to control; 95% intervals
note: revenue: 4 of 8 units entered too late for their window to be over, and are left out

Average revenue of one day when exposure is at noon:
  24 hours from noon (Terrine): old 13.5, new 17.75
  day of exposure (day table): old 11.5, new 17.75
```

The two-day tables are equal in every number, and so are the three-day ones. With
four users per arm the intervals are only there to be compared.

## What was compared

| Comparison | In increment 0.2 | Result |
| --- | --- | --- |
| Amounts and counts over whole days | `days=` on a metric of the day table | Equal: averages, effects, intervals and p-values |
| Amount before exposure | `covariate="before"`, one value per user | Equal, as is the adjusted effect |
| Ratio | `incr.ratio("revenue", "items")` | Equal: 57/15 and 101/10 |
| Window that has not ended | Those users are left out, with a note | The same users have no value in the frame |
| Exposure at noon | The day table counts the whole day of exposure | Different, see below |
| One row per user | `exposures.units(spec)`, for warehouse tables only | Equal for all eight users, in a separate run |

increment gives no per-user rows of a dataframe's day table, so that comparison
is not in the example or the tests. For warehouse tables install
`increment[warehouse]`.

## Exposure during the day

A day table has no times, so increment counts calendar days and the day of
exposure is the first. Terrine counts elapsed time from `t0`. For a one-day
window and an exposure at noon on January 3, user `a1` gets:

| Order of `a1` | Amount | Day table | Terrine |
| --- | --- | --- | --- |
| January 3, 08:00, before exposure | 3 | counted | not counted |
| January 3, 12:00, at the instant of exposure | 7 | counted | counted |
| January 4, 09:00, within 24 hours | 11 | not counted | counted |
| Total | | 10 | 18 |

That is the whole difference between the averages 11.5 and 13.5. To get
increment's days from Terrine, use midnight of the day of exposure as `t0`, as the
example does with `seen_midnight`.

increment's warehouse reader does see times. It takes an order at the very instant
of exposure as neither before nor after it, while Terrine
[counts it as after](library-handoffs.md#events-exactly-at-t0). For `a1` it gave 0:
the 7 is dropped, and the 11 falls on the second calendar day.

## Before you analyze a frame

- **Outcomes without a value.** `incr.analyze` refuses a frame with an unfinished
  window (`missing_values`) and offers `missing="zero"` or `missing="skip"`. Use
  `"skip"`: these outcomes are unknown, not zero. The `__reason` column says why.
- **Users without events.** Terrine takes users from the roster, so `a4`, who never
  orders, is in the frame with 0. A day table needs a row for such a user, or
  increment does not know of them.
- **The last complete day.** Terrine takes it from `complete=`. In a day table it is
  the last day with a value, so write rows for that day even if nothing happened.
  Without the rows of January 5, the two-day metric lost the four users exposed on
  January 4.
- **`t0` as a day.** increment refuses a time with a time zone in `date=` or
  `exposed=` unless it is midnight. Convert `t0` to a date in the time zone of your
  days first.

To let both packages read their metrics from one file, see
[using Terrine with increment](increment-compatibility.md#one-metrics-file-for-both).

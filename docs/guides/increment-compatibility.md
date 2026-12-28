# Using Terrine with increment

Terrine builds the table and [increment](https://getincrement.io/docs/) analyzes the
experiment. Neither needs the other. Two things work together, checked with increment
0.2.0a1 on DuckDB:

- A Terrine frame goes into `incr.analyze` as it is.
- Both read their metrics from one file.

```sh
pip install --pre "terrine[duckdb,increment,metric-definitions]" "increment[warehouse]"
```

`increment[warehouse]` is for increment's own reader of tables. To analyze a Terrine
frame, `terrine[increment]` is enough.

## Analyze a Terrine frame

```python
import increment as incr

incr.analyze(
    frame.to_pyarrow(),
    unit="unit",
    arm="treatment",
    control="old",
    metrics=[incr.mean("revenue", missing="skip")],
)
```

`missing="skip"` leaves out users whose window has not ended. Do not use `"zero"`:
their outcome is unknown. The [shared dataset contract](shared-dataset-contract.md)
compares the result with increment's own day table and shows how the two count time.

## One metrics file for both

The file uses the format of
[`increment-metrics`](https://pypi.org/project/increment-metrics/):

```yaml
version: 1
sources:
  users: {table: users, row_key: user_id, entities: {user: user_id}}
  orders: {table: orders, row_key: order_id, entities: {user: user_id}, time: ordered_at}
populations:
  everyone: {source: users, entity: user}
measures:
  revenue: {source: orders, sum: amount}
  order_count: {source: orders, count_rows: true}
metrics:
  revenue_per_user: {per_unit_mean: {measure: revenue, population: everyone}}
  orders_per_user: {per_unit_mean: {measure: order_count, population: everyone}}
  average_order_value: {formula: revenue / order_count}
```

Terrine reads it with `Model.from_metric_definitions`, and the Design sets the window:

```python
model = tr.Model.from_metric_definitions(
    "shop.metrics.yaml",
    con=con,
    units={"user": tr.UnitSource("users", "user_id", attributes=["variant"])},
    readiness={"orders": tr.Coverage("2025-01-01", "2025-01-04")},
    metrics=["revenue_per_user", "orders_per_user"],
)
```

increment takes metrics from it in the `metric_definitions:` block of its own
definitions, which add the experiment:

```yaml
metric_definitions:
  file: shop.metrics.yaml
  use: [revenue_per_user, average_order_value]
  sources: {orders: orders}
  measures: {revenue: placed, order_count: placed}
  metrics:
    revenue_per_user: {entity: user, window_days: 2, preferred_direction: increase}
    average_order_value: {entity: user, window_days: 2, preferred_direction: increase}
fact_sources:
  - name: orders
    sql: SELECT *, 'placed' AS event FROM orders
    timestamp_column: ordered_at
    entities: [user_id]
    facts: [{name: placed, column: amount}]
exposures:
  - {name: seen, sql: "SELECT user_id AS unit_id, seen_at AS ts, variant AS group_id FROM users"}
experiments:
  - name: checkout
    exposure: seen
    unit: user_id
    start: 2025-01-03
    end: 2025-01-03
    observation_end: 2025-01-04
    control_group: old
    allocation: {old: 0.5, new: 0.5}
    plan: {primary: revenue_per_user, secondaries: [average_order_value]}
```

[The example](../../examples/shared_metric_definitions.py) analyzes one experiment
both ways with the same plan:

```sh
uv sync --extra duckdb --extra increment --extra metric-definitions
uv run python examples/shared_metric_definitions.py
```

```text
From the Terrine frame:
metric               arm  control  treatment  effect  effect_lower  effect_upper  p_value  finding
revenue_per_user     new  22.7500  34.5000    0.5165  0.1643        0.9753        0.00871  better
average_order_value  new  15.1667  23.0000    0.5165  -0.2884       2.2316        0.22     inconclusive
effects are lifts, relative to control; 95% intervals
decision: pass
arm sizes: consistent with each unit drawn on its own at these shares
note: average_order_value new: a mean denominator is imprecise, so the ratio's interval may be unreliable

From increment's own reader:
metric               arm  control  treatment  effect  effect_lower  effect_upper  p_value  finding
revenue_per_user     new  22.7500  34.5000    0.5165  0.1643        0.9753        0.00871  better
average_order_value  new  15.1667  23.0000    0.5165  -0.2884       2.2316        0.22     inconclusive
effects are lifts, relative to control; 95% intervals
decision: pass
arm sizes: consistent with each unit drawn on its own at these shares
note: average_order_value new: a mean denominator is imprecise, so the ratio's interval may be unreliable
```

Two things to know:

- **A ratio needs its two parts.** `average_order_value` in a frame is each user's own
  ratio. To compare arms, put the revenue and the orders per user in the frame and use
  `incr.ratio`, as the example does.
- **Say how far the orders are complete.** Terrine asks for it in `readiness=`. For
  increment pass `observed_through="2025-01-04"` to `definitions.exposures(...)`;
  otherwise it counts only up to the day before the last order.

## If you used `Model.from_increment`

It needed the `increment.semantics` module of increment 0.1. increment 0.2 does not
have it, so the method is gone. Write instead:

| In the old definitions | Now |
| --- | --- |
| A sum, a count, a conversion or a ratio | The metrics file above, with `Model.from_metric_definitions` |
| A minimum, maximum, distinct count, mean per event or mean per day | A native catalog with `Model.from_catalog`, or `tr.min`, `tr.max`, `tr.count_distinct` and `tr.mean` with `Model.from_tables` |
| A source written as SQL, or labels that change over time | A native catalog |
| Winsorization, which was read but never applied | [`frame.winsorize(...)`](ml-staging.md#frozen-winsorization) |

A sum in the metrics file refuses an empty amount in the window
(`terrine.temporal.null_measure_value`). A catalog leaves it out of the sum, as
`Model.from_increment` did.

To keep the old definitions, turn them into a catalog once, in an environment with the
last versions that read them:

```sh
pip install "terrine[duckdb]==0.1.0a6" "increment==0.1.0a2"
```

```python
from pathlib import Path

model = tr.Model.from_increment("definitions/", con=con, readiness=readiness)
Path("catalog.yaml").write_text(model.to_catalog())
```

`tr.Model.from_catalog("catalog.yaml", con=con, readiness=readiness)` then gives the
same model, with the same `model_hash`. A metric that has a `winsorization` in the
catalog is refused when you use it: remove that entry and cap the frame's values.

"""Read one file of metric definitions with Terrine and with increment.

Run with ``uv run python examples/shared_metric_definitions.py`` after installing
the ``increment``, ``metric-definitions`` and ``duckdb`` extras. Terrine builds a
row per user from the file and hands it to ``incr.analyze``; increment reads the
same file and the same tables itself. The results are equal.
"""

from pathlib import Path
from tempfile import TemporaryDirectory

import ibis
import increment as incr
import pyarrow as pa

import terrine as tr
from terrine.spec import Design, FixedDate, Treatment

METRICS = """\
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
"""
# What only an experiment needs: who saw which arm, from when to when, and which
# metrics of the shared file to take.
EXPERIMENT = """\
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
"""
TABLES = """
CREATE TABLE users AS SELECT *, TIMESTAMP '2025-01-03' AS seen_at FROM (VALUES
    ('a1', 'old'), ('a2', 'old'), ('a3', 'old'), ('a4', 'old'),
    ('b1', 'new'), ('b2', 'new'), ('b3', 'new'), ('b4', 'new')
) AS t(user_id, variant);
CREATE TABLE orders AS SELECT * FROM (VALUES
    (1, 'a1', TIMESTAMP '2025-01-02 08:00', 50),  -- before exposure
    (2, 'a1', TIMESTAMP '2025-01-03 09:00', 10),
    (3, 'a1', TIMESTAMP '2025-01-04 12:00', 14),
    (4, 'a2', TIMESTAMP '2025-01-04 20:00', 22),
    (5, 'a3', TIMESTAMP '2025-01-03 16:00', 10),
    (6, 'a3', TIMESTAMP '2025-01-03 18:00', 8),
    (7, 'a4', TIMESTAMP '2025-01-03 21:00', 27),
    (8, 'b1', TIMESTAMP '2025-01-03 10:00', 30),
    (9, 'b1', TIMESTAMP '2025-01-04 11:00', 10),
    (10, 'b2', TIMESTAMP '2025-01-03 11:00', 24),
    (11, 'b2', TIMESTAMP '2025-01-04 13:00', 9),
    (12, 'b3', TIMESTAMP '2025-01-04 14:00', 36),
    (13, 'b4', TIMESTAMP '2025-01-04 17:00', 29)
) AS t(order_id, user_id, ordered_at, amount);
"""


def terrine_frame(con, metrics_file: Path) -> pa.Table:
    """One row per user, with the sum and the count that both metrics are made of."""
    model = tr.Model.from_metric_definitions(
        metrics_file,
        con=con,
        units={"user": tr.UnitSource("users", "user_id", attributes=["variant"])},
        readiness={"orders": tr.Coverage("2025-01-01", "2025-01-04")},
        metrics=["revenue_per_user", "orders_per_user"],
    )
    design = Design(
        "user",
        FixedDate("2025-01-03"),
        treatment=Treatment("variant", known_at_t0=True),
        outcomes={
            "revenue": tr.agg("revenue_per_user", window=("0d", "2d")),
            "orders": tr.agg("orders_per_user", window=("0d", "2d")),
        },
    )
    return design.build(model).to_pyarrow()


def analyze_both(con) -> tuple[incr.Result, incr.Result]:
    """The same plan on the Terrine frame, and on the tables as increment reads them."""
    with TemporaryDirectory() as folder:
        metrics_file = Path(folder, "shop.metrics.yaml")
        metrics_file.write_text(METRICS, encoding="utf-8")
        Path(folder, "checkout.yaml").write_text(EXPERIMENT, encoding="utf-8")
        definitions = incr.warehouse.load(folder, con)
        frame = terrine_frame(con, metrics_file)
    plan = definitions.spec("checkout")
    on_frame = plan.replace(
        unit="unit",
        arm="treatment",
        metrics=[
            incr.mean("revenue", name="revenue_per_user", role="primary", better="higher"),
            incr.ratio(
                "revenue", "orders", name="average_order_value", role="secondary", better="higher"
            ),
        ],
    )
    # Both are told that the orders are complete through January 4.
    exposures = definitions.exposures("checkout", observed_through="2025-01-04")
    return incr.analyze(frame, on_frame), incr.analyze(exposures, plan)


def main() -> None:
    con = ibis.duckdb.connect()
    try:
        con.raw_sql(TABLES)
        from_frame, from_tables = analyze_both(con)
    finally:
        con.disconnect()
    print("From the Terrine frame:")
    print(from_frame)
    print("\nFrom increment's own reader:")
    print(from_tables)


if __name__ == "__main__":
    main()

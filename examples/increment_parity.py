"""Analyze the same experiment from a Terrine frame and from increment's own day table.

Run with ``uv run python examples/increment_parity.py`` after installing the
``increment`` and ``duckdb`` extras. Both sides start from the same raw exposures
and orders. With exposures recorded by day the results are equal; the last
section shows where an exposure at noon makes them differ.
"""

from datetime import UTC, datetime

import ibis
import increment as incr
import pyarrow as pa

import terrine as tr
from terrine.spec import Design, EventAnchor, Treatment

NOON_3, NOON_4 = (datetime(2025, 1, day, 12, tzinfo=UTC) for day in (3, 4))
EXPOSURES = (
    ("a1", "old", NOON_3),
    ("a2", "old", NOON_3),
    ("a3", "old", NOON_4),
    ("a4", "old", NOON_4),  # never orders
    ("b1", "new", NOON_3),
    ("b2", "new", NOON_3),
    ("b3", "new", NOON_4),
    ("b4", "new", NOON_4),
)
# user, day of January, hour, amount, items; complete from January 1 through 5
ORDERS = (
    ("a1", 2, 8, 5, 1),
    ("a1", 3, 8, 3, 1),  # on the day of exposure, before noon
    ("a1", 3, 12, 7, 2),  # at the instant of exposure
    ("a1", 4, 9, 11, 3),  # the next day, less than 24 hours after exposure
    ("a2", 1, 8, 13, 1),
    ("a2", 3, 15, 17, 4),
    ("a3", 4, 16, 19, 5),
    ("b1", 3, 13, 30, 2),
    ("b1", 5, 14, 12, 1),
    ("b2", 2, 9, 8, 1),
    ("b2", 3, 18, 10, 1),
    ("b2", 4, 13, 21, 3),
    ("b3", 3, 3, 4, 1),
    ("b3", 4, 14, 25, 2),
    ("b3", 5, 15, 9, 1),
    ("b4", 4, 18, 6, 1),
)
# One row per user and complete day, with 0 where nothing happened. The covariate
# is one value per user, so it repeats on each of the user's rows.
DAY_TABLE = """
WITH users AS (
    SELECT user_id, variant, (seen_at AT TIME ZONE 'UTC')::DATE AS seen_on FROM exposures
), daily AS (
    SELECT user_id, (ordered_at AT TIME ZONE 'UTC')::DATE AS day,
           SUM(amount) AS revenue, COUNT(*) AS orders, SUM(items) AS items
    FROM orders GROUP BY ALL
), grid AS (
    SELECT user_id, variant, seen_on, day::DATE AS day
    FROM users
    CROSS JOIN range(DATE '2025-01-01', DATE '2025-01-06', INTERVAL 1 DAY) AS days(day)
)
SELECT user_id, variant, seen_on, day, COALESCE(revenue, 0) AS revenue,
       COALESCE(orders, 0) AS orders, COALESCE(items, 0) AS items,
       COALESCE(SUM(revenue) FILTER (WHERE day >= seen_on - 2 AND day < seen_on)
                OVER (PARTITION BY user_id), 0) AS before
FROM grid LEFT JOIN daily USING (user_id, day)
ORDER BY user_id, day
"""


def connect():
    """Load the raw tables into an in-memory DuckDB."""
    con = ibis.duckdb.connect()
    users, variants, seen_at = zip(*EXPOSURES, strict=True)
    con.create_table(
        "exposures",
        pa.table(
            {
                "user_id": users,
                "variant": variants,
                "seen_at": seen_at,
                "seen_midnight": [at.replace(hour=0) for at in seen_at],
            }
        ),
    )
    users, days, hours, amounts, items = zip(*ORDERS, strict=True)
    con.create_table(
        "orders",
        pa.table(
            {
                "user_id": users,
                "ordered_at": [
                    datetime(2025, 1, day, hour, tzinfo=UTC)
                    for day, hour in zip(days, hours, strict=True)
                ],
                "amount": amounts,
                "items": items,
            }
        ),
    )
    return con


def terrine_frame(con, *, exposed: str, outcomes: dict) -> pa.Table:
    """One row per user, with the ``exposed`` column as t0."""
    model = tr.Model.from_tables(
        con,
        units={"user": tr.UnitSource("exposures", "user_id")},
        events={
            "exposures": tr.Events(
                "exposures",
                time=exposed,
                key="user_id",
                labels=("variant",),
                metrics={"exposures": tr.count()},
                complete=("2025-01-01", "2025-01-05"),
            ),
            "orders": tr.Events(
                "orders",
                time="ordered_at",
                key="user_id",
                metrics={
                    "orders": tr.count(),
                    "revenue": tr.sum("amount"),
                    "items": tr.sum("items"),
                },
                complete=("2025-01-01", "2025-01-05"),
            ),
        },
    )
    design = Design(
        "user",
        EventAnchor("exposures"),
        treatment=Treatment("variant", known_at_t0=True),
        features={"before": tr.agg("revenue", window=("-2d", "0d"))},
        outcomes=outcomes,
    )
    return design.build(model).to_pyarrow()


def day_frame(con) -> pa.Table:
    """Windows from midnight of the day of exposure, which is how increment counts days."""
    return terrine_frame(
        con,
        exposed="seen_midnight",
        outcomes={
            "revenue": tr.agg("revenue", window=("0d", "2d")),
            "orders": tr.agg("orders", window=("0d", "2d")),
            "items": tr.agg("items", window=("0d", "2d")),
            "revenue_3d": tr.agg("revenue", window=("0d", "3d")),
        },
    )


def noon_frame(con) -> pa.Table:
    """The 24 hours from each user's exposure at noon."""
    return terrine_frame(
        con, exposed="seen_at", outcomes={"revenue": tr.agg("revenue", window=("0d", "1d"))}
    )


def day_table(con) -> pa.Table:
    """The table increment reads without Terrine: one row per user and day."""
    return con.sql(DAY_TABLE).to_pyarrow()


def metrics(days: int | None = None) -> list[incr.Metric]:
    """The two-day metrics; a day table still needs the window, a Terrine frame has applied it."""
    return [
        incr.mean("revenue", days=days),
        incr.mean("orders", days=days),
        incr.ratio("revenue", "items", days=days),
        incr.mean("revenue", covariate="before", name="adjusted", days=days),
    ]


FROM_FRAME = incr.Spec(unit="unit", arm="treatment", control="old")
FROM_DAYS = incr.Spec(unit="user_id", arm="variant", control="old", date="day", exposed="seen_on")


def main() -> None:
    con = connect()
    try:
        frame, days = day_frame(con), day_table(con)
        noon = noon_frame(con)
    finally:
        con.disconnect()

    print("Two days from exposure, from the Terrine frame:")
    print(incr.analyze(frame, FROM_FRAME, metrics=metrics()))
    print("\nTwo days from exposure, from the day table:")
    print(incr.analyze(days, FROM_DAYS, metrics=metrics(days=2)))

    print("\nThree days, which only users exposed on January 3 have completed:")
    for row in frame.select(["unit", "revenue_3d", "revenue_3d__reason"]).to_pylist():
        print(" ", *row.values())
    skipping = [incr.mean("revenue_3d", missing="skip")]
    print(incr.analyze(frame, FROM_FRAME, metrics=skipping))
    print(incr.analyze(days, FROM_DAYS, metrics=[incr.mean("revenue", days=3)]))

    print("\nAverage revenue of one day when exposure is at noon:")
    for name, result in {
        "24 hours from noon (Terrine)": incr.analyze(
            noon, FROM_FRAME, metrics=[incr.mean("revenue")]
        ),
        "day of exposure (day table)": incr.analyze(
            days, FROM_DAYS, metrics=[incr.mean("revenue", days=1)]
        ),
    }.items():
        (row,) = result.rows
        print(f"  {name}: old {row.control}, new {row.treatment}")


if __name__ == "__main__":
    main()

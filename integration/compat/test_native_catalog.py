"""A native catalog executed in a Terrine frame."""

import ibis

import terrine as tr
from terrine.data import Coverage

_CATALOG = """\
schema_version: 3
day_boundary: UTC
dialect: duckdb
sources:
  orders:
    relation: {kind: sql, sql: SELECT * FROM orders}
    time: occurred_at
    units: {customer: customer}
    events: [spend, visit]
    properties: []
    dimensions: []
events:
  spend: {source: orders, column: amount}
  visit: {source: orders, column: null}
properties: {}
dimensions: {}
measures:
  spend: {event: spend, aggregation: sum}
  visits: {event: visit, aggregation: count}
metrics:
  spend: {kind: mean, unit: customer, measure: spend}
  visits: {kind: mean, unit: customer, measure: visits}
  visited: {kind: conversion, unit: customer, measure: visits}
"""


def test_null_amount_leaves_the_sum_and_still_counts_as_an_event():
    con = ibis.duckdb.connect()
    try:
        con.raw_sql("CREATE TABLE customers AS SELECT * FROM (VALUES (1), (2)) t(id)")
        con.raw_sql(
            "CREATE TABLE orders AS SELECT * FROM "
            "(VALUES (1, TIMESTAMP '2025-01-01 12:00:00', 4), "
            "        (1, TIMESTAMP '2025-01-01 13:00:00', NULL)) "
            "t(customer, occurred_at, amount)"
        )
        model = tr.Model.from_catalog(
            _CATALOG,
            con=con,
            units={"customer": tr.UnitSource("customers", "id")},
            readiness={"orders": Coverage("2025-01-01", "2025-01-01")},
        )
        frame = tr.Design(
            "customer",
            tr.FixedDate("2025-01-01"),
            outcomes={
                "spend": tr.agg("spend", window=("0s", "1d")),
                "visits": tr.agg("visits", window=("0s", "1d")),
                "visited": tr.agg("visited", window=("0s", "1d")),
                "incomplete": tr.agg("spend", window=("0s", "2d")),
            },
        ).build(model)
        rows = {row["unit"]: row for row in frame.to_pyarrow().to_pylist()}
    finally:
        con.disconnect()
    assert {unit: (row["spend"], row["visits"], row["visited"]) for unit, row in rows.items()} == {
        1: (4, 2, True),
        2: (0, 0, False),
    }
    for row in rows.values():
        assert row["incomplete"] is None
        assert row["incomplete__reason"] == "incomplete_coverage"

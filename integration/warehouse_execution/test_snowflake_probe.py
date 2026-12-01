"""Throwaway diagnostic: which cohort layer Snowflake compiles slowly."""

from __future__ import annotations

import time
from datetime import UTC, datetime

import ibis
import pytest
import sqlglot
from sqlglot import exp

import terrine as tr
from integration.warehouse_execution import test_postgres_shapes as shapes
from integration.warehouse_execution.snowflake_fixtures import (
    snowflake_scratch as snowflake_scratch,  # noqa: F401
)
from integration.warehouse_execution.test_snowflake_parity import _load_shapes
from terrine.compile.dispatch import compile_cohort_summary
from terrine.spec import CohortGrouping, CohortSpec, Trajectory

pytestmark = pytest.mark.snowflake


def _layers(sql: str) -> list[tuple[str, str]]:
    tree = sqlglot.parse_one(sql, read="snowflake")
    with_ = tree.args.get("with_")
    layers = []
    node = tree
    while True:
        source = node.args.get("from_")
        if source is None or not isinstance(source.this, exp.Subquery):
            break
        alias, node = source.this.alias, source.this.this
        layer = node.copy()
        if with_ is not None:
            layer.set("with_", with_.copy())
        layers.append((alias, layer.sql(dialect="snowflake")))
    return layers[::-1]


def test_probe(snowflake_scratch, tmp_path):  # noqa: F811
    scratch = snowflake_scratch
    _load_shapes(scratch)
    raw = scratch.con.con
    with raw.cursor() as cursor:
        cursor.execute("ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = 100")
    design = tr.Design(
        "user",
        tr.EventAnchor("order", occurrence="first"),
        shape=CohortSpec("order", Trajectory("spend", "1d", periods=2, cumulative=True)),
        administrative_cutoff=datetime(2025, 1, 6, tzinfo=UTC),
    )
    model = shapes._model(scratch.con, tmp_path, "snowflake")
    parent = design.build(model)._active_compiled()
    grouping = CohortGrouping("1d", datetime(2025, 1, 1, tzinfo=UTC), statistic="total")
    study = compile_cohort_summary(
        parent, grouping=grouping, value_column="cumulative_value", dialect="snowflake"
    )
    sql = str(ibis.to_sql(study.table, dialect="snowflake"))
    layers = _layers(sql)
    # Outermost cohort layers sit above the parent's final projection.
    for alias, text in layers[-12:]:
        started = time.monotonic()
        try:
            with raw.cursor() as cursor:
                cursor.execute("EXPLAIN USING TEXT " + text)
                cursor.fetchall()
            outcome = "ok"
        except Exception as exc:  # noqa: BLE001
            outcome = f"{type(exc).__name__}: {str(exc)[:80]}"
        print(
            f"\nPROBE layer={alias} chars={len(text)} explain={time.monotonic() - started:.1f}s "
            f"outcome={outcome}",
            flush=True,
        )
        if outcome != "ok":
            print(f"PROBE_LAYER_SQL\n{text[-6000:]}", flush=True)
            break

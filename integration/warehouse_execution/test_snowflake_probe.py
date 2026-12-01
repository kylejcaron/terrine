"""Throwaway diagnostic: which stage of a cohort summary Snowflake compiles slowly."""

from __future__ import annotations

import time
from datetime import UTC, datetime

import ibis
import pytest

import terrine as tr
from integration.warehouse_execution import test_postgres_shapes as shapes
from integration.warehouse_execution.snowflake_fixtures import (
    snowflake_scratch as snowflake_scratch,  # noqa: F401
)
from integration.warehouse_execution.test_snowflake_parity import _load_shapes
from terrine.compile.dispatch import compile_cohort_summary
from terrine.execution.gates import fold, gated_output
from terrine.spec import CohortGrouping, CohortSpec, Trajectory

pytestmark = pytest.mark.snowflake


def test_probe(snowflake_scratch, tmp_path):  # noqa: F811
    scratch = snowflake_scratch
    _load_shapes(scratch)
    raw = scratch.con.con
    with raw.cursor() as cursor:
        cursor.execute("ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = 150")
    design = tr.Design(
        "user",
        tr.EventAnchor("order", occurrence="first"),
        shape=CohortSpec("order", Trajectory("spend", "1d", periods=2, cumulative=True)),
        administrative_cutoff=datetime(2025, 1, 6, tzinfo=UTC),
    )
    model = shapes._model(scratch.con, tmp_path, "snowflake")
    frame = design.build(model)
    parent = frame._active_compiled()
    grouping = CohortGrouping("1d", datetime(2025, 1, 1, tzinfo=UTC), statistic="total")
    study = compile_cohort_summary(
        parent, grouping=grouping, value_column="cumulative_value", dialect="snowflake"
    )
    stages = [
        ("parent_table", parent.table),
        ("parent_audit", parent.audit_table),
        ("cohort_table", study.table),
        ("parent_gated", gated_output(parent.table, parent.audit_table, fold(parent._checks)[-1])),
        ("cohort_gated", gated_output(study.table, study.audit_table, fold(study._checks)[-1])),
    ]
    for name, expr in stages:
        sql = str(ibis.to_sql(expr, dialect="snowflake"))
        started = time.monotonic()
        try:
            with raw.cursor() as cursor:
                cursor.execute("EXPLAIN USING TEXT " + sql)
                cursor.fetchall()
            outcome = "ok"
        except Exception as exc:  # noqa: BLE001
            outcome = f"{type(exc).__name__}: {str(exc)[:100]}"
        print(
            f"\nPROBE stage={name} chars={len(sql)} explain={time.monotonic() - started:.1f}s "
            f"outcome={outcome}",
            flush=True,
        )
        if outcome != "ok":
            break

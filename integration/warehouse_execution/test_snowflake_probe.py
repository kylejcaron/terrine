"""Throwaway diagnostic: capture the cohort summary statement and its compile time."""

from __future__ import annotations

import time
from datetime import UTC, datetime

import pytest

import terrine as tr
from integration.warehouse_execution import test_postgres_shapes as shapes
from integration.warehouse_execution.snowflake_fixtures import (
    snowflake_scratch as snowflake_scratch,  # noqa: F401
)
from integration.warehouse_execution.test_snowflake_parity import _load_shapes
from terrine.spec import CohortGrouping, CohortSpec, Trajectory

pytestmark = pytest.mark.snowflake


def test_probe(snowflake_scratch, tmp_path):  # noqa: F811
    scratch = snowflake_scratch
    _load_shapes(scratch)
    raw = scratch.con.con
    with raw.cursor() as cursor:
        cursor.execute("ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = 120")
    design = tr.Design(
        "user",
        tr.EventAnchor("order", occurrence="first"),
        shape=CohortSpec("order", Trajectory("spend", "1d", periods=2, cumulative=True)),
        administrative_cutoff=datetime(2025, 1, 6, tzinfo=UTC),
    )
    model = shapes._model(scratch.con, tmp_path, "snowflake")
    grouping = CohortGrouping("1d", datetime(2025, 1, 1, tzinfo=UTC), statistic="total")
    started = time.monotonic()
    try:
        design.build(model).cohorts(grouping=grouping, value_column="cumulative_value").to_pyarrow(
            budget=shapes._BUDGET
        )
        outcome = "ok"
    except Exception as exc:  # noqa: BLE001
        outcome = f"{type(exc).__name__}: {str(exc)[:160]}"
    print(f"\nPROBE cohort elapsed={time.monotonic() - started:.1f}s outcome={outcome}", flush=True)
    with raw.cursor() as cursor:
        cursor.execute(
            "SELECT execution_status, compilation_time, execution_time, LENGTH(query_text), "
            "query_text FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY_BY_SESSION(RESULT_LIMIT => 60)) "
            "WHERE LENGTH(query_text) > 2000 ORDER BY start_time"
        )
        for status, compiled, executed, length, text in cursor.fetchall():
            print(f"PROBE stmt status={status} compile_ms={compiled} exec_ms={executed} chars={length}")
            if compiled and compiled > 20_000:
                with open("probe-cohort.sql", "w", encoding="utf-8") as handle:
                    handle.write(text)

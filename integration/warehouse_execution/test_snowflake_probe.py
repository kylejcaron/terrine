"""Throwaway diagnostic: Snowflake compile time against expression duplication."""

from __future__ import annotations

import time

import ibis
import ibis.expr.datatypes as dt
import pytest

import terrine as tr
from integration.warehouse_execution import test_postgres_windows as windows
from integration.warehouse_execution.snowflake_fixtures import (
    snowflake_scratch as snowflake_scratch,  # noqa: F401
)
from integration.warehouse_execution.test_snowflake_parity import _load_windows
from terrine.backends.engines.snowflake import SnowflakeDialect

pytestmark = pytest.mark.snowflake

_FIXED = dt.Decimal(38, 9)


def _direct(self, value):
    cap = ibis.literal(str(10**29 - 1)).cast(_FIXED)
    big = value.abs() >= ibis.literal(1e29, type=dt.float64)
    return big.ifelse((value < 0).ifelse(-cap, cap), value.cast(_FIXED))


_CASES = [
    ("base", "spend"),
    ("direct", "weight"),
    ("direct", "spend_per_weight"),
    ("base", "weight"),
]


def test_probe(snowflake_scratch, tmp_path, monkeypatch):  # noqa: F811
    scratch = snowflake_scratch
    _load_windows(scratch)
    raw = scratch.con.con
    with raw.cursor() as cursor:
        cursor.execute("ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = 150")
        cursor.execute("ALTER SESSION SET USE_CACHED_RESULT = FALSE")
    for variant, metric in _CASES:
        with monkeypatch.context() as patch:
            if variant == "direct":
                patch.setattr(SnowflakeDialect, "quantize_float", _direct)
            model = windows._model(scratch.con, tmp_path, "snowflake")
            design = windows._design(value=tr.agg(metric, window=("-3d", "0s")))
            sql = str(ibis.to_sql(design.build(model).expr, dialect="snowflake"))
        started = time.monotonic()
        try:
            with raw.cursor() as cursor:
                cursor.execute("EXPLAIN USING TEXT " + sql)
                cursor.fetchall()
            outcome = "ok"
        except Exception as exc:  # noqa: BLE001
            outcome = f"{type(exc).__name__}: {str(exc)[:120]}"
        print(
            f"\nPROBE variant={variant} metric={metric} chars={len(sql)} "
            f"explain={time.monotonic() - started:.1f}s outcome={outcome}",
            flush=True,
        )

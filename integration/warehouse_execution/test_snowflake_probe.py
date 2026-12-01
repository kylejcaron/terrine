"""Throwaway diagnostic: where do the weekly Snowflake statement timeouts spend time."""

from __future__ import annotations

import time

import pytest

import terrine as tr
from integration.warehouse_execution import test_postgres_windows as windows
from integration.warehouse_execution.snowflake_fixtures import (
    snowflake_scratch as snowflake_scratch,  # noqa: F401
)
from integration.warehouse_execution.test_snowflake_parity import _load_windows

pytestmark = pytest.mark.snowflake

_CASES = {
    "weight_1e39": ((("2025-01-01 12:00:00", "1e39"),), "weight"),
    "ratio_1e39": ((("2025-01-01 12:00:00", "1e39"),), "spend_per_weight"),
    "ratio_plain": ((("2025-01-01 12:00:00", "2.0"),), "spend_per_weight"),
}


@pytest.mark.parametrize("case", list(_CASES))
def test_probe(snowflake_scratch, tmp_path, case):  # noqa: F811
    rows, metric = _CASES[case]
    scratch = snowflake_scratch
    _load_windows(scratch)
    scratch.sql(
        "INSERT INTO events VALUES "
        + ", ".join(f"('d', '{at} +0000', 1, 10, {weight}, NULL)" for at, weight in rows)
    )
    raw = scratch.con.con
    with raw.cursor() as cursor:
        cursor.execute("ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = 90")
    design = windows._design(value=tr.agg(metric, window=("-3d", "0s")))
    model = windows._model(scratch.con, tmp_path, "snowflake")
    started = time.monotonic()
    try:
        windows._rows(model, design)
        outcome = "ok"
    except Exception as exc:  # noqa: BLE001
        outcome = f"{type(exc).__name__}: {str(exc)[:200]}"
    print(f"\nPROBE {case} elapsed={time.monotonic() - started:.1f}s outcome={outcome}")
    with raw.cursor() as cursor:
        cursor.execute(
            "SELECT query_id, execution_status, compilation_time, execution_time, "
            "queued_overload_time, queued_provisioning_time, rows_produced, "
            "LENGTH(query_text), LEFT(query_text, 120) "
            "FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY_BY_SESSION(RESULT_LIMIT => 40)) "
            "ORDER BY start_time"
        )
        history = cursor.fetchall()
    for row in history:
        print("PROBE", case, *row)
    slow = [row for row in history if (row[3] or 0) > 20_000 or row[1] != "SUCCESS"]
    if slow:
        query_id = max(slow, key=lambda row: row[3] or 0)[0]
        with raw.cursor() as cursor:
            cursor.execute(
                "SELECT query_text FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY_BY_SESSION("
                "RESULT_LIMIT => 40)) WHERE query_id = %s",
                (query_id,),
            )
            (text,) = cursor.fetchone()
            print(f"PROBE_SQL {case} BEGIN\n{text}\nPROBE_SQL {case} END")
            begun = time.monotonic()
            cursor.execute("EXPLAIN USING TEXT " + text)
            plan = "\n".join(str(row[0]) for row in cursor.fetchall())
            print(f"PROBE_EXPLAIN {case} {time.monotonic() - begun:.1f}s\n{plan[:6000]}")
            try:
                cursor.execute(
                    "SELECT operator_id, operator_type, operator_statistics, execution_time_breakdown "
                    "FROM TABLE(GET_QUERY_OPERATOR_STATS(%s))",
                    (query_id,),
                )
                for row in cursor.fetchall():
                    print("PROBE_OPS", case, *(str(item)[:400] for item in row))
            except Exception as exc:  # noqa: BLE001
                print("PROBE_OPS unavailable", exc)

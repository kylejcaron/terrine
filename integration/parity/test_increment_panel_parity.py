import ibis
import pytest

pytest.importorskip("increment", reason="install the increment extra")

import increment as incr

from examples.increment_parity import (
    FROM_DAYS,
    FROM_FRAME,
    connect,
    day_frame,
    day_table,
    metrics,
)

_COMPARED = (
    "arm",
    "n_control",
    "n_treatment",
    "control",
    "treatment",
    "scale",
    "effect",
    "effect_lower",
    "effect_upper",
    "p_value",
    "finding",
    "reason",
)


@pytest.fixture(scope="module")
def tables():
    con = connect()
    try:
        return day_frame(con), day_table(con)
    finally:
        con.disconnect()


def _assert_same_rows(left, right):
    for one, other in zip(left.rows, right.rows, strict=True):
        assert {name: getattr(one, name) for name in _COMPARED} == pytest.approx(
            {name: getattr(other, name) for name in _COMPARED}
        ), one.metric


def test_terrine_frame_and_day_table_give_the_same_result(tables):
    frame, days = tables
    from_frame = incr.analyze(frame, FROM_FRAME, metrics=metrics())

    averages = {row.metric: (row.control, row.treatment) for row in from_frame.rows}
    assert averages == {
        "revenue": pytest.approx(((21 + 17 + 19 + 0) / 4, (30 + 31 + 34 + 6) / 4)),
        "orders": pytest.approx(((3 + 1 + 1 + 0) / 4, (1 + 2 + 2 + 1) / 4)),
        "revenue/items": pytest.approx((57 / (6 + 4 + 5 + 0), 101 / (2 + 4 + 3 + 1))),
        "adjusted": pytest.approx((57 / 4, 101 / 4)),
    }
    _assert_same_rows(from_frame, incr.analyze(days, FROM_DAYS, metrics=metrics(days=2)))


def test_users_with_an_unfinished_window_are_never_counted_as_zero(tables):
    frame, days = tables
    with pytest.raises(incr.IncrementError) as refused:
        incr.analyze(frame, FROM_FRAME, metrics=[incr.mean("revenue_3d")])
    assert refused.value.code == "missing_values"

    from_frame = incr.analyze(frame, FROM_FRAME, metrics=[incr.mean("revenue_3d", missing="skip")])
    (row,) = from_frame.rows
    assert (row.n_control, row.n_treatment) == (2, 2)
    assert (row.control, row.treatment) == ((21 + 17) / 2, (42 + 31) / 2)
    _assert_same_rows(
        from_frame, incr.analyze(days, FROM_DAYS, metrics=[incr.mean("revenue", days=3)])
    )


def test_one_metrics_file_gives_the_same_result_through_both_packages():
    pytest.importorskip("increment_metrics", reason="install the metric-definitions extra")
    from examples.shared_metric_definitions import TABLES, analyze_both

    con = ibis.duckdb.connect()
    try:
        con.raw_sql(TABLES)
        from_frame, from_tables = analyze_both(con)
    finally:
        con.disconnect()
    assert {row.metric: (row.control, row.treatment) for row in from_frame.rows} == {
        "revenue_per_user": pytest.approx((91 / 4, 138 / 4)),
        "average_order_value": pytest.approx((91 / 6, 138 / 6)),
    }
    _assert_same_rows(from_frame, from_tables)
    assert from_frame.decision == from_tables.decision

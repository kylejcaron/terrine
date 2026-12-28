import pytest

pytest.importorskip("increment", reason="install the increment extra")

import increment as incr

from examples.increment_parity import FROM_DAYS, FROM_FRAME, connect, day_table, noon_frame


def test_noon_exposure_counts_hours_in_terrine_and_calendar_days_in_increment():
    con = connect()
    try:
        noon, days = noon_frame(con), day_table(con)
    finally:
        con.disconnect()
    (hours,) = incr.analyze(noon, FROM_FRAME, metrics=[incr.mean("revenue")]).rows
    (calendar,) = incr.analyze(days, FROM_DAYS, metrics=[incr.mean("revenue", days=1)]).rows

    # Only a1 differs. Terrine: 7 at the instant of exposure and 11 the next morning.
    # The day table: 3 before noon and the same 7.
    assert (hours.control, hours.treatment) == ((18 + 17 + 19 + 0) / 4, (30 + 10 + 25 + 6) / 4)
    assert (calendar.control, calendar.treatment) == (
        (10 + 17 + 19 + 0) / 4,
        (30 + 10 + 25 + 6) / 4,
    )

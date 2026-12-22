from datetime import UTC, date, datetime

import ibis
import pyarrow as pa
import pytest

from terrine.compile.anchors import compile_anchors
from terrine.compile.numeric import _declared_origin_bounds
from terrine.data import Coverage, UnitSource
from terrine.errors import TerrineError
from terrine.model import Model
from terrine.semantic.models import Catalog
from terrine.spec import AnchorRange, Design, EventAnchor, FixedDate, Schedule


@pytest.fixture
def native_model():
    con = ibis.duckdb.connect()
    con.create_table(
        "events",
        pa.table(
            {
                "ts": [
                    datetime(2025, 1, 2, tzinfo=UTC),
                    datetime(2025, 1, 2, tzinfo=UTC),
                    datetime(2025, 1, 3, 12, tzinfo=UTC),
                    datetime(2025, 1, 4, tzinfo=UTC),
                ],
                "user_id": ["a", "a", "a", "b"],
                "occurred": [None, 1, 1, 1],
                "event_id": ["z", "a", "c", "d"],
            }
        ),
    )
    con.create_table(
        "users",
        pa.table(
            {
                "id": ["a", "b", "c"],
                "entered": [
                    datetime(2025, 1, 1, tzinfo=UTC),
                    datetime(2025, 1, 1, tzinfo=UTC),
                    datetime(2025, 1, 1, tzinfo=UTC),
                ],
                "exited": [None, datetime(2025, 1, 4, tzinfo=UTC), None],
                "observed_from": [None, datetime(2024, 12, 1, tzinfo=UTC), None],
                "observed_until": [datetime(2025, 2, 1, tzinfo=UTC), None, None],
            }
        ),
    )
    catalog = {
        "schema_version": 3,
        "day_boundary": "UTC-05:00",
        "dialect": "duckdb",
        "sources": {
            "events": {
                "relation": {"kind": "table", "name": "events"},
                "time": "ts",
                "units": {"user": "user_id"},
                "events": ["occurred"],
                "properties": [],
                "dimensions": [],
            }
        },
        "events": {"occurred": {"source": "events", "column": "occurred"}},
        "properties": {},
        "dimensions": {},
        "measures": {},
        "metrics": {},
    }
    model = Model.from_catalog(
        Catalog.model_validate(catalog),
        con=con,
        readiness={"events": Coverage("2025-01-01", "2025-01-31")},
        units={
            "user": UnitSource(
                "users", "id", "entered", "exited", "observed_from", "observed_until"
            )
        },
        event_ids={"events": "event_id"},
    )
    try:
        yield model
    finally:
        con.disconnect()


def rows(table):
    return table.to_pyarrow().to_pylist()


def candidate_rows(design, model):
    anchors = compile_anchors(design, model)
    anchors.validate(execute=lambda query: query.to_pyarrow())
    return rows(anchors.table)


def test_fixed_date_uses_declared_roster_not_event_population(native_model):
    design = Design(unit="user", anchor=FixedDate(date(2025, 1, 3)))
    result = candidate_rows(design, native_model)
    resolved = datetime(2025, 1, 3, 5, tzinfo=UTC)
    assert _declared_origin_bounds(design, native_model) == (resolved, resolved)
    assert sorted(row["unit"] for row in result) == ["a", "b", "c"]
    assert {row["t0"] for row in result} == {datetime(2025, 1, 3, 5, tzinfo=UTC)}
    assert {row["anchor_id"] for row in result} == {"fixed"}


def test_fixed_date_keeps_exact_aware_time_zero(native_model):
    instant = datetime(2025, 1, 3, 12, 34, 56, 123456, tzinfo=UTC)
    result = candidate_rows(Design(unit="user", anchor=FixedDate(instant)), native_model)
    assert {row["t0"] for row in result} == {instant}


@pytest.mark.parametrize(
    ("unit", "anchor", "reference"),
    [
        ("user", FixedDate(date(2025, 1, 3)), "roster"),
        ("user", Schedule("1d", "2025-01-02", "2025-01-03"), "roster"),
        ("account", EventAnchor("occurred"), "occurred"),
    ],
)
def test_candidate_unit_refusal_matches_static_validation(native_model, unit, anchor, reference):
    model = Model.from_catalog(
        native_model.catalog,
        con=native_model.con,
        readiness=native_model.readiness,
    )
    design = Design(unit=unit, anchor=anchor)
    with pytest.raises(TerrineError) as static_error:
        design.validate(model)
    with pytest.raises(TerrineError) as compile_error:
        compile_anchors(design, model)
    for error in (static_error.value, compile_error.value):
        assert error.code == "terrine.design.incompatible_unit"
        assert error.context["unit"] == unit
        assert error.context["name"] == reference


def test_event_anchor_requires_event_declared_by_bound_source(native_model):
    definition = native_model.catalog.model_dump(mode="python")
    definition["events"]["ghost"] = {"source": "events", "column": "occurred"}
    model = Model.from_catalog(
        Catalog.model_validate(definition),
        con=native_model.con,
        readiness=native_model.readiness,
    )
    design = Design(unit="user", anchor=EventAnchor("ghost"))
    with pytest.raises(TerrineError) as static_error:
        design.validate(model)
    with pytest.raises(TerrineError) as compile_error:
        compile_anchors(design, model)
    assert static_error.value.code == compile_error.value.code == "terrine.design.missing_reference"
    assert compile_error.value.context["kind"] == "bound event"


def test_roster_observation_bounds_are_independent_of_exit(native_model):
    result = candidate_rows(Design(unit="user", anchor=FixedDate(date(2025, 1, 3))), native_model)
    user_b = next(row for row in result if row["unit"] == "b")
    assert user_b["_observed_from"] == datetime(2024, 12, 1, tzinfo=UTC)
    assert user_b["_observed_until"] is None


def test_schedule_end_is_the_last_scheduled_day_and_roster_lifetime_half_open(native_model):
    # The model's day boundary is UTC-05:00, so local midnight is 05:00Z.
    design = Design(unit="user", anchor=Schedule("1d", "2025-01-02", "2025-01-03"))
    result = candidate_rows(design, native_model)
    assert {(row["unit"], row["t0"]) for row in result} == {
        (unit, datetime(2025, 1, day, 5, tzinfo=UTC)) for unit in "abc" for day in (2, 3)
    }
    single = candidate_rows(
        Design(unit="user", anchor=Schedule("1d", "2025-01-02", "2025-01-02")), native_model
    )
    assert {row["t0"] for row in single} == {datetime(2025, 1, 2, 5, tzinfo=UTC)}
    # A schedule with no living roster units still has conservative declared bounds.
    native_model.con.raw_sql(
        "UPDATE users SET entered = TIMESTAMPTZ '2026-01-01 00:00:00+00', exited = NULL"
    )
    assert candidate_rows(design, native_model) == []
    assert _declared_origin_bounds(design, native_model) == (
        datetime(2025, 1, 2, 5, tzinfo=UTC),
        datetime(2025, 1, 3, 5, tzinfo=UTC),
    )


def test_month_schedule_candidate_rows_match_python_instants(native_model):
    schedule = Schedule("1mo", "2025-01-31", "2025-03-31")
    design = Design(unit="user", anchor=schedule)
    result = candidate_rows(design, native_model)
    assert _declared_origin_bounds(design, native_model) == (
        datetime(2025, 1, 31, 5, tzinfo=UTC),
        datetime(2025, 3, 31, 5, tzinfo=UTC),
    )
    expected = schedule.instants(native_model.day_boundary)
    assert expected == tuple(
        datetime(2025, month, day, 5, tzinfo=UTC) for month, day in ((1, 31), (2, 28), (3, 31))
    )
    assert sorted({row["t0"] for row in result}) == sorted(expected)
    assert {row["anchor_id"] for row in result} == {f"schedule:{k}" for k in range(len(expected))}
    assert {(row["anchor_id"], row["t0"]) for row in result} == {
        (f"schedule:{k}", instant) for k, instant in enumerate(expected)
    }


def test_date_anchor_range_end_includes_that_whole_local_day(native_model):
    def anchors(anchor_range):
        design = Design(
            unit="user", anchor=EventAnchor("occurred", "each"), anchor_range=anchor_range
        )
        return [(row["unit"], row["t0"]) for row in candidate_rows(design, native_model)]

    # Local Jan 3 is [Jan 3 05:00Z, Jan 4 05:00Z): a's 12:00Z event stays and b's Jan 4
    # 00:00Z event falls at b's exit, outside b's half-open roster lifetime.
    assert anchors(AnchorRange(start=date(2025, 1, 3), end=date(2025, 1, 3))) == [
        ("a", datetime(2025, 1, 3, 12, tzinfo=UTC))
    ]
    assert (
        anchors(AnchorRange(end=date(2025, 1, 2))) == [("a", datetime(2025, 1, 2, tzinfo=UTC))] * 2
    )


def test_event_first_uses_exact_t0_and_stable_id_for_ties(native_model):
    design = Design(unit="user", anchor=EventAnchor("occurred", "first"))
    assert _declared_origin_bounds(design, native_model) is None
    result = candidate_rows(design, native_model)
    user_a = next(row for row in result if row["unit"] == "a")
    assert user_a["t0"] == datetime(2025, 1, 2, tzinfo=UTC)
    assert user_a["anchor_id"].endswith(":1:a")
    assert user_a["_observed_until"] == datetime(2025, 2, 1, tzinfo=UTC)


def test_nullable_fact_values_still_represent_each_events(native_model):
    result = candidate_rows(
        Design(unit="user", anchor=EventAnchor("occurred", "each")), native_model
    )
    assert len(result) == 3
    assert any(row["anchor_id"].endswith(":1:z") for row in result)


@pytest.mark.parametrize("offset", ["0s", "1d"])
def test_first_event_is_selected_before_range_filter(native_model, offset):
    design = Design(
        unit="user",
        anchor=EventAnchor("occurred", "first", offset=offset),
        anchor_range=AnchorRange(start="2025-01-03"),
    )
    result = candidate_rows(design, native_model)
    assert all(row["unit"] != "a" for row in result)


def test_nth_event_is_selected_before_range_filter(native_model):
    design = Design(
        unit="user",
        anchor=EventAnchor("occurred", "nth", n=3),
        anchor_range=AnchorRange(start="2025-01-03"),
    )
    result = candidate_rows(design, native_model)
    user_a = next(row for row in result if row["unit"] == "a")
    assert user_a["t0"] == datetime(2025, 1, 3, 12, tzinfo=UTC)


@pytest.mark.parametrize("occurrence,n", [("first", None), ("nth", 3), ("each", None)])
def test_offset_shifts_selected_events_after_original_time_range(native_model, occurrence, n):
    bounds = AnchorRange(
        start=datetime(2025, 1, 2, tzinfo=UTC),
        end=datetime(2025, 1, 4, tzinfo=UTC),
    )
    original = candidate_rows(
        Design("user", EventAnchor("occurred", occurrence, n), anchor_range=bounds), native_model
    )
    shifted = candidate_rows(
        Design("user", EventAnchor("occurred", occurrence, n, offset="1d"), anchor_range=bounds),
        native_model,
    )
    times = (
        [datetime(2025, 1, 3, tzinfo=UTC)]
        if occurrence == "first"
        else [datetime(2025, 1, 4, 12, tzinfo=UTC)]
        if occurrence == "nth"
        else [
            datetime(2025, 1, 3, tzinfo=UTC),
            datetime(2025, 1, 3, tzinfo=UTC),
            datetime(2025, 1, 4, 12, tzinfo=UTC),
        ]
    )
    assert [(row["unit"], row["t0"]) for row in sorted(shifted, key=lambda row: row["t0"])] == [
        ("a", instant) for instant in times
    ]
    assert {row["anchor_id"] for row in original}.isdisjoint(row["anchor_id"] for row in shifted)
    assert {row["anchor_provenance"] for row in shifted} == {
        f"event:occurred:{occurrence}:offset:86400"
    }


def test_each_event_range_filters_selected_events(native_model):
    design = Design(
        unit="user",
        anchor=EventAnchor("occurred", "each"),
        anchor_range=AnchorRange(start=datetime(2025, 1, 3, tzinfo=UTC)),
    )
    result = candidate_rows(design, native_model)
    assert [(row["unit"], row["t0"]) for row in result] == [
        ("a", datetime(2025, 1, 3, 12, tzinfo=UTC))
    ]


def test_event_unit_missing_from_roster_has_null_observation_bounds(native_model):
    native_model.con.insert(
        "events",
        pa.table(
            {
                "ts": [datetime(2025, 1, 3, tzinfo=UTC)],
                "user_id": ["unlisted"],
                "occurred": [None],
                "event_id": ["unlisted-event"],
            }
        ),
    )
    result = candidate_rows(
        Design(unit="user", anchor=EventAnchor("occurred", "each")), native_model
    )
    unlisted = next(row for row in result if row["unit"] == "unlisted")
    assert unlisted["_observed_from"] is None
    assert unlisted["_observed_until"] is None


def test_duplicate_event_id_is_deferred_integrity_error(native_model):
    native_model.con.raw_sql("UPDATE events SET event_id = 'a' WHERE event_id = 'c'")
    anchors = compile_anchors(
        Design(unit="user", anchor=EventAnchor("occurred", "each")), native_model
    )
    with pytest.raises(TerrineError) as error:
        anchors.validate(execute=lambda query: query.to_pyarrow())
    assert error.value.code == "terrine.compile.anchor_integrity"


def test_event_ids_may_be_reused_across_units(native_model):
    native_model.con.raw_sql("DELETE FROM events")
    instant = datetime(2025, 1, 2, tzinfo=UTC)
    native_model.con.insert(
        "events",
        pa.table(
            {
                "ts": [instant, instant],
                "user_id": ["a", "b"],
                "occurred": [1, 1],
                "event_id": ["shared", "shared"],
            }
        ),
    )
    result = candidate_rows(
        Design(unit="user", anchor=EventAnchor("occurred", "each")), native_model
    )
    assert sorted((row["unit"], row["t0"]) for row in result) == [
        ("a", instant),
        ("b", instant),
    ]


_KEY_PROBLEMS = [
    (None, None, None),
    ("a", None, None),
    ("a", datetime(2025, 1, 2, tzinfo=UTC), None),
    ("a", datetime(2025, 1, 2, tzinfo=UTC), "x"),
    ("a", datetime(2025, 1, 2, tzinfo=UTC), "x"),
]


@pytest.mark.parametrize(
    ("event_ids", "problems", "check_key"),
    [
        ({"events": "event_id"}, _KEY_PROBLEMS, "null_event_unit"),
        ({"events": "event_id"}, _KEY_PROBLEMS[1:], "null_event_timestamp"),
        ({"events": "event_id"}, _KEY_PROBLEMS[2:], "null_event_id"),
        ({"events": "event_id"}, _KEY_PROBLEMS[3:], "duplicate_event_id"),
        ({"events": "event_id"}, [], None),
        ({}, _KEY_PROBLEMS[:1] * 2, "null_event_unit"),
    ],
)
def test_event_key_problems_are_reported_in_order(native_model, event_ids, problems, check_key):
    con = native_model.con
    con.raw_sql("DELETE FROM events")
    if problems:
        units, times, ids = zip(*problems, strict=True)
        con.insert(
            "events",
            pa.table(
                {
                    "ts": pa.array(times, type=pa.timestamp("us", tz="UTC")),
                    "user_id": pa.array(units, type=pa.string()),
                    "occurred": [1] * len(problems),
                    "event_id": pa.array(ids, type=pa.string()),
                }
            ),
        )
    # Without a roster, only the event keys and the anchor identity are checked.
    model = Model.from_catalog(
        native_model.catalog, con=con, readiness=native_model.readiness, event_ids=event_ids
    )
    anchors = compile_anchors(Design(unit="user", anchor=EventAnchor("occurred", "first")), model)
    executed = []

    def execute(query):
        executed.append(query)
        return con.to_pyarrow(query)

    if check_key is None:
        anchors.validate(execute=execute)
        assert len(executed) == 2
        return
    with pytest.raises(TerrineError) as error:
        anchors.validate(execute=execute)
    assert error.value.code == "terrine.compile.anchor_integrity"
    assert error.value.context == {"check_key": check_key}
    assert len(executed) == 1


def test_duplicate_candidate_identity_refuses_without_configured_event_ids(native_model):
    model = Model.from_catalog(
        native_model.catalog,
        con=native_model.con,
        readiness=native_model.readiness,
        units=native_model.units,
    )
    anchors = compile_anchors(Design(unit="user", anchor=EventAnchor("occurred", "each")), model)
    with pytest.raises(TerrineError) as error:
        anchors.validate(execute=lambda query: query.to_pyarrow())
    assert error.value.context["check_key"] == "ambiguous_event_identity"


def test_first_event_anchor_refuses_tied_timestamps_without_event_ids(native_model):
    model = Model.from_catalog(
        native_model.catalog,
        con=native_model.con,
        readiness=native_model.readiness,
        units=native_model.units,
        event_ids={},
    )
    anchors = compile_anchors(Design(unit="user", anchor=EventAnchor("occurred", "first")), model)
    with pytest.raises(TerrineError) as error:
        anchors.validate(execute=lambda query: query.to_pyarrow())
    assert error.value.context["check_key"] == "tied_event_timestamps"
    assert error.value.context["event"] == "occurred"
    assert error.value.context["source"] == "events"
    configured_model = Model.from_catalog(
        native_model.catalog,
        con=native_model.con,
        readiness=native_model.readiness,
        units=native_model.units,
        event_ids={"events": "event_id"},
    )
    configured_anchors = compile_anchors(
        Design(unit="user", anchor=EventAnchor("occurred", "first")), configured_model
    )
    configured_anchors.validate(execute=lambda query: query.to_pyarrow())


def test_anchor_validation_rejects_malformed_arrow_results(native_model):
    anchors = compile_anchors(Design(unit="user", anchor=FixedDate(date(2025, 1, 3))), native_model)
    malformed = pa.table({"invalid_count": pa.array([], type=pa.int64())})
    with pytest.raises(TerrineError) as error:
        anchors.validate(execute=lambda query: malformed)
    assert error.value.context["check_key"] == "invalid_executor_result"


def test_null_roster_key_refuses(native_model):
    native_model.con.insert(
        "users",
        pa.table(
            {
                "id": pa.array([None, None, "a", "a"], type=pa.string()),
                "entered": pa.nulls(4, type=pa.timestamp("us", tz="UTC")),
                "exited": pa.nulls(4, type=pa.timestamp("us", tz="UTC")),
                "observed_from": pa.nulls(4, type=pa.timestamp("us", tz="UTC")),
                "observed_until": pa.nulls(4, type=pa.timestamp("us", tz="UTC")),
            }
        ),
    )
    anchors = compile_anchors(Design(unit="user", anchor=FixedDate(date(2025, 1, 3))), native_model)
    with pytest.raises(TerrineError) as error:
        anchors.validate(execute=lambda query: query.to_pyarrow())
    assert error.value.code == "terrine.compile.anchor_integrity"
    assert error.value.context == {"check_key": "null_roster_key"}


def test_roster_key_named_like_aggregate_alias_is_checked(native_model):
    native_model.con.create_table(
        "alias_roster",
        pa.table({"invalid_count": ["a", "a"], "n": [1, 2]}),
    )
    model = Model.from_catalog(
        native_model.catalog,
        con=native_model.con,
        readiness=native_model.readiness,
        units={"user": UnitSource("alias_roster", "invalid_count", None, None, None, None)},
    )
    anchors = compile_anchors(Design(unit="user", anchor=FixedDate(date(2025, 1, 3))), model)
    with pytest.raises(TerrineError) as error:
        anchors.validate(execute=lambda query: query.to_pyarrow())
    assert error.value.context["check_key"] == "duplicate_roster_key"


@pytest.mark.parametrize("column", ["user_id", "ts"])
def test_event_tie_check_accepts_physical_column_named_n(native_model, column):
    native_model.con.raw_sql("DELETE FROM events WHERE event_id = 'z'")
    native_model.con.raw_sql(f'ALTER TABLE events RENAME COLUMN "{column}" TO n')
    definition = native_model.catalog.model_dump(mode="python")
    source = definition["sources"]["events"]
    if column == "user_id":
        source["units"]["user"] = "n"
    else:
        source["time"] = "n"
    model = Model.from_catalog(
        Catalog.model_validate(definition),
        con=native_model.con,
        readiness=native_model.readiness,
    )
    result = candidate_rows(Design(unit="user", anchor=EventAnchor("occurred", "first")), model)
    assert {row["unit"]: row["t0"] for row in result} == {
        "a": datetime(2025, 1, 2, tzinfo=UTC),
        "b": datetime(2025, 1, 4, tzinfo=UTC),
    }


def test_duplicate_roster_key_refuses(native_model):
    native_model.con.insert(
        "users",
        pa.table(
            {
                "id": ["a"],
                "entered": pa.array([None], type=pa.timestamp("us", tz="UTC")),
                "exited": pa.array([None], type=pa.timestamp("us", tz="UTC")),
                "observed_from": pa.array([None], type=pa.timestamp("us", tz="UTC")),
                "observed_until": pa.array([None], type=pa.timestamp("us", tz="UTC")),
            }
        ),
    )
    anchors = compile_anchors(Design(unit="user", anchor=FixedDate(date(2025, 1, 3))), native_model)
    with pytest.raises(TerrineError) as error:
        anchors.validate(execute=lambda query: query.to_pyarrow())
    assert error.value.code == "terrine.compile.anchor_integrity"


def _submicro_model(value: int):
    con = ibis.duckdb.connect()
    con.create_table(
        "events",
        pa.table(
            {
                "ts": pa.array([value], type=pa.timestamp("ns")),
                "user_id": ["u"],
            }
        ),
    )
    catalog = Catalog.model_validate(
        {
            "schema_version": 3,
            "day_boundary": "UTC",
            "dialect": "duckdb",
            "sources": {
                "events": {
                    "relation": {"kind": "table", "name": "events"},
                    "time": "ts",
                    "units": {"user": "user_id"},
                    "events": ["occurred"],
                    "properties": [],
                    "dimensions": [],
                }
            },
            "events": {"occurred": {"source": "events", "column": None}},
            "properties": {},
            "dimensions": {},
            "measures": {},
            "metrics": {},
        }
    )
    return Model.from_catalog(
        catalog, con=con, readiness={"events": Coverage("2025-01-01", "2025-01-31")}
    )


def test_submicrosecond_event_timestamp_refuses_during_explicit_validation():
    design = Design(unit="user", anchor=EventAnchor("occurred"))
    model = _submicro_model(1_700_000_000_000_000_123)
    try:
        anchors = compile_anchors(design, model)
        with pytest.raises(TerrineError) as error:
            anchors.validate(execute=lambda query: query.to_pyarrow())
        assert error.value.code == "terrine.compile.anchor_timestamp_precision"
        assert error.value.context["column"] == "ts"
    finally:
        model.con.disconnect()


def test_persisted_anchor_validation_preserves_source_precision_refusal():
    design = Design(unit="user", anchor=EventAnchor("occurred"))
    model = _submicro_model(1_700_000_000_000_000_123)
    try:
        ordinary = compile_anchors(design, model)
        persisted = ibis.memtable(model.con.to_pyarrow(ordinary.table))
        reused = compile_anchors(design, model, persisted=persisted)
        with pytest.raises(TerrineError) as error:
            reused.validate(execute=lambda query: query.to_pyarrow())
        assert error.value.code == "terrine.compile.anchor_timestamp_precision"
        assert error.value.context["column"] == "ts"
    finally:
        model.con.disconnect()


@pytest.mark.parametrize(
    ("anchor_range", "included"),
    [
        (None, True),
        (AnchorRange("1600-01-01", "2500-01-01"), True),
        (AnchorRange("1600-01-01", "1601-01-01"), False),
        (AnchorRange("2500-01-01", "2501-01-01"), False),
    ],
)
def test_microsecond_aligned_nanosecond_timestamp_remains_exact(anchor_range, included):
    design = Design(unit="user", anchor=EventAnchor("occurred"), anchor_range=anchor_range)
    model = _submicro_model(1_700_000_000_000_001_000)
    try:
        anchors = compile_anchors(design, model)
        anchors.validate(execute=lambda query: query.to_pyarrow())
        result = rows(anchors.table)
        assert [row["t0"] for row in result] == (
            [datetime(2023, 11, 14, 22, 13, 20, 1, tzinfo=UTC)] if included else []
        )
    finally:
        model.con.disconnect()


def test_aware_timestamp_identity_is_timezone_and_unrelated_column_independent(native_model):
    native_model.con.raw_sql("DELETE FROM events WHERE event_id <> 'c'")
    native_model.con.raw_sql("ALTER TABLE events ADD COLUMN event_id_ts TIMESTAMPTZ")
    native_model.con.raw_sql("UPDATE events SET event_id_ts = ts")
    design = Design(unit="user", anchor=EventAnchor("occurred"))
    for event_ids in ({}, {"events": "event_id_ts"}):
        model = Model.from_catalog(
            native_model.catalog,
            con=native_model.con,
            readiness=native_model.readiness,
            units=native_model.units,
            event_ids=event_ids,
        )
        identities = []
        for timezone in ("UTC", "America/Los_Angeles"):
            native_model.con.raw_sql(f"SET TimeZone = '{timezone}'")
            anchors = compile_anchors(design, model)
            anchors.validate(execute=lambda query: query.to_pyarrow())
            identities.append(rows(anchors.table)[0]["anchor_id"])
        assert identities[0] == identities[1]
    native_model.con.raw_sql("ALTER TABLE events ADD COLUMN _ANCHOR_IDENTITY_TEXT VARCHAR")
    native_model.con.raw_sql("UPDATE events SET _ANCHOR_IDENTITY_TEXT = 'unrelated'")
    with pytest.raises(TerrineError) as error:
        candidate_rows(design, model)
    assert error.value.code == "terrine.execution.invalid_input_binding"
    rebound = Model.from_catalog(
        model.catalog,
        con=model.con,
        readiness=model.readiness,
        units=model.units,
        event_ids=model.event_ids,
    )
    assert candidate_rows(design, rebound)[0]["anchor_id"] == identities[-1]


@pytest.mark.parametrize("anchor", [FixedDate("2025-01-03"), EventAnchor("occurred")])
@pytest.mark.parametrize("value", [None, float("nan")])
def test_unknown_filter_membership_refuses(native_model, anchor, value):
    from terrine.data import Events

    con = native_model.con
    con.raw_sql("ALTER TABLE events ADD COLUMN score DOUBLE DEFAULT 1")
    con.raw_sql(
        "UPDATE events SET score = "
        + ("NULL" if value is None else "'NaN'::DOUBLE")
        + " WHERE event_id = 'a'"
    )
    model = Model.from_tables(
        con,
        units=native_model.units,
        events={
            "occurred": Events(
                "events",
                time="ts",
                key="user_id",
                where={"score__gt": 0},
                complete=("2025-01-01", "2025-01-31"),
            )
        },
        event_ids={"occurred": "event_id"},
    )
    anchors = compile_anchors(Design("user", anchor), model)
    with pytest.raises(TerrineError) as error:
        anchors.validate(execute=con.to_pyarrow)
    assert error.value.code == "terrine.compile.anchor_integrity"
    assert error.value.context["check_key"] == "unknown_event_filter_value"


def test_definitively_excluded_rows_with_nulls_are_allowed(native_model):
    from terrine.data import Events

    con = native_model.con
    con.raw_sql("""
        ALTER TABLE events ADD COLUMN kind VARCHAR DEFAULT 'purchase';
        ALTER TABLE events ADD COLUMN status VARCHAR DEFAULT 'paid';
        UPDATE events SET kind = 'signup', status = NULL WHERE event_id = 'a';
    """)
    model = Model.from_tables(
        con,
        units=native_model.units,
        events={
            "occurred": Events(
                "events",
                time="ts",
                key="user_id",
                where={"kind": "purchase", "status": "paid"},
                complete=("2025-01-01", "2025-01-31"),
            )
        },
        event_ids={"occurred": "event_id"},
    )
    result = candidate_rows(Design("user", EventAnchor("occurred", occurrence="each")), model)
    assert len(result) == 2
    assert {(r["unit"], r["t0"].day) for r in result} == {("a", 2), ("a", 3)}

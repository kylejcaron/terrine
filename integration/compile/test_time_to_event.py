import math
from datetime import UTC, datetime, time, timedelta

import pyarrow as pa
import pytest

from terrine.data import Budget, EligibilitySummary, MaterializedFrame
from terrine.errors import TerrineError
from terrine.spec import Design, EventAnchor, FixedDate, event_time
from terrine.spec.design import Treatment
from terrine.spec.trajectory import LifeTable, TimeToEvent
from tests.compile.test_time_to_event import _collect, _model


def test_life_table_grouping_features_retain_conservative_surrogate_timing():
    from examples.trajectories_survival import _model as trajectory_model
    from terrine import Budget, Model, UnitSource, agg, asof, eq, gt, recipes
    from terrine.export import ArrowSurrogate, to_surrogate_arrow

    con, model = trajectory_model()
    try:
        life = (
            recipes.life_table(
                start_event="purchase",
                end_event="churn",
                bin="7d",
                group_by={
                    "region": asof("region", before="-1d"),
                    "north": eq(asof("region", before="-1d"), "north"),
                },
                administrative_cutoff=datetime(2025, 1, 22, tzinfo=UTC),
            )
            .build(model)
            .materialize(budget=Budget(max_rows=100, max_output_bytes=1_000_000))
        )
        for feature in ("region", "north"):
            surrogate = to_surrogate_arrow(life, features=(feature,), outcomes=("events",))
            restored = ArrowSurrogate.from_arrow(surrogate.to_arrow())
            timing = life.provenance.expression_timings[feature]
            assert timing.point_time_column is None
            assert timing.start_bound_column is not None
            assert timing.end_bound_column is not None
            assert timing.start_bound_column in restored.data.column_names
            assert timing.end_bound_column in restored.data.column_names
            for row in life.table.to_pylist():
                assert row[timing.start_bound_column] == datetime(2024, 12, 31, tzinfo=UTC)
                assert row[timing.end_bound_column] == (
                    datetime(2025, 1, 14, tzinfo=UTC)
                    if row["north"]
                    else datetime(2024, 12, 31, tzinfo=UTC)
                )
        definition = model.catalog.model_dump(mode="python")
        definition["sources"]["profiles"]["events"] = ["profile"]
        definition["events"]["profile"] = {"source": "profiles", "column": None}
        definition["measures"]["recent_north"] = {
            "event": "profile",
            "aggregation": "count",
            "filters": [{"property": "region", "op": "equals", "values": ["north"]}],
        }
        definition["metrics"]["recent_north"] = {
            "kind": "mean",
            "unit": "user",
            "measure": "recent_north",
        }
        grouped_model = Model.from_catalog(
            definition,
            con=con,
            units={"user": UnitSource("users", "id")},
            readiness=model.readiness,
        )
        grouped = (
            recipes.life_table(
                start_event="purchase",
                end_event="churn",
                bin="7d",
                group_by={"positive_origin": gt(agg("recent_north", window=("-2d", "0s")), 0)},
                administrative_cutoff=datetime(2025, 1, 22, tzinfo=UTC),
            )
            .build(grouped_model)
            .materialize(budget=Budget(max_rows=100, max_output_bytes=1_000_000))
        )
        rows = grouped.table.to_pylist()
        assert sorted(
            (row["positive_origin"], row["at_risk"], row["events"])
            for row in rows
            if row["time_bin"] == 0
        ) == [(False, 2, 1), (True, 1, 0)]
        meta = grouped.columns["positive_origin"]
        assert all(row[meta.complete_column] is True for row in rows)
        assert all(row[meta.reason_column] is None for row in rows)
    finally:
        con.disconnect()


def test_life_table_caps_aggregated_output_not_subject_records():
    con, model = _model()
    try:
        con.raw_sql(
            "DELETE FROM outcomes WHERE user_id = 'u1' "
            "AND ts = TIMESTAMPTZ '2025-01-01 00:00:00+00'"
        )
        frame = Design(
            "user",
            EventAnchor("signup", occurrence="first"),
            shape=LifeTable(TimeToEvent("churn"), "7d"),
            administrative_cutoff=datetime(2025, 1, 4, tzinfo=UTC),
        ).build(model)
        table = frame.materialize(budget=Budget(max_rows=1)).table
        assert table["at_risk"].to_pylist() == [2]
        assert table["events"].to_pylist() == [1]
        assert table["censored_by_reason"].to_pylist() == [[("administrative_cutoff", 1)]]
        with pytest.raises(TerrineError) as error:
            frame.materialize(budget=Budget(max_output_bytes=table.nbytes - 1))
        assert error.value.code == "terrine.budget.output_bytes_exceeded"
    finally:
        con.disconnect()


def test_prevalent_events_are_excluded_and_cutoff_equality_is_censored():
    con, model = _model()
    try:
        design = Design(
            "user",
            EventAnchor("signup", occurrence="first"),
            treatment=Treatment("treated", known_at_t0=True),
            shape=TimeToEvent("churn"),
            administrative_cutoff=datetime(2025, 1, 4, tzinfo=UTC),
        )
        frame = design.build(model).materialize(include_population=True)
        restored = MaterializedFrame.from_arrow(frame.to_pyarrow())
        rows = restored.table.to_pylist()
        assert sorted(
            (row["unit"], row["event_time"], row["event"], row["treatment"]) for row in rows
        ) == [
            ("u1", datetime(2025, 1, 1, tzinfo=UTC), True, True),
            ("u2", None, False, False),
        ]
        assert restored.provenance.eligibility_summary == EligibilitySummary(3, 0, 0, 3)
        flow = restored.provenance.survival_flow
        assert flow is not None
        assert (flow.eligible_subjects, flow.prevalent_exclusions, flow.retained_records) == (
            3,
            1,
            2,
        )
        assert (flow.emitted_grain, flow.emitted_rows) == ("person_records", 2)
        assert all(row["duration"] is not None for row in rows)
        assert pa.types.is_duration(restored.table.schema.field("duration").type)
        assert restored.roles.treatment == "treatment"
        assert "treatment" in restored.columns
        treatment_meta = restored.columns["treatment"]
        assert all(
            column is None or column in restored.table.column_names
            for column in (
                treatment_meta.observed_from_column,
                treatment_meta.observed_until_column,
                treatment_meta.complete_column,
                treatment_meta.reason_column,
            )
        )
    finally:
        con.disconnect()


@pytest.mark.parametrize("all_prevalent", [False, True], ids=["excluded_group", "all_prevalent"])
def test_grouped_life_table_accounts_for_exclusions_before_binning(all_prevalent, monkeypatch):
    from terrine.execution.inputs import _DuckDBSession

    executed = 0
    original = _DuckDBSession.execute

    def execute(self, con, query, sql):
        nonlocal executed
        executed += 1
        return original(self, con, query, sql)

    monkeypatch.setattr(_DuckDBSession, "execute", execute)
    con, model = _model()
    try:
        if all_prevalent:
            con.raw_sql("""
                INSERT INTO outcomes VALUES
                    ('u1', TIMESTAMPTZ '2024-12-31 00:00:00+00'),
                    ('u2', TIMESTAMPTZ '2025-01-01 00:00:00+00')
            """)
        view = (
            Design(
                "user",
                EventAnchor("signup"),
                features={"prior": event_time("churn", window=("-2d", "0s"))},
                shape=LifeTable(TimeToEvent("churn"), "1d", group_by=("prior",)),
                administrative_cutoff=datetime(2025, 1, 4, tzinfo=UTC),
            )
            .build(model)
        )
        budget = Budget(max_rows=0 if all_prevalent else 3)
        ordinary = view.materialize(budget=budget)
        assert ordinary.provenance.survival_flow is None
        ordinary_reads, executed = executed, 0
        frame = view.materialize(budget=budget, include_population=True)
        assert executed == ordinary_reads + 1
        assert frame.table.equals(ordinary.table)
        assert frame.provenance.eligibility_summary == EligibilitySummary(3, 0, 0, 3)
        expected_rows = 0 if all_prevalent else 3
        assert frame.table.num_rows == expected_rows
        assert frame.table["prior"].to_pylist() == [None] * expected_rows
        flow = frame.provenance.survival_flow
        assert flow is not None
        assert flow.group_by == ("prior",)
        assert (flow.emitted_grain, flow.emitted_rows) == ("group_bins", expected_rows)
        assert flow.eligible_subjects == 3
        assert flow.prevalent_exclusions == (3 if all_prevalent else 1)
        assert flow.retained_records == (0 if all_prevalent else 2)
        group_counts = {
            group.values: (
                group.eligible_subjects,
                group.prevalent_exclusions,
                group.retained_records,
            )
            for group in flow.groups
        }
        jan_1 = datetime(2025, 1, 1, tzinfo=UTC)
        if all_prevalent:
            assert group_counts == {
                (datetime(2024, 12, 31, tzinfo=UTC),): (1, 1, 0),
                (jan_1,): (2, 2, 0),
            }
        else:
            assert group_counts == {(None,): (2, 0, 2), (jan_1,): (1, 1, 0)}
        assert MaterializedFrame.from_arrow(frame.to_pyarrow()).provenance.survival_flow == flow
        assert MaterializedFrame.from_json(frame.to_json()).provenance.survival_flow == flow
    finally:
        con.disconnect()


@pytest.mark.parametrize(
    ("value_sql", "expected"),
    [
        ("from_hex('00ff')", b"\x00\xff"),
        ("TIME '13:24:56'", time(13, 24, 56)),
        ("'NaN'::DOUBLE", math.nan),
    ],
    ids=["binary", "time", "nan"],
)
def test_life_table_preserves_roster_group_in_portable_metadata(value_sql, expected):
    from terrine import Model, UnitSource, asof

    con, model = _model()
    try:
        con.raw_sql(f"CREATE TABLE users AS SELECT user_id AS id, {value_sql} AS band FROM anchors")
        model = Model.from_catalog(
            model.catalog,
            con=con,
            units={"user": UnitSource("users", "id", attributes=("band",))},
            readiness=model.readiness,
        )
        frame = (
            Design(
                "user",
                EventAnchor("signup"),
                features={"band": asof("band")},
                shape=LifeTable(TimeToEvent("churn"), "1d", group_by=("band",)),
                administrative_cutoff=datetime(2025, 1, 4, tzinfo=UTC),
            )
            .build(model)
            .materialize(include_population=True)
        )
        flow = frame.provenance.survival_flow
        assert flow is not None
        assert {group.values for group in flow.groups} == {(expected,)}
        assert [row["at_risk"] for row in frame.table.to_pylist() if row["time_bin"] == 0] == [2]
        assert MaterializedFrame.from_arrow(frame.to_pyarrow()).provenance.survival_flow == flow
        assert MaterializedFrame.from_json(frame.to_json()).provenance.survival_flow == flow
    finally:
        con.disconnect()


@pytest.mark.parametrize(
    ("value_sql", "is_expected_type"),
    [("[1, 2]", pa.types.is_list), ("INTERVAL '1 month'", pa.types.is_duration)],
    ids=["list", "interval"],
)
def test_empty_grouped_life_table_reports_totals_without_portable_labels(
    value_sql, is_expected_type
):
    from terrine import Model, UnitSource, asof

    con, model = _model()
    try:
        con.raw_sql(f"""
            CREATE TABLE users AS SELECT user_id AS id, {value_sql} AS band FROM anchors;
            INSERT INTO outcomes
                SELECT user_id, TIMESTAMPTZ '2024-12-31 00:00:00+00' FROM anchors;
        """)
        model = Model.from_catalog(
            model.catalog,
            con=con,
            units={"user": UnitSource("users", "id", attributes=("band",))},
            readiness=model.readiness,
        )
        view = Design(
            "user",
            EventAnchor("signup"),
            features={"band": asof("band")},
            shape=LifeTable(TimeToEvent("churn"), "1d", group_by=("band",)),
            administrative_cutoff=datetime(2025, 1, 4, tzinfo=UTC),
        ).build(model)
        ordinary = view.materialize()
        audited = view.materialize(include_population=True)
        assert ordinary.table.equals(audited.table)
        assert audited.table.num_rows == 0 and is_expected_type(audited.table["band"].type)
        flow = audited.provenance.survival_flow
        assert flow is not None
        assert (flow.eligible_subjects, flow.prevalent_exclusions, flow.retained_records) == (
            3,
            3,
            0,
        )
        assert not flow.group_by and not flow.groups
    finally:
        con.disconnect()


def test_life_table_population_uses_winsorized_group_keys():
    from decimal import Decimal

    from examples.trajectories_survival import _model as trajectory_model
    from terrine import Model, asof
    from terrine.spec.transforms import Winsorization

    con, model = trajectory_model()
    try:
        # u1/u2 are retained, u3 is prevalent and u4 has a null grouping value.
        con.raw_sql("ALTER TABLE profiles ADD COLUMN band INTEGER")
        con.raw_sql("UPDATE profiles SET band = right(user_id, 1)::INTEGER")
        con.raw_sql("""
            INSERT INTO events VALUES
                ('u1', TIMESTAMPTZ '2025-01-02 00:00:00+00', 'purchase', 0),
                ('u4', TIMESTAMPTZ '2025-01-02 00:00:00+00', 'purchase', 0)
        """)
        con.raw_sql("INSERT INTO churn_events VALUES ('u3', TIMESTAMPTZ '2025-01-12 00:00:00+00')")
        catalog = model.catalog.model_dump(mode="python")
        catalog["sources"]["profiles"]["properties"] = ["region", "band"]
        catalog["properties"]["band"] = {
            "source": "profiles",
            "column": "band",
            "dtype": "int",
            "as_of": "event_time",
        }
        model = Model.from_catalog(catalog, con=con, units=model.units, readiness=model.readiness)
        data = (
            Design(
                "user",
                EventAnchor("purchase"),
                features={"band": asof("band", before="-1d")},
                shape=LifeTable(TimeToEvent("churn"), "7d", group_by=("band",)),
                administrative_cutoff=datetime(2025, 1, 14, tzinfo=UTC),
            )
            .build(model)
            .winsorize(Winsorization("band", lower="0", upper="0.5"))
            .materialize(budget=Budget(max_rows=4), include_population=True)
        )
        assert data.table["band"].type == pa.decimal128(1, 1)
        assert set(data.table["band"].to_pylist()) == {Decimal("0.5"), None}
        assert data.provenance.eligibility_summary == EligibilitySummary(4, 0, 0, 4)
        flow = data.provenance.survival_flow
        assert flow is not None
        assert {
            group.values: (
                group.eligible_subjects,
                group.prevalent_exclusions,
                group.retained_records,
            )
            for group in flow.groups
        } == {(Decimal("0.5"),): (3, 1, 2), (None,): (1, 0, 1)}
        assert all(
            group.values[0] is None or isinstance(group.values[0], Decimal) for group in flow.groups
        )
    finally:
        con.disconnect()


@pytest.mark.parametrize("shape", ["cross_section", TimeToEvent("churn")])
def test_landmark_features_and_survival_followup_use_shifted_entry(shape):
    con, model = _model()
    try:
        con.raw_sql(
            "INSERT INTO entries VALUES "
            "('u2', TIMESTAMPTZ '2025-01-02 12:00:00+00'), "
            "('u2', TIMESTAMPTZ '2025-01-03 00:00:00+00'), "
            "('u2', TIMESTAMPTZ '2025-01-03 01:00:00+00')"
        )
        design = Design(
            "user",
            EventAnchor("signup", offset="1d"),
            features={
                "latest_entry": event_time("enrolled", window=("-1d", "0s"), occurrence="last")
            },
            shape=shape,
        )
        frame = design.build(model).materialize()
        restored = MaterializedFrame.from_arrow(frame.to_pyarrow())
        rows = {row["unit"]: row for row in restored.table.to_pylist()}
        assert restored.provenance.design_hash == design.spec_hash
        assert rows["u2"]["t0"] == datetime(2025, 1, 3, tzinfo=UTC)
        assert rows["u2"]["latest_entry"] == datetime(2025, 1, 2, 12, tzinfo=UTC)
        timing = restored.provenance.expression_timings["latest_entry"]
        assert timing.end_bound_column is not None
        assert rows["u2"][timing.end_bound_column] == rows["u2"]["t0"]
        if shape == "cross_section":
            assert set(rows) == {"u1", "u2", "u3"}
            assert rows["u1"]["latest_entry"] is None
            assert rows["u3"]["latest_entry"] == datetime(2025, 1, 3, tzinfo=UTC)
        else:
            assert set(rows) == {"u2"}
            assert rows["u2"]["event"] is True
            assert rows["u2"]["event_time"] == datetime(2025, 1, 4, tzinfo=UTC)
            assert rows["u2"]["duration"] == timedelta(days=1)
    finally:
        con.disconnect()


def test_unobserved_initial_history_is_explained_and_retained():
    con, model = _model(outcome_start="2025-01-02")
    try:
        design = Design(
            "user", EventAnchor("signup", occurrence="first"), shape=TimeToEvent("churn")
        )
        summary = design.describe(model)
        result = _collect(design, model)
        rows = {row["unit"]: row for row in result.to_pylist()}
        assert rows["u1"]["duration__complete"] is False
        assert rows["u1"]["duration__reason"] == "incomplete_initial_history"
        # The end event on 2025-01-03 was observed, but earlier history is missing.
        assert [rows["u1"][name] for name in ("duration", "event", "event_time")] == [None] * 3
        assert rows["u1"]["entry_time"] == datetime(2025, 1, 2, tzinfo=UTC)
        assert rows["u1"]["censor_time"] == datetime(2025, 1, 12, tzinfo=UTC)
        assert rows["u1"]["duration__reason"] in summary
        training = (
            design.build(model)
            .training_set(label="duration")
            .materialize(include_population=True)
        )
        assert training.table["unit"].to_pylist() == ["u2"]
        view = training.provenance.dataset_view
        assert view is not None
        assert view.counts_by_reason == {"incomplete_initial_history": 1}
        flow = training.provenance.survival_flow
        assert flow is not None
        assert flow.retained_records == 2
        assert flow.emitted_rows == 1
    finally:
        con.disconnect()


def test_non_delayed_entry_advance_without_prior_event_is_incomplete():
    con, model = _model()
    try:
        con.raw_sql("DELETE FROM outcomes WHERE user_id = 'u1'")
        con.raw_sql("INSERT INTO outcomes VALUES ('u1', TIMESTAMPTZ '2025-01-04 00:00:00+00')")
        con.raw_sql(
            "UPDATE entries SET ts = TIMESTAMPTZ '2025-01-03 00:00:00+00' WHERE user_id = 'u1'"
        )
        design = Design(
            "user",
            EventAnchor("signup", occurrence="first"),
            shape=TimeToEvent("churn", entry_event="enrolled"),
        )
        rows = {row["unit"]: row for row in _collect(design, model).to_pylist()}
        assert rows["u1"]["duration__complete"] is False
        assert rows["u1"]["duration__reason"] == "incomplete_initial_history"
    finally:
        con.disconnect()


def test_record_without_delayed_entry_is_null_but_counted_in_life_table():
    con, model = _model()
    try:
        con.raw_sql("DELETE FROM entries WHERE user_id = 'u2'")
        con.raw_sql(
            "DELETE FROM outcomes WHERE user_id = 'u1' "
            "AND ts = TIMESTAMPTZ '2025-01-01 00:00:00+00'"
        )
        shape = TimeToEvent("churn", entry_event="enrolled", delayed_entry=True)
        anchor = EventAnchor("signup", occurrence="first")
        survival = Design("user", anchor, shape=shape).build(model).materialize()
        reasons = dict(
            zip(
                survival.table["unit"].to_pylist(),
                survival.table["duration__reason"].to_pylist(),
                strict=True,
            )
        )
        assert reasons == {"u1": None, "u2": "missing_delayed_entry"}
        values = survival.to_pandas(values_only=True).set_index("unit")
        assert values.loc["u1", "duration"] == timedelta(days=2)
        assert values.loc["u2", ["duration", "event", "event_time"]].isna().all()

        life = Design("user", anchor, shape=LifeTable(shape, "1d")).build(model).materialize()
        names = ("at_risk", "events", "censored", "censored_by_reason", "at_risk__complete")
        rows = sorted(life.table.to_pylist(), key=lambda row: row["time_bin"])
        assert [tuple(row[name] for name in names) for row in rows] == [
            (1, 0, 0, [], False),
            (2, 0, 0, [], False),
            (2, 1, 1, [("missing_delayed_entry", 1)], False),
        ]
    finally:
        con.disconnect()


def test_event_before_declared_delayed_entry_is_prevalent():
    con, model = _model(outcome_start="2025-01-02")
    try:
        design = Design(
            "user",
            EventAnchor("signup", occurrence="first"),
            shape=TimeToEvent("churn", entry_event="enrolled", delayed_entry=True),
        )
        rows = {row["unit"]: row for row in _collect(design, model).to_pylist()}
        assert "u1" not in rows
        assert rows["u2"]["entry_time"] == datetime(2025, 1, 2, tzinfo=UTC)
        assert rows["u2"]["event"] is True
        assert "u3" not in rows
    finally:
        con.disconnect()


def test_entry_and_exit_together_bound_followup_on_both_sides():
    con, model = _model(unit="u2")
    try:
        con.raw_sql(
            "UPDATE exits SET ts = TIMESTAMPTZ '2025-01-03 00:00:00+00' WHERE user_id = 'u2'"
        )
        design = Design(
            "user",
            FixedDate("2025-01-01"),
            shape=TimeToEvent(
                "churn", entry_event="enrolled", delayed_entry=True, exit_event="closed"
            ),
        )
        rows = {row["unit"]: row for row in _collect(design, model).to_pylist()}
        assert rows["u2"]["entry_time"] == datetime(2025, 1, 2, tzinfo=UTC)
        assert rows["u2"]["censor_time"] == datetime(2025, 1, 3, tzinfo=UTC)
        assert rows["u2"]["event"] is False
    finally:
        con.disconnect()


def test_administrative_cutoff_changes_followup_without_changing_readiness():
    con, model = _model()
    try:
        base = Design("user", EventAnchor("signup", occurrence="first"), shape=TimeToEvent("churn"))
        early = base.__class__(
            "user",
            base.anchor,
            shape=base.shape,
            administrative_cutoff=datetime(2025, 1, 4, tzinfo=UTC),
        )
        late = base.__class__(
            "user",
            base.anchor,
            shape=base.shape,
            administrative_cutoff=datetime(2025, 1, 5, tzinfo=UTC),
        )
        early_rows = {r["unit"]: r for r in _collect(early, model).to_pylist()}
        late_rows = {r["unit"]: r for r in _collect(late, model).to_pylist()}
        assert early_rows["u2"]["event"] is False
        assert late_rows["u2"]["event"] is True
        assert early_rows["u2"]["duration"] == timedelta(days=2)
        assert late_rows["u2"]["duration"] == timedelta(days=2)
    finally:
        con.disconnect()


def test_cutoff_before_anchor_is_not_emitted_as_complete_followup():
    con, model = _model()
    try:
        design = Design(
            "user",
            EventAnchor("signup", occurrence="first"),
            shape=TimeToEvent("churn"),
            administrative_cutoff=datetime(2024, 12, 31, tzinfo=UTC),
        )
        result = _collect(design, model)
        rows = result.to_pylist()
        assert rows
        for row in rows:
            assert row["duration__complete"] is False
            assert row["duration__reason"] == "no_eligible_followup"
            assert [row[name] for name in ("duration", "event", "event_time")] == [None] * 3
    finally:
        con.disconnect()


def test_nanosecond_events_support_coverage_outside_nanosecond_range():
    con, model = _model(outcome_start="1600-01-01", nanosecond_outcomes=True)
    try:
        result = _collect(
            Design("user", EventAnchor("signup", occurrence="first"), shape=TimeToEvent("churn")),
            model,
        )
        assert result.num_rows > 0
    finally:
        con.disconnect()


def test_nanosecond_event_after_python_microsecond_clamp_is_retained():
    con, model = _model(
        nanosecond_outcomes=True,
        outcome_end="2262-04-12",
    )
    try:
        con.raw_sql("DELETE FROM outcomes WHERE user_id = 'u1'")
        con.raw_sql(
            "INSERT INTO outcomes VALUES ('u1', TIMESTAMP_NS '2262-04-11 23:47:16.854775500')"
        )
        result = _collect(
            Design("user", EventAnchor("signup", occurrence="first"), shape=TimeToEvent("churn")),
            model,
        )
        rows = {row["unit"]: row for row in result.to_pylist()}
        assert rows["u1"]["event"] is True
    finally:
        con.disconnect()


def test_nanosecond_delayed_entry_keeps_entry_before_outcome_coverage():
    con, model = _model(
        outcome_start="2025-01-03",
        nanosecond_outcomes=True,
    )
    try:
        con.raw_sql("DELETE FROM outcomes WHERE user_id = 'u1' AND ts < TIMESTAMP_NS '2025-01-02'")
        result = _collect(
            Design(
                "user",
                EventAnchor("signup", occurrence="first"),
                shape=TimeToEvent("churn", entry_event="enrolled", delayed_entry=True),
            ),
            model,
        )
        rows = {row["unit"]: row for row in result.to_pylist()}
        assert rows["u1"]["duration__complete"] is True
    finally:
        con.disconnect()


def test_nanosecond_exit_before_outcome_coverage_is_not_ignored(monkeypatch):
    con, model = _model(
        outcome_start="2025-01-03",
        nanosecond_outcomes=True,
        unit="u1",
    )
    try:
        con.raw_sql("DELETE FROM outcomes WHERE user_id = 'u1' AND ts < TIMESTAMP_NS '2025-01-02'")
        result = _collect(
            Design(
                "user",
                FixedDate("2025-01-01"),
                shape=TimeToEvent("churn", exit_event="closed"),
            ),
            model,
            columns=("unit", "duration__complete", "event", "censor_time"),
            monkeypatch=monkeypatch,
        )
        rows = {row["unit"]: row for row in result.to_pylist()}
        assert rows["u1"]["duration__complete"] is False
        assert rows["u1"]["event"] is None
        assert rows["u1"]["censor_time"] == datetime(2025, 1, 2, tzinfo=UTC)
    finally:
        con.disconnect()


def test_nanosecond_wide_outcome_and_exit_coverages_do_not_narrow_out_of_range(monkeypatch):
    con, model = _model(
        nanosecond_outcomes=True,
        outcome_end="2501-01-01",
        exit_end="2502-01-01",
        unit="u1",
    )
    try:
        result = _collect(
            Design(
                "user",
                FixedDate("2025-01-01"),
                shape=TimeToEvent("churn", exit_event="closed"),
            ),
            model,
            columns=("unit", "censor_time"),
            monkeypatch=monkeypatch,
        )
        assert result.num_rows > 0
    finally:
        con.disconnect()


def test_wide_exit_source_timestamp_is_not_cast_to_nanoseconds(monkeypatch):
    con, model = _model(
        nanosecond_outcomes=True,
        exit_end="2501-01-01",
        unit="u1",
    )
    try:
        con.raw_sql("UPDATE exits SET ts = TIMESTAMPTZ '2500-01-01 00:00:00+00'")
        result = _collect(
            Design(
                "user",
                FixedDate("2025-01-01"),
                shape=TimeToEvent("churn", exit_event="closed"),
            ),
            model,
            columns=("unit", "censor_time"),
            monkeypatch=monkeypatch,
        )
        assert result.num_rows > 0
    finally:
        con.disconnect()


def test_wide_entry_source_timestamp_is_not_cast_to_nanoseconds():
    con, model = _model(
        nanosecond_outcomes=True,
        entry_end="2501-01-01",
    )
    try:
        con.raw_sql("UPDATE entries SET ts = TIMESTAMPTZ '2500-01-01 00:00:00+00'")
        result = _collect(
            Design(
                "user",
                EventAnchor("signup", occurrence="first"),
                shape=TimeToEvent("churn", entry_event="enrolled", delayed_entry=True),
            ),
            model,
        )
        assert result.num_rows > 0
    finally:
        con.disconnect()


def test_nanosecond_event_source_accepts_utc_timestamptz_entry_source():
    con, model = _model(nanosecond_outcomes=True)
    try:
        result = _collect(
            Design(
                "user",
                EventAnchor("signup", occurrence="first"),
                shape=TimeToEvent("churn", entry_event="enrolled", delayed_entry=True),
            ),
            model,
        )
        assert result.num_rows > 0
    finally:
        con.disconnect()


def test_nanosecond_events_survive_time_to_event_compilation_in_any_session_timezone():

    con, model = _model(nanosecond_outcomes=True)
    try:
        con.raw_sql("SET TimeZone='America/Los_Angeles'")
        result = _collect(
            Design("user", EventAnchor("signup", occurrence="first"), shape=TimeToEvent("churn")),
            model,
        )
    finally:
        con.disconnect()

    con, model = _model(naive_outcomes=True)
    try:
        result = _collect(
            Design("user", EventAnchor("signup", occurrence="first"), shape=TimeToEvent("churn")),
            model,
        )
        assert result.schema.field("duration").type.unit == "us"
        assert result.schema.field("entry_time").type.tz == "UTC"
    finally:
        con.disconnect()


def test_millisecond_events_promote_losslessly_to_the_microsecond_axis():
    con, model = _model(millisecond_outcomes=True)
    try:
        result = _collect(
            Design("user", EventAnchor("signup", occurrence="first"), shape=TimeToEvent("churn")),
            model,
        )
        rows = {row["unit"]: row for row in result.to_pylist()}
        assert result.schema.field("event_time").type.unit == "us"
        assert rows["u1"]["event_time"] == datetime(2025, 1, 1, 0, 0, 0, 1000, tzinfo=UTC)
        assert rows["u2"]["event_time"] == datetime(2025, 1, 2, 0, 0, 0, 2000, tzinfo=UTC)
    finally:
        con.disconnect()


def test_failure_before_non_delayed_entry_is_not_discarded():
    con, model = _model()
    try:
        con.raw_sql("""
            INSERT INTO outcomes VALUES
              ('u2', TIMESTAMPTZ '2025-01-03 00:00:00+00')
        """)
        con.raw_sql("""
            UPDATE entries SET ts = TIMESTAMPTZ '2025-01-04 00:00:00+00'
            WHERE user_id = 'u2'
        """)
        design = Design(
            "user",
            EventAnchor("signup", occurrence="first"),
            shape=TimeToEvent("churn", entry_event="enrolled", delayed_entry=False),
        )
        rows = {row["unit"]: row for row in _collect(design, model).to_pylist()}
        assert "u2" not in rows
    finally:
        con.disconnect()


def test_survival_preserves_event_feature_timing_through_arrow_round_trip():
    con, model = _model()
    try:
        frame = Design(
            "user",
            EventAnchor("signup", occurrence="first"),
            features={"signup_time": event_time("signup", window=("-1d", "0s"))},
            shape=TimeToEvent("churn"),
        ).build(model)

        arrow = frame.to_pyarrow()
        restored = MaterializedFrame.from_arrow(arrow)
        timing = restored.provenance.expression_timings["signup_time"]
        assert timing.point_time_column in arrow.column_names
        assert timing.start_bound_column in restored.table.column_names
        assert timing.end_bound_column in restored.table.column_names
    finally:
        con.disconnect()


def test_life_table_matches_independent_pandas_risk_set_oracle():
    import pandas as pd

    from terrine.spec.trajectory import LifeTable

    con, model = _model()
    try:
        con.raw_sql(
            "DELETE FROM outcomes WHERE user_id = 'u1' "
            "AND ts = TIMESTAMPTZ '2025-01-01 00:00:00+00'"
        )
        frame = Design(
            "user",
            EventAnchor("signup", occurrence="first"),
            shape=LifeTable(TimeToEvent("churn", entry_event="enrolled", delayed_entry=True), "1d"),
            administrative_cutoff=datetime(2025, 1, 4, tzinfo=UTC),
        ).build(model)
        materialized = frame.materialize()
        assert materialized.roles.features == ("time_bin",)
        assert materialized.roles.outcomes == (
            "at_risk",
            "events",
            "censored",
            "delayed_entries",
            "event_rate",
            "censor_rate",
        )
        assert materialized.roles.treatment is None
        rows = materialized.table.to_pylist()
        expected = pd.DataFrame(
            [
                {"time_bin": 0, "at_risk": 1, "events": 0, "censored": 0, "delayed_entries": 0},
                {"time_bin": 1, "at_risk": 2, "events": 0, "censored": 0, "delayed_entries": 1},
                {"time_bin": 2, "at_risk": 2, "events": 1, "censored": 1, "delayed_entries": 0},
            ]
        )
        actual = pd.DataFrame(rows).sort_values("time_bin").reset_index(drop=True)
        pd.testing.assert_frame_equal(
            actual[expected.columns], expected, check_dtype=False, check_exact=True
        )
        assert rows[-1]["censored_by_reason"] == [("administrative_cutoff", 1)]
        from terrine.export import to_surrogate_arrow

        surrogate = to_surrogate_arrow(materialized, features=(), outcomes=("events",))
        assert (
            materialized.columns["censored_by_reason"].complete_column
            == "censored_by_reason__complete"
        )
        for name in ("censored_by_reason__complete", "censored_by_reason__reason"):
            assert surrogate.data[name].to_pylist() == materialized.table[name].to_pylist()
    finally:
        con.disconnect()


def test_nanosecond_duration_outside_int64_range_uses_timestamp_range_refusal():
    con, model = _model(
        nanosecond_outcomes=True,
        outcome_start="1600-01-01",
        outcome_end="2301-01-01",
        unit="u1",
    )
    try:
        con.raw_sql("DELETE FROM outcomes")
        con.raw_sql("INSERT INTO outcomes VALUES ('u1', TIMESTAMP_NS '2200-01-01 00:00:00')")
        design = Design(
            "user",
            FixedDate("1700-01-01"),
            shape=TimeToEvent("churn"),
            administrative_cutoff=datetime(2201, 1, 1, tzinfo=UTC),
        )
        with pytest.raises(TerrineError) as error:
            design.build(model).materialize()
        assert error.value.code == "terrine.execution.arrow_timestamp_range"
    finally:
        con.disconnect()

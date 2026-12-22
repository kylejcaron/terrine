"""Compile one bounded first-event history per analysis unit."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, cast

import ibis
import ibis.expr.datatypes as dt
import ibis.expr.types as ir

import terrine.reasons as reason_codes
from terrine.backends.dialect import current_dialect
from terrine.backends.extrema import greatest, least
from terrine.backends.timestamps import _UNSUPPORTED as _TIMESTAMP_ORDER_UNSUPPORTED
from terrine.backends.timestamps import (
    compare_timestamps,
    lossless_scale,
    timestamp_extremes,
    timestamp_parts,
    utc_wall_clock,
)
from terrine.compile.columns import CompiledStudy, compile_columns
from terrine.compile.prune import prune_columns
from terrine.data import ColumnMeta, Roles
from terrine.errors import RefusalSpec
from terrine.semantic.bind import filter_source_rows
from terrine.spec._columns import IDENTITY, SURVIVAL, SURVIVAL_VALUES
from terrine.spec.anchors import FixedDate
from terrine.spec.design import Design
from terrine.spec.trajectory import TimeToEvent
from terrine.temporal.first import first_occurrence

if TYPE_CHECKING:
    from terrine.model import Model
    from terrine.temporal.aggregate import TemporalResult

__all__ = ["compile_time_to_event"]

_INVALID = RefusalSpec(
    "terrine.survival.invalid_compilation",
    "Time-to-event compilation failed ({reason}).",
)


def _bounded_nanoseconds(scale: int | None) -> bool:
    """Whether a nanosecond axis is DuckDB's, bounded by int64 nanoseconds
    (1677-2262); Snowflake's spans years 1 to 9999 like a microsecond axis."""
    return current_dialect().bounded_nanoseconds(scale)


def _validate_nanosecond_axis(design: Design, timestamp_types) -> None:
    if not any(_bounded_nanoseconds(dtype.scale) for dtype in timestamp_types):
        return
    ns_min = datetime(1677, 9, 21, 0, 12, 43, 145225, tzinfo=UTC)
    ns_max = datetime(2262, 4, 11, 23, 47, 16, 854775, tzinfo=UTC)
    instants = []
    if isinstance(design.anchor, FixedDate):
        instants.append(design.anchor.date)
    if design.anchor_range is not None:
        instants.extend((design.anchor_range.start, design.anchor_range.end_exclusive))
    if design.administrative_cutoff is not None:
        instants.append(design.administrative_cutoff)
    for instant in instants:
        if instant is None:
            continue
        if not isinstance(instant, datetime):
            instant = datetime.combine(instant, datetime.min.time(), UTC)
        if instant < ns_min or instant > ns_max:
            raise _TIMESTAMP_ORDER_UNSUPPORTED.error(
                dtype=f"nanosecond event axis with out-of-range instant {instant.isoformat()}"
            )


def _source(model: Model, unit: str, event_name: str):
    event = model.catalog.events[event_name]
    source = model.sources[event.source]
    return event, source, source.units.get(unit)


def _events(model: Model, source, unit_column: str):
    raw = filter_source_rows(model._relation(source.relation), source)
    columns = {
        "unit": raw[unit_column],
        "_timestamp": raw[source.time_column],
    }
    event_id = model.event_ids.get(source.name)
    if event_id is not None:
        columns["_event_id"] = raw[event_id]
    return raw.select(**columns), event_id


def _narrow_bound(value, lower, upper, time_type) -> ir.TimestampValue:
    normalized = utc_wall_clock(value)
    lower_timestamp = cast(ir.TimestampValue, lower)
    upper_timestamp = cast(ir.TimestampValue, upper)
    below_lower = compare_timestamps(normalized, lower_timestamp, "le")
    above_upper = compare_timestamps(normalized, upper_timestamp, "ge")
    narrowed = ibis.ifelse(
        below_lower,
        lower_timestamp,
        ibis.ifelse(above_upper, upper_timestamp, normalized.try_cast(time_type)),
    )
    if _bounded_nanoseconds(time_type.scale):
        _rank, seconds, nanos = timestamp_parts(normalized)
        min_seconds = ibis.literal(-9_223_372_036).cast("int64")
        min_nanos = ibis.literal(-854_775_808).cast("int64")
        max_seconds = ibis.literal(9_223_372_036).cast("int64")
        max_nanos = ibis.literal(854_775_807).cast("int64")
        before_minimum = (
            ~below_lower
            & ~above_upper
            & ((seconds < min_seconds) | ((seconds == min_seconds) & (nanos < min_nanos)))
        )
        after_maximum = (
            ~below_lower
            & ~above_upper
            & ((seconds > max_seconds) | ((seconds == max_seconds) & (nanos > max_nanos)))
        )
        return cast(
            ir.TimestampValue,
            ibis.ifelse(
                before_minimum,
                ibis.literal("-infinity").cast(time_type),
                ibis.ifelse(
                    after_maximum,
                    ibis.literal("infinity").cast(time_type),
                    narrowed,
                ),
            ),
        )
    return cast(ir.TimestampValue, narrowed)


def compile_time_to_event(
    design: Design,
    model: Model,
    *,
    group_by: tuple[str, ...] = (),
    keep_incomplete: bool = False,
) -> CompiledStudy:
    """Build an event/censor relation with explicit half-open supported history.

    Incomplete records have null event_time, duration and event unless
    ``keep_incomplete`` retains their partial follow-up.
    """
    if not isinstance(design.shape, TimeToEvent):
        raise TypeError("compile_time_to_event requires a TimeToEvent design")
    if design.shape.exit_event is not None and design.shape.exit_event == design.shape.end_event:
        raise _INVALID.error(reason="event_and_exit_facts_must_be_distinct")
    generated = {
        "unit",
        "anchor_id",
        "t0",
        "event_time",
        "censor_time",
        "duration",
        "event",
        "entry_time",
        "complete",
        "reason",
        "censor_reason",
        "_entry_time",
        "_exit_time",
        "_followup_start",
        "_followup_end",
        "_event_time",
        "_prior_event_time",
        "_t0_naive",
        "_observed_from_naive",
        "_observed_until_naive",
    }
    for name in (*design.features, *design.eligibility):
        if name.casefold() in generated:
            raise _INVALID.error(reason=f"generated_column_collision_{name}")
    design.validate(model)
    assert design.unit is not None  # every entry point resolves the design first
    shape = design.shape
    base_design = Design(
        design.unit,
        design.anchor,
        features=design.features,
        eligibility=design.eligibility,
        treatment=design.treatment,
        gap=design.gap,
        shape="cross_section",
        anchor_range=design.anchor_range,
    )
    base = compile_columns(base_design, model)
    if base.roles.unit != "unit":
        raise _INVALID.error(reason="missing_unit_role")
    _, event_source, event_unit = _source(model, design.unit, shape.end_event)
    if event_unit is None:
        raise _INVALID.error(reason="event_source_missing_unit")
    event_relation, event_id = _events(model, event_source, event_unit)
    source_names = [
        shape.end_event,
        *([shape.entry_event] if shape.entry_event else []),
        *([shape.exit_event] if shape.exit_event else []),
    ]
    timestamp_types = [
        model._relation(model.sources[model.catalog.events[name].source].relation).schema()[
            model.sources[model.catalog.events[name].source].time_column
        ]
        for name in source_names
    ]
    _validate_nanosecond_axis(design, timestamp_types)
    # The axis holds every source instant exactly: a scale below 6 promotes to
    # microseconds, 7 or 8 to nanoseconds.
    scale = lossless_scale(max(dtype.scale or 6 for dtype in timestamp_types))
    time_type = dt.Timestamp(scale=scale)
    event_timestamp = event_relation._timestamp
    if event_relation.schema()["_timestamp"].timezone is not None:
        event_timestamp = utc_wall_clock(event_timestamp)
    event_relation = event_relation.mutate(_timestamp=event_timestamp.cast(time_type))
    coverage = model.readiness.sources.get(event_source.name)
    if coverage is None:
        raise _INVALID.error(reason="event_source_coverage_required")
    if _bounded_nanoseconds(time_type.scale):
        ns_min = datetime(1677, 9, 21, 0, 12, 43, 145225, tzinfo=UTC)
        ns_max = datetime(2262, 4, 11, 23, 47, 16, 854775, tzinfo=UTC)
        start = (
            ibis.literal("-infinity").cast(time_type)
            if coverage.start < ns_min
            else ibis.literal("infinity").cast(time_type)
            if coverage.start > ns_max
            else utc_wall_clock(ibis.literal(coverage.start)).cast(time_type)
        )
        end = (
            ibis.literal("-infinity").cast(time_type)
            if coverage.end_exclusive < ns_min
            else ibis.literal("infinity").cast(time_type)
            if coverage.end_exclusive > ns_max
            else utc_wall_clock(ibis.literal(coverage.end_exclusive)).cast(time_type)
        )
    else:
        start = utc_wall_clock(ibis.literal(coverage.start)).cast(time_type)
        end = utc_wall_clock(ibis.literal(coverage.end_exclusive)).cast(time_type)
    candidates = base.table.select(
        **{name: base.table[name] for name in base.table.columns if name != "__terrine_eligible"}
    )
    candidates = candidates.mutate(
        _t0_naive=utc_wall_clock(candidates.t0).cast(time_type),
        _observed_from_naive=_narrow_bound(candidates._observed_from, start, end, time_type)
        if "_observed_from" in candidates.columns
        else ibis.null().cast(time_type),
        _observed_until_naive=_narrow_bound(candidates._observed_until, start, end, time_type)
        if "_observed_until" in candidates.columns
        else ibis.null().cast(time_type),
    )
    supported_start = greatest(start, candidates._t0_naive)
    if "_observed_from" in candidates.columns:
        supported_start = greatest(supported_start, candidates._observed_from_naive)
    supported_end = least(end, candidates._observed_until_naive)
    if design.administrative_cutoff is not None:
        cutoff_value = design.administrative_cutoff
        cutoff = (
            ibis.literal("-infinity").cast(time_type)
            if _bounded_nanoseconds(time_type.scale) and cutoff_value < ns_min
            else ibis.literal("infinity").cast(time_type)
            if _bounded_nanoseconds(time_type.scale) and cutoff_value > ns_max
            else utc_wall_clock(ibis.literal(cutoff_value)).cast(time_type)
        )
        supported_end = least(supported_end, cutoff)
    history_start = start
    checks = list(base._checks)

    def add_event_id_check(source, occurrence: TemporalResult) -> None:
        # The anchor's key check, which runs first, covers every event ID in its source.
        if source.name != base._anchors.checked_source:
            checks.append(occurrence)

    if shape.entry_event is not None:
        _, entry_source, entry_unit = _source(model, design.unit, shape.entry_event)
        if entry_unit is None:
            raise _INVALID.error(reason="entry_source_missing_unit")
        entry_events, entry_event_id = _events(model, entry_source, entry_unit)
        entry_timestamp = entry_events._timestamp
        if entry_events.schema()["_timestamp"].timezone is not None:
            entry_timestamp = utc_wall_clock(entry_timestamp)
        entry_events = entry_events.mutate(_timestamp=entry_timestamp)
        entry_coverage = model.readiness.sources[entry_source.name]
        lowest, highest = timestamp_extremes(time_type)
        entry_start = _narrow_bound(ibis.literal(entry_coverage.start), lowest, highest, time_type)
        entry_end = _narrow_bound(
            ibis.literal(entry_coverage.end_exclusive), lowest, highest, time_type
        )
        entry_candidates = candidates.select(
            unit=candidates.unit,
            anchor_id=candidates.anchor_id,
            lower=entry_start,
            upper=least(supported_end, entry_end).cast(time_type),
        )
        entered = first_occurrence(
            entry_events,
            entry_candidates,
            unit="unit",
            timestamp="_timestamp",
            lower="lower",
            upper="upper",
            event_id="_event_id" if entry_event_id is not None else None,
        )
        candidates = candidates.left_join(
            entered.table.select(
                unit=entered.table.unit,
                anchor_id=entered.table.anchor_id,
                _entry_time=entered.table.first_timestamp,
            ),
            [
                candidates.unit == entered.table.unit,
                candidates.anchor_id == entered.table.anchor_id,
            ],
        ).drop("unit_right", "anchor_id_right")
        add_event_id_check(entry_source, entered)
        supported_start = greatest(supported_start, candidates._entry_time)

    if shape.exit_event is not None:
        _, exit_source, exit_unit = _source(model, design.unit, shape.exit_event)
        if exit_unit is None:
            raise _INVALID.error(reason="exit_source_missing_unit")
        exit_coverage = model.readiness.sources.get(exit_source.name)
        if exit_coverage is None:
            raise _INVALID.error(reason="exit_source_coverage_required")
        lowest, highest = timestamp_extremes(time_type)
        exit_start = _narrow_bound(ibis.literal(exit_coverage.start), lowest, highest, time_type)
        history_start = greatest(history_start, exit_start)
        supported_start = greatest(supported_start, exit_start)
        exit_end = _narrow_bound(
            ibis.literal(exit_coverage.end_exclusive), lowest, highest, time_type
        )
        supported_end = least(supported_end, exit_end)
        exit_events, exit_event_id = _events(model, exit_source, exit_unit)
        exit_timestamp = exit_events._timestamp
        if exit_events.schema()["_timestamp"].timezone is not None:
            exit_timestamp = utc_wall_clock(exit_timestamp)
        exit_events = exit_events.mutate(_timestamp=exit_timestamp)
        exit_candidates = candidates.select(
            unit=candidates.unit,
            anchor_id=candidates.anchor_id,
            lower=exit_start,
            upper=supported_end.cast(time_type),
        )
        exited = first_occurrence(
            exit_events,
            exit_candidates,
            unit="unit",
            timestamp="_timestamp",
            lower="lower",
            upper="upper",
            event_id="_event_id" if exit_event_id is not None else None,
        )
        candidates = candidates.left_join(
            exited.table.select(
                unit=exited.table.unit,
                anchor_id=exited.table.anchor_id,
                _exit_time=exited.table.first_timestamp,
            ),
            [candidates.unit == exited.table.unit, candidates.anchor_id == exited.table.anchor_id],
        ).drop("unit_right", "anchor_id_right")
        add_event_id_check(exit_source, exited)
        supported_end = least(supported_end, candidates._exit_time)
    candidates = candidates.mutate(
        _followup_start=supported_start.cast(time_type),
        _followup_end=supported_end.cast(time_type),
    )
    earliest_event = event_relation._timestamp.min()
    prior_candidates = candidates.select(
        unit=candidates.unit,
        anchor_id=candidates.anchor_id,
        lower=earliest_event,
        upper=(
            candidates._followup_start if shape.entry_event is not None else candidates._t0_naive
        ),
    )
    prior = first_occurrence(
        event_relation,
        prior_candidates,
        unit="unit",
        timestamp="_timestamp",
        lower="lower",
        upper="upper",
        event_id="_event_id" if event_id is not None else None,
    )
    add_event_id_check(event_source, prior)

    event_candidates = candidates.select(
        unit=candidates.unit,
        anchor_id=candidates.anchor_id,
        lower=candidates._followup_start,
        upper=candidates._followup_end,
    )
    selected = first_occurrence(
        event_relation,
        event_candidates,
        unit="unit",
        timestamp="_timestamp",
        lower="lower",
        upper="upper",
        event_id="_event_id" if event_id is not None else None,
    )
    add_event_id_check(event_source, selected)
    population = candidates.left_join(
        prior.table.select(
            prior_unit=prior.table.unit,
            prior_anchor=prior.table.anchor_id,
            _prior_event_time=prior.table.first_timestamp,
        ),
        [candidates.unit == prior.table.unit, candidates.anchor_id == prior.table.anchor_id],
    )
    result = population.left_join(
        selected.table.select(
            unit=selected.table.unit,
            anchor_id=selected.table.anchor_id,
            _event_time=selected.table.first_timestamp,
        ),
        [population.unit == selected.table.unit, population.anchor_id == selected.table.anchor_id],
    )
    initial_gap = candidates._t0_naive < history_start
    if shape.delayed_entry:
        initial_gap = ibis.literal(False)
    if not shape.delayed_entry:
        if "_observed_from" in candidates.columns:
            initial_gap = initial_gap | (
                candidates._observed_from_naive > candidates._t0_naive
            ).fill_null(False)
        initial_gap = initial_gap | (candidates._followup_start > candidates._t0_naive).fill_null(
            False
        )
    entry_missing = candidates._entry_time.isnull() if shape.delayed_entry else ibis.literal(False)
    no_followup = candidates._followup_end <= candidates._followup_start
    complete = ibis.ifelse(
        initial_gap | no_followup,
        ibis.literal(False),
        ibis.ifelse(entry_missing, ibis.literal(False), ibis.literal(True)),
    )
    reason = ibis.ifelse(
        initial_gap,
        reason_codes.INCOMPLETE_INITIAL_HISTORY,
        ibis.ifelse(
            entry_missing,
            reason_codes.MISSING_DELAYED_ENTRY,
            ibis.ifelse(no_followup, reason_codes.NO_ELIGIBLE_FOLLOWUP, ibis.null().cast("string")),
        ),
    )
    survival_counts = None
    # Count before prevalence filtering and binning, only in a shared input view.
    if model._engine.status == "verified":
        excluded = population._prior_event_time.notnull()
        counts = {
            "__terrine_eligible_subjects": population.unit.nunique(),
            "__terrine_prevalent_exclusions": population.unit.nunique(where=excluded),
            "__terrine_retained_records": population.count(where=~excluded),
        }
        # Only group labels supported by the portable SurvivalGroupFlow codec.
        portable_types = (
            dt.Null,
            dt.Boolean,
            dt.Integer,
            dt.Floating,
            dt.Decimal,
            dt.String,
            dt.Binary,
            dt.Date,
            dt.Time,
            dt.Timestamp,
        )
        scalar_groups = (
            group_by
            if all(isinstance(population[name].type(), portable_types) for name in group_by)
            else ()
        )
        survival_counts = prune_columns(
            population.group_by(*scalar_groups).aggregate(**counts)
            if scalar_groups
            else population.aggregate(**counts)
        )
    prevalent = result._prior_event_time.notnull()
    retained = result.filter(~prevalent)
    support_columns = {
        column
        for name in (
            *design.features,
            *design.eligibility,
            *((base.roles.treatment,) if base.roles.treatment else ()),
        )
        for column in (
            base.columns[name].observed_from_column,
            base.columns[name].observed_until_column,
            base.columns[name].complete_column,
            base.columns[name].reason_column,
        )
        if column is not None
    }
    output_projection = {
        name: retained[name]
        for name in (
            *design.features,
            *design.eligibility,
            *((base.roles.treatment,) if base.roles.treatment else ()),
            *(name for name in base.table.columns if name.startswith("_observed_")),
            *support_columns,
        )
    }
    censor_reason = ibis.literal(reason_codes.SOURCE_COVERAGE)
    if shape.exit_event is not None:
        censor_reason = ibis.ifelse(
            retained._exit_time.notnull() & (retained._exit_time == retained._followup_end),
            ibis.literal(reason_codes.EXIT),
            censor_reason,
        )
    if design.administrative_cutoff is not None:
        cutoff = utc_wall_clock(ibis.literal(design.administrative_cutoff)).cast(
            retained._followup_end.type()
        )
        censor_reason = ibis.ifelse(
            retained._followup_end == cutoff,
            ibis.literal(reason_codes.ADMINISTRATIVE_CUTOFF),
            censor_reason,
        )
    censor_reason = ibis.ifelse(
        reason.notnull(),
        reason,
        ibis.ifelse(retained._event_time.notnull(), ibis.null().cast("string"), censor_reason),
    )
    event_time = retained._event_time
    duration = ibis.coalesce(retained._event_time, retained._followup_end)
    event = retained._event_time.notnull()
    if not keep_incomplete:
        event_time, duration, event = (
            ibis.ifelse(complete, value, ibis.null().cast(value.type()))
            for value in (event_time, duration, event)
        )
    output_projection.update(
        dict(
            zip(
                (*IDENTITY, *SURVIVAL),
                (
                    retained.unit,
                    retained.anchor_id,
                    retained.t0,
                    event_time,
                    retained._followup_end,
                    duration,
                    event,
                    retained._followup_start,
                    censor_reason,
                ),
                strict=True,
            )
        ),
        complete=complete,
        reason=reason,
    )
    for timing in base.expression_timings.values():
        for column in (
            timing.point_time_column,
            timing.start_bound_column,
            timing.end_bound_column,
        ):
            if column is not None:
                output_projection[column] = retained[column]
    output = retained.select(**output_projection)
    audit = base.audit_table
    columns = {name: meta for name, meta in base.columns.items() if name in output_projection}
    columns.update(
        {
            **{
                name: ColumnMeta(
                    window=None,
                    role="outcome",
                    observed_from_column=None,
                    observed_until_column=None,
                    complete_column="complete",
                    reason_column="reason",
                )
                for name in SURVIVAL_VALUES[:-1]
            },
            "censor_reason": ColumnMeta(
                window=None,
                role="outcome",
                observed_from_column=None,
                observed_until_column=None,
                complete_column=None,
                reason_column=None,
            ),
        }
    )
    roles = Roles(
        unit="unit",
        anchor="anchor_id",
        t0="t0",
        treatment=base.roles.treatment,
        features=tuple(design.features),
        outcomes=("duration", "event"),
    )
    return replace(
        base,
        table=output,
        audit_table=audit,
        roles=roles,
        columns=columns,
        _checks=tuple(checks),
        _survival_counts=survival_counts,
    )

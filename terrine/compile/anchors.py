"""Lazy candidate-anchor compilation over bound Catalog inputs."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime
from typing import Any, cast

import ibis
import ibis.expr.datatypes as dt
import ibis.expr.types as ir
import pyarrow as pa

from terrine.backends.registry import engine_supports, expression_dialect
from terrine.backends.sequences import integer_sequence
from terrine.backends.timestamps import (
    has_submicrosecond,
    timestamp_text,
    utc_instant,
    utc_wall_clock,
)
from terrine.errors import RefusalSpec
from terrine.model import Model
from terrine.semantic.bind import filter_source_rows, source_filter_predicate
from terrine.semantic.models import TableRef
from terrine.spec.anchors import AnchorRange, EventAnchor, FixedDate, Schedule
from terrine.spec.design import Design
from terrine.spec.validate import (
    _UNIT,
    _UNKNOWN_UNIT,
    ensure_runtime_shape_supported,
    missing_reference,
)
from terrine.windows import Duration

__all__ = ["AnchorTable", "compile_anchors"]

_INVALID = RefusalSpec(
    "terrine.compile.invalid_anchor",
    "The design cannot choose t0 ({reason}). "
    "Use a fixed time, an event time or a supported schedule.",
)
_INTEGRITY = RefusalSpec(
    "terrine.compile.anchor_integrity",
    "Unit and t0 rows failed check {check_key!r}. "
    "Correct missing or ambiguous unit keys, event IDs and event times before building the design.",
)
_TIED_EVENT_TIMESTAMPS = RefusalSpec(
    "terrine.compile.anchor_integrity",
    "Event {event!r} has tied timestamps, so its occurrence order is ambiguous. "
    'Set event_ids={{{source!r}: "<id column>"}} on Model.from_tables or Model.from_catalog.',
)
_TIMESTAMP_PRECISION = RefusalSpec(
    "terrine.compile.anchor_timestamp_precision",
    "Time column {column!r} contains values finer than microseconds that cannot be "
    "represented exactly as UTC. Convert those values to exact microsecond times.",
)


_UTC_CONVERSION_UNSUPPORTED = RefusalSpec(
    "terrine.compile.anchor_utc_conversion_unsupported",
    "Event times without a timezone cannot be converted exactly to UTC on {backend!r}. "
    "Convert the times to timezone-aware UTC before adding the table to the model.",
)


type _Refusal = tuple[RefusalSpec, tuple[tuple[str, str], ...]]


@dataclass(frozen=True, slots=True)
class _AnchorRefusal:
    spec: RefusalSpec
    context: tuple[tuple[str, str], ...]
    count_column: str


@dataclass(frozen=True, slots=True)
class _AnchorCheck:
    query: ibis.Table
    refusal: RefusalSpec
    context: tuple[tuple[str, str], ...]
    following: tuple[_AnchorRefusal, ...] = ()


@dataclass(frozen=True, slots=True)
class AnchorTable:
    """Lazy candidate relation and deferred source-integrity validation.

    ``checked_source`` names the event source whose unit, timestamp and configured
    event ID ``_checks`` covers.
    """

    table: ibis.Table
    _checks: tuple[_AnchorCheck, ...]
    checked_source: str | None = None

    def reads(self) -> tuple[ibis.Table, ...]:
        """Every relation ``validate`` executes, for admission before any read."""
        return tuple(check.query for check in self._checks)

    def validate(self, *, execute: Callable[[ibis.Table], pa.Table]) -> None:
        """Execute aggregate checks through the caller's pinned Arrow executor."""
        if not callable(execute):
            raise TypeError("execute must be callable")
        for check in self._checks:
            result = execute(check.query)
            columns = ["invalid_count", *(r.count_column for r in check.following)]
            if (
                not isinstance(result, pa.Table)
                or result.num_rows != 1
                or result.column_names != columns
            ):
                raise _INTEGRITY.error(check_key="invalid_executor_result")
            _check_count(result, 0, check.refusal, check.context)
            for index, refusal in enumerate(check.following, start=1):
                _check_count(result, index, refusal.spec, refusal.context)


def _check_count(
    result: pa.Table, index: int, spec: RefusalSpec, context: tuple[tuple[str, str], ...]
) -> None:
    count = result.column(index)[0].as_py()
    if type(count) is not int or count < 0:
        raise _INTEGRITY.error(check_key="invalid_executor_result")
    if count:
        raise spec.error(**dict(context))


def _integrity(key: str, *context: tuple[str, str]) -> _Refusal:
    return _INTEGRITY, (("check_key", key), *context)


def _integrity_check(key: str, query: ibis.Table) -> _AnchorCheck:
    return _AnchorCheck(query, *_integrity(key))


def _null_check(table: ibis.Table, column: str, key: str) -> _AnchorCheck:
    query = table.filter(table[column].isnull()).aggregate(invalid_count=ibis._.count())
    return _integrity_check(key, query)


def _key_check(
    table: ibis.Table,
    keys: tuple[str, ...],
    *,
    nulls: tuple[tuple[str, _Refusal], ...],
    duplicate: _Refusal | None = None,
) -> _AnchorCheck:
    """Count null and duplicate keys in one scan, refusing in ``nulls`` order, then ``duplicate``.

    Nulls count rows. Duplicates count groups of ``keys`` with more than one row,
    including groups with null keys, whose null refusal is reported first.
    """
    # Isolate physical names from the generated ones before aggregating.
    columns = dict.fromkeys((*keys, *(column for column, _ in nulls)))
    aliases = {column: f"_anchor_check_key_{index}" for index, column in enumerate(columns)}
    rows = table.select(**{alias: table[column] for column, alias in aliases.items()})
    names = ["invalid_count", *(f"null_count_{index}" for index in range(1, len(nulls)))]
    null_counts = {
        f"_anchor_check_{name}": rows.count(where=rows[aliases[column]].isnull())
        for name, (column, _) in zip(names, nulls, strict=True)
    }
    zero = ibis.literal(0, type="int64")
    refusals = [refusal for _, refusal in nulls]
    counts: dict[str, Any]
    if duplicate is None:
        counts = dict(zip(names, null_counts.values(), strict=True))
        relation = rows
    else:
        relation = rows.group_by(*(aliases[key] for key in keys)).aggregate(
            **null_counts, _anchor_check_rows=rows.count()
        )
        counts = {
            name: relation[partial].sum() for name, partial in zip(names, null_counts, strict=True)
        }
        counts["duplicate_count"] = relation.count(where=relation._anchor_check_rows > 1)
        refusals.append(duplicate)
    query = relation.aggregate(
        **{name: count.fill_null(zero).cast("int64") for name, count in counts.items()}
    )
    (first, *following) = zip(counts, refusals, strict=True)
    return _AnchorCheck(
        query,
        *first[1],
        tuple(_AnchorRefusal(*refusal, count_column=name) for name, refusal in following),
    )


def _roster_key_check(table: ibis.Table, key: str) -> _AnchorCheck:
    return _key_check(
        table,
        (key,),
        nulls=((key, _integrity("null_roster_key")),),
        duplicate=_integrity("duplicate_roster_key"),
    )


def _event_id_check(
    table: ibis.Table, column: str, *context: tuple[str, str], scope: tuple[str, ...] = ()
) -> _AnchorCheck:
    """Check an event ID that is unique within ``scope``."""
    return _key_check(
        table,
        (column, *scope),
        nulls=((column, _integrity("null_event_id", *context)),),
        duplicate=_integrity("duplicate_event_id", *context),
    )


def _event_key_check(
    table: ibis.Table,
    unit: str,
    timestamp: str,
    event_id: str | None,
    *,
    ordered: tuple[str, str] | None = None,
) -> _AnchorCheck:
    """Check event units, timestamps and, within a unit, configured event IDs.

    ``ordered`` names the event and source whose occurrence order matters; without
    an event ID, tied timestamps then refuse.
    """
    nulls = (
        (unit, _integrity("null_event_unit")),
        (timestamp, _integrity("null_event_timestamp")),
    )
    if event_id is not None:
        return _key_check(
            table,
            (event_id, unit),
            nulls=(*nulls, (event_id, _integrity("null_event_id"))),
            duplicate=_integrity("duplicate_event_id"),
        )
    if ordered is None:
        return _key_check(table, (), nulls=nulls)
    event, source = ordered
    context = (("check_key", "tied_event_timestamps"), ("event", event), ("source", source))
    return _key_check(
        table, (unit, timestamp), nulls=nulls, duplicate=(_TIED_EVENT_TIMESTAMPS, context)
    )


def _uncovered(anchors: AnchorTable, source: str, check: _AnchorCheck) -> tuple[_AnchorCheck, ...]:
    """Drop an event-key check whose rows and refusals the anchor's own check covers."""
    if anchors.checked_source == source and not any(
        refusal.spec is _TIED_EVENT_TIMESTAMPS for refusal in check.following
    ):
        return ()
    return (check,)


def _relation(model: Model, source: Any) -> Any:
    return filter_source_rows(model._relation(source.relation), source)


def _bound(model: Model, value: date | datetime | None) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.astimezone(UTC)
    return model.day_boundary(value).astimezone(UTC)


def _precision_check(
    model: Model, table: ibis.Table, column: str, *, source_column: str | None = None
) -> _AnchorCheck | None:
    dtype = table.schema()[column]
    assert isinstance(dtype, dt.Timestamp)
    if dtype.scale is None or dtype.scale <= 6:
        return None
    query = table.filter(has_submicrosecond(table[column])).aggregate(invalid_count=ibis._.count())
    reported_column = source_column if source_column is not None else column
    return _AnchorCheck(query, _TIMESTAMP_PRECISION, (("column", reported_column),))


def _utc_column(model: Model, table: Any, column: str, output: str) -> Any:
    """Append UTC conversion; caller defers submicrosecond rejection."""
    dtype = table.schema()[column]
    if dtype.timezone is not None:
        return table.mutate(**{output: table[column].cast("timestamp('UTC')")})
    return table.mutate(**{output: utc_instant(table[column])})


def _range_filter_raw(
    model: Model, table: Any, column: str, anchor_range: AnchorRange | None
) -> Any:
    if anchor_range is None:
        return table
    dtype = table.schema()[column]
    naive = dtype.timezone is None
    if naive and not engine_supports(expression_dialect(model._engine), "naive_anchor_utc"):
        raise _UTC_CONVERSION_UNSUPPORTED.error(backend=model.catalog.dialect)
    start, end = _bound(model, anchor_range.start), _bound(model, anchor_range.end_exclusive)
    for bound, lower in ((start, True), (end, False)):
        if bound is None:
            continue
        value = bound.replace(tzinfo=None) if naive else bound
        timestamp = table[column]
        if dtype.scale is not None and dtype.scale > 6:
            delta = bound - datetime(1970, 1, 1, tzinfo=UTC)
            nanoseconds = (
                (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds
            ) * 1000
            if not -(2**63) <= nanoseconds < 2**63:
                # All finite NS instants lie on the same side of this bound.
                # Widening here also preserves native timestamp infinities.
                timestamp = timestamp.cast(dt.Timestamp(timezone=dtype.timezone, scale=6))
        cutoff = ibis.literal(value)
        table = table.filter(timestamp >= cutoff if lower else timestamp < cutoff)
    return table


def _constant_table(t0: datetime, anchor_id: str, provenance: str) -> Any:
    return (
        ibis.literal(1)
        .as_table()
        .select(
            unit=ibis.literal(None, type="string"),
            anchor_id=ibis.literal(anchor_id),
            t0=ibis.literal(t0),
            anchor_provenance=ibis.literal(provenance),
        )
    )


def _range_filter(table: Any, anchor_range: AnchorRange | None, model: Model) -> Any:
    if anchor_range is None:
        return table
    start, end = _bound(model, anchor_range.start), _bound(model, anchor_range.end_exclusive)
    if start is not None:
        table = table.filter(table.t0 >= ibis.literal(start))
    if end is not None:
        table = table.filter(table.t0 < ibis.literal(end))
    return table


def _roster_candidates(
    model: Model,
    unit_source: Any,
    anchor_rows: Any,
    *,
    filter_range: AnchorRange | None,
    include_membership: bool = True,
    match_unit: bool = True,
) -> tuple[ibis.Table, list[_AnchorCheck]]:
    raw = model._relation(TableRef(kind="table", name=unit_source.table))
    checks = [_roster_key_check(raw, unit_source.key)]
    for column in dict.fromkeys(
        (
            unit_source.entered_at,
            unit_source.exited_at,
            unit_source.observed_from,
            unit_source.observed_until,
        )
    ):
        if column is not None:
            check = _precision_check(model, raw, column)
            if check is not None:
                checks.append(check)

    projection: dict[str, Any] = {"unit": raw[unit_source.key]}
    for name, column in (
        ("entered_raw", unit_source.entered_at),
        ("exited_raw", unit_source.exited_at),
        ("observed_from_raw", unit_source.observed_from),
        ("observed_until_raw", unit_source.observed_until),
    ):
        if column is not None:
            projection[name] = raw[column]
    roster = raw.select(**projection)
    for raw_name, utc_name in (
        ("entered_raw", "entered_utc"),
        ("exited_raw", "exited_utc"),
        ("observed_from_raw", "observed_from_utc"),
        ("observed_until_raw", "observed_until_utc"),
    ):
        if raw_name in roster.columns:
            roster = _utc_column(model, roster, raw_name, utc_name)

    if match_unit:
        candidates = anchor_rows.left_join(roster, anchor_rows.unit == roster.unit)
        unit_value = anchor_rows.unit
    else:
        candidates = roster.cross_join(anchor_rows)
        unit_value = roster.unit
    if include_membership and "entered_utc" in roster.columns:
        entered = roster.entered_utc
        candidates = candidates.filter(entered.isnull() | (entered <= candidates.t0))
    if include_membership and "exited_utc" in roster.columns:
        exited = roster.exited_utc
        candidates = candidates.filter(exited.isnull() | (candidates.t0 < exited))
    observed_from = (
        roster.observed_from_utc
        if "observed_from_utc" in roster.columns
        else ibis.literal(None, type="timestamp('UTC')")
    )
    observed_until = (
        roster.observed_until_utc
        if "observed_until_utc" in roster.columns
        else ibis.literal(None, type="timestamp('UTC')")
    )
    result = candidates.select(
        unit=unit_value,
        anchor_id=candidates.anchor_id,
        t0=candidates.t0,
        _observed_from=observed_from,
        _observed_until=observed_until,
        anchor_provenance=candidates.anchor_provenance,
    )
    return _range_filter(result, filter_range, model), checks


def _roster_anchors(model: Model, design: Design, *, include_membership: bool) -> AnchorTable:
    unit_source = model.units.get(design.unit)
    if unit_source is None:
        raise _UNKNOWN_UNIT.error(unit=design.unit, name="roster")
    if isinstance(design.anchor, FixedDate):
        instant = _bound(model, design.anchor.date)
        assert instant is not None
        base = _constant_table(instant, "fixed", "fixed_date")
    else:
        schedule = design.anchor
        assert isinstance(schedule, Schedule)
        end = model.day_boundary(schedule.end_exclusive).astimezone(UTC)
        count = schedule.count(model.day_boundary)
        sequence = integer_sequence(count, "ordinal", dialect=expression_dialect(model._engine))
        ordinal = sequence.ordinal
        if isinstance(schedule.every, Duration):
            start = model.day_boundary(schedule.start).astimezone(UTC)
            # An integer-seconds interval: Ibis lowers `interval * column` on BigQuery
            # through EXTRACT(SECOND ...), which normalizes 86400 s to zero.
            t0 = ibis.literal(start) + (ordinal * schedule.every.seconds).as_interval("s")
        else:
            # Month arithmetic clamps differently across engines, so each anchor's
            # instant is computed here and the ordinal selects it.
            t0 = ibis.cases(
                *(
                    (ordinal == k, ibis.literal(instant.astimezone(UTC)))
                    for k, instant in enumerate(schedule.instants(model.day_boundary))
                )
            )
        base = sequence.select(
            unit=ibis.literal(None, type="string"),
            anchor_id=cast(ir.StringValue, ibis.literal("schedule:")).concat(
                ordinal.cast("string")
            ),
            t0=t0,
            anchor_provenance=ibis.literal("schedule"),
        ).filter(t0 < ibis.literal(end))
    candidates, checks = _roster_candidates(
        model,
        unit_source,
        base,
        filter_range=design.anchor_range,
        match_unit=False,
        include_membership=include_membership,
    )
    return AnchorTable(candidates, tuple(checks))


def _event_anchors(model: Model, design: Design) -> AnchorTable:
    anchor = design.anchor
    assert isinstance(anchor, EventAnchor)
    assert design.unit is not None  # every entry point resolves the design first
    event = model.catalog.events.get(anchor.event)
    if event is None:
        raise missing_reference("event", anchor.event, model.catalog.events)
    source = model.sources.get(event.source)
    if source is None:
        raise missing_reference("event source", event.source, model.sources)
    if anchor.event not in source.events:
        raise missing_reference("bound event", anchor.event, source.events)
    physical_unit = source.units.get(design.unit)
    if physical_unit is None:
        raise _UNIT.error(unit=design.unit, name=anchor.event)
    events = _relation(model, source)
    event_id_column = model.event_ids.get(source.name)

    identity_column = event_id_column or source.time_column
    identity_dtype = events.schema()[identity_column]
    identity_text = None
    if identity_dtype.is_timestamp():
        # The identity text must separate instants the type's scale separates:
        # a plain cast is lossy on Snowflake, and an aware value renders its
        # UTC wall clock so the session time zone cannot change it.
        alias = "_anchor_identity_text"
        names = {name.casefold() for name in events.columns}
        while alias.casefold() in names:
            alias = f"_{alias}"
        instant = events[identity_column]
        if identity_dtype.timezone is not None:
            instant = utc_wall_clock(instant)
        events = events.mutate(**{alias: timestamp_text(instant)})
        identity_text = events[alias]
    raw_timestamp = events[source.time_column]
    checks = [
        _event_key_check(
            events,
            physical_unit,
            source.time_column,
            event_id_column,
            ordered=(
                (anchor.event, source.name) if anchor.occurrence in ("first", "nth") else None
            ),
        )
    ]

    if event_id_column is not None:
        event_id = events[event_id_column]
        dtype = events.schema()[event_id_column]
        text = identity_text if identity_text is not None else event_id.cast("string")
        type_tag = str(dtype)
    else:
        event_id = raw_timestamp
        dtype = events.schema()[source.time_column]
        assert identity_text is not None
        text = identity_text
        type_tag = str(dtype)
    identity = cast(ir.StringValue, ibis.literal(f"event:{len(type_tag)}:{type_tag}:")).concat(
        text.length().cast("string"), ":", text
    )
    base = events.select(
        unit=events[physical_unit],
        anchor_id=identity,
        _raw_t0=raw_timestamp,
        _event_id=event_id,
        anchor_provenance=ibis.literal(f"event:{anchor.event}:{anchor.occurrence}"),
    )
    if anchor.occurrence in ("first", "nth"):
        rank = (
            ibis.row_number().over(group_by=[base.unit], order_by=[base._raw_t0, base._event_id])
            + 1
        )
        selected = 1 if anchor.occurrence == "first" else anchor.n
        base = base.mutate(_anchor_ordinal=rank)
        base = base.filter(base._anchor_ordinal == selected)
    base = _range_filter_raw(model, base, "_raw_t0", design.anchor_range)
    precision = _precision_check(model, base, "_raw_t0", source_column=source.time_column)
    if precision is not None:
        checks.append(precision)
    base = _utc_column(model, base, "_raw_t0", "t0")
    offset = anchor.offset.seconds
    if offset != 0:
        base = base.mutate(
            t0=base.t0 + ibis.interval(seconds=offset),
            anchor_id=base.anchor_id.concat(f":offset:{offset}"),
            anchor_provenance=base.anchor_provenance.concat(f":offset:{offset}"),
        )
    if design.unit in model.units:
        candidates, roster_checks = _roster_candidates(
            model, model.units[design.unit], base, filter_range=None
        )
        checks.extend(roster_checks)
    else:
        candidates = base.select(
            unit=base.unit,
            anchor_id=base.anchor_id,
            t0=base.t0,
            _observed_from=ibis.literal(None, type="timestamp('UTC')"),
            _observed_until=ibis.literal(None, type="timestamp('UTC')"),
            anchor_provenance=base.anchor_provenance,
        )
    duplicates = (
        candidates.group_by([candidates.unit, candidates.anchor_id])
        .aggregate(_anchor_check_count=ibis._.count())
        .filter(ibis._._anchor_check_count > 1)
        .aggregate(invalid_count=ibis._.count())
    )
    checks.append(_integrity_check("ambiguous_event_identity", duplicates))
    return AnchorTable(candidates, tuple(checks), checked_source=source.name)


def compile_anchors(
    design: Design,
    model: Model,
    *,
    include_membership: bool = True,
    persisted: ibis.Table | None = None,
) -> AnchorTable:
    """Build or validate a lazy candidate relation without executing data-dependent checks."""
    if not isinstance(design, Design) or not isinstance(model, Model):
        raise TypeError("compile_anchors requires a Design and a bound Model")
    if persisted is not None:
        ensure_runtime_shape_supported(design.shape, anchor=design.anchor)
    from terrine.execution.backend import backend_provider

    backend_provider(model.con, engine=model._engine).capabilities.require(
        "exact_timestamps",
        backend=model.catalog.dialect,
        route="Use verified native timestamp semantics before compiling dataset anchors.",
        allow_unverified=model._engine.status == "unverified",
    )
    filter_checks = []
    for source in model.sources.values():
        if source.where:
            raw = model._relation(source.relation)
            unknown = raw.filter(source_filter_predicate(raw, source).isnull())
            filter_checks.append(
                _integrity_check(
                    "unknown_event_filter_value", unknown.aggregate(invalid_count=ibis._.count())
                )
            )
    if isinstance(design.anchor, (FixedDate, Schedule)):
        anchors = _roster_anchors(model, design, include_membership=include_membership)
    elif isinstance(design.anchor, EventAnchor):
        anchors = _event_anchors(model, design)
    else:
        raise _INVALID.error(reason="unsupported anchor variant")
    checks = (*filter_checks, *anchors._checks)
    if persisted is not None:
        if not isinstance(persisted, ibis.Table):
            raise TypeError("persisted anchor relation must be an Ibis table")
        required = {
            "unit",
            "anchor_id",
            "t0",
            "_observed_from",
            "_observed_until",
            "anchor_provenance",
        }
        missing = required.difference(persisted.columns)
        if missing:
            raise ValueError(f"persisted anchor relation is missing columns {sorted(missing)!r}")
        timestamp_type = persisted.schema()["t0"]
        if not isinstance(timestamp_type, dt.Timestamp) or timestamp_type.timezone != "UTC":
            raise ValueError("persisted anchor timestamp must be UTC")
        checks = (
            *checks,
            _event_id_check(persisted, "anchor_id", scope=("unit",)),
            _null_check(persisted, "unit", "null_unit"),
            _null_check(persisted, "t0", "null_anchor_time"),
        )
        return replace(anchors, table=persisted, _checks=checks)
    return replace(anchors, _checks=checks)

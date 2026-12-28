"""Metadata-only static validation of a study design."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from contextvars import ContextVar
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta
from difflib import get_close_matches
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as package_version
from typing import TYPE_CHECKING

from terrine.backends.registry import engine_supports
from terrine.errors import RefusalSpec, TerrineError
from terrine.semantic.attributes import resolve_attribute
from terrine.semantic.rules import (
    UNALIGNED_CALENDAR_AVERAGE,
    UNSUPPORTED_EVENT_RESOLUTION,
    UNSUPPORTED_TEMPORAL_AGGREGATION,
    UNSUPPORTED_TEMPORAL_KIND,
    UNSUPPORTED_TRANSFORM,
    calendar_average_alignment,
    cutoff_alignment,
    supports_event_resolution,
    supports_temporal_aggregation,
)
from terrine.spec.anchors import EventAnchor, FixedDate, Schedule
from terrine.spec.design import Design
from terrine.spec.expressions import (
    _ELAPSED_SELECTOR,
    _PREDICATE_NODES,
    _SKETCH_UNAVAILABLE,
    ApproxMetricDistinct,
    ApproxMetricQuantile,
    AttributeAsOf,
    EventTime,
    Expr,
    MetricAgg,
    MetricQuantile,
    Predicate,
    RetentionMetric,
    _output_leaves,
)
from terrine.spec.panels import EventPanelSpec, SequentialSpec
from terrine.spec.sequence import EventSequence
from terrine.spec.state_panel import StatePanel
from terrine.spec.trajectory import CohortSpec, LifeTable, TimeToEvent
from terrine.windows import Months, Window, _duration, _elapsed

if TYPE_CHECKING:
    from terrine.model import Model
    from terrine.semantic.models import BoundSource
__all__ = ["ValidationReport", "resolve_selector_source", "resolve_unit", "validate_design"]

_INVALID = RefusalSpec(
    "terrine.design.invalid",
    "The design cannot use this input ({reason}). "
    "Check its unit, event, label, metric and schedule declarations against the model.",
)
_QUANTILE_BACKEND = RefusalSpec(
    "terrine.metric.exact_quantile_backend_unsupported",
    (
        "Exact type-7 quantiles are unavailable for backend {dialect!r}; "
        "use a verified supported backend."
    ),
)
_NONADDITIVE_KIND_UNSUPPORTED = RefusalSpec(
    "terrine.metric.nonadditive_kind_unsupported",
    "Metric aggregation {aggregation!r} cannot be used with metric kind {kind!r}. "
    "Use a metric over a single event value instead of a ratio.",
)
_APPROX_PREDICATE = RefusalSpec(
    "terrine.metric.approx_eligibility_unavailable",
    "Approximate quantiles cannot determine predicate values; use exact quantile or "
    "output the approximate value without a predicate.",
)

_RUNTIME_SHAPE_UNSUPPORTED = RefusalSpec(
    "terrine.compile.runtime_shape_unsupported",
    "Design shape {shape!r} cannot reuse saved unit and t0 rows. "
    "Build the frame directly or rebuild the full dataset.",
)
_CALENDAR_COMPARISON_STEP = RefusalSpec(
    "terrine.design.invalid_calendar_comparison",
    "Calendar comparisons need equal elapsed periods, but every={every!r} uses calendar months. "
    "Use every={route!r} for fixed-width periods.",
)


_RUNTIME_SHAPES = ("cross_section", StatePanel, SequentialSpec, EventPanelSpec)
RUNTIME_SHAPE_NAMES = tuple(
    shape if isinstance(shape, str) else shape.__name__ for shape in _RUNTIME_SHAPES
)
RUNTIME_EVENT_ANCHOR_OFFSET_SECONDS = 0


def ensure_runtime_shape_supported(shape: object, *, anchor: object = None) -> None:
    """Apply the canonical persisted-layer supported-shape and anchor matrix."""
    if (
        isinstance(anchor, EventAnchor)
        and anchor.offset.seconds != RUNTIME_EVENT_ANCHOR_OFFSET_SECONDS
    ):
        raise _RUNTIME_SHAPE_UNSUPPORTED.error(
            shape="EventAnchor.offset", route="ordinary Frame materialization or a full rebuild"
        )
    for supported in _RUNTIME_SHAPES:
        matches = shape == supported if isinstance(supported, str) else isinstance(shape, supported)
        if matches:
            return
    name = shape if isinstance(shape, str) else type(shape).__name__
    raise _RUNTIME_SHAPE_UNSUPPORTED.error(
        shape=name, route="ordinary Frame materialization or a full rebuild"
    )


_MISSING = RefusalSpec(
    "terrine.design.missing_reference",
    "{kind} {name!r} is not declared in the model; available names are {available!r}. "
    "Use one of these names or add the missing {kind} to the model.",
)
_MISSING_SUGGESTION = RefusalSpec(
    "terrine.design.missing_reference",
    "{kind} {name!r} is not declared in the model; available names are {available!r}. "
    "Did you mean {suggestions!r}?",
)


def missing_reference(kind: str, name: str, declared: Iterable[str]) -> TerrineError:
    """The unknown-reference refusal listing declared names and close matches."""
    available = tuple(sorted(declared))
    suggestions = tuple(get_close_matches(name, available, n=3, cutoff=0.6))
    if suggestions:
        return _MISSING_SUGGESTION.error(
            kind=kind, name=name, available=available, suggestions=suggestions
        )
    return _MISSING.error(kind=kind, name=name, available=available)


_AMBIGUOUS = RefusalSpec(
    "terrine.design.ambiguous_dimension",
    "Label {name!r} belongs to more than one history. Give each history label its own name.",
)
_UNIT = RefusalSpec(
    "terrine.design.incompatible_unit",
    "{name!r} does not provide values for unit {unit!r}. "
    "Use a unit shared by the design and the requested event, label, history or metric.",
)
_AMBIGUOUS_UNIT = RefusalSpec(
    "terrine.model.ambiguous_unit",
    "{owner} does not say which unit its rows belong to and the model declares "
    "{choices}; pass {parameter}= with one of them.",
)
_UNKNOWN_UNIT = RefusalSpec(
    "terrine.design.incompatible_unit",
    "Unit {unit!r} is not declared in the model. "
    "Use a declared unit or add it to Model.from_tables(units=...).",
)
_WINDOW = RefusalSpec(
    "terrine.design.invalid_window",
    "Metric {name!r} for output {output!r} has window start {start!r} and end {end!r} "
    "seconds relative to t0. Set window=(earlier_time, later_time).",
)
_GAP = RefusalSpec(
    "terrine.design.gap_violation",
    "The {role} {name!r} window ends at {end_offset!r}, after its allowed end "
    "{limit_offset!r} relative to t0. "
    "End the window at or before {limit_offset!r} relative to t0.",
)
_OUTCOME_GAP = RefusalSpec(
    "terrine.design.gap_violation",
    "The outcome {name!r} window starts at {start_offset!r}, before t0. "
    "Start the outcome window at or after {limit_offset!r} relative to t0.",
)
_CUTOFF_GAP = RefusalSpec(
    "terrine.design.gap_violation",
    "The {role} {name!r} cutoff {end_offset!r} is after its allowed time "
    "{limit_offset!r} relative to t0. Set before={limit_offset!r} or an earlier time.",
)
_RETENTION_GAP = RefusalSpec(
    "terrine.design.gap_violation",
    "The {role} {name!r} uses retention from {start_offset!r} to {end_offset!r} "
    "relative to t0. Put retention in outcomes rather than features or eligibility.",
)
_INCOMPLETE_TREATMENT_HISTORY = RefusalSpec(
    "terrine.design.incomplete_treatment_history",
    "Event history {source!r} does not cover all treatment time required by the design, "
    "starting at {boundary!r}. Supply complete history for the required time, or narrow "
    "the schedule and follow-up.",
)
_METRIC_WINDOW = RefusalSpec(
    "terrine.design.metric_window_conflict",
    "Metric {metric!r} requires a different window length from the design. "
    "Match the design window to the metric's declared window_days.",
)
_RETENTION_IDENTITY = RefusalSpec(
    "terrine.metric.retention_identity_unavailable",
    "Retention event {event!r} has no occurrence identity; bind its column to an "
    "occurrence ID or declare Model.event_ids for source {source!r}.",
)


_SEQUENCE_INVALID = RefusalSpec(
    "terrine.sequence.invalid_spec", "Invalid event sequence design: {reason}."
)
_REANCHOR_LEAK = RefusalSpec(
    "terrine.sequence.reanchor_leak",
    "The {role} {name!r} event-relative window can end at {end_offset!r}, after its "
    "allowed time {limit_offset!r} relative to t0. Keep the selected event and the "
    "whole window at or before that time.",
)


@dataclass(frozen=True, slots=True)
class ValidationReport:
    """Row-free summary of required sources and conditions deferred to execution."""

    required_sources: tuple[str, ...]
    runtime_obligations: tuple[str, ...]


def _metric(model: Model, name: str):
    try:
        return model.metrics[name]
    except KeyError as exc:
        raise missing_reference("metric", name, model.metrics) from exc


def _event_property(model: Model, source_name: str, name: str) -> str:
    prop = model.catalog.properties.get(name)
    source = model.sources.get(source_name)
    if source is None:
        raise missing_reference("event property", name, ())
    bound = {*source.properties, *(key for item in source.dimensions for key in item.properties)}
    if prop is None:
        raise missing_reference("event property", name, bound)
    if prop.dimension is not None:
        for dimension in source.dimensions:
            binding = dimension.properties.get(name)
            if dimension.name == prop.dimension and binding is not None:
                return binding.dtype
        raise missing_reference("bound event property", name, bound)
    if prop.source != source_name or name not in source.properties:
        raise missing_reference("bound event property", name, bound)
    return source.properties[name].dtype


def _check_event_scalar(model: Model, source_name: str, name: str, value: object) -> None:
    dtype = _event_property(model, source_name, name)
    matches = {
        "string": isinstance(value, str),
        "int": isinstance(value, int) and not isinstance(value, bool),
        "float": isinstance(value, (int, float)) and not isinstance(value, bool),
        "bool": isinstance(value, bool),
    }
    if value is not None and not matches.get(dtype, False):
        raise _SEQUENCE_INVALID.error(
            reason=f"filter value is incompatible with event property {name!r}"
        )


def _fixed_anchors(design: Design, model: Model) -> tuple[datetime, ...] | None:
    anchor = design.anchor
    if isinstance(anchor, FixedDate):
        value = anchor.date
        if isinstance(value, datetime):
            if value.tzinfo is None or value.utcoffset() is None:
                raise _INVALID.error(reason="fixed datetime anchor must be timezone-aware")
            resolved = value
        else:
            resolved = model.day_boundary(value)
        return (resolved,)
    if isinstance(anchor, Schedule):
        first = anchor.instant(0, model.day_boundary)
        if anchor.count(model.day_boundary) > 1:
            return first, anchor.instant(1, model.day_boundary)
        return (first,)
    return None


def _retention_window(expr: RetentionMetric, model: Model) -> Window:
    if expr.horizon is not None:
        return Window(0, expr.horizon)
    coverage = model.readiness.for_fact(model.catalog.events[expr.event].source)
    span = coverage.end_exclusive - coverage.start
    span_seconds = span.days * 86_400 + span.seconds + bool(span.microseconds)
    return Window(0, _elapsed(span_seconds, field="window"))


def _outcome_bounds(design: Design, model: Model) -> tuple[tuple[int, ...], tuple[datetime, ...]]:
    offsets, cutoffs = [], []
    for expression in (
        leaf for value in design.outcomes.values() for leaf in _output_leaves(value)
    ):
        if isinstance(expression, RetentionMetric):
            if expression.horizon is None:
                event = model.catalog.events.get(expression.event)
                if event is None:
                    raise missing_reference("event", expression.event, model.catalog.events)
                source = event.source
                cutoffs.append(model.readiness.for_fact(source).end_exclusive)
            else:
                offsets.append(expression.horizon.seconds)
        else:
            support, dependencies = _expression_timing(expression)
            offsets.append(support[1])
            offsets.extend(end for _, end in dependencies)
    return tuple(offsets), tuple(cutoffs)


def _timing_context(
    name: str,
    role: str,
    design: Design,
    *,
    start: int,
    end: int | None,
    bound: str,
    limit: int,
) -> dict[str, object]:
    return {
        "role": role,
        "gap": design.gap.seconds,
        "name": name,
        "start": start,
        "end": end,
        "bound": bound,
        "limit": limit,
        "start_offset": _duration(start, signed=True),
        "end_offset": _duration(end, signed=True) if end is not None else "unbounded",
        "limit_offset": _duration(limit, signed=True),
    }


def _required(model: Model, source_name: str, required: set[str]) -> None:
    model.readiness.for_fact(source_name)
    required.add(source_name)


def _resolve_property(
    expr: AttributeAsOf,
    role: str,
    design: Design,
    model: Model,
    required: set[str],
    obligations: list[str],
    *,
    name: str,
) -> None:
    before, gap = expr.before.seconds, design.gap.seconds
    if expr.relative_to is None and role != "treatment" and before > -gap:
        raise _CUTOFF_GAP.error(
            **_timing_context(
                name,
                role,
                design,
                start=before,
                end=before,
                bound="before",
                limit=-gap,
            )
        )
    unit = design.unit
    assert unit is not None
    roster_attributes = getattr(model, "_roster_attributes", None)
    roster = roster_attributes(unit) if callable(roster_attributes) else None
    if roster is not None and expr.attribute in roster.attributes:
        resolved = resolve_attribute(
            sources=model.sources,
            properties=model.catalog.properties,
            roster=roster,
            attribute=expr.attribute,
            unit=unit,
        )
    else:
        declaration = model.catalog.properties.get(expr.attribute)
        owner = declaration.source if declaration is not None else None
        declared_dimension = declaration.dimension if declaration is not None else None
        candidates = []
        for source in model.sources.values():
            if owner is not None and source.name != owner:
                continue
            binding = source.properties.get(expr.attribute)
            if (
                binding is not None
                and binding.dimension_name is None
                and declared_dimension is None
            ):
                candidates.append((source, binding, None))
            for dimension in source.dimensions:
                prop = dimension.properties.get(expr.attribute)
                if prop is not None and (
                    declared_dimension is None or dimension.name == declared_dimension
                ):
                    candidates.append((source, prop, dimension))
        if not candidates:
            available = {*model.catalog.properties}
            if roster is not None:
                available.update(roster.attributes)
            raise missing_reference("property", expr.attribute, available)
        dimension_names = {
            dimension.name if dimension is not None else None for _, _, dimension in candidates
        }
        if len(dimension_names) > 1:
            raise _AMBIGUOUS.error(name=expr.attribute)
        if any(
            candidate_dimension is None and unit not in candidate_source.units
            for candidate_source, _, candidate_dimension in candidates
        ):
            raise _UNIT.error(unit=unit, name=expr.attribute)
        resolved = resolve_attribute(
            sources=model.sources,
            properties=model.catalog.properties,
            roster=roster,
            attribute=expr.attribute,
            unit=unit,
        )
    source = resolved.source
    dimension = resolved.dimension
    if source is not None:
        _required(model, source.name, required)
        unit_key = source.units.get(unit)
        dimension_key = source.units.get(dimension.unit)
        if unit_key is None or dimension_key is None or unit_key != dimension_key:
            raise _UNIT.error(unit=unit, name=expr.attribute)
    temporal_property = dimension.validity is not None
    if temporal_property:
        anchors = _fixed_anchors(design, model)
        if anchors is None:
            obligations.append("asof_cutoff_alignment")
        else:
            alignment = any(
                cutoff_alignment(
                    expr.before.seconds, anchor=anchor, day_boundary=model.catalog.day_boundary
                )
                == "unaligned"
                for anchor in anchors
            )
            if alignment and source is not None and not supports_event_resolution(source.dialect):
                raise UNSUPPORTED_EVENT_RESOLUTION.error(dialect=source.dialect)


def _requires_event_resolution(win: Window, design: Design, model: Model) -> bool:
    anchors = _fixed_anchors(design, model)
    if anchors is None:
        return False
    for instant in anchors:
        if (
            calendar_average_alignment(win, anchor=instant, day_boundary=model.catalog.day_boundary)
            != "aligned"
        ):
            return True
    return False


def _selector_timing(selector: EventTime) -> tuple[tuple[int, int], tuple[tuple[int, int], ...]]:
    if selector.relative_to is None:
        origin = (0, 0)
        dependencies: tuple[tuple[int, int], ...] = ()
    else:
        origin, dependencies = _selector_timing(selector.relative_to)
    support = (
        origin[0] + selector.window.start.seconds,
        origin[1] + selector.window.end.seconds,
    )
    return support, (*dependencies, support)


def _expression_timing(
    expr: MetricAgg
    | MetricQuantile
    | ApproxMetricQuantile
    | ApproxMetricDistinct
    | AttributeAsOf
    | EventTime,
) -> tuple[tuple[int, int], tuple[tuple[int, int], ...]]:
    if isinstance(expr, EventTime):
        return _selector_timing(expr)
    if isinstance(expr, (MetricQuantile, ApproxMetricQuantile, ApproxMetricDistinct)):
        return (expr.window.start.seconds, expr.window.end.seconds), ()
    if expr.relative_to is None:
        if isinstance(expr, AttributeAsOf):
            return (expr.before.seconds, expr.before.seconds), ()
        return (expr.window.start.seconds, expr.window.end.seconds), ()
    origin, dependencies = _selector_timing(expr.relative_to)
    if isinstance(expr, AttributeAsOf):
        support = (origin[0] + expr.before.seconds, origin[1] + expr.before.seconds)
    else:
        support = (origin[0] + expr.window.start.seconds, origin[1] + expr.window.end.seconds)
    return support, dependencies


def _check_expression_timing(
    expr: MetricAgg
    | MetricQuantile
    | ApproxMetricQuantile
    | ApproxMetricDistinct
    | AttributeAsOf
    | EventTime,
    role: str,
    design: Design,
    *,
    name: str,
) -> None:
    support, dependencies = _expression_timing(expr)
    limit = -design.gap.seconds
    if role in {"feature", "eligibility"} and (
        support[1] > limit or any(dependency[1] > limit for dependency in dependencies)
    ):
        if isinstance(expr, EventTime) and expr.measure == "elapsed" and expr.relative_to is None:
            raise _GAP.error(
                **_timing_context(
                    name,
                    role,
                    design,
                    start=support[0],
                    end=support[1],
                    bound="end",
                    limit=limit,
                )
            )
        if getattr(expr, "relative_to", None) is not None or isinstance(expr, EventTime):
            raise _REANCHOR_LEAK.error(
                **_timing_context(
                    name,
                    role,
                    design,
                    start=support[0],
                    end=max((support[1], *(end for _, end in dependencies))),
                    bound="end",
                    limit=limit,
                )
            )
        if isinstance(expr, AttributeAsOf):
            raise _CUTOFF_GAP.error(
                **_timing_context(
                    name,
                    role,
                    design,
                    start=support[0],
                    end=support[1],
                    bound="before",
                    limit=limit,
                )
            )
    if role == "outcome" and support[0] < 0:
        raise _OUTCOME_GAP.error(
            **_timing_context(
                name,
                role,
                design,
                start=support[0],
                end=support[1],
                bound="start",
                limit=0,
            )
        )


def _check_predicate_operands(value: Expr | Predicate) -> None:
    """Refuse approximate quantile operands before evaluating a boolean rule."""
    if isinstance(value, _PREDICATE_NODES):
        for leaf in _output_leaves(value):
            if isinstance(leaf, ApproxMetricQuantile):
                raise _APPROX_PREDICATE.error()


def _expression(
    expr: Expr | Predicate,
    role: str,
    design: Design,
    model: Model,
    required: set[str],
    obligations: list[str],
    *,
    name: str,
) -> None:
    if isinstance(expr, _PREDICATE_NODES):
        _check_predicate_operands(expr)
        for leaf in _output_leaves(expr):
            _expression(leaf, role, design, model, required, obligations, name=name)
        return
    relative_to = getattr(expr, "relative_to", None)
    if relative_to is not None:
        # Selector support is validated as a dependency, not as the outcome's
        # measured support. Outcome clocks may be established before t0.
        _expression(
            relative_to,
            "feature" if role in {"feature", "eligibility"} else "selector_dependency",
            design,
            model,
            required,
            obligations,
            name=name,
        )
    if isinstance(expr, AttributeAsOf):
        _check_expression_timing(expr, role, design, name=name)
        _resolve_property(expr, role, design, model, required, obligations, name=name)
        return
    if isinstance(expr, (EventTime, RetentionMetric)):
        event = model.catalog.events.get(expr.event)
        if event is None:
            raise missing_reference("event", expr.event, model.catalog.events)
        source = model.sources.get(event.source)
        if source is None or expr.event not in source.events:
            raise missing_reference("bound event", expr.event, _bound_events(source))
        if design.unit not in source.units:
            raise _UNIT.error(unit=design.unit, name=expr.event)
        if isinstance(expr, RetentionMetric):
            _check_event_scalar(model, source.name, expr.label_property, expr.target_event)
            if source.events[expr.event] is None and source.name not in model.event_ids:
                raise _RETENTION_IDENTITY.error(event=expr.event, source=source.name)
            if role != "outcome":
                raise _RETENTION_GAP.error(
                    **_timing_context(
                        name,
                        role,
                        design,
                        start=0,
                        end=None if expr.horizon is None else expr.horizon.seconds,
                        bound="end",
                        limit=-design.gap.seconds,
                    )
                )
        elif expr.label_property is not None:
            _check_event_scalar(model, source.name, expr.label_property, expr.equals)
        _required(model, source.name, required)
        obligations.append("coverage_completeness")
        if not isinstance(expr, RetentionMetric):
            _check_expression_timing(expr, role, design, name=name)
        return
    if isinstance(expr, ApproxMetricQuantile):
        if design.shape != "cross_section":
            raise RefusalSpec(
                "terrine.metric.approx_shape_unavailable",
                "Approximate quantile supports cross_section only; "
                "use exact quantile or cross_section.",
            ).error()
        try:
            from importlib import import_module

            import_module("datasketches")
            package_version("datasketches")
        except (ImportError, PackageNotFoundError) as exc:
            raise _SKETCH_UNAVAILABLE.error(algorithm="tdigest", version="installed") from exc
    if isinstance(expr, MetricAgg):
        _check_expression_timing(expr, role, design, name=name)
    metric = _metric(model, expr.metric)
    if metric.unit != design.unit:
        raise _UNIT.error(unit=design.unit, name=expr.metric)
    win = expr.window
    if not isinstance(win, Window) or win.start.seconds >= win.end.seconds:
        raise _WINDOW.error(
            name=expr.metric,
            output=name,
            start=getattr(win, "start", None),
            end=getattr(win, "end", None),
        )
    start, end, limit = win.start.seconds, win.end.seconds, -design.gap.seconds
    if isinstance(expr, (MetricQuantile, ApproxMetricQuantile)):
        for source_name in metric.source_names:
            dialect = model.sources[source_name].dialect
            if not engine_supports(dialect, "quantile"):
                raise _QUANTILE_BACKEND.error(dialect=dialect)
    if isinstance(expr, ApproxMetricDistinct):
        for source_name in metric.source_names:
            dialect = model.sources[source_name].dialect
            if not engine_supports(dialect, "approx_distinct"):
                raise RefusalSpec(
                    "terrine.metric.approx_backend_unavailable",
                    "Approximate distinct is unavailable for backend {dialect!r}.",
                ).error(dialect=dialect)
    for source_name in metric.source_names:
        _required(model, source_name, required)
    obligations.append("coverage_completeness")
    if _requires_event_resolution(win, design, model):
        for source_name in metric.source_names:
            source = model.sources[source_name]
            if not supports_event_resolution(source.dialect):
                raise UNSUPPORTED_EVENT_RESOLUTION.error(dialect=source.dialect)
    if relative_to is None and role in {"feature", "eligibility"} and end > limit:
        raise _GAP.error(
            **_timing_context(
                name,
                role,
                design,
                start=start,
                end=end,
                bound="end",
                limit=limit,
            )
        )
    if relative_to is None and role == "outcome" and start < 0:
        raise _OUTCOME_GAP.error(
            **_timing_context(
                name,
                role,
                design,
                start=start,
                end=end,
                bound="start",
                limit=0,
            )
        )
    if metric.kind == "formula" and not isinstance(expr, MetricAgg):
        raise UNSUPPORTED_TEMPORAL_KIND.error(kind=metric.kind)
    if metric.kind not in {"mean", "conversion", "ratio", "formula"}:
        raise UNSUPPORTED_TEMPORAL_KIND.error(kind=metric.kind)
    if metric.transforms:
        raise UNSUPPORTED_TRANSFORM.error(
            transform=type(metric.transforms[0]).__name__,
            route=(
                "Remove the metric's winsorization from the catalog. To cap values, use "
                "explicit post-aggregation Frame.winsorize limits or training-fitted limits."
            ),
        )
    if isinstance(expr, MetricQuantile) and len(metric.measures) != 1:
        raise RefusalSpec(
            "terrine.metric.quantile_requires_single_measure",
            "Metric {metric!r} combines values that cannot define one exact quantile. "
            "Use a metric over a single event value instead of a ratio.",
        ).error(metric=expr.metric)
    nonadditive = {"min", "max", "count_distinct"}
    if any(measure.aggregation in nonadditive for measure in metric.measures) and (
        metric.kind != "mean" or len(metric.measures) != 1
    ):
        aggregation = next(
            measure.aggregation for measure in metric.measures if measure.aggregation in nonadditive
        )
        raise _NONADDITIVE_KIND_UNSUPPORTED.error(aggregation=aggregation, kind=metric.kind)
    for measure in metric.measures:
        if not supports_temporal_aggregation(measure.aggregation) and measure.aggregation not in {
            "min",
            "max",
            "count_distinct",
        }:
            raise UNSUPPORTED_TEMPORAL_AGGREGATION.error(aggregation=measure.aggregation)
        if measure.window_days is not None and end - start != measure.window_days * 86400:
            raise _METRIC_WINDOW.error(metric=expr.metric)
        if measure.aggregation == "avg_calendar_day":
            anchors = None if relative_to is not None else _fixed_anchors(design, model)
            if anchors is None:
                alignment = calendar_average_alignment(
                    win, anchor=None, day_boundary=model.catalog.day_boundary
                )
                if alignment == "unaligned":
                    raise UNALIGNED_CALENDAR_AVERAGE.error()
                obligations.append("calendar_average_alignment")
            else:
                for anchor in anchors:
                    alignment = calendar_average_alignment(
                        win, anchor=anchor, day_boundary=model.catalog.day_boundary
                    )
                    if alignment == "unaligned":
                        raise UNALIGNED_CALENDAR_AVERAGE.error()


def _range_bound(value: date | datetime | None, model: Model) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise _INVALID.error(reason="anchor range datetime bounds must be timezone-aware")
        return value.astimezone(UTC)
    return model.day_boundary(value)


def _validate_sequence_shape(design: Design, model: Model, required: set[str]) -> None:
    sequence = design.shape
    if not isinstance(sequence, EventSequence):
        return
    if not isinstance(design.anchor, EventAnchor):
        raise _SEQUENCE_INVALID.error(reason="event sequences require an EventAnchor")
    if design.treatment is not None:
        raise _SEQUENCE_INVALID.error(reason="event sequences do not support treatment")
    if any(not isinstance(expr, EventTime) for expr in design.outcomes.values()):
        raise _SEQUENCE_INVALID.error(reason="event sequences only support EventTime outcomes")
    event = model.catalog.events.get(sequence.event)
    if event is None:
        raise missing_reference("event", sequence.event, model.catalog.events)
    source = model.sources.get(event.source)
    if source is None or sequence.event not in source.events:
        raise missing_reference("bound event", sequence.event, _bound_events(source))
    if design.unit not in source.units:
        raise _UNIT.error(unit=design.unit, name=sequence.event)
    _required(model, source.name, required)
    requested_properties = [*sequence.properties]
    if sequence.label_property is not None:
        requested_properties.append(sequence.label_property)
    if sequence.funnel is not None:
        funnel_dtype = _event_property(model, source.name, sequence.funnel.event_property)
        if funnel_dtype != "string":
            raise _SEQUENCE_INVALID.error(reason="funnel event properties must have string dtype")
        requested_properties.append(sequence.funnel.event_property)
    for property_name in requested_properties:
        _event_property(model, source.name, property_name)


def _validate_shape(
    design: Design, model: Model, required: set[str], obligations: list[str]
) -> None:
    from terrine.spec.panels import (
        CalendarComparisonSpec,
        EventPanelSpec,
        PersistentAdoption,
        SequentialSpec,
    )
    from terrine.spec.state_panel import StatePanel, validate_state_panel

    if design.sample is not None and not isinstance(design.shape, SequentialSpec):
        raise _INVALID.error(reason="matched-t0 sampling requires a Sequential shape")

    if isinstance(design.shape, StatePanel):
        validate_state_panel(design, model, required, obligations)
    elif isinstance(design.shape, EventSequence):
        _validate_sequence_shape(design, model, required)
    elif isinstance(design.shape, SequentialSpec):
        if not isinstance(design.anchor, Schedule):
            raise _INVALID.error(reason="Sequential requires a Schedule anchor")
        source_name = resolve_selector_source(model, design.shape.treatment.event)
        source = model.sources.get(source_name)
        if source is None:
            raise missing_reference("treatment source", source_name, model.sources)
        if design.unit not in source.units:
            raise _UNIT.error(unit=design.unit, name=design.shape.treatment.event)
        if (
            isinstance(design.shape.treatment, PersistentAdoption)
            and design.shape.treatment.event in source.events
        ):
            raise _INVALID.error(reason="PersistentAdoption requires a value-bearing label")
        coverage = model.readiness.for_fact(source.name)
        outcome_horizons, outcome_cutoffs = _outcome_bounds(design, model)
        anticipation = design.shape.anticipation.seconds
        if outcome_horizons or outcome_cutoffs:
            schedule = design.anchor
            last_t0 = schedule.instant(schedule.count(model.day_boundary) - 1, model.day_boundary)
            ends = [last_t0 + timedelta(seconds=horizon) for horizon in outcome_horizons]
            followup_end = max(last_t0, *ends, *outcome_cutoffs) + timedelta(seconds=anticipation)
        else:
            followup_end = model.day_boundary(design.anchor.end_exclusive) + timedelta(
                seconds=anticipation
            )
        if (
            coverage.start > design.shape.treatment.history_start
            or coverage.end_exclusive < followup_end
        ):
            raise _INCOMPLETE_TREATMENT_HISTORY.error(
                source=source.name,
                boundary=design.shape.treatment.history_start.isoformat(),
            )
        _required(model, source.name, required)
        if design.sample is not None:
            missing = sorted(set(design.sample.strata) - set(design.features))
            if missing:
                raise missing_reference("matched-t0 stratum", missing[0], design.features)
    elif isinstance(design.shape, EventPanelSpec):
        if not isinstance(design.anchor, EventAnchor):
            raise _INVALID.error(reason="EventPanel requires an EventAnchor")
    elif isinstance(design.shape, CalendarComparisonSpec):
        schedule = design.anchor
        if not isinstance(schedule, Schedule):
            raise _INVALID.error(reason="CalendarComparison requires a Schedule anchor")
        if isinstance(schedule.every, Months):
            # Reference and anticipation periods are multiples of a fixed step.
            raise _CALENDAR_COMPARISON_STEP.error(
                reason="calendar_months_unsupported",
                every=f"{schedule.every.months}mo",
                route="4w",
            )
        every = schedule.every.seconds
        if design.sample is not None:
            raise _INVALID.error(reason="calendar comparisons refuse sampled populations")
        source_name = resolve_selector_source(model, design.shape.cohort.event)
        source = model.sources.get(source_name)
        if source is None:
            raise missing_reference("cohort source", source_name, model.sources)
        if design.unit not in source.units:
            raise _UNIT.error(unit=design.unit, name=design.shape.cohort.event)
        coverage = model.readiness.for_fact(source.name)
        if coverage.start > design.shape.cohort.history_start:
            raise _INCOMPLETE_TREATMENT_HISTORY.error(
                source=source.name,
                boundary=design.shape.cohort.history_start.isoformat(),
            )
        anticipation = max((abs(period) for period in design.shape.anticipation_periods), default=0)
        outcome_horizons, outcome_cutoffs = _outcome_bounds(design, model)
        outcome_window_end = max(outcome_horizons, default=0)
        last_t0 = schedule.instant(
            schedule.count(model.day_boundary) - 1, model.day_boundary
        ) + timedelta(seconds=max(0, max(design.shape.comparison_periods)) * every)
        horizon = last_t0 + timedelta(seconds=outcome_window_end)
        if outcome_cutoffs:
            horizon = max(horizon, *outcome_cutoffs)
        horizon += timedelta(seconds=anticipation * every)
        comparison_incomplete = (
            coverage.end_exclusive < horizon
            if outcome_window_end > 0 or outcome_cutoffs
            else coverage.end_exclusive <= horizon
        )
        schedule_incomplete = (
            design.shape.control == "never_treated"
            and coverage.end_exclusive < model.day_boundary(schedule.end_exclusive)
        )
        if comparison_incomplete or schedule_incomplete:
            required_boundary = (
                max(horizon, model.day_boundary(schedule.end_exclusive))
                if schedule_incomplete
                else horizon
            )
            raise _INCOMPLETE_TREATMENT_HISTORY.error(
                source=source.name,
                boundary=required_boundary.isoformat(),
            )
        _required(model, source.name, required)
    elif isinstance(design.shape, CohortSpec):
        metric = _metric(model, design.shape.trajectory.metric)
        if metric.unit != design.unit:
            raise _UNIT.error(unit=design.unit, name=design.shape.trajectory.metric)
        if metric.kind != "mean" or len(metric.measures) != 1:
            raise _INVALID.error(reason="trajectory_metric_must_be_additive")
        measure = metric.measures[0]
        if measure.aggregation != "sum" or metric.transforms:
            raise _INVALID.error(reason="trajectory_metric_must_be_additive")
        if (
            measure.window_days is not None
            and design.shape.trajectory.period.seconds != measure.window_days * 86400
        ):
            raise _METRIC_WINDOW.error(metric=design.shape.trajectory.metric)
        for source_name in metric.source_names:
            _required(model, source_name, required)
    elif isinstance(design.shape, (TimeToEvent, LifeTable)):
        shape = design.shape.time_to_event if isinstance(design.shape, LifeTable) else design.shape
        for name in (shape.end_event, shape.exit_event, shape.entry_event):
            if name is None:
                continue
            event = model.catalog.events.get(name)
            if event is None:
                raise missing_reference("event", name, model.catalog.events)
            source = model.sources.get(event.source)
            if source is None or name not in source.events:
                raise missing_reference("bound event", name, _bound_events(source))
            if design.unit not in source.units:
                raise _UNIT.error(unit=design.unit, name=name)
            _required(model, event.source, required)
    elif design.shape != "cross_section":
        raise _INVALID.error(reason="unsupported design shape")


def _bound_events(source: BoundSource | None) -> Iterable[str]:
    """Events bound on ``source``, or none when the source itself is not bound."""
    return () if source is None else source.events


def resolve_selector_source(model: Model, name: str) -> str:
    """Return the one source declaring ``name`` as an event or a label."""
    owners: set[str] = set()
    event = model.catalog.events.get(name)
    if event is not None:
        owners.add(event.source)
    label = model.catalog.properties.get(name)
    if label is not None:
        owners.add(label.source)
    if not owners:
        raise missing_reference("event", name, {*model.catalog.events, *model.catalog.properties})
    if len(owners) > 1:
        raise _INVALID.error(reason="ambiguous_reference", name=name, owners=tuple(sorted(owners)))
    return owners.pop()


def resolve_unit(design: Design, model: Model) -> Design:
    """Return ``design`` with a concrete unit: unchanged when set, else the model's only one.

    With two or more ``UnitSource``s the choice is the user's and the design refuses
    with ``terrine.model.ambiguous_unit``; with none there is nothing to infer.
    """
    if design.unit is not None:
        return design
    choices = tuple(sorted(model.units))
    if len(choices) == 1:
        return replace(design, unit=choices[0])
    if not choices:
        raise _INVALID.error(reason="no_unit_source")
    raise _AMBIGUOUS_UNIT.error(owner="design", choices=choices, parameter="unit")


# Dispatch sets this only while compiling an inspection or a private binding.
# Shape compilers can validate their derived Designs in their original order.
_validation_resolver: ContextVar[Callable[[Design, Model], ValidationReport] | None] = ContextVar(
    "study_validation_resolver", default=None
)


def validate_design(design: Design, model: Model) -> ValidationReport:
    resolve = _validation_resolver.get()
    return _validate_declarations(design, model) if resolve is None else resolve(design, model)


def _validate_declarations(design: Design, model: Model) -> ValidationReport:
    for expressions in (design.features, design.outcomes):
        for name, value in expressions.items():
            for leaf in _output_leaves(value):
                if (
                    isinstance(leaf, EventTime)
                    and leaf.measure == "elapsed"
                    and (
                        isinstance(design.shape, CohortSpec)
                        or isinstance(design.shape, LifeTable)
                        and name in design.shape.group_by
                    )
                ):
                    raise _ELAPSED_SELECTOR.error(
                        reason="elapsed_selector_unsupported_shape",
                        shape=type(design.shape).__name__,
                        route="Use since() where output rows retain their evaluated t0.",
                    )
    design = resolve_unit(design, model)
    required: set[str] = set()
    obligations: list[str] = []
    _validate_shape(design, model, required, obligations)
    anchor = design.anchor
    if isinstance(anchor, EventAnchor):
        event = model.catalog.events.get(anchor.event)
        if event is None:
            raise missing_reference("event", anchor.event, model.catalog.events)
        source = model.sources.get(event.source)
        if source is None:
            raise missing_reference("event source", event.source, model.sources)
        if anchor.event not in source.events:
            raise missing_reference("bound event", anchor.event, source.events)
        if not supports_event_resolution(source.dialect):
            raise UNSUPPORTED_EVENT_RESOLUTION.error(dialect=source.dialect)
        if design.unit not in source.units:
            raise _UNIT.error(unit=design.unit, name=anchor.event)
        _required(model, source.name, required)
        obligations.append("event_anchor_alignment")
    elif isinstance(anchor, (FixedDate, Schedule)) and design.unit not in model.units:
        raise _UNKNOWN_UNIT.error(unit=design.unit, name="roster")

    for role, expressions in (("feature", design.features), ("outcome", design.outcomes)):
        for name, expr in expressions.items():
            _expression(expr, role, design, model, required, obligations, name=name)
    from terrine.spec.state_panel import StatePanel

    if isinstance(design.shape, StatePanel):
        for name, expr in design.shape.baseline_features.items():
            _expression(expr, "feature", design, model, required, obligations, name=name)
    for name, predicate in design.eligibility.items():
        _expression(predicate, "eligibility", design, model, required, obligations, name=name)
    if design.treatment is not None:
        treatment = design.treatment
        _expression(
            AttributeAsOf(treatment.attribute, treatment.at),
            "treatment",
            design,
            model,
            required,
            obligations,
            name=treatment.attribute,
        )

    if design.anchor_range is not None:
        anchor_range = design.anchor_range
        start = _range_bound(anchor_range.start, model)
        end = _range_bound(anchor_range.end_exclusive, model)
        if start is not None and end is not None and start >= end:
            assert anchor_range.start is not None and anchor_range.end is not None
            raise _INVALID.error(
                reason="range_end_before_start",
                field="end",
                start=anchor_range.start.isoformat(),
                end=anchor_range.end.isoformat(),
            )
    return ValidationReport(tuple(sorted(required)), tuple(dict.fromkeys(obligations)))

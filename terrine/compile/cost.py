"""Row-free planning and execution-budget policy for study frames."""

from __future__ import annotations

from functools import partial
from typing import TYPE_CHECKING, Any

from terrine.compile._assumptions import study_assumptions
from terrine.data import (
    _OUTPUT_BYTES_EXCEEDED,
    _ROWS_EXCEEDED,
    Budget,
    CoverageSummary,
    Preview,
    StudyAssumptions,
)
from terrine.errors import RefusalSpec
from terrine.execution.gates import audit_summary, validate_schedule

if TYPE_CHECKING:
    from terrine.compile.columns import CompiledStudy
    from terrine.compile.dispatch import _StudyRequirements
    from terrine.model import Model
    from terrine.spec.design import Design

__all__ = ["preview", "_OUTPUT_BYTES_EXCEEDED", "_ROWS_EXCEEDED"]

_SCAN_UNKNOWN = RefusalSpec(
    "terrine.budget.scan_unknown",
    "A strict scan-byte budget requires a verified bound or enforceable cap "
    "for every source-read phase. "
    "Configure a capable owner or explicitly choose non-strict policy after reviewing capture, "
    "validation, execution and retries.",
)
_SCAN_EXCEEDED = RefusalSpec(
    "terrine.budget.scan_exceeded", "The verified scan bound exceeds the configured limit {limit}."
)
_SCAN_REASON = "backend_scan_bound_unavailable"
_SCAN_WARNING = "Source scan bytes are unknown; output limits do not bound upstream scan or work."


def _scan_policy(budget: Budget | None, scan_bytes: int | None = None) -> tuple[str, ...]:
    if budget is not None and not isinstance(budget, Budget):
        raise TypeError("budget must be Budget or None")
    if budget is None or budget.max_scan_bytes is None:
        return ()
    if scan_bytes is None:
        if budget.strict_scan:
            raise _SCAN_UNKNOWN.error()
        return (_SCAN_WARNING,)
    if scan_bytes > budget.max_scan_bytes:
        raise _SCAN_EXCEEDED.error(limit=budget.max_scan_bytes)
    return ()


def preview(
    design: Design,
    model: Model,
    budget: Budget | None = None,
    *,
    bounded_count: int = 0,
) -> Preview:
    """Describe a design's planned output without reading rows unless ``bounded_count`` is set.

    Explicit counts and integrity checks may scan event data; output limits are not scan bounds.


    Args:
        design: Design describing the rows and expressions to compile.
        model: Model binding the design names to tables, metrics, attributes and completeness.
        budget: Optional Budget; None declares no row, output-byte or scan limits.
        bounded_count: Nonnegative count bound; 0 does not query rows, positive values request a
            bounded count.

    Returns:
        A Preview with estimates, assumptions, retained input metadata and any requested row count.

    Example: tr.preview(design, model)
    """
    if isinstance(bounded_count, bool) or not isinstance(bounded_count, int) or bounded_count < 0:
        raise ValueError("bounded_count must be a nonnegative integer")
    if budget is not None and not isinstance(budget, Budget):
        raise TypeError("budget must be Budget or None")
    from terrine.compile.dispatch import _prepare_study

    # Planning and private execution must observe metadata in separate scopes.
    requirements, planned = _prepare_study(design, model)
    design = requirements.design
    return _preview_report(
        design,
        model,
        planned,
        budget,
        bounded_count=bounded_count,
        assumptions=study_assumptions(design, model),
        requirements=requirements,
    )


def _preview_report(
    design: Design,
    model: Model,
    planned: CompiledStudy,
    budget: Budget | None,
    *,
    bounded_count: int,
    assumptions: StudyAssumptions,
    authorized_sources: tuple[str, ...] | None = None,
    requirements: _StudyRequirements | None = None,
) -> Preview:
    """Assemble the owner preview or its policy-scoped agent presentation."""
    source_reads = planned.source_reads
    warnings = (_SCAN_WARNING,)
    counts: dict[str, Any] = {}
    if bounded_count:
        _scan_policy(budget)
        from terrine.compile.dispatch import _bind_study, compile_design

        selected = requirements.required_sources if requirements is not None else authorized_sources
        assert selected is not None
        with model._study_execution(
            lambda: set(selected),
            unit_name=design.unit,
            scoped_preview=authorized_sources is not None,
        ) as (context, execution_model):
            compiled = (
                compile_design(design, execution_model)
                if requirements is None
                else _bind_study(requirements, model, execution_model, prune_output=True)
            )
            source_reads = compiled.source_reads
            # Admit every relation the count will run, integrity checks included,
            # so an unsupported primitive refuses before the first source read.
            context.admit(*compiled.reads())
            validate_schedule(compiled, partial(context.execute, step="integrity check"))
            summary = audit_summary(
                compiled.audit_table.limit(min(bounded_count + 1, 2**63 - 1)),
                partial(context.execute, step="eligibility summary"),
            )
        capped = summary.candidate > bounded_count
        counts = {"counted_rows": min(summary.candidate, bounded_count), "count_capped": capped}
        if not capped:
            counts.update(
                candidate_rows=summary.candidate,
                known_false_rows=summary.excluded_false,
                unknown_rows=summary.unknown,
                eligible_rows=summary.retained,
            )
    footprint = None
    if authorized_sources is None:
        from terrine.compile._staging import staging_footprint

        footprint = staging_footprint(design, model, planned)

    return Preview(
        planned_rows=None,
        output_bytes=None,
        scan_bytes=None,
        scan_reason=_SCAN_REASON,
        coverage={
            name: CoverageSummary(coverage.start, coverage.end_exclusive)
            for name, coverage in model.readiness.sources.items()
            if authorized_sources is None or name in authorized_sources
        },
        strategy=planned.strategy,
        budget_warnings=warnings,
        staging_footprint=footprint,
        assumptions=assumptions,
        # Physical binding names belong to the owner preview.
        source_reads=() if authorized_sources is not None else source_reads,
        **counts,
    )

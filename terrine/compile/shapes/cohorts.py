"""Deterministic cohort aggregation over a compiled LTV relation."""

from __future__ import annotations

from typing import Any, cast

import ibis
import ibis.expr.types as ir

import terrine.reasons as reason_codes
from terrine.backends.dialect import current_dialect, dialect_scope
from terrine.backends.numeric import (
    EXACT_OVERFLOW,
    FLOAT64_PRECISION,
    _scaled_text,
    exact_literal,
    exact_sum,
    float_is_finite,
    guard_accumulation,
)
from terrine.compile.columns import CompiledStudy
from terrine.data import ColumnMeta, Roles, RowCheck
from terrine.errors import RefusalSpec
from terrine.spec.trajectory import CohortGrouping
from terrine.temporal.aggregate import (
    _Check,
    narrow_exact,
)

__all__ = ["compile_cohorts"]

_INVALID = RefusalSpec(
    "terrine.cohort.invalid_operation",
    "Cohort aggregation cannot be compiled ({reason}).",
)
# Group state consumed by the final projection and not published.
_GROUP_SCRATCH = ("_rows", "_total", "_total_count", "_mean_total", "_mean_count", "_rescale")


def _coefficient(value: Any, scale: int) -> ir.Value:
    """The exact integer coefficient of a fixed-scale decimal, read from its text."""
    decimal_text = value.cast("string")
    separator = decimal_text.find(".")
    fractional_digits = ibis.ifelse(separator < 0, 0, decimal_text.length() - separator - 1)
    coefficient_text = decimal_text.replace(".", "")
    return coefficient_text.rpad(coefficient_text.length() + scale - fractional_digits, "0").cast(
        exact_literal(0).type()
    )


def compile_cohorts(
    study: CompiledStudy,
    *,
    grouping: CohortGrouping,
    value_column: str,
    dialect: str | None = None,
) -> CompiledStudy:
    """Group an already compiled LTV relation; this function never recompiles a Frame.

    Summaries compile after the Design's compile scope ends, so the admitted
    policy is passed explicitly; without it the relation's backend selects one.
    """
    if dialect is None:
        dialect = current_dialect(*(study.table[name] for name in study.table.columns)).name
    with dialect_scope(dialect):
        return _compile_cohorts(study, grouping=grouping, value_column=value_column)


def _compile_cohorts(
    study: CompiledStudy, *, grouping: CohortGrouping, value_column: str
) -> CompiledStudy:
    if not isinstance(grouping, CohortGrouping):
        raise TypeError("grouping must be CohortGrouping")
    if value_column not in study.table.columns:
        raise _INVALID.error(reason="unknown_value_column")
    complete_column = study.columns[value_column].complete_column
    reason_column = study.columns[value_column].reason_column
    if complete_column not in study.table.columns:
        raise _INVALID.error(reason="missing_value_completeness")
    table = study.table
    dialect = current_dialect(table.cohort_time)
    _rank, time_seconds, time_nanos = dialect.timestamp_parts(table.cohort_time)
    origin = cast(ir.TimestampValue, ibis.literal(grouping.bucket_origin))
    _origin_rank, origin_seconds, origin_nanos = dialect.timestamp_parts(origin)
    elapsed_seconds = time_seconds - origin_seconds
    elapsed_nanos = time_nanos - origin_nanos
    carry = elapsed_nanos // 1_000_000_000
    quotient = (elapsed_seconds + carry) // grouping.bucket.seconds
    table = table.mutate(bucket_index=quotient.cast("int64"))
    # One first-event anchor per unit makes each (bucket, age, unit) a single row,
    # and later joined state is constant per group, so min() selects that value;
    # unlike FIRST it exists on every backend. Reasons choose deterministically.
    # A reason beside a missing value explains it; one beside a published value
    # notes what it omits (``below_resolution``), so the two are kept apart.
    no_reason = ibis.null().cast("string")
    value_missing = table[value_column].isnull()
    reason = table[reason_column] if reason_column is not None else no_reason
    per_unit = table.group_by("bucket_index", "age", "unit").aggregate(
        _value=table[value_column].min(),
        _complete=table[complete_column].min().fill_null(ibis.literal(False)),
        _mature=table.period_value_mature.min(),
        _reason=value_missing.ifelse(reason, no_reason).min(),
        _note=value_missing.ifelse(no_reason, reason).min(),
    )
    # Group state is computed beside each row or in the final grouping, never
    # joined back, so the trajectory relation is read once: Snowflake compiles a
    # relation again for every reference and every stacked layer above it.
    keys = ["bucket_index", "age"]
    reduction_table = per_unit
    numeric_type = per_unit._value.type()
    observed_value: ir.Value | None = None
    states: dict[str, ir.Value] = {}
    total_failure = None
    mean_failure = None
    rescale = None
    finish = None
    if grouping.statistic == "total" and numeric_type.is_decimal():
        scale = numeric_type.scale
        assert scale is not None
        # A fixed-precision policy withholds a partition's coefficients before
        # the backend adds them when their magnitudes may leave the domain; the
        # NULL total then reports the overflow.
        reduction_table, exact_coefficient, admitted = guard_accumulation(
            reduction_table, _coefficient(reduction_table._value, scale), partition=keys
        )
        # Booleans count through INT: PostgreSQL cannot cast boolean to BIGINT, and
        # its SUM(integer) is BIGINT where SUM(bigint) would be NUMERIC.
        states = {
            "_total": exact_sum(exact_coefficient, admitted=admitted is not None),
            "_total_count": reduction_table._value.notnull().cast("int32").sum(),
        }

        def finish(groups: ibis.Table) -> dict[str, ir.Value]:
            decimal_total = narrow_exact(groups._total, scale, numeric_type)
            return {
                "_observed_value": decimal_total,
                "_total_unrepresentable": (groups._total_count > 0) & decimal_total.isnull(),
            }

    elif grouping.statistic == "total" and numeric_type.is_floating():
        # A policy whose float arithmetic raises outside the range withholds a
        # partition's binary64 values before the backend adds them when their
        # magnitudes may leave half of it; the NULL total then reports the
        # overflow. Other policies sum directly and check the result finite.
        guarded_table, guarded, admitted = guard_accumulation(
            reduction_table, reduction_table._value, partition=keys
        )
        if admitted is None:
            observed_value = reduction_table._value.sum()
        else:
            reduction_table = guarded_table
            states = {
                "_total": cast(ir.FloatingColumn, guarded).sum(),
                "_total_count": reduction_table._value.notnull().cast("int32").sum(),
            }

            def finish(groups: ibis.Table) -> dict[str, ir.Value]:
                return {
                    "_observed_value": groups._total,
                    "_total_unrepresentable": (groups._total_count > 0) & groups._total.isnull(),
                }

    elif grouping.statistic == "total":
        observed_value = reduction_table._value.sum()
    elif numeric_type.is_integer():
        observed_value = (
            reduction_table._value.cast("decimal(38, 0)").sum()
            / reduction_table._value.notnull().cast("int32").sum()
        )
    elif numeric_type.is_decimal():
        scale = numeric_type.scale
        assert scale is not None
        reduction_table, exact_coefficient, admitted = guard_accumulation(
            reduction_table, _coefficient(reduction_table._value, scale), partition=keys
        )
        states = {
            "_mean_total": exact_sum(exact_coefficient, admitted=admitted is not None),
            "_mean_count": reduction_table._value.notnull().cast("int32").sum(),
        }

        def finish(groups: ibis.Table) -> dict[str, ir.Value]:
            exact_total = _scaled_text(groups._mean_total, scale).try_cast("float64")
            decimal_value = exact_total / groups._mean_count.cast("float64")
            return {
                "_observed_value": ibis.ifelse(
                    groups._mean_count == 0, ibis.null().cast("float64"), decimal_value
                ),
                "_mean_unrepresentable": (groups._mean_count > 0)
                & (decimal_value.isnull() | ~float_is_finite(decimal_value)),
            }

    else:
        largest = reduction_table._value.abs().max().over(ibis.window(group_by=keys))
        reduction_table = reduction_table.mutate(_scale=largest)
        reduction_table = reduction_table.mutate(
            _scale=ibis.ifelse(reduction_table._scale == 0.0, 1.0, reduction_table._scale),
        )
        if dialect.bounds_float_arithmetic:
            # A policy whose float arithmetic raises on underflow withholds the
            # normalizing quotient, and below the rescaling product, before the
            # backend evaluates them; a withheld quotient makes the mean
            # unrepresentable. Other policies reduce directly and check the
            # result finite.
            normalized = cast(
                ir.FloatingColumn,
                dialect.float_quotient(reduction_table._value, reduction_table._scale),
            )
            mean_failure = (reduction_table._value.notnull() & normalized.isnull()).any()
            observed_value = normalized.mean()
            rescale = reduction_table._scale.min()
        else:
            normalized = reduction_table._value / reduction_table._scale
            observed_value = normalized.mean() * reduction_table._scale.min()
    if mean_failure is None:
        mean_failure = ibis.literal(False)
    if total_failure is None:
        total_failure = ibis.literal(False)
    groups = reduction_table.group_by(*keys).aggregate(
        observable=reduction_table._complete.cast("int32").sum(),
        _value_count=reduction_table._value.notnull().cast("int32").sum(),
        # Each (bucket, age, unit) is one per-unit row: age-0 groups count entrants.
        _rows=ibis._.count(),
        _mature=reduction_table._mature.max(),
        _reason=reduction_table._reason.min(),
        _note=reduction_table._note.min(),
        _mean_unrepresentable=mean_failure,
        _total_unrepresentable=total_failure,
        **({} if observed_value is None else {"_observed_value": observed_value}),
        **states,
        **({} if rescale is None else {"_rescale": rescale}),
    )
    finished = {} if finish is None else finish(groups)
    if rescale is not None:
        product = dialect.float_product(groups._observed_value, groups._rescale)
        finished = {
            "_observed_value": product,
            "_mean_unrepresentable": groups._mean_unrepresentable
            | (groups._observed_value.notnull() & product.isnull()),
        }
    age_rows = cast(ir.IntegerColumn, ibis.ifelse(groups.age == 0, groups._rows, 0))
    entrants = age_rows.sum().over(ibis.window(group_by=groups.bucket_index))
    # A bucket without entrants has no at-risk count.
    joined = groups.mutate(
        **finished,
        at_risk=ibis.ifelse(entrants == 0, ibis.null().cast("int64"), entrants.cast("int64")),
    ).drop(*(name for name in _GROUP_SCRATCH if name in groups.columns))
    mature = joined._mature.fill_null(False)
    complete = (
        mature & (joined.observable == joined.at_risk) & (joined._value_count == joined.at_risk)
    )
    bucket_origin = cast(ir.TimestampValue, ibis.literal(grouping.bucket_origin))
    # Integer-seconds interval; see compile/anchors.py for the BigQuery lowering.
    bucket_start = bucket_origin + (joined.bucket_index * grouping.bucket.seconds).as_interval("s")
    result = joined.select(
        bucket_start=bucket_start,
        bucket_index=joined.bucket_index,
        age=joined.age,
        value=complete.ifelse(
            joined._observed_value, ibis.null().cast(joined._observed_value.type())
        ),
        at_risk=mature.ifelse(joined.at_risk, ibis.null().cast("int64")),
        observable=mature.ifelse(joined.observable, ibis.null().cast("int64")),
        denominators_complete=mature,
        denominators_reason=mature.ifelse(
            ibis.null().cast("string"), reason_codes.ADMINISTRATIVE_CUTOFF
        ),
        complete=complete,
        # A complete summary carries a note its units published; an incomplete
        # one names why a unit's value is missing.
        reason=complete.ifelse(
            joined._note,
            ibis.ifelse(
                mature,
                joined._reason.fill_null(reason_codes.INCOMPLETE_OBSERVATION),
                reason_codes.ADMINISTRATIVE_CUTOFF,
            ),
        ),
    )
    roles = Roles(
        unit="bucket_index",
        anchor="bucket_index",
        t0="bucket_start",
        treatment=None,
        features=(),
        outcomes=("value",),
    )
    # The summary keeps the value column's declared arithmetic; the denominators
    # count units and declare none.
    columns = {
        "value": ColumnMeta(
            window=None,
            role="outcome",
            observed_from_column=None,
            observed_until_column=None,
            complete_column="complete",
            reason_column="reason",
            arithmetic=study.columns[value_column].arithmetic,
        ),
        **{
            name: ColumnMeta(
                window=None,
                role="denominator",
                observed_from_column=None,
                observed_until_column=None,
                complete_column="denominators_complete",
                reason_column="denominators_reason",
            )
            for name in ("at_risk", "observable")
        },
    }
    checks = list(study._checks)
    if numeric_type.is_decimal() and grouping.statistic == "total":
        failure_column = "failed_cohort_exact_total"
        failed = joined.filter(complete & joined._total_unrepresentable)
        checks.append(
            _Check(
                failed.aggregate(ibis._.count().cast("string").name(failure_column)),
                (
                    RowCheck(
                        failure_column,
                        EXACT_OVERFLOW,
                        {"source": "cohort", "measure": value_column, "output": "value"},
                    ),
                ),
            )
        )
    if numeric_type.is_decimal() and grouping.statistic == "mean":
        failure_column = "failed_cohort_exact_mean"
        failed = joined.filter(complete & joined._mean_unrepresentable)
        checks.append(
            _Check(
                failed.aggregate(ibis._.count().cast("string").name(failure_column)),
                (
                    RowCheck(
                        failure_column,
                        EXACT_OVERFLOW,
                        {"source": "cohort", "measure": value_column, "output": "value"},
                    ),
                ),
            )
        )
    if numeric_type.is_floating():
        # Native binary64 reductions: a total or mean that leaves the finite range,
        # or one a bounding policy withheld, refuses instead of publishing an
        # infinity, NaN or incomplete reduction.
        failure_column = "failed_cohort_nonfinite"
        observed = joined._observed_value
        failed = joined.filter(
            complete
            & (
                joined._total_unrepresentable
                | joined._mean_unrepresentable
                | (observed.notnull() & ~float_is_finite(observed))
            )
        )
        checks.append(
            _Check(
                failed.aggregate(ibis._.count().cast("string").name(failure_column)),
                (
                    RowCheck(
                        failure_column,
                        FLOAT64_PRECISION,
                        {
                            "reason": "bound_overflow",
                            "source": "cohort",
                            "measure": value_column,
                            "output": "value",
                        },
                    ),
                ),
            )
        )
    return CompiledStudy(
        table=result,
        audit_table=study.audit_table,
        roles=roles,
        columns=columns,
        feature_cutoffs=study.feature_cutoffs,
        eligibility_cutoffs=study.eligibility_cutoffs,
        strategy=study.strategy,
        _anchors=study._anchors,
        _checks=tuple(checks),
        range_plans=study.range_plans,
    )

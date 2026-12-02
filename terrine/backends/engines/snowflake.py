"""Snowflake expression types and static module identity admission."""

from decimal import Decimal
from functools import reduce
from typing import Any, cast

import ibis
import ibis.expr.datatypes as dt
import ibis.expr.types as ir

from terrine.backends.capabilities import _CAPABILITY_UNAVAILABLE
from terrine.backends.dialect import Dialect, current_dialect
from terrine.backends.numeric import _checked_narrow_exact
from terrine.backends.registry import ENGINES, supported_engine_route
from terrine.backends.timestamps import _UNSUPPORTED, _epoch, native_day_start, native_local_day

# Sums and differences beyond 38 digits remain exact-overflow query errors.
_EXACT = dt.Decimal(38, 0)
_QUANTIZED = dt.Decimal(38, 9)
# The binary64 just below 1e29: even a 17-digit conversion stays below 10**29.
_QUANTIZED_LIMIT = 99999999999999973840964812800.0
# NUMBER products keep every fractional digit up to this scale.
_PRODUCT_SCALE = 12
# Explicit formatting retains all digits independently of session output formats.
_TEXT_FORMAT = "YYYY-MM-DD HH24:MI:SS.FF9"
_RADIX = 10


@ibis.udf.scalar.builtin(name="try_to_double", signature=((dt.string,), dt.float64))
def _try_double(text):
    """Snowflake binary64 from decimal text, correctly rounded (measured on halfway,
    subnormal and 19-digit near-halfway cases); NULL beyond binary64's range."""


@ibis.udf.scalar.builtin(
    name="convert_timezone",
    signature=((dt.string, dt.Timestamp(timezone="UTC")), dt.Timestamp(timezone="UTC")),
)
def _sf_in_zone(zone, timestamp):
    """A Snowflake TIMESTAMP_TZ re-expressed in a zone; the instant is unchanged."""


@ibis.udf.scalar.builtin(
    name="to_timestamp_ntz", signature=((dt.Timestamp(timezone="UTC"),), dt.timestamp)
)
def _sf_wall_clock(timestamp):
    """A Snowflake TIMESTAMP_TZ's wall clock in its own offset, as TIMESTAMP_NTZ."""


@ibis.udf.scalar.builtin(
    name="to_timestamp_tz", signature=((dt.timestamp,), dt.Timestamp(timezone="UTC"))
)
def _sf_instant(timestamp):
    """A TIMESTAMP_NTZ read in the session zone, which execution requires to be UTC."""


@ibis.udf.scalar.builtin(name="to_varchar", signature=((dt.timestamp, dt.string), dt.string))
def _sf_naive_text(timestamp, format):
    """A Snowflake TIMESTAMP_NTZ rendered in an explicit format."""


@ibis.udf.scalar.builtin(
    name="to_varchar", signature=((dt.Timestamp(timezone="UTC"), dt.string), dt.string)
)
def _sf_aware_text(timestamp, format):
    """A Snowflake TIMESTAMP_TZ or TIMESTAMP_LTZ rendered in an explicit format."""


class SnowflakeDialect(Dialect):
    __slots__ = ()
    has_native_asof = True
    operations = frozenset(
        {
            "exact_state",
            "quantize_float",
            "integer_quotient",
            "timestamp_is_finite",
            "utc_wall_clock",
            "utc_instant",
            "timestamp_text",
            "asof_join",
            "least",
            "greatest",
            "integer_sequence",
        }
    )

    def exact_type(self) -> dt.DataType:
        return _EXACT

    def binary64(self, text: ir.StringValue) -> ir.FloatingValue:
        return cast(ir.FloatingValue, _try_double(text))

    def quantize_float(self, value: ir.FloatingValue) -> ir.DecimalValue:
        """Clamp inside the scale-9 domain and let Snowflake round once to scale 9.

        Snowflake inlines every reference to a projected column while compiling,
        and the portable rounding references its input about nine times; stacked
        windows then multiply that into minutes of compilation. Clamping the
        admitted boundary ``1e29`` to the binary64 below it moves it by under
        ``2e-16`` relative, inside the quantization bound.
        """
        upper = ibis.literal(_QUANTIZED_LIMIT, type=dt.float64)
        lower = ibis.literal(-_QUANTIZED_LIMIT, type=dt.float64)
        clamped = ibis.greatest(ibis.least(value, upper), lower)
        return cast(ir.DecimalValue, clamped.cast(_QUANTIZED))

    def wide_type(self) -> dt.DataType:
        return _EXACT

    def wide_quotient(self, value: ir.Value, divisor: ir.Value) -> ir.Value:
        # Division rounds to six fractional digits: remove the remainder,
        # whose sign follows the dividend, so the quotient is exact.
        magnitude = cast(ir.NumericValue, value)
        exact = magnitude - magnitude % cast(ir.NumericValue, divisor)
        return (exact / cast(ir.NumericValue, divisor)).cast(_EXACT)

    def exact_sum(self, value: ir.Value, *, admitted: bool = False) -> ir.Value:
        # Keep NUMBER(38, 0); Ibis otherwise widens the scale and types later
        # fills and comparisons as NUMBER(38, 2).
        return super().exact_sum(value, admitted=admitted)

    def exact_subtract(self, left: ir.Value, right: ir.Value) -> ir.Value:
        return super().exact_subtract(left, right)

    def truncating_quotient(
        self, value: ir.IntegerValue, divisor: int | ir.IntegerValue
    ) -> ir.IntegerValue:
        # Remove the signed remainder before Snowflake's rounded division.
        quotient = (value - value % divisor) / divisor
        return cast(ir.IntegerValue, cast(ir.IntegerValue, quotient).cast(dt.int64))

    def timestamp_is_finite(self, value: ir.TimestampValue) -> ir.BooleanValue:
        return cast(ir.BooleanValue, ibis.literal(True))

    def timestamp_extremes(
        self, dtype: dt.Timestamp
    ) -> tuple[ir.TimestampScalar, ir.TimestampScalar]:
        digits = dtype.scale if dtype.scale is not None else 9
        high = "9999-12-31 23:59:59." + "9" * digits
        return (
            cast(ir.TimestampScalar, ibis.literal("0001-01-01 00:00:00").cast(dtype)),
            cast(ir.TimestampScalar, ibis.literal(high).cast(dtype)),
        )

    def utc_wall_clock(self, value: ir.Value) -> ir.TimestampValue:
        # A naive value already is its UTC wall clock. An aware value's plain cast
        # keeps its stored offset, so it is re-expressed in UTC first.
        if cast(dt.Timestamp, value.type()).timezone is None:
            return cast(ir.TimestampValue, value)
        return cast(ir.TimestampValue, _sf_wall_clock(_sf_in_zone("UTC", value)))

    def utc_instant(self, value: ir.Value) -> ir.TimestampValue:
        if cast(dt.Timestamp, value.type()).timezone == "UTC":
            return cast(ir.TimestampValue, value)
        return cast(ir.TimestampValue, _sf_instant(value))

    def local_day(
        self, timestamp: ir.TimestampValue, offset_minutes: int
    ) -> tuple[ir.DateValue, ir.TimestampValue]:
        return native_local_day(self, timestamp, offset_minutes)

    def day_start(self, timestamp: ir.TimestampValue, offset_minutes: int) -> ir.TimestampValue:
        return native_day_start(self, timestamp, offset_minutes)

    def timestamp_text(self, value: ir.TimestampValue) -> ir.StringValue:
        if cast(dt.Timestamp, value.type()).timezone is None:
            return cast(ir.StringValue, _sf_naive_text(value, _TEXT_FORMAT))
        return cast(ir.StringValue, _sf_aware_text(value, _TEXT_FORMAT + " TZHTZM"))

    def timestamp_parts(
        self, value: ir.TimestampValue
    ) -> tuple[ir.IntegerValue, ir.IntegerValue, ir.IntegerValue]:
        """Split exact NUMBER(38, 0) epoch nanoseconds into seconds and signed remainder."""
        dtype = value.type()
        if not isinstance(dtype, dt.Timestamp):
            raise _UNSUPPORTED.error(dtype=str(dtype))
        coefficient = value.delta(_epoch(dtype), unit="nanosecond")
        seconds = self.truncating_quotient(coefficient, 10**9)
        nanos = cast(ir.IntegerValue, (coefficient - seconds * 10**9).cast(dt.int64))
        rank = value.isnull().ifelse(ibis.null(dt.int64), ibis.literal(0, type=dt.int64))
        return cast(ir.IntegerValue, rank), seconds, nanos

    def timestamp_order_key(self, value: ir.TimestampValue) -> ir.Value:
        dtype = value.type()
        if not isinstance(dtype, dt.Timestamp):
            raise _UNSUPPORTED.error(dtype=str(dtype))
        return value

    def narrow_exact(
        self, coefficient: ir.Value, scale: int, target: str | dt.DataType
    ) -> ir.Value:
        """Scale an in-range coefficient by an exact NUMBER product.

        The portable text rendering reads the coefficient dozens of times, and
        Snowflake recompiles the expression behind every copy. NUMBER products
        are exact while their scale stays within Snowflake's 12-digit product
        scale, and ``coefficient · 10**-scale`` has at most 38 digits.
        """
        target_type = dt.dtype(target)
        if (
            not isinstance(target_type, dt.Decimal)
            or target_type.precision is None
            or scale > _PRODUCT_SCALE
        ):
            return _checked_narrow_exact(coefficient, scale, target_type)
        largest = 10**target_type.precision - 1
        lower = ibis.literal(str(-largest)).cast(coefficient.type())
        upper = ibis.literal(str(largest)).cast(coefficient.type())
        fits = (coefficient >= lower) & (coefficient <= upper)
        unit = ibis.literal(str(Decimal(1).scaleb(-scale))).cast(dt.Decimal(38, scale))
        value = cast(ir.NumericValue, coefficient) * cast(ir.NumericValue, unit)
        return fits.ifelse(value, ibis.null(target_type)).cast(target_type)

    def asof_join(
        self,
        left: ibis.Table,
        right: ibis.Table,
        *,
        left_unit: str,
        left_key: str,
        right_unit: str,
        right_key: str,
        inclusive: bool,
    ) -> ibis.Table:
        on = left[left_key] >= right[right_key] if inclusive else left[left_key] > right[right_key]
        return left.asof_join(right, on=on, predicates=[left[left_unit] == right[right_unit]])

    def integer_sequence(self, stop: int, name: str) -> ibis.Table:
        """Use decimal digits: native range unnesting has an invalid alias column list."""
        digits = ibis.union(
            *(ibis.literal(digit, type="int64").name("digit").as_table() for digit in range(_RADIX))
        )
        places = len(str(max(stop - 1, 0)))
        table = reduce(
            lambda joined, place: joined.cross_join(
                digits.select(**{f"digit_{place}": digits.digit})
            ),
            range(1, places),
            digits.select(digit_0=digits.digit),
        )
        ordinal = reduce(
            lambda total, place: total + table[f"digit_{place}"] * _RADIX**place,
            range(1, places),
            table.digit_0,
        )
        sequence = table.select(**{name: ordinal.cast("int64")})
        return sequence.filter(sequence[name] < stop)

    def supports_exact_prefix(self, backend_name: str) -> bool:
        return backend_name == self.name and current_dialect().name == backend_name


def identify(con: Any) -> None:
    """Module identity is the existing evidence; no server query is required."""
    if type(con).__module__ != ENGINES["snowflake"].ibis_module:
        raise _CAPABILITY_UNAVAILABLE.error(
            backend=str(getattr(con, "name", type(con).__name__)).casefold(),
            operation="query",
            status="unverified",
            route=supported_engine_route("query"),
        )

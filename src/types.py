import decimal
from abc import ABC, abstractmethod
from datetime import datetime, timedelta
from operator import attrgetter

from .utils import ArithAlphanumeric, ArithUUID, Unknown, dataclass

DbPath = tuple[str, ...]
DbKey = int | str | bytes | ArithUUID | ArithAlphanumeric
DbTime = datetime


# Defaults used when a type name carries no precision, e.g. TIMESTAMP or FLOAT
DEFAULT_DATETIME_PRECISION = 6
DEFAULT_NUMERIC_PRECISION = 24


# ---------------------------------------------------------------------------------------------
# Type registry
#
# Every ColType declares, as class attributes / classmethods, everything the engine needs:
#   norm_key        How values are normalized to a string before hashing. The dialect dispatches
#                   to `normalize_<norm_key>()` when it has one (timestamp/number/uuid/boolean/
#                   string), otherwise to the YAML template `normalization.<norm_key>`.
#                   None = plain `to_string()`.
#   compat_accepts  Classes the *other* side's column must be an instance of when this type is
#                   on side 1 (checked in HashDiffer). None = no check.
#   reconcile()     Adjusts both sides to a mutually comparable form (e.g. lowest precision).
#   from_type_args() Builds an instance from the arguments of a native type name, e.g.
#                   NUMBER(12,2) -> (12, 2) (None = not constructible -> unsupported type).
#
# Types registered with @register_type can be referenced by name in dialect YAML
# (`type_classes` / `type_regexps`). Adding a datatype = one subclass here + YAML entries.
# ---------------------------------------------------------------------------------------------
TYPE_REGISTRY: dict[str, type["ColType"]] = {}
# The dialect dispatches to normalize_<norm_key>(), so these would hit the dispatcher itself
_RESERVED_NORM_KEYS = frozenset({"value_by_type", "by_template"})


def register_type(cls_or_name=None):
    """Register a ColType so dialect YAML can reference it by name (defaults to the class name)."""

    def deco(cls):
        name = cls_or_name if isinstance(cls_or_name, str) else cls.__name__
        if cls.norm_key in _RESERVED_NORM_KEYS:
            raise ValueError(f"{cls.__name__}.norm_key `{cls.norm_key}` is reserved")
        if name in TYPE_REGISTRY and TYPE_REGISTRY[name] is not cls:
            raise ValueError(f"ColType name `{name}` is already registered to {TYPE_REGISTRY[name]}")
        TYPE_REGISTRY[name] = cls
        return cls

    if isinstance(cls_or_name, type):
        return deco(cls_or_name)
    return deco


class ColType:
    norm_key: str | None = None
    compat_accepts: tuple[type, ...] | None = None

    @classmethod
    def from_type_args(cls, dialect, args=()):
        """Build an instance from the integer arguments of a native type name.

        `args` holds the parenthesised arguments in order, e.g. NUMBER(12,2) -> (12, 2); a non-integer
        argument (Oracle NUMBER(*,0), VARCHAR2(100 BYTE)) is None or its leading integer.
        Return None if this type can't be built from a type name.
        """
        return

    def reconcile(self, other: "ColType") -> tuple["ColType", "ColType"]:
        "Return (self, other) adjusted to a mutually comparable form. Default: unchanged."
        return self, other


class IKey(ABC):
    "Interface for ColType, for using a column as a key in table."

    @property
    @abstractmethod
    def python_type(self) -> type:
        "Return the equivalent Python type of the key"

    def make_value(self, value):
        return self.python_type(value)

    def next_value(self, value):
        """Return the next value to serve as an exclusive upper bound.
        Default implementation adds 1 (works for int, decimal, uuid, alphanum).
        """
        return value + 1


@dataclass
class PrecisionType(ColType):
    precision: int
    rounds: bool | Unknown = Unknown

    def reconcile(self, other):
        # Both sides take the lowest precision (and its rounding mode)
        lowest = min(self, other, key=attrgetter("precision"))
        return (
            self.replace(precision=lowest.precision, rounds=lowest.rounds),
            other.replace(precision=lowest.precision, rounds=lowest.rounds),
        )


@register_type
class Boolean(ColType):
    precision = 0
    norm_key = "boolean"

    @classmethod
    def from_type_args(cls, dialect, args=()):
        return cls()

    def reconcile(self, other):
        return _reconcile_numeric(self, other)


class TemporalType(PrecisionType, IKey):
    norm_key = "timestamp"
    default_precision = DEFAULT_DATETIME_PRECISION

    @property
    def python_type(self) -> type:
        return datetime

    @classmethod
    def from_type_args(cls, dialect, args=()):
        # TIMESTAMP(3) -> 3 fractional digits; no argument -> DEFAULT_DATETIME_PRECISION
        precision = args[0] if args and args[0] is not None else cls.default_precision
        return cls(precision=precision, rounds=dialect.ROUNDS_ON_PREC_LOSS)

    def make_value(self, value):
        if isinstance(value, str):
            value = datetime.fromisoformat(value)
        if isinstance(value, datetime):
            return value.replace(hour=0, minute=0, second=0, microsecond=0)
        raise TypeError(f"Cannot convert value of type {type(value)} to datetime")

    def next_value(self, value):
        return value + timedelta(days=1)


@register_type
class Timestamp(TemporalType):
    pass


@register_type
class TimestampTZ(TemporalType):
    pass


@register_type
class Datetime(TemporalType):
    pass


@register_type
class Date(TemporalType):
    default_precision = 0  # a plain DATE has no fractional seconds


@dataclass
class NumericType(ColType):
    # 'precision' signifies how many fractional digits (after the dot) we want to compare
    precision: int

    def reconcile(self, other):
        return _reconcile_numeric(self, other)


def _reconcile_numeric(col1, col2):
    # Only the side(s) with higher precision are lowered; rounding mode is untouched
    lowest = min(col1, col2, key=attrgetter("precision"))
    if lowest.precision != col1.precision:
        col1 = col1.replace(precision=lowest.precision)
    if lowest.precision != col2.precision:
        col2 = col2.replace(precision=lowest.precision)
    return col1, col2


class FractionalType(NumericType):
    norm_key = "number"


@register_type
class Float(FractionalType):
    python_type = float

    @classmethod
    def from_type_args(cls, dialect, args=()):
        # FLOAT(p): p is the binary precision; no argument -> DEFAULT_NUMERIC_PRECISION
        binary_precision = args[0] if args and args[0] is not None else DEFAULT_NUMERIC_PRECISION
        return cls(precision=dialect._convert_db_precision_to_digits(binary_precision))


@register_type
class Decimal(FractionalType, IKey):  # Snowflake may use Decimal as a key
    """Fixed-point number. `precision` is the number of fractional digits compared.

    precision=None marks an unscaled column (datatype Oracle NUMBER / PostgreSQL numeric without a
    declared scale). It is a marker only: HashDiffer warns and compares it with 0 fractional digits. To
    compare decimals, declare a scale in the datatype on both sides (NUMBER(12,2) / numeric(12,2)).
    """

    precision: int | None

    @property
    def python_type(self) -> type:
        if self.precision == 0 or self.precision is None:
            return int
        return decimal.Decimal

    @classmethod
    def from_type_args(cls, dialect, args=()):
        # NUMBER(12,2) -> scale 2; NUMBER(10) / NUMBER(*,0) -> 0; plain NUMBER / numeric -> None (unscaled)
        if not args:
            return cls(precision=None)
        if len(args) == 1:
            return cls(precision=0)
        return cls(precision=args[1] if args[1] is not None else 0)


@dataclass
class StringType(ColType):
    python_type = str
    norm_key = "string"


@register_type
class ColType_UUID(ColType, IKey):
    python_type = ArithUUID
    norm_key = "uuid"


class ColType_Alphanum(ColType, IKey):
    python_type = ArithAlphanumeric


@register_type
class Native_UUID(ColType_UUID):
    @classmethod
    def from_type_args(cls, dialect, args=()):
        return cls()


@register_type
class String_UUID(ColType_UUID, StringType):
    pass


class String_Alphanum(ColType_Alphanum, StringType):
    def make_value(self, value):
        return self.python_type(value)


class String_VaryingAlphanum(String_Alphanum):
    pass


@register_type
@dataclass
class Text(StringType):
    """A string column as mapped in dialect YAML. TableSegment turns it into String_VaryingAlphanum, which
    hashes the same way and can also serve as a bisection key."""

    @classmethod
    def from_type_args(cls, dialect, args=()):
        return cls()


@register_type
@dataclass
class Integer(NumericType, IKey):
    precision: int = 0
    python_type: type = int

    def __post_init__(self):
        assert self.precision == 0

    @classmethod
    def from_type_args(cls, dialect, args=()):
        return cls()


@dataclass
class UnknownColType(ColType):
    """A datatype the dialect doesn't map. TableSegment rejects it."""

    text: str


# Compatibility groups: when a column of this type is on side 1, side 2 must be one of these.
# Assigned after all classes exist; subclasses inherit through the MRO (e.g. String_UUID -> UUID rule).
PrecisionType.compat_accepts = (PrecisionType,)
NumericType.compat_accepts = (NumericType, Boolean)
Boolean.compat_accepts = (NumericType, Boolean)
ColType_UUID.compat_accepts = (ColType_UUID,)
StringType.compat_accepts = (StringType,)

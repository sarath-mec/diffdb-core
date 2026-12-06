# diffdb/databases/yaml_dialect.py
"""Declarative YAML-based SQL Dialect loader for diffdb.

Enables configuring database datatypes, value normalization, checksum formulas,
and SQL syntax using human-readable YAML files instead of Python class hierarchies.
"""

import copy
import math
import re
import string
from pathlib import Path
from typing import Any
from uuid import UUID

import yaml

from ..types import (
    TYPE_REGISTRY,
    Boolean,
    ColType,
    ColType_UUID,
    DbTime,
    FractionalType,
    StringType,
    TemporalType,
    UnknownColType,
)

# md5_as_int keeps the last 15 hex digits (60 bits) of the MD5, so a sum() of them never overflows 64 bits
CHECKSUM_HEXDIGITS = 15
CHECKSUM_MASK = 2 ** (CHECKSUM_HEXDIGITS * 4) - 1

# Type classes that dialect YAML may reference by name. This is the live registry from
# diffdb/types.py, so types registered with @register_type are picked up automatically.
TYPE_NAME_TO_CLASS: dict[str, type[ColType]] = TYPE_REGISTRY

# norm_keys handled by a dedicated normalize_<key>() method; any other registered norm_key is
# normalized with the YAML template `normalization.<norm_key>` ({value}, {precision}).
DEDICATED_NORM_KEYS = frozenset({"timestamp", "number", "uuid", "boolean", "string"})


def template_norm_keys() -> set[str]:
    """norm_keys of registered types that are normalized purely from a YAML template."""
    return {c.norm_key for c in TYPE_REGISTRY.values() if c.norm_key and c.norm_key not in DEDICATED_NORM_KEYS}

DIALECTS_DIR = Path(__file__).parent / "dialects"

# NAME(args) SUFFIX -- a suffix is only allowed after the parentheses, so multi-word names such as
# 'double precision' stay whole while 'TIMESTAMP(3) WITH TIME ZONE' splits into name/args/suffix.
_TYPE_NAME_RE = re.compile(
    r"^\s*(?P<name>[A-Za-z_][\w ]*?)\s*(?:\((?P<args>[^()]*)\)\s*(?P<suffix>[A-Za-z_][\w ]*?)?)?\s*$"
)


# type_classes value: "Class" or "Class(args)", where args are defaults used when the type name has none
_CLASS_SPEC_RE = re.compile(r"^\s*(?P<cls>\w+)\s*(?:\((?P<args>[^()]*)\))?\s*$")


def _parse_class_spec(spec) -> tuple[type[ColType] | None, tuple]:
    """'Float(53)' -> (Float, (53,)); unknown class -> (None, ())."""
    m = _CLASS_SPEC_RE.match(spec) if isinstance(spec, str) else None
    if not m:
        return None, ()
    args = tuple(_leading_int(a) for a in m["args"].split(",")) if m["args"] else ()
    return TYPE_NAME_TO_CLASS.get(m["cls"]), args


def _type_key(type_name: str) -> str:
    """Normalize a type name for lookup: lower case, single spaces."""
    return " ".join(type_name.lower().split())


def _leading_int(arg: str) -> int | None:
    """'12' -> 12, '100 BYTE' -> 100, '*' -> None."""
    m = re.match(r"\s*(\d+)", arg)
    return int(m.group(1)) if m else None

# --- YAML schema: allowed keys and the placeholders each template may reference ---
TOP_LEVEL_KEYS = {
    "name", "extends", "abstract", "hash_charset",
    "syntax", "capabilities", "type_classes", "type_regexps", "normalization",
}
SYNTAX_PLACEHOLDERS: dict[str, set[str] | None] = {
    # None = plain value (not a .format() template)
    "quote_char": None, "concat": None,
    "set_timezone_to_utc": None, "float_precision_offset": None,
    "to_string": {"value"},
    "coalesce": {"value", "default"},
    "timestamp_literal": {"iso", "iso_space"},
}
CAPABILITY_KEYS = {"rounds_on_prec_loss"}
TIMESTAMP_TEMPLATES = (
    "timestamp_rounded",
    "timestamp_zero_precision",
    "timestamp_six_precision",
    "timestamp_precision",
    "timestamp_unrounded",
)
NORMALIZATION_PLACEHOLDERS: dict[str, set[str]] = {
    "md5_as_int": {"s", "CHECKSUM_MASK"},
    "hash_charset_wrap": {"s", "charset"},
    "number": {"value", "precision", "format_str"},
    "boolean": {"value"},
    "uuid": {"value"},
    **{k: {"value", "precision"} for k in TIMESTAMP_TEMPLATES},
}
REQUIRED_NORMALIZATION = ("md5_as_int", "number", "boolean", "uuid")


class DialectConfigError(ValueError):
    """Raised when a dialect YAML is malformed."""


def _placeholders(template: str) -> set[str]:
    return {field for _, field, _, _ in string.Formatter().parse(template) if field}


def validate_dialect_config(config: dict[str, Any]) -> None:
    """Validate a merged dialect config; raise DialectConfigError listing every problem found."""
    name = config.get("name", "Unknown")
    errors: list[str] = []

    def check_section_keys(section: str, allowed) -> dict:
        value = config.get(section) or {}
        if not isinstance(value, dict):
            errors.append(f"`{section}` must be a mapping")
            return {}
        if allowed is not None:
            errors.extend(f"unknown key `{section}.{k}`" for k in value if k not in allowed)
        return value

    def check_template(path: str, tmpl, allowed: set[str]) -> None:
        if tmpl is None:
            return
        if not isinstance(tmpl, str):
            errors.append(f"`{path}` must be a string")
            return
        try:
            unknown = _placeholders(tmpl) - allowed
        except ValueError as e:
            errors.append(f"`{path}` is not a valid template: {e}")
            return
        if unknown:
            errors.append(f"`{path}` uses unknown placeholder(s) {sorted(unknown)}; allowed: {sorted(allowed)}")

    errors.extend(f"unknown top-level key `{k}`" for k in config if k not in TOP_LEVEL_KEYS)

    for key, tmpl in check_section_keys("syntax", SYNTAX_PLACEHOLDERS).items():
        allowed = SYNTAX_PLACEHOLDERS.get(key)
        if allowed is not None:
            check_template(f"syntax.{key}", tmpl, allowed)

    check_section_keys("capabilities", CAPABILITY_KEYS)

    for type_name, cls_spec in check_section_keys("type_classes", None).items():
        if _parse_class_spec(cls_spec)[0] is None:
            errors.append(f"`type_classes.{type_name}`: unknown type class `{cls_spec}`; known: {sorted(TYPE_NAME_TO_CLASS)}")
    for pattern, regex_cfg in check_section_keys("type_regexps", None).items():
        if not isinstance(regex_cfg, dict) or regex_cfg.get("type") not in TYPE_NAME_TO_CLASS:
            errors.append(f"`type_regexps['{pattern}']`: unknown or missing type class")
            continue
        try:
            re.compile(pattern)
        except re.error as e:
            errors.append(f"`type_regexps['{pattern}']`: invalid regex: {e}")

    norm_placeholders = {**NORMALIZATION_PLACEHOLDERS, **{k: {"value", "precision"} for k in template_norm_keys()}}
    normalization = check_section_keys("normalization", norm_placeholders)
    for key, tmpl in normalization.items():
        if key in norm_placeholders:
            check_template(f"normalization.{key}", tmpl, norm_placeholders[key])
    if not config.get("abstract"):
        errors.extend(f"missing required template `normalization.{k}`" for k in REQUIRED_NORMALIZATION if k not in normalization)
        if not any(k in normalization for k in TIMESTAMP_TEMPLATES):
            errors.append(f"missing a timestamp template (one of {list(TIMESTAMP_TEMPLATES)})")

    if errors:
        raise DialectConfigError(f"Invalid dialect config `{name}`:\n  - " + "\n  - ".join(errors))


def deep_merge(base: dict, override: dict) -> dict:
    """Recursively merges override dictionary into base dictionary."""
    result = copy.deepcopy(base)
    for k, v in override.items():
        if k in result and isinstance(result[k], dict) and isinstance(v, dict):
            result[k] = deep_merge(result[k], v)
        else:
            result[k] = copy.deepcopy(v)
    return result


class YamlDialect:
    """Dialect fully driven by a declarative YAML configuration."""

    def __init__(self, config: dict[str, Any]):
        validate_dialect_config(config)
        self.raw_config = config
        self.name: str = config.get("name", "Unknown")
        self.abstract: bool = bool(config.get("abstract", False))

        # Syntax configuration
        syntax = config.get("syntax", {})
        self.syntax_config = syntax
        self.quote_char: str = syntax.get("quote_char", '"')
        self.concat_op: str = syntax.get("concat", " || ")
        self.to_string_tmpl: str = syntax.get("to_string", "cast({value} as varchar)")
        self.coalesce_tmpl: str = syntax.get("coalesce", "coalesce({value}, {default})")
        self.hash_charset: str | None = config.get("hash_charset")
        self.set_timezone_sql: str | None = syntax.get("set_timezone_to_utc")
        self.timestamp_literal_tmpl: str = syntax.get("timestamp_literal", "'{iso}'")
        self.float_precision_offset: int = int(syntax.get("float_precision_offset", 0))

        # Capabilities
        caps = config.get("capabilities", {})
        self.ROUNDS_ON_PREC_LOSS: bool = bool(caps.get("rounds_on_prec_loss", True))

        # Normalization configuration
        self.norm_templates: dict[str, str] = config.get("normalization", {})

        # Type mapping configuration: native type name (case/whitespace-normalized) -> (ColType class, default args)
        self.TYPE_CLASSES: dict[str, tuple[type[ColType], tuple]] = {
            _type_key(type_name): _parse_class_spec(cls_spec) for type_name, cls_spec in config.get("type_classes", {}).items()
        }
        self._parsed_types: dict[str, ColType] = {}  # parse_type() cache

        # Type regexes
        self.type_regexps: list[tuple[re.Pattern, type[ColType], dict]] = []
        for pattern_str, regex_cfg in config.get("type_regexps", {}).items():
            target_class = TYPE_NAME_TO_CLASS.get(regex_cfg.get("type"))
            if target_class:
                self.type_regexps.append((re.compile(pattern_str, re.IGNORECASE), target_class, regex_cfg))

    @classmethod
    def load(cls, name_or_path: str | Path) -> "YamlDialect":
        """Loads a YamlDialect by name (e.g. 'oracle') or absolute/relative file path."""
        path = Path(name_or_path)
        if not path.is_file():
            if not str(name_or_path).endswith(".yaml"):
                path = DIALECTS_DIR / f"{name_or_path}.yaml"
            else:
                path = DIALECTS_DIR / name_or_path

        if not path.exists():
            raise FileNotFoundError(f"Dialect YAML configuration not found: {path}")

        with open(path, "r", encoding="utf-8") as f:
            cfg = yaml.safe_load(f) or {}

        # type_classes lookups ignore case and spacing, so merge on the normalized name: a child's `DATE`
        # must replace its parent's `date` instead of sitting next to it
        if isinstance(cfg.get("type_classes"), dict):
            cfg["type_classes"] = {_type_key(str(k)): v for k, v in cfg["type_classes"].items()}

        # Handle inheritance (extends). `abstract` describes this file only and is never inherited.
        if cfg.get("extends"):
            is_abstract = bool(cfg.get("abstract", False))
            base_dialect = cls.load(cfg["extends"])
            cfg = deep_merge(base_dialect.raw_config, cfg)
            cfg["abstract"] = is_abstract

        return cls(cfg)

    def quote(self, s: str) -> str:
        return f"{self.quote_char}{s}{self.quote_char}"

    def to_string(self, s: str) -> str:
        return self.to_string_tmpl.format(value=s)

    def concat(self, items: list[str]) -> str:
        assert len(items) > 1, items
        if self.concat_op.strip() == "concat":
            joined = ", ".join(items)
            return f"concat({joined})"
        joined = f" {self.concat_op} ".join(items)
        return f"({joined})"

    def timestamp_value(self, t: DbTime) -> str:
        return self.timestamp_literal_tmpl.format(iso=t.isoformat(), iso_space=t.isoformat(" "))

    def uuid_value(self, u: UUID) -> str:
        return f"'{u}'"

    def set_timezone_to_utc(self) -> str:
        if self.set_timezone_sql:
            return self.set_timezone_sql
        raise NotImplementedError(f"Database '{self.name}' does not allow setting timezone.")

    # --- Type Parsing ---

    def _convert_db_precision_to_digits(self, p: int) -> int:
        digits = math.floor(math.log10(2**p))
        return digits + self.float_precision_offset

    def parse_type(self, type_str: str) -> ColType:
        """Turn a native type name into a diffdb ColType, e.g. 'NUMBER(12,2)' -> Decimal(precision=2).

        1. `type_regexps` are tried on the full name, in file order (first match wins).
        2. Otherwise the name is split as NAME(args) SUFFIX, e.g. 'TIMESTAMP(3) WITH TIME ZONE',
           'character varying(100)', 'double precision'. "NAME SUFFIX" is looked up in `type_classes`
           (case- and whitespace-insensitive) and the class builds itself from the integer args.
        Returns UnknownColType for names that are not mapped (TableSegment rejects those).
        """
        cached = self._parsed_types.get(type_str)
        if cached is None:
            cached = self._parsed_types[type_str] = self._parse_type(type_str)
        return cached

    def _parse_type(self, type_str: str) -> ColType:
        for pattern, cls, cfg in self.type_regexps:
            m = pattern.search(type_str)
            if m:
                if cfg.get("has_precision") and m.groups():
                    return cls(precision=int(m.group(1)), rounds=self.ROUNDS_ON_PREC_LOSS)
                if cfg.get("has_scale") and len(m.groups()) >= 2:
                    return cls(precision=int(m.group(2)))
                return cls()

        m = _TYPE_NAME_RE.match(type_str)
        if not m:
            return UnknownColType(type_str)
        cls, default_args = self.TYPE_CLASSES.get(_type_key(f"{m['name']} {m['suffix'] or ''}"), (None, ()))
        if cls is None:
            return UnknownColType(type_str)
        args = tuple(_leading_int(a) for a in m["args"].split(",")) if m["args"] else default_args
        coltype = cls.from_type_args(self, args)
        return coltype if coltype is not None else UnknownColType(type_str)

    # --- Normalization and MD5 ---

    def coalesce(self, value: str, default: str = "'<null>'") -> str:
        return self.coalesce_tmpl.format(value=value, default=default)

    def md5_as_int(self, s: str) -> str:
        tmpl = self.norm_templates.get("md5_as_int")
        if not tmpl:
            raise NotImplementedError(f"md5_as_int not configured for dialect {self.name}")
        hash_charset = self.hash_charset
        if hash_charset:
            wrap = self.norm_templates.get("hash_charset_wrap")
            if not wrap:
                raise NotImplementedError(
                    f"hash_charset={hash_charset!r} is set but dialect {self.name} has no `normalization.hash_charset_wrap`"
                )
            s = wrap.format(s=s, charset=hash_charset)
        return tmpl.format(s=s, CHECKSUM_MASK=CHECKSUM_MASK)

    def normalize_value_by_type(self, value: str, coltype: ColType) -> str:
        """SQL that renders `value` as the canonical string that is compared and hashed.

        Dispatches on `coltype.norm_key` (see the type registry in diffdb/types.py):

            "timestamp" -> normalize_timestamp()    (TemporalType)
            "number"    -> normalize_number()       (FractionalType)
            "uuid"      -> normalize_uuid()         (ColType_UUID)
            "boolean"   -> normalize_boolean()      (Boolean)
            "string"    -> normalize_string()       (StringType)
            other key   -> normalize_by_template()  (types added without a dedicated method)
            None        -> to_string()              (Integer, unknown types)
        """
        norm_key = coltype.norm_key
        if norm_key is None:
            return self.to_string(value)
        method = getattr(self, f"normalize_{norm_key}", None)
        if method is not None:
            return method(value, coltype)
        return self.normalize_by_template(norm_key, value, coltype)

    def normalize_timestamp(self, value: str, coltype: TemporalType) -> str:
        """'YYYY-MM-DD HH:MI:SS.FFFFFF', cut (or rounded, if coltype.rounds) to coltype.precision digits."""
        precision = getattr(coltype, "precision", 6)
        rounds = getattr(coltype, "rounds", False)

        if rounds and "timestamp_rounded" in self.norm_templates:
            return self.norm_templates["timestamp_rounded"].format(value=value, precision=precision)

        if precision == 0 and "timestamp_zero_precision" in self.norm_templates:
            return self.norm_templates["timestamp_zero_precision"].format(value=value, precision=precision)

        if precision == 6 and "timestamp_six_precision" in self.norm_templates:
            return self.norm_templates["timestamp_six_precision"].format(value=value, precision=precision)

        if "timestamp_precision" in self.norm_templates:
            return self.norm_templates["timestamp_precision"].format(value=value, precision=precision)

        if "timestamp_unrounded" in self.norm_templates:
            return self.norm_templates["timestamp_unrounded"].format(value=value, precision=precision)

        return self.to_string(value)

    def normalize_number(self, value: str, coltype: FractionalType) -> str:
        """'I.P': at least one integer digit, exactly coltype.precision fractional digits, no dot if 0."""
        precision = getattr(coltype, "precision", 0)
        if precision is None:
            precision = 0  # unscaled Decimal; TableSegment rejects these, so only reached by direct calls
        tmpl = self.norm_templates.get("number")
        if tmpl:
            format_str = ""
            if "format_str" in _placeholders(tmpl):
                # Oracle-style FM number mask: up to 38 digits with `precision` fractional digits
                format_str = "FM" + "9" * (38 - precision)
                if precision:
                    format_str += "0." + "9" * (precision - 1) + "0"
            return tmpl.format(value=value, precision=precision, format_str=format_str)
        return self.to_string(value)

    def normalize_boolean(self, value: str, _coltype: Boolean) -> str:
        """'1' / '0'."""
        tmpl = self.norm_templates.get("boolean")
        if tmpl:
            return tmpl.format(value=value)
        return self.to_string(f"cast({value} as int)")

    def normalize_uuid(self, value: str, coltype: ColType_UUID) -> str:
        tmpl = self.norm_templates.get("uuid")
        if tmpl:
            return tmpl.format(value=value)
        return f"CAST(TRIM({value}) AS VARCHAR(36))"

    def normalize_string(self, value: str, _coltype: StringType) -> str:
        """Strings are hashed as-is."""
        return value

    def normalize_by_template(self, norm_key: str, value: str, coltype: ColType) -> str:
        tmpl = self.norm_templates.get(norm_key)
        if not tmpl:
            raise NotImplementedError(f"Dialect {self.name} has no `normalization.{norm_key}` template for type {coltype}")
        return tmpl.format(value=value, precision=getattr(coltype, "precision", None))

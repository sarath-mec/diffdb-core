import threading
from collections.abc import (
    Hashable,
)
from dataclasses import dataclass as _std_dataclass
from dataclasses import field
from dataclasses import replace as _std_replace
from typing import (
    Any,
)
from weakref import ref


def dataclass(*args, **kwargs):
    def decorator(cls):
        c = _std_dataclass(cls, **kwargs)
        if not hasattr(c, "replace"):
            c.replace = lambda self, **kw: _std_replace(self, **kw)
        if not hasattr(c, "new"):
            c.new = lambda self, **kw: _std_replace(self, **kw)
        if not hasattr(c, "asdict"):
            c.asdict = lambda self: {f: getattr(self, f) for f in self.__dataclass_fields__} if hasattr(self, "__dataclass_fields__") else dict(self.__dict__)
        return c
    if args:
        return decorator(args[0])
    return decorator


# -- Typing & Common --

try:
    from typing import Self
except ImportError:
    Self = Any


class WeakCache:
    def __init__(self):
        self._cache = {}
        self._lock = threading.Lock()

    def _hashable_key(self, k: dict | Hashable) -> Hashable:
        if isinstance(k, dict):
            return tuple(sorted(k.items(), key=lambda x: x[0]))
        return k

    def add(self, key: dict | Hashable, value: Any):
        key = self._hashable_key(key)
        with self._lock:
            self._cache[key] = ref(value)

    def get(self, key: dict | Hashable) -> Any:
        key = self._hashable_key(key)
        with self._lock:
            value = self._cache[key]()
            if value is None:
                del self._cache[key]
                raise KeyError(f"Key {key} not found, or no longer a valid reference")
        return value


def strict_zip(*args):
    """Zip sequences together, raising ValueError if lengths do not match."""
    lens = list(map(len, args))
    if len(set(lens)) != 1:
        raise ValueError(f"Mismatching lengths in arguments to strict_zip: {lens}")
    return zip(*args)


# -- Alphanumerics, Numbers, and Geometry --

from .geometry import (
    ArithAlphanumeric,
    ArithString,
    ArithUUID,
    Vector,
    alphanums,
    alphanums_to_numbers,
    alphanumToNumber,
    justify_alphanums,
    numberToAlphanum,
    split_space,
)


class UnknownMeta(type):
    def __instancecheck__(self, instance):
        return instance is Unknown

    def __repr__(self):
        return "Unknown"


class Unknown(metaclass=UnknownMeta):
    def __nonzero__(self):
        raise TypeError()

    def __new__(cls, *args, **kwargs):
        raise RuntimeError("Unknown is a singleton")


__all__ = [
    "ArithAlphanumeric",
    "ArithString",
    "ArithUUID",
    "Self",
    "Unknown",
    "UnknownMeta",
    "Vector",
    "WeakCache",
    "alphanumToNumber",
    "alphanums",
    "alphanums_to_numbers",
    "dataclass",
    "field",
    "justify_alphanums",
    "numberToAlphanum",
    "split_space",
    "strict_zip",
]


"""Geometry and space partitioning utilities for diffdb.
"""

from .arithmetic import (
    ArithAlphanumeric,
    ArithString,
    ArithUUID,
    alphanums,
    alphanums_to_numbers,
    alphanumToNumber,
    justify_alphanums,
    numberToAlphanum,
    split_space,
)
from .bisection import (
    create_mesh_from_points,
    int_product,
    split_compound_key_space,
    split_datetime_range,
    split_decimal_range,
    split_key_space,
)
from .vector import Vector

__all__ = [
    "ArithAlphanumeric",
    "ArithString",
    "ArithUUID",
    "Vector",
    "alphanumToNumber",
    "alphanums",
    "alphanums_to_numbers",
    "create_mesh_from_points",
    "int_product",
    "justify_alphanums",
    "numberToAlphanum",
    "split_compound_key_space",
    "split_datetime_range",
    "split_decimal_range",
    "split_key_space",
    "split_space",
]

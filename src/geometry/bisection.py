"""Algorithms for splitting 1D and multi-dimensional key-spaces for bisection-based diffing.

Supports integers, alphanumeric strings, UUIDs, datetimes, and decimals.
"""

from datetime import datetime, timedelta
from decimal import Decimal
from itertools import pairwise, product
from typing import TYPE_CHECKING, Any

from .arithmetic import ArithString, split_space
from .vector import Vector

if TYPE_CHECKING:
    from ..types import DbKey
else:
    DbKey = Any


def int_product(nums) -> int:
    p = 1
    for n in nums:
        p *= n
    return p


def split_datetime_range(min_key: datetime, max_key: datetime, count: int) -> list[datetime]:
    """Split a datetime range into `count` evenly-spaced checkpoints."""
    duration = max_key - min_key
    total_seconds = duration.total_seconds()
    step_seconds = total_seconds / (count + 1)

    is_multi_day = step_seconds >= 86400
    checkpoints = []
    for i in range(1, count + 1):
        ckpt = min_key + timedelta(seconds=step_seconds * i)
        if is_multi_day:
            ckpt = ckpt.replace(hour=0, minute=0, second=0, microsecond=0)
        if min_key < ckpt < max_key and (not checkpoints or ckpt > checkpoints[-1]):
            checkpoints.append(ckpt)

    return [min_key] + checkpoints + [max_key]


def split_decimal_range(min_key: Decimal, max_key: Decimal, count: int) -> list[Decimal]:
    """Split a Decimal range into `count` evenly-spaced checkpoints."""
    step = (max_key - min_key) / (count + 1)
    checkpoints = []
    for i in range(1, count + 1):
        ckpt = min_key + (step * i)
        if min_key < ckpt < max_key:
            checkpoints.append(ckpt)

    return [min_key] + checkpoints + [max_key]


def split_key_space(min_key: DbKey, max_key: DbKey, count: int) -> list[DbKey]:
    """Split a 1-dimensional key space between min_key and max_key into `count` slices."""
    assert min_key < max_key

    if isinstance(min_key, datetime):
        return split_datetime_range(min_key, max_key, count)

    if isinstance(min_key, Decimal):
        return split_decimal_range(min_key, max_key, count)

    if max_key - min_key <= count:
        count = 1

    if isinstance(min_key, ArithString):
        assert type(min_key) is type(max_key)
        checkpoints = list(min_key.range(max_key, count))
    else:
        checkpoints = split_space(min_key, max_key, count)

    assert all(min_key < x < max_key for x in checkpoints)
    return [min_key] + checkpoints + [max_key]


def split_compound_key_space(lower_bound: Vector, upper_bound: Vector, count: int) -> list[list[DbKey]]:
    """Returns a list of split-points for each key dimension."""
    return [
        split_key_space(lower_key, upper_key, count)
        for lower_key, upper_key in zip(lower_bound, upper_bound, strict=True)
    ]


def create_mesh_from_points(*values_per_dim: list):
    """Given a list of values along each axis of N dimensional space,
    return an array of boxes whose start-points & end-points align with the given values.
    """
    assert all(len(v) >= 2 for v in values_per_dim), values_per_dim

    ranges = [list(pairwise(values)) for values in values_per_dim]
    assert all(a <= b for r in ranges for a, b in r)

    res = [tuple(Vector(a) for a in zip(*r, strict=True)) for r in product(*ranges)]
    expected_len = int_product(len(v) - 1 for v in values_per_dim)
    assert len(res) == expected_len, (len(res), expected_len)
    return res

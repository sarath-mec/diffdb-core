"""Immutable multidimensional Vector over arithmetic types with product-order comparison.
"""


class Vector(tuple):
    """Immutable implementation of a regular vector over any arithmetic value.

    Implements a product order: https://en.wikipedia.org/wiki/Product_order
    """

    def __lt__(self, other: "Vector") -> bool:
        if isinstance(other, Vector):
            return all(a < b for a, b in zip(self, other, strict=True))
        return NotImplemented

    def __le__(self, other: "Vector") -> bool:
        if isinstance(other, Vector):
            return all(a <= b for a, b in zip(self, other, strict=True))
        return NotImplemented

    def __gt__(self, other: "Vector") -> bool:
        if isinstance(other, Vector):
            return all(a > b for a, b in zip(self, other, strict=True))
        return NotImplemented

    def __ge__(self, other: "Vector") -> bool:
        if isinstance(other, Vector):
            return all(a >= b for a, b in zip(self, other, strict=True))
        return NotImplemented

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Vector):
            return all(a == b for a, b in zip(self, other, strict=True))
        return NotImplemented

    def __sub__(self, other: "Vector") -> "Vector":
        if isinstance(other, Vector):
            return Vector((a - b) for a, b in zip(self, other, strict=True))
        raise NotImplementedError()

    def __repr__(self) -> str:
        return f"({', '.join(str(k) for k in self)})"

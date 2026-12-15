"""Decimal types for exported `numeric` columns: sized to the values, never
rounded (ADR-0016 rule 6)."""

from __future__ import annotations

from typing import Any

_MAX_DECIMAL = 38


def decimal_type(precision: int, scale: int) -> str:
    return f"DECIMAL({precision},{scale})"


def declared_size(precision: Any, scale: Any) -> bool:
    """Whether a described `numeric` carries a usable declared size."""
    return (
        isinstance(precision, int)
        and 1 <= precision <= _MAX_DECIMAL
        and isinstance(scale, int)
        and 0 <= scale <= precision
    )


def sized_decimal(whole_digits: int, scale: int) -> str:
    """The decimal type for values with this many digits before and after
    the point: 18 digits where they fit (stored as an 8-byte integer),
    otherwise 38. Never rounds: more than 38 digits is an error."""
    needed = max(whole_digits, 1) + scale
    if needed > _MAX_DECIMAL:
        raise ValueError(
            f"needs {whole_digits} digits before the point and {scale} after, "
            f"more than a {_MAX_DECIMAL}-digit decimal holds"
        )
    return decimal_type(18 if needed <= 18 else _MAX_DECIMAL, scale)


def widest_decimal(first: str, second: str) -> str:
    """A decimal type at least as wide as both, so a column measured again
    after new data never narrows. The two types state room, not the digits
    values use, so where their combined room passes 38 digits the result is
    the 38-digit type with the larger scale; a value that does not fit it
    fails the export's exact-sum check."""
    if first == second:
        return first
    sizes = [
        tuple(int(part) for part in kind[len("DECIMAL(") : -1].split(","))
        for kind in (first, second)
    ]
    scale = max(size[1] for size in sizes)
    whole = max(size[0] - size[1] for size in sizes)
    return decimal_type(18 if whole + scale <= 18 else _MAX_DECIMAL, scale)

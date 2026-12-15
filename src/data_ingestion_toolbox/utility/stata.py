"""A minimal, read-only reader for Stata ``.dta`` files of format 114 or 115.

ARDA publishes its Churches and Church Membership and Religious
Congregations and Membership study files as Stata 10-12 datasets (format 114,
the first header byte), a fixed-width layout: a 109-byte header, the variable
types, names, sort list, display formats, value-label names and variable
labels, the expansion fields, then one fixed-width record per observation.
Format 115 (Stata 12) has the same layout. Newer XML-tagged formats
(117 and later) are refused, never guessed at.

Only what a study file needs is read: each variable's name, type and label,
and each record's values. A numeric cell holding one of Stata's missing
codes is ``None``. Text (strings, names and labels) is read strict UTF-8,
then strict Windows-1252, and the encoding used is reported.
Value labels, the trailing section, are not read.
"""

from __future__ import annotations

import math
import struct
from collections.abc import Iterator
from dataclasses import dataclass

#: Header bytes: format, byte order, file type, unused, nvar (2), nobs (4),
#: data label (81), time stamp (18).
_HEADER_SIZE = 109
_SUPPORTED_FORMATS = frozenset({114, 115})
_NAME_WIDTH = 33
_FORMAT_WIDTH = 49
_LABEL_WIDTH = 81

#: Numeric type codes: (struct code, width, largest non-missing value).
_NUMERIC: dict[int, tuple[str, int, float]] = {
    251: ("b", 1, 100),
    252: ("h", 2, 32_740),
    253: ("l", 4, 2_147_483_620),
    254: ("f", 4, 1.701e38),
    255: ("d", 8, 8.988e307),
}


class StataFormatError(ValueError):
    """The bytes are not a Stata dataset this reader can read."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class Variable:
    name: str
    label: str
    #: ``str`` for text, else ``int`` or ``float``.
    kind: str
    type_code: int


@dataclass(frozen=True)
class Dataset:
    variables: tuple[Variable, ...]
    observation_count: int
    #: ``utf-8`` or ``cp1252``: how every text field was read.
    text_encoding: str
    _records: tuple[tuple[object, ...], ...]

    def records(self) -> Iterator[dict[str, object]]:
        """Each observation as {variable name: value}, in file order."""
        names = [variable.name for variable in self.variables]
        for record in self._records:
            yield dict(zip(names, record, strict=True))


def _decode_all(fields: list[bytes]) -> tuple[list[str], str]:
    for encoding in ("utf-8", "cp1252"):
        try:
            return [field.decode(encoding) for field in fields], encoding
        except UnicodeDecodeError:
            continue
    raise StataFormatError("undecodable_text")


def _fixed(raw: bytes) -> bytes:
    return raw.split(b"\x00", 1)[0]


def read_dta(raw_bytes: bytes) -> Dataset:
    """Read a format 114/115 Stata dataset, or raise StataFormatError."""
    if len(raw_bytes) < _HEADER_SIZE:
        raise StataFormatError("truncated_header")
    if raw_bytes[0] not in _SUPPORTED_FORMATS:
        raise StataFormatError("unsupported_format")
    if raw_bytes[1] not in (1, 2):
        raise StataFormatError("unknown_byte_order")
    order = ">" if raw_bytes[1] == 1 else "<"
    nvar, nobs = struct.unpack_from(f"{order}Hi", raw_bytes, 4)
    if nvar == 0 or nobs < 0:
        raise StataFormatError("empty_dataset")
    offset = _HEADER_SIZE
    try:
        types = list(raw_bytes[offset : offset + nvar])
        offset += nvar
        names = [
            _fixed(raw_bytes[offset + i * _NAME_WIDTH : offset + (i + 1) * _NAME_WIDTH])
            for i in range(nvar)
        ]
        offset += nvar * _NAME_WIDTH
        offset += 2 * (nvar + 1)  # sort list
        offset += nvar * _FORMAT_WIDTH  # display formats
        offset += nvar * _NAME_WIDTH  # value-label names
        labels = [
            _fixed(
                raw_bytes[offset + i * _LABEL_WIDTH : offset + (i + 1) * _LABEL_WIDTH]
            )
            for i in range(nvar)
        ]
        offset += nvar * _LABEL_WIDTH
        while True:  # expansion fields: (type byte, length) until (0, 0)
            kind, length = struct.unpack_from(f"{order}Bi", raw_bytes, offset)
            offset += 5
            if kind == 0 and length == 0:
                break
            if length < 0:
                raise StataFormatError("bad_expansion_field")
            offset += length
    except struct.error as exc:
        raise StataFormatError("truncated_descriptors") from exc

    layout: list[tuple[str, int, float | None]] = []
    for code in types:
        if 1 <= code <= 244:
            layout.append(("s", code, None))
        elif code in _NUMERIC:
            struct_code, width, largest = _NUMERIC[code]
            layout.append((struct_code, width, largest))
        else:
            raise StataFormatError("unknown_variable_type")
    record_width = sum(width for _code, width, _largest in layout)
    if len(raw_bytes) < offset + record_width * nobs:
        raise StataFormatError("truncated_data")

    numeric_format = order + "".join(
        f"{width}s" if code == "s" else code for code, width, _largest in layout
    )
    unpack = struct.Struct(numeric_format).unpack_from
    raw_records = [
        unpack(raw_bytes, offset + row * record_width) for row in range(nobs)
    ]

    text_fields: list[bytes] = names + labels
    for record in raw_records:
        text_fields.extend(
            _fixed(value)
            for value, (code, _w, _l) in zip(record, layout)
            if code == "s"
        )
    decoded, encoding = _decode_all(text_fields)
    decoded_names = decoded[:nvar]
    decoded_labels = decoded[nvar : 2 * nvar]
    strings = iter(decoded[2 * nvar :])

    records: list[tuple[object, ...]] = []
    for record in raw_records:
        values: list[object] = []
        for value, (code, _width, largest) in zip(record, layout, strict=True):
            if code == "s":
                values.append(next(strings))
            elif (largest is not None and value > largest) or math.isnan(value):
                # A Stata missing code; a NaN is never a published value.
                values.append(None)
            else:
                values.append(value)
        records.append(tuple(values))

    variables = tuple(
        Variable(
            name=name,
            label=label.strip(),
            kind="str" if code == "s" else ("float" if code in ("f", "d") else "int"),
            type_code=type_code,
        )
        for name, label, (code, _w, _l), type_code in zip(
            decoded_names, decoded_labels, layout, types, strict=True
        )
    )
    return Dataset(
        variables=variables,
        observation_count=nobs,
        text_encoding=encoding,
        _records=tuple(records),
    )

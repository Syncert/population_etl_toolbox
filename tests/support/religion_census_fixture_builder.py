"""Cut the religion census test fixtures from the studies' own files.

Run once by hand, from the repository root, against a folder holding the
files the OFFICE_LAB probe fetched (ARDA's Stata files and codebooks)::

    python -m tests.support.religion_census_fixture_builder <probe folder>

Only the 1952-1990 studies are cut, with their published values: each Stata
file keeps its own header, variables, labels and formats, and only the
observations are cut, to Wisconsin and to Dane and Adams counties. ASARB
does not allow its 2000, 2010 and 2020 studies to be reposted without
permission and this repository is public, so nothing of those files is
checked in; tests use a stand-in built in ``tests.support.religion_census``.
"""

from __future__ import annotations

import struct
import sys
from pathlib import Path

from data_ingestion_toolbox.religion_census.registry import SERVED, STUDIES
from data_ingestion_toolbox.religion_census.silver_religion_census.parse import (
    _area_of,
)
from data_ingestion_toolbox.utility.stata import _NUMERIC, read_dta

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
FIXTURE_DIR = REPOSITORY_ROOT / "tests/fixtures/religion_census"

WANTED = {"state:55", "state:55|county:025", "state:55|county:001"}


def _data_offset(raw: bytes) -> tuple[int, list[int], str]:
    order = ">" if raw[1] == 1 else "<"
    nvar = struct.unpack_from(f"{order}H", raw, 4)[0]
    types = list(raw[109 : 109 + nvar])
    offset = 109 + nvar * (1 + 33 + 49 + 33 + 81) + 2 * (nvar + 1)
    while True:
        kind, length = struct.unpack_from(f"{order}Bi", raw, offset)
        offset += 5
        if kind == 0 and length == 0:
            return offset, types, order
        offset += length


def cut_dta(raw: bytes, study) -> bytes:  # noqa: ANN001
    dataset = read_dta(raw)
    offset, types, order = _data_offset(raw)
    widths = [code if code <= 244 else _NUMERIC[code][1] for code in types]
    width = sum(widths)
    kept: list[bytes] = []
    for index, record in enumerate(dataset.records()):
        area = _area_of(record, study.areas)
        if area is None or area[2] not in WANTED:
            continue
        kept.append(raw[offset + index * width : offset + (index + 1) * width])
    header = bytearray(raw[:offset])
    struct.pack_into(f"{order}i", header, 6, len(kept))
    return bytes(header) + b"".join(kept)


def main(probe: Path) -> None:
    FIXTURE_DIR.mkdir(parents=True, exist_ok=True)
    for study in STUDIES:
        if study.publication != SERVED:
            continue
        for registered in study.files:
            stem = registered.file_key.split(":", 1)[0]
            if registered.kind == "dta":
                cut = cut_dta((probe / f"{stem}.dta").read_bytes(), study)
                (FIXTURE_DIR / f"{stem}.dta").write_bytes(cut)
            else:
                (FIXTURE_DIR / f"{stem}_codebook.txt").write_bytes(
                    (probe / f"{stem}_codebook.txt").read_bytes()
                )


if __name__ == "__main__":
    main(Path(sys.argv[1]))

"""Provider-defined areas come from the provider's own list, by its codes.

Covers: ETL-076
"""

from __future__ import annotations

from pathlib import Path

import pytest

from data_ingestion_toolbox.silver_ref.provider_areas import (
    PROVIDER_AREA_LISTS,
    parse_bls_cpi_areas,
    provider_area_records,
)

pytestmark = pytest.mark.unit

FIXTURE = (
    Path(__file__).resolve().parents[2]
    / "fixtures"
    / "silver_ref"
    / "provider_areas"
    / "bls_cu.area"
)


def test_only_current_cpi_metros_are_bls_provider_areas() -> None:
    """Covers: ETL-076 — 23 metros; discontinued areas and size classes are not places."""
    areas = parse_bls_cpi_areas(FIXTURE.read_bytes())
    codes = [area.code for area in areas]
    assert len(codes) == 23
    assert "S12A" in codes and "S49G" in codes
    assert not any(code.startswith(("A", "N", "D")) for code in codes)
    assert "S000" not in codes and "S100" not in codes
    assert dict((a.code, a.name) for a in areas)["S12A"] == (
        "New York-Newark-Jersey City, NY-NJ-PA"
    )


def test_a_provider_area_is_identified_by_provider_and_code() -> None:
    """Covers: ETL-076 — the identity is the provider's code, never a CBSA matched by name."""
    (record,) = provider_area_records(
        "bls_cpi", parse_bls_cpi_areas(FIXTURE.read_bytes())[:1], vintage=2026
    )
    assert (record.geo_type, record.geo_id, record.area_code, record.census_geoid) == (
        "provider_area",
        "area:bls_cpi:S11A",
        "bls_cpi:S11A",
        "S11A",
    )
    assert record.state_fips is None and record.county_fips is None


@pytest.mark.parametrize(
    "payload",
    [
        b"code\tname\nS12A\tNew York\n",
        b"area_code\tarea_name\n0000\tU.S. city average\n",
    ],
)
def test_a_list_without_its_columns_or_its_metros_is_refused(payload: bytes) -> None:
    """Covers: ETL-076 — a malformed or empty list stops the load."""
    with pytest.raises(ValueError):
        parse_bls_cpi_areas(payload)


def test_every_list_names_its_provider_and_source() -> None:
    """Covers: ETL-076 — each registered list is captured under its own source."""
    bls = PROVIDER_AREA_LISTS["bls_cpi"]
    assert bls.source_code == "BLS"
    assert bls.urls == ("https://download.bls.gov/pub/time.series/cu/cu.area",)
    assert "User-Agent" in bls.headers


def test_bea_portions_come_from_the_price_parity_files() -> None:
    """Covers: ETL-076 — a state's metro and nonmetro portions and the nation's, from BEA's own files."""
    from data_ingestion_toolbox.silver_ref.provider_areas import parse_bea_portions

    bea = Path(__file__).resolve().parents[2] / "fixtures" / "bea"
    portions = parse_bea_portions((bea / "PARPP.zip").read_bytes())
    nation = parse_bea_portions((bea / "MARPP.zip").read_bytes())
    assert [(a.code, a.name) for a in portions] == [
        ("10998", "Delaware (Metropolitan Portion)"),
        ("10999", "Delaware (Nonmetropolitan Portion)"),
    ]
    assert [(a.code, a.name) for a in nation] == [
        ("00999", "United States (Nonmetropolitan Portion)")
    ]
    assert PROVIDER_AREA_LISTS["bea"].source_code == "BEA"
    (record,) = provider_area_records("bea", nation, vintage=2026)
    assert record.geo_id == "area:bea:00999"
    with pytest.raises(ValueError):
        parse_bea_portions(b"not a zip")


def test_bea_portions_ignore_the_price_deflator_file_beside_the_parities() -> None:
    """Covers: ETL-076 — BEA's published zip also carries `PAIRPD_*`; the parities' own CSV is read."""
    import io
    import zipfile

    from data_ingestion_toolbox.silver_ref.provider_areas import parse_bea_portions

    bea = Path(__file__).resolve().parents[2] / "fixtures" / "bea"
    with zipfile.ZipFile(bea / "PARPP.zip") as fixture:
        parity = next(
            n for n in fixture.namelist() if n.endswith(".csv") and "__" not in n
        )
        parity_bytes = fixture.read(parity)
    deflator = b'"GeoFIPS","GeoName"\n"10998","Not a parity row"\n'
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as published:
        published.writestr("PAIRPD__definition.xml", b"<x/>")
        published.writestr("PAIRPD_PORT_2008_2024.csv", deflator)
        published.writestr("PARPP_PORT_2008_2024.csv", parity_bytes)
    portions = parse_bea_portions(buffer.getvalue())
    assert [a.name for a in portions] == [
        "Delaware (Metropolitan Portion)",
        "Delaware (Nonmetropolitan Portion)",
    ]


class _Control:
    """Records the capture control transitions a sync makes."""

    def __init__(self, *_args, **_kwargs) -> None:
        self.runs: list[tuple[str, object]] = []
        self.requests: list[str] = []

    def start_run(self, **_kwargs):
        return "run-1"

    def start_request(self, **_kwargs):
        from types import SimpleNamespace

        return SimpleNamespace(request_id="request-1")

    def finish_request(self, _request_id, *, status, error=None):
        self.requests.append(status)

    def finish_run(self, _run_id, *, status, error=None):
        self.runs.append((status, error))


def _refusing_sync(monkeypatch, status_code: int, stored: int):
    import httpx

    from data_ingestion_toolbox.silver_ref import provider_areas

    controls: list[_Control] = []

    def control_factory(*args, **kwargs):
        controls.append(_Control())
        return controls[-1]

    def refuse(_client, url, **_kwargs):
        request = httpx.Request("GET", url)
        response = httpx.Response(status_code, request=request)
        raise httpx.HTTPStatusError("refused", request=request, response=response)

    class _Hook:
        def get_conn(self):  # pragma: no cover - never reached
            raise AssertionError("no database in this test")

    monkeypatch.setattr(provider_areas, "CaptureControl", control_factory)
    monkeypatch.setattr(provider_areas.geography_pipeline, "_get_hook", _Hook)
    monkeypatch.setattr(
        provider_areas.geography_pipeline, "_download_with_retry", refuse
    )
    monkeypatch.setattr(
        provider_areas, "stored_provider_area_count", lambda *_args: stored
    )
    return provider_areas, controls


def test_a_refused_bls_area_list_keeps_the_stored_areas(monkeypatch, caplog) -> None:
    """Covers: ETL-076 — download.bls.gov's 403 keeps October's list, with a WARN."""
    provider_areas, controls = _refusing_sync(monkeypatch, 403, stored=23)
    with caplog.at_level("WARNING"):
        result = provider_areas.sync_provider_areas("bls_cpi")
    assert result == {"provider_areas": 0, "kept_stored": 23}
    [control] = controls
    assert control.requests == ["failed"]
    [(status, error)] = control.runs
    assert status == "failed" and "kept the 23 areas" in str(error)
    assert any(
        record.levelname == "WARNING" and "kept the 23 areas" in record.message
        for record in caplog.records
    )


def test_a_refused_bls_area_list_with_nothing_stored_fails(monkeypatch) -> None:
    """Covers: ETL-076 — a first load has nothing to fall back on."""
    import httpx

    provider_areas, _controls = _refusing_sync(monkeypatch, 403, stored=0)
    with pytest.raises(httpx.HTTPStatusError):
        provider_areas.sync_provider_areas("bls_cpi")


def test_a_missing_bls_area_list_is_not_a_refusal(monkeypatch) -> None:
    """Covers: ETL-076 — a 404 means the list moved: it fails, never kept."""
    import httpx

    provider_areas, _controls = _refusing_sync(monkeypatch, 404, stored=23)
    with pytest.raises(httpx.HTTPStatusError):
        provider_areas.sync_provider_areas("bls_cpi")


def test_only_the_bls_list_keeps_its_stored_areas_when_refused() -> None:
    """Covers: ETL-076 — other providers' lists still fail loudly."""
    keeps = {
        name
        for name, area_list in PROVIDER_AREA_LISTS.items()
        if area_list.keep_stored_when_refused
    }
    assert keeps == {"bls_cpi"}

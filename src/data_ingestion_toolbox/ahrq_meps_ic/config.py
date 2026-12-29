"""Configuration for the MEPS Insurance Component state tables.

The Agency for Healthcare Research and Quality (AHRQ) surveys private-sector
employers each year (the Medical Expenditure Panel Survey, Insurance
Component) and publishes what their health plans cost: for the nation and by
state, 1996 on, except 2007, when the survey was not held. The tables are
public web files and need no credential.

Importing this module reads nothing: no network, database or secret.
"""

from __future__ import annotations

from pydantic import BaseModel, field_validator

SOURCE_CODE = "AHRQ_MEPS_IC"
#: One web page per table and year, 1996 to 2020.
PAGE_BASE_URL = "https://meps.ahrq.gov/data_stats/summ_tables/insr/state/series_2"
#: One workbook per state and year, 2021 on.
WORKBOOK_BASE_URL = "https://meps.ahrq.gov/mepsweb/data_stats/summ_tables/insr/excel"

PAGE_CONTRACT_VERSION = "ahrq_meps_ic_page:v1"
WORKBOOK_CONTRACT_VERSION = "ahrq_meps_ic_workbook:v1"


class AhrqMepsIcConfig(BaseModel):
    """MEPS Insurance Component ingestion configuration; there is no credential."""

    postgres_conn_id: str = "public_data"
    timeout_seconds: float = 120.0
    min_spacing_seconds: float = 1.0
    max_attempts: int = 4
    user_agent: str = (
        "population-etl-toolbox MEPS employer premium ingestion (public-data warehouse)"
    )

    @field_validator("postgres_conn_id", "user_agent")
    @classmethod
    def _non_empty(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must not be empty")
        return value

    @field_validator("max_attempts")
    @classmethod
    def _positive(cls, value: int) -> int:
        if value < 1:
            raise ValueError("must be at least 1")
        return value

    @field_validator("timeout_seconds")
    @classmethod
    def _timeout(cls, value: float) -> float:
        if value <= 0:
            raise ValueError("timeout_seconds must be positive")
        return value

    @field_validator("min_spacing_seconds")
    @classmethod
    def _spacing(cls, value: float) -> float:
        if value < 0:
            raise ValueError("min_spacing_seconds must not be negative")
        return value

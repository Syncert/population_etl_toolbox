"""Configuration for CDC's suicide, homicide and firearm injury death figures.

CDC publishes "Mapping Injury, Overdose, and Violence" on data.cdc.gov as one
Socrata dataset per geography: county (``psx4-wq38``), state (``fpsi-y8tj``)
and national (``t6u2-f84c``). Each row is a death count and a rate per 100,000
people for one intent (all suicide, all homicide, firearm deaths of every
intent, firearm suicide, firearm homicide, drug overdose) and one period: a
calendar year from 2019, the trailing twelve months, and (national only) a
month. The data come from the National Vital Statistics System death
certificates. Public Domain U.S. Government; no credential.

The whole-file CSV export was switched off in December 2026 (HTTP 410), so
the pipeline pages through the SODA 2.1 resource address with the dataset's
system row id as a fixed order. A census-tract dataset exists too; it groups
tracts until they hold 10,000 people, so it is not a tract figure and is not
read.

Importing this module reads nothing: no network, database or secret.
"""

from __future__ import annotations

from pydantic import BaseModel, field_validator

SOURCE_CODE = "CDC_INJURY_DEATHS"
BASE_URL = "https://data.cdc.gov"

#: The parser contract every captured page is read under.
PAGE_CONTRACT_VERSION = "cdc_injury_deaths_soda:v1"

#: How served rows credit CDC.
CDC_CREDIT = (
    "Source: Centers for Disease Control and Prevention, Mapping Injury, "
    "Overdose, and Violence (data.cdc.gov), from National Vital Statistics "
    "System death certificates."
)
REFERENCE_URL = "https://www.cdc.gov/injury-violence-data/data-vis/index.html"


class CdcInjuryDeathsConfig(BaseModel):
    """CDC injury death ingestion configuration; there is no credential."""

    postgres_conn_id: str = "public_data"
    base_url: str = BASE_URL
    #: Rows asked for per page; the county file is three pages.
    page_size: int = 50_000
    #: A dataset that needs more pages than this is refused rather than read short.
    max_pages: int = 20
    timeout_seconds: float = 300.0
    min_spacing_seconds: float = 1.0
    max_attempts: int = 4
    user_agent: str = (
        "population-etl-toolbox CDC injury deaths ingestion (public-data warehouse)"
    )

    @field_validator("postgres_conn_id", "user_agent", "base_url")
    @classmethod
    def _non_empty(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must not be empty")
        return value

    @field_validator("max_attempts", "page_size", "max_pages")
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

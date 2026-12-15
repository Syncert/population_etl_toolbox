"""Configuration for the religious congregations and membership studies.

Two publishers serve the files, neither with a credential:

* The Association of Religion Data Archives (ARDA) holds the county and state
  files of every study from 1952 to 2010 as Stata datasets, each with a
  variable-description codebook. ARDA's Downloads tab links each one to the
  Open Science Framework (``https://osf.io/download/<id>``).
* The Association of Statisticians of American Religious Bodies (ASARB)
  publishes the 2020 U.S. Religion Census itself at usreligioncensus.org as
  two Excel workbooks: totals and group detail by nation, state, county and
  metro.

Importing this module reads nothing: no network, database or secret.
"""

from __future__ import annotations

from pydantic import BaseModel, field_validator

SOURCE_CODE = "RELIGION_CENSUS"

#: How served rows credit the studies.
RELIGION_CENSUS_CREDIT = (
    "Source: Churches and Church Membership in the United States (1952-1990) and "
    "U.S. Religion Census: Religious Congregations and Membership Study "
    "(2000-2020), Association of Statisticians of American Religious Bodies; "
    "1952-2010 files from the Association of Religion Data Archives."
)


class ReligionCensusConfig(BaseModel):
    """Religion census ingestion configuration; there is no credential."""

    postgres_conn_id: str = "public_data"
    timeout_seconds: float = 300.0
    min_spacing_seconds: float = 1.0
    max_attempts: int = 4
    user_agent: str = (
        "population-etl-toolbox religion census ingestion (public-data warehouse)"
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

"""Configuration for the American Time Use Survey series.

The Bureau of Labor Statistics asks a sample of people each year how they
spent the day before, minute by minute, and who was with them. It publishes
national annual estimates from 2003 as series of its LABSTAT ``tu`` database,
which api.bls.gov serves. This source reads only those published series:
nothing is computed from the survey's microdata.

The API needs the BLS registration key the BLS loader already uses
(``BLS_API_KEY``). It is read when a request is made, never at import, and it
never enters a capture, a log line or an error message.

Importing this module reads nothing: no network, database or secret.
"""

from __future__ import annotations

import os

from pydantic import BaseModel, Field, field_validator

SOURCE_CODE = "BLS_ATUS"
API_URL = "https://api.bls.gov/publicAPI/v2/timeseries/data/"
#: The parser contract of one captured API answer.
API_CONTRACT_VERSION = "bls_atus_api:v1"
#: The first year of the survey.
FIRST_YEAR = 2003
#: The API answers at most 20 years and 50 series per keyed request.
WINDOW_YEARS = 20
BATCH_SIZE = 50


class BlsAtusConfig(BaseModel):
    """ATUS ingestion configuration."""

    postgres_conn_id: str = "public_data"
    timeout_seconds: float = 60.0
    min_spacing_seconds: float = 1.0
    max_attempts: int = 4
    user_agent: str = "population-etl-toolbox ATUS ingestion (public-data warehouse)"
    api_key: str = Field(
        default_factory=lambda: os.environ.get("BLS_API_KEY", ""), repr=False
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

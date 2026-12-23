"""Configuration for the HealthCare.gov plan and open enrollment files.

The Centers for Medicare & Medicaid Services (CMS) publishes, for each plan
year from 2014, one file of every individual medical plan sold on
HealthCare.gov in each county, with its monthly premium at stated ages. The
files are under ``https://data.healthcare.gov/datafile/`` and need no
credential. States that run their own exchange are not in them.

CMS also publishes, on ``https://www.cms.gov``, who selected a plan in each
open enrollment period and what they paid: by county for the HealthCare.gov
states from 2015, and for every state from 2017.

Importing this module reads nothing: no network, database or secret.
"""

from __future__ import annotations

from pydantic import BaseModel, field_validator

SOURCE_CODE = "CMS_MARKETPLACE"
LANDSCAPE_BASE_URL = "https://data.healthcare.gov/datafile"
ENROLLMENT_BASE_URL = "https://www.cms.gov/files/zip"
#: Where the 2015 to 2019 enrollment files are.
EARLY_ENROLLMENT_BASE_URL = (
    "https://www.cms.gov/research-statistics-data-and-systems/"
    "statistics-trends-and-reports/marketplace-products/downloads"
)

LANDSCAPE_CONTRACT_VERSION = "cms_marketplace_landscape:v1"
ENROLLMENT_CONTRACT_VERSION = "cms_marketplace_enrollment:v1"


class CmsMarketplaceConfig(BaseModel):
    """Marketplace landscape ingestion configuration; there is no credential."""

    postgres_conn_id: str = "public_data"
    timeout_seconds: float = 600.0
    min_spacing_seconds: float = 2.0
    max_attempts: int = 4
    user_agent: str = "population-etl-toolbox CMS Marketplace premium ingestion (public-data warehouse)"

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

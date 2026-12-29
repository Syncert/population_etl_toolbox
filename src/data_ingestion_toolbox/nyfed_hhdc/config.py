"""Configuration for the New York Fed Household Debt and Credit workbooks.

The Federal Reserve Bank of New York publishes, each quarter, the Quarterly
Report on Household Debt and Credit with a workbook of the data under its
charts, and once a year a workbook of state figures for the fourth quarter of
every year since 2003. Both are drawn from the New York Fed Consumer Credit
Panel, a sample of Equifax credit reports. They are public files and need no
credential.

Reuse terms (read 2026-12-24 at https://www.newyorkfed.org/privacy/termsofuse):
the New York Fed grants a non-exclusive licence to use, copy and distribute
its content. A copy must keep the copyright notice and source identifiers --
for Consumer Credit Panel data the source line is "New York Fed Consumer
Credit Panel / Equifax" -- a modified copy must say it was modified and not
attribute the change to the New York Fed, the same terms must pass on, and
the New York Fed's name may not be used in advertising. Nothing there
restricts the Equifax-derived figures further. ``ATTRIBUTION`` is carried by
every gold figure so that anything published from them keeps it.

Importing this module reads nothing: no network, database or secret.
"""

from __future__ import annotations

from pydantic import BaseModel, field_validator

SOURCE_CODE = "NYFED_HHDC"
BASE_URL = (
    "https://www.newyorkfed.org/medialibrary/interactives/householdcredit/data/xls"
)

REPORT_CONTRACT_VERSION = "nyfed_hhdc_report:v1"
STATE_CONTRACT_VERSION = "nyfed_hhdc_state:v1"

#: The source line the New York Fed's terms require for Consumer Credit Panel data.
SOURCE_LINE = "New York Fed Consumer Credit Panel / Equifax"
TERMS_URL = "https://www.newyorkfed.org/privacy/termsofuse"
#: Default notice of the terms; the year is the edition's own.
COPYRIGHT_TEMPLATE = (
    "© {year} Federal Reserve Bank of New York. Content from the New York Fed "
    "subject to the Terms of Use at newyorkfed.org."
)


class NyfedHhdcConfig(BaseModel):
    """Household debt ingestion configuration; there is no credential."""

    postgres_conn_id: str = "public_data"
    timeout_seconds: float = 120.0
    min_spacing_seconds: float = 1.0
    max_attempts: int = 4
    #: A quarter's report is looked for this many days after the quarter ends;
    #: the New York Fed posts it five to seven weeks after.
    report_lag_days: int = 30
    user_agent: str = (
        "population-etl-toolbox household debt ingestion (public-data warehouse)"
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

    @field_validator("min_spacing_seconds", "report_lag_days")
    @classmethod
    def _not_negative(cls, value: float) -> float:
        if value < 0:
            raise ValueError("must not be negative")
        return value

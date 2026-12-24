"""The figures read out of the New York Fed household debt workbooks.

Each is a figure the New York Fed states; none is computed here. Kept equal
to ``gold_nyfed_hhdc.measure_definition`` by a unit test.

Two files, two sets of measures. The quarterly report's workbook states the
nation each quarter since 2003; the state workbook states every state, the
District of Columbia, Puerto Rico and the nation for the fourth quarter of
each year since 2003. The New York Fed warns that the two need not agree: the
state file leaves out the territories and other areas and is subject to
sampling variation of its own. So a figure of one is never served as the
other's, and the state file's measures carry their own keys.
"""

from __future__ import annotations

from dataclasses import dataclass

TRILLIONS = "trillions of dollars"
PERCENT = "percent"
DOLLARS_PER_CONSUMER = "dollars per consumer with a credit report"
CONSUMERS = "consumers"

REPORT = "report"
STATE = "state"


@dataclass(frozen=True)
class Table:
    """One sheet of a workbook and the columns read from it."""

    #: ``report`` or ``state``.
    file_scope: str
    #: Report: what the sheet's first cell says (its chart title). State: the
    #: sheet's name.
    title: str
    #: Report only: the unit line under the title.
    unit_line: str | None
    #: (column header as written, metric key, label).
    columns: tuple[tuple[str, str, str], ...]
    unit: str
    basis: str


_LOANS = (
    ("mortgage", "mortgages"),
    ("heloc", "home equity lines of credit"),
    ("auto", "auto loans"),
    ("credit_card", "credit cards"),
    ("student_loan", "student loans"),
    ("other", "other household debt"),
)


def _by_loan(
    prefix: str, headers: tuple[str, ...], label: str, all_header: str, all_label: str
):
    columns = tuple(
        (header, f"{prefix}_{key}", f"{label}: {name}")
        for header, (key, name) in zip(headers, _LOANS, strict=True)
    )
    return (*columns, (all_header, f"{prefix}_all", all_label))


# The report pages name the same loan types in different words and orders.
_P12_HEADERS = ("MORTGAGE", "HELOC", "AUTO", "CC", "STUDENT LOAN", "OTHER")
_FLOW_HEADERS = ("MORTGAGE", "HELOC", "AUTO", "CC", "STUDENT LOAN", "OTHER")

REPORT_TABLES: tuple[Table, ...] = (
    Table(
        REPORT,
        "Total Debt Balance and Its Composition",
        "Trillions of $",
        (
            ("Mortgage", "balance_mortgage", "Household debt balance: mortgages"),
            (
                "HE Revolving",
                "balance_heloc",
                "Household debt balance: home equity lines of credit",
            ),
            ("Auto Loan", "balance_auto", "Household debt balance: auto loans"),
            (
                "Credit Card",
                "balance_credit_card",
                "Household debt balance: credit cards",
            ),
            (
                "Student Loan",
                "balance_student_loan",
                "Household debt balance: student loans",
            ),
            ("Other", "balance_other", "Household debt balance: other household debt"),
            ("Total", "balance_total", "Household debt balance: all debt"),
        ),
        TRILLIONS,
        "What households owe at the end of the quarter, in trillions of dollars of that "
        "quarter. Other is the New York Fed's own category for the rest of household debt.",
    ),
    Table(
        REPORT,
        "Total Balance by Delinquency Status",
        "Percent",
        (
            (
                "Current",
                "balance_share_current",
                "Share of household debt that is current",
            ),
            (
                "30 days late",
                "balance_share_30_days_late",
                "Share of household debt 30 days late",
            ),
            (
                "60 days late",
                "balance_share_60_days_late",
                "Share of household debt 60 days late",
            ),
            (
                "90 days late",
                "balance_share_90_days_late",
                "Share of household debt 90 days late",
            ),
            (
                "120+ days late",
                "balance_share_120_plus_days_late",
                "Share of household debt 120 or more days late",
            ),
            (
                "Severely Derogatory",
                "balance_share_severely_derogatory",
                "Share of household debt severely derogatory",
            ),
        ),
        PERCENT,
        "The part of all household debt in each stage of delinquency at the end of the "
        "quarter, in the New York Fed's own stages.",
    ),
    Table(
        REPORT,
        "Percent of Balance 90+ Days Delinquent by Loan Type",
        "Percent",
        _by_loan(
            "pct_balance_90plus",
            _P12_HEADERS,
            "Share of balance 90 or more days late",
            "ALL",
            "Share of balance 90 or more days late: all debt",
        ),
        PERCENT,
        "The part of each kind of debt that is 90 or more days late at the end of the quarter.",
    ),
    Table(
        REPORT,
        "New Delinquent* Balances by Loan Type",
        "Percent",
        _by_loan(
            "pct_balance_new_30plus",
            _FLOW_HEADERS,
            "Share of balance newly 30 or more days late",
            "Total",
            "Share of balance newly 30 or more days late: all debt",
        ),
        PERCENT,
        "The part of each kind of debt that became 30 or more days late during the quarter "
        "(the report's flow into early delinquency), as the New York Fed states it.",
    ),
    Table(
        REPORT,
        "New Seriously Delinquent* Balances by Loan Type",
        "Percent",
        _by_loan(
            "pct_balance_new_90plus",
            _FLOW_HEADERS,
            "Share of balance newly 90 or more days late",
            "ALL",
            "Share of balance newly 90 or more days late: all debt",
        ),
        PERCENT,
        "The part of each kind of debt that became 90 or more days late during the quarter "
        "(the report's flow into serious delinquency), as the New York Fed states it.",
    ),
)

_PER_CAPITA_BASIS = (
    "The average balance per consumer with an Equifax credit report, aged 18 or older, at "
    "the end of the fourth quarter, in dollars of that year. Consumers without a credit "
    "report are not counted, so this is not per resident."
)
_STATE_DELINQUENCY_BASIS = (
    "The part of the balance 90 or more days late at the end of the fourth quarter."
)

STATE_TABLES: tuple[Table, ...] = (
    Table(
        STATE,
        "population",
        None,
        (("", "consumers_with_credit_report", "Consumers with a credit report"),),
        CONSUMERS,
        "People aged 18 or older with an Equifax credit report at the end of the fourth "
        "quarter, estimated from the New York Fed's 5 percent sample.",
    ),
    Table(
        STATE,
        "auto",
        None,
        (("", "per_capita_auto", "Auto loan debt per consumer"),),
        DOLLARS_PER_CONSUMER,
        _PER_CAPITA_BASIS,
    ),
    Table(
        STATE,
        "creditcard",
        None,
        (("", "per_capita_credit_card", "Credit card debt per consumer"),),
        DOLLARS_PER_CONSUMER,
        _PER_CAPITA_BASIS,
    ),
    Table(
        STATE,
        "mortgage",
        None,
        (("", "per_capita_mortgage", "Mortgage debt per consumer"),),
        DOLLARS_PER_CONSUMER,
        _PER_CAPITA_BASIS + " Home equity lines of credit are not included.",
    ),
    Table(
        STATE,
        "studentloan",
        None,
        (("", "per_capita_student_loan", "Student loan debt per consumer"),),
        DOLLARS_PER_CONSUMER,
        _PER_CAPITA_BASIS + " Drawn from a 1 percent sample.",
    ),
    Table(
        STATE,
        "total",
        None,
        (("", "per_capita_total", "All household debt per consumer"),),
        DOLLARS_PER_CONSUMER,
        _PER_CAPITA_BASIS,
    ),
    Table(
        STATE,
        "auto_delinq",
        None,
        (
            (
                "",
                "state_pct_balance_90plus_auto",
                "Share of auto loan debt 90 or more days late",
            ),
        ),
        PERCENT,
        _STATE_DELINQUENCY_BASIS,
    ),
    Table(
        STATE,
        "creditcard_delinq",
        None,
        (
            (
                "",
                "state_pct_balance_90plus_credit_card",
                "Share of credit card debt 90 or more days late",
            ),
        ),
        PERCENT,
        _STATE_DELINQUENCY_BASIS,
    ),
    Table(
        STATE,
        "mortgage_delinq",
        None,
        (
            (
                "",
                "state_pct_balance_90plus_mortgage",
                "Share of mortgage debt 90 or more days late",
            ),
        ),
        PERCENT,
        _STATE_DELINQUENCY_BASIS,
    ),
    Table(
        STATE,
        "studentloan_delinq",
        None,
        (
            (
                "",
                "state_pct_balance_90plus_student_loan",
                "Share of student loan debt 90 or more days late or in default",
            ),
        ),
        PERCENT,
        _STATE_DELINQUENCY_BASIS
        + " Includes loans in default. Drawn from a 1 percent sample.",
    ),
)

TABLES: tuple[Table, ...] = (*REPORT_TABLES, *STATE_TABLES)


@dataclass(frozen=True)
class Measure:
    metric_key: str
    file_scope: str
    label: str
    unit: str
    basis: str
    #: The sheet title (report) or sheet name (state) and column it is read from.
    table: str
    column: str


MEASURES: tuple[Measure, ...] = tuple(
    Measure(key, table.file_scope, label, table.unit, table.basis, table.title, header)
    for table in TABLES
    for header, key, label in table.columns
)
BY_KEY: dict[str, Measure] = {item.metric_key: item for item in MEASURES}

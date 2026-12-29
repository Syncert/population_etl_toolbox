"""The registered CDC injury death datasets and the figures read from them.

Three datasets, one per geography, share the intents and the count and rate
columns. They differ in what else they carry:

* county (``psx4-wq38``): ``count_sup`` ("1-9" when CDC withholds a count
  under ten), ``rate``, ``rate_m`` (1 when CDC's Bayesian model made the rate)
  and ``rate_m_ci``, the model's credible interval;
* state (``fpsi-y8tj``): ``count_sup`` and ``rate``, with no model flag;
* national (``t6u2-f84c``): ``count``, ``rate`` and ``type`` (``month``,
  ``year`` or ``TTM``), its ``period`` a start date.

Drug overdose rows (``Drug_OD``) are in the same files; they are kept in the
captured pages and counted, but not read into figures here.
"""

from __future__ import annotations

from dataclasses import dataclass

from .config import PAGE_CONTRACT_VERSION


@dataclass(frozen=True)
class Dataset:
    #: ``county``, ``state`` or ``nation``: the ``geo_type`` of its rows.
    level: str
    dataset_id: str
    title: str
    #: The column holding the death count.
    count_column: str
    #: Whether a ``rate_m`` column says when the rate is modeled.
    has_model_flag: bool

    parser_contract: str = PAGE_CONTRACT_VERSION

    @property
    def resource_path(self) -> str:
        return f"/resource/{self.dataset_id}.json"

    @property
    def view_path(self) -> str:
        return f"/api/views/{self.dataset_id}.json"


DATASETS: tuple[Dataset, ...] = (
    Dataset(
        "county",
        "psx4-wq38",
        "Mapping Injury, Overdose, and Violence - County",
        "count_sup",
        True,
    ),
    Dataset(
        "state",
        "fpsi-y8tj",
        "Mapping Injury, Overdose, and Violence - State",
        "count_sup",
        False,
    ),
    Dataset(
        "nation",
        "t6u2-f84c",
        "Mapping Injury, Overdose, and Violence - National",
        "count",
        False,
    ),
)
_BY_LEVEL = {item.level: item for item in DATASETS}


def get_dataset(level: str) -> Dataset:
    try:
        return _BY_LEVEL[level]
    except KeyError as exc:
        raise ValueError(f"unregistered CDC injury dataset: {level!r}") from exc


DEATHS = "deaths"
PER_100K = "deaths per 100,000 people"


@dataclass(frozen=True)
class Intent:
    #: CDC's code in the ``intent`` column.
    code: str
    #: The stem of the two metric keys: ``<stem>_deaths`` and ``<stem>_death_rate``.
    stem: str
    label: str
    #: CDC's own definition, from the data dictionary.
    definition: str

    @property
    def count_key(self) -> str:
        return f"{self.stem}_deaths"

    @property
    def rate_key(self) -> str:
        return f"{self.stem}_death_rate"


INTENTS: tuple[Intent, ...] = (
    Intent(
        "All_Suicide",
        "suicide",
        "Suicide deaths",
        "Deaths from suicide, including any of the ways that people die from "
        "suicide: firearm, poisoning, suffocation, falls, cut/pierce, and all "
        "other methods.",
    ),
    Intent(
        "All_Homicide",
        "homicide",
        "Homicide deaths",
        "Deaths from homicide, including any of the ways that people die from "
        "homicide: firearm, cut/pierce, suffocation, blunt force, poisoning, and "
        "all other methods.",
    ),
    Intent(
        "FA_Deaths",
        "firearm",
        "Firearm injury deaths",
        "Deaths from any type of firearm injury, including suicide, homicide, "
        "unintentional injury, legal intervention, and undetermined intent.",
    ),
    Intent(
        "FA_Suicide",
        "firearm_suicide",
        "Firearm suicide deaths",
        "Deaths from firearm suicide.",
    ),
    Intent(
        "FA_Homicide",
        "firearm_homicide",
        "Firearm homicide deaths",
        "Deaths from firearm homicide.",
    ),
)
INTENT_BY_CODE: dict[str, Intent] = {item.code: item for item in INTENTS}

#: In the files, not asked for here: kept in the capture, not read.
SET_ASIDE_INTENTS = frozenset({"Drug_OD"})


@dataclass(frozen=True)
class Measure:
    metric_key: str
    intent: Intent
    #: ``count`` or ``rate``.
    kind: str

    @property
    def label(self) -> str:
        return (
            self.intent.label
            if self.kind == "count"
            else (f"{self.intent.label} per 100,000 people")
        )

    @property
    def unit(self) -> str:
        return DEATHS if self.kind == "count" else PER_100K


MEASURES: tuple[Measure, ...] = tuple(
    measure
    for intent in INTENTS
    for measure in (
        Measure(intent.count_key, intent, "count"),
        Measure(intent.rate_key, intent, "rate"),
    )
)

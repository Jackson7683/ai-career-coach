"""Presidio-backed PII masking.

Needs the `pii` extra (`uv sync --all-packages --all-extras`, or depend on
`pipelines[pii]`), which installs Presidio and the spaCy `en_core_web_sm` model.
Presidio is imported lazily, so `import pipelines.transform` stays light.

Two presets:

- `JD_ENTITIES` for job descriptions: contact details and identifiers only
  (recruiter emails and phone numbers). Person names and locations stay, because
  company names, cities and hiring-manager titles are useful job data and the
  small NER model mislabels them.
- `RESUME_ENTITIES` for resumes, before text reaches a cloud LLM: adds names,
  locations, street addresses and government/bank identifiers.

Known limit: the small spaCy model often tags technology names as PERSON or
LOCATION ("Go and Kafka" -> "[LOCATION] and [PERSON]"). That does not matter
for JDs (the JD preset has no NER entities), but for resumes pass the skill
vocabulary as `allow_list` (P2-2 taxonomy) or use a larger model
(`spacy_model="en_core_web_lg"`).

Each entity is replaced by a placeholder such as `[EMAIL_ADDRESS]`. Square
brackets are used rather than `<...>` so masked text never looks like markup.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from functools import lru_cache
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from presidio_analyzer import AnalyzerEngine
    from presidio_anonymizer import AnonymizerEngine

JD_ENTITIES: tuple[str, ...] = (
    "EMAIL_ADDRESS",
    "PHONE_NUMBER",
    "US_SSN",
    "CREDIT_CARD",
    "IBAN_CODE",
    "IP_ADDRESS",
)
RESUME_ENTITIES: tuple[str, ...] = (
    *JD_ENTITIES,
    "PERSON",
    "LOCATION",
    "STREET_ADDRESS",
    "US_DRIVER_LICENSE",
    "US_PASSPORT",
    "US_BANK_NUMBER",
    "US_ITIN",
)

DEFAULT_SPACY_MODEL = "en_core_web_sm"
DEFAULT_SCORE_THRESHOLD = 0.4

# Presidio has no street-address recognizer; this covers common US/UK forms like
# "1600 Amphitheatre Pkwy" or "221B Baker Street, Apt 4".
_STREET_SUFFIX = (
    r"(?:street|st|avenue|ave|road|rd|boulevard|blvd|lane|ln|drive|dr|court|ct|place|pl|"
    r"terrace|ter|way|parkway|pkwy|highway|hwy|circle|cir|square|sq)"
)
_STREET_ADDRESS_REGEX = (
    rf"\b\d{{1,6}}[A-Za-z]?\s+(?:[A-Z][a-zA-Z]+\.?\s+){{1,4}}{_STREET_SUFFIX}\b\.?"
    r"(?:,?\s+(?:apt|apartment|suite|ste|unit|#)\.?\s*[\w-]+)?"
)


@dataclass(frozen=True)
class MaskedEntity:
    entity_type: str
    start: int
    end: int
    score: float


@dataclass(frozen=True)
class MaskResult:
    text: str
    entities: list[MaskedEntity] = field(default_factory=list)


def _use_offline_public_suffix_list() -> None:
    """Stop Presidio's email check from downloading the public suffix list.

    Its email recognizer calls `tldextract.extract`, which fetches
    publicsuffix.org on first use. Airflow workers and tests should not need
    the internet, so use the snapshot bundled with tldextract instead.
    """
    import tldextract.tldextract as tld

    tld.TLD_EXTRACTOR = tld.TLDExtract(suffix_list_urls=(), cache_dir=None)


@lru_cache(maxsize=4)
def _engines(spacy_model: str) -> tuple[AnalyzerEngine, AnonymizerEngine]:
    try:
        from presidio_analyzer import AnalyzerEngine, Pattern, PatternRecognizer
        from presidio_analyzer.nlp_engine import NlpEngineProvider
        from presidio_anonymizer import AnonymizerEngine
    except ImportError as exc:  # pragma: no cover - depends on the install
        raise RuntimeError(
            "PII masking needs the 'pii' extra: run `uv sync --all-packages --all-extras`."
        ) from exc

    _use_offline_public_suffix_list()
    nlp_engine = NlpEngineProvider(
        nlp_configuration={
            "nlp_engine_name": "spacy",
            "models": [{"lang_code": "en", "model_name": spacy_model}],
        }
    ).create_engine()
    analyzer = AnalyzerEngine(nlp_engine=nlp_engine, supported_languages=["en"])
    analyzer.registry.add_recognizer(
        PatternRecognizer(
            supported_entity="STREET_ADDRESS",
            patterns=[Pattern(name="street_address", regex=_STREET_ADDRESS_REGEX, score=0.6)],
        )
    )
    return analyzer, AnonymizerEngine()


class PiiMasker:
    """Detect and mask PII. Building the engines loads spaCy once per model (about a second)."""

    def __init__(
        self,
        entities: Sequence[str] = JD_ENTITIES,
        *,
        spacy_model: str = DEFAULT_SPACY_MODEL,
        score_threshold: float = DEFAULT_SCORE_THRESHOLD,
        allow_list: Sequence[str] = (),
    ) -> None:
        self.entities = list(entities)
        self.allow_list = list(allow_list)
        self.spacy_model = spacy_model
        self.score_threshold = score_threshold

    def mask(self, text: str | None) -> MaskResult:
        if not text:
            return MaskResult(text="")
        from presidio_anonymizer.entities import OperatorConfig

        analyzer, anonymizer = _engines(self.spacy_model)
        results = analyzer.analyze(
            text=text,
            language="en",
            entities=self.entities,
            score_threshold=self.score_threshold,
            allow_list=self.allow_list or None,
        )
        if not results:
            return MaskResult(text=text)
        operators = {
            entity: OperatorConfig("replace", {"new_value": f"[{entity}]"})
            for entity in {r.entity_type for r in results}
        }
        masked = anonymizer.anonymize(text=text, analyzer_results=results, operators=operators)
        entities = sorted(
            (MaskedEntity(r.entity_type, r.start, r.end, round(r.score, 3)) for r in results),
            key=lambda e: e.start,
        )
        return MaskResult(text=masked.text, entities=entities)


def mask_jd_text(text: str | None) -> MaskResult:
    return PiiMasker(JD_ENTITIES).mask(text)


def mask_resume_text(text: str | None) -> MaskResult:
    return PiiMasker(RESUME_ENTITIES).mask(text)

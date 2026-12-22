from __future__ import annotations

import os
import re
import json
import math
import logging
from functools import lru_cache
from typing import Dict, Any, List, Tuple, Optional
from datetime import datetime

from dbxmetagen.config import MetadataConfig
from dbxmetagen.user_utils import sanitize_user_identifier


def luhn_checksum(card_number):
    """Check if a card number is valid using the Luhn algorithm."""
    card_number = str(card_number).replace(" ", "").replace("-", "")
    if not card_number.isdigit():
        return False
    if len(card_number) < 13 or len(card_number) > 19:
        return False
    sum_ = 0
    alt = False
    for digit in reversed(card_number):
        d = int(digit)
        if alt:
            d = d * 2
            if d > 9:
                d -= 9
        sum_ += d
        alt = not alt
    return sum_ % 10 == 0


# --------------------------------------------------------------------------------------
# Column-level evidence policy
#
# Presidio is a per-CELL detector; dbxmetagen needs a per-COLUMN verdict. The old rule
# ("any single cell hit flags the column") turned every noisy match into a column-level
# PII claim, and the prompt then told the LLM to treat that claim as ground truth. The
# policy below keeps every detection visible to the LLM (recall first) but grades it:
#
#   * VALIDATED entities (checksum / structure verified) count on a single hit.
#   * Other PATTERN entities must recur: hits >= max(2, 30% of distinct scanned values).
#   * CONTEXT-dependent entities (spaCy NER PERSON/LOCATION, URL) are reported as hints
#     even when they recur -- they fire on product, brand, city and company names.
#   * Exception: a PERSON found inside multi-word free text (notes, comments) counts on a
#     single hit -- spaCy is reliable with sentence context, and a name embedded in
#     notes is the classic PHI case that a recurrence rule would miss.
#   * Hits below support are still reported ("weak"), never silently dropped.
# --------------------------------------------------------------------------------------

ENTITY_CATEGORY: Dict[str, str] = {}
for _cat, _ents in {
    "PII": [
        "PERSON", "EMAIL_ADDRESS", "PHONE_NUMBER", "ADDRESS", "LOCATION", "IP_ADDRESS",
        "URL", "CRYPTO", "US_SSN", "US_DRIVER_LICENSE", "US_PASSPORT", "US_ITIN", "UK_NHS",
        "UK_NINO", "IT_FISCAL_CODE", "IT_DRIVER_LICENSE", "IT_VAT_CODE", "IT_PASSPORT",
        "IT_IDENTITY_CARD", "ES_NIF", "ES_NIE", "PL_PESEL", "SG_NRIC_FIN", "SG_UEN",
        "AU_ABN", "AU_ACN", "AU_TFN", "AU_MEDICARE", "IN_PAN", "IN_AADHAAR",
        "IN_VEHICLE_REGISTRATION", "IN_VOTER_ID", "IN_PASSPORT", "FI_PERSONAL_ID", "VIN",
    ],
    "PHI": [
        "MEDICAL_LICENSE", "MEDICAL_RECORD_NUMBER", "MRN", "HEALTH_INSURANCE_NUMBER",
        "PATIENT_NAME", "PATIENT_ID", "PATIENT_MRN", "PATIENT_SSN", "PATIENT_DOB",
        "PATIENT_GENDER", "PATIENT_RACE", "PATIENT_ETHNICITY", "PATIENT_ADDRESS",
        "PATIENT_PHONE", "PATIENT_EMAIL", "PATIENT_ZIP",
    ],
    "PCI": [
        "CREDIT_CARD", "US_BANK_NUMBER", "IBAN_CODE", "CREDIT_CARD_NUMBER",
        "CREDIT_CARD_EXPIRATION_DATE", "CREDIT_CARD_CVV", "CREDIT_CARD_HOLDER_NAME",
        "CREDIT_CARD_ISSUER", "CREDIT_CARD_TYPE", "CREDIT_CARD_NETWORK", "SWIFT_CODE",
        "ABA_NUMBER", "BANK_ACCOUNT_NUMBER",
    ],
    # Diagnosis codes are clinical vocabulary, not identifiers (prompt rule 8). They
    # used to be emitted as MEDICAL_RECORD_NUMBER, which turned SKU-like values into PHI.
    "MEDICAL_INFORMATION": ["ICD10_CODE"],
}.items():
    for _e in _ents:
        ENTITY_CATEGORY[_e] = _cat

# Entities whose match is verified beyond the regex (checksum, structure, parser):
# a single hit is meaningful. Never suppressed by the support rule.
VALIDATED_ENTITIES = frozenset({
    "CREDIT_CARD", "IBAN_CODE", "EMAIL_ADDRESS", "US_SSN", "IP_ADDRESS", "CRYPTO",
})
# Detections that depend on surrounding meaning, which a single short cell lacks.
# spaCy tags product/brand/company names as PERSON and any place as LOCATION.
CONTEXT_DEPENDENT_ENTITIES = frozenset({"PERSON", "LOCATION", "URL"})
# DATE_TIME matches times, dates and random numbers; NRP (nationality/religion/political
# group) fires on demonyms and generic adjectives (dbxredact drops it for the same reason).
IGNORED_ENTITIES = frozenset({"DATE_TIME", "NRP"})

# PERSON hits in cells with at least this many words had sentence context for NER.
FREE_TEXT_MIN_WORDS = 4

# Per-entity score floors, applied instead of presidio_score_threshold when lower.
# Some built-in recognizers emit structurally specific matches at low base scores:
#   US_SSN       a dashed ddd-dd-dddd always scores 0.5 (no context needed to be meaningful)
#   US_PASSPORT  9 digits score 0.05; only a 'passport' context word lifts them to 0.4
#   PHONE_NUMBER the phonenumbers parser scores 0.4; counted at 0.4 only when the match
#                carries phone formatting (+, parentheses, dashes, dots, spaces), because
#                bare 10-digit IDs (NPIs, order numbers) also parse as phone numbers.
ENTITY_MIN_SCORE = {"US_SSN": 0.5, "US_PASSPORT": 0.4, "PHONE_NUMBER": 0.4}
_PHONE_FORMATTING = re.compile(r"[()+\-. ]")

MIN_SUPPORT_RATIO = 0.3
MIN_SUPPORT_HITS = 2
DEFAULT_SCAN_SAMPLE_SIZE = 20

_ISO_3166_ALPHA2 = frozenset(
    "AD AE AF AG AI AL AM AO AQ AR AS AT AU AW AX AZ BA BB BD BE BF BG BH BI BJ BL BM BN "
    "BO BQ BR BS BT BV BW BY BZ CA CC CD CF CG CH CI CK CL CM CN CO CR CU CV CW CX CY CZ "
    "DE DJ DK DM DO DZ EC EE EG EH ER ES ET FI FJ FK FM FO FR GA GB GD GE GF GG GH GI GL "
    "GM GN GP GQ GR GS GT GU GW GY HK HM HN HR HT HU ID IE IL IM IN IO IQ IR IS IT JE JM "
    "JO JP KE KG KH KI KM KN KP KR KW KY KZ LA LB LC LI LK LR LS LT LU LV LY MA MC MD ME "
    "MF MG MH MK ML MM MN MO MP MQ MR MS MT MU MV MW MX MY MZ NA NC NE NF NG NI NL NO NP "
    "NR NU NZ OM PA PE PF PG PH PK PL PM PN PR PS PT PW PY QA RE RO RS RU RW SA SB SC SD "
    "SE SG SH SI SJ SK SL SM SN SO SR SS ST SV SX SY SZ TC TD TF TG TH TJ TK TL TM TN TO "
    "TR TT TV TW TZ UA UG UM US UY UZ VA VC VE VG VI VN VU WF WS YE YT ZA ZM ZW XK".split()
)

_US_STATES = frozenset(
    s.lower() for s in (
        "AL AK AZ AR CA CO CT DE FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE "
        "NV NH NJ NM NY NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY DC PR".split()
        + [
            "Alabama", "Alaska", "Arizona", "Arkansas", "California", "Colorado",
            "Connecticut", "Delaware", "Florida", "Georgia", "Hawaii", "Idaho", "Illinois",
            "Indiana", "Iowa", "Kansas", "Kentucky", "Louisiana", "Maine", "Maryland",
            "Massachusetts", "Michigan", "Minnesota", "Mississippi", "Missouri", "Montana",
            "Nebraska", "Nevada", "New Hampshire", "New Jersey", "New Mexico", "New York",
            "North Carolina", "North Dakota", "Ohio", "Oklahoma", "Oregon", "Pennsylvania",
            "Rhode Island", "South Carolina", "South Dakota", "Tennessee", "Texas", "Utah",
            "Vermont", "Virginia", "Washington", "West Virginia", "Wisconsin", "Wyoming",
            "District of Columbia", "Puerto Rico",
        ]
    )
)


def iban_mod97_valid(value: str) -> bool:
    """ISO 13616 IBAN checksum: move the first 4 chars to the end, letters -> 10..35,
    and the resulting integer mod 97 must equal 1."""
    v = str(value).replace(" ", "").upper()
    if len(v) < 15 or len(v) > 34 or not v.isalnum() or not v[:2].isalpha() or not v[2:4].isdigit():
        return False
    rearranged = v[4:] + v[:4]
    digits = "".join(str(int(ch, 36)) for ch in rearranged)
    return int(digits) % 97 == 1


def swift_structure_valid(value: str) -> bool:
    """SWIFT/BIC: 4-letter bank code, ISO-3166 country, 2-char location, optional
    3-char branch. The country check rejects most uppercase words of length 8/11."""
    v = str(value).strip()
    if len(v) not in (8, 11) or v != v.upper() or not v.isalnum():
        return False
    return v[:4].isalpha() and v[4:6] in _ISO_3166_ALPHA2


_VIN_TRANSLIT = {
    **{str(i): i for i in range(10)},
    **dict(zip("ABCDEFGH", range(1, 9))), **dict(zip("JKLMN", range(1, 6))),
    "P": 7, "R": 9, **dict(zip("STUVWXYZ", range(2, 10))),
}
_VIN_WEIGHTS = (8, 7, 6, 5, 4, 3, 2, 10, 0, 9, 8, 7, 6, 5, 4, 3, 2)


def vin_check_digit_valid(value: str) -> bool:
    """ISO 3779 / North American VIN check digit (position 9). About 3% of random
    17-char IDs pass by chance, so VIN is a support-requiring pattern, not 'validated'."""
    v = str(value).strip().upper()
    if len(v) != 17 or any(ch not in _VIN_TRANSLIT for ch in v):
        return False
    total = sum(_VIN_TRANSLIT[ch] * w for ch, w in zip(v, _VIN_WEIGHTS)) % 11
    return v[8] == ("X" if total == 10 else str(total))


def _passes_score_floor(etype: str, score: float, matched: str, threshold: float) -> bool:
    if score >= threshold:
        return True
    floor = ENTITY_MIN_SCORE.get(etype)
    if floor is None or score < floor:
        return False
    if etype == "PHONE_NUMBER":
        return bool(_PHONE_FORMATTING.search(matched.strip()))
    return True


def column_name_context(column_name: Optional[str]) -> List[str]:
    """Split a column name into lowercase words for Presidio's context enhancer.

    Presidio's context words only boost a match when they appear near it. A short cell
    ("234-56-7890") has no surrounding words, so built-in recognizers with low base
    scores (US_SSN 0.5, PHONE_NUMBER 0.4) never cleared the threshold even in a column
    literally named ``ssn``. The column name is the context a structured cell lacks.
    """
    if not column_name:
        return []
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1 \2", str(column_name))
    return [t for t in re.split(r"[^A-Za-z0-9]+", s.lower()) if len(t) >= 2]


def _ignore_hit(entity_type: str, matched_text: str) -> bool:
    """Shared post-filter for cell-level hits (modeled on dbxredact should_ignore_entity)."""
    if entity_type in IGNORED_ENTITIES:
        return True
    text = matched_text.strip()
    if entity_type not in VALIDATED_ENTITIES and len(text) <= 2:
        return True
    if entity_type == "LOCATION":
        if text.lower() in _US_STATES:
            return True  # a state alone is not PII (variables.yml pi_classification_rules)
        if len(text) <= 3 and text.isupper():
            return True  # country / region codes: US, UK, NYC
    return False


def get_analyzer_engine(
    model_name: str = "en_core_web_md",
    add_pci: bool = True,
    add_phi: bool = True,
) -> AnalyzerEngine:
    """Initialize Presidio AnalyzerEngine with PCI/PHI recognizers.

    Presidio compiles every pattern with IGNORECASE by default, so all-caps shapes
    (SWIFT, ICD-10, insurance IDs) must opt out with ``(?-i:...)``. Without that, the
    SWIFT pattern matched any 8- or 11-letter word ("Canadian", "Customer").
    """
    try:
        from presidio_analyzer import AnalyzerEngine, PatternRecognizer, Pattern
        from presidio_analyzer.nlp_engine import NlpEngineProvider
    except ImportError as exc:
        raise ImportError(
            "presidio_analyzer is required for deterministic PI detection. "
            "Install it with: pip install presidio_analyzer"
        ) from exc
    nlp_engine = NlpEngineProvider(nlp_configuration={
        "nlp_engine_name": "spacy",
        "models": [{"lang_code": "en", "model_name": model_name}],
    }).create_engine()
    analyzer = AnalyzerEngine(nlp_engine=nlp_engine)

    class _ValidatedPatternRecognizer(PatternRecognizer):
        """PatternRecognizer whose matches must pass ``validator``.

        Return ``validator_pass`` (None keeps the pattern score, True raises it to 1.0)
        on success; False drops the match.
        """

        def __init__(self, *args, validator=None, validator_pass=None, **kwargs):
            self._validator = validator
            self._validator_pass = validator_pass
            super().__init__(*args, **kwargs)

        def validate_result(self, pattern_text):  # noqa: D401 -- Presidio hook
            if self._validator is None:
                return None
            return self._validator_pass if self._validator(pattern_text) else False

    if add_pci:
        # Card patterns stay under CREDIT_CARD (subject to the Luhn gate in
        # classify_column). IBAN and SWIFT/BIC are NOT Luhn-checkable numbers, so they
        # must NOT be emitted as CREDIT_CARD; they get their own recognizers.
        card_patterns = [
            Pattern(
                name="credit_card_basic", regex=r"\b(?:\d[ -]*?){13,19}\b", score=0.5
            ),
            Pattern(
                name="credit_card_grouped",
                regex=r"\b(?:\d{4}[ -]?){3}\d{4}\b",
                score=0.6,
            ),
        ]
        pci_recognizer = PatternRecognizer(
            supported_entity="CREDIT_CARD",
            patterns=card_patterns,
            context=[
                "credit", "card", "visa", "mastercard", "amex", "discover", "payment",
                "cvv", "cvc", "expiry", "expiration", "cardholder", "pan", "primary account",
            ],
        )
        analyzer.registry.add_recognizer(pci_recognizer)
        # IBAN: mod-97 checksum validated (a passing match scores 1.0, a failing one is dropped).
        analyzer.registry.add_recognizer(_ValidatedPatternRecognizer(
            supported_entity="IBAN_CODE",
            name="dbxmetagen_iban",
            patterns=[Pattern(
                name="iban", regex=r"\b[A-Za-z]{2}\d{2}[A-Za-z0-9]{11,30}\b", score=0.5,
            )],
            context=["iban", "bank", "account", "payment", "wire", "transfer"],
            validator=iban_mod97_valid,
            validator_pass=True,
        ))
        # SWIFT/BIC: case-sensitive, ISO country check, and a base score BELOW the
        # default 0.6 threshold so a column-name context word (swift/bic/bank) is needed.
        analyzer.registry.add_recognizer(_ValidatedPatternRecognizer(
            supported_entity="SWIFT_CODE",
            name="dbxmetagen_swift",
            patterns=[Pattern(
                name="swift", regex=r"(?-i:\b[A-Z]{6}[A-Z0-9]{2}(?:[A-Z0-9]{3})?\b)", score=0.4,
            )],
            context=["swift", "bic", "bank"],
            validator=swift_structure_valid,
            validator_pass=None,
        ))

    # VIN: 17 chars without I/O/Q, check digit validated (passing match scores 1.0).
    analyzer.registry.add_recognizer(_ValidatedPatternRecognizer(
        supported_entity="VIN",
        name="dbxmetagen_vin",
        patterns=[Pattern(name="vin", regex=r"\b[A-HJ-NPR-Za-hj-npr-z0-9]{17}\b", score=0.3)],
        context=["vin", "vehicle", "chassis"],
        validator=vin_check_digit_valid,
        validator_pass=True,
    ))

    if add_phi:
        # Prefix-anchored identifiers: the prefix itself is the evidence.
        analyzer.registry.add_recognizer(PatternRecognizer(
            supported_entity="MEDICAL_RECORD_NUMBER",
            name="dbxmetagen_mrn",
            patterns=[
                Pattern(name="mrn", regex=r"\bMRN[:\s#-]*\d{6,10}\b", score=0.8),
                Pattern(
                    name="patient_id",
                    regex=r"\b(?:PT|PAT|PATIENT)[:\s#-]*\d{6,10}\b",
                    score=0.8,
                ),
                Pattern(name="prescription_number", regex=r"\bRX[:\s#-]*\d{6,12}\b", score=0.7),
            ],
            context=["mrn", "medical", "record", "patient", "chart", "prescription"],
        ))
        analyzer.registry.add_recognizer(PatternRecognizer(
            supported_entity="MEDICAL_LICENSE",
            name="dbxmetagen_medical_license",
            patterns=[Pattern(
                name="medical_license",
                regex=r"(?-i:\b(?:MD|DO|NP|RN)[:\s-]*\d{6,10}\b)",
                score=0.6,
            )],
            context=["license", "licence", "physician", "doctor", "nurse", "provider"],
        ))
        # Bare shapes (no prefix) are far too common in business data (order refs,
        # SKUs) to stand alone: base score below threshold, column-name context needed.
        analyzer.registry.add_recognizer(PatternRecognizer(
            supported_entity="HEALTH_INSURANCE_NUMBER",
            name="dbxmetagen_health_insurance",
            patterns=[Pattern(
                name="health_insurance", regex=r"(?-i:\b[A-Z]{3}\d{9,12}\b)", score=0.4,
            )],
            context=[
                "insurance", "insured", "member", "subscriber", "policy", "payer",
                "medicare", "medicaid", "hicn", "mbi", "beneficiary",
            ],
        ))
        analyzer.registry.add_recognizer(PatternRecognizer(
            supported_entity="ICD10_CODE",
            name="dbxmetagen_icd10",
            patterns=[Pattern(
                name="diagnosis_code",
                regex=r"(?-i:\b[A-TV-Z]\d[0-9A-Z](?:\.[0-9A-Z]{1,4})?\b)",
                score=0.4,
            )],
            context=["diagnosis", "icd", "dx", "condition", "indication"],
        ))

    return analyzer


def analyze_column(
    analyzer: AnalyzerEngine,
    column_data: List[Any],
    entities: Optional[List[str]] = None,
    language: str = "en",
    score_threshold: float = 0.5,
    context: Optional[List[str]] = None,
) -> List[List[RecognizerResult]]:
    """
    Analyze each cell in a column for PII/PHI/PCI entities.
    Only returns results above the score threshold to reduce false positives.
    """
    results = []
    for i, cell in enumerate(column_data):
        try:
            text = str(cell) if cell is not None else ""
            analysis = analyzer.analyze(
                text=text,
                language=language,
                entities=entities,
                score_threshold=score_threshold,
                context=context or None,
            )
            results.append(analysis)
        except Exception as e:
            logging.error("Error analyzing cell at index %s: %s", i, e)
            results.append([])
    return results


def _distinct_scan_values(column_data: List[Any], limit: Optional[int] = None) -> List[str]:
    """Distinct non-empty string values, in first-seen order, capped at ``limit``."""
    seen, out = set(), []
    for v in column_data:
        if v is None:
            continue
        s = str(v).strip()
        if not s or s.lower() in ("none", "nan", "null") or s in seen:
            continue
        seen.add(s)
        out.append(s)
        if limit and len(out) >= limit:
            break
    return out


def required_support(n_values: int) -> int:
    """Hits needed for a non-validated entity to count: max(2, 30% of n), capped at n."""
    if n_values <= 0:
        return 1
    return min(n_values, max(MIN_SUPPORT_HITS, math.ceil(MIN_SUPPORT_RATIO * n_values)))


def analyze_column_evidence(
    analyzer: AnalyzerEngine,
    column_name: str,
    column_data: List[Any],
    score_threshold: float = 0.5,
    max_values: Optional[int] = None,
) -> Dict[str, Any]:
    """Grade Presidio evidence for one column.

    Returns ``{"column", "classification", "evidence", "n_values", "entities"}`` where
    ``entities`` holds per-type counts (never matched values -- the log table stores this)
    and ``evidence`` is strong | moderate | weak | none (see module policy above).
    ``classification`` keeps its historical meaning ("PII", "PCI, PII", "Non-sensitive"),
    computed from strong/moderate entities only.
    """
    values = _distinct_scan_values(column_data, max_values)
    n = len(values)
    need = required_support(n)
    # Collect at the lowest floor; _passes_score_floor applies the per-entity rule.
    collect_threshold = min([score_threshold, *ENTITY_MIN_SCORE.values()])
    results = analyze_column(
        analyzer, values, score_threshold=collect_threshold,
        context=column_name_context(column_name),
    )
    hits: Dict[str, int] = {}
    text_hits: Dict[str, int] = {}
    max_score: Dict[str, float] = {}
    for cell_str, cell_results in zip(values, results):
        is_free_text = len(cell_str.split()) >= FREE_TEXT_MIN_WORDS
        cell_entities: Dict[str, float] = {}
        for res in cell_results:
            etype = res.entity_type
            if etype not in ENTITY_CATEGORY:
                continue
            matched = cell_str[res.start:res.end]
            if not _passes_score_floor(etype, float(res.score), matched, score_threshold):
                continue
            if _ignore_hit(etype, matched):
                continue
            # CREDIT_CARD: validate the matched text with Luhn (not the score).
            if etype == "CREDIT_CARD" and not luhn_checksum(matched):
                continue
            cell_entities[etype] = max(cell_entities.get(etype, 0.0), float(res.score))
        for etype, sc in cell_entities.items():  # count each entity once per value
            hits[etype] = hits.get(etype, 0) + 1
            if is_free_text:
                text_hits[etype] = text_hits.get(etype, 0) + 1
            max_score[etype] = max(max_score.get(etype, 0.0), sc)

    entities, strong_cats, moderate_cats = [], set(), set()
    for etype in sorted(hits):
        if etype in VALIDATED_ENTITIES:
            kind, meets = "validated", True
        elif etype in CONTEXT_DEPENDENT_ENTITIES:
            kind = "context"
            meets = hits[etype] >= need or (
                etype == "PERSON" and text_hits.get(etype, 0) >= 1
            )
        else:
            kind, meets = "pattern", hits[etype] >= need
        cat = ENTITY_CATEGORY[etype]
        if meets and kind in ("validated", "pattern"):
            strong_cats.add(cat)
        elif meets:
            moderate_cats.add(cat)
        entities.append({
            "type": etype,
            "category": cat,
            "hits": hits[etype],
            "max_score": round(max_score[etype], 2),
            "kind": kind,
            "meets_support": meets,
            # NER inside sentences is far more reliable than on single tokens; the LLM
            # needs to know, because its 5-row sample often shows none of these rows.
            "in_free_text": text_hits.get(etype, 0) > 0,
        })
    if strong_cats:
        evidence = "strong"
    elif moderate_cats:
        evidence = "moderate"
    elif entities:
        evidence = "weak"
    else:
        evidence = "none"
    cats = strong_cats | moderate_cats
    return {
        "column": column_name,
        "classification": ", ".join(sorted(cats)) if cats else "Non-sensitive",
        "evidence": evidence,
        "n_values": n,
        "entities": entities,
    }


def classify_column(
    analyzer: AnalyzerEngine,
    column_name: str,
    column_data: List[Any],
    score_threshold: float = 0.5,
) -> Tuple[str, List[str]]:
    """Back-compat wrapper: (classification, entity types that met the column policy)."""
    ev = analyze_column_evidence(analyzer, column_name, column_data, score_threshold)
    met = sorted(e["type"] for e in ev["entities"] if e["meets_support"])
    return ev["classification"], met


@lru_cache(maxsize=4)
def get_cached_analyzer_engine(
    model_name: str = "en_core_web_md",
    add_pci: bool = True,
    add_phi: bool = True,
) -> "AnalyzerEngine":
    """Process-wide cached AnalyzerEngine.

    Building the engine loads the spaCy model (hundreds of MB for en_core_web_md/lg),
    which took seconds per call. PI mode used to rebuild it for every column chunk of
    every table; the engine is stateless across analyze() calls, so one instance per
    (model, recognizer set) is reused for the whole run. Failed builds are not cached.
    """
    return get_analyzer_engine(model_name=model_name, add_pci=add_pci, add_phi=add_phi)


def process_table(
    config: MetadataConfig,
    data: Dict[str, Any],
    score_threshold: float = 0.5,
    scan_values: Optional[Dict[str, List[Any]]] = None,
) -> List[Dict[str, Any]]:
    """
    Grade Presidio evidence for every column of a prompt chunk and save a log file.

    Args:
        config: MetadataConfig with catalog/schema info
        data: Dictionary with column_contents (columns and data) -- the LLM's sample
        score_threshold: Minimum Presidio score for a cell-level match (0.0-1.0).
        scan_values: Optional {column: values} drawn from the larger per-table sample
            pool. Presidio runs locally, so scanning ~20 distinct values costs no LLM
            tokens and gives the support rule enough data to separate a recurring
            pattern from a one-off coincidence. Falls back to the LLM sample.
    """
    current_date = datetime.now().strftime("%Y%m%d")
    current_timestamp = datetime.now().strftime("%Y%m%d%H%M%S")
    output_dir = f"/Volumes/{config.catalog_name}/{config.schema_name}/{config.volume_name}/generated_metadata/{sanitize_user_identifier(config.current_user)}/{current_date}/presidio_logs"

    model_name = getattr(config, "spacy_model_names", "en_core_web_md")
    analyzer = get_cached_analyzer_engine(model_name=model_name)
    column_contents = data.get("column_contents", {})
    columns = column_contents.get("columns", [])
    data_rows = column_contents.get("data", [])
    max_values = int(getattr(config, "pi_scan_sample_size", DEFAULT_SCAN_SAMPLE_SIZE) or 0) or None
    results = []

    logging.info(
        "Analyzing %d columns with score threshold %s", len(columns), score_threshold
    )

    for idx, col in enumerate(columns):
        column_data = None
        if scan_values is not None:
            column_data = scan_values.get(col)
        if not column_data:
            column_data = [row[idx] for row in data_rows]
        ev = analyze_column_evidence(
            analyzer, col, column_data, score_threshold=score_threshold,
            max_values=max_values,
        )
        results.append(ev)
        # Security: entity types and counts only, never matched values.
        logging.info(
            "Column '%s': evidence=%s classification=%s entities=%s",
            col, ev["evidence"], ev["classification"],
            [f"{e['type']}:{e['hits']}/{ev['n_values']}" for e in ev["entities"]],
        )

    output_path = os.path.join(
        output_dir, f"presidio_column_classification_results_{current_timestamp}.txt"
    )
    try:
        # Create directory for UC volumes (they don't auto-create)
        os.makedirs(output_dir, exist_ok=True)
        with open(output_path, "w") as f:
            f.write(f"Presidio Analysis Results (score_threshold={score_threshold})\n")
            f.write("=" * 80 + "\n\n")
            for res in results:
                f.write(f"{res['column']}: {format_column_evidence(res)}\n")
        logging.info(f"Results saved to {output_path}")
    except Exception as e:
        logging.error(f"Failed to save results: {e}")
    return results


def format_column_evidence(res: Dict[str, Any]) -> str:
    """One-line human/LLM-readable summary of a column's graded Presidio evidence."""
    ents = res.get("entities") or []
    if not ents:
        return "no detections"
    n = res.get("n_values", "?")
    parts = []
    for e in ents:
        if isinstance(e, str):  # legacy shape: bare entity names
            parts.append(e)
            continue
        label = {
            "validated": "validated",
            "pattern": "pattern",
            "context": "NER/context hint",
        }.get(e.get("kind"), e.get("kind", ""))
        support = "" if e.get("meets_support") else ", below support"
        free_text = ", in free text" if e.get("kind") == "context" and e.get("in_free_text") else ""
        parts.append(f"{e['type']} {e['hits']}/{n} values ({label}{free_text}{support})")
    return f"{res.get('evidence', 'unknown')} evidence: " + "; ".join(parts)


def format_pi_evidence(deterministic_results: Any) -> str:
    """Render ``detect_pi`` JSON as per-column evidence lines for the PI prompt.

    The LLM used to receive a verdict per column ("classification": "PII") that it was
    told to treat as ground truth. It now sees counts and evidence strength instead.
    Returns "" when there is nothing to render.
    """
    if not deterministic_results:
        return ""
    try:
        data = (
            json.loads(deterministic_results)
            if isinstance(deterministic_results, str) else deterministic_results
        )
        rows = data.get("deterministic_results", []) if isinstance(data, dict) else []
    except (ValueError, TypeError, AttributeError):
        return str(deterministic_results)
    return "\n".join(f"- {r.get('column')}: {format_column_evidence(r)}" for r in rows)


def ensure_spacy_model(model_name: str = "en_core_web_md"):
    """
    Load pre-installed spaCy model. Model should be installed via
    requirements-pi.txt, a Volume path, or ``pip install "dbxmetagen[pi]"``.
    """
    try:
        import spacy
    except ImportError as exc:
        raise ImportError(
            "spacy is required for deterministic PI detection. "
            "Install it with: pip install spacy"
        ) from exc
    try:
        return spacy.load(model_name)
    except OSError as exc:
        logging.error("Error loading spaCy model: %s", exc)
        raise RuntimeError(
            f"spaCy model '{model_name}' not found. Install it with one of:\n"
            f"  pip install \"dbxmetagen[pi]\"                          # from wheel extras\n"
            f"  pip install -r requirements-pi.txt                    # from requirements file\n"
            f"  pip install /Volumes/<catalog>/<schema>/<vol>/{model_name}-*.whl  # from a Volume (air-gapped)\n"
            f"  python -m spacy download {model_name}                 # direct download"
        )


def detect_pi(
    config, input_data: Dict[str, Any],
    scan_values: Optional[Dict[str, List[Any]]] = None,
) -> str:
    """
    Main function to process input data for PII/PHI/PCI detection.
    Uses presidio_score_threshold from config (default 0.6) to filter results.
    """
    # Get score threshold from config, default to 0.6 if not set
    score_threshold = getattr(config, "presidio_score_threshold", 0.6)

    logging.info(
        f"Starting PII/PHI/PCI detection with score threshold {score_threshold}"
    )
    results = process_table(
        config, input_data, score_threshold=score_threshold, scan_values=scan_values,
    )
    logging.info("Detection process completed.")
    return json.dumps({"deterministic_results": results})

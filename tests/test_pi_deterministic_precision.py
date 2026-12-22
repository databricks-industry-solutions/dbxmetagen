"""Precision/recall guardrails for the deterministic (Presidio) PI layer.

Two groups:

* Pure helpers (validators, support rule, post-filter, prompt rendering) -- always run.
* Column-level trap/positive cases against a REAL Presidio + spaCy engine -- skipped
  when ``presidio_analyzer`` or the ``en_core_web_md`` model is not installed
  (``uv sync --extra pi && uv pip install -r requirements-pi.txt``).

The trap columns are the shapes that used to flag under the old "any single cell hit
flags the column" rule: SWIFT-shaped status words, ICD-shaped SKUs, insurance-shaped
order refs, product/brand names (spaCy PERSON), and so on. All values are synthetic.

Run with: uv run pytest tests/test_pi_deterministic_precision.py -v
"""

import importlib.util
import json
import os
import sys
from unittest.mock import MagicMock

import pandas as pd
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from dbxmetagen.deterministic_pi import (  # noqa: E402
    _ignore_hit,
    column_name_context,
    format_column_evidence,
    format_pi_evidence,
    iban_mod97_valid,
    required_support,
    swift_structure_valid,
    vin_check_digit_valid,
    _passes_score_floor,
)


# ---------------------------------------------------------------------------
# Pure helpers
# ---------------------------------------------------------------------------


class TestValidators:
    @pytest.mark.parametrize("iban", [
        "DE89370400440532013000", "GB82WEST12345698765432", "NL91ABNA0417164300",
        "FR1420041010050500013M02606", "gb82 west 1234 5698 7654 32",
    ])
    def test_valid_ibans(self, iban):
        assert iban_mod97_valid(iban)

    @pytest.mark.parametrize("value", [
        "DE89370400440532013001",  # check digit off by one
        "ABC123456789",            # order-ref shape
        "XX00",                    # too short
        "1234567890123456",
    ])
    def test_invalid_ibans(self, value):
        assert not iban_mod97_valid(value)

    @pytest.mark.parametrize("bic", ["DEUTDEFF", "CHASUS33", "BOFAUS3N", "BNPAFRPPXXX"])
    def test_valid_swift(self, bic):
        assert swift_structure_valid(bic)

    @pytest.mark.parametrize("word", [
        "CANCELLD",  # chars 5-6 'EL' is not an ISO country
        "Canadian",  # not upper case
        "SHIPPED",   # 7 chars
        "DELIVERED",  # 9 chars
    ])
    def test_invalid_swift(self, word):
        assert not swift_structure_valid(word)


class TestVinAndFloors:
    @pytest.mark.parametrize("vin", ["1HGCM82633A004352", "1M8GDM9AXKP042788"])
    def test_valid_vin(self, vin):
        assert vin_check_digit_valid(vin)

    @pytest.mark.parametrize("value", ["1HGCM82633A004353", "SHORT", "1HGCM82633A00435I"])
    def test_invalid_vin(self, value):
        assert not vin_check_digit_valid(value)

    def test_ssn_floor_allows_dashed_ssn_at_half(self):
        assert _passes_score_floor("US_SSN", 0.5, "123-45-6789", 0.6)

    def test_phone_floor_needs_formatting(self):
        assert _passes_score_floor("PHONE_NUMBER", 0.4, "(312) 555-0142", 0.6)
        assert not _passes_score_floor("PHONE_NUMBER", 0.4, "1684212629", 0.6)

    def test_unlisted_entity_uses_threshold(self):
        assert not _passes_score_floor("AU_TFN", 0.5, "123456782", 0.6)
        assert _passes_score_floor("AU_TFN", 0.6, "123456782", 0.6)


class TestSupportRule:
    @pytest.mark.parametrize("n,need", [(0, 1), (1, 1), (2, 2), (5, 2), (10, 3), (20, 6)])
    def test_required_support(self, n, need):
        assert required_support(n) == need


class TestColumnNameContext:
    @pytest.mark.parametrize("name,expected", [
        ("customer_ssn", ["customer", "ssn"]),
        ("patientPhoneNumber", ["patient", "phone", "number"]),
        ("SWIFT-Code", ["swift", "code"]),
        ("x", []),
        (None, []),
    ])
    def test_tokenizes(self, name, expected):
        assert column_name_context(name) == expected


class TestPostFilter:
    @pytest.mark.parametrize("etype,text", [
        ("NRP", "Canadian"),
        ("DATE_TIME", "2024-01-01"),
        ("LOCATION", "CA"),
        ("LOCATION", "NYC"),
        ("LOCATION", "California"),
        ("LOCATION", "new york"),
        ("PERSON", "Al"),
    ])
    def test_ignored(self, etype, text):
        assert _ignore_hit(etype, text)

    @pytest.mark.parametrize("etype,text", [
        ("LOCATION", "Chicago"),
        ("PERSON", "Jane Doe"),
        ("EMAIL_ADDRESS", "a@example.com"),
    ])
    def test_kept(self, etype, text):
        assert not _ignore_hit(etype, text)


class TestEvidenceRendering:
    def test_renders_counts_and_grades(self):
        payload = json.dumps({"deterministic_results": [
            {"column": "ssn", "evidence": "strong", "n_values": 20, "entities": [
                {"type": "US_SSN", "hits": 18, "kind": "validated", "meets_support": True},
            ]},
            {"column": "product_name", "evidence": "weak", "n_values": 20, "entities": [
                {"type": "PERSON", "hits": 2, "kind": "context", "meets_support": False},
            ]},
            {"column": "amount", "evidence": "none", "n_values": 20, "entities": []},
        ]})
        out = format_pi_evidence(payload)
        assert "- ssn: strong evidence: US_SSN 18/20 values (validated)" in out
        assert "PERSON 2/20 values (NER/context hint, below support)" in out
        assert "- amount: no detections" in out
        assert "ground truth" not in out

    def test_free_text_person_is_marked(self):
        res = {"column": "notes", "evidence": "moderate", "n_values": 20, "entities": [
            {"type": "PERSON", "hits": 16, "kind": "context", "meets_support": True,
             "in_free_text": True},
        ]}
        assert "PERSON 16/20 values (NER/context hint, in free text)" in format_column_evidence(res)

    @pytest.mark.parametrize("empty", ["", None, [], {}])
    def test_empty_is_blank(self, empty):
        assert format_pi_evidence(empty) == ""

    def test_legacy_shape_still_renders(self):
        legacy = {"column": "c", "classification": "PII", "entities": ["PERSON"]}
        assert "PERSON" in format_column_evidence(legacy)


class TestPromptWiring:
    def test_user_content_uses_evidence_not_raw_json(self):
        from dbxmetagen.prompts import PIPrompt

        prompt = MagicMock(spec=PIPrompt)
        prompt.deterministic_results = json.dumps({"deterministic_results": [
            {"column": "email", "evidence": "strong", "n_values": 5, "entities": [
                {"type": "EMAIL_ADDRESS", "hits": 5, "kind": "validated", "meets_support": True},
            ]},
        ]})
        prompt._build_pi_user_content = PIPrompt._build_pi_user_content.__get__(prompt, PIPrompt)
        out = prompt._build_pi_user_content({"table_name": "c.s.t"}, {})
        assert "Presidio evidence per column" in out
        assert "EMAIL_ADDRESS 5/5 values (validated)" in out
        assert "deterministic_results" not in out

    def test_no_evidence_section_when_presidio_disabled(self):
        from dbxmetagen.prompts import PIPrompt

        prompt = MagicMock(spec=PIPrompt)
        prompt.deterministic_results = ""
        prompt._build_pi_user_content = PIPrompt._build_pi_user_content.__get__(prompt, PIPrompt)
        assert "Presidio" not in prompt._build_pi_user_content({"table_name": "c.s.t"}, {})

    def test_scan_values_come_from_table_pool(self):
        from dbxmetagen.prompts import PIPrompt, TableContext

        pool = pd.DataFrame({"a": list(range(50)), "b": ["x"] * 50, "other": [1] * 50})
        prompt = MagicMock(spec=PIPrompt)
        prompt.config = MagicMock(pi_scan_sample_size=20)
        prompt.table_context = TableContext(scan_pool=pool)
        prompt.prompt_content = {"column_contents": {"columns": ["a", "b"], "data": []}}
        vals = PIPrompt._pi_scan_values(prompt)
        assert set(vals) == {"a", "b"}
        assert len(vals["a"]) >= 20

    @pytest.mark.parametrize("pool,size", [(None, 20), (pd.DataFrame({"a": [1]}), 0)])
    def test_scan_values_disabled(self, pool, size):
        from dbxmetagen.prompts import PIPrompt, TableContext

        prompt = MagicMock(spec=PIPrompt)
        prompt.config = MagicMock(pi_scan_sample_size=size)
        prompt.table_context = TableContext(scan_pool=pool)
        prompt.prompt_content = {"column_contents": {"columns": ["a"], "data": []}}
        assert PIPrompt._pi_scan_values(prompt) is None


class TestPIPromptText:
    def test_rule_10_no_longer_says_ground_truth(self):
        import inspect
        from dbxmetagen.prompts import PIPrompt

        src = inspect.getsource(PIPrompt.create_prompt_template)
        assert "ground truth" not in src.replace("not ground truth", "")
        assert "Trust Presidio" not in src
        assert "NER/context hint" in src

    def test_common_false_positive_rule_keeps_person_issued_ids(self):
        import inspect
        from dbxmetagen.prompts import PIPrompt

        src = inspect.getsource(PIPrompt.create_prompt_template)
        assert "Internal keys" in src
        assert "opaque customer or patient keys" not in src
        # The carve-out that protects recall must stay next to the internal-key rule.
        for kept in ("SSN", "medical record number", "insurance member ID", "bank account number"):
            assert kept in src


# ---------------------------------------------------------------------------
# Real Presidio engine
# ---------------------------------------------------------------------------

_HAS_PRESIDIO = (
    importlib.util.find_spec("presidio_analyzer") is not None
    and importlib.util.find_spec("en_core_web_md") is not None
)
needs_presidio = pytest.mark.skipif(
    not _HAS_PRESIDIO, reason="presidio_analyzer / en_core_web_md not installed"
)


@pytest.fixture(scope="module")
def analyzer():
    from dbxmetagen.deterministic_pi import get_cached_analyzer_engine

    return get_cached_analyzer_engine()


def _evidence(analyzer, name, values):
    from dbxmetagen.deterministic_pi import analyze_column_evidence

    return analyze_column_evidence(analyzer, name, values, score_threshold=0.6, max_values=20)


# Must never produce strong/moderate evidence (old engine flagged every one of these).
TRAPS = {
    "order_status": ["COMPLETE", "INVOICED", "REFUNDED", "CUSTOMER", "PENDING1", "SHIPPED"],
    "nationality": ["American", "Canadian", "Japanese", "German", "Mexican"],
    "sku": ["A12.3", "B45.1", "C07", "D99.12", "E10", "K21.0"],
    "vendor_ref": ["ABC123456789", "XYZ987654321", "QRS111222333", "LMN444555666"],
    "ship_state": ["CA", "NY", "TX", "IL", "WA", "California", "New York"],
    "survey_id": [str(100000000 + i) for i in range(20)],
    "ticket_uuid": [
        "3f2504e0-4f89-11d3-9a0c-0305e82c3301", "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
        "7d444840-9dc0-11d1-b245-5ffdce74fad2", "e902893a-9d22-3c7e-a7b8-d6e313b71d9f",
    ],
    "order_number": ["1234567890123456", "9876543210987654", "1000200030004001"],
    "amount": ["1234.56", "99.10", "100000", "42"],
    # Bare 10-digit IDs parse as phone numbers at 0.4; unformatted must not count.
    "provider_ref": ["1684212629", "1774544294", "1902833410", "1511020934", "1306725848"],
}

# NER-only columns: may surface as a moderate hint, never as strong evidence.
NER_HINTS = {
    "ship_country": ["United States", "Canada", "Mexico", "France", "Japan"],
    "vendor_website": ["https://example.com", "https://example.org/a", "https://example.net"],
    "product_name": ["Johnson Desk Lamp", "Dove Soap", "Ford Focus", "Lincoln Navigator"],
}

# (column, values, expected category). Recall floor: every one must be detected.
POSITIVES = [
    ("email", [f"user{i}@example.com" for i in range(5)], "PII"),
    ("customer_ssn", ["234-56-7890", "345-67-8901", "456-78-9012", "567-89-0123"], "PII"),
    ("ssn", ["234-56-7890", "345-67-8901", "456-78-9012", "567-89-0123"], "PII"),
    ("phone", ["(312) 555-0142", "212-555-0199", "415.555.0123", "773-555-0177"], "PII"),
    ("customer_name", ["John Smith", "Maria Garcia", "Wei Zhang", "Robert Brown"], "PII"),
    ("card", ["4111111111111111", "5500000000000004", "4012888888881881"], "PCI"),
    ("iban", ["DE89370400440532013000", "GB82WEST12345698765432", "NL91ABNA0417164300"], "PCI"),
    ("swift_code", ["DEUTDEFF", "CHASUS33", "BOFAUS3N", "BNPAFRPPXXX"], "PCI"),
    ("mrn", ["MRN 1234567", "MRN: 2345678", "MRN 3456789"], "PHI"),
    ("member_id", ["ABC123456789", "XYZ987654321", "QRS111222333"], "PHI"),
    ("diagnosis_code", ["E11.9", "I10", "J45.909", "K21.0"], "MEDICAL_INFORMATION"),
    ("ip", ["203.0.113.45", "198.51.100.22", "192.0.2.15"], "PII"),
    ("col7", [f"user{i}@example.com" for i in range(5)], "PII"),  # opaque column name
    ("natl_id", ["128-09-9503", "631-70-6335", "402-11-2093", "219-44-1180"], "PII"),
    ("u_ph", ["+1-891-808-7290x19572", "818-565-9789x426", "(312) 555-0142", "415.555.0123"], "PII"),
    ("passport_no", ["321045889", "355509433", "412907761", "298130554"], "PII"),
    ("vehicle_vin", ["1HGCM82633A004352", "1M8GDM9AXKP042788", "5YJSA1E26HF000337"], "PII"),
    # Sparse: one name in 20 free-text notes must still count.
    ("support_notes", [f"follow up item {i}" for i in range(19)]
     + ["Spoke with Jane Doe about the delayed shipment"], "PII"),
]


@needs_presidio
class TestRealEngine:
    @pytest.mark.parametrize("name", sorted(TRAPS))
    def test_traps_have_no_column_level_evidence(self, analyzer, name):
        ev = _evidence(analyzer, name, TRAPS[name])
        assert ev["evidence"] in ("none", "weak"), ev
        assert ev["classification"] == "Non-sensitive", ev

    @pytest.mark.parametrize("name", sorted(NER_HINTS))
    def test_ner_only_columns_are_never_strong(self, analyzer, name):
        ev = _evidence(analyzer, name, NER_HINTS[name])
        assert ev["evidence"] != "strong", ev
        assert all(e["kind"] == "context" for e in ev["entities"]), ev

    @pytest.mark.parametrize("name,values,category", POSITIVES, ids=[p[0] for p in POSITIVES])
    def test_positives_are_detected(self, analyzer, name, values, category):
        ev = _evidence(analyzer, name, values)
        assert category in ev["classification"], ev
        assert ev["evidence"] in ("strong", "moderate"), ev

    def test_weak_hits_are_reported_not_dropped(self, analyzer):
        values = [f"follow up {i}" for i in range(18)] + ["DEUTDEFF", "CHASUS33"]
        ev = _evidence(analyzer, "bank_swift_ref", values)
        swift = [e for e in ev["entities"] if e["type"] == "SWIFT_CODE"]
        assert swift and swift[0]["hits"] == 2 and not swift[0]["meets_support"], ev
        assert ev["evidence"] == "weak"

    def test_person_in_sentences_flags_free_text(self, analyzer):
        ev = _evidence(analyzer, "adjuster_notes", [
            "Pended for medical review", "Paid per contract",
            "Spoke with member Jane Doe re: denied claim, appeal pending",
        ])
        person = [e for e in ev["entities"] if e["type"] == "PERSON"]
        assert person and person[0]["in_free_text"], ev

    def test_entities_never_carry_values(self, analyzer):
        ev = _evidence(analyzer, "email", ["secret.person@example.com"])
        assert "secret.person" not in json.dumps(ev)


# ---------------------------------------------------------------------------
# Benchmark spec + deterministic-layer regression gate
# ---------------------------------------------------------------------------

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "data"))
import pi_benchmark_spec as bench  # noqa: E402

_VALID_TYPES = {"pii", "phi", "pci", "medical_information", "None"}


class TestBenchmarkSpec:
    def test_every_label_is_valid(self):
        for row in bench.gold_rows():
            assert row["kind"] in {"positive", "trap", "medical", "ambiguous"}, row
            assert row["split"] in {"dev", "holdout"}, row
            accepted = set(row["accepted"].split("|"))
            assert accepted <= _VALID_TYPES, row
            if row["kind"] == "positive":
                assert accepted & {"pii", "phi", "pci"}, row
            if row["kind"] == "trap":
                assert accepted == {"None"}, row

    def test_tables_match_gold_and_are_deterministic(self):
        a = bench.build_tables(n_rows=20)
        b = bench.build_tables(n_rows=20)
        gold = {(r["table_name"], r["column_name"]) for r in bench.gold_rows()}
        cols = {(t, c) for t, df in a.items() for c in df.columns}
        assert cols == gold
        for t in a:
            assert a[t].equals(b[t])

    def test_no_real_email_or_url_domains(self):
        import re

        tables = bench.build_tables(n_rows=50)
        domain = re.compile(r"(?:@|https?://)([\w.-]+)")
        for t, df in tables.items():
            for c in df.columns:
                for v in df[c].dropna().astype(str):
                    for d in domain.findall(v):
                        assert re.search(r"(^|\.)example\.(com|org|net)$", d), (t, c, v)


@needs_presidio
def test_benchmark_deterministic_regression_gate(analyzer):
    """Presidio layer alone on the full labeled benchmark (122 columns).

    Thresholds sit a few points under the measured values (recall 0.83, precision
    0.77, trap FP rate 0.16 on 2026-12-21); a drop below them means a regression.
    The LLM covers what Presidio cannot (dates, zip codes, bare account numbers).
    """
    from dbxmetagen.deterministic_pi import analyze_column_evidence

    tables = bench.build_tables(n_rows=200)
    flagged, by_kind = {}, {}
    for t, df in tables.items():
        for c in df.columns:
            ev = analyze_column_evidence(analyzer, c, df[c].tolist(), 0.6, max_values=20)
            flagged[(t, c)] = ev["classification"] != "Non-sensitive" and ev["classification"] != "MEDICAL_INFORMATION"
    for r in bench.gold_rows():
        by_kind.setdefault(r["kind"], []).append(flagged[(r["table_name"], r["column_name"])])
    pos, traps, med = by_kind["positive"], by_kind["trap"], by_kind.get("medical", [])
    tp = sum(pos)
    recall = tp / len(pos)
    precision = tp / (tp + sum(traps) + sum(med))
    trap_fp = sum(traps) / len(traps)
    assert recall >= 0.78, recall
    assert precision >= 0.70, precision
    assert trap_fp <= 0.20, trap_fp

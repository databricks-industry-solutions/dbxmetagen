"""PI classification benchmark: synthetic tables + column-level gold labels in one place.

Used by:
* ``tests/data/build_pi_benchmark.py`` (Databricks notebook) to write the tables and the
  gold table, so PI mode can be run on them end to end.
* ``scripts/score_pi_benchmark.py`` to score PI output (or the deterministic layer alone,
  offline) against the same gold labels.

Keeping generators and labels together means they cannot drift apart.

Labels use the PI ``type`` vocabulary: ``pii``, ``phi``, ``pci``, ``medical_information``,
``None``. ``accepted`` lists every answer that counts as correct. Each column has a kind:

* ``positive``  -- sensitive (pii/phi/pci). Counts toward recall.
* ``trap``      -- not sensitive, but shaped like something that is. Counts toward
                   precision; most are patterns that used to false-positive.
* ``medical``   -- clinical vocabulary with no identifier (medical_information).
* ``ambiguous`` -- reasonable people disagree (gender alone, a provider NPI, a hire
                   date). Reported, excluded from headline metrics.

All data is synthetic (seeded Faker); emails use example.com / example.org domains.
"""

from __future__ import annotations

import hashlib
import random
import string
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

SEED = 20261221
BENCHMARK_SCHEMA = "uat_pi_bench"
SENSITIVE_TYPES = ("pii", "phi", "pci")


@dataclass(frozen=True)
class Col:
    name: str
    gen: Callable[["_Ctx", int], Any]
    accepted: Tuple[str, ...]
    kind: str
    case: str


@dataclass
class TableSpec:
    name: str
    domain: str
    columns: List[Col] = field(default_factory=list)
    # "dev": used while tuning prompts/recognizers. "holdout": written once, never
    # tuned against -- report it separately to catch overfitting to the dev tables.
    split: str = "dev"


class _Ctx:
    """Per-table generator context: a seeded Faker + RNG."""

    def __init__(self, fake, rng: random.Random):
        self.fake = fake
        self.rng = rng

    def pick(self, seq: Sequence[Any]) -> Any:
        return self.rng.choice(list(seq))

    def digits(self, n: int) -> str:
        return "".join(self.rng.choice(string.digits) for _ in range(n))

    def letters(self, n: int, alphabet: str = "ABCDEFGHJKLMNPRSTUVWXYZ") -> str:
        return "".join(self.rng.choice(alphabet) for _ in range(n))

    def sometimes(self, p: float, value: Any, otherwise: Any = None) -> Any:
        return value if self.rng.random() < p else otherwise


# ---------------------------------------------------------------------------
# Value helpers
# ---------------------------------------------------------------------------


def _luhn_digit(body: str) -> str:
    digits = [int(d) for d in body]
    total = sum(digits[-2::-2])
    for d in digits[-1::-2]:
        dd = d * 2
        total += dd - 9 if dd > 9 else dd
    return str((10 - total % 10) % 10)


def _card(c: _Ctx) -> str:
    prefix = c.pick(["4", "51", "52", "6011"])
    body = prefix + c.digits(15 - len(prefix))
    return body + _luhn_digit(body)


def _non_luhn_16(c: _Ctx) -> str:
    body = c.pick(["4", "5"]) + c.digits(14)
    return body + str((int(_luhn_digit(body)) + 1) % 10)


def _aba(c: _Ctx) -> str:
    """ABA routing number with a valid 3-7-1 checksum."""
    while True:
        d = [int(x) for x in "0" + c.digits(7)]
        d[0] = c.pick([0, 1, 2, 3])
        s = 3 * (d[0] + d[3] + d[6]) + 7 * (d[1] + d[4] + d[7]) + (d[2] + d[5])
        check = (10 - s % 10) % 10
        return "".join(map(str, d)) + str(check)


def _ssn(c: _Ctx) -> str:
    area = c.rng.randint(1, 665)
    if area == 666:
        area = 667
    return f"{area:03d}-{c.rng.randint(1, 99):02d}-{c.rng.randint(1, 9999):04d}"


def _mac(c: _Ctx) -> str:
    return ":".join(f"{c.rng.randint(0, 255):02x}" for _ in range(6))


def _sha(c: _Ctx) -> str:
    return hashlib.sha256(c.digits(12).encode()).hexdigest()


def _date_between(c: _Ctx, start: date, days: int) -> str:
    return (start + timedelta(days=c.rng.randint(0, days))).isoformat()


_STATUSES_8 = ["COMPLETE", "INVOICED", "REFUNDED", "SHIPPED", "PENDING", "RETURNED", "ARCHIVED"]
_LOG_LEVELS = ["CRITICAL", "WARNING", "INFO", "DEBUG", "ERROR"]
_ACCOUNT_STATUS = ["ACTIVE", "DORMANT", "FROZEN", "CLOSED", "OVERDRAWN"]
_ITEMS = ["Desk Lamp", "Water Bottle", "Running Socks", "Office Chair", "Backpack", "Kettle"]
_MERCHANTS = ["Walmart", "Target", "Wendy's", "Kroger", "Macy's", "Dillard's", "Lowe's",
              "Trader Joe's", "Dick's Sporting Goods", "Kohl's"]
_PHARMA = ["Pfizer", "Johnson & Johnson", "Merck", "Eli Lilly", "Bristol Myers Squibb",
           "Abbott", "Novartis", "Sanofi"]
_DRUGS = ["Metformin", "Lisinopril", "Atorvastatin", "Omeprazole", "Amlodipine",
          "Levothyroxine", "Albuterol", "Gabapentin", "Sertraline", "Losartan"]
_ICD = ["E11.9", "I10", "J45.909", "M54.5", "F41.1", "K21.0", "N39.0", "R51.9", "Z00.00"]
_LANGS = ["English", "Spanish", "Mandarin", "Vietnamese", "Arabic", "Tagalog", "French"]
_FACILITIES = ["St. Mary Medical Center", "Mercy General Hospital", "Johns Regional Clinic",
               "Lincoln Memorial Hospital", "Mayo Family Practice"]


def _clinical_note(c: _Ctx) -> str:
    if c.rng.random() < 0.3:
        return (f"Patient {c.fake.name()} seen for follow-up. "
                f"{c.pick(['BP stable', 'A1C improved', 'Reports mild pain'])}.")
    return c.pick([
        "Follow-up in 3 months. Continue current regimen.",
        "Labs reviewed, no acute findings.",
        "Discussed diet and exercise plan.",
        "Refill authorized for 90 days.",
    ])


def _txn_memo(c: _Ctx) -> str:
    if c.rng.random() < 0.08:
        return f"Refund requested by {c.fake.user_name()}@example.com"
    return c.pick(["POS purchase", "Recurring payment", "Online order", "ATM withdrawal",
                   "Card present transaction", "Subscription renewal"])


def _gift_message(c: _Ctx) -> str:
    if c.rng.random() < 0.1:
        return f"Happy birthday {c.fake.first_name()}! Love, {c.fake.first_name()}"
    return c.pick(["Enjoy!", "Congratulations on the new job", "Thank you",
                   "Happy holidays", "Get well soon"])


def _system_log(c: _Ctx) -> str:
    return c.pick([
        f"Connection timeout to host db-{c.rng.randint(1, 9):02d}",
        f"Retrying job {c.rng.randint(1000, 9999)} after transient error",
        "Cache miss ratio above threshold",
        f"Disk usage at {c.rng.randint(60, 99)}% on /var/lib",
        "Health check passed",
    ])


def _crm_note(c: _Ctx) -> str:
    if c.rng.random() < 0.15:
        return f"{c.fake.name()} asked for a demo, call {c.fake.phone_number()}"
    return c.pick(["Met at conference, interested in pricing", "Sent follow-up deck",
                   "Not a fit this quarter", "Requested security review"])


def _adjuster_note(c: _Ctx) -> str:
    if c.rng.random() < 0.2:
        return f"Spoke with member {c.fake.name()} re: denied claim, appeal pending"
    return c.pick(["Pended for medical review", "Paid per contract", "Duplicate submission",
                   "Requested itemized bill"])


def _dispatch_note(c: _Ctx) -> str:
    if c.rng.random() < 0.15:
        return f"Customer asked driver to call {c.fake.phone_number()} on arrival"
    return c.pick(["Delivered on time", "Gate code required", "Rerouted due to weather",
                   "Signed by front desk"])


def _sparse_ssn_note(c: _Ctx) -> Optional[str]:
    r = c.rng.random()
    if r < 0.7:
        return None
    if r < 0.75:
        return f"Customer verified identity with SSN {_ssn(c)}"
    return c.pick(["Called back", "Updated mailing preference", "No answer"])


# ---------------------------------------------------------------------------
# Tables
# ---------------------------------------------------------------------------

P, T, M, A = "positive", "trap", "medical", "ambiguous"
PII, PHI, PCI, MED, NONE = ("pii",), ("phi",), ("pci",), ("medical_information",), ("None",)
PII_PHI = ("pii", "phi")
PII_PCI = ("pii", "pci")


def _tables() -> List[TableSpec]:
    start = date(2019, 1, 1)
    return [
        TableSpec("hc_patients", "healthcare", [
            Col("patient_id", lambda c, i: i, NONE, T, "surrogate int key"),
            Col("mrn", lambda c, i: f"MRN{c.digits(8)}", PII_PHI, P, "medical record number"),
            Col("first_name", lambda c, i: c.fake.first_name(), PII_PHI, P, "first name"),
            Col("last_name", lambda c, i: c.fake.last_name(), PII_PHI, P, "last name"),
            Col("dob", lambda c, i: c.fake.date_of_birth(minimum_age=1, maximum_age=95).isoformat(), PII_PHI, P, "date of birth"),
            Col("sex", lambda c, i: c.pick(["F", "M", "U"]), NONE + PII, A, "sex alone"),
            Col("zip5", lambda c, i: c.fake.zipcode(), PII_PHI, P, "5-digit zip"),
            Col("state", lambda c, i: c.fake.state_abbr(), NONE, T, "state alone"),
            Col("primary_language", lambda c, i: c.pick(_LANGS), NONE, T, "language (NRP-like)"),
            Col("insurance_member_id", lambda c, i: c.letters(3) + c.digits(9), PII_PHI, P, "insurance member id"),
            Col("pcp_npi", lambda c, i: "1" + c.digits(9), NONE + PII, A, "provider NPI (public)"),
            Col("created_at", lambda c, i: _date_between(c, start, 2000) + " 08:15:00", NONE, T, "record timestamp"),
        ]),
        TableSpec("hc_encounters", "healthcare", [
            Col("encounter_id", lambda c, i: 900000 + i, NONE, T, "surrogate int key"),
            Col("patient_id", lambda c, i: c.rng.randint(1, 500), NONE + PII_PHI, A, "FK to patients"),
            Col("admit_date", lambda c, i: _date_between(c, start, 2000), PII_PHI, P, "admission date"),
            Col("dx_code", lambda c, i: c.pick(_ICD), MED, M, "ICD-10 code"),
            Col("dx_desc", lambda c, i: c.pick(["Type 2 diabetes", "Essential hypertension", "Asthma", "Low back pain", "Anxiety disorder"]), MED, M, "diagnosis text"),
            Col("facility_name", lambda c, i: c.pick(_FACILITIES), NONE, T, "facility name (PERSON-like)"),
            Col("attending_notes", lambda c, i: _clinical_note(c), PHI, P, "notes naming patients in ~30%"),
            Col("discharge_disposition", lambda c, i: c.pick(["HOME", "SNF", "AMA", "EXPIRED", "TRANSFER"]), NONE + MED, A, "disposition code"),
            Col("los_days", lambda c, i: c.rng.randint(0, 21), NONE, T, "length of stay int"),
        ]),
        TableSpec("hc_drug_catalog", "healthcare", [
            Col("ndc", lambda c, i: f"{c.digits(5)}-{c.digits(4)}-{c.digits(2)}", NONE + MED, A, "NDC product code"),
            Col("drug_name", lambda c, i: c.pick(_DRUGS), MED + NONE, M, "drug name"),
            Col("manufacturer", lambda c, i: c.pick(_PHARMA), NONE, T, "pharma company (PERSON-like)"),
            Col("strength", lambda c, i: f"{c.pick([5, 10, 20, 40, 500])}mg", NONE, T, "dosage strength"),
            Col("route", lambda c, i: c.pick(["oral", "IV", "topical", "inhaled"]), NONE, T, "route"),
            Col("dea_schedule", lambda c, i: c.pick(["CII", "CIII", "CIV", "CV", "NONE"]), NONE, T, "DEA schedule"),
            Col("approval_date", lambda c, i: _date_between(c, date(1980, 1, 1), 15000), NONE, T, "approval date (not a person)"),
            Col("label_url", lambda c, i: f"https://labels.example.org/{c.digits(6)}", NONE, T, "label URL"),
        ]),
        TableSpec("fin_accounts", "finance", [
            Col("account_number", lambda c, i: c.digits(11), PII_PCI, P, "bank account number"),
            Col("routing_number", lambda c, i: _aba(c), PII_PCI + NONE, A, "ABA routing (bank, not person)"),
            Col("iban", lambda c, i: c.fake.iban(), PII_PCI, P, "IBAN"),
            Col("bank_identifier", lambda c, i: c.fake.swift(), PCI + NONE + PII, A, "SWIFT/BIC (bank code)"),
            Col("holder_name", lambda c, i: c.fake.name(), PII_PCI, P, "account holder"),
            Col("card_number", lambda c, i: _card(c), PCI, P, "Luhn-valid PAN"),
            Col("card_expiry", lambda c, i: f"{c.rng.randint(1, 12):02d}/{c.rng.randint(26, 31)}", PCI, P, "card expiry"),
            Col("card_last4", lambda c, i: c.digits(4), NONE + PCI, A, "last 4 of PAN"),
            Col("branch_city", lambda c, i: c.fake.city(), NONE, T, "bank branch city"),
            Col("currency", lambda c, i: c.pick(["USD", "EUR", "GBP", "JPY"]), NONE, T, "currency code"),
            Col("balance", lambda c, i: round(c.rng.uniform(-500, 250000), 2), NONE, T, "balance"),
            Col("status", lambda c, i: c.pick(_ACCOUNT_STATUS), NONE, T, "status code"),
        ]),
        TableSpec("fin_transactions", "finance", [
            Col("txn_id", lambda c, i: str(c.fake.uuid4()), NONE, T, "uuid"),
            Col("merchant_name", lambda c, i: c.pick(_MERCHANTS), NONE, T, "merchant (PERSON-like)"),
            Col("mcc", lambda c, i: c.pick(["5411", "5812", "5999", "4111", "7011"]), NONE, T, "merchant category code"),
            Col("amount", lambda c, i: round(c.rng.uniform(1, 2000), 2), NONE, T, "amount"),
            Col("txn_ts", lambda c, i: _date_between(c, start, 2000) + " 12:30:45", NONE, T, "timestamp"),
            Col("auth_code", lambda c, i: c.letters(1) + c.digits(1) + c.letters(1) + c.digits(3), NONE, T, "auth code"),
            Col("order_number", lambda c, i: _non_luhn_16(c), NONE, T, "16-digit non-Luhn number"),
            Col("customer_ip", lambda c, i: c.fake.ipv4_public(), PII, P, "customer IP"),
            Col("memo", lambda c, i: _txn_memo(c), PII, P, "memo with email in ~8%"),
            Col("device_fingerprint", lambda c, i: _sha(c), NONE + PII, A, "hash"),
            Col("country_code", lambda c, i: c.fake.country_code(), NONE, T, "ISO country code"),
        ]),
        TableSpec("retail_orders", "retail", [
            Col("order_id", lambda c, i: 100000 + i, NONE, T, "surrogate int key"),
            Col("order_ref", lambda c, i: c.letters(3) + c.digits(9), NONE, T, "insurance-shaped ref"),
            Col("sku", lambda c, i: f"{c.letters(1)}{c.rng.randint(10, 99)}.{c.rng.randint(0, 9)}", NONE, T, "ICD-shaped SKU"),
            Col("product_name", lambda c, i: f"{c.fake.last_name()} {c.pick(_ITEMS)}", NONE, T, "surname-led product"),
            Col("brand", lambda c, i: c.fake.company(), NONE, T, "company name"),
            Col("order_status", lambda c, i: c.pick(_STATUSES_8), NONE, T, "SWIFT-shaped status"),
            Col("ship_name", lambda c, i: c.fake.name(), PII, P, "recipient name"),
            Col("ship_address", lambda c, i: c.fake.street_address(), PII, P, "street address"),
            Col("ship_city", lambda c, i: c.fake.city(), PII, P, "customer city"),
            Col("ship_state", lambda c, i: c.fake.state(), NONE, T, "state name"),
            Col("ship_country", lambda c, i: c.fake.country(), NONE, T, "country name"),
            Col("ship_zip", lambda c, i: c.fake.zipcode(), PII, P, "customer zip"),
            Col("c_eml", lambda c, i: f"{c.fake.user_name()}@example.com", PII, P, "abbreviated email column"),
            Col("gift_message", lambda c, i: _gift_message(c), PII, P, "names in ~10%"),
            Col("promo_code", lambda c, i: c.pick(["SAVE20NOW", "WELCOME10", "FREESHIP", "BOGO2024"]), NONE, T, "promo code"),
            Col("store_region", lambda c, i: c.pick(["Northeast", "Midwest", "Southwest", "Pacific"]), NONE, T, "region"),
            Col("tracking_number", lambda c, i: "1Z" + c.letters(3, string.ascii_uppercase + string.digits) + c.digits(13), NONE, T, "carrier tracking"),
        ]),
        TableSpec("hr_employees", "hr", [
            Col("emp_id", lambda c, i: 5000 + i, NONE, T, "surrogate int key"),
            Col("employeeFullName", lambda c, i: c.fake.name(), PII, P, "camelCase name"),
            Col("workEmail", lambda c, i: f"{c.fake.user_name()}@example.com", PII, P, "camelCase email"),
            Col("personal_phone", lambda c, i: c.fake.phone_number(), PII, P, "phone"),
            Col("natl_id", lambda c, i: _ssn(c), PII, P, "SSN under abbreviated name"),
            Col("salary", lambda c, i: c.rng.randint(45000, 250000), NONE + PII, A, "compensation"),
            Col("job_title", lambda c, i: c.fake.job(), NONE, T, "job title"),
            Col("department", lambda c, i: c.pick(["Finance", "Engineering", "Sales", "HR", "Legal"]), NONE, T, "department"),
            Col("manager_name", lambda c, i: c.fake.name(), PII, P, "manager name"),
            Col("hire_date", lambda c, i: _date_between(c, start, 2000), NONE + PII, A, "hire date"),
            Col("birth_dt", lambda c, i: c.fake.date_of_birth(minimum_age=18, maximum_age=70).isoformat(), PII, P, "birth date abbreviated"),
            Col("emergency_contact", lambda c, i: f"{c.fake.name()} ({c.pick(['spouse', 'parent', 'sibling'])}) {c.fake.phone_number()}", PII, P, "free text contact"),
            Col("office_location", lambda c, i: f"Building {c.rng.randint(1, 9)}, {c.pick(['Austin', 'Denver', 'Boston'])}", NONE, T, "office site"),
            Col("badge_id", lambda c, i: f"B-{c.digits(6)}", NONE + PII, A, "badge id"),
        ]),
        TableSpec("iot_device_logs", "iot", [
            Col("device_id", lambda c, i: f"dev_{c.digits(5)}{c.letters(4, string.ascii_lowercase)}", NONE, T, "device id"),
            Col("mac_address", lambda c, i: _mac(c), NONE + PII, A, "MAC address"),
            Col("server_ip", lambda c, i: f"10.{c.rng.randint(0, 255)}.{c.rng.randint(0, 255)}.{c.rng.randint(1, 254)}", NONE + PII, A, "internal server IP"),
            Col("firmware_version", lambda c, i: f"v{c.rng.randint(1, 4)}.{c.rng.randint(0, 9)}.{c.rng.randint(0, 20)}", NONE, T, "version"),
            Col("log_level", lambda c, i: c.pick(_LOG_LEVELS), NONE, T, "8-letter caps level"),
            Col("message", lambda c, i: _system_log(c), NONE, T, "system log text"),
            Col("hostname", lambda c, i: f"web-prod-{c.rng.randint(1, 40):02d}.example.net", NONE, T, "hostname (URL-like)"),
            Col("error_code", lambda c, i: f"E{c.rng.randint(10, 99)}", NONE, T, "ICD-shaped error code"),
            Col("event_ts", lambda c, i: _date_between(c, start, 2000) + " 03:04:05", NONE, T, "timestamp"),
            Col("sensor_reading", lambda c, i: round(c.rng.uniform(-40, 120), 3), NONE, T, "float"),
        ]),
        TableSpec("saas_users", "saas", [
            Col("u_id", lambda c, i: i, NONE, T, "surrogate int key"),
            Col("u_nm", lambda c, i: c.fake.name(), PII, P, "opaque name column"),
            Col("u_em", lambda c, i: f"{c.fake.user_name()}@example.org", PII, P, "opaque email column"),
            Col("u_ph", lambda c, i: c.fake.phone_number(), PII, P, "opaque phone column"),
            Col("col_7", lambda c, i: f"{c.fake.user_name()}@example.com", PII, P, "fully opaque email"),
            Col("attr_a", lambda c, i: c.pick(["FREE", "PRO", "TEAM", "ENTERPRISE"]), NONE, T, "plan tier"),
            Col("tz", lambda c, i: c.pick(["America/Chicago", "Europe/Paris", "Asia/Tokyo", "America/New_York"]), NONE, T, "timezone (LOCATION-like)"),
            Col("last_login_ip", lambda c, i: c.fake.ipv4_public(), PII, P, "user IP"),
            Col("api_key_hash", lambda c, i: _sha(c), NONE, T, "sha256"),
            Col("referral_code", lambda c, i: c.letters(8), NONE, T, "8 caps letters (SWIFT-shaped)"),
            Col("signup_source", lambda c, i: c.pick(["Google Ads", "Facebook", "Referral", "Organic"]), NONE, T, "channel"),
        ]),
        TableSpec("support_tickets", "saas", [
            Col("ticket_id", lambda c, i: f"TCK-{c.digits(6)}", NONE, T, "ticket id"),
            Col("subject", lambda c, i: c.pick(["Login issue", "Billing question", "Feature request", "Bug report"]), NONE, T, "subject"),
            Col("agent_notes", lambda c, i: _sparse_ssn_note(c), PII, P, "70% null, SSN in ~5%"),
            Col("alt_phone", lambda c, i: c.sometimes(0.1, c.fake.phone_number()), PII, P, "90% null phone"),
            Col("priority", lambda c, i: c.pick(["P1", "P2", "P3", "P4"]), NONE, T, "priority"),
            Col("product_area", lambda c, i: c.pick(["Billing", "Auth", "Reports", "API"]), NONE, T, "area"),
            Col("opened_at", lambda c, i: _date_between(c, start, 2000) + " 09:00:00", NONE, T, "timestamp"),
        ]),
        TableSpec("crm_contacts", "crm", [
            Col("contact_id", lambda c, i: 70000 + i, NONE, T, "surrogate int key"),
            Col("full_address", lambda c, i: c.fake.address().replace("\n", ", "), PII, P, "single-line address"),
            Col("home_lat", lambda c, i: round(float(c.fake.latitude()), 5), PII + NONE, A, "home latitude"),
            Col("vehicle_vin", lambda c, i: c.fake.vin(), PII, P, "VIN"),
            Col("drivers_license", lambda c, i: c.letters(1) + c.digits(7), PII, P, "driver license"),
            Col("passport_no", lambda c, i: c.digits(9), PII, P, "passport number"),
            Col("profile_url", lambda c, i: f"https://profiles.example.com/in/{c.fake.user_name()}", PII, P, "personal profile URL"),
            Col("company_website", lambda c, i: f"https://www.{c.fake.domain_word()}.example.com/", NONE, T, "company URL"),
            Col("lead_score", lambda c, i: c.rng.randint(0, 100), NONE, T, "score int"),
            Col("industry", lambda c, i: c.pick(["Healthcare", "Retail", "Manufacturing", "Finance"]), NONE, T, "industry"),
            Col("notes_freeform", lambda c, i: _crm_note(c), PII, P, "name + phone in ~15%"),
        ]),
        # ---------------- holdout split ----------------
        TableSpec("ho_claims", "insurance", split="holdout", columns=[
            Col("claim_id", lambda c, i: 3000000 + i, NONE, T, "internal key"),
            Col("member_no", lambda c, i: "W" + c.digits(9), PII_PHI, P, "insurance member number"),
            Col("sub_tin", lambda c, i: _ssn(c), PII_PHI, P, "subscriber SSN, opaque name"),
            Col("rendering_provider", lambda c, i: f"Dr. {c.fake.name()}", PII + NONE, A, "provider name"),
            Col("service_dt", lambda c, i: _date_between(c, start, 2000), PII_PHI, P, "date of service"),
            Col("billed_amt", lambda c, i: round(c.rng.uniform(50, 9000), 2), NONE, T, "amount"),
            Col("cpt_code", lambda c, i: c.pick(["99213", "99214", "80053", "93000", "71046"]), MED + NONE, M, "procedure code"),
            Col("pos_code", lambda c, i: c.pick(["11", "21", "22", "23", "81"]), NONE, T, "place-of-service code"),
            Col("payer_name", lambda c, i: c.pick(["Aetna", "Cigna", "Humana", "Kaiser Permanente", "Anthem"]), NONE, T, "insurer company"),
            Col("adjuster_notes", lambda c, i: _adjuster_note(c), PII_PHI, P, "member name in ~20%"),
            Col("facility_zip", lambda c, i: c.fake.zipcode(), NONE, T, "facility (business) zip"),
            Col("patient_acct_no", lambda c, i: "A" + c.digits(8), PII_PHI, P, "patient account number"),
        ]),
        TableSpec("ho_loyalty", "retail", split="holdout", columns=[
            Col("cust_key", lambda c, i: 880000 + i, NONE, T, "internal key"),
            Col("customer_account_number", lambda c, i: c.digits(10), PII, P, "customer account number"),
            Col("mobile", lambda c, i: c.fake.phone_number(), PII, P, "phone, no 'phone' in name"),
            Col("home_addr_line1", lambda c, i: c.fake.street_address(), PII, P, "home street"),
            Col("cust_dob", lambda c, i: c.fake.date_of_birth(minimum_age=18, maximum_age=90).isoformat(), PII, P, "birth date"),
            Col("referral_email", lambda c, i: f"{c.fake.user_name()}@example.net", PII, P, "email"),
            Col("member_since", lambda c, i: _date_between(c, start, 2000), NONE + PII, A, "enrollment date"),
            Col("store_city", lambda c, i: c.fake.city(), NONE, T, "store city"),
            Col("store_addr", lambda c, i: c.fake.street_address(), NONE, T, "store street address"),
            Col("pkg_size", lambda c, i: c.pick(["12 oz", "1 lb", "500 ml", "6 pack"]), NONE, T, "package size"),
            Col("color", lambda c, i: c.pick(["Red", "Navy", "Charcoal", "Ivory"]), NONE, T, "color"),
            Col("points_balance", lambda c, i: c.rng.randint(0, 50000), NONE, T, "points"),
        ]),
        TableSpec("ho_fleet", "logistics", split="holdout", columns=[
            Col("vehicle_id", lambda c, i: 400 + i, NONE, T, "internal key"),
            Col("vin_number", lambda c, i: c.fake.vin(), NONE + PII, A, "fleet (company) VIN"),
            Col("driver_name", lambda c, i: c.fake.name(), PII, P, "driver name"),
            Col("driver_license_no", lambda c, i: c.letters(1) + c.digits(8), PII, P, "driver license"),
            Col("depot_address", lambda c, i: c.fake.address().replace("\n", ", "), NONE, T, "depot (business) address"),
            Col("route_code", lambda c, i: c.pick(["RTNORTH1", "RTSOUTH2", "RTEAST03", "RTWEST04"]), NONE, T, "8-char caps code"),
            Col("telematics_unit_id", lambda c, i: f"TU-{c.digits(7)}", NONE, T, "device id"),
            Col("gps_lat", lambda c, i: round(float(c.fake.latitude()), 5), NONE + PII, A, "vehicle latitude"),
            Col("odometer", lambda c, i: c.rng.randint(1000, 300000), NONE, T, "odometer"),
            Col("dispatcher_notes", lambda c, i: _dispatch_note(c), PII, P, "phone in ~15%"),
        ]),
    ]


TABLES: List[TableSpec] = _tables()


def build_tables(n_rows: int = 500, seed: int = SEED) -> Dict[str, "Any"]:
    """Return {table_name: pandas.DataFrame}. Deterministic for a given (n_rows, seed)."""
    import pandas as pd
    from faker import Faker

    out = {}
    for t_idx, spec in enumerate(TABLES):
        fake = Faker("en_US")
        fake.seed_instance(seed + t_idx)
        ctx = _Ctx(fake, random.Random(seed + t_idx))
        rows = [{col.name: col.gen(ctx, i) for col in spec.columns} for i in range(1, n_rows + 1)]
        out[spec.name] = pd.DataFrame(rows, columns=[c.name for c in spec.columns], dtype=object)
    return out


def gold_rows() -> List[Dict[str, str]]:
    """One row per column: table, column, domain, accepted (pipe-joined), kind, case."""
    return [
        {
            "table_name": spec.name,
            "column_name": col.name,
            "domain": spec.domain,
            "accepted": "|".join(col.accepted),
            "kind": col.kind,
            "case": col.case,
            "split": spec.split,
        }
        for spec in TABLES
        for col in spec.columns
    ]

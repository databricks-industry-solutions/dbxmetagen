#!/usr/bin/env python
"""Score PI classification against the labeled benchmark in tests/data/pi_benchmark_spec.py.

Subcommands
-----------
deterministic   Run only the Presidio layer locally (no Databricks), from any source tree,
                so two versions can be compared on identical data:

    python scripts/score_pi_benchmark.py deterministic --src src --label new
    python scripts/score_pi_benchmark.py deterministic --src /tmp/dev-wt/src --label old

score           Pull end-to-end PI output (LLM + Presidio) from metadata_generation_log
                through a SQL warehouse and score it:

    python scripts/score_pi_benchmark.py score --profile <PROFILE> --warehouse <ID> \\
        --log-table <catalog>.<schema>.metadata_generation_log \\
        --bench-catalog <catalog> --since "2026-12-21 18:00:00" --label after

compare         Paired comparison of two result files written by the commands above:

    python scripts/score_pi_benchmark.py compare before after

Results are written to .scratch/pi_bench/<label>.json (gitignored).

Metric definitions (ambiguous columns are reported but excluded):
* flagged        predicted type is pii, phi or pci
* recall         positives flagged / positives
* exact          prediction is one of the column's accepted labels
* trap FP rate   traps whose prediction is anything other than None / traps
* precision      flagged positives / all flagged columns (traps and medical included)
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from collections import Counter, defaultdict
from typing import Dict, List, Optional

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(REPO, "tests", "data"))
import pi_benchmark_spec as spec  # noqa: E402

OUT_DIR = os.path.join(REPO, ".scratch", "pi_bench")
SENSITIVE = set(spec.SENSITIVE_TYPES)


# ---------------------------------------------------------------------------
# Scoring
# ---------------------------------------------------------------------------


def _norm(t: Optional[str]) -> str:
    if t is None:
        return "None"
    t = str(t).strip()
    return "None" if t.lower() in ("", "none", "null", "non-sensitive") else t.lower()


def score(preds: Dict[str, str], split: str = "all") -> dict:
    """preds: {"table.column": predicted type}. Returns metrics + per-column detail.

    split: "dev", "holdout" or "all" (see TableSpec.split).
    """
    gold = [g for g in spec.gold_rows() if split == "all" or g["split"] == split]
    detail = []
    for g in gold:
        key = f"{g['table_name']}.{g['column_name']}"
        accepted = g["accepted"].split("|")
        pred = preds.get(key)
        p = _norm(pred) if pred is not None else None
        detail.append({
            "key": key, "kind": g["kind"], "domain": g["domain"], "case": g["case"],
            "accepted": accepted, "pred": p,
            "flagged": p in SENSITIVE if p else False,
            "exact": p is not None and (p in [a.lower() if a != "None" else "None" for a in accepted]),
        })
    scored = [d for d in detail if d["kind"] != "ambiguous" and d["pred"] is not None]
    pos = [d for d in scored if d["kind"] == "positive"]
    traps = [d for d in scored if d["kind"] == "trap"]
    med = [d for d in scored if d["kind"] == "medical"]
    flagged = [d for d in scored if d["flagged"]]
    tp = sum(d["flagged"] for d in pos)

    def rate(n, d):
        return round(n / d, 3) if d else None

    by_domain = {}
    for dom in sorted({d["domain"] for d in scored}):
        dp = [d for d in pos if d["domain"] == dom]
        dt = [d for d in traps if d["domain"] == dom]
        by_domain[dom] = {
            "recall": rate(sum(d["flagged"] for d in dp), len(dp)),
            "trap_fp_rate": rate(sum(d["pred"] != "None" for d in dt), len(dt)),
            "n_pos": len(dp), "n_trap": len(dt),
        }
    return {
        "n_columns": len(detail),
        "n_missing": sum(d["pred"] is None for d in detail),
        "recall": rate(tp, len(pos)),
        "exact_recall": rate(sum(d["exact"] for d in pos), len(pos)),
        "precision": rate(tp, len(flagged)),
        "trap_fp_rate": rate(sum(d["pred"] != "None" for d in traps), len(traps)),
        "medical_exact": rate(sum(d["exact"] for d in med), len(med)),
        "counts": {"positives": len(pos), "traps": len(traps), "medical": len(med),
                   "flagged": len(flagged), "tp": tp},
        "by_domain": by_domain,
        "missed_positives": [d["key"] for d in pos if not d["flagged"]],
        "trap_false_positives": [f"{d['key']} -> {d['pred']}" for d in traps if d["pred"] != "None"],
        "ambiguous": {d["key"]: d["pred"] for d in detail if d["kind"] == "ambiguous"},
        "missing": [d["key"] for d in detail if d["pred"] is None],
        "detail": detail,
    }


def _print_splits(label: str, preds: Dict[str, str]) -> None:
    for sp in ("dev", "holdout"):
        r = score(preds, sp)
        if r["n_columns"]:
            print(f"  [{sp:7s}] recall {r['recall']}  precision {r['precision']}  "
                  f"trap FP {r['trap_fp_rate']}  (pos {r['counts']['positives']}, traps {r['counts']['traps']})")


def _print_summary(label: str, r: dict) -> None:
    print(f"\n=== {label} ===")
    print(f"columns {r['n_columns']} (missing predictions: {r['n_missing']})")
    print(f"recall {r['recall']}  exact {r['exact_recall']}  precision {r['precision']}  "
          f"trap FP rate {r['trap_fp_rate']}  medical exact {r['medical_exact']}")
    print(f"counts {r['counts']}")
    for dom, m in r["by_domain"].items():
        print(f"  {dom:11s} recall {m['recall']}  trap FP {m['trap_fp_rate']}  "
              f"(pos {m['n_pos']}, traps {m['n_trap']})")
    if r["missed_positives"]:
        print("missed positives:", ", ".join(r["missed_positives"]))
    if r["trap_false_positives"]:
        print("trap false positives:", ", ".join(r["trap_false_positives"]))


def _save(label: str, payload: dict) -> str:
    os.makedirs(OUT_DIR, exist_ok=True)
    path = os.path.join(OUT_DIR, f"{label}.json")
    with open(path, "w") as f:
        json.dump(payload, f, indent=2, default=str)
    return path


# ---------------------------------------------------------------------------
# deterministic: Presidio layer only, any source tree
# ---------------------------------------------------------------------------


def cmd_deterministic(args) -> None:
    import logging
    import importlib

    logging.disable(logging.CRITICAL)
    sys.path.insert(0, os.path.abspath(args.src))
    dp = importlib.import_module("dbxmetagen.deterministic_pi")
    analyzer = dp.get_analyzer_engine()
    tables = spec.build_tables(n_rows=args.rows)
    has_evidence = hasattr(dp, "analyze_column_evidence")
    preds, evidence = {}, {}
    for name, pdf in tables.items():
        # Mirror production sampling: old code saw the LLM sample (sample_size rows,
        # nulls included); new code scans up to pi_scan_sample_size distinct values.
        llm_rows = pdf.head(args.sample_size)
        for col in pdf.columns:
            key = f"{name}.{col}"
            if has_evidence:
                ev = dp.analyze_column_evidence(
                    analyzer, col, pdf[col].tolist(), score_threshold=args.threshold,
                    max_values=args.scan_size,
                )
                cls = ev["classification"]
                evidence[key] = ev["evidence"]
            else:
                cls, _ = dp.classify_column(analyzer, col, llm_rows[col].tolist(), args.threshold)
                evidence[key] = "flagged" if cls != "Non-sensitive" else "none"
            # Map the deterministic category to the PI type vocabulary.
            parts = {p.strip() for p in cls.split(",")}
            if "PHI" in parts:
                t = "phi"
            elif "PCI" in parts:
                t = "pci"
            elif "PII" in parts:
                t = "pii"
            elif "MEDICAL_INFORMATION" in parts:
                t = "medical_information"
            else:
                t = "None"
            preds[key] = t
    r = score(preds)
    r["evidence"] = dict(Counter(evidence.values()))
    r["mode"] = "deterministic"
    r["src"] = os.path.abspath(args.src)
    _print_summary(f"{args.label} (deterministic layer)", r)
    _print_splits(args.label, preds)
    print("evidence grades:", r["evidence"])
    print("saved", _save(args.label, r))


# ---------------------------------------------------------------------------
# score: end-to-end PI output from metadata_generation_log
# ---------------------------------------------------------------------------


def _sql(profile: str, warehouse: str, statement: str) -> List[list]:
    body = {"warehouse_id": warehouse, "statement": statement, "wait_timeout": "50s",
            "format": "JSON_ARRAY", "disposition": "INLINE"}
    out = subprocess.run(
        ["databricks", "-p", profile, "api", "post", "/api/2.0/sql/statements",
         "--json", json.dumps(body)],
        capture_output=True, text=True, check=True,
    )
    resp = json.loads(out.stdout)
    while resp.get("status", {}).get("state") in ("PENDING", "RUNNING"):
        time.sleep(3)
        out = subprocess.run(
            ["databricks", "-p", profile, "api", "get",
             f"/api/2.0/sql/statements/{resp['statement_id']}"],
            capture_output=True, text=True, check=True,
        )
        resp = json.loads(out.stdout)
    state = resp.get("status", {}).get("state")
    if state != "SUCCEEDED":
        raise RuntimeError(f"SQL {state}: {resp.get('status', {}).get('error')}")
    rows = resp.get("result", {}).get("data_array", []) or []
    chunk = resp.get("result", {}).get("next_chunk_internal_link")
    while chunk:
        out = subprocess.run(["databricks", "-p", profile, "api", "get", chunk],
                             capture_output=True, text=True, check=True)
        part = json.loads(out.stdout)
        rows += part.get("data_array", []) or []
        chunk = part.get("next_chunk_internal_link")
    return rows


def cmd_score(args) -> None:
    prefix = f"{args.bench_catalog}.{args.bench_schema}."
    since = f"AND _created_at >= TIMESTAMP '{args.since}'" if args.since else ""
    q = f"""
        SELECT table, column_name, type, classification, confidence, presidio_results
        FROM {args.log_table}
        WHERE metadata_type = 'pi' AND ddl_type = 'column'
          AND startswith(table, '{prefix}') {since}
        QUALIFY ROW_NUMBER() OVER (PARTITION BY table, column_name ORDER BY _created_at DESC) = 1
    """
    rows = _sql(args.profile, args.warehouse, q)
    preds, conf = {}, {}
    for table, column, typ, _cls, confidence, _presidio in rows:
        key = f"{table[len(prefix):]}.{column}"
        preds[key] = typ
        conf[key] = float(confidence) if confidence is not None else None
    r = score(preds)
    for d in r["detail"]:
        d["confidence"] = conf.get(d["key"])
    r["mode"] = "end_to_end"
    r["since"] = args.since
    _print_summary(f"{args.label} (end to end)", r)
    _print_splits(args.label, preds)
    print("saved", _save(args.label, r))


# ---------------------------------------------------------------------------
# compare: paired per-column diff
# ---------------------------------------------------------------------------


def cmd_compare(args) -> None:
    a = json.load(open(os.path.join(OUT_DIR, f"{args.a}.json")))
    b = json.load(open(os.path.join(OUT_DIR, f"{args.b}.json")))
    print(f"{'metric':16s} {args.a:>12s} {args.b:>12s}")
    for m in ("recall", "exact_recall", "precision", "trap_fp_rate", "medical_exact"):
        print(f"{m:16s} {str(a[m]):>12s} {str(b[m]):>12s}")
    da = {d["key"]: d for d in a["detail"]}
    db = {d["key"]: d for d in b["detail"]}
    groups = defaultdict(list)
    for k, x in da.items():
        y = db.get(k)
        if not y or x["pred"] == y["pred"]:
            continue
        if x["kind"] == "ambiguous":
            groups["ambiguous changed"].append(f"{k}: {x['pred']} -> {y['pred']}")
        elif x["exact"] and not y["exact"]:
            groups["REGRESSED (was right, now wrong)"].append(f"{k} [{x['kind']}]: {x['pred']} -> {y['pred']}")
        elif y["exact"] and not x["exact"]:
            groups["fixed (was wrong, now right)"].append(f"{k} [{x['kind']}]: {x['pred']} -> {y['pred']}")
        else:
            groups["changed, still wrong"].append(f"{k} [{x['kind']}]: {x['pred']} -> {y['pred']}")
    for g in ("REGRESSED (was right, now wrong)", "fixed (was wrong, now right)",
              "changed, still wrong", "ambiguous changed"):
        items = groups.get(g, [])
        print(f"\n{g}: {len(items)}")
        for it in items:
            print("  " + it)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    d = sub.add_parser("deterministic")
    d.add_argument("--src", default=os.path.join(REPO, "src"))
    d.add_argument("--label", required=True)
    d.add_argument("--rows", type=int, default=500)
    d.add_argument("--sample-size", type=int, default=5)
    d.add_argument("--scan-size", type=int, default=20)
    d.add_argument("--threshold", type=float, default=0.6)
    d.set_defaults(fn=cmd_deterministic)

    s = sub.add_parser("score")
    s.add_argument("--profile", required=True)
    s.add_argument("--warehouse", required=True)
    s.add_argument("--log-table", required=True)
    s.add_argument("--bench-catalog", required=True)
    s.add_argument("--bench-schema", default=spec.BENCHMARK_SCHEMA)
    s.add_argument("--since", default="")
    s.add_argument("--label", required=True)
    s.set_defaults(fn=cmd_score)

    c = sub.add_parser("compare")
    c.add_argument("a")
    c.add_argument("b")
    c.set_defaults(fn=cmd_compare)

    args = ap.parse_args()
    args.fn(args)


if __name__ == "__main__":
    main()

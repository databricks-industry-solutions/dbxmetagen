#!/usr/bin/env python
"""Fast PI prompt loop: real PIPrompt + real Presidio + a real serving endpoint, on the
synthetic benchmark (tests/data/pi_benchmark_spec.py). No job, no deploy, about 3 minutes.

It rebuilds the PI prompt exactly as the job does for each 10-column chunk (5 LLM sample
rows, 100-row Presidio scan pool, column name + data type metadata), sends it to the
endpoint, and scores the answers. Point --src at another checkout to compare versions:

    python scripts/pi_prompt_loop.py --profile <PROFILE> --src src --label new \
        --model databricks-claude-sonnet-5-5
    python scripts/pi_prompt_loop.py --profile <PROFILE> --src /tmp/old-wt/src --label old
    python scripts/score_pi_benchmark.py compare old new

Only synthetic benchmark data is sent to the endpoint. Requires the pi extra
(presidio + en_core_web_md) and faker in the local environment.
"""
import argparse, json, os, re, subprocess, sys, tempfile, types, logging
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import MagicMock

logging.disable(logging.CRITICAL)
_orig_makedirs = os.makedirs
# Older checkouts create the /Volumes log dir outside their try block; skip it locally.
os.makedirs = lambda p, *a, **k: None if str(p).startswith('/Volumes') else _orig_makedirs(p, *a, **k)
ap = argparse.ArgumentParser()
ap.add_argument("--src", required=True)
ap.add_argument("--label", required=True)
ap.add_argument("--model", default="databricks-claude-sonnet-4-6")
ap.add_argument("--profile", required=True, help="Databricks CLI profile")
ap.add_argument("--repo", default=os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
ap.add_argument("--seed", type=int, default=7)
ap.add_argument("--stats", action="store_true")
args = ap.parse_args()

for m in ["pyspark", "pyspark.sql", "pyspark.sql.functions", "pyspark.sql.types", "pyspark.sql.window",
          "pyspark.sql.utils", "pyspark.errors", "databricks", "databricks.sdk", "databricks.sdk.service",
          "databricks.sdk.service.catalog", "mlflow", "openai"]:
    sys.modules.setdefault(m, MagicMock())
sys.path.insert(0, os.path.abspath(args.src))
sys.path.insert(0, os.path.join(args.repo, "tests", "data"))
sys.path.insert(0, os.path.join(args.repo, "scripts"))
import pandas as pd
import pi_benchmark_spec as spec
import score_pi_benchmark as scorer
from dbxmetagen.prompts import PIPrompt, TableContext
import yaml

rules = yaml.safe_load(open(os.path.join(args.src, "dbxmetagen", "variables.yml")))["variables"]["pi_classification_rules"]["default"]
cfg = types.SimpleNamespace(
    include_deterministic_pi=True, presidio_score_threshold=0.6, pi_scan_sample_size=20,
    catalog_name="c", schema_name="s", volume_name="v", current_user="u@example.com",
    spacy_model_names="en_core_web_md", acro_content={}, pi_classification_rules=rules,
    solo_medical_identifier="pii",
)


def col_meta(df):
    out = {}
    for c in df.columns:
        s = df[c]
        nn = s.dropna()
        dtype = "bigint" if nn.map(lambda v: isinstance(v, int)).all() and len(nn) else (
            "double" if nn.map(lambda v: isinstance(v, (int, float))).all() and len(nn) else "string")
        lens = nn.astype(str).str.len()
        out[c] = {"col_name": c, "data_type": dtype}
        if args.stats:
            out[c].update({"num_nulls": str(int(s.isna().sum())),
                           "distinct_count": str(int(nn.nunique())),
                           "avg_col_len": str(int(lens.mean())) if len(lens) else "0",
                           "max_col_len": str(int(lens.max())) if len(lens) else "0"})
    return out


def chunk_rows(pool, cols, n=5):
    sub = pool[cols]
    thr = max(1, len(cols) // 2)
    nulls = sub.isna().sum(axis=1)
    f = sub[nulls < thr]
    return (f if len(f) >= n else sub).head(n).reset_index(drop=True)


def call(messages):
    body = {"messages": messages, "max_tokens": 8192}
    # Claude 5.x endpoints reject temperature (see dbxmetagen.llm_compat).
    if not re.search(r"claude-(sonnet|opus|haiku)-5|fable", args.model):
        body["temperature"] = 0.1
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
        json.dump(body, f)
    out = subprocess.run(["databricks", "-p", args.profile, "api", "post",
                          f"/serving-endpoints/{args.model}/invocations", "--json", f"@{f.name}"],
                         capture_output=True, text=True)
    os.unlink(f.name)
    if out.returncode:
        raise RuntimeError(out.stderr[:300])
    txt = json.loads(out.stdout)["choices"][0]["message"]["content"]
    if isinstance(txt, list):
        txt = "".join(p.get("text", "") for p in txt if isinstance(p, dict))
    m = re.search(r"\{.*\}", txt, re.S)
    return json.loads(m.group(0))


tables = spec.build_tables(n_rows=500)
jobs = []
for name, df in tables.items():
    pool = df.sample(n=100, random_state=args.seed).reset_index(drop=True)
    cols = list(df.columns)
    for i in range(0, len(cols), 10):
        jobs.append((name, pool, cols[i:i + 10]))


def run(job):
    name, pool, cols = job
    chunk = chunk_rows(pool, cols)
    p = PIPrompt.__new__(PIPrompt)
    p.config = cfg
    try:
        p.table_context = TableContext(scan_pool=pool)
    except TypeError:
        p.table_context = TableContext()
    p.full_table_name = f"benchmark_catalog.{spec.BENCHMARK_SCHEMA}.{name}"
    cc = chunk.astype(object).where(chunk.notna(), None).to_dict(orient="split")
    cc["column_metadata"] = col_meta(pool[cols])
    p.prompt_content = {"table_name": p.full_table_name, "column_contents": cc}
    msgs = p.create_prompt_template()["pi"]
    resp = call(msgs)
    names = resp.get("columns") or cols
    out = {}
    for c, cont in zip(names, resp.get("column_contents", [])):
        out[f"{name}.{c}"] = (cont.get("type"), cont.get("confidence"))
    return out


preds, conf = {}, {}
with ThreadPoolExecutor(4) as ex:
    for res in ex.map(run, jobs):
        for k, (t, c) in res.items():
            preds[k], conf[k] = t, c
r = scorer.score(preds)
for d in r["detail"]:
    d["confidence"] = conf.get(d["key"])
r["mode"] = "llm_loop"
scorer._print_summary(args.label, r)
scorer._print_splits(args.label, preds)
print("saved", scorer._save(args.label, r))

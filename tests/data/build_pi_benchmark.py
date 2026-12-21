# Databricks notebook source
# MAGIC %md
# MAGIC # PI Classification Benchmark Builder
# MAGIC
# MAGIC Writes the labeled PI benchmark defined in `pi_benchmark_spec.py` (same folder):
# MAGIC 11 synthetic tables across healthcare, finance, retail, HR, IoT, SaaS and CRM, with
# MAGIC a gold label for every column (positives, false-positive traps, clinical vocabulary,
# MAGIC ambiguous cases).
# MAGIC
# MAGIC 1. Run this notebook with `catalog_name` set.
# MAGIC 2. Run PI mode on `<catalog>.uat_pi_bench.*` (metadata_generator_job, `mode=pi`).
# MAGIC 3. Score: `python scripts/score_pi_benchmark.py score ...` (see the script docstring).
# MAGIC
# MAGIC Tables are managed Delta with empty comments. Data is deterministic (seeded).
# MAGIC Gold labels go to `<catalog>.<eval_schema>.uat_expected_pi_bench`.

# COMMAND ----------

# MAGIC %pip install -qqqq faker

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import os
import sys

dbutils.widgets.text("catalog_name", "", "Target Catalog (required)")
dbutils.widgets.text("schema_name", "uat_pi_bench", "Benchmark Schema")
dbutils.widgets.text("eval_schema", "uat_eval", "Gold Expectations Schema")
dbutils.widgets.text("rows", "500", "Rows per table")

catalog_name = dbutils.widgets.get("catalog_name").strip()
schema_name = dbutils.widgets.get("schema_name").strip()
eval_schema = dbutils.widgets.get("eval_schema").strip()
n_rows = int(dbutils.widgets.get("rows").strip() or "500")
assert catalog_name, "catalog_name is required"

# The spec module sits next to this notebook (workspace files / bundle sync).
sys.path.insert(0, os.getcwd())
import pi_benchmark_spec as spec  # noqa: E402

# COMMAND ----------

from pyspark.sql import types as T  # noqa: E402


def _spark_type(values):
    vals = [v for v in values if v is not None]
    if vals and all(isinstance(v, bool) for v in vals):
        return T.BooleanType()
    if vals and all(isinstance(v, int) and not isinstance(v, bool) for v in vals):
        return T.LongType()
    if vals and all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in vals):
        return T.DoubleType()
    return T.StringType()


def _cast(v, t):
    if v is None:
        return None
    if isinstance(t, T.StringType):
        return str(v)
    if isinstance(t, T.DoubleType):
        return float(v)
    return v


spark.sql(f"DROP SCHEMA IF EXISTS `{catalog_name}`.`{schema_name}` CASCADE")
spark.sql(f"CREATE SCHEMA `{catalog_name}`.`{schema_name}`")

tables = spec.build_tables(n_rows=n_rows)
for name, pdf in tables.items():
    schema = T.StructType([
        T.StructField(c, _spark_type(pdf[c].tolist()), True) for c in pdf.columns
    ])
    rows = [
        tuple(_cast(v, f.dataType) for v, f in zip(rec, schema.fields))
        for rec in pdf.itertuples(index=False, name=None)
    ]
    sdf = spark.createDataFrame(rows, schema)
    sdf.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"`{catalog_name}`.`{schema_name}`.`{name}`"
    )
    print(f"  {schema_name}.{name}: {sdf.count()} rows, {len(sdf.columns)} cols")

# COMMAND ----------

import pandas as pd  # noqa: E402

gold = pd.DataFrame(spec.gold_rows())
gold.insert(0, "scenario", schema_name)
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog_name}`.`{eval_schema}`")
spark.createDataFrame(gold).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"`{catalog_name}`.`{eval_schema}`.`uat_expected_pi_bench`"
)
print(f"Gold: {eval_schema}.uat_expected_pi_bench ({len(gold)} columns)")
print(gold.groupby("kind").size().to_string())

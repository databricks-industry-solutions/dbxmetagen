"""Ontology fit diagnostic: a one-sided warning that an ontology fits an estate poorly.

The entity classifier picks from a closed list, so a confident, exact label can still be
wrong. A LOW score here is good evidence of misfit; a high score proves nothing. Callers
must only ever surface the warning, never a "good fit" message.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional

FIT_VIEW = "ontology_fit_summary"
# Cutoffs for the warning. Provisional, from one known-good / known-bad pairing (the same
# 7-table commercial star schema): general scored mean confidence 0.95, fhir_r4 0.18, while
# both had 100% exact labels -- the classifier picks a real type from the closed list and is
# simply unsure. Mean confidence is therefore the main signal; the other two catch cruder
# misfits. Recalibrate as more pairings are measured.
LOW_MEAN_CONFIDENCE = 0.50
LOW_EXACT_PCT = 0.50
HIGH_GENERIC_PCT = 0.30
# Labels that mean "the classifier found nothing specific".
GENERIC_TYPES = ("datatable", "unknown", "thing", "entity")


def fit_summary_sql(catalog: str, schema: str) -> str:
    """One row per ontology bundle in the output schema.

    n_tables: tables with a primary entity. pct_exact: share of auto-discovered entities whose
    label was an exact match (rows with unknown snap_exact are left out). pct_generic: share of
    primary entities typed as a generic placeholder. mean_confidence: of primary entities.
    pct_columns_linked: columns of those tables whose ontology column property links to an
    entity type, over all their columns in the column knowledge base.
    """
    fq = f"{catalog}.{schema}"
    generic = ", ".join(f"'{g}'" for g in GENERIC_TYPES)
    return f"""
    WITH ent AS (
        SELECT COALESCE(NULLIF(ontology_bundle, ''), '(default)') AS bundle,
               entity_type, entity_role, confidence,
               attributes['snap_exact'] AS snap, source_tables
        FROM {fq}.ontology_entities
        WHERE COALESCE(auto_discovered, TRUE) = TRUE
    ),
    prim AS (
        SELECT bundle, entity_type, confidence, source_tables[0] AS table_name
        FROM ent WHERE entity_role = 'primary' AND SIZE(source_tables) > 0
    ),
    tbl AS (SELECT DISTINCT bundle, table_name FROM prim),
    cols AS (
        SELECT t.bundle, COUNT(*) AS n_cols,
               SUM(CASE WHEN cp.linked_entity_type IS NOT NULL THEN 1 ELSE 0 END) AS n_linked
        FROM tbl t
        JOIN {fq}.column_knowledge_base c ON c.table_name = t.table_name
        LEFT JOIN {fq}.ontology_column_properties cp
               ON cp.table_name = c.table_name AND cp.column_name = c.column_name
        GROUP BY t.bundle
    ),
    exact AS (
        SELECT bundle,
               AVG(CASE WHEN snap = 'true' THEN 1.0 WHEN snap = 'false' THEN 0.0 END) AS pct_exact,
               SUM(CASE WHEN snap IS NOT NULL THEN 1 ELSE 0 END) AS n_snap_known
        FROM ent GROUP BY bundle
    ),
    p AS (
        SELECT bundle, COUNT(DISTINCT table_name) AS n_tables,
               AVG(CASE WHEN LOWER(entity_type) IN ({generic}) THEN 1.0 ELSE 0.0 END) AS pct_generic,
               AVG(confidence) AS mean_confidence
        FROM prim GROUP BY bundle
    )
    SELECT p.bundle, p.n_tables,
           ROUND(e.pct_exact, 3) AS pct_exact, e.n_snap_known,
           ROUND(p.pct_generic, 3) AS pct_generic,
           ROUND(p.mean_confidence, 3) AS mean_confidence,
           ROUND(c.n_linked / NULLIF(c.n_cols, 0), 3) AS pct_columns_linked
    FROM p
    LEFT JOIN exact e ON e.bundle = p.bundle
    LEFT JOIN cols c ON c.bundle = p.bundle
    """


def fit_warning(row: Dict[str, Any]) -> Optional[str]:
    """Warning text for a low-fit bundle, or None. Never returns a positive verdict.

    Warns when mean entity confidence < LOW_MEAN_CONFIDENCE, the share of exact labels
    < LOW_EXACT_PCT, or the share of generic types > HIGH_GENERIC_PCT.
    """
    def _f(k):
        v = row.get(k)
        try:
            return None if v is None else float(v)
        except (TypeError, ValueError):
            return None

    reasons: List[str] = []
    exact = _f("pct_exact")
    generic = _f("pct_generic")
    mean_conf = _f("mean_confidence")
    if mean_conf is not None and mean_conf < LOW_MEAN_CONFIDENCE:
        reasons.append(f"mean entity confidence is {mean_conf:.2f}")
    if exact is not None and exact < LOW_EXACT_PCT:
        reasons.append(f"only {exact:.0%} of entity labels matched the ontology exactly")
    if generic is not None and generic > HIGH_GENERIC_PCT:
        reasons.append(f"{generic:.0%} of tables got a generic type")
    if not reasons:
        return None
    return ("Low ontology fit: " + "; ".join(reasons)
            + ". Consider 'none' (no ontology) or a custom ontology.")


def create_fit_view(spark, catalog: str, schema: str) -> bool:
    """Best-effort CREATE OR REPLACE VIEW; returns False if the inputs are missing."""
    try:
        spark.sql(f"CREATE OR REPLACE VIEW {catalog}.{schema}.{FIT_VIEW} AS {fit_summary_sql(catalog, schema)}")
        return True
    except Exception:
        return False

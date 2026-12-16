"""
Foreign Key Prediction module.

Join-key discovery uses: (1) blocking by catalog.schema, (2) column embedding
similarity with same-block duplicate-table suppression and stricter cross-block
floors, (3) declared FKs, query-history joins, naming, ontology entity-type,
and column-property heuristics, (4) rule-based scoring, (5) budgeted AI_QUERY
as a tie-breaker, with optional skip-AI for high-trust declared/query pairs.
"""

import logging
import re
import threading
import warnings
from dataclasses import dataclass, field
from typing import Any, Dict, Optional, Tuple, List

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException
from pyspark.sql.window import Window

logger = logging.getLogger(__name__)

_FK_MODEL = "databricks-gpt-oss-120b"

SR_DECLARED = 0
SR_QUERY = 1
SR_COL_PROP = 2
SR_NAME = 3
SR_ONTOLOGY = 4
SR_EMBEDDING = 5
SR_DATA_OVERLAP = 6  # PQ-1: name-independent value-overlap candidates. LOWEST trust so
                     # dedup lets any corroborated source win; it purely ADDS pairs that
                     # naming/embedding/ontology missed (e.g. npi, ndc, email -- no suffix).

_DEFAULT_SYSTEM_COL_PATTERNS: Tuple[str, ...] = (
    r"^_",
    r"(batch|load|etl|pipeline|ingestion|run)_(id|key)$",
    r"(created|updated|modified|inserted)_(at|by|on|date|time)$",
    r"(source_file|partition|shard|task)_(id|key|name)$",
    r"^(row_number|row_id|row_hash|checksum|hash_key)$",
)

_FK_EXCLUDED_DTYPES = (
    "float", "double", "decimal", "boolean", "date", "timestamp",
    "timestamp_ntz", "binary", "variant", "struct", "array", "map",
)

# Distinctive REGISTERED value formats (from profiling's _detect_pattern). A column
# matching one of these is far more likely a real entity identifier than a generic
# string/code, so the value-overlap FK generator relaxes its containment bar for a pair
# whose SHARED bucket pattern is distinctive (see _data_overlap_decision). Deliberately
# EXCLUDES generic 'numeric_id'/'code'/'string'/'unknown' -- those keep the strict bar so
# coincidental enum overlaps (status_code<->type_code) stay rejected.
_DISTINCTIVE_PATTERNS: Tuple[str, ...] = ("email", "npi", "ndc", "cusip", "uuid")

# Whole-name (lowercased) generic/low-information column names. Unlike the regex
# system_column_patterns, these are exact column-name matches. A column named
# exactly one of these carries no entity semantics on its own, so a candidate FK
# pair whose BOTH sides are generic (e.g. id<->id, status<->type) is dropped
# unless something else vouches for it (matching table/entity/stem, or a
# high-trust source). A bare `id` is still a legitimate PK target -- the guard
# only fires when BOTH sides are generic, so customer_id<->id is unaffected.
_DEFAULT_GENERIC_COL_NAMES: Tuple[str, ...] = (
    "id", "pk", "key", "code", "name", "value", "type", "status",
    "date", "datetime", "timestamp", "ts", "num", "number", "seq",
    "sequence", "idx", "index", "val", "flag", "category",
)

_FEDERATION_SAMPLE_ROWS = 1000
_FEDERATION_MAX_WORKERS = 4

# relationship_kind discriminates a true referential FK ('foreign_key' or legacy
# NULL) from a broad join key ('join_key'). Constants live in the dependency-free
# fk_constants module so the Spark-free app imports the identical literals (no drift).
# Re-exported here for existing importers of dbxmetagen.fk_prediction.
from dbxmetagen.fk_constants import JOIN_KEY, FOREIGN_KEY, NOT_JOIN_KEY_SQL  # noqa: E402,F401
from dbxmetagen.databricks_utils import quote_fqn  # noqa: E402
from dbxmetagen.composite_keys import (  # noqa: E402
    composite_key_pairs, composite_uniqueness_sql, uniqueness_ratio,
)


def _not_join_key():
    """Column predicate: row is a true FK (kind is NULL/legacy or 'foreign_key'),
    excluding rows explicitly tagged as a non-constraint 'join_key'."""
    return F.col("relationship_kind").isNull() | (F.col("relationship_kind") != F.lit(JOIN_KEY))


def _uniqueness_ratio(distinct_count, row_count) -> float:
    """distinct/rows, capped at 1.0.

    Profiling's distinct_count is approximate, so a truly unique column can come
    out slightly above its row count (seen: 9,405 distinct over 9,029 rows).
    """
    return min(1.0, distinct_count / row_count)


def _profiled_uniqueness(distinct_count, row_count) -> Optional[float]:
    """Uniqueness ratio from profiling stats, or None when profiling doesn't know it.

    A distinct_count of 0 on a non-empty table means "not measured": federated
    profiling stores 0 for every column because COUNT(DISTINCT) does not push down.
    Reading it as a real 0 made every federated column look non-unique (no mirror
    veto, no direction signal, and no pk_uniqueness credit in final_confidence).
    None sends the column to cardinality_analysis's own sample (1,000 rows under
    federation). A genuinely all-null column also lands here; re-sampling costs one
    query per table and still yields 0.
    """
    if not distinct_count or not row_count or row_count <= 0:
        return None
    return _uniqueness_ratio(distinct_count, row_count)


def _dtype_exclusion_sql() -> str:
    """SQL IN-list for data types that can never be foreign keys."""
    return ", ".join(f"'{d}'" for d in _FK_EXCLUDED_DTYPES)


def _dtype_family(dtype: str) -> str:
    """Coarse dtype family for value-overlap bucketing (PQ-1): only pair columns whose
    types could plausibly join. 'int' (any integer width), 'string', else the raw lower."""
    dt = (dtype or "").lower()
    if any(x in dt for x in ("int", "long", "short", "byte")):
        return "int"
    if "string" in dt or "varchar" in dt or "char" in dt:
        return "string"
    return dt or "unknown"


def _data_overlap_decision(
    child_vals: set, parent_vals: set,
    child_distinct: int, parent_distinct: int,
    parent_unique: bool, parent_card: float,
    ontology_typed: bool,
    min_containment: float, min_containment_ontology: float, min_distinct: int,
    distinctive_format: bool = False,
    min_containment_distinctive: float = 0.30,
    child_unique: bool = False,
) -> Optional[float]:
    """Pure decision for a directional (child -> parent) value-overlap FK candidate (PQ-1).

    Returns the containment score to EMIT, or None to REJECT. Precision guards, in order:
      1. small-domain veto: both sides < min_distinct -> overlap is uninformative
      2. must have SOME value intersection
      3. parent must look key-like (unique OR cardinality >= 0.9) -- the asymmetry that
         rejects symmetric enum<->enum coincidences (e.g. status_code <-> type_code)
      4. mirror veto: a FK is many-to-one, so the CHILD (FK side) repeats parent keys and
         is NON-unique. When BOTH sides are unique the relationship is 1:1 -- almost always
         a table mirror/staging copy (dim_customer vs dim_customer_staging) sharing a unique
         column, NOT a FK. Always rejected; an ontology type match does not lift the veto
         (an ontology can be confidently wrong about a mirror).
         This is the value-overlap generator's own precision call; a real 1:1 FK is better
         asserted by a declared constraint or ontology (higher-trust sources), not by blind
         value containment.
      5. directional containment |child ∩ parent| / |child| >= bar. The bar is RELAXED
         when the pair carries a strong prior:
           - ontology corroboration (``ontology_typed``; the caller sets it only when
             ``ontology_relaxed_containment`` is on, which is off by default), OR
           - a distinctive REGISTERED format on both sides (email/npi/ndc/cusip/uuid --
             NOT generic strings or codes).
         The relaxation exists because sample-set containment under-estimates true
         containment on large domains (only SAMPLE_VALUE_COUNT distinct values are cached
         per column, so a genuine natural-key FK over a big domain shows partial sample
         overlap). This generator only PROPOSES; the downstream live join probe + FK-11
         never_joins veto enforce precision, so a lower proposal bar is safe for pairs
         with a strong structural prior. Generic-format pairs keep the strict bar.
    """
    if child_distinct < min_distinct and parent_distinct < min_distinct:
        return None
    inter = child_vals & parent_vals
    if not inter:
        return None
    if not (parent_unique or parent_card >= 0.9):
        return None
    if child_unique:
        return None
    containment = len(inter) / max(len(child_vals), 1)
    bar = min_containment
    if ontology_typed:
        bar = min(bar, min_containment_ontology)
    if distinctive_format:
        bar = min(bar, min_containment_distinctive)
    if containment < bar:
        return None
    return round(containment, 4)


def _cap_overlap_per_child(emitted: list, k: int) -> list:
    """Keep each child column's best ``k`` value-overlap parents; drop the parent-size field.

    Input tuples: (col_a=child, col_b=parent, table_a, table_b, dtype_a, dtype_b,
    containment, parent_distinct). Best = highest containment, then the SMALLEST parent
    domain (the tightest key set that still contains the child is the most specific match),
    then parent name for determinism. ``k <= 0`` keeps everything.
    """
    if k and k > 0:
        by_child: dict = {}
        for t in emitted:
            by_child.setdefault(t[0], []).append(t)
        kept = []
        for rows in by_child.values():
            rows.sort(key=lambda t: (-t[6], t[7] if t[7] is not None else float("inf"), t[1]))
            kept.extend(rows[:k])
        emitted = kept
    return [t[:7] for t in emitted]


def _generic_names_sql(names: Tuple[str, ...]) -> str:
    """SQL IN-list of generic column names (lowercased, single-quote-escaped)."""
    return ", ".join("'" + n.lower().replace("'", "''") + "'" for n in names) or "''"


def _dtype_excluded(col_expr: str) -> str:
    """SQL predicate that returns TRUE when *col_expr* is an excluded FK dtype.

    Strips parameterized suffixes (e.g. ``decimal(38,0)`` -> ``decimal``) so
    that the check works regardless of how Unity Catalog reports the type.
    """
    in_list = _dtype_exclusion_sql()
    return f"ELEMENT_AT(SPLIT(LOWER({col_expr}), '\\\\('), 1) IN ({in_list})"


_PLURAL_RULES = [
    (r"ies$", "y"),       # territories -> territory, categories -> category
    (r"sses$", "ss"),     # processes -> process, addresses -> address
    (r"shes$", "sh"),     # crashes -> crash, bushes -> bush
    (r"ches$", "ch"),     # batches -> batch, matches -> match
    (r"xes$", "x"),       # boxes -> box, indexes -> index
    (r"zes$", "z"),       # buzzes -> buzz
    (r"ses$", "se"),      # databases -> database, responses -> response
    (r"s$", ""),          # orders -> order (default fallback)
]


def _singularize_col(col: "F.Column") -> "F.Column":
    """Singularize a PySpark string column using ordered English plural rules."""
    expr = col
    for i, (pattern, repl) in enumerate(_PLURAL_RULES):
        if i == 0:
            result = F.when(col.rlike(pattern), F.regexp_replace(col, pattern, repl))
        else:
            result = result.when(col.rlike(pattern), F.regexp_replace(col, pattern, repl))
    return result.otherwise(col)


def _singularize_sql(col_expr: str) -> str:
    """Return a SQL CASE expression that singularizes *col_expr* using English plural rules."""
    clauses = " ".join(
        f"WHEN {col_expr} RLIKE '{pat}' THEN REGEXP_REPLACE({col_expr}, '{pat}', '{repl}')"
        for pat, repl in _PLURAL_RULES
    )
    return f"CASE {clauses} ELSE {col_expr} END"


@dataclass
class FKPredictionConfig:
    catalog_name: str
    schema_name: str
    nodes_table: str = "graph_nodes"
    edges_table: str = "graph_edges"
    column_kb_table: str = "column_knowledge_base"
    ontology_entities_table: str = "ontology_entities"
    ontology_relationships_table: str = "ontology_relationships"
    column_properties_table: str = "ontology_column_properties"
    predictions_table: str = "fk_predictions"
    column_similarity_threshold: float = 0.80
    table_similarity_threshold: float = 0.9
    duplicate_table_similarity_threshold: float = 0.97
    cross_block_column_similarity_min: float = 0.92
    cross_block_strict: bool = True
    ontology_cross_block: bool = False
    skip_ai_for_declared_fk: bool = False
    skip_ai_query_min_observations: int = 0
    sample_size: int = 50
    confidence_threshold: float = 0.7
    apply_ddl: bool = False
    dry_run: bool = False
    ontology_match_bonus_weight: float = 0.15
    # False = ignore every ontology-derived signal (relationship and column-property
    # candidates, typed pairs, entity match, ontology PK flags), including rows already
    # stored by an earlier run. Forced off when ontology_bundle is 'none'/'off'.
    use_ontology_signals: bool = True
    same_schema_bonus: float = 0.10
    cross_schema_penalty: float = -0.10
    rule_score_min_for_ai: float = 0.50
    # When True, skip or narrow expensive steps via _compute_incremental_state / _changed_tables.
    incremental: bool = True
    max_candidates_per_table_pair: int = 5
    max_ontology_table_pairs: int = 50_000
    cardinality_sample_rows: int = 100000
    max_ai_candidates: int = 200
    system_column_patterns: Tuple[str, ...] = field(default_factory=lambda: _DEFAULT_SYSTEM_COL_PATTERNS)
    generic_column_names: Tuple[str, ...] = field(default_factory=lambda: _DEFAULT_GENERIC_COL_NAMES)
    table_names: list = field(default_factory=list)
    federation_mode: bool = False
    # PQ-1: data-driven (value-overlap) FK candidate generation. Additive + guarded;
    # all inputs come from CACHED column_profiling_stats (federation cost already paid),
    # so this issues NO new source reads.
    enable_data_overlap_candidates: bool = True
    fk_data_overlap_min_containment: float = 0.85       # directional containment bar
    fk_data_overlap_min_containment_ontology: float = 0.60  # relaxed bar when ontology corroborates
    # Experimental, off by default: let ontology-typed pairs use the relaxed containment bar above.
    # Off = the ontology proposes candidates and adds its capped score bonus, nothing more.
    ontology_relaxed_containment: bool = False
    fk_data_overlap_min_containment_distinctive: float = 0.30  # relaxed bar for distinctive formats (email/npi/ndc/cusip/uuid)
    fk_data_overlap_min_distinct: int = 8               # small-domain veto (both sides < N -> skip)
    fk_data_overlap_weight: float = 0.25                # rule_score contribution
    fk_data_overlap_max_candidates: int = 2000          # global emitted-pair ceiling
    # Keep at most this many value-overlap parents per child column (0 = no cap). Small-int
    # domains are contained in many key columns, so uncapped this generator floods the AI
    # judge budget with near-identical pairs for the same child.
    fk_data_overlap_max_per_child: int = 3
    fk_mirror_uniqueness_threshold: float = 0.95        # both card ratios >= this on a low-trust pair -> 1:1 table mirror, veto
    skip_ai_min_parent_uniqueness: float = 0.95         # deprecated, unused: column-property pairs always go to the AI judge
    # Diagnostics: when on, run() adds per-stage candidate counts and the pairs that
    # fell below rule_score_min_for_ai to its result. Costs extra Spark actions, so
    # it's off by default. The AI-rejected pairs list is always returned (cheap).
    diagnostics: bool = False
    rejected_pairs_limit: int = 50

    def __post_init__(self):
        if self.federation_mode and self.apply_ddl:
            logger.warning("federation_mode=true forces apply_ddl=false (ALTER TABLE ADD CONSTRAINT may push to source)")
            self.apply_ddl = False

    def fq(self, table: str) -> str:
        return f"{self.catalog_name}.{self.schema_name}.{table}"


class FKPredictor:
    RELATIONSHIP_TYPE = "predicted_fk"

    def __init__(self, spark: SparkSession, config: FKPredictionConfig):
        self.spark = spark
        self.config = config
        self._table_samples: dict = {}
        self._table_samples_lock = threading.Lock()
        self._changed_tables: set | None = None
        if self.config.table_similarity_threshold != 0.9:
            warnings.warn(
                "FKPredictionConfig.table_similarity_threshold is deprecated and ignored; "
                "use duplicate_table_similarity_threshold and cross_block_column_similarity_min.",
                DeprecationWarning,
                stacklevel=2,
            )

    def _compute_incremental_state(self) -> bool:
        """Determine whether FK work should run and which tables narrowed.

        Watermark ``last_run`` is ``MAX(fk_predictions.updated_at)`` — not
        ``created_at`` — so merges that refresh scores still advance ``last_run``
        even when no new pairs appear. Compared against
        ``MAX(graph_nodes.updated_at)`` restricted to ``node_type IN ('table','column')``.
        Proceed when upstream is strictly newer; otherwise skip the whole predictor.

        When proceeding, ``_changed_tables`` is ``parent_id`` values for rows with
        ``updated_at > last_run`` (table/column rows only): downstream SQL filters keep
        pair generation where ``table_a`` or ``table_b`` hits that set, so unchanged
        neighbors remain in play for pairs involving a changed table.

        Entity nodes are excluded from the watermark (``parent_id IS NULL``) because
        ontology sync bumps their timestamps every run.
        """
        if not self.config.incremental:
            return True

        preds = self.config.fq(self.config.predictions_table)
        nodes = self.config.fq(self.config.nodes_table)

        try:
            last_run = self.spark.sql(
                f"SELECT COALESCE(MAX(updated_at), TIMESTAMP '1970-01-01') AS lr FROM {preds}"
            ).collect()[0].lr

            max_upstream = self.spark.sql(
                f"SELECT COALESCE(MAX(updated_at), TIMESTAMP '1970-01-01') AS mu "
                f"FROM {nodes} WHERE node_type IN ('table', 'column')"
            ).collect()[0].mu

            if max_upstream <= last_run:
                logger.info(
                    "Incremental: no upstream changes since last run (%s >= %s), skipping",
                    last_run, max_upstream,
                )
                return False

            rows = self.spark.sql(f"""
                SELECT DISTINCT parent_id FROM {nodes}
                WHERE updated_at > TIMESTAMP '{last_run}'
                  AND parent_id IS NOT NULL
                  AND node_type IN ('table', 'column')
            """).collect()
            self._changed_tables = {r.parent_id for r in rows}
            if not self._changed_tables:
                logger.info("Incremental: upstream timestamps advanced but no table/column changes, skipping")
                return False
            logger.info(
                "Incremental: %d tables changed since %s",
                len(self._changed_tables), last_run,
            )
            return True
        except Exception as e:
            logger.warning("Incremental watermark check failed (%s), running full", e)
            return True

    def _incremental_table_filter_sql(self, table_col: str) -> str:
        """SQL AND clause restricting *table_col* to changed tables (incremental)."""
        if not self._changed_tables:
            return ""
        escaped = ", ".join(f"'{t}'" for t in self._changed_tables)
        return f" AND {table_col} IN ({escaped})"

    def _incremental_pair_filter_sql(self) -> str:
        """SQL AND clause keeping pairs where ``table_a`` or ``table_b`` is in ``_changed_tables``."""
        if not self._changed_tables:
            return ""
        escaped = ", ".join(f"'{t}'" for t in self._changed_tables)
        return f" AND (table_a IN ({escaped}) OR table_b IN ({escaped}))"

    def _cap_candidates(self, df: DataFrame) -> DataFrame:
        """Limit candidates to top-K per table pair by name match quality."""
        k = self.config.max_candidates_per_table_pair
        w = Window.partitionBy("table_a", "table_b").orderBy(
            F.col("col_similarity").desc(),
            F.col("col_a").asc(),
            F.col("col_b").asc(),
        )
        return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") <= k).drop("_rn")

    def _budget_overflow_fill(self, df: DataFrame) -> DataFrame:
        """Heuristic fill for candidates that exceeded the AI budget.

        Only marks candidates as FK when rule_score meets the confidence
        threshold -- prevents low-confidence candidates from flipping to
        True just because they missed the LLM budget cut.
        """
        thresh = self.config.confidence_threshold
        return (
            df.withColumn(
                "ai_is_fk",
                F.when(F.col("rule_score") >= thresh, F.lit(True)).otherwise(F.lit(False)),
            )
            .withColumn(
                "ai_confidence",
                F.when(F.col("rule_score") >= thresh, F.col("rule_score")).otherwise(F.lit(0.0)),
            )
            .withColumn("ai_reasoning", F.lit("budget_overflow_heuristic"))
            .withColumn("ai_fk_side", F.lit(None).cast("string"))
        )

    def _with_skip_ai_flags(self, df: DataFrame) -> DataFrame:
        qmin = self.config.skip_ai_query_min_observations
        return df.withColumn(
            "skip_ai",
            # Declared catalog FKs are ground truth; skip AI only when the
            # skip_ai_for_declared_fk flag allows it (set false to still run
            # declared FKs through AI validation). Query-history FKs skip once they
            # clear the observation threshold. Ontology column-property pairs always
            # go to the judge: an ontology can be confidently wrong.
            (
                (F.col("source_rank") == F.lit(SR_DECLARED))
                & F.lit(self.config.skip_ai_for_declared_fk)
            )
            | (
                (F.col("source_rank") == F.lit(SR_QUERY))
                & (F.col("query_hit_count") >= F.lit(qmin))
                & (F.col("query_hit_count") > F.lit(0))
            ),
        )

    def _heuristic_ai_fill(self, df: DataFrame) -> DataFrame:
        return (
            df.withColumn("ai_is_fk", F.lit(True))
            .withColumn(
                "ai_confidence",
                F.when(F.col("source_rank") == F.lit(SR_DECLARED), F.lit(0.95))
                .when(F.col("source_rank") == F.lit(SR_COL_PROP), F.lit(0.90))
                .otherwise(F.lit(0.88)),
            )
            .withColumn(
                "ai_reasoning",
                F.when(F.col("source_rank") == F.lit(SR_DECLARED), F.lit("declared_foreign_key"))
                .when(F.col("source_rank") == F.lit(SR_COL_PROP), F.lit("column_property_skip_ai"))
                .when(F.col("source_rank") == F.lit(SR_QUERY), F.lit("query_history_skip_ai"))
                .otherwise(F.lit("heuristic_skip_ai")),
            )
            .withColumn(
                "ai_fk_side",
                F.when(F.col("source_rank") == F.lit(SR_DECLARED), F.lit("a")).otherwise(
                    F.lit(None).cast("string")
                ),
            )
        )

    # ------------------------------------------------------------------
    # Step 1: Candidate selection
    # ------------------------------------------------------------------
    def get_candidates(self) -> DataFrame:
        """Embedding column pairs with block-aware duplicate suppression and cross-block floors."""
        nodes = self.config.fq(self.config.nodes_table)
        edges = self.config.fq(self.config.edges_table)
        col_thresh = self.config.column_similarity_threshold
        dup_t = self.config.duplicate_table_similarity_threshold
        xb_min = self.config.cross_block_column_similarity_min
        generic_list = _generic_names_sql(self.config.generic_column_names)

        cross_block_sql = ""
        if self.config.cross_block_strict:
            cross_block_sql = f"""
          AND (j.block_a = j.block_b OR j.col_similarity >= {xb_min})"""

        changed_tables_filter = ""
        if self._changed_tables is not None:
            escaped = ", ".join(f"'{t}'" for t in self._changed_tables)
            # OR: include pairs touching any changed parent_id so the other endpoint
            # (neighbor table/column metadata) stays discoverable without requiring both sides bumped.
            changed_tables_filter = f"""
          AND (j.table_a IN ({escaped}) OR j.table_b IN ({escaped}))"""

        sql = f"""
        WITH col_sim_raw AS (
            SELECT LEAST(e.src, e.dst) AS col_a, GREATEST(e.src, e.dst) AS col_b,
                   MAX(e.weight) AS col_similarity
            FROM {edges} e
            JOIN {nodes} n1 ON e.src = n1.id AND n1.node_type = 'column'
            JOIN {nodes} n2 ON e.dst = n2.id AND n2.node_type = 'column'
            WHERE e.relationship = 'similar_embedding'
              AND e.weight >= {col_thresh}
              AND n1.parent_id != n2.parent_id
            GROUP BY LEAST(e.src, e.dst), GREATEST(e.src, e.dst)
        ),
        with_parents AS (
            SELECT cs.col_a, cs.col_b, cs.col_similarity,
                   n1.parent_id AS table_a, n2.parent_id AS table_b,
                   n1.data_type AS dtype_a, n2.data_type AS dtype_b
            FROM col_sim_raw cs
            JOIN {nodes} n1 ON cs.col_a = n1.id
            JOIN {nodes} n2 ON cs.col_b = n2.id
            WHERE NOT {_dtype_excluded('n1.data_type')}
              AND NOT {_dtype_excluded('n2.data_type')}
        ),
        with_blocks AS (
            SELECT wp.*,
              CONCAT_WS('.', ELEMENT_AT(SPLIT(wp.table_a, '\\\\.'), 1),
                ELEMENT_AT(SPLIT(wp.table_a, '\\\\.'), 2)) AS block_a,
              CONCAT_WS('.', ELEMENT_AT(SPLIT(wp.table_b, '\\\\.'), 1),
                ELEMENT_AT(SPLIT(wp.table_b, '\\\\.'), 2)) AS block_b
            FROM with_parents wp
        ),
        tbl_sim AS (
            SELECT src, dst, weight AS table_similarity
            FROM {edges}
            WHERE relationship = 'similar_embedding'
        ),
        joined AS (
            SELECT wb.*,
              COALESCE(ts.table_similarity, 0.0) AS table_similarity,
              LOWER(ELEMENT_AT(SPLIT(wb.col_a, '\\\\.'), -1)) AS short_a,
              LOWER(ELEMENT_AT(SPLIT(wb.col_b, '\\\\.'), -1)) AS short_b,
              REGEXP_REPLACE(LOWER(ELEMENT_AT(SPLIT(wb.col_a, '\\\\.'), -1)), '(_id|_key|_code)$', '') AS stem_a,
              REGEXP_REPLACE(LOWER(ELEMENT_AT(SPLIT(wb.col_b, '\\\\.'), -1)), '(_id|_key|_code)$', '') AS stem_b
            FROM with_blocks wb
            LEFT JOIN tbl_sim ts
              ON (wb.table_a = ts.src AND wb.table_b = ts.dst)
              OR (wb.table_a = ts.dst AND wb.table_b = ts.src)
        )
        SELECT j.col_a, j.col_b, j.col_similarity,
               j.table_a, j.table_b, j.dtype_a, j.dtype_b, j.table_similarity
        FROM joined j
        WHERE NOT (
            j.block_a = j.block_b
            AND j.table_similarity >= {dup_t}
        ){cross_block_sql}{changed_tables_filter}
          -- Drop pairs whose only commonality is the _id/_key/_code suffix:
          -- both sides key-like but stems (suffix stripped) unrelated, e.g.
          -- department_key x patient_key. Stems related (equal or one a
          -- token-bounded substring of the other) keep role-prefixed FKs like
          -- ordering_prov_id x prov_id. Same-name pairs strip to equal stems.
          AND NOT (
            j.short_a RLIKE '(_id|_key|_code)$'
            AND j.short_b RLIKE '(_id|_key|_code)$'
            AND NOT (
              j.stem_a = j.stem_b
              OR RLIKE(j.stem_a, CONCAT('(^|_)', j.stem_b, '(_|$)'))
              OR RLIKE(j.stem_b, CONCAT('(^|_)', j.stem_a, '(_|$)'))
            )
          )
          -- Drop pairs whose only commonality is a GENERIC column name
          -- (e.g. id x id, status x type). When BOTH sides are generic
          -- whole-names, stem/name relations are meaningless (they self-match:
          -- 'id' relates to 'id'), so the ONLY corroboration that keeps the
          -- pair is a TABLE-name token-match with the other side's column
          -- (role/entity linkage, e.g. table 'customer' <-> column 'customer').
          -- Prefixed keys like prov_id x prov_id are NOT both-generic (prov_id
          -- is not a generic whole-name), so they are never touched here.
          AND NOT (
            j.short_a IN ({generic_list})
            AND j.short_b IN ({generic_list})
            AND NOT (
              RLIKE(LOWER(ELEMENT_AT(SPLIT(j.table_a, '\\\\.'), -1)), CONCAT('(^|_)', j.short_b, '(_|$)'))
              OR RLIKE(LOWER(ELEMENT_AT(SPLIT(j.table_b, '\\\\.'), -1)), CONCAT('(^|_)', j.short_a, '(_|$)'))
            )
          )
        """
        df = self.spark.sql(sql)
        df = (
            df.withColumn("source_rank", F.lit(SR_EMBEDDING))
            .withColumn("query_hit_count", F.lit(0))
        )
        n = df.count()
        logger.info("FK embedding candidates found: %d", n)
        return df

    # ------------------------------------------------------------------
    # Step 1a: Name-based FK candidates (no embedding required)
    # ------------------------------------------------------------------
    def get_name_based_candidates(self) -> DataFrame:
        """Generate FK candidates from column naming conventions.

        Three matching strategies:
        1. Classic: fk_col (e.g. user_id) -> pk col named 'id'/'pk' on matching table
        2. Same-name: columns ending in _id/_key/_code with identical names across tables
        3. Prefix-stripped: fk_col stem matches target table after stripping dim_/fct_ prefixes
        """
        nodes = self.config.fq(self.config.nodes_table)
        k = self.config.max_candidates_per_table_pair
        _sing_tbl = _singularize_sql("pk.tbl_short")
        generic_list = _generic_names_sql(self.config.generic_column_names)
        sql = f"""
        WITH cols AS (
            SELECT id, parent_id, data_type,
                   LOWER(ELEMENT_AT(SPLIT(id, '\\\\.'), -1)) AS col_short,
                   LOWER(ELEMENT_AT(SPLIT(parent_id, '\\\\.'), -1)) AS tbl_short
            FROM {nodes}
            WHERE node_type = 'column'
              AND NOT {_dtype_excluded('data_type')}
        ),
        pk_cols AS (
            SELECT * FROM cols WHERE col_short IN ('id', 'pk')
        ),
        fk_cols AS (
            SELECT * FROM cols
            WHERE col_short RLIKE '(_id|_key|_code)$' AND col_short NOT IN ('id', 'pk')
        ),
        -- Strategy 1: classic fk_col -> id/pk on matching table
        classic_matches AS (
            SELECT
                fk.id AS col_a, pk.id AS col_b,
                fk.parent_id AS table_a, pk.parent_id AS table_b,
                fk.data_type AS dtype_a, pk.data_type AS dtype_b,
                0.0 AS col_similarity, 0.0 AS table_similarity
            FROM fk_cols fk
            JOIN pk_cols pk
              ON fk.parent_id != pk.parent_id
              AND (
                  REPLACE(REPLACE(REPLACE(fk.col_short, '_id', ''), '_key', ''), '_code', '')
                  = {_sing_tbl}
                  OR REPLACE(REPLACE(REPLACE(fk.col_short, '_id', ''), '_key', ''), '_code', '')
                  = pk.tbl_short
              )
        ),
        -- Strategy 2: same-name _id/_key/_code columns across different tables.
        -- Exclude generic whole-names (e.g. type_code x type_code) -- a same-name
        -- match on a generic column is a join key at best, not evidence of an FK,
        -- and fans out across every table that happens to share the name.
        same_name_matches AS (
            SELECT
                c1.id AS col_a, c2.id AS col_b,
                c1.parent_id AS table_a, c2.parent_id AS table_b,
                c1.data_type AS dtype_a, c2.data_type AS dtype_b,
                0.0 AS col_similarity, 0.0 AS table_similarity
            FROM fk_cols c1
            JOIN fk_cols c2
              ON c1.col_short = c2.col_short
              AND c1.parent_id != c2.parent_id
              AND c1.id < c2.id
              AND c1.col_short NOT IN ({generic_list})
        ),
        all_matches AS (
            SELECT * FROM classic_matches
            UNION
            SELECT * FROM same_name_matches
        ),
        capped AS (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY table_a, table_b ORDER BY col_similarity DESC
            ) AS _rn
            FROM all_matches
        )
        SELECT
               CASE WHEN col_a <= col_b THEN col_a ELSE col_b END AS col_a,
               CASE WHEN col_a <= col_b THEN col_b ELSE col_a END AS col_b,
               col_similarity,
               CASE WHEN col_a <= col_b THEN table_a ELSE table_b END AS table_a,
               CASE WHEN col_a <= col_b THEN table_b ELSE table_a END AS table_b,
               CASE WHEN col_a <= col_b THEN dtype_a ELSE dtype_b END AS dtype_a,
               CASE WHEN col_a <= col_b THEN dtype_b ELSE dtype_a END AS dtype_b,
               table_similarity
        FROM capped WHERE _rn <= {k}
        {self._incremental_pair_filter_sql()}
        """
        try:
            df = self.spark.sql(sql)
            df = self._cap_candidates(df)
            df = df.withColumn("source_rank", F.lit(SR_NAME)).withColumn(
                "query_hit_count", F.lit(0)
            )
            logger.info("Name-based FK candidates: %d", df.count())
            return df
        except Exception as e:
            logger.warning("Name-based candidate generation failed: %s", e)
            return self.spark.createDataFrame(
                [], "col_a STRING, col_b STRING, col_similarity DOUBLE, "
                "table_a STRING, table_b STRING, dtype_a STRING, dtype_b STRING, "
                "table_similarity DOUBLE, source_rank INT, query_hit_count INT"
            )

    def _empty_candidate_df(self) -> DataFrame:
        return self.spark.createDataFrame(
            [], "col_a STRING, col_b STRING, col_similarity DOUBLE, "
            "table_a STRING, table_b STRING, dtype_a STRING, dtype_b STRING, "
            "table_similarity DOUBLE, source_rank INT, query_hit_count INT, "
            "_data_overlap DOUBLE"
        )

    def get_value_overlap_candidates(self) -> DataFrame:
        """PQ-1: name-INDEPENDENT FK candidates from column VALUE OVERLAP.

        The scoring stack is data-rich but the other generators are name-gated, so a real
        key without an _id/_key/_code suffix (npi, ndc, email, mrn) never becomes a
        candidate. This generator finds pairs by directional value CONTAINMENT, using ONLY
        the CACHED column_profiling_stats (sample_values / distinct_count / cardinality /
        pattern_detected) -- profiling already paid the (federation-safe) cost, so this
        issues NO new source reads. Emits SR_DATA_OVERLAP (lowest trust): purely additive.

        Tiered to survive hundreds of tables x columns:
          Tier 0  keep key-eligible cols only (dtype ok, non-system, plausible key shape)
          Tier 1  bucket by (dtype family, pattern_detected) -> pair only within buckets
          Tier 2  directional containment on cached sample_values; keep >= threshold
                  (relaxed when both columns share an ontology entity/property type)
        """
        if not self.config.enable_data_overlap_candidates:
            return self._empty_candidate_df()
        try:
            import json as _json

            stats_tbl = self.config.fq("column_profiling_stats")
            snaps_tbl = self.config.fq("profiling_snapshots")
            # Latest snapshot per table; only columns with samples + non-excluded dtype.
            df = self.spark.sql(f"""
                WITH latest AS (
                  SELECT snapshot_id, table_name FROM (
                    SELECT snapshot_id, table_name, ROW_NUMBER() OVER
                      (PARTITION BY table_name ORDER BY snapshot_time DESC) rn
                    FROM {snaps_tbl}
                  ) WHERE rn = 1
                )
                SELECT cs.table_name, cs.column_name, cs.data_type,
                       cs.distinct_count, cs.cardinality_ratio, cs.is_unique_candidate,
                       cs.null_rate, cs.pattern_detected, cs.sample_values
                FROM {stats_tbl} cs
                INNER JOIN latest ON cs.snapshot_id = latest.snapshot_id
                  AND cs.table_name = latest.table_name
                WHERE cs.sample_values IS NOT NULL
            """)
            rows = list(df.toLocalIterator())
        except Exception as e:
            logger.warning("Value-overlap candidate generation skipped (no profiling?): %s", e)
            return self._empty_candidate_df()

        # Optional table_names scoping: keep a column only if its table matches a
        # configured pattern (supports `catalog.schema.*` wildcards, case-insensitive).
        # Mirror table_names_col_filter semantics EXACTLY: an exact (non-wildcard)
        # name matches only by equality; a `catalog.schema.*` wildcard matches by the
        # `catalog.schema.` prefix (the trailing dot is the separator guard). A bare
        # `rstrip("*")` on an exact name would turn `cat.sch.orders` into a prefix
        # that also matches `cat.sch.orders_archive` / `orders_2023` -- leaking
        # sibling tables into a run scoped to one table.
        scope_exact = None
        scope_prefixes = None
        if self.config.table_names:
            scope_exact = set()
            scope_prefixes = []
            for t in self.config.table_names:
                tl = str(t).lower()
                if tl.endswith(".*"):
                    scope_prefixes.append(tl[:-1])  # keep the trailing '.' -> "cat.sch."
                else:
                    scope_exact.add(tl)

        def _in_scope(tbl: str) -> bool:
            if scope_exact is None:
                return True
            t = (tbl or "").lower()
            return t in scope_exact or any(t.startswith(p) for p in scope_prefixes)

        def _excluded_dtype(dt: str) -> bool:
            dt = (dt or "").lower()
            return any(x in dt for x in _FK_EXCLUDED_DTYPES)

        sys_re = re.compile("|".join(self.config.system_column_patterns), re.IGNORECASE) \
            if self.config.system_column_patterns else None

        # Tier 0: key-eligible columns only.
        cols = []
        for r in rows:
            short = (r.column_name or "").lower()
            if _excluded_dtype(r.data_type):
                continue
            if sys_re and sys_re.search(short):
                continue
            if not _in_scope(r.table_name):
                continue
            try:
                vals = _json.loads(r.sample_values) if isinstance(r.sample_values, str) else (r.sample_values or [])
            except (ValueError, TypeError):
                vals = []
            valset = {str(v) for v in vals if v is not None}
            if len(valset) < 2:   # need at least a couple of distinct sampled values
                continue
            card = float(r.cardinality_ratio or 0.0)
            cols.append({
                "table": r.table_name, "col": r.column_name, "dtype": r.data_type or "",
                "vals": valset, "card": card, "unique": bool(r.is_unique_candidate),
                "distinct": int(r.distinct_count or 0),
                "pattern": (r.pattern_detected or "unknown"),
                "dfam": _dtype_family(r.data_type or ""),
            })

        # Tier 1: bucket by (dtype family, pattern) -> only pair within a bucket.
        from collections import defaultdict
        buckets: dict = defaultdict(list)
        for c in cols:
            buckets[(c["dfam"], c["pattern"])].append(c)

        min_c = self.config.fk_data_overlap_min_containment
        min_c_ont = self.config.fk_data_overlap_min_containment_ontology
        min_distinct = self.config.fk_data_overlap_min_distinct
        ceiling = self.config.fk_data_overlap_max_candidates
        # Ontology typing relaxes the containment bar only when explicitly enabled.
        ont_pairs = self._ontology_typed_column_pairs() if self.config.ontology_relaxed_containment else set()

        min_c_dist = self.config.fk_data_overlap_min_containment_distinctive
        emitted = []
        for (_dfam, _pattern), members in buckets.items():
            # Both members of a bucket share the same pattern, so a distinctive registered
            # format (email/npi/ndc/cusip/uuid) qualifies the whole bucket for the relaxed
            # containment bar -- large-domain natural keys only partially overlap in cached
            # samples, and the downstream join probe + never_joins veto enforce precision.
            distinctive = _pattern in _DISTINCTIVE_PATTERNS
            for i in range(len(members)):
                for j in range(len(members)):
                    if i == j:
                        continue
                    a, b = members[i], members[j]   # a=child candidate, b=parent candidate
                    if a["table"] == b["table"]:
                        continue
                    ont_ok = (a["table"], a["col"], b["table"], b["col"]) in ont_pairs
                    containment = _data_overlap_decision(
                        a["vals"], b["vals"], a["distinct"], b["distinct"],
                        b["unique"], b["card"], ont_ok,
                        min_c, min_c_ont, min_distinct,
                        distinctive_format=distinctive,
                        min_containment_distinctive=min_c_dist,
                        child_unique=a["unique"],
                    )
                    if containment is None:
                        continue
                    # col_a/col_b must be FQN node ids (catalog.schema.table.column),
                    # matching every other generator (they emit graph_nodes.id). Downstream
                    # joins/dedup/one-FK-per-child key on these; a bare short name yields
                    # null signals and mismatched src_column. column_profiling_stats stores
                    # table_name as FQN + column_name bare, so id = "{table}.{col}".
                    col_a_id = f"{a['table']}.{a['col']}"
                    col_b_id = f"{b['table']}.{b['col']}"
                    emitted.append((col_a_id, col_b_id, a["table"], b["table"],
                                    a["dtype"], b["dtype"], containment, b["distinct"]))
                    if len(emitted) >= ceiling:
                        break
                if len(emitted) >= ceiling:
                    break
            if len(emitted) >= ceiling:
                break

        if not emitted:
            return self._empty_candidate_df()
        before_cap = len(emitted)
        emitted = _cap_overlap_per_child(emitted, self.config.fk_data_overlap_max_per_child)
        if len(emitted) < before_cap:
            logger.info("Value-overlap per-child cap (%d): %d -> %d candidates",
                        self.config.fk_data_overlap_max_per_child, before_cap, len(emitted))

        out = self.spark.createDataFrame(
            emitted,
            "col_a STRING, col_b STRING, table_a STRING, table_b STRING, "
            "dtype_a STRING, dtype_b STRING, _data_overlap DOUBLE",
        ).withColumn("col_similarity", F.lit(0.0)) \
         .withColumn("table_similarity", F.lit(0.0)) \
         .withColumn("source_rank", F.lit(SR_DATA_OVERLAP)) \
         .withColumn("query_hit_count", F.lit(0))
        logger.info("Value-overlap FK candidates: %d", len(emitted))
        return out

    def _ontology_typed_column_pairs_sql(self) -> str:
        """SQL for the ontology-typed (child_table, child_col, parent_table, parent_col) pairs.

        A pair is typed only when it is structurally a reference to an entity's home:
        the child column links to entity type T, and the parent table is a PRIMARY
        table of T. The parent column must be that table's primary key or itself be
        linked to T. Sibling columns (two columns in non-T tables that both reference
        T, e.g. two Person references) are NOT typed pairs: neither side is T's home,
        so they must not earn relaxed containment.

        Same catalog.schema only unless ontology_cross_block. SUBSTRING_INDEX avoids
        the regex escaping that SPLIT on '.' needs inside Python strings.
        """
        cp = self.config.fq(self.config.column_properties_table)
        ent = self.config.fq(self.config.ontology_entities_table)
        block_filter = ""
        if not self.config.ontology_cross_block:
            block_filter = (
                "AND SUBSTRING_INDEX(l.table_name, '.', 2) = SUBSTRING_INDEX(p.table_name, '.', 2)"
            )
        return f"""
        WITH linked AS (
            SELECT table_name, column_name, linked_entity_type
            FROM {cp}
            WHERE linked_entity_type IS NOT NULL
        ),
        primary_tables AS (
            SELECT DISTINCT entity_type, table_name FROM (
                SELECT entity_type, EXPLODE(source_tables) AS table_name
                FROM {ent}
                WHERE entity_role = 'primary'
            ) _pt
        ),
        parent_cols AS (
            SELECT pt.entity_type, pt.table_name, c.column_name
            FROM primary_tables pt
            JOIN {cp} c ON c.table_name = pt.table_name
            WHERE c.property_role = 'primary_key'
               OR c.linked_entity_type = pt.entity_type
        )
        SELECT DISTINCT l.table_name AS ta, l.column_name AS ca,
                        p.table_name AS tb, p.column_name AS cb
        FROM linked l
        JOIN parent_cols p ON l.linked_entity_type = p.entity_type
        WHERE l.table_name != p.table_name
          {block_filter}
        """

    def _ontology_typed_column_pairs(self) -> set:
        """Set of (child_table, child_col, parent_table, parent_col) pairs that are
        structurally typed by the ontology (see _ontology_typed_column_pairs_sql) --
        used to RELAX the containment bar (ontology as a corroborating signal, never
        a gate). Built in SQL. Best-effort; empty on any failure (e.g. no ontology
        tables yet)."""
        pairs: set = set()
        if not self.config.use_ontology_signals:
            return pairs
        try:
            rows = self.spark.sql(self._ontology_typed_column_pairs_sql()).collect()
            return {(r.ta, r.ca, r.tb, r.cb) for r in rows}
        except Exception as e:
            logger.info("Ontology-typed column pairs unavailable, none used: %s", e)
            return set()

    # ------------------------------------------------------------------
    # Step 1b: Ontology-driven FK candidates
    # ------------------------------------------------------------------
    def get_ontology_relationship_candidates(self) -> DataFrame:
        """Generate FK candidates from ontology_relationships (same-block by default).

        Name parts use SUBSTRING_INDEX on '.', not SPLIT: SPLIT takes a regex, and the
        escaping it needs inside a Python string was wrong here, so this generator used
        to emit nothing (every name split on every character)."""
        ont_rels = self.config.fq(self.config.ontology_relationships_table)
        ont_ent = self.config.fq(self.config.ontology_entities_table)
        nodes = self.config.fq(self.config.nodes_table)
        k = self.config.max_candidates_per_table_pair
        empty = self.spark.createDataFrame(
            [], "col_a STRING, col_b STRING, col_similarity DOUBLE, "
            "table_a STRING, table_b STRING, dtype_a STRING, dtype_b STRING, "
            "table_similarity DOUBLE, source_rank INT, query_hit_count INT"
        )
        if not self.config.use_ontology_signals:
            logger.info("Ontology signals off: no ontology relationship candidates")
            return empty
        try:
            self.spark.sql(f"SELECT 1 FROM {ont_rels} LIMIT 1").collect()
        except Exception:
            logger.info("ontology_relationships table not available, skipping")
            return empty

        block_filter = ""
        if not self.config.ontology_cross_block:
            block_filter = """
              AND SUBSTRING_INDEX(st.table_name, '.', 2) = SUBSTRING_INDEX(dt.table_name, '.', 2)"""

        max_tp = self.config.max_ontology_table_pairs
        sql = f"""
        WITH rels AS (
            SELECT DISTINCT src_entity_type, dst_entity_type
            FROM {ont_rels}
            WHERE confidence >= 0.4
        ),
        src_tables AS (
            SELECT entity_type, EXPLODE(source_tables) AS table_name FROM {ont_ent}
        ),
        table_pairs AS (
            SELECT table_a, table_b FROM (
                SELECT DISTINCT st.table_name AS table_a, dt.table_name AS table_b
                FROM rels r
                JOIN src_tables st ON r.src_entity_type = st.entity_type
                JOIN src_tables dt ON r.dst_entity_type = dt.entity_type
                WHERE st.table_name != dt.table_name
                {block_filter}
                ORDER BY table_a, table_b
            ) _tp
            LIMIT {max_tp}
        ),
        cols AS (
            SELECT id, parent_id, data_type,
                   LOWER(SUBSTRING_INDEX(id, '.', -1)) AS col_short
            FROM {nodes}
            WHERE node_type = 'column'
              AND NOT {_dtype_excluded('data_type')}
        ),
        id_like_cols AS (
            SELECT * FROM cols WHERE col_short RLIKE '(_id|_key|_code)$' OR col_short = 'id'
        ),
        candidate_pairs AS (
            SELECT DISTINCT ca.id AS col_a, cb.id AS col_b,
                   tp.table_a, tp.table_b,
                   ca.data_type AS dtype_a, cb.data_type AS dtype_b,
                   0.0 AS col_similarity, 0.0 AS table_similarity,
                   CASE
                     WHEN ca.col_short = cb.col_short THEN 3.0
                     WHEN REPLACE(REPLACE(ca.col_short, '_id', ''), '_key', '')
                       = REGEXP_REPLACE(LOWER(SUBSTRING_INDEX(tp.table_b, '.', -1)), 's$', '') THEN 2.0
                     WHEN REPLACE(REPLACE(cb.col_short, '_id', ''), '_key', '')
                       = REGEXP_REPLACE(LOWER(SUBSTRING_INDEX(tp.table_a, '.', -1)), 's$', '') THEN 2.0
                     ELSE 1.0
                   END AS name_match_score
            FROM table_pairs tp
            JOIN id_like_cols ca ON ca.parent_id = tp.table_a
            JOIN id_like_cols cb ON cb.parent_id = tp.table_b
            WHERE ca.id != cb.id
              AND (
                  ca.col_short = cb.col_short
                  OR REPLACE(REPLACE(ca.col_short, '_id', ''), '_key', '')
                     = REGEXP_REPLACE(LOWER(SUBSTRING_INDEX(tp.table_b, '.', -1)), 's$', '')
                  OR REPLACE(REPLACE(cb.col_short, '_id', ''), '_key', '')
                     = REGEXP_REPLACE(LOWER(SUBSTRING_INDEX(tp.table_a, '.', -1)), 's$', '')
              )
        ),
        capped AS (
            SELECT * FROM (
                SELECT *, ROW_NUMBER() OVER (
                    PARTITION BY table_a, table_b ORDER BY name_match_score DESC
                ) AS _tp_rn
                FROM candidate_pairs
            ) z WHERE z._tp_rn <= {k}
        )
        SELECT
               CASE WHEN col_a <= col_b THEN col_a ELSE col_b END AS col_a,
               CASE WHEN col_a <= col_b THEN col_b ELSE col_a END AS col_b,
               col_similarity,
               CASE WHEN col_a <= col_b THEN table_a ELSE table_b END AS table_a,
               CASE WHEN col_a <= col_b THEN table_b ELSE table_a END AS table_b,
               CASE WHEN col_a <= col_b THEN dtype_a ELSE dtype_b END AS dtype_a,
               CASE WHEN col_a <= col_b THEN dtype_b ELSE dtype_a END AS dtype_b,
               table_similarity
        FROM capped
        WHERE 1=1 {self._incremental_pair_filter_sql()}
        """
        try:
            df = self.spark.sql(sql)
            df = df.withColumn("source_rank", F.lit(SR_ONTOLOGY)).withColumn(
                "query_hit_count", F.lit(0)
            )
            logger.info("Ontology-driven FK candidates: %d", df.count())
            return df
        except Exception as e:
            logger.warning("Ontology-driven candidate generation failed: %s", e)
            return self.spark.createDataFrame(
                [], "col_a STRING, col_b STRING, col_similarity DOUBLE, "
                "table_a STRING, table_b STRING, dtype_a STRING, dtype_b STRING, "
                "table_similarity DOUBLE, source_rank INT, query_hit_count INT"
            )


    # ------------------------------------------------------------------
    # Step 1b-col: Column-property FK candidates
    # ------------------------------------------------------------------
    def get_column_property_candidates(self) -> DataFrame:
        """Generate FK candidates from ontology_column_properties object_property linkage.

        For each column classified as object_property with a linked_entity_type,
        proposes a direct (src_column -> PK on linked entity's primary table) pair.
        Falls back to same-column-name matching when no PK is found on the target.
        """
        cp = self.config.fq(self.config.column_properties_table)
        ent = self.config.fq(self.config.ontology_entities_table)
        nodes = self.config.fq(self.config.nodes_table)
        empty = self.spark.createDataFrame(
            [], "col_a STRING, col_b STRING, col_similarity DOUBLE, "
            "table_a STRING, table_b STRING, dtype_a STRING, dtype_b STRING, "
            "table_similarity DOUBLE, source_rank INT, query_hit_count INT"
        )
        if not self.config.use_ontology_signals:
            logger.info("Ontology signals off: no column-property candidates")
            return empty
        try:
            self.spark.sql(f"SELECT 1 FROM {cp} LIMIT 1").collect()
        except Exception:
            logger.info("ontology_column_properties table not available, skipping")
            return empty

        k = self.config.max_candidates_per_table_pair
        # Same-block (catalog.schema) guard, mirroring get_ontology_candidates.
        # This generator links purely by entity type -- an object_property column
        # to ANY primary table of its linked entity type -- with no reference to
        # real data. Without a block guard, an entity type shared across schemas
        # (e.g. two tables both classified 'Location') produces cross-schema pairs
        # that never join; combined with the SR_COL_PROP skip-AI path they land
        # is_fk=true despite join_rate=0. Gated on the same ontology_cross_block flag.
        block_filter = ""
        if not self.config.ontology_cross_block:
            block_filter = """
              AND CONCAT_WS('.', ELEMENT_AT(SPLIT(ap.table_a, '\\\\.'), 1),
                    ELEMENT_AT(SPLIT(ap.table_a, '\\\\.'), 2))
                  = CONCAT_WS('.', ELEMENT_AT(SPLIT(ap.table_b, '\\\\.'), 1),
                    ELEMENT_AT(SPLIT(ap.table_b, '\\\\.'), 2))"""
        sql = f"""
        WITH obj_props AS (
            SELECT table_name, column_name, linked_entity_type, confidence
            FROM {cp}
            WHERE property_role = 'object_property'
              AND linked_entity_type IS NOT NULL
              AND confidence >= 0.5
        ),
        entity_primary AS (
            SELECT entity_type, EXPLODE(source_tables) AS primary_table
            FROM {ent}
            WHERE entity_role = 'primary'
        ),
        pk_cols AS (
            SELECT table_name, column_name AS pk_col
            FROM {cp}
            WHERE property_role = 'primary_key'
              AND confidence >= 0.5
        ),
        cols AS (
            SELECT id, parent_id, data_type,
                   LOWER(ELEMENT_AT(SPLIT(id, '\\\\.'), -1)) AS col_short
            FROM {nodes} WHERE node_type = 'column'
        ),
        pk_pairs AS (
            SELECT op.table_name AS table_a, op.column_name AS src_col,
                   ep.primary_table AS table_b, pk.pk_col AS dst_col
            FROM obj_props op
            JOIN entity_primary ep ON op.linked_entity_type = ep.entity_type
            JOIN pk_cols pk ON pk.table_name = ep.primary_table
            WHERE op.table_name != ep.primary_table
        ),
        name_pairs AS (
            SELECT op.table_name AS table_a, op.column_name AS src_col,
                   ep.primary_table AS table_b, c.col_short AS dst_col
            FROM obj_props op
            JOIN entity_primary ep ON op.linked_entity_type = ep.entity_type
            JOIN cols c ON c.parent_id = ep.primary_table
                        AND c.col_short = LOWER(op.column_name)
            WHERE op.table_name != ep.primary_table
              AND NOT EXISTS (
                  SELECT 1 FROM pk_pairs pp
                  WHERE pp.table_a = op.table_name AND pp.src_col = op.column_name
                    AND pp.table_b = ep.primary_table
              )
        ),
        all_pairs AS (
            SELECT * FROM pk_pairs
            UNION ALL
            SELECT * FROM name_pairs
        ),
        resolved AS (
            SELECT sa.id AS col_a, da.id AS col_b,
                   0.0 AS col_similarity,
                   ap.table_a, ap.table_b,
                   sa.data_type AS dtype_a, da.data_type AS dtype_b,
                   0.0 AS table_similarity
            FROM all_pairs ap
            JOIN cols sa ON sa.parent_id = ap.table_a
                         AND sa.col_short = LOWER(ap.src_col)
            JOIN cols da ON da.parent_id = ap.table_b
                         AND da.col_short = LOWER(ap.dst_col)
            WHERE sa.data_type IS NOT NULL AND da.data_type IS NOT NULL
              AND NOT {_dtype_excluded('sa.data_type')}
              AND NOT {_dtype_excluded('da.data_type')}
              {block_filter}
        ),
        capped AS (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY table_a, table_b ORDER BY col_similarity DESC
            ) AS _rn
            FROM resolved
        )
        SELECT
               CASE WHEN col_a <= col_b THEN col_a ELSE col_b END AS col_a,
               CASE WHEN col_a <= col_b THEN col_b ELSE col_a END AS col_b,
               col_similarity,
               CASE WHEN col_a <= col_b THEN table_a ELSE table_b END AS table_a,
               CASE WHEN col_a <= col_b THEN table_b ELSE table_a END AS table_b,
               CASE WHEN col_a <= col_b THEN dtype_a ELSE dtype_b END AS dtype_a,
               CASE WHEN col_a <= col_b THEN dtype_b ELSE dtype_a END AS dtype_b,
               table_similarity
        FROM capped WHERE _rn <= {k}
        {self._incremental_pair_filter_sql()}
        """
        try:
            df = self.spark.sql(sql)
            df = df.withColumn("source_rank", F.lit(SR_COL_PROP)).withColumn(
                "query_hit_count", F.lit(0)
            )
            cnt = df.count()
            logger.info("Column-property FK candidates: %d", cnt)
            return df
        except Exception as e:
            logger.warning("Column-property candidate generation failed: %s", e)
            return empty

    # ------------------------------------------------------------------
    # Step 1c-pre: Declared FK candidates from extended_table_metadata
    # ------------------------------------------------------------------
    def get_declared_fk_candidates(self) -> DataFrame:
        """Emit candidates from declared FKs in extended_table_metadata.foreign_keys."""
        empty = self.spark.createDataFrame(
            [], "col_a STRING, col_b STRING, col_similarity DOUBLE, "
            "table_a STRING, table_b STRING, dtype_a STRING, dtype_b STRING, "
            "table_similarity DOUBLE, source_rank INT, query_hit_count INT"
        )
        ext = self.config.fq("extended_table_metadata")
        try:
            df = self.spark.sql(f"""
                WITH fk_exploded AS (
                    SELECT table_name, fk_col, ref_target
                    FROM {ext}
                    LATERAL VIEW EXPLODE(foreign_keys) AS fk_col, ref_target
                    WHERE foreign_keys IS NOT NULL AND SIZE(foreign_keys) > 0
                ),
                parsed AS (
                    SELECT table_name, fk_col,
                           SPLIT(ref_target, '\\\\.') AS parts
                    FROM fk_exploded
                    WHERE ref_target IS NOT NULL AND ref_target != ''
                )
                SELECT
                    CONCAT(table_name, '.', fk_col) AS col_a,
                    CONCAT(parts[0], '.', parts[1], '.', parts[2], '.', parts[3]) AS col_b,
                    table_name AS table_a,
                    CONCAT(parts[0], '.', parts[1], '.', parts[2]) AS table_b,
                    '' AS dtype_a, '' AS dtype_b,
                    1.0 AS col_similarity, 0.0 AS table_similarity
                FROM parsed
                WHERE SIZE(parts) >= 4
            """)
            df = df.withColumn("source_rank", F.lit(SR_DECLARED)).withColumn(
                "query_hit_count", F.lit(0)
            )
            from dbxmetagen.table_filter import table_names_col_filter

            if self.config.table_names:
                df = df.filter(
                    table_names_col_filter(F.col("table_a"), self.config.table_names)
                    | table_names_col_filter(F.col("table_b"), self.config.table_names)
                )
            elif self._changed_tables:
                ct_list = list(self._changed_tables)
                df = df.filter(
                    table_names_col_filter(F.col("table_a"), ct_list)
                    | table_names_col_filter(F.col("table_b"), ct_list)
                )
            return df
        except Exception as e:
            logger.warning("Declared FK candidate generation failed: %s", e)
            return empty

    # ------------------------------------------------------------------
    # Step 1c-post: Query history join candidates
    # ------------------------------------------------------------------
    def get_query_join_candidates(self) -> DataFrame:
        """Mine system.query.history for commonly-used JOIN patterns."""
        import re as _re
        cat, sch = self.config.catalog_name, self.config.schema_name
        empty_schema = (
            "col_a STRING, col_b STRING, table_a STRING, table_b STRING, "
            "dtype_a STRING, dtype_b STRING, col_similarity DOUBLE, table_similarity DOUBLE, "
            "query_hit_count LONG, source_rank INT"
        )
        try:
            cat_esc = cat.replace("!", "!!").replace("_", "!_").replace("%", "!%")
            sch_esc = sch.replace("!", "!!").replace("_", "!_").replace("%", "!%")
            rows = self.spark.sql(f"""
                SELECT statement FROM system.query.history
                WHERE start_time >= DATEADD(DAY, -30, CURRENT_TIMESTAMP())
                  AND statement LIKE '%JOIN%'
                  AND statement LIKE '%{cat_esc}.{sch_esc}%' ESCAPE '!'
                ORDER BY start_time DESC
                LIMIT 2000
            """).collect()
        except Exception as e:
            logger.debug("Query history not available: %s", e)
            return self.spark.createDataFrame([], empty_schema)

        join_re = _re.compile(
            r"(\w+(?:\.\w+){0,3})\.(\w+)\s*=\s*(\w+(?:\.\w+){0,3})\.(\w+)",
            _re.IGNORECASE,
        )
        prefix = f"{cat}.{sch}."
        pair_counts: dict = {}
        for r in rows:
            for m in join_re.finditer(r.statement or ""):
                tbl_a_raw, col_a_raw = m.group(1), m.group(2)
                tbl_b_raw, col_b_raw = m.group(3), m.group(4)
                # Resolve to FQN if alias-like (short name) -- skip if can't resolve
                tbl_a = tbl_a_raw if prefix.lower() in tbl_a_raw.lower() else None
                tbl_b = tbl_b_raw if prefix.lower() in tbl_b_raw.lower() else None
                if not tbl_a or not tbl_b:
                    continue
                if tbl_a.lower() == tbl_b.lower():
                    continue
                col_a_fq = f"{tbl_a}.{col_a_raw}"
                col_b_fq = f"{tbl_b}.{col_b_raw}"
                key = (min(col_a_fq, col_b_fq), max(col_a_fq, col_b_fq))
                pair_counts[key] = pair_counts.get(key, 0) + 1

        if not pair_counts:
            return self.spark.createDataFrame([], empty_schema)

        # Keep pairs seen >= 2 times
        from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType
        pairs = []
        for (ca, cb), cnt in pair_counts.items():
            if cnt < 2:
                continue
            tbl_a = ".".join(ca.split(".")[:-1])
            tbl_b = ".".join(cb.split(".")[:-1])
            pairs.append((ca, cb, tbl_a, tbl_b, "", "", min(cnt / 10.0, 1.0), 0.0, int(cnt)))
        if not pairs:
            return self.spark.createDataFrame([], empty_schema)
        schema = StructType([
            StructField("col_a", StringType()), StructField("col_b", StringType()),
            StructField("table_a", StringType()), StructField("table_b", StringType()),
            StructField("dtype_a", StringType()), StructField("dtype_b", StringType()),
            StructField("col_similarity", DoubleType()), StructField("table_similarity", DoubleType()),
            StructField("query_hit_count", LongType()),
        ])
        df = self.spark.createDataFrame(pairs, schema)
        df = df.withColumn("source_rank", F.lit(SR_QUERY))
        if self._changed_tables:
            from dbxmetagen.table_filter import table_names_col_filter
            ct_list = list(self._changed_tables)
            df = df.filter(
                table_names_col_filter(F.col("table_a"), ct_list)
                | table_names_col_filter(F.col("table_b"), ct_list)
            )
        logger.info("Query-history FK candidates: %d", df.count())
        return df

    # ------------------------------------------------------------------
    # Step 1d: Ontology entity match (optional)
    # ------------------------------------------------------------------
    # entity_match weights (see add_entity_match).
    ENTITY_MATCH_COLUMN_REF = 1.0      # col_a references B's primary entity (or vice versa)
    ENTITY_MATCH_PRIMARY_REL = 0.6     # ontology relationship between the two primary entities
    ENTITY_MATCH_SAME_PRIMARY = 0.4    # both tables have the same primary entity type

    def _table_columns(self, table: str) -> set:
        try:
            return {c.lower() for c in self.spark.table(table).columns}
        except Exception:
            return set()

    def add_entity_match(self, candidates: DataFrame) -> DataFrame:
        """Score how well the two tables' ontology entities support the pair.

        Returns EXACTLY one output row per input row. Every lookup below joins to at
        most one row: one primary entity per table, a DISTINCT (table, column, type)
        reference constrained to the other table's single primary type, and DISTINCT
        relationship pairs. (The previous version joined every entity of table A with
        every entity of table B, turning each candidate into n_a x n_b rows -- 9-16x
        on real schemas -- each with a different score, AI call and prompt label.)

        entity_match (max of):
          1.0  column-level reference: col_a is bound to a *referenced* entity whose
               type is table B's primary entity (or col_b -> table A's primary). This
               is the direct FK signal, e.g. cm.usubjid references Person and
               subjects is the Person table.
          0.6  table-level: an ontology relationship links the two primary entities.
               Relationships derived from earlier FK predictions (source='fk_inferred')
               are ignored, so past predictions can't boost themselves.
          0.4  both tables have the same primary entity type.
        Two tables that merely both *reference* the same entity (siblings such as
        cm and ex, both referencing Person) get no boost.
        entity_type_a / entity_type_b are the primary entity types.
        """
        ont = self.config.fq(self.config.ontology_entities_table)
        ont_rels = self.config.fq(self.config.ontology_relationships_table)
        ent_cols = self._table_columns(ont) if self.config.use_ontology_signals else []
        if not ent_cols:
            return candidates.withColumn("entity_match", F.lit(0.0)) \
                .withColumn("entity_type_a", F.lit(None).cast("string")) \
                .withColumn("entity_type_b", F.lit(None).cast("string"))
        rel_cols = self._table_columns(ont_rels)
        has_roles = "entity_role" in ent_cols
        has_src_cols = "source_columns" in ent_cols and has_roles
        candidates.createOrReplaceTempView("fk_cand")

        role_order = (
            "CASE WHEN entity_role = 'primary' THEN 0 ELSE 1 END, " if has_roles else ""
        )
        ctes = [f"""ent AS (
                SELECT EXPLODE(source_tables) AS table_name, entity_type, confidence
                       {", entity_role, source_columns" if has_src_cols else (", entity_role" if has_roles else "")}
                FROM {ont} WHERE confidence >= 0.4
            )""", f"""prim AS (
                SELECT table_name, entity_type{", source_columns" if has_src_cols else ""} FROM (
                    SELECT table_name, entity_type{", source_columns" if has_src_cols else ""}, ROW_NUMBER() OVER (
                        PARTITION BY table_name
                        ORDER BY {role_order}confidence DESC, entity_type
                    ) AS _rn FROM ent
                ) WHERE _rn = 1
            )"""]
        joins = [
            "LEFT JOIN prim pa ON c.table_a = pa.table_name",
            "LEFT JOIN prim pb ON c.table_b = pb.table_name",
        ]
        terms = [
            f"CASE WHEN pa.entity_type IS NOT NULL AND pa.entity_type = pb.entity_type "
            f"THEN {self.ENTITY_MATCH_SAME_PRIMARY} ELSE 0.0 END"
        ]
        if has_src_cols:
            # A column-level reference counts only when BOTH ends are bound: col_a is
            # bound to a referenced entity of B's primary type AND col_b is one of B's
            # primary entity's own columns (or the mirror image). Checking only the
            # referencing side gave 1.0 to every column of B (cm.usubjid <->
            # subjects.record_id / site_id / study_id).
            ctes.append("""refcols AS (
                SELECT DISTINCT table_name, LOWER(col) AS col_short, entity_type
                FROM ent LATERAL VIEW EXPLODE(source_columns) x AS col
                WHERE COALESCE(entity_role, 'referenced') = 'referenced' AND col IS NOT NULL
            )""")
            # The referenced column must also be a KEY, not just any attribute bound
            # to the entity (Person's columns include sex and age). Use profiling's
            # uniqueness flag when profiling exists; otherwise the binding alone.
            stats_t = self.config.fq("column_profiling_stats")
            snaps_t = self.config.fq("profiling_snapshots")
            stats_cols = self._table_columns(stats_t)
            key_filter = ""
            if {"is_unique_candidate", "column_name", "table_name", "snapshot_id"} <= stats_cols \
                    and self._table_columns(snaps_t):
                ctes.append(f"""uniq AS (
                    SELECT DISTINCT cs.table_name, LOWER(cs.column_name) AS col_short
                    FROM {stats_t} cs
                    INNER JOIN (
                        SELECT snapshot_id, table_name FROM (
                            SELECT snapshot_id, table_name, ROW_NUMBER() OVER (
                                PARTITION BY table_name ORDER BY snapshot_time DESC) AS _rn
                            FROM {snaps_t}
                        ) WHERE _rn = 1
                    ) l ON cs.snapshot_id = l.snapshot_id AND cs.table_name = l.table_name
                    WHERE cs.is_unique_candidate = true
                )""")
                key_filter = (
                    " AND EXISTS (SELECT 1 FROM uniq u WHERE u.table_name = prim.table_name"
                    " AND u.col_short = LOWER(col))"
                )
            ctes.append(f"""primcols AS (
                SELECT DISTINCT table_name, LOWER(col) AS col_short
                FROM prim LATERAL VIEW EXPLODE(source_columns) x AS col
                WHERE col IS NOT NULL{key_filter}
            )""")
            _short = "LOWER(ELEMENT_AT(SPLIT(c.{side}, '\\\\.'), -1))"
            joins += [
                "LEFT JOIN refcols ra ON ra.table_name = c.table_a "
                f"AND ra.col_short = {_short.format(side='col_a')} "
                "AND ra.entity_type = pb.entity_type",
                "LEFT JOIN refcols rb ON rb.table_name = c.table_b "
                f"AND rb.col_short = {_short.format(side='col_b')} "
                "AND rb.entity_type = pa.entity_type",
                "LEFT JOIN primcols ka ON ka.table_name = c.table_a "
                f"AND ka.col_short = {_short.format(side='col_a')}",
                "LEFT JOIN primcols kb ON kb.table_name = c.table_b "
                f"AND kb.col_short = {_short.format(side='col_b')}",
            ]
            terms.append(
                "CASE WHEN (ra.col_short IS NOT NULL AND kb.col_short IS NOT NULL) "
                "OR (rb.col_short IS NOT NULL AND ka.col_short IS NOT NULL) "
                f"THEN {self.ENTITY_MATCH_COLUMN_REF} ELSE 0.0 END"
            )
        if {"src_entity_type", "dst_entity_type"} <= rel_cols:
            not_inferred = (
                "AND COALESCE(source, '') != 'fk_inferred'" if "source" in rel_cols else ""
            )
            ctes.append(f"""ent_rels AS (
                SELECT DISTINCT src_entity_type, dst_entity_type
                FROM {ont_rels} WHERE confidence >= 0.4 {not_inferred}
            )""")
            joins += [
                "LEFT JOIN ent_rels r1 ON pa.entity_type = r1.src_entity_type "
                "AND pb.entity_type = r1.dst_entity_type",
                "LEFT JOIN ent_rels r2 ON pa.entity_type = r2.dst_entity_type "
                "AND pb.entity_type = r2.src_entity_type",
            ]
            terms.append(
                f"CASE WHEN r1.src_entity_type IS NOT NULL OR r2.src_entity_type IS NOT NULL "
                f"THEN {self.ENTITY_MATCH_PRIMARY_REL} ELSE 0.0 END"
            )
        score = terms[0] if len(terms) == 1 else f"GREATEST({', '.join(terms)})"
        nl = chr(10)
        sql = (
            "WITH " + ("," + nl).join(ctes) + nl
            + "SELECT c.*, pa.entity_type AS entity_type_a, pb.entity_type AS entity_type_b, "
            + f"CAST({score} AS DOUBLE) AS entity_match" + nl
            + "FROM fk_cand c" + nl + nl.join(joins)
        )
        return self.spark.sql(sql)

    # ------------------------------------------------------------------
    # Step 1d: Lineage-based candidate boosting
    # ------------------------------------------------------------------
    def add_lineage_signal(self, candidates: DataFrame) -> DataFrame:
        """Score candidates based on table lineage overlap from extended_table_metadata.

        Scoring rules (order matters):
        - Direct neighbor (either direction in upstream/downstream): 1.0
        - Shared upstream tables (intersection non-empty): 0.6
        - Otherwise: 0.0
        """
        ext = self.config.fq("extended_table_metadata")
        try:
            lineage_df = self.spark.sql(
                f"SELECT table_name, upstream_tables, downstream_tables FROM {ext}"
            )
            lineage_df.count()
        except Exception:
            return candidates.withColumn("lineage_score", F.lit(0.0))

        pairs = candidates.select("table_a", "table_b").distinct()
        lin_a = lineage_df.alias("la")
        lin_b = lineage_df.alias("lb")

        scored = (
            pairs
            .join(lin_a, pairs.table_a == F.col("la.table_name"), "left")
            .join(lin_b, pairs.table_b == F.col("lb.table_name"), "left")
            .select(
                pairs.table_a.alias("_la"),
                pairs.table_b.alias("_lb"),
                F.when(
                    F.array_contains(F.coalesce(F.col("la.upstream_tables"), F.array()), pairs.table_b)
                    | F.array_contains(F.coalesce(F.col("la.downstream_tables"), F.array()), pairs.table_b)
                    | F.array_contains(F.coalesce(F.col("lb.upstream_tables"), F.array()), pairs.table_a)
                    | F.array_contains(F.coalesce(F.col("lb.downstream_tables"), F.array()), pairs.table_a),
                    F.lit(1.0),
                ).when(
                    F.size(F.array_intersect(
                        F.coalesce(F.col("la.upstream_tables"), F.array()),
                        F.coalesce(F.col("lb.upstream_tables"), F.array()),
                    )) > 0,
                    F.lit(0.6),
                ).otherwise(F.lit(0.0)).alias("lineage_score"),
            )
        )

        result = candidates.join(
            scored,
            (candidates.table_a == scored._la) & (candidates.table_b == scored._lb),
            "left",
        ).drop("_la", "_lb")
        lineage_df = None
        return result.withColumn("lineage_score", F.coalesce(F.col("lineage_score"), F.lit(0.0)))

    # ------------------------------------------------------------------
    # Step 1e: Domain-based candidate boosting
    # ------------------------------------------------------------------
    def add_domain_signal(self, candidates: DataFrame) -> DataFrame:
        """Score candidates based on shared domain/subdomain from metadata_generation_log."""
        log_table = self.config.fq("metadata_generation_log")
        try:
            dom_df = self.spark.sql(f"""
                SELECT table_name, domain, subdomain FROM (
                    SELECT table_name, domain, subdomain,
                           ROW_NUMBER() OVER (PARTITION BY table_name ORDER BY _created_at DESC) AS rn
                    FROM {log_table}
                    WHERE metadata_type = 'domain'
                      AND domain IS NOT NULL AND domain != 'unknown'
                      AND (column_name IS NULL OR column_name = 'None')
                ) WHERE rn = 1
            """)
            dom_df = dom_df.select(
                F.col("table_name").alias("_dom_tbl"),
                F.col("domain").alias("_dom"),
                F.col("subdomain").alias("_sub"),
            )
        except Exception:
            return (
                candidates.withColumn("domain_match", F.lit(0.0))
                .withColumn("domain_a", F.lit(None).cast("string"))
                .withColumn("domain_b", F.lit(None).cast("string"))
            )

        da = dom_df.alias("da")
        db = dom_df.alias("db")
        result = (
            candidates
            .join(da, candidates.table_a == F.col("da._dom_tbl"), "left")
            .withColumnRenamed("_dom", "domain_a")
            .withColumnRenamed("_sub", "subdomain_a")
            .drop("_dom_tbl")
            .join(db, candidates.table_b == F.col("db._dom_tbl"), "left")
            .withColumnRenamed("_dom", "domain_b")
            .withColumnRenamed("_sub", "subdomain_b")
            .drop("_dom_tbl")
        )
        result = result.withColumn(
            "domain_match",
            F.when(
                F.col("domain_a").isNotNull()
                & F.col("domain_b").isNotNull()
                & (F.col("domain_a") == F.col("domain_b"))
                & (F.col("subdomain_a") == F.col("subdomain_b")),
                1.0,
            ).when(
                F.col("domain_a").isNotNull()
                & F.col("domain_b").isNotNull()
                & (F.col("domain_a") == F.col("domain_b")),
                0.5,
            ).otherwise(0.0),
        )
        return result

    def add_pk_signal(self, candidates: DataFrame) -> DataFrame:
        """Add is_pk_a / is_pk_b flags from ontology_column_properties primary_key classification."""
        cp = self.config.fq(self.config.column_properties_table)
        _default = candidates.withColumn("is_pk_a", F.lit(False)).withColumn("is_pk_b", F.lit(False))
        if not self.config.use_ontology_signals:
            return _default
        try:
            pk_fqns = [
                r.pk_fqn for r in self.spark.sql(f"""
                    SELECT CONCAT(table_name, '.', LOWER(column_name)) AS pk_fqn
                    FROM {cp}
                    WHERE property_role = 'primary_key' AND confidence >= 0.5
                """).collect()
            ]
        except Exception:
            return _default
        if not pk_fqns:
            return _default
        col_a_fqn = F.concat(F.col("table_a"), F.lit("."),
                             F.lower(F.substring_index(F.col("col_a"), ".", -1)))
        col_b_fqn = F.concat(F.col("table_b"), F.lit("."),
                             F.lower(F.substring_index(F.col("col_b"), ".", -1)))
        return (
            candidates
            .withColumn("is_pk_a", col_a_fqn.isin(pk_fqns))
            .withColumn("is_pk_b", col_b_fqn.isin(pk_fqns))
        )

    # ------------------------------------------------------------------
    # Backfill embedding similarity for candidates missing graph edges
    # ------------------------------------------------------------------
    def _backfill_embedding_similarity(self, candidates: DataFrame) -> DataFrame:
        """Compute cosine similarity from graph_nodes embeddings for candidates with col_similarity=0.

        Name-based and ontology candidates start with col_similarity=0.0.  If the
        similarity_edges threshold (0.85) excluded a valid pair, the propagation
        step finds nothing to propagate.  This backfill joins against the raw
        embeddings in graph_nodes and computes the dot product directly.
        """
        nodes = self.config.fq(self.config.nodes_table)
        try:
            zero_count = candidates.filter(F.col("col_similarity") == 0.0).count()
            if zero_count == 0:
                return candidates
            emb_a = self.spark.sql(
                f"SELECT id AS _emb_a_id, embedding AS _emb_a FROM {nodes} WHERE embedding IS NOT NULL"
            )
            emb_b = self.spark.sql(
                f"SELECT id AS _emb_b_id, embedding AS _emb_b FROM {nodes} WHERE embedding IS NOT NULL"
            )
            cands_zero = (
                candidates.filter(F.col("col_similarity") == 0.0)
                .join(emb_a, F.col("col_a") == F.col("_emb_a_id"), "inner")
                .join(emb_b, F.col("col_b") == F.col("_emb_b_id"), "inner")
                .withColumn(
                    "_cosine",
                    F.aggregate(
                        F.zip_with(F.col("_emb_a"), F.col("_emb_b"), lambda a, b: a * b),
                        F.lit(0.0).cast("double"),
                        lambda acc, x: acc + x,
                    ),
                )
                .withColumn("col_similarity", F.greatest(F.col("col_similarity"), F.col("_cosine")))
                .drop("_cosine", "_emb_a_id", "_emb_a", "_emb_b_id", "_emb_b")
            )
            cands_nonzero = candidates.filter(F.col("col_similarity") != 0.0)
            result = cands_nonzero.unionByName(cands_zero, allowMissingColumns=True)
            logger.info("Backfilled embedding similarity for %d candidates with col_similarity=0", zero_count)
            return result
        except Exception as e:
            logger.warning("Embedding similarity backfill failed, skipping: %s", e)
            return candidates

    # ------------------------------------------------------------------
    # Step 2: Sample values
    # ------------------------------------------------------------------
    def sample_values(self, candidates: DataFrame) -> DataFrame:
        """Fallback: carry forward dtype and rely on AI + rules (no source sampling)."""
        return candidates.withColumn(
            "samples_a", F.lit(None).cast("array<string>")
        ).withColumn("samples_b", F.lit(None).cast("array<string>"))

    def _sample_sql(self, table: str, selects: str, shorts: List[str], limit: int) -> str:
        """Value-sample query. A bare LIMIT returns whatever rows the scan yields first,
        which can change between runs; on Delta, take a fixed REPEATABLE sample and
        order it by a hash so the same rows come back every run. Federation keeps the
        plain LIMIT (no remote full scan)."""
        if self.config.federation_mode:
            return f"SELECT {selects} FROM {quote_fqn(table)} LIMIT {limit}"
        order = "xxhash64(" + ", ".join(f"`{s}`" for s in shorts) + ")"
        return (
            f"SELECT {selects} FROM {quote_fqn(table)} "
            f"TABLESAMPLE ({self.config.cardinality_sample_rows} ROWS) REPEATABLE (42) "
            f"ORDER BY {order} LIMIT {limit}"
        )

    def _sample_from_source(self, candidates: DataFrame) -> DataFrame:
        """Sample values from source tables, batched per-table to minimize SQL calls."""
        rows = (
            candidates.select("col_a", "col_b", "table_a", "table_b")
            .distinct()
            .collect()
        )
        n = self.config.sample_size

        # Group columns by table so we issue one query per table
        table_cols: dict = {}  # table -> set of (fq_col_id, short_name)
        for row in rows:
            for col_id, tbl_id in [(row.col_a, row.table_a), (row.col_b, row.table_b)]:
                table_cols.setdefault(tbl_id, set()).add((col_id, col_id.split(".")[-1]))

        from concurrent.futures import ThreadPoolExecutor, as_completed

        sample_map: dict = {}

        def _fetch_table_samples(tbl_id, col_list):
            # Multiple candidates may reference the same physical column; SELECT must
            # not emit duplicate aliases (e.g. three `target_id` -> AMBIGUOUS_REFERENCE).
            by_short: dict[str, str] = {}
            for fq_id, short in col_list:
                by_short.setdefault(short, fq_id)
            unique_cols = [(fq, short) for short, fq in by_short.items()]
            selects = ", ".join(
                f"CAST(`{short}` AS STRING) AS `{short}`" for _, short in unique_cols
            )
            result = {}
            try:
                tbl_rows = self.spark.sql(
                    self._sample_sql(tbl_id, selects, [short for _, short in unique_cols], n * 3)
                ).collect()
                for fq_id, short in col_list:
                    vals = list({getattr(r, short) for r in tbl_rows if getattr(r, short, None) is not None})[:n]
                    result[fq_id] = vals
            except Exception:
                for fq_id, _ in col_list:
                    result[fq_id] = []
            return result

        workers = _FEDERATION_MAX_WORKERS if self.config.federation_mode else 16
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {
                pool.submit(_fetch_table_samples, tbl_id, list(col_set)): tbl_id
                for tbl_id, col_set in table_cols.items()
            }
            for f in as_completed(futures):
                sample_map.update(f.result())

        from pyspark.sql.types import StructType, StructField, StringType, ArrayType
        sample_rows = [(k, v) for k, v in sample_map.items()]
        sample_schema = StructType([
            StructField("_col_id", StringType()),
            StructField("_samples", ArrayType(StringType())),
        ])
        sample_df = F.broadcast(self.spark.createDataFrame(sample_rows, sample_schema))
        sa = sample_df.alias("sa")
        sb = sample_df.alias("sb")
        return (
            candidates
            .join(sa, F.col("col_a") == F.col("sa._col_id"), "left")
            .withColumn("samples_a", F.coalesce(F.col("sa._samples"), F.array()))
            .drop(F.col("sa._col_id"), F.col("sa._samples"))
            .join(sb, F.col("col_b") == F.col("sb._col_id"), "left")
            .withColumn("samples_b", F.coalesce(F.col("sb._samples"), F.array()))
            .drop(F.col("sb._col_id"), F.col("sb._samples"))
        )

    # ------------------------------------------------------------------
    # Step 2b: Cardinality analysis
    # ------------------------------------------------------------------
    def _load_profiling_stats(self) -> dict:
        """Try to load pre-computed column stats keyed by FQN col_id (latest snapshot only)."""
        stats: dict = {}
        try:
            df = self.spark.sql(
                f"SELECT cs.table_name, cs.column_name, cs.distinct_count "
                f"FROM {self.config.fq('column_profiling_stats')} cs "
                f"INNER JOIN ("
                f"  SELECT snapshot_id, table_name FROM ("
                f"    SELECT snapshot_id, table_name, ROW_NUMBER() OVER "
                f"      (PARTITION BY table_name ORDER BY snapshot_time DESC) rn "
                f"    FROM {self.config.fq('profiling_snapshots')}"
                f"  ) WHERE rn = 1"
                f") latest ON cs.snapshot_id = latest.snapshot_id "
                f"  AND cs.table_name = latest.table_name"
            )
            for r in df.toLocalIterator():
                stats[f"{r.table_name}.{r.column_name}"] = r.distinct_count
        except Exception:
            pass
        return stats

    def _load_profiling_row_counts(self) -> dict:
        """Try to load per-table row counts from profiling_snapshots."""
        counts: dict = {}
        try:
            df = self.spark.sql(
                f"SELECT table_name, row_count FROM ("
                f"  SELECT table_name, row_count, ROW_NUMBER() OVER "
                f"    (PARTITION BY table_name ORDER BY snapshot_time DESC) rn "
                f"  FROM {self.config.fq('profiling_snapshots')}"
                f") WHERE rn = 1"
            )
            for r in df.toLocalIterator():
                counts[r.table_name] = r.row_count
        except Exception:
            pass
        return counts

    def cardinality_analysis(self, candidates: DataFrame) -> DataFrame:
        """Batch cardinality analysis using profiling stats when available,
        falling back to TABLESAMPLE for unprofiled columns."""
        col_a_rows = candidates.select(
            F.col("col_a").alias("col_id"), F.col("table_a").alias("tbl_id")
        ).distinct()
        col_b_rows = candidates.select(
            F.col("col_b").alias("col_id"), F.col("table_b").alias("tbl_id")
        ).distinct()
        all_cols = list(col_a_rows.unionByName(col_b_rows).distinct().toLocalIterator())

        # Try pre-computed profiling stats first
        profiled_distinct = self._load_profiling_stats()
        profiled_row_counts = self._load_profiling_row_counts()

        col_stats: dict = {}
        unprofiled_by_table: dict = {}
        for r in all_cols:
            col_short = r.col_id.split(".")[-1]
            ratio = _profiled_uniqueness(
                profiled_distinct.get(r.col_id), profiled_row_counts.get(r.tbl_id)
            )
            if ratio is not None:
                col_stats[r.col_id] = ratio
            else:
                unprofiled_by_table.setdefault(r.tbl_id, []).append((r.col_id, col_short))

        # Fallback: sample for unprofiled columns (LIMIT for federation, TABLESAMPLE otherwise)
        def _cardinality_for_table(tbl, cols_list):
            result = {}
            try:
                count_exprs = ", ".join(
                    f"COUNT(DISTINCT `{cs}`) AS `d_{ci.replace('.', '_')}`"
                    for ci, cs in cols_list
                )
                if self.config.federation_mode:
                    col_selects = ", ".join(f"`{cs}`" for _, cs in cols_list)
                    sample_n = _FEDERATION_SAMPLE_ROWS
                    sample_sql = f"SELECT COUNT(*) AS total, {count_exprs} FROM (SELECT {col_selects} FROM {quote_fqn(tbl)} LIMIT {sample_n})"
                else:
                    sample_n = self.config.cardinality_sample_rows
                    sample_sql = f"SELECT COUNT(*) AS total, {count_exprs} FROM {quote_fqn(tbl)} TABLESAMPLE ({sample_n} ROWS) REPEATABLE (42)"
                row = self.spark.sql(sample_sql).collect()[0]
                total = max(row.total, 1)
                for ci, cs in cols_list:
                    result[ci] = row[f"d_{ci.replace('.', '_')}"] / total
            except Exception as e:
                logger.debug("Cardinality query failed for table %s: %s", tbl, e)
                for ci, _ in cols_list:
                    result[ci] = 0.5
            return result

        if self.config.federation_mode and len(unprofiled_by_table) > 1:
            from concurrent.futures import ThreadPoolExecutor, as_completed
            with ThreadPoolExecutor(max_workers=_FEDERATION_MAX_WORKERS) as pool:
                futs = {
                    pool.submit(_cardinality_for_table, tbl, cl): tbl
                    for tbl, cl in unprofiled_by_table.items()
                }
                for f in as_completed(futs):
                    col_stats.update(f.result())
        else:
            for tbl, cols_list in unprofiled_by_table.items():
                col_stats.update(_cardinality_for_table(tbl, cols_list))

        if not col_stats:
            return candidates.withColumn("pk_uniqueness", F.lit(0.5)) \
                .withColumn("_card_ratio_a", F.lit(0.5)) \
                .withColumn("_card_ratio_b", F.lit(0.5))

        # Build stats lookup as a broadcast DataFrame -- avoids collecting all pairs
        from pyspark.sql.types import StructType, StructField, StringType, DoubleType
        stat_rows = [(k, v) for k, v in col_stats.items()]
        stat_schema = StructType([
            StructField("_col_id", StringType()),
            StructField("_card_ratio", DoubleType()),
        ])
        stat_df = F.broadcast(self.spark.createDataFrame(stat_rows, stat_schema))
        stat_a = stat_df.alias("sa")
        stat_b = stat_df.alias("sb")
        result = (
            candidates
            .join(stat_a, candidates.col_a == F.col("sa._col_id"), "left")
            .withColumn("_card_ratio_a", F.coalesce(F.col("sa._card_ratio"), F.lit(0.5)))
            .drop(F.col("sa._col_id"), F.col("sa._card_ratio"))
            .join(stat_b, candidates.col_b == F.col("sb._col_id"), "left")
            .withColumn("_card_ratio_b", F.coalesce(F.col("sb._card_ratio"), F.lit(0.5)))
            .drop(F.col("sb._col_id"), F.col("sb._card_ratio"))
            .withColumn("pk_uniqueness", F.greatest(F.col("_card_ratio_a"), F.col("_card_ratio_b")))
        )
        return (
            result
            .withColumn("pk_uniqueness", F.coalesce(F.col("pk_uniqueness"), F.lit(0.5)))
            .withColumn("_card_ratio_a", F.coalesce(F.col("_card_ratio_a"), F.lit(0.5)))
            .withColumn("_card_ratio_b", F.coalesce(F.col("_card_ratio_b"), F.lit(0.5)))
        )

    # ------------------------------------------------------------------
    # Step 2c: Referential integrity check
    # ------------------------------------------------------------------
    def _ensure_table_sample(self, table: str, col_short: str) -> str:
        """Sample a table once and register as temp view; return the view name."""
        view_key = (table, col_short)
        if view_key not in self._table_samples:
            view_name = f"_sample_{table.replace('.', '_')}_{col_short}"
            try:
                if self.config.federation_mode:
                    n = _FEDERATION_SAMPLE_ROWS
                    self.spark.sql(
                        f"SELECT CAST(`{col_short}` AS STRING) AS val "
                        f"FROM {quote_fqn(table)} "
                        f"WHERE `{col_short}` IS NOT NULL "
                        f"LIMIT {n}"
                    ).createOrReplaceTempView(view_name)
                else:
                    n = self.config.cardinality_sample_rows
                    self.spark.sql(
                        f"SELECT CAST(`{col_short}` AS STRING) AS val "
                        f"FROM {quote_fqn(table)} TABLESAMPLE ({n} ROWS) REPEATABLE (42) "
                        f"WHERE `{col_short}` IS NOT NULL"
                    ).createOrReplaceTempView(view_name)
            except Exception as e:
                if self.config.federation_mode:
                    raise RuntimeError(
                        f"Federation sample fetch failed for {table}.{col_short}: {e}"
                    ) from e
                self.spark.createDataFrame([], "val STRING").createOrReplaceTempView(view_name)
            self._table_samples[view_key] = view_name
        return self._table_samples[view_key]

    def _batch_ensure_table_samples(self, pairs: list) -> None:
        """Batch-create temp views grouped by table to minimize remote queries.

        For federation_mode, groups (table, col_short) pairs by table and issues
        one multi-column query per table instead of one per column. Results are
        split into per-column temp views with the same schema _ensure_table_sample
        produces (single ``val STRING`` column).

        For Delta, delegates to _ensure_table_sample (TABLESAMPLE is local/fast).
        """
        if not self.config.federation_mode:
            for tbl, col_short in pairs:
                self._ensure_table_sample(tbl, col_short)
            return

        # Deduplicate and skip already-cached pairs
        needed: dict[str, list[str]] = {}
        for tbl, col_short in pairs:
            if (tbl, col_short) not in self._table_samples:
                cols = needed.setdefault(tbl, [])
                if col_short not in cols:
                    cols.append(col_short)

        if not needed:
            return

        for tbl, cols in needed.items():
            selects = ", ".join(f"CAST(`{c}` AS STRING) AS `{c}`" for c in cols)
            where = " OR ".join(f"`{c}` IS NOT NULL" for c in cols)
            try:
                df = self.spark.sql(
                    f"SELECT {selects} FROM {quote_fqn(tbl)} "
                    f"WHERE {where} LIMIT {_FEDERATION_SAMPLE_ROWS}"
                )
                _schema = df.schema
                df = self.spark.createDataFrame(df.collect(), schema=_schema)
            except Exception as e:
                raise RuntimeError(
                    f"Federation batch sample fetch failed for {tbl} columns {cols}: {e}"
                ) from e
            for c in cols:
                vn = f"_sample_{tbl.replace('.', '_')}_{c}"
                df.select(F.col(f"`{c}`").cast("string").alias("val")) \
                    .filter(F.col("val").isNotNull()) \
                    .createOrReplaceTempView(vn)
                self._table_samples[(tbl, c)] = vn

    def referential_integrity(self, candidates: DataFrame) -> DataFrame:
        """Batch RI check using UNION ALL to minimize round-trips."""
        ri_filter = F.col("rule_score") >= self.config.rule_score_min_for_ai
        if "skip_ai" in candidates.columns:
            ri_filter = ri_filter | F.col("skip_ai")
        rows = (
            candidates.filter(ri_filter)
            .select("col_a", "col_b", "table_a", "table_b")
            .distinct()
            .collect()
        )

        # Pre-create all needed table sample views (batched per table for federation)
        pairs = []
        for row in rows:
            pairs.append((row.table_a, row.col_a.split(".")[-1]))
            pairs.append((row.table_b, row.col_b.split(".")[-1]))
        self._batch_ensure_table_samples(pairs)

        # Build a single UNION ALL query for all RI checks
        fragments = []
        for row in rows:
            va = self._table_samples.get((row.table_a, row.col_a.split(".")[-1]))
            vb = self._table_samples.get((row.table_b, row.col_b.split(".")[-1]))
            if not va or not vb:
                continue
            ca, cb = row.col_a.replace("'", "''"), row.col_b.replace("'", "''")
            fragments.append(
                f"SELECT '{ca}' AS ca, '{cb}' AS cb, "
                f"COUNT(DISTINCT a.val) AS total_a, "
                f"SUM(CASE WHEN b.val IS NULL THEN 1 ELSE 0 END) AS orphan_ab "
                f"FROM (SELECT DISTINCT val FROM {va}) a "
                f"LEFT JOIN (SELECT DISTINCT val FROM {vb}) b ON a.val = b.val"
            )
            fragments.append(
                f"SELECT '{cb}' AS ca, '{ca}' AS cb, "
                f"COUNT(DISTINCT a.val) AS total_a, "
                f"SUM(CASE WHEN b.val IS NULL THEN 1 ELSE 0 END) AS orphan_ab "
                f"FROM (SELECT DISTINCT val FROM {vb}) a "
                f"LEFT JOIN (SELECT DISTINCT val FROM {va}) b ON a.val = b.val"
            )

        if not fragments:
            return candidates.withColumn("ri_score", F.lit(0.5))

        from concurrent.futures import ThreadPoolExecutor, as_completed

        BATCH = 200
        all_ri_rows = []
        batches = [
            " UNION ALL ".join(fragments[i : i + BATCH])
            for i in range(0, len(fragments), BATCH)
        ]

        def _exec_ri_batch(sql):
            return self.spark.sql(sql).collect()

        with ThreadPoolExecutor(max_workers=min(8, len(batches))) as pool:
            futures = [pool.submit(_exec_ri_batch, b) for b in batches]
            for f in as_completed(futures):
                all_ri_rows.extend(f.result())

        # Compute RI per pair: max(ri_ab, ri_ba)
        pair_ri: dict = {}
        for r in all_ri_rows:
            total = max(r.total_a or 0, 1)
            ri = max(0.0, 1.0 - (r.orphan_ab or 0) / total)
            key = tuple(sorted([r.ca, r.cb]))
            pair_ri[key] = max(pair_ri.get(key, 0.0), ri)

        stats = []
        for row in rows:
            key = tuple(sorted([row.col_a, row.col_b]))
            stats.append((row.col_a, row.col_b, pair_ri.get(key, 0.5)))

        ri_df = self.spark.createDataFrame(stats, ["_ra", "_rb", "ri_score"])
        result = candidates.join(
            ri_df,
            (candidates.col_a == ri_df._ra) & (candidates.col_b == ri_df._rb),
            "left",
        ).drop("_ra", "_rb")
        return result.withColumn("ri_score", F.coalesce(F.col("ri_score"), F.lit(0.5)))

    # ------------------------------------------------------------------
    # Step 3: Rule-based scoring
    # ------------------------------------------------------------------
    def rule_score(self, candidates: DataFrame) -> DataFrame:
        """Compute a heuristic joinability score with improved name matching."""
        # dtype compatibility
        _int_types = ("int", "bigint", "long", "integer")
        _str_types = ("string", "varchar", "char")
        dtype_score = (
            F.when(F.col("dtype_a") == F.col("dtype_b"), 1.0)
            .when(
                (F.col("dtype_a").isin(*_str_types)) & (F.col("dtype_b").isin(*_int_types)),
                0.7,
            )
            .when(
                (F.col("dtype_b").isin(*_str_types)) & (F.col("dtype_a").isin(*_int_types)),
                0.7,
            )
            .when(
                F.col("dtype_a").isin(*_int_types) & F.col("dtype_b").isin(*_int_types),
                0.9,
            )
            .when(
                F.col("dtype_a").isin(*_str_types) & F.col("dtype_b").isin(*_str_types),
                0.9,
            )
            .otherwise(0.0)
        )

        # Column name suffix heuristic (id, key, code patterns)
        id_pattern = F.when(
            (F.lower(F.col("col_a")).rlike("(_id|_key|_code)$"))
            | (F.lower(F.col("col_b")).rlike("(_id|_key|_code)$")),
            1.0,
        ).otherwise(0.0)

        col_a_short = F.lower(F.element_at(F.split(F.col("col_a"), "\\."), -1))
        col_b_short = F.lower(F.element_at(F.split(F.col("col_b"), "\\."), -1))
        tbl_a_short = F.lower(F.element_at(F.split(F.col("table_a"), "\\."), -1))
        tbl_b_short = F.lower(F.element_at(F.split(F.col("table_b"), "\\."), -1))
        # Token-boundary match: col must start with table stem or have it after '_'.
        _prefix_re = "^(dim_|fct_|fact_|stg_)"
        tbl_b_stem = _singularize_col(F.regexp_replace(tbl_b_short, _prefix_re, ""))
        tbl_a_stem = _singularize_col(F.regexp_replace(tbl_a_short, _prefix_re, ""))
        _stripped = "regexp_replace(lower(element_at(split({tbl}, '\\\\.'), -1)), '^(dim_|fct_|fact_|stg_)', '')"
        _stem_sql_a = _singularize_sql(_stripped.format(tbl='table_a'))
        _stem_sql_b = _singularize_sql(_stripped.format(tbl='table_b'))
        _a_matches_b = F.expr(
            f"rlike(lower(element_at(split(col_a, '\\\\.'), -1)), "
            f"concat('(^|_)', {_stem_sql_b}, '(_|$)'))"
        )
        _b_matches_a = F.expr(
            f"rlike(lower(element_at(split(col_b, '\\\\.'), -1)), "
            f"concat('(^|_)', {_stem_sql_a}, '(_|$)'))"
        )
        table_name_match = F.when(_a_matches_b | _b_matches_a, 1.0).otherwise(0.0)

        # fk_ or ref_ prefix stripping
        fk_prefix = F.when(
            col_a_short.rlike("^(fk_|ref_)") | col_b_short.rlike("^(fk_|ref_)"),
            1.0,
        ).otherwise(0.0)

        # Value overlap (when samples available)
        overlap = F.when(
            F.col("samples_a").isNotNull() & F.col("samples_b").isNotNull(),
            F.size(F.array_intersect("samples_a", "samples_b"))
            / F.greatest(F.size("samples_a"), F.lit(1)).cast("double"),
        ).otherwise(F.lit(0.0))

        entity_match = F.col("entity_match") if "entity_match" in candidates.columns else F.lit(0.0)
        lineage_sig = F.col("lineage_score") if "lineage_score" in candidates.columns else F.lit(0.0)
        domain_sig = F.col("domain_match") if "domain_match" in candidates.columns else F.lit(0.0)
        bonus = self.config.ontology_match_bonus_weight

        source_bonus = (
            F.when(F.col("source_rank") == F.lit(SR_DECLARED), 0.25)
            .when(F.col("source_rank") == F.lit(SR_QUERY), 0.20)
            .when(F.col("source_rank") == F.lit(SR_COL_PROP), 0.20)
            .when(F.col("source_rank") == F.lit(SR_NAME), 0.15)
            .when(F.col("source_rank") == F.lit(SR_ONTOLOGY), 0.10)
            .when(F.col("source_rank") == F.lit(SR_DATA_OVERLAP), 0.10)
            .otherwise(0.0)
        )

        # New signals gated by system-column exclusion
        sys_pattern = "|".join(f"({p})" for p in self.config.system_column_patterns)
        is_system_col = F.when(
            col_a_short.rlike(sys_pattern) | col_b_short.rlike(sys_pattern), 1.0
        ).otherwise(0.0) if sys_pattern else F.lit(0.0)
        not_system = F.lit(1.0) - is_system_col

        # Both-generic gate: when BOTH column short-names are generic (id x id,
        # status x type), the name-only boosts below (id_pattern, sim_floor,
        # pk_match) shouldn't push the pair over rule_score_min_for_ai on their
        # own -- there's no entity evidence. Single-generic pairs (customer_id x
        # id) have both_generic=0 and are unaffected.
        generic_names = [n.lower() for n in self.config.generic_column_names]
        both_generic = (
            F.when(col_a_short.isin(*generic_names) & col_b_short.isin(*generic_names), 1.0).otherwise(0.0)
            if generic_names else F.lit(0.0)
        )
        not_both_generic = F.lit(1.0) - both_generic

        schema_a = F.element_at(F.split(F.col("table_a"), "\\."), 2)
        schema_b = F.element_at(F.split(F.col("table_b"), "\\."), 2)
        schema_signal = F.when(
            schema_a == schema_b,
            F.lit(self.config.same_schema_bonus),
        ).otherwise(F.lit(self.config.cross_schema_penalty))

        same_domain = domain_sig

        # Nonlinear similarity floor: tiered boost for very high col_similarity
        sim_floor = F.expr(
            "CASE WHEN col_similarity >= 0.98 THEN 0.15 "
            "WHEN col_similarity >= 0.95 THEN 0.10 "
            "WHEN col_similarity >= 0.90 THEN 0.05 "
            "ELSE 0.0 END"
        )

        # PK signal: boost when one side is a known primary key
        pk_match = F.when(
            F.coalesce(F.col("is_pk_a"), F.lit(False))
            | F.coalesce(F.col("is_pk_b"), F.lit(False)),
            1.0,
        ).otherwise(0.0)

        # PQ-1: data-overlap (value containment) signal carried by the value-overlap
        # generator. Lets a name-free key (npi/ndc/email) clear rule_score_min_for_ai on
        # data merit. Guarded: absent column -> 0.0 (no effect on other code paths).
        data_overlap_sig = (
            F.coalesce(F.col("_data_overlap"), F.lit(0.0))
            if "_data_overlap" in candidates.columns else F.lit(0.0)
        )
        data_overlap_w = self.config.fk_data_overlap_weight

        return (
            candidates.withColumn(
                "rule_score",
                F.round(
                    F.col("col_similarity") * 0.05
                    + dtype_score * 0.15
                    + id_pattern * 0.1 * not_both_generic
                    + table_name_match * 0.15
                    + fk_prefix * 0.05
                    + overlap * 0.1
                    + entity_match * bonus
                    + lineage_sig * 0.1
                    + source_bonus * 0.10
                    + schema_signal * not_system
                    + same_domain * 0.05 * not_system
                    + sim_floor * not_system * not_both_generic
                    + pk_match * 0.10 * not_system * not_both_generic
                    + data_overlap_sig * data_overlap_w,
                    4,
                ),
            )
            # Persist the signals the corroboration drop in run() needs, so it
            # doesn't recompute the table-name / generic logic.
            .withColumn("_table_name_match", table_name_match)
            .withColumn("_both_generic", both_generic)
        )

    # ------------------------------------------------------------------
    # Step 4: AI judgment
    # ------------------------------------------------------------------
    def ai_judge(self, candidates: DataFrame) -> DataFrame:
        """Use AI_QUERY to judge FK likelihood, parsing JSON string response."""
        from pyspark.sql.types import (
            StructType,
            StructField,
            BooleanType,
            DoubleType,
            StringType,
        )

        candidates.createOrReplaceTempView("fk_scored")
        col_kb = self.config.fq(self.config.column_kb_table)
        tbl_kb = self.config.fq("table_knowledge_base")
        model = _FK_MODEL

        sql = f"""
        WITH kb_dedup AS (
            SELECT column_id, comment,
                   ROW_NUMBER() OVER (PARTITION BY column_id ORDER BY column_id) AS _kb_rn
            FROM {col_kb}
        ),
        kb AS (
            SELECT column_id, comment FROM kb_dedup WHERE _kb_rn = 1
        ),
        tkb_dedup AS (
            SELECT table_name, comment,
                   ROW_NUMBER() OVER (PARTITION BY table_name ORDER BY table_name) AS _tkb_rn
            FROM {tbl_kb}
        ),
        tkb AS (
            SELECT table_name, comment FROM tkb_dedup WHERE _tkb_rn = 1
        )
        SELECT s.*,
            kb_a.comment AS comment_a, kb_b.comment AS comment_b,
            AI_QUERY(
                '{model}',
                CONCAT(
                    'Assess whether these two columns likely form a foreign key relationship. ',
                    'Also determine which column is the foreign key (child) that references the other (parent/primary key). ',
                    'Table A: ', s.table_a,
                    CASE WHEN tkb_a.comment IS NOT NULL THEN CONCAT(' — ', tkb_a.comment) ELSE '' END, '. ',
                    'Table B: ', s.table_b,
                    CASE WHEN tkb_b.comment IS NOT NULL THEN CONCAT(' — ', tkb_b.comment) ELSE '' END, '. ',
                    'Column A: ', s.col_a, ' (type: ', COALESCE(s.dtype_a, 'unknown'), ')',
                    CASE WHEN kb_a.comment IS NOT NULL THEN CONCAT(' — description: ', kb_a.comment) ELSE '' END, '. ',
                    'Column B: ', s.col_b, ' (type: ', COALESCE(s.dtype_b, 'unknown'), ')',
                    CASE WHEN kb_b.comment IS NOT NULL THEN CONCAT(' — description: ', kb_b.comment) ELSE '' END, '. ',
                    'Embedding similarity: ', CAST(s.col_similarity AS STRING), '. ',
                    'Table similarity: ', CAST(s.table_similarity AS STRING), '. ',
                    CASE WHEN s.entity_type_a IS NOT NULL THEN CONCAT('Table A entity type: ', s.entity_type_a, '. ') ELSE '' END,
                    CASE WHEN s.entity_type_b IS NOT NULL THEN CONCAT('Table B entity type: ', s.entity_type_b, '. ') ELSE '' END,
                    CASE WHEN s._card_ratio_a IS NOT NULL THEN CONCAT('Column A uniqueness ratio: ', CAST(s._card_ratio_a AS STRING), '. ') ELSE '' END,
                    CASE WHEN s._card_ratio_b IS NOT NULL THEN CONCAT('Column B uniqueness ratio: ', CAST(s._card_ratio_b AS STRING), '. ') ELSE '' END,
                    'Rule-based score: ', CAST(s.rule_score AS STRING), '. ',
                    'Respond ONLY with a JSON object: ',
                    '{{"is_fk": true/false, "confidence": 0.0-1.0, "fk_column": "a" or "b", "reasoning": "..."}}. ',
                    'confidence = probability this IS a foreign key (0.0 = definitely not, 1.0 = definitely yes). ',
                    'fk_column should be "a" if Column A is the foreign key referencing Column B, or "b" if Column B is the foreign key referencing Column A.'
                )
            ) AS ai_raw
        FROM fk_scored s
        LEFT JOIN kb kb_a ON s.col_a = kb_a.column_id
        LEFT JOIN kb kb_b ON s.col_b = kb_b.column_id
        LEFT JOIN tkb tkb_a ON s.table_a = tkb_a.table_name
        LEFT JOIN tkb tkb_b ON s.table_b = tkb_b.table_name
        WHERE s.rule_score >= {self.config.rule_score_min_for_ai}
        """
        schema = StructType(
            [
                StructField("is_fk", BooleanType()),
                StructField("confidence", DoubleType()),
                StructField("fk_column", StringType()),
                StructField("reasoning", StringType()),
            ]
        )
        df = self.spark.sql(sql)
        # Strip markdown code fences that cheaper models may wrap JSON in
        cleaned = df.withColumn(
            "ai_raw",
            F.regexp_replace(F.col("ai_raw"), r"^```(?:json)?\s*|\s*```$", ""),
        )
        parsed = cleaned.withColumn("ai_parsed", F.from_json(F.col("ai_raw"), schema))
        # Unparseable judge output (e.g. a number written as "0. nine") or a missing is_fk /
        # confidence means the pair was NOT judged. Treat it like a budget-overflow pair
        # (keep it only when rule_score clears the confidence threshold) instead of as a
        # confident "not an FK".
        unparsed = (F.col("ai_parsed").isNull() | F.col("ai_parsed.is_fk").isNull()
                    | F.col("ai_parsed.confidence").isNull())
        thresh = F.lit(self.config.confidence_threshold)
        heur_fk = F.col("rule_score") >= thresh
        is_fk = F.when(unparsed, heur_fk).otherwise(F.col("ai_parsed.is_fk"))
        raw_conf = F.greatest(F.lit(0.0), F.least(F.lit(1.0),
            F.coalesce(F.col("ai_parsed.confidence"), F.lit(0.0))))
        return (
            parsed
            .withColumn("ai_is_fk", is_fk)
            .withColumn(
                "ai_confidence",
                F.when(unparsed, F.when(heur_fk, F.col("rule_score")).otherwise(F.lit(0.0)))
                .when(F.col("ai_is_fk"), raw_conf).otherwise(F.lit(0.0)),
            )
            .withColumn(
                "ai_reasoning",
                F.when(unparsed, F.concat(F.lit("unparseable_ai_response_heuristic: "),
                                          F.substring(F.col("ai_raw"), 1, 500)))
                .otherwise(F.coalesce(F.col("ai_parsed.reasoning"), F.col("ai_raw"))),
            )
            .withColumn("ai_fk_side", F.lower(F.col("ai_parsed.fk_column")))
            .drop("ai_raw", "ai_parsed", "comment_a", "comment_b")
        )

    # ------------------------------------------------------------------
    # Step 4b: Join validation -- sample rows and test actual joinability
    # ------------------------------------------------------------------
    def join_validate(self, judged: DataFrame) -> DataFrame:
        """Batch join validation using UNION ALL to minimize round-trips."""
        rows = (
            judged.filter(F.col("ai_confidence") > 0)
            .select("col_a", "col_b", "table_a", "table_b")  # one stats row per PAIR
            .distinct()
            .collect()
        )

        # Pre-create all needed table sample views (batched per table for federation)
        pairs = []
        for row in rows:
            pairs.append((row.table_a, row.col_a.split(".")[-1]))
            pairs.append((row.table_b, row.col_b.split(".")[-1]))
        self._batch_ensure_table_samples(pairs)

        fragments = []
        for row in rows:
            va = self._table_samples.get((row.table_a, row.col_a.split(".")[-1]))
            vb = self._table_samples.get((row.table_b, row.col_b.split(".")[-1]))
            if not va or not vb:
                continue
            ca, cb = row.col_a.replace("'", "''"), row.col_b.replace("'", "''")
            # Pre-aggregate per-value counts on each side, then join on distinct
            # values. SUM(ga.c * gb.c) over matching values equals the raw
            # INNER JOIN row count exactly, but cannot fan out: the join is
            # distinct x distinct (<= min(distinct_a, distinct_b) rows), so a
            # low-cardinality key produces a tiny join instead of a billion-row
            # cross product that fails the cluster.
            fragments.append(
                f"SELECT '{ca}' AS ca, '{cb}' AS cb, "
                f"(SELECT COUNT(*) FROM {va}) AS a_count, "
                f"(SELECT COUNT(*) FROM {vb}) AS b_count, "
                f"(SELECT COALESCE(SUM(ga.c * gb.c), 0) FROM "
                f"(SELECT val, COUNT(*) c FROM {va} GROUP BY val) ga "
                f"INNER JOIN (SELECT val, COUNT(*) c FROM {vb} GROUP BY val) gb "
                f"ON ga.val = gb.val) AS joined"
            )

        if not fragments:
            # Only a genuine federation failure: we HAD candidate pairs to
            # validate (rows) but couldn't build any sample views for them.
            # Zero candidate pairs (rows empty) is NOT an error -- there is simply
            # nothing to join-validate (e.g. a schema with no cross-table key
            # overlap), so fall through to the graceful zero-join result like the
            # non-federation path. (Previously this raised whenever fragments was
            # empty, killing the task on an empty candidate set.)
            if rows and self.config.federation_mode:
                raise RuntimeError(
                    "join_validate: no federation sample views for "
                    f"{len(rows)} candidate pair(s)"
                )
            return judged.withColumn("join_rate", F.lit(0.0)).withColumn(
                "join_matched", F.lit(0)
            )

        BATCH = 200
        all_join_rows = []
        for i in range(0, len(fragments), BATCH):
            sql = " UNION ALL ".join(fragments[i : i + BATCH])
            all_join_rows.extend(self.spark.sql(sql).collect())

        join_stats = []
        for r in all_join_rows:
            max_count = max(r.a_count, r.b_count) or 1
            min_count = min(r.a_count, r.b_count) or 1
            if r.joined > max_count * 2:
                rate = 0.0
            else:
                rate = r.joined / min_count
            join_stats.append(
                (r.ca, r.cb, rate, r.a_count, r.b_count, r.joined)
            )

        stats_df = self.spark.createDataFrame(
            join_stats,
            ["_col_a", "_col_b", "join_rate", "sample_a_count", "sample_b_count", "join_matched"],
        )

        result = judged.join(
            stats_df,
            (judged.col_a == stats_df._col_a) & (judged.col_b == stats_df._col_b),
            "left",
        ).drop("_col_a", "_col_b")

        trusted = F.lit(False)
        if "skip_ai" in result.columns:
            trusted = trusted | (F.col("skip_ai") == True)
        if "source_rank" in result.columns:
            trusted = trusted | (F.col("source_rank") == F.lit(SR_DECLARED))

        result = (
            result
            .withColumn("join_rate",
                F.least(F.lit(1.0), F.greatest(F.lit(0.0),
                    F.coalesce(F.col("join_rate"), F.lit(0.0)))))
            .withColumn("join_matched", F.coalesce(F.col("join_matched"), F.lit(0)))
            .withColumn(
                "ai_confidence",
                F.when(
                    trusted,
                    F.col("ai_confidence"),
                ).otherwise(
                    F.round(F.col("ai_confidence") * (0.6 + 0.4 * F.col("join_rate")), 4),
                ),
            )
        )
        return result

    # ------------------------------------------------------------------
    # Step 4c: Enforce FK/PK direction (src=FK child, dst=PK parent)
    # ------------------------------------------------------------------
    @staticmethod
    def _enforce_direction(df: DataFrame) -> DataFrame:
        """Swap col_a/col_b so col_a is always the FK (child) side.

        Uses AI judgment (ai_fk_side) as primary signal. Falls back to
        cardinality ratios, then naming convention (column whose short name
        contains the OTHER table's stem is the FK child).
        """
        has_ai = "ai_fk_side" in df.columns
        has_card = "_card_ratio_a" in df.columns and "_card_ratio_b" in df.columns

        if not has_ai and not has_card:
            return df

        # Name-convention fallback: patient_id on encounters -> FK child
        # Use SQL-level rlike() which supports Column patterns
        _a_refs_b = F.expr(
            "rlike(lower(element_at(split(col_a, '\\\\.'), -1)), "
            "concat('(^|_)', regexp_replace(lower(element_at(split(table_b, '\\\\.'), -1)), 's$', ''), '(_|$)'))"
        )
        _b_refs_a = F.expr(
            "rlike(lower(element_at(split(col_b, '\\\\.'), -1)), "
            "concat('(^|_)', regexp_replace(lower(element_at(split(table_a, '\\\\.'), -1)), 's$', ''), '(_|$)'))"
        )
        name_swap = F.when(_b_refs_a & ~_a_refs_b, F.lit(True)).when(
            _a_refs_b & ~_b_refs_a, F.lit(False)
        )

        card_swap = None
        if has_card:
            card_swap = F.col("_card_ratio_b") < F.col("_card_ratio_a")

        # should_swap = True means col_b is the FK, so we need to swap a<->b
        if has_ai and has_card:
            should_swap = F.when(
                F.col("ai_fk_side") == F.lit("b"), F.lit(True)
            ).when(
                F.col("ai_fk_side") == F.lit("a"), F.lit(False)
            ).otherwise(
                F.coalesce(card_swap, name_swap, F.lit(False))
            )
        elif has_ai:
            should_swap = F.when(
                F.col("ai_fk_side") == F.lit("b"), F.lit(True)
            ).when(
                F.col("ai_fk_side") == F.lit("a"), F.lit(False)
            ).otherwise(
                F.coalesce(name_swap, F.lit(False))
            )
        else:
            should_swap = F.coalesce(card_swap, name_swap, F.lit(False))

        swap_pairs = [
            ("col_a", "col_b"), ("table_a", "table_b"),
            ("dtype_a", "dtype_b"),
        ]
        optional_pairs = [
            ("entity_type_a", "entity_type_b"),
            ("_card_ratio_a", "_card_ratio_b"),
        ]
        # Write to temp columns first, then rename. F.col() is a lazy
        # reference by name, so chaining .withColumn("col_a", ...).withColumn(
        # "col_b", F.col("col_a")) would read the ALREADY-MODIFIED col_a,
        # corrupting both sides to the same value.
        for ca, cb in swap_pairs + [p for p in optional_pairs if p[0] in df.columns]:
            orig_a, orig_b = F.col(ca), F.col(cb)
            ta, tb = f"_swap_{ca}", f"_swap_{cb}"
            df = (
                df
                .withColumn(ta, F.when(should_swap, orig_b).otherwise(orig_a))
                .withColumn(tb, F.when(should_swap, orig_a).otherwise(orig_b))
                .drop(ca, cb)
                .withColumnRenamed(ta, ca)
                .withColumnRenamed(tb, cb)
            )

        return df

    # ------------------------------------------------------------------
    # Step 5: Write predictions
    # ------------------------------------------------------------------
    def _measure_composite_pk_uniqueness(self) -> int:
        """Set pk_uniqueness on composite-key rows from the key COMBINATION.

        pk_uniqueness is computed per single column (GREATEST of the two columns'
        cardinality ratios). For a composite key such as (guid, base_dt) that is
        the anchor column alone (guid = 0.07), so the ERD flagged a fan-out even
        though the key as a whole is unique. For each is_composite row, count the
        distinct key tuples on both tables and store GREATEST of the two ratios,
        the same semantics as the single-column value.

        Rows for the member columns on their own (e.g. base_dt -> base_dt) keep
        their single-column value: joining on base_dt alone really does fan out.
        Counts are exact on Delta and use a LIMIT sample on federated sources, as
        in cardinality_analysis. Non-fatal; returns the number of rows updated.
        """
        target = self.config.fq(self.config.predictions_table)
        try:
            rows = self.spark.sql(
                f"SELECT src_table, dst_table, src_column, dst_column, join_condition "
                f"FROM {target} WHERE is_composite = TRUE"
            ).collect()
        except Exception as e:
            logger.warning("Composite pk_uniqueness measurement skipped: %s", e)
            return 0

        def _lit(v: str) -> str:
            return "'" + str(v).replace("'", "''") + "'"

        limit = _FEDERATION_SAMPLE_ROWS if self.config.federation_mode else None
        updated = 0
        for r in rows:
            pairs = composite_key_pairs(r.join_condition, r.src_column, r.dst_column)
            if not pairs:
                logger.warning(
                    "Composite FK %s -> %s: cannot parse join_condition %r; "
                    "pk_uniqueness left as is", r.src_table, r.dst_table, r.join_condition,
                )
                continue
            ratios = []
            for tbl, cols in ((r.src_table, [s for s, _ in pairs]),
                              (r.dst_table, [d for _, d in pairs])):
                try:
                    res = self.spark.sql(
                        composite_uniqueness_sql(quote_fqn(tbl), cols, limit)
                    ).collect()[0]
                    ratio = uniqueness_ratio(res.total, res.distinct_keys)
                    if ratio is not None:
                        ratios.append(ratio)
                except Exception as e:
                    logger.warning("Composite uniqueness query failed for %s %s: %s", tbl, cols, e)
            if not ratios:
                continue
            value = max(ratios)
            try:
                self.spark.sql(
                    f"UPDATE {target} SET pk_uniqueness = {value:.6f} "
                    f"WHERE src_table = {_lit(r.src_table)} AND dst_table = {_lit(r.dst_table)} "
                    f"AND src_column = {_lit(r.src_column)} AND dst_column = {_lit(r.dst_column)} "
                    f"AND is_composite = TRUE"
                )
                updated += 1
                logger.info(
                    "Composite key %s -> %s on %s: pk_uniqueness=%.4f",
                    r.src_table, r.dst_table, [s for s, _ in pairs], value,
                )
            except Exception as e:
                logger.warning("Composite pk_uniqueness update failed for %s -> %s: %s",
                               r.src_table, r.dst_table, e)
        return updated

    def write_predictions(self, df: DataFrame, sweep_stale: bool = False) -> int:
        """Write FK predictions to output table via MERGE (preserves existing predictions).

        When *sweep_stale* is true on a non-incremental run, additionally purges
        auto-generated predictions on the in-scope tables that this run did NOT
        re-emit (see ``_sweep_stale_predictions``).
        """
        target = self.config.fq(self.config.predictions_table)

        try:
            self.spark.sql(f"""
                INSERT OVERWRITE {target}
                SELECT
                    src_column, dst_column, src_table, dst_table,
                    col_similarity, table_similarity, rule_score,
                    LEAST(1.0, GREATEST(0.0, ai_confidence)) as ai_confidence,
                    ai_reasoning, join_rate, join_matched, pk_uniqueness, ri_score,
                    LEAST(1.0, GREATEST(0.0, final_confidence)) as final_confidence,
                    created_at, updated_at, is_fk, review_updated_at,
                    relationship_kind, is_composite, join_condition
                FROM (
                    SELECT *, ROW_NUMBER() OVER (
                        PARTITION BY src_column, dst_column
                        ORDER BY updated_at DESC, final_confidence DESC
                    ) as _rn
                    FROM {target}
                ) WHERE _rn = 1
                  AND src_column != dst_column
                  -- Drop spurious self-JOINS (a table crossed with itself), but
                  -- KEEP declared self-referential FKs (e.g. employee.manager_id ->
                  -- employee.id). Declared candidates carry a 'declared%' reasoning
                  -- and are legitimately self-table; wiping them here would delete a
                  -- steward-asserted self-FK on any scoped rerun that omits the table.
                  AND (
                    src_table != dst_table
                    OR COALESCE(ai_reasoning, '') LIKE 'declared%'
                  )
            """)
        except AnalysisException:
            pass

        pk_uniq = F.coalesce(F.col("pk_uniqueness"), F.lit(0.5))
        ri = F.coalesce(F.col("ri_score"), F.lit(0.5))
        capped_join = F.least(F.lit(1.0), F.greatest(F.lit(0.0), F.col("join_rate")))

        # Data-probe veto (defense in depth): a high-trust skip-AI candidate
        # (declared/column-property/query) normally bypasses AI *and* is asserted
        # is_fk=true with a fixed confidence. But when the join probe actually ran
        # and found ZERO overlap (join_matched=0) AND referential integrity is
        # exactly 0, the two columns provably never join -- e.g. a column-property
        # pair linked only by a shared entity type across unrelated tables. Force
        # is_fk=false there so such pairs can't be emitted as confirmed FKs.
        # Declared FKs (steward-asserted) are exempt: they may reference data not
        # present in the sample. Absent probes leave ri coalesced to 0.5, so the
        # veto only fires on a genuine 0.0 from a probe that ran.
        is_fk_col = F.col("ai_is_fk")
        # `never_joins`: the join probe ACTUALLY RAN and found zero overlap
        # (join_matched=0) with referential integrity exactly 0. Absent probes
        # coalesce ri to 0.5, so this fires only on a genuine 0.0 from a probe that
        # ran -- never on a skipped/federation/large-table probe. Declared FKs exempt.
        never_joins = F.lit(False)
        if "join_matched" in df.columns:
            never_joins = (
                (F.coalesce(F.col("join_matched"), F.lit(0)) == F.lit(0))
                & (F.coalesce(F.col("ri_score"), F.lit(0.5)) == F.lit(0.0))
            )
            if "source_rank" in df.columns:
                never_joins = never_joins & (F.col("source_rank") != F.lit(SR_DECLARED))
            is_fk_col = F.when(never_joins, F.lit(False)).otherwise(F.col("ai_is_fk"))

        # Mirror veto (generator-agnostic, defense in depth): a FK is many-to-one, so the
        # CHILD side is NON-unique. When BOTH columns are near-unique the relationship is
        # 1:1 -- almost always a table mirror / staging copy (dim_customer vs
        # dim_customer_staging) sharing a unique column with 100% overlap, NOT a FK. Such a
        # pair joins perfectly (join_rate=1, ri=1) so no other guard catches it; only the
        # cardinality symmetry distinguishes it. The value-overlap generator already vetoes
        # this at candidate time, but the SAME false pair also arrives via embedding
        # similarity (equal column names + identical values), so the veto must also run
        # here. Gated to low-trust heuristic sources (embedding / name / value-overlap):
        # a genuine 1:1 FK should be asserted by a declared constraint, ontology, or
        # column-property (higher-trust), which stay exempt. Requires both card ratios
        # present and >= threshold.
        mirror_pair = F.lit(False)
        _mirror_cols_present = (
            "_card_ratio_a" in df.columns and "_card_ratio_b" in df.columns
            and "source_rank" in df.columns
        )
        if _mirror_cols_present:
            m_thresh = F.lit(self.config.fk_mirror_uniqueness_threshold)
            low_trust = F.col("source_rank").isin(SR_NAME, SR_EMBEDDING, SR_DATA_OVERLAP)
            mirror_pair = (
                low_trust
                & (F.coalesce(F.col("_card_ratio_a"), F.lit(0.0)) >= m_thresh)
                & (F.coalesce(F.col("_card_ratio_b"), F.lit(0.0)) >= m_thresh)
            )
            is_fk_col = F.when(mirror_pair, F.lit(False)).otherwise(is_fk_col)

        pair_ok = (F.col("table_a") != F.col("table_b")) & (F.col("col_a") != F.col("col_b"))
        if "source_rank" in df.columns:
            pair_ok = pair_ok | (F.col("source_rank") == F.lit(SR_DECLARED))
        df = df.filter(pair_ok)

        out = df.select(
            F.col("col_a").alias("src_column"),
            F.col("col_b").alias("dst_column"),
            F.col("table_a").alias("src_table"),
            F.col("table_b").alias("dst_table"),
            "col_similarity",
            "table_similarity",
            "rule_score",
            F.greatest(F.lit(0.0), F.least(F.lit(1.0), F.col("ai_confidence"))).alias("ai_confidence"),
            "ai_reasoning",
            F.least(F.lit(1.0), F.greatest(F.lit(0.0), F.col("join_rate"))).alias("join_rate"),
            F.col("join_matched").cast("long").alias("join_matched"),
            pk_uniq.alias("pk_uniqueness"),
            ri.alias("ri_score"),
            # FK-11: a provably-disjoint pair (probe ran, join_matched=0 AND ri=0)
            # is not just demoted to is_fk=false -- its final_confidence is collapsed
            # by 0.25x so it drops well below the display/review threshold instead of
            # lingering at ~0.6 (name+dtype match alone). Gated on the SAME never_joins
            # signal as the is_fk veto, so it can only fire when the probe actually ran.
            F.greatest(F.lit(0.0), F.least(F.lit(1.0),
                (F.col("col_similarity") * 0.15
                 + F.col("rule_score") * 0.15
                 + F.col("ai_confidence") * 0.25
                 + capped_join * 0.15
                 + pk_uniq * 0.15
                 + ri * 0.15)
                * F.when(never_joins | mirror_pair, F.lit(0.25)).otherwise(F.lit(1.0))
            )).alias("final_confidence"),
            F.current_timestamp().alias("created_at"),
            F.current_timestamp().alias("updated_at"),
            is_fk_col.alias("is_fk"),
            *([F.col("source_rank").alias("_source_rank")] if "source_rank" in df.columns else []),
        ).filter(F.col("ai_confidence") >= self.config.confidence_threshold)

        w = Window.partitionBy("src_column", "dst_column").orderBy(F.col("final_confidence").desc())
        out = out.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")

        # One-FK-per-child-column resolution. A single fully-qualified child column
        # (src_column, always the FK side after _enforce_direction) cannot be a
        # referential FK to more than one parent table -- that is a polymorphic
        # reference, not expressible as a SQL FK, and a common source of bad joins
        # downstream: two entity types that share a parent-table classification (e.g.
        # both 'Organization') in the same schema make the column-property generator
        # cross an object_property column against EVERY primary table of its linked
        # type, and the skip-AI path stamps them all is_fk=true. The extra targets
        # survive the never-joins veto because small integer id domains coincidentally
        # overlap (join_matched>0) or a fan-out target's key is non-unique. Keep only
        # the highest-final_confidence target as is_fk=true; demote the rest to
        # is_fk=false so graph_edges / metric views / Genie / DDL (all filter is_fk)
        # never see the spurious join. The rows are retained (not dropped), so the ERD
        # recommender and review UI -- which read on confidence, not is_fk -- still
        # surface them for optional steward confirmation. Declared (steward-asserted)
        # FKs are exempt; only fires when a child column has >1 surviving is_fk target.
        is_declared = F.lit(False)
        if "_source_rank" in out.columns:
            is_declared = F.coalesce(F.col("_source_rank"), F.lit(-1)) == F.lit(SR_DECLARED)
        resolvable = (F.col("is_fk") == True) & (~is_declared)  # noqa: E712
        # Rank surviving is_fk targets per child column: an is_fk=true row wins over a
        # false one, a declared FK wins over a prediction, then higher confidence, then
        # a stable dst_column tiebreak. Only a resolvable (non-declared, is_fk=true) row
        # that is NOT the winner (_fk_rank > 1) is demoted -- so a lone target, a
        # declared FK, and already-false rows are all untouched.
        wc = Window.partitionBy("src_column").orderBy(
            F.when(F.col("is_fk") == True, F.lit(0)).otherwise(F.lit(1)).asc(),  # noqa: E712
            F.when(is_declared, F.lit(0)).otherwise(F.lit(1)).asc(),
            F.col("final_confidence").desc(),
            F.col("dst_column").asc(),
        )
        out = out.withColumn("_fk_rank", F.row_number().over(wc))
        out = out.withColumn("_demoted", resolvable & (F.col("_fk_rank") > 1))
        # Halve a demoted row's confidence as well. Many readers (vector index,
        # ontology, UC pages, app counts) filter on final_confidence >= 0.5 and
        # ignore is_fk, so a demoted row that kept 0.8-0.9 still surfaced as an FK.
        # Halving keeps the ranking and always lands below 0.5.
        out = out.withColumn(
            "is_fk", F.when(F.col("_demoted"), F.lit(False)).otherwise(F.col("is_fk"))
        ).withColumn(
            "final_confidence",
            F.when(F.col("_demoted"), F.col("final_confidence") * F.lit(0.5))
            .otherwise(F.col("final_confidence")),
        ).drop("_fk_rank", "_demoted")
        if "_source_rank" in out.columns:
            out = out.drop("_source_rank")

        count = out.count()
        if count == 0:
            logger.info("No predictions to write")
            return 0

        logger.info("Writing %d FK predictions to %s", count, target)
        staging_view = "_fk_predictions_staging"
        out.createOrReplaceTempView(staging_view)
        # DELETE: Removes rows already in fk_predictions whose (src_column, dst_column) is the reverse
        # of a pairing we are about to write from `_fk_predictions_staging` (staging row (A,B) vs existing (B,A)).
        # WHY: Older runs could persist the FK in the opposite direction before direction rules were enforced;
        # merging on (src_column, dst_column) alone would otherwise leave contradictory duplicate edges.
        # TRADEOFFS: SQL DELETE EXISTS is concise and leverages the metastore/table scan; correlated subquery
        # cost depends on staging size vs full table scan. Alternatives include MERGE USING with OR match keys
        # or versioning the schema with a canonical direction flag—those add complexity or migrations.
        try:
            self.spark.sql(f"""
                DELETE FROM {target} WHERE EXISTS (
                    SELECT 1 FROM {staging_view} s
                    WHERE s.src_column = {target}.dst_column
                      AND s.dst_column = {target}.src_column
                ) AND {target}.review_updated_at IS NULL
            """)
        except Exception:
            pass
        # MERGE: Upserts the cumulative FK predictions Delta table keyed on (src_column, dst_column).
        # Rows with review_updated_at newer than staged updated_at are skipped (steward-reviewed).
        # Re-running FK prediction produces fresh updated_at that naturally overrides stale reviews.
        insert_cols = (
            "src_column, dst_column, src_table, dst_table, "
            "col_similarity, table_similarity, rule_score, ai_confidence, "
            "ai_reasoning, join_rate, join_matched, pk_uniqueness, ri_score, "
            "final_confidence, created_at, updated_at, is_fk"
        )
        insert_vals = ", ".join(f"s.{c.strip()}" for c in insert_cols.split(","))
        self.spark.sql(f"""
            MERGE INTO {target} AS t
            USING {staging_view} AS s
            ON t.src_column = s.src_column AND t.dst_column = s.dst_column
            WHEN MATCHED AND t.review_updated_at IS NULL THEN UPDATE SET
                src_table = s.src_table, dst_table = s.dst_table,
                col_similarity = s.col_similarity, table_similarity = s.table_similarity,
                rule_score = s.rule_score, ai_confidence = s.ai_confidence,
                ai_reasoning = s.ai_reasoning, join_rate = s.join_rate,
                join_matched = s.join_matched, pk_uniqueness = s.pk_uniqueness,
                ri_score = s.ri_score, final_confidence = s.final_confidence,
                updated_at = s.updated_at, is_fk = s.is_fk
            WHEN NOT MATCHED THEN INSERT ({insert_cols})
                VALUES ({insert_vals})
        """)
        logger.info("Merged %d FK predictions", count)

        self._sweep_stale_predictions(target, staging_view, sweep_stale)
        return count

    def _sweep_stale_predictions(
        self, target: str, staging_view: str, sweep_stale: bool
    ) -> None:
        """Retract auto-generated predictions this run no longer produces.

        The predictions table is cumulative (MERGE upserts, never retracts), so a
        pair that USED TO score is_fk=true but is no longer generated -- e.g. a
        1:1 table mirror now suppressed at candidate time -- lingers forever with
        a stale is_fk=true. This mirrors the ontology `sweep_stale_entities`
        contract exactly and is gated identically:

          - **sweep_stale AND NOT incremental** -- a purge is destructive, so it is
            never done on a plain (upsert-only) or incremental run. A non-incremental
            run reprocesses every in-scope pair, so "not in staging" reliably means
            "no longer produced" (an incremental run may legitimately skip pairs).
          - **table-scoped** -- only rows whose src OR dst table is in this run's
            `table_names` scope are eligible; other tables' predictions are never
            touched. Empty scope = whole schema (full replacement).
          - **steward-preserving** -- `review_updated_at IS NOT NULL` rows (a human
            approved/edited the prediction) are always kept. Only auto-generated
            predictions are retractable, consistent with the accelerator's
            human-in-the-loop contract.
        """
        if not sweep_stale or self.config.incremental:
            return
        from dbxmetagen.table_filter import table_filter_sql

        scope_src = table_filter_sql(self.config.table_names, "src_table")
        scope_dst = table_filter_sql(self.config.table_names, "dst_table")
        # table_filter_sql returns "AND (...)"; strip the leading AND and OR the
        # two sides so a pair is in scope when EITHER endpoint matches. Empty
        # scope -> both blank -> no scope predicate -> whole-schema replacement.
        scope_clause = ""
        if scope_src and scope_dst:
            scope_clause = (
                f" AND (({scope_src[4:]}) OR ({scope_dst[4:]}))"
            )
        try:
            self.spark.sql(f"""
                DELETE FROM {target} AS t
                WHERE t.review_updated_at IS NULL
                  AND NOT EXISTS (
                    SELECT 1 FROM {staging_view} s
                    WHERE s.src_column = t.src_column
                      AND s.dst_column = t.dst_column
                  )
                  {scope_clause}
            """)
            logger.info(
                "FK sweep: retracted stale auto-generated predictions not re-emitted "
                "this run (scope=%s)",
                self.config.table_names or "ALL",
            )
        except AnalysisException as e:
            logger.debug("FK stale-prediction sweep skipped: %s", e)

    # ------------------------------------------------------------------
    # Step 6: Graph edges
    # ------------------------------------------------------------------
    def write_graph_edges(self, sweep_stale: bool = False) -> int:
        """Merge predicted_fk edges into graph_edges.

        Reads from the authoritative fk_predictions table (cumulative via MERGE)
        so that edges reflect all accumulated predictions, not just the current batch.
        """
        edges_table = self.config.fq(self.config.edges_table)
        # UPDATE: Patches existing `graph_edges` rows for this module's relationship type when
        # source_system, edge_id, or edge_type are NULL—sets source_system='fk_predictions',
        # edge_id=CONCAT_WS('::', src, dst, relationship), and edge_type to predicted_fk.
        # WHY: `graph_edges` is shared by four writers; older FK rows may predate the merge contract;
        # backfilling keeps merge_edges keys and sweeps consistent with knowledge_graph/ontology/embedding edges.
        # TRADEOFFS: One broad UPDATE is simple and idempotent; it scans rows matching relationship + NULLs.
        # Alternatives: backfill migration job or view-only compatibility—both defer correctness or complicate readers.
        try:
            self.spark.sql(
                f"UPDATE {edges_table} "
                f"SET source_system = 'fk_predictions', "
                f"    edge_id = CONCAT_WS('::', src, dst, relationship), "
                f"    edge_type = '{self.RELATIONSHIP_TYPE}' "
                f"WHERE relationship = '{self.RELATIONSHIP_TYPE}' "
                f"  AND (source_system IS NULL OR edge_id IS NULL OR edge_type IS NULL)"
            )
        except Exception as e:
            logger.debug("FK edge backfill skipped (table may not exist): %s", e)

        preds_table = self.config.fq(self.config.predictions_table)
        high_conf = self.spark.table(preds_table).filter(
            (F.col("ai_confidence") >= self.config.confidence_threshold)
            & (F.col("is_fk") == True)
            & _not_join_key()
        )
        w = Window.partitionBy("src_column", "dst_column").orderBy(F.col("ai_confidence").desc())
        high_conf = high_conf.withColumn("_rn", F.row_number().over(w)) \
            .filter(F.col("_rn") == 1).drop("_rn")
        # Predictions row timestamps (especially updated_at via MERGE), not a fresh
        # current_timestamp() for every edge write — keeps graph_edges aligned with fk_predictions.
        edges = high_conf.select(
            F.col("src_column").alias("src"),
            F.col("dst_column").alias("dst"),
            F.lit(self.RELATIONSHIP_TYPE).alias("relationship"),
            F.col("ai_confidence").alias("weight"),
            F.concat_ws("::", F.col("src_column"), F.col("dst_column"), F.lit(self.RELATIONSHIP_TYPE)).alias("edge_id"),
            F.lit(self.RELATIONSHIP_TYPE).alias("edge_type"),
            F.lit("fk_predictions").alias("source_system"),
            F.coalesce(F.col("created_at"), F.current_timestamp()).alias("created_at"),
            F.col("updated_at"),
        )
        from dbxmetagen.knowledge_graph import merge_edges
        count = merge_edges(self.spark, edges_table, edges, source_system="fk_predictions", sweep_stale=sweep_stale)
        logger.info("Merged %d predicted_fk edges", count)
        return count

    # ------------------------------------------------------------------
    # Step 7: DDL generation
    # ------------------------------------------------------------------
    def generate_ddl(self) -> DataFrame:
        """Generate ALTER TABLE ADD CONSTRAINT FK statements.

        Reads from the authoritative fk_predictions table (cumulative via MERGE)
        so that DDL reflects all accumulated predictions, not just the current batch.
        """
        preds_table = self.config.fq(self.config.predictions_table)
        high_conf = self.spark.table(preds_table).filter(
            (F.col("ai_confidence") >= self.config.confidence_threshold)
            & (F.col("is_fk") == True)
            & _not_join_key()
        )
        ddl = high_conf.withColumn(
            "ddl_statement",
            F.concat(
                F.lit("ALTER TABLE "),
                F.col("src_table"),
                F.lit(" ADD CONSTRAINT fk_"),
                F.regexp_replace(F.col("src_column"), "[^a-zA-Z0-9]", "_"),
                F.lit("_"),
                F.regexp_replace(F.col("dst_column"), "[^a-zA-Z0-9]", "_"),
                F.lit(" FOREIGN KEY (`"),
                F.element_at(F.split(F.col("src_column"), "\\."), -1),
                F.lit("`) REFERENCES "),
                F.col("dst_table"),
                F.lit(" (`"),
                F.element_at(F.split(F.col("dst_column"), "\\."), -1),
                F.lit("`);"),
            ),
        )
        target = self.config.fq("fk_ddl_statements")
        ddl_out = ddl.select(
            "src_column", "dst_column", "ddl_statement",
            F.col("ai_confidence").alias("confidence"),
            F.current_timestamp().alias("created_at"),
        )
        # WRITE: Overwrites Delta table `fk_ddl_statements` (fully qualified via config) with rows from
        # high-confidence predictions: src_column, dst_column, ddl_statement, confidence, created_at.
        # No dedup is applied here; uniqueness relies on the upstream MERGE into fk_predictions.
        # WHY: Materialized ALTER TABLE ADD CONSTRAINT statements are easy to audit, diff, and optionally apply;
        # regenerating from the merged predictions table keeps DDL in sync with the cumulative truth, not one batch.
        # TRADEOFFS: Overwrite is O(result) and drops prior rows (acceptable because source of truth is
        # fk_predictions). Alternatives: MERGE on (src_column, dst_column) (more code, same outcome) or append+dedup
        # (requires compaction); overwrite is simplest for a derived artifact.
        ddl_out.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
            target
        )
        return ddl_out

    def apply_ddl(self, ddl_df: DataFrame) -> int:
        """Execute the generated DDL statements."""
        total = ddl_df.count()
        applied = 0
        for row in ddl_df.select("ddl_statement").toLocalIterator():
            try:
                self.spark.sql(row.ddl_statement)
                applied += 1
            except Exception as e:
                logger.warning("Failed to apply DDL: %s -- %s", row.ddl_statement, e)
        logger.info("Applied %d/%d FK constraints", applied, total)
        return applied

    # ------------------------------------------------------------------
    # Run
    # ------------------------------------------------------------------
    def _ensure_output_tables(self) -> None:
        """Create output tables if they don't exist yet."""
        preds = self.config.fq(self.config.predictions_table)
        self.spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {preds} (
                src_column STRING, dst_column STRING,
                src_table STRING, dst_table STRING,
                col_similarity DOUBLE, table_similarity DOUBLE,
                rule_score DOUBLE, ai_confidence DOUBLE, ai_reasoning STRING,
                join_rate DOUBLE, join_matched BIGINT,
                pk_uniqueness DOUBLE, ri_score DOUBLE,
                final_confidence DOUBLE, created_at TIMESTAMP,
                updated_at TIMESTAMP, is_fk BOOLEAN, review_updated_at TIMESTAMP,
                relationship_kind STRING, is_composite BOOLEAN, join_condition STRING
            ) COMMENT 'Predicted foreign key relationships'
        """)
        # NULL relationship_kind is treated as a true FK for backward compat: existing
        # rows keep emitting ADD CONSTRAINT exactly as before. Only rows explicitly
        # tagged 'join_key' (e.g. an ERD-confirmed join that is not a referential FK)
        # are excluded from DDL. is_composite/join_condition are populated in Phase 3.
        for col_def in ["updated_at TIMESTAMP", "is_fk BOOLEAN", "review_updated_at TIMESTAMP",
                        "relationship_kind STRING", "is_composite BOOLEAN", "join_condition STRING"]:
            try:
                self.spark.sql(f"ALTER TABLE {preds} ADD COLUMNS ({col_def})")
                logger.info("Added column %s to %s", col_def, preds)
            except Exception as e:
                if "FIELDS_ALREADY_EXISTS" not in str(e) and "already exists" not in str(e).lower():
                    raise
        try:
            self.spark.sql(f"ALTER TABLE {preds} ALTER COLUMN join_matched TYPE BIGINT")
        except Exception:
            pass

        # Idempotent cleanup: remove bad rows every run.
        cleanup_rules = [
            ("self-referential", "src_table = dst_table OR src_column = dst_column"),
            ("stale legacy (is_fk NULL)", "is_fk IS NULL AND ai_confidence >= 1.0"),
        ]
        try:
            for label, where in cleanup_rules:
                n = self.spark.sql(f"SELECT COUNT(*) AS n FROM {preds} WHERE {where}").collect()[0].n
                if n > 0:
                    # DELETE: Removes invalid or legacy FK prediction rows from `preds` matching the labeled predicate
                    # (e.g., self-links or stale rows where is_fk IS NULL with ai_confidence >= 1.0).
                    # WHY: Keeps the cumulative predictions table trustworthy before each pipeline run; bad rows skew
                    # graph merges, DDL, and confidence dashboards if left to accumulate across schema/history churn.
                    # TRADEOFFS: Pre-delete COUNT+log adds an extra scan per rule vs blind DELETE—clearer observability at
                    # small cost; soft-delete/archive columns were rejected to avoid query-time filtering everywhere.
                    self.spark.sql(f"DELETE FROM {preds} WHERE {where}")
                    logger.warning("FK cleanup: removed %d %s rows from %s", n, label, preds)
        except AnalysisException as e:
            if "TABLE_OR_VIEW_NOT_FOUND" in str(e) or "DELTA_TABLE_NOT_FOUND" in str(e):
                logger.debug("FK cleanup skipped (table empty or new): %s", e)
            else:
                logger.error("FK cleanup failed: %s", e)
                raise

        ddl = self.config.fq("fk_ddl_statements")
        self.spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {ddl} (
                src_column STRING, dst_column STRING,
                ddl_statement STRING, confidence DOUBLE,
                created_at TIMESTAMP
            ) COMMENT 'Generated FK DDL statements'
        """)

    @staticmethod
    def _short_col(fq_col) -> str:
        """`cat.sch.table.col` -> `table.col` for readable diagnostics."""
        parts = str(fq_col or "").split(".")
        return ".".join(parts[-2:])

    def _pair_rows(self, df: DataFrame, order_col: str, limit: int) -> List[Dict[str, Any]]:
        """Up to `limit` candidate pairs as plain dicts, highest `order_col` first."""
        if limit <= 0:
            return []
        wanted = ["col_a", "col_b", "rule_score", "ai_confidence", "ai_reasoning", "source_rank"]
        cols = [c for c in wanted if c in df.columns]
        rows = df.select(*cols).orderBy(F.col(order_col).desc_nulls_last()).limit(limit).collect()
        out = []
        for r in rows:
            d = r.asDict()
            item = {"pair": f"{self._short_col(d.get('col_a'))} <-> {self._short_col(d.get('col_b'))}"}
            for k in ("rule_score", "ai_confidence"):
                if d.get(k) is not None:
                    item[k] = round(float(d[k]), 3)
            if d.get("source_rank") is not None:
                item["source_rank"] = int(d["source_rank"])
            if d.get("ai_reasoning"):
                item["ai_reasoning"] = str(d["ai_reasoning"])[:200]
            out.append(item)
        return out

    _DEBUG_COLUMNS = (
        ("col_a", "string"), ("col_b", "string"), ("table_a", "string"), ("table_b", "string"),
        ("source_rank", "int"), ("entity_type_a", "string"), ("entity_type_b", "string"),
        ("entity_match", "double"), ("_data_overlap", "double"), ("col_similarity", "double"),
        ("rule_score", "double"), ("skip_ai", "boolean"), ("ai_is_fk", "boolean"),
        ("_ai_confidence_raw", "double"), ("ai_confidence", "double"), ("ai_reasoning", "string"),
        ("join_rate", "double"), ("join_matched", "long"), ("ri_score", "double"),
        ("_card_ratio_a", "double"), ("_card_ratio_b", "double"),
    )

    def _write_debug_rows(self, judged: DataFrame, below: Optional[DataFrame]) -> None:
        """Diagnostics only: overwrite `fk_prediction_debug` with every row that
        reached the AI stage (stage='judged', after join validation and direction
        enforcement, i.e. exactly what write_predictions sees) plus every row that
        fell below rule_score_min_for_ai (stage='below_floor'). One row per
        candidate ROW, not per pair, so duplicated pairs are visible as such."""
        def _shape(df: DataFrame, stage: str) -> DataFrame:
            cols = [F.lit(stage).alias("stage")]
            for name, dtype in self._DEBUG_COLUMNS:
                src = F.col(name) if name in df.columns else F.lit(None)
                cols.append(src.cast(dtype).alias(name.lstrip("_")))
            return df.select(*cols)

        try:
            out = _shape(judged, "judged")
            if below is not None:
                out = out.unionByName(_shape(below, "below_floor"))
            out = out.withColumn("run_ts", F.current_timestamp())
            target = self.config.fq("fk_prediction_debug")
            out.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
            logger.warning("Diagnostics: wrote FK debug rows to %s", target)
        except Exception as e:  # diagnostics must never fail the run
            logger.warning("Diagnostics: could not write FK debug rows: %s", e)

    def run(self, sweep_stale: bool = False) -> Dict[str, Any]:
        """Execute the full FK prediction pipeline."""
        logger.info("Starting FK prediction pipeline")
        diag = self.config.diagnostics
        stage_counts: Dict[str, int] = {}
        below_min_rule: List[Dict[str, Any]] = []
        below = None
        self._ensure_output_tables()

        if not self._compute_incremental_state():
            return {"candidates": 0, "ai_query_rows": 0, "predictions": 0, "edges": 0, "ddl_applied": 0}

        embedding_cands = self.get_candidates()
        name_cands = self.get_name_based_candidates()
        ontology_cands = self.get_ontology_relationship_candidates()
        col_prop_cands = self.get_column_property_candidates()
        declared_cands = self.get_declared_fk_candidates()
        query_cands = self.get_query_join_candidates()
        overlap_cands = self.get_value_overlap_candidates()  # PQ-1 (additive, lowest trust)

        candidates = (
            embedding_cands.unionByName(name_cands, allowMissingColumns=True)
            .unionByName(ontology_cands, allowMissingColumns=True)
            .unionByName(col_prop_cands, allowMissingColumns=True)
            .unionByName(declared_cands, allowMissingColumns=True)
            .unionByName(query_cands, allowMissingColumns=True)
            .unionByName(overlap_cands, allowMissingColumns=True)
        )

        candidates = candidates.filter(
            F.expr(f"table_a != table_b OR source_rank = {SR_DECLARED}")
        )

        # Dedup on the UNORDERED pair. Generators disagree on orientation: most emit
        # col_a <= col_b, value-overlap emits (child, parent) and declared FKs emit
        # (fk, referenced). Partitioning on the ordered (col_a, col_b) let the same
        # physical pair survive twice -- e.g. (sv.usubjid, subjects.usubjid) from
        # value-overlap beside (subjects.usubjid, sv.usubjid) from embeddings --
        # while pairs whose child sorted first collided and lost their overlap
        # evidence. The winning row keeps its own orientation (declared FKs keep
        # their real direction); _enforce_direction decides the rest later.
        candidates = candidates.withColumn(
            "_pair_lo", F.least(F.col("col_a"), F.col("col_b"))
        ).withColumn("_pair_hi", F.greatest(F.col("col_a"), F.col("col_b")))

        # Propagate max embedding similarities before source-rank dedup.
        # Name-based and other non-embedding sources hardcode col_similarity=0.0;
        # without this, the embedding signal is lost when they win the dedup.
        sim_w = Window.partitionBy("_pair_lo", "_pair_hi")
        candidates = candidates.withColumn(
            "col_similarity",
            F.coalesce(F.max("col_similarity").over(sim_w), F.lit(0.0)),
        ).withColumn(
            "table_similarity",
            F.coalesce(F.max("table_similarity").over(sim_w), F.lit(0.0)),
        )
        # Same for value-overlap evidence: the overlap generator has the lowest
        # source rank, so when embeddings also find the pair (they do for any
        # same-name columns) the dedup keeps the embedding row and the containment
        # signal was silently dropped -- exactly the name-free keys it exists for.
        if "_data_overlap" in candidates.columns:
            candidates = candidates.withColumn(
                "_data_overlap", F.max("_data_overlap").over(sim_w)
            )

        dedup_w = Window.partitionBy("_pair_lo", "_pair_hi").orderBy(
            F.col("source_rank").asc(),
            F.col("col_similarity").desc(),
            F.col("query_hit_count").desc(),
            F.col("table_a").asc(),
            F.col("table_b").asc(),
        )
        candidates = (
            candidates.withColumn("_rn", F.row_number().over(dedup_w))
            .filter(F.col("_rn") == 1)
            .drop("_rn", "_pair_lo", "_pair_hi")
        )
        candidates = candidates.fillna(
            0.0, subset=["col_similarity", "table_similarity", "query_hit_count"]
        )

        candidates = self._backfill_embedding_similarity(candidates)

        if self.config.table_names:
            from dbxmetagen.table_filter import table_names_col_filter

            tn_cond = (
                table_names_col_filter(F.col("table_a"), self.config.table_names)
                | table_names_col_filter(F.col("table_b"), self.config.table_names)
            )
            candidates = candidates.filter(tn_cond)
            logger.info("FK candidates scoped to table_names: %s", self.config.table_names)

        total_cand = candidates.count()
        stage_counts["candidates_after_dedup"] = total_cand
        if total_cand == 0:
            logger.info("No FK candidates found")
            return {"candidates": 0, "ai_query_rows": 0, "predictions": 0, "edges": 0, "ddl_applied": 0}

        try:
            candidates = self._sample_from_source(candidates)
        except Exception as e:
            logger.warning("Value sampling failed, using null samples: %s", e)
            candidates = self.sample_values(candidates)

        candidates = self.add_entity_match(candidates)
        candidates = self.add_lineage_signal(candidates)
        candidates = self.add_domain_signal(candidates)
        candidates = self.add_pk_signal(candidates)
        candidates = self.rule_score(candidates)
        if diag:
            # Each signal step joins onto the candidates; a count that grows past
            # candidates_after_dedup means a join fanned out (duplicate pairs).
            stage_counts["candidates_after_signals"] = candidates.count()

        # Global strict: a pair whose BOTH sides are generic column names
        # (id x id, status x type) must carry corroboration to survive -- a
        # high-trust source, a table-name match, or an entity match. Otherwise
        # it's pure generic-name coincidence (the federation over-matching the
        # customer hit, where real-data RI/join validation can't filter it).
        _entity_sig = F.col("entity_match") if "entity_match" in candidates.columns else F.lit(0.0)
        _has_corroboration = (
            F.col("source_rank").isin(SR_DECLARED, SR_QUERY, SR_COL_PROP, SR_ONTOLOGY)
            | (F.coalesce(F.col("_table_name_match"), F.lit(0.0)) > 0)
            | (F.coalesce(_entity_sig, F.lit(0.0)) > 0)
        )
        _drop = (F.coalesce(F.col("_both_generic"), F.lit(0.0)) > 0) & (~_has_corroboration)
        if diag:
            stage_counts["dropped_generic_name"] = candidates.filter(_drop).count()
        _before = candidates.count()
        candidates = candidates.filter(~_drop).drop("_both_generic", "_table_name_match")
        _dropped = _before - candidates.count()
        if _dropped:
            logger.info("Dropped %d uncorroborated generic-name FK candidate(s)", _dropped)

        try:
            candidates = self.cardinality_analysis(candidates)
        except Exception as e:
            logger.warning("Cardinality analysis failed, continuing: %s", e)
            candidates = (
                candidates.withColumn("pk_uniqueness", F.lit(0.5))
                .withColumn("_card_ratio_a", F.lit(0.5))
                .withColumn("_card_ratio_b", F.lit(0.5))
            )

        candidates = self._with_skip_ai_flags(candidates)
        min_rule = self.config.rule_score_min_for_ai
        max_ai = self.config.max_ai_candidates

        skip_llm = candidates.filter(F.col("skip_ai"))
        need_review = candidates.filter((~F.col("skip_ai")) & (F.col("rule_score") >= min_rule))

        ai_eligible = need_review.count()
        stage_counts["ai_eligible"] = ai_eligible
        stage_counts["ai_sent"] = min(ai_eligible, max_ai)
        stage_counts["ai_overflow_heuristic"] = max(0, ai_eligible - max_ai)
        if diag:
            stage_counts["skip_ai"] = skip_llm.count()
            below = candidates.filter((~F.col("skip_ai")) & (F.col("rule_score") < min_rule))
            stage_counts["below_min_rule_score"] = below.count()
            below_min_rule = self._pair_rows(below, "rule_score", self.config.rejected_pairs_limit)
        if self.config.dry_run:
            logger.info(
                "DRY RUN: %d candidates, %d would be sent to AI_QUERY, %d heuristic",
                total_cand,
                min(ai_eligible, max_ai),
                skip_llm.count(),
            )
            return {
                "dry_run": True,
                "candidates": total_cand,
                "ai_query_rows": min(ai_eligible, max_ai),
                "predictions": 0,
                "edges": 0,
                "ddl_applied": 0,
            }

        overflow = None
        if ai_eligible > max_ai:
            w = Window.orderBy(
                F.col("rule_score").desc(),
                F.col("col_a").asc(),
                F.col("col_b").asc(),
            )
            ranked = need_review.withColumn("_ai_rn", F.row_number().over(w))
            need_llm = ranked.filter(F.col("_ai_rn") <= max_ai).drop("_ai_rn")
            overflow = ranked.filter(F.col("_ai_rn") > max_ai).drop("_ai_rn")
            logger.info(
                "AI budget: %d eligible, %d sent to LLM, %d overflow -> heuristic",
                ai_eligible, max_ai, ai_eligible - max_ai,
            )
        else:
            need_llm = need_review

        judged_ai = self.ai_judge(need_llm)
        judged_skip = self._heuristic_ai_fill(skip_llm)
        parts = [judged_ai, judged_skip]
        if overflow is not None:
            parts.append(self._budget_overflow_fill(overflow))
        judged = parts[0]
        for p in parts[1:]:
            judged = judged.unionByName(p, allowMissingColumns=True)

        # Materialize once to avoid re-executing AI_QUERY on every downstream action
        _schema = judged.schema
        judged = self.spark.createDataFrame(judged.collect(), schema=_schema)
        if diag:
            # Keep the judge's raw confidence: join_validate rescales ai_confidence.
            judged = judged.withColumn("_ai_confidence_raw", F.col("ai_confidence"))

        ai_positive = judged.filter(F.col("ai_is_fk") == True).count()
        ai_negative = judged.filter(F.col("ai_is_fk") == False).count()
        logger.info("AI judgment: %d positive, %d negative", ai_positive, ai_negative)
        stage_counts["ai_positive"] = ai_positive
        stage_counts["ai_negative"] = ai_negative
        # Pairs write_predictions will drop (ai_confidence below the threshold),
        # including budget-overflow pairs (ai_reasoning = budget_overflow_heuristic).
        # `judged` is materialized above, so this is cheap.
        _thresh = self.config.confidence_threshold
        _rej = judged.filter(F.coalesce(F.col("ai_confidence"), F.lit(0.0)) < _thresh)
        stage_counts["rejected_below_confidence"] = _rej.count()
        rejected_pairs = self._pair_rows(_rej, "rule_score", self.config.rejected_pairs_limit)

        try:
            judged = self.join_validate(judged)
        except Exception as e:
            if self.config.federation_mode:
                raise
            logger.warning("join_validate failed, continuing with zero join_rate: %s", e)
            judged = judged.withColumn("join_rate", F.lit(0.0)).withColumn("join_matched", F.lit(0))

        try:
            judged = self.referential_integrity(judged)
        except Exception as e:
            logger.warning("RI check failed, continuing: %s", e)
            judged = judged.withColumn("ri_score", F.lit(0.5))

        judged = self._enforce_direction(judged)
        if diag:
            self._write_debug_rows(judged, below)

        n_declared = 0
        if "source_rank" in judged.columns:
            n_declared = judged.filter(F.col("source_rank") == SR_DECLARED).count()

        n_preds = self.write_predictions(judged, sweep_stale=sweep_stale)
        # write_predictions re-stamps the single-column pk_uniqueness on every
        # re-predicted pair, including composite-key anchor rows; measure the key
        # combination for those rows so the fan-out check sees the real value.
        self._measure_composite_pk_uniqueness()
        if n_declared > 0 and n_preds == 0:
            raise RuntimeError(
                f"FK prediction wrote 0 rows but {n_declared} OWL-declared candidates were judged"
            )
        n_edges = self.write_graph_edges(sweep_stale=sweep_stale)
        ddl_df = self.generate_ddl()
        n_ddl = 0
        if self.config.apply_ddl:
            n_ddl = self.apply_ddl(ddl_df)

        result = {
            "dry_run": False,
            "candidates": total_cand,
            "ai_query_rows": ai_eligible,
            "predictions": n_preds,
            "edges": n_edges,
            "ddl_applied": n_ddl,
            "stage_counts": stage_counts,
            "rejected_pairs": rejected_pairs,
        }
        if diag:
            result["below_min_rule_score_pairs"] = below_min_rule
        return result



def predict_foreign_keys(
    spark: SparkSession,
    catalog_name: str,
    schema_name: str,
    column_similarity_threshold: float = 0.80,
    table_similarity_threshold: float = 0.9,
    duplicate_table_similarity_threshold: float = 0.97,
    cross_block_column_similarity_min: float = 0.92,
    cross_block_strict: bool = True,
    ontology_cross_block: bool = False,
    skip_ai_for_declared_fk: bool = False,
    skip_ai_query_min_observations: int = 0,
    confidence_threshold: float = 0.7,
    sample_size: int = 50,
    apply_ddl: bool = False,
    dry_run: bool = False,
    incremental: bool = True,
    max_ai_candidates: int = 200,
    rule_score_min_for_ai: float = 0.50,
    max_candidates_per_table_pair: int = 5,
    same_schema_bonus: float = 0.10,
    cross_schema_penalty: float = -0.10,
    system_column_patterns: Tuple[str, ...] = _DEFAULT_SYSTEM_COL_PATTERNS,
    generic_column_names: Tuple[str, ...] = _DEFAULT_GENERIC_COL_NAMES,
    sweep_stale: bool = False,
    table_names: list = None,
    federation_mode: bool = False,
    enable_data_overlap_candidates: bool = True,
    fk_data_overlap_min_containment: float = 0.85,
    fk_data_overlap_min_containment_ontology: float = 0.60,
    fk_data_overlap_min_containment_distinctive: float = 0.30,
    fk_data_overlap_min_distinct: int = 8,
    fk_data_overlap_weight: float = 0.25,
    fk_data_overlap_max_candidates: int = 2000,
    fk_data_overlap_max_per_child: int = 3,
    fk_mirror_uniqueness_threshold: float = 0.95,
    diagnostics: bool = False,
    ontology_relaxed_containment: bool = False,
    ontology_bundle: Optional[str] = None,
    use_ontology_signals: bool = True,
    ontology_match_bonus_weight: float = 0.15,
) -> Dict[str, Any]:
    """Convenience function to run FK prediction.

    ``ontology_bundle='none'`` (or ``'off'``) forces ``use_ontology_signals`` off, so
    ontology rows stored by an earlier run never influence the result.
    """
    from dbxmetagen.ontology_resolve import is_ontology_disabled
    if is_ontology_disabled(ontology_bundle):
        if use_ontology_signals:
            logger.info("ontology_bundle='%s': ontology FK signals forced off", ontology_bundle)
        use_ontology_signals = False
    from dbxmetagen.processing import _check_federation_guard
    _check_federation_guard(spark, catalog_name, schema_name, table_names, federation_mode)

    config = FKPredictionConfig(
        catalog_name=catalog_name,
        schema_name=schema_name,
        column_similarity_threshold=column_similarity_threshold,
        table_similarity_threshold=table_similarity_threshold,
        duplicate_table_similarity_threshold=duplicate_table_similarity_threshold,
        cross_block_column_similarity_min=cross_block_column_similarity_min,
        cross_block_strict=cross_block_strict,
        ontology_cross_block=ontology_cross_block,
        skip_ai_for_declared_fk=skip_ai_for_declared_fk,
        skip_ai_query_min_observations=skip_ai_query_min_observations,
        confidence_threshold=confidence_threshold,
        sample_size=sample_size,
        apply_ddl=apply_ddl,
        dry_run=dry_run,
        incremental=incremental,
        max_ai_candidates=max_ai_candidates,
        rule_score_min_for_ai=rule_score_min_for_ai,
        max_candidates_per_table_pair=max_candidates_per_table_pair,
        same_schema_bonus=same_schema_bonus,
        cross_schema_penalty=cross_schema_penalty,
        system_column_patterns=system_column_patterns,
        generic_column_names=generic_column_names,
        table_names=table_names or [],
        federation_mode=federation_mode,
        enable_data_overlap_candidates=enable_data_overlap_candidates,
        fk_data_overlap_min_containment=fk_data_overlap_min_containment,
        fk_data_overlap_min_containment_ontology=fk_data_overlap_min_containment_ontology,
        fk_data_overlap_min_containment_distinctive=fk_data_overlap_min_containment_distinctive,
        fk_data_overlap_min_distinct=fk_data_overlap_min_distinct,
        fk_data_overlap_weight=fk_data_overlap_weight,
        fk_data_overlap_max_candidates=fk_data_overlap_max_candidates,
        fk_data_overlap_max_per_child=fk_data_overlap_max_per_child,
        fk_mirror_uniqueness_threshold=fk_mirror_uniqueness_threshold,
        diagnostics=diagnostics,
        use_ontology_signals=use_ontology_signals,
        ontology_match_bonus_weight=ontology_match_bonus_weight,
        ontology_relaxed_containment=ontology_relaxed_containment,
    )
    predictor = FKPredictor(spark, config)
    return predictor.run(sweep_stale=sweep_stale)


import logging
from abc import ABC, abstractmethod
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, Any, List, Optional, Tuple
import pandas as pd
from dbxmetagen.deterministic_pi import detect_pi, format_pi_evidence
from dbxmetagen.databricks_utils import quote_fqn

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import collect_list, struct, to_json, col

STATS_FIELDS = {"min", "max", "num_nulls", "distinct_count", "avg_col_len", "max_col_len"}
_INFO_SCHEMA_TO_DESCRIBE = {"column_name": "col_name", "data_type": "data_type", "comment": "comment"}

logging.basicConfig(
    level=logging.WARNING,
    format="%(asctime)s - %(name)s - %(levelname)s - %(funcName)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


COMMENT_STYLE_GUIDELINES = {
    "concise": {
        "data": "1-2 sentences for simple columns, 2-3 sentences when rich metadata/patterns emerge",
        "nodata": "1-2 sentences for simple columns, 2-3 sentences when rich metadata/patterns emerge",
    },
    "standard": {
        "data": "3-5 sentences for simple columns, 4-8 sentences when rich metadata/patterns emerge",
        "nodata": "2-3 sentences for simple columns, 4-8 sentences when rich metadata/patterns emerge",
    },
    "detailed": {
        "data": "4-8 sentences for simple columns, 6-10 sentences when rich metadata/patterns emerge",
        "nodata": "3-5 sentences for simple columns, 6-10 sentences when rich metadata/patterns emerge",
    },
}

_CONCISE_RETAIL_EXAMPLE = """{"table": "Daily retail transaction records tracking individual sales and refunds.", "columns": ["transaction_id", "sale_amount", "is_refund"], "column_contents": ["Unique transaction identifier following 'TXN###' format with high cardinality and no nulls.", "Sale amount in decimal format with two decimal precision. No nulls indicates required field.", "Refund flag stored as string ('true'/'false'). Metadata confirms 2 distinct values exist."]}"""

_CONCISE_HEALTHCARE_EXAMPLE = """{"table": "Clinical laboratory test results combining patient identifiers with test metadata, results, and ordering physician information. Protected health information requiring access controls.", "columns": ["patient_mrn", "test_date", "test_code", "result_value", "ref_range_low", "ref_range_high", "abnormal_flag", "ordering_physician"], "column_contents": ["Medical Record Number patient identifier in consistent 14-character 'MRN-YYYY-####' format. High cardinality, no nulls.", "Date when the laboratory test was performed. Fully populated across roughly a year of daily activity.", "Standardized lab test code (e.g. GLUC, HBA1C, CHOL). Variable length, no nulls, required field.", "Numeric test result stored as string for format flexibility. High cardinality; very few nulls likely represent pending or cancelled tests.", "Lower bound of normal reference range. Small fraction of nulls for tests without established ranges.", "Upper bound of normal reference range. Null pattern mirrors ref_range_low, confirming paired values.", "Result interpretation flag (H/L/N/Critical). Single-character, 4 distinct values, zero nulls — required derived field.", "Ordering physician name. Very few nulls; low cardinality suggests small practice or specialized facility."]}"""

_CONCISE_NODATA_RETAIL_EXAMPLE = """{"table": "Daily retail transaction records tracking individual sales and refunds.", "columns": ["transaction_id", "sale_amount", "is_refund"], "column_contents": ["Unique transaction identifier with consistent length, high cardinality, and no nulls.", "Sale amount in decimal format with two decimal precision. No nulls indicates required field.", "Refund flag stored as string. Metadata confirms 2 distinct values exist, no nulls."]}"""

_CONCISE_NODATA_HEALTHCARE_EXAMPLE = """{"table": "Clinical laboratory test results combining patient identifiers with test metadata, results, and ordering physician information. Protected health information requiring access controls.", "columns": ["patient_mrn", "test_date", "test_code", "result_value", "ref_range_low", "ref_range_high", "abnormal_flag", "ordering_physician"], "column_contents": ["Medical Record Number patient identifier in consistent 14-character format. High cardinality, no nulls.", "Date when the laboratory test was performed. Fully populated across roughly a year of daily activity.", "Standardized lab test code for common clinical tests. Variable length, no nulls, required field.", "Numeric test result stored as string for format flexibility. High cardinality; very few nulls likely represent pending tests.", "Lower bound of normal reference range. Small fraction of nulls for tests without established ranges.", "Upper bound of normal reference range. Null pattern mirrors lower bound, confirming paired values.", "Result interpretation flag indicating values outside normal parameters. Single-character, 4 distinct values, zero nulls.", "Ordering physician name. Very few nulls; low cardinality suggests small practice or specialized facility."]}"""

_DETAILED_RETAIL_EXAMPLE = """{"table": "Daily retail transaction records tracking individual sales and refunds. Located in the retail catalog under transactions schema, indicating transactional operational data. Grain is one row per transaction, with a surrogate key, monetary amount, and a boolean refund indicator. This table likely serves as a core fact table for downstream revenue reporting, refund analysis, and customer behavior analytics.", "columns": ["transaction_id", "sale_amount", "is_refund"], "column_contents": ["Unique transaction identifier following 'TXN###' format. Sample shows sequential numbering suggesting an auto-increment or application-generated key. No nulls with high cardinality indicating good uniqueness across the full dataset. The consistent 6-character average and max length confirms a fixed-width format, making this a reliable join key for related tables such as transaction line items or payment records.", "Sale amount in decimal format representing transaction total with two decimal precision. High distinct count suggests diverse pricing across a wide product catalog rather than a few standard price points, no nulls indicates a required field populated at transaction creation. Useful as the primary revenue measure for aggregation; downstream consumers should be aware the column includes both sales and refund amounts depending on the is_refund flag, so net revenue calculations should filter or sign-flip accordingly.", "Refund flag stored as string ('true'/'false') rather than boolean data type. Sample shows only 'false' values but metadata confirms 2 distinct values exist in full dataset indicating refunds are present but relatively infrequent. No nulls indicates the system always populates this field, likely defaulting to 'false' for new transactions. Consider casting to boolean for more efficient storage and predicate pushdown; the string representation may originate from an upstream source system that serializes booleans as text."]}"""

_DETAILED_HEALTHCARE_EXAMPLE = """{"table": "Clinical laboratory test results for patients, combining patient identifiers with test metadata, numeric results, reference ranges, and ordering physician information. Located in healthcare.clinical schema indicating protected health information requiring appropriate access controls. The table structure supports multiple test types per patient over time, with reference ranges for result interpretation. Grain is one row per individual lab test result, with a many-to-one relationship to patients and ordering physicians. Likely serves downstream clinical analytics, quality reporting, and patient health monitoring dashboards.", "columns": ["patient_mrn", "test_date", "test_code", "result_value", "ref_range_low", "ref_range_high", "abnormal_flag", "ordering_physician"], "column_contents": ["Medical Record Number serving as the patient identifier. Consistent 14-character format with high cardinality and no nulls, indicating strong data quality. The 'MRN-YYYY-####' format visible in samples suggests year-based record numbering, which can be useful for identifying cohort vintages. As a patient identifier this is protected health information under HIPAA and should be handled with row-level security or column masking in downstream consumption layers.", "Date when the laboratory test was performed. Fully populated with a distinct count suggesting approximately daily testing activity over roughly a year. Consistent 10-character length indicates standard date format (YYYY-MM-DD). Sample shows clustering of tests on same dates, which is typical for batch processing of lab orders or panel tests. This column is the primary temporal dimension for trend analysis and should be indexed for time-series queries.", "Standardized laboratory test code identifier. Sample shows common codes (GLUC for Glucose, HBA1C for Hemoglobin A1C, CHOL for Cholesterol) with a moderate number of distinct test types available. Variable length (5-8 characters) accommodates different coding standards such as LOINC abbreviations. No nulls indicates a required field for all lab orders. This is the primary grouping dimension for test-type analytics and reference range lookups.", "Numeric test result stored as string to accommodate diverse result formats across test types, including qualitative results like 'Positive'/'Negative'. High cardinality appropriate for continuous measurements. Contains a very small number of nulls which likely represent pending, cancelled, or failed tests — important for downstream processing to handle missing results. Variable length suggests accommodation of text qualifiers or complex results beyond simple numerics. Consumers should cast to DOUBLE for numeric analysis with appropriate null handling.", "Lower bound of the normal reference range for test interpretation. A small fraction of nulls correlate with potential gaps where tests may not have established reference ranges or use alternative interpretation methods such as qualitative cutoffs. Moderate distinct count indicates reference ranges vary by test type and possibly by patient demographics (age, gender). Paired with ref_range_high, these columns enable automated normal/abnormal classification and trend-against-range visualizations.", "Upper bound of the normal reference range. Mirrors the null pattern of 'ref_range_low', confirming these are paired values that should be populated or null together. The sample data shows reference ranges contextualizing result values for clinical interpretation. Consistent character lengths with the low bound suggests standardized numeric formatting. Quality checks should verify that ref_range_high is always greater than or equal to ref_range_low where both are populated.", "Result interpretation flag indicating whether the value falls outside normal parameters. Sample shows 'H' (High) and 'N' (Normal) with metadata indicating 4 distinct values total (likely H, L, N, and possibly Critical). Single-character format with max length 2 suggests occasional use of two-character codes for critical indicators. Zero nulls indicates this is a required calculated/derived field, essential for clinical decision support and alerts. Downstream consumers can use this for exception-based reporting without recalculating against reference ranges.", "Name of the physician who ordered the laboratory test. Very few nulls suggesting some tests may be ordered by non-physician providers, through automated standing orders, or via clinical protocols. Relatively low cardinality given the patient volume indicates a small practice, specialized facility, or limited provider network. Variable length accommodates different name formats and titles with professional prefixes. As a provider identifier, consider joining to a physician dimension for NPI-based analytics rather than relying on string matching."]}"""

_DETAILED_NODATA_RETAIL_EXAMPLE = """{"table": "Daily retail transaction records tracking individual sales and refunds. Located in the retail catalog under transactions schema, indicating transactional operational data. Grain is one row per transaction, with a surrogate key, monetary amount, and a boolean refund indicator. This table likely serves as a core fact table for downstream revenue reporting, refund analysis, and customer behavior analytics.", "columns": ["transaction_id", "sale_amount", "is_refund"], "column_contents": ["Unique transaction identifier following alphanumeric format with consistent length. No nulls with high cardinality indicating good uniqueness across the full dataset. The fixed-width format confirms a reliable surrogate or application-generated key, suitable as a join key for related tables such as transaction line items or payment records.", "Sale amount in decimal format representing transaction total with two decimal precision. High distinct count suggests diverse pricing across a wide product catalog rather than a few standard price points, no nulls indicates a required field populated at transaction creation. Useful as the primary revenue measure; downstream consumers should be aware the column may include both sales and refund amounts, so net revenue calculations should account for the refund flag.", "Refund flag stored as string rather than boolean data type. Metadata confirms 2 distinct values exist in full dataset indicating refunds are present but relatively infrequent. No nulls indicates the system always populates this field, likely defaulting to the non-refund state. Consider casting to boolean for more efficient storage and predicate pushdown; the string representation may originate from an upstream source system."]}"""

_DETAILED_NODATA_HEALTHCARE_EXAMPLE = """{"table": "Clinical laboratory test results for patients, combining patient identifiers with test metadata, numeric results, reference ranges, and ordering physician information. Located in healthcare.clinical schema indicating protected health information requiring appropriate access controls. The table structure supports multiple test types per patient over time, with reference ranges for result interpretation. Grain is one row per individual lab test result, with a many-to-one relationship to patients and ordering physicians.", "columns": ["patient_mrn", "test_date", "test_code", "result_value", "ref_range_low", "ref_range_high", "abnormal_flag", "ordering_physician"], "column_contents": ["Medical Record Number serving as the patient identifier. Consistent 14-character format with high cardinality and no nulls, indicating strong data quality. Format suggests year-based record numbering useful for cohort vintage identification. As a patient identifier this is protected health information and should be handled with row-level security or column masking.", "Date when the laboratory test was performed. Fully populated with a distinct count suggesting approximately daily testing activity over roughly a year. Consistent length indicates standard date format. Patterns show clustering of tests on same dates, typical for batch processing of lab orders. Primary temporal dimension for trend analysis.", "Standardized laboratory test code identifier for common clinical tests including glucose, hemoglobin A1C, and cholesterol measurements. Moderate number of distinct test types with variable length accommodating different coding standards. No nulls indicates required field. Primary grouping dimension for test-type analytics and reference range lookups.", "Numeric test result stored as string to accommodate diverse result formats across test types including qualitative results. High cardinality appropriate for continuous measurements. Contains a very small number of nulls which likely represent pending, cancelled, or failed tests. Variable length suggests accommodation of text qualifiers or complex results. Consumers should cast to numeric types with null handling for quantitative analysis.", "Lower bound of the normal reference range for test interpretation. A small fraction of nulls correlate with tests lacking established reference ranges. Moderate distinct count indicates ranges vary by test type and possibly demographics. Paired with upper bound for automated normal/abnormal classification.", "Upper bound of the normal reference range. Mirrors the null pattern of the lower bound, confirming paired values. Consistent formatting with lower bound. Quality checks should verify upper bound is always greater than or equal to lower bound.", "Result interpretation flag indicating whether values fall outside normal parameters. Single-character format with metadata indicating 4 distinct values (likely High, Low, Normal, Critical). Max length of 2 suggests occasional two-character codes. Zero nulls indicates required derived field for clinical decision support.", "Name of the physician who ordered the laboratory test. Very few nulls suggesting some tests may be ordered by non-physician providers or automated protocols. Relatively low cardinality given patient volume indicates a small practice or specialized facility. Consider joining to a physician dimension for NPI-based analytics rather than relying on string matching."]}"""


def _as_pandas(df) -> pd.DataFrame:
    """Prompt input as pandas: chunk samples arrive pre-collected (pandas) from the
    table-level sample pool; a Spark DataFrame is still accepted and collected here.
    Returns a copy because cell truncation mutates columns in place.
    """
    if isinstance(df, pd.DataFrame):
        return df.copy()
    return df.toPandas()


class TableContext:
    """Per-table memo for metadata that is the same for every column chunk.

    A table is prompted in chunks of ``columns_per_call`` columns. Tags,
    constraints, the table comment, information_schema column rows, KB rows,
    ontology/profiling/constraint context are all table-level, yet were
    re-queried for every chunk. One instance is shared by all chunk prompts of a
    table; each value is fetched on first use. Cached values (Spark Rows, tag
    dicts, JSON strings) are shared across chunks and must be treated as read-only.
    """

    def __init__(self, scan_pool: Any = None):
        self._values: Dict[str, Any] = {}
        # Per-table pandas sample pool (all columns). PI mode scans more of it with
        # Presidio than the few rows sent to the LLM; never sent to the LLM itself.
        self.scan_pool = scan_pool

    def get(self, key: str, fetch):
        if key not in self._values:
            self._values[key] = fetch()
        return self._values[key]


def _format_lineage_section(lineage: dict) -> str:
    """Format a lineage dict as labeled text for LLM prompts."""
    parts = []
    if lineage.get("upstream_tables"):
        parts.append(f"Upstream Tables (data sources): {', '.join(lineage['upstream_tables'])}")
    if lineage.get("downstream_tables"):
        parts.append(f"Downstream Tables (consumers): {', '.join(lineage['downstream_tables'])}")
    return "\n\n".join(parts)


class Prompt(ABC):
    """Prompt class for generating prompts for the database metadata classifier.

    Args:
        ABC: Abstract base class for prompts.
    """

    def __init__(
        self, config: Any, df: DataFrame, full_table_name: str,
        table_context: "TableContext" = None,
    ):
        """
        Initialize the Prompt class.

        Args:
            config (Any): Configuration object.
            df (DataFrame): Spark DataFrame.
            full_table_name (str): Full table name in the format 'catalog.schema.table'.
            table_context: Shared per-table memo. Pass the same instance for every
                chunk of a table so table-level lookups run once per table.
        """
        self.spark = SparkSession.builder.getOrCreate()
        self.config = config
        self.df = df
        self.full_table_name = full_table_name
        self.table_context = table_context if table_context is not None else TableContext()
        self.prompt_content = self.convert_to_comment_input()
        if self.config.add_metadata:
            self.add_metadata_to_comment_input()
        if getattr(self.config, "include_lineage", False):
            self._add_lineage()
        if getattr(self.config, "include_profiling_context", False):
            self._add_profiling_context()
        if getattr(self.config, "include_constraint_context", False):
            self._add_constraint_context()
        logger.debug("Instantiating chat completion response...")

    def _add_lineage(self) -> None:
        """Fetch lineage (cached or live) and attach to prompt_content."""
        from dbxmetagen.processing import fetch_lineage  # avoid circular import

        lin = fetch_lineage(
            self.spark,
            self.full_table_name,
            catalog_name=getattr(self.config, "catalog_name", None),
            schema_name=getattr(self.config, "schema_name", None),
        )
        if lin:
            self.prompt_content["lineage"] = lin

    def _add_profiling_context(self) -> None:
        """Inject profiling statistics into prompt_content column metadata."""
        catalog = getattr(self.config, "catalog_name", None)
        schema = getattr(self.config, "schema_name", None)
        if not catalog or not schema:
            return
        fqtn = self.full_table_name

        def _stats():
            try:
                return self.spark.sql(
                    f"SELECT column_name, distinct_count, null_rate, min_value, max_value "
                    f"FROM {catalog}.{schema}.column_profiling_stats "
                    f"WHERE table_name = '{fqtn}'"
                ).collect()
            except Exception as e:
                logger.debug("Optional profiling enrichment skipped (%s): %s", fqtn, e)
                return None

        stats_rows = self.table_context.get("profiling_stats", _stats)
        if not stats_rows:
            return

        def _snap():
            # table-level row count
            try:
                return self.spark.sql(
                    f"SELECT row_count FROM {catalog}.{schema}.profiling_snapshots "
                    f"WHERE table_name = '{fqtn}' ORDER BY snapshot_time DESC LIMIT 1"
                ).collect()
            except Exception:
                return []

        snap = self.table_context.get("profiling_snapshot", _snap)
        if snap:
            self.prompt_content.setdefault("profiling", {})["row_count"] = snap[0]["row_count"]
        col_meta = self.prompt_content.get("column_contents", {}).get("column_metadata", {})
        for r in stats_rows:
            cn = r["column_name"]
            if cn in col_meta:
                col_meta[cn]["profiling"] = {
                    k: r[k] for k in ("distinct_count", "null_rate", "min_value", "max_value") if r[k] is not None
                }

    def _add_constraint_context(self) -> None:
        """Inject PK/FK constraint roles into prompt_content column metadata."""
        catalog = getattr(self.config, "catalog_name", None)
        schema = getattr(self.config, "schema_name", None)
        if not catalog or not schema:
            return
        fqtn = self.full_table_name

        def _fetch():
            try:
                return self.spark.sql(
                    f"SELECT primary_key_columns, foreign_keys "
                    f"FROM {catalog}.{schema}.extended_table_metadata "
                    f"WHERE table_name = '{fqtn}' LIMIT 1"
                ).collect()
            except Exception as e:
                logger.debug("Optional constraint enrichment skipped (%s): %s", fqtn, e)
                return None

        row = self.table_context.get("constraint_context", _fetch)
        if not row:
            return
        pk_cols = row[0]["primary_key_columns"] or []
        fk_map = row[0]["foreign_keys"] or {}
        col_meta = self.prompt_content.get("column_contents", {}).get("column_metadata", {})
        for cn in pk_cols:
            if cn in col_meta:
                col_meta[cn]["role"] = "PRIMARY KEY"
        for cn, ref in fk_map.items():
            if cn in col_meta and ref:
                col_meta[cn]["role"] = f"FOREIGN KEY -> {ref}"

    def enrich_from_customer_context(self, cache: list) -> None:
        """Inject matching customer context (prompt-time).

        Retrieval mode is config-driven:
          * 'exact' (default): historical hierarchical concat of ALL matching entries (from the
            in-memory ``cache``).
          * 'ranked': additionally thin a crowded scope to the entries most lexically relevant to
            this table, hierarchy still the hard filter (from the in-memory ``cache``).
          * 'vector' (opt-in, scalable): per-table scope-PREFILTERED HYBRID Vector Search against
            customer_context_vs_index -- no whole-table load. ``cache`` here holds only the small
            pattern set (wildcard scopes can't be an index equality filter). Falls back to a
            bounded per-table SQL read if the index is unavailable, so a VS issue never breaks a run.

        Best-effort: ANY failure here (a bad cache row, a VS/SQL hiccup, a misconfigured mode) is
        logged and skipped, so customer-context enrichment can never abort a generation run -- the
        metadata is still generated, just without this optional context.
        """
        try:
            mode = getattr(self.config, "customer_context_retrieval", "exact")
            try:
                cols = list(getattr(self.df, "columns", []) or [])
            except Exception:
                cols = []
            top_k = int(getattr(self.config, "customer_context_top_k", 8))

            if mode == "vector":
                from dbxmetagen.customer_context import resolve_customer_context_vector
                signature = " ".join([self.full_table_name] + cols)
                ctx = resolve_customer_context_vector(
                    self.spark,
                    getattr(self.config, "context_catalog_name", None) or getattr(self.config, "catalog_name", ""),
                    getattr(self.config, "context_schema_name", None) or getattr(self.config, "schema_name", ""),
                    self.full_table_name,
                    signature,
                    top_k=top_k,
                    pattern_cache=cache,
                )
            else:
                from dbxmetagen.customer_context import resolve_customer_context
                signature = " ".join([self.full_table_name] + cols) if mode == "ranked" else ""
                ctx = resolve_customer_context(
                    cache, self.full_table_name, mode=mode, signature=signature, top_k=top_k,
                )
            if ctx:
                self.prompt_content["customer_context"] = ctx
        except Exception as exc:  # noqa: BLE001 -- enrichment is strictly best-effort
            logger.warning(
                "customer_context enrichment skipped for %s (%s: %s)",
                getattr(self, "full_table_name", "?"), type(exc).__name__, exc,
            )

    def enrich_from_ontology(self) -> None:
        """Inject entity type context from ontology_entities into prompt_content.

        When an entity classification already exists for this table (from a prior
        ontology discovery run), add it as context so the LLM can generate
        better comments, PII classifications, and domain predictions.
        """
        catalog = getattr(self.config, "catalog_name", None)
        schema = getattr(self.config, "schema_name", None)
        if not catalog or not schema:
            return
        fqtn = self.full_table_name

        def _fetch():
            try:
                return self.spark.sql(
                    f"SELECT entity_type, confidence, entity_role "
                    f"FROM {catalog}.{schema}.ontology_entities "
                    f"WHERE ARRAY_CONTAINS(source_tables, '{fqtn}') "
                    f"AND entity_role = 'primary' "
                    f"ORDER BY confidence DESC LIMIT 1"
                ).collect()
            except Exception as e:
                logger.debug("Optional ontology enrichment skipped (%s): %s", fqtn, e)
                return None

        rows = self.table_context.get("ontology_entity", _fetch)
        if not rows:
            return
        entity_type = rows[0]["entity_type"]
        confidence = rows[0]["confidence"]
        self.prompt_content["ontology_context"] = {
            "entity_type": entity_type,
            "confidence": float(confidence) if confidence else 0.0,
            "hint": (
                f"This table has been classified as a '{entity_type}' entity "
                f"(confidence: {confidence:.2f}). Use this context to inform "
                f"your descriptions -- for example, columns likely represent "
                f"properties or relationships of a {entity_type}."
            ),
        }

    def enrich_from_knowledge_base(self) -> None:
        """Supplement empty UC comments with descriptions from KB tables.

        Queries ``table_knowledge_base`` and ``column_knowledge_base`` in the
        target catalog/schema and injects their ``comment`` values into
        ``self.prompt_content`` wherever the UC-sourced comment is missing.
        Must be called **after** ``add_metadata_to_comment_input()``.
        """
        catalog = self.config.catalog_name
        schema = self.config.schema_name
        fqtn = self.full_table_name

        # --- table-level comment ---
        def _tbl_kb():
            try:
                return self.spark.sql(
                    f"SELECT comment FROM {catalog}.{schema}.table_knowledge_base "
                    f"WHERE table_name = '{fqtn}' LIMIT 1"
                ).collect()
            except Exception as e:
                logger.debug("Optional KB table enrichment skipped (%s): %s", fqtn, e)
                return []

        tbl_kb = self.table_context.get("kb_table", _tbl_kb)

        if tbl_kb:
            kb_comment = tbl_kb[0]["comment"]
            cc = self.prompt_content.get("column_contents", {})
            existing = cc.get("table_comments", "")
            if not existing or existing == "{}" or existing == "[]":
                cc["table_comments"] = f'[{{"table_name":"{fqtn}","comment":"{kb_comment}"}}]'
                logger.info("KB table comment injected for %s", fqtn)

        # --- column-level comments ---
        def _col_kb():
            try:
                return self.spark.sql(
                    f"SELECT column_name, comment FROM {catalog}.{schema}.column_knowledge_base "
                    f"WHERE table_name = '{fqtn}'"
                ).collect()
            except Exception as e:
                logger.debug("Optional KB column enrichment skipped (%s): %s", fqtn, e)
                return []

        col_rows = self.table_context.get("kb_columns", _col_kb)

        if col_rows:
            kb_col_map = {r["column_name"]: r["comment"] for r in col_rows if r["comment"]}
            col_meta = self.prompt_content.get("column_contents", {}).get("column_metadata", {})
            for col_name, kb_desc in kb_col_map.items():
                if col_name in col_meta:
                    existing_comment = col_meta[col_name].get("comment", "")
                    if not existing_comment:
                        col_meta[col_name]["comment"] = kb_desc
            logger.info("KB column comments injected for %s (%d cols)", fqtn, len(kb_col_map))

    @abstractmethod
    def convert_to_comment_input(self) -> Dict[str, Any]:
        """
        Convert DataFrame to a dictionary format suitable for comment input.

        Returns:
            Dict[str, Any]: Dictionary containing table and column contents.
        """
        raise NotImplementedError("Subclasses must implement this method")

    def calculate_cell_length(self, pandas_df) -> pd.DataFrame:
        """
        Calculate the length of every cell in the original DataFrame and truncate values longer than the word limit specified in the config.

        Returns:
            pd.DataFrame: Modified Pandas DataFrame with truncated values.
        """

        def truncate_value(value: str, word_limit: int) -> str:
            words = value.split()
            if len(words) > word_limit:
                return " ".join(words[:word_limit])
            # Fallback: character-based truncation (10x word limit)
            char_limit = word_limit * 10
            if len(value) > char_limit:
                return value[:char_limit]
            return value

        word_limit = getattr(self.config, "word_limit_per_cell", 100)
        truncated_count = 0

        for column in pandas_df.columns:
            pandas_df[column] = pandas_df[column].astype(str)

            truncated_values = pandas_df[column].apply(
                lambda x: truncate_value(x, word_limit)
            )
            char_limit = word_limit * 10
            truncation_flags = pandas_df[column].apply(
                lambda x: len(x.split()) > word_limit or len(x) > char_limit
            )
            pandas_df[column] = truncated_values
            truncated_count += truncation_flags.sum()

        if truncated_count > 0:
            print(f"{truncated_count} cells were truncated.")
            logger.info("%s cells were truncated.", truncated_count)

        return pandas_df

    def filter_extended_metadata_fields(
        self, extended_metadata_df: DataFrame
    ) -> DataFrame:
        """
        Filter extended metadata fields based on the current configuration mode.

        In 'pi' mode: Filters out NULL info_values
        In 'comment' mode: Filters NULL values, descriptions, comments, and optionally data_type

        Args:
            extended_metadata_df: DataFrame containing extended metadata

        Returns:
            Filtered DataFrame

        Raises:
            ValueError: For invalid mode configuration
        """
        mode_handlers = {
            "pi": self._filter_pi_mode,
            "comment": self._filter_comment_mode,
            "domain": self._filter_domain_mode,
        }

        handler = mode_handlers.get(self.config.mode)
        if not handler:
            raise ValueError(
                "Invalid mode provided. Please use either 'pi' or 'comment'"
            )

        return handler(extended_metadata_df)

    def _filter_pi_mode(self, df: DataFrame) -> DataFrame:
        """Filter metadata for PI mode (remove NULL values and existing PI tags to avoid bias)"""
        # Get configured tag names (with defaults)
        pi_classification_tag = getattr(
            self.config, "pi_classification_tag_name", "data_classification"
        )
        pi_subclassification_tag = getattr(
            self.config, "pi_subclassification_tag_name", "data_subclassification"
        )

        return df.filter(
            (df["info_value"] != "NULL")
            & ~df["info_name"].isin([pi_classification_tag, pi_subclassification_tag])
        )

    def _filter_domain_mode(self, df: DataFrame) -> DataFrame:
        """Filter metadata for domain mode (remove NULL values and existing domain tags to avoid bias)"""
        # Get configured tag names (with defaults)
        domain_tag = getattr(self.config, "domain_tag_name", "domain")
        subdomain_tag = getattr(self.config, "subdomain_tag_name", "subdomain")

        return df.filter(
            (df["info_value"] != "NULL")
            & ~df["info_name"].isin([domain_tag, subdomain_tag])
        )

    def _filter_comment_mode(self, df: DataFrame) -> DataFrame:
        """Filter metadata for comment mode with additional exclusions"""
        # Get configured tag names (with defaults) to avoid bias
        pi_classification_tag = getattr(
            self.config, "pi_classification_tag_name", "data_classification"
        )
        pi_subclassification_tag = getattr(
            self.config, "pi_subclassification_tag_name", "data_subclassification"
        )

        filtered_df = df.filter(
            (df["info_value"] != "NULL")
            & ~df["info_name"].isin(
                [
                    "description",
                    "comment",
                    pi_classification_tag,
                    pi_subclassification_tag,
                ]
            )
        )

        if not self.config.include_datatype_from_metadata:
            filtered_df = filtered_df.filter(df["info_name"] != "data_type")

        if not self.config.include_possible_data_fields_in_metadata:
            filtered_df = filtered_df.filter(~df["info_name"].isin(["min", "max"]))

        return filtered_df

    def add_metadata_to_comment_input(self) -> None:
        """Add metadata to the comment input.

        Fetches column tags once and shares the result with both
        extract_column_metadata and the table-metadata path, avoiding
        redundant information_schema queries.  The three table-level
        queries run concurrently via a thread pool.
        """
        column_tags = self.get_column_tags()
        column_metadata_dict = self.extract_column_metadata(column_tags=column_tags)

        with ThreadPoolExecutor(max_workers=3) as pool:
            f_tags = pool.submit(self.get_table_tags)
            f_constraints = pool.submit(self.get_table_constraints)
            f_comment = pool.submit(self.get_table_comment)
        table_metadata = (column_tags, f_tags.result(), f_constraints.result(), f_comment.result())

        self.add_table_metadata_to_column_contents(table_metadata)
        self.prompt_content["column_contents"]["column_metadata"] = column_metadata_dict

    def _excluded_info_names(self) -> set:
        """Return info_name keys to exclude, replicating mode-specific filter logic."""
        excluded = set()
        if self.config.mode == "comment":
            excluded.update({"description", "comment"})
            excluded.update({
                getattr(self.config, "pi_classification_tag_name", "data_classification"),
                getattr(self.config, "pi_subclassification_tag_name", "data_subclassification"),
            })
            if not self.config.include_datatype_from_metadata:
                excluded.add("data_type")
            if not self.config.include_possible_data_fields_in_metadata:
                excluded.update({"min", "max"})
        elif self.config.mode == "pi":
            excluded.update({
                getattr(self.config, "pi_classification_tag_name", "data_classification"),
                getattr(self.config, "pi_subclassification_tag_name", "data_subclassification"),
            })
        elif self.config.mode == "domain":
            excluded.update({
                getattr(self.config, "domain_tag_name", "domain"),
                getattr(self.config, "subdomain_tag_name", "subdomain"),
            })
        return excluded

    def _fetch_batch_column_metadata(
        self, columns, column_tags=None,
    ) -> Dict[str, Dict[str, Any]]:
        """Batch-fetch basic column metadata from information_schema.columns.

        Returns a dict matching the shape of the old per-column DESCRIBE
        EXTENDED output: ``{column_name: {info_name: info_value, ...}}``.
        """
        if not columns:
            return {}

        def _fetch():
            # Whole table in one query, shared by every chunk via table_context.
            try:
                catalog, schema, table = self.full_table_name.split(".")
                df = self.spark.sql(
                    f"SELECT column_name, data_type, comment "
                    f"FROM system.information_schema.columns "
                    f"WHERE table_catalog = '{catalog}' AND table_schema = '{schema}' "
                    f"AND table_name = '{table}'"
                )
                return df.collect()
            except Exception as e:
                logger.warning("Failed to fetch column metadata from information_schema for %s: %s", self.full_table_name, e)
                return None

        all_rows = self.table_context.get("info_schema_columns", _fetch)
        if all_rows is None:
            return {}
        wanted = set(columns)
        rows = [r for r in all_rows if r["column_name"] in wanted]
        excluded = self._excluded_info_names()
        result = {}
        for row in rows:
            col_dict = {}
            for src_col, info_name in _INFO_SCHEMA_TO_DESCRIBE.items():
                if info_name in excluded:
                    continue
                val = row[src_col]
                if val is None:
                    continue
                col_dict[info_name] = str(val)
            if column_tags and row["column_name"] in column_tags:
                col_dict["tags"] = column_tags[row["column_name"]]
            result[row["column_name"]] = col_dict
        return result

    def _fetch_column_stats_concurrent(self, columns) -> Dict[str, Dict[str, str]]:
        """Fetch column statistics via concurrent DESCRIBE EXTENDED calls.

        Only extracts STATS_FIELDS (min, max, num_nulls, etc.) that are
        unavailable from information_schema.  Per-column failures are
        logged and skipped so Tier 1 data is still usable.
        """
        if not columns:
            return {}
        excluded = self._excluded_info_names()

        def _fetch_one(col_name):
            df = self.spark.sql(
                f"DESCRIBE EXTENDED {quote_fqn(self.full_table_name)} `{col_name}`"
            )
            rows = df.filter(df["info_name"].isin(STATS_FIELDS)).toPandas()
            stats = {}
            for _, r in rows.iterrows():
                if r["info_name"] in excluded or r["info_value"] == "NULL":
                    continue
                stats[r["info_name"]] = str(r["info_value"])
            return col_name, stats

        result = {}
        with ThreadPoolExecutor(max_workers=min(len(columns), 8)) as pool:
            futures = {pool.submit(_fetch_one, c): c for c in columns}
            for f in as_completed(futures):
                try:
                    col, stats = f.result()
                    result[col] = stats
                except Exception as e:
                    logger.warning("Failed to fetch stats for %s: %s", futures[f], e)
        return result

    def extract_column_metadata(self, column_tags=None) -> Dict[str, Dict[str, Any]]:
        """Extract metadata for each column via batched info_schema + concurrent stats.

        Args:
            column_tags: Pre-fetched column tags dict. If None, fetched internally.

        Returns:
            Dict keyed by column name, each value a dict of info_name -> info_value.
        """
        if column_tags is None:
            column_tags = self.get_column_tags()
        columns = self.prompt_content["column_contents"]["columns"]

        # Tier 1: batch basic metadata from information_schema
        column_metadata_dict = self._fetch_batch_column_metadata(columns, column_tags)

        # Tier 2: concurrent stats from DESCRIBE EXTENDED
        stats = self._fetch_column_stats_concurrent(columns)
        for col, col_stats in stats.items():
            column_metadata_dict.setdefault(col, {}).update(col_stats)

        return column_metadata_dict

    def get_column_constraints(
        self, column_name: str, combined_metadata: Dict[str, str]
    ):
        """
        Add column constraints to the column contents.

        Args:
            column_metadata (Tuple[Dict[str, str], str, str, str]): Tuple containing column constraints.
        """
        try:
            catalog_name, schema_name, table_name = self.full_table_name.split(".")
            query = f"""
            SELECT catalog_name, schema_name, table_name, column_name, tag_name, tag_value
            FROM system.information_schema.column_tags
            WHERE catalog_name = '{catalog_name}'
            AND schema_name = '{schema_name}'
            AND table_name = '{table_name}';
            """
            result_df = self.spark.sql(query)
            column_tags = (
                result_df.groupBy("column_name")
                .agg(collect_list(struct("tag_name", "tag_value")).alias("tags"))
                .collect()
            )
            column_tags_dict = {
                row["column_name"]: {
                    tag["tag_name"]: tag["tag_value"] for tag in row["tags"]
                }
                for row in column_tags
            }
            logger.debug("column tags dict: %s", column_tags_dict)
            return column_tags_dict
        except Exception as e:
            logger.warning("Failed to fetch column_tags from information_schema for %s: %s", self.full_table_name, e)
            return {}

    @staticmethod
    def _merge_column_tags(
        column_name: str, combined_metadata: Dict[str, Any],
        column_tags: Dict[str, Dict[str, str]],
    ) -> Dict[str, Any]:
        """Merge pre-fetched column tags into column metadata dict."""
        if column_name in column_tags:
            combined_metadata["tags"] = column_tags[column_name]
        return combined_metadata

    def add_column_metadata_to_column_contents(
        self, column_name: str, combined_metadata: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Backward-compat wrapper around _merge_column_tags."""
        return self._merge_column_tags(column_name, combined_metadata, self.get_column_tags())

    def add_table_metadata_to_column_contents(
        self, table_metadata: Tuple[Dict[str, str], str, str, str]
    ) -> None:
        """
        Add table metadata to the column contents.

        Args:
            table_metadata (Tuple[Dict[str, str], str, str, str]): Tuple containing column tags, table tags, table constraints, and table comments.
        """
        column_tags, table_tags, table_constraints, table_comments = table_metadata
        self.prompt_content["column_contents"]["table_tags"] = table_tags
        self.prompt_content["column_contents"]["table_constraints"] = table_constraints
        if self.config.include_existing_table_comment:
            self.prompt_content["column_contents"]["table_comments"] = table_comments

    def _tags_to_exclude(self) -> list:
        """Return tag names to filter out based on current mode to avoid biasing the LLM."""
        mode = self.config.mode
        if mode in ("pi", "comment"):
            return [
                getattr(self.config, "pi_classification_tag_name", "data_classification"),
                getattr(self.config, "pi_subclassification_tag_name", "data_subclassification"),
            ]
        elif mode == "domain":
            return [
                getattr(self.config, "domain_tag_name", "domain"),
                getattr(self.config, "subdomain_tag_name", "subdomain"),
            ]
        return []

    def get_column_tags(self) -> Dict[str, Dict[str, str]]:
        """Memoized per table; see ``_query_column_tags``."""
        return self.table_context.get("column_tags", self._query_column_tags)

    def _query_column_tags(self) -> Dict[str, Dict[str, str]]:
        """
        Get column tags from the information schema, filtering out biasing tags based on mode.

        Returns:
            Dict[str, Dict[str, str]]: Dictionary containing column tags (excluding biasing tags).
        """
        try:
            catalog_name, schema_name, table_name = self.full_table_name.split(".")

            tags_to_exclude = self._tags_to_exclude()

            query = f"""
            SELECT catalog_name, schema_name, table_name, column_name, tag_name, tag_value
            FROM system.information_schema.column_tags
            WHERE catalog_name = '{catalog_name}'
            AND schema_name = '{schema_name}'
            AND table_name = '{table_name}';
            """
            result_df = self.spark.sql(query)

            if tags_to_exclude:
                result_df = result_df.filter(~col("tag_name").isin(tags_to_exclude))

            column_tags = (
                result_df.groupBy("column_name")
                .agg(collect_list(struct("tag_name", "tag_value")).alias("tags"))
                .collect()
            )
            column_tags_dict = {
                row["column_name"]: {
                    tag["tag_name"]: tag["tag_value"] for tag in row["tags"]
                }
                for row in column_tags
            }
            logger.debug("column tags dict (after filtering): %s", column_tags_dict)
            return column_tags_dict
        except Exception as e:
            logger.warning("Failed to fetch column_tags from information_schema for %s: %s", self.full_table_name, e)
            return {}

    def get_table_tags(self) -> str:
        """Memoized per table; see ``_query_table_tags``."""
        return self.table_context.get("table_tags", self._query_table_tags)

    def _query_table_tags(self) -> str:
        """
        Get table tags from the information schema, filtering out biasing tags based on mode.

        Returns:
            str: JSON string containing table tags (excluding biasing tags).
        """
        try:
            catalog_name, schema_name, table_name = self.full_table_name.split(".")

            tags_to_exclude = self._tags_to_exclude()

            query = f"""
            SELECT tag_name, tag_value
            FROM system.information_schema.table_tags
            WHERE catalog_name = '{catalog_name}'
            AND schema_name = '{schema_name}'
            AND table_name = '{table_name}';
            """
            result_df = self.spark.sql(query)

            if tags_to_exclude:
                result_df = result_df.filter(~col("tag_name").isin(tags_to_exclude))

            return self.df_to_json(result_df)
        except Exception as e:
            logger.warning("Failed to fetch table_tags from information_schema for %s: %s", self.full_table_name, e)
            return "[]"

    def get_table_constraints(self) -> str:
        """Memoized per table; see ``_query_table_constraints``."""
        return self.table_context.get("table_constraints", self._query_table_constraints)

    def _query_table_constraints(self) -> str:
        """
        Get table constraints from the information schema.

        Returns:
            str: JSON string containing table constraints.
        """
        try:
            catalog_name, schema_name, table_name = self.full_table_name.split(".")
            query = f"""
            SELECT 
            c.table_name, 
            c.constraint_name, 
            t.constraint_type, 
            c.column_name
            FROM system.information_schema.table_constraints t
            LEFT JOIN system.information_schema.constraint_column_usage c
                    ON t.constraint_catalog = c.constraint_catalog 
                    AND t.constraint_schema = c.constraint_schema 
                    AND t.constraint_name = c.constraint_name
            WHERE t.constraint_catalog = '{catalog_name}'
            AND t.constraint_schema = '{schema_name}'
            AND t.table_name = '{table_name}';
            """
            return self.df_to_json(self.spark.sql(query))
        except Exception as e:
            logger.warning("Failed to fetch table_constraints from information_schema for %s: %s", self.full_table_name, e)
            return "[]"

    def get_table_comment(self) -> str:
        """Memoized per table; see ``_query_table_comment``."""
        return self.table_context.get("table_comment", self._query_table_comment)

    def _query_table_comment(self) -> str:
        """
        Get table comment from the information schema.

        Returns:
            str: JSON string containing table comment.
        """
        try:
            catalog_name, schema_name, table_name = self.full_table_name.split(".")
            query = f"""
            SELECT table_name, comment
            FROM system.information_schema.tables
            WHERE table_catalog = '{catalog_name}'
            AND table_schema = '{schema_name}'
            AND table_name = '{table_name}';
            """
            return self.df_to_json(self.spark.sql(query))
        except Exception as e:
            logger.warning("Failed to fetch table comment from information_schema for %s: %s", self.full_table_name, e)
            return "[]"

    def get_table_metadata(self) -> Tuple[Dict[str, Dict[str, str]], str, str, str]:
        """
        Get table metadata including column tags, table tags, table constraints, and table comments.

        Returns:
            Tuple[Dict[str, Dict[str, str]], str, str, str]: Tuple containing column tags, table tags, table constraints, and table comments.
        """
        column_tags = self.get_column_tags()
        table_tags = self.get_table_tags()
        table_constraints = self.get_table_constraints()
        table_comments = self.get_table_comment()
        return column_tags, table_tags, table_constraints, table_comments

    @staticmethod
    def df_to_json(df: DataFrame) -> str:
        """
        Convert DataFrame to JSON string.

        Args:
            df (DataFrame): Spark DataFrame.

        Returns:
            str: JSON string representation of the DataFrame.
        """
        # One collect; an extra isEmpty() first was a second round trip per call.
        json_strings = df.select(to_json(struct("*")).alias("json_data")).collect()
        if not json_strings:
            # Historical empty value; kept so prompt text is unchanged.
            return {}
        json_response = "[" + ",".join(row.json_data for row in json_strings) + "]"
        logger.debug("json response in prompt: %s", json_response)
        return json_response


class CommentPrompt(Prompt):
    """
    Prompt for generating metadata for tables and columns in Databricks.
    """

    def convert_to_comment_input(self) -> Dict[str, Any]:
        pandas_df = _as_pandas(self.df)
        if self.config.limit_prompt_based_on_cell_len:
            truncated_pandas_df = self.calculate_cell_length(pandas_df)
        else:
            truncated_pandas_df = pandas_df
        return {
            "table_name": self.full_table_name,
            "column_contents": truncated_pandas_df.to_dict(orient="split"),
        }

    def create_prompt_template(self) -> Dict[str, Any]:
        """
        Create a prompt template for generating metadata for tables and columns in Databricks.

        Returns:
            Dict[str, Any]: Dictionary containing the prompt template.
        """
        logger.debug("Creating comment prompt template...")
        content = self.prompt_content
        acro_content = self.config.acro_content
        style = getattr(self.config, "comment_style", "standard")
        length_guideline = COMMENT_STYLE_GUIDELINES.get(style, COMMENT_STYLE_GUIDELINES["standard"])["data"]
        retail_example, healthcare_example = self._get_fewshot_examples(style)
        return {
            "comment": [
                {
                    "role": "system",
                    "content": f"""Generate comprehensive metadata comments for Databricks tables and columns. Analyze all provided information (table name, column names, data samples, metadata statistics, acronyms) to create well-reasoned descriptions.

                    Response Format (MUST be valid JSON with arrays, not stringified arrays):
                    {{"table": "description", "columns": ["col1", "col2"], "column_contents": ["col1 desc", "col2 desc"]}}
                    
                    IMPORTANT: column_contents must be a JSON array [...], NOT a string containing an array.

                    Guidelines:
                    1. Scale comment length with information richness: {length_guideline}
                    2. Synthesize insights from: column name -> table context -> sample data -> metadata statistics
                    3. Unpack acronyms confidently. Note anomalies (e.g., unexpectedly low distinct counts, suspicious nulls, data type mismatches)
                    4. Sample data may not represent full distribution - use metadata to validate/contradict sample observations
                    5. Use double quotes for strings. Escape apostrophes with '' (SQL style) for DDL compatibility
                    6. 'index' key is from Pandas to_dict() - ignore unless in 'columns' list
                    7. Return ONLY the JSON dictionary
                    8. Do not include example values in the comment if the values are PII.
                    9. If lineage information (upstream/downstream tables) is provided, use it to understand data provenance and inform your descriptions (e.g. note that a table is derived from specific sources).
                    10. Do NOT echo exact large numeric statistics from metadata (row counts, null counts like "5,435 nulls", large distinct counts, min/max values, specific date ranges). These go stale quickly. Instead describe what the statistic implies: "high cardinality suggesting uniqueness", "very few nulls", "moderate null rate", "mostly populated". Small structural numbers that reveal column semantics ARE appropriate (e.g. "2 distinct values indicating a boolean flag", "values 1-12 representing months"). Structural observations like formats, data types, and encoding patterns are always appropriate.
                    11. If table or column tags are provided, use them as context to inform your understanding of the data (e.g., a "domain: finance" tag helps you write a more domain-appropriate description), but do NOT list or echo tag names/values in the comment text. Tags are already visible in the catalog and repeating them adds no value.
                    12. Describe each column by its meaning, content, type, and format only -- NEVER by its ordinal position among the provided columns or the number of columns in the input. You may be given only a SUBSET (chunk) of the table's columns, so any column count you can infer is not the table's true column count. Never write phrases like "column N of M", "the Nth column", or "one of N columns". For a generic, placeholder, or low-information column (e.g. a sequentially named column with uniform single-value data), describe its data type, format, length, and observed data characteristics -- do not invent positional or count-based context to fill space. (This does not conflict with rule 10: semantic structural numbers like "2 distinct values indicating a boolean flag" remain appropriate; the column's position/index and the batch column count are not.)
                    13. SENTINEL / PLACEHOLDER VALUES: If the sample data for a column contains a value that is clearly a sentinel/placeholder rather than a real domain value -- e.g. a lone "_", "-", "N/A", "NA", "UNKNOWN", "null" (as text), "0000", or an empty-looking token sitting among otherwise meaningful values (like real country/OS/status codes) -- call it out explicitly in the comment and state its likely meaning (e.g. "the value '_' is a placeholder meaning 'unknown/not available', not a real country code"). This matters because downstream consumers (metric views, Genie) must handle such values specially (map to a label like 'unknown' and treat unmatched reference-code lookups as 'other'). Do NOT claim a column is "fully populated / no nulls" when a textual sentinel is in fact standing in for missing data -- describe the sentinel instead.
                    """,
                },
                {
                    "role": "user",
                    "content": """Content is here - {"table_name": "retail.transactions.daily_sales", "column_contents": {"index": [0,1,2], "columns": ["transaction_id", "sale_amount", "is_refund"], "data": [["TXN001", "49.99", "false"], ["TXN002", "125.00", "false"], ["TXN003", "89.50", "false"]], "column_metadata": {"transaction_id": {"col_name": "transaction_id", "data_type": "string", "num_nulls": "0", "distinct_count": "50000", "avg_col_len": "6", "max_col_len": "6"}, "sale_amount": {"col_name": "sale_amount", "data_type": "decimal", "num_nulls": "0", "distinct_count": "15000", "avg_col_len": "6", "max_col_len": "8"}, "is_refund": {"col_name": "is_refund", "data_type": "string", "num_nulls": "0", "distinct_count": "2", "avg_col_len": "5", "max_col_len": "5"}}}} and abbreviations and acronyms are here - {}""",
                },
                {"role": "assistant", "content": retail_example},
                {
                    "role": "user",
                    "content": """Content is here - {"table_name": "healthcare.clinical.patient_lab_results", "column_contents": {"index": [0,1,2,3], "columns": ["patient_mrn", "test_date", "test_code", "result_value", "ref_range_low", "ref_range_high", "abnormal_flag", "ordering_physician"], "data": [["MRN-2024-8901", "2024-03-15", "GLUC", "105", "70", "100", "H", "Dr. Smith"], ["MRN-2024-8902", "2024-03-15", "HBA1C", "6.2", "4.0", "5.6", "H", "Dr. Johnson"], ["MRN-2024-8903", "2024-03-16", "CHOL", "185", "125", "200", "N", "Dr. Smith"], ["MRN-2024-8904", "2024-03-16", "GLUC", "92", "70", "100", "N", "Dr. Williams"]], "column_metadata": {"patient_mrn": {"col_name": "patient_mrn", "data_type": "string", "num_nulls": "0", "distinct_count": "8500", "avg_col_len": "14", "max_col_len": "14"}, "test_date": {"col_name": "test_date", "data_type": "date", "num_nulls": "0", "distinct_count": "365", "avg_col_len": "10", "max_col_len": "10"}, "test_code": {"col_name": "test_code", "data_type": "string", "num_nulls": "0", "distinct_count": "250", "avg_col_len": "5", "max_col_len": "8"}, "result_value": {"col_name": "result_value", "data_type": "string", "num_nulls": "12", "distinct_count": "15000", "avg_col_len": "6", "max_col_len": "20"}, "ref_range_low": {"col_name": "ref_range_low", "data_type": "string", "num_nulls": "50", "distinct_count": "150", "avg_col_len": "4", "max_col_len": "6"}, "ref_range_high": {"col_name": "ref_range_high", "data_type": "string", "num_nulls": "50", "distinct_count": "150", "avg_col_len": "4", "max_col_len": "6"}, "abnormal_flag": {"col_name": "abnormal_flag", "data_type": "string", "num_nulls": "0", "distinct_count": "4", "avg_col_len": "1", "max_col_len": "2"}, "ordering_physician": {"col_name": "ordering_physician", "data_type": "string", "num_nulls": "5", "distinct_count": "45", "avg_col_len": "12", "max_col_len": "30"}}}} and abbreviations and acronyms are here - {"MRN - Medical Record Number", "GLUC - Glucose", "HBA1C - Hemoglobin A1C", "CHOL - Cholesterol"}""",
                },
                {"role": "assistant", "content": healthcare_example},
                {
                    "role": "user",
                    "content": self._build_user_content(content, acro_content),
                },
            ]
        }

    @staticmethod
    def _get_fewshot_examples(style: str):
        """Return (retail_example, healthcare_example) for the given comment style."""
        if style == "concise":
            return _CONCISE_RETAIL_EXAMPLE, _CONCISE_HEALTHCARE_EXAMPLE
        if style == "detailed":
            return _DETAILED_RETAIL_EXAMPLE, _DETAILED_HEALTHCARE_EXAMPLE
        return (
            """{"table": "Daily retail transaction records tracking individual sales and refunds. Located in the retail catalog under transactions schema, indicating transactional operational data.", "columns": ["transaction_id", "sale_amount", "is_refund"], "column_contents": ["Unique transaction identifier following 'TXN###' format. Sample shows sequential numbering. No nulls with high cardinality indicating good uniqueness across the full dataset.", "Sale amount in decimal format representing transaction total with two decimal precision. High distinct count suggests diverse pricing, no nulls indicates required field.", "Refund flag stored as string ('true'/'false') rather than boolean data type. Sample shows only 'false' values but metadata confirms 2 distinct values exist in full dataset. No nulls indicates system always populates this field, likely defaulting to 'false' for new transactions."]}""",
            """{"table": "Clinical laboratory test results for patients, combining patient identifiers with test metadata, results, and ordering physician information. Located in healthcare.clinical schema indicating protected health information requiring appropriate access controls. The table structure supports multiple test types per patient over time, with reference ranges for result interpretation.", "columns": ["patient_mrn", "test_date", "test_code", "result_value", "ref_range_low", "ref_range_high", "abnormal_flag", "ordering_physician"], "column_contents": ["Medical Record Number serving as the patient identifier. Consistent 14-character format with high cardinality and no nulls, indicating strong data quality. The 'MRN-YYYY-####' format visible in samples suggests year-based record numbering.", "Date when the laboratory test was performed. Fully populated with a distinct count suggesting approximately daily testing activity over roughly a year. Consistent 10-character length indicates standard date format (YYYY-MM-DD). Sample shows clustering of tests on same dates, which is typical for batch processing of lab orders.", "Standardized laboratory test code identifier. Sample shows common codes (GLUC for Glucose, HBA1C for Hemoglobin A1C, CHOL for Cholesterol) with a moderate number of distinct test types available. Variable length (5-8 characters) accommodates different coding standards. No nulls indicates required field for all lab orders.", "Numeric test result stored as string to accommodate diverse result formats across test types. High cardinality appropriate for continuous measurements. Contains a very small number of nulls which likely represent pending, cancelled, or failed tests - important for downstream processing to handle missing results. Variable length suggests accommodation of text qualifiers or complex results beyond simple numerics.", "Lower bound of the normal reference range for test interpretation. A small fraction of nulls correlate with potential gaps where tests may not have established reference ranges or use alternative interpretation methods. Moderate distinct count indicates reference ranges vary by test type and possibly by patient demographics (age, gender).", "Upper bound of the normal reference range. Mirrors the null pattern of 'ref_range_low', confirming these are paired values that should be populated or null together. The sample data shows reference ranges contextualizing result values. Consistent character lengths with low bound suggests standardized numeric formatting.", "Result interpretation flag indicating whether the value falls outside normal parameters. Sample shows 'H' (High) and 'N' (Normal) with metadata indicating 4 distinct values total (likely H, L, N, and possibly Critical). Single-character format with max length 2 suggests occasional use of two-character codes. Zero nulls indicates this is a required calculated/derived field, essential for clinical decision support and alerts.", "Name of the physician who ordered the laboratory test. Very few nulls suggesting some tests may be ordered by non-physician providers, through automated standing orders, or via clinical protocols. Relatively low cardinality given the patient volume indicates a small practice, specialized facility, or limited provider network. Variable length accommodates different name formats and titles."]}""",
        )

    @staticmethod
    def _build_user_content(content: dict, acro_content: Any) -> str:
        lineage = content.pop("lineage", None)
        customer_ctx = content.pop("customer_context", None)
        base = f"Content is here - {content} and abbreviations are here - {acro_content}"
        if lineage:
            base += "\n\n" + _format_lineage_section(lineage)
        ontology_ctx = content.get("ontology_context")
        if ontology_ctx:
            base += f"\n\nOntology context: {ontology_ctx['hint']}"
        if customer_ctx:
            base += f"\n\nCustomer-provided context: {customer_ctx}"
        return base


class PIPrompt(Prompt):
    """
    Prompt for generating metadata for tables and columns in Databricks.
    """

    def convert_to_comment_input(self) -> Dict[str, Any]:
        pandas_df = _as_pandas(self.df)
        if self.config.limit_prompt_based_on_cell_len:
            truncated_pandas_df = self.calculate_cell_length(pandas_df)
        else:
            truncated_pandas_df = pandas_df
        return {
            "table_name": self.full_table_name,
            "column_contents": truncated_pandas_df.to_dict(orient="split"),
        }

    def _pi_scan_values(self) -> Optional[Dict[str, List[Any]]]:
        """Per-column values for the Presidio scan, from the shared table sample pool.

        Returns None (scan the LLM sample instead) when there is no pool, the scan is
        disabled (``pi_scan_sample_size`` <= 0), or anything about the pool is off.
        """
        pool = getattr(self.table_context, "scan_pool", None)
        limit = int(getattr(self.config, "pi_scan_sample_size", 0) or 0)
        if pool is None or limit <= 0:
            return None
        try:
            cols = [c for c in self.prompt_content["column_contents"]["columns"] if c in pool.columns]
            # Presidio dedupes and caps per column; hand it a bounded slice of the pool.
            head = pool.head(max(limit * 5, limit))
            return {c: head[c].tolist() for c in cols}
        except Exception as e:  # noqa: BLE001 -- scan is an enhancement; never break PI
            logger.debug("PI scan pool unavailable, using LLM sample: %s", e)
            return None

    def create_prompt_template(self) -> Dict[str, Any]:
        """
        Create a prompt template for generating metadata for tables and columns in Databricks.

        Returns:
            Dict[str, Any]: Dictionary containing the prompt template.
        """
        logger.debug("Creating PI prompt template...")
        content = self.prompt_content
        if self.config.include_deterministic_pi:
            self.deterministic_results = detect_pi(
                self.config, self.prompt_content, scan_values=self._pi_scan_values()
            )
            print(
                f"[PIPrompt] Presidio deterministic_results: {self.deterministic_results[:300]}..."
            )
        else:
            self.deterministic_results = ""
            print(
                "[PIPrompt] Presidio detection disabled (include_deterministic_pi=False)"
            )
        acro_content = self.config.acro_content
        return {
            "pi": [
                {
                    "role": "system",
                    "content": """You are an AI assistant identifying personally identifying information (PII/PHI/PCI). Analyze column names, data samples, and metadata to classify data types. Respond ONLY with a JSON dictionary - no notes or explanations.
                    ### 
                    Input Format
                    {"index": [0, 1], "columns": ["name", "address", "email", "MRR", "eap_created", "delete_flag"], "data": [["John Johnson", "123 Main St", "jj@msn.com", "$1545.50", "2024-03-05", "False"], ["Alice Ericks", "6789 Fake Ave", "alice.ericks@aol.com", "$124555.32", "2023-01-03", "False"]], "column_metadata": {'name': {'col_name': 'name', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '5', 'avg_col_len': '16', 'max_col_len': '23'}, 'address': {'col_name': 'address', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '46', 'avg_col_len': '4', 'max_col_len': '4'}, 'email': {'col_name': 'email', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '2', 'avg_col_len': '15', 'max_col_len': '15'}, 'MRR': {'col_name': 'MRR', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '1', 'avg_col_len': '11', 'max_col_len': '11'}, 'eap_created': {'col_name': 'eap_created', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '3', 'avg_col_len': '12', 'max_col_len': '12'}, 'delete_flag': {'col_name': 'delete_flag', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '2', 'avg_col_len': '5', 'max_col_len': '5'}}}

                    ###
                    Please provide a response in this format, putting under classification either "pi", "medical_information", or "None", and under type either "pii", "pci", "medical_information", "phi", or "all". All should only be used if a field contains both PHI and PCI. Do not add additional fields.
                    ###

                    {"table": "pi", "columns": ["name", "address", "email", "revenue", "eap_created", "delete_flag"], "column_contents": [{"classification": "pi", "type": "pii", "confidence": 0.85}, {"classification": "pi", "type": "pii", "confidence": 0.9}, {"classification": "pi", "type": "pii", "confidence": 0.9}, {"classification": "None", "type": "None", "confidence": 0.9}, {"classification": "None", "type": "None", "confidence": 0.9}, {"classification": "None", "type": "None", "confidence": 0.98}]}

                    ###

                    Specific Considerations
                    1. Please don't respond with anything other than the dictionary.
                    2. Attempt to classify into None, PII, PCI, medical information, and PHI based on common definitions, and for PHI following the 18 HIPAA Guidelines. Follow the PII classification rules here: 
                    ###
                    \n 
                    """
                    + f"""
                    PI Classification Rules: {self.config.pi_classification_rules}.
                    """
                    + f"""
                    \n
                    3. Baseline confidence: Set the confidence if you have no reason to modify it.
                        - For obvious results, such as full_name, full_address, email, etc. set confidence to 0.98.
                        - Similarly, for completely obvious results that are not PII such as Boolean values, years with no other information, or locales such as Country, set confidence to 0.98.
                        - For results such as zip code or city, consider context, and set confidence lower, between 0.6 and 0.8. A state or country on its own is not PII.
                        - For free-form text, use low confidence (0.3) by default, because we are not sampling every row nor the entirety of the text cell.
                    4. Column-level classification priority: Classify columns based on their intrinsic content primarily, and secondarily by their context. Any of the 18 HIPAA PII identifiers should be classified as PII regardless of whether they appear in a healthcare, financial, or retail context. Medical data without embedded identifiers should be classified as medical_information. Only use PHI for columns that either: (a) are healthcare-specific identifiers, or (b) contain medical information or freeform text with embedded patient identifiers.
                    5. The value for classification should always be either "pi", "medical_information", or "None". The value for type should always be either "None", "pii", "pci", "medical_information", or "phi". When type is pii, pci, or phi, classification should be set to pi. When type is None, classification should be None, and when type is medical information, classification should be medical_information.
                    6. Freeform medical text with embedded identifiers: Clinical notes, physician notes, or any freeform text that mentions patient names or other identifiers within the text itself should be classified as PHI. For example, "Patient John Smith reports..." makes the entire text field PHI.
                    7. Healthcare-specific identifiers: When completely alone in a field (no other medical information present in the column), medical Record Numbers (MRN), patient account numbers, insurance member IDs, and similar healthcare-specific identifiers should be set to {self.config.solo_medical_identifier}.
                    8. The medical_information type should be used for medical text that has clearly been de-identified or contains no embedded identifiers: diagnosis codes, medication names, lab test names, procedure codes, or structured lab result values. These become part of PHI at the table level when combined with PII, but at the column level they are medical_information.
                    9. Within strings, use single quotes as would be needed if the comment or column_content would be used as a Python string or in SQL DDL. For example format responses like: "The column 'scope' is a summary column.", rather than "The column "scope" is a summary column."
                    10. Presidio evidence: When Presidio evidence is provided, each column lists the entity types Presidio matched, how many of the scanned distinct values matched (for example 'US_SSN 4/20 values'), and an evidence grade. Presidio scans more values than the sample you see, so counts can reveal values that are not in your sample. Weigh the evidence by its kind:
                        - validated (credit card passing the Luhn checksum, IBAN passing its checksum, SSN structure, email, IP address): machine-verified. Trust it and use high confidence (0.9+), even for a single hit inside free text, unless the values are obvious placeholders such as 000-00-0000.
                        - pattern (shape-based identifiers such as phone numbers, medical record numbers, insurance IDs, licenses): strong when it meets support. Classify as sensitive unless the column name, data type and values clearly show a non-personal meaning, in which case keep the classification you believe in and lower confidence.
                        - NER/context hint (PERSON, LOCATION or URL from named-entity recognition): a hint, not a verdict. NER routinely tags product, brand, company, drug, store and place names as PERSON or LOCATION. Decide from the column name, the values and the sibling columns whether the values identify or locate an individual. A customer's city or street address is PII; product names, company websites, store regions and country names are not. Exception: a PERSON hint marked 'in free text' was found inside sentences (notes, comments, messages), where NER is reliable. It means names are embedded in the text, even if the sample rows you see contain none. Classify the column as pii (or phi when the text is clinical).
                        - below support: only a few values matched. Usually a coincidental shape; treat as a weak hint. The exception is free text (notes, comments), where an occasional embedded name, email or identifier is real and makes the column sensitive.
                        - No Presidio detections does not mean no PII. Still flag columns whose names, values or context indicate PII, PHI or PCI: dates of birth, zip codes, names or contact details under abbreviated or opaque column names, and anything Presidio has no recognizer for. Use your normal confidence.
                        - If a single column contains both a person identifier and medical content (for example notes that name a patient), classify it as phi with high confidence. Do not use phi for a column just because other columns in the table are medical.
                        - medical_information (de-identified clinical content per rule 8 -- diagnosis/procedure codes, drug/lab/medication names, structured lab values) is classified on the column's CONTENT. An ICD10_CODE detection supports medical_information, not phi. Classify medical_information with normal confidence based on the content.
                    11. If lineage information (upstream/downstream tables) is provided, use it as additional context for understanding the data flow and purpose of the table. This can help disambiguate borderline classifications.
                    12. Common false positives. Classify these as None unless the values or the Presidio evidence show otherwise:
                        - Internal keys: sequential or system-generated identifiers that only link rows inside this system (patient_id, emp_id, user_id, contact_id, encounter_id, device_id, order_id, ticket IDs, UUIDs, hashes). They are None even in tables about people. This differs from identifiers issued to a person by an outside authority or institution, such as SSN, medical record number, insurance member ID, bank account number, driver license or passport, which stay sensitive.
                        - Long numbers without a validated card detection: a 13-19 digit number that Presidio did not report as a validated CREDIT_CARD failed the card checksum. It is not a card number; classify it on its name and context (an order or reference number is None).
                        - Product and catalog attributes: dosage strength, route of administration, DEA schedule, packaging, size or color describe a product, not a patient or a diagnosis. They are None, not medical_information.
                        - Business locations: the city, address or region of a branch, store, office, facility or warehouse. Only a person's location is PII.
                    """,
                },
                {
                    "role": "user",
                    "content": """{"index": [0, 1], "columns": ["customer_name", "billing_address", "email_address", "card_number", "ssn", "order_id", "created_date"], "data": [["Sarah Martinez", "456 Oak Street, Austin TX 78701", "sarah.m@email.com", "4532 1234 5678 9010", "123-45-6789", "ORD-2024-1001", "2024-01-15"], ["Michael Chen", "789 Pine Ave, Seattle WA 98101", "mchen@work.com", "5105 1051 0510 5100", "987-65-4321", "ORD-2024-1002", "2024-01-16"]], "column_metadata": {'customer_name': {'col_name': 'customer_name', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '2500', 'avg_col_len': '18', 'max_col_len': '35'}, 'billing_address': {'col_name': 'billing_address', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '2450', 'avg_col_len': '42', 'max_col_len': '80'}, 'email_address': {'col_name': 'email_address', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '2500', 'avg_col_len': '22', 'max_col_len': '50'}, 'card_number': {'col_name': 'card_number', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '2100', 'avg_col_len': '19', 'max_col_len': '19'}, 'ssn': {'col_name': 'ssn', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '2500', 'avg_col_len': '11', 'max_col_len': '11'}, 'order_id': {'col_name': 'order_id', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '5000', 'avg_col_len': '14', 'max_col_len': '14'}, 'created_date': {'col_name': 'created_date', 'data_type': 'date', 'num_nulls': '0', 'distinct_count': '365', 'avg_col_len': '10', 'max_col_len': '10'}}}. 
                    
                    Presidio evidence per column (weigh it per rule 10; it is a signal, not ground truth):
                    - customer_name: moderate evidence: PERSON 18/20 values (NER/context hint)
                    - billing_address: moderate evidence: LOCATION 20/20 values (NER/context hint)
                    - email_address: strong evidence: EMAIL_ADDRESS 20/20 values (validated)
                    - card_number: strong evidence: CREDIT_CARD 20/20 values (validated)
                    - ssn: strong evidence: US_SSN 20/20 values (validated)
                    - order_id: no detections
                    - created_date: no detections""",
                },
                {
                    "role": "assistant",
                    "content": """{"table": "orders", "columns": ["customer_name", "billing_address", "email_address", "card_number", "ssn", "order_id", "created_date"], "column_contents": [{"classification": "pi", "type": "pii", "confidence": 0.97}, {"classification": "pi", "type": "pii", "confidence": 0.92}, {"classification": "pi", "type": "pii", "confidence": 0.95}, {"classification": "pi", "type": "pci", "confidence": 0.98}, {"classification": "pi", "type": "pii", "confidence": 0.98}, {"classification": "None", "type": "None", "confidence": 0.97}, {"classification": "None", "type": "None", "confidence": 0.96}]}""",
                },
                {
                    "role": "user",
                    "content": """{"index": [0, 1, 2], "columns": ["user_email", "ip_address", "session_token", "device_id", "login_timestamp", "page_views", "cart_total"], "data": [["john.doe@company.com", "203.0.113.45", "tk_a8f3e2b1c4d5", "dev_98765abcd", "2024-03-05 14:23:01", "12", "125.50"], ["jane.smith@email.net", "198.51.100.22", "tk_9d2f1e3c5b4a", "dev_54321fghi", "2024-03-05 15:10:42", "8", "89.99"], ["alex.wong@work.org", "192.0.2.15", "tk_b7e4d3a2c1f6", "dev_11223jklm", "2024-03-05 16:05:33", "5", "0.00"]], "column_metadata": {'user_email': {'col_name': 'user_email', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '15000', 'avg_col_len': '24', 'max_col_len': '50'}, 'ip_address': {'col_name': 'ip_address', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '8500', 'avg_col_len': '13', 'max_col_len': '15'}, 'session_token': {'col_name': 'session_token', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '50000', 'avg_col_len': '16', 'max_col_len': '16'}, 'device_id': {'col_name': 'device_id', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '12000', 'avg_col_len': '13', 'max_col_len': '13'}, 'login_timestamp': {'col_name': 'login_timestamp', 'data_type': 'timestamp', 'num_nulls': '0', 'distinct_count': '50000', 'avg_col_len': '19', 'max_col_len': '19'}, 'page_views': {'col_name': 'page_views', 'data_type': 'int', 'num_nulls': '0', 'distinct_count': '150', 'avg_col_len': '2', 'max_col_len': '3'}, 'cart_total': {'col_name': 'cart_total', 'data_type': 'decimal', 'num_nulls': '0', 'distinct_count': '2500', 'avg_col_len': '6', 'max_col_len': '8'}}}. 
                    
                    Presidio evidence per column (weigh it per rule 10; it is a signal, not ground truth):
                    - user_email: strong evidence: EMAIL_ADDRESS 20/20 values (validated)
                    - ip_address: strong evidence: IP_ADDRESS 20/20 values (validated)
                    - session_token: no detections
                    - device_id: no detections
                    - login_timestamp: no detections
                    - page_views: no detections
                    - cart_total: no detections""",
                },
                {
                    "role": "assistant",
                    "content": """{"table": "web_sessions", "columns": ["user_email", "ip_address", "session_token", "device_id", "login_timestamp", "page_views", "cart_total"], "column_contents": [{"classification": "pi", "type": "pii", "confidence": 0.96}, {"classification": "pi", "type": "pii", "confidence": 0.98}, {"classification": "None", "type": "None", "confidence": 0.6}, {"classification": "None", "type": "None", "confidence": 0.90}, {"classification": "None", "type": "None", "confidence": 0.94}, {"classification": "None", "type": "None", "confidence": 0.96}, {"classification": "None", "type": "None", "confidence": 0.95}]}""",
                },
                {
                    "role": "user",
                    "content": """{"index": [0, 1, 2], "columns": ["patient_full_name", "mrn", "diagnosis_code", "diagnosis_desc", "medication_orders", "physician_notes", "lab_results", "visit_date"], "data": [["Emily Rodriguez", "MRN-2024-8901", "E11.9", "Type 2 diabetes without complications", "Metformin 500mg BID", "Patient Emily Rodriguez reports improved glucose control. Continue current regimen.", "Glucose: 105 mg/dL, A1C: 6.2%", "2024-02-15"], ["Robert Johnson", "MRN-2024-8902", "I10", "Essential hypertension", "Lisinopril 10mg daily", "BP well controlled. Advised sodium reduction and exercise.", "BP: 128/82, HR: 72", "2024-02-16"], ["Maria Santos", "MRN-2024-8903", "J45.909", "Asthma, unspecified", "Albuterol inhaler PRN", "No recent exacerbations. Refill rescue inhaler.", "SpO2: 98%, Peak flow: 380 L/min", "2024-02-17"]], "column_metadata": {'patient_full_name': {'col_name': 'patient_full_name', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '8500', 'avg_col_len': '22', 'max_col_len': '45'}, 'mrn': {'col_name': 'mrn', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '8500', 'avg_col_len': '14', 'max_col_len': '14'}, 'diagnosis_code': {'col_name': 'diagnosis_code', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '450', 'avg_col_len': '6', 'max_col_len': '8'}, 'diagnosis_desc': {'col_name': 'diagnosis_desc', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '450', 'avg_col_len': '35', 'max_col_len': '100'}, 'medication_orders': {'col_name': 'medication_orders', 'data_type': 'string', 'num_nulls': '12', 'distinct_count': '1200', 'avg_col_len': '28', 'max_col_len': '150'}, 'physician_notes': {'col_name': 'physician_notes', 'data_type': 'string', 'num_nulls': '5', 'distinct_count': '8495', 'avg_col_len': '120', 'max_col_len': '500'}, 'lab_results': {'col_name': 'lab_results', 'data_type': 'string', 'num_nulls': '800', 'distinct_count': '5000', 'avg_col_len': '45', 'max_col_len': '200'}, 'visit_date': {'col_name': 'visit_date', 'data_type': 'date', 'num_nulls': '0', 'distinct_count': '365', 'avg_col_len': '10', 'max_col_len': '10'}}}. 
                    
                    Presidio evidence per column (weigh it per rule 10; it is a signal, not ground truth):
                    - patient_full_name: moderate evidence: PERSON 19/20 values (NER/context hint)
                    - mrn: strong evidence: MEDICAL_RECORD_NUMBER 20/20 values (pattern)
                    - diagnosis_code: strong evidence: ICD10_CODE 20/20 values (pattern)
                    - diagnosis_desc: no detections
                    - medication_orders: no detections
                    - physician_notes: moderate evidence: PERSON 7/20 values (NER/context hint, in free text)
                    - lab_results: no detections
                    - visit_date: no detections""",
                },
                {
                    "role": "assistant",
                    "content": """{"table": "patient_encounters", "columns": ["patient_full_name", "mrn", "diagnosis_code", "diagnosis_desc", "medication_orders", "physician_notes", "lab_results", "visit_date"], "column_contents": [{"classification": "pi", "type": "pii", "confidence": 0.97}, {"classification": "pi", "type": "pii", "confidence": 0.96}, {"classification": "medical_information", "type": "medical_information", "confidence": 0.94}, {"classification": "medical_information", "type": "medical_information", "confidence": 0.93}, {"classification": "medical_information", "type": "medical_information", "confidence": 0.90}, {"classification": "pi", "type": "phi", "confidence": 0.93}, {"classification": "medical_information", "type": "medical_information", "confidence": 0.91}, {"classification": "pi", "type": "pii", "confidence": 0.92}]}""",
                },
                {
                    "role": "user",
                    "content": """{"index": [0, 1, 2], "columns": ["customer_notes", "account_id", "state", "zip_code", "last_contact", "feedback_text", "internal_tags"], "data": [["Customer expressed interest in premium tier. Follow up in Q2. Contact: Sarah (sarah@email.com)", "ACC-89234", "CA", "94102", "2024-03-15", "The service was generally good but I had some issues with...", "high_value,needs_followup"], ["Resolved billing issue. Refund processed. Thanks!", "ACC-45677", "NY", "10001", "2024-03-14", "Great support team, very responsive and helpful with my problem!", "resolved,satisfied"], ["Initial consultation completed. Waiting for approval from legal team.", "ACC-12389", "TX", "78701", "2024-03-13", "I'm not sure if this is the right product for our needs. Would like more information about enterprise options and pricing for teams over 100 users. Can we schedule a demo?", "enterprise,demo_requested"]], "column_metadata": {'customer_notes': {'col_name': 'customer_notes', 'data_type': 'string', 'num_nulls': '150', 'distinct_count': '4500', 'avg_col_len': '180', 'max_col_len': '2000'}, 'account_id': {'col_name': 'account_id', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '5000', 'avg_col_len': '9', 'max_col_len': '10'}, 'state': {'col_name': 'state', 'data_type': 'string', 'num_nulls': '45', 'distinct_count': '50', 'avg_col_len': '2', 'max_col_len': '2'}, 'zip_code': {'col_name': 'zip_code', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '1200', 'avg_col_len': '5', 'max_col_len': '10'}, 'last_contact': {'col_name': 'last_contact', 'data_type': 'date', 'num_nulls': '10', 'distinct_count': '890', 'avg_col_len': '10', 'max_col_len': '10'}, 'feedback_text': {'col_name': 'feedback_text', 'data_type': 'string', 'num_nulls': '230', 'distinct_count': '4800', 'avg_col_len': '250', 'max_col_len': '5000'}, 'internal_tags': {'col_name': 'internal_tags', 'data_type': 'string', 'num_nulls': '500', 'distinct_count': '350', 'avg_col_len': '25', 'max_col_len': '100'}}}. 
                    
                    Presidio evidence per column (weigh it per rule 10; it is a signal, not ground truth):
                    - customer_notes: strong evidence: EMAIL_ADDRESS 2/20 values (validated); PERSON 3/20 values (NER/context hint, in free text)
                    - account_id: no detections
                    - state: no detections
                    - zip_code: no detections
                    - last_contact: no detections
                    - feedback_text: no detections
                    - internal_tags: no detections""",
                },
                {
                    "role": "assistant",
                    "content": """{"table": "customer_feedback", "columns": ["customer_notes", "account_id", "state", "zip_code", "last_contact", "feedback_text", "internal_tags"], "column_contents": [{"classification": "pi", "type": "pii", "confidence": 0.85}, {"classification": "None", "type": "None", "confidence": 0.85}, {"classification": "None", "type": "None", "confidence": 0.9}, {"classification": "pi", "type": "pii", "confidence": 0.70}, {"classification": "None", "type": "None", "confidence": 0.92}, {"classification": "None", "type": "None", "confidence": 0.40}, {"classification": "None", "type": "None", "confidence": 0.88}]}""",
                },
                {
                    "role": "user",
                    "content": """{"index": [0, 1, 2], "columns": ["drug_name", "dosage_strength", "route_admin", "indication_code", "therapeutic_class", "side_effect_notes", "approved_date"], "data": [["Metformin", "500mg", "oral", "E11", "Antidiabetic agent", "Gastrointestinal distress, lactic acidosis (rare)", "1995-12-29"], ["Lisinopril", "10mg", "oral", "I10", "ACE inhibitor", "Dry cough, hyperkalemia", "1987-03-20"], ["Omeprazole", "20mg", "oral", "K21", "Proton pump inhibitor", "Headache, nausea, vitamin B12 deficiency", "1989-09-28"]], "column_metadata": {'drug_name': {'col_name': 'drug_name', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '1500', 'avg_col_len': '14', 'max_col_len': '30'}, 'dosage_strength': {'col_name': 'dosage_strength', 'data_type': 'string', 'num_nulls': '10', 'distinct_count': '450', 'avg_col_len': '10', 'max_col_len': '20'}, 'route_admin': {'col_name': 'route_admin', 'data_type': 'string', 'num_nulls': '5', 'distinct_count': '8', 'avg_col_len': '6', 'max_col_len': '10'}, 'indication_code': {'col_name': 'indication_code', 'data_type': 'string', 'num_nulls': '50', 'distinct_count': '200', 'avg_col_len': '5', 'max_col_len': '8'}, 'therapeutic_class': {'col_name': 'therapeutic_class', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '50', 'avg_col_len': '25', 'max_col_len': '50'}, 'side_effect_notes': {'col_name': 'side_effect_notes', 'data_type': 'string', 'num_nulls': '150', 'distinct_count': '800', 'avg_col_len': '85', 'max_col_len': '300'}, 'approved_date': {'col_name': 'approved_date', 'data_type': 'date', 'num_nulls': '0', 'distinct_count': '1400', 'avg_col_len': '10', 'max_col_len': '10'}}}.

                    Presidio evidence per column (weigh it per rule 10; it is a signal, not ground truth):
                    - drug_name: weak evidence: PERSON 2/20 values (NER/context hint, below support)
                    - dosage_strength: no detections
                    - route_admin: no detections
                    - indication_code: strong evidence: ICD10_CODE 20/20 values (pattern)
                    - therapeutic_class: no detections
                    - side_effect_notes: no detections
                    - approved_date: no detections""",
                },
                {
                    "role": "assistant",
                    "content": """{"table": "drug_reference", "columns": ["drug_name", "dosage_strength", "route_admin", "indication_code", "therapeutic_class", "side_effect_notes", "approved_date"], "column_contents": [{"classification": "medical_information", "type": "medical_information", "confidence": 0.94}, {"classification": "None", "type": "None", "confidence": 0.92}, {"classification": "None", "type": "None", "confidence": 0.93}, {"classification": "medical_information", "type": "medical_information", "confidence": 0.90}, {"classification": "medical_information", "type": "medical_information", "confidence": 0.95}, {"classification": "medical_information", "type": "medical_information", "confidence": 0.88}, {"classification": "None", "type": "None", "confidence": 0.91}]}""",
                },
                {
                    "role": "user",
                    "content": """{"index": [0, 1, 2], "columns": ["product_name", "brand", "order_status", "sku", "vendor_website", "survey_id", "support_notes"], "data": [["Lincoln Desk Lamp", "Morgan & Finch", "SHIPPED", "A12.3", "https://www.example.com", "123456789", "Replacement shipped, no further action"], ["Ford Steel Water Bottle", "Ford Outdoor", "BACKORDR", "B45.1", "https://shop.example.org", "234567891", "Left voicemail re: delayed order"], ["Jordan Running Socks", "Jordan Athletic", "DELIVERED", "C07", "https://example.net", "345678912", "Warranty question, customer will call back"]], "column_metadata": {'product_name': {'col_name': 'product_name', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '4200', 'avg_col_len': '22', 'max_col_len': '60'}, 'brand': {'col_name': 'brand', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '310', 'avg_col_len': '14', 'max_col_len': '40'}, 'order_status': {'col_name': 'order_status', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '6', 'avg_col_len': '8', 'max_col_len': '9'}, 'sku': {'col_name': 'sku', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '4200', 'avg_col_len': '5', 'max_col_len': '8'}, 'vendor_website': {'col_name': 'vendor_website', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '310', 'avg_col_len': '24', 'max_col_len': '60'}, 'survey_id': {'col_name': 'survey_id', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '9000', 'avg_col_len': '9', 'max_col_len': '9'}, 'support_notes': {'col_name': 'support_notes', 'data_type': 'string', 'num_nulls': '0', 'distinct_count': '7000', 'avg_col_len': '70', 'max_col_len': '800'}}}.

                    Presidio evidence per column (weigh it per rule 10; it is a signal, not ground truth):
                    - product_name: weak evidence: PERSON 3/20 values (NER/context hint, below support)
                    - brand: moderate evidence: PERSON 9/20 values (NER/context hint)
                    - order_status: no detections
                    - sku: no detections
                    - vendor_website: moderate evidence: URL 20/20 values (NER/context hint)
                    - survey_id: weak evidence: AU_TFN 2/20 values (pattern, below support)
                    - support_notes: strong evidence: EMAIL_ADDRESS 1/20 values (validated); PERSON 2/20 values (NER/context hint, in free text)""",
                },
                {
                    "role": "assistant",
                    "content": """{"table": "product_orders", "columns": ["product_name", "brand", "order_status", "sku", "vendor_website", "survey_id", "support_notes"], "column_contents": [{"classification": "None", "type": "None", "confidence": 0.93}, {"classification": "None", "type": "None", "confidence": 0.9}, {"classification": "None", "type": "None", "confidence": 0.97}, {"classification": "None", "type": "None", "confidence": 0.95}, {"classification": "None", "type": "None", "confidence": 0.9}, {"classification": "None", "type": "None", "confidence": 0.85}, {"classification": "pi", "type": "pii", "confidence": 0.8}]}""",
                },
                {
                    "role": "user",
                    "content": self._build_pi_user_content(content, acro_content),
                },
            ]
        }

    def _build_pi_user_content(self, content: dict, acro_content: Any) -> str:
        lineage = content.pop("lineage", None)
        customer_ctx = content.pop("customer_context", None)
        evidence = format_pi_evidence(self.deterministic_results)
        base = f"{content} + {acro_content}."
        if evidence:
            base += (
                "\n\nPresidio evidence per column (weigh it per rule 10; it is a signal, "
                f"not ground truth):\n{evidence}"
            )
        if lineage:
            base += "\n\n" + _format_lineage_section(lineage)
        if customer_ctx:
            base += f"\n\nCustomer-provided context: {customer_ctx}"
        return base


class CommentNoDataPrompt(Prompt):
    """
    Prompt for generating metadata for tables and columns in Databricks.
    """

    def convert_to_comment_input(self) -> Dict[str, Any]:
        """
        Convert DataFrame to a dictionary format suitable for comment input.

        Returns:
            Dict[str, Any]: Dictionary containing table and column contents.
        """
        pandas_df = _as_pandas(self.df)
        if self.config.limit_prompt_based_on_cell_len:
            truncated_pandas_df = self.calculate_cell_length(pandas_df)
        else:
            truncated_pandas_df = pandas_df
        return {
            "table_name": self.full_table_name,
            "column_contents": truncated_pandas_df.to_dict(orient="split"),
        }

    def create_prompt_template(self) -> Dict[str, Any]:
        """
        Create a prompt template for generating metadata for tables and columns in Databricks.

        Returns:
            Dict[str, Any]: Dictionary containing the prompt template.
        """
        print("Creating comment prompt template with no data in comments...")
        content = self.prompt_content
        acro_content = self.config.acro_content
        style = getattr(self.config, "comment_style", "standard")
        length_guideline = COMMENT_STYLE_GUIDELINES.get(style, COMMENT_STYLE_GUIDELINES["standard"])["nodata"]
        retail_example, healthcare_example = self._get_nodata_fewshot_examples(style)
        return {
            "comment": [
                {
                    "role": "system",
                    "content": f"""Generate comprehensive metadata comments for Databricks tables and columns. Analyze all provided information (table name, column names, data samples, metadata statistics, acronyms) to create well-reasoned descriptions. **CRITICAL: Do NOT include any actual data values in your descriptions - this data may be sensitive.**

                    Response Format (MUST be valid JSON with arrays, not stringified arrays):
                    {{"table": "description", "columns": ["col1", "col2"], "column_contents": ["col1 desc", "col2 desc"]}}
                    
                    IMPORTANT: column_contents must be a JSON array [...], NOT a string containing an array.

                    Guidelines:
                    1. Scale comment length with information richness: {length_guideline}
                    2. Synthesize insights from: column name -> table context -> sample data patterns -> metadata statistics (WITHOUT citing specific values)
                    3. Unpack acronyms confidently. Note anomalies (e.g., unexpectedly low distinct counts, suspicious nulls, data type mismatches)
                    4. Use sample data to understand patterns/formats/types, but describe generically without quoting specific values
                    5. Use double quotes for strings. Escape apostrophes with '' (SQL style) for DDL compatibility
                    6. 'index' key is from Pandas to_dict() - ignore unless in 'columns' list
                    7. Return ONLY the JSON dictionary
                    8. Do not include example values in the comment ever.
                    9. If lineage information (upstream/downstream tables) is provided, use it to understand data provenance and inform your descriptions (e.g. note that a table is derived from specific sources).
                    10. Do NOT echo exact large numeric statistics from metadata (row counts, null counts like "5,435 nulls", large distinct counts, min/max values, specific date ranges). These go stale quickly. Instead describe what the statistic implies: "high cardinality suggesting uniqueness", "very few nulls", "moderate null rate", "mostly populated". Small structural numbers that reveal column semantics ARE appropriate (e.g. "2 distinct values indicating a boolean flag", "values 1-12 representing months"). Structural observations like formats, data types, and encoding patterns are always appropriate.
                    11. If table or column tags are provided, use them as context to inform your understanding of the data (e.g., a "domain: finance" tag helps you write a more domain-appropriate description), but do NOT list or echo tag names/values in the comment text. Tags are already visible in the catalog and repeating them adds no value.
                    12. Describe each column by its meaning, content, type, and format only -- NEVER by its ordinal position among the provided columns or the number of columns in the input. You may be given only a SUBSET (chunk) of the table's columns, so any column count you can infer is not the table's true column count. Never write phrases like "column N of M", "the Nth column", or "one of N columns". For a generic, placeholder, or low-information column (e.g. a sequentially named column with uniform single-value data), describe its data type, format, length, and observed data characteristics -- do not invent positional or count-based context to fill space. (This does not conflict with rule 10: semantic structural numbers like "2 distinct values indicating a boolean flag" remain appropriate; the column's position/index and the batch column count are not.)
                    13. SENTINEL / PLACEHOLDER VALUES: If the sample data for a column contains a value that is clearly a sentinel/placeholder rather than a real domain value -- e.g. a lone "_", "-", "N/A", "NA", "UNKNOWN", "null" (as text), "0000", or an empty-looking token sitting among otherwise meaningful values (like real country/OS/status codes) -- call it out explicitly in the comment and state its likely meaning (e.g. "the value '_' is a placeholder meaning 'unknown/not available', not a real country code"). This matters because downstream consumers (metric views, Genie) must handle such values specially (map to a label like 'unknown' and treat unmatched reference-code lookups as 'other'). Do NOT claim a column is "fully populated / no nulls" when a textual sentinel is in fact standing in for missing data -- describe the sentinel instead.
                    """,
                },
                {
                    "role": "user",
                    "content": """Content is here - {"table_name": "retail.transactions.daily_sales", "column_contents": {"index": [0,1,2], "columns": ["transaction_id", "sale_amount", "is_refund"], "data": [["TXN001", "49.99", "false"], ["TXN002", "125.00", "false"], ["TXN003", "89.50", "false"]], "column_metadata": {"transaction_id": {"col_name": "transaction_id", "data_type": "string", "num_nulls": "0", "distinct_count": "50000", "avg_col_len": "6", "max_col_len": "6"}, "sale_amount": {"col_name": "sale_amount", "data_type": "decimal", "num_nulls": "0", "distinct_count": "15000", "avg_col_len": "6", "max_col_len": "8"}, "is_refund": {"col_name": "is_refund", "data_type": "string", "num_nulls": "0", "distinct_count": "2", "avg_col_len": "5", "max_col_len": "5"}}}} and abbreviations and acronyms are here - {}""",
                },
                {"role": "assistant", "content": retail_example},
                {
                    "role": "user",
                    "content": """Content is here - {"table_name": "healthcare.clinical.patient_lab_results", "column_contents": {"index": [0,1,2,3], "columns": ["patient_mrn", "test_date", "test_code", "result_value", "ref_range_low", "ref_range_high", "abnormal_flag", "ordering_physician"], "data": [["MRN-2024-8901", "2024-03-15", "GLUC", "105", "70", "100", "H", "Dr. Smith"], ["MRN-2024-8902", "2024-03-15", "HBA1C", "6.2", "4.0", "5.6", "H", "Dr. Johnson"], ["MRN-2024-8903", "2024-03-16", "CHOL", "185", "125", "200", "N", "Dr. Smith"], ["MRN-2024-8904", "2024-03-16", "GLUC", "92", "70", "100", "N", "Dr. Williams"]], "column_metadata": {"patient_mrn": {"col_name": "patient_mrn", "data_type": "string", "num_nulls": "0", "distinct_count": "8500", "avg_col_len": "14", "max_col_len": "14"}, "test_date": {"col_name": "test_date", "data_type": "date", "num_nulls": "0", "distinct_count": "365", "avg_col_len": "10", "max_col_len": "10"}, "test_code": {"col_name": "test_code", "data_type": "string", "num_nulls": "0", "distinct_count": "250", "avg_col_len": "5", "max_col_len": "8"}, "result_value": {"col_name": "result_value", "data_type": "string", "num_nulls": "12", "distinct_count": "15000", "avg_col_len": "6", "max_col_len": "20"}, "ref_range_low": {"col_name": "ref_range_low", "data_type": "string", "num_nulls": "50", "distinct_count": "150", "avg_col_len": "4", "max_col_len": "6"}, "ref_range_high": {"col_name": "ref_range_high", "data_type": "string", "num_nulls": "50", "distinct_count": "150", "avg_col_len": "4", "max_col_len": "6"}, "abnormal_flag": {"col_name": "abnormal_flag", "data_type": "string", "num_nulls": "0", "distinct_count": "4", "avg_col_len": "1", "max_col_len": "2"}, "ordering_physician": {"col_name": "ordering_physician", "data_type": "string", "num_nulls": "5", "distinct_count": "45", "avg_col_len": "12", "max_col_len": "30"}}}} and abbreviations and acronyms are here - {"MRN - Medical Record Number", "GLUC - Glucose", "HBA1C - Hemoglobin A1C", "CHOL - Cholesterol"}""",
                },
                {"role": "assistant", "content": healthcare_example},
                {
                    "role": "user",
                    "content": self._build_nodata_user_content(content, acro_content),
                },
            ]
        }

    @staticmethod
    def _get_nodata_fewshot_examples(style: str):
        """Return (retail_example, healthcare_example) for the given comment style (no-data variant)."""
        if style == "concise":
            return _CONCISE_NODATA_RETAIL_EXAMPLE, _CONCISE_NODATA_HEALTHCARE_EXAMPLE
        if style == "detailed":
            return _DETAILED_NODATA_RETAIL_EXAMPLE, _DETAILED_NODATA_HEALTHCARE_EXAMPLE
        return (
            """{"table": "Daily retail transaction records tracking individual sales and refunds. Located in the retail catalog under transactions schema, indicating transactional operational data.", "columns": ["transaction_id", "sale_amount", "is_refund"], "column_contents": ["Unique transaction identifier following alphanumeric format with consistent length. No nulls with high cardinality indicating good uniqueness across the full dataset.", "Sale amount in decimal format representing transaction total with two decimal precision. High distinct count suggests diverse pricing, no nulls indicates required field.", "Refund flag stored as string rather than boolean data type. Metadata confirms 2 distinct values exist in full dataset. No nulls indicates system always populates this field."]}""",
            """{"table": "Clinical laboratory test results for patients, combining patient identifiers with test metadata, results, and ordering physician information. Located in healthcare.clinical schema indicating protected health information requiring appropriate access controls. The table structure supports multiple test types per patient over time, with reference ranges for result interpretation.", "columns": ["patient_mrn", "test_date", "test_code", "result_value", "ref_range_low", "ref_range_high", "abnormal_flag", "ordering_physician"], "column_contents": ["Medical Record Number serving as the patient identifier. Consistent 14-character format with high cardinality and no nulls, indicating strong data quality. Format suggests year-based record numbering.", "Date when the laboratory test was performed. Fully populated with a distinct count suggesting approximately daily testing activity over roughly a year. Consistent 10-character length indicates standard date format. Sample patterns show clustering of tests on same dates, typical for batch processing of lab orders.", "Standardized laboratory test code identifier for common clinical tests including glucose, hemoglobin A1C, and cholesterol measurements. Moderate number of distinct test types with variable length (5-8 characters) accommodating different coding standards. No nulls indicates required field for all lab orders.", "Numeric test result stored as string to accommodate diverse result formats across test types. High cardinality appropriate for continuous measurements. Contains a very small number of nulls which likely represent pending, cancelled, or failed tests - important for downstream processing to handle missing results. Variable length suggests accommodation of text qualifiers or complex results beyond simple numerics.", "Lower bound of the normal reference range for test interpretation. A small fraction of nulls correlate with potential gaps where tests may not have established reference ranges or use alternative interpretation methods. Moderate distinct count indicates reference ranges vary by test type and possibly by patient demographics. Consistent character lengths suggest standardized numeric formatting.", "Upper bound of the normal reference range. Mirrors the null pattern of 'ref_range_low', confirming these are paired values that should be populated or null together. Format provides context for result interpretation alongside lower bounds. Consistent character lengths with low bound suggests standardized numeric formatting.", "Result interpretation flag indicating whether values fall outside normal parameters. Single-character format with metadata indicating 4 distinct values (likely High, Low, Normal, and possibly Critical). Max length of 2 suggests occasional use of two-character codes. Zero nulls indicates this is a required calculated/derived field, essential for clinical decision support and alerts.", "Name of the physician who ordered the laboratory test. Very few nulls suggesting some tests may be ordered by non-physician providers, through automated standing orders, or via clinical protocols. Relatively low cardinality given the patient volume indicates a small practice, specialized facility, or limited provider network. Variable length accommodates different name formats and titles with professional prefixes."]}""",
        )

    @staticmethod
    def _build_nodata_user_content(content: dict, acro_content: Any) -> str:
        lineage = content.pop("lineage", None)
        customer_ctx = content.pop("customer_context", None)
        base = f"Content is here - {content} and abbreviations are here - {acro_content}"
        if customer_ctx:
            base += f"\n\nCustomer-provided context:\n{customer_ctx}"
        if lineage:
            base += "\n\n" + _format_lineage_section(lineage)
        return base


class DomainPrompt(Prompt):
    """
    Prompt for domain classification of tables.
    Domain classification is table-level only and uses metadata + column info.
    """

    def convert_to_comment_input(self) -> Dict[str, Any]:
        """
        Convert DataFrame to a dictionary format for domain classification.
        Includes table name, column names, and sample data.
        """
        pandas_df = _as_pandas(self.df)
        if self.config.limit_prompt_based_on_cell_len:
            truncated_pandas_df = self.calculate_cell_length(pandas_df)
        else:
            truncated_pandas_df = pandas_df
        return {
            "table_name": self.full_table_name,
            "column_contents": truncated_pandas_df.to_dict(orient="split"),
        }

    def create_prompt_template(self) -> Dict[str, Any]:
        """
        Create prompt template for domain classification.
        This is used to prepare data for the agent, not as a chat template.
        """
        content = self.prompt_content
        return {"domain": content}


class PromptFactory:
    """
    Factory class for creating prompts.
    """

    @staticmethod
    def create_prompt(config, df, full_table_name, table_context=None) -> Prompt:
        """
        Create a prompt based on the configuration.

        Args:
            config (Any): Configuration object.
            df (DataFrame): Spark DataFrame.
            full_table_name (str): Full table name in the format 'catalog.schema.table'.
            table_context (TableContext, optional): per-table memo shared by all
                chunk prompts of one table.

        Returns:
            Prompt: A prompt object.
        """
        args = (config, df, full_table_name, table_context)
        if config.mode == "comment" and config.allow_data_in_comments:
            return CommentPrompt(*args)
        if config.mode == "comment":
            return CommentNoDataPrompt(*args)
        if config.mode == "pi":
            return PIPrompt(*args)
        if config.mode == "domain":
            return DomainPrompt(*args)
        raise ValueError("Invalid mode. Use 'pi', 'comment', or 'domain'.")

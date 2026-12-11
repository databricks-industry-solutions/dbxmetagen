"""Processing utilities shared among modules."""

import csv
import os
import shutil
import re
from abc import ABC
from datetime import datetime
from typing import List, Dict, Any, Optional, Tuple
import logging
import nest_asyncio
import pandas as pd
from pydantic import BaseModel, Field, Extra, ValidationError, ConfigDict
from pydantic.dataclasses import dataclass
from pyspark.sql import DataFrame, SparkSession, Row
from pyspark.sql.functions import (
    col,
    struct,
    to_timestamp,
    current_timestamp,
    lit,
    when,
    sum as spark_sum,
    max as spark_max,
    concat_ws,
    collect_list,
    collect_set,
    udf,
    trim,
    split,
    expr,
    split_part,
    regexp_replace,
    base64,
    to_json,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    FloatType,
    DoubleType,
    BinaryType,
)
from openai import OpenAI
from openai.types.chat.chat_completion import (
    Choice,
    ChatCompletion,
    ChatCompletionMessage,
)
import pandas as pd

from grpc._channel import _InactiveRpcError, _MultiThreadedRendezvous
from dbxmetagen.config import MetadataConfig
from dbxmetagen.databricks_utils import quote_fqn
from dbxmetagen.table_filter import is_infrastructure_table
from dbxmetagen.sampling import determine_sampling_ratio
from dbxmetagen.prompts import Prompt, PIPrompt, CommentPrompt, PromptFactory, TableContext
from dbxmetagen.error_handling import exponential_backoff, validate_csv
from dbxmetagen.comment_summarizer import TableCommentSummarizer
from dbxmetagen.metadata_generator import (
    Response,
    PIResponse,
    CommentResponse,
    PIColumnContent,
    MetadataGeneratorFactory,
    PIIdentifier,
    MetadataGenerator,
    CommentGenerator,
)
from dbxmetagen.overrides import (
    override_metadata_from_csv,
    apply_overrides_with_joins,
    build_condition,
    get_override_column_set,
    load_override_data_for_table,
    get_join_conditions,
)
from dbxmetagen.user_utils import sanitize_user_identifier, get_current_user
from dbxmetagen.domain_classifier import load_domain_config, classify_table_domain

logging.basicConfig(
    level=logging.WARNING,
    format="%(asctime)s - %(name)s - %(levelname)s - %(funcName)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# Suppress verbose PySpark Connect logging to prevent GRPC stacktraces in notebooks
logging.getLogger("pyspark.sql.connect.client.logging").setLevel(logging.CRITICAL)


def extract_concise_error(error: Exception) -> str:
    """
    Extract a concise error message from an exception, removing JVM stacktraces.
    For tag policy violations, extracts just the relevant tag information.

    Args:
        error: The exception to extract the message from

    Returns:
        A concise error message string
    """
    error_str = str(error)
    if "INVALID_PARAMETER_VALUE" in error_str and "Tag value" in error_str:
        match = re.search(
            r"Tag value (\S+) is not an allowed value for tag policy key (\S+)",
            error_str,
        )
        if match:
            tag_value, tag_key = match.groups()
            return f"Tag policy violation: '{tag_key}' cannot be set to '{tag_value}'"
    return (
        error_str.split("JVM stacktrace:")[0].strip()
        if "JVM stacktrace:" in error_str
        else error_str
    )


class DDLGenerator(ABC):
    """DDLGenerator class."""

    def __init__(self):
        pass


class Input(BaseModel):
    """Input class."""

    ### Currently not implemented.
    model_config = ConfigDict(extra="forbid")

    table_name: str

    @classmethod
    def from_df(cls, df: DataFrame) -> Dict[str, Any]:
        """From DataFrame class."""
        return {
            "table_name": f"{catalog_name}.{schema_name}.{table_name}",
            "column_contents": cls.df.toPandas().to_dict(orient="list"),
        }


def tag_table(table_name: str, tags: Dict[str, str]) -> None:
    """
    Tags a table with the provided tags.

    Args:
        table_name (str): The name of the table to tag.
        tags (Dict[str, str]): A dictionary of tags to apply to the table.
    """
    spark = SparkSession.builder.getOrCreate()
    for key, value in tags.items():
        spark.sql(f"ALTER TABLE {table_name} SET TBLPROPERTIES ('{key}' = '{value}');")


def write_to_log_table(log_data: Dict[str, Any], log_table_name: str) -> None:
    """
    Writes log data to a specified log table.

    Args:
        log_data (Dict[str, Any]): The log data to write.
        log_table_name (str): The name of the log table.
    """
    spark = SparkSession.builder.getOrCreate()

    # Ensure apply_ddl is a boolean to match existing table schema
    if "apply_ddl" in log_data:
        val = log_data["apply_ddl"]
        if isinstance(val, str):
            log_data["apply_ddl"] = val.lower() == "true"
        elif not isinstance(val, bool):
            log_data["apply_ddl"] = bool(val)

    log_df = spark.createDataFrame([log_data])

    # APPEND: Write caller-provided log rows to the specified Delta log table.
    # This is a generic append used by multiple callers (metadata generation,
    # domain classification, etc.). mergeSchema=true handles schema evolution
    # as new fields are added over time.
    # WHY: Append-only preserves the full history of all runs. Downstream
    # consumers (KB builder, ontology, etc.) use a latest-per-table window
    # query to read only the most recent entry.
    # TRADEOFFS: Append-only means the table grows with every re-run. Old
    # entries remain for auditability. A MERGE-by-table_name would reduce size
    # but would lose the ability to compare generations across runs.
    log_df.write.format("delta").option("mergeSchema", "true").mode(
        "append"
    ).saveAsTable(log_table_name)


def count_df_columns(df: DataFrame) -> int:
    """
    Count the number of columns in a spark dataframe and return.
    """
    return len(df.columns)


def chunk_column_names(columns: List[str], columns_per_call: int = 5) -> List[List[str]]:
    """Split column names into consecutive groups of ``columns_per_call``."""
    per_call = max(1, int(columns_per_call))
    columns = list(columns)
    return [columns[i:i + per_call] for i in range(0, len(columns), per_call)]


def chunk_df(df: DataFrame, columns_per_call: int = 5) -> List[DataFrame]:
    """
    Splits a DataFrame into multiple DataFrames, each containing a specified number of columns.

    Args:
        df (DataFrame): The input DataFrame to split.
        columns_per_chunk (int, optional): The number of columns per chunk. Defaults to 10.

    Returns:
        List[DataFrame]: A list of DataFrames, each containing a subset of the original columns.
    """
    col_names = df.columns
    n_cols = count_df_columns(df)
    num_chunks = (n_cols + columns_per_call - 1) // columns_per_call

    dataframes = []
    for i in range(num_chunks):
        chunk_col_names = col_names[i * columns_per_call : (i + 1) * columns_per_call]
        chunk_df_var = df.select(chunk_col_names)
        dataframes.append(chunk_df_var)

    return dataframes


def get_extended_metadata_for_column(config, table_name, column_name):
    """Get extended metadata for a column.

    Returns None when federation_mode is enabled since DESCRIBE EXTENDED
    is not supported on federated tables.
    """
    if getattr(config, "federation_mode", False):
        return None
    spark = SparkSession.builder.getOrCreate()
    fq = quote_fqn(f"{config.catalog_name}.{config.schema_name}.{table_name}")
    query = f"""DESCRIBE EXTENDED {fq} `{column_name}`;"""
    return spark.sql(query)


def get_column_types_from_describe(spark: SparkSession, full_table_name: str) -> dict:
    """
    Get column names and types using DESCRIBE TABLE.
    This works even when df.schema fails (e.g., VARIANT type in Spark Connect).

    Returns:
        dict: {column_name: data_type_string}
    """
    describe_df = spark.sql(f"DESCRIBE TABLE {quote_fqn(full_table_name)}")
    columns = {}
    for row in describe_df.collect():
        col_name = row["col_name"]
        # Skip partition info and other metadata rows
        if col_name and not col_name.startswith("#") and col_name != "":
            data_type = row["data_type"]
            if data_type:  # Skip empty type rows
                columns[col_name] = data_type.upper()
    return columns


def prefetch_column_types(spark: SparkSession, table_names: list, max_workers: int = 16) -> dict:
    """Pre-fetch column types for all tables in parallel via ThreadPoolExecutor.

    Returns:
        dict: {full_table_name: {col_name: data_type}} cache
    """
    from concurrent.futures import ThreadPoolExecutor, as_completed

    cache: dict = {}
    if not table_names:
        return cache

    def _describe(tbl):
        return tbl, get_column_types_from_describe(spark, tbl)

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = {pool.submit(_describe, t): t for t in table_names}
        for f in as_completed(futures):
            tbl = futures[f]
            try:
                _, types = f.result()
                cache[tbl] = types
            except Exception as e:
                logger.warning("prefetch_column_types: failed for %s: %s", tbl, e)

    logger.info("prefetch_column_types: cached %d / %d tables", len(cache), len(table_names))
    return cache


def read_table_with_type_conversion(
    spark: SparkSession, full_table_name: str
) -> DataFrame:
    """
    Read a table with automatic conversion of special types (BINARY, VARIANT,
    TIMESTAMP, VOID). Uses SQL-based approach to handle VARIANT types which fail in
    Spark Connect schema access.

    Args:
        spark: SparkSession
        full_table_name: Full table name (catalog.schema.table)

    Returns:
        DataFrame with BINARY/VARIANT columns converted to strings
    """
    if full_table_name in _column_types_cache:
        column_types = _column_types_cache[full_table_name]
    else:
        column_types = get_column_types_from_describe(spark, full_table_name)

    # Build SELECT expressions with type conversions
    select_exprs = []
    has_special_types = False

    for col_name, col_type in column_types.items():
        if col_type == "BINARY":
            # Convert BINARY to base64 string, truncated to 50 chars (enough for LLM identification)
            logger.debug(
                f"Converting BINARY column '{col_name}' to base64 string (truncated)"
            )
            select_exprs.append(f"substr(base64(`{col_name}`), 1, 50) AS `{col_name}`")
            has_special_types = True
        elif col_type == "VARIANT":
            # Convert VARIANT to JSON string using to_json()
            logger.debug(
                f"Converting VARIANT column '{col_name}' to JSON string using to_json()"
            )
            select_exprs.append(f"to_json(`{col_name}`) AS `{col_name}`")
            has_special_types = True
        elif col_type.upper().startswith("TIMESTAMP"):
            # Convert TIMESTAMP to string to avoid Arrow overflow on out-of-range dates (e.g., 9999-12-31)
            logger.debug(f"Converting TIMESTAMP column '{col_name}' to string")
            select_exprs.append(f"CAST(`{col_name}` AS STRING) AS `{col_name}`")
            has_special_types = True
        elif col_type.upper() in ("VOID", "NULL"):
            # A VOID column (e.g. created from an all-NULL CTAS column) holds only NULLs.
            # On classic runtimes, scanning one can fail inside Spark with
            # INTERNAL_ERROR_ATTRIBUTE_NOT_FOUND, even for a plain LIMIT, which made the
            # whole table fail. Select a typed NULL literal instead: identical values,
            # and the column is never scanned.
            logger.debug(f"Selecting VOID column '{col_name}' as a NULL literal")
            select_exprs.append(f"CAST(NULL AS STRING) AS `{col_name}`")
            has_special_types = True
        else:
            select_exprs.append(f"`{col_name}`")

    # Always read via quoted SQL. `spark.read.table(name)` parses the identifier
    # through the same parseTableIdentifier path as spark.table(), so a special
    # char in a segment (e.g. `$` in a federated `tbl$raw`) raises
    # PARSE_SYNTAX_ERROR -- which the caller catches and turns into a silent skip
    # (MG-22). A backtick-quoted `SELECT * FROM {fqn}` is parse-safe for any legal
    # identifier, so both branches go through it.
    if has_special_types:
        select_clause = ", ".join(select_exprs)
    else:
        select_clause = "*"
    query = f"SELECT {select_clause} FROM {quote_fqn(full_table_name)}"
    return spark.sql(query)


def convert_special_types_to_string(df: DataFrame) -> DataFrame:
    """
    Convert BINARY and VARIANT columns to string format for processing.

    Note: For tables with VARIANT columns in Spark Connect (serverless), use
    read_table_with_type_conversion() instead, as df.schema access will fail.

    - BINARY columns are encoded as base64 strings
    - VARIANT columns are converted to JSON strings

    Args:
        df (DataFrame): The DataFrame to convert.

    Returns:
        DataFrame: DataFrame with BINARY and VARIANT columns converted to strings.
    """
    try:
        schema_fields = df.schema.fields
    except Exception as e:
        # Schema access can fail with VARIANT types in Spark Connect
        logger.warning(
            f"Could not access DataFrame schema ({e}). "
            "Special types may not be converted. Use read_table_with_type_conversion() instead."
        )
        return df

    for field in schema_fields:
        col_name = field.name
        col_type = field.dataType

        # Handle BINARY type - encode as base64, truncated to 50 chars (enough for LLM identification)
        if isinstance(col_type, BinaryType):
            logger.debug(
                f"Converting BINARY column '{col_name}' to base64 string (truncated)"
            )
            df = df.withColumn(col_name, expr(f"substr(base64(`{col_name}`), 1, 50)"))

        # Handle VARIANT type - convert to JSON string using to_json()
        # VARIANT type can be represented multiple ways in schema
        else:
            type_str = str(col_type).upper()
            type_class = type(col_type).__name__.upper()
            if (
                "VARIANT" in type_str
                or "VARIANT" in type_class
                or "UNPARSED" in type_str
                or "UNPARSED" in type_class
            ):
                logger.warning(
                    f"Converting VARIANT column '{col_name}' (type: {col_type}) to JSON string using to_json()"
                )
                df = df.withColumn(col_name, to_json(col(col_name)))

    return df


def sample_df(
    df: DataFrame, nrows: int, sample_size: int = 5, federation_mode: bool = False,
) -> DataFrame:
    """
    Sample dataframe to a given size and filter out rows with lots of nulls.

    Note: Special data types (BINARY, VARIANT) should be converted before calling this function
    via convert_special_types_to_string() in get_generated_metadata_data_aware().

    Args:
        df (DataFrame): The DataFrame to be analyzed.
        nrows (int): number of rows in dataframe
        sample_size (int): The number of rows to sample.
        federation_mode (bool): If True, use LIMIT instead of df.sample()
            because .sample() does not push down through JDBC and would
            pull the entire remote table into Spark.

    Returns:
        DataFrame: A DataFrame with columns to generate metadata for.
    """
    if federation_mode or nrows < sample_size:
        return df.limit(sample_size)

    larger_sample = sample_size * 100
    sampling_ratio = determine_sampling_ratio(nrows, larger_sample)
    sampled_df = df.sample(withReplacement=False, fraction=sampling_ratio)
    try:
        null_counts_per_row = sampled_df.withColumn(
            "null_count",
            sum(when(col(c).isNull(), 1).otherwise(0) for c in sampled_df.columns),
        )
        threshold = max(1, len(sampled_df.columns) // 2)
        filtered_df = null_counts_per_row.filter(col("null_count") < threshold).drop(
            "null_count"
        )
        result_rows = filtered_df.count()
    except Exception as e:
        logger.warning("Null-filter failed (%s), falling back to unfiltered sample", e)
        return sampled_df.limit(sample_size)

    if result_rows < sample_size:
        logger.warning(
            "Not enough non-NULL rows, returning available rows, despite large proportion of NULLs. Result rows: %s vs sample size: %s",
            result_rows,
            sample_size,
        )
        return df.limit(sample_size)

    logger.info(f"Filtering {result_rows} result rows down to {sample_size} rows...")
    return filtered_df.limit(sample_size)


# Pool of candidate rows pulled to the driver once per table. The pool only has
# to hold enough rows for every chunk to find sample_size mostly-non-null rows,
# so it is sample_size*20 rows, capped by a cell budget for wide tables (strings
# are also length-capped in Spark first). With cell truncation disabled, cells
# are unbounded, so the pool stays minimal.
_SAMPLE_POOL_CELL_BUDGET = 50_000
_SAMPLE_POOL_FACTOR = 20


def _sample_pool_rows(sample_size: int, ncols: int, cells_capped: bool = True) -> int:
    floor = sample_size * 5
    if not cells_capped:
        return floor
    return min(sample_size * _SAMPLE_POOL_FACTOR,
               max(floor, _SAMPLE_POOL_CELL_BUDGET // max(ncols, 1)))


def _cap_string_columns(df: DataFrame, char_cap: int) -> DataFrame:
    """Truncate string columns in Spark before collecting, to bound transfer size.

    The prompt applies its own (tighter) word/char truncation later, so a cap well
    above that limit doesn't change prompt content. Falls back to the untouched
    DataFrame if the schema can't be read.
    """
    try:
        dtypes = df.dtypes
    except Exception as e:  # noqa: BLE001 -- truncation is only an optimisation
        logger.debug("Skipping pre-collect string truncation: %s", e)
        return df
    if not any(t == "string" for _, t in dtypes):
        return df
    exprs = [
        expr(f"substring(`{c.replace('`', '``')}`, 1, {int(char_cap)}) AS `{c.replace('`', '``')}`")
        if t == "string" else col(f"`{c.replace('`', '``')}`")
        for c, t in dtypes
    ]
    return df.select(*exprs)


def _collect_object_pdf(df: DataFrame, columns: List[str]) -> pd.DataFrame:
    """Collect rows into an object-dtype pandas frame, preserving Python values.

    ``toPandas()`` turns an integer column containing any null into float64, so a
    whole-table pool would render ids as ``123.0`` (and lose precision above
    2**53) even for chunks whose chosen rows have no nulls. Collecting Rows keeps
    ints exact; values then format the same as the old per-chunk ``toPandas()``
    of null-free rows.
    """
    rows = df.collect()
    return pd.DataFrame([tuple(r) for r in rows], columns=columns, dtype=object)


def sample_table_pdf(
    df: DataFrame, nrows: int, config: MetadataConfig,
) -> pd.DataFrame:
    """Pull one pool of sample rows for ALL columns of a table, as pandas.

    Replaces per-chunk Spark sampling: the old path ran a random sample plus a
    null-filter count() and a toPandas() for every column chunk, each of which
    re-scanned the source table. This runs a single collect per table; the
    per-chunk null filtering is then done in pandas by ``select_chunk_rows``.

    Federation mode (and tables smaller than the sample) use LIMIT, as before:
    ``sample()`` does not push down through JDBC.
    """
    sample_size = int(config.sample_size)
    columns = list(df.columns)
    if sample_size <= 0:
        return pd.DataFrame(columns=columns)

    cells_capped = bool(getattr(config, "limit_prompt_based_on_cell_len", False))
    if cells_capped:
        word_limit = int(getattr(config, "word_limit_per_cell", 100))
        # 2x the prompt's own char limit: enough headroom that the later word
        # truncation sees the same leading words.
        df = _cap_string_columns(df, 2 * word_limit * 10)

    if getattr(config, "federation_mode", False) or nrows < sample_size:
        return _collect_object_pdf(df.limit(sample_size), columns)

    pool_rows = _sample_pool_rows(sample_size, len(columns), cells_capped)
    # Size the Bernoulli fraction to the pool (with 20% headroom) so the sample is
    # spread over the whole table and limit() only trims the overflow, rather than
    # keeping just the first partitions of a much larger sample.
    fraction = determine_sampling_ratio(nrows, int(pool_rows * 1.2))
    try:
        pool = _collect_object_pdf(
            df.sample(withReplacement=False, fraction=fraction).limit(pool_rows), columns
        )
    except Exception as e:  # noqa: BLE001 -- mirror old sample_df fallback
        logger.warning("Sample pool collect failed (%s); falling back to first rows", e)
        return _collect_object_pdf(df.limit(sample_size), columns)
    if len(pool) < sample_size:
        # Random sample came back short (small table / unlucky draw): mirror the
        # old fallback of taking the first rows.
        logger.warning(
            "Sample pool has %d rows (< %d); using first rows instead", len(pool), sample_size,
        )
        return _collect_object_pdf(df.limit(sample_size), columns)
    return pool


def select_chunk_rows(
    pool: pd.DataFrame, chunk_columns: List[str], sample_size: int,
) -> pd.DataFrame:
    """Pick up to ``sample_size`` rows for one column chunk from the table pool.

    Same rule as the old per-chunk Spark filter: prefer rows where fewer than
    half of the chunk's columns are null; if too few qualify, fall back to the
    first rows regardless of nulls.
    """
    sub = pool[list(chunk_columns)]
    if sample_size <= 0:
        return sub.head(0).copy()
    threshold = max(1, len(chunk_columns) // 2)
    # Count only real nulls (None), like Spark isNull(): a NaN double is a value.
    null_counts = sub.apply(lambda c: c.map(lambda v: v is None)).sum(axis=1)
    filtered = sub[null_counts < threshold]
    if len(filtered) < sample_size:
        if len(sub) > sample_size:
            logger.warning(
                "Not enough non-NULL rows, returning available rows, despite large "
                "proportion of NULLs. Result rows: %s vs sample size: %s",
                len(filtered), sample_size,
            )
        return sub.head(sample_size).reset_index(drop=True)
    return filtered.head(sample_size).reset_index(drop=True)


def append_table_row(
    rows: List[Row],
    full_table_name: str,
    response: Dict[str, Any],
    tokenized_full_table_name: str,
) -> List[Row]:
    """
    Appends a table row to the list of rows.

    Args:
        rows (List[Row]): The list of rows to append to.
        full_table_name (str): The full name of the table.
        response (Dict[str, Any]): The response dictionary containing table information.

    Returns:
        List[Row]: The updated list of rows with the new table row appended.
    """
    row = Row(
        table=full_table_name,
        tokenized_table=tokenized_full_table_name,
        ddl_type="table",
        column_name="None",
        column_content=str(
            response.table
        ),  # Ensure string type for serverless compatibility
    )
    rows.append(row)
    return rows


def append_domain_table_row(
    rows: List[Row],
    full_table_name: str,
    domain_result: Dict[str, Any],
    tokenized_full_table_name: str,
) -> List[Row]:
    """
    Appends a domain classification row to the list of rows.

    Args:
        rows (List[Row]): The list of rows to append to.
        full_table_name (str): The full name of the table.
        domain_result (Dict[str, Any]): The domain classification result.
        tokenized_full_table_name (str): The tokenized table name.

    Returns:
        List[Row]: The updated list of rows with the new domain row appended.
    """
    domain_comment = (
        f"Domain: {domain_result['domain']}"
        + (
            f" | Subdomain: {domain_result['subdomain']}"
            if domain_result.get("subdomain")
            else ""
        )
        + f" | Confidence: {domain_result['confidence']:.2f}"
        + f" | Reasoning: {domain_result['reasoning']}"
    )

    row = Row(
        table=full_table_name,
        tokenized_table=tokenized_full_table_name,
        ddl_type="table",
        column_name="None",
        column_content=domain_comment,
        domain=domain_result["domain"],
        subdomain=domain_result.get("subdomain", "None"),
        confidence=float(domain_result["confidence"]),
        recommended_domain=domain_result.get("recommended_domain", "None"),
        recommended_subdomain=domain_result.get("recommended_subdomain", "None"),
        reasoning=domain_result["reasoning"],
        metadata_summary=domain_result["metadata_summary"],
    )
    rows.append(row)
    return rows


def _resolve_column_content_pairs(response, full_table_name, source_columns):
    """
    Decide which (column_name, column_content) pairs to write for one LLM response.

    Returns a list of ``(column_name, content)`` tuples, or ``None`` to signal an
    unrecoverable mismatch (the caller must then write nothing for this response/chunk).

    Both ``response.columns`` and ``response.column_contents`` are model output; neither
    carries a column name of its own, so historically they were paired by POSITION -- a
    single duplicated/dropped entry silently misaligned the whole table (issue #194).

    Behavior:
    - **Refuse** (return ``None``) when the two model lists differ in length, or when
      ``response.columns`` contains a duplicate name. In either case the association between
      a returned name and its content is not recoverable, so any pairing is a guess.
    - When ``source_columns`` (the chunk's REAL table column names) is known, resolve each
      description to a real column BY NAME (case-insensitive, trimmed): skip names the model
      invented (phantom) and report real columns the model left undescribed.
    - When ``source_columns`` is falsy (direct callers / unit tests), fall back to positional
      pairing over the equal-length lists (backward compatible for the happy path).
    """
    returned_names = list(response.columns)
    contents = list(response.column_contents)

    if len(returned_names) != len(contents):
        logger.error(
            "Column/description count mismatch for %s: model returned %d column name(s) but "
            "%d description(s). Refusing to assign by position (would misalign the table); "
            "wrote no column metadata for this chunk. Re-run to fill it.",
            full_table_name, len(returned_names), len(contents),
        )
        return None

    if len(set(returned_names)) != len(returned_names):
        dupes = sorted({n for n in returned_names if returned_names.count(n) > 1})
        logger.error(
            "Duplicate returned column name(s) %s for %s: ambiguous name->description "
            "mapping. Wrote no column metadata for this chunk. Re-run to fill it.",
            dupes, full_table_name,
        )
        return None

    # Safe now (equal length, unique names): the response's own name -> content map.
    content_by_name = dict(zip(returned_names, contents))

    if not source_columns:
        # No ground-truth column names available: preserve legacy positional pairing.
        return list(zip(returned_names, contents))

    # Resolve against the real table columns BY NAME (case-insensitive, trimmed).
    returned_by_norm = {str(n).strip().lower(): n for n in returned_names}
    real_norms = {str(c).strip().lower() for c in source_columns}

    pairs = []
    undescribed = []
    for real_col in source_columns:
        matched_name = returned_by_norm.get(str(real_col).strip().lower())
        if matched_name is None:
            undescribed.append(real_col)
            continue
        pairs.append((real_col, content_by_name[matched_name]))

    phantom = [n for n in returned_names if str(n).strip().lower() not in real_norms]

    if undescribed:
        logger.warning(
            "%s: %d column(s) received no description from the model and were left "
            "undocumented: %s. Re-run to fill them.",
            full_table_name, len(undescribed), undescribed,
        )
    if phantom:
        logger.error(
            "%s: model returned %d name(s) that are not columns of the table: %s. "
            "Discarded (not written).",
            full_table_name, len(phantom), phantom,
        )

    return pairs


# Key under which process_and_add_ddl() returns a table's column coverage in its result
# dict, for generate_and_persist_metadata() to report dropped columns in
# table_processing_log (same pattern as "ddl_results").
_COLUMN_COVERAGE_KEY = "_column_coverage"

# Cap on how many missing column names go into the log row (counts are always exact).
_MAX_MISSING_COLUMNS_LOGGED = 100


def _new_column_coverage() -> Dict[str, Any]:
    """Empty accumulator for ``append_column_rows(..., coverage=...)``."""
    return {"expected": 0, "written": 0, "refused_chunks": 0, "missing": []}


def _record_column_coverage(coverage, source_columns, pairs) -> None:
    """Add one chunk's outcome to *coverage*. ``pairs is None`` means the chunk was refused."""
    source_columns = list(source_columns)
    coverage["expected"] += len(source_columns)
    if pairs is None:
        coverage["refused_chunks"] += 1
        coverage["missing"].extend(source_columns)
        return
    written = {str(name).strip().lower() for name, _ in pairs}
    coverage["written"] += len(pairs)
    coverage["missing"].extend(
        c for c in source_columns if str(c).strip().lower() not in written
    )


def _apply_column_coverage(status: str, log_dict: Dict[str, Any], coverage) -> str:
    """Add coverage fields to *log_dict* and return the (possibly downgraded) status.

    A table where some columns got no metadata (malformed model output) used to log the
    same status as a full success. Now it logs ``Partial success - ...`` plus
    ``columns_expected`` / ``columns_missing`` / ``missing_columns`` so users can alert on it.
    The job itself still succeeds: the rest of the table's metadata is good.
    """
    if not coverage or not coverage.get("expected"):
        return status
    missing = coverage["missing"]
    log_dict["columns_expected"] = int(coverage["expected"])
    log_dict["columns_missing"] = len(missing)
    shown = missing[:_MAX_MISSING_COLUMNS_LOGGED]
    names = ", ".join(str(c) for c in shown)
    if len(missing) > len(shown):
        names += f", ... (+{len(missing) - len(shown)} more)"
    log_dict["missing_columns"] = names
    if not missing:
        return status
    if coverage.get("refused_chunks"):
        cause = f"malformed model output in {coverage['refused_chunks']} chunk(s)"
    else:
        cause = "model left them undescribed"
    gap = (
        f"Partial success - {len(missing)} of {coverage['expected']} columns got no "
        f"metadata ({cause}); re-run the table to fill them"
    )
    if status.startswith("Partial success - "):
        return f"{gap}; {status[len('Partial success - '):]}"
    return gap


def append_column_rows(
    config: MetadataConfig,
    rows: List[Row],
    full_table_name: str,
    response: Dict[str, Any],
    tokenized_full_table_name: str,
    coverage: Optional[Dict[str, Any]] = None,
) -> List[Row]:
    """
    Appends column rows to the list of rows.

    Args:
        rows (List[Row]): The list of rows to append to.
        full_table_name (str): The full name of the table.
        response (Dict[str, Any]): The response dictionary containing column information.
        coverage: Optional accumulator (see ``_new_column_coverage``). When given and the
            response carries its chunk's real column names, records how many of them got
            metadata, so a silently dropped chunk can be surfaced in table_processing_log.

    Returns:
        List[Row]: The updated list of rows with the new column rows appended.
    """
    # Parse presidio results for PI mode
    presidio_map = {}
    if (
        config.mode == "pi"
        and hasattr(response, "presidio_results")
        and response.presidio_results
    ):
        try:
            import json

            # Security: Log only metadata, not actual presidio results (may reference sensitive data)
            presidio_data = json.loads(response.presidio_results)
            num_results = len(presidio_data.get("deterministic_results", []))
            logger.debug(f"Parsing presidio_results with {num_results} column results")

            for result in presidio_data.get("deterministic_results", []):
                col = result.get("column")
                presidio_map[col] = json.dumps(result)
            logger.info(f"Mapped presidio results for {len(presidio_map)} columns")
        except Exception as e:
            # Security: Do not log raw presidio data
            logger.error(f"Failed to parse presidio results: {e}")
            logger.debug("Presidio parsing error details: %s", str(e)[:200])

    source_columns = getattr(response, "_source_columns", None)
    pairs = _resolve_column_content_pairs(response, full_table_name, source_columns)
    if coverage is not None and source_columns:
        _record_column_coverage(coverage, source_columns, pairs)
    if pairs is None:
        # Unrecoverable mismatch (see _resolve_column_content_pairs): write nothing for this
        # chunk rather than misassign. Chunking makes this cost one chunk, not the whole table.
        return rows

    for i, (column_name, column_content) in enumerate(pairs):
        if (
            isinstance(column_content, dict)
            or isinstance(column_content, PIColumnContent)
        ) and config.mode == "pi":
            if isinstance(column_content, PIColumnContent):
                column_content = column_content.model_dump()

            # Add presidio results for this column
            presidio_results = presidio_map.get(column_name, None)

            row = Row(
                table=full_table_name,
                tokenized_table=tokenized_full_table_name,
                ddl_type="column",
                column_name=column_name,
                classification=column_content.get("classification"),
                type=column_content.get("type"),
                confidence=column_content.get("confidence"),
                presidio_results=presidio_results,
            )
        elif isinstance(column_content, str) and config.mode == "comment":
            row = Row(
                table=full_table_name,
                tokenized_table=tokenized_full_table_name,
                ddl_type="column",
                column_name=column_name,
                column_content=column_content,
            )
        else:
            raise ValueError(
                f"Invalid column contents type: {type(column_content)} for column {column_name}"
            )
        rows.append(row)
    return rows


def append_override_row(
    rows: List[Row],
    full_table_name: str,
    tokenized_full_table_name: str,
    col_name: str,
    values: dict,
    config: MetadataConfig,
) -> List[Row]:
    """Create a synthetic Row for an overridden column (pre-LLM injection)."""
    if config.mode == "comment":
        row = Row(
            table=full_table_name,
            tokenized_table=tokenized_full_table_name,
            ddl_type="column",
            column_name=col_name,
            column_content=values.get("comment", ""),
        )
    elif config.mode == "pi":
        row = Row(
            table=full_table_name,
            tokenized_table=tokenized_full_table_name,
            ddl_type="column",
            column_name=col_name,
            classification=values.get("classification", "None"),
            type=values.get("type", "None"),
            confidence=1.0,
            presidio_results=None,
        )
    else:
        return rows
    rows.append(row)
    return rows


def define_row_schema(config):
    """
    Defines the schema for the row DataFrame.

    Args:
        config (MetadataConfig): The configuration object.

    Returns:
        StructType: The schema for the row DataFrame.
    """
    df_schema = None
    if config.mode == "pi":
        df_schema = StructType(
            [
                StructField("table", StringType(), True),
                StructField("tokenized_table", StringType(), True),
                StructField("ddl_type", StringType(), True),
                StructField("column_name", StringType(), True),
                StructField("classification", StringType(), True),
                StructField("type", StringType(), True),
                StructField("confidence", DoubleType(), True),
                StructField("presidio_results", StringType(), True),
            ]
        )
    elif config.mode == "comment":
        df_schema = StructType(
            [
                StructField("table", StringType(), True),
                StructField("tokenized_table", StringType(), True),
                StructField("ddl_type", StringType(), True),
                StructField("column_name", StringType(), True),
                StructField("column_content", StringType(), True),
            ]
        )
    elif config.mode == "domain":
        df_schema = StructType(
            [
                StructField("table", StringType(), True),
                StructField("tokenized_table", StringType(), True),
                StructField("ddl_type", StringType(), True),
                StructField("column_name", StringType(), True),
                StructField("column_content", StringType(), True),
                StructField("domain", StringType(), True),
                StructField("subdomain", StringType(), True),
                StructField("confidence", StringType(), True),
                StructField("recommended_domain", StringType(), True),
                StructField("recommended_subdomain", StringType(), True),
                StructField("reasoning", StringType(), True),
                StructField("metadata_summary", StringType(), True),
            ]
        )
    return df_schema


def rows_to_df(rows: List[Row], config: MetadataConfig) -> DataFrame:
    """
    Converts a list of rows to a Spark DataFrame.

    Args:
        rows (List[Row]): The list of rows to convert.

    Returns:
        DataFrame: The Spark DataFrame created from the list of rows.
    """
    spark = SparkSession.builder.getOrCreate()
    if len(rows) == 0:
        return None
    else:
        schema = define_row_schema(config)
        try:
            df = spark.createDataFrame(rows, schema)
        except Exception as e:
            logger.debug("ERROR in DataFrame creation: %s", e)

            # TODO: evaluate for performance improvement
            for i, row in enumerate(rows):
                try:
                    test_df = spark.createDataFrame([row], schema)
                except Exception as row_error:
                    # Security: Do not log actual row data (may contain PII/PHI/PCI)
                    logger.error(
                        f"Problematic row at index {i}: Schema mismatch - check field types"
                    )
                    logger.debug("Row error details: %s", str(row_error)[:200])
            raise

        if config.mode == "comment" and "column_content" in df.columns:
            df = df.withColumn("column_content", col("column_content").cast("string"))

        df = df.withColumn("_created_at", current_timestamp())
        return df


def add_ddl_to_column_comment_df(df: DataFrame, ddl_column: str) -> DataFrame:
    """
    Adds a DDL statement to a DataFrame for column comment.

    Args:
        df (DataFrame): The DataFrame to add the DDL statement to.
        ddl_column (str): The name of the DDL column.

    Returns:
        DataFrame: The updated DataFrame with the DDL statement added.
    """
    if "column_content" in df.columns:
        df = df.withColumn(
            "column_content",
            regexp_replace(col("column_content").cast("string"), "''", "'"),
        )

    result_df = df.withColumn(
        ddl_column,
        generate_column_comment_ddl("tokenized_table", "column_name", "column_content"),
    )

    if "column_content" in result_df.columns:
        result_df = result_df.withColumn(
            "column_content", col("column_content").cast("string")
        )

    return result_df


def add_ddl_to_table_comment_df(df: DataFrame, ddl_column: str) -> DataFrame:
    """
    Adds a DDL statement to a DataFrame for table comment.

    Args:
        df (DataFrame): The DataFrame to add the DDL statement to.
        ddl_column (str): The name of the DDL column.

    Returns:
        DataFrame: The updated DataFrame with the DDL statement added.
    """
    if df is not None and "column_content" in df.columns:
        df = df.withColumn(
            "column_content",
            regexp_replace(col("column_content").cast("string"), "''", "'"),
        )

    if df is not None:
        result_df = df.withColumn(
            ddl_column, generate_table_comment_ddl("tokenized_table", "column_content")
        )

        if "column_content" in result_df.columns:

            result_df = result_df.withColumn(
                "column_content", col("column_content").cast("string")
            )

        return result_df
    else:
        return df


def add_table_ddl_to_pi_df(config, df: DataFrame, ddl_column: str) -> DataFrame:
    """
    Adds a DDL statement to a DataFrame for PI information.

    Args:
        config: MetadataConfig with tag name configuration
        df (DataFrame): The DataFrame to add the DDL statement to.
        ddl_column (str): The name of the DDL column.

    Returns:
        DataFrame: The updated DataFrame with the DDL statement added.
    """
    # Create UDF with config-specific tag names
    generate_table_pi_ddl = udf(
        _create_table_pi_information_ddl_func(config), StringType()
    )

    return df.withColumn(
        ddl_column,
        generate_table_pi_ddl("tokenized_table", "classification", "type"),
    )


def add_column_ddl_to_pi_df(config, df: DataFrame, ddl_column: str) -> DataFrame:
    """
    Adds a DDL statement to a DataFrame for PI information.

    Args:
        config: MetadataConfig with tag name configuration
        df (DataFrame): The DataFrame to add the DDL statement to.
        ddl_column (str): The name of the DDL column.

    Returns:
        DataFrame: The updated DataFrame with the DDL statement added.
    """
    # Create UDF with config-specific tag names
    generate_pi_ddl = udf(_create_pi_information_ddl_func(config), StringType())

    if not config.tag_none_fields:
        df = df.filter(col("type") != "None")
    df = df.withColumn(
        ddl_column,
        generate_pi_ddl("tokenized_table", "column_name", "classification", "type"),
    )
    return df


def df_to_sql_file(
    df: DataFrame,
    catalog_name: str,
    dest_schema_name: str,
    sql_column: str,
    filename: str,
) -> str:
    """
    Writes a DataFrame to a SQL file using Spark-native operations (no collect()).

    Args:
        df (DataFrame): The DataFrame to write.
        catalog_name (str): The catalog name.
        dest_schema_name (str): The destination schema name.
        table_name (str): The table name.
        volume_name (str): The volume name.
        sql_column (str): The name of the SQL column.
        filename (str): The name of the file.

    Returns:
        str: The path to the SQL file.
    """
    logger.info("Converting dataframe to SQL file using Spark-native operations...")
    selected_column_df = df.select(sql_column)
    uc_volume_path = f"/Volumes/{catalog_name}/{dest_schema_name}/{filename}.sql"

    temp_path = f"/Volumes/{catalog_name}/{dest_schema_name}/temp_{filename}"
    selected_column_df.coalesce(1).write.mode("overwrite").text(temp_path)

    part_files = [f for f in os.listdir(temp_path) if f.startswith("part-")]
    if part_files:
        shutil.move(os.path.join(temp_path, part_files[0]), uc_volume_path)
        shutil.rmtree(temp_path)

    return uc_volume_path


class DataFrameToExcelError(Exception):
    """Custom exception for DataFrame to Excel export errors."""


def ensure_directory_exists(directory_path: str) -> None:
    """
    Ensures that the specified directory exists, creating it if necessary.

    Args:
        directory_path (str): The directory to check or create.

    Raises:
        DataFrameToExcelError: If directory creation fails.
    """
    try:
        if not os.path.exists(directory_path):
            os.mkdir(directory_path)
            logger.info(f"Created directory: {directory_path}")
    except Exception as e:
        logger.error(f"Failed to create directory {directory_path}: {e}")
        raise DataFrameToExcelError(f"Directory creation failed: {e}")


def df_column_to_excel_file(
    df: pd.DataFrame, filename: str, base_path: str, excel_column: str
) -> str:
    """
    Exports a specified column from a DataFrame to an Excel file.

    Args:
        df (pd.DataFrame): The DataFrame to export.
        filename (str): The name of the output Excel file (without extension).
        volume_name (str): Volume name (used in path).
        excel_column (str): The column to export.

    Returns:
        str: The path to the created Excel file.

    Raises:
        DataFrameToExcelError: If export fails.
    """
    logger.info("Starting export of DataFrame column to Excel.")
    try:
        if excel_column not in df.columns:
            logger.error(f"Column '{excel_column}' not found in DataFrame.")
            raise DataFrameToExcelError(
                f"Column '{excel_column}' does not exist in DataFrame."
            )

        output_dir = base_path
        ensure_directory_exists(output_dir)
        excel_file_path = os.path.join(output_dir, f"{filename}.xlsx")
        local_path = f"/local_disk0/tmp/{filename}.xlsx"
        df[[excel_column]].to_excel(local_path, index=False, engine="openpyxl")

        # Use Databricks SDK WorkspaceClient for UC volume compatibility
        try:
            from databricks.sdk import WorkspaceClient

            w = WorkspaceClient()

            with open(local_path, "rb") as src_file:
                excel_content = src_file.read()

            # Upload using WorkspaceClient (handles UC volumes properly)
            w.files.upload(excel_file_path, excel_content, overwrite=True)

        except Exception:
            # Fallback to direct file write
            with open(local_path, "rb") as src_file:
                with open(excel_file_path, "wb") as dest_file:
                    dest_file.write(src_file.read())
        logger.info(
            f"Successfully wrote column '{excel_column}' to Excel file: {excel_file_path}"
        )

        if not os.path.isfile(excel_file_path):
            logger.error(f"Excel file was not created: {excel_file_path}")
            raise DataFrameToExcelError(
                f"Excel file was not created: {excel_file_path}"
            )

        logger.info(f"Excel file created at: {excel_file_path}")
        return excel_file_path

    except Exception as e:
        logger.error(f"Error exporting DataFrame to Excel: {e}")
        raise DataFrameToExcelError(f"Failed to export DataFrame to Excel: {e}")


def populate_log_table(df, config, current_user, base_path):
    """
    Populates the log table with the necessary columns.

    Args:
        df (DataFrame): The DataFrame to populate.
        config (MetadataConfig): The configuration.
        current_user (str): The current user.
        base_path (str): The base path.

    Returns:
        DataFrame: The result DataFrame.
    """
    # For serverless compatibility, ensure consistent data types without forcing string conversion
    # This maintains compatibility with existing table schemas

    # CRITICAL FIX: Explicitly cast all literal columns for serverless compatibility
    result_df = None
    if df is not None:
        result_df = (
            df.withColumn("current_user", lit(current_user).cast("string"))
            .withColumn("model", lit(config.model).cast("string"))
            .withColumn("sample_size", lit(config.sample_size).cast("int"))
            .withColumn("max_tokens", lit(config.max_tokens).cast("int"))
            .withColumn("temperature", lit(config.temperature).cast("double"))
            .withColumn("columns_per_call", lit(config.columns_per_call).cast("int"))
            .withColumn("status", lit("No Volume specified...").cast("string"))
        )
        # CRITICAL SERVERLESS FIX: Ensure column_content stays as string after adding log columns
        if config.mode == "comment" and "column_content" in result_df.columns:
            result_df = result_df.withColumn(
                "column_content", col("column_content").cast("string")
            )
    else:
        logger.info(
            "df is none during processing. Expected for table df for pi, and column df for domain."
        )

    return result_df


def add_column_if_not_exists(spark, table_name, col_name, col_type):
    """ADD COLUMN with graceful handling for older DBR without IF NOT EXISTS.
    Also handles concurrent ALTER from parallel tasks hitting the same table."""
    existing = {f.name for f in spark.table(table_name).schema.fields}
    if col_name in existing:
        return
    try:
        spark.sql(f"ALTER TABLE {table_name} ADD COLUMN {col_name} {col_type}")
    except Exception as e:
        err = str(e)
        if (
            "already exists" in err.lower()
            or "COLUMN_ALREADY_EXISTS" in err
            or "DELTA_METADATA_CHANGED" in err
        ):
            pass
        else:
            raise


def get_control_table(config: MetadataConfig) -> str:
    """
    Returns the control table name based on the provided configuration.

    The control table uses _run_id as a key column to support concurrent tasks
    within the same job run. All tasks share the same control table but filter
    by _run_id for their entries.

    Args:
        config (MetadataConfig): Configuration object containing setup and model parameters.

    Returns:
        str: The control table name.
    """
    return config.control_table.format(sanitize_user_identifier(get_current_user()))


def mark_as_deleted(table_name: str, config: MetadataConfig) -> None:
    """
    Updates the _deleted_at, _updated_at, and _status columns for the specified table.
    Also clears _claimed_by to release the claim.

    Args:
        table_name (str): The name of the table to update.
        config (MetadataConfig): Configuration object containing setup and model parameters.
    """
    spark = SparkSession.builder.getOrCreate()
    formatted_control_table = get_control_table(config)
    control_table = (
        f"{config.catalog_name}.{config.schema_name}.{formatted_control_table}"
    )
    mode = config.mode or "comment"
    # UPDATE: Mark a table as soft-deleted in the control table by setting
    # _deleted_at and transitioning status to 'completed'. Releases the claim
    # by NULLing _claimed_by. Called after successful metadata generation to
    # signal that this table's processing is done for this run.
    # WHY: Soft-delete (vs. hard DELETE) preserves the audit trail. The
    # _deleted_at timestamp lets setup_queue filter out processed tables when
    # building the next work queue.
    # TRADEOFFS: Soft-deleted rows accumulate in the control table. A periodic
    # cleanup (DELETE WHERE _deleted_at < X) could be added but isn't critical
    # given low volume (one row per table per mode). NOTE: unlike
    # mark_table_completed/mark_table_failed, this intentionally omits _run_id
    # filtering -- setup_queue may reclaim tables from prior runs whose _run_id
    # was never updated by claim_table, so a _run_id filter would miss them.
    update_query = f"""
    UPDATE {control_table}
    SET _deleted_at = current_timestamp(),
        _updated_at = current_timestamp(),
        _status = 'completed',
        _claimed_by = NULL
    WHERE table_name = '{table_name}'
      AND (_mode = '{mode}' OR _mode IS NULL)
    """
    spark.sql(update_query)
    logger.info(f"Marked {table_name} as deleted in the control table...")


def claim_table(table_name: str, config: MetadataConfig, max_retries: int = 3) -> bool:
    """
    Atomically claim a table for processing in concurrent task scenarios.

    Uses an UPDATE with WHERE clause to ensure only one task can claim a table.
    After the UPDATE, verifies that this task owns the claim.
    Includes retry logic for handling concurrent modification exceptions.

    Claim conditions (any of these allows claiming):
    1. Table is unclaimed (_claimed_by IS NULL)
    2. Self-reclaim: same task_id already owns the claim
    3. Timeout: claim is older than claim_timeout_minutes
    4. Override: cleanup_control_table=true ignores all existing claims

    Args:
        table_name (str): The fully qualified table name to claim.
        config (MetadataConfig): Configuration object with task_id for claim ownership.
        max_retries (int): Maximum number of retry attempts for concurrent conflicts.

    Returns:
        bool: True if this task successfully claimed the table, False if another task claimed it.
    """
    import time
    import random

    spark = SparkSession.builder.getOrCreate()
    formatted_control_table = get_control_table(config)
    control_table = (
        f"{config.catalog_name}.{config.schema_name}.{formatted_control_table}"
    )
    task_id = config.task_id
    timeout_minutes = getattr(config, "claim_timeout_minutes", 60)
    cleanup_mode = getattr(config, "cleanup_control_table", False)

    if not task_id:
        # No task_id means not running in concurrent mode, allow processing
        return True

    mode = config.mode or "comment"

    if cleanup_mode:
        where_clause = (
            f"WHERE table_name = '{table_name}' AND (_mode = '{mode}' OR _mode IS NULL)"
        )
    else:
        where_clause = f"""WHERE table_name = '{table_name}'
      AND (_mode = '{mode}' OR _mode IS NULL)
      AND (
        _claimed_by IS NULL
        OR _claimed_by = '{task_id}'
        OR _claimed_at < current_timestamp() - INTERVAL {timeout_minutes} MINUTES
      )
      AND (_status IS NULL OR _status IN ('queued', 'failed', 'completed'))"""

    # UPDATE: Atomically claim a table for processing by setting _claimed_by to
    # this task's ID and status to 'in_progress'. The WHERE clause implements
    # optimistic concurrency: only succeeds if the table is unclaimed, already
    # owned by this task (self-reclaim), or the prior claim has timed out. A
    # follow-up SELECT verifies this task actually won the race.
    # WHY: In parallel mode, multiple Databricks tasks process tables concurrently.
    # Without claiming, two tasks could process the same table simultaneously,
    # producing duplicate or conflicting DDL. The claim acts as a distributed lock.
    # TRADEOFFS: This is an optimistic lock (UPDATE + verify), not a pessimistic
    # one (SELECT FOR UPDATE). Under high contention, two tasks can both UPDATE
    # successfully if they target different rows, but the verify step catches
    # conflicts for the SAME row. Retry logic with jitter handles transient
    # Delta commit conflicts.
    claim_query = f"""
    UPDATE {control_table}
    SET _claimed_by = '{task_id}',
        _claimed_at = current_timestamp(),
        _updated_at = current_timestamp(),
        _status = 'in_progress'
    {where_clause}
    """

    verify_query = f"""
    SELECT _claimed_by FROM {control_table}
    WHERE table_name = '{table_name}'
      AND (_mode = '{mode}' OR _mode IS NULL)
    """

    for attempt in range(max_retries):
        try:
            spark.sql(claim_query)

            # Verify claim ownership
            result = spark.sql(verify_query).collect()

            if result and result[0]["_claimed_by"] == task_id:
                logger.info(
                    f"Successfully claimed table {table_name} for task {task_id}"
                )
                return True
            else:
                claimed_by = result[0]["_claimed_by"] if result else "unknown"
                logger.info(
                    f"Table {table_name} already claimed by {claimed_by}, skipping..."
                )
                return False
        except Exception as e:
            error_str = str(e)
            if (
                "ConcurrentAppendException" in error_str
                or "DELTA_CONCURRENT" in error_str
                or "ConcurrentModificationException" in error_str
            ):
                if attempt < max_retries - 1:
                    wait_time = (2**attempt) + random.uniform(0, 1)
                    logger.warning(
                        f"Concurrent conflict during claim, retrying in {wait_time:.2f}s (attempt {attempt + 1}/{max_retries})"
                    )
                    time.sleep(wait_time)
                else:
                    logger.error(
                        f"Failed to claim {table_name} after {max_retries} attempts due to concurrent conflicts"
                    )
                    return False
            else:
                raise

    return False


def _sql_str(value) -> str:
    """Escape a value for a single-quoted SQL literal."""
    return "" if value is None else str(value).replace("'", "''")


def _control_row_owner_predicate(table_name: str, config: MetadataConfig) -> str:
    """WHERE clause selecting this task's control row for a table.

    With a task_id (concurrent tasks), only a row this task claimed (or one left
    unclaimed) matches. Without one, claim_table never writes a claim, so the row
    is matched by table + mode alone.
    """
    mode = config.mode or "comment"
    pred = (
        f"table_name = '{_sql_str(table_name)}' "
        f"AND (_mode = '{_sql_str(mode)}' OR _mode IS NULL)"
    )
    task_id = getattr(config, "task_id", None)
    if task_id:
        pred += f" AND (_claimed_by = '{_sql_str(task_id)}' OR _claimed_by IS NULL)"
    return pred


def mark_table_completed(table_name: str, config: MetadataConfig) -> None:
    """
    Mark a table as completed in the control table.

    Args:
        table_name (str): The fully qualified table name.
        config (MetadataConfig): Configuration object.
    """
    spark = SparkSession.builder.getOrCreate()
    formatted_control_table = get_control_table(config)
    control_table = (
        f"{config.catalog_name}.{config.schema_name}.{formatted_control_table}"
    )

    # UPDATE: Transition a table's control row to 'completed', soft-delete it
    # (_deleted_at), release the claim, and stamp the current _run_id.
    # WHY: This is the single completion write per table (log_metadata_generation
    # used to issue a second, overlapping UPDATE via mark_as_deleted). Rows are
    # matched by ownership, not _run_id: a table re-queued from an earlier run
    # (include_previously_failed_tables / abandoned claims) still carries that
    # run's _run_id, so a _run_id filter silently matched nothing. Stamping the
    # current _run_id lets run-scoped cleanup find the row afterwards.
    # TRADEOFFS: With a task_id, only the claim owner (or an unclaimed row) is
    # updated, so a task whose claim timed out and was taken over cannot
    # overwrite the new owner's state.
    update_query = f"""
    UPDATE {control_table}
    SET _status = 'completed',
        _claimed_by = NULL,
        _deleted_at = current_timestamp(),
        _updated_at = current_timestamp(),
        _run_id = '{_sql_str(config.run_id)}'
    WHERE {_control_row_owner_predicate(table_name, config)}
    """
    spark.sql(update_query)
    logger.info(f"Marked table {table_name} as completed")


def mark_table_failed(
    table_name: str, config: MetadataConfig, error_message: str = None
) -> None:
    """
    Mark a table as failed in the control table.

    Args:
        table_name (str): The fully qualified table name.
        config (MetadataConfig): Configuration object.
        error_message (str, optional): Error message describing the failure.
    """
    spark = SparkSession.builder.getOrCreate()
    formatted_control_table = get_control_table(config)
    control_table = (
        f"{config.catalog_name}.{config.schema_name}.{formatted_control_table}"
    )

    # Escape single quotes in error message to prevent SQL injection
    safe_error = error_message.replace("'", "''") if error_message else None
    error_clause = f", _error_message = '{safe_error}'" if safe_error else ""

    # UPDATE: Transition a table's control row to 'failed' and optionally record
    # the error message. Does NOT release the claim -- the table remains claimed
    # so it won't be re-processed in this run. A subsequent run with a new run_id
    # (or timeout expiry) will allow re-claiming. Matched by ownership rather than
    # _run_id (see mark_table_completed): a re-queued row from an earlier run
    # would otherwise never be marked failed and stay 'in_progress'.
    # WHY: Failed tables need to be distinguishable from completed and in-progress
    # ones so the pipeline can report accurate success/failure counts.
    # TRADEOFFS: Keeping the claim on failure prevents immediate retry within the
    # same run, which is desired (the same LLM error would likely repeat). A future
    # enhancement could add retry_count and auto-retry logic.
    update_query = f"""
    UPDATE {control_table}
    SET _status = 'failed',
        _updated_at = current_timestamp(),
        _run_id = '{_sql_str(config.run_id)}'{error_clause}
    WHERE {_control_row_owner_predicate(table_name, config)}
    """
    spark.sql(update_query)
    logger.warning(
        f"Marked table {table_name} as failed: {error_message or 'No error message'}"
    )


_LOG_TABLE_DDL = """CREATE TABLE IF NOT EXISTS {fq_table} (
        metadata_type STRING,
        table STRING,
        tokenized_table STRING,
        ddl_type STRING,
        column_name STRING,
        _created_at TIMESTAMP,
        column_content STRING,
        classification STRING,
        type STRING,
        confidence DOUBLE,
        presidio_results STRING,
        domain STRING,
        subdomain STRING,
        recommended_domain STRING,
        recommended_subdomain STRING,
        reasoning STRING,
        metadata_summary STRING,
        catalog STRING,
        schema STRING,
        table_name STRING,
        ddl STRING,
        current_user STRING,
        model STRING,
        sample_size INT,
        max_tokens INT,
        temperature DOUBLE,
        columns_per_call INT,
        status STRING
    )"""


def ensure_log_table(spark_session, catalog_name: str, schema_name: str) -> None:
    """Create metadata_generation_log if it does not exist (no MetadataConfig needed)."""
    fq = f"{catalog_name}.{schema_name}.metadata_generation_log"
    spark_session.sql(_LOG_TABLE_DDL.format(fq_table=fq))


def run_log_table_ddl(config):
    """Run the unified log table DDL."""
    spark = SparkSession.builder.getOrCreate()
    ensure_log_table(spark, config.catalog_name, config.schema_name)


def output_df_pandas_to_tsv(df, output_file):
    pandas_df = df.toPandas()
    for col in pandas_df.select_dtypes(include=["object"]).columns:
        pandas_df[col] = pandas_df[col].str.replace(r"\r?\n", " ", regex=True)
    write_header = not os.path.exists(output_file)
    pandas_df.to_csv(
        output_file,
        sep="\t",
        header=write_header,
        index=False,
        mode="a",
        quoting=csv.QUOTE_MINIMAL,
        quotechar='"',
        doublequote=True,
    )


_REVIEW_TSV_FLUSH_EVERY = 25
_files_client = None


def _get_files_client():
    """WorkspaceClient reused for review-TSV uploads (it refreshes its own auth)."""
    global _files_client
    if _files_client is None:
        from databricks.sdk import WorkspaceClient

        _files_client = WorkspaceClient()
    return _files_client


def flush_review_tsv(config) -> bool:
    """Upload the run's local review TSV to its volume path if it has new rows.

    Returns True when an upload (or the direct-write fallback) succeeded. Never
    raises: a failed review-file upload must not fail metadata generation, which
    is already persisted in metadata_generation_log.
    """
    pending = getattr(config, "_review_tsv_pending", None)
    if not pending or not getattr(config, "_review_tsv_unflushed", 0):
        return False
    local_path, output_file = pending
    try:
        with open(local_path, "rb") as src_file:
            file_content = src_file.read()
    except Exception as e:  # noqa: BLE001
        print(f"Review TSV flush skipped, cannot read {local_path}: {e}")
        return False
    try:
        # Files API upload creates parent directories.
        _get_files_client().files.upload(output_file, file_content, overwrite=True)
        print(f"Successfully wrote TSV file to: {output_file}")
    except Exception as upload_error:  # noqa: BLE001
        print(f"WorkspaceClient upload failed: {upload_error}")
        print("Attempting direct file write fallback...")
        try:
            create_folder_if_not_exists(os.path.dirname(output_file))
            with open(output_file, "wb") as dest_file:
                dest_file.write(file_content)
            print(f"Successfully wrote TSV file via fallback: {output_file}")
        except Exception as e:  # noqa: BLE001
            print(f"Error writing review TSV to '{output_file}': {e}")
            return False
    config._review_tsv_unflushed = 0
    return True


def _export_table_to_tsv(df, config):
    """
    Appends one table's metadata rows to the run's review TSV in a volume.

    Args:
        df: Spark DataFrame to export.
        config: Configuration object containing catalog_name, schema_name, mode, current_user, volume_name, etc.

    Returns:
        str: Output file path if the operation was successful, False otherwise.
    """
    try:
        required_attrs = ["catalog_name", "schema_name", "mode", "volume_name"]
        for attr in required_attrs:
            if not hasattr(config, attr) or not getattr(config, attr):
                raise ValueError(f"Missing or empty required config attribute: {attr}")

        if df is None:
            raise ValueError("Input DataFrame is None.")
        if not hasattr(df, "count") or not callable(getattr(df, "count")):
            raise TypeError("Input is not a valid Spark DataFrame.")

        current_user = get_current_user()  # FIX: Define current_user
        current_user_sanitized = sanitize_user_identifier(current_user)
        date = datetime.now().strftime("%Y%m%d")
        if not hasattr(config, "log_timestamp") or not config.log_timestamp:
            config.log_timestamp = datetime.now().strftime("%Y%m%d%H%M%S")

        filename = f"review_metadata_{config.mode}_{config.log_timestamp}.tsv"
        local_path = f"/local_disk0/tmp/{filename}"
        volume_path = (
            f"/Volumes/{config.catalog_name}/{config.schema_name}/{config.volume_name}"
        )
        folder_path = (
            f"{volume_path}/{current_user_sanitized}/{date}/exportable_run_logs/"
        )
        output_file = (
            f"{folder_path}review_metadata_{config.mode}_{config.log_timestamp}.tsv"
        )
        # Keep one target per run, even if the run crosses midnight.
        pending = getattr(config, "_review_tsv_pending", None)
        if pending and pending[0] == local_path:
            output_file = pending[1]

        print(f"Appending to review TSV (uploaded to {output_file})")

        # No staging table: the TSV is built from this DataFrame directly (one
        # table's metadata rows, small). A temp Delta table used to be appended
        # here but was never read -- only dropped in main.cleanup_resources, which
        # still drops it to clean up after older versions.
        try:
            # Append locally; the volume copy is refreshed by flush_review_tsv every
            # _REVIEW_TSV_FLUSH_EVERY tables and at the end of the run. Uploading
            # the whole (growing) file after every table was quadratic in tables.
            output_df_pandas_to_tsv(df, local_path)
        except Exception as e:
            print(f"Error writing DataFrame to TSV file '{local_path}': {str(e)}")
            return False
        config._review_tsv_pending = (local_path, output_file)
        config._review_tsv_unflushed = getattr(config, "_review_tsv_unflushed", 0) + 1
        if config._review_tsv_unflushed >= _REVIEW_TSV_FLUSH_EVERY:
            flush_review_tsv(config)

        print("Export completed successfully...")
        return output_file

    except ValueError as ve:
        print(f"ValueError: {str(ve)}")
        return False
    except TypeError as te:
        print(f"TypeError: {str(te)}")
        return False
    except Exception as e:
        print(f"Unexpected error during full log export process: {str(e)}")
        return False


def eval_disable_medical_information_value(config: MetadataConfig) -> bool:
    return (
        config.disable_medical_information_value == "true"
        or config.disable_medical_information_value
        or config.disable_medical_information_value == "True"
    )


class ExportError(Exception):
    """Custom exception for export errors."""


def create_folder_if_not_exists(path: str) -> None:
    """Create directory if it doesn't exist. For Unity Catalog volumes, directories are created automatically."""
    try:
        if not os.path.exists(path):
            os.makedirs(path)
            logger.info(f"Created directory: {path}")
    except Exception as e:
        logger.error(f"Failed to create directory {path}: {e}")
        raise ExportError(f"Directory creation failed: {e}") from e


def export_df_to_excel(df: pd.DataFrame, output_file: str, export_folder: str) -> None:
    try:
        local_path = f"/local_disk0/tmp/{output_file}"
        os.makedirs(os.path.dirname(local_path), exist_ok=True)
        if not os.path.exists(local_path):
            df.to_excel(local_path, index=False)
        else:
            with pd.ExcelWriter(
                local_path, engine="openpyxl", mode="a", if_sheet_exists="overlay"
            ) as writer:
                df.to_excel(
                    writer,
                    sheet_name="Sheet1",
                    startrow=writer.sheets["Sheet1"].max_row,
                    header=False,
                    index=False,
                )
        # Use Databricks SDK WorkspaceClient for UC volume compatibility
        volume_output_path = os.path.join(export_folder, output_file)
        try:
            from databricks.sdk import WorkspaceClient

            w = WorkspaceClient()

            with open(local_path, "rb") as src_file:
                excel_content = src_file.read()

            # Upload using WorkspaceClient (handles UC volumes properly)
            w.files.upload(volume_output_path, excel_content, overwrite=True)

        except Exception:
            # Fallback to direct file write
            with open(local_path, "rb") as src_file:
                with open(volume_output_path, "wb") as dest_file:
                    dest_file.write(src_file.read())
        logger.info(f"Excel file created at: {output_file}")
    except Exception as e:
        logger.error(f"Failed to export DataFrame to Excel: {e}")
        raise ExportError(f"Failed to export DataFrame to Excel: {e}")


def _export_table_to_excel(df: Any, config: Any) -> str:
    """
    Reads a table from Databricks, writes it as an Excel file to a volume, and drops the original table.

    Args:
        df: DataFrame to export (Spark or pandas)
        config: Configuration object containing catalog_name, schema_name, mode, current_user, and volume_name

    Returns:
        str: The path to the Excel file if successful

    Raises:
        ExportError: If export fails
    """
    date = datetime.now().strftime("%Y%m%d")
    if not hasattr(config, "log_timestamp") or not config.log_timestamp:
        config.log_timestamp = datetime.now().strftime("%Y%m%d%H%M%S")
    timestamp = config.log_timestamp

    try:
        # Use unique temp table name for concurrent job safety
        table_name = config.get_temp_metadata_log_table_name()
        volume_path = (
            f"/Volumes/{config.catalog_name}/{config.schema_name}/{config.volume_name}"
        )
        export_folder = f"{volume_path}/{current_user}/{date}/exportable_run_logs/"
        create_folder_if_not_exists(export_folder)
        output_filename = f"review_metadata_{config.mode}_{config.log_timestamp}.xlsx"
        output_file = f"{export_folder}{output_filename}"

        if hasattr(df, "count") and callable(df.count):
            if df.count() == 0:
                print("Warning: Table is empty")
                logger.warning("Table is empty")
        elif isinstance(df, pd.DataFrame) and df.empty:
            print("Warning: Table is empty")
            logger.warning("Table is empty")

        if hasattr(df, "toPandas") and callable(df.toPandas):
            pdf = df.toPandas()
        elif isinstance(df, pd.DataFrame):
            pdf = df
        else:
            logger.error("Unsupported DataFrame type")
            raise ExportError("Unsupported DataFrame type")

        print(f"Writing to Excel file: {output_filename}")
        logger.info(f"Writing to Excel file: {output_filename}")
        export_df_to_excel(pdf, output_filename, export_folder)

        print("Export completed successfully")
        logger.info("Export completed successfully")
        return output_file

    except Exception as e:
        print(f"Error during full log export process: {str(e)}")
        logger.error(f"Error during full log export process: {str(e)}")
        raise ExportError(f"Error during full log export process: {str(e)}")


def log_metadata_generation(
    df: DataFrame, config: MetadataConfig, table_name: str, volume_name: str
) -> None:
    """
    Log the metadata generation to the unified log table.
    """
    run_log_table_ddl(config)
    df = df.withColumn("metadata_type", lit(config.mode))

    print(f"[log_metadata_generation] DataFrame columns: {df.columns}")

    # APPEND: Write the unified metadata generation results (comments, PI, domain)
    # to metadata_generation_log with mergeSchema=true. The DataFrame may contain
    # multiple rows per table (one per column chunk, DDL statement, etc.). After
    # WHY: This is the primary output of the metadata generation pipeline. The KB
    # builder, ontology discoverer, and FK predictor all read from this log table.
    # TRADEOFFS: Same as write_to_log_table -- append-only with latest-per-table
    # reads. mergeSchema handles column additions between versions.
    # The control-table completion write happens once, in
    # generate_and_persist_metadata (mark_table_completed), after this returns.
    df.write.mode("append").option("mergeSchema", "true").saveAsTable(
        f"{config.catalog_name}.{config.schema_name}.metadata_generation_log"
    )


def set_protected_classification(df: DataFrame, config: MetadataConfig) -> DataFrame:
    """
    Set the classification to protected.
    """
    if not df:
        return None

    if config.mode == "pi":
        df = df.withColumn(
            "classification",
            when(
                (col("type") == "pii")
                | (col("type") == "pci")
                | (col("type") == "medical_information")
                | (col("type") == "phi"),
                lit("protected"),
            ).otherwise(col("classification")),
        )
    return df


def replace_medical_information_with_phi(
    df: DataFrame, config: MetadataConfig
) -> DataFrame:
    """
    Replace the medical information with phi.
    """
    if not df:
        return None

    if config.mode == "pi" and eval_disable_medical_information_value(config):
        df = df.withColumn(
            "type",
            when((col("type") == "medical_information"), lit("phi")).otherwise(
                col("type")
            ),
        )
    return df


def filter_and_write_ddl(
    df: DataFrame,
    config: MetadataConfig,
    base_path: str,
    full_table_name: str,
    current_user: str,
    current_date: str,
) -> DataFrame:
    """Filter the DataFrame based on the table name and write the DDL statements to a SQL file.
    Args:
        df (DataFrame): The DataFrame containing the DDL statements.
        config: MetadataConfig
        base_path: str
        full_table_name: str
        current_user: str
        current_date: str
    """
    print(
        "Filtering dataframe based on table name to write DDL to SQL file in volume..."
    )

    table_name = re.sub(r"[^\w\s/]", "_", full_table_name)
    file_root = f"{table_name}_{config.mode}"

    try:
        write_ddl_to_volume_spark_native(
            df, file_root, base_path, config.ddl_output_format
        )
        df = df.withColumn("status", lit("Success"))
    except ValueError as ve:
        print(f"Error: {ve}")
        df = df.withColumn("status", lit("Failed: Invalid output format"))
    except IOError as ioe:
        print(
            f"Error writing DDL to volume: {ioe}. Check if Volume exists and if your permissions are correct."
        )
        df = df.withColumn("status", lit("Failed: IO Error"))
    except Exception as e:
        print(f"Unexpected error: {e}")
        df = df.withColumn("status", lit("Failed: Unexpected error"))
    finally:
        log_metadata_generation(df, config, full_table_name, base_path)
        if config.reviewable_output_format == "excel":
            _export_table_to_excel(df, config)
        elif config.reviewable_output_format == "tsv":
            _export_table_to_tsv(df, config)
        else:
            raise ValueError(
                "Invalid output format for reviewable_output_format. Please choose either 'excel' or 'tsv'."
            )


def write_ddl_to_volume_spark_native(
    df: DataFrame, file_name: str, base_path: str, output_format: str
):
    """
    Write DDL statements to volume using collect() - simpler approach for compatibility.
    """
    try:
        create_folder_if_not_exists(base_path)
    except Exception as e:
        print(
            f"Error creating folder: {e}. Check if Volume exists and if your permissions are correct."
        )

    if output_format in ["sql", "tsv"]:
        ddl_statements = df.select("ddl").collect()

        # Write using simple Python file I/O
        full_path = os.path.join(base_path, f"{file_name}.{output_format}")
        with open(full_path, "w") as file:
            for statement in ddl_statements:
                file.write(f"{statement[0]}\n")

    elif output_format == "excel":
        # For Excel, convert to list first then to pandas
        ddl_statements = df.select("ddl").collect()
        ddl_list = [row.ddl for row in ddl_statements]

        pdf = pd.DataFrame(ddl_list, columns=["ddl"])
        df_column_to_excel_file(pdf, file_name, base_path, "ddl")
    else:
        raise ValueError(
            "Invalid output format. Please choose either 'sql', 'tsv' or 'excel'."
        )


def write_ddl_to_volume(file_name, base_path, ddl_statements, output_format):
    """Legacy function kept for backward compatibility"""
    try:
        create_folder_if_not_exists(base_path)
    except Exception as e:
        print(
            f"Error creating folder: {e}. Check if Volume exists and if your permissions are correct."
        )
    if output_format in ["sql", "tsv"]:
        full_path = os.path.join(base_path, f"{file_name}.{output_format}")
        with open(full_path, "w") as file:
            for statement in ddl_statements:
                file.write(f"{statement[0]}\n")
    elif output_format == "excel":
        ddl_list = [row.ddl for row in ddl_statements]
        df = pd.DataFrame(ddl_list, columns=["ddl"])
        df_column_to_excel_file(df, file_name, base_path, "ddl")
    else:
        raise ValueError(
            "Invalid output format. Please choose either 'sql', 'tsv' or 'excel'."
        )


def create_and_persist_ddl(
    df: DataFrame, config: MetadataConfig, table_name: str
) -> None:
    """
    Writes the DDL statements from the DataFrame to a volume as SQL files.

    Args:
        df (DataFrame): The DataFrame containing the DDL statements.
        catalog (str): The catalog name.
        dest_schema (str): The destination schema name.
        table_name (str): A list of table names.
        volume_name (str): The volume name.
    """
    print("Running create and persist ddl...")
    current_user = get_current_user()
    current_user_sanitized = sanitize_user_identifier(current_user)
    current_date = datetime.now().strftime("%Y%m%d")
    base_path = None
    if config.volume_name:
        base_path = f"/Volumes/{config.catalog_name}/{config.schema_name}/{config.volume_name}/{current_user_sanitized}/{current_date}"
        table_df = df[f"{config.mode}_table_df"]
        table_df = populate_log_table(table_df, config, current_user, base_path)
        modified_path = re.sub(r"[^\w\s/]", "_", base_path)
        column_df = df[f"{config.mode}_column_df"]
        column_df = populate_log_table(column_df, config, current_user, base_path)
        modified_path = re.sub(r"[^\w\s/]", "_", base_path)

        # Ensure schema compatibility before union for serverless environments
        if config.mode == "comment":
            # Handle case where table_df might be None (no table-level content)
            if table_df is not None:
                table_df = table_df.withColumn(
                    "column_content", col("column_content").cast("string")
                )
            if column_df is not None:
                column_df = column_df.withColumn(
                    "column_content", col("column_content").cast("string")
                )

            # Handle union with potential None DataFrames
            if table_df is not None and column_df is not None:
                # CRITICAL FIX: Ensure explicit column ordering before union for serverless
                # This prevents Spark Connect from doing implicit casting
                if config.mode == "comment":
                    expected_columns = [
                        "table",
                        "tokenized_table",
                        "ddl_type",
                        "column_name",
                        "column_content",
                        "_created_at",
                        "catalog",
                        "schema",
                        "table_name",
                        "ddl",
                        "current_user",
                        "model",
                        "sample_size",
                        "max_tokens",
                        "temperature",
                        "columns_per_call",
                        "status",
                    ]
                elif config.mode == "pi":
                    expected_columns = [
                        "table",
                        "tokenized_table",
                        "ddl_type",
                        "column_name",
                        "classification",
                        "type",
                        "confidence",
                        "_created_at",
                        "catalog",
                        "schema",
                        "table_name",
                        "ddl",
                        "current_user",
                        "model",
                        "sample_size",
                        "max_tokens",
                        "temperature",
                        "columns_per_call",
                        "status",
                    ]
                elif config.mode == "domain":
                    expected_columns = [
                        "table",
                        "tokenized_table",
                        "ddl_type",
                        "column_name",
                        "column_content",
                        "domain",
                        "subdomain",
                        "confidence",
                        "recommended_domain",
                        "recommended_subdomain",
                        "reasoning",
                        "metadata_summary",
                        "_created_at",
                        "catalog",
                        "schema",
                        "table_name",
                        "ddl",
                        "current_user",
                        "model",
                        "sample_size",
                        "max_tokens",
                        "temperature",
                        "columns_per_call",
                        "status",
                    ]
                else:
                    raise ValueError(f"Unsupported mode: {config.mode}")

                table_df_ordered = table_df.select(*expected_columns)
                column_df_ordered = column_df.select(*expected_columns)

                unioned_df = table_df_ordered.union(column_df_ordered)
            elif table_df is not None:
                unioned_df = table_df
            elif column_df is not None:
                unioned_df = column_df
            else:
                raise ValueError("Both table and column DataFrames are None")
        elif config.mode == "pi":
            # Handle case where table_df might be None (no table-level content)
            if table_df is not None:
                # Ensure confidence column is properly cast to DOUBLE
                table_df = table_df.withColumn(
                    "confidence", col("confidence").cast("double")
                )
                # Ensure classification and type are properly cast to STRING
                table_df = table_df.withColumn(
                    "classification", col("classification").cast("string")
                )
                table_df = table_df.withColumn("type", col("type").cast("string"))
            if column_df is not None:
                # Ensure confidence column is properly cast to DOUBLE
                column_df = column_df.withColumn(
                    "confidence", col("confidence").cast("double")
                )
                # Ensure classification and type are properly cast to STRING
                column_df = column_df.withColumn(
                    "classification", col("classification").cast("string")
                )
                column_df = column_df.withColumn("type", col("type").cast("string"))

            # Handle union with potential None DataFrames
            if table_df is not None and column_df is not None:

                # CRITICAL FIX: Ensure explicit column ordering before union for serverless
                # This prevents Spark Connect from doing implicit casting
                expected_columns = [
                    "table",
                    "tokenized_table",
                    "ddl_type",
                    "column_name",
                    "classification",
                    "type",
                    "confidence",
                    "presidio_results",
                    "_created_at",
                    "catalog",
                    "schema",
                    "table_name",
                    "ddl",
                    "current_user",
                    "model",
                    "sample_size",
                    "max_tokens",
                    "temperature",
                    "columns_per_call",
                    "status",
                ]

                # Explicitly select columns in the same order for both DataFrames
                table_df_ordered = table_df.select(*expected_columns)
                column_df_ordered = column_df.select(*expected_columns)

                unioned_df = table_df_ordered.union(column_df_ordered)

            elif table_df is not None:
                unioned_df = table_df
            elif column_df is not None:
                unioned_df = column_df
            else:
                raise ValueError("Both table and column DataFrames are None")
        elif config.mode == "domain":
            # Domain mode: table-level only, no column-level DataFrame
            if table_df is not None:
                # Ensure domain columns are properly cast
                table_df = table_df.withColumn(
                    "column_content", col("column_content").cast("string")
                )
                table_df = table_df.withColumn("domain", col("domain").cast("string"))
                table_df = table_df.withColumn(
                    "subdomain", col("subdomain").cast("string")
                )
                table_df = table_df.withColumn(
                    "confidence", col("confidence").cast("double")
                )
                table_df = table_df.withColumn(
                    "recommended_domain", col("recommended_domain").cast("string")
                )
                table_df = table_df.withColumn(
                    "recommended_subdomain", col("recommended_subdomain").cast("string")
                )
                table_df = table_df.withColumn(
                    "reasoning", col("reasoning").cast("string")
                )
                table_df = table_df.withColumn(
                    "metadata_summary", col("metadata_summary").cast("string")
                )
                unioned_df = table_df
            else:
                raise ValueError("Domain mode requires table_df to be non-None")
        else:
            raise ValueError(
                f"Invalid mode: {config.mode}. Expected 'comment', 'pi', or 'domain'."
            )
        filter_and_write_ddl(
            unioned_df, config, modified_path, table_name, current_user, current_date
        )
    else:
        logger.warning("Volume name not configured. Not writing DDL to volume.")
        table_key = f"{config.mode}_table_df"
        column_key = f"{config.mode}_column_df"
        if table_key in df and df[table_key] is not None:
            table_df = populate_log_table(
                df[table_key], config, current_user, base_path
            )
            log_metadata_generation(table_df, config, table_name, base_path)
        if column_key in df and df[column_key] is not None:
            column_df = populate_log_table(
                df[column_key], config, current_user, base_path
            )
            log_metadata_generation(column_df, config, table_name, base_path)


_lineage_unavailable = False
_lineage_cache: Dict[str, Optional[Dict[str, Any]]] = {}

_column_types_cache: Dict[str, Dict[str, str]] = {}

_customer_context_cache: List[Dict[str, Any]] = []


def _mark_lineage_unavailable(exc: Exception) -> None:
    """Log once and suppress further system.access.table_lineage attempts."""
    global _lineage_unavailable
    if not _lineage_unavailable:
        msg = (
            f"[dbxmetagen] Lineage data unavailable: {exc}\n"
            "  You may not have access to system.access.table_lineage.\n"
            "  Continuing without lineage context for this run.\n"
            "  Set include_lineage=false to suppress this warning."
        )
        logger.warning(msg)
        print(msg)
        _lineage_unavailable = True


def fetch_lineage(
    spark: "SparkSession",
    table_name: str,
    limit: int = 10,
    catalog_name: str = None,
    schema_name: str = None,
) -> Optional[Dict[str, Any]]:
    """Return upstream/downstream tables for *table_name*.

    When *catalog_name* and *schema_name* are provided, the function first
    tries to read cached lineage from ``extended_table_metadata`` (fast,
    no system-table permissions required).  On any failure it falls back to
    the live ``system.access.table_lineage`` queries.

    Results (including ``None``) are cached per *table_name* for the
    lifetime of the process so that comment + PI + domain modes don't
    each re-run the same SQL.
    """
    if table_name in _lineage_cache:
        return _lineage_cache[table_name]

    parts = table_name.split(".")
    if len(parts) != 3:
        _lineage_cache[table_name] = None
        return None
    cat, sch, tbl = parts

    # --- try cached lineage from extended_table_metadata first ---
    if catalog_name and schema_name and not _ext_metadata_unavailable:
        try:
            row = spark.sql(
                f"SELECT upstream_tables, downstream_tables "
                f"FROM {catalog_name}.{schema_name}.extended_table_metadata "
                f"WHERE table_name = '{table_name}' LIMIT 1"
            ).collect()
            if row:
                up = list(row[0]["upstream_tables"] or [])[:limit]
                down = list(row[0]["downstream_tables"] or [])[:limit]
                if up or down:
                    result = {
                        "upstream_tables": up,
                        "downstream_tables": down,
                    }
                    _lineage_cache[table_name] = result
                    return result
        except Exception:
            pass  # fall through to system table

    # --- live system table query ---
    if _lineage_unavailable:
        _lineage_cache[table_name] = None
        return None
    try:
        up = [
            r[0]
            for r in spark.sql(
                f"""
                SELECT DISTINCT CONCAT(source_table_catalog, '.', source_table_schema, '.', source_table_name)
                FROM system.access.table_lineage
                WHERE target_table_catalog = '{cat}'
                  AND target_table_schema  = '{sch}'
                  AND target_table_name    = '{tbl}'
                  AND source_table_name IS NOT NULL
                LIMIT {limit}
            """
            ).collect()
        ]
        down = [
            r[0]
            for r in spark.sql(
                f"""
                SELECT DISTINCT CONCAT(target_table_catalog, '.', target_table_schema, '.', target_table_name)
                FROM system.access.table_lineage
                WHERE source_table_catalog = '{cat}'
                  AND source_table_schema  = '{sch}'
                  AND source_table_name    = '{tbl}'
                  AND target_table_name IS NOT NULL
                LIMIT {limit}
            """
            ).collect()
        ]
        if not up and not down:
            _lineage_cache[table_name] = None
            return None
        result = {"upstream_tables": up, "downstream_tables": down}
        _lineage_cache[table_name] = result
        return result
    except Exception as e:
        _mark_lineage_unavailable(e)
        _lineage_cache[table_name] = None
        return None


# TODO: Update this to use get_generated_metadata_data_unaware() if sample size is 0 so Presidio can still use data.
def get_domain_classification(
    config: MetadataConfig, full_table_name: str
) -> Dict[str, Any]:
    """
    Generates domain classification for a given table.

    Note: Domain classification only uses the first N columns (defined by columns_per_call)
    to avoid massive prompts. In testing, along with table comments this is typically sufficient to determine business domain.

    Args:
        config: Configuration object
        full_table_name: Full table name (catalog.schema.table)

    Returns:
        Dict containing domain classification results
    """

    spark = SparkSession.builder.getOrCreate()

    domain_config = load_domain_config(
        config_path=config.domain_config_path if config.domain_config_path else None,
        bundle_path=(
            getattr(config, "ontology_bundle", None)
            if not config.domain_config_path
            else None
        ),
    )

    try:
        df = read_table_with_type_conversion(spark, full_table_name)
    except Exception as e:
        print(
            f"Skipping domain classification for {full_table_name}: unable to read table ({e})"
        )
        return {
            "domain": "unknown",
            "subdomain": None,
            "confidence": 0.0,
            "recommended_domain": None,
            "recommended_subdomain": None,
            "reasoning": f"Table unreadable: {e}",
            "metadata_summary": f"Table unreadable: {e}",
        }

    # --- Audit / system column filtering ---
    # The ``domain_column_blacklist`` config variable (comma-separated string)
    # lists column names to drop before domain classification so that
    # ubiquitous system/audit columns (e.g. _updated_at, created_at) don't
    # dilute the signal the LLM uses for domain prediction.
    #
    # Configure via:
    #   - DAB variables.yml  →  domain_column_blacklist: "_updated_at,created_at,adh_created"
    #   - Notebook widget    →  dbutils.widgets.text("domain_column_blacklist", "...")
    #
    # Only affects domain mode; comment and PII modes are unaffected.
    raw_blacklist = getattr(config, "domain_column_blacklist", None) or ""
    blacklist = set(
        s.strip()
        for s in (
            raw_blacklist.split(",")
            if isinstance(raw_blacklist, str)
            else raw_blacklist
        )
        if s.strip()
    )
    if blacklist:
        keep = [c for c in df.columns if c not in blacklist]
        if keep:
            df = df.select(keep)
        else:
            logger.warning(
                "Domain classification: all columns blacklisted for %s, using all columns",
                full_table_name,
            )

    total_columns = len(df.columns)

    # Limit columns for domain classification to avoid massive prompts
    # Use only the first chunk of columns (defined by columns_per_call)
    chunked_dfs = chunk_df(df, config.columns_per_call)
    first_chunk_df = chunked_dfs[0] if chunked_dfs else df
    columns_used = len(first_chunk_df.columns)

    logger.info(
        f"Domain classification for {full_table_name}: Using {columns_used}/{total_columns} columns (limited by columns_per_call={config.columns_per_call})"
    )

    # Bound row count to avoid full table scan for domain classification
    bounded_df = first_chunk_df.limit(int(config.sample_size) * 100)
    federation = getattr(config, "federation_mode", False)
    nrows = 0 if federation else bounded_df.count()
    sampled_df = sample_df(
        bounded_df, nrows, config.sample_size,
        federation_mode=federation,
    )

    prompt = PromptFactory.create_prompt(config, sampled_df, full_table_name)
    if getattr(config, "use_kb_comments", False):
        prompt.enrich_from_knowledge_base()
    if getattr(config, "use_ontology_context", False):
        prompt.enrich_from_ontology()
    if getattr(config, "use_customer_context", False) and (
        _customer_context_cache
        or getattr(config, "customer_context_retrieval", "exact") == "vector"
    ):
        prompt.enrich_from_customer_context(_customer_context_cache)
    prompt_messages = prompt.create_prompt_template()

    # Check prompt length to avoid excessive token usage
    check_token_length_against_num_words(prompt_messages, config)

    table_metadata = {
        "column_contents": prompt.prompt_content.get("column_contents", {}),
    }

    if config.add_metadata:
        table_metadata["column_metadata"] = prompt.prompt_content.get(
            "column_contents", {}
        ).get("column_metadata", {})
        table_metadata["table_tags"] = prompt.prompt_content.get(
            "column_contents", {}
        ).get("table_tags", "")
        table_metadata["table_constraints"] = prompt.prompt_content.get(
            "column_contents", {}
        ).get("table_constraints", "")
        table_metadata["table_comments"] = prompt.prompt_content.get(
            "column_contents", {}
        ).get("table_comments", "")

    if getattr(config, "include_lineage", False):
        table_metadata["lineage"] = prompt.prompt_content.get("lineage")

    if getattr(config, "use_customer_context", False):
        table_metadata["customer_context"] = prompt.prompt_content.get("customer_context")

    # Classify the table
    classification_result = classify_table_domain(
        table_name=full_table_name,
        table_metadata=table_metadata,
        domain_config=domain_config,
        model_endpoint=config.model,
        temperature=config.temperature,
        max_tokens=config.max_tokens,
        two_stage=getattr(config, "two_stage_classification", True),
        confidence_threshold=getattr(config, "domain_confidence_threshold", 0.5),
    )

    return classification_result


def get_generated_metadata(
    config: MetadataConfig, full_table_name: str
) -> List[Tuple[PIResponse, CommentResponse]]:
    """
    Generates metadata for a given table.
    Wraps get_generated_metadata_data_aware() to allow
    different handling when data is allowed versus disallowed.
    Currently no difference is implemented between the two routes,
    but in the future can be if needed.

    The intent here is to allow Presidio to be used,
    or skip the query to the table if data is not allowed.

    Currently, the table is still queried but with a
    limit of 0 rows if sample size is 0.

    Args:
        catalog (str): The catalog name.
        schema (str): The schema name.
        table_name (str): The table name.
        model (str): model name
        prompt_template (str): prompt template

    Returns:
        List[Dict[str, Any]]: A list of dictionaries containing the generated metadata.
    """
    spark = SparkSession.builder.getOrCreate()

    if int(config.sample_size) == 0:
        responses = get_generated_metadata_data_aware(spark, config, full_table_name)
    elif int(config.sample_size) >= 1:
        responses = get_generated_metadata_data_aware(spark, config, full_table_name)
    else:
        raise ValueError(f"Invalid sample size: {config.sample_size}")
    return responses


def _is_metric_view(spark: SparkSession, full_table_name: str) -> bool:
    """Return True if *full_table_name* is a Unity Catalog metric view."""
    parts = full_table_name.split(".")
    if len(parts) != 3:
        return False
    cat, sch, tbl = parts
    try:
        df = spark.sql(
            f"""
            SELECT table_type FROM system.information_schema.tables
            WHERE table_catalog = '{cat}' AND table_schema = '{sch}' AND table_name = '{tbl}' LIMIT 1
        """
        )
        rows = df.collect()
        return bool(rows) and rows[0].table_type in ("METRIC_VIEW", "METRIC VIEW")
    except Exception:
        return False


def _check_federation_guard(spark, catalog, schema, table_names=None, federation_mode=False):
    """Fail fast if any target tables are FOREIGN and federation_mode is off."""
    if federation_mode:
        return
    try:
        filter_clause = ""
        if table_names:
            names = ", ".join(f"'{t.split('.')[-1]}'" for t in table_names)
            filter_clause = f"AND table_name IN ({names})"
        rows = spark.sql(f"""
            SELECT table_name FROM system.information_schema.tables
            WHERE table_catalog = '{catalog}' AND table_schema = '{schema}'
              AND table_type = 'FOREIGN'
              AND data_source_format != 'VECTOR_INDEX_FORMAT'
              {filter_clause} LIMIT 5
        """).collect()
        foreign = [r.table_name for r in rows]
        if foreign:
            raise ValueError(
                f"Tables {foreign} are federated (FOREIGN) but federation_mode is not enabled. "
                f"Set federation_mode=true to safely query federated tables. Without it, "
                f"operations like TABLESAMPLE, df.sample(), and DESCRIBE EXTENDED will fail "
                f"or pull excessive data from the external source."
            )
    except ValueError:
        raise
    except Exception as e:
        raise ValueError(
            f"Cannot verify whether tables in {catalog}.{schema} are federated "
            f"(information_schema query failed: {e}). Set federation_mode=true if "
            f"targeting federated catalogs, or fix access to information_schema."
        ) from e


def get_generated_metadata_data_aware(
    spark: SparkSession, config: MetadataConfig, full_table_name: str
):
    """
    Generates metadata for a given table.

    Args:
        spark (SparkSession): The Spark session.
        config (MetadataConfig): The configuration.
        full_table_name (str): The full table name.

    Returns:
        List[Tuple[PIResponse, CommentResponse]]: A list of tuples containing the generated metadata.
    """
    if _is_metric_view(spark, full_table_name):
        print(
            f"Skipping metric view {full_table_name} (not supported for data-aware metadata generation)"
        )
        return []

    # Use SQL-based reading with type conversion to handle VARIANT in Spark Connect
    try:
        df = read_table_with_type_conversion(spark, full_table_name)
    except Exception as e:
        print(f"Skipping {full_table_name}: unable to read table ({e})")
        return []
    # Pre-LLM override exclusion: skip columns that already have overrides
    if config.allow_manual_override and config.mode in ("comment", "pi"):
        csv_path = getattr(config, "override_csv_path", "metadata_overrides.csv")
        override_cols = get_override_column_set(csv_path, config, full_table_name)
        if override_cols:
            override_cols_lower = {c.lower() for c in override_cols}
            remaining = [c for c in df.columns if c.lower() not in override_cols_lower]
            if remaining:
                print(
                    f"Excluded {len(override_cols)} overridden columns from LLM: {sorted(override_cols)}"
                )
                df = df.select(remaining)
            else:
                print(
                    f"All {len(override_cols)} columns have overrides, skipping LLM entirely"
                )
                return []

    responses = []
    if getattr(config, "federation_mode", False):
        nrows = 0
    else:
        nrows = df.count()
    column_chunks = chunk_column_names(df.columns, config.columns_per_call)
    # One sample read for the whole table; chunks are sliced from it in pandas.
    pool = sample_table_pdf(df, nrows, config) if column_chunks else None
    chat_response = None
    # Table-level lookups (tags, constraints, comment, KB, ontology, ...) are
    # fetched once and shared by every chunk's prompt.
    table_context = TableContext()
    for i, chunk_columns in enumerate(column_chunks):
        sampled_chunk = select_chunk_rows(pool, chunk_columns, int(config.sample_size))
        prompt = PromptFactory.create_prompt(
            config, sampled_chunk, full_table_name, table_context=table_context
        )
        if getattr(config, "use_kb_comments", False):
            prompt.enrich_from_knowledge_base()
        if getattr(config, "use_ontology_context", False):
            prompt.enrich_from_ontology()
        if getattr(config, "use_customer_context", False) and (
            _customer_context_cache
            or getattr(config, "customer_context_retrieval", "exact") == "vector"
        ):
            prompt.enrich_from_customer_context(_customer_context_cache)
        prompt_messages = prompt.create_prompt_template()
        check_token_length_against_num_words(prompt_messages, config)
        # One generator (and so one chat client) per table, reused across chunks.
        # Building it can mean a WorkspaceClient + auth round trip; per-table rather
        # than per-run because the client holds a bearer token captured at init.
        if chat_response is None:
            if config.registered_model_name != "default":
                chat_response = call_registered_model(config)
            else:
                chat_response = MetadataGeneratorFactory.create_generator(config)
        response, _ = chat_response.get_responses(
            prompt_messages, prompt.prompt_content
        )
        # Carry the chunk's REAL column names on the response so append_column_rows() can
        # resolve LLM descriptions to columns by name (not by position). `chunk_columns`
        # holds the true column names for this chunk. Never let name-capture break generation.
        try:
            response._source_columns = list(chunk_columns)
        except Exception:
            logger.debug("Could not capture source columns for %s chunk %d", full_table_name, i)
        # Store presidio results with the response for PI mode
        if hasattr(prompt, "deterministic_results"):
            response.presidio_results = prompt.deterministic_results
        responses.append(response)
    return responses


def check_token_length_against_num_words(prompt: str, config: MetadataConfig):
    """
    This function is not intended to catch every instance of overflowing token length, but to avoid significant overflow. Specifically, we compare the number of words in the prompt to the maximum number of tokens allowed in the model. If the number of words exceeds the maximum, an error is raised. This is potentially quite a conservative metric.
    """
    num_words = len(str(prompt).split())
    if num_words > config.max_prompt_length:
        raise ValueError(
            "Number of words in prompt exceeds max_tokens. Please reduce the number of columns or increase max_tokens."
        )
    else:
        return num_words


def review_and_generate_metadata(
    config: MetadataConfig,
    full_table_name: str,
    coverage: Optional[Dict[str, Any]] = None,
) -> Tuple[DataFrame, DataFrame]:
    """
    Reviews and generates metadata for a list of tables based on the mode.

    Args:
        catalog (str): The catalog name.
        schema (str): The schema name.
        table_names (str): A list of table names.
        model (str): model name
        mode (str): Mode to determine whether to process 'pi', 'comment', or 'domain'
        coverage (dict, optional): Accumulator from ``_new_column_coverage()``. When
            given, it is filled with how many of the table's columns got metadata
            (comment and pi modes), so the caller can report gaps.

    Returns:
        Tuple[DataFrame, DataFrame]: DataFrames containing the generated metadata.
    """
    table_rows = []
    column_rows = []

    if config.mode == "domain":
        domain_result = get_domain_classification(config, full_table_name)
        tokenized_full_table_name = replace_catalog_name(config, full_table_name)
        table_rows = append_domain_table_row(
            table_rows,
            full_table_name,
            domain_result,
            tokenized_full_table_name,
        )
        return rows_to_df(column_rows, config), rows_to_df(table_rows, config)

    # Standard flow for comment and pi modes
    responses = get_generated_metadata(config, full_table_name)
    if coverage is None:
        coverage = _new_column_coverage()
    for response in responses:
        tokenized_full_table_name = replace_catalog_name(config, full_table_name)
        if config.mode == "comment":
            table_rows = append_table_row(
                table_rows, full_table_name, response, tokenized_full_table_name
            )
        column_rows = append_column_rows(
            config, column_rows, full_table_name, response, tokenized_full_table_name,
            coverage=coverage,
        )
    if coverage["missing"]:
        logger.error(
            "%s: %d of %d column(s) got no metadata this run (%d chunk(s) refused for "
            "malformed model output). Logged as 'Partial success' in table_processing_log; "
            "re-run to fill.",
            full_table_name, len(coverage["missing"]), coverage["expected"],
            coverage["refused_chunks"],
        )

    # Inject synthetic rows for pre-LLM excluded override columns
    if config.allow_manual_override and config.mode in ("comment", "pi"):
        csv_path = getattr(config, "override_csv_path", "metadata_overrides.csv")
        override_data = load_override_data_for_table(csv_path, config, full_table_name)
        if override_data:
            tokenized_full_table_name = replace_catalog_name(config, full_table_name)
            # Validate against actual source table columns
            spark = SparkSession.builder.getOrCreate()
            source_cols_lower = {
                f.name.lower()
                for f in spark.sql(f"SELECT * FROM {quote_fqn(full_table_name)}").schema.fields
            }
            for col_name, values in override_data.items():
                if col_name.lower() not in source_cols_lower:
                    logger.warning(
                        "Override column '%s' not in source table %s -- skipping synthetic row",
                        col_name,
                        full_table_name,
                    )
                    continue
                column_rows = append_override_row(
                    column_rows,
                    full_table_name,
                    tokenized_full_table_name,
                    col_name,
                    values,
                    config,
                )

    return rows_to_df(column_rows, config), rows_to_df(table_rows, config)


def replace_catalog_name(config, full_table_name):
    """
    Replaces __CATALOG_NAME__ in a string with the actual catalog name from a fully scoped table name.

    Args:
        config (MetadataConfig): Configuration object containing setup parameters.
        full_table_name (str): The fully scoped table name.

    Returns:
        str: The string with the catalog name replaced.
    """
    catalog_tokenizable = config.catalog_tokenizable
    parts = full_table_name.split(".")
    if len(parts) != 3:
        raise ValueError("full_table_name must be in the format 'catalog.schema.table'")
    catalog_name, schema_name, table_name = parts
    if config.format_catalog:
        replaced_catalog_name = catalog_tokenizable.replace(
            "__CATALOG_NAME__", catalog_name
        ).format(env=config.env)
    else:
        replaced_catalog_name = catalog_tokenizable.replace(
            "__CATALOG_NAME__", catalog_name
        )
    logger.debug("Replaced catalog name: %s", replaced_catalog_name)
    return f"{replaced_catalog_name}.{schema_name}.{table_name}"


def log_missing_governance_tags(error_msg: str, ddl_statement: str) -> None:
    """
    Log the missing governance tags.
    """

    missing_tags = []
    failed_statements = []

    if "TAG_NOT_FOUND" in error_msg or "tag" in error_msg.lower():
        if "SET TAGS" in ddl_statement or "SET TAG ON" in ddl_statement.upper():
            # Handles both ALTER TABLE ... SET TAGS ('key' = 'val') and
            # SET TAG ON TABLE/COLUMN ... key = 'val' formats
            tag_pattern = r"'?(\w+)'?\s*="
            tags = re.findall(tag_pattern, ddl_statement)
            for tag in tags:
                if tag not in missing_tags:
                    missing_tags.append(tag)
            print(f"  Missing governance tags detected: {', '.join(tags)}")
            print(f"   Statement: {ddl_statement}")
            failed_statements.append(
                {
                    "statement": ddl_statement,
                    "error": "Missing governance tags",
                    "tags": tags,
                }
            )
        else:
            print(f"  Error applying DDL: {ddl_statement}")
            failed_statements.append({"statement": ddl_statement, "error": error_msg})
    else:
        print(f" Error applying DDL: {error_msg}")
        failed_statements.append({"statement": ddl_statement, "error": error_msg})
    return missing_tags, failed_statements


def _is_column_level_ddl(ddl: str) -> bool:
    upper = ddl.upper()
    return "COMMENT ON COLUMN" in upper or "ALTER COLUMN" in upper or "SET TAG ON COLUMN" in upper


_COL_DDL_RE_COMMENT_ON = re.compile(
    r"COMMENT\s+ON\s+COLUMN\s+(.+?)\.`([^`]+)`\s+IS\s+([\"'])(.*?)\3",
    re.IGNORECASE | re.DOTALL,
)
_COL_DDL_RE_ALTER = re.compile(
    r"ALTER\s+TABLE\s+(\S+)\s+ALTER\s+COLUMN\s+`([^`]+)`\s+COMMENT\s+([\"'])(.*?)\3",
    re.IGNORECASE | re.DOTALL,
)


def _parse_column_ddl(ddl: str):
    """Extract (table_name, col_name, comment) from a single-column DDL string."""
    m = _COL_DDL_RE_COMMENT_ON.search(ddl)
    if m:
        return m.group(1), m.group(2), m.group(4)
    m = _COL_DDL_RE_ALTER.search(ddl)
    if m:
        return m.group(1), m.group(2), m.group(4)
    return None, None, None


def _batch_column_comment_ddl(table_name: str, col_comments: list) -> str:
    """Build one ALTER TABLE ... ALTER COLUMN with comma-separated column comments (DBR 16.3+).

    Grammar matches Databricks docs: one ALTER COLUMN, then ``col COMMENT "..."`` per column
    separated by commas (not repeated ALTER COLUMN keywords).
    """
    parts = []
    for col, comment in col_comments:
        safe = comment.replace('""', "'").replace('"', "'")
        parts.append(f'`{col}` COMMENT "{safe}"')
    return f"ALTER TABLE {table_name} ALTER COLUMN {', '.join(parts)}"


# Columns per batched comment statement. Keeps one failing column from costing a whole wide
# table, and keeps each statement a manageable size.
_COMMENT_BATCH_SIZE = 100


def _apply_column_comments_batched(spark, col_comments: dict, on_failure) -> int:
    """Apply column comments one batched statement per chunk, retrying a failed chunk column by column.

    ``col_comments`` maps table -> [(column, comment, original_ddl), ...]. Each chunk of up to
    ``_COMMENT_BATCH_SIZE`` columns is one ALTER TABLE ... ALTER COLUMN statement. If it fails
    (e.g. one column was dropped or renamed since generation, or a view the job doesn't own),
    each column in that chunk is applied on its own with its original statement, so one bad
    column no longer loses the whole table. ``on_failure(ddl, exc)`` records each column that
    still fails. Tables with the same column twice (not allowed in one statement) go column by
    column. Returns the number of column comments applied.
    """
    success = 0
    for tbl, items in col_comments.items():
        names = [c.lower() for c, _, _ in items]
        if len(set(names)) != len(names):
            chunks = [[it] for it in items]
        else:
            chunks = [items[i:i + _COMMENT_BATCH_SIZE] for i in range(0, len(items), _COMMENT_BATCH_SIZE)]
        for chunk in chunks:
            if len(chunk) > 1:
                batched = _batch_column_comment_ddl(tbl, [(c, cm) for c, cm, _ in chunk])
                try:
                    spark.sql(batched)
                    success += len(chunk)
                    logger.info("Applied %d column comments for %s in 1 statement", len(chunk), tbl)
                    continue
                except Exception as e:
                    logger.warning(
                        "Batch DDL failed for %s (%d cols), retrying one column at a time: %s",
                        tbl, len(chunk), extract_concise_error(e),
                    )
            for _col, _comment, ddl in chunk:
                try:
                    spark.sql(ddl)
                    success += 1
                except Exception as e:
                    on_failure(ddl, e)
    return success


def _can_batch_ddl() -> bool:
    """Whether to try batching column comments into one ALTER TABLE ... ALTER COLUMN.

    Batch unless the runtime is positively known to be older than DBR 16.3 (the first version
    with multi-column ALTER COLUMN). Serverless reports DATABRICKS_RUNTIME_VERSION as
    ``client.N.M`` and Databricks Apps don't set it; both now try the batch, because a failed
    batch is retried column by column (see _apply_column_comments_batched), so the worst case
    is today's one-statement-per-column behaviour. Versions are compared as (major, minor), so
    e.g. 16.10 counts as newer than 16.3.
    """
    dbr = os.environ.get("DATABRICKS_RUNTIME_VERSION")
    if not dbr:
        return True
    m = re.match(r"^(\d+)\.(\d+)", dbr.strip())
    if not m:
        return True  # e.g. client.2.5 (serverless): try the batch; the fallback covers failure
    return (int(m.group(1)), int(m.group(2))) >= (16, 3)

def apply_comment_ddl(df: DataFrame, config: MetadataConfig) -> dict:
    """
    Applies the comment DDL statements stored in the DataFrame to the table.

    On DBR 16.3+ batches all column comments per table into one ALTER TABLE ...
    ALTER COLUMN statement (comma-separated columns) to reduce round-trips.

    Args:
        df (DataFrame): The DataFrame containing the DDL statements.

    Returns:
        dict: Summary of DDL application including any missing tags
    """
    from collections import defaultdict

    spark = SparkSession.builder.getOrCreate()
    ddl_statements = df.select("ddl").collect()
    missing_tags = []
    failed_statements = []
    success_count = 0

    if config.dry_run:
        return {
            "success_count": 0,
            "failed_count": 0,
            "missing_tags": [],
            "failed_statements": [],
        }

    # Certified-asset apply gate (shared policy; see certification.py). Generation already
    # happened -- this only decides whether generated DDL reaches a UC-certified asset.
    # block -> skip certified (fail CLOSED if certification is unreadable); warn -> apply but
    # log (skip only if skip_certified_assets set); allow -> no gate.
    from dbxmetagen.certification import gate_ddls
    _ddls = [row["ddl"] for row in ddl_statements if row["ddl"]]
    skipped_certified = 0
    try:
        _to_apply, _cert_hits, _action = gate_ddls(
            spark,
            _ddls,
            getattr(config, "certified_apply_policy", "warn"),
            getattr(config, "skip_certified_assets", False),
        )
    except RuntimeError as exc:
        # block policy + certification unreadable -> fail closed: apply nothing.
        logger.error("Certified apply gate aborted (nothing applied): %s", exc)
        return {
            "success_count": 0,
            "failed_count": 0,
            "missing_tags": [],
            "failed_statements": [],
            "skipped_certified": len(_ddls),
        }
    if _action == "skipped":
        skipped_certified = len(_cert_hits)
    ddl_statements = [{"ddl": d} for d in _to_apply]

    use_batch = _can_batch_ddl()

    if use_batch:
        table_level_ddls = []
        col_comments = defaultdict(list)  # table -> [(col, comment), ...]

        for row in ddl_statements:
            ddl = row["ddl"]
            if _is_column_level_ddl(ddl):
                tbl, col, comment = _parse_column_ddl(ddl)
                if tbl and col and comment is not None:
                    col_comments[tbl].append((col, comment, ddl))
                else:
                    table_level_ddls.append(ddl)
            else:
                table_level_ddls.append(ddl)

        # Apply table-level DDLs (table comments, tags, etc.) individually
        for ddl in table_level_ddls:
            try:
                spark.sql(ddl)
                success_count += 1
            except Exception as e:
                concise_error = extract_concise_error(e)
                logger.error("Error applying DDL: %s", concise_error)
                if "Tag policy violation" in concise_error:
                    match = re.search(r"'(\w+)' cannot be set to '(\S+)'", concise_error)
                    if match:
                        missing_tags.append(f"{match.group(1)}={match.group(2)}")
                failed_statements.append({"statement": ddl, "error": concise_error})

        # Apply batched column comments (chunks of up to _COMMENT_BATCH_SIZE per statement); a
        # failed chunk is retried column by column so one bad column doesn't lose the table.
        def _record_column_failure(ddl, e):
            concise_error = extract_concise_error(e)
            logger.error("Error applying DDL: %s", concise_error)
            if "Tag policy violation" in concise_error:
                match = re.search(r"'(\w+)' cannot be set to '(\S+)'", concise_error)
                if match:
                    missing_tags.append(f"{match.group(1)}={match.group(2)}")
            failed_statements.append({"statement": ddl, "error": concise_error})

        success_count += _apply_column_comments_batched(spark, col_comments, _record_column_failure)
    else:
        # Fallback: per-statement execution (DBR < 16.3 or unknown client.* runtime)
        for row in ddl_statements:
            ddl_statement = row["ddl"]
            try:
                spark.sql(ddl_statement)
                success_count += 1
            except Exception as e:
                concise_error = extract_concise_error(e)
                logger.error("Error applying DDL: %s", concise_error)
                if "Tag policy violation" in concise_error:
                    match = re.search(r"'(\w+)' cannot be set to '(\S+)'", concise_error)
                    if match:
                        missing_tags.append(f"{match.group(1)}={match.group(2)}")
                failed_statements.append({"statement": ddl_statement, "error": concise_error})

    if missing_tags:
        logger.warning(
            "Failed to set the following tags due to tag policy restrictions: %s",
            ", ".join(missing_tags),
        )

    return {
        "success_count": success_count,
        "failed_count": len(failed_statements),
        "missing_tags": missing_tags,
        "failed_statements": failed_statements,
        "skipped_certified": skipped_certified,
    }


def split_and_hardcode_df(df, config):
    """
    Splits the DataFrame and hardcodes the classification.

    Works for both table and column DataFrames.

    Does not handle all mode types, need to manage the conditional in process_and_add_ddl.
    """
    if df is not None:
        df = split_name_for_df(df)
        df = hardcode_classification(df, config)
        return df

    logger.info(
        "df is none during processing. Expected for table df for pi, and column df for domain."
    )
    return None


def process_and_add_ddl(config: MetadataConfig, table_name: str) -> DataFrame:
    """
    Processes the metadata, splits the DataFrame based on 'table' values,
    applies DDL functions, and returns a unioned DataFrame.

    Args:
        catalog (str): The catalog name data is being read from and written to.
        dest_schema (str): The destination schema name.
        table_names (str): A list of table names.
        model (str): The model name.

    Returns:
        DataFrame: The unioned DataFrame with DDL statements added.
    """
    coverage = _new_column_coverage()
    column_df, table_df = review_and_generate_metadata(
        config, table_name, coverage=coverage
    )
    column_df = split_and_hardcode_df(column_df, config)
    table_df = split_and_hardcode_df(table_df, config)

    if column_df is None and table_df is None:
        logger.warning(
            f"Skipping {table_name}: no metadata could be generated "
            "(table may be unreadable, have no columns, or use an unsupported format)"
        )
        return {
            "_skip_reason": "No metadata generated (table may be unreadable or have no columns)"
        }

    if config.allow_manual_override:
        csv_path = getattr(config, "override_csv_path", "metadata_overrides.csv")
        print(
            f"[override] allow_manual_override=True, mode={config.mode}, csv_path='{csv_path}'"
        )
        if column_df is not None:
            column_df = override_metadata_from_csv(
                column_df, csv_path, config, df_label="column_df"
            )
        # For comment mode, table_df override is applied INSIDE add_ddl_to_dfs
        # after summarize_table_content so the override isn't destroyed.
        if table_df is not None and config.mode != "comment":
            table_df = override_metadata_from_csv(
                table_df, csv_path, config, df_label="table_df"
            )
    else:
        print("[override] allow_manual_override=False, skipping overrides")

    dfs = add_ddl_to_dfs(config, table_df, column_df, table_name)
    if config.mode in ("comment", "pi") and isinstance(dfs, dict):
        dfs[_COLUMN_COVERAGE_KEY] = coverage
    return dfs


def hardcode_classification(df, config):
    """
    Hardcodes the classification for the DataFrame.

    Args:
        df (DataFrame): The DataFrame to hardcode the classification for.
        config (MetadataConfig): The configuration object.

    Returns:
        DataFrame: The DataFrame with the classification hardcoded.
    """
    df = replace_medical_information_with_phi(df, config)
    df = set_protected_classification(df, config)
    return df


def split_name_for_df(df):
    """
    Splits the fully scoped table name for the DataFrame.

    Args:
        df (DataFrame): The DataFrame to split the fully scoped table name for.

    Returns:
        DataFrame: The DataFrame with the fully scoped table name split.
    """
    if df is not None:
        has_column_content = "column_content" in df.columns
        if has_column_content:
            original_column_content_type = str(
                df.select("column_content").schema.fields[0].dataType
            )

        df = split_fully_scoped_table_name(df, "table")

        if has_column_content and "column_content" in df.columns:
            df = df.withColumn("column_content", col("column_content").cast("string"))
            final_column_content_type = str(
                df.select("column_content").schema.fields[0].dataType
            )

        logger.info(
            "df columns after generating metadata in process_and_add_ddl %s", df.columns
        )
    return df


def add_ddl_to_dfs(config, table_df, column_df, table_name):
    """
    Adds DDL to the DataFrames.

    Args:
        config (MetadataConfig): The configuration object.
        table_df (DataFrame): The table DataFrame.
        column_df (DataFrame): The column DataFrame.
        table_name (str): The name of the table.

    Raises:
        ValueError: If the mode is invalid.

    Returns:
        dict: A dictionary containing the DataFrames.
    """
    dfs = {}
    if config.mode == "comment":

        if table_df is not None:
            summarized_table_df = summarize_table_content(table_df, config, table_name)
            summarized_table_df = split_name_for_df(summarized_table_df)
            if config.allow_manual_override:
                csv_path = getattr(
                    config, "override_csv_path", "metadata_overrides.csv"
                )
                summarized_table_df = override_metadata_from_csv(
                    summarized_table_df, csv_path, config, df_label="table_df"
                )
        else:
            summarized_table_df = None

        if column_df is not None and "column_content" in column_df.columns:
            column_df = column_df.withColumn(
                "column_content", col("column_content").cast("string")
            )

        dfs["comment_table_df"] = add_ddl_to_table_comment_df(
            summarized_table_df, "ddl"
        )
        dfs["comment_column_df"] = add_ddl_to_column_comment_df(column_df, "ddl")

        if config.apply_ddl:
            dfs["ddl_results"] = apply_ddl_to_tables(dfs, config)
    elif config.mode == "pi":
        dfs["pi_column_df"] = add_column_ddl_to_pi_df(config, column_df, "ddl")
        table_df = create_pi_table_df(dfs["pi_column_df"], table_name, config)
        if table_df is not None:
            table_df = set_protected_classification(table_df, config)
            table_df = add_table_ddl_to_pi_df(config, table_df, "ddl")
            dfs["pi_table_df"] = table_df
        else:
            logger.error(
                "[DEBUG] WARNING: table_df is None! No table-level DDL will be generated!"
            )
        if config.apply_ddl or config.apply_tags:
            dfs["ddl_results"] = apply_ddl_to_tables(dfs, config)
    elif config.mode == "domain":
        if table_df is not None:
            table_df = add_ddl_to_domain_table_df(table_df, "ddl", config)
            dfs["domain_table_df"] = table_df
        else:
            logger.error(
                "[DEBUG] WARNING: table_df is None! No domain DDL will be generated!"
            )
        dfs["domain_column_df"] = None
        if config.apply_ddl or config.apply_tags:
            dfs["ddl_results"] = apply_ddl_to_tables(dfs, config)
    else:
        raise ValueError("Invalid mode. Use 'pi', 'comment', or 'domain'.")
    return dfs


def add_ddl_to_domain_table_df(
    table_df: DataFrame, ddl_col_name: str, config
) -> DataFrame:
    """
    Adds DDL statements to domain classification DataFrame.

    Args:
        table_df (DataFrame): The DataFrame containing domain classifications.
        ddl_col_name (str): The name of the DDL column to add.
        config: Configuration object with tag names.

    Returns:
        DataFrame: The DataFrame with DDL statements added.
    """
    if table_df is None:
        return None

    if "domain" in table_df.columns:
        table_df = table_df.withColumn("domain", col("domain").cast("string"))
    if "subdomain" in table_df.columns:
        table_df = table_df.withColumn("subdomain", col("subdomain").cast("string"))

    generate_domain_ddl = udf(_create_table_domain_ddl_func(config), StringType())

    result_df = table_df.withColumn(
        ddl_col_name,
        generate_domain_ddl("tokenized_table", "domain", "subdomain"),
    )

    # Keep column_content for logging purposes
    if "column_content" in result_df.columns:
        result_df = result_df.withColumn(
            "column_content", col("column_content").cast("string")
        )

    return result_df


def apply_ddl_to_tables(dfs, config):
    """
    Applies DDL to the tables.

    Args:
        dfs (DataFrame): The DataFrame containing the DDL statements.
        config (MetadataConfig): The configuration object.

    Returns:
        dict: Summary of DDL application results
    """
    table_df = dfs.get(f"{config.mode}_table_df")
    column_df = dfs.get(f"{config.mode}_column_df")

    results = {"table_results": {}, "column_results": {}, "all_missing_tags": []}

    if table_df is not None:
        results["table_results"] = apply_comment_ddl(table_df, config)
        if results["table_results"]["missing_tags"]:
            results["all_missing_tags"].extend(results["table_results"]["missing_tags"])

    if column_df is not None:
        results["column_results"] = apply_comment_ddl(column_df, config)
        if results["column_results"]["missing_tags"]:
            for tag in results["column_results"]["missing_tags"]:
                if tag not in results["all_missing_tags"]:
                    results["all_missing_tags"].append(tag)

    print_ddl_summary(results, config)

    return results


def print_ddl_summary(results, config):
    """
    Prints a formatted summary of DDL application results.

    Args:
        results (dict): Results dictionary from apply_ddl_to_tables
        config (MetadataConfig): Configuration object
    """
    print("\n" + "=" * 80)
    print("DDL APPLICATION SUMMARY")
    print("=" * 80)

    total_success = 0
    total_failed = 0

    if results["table_results"]:
        total_success += results["table_results"]["success_count"]
        total_failed += results["table_results"]["failed_count"]
        print(
            f"Table DDL: {results['table_results']['success_count']} succeeded, {results['table_results']['failed_count']} failed"
        )

    if results["column_results"]:
        total_success += results["column_results"]["success_count"]
        total_failed += results["column_results"]["failed_count"]
        print(
            f"Column DDL: {results['column_results']['success_count']} succeeded, {results['column_results']['failed_count']} failed"
        )

    print(f"\nTotal: {total_success} succeeded, {total_failed} failed")

    # Show failures
    if total_failed > 0:
        print("\n" + "-" * 80)
        print("FAILED DDL STATEMENTS:")
        print("-" * 80)

        if results["table_results"] and results["table_results"]["failed_statements"]:
            for i, fail in enumerate(results["table_results"]["failed_statements"], 1):
                # Security: Do not print full DDL (may contain sensitive data in comments)
                stmt_preview = (
                    fail["statement"][:100] + "..."
                    if len(fail["statement"]) > 100
                    else fail["statement"]
                )
                print(f"\n#{i} Statement preview: {stmt_preview}")
                err_msg = fail["error"][:200] + (
                    "..." if len(fail["error"]) > 200 else ""
                )
                print(f"Error: {err_msg}")

        if results["column_results"] and results["column_results"]["failed_statements"]:
            for i, fail in enumerate(results["column_results"]["failed_statements"], 1):
                stmt_preview = (
                    fail["statement"][:100] + "..."
                    if len(fail["statement"]) > 100
                    else fail["statement"]
                )
                print(f"\n#{i} Statement preview: {stmt_preview}")
                err_msg = fail["error"][:200] + (
                    "..." if len(fail["error"]) > 200 else ""
                )
                print(f"Error: {err_msg}")

    # Show missing tags
    if results["all_missing_tags"]:
        print("\n" + "-" * 80)
        print("MISSING GOVERNANCE TAGS:")
        print("-" * 80)
        for tag in results["all_missing_tags"]:
            print(f"  - {tag}")
        print("\nTo create these tags, run:")
        for tag in results["all_missing_tags"]:
            print(f"  CREATE TAG {config.catalog_name}.{tag};")

    print("=" * 80 + "\n")


def create_pi_table_df(
    column_df: DataFrame, table_name: str, config: MetadataConfig
) -> DataFrame:
    """
    Creates a DataFrame for PI information at the table level.
    Can be expanded to indicate the type of PI, but for tables it's a
    little more complicated because they can contain multiple, or
    even have PI that results from multiple columns, such as PHI
    that are not present in individual columns.

    Args:
        column_df (DataFrame): The DataFrame containing PI information at the column level.
        table_name (str): The name of the table.
        config (MetadataConfig): The configuration object.
    Returns:
        DataFrame: A DataFrame with PI information at the table level.
    """
    # First check all rows to determine classification
    all_rows = column_df.filter(col("type").isNotNull())
    table_subclassification = determine_table_classification(all_rows)

    # Filter out None types only for confidence calculation
    pi_rows = column_df.filter((col("type").isNotNull()) & (col("type") != "None"))

    # If all columns are "None", still create a table row if configured to tag None fields
    if pi_rows.count() == 0:
        # Check if we should tag None fields (uses existing config variable)
        # This variable also controls column-level None tagging elsewhere
        if not config.tag_none_fields:
            return None

        # Use all_rows for creating the table entry with "None" classification
        max_confidence = all_rows.agg(spark_max("confidence")).first()[0]
        base_row = all_rows.limit(1)
    else:
        # Use first() instead of collect() for single aggregate values
        max_confidence = pi_rows.agg(spark_max("confidence")).first()[0]
        base_row = pi_rows.limit(1)

    print("\n\ntable_subclassification:\n", table_subclassification)
    if config.use_protected_classification_for_table:
        table_classification = get_protected_classification_for_table(
            table_subclassification
        )
    else:
        table_classification = table_subclassification
    print("\n\ntable_subclassification:\n", table_subclassification)
    table_name = table_name.split(".")[-1]
    print("table_classification", table_classification)
    print("table_subclassification", table_subclassification)

    pi_table_row = (
        base_row.drop("ddl_type")
        .drop("confidence")
        .drop("ddl")
        .withColumn("ddl_type", lit("table"))
        .withColumn("confidence", lit(max_confidence))
        .withColumn("column_name", lit("None"))
        .withColumn("type", lit(table_subclassification))
        .withColumn("classification", lit(table_classification))
        .withColumn("table_name", lit(table_name))
    )
    return pi_table_row


def determine_table_classification(pi_rows: DataFrame) -> str:
    """
    Determines the classification based on the values in the 'classification' column of the pi_rows DataFrame.

    Args:
        pi_rows (DataFrame): The DataFrame containing PI information.

    Returns:
        str: The determined classification.
    """
    classification_set = set(pi_rows.select(collect_set("type")).first()[0])

    if classification_set == {} or not classification_set:
        return "None"
    elif classification_set == {"None"}:  # No PI information. Only case, done.
        return "None"
    elif classification_set == {"pii"} or classification_set == {"pii", "None"}:
        return "pii"
    elif (
        "pci" in classification_set
        and not {"phi", "medical_information"} & classification_set
    ):
        return "pci"
    elif classification_set == {"medical_information"} or classification_set == {
        "medical_information",
        "None",
    }:
        return "medical_information"
    elif (
        ("phi" in classification_set)
        or ({"pii", "medical_information"}.issubset(classification_set))
    ) and "pci" not in classification_set:
        return "phi"
    elif "pci" in classification_set and (
        "phi" in classification_set or "medical_information" in classification_set
    ):
        return "all"
    else:
        return "Unknown"


def get_protected_classification_for_table(table_classification: str) -> str:
    """
    Determines the classification based on the values in the 'classification'
    column of the pi_rows DataFrame.

    Returns "protected" only if table_classification represents actual PI.
    Returns "None" (string) if table_classification is None or the string "None",
    to be consistent with column-level classifications.
    """
    if table_classification is not None and table_classification != "None":
        return "protected"
    return "None"


def summarize_table_content(table_df, config, table_name):
    """Create a new completion class for this."""
    n_rows = table_df.count()
    if n_rows > 1:
        summarizer = TableCommentSummarizer(config, table_df)
        summary = summarizer.summarize_comments(table_name)

        if summary is None:
            summary = "No table summary available"
        elif not isinstance(summary, str):
            summary = str(summary)

        summary_df = table_df.limit(1).withColumn("column_content", lit(summary))
        return summary_df
    if n_rows == 1:
        return table_df
    raise ValueError("No table rows found during summarization...")


def setup_ddl(config: MetadataConfig) -> Optional[str]:
    """
    Creates a schema volume if it does not already exist.

    Args:
        setup_params (Dict[str, Any]): A dictionary containing setup parameters including:
            - catalog (str): The catalog name.
            - dest_schema (str): The destination schema name.
            - volume_name (str): The volume name.
    """
    spark = SparkSession.builder.getOrCreate()
    ### Add error handling here
    if config.schema_name:
        spark.sql(
            f"CREATE SCHEMA IF NOT EXISTS {config.catalog_name}.{config.schema_name};"
        )
    volume_sql = f"CREATE VOLUME IF NOT EXISTS {config.catalog_name}.{config.schema_name}.{config.volume_name};"

    if config.volume_name:
        spark.sql(volume_sql)
        review_output_path = f"/Volumes/{config.catalog_name}/{config.schema_name}/{config.volume_name}/{sanitize_user_identifier(config.current_user)}/reviewed_outputs/"
        os.makedirs(review_output_path, exist_ok=True)
        return review_output_path
    return None


def create_tables(config: MetadataConfig) -> None:
    """
    Creates a schema volume if it does not already exist.

    Args:
        setup_params (Dict[str, Any]): A dictionary containing setup parameters including:
            - catalog (str): The catalog name.
            - dest_schema (str): The destination schema name.
            - control_table (str): The destination table used for tracking table queue.
    """
    spark = SparkSession.builder.getOrCreate()
    if config.control_table:
        formatted_control_table = get_control_table(config)
        logger.info("Formatted control table...", formatted_control_table)
        spark.sql(
            f"""CREATE TABLE IF NOT EXISTS {config.catalog_name}.{config.schema_name}.{formatted_control_table} (
                table_name STRING,
                _mode STRING,
                _updated_at TIMESTAMP,
                _deleted_at TIMESTAMP,
                _job_id STRING,
                _run_id STRING,
                _claimed_by STRING,
                _claimed_at TIMESTAMP,
                _status STRING,
                _error_message STRING
            )"""
        )
        # Backward compat: add _mode column to existing control tables
        full_control = (
            f"{config.catalog_name}.{config.schema_name}.{formatted_control_table}"
        )
        add_column_if_not_exists(spark, full_control, "_mode", "STRING")


def instantiate_metadata_objects(
    env, mode, catalog_name=None, schema_name=None, table_names=None, base_url=None
):
    """By default, variables from variables.yml will be used.
    If widget values are provided, they will override."""
    METADATA_PARAMS = {"table_names": table_names}
    if catalog_name and catalog_name != "":
        METADATA_PARAMS["catalog_name"] = catalog_name
    if schema_name and schema_name != "":
        METADATA_PARAMS["dest_schema"] = schema_name
    if mode and mode != "":
        METADATA_PARAMS["mode"] = mode
    if mode and mode != "":
        METADATA_PARAMS["env"] = env
    if base_url and base_url != "":
        METADATA_PARAMS["base_url"] = base_url
    return METADATA_PARAMS


def trim_whitespace_from_df(df: DataFrame) -> DataFrame:
    """
    Trims whitespace from all string columns in the DataFrame.

    Args:
        df (DataFrame): The input DataFrame.

    Returns:
        DataFrame: The DataFrame with trimmed string columns.
    """
    string_columns = [
        field.name
        for field in df.schema.fields
        if isinstance(field.dataType, StringType)
    ]
    for col_name in string_columns:
        df = df.withColumn(col_name, trim(col(col_name)))
    return df


class TableProcessingError(Exception):
    """Custom exception for table processing failures."""


def table_exists_uc(spark: SparkSession, full_name: str) -> bool:
    """
    Check if a table exists in Unity Catalog (UC-safe).
    spark.catalog.tableExists(full_name) can fail with DATA_SOURCE_NOT_FOUND
    when full_name is catalog.schema.table; use information_schema instead.
    """
    parts = full_name.split(".")
    if len(parts) != 3:
        return spark.catalog.tableExists(full_name)
    catalog_name, schema_name, table_name = parts
    cat_esc, sch_esc, tbl_esc = (p.replace("'", "''") for p in parts)
    try:
        df = spark.sql(
            f"""
            SELECT 1 FROM system.information_schema.tables
            WHERE table_catalog = '{cat_esc}' AND table_schema = '{sch_esc}' AND table_name = '{tbl_esc}'
            LIMIT 1
            """
        )
        return df.count() > 0
    except Exception as e:
        err_str = str(e).upper()
        if "TABLE_OR_VIEW_NOT_FOUND" in err_str or "SCHEMA_NOT_FOUND" in err_str:
            return False
        logger.error("table_exists_uc failed for %s: %s", full_name, e)
        raise


_ext_metadata_unavailable = False

_OPTIONAL_TABLE_DEPS = {
    "extended_table_metadata": {
        "disable_flags": ["include_constraint_context"],
        "warn_flags": ["include_lineage"],
        "created_by": "Extract Extended Metadata step",
    },
    "column_profiling_stats": {
        "disable_flags": ["include_profiling_context"],
        "warn_flags": [],
        "created_by": "Profiling step",
    },
    "profiling_snapshots": {
        "disable_flags": ["include_profiling_context"],
        "warn_flags": [],
        "created_by": "Profiling step",
    },
    "ontology_entities": {
        "disable_flags": ["use_ontology_context"],
        "warn_flags": [],
        "created_by": "Ontology Discovery step",
    },
    "table_knowledge_base": {
        "disable_flags": ["use_kb_comments"],
        "warn_flags": [],
        "created_by": "Build Knowledge Base step",
    },
    "column_knowledge_base": {
        "disable_flags": ["use_kb_comments"],
        "warn_flags": [],
        "created_by": "Build Knowledge Base step",
    },
    "customer_context": {
        "disable_flags": ["use_customer_context"],
        "warn_flags": [],
        "created_by": "Build Customer Context step or App UI",
        # App-managed shared input: lives in the context schema, not the output schema.
        "location": "context",
    },
}


def validate_optional_tables(spark: "SparkSession", config: Any) -> None:
    """Check prerequisite tables for enabled optional features, disabling features whose tables are missing.

    For most features (constraint, profiling, ontology, KB) the config flag is
    set to False so the enrichment method is never called.  For ``include_lineage``
    the flag stays True (live lineage still works) but a module-level flag is set
    so ``fetch_lineage`` skips the ``extended_table_metadata`` cache lookup.
    """
    global _ext_metadata_unavailable
    catalog = getattr(config, "catalog_name", None)
    schema = getattr(config, "schema_name", None)
    if not catalog or not schema:
        return

    for table_short, dep in _OPTIONAL_TABLE_DEPS.items():
        all_flags = dep["disable_flags"] + dep["warn_flags"]
        if not any(getattr(config, f, False) for f in all_flags):
            continue

        if dep.get("location") == "context":
            cat = getattr(config, "context_catalog_name", None) or catalog
            sch = getattr(config, "context_schema_name", None) or schema
            fqn = f"{cat}.{sch}.{table_short}"
        else:
            fqn = f"{catalog}.{schema}.{table_short}"
        if table_exists_uc(spark, fqn):
            continue

        for flag in dep["disable_flags"]:
            if getattr(config, flag, False):
                logger.warning(
                    "[dbxmetagen] %s not found. %s disabled for this run. "
                    "Run the '%s' to create it.",
                    fqn,
                    flag,
                    dep["created_by"],
                )
                setattr(config, flag, False)

        for flag in dep["warn_flags"]:
            if getattr(config, flag, False):
                if table_short == "extended_table_metadata":
                    _ext_metadata_unavailable = True
                    logger.warning(
                        "[dbxmetagen] %s not found. Lineage cache disabled for this run. "
                        "Live lineage from system tables will still be used. "
                        "Run the '%s' to enable cached lineage.",
                        fqn,
                        dep["created_by"],
                    )


def generate_and_persist_metadata(config: Any) -> None:
    """
    Generates and persists comments for tables based on the provided setup and model parameters.

    Supports concurrent task execution by claiming tables before processing.
    If a table is already claimed by another task, it will be skipped.

    Args:
        config: Configuration object containing setup and model parameters.
    """
    spark = SparkSession.builder.getOrCreate()
    logger = logging.getLogger("metadata_processing")
    logger.setLevel(logging.INFO)

    validate_optional_tables(spark, config)

    # Fail fast if any target tables are federated but federation_mode is off
    if config.table_names and not getattr(config, "federation_mode", False):
        groups: dict = {}
        for t in config.table_names:
            parts = t.split(".")
            if len(parts) == 3:
                groups.setdefault((parts[0], parts[1]), []).append(t)
        for (cat, sch), tbls in groups.items():
            _check_federation_guard(spark, cat, sch, tbls, federation_mode=False)

    global _column_types_cache
    if config.table_names and len(config.table_names) > 1:
        _column_types_cache = prefetch_column_types(spark, config.table_names)

    # Shared app-managed inputs (customer context, acronyms, column descriptions) are read
    # from the context schema; it defaults to the output schema (see MetadataConfig).
    _ctx_cat = getattr(config, "context_catalog_name", None) or config.catalog_name
    _ctx_sch = getattr(config, "context_schema_name", None) or config.schema_name

    global _customer_context_cache
    if getattr(config, "use_customer_context", False):
        # 'vector' retrieval is the scalable path: it does NOT load the whole table -- it queries
        # the VS index per table. We prefetch ONLY the small pattern set here (wildcard scopes
        # can't be an index equality prefilter). 'exact'/'ranked' keep the full in-memory cache.
        if getattr(config, "customer_context_retrieval", "exact") == "vector":
            from dbxmetagen.customer_context import prefetch_customer_context_patterns
            _customer_context_cache = prefetch_customer_context_patterns(
                spark, _ctx_cat, _ctx_sch
            )
        else:
            from dbxmetagen.customer_context import prefetch_customer_context
            _customer_context_cache = prefetch_customer_context(
                spark, _ctx_cat, _ctx_sch
            )
    else:
        _customer_context_cache = []

    # App-managed, scope-aware acronyms: overlay onto the baseline variables.yml acro_content
    # (schema scope > catalog scope > baseline). Always attempted -- a missing table is a
    # no-op -- because acronyms only enrich the abbreviations hint in the prompt and the
    # baseline global set still ships untouched. One query per run. The acronym TABLE lives
    # in the context schema (context_catalog_name.context_schema_name; the output schema
    # unless the app passes its home schema), so prefetch reads from there; but
    # scope is matched against the SOURCE tables (config.table_names), consistent with
    # customer_context -- a schema-scoped acronym targets the data schema, not the results schema.
    try:
        from dbxmetagen.customer_context import prefetch_acronyms, merge_acronyms_into_acro_content
        _acro_rows = prefetch_acronyms(spark, _ctx_cat, _ctx_sch)
        config.acro_content = merge_acronyms_into_acro_content(
            config.acro_content, _acro_rows, config.table_names
        )
    except Exception as exc:
        logger.info("Acronym merge skipped (%s)", type(exc).__name__)

    # App-managed, scope-aware column descriptions: layered UNDER the file CSV by the override
    # loader. Gated on the same allow_manual_override flag as the CSV overrides, in comment/pi
    # runs only (the loader applies them in comment mode).
    if getattr(config, "allow_manual_override", True) and config.mode in ("comment", "pi"):
        from dbxmetagen.overrides import prefetch_customer_overrides
        prefetch_customer_overrides(spark, _ctx_cat, _ctx_sch)

    skipped_tables = []
    partial_tables = []

    # Pin the review-file timestamp once per run (it was set lazily on first export).
    if not getattr(config, "log_timestamp", None):
        config.log_timestamp = datetime.now().strftime("%Y%m%d%H%M%S")

    try:
        for table in config.table_names:
            log_dict = {}
            try:
                logger.info(f"[generate_and_persist_metadata] Processing table {table}...")

                # Attempt to claim table for concurrent task safety
                if config.control_table and not claim_table(table, config):
                    logger.info(
                        f"[generate_and_persist_metadata] Skipping {table} - claimed by another task"
                    )
                    skipped_tables.append(table)
                    continue

                if not table_exists_uc(spark, table):
                    msg = f"Table {table} does not exist. Deleting from control table and skipping..."
                    logger.warning(f"[generate_and_persist_metadata] {msg}")
                    mark_as_deleted(table, config)
                    log_dict = {
                        "full_table_name": table,
                        "status": "Table does not exist",
                        "user": sanitize_user_identifier(config.current_user),
                        "mode": config.mode,
                        "apply_ddl": config.apply_ddl,
                        "_updated_at": str(datetime.now()),
                    }
                else:
                    df = process_and_add_ddl(config, table)

                    if not df or (
                        isinstance(df, dict) and "_skip_reason" in df and len(df) == 1
                    ):
                        skip_reason = (
                            df.get("_skip_reason", "unknown")
                            if isinstance(df, dict)
                            else "unknown"
                        )
                        status = f"Skipped - {skip_reason}"
                        logger.warning(
                            "[generate_and_persist_metadata] %s skipped: %s",
                            table,
                            skip_reason,
                        )
                    else:
                        logger.info(
                            f"[generate_and_persist_metadata] Generating and persisting ddl for {table}..."
                        )
                        create_and_persist_ddl(df, config, table)
                        if config.apply_ddl or config.apply_tags:
                            status = "Table processed"
                        else:
                            status = "Table processed (DDL not applied - review mode)"

                    if df and (config.apply_ddl or config.apply_tags) and "ddl_results" in df:
                        ddl_results = df["ddl_results"]
                        if ddl_results.get("failed_count", 0) > 0:
                            missing_tags = ddl_results.get("missing_tags", [])
                            if missing_tags:
                                status = f"Partial success - Missing governance tags: {', '.join(missing_tags)}"
                            else:
                                status = f"Partial success - {ddl_results['failed_count']} DDL statements failed"

                    log_dict = {
                        "full_table_name": table,
                        "status": status,
                        "user": sanitize_user_identifier(config.current_user),
                        "mode": config.mode,
                        "apply_ddl": config.apply_ddl,
                        "_updated_at": str(datetime.now()),
                    }
                    coverage = (
                        df.get(_COLUMN_COVERAGE_KEY) if isinstance(df, dict) else None
                    )
                    log_dict["status"] = _apply_column_coverage(status, log_dict, coverage)
                    if log_dict.get("columns_missing"):
                        partial_tables.append((table, log_dict["columns_missing"]))

                    # Mark table as completed in control table
                    if config.control_table:
                        mark_table_completed(table, config)

            except TableProcessingError as tpe:
                logger.error(
                    f"[generate_and_persist_metadata] TableProcessingError for {table}: {tpe}"
                )
                log_dict = {
                    "full_table_name": table,
                    "status": f"Processing failed: {tpe}",
                    "user": sanitize_user_identifier(config.current_user),
                    "mode": config.mode,
                    "apply_ddl": config.apply_ddl,
                    "_updated_at": str(datetime.now()),
                }
                if config.control_table:
                    try:
                        mark_table_failed(table, config, str(tpe))
                    except Exception as ct_err:
                        logger.warning(
                            "Could not update control table for %s: %s", table, ct_err
                        )

            except Exception as e:
                concise_error = extract_concise_error(e)
                logger.error(
                    "[generate_and_persist_metadata] Error for %s: %s", table, concise_error
                )

                log_dict = {
                    "full_table_name": table,
                    "status": f"Processing failed: {concise_error}",
                    "user": sanitize_user_identifier(config.current_user),
                    "mode": config.mode,
                    "apply_ddl": config.apply_ddl,
                    "_updated_at": str(datetime.now()),
                }
                if config.control_table:
                    try:
                        mark_table_failed(table, config, concise_error)
                    except Exception as ct_err:
                        logger.warning(
                            "Could not update control table for %s: %s", table, ct_err
                        )

            finally:
                # Tag the row with the job run so the app can show per-run notifications for
                # failed / partial tables (jobs pass {{job.run_id}}; local runs get a UUID).
                run_id = getattr(config, "run_id", None)
                if log_dict and run_id:
                    log_dict.setdefault("run_id", str(run_id))
                try:
                    logger.debug("Writing to log table...")
                    write_to_log_table(
                        log_dict,
                        f"{config.catalog_name}.{config.schema_name}.table_processing_log",
                    )
                    logger.info(
                        "[generate_and_persist_metadata] Log written for table %s.", table
                    )
                except Exception as log_err:
                    concise_log_err = extract_concise_error(log_err)
                    logger.error(
                        "[generate_and_persist_metadata] Failed to write log for %s: %s",
                        table,
                        concise_log_err,
                    )
                logger.info("Finished processing table %s.", table)
    finally:
        # Upload whatever review-TSV rows are still local, including after a failure.
        if getattr(config, "reviewable_output_format", "tsv") == "tsv":
            flush_review_tsv(config)

    if partial_tables:
        logger.error(
            "[generate_and_persist_metadata] %d table(s) finished with columns missing "
            "metadata (status 'Partial success' in table_processing_log): %s",
            len(partial_tables),
            ", ".join(f"{t} ({n} missing)" for t, n in partial_tables),
        )

    # Log summary of skipped tables for concurrent task visibility
    if skipped_tables:
        logger.info(
            f"[generate_and_persist_metadata] Skipped {len(skipped_tables)} table(s) "
            f"claimed by other tasks: {skipped_tables}"
        )


def setup_queue(config: MetadataConfig) -> List[str]:
    """
    Checks a control table for any records and returns a list of table names.
    If the queue table is empty, reads a CSV with table names based on the flag set in the config file.

    When include_previously_failed_tables is True, also includes:
    - Failed tables from any run
    - Abandoned tables (in_progress but timed out from other runs)

    Args:
        config (MetadataConfig): Configuration object containing setup and model parameters.

    Returns:
        List[str]: A list of table names.
    """
    spark = SparkSession.builder.getOrCreate()
    formatted_control_table = get_control_table(config)
    control_table = (
        f"{config.catalog_name}.{config.schema_name}.{formatted_control_table}"
    )
    queued_table_names = set()

    # Get tables from current session (config and CSV)
    config_table_string = config.table_names
    config_table_names = [
        name.strip() for name in config_table_string.split(",") if len(name.strip()) > 0
    ]
    exclude_infra = getattr(config, "exclude_infrastructure", True)
    config_table_names = expand_schema_wildcards(config_table_names, exclude_infrastructure=exclude_infra)
    file_table_names = load_table_names_from_csv(config.source_file_path)

    # If include_previously_failed_tables is enabled, also include failed/abandoned tables
    mode = config.mode or "comment"
    if table_exists_uc(spark, control_table) and getattr(
        config, "include_previously_failed_tables", False
    ):
        timeout_minutes = getattr(config, "claim_timeout_minutes", 60)
        run_id = config.run_id

        # Build query to get tables that should be retried for THIS mode:
        # 1. Failed tables from any run (same mode)
        # 2. Abandoned tables (in_progress but timed out from OTHER runs, same mode)
        retry_query = f"""
        SELECT table_name FROM {control_table} 
        WHERE _deleted_at IS NULL
          AND (_mode = '{mode}' OR _mode IS NULL)
          AND (
            _status = 'failed'
            OR (
              _status = 'in_progress' 
              AND _run_id != '{run_id}'
              AND _claimed_at < current_timestamp() - INTERVAL {timeout_minutes} MINUTES
            )
          )
        """
        retry_df = spark.sql(retry_query)

        if retry_df.count() < 10000:
            queued_table_names = {row["table_name"] for row in retry_df.collect()}
            if queued_table_names:
                print(
                    f"Including {len(queued_table_names)} previously failed/abandoned tables for retry"
                )
        else:
            print(
                f"Large dataset detected ({retry_df.count()} rows). Skipping retry table inclusion."
            )

    combined_table_names = list(
        set().union(queued_table_names, config_table_names, file_table_names)
    )
    combined_table_names = ensure_fully_scoped_table_names(
        combined_table_names, config.catalog_name
    )
    return combined_table_names


def ensure_fully_scoped_table_names(
    table_names: List[str], default_catalog: str
) -> List[str]:
    """
    Ensures that table names are fully scoped with catalog and schema.

    Args:
        table_names (List[str]): A list of table names.
        default_catalog (str): The default catalog name to use if not specified.

    Returns:
        List[str]: A list of fully scoped table names.
    """
    fully_scoped_table_names = []
    for table_name in table_names:
        parts = table_name.split(".")
        if len(parts) == 2:
            fully_scoped_table_names.append(f"{default_catalog}.{table_name}".lower())
        elif len(parts) == 3:
            fully_scoped_table_names.append(table_name.lower())
        else:
            raise ValueError(f"Invalid table name format: {table_name}")
    return fully_scoped_table_names


def upsert_table_names_to_control_table(
    table_names: List[str], config: MetadataConfig, max_retries: int = 10
) -> None:
    """
    Upserts a list of table names into the control table using MERGE for concurrent safety.

    Args:
        table_names (List[str]): A list of table names to upsert.
        config (MetadataConfig): Configuration object containing setup and model parameters.
        max_retries (int): Maximum number of retry attempts for concurrent conflicts.
    """
    import time
    import random

    print(f"Upserting table names to control table {table_names}...")
    spark = SparkSession.builder.getOrCreate()
    formatted_control_table = get_control_table(config)
    control_table = (
        f"{config.catalog_name}.{config.schema_name}.{formatted_control_table}"
    )
    table_names = ensure_fully_scoped_table_names(table_names, config.catalog_name)

    if not table_names:
        print("No table names to upsert.")
        return

    mode = config.mode or "comment"
    table_names_df = spark.createDataFrame(
        [(name, mode) for name in table_names], ["table_name", "_mode"]
    )
    table_names_df = trim_whitespace_from_df(table_names_df)

    # Create a unique temp view name to avoid conflicts between concurrent tasks
    # Sanitize task_id for use as view name (remove @, ., - and other special chars)
    sanitized_task_id = re.sub(r"[^a-zA-Z0-9_]", "_", config.task_id or "default")
    temp_view_name = f"new_table_names_{sanitized_task_id}"
    table_names_df.createOrReplaceTempView(temp_view_name)

    # Escape string values for SQL
    job_id = config.job_id.replace("'", "''") if config.job_id else ""
    run_id = str(config.run_id).replace("'", "''") if config.run_id else ""

    # MERGE: Seed the control table with new table+mode combinations as 'queued'
    # rows. Only inserts when NOT MATCHED -- tables that already exist in the
    # control table (from a prior run or another task) are left untouched. This
    # is how the pipeline discovers its work queue at the start of a run.
    # WHY: The control table is the distributed work queue for concurrent metadata
    # generation. Each table+mode pair gets one row. New tables added to the scope
    # (e.g., via wildcard expansion) need to appear as 'queued' so tasks can claim
    # them. Existing rows (any status) are not modified by this MERGE.
    # TRADEOFFS: INSERT-only means this MERGE never modifies existing rows. However,
    # re-processing of completed tables IS still possible via claim_table (which
    # checks status+timeout). To force a completely fresh queue, the user can set
    # cleanup_control_table=true (which DELETEs all rows first). The retry loop
    # with random stagger handles concurrent tasks all trying to MERGE at startup.
    merge_sql = f"""
        MERGE INTO {control_table} target
        USING {temp_view_name} source
        ON target.table_name = source.table_name AND target._mode = source._mode
        WHEN NOT MATCHED THEN INSERT (
            table_name, _mode, _updated_at, _deleted_at, _job_id, _run_id, 
            _claimed_by, _claimed_at, _status, _error_message
        ) VALUES (
            source.table_name, source._mode, current_timestamp(), NULL, '{job_id}', 
            '{run_id}', NULL, NULL, 'queued', NULL
        )
    """

    # Initial stagger so parallel tasks don't all MERGE at the same instant
    stagger = random.uniform(0, 2)
    time.sleep(stagger)

    # Retry loop for handling concurrent conflicts
    for attempt in range(max_retries):
        try:
            spark.sql(merge_sql)
            print(f"Successfully merged table names into control table {control_table}")
            return
        except Exception as e:
            error_str = str(e)
            if (
                "ConcurrentAppendException" in error_str
                or "DELTA_CONCURRENT" in error_str
            ):
                if attempt < max_retries - 1:
                    wait_time = min((2**attempt) + random.uniform(0, 2**attempt), 30)
                    print(
                        f"Concurrent conflict detected, retrying in {wait_time:.2f}s (attempt {attempt + 1}/{max_retries})"
                    )
                    time.sleep(wait_time)
                else:
                    print(
                        f"Failed after {max_retries} attempts due to concurrent conflicts"
                    )
                    raise
            else:
                raise


def load_table_names_from_csv(csv_file_path):
    """Check if the CSV file exists and load table names."""
    if not csv_file_path or not os.path.exists(csv_file_path):
        print(
            f"CSV file not found or empty path: {csv_file_path}, returning empty list"
        )
        return []

    try:
        df_pandas = pd.read_csv(csv_file_path, keep_default_na=False, na_values=[])

        if "table_name" not in df_pandas.columns:
            print(
                f"Warning: 'table_name' column not found in CSV. Available columns: {list(df_pandas.columns)}"
            )
            return []

        table_names = df_pandas["table_name"].dropna().tolist()
        print(f"Successfully loaded {len(table_names)} table names from CSV")

        sanitized_names = sanitize_string_list(table_names)
        expanded_names = expand_schema_wildcards(sanitized_names)
        return expanded_names

    except Exception as e:
        print(f"CSV read failed: {e}")
        return []


def is_schema_wildcard(table_name: str) -> bool:
    """
    Check if a table name is a schema wildcard pattern (catalog.schema.*).

    Args:
        table_name (str): The table name to check.

    Returns:
        bool: True if the table name is a schema wildcard pattern.
    """
    return table_name.strip().endswith(".*") and table_name.count(".") == 2


_UNREADABLE_FORMATS = frozenset({"VECTOR_INDEX_FORMAT"})
_UNREADABLE_TABLE_TYPES = frozenset({"METRIC_VIEW", "METRIC VIEW"})

_EXCLUDE_INTERNAL_SQL = "AND NOT table_name RLIKE '^(__|event_log_[0-9a-f]{8}_)'"
_INTERNAL_RE = re.compile(r"^(__|event_log_[0-9a-f]{8}_)")


def is_internal_table(table_name: str) -> bool:
    """Return True if the table name matches a Databricks-internal naming pattern."""
    bare = table_name.rsplit(".", 1)[-1]
    return bool(_INTERNAL_RE.match(bare))


def get_tables_in_schema(
    catalog_name: str,
    schema_name: str,
    exclude_infrastructure: bool = True,
) -> List[str]:
    """
    Get all table names in a given catalog and schema.
    Excludes metric views and non-readable data source formats (e.g. vector
    search indexes) that cannot be read with standard SELECT / sample / count.

    Args:
        catalog_name (str): The catalog name.
        schema_name (str): The schema name.
        exclude_infrastructure (bool): If True, exclude dbxmetagen's own
            output tables from the results. Default True.

    Returns:
        List[str]: A list of fully qualified table names.
    """
    spark = SparkSession.builder.getOrCreate()

    try:
        tables_df = spark.sql(
            f"""
            SELECT table_name, table_type, data_source_format
            FROM system.information_schema.tables
            WHERE table_catalog = '{catalog_name}' AND table_schema = '{schema_name}'
              AND table_type NOT IN ('METRIC_VIEW', 'METRIC VIEW')
              {_EXCLUDE_INTERNAL_SQL}
        """
        )
        rows = tables_df.collect()

        table_names = []
        skipped = []
        infra_skipped = []
        for row in rows:
            fmt = (row.data_source_format or "").upper()
            if fmt in _UNREADABLE_FORMATS:
                skipped.append(f"{row.table_name} ({fmt})")
            elif exclude_infrastructure and is_infrastructure_table(row.table_name):
                infra_skipped.append(row.table_name)
            else:
                table_names.append(f"{catalog_name.lower()}.{schema_name.lower()}.{row.table_name}")

        if skipped:
            print(f"Skipped {len(skipped)} non-readable objects: {', '.join(skipped)}")
        if infra_skipped:
            print(f"Excluded {len(infra_skipped)} dbxmetagen infrastructure tables: {', '.join(infra_skipped)}")

        print(f"Found {len(table_names)} tables in schema {catalog_name}.{schema_name}")
        return table_names

    except Exception as e:
        print(
            f"Error retrieving tables from schema {catalog_name}.{schema_name}: {str(e)}"
        )
        return []


def expand_schema_wildcards(
    table_names: List[str],
    exclude_infrastructure: bool = True,
) -> List[str]:
    """
    Expand schema wildcard patterns in a list of table names.

    Args:
        table_names (List[str]): List of table names, possibly containing wildcards.
        exclude_infrastructure (bool): Forwarded to ``get_tables_in_schema``.

    Returns:
        List[str]: Expanded list of table names with wildcards resolved.
    """
    expanded_names = []

    for table_name in table_names:
        if is_schema_wildcard(table_name):
            parts = table_name.replace(".*", "").split(".")
            if len(parts) == 2:
                catalog_name, schema_name = parts
                schema_tables = get_tables_in_schema(
                    catalog_name, schema_name,
                    exclude_infrastructure=exclude_infrastructure,
                )
                expanded_names.extend(schema_tables)
                print(f"Expanded {table_name} to {len(schema_tables)} tables")
            else:
                print(f"Warning: Invalid wildcard pattern {table_name}, skipping")
        else:
            expanded_names.append(table_name)

    return expanded_names


def sanitize_string_list(string_list: List[str]):
    """Sanitize a list of strings.

    Args:
        string_list (List[str]): The list of strings to sanitize.

    Returns:
        List[str]: The sanitized list of strings.
    """
    sanitized_list = []
    for s in string_list:
        s = str(s)
        s = s.strip()
        s = " ".join(s.split())
        s = s.lower()
        s = "".join(
            c
            for c in s
            if c.isalnum() or c.isspace() or c == "." or c == "_" or c == "*"
        )
        sanitized_list.append(s)
    return sanitized_list


def split_fully_scoped_table_name(df: DataFrame, full_table_name_col: str) -> DataFrame:
    """
    Splits a fully scoped table name column into catalog, schema, and table columns.

    Args:
        df (DataFrame): The input DataFrame.
        full_table_name_col (str): The name of the column containing the fully scoped table name.

    Returns:
        DataFrame: The updated DataFrame with catalog, schema, and table columns added.
    """
    split_col = split(col(full_table_name_col), r"\.")
    df = (
        df.withColumn("catalog", split_col.getItem(0).cast("string"))
        .withColumn("schema", split_col.getItem(1).cast("string"))
        .withColumn("table_name", split_col.getItem(2).cast("string"))
    )
    return df


def split_table_names(table_names: str) -> List[str]:
    """Split a comma-separated string of table names into a list of table names.

    Args:
        table_names (str): The comma-separated string of table names.

    Returns:
        List[str]: The list of table names.
    """
    if not table_names:
        return []
    return table_names.split(",")


def replace_fully_scoped_table_column(df):
    """Replace the fully scoped table column with the table name.

    Args:
        df (DataFrame): The DataFrame to replace the fully scoped table column with the table name.

    Returns:
        DataFrame: The DataFrame with the fully scoped table column replaced with the table name.
    """
    return df.withColumn("table", split_part(col("table"), ".", -1))


def _create_table_comment_ddl_func():

    def table_comment_ddl(full_table_name: str, comment: str) -> str:
        if comment is not None:
            comment = comment.replace('""', "'")
            comment = comment.replace('"', "'")
        return f"""COMMENT ON TABLE {full_table_name} IS "{comment}";"""

    return table_comment_ddl


def _create_column_comment_ddl_func():
    def column_comment_ddl(full_table_name: str, column_name: str, comment: str) -> str:
        if comment is not None:
            comment = comment.replace('""', "'")
            comment = comment.replace('"', "'")

        dbr_number = os.environ.get("DATABRICKS_RUNTIME_VERSION")

        if dbr_number is None:
            # Default to newer syntax for serverless (assumes DBR 15+)
            ddl_statement = f"""COMMENT ON COLUMN {full_table_name}.`{column_name}` IS "{comment}";"""
        else:
            try:
                dbr_version = float(dbr_number)
                if dbr_version is None:
                    raise ValueError(f"Databricks runtime version is None")
                if dbr_version >= 16:
                    ddl_statement = f"""COMMENT ON COLUMN {full_table_name}.`{column_name}` IS "{comment}";"""
                elif dbr_version >= 14 and dbr_version < 16:
                    ddl_statement = f"""ALTER TABLE {full_table_name} ALTER COLUMN `{column_name}` COMMENT "{comment}";"""
                else:
                    raise ValueError(
                        f"Unsupported Databricks runtime version: {dbr_number}"
                    )
            except ValueError as e:
                ddl_statement = f"""COMMENT ON COLUMN {full_table_name}.`{column_name}` IS "{comment}";"""
        return ddl_statement

    return column_comment_ddl


def _create_table_pi_information_ddl_func(config: MetadataConfig):
    pi_class_tag = getattr(config, "pi_classification_tag_name", "data_classification")
    pi_subclass_tag = getattr(
        config, "pi_subclassification_tag_name", "data_subclassification"
    )
    fed = getattr(config, "federation_mode", False)

    def table_pi_information_ddl(
        table_name: str, classification: str, pi_type: str
    ) -> str:
        if fed:
            return (
                f"SET TAG ON TABLE {table_name} "
                f"{pi_class_tag} = '{classification}', "
                f"{pi_subclass_tag} = '{pi_type}';"
            )
        return f"ALTER TABLE {table_name} SET TAGS ('{pi_class_tag}' = '{classification}', '{pi_subclass_tag}' = '{pi_type}');"

    return table_pi_information_ddl


def _create_pi_information_ddl_func(config: MetadataConfig):
    pi_class_tag = getattr(config, "pi_classification_tag_name", "data_classification")
    pi_subclass_tag = getattr(
        config, "pi_subclassification_tag_name", "data_subclassification"
    )
    fed = getattr(config, "federation_mode", False)

    def pi_information_ddl(
        table_name: str, column_name: str, classification: str, pi_type: str
    ) -> str:
        if fed:
            return (
                f"SET TAG ON COLUMN {table_name}.`{column_name}` "
                f"{pi_class_tag} = '{classification}', "
                f"{pi_subclass_tag} = '{pi_type}';"
            )
        return f"ALTER TABLE {table_name} ALTER COLUMN `{column_name}` SET TAGS ('{pi_class_tag}' = '{classification}', '{pi_subclass_tag}' = '{pi_type}');"

    return pi_information_ddl


def _create_table_domain_ddl_func(config: MetadataConfig):
    domain_tag = getattr(config, "domain_tag_name", "domain")
    subdomain_tag = getattr(config, "subdomain_tag_name", "subdomain")
    fed = getattr(config, "federation_mode", False)

    def table_domain_ddl(full_table_name: str, domain: str, subdomain: str) -> str:
        if subdomain is None or subdomain == "None" or subdomain.strip() == "":
            if fed:
                return f"SET TAG ON TABLE {full_table_name} {domain_tag} = '{domain}';"
            return (
                f"ALTER TABLE {full_table_name} SET TAGS ('{domain_tag}' = '{domain}');"
            )
        if fed:
            return (
                f"SET TAG ON TABLE {full_table_name} "
                f"{domain_tag} = '{domain}', "
                f"{subdomain_tag} = '{subdomain}';"
            )
        return f"ALTER TABLE {full_table_name} SET TAGS ('{domain_tag}' = '{domain}', '{subdomain_tag}' = '{subdomain}');"

    return table_domain_ddl


generate_table_comment_ddl = udf(_create_table_comment_ddl_func(), StringType())
generate_column_comment_ddl = udf(_create_column_comment_ddl_func(), StringType())

# These UDFs require config and are created dynamically in their respective functions
# generate_table_pi_information_ddl
# generate_pi_information_ddl
# generate_table_domain_ddl

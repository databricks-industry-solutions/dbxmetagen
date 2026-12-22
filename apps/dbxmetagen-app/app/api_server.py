"""FastAPI backend for dbxmetagen dashboard app."""

import contextvars
import io
import os
import re
import json
import time
import uuid as _uuid
import queue
import logging
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed

import yaml
from collections import Counter
from typing import Any, Callable, Optional, Union
from contextlib import asynccontextmanager

from cachetools import TTLCache, cached
from fastapi import Body, FastAPI, HTTPException, Query, Request, UploadFile, File, Form
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementParameterListItem
from db import pg_execute, get_engine, pg_configured
from kpi_logic import find_similar_kpi, reduce_kpi_validation, resolve_kpi_target
from dbxmetagen.ddl_bundle_utils import rewrite_ddl_catalog_schema as _rewrite_ddl_catalog_schema, dq_grade as _dq_grade
from dbxmetagen.ontology_resolve import is_ontology_disabled, is_reserved_bundle_name
import exec_context as _xc
from exec_context import current_output, ExecutionContext, MissingDeploymentContext
# FK-vs-join-key constants: dependency-free, shared with the Spark library so the
# discriminator value / SQL predicate cannot drift between the two DDL gates.
from dbxmetagen.fk_constants import (
    JOIN_KEY as _FK_JOIN_KEY_CONST,
    FOREIGN_KEY as _FK_FOREIGN_KEY_CONST,
    NOT_JOIN_KEY_SQL as _FK_NOT_JOIN_KEY_SQL_CONST,
)
# Shared, substrate-agnostic metric-view helpers -- single source of truth, also
# used by the library generator. These were previously duplicated inline below.
from dbxmetagen.metric_view_core import (
    _infer_display_name,
    _infer_synonyms,
    _backfill_agent_metadata,
    _drop_broken_measures,
    _dedup_new_items,
    _drop_placeholder_dimensions,
    _normalize_window_specs,
    _strip_kpi_references,
    _infer_format_specs,
    _fix_percentage_scaling,
    _KPI_REF_RE,
    _SELF_DIV_RE,
    _ALIAS_DOT_RE,
    _ALIAS_DOT_RE as _ALIAS_DOT_PH_RE,  # app's historical alias for the same regex
    _CURRENCY_PATTERNS,
    _PERCENTAGE_PATTERNS,
    _PERCENTAGE_NAME_PATTERNS,
    _autofix_expr,
    _fix_dquote_identifier,
    _fix_bare_comparison,
    _fix_unquoted_literals,
    _fix_then_else_literals,
    _fix_in_clause_literals,
    _fix_concat_separators,
    _fix_like_patterns,
    _fix_instr_bare_arg,
    _fix_position_bare_char,
    _fix_double_commas,
    _fix_bare_whitespace_separator,
    _fix_none_literal,
    _fix_concat_bare_first_arg,
    _fix_percentile_cont,
    _DATE_TRUNC_INTERVALS,
    _SQL_RESERVED,
    _normalize_joins,
    _restructure_chained_to_nested,
    _qualify_nested_refs,
    _definition_to_yaml,
    _IndentYamlDumper,
    _parse_join_condition,
    _render_join_condition,
)

logger = logging.getLogger(__name__)


class _PollLogFilter(logging.Filter):
    """Suppress repetitive access log lines for polling endpoints."""
    _POLL_FRAGMENTS = ("/api/agent/deep/task/", "/api/genie/tasks/")

    def filter(self, record: logging.LogRecord) -> bool:
        msg = record.getMessage()
        return not any(frag in msg for frag in self._POLL_FRAGMENTS)


logging.getLogger("uvicorn.access").addFilter(_PollLogFilter())

# ---------------------------------------------------------------------------
# TTL caches -- shared across the process lifetime of the Databricks App
# ---------------------------------------------------------------------------
_yaml_cache = TTLCache(maxsize=32, ttl=300)
_yaml_lock = threading.Lock()
_job_list_cache = TTLCache(maxsize=4, ttl=30)
_job_list_lock = threading.Lock()
_coverage_cache = TTLCache(maxsize=16, ttl=60)
_coverage_lock = threading.Lock()
_sl_context_cache = TTLCache(maxsize=8, ttl=120)
_sl_context_lock = threading.Lock()


def invalidate_query_caches():
    """Clear query-result caches after mutations (job submit, DDL apply, etc.)."""
    with _coverage_lock:
        _coverage_cache.clear()
    with _sl_context_lock:
        _sl_context_cache.clear()

_LLM_MODEL = os.environ.get("LLM_MODEL", "databricks-claude-sonnet-5-5")
# The configured model is always listed first, so the model picker can never show a
# different model than the one a job is submitted with. databricks-claude-sonnet-4-6 stays selectable.
_AVAILABLE_MODELS = list(dict.fromkeys([
    _LLM_MODEL,
    "databricks-claude-sonnet-5-5",
    "databricks-claude-sonnet-4-6",
    "databricks-gpt-oss-120b",
]))

# Serving-endpoint names are a constrained identifier charset (letters, digits,
# and _ . -). AI_QUERY's first arg is a literal that CANNOT be a bind parameter,
# so a request-supplied model name is interpolated into SQL -- validate it here
# to close the injection vector (a quote/paren/space would break out of the
# quoted literal). Fail loudly rather than silently substituting a default.
_MODEL_ENDPOINT_RE = re.compile(r"^[A-Za-z0-9_.-]{1,128}$")


def _safe_model_endpoint(model: Optional[str]) -> str:
    """Validate a serving-endpoint name before it is interpolated into AI_QUERY
    SQL. Returns the name unchanged when safe; raises HTTP 400 otherwise."""
    name = (model or _LLM_MODEL).strip()
    if not _MODEL_ENDPOINT_RE.match(name):
        raise HTTPException(400, detail=f"Invalid model endpoint name: {model!r}")
    return name

# Background Genie builder tasks: task_id -> {status, stage, result, error, created}
_genie_tasks: dict[str, dict] = {}

# ---------------------------------------------------------------------------
# Databricks client
# ---------------------------------------------------------------------------

_ws: Optional[WorkspaceClient] = None
_OBO_ENABLED = os.environ.get("ENABLE_OBO", "false").lower() == "true"
# Custom agent MCP route (mcp_server.py). Off by default -- opt-in via env so it
# never ships enabled to customers. Also requires the `mcp` package to be present.
try:
    from mcp_server import mcp_enabled as _mcp_enabled
    _AGENT_MCP_ENABLED = _mcp_enabled()
except Exception:  # mcp_server import issues must never block app startup
    _AGENT_MCP_ENABLED = False
_obo_token_var: contextvars.ContextVar[Optional[str]] = contextvars.ContextVar(
    "_obo_token_var", default=None
)


def get_workspace_client() -> WorkspaceClient:
    """Return the app service principal WorkspaceClient singleton."""
    global _ws
    if _ws is None:
        _ws = WorkspaceClient()
    return _ws


def _get_effective_client() -> WorkspaceClient:
    """Return user-scoped WS client when OBO is active for this request, else app SP.

    Background daemon threads don't inherit the ContextVar, so they
    automatically fall back to the app SP singleton.
    """
    if _OBO_ENABLED:
        token = _obo_token_var.get(None)
        if token:
            from databricks.sdk.core import Config
            cfg = Config(
                host=get_workspace_client().config.host,
                token=token,
                auth_type="pat",
            )
            return WorkspaceClient(config=cfg)
        logger.debug(
            "OBO enabled but no x-forwarded-access-token in request context -- "
            "falling back to app service principal"
        )
    return get_workspace_client()


def _is_obo_active() -> bool:
    """True if the current request is executing with the user's OBO token."""
    return _OBO_ENABLED and bool(_obo_token_var.get(None))


def _spawn_with_obo(target, args=(), kwargs=None):
    """Spawn a daemon thread that inherits the current request's context: the OBO token AND
    the active Deployment (threads don't inherit ContextVars on their own)."""
    import exec_context as _xcx
    t = threading.Thread(target=_xcx.bind(target), args=args, kwargs=kwargs or {}, daemon=True)
    t.start()
    return t


def _sanitize_sdk_error(exc: Exception) -> str:
    """Strip credential details from SDK error messages before exposing to users."""
    msg = str(exc)
    msg = re.sub(r"Config:\s*[^\n]*", "", msg)
    msg = re.sub(r"Env:\s*[^\n]*", "", msg)
    msg = re.sub(r"client_id=[^\s,]+", "", msg)
    msg = re.sub(r"client_secret=[^\s,]+", "", msg)
    return msg.strip().rstrip(".").strip()


def _auth_identity_label() -> str:
    """Human-readable label for who is running the current request."""
    if not _OBO_ENABLED:
        return "app service principal (OBO disabled)"
    if _obo_token_var.get(None):
        return "user via OBO"
    return "app service principal (OBO enabled but no user token received)"


def _obo_permission_hint() -> str:
    """Return a user-facing hint when OBO is enabled but the token is missing."""
    if not _OBO_ENABLED:
        return "Check that the app service principal has USE CATALOG / USE SCHEMA permissions. "
    if not _obo_token_var.get(None):
        return (
            "OBO is enabled but no user token was received -- the app is falling back "
            "to its service principal. Verify that the 'Apps - On-Behalf-Of User "
            "Authorization' workspace preview is enabled and the app was deployed "
            "with enable_obo=true. "
        )
    return ""


_NOT_FOUND_RE = re.compile(
    r"TABLE_OR_VIEW_NOT_FOUND|SCHEMA_NOT_FOUND|CATALOG_NOT_FOUND"
    r"|does not exist|INVALID_SCHEMA_OR_RELATION_NAME"
    r"|relation .+ does not exist",
    re.IGNORECASE,
)


_PERMISSION_DENIED_RE = re.compile(
    r"PERMISSION_DENIED|ACCESS_DENIED|INSUFFICIENT_PRIVILEGES|does not have .+ privilege"
    r"|User does not have",
    re.IGNORECASE,
)


# Delta optimistic-concurrency conflicts: two writes touched the same rows at the
# same time (e.g. a user double-clicking Save fires two MERGEs on the same row).
# These are transient -- retrying almost always succeeds -- so we translate the
# noisy Delta stack into a friendly 409 the UI can show verbatim.
_CONCURRENCY_CONFLICT_RE = re.compile(
    r"DELTA_CONCURRENT_(APPEND|WRITE|DELETE_READ|DELETE_DELETE|TRANSACTION)"
    r"|ConcurrentAppendException|ConcurrentModificationException"
    r"|Transaction conflict detected",
    re.IGNORECASE,
)

_CONCURRENCY_CONFLICT_MSG = (
    "This entry was being saved by another request at the same time "
    "(often from clicking Save more than once). Nothing was lost -- "
    "please wait a moment and try again."
)


# Hard cap on rows materialized from a single query. The Statement Execution
# API chunks large result sets; we follow chunks up to this many rows so callers
# never silently receive only the first chunk, but stop here so a pathological
# query can't OOM the app compute. Callers needing the truncation signal use
# execute_sql_meta().
_MAX_RESULT_ROWS = 100_000


def execute_sql_meta(
    query: str, warehouse_id: Optional[str] = None, timeout: int = 30,
    parameters: Optional[list] = None, max_rows: int = _MAX_RESULT_ROWS,
) -> tuple[list[dict], bool]:
    """Execute SQL via the Statement Execution API.

    Returns (rows, truncated). Follows result chunks (next_chunk_index) so large
    result sets are returned in full, not just the API's first chunk. Stops at
    max_rows and sets truncated=True (logging a warning) if more rows existed, so
    huge results degrade to a bounded, *signalled* result instead of a silent
    partial one or an OOM.

    Returns ([], False) for missing-table/schema/catalog errors (expected before
    pipelines have run). Raises HTTPException for other failures. Polls for
    completion when the initial wait_timeout is exceeded.
    """
    wh = warehouse_id or os.environ.get("WAREHOUSE_ID", "")
    if not wh:
        raise HTTPException(500, detail="WAREHOUSE_ID not configured")
    identity = _auth_identity_label()
    try:
        ws = _get_effective_client()
        wait_s = min(timeout, 50)
        resp = ws.statement_execution.execute_statement(
            statement=query, warehouse_id=wh, wait_timeout=f"{wait_s}s",
            parameters=parameters,
        )
    except HTTPException:
        raise
    except Exception as exc:
        logger.error("SDK error executing SQL (running as %s): %s", identity, exc)
        sanitized = _sanitize_sdk_error(exc)
        if _PERMISSION_DENIED_RE.search(str(exc)):
            raise HTTPException(
                403,
                detail=f"Permission denied (running as {identity}). {_obo_permission_hint()}{sanitized}",
            )
        if _CONCURRENCY_CONFLICT_RE.search(str(exc)):
            logger.warning("Delta concurrency conflict (running as %s): %s", identity, sanitized)
            raise HTTPException(409, detail=_CONCURRENCY_CONFLICT_MSG)
        raise HTTPException(500, detail=f"SQL execution error (running as {identity}): {sanitized}")

    deadline = time.time() + timeout
    while (
        resp.status
        and resp.status.state
        and resp.status.state.value in ("PENDING", "RUNNING")
    ):
        if time.time() > deadline:
            raise HTTPException(504, detail=f"Query timed out after {timeout}s (running as {identity})")
        time.sleep(3)
        try:
            resp = ws.statement_execution.get_statement(resp.statement_id)
        except Exception as exc:
            logger.error("Error polling statement %s: %s", resp.statement_id, exc)
            raise HTTPException(500, detail=f"Error polling query (running as {identity}): {str(exc)}")

    if resp.status and resp.status.state and resp.status.state.value == "FAILED":
        msg = resp.status.error.message if resp.status.error else "SQL failed"
        if _NOT_FOUND_RE.search(msg):
            logger.warning("Table/schema not found (running as %s): %s", identity, msg)
            raise HTTPException(404, detail=msg)
        if _PERMISSION_DENIED_RE.search(msg):
            logger.warning("Permission denied (running as %s): %s", identity, msg)
            raise HTTPException(
                403,
                detail=f"Permission denied (running as {identity}). {_obo_permission_hint()}{msg}",
            )
        if _CONCURRENCY_CONFLICT_RE.search(msg):
            logger.warning("Delta concurrency conflict (running as %s): %s", identity, msg)
            raise HTTPException(409, detail=_CONCURRENCY_CONFLICT_MSG)
        raise HTTPException(500, detail=f"SQL error (running as {identity}): {msg}")

    cols = [c.name for c in resp.manifest.schema.columns] if resp.manifest else []
    rows: list[dict] = []
    truncated = False
    statement_id = resp.statement_id
    result = resp.result
    current_chunk = 0  # resp.result is always the first result chunk (index 0)
    while result is not None:
        for row in (result.data_array or []):
            rows.append(dict(zip(cols, row)))
            if len(rows) >= max_rows:
                break
        # Stop if we hit the cap; flag truncation when the API says more remained.
        if len(rows) >= max_rows:
            more_remained = getattr(result, "next_chunk_index", None) is not None
            total = getattr(resp.manifest, "total_row_count", None) if resp.manifest else None
            if more_remained or (total is not None and total > len(rows)):
                truncated = True
                logger.warning(
                    "execute_sql result truncated at %d rows (total_row_count=%s) for query: %.200s",
                    max_rows, total, query,
                )
            break
        next_idx = getattr(result, "next_chunk_index", None)
        if next_idx is None:
            break  # normal end of stream
        # Defensive termination: next_chunk_index must be an int that strictly advances
        # past the chunk we just consumed. A malformed / non-advancing / cyclic value
        # would otherwise spin this loop forever and pin the worker thread (chunk indices
        # are sequential, so a valid next index is always > the current one).
        if not isinstance(next_idx, int) or next_idx <= current_chunk:
            logger.warning(
                "Stopping result pagination for %s: next_chunk_index=%r did not advance past chunk %d",
                statement_id, next_idx, current_chunk,
            )
            truncated = True
            break
        current_chunk = next_idx
        try:
            result = ws.statement_execution.get_statement_result_chunk_n(statement_id, next_idx)
        except Exception as exc:
            # A chunk fetch failing mid-stream means we have a partial result;
            # signal truncation rather than pretend it's complete.
            logger.warning("Error fetching result chunk %s for %s: %s", next_idx, statement_id, exc)
            truncated = True
            break
    return rows, truncated


def execute_sql(query: str, warehouse_id: Optional[str] = None, timeout: int = 30, parameters: Optional[list] = None):
    """Execute SQL and return rows as list[dict] (see execute_sql_meta).

    Thin wrapper that drops the truncation flag, preserving the long-standing
    signature used by ~100 call sites. Callers that must detect truncation call
    execute_sql_meta() directly.
    """
    rows, _ = execute_sql_meta(query, warehouse_id=warehouse_id, timeout=timeout, parameters=parameters)
    return rows


# ---------------------------------------------------------------------------
# App config
# ---------------------------------------------------------------------------

CATALOG = os.environ.get("CATALOG_NAME", "")
SCHEMA = os.environ.get("SCHEMA_NAME", "metadata_results")

# Certified-asset apply policy (shared with the jobs via certification.py). The deployment
# default comes from variables.yml -> CERTIFIED_APPLY_POLICY env; block is a HARD gate the
# per-request certified_policy param cannot loosen. See _filter_stmts_by_policy.
from dbxmetagen.certification import normalize_policy as _normalize_cert_policy
_DEPLOY_CERT_POLICY = _normalize_cert_policy(os.environ.get("CERTIFIED_APPLY_POLICY", "warn"))
_COMPUTE_MODE = os.environ.get("COMPUTE_MODE", "all").strip().lower()
if _COMPUTE_MODE not in ("serverless", "classic", "all"):
    _COMPUTE_MODE = "all"

# Governed UC-Domains tag publishing (UCG-3/4). Opt-in, default-off; the key stays blank until
# verified in a Domains-enabled workspace. Publishing no-ops unless BOTH are set. See governed_tags.py.
from dbxmetagen.governed_tags import normalize_tag_key as _normalize_tag_key
_ENABLE_GOVERNED_TAGS = os.environ.get("ENABLE_GOVERNED_TAGS", "false").strip().lower() == "true"
_GOVERNED_DOMAIN_TAG = _normalize_tag_key(os.environ.get("GOVERNED_DOMAIN_TAG_NAME", ""))
_GOVERNED_DOMAIN_SEP = os.environ.get("GOVERNED_DOMAIN_SEPARATOR", "/") or "/"
try:
    _GOVERNED_TAG_MAX_LEN = int(os.environ.get("GOVERNED_TAG_MAX_LEN", "256") or 256)
except ValueError:
    _GOVERNED_TAG_MAX_LEN = 256

# Customer-context Vector Search index (opt-in, default-off). A Delta-Sync index over the
# customer_context table for SEMANTIC retrieval. It is ONLY consumed by the app (semantic
# resolve-preview) and downstream steps (agents/RAG, Genie, future pipeline). Metadata
# GENERATION never touches it -- the gen path stays on the in-memory exact/ranked cache, so
# there is zero added latency or new runtime dependency in the generation hot path, and a VS
# hiccup can never affect a generation run. Index build/sync is an explicit, gated action.
_ENABLE_CONTEXT_VS = os.environ.get("ENABLE_CONTEXT_VECTOR_INDEX", "false").strip().lower() == "true"
_CC_VS_INDEX_SUFFIX = os.environ.get("CONTEXT_VECTOR_INDEX", "customer_context_vs_index")
_CC_VS_EMBED_MODEL = os.environ.get("EMBEDDING_MODEL", "databricks-gte-large-en")

# UC Pages generation (opt-in, default-off). Prompted Page proposals grounded in persisted
# dbxmetagen context, published via the public Pages REST API only on explicit user action.
# Capability-gated at runtime (Domains/Pages reachable?). See src/dbxmetagen/uc_pages.py.
_ENABLE_UC_PAGES = os.environ.get("ENABLE_UC_PAGES", "false").strip().lower() == "true"

# Upload guardrail: a hard ceiling on any ingested file so an egregiously large upload (a
# multi-GB dump, a 10M-line text file) can't exhaust the single app container's memory. Chosen
# generous -- real glossaries / data dictionaries are far smaller -- so it only blocks abuse.
# Env-overridable for ops. See _read_upload_capped.
try:
    _MAX_UPLOAD_MB = max(int(os.environ.get("MAX_UPLOAD_MB", "25") or 25), 1)
except ValueError:
    _MAX_UPLOAD_MB = 25


def _read_upload_capped(file, max_mb: int = None) -> bytes:
    """Read an UploadFile with a HARD byte cap, so a huge upload can never be loaded whole into
    app memory. Reads at most max_mb+1 bytes (never the entirety of a giant file) and rejects
    413 if it would exceed the cap. A guardrail against egregious/breaking input only -- the
    limit is generous enough that normal scoped context files pass untouched."""
    cap = int(max_mb if max_mb is not None else _MAX_UPLOAD_MB)
    max_bytes = cap * 1024 * 1024
    try:
        raw = file.file.read(max_bytes + 1)
    except Exception as e:
        raise HTTPException(400, detail=f"Could not read the uploaded file: {e}")
    if raw is None:
        return b""
    if len(raw) > max_bytes:
        raise HTTPException(413, detail=(
            f"This file exceeds the {cap} MB upload limit. Split it (for example by schema) or "
            f"upload a more narrowly-scoped file — context works best as concise, scoped notes."))
    return raw


def _read_from_volume_capped(path: str) -> bytes:
    """Download a UC Volume file with the SAME hard byte cap as an upload. Uses the EFFECTIVE
    client — the logged-in user's identity under OBO, otherwise the app service principal — so the
    file must be one that identity can read. Same 413 ceiling, so a huge volume file can't OOM."""
    vp = (path or "").strip()
    if not vp.startswith("/Volumes/"):
        raise HTTPException(400, detail="volume_path must be a UC Volume path starting with /Volumes/")
    cap = _MAX_UPLOAD_MB * 1024 * 1024
    try:
        resp = _get_effective_client().files.download(vp)
        data = resp.contents.read(cap + 1)
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(400, detail=(
            f"Could not read '{vp}' from the volume — does the app"
            f"{' (or your identity under OBO)' if _OBO_ENABLED else ' service principal'} have "
            f"READ VOLUME on it? ({e})"))
    if data is None:
        return b""
    if len(data) > cap:
        raise HTTPException(413, detail=f"This file exceeds the {_MAX_UPLOAD_MB} MB upload limit.")
    return data


def _resolve_ingest_source(file, volume_path) -> tuple[bytes, str]:
    """Return (raw_bytes, filename) from EITHER a multipart upload or a UC Volume path. Lets every
    ingestion endpoint accept both without duplicating the capped-read / download logic."""
    if file is not None and getattr(file, "filename", None):
        return _read_upload_capped(file), (file.filename or "")
    vp = (volume_path or "").strip()
    if vp:
        return _read_from_volume_capped(vp), vp.rstrip("/").rsplit("/", 1)[-1]
    raise HTTPException(400, detail="Provide a file to upload or a volume_path to read from.")

# Required-config validation (DP-2). The deploy still succeeds even when a required
# per-workspace value is missing; instead the frontend renders a blocking banner from
# /api/config's `config_valid`/`config_errors`, and lifespan logs a prominent error.
# `catalog_name` is REQUIRED and cannot be none/null/empty (see variables.yml).
def _compute_config_errors(catalog: str, warehouse_id: str) -> list[str]:
    """Return human-readable messages for missing required deploy config (DP-2)."""
    errors: list[str] = []
    if (catalog or "").strip().lower() in ("", "none", "null"):
        errors.append(
            "CATALOG_NAME is not set. Set `catalog_name` in your variable-overrides.json "
            "(at .databricks/bundle/<target>/variable-overrides.json) and redeploy."
        )
    if not (warehouse_id or "").strip():
        errors.append(
            "WAREHOUSE_ID is not set. Set `warehouse_id` in your variable-overrides.json "
            "and redeploy — dashboard and SQL queries require it."
        )
    return errors


_CONFIG_ERRORS: list[str] = _compute_config_errors(CATALOG, os.environ.get("WAREHOUSE_ID", ""))


def fq(table: str) -> str:
    """Backticked FQN. Shared-config / control-plane tables (exec_context.HOME_TABLES) always
    resolve to home; everything else to the active Deployment's output schema."""
    if table in _xc.HOME_TABLES:
        cat, sch = CATALOG, SCHEMA
    else:
        cat, sch = current_output()
    return f"`{cat}`.`{sch}`.`{table}`"


def out_catalog() -> str:
    """Active output catalog (use instead of the CATALOG global for output data)."""
    return current_output()[0]


def out_schema() -> str:
    """Active output schema (use instead of the SCHEMA global for output data)."""
    return current_output()[1]


# Safe for use in LIKE/WHERE: alphanumeric, underscore, dot, hyphen, space, %
_SAFE_IDENT_RE = re.compile(r"^[a-zA-Z0-9_.\- %]*$")


def _ensure_column(table_fqn: str, col_name: str, col_type: str = "STRING") -> bool:
    """Add a column to a table if it doesn't already exist (schema evolution helper).

    Returns True when the column is confirmed present (already existed or was just
    added), False when the operation could not be completed (e.g. the table does
    not exist yet). Callers that cache a 'done' flag must gate it on this result."""
    try:
        cols = execute_sql(f"DESCRIBE TABLE {table_fqn}", timeout=15)
        if any(r.get("col_name") == col_name for r in cols):
            return True
        execute_sql(f"ALTER TABLE {table_fqn} ADD COLUMN {col_name} {col_type}", timeout=15)
        return True
    except Exception as e:
        logger.debug("_ensure_column(%s, %s) skipped: %s", table_fqn, col_name, e)
        return False


# fk_predictions.relationship_kind discriminates a true referential FK
# ('foreign_key' / legacy NULL) from a broad join key ('join_key'). Only true FKs
# may become ALTER TABLE ADD CONSTRAINT; join keys still feed metric-view / Genie
# joins. Constants are imported from the shared dependency-free fk_constants module
# (single source of truth; the app is Spark-free so it cannot import fk_prediction).
_FK_JOIN_KEY = _FK_JOIN_KEY_CONST
_FK_FOREIGN_KEY = _FK_FOREIGN_KEY_CONST
_FK_NOT_JOIN_KEY_SQL = _FK_NOT_JOIN_KEY_SQL_CONST
_fk_relationship_cols_ensured: set = set()  # output (catalog, schema) pairs already ensured


def _normalize_fk_kind(kind: Optional[str]) -> str:
    """Normalize a user-supplied relationship kind. Anything other than an
    explicit 'foreign_key' becomes 'join_key' — so confirming a join never
    silently asserts a referential constraint."""
    return _FK_FOREIGN_KEY if (kind or "").strip().lower() == _FK_FOREIGN_KEY else _FK_JOIN_KEY


def _ensure_fk_relationship_columns():
    """Idempotently add the Phase-1 relationship columns to fk_predictions so the
    app can write/filter them even when the table predates the library schema bump.

    Only latches the process-global 'done' flag when ALL columns are confirmed
    present; if fk_predictions does not exist yet (_ensure_column returns False),
    the flag stays False so a later call retries once the table appears."""
    global _fk_relationship_cols_ensured
    if current_output() in _fk_relationship_cols_ensured:
        return
    tbl = fq("fk_predictions")
    ok = _ensure_column(tbl, "relationship_kind", "STRING")
    ok = _ensure_column(tbl, "is_composite", "BOOLEAN") and ok
    ok = _ensure_column(tbl, "join_condition", "STRING") and ok
    if ok:
        _fk_relationship_cols_ensured.add(current_output())


def _safe_sql_str(s: Optional[str]) -> str:
    """Escape single quotes for SQL string literal."""
    if s is None:
        return "NULL"
    return "'" + str(s).replace("\\", "\\\\").replace("'", "''") + "'"


def _esc_sql(s) -> str:
    """Escape single quotes for use inside SQL string literal."""
    return str(s or "").replace("'", "''")


_labeled_table_ensured: set = set()  # output (catalog, schema) pairs already ensured
_review_column_ensured: set[str] = set()


def _ensure_labeled_updates_table():
    global _labeled_table_ensured
    if current_output() in _labeled_table_ensured:
        return
    execute_sql(
        f"""
        CREATE TABLE IF NOT EXISTS {fq('metadata_labeled_updates')} (
            update_id STRING NOT NULL,
            source_kb STRING NOT NULL,
            entity_identifier STRING NOT NULL,
            field_name STRING NOT NULL,
            old_value STRING,
            new_value STRING,
            updated_at TIMESTAMP,
            updated_by STRING
        ) COMMENT 'History of human corrections from metadata review app'
        """
    )
    _labeled_table_ensured.add(current_output())


def _ensure_review_updated_at(table_key: str):
    global _review_column_ensured
    if fq(table_key) in _review_column_ensured:
        return
    try:
        execute_sql(f"ALTER TABLE {fq(table_key)} ADD COLUMN review_updated_at TIMESTAMP")
        _review_column_ensured.add(fq(table_key))
    except Exception as e:
        if "already exists" in str(e).lower():
            _review_column_ensured.add(fq(table_key))
        else:
            logger.warning("_ensure_review_updated_at(%s) failed: %s", table_key, e)


_pg_fallback_warned = False


def _kg_noise_filter(alias: str = "") -> str:
    """SQL predicate matching low-value knowledge-graph edges to exclude from
    traversal and graph views (read-layer only; edges remain in the table).

    Drops same_schema/same_security_level cliques, similar_embedding below 0.86
    weight, and same-table column-column similar_embedding pairs. The LIKE guard
    keeps the same-table rule scoped to column ids (cat.sch.tbl.col -> prefix
    cat.sch.tbl has >= 2 dots) so table-table pairs sharing a schema are kept.
    Portable across Postgres (Lakebase) and Spark SQL.
    """
    a = f"{alias}." if alias else ""
    pat = r"\.[^.]+$"
    return (
        f"{a}relationship IN ('same_schema','same_security_level') "
        f"OR ({a}relationship = 'similar_embedding' AND COALESCE({a}weight, 0) < 0.86) "
        f"OR ({a}relationship = 'similar_embedding' "
        f"AND REGEXP_REPLACE({a}src, '{pat}', '') = REGEXP_REPLACE({a}dst, '{pat}', '') "
        f"AND REGEXP_REPLACE({a}src, '{pat}', '') LIKE '%.%.%')"
    )


def _lakebase_serves_current_output() -> bool:
    """The Lakebase graph is synced from home only."""
    cat, sch = current_output()
    return (cat.lower(), sch.lower()) == (CATALOG.lower(), SCHEMA.lower())


def graph_query(sql: str) -> list[dict]:
    """Query graph tables: try Lakebase PG first, fall back to UC Delta tables.

    Lakebase holds only the home schema's graph, so a request for another Deployment's output
    always reads UC Delta (slower, but the right data)."""
    global _pg_fallback_warned
    if pg_configured() and _lakebase_serves_current_output():
        try:
            return pg_execute(sql)
        except HTTPException:
            if not _pg_fallback_warned:
                logger.warning("Lakebase PG not connected, using UC Delta for graph queries")
                _pg_fallback_warned = True
        except Exception as e:
            if not _pg_fallback_warned:
                logger.warning("Lakebase PG not connected (%s), using UC Delta for graph queries", e)
                _pg_fallback_warned = True
    elif not _pg_fallback_warned:
        logger.info("Lakebase not configured (PGHOST not set), using UC Delta for graph queries")
        _pg_fallback_warned = True
    uc_sql = sql.replace("public.graph_nodes", fq("graph_nodes")).replace(
        "public.graph_edges", fq("graph_edges")
    )
    return execute_sql(uc_sql)


def multi_hop_traverse(
    start_node: str,
    max_hops: int = 3,
    relationship: str | None = None,
    edge_type: str | None = None,
    edge_types: list[str] | None = None,
    direction: str = "outgoing",
    quality_threshold: float = 0.0,
    fan_out_limit: int = 0,
) -> dict:
    """Iterative best-first graph traversal with edge_type filtering.

    Accepts either a single ``edge_type`` or a list of ``edge_types`` (OR filter).
    If both are provided, ``edge_types`` takes precedence.

    ``quality_threshold`` filters edges by weight and nodes by quality_score
    (NULL values are treated as high-quality).

    ``fan_out_limit`` caps neighbors per hop via ORDER BY weight DESC LIMIT N.
    Set to 0 for unlimited (original BFS behavior).
    """
    _validate_filter(relationship, "relationship")
    if edge_types:
        for et in edge_types:
            _validate_filter(et, "edge_type")
    else:
        _validate_filter(edge_type, "edge_type")

    visited_nodes: dict[str, dict] = {}
    node_hop: dict[str, int] = {start_node: 0}
    edges_found: list[dict] = []
    seen_edge_ids: set[str] = set()
    frontier = {start_node}

    filters = []
    if relationship:
        filters.append(f"e.relationship = {_safe_sql_str(relationship)}")
    if edge_types:
        et_list = ", ".join(_safe_sql_str(et) for et in edge_types)
        filters.append(f"e.edge_type IN ({et_list})")
    elif edge_type:
        filters.append(f"e.edge_type = {_safe_sql_str(edge_type)}")
    if quality_threshold > 0:
        filters.append(f"COALESCE(e.weight, 1.0) >= {quality_threshold}")
    filters.append(f"NOT ({_kg_noise_filter('e')})")
    filter_clause = (" AND " + " AND ".join(filters)) if filters else ""

    order_limit = ""
    if fan_out_limit > 0:
        order_limit = f" ORDER BY e.weight DESC NULLS LAST LIMIT {fan_out_limit}"

    cols = (
        "e.src, e.dst, e.relationship, e.edge_type, e.weight, "
        "e.join_expression, e.join_confidence, e.ontology_rel, e.source_system, "
        "e.edge_id"
    )

    for hop in range(max_hops):
        if not frontier:
            break
        id_list = ", ".join(_safe_sql_str(n) for n in frontier)
        if direction == "outgoing":
            q = f"SELECT {cols} FROM public.graph_edges e WHERE e.src IN ({id_list}) {filter_clause}{order_limit}"
        elif direction == "incoming":
            q = f"SELECT {cols} FROM public.graph_edges e WHERE e.dst IN ({id_list}) {filter_clause}{order_limit}"
        else:
            q = (
                f"SELECT {cols} FROM public.graph_edges e "
                f"WHERE (e.src IN ({id_list}) OR e.dst IN ({id_list})) {filter_clause}{order_limit}"
            )
        rows = graph_query(q)
        next_frontier = set()
        for r in rows:
            eid = r.get("edge_id") or f"{r['src']}::{r['dst']}::{r.get('relationship', '')}"
            if eid in seen_edge_ids:
                continue
            seen_edge_ids.add(eid)
            edges_found.append(r)
            for side in ("src", "dst"):
                nid = r.get(side)
                if nid and nid not in visited_nodes:
                    next_frontier.add(nid)
        frontier = next_frontier - set(visited_nodes.keys()) - {start_node}
        # Fetch node details for new frontier, with optional quality filter
        if frontier:
            nid_list = ", ".join(_safe_sql_str(n) for n in frontier)
            quality_filter = ""
            if quality_threshold > 0:
                quality_filter = f" AND COALESCE(quality_score, 1.0) >= {quality_threshold}"
            nq = (
                f"SELECT id, node_type, domain, display_name, short_description, "
                f"sensitivity, status FROM public.graph_nodes WHERE id IN ({nid_list}){quality_filter}"
            )
            accepted_ids = set()
            for nr in graph_query(nq):
                visited_nodes[nr["id"]] = nr
                node_hop.setdefault(nr["id"], hop + 1)
                accepted_ids.add(nr["id"])
            frontier = frontier & accepted_ids

    # Also fetch start node details
    start_rows = graph_query(
        f"SELECT id, node_type, domain, display_name, short_description "
        f"FROM public.graph_nodes WHERE id = {_safe_sql_str(start_node)}"
    )
    if start_rows:
        visited_nodes[start_node] = start_rows[0]

    return {
        "start_node": start_node,
        "hops": max_hops,
        "nodes": visited_nodes,
        "edges": edges_found,
        "node_count": len(visited_nodes),
        "edge_count": len(edges_found),
        "node_hop": node_hop,
    }


# ---------------------------------------------------------------------------
# FastAPI app
# ---------------------------------------------------------------------------


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("dbxmetagen API starting – catalog=%s schema=%s obo=%s", CATALOG, SCHEMA, _OBO_ENABLED)
    for _err in _CONFIG_ERRORS:
        logger.error("CONFIG ERROR (deploy incomplete): %s", _err)
    if _OBO_ENABLED:
        logger.info(
            "OBO mode active – ensure workspace preview "
            "'Databricks Apps - On-Behalf-Of User Authorization' is enabled"
        )
    if pg_configured():
        try:
            logger.info(
                "Lakebase PG connection configured -> %s:%s/%s",
                os.environ.get("PGHOST"),
                os.environ.get("PGPORT", "5432"),
                os.environ.get("PGDATABASE"),
            )
            get_engine()
            logger.info("Lakebase engine created OK")
        except Exception as e:
            logger.error("Lakebase engine creation failed (non-fatal): %s", e)
    else:
        logger.warning("PGHOST not set – add Lakebase database resource in Apps UI")

    route_count = len([r for r in app.routes if hasattr(r, "methods")])
    mount_count = len([r for r in app.routes if not hasattr(r, "methods")])
    logger.info("Routes registered: %d endpoints, %d mounts", route_count, mount_count)
    for r in app.routes:
        if hasattr(r, "methods"):
            logger.info("  %s %s", r.methods, r.path)

    # Custom agent MCP route (gated on ENABLE_AGENT_MCP): the mounted streamable-HTTP
    # sub-app needs its session manager driven by the parent app's lifespan.
    if _AGENT_MCP_ENABLED:
        from mcp_server import get_mcp_server
        logger.info("Custom agent MCP route enabled -- starting MCP session manager at /mcp")
        async with get_mcp_server().session_manager.run():
            yield
        return

    yield


app = FastAPI(title="dbxmetagen API", version="0.8.11", lifespan=lifespan)
# No CORSMiddleware: the React UI is served from this same origin (and local dev
# goes through the Vite /api proxy), so cross-origin browser access is never needed.

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response


class OBOMiddleware(BaseHTTPMiddleware):
    """Set the OBO user token ContextVar for the duration of each request."""
    async def dispatch(self, request: Request, call_next):
        if _OBO_ENABLED:
            token = request.headers.get("x-forwarded-access-token")
            _obo_token_var.set(token)
            if request.url.path.startswith("/api/") and not token:
                logger.warning(
                    "OBO enabled but x-forwarded-access-token missing for %s %s -- "
                    "SQL will run as app service principal",
                    request.method, request.url.path,
                )
        response: Response = await call_next(request)
        response.headers["X-Auth-Identity"] = _auth_identity_label()
        return response


DEPLOYMENT_HEADER = "X-Dbxmetagen-Deployment"
_REGISTRY_TTL_S = 30.0
_registry_cache: dict = {"at": 0.0, "rows": None}


def _registry_snapshot(force: bool = False) -> list:
    """Active Deployments (TTL-cached). Also refreshes the strict-fallback flag."""
    import time as _t
    if not force and _registry_cache["rows"] is not None and _t.time() - _registry_cache["at"] < _REGISTRY_TTL_S:
        return _registry_cache["rows"]
    try:
        rows = _load_deployments(create_if_missing=False)
    except Exception as e:
        if _is_missing_table_error(e):
            rows = []   # registry never created: no Deployments yet
        elif _registry_cache["rows"] is not None:
            # A transient failure must not read as "no Deployments" (that would send a
            # Deployment tab's work to home). Keep the last good snapshot and retry soon.
            logger.warning("Deployment registry read failed (%s); keeping last snapshot", e)
            _registry_cache["at"] = _t.time() - _REGISTRY_TTL_S + 5
            return _registry_cache["rows"]
        else:
            raise RegistryUnavailable(f"Deployment registry unavailable: {e}") from e
    _registry_cache.update(at=_t.time(), rows=rows)
    home_fq = f"{CATALOG}.{SCHEMA}".lower()
    _xc.set_multi_output(any(d.output_fq(CATALOG, SCHEMA) != home_fq for d in rows))
    return rows


class RegistryUnavailable(RuntimeError):
    """The registry could not be read and no earlier snapshot exists."""


def _is_missing_table_error(e: Exception) -> bool:
    msg = str(e)
    return ("TABLE_OR_VIEW_NOT_FOUND" in msg or "SCHEMA_NOT_FOUND" in msg
            or (isinstance(e, HTTPException) and getattr(e, "status_code", None) == 404))


def _invalidate_registry_cache() -> None:
    _registry_cache.update(at=0.0, rows=None)
    _GENIE_BUNDLE_CACHE.clear()


def _context_for(deployment_id: Optional[str]) -> ExecutionContext:
    """Resolve a request's output target. The registry is the allowlist: request text is only
    compared against registry ids, never put into SQL. Unknown/inactive id -> ValueError."""
    rows = _registry_snapshot()
    if deployment_id:
        d = next((x for x in rows if x.deployment_id == deployment_id), None)
        if d is None:
            raise ValueError("Unknown or inactive Deployment")
    else:
        d = next((x for x in rows if x.is_default), None)
    if d is None:
        return _xc.home_context()
    return ExecutionContext(
        catalog=d.output_catalog or CATALOG, schema=d.output_schema or SCHEMA,
        deployment_id=d.deployment_id, revision=d.revision, ontology_bundle=d.ontology_bundle or "",
    )


class DeploymentMiddleware(BaseHTTPMiddleware):
    """Set the active Deployment (output schema) for each /api request.

    Order: X-Dbxmetagen-Deployment header, then ?deployment_id= (downloads, SSE, <img>), then the
    registry default, then home. Registry endpoints themselves run without a Deployment context.
    """
    async def dispatch(self, request: Request, call_next):
        path = request.url.path
        # /api: the app; /mcp: the optional agent MCP route (its tools read output tables too).
        if not (path.startswith("/api/") or path.startswith("/mcp")) or path.startswith("/api/deployments"):
            return await call_next(request)
        dep_id = request.headers.get(DEPLOYMENT_HEADER) or request.query_params.get("deployment_id") or ""
        from starlette.concurrency import run_in_threadpool
        from starlette.responses import JSONResponse as _JR
        try:
            ctx = await run_in_threadpool(_context_for, dep_id.strip() or None)
        except ValueError:
            # The header lets the UI tell a stale stored id apart from other 400s and reset it.
            return _JR({"detail": "Unknown or inactive Deployment"}, status_code=400,
                       headers={"X-Dbxmetagen-Deployment-Error": "unknown"})
        except RegistryUnavailable as e:
            return _JR({"detail": str(e)}, status_code=503)
        token = _xc.set_context(ctx)
        try:
            response: Response = await call_next(request)
        finally:
            _xc.reset_context(token)
        if ctx.deployment_id:
            response.headers["X-Dbxmetagen-Deployment"] = ctx.deployment_id
        return response


class DebugRoutingMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        path = request.url.path
        method = request.method
        if path.startswith("/api/"):
            logger.info(">> %s %s [%s]", method, path, _auth_identity_label())
        response: Response = await call_next(request)
        if path.startswith("/api/") and response.status_code >= 400:
            logger.warning("<< %s %s -> %d [%s]", method, path, response.status_code, _auth_identity_label())
        return response


app.add_middleware(DebugRoutingMiddleware)
app.add_middleware(DeploymentMiddleware)
app.add_middleware(OBOMiddleware)


@app.exception_handler(MissingDeploymentContext)
async def _missing_ctx_handler(request, exc):
    from starlette.responses import JSONResponse as _JR
    logger.error("Missing Deployment context on %s: %s", request.url.path, exc)
    return _JR({"detail": str(exc)}, status_code=409)


@app.get("/api/health")
def health():
    """Simple health check that verifies routes are loaded."""
    route_count = len([r for r in app.routes if hasattr(r, "methods")])
    return {
        "status": "ok",
        "routes": route_count,
        "route_list": [
            {"path": r.path, "methods": list(r.methods)}
            for r in app.routes if hasattr(r, "methods")
        ][:20],
    }


def _resolve_user_identity() -> tuple[Optional[str], Optional[str]]:
    """Return (user_email, error_reason) for the current request's identity."""
    if not _OBO_ENABLED:
        return None, "OBO is disabled"
    token = _obo_token_var.get(None)
    if not token:
        return None, "OBO is enabled but no x-forwarded-access-token header was received"
    try:
        return _get_effective_client().current_user.me().user_name, None
    except Exception as e:
        return None, f"OBO token present but identity lookup failed: {_sanitize_sdk_error(e)}"


@app.get("/api/config")
def get_config():
    """Return current catalog/schema defaults and processing settings for frontend."""
    host = ""
    try:
        host = _get_effective_client().config.host or ""
    except Exception:
        host = os.environ.get("DATABRICKS_HOST", "")
    pkg_version = ""
    try:
        from importlib.metadata import version as _pkg_ver
        pkg_version = _pkg_ver("dbxmetagen").split("+")[0]
    except Exception:
        pass
    return {
        "catalog_name": out_catalog(),
        "schema_name": out_schema(),
        "model": _LLM_MODEL,
        "sample_size": int(os.environ.get("SAMPLE_SIZE", "5")),
        "apply_ddl": os.environ.get("APPLY_DDL", "false").lower() == "true",
        "use_kb_comments": os.environ.get("USE_KB_COMMENTS", "false").lower() == "true",
        "use_customer_context": os.environ.get("USE_CUSTOMER_CONTEXT", "false").lower() == "true",
        "include_lineage": os.environ.get("INCLUDE_LINEAGE", "true").lower() == "true",
        "federation_mode": os.environ.get("FEDERATION_MODE", "false").lower() == "true",
        "workspace_host": host.rstrip("/"),
        "available_models": _AVAILABLE_MODELS,
        "lakebase_configured": pg_configured(),
        "obo_enabled": _OBO_ENABLED,
        "mlflow_experiment_id": _get_mlflow_experiment_id(),
        "app_display_name": os.environ.get("APP_DISPLAY_NAME", ""),
        "default_view_mode": (
            "simplified"
            if os.environ.get("DEFAULT_VIEW_MODE", "advanced").strip().lower() == "simplified"
            else "advanced"
        ),
        "config_valid": len(_CONFIG_ERRORS) == 0,
        "config_errors": _CONFIG_ERRORS,
        "certified_apply_policy": _DEPLOY_CERT_POLICY,
        "enable_governed_tags": _ENABLE_GOVERNED_TAGS and bool(_GOVERNED_DOMAIN_TAG),
        "governed_domain_tag_name": _GOVERNED_DOMAIN_TAG,
        "enable_context_vector_index": _ENABLE_CONTEXT_VS,
        "enable_uc_pages": _ENABLE_UC_PAGES,
        "max_upload_mb": _MAX_UPLOAD_MB,
        # Which twin job set the bundle deployed (var.compute_mode). Unset (pre-split deploys,
        # local dev) = "all", i.e. the old behavior: both sets exist and the UI shows the toggle.
        "compute_mode": _COMPUTE_MODE,
        "version": pkg_version,
    }


def _get_mlflow_experiment_id() -> str | None:
    try:
        from agent.tracing import MLFLOW_EXPERIMENT_ID, _init_tracing
        if MLFLOW_EXPERIMENT_ID is None:
            _init_tracing()
            from agent.tracing import MLFLOW_EXPERIMENT_ID as eid
            return eid
        return MLFLOW_EXPERIMENT_ID
    except Exception:
        return None


@app.get("/api/auth/check")
def auth_check():
    """Verify the current caller's UC access to the configured catalog/schema.

    Returns detailed diagnostics so customers can tell exactly whether OBO
    is firing, who the query runs as, and what went wrong.
    """
    identity_label = _auth_identity_label()
    identity_email, identity_error = _resolve_user_identity()
    has_obo_token = _OBO_ENABLED and bool(_obo_token_var.get(None))

    result = {
        "obo_enabled": _OBO_ENABLED,
        "obo_token_received": has_obo_token,
        "running_as": identity_label,
        "user_identity": identity_email,
        "identity_error": identity_error,
        "has_catalog_access": False,
        "catalog_error": None,
        "has_schema_access": False,
        "schema_error": None,
        "catalog": out_catalog(),
        "schema": out_schema(),
    }

    if not _OBO_ENABLED:
        result["message"] = "OBO is disabled; all operations use the app service principal."

    try:
        execute_sql(f"USE CATALOG `{out_catalog()}`")
        result["has_catalog_access"] = True
    except Exception as e:
        result["catalog_error"] = str(getattr(e, "detail", e))
        return result
    try:
        rows = execute_sql(f"SHOW SCHEMAS IN `{out_catalog()}` LIKE '{out_schema()}'")
        result["has_schema_access"] = len(rows) > 0
        if not result["has_schema_access"]:
            result["schema_error"] = f"Schema '{out_schema()}' not found in catalog '{out_catalog()}'"
    except Exception as e:
        result["schema_error"] = str(getattr(e, "detail", e))
    return result


@app.get("/api/catalog/diagnose")
def diagnose_catalog(catalog: str, schema: str = ""):
    """Run diagnostic checks against a catalog (including foreign catalogs).

    Returns partial-success JSON so each check runs independently.
    """
    identity_label = _auth_identity_label()
    has_obo = _OBO_ENABLED and bool(_obo_token_var.get(None))
    result = {
        "catalog": catalog,
        "schema": schema or None,
        "running_as": identity_label,
        "obo_token_received": has_obo,
        "checks": {},
    }

    def _check(name, fn):
        try:
            data = fn()
            result["checks"][name] = {"status": "ok", "data": data}
        except HTTPException as he:
            result["checks"][name] = {"status": "error", "detail": he.detail}
        except Exception as e:
            result["checks"][name] = {"status": "error", "detail": str(e)}

    # 1. Is the catalog visible in system.information_schema?
    def check_catalog_visible():
        rows = execute_sql(
            f"SELECT catalog_name, catalog_type FROM system.information_schema.catalogs "
            f"WHERE catalog_name = '{catalog}'"
        )
        if not rows:
            raise ValueError(f"Catalog '{catalog}' not found in system.information_schema.catalogs")
        return rows[0]

    _check("catalog_visible", check_catalog_visible)

    # 2. Can we USE CATALOG?
    _check("use_catalog", lambda: (execute_sql(f"USE CATALOG `{catalog}`"), "ok")[1])

    # 3. Can we list schemas?
    def check_list_schemas():
        rows = execute_sql(f"SHOW SCHEMAS IN `{catalog}`")
        return {"count": len(rows), "schemas": [r.get("databaseName", r.get("namespace", "")) for r in rows[:20]]}

    _check("list_schemas", check_list_schemas)

    # 4-5. Schema-specific checks
    if schema:
        def check_list_tables():
            rows = execute_sql(
                f"SELECT table_name, table_type FROM system.information_schema.tables "
                f"WHERE table_catalog = '{catalog}' AND table_schema = '{schema}' LIMIT 25"
            )
            return {"count": len(rows), "tables": rows}

        _check("list_tables", check_list_tables)

        # 5. Can we SELECT from the first table? (tests actual connectivity)
        def check_select_one():
            tbl_rows = execute_sql(
                f"SELECT table_name FROM system.information_schema.tables "
                f"WHERE table_catalog = '{catalog}' AND table_schema = '{schema}' LIMIT 1"
            )
            if not tbl_rows:
                return "no tables found to test"
            tbl = tbl_rows[0]["table_name"]
            execute_sql(f"SELECT 1 FROM `{catalog}`.`{schema}`.`{tbl}` LIMIT 1")
            return f"SELECT from `{catalog}`.`{schema}`.`{tbl}` succeeded"

        _check("select_connectivity", check_select_one)

    return result


# ---------------------------------------------------------------------------
# Request / response models
# ---------------------------------------------------------------------------


class JobRunRequest(BaseModel):
    job_id: Optional[int] = None
    job_name: Optional[str] = None
    # Metadata job params
    table_names: Optional[str] = None
    mode: Optional[str] = None
    apply_ddl: bool = False
    use_kb_comments: bool = False
    use_customer_context: bool = False
    include_lineage: bool = False
    # Defaults True to match variables.yml (global default) -- older callers that omit it
    # keep today's behavior; the field lets the UI turn it OFF explicitly.
    include_existing_table_comment: bool = True
    federation_mode: bool = False
    # Analytics pipeline params
    catalog_name: Optional[str] = None
    schema_name: Optional[str] = None
    ontology_bundle: Optional[str] = None
    domain_config: Optional[str] = None
    sweep_stale_docs: bool = False
    sweep_stale_edges: bool = False
    sweep_stale_entities: bool = False
    # Per-run opt-in to skip applying to certified assets (warn policy). block always skips,
    # allow never skips -- enforced by the job via certified_apply_policy regardless of this.
    skip_certified_assets: bool = False
    # Launch from a registered Deployment: the server resolves scope, bundle, domain and output
    # target from the registry and ignores the client's values for those fields.
    deployment_id: Optional[str] = None
    extra_params: dict = {}


class GraphQueryRequest(BaseModel):
    question: str


class GraphTraverseRequest(BaseModel):
    start_node: str
    max_hops: int = 3
    relationship: Optional[str] = None
    direction: str = "outgoing"  # outgoing | incoming | both


class SemanticLayerQuestionsRequest(BaseModel):
    questions: list[str]


class SemanticProfileRequest(BaseModel):
    profile_name: str
    questions: list[str]
    table_patterns: list[str] = []
    business_context: Optional[str] = None


class SemanticGenerateRequest(BaseModel):
    tables: list[str]
    questions: list[str]
    catalog_name: Optional[str] = None
    schema_name: Optional[str] = None
    model_endpoint: str = _LLM_MODEL
    project_id: Optional[str] = None
    profile_id: Optional[str] = None
    mode: str = (
        "replace"  # "replace" (supersede matching), "additive" (skip supersede), "replace_all" (supersede ALL in project)
    )
    business_context: Optional[str] = None
    generation_style: str = "comprehensive"  # "comprehensive" (one broad view per grain) or "targeted" (themed views)
    max_views: Optional[int] = None  # user cap on planned views; None = server-recommended default
    materialize: bool = False  # attach an unaggregated materialization to each generated view
    materialization_schedule: str = "every 6 hours"  # refresh schedule (MV schedule clause syntax)


class SemanticProjectRequest(BaseModel):
    project_name: str
    description: str = ""


class MetricViewCreateRequest(BaseModel):
    target_catalog: str
    target_schema: str


class GenieGenerateRequest(BaseModel):
    table_identifiers: list[str]
    questions: list[str] = []
    metric_view_names: list[str] = []
    kpi_names: list[str] = []
    model_endpoint: str = _LLM_MODEL
    business_context: Optional[str] = None
    refinement_feedback: Optional[str] = None
    prior_result: Optional[dict] = None


class SuggestQuestionsRequest(BaseModel):
    table_identifiers: list[str]
    metric_view_names: list[str] = []
    model_endpoint: str = _LLM_MODEL
    count: int = 8
    purpose: str = "genie"  # "genie" or "metric_views"
    business_context: Optional[str] = None
    existing_questions: list[str] = []


class GenieCreateRequest(BaseModel):
    title: str
    description: Optional[str] = None
    serialized_space: dict
    warehouse_id: Optional[str] = None
    space_id: Optional[str] = None  # if provided, update instead of create


class GenieUpdateAssistRequest(BaseModel):
    section: str  # joins, instructions, questions, measures, filters, expressions, example_sql, synonyms
    table_identifiers: list[str] = []
    existing_items: Optional[list | dict] = None
    user_prompt: str = ""
    model_endpoint: str = _LLM_MODEL


class GenieEnrichDescriptionRequest(BaseModel):
    table_identifier: str
    existing_description: Optional[str] = None


# ---------------------------------------------------------------------------
# Jobs endpoints
# ---------------------------------------------------------------------------


def _get_job_with_retry(ws, job_id: int, retries: int = 3):
    """Call ws.jobs.get with retry on transient errors (503, timeouts)."""
    import time

    transient_markers = ("temporarily unavailable", "503", "timed out", "connection")
    for attempt in range(retries + 1):
        try:
            return ws.jobs.get(job_id)
        except Exception as e:
            msg = str(e).lower()
            if attempt < retries and any(m in msg for m in transient_markers):
                wait = 0.5 * (2 ** attempt)
                logger.debug("Transient error fetching job %d, retry %d in %.1fs: %s", job_id, attempt + 1, wait, e)
                time.sleep(wait)
            else:
                raise


def _list_dbxmetagen_jobs(ws):
    """Return project jobs. Cached 30s.

    Merges two discovery sources so every deployed job is reachable:
      1. Jobs wired into the app via `valueFrom` (fast, resolved by ID).
      2. Name-keyword-matched jobs from `ws.jobs.list()`.

    The app can only carry ~20 resources, so several standalone jobs (e.g.
    sync_ddl, ontology_prediction, knowledge_base, metagen_with_kb,
    semantic_layer) are deployed and granted the app SP CAN_MANAGE_RUN but are
    NOT wired as `valueFrom` env IDs. Discovering by ID alone hid them; adding
    the name-match sweep (deduped by job_id) makes them runnable by name. The
    list() sweep is best-effort -- if it fails but we resolved jobs by ID, we
    degrade to the ID set rather than erroring.
    """
    with _job_list_lock:
        if "jobs" in _job_list_cache:
            return _job_list_cache["jobs"]

    jobs = []
    seen_ids = set()
    for name, job_id in _KNOWN_JOB_IDS.items():
        try:
            j = _get_job_with_retry(ws, job_id)
            jobs.append(j)
            seen_ids.add(j.job_id)
        except Exception as e:
            logger.warning("ws.jobs.get(%s=%d) failed: %s", name, job_id, e)
    if _KNOWN_JOB_IDS:
        logger.info(
            "Job discovery via valueFrom: %d/%d reachable",
            len(jobs),
            len(_KNOWN_JOB_IDS),
        )

    # Name-match sweep to pick up jobs not wired as valueFrom env IDs (deduped).
    try:
        all_jobs = list(ws.jobs.list())
    except Exception as e:
        if jobs:
            logger.warning(
                "ws.jobs.list() failed (%s); using %d valueFrom jobs only",
                e,
                len(jobs),
            )
            with _job_list_lock:
                _job_list_cache["jobs"] = jobs
            return jobs
        logger.error("ws.jobs.list() failed: %s", e)
        raise HTTPException(
            503,
            detail=f"Failed to list jobs from Databricks API: {e}. "
            "Check app SPN permissions and workspace connectivity.",
        )
    added = 0
    for j in all_jobs:
        if (
            j.job_id not in seen_ids
            and j.settings
            and j.settings.name
            and any(kw in j.settings.name.lower() for kw in _JOB_NAME_KEYWORDS)
        ):
            jobs.append(j)
            seen_ids.add(j.job_id)
            added += 1
    logger.info(
        "Job discovery: %d via valueFrom + %d via list() name-match = %d total",
        len(jobs) - added,
        added,
        len(jobs),
    )
    with _job_list_lock:
        _job_list_cache["jobs"] = jobs
    return jobs


# ---------------------------------------------------------------------------
# Job configuration -- IDs injected via app.yaml valueFrom references
# ---------------------------------------------------------------------------

_JOB_ENV_MAP = {
    "metadata_generator": "METADATA_GENERATOR_JOB_ID",
    "metadata_parallel_modes": "METADATA_PARALLEL_MODES_JOB_ID",
    "sync_ddl": "SYNC_DDL_JOB_ID",
    "full_analytics_pipeline": "FULL_ANALYTICS_PIPELINE_JOB_ID",
    "full_analytics_pipeline_serverless": "FULL_ANALYTICS_PIPELINE_SERVERLESS_JOB_ID",
    "fk_prediction": "FK_PREDICTION_JOB_ID",
    "sync_graph_lakebase": "SYNC_GRAPH_LAKEBASE_JOB_ID",
    "sync_graph_lakebase_serverless": "SYNC_GRAPH_LAKEBASE_SERVERLESS_JOB_ID",
    "ontology_prediction": "ONTOLOGY_PREDICTION_JOB_ID",
    "knowledge_base_builder": "KNOWLEDGE_BASE_BUILDER_JOB_ID",
    "profiling": "PROFILING_JOB_ID",
    "metagen_with_kb": "METAGEN_WITH_KB_JOB_ID",
    "semantic_layer": "SEMANTIC_LAYER_JOB_ID",
    "metadata_kb_build": "METADATA_KB_BUILD_JOB_ID",
    "metadata_parallel_kb_build": "METADATA_PARALLEL_KB_BUILD_JOB_ID",
    "metadata_serverless": "METADATA_SERVERLESS_JOB_ID",
    "metadata_parallel_serverless": "METADATA_PARALLEL_SERVERLESS_JOB_ID",
    "kb_enriched_modes": "KB_ENRICHED_MODES_JOB_ID",
    "kb_enriched_serverless": "KB_ENRICHED_SERVERLESS_JOB_ID",
    "import_comments": "IMPORT_COMMENTS_JOB_ID",
    "setup_mcp_servers": "SETUP_MCP_SERVERS_JOB_ID",
    "build_vector_index": "BUILD_VECTOR_INDEX_JOB_ID",
    "build_knowledge_graph": "BUILD_KNOWLEDGE_GRAPH_JOB_ID",
}

_KNOWN_JOB_IDS: dict[str, int] = {}
for _name, _env_var in _JOB_ENV_MAP.items():
    _val = os.environ.get(_env_var)
    if _val:
        try:
            _KNOWN_JOB_IDS[_name] = int(_val)
        except ValueError:
            logger.warning("Invalid %s value: %s", _env_var, _val)

if _KNOWN_JOB_IDS:
    logger.info(
        "Loaded %d job IDs via valueFrom: %s",
        len(_KNOWN_JOB_IDS),
        list(_KNOWN_JOB_IDS.keys()),
    )
else:
    logger.warning("No job IDs found in env vars; will fall back to ws.jobs.list()")


@app.get("/api/jobs")
def list_jobs():
    """List dbxmetagen jobs visible to the app."""
    ws = get_workspace_client()
    jobs = _list_dbxmetagen_jobs(ws)
    return [{"job_id": j.job_id, "name": j.settings.name} for j in jobs]


@app.post("/api/jobs/run")
def run_job(req: JobRunRequest):
    """Trigger a dbxmetagen job by job_id (preferred) or job_name suffix match."""
    logger.info("run_job request: job_id=%s, job_name=%s", req.job_id, req.job_name)
    ws = get_workspace_client()
    if req.job_id:
        target_job_id = req.job_id
    elif req.job_name:
        # Prefer direct lookup in known job IDs (exact or substring match)
        target_job_id = None
        if _KNOWN_JOB_IDS:
            target_job_id = _match_known_job(req.job_name, _KNOWN_JOB_IDS)
            if target_job_id:
                logger.info(
                    "Resolved job_name '%s' via known IDs -> %d",
                    req.job_name,
                    target_job_id,
                )

        if not target_job_id:
            all_jobs = _list_dbxmetagen_jobs(ws)
            matching = [
                j
                for j in all_jobs
                if j.settings
                and j.settings.name
                and j.settings.name.endswith(req.job_name)
            ]
            if not matching:
                matching = [
                    j
                    for j in all_jobs
                    if j.settings
                    and j.settings.name
                    and req.job_name in j.settings.name
                ]
            if matching:
                target_job_id = matching[0].job_id
            else:
                available = [j.settings.name for j in all_jobs if j.settings]
                raise HTTPException(
                    404,
                    detail=f"Job '{req.job_name}' not found. "
                    f"Run 'databricks bundle deploy' to create jobs, then restart the app. "
                    f"Available jobs ({len(available)}): {available}",
                )
    else:
        raise HTTPException(400, detail="Provide job_id or job_name")
    snap = None
    if req.deployment_id:
        snap = _deployment_snapshot(req.deployment_id)   # 404 / 400 (empty scope) on failure
        job_label = _job_label(ws, target_job_id, req.job_name)
        if not snap.is_home and any(k in job_label for k in _HOME_ONLY_JOB_KEYWORDS):
            raise HTTPException(400, detail=(
                "This job writes to fixed home destinations (e.g. the Lakebase graph) and can't run "
                f"for a Deployment whose output is {snap.output_catalog}.{snap.output_schema}."))
        req.catalog_name = snap.output_catalog
        req.schema_name = snap.output_schema
        req.table_names = ",".join(snap.table_names)
        req.ontology_bundle = snap.ontology_bundle or None
        req.domain_config = snap.domain_config or None
    else:
        # No explicit Deployment launch, but the request runs in a tab that works on one: the
        # output target and ontology come from that Deployment (one ontology per output
        # schema); the table scope stays as chosen.
        ctx = _xc.current_context()
        if ctx is not None and ctx.deployment_id:
            job_label = _job_label(ws, target_job_id, req.job_name)
            if not ctx.is_home and any(k in job_label for k in _HOME_ONLY_JOB_KEYWORDS):
                raise HTTPException(400, detail=(
                    "This job writes to fixed home destinations (e.g. the Lakebase graph) and can't run "
                    f"for output {ctx.catalog}.{ctx.schema}."))
            req.catalog_name = ctx.catalog
            req.schema_name = ctx.schema
            if ctx.ontology_bundle:
                req.ontology_bundle = ctx.ontology_bundle
    params = {}
    if req.table_names:
        params["table_names"] = req.table_names
    if req.mode:
        params["mode"] = req.mode
    if req.apply_ddl:
        params["apply_ddl"] = "true"
    if req.use_kb_comments:
        params["use_kb_comments"] = "true"
    if req.use_customer_context:
        params["use_customer_context"] = "true"
    if req.include_lineage:
        params["include_lineage"] = "true"
    # Always forwarded (not omit-when-false): the library default is TRUE, so omitting a
    # false value would silently re-enable it. Explicit string keeps the UI toggle honest.
    params["include_existing_table_comment"] = "true" if req.include_existing_table_comment else "false"
    if req.sweep_stale_docs:
        params["sweep_stale_docs"] = "true"
    if req.sweep_stale_edges:
        params["sweep_stale_edges"] = "true"
    if req.sweep_stale_entities:
        params["sweep_stale_entities"] = "true"
    if req.federation_mode:
        params["federation_mode"] = "true"
    if req.skip_certified_assets:
        params["skip_certified_assets"] = "true"
    if req.catalog_name:
        params["catalog_name"] = req.catalog_name
    if req.schema_name:
        params["schema_name"] = req.schema_name
    if req.ontology_bundle:
        # Always pass the bundle *name* as provenance -- it stamps
        # ontology_entities/ontology_chunks.ontology_bundle, and retrieval +
        # per-bundle MERGE are keyed on it. Notebooks resolve the name to its
        # volume path via resolve_bundle_path(); passing the raw path here
        # pollutes provenance and breaks bundle-scoped filtering/idempotency.
        params["ontology_bundle"] = req.ontology_bundle
        # ontology_bundle may legitimately be a path (handled job-side); only probe the
        # Volume for plain bundle keys.
        if (
            not is_ontology_disabled(req.ontology_bundle)
            and _is_safe_bundle_key(req.ontology_bundle)
            and _load_bundle_from_volume(req.ontology_bundle) is not None
        ):
            params["ontology_config_path"] = f"{_volume_bundle_prefix()}/{req.ontology_bundle}.yaml"
    if req.domain_config:
        params["domain_config_path"] = _resolve_domain_config_path(req.domain_config)
    # Shared app-managed inputs (customer context, acronyms, column descriptions, app-saved
    # bundles) live in the app's home schema. Point the job at them explicitly, so a run whose
    # output goes to another schema still uses them. Only for jobs that declare the params
    # (older deployed jobs may not), and never overriding an explicit caller value.
    if {"context_catalog_name", "context_schema_name"} <= _job_param_names(ws, target_job_id):
        params.setdefault("context_catalog_name", CATALOG)
        params.setdefault("context_schema_name", SCHEMA)
    params.update(req.extra_params)
    if snap is not None:
        # Registry values win over anything in extra_params.
        params.update({"catalog_name": snap.output_catalog, "schema_name": snap.output_schema,
                       "table_names": ",".join(snap.table_names)})
        if snap.ontology_bundle:
            params["ontology_bundle"] = snap.ontology_bundle
        if {"deployment_id", "deployment_revision"} <= _job_param_names(ws, target_job_id):
            params["deployment_id"] = snap.deployment_id
            params["deployment_revision"] = str(snap.revision)
    else:
        _ctx = _xc.current_context()
        if _ctx is not None and _ctx.deployment_id:
            params.update({"catalog_name": _ctx.catalog, "schema_name": _ctx.schema})
            if _ctx.ontology_bundle:
                params["ontology_bundle"] = _ctx.ontology_bundle
    try:
        run = ws.jobs.run_now(job_id=target_job_id, job_parameters=params)
    except Exception as e:
        logger.error("jobs.run_now(job_id=%s) failed: %s", target_job_id, e)
        raise HTTPException(
            500,
            detail=f"Failed to trigger job {target_job_id}: {e}. "
            "The SPN may lack CAN_MANAGE_RUN permission on this job.",
        )
    with _job_list_lock:
        _job_list_cache.clear()
    invalidate_query_caches()
    if snap is not None:
        _record_deployment_run(run.run_id, target_job_id, snap)
        return {"run_id": run.run_id, "deployment_id": snap.deployment_id,
                "output_fq": f"{snap.output_catalog}.{snap.output_schema}", "is_home": snap.is_home}
    return {"run_id": run.run_id}


def _match_known_job(job_name: str, known: dict):
    """Resolve a requested job name (e.g. '_full_analytics_pipeline_serverless') to a known id.

    Exact match first (ignoring a leading '_' and trailing '_job'), then the LONGEST known
    name contained in the request, then the shortest known name containing the request.
    Plain first-substring-wins matched '_full_analytics_pipeline_serverless' to the classic
    'full_analytics_pipeline' job, so the app's serverless option launched classic compute.
    """
    if not job_name or not known:
        return None
    if job_name in known:
        return known[job_name]
    norm = job_name.strip("_")
    if norm.endswith("_job"):
        norm = norm[: -len("_job")]
    if norm in known:
        return known[norm]
    inside = [n for n in known if n in job_name]
    if inside:
        return known[max(inside, key=len)]
    outside = [n for n in known if job_name in n]
    if outside:
        return known[min(outside, key=len)]
    return None


def _job_label(ws, job_id, job_name: Optional[str]) -> str:
    """Name used for the home-only guard: the request's job_name, else the known-jobs key for
    the id, else the job's own name. A launch by id must not slip past the guard."""
    if job_name:
        return job_name.lower()
    for name, jid in (_KNOWN_JOB_IDS or {}).items():
        if str(jid) == str(job_id):
            return name.lower()
    try:
        return (ws.jobs.get(job_id=job_id).settings.name or str(job_id)).lower()
    except Exception:
        return str(job_id)


_JOB_PARAM_NAMES_CACHE: dict = {}


def _job_param_names(ws, job_id) -> set:
    """Job-level parameter names for job_id (cached; empty set if the lookup fails)."""
    if job_id in _JOB_PARAM_NAMES_CACHE:
        return _JOB_PARAM_NAMES_CACHE[job_id]
    try:
        params = ws.jobs.get(job_id=job_id).settings.parameters or []
        names = {p.name for p in params if getattr(p, "name", None)}
    except Exception as e:
        logger.info("Could not read parameters of job %s: %s", job_id, e)
        return set()
    _JOB_PARAM_NAMES_CACHE[job_id] = names
    return names


def _latest_task_attempts(run_tasks):
    """Collapse task retries to one entry per task_key.

    The Jobs API lists every attempt of a retried task as its own entry under
    ``run.tasks`` (same task_key, increasing attempt_number). Rendering them
    as-is gave a failing run one progress bar per retry. Keep the latest
    attempt (highest attempt_number; ties broken by start_time) in the order
    each task first appears, paired with that task's total attempt count.
    """
    latest, counts, order = {}, {}, []
    for t in run_tasks or []:
        if t is None:
            continue
        key = t.task_key
        counts[key] = counts.get(key, 0) + 1
        rank = (getattr(t, "attempt_number", None) or 0, getattr(t, "start_time", None) or 0)
        if key not in latest:
            order.append(key)
            latest[key] = (rank, t)
        elif rank >= latest[key][0]:
            latest[key] = (rank, t)
    return [(latest[k][1], counts[k]) for k in order]


@app.get("/api/jobs/{run_id}/status")
def get_run_status(run_id: int):
    """Get status of a job run with task-level detail."""
    ws = get_workspace_client()
    try:
        run = ws.jobs.get_run(run_id=run_id)
    except Exception as e:
        logger.error("get_run(run_id=%s) failed: %s", run_id, e)
        raise HTTPException(502, detail=f"Failed to fetch run {run_id}: {e}")

    tasks = []
    for t, attempts in _latest_task_attempts(run.tasks):
        ts = t.state if t else None
        tasks.append(
            {
                "task_key": t.task_key,
                "state": (
                    ts.life_cycle_state.value
                    if ts and ts.life_cycle_state
                    else "UNKNOWN"
                ),
                "result": ts.result_state.value if ts and ts.result_state else None,
                "attempts": attempts,
            }
        )

    return {
        "run_id": run.run_id,
        "state": run.state.life_cycle_state.value if run.state else "UNKNOWN",
        "result": (
            run.state.result_state.value
            if run.state and run.state.result_state
            else None
        ),
        "state_message": (
            getattr(run.state, "state_message", None) if run.state else None
        ),
        "run_page_url": getattr(run, "run_page_url", None),
        "start_time": getattr(run, "start_time", None),
        "end_time": getattr(run, "end_time", None),
        "tasks": tasks,
    }


@app.post("/api/jobs/{run_id}/cancel")
def cancel_run(run_id: int):
    """Cancel an in-progress job run (#229.2). Best-effort: a run that is already
    terminal returns ok with cancelled=False rather than erroring."""
    ws = get_workspace_client()
    try:
        ws.jobs.cancel_run(run_id=run_id)
    except Exception as e:
        logger.warning("cancel_run(run_id=%s) failed: %s", run_id, e)
        raise HTTPException(502, detail=f"Failed to cancel run {run_id}: {e}")
    return {"ok": True, "run_id": run_id, "cancelled": True}


@app.get("/api/jobs/runs")
def list_recent_runs(limit: int = 50):
    """Return recent runs across all dbxmetagen jobs."""
    ws = get_workspace_client()
    try:
        dbx_jobs = _list_dbxmetagen_jobs(ws)
    except HTTPException:
        return []
    job_name_map = {j.job_id: j.settings.name for j in dbx_jobs if j.settings}
    runs = []
    for j in dbx_jobs:
        try:
            for r in ws.jobs.list_runs(job_id=j.job_id, limit=10):
                st = r.state if r else None
                runs.append(
                    {
                        "run_id": r.run_id,
                        "job_id": j.job_id,
                        "job_name": job_name_map.get(j.job_id, ""),
                        "state": (
                            st.life_cycle_state.value
                            if st and st.life_cycle_state
                            else "UNKNOWN"
                        ),
                        "result": (
                            st.result_state.value if st and st.result_state else None
                        ),
                        "state_message": (
                            getattr(st, "state_message", None) if st else None
                        ),
                        "start_time": getattr(r, "start_time", None),
                        "run_page_url": getattr(r, "run_page_url", None),
                    }
                )
        except Exception as e:
            logger.warning("list_runs(job_id=%s) failed: %s", j.job_id, e)
    runs.sort(key=lambda r: r.get("start_time") or 0, reverse=True)
    return runs[:limit]


_JOB_NAME_KEYWORDS = {
    "metadata",
    "metagen",
    "dbxmetagen",
    "profiling",
    "ontology",
    "semantic",
    "fk_prediction",
    "sync",
}


@app.get("/api/jobs/health")
def jobs_health_check():
    """Diagnostic preflight: check SPN connectivity and job visibility."""
    report = {
        "known_job_ids_configured": len(_KNOWN_JOB_IDS),
        "jobs_reachable": {},
        "project_jobs_found": 0,
        "project_job_names": [],
        "errors": [],
    }
    ws = get_workspace_client()

    if _KNOWN_JOB_IDS:
        reachable = {}
        for name, job_id in _KNOWN_JOB_IDS.items():
            try:
                j = _get_job_with_retry(ws, job_id)
                reachable[name] = {
                    "id": job_id,
                    "status": "ok",
                    "job_name": j.settings.name if j.settings else None,
                }
                report["project_job_names"].append(
                    j.settings.name if j.settings else f"id:{job_id}"
                )
            except Exception as e:
                reachable[name] = {"id": job_id, "status": "error", "error": str(e)}
                report["errors"].append(f"Job '{name}' (id={job_id}) unreachable: {e}")
        report["jobs_reachable"] = reachable
        report["project_jobs_found"] = sum(
            1 for v in reachable.values() if v["status"] == "ok"
        )
    else:
        report["errors"].append(
            "No job IDs found. Ensure app.yaml has valueFrom entries for each job resource "
            "and dbxmetagen_app.yml declares matching resources, "
            "then run 'databricks bundle deploy' and restart the app."
        )

    return report


# ---------------------------------------------------------------------------
# Metadata endpoints
# ---------------------------------------------------------------------------


def _validate_filter(val: Optional[str], param: str) -> None:
    if val is None or val == "":
        return
    if not _SAFE_IDENT_RE.match(val):
        raise HTTPException(400, f"Invalid {param}: only alphanumeric, underscore, dot, hyphen, space allowed")


@app.get("/api/metadata/log")
def get_metadata_log(limit: int = 100, table_name: Optional[str] = None):
    _validate_filter(table_name, "table_name")
    where = f"WHERE table_name LIKE {_safe_sql_str(f'%{table_name}%')}" if table_name else ""
    q = f"SELECT * FROM {fq('metadata_generation_log')} {where} ORDER BY _created_at DESC LIMIT {limit}"
    # The log table is created on the first generation run. Before then (fresh
    # install) it does not exist; return an empty list so the UI shows an empty
    # state instead of a 404 "table not found" error -- same contract as
    # /api/metadata/has-run below.
    try:
        return execute_sql(q)
    except HTTPException as e:
        if e.status_code == 404:
            return []
        raise


@app.get("/api/metadata/has-run")
def get_metadata_has_run():
    """Whether this instance has ever generated metadata (the generation log has
    any rows). The UI uses this to nudge first-time users away from large initial
    runs. Cheap (LIMIT 1). Distinguishes "never run" (log table absent -> False)
    from a transient error (propagated as non-200 so the UI treats it as unknown
    and does NOT nag)."""
    try:
        rows = execute_sql(f"SELECT 1 FROM {fq('metadata_generation_log')} LIMIT 1")
    except HTTPException as e:
        if e.status_code == 404:
            return {"has_run": False}
        raise
    return {"has_run": len(rows) > 0}


def _processing_issue_kind(status: Optional[str]) -> Optional[str]:
    """Classify a table_processing_log status: 'failed', 'partial', or None (fine)."""
    s = (status or "").strip()
    if s.startswith("Processing failed"):
        return "failed"
    if s.startswith("Partial success"):
        return "partial"
    return None


def _summarize_processing_issues(rows: list[dict]) -> list[dict]:
    """Latest row per (table, mode) within one run, keeping only failed / partial ones.

    A retried task logs the same table again in the same run, so a table that failed
    on attempt 1 and succeeded on attempt 2 must not be reported.
    """
    latest: dict = {}
    for r in rows:
        key = (r.get("full_table_name"), r.get("mode"))
        if key not in latest or str(r.get("_updated_at") or "") >= str(latest[key].get("_updated_at") or ""):
            latest[key] = r
    issues = []
    for (table, mode), r in latest.items():
        kind = _processing_issue_kind(r.get("status"))
        if not kind:
            continue

        def _int(v):
            try:
                return int(v) if v not in (None, "") else None
            except (TypeError, ValueError):
                return None

        issues.append({
            "table": table,
            "mode": mode,
            "kind": kind,
            "status": r.get("status"),
            "columns_missing": _int(r.get("columns_missing")),
            "columns_expected": _int(r.get("columns_expected")),
            "missing_columns": r.get("missing_columns") or None,
            "updated_at": r.get("_updated_at"),
        })
    issues.sort(key=lambda i: (i["kind"] != "failed", str(i["table"] or "")))
    return issues


@app.get("/api/metadata/processing-issues")
def get_processing_issues(run_id: int):
    return _processing_issues_for_run(run_id)


def _processing_issues_for_run(run_id: int) -> dict:
    """Failed and partially generated tables for one job run, from table_processing_log.

    The app calls this when a generation run it is tracking finishes, so a run that
    "succeeded" while some tables failed or lost columns to malformed model output
    gets a visible notification. Rows are matched on the run_id the job stamps on
    each log row. Returns supported=False (no error) when the log table doesn't
    exist yet or predates the run_id column.
    """
    empty = {"run_id": run_id, "supported": False, "issues": [], "failed": 0, "partial": 0}
    q = (
        f"SELECT * FROM {fq('table_processing_log')} "
        f"WHERE run_id = {_safe_sql_str(str(int(run_id)))}"
    )
    try:
        rows = execute_sql(q)
    except HTTPException as e:
        detail = str(e.detail or "")
        if e.status_code == 404 or "UNRESOLVED_COLUMN" in detail or "cannot be resolved" in detail:
            return empty
        raise
    issues = _summarize_processing_issues(rows)
    return {
        "run_id": run_id,
        "supported": True,
        "issues": issues,
        "failed": sum(1 for i in issues if i["kind"] == "failed"),
        "partial": sum(1 for i in issues if i["kind"] == "partial"),
    }


_MAX_ISSUE_RUN_IDS = 50


def _parse_run_ids(run_ids: str) -> list[int]:
    """Comma-separated job run ids -> de-duplicated ints (digits only, max 50)."""
    out: list[int] = []
    for part in (run_ids or "").split(","):
        p = part.strip()
        if p.isdigit() and int(p) not in out:
            out.append(int(p))
    return out[:_MAX_ISSUE_RUN_IDS]


@app.get("/api/metadata/processing-issues/runs")
def get_processing_issues_for_runs(run_ids: str = ""):
    return _processing_issues_for_runs(run_ids)


def _processing_issues_for_runs(run_ids: str) -> dict:
    """Run History badges: {run_id: summary} for the given runs that had failed or
    partially generated tables. Runs without issues are omitted.

    One query for a page of runs. It keeps only the latest row per (run, table, mode)
    and only failed / partial ones, so a 1,000-table run returns just its problem
    tables, and a table that a task retry fixed is not reported. Returns {} when the
    log table doesn't exist yet or predates the run_id column.
    """
    ids = _parse_run_ids(run_ids)
    if not ids:
        return {}
    id_list = ", ".join(_safe_sql_str(str(i)) for i in ids)
    q = (
        f"SELECT * FROM {fq('table_processing_log')} "
        f"WHERE run_id IN ({id_list}) "
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY run_id, full_table_name, mode "
        "ORDER BY _updated_at DESC) = 1 "
        "AND (status LIKE 'Processing failed%' OR status LIKE 'Partial success%')"
    )
    try:
        rows = execute_sql(q)
    except HTTPException as e:
        detail = str(e.detail or "")
        if e.status_code == 404 or "UNRESOLVED_COLUMN" in detail or "cannot be resolved" in detail:
            return {}
        raise
    by_run: dict[str, list[dict]] = {}
    for r in rows:
        by_run.setdefault(str(r.get("run_id")), []).append(r)
    out = {}
    for rid, run_rows in by_run.items():
        issues = _summarize_processing_issues(run_rows)
        if issues:
            out[rid] = {
                "issues": issues,
                "failed": sum(1 for i in issues if i["kind"] == "failed"),
                "partial": sum(1 for i in issues if i["kind"] == "partial"),
            }
    return out


@app.get("/api/metadata/knowledge-base")
def get_knowledge_base(table_name: Optional[str] = None, schema_name: Optional[str] = None, limit: int = 100):
    _validate_filter(table_name, "table_name")
    _validate_filter(schema_name, "schema_name")
    clauses = []
    if table_name:
        clauses.append(f"table_name LIKE {_safe_sql_str(f'%{table_name}%')}")
    if schema_name:
        clauses.append(f"`schema` = {_safe_sql_str(schema_name)}")
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    q = f"SELECT * FROM {fq('table_knowledge_base')} {where} ORDER BY table_name LIMIT {limit}"
    return execute_sql(q)


@app.get("/api/metadata/column-kb")
def get_column_kb(table_name: Optional[str] = None, column_name: Optional[str] = None, limit: int = 200):
    _validate_filter(table_name, "table_name")
    _validate_filter(column_name, "column_name")
    clauses = []
    if table_name:
        clauses.append(f"table_name LIKE {_safe_sql_str(f'%{table_name}%')}")
    if column_name:
        clauses.append(f"column_name LIKE {_safe_sql_str(f'%{column_name}%')}")
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    q = f"SELECT * FROM {fq('column_knowledge_base')} {where} ORDER BY table_name, column_name LIMIT {limit}"
    return execute_sql(q)


@app.get("/api/metadata/schema-kb")
def get_schema_kb(schema_name: Optional[str] = None):
    _validate_filter(schema_name, "schema_name")
    where = f"WHERE schema_name = {_safe_sql_str(schema_name)}" if schema_name else ""
    q = f"SELECT * FROM {fq('schema_knowledge_base')} {where} ORDER BY schema_name"
    return execute_sql(q)


@app.get("/api/metadata/geo-classifications")
def get_geo_classifications(table_name: Optional[str] = None, classification: Optional[str] = None, limit: int = 500):
    clauses = []
    if table_name:
        _validate_filter(table_name, "table_name")
        clauses.append(f"table_name = {_safe_sql_str(table_name)}")
    if classification:
        _validate_filter(classification, "classification")
        clauses.append(f"classification = {_safe_sql_str(classification)}")
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    q = f"SELECT * FROM {fq('geo_classifications')} {where} ORDER BY table_name, column_name LIMIT {limit}"
    return execute_sql(q)


# --- PATCH KB: request bodies ---
class TableKBRow(BaseModel):
    table_name: str
    comment: Optional[str] = None
    domain: Optional[str] = None
    subdomain: Optional[str] = None
    has_pii: Optional[bool] = None
    has_phi: Optional[bool] = None


class ColumnKBRow(BaseModel):
    column_id: Optional[str] = None
    table_name: Optional[str] = None
    column_name: Optional[str] = None
    comment: Optional[str] = None
    classification: Optional[str] = None
    classification_type: Optional[str] = None


class SchemaKBRow(BaseModel):
    schema_id: str
    comment: Optional[str] = None
    domain: Optional[str] = None


def _record_labeled_update(
    source_kb: str,
    entity_id: str,
    field_name: str,
    old_value: Optional[str],
    new_value: Optional[str],
    updated_by: Optional[str] = None,
):
    _ensure_labeled_updates_table()
    uid = str(_uuid.uuid4())
    execute_sql(
        f"""
        INSERT INTO {fq('metadata_labeled_updates')}
        (update_id, source_kb, entity_identifier, field_name, old_value, new_value, updated_at, updated_by)
        VALUES ({_safe_sql_str(uid)}, {_safe_sql_str(source_kb)}, {_safe_sql_str(entity_id)}, {_safe_sql_str(field_name)},
                {_safe_sql_str(old_value)}, {_safe_sql_str(new_value)}, current_timestamp(), {_safe_sql_str(updated_by)})
        """
    )


@app.patch("/api/metadata/knowledge-base")
def patch_knowledge_base(body: list[TableKBRow]):
    _ensure_labeled_updates_table()
    _ensure_review_updated_at("table_knowledge_base")
    tbl = fq("table_knowledge_base")
    for row in body:
        if not row.table_name or not _SAFE_IDENT_RE.match(row.table_name):
            raise HTTPException(400, "Invalid table_name")
        current = execute_sql(
            f"SELECT table_name, comment, domain, subdomain FROM {tbl} WHERE table_name = {_safe_sql_str(row.table_name)} LIMIT 1"
        )
        old = current[0] if current else {}
        updates = []
        if row.comment is not None:
            updates.append(f"comment = {_safe_sql_str(row.comment)}")
            if old.get("comment") != row.comment:
                _record_labeled_update("table_kb", row.table_name, "comment", old.get("comment"), row.comment)
        if row.domain is not None:
            updates.append(f"domain = {_safe_sql_str(row.domain)}")
            if old.get("domain") != row.domain:
                _record_labeled_update("table_kb", row.table_name, "domain", old.get("domain"), row.domain)
        if row.subdomain is not None:
            updates.append(f"subdomain = {_safe_sql_str(row.subdomain)}")
            if old.get("subdomain") != row.subdomain:
                _record_labeled_update("table_kb", row.table_name, "subdomain", old.get("subdomain"), row.subdomain)
        if row.has_pii is not None:
            updates.append(f"has_pii = {str(row.has_pii).lower()}")
        if row.has_phi is not None:
            updates.append(f"has_phi = {str(row.has_phi).lower()}")
        if not updates:
            continue
        updates.append("updated_at = current_timestamp()")
        updates.append("review_updated_at = current_timestamp()")
        execute_sql(
            f"UPDATE {tbl} SET {', '.join(updates)} WHERE table_name = {_safe_sql_str(row.table_name)}"
        )
    return {"updated": len(body)}


@app.patch("/api/metadata/column-kb")
def patch_column_kb(body: list[ColumnKBRow]):
    _ensure_labeled_updates_table()
    _ensure_review_updated_at("column_knowledge_base")
    tbl = fq("column_knowledge_base")
    for row in body:
        ident = row.column_id or (f"{row.table_name}.{row.column_name}" if row.table_name and row.column_name else None)
        if not ident or not _SAFE_IDENT_RE.match(ident.replace(".", "x")):
            raise HTTPException(400, "Provide column_id or (table_name, column_name)")
        where = f"column_id = {_safe_sql_str(row.column_id)}" if row.column_id else f"table_name = {_safe_sql_str(row.table_name)} AND column_name = {_safe_sql_str(row.column_name)}"
        current = execute_sql(f"SELECT column_id, comment, classification FROM {tbl} WHERE {where} LIMIT 1")
        old = current[0] if current else {}
        entity_id = old.get("column_id") or ident
        updates = []
        if row.comment is not None:
            updates.append(f"comment = {_safe_sql_str(row.comment)}")
            if old.get("comment") != row.comment:
                _record_labeled_update("column_kb", entity_id, "comment", old.get("comment"), row.comment)
        if row.classification is not None:
            updates.append(f"classification = {_safe_sql_str(row.classification)}")
            if old.get("classification") != row.classification:
                _record_labeled_update("column_kb", entity_id, "classification", old.get("classification"), row.classification)
        if row.classification_type is not None:
            updates.append(f"classification_type = {_safe_sql_str(row.classification_type)}")
        if not updates:
            continue
        updates.append("updated_at = current_timestamp()")
        updates.append("review_updated_at = current_timestamp()")
        execute_sql(f"UPDATE {tbl} SET {', '.join(updates)} WHERE {where}")
    return {"updated": len(body)}


@app.patch("/api/metadata/schema-kb")
def patch_schema_kb(body: list[SchemaKBRow]):
    _ensure_labeled_updates_table()
    _ensure_review_updated_at("schema_knowledge_base")
    tbl = fq("schema_knowledge_base")
    for row in body:
        if not row.schema_id or not _SAFE_IDENT_RE.match(row.schema_id):
            raise HTTPException(400, "Invalid schema_id")
        current = execute_sql(
            f"SELECT schema_id, comment, domain FROM {tbl} WHERE schema_id = {_safe_sql_str(row.schema_id)} LIMIT 1"
        )
        old = current[0] if current else {}
        updates = []
        if row.comment is not None:
            updates.append(f"comment = {_safe_sql_str(row.comment)}")
            if old.get("comment") != row.comment:
                _record_labeled_update("schema_kb", row.schema_id, "comment", old.get("comment"), row.comment)
        if row.domain is not None:
            updates.append(f"domain = {_safe_sql_str(row.domain)}")
            if old.get("domain") != row.domain:
                _record_labeled_update("schema_kb", row.schema_id, "domain", old.get("domain"), row.domain)
        if not updates:
            continue
        updates.append("updated_at = current_timestamp()")
        updates.append("review_updated_at = current_timestamp()")
        execute_sql(
            f"UPDATE {tbl} SET {', '.join(updates)} WHERE schema_id = {_safe_sql_str(row.schema_id)}"
        )
    return {"updated": len(body)}


class ResetReviewBody(BaseModel):
    table_name: str | None = None
    column_id: str | None = None
    schema_id: str | None = None
    level: str = "table"


@app.post("/api/metadata/reset-review")
def reset_review(body: ResetReviewBody):
    """NULL out review_updated_at so the next KB rebuild picks up pipeline values."""
    if body.level == "table" and body.table_name:
        _ensure_review_updated_at("table_knowledge_base")
        tbl = fq("table_knowledge_base")
        execute_sql(f"UPDATE {tbl} SET review_updated_at = NULL WHERE table_name = {_safe_sql_str(body.table_name)}")
    elif body.level == "column" and body.column_id:
        _ensure_review_updated_at("column_knowledge_base")
        tbl = fq("column_knowledge_base")
        execute_sql(f"UPDATE {tbl} SET review_updated_at = NULL WHERE column_id = {_safe_sql_str(body.column_id)}")
    elif body.level == "schema" and body.schema_id:
        _ensure_review_updated_at("schema_knowledge_base")
        tbl = fq("schema_knowledge_base")
        execute_sql(f"UPDATE {tbl} SET review_updated_at = NULL WHERE schema_id = {_safe_sql_str(body.schema_id)}")
    else:
        raise HTTPException(400, "Provide table_name (level=table), column_id (level=column), or schema_id (level=schema)")
    invalidate_query_caches()
    return {"ok": True, "level": body.level}


# --- Generate / Apply DDL from KB ---
_DOMAIN_TAG = "domain"
_SUBDOMAIN_TAG = "subdomain"
_PI_CLASS_TAG = "data_classification"
_PI_SUBCLASS_TAG = "data_subclassification"


def _full_table_name(row: dict) -> str:
    t = (row.get("table_name") or "").strip()
    if not t:
        return ""
    parts = t.split(".")
    if len(parts) == 3:
        return ".".join(f"`{p}`" for p in parts)
    c = (row.get("catalog") or "").strip()
    s = (row.get("schema") or "").strip()
    return f"`{c}`.`{s}`.`{t}`" if c and s else t


def _escape_comment(t: Optional[str]) -> str:
    if t is None or t == "":
        return ""
    return str(t).replace('"', "'").replace("\\", "\\\\")


def _generate_table_ddl_rows(
    rows: list[dict], ddl_type: str = "all",
    domain_tag: str = _DOMAIN_TAG, subdomain_tag: str = _SUBDOMAIN_TAG,
) -> list[str]:
    stmts = []
    for r in rows:
        full = _full_table_name(r)
        if not full:
            continue
        if ddl_type in ("all", "comments"):
            comment = _escape_comment(r.get("comment"))
            if comment:
                stmts.append(f'COMMENT ON TABLE {full} IS "{comment}";')
        if ddl_type in ("all", "domain"):
            domain = (r.get("domain") or "").strip().replace("'", "''")
            subdomain = (r.get("subdomain") or "").strip().replace("'", "''")
            if domain:
                if subdomain:
                    stmts.append(f"ALTER TABLE {full} SET TAGS ('{domain_tag}' = '{domain}', '{subdomain_tag}' = '{subdomain}');")
                else:
                    stmts.append(f"ALTER TABLE {full} SET TAGS ('{domain_tag}' = '{domain}');")
    return stmts


def _generate_column_ddl_rows(
    rows: list[dict], ddl_type: str = "all",
    pi_class_tag: str = _PI_CLASS_TAG, pi_subclass_tag: str = _PI_SUBCLASS_TAG,
) -> list[str]:
    stmts = []
    for r in rows:
        full = _full_table_name(r)
        col = (r.get("column_name") or "").strip()
        if not full or not col:
            continue
        if ddl_type in ("all", "comments"):
            comment = _escape_comment(r.get("comment"))
            if comment:
                stmts.append(f'COMMENT ON COLUMN {full}.`{col}` IS "{comment}";')
        if ddl_type in ("all", "sensitivity"):
            classification = (r.get("classification") or "").strip().replace("'", "''")
            if classification and classification.lower() != "none":
                subclass = (r.get("classification_type") or "").strip().replace("'", "''")
                subclass = subclass if subclass and subclass.lower() != "none" else classification
                stmts.append(
                    f"ALTER TABLE {full} ALTER COLUMN `{col}` SET TAGS "
                    f"('{pi_class_tag}' = '{classification}', '{pi_subclass_tag}' = '{subclass}');"
                )
    return stmts


class GenerateDDLBody(BaseModel):
    scope: str  # "table" | "schema" | "column" | "geo"
    identifiers: Optional[list[str]] = None
    tag_key: Optional[str] = None  # legacy sensitivity tag override
    ddl_type: Optional[str] = None  # "comments" | "domain" | "sensitivity" | None (= all)
    domain_tag_key: Optional[str] = None
    subdomain_tag_key: Optional[str] = None
    sensitivity_tag_key: Optional[str] = None
    sensitivity_type_tag_key: Optional[str] = None
    # Preview only: also return each statement's current UC state (existing comment,
    # certified) so the UI can show what apply would skip without another request.
    include_uc_state: Optional[bool] = False
    # Save the generated SQL to the output volume (default, unchanged for API callers). The
    # bundle turns this off for its internal per-type calls and saves one combined script.
    save_to_volume: Optional[bool] = True


def _table_where(identifiers: list[str]) -> str:
    safe = [_safe_sql_str(x) for x in identifiers if _SAFE_IDENT_RE.match(x)]
    if not safe:
        raise HTTPException(400, "No valid table identifiers")
    return " OR ".join([f"table_name = {s}" for s in safe])


_TBL_LIMIT = 5000
_COL_LIMIT = 10000


@app.post("/api/metadata/generate-ddl")
def generate_ddl(body: GenerateDDLBody):
    scope = (body.scope or "table").lower()
    identifiers = body.identifiers or []
    ddl_type = (body.ddl_type or "all").lower()
    domain_tag = body.domain_tag_key or _DOMAIN_TAG
    subdomain_tag = body.subdomain_tag_key or _SUBDOMAIN_TAG
    pi_class = body.sensitivity_tag_key or body.tag_key or _PI_CLASS_TAG
    pi_subclass = body.sensitivity_type_tag_key or (_PI_SUBCLASS_TAG if pi_class == _PI_CLASS_TAG else pi_class)
    tbl_kb = fq("table_knowledge_base")
    col_kb = fq("column_knowledge_base")
    stmts: list[str] = []
    warnings: list[str] = []

    if scope in ("table", "schema"):
        if scope == "schema" and identifiers:
            safe = [_safe_sql_str(x) for x in identifiers if _SAFE_IDENT_RE.match(x)]
            where = " OR ".join([f"`schema` = {s}" for s in safe]) if safe else "1=0"
        elif identifiers:
            where = _table_where(identifiers)
        else:
            where = "1=1"
        if ddl_type in ("all", "comments", "domain"):
            tbl_rows = execute_sql(
                f"SELECT catalog, `schema`, table_name, comment, domain, subdomain FROM {tbl_kb} WHERE {where} LIMIT {_TBL_LIMIT}"
            )
            if len(tbl_rows) == _TBL_LIMIT:
                warnings.append(f"Table results truncated at {_TBL_LIMIT} rows")
            stmts += _generate_table_ddl_rows(tbl_rows, ddl_type, domain_tag, subdomain_tag)
        if ddl_type in ("all", "comments", "sensitivity"):
            col_where = where if scope == "schema" else (
                " OR ".join([f"table_name = {_safe_sql_str(x)}" for x in identifiers if _SAFE_IDENT_RE.match(x)])
                if identifiers else "1=1"
            )
            col_rows = execute_sql(
                f"SELECT catalog, `schema`, table_name, column_name, comment, classification, classification_type FROM {col_kb} WHERE {col_where} LIMIT {_COL_LIMIT}"
            )
            if len(col_rows) == _COL_LIMIT:
                warnings.append(f"Column results truncated at {_COL_LIMIT} rows")
            stmts += _generate_column_ddl_rows(col_rows, ddl_type, pi_class, pi_subclass)

    elif scope == "column":
        if identifiers:
            safe = [_safe_sql_str(x) for x in identifiers if _SAFE_IDENT_RE.match(x)]
            if not safe:
                raise HTTPException(400, "No valid identifiers")
            where = " OR ".join([f"table_name = {s} OR column_id = {s}" for s in safe])
        else:
            where = "1=1"
        col_rows = execute_sql(
            f"SELECT catalog, `schema`, table_name, column_name, comment, classification, classification_type FROM {col_kb} WHERE {where} LIMIT {_TBL_LIMIT}"
        )
        if len(col_rows) == _TBL_LIMIT:
            warnings.append(f"Column results truncated at {_TBL_LIMIT} rows")
        stmts = _generate_column_ddl_rows(col_rows, ddl_type, pi_class, pi_subclass)

    elif scope == "geo":
        stmts = _build_geo_tag_stmts(identifiers=identifiers or None, tag_key=body.tag_key or "geo_classification")
    else:
        raise HTTPException(400, "scope must be table, schema, column, or geo")

    diagnostic = None
    if not stmts and ddl_type == "sensitivity":
        try:
            diag_rows = execute_sql(
                f"SELECT COUNT(*) AS total, "
                f"COUNT(classification) AS with_class, "
                f"SUM(CASE WHEN classification IS NOT NULL AND LOWER(classification) != 'none' AND classification != '' THEN 1 ELSE 0 END) AS usable "
                f"FROM {col_kb} LIMIT 1"
            )
            if diag_rows:
                d = diag_rows[0]
                diagnostic = (
                    f"column_knowledge_base has {d.get('total', 0)} rows, "
                    f"{d.get('with_class', 0)} with classification set, "
                    f"{d.get('usable', 0)} usable (non-null, non-None). "
                    "If 0 usable, run the PI classification pipeline step first."
                )
        except Exception:
            pass

    sql = "\n".join(stmts) if stmts else (
        f"-- No DDL generated ({diagnostic})" if diagnostic else "-- No DDL generated"
    )

    vol_path = None
    if stmts and getattr(body, "save_to_volume", True) is not False:
        from datetime import datetime
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        current_date = datetime.now().strftime("%Y%m%d")
        volume_name = os.environ.get("VOLUME_NAME", "generated_metadata")
        ws = _get_effective_client()
        current_user = "app"
        try:
            current_user = ws.current_user.me().user_name.split("@")[0]
        except Exception:
            pass
        vol_path = f"/Volumes/{out_catalog()}/{out_schema()}/{volume_name}/{current_user}/{current_date}/generated_ddl_{ddl_type}_{ts}.sql"
        try:
            ws.files.upload(vol_path, io.BytesIO(sql.encode("utf-8")), overwrite=True)
            logger.info("DDL written to volume: %s", vol_path)
        except Exception as e:
            logger.warning("Failed to write DDL to volume: %s", e)
            vol_path = None

    result = {"sql": sql, "statements": stmts, "volume_path": vol_path, "warnings": warnings if warnings else None}
    if getattr(body, "include_uc_state", False) and stmts:
        from datetime import datetime, timezone
        infos, check_error = _stmt_uc_state(stmts)
        result["statement_info"] = infos
        result["uc_checked_at"] = datetime.now(timezone.utc).isoformat()
        result["uc_check_error"] = check_error
    return result


_GOVERNED_TAG_HINT = (
    "This may be a governed tag requiring policy updates. "
    "You can use a custom tag key (e.g. 'discovered_classification') to write a discovery tag instead, "
    "or update the governed tag policy in Unity Catalog > Tags to allow this value."
)


# Column comments are batched per table into COMMENT ON TABLE t COLUMN (c IS '...', ...)
# (Databricks SQL / DBR 16.4+). Chunked so one failing column only costs one chunk.
_COMMENT_BATCH_SIZE = 100
_COL_COMMENT_RE = re.compile(
    r"^\s*COMMENT\s+ON\s+COLUMN\s+((?:`[^`]*`\.){2}`[^`]*`)\.(`[^`]*`)\s+IS\s+(.+?)\s*;?\s*$",
    re.IGNORECASE | re.DOTALL,
)


def _parse_column_comment(stmt: str) -> Optional[tuple[str, str, str]]:
    """``COMMENT ON COLUMN `c`.`s`.`t`.`col` IS <literal>`` -> (table, column, literal), or None
    when the statement isn't in that exact form (it is then run on its own, as before)."""
    m = _COL_COMMENT_RE.match(stmt or "")
    return (m.group(1), m.group(2), m.group(3)) if m else None


def _execute_stmts_batched(
    stmts: list[str], batch: bool = True, timeout: int = 60,
    on_progress: Optional[Callable[[int], None]] = None,
) -> tuple[int, list[dict]]:
    """Execute DDL stmts with table-level column-ALTER batching. Returns (applied, errors).

    When *batch* is True, column-level ALTER TABLEs for the same table are merged
    into a single statement, and column comments for the same table are merged into
    COMMENT ON TABLE ... COLUMN (...) in chunks of _COMMENT_BATCH_SIZE. Either kind falls
    back to per-statement execution if the merged statement fails (e.g. an older runtime,
    a view the caller doesn't own, or one bad column), so per-statement errors are kept.
    ``on_progress(n)`` is called after every n statements have been attempted
    (applied or failed), so a background apply can report live progress.
    """
    applied = 0
    errors: list[dict] = []

    def _progress(n: int) -> None:
        if on_progress and n:
            try:
                on_progress(n)
            except Exception:
                logger.debug("apply progress callback failed", exc_info=True)

    def _run_one(sql: str) -> None:
        nonlocal applied
        clean = sql.rstrip(";").strip()
        if not clean or clean.startswith("--"):
            return
        try:
            execute_sql(clean, timeout=timeout)
            applied += 1
        except Exception as e:
            err_str = str(e)
            detail: dict = {"statement": clean[:200], "error": err_str}
            if "PERMISSION_DENIED" in err_str and "tag" in err_str.lower():
                detail["governed_tag"] = True
                detail["hint"] = _GOVERNED_TAG_HINT
            errors.append(detail)
        _progress(1)

    if not batch or len(stmts) <= 1:
        for s in stmts:
            _run_one(s)
        return applied, errors

    groups: dict[str, list[str]] = {}
    comment_groups: dict[str, list[tuple[str, str, str]]] = {}  # table -> [(stmt, column, literal)]
    table_level: list[str] = []
    for s in stmts:
        upper = s.strip().upper()
        parsed_comment = _parse_column_comment(s) if upper.startswith("COMMENT ON COLUMN") else None
        if parsed_comment:
            tbl, col, lit = parsed_comment
            comment_groups.setdefault(tbl, []).append((s, col, lit))
        elif upper.startswith("ALTER TABLE") and "ALTER COLUMN" in upper:
            parts = s.strip().split(None, 3)
            tbl = parts[2] if len(parts) > 2 else None
            if tbl:
                groups.setdefault(tbl, []).append(s)
            else:
                table_level.append(s)
        else:
            table_level.append(s)

    for s in table_level:
        _run_one(s)

    for tbl, items in comment_groups.items():
        cols = [c.lower() for _, c, _ in items]
        if len(set(cols)) != len(cols):
            # The same column twice can't go in one statement (NOT_SUPPORTED_CHANGE_SAME_COLUMN).
            for s, _, _ in items:
                _run_one(s)
            continue
        for i in range(0, len(items), _COMMENT_BATCH_SIZE):
            chunk = items[i:i + _COMMENT_BATCH_SIZE]
            if len(chunk) == 1:
                _run_one(chunk[0][0])
                continue
            batch_sql = f"COMMENT ON TABLE {tbl} COLUMN ({', '.join(f'{c} IS {lit}' for _, c, lit in chunk)})"
            try:
                execute_sql(batch_sql, timeout=120)
                applied += len(chunk)
                _progress(len(chunk))
            except Exception as e:
                logger.info("batched column comments failed for %s (%d columns), applying one by one: %s",
                            tbl, len(chunk), str(e)[:200])
                for s, _, _ in chunk:
                    _run_one(s)

    for tbl, tbl_stmts in groups.items():
        try:
            alter_clauses = []
            for s in tbl_stmts:
                idx = s.upper().find("ALTER COLUMN")
                if idx > 0:
                    alter_clauses.append(s[idx:].rstrip(";").strip())
            if alter_clauses:
                batch_sql = f"ALTER TABLE {tbl} {', '.join(alter_clauses)};"
                execute_sql(batch_sql, timeout=120)
                applied += len(tbl_stmts)
                _progress(len(tbl_stmts))
        except Exception:
            for s in tbl_stmts:
                _run_one(s)

    return applied, errors


def _parse_ddl_target(stmt: str) -> Optional[dict]:
    """Map a generated DDL statement to its target object + kind, best-effort.

    Returns {table, column, kind} where table is the plain dotted `cat.sch.tbl`
    (no backticks) and kind is one of table_comment/column_comment/table_tag/
    column_tag. Returns None when the statement can't be confidently parsed — the
    caller then applies it unconditionally (legacy behavior), so the gate only ever
    *adds* protection and never silently drops a statement it didn't understand.
    """
    s = stmt.strip().rstrip(";").strip()
    up = s.upper()
    segs = re.findall(r"`([^`]*)`", s)  # backticked identifier parts only
    tbl = ".".join(segs[:3]) if len(segs) >= 3 else None
    col = segs[3] if len(segs) >= 4 else None
    if up.startswith("COMMENT ON TABLE"):
        return {"table": tbl, "column": None, "kind": "table_comment"} if tbl else None
    if up.startswith("COMMENT ON COLUMN"):
        return {"table": tbl, "column": col, "kind": "column_comment"} if tbl and col else None
    if up.startswith("ALTER TABLE") and "ALTER COLUMN" in up and "SET TAGS" in up:
        return {"table": tbl, "column": col, "kind": "column_tag"} if tbl and col else None
    if up.startswith("ALTER TABLE") and "SET TAGS" in up:
        return {"table": tbl, "column": None, "kind": "table_tag"} if tbl else None
    return None


def _stmt_uc_state(stmts: list[str]) -> tuple[list[Optional[dict]], Optional[str]]:
    """Each statement's target object and its current UC state, in statement order.

    Returns (infos, error). Each info is {object, kind, has_existing_comment, certified},
    or None when the statement can't be parsed (it is then always applied). A certified
    table also protects its columns (see _filter_stmts_by_policy). If the UC read fails,
    error is set and the state fields are None: the caller must fail open.
    """
    parsed = [_parse_ddl_target(s) for s in stmts]
    tables = sorted({p["table"] for p in parsed if p and p.get("table")})
    current: dict = {}
    error: Optional[str] = None
    try:
        current = _read_uc_current(tables) if tables else {}
    except Exception as e:
        logger.warning("UC state read failed: %s", e)
        error = str(e)[:300]

    infos: list[Optional[dict]] = []
    for p in parsed:
        if not p or not p.get("table"):
            infos.append(None)
            continue
        col = p.get("column")
        info = {"object": p["table"] + (f".{col}" if col else ""), "kind": p["kind"],
                "has_existing_comment": None, "certified": None}
        if error is None:
            ent = current.get(p["table"]) or {}
            if col:
                cinfo = (ent.get("columns") or {}).get(col) or {}
                cur_comment = cinfo.get("comment")
                certified = bool(cinfo.get("certified")) or bool(ent.get("certified"))
            else:
                cur_comment, certified = ent.get("comment"), bool(ent.get("certified"))
            info["has_existing_comment"] = bool((cur_comment or "").strip())
            info["certified"] = certified
        infos.append(info)
    return infos, error


def _stmt_policy_outcome(info: Optional[dict], skip_existing: bool, block_certified: bool) -> str:
    """'apply', 'blocked' (certified) or 'skipped' (existing comment kept) for one statement.

    The UI mirrors this rule to mark the preview (MetadataReview.jsx, previewOutcome);
    keep the two in step. Unparsed statements and unknown state always apply (fail open).
    """
    if not info:
        return "apply"
    if block_certified and info.get("certified"):
        return "blocked"
    if (skip_existing and info.get("kind") in ("table_comment", "column_comment")
            and info.get("has_existing_comment")):
        return "skipped"
    return "apply"


def _filter_stmts_by_policy(
    stmts: list[str], conflict_mode: str, certified_policy: str,
) -> tuple[list[str], list[dict], list[dict]]:
    """Partition stmts into (to_apply, skipped, blocked) per the apply policies.

    - certified_policy='block' (default): block any statement whose target object is
      *positively* certified (per the live UC certification tag). Unknown/absent tag
      -> not certified -> allowed, so workspaces without the tag are unaffected.
    - conflict_mode='skip_existing': skip COMMENT statements whose target already has
      a non-empty comment in UC (preserve the human/existing comment, #229.4/#247).

    Always reads UC live, so apply acts on the current state even if the preview was
    generated earlier. Fails OPEN: if nothing to gate, or the UC read errors, every
    statement is applied (exactly the pre-C3 behavior).
    """
    skip_existing = (conflict_mode or "overwrite").lower() == "skip_existing"
    # block is a HARD deploy-level gate: when variables.yml sets certified_apply_policy=block,
    # certified assets are skipped regardless of the per-request param (the UI hides the opt-in).
    # Otherwise (warn/allow) the request param governs: the warn-mode "skip certified" checkbox
    # sends 'block' to skip, 'allow' to apply. A read error still fails OPEN (see below).
    skip_certified_request = (certified_policy or "").lower() == "block"
    block_certified = _DEPLOY_CERT_POLICY == "block" or skip_certified_request
    if not skip_existing and not block_certified:
        return list(stmts), [], []  # pure back-compat fast path — no UC read

    infos, error = _stmt_uc_state(stmts)
    if error is not None:
        logger.warning("apply policy pre-check skipped (UC read failed): %s", error)
        return list(stmts), [], []  # fail open

    to_apply: list[str] = []
    skipped: list[dict] = []
    blocked: list[dict] = []
    for s, info in zip(stmts, infos):
        outcome = _stmt_policy_outcome(info, skip_existing, block_certified)
        if outcome == "blocked":
            blocked.append({"object": info["object"], "kind": info["kind"], "reason": "certified"})
        elif outcome == "skipped":
            skipped.append({"object": info["object"], "kind": info["kind"], "reason": "existing_comment"})
        else:
            to_apply.append(s)
    return to_apply, skipped, blocked


_APPLY_LOG_MAX = 2000


def _build_apply_log(
    stmts: list[str], to_apply: list[str], errors: list[dict],
    skipped: list[dict], blocked: list[dict], sections: Optional[list[str]] = None,
) -> tuple[list[dict], int]:
    """One entry per generated statement: {statement, object, kind, outcome, error}.

    outcome is 'applied', 'error', 'skipped' (existing comment kept) or 'blocked'
    (certified). Returns (entries capped at _APPLY_LOG_MAX, number left out).
    """
    applied_set = set(to_apply)
    err_by_stmt = {e.get("statement"): e.get("error") for e in errors}
    kept = {(x["object"], x["kind"]): "skipped" for x in skipped}
    kept.update({(x["object"], x["kind"]): "blocked" for x in blocked})
    entries: list[dict] = []
    for idx, s in enumerate(stmts):
        clean = s.rstrip(";").strip()
        if not clean or clean.startswith("--"):
            continue
        target = _parse_ddl_target(s) or {}
        obj = (target.get("table") or "") + (f".{target['column']}" if target.get("column") else "")
        kind = target.get("kind")
        if s in applied_set:
            err = err_by_stmt.get(clean[:200])
            outcome = "error" if err is not None else "applied"
        else:
            outcome, err = kept.get((obj, kind), "skipped"), None
        entry = {"statement": clean, "object": obj or None, "kind": kind,
                 "outcome": outcome, "error": err}
        if sections is not None and idx < len(sections):
            entry["section"] = sections[idx]
        entries.append(entry)
    return entries[:_APPLY_LOG_MAX], max(len(entries) - _APPLY_LOG_MAX, 0)


def _prepare_apply(body: "GenerateDDLBody", conflict_mode: str, certified_policy: str):
    """Generate the statements and partition them against UC as it is *now*.
    Returns (stmts, warnings, to_apply, skipped, blocked)."""
    # Apply re-reads UC itself (_filter_stmts_by_policy), so skip the preview annotation.
    body.include_uc_state = False
    out = generate_ddl(body)
    stmts = out.get("statements") or []
    warnings = out.get("warnings") or []
    to_apply, skipped, blocked = _filter_stmts_by_policy(stmts, conflict_mode, certified_policy)
    return stmts, warnings, to_apply, skipped, blocked


def _count_executable(stmts: list[str]) -> int:
    """Statements the executor will actually run (blank lines and SQL comments are skipped)."""
    return sum(1 for s in stmts if s.rstrip(";").strip() and not s.strip().startswith("--"))


# Background applies for Export & Apply, polled by the UI for live progress. In memory
# (like _bundle_apply_tasks): an app restart loses in-flight status, not the writes.
_apply_ddl_tasks: TTLCache = TTLCache(maxsize=64, ttl=3600)


def _run_apply_task(task_id: str, stmts: list[str], to_apply: list[str], skipped: list[dict],
                    blocked: list[dict], warnings: list, batch: bool = True,
                    sections: Optional[list[str]] = None) -> None:
    """Background worker: run the statements, updating the task's progress as it goes."""
    task = _apply_ddl_tasks[task_id]

    def _advance(n: int) -> None:
        task["done"] = task.get("done", 0) + n

    try:
        applied, errors = _execute_stmts_batched(to_apply, batch=batch, on_progress=_advance)
        log, log_omitted = _build_apply_log(stmts, to_apply, errors, skipped, blocked, sections)
        task.update({
            "status": "done", "done": task.get("total", 0), "applied": applied,
            "errors": errors or None, "skipped": skipped or None, "blocked": blocked or None,
            "log": log, "log_omitted": log_omitted, "warnings": warnings or None,
        })
    except Exception as e:
        logger.exception("background apply %s failed", task_id)
        task.update({"status": "error", "error": _sanitize_sdk_error(e)})


@app.post("/api/metadata/apply-ddl/start")
def start_apply_ddl(
    body: GenerateDDLBody, batch: bool = True,
    conflict_mode: str = "overwrite", certified_policy: str = "block",
):
    """Start an Export & Apply run in the background and return straight away.

    Same policy as /api/metadata/apply-ddl (UC is re-read now, at apply time), but large
    applies no longer outlive the HTTP request: poll /api/metadata/apply-ddl/status/{id}.
    """
    from datetime import datetime, timezone
    stmts, warnings, to_apply, skipped, blocked = _prepare_apply(body, conflict_mode, certified_policy)
    task_id = str(_uuid.uuid4())[:12]
    _apply_ddl_tasks[task_id] = {
        "status": "running", "total": _count_executable(to_apply), "done": 0,
        "skipped_count": len(skipped), "blocked_count": len(blocked),
        "started_at": datetime.now(timezone.utc).isoformat(),
    }
    _spawn_with_obo(_run_apply_task, args=(task_id, stmts, to_apply, skipped, blocked, warnings, batch))
    return {"task_id": task_id, **_apply_ddl_tasks[task_id]}


@app.get("/api/metadata/apply-ddl/status/{task_id}")
def apply_ddl_status(task_id: str):
    """Progress of a background Export & Apply run (see start_apply_ddl)."""
    task = _apply_ddl_tasks.get(task_id)
    if not task:
        raise HTTPException(404, "Apply task not found (it may have expired or the app restarted)")
    return task


@app.post("/api/metadata/apply-ddl")
def apply_ddl(
    body: GenerateDDLBody, batch: bool = True,
    conflict_mode: str = "overwrite", certified_policy: str = "block",
):
    """Apply generated DDL, honoring conflict/certified policy.

    `conflict_mode` ('overwrite' | 'skip_existing') and `certified_policy`
    ('block' | 'allow') gate what actually runs (see _filter_stmts_by_policy).
    Defaults preserve behavior except that a *positively certified* object is now
    protected from overwrite by default (#221/#247); pass certified_policy=allow to
    override. Response adds `skipped`/`blocked` lists when the gate acts."""
    stmts, warnings, to_apply, skipped, blocked = _prepare_apply(body, conflict_mode, certified_policy)
    applied, errors = _execute_stmts_batched(to_apply, batch=batch)
    log, log_omitted = _build_apply_log(stmts, to_apply, errors, skipped, blocked)
    result: dict = {"applied": applied, "log": log, "log_omitted": log_omitted}
    if skipped:
        result["skipped"] = skipped
    if blocked:
        result["blocked"] = blocked
    if errors:
        result["message"] = "Some DDL statements failed"
        result["errors"] = errors
    if warnings:
        result["warnings"] = warnings
    return result


class PublishGovernedTagsBody(BaseModel):
    # Optional scope: comma-separated table names (bare or fully-qualified); blank = whole schema.
    table_names: Optional[str] = None


@app.post("/api/metadata/publish-governed-tags")
def publish_governed_tags(body: PublishGovernedTagsBody):
    """Publish the business domain as ONE native UC governed tag per table (value slash-encodes
    the subdomain), so tables join UC Domains / the semantic layer. Opt-in, capability-gated,
    graceful no-op (UCG-3/4). Reads persisted domain/subdomain; never touches the ungoverned
    domain/subdomain tags. Requires ENABLE_GOVERNED_TAGS + GOVERNED_DOMAIN_TAG_NAME on the app."""
    from types import SimpleNamespace
    from dbxmetagen import governed_tags
    cfg = SimpleNamespace(
        catalog_name=out_catalog(), schema_name=out_schema(),
        table_names=(body.table_names or ""),
        enable_governed_tags=_ENABLE_GOVERNED_TAGS,
        governed_domain_tag_name=_GOVERNED_DOMAIN_TAG,
        governed_domain_separator=_GOVERNED_DOMAIN_SEP,
        governed_tag_max_len=_GOVERNED_TAG_MAX_LEN,
    )
    summary = governed_tags.run_sync(execute_sql, lambda s: execute_sql(s), cfg)
    if summary.get("capability_missing"):
        summary["hint"] = governed_tags.GOVERNED_TAG_HINT
    return summary


# ---------------------------------------------------------------------------
# DDL Bundle builders (advanced metadata)
# ---------------------------------------------------------------------------


def _fetch_fk_rows(identifiers: Optional[list[str]] = None) -> list[dict]:
    """Fetch parsed FK prediction rows for the FK **constraint / tag** DDL builders.

    Excludes rows tagged relationship_kind='join_key': those are broad join keys
    (e.g. ERD-confirmed joins that are not referential FKs) and must not become
    ALTER TABLE ADD CONSTRAINT / fk_references tags. Legacy NULL rows still count
    as true FKs (backward compatible)."""
    fk_tbl = fq("fk_predictions")
    _ensure_fk_relationship_columns()
    # A true FK constraint requires is_fk=TRUE (matches the library's generate_ddl);
    # AI-rejected pairs (is_fk=FALSE) must never become ADD CONSTRAINT / fk_references
    # tags even at final_confidence>=0.5. Combined with the join-key exclusion below.
    where = f"src_table != dst_table AND is_fk = 'true' AND final_confidence >= 0.5 AND {_FK_NOT_JOIN_KEY_SQL}"
    if identifiers:
        safe = [_safe_sql_str(x) for x in identifiers if _SAFE_IDENT_RE.match(x)]
        if safe:
            tbl_cond = " OR ".join([f"src_table = {s}" for s in safe])
            where += f" AND ({tbl_cond})"
    try:
        rows = execute_sql(
            f"SELECT src_table, src_column, dst_table, dst_column FROM {fk_tbl} WHERE {where} ORDER BY final_confidence DESC LIMIT {_TBL_LIMIT}"
        )
    except Exception:
        return []
    parsed = []
    for r in rows:
        src_tbl = (r.get("src_table") or "").strip()
        src_col = (r.get("src_column") or "").strip().split(".")[-1]
        dst_tbl = (r.get("dst_table") or "").strip()
        dst_col = (r.get("dst_column") or "").strip().split(".")[-1]
        if src_tbl and src_col and dst_tbl and dst_col:
            parsed.append({"src_tbl": src_tbl, "src_col": src_col, "dst_tbl": dst_tbl, "dst_col": dst_col})
    return parsed


def _build_fk_tag_ddl(identifiers: Optional[list[str]] = None) -> list[str]:
    """Build FK-as-tags DDL from fk_predictions without executing."""
    return [
        f"ALTER TABLE {r['src_tbl']} ALTER COLUMN `{r['src_col']}` SET TAGS ('fk_references' = '{_esc_sql(r['dst_tbl'] + '.' + r['dst_col'])}');"
        for r in _fetch_fk_rows(identifiers)
    ]


def _build_fk_constraint_ddl(identifiers: Optional[list[str]] = None) -> list[str]:
    """Build FK constraint DDL from fk_predictions without executing."""
    import re as _re
    stmts = []
    for r in _fetch_fk_rows(identifiers):
        tbl_short = _re.sub(r'[^a-zA-Z0-9]', '_', r['src_tbl'].split('.')[-1])
        src_col_safe = _re.sub(r'[^a-zA-Z0-9]', '_', r['src_col'])
        dst_col_safe = _re.sub(r'[^a-zA-Z0-9]', '_', r['dst_col'])
        name = f"fk_{tbl_short}_{src_col_safe}_{dst_col_safe}"
        stmts.append(
            f"ALTER TABLE {r['src_tbl']} ADD CONSTRAINT IF NOT EXISTS {name} "
            f"FOREIGN KEY (`{r['src_col']}`) REFERENCES {r['dst_tbl']}(`{r['dst_col']}`);"
        )
    return stmts


def _build_data_quality_ddl(
    identifiers: Optional[list[str]] = None,
) -> list[str]:
    """Build data quality tag DDL from data_quality_scores."""
    dq_tbl = fq("data_quality_scores")
    where = "1=1"
    if identifiers:
        safe = [_safe_sql_str(x) for x in identifiers if _SAFE_IDENT_RE.match(x)]
        if safe:
            tbl_cond = " OR ".join([f"table_name = {s}" for s in safe])
            where = tbl_cond
    try:
        rows = execute_sql(
            f"SELECT table_name, overall_score FROM {dq_tbl} WHERE {where} LIMIT 500"
        )
    except Exception:
        return []
    stmts: list[str] = []
    for r in rows:
        tbl = (r.get("table_name") or "").strip()
        score = r.get("overall_score")
        if not tbl or score is None:
            continue
        if not _SAFE_IDENT_RE.match(tbl.replace(".", "x")):
            continue
        score_f = round(float(score), 1)
        grade = _dq_grade(score_f)
        stmts.append(
            f"ALTER TABLE {tbl} SET TAGS ('data_quality_score' = '{score_f}', 'data_quality_grade' = '{grade}');"
        )
    return stmts


def _build_metric_view_ddl(
    identifiers: Optional[list[str]] = None,
    target_catalog: Optional[str] = None,
    target_schema: Optional[str] = None,
) -> list[str]:
    """Build CREATE VIEW WITH METRICS DDL from metric_view_definitions."""
    try:
        _ensure_semantic_layer_tables()
    except Exception:
        return []
    try:
        rows = execute_sql(
            f"SELECT * FROM {fq('metric_view_definitions')} WHERE status = 'applied'"
        )
    except Exception:
        return []
    if not rows:
        return []
    default_cat = target_catalog or out_catalog()
    default_sch = target_schema or out_schema()
    stmts: list[str] = []
    for row in rows:
        defn = json.loads(row["json_definition"]) if isinstance(row["json_definition"], str) else row["json_definition"]
        mv_name = defn.get("name") or row.get("metric_view_name", "")
        if not mv_name:
            continue
        if identifiers:
            source = defn.get("source", "")
            if source and not any(i in source for i in identifiers):
                continue
        mv_cat = row.get("deployed_catalog") or default_cat
        mv_sch = row.get("deployed_schema") or default_sch
        fq_mv = f"`{mv_cat}`.`{mv_sch}`.`{mv_name}`"
        yaml_body = _definition_to_yaml(defn, include_materialization=True)
        stmts.append(f"CREATE OR REPLACE VIEW {fq_mv}\nWITH METRICS LANGUAGE YAML AS $$\n{yaml_body}$$;")
    return stmts


def _build_geo_tag_stmts(
    identifiers: Optional[list[str]] = None,
    tag_key: str = "geo_classification",
) -> list[str]:
    """Build geo classification tag DDL statements from geo_classifications table."""
    geo_tbl = fq("geo_classifications")
    _validate_filter(tag_key, "tag_key")
    if identifiers:
        safe = [_safe_sql_str(x) for x in identifiers if _SAFE_IDENT_RE.match(x)]
        where = " OR ".join([f"table_name = {s}" for s in safe]) if safe else "1=0"
    else:
        where = "1=1"
    try:
        rows = execute_sql(
            f"SELECT table_name, column_name, classification FROM {geo_tbl} WHERE ({where}) AND confidence >= 0.5 LIMIT {_COL_LIMIT}"
        )
    except Exception:
        return []
    stmts: list[str] = []
    for r in rows:
        tn = (r.get("table_name") or "").strip()
        cn = (r.get("column_name") or "").strip()
        cls = (r.get("classification") or "").strip()
        if tn and cn and cls:
            stmts.append(f"ALTER TABLE {tn} ALTER COLUMN `{cn}` SET TAGS ('{tag_key}' = '{cls}');")
    return stmts


# ---------------------------------------------------------------------------
# DDL Bundle endpoints
# ---------------------------------------------------------------------------


_BUNDLE_DDL_TYPES = [
    "comments", "domain", "sensitivity", "ontology",
    "fk",
]


class DDLBundleBody(BaseModel):
    types: list[str] = _BUNDLE_DDL_TYPES
    fk_mode: Optional[str] = "tags"
    identifiers: Optional[list[str]] = None
    target_catalog: Optional[str] = None
    target_schema: Optional[str] = None
    domain_tag_key: Optional[str] = None
    subdomain_tag_key: Optional[str] = None
    sensitivity_tag_key: Optional[str] = None
    geo_tag_key: Optional[str] = None
    sensitivity_type_tag_key: Optional[str] = None
    # Preview only: also return each statement's current UC state (see generate_ddl).
    include_uc_state: Optional[bool] = False


@app.post("/api/metadata/generate-ddl-bundle")
def generate_ddl_bundle(body: DDLBundleBody):
    """Generate a unified DDL bundle combining core + advanced metadata types.

    Each requested type produces a section of SQL statements. The combined script
    is written to a UC volume and returned as JSON with per-section detail.
    """
    requested = {t.lower() for t in body.types}
    ids = body.identifiers
    sections: dict[str, list[str]] = {}
    warnings: list[str] = []

    core_types = requested & {"comments", "domain", "sensitivity"}
    if core_types:
        for ct in sorted(core_types):
            core_body = GenerateDDLBody(
                scope="table",
                identifiers=ids,
                ddl_type=ct,
                domain_tag_key=body.domain_tag_key,
                subdomain_tag_key=body.subdomain_tag_key,
                sensitivity_tag_key=body.sensitivity_tag_key,
                sensitivity_type_tag_key=getattr(body, "sensitivity_type_tag_key", None),
                save_to_volume=False,  # the bundle saves one combined script below
            )
            core_out = generate_ddl(core_body)
            core_stmts = core_out.get("statements") or []
            if core_stmts:
                sections[ct] = core_stmts
            if core_out.get("warnings"):
                warnings.extend(core_out["warnings"])

    if "ontology" in requested:
        sections["ontology"] = _build_ontology_tag_ddl(identifiers=ids)

    # Unified FK toggle: dispatch based on fk_mode
    if "fk" in requested:
        fk_mode = (body.fk_mode or "tags").lower()
        if fk_mode == "constraints":
            fk_stmts = _build_fk_constraint_ddl(identifiers=ids)
            if fk_stmts:
                sections["fk_constraints"] = fk_stmts
        else:
            fk_stmts = _build_fk_tag_ddl(identifiers=ids)
            if fk_stmts:
                sections["fk_tags"] = fk_stmts

    # Backward compat for old clients sending fk_tags/fk_constraints directly
    if "fk_tags" in requested and "fk" not in requested:
        sections["fk_tags"] = _build_fk_tag_ddl(identifiers=ids)
    if "fk_constraints" in requested and "fk" not in requested:
        sections["fk_constraints"] = _build_fk_constraint_ddl(identifiers=ids)

    if "geo" in requested:
        sections["geo"] = _build_geo_tag_stmts(identifiers=ids, tag_key=body.geo_tag_key or "geo_classification")

    if "metric_views" in requested:
        sections["metric_views"] = _build_metric_view_ddl(
            identifiers=ids,
            target_catalog=body.target_catalog,
            target_schema=body.target_schema,
        )

    if body.target_catalog or body.target_schema:
        target_cat = body.target_catalog or out_catalog()
        target_sch = body.target_schema or out_schema()
        for key in sections:
            if key != "metric_views":
                sections[key] = _rewrite_ddl_catalog_schema(sections[key], out_catalog(), out_schema(), target_cat, target_sch)

    parts = []
    total_count = 0
    for section_name, section_stmts in sections.items():
        if section_stmts:
            parts.append(f"-- =============================================================")
            parts.append(f"-- {section_name.upper().replace('_', ' ')} ({len(section_stmts)} statements)")
            parts.append(f"-- =============================================================\n")
            parts.extend(section_stmts)
            parts.append("")
            total_count += len(section_stmts)

    sql = "\n".join(parts) if parts else "-- No DDL generated"

    vol_path = None
    if total_count > 0:
        from datetime import datetime
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        current_date = datetime.now().strftime("%Y%m%d")
        volume_name = os.environ.get("VOLUME_NAME", "generated_metadata")
        ws = _get_effective_client()
        current_user = "app"
        try:
            current_user = ws.current_user.me().user_name.split("@")[0]
        except Exception:
            pass
        type_slug = "_".join(sorted(requested))[:60]
        vol_path = f"/Volumes/{out_catalog()}/{out_schema()}/{volume_name}/{current_user}/{current_date}/ddl_bundle_{type_slug}_{ts}.sql"
        try:
            ws.files.upload(vol_path, io.BytesIO(sql.encode("utf-8")), overwrite=True)
            logger.info("DDL bundle written to volume: %s", vol_path)
        except Exception as e:
            logger.warning("Failed to write DDL bundle to volume: %s", e)
            vol_path = None

    flat_stmts, flat_sections = _flatten_sections(sections)
    result = {
        "sql": sql,
        "sections": {k: v for k, v in sections.items() if v},
        "counts": {k: len(v) for k, v in sections.items()},
        "total_statements": total_count,
        "volume_path": vol_path,
        "warnings": warnings if warnings else None,
        # Additive: the same statements in order, each with its section (type).
        "statements": flat_stmts,
        "statement_sections": flat_sections,
    }
    if getattr(body, "include_uc_state", False) and flat_stmts:
        from datetime import datetime, timezone
        infos, check_error = _stmt_uc_state(flat_stmts)
        result["statement_info"] = infos
        result["uc_checked_at"] = datetime.now(timezone.utc).isoformat()
        result["uc_check_error"] = check_error
    return result


def _flatten_sections(sections: dict[str, list[str]]) -> tuple[list[str], list[str]]:
    """Bundle sections -> (statements in order, the section name of each)."""
    stmts: list[str] = []
    labels: list[str] = []
    for name, sec_stmts in sections.items():
        for st in sec_stmts or []:
            stmts.append(st)
            labels.append(name)
    return stmts, labels


@app.post("/api/metadata/apply-ddl-multi/start")
def start_apply_ddl_multi(
    body: DDLBundleBody, batch: bool = True,
    conflict_mode: str = "overwrite", certified_policy: str = "block",
):
    """Start applying several metadata types (comments, domain, sensitivity, ontology, FK)
    in the background, with the same policy as Export & Apply: UC is re-read now, "keep
    existing" protects comments, certified assets are skipped per policy. Poll
    /api/metadata/apply-ddl/status/{id}; log entries carry their section.

    The older /api/metadata/apply-ddl-bundle endpoints are unchanged.
    """
    from datetime import datetime, timezone
    body.include_uc_state = False
    out = generate_ddl_bundle(body)
    stmts, labels = out.get("statements") or [], out.get("statement_sections") or []
    to_apply, skipped, blocked = _filter_stmts_by_policy(stmts, conflict_mode, certified_policy)
    task_id = str(_uuid.uuid4())[:12]
    _apply_ddl_tasks[task_id] = {
        "status": "running", "total": _count_executable(to_apply), "done": 0,
        "skipped_count": len(skipped), "blocked_count": len(blocked),
        "started_at": datetime.now(timezone.utc).isoformat(),
    }
    _spawn_with_obo(_run_apply_task, args=(task_id, stmts, to_apply, skipped, blocked,
                                           out.get("warnings") or [], batch),
                    kwargs={"sections": labels})
    return {"task_id": task_id, **_apply_ddl_tasks[task_id]}


_bundle_apply_tasks: TTLCache = TTLCache(maxsize=64, ttl=3600)


def _run_bundle_apply(task_id: str, sections: dict[str, list[str]], volume_path: str = None):
    """Background worker for applying DDL bundle sections."""
    task = _bundle_apply_tasks[task_id]
    results: dict[str, dict] = {}
    total_applied = 0
    total_errors = 0
    try:
        total_blocked = 0
        for section_name, stmts in sections.items():
            task["current_section"] = section_name
            task["total_applied"] = total_applied
            # Route through the shared policy gate so a HARD deploy block (certified_apply_policy
            # =block) also protects certified assets in the advanced bundle. Under warn/allow the
            # gate is a no-op here (passing 'allow'); only the deploy-level block skips certified.
            gated, _skipped, blocked = _filter_stmts_by_policy(stmts, "overwrite", "allow")
            sec_applied, sec_errors = _execute_stmts_batched(gated, batch=True)
            results[section_name] = {
                "applied": sec_applied, "errors": len(sec_errors), "blocked_certified": len(blocked),
            }
            total_applied += sec_applied
            total_errors += len(sec_errors)
            total_blocked += len(blocked)
        task.update({
            "status": "done", "results": results, "total_applied": total_applied,
            "total_errors": total_errors, "total_blocked_certified": total_blocked,
            "volume_path": volume_path, "current_section": None,
        })
    except Exception as e:
        task.update({"status": "error", "error": str(e)})


@app.post("/api/metadata/apply-ddl-bundle")
def apply_ddl_bundle(body: DDLBundleBody):
    """Generate and apply a unified DDL bundle asynchronously."""
    out = generate_ddl_bundle(body)
    sections = out.get("sections") or {}
    if not sections:
        return {"task_id": None, "applied": 0, "errors": 0, "results": {}}
    task_id = str(_uuid.uuid4())[:12]
    _bundle_apply_tasks[task_id] = {
        "status": "running", "current_section": None,
        "total_applied": 0, "total_errors": 0,
    }
    _spawn_with_obo(_run_bundle_apply, args=(task_id, sections, out.get("volume_path")))
    return {"task_id": task_id}


class ApplyBundleSqlBody(BaseModel):
    sections: dict[str, list[str]]


@app.post("/api/metadata/apply-ddl-bundle-sql")
def apply_ddl_bundle_sql(body: ApplyBundleSqlBody):
    """Apply pre-generated DDL sections asynchronously (skips regeneration)."""
    if not body.sections:
        return {"task_id": None, "applied": 0, "errors": 0}
    task_id = str(_uuid.uuid4())[:12]
    _bundle_apply_tasks[task_id] = {
        "status": "running", "current_section": None,
        "total_applied": 0, "total_errors": 0,
    }
    _spawn_with_obo(_run_bundle_apply, args=(task_id, body.sections))
    return {"task_id": task_id}


@app.get("/api/metadata/apply-ddl-bundle/status/{task_id}")
def apply_ddl_bundle_status(task_id: str):
    """Poll apply-ddl-bundle progress."""
    task = _bundle_apply_tasks.get(task_id)
    if not task:
        raise HTTPException(404, "Task not found")
    return task


# ---------------------------------------------------------------------------
# Review Editor combined endpoint
# ---------------------------------------------------------------------------

_REVIEW_PAGE_MAX = 500


class ReviewCombinedRequest(BaseModel):
    tables: Optional[list[str]] = None
    schemas: Optional[list[str]] = None
    offset: int = 0
    limit: int = 200


@app.post("/api/metadata/review-combined")
def review_combined(body: ReviewCombinedRequest):
    """Fetch combined table + column KB data, with ontology and FK info per table.

    Paginated: `offset`/`limit` (limit hard-capped at _REVIEW_PAGE_MAX) page over
    the tables in scope; the response echoes offset/limit and a `has_more` flag.
    """
    tbl_kb = fq("table_knowledge_base")
    col_kb = fq("column_knowledge_base")
    ent_tbl = fq("ontology_entities")
    fk_tbl = fq("fk_predictions")
    offset = max(0, int(body.offset or 0))
    limit = max(1, min(int(body.limit or 200), _REVIEW_PAGE_MAX))

    where_parts = []
    if body.tables:
        safe = [_safe_sql_str(t) for t in body.tables if _SAFE_IDENT_RE.match(t)]
        if safe:
            where_parts.append("(" + " OR ".join(f"table_name = {s}" for s in safe) + ")")
    if body.schemas:
        for s in body.schemas:
            parts = s.split(".")
            if len(parts) == 2 and all(_SAFE_IDENT_RE.match(p) for p in parts):
                where_parts.append(f"(catalog = '{parts[0]}' AND `schema` = '{parts[1]}')")
    if not where_parts:
        raise HTTPException(400, "Provide at least one table or schema")
    where = " OR ".join(where_parts)

    try:
        return _review_combined_impl(tbl_kb, col_kb, ent_tbl, fk_tbl, where, offset, limit)
    except HTTPException:
        raise
    except Exception as e:
        logger.error("review_combined failed: %s", e)
        raise HTTPException(500, detail=str(e))


def _review_combined_impl(tbl_kb, col_kb, ent_tbl, fk_tbl, where, offset=0, limit=200):
    _has_review_status = False
    try:
        cols = execute_sql(f"DESCRIBE TABLE {tbl_kb}", timeout=15)
        _has_review_status = any(r.get("col_name") == "review_status" for r in cols)
    except Exception as e:
        logger.debug("review_combined DESCRIBE TABLE: %s", e)
    if not _has_review_status:
        try:
            execute_sql(f"ALTER TABLE {tbl_kb} ADD COLUMN review_status STRING", timeout=15)
            _has_review_status = True
        except Exception as e:
            logger.debug("review_combined ADD COLUMN review_status: %s", e)
    rs_expr = "COALESCE(review_status, 'unreviewed') AS review_status" if _has_review_status else "'unreviewed' AS review_status"
    try:
        count_rows = execute_sql(f"SELECT COUNT(*) AS cnt FROM {tbl_kb} WHERE {where}", timeout=10)
        total_count = int(count_rows[0]["cnt"]) if count_rows else 0
    except Exception:
        total_count = None
    tbl_rows = execute_sql(f"""
        SELECT table_name, catalog, `schema`, table_short_name, comment,
               domain, subdomain, has_pii, has_phi,
               {rs_expr}
        FROM {tbl_kb} WHERE {where} ORDER BY table_name LIMIT {limit} OFFSET {offset}
    """)
    if not tbl_rows:
        return {"tables": [], "total_count": total_count or 0, "truncated": False,
                "offset": offset, "limit": limit, "has_more": False}

    tbl_names = [r["table_name"] for r in tbl_rows]
    safe_names = [_safe_sql_str(n) for n in tbl_names]
    in_clause = ", ".join(safe_names)

    col_rows = execute_sql(f"""
        SELECT column_id, table_name, column_name, data_type, comment,
               classification, classification_type, confidence
        FROM {col_kb} WHERE table_name IN ({in_clause})
    """)

    onto_rows, fk_rows, col_prop_rows = [], [], []
    _onto_where = f"SIZE(source_tables) > 0 AND EXISTS(source_tables, t -> t IN ({in_clause}))"
    try:
        onto_rows = execute_sql(f"""
            SELECT entity_id, entity_type, entity_name, confidence,
                   source_columns, validation_notes, validated,
                   COALESCE(entity_role, 'primary') AS entity_role,
                   discovery_confidence, entity_uri, source_ontology,
                   EXPLODE(source_tables) as table_name
            FROM {ent_tbl}
            WHERE {_onto_where}
        """)
    except Exception as e:
        logger.warning("Enriched ontology query failed (%s), falling back to simple query", e)
        try:
            onto_rows = execute_sql(f"""
                SELECT entity_type, entity_name, confidence,
                       NULL AS entity_id, NULL AS source_columns,
                       NULL AS validation_notes, false AS validated,
                       'primary' AS entity_role, NULL AS discovery_confidence,
                       NULL AS entity_uri, NULL AS source_ontology,
                       EXPLODE(source_tables) as table_name
                FROM {ent_tbl}
                WHERE {_onto_where}
            """)
        except Exception as e:
            logger.debug("Ontology fallback query also failed: %s", e)

    # Fetch column properties
    cp_tbl = fq("ontology_column_properties")
    try:
        col_prop_rows = execute_sql(f"""
            SELECT property_id, table_name, column_name, property_name,
                   property_role, owning_entity_id, owning_entity_type,
                   linked_entity_type, confidence
            FROM {cp_tbl}
            WHERE table_name IN ({in_clause})
        """)
    except Exception as e:
        logger.debug("Column properties query failed: %s", e)
    try:
        fk_rows = execute_sql(f"""
            SELECT src_column, src_table, dst_column, dst_table, final_confidence,
                   ai_reasoning, ai_confidence, col_similarity, rule_score,
                   ri_score, join_rate, join_matched, pk_uniqueness,
                   is_fk, review_updated_at
            FROM {fk_tbl}
            WHERE (src_table IN ({in_clause}) OR dst_table IN ({in_clause}))
              AND src_table != dst_table
        """)
    except Exception as e:
        logger.warning("Enriched FK query failed (%s), falling back to simple query", e)
        try:
            fk_rows = execute_sql(f"""
                SELECT src_column, src_table, dst_column, dst_table, final_confidence
                FROM {fk_tbl}
                WHERE (src_table IN ({in_clause}) OR dst_table IN ({in_clause}))
                  AND src_table != dst_table
            """)
        except Exception as e:
            logger.debug("FK fallback query also failed: %s", e)

    cols_by_table = {}
    for c in col_rows:
        cols_by_table.setdefault(c["table_name"], []).append(c)
    onto_by_table = {}
    for o in onto_rows:
        raw_cols = o.get("source_columns")
        if isinstance(raw_cols, str):
            try:
                raw_cols = json.loads(raw_cols)
            except Exception:
                raw_cols = None
        onto_by_table.setdefault(o["table_name"], []).append({
            "entity_id": o.get("entity_id"),
            "entity_type": o["entity_type"],
            "entity_name": o["entity_name"],
            "confidence": o["confidence"],
            "entity_role": o.get("entity_role", "primary"),
            "discovery_confidence": o.get("discovery_confidence"),
            "source_columns": raw_cols if isinstance(raw_cols, list) else None,
            "validation_notes": o.get("validation_notes"),
            "validated": o.get("validated"),
            "entity_uri": o.get("entity_uri"),
            "source_ontology": o.get("source_ontology"),
        })
    for tbl_name, ents in onto_by_table.items():
        seen = {}
        for e in ents:
            key = (e["entity_type"], tuple(e["source_columns"] or []))
            if key not in seen or float(e["confidence"] or 0) > float(seen[key]["confidence"] or 0):
                seen[key] = e
        onto_by_table[tbl_name] = list(seen.values())

    # Build column properties lookup
    col_props_by_table: dict = {}
    for cp in col_prop_rows:
        col_props_by_table.setdefault(cp["table_name"], []).append(cp)

    fk_by_table = {}
    for f in fk_rows:
        for tn in set([f.get("src_table"), f.get("dst_table")]):
            if tn in tbl_names:
                fk_by_table.setdefault(tn, []).append(f)

    def _to_bool(v):
        if isinstance(v, bool):
            return v
        if v is None:
            return False
        return str(v).lower() in ("true", "1")

    result = []
    for t in tbl_rows:
        tn = t["table_name"]
        ents = onto_by_table.get(tn, [])
        primary_ents = [e for e in ents if e.get("entity_role") == "primary"]
        if primary_ents:
            primary_entity = primary_ents[0]
        elif ents:
            primary_entity = max(ents, key=lambda e: float(e.get("confidence") or 0))
        else:
            primary_entity = None
        result.append({
            **t,
            "has_pii": _to_bool(t.get("has_pii")),
            "has_phi": _to_bool(t.get("has_phi")),
            "review_status": t.get("review_status", "unreviewed"),
            "columns": cols_by_table.get(tn, []),
            "primary_entity": primary_entity,
            "ontology_entities": ents,
            "column_properties": col_props_by_table.get(tn, []),
            "fk_predictions": fk_by_table.get(tn, []),
        })
    resolved_total = total_count if total_count is not None else (offset + len(result))
    has_more = (offset + len(result)) < resolved_total
    return {
        "tables": result,
        "total_count": resolved_total,
        "offset": offset,
        "limit": limit,
        "has_more": has_more,
        # Back-compat: `truncated` historically meant "more than one page exists".
        "truncated": has_more,
    }


class ExportVolumeRequest(BaseModel):
    tables: list[str]
    format: str = "tsv"
    include_columns: bool = True
    metadata_type: Optional[str] = None


@app.post("/api/metadata/export-volume")
def export_to_volume(body: ExportVolumeRequest):
    """Export metadata for selected tables to a volume as TSV or Excel."""
    import io, csv
    from datetime import datetime

    combined = review_combined(ReviewCombinedRequest(tables=body.tables))
    rows = []
    for t in combined.get("tables", []):
        rows.append({
            "level": "table", "table_name": t["table_name"], "column_name": "",
            "data_type": "", "comment": t.get("comment", ""),
            "domain": t.get("domain", ""), "subdomain": t.get("subdomain", ""),
            "has_pii": str(t.get("has_pii", "")), "has_phi": str(t.get("has_phi", "")),
            "classification": "", "classification_type": "",
        })
        if body.include_columns:
            for c in t.get("columns", []):
                rows.append({
                    "level": "column", "table_name": t["table_name"],
                    "column_name": c.get("column_name", ""), "data_type": c.get("data_type", ""),
                    "comment": c.get("comment", ""), "domain": "", "subdomain": "",
                    "has_pii": "", "has_phi": "",
                    "classification": c.get("classification", ""),
                    "classification_type": c.get("classification_type", ""),
                })
    if not rows:
        raise HTTPException(400, "No data to export")

    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    current_date = datetime.now().strftime("%Y%m%d")
    volume_name = os.environ.get("VOLUME_NAME", "generated_metadata")
    ws = _get_effective_client()
    current_user = "app"
    try:
        current_user = ws.current_user.me().user_name.split("@")[0]
    except Exception:
        pass

    if body.format == "excel":
        import openpyxl
        wb = openpyxl.Workbook()
        ws_sheet = wb.active
        ws_sheet.title = "Metadata"
        headers = list(rows[0].keys())
        ws_sheet.append(headers)
        for r in rows:
            ws_sheet.append([r.get(h, "") for h in headers])
        buf = io.BytesIO()
        wb.save(buf)
        content = buf.getvalue()
        ext = "xlsx"
    else:
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=list(rows[0].keys()), delimiter="\t")
        writer.writeheader()
        writer.writerows(rows)
        content = buf.getvalue().encode("utf-8")
        ext = "tsv"

    type_suffix = f"_{body.metadata_type}" if body.metadata_type else ""
    vol_path = f"/Volumes/{out_catalog()}/{out_schema()}/{volume_name}/{current_user}/{current_date}/review_export{type_suffix}_{ts}.{ext}"
    try:
        ws.files.upload(vol_path, io.BytesIO(content) if isinstance(content, bytes) else io.BytesIO(content), overwrite=True)
    except Exception as e:
        raise HTTPException(500, detail=f"Failed to write to volume: {e}")
    return {"path": vol_path, "rows": len(rows), "format": ext}


# ---------------------------------------------------------------------------
# Import reviewed metadata
# ---------------------------------------------------------------------------


@app.get("/api/metadata/volume-files")
def list_volume_files():
    """List importable TSV/Excel files in the volume for the current user."""
    volume_name = os.environ.get("VOLUME_NAME", "generated_metadata")
    base = f"/Volumes/{out_catalog()}/{out_schema()}/{volume_name}"
    ws = _get_effective_client()
    results = []

    def _walk(path: str, depth: int = 0):
        if depth > 4:
            return
        try:
            entries = list(ws.files.list_directory_contents(path))
        except Exception:
            return
        for entry in entries:
            ep = entry.path if hasattr(entry, "path") else str(entry)
            name = ep.rsplit("/", 1)[-1] if "/" in ep else ep
            if entry.is_directory if hasattr(entry, "is_directory") else False:
                _walk(ep, depth + 1)
            elif name.endswith((".tsv", ".xlsx", ".xls")):
                results.append({
                    "path": ep,
                    "name": name,
                    "size": getattr(entry, "file_size", None),
                    "last_modified": str(getattr(entry, "last_modified", "")),
                })

    _walk(base)
    return results


def _parse_review_file(content: bytes, filename: str) -> list[dict]:
    """Parse a TSV or Excel review file into a list of row dicts."""
    import csv as _csv
    if filename.endswith((".xlsx", ".xls")):
        import openpyxl
        wb = openpyxl.load_workbook(io.BytesIO(content), read_only=True)
        ws_sheet = wb.active
        rows_iter = ws_sheet.iter_rows(values_only=True)
        headers = [str(h or "").strip() for h in next(rows_iter)]
        return [dict(zip(headers, [str(v) if v is not None else "" for v in row])) for row in rows_iter]
    else:
        text = content.decode("utf-8")
        reader = _csv.DictReader(io.StringIO(text), delimiter="\t")
        return [row for row in reader]


def _import_rows_to_kb(rows: list[dict]) -> dict:
    """Split parsed rows by level and upsert into table/column KB tables."""
    tbl_kb = fq("table_knowledge_base")
    col_kb = fq("column_knowledge_base")
    _ensure_labeled_updates_table()
    _ensure_review_updated_at("table_knowledge_base")
    _ensure_review_updated_at("column_knowledge_base")

    tables_updated = 0
    columns_updated = 0
    skipped = 0
    errors = []

    for row in rows:
        level = (row.get("level") or "").strip().lower()
        table_name = (row.get("table_name") or "").strip()
        if not table_name:
            skipped += 1
            continue

        try:
            if level == "table":
                updates = []
                for field, col in [("comment", "comment"), ("domain", "domain"), ("subdomain", "subdomain")]:
                    val = row.get(field)
                    if val is not None and val != "":
                        updates.append(f"{col} = {_safe_sql_str(val)}")
                for bool_field in ("has_pii", "has_phi"):
                    val = (row.get(bool_field) or "").strip().lower()
                    if val in ("true", "false"):
                        updates.append(f"{bool_field} = {val}")
                if updates:
                    updates.append("updated_at = current_timestamp()")
                    updates.append("review_updated_at = current_timestamp()")
                    execute_sql(f"UPDATE {tbl_kb} SET {', '.join(updates)} WHERE table_name = {_safe_sql_str(table_name)}")
                    tables_updated += 1
                else:
                    skipped += 1

            elif level == "column":
                col_name = (row.get("column_name") or "").strip()
                if not col_name:
                    skipped += 1
                    continue
                updates = []
                for field, col in [("comment", "comment"), ("classification", "classification"), ("classification_type", "classification_type")]:
                    val = row.get(field)
                    if val is not None and val != "":
                        updates.append(f"{col} = {_safe_sql_str(val)}")
                if updates:
                    updates.append("updated_at = current_timestamp()")
                    updates.append("review_updated_at = current_timestamp()")
                    where = f"table_name = {_safe_sql_str(table_name)} AND column_name = {_safe_sql_str(col_name)}"
                    execute_sql(f"UPDATE {col_kb} SET {', '.join(updates)} WHERE {where}")
                    columns_updated += 1
                else:
                    skipped += 1
            else:
                skipped += 1
        except Exception as e:
            errors.append(f"{table_name}: {e}")

    return {"tables_updated": tables_updated, "columns_updated": columns_updated, "skipped": skipped, "errors": errors}


class ImportReviewedRequest(BaseModel):
    volume_path: str


@app.post("/api/metadata/import-reviewed")
def import_reviewed_from_volume(body: ImportReviewedRequest):
    """Import a reviewed TSV/Excel from a volume path into KB tables."""
    ws = _get_effective_client()
    vp = body.volume_path.strip()
    if not vp:
        raise HTTPException(400, "volume_path is required")
    try:
        resp = ws.files.download(vp)
        content = resp.contents.read()
    except Exception as e:
        raise HTTPException(404, detail=f"Cannot read volume file: {e}")
    filename = vp.rsplit("/", 1)[-1]
    rows = _parse_review_file(content, filename)
    if not rows:
        raise HTTPException(400, "File is empty or has no parseable rows")
    result = _import_rows_to_kb(rows)
    result["source"] = vp
    result["total_rows"] = len(rows)
    return result


@app.post("/api/metadata/import-reviewed-upload")
async def import_reviewed_upload(file: UploadFile = File(...)):
    """Import a reviewed TSV/Excel via file upload into KB tables.

    Optionally saves the uploaded file to the volume before parsing.
    """
    content = await file.read()
    filename = file.filename or "upload.tsv"
    if not filename.endswith((".tsv", ".xlsx", ".xls")):
        raise HTTPException(400, "File must be .tsv, .xlsx, or .xls")

    volume_name = os.environ.get("VOLUME_NAME", "generated_metadata")
    ws = _get_effective_client()
    current_user = "app"
    try:
        current_user = ws.current_user.me().user_name.split("@")[0]
    except Exception:
        pass
    from datetime import datetime
    current_date = datetime.now().strftime("%Y%m%d")
    vol_path = f"/Volumes/{out_catalog()}/{out_schema()}/{volume_name}/{current_user}/reviewed_outputs/{current_date}/{filename}"
    try:
        ws.files.upload(vol_path, io.BytesIO(content), overwrite=True)
    except Exception as e:
        logger.warning("Could not save uploaded file to volume: %s", e)
        vol_path = None

    rows = _parse_review_file(content, filename)
    if not rows:
        raise HTTPException(400, "File is empty or has no parseable rows")
    result = _import_rows_to_kb(rows)
    result["total_rows"] = len(rows)
    if vol_path:
        result["saved_to"] = vol_path
    return result


# ---------------------------------------------------------------------------
# Ontology endpoints
# ---------------------------------------------------------------------------


@app.get("/api/ontology/discovery-diff")
def get_discovery_diff(
    catalog: Optional[str] = Query(None, description="Catalog name (default: env CATALOG_NAME)"),
    schema: Optional[str] = Query(None, description="Schema name (default: env SCHEMA_NAME)"),
):
    """Return the latest discovery diff report for the given catalog/schema."""
    cat = catalog or out_catalog()
    sch = schema or out_schema()
    if not cat or not sch:
        raise HTTPException(400, "catalog and schema required (or set CATALOG_NAME, SCHEMA_NAME)")
    if not _SAFE_IDENT_RE.match(cat) or not _SAFE_IDENT_RE.match(sch):
        raise HTTPException(400, "Invalid catalog or schema")
    tbl = f"`{cat}`.`{sch}`.`discovery_diff_report`"
    try:
        rows = execute_sql(
            f"SELECT diff_json, bundle_version, previous_version, timestamp "
            f"FROM {tbl} ORDER BY created_at DESC LIMIT 1",
            timeout=15,
        )
    except Exception as e:
        if _NOT_FOUND_RE.search(str(e)):
            raise HTTPException(404, f"discovery_diff_report not found: {e}")
        raise HTTPException(500, str(e))
    if not rows:
        return {
            "bundle_version": None,
            "previous_version": None,
            "timestamp": None,
            "entity_changes": {"added": [], "removed": [], "changed": []},
            "column_changes": {"role_changed": [], "new_columns": [], "removed_columns": []},
            "relationship_changes": {"added": [], "removed": []},
        }
    r = rows[0]
    diff_json = r.get("diff_json")
    if diff_json:
        try:
            return json.loads(diff_json)
        except Exception:
            pass
    return {
        "bundle_version": r.get("bundle_version"),
        "previous_version": r.get("previous_version"),
        "timestamp": r.get("timestamp"),
        "entity_changes": {"added": [], "removed": [], "changed": []},
        "column_changes": {"role_changed": [], "new_columns": [], "removed_columns": []},
        "relationship_changes": {"added": [], "removed": []},
    }


@app.get("/api/ontology/entities")
def get_ontology_entities(limit: int = 200):
    q = f"SELECT * FROM {fq('ontology_entities')} ORDER BY confidence DESC LIMIT {min(int(limit), 2000)}"
    try:
        return execute_sql(q)
    except Exception:
        # Missing table (e.g. an output schema that runs with ontology_bundle='none').
        return []


@app.get("/api/ontology/relationships")
def get_ontology_relationships(limit: int = 500):
    q = f"""
        SELECT relationship_id, src_entity_type, relationship_name,
               dst_entity_type, cardinality, evidence_column,
               evidence_table, source, confidence
        FROM {fq('ontology_relationships')}
        ORDER BY confidence DESC
        LIMIT {min(limit, 2000)}
    """
    try:
        return execute_sql(q)
    except Exception:
        return []


@app.get("/api/ontology/graph-edges")
def get_ontology_graph_edges(edge_type: str = "", limit: int = 500):
    """Return edges from the knowledge graph (graph_edges table), optionally filtered by type."""
    ge_tbl = fq("graph_edges")
    clauses = ["relationship NOT IN ('similar_embedding', 'shares_column_name', 'same_schema', 'same_security_level')"]
    if edge_type and _SAFE_IDENT_RE.match(edge_type):
        clauses.append(f"edge_type = '{_esc_sql(edge_type)}'")
    where = " AND ".join(clauses)
    try:
        return execute_sql(f"""
            SELECT src, dst, relationship, edge_type, weight, ontology_rel
            FROM {ge_tbl}
            WHERE {where}
            ORDER BY weight DESC
            LIMIT {min(limit, 2000)}
        """)
    except Exception:
        return []


@app.get("/api/ontology/summary")
def get_ontology_summary():
    q = f"""
        SELECT entity_type, COUNT(*) as count,
               ROUND(AVG(confidence), 2) as avg_confidence,
               SUM(CASE WHEN validated THEN 1 ELSE 0 END) as validated
        FROM {fq('ontology_entities')}
        GROUP BY entity_type ORDER BY count DESC
    """
    try:
        return execute_sql(q)
    except Exception:
        # Missing table (e.g. an output schema that runs with ontology_bundle='none').
        return []


@app.get("/api/ontology/fit")
def get_ontology_fit():
    """Per-bundle ontology fit numbers plus a warning for a low fit.

    One-sided by design: a low score is evidence of misfit, a high score proves nothing
    (a closed-list classifier can be confidently wrong), so only warnings are returned,
    never a "good fit" verdict. Empty when the output schema has no ontology tables.
    """
    from dbxmetagen.ontology_fit import fit_summary_sql, fit_warning
    try:
        rows = execute_sql(fit_summary_sql(out_catalog(), out_schema()), timeout=60)
    except Exception:
        return {"bundles": []}
    bundles = [{**r, "warning": fit_warning(r)} for r in rows]
    # Legacy schemas can hold several ontologies; the supported layout is one per output schema.
    mixed = len({b.get("bundle") for b in bundles}) > 1
    return {"bundles": bundles, "mixed_bundles": mixed}


@app.get("/api/ontology/turtle")
def get_ontology_turtle():
    """Return the last generated Turtle file for the current schema."""
    vol_path = f"/Volumes/{out_catalog()}/{out_schema()}/generated_metadata/ontology_output.ttl"
    ttl_candidates = [
        vol_path,
        os.path.join(os.path.dirname(__file__), "ontology_output.ttl"),
        os.path.join(os.path.dirname(__file__), "..", "ontology_output.ttl"),
        f"/tmp/dbxmetagen_ontology_{out_schema()}.ttl",
    ]
    for path in ttl_candidates:
        if os.path.isfile(path):
            with open(path, "r") as f:
                content = f.read()
            return Response(content=content, media_type="text/turtle",
                            headers={"Content-Disposition": f"attachment; filename=ontology_{out_schema()}.ttl"})
    try:
        rows = execute_sql(f"SELECT * FROM read_files('{vol_path}') LIMIT 1")
        if rows:
            content = rows[0].get("value", "")
            return Response(content=content, media_type="text/turtle",
                            headers={"Content-Disposition": f"attachment; filename=ontology_{out_schema()}.ttl"})
    except Exception:
        pass
    return JSONResponse({"error": "No Turtle file found. Run ontology build with Turtle export enabled."}, status_code=404)


@app.get("/api/ontology/bundle-info")
def get_ontology_bundle_info(bundle: str = ""):
    """Return bundle metadata from the cached bundle list (no re-parsing)."""
    if not bundle:
        return JSONResponse({"error": "bundle parameter required"}, status_code=400)
    all_bundles = _list_bundles_local()
    match = next((b for b in all_bundles if b["key"] == bundle), None)
    if match:
        return match
    return {"bundle": bundle, "format_version": "unknown", "has_tier_indexes": False, "entity_count": 0}


class OntologyEntityReviewBody(BaseModel):
    entity_id: str
    entity_type: Optional[str] = None
    entity_uri: Optional[str] = None
    validated: Optional[bool] = None
    validation_notes: Optional[str] = None


_ENTITY_ID_RE = re.compile(
    r"^([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}|entity::.+::.+)$",
    re.IGNORECASE,
)


@app.get("/api/ontology/quality-summary")
def get_ontology_quality_summary():
    """Active bundle (env), tier hash from disk, and aggregate confidence from ontology_entities."""
    active = os.environ.get("ONTOLOGY_BUNDLE") or os.environ.get("ontology_bundle") or "general"
    bundles = _list_bundles_local()
    info = next((b for b in bundles if b["key"] == active), None)
    out: dict = {
        "active_bundle": active,
        "bundle_info": info,
        "from_entities": None,
    }
    ent_tbl = fq("ontology_entities")
    try:
        rows = execute_sql(
            f"""
            SELECT
              COUNT(1) AS entity_rows,
              ROUND(AVG(confidence), 4) AS avg_confidence,
              SUM(CASE WHEN COALESCE(confidence, 0) < 0.5 THEN 1 ELSE 0 END) AS below_05,
              SUM(CASE WHEN COALESCE(confidence, 0) < 0.6 THEN 1 ELSE 0 END) AS below_06
            FROM {ent_tbl}
            """,
            timeout=25,
        )
        out["from_entities"] = rows[0] if rows else {}
    except Exception as e:
        out["from_entities_error"] = str(e)
    return out


@app.get("/api/ontology/review-queue")
def get_ontology_review_queue(limit: int = 50, max_confidence: float = 0.6):
    """Low-confidence entity rows for human review."""
    ent_tbl = fq("ontology_entities")
    lim = min(max(1, limit), 500)
    mc = float(max_confidence)
    try:
        return execute_sql(
            f"""
            SELECT *
            FROM {ent_tbl}
            WHERE COALESCE(confidence, 0) <= {mc}
            ORDER BY confidence ASC NULLS FIRST
            LIMIT {lim}
            """,
            timeout=30,
        )
    except Exception as e:
        logger.warning("review-queue: %s", e)
        return []


@app.post("/api/ontology/entity-review")
def post_ontology_entity_review(body: OntologyEntityReviewBody):
    """Update entity_type / entity_uri / validated / validation_notes for a row in ontology_entities.

    Always sets auto_discovered=false: human review converts the entity to human-owned,
    protecting it from automated purge, MERGE overwrite, and re-validation.
    """
    if not _ENTITY_ID_RE.match((body.entity_id or "").strip()):
        raise HTTPException(400, "entity_id must be a UUID or canonical ID (entity::bundle::name)")
    sets = ["auto_discovered = false"]
    if body.entity_type is not None:
        et = body.entity_type.strip()
        sets.append(f"entity_type = {_safe_sql_str(et)}")
        sets.append(f"entity_name = {_safe_sql_str(et)}")
    if body.entity_uri is not None:
        sets.append(f"entity_uri = {_safe_sql_str(body.entity_uri)}")
    if body.validated is not None:
        sets.append(f"validated = {str(bool(body.validated)).lower()}")
    if body.validation_notes is not None:
        sets.append(f"validation_notes = {_safe_sql_str(body.validation_notes)}")
    ent_tbl = fq("ontology_entities")
    eid = _esc_sql(body.entity_id.strip())
    sql = f"UPDATE {ent_tbl} SET {', '.join(sets)} WHERE entity_id = '{eid}'"
    try:
        execute_sql(sql, timeout=45)
        return {"ok": True, "entity_id": body.entity_id.strip()}
    except Exception as e:
        raise HTTPException(500, str(e)) from e


class OntologyEntityAddBody(BaseModel):
    entity_type: str
    table_name: str
    source_columns: Optional[list[str]] = None
    notes: Optional[str] = None


@app.post("/api/ontology/entity-add")
def add_ontology_entity(body: OntologyEntityAddBody):
    """Manually add a validated ontology entity mapping for a table."""
    ent_tbl = fq("ontology_entities")
    eid = str(_uuid.uuid4())
    et = _esc_sql(body.entity_type.strip())
    tn = _esc_sql(body.table_name.strip())
    cols_val = "NULL"
    if body.source_columns:
        safe_cols = ", ".join(f"'{_esc_sql(c)}'" for c in body.source_columns)
        cols_val = f"ARRAY({safe_cols})"
    notes = _safe_sql_str(body.notes or "Manually added by user")
    sql = f"""
        INSERT INTO {ent_tbl}
        (entity_id, entity_type, entity_name, source_tables, source_columns,
         confidence, validated, validation_notes, auto_discovered, entity_role,
         created_at, updated_at)
        VALUES ('{eid}', '{et}', '{et}', ARRAY('{tn}'), {cols_val},
                1.0, TRUE, {notes}, FALSE, 'primary',
                current_timestamp(), current_timestamp())
    """
    try:
        execute_sql(sql, timeout=45)
        return {"ok": True, "entity_id": eid}
    except Exception as e:
        raise HTTPException(500, str(e)) from e


@app.delete("/api/ontology/entity/{entity_id}")
def delete_ontology_entity(entity_id: str):
    """Remove an ontology entity mapping entirely."""
    if not _ENTITY_ID_RE.match(entity_id.strip()):
        raise HTTPException(400, "entity_id must be a UUID or canonical ID (entity::bundle::name)")
    ent_tbl = fq("ontology_entities")
    eid = _esc_sql(entity_id.strip())
    try:
        execute_sql(f"DELETE FROM {ent_tbl} WHERE entity_id = '{eid}'", timeout=45)
        return {"ok": True, "entity_id": entity_id.strip()}
    except Exception as e:
        raise HTTPException(500, str(e)) from e


# ---------------------------------------------------------------------------
# FK Prediction Review (human-in-the-loop)
# ---------------------------------------------------------------------------

class FKReviewBody(BaseModel):
    src_column: str
    dst_column: str
    src_table: str
    dst_table: str
    is_fk: bool


@app.post("/api/analytics/fk-review")
def review_fk_prediction(body: FKReviewBody):
    """Approve or reject a FK prediction. Sets review_updated_at to lock it from re-runs."""
    preds_tbl = fq("fk_predictions")
    src_col = _esc_sql(body.src_column)
    dst_col = _esc_sql(body.dst_column)
    src_tbl = _esc_sql(body.src_table)
    dst_tbl = _esc_sql(body.dst_table)
    is_fk_val = str(body.is_fk).lower()
    sql = f"""
        UPDATE {preds_tbl}
        SET review_updated_at = current_timestamp(), is_fk = {is_fk_val}
        WHERE src_column = '{src_col}' AND dst_column = '{dst_col}'
          AND src_table = '{src_tbl}' AND dst_table = '{dst_tbl}'
    """
    try:
        execute_sql(sql, timeout=45)
        return {"ok": True}
    except Exception as e:
        raise HTTPException(500, str(e)) from e


def _validate_fk_columns(body: "FKAddBody") -> None:
    """Reject implausible src/dst columns before writing to fk_predictions.

    Guards against the ERD-designer parsing bug that sent a catalog/schema name
    (e.g. "eswanson_demo") as a column. A valid join column here is a single bare
    identifier (the frontend sends bare column names + fully-qualified tables), so
    reject: empty, dotted (a qualified name leaked in), or a value equal to any
    catalog/schema segment of either table. Raises HTTPException(400) on bad input.
    """
    def _segments(tbl: str) -> set:
        # catalog + schema (everything but the final table segment), lowercased.
        parts = [p for p in (tbl or "").split(".") if p]
        return {p.lower() for p in parts[:-1]} if len(parts) > 1 else set()

    bad_segments = _segments(body.src_table) | _segments(body.dst_table)
    for label, col in (("src_column", body.src_column), ("dst_column", body.dst_column)):
        c = (col or "").strip()
        if not c:
            raise HTTPException(400, detail=f"{label} is empty")
        if "." in c:
            raise HTTPException(
                400, detail=f"{label} must be a bare column name, got qualified '{c}'")
        if c.lower() in bad_segments:
            raise HTTPException(
                400,
                detail=f"{label}='{c}' matches a catalog/schema name, not a column "
                "(likely a join-parse error); refusing to store.")


def _measure_composite_pk_uniqueness(
    src_table: str, dst_table: str, src_column: str, dst_column: str, join_condition: str,
) -> Optional[float]:
    """Exact uniqueness of a composite key's column COMBINATION: GREATEST of the
    two tables' distinct-key ratios, the same semantics as the FK pipeline's
    pk_uniqueness. Best-effort (None on failure); the pipeline re-measures on
    its next run."""
    from dbxmetagen.composite_keys import (
        composite_key_pairs, composite_uniqueness_sql, quote_table_name, uniqueness_ratio,
    )
    pairs = composite_key_pairs(join_condition, src_column, dst_column)
    if not pairs:
        return None
    ratios = []
    for tbl, cols in ((src_table, [s for s, _ in pairs]), (dst_table, [d for _, d in pairs])):
        try:
            rows = execute_sql(composite_uniqueness_sql(quote_table_name(tbl), cols), timeout=30)
            r = uniqueness_ratio(rows[0].get("total"), rows[0].get("distinct_keys")) if rows else None
            if r is not None:
                ratios.append(r)
        except Exception as e:
            logger.warning("composite uniqueness check failed for %s %s: %s", tbl, cols, e)
    return max(ratios) if ratios else None


class FKAddBody(BaseModel):
    src_column: str
    dst_column: str
    src_table: str
    dst_table: str
    reasoning: Optional[str] = None
    # 'join_key' (default) = a joinable pair for metric-view / Genie joins that is
    # NOT asserted to be a referential constraint. 'foreign_key' = a true FK the
    # user is asserting (eligible for ALTER TABLE ADD CONSTRAINT). Defaulting to
    # join_key means confirming a join in the ERD never silently arms a constraint.
    kind: Optional[str] = None
    # Optional multi-column join condition (e.g. "a.x = b.x AND a.y = b.y"); when
    # set, is_composite is recorded TRUE. Populated by the composite-key UI (Phase 3).
    join_condition: Optional[str] = None


@app.post("/api/analytics/fk-add")
def add_fk_prediction(body: FKAddBody):
    """Manually add a validated relationship (join key by default, or a true FK).

    Writes is_fk=TRUE, final_confidence=1.0 so the pair flows to metric-view / Genie
    joins immediately. relationship_kind controls FK-constraint eligibility: only
    'foreign_key' rows can become ALTER TABLE ADD CONSTRAINT; 'join_key' (default)
    rows never do."""
    _ensure_fk_relationship_columns()
    kind = _normalize_fk_kind(body.kind)
    # --- Validate the columns BEFORE writing. A prior ERD-designer parsing bug
    # (fixed in _parseOn) sent the CATALOG name as dst_column (e.g. "eswanson_demo"),
    # and fk-add blindly INSERTed it at confidence=1.0/is_fk=TRUE -> hundreds of
    # corrupt/duplicated rows that then render as bogus "col = <catalog>" joins.
    # Reject anything that isn't a plausible bare column so a bad caller can't
    # re-corrupt the table. _validate_fk_columns raises HTTPException(400) on bad input.
    _validate_fk_columns(body)
    is_composite = bool(body.join_condition and body.join_condition.strip())
    join_condition = _safe_sql_str(body.join_condition) if is_composite else "NULL"
    preds_tbl = fq("fk_predictions")
    src_col = _esc_sql(body.src_column)
    dst_col = _esc_sql(body.dst_column)
    src_tbl = _esc_sql(body.src_table)
    dst_tbl = _esc_sql(body.dst_table)
    reasoning = _safe_sql_str(body.reasoning or "Manually added by user")
    # Respect the data probe: if this exact pair was join-probed and PROVED not to join
    # (join_matched=0 AND ri_score=0 -- the OB-7 "never-joins" signal), do NOT assert
    # is_fk=TRUE. A confirmed join on a non-joining pair (e.g. sku_id=order_id, pre-populated
    # by a false FK prediction and saved from the ERD designer) would otherwise flow into
    # metric-view / Genie join generation and produce wrong results. We still store the row
    # (as the chosen relationship_kind) but with is_fk=FALSE so it never drives a join.
    is_fk_val = "TRUE"
    try:
        _pr = execute_sql(
            f"SELECT COALESCE(MAX(CASE WHEN join_matched = 0 AND COALESCE(ri_score, 0) = 0 "
            f"THEN 1 ELSE 0 END), 0) AS r FROM {preds_tbl} "
            f"WHERE lower(src_table) = lower('{src_tbl}') AND lower(dst_table) = lower('{dst_tbl}') "
            f"AND lower(element_at(split(src_column, '[.]'), -1)) = lower('{src_col}') "
            f"AND lower(element_at(split(dst_column, '[.]'), -1)) = lower('{dst_col}') "
            f"AND join_matched IS NOT NULL",
            timeout=30,
        )
        if _pr and str((_pr[0] or {}).get("r")) in ("1", "true", "True"):
            is_fk_val = "FALSE"
            reasoning = _safe_sql_str(
                (body.reasoning or "Manually added by user")
                + " [is_fk=false: data probe found no join for this pair]"
            )
    except Exception as e:
        logger.warning("fk-add probe check failed (%s); defaulting is_fk=TRUE", e)
    # pk_uniqueness must describe the key actually stored. A composite key gets
    # the uniqueness of its column combination (measured now); a predicted row's
    # single-column value (e.g. guid alone = 0.07) would otherwise raise a false
    # fan-out warning until the next pipeline run. When a composite key is saved
    # back as a single column, its composite value no longer applies -> NULL.
    if is_composite:
        measured = _measure_composite_pk_uniqueness(
            body.src_table, body.dst_table, body.src_column, body.dst_column, body.join_condition,
        )
        pk_insert = f"{measured:.6f}" if measured is not None else "NULL"
        pk_update = pk_insert
    else:
        pk_insert = "NULL"
        pk_update = "CASE WHEN COALESCE(t.is_composite, FALSE) THEN NULL ELSE t.pk_uniqueness END"
    # MERGE (not INSERT) keyed on the full pair identity so re-saving the same
    # join UPDATES in place instead of appending a duplicate (the old INSERT grew
    # ~15 copies per pair across repeated ERD saves). created_at is preserved on
    # match; only the mutable fields + updated_at change.
    sql = f"""
        MERGE INTO {preds_tbl} AS t
        USING (SELECT '{src_col}' AS src_column, '{dst_col}' AS dst_column,
                      '{src_tbl}' AS src_table, '{dst_tbl}' AS dst_table) AS s
        ON t.src_column = s.src_column AND t.dst_column = s.dst_column
           AND t.src_table = s.src_table AND t.dst_table = s.dst_table
        WHEN MATCHED THEN UPDATE SET
            t.final_confidence = 1.0, t.ai_confidence = 1.0,
            t.ai_reasoning = {reasoning}, t.is_fk = {is_fk_val},
            t.relationship_kind = '{kind}', t.is_composite = {str(is_composite).upper()},
            t.join_condition = {join_condition}, t.pk_uniqueness = {pk_update},
            t.review_updated_at = current_timestamp(), t.updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT
            (src_column, dst_column, src_table, dst_table, final_confidence,
             ai_confidence, ai_reasoning, is_fk, relationship_kind, is_composite,
             join_condition, pk_uniqueness, review_updated_at, created_at, updated_at)
            VALUES ('{src_col}', '{dst_col}', '{src_tbl}', '{dst_tbl}', 1.0,
                    1.0, {reasoning}, {is_fk_val}, '{kind}', {str(is_composite).upper()},
                    {join_condition}, {pk_insert}, current_timestamp(), current_timestamp(), current_timestamp())
    """
    try:
        execute_sql(sql, timeout=45)
        return {"ok": True, "kind": kind}
    except Exception as e:
        raise HTTPException(500, str(e)) from e


# ---------------------------------------------------------------------------
# Ontology graph store (lazy singleton for SPARQL endpoint)
# ---------------------------------------------------------------------------
_ontology_graph_store: dict = {}  # per output (catalog, schema)
_ontology_graph_lock = threading.Lock()


def _get_ontology_graph_store():
    """Lazy-load OntologyGraphStore from Turtle files."""
    out = current_output()
    if out in _ontology_graph_store:
        return _ontology_graph_store[out]
    with _ontology_graph_lock:
        if out in _ontology_graph_store:
            return _ontology_graph_store[out]
        try:
            from dbxmetagen.ontology_graph_store import OntologyGraphStore, is_available
            if not is_available():
                logger.warning("pyoxigraph not installed -- SPARQL endpoint disabled")
                return None
        except ImportError:
            logger.warning("ontology_graph_store not importable -- SPARQL endpoint disabled")
            return None

        store = OntologyGraphStore()
        vol_path = f"/Volumes/{out_catalog()}/{out_schema()}/generated_metadata/ontology_output.ttl"
        ttl_candidates = [
            vol_path,
            os.path.join(os.path.dirname(__file__), "ontology_output.ttl"),
            os.path.join(os.path.dirname(__file__), "..", "ontology_output.ttl"),
            f"/tmp/dbxmetagen_ontology_{out_schema()}.ttl",
        ]
        loaded = False
        for path in ttl_candidates:
            if os.path.isfile(path):
                store.load_turtle(path)
                loaded = True
                break
        if not loaded:
            logger.info("No Turtle file found for SPARQL store -- store empty until build runs")
        _ontology_graph_store[out] = store
        return store


class SparqlRequest(BaseModel):
    query: str


@app.post("/api/ontology/sparql")
def ontology_sparql(req: SparqlRequest):
    """Run a read-only SPARQL SELECT query against the ontology graph."""
    store = _get_ontology_graph_store()
    if store is None:
        return JSONResponse({"error": "SPARQL store not available (pyoxigraph not installed)"}, status_code=503)
    q = req.query.strip()
    if not q.upper().startswith(("SELECT", "ASK", "PREFIX")):
        return JSONResponse({"error": "Only SELECT and ASK queries are supported"}, status_code=400)
    try:
        results = store.sparql(q)
        return {"results": results, "count": len(results), "triple_count": store.triple_count}
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=400)


@app.get("/api/ontology/source/{bundle_name}")
def get_ontology_source(bundle_name: str):
    """Serve the source OWL/TTL file for a given bundle."""
    bd = _find_bundle_dir()
    if not bd:
        return JSONResponse({"error": "Bundle dir not found"}, status_code=404)
    bundle_dir = _safe_bundle_path(bd, bundle_name)
    if not bundle_dir:
        return JSONResponse({"error": "Invalid bundle name"}, status_code=400)
    if os.path.isdir(bundle_dir):
        for fname in sorted(os.listdir(bundle_dir)):
            if fname.startswith("source") and fname.endswith((".ttl", ".owl")):
                fpath = os.path.join(bundle_dir, fname)
                with open(fpath, "r", encoding="utf-8") as f:
                    content = f.read()
                media = "text/turtle" if fname.endswith(".ttl") else "application/rdf+xml"
                return Response(content=content, media_type=media,
                                headers={"Content-Disposition": f"attachment; filename={fname}"})
    return JSONResponse({"error": f"No source file found for bundle '{bundle_name}'"}, status_code=404)


@app.get("/api/ontology/source-classes/{bundle_name}")
def get_ontology_source_classes(bundle_name: str, limit: int = 500):
    """Return the class hierarchy from a bundle's tier3 YAML for the class browser."""
    bd = _find_bundle_dir()
    if not bd:
        return JSONResponse({"error": "Bundle dir not found"}, status_code=404)
    safe = _safe_bundle_path(bd, bundle_name)
    if not safe:
        return JSONResponse({"error": "Invalid bundle name"}, status_code=400)
    tier3_path = None
    for ext in (".json", ".yaml"):
        candidate = os.path.join(safe, f"entities_tier3{ext}")
        if os.path.isfile(candidate):
            tier3_path = candidate
            break
    if not tier3_path:
        return JSONResponse({"error": f"No tier3 index for bundle '{bundle_name}'"}, status_code=404)
    with open(tier3_path, "r", encoding="utf-8") as f:
        raw = f.read()
    tier3 = json.loads(raw) if tier3_path.endswith(".json") else (yaml.safe_load(raw) or {})
    classes = []
    for name, data in list(tier3.items())[:limit]:
        classes.append({
            "name": name,
            "description": data.get("description", ""),
            "uri": data.get("uri", ""),
            "parents": data.get("parents", []),
            "source_ontology": data.get("source_ontology", ""),
            "keywords": data.get("keywords", [])[:5],
            "relationships": list(data.get("relationships", {}).keys())[:10],
            "typical_attributes": data.get("typical_attributes", [])[:10],
        })
    return {"bundle": bundle_name, "classes": classes, "total": len(tier3)}


@app.post("/api/ontology/import")
async def import_ontology(
    file: UploadFile = File(...),
    bundle_name: str = Form("imported"),
):
    """Import a custom OWL/TTL file, generate bundle YAML + tier indexes, persist to UC Volume."""
    import tempfile

    _check_bundle_key(bundle_name)
    content = await file.read()
    _IMPORT_EXTS = {".ttl", ".owl", ".rdf", ".jsonld", ".nt", ".n3", ".nq", ".trig"}
    suffix = ".owl"
    if file.filename:
        from pathlib import Path as _P
        ext = _P(file.filename).suffix.lower()
        if ext in _IMPORT_EXTS:
            suffix = ext
    with tempfile.NamedTemporaryFile(suffix=suffix, delete=False) as tmp:
        tmp.write(content)
        tmp_path = tmp.name

    try:
        from dbxmetagen.ontology_import import owl_to_bundle_yaml

        bundle = owl_to_bundle_yaml(tmp_path, output_path=None, bundle_name=bundle_name)

        yaml_str = yaml.dump(bundle, default_flow_style=False, sort_keys=False, allow_unicode=True)

        # Primary persistence: UC Volume (authoritative store the jobs read).
        # Must hard-fail -- a parsed-but-unsaved bundle looks usable in the UI
        # but is invisible to the analytics pipeline.
        try:
            vol_path = _save_bundle_to_volume(bundle_name, yaml_str)
        except Exception as e:
            logger.exception("Bundle volume persistence failed")
            return JSONResponse(
                {
                    "error": (
                        f"Ontology parsed successfully but could not be saved to the UC Volume "
                        f"({_volume_bundle_prefix()}): {e}. The app service principal likely lacks "
                        f"WRITE VOLUME on {CATALOG}.{SCHEMA}. Re-run scripts/grant_app_permissions.sh "
                        f"(it grants READ/WRITE VOLUME) or grant it manually, then re-import."
                    ),
                    "running_as": _auth_identity_label(),
                },
                status_code=500,
            )

        # Save source file to volume for provenance
        _save_source_to_volume(bundle_name, content, suffix)

        # Best-effort local write for tier generation
        bd = _find_bundle_dir()
        safe_yaml = _safe_bundle_path(bd, f"{bundle_name}.yaml") if bd else None
        safe_subdir = _safe_bundle_path(bd, bundle_name) if bd else None

        if safe_yaml:
            with open(safe_yaml, "w", encoding="utf-8") as f:
                f.write(yaml_str)

        if safe_subdir:
            os.makedirs(safe_subdir, exist_ok=True)

        # Generate tier indexes
        counts = {}
        if safe_yaml and safe_subdir:
            try:
                from pathlib import Path
                from dbxmetagen.ontology_bundle_indexes import (
                    build_tiers,
                    entities_from_bundle,
                    load_edge_catalog,
                )
                entities = entities_from_bundle(Path(safe_yaml))
                edge_cat = load_edge_catalog(Path(safe_yaml))
                counts = build_tiers(entities, Path(safe_subdir), edge_catalog=edge_cat or None)
                # Upload tier files to volume
                _upload_tier_files_to_volume(bundle_name, safe_subdir)
            except Exception as tier_err:
                logger.warning("Tier generation failed (bundle still created): %s", tier_err)

        _yaml_cache.clear()

        entity_count = len(bundle.get("ontology", {}).get("entities", {}).get("definitions", {}))
        edge_count = len(bundle.get("ontology", {}).get("edge_catalog", {}))
        result = {
            "bundle_name": bundle_name,
            "entity_count": entity_count,
            "edge_count": edge_count,
            "tier_counts": counts,
            "source_stored": True,
            "volume_path": vol_path,
            "persisted_to_volume": vol_path is not None,
            "has_domains": len(bundle.get("domains", {})) > 0,
        }
        diagnostics = bundle.get("_diagnostics")
        if diagnostics:
            result["diagnostics"] = diagnostics
        return result
    except ImportError:
        return JSONResponse({"error": "rdflib required for import"}, status_code=500)
    except Exception as e:
        logger.exception("Import failed")
        return JSONResponse({"error": str(e)}, status_code=500)
    finally:
        os.unlink(tmp_path)


_DOMAIN_CONFIG_DIR = "configurations"
_BUNDLE_SUBDIR = os.path.join(_DOMAIN_CONFIG_DIR, "ontology_bundles")
_CONFIG_DIR_CANDIDATES = [
    _DOMAIN_CONFIG_DIR,
    os.path.join("..", _DOMAIN_CONFIG_DIR),
    os.path.join(os.path.dirname(__file__), _DOMAIN_CONFIG_DIR),
    os.path.join(os.path.dirname(__file__), "..", "..", "..", _DOMAIN_CONFIG_DIR),
]


def _find_domain_config_dir() -> Optional[str]:
    for d in _CONFIG_DIR_CANDIDATES:
        resolved = os.path.abspath(d)
        exists = os.path.isdir(resolved)
        logger.debug("config-dir candidate: %s (resolved=%s, exists=%s)", d, resolved, exists)
        if exists:
            return d
    logger.warning("No config dir found. cwd=%s __file__=%s", os.getcwd(), __file__)
    return None


def _find_bundle_dir() -> Optional[str]:
    """Locate the ontology_bundles directory."""
    for base in _CONFIG_DIR_CANDIDATES:
        bd = os.path.join(base, "ontology_bundles")
        resolved = os.path.abspath(bd)
        exists = os.path.isdir(resolved)
        logger.debug("bundle-dir candidate: %s (resolved=%s, exists=%s)", bd, resolved, exists)
        if exists:
            return bd
    logger.warning("No bundle dir found. cwd=%s __file__=%s", os.getcwd(), __file__)
    return None


def _safe_bundle_path(bundle_dir: str, bundle_name: str) -> Optional[str]:
    """Return the resolved path inside bundle_dir, or None if it escapes the root."""
    joined = os.path.normpath(os.path.join(bundle_dir, bundle_name))
    if not joined.startswith(os.path.normpath(bundle_dir) + os.sep) and joined != os.path.normpath(bundle_dir):
        return None
    return joined


def _check_bundle_key(bundle_key: str) -> str:
    """Reject bundle keys that could escape the bundle directory / Volume prefix.

    Bundle keys become filesystem and UC Volume path segments. Deliberately a
    denylist (separators, '..', leading dot, NUL) rather than a strict allowlist so
    previously-imported custom bundles with unusual-but-harmless names keep working.
    """
    if not _is_safe_bundle_key(bundle_key):
        raise HTTPException(400, detail=f"Invalid bundle name: {bundle_key!r}")
    if is_reserved_bundle_name(bundle_key):
        raise HTTPException(
            400, detail=f"'{bundle_key}' is reserved (it turns the ontology off) and can't be a bundle name"
        )
    return bundle_key


def _is_safe_bundle_key(bundle_key: str) -> bool:
    return bool(bundle_key) and not (
        "/" in bundle_key
        or "\\" in bundle_key
        or "\x00" in bundle_key
        or ".." in bundle_key
        or bundle_key.startswith(".")
    )


def _volume_bundle_prefix() -> str:
    """Return the Volume path prefix for custom ontology bundles."""
    volume_name = os.environ.get("VOLUME_NAME", "generated_metadata")
    return f"/Volumes/{CATALOG}/{SCHEMA}/{volume_name}/ontology_bundles"


def _save_bundle_to_volume(bundle_key: str, yaml_content: str) -> str:
    """Persist a bundle YAML to a UC Volume. Returns the Volume path.

    Raises on failure -- the Volume is the authoritative store the analytics
    jobs read from, so a failed write means the bundle is unusable downstream
    and must not be reported as a success.
    """
    _check_bundle_key(bundle_key)
    vol_path = f"{_volume_bundle_prefix()}/{bundle_key}.yaml"
    ws = _get_effective_client()
    ws.files.upload(vol_path, io.BytesIO(yaml_content.encode("utf-8")), overwrite=True)
    logger.info("Custom bundle saved to volume: %s", vol_path)
    return vol_path


@cached(_yaml_cache, key=lambda: "volume_bundles", lock=_yaml_lock)
def _list_volume_bundles() -> list[dict]:
    """List custom ontology bundles stored in the UC Volume.

    Parses only each bundle's ``metadata:`` block (not the full multi-MB YAML)
    so large imported bundles list quickly. Counts come from metadata fields
    written at import time; older bundles without them show 0 until re-imported.
    Cached (shared with the local listing) and invalidated on import/save/delete.
    """
    prefix = _volume_bundle_prefix()
    bundles = []
    try:
        ws = _get_effective_client()
        entries = list(ws.files.list_directory_contents(prefix))
    except Exception as e:
        logger.warning("Could not list volume bundles at %s: %s", prefix, e)
        return bundles
    for entry in entries:
        ep = entry.path if hasattr(entry, "path") else str(entry)
        name = ep.rsplit("/", 1)[-1] if "/" in ep else ep
        if not name.endswith(".yaml"):
            continue
        bundle_key = name[:-len(".yaml")]
        try:
            resp = ws.files.download(ep)
            meta = _metadata_from_text(resp.contents.read().decode("utf-8", "replace")) or {}
            bundles.append({
                "key": bundle_key,
                "name": meta.get("name", bundle_key),
                "industry": meta.get("industry", "general"),
                "description": meta.get("description", ""),
                "standards_alignment": meta.get("standards_alignment", ""),
                "entity_count": meta.get("entity_count", 0),
                "edge_count": meta.get("edge_count", 0),
                "domain_count": meta.get("domain_count", 0),
                "format_version": meta.get("format_version", "2.0"),
                "bundle_type": meta.get("bundle_type", "ontology"),
                "custom": True,
                "volume_path": ep,
            })
        except Exception as e:
            logger.warning("Could not read volume bundle %s: %s", name, e)
    return bundles


def _load_bundle_from_volume(bundle_key: str) -> Optional[dict]:
    """Load a custom bundle YAML from the UC Volume. Returns parsed dict or None."""
    _check_bundle_key(bundle_key)
    vol_path = f"{_volume_bundle_prefix()}/{bundle_key}.yaml"
    try:
        ws = _get_effective_client()
        resp = ws.files.download(vol_path)
        return yaml.safe_load(resp.contents.read())
    except Exception:
        return None


def _delete_bundle_from_volume(bundle_key: str) -> bool:
    """Delete a custom bundle from the UC Volume."""
    _check_bundle_key(bundle_key)
    vol_path = f"{_volume_bundle_prefix()}/{bundle_key}.yaml"
    try:
        ws = _get_effective_client()
        ws.files.delete(vol_path)
        return True
    except Exception:
        return False


def _save_source_to_volume(bundle_key: str, content: bytes, suffix: str) -> Optional[str]:
    """Persist the original OWL/TTL source file to the volume for provenance."""
    _check_bundle_key(bundle_key)
    vol_path = f"{_volume_bundle_prefix()}/{bundle_key}/source{suffix}"
    try:
        ws = _get_effective_client()
        ws.files.upload(vol_path, io.BytesIO(content), overwrite=True)
        return vol_path
    except Exception as e:
        logger.warning("Failed to save source to volume: %s", e)
        return None


def _upload_tier_files_to_volume(bundle_key: str, local_subdir: str) -> int:
    """Upload generated tier index files from local subdir to volume. Returns count uploaded."""
    _check_bundle_key(bundle_key)
    from pathlib import Path
    uploaded = 0
    try:
        ws = _get_effective_client()
        for tier_file in Path(local_subdir).glob("*.*"):
            if tier_file.suffix in (".json", ".yaml", ".yml"):
                vol_path = f"{_volume_bundle_prefix()}/{bundle_key}/{tier_file.name}"
                with open(tier_file, "rb") as fh:
                    ws.files.upload(vol_path, fh, overwrite=True)
                uploaded += 1
    except Exception as e:
        logger.warning("Failed to upload tier files to volume: %s", e)
    return uploaded


def _metadata_from_text(text: str) -> dict | None:
    """Extract only the `metadata:` block from bundle YAML text (no full parse).

    Reads lines from `metadata:` until the next top-level key (un-indented
    line), so a multi-MB bundle is never fully parsed.
    """
    lines = []
    in_meta = False
    for stripped in text.splitlines():
        if not in_meta:
            if stripped.startswith("metadata:"):
                in_meta = True
                lines.append(stripped)
            continue
        if stripped == "" or stripped.lstrip().startswith("#"):
            lines.append(stripped)
            continue
        if stripped[0] not in (" ", "\t"):
            break
        lines.append(stripped)
    if not lines:
        return None
    try:
        return yaml.safe_load("\n".join(lines)).get("metadata", {})
    except Exception:
        return None


def _read_bundle_metadata_fast(filepath: str) -> dict | None:
    """Read only the metadata block from a bundle YAML file without full parse."""
    try:
        with open(filepath, "r") as f:
            return _metadata_from_text(f.read())
    except Exception:
        return None


def _count_yaml_list(path: str) -> int:
    """Load a YAML or JSON tier file and return its length if it's a list/dict, else 0."""
    try:
        with open(path, "r") as f:
            text = f.read()
        if path.endswith(".json"):
            import json as _json
            data = _json.loads(text)
        else:
            data = yaml.safe_load(text)
        if isinstance(data, list):
            return len(data)
        if isinstance(data, dict):
            return len(data)
        return 0
    except Exception:
        return 0


@cached(_yaml_cache, key=lambda: "bundles", lock=_yaml_lock)
def _list_bundles_local() -> list[dict]:
    """Read ontology bundle YAMLs directly (no dbxmetagen import needed). Cached 300s.

    Uses fast metadata-only parsing to avoid loading multi-MB bundle files.
    Falls back to full parse for small files or if fast parse fails.
    Counts entities/edges across all tier files (tier1 + tier2).
    """
    bd = _find_bundle_dir()
    if not bd:
        logger.warning("_list_bundles_local: no bundle dir found, returning empty list")
        return []
    bundles = []
    for fname in sorted(os.listdir(bd)):
        if not fname.endswith(".yaml"):
            continue
        try:
            filepath = os.path.join(bd, fname)
            bundle_key = fname.replace(".yaml", "")
            tier_dir = os.path.join(bd, bundle_key)
            has_tiers = os.path.isdir(tier_dir) and (
                os.path.isfile(os.path.join(tier_dir, "entities_tier1.json"))
                or os.path.isfile(os.path.join(tier_dir, "entities_tier1.yaml"))
            )

            file_size = os.path.getsize(filepath)
            meta = None
            entity_count = 0
            edge_count = 0
            domain_count = 0

            if file_size > 100_000:
                meta = _read_bundle_metadata_fast(filepath)

            if meta is None:
                with open(filepath, "r") as f:
                    raw = yaml.safe_load(f)
                meta = raw.get("metadata", {})
                entity_count = len(raw.get("ontology", {}).get("entities", {}).get("definitions", {}))
                domain_count = len(raw.get("domains", {}))

            if meta is not None and entity_count == 0:
                entity_count = meta.get("entity_count", 0)
                edge_count = meta.get("edge_count", 0)
                domain_count = meta.get("domain_count", domain_count)

            if has_tiers:
                tier_entity_count = 0
                tier_edge_count = 0
                for ext in (".json", ".yaml"):
                    p = os.path.join(tier_dir, "entities_tier1" + ext)
                    if os.path.isfile(p):
                        tier_entity_count = _count_yaml_list(p)
                        break
                for ext in (".json", ".yaml"):
                    p = os.path.join(tier_dir, "edges_tier1" + ext)
                    if os.path.isfile(p):
                        tier_edge_count = _count_yaml_list(p)
                        break
                if tier_entity_count > entity_count:
                    entity_count = tier_entity_count
                if tier_edge_count > edge_count:
                    edge_count = tier_edge_count

            bundle_info = {
                "key": bundle_key,
                "name": meta.get("name", bundle_key),
                "industry": meta.get("industry", "general"),
                "description": meta.get("description", ""),
                "standards_alignment": meta.get("standards_alignment", ""),
                "entity_count": entity_count,
                "edge_count": edge_count,
                "domain_count": domain_count,
                "bundle_type": meta.get("bundle_type", "ontology"),
                "tag_key": meta.get("tag_key", ""),
                "format_version": meta.get("format_version", "1.0"),
                "has_tier_indexes": has_tiers,
            }
            source_url = meta.get("source_url")
            if source_url:
                bundle_info["source_url"] = source_url
            if has_tiers:
                try:
                    from pathlib import Path as _Path

                    from dbxmetagen.ontology_provenance import (
                        compute_tier_index_hash,
                        tier_indexes_stale,
                    )

                    bundle_info["tier_index_hash"] = compute_tier_index_hash(_Path(tier_dir))
                    bundle_info["tier_indexes_stale"] = tier_indexes_stale(_Path(filepath), _Path(tier_dir))
                except Exception:
                    bundle_info["tier_indexes_stale"] = True
            else:
                try:
                    from pathlib import Path as _Path

                    from dbxmetagen.ontology_provenance import tier_indexes_stale

                    bundle_info["tier_indexes_stale"] = tier_indexes_stale(_Path(filepath))
                except Exception:
                    bundle_info["tier_indexes_stale"] = True
            bundles.append(bundle_info)
        except Exception as e:
            logger.debug("Could not read bundle %s: %s", fname, e)
    return bundles


def _resolve_bundle_path_local(bundle_name: str) -> str:
    """Resolve a bundle key to its YAML path."""
    _check_bundle_key(bundle_name.removesuffix(".yaml"))
    filename = f"{bundle_name}.yaml" if not bundle_name.endswith(".yaml") else bundle_name
    bd = _find_bundle_dir()
    if bd:
        path = os.path.join(bd, filename)
        if os.path.exists(path):
            return path
    return os.path.join(_BUNDLE_SUBDIR, filename)


@app.get("/api/ontology/bundles")
def get_ontology_bundles():
    """List available ontology bundles: built-in (from filesystem) + custom (from UC Volume)."""
    builtin = _list_bundles_local()
    custom = _list_volume_bundles()
    builtin_keys = {b["key"] for b in builtin}
    merged = list(builtin)
    for cb in custom:
        if cb["key"] not in builtin_keys:
            merged.append(cb)
        else:
            for i, b in enumerate(merged):
                if b["key"] == cb["key"]:
                    merged[i] = {**b, "custom": True, "volume_path": cb["volume_path"]}
                    break
    return merged


@app.post("/api/ontology/bundles/{bundle_key}/rebuild-indexes")
def rebuild_bundle_indexes(bundle_key: str):
    """Regenerate tier index files for an existing ontology bundle."""
    _check_bundle_key(bundle_key)
    bd = _find_bundle_dir()
    if not bd:
        return JSONResponse({"error": "Bundle directory not found"}, status_code=500)
    bundle_yaml = os.path.join(bd, f"{bundle_key}.yaml")
    if not os.path.isfile(bundle_yaml):
        return JSONResponse({"error": f"Bundle '{bundle_key}' not found"}, status_code=404)
    tier_dir = os.path.join(bd, bundle_key)
    os.makedirs(tier_dir, exist_ok=True)
    try:
        from pathlib import Path

        from dbxmetagen.ontology_bundle_indexes import (
            build_tiers,
            entities_from_bundle,
            load_edge_catalog,
        )

        entities = entities_from_bundle(Path(bundle_yaml))
        edge_cat = load_edge_catalog(Path(bundle_yaml))
        counts = build_tiers(entities, Path(tier_dir), edge_catalog=edge_cat or None)
    except Exception as e:
        logger.exception("Failed to rebuild indexes for bundle %s", bundle_key)
        return JSONResponse({"error": str(e)}, status_code=500)
    _yaml_cache.clear()
    return {"bundle_key": bundle_key, "counts": counts, "tier_indexes_stale": False}


@app.get("/api/ontology/edge-catalog")
def get_edge_catalog(
    catalog: Optional[str] = Query(None, description="Catalog name (default: env CATALOG_NAME)"),
    schema: Optional[str] = Query(None, description="Schema name (default: env SCHEMA_NAME)"),
    bundle: str = Query("general", description="Ontology bundle key for edge definitions"),
):
    """Return the edge catalog from the bundle YAML and ontology_relationships counts."""
    cat = catalog or out_catalog()
    sch = schema or out_schema()
    if not cat or not sch:
        return {"edges": []}
    _validate_filter(cat, "catalog")
    _validate_filter(sch, "schema")
    rel_table = f"`{cat}`.`{sch}`.`ontology_relationships`"

    path = _resolve_bundle_path_local(bundle)
    ec = {}
    if os.path.exists(path):
        try:
            with open(path, "r") as f:
                raw = yaml.safe_load(f)
            ec = raw.get("ontology", {}).get("edge_catalog", {}) or {}
        except Exception as e:
            logger.warning("edge-catalog YAML load failed: %s", e)

    rel_counts = {}
    rel_valid_invalid = {}
    try:
        rel_rows = execute_sql(
            f"SELECT relationship_name, COUNT(*) as cnt, "
            f"SUM(CASE WHEN validated = true THEN 1 ELSE 0 END) as valid_cnt "
            f"FROM {rel_table} GROUP BY relationship_name",
            timeout=15,
        )
        for r in rel_rows:
            name = r["relationship_name"]
            cnt = r["cnt"]
            valid = r.get("valid_cnt") or 0
            rel_counts[name] = cnt
            rel_valid_invalid[name] = {"valid": int(valid), "invalid": int(cnt - valid)}
    except Exception:
        try:
            rel_rows = execute_sql(
                f"SELECT relationship_name, COUNT(*) as cnt FROM {rel_table} GROUP BY relationship_name",
                timeout=15,
            )
            for r in rel_rows:
                rel_counts[r["relationship_name"]] = r["cnt"]
                rel_valid_invalid[r["relationship_name"]] = {"valid": r["cnt"], "invalid": 0}
        except Exception:
            pass

    edges = []
    seen = set()
    for name, spec in (ec or {}).items():
        seen.add(name)
        vi = rel_valid_invalid.get(name, {"valid": 0, "invalid": 0})
        cnt = rel_counts.get(name, 0)
        if isinstance(spec, dict):
            edges.append({
                "name": name,
                "inverse": spec.get("inverse"),
                "domain": spec.get("domain"),
                "range": spec.get("range"),
                "symmetric": spec.get("symmetric", False),
                "category": spec.get("category", "structural"),
                "count": cnt,
                "valid": vi["valid"],
                "invalid": vi["invalid"],
            })
        else:
            edges.append({
                "name": name,
                "inverse": None,
                "domain": None,
                "range": None,
                "symmetric": False,
                "category": "structural",
                "count": cnt,
                "valid": vi["valid"],
                "invalid": vi["invalid"],
            })

    for name, cnt in rel_counts.items():
        if name not in seen:
            vi = rel_valid_invalid.get(name, {"valid": cnt, "invalid": 0})
            edges.append({
                "name": name,
                "inverse": None,
                "domain": None,
                "range": None,
                "symmetric": False,
                "category": "structural",
                "count": cnt,
                "valid": vi["valid"],
                "invalid": vi["invalid"],
            })
    return {"edges": edges}


@app.get("/api/ontology/entities-summary")
def get_ontology_entities_summary(
    catalog: Optional[str] = Query(None),
    schema: Optional[str] = Query(None),
):
    """Return per-entity summary: table count, column count, avg confidence, bundle vs heuristic, roles, tables list."""
    ent_tbl = fq("ontology_entities")
    cp_tbl = fq("ontology_column_properties")
    where_ent = "source_tables IS NOT NULL AND SIZE(source_tables) > 0"
    where_cp = "1=1"
    if catalog and schema and _SAFE_IDENT_RE.match(catalog) and _SAFE_IDENT_RE.match(schema):
        prefix = f"{catalog}.{schema}."
        where_ent = f"{where_ent} AND EXISTS(source_tables, t -> t LIKE '{_esc_sql(prefix)}%')"
        where_cp = f"table_name LIKE '{_esc_sql(prefix)}%'"

    entities = []
    try:
        ent_rows = execute_sql(
            f"""
            SELECT entity_type, source_ontology, entity_uri, EXPLODE(source_tables) AS table_name
            FROM {ent_tbl}
            WHERE {where_ent}
            """,
            timeout=30,
        )
        tables_by_entity = {}
        source_onto_by_entity: dict[str, set] = {}
        uri_by_entity: dict[str, set] = {}
        for r in ent_rows:
            et = r.get("entity_type")
            tn = r.get("table_name")
            if et and tn:
                tables_by_entity.setdefault(et, set()).add(tn)
            if et and r.get("source_ontology"):
                source_onto_by_entity.setdefault(et, set()).add(r["source_ontology"])
            if et and r.get("entity_uri"):
                uri_by_entity.setdefault(et, set()).add(r["entity_uri"])
    except Exception as e:
        logger.debug("entities-summary entities failed: %s", e)
        return {"entities": []}

    try:
        cp_cols = execute_sql(f"DESCRIBE TABLE {cp_tbl}", timeout=10)
        has_discovery = any(c.get("col_name") == "discovery_method" for c in cp_cols)
    except Exception:
        has_discovery = False

    try:
        agg_expr = """
            owning_entity_type,
            COUNT(*) AS column_count,
            ROUND(AVG(confidence), 2) AS avg_confidence,
            COUNT(DISTINCT table_name) AS table_count
        """
        if has_discovery:
            agg_expr += """,
            SUM(CASE WHEN COALESCE(discovery_method, '') LIKE '%bundle%' OR discovery_method = 'bundle_match' THEN 1 ELSE 0 END) AS bundle_matches,
            SUM(CASE WHEN NOT (COALESCE(discovery_method, '') LIKE '%bundle%' OR discovery_method = 'bundle_match') THEN 1 ELSE 0 END) AS heuristic_matches
        """
        else:
            agg_expr += """,
            0 AS bundle_matches,
            COUNT(*) AS heuristic_matches
        """
        cp_agg = execute_sql(
            f"""
            SELECT {agg_expr}
            FROM {cp_tbl}
            WHERE owning_entity_type IS NOT NULL AND {where_cp}
            GROUP BY owning_entity_type
            """,
            timeout=30,
        )
    except Exception as e:
        logger.debug("entities-summary column props failed: %s", e)
        cp_agg = []

    try:
        role_rows = execute_sql(
            f"""
            SELECT owning_entity_type, property_role, COUNT(*) AS cnt
            FROM {cp_tbl}
            WHERE owning_entity_type IS NOT NULL AND property_role IS NOT NULL AND {where_cp}
            GROUP BY owning_entity_type, property_role
            """,
            timeout=20,
        )
        roles_by_entity = {}
        for r in role_rows:
            et = r["owning_entity_type"]
            role = r["property_role"] or "attribute"
            cnt = int(r["cnt"] or 0)
            roles_by_entity.setdefault(et, {})[role] = cnt
    except Exception:
        roles_by_entity = {}

    rel_tbl = fq("ontology_relationships")
    rel_counts: dict[str, int] = {}
    try:
        rel_rows = execute_sql(
            f"""
            SELECT entity_type, SUM(cnt) AS total FROM (
                SELECT src_entity_type AS entity_type, COUNT(*) AS cnt FROM {rel_tbl} GROUP BY src_entity_type
                UNION ALL
                SELECT dst_entity_type AS entity_type, COUNT(*) AS cnt FROM {rel_tbl} GROUP BY dst_entity_type
            ) GROUP BY entity_type
            """,
            timeout=20,
        )
        for r in rel_rows:
            if r.get("entity_type"):
                rel_counts[r["entity_type"]] = int(r["total"] or 0)
    except Exception:
        pass

    entity_types = set(tables_by_entity.keys())
    for row in cp_agg:
        entity_types.add(row["owning_entity_type"])

    for et in sorted(entity_types):
        tables = sorted(tables_by_entity.get(et, []))
        table_count = len(tables)
        row = next((r for r in cp_agg if r["owning_entity_type"] == et), None)
        col_count = int(row["column_count"]) if row else 0
        avg_conf = float(row["avg_confidence"] or 0) if row else 0
        bundle_m = int(row.get("bundle_matches") or 0) if row else 0
        heur_m = int(row.get("heuristic_matches") or 0) if row else 0
        if table_count == 0 and row:
            table_count = int(row.get("table_count") or 0)
        entities.append({
            "entity_type": et,
            "table_count": table_count,
            "column_count": col_count,
            "avg_confidence": round(avg_conf, 2),
            "bundle_matches": bundle_m,
            "heuristic_matches": heur_m,
            "relationship_count": rel_counts.get(et, 0),
            "roles": roles_by_entity.get(et, {}),
            "tables": tables,
            "source_ontology": ", ".join(sorted(source_onto_by_entity.get(et, set()))) or None,
            "entity_uri": next(iter(uri_by_entity.get(et, set())), None),
        })
    return {"entities": entities}


@app.get("/api/ontology/entity-summary")
def get_entity_summary():
    """Return entity types with table/column/relationship counts from ontology tables."""
    ent_tbl = fq("ontology_entities")
    cp_tbl = fq("ontology_column_properties")
    rel_tbl = fq("ontology_relationships")
    entities = []
    try:
        # Entity summary: entity_type, table_count, role (prefer primary)
        summary_rows = execute_sql(
            f"""
            SELECT entity_type, COUNT(DISTINCT t) AS table_count,
                   COALESCE(MAX(CASE WHEN COALESCE(entity_role, 'primary') = 'primary' THEN 'primary' END), 'secondary') AS role
            FROM (
                SELECT entity_type, COALESCE(entity_role, 'primary') AS entity_role, EXPLODE(source_tables) AS t
                FROM {ent_tbl}
                WHERE source_tables IS NOT NULL AND SIZE(source_tables) > 0
            ) sub
            GROUP BY entity_type
            ORDER BY table_count DESC
            """,
            timeout=30,
        )
        entity_by_type = {r["entity_type"]: {"entity_type": r["entity_type"], "table_count": r["table_count"], "role": r.get("role", "primary")} for r in summary_rows}
    except Exception as e:
        logger.debug("entity-summary table count failed: %s", e)
        return {"entities": []}
    try:
        col_counts = execute_sql(
            f"""
            SELECT owning_entity_type, COUNT(*) AS cnt
            FROM {cp_tbl}
            WHERE owning_entity_type IS NOT NULL
            GROUP BY owning_entity_type
            """,
            timeout=15,
        )
        for r in col_counts:
            et = r["owning_entity_type"]
            if et in entity_by_type:
                entity_by_type[et]["column_count"] = r["cnt"]
            else:
                entity_by_type[et] = {"entity_type": et, "table_count": 0, "column_count": r["cnt"]}
    except Exception:
        pass
    try:
        rel_counts = execute_sql(
            f"""
            SELECT src_entity_type AS et FROM {rel_tbl} WHERE src_entity_type IS NOT NULL
            UNION ALL
            SELECT dst_entity_type AS et FROM {rel_tbl} WHERE dst_entity_type IS NOT NULL
            """,
            timeout=15,
        )
        rel_by_type = Counter(r["et"] for r in rel_counts)
        for et, cnt in rel_by_type.items():
            if et in entity_by_type:
                entity_by_type[et]["relationship_count"] = cnt
            else:
                entity_by_type[et] = {"entity_type": et, "table_count": 0, "relationship_count": cnt}
    except Exception:
        pass
    for e in entity_by_type.values():
        e.setdefault("column_count", 0)
        e.setdefault("relationship_count", 0)
        entities.append(e)
    return {"entities": entities}


@app.get("/api/ontology/entity-detail")
def get_entity_detail(entity_type: str):
    """Return tables and column properties for a specific entity type."""
    if not entity_type or not _SAFE_IDENT_RE.match(entity_type.replace(".", "x")):
        return {"tables": [], "properties": []}
    ent_tbl = fq("ontology_entities")
    cp_tbl = fq("ontology_column_properties")
    tables = []
    properties = []
    entity_uri = None
    source_ontology = None
    try:
        rows = execute_sql(
            f"""
            SELECT entity_type, entity_uri, source_ontology, EXPLODE(source_tables) AS table_name
            FROM {ent_tbl}
            WHERE entity_type = '{entity_type.replace("'", "''")}'
              AND source_tables IS NOT NULL AND SIZE(source_tables) > 0
            """,
            timeout=30,
        )
        tables = sorted(set(r["table_name"] for r in rows if r.get("table_name")))
        for r in rows:
            if r.get("entity_uri") and not entity_uri:
                entity_uri = r["entity_uri"]
            if r.get("source_ontology") and not source_ontology:
                source_ontology = r["source_ontology"]
    except Exception as e:
        logger.debug("entity-detail tables failed: %s", e)
    try:
        cp_cols = execute_sql(f"DESCRIBE TABLE {cp_tbl}", timeout=10)
        has_dm = any(c.get("col_name") == "discovery_method" for c in cp_cols)
    except Exception:
        has_dm = False
    dm_col = ", discovery_method" if has_dm else ""
    try:
        prop_rows = execute_sql(
            f"""
            SELECT table_name, column_name, property_role, confidence, linked_entity_type{dm_col}
            FROM {cp_tbl}
            WHERE owning_entity_type = '{entity_type.replace("'", "''")}'
            ORDER BY table_name, column_name
            """,
            timeout=15,
        )
        properties = [dict(r) for r in prop_rows]
    except Exception as e:
        logger.debug("entity-detail properties failed: %s", e)
    try:
        # Merge description from bundle if available
        bundles = _list_bundles_local()
        for b in bundles:
            path = _resolve_bundle_path_local(b["key"])
            if os.path.exists(path):
                with open(path, "r") as f:
                    raw = yaml.safe_load(f)
                defs = raw.get("ontology", {}).get("entities", {}).get("definitions", {})
                if entity_type in defs:
                    desc = defs[entity_type].get("description")
                    if desc:
                        return {"tables": tables, "properties": properties, "description": desc,
                                "entity_uri": entity_uri, "source_ontology": source_ontology}
    except Exception:
        pass
    return {"tables": tables, "properties": properties, "entity_uri": entity_uri, "source_ontology": source_ontology}


def _volume_domain_config_prefix() -> str:
    """Volume path prefix for app-GENERATED domain config YAMLs (committed configs stay in
    the repo's configurations/; generated ones live here so the running wheel can write them)."""
    volume_name = os.environ.get("VOLUME_NAME", "generated_metadata")
    return f"/Volumes/{CATALOG}/{SCHEMA}/{volume_name}/domain_configs"


def _dc_slug(s: str) -> str:
    """Bare snake_case slug for a domain/subdomain/config key."""
    return re.sub(r"[^a-z0-9]+", "_", (s or "").strip().lower()).strip("_")


def _slugify_config_key(s: str) -> str:
    """Config file key; always prefixed so _list_domain_configs_cached picks it up."""
    base = _dc_slug(s) or "generated"
    return base if base.startswith("domain_config") else f"domain_config_{base}"


def _list_volume_domain_configs() -> list[dict]:
    """List domain configs the app generated into the UC Volume. Tolerant of a missing dir."""
    prefix = _volume_domain_config_prefix()
    items = []
    try:
        ws = _get_effective_client()
        entries = list(ws.files.list_directory_contents(prefix))
    except Exception as e:
        logger.debug("No volume domain configs at %s: %s", prefix, e)
        return items
    for ent in entries:
        fname = os.path.basename(getattr(ent, "path", "") or "")
        if not fname.startswith("domain_config") or not fname.endswith(".yaml"):
            continue
        key = fname[:-5]
        domain_count = 0
        try:
            resp = ws.files.download(f"{prefix}/{fname}")
            raw = yaml.safe_load(resp.contents.read())
            domain_count = len(raw.get("domains", {})) if raw else 0
        except Exception:
            pass
        items.append({
            "key": key,
            "name": key.replace("domain_config_", "").replace("_", " ").title() + " (generated)",
            "source": "volume",
            "domain_count": domain_count,
            "path": f"{prefix}/{fname}",
        })
    return items


def _save_domain_config_to_volume(key: str, yaml_content: str) -> str:
    vol_path = f"{_volume_domain_config_prefix()}/{key}.yaml"
    ws = _get_effective_client()
    ws.files.upload(vol_path, io.BytesIO(yaml_content.encode("utf-8")), overwrite=True)
    logger.info("Generated domain config saved to volume: %s", vol_path)
    return vol_path


def _resolve_domain_config_path(key: str) -> str:
    """Resolve a domain config key to a file path for the job parameter."""
    bundles = {b["key"]: b for b in _list_bundles_local()}
    if key in bundles:
        return _resolve_bundle_path_local(key)
    # Committed file or app-generated volume config (both surfaced by the list, with a path).
    for item in _list_domain_configs_cached():
        if item.get("key") == key and item.get("path"):
            return item["path"]
    cfg_dir = _find_domain_config_dir()
    if cfg_dir:
        path = os.path.join(cfg_dir, f"{key}.yaml")
        if os.path.exists(path):
            return path
    return key


@cached(_yaml_cache, key=lambda: "domain_configs", lock=_yaml_lock)
def _list_domain_configs_cached() -> list[dict]:
    items = []
    cfg_dir = _find_domain_config_dir()
    if cfg_dir:
        for fname in sorted(os.listdir(cfg_dir)):
            if not fname.startswith("domain_config") or not fname.endswith(".yaml"):
                continue
            file_key = fname.replace(".yaml", "")
            fpath = os.path.join(cfg_dir, fname)
            try:
                with open(fpath, "r") as f:
                    raw = yaml.safe_load(f)
                domain_count = len(raw.get("domains", {})) if raw else 0
            except Exception:
                domain_count = 0
            items.append({
                "key": file_key,
                "name": file_key.replace("_", " ").replace("domain config ", "").title() + " (standalone)",
                "source": "file",
                "domain_count": domain_count,
                "path": os.path.abspath(fpath),
            })
    # App-generated configs on the volume (a committed file with the same key wins).
    file_keys = {i["key"] for i in items}
    for v in _list_volume_domain_configs():
        if v["key"] not in file_keys:
            items.append(v)
    return items


@app.get("/api/domain-configs")
def list_domain_configs():
    """List standalone domain config YAML files. Cached 300s."""
    return _list_domain_configs_cached()


# ---------------------------------------------------------------------------
# Generate a domain taxonomy YAML from a document (doc -> domains/subdomains).
# Mirrors the customer-context decompose pattern (one grounded ai_query), but AUTHORS a
# domain config instead of assigning context to tables -- so it needs no table grounding.
# The result is saved to the Volume (the committed configurations/ is read-only in the wheel)
# and immediately listed by /api/domain-configs for the Generate domain selector.
# ---------------------------------------------------------------------------
_DOMAIN_GEN_STRUCT = (
    "STRUCT<domains: ARRAY<STRUCT<key:STRING, name:STRING, description:STRING, "
    "keywords:ARRAY<STRING>, subdomains: ARRAY<STRUCT<key:STRING, name:STRING, "
    "description:STRING, keywords:ARRAY<STRING>>>>>>"
)
_DOMAIN_GEN_MAX_DOMAINS = 60
_DOMAIN_GEN_MAX_SUBDOMAINS = 40


def _normalize_domain_taxonomy(parsed: dict) -> dict:
    """Turn the model's {domains:[...]} into the canonical ``domains:`` mapping. Pure:
    slugifies keys, requires name+description, dedupes, caps counts."""
    out: dict = {}
    for d in (parsed or {}).get("domains") or []:
        if not isinstance(d, dict):
            continue
        name = (d.get("name") or "").strip()
        key = _dc_slug(d.get("key") or name)
        desc = (d.get("description") or "").strip()
        if not key or not name or not desc or key in out:
            continue
        subs: dict = {}
        for s in (d.get("subdomains") or [])[:_DOMAIN_GEN_MAX_SUBDOMAINS]:
            if not isinstance(s, dict):
                continue
            sname = (s.get("name") or "").strip()
            skey = _dc_slug(s.get("key") or sname)
            sdesc = (s.get("description") or "").strip()
            if not skey or not sname or not sdesc or skey in subs:
                continue
            subs[skey] = {
                "name": sname, "description": sdesc,
                "keywords": [str(k).strip() for k in (s.get("keywords") or []) if str(k).strip()][:15],
            }
        out[key] = {
            "name": name, "description": desc,
            "keywords": [str(k).strip() for k in (d.get("keywords") or []) if str(k).strip()][:15],
            "subdomains": subs,
        }
        if len(out) >= _DOMAIN_GEN_MAX_DOMAINS:
            break
    return out


def _build_domain_gen_prompt(text: str, description: str) -> str:
    ctx = f"Context from the uploader: {description.strip()}\n" if description.strip() else ""
    return (
        "You are authoring a BUSINESS DOMAIN TAXONOMY for data classification from the document "
        "below. Extract the domains and, under each, its subdomains. For each give a short "
        "snake_case key, a human-readable name, a one-sentence description, and 4-10 lowercase "
        "keywords that would plausibly appear in table/column names or comments for that area.\n"
        f"{ctx}"
        "Use only domains/subdomains the document actually supports; do not invent unrelated ones. "
        'Return JSON of the form: {"domains":[{"key":"...","name":"...","description":"...",'
        '"keywords":["..."],"subdomains":[{"key":"...","name":"...","description":"...",'
        '"keywords":["..."]}]}]}\n\n'
        f"DOCUMENT:\n{text}"
    )


@app.post("/api/domain-configs/generate")
def generate_domain_config(file: UploadFile = File(...), name: str = Form(""),
                           description: str = Form("")):
    """Generate a domain taxonomy YAML from a document and save it to the Volume so it appears
    in the Generate domain selector. Never writes to the committed configurations/ dir."""
    filename = file.filename or "document"
    ext = filename.rsplit(".", 1)[-1].lower() if "." in filename else ""
    if ext not in _CC_TEXT_EXTS and ext not in _CC_BINARY_EXTS:
        raise HTTPException(400, detail=(
            f"Use a document (.txt/.md/.pdf/.docx) describing the domains/subdomains. Got '.{ext}'."))
    raw = _read_upload_capped(file)
    text = (_cc_parse_binary_to_text(raw, ext, filename) if ext in _CC_BINARY_EXTS
            else raw.decode("utf-8", errors="replace"))
    if not text.strip():
        raise HTTPException(400, detail="No text could be extracted from the document.")

    prompt = _build_domain_gen_prompt(text[:100000], description)
    endpoint = _safe_model_endpoint(os.environ.get("LLM_MODEL"))
    # Plain AI_QUERY (NO responseFormat -- not all model endpoints support structured JSON mode);
    # the prompt asks for JSON and we parse it from the text. failOnError => false returns
    # STRUCT<result, errorMessage>; read `.result` (the text) and surface `.errorMessage`.
    sql = (
        "SELECT q.resp.result AS text, q.resp.errorMessage AS error_message "
        f"FROM (SELECT AI_QUERY('{endpoint}', :prompt, failOnError => false) AS resp) q"
    )
    try:
        rows = execute_sql(sql, timeout=300,
                           parameters=[StatementParameterListItem(name="prompt", value=prompt)])
    except Exception as exc:
        raise HTTPException(502, detail=f"Domain-taxonomy model call failed: {exc}")
    row0 = rows[0] if rows else {}
    if row0.get("error_message"):
        raise HTTPException(502, detail=f"Domain-taxonomy model call failed: {row0['error_message']}")
    parsed = _extract_json_object(row0.get("text") or "")
    domains = _normalize_domain_taxonomy(parsed if isinstance(parsed, dict) else {})
    if not domains:
        raise HTTPException(422, detail=(
            "The model could not extract any domains. Add more detail, or structure the document "
            "as a list of domains → subdomains with short descriptions."))

    key = _slugify_config_key(name or filename.rsplit(".", 1)[0])
    doc = {"version": "1.0", "generated_from": filename[:120], "mutually_exclusive": False,
           "domains": domains}
    yaml_content = yaml.safe_dump(doc, sort_keys=False, allow_unicode=True)
    try:
        vol_path = _save_domain_config_to_volume(key, yaml_content)
    except Exception as exc:
        raise HTTPException(500, detail=f"Failed to save domain config to the volume: {exc}")
    _yaml_cache.clear()   # so the new config shows in the selector immediately
    sub_total = sum(len(d["subdomains"]) for d in domains.values())
    return {
        "key": key,
        "name": key.replace("domain_config_", "").replace("_", " ").title(),
        "domain_count": len(domains), "subdomain_count": sub_total,
        "path": vol_path, "source": "volume",
        "domains": [{"key": k, "name": v["name"], "subdomains": list(v["subdomains"].keys())}
                    for k, v in domains.items()],
    }


class OntologyApplyItem(BaseModel):
    entity_type: str
    source_tables: Union[list[str], str]
    source_columns: Optional[list[str]] = None
    entity_role: Optional[str] = None


class OntologyApplyBody(BaseModel):
    selections: list[OntologyApplyItem]


def _build_ontology_tag_ddl(
    selections: Optional[list] = None,
    identifiers: Optional[list[str]] = None,
) -> list[str]:
    """Build ontology tag DDL statements without executing them.

    Returns a list of ALTER TABLE ... SET TAGS SQL strings.
    """
    wh_id = os.environ.get("WAREHOUSE_ID", "")
    if not wh_id:
        raise HTTPException(500, detail="WAREHOUSE_ID not configured")
    ent_tbl = fq("ontology_entities")
    cp_tbl = fq("ontology_column_properties")
    tkb_tbl = fq("table_knowledge_base")
    rel_tbl = fq("ontology_relationships")
    stmts: list[str] = []

    allowed_pairs: Optional[set] = None
    allowed_tables: Optional[set] = None
    if selections:
        allowed_pairs = set()
        allowed_tables = set()
        for sel in selections:
            et = sel.get("entity_type", "") if isinstance(sel, dict) else getattr(sel, "entity_type", "")
            tbls = sel.get("source_tables", []) if isinstance(sel, dict) else getattr(sel, "source_tables", [])
            if isinstance(tbls, str):
                tbls = [tbls]
            for t in tbls:
                allowed_pairs.add((et.strip(), t.strip()))
                allowed_tables.add(t.strip())
    if identifiers:
        id_set = {t.strip() for t in identifiers}
        if allowed_tables is not None:
            allowed_tables &= id_set
        else:
            allowed_tables = id_set

    try:
        ent_q = f"""
            SELECT e.entity_type, e.confidence, e.source_tables, e.entity_role,
                   COALESCE(e.attributes['granularity'], 'table') AS granularity
            FROM {ent_tbl} e
            WHERE e.confidence >= 0.5
        """
        entities = execute_sql(ent_q, warehouse_id=wh_id, timeout=60)
    except Exception as e:
        raise HTTPException(404, detail=f"ontology_entities not found: {e}")

    try:
        tkb = execute_sql(f"SELECT table_name, domain FROM {tkb_tbl}", warehouse_id=wh_id, timeout=30)
        tkb_domain = {r["table_name"]: (r.get("domain") or "") for r in tkb}
    except Exception:
        tkb_domain = {}

    seen_tables: dict[str, dict] = {}
    for e in entities:
        tables = e.get("source_tables") or []
        if isinstance(tables, str):
            try:
                tables = json.loads(tables) if tables.startswith("[") else [tables]
            except Exception:
                tables = [tables]
        et = (e.get("entity_type") or "").strip()
        conf = e.get("confidence")
        role = (e.get("entity_role") or "primary").strip()
        gran = (e.get("granularity") or "table").strip()
        if not et or gran != "table" or role != "primary":
            continue
        for tbl in tables:
            if not tbl or not isinstance(tbl, str):
                continue
            tbl = tbl.strip()
            if allowed_pairs is not None and (et, tbl) not in allowed_pairs:
                continue
            if allowed_tables is not None and tbl not in allowed_tables:
                continue
            domain = tkb_domain.get(tbl, "")
            prev = seen_tables.get(tbl)
            conf_f = float(conf or 0)
            if prev:
                if et not in prev["entity_type"]:
                    prev["entity_type"] = prev["entity_type"] + "," + et
                prev["conf_max"] = max(prev.get("conf_max", 0), conf_f)
                if domain:
                    prev["domain"] = domain
            else:
                seen_tables[tbl] = {"entity_type": et, "conf_max": conf_f, "domain": domain}

    for tbl, vals in seen_tables.items():
        if not _SAFE_IDENT_RE.match(tbl.replace(".", "x")):
            continue
        conf_str = str(round(vals.get("conf_max", 0), 2))
        tags = [f"'ontology_entity_type' = '{_esc_sql(vals['entity_type'])}'"]
        tags.append(f"'ontology_confidence' = '{conf_str}'")
        if vals.get("domain"):
            tags.append(f"'ontology_domain' = '{_esc_sql(vals['domain'])}'")
        stmts.append(f"ALTER TABLE {tbl} SET TAGS ({', '.join(tags)});")

    try:
        cp_q = f"""
            SELECT table_name, column_name, property_role, confidence, linked_entity_type
            FROM {cp_tbl}
            WHERE confidence >= 0.5
        """
        props = execute_sql(cp_q, warehouse_id=wh_id, timeout=60)
    except Exception:
        props = []

    try:
        rels = execute_sql(
            f"SELECT evidence_table, evidence_column, relationship_name FROM {rel_tbl}",
            warehouse_id=wh_id, timeout=30,
        )
        rel_edge = {(r.get("evidence_table"), r.get("evidence_column")): (r.get("relationship_name") or "") for r in rels}
    except Exception:
        rel_edge = {}

    for p in props:
        tbl = (p.get("table_name") or "").strip()
        col = (p.get("column_name") or "").strip()
        role = (p.get("property_role") or "").strip()
        linked = (p.get("linked_entity_type") or "").strip()
        conf = p.get("confidence")
        conf_str = str(round(float(conf), 2)) if conf is not None else "0"
        if not tbl or not col or not _SAFE_IDENT_RE.match(tbl.replace(".", "x")):
            continue
        if allowed_tables is not None and tbl not in allowed_tables:
            continue
        col_safe = col.replace("`", "")
        edge = rel_edge.get((tbl, col), "")
        tags = [f"'ontology_property_role' = '{_esc_sql(role)}'"]
        tags.append(f"'ontology_confidence' = '{conf_str}'")
        if edge:
            tags.append(f"'ontology_edge' = '{_esc_sql(edge)}'")
        if linked:
            tags.append(f"'ontology_linked_entity' = '{_esc_sql(linked)}'")
        stmts.append(f"ALTER TABLE {tbl} ALTER COLUMN `{col_safe}` SET TAGS ({', '.join(tags)});")

    return stmts


def _apply_ontology_tags_from_tables(
    selections: Optional[list] = None,
) -> dict:
    """Read ontology_entities and ontology_column_properties, apply ontology_* UC tags to tables/columns.

    Delegates DDL building to _build_ontology_tag_ddl, then executes via
    _execute_stmts_batched (column-level ALTERs are batched per table).
    """
    stmts = _build_ontology_tag_ddl(selections=selections)

    def _extract_table(sql):
        return sql.split("ALTER TABLE", 1)[-1].split("SET TAGS")[0].split("ALTER COLUMN")[0].strip()

    table_stmts = [s for s in stmts if "ALTER COLUMN" not in s.upper()]
    col_stmts = [s for s in stmts if "ALTER COLUMN" in s.upper()]

    t_applied, t_errors = _execute_stmts_batched(table_stmts, batch=False, timeout=30)
    c_applied, c_errors = _execute_stmts_batched(col_stmts, batch=True, timeout=30)

    t_err_set = {e["statement"][:80] for e in t_errors}
    table_results = [
        {"table": _extract_table(s), "ok": s.rstrip(";").strip()[:80] not in t_err_set}
        for s in table_stmts if s.rstrip(";").strip()
    ]
    col_results = (
        [{"table": t, "ok": True} for t in ["batched"] * c_applied]
        + [{"table": e.get("statement", "")[:60], "ok": False, "error": e["error"]} for e in c_errors]
    )

    t_ok = sum(1 for r in table_results if r["ok"])
    c_ok = c_applied
    summary = {
        "tables_tagged": t_ok,
        "tables_failed": len(table_results) - t_ok,
        "columns_tagged": c_ok,
        "columns_failed": len(c_errors),
    }
    return {
        "summary": summary,
        "table_results": table_results,
        "column_results": col_results,
        "results": table_results,
    }


@app.post("/api/ontology/apply-tags")
def ontology_apply_tags(body: Optional[OntologyApplyBody] = Body(default=None)):
    """Apply ontology_* namespaced UC tags from ontology_entities and ontology_column_properties.
    Reads from ontology tables and applies: ontology_entity_type, ontology_domain, ontology_confidence
    at table level; ontology_property_role, ontology_edge, ontology_linked_entity, ontology_confidence
    at column level. Returns a summary of tags applied."""
    sels = None
    if body and body.selections:
        sels = [s.model_dump() for s in body.selections]
    return _apply_ontology_tags_from_tables(selections=sels)


@app.post("/api/ontology/apply-all-tags")
def ontology_apply_all_tags():
    """Alias for apply-tags: read ontology tables and apply ontology.* namespaced UC tags."""
    return _apply_ontology_tags_from_tables()


@app.get("/api/ontology/export")
def export_ontology_jsonld(
    catalog: str = Query(..., description="Catalog name"),
    schema: str = Query(..., description="Schema name"),
    format: str = Query("jsonld", description="jsonld or jsonld_download"),
):
    """Export discovered ontology as JSON-LD from ontology_entities, ontology_column_properties, ontology_relationships."""
    if not _SAFE_IDENT_RE.match(catalog) or not _SAFE_IDENT_RE.match(schema):
        raise HTTPException(400, detail="Invalid catalog or schema")
    wh_id = os.environ.get("WAREHOUSE_ID", "")
    if not wh_id:
        raise HTTPException(500, detail="WAREHOUSE_ID not configured")
    base = f"`{catalog}`.`{schema}`"

    entities_rows = []
    rels_rows = []
    try:
        entities_rows = execute_sql(f"SELECT * FROM {base}.`ontology_entities`", warehouse_id=wh_id, timeout=60)
    except HTTPException as he:
        if he.status_code == 404:
            pass
        else:
            raise
    except Exception:
        pass

    try:
        rels_rows = execute_sql(f"SELECT * FROM {base}.`ontology_relationships`", warehouse_id=wh_id, timeout=60)
    except HTTPException as he:
        if he.status_code == 404:
            pass
        else:
            raise
    except Exception:
        pass

    col_props_rows = []
    try:
        col_props_rows = execute_sql(
            f"SELECT * FROM {base}.`ontology_column_properties`",
            warehouse_id=wh_id, timeout=60,
        )
    except Exception:
        pass

    _SCHEMA_ORG_TYPE_MAP = {
        "Person": "schema:Person",
        "Organization": "schema:Organization",
        "Product": "schema:Product",
        "Event": "schema:Event",
        "Location": "schema:Place",
        "Patient": "schema:Patient",
        "Document": "schema:DigitalDocument",
    }

    context = {
        "schema": "https://schema.org/",
        "ontology": "urn:dbxmetagen:ontology:",
        "entity_type": "ontology:entityType",
        "property_role": "ontology:propertyRole",
        "confidence": "ontology:confidence",
        "source_tables": "ontology:sourceTables",
    }
    graph = []
    for e in entities_rows:
        et = e.get("entity_type") or ""
        if not et:
            continue
        src_tables = e.get("source_tables") or []
        if isinstance(src_tables, str):
            src_tables = [src_tables] if src_tables else []
        schema_type = _SCHEMA_ORG_TYPE_MAP.get(et, "schema:Thing")
        node = {
            "@id": f"ontology:Entity/{et}",
            "@type": schema_type,
            "entity_type": et,
            "schema:name": et,
            "confidence": e.get("confidence"),
            "source_tables": src_tables,
        }
        graph.append(node)

    for r in rels_rows:
        src = r.get("src_entity_type") or ""
        dst = r.get("dst_entity_type") or ""
        name = r.get("relationship_name") or "references"
        rel_id = f"{src}_{name}_{dst}"
        graph.append({
            "@id": f"ontology:Relationship/{rel_id}",
            "@type": "ontology:Relationship",
            "ontology:from": {"@id": f"ontology:Entity/{src}"},
            "ontology:to": {"@id": f"ontology:Entity/{dst}"},
            "ontology:relationshipName": name,
        })

    for cp in col_props_rows:
        entity = cp.get("owning_entity_type") or ""
        col = cp.get("column_name") or ""
        tbl = cp.get("table_name") or ""
        if not entity or not col:
            continue
        prop_id = f"{tbl}.{col}".replace("`", "")
        graph.append({
            "@id": f"ontology:Property/{prop_id}",
            "@type": "ontology:ColumnProperty",
            "ontology:owningEntity": {"@id": f"ontology:Entity/{entity}"},
            "ontology:columnName": col,
            "ontology:tableName": tbl,
            "property_role": cp.get("property_role"),
            "confidence": cp.get("confidence"),
            "ontology:discoveryMethod": cp.get("discovery_method"),
        })

    result = {"@context": context, "@graph": graph}
    if format == "jsonld_download":
        body = json.dumps(result, indent=2)
        return StreamingResponse(
            iter([body]),
            media_type="application/ld+json",
            headers={"Content-Disposition": "attachment; filename=ontology.jsonld"},
        )
    return JSONResponse(content=result)


@cached(_yaml_cache, key=lambda: "entity_type_options", lock=_yaml_lock)
def _entity_type_options_cached() -> list[str]:
    bd = _find_bundle_dir()
    if not bd:
        return []
    types = set()
    for fname in os.listdir(bd):
        if not fname.endswith(".yaml"):
            continue
        try:
            with open(os.path.join(bd, fname), "r") as f:
                raw = yaml.safe_load(f)
            defs = raw.get("ontology", {}).get("entities", {}).get("definitions", {})
            types.update(defs.keys())
        except Exception:
            pass
    return sorted(types)


@app.get("/api/ontology/entity-type-options")
def get_entity_type_options():
    """Return deduplicated entity type names from all ontology bundle YAMLs. Cached 300s."""
    return _entity_type_options_cached()


class UpdateEntityTypeBody(BaseModel):
    entity_id: str
    new_entity_type: str


@app.post("/api/ontology/update-entity-type")
def update_entity_type(body: UpdateEntityTypeBody):
    """Update the entity_type for a specific ontology entity row."""
    eid = body.entity_id.replace("'", "''")
    new_val = body.new_entity_type.strip().replace("'", "''")
    if not new_val:
        raise HTTPException(400, detail="new_entity_type must not be empty")
    execute_sql(
        f"UPDATE {fq('ontology_entities')} SET entity_type = '{new_val}' "
        f"WHERE entity_id = '{eid}'"
    )
    return {"updated": True, "entity_id": body.entity_id, "new_entity_type": body.new_entity_type}


class SetRecommendedEntityBody(BaseModel):
    table_name: str
    entity_type: str
    entity_role: str = "primary"


@app.post("/api/ontology/set-recommended-entity")
def set_recommended_entity(body: SetRecommendedEntityBody):
    """Insert a steward override entity and optionally demote previous primary."""
    import uuid as _u
    ent_tbl = fq("ontology_entities")
    tbl_clean = body.table_name.strip()
    et = body.entity_type.strip()
    if not tbl_clean or not et:
        raise HTTPException(400, "table_name and entity_type required")
    if body.entity_role == "primary":
        try:
            execute_sql(f"""
                UPDATE {ent_tbl}
                SET entity_role = 'referenced', updated_at = current_timestamp()
                WHERE entity_role = 'primary'
                  AND EXISTS(source_tables, t -> t = '{tbl_clean}')
            """, timeout=30)
        except Exception as e:
            logger.warning("Failed to demote previous primary for %s: %s", tbl_clean, e)
    eid = str(_u.uuid4())
    try:
        execute_sql(f"""
            INSERT INTO {ent_tbl}
            (entity_id, entity_name, entity_type, source_tables, source_columns,
             confidence, discovery_confidence, entity_role, is_canonical, auto_discovered,
             validated, validation_notes, created_at, updated_at)
            VALUES ('{eid}', '{et}', '{et}', ARRAY('{tbl_clean}'), ARRAY(),
                    1.0, 1.0, '{body.entity_role}', false, false,
                    true, 'Steward override', current_timestamp(), current_timestamp())
        """, timeout=30)
    except Exception as e:
        raise HTTPException(500, f"Insert failed: {e}")
    return {"ok": True, "entity_id": eid, "entity_type": et}


class UpdateColumnPropertyBody(BaseModel):
    property_id: str
    property_role: str
    linked_entity_type: Optional[str] = None


@app.post("/api/ontology/update-column-property")
def update_column_property(body: UpdateColumnPropertyBody):
    """Upsert property_role (and optionally linked_entity_type) on a column property row."""
    cp_tbl = fq("ontology_column_properties")
    pid = body.property_id.replace("'", "''")
    role = body.property_role.replace("'", "''")
    linked = body.linked_entity_type
    sets = [f"property_role = '{role}'", "updated_at = current_timestamp()"]
    if linked is not None:
        sets.append(f"linked_entity_type = '{linked.replace(chr(39), chr(39)*2)}'")
    try:
        execute_sql(f"UPDATE {cp_tbl} SET {', '.join(sets)} WHERE property_id = '{pid}'", timeout=30)
        return {"ok": True}
    except Exception as e:
        raise HTTPException(500, str(e))


class ApplyPropertyTagsBody(BaseModel):
    items: list[dict]


@app.post("/api/ontology/apply-property-tags")
def apply_property_tags(body: ApplyPropertyTagsBody):
    """Apply property_role tags to columns via ALTER TABLE ALTER COLUMN SET TAGS (batched per table)."""
    stmts: list[str] = []
    stmt_meta: list[dict] = []
    for item in body.items:
        tbl = (item.get("table_name") or "").strip()
        col = (item.get("column_name") or "").strip()
        role = (item.get("property_role") or "").strip()
        if not (tbl and col and role):
            continue
        col_safe = col.replace("`", "")
        linked = (item.get("linked_entity_type") or "").strip()
        tags = [f"'property_role' = '{role}'"]
        if linked:
            tags.append(f"'linked_entity_type' = '{linked}'")
        sql = f"ALTER TABLE {tbl} ALTER COLUMN `{col_safe}` SET TAGS ({', '.join(tags)})"
        stmts.append(sql)
        stmt_meta.append({"table": tbl, "column": col, "sql": sql})

    applied, errors = _execute_stmts_batched(stmts, batch=True, timeout=30)
    err_prefixes = {e["statement"][:80] for e in errors}
    results = []
    for meta in stmt_meta:
        prefix = meta["sql"].rstrip(";").strip()[:80]
        if prefix in err_prefixes:
            err = next((e for e in errors if e["statement"][:80] == prefix), {})
            results.append({"table": meta["table"], "column": meta["column"], "ok": False, "sql": meta["sql"], "error": err.get("error", "batch failed")})
        else:
            results.append({"table": meta["table"], "column": meta["column"], "ok": True, "sql": meta["sql"]})

    # --- Knowledge base write-back ---
    col_kb = fq("column_knowledge_base")
    role_lookup = {(item.get("table_name", "").strip(), item.get("column_name", "").strip()): item.get("property_role", "").strip() for item in body.items}
    for r in results:
        if not r.get("ok"):
            continue
        role_val = role_lookup.get((r["table"], r["column"]), "")
        if not role_val:
            continue
        try:
            _ensure_column(col_kb, "property_role")
            col_safe = r["column"].replace("'", "''")
            execute_sql(
                f"UPDATE {col_kb} SET property_role = '{role_val.replace(chr(39), chr(39)*2)}', "
                f"updated_at = current_timestamp() "
                f"WHERE table_name = '{r['table']}' AND column_name = '{col_safe}'",
                timeout=15,
            )
        except Exception as e:
            logger.warning("KB write-back (property_role) failed for %s.%s: %s", r.get("table"), r.get("column"), e)

    return {"results": results}


@app.get("/api/ontology/override-stats")
def get_override_stats(
    catalog: Optional[str] = Query(None),
    schema: Optional[str] = Query(None),
    bundle: str = Query("general", description="Ontology bundle key"),
):
    """Track steward overrides and suggest bundle refinements from override patterns."""
    cp_tbl = fq("ontology_column_properties")
    ent_tbl = fq("ontology_entities")
    where_cp = "1=1"
    where_ent = "entity_role = 'primary' AND source_tables IS NOT NULL AND SIZE(source_tables) > 0"
    if catalog and schema and _SAFE_IDENT_RE.match(catalog) and _SAFE_IDENT_RE.match(schema):
        prefix = f"{catalog}.{schema}."
        where_ent = f"{where_ent} AND EXISTS(source_tables, t -> t LIKE '{_esc_sql(prefix)}%')"
        where_cp = f"table_name LIKE '{_esc_sql(prefix)}%'"

    try:
        cp_cols = execute_sql(f"DESCRIBE TABLE {cp_tbl}", timeout=10)
        has_dm = any(c.get("col_name") == "discovery_method" for c in cp_cols)
    except Exception:
        has_dm = False

    cp_rows = []
    try:
        cols = "table_name, column_name, property_role, owning_entity_type, property_name" + (", discovery_method" if has_dm else "")
        cp_rows = execute_sql(f"SELECT {cols} FROM {cp_tbl} WHERE {where_cp}", timeout=30)
    except Exception as e:
        logger.debug("override-stats cp failed: %s", e)

    path = _resolve_bundle_path_local(bundle)
    bundle_role_by_entity_col = {}
    if os.path.exists(path):
        try:
            with open(path, "r") as f:
                raw = yaml.safe_load(f)
            defs = raw.get("ontology", {}).get("entities", {}).get("definitions", {})
            for ename, espec in (defs or {}).items():
                for pname, pval in (espec.get("properties") or {}).items():
                    role = pval.get("role", "")
                    for attr in (pval.get("typical_attributes") or []):
                        bundle_role_by_entity_col[(ename, str(attr).lower())] = role
        except Exception as e:
            logger.debug("override-stats bundle load failed: %s", e)

    overrides = []
    for r in cp_rows:
        dm = r.get("discovery_method") or ""
        if "bundle" not in dm.lower() and dm != "bundle_match":
            continue
        et = r.get("owning_entity_type")
        col = (r.get("column_name") or "").lower()
        current_role = (r.get("property_role") or "").strip()
        bundle_role = bundle_role_by_entity_col.get((et, col)) if et else None
        if bundle_role and current_role and current_role != bundle_role:
            overrides.append({
                "entity_type": et,
                "column_name": r.get("column_name"),
                "original_role": bundle_role,
                "overridden_to": current_role,
                "property_name": r.get("property_name"),
            })

    patterns = []
    pattern_key_counts = {}
    for o in overrides:
        col = o["column_name"] or ""
        pattern = "*_date" if col.endswith("_date") else ("*_id" if col.endswith("_id") else col)
        key = (o["entity_type"], pattern, o["original_role"], o["overridden_to"])
        pattern_key_counts[key] = pattern_key_counts.get(key, 0) + 1

    for (et, pat, orig, over), cnt in pattern_key_counts.items():
        patterns.append({
            "entity_type": et,
            "column_pattern": pat,
            "original_role": orig,
            "overridden_to": over,
            "count": cnt,
            "suggestion": f"Consider adding '{pat}' to {et}.properties with role '{over}'",
        })

    suggested = []
    prop_overrides = {}
    for o in overrides:
        prop = o.get("property_name") or o["column_name"]
        key = (o["entity_type"], prop, o["overridden_to"])
        prop_overrides[key] = prop_overrides.get(key, 0) + 1
    for (entity, prop, role), cnt in sorted(prop_overrides.items(), key=lambda x: -x[1]):
        suggested.append({
            "entity": entity,
            "property": prop,
            "suggested_role": role,
            "evidence_count": cnt,
            "suggestion_id": f"{entity}|{prop}|{role}",
        })

    return {
        "override_count": len(overrides),
        "patterns": patterns,
        "suggested_bundle_updates": suggested,
    }


class ApplySuggestionsBody(BaseModel):
    suggestion_ids: list[str]


@app.post("/api/ontology/apply-suggestions")
def apply_suggestions(body: ApplySuggestionsBody):
    """Apply suggested property_role updates to ontology_column_properties."""
    cp_tbl = fq("ontology_column_properties")
    applied = 0
    for sid in body.suggestion_ids or []:
        parts = sid.split("|")
        if len(parts) != 3:
            continue
        entity, property_name, role = parts[0], parts[1], parts[2]
        entity_esc = entity.replace("'", "''")
        prop_esc = property_name.replace("'", "''")
        role_esc = role.replace("'", "''")
        try:
            execute_sql(
                f"UPDATE {cp_tbl} SET property_role = '{role_esc}', updated_at = current_timestamp() "
                f"WHERE owning_entity_type = '{entity_esc}' AND (property_name = '{prop_esc}' OR column_name = '{prop_esc}')",
                timeout=30,
            )
            applied += 1
        except Exception as e:
            logger.warning("apply-suggestions failed for %s: %s", sid, e)
    return {"applied": applied, "suggestion_ids": body.suggestion_ids}


class SetReviewStatusBody(BaseModel):
    table_name: str
    review_status: str


@app.post("/api/ontology/set-review-status")
def set_review_status(body: SetReviewStatusBody):
    """Set review_status on a table in table_knowledge_base."""
    tbl_kb = fq("table_knowledge_base")
    valid = {"unreviewed", "in_review", "approved"}
    if body.review_status not in valid:
        raise HTTPException(400, f"review_status must be one of {valid}")
    tname = body.table_name.strip()
    status = body.review_status
    try:
        cols = execute_sql(f"DESCRIBE TABLE {tbl_kb}", timeout=15)
        if not any(r.get("col_name") == "review_status" for r in cols):
            execute_sql(f"ALTER TABLE {tbl_kb} ADD COLUMN review_status STRING", timeout=15)
    except Exception:
        pass
    try:
        execute_sql(f"""
            UPDATE {tbl_kb}
            SET review_status = '{status}', updated_at = current_timestamp()
            WHERE table_name = '{tname}'
        """, timeout=30)
        return {"ok": True}
    except Exception as e:
        raise HTTPException(500, str(e))


class FKApplyPredictionItem(BaseModel):
    src_table: str
    src_column: str
    dst_table: str
    dst_column: str


class FKApplyPredictionsBody(BaseModel):
    predictions: list[FKApplyPredictionItem]


@app.post("/api/analytics/fk-apply-from-predictions")
def fk_apply_from_predictions(body: FKApplyPredictionsBody):
    """Generate and execute FK constraint DDL from prediction data."""
    results = []
    for p in body.predictions:
        src_short = p.src_column.split(".")[-1] if "." in p.src_column else p.src_column
        dst_short = p.dst_column.split(".")[-1] if "." in p.dst_column else p.dst_column
        constraint = f"fk_{src_short}_{dst_short}"
        ddl = f"ALTER TABLE {p.src_table} ADD CONSTRAINT {constraint} FOREIGN KEY ({src_short}) REFERENCES {p.dst_table}({dst_short})"
        try:
            execute_sql(ddl, timeout=60)
            results.append({"ddl": ddl, "ok": True})
        except Exception as e:
            err = str(e)
            if "PERMISSION_DENIED" in err and "MANAGE" in err:
                err += " [Hint: Try 'Apply as Tags' instead -- it only requires APPLY_TAG permission.]"
            results.append({"ddl": ddl, "ok": False, "error": err})
    return {"results": results}


@app.post("/api/analytics/fk-generate-sql")
def fk_generate_sql(body: FKApplyPredictionsBody):
    """Generate FK constraint DDL statements without executing them."""
    statements = []
    for p in body.predictions:
        src_short = p.src_column.split(".")[-1] if "." in p.src_column else p.src_column
        dst_short = p.dst_column.split(".")[-1] if "." in p.dst_column else p.dst_column
        constraint = f"fk_{src_short}_{dst_short}"
        statements.append(
            f"ALTER TABLE {p.src_table} ADD CONSTRAINT {constraint} "
            f"FOREIGN KEY ({src_short}) REFERENCES {p.dst_table}({dst_short});"
        )
    return {"sql": "\n".join(statements), "count": len(statements)}


@app.post("/api/analytics/fk-apply-as-tags")
def fk_apply_as_tags(body: FKApplyPredictionsBody):
    """Apply FK relationships as column tags (requires APPLY_TAG, not MANAGE).

    Sets a tag like: ALTER TABLE <src_table> ALTER COLUMN <col> SET TAGS ('fk_references' = '<dst_table>.<col>')
    Batches column-level ALTERs per table via _execute_stmts_batched.
    """
    stmts: list[str] = []
    for p in body.predictions:
        src_col = p.src_column.split(".")[-1] if "." in p.src_column else p.src_column
        dst_col = p.dst_column.split(".")[-1] if "." in p.dst_column else p.dst_column
        tag_val = f"{p.dst_table}.{dst_col}"
        stmts.append(f"ALTER TABLE {p.src_table} ALTER COLUMN `{src_col}` SET TAGS ('fk_references' = '{tag_val}')")

    applied, errors = _execute_stmts_batched(stmts, batch=True, timeout=60)
    err_prefixes = {e["statement"][:80] for e in errors}
    results = []
    for sql in stmts:
        prefix = sql.rstrip(";").strip()[:80]
        if prefix in err_prefixes:
            err = next((e for e in errors if e["statement"][:80] == prefix), {})
            results.append({"sql": sql, "ok": False, "error": err.get("error", "batch failed")})
        else:
            results.append({"sql": sql, "ok": True})
    return {"results": results}


@app.get("/api/ontology/metrics")
def get_ontology_metrics():
    """Return computed ontology health metrics from ontology_metrics table."""
    q = f"""
        SELECT metric_name, description, sql_definition as value, updated_at
        FROM {fq('ontology_metrics')}
        WHERE aggregation_type = 'COMPUTED'
        ORDER BY metric_name
    """
    try:
        return execute_sql(q)
    except HTTPException as e:
        if e.status_code == 404:
            return []
        raise


# ---------------------------------------------------------------------------
# Ontology Builder
# ---------------------------------------------------------------------------


class _OntologyBuilderSuggestReq(BaseModel):
    tables: list[str] = []
    domain: str = ""
    existing_entities: list[str] = []
    include_column_metadata: bool = False
    model_endpoint: str = _LLM_MODEL


class _OntologyBuilderSuggestRelsReq(BaseModel):
    entities: list[str] = []
    tables: list[str] = []
    domain: str = ""
    include_column_metadata: bool = False
    model_endpoint: str = _LLM_MODEL


class _OntologyBuilderSuggestPropsReq(BaseModel):
    entity_name: str
    entity_description: str = ""
    tables: list[str] = []
    existing_properties: list[str] = []
    include_column_metadata: bool = False
    model_endpoint: str = _LLM_MODEL


def _fetch_column_context(tables: list[str], max_tables: int = 20, max_cols: int = 30) -> str:
    """Fetch column names/types/comments from column_knowledge_base for LLM context."""
    if not tables:
        return ""
    try:
        safe_tables = [t for t in tables[:max_tables] if _SAFE_IDENT_RE.match(t.replace(".", "x"))]
        if not safe_tables:
            return ""
        in_clause = ", ".join(f"'{t}'" for t in safe_tables)
        q = (
            f"SELECT table_name, column_name, data_type, comment "
            f"FROM {fq('column_knowledge_base')} "
            f"WHERE table_name IN ({in_clause}) "
            f"ORDER BY table_name, ordinal_position "
            f"LIMIT {max_tables * max_cols}"
        )
        rows = execute_sql(q)
        if not rows:
            return ""
        lines = []
        cur_table = None
        for r in rows:
            tn = r.get("table_name", "")
            if tn != cur_table:
                cur_table = tn
                lines.append(f"\nTable: {tn}")
            col = r.get("column_name", "")
            dt = r.get("data_type", "")
            cmt = r.get("comment", "") or ""
            lines.append(f"  - {col} ({dt}){': ' + cmt if cmt else ''}")
        return "\n".join(lines)
    except Exception:
        return ""


def _strip_llm_fences(text: str) -> str:
    text = text.strip()
    if text.startswith("```"):
        text = text.split("\n", 1)[1] if "\n" in text else text[3:]
        text = text.rsplit("```", 1)[0]
    return text.strip()


def _extract_json_object(text: str) -> dict:
    """Parse a JSON OBJECT from an LLM text response, tolerating ``` fences and surrounding
    prose. Used where the model is asked to return JSON but the endpoint doesn't support a
    structured responseFormat. Returns {} when nothing parseable is found."""
    if not text:
        return {}
    t = _strip_llm_fences(str(text))
    try:
        v = json.loads(t)
        return v if isinstance(v, dict) else {}
    except Exception:
        pass
    start, end = t.find("{"), t.rfind("}")
    if start != -1 and end > start:
        try:
            v = json.loads(t[start : end + 1])
            return v if isinstance(v, dict) else {}
        except Exception:
            return {}
    return {}


def _builder_yaml_to_state(raw: dict) -> dict:
    """Convert a parsed bundle YAML dict into the builder's JSON state format."""
    meta_raw = raw.get("metadata", {})
    ont = raw.get("ontology", {})
    state = {
        "metadata": {
            "name": meta_raw.get("name", ""),
            "version": str(meta_raw.get("version", "1.0")),
            "format_version": str(meta_raw.get("format_version", "2.0")),
            "industry": meta_raw.get("industry", ""),
            "description": meta_raw.get("description", ""),
        },
        "entities": {},
        "edge_catalog": {},
        "property_roles": ont.get("property_roles", {}),
        "domains": [],
        "domain_entity_affinity": ont.get("domain_entity_affinity", {}),
    }
    for ename, edef in (ont.get("entities", {}).get("definitions", {}) or {}).items():
        if not isinstance(edef, dict):
            continue
        props = {}
        for pn, pv in (edef.get("properties") or {}).items():
            if not isinstance(pv, dict):
                continue
            props[pn] = {
                "kind": pv.get("kind", "data_property"),
                "role": pv.get("role", "dimension"),
                "typical_attributes": pv.get("typical_attributes", []),
            }
            if pv.get("edge"):
                props[pn]["edge"] = pv["edge"]
            if pv.get("target_entity"):
                props[pn]["target_entity"] = pv["target_entity"]
        rels = {}
        for rn, rv in (edef.get("relationships") or {}).items():
            if isinstance(rv, dict):
                rels[rn] = {"target": rv.get("target", ""), "cardinality": rv.get("cardinality", "")}
        state["entities"][ename] = {
            "description": edef.get("description", ""),
            "uri": edef.get("uri", ""),
            "source_ontology": edef.get("source_ontology", ""),
            "keywords": edef.get("keywords", []),
            "typical_attributes": edef.get("typical_attributes", []),
            "properties": props,
            "relationships": rels,
        }
    for en, ev in (ont.get("edge_catalog") or {}).items():
        if not isinstance(ev, dict):
            continue
        state["edge_catalog"][en] = {
            "inverse": ev.get("inverse", ""),
            "symmetric": bool(ev.get("symmetric", False)),
            "category": ev.get("category", "business"),
            "domain": ev.get("domain", ""),
            "range": ev.get("range", ""),
        }
    for dk, dv in (raw.get("domains") or {}).items():
        if isinstance(dv, dict):
            subs = []
            for sk, sv in (dv.get("subdomains") or {}).items():
                if isinstance(sv, dict):
                    subs.append({
                        "name": sv.get("name", sk),
                        "description": sv.get("description", ""),
                        "keywords": sv.get("keywords", []),
                    })
            state["domains"].append({
                "name": dv.get("name", dk),
                "description": dv.get("description", ""),
                "keywords": dv.get("keywords", []),
                "subdomains": subs,
            })
    return state


def _state_to_yaml_dict(state: dict) -> dict:
    """Convert builder state JSON to a dict suitable for yaml.dump as a bundle YAML."""
    meta = state.get("metadata", {})
    out = {
        "metadata": {
            "name": meta.get("name", "Custom Ontology"),
            "version": str(meta.get("version", "1.0")),
            "format_version": "2.0",
            "industry": meta.get("industry", "general"),
            "description": meta.get("description", ""),
        },
        "ontology": {
            "version": str(meta.get("version", "1.0")),
            "name": meta.get("name", "Custom Ontology"),
            "description": meta.get("description", ""),
        },
    }
    if state.get("property_roles"):
        out["ontology"]["property_roles"] = state["property_roles"]
    if state.get("edge_catalog"):
        ec = {}
        for en, ev in state["edge_catalog"].items():
            entry = {"symmetric": bool(ev.get("symmetric", False)), "category": ev.get("category", "business")}
            if ev.get("inverse"):
                entry["inverse"] = ev["inverse"]
            if ev.get("domain"):
                entry["domain"] = ev["domain"]
            if ev.get("range"):
                entry["range"] = ev["range"]
            ec[en] = entry
        out["ontology"]["edge_catalog"] = ec
    entities_block = {"auto_discover": True, "discovery_confidence_threshold": 0.4, "definitions": {}}
    for ename, edef in (state.get("entities") or {}).items():
        ed = {}
        if edef.get("description"):
            ed["description"] = edef["description"]
        if edef.get("uri"):
            ed["uri"] = edef["uri"]
        if edef.get("source_ontology"):
            ed["source_ontology"] = edef["source_ontology"]
        if edef.get("keywords"):
            ed["keywords"] = edef["keywords"]
        if edef.get("typical_attributes"):
            ed["typical_attributes"] = edef["typical_attributes"]
        if edef.get("properties"):
            props = {}
            for pn, pv in edef["properties"].items():
                p = {"kind": pv.get("kind", "data_property"), "role": pv.get("role", "dimension")}
                if pv.get("typical_attributes"):
                    p["typical_attributes"] = pv["typical_attributes"]
                if pv.get("edge"):
                    p["edge"] = pv["edge"]
                if pv.get("target_entity"):
                    p["target_entity"] = pv["target_entity"]
                props[pn] = p
            ed["properties"] = props
        if edef.get("relationships"):
            ed["relationships"] = edef["relationships"]
        entities_block["definitions"][ename] = ed
    out["ontology"]["entities"] = entities_block
    if state.get("domain_entity_affinity"):
        out["ontology"]["domain_entity_affinity"] = state["domain_entity_affinity"]
    if state.get("domains"):
        doms = {}
        for d in state["domains"]:
            key = (d.get("name") or "unnamed").lower().replace(" ", "_")
            entry = {"name": d.get("name", "")}
            if d.get("description"):
                entry["description"] = d["description"]
            if d.get("keywords"):
                entry["keywords"] = d["keywords"]
            if d.get("subdomains"):
                subs = {}
                for sd in d["subdomains"]:
                    sk = (sd.get("name") or "unnamed").lower().replace(" ", "_")
                    se = {"name": sd.get("name", "")}
                    if sd.get("description"):
                        se["description"] = sd["description"]
                    if sd.get("keywords"):
                        se["keywords"] = sd["keywords"]
                    subs[sk] = se
                entry["subdomains"] = subs
            doms[key] = entry
        out["domains"] = doms
    return out


@app.get("/api/ontology/builder/load/{bundle_key}")
def ontology_builder_load(bundle_key: str):
    """Load an existing bundle YAML into builder state JSON (Volume first, then local)."""
    raw = _load_bundle_from_volume(bundle_key)
    if raw is not None:
        state = _builder_yaml_to_state(raw)
        state["custom"] = True
        return state
    bd = _find_bundle_dir()
    if bd:
        path = _safe_bundle_path(bd, f"{bundle_key}.yaml")
        if path and os.path.isfile(path):
            with open(path, "r") as f:
                raw = yaml.safe_load(f)
            return _builder_yaml_to_state(raw or {})
    raise HTTPException(404, detail=f"Bundle '{bundle_key}' not found")


@app.post("/api/ontology/builder/save")
async def ontology_builder_save(request: Request):
    """Save builder state as a bundle YAML to UC Volume (persistent) and local cache."""
    state = await request.json()
    name = (state.get("metadata", {}).get("name") or "").strip()
    if not name:
        raise HTTPException(400, detail="Bundle name is required")
    bundle_key = re.sub(r"[^a-z0-9_]+", "_", name.lower()).strip("_")
    if not bundle_key:
        raise HTTPException(400, detail="Invalid bundle name")
    out = _state_to_yaml_dict(state)
    yaml_content = yaml.dump(out, default_flow_style=False, sort_keys=False, allow_unicode=True)

    try:
        vol_path = _save_bundle_to_volume(bundle_key, yaml_content)
    except Exception as e:
        logger.exception("Builder bundle volume persistence failed")
        raise HTTPException(
            500,
            detail=(
                f"Failed to save bundle to UC Volume ({_volume_bundle_prefix()}): {e}. "
                f"The app service principal likely lacks WRITE VOLUME on {CATALOG}.{SCHEMA}. "
                f"Re-run scripts/grant_app_permissions.sh (grants READ/WRITE VOLUME) or grant it manually."
            ),
        )

    bd = _find_bundle_dir()
    if bd:
        local_path = _safe_bundle_path(bd, f"{bundle_key}.yaml")
        if local_path:
            try:
                with open(local_path, "w") as f:
                    f.write(yaml_content)
            except Exception:
                pass

    _yaml_cache.clear()
    logger.info("Ontology builder saved bundle: %s -> %s", bundle_key, vol_path)
    return {"bundle_key": bundle_key, "path": vol_path, "custom": True}


@app.post("/api/ontology/builder/validate")
async def ontology_builder_validate(request: Request):
    """Validate builder state for referential integrity."""
    state = await request.json()
    warnings = []
    errors = []
    entities = state.get("entities", {})
    edge_catalog = state.get("edge_catalog", {})
    entity_names = set(entities.keys())

    if not entity_names:
        errors.append("No entities defined")

    for en, ev in edge_catalog.items():
        if ev.get("domain") and ev["domain"] not in entity_names:
            errors.append(f"Edge '{en}' domain '{ev['domain']}' is not a defined entity")
        if ev.get("range") and ev["range"] not in entity_names:
            errors.append(f"Edge '{en}' range '{ev['range']}' is not a defined entity")
        if not ev.get("inverse"):
            warnings.append(f"Edge '{en}' has no inverse defined")

    valid_roles = {"primary_key", "business_key", "object_property", "measure", "dimension",
                   "temporal", "geographic", "label", "audit", "derived", "composite_component"}
    for ename, edef in entities.items():
        for pn, pv in (edef.get("properties") or {}).items():
            if pv.get("role") and pv["role"] not in valid_roles:
                warnings.append(f"Entity '{ename}' property '{pn}' has unknown role '{pv['role']}'")
            if pv.get("target_entity") and pv["target_entity"] not in entity_names:
                errors.append(f"Entity '{ename}' property '{pn}' target_entity '{pv['target_entity']}' is not defined")
        if not edef.get("keywords"):
            warnings.append(f"Entity '{ename}' has no keywords (discovery will rely on LLM only)")

    return {"valid": len(errors) == 0, "errors": errors, "warnings": warnings}


@app.post("/api/ontology/builder/suggest")
def ontology_builder_suggest(req: _OntologyBuilderSuggestReq):
    """Use LLM to suggest entity types given tables and a domain."""
    from databricks_langchain import ChatDatabricks
    from dbxmetagen.llm_compat import chat_model

    table_context = ", ".join(req.tables[:20]) if req.tables else "no specific tables"
    existing = ", ".join(req.existing_entities) if req.existing_entities else "none"
    col_ctx = _fetch_column_context(req.tables) if req.include_column_metadata else ""
    col_section = f"\n\nColumn metadata from these tables:{col_ctx}" if col_ctx else ""

    prompt = f"""You are an ontology designer. Given the following context, suggest entity types for a data ontology.

Domain: {req.domain or 'general'}
Tables available: {table_context}{col_section}
Already defined entities (do not duplicate): {existing}

For each entity, provide:
- name: PascalCase entity type name (e.g. Patient, Transaction, Organization)
- description: One sentence describing what this entity represents
- keywords: 3-5 lowercase keywords for discovery
- typical_attributes: 3-5 column name patterns that commonly represent this entity

Return ONLY a JSON array of objects with these fields. Suggest 5-8 entities."""

    llm = chat_model(cls=ChatDatabricks, endpoint=req.model_endpoint, temperature=0.7, max_tokens=2048)
    response = llm.invoke(prompt)
    parsed = json.loads(_strip_llm_fences(response.content))
    if not isinstance(parsed, list):
        parsed = [parsed]
    existing_set = set(req.existing_entities)
    suggestions = [s for s in parsed if isinstance(s, dict) and s.get("name") and s["name"] not in existing_set]
    return {"suggestions": suggestions}


@app.post("/api/ontology/builder/suggest-relationships")
def ontology_builder_suggest_relationships(req: _OntologyBuilderSuggestRelsReq):
    """Use LLM to suggest relationships between existing entity types."""
    from databricks_langchain import ChatDatabricks
    from dbxmetagen.llm_compat import chat_model

    entity_list = ", ".join(req.entities)
    table_context = ", ".join(req.tables[:20]) if req.tables else "no specific tables"
    col_ctx = _fetch_column_context(req.tables) if req.include_column_metadata else ""
    col_section = f"\n\nColumn metadata from these tables:{col_ctx}" if col_ctx else ""

    prompt = f"""You are an ontology designer. Given these entity types, suggest relationships between them.

Domain: {req.domain or 'general'}
Entity types: {entity_list}
Tables available: {table_context}{col_section}

For each relationship, provide:
- name: snake_case relationship name (verb-based, e.g. placed_by, works_at, contains)
- inverse: the inverse relationship name
- source_entity: the source entity type
- target_entity: the target entity type
- category: one of structural, business, lineage, semantic
- symmetric: true or false
- reasoning: one sentence explaining why this relationship exists

Return ONLY a JSON array of objects. Suggest 4-8 relationships."""

    llm = chat_model(cls=ChatDatabricks, endpoint=req.model_endpoint, temperature=0.7, max_tokens=2048)
    response = llm.invoke(prompt)
    parsed = json.loads(_strip_llm_fences(response.content))
    if not isinstance(parsed, list):
        parsed = [parsed]
    entity_set = set(req.entities)
    suggestions = [s for s in parsed if isinstance(s, dict) and s.get("name")
                   and s.get("source_entity") in entity_set and s.get("target_entity") in entity_set]
    return {"suggestions": suggestions}


@app.post("/api/ontology/builder/suggest-properties")
def ontology_builder_suggest_properties(req: _OntologyBuilderSuggestPropsReq):
    """Use LLM to suggest properties for a specific entity type."""
    from databricks_langchain import ChatDatabricks
    from dbxmetagen.llm_compat import chat_model

    table_context = ", ".join(req.tables[:20]) if req.tables else "no specific tables"
    existing = ", ".join(req.existing_properties) if req.existing_properties else "none"
    col_ctx = _fetch_column_context(req.tables) if req.include_column_metadata else ""
    col_section = f"\n\nColumn metadata from these tables:{col_ctx}" if col_ctx else ""

    prompt = f"""You are an ontology designer. Suggest properties for an entity type in a data ontology.

Entity: {req.entity_name}
Description: {req.entity_description or 'not specified'}
Tables available: {table_context}{col_section}
Already defined properties (do not duplicate): {existing}

Valid roles: primary_key, business_key, object_property, measure, dimension, temporal, geographic, label, audit, derived, composite_component

For each property, provide:
- name: snake_case property name
- kind: data_property or object_property
- role: one of the valid roles above
- typical_attributes: 2-4 column name patterns
- reasoning: one sentence explanation

If kind is object_property, also include:
- edge: relationship name (snake_case)
- target_entity: the target entity type name

Return ONLY a JSON array of objects. Suggest 5-8 properties."""

    llm = chat_model(cls=ChatDatabricks, endpoint=req.model_endpoint, temperature=0.7, max_tokens=2048)
    response = llm.invoke(prompt)
    parsed = json.loads(_strip_llm_fences(response.content))
    if not isinstance(parsed, list):
        parsed = [parsed]
    existing_set = set(req.existing_properties)
    suggestions = [s for s in parsed if isinstance(s, dict) and s.get("name") and s["name"] not in existing_set]
    return {"suggestions": suggestions}


# ---------------------------------------------------------------------------
# Analytics endpoints
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# FK Predictions
# ---------------------------------------------------------------------------


@app.get("/api/analytics/fk-predictions")
def get_fk_predictions(limit: int = 200):
    """Return predicted foreign key relationships."""
    q = f"SELECT * FROM {fq('fk_predictions')} WHERE src_table != dst_table ORDER BY final_confidence DESC LIMIT {limit}"
    return execute_sql(q)


def _num_or_none(v):
    """Coerce a SQL numeric cell to a rounded float, or None when absent/NaN.

    NaN must map to None (not a NaN float) so the UI shows an honest '—' for a
    signal that was never computed, rather than a broken numeric value."""
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    if f != f:  # NaN
        return None
    return round(f, 3)


@app.get("/api/analytics/fk-candidates")
def get_fk_candidates(src_table: str, dst_table: str, limit: int = 8):
    """Ranked join-column candidates for a specific table pair, WITH the evidence.

    Powers the ERD designer's join editor: shows suggested (src_column ->
    dst_column) pairs ordered by confidence so the user can one-click a join
    instead of hand-picking columns. Matches the pair in EITHER direction
    (src/dst may be swapped in the predictions table).

    Beyond confidence, returns the signals the predictor already computed so a
    reviewer can VERIFY rather than trust one opaque number: referential
    integrity (ri_score), actual join hit rate (join_rate/join_matched), parent
    uniqueness (pk_uniqueness), column-embedding similarity, the AI's reasoning,
    and whether the row is already a confirmed FK vs a join key. `stored_reversed`
    flags that the pair is stored parent->child relative to the request, so the
    UI can explain that pk_uniqueness/ri_score describe the stored orientation.
    """
    _ensure_fk_relationship_columns()
    s = _safe_sql_str(src_table)
    d = _safe_sql_str(dst_table)
    try:
        rows = execute_sql(
            f"SELECT src_table, src_column, dst_table, dst_column, final_confidence, "
            f"       ri_score, join_rate, join_matched, pk_uniqueness, col_similarity, "
            f"       ai_reasoning, is_fk, relationship_kind "
            f"FROM {fq('fk_predictions')} "
            f"WHERE (src_table = {s} AND dst_table = {d}) "
            f"   OR (src_table = {d} AND dst_table = {s}) "
            f"ORDER BY final_confidence DESC LIMIT {int(limit)}"
        ) or []
    except Exception as e:
        logger.warning("fk-candidates query failed: %s", e)
        return {"candidates": []}
    # Normalize so src_column always belongs to the requested src_table.
    out = [_normalize_fk_candidate(r, src_table) for r in rows]
    return {"candidates": out}


def _normalize_fk_candidate(r: dict, src_table: str) -> dict:
    """Shape one fk_predictions row into a join-editor candidate, oriented to the
    requested src_table and carrying the evidence signals. `stored_reversed` marks
    that the row is stored parent->child relative to the request (so the UI can
    caveat that directional signals describe the stored orientation)."""
    stored_reversed = (r.get("src_table") or "").lower() != src_table.lower()
    if not stored_reversed:
        sc, dc = r.get("src_column"), r.get("dst_column")
    else:
        sc, dc = r.get("dst_column"), r.get("src_column")
    return {
        "src_column": (sc or "").split(".")[-1],
        "dst_column": (dc or "").split(".")[-1],
        "confidence": _num_or_none(r.get("final_confidence")) or 0.0,
        # Evidence (the signals the predictor already measured).
        "ri_score": _num_or_none(r.get("ri_score")),
        "join_rate": _num_or_none(r.get("join_rate")),
        "join_matched": r.get("join_matched"),
        "pk_uniqueness": _num_or_none(r.get("pk_uniqueness")),
        "col_similarity": _num_or_none(r.get("col_similarity")),
        "reasoning": r.get("ai_reasoning"),
        "is_fk": bool(r.get("is_fk")) if r.get("is_fk") is not None else None,
        "relationship_kind": r.get("relationship_kind"),
        "stored_reversed": stored_reversed,
    }


@app.get("/api/analytics/fk-ddl")
def get_fk_ddl():
    """Return generated FK DDL statements."""
    try:
        q = f"SELECT * FROM {fq('fk_ddl_statements')} ORDER BY confidence DESC"
        return execute_sql(q)
    except HTTPException:
        return []


class FKApplyBody(BaseModel):
    statements: list[str]


@app.post("/api/analytics/fk-apply")
def fk_apply(body: FKApplyBody):
    """Execute selected FK DDL statements. Run FK prediction job first to populate fk_ddl_statements."""
    results = []
    for stmt in (body.statements or []):
        s = (stmt or "").strip()
        if not s or not s.upper().startswith("ALTER TABLE"):
            results.append({"ok": False, "error": "Not an ALTER TABLE statement", "statement": s})
            continue
        try:
            execute_sql(s, timeout=60)
            results.append({"ok": True, "statement": s})
        except Exception as e:
            err = str(e)
            if "PERMISSION_DENIED" in err and "MANAGE" in err:
                err += " [Hint: Try 'Apply as Tags' instead -- it only requires APPLY_TAG permission.]"
            results.append({"ok": False, "error": err, "statement": s})
    return {"results": results}


class FKDeleteBody(BaseModel):
    predictions: list[dict]


@app.post("/api/analytics/fk-delete")
def delete_fk_predictions(body: FKDeleteBody):
    """Delete FK predictions and cascade to fk_ddl_statements and graph_edges."""
    deleted = 0
    errors = []
    preds_tbl = fq("fk_predictions")
    ddl_tbl = fq("fk_ddl_statements")
    edges_tbl = fq("graph_edges")
    for p in (body.predictions or []):
        src_col = _esc_sql(p.get("src_column", ""))
        dst_col = _esc_sql(p.get("dst_column", ""))
        src_tbl = _esc_sql(p.get("src_table", ""))
        dst_tbl = _esc_sql(p.get("dst_table", ""))
        if not src_col or not dst_col:
            errors.append({"prediction": p, "error": "Missing src_column or dst_column"})
            continue
        try:
            execute_sql(
                f"DELETE FROM {preds_tbl} WHERE src_column = '{src_col}' AND dst_column = '{dst_col}'"
                f" AND src_table = '{src_tbl}' AND dst_table = '{dst_tbl}'"
            )
            deleted += 1
        except Exception as e:
            errors.append({"prediction": p, "error": f"fk_predictions: {e}"})
            continue
        try:
            execute_sql(
                f"DELETE FROM {ddl_tbl} WHERE src_column = '{src_col}' AND dst_column = '{dst_col}'"
                f" AND src_table = '{src_tbl}' AND dst_table = '{dst_tbl}'"
            )
        except Exception:
            pass
        src_fq = _esc_sql(p.get("src_table", "") + "." + p.get("src_column", ""))
        dst_fq = _esc_sql(p.get("dst_table", "") + "." + p.get("dst_column", ""))
        try:
            execute_sql(
                f"DELETE FROM {edges_tbl} WHERE source_system = 'fk_predictions' "
                f"AND src = '{src_tbl}' AND dst = '{dst_tbl}'"
            )
            execute_sql(
                f"DELETE FROM {edges_tbl} WHERE source_system = 'fk_predictions' "
                f"AND src = '{src_fq}' AND dst = '{dst_fq}'"
            )
        except Exception:
            pass
        try:
            execute_sql(
                f"DELETE FROM {edges_tbl} WHERE relationship = 'predicted_fk' "
                f"AND ((src = '{src_fq}' AND dst = '{dst_fq}') "
                f"OR (src = '{dst_fq}' AND dst = '{src_fq}'))"
            )
        except Exception:
            pass
    invalidate_query_caches()
    return {"deleted": deleted, "errors": errors}


class FKReviewBody(BaseModel):
    src_column: str
    dst_column: str
    is_fk: bool | None = None
    final_confidence: float | None = Field(default=None, ge=0.0, le=1.0)
    ai_reasoning: str | None = None


@app.patch("/api/analytics/fk-predictions")
def patch_fk_prediction(body: FKReviewBody):
    """Mark an FK prediction as reviewed (approve, negate, or modify).

    Sets review_updated_at so the pipeline MERGE skips this row on future runs.
    Re-running FK prediction (fresh updated_at) naturally overrides stale reviews.
    """
    preds_tbl = fq("fk_predictions")
    src = _esc_sql(body.src_column.strip())
    dst = _esc_sql(body.dst_column.strip())
    if not src or not dst:
        raise HTTPException(400, "src_column and dst_column required")
    try:
        execute_sql(f"ALTER TABLE {preds_tbl} ADD COLUMNS (review_updated_at TIMESTAMP)")
    except Exception as e:
        if "already exists" not in str(e).lower():
            logger.warning("FK review_updated_at migration: %s", e)
    sets = ["review_updated_at = current_timestamp()"]
    if body.is_fk is not None:
        sets.append(f"is_fk = {str(body.is_fk).lower()}")
    if body.final_confidence is not None:
        sets.append(f"final_confidence = {body.final_confidence}")
    if body.ai_reasoning is not None:
        sets.append(f"ai_reasoning = {_safe_sql_str(body.ai_reasoning)}")
    execute_sql(
        f"UPDATE {preds_tbl} SET {', '.join(sets)} "
        f"WHERE src_column = '{src}' AND dst_column = '{dst}'"
    )
    invalidate_query_caches()
    return {"ok": True, "src_column": body.src_column, "dst_column": body.dst_column}


# ---------------------------------------------------------------------------
# Visualization composite endpoints
# ---------------------------------------------------------------------------


@app.get("/api/viz/fk-map")
def viz_fk_map():
    """Composite data for FK Map visualization. Cached 60s."""
    with _coverage_lock:
        if f"fk_map:{current_output()}" in _coverage_cache:
            return _coverage_cache[f"fk_map:{current_output()}"]
    tables = graph_query(
        "SELECT id, node_type, domain, security_level, comment "
        "FROM public.graph_nodes WHERE node_type='table' ORDER BY id"
    )
    fk_edges = execute_sql(
        f"SELECT src_table, dst_table, src_column, dst_column, final_confidence "
        f"FROM {fq('fk_predictions')} ORDER BY final_confidence DESC LIMIT 500"
    )
    clusters = execute_sql(
        f"SELECT id, cluster FROM {fq('node_cluster_assignments')} "
        f"WHERE node_type='table' ORDER BY cluster, id"
    )
    result = {"tables": tables, "fk_edges": fk_edges, "clusters": clusters}
    with _coverage_lock:
        _coverage_cache[f"fk_map:{current_output()}"] = result
    return result


# ---------------------------------------------------------------------------
# Unprofiled tables (information_schema coverage)
# ---------------------------------------------------------------------------


@app.get("/api/coverage/summary")
def get_coverage_summary(catalog: Optional[str] = None):
    """Coverage summary: profiled vs unprofiled tables. Cached 60s."""
    cat = catalog or out_catalog()
    if not re.fullmatch(r"[a-zA-Z0-9_\-]+", cat):
        raise HTTPException(status_code=400, detail="Invalid catalog name")
    cache_key = f"summary:{current_output()}:{cat}"
    with _coverage_lock:
        if cache_key in _coverage_cache:
            return _coverage_cache[cache_key]
    _ALL_TABLE_TYPES = "('MANAGED','EXTERNAL','VIEW','STREAMING_TABLE','MATERIALIZED_VIEW','FOREIGN')"
    q = f"""
        SELECT t.table_catalog, t.table_schema,
               COUNT(*) as total_tables,
               COUNT(kb.table_name) as profiled_tables,
               COUNT(*) - COUNT(kb.table_name) as unprofiled_tables
        FROM system.information_schema.tables t
        LEFT JOIN {fq('table_knowledge_base')} kb
          ON LOWER(CONCAT(t.table_catalog, '.', t.table_schema, '.', t.table_name)) = LOWER(kb.table_name)
        WHERE t.table_catalog = '{cat}'
          AND t.table_schema NOT IN ('information_schema', '__internal')
          AND t.table_type IN {_ALL_TABLE_TYPES}
          AND NOT t.table_name RLIKE '^(__|event_log_[0-9a-f]{{8}}_)'
        GROUP BY t.table_catalog, t.table_schema
        ORDER BY unprofiled_tables DESC
    """
    try:
        result = execute_sql(q)
    except HTTPException as e:
        if e.status_code != 404:
            raise
        q_simple = f"""
            SELECT table_catalog, table_schema, COUNT(*) as total_tables,
                   0 as profiled_tables, COUNT(*) as unprofiled_tables
            FROM system.information_schema.tables
            WHERE table_catalog = '{cat}'
              AND table_schema NOT IN ('information_schema', '__internal')
              AND table_type IN {_ALL_TABLE_TYPES}
              AND NOT table_name RLIKE '^(__|event_log_[0-9a-f]{{8}}_)'
            GROUP BY table_catalog, table_schema
            ORDER BY total_tables DESC
        """
        result = execute_sql(q_simple)
    with _coverage_lock:
        _coverage_cache[cache_key] = result
    return result


@app.get("/api/coverage/type-breakdown")
def get_coverage_type_breakdown(catalog: Optional[str] = None):
    """Count tables per table_type. Cached 60s."""
    cat = catalog or out_catalog()
    cache_key = f"type_breakdown:{current_output()}:{cat}"
    with _coverage_lock:
        if cache_key in _coverage_cache:
            return _coverage_cache[cache_key]
    q = f"""
        SELECT table_type, COUNT(*) as count
        FROM system.information_schema.tables
        WHERE table_catalog = '{cat}'
          AND table_schema NOT IN ('information_schema', '__internal')
          AND NOT table_name RLIKE '^(__|event_log_[0-9a-f]{{8}}_)'
        GROUP BY table_type
        ORDER BY count DESC
    """
    result = execute_sql(q)
    with _coverage_lock:
        _coverage_cache[cache_key] = result
    return result


@app.get("/api/coverage/metadata-summary")
def get_coverage_metadata_summary(catalog: Optional[str] = None, schema: Optional[str] = None):
    """Metadata completeness rates. Cached 60s."""
    cache_key = f"meta_summary:{current_output()}:{catalog}:{schema}"
    with _coverage_lock:
        if cache_key in _coverage_cache:
            return _coverage_cache[cache_key]
    schema_filter = ""
    if catalog and schema:
        schema_filter = f" WHERE table_name LIKE '{catalog}.{schema}.%'"
    elif catalog:
        schema_filter = f" WHERE table_name LIKE '{catalog}.%'"
    result = {}
    try:
        rows = execute_sql(f"""
            SELECT
                COUNT(*) as total,
                SUM(CASE WHEN comment IS NOT NULL AND comment != '' THEN 1 ELSE 0 END) as with_comments,
                SUM(CASE WHEN has_pii = true OR has_phi = true THEN 1 ELSE 0 END) as with_pii,
                SUM(CASE WHEN domain IS NOT NULL AND domain != '' THEN 1 ELSE 0 END) as with_domain
            FROM {fq('table_knowledge_base')}{schema_filter}
        """)
        result = rows[0] if rows else {}
    except Exception:
        result = {"total": 0, "with_comments": 0, "with_pii": 0, "with_domain": 0}
    if catalog and schema:
        onto_filter = f" WHERE t.table_name LIKE '{catalog}.{schema}.%'"
    elif catalog:
        onto_filter = f" WHERE t.table_name LIKE '{catalog}.%'"
    else:
        onto_filter = ""
    try:
        onto = execute_sql(f"SELECT COUNT(DISTINCT t.table_name) as with_ontology FROM (SELECT EXPLODE(source_tables) as table_name FROM {fq('ontology_entities')}) t{onto_filter}")
        result["with_ontology"] = onto[0]["with_ontology"] if onto else 0
    except Exception:
        result["with_ontology"] = 0
    fk_conf_filter = " WHERE final_confidence >= 0.5"
    if catalog and schema:
        fk_conf_filter += f" AND (src_table LIKE '{catalog}.{schema}.%' OR dst_table LIKE '{catalog}.{schema}.%')"
    elif catalog:
        fk_conf_filter += f" AND (src_table LIKE '{catalog}.%' OR dst_table LIKE '{catalog}.%')"
    try:
        fks = execute_sql(f"""SELECT COUNT(DISTINCT t) as with_fk FROM (
            SELECT src_table AS t FROM {fq('fk_predictions')}{fk_conf_filter}
            UNION
            SELECT dst_table AS t FROM {fq('fk_predictions')}{fk_conf_filter}
        )""")
        result["with_fk"] = fks[0]["with_fk"] if fks else 0
    except Exception:
        result["with_fk"] = 0
    with _coverage_lock:
        _coverage_cache[cache_key] = result
    return result


@app.get("/api/coverage/tables")
def get_coverage_tables(catalog: Optional[str] = None, schema: Optional[str] = None, kb_only: bool = False):
    """List individual tables and whether they've been profiled."""
    cat = catalog or out_catalog()
    conditions = [f"t.table_catalog = '{cat}'"]
    if schema:
        conditions.append(f"t.table_schema = '{schema}'")
    else:
        conditions.append("t.table_schema NOT IN ('information_schema', '__internal')")
    conditions.append("t.table_type IN ('MANAGED', 'EXTERNAL', 'VIEW', 'STREAMING_TABLE', 'MATERIALIZED_VIEW', 'FOREIGN')")
    conditions.append("NOT t.table_name RLIKE '^(__|event_log_[0-9a-f]{8}_)'")
    where = " AND ".join(conditions)
    join_type = "INNER" if kb_only else "LEFT"
    q = f"""
        SELECT t.table_catalog, t.table_schema, t.table_name, t.table_type,
               CASE WHEN kb.table_name IS NOT NULL THEN true ELSE false END as is_profiled
        FROM system.information_schema.tables t
        {join_type} JOIN {fq('table_knowledge_base')} kb
          ON LOWER(CONCAT(t.table_catalog, '.', t.table_schema, '.', t.table_name)) = LOWER(kb.table_name)
        WHERE {where}
        ORDER BY t.table_schema, t.table_name
    """
    try:
        return execute_sql(q)
    except HTTPException:
        if kb_only:
            return []
        q_simple = f"""
            SELECT table_catalog, table_schema, table_name, table_type,
                   false as is_profiled
            FROM system.information_schema.tables
            WHERE {where.replace('t.', '')}
            ORDER BY table_schema, table_name
        """
        return execute_sql(q_simple)


def _coverage_scope(catalog: Optional[str]):
    """Return (kb_where, like) for coverage queries.

    Coverage is about SOURCE tables, and their catalog is independent of the
    OUTPUT catalog the app's results tables live in (CATALOG). Defaulting the
    filter to CATALOG made every run whose sources sit in another catalog
    (the common case: results in a dedicated catalog/schema) report
    "no metadata generated" with a fully populated knowledge base.

    No catalog -> everything in this deployment's results schema (all source
    catalogs). An explicit catalog -> filter to it, as before.
    ``like(col)`` is a SQL predicate restricting a fully-qualified table-name
    column to the scope.
    """
    if not catalog:
        return "", (lambda col: "TRUE")
    esc = str(catalog).replace("\\", "\\\\").replace("'", "''")
    return (
        f"WHERE LOWER(catalog) = LOWER('{esc}')",
        lambda col: f"{col} LIKE '{esc}.%'",
    )


@app.get("/api/coverage/holistic")
def get_coverage_holistic(catalog: Optional[str] = None):
    return _coverage_holistic(catalog)


def _coverage_holistic(catalog: Optional[str] = None):
    """Single endpoint returning all metadata-type coverage counts.

    ``catalog`` filters to one SOURCE catalog; omitted = every source catalog
    with metadata in this deployment's results schema (see _coverage_scope).
    """
    kb_where, like = _coverage_scope(catalog)
    result = {
        "total_tables": 0, "profiled": 0, "with_comments": 0,
        "with_pii": 0, "with_domain": 0, "with_ontology": 0,
        "with_fk": 0, "metric_views": 0, "metric_view_statuses": {},
        "vs_documents": 0, "vs_by_type": {},
        "avg_confidence": None, "entity_type_count": 0, "fk_count": 0,
    }
    _ALL_TYPES = "('MANAGED','EXTERNAL','VIEW','STREAMING_TABLE','MATERIALIZED_VIEW','FOREIGN')"
    # Core-metadata presence + type coverage come DIRECTLY from the knowledge base
    # (needs only SELECT on the KB, which the app SP has). This is the "has core
    # metadata run?" signal, so it must NOT be gated behind reading the table
    # inventory: the old query LEFT-JOINed the KB onto system.information_schema.tables,
    # so a principal that can't read system.information_schema (e.g. an app service
    # principal without system-catalog access, no OBO) got an empty left side ->
    # zero joined rows -> profiled/with_comments = 0 -> "not generated yet" even with a
    # fully-populated KB. Query the KB itself: if rows exist for the catalog, metadata ran.
    try:
        rows = execute_sql(f"""
            SELECT COUNT(*) as profiled,
                   SUM(CASE WHEN comment IS NOT NULL AND comment != '' THEN 1 ELSE 0 END) as with_comments,
                   SUM(CASE WHEN has_pii = true OR has_phi = true THEN 1 ELSE 0 END) as with_pii,
                   SUM(CASE WHEN domain IS NOT NULL AND domain != '' THEN 1 ELSE 0 END) as with_domain
            FROM {fq('table_knowledge_base')}
            {kb_where}
        """)
        if rows:
            r = rows[0]
            result["profiled"] = int(r.get("profiled") or 0)
            result["with_comments"] = int(r.get("with_comments") or 0)
            result["with_pii"] = int(r.get("with_pii") or 0)
            result["with_domain"] = int(r.get("with_domain") or 0)
    except Exception as e:
        logger.warning("holistic: KB coverage query failed: %s", e)

    # Denominator only ("X of Y tables"): total table count from the inventory. This is
    # a nice-to-have; wrapped separately so that if it fails (e.g. the SP can't read
    # system.information_schema) it leaves total_tables at 0 WITHOUT zeroing the
    # KB-derived signal above. (Catalog-local information_schema is the SP-safe form --
    # tracked as part of the broader "SP-safe metadata reads" sweep.)
    if catalog:
        inv_scope = f"table_catalog = '{str(catalog).replace(chr(39), chr(39) * 2)}'"
    else:
        # Every source catalog that has metadata here; empty KB -> 0 tables.
        inv_scope = f"table_catalog IN (SELECT DISTINCT catalog FROM {fq('table_knowledge_base')})"
    try:
        trows = execute_sql(f"""
            SELECT COUNT(*) as total_tables
            FROM system.information_schema.tables
            WHERE {inv_scope}
              AND table_schema NOT IN ('information_schema','__internal')
              AND table_type IN {_ALL_TYPES}
              AND NOT table_name RLIKE '^(__|event_log_[0-9a-f]{{8}}_)'
        """)
        if trows:
            result["total_tables"] = int(trows[0].get("total_tables") or 0)
    except Exception as e:
        logger.warning("holistic: total_tables inventory query failed: %s", e)
    try:
        onto = execute_sql(f"""
            SELECT COUNT(DISTINCT entity_type) as type_cnt,
                   AVG(confidence) as avg_conf,
                   COUNT(DISTINCT t.tbl) as tbl_cnt
            FROM {fq('ontology_entities')}
            LATERAL VIEW EXPLODE(source_tables) t AS tbl
            WHERE {like('t.tbl')}
        """)
        if onto:
            result["entity_type_count"] = int(onto[0].get("type_cnt") or 0)
            result["avg_confidence"] = round(float(onto[0].get("avg_conf") or 0), 3) if onto[0].get("avg_conf") else None
            result["with_ontology"] = int(onto[0].get("tbl_cnt") or 0)
    except Exception as e:
        logger.warning("holistic: ontology query failed: %s", e)
    try:
        fks = execute_sql(f"SELECT COUNT(*) as cnt FROM {fq('fk_predictions')} WHERE final_confidence >= 0.5 AND ({like('src_table')} OR {like('dst_table')})")
        result["fk_count"] = int(fks[0]["cnt"]) if fks else 0
    except Exception as e:
        logger.warning("holistic: fk_count query failed: %s", e)
    try:
        fk_tbls = execute_sql(f"""SELECT COUNT(DISTINCT t) as cnt FROM (
            SELECT src_table AS t FROM {fq('fk_predictions')} WHERE final_confidence >= 0.5 AND {like('src_table')}
            UNION
            SELECT dst_table AS t FROM {fq('fk_predictions')} WHERE final_confidence >= 0.5 AND {like('dst_table')}
        )""")
        result["with_fk"] = int(fk_tbls[0]["cnt"]) if fk_tbls else 0
    except Exception as e:
        logger.warning("holistic: fk_tables query failed: %s", e)
    try:
        mvs = execute_sql(f"SELECT status, COUNT(*) as cnt FROM {fq('metric_view_definitions')} WHERE {like('source_table')} GROUP BY status")
        result["metric_view_statuses"] = {r["status"]: int(r["cnt"]) for r in mvs} if mvs else {}
        result["metric_views"] = sum(result["metric_view_statuses"].values())
    except Exception as e:
        logger.warning("holistic: metric_views query failed: %s", e)
    try:
        docs = execute_sql(f"SELECT doc_type, COUNT(*) AS cnt FROM {fq('metadata_documents')} WHERE {like('table_name')} GROUP BY doc_type")
        result["vs_by_type"] = {r["doc_type"]: int(r["cnt"]) for r in docs} if docs else {}
        result["vs_documents"] = sum(result["vs_by_type"].values())
    except Exception as e:
        logger.warning("holistic: vs_documents query failed: %s", e)
    return result


@app.get("/api/coverage/review-summary")
def get_coverage_review_summary(catalog: Optional[str] = None):
    return _coverage_review_summary(catalog)


def _coverage_review_summary(catalog: Optional[str] = None):
    """Count tables by review_status in table_knowledge_base (scope: _coverage_scope)."""
    _, like = _coverage_scope(catalog)
    try:
        rows = execute_sql(f"""
            SELECT COALESCE(review_status, 'unreviewed') AS status, COUNT(*) AS cnt
            FROM {fq('table_knowledge_base')}
            WHERE {like('table_name')}
            GROUP BY 1
        """)
        return rows or []
    except Exception:
        return []


# ---------------------------------------------------------------------------
# GraphRAG endpoint (delegates to agent)
# ---------------------------------------------------------------------------


@app.post("/api/graph/query")
async def graph_rag_query(req: GraphQueryRequest):
    """Answer a natural-language question by traversing the knowledge graph.

    Delegates to the deterministic GraphRAG pipeline in deep_analysis.
    """
    try:
        from agent.deep_analysis import run_deep_analysis
    except ImportError as e:
        raise HTTPException(503, detail=f"Agent not available: {e}")
    try:
        result = run_deep_analysis(req.question, mode="graphrag")
        return result
    except Exception as exc:
        msg = str(exc)
        if "REQUEST_LIMIT_EXCEEDED" in msg or "429" in msg or "RateLimitError" in msg:
            raise HTTPException(
                429,
                detail="Model rate limit exceeded. Try again in a minute or switch to a different model.",
            ) from exc
        logger.error("GraphRAG agent error: %s", exc)
        raise HTTPException(500, detail=f"Agent error: {msg}") from exc


# ---------------------------------------------------------------------------
# Graph Explorer endpoints
# ---------------------------------------------------------------------------


@app.get("/api/graph/traverse")
def graph_traverse_endpoint(
    start_node: str,
    max_hops: int = 2,
    direction: str = "both",
    relationship: Optional[str] = None,
    edge_type: Optional[str] = None,
    edge_types: Optional[str] = Query(None, description="Comma-separated edge types (OR filter)"),
    hide_contains: bool = True,
    max_nodes: int = Query(200, ge=1, le=2000, description="Truncate result to closest N nodes"),
):
    """BFS traversal with optional progressive disclosure (collapse column edges)."""
    et_list = [t.strip() for t in edge_types.split(",") if t.strip()] if edge_types else None
    result = multi_hop_traverse(
        start_node=start_node,
        max_hops=min(max_hops, 4),
        relationship=relationship,
        edge_type=edge_type if not et_list else None,
        edge_types=et_list,
        direction=direction,
    )
    if hide_contains:
        contains_count: dict[str, int] = {}
        other_edges = []
        for e in result["edges"]:
            if e.get("relationship") == "contains":
                contains_count[e["src"]] = contains_count.get(e["src"], 0) + 1
            else:
                other_edges.append(e)
        result["edges"] = other_edges
        result["collapsed_columns"] = contains_count

    total_nodes = len(result["nodes"])
    if total_nodes > max_nodes:
        hop_map = result.pop("node_hop", {})
        keep = set(sorted(result["nodes"].keys(), key=lambda nid: hop_map.get(nid, 999))[:max_nodes])
        result["nodes"] = {nid: v for nid, v in result["nodes"].items() if nid in keep}
        result["edges"] = [e for e in result["edges"] if e.get("src") in keep and e.get("dst") in keep]
        result["truncated"] = True
        result["total_nodes"] = total_nodes
    else:
        result.pop("node_hop", None)
        result["truncated"] = False

    result["node_count"] = len(result["nodes"])
    result["edge_count"] = len(result["edges"])
    return result


@app.get("/api/graph/edge-types")
def graph_edge_types_endpoint():
    """Return distinct edge types with counts from graph_edges."""
    return graph_query(
        "SELECT edge_type, COUNT(*) as cnt FROM public.graph_edges "
        f"WHERE NOT ({_kg_noise_filter()}) "
        "GROUP BY edge_type ORDER BY cnt DESC"
    )


@app.get("/api/graph/nodes")
def graph_nodes_endpoint(
    node_type: Optional[str] = None,
    domain: Optional[str] = None,
    search: Optional[str] = None,
    limit: int = 100,
):
    """Search graph nodes for the explorer table picker."""
    conditions = []
    if node_type:
        conditions.append(f"node_type = {_safe_sql_str(node_type)}")
    if domain:
        conditions.append(f"domain = {_safe_sql_str(domain)}")
    if search:
        safe_search = search.replace("'", "''").replace("%", "\\%")
        conditions.append(f"(id LIKE '%{safe_search}%' OR display_name LIKE '%{safe_search}%')")
    where = "WHERE " + " AND ".join(conditions) if conditions else ""
    return graph_query(
        f"SELECT id, node_type, domain, display_name, short_description, sensitivity "
        f"FROM public.graph_nodes {where} ORDER BY id LIMIT {limit}"
    )


# ---------------------------------------------------------------------------
# Catalog / Schema / Table discovery (cascading selectors)
# ---------------------------------------------------------------------------


@app.get("/api/catalogs")
def list_catalogs():
    try:
        q = (
            "SELECT catalog_name FROM system.information_schema.catalogs "
            "WHERE catalog_name NOT IN ('system') "
            "AND LEFT(catalog_name, 2) != '__' "
            "ORDER BY catalog_name"
        )
        rows = execute_sql(q)
        return [r["catalog_name"] for r in rows if not r["catalog_name"].startswith("__")]
    except HTTPException:
        raise
    except Exception as e:
        logger.warning("list_catalogs failed: %s", e)
        identity = "app service principal" if not _is_obo_active() else "user (OBO)"
        hint = _obo_permission_hint()
        raise HTTPException(
            status_code=403,
            detail=f"Cannot list catalogs (running as {identity}). {hint}{_sanitize_sdk_error(e)}",
        )


@app.get("/api/schemas")
def list_schemas(catalog: str):
    try:
        q = (
            f"SELECT schema_name FROM system.information_schema.schemata "
            f"WHERE catalog_name = '{catalog}' "
            f"AND schema_name NOT IN ('information_schema', '__internal') "
            f"ORDER BY schema_name"
        )
        rows = execute_sql(q)
        return [r["schema_name"] for r in rows]
    except HTTPException:
        raise
    except Exception as e:
        logger.warning("list_schemas(%s) failed: %s", catalog, e)
        identity = "app service principal" if not _is_obo_active() else "user (OBO)"
        hint = _obo_permission_hint()
        raise HTTPException(
            status_code=403,
            detail=f"Cannot list schemas in {catalog} (running as {identity}). {hint}{_sanitize_sdk_error(e)}",
        )


@app.get("/api/tables")
def list_tables(catalog: str, schema: str):
    try:
        q = (
            f"SELECT table_name FROM system.information_schema.tables "
            f"WHERE table_catalog = '{catalog}' AND table_schema = '{schema}' "
            f"AND table_type IN ('MANAGED','EXTERNAL','VIEW','STREAMING_TABLE','MATERIALIZED_VIEW','FOREIGN') "
            f"AND NOT table_name RLIKE '^(__|event_log_[0-9a-f]{{8}}_)' "
            f"ORDER BY table_name"
        )
        rows = execute_sql(q)
        return [r["table_name"] for r in rows]
    except HTTPException:
        raise
    except Exception as e:
        logger.warning("list_tables(%s.%s) failed: %s", catalog, schema, e)
        identity = "app service principal" if not _is_obo_active() else "user (OBO)"
        hint = _obo_permission_hint()
        raise HTTPException(
            status_code=403,
            detail=f"Cannot list tables in {catalog}.{schema} (running as {identity}). {hint}{_sanitize_sdk_error(e)}",
        )


@app.get("/api/tables/kb")
def list_kb_tables(catalog: str, schema: str):
    """Return table names that exist in the knowledge base for a given catalog.schema."""
    try:
        prefix = f"{catalog}.{schema}."
        q = (
            f"SELECT DISTINCT table_name FROM {fq('table_knowledge_base')} "
            f"WHERE table_name LIKE '{prefix}%' ORDER BY table_name"
        )
        rows = execute_sql(q)
        return [r["table_name"].replace(prefix, "", 1) for r in rows]
    except Exception as e:
        logger.debug("list_kb_tables(%s.%s) failed (KB may not exist yet): %s", catalog, schema, e)
        return []


# ---------------------------------------------------------------------------
# Semantic Layer endpoints
# ---------------------------------------------------------------------------

# Keyed by the active output (catalog, schema) rather than a single process-wide
# bool, so a schema change or a Deployment switch still ensures the tables in the
# new scope instead of short-circuiting on a stale "already ensured" flag.
_sl_tables_ensured: set = set()


def _ensure_semantic_layer_tables():
    scope = current_output()
    if scope in _sl_tables_ensured:
        return
    _TABLE_DDLS = [
        f"""CREATE TABLE IF NOT EXISTS {fq('semantic_layer_questions')} (
            question_id STRING NOT NULL, question_text STRING, status STRING,
            created_at TIMESTAMP, processed_at TIMESTAMP
        ) COMMENT 'Business questions for semantic layer generation'""",
        f"""CREATE TABLE IF NOT EXISTS {fq('metric_view_definitions')} (
            definition_id STRING NOT NULL, metric_view_name STRING, source_table STRING,
            json_definition STRING, source_questions STRING, status STRING,
            validation_errors STRING, genie_space_id STRING, created_at TIMESTAMP,
            applied_at TIMESTAMP, version INT, parent_definition_id STRING,
            project_id STRING
        ) COMMENT 'Generated metric view definitions with version history'""",
        f"""CREATE TABLE IF NOT EXISTS {fq('semantic_layer_profiles')} (
            profile_id STRING NOT NULL, profile_name STRING, questions STRING,
            table_patterns STRING, created_at TIMESTAMP, updated_at TIMESTAMP,
            business_context STRING
        ) COMMENT 'Named question profiles for semantic layer'""",
        f"""CREATE TABLE IF NOT EXISTS {fq('semantic_layer_projects')} (
            project_id STRING NOT NULL, project_name STRING, description STRING,
            created_at TIMESTAMP, selected_tables STRING
        ) COMMENT 'Named projects for grouping metric view definitions'""",
    ]
    for ddl in _TABLE_DDLS:
        table_name = ddl.split("IF NOT EXISTS")[-1].split("(")[0].strip() if "IF NOT EXISTS" in ddl else "unknown"
        logger.info("Ensuring semantic layer table: %s", table_name)
        try:
            execute_sql(ddl)
        except Exception as e:
            logger.error("Failed to create table %s: %s", table_name, e)
            raise
    for col_ddl in [
        "version INT, parent_definition_id STRING",
        "project_id STRING",
        "complexity_score INT, complexity_level STRING",
        "deployed_catalog STRING, deployed_schema STRING",
        "quality_score INT, quality_level STRING",
    ]:
        try:
            execute_sql(f"ALTER TABLE {fq('metric_view_definitions')} ADD COLUMNS ({col_ddl})")
        except Exception:
            pass
    try:
        execute_sql(f"ALTER TABLE {fq('semantic_layer_projects')} ADD COLUMNS (selected_tables STRING)")
    except Exception:
        pass
    # erd_json: the user's confirmed ERD (fact/dim roles + layout) for a project,
    # produced by the ERD designer. Seeds ERD-aware metric-view generation.
    try:
        execute_sql(f"ALTER TABLE {fq('semantic_layer_projects')} ADD COLUMNS (erd_json STRING)")
    except Exception:
        pass
    try:
        execute_sql(f"ALTER TABLE {fq('semantic_layer_profiles')} ADD COLUMNS (business_context STRING)")
    except Exception:
        pass
    _sl_tables_ensured.add(scope)
    logger.info("Semantic layer tables ensured for %s.%s", *scope)


@app.get("/api/semantic-layer/questions")
def list_semantic_questions():
    _ensure_semantic_layer_tables()
    q = f"SELECT question_id, question_text, status, created_at, processed_at FROM {fq('semantic_layer_questions')} ORDER BY created_at DESC"
    try:
        return execute_sql(q)
    except HTTPException as e:
        if e.status_code == 404:
            return []
        raise


@app.post("/api/semantic-layer/questions")
def add_semantic_questions(req: SemanticLayerQuestionsRequest):
    _ensure_semantic_layer_tables()
    from datetime import datetime as _dt

    now = _dt.utcnow().isoformat()
    rows = []
    for q_text in req.questions:
        q_text = q_text.strip()
        if not q_text:
            continue
        qid = str(_uuid.uuid4())
        escaped = q_text.replace("'", "''")
        rows.append(f"('{qid}', '{escaped}', 'pending', '{now}', NULL)")
    if not rows:
        raise HTTPException(400, detail="No valid questions provided")
    values = ", ".join(rows)
    try:
        execute_sql(f"INSERT INTO {fq('semantic_layer_questions')} VALUES {values}")
    except HTTPException:
        raise
    except Exception as e:
        logger.error("Failed to insert semantic layer questions: %s", e)
        raise HTTPException(500, detail=f"Failed to save questions: {e}")
    return {"added": len(rows)}


@app.get("/api/semantic-layer/definitions")
def list_semantic_definitions(project_id: Optional[str] = None):
    _ensure_semantic_layer_tables()
    where = "WHERE status != 'superseded'"
    if project_id:
        where += f" AND project_id = '{project_id}'"
    q = (
        f"SELECT definition_id, metric_view_name, source_table, status, "
        f"validation_errors, genie_space_id, created_at, applied_at, "
        f"COALESCE(version, 1) as version, parent_definition_id, project_id, "
        f"complexity_score, complexity_level, deployed_catalog, deployed_schema, "
        f"quality_score, quality_level, "
        f"(get_json_object(json_definition, '$.materialization') IS NOT NULL) AS has_materialization, "
        f"get_json_object(json_definition, '$.materialization.schedule') AS materialization_schedule "
        f"FROM {fq('metric_view_definitions')} "
        f"{where} "
        f"ORDER BY created_at DESC"
    )
    try:
        rows = execute_sql(q)
    except HTTPException as e:
        if e.status_code == 404:
            return []
        raise
    # Flag applied definitions whose UC metric view no longer exists
    applied = [r for r in rows if r.get("status") == "applied" and r.get("deployed_catalog") and r.get("deployed_schema")]
    if applied:
        pairs = {(r["deployed_catalog"], r["deployed_schema"]) for r in applied}
        scope = " OR ".join(
            f"(table_catalog = '{c.replace(chr(39), chr(39)*2)}' AND table_schema = '{s.replace(chr(39), chr(39)*2)}')"
            for c, s in pairs
        )
        uc_mvs: set[str] = set()
        try:
            uc_rows = execute_sql(
                "SELECT table_catalog, table_schema, table_name "
                "FROM system.information_schema.tables "
                f"WHERE table_type = 'METRIC_VIEW' AND ({scope})"
            )
            for u in (uc_rows or []):
                uc_mvs.add(f"{u['table_catalog']}.{u['table_schema']}.{u['table_name']}".lower())
        except Exception:
            uc_mvs = None
        if uc_mvs is not None:
            for r in applied:
                fqn = f"{r['deployed_catalog']}.{r['deployed_schema']}.{r['metric_view_name']}".lower()
                r["deployed_exists"] = fqn in uc_mvs
    for r in rows:
        hm = r.get("has_materialization")
        r["has_materialization"] = hm is True or str(hm).lower() == "true"
    return rows


@app.get("/api/semantic-layer/definitions/{definition_id}/json")
def get_semantic_definition_json(definition_id: str):
    q = (
        f"SELECT json_definition FROM {fq('metric_view_definitions')} "
        f"WHERE definition_id = '{definition_id}'"
    )
    rows = execute_sql(q)
    if not rows:
        raise HTTPException(404, detail="Definition not found")
    return {"json_definition": rows[0].get("json_definition", "")}


@app.get("/api/semantic-layer/kpi-coverage")
def get_kpi_coverage(project_id: Optional[str] = None, profile_id: Optional[str] = None):
    """Compute KPI coverage across all validated definitions."""
    _ensure_semantic_layer_tables()
    pid = profile_id or project_id
    proj_filter = f" AND project_id = '{project_id}'" if project_id else ""
    rows = execute_sql(
        f"SELECT json_definition, source_table FROM {fq('metric_view_definitions')} "
        f"WHERE status IN ('validated', 'applied'){proj_filter}"
    )
    if not rows:
        return {"kpi_coverage": {}}
    definitions = []
    tables = set()
    for r in rows:
        jd = r.get("json_definition", "{}")
        if isinstance(jd, str):
            try:
                jd = json.loads(jd)
            except Exception:
                jd = {}
        definitions.append(jd)
        if r.get("source_table"):
            tables.add(r["source_table"])
    cov = _compute_kpi_coverage(definitions, list(tables), pid)
    return {"kpi_coverage": cov}


@app.get("/api/semantic-layer/duplicates")
def find_duplicate_metric_views(project_id: Optional[str] = None):
    """Find likely-duplicate metric view definitions by expression overlap."""
    _ensure_semantic_layer_tables()
    proj_filter = f" AND project_id = '{project_id}'" if project_id else ""
    rows = execute_sql(
        f"SELECT definition_id, metric_view_name, source_table, json_definition, status, "
        f"quality_score, created_at "
        f"FROM {fq('metric_view_definitions')} "
        f"WHERE status NOT IN ('superseded', 'deleted'){proj_filter}"
    ) or []

    def _measure_exprs(jd):
        try:
            defn = json.loads(jd) if isinstance(jd, str) else jd
            return {m["expr"].strip().upper() for m in defn.get("measures", []) if m.get("expr")}
        except Exception:
            return set()

    def _measure_count(jd):
        try:
            defn = json.loads(jd) if isinstance(jd, str) else jd
            return len(defn.get("measures", []))
        except Exception:
            return 0

    # Group by source_table
    from collections import defaultdict
    by_source = defaultdict(list)
    for r in rows:
        src = r.get("source_table")
        if src:
            by_source[src].append(r)

    # Find overlapping groups
    STATUS_RANK = {"applied": 3, "validated": 2, "created": 1, "failed": 0}
    duplicate_groups = []
    for source_table, members in by_source.items():
        if len(members) < 2:
            continue
        expr_sets = [(m, _measure_exprs(m.get("json_definition", "{}"))) for m in members]
        # Pairwise overlap -- find clusters with >= 0.3 overlap
        overlapping = set()
        shared = set()
        for i in range(len(expr_sets)):
            for j in range(i + 1, len(expr_sets)):
                a_exprs, b_exprs = expr_sets[i][1], expr_sets[j][1]
                if not a_exprs or not b_exprs:
                    continue
                intersection = a_exprs & b_exprs
                union = a_exprs | b_exprs
                score = len(intersection) / len(union)
                if score >= 0.3:
                    overlapping.add(i)
                    overlapping.add(j)
                    shared.update(intersection)

        if not overlapping:
            continue

        cluster = [expr_sets[i][0] for i in sorted(overlapping)]
        # Rank: status priority, then measure count, then quality_score
        cluster.sort(key=lambda r: (
            STATUS_RANK.get(r.get("status", ""), 0),
            _measure_count(r.get("json_definition", "{}")),
            r.get("quality_score") or 0,
        ), reverse=True)

        max_score = 0.0
        for i in range(len(cluster)):
            for j in range(i + 1, len(cluster)):
                a = _measure_exprs(cluster[i].get("json_definition", "{}"))
                b = _measure_exprs(cluster[j].get("json_definition", "{}"))
                if a and b:
                    s = len(a & b) / len(a | b)
                    max_score = max(max_score, s)

        duplicate_groups.append({
            "source_table": source_table,
            "overlap_score": round(max_score, 2),
            "shared_expressions": sorted(shared)[:5],
            "definitions": [
                {
                    "definition_id": r["definition_id"],
                    "metric_view_name": r.get("metric_view_name", ""),
                    "status": r.get("status", ""),
                    "measure_count": _measure_count(r.get("json_definition", "{}")),
                    "recommended": idx == 0,
                }
                for idx, r in enumerate(cluster)
            ],
        })

    return {"duplicate_groups": duplicate_groups}


@app.post("/api/semantic-layer/resolve-duplicates")
def resolve_duplicate_definitions(body: dict):
    """Supersede duplicate definitions, keeping the specified ones."""
    _ensure_semantic_layer_tables()
    keep_ids = body.get("keep_ids", [])
    supersede_ids = body.get("supersede_ids", [])
    if not supersede_ids:
        return {"superseded": 0}

    id_list = ", ".join(f"'{did}'" for did in supersede_ids)
    execute_sql(
        f"UPDATE {fq('metric_view_definitions')} SET status = 'superseded' "
        f"WHERE definition_id IN ({id_list}) AND status != 'superseded'"
    )
    return {"superseded": len(supersede_ids), "kept": keep_ids}


@app.delete("/api/semantic-layer/definitions/{definition_id}")
def delete_semantic_definition(
    definition_id: str,
    drop_view: bool = False,
    catalog: Optional[str] = None,
    schema: Optional[str] = None,
):
    _ensure_semantic_layer_tables()
    if drop_view and catalog and schema:
        rows = execute_sql(
            f"SELECT metric_view_name, json_definition, status FROM {fq('metric_view_definitions')} "
            f"WHERE definition_id = '{definition_id}'"
        )
        if rows and rows[0].get("status") == "applied":
            defn = rows[0].get("json_definition", "{}")
            if isinstance(defn, str):
                defn = json.loads(defn) if defn.strip() else {}
            mv_name = defn.get("name") or rows[0].get("metric_view_name", "")
            if mv_name:
                try:
                    execute_sql(f"DROP VIEW IF EXISTS `{catalog}`.`{schema}`.`{mv_name}`")
                except Exception:
                    pass
    execute_sql(
        f"DELETE FROM {fq('metric_view_definitions')} WHERE definition_id = '{definition_id}'"
    )
    # Eagerly remove vector docs and semantic graph entries for this definition
    try:
        for dt in ("metric_view_summary", "metric_view_measures", "metric_view_schema"):
            execute_sql(
                f"DELETE FROM {fq('metadata_documents')} "
                f"WHERE doc_type = '{dt}' AND node_id = '{definition_id}'"
            )
    except Exception:
        pass
    try:
        execute_sql(
            f"DELETE FROM {fq('semantic_nodes')} WHERE definition_id = '{definition_id}'"
        )
        execute_sql(
            f"DELETE FROM {fq('semantic_edges')} WHERE "
            f"src NOT IN (SELECT node_id FROM {fq('semantic_nodes')}) "
            f"OR dst NOT IN (SELECT node_id FROM {fq('semantic_nodes')})"
        )
    except Exception:
        pass
    # Trigger VS index sync so deletions propagate via CDF
    try:
        vs_index_name = f"{out_catalog()}.{out_schema()}.{VS_INDEX_SUFFIX}"
        ws = _get_effective_client()
        ws.vector_search_indexes.sync_index(index_name=vs_index_name)
    except Exception:
        pass
    return {"deleted": True, "definition_id": definition_id}


# --- Profiles ---


@app.get("/api/semantic-layer/profiles")
def list_profiles():
    _ensure_semantic_layer_tables()
    q = f"SELECT profile_id, profile_name, questions, table_patterns, created_at, updated_at, business_context FROM {fq('semantic_layer_profiles')} ORDER BY updated_at DESC"
    try:
        return execute_sql(q)
    except HTTPException as e:
        if e.status_code == 404:
            return []
        raise


@app.post("/api/semantic-layer/profiles")
def save_profile(req: SemanticProfileRequest):
    _ensure_semantic_layer_tables()
    from datetime import datetime as _dt

    now = _dt.utcnow().isoformat()
    qs_json = json.dumps(req.questions).replace("'", "''")
    tp_json = json.dumps(req.table_patterns).replace("'", "''")
    name_esc = req.profile_name.replace("'", "''")
    biz_ctx_esc = (req.business_context or "").replace("'", "''")

    existing = execute_sql(
        f"SELECT profile_id FROM {fq('semantic_layer_profiles')} WHERE profile_name = '{name_esc}'"
    )
    if existing:
        pid = existing[0]["profile_id"]
        execute_sql(
            f"UPDATE {fq('semantic_layer_profiles')} "
            f"SET questions = '{qs_json}', table_patterns = '{tp_json}', "
            f"business_context = '{biz_ctx_esc}', updated_at = '{now}' "
            f"WHERE profile_id = '{pid}'"
        )
        return {"profile_id": pid, "updated": True}
    pid = str(_uuid.uuid4())
    execute_sql(
        f"INSERT INTO {fq('semantic_layer_profiles')} "
        f"(profile_id, profile_name, questions, table_patterns, created_at, updated_at, business_context) "
        f"VALUES ('{pid}', '{name_esc}', '{qs_json}', '{tp_json}', '{now}', '{now}', '{biz_ctx_esc}')"
    )
    return {"profile_id": pid, "updated": False}


@app.delete("/api/semantic-layer/profiles/{profile_id}")
def delete_profile(profile_id: str):
    _ensure_semantic_layer_tables()
    pid_esc = profile_id.replace("'", "''")
    execute_sql(
        f"DELETE FROM {fq('semantic_layer_profiles')} WHERE profile_id = '{pid_esc}'"
    )
    return {"deleted": True}


# --- Projects ---


@app.get("/api/semantic-layer/projects")
def list_projects():
    _ensure_semantic_layer_tables()
    try:
        return execute_sql(
            f"SELECT project_id, project_name, description, created_at, selected_tables, erd_json "
            f"FROM {fq('semantic_layer_projects')} ORDER BY created_at DESC"
        )
    except HTTPException as e:
        if e.status_code == 404:
            return []
        raise


@app.get("/api/semantic/metric-views")
def list_metric_views(status: Optional[str] = None, project_id: Optional[str] = None):
    """List metric views from the definitions table.

    Defaults to status='created'. Pass status='all' to return every non-superseded
    metric view (latest version only), or a comma-separated list like
    'applied,validated,created'.

    When the request includes 'applied', results are supplemented with metric
    views discovered from information_schema (table_type='METRIC_VIEW') so that
    MVs are visible even when metric_view_definitions is absent or stale.

    Optional project_id filter scopes results to a single project.
    """
    want_applied = status and "applied" in status.lower()
    _ensure_semantic_layer_tables()
    if status and status.lower() == "all":
        status_filter = "status != 'superseded'"
    elif status:
        vals = ", ".join(f"'{s.strip()}'" for s in status.split(",") if s.strip())
        status_filter = f"status IN ({vals})" if vals else "status = 'created'"
    else:
        status_filter = "status = 'created'"

    project_filter = ""
    if project_id:
        project_filter = f" AND project_id = '{project_id}'"

    # Primary source: definitions table (has richer metadata)
    rows = []
    q = (
        f"SELECT definition_id, metric_view_name, source_table, status, "
        f"genie_space_id, created_at, deployed_catalog, deployed_schema, project_id "
        f"FROM {fq('metric_view_definitions')} "
        f"WHERE {status_filter} AND status != 'superseded'{project_filter} "
        f"ORDER BY source_table, metric_view_name"
    )
    try:
        rows = execute_sql(q)
    except HTTPException as e:
        if e.status_code != 404:
            raise

    # Supplement with information_schema so MVs in UC are always discoverable
    # Skip when filtering by project -- information_schema has no project concept
    if want_applied and not project_id:
        known = {r["metric_view_name"] for r in rows if r.get("status") == "applied"}
        try:
            uc_rows = execute_sql(
                "SELECT table_catalog, table_schema, table_name "
                "FROM system.information_schema.tables "
                "WHERE table_type = 'METRIC_VIEW' "
                "ORDER BY table_catalog, table_schema, table_name"
            )
            for r in uc_rows:
                if r["table_name"] not in known:
                    rows.append({
                        "definition_id": None,
                        "metric_view_name": r["table_name"],
                        "source_table": None,
                        "status": "applied",
                        "genie_space_id": None,
                        "created_at": None,
                        "deployed_catalog": r["table_catalog"],
                        "deployed_schema": r["table_schema"],
                    })
        except Exception as e:
            logger.warning("information_schema metric view discovery failed: %s", e)
    return rows


@app.post("/api/semantic-layer/projects")
def create_project(req: SemanticProjectRequest):
    _ensure_semantic_layer_tables()
    from datetime import datetime as _dt

    pid = str(_uuid.uuid4())
    now = _dt.utcnow().isoformat()
    name_esc = req.project_name.replace("'", "''")
    desc_esc = req.description.replace("'", "''")
    # Column-explicit INSERT so adding columns (e.g. erd_json) never shifts values.
    execute_sql(
        f"INSERT INTO {fq('semantic_layer_projects')} "
        f"(project_id, project_name, description, created_at, selected_tables) VALUES "
        f"('{pid}', '{name_esc}', '{desc_esc}', '{now}', NULL)"
    )
    return {"project_id": pid, "project_name": req.project_name}


@app.delete("/api/semantic-layer/projects/{project_id}")
def delete_project(project_id: str):
    _ensure_semantic_layer_tables()
    execute_sql(
        f"DELETE FROM {fq('semantic_layer_projects')} WHERE project_id = '{project_id}'"
    )
    execute_sql(
        f"UPDATE {fq('metric_view_definitions')} SET project_id = NULL "
        f"WHERE project_id = '{project_id}'"
    )
    return {"deleted": True}


class ProjectTablesUpdate(BaseModel):
    selected_tables: list[str]


@app.patch("/api/semantic-layer/projects/{project_id}/tables")
def update_project_tables(project_id: str, req: ProjectTablesUpdate):
    _ensure_semantic_layer_tables()
    tables_json = json.dumps(req.selected_tables).replace("'", "''")
    execute_sql(
        f"UPDATE {fq('semantic_layer_projects')} SET selected_tables = '{tables_json}' "
        f"WHERE project_id = '{project_id}'"
    )
    return {"project_id": project_id, "selected_tables": req.selected_tables}


class ProjectErdUpdate(BaseModel):
    erd_json: dict


@app.patch("/api/semantic-layer/projects/{project_id}/erd")
def update_project_erd(project_id: str, req: ProjectErdUpdate):
    """Persist the user's confirmed ERD (fact/dim roles + layout) for a project.

    Join edits are persisted separately through the FK endpoints
    (/api/analytics/fk-add, /fk-review) so they feed the analytics pipeline and
    lock against re-runs; this stores only the node designations + layout that
    have no other home.
    """
    _ensure_semantic_layer_tables()
    erd_str = json.dumps(req.erd_json).replace("'", "''")
    execute_sql(
        f"UPDATE {fq('semantic_layer_projects')} SET erd_json = '{erd_str}' "
        f"WHERE project_id = {_safe_sql_str(project_id)}"
    )
    # Invalidate the ERD recommendation cache so the next load reflects this save
    # instead of serving a pre-save recommendation for up to the 120s TTL. The
    # cache key varies by table list AND profile/project, so clear all entries
    # (small cache, maxsize=16) rather than trying to reconstruct the exact key.
    _erd_cache.clear()
    return {"project_id": project_id, "saved": True}


# --- In-app metric view generation ---

_sl_tasks: dict[str, dict] = {}


def _sl_vs_enrich(questions: list[str], selected_tables: set[str]) -> str:
    """Phase 1a: Vector Search per question to discover relevant tables/columns."""
    try:
        from agent.metadata_tools import _get_vs_index, VS_INDEX_SUFFIX
        vs_index_name = f"{out_catalog()}.{out_schema()}.{VS_INDEX_SUFFIX}"
        index = _get_vs_index(vs_index_name)
    except Exception:
        return ""

    seen = set()
    lines: list[str] = []
    for q in questions[:8]:
        try:
            results = index.similarity_search(
                query_text=q,
                columns=["doc_type", "content", "table_name", "entity_type"],
                num_results=5,
                query_type="HYBRID",
            )
            cols = results.get("manifest", {}).get("columns", [])
            col_names = [c.get("name", f"col{i}") for i, c in enumerate(cols)]
            for row in results.get("result", {}).get("data_array", []):
                match = dict(zip(col_names, row)) if col_names else {}
                tname = match.get("table_name", "")
                doc_type = match.get("doc_type", "")
                content = (match.get("content") or "")[:200]
                key = f"{doc_type}:{tname}:{content[:60]}"
                if key in seen or not content:
                    continue
                seen.add(key)
                is_new = tname and tname not in selected_tables
                tag = " [NOT SELECTED - consider adding]" if is_new else ""
                lines.append(f"  [{doc_type}] {tname}{tag}: {content}")
        except Exception:
            continue

    if not lines:
        return ""
    return "\nSEMANTIC SEARCH DISCOVERIES (relevant to business questions):\n" + "\n".join(lines[:25])


def _sl_graph_enrich(fq_tables: list[str]) -> str:
    """Phase 1b: 1-2 hop graph traversal from selected tables."""
    edges: list[str] = []
    for tname in fq_tables[:10]:
        tname_esc = tname.replace("'", "''")
        try:
            rows = graph_query(
                f"SELECT e.src, e.dst, e.relationship, e.edge_type, e.weight, e.join_expression "
                f"FROM public.graph_edges e "
                f"WHERE (e.src = '{tname_esc}' OR e.dst = '{tname_esc}') "
                f"AND e.edge_type IN ('references','contains','instance_of','same_domain','derives_from') "
                f"LIMIT 20"
            )
            for r in rows:
                expr = r.get("join_expression") or ""
                expr_str = f" JOIN: {expr}" if expr else ""
                line = f"  {r['src']} --[{r.get('relationship', r.get('edge_type', ''))}]--> {r['dst']}{expr_str}"
                if line not in edges:
                    edges.append(line)
        except Exception:
            continue

    # 2-hop: find paths through intermediate nodes
    if edges and len(fq_tables) > 1:
        table_set = set(fq_tables)
        try:
            in_clause = ", ".join(f"'{t.replace(chr(39), chr(39)+chr(39))}'" for t in fq_tables)
            hop2 = graph_query(
                f"SELECT DISTINCT e1.src as t1, e1.dst as mid, e2.dst as t2, "
                f"e1.relationship as r1, e2.relationship as r2, e2.join_expression "
                f"FROM public.graph_edges e1 "
                f"JOIN public.graph_edges e2 ON e1.dst = e2.src "
                f"WHERE e1.src IN ({in_clause}) AND e2.dst IN ({in_clause}) "
                f"AND e1.src != e2.dst "
                f"AND e1.edge_type IN ('references','contains','instance_of') "
                f"AND e2.edge_type IN ('references','contains','instance_of') "
                f"LIMIT 10"
            )
            for h in hop2:
                line = f"  {h['t1']} --[{h['r1']}]--> {h['mid']} --[{h['r2']}]--> {h['t2']}"
                if line not in edges:
                    edges.append(line)
        except Exception:
            pass

    if not edges:
        return ""
    return "\nGRAPH RELATIONSHIPS (structural join paths and entity connections):\n" + "\n".join(edges[:30])


def _sl_extra_sql_context(in_clause: str) -> str:
    """Phase 1c: ontology_relationships, column_properties, existing MVs, profiling."""
    parts: list[str] = []

    # Ontology relationships
    try:
        rel_rows = execute_sql(
            f"SELECT source_entity, target_entity, relationship_type, description "
            f"FROM {fq('ontology_relationships')} LIMIT 50"
        )
        if rel_rows:
            parts.append("\nONTOLOGY ENTITY RELATIONSHIPS:")
            for r in rel_rows:
                desc = f" ({r['description']})" if r.get("description") else ""
                parts.append(f"  {r['source_entity']} --[{r['relationship_type']}]--> {r['target_entity']}{desc}")
    except Exception:
        pass

    # Column properties
    try:
        cp_rows = execute_sql(
            f"SELECT table_name, column_name, property_name, property_value "
            f"FROM {fq('ontology_column_properties')} WHERE table_name IN ({in_clause}) LIMIT 100"
        )
        if cp_rows:
            parts.append("\nCOLUMN PROPERTY ANNOTATIONS:")
            by_col: dict[str, list[str]] = {}
            for cp in cp_rows:
                key = f"{cp['table_name']}.{cp['column_name']}"
                by_col.setdefault(key, []).append(f"{cp['property_name']}={cp['property_value']}")
            for col_key, props in list(by_col.items())[:40]:
                parts.append(f"  {col_key}: {', '.join(props)}")
    except Exception:
        pass

    # Existing metric view definitions (for deduplication)
    try:
        mv_rows = execute_sql(
            f"SELECT metric_view_name, source_table, status "
            f"FROM {fq('metric_view_definitions')} "
            f"WHERE status NOT IN ('superseded', 'deleted') LIMIT 30"
        )
        if mv_rows:
            parts.append("\nEXISTING METRIC VIEWS (avoid duplicating these):")
            for mv in mv_rows:
                parts.append(f"  {mv['metric_view_name']} (source: {mv['source_table']}, status: {mv['status']})")
    except Exception:
        pass

    # Profiling summaries
    try:
        prof_rows = execute_sql(
            f"SELECT table_name, column_name, distinct_count, null_count "
            f"FROM {fq('profiling_results')} WHERE table_name IN ({in_clause}) "
            f"AND (distinct_count IS NOT NULL OR null_count IS NOT NULL) LIMIT 100"
        )
        if prof_rows:
            parts.append("\nPROFILING SUMMARIES (cardinality/nulls -- use for dimension vs measure decisions):")
            for p in prof_rows:
                dc = p.get("distinct_count", "?")
                nc = p.get("null_count", "?")
                parts.append(f"  {p['table_name']}.{p['column_name']}: distinct={dc}, nulls={nc}")
    except Exception:
        pass

    return "\n".join(parts)


def _render_fk_context_lines(fk_rows: list[dict]) -> list[str]:
    """One context line per FK row for the metric-view planner.

    A composite key is ONE row (is_composite + join_condition, see
    composite_keys.py) and renders as a single predicate on every key column, so
    the planner joins on the full key. Ordinary FKs between the same two tables
    (orders.ship_addr_id and orders.bill_addr_id -> addresses.id) stay separate
    lines: AND-ing them would join only rows where both point to the same row.
    A row for one member column of a composite key on its own is dropped, as in
    erd_recommender._build_edges -- a join on that column alone fans out.
    execute_sql returns every value as a string, so flags go through _as_bool.
    """
    from dbxmetagen.composite_keys import composite_key_pairs
    from dbxmetagen.erd_recommender import _as_bool

    def _leaf(col: str) -> str:
        # Stored column may carry an FQ path prefix; keep the final segment.
        return (col or "").rsplit(".", 1)[-1]

    def _q(col: str) -> str:
        return f"`{col}`" if " " in col else col

    def _conf(fk: dict) -> float:
        try:
            return float(fk.get("final_confidence"))
        except (TypeError, ValueError):
            return 0.0

    rows = []
    members: dict[tuple, set] = {}
    for fk in fk_rows:
        pairs = (composite_key_pairs(fk.get("join_condition"), fk.get("src_column"), fk.get("dst_column"))
                 if _as_bool(fk.get("is_composite")) else [])
        rows.append((fk, pairs))
        if pairs:
            key = ((fk.get("src_table") or "").lower(), (fk.get("dst_table") or "").lower())
            members.setdefault(key, set()).update((s.lower(), d.lower()) for s, d in pairs)

    lines = []
    for fk, pairs in rows:
        src_t, dst_t = fk.get("src_table") or "", fk.get("dst_table") or ""
        if pairs:
            terms = [f"{src_t}.{_q(s)} = {dst_t}.{_q(d)}" for s, d in pairs]
            lines.append(
                f"  COMPOSITE KEY ({len(terms)} columns -- join on ALL of them): "
                + " AND ".join(terms) + f" (confidence {_conf(fk):.2f})"
            )
            continue
        sc, dc = _leaf(fk.get("src_column")), _leaf(fk.get("dst_column"))
        st, dt = src_t.lower(), dst_t.lower()
        if (sc.lower(), dc.lower()) in members.get((st, dt), set()) or \
                (dc.lower(), sc.lower()) in members.get((dt, st), set()):
            continue
        lines.append(f"  {src_t}.{_q(sc)} = {dst_t}.{_q(dc)} (confidence {_conf(fk):.2f})")
    return lines


def _build_sl_context(
    tables: list[str], cat: str, sch: str, questions: list[str] | None = None,
    business_context: str | None = None, profile_id: str | None = None,
) -> str:
    """Build enriched context from KB tables, Vector Search, graph, and ontology. Cached 120s."""
    q_key = ",".join(sorted(questions)) if questions else ""
    cache_key = f"{current_output()}|{cat}.{sch}:" + ",".join(sorted(tables)) + ":" + q_key + ":" + (profile_id or "")
    with _sl_context_lock:
        if cache_key in _sl_context_cache:
            return _sl_context_cache[cache_key]

    fq_tables = []
    for t in tables:
        if "." in t:
            fq_tables.append(t)
        else:
            fq_tables.append(f"{cat}.{sch}.{t}")
    in_clause = ", ".join(f"'{t}'" for t in fq_tables)
    selected_set = set(fq_tables)

    # --- Core SQL context (original) ---
    parts: list[str] = []
    if business_context and business_context.strip():
        parts.append(
            f"BUSINESS CONTEXT (provided by the user -- this defines the semantic frame for all analysis):\n{business_context.strip()}"
        )
    table_rows = execute_sql(
        f"SELECT table_name, comment, domain, subdomain, has_pii, has_phi FROM {fq('table_knowledge_base')} "
        f"WHERE table_name IN ({in_clause})"
    )
    col_rows = execute_sql(
        f"SELECT table_name, column_name, data_type, comment, classification "
        f"FROM {fq('column_knowledge_base')} WHERE table_name IN ({in_clause})"
    )
    col_by_table: dict[str, list] = {}
    for c in col_rows:
        col_by_table.setdefault(c["table_name"], []).append(c)

    fk_rows = []
    try:
        # Composite-key FK members can score below the single-column threshold
        # (a secondary key column like base_dt has lower standalone containment),
        # so admit is_composite rows regardless of confidence -- otherwise a true
        # composite join (e.g. guid+base_dt) is hidden from the planner and the LLM
        # fabricates a partial-key join that fans out.
        _ensure_fk_relationship_columns()
        fk_rows = execute_sql(
            f"SELECT src_table, dst_table, src_column, dst_column, final_confidence, "
            f"is_composite, join_condition "
            f"FROM {fq('fk_predictions')} WHERE is_fk = 'true' "
            f"AND (final_confidence >= 0.85 OR is_composite = TRUE) "
            f"AND (src_table IN ({in_clause}) OR dst_table IN ({in_clause}))"
        )
    except HTTPException:
        pass

    ont_rows = []
    try:
        ont_rows = execute_sql(
            f"SELECT entity_type, source_tables, description FROM {fq('ontology_entities')} WHERE confidence >= 0.4"
        )
    except HTTPException:
        pass
    entity_map: dict[str, dict] = {}
    for o in ont_rows:
        src_tables = o.get("source_tables") or ""
        if isinstance(src_tables, str):
            try:
                src_tables = json.loads(src_tables)
            except (json.JSONDecodeError, TypeError):
                src_tables = [src_tables] if src_tables else []
        for t in src_tables:
            entity_map[t] = {"type": o["entity_type"], "description": o.get("description", "")}

    # Ontology relationships for cross-entity context
    ont_rels = []
    try:
        ont_rels = execute_sql(
            f"SELECT src_entity_type, dst_entity_type, relationship_name, cardinality "
            f"FROM {fq('ontology_relationships')} WHERE confidence >= 0.4 LIMIT 50"
        )
    except (HTTPException, Exception):
        pass

    pii_tables = {t["table_name"] for t in table_rows if t.get("has_pii")}
    phi_tables = {t["table_name"] for t in table_rows if t.get("has_phi")}

    for t in table_rows:
        tname = t["table_name"]
        ent_info = entity_map.get(tname, {})
        ent_type = ent_info.get("type", "")
        ent_desc = ent_info.get("description", "")
        ent_str = f" Entity: {ent_type}" if ent_type else ""
        if ent_desc:
            ent_str += f" -- {ent_desc}"
        pii_tag = ""
        if tname in pii_tables:
            pii_tag += " [PII]"
        if tname in phi_tables:
            pii_tag += " [PHI]"
        line = f"Table: {tname} (Comment: \"{t.get('comment', '')}\" Domain: {t.get('domain', '')} / {t.get('subdomain', '')}){ent_str}{pii_tag}"
        cols = col_by_table.get(tname, [])
        if len(cols) > 80:
            fk_cols = {fk["src_column"] for fk in fk_rows if fk["src_table"] == tname}
            fk_cols |= {fk["dst_column"] for fk in fk_rows if fk["dst_table"] == tname}
            prioritized = sorted(cols, key=lambda c: (
                c["column_name"] not in fk_cols,
                not bool(c.get("comment")),
                c.get("column_name", ""),
            ))
            cols = prioritized[:80]
        is_pii_table = tname in pii_tables or tname in phi_tables
        col_strs = []
        for c in cols:
            cls = (c.get("classification") or "").lower()
            col_tag = ""
            if is_pii_table and any(k in cls for k in ("pii", "phi", "personal", "sensitive", "name", "email", "ssn", "phone", "address", "dob")):
                col_tag = " [PII]"
            cn = c['column_name']
            cn_d = f"`{cn}`" if " " in cn else cn
            col_strs.append(f"  - {cn_d} {c.get('data_type', '')} : {c.get('comment', '')}{col_tag}")
        parts.append(
            line + "\n  Columns:\n" + "\n".join(col_strs) if col_strs else line
        )

    if fk_rows:
        parts.append("\nFOREIGN KEY RELATIONSHIPS:")
        parts.extend(_render_fk_context_lines(fk_rows))

    if ont_rels:
        parts.append("\nENTITY RELATIONSHIPS (use for cross-entity join and metric design):")
        for r in ont_rels:
            card = r.get("cardinality", "")
            card_str = f" ({card})" if card else ""
            parts.append(f"  {r.get('src_entity_type', '')} --{r.get('relationship_name', '')}--> {r.get('dst_entity_type', '')}{card_str}")

    # Ontology metric suggestions
    metric_rows = []
    try:
        metric_rows = execute_sql(
            f"SELECT metric_name, description, entity_id, aggregation_type, source_field, filter_condition "
            f"FROM {fq('ontology_metrics')}"
        )
    except (HTTPException, Exception):
        pass
    if metric_rows:
        parts.append(
            "\nONTOLOGY METRIC SUGGESTIONS (use as hints for measures/dimensions):"
        )
        for m in metric_rows:
            line = f"  - {m.get('metric_name', '')}: {m.get('description', '')}"
            if m.get("aggregation_type") and m.get("source_field"):
                line += f"  -> {m['aggregation_type']}({m['source_field']})"
            if m.get("filter_condition"):
                line += f" WHERE {m['filter_condition']}"
            parts.append(line)

    # Fallback to information_schema when KB is empty -- supports multi-schema
    if not table_rows:
        tables_by_location: dict[tuple[str, str], list[str]] = {}
        for t in fq_tables:
            t_parts = t.split(".")
            if len(t_parts) == 3:
                tables_by_location.setdefault((t_parts[0], t_parts[1]), []).append(t_parts[2])
            else:
                tables_by_location.setdefault((cat, sch), []).append(t_parts[-1])
        for (t_cat, t_sch), t_names in tables_by_location.items():
            short_clause = ", ".join(f"'{t}'" for t in t_names)
            info_cols = execute_sql(
                f"SELECT table_name, column_name, data_type "
                f"FROM system.information_schema.columns "
                f"WHERE table_catalog = '{t_cat}' AND table_schema = '{t_sch}' AND table_name IN ({short_clause})"
            )
            col_by_tbl: dict[str, list] = {}
            for c in info_cols:
                col_by_tbl.setdefault(c["table_name"], []).append(c)
            for tname, cols in col_by_tbl.items():
                col_strs = [
                    f"  - {c['column_name']} {c.get('data_type', '')}" for c in cols
                ]
                parts.append(
                    f"Table: {t_cat}.{t_sch}.{tname}\n  Columns:\n" + "\n".join(col_strs)
                )

    # --- Phase 1 enrichment: VS, Graph, Extended SQL (parallel) ---
    enrichment_parts: list[str] = []
    with _xc.ContextThreadPoolExecutor(max_workers=3) as pool:
        futures = {}
        if questions:
            futures["vs"] = pool.submit(_sl_vs_enrich, questions, selected_set)
        futures["graph"] = pool.submit(_sl_graph_enrich, fq_tables)
        futures["sql_ext"] = pool.submit(_sl_extra_sql_context, in_clause)

        for key, fut in futures.items():
            try:
                result_str = fut.result(timeout=30)
                if result_str:
                    enrichment_parts.append(result_str)
            except Exception as exc:
                logger.warning("SL context enrichment '%s' failed: %s", key, exc)

    # KPI library enrichment (skip gracefully if table doesn't exist yet)
    try:
        # Ensure the table + resolved_table column exist before selecting it.
        # On an upgraded deployment the pre-existing kpi_definitions table lacks
        # resolved_table until an ALTER runs; without this, the SELECT below would
        # throw and the outer `except: pass` would silently drop ALL KPI context.
        _ensure_kpi_table()
        kpi_where = f" WHERE profile_id = '{profile_id.replace(chr(39), chr(39)*2)}'" if profile_id else ""
        kpi_rows = execute_sql(
            f"SELECT name, description, formula, domain, target_tables, validation_status, resolved_table FROM {fq('kpi_definitions')}{kpi_where}"
        )
        if kpi_rows:
            fq_lower = {t.lower() for t in fq_tables} | {t.split(".")[-1].lower() for t in fq_tables}
            # Filter KPIs to those whose target_tables overlap with selected tables,
            # excluding confirmed-invalid ones (their formula resolves against no
            # target table -- feeding them to the LLM only wastes tokens and invites
            # hallucinated columns). valid / empty / unchecked / skipped are kept.
            relevant = []
            for k in kpi_rows:
                if (k.get("validation_status") or "").lower() == "invalid":
                    continue
                kt = k.get("target_tables") or []
                if isinstance(kt, str):
                    try:
                        kt = json.loads(kt)
                    except Exception:
                        kt = [kt]
                kt_set = {t.lower() for t in kt} | {t.split(".")[-1].lower() for t in kt}
                if not kt or kt_set & fq_lower:
                    # Bind each KPI to the ONE table its formula belongs to, so the
                    # LLM implements it in the right view instead of dropping it when
                    # its columns aren't visible in whatever view it picked.
                    bind = (k.get("resolved_table") or "").strip()
                    if not bind:
                        overlap = [t for t in kt if t.lower() in fq_lower or t.split(".")[-1].lower() in fq_lower]
                        bind = kt[0] if len(kt) == 1 else (overlap[0] if overlap else (kt[0] if kt else ""))
                    relevant.append((k, bind))
            if relevant:
                kpi_block = (
                    "\nREQUIRED KPIs -- implement each as a measure in the metric view built on its\n"
                    "indicated source table. Do NOT silently drop a KPI: only skip one if its columns\n"
                    "genuinely do not exist in that table (and such cases should be rare here, since\n"
                    "each KPI's formula was validated against its source table)."
                )
                # Group by bind table so KPIs cluster with the view that implements them.
                by_table = {}
                for k, bind in relevant:
                    by_table.setdefault(bind or "(any selected table)", []).append(k)
                for tbl, ks in by_table.items():
                    kpi_block += f"\n  Source table {tbl}:"
                    for k in ks:
                        kpi_block += f"\n    - {k['name']} ({k.get('domain', '')}): {k.get('description', '')} | Formula: {k.get('formula', 'N/A')}"
                parts.append(kpi_block)
    except Exception:
        pass

    # Schema profile: adaptive signal so LLM calibrates output complexity
    from dbxmetagen.semantic_layer import profile_schema
    sp = profile_schema(fq_tables, fk_rows)
    parts.append(sp["profile_text"])

    result = "\n".join(parts) + "\n".join(enrichment_parts)
    with _sl_context_lock:
        _sl_context_cache[cache_key] = result
    return result


_FEW_SHOT_BY_DOMAIN = {
    "sales": """\
INPUT tables:
  sales.orders columns: [order_id BIGINT, customer_id BIGINT, order_date DATE, total_amount DECIMAL(10,2), region STRING, status STRING, is_returned BOOLEAN]
  sales.customers columns: [id BIGINT, name STRING, segment STRING, signup_date DATE]
  FK: orders.customer_id -> customers.id (confidence 0.95)
INPUT questions:
  1. What is total revenue by region?  2. How many orders per month?  3. What is the fulfillment rate by segment?
OUTPUT:
[
  {"name": "order_performance_metrics", "source": "sales.orders",
   "comment": "Order performance including revenue, fulfillment rates, and return analysis",
   "filter": "status IS NOT NULL",
   "dimensions": [
     {"name": "Order Month", "expr": "DATE_TRUNC('MONTH', order_date)", "comment": "Month of order placement"},
     {"name": "Region", "expr": "region", "comment": "Sales region", "display_name": "Sales Region", "synonyms": ["territory", "area", "geo"]},
     {"name": "Customer Segment", "expr": "segment", "comment": "Customer segment from joined customers table"},
     {"name": "Customer Tier", "expr": "CASE WHEN segment IN ('Enterprise', 'Strategic') THEN 'Top Tier' WHEN segment = 'Mid-Market' THEN 'Growth' ELSE 'Standard' END", "comment": "Customer tier grouping"}],
   "measures": [
     {"name": "Total Revenue", "expr": "SUM(total_amount)", "comment": "Sum of all order values", "display_name": "Total Revenue", "synonyms": ["revenue", "total sales", "gross revenue"], "format": {"type": "currency"}},
     {"name": "Avg Order Value", "expr": "AVG(total_amount)", "comment": "Average order amount", "display_name": "Avg Order Value", "synonyms": ["AOV", "average order size"], "format": {"type": "currency"}},
     {"name": "Revenue per Customer", "expr": "SUM(total_amount) / NULLIF(COUNT(DISTINCT customer_id), 0)", "comment": "Average revenue per unique customer", "display_name": "Revenue per Customer", "synonyms": ["ARPC", "per-customer revenue"], "format": {"type": "currency"}},
     {"name": "Fulfillment Rate", "expr": "SUM(CASE WHEN status = 'fulfilled' THEN 1 ELSE 0 END) * 1.0 / NULLIF(COUNT(*), 0)", "comment": "Fraction of orders fulfilled", "display_name": "Fulfillment Rate", "synonyms": ["fill rate", "completion rate"], "format": {"type": "percentage"}},
     {"name": "Fulfilled Revenue", "expr": "SUM(total_amount) FILTER (WHERE status = 'fulfilled')", "comment": "Revenue from fulfilled orders only", "display_name": "Fulfilled Revenue", "synonyms": ["completed revenue"], "format": {"type": "currency"}},
     {"name": "30-Day Rolling Avg Revenue", "expr": "AVG(SUM(total_amount))", "window": [{"order": "order_date", "range": "trailing 30 day", "semiadditive": "last"}], "comment": "Rolling 30-day average of daily revenue", "display_name": "30-Day Rolling Avg Revenue", "format": {"type": "currency", "currency_code": "USD"}}],
   "joins": [{"name": "customers", "source": "sales.customers", "on": "source.customer_id = customers.id"}]}
]""",
    "healthcare": """\
INPUT tables:
  clinical.encounters columns: [encounter_id BIGINT, patient_id BIGINT, provider_id BIGINT, admit_date DATE, discharge_date DATE, encounter_type STRING, department STRING, total_charges DECIMAL(12,2), status STRING]
  clinical.patients columns: [patient_id BIGINT, birth_date DATE, gender STRING, zip_code STRING, insurance_type STRING]
  FK: encounters.patient_id -> patients.patient_id (confidence 0.92)
INPUT questions:
  1. What is the average length of stay by department?  2. What is the readmission rate within 30 days?  3. How does patient volume trend by month?
OUTPUT:
[
  {"name": "encounter_throughput_metrics", "source": "clinical.encounters",
   "comment": "Encounter volume, throughput, and clinical outcome metrics",
   "filter": "status != 'cancelled'",
   "dimensions": [
     {"name": "Admit Month", "expr": "DATE_TRUNC('MONTH', admit_date)", "comment": "Month of admission"},
     {"name": "Department", "expr": "department", "comment": "Clinical department", "display_name": "Clinical Department", "synonyms": ["unit", "service line", "ward"]},
     {"name": "Encounter Type", "expr": "encounter_type", "comment": "Inpatient, outpatient, ED, etc."},
     {"name": "Insurance Type", "expr": "insurance_type", "comment": "Patient insurance from joined patients table"}],
   "measures": [
     {"name": "Encounter Count", "expr": "COUNT(*)", "comment": "Total encounters", "display_name": "Encounter Count", "synonyms": ["visits", "admissions", "total encounters"], "format": {"type": "number"}},
     {"name": "Unique Patients", "expr": "COUNT(DISTINCT patient_id)", "comment": "Distinct patient count", "display_name": "Unique Patients", "synonyms": ["patient count", "distinct patients"], "format": {"type": "number"}},
     {"name": "Avg Length of Stay", "expr": "AVG(DATEDIFF(discharge_date, admit_date))", "comment": "Average days from admit to discharge", "display_name": "Avg Length of Stay", "synonyms": ["ALOS", "average LOS", "mean stay duration"], "format": {"type": "number"}},
     {"name": "Encounters per Patient", "expr": "COUNT(*) * 1.0 / NULLIF(COUNT(DISTINCT patient_id), 0)", "comment": "Average visits per patient", "display_name": "Encounters per Patient", "synonyms": ["visits per patient"], "format": {"type": "number"}},
     {"name": "Total Charges", "expr": "SUM(total_charges)", "comment": "Sum of encounter charges", "display_name": "Total Charges", "synonyms": ["total cost", "charges"], "format": {"type": "currency"}},
     {"name": "Charge per Encounter", "expr": "SUM(total_charges) / NULLIF(COUNT(*), 0)", "comment": "Average charge per encounter", "display_name": "Charge per Encounter", "synonyms": ["cost per visit", "avg charge"], "format": {"type": "currency"}}],
   "joins": [{"name": "patients", "source": "clinical.patients", "on": "source.patient_id = patients.patient_id"}]}
]""",
    "finance": """\
INPUT tables:
  finance.transactions columns: [txn_id BIGINT, account_id BIGINT, txn_date DATE, amount DECIMAL(12,2), txn_type STRING, category STRING, is_fraud BOOLEAN]
  finance.accounts columns: [account_id BIGINT, customer_name STRING, account_type STRING, opened_date DATE, region STRING]
  FK: transactions.account_id -> accounts.account_id (confidence 0.94)
INPUT questions:
  1. What is the total transaction volume by category?  2. What is the fraud rate by account type?  3. How has monthly deposit growth trended?
OUTPUT:
[
  {"name": "transaction_risk_metrics", "source": "finance.transactions",
   "comment": "Transaction volume, fraud rates, and financial flow analysis",
   "dimensions": [
     {"name": "Transaction Month", "expr": "DATE_TRUNC('MONTH', txn_date)", "comment": "Month of transaction"},
     {"name": "Category", "expr": "category", "comment": "Transaction category", "display_name": "Transaction Category", "synonyms": ["type", "txn category", "classification"]},
     {"name": "Account Type", "expr": "account_type", "comment": "Account classification from joined accounts"}],
   "measures": [
     {"name": "Transaction Count", "expr": "COUNT(*)", "comment": "Total transactions", "display_name": "Transaction Count", "synonyms": ["txn count", "number of transactions"], "format": {"type": "number"}},
     {"name": "Total Amount", "expr": "SUM(amount)", "comment": "Sum of transaction amounts", "display_name": "Total Transaction Amount", "synonyms": ["total value", "transaction volume", "sum of amounts"], "format": {"type": "currency"}},
     {"name": "Avg Transaction Size", "expr": "AVG(amount)", "comment": "Average transaction amount", "display_name": "Avg Transaction Size", "synonyms": ["average txn amount"], "format": {"type": "currency"}},
     {"name": "Fraud Rate", "expr": "SUM(CASE WHEN is_fraud = TRUE THEN 1 ELSE 0 END) * 1.0 / NULLIF(COUNT(*), 0)", "comment": "Fraction of flagged transactions", "display_name": "Fraud Rate", "synonyms": ["fraud percentage", "suspicious rate", "fraud ratio"], "format": {"type": "percentage"}},
     {"name": "Deposit Volume", "expr": "SUM(amount) FILTER (WHERE txn_type = 'deposit')", "comment": "Total deposit inflows", "display_name": "Deposit Volume", "synonyms": ["deposit total", "inflows"], "format": {"type": "currency"}}],
   "joins": [{"name": "accounts", "source": "finance.accounts", "on": "source.account_id = accounts.account_id"}]}
]""",
    "project_management": """\
INPUT tables:
  pm.tasks columns: [task_id BIGINT, project_id BIGINT, assignee_id BIGINT, title STRING, status STRING, priority STRING, created_date DATE, due_date DATE, completed_date DATE, estimated_hours DECIMAL(6,1), actual_hours DECIMAL(6,1)]
  pm.projects columns: [project_id BIGINT, name STRING, department STRING, start_date DATE, target_date DATE, status STRING]
  FK: tasks.project_id -> projects.project_id (confidence 0.95)
INPUT questions:
  1. Which projects have the most overdue tasks?  2. What is the on-time completion rate?  3. How does effort estimation accuracy vary by project?
OUTPUT:
[
  {"name": "task_delivery_metrics", "source": "pm.tasks",
   "comment": "Task delivery, effort accuracy, and project health metrics",
   "filter": "status IS NOT NULL",
   "dimensions": [
     {"name": "Created Month", "expr": "DATE_TRUNC('MONTH', created_date)", "comment": "Month task was created"},
     {"name": "Priority", "expr": "priority", "comment": "Task priority level", "display_name": "Task Priority", "synonyms": ["urgency", "severity", "importance"]},
     {"name": "Project Name", "expr": "name", "comment": "Project name from joined projects table"},
     {"name": "Department", "expr": "department", "comment": "Department from joined projects table"}],
   "measures": [
     {"name": "Task Count", "expr": "COUNT(*)", "comment": "Total tasks", "display_name": "Task Count", "synonyms": ["number of tasks", "total items", "ticket count"], "format": {"type": "number"}},
     {"name": "Completed Tasks", "expr": "SUM(CASE WHEN status = 'done' THEN 1 ELSE 0 END)", "comment": "Number of completed tasks", "display_name": "Completed Tasks", "synonyms": ["done tasks", "finished tasks"], "format": {"type": "number"}},
     {"name": "On-Time Rate", "expr": "SUM(CASE WHEN completed_date <= due_date THEN 1 ELSE 0 END) * 1.0 / NULLIF(SUM(CASE WHEN status = 'done' THEN 1 ELSE 0 END), 0)", "comment": "Fraction of tasks completed by due date", "display_name": "On-Time Rate", "synonyms": ["on-time delivery rate", "punctuality rate", "SLA compliance"], "format": {"type": "percentage"}},
     {"name": "Avg Cycle Time Days", "expr": "AVG(DATEDIFF(completed_date, created_date))", "comment": "Average days from creation to completion", "display_name": "Avg Cycle Time", "synonyms": ["lead time", "turnaround time"], "format": {"type": "number"}},
     {"name": "Effort Accuracy", "expr": "AVG(actual_hours / NULLIF(estimated_hours, 0))", "comment": "Ratio of actual to estimated hours (1.0 = perfect)", "display_name": "Effort Accuracy", "synonyms": ["estimation accuracy", "effort ratio"], "format": {"type": "number"}},
     {"name": "Overdue Tasks", "expr": "SUM(CASE WHEN due_date < CURRENT_DATE() AND status != 'done' THEN 1 ELSE 0 END)", "comment": "Tasks past due date still open", "display_name": "Overdue Tasks", "synonyms": ["late tasks", "past-due items"], "format": {"type": "number"}}],
   "joins": [{"name": "projects", "source": "pm.projects", "on": "source.project_id = projects.project_id"}]}
]""",
}


def _select_few_shot(context: str) -> str:
    """Pick the best few-shot example based on domain keywords in the context."""
    ctx_lower = context.lower()
    scores: dict[str, int] = {}
    domain_keywords = {
        "healthcare": ["patient", "encounter", "provider", "clinical", "diagnosis", "admit", "discharge", "readmission", "icd", "npi"],
        "finance": ["transaction", "account", "ledger", "balance", "deposit", "withdrawal", "fraud", "loan", "interest", "portfolio"],
        "sales": ["order", "customer", "revenue", "product", "invoice", "shipment", "discount", "cart", "purchase"],
        "project_management": ["project", "task", "milestone", "sprint", "resource", "assignment", "issue", "ticket", "backlog", "epic", "story", "incident"],
    }
    for domain, keywords in domain_keywords.items():
        scores[domain] = sum(1 for kw in keywords if kw in ctx_lower)
    best = max(scores, key=scores.get) if max(scores.values()) > 0 else "sales"
    return _FEW_SHOT_BY_DOMAIN[best]


def _load_reference_rules() -> str:
    """Load metric-view quality guidance from metric_view_reference.json.

    Injected into the plan/generate prompts. Pulls the modeling principles and
    fact/dimension model (so the agent sources from facts and joins to dims)
    plus the anti-patterns and self-check list. This JSON is the single source
    of truth for metric-view quality -- edit it (not the prompt strings) to
    change generation behavior.
    """
    ref_path = os.path.join(os.path.dirname(__file__), "..", "..", "..", "configurations", "agent_references", "metric_view_reference.json")
    try:
        with open(ref_path) as f:
            ref = json.load(f)
    except Exception:
        return ""
    parts = []
    if ref.get("guiding_principles"):
        parts.append("MODELING PRINCIPLES:")
        for gp in ref["guiding_principles"]:
            parts.append(f"  - {gp}")
    fdm = ref.get("fact_dimension_model")
    if isinstance(fdm, dict):
        parts.append("FACT/DIMENSION MODEL:")
        for k, v in fdm.items():
            if k == "description":
                continue
            parts.append(f"  - {k}: {v}")
    if ref.get("anti_patterns"):
        parts.append("ANTI-PATTERNS (NEVER do these):")
        for ap in ref["anti_patterns"]:
            parts.append(f"  - {ap}")
    if ref.get("validation_checklist"):
        parts.append("SELF-CHECK before outputting:")
        for vc in ref["validation_checklist"]:
            parts.append(f"  - {vc}")
    return "\n".join(parts)


def _load_plan_rules() -> str:
    """Lean modeling guidance for the PLAN prompt (no SQL-expression detail).

    The plan has no SQL, so it pulls only the modeling principles, fact/dimension
    model, and anti-patterns from metric_view_reference.json -- keeping the plan
    prompt focused on structure while staying single-sourced with the generate
    prompt's fuller rules.
    """
    ref_path = os.path.join(os.path.dirname(__file__), "..", "..", "..", "configurations", "agent_references", "metric_view_reference.json")
    try:
        with open(ref_path) as f:
            ref = json.load(f)
    except Exception:
        return ""
    parts = []
    if ref.get("guiding_principles"):
        parts.append("MODELING PRINCIPLES:")
        for gp in ref["guiding_principles"]:
            parts.append(f"  - {gp}")
    fdm = ref.get("fact_dimension_model")
    if isinstance(fdm, dict):
        parts.append("FACT/DIMENSION MODEL:")
        for k, v in fdm.items():
            if k == "description":
                continue
            parts.append(f"  - {k}: {v}")
    if ref.get("anti_patterns"):
        parts.append("PLANNING ANTI-PATTERNS (NEVER do these):")
        for ap in ref["anti_patterns"]:
            parts.append(f"  - {ap}")
    return "\n".join(parts)


_PLAN_RULES_BLOCK = _load_plan_rules()


_REFERENCE_RULES_BLOCK = _load_reference_rules()


def _build_prompt(questions: list[str], context: str, generation_style: str = "comprehensive") -> str:
    q_block = "\n".join(f"  {i+1}. {q}" for i, q in enumerate(questions))
    few_shot = _select_few_shot(context)
    if generation_style == "targeted":
        org_block = (
            "ORGANIZING PRINCIPLE -- grain first, theme second:\n"
            "- Each metric view declares its grain via its source table "
            "(one row = one encounter, one order line, one prescription fill, etc.)\n"
            "- All measures in a view must be valid at that grain. Do NOT mix measures that imply "
            "different grains (e.g. patient-level counts alongside encounter-level rates in a single encounters-sourced view)\n"
            "- Within a single grain, create SEPARATE views for different analytical themes "
            "(e.g. from the same encounters table: one view for throughput analysis, another for staffing efficiency, "
            "another for readmission patterns)\n"
            "- Name views to reflect both grain and theme: encounter_throughput_metrics, prescription_fill_channel_analysis\n"
            "- When no FK relationships or join paths are available, create simple single-table metric views with direct aggregations. Do NOT fabricate joins. "
            "Dimension-only views (sourced from a dimension table with no joins) are valid for entity-level analytics (e.g. customer counts by region)"
        )
    else:
        org_block = (
            "ORGANIZING PRINCIPLE -- one comprehensive view per fact-table grain:\n"
            "- Each metric view declares its grain via its source table. All measures must be valid at that grain.\n"
            "- Prefer ONE broad view per grain with all relevant measures and dimensions. "
            "The consumer (Genie, agent, SQL) selects dimensions/measures per query.\n"
            "- Split into multiple views from the same source ONLY when the persistent filter, "
            "join path, or grain changes -- NOT because of different \"themes\".\n"
            "- When no FK relationships or join paths are available, create simple single-table metric views with direct aggregations. Do NOT fabricate joins. "
            "Dimension-only views (sourced from a dimension table with no joins) are valid for entity-level analytics (e.g. customer counts by region)"
        )
    return f"""You are a data modeler building a semantic layer for Databricks Unity Catalog.

TASK: Generate metric view definitions (as a JSON array) that enable answering the business questions below.

{org_block}

ANALYTICAL QUALITY (HIGHEST PRIORITY):
- Every metric view MUST include at least one RATIO measure (x / NULLIF(y, 0)) and one computed dimension (CASE, DATE_TRUNC)
- Include RATE measures (conditional_count * 1.0 / NULLIF(total, 0)) for any entity with status/outcome columns
- Every KPI listed in the REQUIRED KPIs section SHOULD appear as a measure in at least one metric view. Adapt KPI formulas into valid measure expressions (rewrite any window functions like OVER() into the metric view "window" property or FILTER syntax -- raw SQL OVER() is not supported). If a KPI cannot be implemented, skip it silently -- do NOT mention it in comments
- When Entity types are annotated: People -> counts, rates, segmentation; Transactions -> volumes, values, time-based rates; Resources -> utilization, efficiency ratios
- Use COLUMN PROPERTY ANNOTATIONS: is_temporal -> date dimensions; is_categorical -> grouping dims; is_identifier -> count-distinct measures
- Use PROFILING SUMMARIES: low-cardinality (< 50 distinct) -> dimensions; high-cardinality -> measure inputs or filters
- Skip non-quantitative questions (document search, free-text lookups) silently

JOIN AND RELATIONSHIP RULES:
- Include joins for FK relationships where the join is relevant to the metric being computed and confidence is high.
- Not all FKs need to be used -- join only where the FK supports meaningful cross-table measures or dimensions.
- STAR SCHEMA (default): root joins reference "source" on one side: {{"name": "dim", "source": "catalog.schema.dim", "on": "source.fk = dim.pk"}}
- SNOWFLAKE / NESTED JOINS: for dimension hierarchies (e.g. customer -> nation -> region), nest child joins inside the parent join's "joins" array. Child "on" references the PARENT alias, not "source":
  {{"name": "customer", "source": "...", "on": "source.customer_id = customer.id", "joins": [{{"name": "nation", "source": "...", "on": "customer.nation_id = nation.id"}}]}}
  Limit nesting to 2 levels (source -> dim -> sub-dim). Use nested joins when JOIN PATHS in the metadata show multi-hop FK chains.
- COLUMN REFERENCING: Use "source.col" for source columns, "alias.col" for flat joins. For NESTED joins use the full dot-path: "customer.nation.name" not "nation.name".
- Include joins when FK relationships OR GRAPH RELATIONSHIPS show a valid path
- Cross-table metrics are encouraged when FKs exist: join fact tables to dimension tables for breakdowns and ratios
- Do NOT join the same physical table via multiple paths unless each join serves a genuinely different FK role (e.g. ship_to_address vs bill_to_address). If the source has a direct FK to a dimension, do not also reach it through a nested chain.
- EXISTING METRIC VIEWS: do NOT duplicate -- build on existing coverage

STRUCTURE:
- Every view needs at least one measure, one dimension, a top-level "comment", and comments on each dimension/measure
- comment fields: describe user-facing intent (what it measures, from what data). NEVER reference KPI numbers, question numbers, the generation process, or which business questions are addressed. Write as if documenting a catalog object for a data consumer
- Every dimension and measure MUST have "display_name" (human-readable label) and "synonyms" (array of 2-5 alternative names for Genie discoverability)
- Every measure MUST have a "format" object: {{"type": "currency"}} for monetary values, {{"type": "percentage"}} for rates/ratios, or {{"type": "number"}} for counts/averages/scores
- Names must be unique and descriptive (e.g. staffing_efficiency_metrics, ed_throughput_analysis)
- Use "filter" for persistent WHERE clauses; use measure-level FILTER for conditional aggregation
- Output ONLY a valid JSON array, no explanation

SQL SYNTAX REMINDERS:
- DATE_TRUNC('MONTH', col) -- always single-quote the interval
- Single-quote ALL string literals in comparisons, CASE results, IN lists, CONCAT separators
- IDENTIFIERS WITH SPACES: wrap in backticks: source.`assay name`, NOT source."assay name". Double quotes are NOT valid for identifiers in Databricks SQL
- Standard aggregates: SUM, COUNT, AVG, MIN, MAX, COUNT(DISTINCT ...)
- NEVER use SQL window functions (OVER, PARTITION BY, ROW_NUMBER, LAG, LEAD) in measure expressions -- they are not supported in metric views. For rolling/trailing calculations, use the "window" property on the measure instead
- FILTER syntax: SUM(col) FILTER (WHERE condition)
- WINDOW MEASURES for rolling/cumulative KPIs: put aggregate in "expr" and add a "window" array:
  {{"name": "30-Day Rolling Revenue", "expr": "AVG(SUM(amount))", "window": [{{"order": "date_col", "range": "trailing 30 day", "semiadditive": "last"}}]}}
  Use "trailing N day" for time-based windows, "unbounded" for cumulative. Always include "semiadditive": "first" or "last"
- For MoM/YoY growth, use FILTER on date ranges rather than window functions
- Prefer ANSI SQL functions for federation pushdown: use PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY col) instead of PERCENTILE(col, p). Use standard aggregates (SUM, COUNT, AVG, MIN, MAX) over Spark-specific variants where possible.

AGGREGATION CORRECTNESS:
- Ratios must use NULLIF in denominator: SUM(a) / NULLIF(SUM(b), 0), NEVER SUM(a) / SUM(b)
- AVG of a pre-aggregated value is usually wrong. For "average revenue per customer", use SUM(revenue) / NULLIF(COUNT(DISTINCT customer_id), 0), not AVG(revenue)
- Percentages/rates with format:percentage must return a 0-to-1 FRACTION -- do NOT multiply by 100, the rendering layer scales for display. Write SUM(CASE WHEN cond THEN 1 ELSE 0 END) * 1.0 / NULLIF(COUNT(*), 0) (returns 0.167 -> "16.7%"), NOT * 100.0 (returns 16.7 -> "1667%"). Do not wrap in ROUND().

{_REFERENCE_RULES_BLOCK}

EXAMPLE:
{few_shot}

CATALOG METADATA:
{context}

BUSINESS QUESTIONS:
{q_block}

OUTPUT (JSON array only):"""


def _parse_ai_json(response: str) -> list[dict]:
    text = response.strip()
    text = re.sub(r"^```(?:json)?\s*", "", text)
    text = re.sub(r"\s*```$", "", text)
    start = text.find("[")
    end = text.rfind("]")
    if start == -1 or end == -1:
        return []
    try:
        return json.loads(text[start : end + 1])
    except json.JSONDecodeError:
        results = []
        depth, obj_start = 0, None
        for i, ch in enumerate(text[start : end + 1]):
            if ch == "{":
                if depth == 0:
                    obj_start = i + start
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0 and obj_start is not None:
                    try:
                        results.append(json.loads(text[obj_start : i + start + 1]))
                    except json.JSONDecodeError:
                        pass
                    obj_start = None
        return results


_SQL_KEYWORDS = {
    "SUM",
    "COUNT",
    "AVG",
    "MIN",
    "MAX",
    "DATE_TRUNC",
    "DISTINCT",
    "MONTH",
    "QUARTER",
    "YEAR",
    "WEEK",
    "DAY",
    "HOUR",
    "MINUTE",
    "SECOND",
    "CAST",
    "AS",
    "STRING",
    "INT",
    "BIGINT",
    "DOUBLE",
    "FLOAT",
    "DECIMAL",
    "DATE",
    "TIMESTAMP",
    "BOOLEAN",
    "COALESCE",
    "IF",
    "CASE",
    "WHEN",
    "THEN",
    "ELSE",
    "END",
    "AND",
    "OR",
    "NOT",
    "NULL",
    "TRUE",
    "FALSE",
    "CONCAT",
    "UPPER",
    "LOWER",
    "TRIM",
    "FILTER",
    "WHERE",
    "BETWEEN",
    "IN",
    "LIKE",
    "IS",
    "FROM",
    "TO",
    "DATEDIFF",
    "TIMESTAMPDIFF",
    "DATE_ADD",
    "DATE_SUB",
    "ADD_MONTHS",
    "ROUND",
    "ABS",
    "CEIL",
    "CEILING",
    "FLOOR",
    "POWER",
    "SQRT",
    "MOD",
    "LENGTH",
    "SUBSTRING",
    "REPLACE",
    "REGEXP_REPLACE",
    "REGEXP_EXTRACT",
    "SPLIT",
    "ARRAY",
    "MAP",
    "STRUCT",
    "NAMED_STRUCT",
    "EXPLODE",
    "COLLECT_LIST",
    "COLLECT_SET",
    "APPROX_COUNT_DISTINCT",
    "PERCENTILE",
    "PERCENTILE_APPROX",
    "STDDEV",
    "VARIANCE",
    "FIRST",
    "LAST",
    "NVL",
    "IFNULL",
    "NULLIF",
    "CURRENT_DATE",
    "CURRENT_TIMESTAMP",
    "MONTHS_BETWEEN",
    "TO_DATE",
    "TO_TIMESTAMP",
    "DATE_FORMAT",
    "UNIX_TIMESTAMP",
}


def _extract_column_refs(expr: str) -> list[tuple[str | None, str]]:
    """Extract column references as (alias_or_None, column_name) tuples.

    ``account.industry`` -> ``("account", "industry")``
    ``status``           -> ``(None, "status")``
    Handles backtick-quoted identifiers: ``source.`col name``` -> ``("source", "col name")``.
    """
    cleaned = re.sub(r"'[^']*'", "", expr)
    cleaned = re.sub(r'"[^"]*"', "", cleaned)
    func_tokens = {
        m.group(1).upper() for m in re.finditer(r"\b([a-zA-Z_]\w*)\s*\(", cleaned)
    }
    refs: list[tuple[str | None, str]] = []
    seen: set[str] = set()
    qualified_cols: set[str] = set()
    # Pre-extract backtick-quoted qualified refs
    for m in re.finditer(r"\b([a-zA-Z_]\w*)\.`([^`]+)`", cleaned):
        alias, col = m.group(1), m.group(2)
        key = f"{alias}.{col}"
        if key not in seen:
            refs.append((alias, col))
            seen.add(key)
            qualified_cols.add(alias)
            qualified_cols.add(col)
    cleaned = re.sub(r"\b[a-zA-Z_]\w*\.`[^`]+`", "", cleaned)
    # Pre-extract bare backtick refs
    for m in re.finditer(r"`([^`]+)`", cleaned):
        col = m.group(1)
        if col not in seen:
            refs.append((None, col))
            seen.add(col)
    cleaned = re.sub(r"`[^`]+`", "", cleaned)
    # Standard word-character refs
    for m in re.finditer(r"\b([a-zA-Z_]\w*)\.([a-zA-Z_]\w*)\b", cleaned):
        alias, col = m.group(1), m.group(2)
        if alias.upper() not in _SQL_KEYWORDS and col.upper() not in _SQL_KEYWORDS:
            key = f"{alias}.{col}"
            if key not in seen:
                refs.append((alias, col))
                seen.add(key)
                qualified_cols.add(alias)
                qualified_cols.add(col)
    for tok in re.findall(r"\b([a-zA-Z_]\w*)\b", cleaned):
        if (
            tok.upper() not in _SQL_KEYWORDS
            and tok.upper() not in func_tokens
            and tok not in qualified_cols
            and tok not in seen
        ):
            refs.append((None, tok))
            seen.add(tok)
    return refs


def _autofix_dimension_columns(defn: dict, table_cols: dict[str, set[str]]) -> dict:
    """Attempt to fuzzy-match hallucinated column names to actual columns.

    table_cols maps alias -> set of column names. 'source' is the primary table.
    Join aliases are also included when available.
    """
    from difflib import get_close_matches

    # Build per-alias lookup and a combined lookup across all aliases
    alias_cols: dict[str, dict[str, str]] = {}
    all_cols_lower: dict[str, str] = {}
    for alias, cols in table_cols.items():
        alias_cols[alias.lower()] = {c.lower(): c for c in cols}
        for c in cols:
            all_cols_lower[c.lower()] = c

    # Collect known alias names (source + join aliases)
    known_aliases = set(alias_cols.keys())

    for item_type in ("dimensions", "measures"):
        for item in defn.get(item_type, []):
            expr = item.get("expr", "")
            if not expr:
                continue
            for m in re.finditer(r"\b([a-zA-Z_]\w*)\.([a-zA-Z_]\w*)\b", expr):
                prefix = m.group(1)
                col = m.group(2)
                prefix_lower = prefix.lower()
                if prefix_lower not in known_aliases:
                    continue
                # Skip intermediate dot-path segments (col is a join alias, not a column)
                if col.lower() in known_aliases:
                    continue
                alias_map = alias_cols.get(prefix_lower, all_cols_lower)
                if col.lower() in alias_map:
                    continue
                candidates = list(alias_map.keys())
                dim_name = item.get("name", "")
                snake = re.sub(r"\s+", "_", dim_name).lower()
                check_vals = [col.lower(), snake]
                for cv in check_vals:
                    matches = get_close_matches(cv, candidates, n=1, cutoff=0.6)
                    if matches:
                        actual = alias_map[matches[0]]
                        expr = expr.replace(f"{prefix}.{col}", f"{prefix}.{actual}")
                        item["expr"] = expr
                        break
    return defn


def _resolve_table_columns(full_table_name: str) -> set[str]:
    """Get column names for a table, trying KB first then information_schema.

    The KB is always accessible to the app SP (it's in the output schema).
    information_schema requires the SP to have SELECT on the source table,
    which may not be granted when source tables are in a different schema.
    """
    esc = full_table_name.replace("'", "''")
    try:
        kb_rows = execute_sql(
            f"SELECT DISTINCT column_name FROM {fq('column_knowledge_base')} "
            f"WHERE table_name = '{esc}'"
        )
        if kb_rows:
            return {r["column_name"].lower() for r in kb_rows}
    except Exception:
        pass
    parts = full_table_name.split(".")
    if len(parts) == 3:
        try:
            rows = execute_sql(
                f"SELECT column_name FROM system.information_schema.columns "
                f"WHERE table_catalog = '{parts[0]}' AND table_schema = '{parts[1]}' AND table_name = '{parts[2]}'"
            )
            return {r["column_name"].lower() for r in rows}
        except Exception:
            pass
    return set()


def _validate_definition_structure(defn: dict) -> list[str]:
    """Structural validation: check source table exists and columns are valid."""
    errors = []
    source = defn.get("source", "")
    if not source:
        errors.append("Missing source table")
        return errors
    if not defn.get("dimensions") and not defn.get("measures"):
        errors.append("Definition must have at least one dimension or measure")

    parts = source.split(".")
    if len(parts) != 3:
        return errors

    cat, sch, tbl = parts
    source_cols = _resolve_table_columns(source)

    if not source_cols:
        errors.append(
            f"Table {source} not found in knowledge base or information_schema "
            f"(the app service principal may lack permissions on this table)"
        )
        return errors

    alias_cols: dict[str, set[str]] = {"source": source_cols, tbl: source_cols}
    known_aliases = {"source", tbl}

    def _register_joins(jlist: list[dict]) -> None:
        for j in jlist:
            j_source = j.get("source", "")
            j_alias = j.get("name", j_source.split(".")[-1])
            j_parts = j_source.split(".")
            known_aliases.add(j_alias)
            if len(j_parts) == 3:
                known_aliases.add(j_parts[2])
                j_cols = _resolve_table_columns(j_source)
                if j_cols:
                    alias_cols[j_alias] = j_cols
                    alias_cols[j_parts[2]] = j_cols
            if j.get("joins"):
                _register_joins(j["joins"])

    _register_joins(defn.get("joins", []))

    all_cols = set()
    for cs in alias_cols.values():
        all_cols |= cs

    for item_type in ("dimensions", "measures"):
        for item in defn.get(item_type, []):
            col_refs = _extract_column_refs(item.get("expr", ""))
            for alias, col in col_refs:
                if alias:
                    target = alias_cols.get(alias)
                    if target is None:
                        errors.append(
                            f"{item_type} {item.get('name', '')}: column {alias} not found in {source}"
                        )
                    elif col.lower() not in target:
                        # Skip if col is an intermediate dot-path segment (a join alias name)
                        if col.lower() not in known_aliases:
                            errors.append(
                                f"{item_type} {item.get('name', '')}: column {col} not found in alias {alias}"
                            )
                else:
                    if col.lower() not in all_cols and col.lower() not in known_aliases:
                        errors.append(
                            f"{item_type} {item.get('name', '')}: column {col} not found in {source}"
                        )

    # Validate join on-clause references (recursive for nested/snowflake joins)
    ref_pat = re.compile(r"\b([A-Za-z_]\w*)\.\w+")

    def _validate_joins(jlist: list[dict], parent_alias: str = "source", sibling_aliases: set[str] | None = None) -> None:
        if sibling_aliases is None:
            sibling_aliases = {j.get("name", "").lower() for j in jlist if j.get("name")}
        for j in jlist:
            on = j.get("on", "")
            own_alias = j.get("name", "").lower()
            refs_in_on = {m.group(1).lower() for m in ref_pat.finditer(on)}
            refs_in_on.discard(parent_alias.lower())
            refs_in_on.discard(own_alias)
            # Flat sibling references are invalid (should be nested instead)
            bad_refs = refs_in_on & sibling_aliases - {own_alias}
            if bad_refs:
                errors.append(
                    f"Join '{j.get('name', '?')}' references sibling alias {bad_refs} -- use nested joins for snowflake patterns"
                )
            # Degenerate self-join: on-clause never references the joined alias
            # (e.g. "source.x = source.x"). Joins nothing; the view rejects it.
            all_quals = {m.group(1).lower() for m in ref_pat.finditer(on)}
            if all_quals and own_alias and own_alias not in all_quals:
                errors.append(
                    f"Join '{j.get('name', '?')}' on-clause '{on}' never references its own alias -- degenerate join"
                )
            if j.get("joins"):
                child_siblings = {c.get("name", "").lower() for c in j["joins"] if c.get("name")}
                _validate_joins(j["joins"], parent_alias=j.get("name", ""), sibling_aliases=child_siblings)

    _validate_joins(defn.get("joins", []))

    return errors




def _build_from_clause(source_table: str, joins: list[dict] | None = None) -> str:
    """Build ``FROM source AS source [JOIN ...]`` clause for expression dry-runs.

    Recurses into nested joins so aliases at any depth are available.
    """
    clause = f"{source_table} AS source"

    def _append_joins(jlist: list[dict]) -> None:
        nonlocal clause
        for j in jlist:
            j_alias = j.get("name", j.get("source", "").split(".")[-1])
            j_src = j.get("source", "")
            on = j.get("on", "1=1")
            if j_src:
                clause += f" LEFT JOIN {j_src} AS {j_alias} ON {on}"
            if j.get("joins"):
                _append_joins(j["joins"])

    _append_joins(joins or [])
    return clause


_NESTED_AGG_RE = re.compile(
    r"\b(SUM|COUNT|AVG|MIN|MAX|STDDEV|VARIANCE|PERCENTILE)\s*\(\s*"
    r"(SUM|COUNT|AVG|MIN|MAX|STDDEV|VARIANCE|PERCENTILE)\s*\(",
    re.IGNORECASE,
)


def _dotpath_to_leaf(expr: str, joins: list[dict] | None = None) -> str:
    """Convert metric-view dot-path refs to SQL-friendly leaf-alias refs for dry-runs.

    ``physician.account.territory.region`` -> ``territory.region``
    Only rewrites segments whose prefix matches the nested join tree.
    """
    if not joins:
        return expr
    # Build set of leaf aliases that are nested (have a parent)
    nested_aliases: set[str] = set()
    def _collect(jlist, is_nested=False):
        for j in jlist:
            name = j.get("name", "").lower()
            if name and is_nested:
                nested_aliases.add(name)
            if j.get("joins"):
                _collect(j["joins"], True)
    _collect(joins)
    if not nested_aliases:
        return expr

    def _sub(m):
        parts = m.group(0).split(".")
        if len(parts) >= 3 and parts[-2].lower() in nested_aliases:
            return f"{parts[-2]}.{parts[-1]}"
        return m.group(0)

    return re.sub(r"\b[A-Za-z_]\w*(?:\.[A-Za-z_]\w*){2,}", _sub, expr)


def _validate_expr(expr: str, source_table: str, joins: list[dict] | None = None) -> tuple:
    """Test a SQL expression with optional joins. Returns (error_or_None, possibly_fixed_expr)."""
    if re.search(r'\bOVER\s*\(', expr, re.IGNORECASE):
        return "Window functions (OVER) are not supported in metric view expressions. Use the 'window' property instead.", expr
    if _NESTED_AGG_RE.search(expr):
        return "Nested aggregate functions are not supported. Use a conditional aggregate (CASE/WHEN) or create a separate metric view for the inner aggregation.", expr
    from_clause = _build_from_clause(source_table, joins)
    sql_expr = _dotpath_to_leaf(expr, joins)
    try:
        # PQ-7: LIMIT 0 is schema/plan-only -- returns no rows and does not scan the
        # source (federation-safe). The per-generation call count is bounded by the
        # capped view count + expressions per view; no source-data read here.
        execute_sql(f"SELECT {sql_expr} FROM {from_clause} LIMIT 0")
        return None, expr
    except Exception as e:
        err_str = str(e)
        m = re.search(r"UNRESOLVED_COLUMN.*?name `(\w+)`", err_str)
        if m:
            bare = m.group(1)
            fixed = re.sub(
                rf"([=!<>]\s{{0,4}}){re.escape(bare)}(?=[\s),$]|$)",
                rf"\1'{bare}'",
                expr,
            )
            if fixed != expr:
                try:
                    execute_sql(f"SELECT {_dotpath_to_leaf(fixed, joins)} FROM {from_clause} LIMIT 0")
                    return None, fixed
                except Exception:
                    pass
        return err_str, expr


def _compute_kpi_coverage(definitions: list[dict], tables: list[str], profile_id: str | None = None) -> dict:
    """Fuzzy-match KPIs from kpi_definitions against generated measure names/comments.

    Returns {"implemented": [...], "missing": [...], "total": int}.
    """
    try:
        kpi_where = f" WHERE profile_id = '{profile_id.replace(chr(39), chr(39)*2)}'" if profile_id else ""
        kpi_rows = execute_sql(
            f"SELECT name, description, formula, target_tables FROM {fq('kpi_definitions')}{kpi_where}"
        )
    except Exception:
        return {}
    if not kpi_rows:
        return {}

    fq_tables_lower = {t.lower() for t in tables} | {t.split(".")[-1].lower() for t in tables}
    relevant_kpis = []
    for k in kpi_rows:
        kt = k.get("target_tables") or []
        if isinstance(kt, str):
            try:
                kt = json.loads(kt)
            except Exception:
                kt = [kt]
        kt_set = {t.lower() for t in kt} | {t.split(".")[-1].lower() for t in kt}
        if not kt or kt_set & fq_tables_lower:
            relevant_kpis.append(k["name"])

    if not relevant_kpis:
        return {}

    all_measures = []
    for defn in definitions:
        for m in defn.get("measures", []):
            all_measures.append({
                "name": (m.get("name") or "").lower(),
                "comment": (m.get("comment") or "").lower(),
            })

    implemented = []
    missing = []
    for kpi_name in relevant_kpis:
        kn = kpi_name.lower()
        kn_words = set(kn.split())
        found = False
        for m in all_measures:
            if kn in m["name"] or kn in m["comment"]:
                found = True
                break
            m_words = set(m["name"].split()) | set(m["comment"].split())
            overlap = kn_words & m_words
            if len(overlap) >= max(1, len(kn_words) * 0.5):
                found = True
                break
        if found:
            implemented.append(kpi_name)
        else:
            missing.append(kpi_name)

    return {
        "implemented": implemented,
        "missing": missing,
        "total": len(relevant_kpis),
    }


_erd_cache = TTLCache(maxsize=16, ttl=120)


def _resolve_project_tables(project_id: Optional[str]) -> list[str]:
    """selected_tables JSON for a project, else []."""
    if not project_id:
        return []
    try:
        rows = execute_sql(
            f"SELECT selected_tables FROM {fq('semantic_layer_projects')} "
            f"WHERE project_id = '{project_id}'"
        )
    except Exception:
        return []
    if not rows:
        return []
    raw = rows[0].get("selected_tables")
    if not raw:
        return []
    try:
        val = json.loads(raw) if isinstance(raw, str) else raw
        return val if isinstance(val, list) else []
    except Exception:
        return []


def _fetch_erd_inputs(tables: list[str]) -> tuple[list, list, dict, list]:
    """Fetch (fk_rows, ontology_rows, profiling_by_table, existing_defs) for the
    ERD recommender. Each source is best-effort -- a missing table degrades to []
    so the recommender still runs on whatever metadata exists."""
    safe = [_safe_sql_str(t) for t in tables if _SAFE_IDENT_RE.match(t)]
    in_clause = ", ".join(safe) if safe else "''"

    fk_rows = []
    try:
        # is_composite / join_condition let the recommender render a composite key
        # as one multi-column edge instead of one edge per member column.
        _ensure_fk_relationship_columns()
        fk_rows = execute_sql(
            f"SELECT src_table, src_column, dst_table, dst_column, final_confidence, "
            f"is_fk, join_rate, pk_uniqueness, join_matched, ri_score, is_composite, join_condition "
            f"FROM {fq('fk_predictions')} "
            f"WHERE src_table != dst_table AND (src_table IN ({in_clause}) OR dst_table IN ({in_clause}))"
        ) or []
    except Exception as e:
        logger.warning("erd: fk_predictions fetch failed: %s", e)

    ontology_rows = []
    try:
        ontology_rows = execute_sql(
            f"SELECT entity_type, entity_role, source_tables FROM {fq('ontology_entities')}"
        ) or []
    except Exception as e:
        logger.warning("erd: ontology_entities fetch failed: %s", e)

    profiling_by_table: dict[str, list] = {}
    try:
        prof_rows = execute_sql(
            f"SELECT table_name, column_name, data_type, null_rate, cardinality_ratio, "
            f"is_unique_candidate, has_numeric_stats FROM {out_catalog()}.{out_schema()}.column_profiling_stats "
            f"WHERE table_name IN ({in_clause})"
        ) or []
        for r in prof_rows:
            profiling_by_table.setdefault(r.get("table_name"), []).append(r)
    except Exception as e:
        logger.warning("erd: column_profiling_stats fetch failed: %s", e)

    existing_defs = []
    try:
        # Scope to the tables in this request -- otherwise metric_views_current,
        # the 'covered' set, and KPI-coverage measures would reflect the ENTIRE
        # catalog (every project's definitions), not the tables being analyzed.
        existing_defs = execute_sql(
            f"SELECT source_table, status, json_definition FROM {fq('metric_view_definitions')} "
            f"WHERE status NOT IN ('superseded', 'deleted') AND source_table IN ({in_clause})"
        ) or []
    except Exception as e:
        logger.warning("erd: metric_view_definitions fetch failed: %s", e)

    return fk_rows, ontology_rows, profiling_by_table, existing_defs


def _load_saved_erd(project_id: Optional[str]) -> Optional[dict]:
    """Return the project's saved erd_json (parsed) or None.

    Persisted by PATCH /api/semantic-layer/projects/{id}/erd. Best-effort: a
    missing project / column / parse error degrades to None (fresh recommendation).
    """
    if not project_id:
        return None
    try:
        rows = execute_sql(
            f"SELECT erd_json FROM {fq('semantic_layer_projects')} "
            f"WHERE project_id = {_safe_sql_str(project_id)}"
        )
        raw = rows[0].get("erd_json") if rows else None
        if not raw:
            return None
        return json.loads(raw) if isinstance(raw, str) else raw
    except Exception as e:
        logger.warning("erd: saved erd_json load failed: %s", e)
        return None


def _erd_edge_key(
    src: Optional[str], dst: Optional[str], on: Optional[str] = None
) -> tuple[str, str, str]:
    """Case-insensitive, order-preserving identity for an ERD edge.

    Includes the join condition (`on`), because the recommender dedupes edges by
    (src, dst, src_col, dst_col) -- a single table PAIR can carry MULTIPLE edges
    on different column pairs (common between two fact tables). Keying on the
    table pair alone would let deleting ONE of those edges fail to stick: the
    other surviving edge's (src,dst) would keep re-admitting the deleted one on
    reload. `on` encodes the columns, so it distinguishes them. Whitespace is
    normalized so cosmetic formatting differences don't break the match.

    src->dst and dst->src stay distinct: the recommender emits directional joins.
    """
    on_norm = " ".join((on or "").split()).lower()
    return ((src or "").lower(), (dst or "").lower(), on_norm)


def _overlay_saved_erd(rec: dict, saved: Optional[dict]) -> dict:
    """Overlay a user's saved ERD (node roles/grain, schema_type, and edge set)
    onto a fresh recommendation so the visual builder shows what the user
    confirmed, not a re-derived heuristic.

    Nodes: matched by fully-qualified table name (case-insensitive). Saved nodes
    for tables no longer in scope are ignored; recommended nodes with no saved
    role keep their heuristic role, so newly-added tables still get a default.

    Edges: if the saved ERD carries an explicit ``edges`` list, it is treated as
    AUTHORITATIVE -- the recommendation's edges are filtered to only those the
    user kept, so a deleted edge stays deleted instead of being re-derived. A
    saved ERD with NO ``edges`` key (e.g. saved before this field existed, or a
    node-only save) leaves recommended edges untouched, preserving prior
    behavior and first-load recommendations. An explicit empty list means the
    user removed every edge and is honored as such.
    """
    if not saved:
        return rec
    saved_nodes = {
        (n.get("table") or "").lower(): n
        for n in (saved.get("nodes") or [])
        if n.get("table")
    }
    for node in rec.get("nodes") or []:
        sn = saved_nodes.get((node.get("table") or "").lower())
        if not sn:
            continue
        if sn.get("role"):
            node["role"] = sn["role"]
        if sn.get("grain") is not None:
            node["grain"] = sn["grain"]
        # Mark that this role came from the user so the UI can distinguish it.
        node["user_confirmed"] = True
    if saved.get("schema_type"):
        rec["schema_type"] = saved["schema_type"]
    # Edge overlay: only when the user has an explicit saved edge set. `is not
    # None` (not truthiness) so an intentional empty list drops all edges.
    #
    # The saved edge set is AUTHORITATIVE in both directions:
    #  - a recommended edge NOT in the saved set is dropped (deletion sticks), and
    #  - a saved edge NOT in the recommendation is ADDED BACK. Without the add-back,
    #    any user-asserted edge the recommender never proposed -- a hand-drawn join
    #    (onConnect) or an edge whose join columns were cleared so its `on` no longer
    #    matches a recommended edge's key -- would silently vanish on reload.
    saved_edges = saved.get("edges")
    if saved_edges is not None:
        valid_saved = [e for e in saved_edges if e.get("src") and e.get("dst")]
        kept = {_erd_edge_key(e.get("src"), e.get("dst"), e.get("on")) for e in valid_saved}
        rec_by_key = {
            _erd_edge_key(e.get("src"), e.get("dst"), e.get("on")): e
            for e in (rec.get("edges") or [])
        }
        merged = []
        seen = set()
        for e in valid_saved:
            k = _erd_edge_key(e.get("src"), e.get("dst"), e.get("on"))
            if k in seen:
                continue
            seen.add(k)
            # Prefer the recommendation's richer edge object (confidence, source,
            # reasoning) when it exists; otherwise keep the saved edge as-is so a
            # user-only edge survives.
            merged.append(rec_by_key.get(k, e))
        rec["edges"] = merged
    return rec


@app.get("/api/semantic-layer/erd-recommendation")
def get_erd_recommendation(
    tables: Optional[str] = None,
    project_id: Optional[str] = None,
    profile_id: Optional[str] = None,
):
    """Recommend a star-schema ERD + sufficiency for a project (or explicit tables).

    Reuses the structural metadata dbxmetagen already produced (FK predictions,
    ontology roles, column profiling, existing definitions, KPI coverage) via the
    pure erd_recommender.recommend_erd(). Cached 120s per (tables, profile).
    """
    from dbxmetagen.erd_recommender import recommend_erd

    _ensure_semantic_layer_tables()
    table_list = [t.strip() for t in tables.split(",") if t.strip()] if tables else []
    if not table_list:
        table_list = _resolve_project_tables(project_id)
    if not table_list:
        return {"nodes": [], "edges": [], "sufficiency": {}, "schema_type": "SIMPLE",
                "message": "No tables in scope. Select tables or a project first."}

    cache_key = (current_output(), tuple(sorted(table_list)), profile_id or project_id or "")
    if cache_key in _erd_cache:
        return _erd_cache[cache_key]

    fk_rows, ontology_rows, profiling_by_table, existing_defs = _fetch_erd_inputs(table_list)

    # KPI coverage reuses the existing computation (missing KPIs drive the target).
    kpi_cov = {}
    try:
        defs_json = []
        for d in existing_defs:
            jd = d.get("json_definition")
            if jd:
                defs_json.append(json.loads(jd) if isinstance(jd, str) else jd)
        kpi_cov = _compute_kpi_coverage(defs_json, table_list, profile_id or project_id)
    except Exception as e:
        logger.warning("erd: kpi coverage failed: %s", e)

    rec = recommend_erd(
        tables=table_list,
        fk_rows=fk_rows,
        ontology_rows=ontology_rows,
        profiling_by_table=profiling_by_table,
        existing_defs=existing_defs,
        kpi_coverage=kpi_cov,
    )
    # Overlay the user's saved ERD (confirmed node roles/grain + schema_type) so
    # the visual builder reflects what they saved rather than a re-derived
    # heuristic. Without this, saving then leaving and returning to the Model tab
    # reverts the edits (they persisted to erd_json but were never read back here).
    result = _overlay_saved_erd(rec.to_dict(), _load_saved_erd(project_id))
    _erd_cache[cache_key] = result
    return result


class ErdExplainRequest(BaseModel):
    erd: dict                              # the heuristic recommendation (nodes/edges/sufficiency)
    business_context: Optional[str] = None
    model_endpoint: Optional[str] = None


@app.post("/api/semantic-layer/erd-recommendation/explain")
def explain_erd_recommendation(req: ErdExplainRequest):
    """Optional LLM enrichment: prioritize + explain the heuristic ERD in prose.

    Costs one AI_QUERY. The heuristic recommendation works without this; the UI
    gates it behind a button. Returns {explanation, suggested_view_themes[]}.
    """
    model = req.model_endpoint or _LLM_MODEL
    nodes = req.erd.get("nodes", [])
    edges = req.erd.get("edges", [])
    suff = req.erd.get("sufficiency", {})
    # "Fact/source tables" are the grain anchors -- include source-role tables
    # (de-facto facts / marts), not just role=="fact", so the narrative sees the
    # same anchors the numeric recommendation is built on.
    facts = [n["table"] for n in nodes if n.get("role") in ("fact", "source", "bridge")]
    dims = [n["table"] for n in nodes if n.get("role") == "dimension"]
    ctx = (req.business_context or "").strip()

    prompt = (
        "You are a Databricks metric-view architect. Given a recommended ERD, explain "
        "concisely (a) which tables to build metric views on and why, and (b) what analytical "
        "themes the views should cover. Be specific and prioritize by business value.\n\n"
        f"Fact/source tables: {', '.join(facts) or 'none clearly identified'}\n"
        f"Dimension tables: {', '.join(dims) or 'none'}\n"
        f"Confirmed/predicted joins: {len(edges)}\n"
        f"Recommended views: {suff.get('metric_views_recommended', 0)} "
        f"(current {suff.get('metric_views_current', 0)}); "
        f"uncovered: {', '.join(suff.get('uncovered_tables', []) or []) or 'none'}; "
        f"missing KPIs: {', '.join(suff.get('missing_kpis', []) or []) or 'none'}\n"
        + (f"Business context: {ctx}\n" if ctx else "")
        + '\nReturn JSON: {"explanation": "...", "suggested_view_themes": ["...", "..."]}'
    )
    try:
        rows = execute_sql(
            f"SELECT AI_QUERY('{_safe_model_endpoint(model)}', :prompt) as response", timeout=120,
            parameters=[StatementParameterListItem(name="prompt", value=prompt)],
        )
        raw = rows[0]["response"] if rows else ""
        parsed = _parse_single_json_safe(raw) if raw else {}
        return {
            "explanation": parsed.get("explanation", raw),
            "suggested_view_themes": parsed.get("suggested_view_themes", []),
        }
    except Exception as e:
        logger.error("erd explain failed: %s", e)
        raise HTTPException(500, detail=f"ERD explanation failed: {e}")


@app.get("/api/semantic-layer/generation-sufficiency")
def get_generation_sufficiency(
    tables: Optional[str] = None,
    project_id: Optional[str] = None,
    profile_id: Optional[str] = None,
):
    """Coverage-aware 'generate more?' recommendation for questions and KPIs.

    Reuses the ERD recommender's structural analysis (fact tables, domains) plus
    current question/KPI counts + KPI coverage. Returns
    {"questions": {...}, "kpis": {...}} where each carries current/recommended/gap
    and should_generate_more with reasons.
    """
    from dbxmetagen.erd_recommender import recommend_questions_kpis

    _ensure_semantic_layer_tables()
    table_list = [t.strip() for t in tables.split(",") if t.strip()] if tables else []
    if not table_list:
        table_list = _resolve_project_tables(project_id)
    if not table_list:
        return {"questions": {}, "kpis": {}, "message": "No tables in scope."}

    fk_rows, ontology_rows, profiling_by_table, existing_defs = _fetch_erd_inputs(table_list)

    # Current counts. Questions are global; KPIs are profile-scoped when a profile
    # is active (mirrors the KPI-coverage endpoint's scoping).
    current_questions = 0
    try:
        r = execute_sql(f"SELECT COUNT(*) AS c FROM {fq('semantic_layer_questions')}")
        current_questions = int(r[0]["c"]) if r else 0
    except Exception:
        pass
    current_kpis = 0
    kpi_where = f" WHERE profile_id = '{profile_id.replace(chr(39), chr(39) * 2)}'" if profile_id else ""
    try:
        r = execute_sql(f"SELECT COUNT(*) AS c FROM {fq('kpi_definitions')}{kpi_where}")
        current_kpis = int(r[0]["c"]) if r else 0
    except Exception:
        pass

    kpi_cov = {}
    try:
        defs_json = []
        for d in existing_defs:
            jd = d.get("json_definition")
            if jd:
                defs_json.append(json.loads(jd) if isinstance(jd, str) else jd)
        kpi_cov = _compute_kpi_coverage(defs_json, table_list, profile_id or project_id)
    except Exception as e:
        logger.warning("generation-sufficiency: kpi coverage failed: %s", e)

    out = recommend_questions_kpis(
        tables=table_list,
        current_questions=current_questions,
        current_kpis=current_kpis,
        kpi_coverage=kpi_cov,
        fk_rows=fk_rows,
        ontology_rows=ontology_rows,
        profiling_by_table=profiling_by_table,
        existing_defs=existing_defs,
    )
    return {k: v.to_dict() for k, v in out.items()}


def _count_joins(joins: list[dict] | None) -> tuple[int, int]:
    """Count (flat, nested) joins recursively."""
    if not joins:
        return 0, 0
    flat = 0
    nested = 0
    for j in joins:
        flat += 1
        children = j.get("joins")
        if children:
            _, child_n = _count_joins(children)
            nested += len(children) + child_n
    return flat, nested


def _collect_join_aliases(joins: list[dict] | None) -> set[str]:
    """Collect all join alias names recursively."""
    aliases: set[str] = set()
    if not joins:
        return aliases
    for j in joins:
        if j.get("name"):
            aliases.add(j["name"])
        aliases |= _collect_join_aliases(j.get("joins"))
    return aliases


_COMPUTED_DIM_RE = re.compile(r"CASE\b|DATE_TRUNC\b|CONCAT\b|EXTRACT\b", re.IGNORECASE)
_ALIAS_REF_RE = re.compile(r"\b([A-Za-z_]\w*)\.\w+")


_MAX_RECOMMENDED_VIEWS = 15


def _compute_view_cap(num_eligible: int, erd_recommended: int = 0,
                      max_views: int | None = None) -> tuple[int, int, int]:
    """Resolve (recommended, hard_cap, effective_max) for metric-view generation.

    The ERD recommender's count is fact-grain-aware (~1 view per fact table +
    uncovered/KPI needs), so when present it is BOTH the default recommendation
    and the floor of the anti-runaway hard_cap. The prior `num_eligible // 2`
    hard_cap silently crushed the fact-grain strategy whenever facts dominated
    the selection (e.g. 4 facts -> hard_cap 2 -> the LLM was forced to merge 4
    grains into 2 overlapping views that then flag as duplicates). Without an ERD
    we can't know the fact count pre-plan, so we keep the half-tables heuristic.

    - recommended: the pre-filled "recommended" count (ERD count, else ~1/3 tables)
    - hard_cap: the ceiling a user's explicit max_views is clamped to
    - effective_max: the count actually used = clamp(max_views or recommended, 1, hard_cap)
    """
    num_eligible = max(0, int(num_eligible))
    erd_recommended = max(0, int(erd_recommended or 0))
    hard_cap = min(max(num_eligible // 2, erd_recommended, 2), _MAX_RECOMMENDED_VIEWS)
    recommended = erd_recommended or min(max(num_eligible // 3, 2), _MAX_RECOMMENDED_VIEWS)
    effective_max = min(max(max_views or recommended, 1), hard_cap)
    return recommended, hard_cap, effective_max


def _coverage_factor(n_dims: int, n_measures: int, available_cols: int | None) -> dict:
    """Score how well a metric view exploits its available source+join columns.

    A production-quality view over complex data should surface MOST source
    columns as dimensions and expose a healthy set of measures -- a 3-dim/3-measure
    view over a 40-column fact table is thin, not "rich", even if every expression
    is sophisticated. `available_cols` is the distinct column count across the
    source table and every joined table (from column_knowledge_base).

    Returns {ratio, penalty, level, detail, thin_dims, thin_measures}. `penalty`
    (0..COVERAGE_MAX_PENALTY) is subtracted from the complexity score so thin views
    stop scoring in the "rich"/"production" band. When `available_cols` is unknown
    (None or <=0) this is a no-op (penalty 0) -- fully backward compatible.
    """
    if not available_cols or available_cols <= 0:
        return {"ratio": None, "penalty": 0, "level": "unknown",
                "detail": "source column count unavailable", "thin_dims": False,
                "thin_measures": False}
    covered = n_dims + n_measures
    ratio = covered / available_cols
    # Dimensions should cover most columns; measures should be a healthy fraction.
    thin_dims = n_dims < 0.5 * available_cols
    thin_measures = n_measures < max(3, 0.15 * available_cols)
    if ratio >= 0.8:
        penalty, level = 0, "comprehensive"
    elif ratio >= 0.5:
        penalty, level = 3, "adequate"
    elif ratio >= 0.3:
        penalty, level = 6, "partial"
    else:
        penalty, level = 10, "thin"
    detail = (f"{covered} fields (dims {n_dims} + measures {n_measures}) vs "
              f"{available_cols} source+join columns ({ratio:.0%})")
    return {"ratio": ratio, "penalty": penalty, "level": level, "detail": detail,
            "thin_dims": thin_dims, "thin_measures": thin_measures}


def _mv_defn_tables(defn: dict) -> list[str]:
    """All source + joined table identifiers referenced by a definition."""
    tables = []
    if defn.get("source"):
        tables.append(defn["source"])

    def _walk(jlist):
        for j in jlist or []:
            if j.get("source"):
                tables.append(j["source"])
            _walk(j.get("joins"))

    _walk(defn.get("joins"))
    # Dedup preserving order.
    seen, out = set(), []
    for t in tables:
        if t and t not in seen:
            seen.add(t)
            out.append(t)
    return out


def _mv_available_cols(defn: dict) -> int | None:
    """Distinct column count across a definition's source + joined tables.

    Reads the local column_knowledge_base (no source-table access, federation-safe).
    Returns None on any error / no rows so scoring degrades to the column-agnostic
    behavior instead of penalizing a view we simply can't measure.
    """
    tables = _mv_defn_tables(defn)
    if not tables:
        return None
    try:
        table_list = ", ".join(f"'{_esc_sql(t)}'" for t in tables)
        rows = execute_sql(
            f"SELECT COUNT(*) AS c FROM {fq('column_knowledge_base')} "
            f"WHERE table_name IN ({table_list})",
            timeout=30,
        )
        c = int(rows[0]["c"]) if rows else 0
        return c or None
    except Exception as e:
        logger.debug("MV available-column count skipped: %s", e)
        return None


def _score_definition_complexity(defn: dict, available_cols: int | None = None) -> dict:
    """Score a metric view definition's analytical richness and agent readiness.

    Returns complexity_score (0-30) / complexity_level and
    quality_score (0-20) / quality_level.  Combined max = 50.

    When `available_cols` (distinct source+join column count) is provided, a
    coverage penalty is applied to the complexity score so thin views over wide
    tables no longer score as "rich" -- see _coverage_factor.
    """
    # --- Complexity sub-score (0-30) ---

    # Joins (0-10)
    flat_joins, nested_joins = _count_joins(defn.get("joins"))
    join_score = min(10, flat_joins * 3 + nested_joins * 4)

    # Measure sophistication (0-12)
    meas_score = 0
    measures = defn.get("measures", [])
    simple_agg_count = 0
    for meas in measures:
        expr = meas.get("expr", "")
        if re.search(r"/\s*NULLIF\b", expr, re.IGNORECASE):
            meas_score += 2
        if re.search(r"\bFILTER\b", expr, re.IGNORECASE):
            meas_score += 2
        if meas.get("window"):
            meas_score += 2
        if re.search(r"\bCASE\b", expr, re.IGNORECASE):
            meas_score += 1
        if re.search(r"COUNT\s*\(\s*DISTINCT\b", expr, re.IGNORECASE):
            meas_score += 1
        if re.search(r"\b(SUM|COUNT|AVG|MIN|MAX)\b", expr, re.IGNORECASE):
            simple_agg_count += 1
    if simple_agg_count > 1:
        meas_score += simple_agg_count - 1
    meas_score = min(12, meas_score)

    # Dimension richness (0-5)
    dim_score = 0
    all_aliases = _collect_join_aliases(defn.get("joins"))
    for dim in defn.get("dimensions", []):
        expr = dim.get("expr", "")
        if _COMPUTED_DIM_RE.search(expr):
            dim_score += 1
        refs = {m.group(1) for m in _ALIAS_REF_RE.finditer(expr)}
        refs.discard("source")
        if refs & all_aliases:
            dim_score += 1
    dim_score = min(5, dim_score)

    # Structural (0-3)
    struct_score = 0
    if defn.get("filter"):
        struct_score += 1
    if len(measures) >= 5:
        struct_score += 1
    if len(defn.get("dimensions", [])) >= 4:
        struct_score += 1

    cov = _coverage_factor(len(defn.get("dimensions", [])), len(measures), available_cols)
    cx_score = max(0, join_score + meas_score + dim_score + struct_score - cov["penalty"])
    if cx_score >= 20:
        cx_level = "rich"
    elif cx_score >= 10:
        cx_level = "standard"
    else:
        cx_level = "basic"

    # --- Quality sub-score (0-20) ---
    all_items = list(measures) + list(defn.get("dimensions", []))
    n = len(all_items)
    nm = len(measures)

    # Metadata completeness (0-10)
    q_meta = 0
    if n:
        if sum(1 for i in all_items if i.get("comment")) == n:
            q_meta += 2
        if sum(1 for i in all_items if i.get("display_name")) >= n * 0.8:
            q_meta += 2
        syns_with_2 = sum(1 for i in all_items if i.get("synonyms") and len(i["synonyms"]) >= 2)
        if syns_with_2 >= n * 0.8:
            q_meta += 2
        if nm and sum(1 for m in measures if m.get("format")) >= nm * 0.8:
            q_meta += 2
    comment = defn.get("comment", "") or ""
    if len(comment) >= 20:
        q_meta += 2

    # Agent readiness (0-10)
    q_agent = 0
    if defn.get("joins"):
        q_agent += 2
    if n:
        avg_syn = sum(len(i.get("synonyms") or []) for i in all_items) / n
        if avg_syn >= 3:
            q_agent += 2
        dn_differs = sum(
            1 for i in all_items
            if i.get("display_name") and i["display_name"] != i.get("name")
        )
        if dn_differs >= n * 0.8:
            q_agent += 2
    has_ratio = any(re.search(r"/\s*NULLIF\b", m.get("expr", ""), re.IGNORECASE) for m in measures)
    has_filter = any(re.search(r"\bFILTER\b", m.get("expr", ""), re.IGNORECASE) for m in measures)
    if has_ratio and has_filter:
        q_agent += 2
    has_joined_dim = any(
        ({m.group(1) for m in _ALIAS_REF_RE.finditer(d.get("expr", ""))} - {"source"}) & all_aliases
        for d in defn.get("dimensions", [])
    ) if all_aliases else False
    if has_joined_dim:
        q_agent += 2

    # Penalty: flat joins whose ON references a sibling alias (should be nested)
    flat_penalty = 0
    joins = defn.get("joins", [])
    if joins:
        join_names = {j.get("name", "").lower() for j in joins if j.get("name")}
        for j in joins:
            if j.get("joins"):
                continue
            on = j.get("on", "")
            refs = {m.group(1).lower() for m in _ALIAS_REF_RE.finditer(on)}
            refs.discard("source")
            own = j.get("name", "").lower()
            if refs & join_names - {own}:
                flat_penalty += 2

    q_score = max(0, q_meta + q_agent - flat_penalty)
    if q_score >= 14:
        q_level = "production"
    elif q_score >= 7:
        q_level = "ready"
    else:
        q_level = "draft"

    return {
        "complexity_score": cx_score,
        "complexity_level": cx_level,
        "quality_score": q_score,
        "quality_level": q_level,
        "coverage_ratio": cov["ratio"],
        "coverage_level": cov["level"],
        "coverage_detail": cov["detail"],
    }


def _sl_self_repair(defn: dict, errors: list[str], model: str) -> dict | None:
    """Phase 3: LLM-powered repair for a failed metric view definition. Returns fixed dict or None."""
    source = defn.get("source", "")
    col_context = ""
    if source:
        try:
            source_esc = source.replace(chr(39), chr(39)+chr(39))
            short_name = source.split(".")[-1].replace(chr(39), chr(39)+chr(39))
            cols = execute_sql(
                f"SELECT column_name, data_type FROM {fq('column_knowledge_base')} "
                f"WHERE table_name = '{source_esc}' OR table_name LIKE '%{short_name}'"
            )
            if cols:
                col_context = "Available columns: " + ", ".join(
                    f"{c['column_name']} ({c.get('data_type', '')})" for c in cols
                )
        except Exception:
            pass

    prompt = f"""Fix this metric view definition. It failed validation with these errors:

ERRORS:
{chr(10).join(f'  - {e}' for e in errors)}

CURRENT DEFINITION:
{json.dumps(defn, indent=2)}

{col_context}

Fix ONLY the broken expressions. Keep all valid parts unchanged.
Use standard SQL: SUM, COUNT, AVG, MIN, MAX, DATE_TRUNC('MONTH', col).
Always single-quote string literals. Only reference columns that exist.

Return ONLY the fixed JSON definition (single object, not array)."""

    try:
        rows = execute_sql(
            f"SELECT AI_QUERY('{_safe_model_endpoint(model)}', :prompt) as response", timeout=120,
            parameters=[StatementParameterListItem(name="prompt", value=prompt)],
        )
        response = rows[0]["response"] if rows else ""
        fixed = _parse_single_json(response)
        fixed.setdefault("source", source)
        fixed.setdefault("name", defn.get("name", ""))
        return fixed
    except Exception as exc:
        logger.warning("Self-repair AI call failed: %s", exc)
        return None


def _fix_join_alias_refs(defn: dict) -> dict:
    """Rewrite expressions that use invalid join aliases to the closest valid one."""
    joins = defn.get("joins", [])
    valid_aliases = {"source"}
    source_short = (defn.get("source") or "").split(".")[-1]
    alias_from_table: dict[str, str] = {}
    if source_short:
        alias_from_table[source_short.lower()] = "source"

    def _collect(jlist: list[dict]) -> None:
        for j in jlist:
            alias = j.get("name", "")
            if alias:
                valid_aliases.add(alias)
                j_short = (j.get("source") or "").split(".")[-1]
                if j_short:
                    alias_from_table[j_short.lower()] = alias
            if j.get("joins"):
                _collect(j["joins"])

    _collect(joins)

    if not joins:
        return defn

    _ref_pat = re.compile(r"\b([A-Za-z_]\w*)\.([A-Za-z_]\w*)\b")

    def _fix_expr(expr: str) -> str:
        def _repl(m):
            alias, col = m.group(1), m.group(2)
            if alias in valid_aliases:
                return m.group(0)
            mapped = alias_from_table.get(alias.lower())
            if mapped:
                return f"{mapped}.{col}"
            for va in valid_aliases:
                if alias.lower() in va.lower() or va.lower() in alias.lower():
                    return f"{va}.{col}"
            return m.group(0)
        return _ref_pat.sub(_repl, expr)

    for section in ("dimensions", "measures"):
        for item in defn.get(section, []):
            if "expr" in item:
                item["expr"] = _fix_expr(item["expr"])
    filt = defn.get("filter")
    if isinstance(filt, str):
        defn["filter"] = _fix_expr(filt)
    return defn


def _build_plan_prompt(questions: list[str], context: str, generation_style: str = "comprehensive",
                       max_views: int = None, num_eligible: int = None,
                       fact_hint: list[str] = None) -> str:
    q_block = "\n".join(f"  {i+1}. {q}" for i, q in enumerate(questions))
    if generation_style == "targeted":
        org_block = (
            "ORGANIZING PRINCIPLE -- grain first, theme second:\n"
            "- Each view declares its grain via the source table. All measures must be valid at that grain.\n"
            "- Within a single grain, create SEPARATE views for different analytical themes "
            "(e.g. from the same orders table: one view for revenue analysis, another for fulfillment tracking).\n"
            "- Name views to reflect both grain and theme: order_revenue_metrics, order_fulfillment_analysis.\n"
            "- Multiple views from the same source table are encouraged when they serve different analytical audiences or drill paths.\n"
            "- When no FK relationships or join paths are available, create simple single-table metric views with direct aggregations. Do NOT fabricate joins. "
            "Dimension-only views (sourced from a dimension table with no joins) are valid for entity-level analytics (e.g. customer counts by region)"
        )
    else:
        org_block = (
            "ORGANIZING PRINCIPLE -- one comprehensive view per fact-table grain:\n"
            "- Each view declares its grain via the source table. All measures must be valid at that grain.\n"
            "- Prefer ONE broad view per grain with all relevant measures and dimensions. "
            "The consumer (Genie, agent, SQL) selects dimensions/measures per query.\n"
            "- Split into multiple views from the same source ONLY when the persistent filter, "
            "join path, or grain changes -- NOT because of different \"themes\".\n"
            "- When no FK relationships or join paths are available, create simple single-table metric views with direct aggregations. Do NOT fabricate joins. "
            "Dimension-only views (sourced from a dimension table with no joins) are valid for entity-level analytics (e.g. customer counts by region)"
        )
    view_limit_block = ""
    if max_views and num_eligible and max_views < num_eligible:
        view_limit_block = (
            f"\nVIEW LIMIT: Plan at most {max_views} metric views (out of {num_eligible} eligible tables). "
            "Prioritize tables with the richest analytical value -- fact/transactional tables with numeric measures "
            "and foreign key relationships. Not every table needs its own view; focus on the views that answer the "
            "most business questions."
        )
    # A user-confirmed ERD names the fact/source tables -- prefer them as view sources.
    fact_hint_block = ""
    if fact_hint:
        fact_hint_block = (
            f"\nCONFIRMED FACT/SOURCE TABLES (from the user's reviewed data model): "
            f"{', '.join(fact_hint)}. Source your metric views from THESE tables; treat other "
            "tables as dimensions to join to, not as view sources, unless a question clearly "
            "requires a standalone view elsewhere."
        )

    return f"""You are a data modeler planning a semantic layer for Databricks Unity Catalog.

TASK: Output a PLAN only (no SQL). Reply with a single JSON object: {{ "views": [ ... ] }}.

{org_block}

For each metric view in "views", include:
- "name": unique snake_case name reflecting the grain (e.g. prescription_metrics, order_line_metrics)
- "source": fully qualified source table (catalog.schema.table)
- "comment": one sentence describing the analytical purpose (what it measures and from what data). Do NOT reference question numbers, KPI indices, or the generation process.
- "joins": array of {{ "name": "<alias>", "source": "catalog.schema.table", "on": "source.<fk_col> = <alias>.<pk_col>" }}
  Include joins supported by high-confidence FK relationships to maximize dimension reach. Use nested joins for dimension hierarchies (e.g. orders -> customers -> regions):
  {{ "name": "customer", ..., "joins": [{{ "name": "nation", ..., "on": "customer.nation_id = nation.id" }}] }}
  Do NOT join the same physical table via multiple paths unless each join serves a genuinely different FK role (e.g. ship_to_address vs bill_to_address). If the source table already has a direct FK to a dimension, do NOT also reach that dimension through a nested join chain.
  (Join rules -- including the fact-to-fact prohibition and the "no joins for completeness" rule -- are in MODELING PRINCIPLES / ANTI-PATTERNS below.)
- "dimensions": array of {{ "name": "Display Name", "comment": "what it is" }} (no expr)
- "measures": array of {{ "name": "Display Name", "comment": "what it measures" }} (no expr)
- "question_indices": array of 0-based question indices this view answers

Create measures that match the business questions (ratios, rates, KPIs); avoid generic row count unless a question explicitly asks for it. Each view must have at least one dimension and one measure. Cross-table breakdowns using joined dimension tables are strongly preferred.

COVERAGE RULE: Plan at least one metric view for every fact or transactional table in the catalog metadata. If a table is marked as "ALREADY COVERED", do NOT create a new view sourced from it, but you MAY join to it. Do not skip tables just because they seem less relevant to the questions -- every data asset deserves coverage.
{view_limit_block}
{fact_hint_block}

{_PLAN_RULES_BLOCK}

CATALOG METADATA:
{context}

BUSINESS QUESTIONS:
{q_block}

OUTPUT (single JSON object with "views" key only, no explanation):"""


def _build_generate_prompt_for_plan(plan_view: dict, questions: list[str], context: str) -> str:
    q_refs = plan_view.get("question_indices", [])
    q_block = "\n".join(f"  {i+1}. {questions[i]}" for i in q_refs if 0 <= i < len(questions))
    plan_str = json.dumps(plan_view, indent=2)
    return f"""You are a data modeler. Output exactly ONE JSON object for a single metric view (not an array).

PLANNED VIEW (names only; you must add "expr" for each dimension and measure):
{plan_str}

RULES:
- QUOTING (critical):
  Single-quote string LITERALS (names, labels, codes) but NEVER quote SQL expressions, arithmetic, or function calls.
  CORRECT: "expr": "AVG(CASE WHEN source.priority = 'Stat' THEN (UNIX_TIMESTAMP(source.result_date) - UNIX_TIMESTAMP(source.order_date)) / 3600.0 ELSE NULL END)"
  WRONG:   "expr": "AVG(CASE WHEN source.priority = Stat THEN '(UNIX_TIMESTAMP(source.result_date) - UNIX_TIMESTAMP(source.order_date)) / 3600.0' ELSE NULL END)"
  The WRONG form has TWO errors: 'Stat' is unquoted (syntax error), and the arithmetic is quoted (becomes a string literal, causing CAST error at runtime).
  Rule: if a THEN/ELSE value contains function calls, arithmetic (+,-,*,/), or column references, it is SQL -- do NOT quote it.
  Applies to: IN lists, = comparisons, CASE THEN/ELSE string results, LIKE patterns, FILTER conditions.
- NULL CHECKS: Use IS NULL / IS NOT NULL only. NEVER compare to the string 'NULL' (e.g. = 'NULL' or != 'NULL'). NEVER generate "col IS NULL OR col = 'NULL'" -- just use IS NULL.
- Output a single object with keys: name, source, comment, filter (optional), dimensions, measures, joins.
- dimensions: array of {{ "name", "expr", "comment", "display_name", "synonyms" }}. "display_name" and "synonyms" (array of 2-5 alternative names) are REQUIRED. expr must be valid Databricks SQL using ONLY columns from the metadata below.
- CODE/REFERENCE-TABLE LABEL DIMENSIONS: when a dimension maps a code column to a human-readable label by LEFT JOINing a reference/code table (e.g. country code -> country name), the join is OUTER, so unmatched codes yield NULL. Do NOT emit `CASE WHEN <join cond> THEN ref.label ELSE NULL END` -- that silently drops unmatched rows when the consumer filters IS NOT NULL. Instead: (1) wrap the label in COALESCE(ref.label, 'other') so unmatched codes get an explicit bucket (write bucket labels in the same language as the rest of the generated text); (2) if the SOURCE code column's comment identifies a sentinel/placeholder value (e.g. '_' meaning unknown), handle it first: `CASE WHEN source.<code> = '_' THEN '(unknown)' ELSE COALESCE(ref.label, 'other') END`. The label dimension must always produce a non-NULL bucket for every row.
- measures: array of {{ "name", "expr", "comment", "display_name", "synonyms", "format" }}. "display_name", "synonyms", and "format" are REQUIRED. format is {{"type": "currency"}}, {{"type": "percentage"}}, or {{"type": "number"}}. Use SUM, COUNT, AVG, FILTER, etc.
- MEASURE COLUMNS MUST EXIST AND BE REACHABLE: every column a measure references must physically exist on the source table or on a joined table (via its alias) in THIS view, per the metadata above. If a measure's defining column is NOT present in this view (its column lives on a table this view neither sources from nor joins), DO NOT invent the measure and DO NOT substitute a different column to fake it. NEVER copy an existing measure and only change a literal (e.g. a quoting change like `flag = 1` -> `flag = '1'`, or swapping one constant for another on the SAME column) to pretend it is a different metric -- that yields two measures with identical results. Either add the correct join so the real column is reachable, or omit that measure entirely and leave it for a view whose source actually contains the column.
- For window measures (rolling averages, cumulative): use "window" array: [{{"order": "date_col", "range": "trailing 30 day", "semiadditive": "last"}}]. Use "trailing N day" for rolling, "unbounded" for cumulative.
- NEVER use SQL window functions (OVER, PARTITION BY, ROW_NUMBER, LAG, LEAD) in measure "expr" fields. They are not supported. Use the "window" property or FILTER syntax instead.
- joins: You MUST implement ALL joins from the plan exactly. Keep same join names as plan. If the plan includes joins, they are REQUIRED in your output. Add dimensions/measures that reference joined table columns.
  STAR SCHEMA joins: "on": "source.<fk> = <alias>.<pk>"
  NESTED JOINS for hierarchies: nest child joins inside the parent's "joins" array with child "on" referencing the parent alias:
  {{"name": "customer", "source": "...", "on": "source.customer_id = customer.id", "joins": [{{"name": "nation", "source": "...", "on": "customer.nation_id = nation.id"}}]}}
  Do NOT join the same physical table via multiple paths unless each join serves a genuinely different FK role (e.g. ship_to_address vs bill_to_address). If the plan has redundant joins, keep only the shortest direct path.
- COLUMN REFERENCING: Use "source.col" for source columns, "alias.col" for flat (top-level) join columns. For NESTED joins, use the full dot-path through parents: if physician -> account -> territory, use "physician.account.account_name" and "physician.account.territory.region". NEVER use bare "account.col" for a nested alias. NEVER use bare column names when joins are present.
- NEVER substitute a placeholder column from an unrelated table or alias. If a dimension is called "Region", its expr MUST reference the actual region column from the correct alias (e.g. "territory.region"), NOT an unrelated column like "source.channel". If a column is unreachable through the join path, DROP the dimension entirely rather than using a fake placeholder.
- Share/mix measures (X as % of total) CANNOT be computed in metric views because window functions are banned. Do NOT create measures like SUM(x)/NULLIF(SUM(x),0) -- this always equals 1.0. Instead, provide the raw numerator; the consumer computes shares at query time.
- Ratios must use NULLIF in denominator. AVG of pre-aggregated values is usually wrong.
- JOIN FAN-OUT PROTECTION: When the metric view has joins, use COUNT(DISTINCT source.pk_col) instead of COUNT(source.pk_col) for count measures on the source table. Joins can multiply rows (one-to-many fan-out), making plain COUNT overcount. Apply the same logic to denominators in rate/average calculations.
- STAR SCHEMA SOURCE RULE: When joins are present, the source MUST be the fact table (the table at the grain of the analysis). The join relationship from source to join should be many-to-one. If you need metrics about a dimension entity itself with no fact-table aggregation, source from the dimension with NO fact-table joins. NEVER source from a dimension table and join to a fact table -- this fans out rows and produces incorrect aggregates.
- FACT-TO-FACT JOIN PROHIBITION: Do NOT join from a fact source to another fact table (tables prefixed with fact_, fct_, f_ or those with high row counts and their own aggregatable measures). Fact-to-fact joins create one-to-many fan-out that inflates ALL aggregates. If you need columns from another fact table, create a SEPARATE metric view sourced from that table instead.
- JOIN USAGE REQUIREMENT: Every join you include MUST have at least one dimension or measure expression that references a column from it (via its alias). Do NOT include joins "for completeness" or "in case they are needed." Unused joins waste query resources and risk fan-out inflation.
- Do NOT create duplicate measures with identical expressions but different names. Each measure expr must be semantically distinct.
- Only use column names that appear in the metadata. If a column name contains spaces, wrap it in backticks: source.`assay name`, NOT source."assay name". Double quotes are NOT valid for identifiers in Databricks SQL.
- comment fields: describe the user-facing intent of the view or column -- what it measures, from what source, and for whom. Reference source tables if helpful. NEVER reference KPI numbers, question numbers, the generation process, or which business questions are addressed (e.g. "Implements KPIs 1, 10" is WRONG; "Answers question about revenue" is WRONG). Write as if documenting a catalog object for a data consumer who has no knowledge of the generation pipeline.
- For year-month dimensions, use DATE_FORMAT(col, 'yyyy-MM'). NEVER use SUBSTR on date columns.
- Prefer ANSI SQL functions for federation pushdown: use PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY col) instead of PERCENTILE(col, p). Use standard aggregates (SUM, COUNT, AVG, MIN, MAX) over Spark-specific variants where possible.

{_REFERENCE_RULES_BLOCK}

CATALOG METADATA:
{context}

QUESTIONS this view answers:
{q_block}

OUTPUT (one JSON object only, no array, no explanation):"""


def _parse_single_json_safe(response: str) -> dict:
    """Like _parse_single_json but returns {} instead of raising."""
    text = response.strip()
    text = re.sub(r"^```(?:json)?\s*", "", text)
    text = re.sub(r"\s*```$", "", text)
    start = text.find("{")
    end = text.rfind("}") + 1
    if start == -1 or end <= start:
        return {}
    try:
        return json.loads(text[start:end])
    except json.JSONDecodeError:
        return {}


def _build_simple_generate_prompt(plan_view: dict, questions: list[str], context: str) -> str:
    """Simplified prompt for retry -- single-table, no joins, basic aggregations."""
    q_refs = plan_view.get("question_indices", [])
    q_block = "\n".join(f"  {i+1}. {questions[i]}" for i in q_refs if 0 <= i < len(questions))
    source = plan_view.get("source", "")
    view_name = plan_view.get("name", "metric_view")
    return f"""You are a data modeler. Output exactly ONE JSON object for a simple metric view (not an array).

RULES:
- QUOTING (critical):
  Single-quote string LITERALS (names, labels, codes) but NEVER quote SQL expressions, arithmetic, or function calls.
  CORRECT: "expr": "AVG(CASE WHEN source.priority = 'Stat' THEN (UNIX_TIMESTAMP(source.result_date) - UNIX_TIMESTAMP(source.order_date)) / 3600.0 ELSE NULL END)"
  WRONG:   "expr": "AVG(CASE WHEN source.priority = Stat THEN '(UNIX_TIMESTAMP(source.result_date) - UNIX_TIMESTAMP(source.order_date)) / 3600.0' ELSE NULL END)"
  The WRONG form has TWO errors: 'Stat' is unquoted (syntax error), and the arithmetic is quoted (becomes a string literal, causing CAST error at runtime).
  Rule: if a THEN/ELSE value contains function calls, arithmetic (+,-,*,/), or column references, it is SQL -- do NOT quote it.
  Applies to: IN lists, = comparisons, CASE THEN/ELSE string results, LIKE patterns, FILTER conditions.
- NULL CHECKS: Use IS NULL / IS NOT NULL only. NEVER compare to the string 'NULL' (e.g. = 'NULL' or != 'NULL'). NEVER generate "col IS NULL OR col = 'NULL'" -- just use IS NULL.
- Output a single object with keys: name, source, comment, dimensions, measures.
- name: "{view_name}"
- source: "{source}"
- NO joins. NO filter. Single-table only.
- dimensions: array of {{ "name", "expr", "comment", "display_name", "synonyms" }}. Use direct column references only (no computed expressions). "display_name" and "synonyms" (array of 2-5 alternative names) are REQUIRED.
- measures: array of {{ "name", "expr", "comment", "display_name", "synonyms", "format" }}. Use only SUM, COUNT, AVG, MIN, MAX. "display_name", "synonyms", and "format" are REQUIRED. format is {{"type": "currency"}}, {{"type": "percentage"}}, or {{"type": "number"}}.
- Only reference columns that physically exist on the source or a joined table. Never fake a measure by changing only a literal on another measure's column (e.g. a `flag = 1` -> `flag = '1'` quoting change); omit the measure if its column is unreachable.
- Every dimension and measure MUST have a "comment" describing its purpose.
- Only use column names that appear in the metadata.

CATALOG METADATA:
{context}

QUESTIONS this view should help answer:
{q_block}

OUTPUT (one JSON object only, no array, no explanation):"""


# Default output-token cap for metric-view generation. Wide tables (50+ cols) produce
# long JSON definitions; the endpoint's implicit default truncated them. Generous but
# bounded (full model ceiling e.g. 128K is unnecessary and costs latency). Overridable
# per-request via the max_tokens argument (future UI control).
_SL_GEN_MAX_TOKENS = int(os.environ.get("SL_GEN_MAX_TOKENS", "16000"))


def _batch_generate_views(
    plan_views: list[dict], questions: list[str], context: str,
    model: str, simple: bool = False, max_tokens: int = 0,
) -> tuple[list[dict], list[dict]]:
    """Run AI_QUERY in batch via VALUES -- one row per planned view.

    ``max_tokens`` caps generated output length (0 -> _SL_GEN_MAX_TOKENS default).
    Returns (definitions, failures).
    """
    if not plan_views:
        return [], []

    prompt_builder = _build_simple_generate_prompt if simple else _build_generate_prompt_for_plan
    rows_sql = []
    params = []
    for i, pv in enumerate(plan_views):
        vname = pv.get("name") or "metric_view"
        prompt = prompt_builder(pv, questions, context)
        rows_sql.append(f"(:name_{i}, :prompt_{i})")
        params.append(StatementParameterListItem(name=f"name_{i}", value=vname))
        params.append(StatementParameterListItem(name=f"prompt_{i}", value=prompt))

    values_block = ",\n".join(rows_sql)
    # max_tokens: metric-view JSON for wide tables (50+ cols) overran the endpoint's
    # default output cap and got truncated -> JSON parse failed. Set a generous cap.
    # failOnError=false makes AI_QUERY return a {response, errorMessage} struct per row
    # instead of aborting the whole batch when one row fails.
    # NOTE: responseFormat json_object was tried but this endpoint rejects it
    # ("responseFormat is invalid or unsupported by the model") -> removed. The prompt
    # already asks for a bare JSON object and _parse_single_json_safe strips fences.
    mt = int(max_tokens) if max_tokens else _SL_GEN_MAX_TOKENS
    batch_sql = (
        f"SELECT view_name, AI_QUERY('{_safe_model_endpoint(model)}', prompt, "
        f"modelParameters => named_struct('max_tokens', {mt}), "
        f"failOnError => false) AS response "
        f"FROM VALUES\n{values_block}\nAS t(view_name, prompt)"
    )
    timeout = 60 + 120 * min(len(plan_views), 6)

    try:
        result_rows = execute_sql(batch_sql, timeout=timeout, parameters=params)
    except Exception as exc:
        logger.warning("Batch AI_QUERY failed (%d views, simple=%s): %s", len(plan_views), simple, str(exc)[:300])
        return [], [{"name": pv.get("name", "?"), "error": str(exc)[:200]} for pv in plan_views]

    definitions: list[dict] = []
    failures: list[dict] = []
    for row in (result_rows or []):
        vname = row.get("view_name", "?")
        # With failOnError=false, AI_QUERY wraps the output in a struct. The actual
        # field name is `result` (not `response`), and the model's JSON is further
        # wrapped in a ```json fence INSIDE that string -- i.e. double-wrapped:
        #   {"result": "```json\n{...actual definition...}```", "errorMessage": null}
        # Unwrap the struct (dict or JSON string), accept result/response, then let
        # _parse_single_json_safe strip the inner fence. Plain string = backward-compat.
        raw = row.get("response", "")
        ai_err = ""
        if isinstance(raw, str):
            s = raw.strip()
            if s.startswith("{") and ('"result"' in s or '"response"' in s or '"errorMessage"' in s):
                try:
                    parsed = json.loads(s)
                    raw = parsed.get("result") or parsed.get("response") or ""
                    ai_err = parsed.get("errorMessage") or ""
                except Exception:
                    pass
        elif isinstance(raw, dict):
            ai_err = raw.get("errorMessage") or ""
            raw = raw.get("result") or raw.get("response") or ""
        resp = raw or ""
        if not resp:
            failures.append({"name": vname, "error": f"Empty AI_QUERY response{(': ' + ai_err) if ai_err else ''}"})
            continue
        defn = _parse_single_json_safe(resp)
        if defn and defn.get("source"):
            defn.setdefault("name", vname)
            definitions.append(defn)
        else:
            failures.append({"name": vname, "error": f"No valid definition parsed (len={len(resp)}, ends_ok={resp.rstrip().endswith('}')}). Prefix: {resp[:150]} ... Suffix: {resp[-80:]}"})

    return definitions, failures


def _inject_fk_joins(plan_views: list[dict], tables: list[str], cat: str, sch: str) -> tuple:
    """Add high-confidence FK joins to plan views, capped at 3 per view.

    Returns (plan_views, fk_rows) so callers can reuse FK data for source validation.
    """
    fq_tables = [t if "." in t else f"{cat}.{sch}.{t}" for t in tables]
    in_clause = ", ".join(f"'{t}'" for t in fq_tables)
    _ensure_fk_relationship_columns()
    try:
        fk_rows = execute_sql(
            f"SELECT src_table, dst_table, src_column, dst_column, "
            f"       pk_uniqueness, join_condition, is_composite "
            f"FROM {fq('fk_predictions')} WHERE is_fk = 'true' AND final_confidence >= 0.85 "
            f"AND (src_table IN ({in_clause}) OR dst_table IN ({in_clause}))"
        )
    except Exception:
        return plan_views, []
    if not fk_rows:
        return plan_views, []

    fk_by_table: dict[str, list[dict]] = {}
    for fk in fk_rows:
        fk_by_table.setdefault(fk["src_table"], []).append(fk)
        fk_by_table.setdefault(fk["dst_table"], []).append(fk)

    for pv in plan_views:
        src = pv.get("source", "")
        if not src:
            continue
        fks = fk_by_table.get(src, [])
        if not fks:
            continue
        existing_join_sources = {j.get("source", "") for j in pv.get("joins", [])}
        added = 0
        for fk in fks:
            if added >= 3:
                break
            if fk["src_table"] == src:
                join_table, fk_col, pk_col = fk["dst_table"], fk["src_column"], fk["dst_column"]
            else:
                join_table, fk_col, pk_col = fk["src_table"], fk["dst_column"], fk["src_column"]
            if join_table in existing_join_sources:
                continue
            alias = join_table.split(".")[-1]
            fk_col = fk_col.split(".")[-1]
            pk_col = pk_col.split(".")[-1]
            # Composite key: render the multi-column condition for THIS direction.
            # The stored condition is authored child->parent with the child side
            # qualified "source"; the plan source (`src`) may be either endpoint,
            # so parse + re-render rather than reducing to one column (which would
            # under-constrain the join) or replaying the wrong-direction string.
            src_is_child = (fk["src_table"] == src)
            pairs = (_parse_join_condition(fk["join_condition"], "source")
                     if (fk.get("is_composite") and fk.get("join_condition")) else None)
            if pairs:
                child_al, parent_al = ("source", alias) if src_is_child else (alias, "source")
                on_clause = _render_join_condition(pairs, child_al, parent_al)
            else:
                on_clause = f"source.{fk_col} = {alias}.{pk_col}"
            pv.setdefault("joins", []).append({
                "name": alias,
                "source": join_table,
                "on": on_clause,
            })
            existing_join_sources.add(join_table)
            added += 1
    return plan_views, fk_rows


def _yaml_dry_run(defn: dict, include_materialization: bool = False) -> Optional[str]:
    """Attempt CREATE VIEW WITH METRICS LANGUAGE YAML; return error string or None.

    The temp validation view is ALWAYS created in the app's own metadata_results schema
    (``CATALOG``.``SCHEMA``) -- a UC-native, always-writable location we can freely
    CREATE/read/DROP in. It is deliberately NOT created in the metric view's source
    catalog: a federated/foreign source catalog is read-only, so a source-located dry-run
    fails with UC_LAKEHOUSE_FEDERATION_WRITES_NOT_ALLOWED even though the definition (which
    only *references* the foreign source) is valid. The dry-run view still references the
    real source; it just *lives* in metadata_results.
    """
    try:
        yaml_body = _definition_to_yaml(defn, include_materialization=include_materialization)
        mv_name = defn.get("name", "dry_run_test")
        dry_name = f"`{out_catalog()}`.`{out_schema()}`.`_mv_dryrun_{mv_name}`"
        execute_sql(
            f"CREATE OR REPLACE VIEW {dry_name}\nWITH METRICS LANGUAGE YAML AS $$\n{yaml_body}$$",
            timeout=30,
        )
        execute_sql(f"DROP VIEW IF EXISTS {dry_name}", timeout=15)
        return None
    except Exception as e:
        err = str(e)
        if "DROP VIEW" in err:
            return None
        return f"YAML dry-run failed: {err}"


def _run_sl_generation(
    task_id: str,
    tables: list[str],
    questions: list[str],
    cat: str,
    sch: str,
    model: str,
    project_id: str = None,
    mode: str = "replace",
    business_context: str = None,
    profile_id: str = None,
    generation_style: str = "comprehensive",
    max_views: int = None,
    materialize: bool = False,
    materialization_schedule: str = "every 6 hours",
    max_tokens: int = 0,
):
    """Background thread for in-app metric view generation (two-phase).

    ``max_tokens`` caps per-view generation output (0 -> _SL_GEN_MAX_TOKENS).
    """
    from datetime import datetime as _dt

    task = _sl_tasks[task_id]
    try:
        _ensure_semantic_layer_tables()

        # Load the project's confirmed ERD (if the user built one in the designer).
        # It seeds two things below: the recommended view count and preferred fact
        # sources. Absent -> behavior is unchanged (full backward-compat).
        erd = None
        if project_id:
            try:
                erd_rows = execute_sql(
                    f"SELECT erd_json FROM {fq('semantic_layer_projects')} "
                    f"WHERE project_id = '{project_id}'"
                )
                raw_erd = erd_rows[0].get("erd_json") if erd_rows else None
                if raw_erd:
                    erd = json.loads(raw_erd) if isinstance(raw_erd, str) else raw_erd
            except Exception as exc:
                logger.warning("Failed to load project ERD: %s", exc)

        # Persist questions for traceability
        if questions:
            now_ts = _dt.utcnow().isoformat()
            q_values = []
            for q in questions:
                q_esc = q.strip().replace("'", "''")
                if q_esc:
                    q_values.append(f"('{_uuid.uuid4()}', '{q_esc}', 'pending', '{now_ts}', NULL)")
            if q_values:
                try:
                    execute_sql(f"INSERT INTO {fq('semantic_layer_questions')} VALUES {', '.join(q_values)}", timeout=30)
                except Exception as exc:
                    logger.warning("Failed to persist questions: %s", exc)

        if mode == "replace_all" and project_id:
            try:
                execute_sql(
                    f"UPDATE {fq('metric_view_definitions')} SET status = 'superseded' "
                    f"WHERE project_id = '{project_id}' AND status IN ('created', 'validated', 'failed')"
                )
            except Exception:
                pass

        # Pre-generation gate: check which requested tables already have active views
        existing_mvs: dict[str, list[dict]] = {}  # source_table -> [{name, status}]
        try:
            existing_rows = execute_sql(
                f"SELECT metric_view_name, source_table, status "
                f"FROM {fq('metric_view_definitions')} "
                f"WHERE status IN ('applied', 'validated', 'created') LIMIT 200"
            )
            for r in (existing_rows or []):
                src = (r.get("source_table") or "").lower()
                if src:
                    existing_mvs.setdefault(src, []).append({
                        "name": r.get("metric_view_name", ""),
                        "status": r.get("status", ""),
                    })
        except Exception:
            pass

        covered_tables_block = ""
        if existing_mvs and mode != "replace_all":
            covered = []
            uncovered = []
            for t in tables:
                matches = existing_mvs.get(t.lower(), [])
                applied = [m for m in matches if m["status"] == "applied"]
                if applied:
                    covered.append((t, applied[0]["name"]))
                else:
                    uncovered.append(t)

            if covered and not uncovered:
                names = [f"{name} (source: {t})" for t, name in covered]
                task.update({
                    "status": "done",
                    "stage": "done",
                    "result": {
                        "generated": 0, "validated": 0, "failed": 0, "repaired": 0,
                        "skipped_reason": "all_covered",
                        "message": f"All requested tables already have applied metric views: {', '.join(names)}. "
                                   "Delete or supersede existing views to regenerate.",
                        "existing_views": [{"table": t, "view": n} for t, n in covered],
                    },
                })
                return

            if covered and uncovered:
                covered_tables_block = (
                    "\nALREADY COVERED (these tables already have applied metric views -- "
                    "do NOT create new views sourced from them, but you MAY join to them from uncovered source tables):\n"
                    + "\n".join(f"  - {t} (view: {n})" for t, n in covered)
                )
                logger.info(
                    "Marking %d tables as covered (still in context for joins): %s",
                    len(covered),
                    ", ".join(n for _, n in covered),
                )

        # Compute effective max_views cap based on eligible (uncovered) tables.
        # When a confirmed ERD exists, its coverage-aware sufficiency count is the
        # authoritative recommendation AND the floor for the anti-runaway hard_cap.
        num_eligible = len(uncovered) if (existing_mvs and mode != "replace_all" and uncovered) else len(tables)
        erd_recommended = 0
        if erd:
            er = (erd.get("sufficiency") or {}).get("metric_views_recommended")
            if isinstance(er, int) and er > 0:
                erd_recommended = min(er, 15)
        recommended, hard_cap, effective_max = _compute_view_cap(
            num_eligible, erd_recommended, max_views
        )
        logger.info("max_views cap: user=%s recommended=%d hard_cap=%d effective=%d (eligible=%d, erd=%s)",
                     max_views, recommended, hard_cap, effective_max, num_eligible, bool(erd))
        task["effective_max"] = effective_max

        task["stage"] = "building_context"
        # Always build context from ALL project tables so the LLM can see join paths
        context = _build_sl_context(tables, cat, sch, questions=questions, business_context=business_context, profile_id=profile_id)
        if covered_tables_block:
            context = context + "\n" + covered_tables_block
        if not context.strip():
            task.update({"status": "error", "error": "No metadata found for selected tables. Run metadata generation first."})
            return

        # Phase 1: Plan
        task["stage"] = "planning"
        erd_fact_hint = None
        if erd:
            erd_fact_hint = [
                n.get("table") for n in (erd.get("nodes") or [])
                if n.get("role") in ("fact", "source") and n.get("table")
            ] or None
        plan_prompt = _build_plan_prompt(questions, context, generation_style=generation_style,
                                         max_views=effective_max, num_eligible=num_eligible,
                                         fact_hint=erd_fact_hint)
        rows = execute_sql(f"SELECT AI_QUERY('{_safe_model_endpoint(model)}', :prompt) as response", timeout=180,
                           parameters=[StatementParameterListItem(name="prompt", value=plan_prompt)])
        plan_response = rows[0]["response"] if rows else ""
        plan_views = []
        if plan_response:
            try:
                plan_data = _parse_single_json_safe(plan_response)
                plan_views = plan_data.get("views") or []
            except Exception:
                pass

        if len(plan_views) > effective_max:
            logger.warning("Planner returned %d views, truncating to %d", len(plan_views), effective_max)
            plan_views.sort(key=lambda v: len(v.get("question_indices", [])), reverse=True)
            plan_views = plan_views[:effective_max]

        sl_fk_rows = []
        if plan_views:
            plan_views, sl_fk_rows = _inject_fk_joins(plan_views, tables, cat, sch)

        # Phase 2: Batch generate -- one AI_QUERY per view, all in one SQL call
        definitions = []
        if plan_views:
            task.update({"stage": "generating", "planned": len(plan_views)})
            definitions, failures = _batch_generate_views(plan_views, questions, context, model, max_tokens=max_tokens)
            logger.info("Phase 2 batch: %d succeeded, %d failed", len(definitions), len(failures))

            # Phase 2b: Retry failures with simplified prompts (no joins, basic aggs)
            if failures:
                task.update({"stage": "retrying", "retry_count": len(failures)})
                failed_names = {f["name"] for f in failures}
                failed_plans = [pv for pv in plan_views if pv.get("name") in failed_names]
                retry_defs, retry_fails = _batch_generate_views(
                    failed_plans, questions, context, model, simple=True, max_tokens=max_tokens,
                )
                definitions.extend(retry_defs)
                logger.info("Phase 2b retry: %d recovered, %d still failed", len(retry_defs), len(retry_fails))
                if retry_fails:
                    task["phase2_failures"] = retry_fails
                if retry_defs:
                    task["retry_recovered"] = len(retry_defs)

        # Persist Phase 2/2b terminal failures to metric_view_definitions as
        # status='failed'. WHY: the in-memory task object (phase2_failures) is lost
        # on app restart and app logs aren't reachable with a PAT, so generation
        # failures left no durable trace. Writing a 'failed' row (same shape as the
        # success path below) makes the failure + reason queryable via SQL
        # (SELECT ... WHERE status='failed'), matching how validation failures are
        # already recorded.
        terminal_failures = task.get("phase2_failures") or []
        if terminal_failures:
            plan_src = {pv.get("name"): pv.get("source", "") for pv in plan_views}
            now_f = _dt.utcnow().isoformat()
            proj_val_f = f"'{project_id}'" if project_id else "NULL"
            for f in terminal_failures:
                try:
                    fid = str(_uuid.uuid4())
                    fname = str(f.get("name", f"metric_view_{fid[:8]}")).replace("'", "''")
                    fsrc = str(plan_src.get(f.get("name"), "")).replace("'", "''")
                    ferr = f"generation failed (phase2): {str(f.get('error', ''))}".replace("'", "''")
                    execute_sql(
                        f"INSERT INTO {fq('metric_view_definitions')} VALUES "
                        f"('{fid}', '{fname}', '{fsrc}', :json_def, '', "
                        f"'failed', '{ferr}', NULL, '{now_f}', NULL, 1, NULL, {proj_val_f}, "
                        f"NULL, NULL, NULL, NULL, NULL, NULL)",
                        parameters=[StatementParameterListItem(name="json_def", value="{}")],
                    )
                except Exception as _e:
                    logger.warning("Failed to persist phase2 failure '%s': %s", f.get("name"), _e)

        if not definitions:
            task.update({
                "status": "error",
                "error": "AI returned no valid metric view definitions. Try reducing the number of views or tables selected (4-5 at a time recommended).",
                "phase2_failures": task.get("phase2_failures") or [],
            })
            return

        task.update({"stage": "validating", "generated": len(definitions)})
        now = _dt.utcnow().isoformat()
        stats = {"generated": 0, "validated": 0, "failed": 0, "repaired": 0}
        per_definition_results: list[dict] = []

        for defn in definitions:
            defn_id = str(_uuid.uuid4())
            mv_name = defn.get("name", f"metric_view_{defn_id[:8]}")
            source = defn.get("source", "")

            # Auto-fix common AI expression mistakes before validation
            for item_type in ("dimensions", "measures"):
                for item in defn.get(item_type, []):
                    if item.get("expr"):
                        item["expr"] = _autofix_expr(item["expr"])
            if defn.get("filter"):
                defn["filter"] = _autofix_expr(defn["filter"])
            defn = _normalize_joins(defn)
            defn = _fix_join_alias_refs(defn)
            defn = _restructure_chained_to_nested(defn)
            defn = _qualify_nested_refs(defn)

            # Fuzzy-match hallucinated column names to actual columns
            src = defn.get("source", "")
            if src:
                src_cols = _resolve_table_columns(src)
                if src_cols:
                    _tbl_cols: dict[str, set[str]] = {"source": src_cols}
                    def _resolve_join_cols(jlist):
                        for j in jlist:
                            j_src = j.get("source", "")
                            j_name = j.get("name", "")
                            if j_name and j_src:
                                j_cols = _resolve_table_columns(j_src)
                                if j_cols:
                                    _tbl_cols[j_name.lower()] = j_cols
                            if j.get("joins"):
                                _resolve_join_cols(j["joins"])
                    _resolve_join_cols(defn.get("joins", []))
                    defn = _autofix_dimension_columns(defn, _tbl_cols)

            json_str = json.dumps(defn)

            # Name collision check against existing definitions
            mv_esc = mv_name.replace("'", "''")
            collision_rows = []
            try:
                collision_rows = execute_sql(
                    f"SELECT definition_id, status FROM {fq('metric_view_definitions')} "
                    f"WHERE metric_view_name = '{mv_esc}' AND status NOT IN ('superseded', 'deleted') LIMIT 5"
                ) or []
            except Exception:
                pass

            collision_applied = any(cr.get("status") == "applied" for cr in collision_rows)
            collision_active = any(cr.get("status") in ("validated", "created") for cr in collision_rows)

            if collision_applied:
                logger.info("Skipping '%s': an applied view with this name already exists", mv_name)
                per_definition_results.append({
                    "name": mv_name, "source": source, "status": "skipped",
                    "validation_errors": [f"Metric view '{mv_name}' already exists and is applied. Delete or drop it first."],
                })
                stats.setdefault("skipped", 0)
                stats["skipped"] += 1
                stats["generated"] += 1
                continue

            if collision_active:
                # Rename the NEW view to avoid superseding existing validated/created ones
                suffix = 2
                while True:
                    candidate = f"{mv_name}_v{suffix}"
                    cand_esc = candidate.replace("'", "''")
                    try:
                        dup = execute_sql(
                            f"SELECT 1 FROM {fq('metric_view_definitions')} "
                            f"WHERE metric_view_name = '{cand_esc}' AND status NOT IN ('superseded', 'deleted') LIMIT 1"
                        )
                    except Exception:
                        dup = []
                    if not dup:
                        break
                    suffix += 1
                    if suffix > 20:
                        break
                logger.info("Renaming new view '%s' -> '%s' to avoid collision with existing definition", mv_name, candidate)
                mv_name = candidate
                defn["name"] = mv_name
                json_str = json.dumps(defn)

            # Supersede only failed siblings with the same name
            if collision_rows:
                failed_ids = [cr["definition_id"] for cr in collision_rows if cr.get("status") == "failed"]
                if failed_ids:
                    id_list = ", ".join(f"'{sid}'" for sid in failed_ids)
                    try:
                        execute_sql(
                            f"UPDATE {fq('metric_view_definitions')} SET status = 'superseded' "
                            f"WHERE definition_id IN ({id_list})"
                        )
                    except Exception:
                        pass

            def _validate_defn(d: dict) -> list[str]:
                errs = _validate_definition_structure(d)
                if not errs:
                    d_joins = d.get("joins", [])
                    for itype in ("dimensions", "measures"):
                        for item in d.get(itype, []):
                            expr = item.get("expr", "")
                            if d.get("source") and expr:
                                err, fixed_expr = _validate_expr(expr, d["source"], d_joins)
                                if err:
                                    errs.append(f"{itype} '{item.get('name', '')}': {err}")
                                elif fixed_expr != expr:
                                    item["expr"] = fixed_expr
                return errs

            _infer_format_specs(defn)
            _fix_percentage_scaling(defn)
            errors = _validate_defn(defn)

            # Phase 3: Self-repair -- up to 2 LLM retries for failed definitions
            for repair_round in range(1, 3):
                if not errors:
                    break
                logger.info("Definition '%s' repair round %d (%d errors)", mv_name, repair_round, len(errors))
                repaired = _sl_self_repair(defn, errors, model)
                if not repaired:
                    break
                for itype in ("dimensions", "measures"):
                    for item in repaired.get(itype, []):
                        if item.get("expr"):
                            item["expr"] = _autofix_expr(item["expr"])
                if repaired.get("filter"):
                    repaired["filter"] = _autofix_expr(repaired["filter"])
                _infer_format_specs(repaired)
                _fix_percentage_scaling(repaired)
                repair_errors = _validate_defn(repaired)
                if not repair_errors or len(repair_errors) < len(errors):
                    defn = repaired
                    errors = repair_errors
                    mv_name = defn.get("name", mv_name)
                    source = defn.get("source", source)
                    if not errors:
                        stats["repaired"] += 1
                    logger.info("Self-repair round %d %s for '%s' (%d remaining errors)",
                                repair_round, "succeeded" if not errors else "improved", mv_name, len(errors))
                else:
                    break

            if source and source.count('.') < 2:
                match = [t for t in tables if t.endswith('.' + source) or t.split('.')[-1] == source.split('.')[-1]]
                if match:
                    source = match[0]

            # Source validation: warn on dim+fact, recover if failed
            from dbxmetagen.semantic_layer import check_dim_source_pattern, _swap_source_and_join
            src_warning = check_dim_source_pattern(defn, sl_fk_rows)
            if src_warning:
                logger.warning("Source pattern warning for '%s': %s", mv_name, src_warning["message"])
                if errors:
                    # Tier 1: swap source and join
                    swapped = _swap_source_and_join(defn, src_warning["suspected_fact"])
                    swap_errors = _validate_defn(swapped)
                    if not swap_errors:
                        logger.info("Tier 1 recovery (swap) succeeded for '%s'", mv_name)
                        defn = swapped
                        source = defn.get("source", source)
                        errors = []
                    else:
                        # Tier 2: strip fact joins, keep dim-only
                        import copy
                        dim_only = copy.deepcopy(defn)
                        dim_only["joins"] = [
                            j for j in dim_only.get("joins", [])
                            if j.get("source", "").split(".")[-1].lower() != src_warning["suspected_fact"].lower()
                        ]
                        dim_errors = _validate_defn(dim_only)
                        if not dim_errors:
                            logger.info("Tier 2 recovery (dim-only) succeeded for '%s'", mv_name)
                            defn = dim_only
                            errors = []

            # Post-processing runs on final definition (after all recovery paths)
            defn = _normalize_joins(defn)
            defn = _fix_join_alias_refs(defn)
            defn = _restructure_chained_to_nested(defn)
            defn = _qualify_nested_refs(defn)
            _infer_format_specs(defn)
            _fix_percentage_scaling(defn)
            _backfill_agent_metadata(defn)
            _strip_kpi_references(defn)
            _drop_broken_measures(defn)
            _drop_placeholder_dimensions(defn)
            cx = _score_definition_complexity(defn, available_cols=_mv_available_cols(defn))

            if materialize:
                defn["materialization"] = _build_materialization(defn, materialization_schedule)
                errors = (errors or []) + _validate_materialization(defn)

            if not errors and defn.get("source"):
                yaml_err = _yaml_dry_run(
                    defn,
                    include_materialization=materialize or bool(defn.get("materialization")),
                )
                if yaml_err:
                    errors.append(yaml_err)
                    logger.info("YAML dry-run failed for '%s': %s", mv_name, yaml_err[:200])

            json_str = json.dumps(defn)
            status = "validated" if not errors else "failed"
            error_str = "; ".join(errors).replace("'", "''") if errors else ""
            proj_val = f"'{project_id}'" if project_id else "NULL"
            execute_sql(
                f"INSERT INTO {fq('metric_view_definitions')} VALUES "
                f"('{defn_id}', '{mv_name}', '{source}', :json_def, '', "
                f"'{status}', '{error_str}', NULL, '{now}', NULL, 1, NULL, {proj_val}, "
                f"{cx['complexity_score']}, '{cx['complexity_level']}', NULL, NULL, "
                f"{cx['quality_score']}, '{cx['quality_level']}')",
                parameters=[StatementParameterListItem(name="json_def", value=json_str)],
            )
            stats[status] += 1
            stats["generated"] += 1
            per_definition_results.append({
                "name": mv_name,
                "source": source,
                "status": status,
                "validation_errors": errors if errors else None,
                "complexity": cx.get("complexity_level"),
                "quality": cx.get("quality_level"),
                "has_materialization": bool(defn.get("materialization")),
            })

        stats["materialize"] = materialize
        stats["materialization_schedule"] = materialization_schedule if materialize else None
        stats["materialized_count"] = sum(
            1 for r in per_definition_results if r.get("has_materialization")
        )

        # Flag duplicate-source views (same grain generated more than once)
        source_seen: dict[str, list[str]] = {}
        for r in per_definition_results:
            src = r.get("source", "")
            if src:
                source_seen.setdefault(src, []).append(r["name"])
        for src, names in source_seen.items():
            if len(names) > 1:
                logger.warning("Duplicate source grain '%s' across views: %s", src, names)
                stats.setdefault("warnings", []).append(
                    f"Multiple views share source {src.split('.')[-1]}: {', '.join(names)}. "
                    "Consider merging into one comprehensive grain view."
                )

        # Post-generation: LLM coverage check
        coverage = None
        if stats["validated"] > 0 and questions:
            task["stage"] = "checking_coverage"
            try:
                view_summaries = []
                for defn in definitions:
                    measures = [m.get("name", "") for m in defn.get("measures", [])]
                    view_summaries.append(f"- {defn.get('name', '')}: measures=[{', '.join(measures)}]")
                views_block = "\n".join(view_summaries)
                q_block = "\n".join(f"  {i+1}. {q}" for i, q in enumerate(questions))
                cov_prompt = f"""You are evaluating metric view coverage. For each business question, determine if it is COVERED (answerable by the generated metric views) or NOT_COVERED.

GENERATED METRIC VIEWS:
{views_block}

BUSINESS QUESTIONS:
{q_block}

Return ONLY a JSON object: {{"covered": [<1-based question indices>], "not_covered": [<1-based question indices>]}}"""
                cov_rows = execute_sql(f"SELECT AI_QUERY('{_safe_model_endpoint(model)}', :prompt) as response", timeout=60,
                                       parameters=[StatementParameterListItem(name="prompt", value=cov_prompt)])
                cov_resp = cov_rows[0]["response"] if cov_rows else ""
                coverage = _parse_single_json_safe(cov_resp)
                if coverage:
                    stats["coverage"] = coverage
            except Exception as exc:
                logger.warning("Coverage check failed: %s", exc)

        # Post-generation: programmatic KPI coverage check
        kpi_cov = None
        if stats["validated"] > 0 and definitions:
            try:
                kpi_cov = _compute_kpi_coverage(definitions, tables, project_id)
                if kpi_cov:
                    stats["kpi_coverage"] = kpi_cov
                    # Surface un-implemented KPIs as a user-visible warning so a
                    # gap is actionable (the user can use Add measures per view).
                    missing = kpi_cov.get("missing") or []
                    if missing:
                        shown = ", ".join(missing[:10])
                        more = f" (+{len(missing) - 10} more)" if len(missing) > 10 else ""
                        stats.setdefault("warnings", []).append(
                            f"{len(missing)} KPI(s) not implemented as a measure: {shown}{more}. "
                            "Use 'Add measures' on the relevant view to add them."
                        )
            except Exception as exc:
                logger.warning("KPI coverage check failed: %s", exc)

        stats["definitions"] = per_definition_results
        if stats["generated"] > 0 and stats["validated"] == 0:
            logger.warning("All %d generated metric views failed validation", stats["generated"])
            stats.setdefault("warnings", []).append(
                f"All {stats['generated']} generated metric view(s) failed validation. "
                "Review the errors for each definition and consider adjusting the questions or table scope."
            )
        task.update({"status": "done", "stage": "done", "result": stats})

    except Exception as e:
        logger.error("Semantic layer generation error: %s", e, exc_info=True)
        task.update({"status": "error", "error": str(e)})


@app.post("/api/semantic-layer/generate")
def start_sl_generation(req: SemanticGenerateRequest):
    """Start in-app metric view generation as a background task."""
    wh = os.environ.get("WAREHOUSE_ID", "")
    if not wh:
        raise HTTPException(500, detail="WAREHOUSE_ID not configured")
    if not req.tables:
        raise HTTPException(400, detail="No tables selected")
    if not req.questions:
        raise HTTPException(400, detail="No questions provided")

    cat = req.catalog_name or out_catalog()
    sch = req.schema_name or out_schema()
    task_id = str(_uuid.uuid4())[:12]
    _sl_tasks[task_id] = {
        "status": "running",
        "stage": "starting",
        "created": time.time(),
    }

    _spawn_with_obo(
        _run_sl_generation,
        args=(
            task_id,
            req.tables,
            req.questions,
            cat,
            sch,
            req.model_endpoint,
            req.project_id,
            req.mode,
            req.business_context,
            req.profile_id,
            req.generation_style,
            req.max_views,
            req.materialize,
            req.materialization_schedule,
        ),
    )

    cutoff = time.time() - 1800
    for tid in list(_sl_tasks):
        if _sl_tasks.get(tid, {}).get("created", 0) < cutoff:
            _sl_tasks.pop(tid, None)

    return {"task_id": task_id}


@app.get("/api/semantic-layer/generate/{task_id}")
def poll_sl_generation(task_id: str):
    task = _sl_tasks.get(task_id)
    if not task:
        raise HTTPException(404, detail="Task not found")
    return task


# ---------------------------------------------------------------------------
# Metric-view per-definition actions (retry / improve / create)
# ---------------------------------------------------------------------------

_DEFAULT_MODEL = _LLM_MODEL


def _fetch_definition(definition_id: str) -> dict:
    """Load a single metric_view_definitions row by ID."""
    rows = execute_sql(
        f"SELECT * FROM {fq('metric_view_definitions')} "
        f"WHERE definition_id = '{definition_id}'"
    )
    if not rows:
        raise HTTPException(404, detail="Definition not found")
    return rows[0]


def _cat_sch_from_source(source: str) -> tuple[str, str]:
    """Extract catalog/schema from an FQ source table, falling back to app defaults."""
    parts = source.split(".") if source else []
    if len(parts) >= 3:
        return parts[0], parts[1]
    return out_catalog(), out_schema()


def _parse_single_json(text: str) -> dict:
    """Extract a single JSON object from an AI response."""
    text = re.sub(r"^```(?:json)?\s*", "", text.strip())
    text = re.sub(r"\s*```$", "", text)
    start = text.find("{")
    end = text.rfind("}")
    if start == -1 or end == -1:
        raise ValueError("No JSON object found in AI response")
    return json.loads(text[start : end + 1])


def _parse_json_array(text: str) -> list[dict]:
    """Extract a JSON array of items from an AI response.

    Tolerant of code fences and of the model wrapping the array in an object
    (``{"measures": [...]}`` / ``{"items": [...]}`` / ``{"dimensions": [...]}``).
    Returns a list of dicts; non-dict entries are dropped by the caller."""
    text = re.sub(r"^```(?:json)?\s*", "", (text or "").strip())
    text = re.sub(r"\s*```$", "", text)
    start = text.find("[")
    end = text.rfind("]")
    if start != -1 and end != -1 and end > start:
        parsed = json.loads(text[start : end + 1])
        return parsed if isinstance(parsed, list) else []
    # Fallback: an object wrapping the array under a known key.
    obj_start = text.find("{")
    obj_end = text.rfind("}")
    if obj_start != -1 and obj_end != -1:
        obj = json.loads(text[obj_start : obj_end + 1])
        for key in ("measures", "dimensions", "items", "new_measures", "new_dimensions"):
            val = obj.get(key)
            if isinstance(val, list):
                return val
    raise ValueError("No JSON array found in AI response")


def _validate_definition(defn: dict, source: str) -> tuple[str, str]:
    """Two-tier validation: structural then expression. Returns (status, errors_str)."""
    _infer_format_specs(defn)
    _fix_percentage_scaling(defn)
    for item_type in ("dimensions", "measures"):
        for item in defn.get(item_type, []):
            if item.get("expr"):
                item["expr"] = _autofix_expr(item["expr"])
    if defn.get("filter"):
        defn["filter"] = _autofix_expr(defn["filter"])
    defn = _normalize_joins(defn)
    defn = _fix_join_alias_refs(defn)
    defn = _restructure_chained_to_nested(defn)
    defn = _qualify_nested_refs(defn)
    errors = _validate_definition_structure(defn)
    if not errors:
        defn_joins = defn.get("joins", [])
        for item_type in ("dimensions", "measures"):
            for item in defn.get(item_type, []):
                expr = item.get("expr", "")
                if source and expr:
                    err, fixed = _validate_expr(expr, source, defn_joins)
                    if err:
                        errors.append(f"{item_type} {item.get('name', '')}: {err}")
                    elif fixed != expr:
                        item["expr"] = fixed
    status = "validated" if not errors else "failed"
    return status, "; ".join(errors)


def _update_definition_row(definition_id: str, defn: dict, status: str, errors: str):
    """Create a new version row and mark the old one as superseded."""
    from datetime import datetime as _dt

    error_esc = errors.replace("'", "''")

    rows = execute_sql(
        f"SELECT version, metric_view_name, source_table, source_questions, project_id "
        f"FROM {fq('metric_view_definitions')} WHERE definition_id = '{definition_id}'"
    )
    old_version = int(rows[0].get("version") or 1) if rows else 1
    mv_name = rows[0].get("metric_view_name", "") if rows else ""
    source_table = rows[0].get("source_table", defn.get("source", "")) if rows else ""
    source_qs = rows[0].get("source_questions", "") if rows else ""
    proj_id = rows[0].get("project_id") if rows else None

    execute_sql(
        f"UPDATE {fq('metric_view_definitions')} SET status = 'superseded' "
        f"WHERE definition_id = '{definition_id}'"
    )

    new_id = str(_uuid.uuid4())
    new_version = old_version + 1
    now = _dt.utcnow().isoformat()
    proj_val = f"'{proj_id}'" if proj_id else "NULL"
    _infer_format_specs(defn)
    _fix_percentage_scaling(defn)
    _backfill_agent_metadata(defn)
    _strip_kpi_references(defn)
    _drop_broken_measures(defn)
    _drop_placeholder_dimensions(defn)
    cx = _score_definition_complexity(defn, available_cols=_mv_available_cols(defn))
    json_str = json.dumps(defn)
    execute_sql(
        f"INSERT INTO {fq('metric_view_definitions')} VALUES ("
        f"'{new_id}', '{mv_name}', '{source_table}', :json_def, '{source_qs}', "
        f"'{status}', '{error_esc}', NULL, '{now}', NULL, {new_version}, '{definition_id}', {proj_val}, "
        f"{cx['complexity_score']}, '{cx['complexity_level']}', NULL, NULL, "
        f"{cx['quality_score']}, '{cx['quality_level']}')",
        parameters=[StatementParameterListItem(name="json_def", value=json_str)],
    )
    return new_id


def _yaml_esc(s: str) -> str:
    """Escape a string for embedding inside YAML double-quotes."""
    return s.replace("\\", "\\\\").replace('"', '\\"')


_AGG_FN_RE = re.compile(
    r"\b(SUM|COUNT|AVG|MIN|MAX|STDDEV|VARIANCE|PERCENTILE|"
    r"COLLECT_LIST|COLLECT_SET|APPROX_COUNT_DISTINCT|"
    r"ANY_VALUE|FIRST|LAST)\s*\(",
    re.IGNORECASE,
)


def _build_materialization(defn: dict, schedule: str = "every 6 hours") -> dict:
    """Default materialization block: one unaggregated baseline MV (mode relaxed)."""
    mv_name = defn.get("name") or "metric_view"
    block: dict = {"mode": "relaxed"}
    if schedule and schedule.strip():
        block["schedule"] = schedule.strip()
    block["materialized_views"] = [{"name": f"{mv_name}_baseline", "type": "unaggregated"}]
    return block


def _validate_materialization(defn: dict) -> list[str]:
    """Structurally validate a materialization block. Returns error strings (empty if valid/absent)."""
    mat = defn.get("materialization")
    if mat is None:
        return []
    if not isinstance(mat, dict):
        return ["materialization must be a mapping"]
    errors: list[str] = []
    if mat.get("mode") != "relaxed":
        errors.append("materialization.mode must be 'relaxed'")
    schedule = mat.get("schedule")
    if schedule is not None:
        if not isinstance(schedule, str):
            errors.append("materialization.schedule must be a string")
        elif "TRIGGER ON UPDATE" in schedule.upper():
            errors.append("materialization.schedule does not support TRIGGER ON UPDATE")
    mvs = mat.get("materialized_views")
    if not isinstance(mvs, list) or not mvs:
        errors.append("materialization.materialized_views must be a non-empty list")
        return errors
    dim_names = {d.get("name") for d in defn.get("dimensions", []) if d.get("name")}
    measure_names = {m.get("name") for m in defn.get("measures", []) if m.get("name")}
    seen: set[str] = set()
    for entry in mvs:
        if not isinstance(entry, dict):
            errors.append("each materialized_views entry must be a mapping")
            continue
        name = entry.get("name")
        if not name:
            errors.append("materialized_views entry missing 'name'")
        elif name in seen:
            errors.append(f"duplicate materialized_views name '{name}'")
        else:
            seen.add(name)
        mtype = entry.get("type")
        if mtype not in ("aggregated", "unaggregated"):
            errors.append(f"materialized_views '{name}': type must be aggregated or unaggregated")
        if mtype == "aggregated":
            dims = entry.get("dimensions") or []
            meas = entry.get("measures") or []
            if not dims and not meas:
                errors.append(f"materialized_views '{name}': aggregated requires dimensions and/or measures")
            for d in dims:
                if d not in dim_names:
                    errors.append(f"materialized_views '{name}': unknown dimension '{d}'")
            for m in meas:
                if m not in measure_names:
                    errors.append(f"materialized_views '{name}': unknown measure '{m}'")
    return errors


_agent_ref_cache: dict[str, dict] = {}

def _load_agent_reference(name: str, sections: list[str] | None = None) -> str:
    """Load a JSON agent reference file and return selected sections as prompt text."""
    if name not in _agent_ref_cache:
        candidates = [
            os.path.join(os.path.dirname(__file__), "..", "configurations", "agent_references", name),
            os.path.join(os.path.dirname(__file__), "configurations", "agent_references", name),
            os.path.join("configurations", "agent_references", name),
        ]
        for p in candidates:
            p = os.path.normpath(p)
            if os.path.isfile(p):
                with open(p) as f:
                    _agent_ref_cache[name] = json.load(f)
                break
        else:
            _agent_ref_cache[name] = {}

    ref = _agent_ref_cache[name]
    if not ref:
        return ""
    keys = sections or list(ref.keys())
    parts = []
    for k in keys:
        val = ref.get(k)
        if val is None:
            continue
        if isinstance(val, list):
            parts.append(f"\n### {k}")
            for item in val:
                parts.append(f"- {item}" if isinstance(item, str) else f"- {json.dumps(item)}")
        elif isinstance(val, str):
            parts.append(f"\n### {k}\n{val}")
        else:
            parts.append(f"\n### {k}\n{json.dumps(val, indent=2)}")
    return "\n".join(parts)


@app.post("/api/semantic-layer/definitions/{definition_id}/retry")
def retry_definition(definition_id: str):
    """Re-attempt a failed definition by asking AI to fix validation errors."""
    row = _fetch_definition(definition_id)
    version = int(row.get("version") or 1)
    if version >= 3:
        raise HTTPException(
            409,
            detail=f"Max retries reached (v{version}). Consider re-generating with different questions or tables.",
        )

    defn = (
        json.loads(row["json_definition"])
        if isinstance(row["json_definition"], str)
        else row["json_definition"]
    )
    source = defn.get("source", row.get("source_table", ""))
    validation_errors = row.get("validation_errors", "")

    # Fetch actual available columns so the AI knows what exists
    available_cols = ""
    parts = source.split(".")
    if len(parts) == 3:
        try:
            col_rows = execute_sql(
                f"SELECT column_name, data_type FROM system.information_schema.columns "
                f"WHERE table_catalog = '{parts[0]}' AND table_schema = '{parts[1]}' AND table_name = '{parts[2]}'"
            )
            available_cols = ", ".join(
                f"{r['column_name']} ({r.get('data_type', '')})" for r in col_rows
            )
        except Exception:
            pass

    src_cat, src_sch = _cat_sch_from_source(source)
    context = _build_sl_context([source], src_cat, src_sch)
    ref_rules = _load_agent_reference("metric_view_reference.json", ["yaml_syntax_rules", "anti_patterns"])
    prompt = f"""You are fixing a metric view definition that has SQL errors.

ORIGINAL DEFINITION:
{json.dumps(defn, indent=2)}

ERRORS:
{validation_errors}

AVAILABLE COLUMNS in {source}:
{available_cols}

TABLE METADATA:
{context}

REFERENCE: SYNTAX RULES & ANTI-PATTERNS (follow these strictly)
{ref_rules}

Fix the SQL expressions. Rules:
- Only reference columns listed in AVAILABLE COLUMNS above
- Use standard Spark SQL functions (DATEDIFF, ROUND, ABS, etc.) -- these are fine as functions but are NOT columns
- DATE_TRUNC requires a quoted interval: DATE_TRUNC('MONTH', col) not DATE_TRUNC(MONTH, col)
- If a needed column doesn't exist, remove that measure/dimension rather than inventing columns
- Every metric view must keep at least one measure and one dimension

OUTPUT: Return ONLY the corrected JSON definition (single object, not array)."""

    rows = execute_sql(
        f"SELECT AI_QUERY('{_DEFAULT_MODEL}', :prompt) as response", timeout=180,
        parameters=[StatementParameterListItem(name="prompt", value=prompt)],
    )
    response = rows[0]["response"] if rows else ""
    logger.info(
        "Retry AI response (first 500 chars): %s",
        response[:500] if response else "<empty>",
    )

    new_defn = _parse_single_json(response)
    new_defn.setdefault("source", source)
    new_defn.setdefault("name", defn.get("name", ""))
    status, errs = _validate_definition(new_defn, new_defn.get("source", source))
    new_id = _update_definition_row(definition_id, new_defn, status, errs)

    return {
        "definition_id": new_id,
        "parent_id": definition_id,
        "status": status,
        "validation_errors": errs,
    }


class PutDefinitionRequest(BaseModel):
    json_definition: str


class CreateDefinitionRequest(BaseModel):
    target_catalog: str
    target_schema: str
    materialize: Optional[bool] = None
    materialization_schedule: str = "every 6 hours"
    strip_materialization: bool = False


class MaterializationPatchRequest(BaseModel):
    enabled: bool
    schedule: str = "every 6 hours"


class DropDefinitionRequest(BaseModel):
    target_catalog: str
    target_schema: str


class SuggestFixRequest(BaseModel):
    error_message: str


@app.put("/api/semantic-layer/definitions/{definition_id}")
def update_definition(definition_id: str, req: PutDefinitionRequest):
    """Save manual edits to a metric view definition's JSON."""
    _ensure_semantic_layer_tables()
    try:
        defn = json.loads(req.json_definition)
    except json.JSONDecodeError as e:
        raise HTTPException(400, detail=f"Invalid JSON: {e}")
    source = defn.get("source", "")
    status, errs = _validate_definition(defn, source) if source else ("pending", "")
    json_str = json.dumps(defn)
    err_esc = errs.replace("'", "''")
    execute_sql(
        f"UPDATE {fq('metric_view_definitions')} "
        f"SET json_definition = :json_def, status = '{status}', "
        f"validation_errors = '{err_esc}' "
        f"WHERE definition_id = '{definition_id}'",
        parameters=[StatementParameterListItem(name="json_def", value=json_str)],
    )
    return {"definition_id": definition_id, "status": status, "validation_errors": errs}


def _apply_materialization_override(defn: dict, req: CreateDefinitionRequest) -> list[str]:
    """Apply create-time materialization flags. Returns validation errors."""
    if req.strip_materialization or req.materialize is False:
        defn.pop("materialization", None)
    elif req.materialize is True and not defn.get("materialization"):
        defn["materialization"] = _build_materialization(defn, req.materialization_schedule)
    if defn.get("materialization"):
        return _validate_materialization(defn)
    return []


@app.post("/api/semantic-layer/definitions/{definition_id}/create")
def create_metric_view(definition_id: str, req: CreateDefinitionRequest):
    """Deploy a validated definition as a real UC metric view."""
    # No default output location: the caller MUST pick where the metric view is
    # deployed. We never silently fall back to the source schema or the app's own
    # catalog -- results must land in an explicitly-chosen output catalog.schema.
    if not (req.target_catalog or "").strip() or not (req.target_schema or "").strip():
        raise HTTPException(
            400,
            detail="Select an output catalog and schema before deploying the metric view.",
        )
    _ensure_semantic_layer_tables()
    row = _fetch_definition(definition_id)
    defn = json.loads(row["json_definition"]) if isinstance(row["json_definition"], str) else row["json_definition"]
    mv_name = defn.get("name") or row.get("metric_view_name", "")
    if not mv_name:
        raise HTTPException(400, detail="Definition has no metric view name")
    mat_errors = _apply_materialization_override(defn, req)
    if mat_errors:
        raise HTTPException(400, detail="; ".join(mat_errors))
    fq_mv = f"`{req.target_catalog}`.`{req.target_schema}`.`{mv_name}`"
    for item_type in ("dimensions", "measures"):
        for item in defn.get(item_type, []):
            if item.get("expr"):
                item["expr"] = _autofix_expr(item["expr"])
    if defn.get("filter"):
        defn["filter"] = _autofix_expr(defn["filter"])
    include_mat = bool(defn.get("materialization"))
    yaml_body = _definition_to_yaml(defn, include_materialization=include_mat)
    sql = f"CREATE OR REPLACE VIEW {fq_mv}\nWITH METRICS LANGUAGE YAML AS $$\n{yaml_body}$$"
    try:
        execute_sql(sql, timeout=60)
    except Exception as e:
        err_msg = str(e).replace("'", "''")
        execute_sql(
            f"UPDATE {fq('metric_view_definitions')} "
            f"SET status = 'failed', validation_errors = '{err_msg}' "
            f"WHERE definition_id = '{definition_id}'"
        )
        raise HTTPException(400, detail=str(e))
    # Tag as draft for governance
    try:
        execute_sql(f"ALTER VIEW {fq_mv} SET TBLPROPERTIES ('certification_status' = 'draft', 'generated_by' = 'dbxmetagen')", timeout=15)
    except Exception:
        pass
    execute_sql(
        f"UPDATE {fq('metric_view_definitions')} "
        f"SET status = 'applied', applied_at = current_timestamp(), "
        f"deployed_catalog = '{req.target_catalog}', deployed_schema = '{req.target_schema}', "
        f"json_definition = :json_def "
        f"WHERE definition_id = '{definition_id}'",
        parameters=[StatementParameterListItem(name="json_def", value=json.dumps(defn))],
    )
    # Supersede non-applied siblings with the same name (applied views are never auto-superseded)
    mv_esc = mv_name.replace("'", "''")
    try:
        execute_sql(
            f"UPDATE {fq('metric_view_definitions')} SET status = 'superseded' "
            f"WHERE metric_view_name = '{mv_esc}' AND definition_id != '{definition_id}' "
            f"AND status NOT IN ('superseded', 'deleted', 'applied')"
        )
    except Exception:
        pass
    try:
        _trigger_sg_sync_if_idle()
    except Exception:
        pass
    return {"definition_id": definition_id, "status": "applied", "metric_view": fq_mv}


@app.patch("/api/semantic-layer/definitions/{definition_id}/materialization")
def patch_definition_materialization(definition_id: str, req: MaterializationPatchRequest):
    """Enable or disable materialization on a stored definition."""
    _ensure_semantic_layer_tables()
    row = _fetch_definition(definition_id)
    if row.get("status") == "applied":
        raise HTTPException(400, detail="Cannot change materialization on an applied view. Drop it first.")
    defn = json.loads(row["json_definition"]) if isinstance(row["json_definition"], str) else row["json_definition"]
    if req.enabled:
        defn["materialization"] = _build_materialization(defn, req.schedule)
    else:
        defn.pop("materialization", None)
    errors = _validate_materialization(defn) if defn.get("materialization") else []
    struct_errors = _validate_definition_structure(defn)
    errors = errors + struct_errors
    status = "validated" if not errors else "failed"
    error_str = "; ".join(errors).replace("'", "''") if errors else ""
    json_str = json.dumps(defn)
    execute_sql(
        f"UPDATE {fq('metric_view_definitions')} "
        f"SET json_definition = :json_def, status = '{status}', validation_errors = '{error_str}' "
        f"WHERE definition_id = '{definition_id}'",
        parameters=[StatementParameterListItem(name="json_def", value=json_str)],
    )
    return {
        "definition_id": definition_id,
        "status": status,
        "has_materialization": bool(defn.get("materialization")),
        "materialization_schedule": (defn.get("materialization") or {}).get("schedule"),
        "validation_errors": errors or None,
    }


class CertifyRequest(BaseModel):
    target_catalog: str
    target_schema: str
    status: str = "certified"


@app.post("/api/semantic-layer/definitions/{definition_id}/certify")
def certify_metric_view(definition_id: str, req: CertifyRequest):
    """Promote a deployed metric view from draft to certified (or back)."""
    _ensure_semantic_layer_tables()
    row = _fetch_definition(definition_id)
    defn = json.loads(row["json_definition"]) if isinstance(row["json_definition"], str) else row["json_definition"]
    mv_name = defn.get("name") or row.get("metric_view_name", "")
    if not mv_name:
        raise HTTPException(400, detail="Definition has no metric view name")
    if row.get("status") != "applied":
        raise HTTPException(400, detail="Only applied metric views can be certified")
    fq_mv = f"`{req.target_catalog}`.`{req.target_schema}`.`{mv_name}`"
    cert_status = req.status.replace("'", "''")
    try:
        execute_sql(f"ALTER VIEW {fq_mv} SET TBLPROPERTIES ('certification_status' = '{cert_status}')", timeout=15)
    except Exception as e:
        raise HTTPException(400, detail=str(e))
    return {"definition_id": definition_id, "metric_view": fq_mv, "certification_status": cert_status}


class TransferOwnershipRequest(BaseModel):
    target_catalog: str
    target_schema: str
    new_owner: Optional[str] = None


@app.post("/api/semantic-layer/definitions/{definition_id}/transfer-ownership")
def transfer_metric_view_ownership(definition_id: str, req: TransferOwnershipRequest):
    """Transfer ownership of a deployed metric view to the current user (or a specified principal).

    Warning: once ownership is transferred away from the app service principal,
    the app can no longer ALTER or DROP this view.
    """
    _ensure_semantic_layer_tables()
    row = _fetch_definition(definition_id)
    defn = json.loads(row["json_definition"]) if isinstance(row["json_definition"], str) else row["json_definition"]
    mv_name = defn.get("name") or row.get("metric_view_name", "")
    if not mv_name:
        raise HTTPException(400, detail="Definition has no metric view name")
    if row.get("status") != "applied":
        raise HTTPException(400, detail="Only applied metric views can have ownership transferred")
    owner = req.new_owner or _resolve_user_identity()[0]
    if not owner:
        raise HTTPException(400, detail="Cannot determine current user. Enable OBO or provide new_owner explicitly.")
    fq_mv = f"`{req.target_catalog}`.`{req.target_schema}`.`{mv_name}`"
    safe_owner = owner.replace("`", "``")
    try:
        execute_sql(f"ALTER VIEW {fq_mv} SET OWNER TO `{safe_owner}`", timeout=30)
    except Exception as e:
        raise HTTPException(400, detail=f"Failed to transfer ownership: {e}")
    return {"definition_id": definition_id, "metric_view": fq_mv, "new_owner": owner}


@app.get("/api/semantic-layer/export-sql")
def export_metric_views_sql(catalog: Optional[str] = None, schema: Optional[str] = None):
    """Generate a .sql file with CREATE VIEW WITH METRICS statements for all applied definitions."""
    _ensure_semantic_layer_tables()
    rows = execute_sql(
        f"SELECT * FROM {fq('metric_view_definitions')} WHERE status = 'applied'"
    )
    if not rows:
        raise HTTPException(404, detail="No applied metric view definitions found")
    default_cat = catalog or out_catalog()
    default_sch = schema or out_schema()
    statements = []
    for row in rows:
        defn = json.loads(row["json_definition"]) if isinstance(row["json_definition"], str) else row["json_definition"]
        mv_name = defn.get("name") or row.get("metric_view_name", "")
        if not mv_name:
            continue
        mv_cat = row.get("deployed_catalog") or default_cat
        mv_sch = row.get("deployed_schema") or default_sch
        fq_mv = f"`{mv_cat}`.`{mv_sch}`.`{mv_name}`"
        yaml_body = _definition_to_yaml(defn, include_materialization=True)
        statements.append(f"CREATE OR REPLACE VIEW {fq_mv}\nWITH METRICS LANGUAGE YAML AS $$\n{yaml_body}$$")
    if not statements:
        raise HTTPException(404, detail="No valid definitions to export")
    body = ";\n\n".join(statements) + ";\n"
    return Response(
        content=body,
        media_type="text/sql",
        headers={"Content-Disposition": "attachment; filename=metric_views.sql"},
    )


class ImproveRequest(BaseModel):
    analysis_issues: list | None = None
    # Optional targeted directive from an Analyze refinement button. One of
    # "add_measures" / "add_dimensions" / "check_filters"; None = general improve.
    focus: str | None = None


# Focus directives injected into the improve prompt so an Analyze button ("Add
# measures", "Add dimensions", "Check filters") steers what the LLM expands, while
# still going through the same validated re-generation + persistence path.
_IMPROVE_FOCUS_DIRECTIVES = {
    "add_measures": (
        "PRIMARY GOAL: substantially expand the MEASURES. This view is under-measured "
        "for its grain. Add every analytically useful aggregate the source+join columns "
        "support -- sums, counts, count-distincts, averages, ratios (with NULLIF guards), "
        "conditional FILTER aggregates, and rates. Keep all existing valid measures."
    ),
    "add_dimensions": (
        "PRIMARY GOAL: substantially expand the DIMENSIONS. Most source columns are not "
        "yet exposed for slicing. Add dimensions for the categorical/attribute/date "
        "columns available on the source and joined tables (including DATE_TRUNC "
        "time buckets and sensible categorizations). Keep all existing valid dimensions."
    ),
    "check_filters": (
        "PRIMARY GOAL: review the FILTER. Determine from the column metadata whether this "
        "grain needs a scope filter (e.g. active/valid records, a status flag, non-null "
        "keys). Add or correct the top-level `filter` if warranted; otherwise leave it. "
        "Do not remove valid measures or dimensions."
    ),
}


@app.post("/api/semantic-layer/definitions/{definition_id}/improve")
def improve_definition(definition_id: str, req: ImproveRequest | None = None):
    """Ask AI to improve an existing validated/applied metric view definition.

    An optional `focus` ("add_measures"/"add_dimensions"/"check_filters") from an
    Analyze refinement button steers what the LLM expands.
    """
    _ensure_semantic_layer_tables()
    row = _fetch_definition(definition_id)
    if row.get("status") == "applied":
        raise HTTPException(400, detail="Cannot improve an applied metric view. Drop it first or improve a validated (unapplied) version.")
    defn = json.loads(row["json_definition"]) if isinstance(row["json_definition"], str) else row["json_definition"]
    source = defn.get("source", row.get("source_table", ""))
    src_cat, src_sch = _cat_sch_from_source(source) if source else (out_catalog(), out_schema())
    context = _build_sl_context([source], src_cat, src_sch) if source else ""
    ref_rules = _load_agent_reference("metric_view_reference.json", ["measure_patterns", "yaml_syntax_rules"])

    issues_block = ""
    if req and req.analysis_issues:
        issues_summary = "\n".join(
            f"- [{iss.get('severity', 'medium')}] {iss.get('field', '?')}: {iss.get('message', '')}"
            for iss in req.analysis_issues[:30]
        )
        issues_block = f"""
KNOWN ISSUES -- you MUST fix ALL of these:
{issues_summary}
"""

    focus_block = ""
    if req and req.focus and req.focus in _IMPROVE_FOCUS_DIRECTIVES:
        focus_block = f"\n{_IMPROVE_FOCUS_DIRECTIVES[req.focus]}\n"

    prompt = f"""You are improving a metric view definition. Make it more comprehensive and useful.
{focus_block}

CURRENT DEFINITION:
{json.dumps(defn, indent=2)}

TABLE METADATA:
{context}

REFERENCE: BEST PRACTICES
{ref_rules}
{issues_block}
Improvements to make:
- Fix any known issues listed above FIRST
- Add missing measures that would be useful (ratios, rates, conditional aggregates)
- Improve dimension coverage (time-based truncations, categorizations)
- Ensure measure/dimension names are business-friendly
- Add FILTER-based conditional measures where relevant
- Keep existing measures/dimensions unless they are wrong
- Every metric view must have at least one measure and one dimension
- ALL string literals MUST be single-quoted (comparisons, CASE results, IN lists)
- comment fields must describe user-facing intent (what it measures, from what data). Remove any references to KPI numbers, question numbers, or the generation process.

OUTPUT: Return ONLY the improved JSON definition (single object, not array)."""

    rows = execute_sql(
        f"SELECT AI_QUERY('{_DEFAULT_MODEL}', :prompt) as response", timeout=180,
        parameters=[StatementParameterListItem(name="prompt", value=prompt)],
    )
    response = rows[0]["response"] if rows else ""
    try:
        new_defn = _parse_single_json(response)
    except (ValueError, json.JSONDecodeError) as e:
        raise HTTPException(502, detail=f"AI returned invalid response: {str(e)[:200]}")
    new_defn.setdefault("source", source)
    new_defn.setdefault("name", defn.get("name", ""))
    status, errs = _validate_definition(new_defn, new_defn.get("source", source))
    new_id = _update_definition_row(definition_id, new_defn, status, errs)
    return {"definition_id": new_id, "parent_id": definition_id, "status": status, "validation_errors": errs}


class AddItemsRequest(BaseModel):
    # "measures" | "dimensions". Filters are a single scalar, not a list, so they
    # stay on /improve (focus=check_filters) rather than this incremental path.
    kind: str = "measures"
    count: int | None = None          # soft cap on how many new items to request
    guidance: str | None = None       # optional free-text steer


_ADD_ITEMS_MAX = 8


@app.post("/api/semantic-layer/definitions/{definition_id}/add-items")
def add_items(definition_id: str, req: AddItemsRequest | None = None):
    """Incrementally add NEW measures or dimensions to an existing definition.

    Cheaper and less hallucination-prone than /improve: instead of re-sending the
    whole definition and regenerating every item, we send only the existing item
    names+exprs (as "already covered -- do NOT duplicate") plus compact column
    metadata, and ask the LLM for a small JSON array of NEW items. The result is
    merged + de-duplicated (exact-expr, name, and measure semantic keys) into the
    current definition, then validated and persisted as a new version -- exactly
    the same validate+version contract as /improve.
    """
    req = req or AddItemsRequest()
    kind = req.kind if req.kind in ("measures", "dimensions") else "measures"
    _ensure_semantic_layer_tables()
    row = _fetch_definition(definition_id)
    # Same guard as /improve: don't mutate a live UC view out from under its name.
    if row.get("status") == "applied":
        raise HTTPException(400, detail="Cannot add items to an applied metric view. Drop it first or add to a validated (unapplied) version.")
    defn = json.loads(row["json_definition"]) if isinstance(row["json_definition"], str) else row["json_definition"]
    source = defn.get("source", row.get("source_table", ""))
    existing = defn.get(kind, []) or []

    # Compact, targeted column context -- NOT _build_sl_context (KB/VS/ontology/
    # profiling), which is what makes /improve expensive. Just column names+types
    # for the source + joined tables, plus the join aliases so the LLM can write
    # alias.col references.
    col_lines: list[str] = []
    for t in _mv_defn_tables(defn):
        try:
            short = t.split(".")[-1]
            cols = execute_sql(
                f"SELECT column_name, data_type FROM {fq('column_knowledge_base')} "
                f"WHERE table_name = '{_esc_sql(t)}' OR table_name LIKE '%{_esc_sql(short)}'",
                timeout=30,
            )
            if cols:
                col_lines.append(
                    f"{short}: " + ", ".join(f"{c['column_name']} ({c.get('data_type', '')})" for c in cols)
                )
        except Exception:
            continue
    col_context = "\n".join(col_lines) if col_lines else "(column metadata unavailable)"

    join_aliases = [j.get("name", "") for j in defn.get("joins", []) if j.get("name")]
    alias_line = (
        f"Join aliases you may reference as alias.column: {', '.join(join_aliases)}"
        if join_aliases else "This view has no joins; reference source columns directly."
    )
    covered = "\n".join(f"  - {it.get('name', '?')} :: {it.get('expr', '')}" for it in existing) or "  (none yet)"
    ref_sections = ["measure_patterns"] if kind == "measures" else ["yaml_syntax_rules"]
    ref_rules = _load_agent_reference("metric_view_reference.json", ref_sections)
    cap = req.count if (req.count and req.count > 0) else _ADD_ITEMS_MAX
    guidance_line = f"\nADDITIONAL GUIDANCE: {req.guidance}\n" if req.guidance else ""

    if kind == "measures":
        kind_rules = (
            "- Each measure MUST be an aggregate (SUM, COUNT, COUNT(DISTINCT ...), AVG, ratios with "
            "NULLIF guards, FILTER conditional aggregates, etc.) over the SOURCE table's numeric columns.\n"
            "- NEVER aggregate a numeric column that comes from a JOINED DIMENSION table (e.g. "
            "SUM(dim_alias.some_amount)); a fact->dimension join fans out and inflates the result. Use "
            "dimension-table columns only as grouping dimensions.\n"
            "- Do NOT duplicate any measure already covered above (same aggregate over the same column)."
        )
    else:
        kind_rules = (
            "- Dimensions are non-aggregated grouping/slicing expressions (categorical columns, "
            "DATE_TRUNC time buckets, CASE categorizations) from the source OR any joined table.\n"
            "- Do NOT turn a numeric measure column into a dimension.\n"
            "- Do NOT duplicate any dimension already covered above."
        )

    prompt = f"""You are adding NEW {kind} to an existing Databricks metric view. Return ONLY the additions.

METRIC VIEW SOURCE: {source}
{alias_line}

COLUMNS AVAILABLE (name (type), per table):
{col_context}

{kind.upper()} ALREADY COVERED -- do NOT duplicate these:
{covered}

RULES:
{kind_rules}
{guidance_line}
REFERENCE:
{ref_rules}

Add up to {cap} genuinely NEW, analytically useful {kind}. All string literals MUST be single-quoted.
comment fields describe user-facing intent (no KPI/question numbers, no generation-process references).

OUTPUT: Return ONLY a JSON array of new {kind}: [{{"name": "...", "expr": "...", "comment": "..."}}]. No prose."""

    rows = execute_sql(
        f"SELECT AI_QUERY('{_DEFAULT_MODEL}', :prompt) as response", timeout=180,
        parameters=[StatementParameterListItem(name="prompt", value=prompt)],
    )
    response = rows[0]["response"] if rows else ""
    try:
        candidates = _parse_json_array(response)
    except (ValueError, json.JSONDecodeError) as e:
        raise HTTPException(502, detail=f"AI returned invalid response: {str(e)[:200]}")
    candidates = [c for c in candidates if isinstance(c, dict) and (c.get("expr") or "").strip()]

    accepted, skipped = _dedup_new_items(existing, candidates, kind)
    if not accepted:
        return {
            "definition_id": definition_id, "parent_id": definition_id,
            "status": row.get("status", "validated"), "validation_errors": "",
            "added": [], "skipped_duplicates": skipped, "requested": len(candidates),
        }

    defn[kind] = existing + accepted
    status, errs = _validate_definition(defn, source)
    new_id = _update_definition_row(definition_id, defn, status, errs)
    # Report names that survived the server-side dedup pass in _update_definition_row.
    final_names = {(m.get("name") or "").lower() for m in defn.get(kind, [])}
    added = [a.get("name") for a in accepted if (a.get("name") or "").lower() in final_names]
    return {
        "definition_id": new_id, "parent_id": definition_id,
        "status": status, "validation_errors": errs,
        "added": added, "skipped_duplicates": skipped, "requested": len(candidates),
    }


@app.post("/api/semantic-layer/definitions/{definition_id}/drop")
def drop_metric_view(definition_id: str, req: DropDefinitionRequest):
    """Drop a deployed metric view from Unity Catalog."""
    _ensure_semantic_layer_tables()
    row = _fetch_definition(definition_id)
    defn = json.loads(row["json_definition"]) if isinstance(row["json_definition"], str) else row["json_definition"]
    mv_name = defn.get("name") or row.get("metric_view_name", "")
    if not mv_name:
        raise HTTPException(400, detail="Definition has no metric view name")
    fq_mv = f"`{req.target_catalog}`.`{req.target_schema}`.`{mv_name}`"
    try:
        execute_sql(f"DROP VIEW IF EXISTS {fq_mv}", timeout=30)
    except Exception as e:
        raise HTTPException(400, detail=f"Failed to drop view: {e}")
    execute_sql(
        f"UPDATE {fq('metric_view_definitions')} "
        f"SET status = 'validated', applied_at = NULL "
        f"WHERE definition_id = '{definition_id}'"
    )
    return {"definition_id": definition_id, "status": "validated", "dropped": fq_mv}


@app.post("/api/semantic-layer/definitions/{definition_id}/suggest-fix")
def suggest_fix(definition_id: str, req: SuggestFixRequest):
    """Ask AI to suggest a fix for a definition that failed to create."""
    _ensure_semantic_layer_tables()
    row = _fetch_definition(definition_id)
    defn = json.loads(row["json_definition"]) if isinstance(row["json_definition"], str) else row["json_definition"]
    source = defn.get("source", row.get("source_table", ""))

    prompt = f"""A metric view definition failed to deploy with this error:

ERROR:
{req.error_message}

DEFINITION:
{json.dumps(defn, indent=2)}

Fix the definition so it deploys successfully. Rules:
- DATE_TRUNC requires a quoted interval: DATE_TRUNC('MONTH', col)
- Only use columns that exist in the source table
- All string literals must be single-quoted
- Output ONLY the corrected JSON definition (single object, not array)."""

    rows = execute_sql(
        f"SELECT AI_QUERY('{_DEFAULT_MODEL}', :prompt) as response", timeout=180,
        parameters=[StatementParameterListItem(name="prompt", value=prompt)],
    )
    response = rows[0]["response"] if rows else ""
    try:
        suggested = _parse_single_json(response)
        return {"suggested_json": json.dumps(suggested, indent=2)}
    except Exception:
        return {"suggested_json": response}


# ---------------------------------------------------------------------------
# Metric View health check, analysis, and field patching
# ---------------------------------------------------------------------------


def _compute_mv_health(defn: dict, available_cols: int | None = None, fk_rows: list | None = None) -> dict:
    """Compute a health score for a single metric view definition.

    Base is 0-10 (measures, dimensions, metadata, expression validity, richness).
    When `available_cols` (distinct source+join column count) is known, a coverage
    factor adds 2 more points (max 12) rewarding views that surface most source
    columns, and emits actionable "add measures"/"add dimensions" issues for thin
    views. Coverage is a no-op when the column count is unavailable.

    `fk_rows` (fk_predictions rows for the definition's tables), when supplied,
    upgrades the joined-dimension-aggregation fan-out issue to `high` severity when
    a fact->dimension relationship is confirmed; without it the issue is `medium`.
    """
    dims = defn.get("dimensions", [])
    measures = defn.get("measures", [])
    joins = defn.get("joins", [])
    comment = defn.get("comment", "")
    filt = defn.get("filter", "")

    dimensions_map = {}
    issues = []
    score_total = 0

    # Measures (2 pts)
    m_commented = sum(1 for m in measures if m.get("comment"))
    if len(measures) >= 3 and m_commented >= 3:
        dimensions_map["measures"] = {"score": 2, "max": 2, "detail": f"{len(measures)} measures, all commented"}
        score_total += 2
    elif len(measures) >= 1:
        dimensions_map["measures"] = {"score": 1, "max": 2, "detail": f"{len(measures)} measures ({m_commented} commented)"}
        score_total += 1
        for m in measures:
            if not m.get("comment"):
                issues.append({"field": f"measures[{measures.index(m)}].comment", "severity": "medium", "message": f"Measure '{m.get('name', '')}' has no comment", "suggestion": "Add a business description"})
    else:
        dimensions_map["measures"] = {"score": 0, "max": 2, "detail": "No measures defined"}
        issues.append({"field": "measures", "severity": "high", "message": "No measures defined", "suggestion": "Add at least one measure with an aggregate expression"})

    # Dimensions (2 pts)
    if len(dims) >= 3:
        dimensions_map["dimensions"] = {"score": 2, "max": 2, "detail": f"{len(dims)} dimensions"}
        score_total += 2
    elif len(dims) >= 1:
        dimensions_map["dimensions"] = {"score": 1, "max": 2, "detail": f"{len(dims)} dimensions (target: 3+)"}
        score_total += 1
    else:
        dimensions_map["dimensions"] = {"score": 0, "max": 2, "detail": "No dimensions defined"}
        issues.append({"field": "dimensions", "severity": "high", "message": "No dimensions defined", "suggestion": "Add dimensions for grouping/filtering"})

    # Metadata (2 pts): +1 if top-level comment; +1 if all measures/dims have comments
    meta_score = 0
    if comment:
        meta_score += 1
    else:
        issues.append({"field": "comment", "severity": "medium", "message": "No top-level comment", "suggestion": "Add a comment describing the metric view's business purpose"})
    all_items = dims + measures
    if all_items and all(i.get("comment") for i in all_items):
        meta_score += 1
    elif all_items:
        uncommented = [i.get("name", "?") for i in all_items if not i.get("comment")]
        if uncommented:
            issues.append({"field": "metadata", "severity": "low", "message": f"Missing comments on: {', '.join(uncommented[:5])}", "suggestion": "Add comments for business context"})
    dimensions_map["metadata"] = {"score": meta_score, "max": 2, "detail": f"{'Has' if comment else 'No'} top-level comment; {sum(1 for i in all_items if i.get('comment'))}/{len(all_items)} items commented"}
    score_total += meta_score

    # Expression validity (2 pts) -- structural check only (no SQL execution)
    expr_items = [i for i in (dims + measures) if i.get("expr")]
    bad_exprs = []
    for item in expr_items:
        expr = item.get("expr", "")
        if not expr.strip():
            bad_exprs.append(item.get("name", "?"))
    if filt and not filt.strip():
        bad_exprs.append("filter")
    if not bad_exprs:
        dimensions_map["expression_validity"] = {"score": 2, "max": 2, "detail": f"{len(expr_items)} expressions present"}
        score_total += 2
    elif len(bad_exprs) < len(expr_items):
        dimensions_map["expression_validity"] = {"score": 1, "max": 2, "detail": f"{len(bad_exprs)} empty expressions"}
        score_total += 1
    else:
        dimensions_map["expression_validity"] = {"score": 0, "max": 2, "detail": "All expressions empty or missing"}

    # Unquoted string literal detection (deterministic)
    _THEN_ELSE_UNQUOTED = re.compile(
        r"\b(THEN|ELSE)\s+([A-Z][A-Za-z0-9_ ()\-/+]+?)(?=\s+(?:WHEN|ELSE|END)\b)",
        re.IGNORECASE,
    )
    _IN_UNQUOTED = re.compile(r"\bIN\s*\(([^)]+)\)", re.IGNORECASE)
    for item_type in ("dimensions", "measures"):
        for idx, item in enumerate(defn.get(item_type, [])):
            expr = item.get("expr", "")
            # Check THEN/ELSE
            for m_match in _THEN_ELSE_UNQUOTED.finditer(expr):
                val = m_match.group(2).strip()
                if val.startswith("'") or val.startswith('"'):
                    continue
                if re.match(r"^-?\d+(\.\d+)?$", val):
                    continue
                if re.match(r"^[A-Za-z_]\w*\(", val):
                    continue
                if " " in val or "(" in val:
                    fixed_expr = expr.replace(val, f"'{val}'")
                    issues.append({
                        "field": f"{item_type}[{idx}].expr",
                        "severity": "high",
                        "message": f"Unquoted string literal '{val}' will cause a SQL syntax error",
                        "suggestion": f"Wrap in single quotes: '{val}'",
                        "fix_value": fixed_expr,
                    })
            # Check IN clauses
            for m_match in _IN_UNQUOTED.finditer(expr):
                body = m_match.group(1)
                for tok in body.split(","):
                    tok = tok.strip()
                    if not tok or tok.startswith("'") or tok.startswith('"'):
                        continue
                    if re.match(r"^-?\d+(\.\d+)?$", tok):
                        continue
                    if re.match(r"^[A-Za-z_]\w*$", tok) and tok.upper() in _SQL_RESERVED:
                        continue
                    if " " in tok:
                        fixed_expr = expr.replace(tok, f"'{tok}'")
                        issues.append({
                            "field": f"{item_type}[{idx}].expr",
                            "severity": "high",
                            "message": f"Unquoted string '{tok}' in IN clause will cause a SQL syntax error",
                            "suggestion": f"Wrap in single quotes: '{tok}'",
                            "fix_value": fixed_expr,
                        })

    # Fan-out risk detection (issues only, does not affect score)
    for idx, m in enumerate(measures):
        expr = m.get("expr", "").strip()
        if not expr:
            continue
        if not m.get("window") and not _AGG_FN_RE.search(expr):
            issues.append({
                "field": f"measures[{idx}].expr", "severity": "high",
                "message": f"Measure '{m.get('name', '')}' has no aggregate function -- will return one row per source row instead of aggregating",
                "suggestion": "Wrap in an aggregate like SUM(...) or COUNT(...)",
            })
        if _SELF_DIV_RE.search(re.sub(r"\s+", " ", expr)):
            issues.append({
                "field": f"measures[{idx}].expr", "severity": "high",
                "message": f"Measure '{m.get('name', '')}' is self-dividing (numerator = denominator) -- always equals 1.0",
                "suggestion": "Use different expressions for numerator and denominator, or remove this measure",
            })
        if not m.get("window") and _NESTED_AGG_RE.search(expr):
            issues.append({
                "field": f"measures[{idx}].expr", "severity": "high",
                "message": f"Measure '{m.get('name', '')}' has nested aggregate functions (e.g. SUM(COUNT(...)))",
                "suggestion": "Use a conditional aggregate (CASE/WHEN) or create a separate metric view for the inner aggregation",
            })

    # Richness (2 pts): +1 for advanced patterns; +1 for synonyms
    richness_score = 0
    has_advanced = any(
        any(kw in (m.get("expr", "").upper()) for kw in ("FILTER", "OVER(", "OVER (", "/", "RATIO", "WINDOW"))
        for m in measures
    )
    if has_advanced:
        richness_score += 1
    has_synonyms = any(i.get("synonyms") for i in dims + measures)
    if has_synonyms:
        richness_score += 1
    else:
        issues.append({"field": "synonyms", "severity": "low", "message": "No synonyms on any dimension or measure", "suggestion": "Add synonyms so Genie recognizes alternative names"})
    detail_parts = []
    if has_advanced: detail_parts.append("advanced patterns")
    if has_synonyms: detail_parts.append("synonyms")
    dimensions_map["richness"] = {"score": richness_score, "max": 2, "detail": ", ".join(detail_parts) if detail_parts else "Basic definitions only"}
    score_total += richness_score

    # Unused join detection (issues only, does not affect score)
    if joins:
        all_exprs_text = " ".join(
            [d.get("expr", "") for d in dims]
            + [m.get("expr", "") for m in measures]
            + [filt or ""]
        )

        def _check_unused_joins(jlist, prefix=""):
            for idx, j in enumerate(jlist):
                alias = j.get("name", "")
                if alias and f"{alias}." not in all_exprs_text:
                    issues.append({
                        "field": f"joins[{prefix}{idx}]",
                        "severity": "high",
                        "message": f"Join '{alias}' to {j.get('source', '?')} is never referenced by any dimension, measure, or filter expression. Unused joins risk fan-out inflation without providing analytical value.",
                        "suggestion": f"Remove the join to '{alias}' -- no expression uses columns from it.",
                    })
                nested = j.get("joins", [])
                if nested:
                    _check_unused_joins(nested, prefix=f"{prefix}{idx}.")

        _check_unused_joins(joins)

    # Fact-to-fact join detection (issues only, does not affect score)
    _FACT_PREFIXES_HEALTH = ("fct_", "fact_", "f_")
    if joins:
        for idx, j in enumerate(joins):
            join_short = j.get("source", "").split(".")[-1].lower()
            if any(join_short.startswith(p) for p in _FACT_PREFIXES_HEALTH):
                issues.append({
                    "field": f"joins[{idx}]",
                    "severity": "high",
                    "message": f"Fact-to-fact join detected: source joins to '{join_short}' which appears to be a fact table. This creates a one-to-many fan-out that inflates all aggregates.",
                    "suggestion": f"Remove the join to '{join_short}' or create a separate metric view sourced from it.",
                })

    # Joined-dimension numeric-aggregation detection (issues only). The prompt
    # already forbids aggregating a numeric column from a JOINED dimension table
    # (a fact->dim join fans out and inflates the aggregate), but that is prompt-
    # only -- this is the deterministic guard. Best-effort: any failure resolving
    # column types just skips the check (degrade like _mv_available_cols).
    if joins and measures:
        try:
            # Map each JOIN alias -> its table's numeric column set (source alias
            # excluded: aggregating source columns is correct).
            _NUMERIC_TYPES = ("INT", "BIGINT", "SMALLINT", "TINYINT", "FLOAT",
                              "DOUBLE", "DECIMAL", "NUMERIC", "REAL", "LONG")
            alias_table: dict[str, str] = {}

            def _walk_aliases(jlist):
                for j in jlist or []:
                    a = (j.get("name") or "").lower()
                    if a and j.get("source"):
                        alias_table[a] = j["source"]
                    _walk_aliases(j.get("joins"))

            _walk_aliases(joins)
            numeric_by_alias: dict[str, set] = {}
            for alias, tbl in alias_table.items():
                short = tbl.split(".")[-1]
                cols = execute_sql(
                    f"SELECT column_name, data_type FROM {fq('column_knowledge_base')} "
                    f"WHERE table_name = '{_esc_sql(tbl)}' OR table_name LIKE '%{_esc_sql(short)}'",
                    timeout=30,
                )
                nums = {
                    (c.get("column_name") or "").lower()
                    for c in (cols or [])
                    if any((c.get("data_type") or "").upper().startswith(t) for t in _NUMERIC_TYPES)
                }
                if nums:
                    numeric_by_alias[alias] = nums

            # FK evidence: does a confirmed fact->dim relationship exist for a join
            # table? If so the aggregation is definitely fan-out (high); else medium.
            fk_dim_tables = set()
            for fr in (fk_rows or []):
                for key in ("dst_table", "src_table"):
                    t = (fr.get(key) or "")
                    if t:
                        fk_dim_tables.add(t.split(".")[-1].lower())

            _ADDITIVE_AGG = re.compile(r"\b(SUM|AVG)\s*\(", re.IGNORECASE)
            for idx, m in enumerate(measures):
                expr = m.get("expr", "")
                if m.get("window") or not _ADDITIVE_AGG.search(expr or ""):
                    continue
                for am in _ALIAS_DOT_RE.finditer(expr or ""):
                    alias = am.group(1).lower()
                    col = am.group(0).split(".", 1)[1].lower()
                    if alias in numeric_by_alias and col in numeric_by_alias[alias]:
                        jtbl = alias_table.get(alias, alias).split(".")[-1]
                        sev = "high" if jtbl.lower() in fk_dim_tables else "medium"
                        issues.append({
                            "field": f"measures[{idx}].expr",
                            "severity": sev,
                            "action": "split_dim_measure",
                            "message": (f"Measure '{m.get('name', '')}' aggregates numeric column "
                                        f"{alias}.{col} from joined dimension table '{jtbl}'; a "
                                        f"fact->dimension join fans out and inflates this aggregate."),
                            "suggestion": ("Move this measure to a metric view sourced from the "
                                           "dimension table, or aggregate the fact-side column instead."),
                        })
                        break  # one issue per measure is enough
        except Exception as exc:
            logger.info("Dimension-aggregation fan-out check skipped: %s", exc)

    # Coverage (0-2, only when source column count is known): reward views that
    # exploit most of their source+join columns, and surface actionable refinement
    # issues (with an `action` the UI turns into a button) for thin views.
    max_score = 10
    if available_cols and available_cols > 0:
        cov = _coverage_factor(len(dims), len(measures), available_cols)
        max_score = 12
        cov_pts = {"comprehensive": 2, "adequate": 1, "partial": 1, "thin": 0}.get(cov["level"], 0)
        dimensions_map["coverage"] = {"score": cov_pts, "max": 2, "detail": cov["detail"]}
        score_total += cov_pts
        if cov["thin_measures"]:
            issues.append({
                "field": "measures", "severity": "medium", "action": "add_measures",
                "message": (f"Only {len(measures)} measure(s) for {available_cols} source+join "
                            f"columns -- likely under-measured for this grain."),
                "suggestion": "Add measures covering more numeric/aggregatable columns.",
            })
        if cov["thin_dims"]:
            issues.append({
                "field": "dimensions", "severity": "medium", "action": "add_dimensions",
                "message": (f"Only {len(dims)} dimension(s) for {available_cols} source+join "
                            f"columns -- most columns are not exposed for slicing."),
                "suggestion": "Add dimensions so analysts can group/filter by more attributes.",
            })
        if not (filt and filt.strip()):
            issues.append({
                "field": "filter", "severity": "low", "action": "check_filters",
                "message": "No filter defined -- verify whether the grain needs a scope filter.",
                "suggestion": "Review candidate filter columns from the source data.",
            })

    return {"score": score_total, "max": max_score, "dimensions": dimensions_map, "issues": issues}


@app.post("/api/semantic-layer/definitions/{definition_id}/health-check")
def mv_health_check(definition_id: str):
    """Compute health score for a single metric view definition."""
    _ensure_semantic_layer_tables()
    row = _fetch_definition(definition_id)
    defn = json.loads(row["json_definition"]) if isinstance(row["json_definition"], str) else row["json_definition"]
    return _compute_mv_health(defn, available_cols=_mv_available_cols(defn))


@app.post("/api/semantic-layer/definitions/{definition_id}/analyze")
def mv_analyze(definition_id: str, profile_id: str | None = None):
    """LLM-based diagnostic analysis for a metric view definition (does not modify it).

    Optional `profile_id` scopes the KPI-coverage check (which surfaces KPIs bound
    to this view's source table that no measure implements).
    """
    _ensure_semantic_layer_tables()
    row = _fetch_definition(definition_id)
    defn = json.loads(row["json_definition"]) if isinstance(row["json_definition"], str) else row["json_definition"]
    source = defn.get("source", "")

    # Fetch FK evidence up front so the health check can confirm fact->dim joins
    # (upgrades the joined-dimension-aggregation fan-out issue to high severity).
    fk_rows: list = []
    try:
        fk_rows = execute_sql(
            f"SELECT * FROM {fq('fk_predictions')} "
            f"WHERE (src_table = '{source}' OR dst_table = '{source}') AND final_confidence >= 0.5"
        ) or []
    except Exception as e:
        logger.debug("MV analyze FK lookup skipped: %s", e)

    health = _compute_mv_health(defn, available_cols=_mv_available_cols(defn), fk_rows=fk_rows)

    # --- FK-based dim-source detection ---
    dim_source_issues: list[dict] = []
    try:
        from dbxmetagen.semantic_layer import check_dim_source_pattern
        warning = check_dim_source_pattern(defn, fk_rows)
        if warning:
            dim_source_issues.append({
                "field": "source", "severity": "high",
                "message": warning["message"],
                "suggestion": f"Consider swapping source and join: use {warning['suspected_fact']} as source and join to {warning['suspected_dim']}",
            })
    except Exception as e:
        logger.debug("MV analyze FK lookup skipped: %s", e)

    # --- Optional profiling context for LLM ---
    profiling_context = ""
    try:
        join_tables = []
        for j in defn.get("joins", []):
            if j.get("source"):
                join_tables.append(j["source"])
        all_tables = [source] + join_tables if source else join_tables
        if all_tables:
            table_list = ", ".join(f"'{t}'" for t in all_tables)
            prof_rows = execute_sql(
                f"SELECT table_name, column_name, distinct_count, null_count, row_count "
                f"FROM {fq('profiling_results')} WHERE table_name IN ({table_list})"
            )
            if prof_rows:
                lines = []
                for r in prof_rows[:30]:
                    dc = r.get("distinct_count", "?")
                    lines.append(f"  {r['table_name'].split('.')[-1]}.{r['column_name']}: {dc} distinct")
                profiling_context = "\n\nCARDINALITY CONTEXT (from profiling):\n" + "\n".join(lines)
    except Exception as e:
        logger.debug("MV analyze profiling lookup skipped: %s", e)

    # --- Validation context from stored results ---
    val_errors = row.get("validation_errors", "") or ""
    if val_errors:
        validation_block = f"VALIDATION FAILURES (from generation):\n{val_errors}"
    else:
        validation_block = "All expressions passed SQL validation at generation time (no syntax errors detected)."

    prompt = f"""Analyze this metric view definition for correctness issues.

DEFINITION:
{json.dumps(defn, indent=2)}

Health score: {health['score']}/{health['max']}
Known issues: {json.dumps(health['issues'])}

{validation_block}
{profiling_context}

SEVERITY DEFINITIONS (follow exactly):
- high: Will cause a SQL RUNTIME ERROR or produces PROVABLY WRONG numeric results (e.g., computation wrapped in quotes becomes a string literal, self-dividing measure always = 1.0, missing aggregate function on a measure)
- medium: Likely produces incorrect results for data that EXISTS (confirmed by profiling context above showing non-unique join keys, or known column values contradicting the logic)
- low: Future-proofing suggestion, cosmetic issue, documentation improvement, or hypothetical data concern

FALSE POSITIVE RULES (do NOT flag these):
- If all expressions passed validation, do NOT flag syntax or quoting issues as high. Only flag logical/semantic problems.
- Nested dot-path join references (e.g., "pat_enc.dim_department.col") are VALID Databricks metric view syntax. Do NOT flag them.
- DATE_FORMAT(col, 'pattern') producing string dimensions is standard practice. Do NOT flag it.
- Incomplete filter value lists (e.g., "you only check HH but not LL") are LOW unless profiling context CONFIRMS excluded values exist with non-zero distinct_count.
- Fan-out risk on dimension joins is LOW unless profiling shows the join key has fewer distinct values than rows in that table (non-unique key).
- COUNT(DISTINCT ...) is a valid fan-out protection pattern. Do NOT flag it as unnecessary.

CHECK FOR THESE REAL ISSUES:
- Computations wrapped in quotes: THEN '(FUNC(...))' makes the expression a string literal (high)
- Self-dividing measures: SUM(x)/NULLIF(SUM(x),0) always = 1.0 (high)
- Missing aggregate on a measure expr (high)
- Joins that source from a dimension and join to a fact table, inflating all aggregates (high)
- COUNT(col) without DISTINCT after a one-to-many join when it should deduplicate (medium)

For each issue found, provide:
- field: the specific JSON path (e.g. "measures[4].expr")
- severity: high, medium, or low
- message: what's wrong
- suggestion: how to fix it
- fix_value: (optional) the exact replacement value for the field

Output JSON in ```json``` fences: {{"issues": [...]}}"""

    try:
        rows = execute_sql(
            f"SELECT AI_QUERY('{_DEFAULT_MODEL}', :prompt) as response",
            timeout=180,
            parameters=[StatementParameterListItem(name="prompt", value=prompt)],
        )
        response = rows[0]["response"] if rows else ""
        m = re.search(r"```json\s*(.*?)```", response, re.DOTALL)
        llm_issues = []
        if m:
            parsed = json.loads(m.group(1))
            llm_issues = parsed.get("issues", [])
    except Exception as e:
        logger.warning("MV analyze LLM failed: %s", e)
        llm_issues = []

    # KPI coverage: surface KPIs bound to this source that no measure implements.
    # action=add_measures maps to the (always-available) Add measures refine button.
    kpi_issues: list[dict] = []
    try:
        kpi_cov = _compute_kpi_coverage([defn], _mv_defn_tables(defn), profile_id or row.get("project_id"))
        for kpi in (kpi_cov.get("missing") or []):
            kpi_issues.append({
                "field": "measures", "severity": "medium", "action": "add_measures",
                "message": f"KPI '{kpi}' targets this view's tables but no measure implements it.",
                "suggestion": "Use 'Add measures' to implement it.",
            })
    except Exception as e:
        logger.debug("MV analyze KPI coverage skipped: %s", e)

    # Merge: deterministic + dim-source + KPI + LLM issues (dedup by field+message)
    seen = {(i["field"], i["message"]) for i in health["issues"]}
    combined = list(health["issues"])
    for extra in (dim_source_issues, kpi_issues, llm_issues):
        for li in extra:
            key = (li.get("field", ""), li.get("message", ""))
            if key not in seen:
                combined.append(li)
                seen.add(key)

    return {"health": health, "issues": combined}


# ---------------------------------------------------------------------------
# Metric-view test-query runner (item 23)
# ---------------------------------------------------------------------------

# Catalog types that are federated / foreign — live drill queries against these
# push down to the remote source (Redshift, Snowflake, etc.), so we cap them.
_FEDERATED_CATALOG_TYPES = {"FOREIGN", "FOREIGN_CATALOG", "EXTERNAL"}


def _is_federated_catalog(catalog: str) -> bool:
    """Best-effort check: is this catalog a federated/foreign catalog?

    Returns True on a positive detection only. Any lookup error returns False so
    we do not block Delta-native views on a transient metadata failure — the
    per-query timeout + row LIMIT are the backstop there.
    """
    if not catalog:
        return False
    if os.environ.get("FEDERATION_MODE", "false").lower() == "true":
        return True
    try:
        cat_esc = catalog.replace("'", "''")
        rows = execute_sql(
            f"SELECT catalog_type FROM system.information_schema.catalogs "
            f"WHERE catalog_name = '{cat_esc}'",
            timeout=15,
        )
        if rows:
            ctype = (rows[0].get("catalog_type") or "").upper()
            return ctype in _FEDERATED_CATALOG_TYPES
    except Exception as e:
        logger.debug("Federation catalog check skipped for %s: %s", catalog, e)
    return False


def _build_mv_test_queries(defn: dict, fq_mv: str, max_dims: int = 5) -> list[dict]:
    """Auto-generate MEASURE() drill queries from a metric-view definition.

    Returns a list of {label, kind, sql} dicts:
      1. all measures, ungrouped (grand totals)
      2. all measures GROUP BY each dimension (capped at max_dims)
      3. all measures GROUP BY the top 2-3 dimensions combined
      4. the ungrouped query WHERE the definition's own filter (if present)
    """
    measures = [m.get("name") for m in defn.get("measures", []) if m.get("name")]
    dims = [d.get("name") for d in defn.get("dimensions", []) if d.get("name")]
    queries: list[dict] = []
    if not measures:
        return queries

    measure_clause = ", ".join(f"MEASURE(`{m}`) AS `{m}`" for m in measures)

    # 1. Grand totals (all measures, no grouping)
    queries.append({
        "label": "Grand totals (all measures, ungrouped)",
        "kind": "ungrouped",
        "sql": f"SELECT {measure_clause} FROM {fq_mv} LIMIT 10",
    })

    # 2. One query per dimension (capped)
    for dname in dims[:max_dims]:
        queries.append({
            "label": f"By {dname}",
            "kind": "single_dim",
            "dimension": dname,
            "sql": f"SELECT `{dname}`, {measure_clause} FROM {fq_mv} "
                   f"GROUP BY ALL ORDER BY `{dname}` LIMIT 10",
        })

    # 3. Combined GROUP BY top 2-3 dimensions
    if len(dims) >= 2:
        combo = dims[:3]
        combo_clause = ", ".join(f"`{d}`" for d in combo)
        queries.append({
            "label": f"Combined by {', '.join(combo)}",
            "kind": "combined_dims",
            "sql": f"SELECT {combo_clause}, {measure_clause} FROM {fq_mv} "
                   f"GROUP BY ALL LIMIT 10",
        })

    # 4. Filtered totals (uses the definition's own filter expression, if any)
    filt = (defn.get("filter") or "").strip()
    if filt:
        queries.append({
            "label": "Filtered totals (definition filter applied)",
            "kind": "filtered",
            "sql": f"SELECT {measure_clause} FROM {fq_mv} WHERE {filt} LIMIT 10",
        })

    return queries


def _health_from_test_result(kind: str, dimension: str | None, rows: list) -> dict:
    """Derive a lightweight health verdict from a single test-query result set."""
    row_count = len(rows)
    notes: list[str] = []
    status = "ok"

    if row_count == 0:
        return {"status": "warn", "notes": ["Returned 0 rows — the view may be empty or the filter excludes everything."]}

    # All-null measure values across the sample → likely a broken expression / no matching data
    all_null = True
    for r in rows:
        for k, v in r.items():
            if dimension and k == dimension:
                continue
            if v is not None:
                all_null = False
                break
        if not all_null:
            break
    if all_null:
        status = "warn"
        notes.append("All measure values are NULL in the sample — check the measure expressions or source data.")

    # Fan-out signal: for a single-dimension drill, dimension values should be unique per group
    if kind == "single_dim" and dimension:
        dim_vals = [r.get(dimension) for r in rows]
        if len(dim_vals) != len(set(map(str, dim_vals))):
            status = "warn"
            notes.append(f"Dimension '{dimension}' has duplicate rows after GROUP BY — possible join fan-out.")

    if not notes:
        notes.append(f"Returned {row_count} row(s); measures resolved.")
    return {"status": status, "notes": notes}


# --- Test-query runner: async task pattern + hard bounds ---------------------
# These queries execute LIVE aggregations against a deployed view. Run them off
# the request thread (background task + poll) so a slow/large view can't hit the
# Databricks Apps ingress timeout, and HARD-CAP the query count so nothing --
# federated or not -- can ever fan out into a large number of aggregations
# unexpectedly (a single GROUP BY ALL over a huge or federated table is costly).
_MV_TEST_MAX_QUERIES = 8        # absolute ceiling on drills per run
_MV_TEST_FEDERATED_MAX = 2      # federated default: grand-total + 1 single-dim
_MV_TEST_QUERY_TIMEOUT = 45     # per-query SQL timeout (s)
_MV_TEST_WALL_TIMEOUT = 180     # task-level wall-clock backstop (s)
_MV_TEST_WORKERS = 4            # parallel drills (bounded)

_mv_test_tasks: TTLCache = TTLCache(maxsize=64, ttl=1800)   # 30-min cleanup
_mv_test_result_cache: TTLCache = TTLCache(maxsize=32, ttl=120)  # dedupe re-clicks
_mv_test_lock = threading.Lock()


def _select_mv_test_queries(queries: list, federated: bool, allow_federated_full: bool) -> tuple[list, Optional[str]]:
    """Apply the hard bound + federation policy to the generated drills.

    Non-federated: full set, capped at _MV_TEST_MAX_QUERIES.
    Federated (default): capped at _MV_TEST_FEDERATED_MAX (grand-total + 1 dim).
    Federated + allow_federated_full: full bounded set (explicit, warned opt-in).
    Returns (selected_queries, note).
    """
    queries = queries[:_MV_TEST_MAX_QUERIES]
    if not federated:
        return queries, None
    if allow_federated_full:
        return queries, (
            "Federated source — running the full set. Each aggregation may pull the "
            "remote table if it does not push down."
        )
    # Default federated policy: grand-total + at most one single-dim drill.
    capped = [q for q in queries if q["kind"] == "ungrouped"]
    first_dim = next((q for q in queries if q["kind"] == "single_dim"), None)
    if first_dim:
        capped.append(first_dim)
    capped = capped[:_MV_TEST_FEDERATED_MAX]
    note = (
        "Source is a federated catalog — aggregations may not push down. "
        f"Limited to {len(capped)} drill(s) to avoid heavy load on the remote source. "
        "Use \"Run full set anyway\" to run all drills."
    )
    return capped, note


def _run_mv_test_queries_bg(task_id: str, queries: list):
    """Background worker: run drills in a bounded pool, stream results into the task dict."""
    task = _mv_test_tasks.get(task_id)
    if task is None:
        return
    results: list[dict] = [None] * len(queries)
    deadline = time.time() + _MV_TEST_WALL_TIMEOUT

    def _one(q: dict) -> dict:
        entry = {"label": q["label"], "kind": q["kind"], "sql": q["sql"]}
        try:
            qrows = execute_sql(q["sql"], timeout=_MV_TEST_QUERY_TIMEOUT)
            entry["error"] = None
            entry["row_count"] = len(qrows)
            entry["sample_result"] = qrows[:10]
            entry["health"] = _health_from_test_result(q["kind"], q.get("dimension"), qrows)
        except Exception as e:
            entry["error"] = str(e)
            entry["row_count"] = 0
            entry["sample_result"] = []
            entry["health"] = {"status": "fail", "notes": ["Query failed — see error."]}
        return entry

    def _timed_out_entry(q: dict) -> dict:
        return {
            "label": q["label"], "kind": q["kind"], "sql": q["sql"],
            "error": "Query did not complete within the time budget.", "row_count": 0,
            "sample_result": [], "health": {"status": "fail", "notes": ["Query did not complete."]},
        }

    pool = _xc.ContextThreadPoolExecutor(max_workers=min(_MV_TEST_WORKERS, max(1, len(queries))))
    try:
        futures = {pool.submit(_one, q): i for i, q in enumerate(queries)}
        try:
            # Bound the ENTIRE wait on the wall-clock deadline. as_completed raises
            # TimeoutError once the budget elapses, even if a drill's own SQL
            # timeout is being ignored (e.g. a slow federated pull).
            for f in as_completed(futures, timeout=max(1, deadline - time.time())):
                idx = futures[f]
                try:
                    results[idx] = f.result()
                except Exception as e:
                    results[idx] = {**_timed_out_entry(queries[idx]), "error": f"Query failed: {e}"}
                task["done"] = sum(1 for r in results if r is not None)
        except TimeoutError:
            # Deadline hit: fill any unfinished drills as timed-out and stop waiting.
            for i, r in enumerate(results):
                if r is None:
                    results[i] = _timed_out_entry(queries[i])
            task["done"] = len(results)
            logger.warning(
                "MV test-query task %s hit the %ds wall-clock; %d drill(s) marked timed-out",
                task_id, _MV_TEST_WALL_TIMEOUT, sum(1 for q in queries) - sum(1 for r in results if r and not r.get("error")),
            )
    except Exception as e:
        logger.warning("MV test-query worker error for task %s: %s", task_id, e)
    finally:
        # Do NOT block on runaway query threads -- return promptly, let them drain.
        pool.shutdown(wait=False, cancel_futures=True)

    final = [r for r in results if r is not None]
    passed = sum(1 for r in final if not r["error"])
    failed = sum(1 for r in final if r["error"])
    warn = sum(1 for r in final if not r["error"] and r["health"]["status"] == "warn")
    overall = "fail" if failed else ("warn" if warn else "ok")
    task.update({
        "status": "done",
        "done": len(final),
        "results": final,
        "overall": overall,
        "summary": {"total": len(final), "passed": passed, "failed": failed, "warned": warn},
    })
    # Cache the finished payload so re-clicks within the TTL don't re-hit the warehouse.
    ck = task.get("cache_key")
    if ck:
        with _mv_test_lock:
            _mv_test_result_cache[ck] = _mv_test_task_payload(task)


def _mv_test_task_payload(task: dict) -> dict:
    """Shape a task dict into the API response payload."""
    return {
        "definition_id": task.get("definition_id"),
        "metric_view": task.get("metric_view"),
        "federated": task.get("federated"),
        "federation_note": task.get("federation_note"),
        "allow_federated_full": task.get("allow_federated_full"),
        "status": task.get("status"),
        "total": task.get("total"),
        "done": task.get("done", 0),
        "overall": task.get("overall"),
        "summary": task.get("summary"),
        "results": task.get("results", []),
    }


class MvTestQueryRequest(BaseModel):
    allow_federated_full: bool = False


@app.post("/api/semantic-layer/definitions/{definition_id}/test-queries")
def run_mv_test_queries(definition_id: str, req: MvTestQueryRequest | None = None):
    """Start an async run of auto-generated MEASURE() drills against a metric view.

    Returns a task_id immediately; poll the GET endpoint for progress + results.
    The drills execute LIVE against the deployed view, so the work runs off the
    request thread and the query count is hard-bounded. Federated sources are
    capped to a couple of drills by default (a few full-table pulls are fine, a
    large number is not); the full set on a federated source is an explicit,
    warned opt-in via allow_federated_full.
    """
    _ensure_semantic_layer_tables()
    row = _fetch_definition(definition_id)
    defn = json.loads(row["json_definition"]) if isinstance(row["json_definition"], str) else row["json_definition"]
    mv_name = defn.get("name") or row.get("metric_view_name", "")
    if not mv_name:
        raise HTTPException(400, detail="Definition has no metric view name")
    if row.get("status") != "applied":
        raise HTTPException(400, detail="Only applied metric views can be test-queried. Deploy it first.")
    if not defn.get("measures"):
        raise HTTPException(400, detail="Definition has no measures to test.")

    allow_federated_full = bool(req.allow_federated_full) if req else False
    mv_cat = row.get("deployed_catalog") or out_catalog()
    mv_sch = row.get("deployed_schema") or out_schema()
    fq_mv = f"`{mv_cat}`.`{mv_sch}`.`{mv_name}`"

    federated = _is_federated_catalog(mv_cat)
    all_queries = _build_mv_test_queries(defn, fq_mv)
    queries, federation_note = _select_mv_test_queries(all_queries, federated, allow_federated_full)

    # Short-TTL result cache keyed on view + definition content + policy, so
    # re-clicking doesn't re-run the warehouse. Skip cache for the full-federated
    # opt-in (an explicit "run it now" action).
    import hashlib
    cache_key = (
        f"{current_output()}:{definition_id}:"
        f"{hashlib.md5(json.dumps(defn, sort_keys=True).encode()).hexdigest()[:12]}"
        f":{federated}:{allow_federated_full}"
    )
    if not allow_federated_full:
        with _mv_test_lock:
            cached = _mv_test_result_cache.get(cache_key)
        if cached:
            return {**cached, "cached": True}

    if not queries:
        # Nothing to run (e.g. no measures survived) -- return an immediate empty result.
        return {
            "definition_id": definition_id, "metric_view": fq_mv, "federated": federated,
            "federation_note": federation_note, "allow_federated_full": allow_federated_full,
            "status": "done", "total": 0, "done": 0, "overall": "ok",
            "summary": {"total": 0, "passed": 0, "failed": 0, "warned": 0}, "results": [],
        }

    task_id = str(_uuid.uuid4())[:12]
    _mv_test_tasks[task_id] = {
        "status": "running", "definition_id": definition_id, "metric_view": fq_mv,
        "federated": federated, "federation_note": federation_note,
        "allow_federated_full": allow_federated_full, "total": len(queries), "done": 0,
        "results": [], "overall": None, "summary": None, "cache_key": cache_key,
    }
    _spawn_with_obo(_run_mv_test_queries_bg, args=(task_id, queries))
    return {
        "task_id": task_id, "definition_id": definition_id, "metric_view": fq_mv,
        "federated": federated, "federation_note": federation_note,
        "allow_federated_full": allow_federated_full, "status": "running",
        "total": len(queries), "done": 0,
    }


@app.get("/api/semantic-layer/definitions/{definition_id}/test-queries/{task_id}")
def poll_mv_test_queries(definition_id: str, task_id: str):
    """Poll a running (or finished) metric-view test-query task."""
    task = _mv_test_tasks.get(task_id)
    if not task:
        raise HTTPException(404, detail="Test-query task not found (it may have expired). Re-run.")
    return _mv_test_task_payload(task)


class UpdateFieldRequest(BaseModel):
    path: str
    value: Any = None


def _set_nested_field(obj: dict, path: str, value):
    """Set a value at a dot/bracket path like 'measures[0].comment'."""
    import re as _re
    tokens = _re.split(r"\.|\[(\d+)\]\.?", path)
    tokens = [t for t in tokens if t is not None and t != ""]
    cur = obj
    for i, tok in enumerate(tokens[:-1]):
        if tok.isdigit():
            cur = cur[int(tok)]
        else:
            cur = cur[tok]
    last = tokens[-1]
    if last.isdigit():
        cur[int(last)] = value
    else:
        cur[last] = value


@app.put("/api/semantic-layer/definitions/{definition_id}/field")
def update_definition_field(definition_id: str, req: UpdateFieldRequest):
    """Patch a single field within a metric view definition."""
    _ensure_semantic_layer_tables()
    row = _fetch_definition(definition_id)
    defn = json.loads(row["json_definition"]) if isinstance(row["json_definition"], str) else row["json_definition"]

    _set_nested_field(defn, req.path, req.value)
    source = defn.get("source", row.get("source_table", ""))
    status, errors = _validate_definition(defn, source)
    new_id = _update_definition_row(definition_id, defn, status, errors)
    return {"definition_id": new_id, "status": status, "errors": errors, "json_definition": defn}


# ---------------------------------------------------------------------------
# Genie Builder endpoints
# ---------------------------------------------------------------------------


def _cluster_tables_into_themes(table_identifiers: list[str], model_endpoint: str) -> list[dict]:
    """Phase 1: Cluster tables into themes using only names + descriptions (lightweight)."""
    from databricks_langchain import ChatDatabricks
    from dbxmetagen.llm_compat import chat_model

    table_list = ", ".join(f"'{t}'" for t in table_identifiers)
    rows = execute_sql(
        f"SELECT table_name, comment FROM {fq('table_knowledge_base')} WHERE table_name IN ({table_list})"
    )
    tbl_map = {r["table_name"]: r.get("comment") or "" for r in rows}
    # Build compact summary: table name + truncated description
    lines = []
    for t in table_identifiers:
        desc = tbl_map.get(t, "")[:80]
        lines.append(f"- {t.split('.')[-1]}: {desc}" if desc else f"- {t.split('.')[-1]}")

    prompt = f"""Group these {len(table_identifiers)} tables into 2-5 thematic clusters based on their names and descriptions. Each theme should represent a coherent business domain or functional area.

Tables:
{chr(10).join(lines)}

Return ONLY a JSON array of objects with keys "theme" (short name) and "tables" (list of short table names exactly as shown above, without dots).
Example: [{{"theme": "Patient Demographics", "tables": ["dim_patient", "dim_address"]}}, ...]"""

    llm = chat_model(cls=ChatDatabricks, endpoint=model_endpoint, temperature=0.3, max_tokens=1024)
    response = llm.invoke(prompt)
    content = response.content.strip()
    if content.startswith("```"):
        content = content.split("\n", 1)[1] if "\n" in content else content[3:]
        content = content.rsplit("```", 1)[0]
    themes = json.loads(content)

    # Map short names back to FQ identifiers
    short_to_fq = {t.split(".")[-1]: t for t in table_identifiers}
    for theme in themes:
        theme["tables"] = [short_to_fq[s] for s in theme.get("tables", []) if s in short_to_fq]
    # Assign any unclaimed tables to the largest theme
    claimed = {t for theme in themes for t in theme["tables"]}
    unclaimed = [t for t in table_identifiers if t not in claimed]
    if unclaimed and themes:
        largest = max(themes, key=lambda th: len(th["tables"]))
        largest["tables"].extend(unclaimed)
    # Cap each theme at 20 tables; split overflow into sub-themes
    result = []
    for theme in themes:
        tbls = theme["tables"]
        for i in range(0, len(tbls), 20):
            chunk = tbls[i:i+20]
            name = theme["theme"] if i == 0 else f"{theme['theme']} (cont.)"
            result.append({"theme": name, "tables": chunk})
    return result or [{"theme": "All Tables", "tables": table_identifiers[:20]}]


def _generate_questions_for_theme(
    tables: list[str], count: int, purpose: str, business_context: str,
    model_endpoint: str, metric_view_names: list[str],
    existing_questions: list[str] = None,
) -> list[str]:
    """Generate questions for a single theme's table set using full context assembly."""
    from dbxmetagen.genie.context import GenieContextAssembler
    from databricks_langchain import ChatDatabricks
    from dbxmetagen.llm_compat import chat_model

    wh = os.environ.get("WAREHOUSE_ID", "")
    ws = _get_effective_client()
    assembler = GenieContextAssembler(ws, wh, out_catalog(), out_schema(), ontology_bundle=_genie_bundle_for(out_catalog(), out_schema()))
    ctx = assembler.assemble(tables, questions=None, metric_view_names=metric_view_names)
    ctx_text = ctx.get("context_text", "")
    if len(ctx_text) > 80000:
        ctx_text = ctx_text[:80000] + "\n\n[... truncated ...]"

    biz_ctx_block = ""
    if business_context and business_context.strip():
        biz_ctx_block = f"\nBUSINESS CONTEXT:\n{business_context.strip()}\n"

    existing_block = _build_existing_questions_block(existing_questions or [])

    if purpose == "metric_views":
        prompt = f"""You are a business intelligence strategist. Generate questions that would drive the creation of reusable KPI metric views.
{biz_ctx_block}
{ctx_text}

Generate exactly {count} questions that a BUSINESS LEADER would ask to track organizational performance. Rules:
- Ground every question in the ENTITY TYPES and RELATIONSHIPS described in the metadata
- Every question MUST be answerable using ONLY the tables and columns described above
- Focus on measurable outcomes: revenue growth, cost efficiency, customer satisfaction, operational throughput
- Frame questions around trends, comparisons, and thresholds
- Prefer questions that decompose into a measure (SUM, AVG, COUNT) and dimensions (time, category, region)
- Do NOT mention column names, table names, or SQL concepts -- use business language only
{existing_block}
Return ONLY a JSON array of strings, no other text."""
    else:
        prompt = f"""You are a data analyst helping business users explore their data through a natural language SQL interface.
{biz_ctx_block}
{ctx_text}

Generate exactly {count} questions that a BUSINESS USER would naturally ask. Rules:
- Ground every question in the ENTITY TYPES and RELATIONSHIPS described in the metadata
- Every question MUST be answerable using ONLY the tables and columns described above
- Questions should be outcome-oriented and insight-driven
- Do NOT reference column names, table names, or technical schema details
- Focus on trends, comparisons, rankings, anomalies, and KPIs
- Vary the question types: aggregations, time-series trends, top-N, filters, comparisons
{existing_block}
Return ONLY a JSON array of strings, no other text."""

    llm = chat_model(cls=ChatDatabricks, endpoint=model_endpoint, temperature=0.7, max_tokens=2048)
    response = llm.invoke(prompt)
    content = response.content.strip()
    if content.startswith("```"):
        content = content.split("\n", 1)[1] if "\n" in content else content[3:]
        content = content.rsplit("```", 1)[0]
    return json.loads(content)


@app.post("/api/genie/generate-questions")
def genie_generate_questions(req: SuggestQuestionsRequest):
    """Generate business-user-friendly questions, using chunked theme-based generation for large table sets."""
    if len(req.table_identifiers) > 100:
        raise HTTPException(400, detail="Maximum 100 tables supported. Select fewer tables.")

    wh = os.environ.get("WAREHOUSE_ID", "")
    if not wh:
        raise HTTPException(500, detail="WAREHOUSE_ID not configured")

    # Small table sets: use direct single-call path (no regression)
    if len(req.table_identifiers) <= 20:
        return _generate_questions_single(req)

    # Large table sets: two-phase chunked generation with SSE progress
    def event_generator():
        def sse(event: str, data: dict) -> str:
            return f"data: {json.dumps({'event': event, **data})}\n\n"

        try:
            yield sse("status", {"message": f"Clustering {len(req.table_identifiers)} tables into themes..."})
            themes = _cluster_tables_into_themes(req.table_identifiers, req.model_endpoint)
            theme_names = [t["theme"] for t in themes]
            yield sse("themes", {"themes": [{"name": t["theme"], "table_count": len(t["tables"])} for t in themes]})

            # Distribute questions: at least 2 per theme
            n_themes = len(themes)
            per_theme = max(2, req.count // n_themes)
            # Adjust last theme to hit total
            quotas = [per_theme] * n_themes
            total_alloc = sum(quotas)
            if total_alloc < req.count:
                quotas[0] += req.count - total_alloc

            yield sse("status", {"message": f"Generating questions for {n_themes} themes: {', '.join(theme_names)}..."})

            all_questions = []
            accumulated_exclusions = list(req.existing_questions)
            for i, theme in enumerate(themes):
                try:
                    qs = _generate_questions_for_theme(
                        theme["tables"], quotas[i], req.purpose,
                        req.business_context or "", req.model_endpoint, req.metric_view_names,
                        existing_questions=accumulated_exclusions,
                    )
                    for q in qs:
                        all_questions.append({"question": q, "theme": theme["theme"]})
                        accumulated_exclusions.append(q)
                except Exception as e:
                    logger.warning("Theme '%s' question generation failed: %s", theme["theme"], e)

            yield sse("done", {
                "questions": [q["question"] for q in all_questions[:req.count]],
                "themes": [{"name": t["theme"], "table_count": len(t["tables"])} for t in themes],
                "themed_questions": all_questions[:req.count],
            })
        except Exception as e:
            logger.error("Chunked question generation failed: %s", e, exc_info=True)
            yield sse("error", {"message": str(e)})

    return StreamingResponse(event_generator(), media_type="text/event-stream")


def _build_existing_questions_block(existing: list[str]) -> str:
    """Build prompt block instructing the LLM to avoid repeating existing questions."""
    if not existing:
        return ""
    eq_list = "\n".join(f"  - {q}" for q in existing[:20])
    return f"""
EXISTING QUESTIONS (do NOT repeat, rephrase, or generate close variants of these -- fill GAPS in the semantic space instead):
{eq_list}
"""


def _generate_questions_single(req: SuggestQuestionsRequest):
    """Original single-call path for <= 20 tables."""
    from dbxmetagen.genie.context import GenieContextAssembler
    from databricks_langchain import ChatDatabricks
    from dbxmetagen.llm_compat import chat_model

    wh = os.environ.get("WAREHOUSE_ID", "")
    ws = _get_effective_client()
    assembler = GenieContextAssembler(ws, wh, out_catalog(), out_schema(), ontology_bundle=_genie_bundle_for(out_catalog(), out_schema()))
    ctx = assembler.assemble(
        req.table_identifiers, questions=None, metric_view_names=req.metric_view_names,
    )
    ctx_text = ctx.get('context_text', '')
    if len(ctx_text) > 100000:
        ctx_text = ctx_text[:100000] + "\n\n[... additional table metadata truncated for brevity ...]"

    biz_ctx_block = ""
    if req.business_context and req.business_context.strip():
        biz_ctx_block = f"\nBUSINESS CONTEXT (provided by the user -- this defines the semantic frame for all analysis):\n{req.business_context.strip()}\n"

    existing_block = _build_existing_questions_block(req.existing_questions)

    mv_only = bool(req.metric_view_names) and not req.table_identifiers

    # Shared analytical-depth guidance injected into every question-gen prompt so
    # suggestions span varied, sophisticated patterns instead of only simple
    # aggregations/trends. Kept business-language only (no SQL/column references).
    depth_block = """- Deliberately VARY the analytical pattern across the set -- do not return N variations of the same shape. Cover a spread of:
  * Trends over time (momentum, quarter-over-quarter / year-over-year change, seasonality)
  * Comparisons across segments (region vs region, product vs product, cohort vs cohort)
  * Rankings / top-N ("top 10 X by Y", "which segment leads / lags")
  * Ratios & rates (conversion rate, retention rate, margin %, per-capita, X as a share of Y)
  * Segmentation / cohort analysis (by lifecycle stage, tenure band, geography, category)
  * Anomaly / driver questions ("what drove the recent change in X?", "what's unusual about Y?")
  * Drill-down / decomposition ("break the change in X down by dimension Z")
- When the metadata describes RELATIONSHIPS between entities, include cross-entity questions (e.g. per-entity efficiency, one entity's outcomes segmented by a related entity)
- Range across complexity: a few simple ("total X last quarter?"), several mid ("X by segment over time?"), and a couple of deeper analytical questions"""

    if req.purpose == "metric_views":
        prompt = f"""You are a business intelligence strategist. Your task is to generate questions that would drive the creation of reusable KPI metric views.
{biz_ctx_block}
Below is metadata about available tables and their business context.

{ctx_text}

Generate exactly {req.count} questions that a BUSINESS LEADER would ask to track organizational performance. Rules:
- Ground every question in the ENTITY TYPES and RELATIONSHIPS described in the metadata (e.g., if the data contains Encounters, Patients, Providers -- ask about patient visit patterns, provider utilization, encounter outcomes)
- Every question MUST be answerable using ONLY the tables and columns described above -- do not invent data that isn't present
- Use the domain and subdomain classifications to frame questions in the right business context
- Think about what a CEO, CFO, VP, or department head would ask in a weekly review meeting
- Focus on measurable outcomes: revenue growth, cost efficiency, customer satisfaction, operational throughput, quality metrics
- Prefer questions that naturally decompose into a measure (SUM, AVG, COUNT) and dimensions (time, category, region)
{depth_block}
- Do NOT mention column names, table names, or SQL concepts -- use business language only
- A business user who USES the data but doesn't know the data model should understand every question
{existing_block}
Return ONLY a JSON array of strings, no other text."""
    elif mv_only:
        prompt = f"""You are a data analyst helping business users explore pre-defined metric views through a natural language SQL interface (Databricks Genie).
{biz_ctx_block}
Below are the metric views available in this space. Each metric view defines specific MEASURES (pre-aggregated KPIs) and DIMENSIONS (ways to slice the data).

{ctx_text}

Generate exactly {req.count} questions that a BUSINESS USER would naturally ask about these specific metrics. Rules:
- ONLY use the measures and dimensions listed in the metric views above -- do not invent concepts not present
- Every question must be answerable by querying one of the metric views above using its measures and dimensions
- Frame questions around the specific KPIs defined (e.g., if a metric view tracks "Total Adverse Events" with dimensions like "System Organ Class", ask about adverse event patterns by organ class)
- Every question must use the ACTUAL measures and dimensions provided
{depth_block}
- Do NOT reference column names, table names, SQL concepts, or MEASURE() syntax -- use business language only
- Do NOT ask about concepts not represented in the metric views (no products, orders, invoices unless those are actual measures/dimensions listed)
{existing_block}
Return ONLY a JSON array of strings, no other text."""
    else:
        prompt = f"""You are a data analyst helping business users explore their data through a natural language SQL interface (Databricks Genie).
{biz_ctx_block}
Below is metadata about the available tables, columns, relationships, and metric views.

{ctx_text}

Generate exactly {req.count} questions that a BUSINESS USER would naturally ask. Rules:
- Ground every question in the ENTITY TYPES and RELATIONSHIPS described in the metadata -- if the data models Patients, Orders, Claims, etc., ask about those specific business concepts
- Every question MUST be answerable using ONLY the tables and columns described above -- do not invent data that isn't present
- Use the domain and subdomain classifications to frame questions in the right business context
- Questions should be outcome-oriented and insight-driven (e.g. "What are the top performing regions by revenue this quarter?")
{depth_block}
- Do NOT reference column names, table names, or technical schema details
- A business user who USES the data but doesn't know the data model should understand every question
{existing_block}
Return ONLY a JSON array of strings, no other text."""

    llm = chat_model(cls=ChatDatabricks, endpoint=req.model_endpoint, temperature=0.7, max_tokens=2048)
    response = llm.invoke(prompt)
    content = response.content.strip()
    if content.startswith("```"):
        content = content.split("\n", 1)[1] if "\n" in content else content[3:]
        content = content.rsplit("```", 1)[0]
    questions = json.loads(content)
    return {"questions": questions[:req.count]}


@app.post("/api/genie/generate")
def genie_generate(req: GenieGenerateRequest):
    """Start the Genie builder agent as a background task."""
    wh = os.environ.get("WAREHOUSE_ID", "")
    if not wh:
        raise HTTPException(500, detail="WAREHOUSE_ID not configured")

    task_id = str(_uuid.uuid4())[:12]
    started_at = time.time()
    _genie_tasks[task_id] = {
        "status": "running",
        "stage": "starting",
        "created": started_at,
        "started_at": started_at,
        "round": 0,
    }

    # Total wall-clock backstop: context assembly ~60s + LLM call ~300s + SQL validation ~60s + recovery ~300s
    _MONITOR_WALL_TIMEOUT = 600

    def _run():
        try:
            from dbxmetagen.genie.context import GenieContextAssembler
            from dbxmetagen.genie.agent import run_genie_agent

            ws = _get_effective_client()
            progress_q: queue.Queue = queue.Queue()

            _genie_tasks[task_id]["stage"] = "gathering_context"
            ctx_t0 = time.time()
            assembler = GenieContextAssembler(ws, wh, out_catalog(), out_schema(), ontology_bundle=_genie_bundle_for(out_catalog(), out_schema()))
            ctx = assembler.assemble(
                req.table_identifiers,
                req.questions or None,
                metric_view_names=req.metric_view_names,
            )
            ctx_elapsed = round(time.time() - ctx_t0, 1)
            ctx_len = len(ctx.get("context_text", ""))
            has_mvs = bool(ctx.get("data_sources", {}).get("metric_views")) or bool(ctx.get("sql_snippets"))
            logger.info(
                "Genie context assembly: %.1fs, %d tables, %d join_specs, %d context_text chars, has_mvs=%s",
                ctx_elapsed, len(req.table_identifiers), len(ctx.get("join_specs", [])), ctx_len, has_mvs,
            )
            if ctx_len < 100 and not has_mvs:
                raise ValueError(
                    "No metadata found for the selected tables/metric views. "
                    "Ensure the knowledge base pipeline has been run (build_knowledge_base) "
                    "and the correct catalog/schema is configured."
                )

            if req.business_context and req.business_context.strip():
                biz_block = (
                    "\n\nBUSINESS CONTEXT (provided by the user -- this defines the semantic frame for all analysis):\n"
                    + req.business_context.strip()
                    + "\n"
                )
                ctx["context_text"] = biz_block + ctx.get("context_text", "")

            if req.kpi_names:
                _ensure_kpi_table()
                kpi_rows = execute_sql(f"SELECT name, description, formula, domain FROM {fq('kpi_definitions')}")
                sel = {n.lower() for n in req.kpi_names}
                matched = [r for r in kpi_rows if r.get("name", "").lower() in sel]
                if matched:
                    kpi_block = "\n\nBUSINESS KPIs (use these to inform measures, expressions, and sample questions):\n"
                    for k in matched:
                        kpi_block += f"- {k['name']}: {k.get('description', '')} | Formula: {k.get('formula', 'N/A')}\n"
                    ctx["context_text"] = ctx.get("context_text", "") + kpi_block

            _genie_tasks[task_id]["stage"] = "agent_running"

            def _monitor_progress():
                while True:
                    # Total wall-clock backstop
                    remaining = _MONITOR_WALL_TIMEOUT - (time.time() - started_at)
                    if remaining <= 0:
                        elapsed = round(time.time() - started_at)
                        _genie_tasks[task_id].update({
                            "status": "error",
                            "error": (
                                f"Generation timed out after {elapsed}s. "
                                "Try selecting fewer tables or simplifying the request."
                            ),
                            "elapsed_seconds": elapsed,
                            "rounds_completed": 0,
                        })
                        return
                    try:
                        event = progress_q.get(timeout=min(remaining, 30))
                    except queue.Empty:
                        continue

                    stage = event.get("stage", "running")

                    if stage == "done":
                        _genie_tasks[task_id].update({
                            "status": "done",
                            "stage": "done",
                            "result": event.get("result"),
                            "warnings": event.get("warnings"),
                            "elapsed_seconds": event.get("elapsed_seconds"),
                            "rounds_completed": event.get("rounds_completed"),
                        })
                        return

                    if stage == "error":
                        _genie_tasks[task_id].update({
                            "status": "error",
                            "error": event.get("message", "Unknown error"),
                            "elapsed_seconds": event.get("elapsed_seconds"),
                            "rounds_completed": event.get("rounds_completed"),
                        })
                        return

                    _genie_tasks[task_id]["stage"] = stage
                    if "round" in event:
                        _genie_tasks[task_id]["round"] = event["round"]

            _spawn_with_obo(_monitor_progress)

            run_genie_agent(
                ws, wh, ctx, progress_q,
                model_endpoint=req.model_endpoint,
                refinement_feedback=req.refinement_feedback,
                prior_result=req.prior_result,
            )
        except Exception as e:
            logger.error("Genie builder error: %s", e, exc_info=True)
            elapsed = round(time.time() - started_at)
            task = _genie_tasks.get(task_id)
            if not task or task.get("status") == "error":
                return  # task already cleaned up or monitor already recorded the error
            rnd = max(task.get("round", 0), task.get("rounds_completed", 0))
            task.update({
                "status": "error",
                "error": str(e),
                "elapsed_seconds": elapsed,
                "rounds_completed": rnd,
            })

    _spawn_with_obo(_run)

    # Clean up old tasks (> 30 min)
    cutoff = time.time() - 1800
    for tid in list(_genie_tasks):
        if _genie_tasks.get(tid, {}).get("created", 0) < cutoff:
            _genie_tasks.pop(tid, None)

    return {"task_id": task_id}


@app.get("/api/genie/tasks/{task_id}")
def genie_task_status(task_id: str):
    """Poll status of a Genie builder task."""
    cutoff = time.time() - 1800
    for tid in list(_genie_tasks):
        if tid != task_id and _genie_tasks.get(tid, {}).get("created", 0) < cutoff:
            _genie_tasks.pop(tid, None)
    task = _genie_tasks.get(task_id)
    if not task:
        raise HTTPException(404, detail="Task not found")
    resp = dict(task)
    if resp.get("status") == "running" and "started_at" in resp:
        resp["elapsed_seconds"] = round(time.time() - resp["started_at"])
    resp.pop("started_at", None)
    return resp


from dbxmetagen.genie.schema import build_serialized_space


def _transform_to_genie_schema(raw: dict) -> dict:
    """Convert agent output into the Databricks Genie API format via Pydantic whitelist."""
    return build_serialized_space(raw)


def _strip_field(obj, field_name):
    """Recursively remove a field from all dicts in the structure."""
    if isinstance(obj, dict):
        obj.pop(field_name, None)
        for v in obj.values():
            _strip_field(v, field_name)
    elif isinstance(obj, list):
        for item in obj:
            _strip_field(item, field_name)


def _validate_serialized_space(ss: dict) -> list[str]:
    """Validate the transformed serialized_space before sending to Genie API."""
    errors = []
    if "data_sources" not in ss:
        errors.append("Missing required 'data_sources' section")
    else:
        ds = ss["data_sources"]
        if not isinstance(ds, dict):
            errors.append("'data_sources' must be a dict")
        elif not ds.get("tables") and not ds.get("metric_views"):
            errors.append("'data_sources' must have at least one table or metric_view")
        valid_ids = set()
        for i, tbl in enumerate(ds.get("tables", [])):
            if not tbl.get("identifier"):
                errors.append(f"data_sources.tables[{i}] missing 'identifier'")
            else:
                valid_ids.add(tbl["identifier"])
        for i, mv in enumerate(ds.get("metric_views", [])):
            if not mv.get("identifier"):
                errors.append(f"data_sources.metric_views[{i}] missing 'identifier'")
            else:
                valid_ids.add(mv["identifier"])
        # Join spec references must be in data_sources
        for i, j in enumerate(ss.get("instructions", {}).get("join_specs", [])):
            left_id = j.get("left", {}).get("identifier") if isinstance(j.get("left"), dict) else None
            right_id = j.get("right", {}).get("identifier") if isinstance(j.get("right"), dict) else None
            if left_id and left_id not in valid_ids:
                errors.append(f"join_specs[{i}].left.identifier '{left_id}' not in data_sources")
            if right_id and right_id not in valid_ids:
                errors.append(f"join_specs[{i}].right.identifier '{right_id}' not in data_sources")
    inst = ss.get("instructions", {})
    if not isinstance(inst, dict):
        errors.append("'instructions' must be a dict")
    return errors


def _collect_valid_identifiers(ss: dict) -> set[str]:
    """Collect all identifiers (full and short names) from data_sources."""
    ds = ss.get("data_sources", {})
    ids: set[str] = set()
    for t in ds.get("tables", []):
        ident = t.get("identifier", "")
        if ident:
            ids.add(ident)
            ids.add(ident.split(".")[-1])
    for m in ds.get("metric_views", []):
        ident = m.get("identifier", "")
        if ident:
            ids.add(ident)
            ids.add(ident.split(".")[-1])
    return ids


def _build_genie_from_clause(ss: dict) -> str | None:
    """Build a FROM clause with JOINs from data_sources + join_specs."""
    ds = ss.get("data_sources", {})
    table_ids = [t["identifier"] for t in ds.get("tables", []) if t.get("identifier")]
    table_ids += [m["identifier"] for m in ds.get("metric_views", []) if m.get("identifier")]
    if not table_ids:
        return None

    def _quote(ident: str) -> str:
        return ".".join(f"`{p}`" for p in ident.split("."))

    base = table_ids[0]
    base_alias = base.split(".")[-1]
    parts = [f"{_quote(base)} AS `{base_alias}`"]

    join_specs = ss.get("instructions", {}).get("join_specs", [])
    joined: set[str] = {base}
    for j in join_specs:
        left_id = j.get("left", {}).get("identifier", "")
        right_id = j.get("right", {}).get("identifier", "")
        join_sql = j.get("sql", [])
        if not left_id or not right_id or not join_sql:
            continue
        if left_id in joined and right_id not in joined:
            alias = right_id.split(".")[-1]
            cond = " AND ".join(join_sql)
            parts.append(f"LEFT JOIN {_quote(right_id)} AS `{alias}` ON {cond}")
            joined.add(right_id)
        elif right_id in joined and left_id not in joined:
            alias = left_id.split(".")[-1]
            cond = " AND ".join(join_sql)
            parts.append(f"LEFT JOIN {_quote(left_id)} AS `{alias}` ON {cond}")
            joined.add(left_id)

    for ident in table_ids:
        if ident not in joined:
            alias = ident.split(".")[-1]
            parts.append(f"LEFT JOIN {_quote(ident)} AS `{alias}` ON 1=1")

    return " ".join(parts)


def _validate_sql_expressions(ss: dict, warehouse_id: str) -> dict:
    """Dry-run example_question_sqls and strip broken ones.

    Snippets (measures/expressions/filters) are only warned about since they
    are SQL fragments that Genie embeds into its own query context.
    """
    inst = ss.get("instructions", {})

    # Collect known MV identifiers so we can skip validation for MV-referencing queries
    mv_ids = set()
    for mv in ss.get("data_sources", {}).get("metric_views", []):
        ident = mv.get("identifier", "")
        if ident:
            mv_ids.add(ident.lower())
            mv_ids.add(ident.split(".")[-1].lower())

    example_sqls = inst.get("example_question_sqls", [])
    valid_examples = []
    for ex in example_sqls:
        sqls = ex.get("sql", [])
        sql = (sqls[0] if sqls else "").strip().rstrip(";")
        if not sql:
            continue
        # Skip validation for queries that reference metric views -- they're
        # structurally correct but may fail if MV isn't accessible to the SPN
        sql_lower = sql.lower()
        refs_mv = any(mv_id in sql_lower for mv_id in mv_ids) if mv_ids else False
        if refs_mv:
            valid_examples.append(ex)
            continue
        try:
            execute_sql(f"{sql} LIMIT 0", warehouse_id=warehouse_id, timeout=15)
            valid_examples.append(ex)
        except Exception as e:
            logger.warning("Stripped invalid example_sql: %s -- %s", sql[:120], str(e)[:200])
    if len(valid_examples) < len(example_sqls):
        logger.info("Example SQL validation: kept %d/%d (skipped MV-referencing: %d)",
                     len(valid_examples), len(example_sqls),
                     sum(1 for _ in mv_ids) if mv_ids else 0)
    inst["example_question_sqls"] = valid_examples

    return ss


def _strip_out_of_scope_sql(ss: dict) -> dict:
    """Remove SQL entries that reference tables not in data_sources."""
    valid_ids = _collect_valid_identifiers(ss)
    if not valid_ids:
        return ss

    from dbxmetagen.genie.schema import _extract_table_refs_from_sql

    def _refs_ok(sql_list: list[str]) -> bool:
        for sql in sql_list:
            refs = _extract_table_refs_from_sql(sql)
            for ref in refs:
                short = ref.split(".")[-1]
                if ref not in valid_ids and short not in valid_ids:
                    return False
        return True

    inst = ss.get("instructions", {})
    examples = inst.get("example_question_sqls", [])
    inst["example_question_sqls"] = [
        ex for ex in examples if _refs_ok(ex.get("sql", []))
    ]

    snippets = inst.get("sql_snippets") or {}
    for category in ("measures", "expressions", "filters"):
        items = snippets.get(category, [])
        snippets[category] = [it for it in items if _refs_ok(it.get("sql", []))]

    # Filter join_specs: check table.column refs in join SQL
    join_specs = inst.get("join_specs", [])
    if join_specs:
        valid_short_lower = {v.split(".")[-1].lower() for v in valid_ids}
        valid_lower = {v.lower() for v in valid_ids} | valid_short_lower
        logger.warning("[join-diag] valid_short_lower: %s", sorted(valid_short_lower)[:20])
        valid_joins = []
        for js in join_specs:
            sql_list = js.get("sql", [])
            join_refs = set()
            for sql in sql_list:
                # Handle both `table`.`col` (backtick-quoted) and table.col (bare)
                join_refs.update(m.lower() for m in re.findall(r'`(\w+)`\.`?\w+`?', sql))
                join_refs.update(m.lower() for m in re.findall(r'\b(\w+)\.\w+', sql))
            if join_refs and all(ref in valid_lower for ref in join_refs):
                valid_joins.append(js)
            elif not join_refs:
                valid_joins.append(js)
            else:
                bad = join_refs - valid_lower
                left_id = js.get("left", {}).get("identifier", "?")
                right_id = js.get("right", {}).get("identifier", "?")
                logger.warning(
                    "[join-diag] STRIPPED join (%s <-> %s): extracted refs %s, bad refs %s, SQL %s",
                    left_id, right_id, join_refs, bad, sql_list,
                )
        inst["join_specs"] = valid_joins

    return ss


def _validate_data_sources_exist(ss: dict, warehouse_id: str) -> list[str]:
    """Run SELECT 1 FROM identifier LIMIT 1 for each data source; return list of errors."""
    errors = []
    ds = ss.get("data_sources", {})
    identifiers = [t.get("identifier") for t in ds.get("tables", []) if t.get("identifier")]
    identifiers += [m.get("identifier") for m in ds.get("metric_views", []) if m.get("identifier")]
    for ident in identifiers:
        quoted = ".".join(f"`{p}`" for p in ident.split("."))
        try:
            execute_sql(f"SELECT 1 FROM {quoted} LIMIT 1", warehouse_id=warehouse_id, timeout=15)
        except HTTPException as e:
            errors.append(f"data_sources identifier '{ident}': {e.detail}")
        except Exception as e:
            errors.append(f"data_sources identifier '{ident}': {e}")
    return errors


def _mv_names_from_serialized_space(ss: dict) -> list[str]:
    """Extract metric-view NAMES from a serialized space's data_sources.metric_views.

    Each entry's ``identifier`` is fully qualified (``catalog.schema.name``); the
    assembler's ``_get_metric_views_by_name`` expects the bare name (trailing segment).
    Used by ``genie_improve`` so a space's existing MVs are re-supplied to the assembler
    instead of being lost to empty auto-discovery.
    """
    ds = (ss or {}).get("data_sources", {}) or {}
    names = []
    for mv in ds.get("metric_views", []) or []:
        name = (mv.get("identifier", "") or "").split(".")[-1]
        if name:
            names.append(name)
    return names


def _genie_content_counts(ss: dict) -> dict:
    """Count the droppable content categories in a serialized Genie space.

    Used to compare what was SENT vs what the Genie API actually persisted (read-back),
    so the UI can report joins / example-SQL / snippets that were silently dropped.
    """
    inst = (ss or {}).get("instructions", {}) or {}
    joins = inst.get("join_specs") or (ss or {}).get("data_sources", {}).get("join_specs", []) or []
    examples = inst.get("example_question_sqls") or inst.get("example_sql") or []
    snip = inst.get("sql_snippets") or {}
    snippets = (
        len(snip.get("measures", []) or [])
        + len(snip.get("filters", []) or [])
        + len(snip.get("expressions", []) or [])
    )
    return {"joins": len(joins), "example_sqls": len(examples), "snippets": snippets}


@app.post("/api/genie/create")
def genie_create(req: GenieCreateRequest):
    """Create or update a Genie space via the Databricks REST API."""
    # Capture prebuilt join identifier-pairs before Pydantic strips _prebuilt
    _raw_joins = (req.serialized_space.get("instructions", {}).get("join_specs")
                  or req.serialized_space.get("join_specs") or [])
    prebuilt_pairs: set[tuple[str, str]] = set()
    for j in _raw_joins:
        if j.get("_prebuilt"):
            l_id = j.get("left", {}).get("identifier", "")
            r_id = j.get("right", {}).get("identifier", "")
            if l_id and r_id:
                prebuilt_pairs.add(tuple(sorted([l_id.lower(), r_id.lower()])))
    transformed = _transform_to_genie_schema(req.serialized_space)

    _pre_strip_joins = transformed.get("instructions", {}).get("join_specs", [])
    logger.warning(
        "[join-diag] after build_serialized_space: %d joins. SQL samples: %s",
        len(_pre_strip_joins),
        [js.get("sql", [])[:1] for js in _pre_strip_joins[:3]],
    )

    validation_errors = _validate_serialized_space(transformed)
    if validation_errors:
        raise HTTPException(
            400, detail=f"Invalid serialized_space: {'; '.join(validation_errors)}"
        )

    ws = _get_effective_client()
    wh = req.warehouse_id or os.environ.get("WAREHOUSE_ID", "")
    if not wh:
        raise HTTPException(500, detail="WAREHOUSE_ID not configured")

    exist_errors = _validate_data_sources_exist(transformed, wh)
    if exist_errors:
        raise HTTPException(400, detail="Data source validation failed: " + "; ".join(exist_errors))

    transformed = _strip_out_of_scope_sql(transformed)

    _post_strip_joins = transformed.get("instructions", {}).get("join_specs", [])
    logger.warning(
        "[join-diag] after _strip_out_of_scope_sql: %d joins (was %d)",
        len(_post_strip_joins), len(_pre_strip_joins),
    )

    transformed = _validate_sql_expressions(transformed, wh)

    _inst = transformed.get("instructions", {})
    _snip = _inst.get("sql_snippets", {}) or {}
    logger.info(
        "Genie deploy payload: %d tables, %d MVs, %d joins, %d measures, %d filters, %d expressions, %d examples",
        len(transformed.get("data_sources", {}).get("tables", [])),
        len(transformed.get("data_sources", {}).get("metric_views", [])),
        len(_inst.get("join_specs", [])),
        len(_snip.get("measures", [])),
        len(_snip.get("filters", [])),
        len(_snip.get("expressions", [])),
        len(_inst.get("example_question_sqls", [])),
    )
    logger.debug("Genie serialized_space (first 2000 chars): %s", json.dumps(transformed)[:2000])

    def _do_genie_request(space_json):
        body = {
            "title": req.title,
            "warehouse_id": wh,
            "serialized_space": json.dumps(space_json),
        }
        if req.description:
            body["description"] = req.description
        if req.space_id:
            ws.api_client.do(
                "PATCH", f"/api/2.0/genie/spaces/{req.space_id}", body=body
            )
            return {"space_id": req.space_id, "title": req.title, "updated": True}
        else:
            resp = ws.api_client.do("POST", "/api/2.0/genie/spaces", body=body)
            return {
                "space_id": resp.get("space_id", resp.get("id")),
                "title": req.title,
                "updated": False,
            }

    deploy_warnings: list[str] = []

    _MAX_GENIE_RETRIES = 10
    last_err: Exception | None = None
    for attempt in range(_MAX_GENIE_RETRIES + 1):
        try:
            result = _do_genie_request(transformed)
            # Persist to tracking table
            try:
                _ensure_genie_tracking_table()
                space_id = result["space_id"]
                ds = transformed.get("data_sources", {})
                table_ids = [t.get("identifier") for t in ds.get("tables", []) if t.get("identifier")]
                table_ids += [m.get("identifier") for m in ds.get("metric_views", []) if m.get("identifier")]
                # Escape backslash BEFORE quote: Databricks SQL string literals
                # interpret backslash escapes, so json.dumps's \n (two chars) would be
                # un-escaped back into a raw newline on insert, producing control
                # characters that break strict JSON parsing on read. Doubling the
                # backslash preserves the literal \n inside the stored JSON.
                config_str = json.dumps(transformed).replace("\\", "\\\\").replace("'", "''")
                title_esc = req.title.replace("\\", "\\\\").replace("'", "''")
                arr_literal = ",".join(f"'{t}'" for t in table_ids)
                if result.get("updated"):
                    old_rows = execute_sql(
                        f"SELECT COALESCE(version, 1) as version, config_json, title FROM {fq('genie_spaces')} "
                        f"WHERE space_id = '{space_id}' AND COALESCE(status, 'active') = 'active' "
                        f"AND deleted_at IS NULL ORDER BY version DESC LIMIT 1",
                        timeout=15,
                    )
                    old_ver = int(old_rows[0]["version"]) if old_rows else 1
                    # Save version snapshot before overwriting
                    try:
                        _ensure_genie_versions_table()
                        old_cfg = (old_rows[0].get("config_json") or "{}").replace("\\", "\\\\").replace("'", "''") if old_rows else "{}"
                        old_title = (old_rows[0].get("title") or "").replace("\\", "\\\\").replace("'", "''") if old_rows else ""
                        execute_sql(
                            f"INSERT INTO {fq('genie_space_versions')} "
                            f"(space_id, version, title, serialized_space_json, updated_at, updated_by) VALUES "
                            f"('{space_id}', {old_ver}, '{old_title}', '{old_cfg}', current_timestamp(), 'system')",
                            timeout=30,
                        )
                    except Exception as ver_err:
                        logger.warning("Failed to save version snapshot: %s", ver_err)
                    execute_sql(
                        f"UPDATE {fq('genie_spaces')} SET status = 'superseded', updated_at = current_timestamp() "
                        f"WHERE space_id = '{space_id}' AND COALESCE(status, 'active') = 'active'",
                        timeout=30,
                    )
                    execute_sql(
                        f"INSERT INTO {fq('genie_spaces')} "
                        f"(space_id, title, tables, config_json, version, status, parent_space_id, created_at, updated_at, deleted_at) VALUES "
                        f"('{space_id}', '{title_esc}', ARRAY({arr_literal}), "
                        f"'{config_str}', {old_ver + 1}, 'active', '{space_id}', current_timestamp(), current_timestamp(), NULL)",
                        timeout=30,
                    )
                else:
                    execute_sql(
                        f"INSERT INTO {fq('genie_spaces')} "
                        f"(space_id, title, tables, config_json, version, status, parent_space_id, created_at, updated_at, deleted_at) VALUES "
                        f"('{space_id}', '{title_esc}', ARRAY({arr_literal}), "
                        f"'{config_str}', 1, 'active', NULL, current_timestamp(), current_timestamp(), NULL)",
                        timeout=30,
                    )
                logger.info("Tracked genie space %s in genie_spaces table", space_id)
            except Exception as track_err:
                logger.warning("Failed to track genie space: %s", track_err)
            final_joins = transformed.get("instructions", {}).get("join_specs", [])
            final_tables = len(transformed.get("data_sources", {}).get("tables", []))
            final_mvs = len(transformed.get("data_sources", {}).get("metric_views", []))
            logger.info(
                "Genie deploy SUCCESS: space_id=%s, %d tables, %d MVs, %d joins survived, %d warnings",
                result.get("space_id"), final_tables, final_mvs, len(final_joins), len(deploy_warnings),
            )
            sent = _genie_content_counts(transformed)
            result["join_count"] = sent["joins"]
            result["example_sql_count"] = sent["example_sqls"]
            result["snippet_count"] = sent["snippets"]
            result["table_count"] = final_tables
            result["mv_count"] = final_mvs
            # Read-back verification: the Genie API can silently drop joins, snippets, or
            # example-SQL it rejects, leaving a "reverted"-looking space. Re-fetch and
            # compare persisted vs sent for EACH content category (not just joins) so the
            # UI can explain exactly what was dropped.
            try:
                space_id = result.get("space_id")
                if space_id and (sent["joins"] or sent["example_sqls"] or sent["snippets"]):
                    rb = ws.api_client.do(
                        "GET",
                        f"/api/2.0/genie/spaces/{space_id}",
                        query={"include_serialized_space": "true"},
                    )
                    rb_ss = rb.get("serialized_space", "")
                    if isinstance(rb_ss, str) and rb_ss:
                        rb_parsed = json.loads(rb_ss)
                    else:
                        rb_parsed = rb_ss if isinstance(rb_ss, dict) else {}
                    persisted = _genie_content_counts(rb_parsed)
                    result["persisted_join_count"] = persisted["joins"]
                    result["persisted_example_sql_count"] = persisted["example_sqls"]
                    result["persisted_snippet_count"] = persisted["snippets"]
                    logger.info(
                        "Genie read-back persisted/sent: joins %d/%d, example_sql %d/%d, snippets %d/%d",
                        persisted["joins"], sent["joins"],
                        persisted["example_sqls"], sent["example_sqls"],
                        persisted["snippets"], sent["snippets"],
                    )
                    for label, key in (("join", "joins"), ("example SQL", "example_sqls"), ("snippet", "snippets")):
                        if sent[key] > 0 and persisted[key] == 0:
                            deploy_warnings.append(
                                f"{sent[key]} {label}(s) were sent but the Genie API returned 0 -- "
                                "they may not have persisted."
                            )
            except Exception as rb_err:
                logger.warning("Genie read-back failed: %s", rb_err)
            if deploy_warnings:
                result["warnings"] = deploy_warnings
            return result
        except Exception as e:
            last_err = e
            err_str = str(e)
            m = re.search(r"Cannot find field: (\w+)", err_str)
            if m:
                bad_field = m.group(1)
                logger.warning(
                    "Attempt %d: stripping unknown field '%s'", attempt + 1, bad_field
                )
                target = transformed.get("instructions", {}).get("sql_snippets", {})
                if target:
                    _strip_field(target, bad_field)
                else:
                    _strip_field(transformed, bad_field)
                deploy_warnings.append(f"Stripped unknown API field: {bad_field}")
                continue
            if "parse export proto" in err_str.lower() or "failed to parse" in err_str.lower():
                logger.warning("Attempt %d proto error (full): %s", attempt + 1, err_str[:500])
                inst = transformed.get("instructions", {})
                snippets = inst.get("sql_snippets", {})
                examples = inst.get("example_question_sqls", [])
                join_specs = inst.get("join_specs", [])
                # Phase 1: strip ALL non-empty snippet categories in one pass
                stripped = False
                for cat in ("expressions", "filters", "measures"):
                    if snippets.get(cat):
                        removed_items = snippets.pop(cat)
                        logger.warning("Attempt %d: stripped %d %s due to proto parse error", attempt + 1, len(removed_items), cat)
                        deploy_warnings.append(f"Stripped {len(removed_items)} {cat} (proto error)")
                        stripped = True
                if stripped:
                    if not snippets:
                        inst.pop("sql_snippets", None)
                    continue
                # Phase 2: strip example_sql from the end
                if examples:
                    removed_ex = examples.pop()
                    logger.warning("Attempt %d: stripped example_sql entry due to proto parse error", attempt + 1)
                    deploy_warnings.append("Stripped example_sql entry (proto error)")
                    if not examples:
                        inst.pop("example_question_sqls", None)
                    continue
                # Phase 3: strip non-prebuilt joins
                def _is_prebuilt(j):
                    l = j.get("left", {}).get("identifier", "").lower()
                    r = j.get("right", {}).get("identifier", "").lower()
                    return tuple(sorted([l, r])) in prebuilt_pairs
                non_prebuilt = [j for j in join_specs if not _is_prebuilt(j)]
                if non_prebuilt:
                    removed = non_prebuilt[-1]
                    join_specs.remove(removed)
                    left_id = removed.get("left", {}).get("identifier", "?")
                    right_id = removed.get("right", {}).get("identifier", "?")
                    logger.warning(
                        "Attempt %d: removing agent join_spec (%s <-> %s) as last resort",
                        attempt + 1, left_id, right_id,
                    )
                    deploy_warnings.append(f"Removed agent join: {left_id} <-> {right_id}")
                    continue
                # Phase 4: strip ALL remaining joins (including prebuilt) as nuclear fallback
                if join_specs:
                    logger.warning("Attempt %d: stripping ALL %d remaining joins as nuclear fallback", attempt + 1, len(join_specs))
                    deploy_warnings.append(f"Stripped all {len(join_specs)} join_specs (proto error)")
                    join_specs.clear()
                    continue
                break
            break
    logger.error("Genie create/update failed: %s", last_err)
    detail = f"Failed to create/update Genie Agent: {last_err}"
    if deploy_warnings:
        detail += f" (warnings: {'; '.join(deploy_warnings)})"
    raise HTTPException(500, detail=detail)


# ---------------------------------------------------------------------------
# Genie Space updater AI assist
# ---------------------------------------------------------------------------

@app.post("/api/genie/update-assist")
def genie_update_assist(req: GenieUpdateAssistRequest):
    """AI-assisted generation of a single section of a Genie space definition."""
    valid_sections = {"joins", "instructions", "questions", "measures", "filters", "expressions", "example_sql", "synonyms"}
    if req.section not in valid_sections:
        raise HTTPException(400, detail=f"Invalid section '{req.section}'. Must be one of: {', '.join(sorted(valid_sections))}")
    if not req.table_identifiers:
        raise HTTPException(400, detail="table_identifiers required")
    ws = _get_effective_client()
    wh = os.environ.get("WAREHOUSE_ID", "")
    if not wh:
        raise HTTPException(500, detail="WAREHOUSE_ID not configured")
    cat, sch = current_output()
    from dbxmetagen.genie.context import generate_section_assist
    result = generate_section_assist(
        ws=ws, warehouse_id=wh, catalog=cat, schema=sch,
        section=req.section,
        table_identifiers=req.table_identifiers,
        existing_items=req.existing_items,
        user_prompt=req.user_prompt,
        model_endpoint=req.model_endpoint,
    )
    if "error" in result and len(result) == 1:
        raise HTTPException(500, detail=result["error"])
    return result


@app.post("/api/genie/enrich-description")
def genie_enrich_description(req: GenieEnrichDescriptionRequest):
    """LLM-powered enrichment of a Genie table description using KB metadata."""
    if not req.table_identifier:
        raise HTTPException(400, detail="table_identifier required")
    wh = os.environ.get("WAREHOUSE_ID", "")
    if not wh:
        raise HTTPException(500, detail="WAREHOUSE_ID not configured")

    tbl_safe = _safe_sql_str(req.table_identifier)
    table_rows = execute_sql(
        f"SELECT comment, domain, subdomain FROM {fq('table_knowledge_base')} WHERE table_name = {tbl_safe} LIMIT 1"
    )
    col_rows = execute_sql(
        f"SELECT column_name, data_type, comment FROM {fq('column_knowledge_base')} WHERE table_name = {tbl_safe} ORDER BY column_name"
    )

    if not table_rows and not col_rows:
        raise HTTPException(404, detail=f"No KB data found for {req.table_identifier}")

    kb_context_parts = []
    if table_rows:
        t = table_rows[0]
        kb_context_parts.append(f"Table comment: {t.get('comment', 'N/A')}")
        if t.get("domain"):
            kb_context_parts.append(f"Domain: {t['domain']}")
        if t.get("subdomain"):
            kb_context_parts.append(f"Subdomain: {t['subdomain']}")
    if col_rows:
        col_lines = [f"  - {c['column_name']} ({c.get('data_type', '?')}): {c.get('comment', '')}" for c in col_rows]
        kb_context_parts.append("Columns:\n" + "\n".join(col_lines))

    kb_context = "\n".join(kb_context_parts)
    existing = req.existing_description or "(none)"

    from databricks_langchain import ChatDatabricks

    from dbxmetagen.llm_compat import chat_model
    model = os.environ.get("LLM_MODEL", "databricks-claude-sonnet-5-5")
    llm = chat_model(cls=ChatDatabricks, endpoint=model, temperature=0.1, max_tokens=2048, max_retries=1, request_timeout=60)
    messages = [
        {"role": "system", "content": (
            "You write concise, Genie-optimized table descriptions for Databricks Genie Spaces. "
            "A good description helps Genie understand what the table contains, its business purpose, "
            "and key columns so it can generate accurate SQL. Keep it under 3 sentences."
        )},
        {"role": "user", "content": (
            f"Enrich this table description using the knowledge base metadata below.\n\n"
            f"Table: {req.table_identifier}\n"
            f"Current description: {existing}\n\n"
            f"=== Knowledge Base Metadata ===\n{kb_context}\n\n"
            f"Write an improved description that incorporates the KB context. "
            f"Output ONLY the description text, no quotes or explanation."
        )},
    ]
    result = llm.invoke(messages)
    content = (getattr(result, "content", "") or "").strip().strip('"').strip("'")
    return {"description": content}


@app.get("/api/genie/uc-comment")
def genie_uc_comment(table_identifier: str):
    """Fetch the live Unity Catalog comment for a table."""
    parts = table_identifier.split(".")
    if len(parts) != 3:
        raise HTTPException(400, detail="table_identifier must be catalog.schema.table")
    cat, sch, tbl = parts
    for p in (cat, sch, tbl):
        _validate_filter(p, "identifier_part")
    rows = execute_sql(
        f"SELECT comment FROM system.information_schema.tables "
        f"WHERE table_catalog = '{cat}' AND table_schema = {_safe_sql_str(sch)} AND table_name = {_safe_sql_str(tbl)} LIMIT 1"
    )
    comment = rows[0].get("comment") if rows else None
    return {"comment": comment}


@app.get("/api/genie/table-columns")
def genie_table_columns(table_identifier: str):
    """Fetch column names, types, and KB comments for a table."""
    tbl_safe = _safe_sql_str(table_identifier)
    rows = execute_sql(
        f"SELECT column_name, data_type, comment "
        f"FROM {fq('column_knowledge_base')} "
        f"WHERE table_name = {tbl_safe} ORDER BY column_name"
    )
    return {"columns": rows or []}


# ---------------------------------------------------------------------------
# Current Unity Catalog state read (C1 — enables review comparison + apply
# conflict handling). Reads the LIVE comment, tags, and certification status for
# a batch of tables and their columns, straight from system.information_schema.
# This is the "current value" the review grid compares against and the apply
# path consults before overwriting. Deliberately read-only.
# ---------------------------------------------------------------------------

# The governed tag that marks an object certified/deprecated. In the tag views a
# governed tag surfaces under its short name; match it loosely so a fully-qualified
# form (e.g. `system.certification_status`) still resolves.
_CERT_TAG_NAME = "certification_status"


def _is_cert_tag(tag_name: Optional[str]) -> bool:
    t = (tag_name or "").lower()
    return t == _CERT_TAG_NAME or t.endswith("." + _CERT_TAG_NAME)


def _cert_from_tags(tags: dict) -> bool:
    """True only when a certification tag is positively 'certified'. Absent/unknown
    -> False (so the apply gate degrades to allow, never a false block)."""
    for k, v in (tags or {}).items():
        if _is_cert_tag(k) and str(v or "").strip().lower() == "certified":
            return True
    return False


def _read_uc_current(tables: list[str]) -> dict:
    """Read live UC comment/tags/certification for a batch of fully-qualified tables.

    Returns {table_fqn: {comment, tags, certified, exists, columns: {col: {data_type,
    comment, tags, certified}}}}. Each information_schema read is isolated in its own
    try/except: a missing view or absent privilege (e.g. a federated catalog with no
    tag views) degrades to empty tags / uncertified rather than failing the batch.
    """
    # Group by (catalog, schema) so each read is one batched IN-list, not one per table.
    groups: dict[tuple, list[str]] = {}
    out: dict[str, dict] = {}
    for ident in tables:
        parts = (ident or "").split(".")
        if len(parts) != 3:
            raise HTTPException(400, detail=f"table identifier must be catalog.schema.table: {ident!r}")
        for p in parts:
            _validate_filter(p, "identifier_part")
        cat, sch, tbl = parts
        groups.setdefault((cat, sch), []).append(tbl)
        out[ident] = {"comment": None, "tags": {}, "certified": False, "exists": False, "columns": {}}

    # The four information_schema reads per schema are independent, so run them all at once.
    # ContextThreadPoolExecutor copies the request context into each task, so every read
    # still runs as the signed-in user under OBO (and against the active Deployment); a plain
    # thread pool would silently fall back to the app service principal.
    def _q_tables(cat_lit, sch_lit, in_list):
        return (f"SELECT table_name, comment FROM system.information_schema.tables "
                f"WHERE table_catalog = {cat_lit} AND table_schema = {sch_lit} "
                f"AND table_name IN ({in_list})")

    def _q_columns(cat_lit, sch_lit, in_list):
        return (f"SELECT table_name, column_name, data_type, comment "
                f"FROM system.information_schema.columns "
                f"WHERE table_catalog = {cat_lit} AND table_schema = {sch_lit} "
                f"AND table_name IN ({in_list})")

    # Note: tag views use catalog_name/schema_name, not table_catalog.
    def _q_table_tags(cat_lit, sch_lit, in_list):
        return (f"SELECT table_name, tag_name, tag_value "
                f"FROM system.information_schema.table_tags "
                f"WHERE catalog_name = {cat_lit} AND schema_name = {sch_lit} "
                f"AND table_name IN ({in_list})")

    def _q_column_tags(cat_lit, sch_lit, in_list):
        return (f"SELECT table_name, column_name, tag_name, tag_value "
                f"FROM system.information_schema.column_tags "
                f"WHERE catalog_name = {cat_lit} AND schema_name = {sch_lit} "
                f"AND table_name IN ({in_list})")

    reads = [("tables", _q_tables, "table comment"), ("columns", _q_columns, "column"),
             ("table_tags", _q_table_tags, "table tag"), ("column_tags", _q_column_tags, "column tag")]

    def _fetch(sql: str):
        # Each read fails on its own (e.g. a federated catalog with no tag views): it then
        # contributes nothing, exactly as the sequential version did.
        try:
            return execute_sql(sql) or [], None
        except Exception as e:  # noqa: BLE001
            return [], e

    group_items = list(groups.items())
    futures: dict = {}
    if group_items:
        with _xc.ContextThreadPoolExecutor(max_workers=min(8, 4 * len(group_items))) as pool:
            for (cat, sch), tbls in group_items:
                in_list = ", ".join(_safe_sql_str(t) for t in tbls)
                cat_lit, sch_lit = _safe_sql_str(cat), _safe_sql_str(sch)
                for name, build, _label in reads:
                    futures[(cat, sch, name)] = pool.submit(_fetch, build(cat_lit, sch_lit, in_list))
            results = {k: f.result() for k, f in futures.items()}
    else:
        results = {}

    # Merge in the original order (tables, columns, table tags, column tags) so the result is
    # identical to reading them one after another.
    for (cat, sch), _tbls in group_items:
        def key(tbl: str, col: Optional[str] = None) -> str:
            return f"{cat}.{sch}.{tbl}" + (f".{col}" if col else "")

        for name, _build, label in reads:
            rows, err = results[(cat, sch, name)]
            if err is not None:
                logger.debug("uc-current: %s read skipped for %s.%s: %s", label, cat, sch, err)
                continue
            for r in rows:
                ent = out.get(key(r.get("table_name")))
                if ent is None:
                    continue
                if name == "tables":
                    ent["exists"] = True
                    ent["comment"] = r.get("comment")
                elif name == "columns":
                    ent["columns"][r.get("column_name")] = {
                        "data_type": r.get("data_type"),
                        "comment": r.get("comment"),
                        "tags": {},
                        "certified": False,
                    }
                elif name == "table_tags":
                    ent["tags"][r.get("tag_name")] = r.get("tag_value")
                else:
                    col = ent["columns"].setdefault(
                        r.get("column_name"), {"data_type": None, "comment": None, "tags": {}, "certified": False}
                    )
                    col["tags"][r.get("tag_name")] = r.get("tag_value")

    # Derive the certified flag from whatever tags we managed to read.
    for ent in out.values():
        ent["certified"] = _cert_from_tags(ent["tags"])
        for col in ent["columns"].values():
            col["certified"] = _cert_from_tags(col["tags"])

    return out


class UcCurrentBody(BaseModel):
    tables: list[str] = []


@app.post("/api/metadata/uc-current")
def metadata_uc_current(body: UcCurrentBody):
    """Live UC comment/tags/certification for a batch of tables + their columns.

    Backs the review-step comparison toggle (#248) and the apply conflict/certified
    gate (#247/#221). Read-only; degrades gracefully when tag views are unavailable."""
    if not body.tables:
        return {"objects": {}}
    return {"objects": _read_uc_current(body.tables)}


# ---------------------------------------------------------------------------
# Genie Space editor: validation, health check, analysis, versions, live sync
# ---------------------------------------------------------------------------


class GenieValidateSqlRequest(BaseModel):
    sql: str
    table_identifiers: list[str] = []


class GenieDryRunRequest(BaseModel):
    serialized_space: dict
    table_identifiers: list[str] = []


class GenieHealthCheckRequest(BaseModel):
    serialized_space: dict


class GenieAnalyzeRequest(BaseModel):
    serialized_space: dict
    table_identifiers: list[str] = []
    model_endpoint: str = _LLM_MODEL


@app.post("/api/genie/validate-sql")
def genie_validate_sql(req: GenieValidateSqlRequest):
    """Test a SQL statement for syntax/reference errors via LIMIT 0 dry-run."""
    if not req.sql.strip():
        return {"valid": False, "error": "Empty SQL"}
    wh = os.environ.get("WAREHOUSE_ID", "")
    if not wh:
        raise HTTPException(500, detail="WAREHOUSE_ID not configured")
    test_q = f"SELECT * FROM ({req.sql.strip().rstrip(';')}) t LIMIT 0"
    try:
        rows = execute_sql(test_q, timeout=20)
        return {"valid": True}
    except Exception as e:
        err = str(e)
        if hasattr(e, 'detail'):
            err = e.detail
        return {"valid": False, "error": err}


@app.post("/api/genie/dry-run")
def genie_dry_run(req: GenieDryRunRequest):
    """Pre-deploy validation: SQL checks, join consistency, reference checks, quality warnings."""
    ss = req.serialized_space
    wh = os.environ.get("WAREHOUSE_ID", "")
    if not wh:
        raise HTTPException(500, detail="WAREHOUSE_ID not configured")

    results = {"checks": [], "passed": True}
    ds = ss.get("data_sources", {})
    table_ids = {t.get("identifier", "").lower() for t in ds.get("tables", []) if t.get("identifier")}
    mv_ids = {m.get("identifier", "").lower() for m in ds.get("metric_views", []) if m.get("identifier")}
    all_source_ids = table_ids | mv_ids

    inst = ss.get("instructions", {})
    joins = inst.get("join_specs", inst.get("join_specs", []))
    if isinstance(joins, dict):
        joins = []
    examples = inst.get("example_sql", inst.get("example_question_sqls", []))
    snip = inst.get("sql_snippets", {}) or {}

    # Check 1: Join consistency
    join_issues = []
    for j in joins:
        left = j.get("left", {})
        right = j.get("right", {})
        l_id = (left.get("identifier") if isinstance(left, dict) else left) or ""
        r_id = (right.get("identifier") if isinstance(right, dict) else right) or ""
        if l_id.lower() not in all_source_ids:
            join_issues.append(f"Join references unknown table: {l_id}")
        if r_id.lower() not in all_source_ids:
            join_issues.append(f"Join references unknown table: {r_id}")
    results["checks"].append({
        "name": "join_consistency", "passed": len(join_issues) == 0,
        "details": join_issues or ["All joins reference known data sources"],
    })
    if join_issues:
        results["passed"] = False

    # Check 2: Example SQL validation
    sql_results = []
    for ex in examples:
        sql_val = ex.get("sql", "")
        if isinstance(sql_val, list):
            sql_val = sql_val[0] if sql_val else ""
        if not sql_val:
            continue
        test_q = f"SELECT * FROM ({sql_val.strip().rstrip(';')}) t LIMIT 0"
        try:
            execute_sql(test_q, timeout=20)
            sql_results.append({"sql": sql_val[:80], "valid": True})
        except Exception as e:
            err = e.detail if hasattr(e, 'detail') else str(e)
            sql_results.append({"sql": sql_val[:80], "valid": False, "error": err})
    sql_failures = [r for r in sql_results if not r["valid"]]
    results["checks"].append({
        "name": "example_sql", "passed": len(sql_failures) == 0,
        "details": [f"{len(sql_results) - len(sql_failures)}/{len(sql_results)} queries valid"]
                   + [f"FAIL: {r['sql']}... -- {r.get('error', '')[:120]}" for r in sql_failures],
    })
    if sql_failures:
        results["passed"] = False

    # Check 3: Quality warnings (reuse _validate_output logic)
    from dbxmetagen.genie.agent import _validate_output
    warnings = _validate_output(ss)
    results["checks"].append({
        "name": "quality_warnings", "passed": len(warnings) == 0,
        "details": warnings or ["No quality issues detected"],
    })

    return results


def _compute_health_score(ss: dict, semantic_gap_result: dict | None = None) -> dict:
    """Compute a health score (0-20) from a serialized space definition."""
    ds = ss.get("data_sources", {})
    inst = ss.get("instructions", {})
    table_entries = ds.get("tables", [])
    mv_entries = ds.get("metric_views", [])

    # Only analytical tables need joins (not metric views or document tables)
    analytical_tables = [
        t for t in table_entries
        if t.get("identifier") and not _looks_like_doc_table(t["identifier"], t.get("description"))
    ]
    # A metric-view-only space (metric views, no analytical tables) is self-contained: MVs carry
    # their own joins + measures, so joins/snippets/filters are N/A there, not deficiencies. This
    # mirrors the metric_views-N/A treatment for tables-only spaces (opposite composition).
    mv_only = bool(mv_entries) and not analytical_tables

    joins = inst.get("join_specs", [])
    if isinstance(joins, dict):
        joins = []
    examples = inst.get("example_sql", inst.get("example_question_sqls", []))
    snip = inst.get("sql_snippets", {}) or {}
    measures = snip.get("measures", [])
    filters_list = snip.get("filters", [])
    expressions_list = snip.get("expressions", [])
    text = inst.get("text", "") or ""
    if not text:
        ti = inst.get("text_instructions", [])
        if ti:
            text = " ".join(t.get("content", [""])[0] if isinstance(t.get("content"), list) else str(t.get("content", "")) for t in ti)
    sample_qs = ss.get("sample_questions", ss.get("config", {}).get("sample_questions", []))

    dimensions = {}
    score_total = 0
    max_total = 20  # sum of all dimension maxes; reduced when a dimension is N/A

    # Join coverage (2 pts) -- based on analytical tables only
    at_count = len(analytical_tables)
    needed = max(at_count - 1, 0)
    if at_count <= 1:
        dimensions["joins"] = {"score": 2, "max": 2, "detail": "Single analytical table -- no joins needed"}
        score_total += 2
    elif needed > 0 and len(joins) >= needed:
        dimensions["joins"] = {"score": 2, "max": 2, "detail": f"{len(joins)} joins for {at_count} analytical tables"}
        score_total += 2
    elif len(joins) > 0:
        dimensions["joins"] = {"score": 1, "max": 2, "detail": f"{len(joins)}/{needed} joins (incomplete)"}
        score_total += 1
    else:
        dimensions["joins"] = {"score": 0, "max": 2, "detail": f"No joins for {at_count} analytical tables"}

    # Example SQL (2 pts)
    ex_count = len(examples)
    if ex_count >= 8:
        dimensions["example_sql"] = {"score": 2, "max": 2, "detail": f"{ex_count} examples"}
        score_total += 2
    elif ex_count >= 3:
        dimensions["example_sql"] = {"score": 1, "max": 2, "detail": f"{ex_count} examples (target: 8+)"}
        score_total += 1
    else:
        dimensions["example_sql"] = {"score": 0, "max": 2, "detail": f"{ex_count} examples (target: 8+)"}

    # Snippet coverage (2 pts) -- N/A for a metric-view-only space: applied MVs carry their own
    # measures/dimensions and dbxmetagen deliberately emits NO snippet measures for them (Genie
    # auto-discovers them), so 0 snippets is expected, not a deficiency.
    if mv_only:
        dimensions["snippets"] = {"score": None, "max": 0, "detail": "N/A -- metric views carry their own measures"}
        max_total -= 2
    else:
        snip_score = 0
        if len(measures) >= 2:
            snip_score += 1
        if len(filters_list) >= 2 or len(expressions_list) >= 1:
            snip_score += 1
        detail_parts = [f"{len(measures)} measures", f"{len(filters_list)} filters", f"{len(expressions_list)} expressions"]
        dimensions["snippets"] = {"score": snip_score, "max": 2, "detail": ", ".join(detail_parts)}
        score_total += snip_score

    # Instruction quality (2 pts)
    text_len = len(text)
    if 100 <= text_len <= 5000:
        dimensions["instructions"] = {"score": 2, "max": 2, "detail": f"{text_len} chars"}
        score_total += 2
    elif text_len > 0:
        dimensions["instructions"] = {"score": 1, "max": 2, "detail": f"{text_len} chars ({'too short' if text_len < 100 else 'very long'})"}
        score_total += 1
    else:
        dimensions["instructions"] = {"score": 0, "max": 2, "detail": "No instructions"}

    # Sample questions (2 pts)
    sq_count = len(sample_qs)
    if sq_count >= 5:
        dimensions["sample_questions"] = {"score": 2, "max": 2, "detail": f"{sq_count} questions"}
        score_total += 2
    elif sq_count >= 2:
        dimensions["sample_questions"] = {"score": 1, "max": 2, "detail": f"{sq_count} questions (target: 5+)"}
        score_total += 1
    else:
        dimensions["sample_questions"] = {"score": 0, "max": 2, "detail": f"{sq_count} questions (target: 5+)"}

    # Metric views (2 pts) -- N/A for a tables-only space. A space with tables and no MVs
    # is a valid choice (Improve deliberately never adds MVs to it), so scoring it 0/2 would
    # be an unreachable, misleading penalty; mark it N/A and drop its 2 pts from the max.
    mv_count = len(mv_entries)
    if mv_count == 0 and table_entries:
        dimensions["metric_views"] = {"score": None, "max": 0, "detail": "N/A -- tables-only agent"}
        max_total -= 2
    elif mv_count >= 2:
        dimensions["metric_views"] = {"score": 2, "max": 2, "detail": f"{mv_count} metric views"}
        score_total += 2
    elif mv_count >= 1:
        dimensions["metric_views"] = {"score": 1, "max": 2, "detail": f"{mv_count} metric view (target: 2+)"}
        score_total += 1
    else:
        dimensions["metric_views"] = {"score": 0, "max": 2, "detail": "No metric views"}

    # Filter quality (2 pts) -- penalize oversized/useless filter values. N/A for a metric-view-only
    # space (filters aren't expected on self-contained MVs); still penalize document-length filter
    # values if somehow present.
    oversized = sum(1 for f in filters_list if len(str(f.get("sql", ""))) > 500)
    if mv_only and not oversized:
        dimensions["filter_quality"] = {"score": None, "max": 0, "detail": "N/A -- metric-view agent"}
        max_total -= 2
    elif oversized:
        dimensions["filter_quality"] = {"score": 0, "max": 2, "detail": f"{oversized} filters contain document-length SQL values"}
        # score_total += 0
    elif filters_list:
        dimensions["filter_quality"] = {"score": 2, "max": 2, "detail": f"{len(filters_list)} well-formed filters"}
        score_total += 2
    else:
        dimensions["filter_quality"] = {"score": 1, "max": 2, "detail": "No filters defined"}
        score_total += 1

    # Semantic gap (6 pts, externally computed via LLM in analyze)
    if semantic_gap_result:
        dimensions["semantic_gap"] = semantic_gap_result
        score_total += semantic_gap_result["score"]
    else:
        dimensions["semantic_gap"] = {"score": None, "max": 6, "detail": "Run Analyze to evaluate"}

    return {"score": score_total, "max": max_total, "dimensions": dimensions}


def _reclassify_metric_views(ss: dict, warehouse_id: Optional[str] = None) -> dict:
    """Move data_sources.tables entries that are actually UC metric views into metric_views.

    Genie's serialized_space does NOT preserve a separate metric_views bucket -- a deployed
    metric view round-trips back from the Genie API under data_sources.tables (verified on a
    live space). Health scoring and the analytical-table/joins logic must treat metric views as
    self-contained (no joins/snippets/filters needed), so we re-bucket any table identifier whose
    UC table_type is METRIC_VIEW into metric_views before scoring. Best-effort: any lookup failure
    returns ss unchanged (no regression vs today).
    """
    ds = ss.get("data_sources") or {}
    idents = [t.get("identifier") for t in (ds.get("tables") or []) if t.get("identifier")]
    if not idents:
        return ss
    try:
        in_list = ", ".join(_safe_sql_str(i) for i in idents)
        rows = execute_sql(
            "SELECT concat_ws('.', table_catalog, table_schema, table_name) AS fqn "
            "FROM system.information_schema.tables WHERE table_type = 'METRIC_VIEW' "
            f"AND concat_ws('.', table_catalog, table_schema, table_name) IN ({in_list})",
            warehouse_id=warehouse_id or os.environ.get("WAREHOUSE_ID", ""), timeout=20,
        ) or []
    except Exception as e:
        logger.info("Metric-view reclassification skipped (%s)", e)
        return ss
    mv_fqns = {r.get("fqn") for r in rows if r.get("fqn")}
    if not mv_fqns:
        return ss
    import copy
    ss2 = copy.deepcopy(ss)
    ds2 = ss2.setdefault("data_sources", {})
    moved = list(ds2.get("metric_views") or [])
    moved_ids = {m.get("identifier") for m in moved}
    kept = []
    for t in (ds2.get("tables") or []):
        if t.get("identifier") in mv_fqns:
            if t.get("identifier") not in moved_ids:
                moved.append(t)
        else:
            kept.append(t)
    ds2["tables"] = kept
    ds2["metric_views"] = moved
    return ss2


@app.post("/api/genie/health-check")
def genie_health_check(req: GenieHealthCheckRequest):
    """Compute a health score for a Genie space definition."""
    ss = _reclassify_metric_views(req.serialized_space)
    return _compute_health_score(ss)


_DOC_TABLE_KEYWORDS = {"chunk", "parsed", "embedding", "document", "policy_doc"}

def _looks_like_doc_table(identifier: str, desc: str | list | None = None) -> bool:
    """Heuristic: returns True for RAG/document pipeline tables."""
    short = identifier.split(".")[-1].lower()
    if any(kw in short for kw in _DOC_TABLE_KEYWORDS):
        return True
    desc_text = " ".join(desc) if isinstance(desc, list) else (desc or "")
    return bool(desc_text and any(kw in desc_text.lower() for kw in ("document pipeline", "embedding", "chunked text", "parsed text")))


@app.post("/api/genie/analyze")
def genie_analyze(req: GenieAnalyzeRequest):
    """Holistic AI analysis: identify gaps across all sections of a Genie space."""
    # Re-bucket metric views that Genie round-tripped into data_sources.tables so the whole
    # analysis (doc-table split, join expectations, health score) treats them as metric views.
    ss = _reclassify_metric_views(req.serialized_space)

    ds = ss.get("data_sources", {})
    inst = ss.get("instructions", {})
    table_entries = ds.get("tables", [])
    mv_entries = ds.get("metric_views", [])
    tables = [t.get("identifier", "") for t in table_entries]
    mvs = [m.get("identifier", "") for m in mv_entries]
    mv_set = {m.lower() for m in mvs if m}

    # Classify tables into analytical vs document/pipeline
    analytical_tables = []
    doc_tables = []
    for t in table_entries:
        tid = t.get("identifier", "")
        if not tid:
            continue
        if _looks_like_doc_table(tid, t.get("description")):
            doc_tables.append(tid)
        else:
            analytical_tables.append(tid)

    joins = inst.get("join_specs", [])
    if isinstance(joins, dict):
        joins = []
    examples = inst.get("example_sql", inst.get("example_question_sqls", []))
    snip = inst.get("sql_snippets", {}) or {}

    suggestions = []

    # --- Join coverage (only analytical tables need joins; metric views don't) ---
    joined_tables = set()
    for j in joins:
        left = j.get("left", {})
        right = j.get("right", {})
        joined_tables.add((left.get("identifier") if isinstance(left, dict) else left) or "")
        joined_tables.add((right.get("identifier") if isinstance(right, dict) else right) or "")
    if len(analytical_tables) > 1:
        unjoined = [t for t in analytical_tables if t and t not in joined_tables]
        if unjoined:
            suggestions.append({
                "section": "joins", "severity": "high",
                "message": f"Analytical tables without join coverage: {', '.join(unjoined)}",
                "action": "Add join specs connecting these tables",
            })

    # --- Tables not covered by example SQL (exclude metric views and doc tables) ---
    example_sqls_text = " ".join(
        ex.get("sql", "") if isinstance(ex.get("sql"), str) else " ".join(ex.get("sql", []))
        for ex in examples
    ).lower()
    uncovered = [
        t for t in analytical_tables
        if t and t.split(".")[-1].lower() not in example_sqls_text
    ]
    if uncovered:
        suggestions.append({
            "section": "example_sql", "severity": "low",
            "message": f"Analytical tables not referenced in any example SQL: {', '.join(uncovered)}",
            "action": "First ensure these tables have measures/dimensions and (if relevant) a metric view -- governed semantics cover more questions than examples. Add 1-2 SHORT example queries per table only to teach join/filter patterns the semantics can't express. Keep examples few.",
        })

    # --- Document/pipeline tables without usage guidance ---
    if doc_tables:
        text_inst = inst.get("text", "") or ""
        doc_mentioned = [t for t in doc_tables if t.split(".")[-1].lower() in text_inst.lower()]
        if len(doc_mentioned) < len(doc_tables):
            unmentioned = [t for t in doc_tables if t not in doc_mentioned]
            suggestions.append({
                "section": "instructions", "severity": "medium",
                "message": f"Document/pipeline tables lack usage guidance: {', '.join(t.split('.')[-1] for t in unmentioned)}",
                "action": "Add instructions clarifying these are RAG/document tables not suitable for aggregation queries",
            })

    # --- Metric views not leveraged ---
    if mv_entries and not any(
        mv.split(".")[-1].lower() in example_sqls_text for mv in mvs if mv
    ):
        suggestions.append({
            "section": "example_sql", "severity": "low",
            "message": f"{len(mv_entries)} metric views defined but none referenced in example SQL",
            "action": "Consider adding example queries that use metric views for pre-aggregated KPI access",
        })

    # --- Filter quality checks ---
    filters_list = snip.get("filters", [])
    oversized_filters = []
    for f in filters_list:
        sql_val = f.get("sql", "")
        if isinstance(sql_val, list):
            sql_val = " ".join(sql_val)
        if len(sql_val) > 500:
            oversized_filters.append(f.get("display_name", "unnamed"))
    if oversized_filters:
        suggestions.append({
            "section": "filters", "severity": "high",
            "message": f"Filters with excessively long SQL (likely full document content as literal values): {', '.join(oversized_filters)}",
            "action": "Replace these with meaningful WHERE clauses. Filters should be short conditions, not entire document contents in IN(...) clauses",
        })

    # --- Missing snippets ---
    # Semantic layer (measures / metric views) is Genie's PRIMARY lever for correct,
    # reusable SQL generation -- prioritize it above example SQL (best practice:
    # semantic P0 > examples P1 > instructions P2). Missing measures is high severity.
    if not snip.get("measures") and not mv_entries:
        suggestions.append({"section": "measures", "severity": "high",
            "message": "No measures or metric views defined -- Genie has no governed semantics to generate reliable SQL",
            "action": "Define reusable measures (COUNT, SUM, AVG, ratios) and/or a metric view FIRST. Governed semantics generalize far better than example queries; add examples only to teach patterns measures can't express."})
    elif not snip.get("measures"):
        suggestions.append({"section": "measures", "severity": "medium",
            "message": "No standalone measures defined (metric views present)",
            "action": "Add reusable measures (COUNT, SUM, AVG, ratios) for the analytical tables so Genie has governed semantics beyond the metric views."})
    if not filters_list:
        suggestions.append({"section": "filters", "severity": "low", "message": "No filters defined", "action": "Add common filter conditions"})

    # --- Missing instructions ---
    text = inst.get("text", "") or ""
    if not text and not inst.get("text_instructions"):
        suggestions.append({"section": "instructions", "severity": "high", "message": "No text instructions", "action": "Add business context and data relationship descriptions"})

    # --- Missing sample questions ---
    sample_qs = ss.get("sample_questions", ss.get("config", {}).get("sample_questions", []))
    if len(sample_qs) < 3:
        suggestions.append({"section": "sample_questions", "severity": "medium", "message": f"Only {len(sample_qs)} sample questions", "action": "Add sample questions to guide users"})

    # --- Semantic gap evaluation (LLM-based, 6 pts) ---
    semantic_gap_result = None
    question_verdicts = []
    sample_qs = ss.get("sample_questions", ss.get("config", {}).get("sample_questions", []))
    sample_q_texts = []
    for q in sample_qs:
        if isinstance(q, str):
            sample_q_texts.append(q)
        elif isinstance(q, dict):
            qt = q.get("question", q.get("text", ""))
            sample_q_texts.append(qt[0] if isinstance(qt, list) else qt)
    sample_q_texts = [q for q in sample_q_texts if q]

    if sample_q_texts:
        try:
            from databricks_langchain import ChatDatabricks
            from dbxmetagen.llm_compat import chat_model
            llm = chat_model(cls=ChatDatabricks, endpoint=req.model_endpoint, temperature=0.0, max_tokens=4096, max_retries=1, request_timeout=120)

            join_graph = []
            for j in joins:
                left = j.get("left", {})
                right = j.get("right", {})
                l_id = (left.get("identifier") if isinstance(left, dict) else left) or ""
                r_id = (right.get("identifier") if isinstance(right, dict) else right) or ""
                j_sql = j.get("sql", "")
                if isinstance(j_sql, list):
                    j_sql = " AND ".join(j_sql)
                if l_id and r_id:
                    join_graph.append(f"{l_id.split('.')[-1]} <-> {r_id.split('.')[-1]} ON {j_sql}")

            ex_questions = [ex.get("question", "") for ex in examples if ex.get("question")]
            measure_names = [m.get("alias", m.get("display_name", "")) for m in snip.get("measures", [])]
            filter_names = [f.get("display_name", "") for f in filters_list if len(str(f.get("sql", ""))) < 500]
            expr_names = [x.get("alias", x.get("display_name", "")) for x in snip.get("expressions", [])]

            space_config = json.dumps({
                "analytical_tables": [t.split(".")[-1] for t in analytical_tables],
                "metric_views": [m.split(".")[-1] for m in mvs if m],
                "document_tables": [t.split(".")[-1] for t in doc_tables],
                "join_graph": join_graph,
                "example_sql_questions": ex_questions[:15],
                "measures": measure_names,
                "filters": filter_names,
                "expressions": expr_names,
            }, indent=2)

            gap_messages = [
                {"role": "system", "content": (
                    "You evaluate whether a Databricks Genie space can answer specific business questions. "
                    "A question is 'fully answerable' (score 2) if the tables, joins, measures, and example SQL "
                    "provide enough structure for Genie to generate a correct query. "
                    "'Partially answerable' (score 1) means the data exists but joins or measures are missing. "
                    "'Unanswerable' (score 0) means the required tables or data are not in the space.\n"
                    "Output JSON in ```json``` fences: {\"questions\": [{\"question\": \"...\", \"score\": 0|1|2, \"reason\": \"...\"}]}"
                )},
                {"role": "user", "content": (
                    f"Genie space configuration:\n{space_config}\n\n"
                    f"Sample questions to evaluate:\n" +
                    "\n".join(f"{i+1}. {q}" for i, q in enumerate(sample_q_texts)) +
                    "\n\nRate each question 0-2 and explain why."
                )},
            ]
            gap_result = llm.invoke(gap_messages)
            gap_content = getattr(gap_result, "content", "") or ""
            import re as _re
            gap_match = _re.search(r"```json\s*(.*?)```", gap_content, _re.DOTALL)
            if gap_match:
                gap_data = json.loads(gap_match.group(1))
                question_verdicts = gap_data.get("questions", [])
                raw_sum = sum(v.get("score", 0) for v in question_verdicts)
                max_possible = len(question_verdicts) * 2
                normalized = round(raw_sum * 6 / max_possible) if max_possible > 0 else 0
                normalized = min(6, max(0, normalized))
                answerable = sum(1 for v in question_verdicts if v.get("score", 0) == 2)
                partial = sum(1 for v in question_verdicts if v.get("score", 0) == 1)
                semantic_gap_result = {
                    "score": normalized, "max": 6,
                    "detail": f"{answerable} fully answerable, {partial} partial, {len(question_verdicts) - answerable - partial} unanswerable out of {len(question_verdicts)} questions",
                }
        except Exception as e:
            logger.warning("Semantic gap evaluation failed: %s", e)

    # Recompute health with semantic gap included
    health = _compute_health_score(ss, semantic_gap_result=semantic_gap_result)
    weak_dims = [k for k, v in health["dimensions"].items() if v.get("score") is not None and v["score"] < v["max"]]

    # --- LLM deeper analysis for weak dimensions ---
    llm_suggestions = []
    if req.table_identifiers and weak_dims:
        try:
            ws = _get_effective_client()
            wh = os.environ.get("WAREHOUSE_ID", "")
            cat, sch = current_output()
            if wh and cat:
                from dbxmetagen.genie.context import GenieContextAssembler
                assembler = GenieContextAssembler(ws, wh, cat, sch, ontology_bundle=_genie_bundle_for(cat, sch))
                ctx = assembler.assemble(req.table_identifiers)
                from databricks_langchain import ChatDatabricks
                from dbxmetagen.llm_compat import chat_model
                llm2 = chat_model(cls=ChatDatabricks, endpoint=req.model_endpoint, temperature=0.1, max_tokens=4096, max_retries=1, request_timeout=120)
                space_summary = json.dumps({
                    "analytical_tables": analytical_tables,
                    "document_tables": doc_tables,
                    "metric_views": mvs,
                    "join_count": len(joins), "example_sql_count": len(examples),
                    "measure_count": len(snip.get("measures", [])),
                    "filter_count": len(filters_list),
                    "expression_count": len(snip.get("expressions", [])),
                    "oversized_filters": oversized_filters,
                    "weak_areas": weak_dims,
                }, indent=2)
                messages = [
                    {"role": "system", "content": (
                        "You analyze Databricks Genie space configurations and suggest specific improvements. "
                        "IMPORTANT distinctions:\n"
                        "- 'analytical_tables' are fact/dimension tables that need joins, example SQL, and measures.\n"
                        "- 'document_tables' are RAG/document pipeline tables (chunks, embeddings, parsed docs) -- "
                        "they should NOT be treated like analytical tables. Don't suggest joins or aggregation queries for them.\n"
                        "- 'metric_views' are pre-aggregated views with built-in measures -- they don't need join specs "
                        "and are already queryable. Don't flag them as missing anything.\n"
                        "Focus suggestions on actionable gaps in the analytical tables and space configuration.\n"
                        "Output a JSON array of objects with keys: section, severity (high/medium/low), message, action."
                    )},
                    {"role": "user", "content": (
                        f"Analyze this Genie space for gaps.\n\nSpace summary:\n{space_summary}\n\n"
                        f"Metadata context (first 4000 chars):\n{ctx['context_text'][:4000]}\n\n"
                        f"Weak areas: {', '.join(weak_dims)}\n\n"
                        f"Return 3-5 specific, actionable suggestions as a JSON array in ```json``` fences."
                    )},
                ]
                result = llm2.invoke(messages)
                content = getattr(result, "content", "") or ""
                import re as _re2
                m = _re2.search(r"```json\s*(.*?)```", content, _re2.DOTALL)
                if m:
                    llm_suggestions = json.loads(m.group(1))
        except Exception as e:
            logger.warning("LLM analysis failed: %s", e)

    return {"health": health, "suggestions": suggestions + llm_suggestions, "question_verdicts": question_verdicts}


class GenieImproveRequest(BaseModel):
    serialized_space: dict
    table_identifiers: list[str] = []
    model_endpoint: str = _LLM_MODEL
    selected_suggestions: Optional[list[int]] = None


# Map analysis section names to keywords that _classify_feedback recognizes
_SECTION_TO_ROUTING_KEYWORDS: dict[str, list[str]] = {
    "joins": ["join"],
    "example_sql": ["example", "sql", "query"],
    "measures": ["measure", "metric", "kpi"],
    "filters": ["filter"],
    "expressions": ["expression"],
    "instructions": ["instruction", "description"],
    "sample_questions": ["sample", "question"],
    "space_configuration": ["join", "measure", "instruction"],
    "analytical_tables": ["join", "example", "measure"],
    "document_tables": ["instruction"],
}


@app.post("/api/genie/improve")
def genie_improve(req: GenieImproveRequest):
    """Analyze a Genie space, then feed the analysis back through the agent to produce an improved version."""
    wh = os.environ.get("WAREHOUSE_ID", "")
    if not wh:
        raise HTTPException(500, detail="WAREHOUSE_ID not configured")

    task_id = str(_uuid.uuid4())[:12]
    started_at = time.time()
    _genie_tasks[task_id] = {"status": "running", "stage": "analyzing", "created": started_at, "started_at": started_at, "round": 0}

    _MONITOR_WALL_TIMEOUT = 900

    def _run():
        try:
            # Fail fast if a referenced table/MV no longer exists (e.g. dropped since the
            # space was built). genie_create validates this at deploy time, but without an
            # up-front check here an improve burns a full analyze + multi-phase LLM cycle
            # (up to 900s) before the user learns a source is gone.
            missing = _validate_data_sources_exist(req.serialized_space, wh)
            if missing:
                _genie_tasks[task_id].update({
                    "status": "error",
                    "error": "Data source validation failed: " + "; ".join(missing),
                    "elapsed_seconds": round(time.time() - started_at),
                    "rounds_completed": 0,
                })
                return
            _genie_tasks[task_id]["stage"] = "analyzing"
            analysis = genie_analyze(GenieAnalyzeRequest(
                serialized_space=req.serialized_space,
                table_identifiers=req.table_identifiers,
                model_endpoint=req.model_endpoint,
            ))
            all_suggestions = analysis.get("suggestions", [])
            verdicts = analysis.get("question_verdicts", [])
            pre_health = analysis.get("health")

            # Filter to selected suggestions if provided
            if req.selected_suggestions is not None:
                sel = set(req.selected_suggestions)
                suggestions = [s for i, s in enumerate(all_suggestions) if i in sel]
            else:
                suggestions = all_suggestions

            if not suggestions and all(v.get("score", 0) == 2 for v in verdicts):
                _genie_tasks[task_id].update({
                    "status": "done", "stage": "done",
                    "result": req.serialized_space,
                    "warnings": ["No issues found -- space is already healthy."],
                    "elapsed_seconds": round(time.time() - started_at),
                    "rounds_completed": 0, "analysis": analysis, "pre_health": pre_health,
                })
                return

            # Build refinement feedback from suggestions.
            # Best-practice priority header: steer the agent to strengthen governed
            # semantics (measures / metric views / column descriptions / synonyms)
            # FIRST, then instructions, and use example SQL only to teach patterns the
            # semantics can't express -- keeping examples few. Prevents the agent from
            # defaulting to piling on example SQL (which hurts generalization).
            feedback_lines = [
                "IMPROVEMENT PRIORITY (follow this order): (1) governed SEMANTICS first "
                "-- add/fix measures, metric-view usage, dimensions, column descriptions, "
                "and synonyms; (2) targeted INSTRUCTIONS for edge cases semantics can't cover; "
                "(3) EXAMPLE SQL last and SPARINGLY -- only short canonical patterns the "
                "semantics can't express, 2-3 per table max. Do NOT add many example queries; "
                "prefer governed measures/metric views because they generalize to unseen questions.",
            ]
            routing_keywords: set[str] = set()
            # High severity first so the agent addresses semantic/structural gaps before
            # low-severity example-SQL coverage nits.
            _sev_rank = {"high": 0, "medium": 1, "low": 2}
            for s in sorted(suggestions, key=lambda x: _sev_rank.get(x.get("severity", "medium"), 1)):
                sev = s.get("severity", "medium")
                feedback_lines.append(f"[{sev.upper()}] {s.get('message', '')} -- Action: {s.get('action', '')}")
                section = s.get("section", "")
                for kw in _SECTION_TO_ROUTING_KEYWORDS.get(section, []):
                    routing_keywords.add(kw)

            partial_qs = [v for v in verdicts if v.get("score", 0) < 2]
            for v in partial_qs[:5]:
                feedback_lines.append(f"[QUESTION GAP] \"{v.get('question', '')}\" -- {v.get('reason', '')}")
                routing_keywords.update(["join", "example", "measure"])

            # Append routing hint so _classify_feedback triggers the right phases
            if routing_keywords:
                feedback_lines.append(f"Sections to improve: {', '.join(sorted(routing_keywords))}")

            refinement_feedback = "\n".join(feedback_lines)

            _genie_tasks[task_id]["stage"] = "improving"
            from dbxmetagen.genie.context import GenieContextAssembler
            from dbxmetagen.genie.agent import run_genie_agent

            ws = _get_effective_client()
            progress_q: queue.Queue = queue.Queue()

            assembler = GenieContextAssembler(ws, wh, out_catalog(), out_schema(), ontology_bundle=_genie_bundle_for(out_catalog(), out_schema()))
            _ds = req.serialized_space.get("data_sources", {}) or {}
            table_ids = req.table_identifiers or [t.get("identifier", "") for t in _ds.get("tables", [])]
            # Improve must PRESERVE the space's composition: pass exactly the MV names the
            # space already has. A space WITH MVs keeps them (a non-empty list avoids the
            # empty-prebuilt merge that would otherwise drop them). A tables-only space yields
            # [] -> assemble() takes the explicit-"no MVs" branch and does NOT auto-discover,
            # so Improve never turns a tables-only space into a mixed one. (Passing None here
            # would auto-discover every MV sourced from the space's tables and force-merge them
            # in -- the exact behavior we are preventing.)
            mv_names = _mv_names_from_serialized_space(req.serialized_space)
            ctx = assembler.assemble(table_ids, metric_view_names=mv_names)

            def _monitor():
                while True:
                    remaining = _MONITOR_WALL_TIMEOUT - (time.time() - started_at)
                    if remaining <= 0:
                        _genie_tasks[task_id].update({
                            "status": "error", "error": f"Improve timed out after {round(time.time() - started_at)}s.",
                            "elapsed_seconds": round(time.time() - started_at), "rounds_completed": 0,
                        })
                        return
                    try:
                        event = progress_q.get(timeout=min(remaining, 30))
                    except queue.Empty:
                        continue
                    stage = event.get("stage", "running")
                    if stage == "done":
                        _genie_tasks[task_id].update({
                            "status": "done", "stage": "done",
                            "result": event.get("result"),
                            "warnings": event.get("warnings"),
                            "elapsed_seconds": event.get("elapsed_seconds"),
                            "rounds_completed": event.get("rounds_completed"),
                            "analysis": analysis, "pre_health": pre_health,
                        })
                        return
                    if stage == "error":
                        _genie_tasks[task_id].update({
                            "status": "error", "error": event.get("message", "Unknown error"),
                            "elapsed_seconds": event.get("elapsed_seconds"),
                            "rounds_completed": event.get("rounds_completed"),
                        })
                        return
                    _genie_tasks[task_id]["stage"] = f"improving: {stage}"
                    if "round" in event:
                        _genie_tasks[task_id]["round"] = event["round"]

            _spawn_with_obo(_monitor)

            run_genie_agent(
                ws, wh, ctx, progress_q,
                model_endpoint=req.model_endpoint,
                refinement_feedback=refinement_feedback,
                prior_result=req.serialized_space,
            )
        except Exception as e:
            logger.error("Genie improve error: %s", e, exc_info=True)
            task = _genie_tasks.get(task_id)
            if task and task.get("status") != "error":
                task.update({"status": "error", "error": str(e), "elapsed_seconds": round(time.time() - started_at), "rounds_completed": 0})

    _spawn_with_obo(_run)
    return {"task_id": task_id}


# ---------------------------------------------------------------------------
# Genie Space version history
# ---------------------------------------------------------------------------


_genie_versions_table_ready: set = set()  # output (catalog, schema) pairs already ensured

def _ensure_genie_versions_table():
    global _genie_versions_table_ready
    if current_output() in _genie_versions_table_ready:
        return
    try:
        execute_sql(f"""
            CREATE TABLE IF NOT EXISTS {fq('genie_space_versions')} (
                space_id STRING, version INT, title STRING,
                serialized_space_json STRING,
                updated_at TIMESTAMP, updated_by STRING
            )
        """, timeout=30)
        _genie_versions_table_ready.add(current_output())
    except Exception as e:
        logger.warning("Could not create genie_space_versions table: %s", e)


@app.get("/api/genie/spaces/{space_id}/versions")
def list_genie_space_versions(space_id: str):
    """List all version snapshots for a Genie space."""
    _ensure_genie_versions_table()
    rows = execute_sql(
        f"SELECT version, title, updated_at, updated_by, length(serialized_space_json) as json_size "
        f"FROM {fq('genie_space_versions')} "
        f"WHERE space_id = '{space_id}' ORDER BY version DESC",
        timeout=15,
    )
    return {"versions": rows or []}


@app.get("/api/genie/spaces/{space_id}/versions/{version}")
def get_genie_space_version(space_id: str, version: int):
    """Fetch a specific version snapshot."""
    _ensure_genie_versions_table()
    rows = execute_sql(
        f"SELECT version, title, serialized_space_json, updated_at, updated_by "
        f"FROM {fq('genie_space_versions')} "
        f"WHERE space_id = '{space_id}' AND version = {version} LIMIT 1",
        timeout=15,
    )
    if not rows:
        raise HTTPException(404, detail=f"Version {version} not found for agent {space_id}")
    row = rows[0]
    ss = _parse_serialized_space(row.get("serialized_space_json", "{}"))
    return {"version": row["version"], "title": row.get("title"), "serialized_space": ss, "updated_at": row.get("updated_at"), "updated_by": row.get("updated_by")}


@app.get("/api/genie/spaces/{space_id}/live")
def get_genie_space_live(space_id: str):
    """Fetch the current live definition directly from Databricks Genie API."""
    try:
        ws = _get_effective_client()
        resp = ws.api_client.do("GET", f"/api/2.0/genie/spaces/{space_id}", query={"include_serialized_space": "true"})
        ss = _parse_serialized_space(resp.get("serialized_space", "{}"))
        return {
            "space_id": space_id,
            "title": resp.get("title", resp.get("display_name", "")),
            "description": resp.get("description", ""),
            "serialized_space": ss,
        }
    except Exception as e:
        raise HTTPException(502, detail=f"Failed to fetch live agent: {e}")


# ---------------------------------------------------------------------------
# Genie Space tracking endpoints
# ---------------------------------------------------------------------------

def _ensure_genie_tracking_table():
    try:
        execute_sql(f"""
            CREATE TABLE IF NOT EXISTS {fq('genie_spaces')} (
                space_id STRING, title STRING, tables ARRAY<STRING>,
                config_json STRING, version INT,
                status STRING, parent_space_id STRING,
                created_at TIMESTAMP, updated_at TIMESTAMP, deleted_at TIMESTAMP
            )
        """, timeout=30)
        for col_name, typ in [("status", "STRING"), ("parent_space_id", "STRING")]:
            try:
                execute_sql(f"ALTER TABLE {fq('genie_spaces')} ADD COLUMN {col_name} {typ}", timeout=15)
            except Exception:
                pass
    except Exception as e:
        logger.warning("Could not create genie_spaces tracking table: %s", e)


@app.get("/api/genie/spaces")
def list_genie_spaces():
    _ensure_genie_tracking_table()
    return execute_sql(f"""
        SELECT space_id, title, tables, config_json, COALESCE(version, 1) as version, created_at, updated_at
        FROM {fq('genie_spaces')}
        WHERE deleted_at IS NULL AND COALESCE(status, 'active') = 'active'
        ORDER BY updated_at DESC
    """)


@app.post("/api/genie/spaces/track")
def track_genie_space(space_id: str, title: str, tables: list[str], config_json: str = ""):
    _ensure_genie_tracking_table()
    cfg_esc = config_json.replace("'", "''")
    arr_literal = ",".join("'" + t + "'" for t in tables)
    execute_sql(
        f"INSERT INTO {fq('genie_spaces')} "
        f"(space_id, title, tables, config_json, version, status, parent_space_id, created_at, updated_at, deleted_at) VALUES "
        f"('{space_id}', '{title}', ARRAY({arr_literal}), "
        f"'{cfg_esc}', 1, 'active', NULL, current_timestamp(), current_timestamp(), NULL)",
        timeout=30,
    )
    return {"ok": True}


def _parse_serialized_space(raw) -> dict:
    """Robustly parse a serialized_space value that may be a dict, JSON string, double-encoded, or wrapped API response."""
    def _unwrap(d: dict) -> dict:
        if "serialized_space" in d and ("space_id" in d or "title" in d):
            return _parse_serialized_space(d["serialized_space"])
        return d

    if isinstance(raw, dict):
        return _unwrap(raw)
    if not isinstance(raw, str):
        return {}
    try:
        # strict=False tolerates raw control characters (literal \n/\t) inside
        # string values. Older version snapshots stored multi-line instruction
        # text with unescaped newlines, which the strict parser rejects -> an
        # empty dict was returned and the version "failed to load" in the editor.
        parsed = json.loads(raw, strict=False)
    except (json.JSONDecodeError, TypeError):
        return {}
    if isinstance(parsed, str):
        try:
            parsed = json.loads(parsed, strict=False)
        except (json.JSONDecodeError, TypeError):
            return {}
    if isinstance(parsed, dict):
        return _unwrap(parsed)
    return {}


@app.get("/api/genie/spaces/{space_id}/definition")
def get_genie_space_definition(space_id: str):
    """Return the full serialized_space for a Genie space.

    Checks the tracked genie_spaces table first (has config_json).
    Falls back to fetching live from the Databricks Genie API.
    If tracked config_json is empty/corrupt, fetches live and backfills.
    """
    _ensure_genie_tracking_table()
    tracked_rows = execute_sql(
        f"SELECT title, config_json, COALESCE(version, 1) as version "
        f"FROM {fq('genie_spaces')} "
        f"WHERE space_id = '{space_id}' AND deleted_at IS NULL "
        f"AND COALESCE(status, 'active') = 'active' "
        f"ORDER BY version DESC LIMIT 1",
        timeout=15,
    )
    tracked_row = tracked_rows[0] if tracked_rows else None
    tracked_ss = {}
    if tracked_row and tracked_row.get("config_json"):
        tracked_ss = _parse_serialized_space(tracked_row["config_json"])
        logger.info("get_genie_space_definition: tracked space %s, config_json type=%s, parsed keys=%s",
                     space_id, type(tracked_row["config_json"]).__name__, list(tracked_ss.keys())[:10])

    cj_type = type(tracked_row["config_json"]).__name__ if tracked_row and tracked_row.get("config_json") else None
    cj_len = len(str(tracked_row.get("config_json", ""))) if tracked_row else 0

    if tracked_ss:
        return {
            "space_id": space_id,
            "title": tracked_row.get("title", ""),
            "description": tracked_ss.get("description", ""),
            "serialized_space": tracked_ss,
            "tracked": tracked_row is not None,
            "version": int(tracked_row.get("version", 1)) if tracked_row else 1,
            "_debug": {"source": "tracked", "config_json_type": cj_type, "config_json_len": cj_len, "parsed_keys": list(tracked_ss.keys())[:10]},
        }

    # Tracked config_json was missing/empty/corrupt -- fetch live from Genie API
    try:
        ws = _get_effective_client()
        resp = ws.api_client.do("GET", f"/api/2.0/genie/spaces/{space_id}?include_serialized_space=true")
        ss_raw = resp.get("serialized_space", "{}")
        ss = _parse_serialized_space(ss_raw)
        logger.info("get_genie_space_definition: API space %s, raw type=%s, parsed keys=%s, resp_keys=%s",
                     space_id, type(ss_raw).__name__, list(ss.keys())[:10], list(resp.keys())[:15])

        # Backfill tracked row's config_json if it was empty
        if tracked_row and ss:
            try:
                backfill = json.dumps(ss).replace("'", "''")
                execute_sql(
                    f"UPDATE {fq('genie_spaces')} SET config_json = '{backfill}', updated_at = current_timestamp() "
                    f"WHERE space_id = '{space_id}' AND COALESCE(status, 'active') = 'active' AND deleted_at IS NULL",
                    timeout=30,
                )
                logger.info("Backfilled config_json for tracked space %s", space_id)
            except Exception as bf_err:
                logger.warning("Failed to backfill config_json for %s: %s", space_id, bf_err)

        return {
            "space_id": space_id,
            "title": resp.get("title", resp.get("display_name", tracked_row.get("title", "") if tracked_row else "")),
            "description": resp.get("description", ""),
            "serialized_space": ss,
            "tracked": tracked_row is not None,
            "version": int(tracked_row.get("version", 1)) if tracked_row else 1,
            "_debug": {"source": "live_api", "config_json_type": cj_type, "config_json_len": cj_len, "parsed_keys": list(ss.keys())[:10], "raw_resp_keys": list(resp.keys())[:15], "ss_raw_type": type(ss_raw).__name__, "backfilled": tracked_row is not None and bool(ss)},
        }
    except Exception as e:
        raise HTTPException(404, detail=f"Could not load Genie Agent {space_id}: {e}")


@app.delete("/api/genie/spaces/{space_id}")
def delete_genie_space(space_id: str):
    _ensure_genie_tracking_table()
    try:
        ws = _get_effective_client()
        ws.api_client.do("DELETE", f"/api/2.0/genie/spaces/{space_id}")
    except Exception as e:
        logger.warning("Could not delete Genie space %s from Databricks: %s", space_id, e)
    execute_sql(
        f"UPDATE {fq('genie_spaces')} SET deleted_at = current_timestamp() "
        f"WHERE space_id = '{space_id}' AND deleted_at IS NULL",
        timeout=30,
    )
    return {"ok": True, "space_id": space_id}


# ---------------------------------------------------------------------------
# KPI Library endpoints
# ---------------------------------------------------------------------------

def _ensure_kpi_table():
    try:
        execute_sql(f"""
            CREATE TABLE IF NOT EXISTS {fq('kpi_definitions')} (
                kpi_id STRING, name STRING, description STRING,
                formula STRING, target_tables ARRAY<STRING>,
                domain STRING, source STRING,
                created_at TIMESTAMP, updated_at TIMESTAMP,
                validation_status STRING, validation_error STRING
            )
        """, timeout=30)
    except Exception as e:
        logger.warning("Could not create kpi_definitions table: %s", e)
    try:
        execute_sql(f"ALTER TABLE {fq('kpi_definitions')} ADD COLUMNS (validation_status STRING, validation_error STRING)", timeout=15)
    except Exception:
        pass
    try:
        execute_sql(f"ALTER TABLE {fq('kpi_definitions')} ADD COLUMNS (profile_id STRING)", timeout=15)
    except Exception:
        pass
    try:
        execute_sql(f"ALTER TABLE {fq('kpi_definitions')} ADD COLUMNS (resolved_table STRING)", timeout=15)
    except Exception:
        pass


# PQ-4: cap how many target tables a single KPI-formula validation probes, so a KPI
# bound to many tables can't fan out into a source-query storm (esp. federated).
_KPI_VALIDATE_MAX_TABLES = 5


def _validate_kpi_formula(formula: str, target_tables: list[str]) -> tuple[str, str, str]:
    """Dry-run a KPI formula to check syntax and column existence.

    Returns (validation_status, validation_error, resolved_table). The KPI is valid
    if the formula resolves against ANY one of its target tables (see
    kpi_logic.reduce_kpi_validation); resolved_table records which table it validated
    against so metric-view generation can bind the KPI to the right view.
    """
    if not formula or not target_tables:
        return "skipped", "", ""
    # PQ-4 federation safety: each probe is a bounded `LIMIT 1` (pushes down, cheap),
    # so the risk is the N×M COUNT of probes (KPIs × target tables), which can hammer a
    # federated source. Dedup tables (order-preserving), cap how many we probe, and
    # STOP at the first table the formula resolves against (any-table-valid semantics --
    # extra probes add nothing once one succeeds).
    seen: set = set()
    deduped = [t for t in target_tables if not (t in seen or seen.add(t))]
    probed = deduped[:_KPI_VALIDATE_MAX_TABLES]
    results = []
    for table in probed:
        try:
            rows = execute_sql(f"SELECT {formula} AS kpi_val FROM {table} LIMIT 1", timeout=30)
            results.append(("ok" if rows else "empty", table, ""))
            if rows:
                break  # resolved -> no need to probe the rest
        except Exception as e:
            results.append(("error", table, str(e)))
    return reduce_kpi_validation(results)


class KpiRequest(BaseModel):
    name: str
    description: str = ""
    formula: str = ""
    target_tables: list[str] = []
    domain: str = ""
    profile_id: Optional[str] = None
    # When a likely-duplicate KPI is detected, create_kpi returns 409 with the
    # match; the client re-POSTs with this flag to create it anyway (warn, not block).
    override_duplicate: bool = False


class KpiSuggestRequest(BaseModel):
    table_identifiers: list[str]
    count: int = 5
    model_endpoint: str = _LLM_MODEL
    business_context: Optional[str] = None
    questions: list[str] = []
    profile_id: Optional[str] = None
    existing_kpi_names: list[str] = []


class SuggestBusinessContextRequest(BaseModel):
    table_identifiers: list[str]
    # Source for the table descriptions used to draft the context. Default = the
    # live UC table comments (system.information_schema); use_kb=true pulls the
    # generated descriptions from table_knowledge_base instead.
    use_kb: bool = False
    model_endpoint: str = _LLM_MODEL


# KPI validation_status values the UI can filter on. "invalid" = formula failed to
# resolve against every target table (reason is stored in validation_error).
_KPI_STATUS_VALUES = {"valid", "invalid", "empty", "unchecked", "skipped"}


@app.get("/api/kpis")
def list_kpis(profile_id: str = None, status: str = None):
    """Read-only list of KPIs. A plain GET must NOT mutate or run dry-run SELECTs
    (that made page loads slow + raced on concurrent UPDATEs -- review finding #2).
    Stale-'invalid' retro-healing now lives in POST /api/kpis/revalidate, which the
    UI calls explicitly (e.g. once on first load).

    `status` optionally filters by validation_status (valid/invalid/empty/...)."""
    _ensure_kpi_table()
    conds = []
    if profile_id:
        conds.append(f"profile_id = '{profile_id.replace(chr(39), chr(39)*2)}'")
    if status and status.lower() in _KPI_STATUS_VALUES:
        conds.append(f"LOWER(validation_status) = '{status.lower()}'")
    where = (" WHERE " + " AND ".join(conds)) if conds else ""
    rows = execute_sql(f"SELECT * FROM {fq('kpi_definitions')}{where} ORDER BY updated_at DESC")
    for row in rows:
        if row.get("formula"):
            row["formula"] = _autofix_expr(row["formula"])
    return rows


@app.post("/api/kpis/revalidate")
def revalidate_kpis(profile_id: str = None):
    """Re-validate currently-'invalid' KPIs and persist any that now resolve.

    Explicit (POST) counterpart to the old on-GET retro-heal: KPIs created before
    the any-table-valid validation carry target_tables=[all tables] + a stale
    'invalid' status. This dry-runs each (capped) and flips genuinely-fine ones to
    valid, recording resolved_table. Returns the count healed."""
    _ensure_kpi_table()
    conds = ["validation_status = 'invalid'"]
    if profile_id:
        conds.append(f"profile_id = '{profile_id.replace(chr(39), chr(39)*2)}'")
    where = " WHERE " + " AND ".join(conds)
    rows = execute_sql(
        f"SELECT kpi_id, formula, target_tables, validation_status "
        f"FROM {fq('kpi_definitions')}{where} ORDER BY updated_at DESC"
    )
    _RETRO_CAP = 8
    revalidated = 0
    healed = 0
    for row in rows or []:
        if revalidated >= _RETRO_CAP:
            break
        kt = row.get("target_tables") or []
        if isinstance(kt, str):
            try:
                kt = json.loads(kt)
            except Exception:
                kt = [kt]
        if not row.get("formula") or not kt:
            continue
        revalidated += 1
        try:
            v_status, v_error, v_resolved = _validate_kpi_formula(row["formula"], kt)
        except Exception:
            continue
        if v_status != "invalid":
            healed += 1
            try:
                execute_sql(
                    f"UPDATE {fq('kpi_definitions')} SET validation_status = '{v_status}', "
                    f"validation_error = '{v_error.replace(chr(39), chr(39)*2)}', "
                    f"resolved_table = '{v_resolved.replace(chr(39), chr(39)*2)}' "
                    f"WHERE kpi_id = '{row['kpi_id'].replace(chr(39), chr(39)*2)}'",
                    timeout=30,
                )
            except Exception:
                pass
    return {"revalidated": revalidated, "healed": healed}


@app.post("/api/kpis")
def create_kpi(req: KpiRequest):
    _ensure_kpi_table()
    # Dedup guard (warn, not block): if this looks like an existing KPI, return 409
    # with the match unless the client explicitly overrides. Scoped to the same
    # profile so unrelated profiles don't cross-warn. Best-effort — never blocks on
    # a lookup failure.
    if not req.override_duplicate:
        try:
            dwhere = (
                f" WHERE profile_id = '{_esc_sql(req.profile_id)}'"
                if req.profile_id else " WHERE profile_id IS NULL OR profile_id = ''"
            )
            existing = execute_sql(
                f"SELECT name, formula FROM {fq('kpi_definitions')}{dwhere}", timeout=20
            ) or []
            match = find_similar_kpi(req.name, req.formula, existing)
        except Exception as e:
            logger.warning("KPI dedup check failed (allowing create): %s", e)
            match = None
        if match:
            raise HTTPException(
                status_code=409,
                detail={
                    "warning": (
                        f"This looks similar to an existing KPI \"{match['kpi'].get('name')}\" "
                        f"({'same name' if match['reason'] == 'name' else 'near-identical formula'}). "
                        "Save anyway?"
                    ),
                    "existing_name": match["kpi"].get("name"),
                    "reason": match["reason"],
                    "score": match["score"],
                },
            )
    kpi_id = str(_uuid.uuid4())[:12]
    name_esc = _esc_sql(req.name)
    desc_esc = _esc_sql(req.description)
    formula_esc = _esc_sql(req.formula)
    domain_esc = _esc_sql(req.domain)
    arr = ",".join("'" + _esc_sql(t) + "'" for t in req.target_tables)
    v_status, v_error, v_resolved = _validate_kpi_formula(req.formula, req.target_tables)
    v_error_esc = _esc_sql(v_error)
    v_resolved_esc = _esc_sql(v_resolved)
    pid = _esc_sql(req.profile_id or "")
    # Explicit column list (NOT positional VALUES): the table is created with a
    # fixed column order then extended via ALTER ADD COLUMNS, so a positional
    # INSERT silently corrupts data the moment a new column is added.
    execute_sql(
        f"INSERT INTO {fq('kpi_definitions')} "
        f"(kpi_id, name, description, formula, target_tables, domain, source, "
        f"created_at, updated_at, validation_status, validation_error, profile_id, resolved_table) VALUES "
        f"('{kpi_id}', '{name_esc}', '{desc_esc}', '{formula_esc}', "
        f"ARRAY({arr}), '{domain_esc}', 'manual', current_timestamp(), current_timestamp(), "
        f"'{v_status}', '{v_error_esc}', '{pid}', '{v_resolved_esc}')",
        timeout=30,
    )
    return {"kpi_id": kpi_id, "name": req.name, "validation_status": v_status,
            "validation_error": v_error, "resolved_table": v_resolved}


@app.put("/api/kpis/{kpi_id}")
def update_kpi(kpi_id: str, req: KpiRequest):
    _ensure_kpi_table()
    name_esc = _esc_sql(req.name)
    desc_esc = _esc_sql(req.description)
    formula_esc = _esc_sql(req.formula)
    domain_esc = _esc_sql(req.domain)
    arr = ",".join("'" + _esc_sql(t) + "'" for t in req.target_tables)
    v_status, v_error, v_resolved = _validate_kpi_formula(req.formula, req.target_tables)
    v_error_esc = _esc_sql(v_error)
    v_resolved_esc = _esc_sql(v_resolved)
    pid = _esc_sql(req.profile_id or "")
    execute_sql(
        f"UPDATE {fq('kpi_definitions')} SET name = '{name_esc}', description = '{desc_esc}', "
        f"formula = '{formula_esc}', target_tables = ARRAY({arr}), domain = '{domain_esc}', "
        f"validation_status = '{v_status}', validation_error = '{v_error_esc}', "
        f"resolved_table = '{v_resolved_esc}', profile_id = '{pid}', "
        f"updated_at = current_timestamp() WHERE kpi_id = '{_esc_sql(kpi_id)}'",
        timeout=30,
    )
    return {"ok": True, "validation_status": v_status, "validation_error": v_error,
            "resolved_table": v_resolved}


@app.delete("/api/kpis")
def delete_all_kpis(status: str = None, profile_id: str = None):
    """Delete KPIs. With no args, deletes ALL. `status` (e.g. 'invalid') scopes the
    delete to that validation_status -- powering the UI's "Delete all invalid"
    action -- and `profile_id` further scopes to one profile."""
    _ensure_kpi_table()
    conds = []
    if status and status.lower() in _KPI_STATUS_VALUES:
        conds.append(f"LOWER(validation_status) = '{status.lower()}'")
    if profile_id:
        conds.append(f"profile_id = '{profile_id.replace(chr(39), chr(39)*2)}'")
    where = (" WHERE " + " AND ".join(conds)) if conds else ""
    execute_sql(f"DELETE FROM {fq('kpi_definitions')}{where}", timeout=30)
    return {"ok": True, "status": status, "profile_id": profile_id}


@app.delete("/api/kpis/{kpi_id}")
def delete_kpi(kpi_id: str):
    _ensure_kpi_table()
    execute_sql(f"DELETE FROM {fq('kpi_definitions')} WHERE kpi_id = '{kpi_id}'", timeout=30)
    return {"ok": True}


def _kpi_profiling_block(table_identifiers: list[str], max_cols_per_table: int = 25) -> str:
    """Format a DATA PROFILE block from cached column_profiling_stats.

    Reads the local profiling Delta table (NOT the source tables), so it adds no
    load to federated sources. Surfaces the signals that let the LLM emit
    data-grounded KPIs: real categorical values (for FILTER literals), cardinality
    (categorical vs continuous), null rate (avoid sparse columns), numeric range."""
    if not table_identifiers:
        return ""
    in_clause = ", ".join(_safe_sql_str(t) for t in table_identifiers)
    try:
        rows = execute_sql(
            f"SELECT table_name, column_name, data_type, distinct_count, cardinality_ratio, "
            f"null_rate, sample_values, min_value, max_value "
            f"FROM {fq('column_profiling_stats')} WHERE table_name IN ({in_clause})",
            timeout=30,
        ) or []
    except Exception as e:
        logger.info("KPI profiling block skipped (%s)", e)
        return ""
    if not rows:
        return ""
    by_table: dict[str, list] = {}
    for r in rows:
        by_table.setdefault(r.get("table_name", ""), []).append(r)
    lines = [
        "\nDATA PROFILE (from actual data — use REAL categorical values in FILTER/CASE WHEN "
        "conditions; do NOT invent literals. Low-cardinality columns are dimensions/filters; "
        "high-cardinality numerics are measure inputs; high null_rate columns are unreliable):"
    ]
    for tname, cols in by_table.items():
        lines.append(f"  {tname}:")
        for c in cols[:max_cols_per_table]:
            cn = c.get("column_name", "")
            dt = (c.get("data_type") or "").upper()
            dc = c.get("distinct_count")
            card = c.get("cardinality_ratio")
            nr = c.get("null_rate")
            bits = [f"distinct={dc}" if dc is not None else "",
                    f"null={nr:.0%}" if isinstance(nr, (int, float)) else ""]
            # Real sample values for low-cardinality columns (the FILTER-literal fuel).
            sv = c.get("sample_values")
            sample_str = ""
            if sv and isinstance(dc, int) and dc <= 50:
                try:
                    vals = json.loads(sv) if isinstance(sv, str) else sv
                    if isinstance(vals, list) and vals:
                        sample_str = " values=[" + ", ".join(str(v) for v in vals[:8]) + "]"
                except Exception:
                    pass
            # Numeric range hint for continuous measures.
            rng = ""
            if dt in ("INT", "BIGINT", "DECIMAL", "DOUBLE", "FLOAT", "SMALLINT") and c.get("min_value") is not None:
                rng = f" range=[{c.get('min_value')}..{c.get('max_value')}]"
            meta = ", ".join(b for b in bits if b)
            lines.append(f"    {cn} {dt} ({meta}){sample_str}{rng}")
    return "\n".join(lines)


def _kpi_column_roles_block(table_identifiers: list[str]) -> str:
    """Format an ontology column-role block from ontology_column_properties.

    property_role (measure/dimension/identifier/temporal/...) is a stronger
    measure-vs-dimension signal than the keyword heuristic. Best-effort."""
    if not table_identifiers:
        return ""
    in_clause = ", ".join(_safe_sql_str(t) for t in table_identifiers)
    try:
        rows = execute_sql(
            f"SELECT table_name, column_name, property_role, linked_entity_type "
            f"FROM {fq('ontology_column_properties')} "
            f"WHERE table_name IN ({in_clause}) AND property_role IS NOT NULL",
            timeout=20,
        ) or []
    except Exception as e:
        logger.info("KPI column-roles block skipped (%s)", e)
        return ""
    if not rows:
        return ""
    lines = ["\nCOLUMN ROLES (ontology-assigned — trust these for measure vs dimension routing):"]
    by_table: dict[str, list] = {}
    for r in rows:
        by_table.setdefault(r.get("table_name", ""), []).append(r)
    for tname, cols in by_table.items():
        role_bits = []
        for c in cols[:30]:
            role = c.get("property_role", "")
            link = c.get("linked_entity_type")
            role_bits.append(f"{c.get('column_name')}={role}" + (f"->{link}" if link else ""))
        lines.append(f"  {tname}: {'; '.join(role_bits)}")
    return "\n".join(lines)


def _build_kpi_context(assembler, table_identifiers: list[str]) -> tuple[str, str, dict]:
    """Build condensed entity-first context for KPI generation.

    Returns (context_text, dominant_domain, col_by_table).
    """
    table_meta = assembler._get_table_metadata(table_identifiers)
    column_meta = assembler._get_column_metadata(table_identifiers)
    fk_rows = assembler._get_fk_predictions(table_identifiers)
    entity_rows = assembler._get_ontology_entities(table_identifiers)
    entity_rels = assembler._get_entity_relationships(table_identifiers)

    col_by_table: dict[str, list] = {}
    for c in column_meta:
        col_by_table.setdefault(c["table_name"], []).append(c)

    entity_map: dict[str, dict] = {}
    for e in entity_rows:
        src = e.get("source_tables") or []
        if isinstance(src, str):
            src = [src]
        for t in src:
            entity_map[t] = e
            entity_map[t.split(".")[-1]] = e

    parts: list[str] = []

    # Entity overview first
    if entity_rows:
        parts.append("ENTITIES (the core business objects in this data):")
        for e in entity_rows:
            desc = e.get("description", "")
            parts.append(f"  {e['entity_type']}: {desc}" if desc else f"  {e['entity_type']}")

    if entity_rels:
        parts.append("\nENTITY RELATIONSHIPS:")
        for r in entity_rels:
            card = r.get("cardinality", "")
            parts.append(f"  {r.get('src_type', '')} --{r.get('relationship', '')}--> {r.get('dst_type', '')}" + (f" ({card})" if card else ""))

    # Per-table: domain + summarized columns by role
    measure_keywords = {"amount", "price", "cost", "revenue", "total", "charge", "fee", "balance", "salary", "quantity", "count", "sum", "rate", "percent", "score", "value"}
    temporal_types = {"DATE", "TIMESTAMP", "DATETIME"}
    id_keywords = {"_id", "id", "key", "code", "number", "num", "no"}

    for t in table_meta:
        tname = t["table_name"]
        ent = entity_map.get(tname) or entity_map.get(tname.split(".")[-1])
        header = f"\n{tname}"
        if t.get("domain"):
            header += f" (Domain: {t['domain']}/{t.get('subdomain', '')})"
        if ent:
            header += f" Entity: {ent['entity_type']}"
        if t.get("comment"):
            header += f" -- {t['comment']}"
        parts.append(header)

        cols = col_by_table.get(tname, [])
        measures, dimensions, identifiers = [], [], []
        for c in cols:
            cn = c["column_name"].lower()
            dt = (c.get("data_type") or "").upper()
            comment = c.get("comment") or ""
            label = c["column_name"]
            if dt:
                label += f" {dt}"
            if comment:
                label += f" -- {comment}"
            if any(kw in cn for kw in id_keywords):
                identifiers.append(label)
            elif dt in temporal_types or "date" in cn or "time" in cn:
                dimensions.append(label)
            elif any(kw in cn for kw in measure_keywords) or dt in ("DECIMAL", "DOUBLE", "FLOAT", "INT", "BIGINT", "SMALLINT"):
                measures.append(label)
            else:
                dimensions.append(label)
        if identifiers:
            parts.append(f"  Identifiers: {'; '.join(identifiers[:8])}")
        if measures:
            parts.append(f"  Measure columns: {'; '.join(measures[:12])}")
        if dimensions:
            parts.append(f"  Dimension columns: {'; '.join(dimensions[:12])}")

    # Data profile (item 22): feed CACHED profiling stats so the LLM grounds KPIs in
    # the actual data -- real categorical values for FILTER literals, cardinality to
    # tell dimensions from measures, null rates to avoid sparse columns. This reads
    # column_profiling_stats (a local Delta table), NOT the source tables, so it adds
    # ZERO load to federated sources.
    prof_block = _kpi_profiling_block(table_identifiers)
    if prof_block:
        parts.append(prof_block)

    # Ontology column roles (item 22): steward/AI-assigned property roles are a
    # stronger measure-vs-dimension signal than the keyword heuristic above.
    role_block = _kpi_column_roles_block(table_identifiers)
    if role_block:
        parts.append(role_block)

    if fk_rows:
        parts.append("\nFOREIGN KEY RELATIONSHIPS:")
        for fk in fk_rows:
            parts.append(f"  {fk['src_table']}.{fk['src_column']} -> {fk['dst_table']}.{fk['dst_column']}")

    from collections import Counter
    domains = [f"{t['domain']}/{t['subdomain']}" if t.get("subdomain") else t["domain"] for t in table_meta if t.get("domain")]
    dominant_domain = Counter(domains).most_common(1)[0][0] if domains else ""

    return "\n".join(parts), dominant_domain, col_by_table


def _dedup_kpi_suggestions(kpis: list[dict], existing_names: list[str]) -> list[dict]:
    """Drop KPI suggestions that duplicate an existing KPI or an earlier suggestion
    in the same batch, using the same find_similar_kpi the manual create path uses.

    Repeated auto-suggest passes plateau (~12 KPIs) because the LLM regenerates close
    variants and the only dedup was the soft prompt hint + the reviewer. This removes:
      (a) suggestions matching an EXISTING KPI the user already has (name-based -- the
          suggest request carries existing names only, not formulas), and
      (b) intra-batch near-duplicates (keep the first of each cluster).
    Skips suggestions already marked validation_status='invalid'. Order-preserving.
    """
    existing_dicts = [{"name": n, "formula": ""} for n in (existing_names or [])]
    deduped: list[dict] = []
    for k in kpis or []:
        if k.get("validation_status") == "invalid":
            continue
        name, formula = k.get("name", ""), k.get("formula", "")
        if find_similar_kpi(name, formula, existing_dicts):
            continue  # already have this one
        if find_similar_kpi(name, formula, deduped):
            continue  # near-dup of one accepted earlier this batch
        deduped.append(k)
    return deduped


@app.post("/api/kpis/suggest")
def suggest_kpis(req: KpiSuggestRequest):
    wh = os.environ.get("WAREHOUSE_ID", "")
    if not wh:
        raise HTTPException(500, detail="WAREHOUSE_ID not configured")
    from dbxmetagen.genie.context import GenieContextAssembler
    from databricks_langchain import ChatDatabricks
    from dbxmetagen.llm_compat import chat_model

    ws = _get_effective_client()
    assembler = GenieContextAssembler(ws, wh, out_catalog(), out_schema(), ontology_bundle=_genie_bundle_for(out_catalog(), out_schema()))
    kpi_context, dominant_domain, col_by_table = _build_kpi_context(assembler, req.table_identifiers)

    biz_ctx_block = ""
    if req.business_context and req.business_context.strip():
        biz_ctx_block = f"\nBUSINESS CONTEXT (provided by the user -- this defines the semantic frame for all analysis):\n{req.business_context.strip()}\n"

    questions_block = ""
    if req.questions:
        q_list = "\n".join(f"  - {q}" for q in req.questions)
        questions_block = f"\nBUSINESS QUESTIONS (the KPIs you generate should help answer these):\n{q_list}\n"

    existing_kpi_block = ""
    if req.existing_kpi_names:
        ek_list = "\n".join(f"  - {n}" for n in req.existing_kpi_names[:20])
        existing_kpi_block = f"""
EXISTING KPIs (do NOT regenerate these or close variants -- suggest DIFFERENT metrics that fill gaps):
{ek_list}
"""

    domain_block = ""
    if dominant_domain:
        domain_block = f"\nDOMAIN FOCUS: Generate KPIs only for the '{dominant_domain}' domain. Do not mix in unrelated domains.\n"

    # Over-generate: repeated suggest passes plateau (~12 KPIs) because the LLM
    # regenerates close variants of what already exists and the only dedup was the
    # soft prompt hint + the reviewer. Ask for MORE than requested so that after
    # algorithmic dedup (intra-batch + vs existing) we still net ~req.count NEW ones.
    gen_count = min(max(req.count * 2, req.count + 5), 40)

    prompt = f"""You are a business intelligence architect. Given the data model below, suggest {gen_count} concrete KPIs.
{biz_ctx_block}{domain_block}
{kpi_context}
{questions_block}
Rules:
- Formulas MUST encode ALL filtering or conditional logic implied by the KPI name. If the name says "overdue", "failed", "at risk", etc., the formula must include a CASE WHEN or equivalent filter -- never a bare aggregate that ignores the condition.
- Prefer RATIO, RATE, and CONDITIONAL KPIs (e.g. SUM(CASE WHEN x THEN 1 ELSE 0 END) / COUNT(*), or SUM(a) / SUM(b)). A bare SUM(x) or COUNT(x) is acceptable ONLY if the KPI genuinely measures a simple total with no implied filter.
- Each KPI's formula MUST reference only columns that exist in the provided table metadata -- do not invent columns.
- GROUND EVERY FILTER IN REAL DATA. When the DATA PROFILE lists `values=[...]` for a column, any FILTER/CASE WHEN literal on that column MUST be one of those actual values -- never invent a status/category value. If a needed value is not in the listed samples, use a general condition (IS NOT NULL, > 0, a numeric range from the profile) instead of guessing a literal.
- USE THE PROFILE TO ROUTE MEASURE vs DIMENSION: low-cardinality columns (small distinct count) are dimensions/filters; high-cardinality numeric columns are measure inputs. Prefer COLUMN ROLES (ontology-assigned) over guessing when present. Avoid aggregating over columns with high null_rate unless the KPI is explicitly about completeness.
- Use RELATIONSHIPS between entities for cross-entity KPIs (e.g. encounters per patient, revenue per provider).
- If BUSINESS QUESTIONS are provided, prioritize KPIs that directly support answering those questions.
- Frame KPI names in business language -- no column names or schema references.
{existing_kpi_block}
EXAMPLES:

GOOD:
  name: "Overdue Pipeline Risk Value"
  description: "Total weighted deal value where expected close has passed without actual closure."
  formula: "SUM(CASE WHEN expected_close_date < CURRENT_DATE AND actual_close_date IS NULL THEN weighted_amount_usd ELSE 0 END)"

GOOD:
  name: "Severe Adverse Event Rate"
  description: "Share of adverse events graded 3+ out of total reported events."
  formula: "SUM(CASE WHEN grade >= 3 THEN 1 ELSE 0 END) * 1.0 / COUNT(ae_id)"

BAD (do NOT generate like this):
  name: "Pipeline Overdue Deal Value"
  description: "Calculates the total weighted deal value for open opportunities where the expected close date has passed..."
  formula: "SUM(weighted_amount_usd)"
  WHY BAD: Formula is a bare SUM with no filter for overdue status despite the name claiming it does. Description is verbose filler.

For each KPI provide:
- name: concise business name
- description: ONE sentence -- what does this number tell a decision-maker? No filler.
- formula: SQL expression using bare column names only (no catalog/schema/table prefixes). Use CASE WHEN for conditional logic. No window functions (OVER/PARTITION BY).
- domain: business domain (e.g. sales, finance, operations, clinical)
- source_table: the EXACT short table name (last part after the last dot) containing the primary columns used. Must match one of the table names shown above.

Return ONLY a JSON array of objects with keys: name, description, formula, domain, source_table. No other text."""

    llm = chat_model(cls=ChatDatabricks, endpoint=req.model_endpoint, temperature=0.6, max_tokens=4096)
    response = llm.invoke(prompt)
    content = response.content.strip()
    if content.startswith("```"):
        content = content.split("\n", 1)[1] if "\n" in content else content[3:]
        content = content.rsplit("```", 1)[0]
    kpis = json.loads(content)
    for kpi in kpis:
        if kpi.get("formula"):
            original = kpi["formula"]
            kpi["formula"] = _autofix_expr(original)
            if kpi["formula"] != original:
                logger.info("KPI autofix [%s]: %s -> %s", kpi.get("name", "?"), original[:80], kpi["formula"][:80])

    for kpi in kpis:
        target = resolve_kpi_target(
            kpi.get("source_table"), kpi.get("formula", ""),
            req.table_identifiers, col_by_table,
        )
        kpi["validation_status"] = "unchecked"
        kpi["validation_error"] = ""
        kpi["target_tables"] = target

    # Algorithmic dedup (was prompt-reliant only, which let close variants through
    # and caused the repeated-suggest plateau).
    deduped = _dedup_kpi_suggestions(kpis, req.existing_kpi_names or [])

    # Second LLM pass: review KPI semantic correctness. Review a bounded slice of the
    # deduped set (a bit more than req.count) so that if the reviewer rejects some as
    # "wrong", enough survive to still return ~req.count -- the final [:req.count] slice
    # happens AFTER review, not before (otherwise rejections shrink the result).
    valid_kpis = deduped[:min(len(deduped), req.count + 5)]
    if valid_kpis:
        review_prompt = f"""Review these KPIs for correctness. For each, answer: does the formula actually measure what the name/description claims?

Column metadata:
{kpi_context}

KPIs to review:
{json.dumps([{"name": k["name"], "formula": k["formula"], "description": k["description"]} for k in valid_kpis], indent=2)}

For each KPI, respond with a JSON array of objects:
  {{"name": "...", "verdict": "correct" | "questionable" | "wrong", "reason": "brief explanation if not correct"}}
Return ONLY the JSON array."""
        try:
            review_llm = chat_model(cls=ChatDatabricks, endpoint=req.model_endpoint, temperature=0.0, max_tokens=2048)
            review_resp = review_llm.invoke(review_prompt)
            review_text = review_resp.content.strip()
            if review_text.startswith("```"):
                review_text = review_text.split("\n", 1)[1] if "\n" in review_text else review_text[3:]
                review_text = review_text.rsplit("```", 1)[0]
            verdicts = json.loads(review_text)
            verdict_map = {v["name"]: v for v in verdicts if isinstance(v, dict)}
            for kpi in valid_kpis:
                rv = verdict_map.get(kpi["name"], {})
                kpi["review_verdict"] = rv.get("verdict", "unknown")
                kpi["review_reason"] = rv.get("reason", "")
        except Exception:
            for kpi in valid_kpis:
                kpi["review_verdict"] = "unknown"
                kpi["review_reason"] = "Review unavailable"

    # Filter out KPIs marked as wrong by the reviewer
    result_kpis = [k for k in valid_kpis if k.get("review_verdict") != "wrong"]
    if not result_kpis:
        result_kpis = valid_kpis  # fallback: return all if reviewer rejected everything
    return {"kpis": result_kpis[:req.count]}


@app.post("/api/semantic-layer/suggest-business-context")
def suggest_business_context(req: SuggestBusinessContextRequest):
    """Draft a business-context paragraph from the project's table descriptions.

    Default source is the live UC table comments (system.information_schema);
    use_kb=true reads the generated descriptions (+ domain) from
    table_knowledge_base instead. Returns {"business_context": str, "source":
    "uc_comments"|"knowledge_base", "tables_used": int}. Warn-not-block: if no
    descriptions are found, returns a clear message rather than failing.
    """
    return _suggest_business_context_impl(req)


def _suggest_business_context_impl(req: SuggestBusinessContextRequest):
    """Testable core of suggest_business_context (the route decorator is a no-op
    mock under the test harness, so logic lives here to be called directly)."""
    from databricks_langchain import ChatDatabricks
    from dbxmetagen.llm_compat import chat_model

    tables = [t.strip() for t in (req.table_identifiers or []) if t and t.strip()]
    if not tables:
        raise HTTPException(400, detail="No tables provided.")

    # Cap to keep the prompt bounded on large selections.
    tables = tables[:100]
    in_list = ", ".join(_safe_sql_str(t) for t in tables)
    descriptions: list[tuple[str, str, str]] = []  # (table, comment, domain)

    if req.use_kb:
        source = "knowledge_base"
        try:
            rows = execute_sql(
                f"SELECT table_name, comment, domain FROM {fq('table_knowledge_base')} "
                f"WHERE LOWER(table_name) IN ({in_list.lower()}) AND comment IS NOT NULL AND comment != ''",
                timeout=30,
            ) or []
            for r in rows:
                descriptions.append((r.get("table_name", ""), r.get("comment", ""), r.get("domain", "") or ""))
        except Exception as e:
            logger.warning("suggest-business-context: KB fetch failed: %s", e)
    else:
        source = "uc_comments"
        # Split fully-qualified names to query system.information_schema.tables.comment.
        want = {t.lower() for t in tables}
        cats = {t.split(".")[0] for t in tables if t.count(".") >= 2}
        for cat in cats:
            try:
                rows = execute_sql(
                    f"SELECT table_catalog, table_schema, table_name, comment "
                    f"FROM system.information_schema.tables "
                    f"WHERE table_catalog = {_safe_sql_str(cat)} AND comment IS NOT NULL AND comment != ''",
                    timeout=30,
                ) or []
                for r in rows:
                    fqn = f"{r.get('table_catalog','')}.{r.get('table_schema','')}.{r.get('table_name','')}".lower()
                    if fqn in want:
                        descriptions.append((r.get("table_name", ""), r.get("comment", ""), ""))
            except Exception as e:
                logger.warning("suggest-business-context: info_schema fetch failed for %s: %s", cat, e)

    if not descriptions:
        msg = (
            "No table descriptions found to draft from. "
            + ("Generate core metadata first, then try again."
               if req.use_kb else
               "These tables have no UC comments yet — generate/apply core metadata, or enable the knowledge-base source.")
        )
        return {"business_context": "", "source": source, "tables_used": 0, "message": msg}

    desc_block = "\n".join(
        f"- {t}{f' (domain: {d})' if d else ''}: {c}" for t, c, d in descriptions
    )
    prompt = f"""You are a data strategy analyst. Below are descriptions of the tables in a data project.
Write a concise BUSINESS CONTEXT paragraph (3-5 sentences) that a BI tool can use to steer metric and
question generation. Capture: the apparent industry/domain, what the data is about, and the key business
entities and terminology. Do NOT list the tables or restate column names; synthesize the business picture.
Write in plain prose, no headings, no bullet points.

TABLE DESCRIPTIONS:
{desc_block}

Return ONLY the paragraph text."""

    try:
        llm = chat_model(cls=ChatDatabricks, endpoint=req.model_endpoint, temperature=0.3, max_tokens=512)
        text = (llm.invoke(prompt).content or "").strip()
    except Exception as e:
        logger.warning("suggest-business-context: LLM call failed: %s", e)
        raise HTTPException(502, detail="Could not generate business context — the model call failed.")

    return {"business_context": text, "source": source, "tables_used": len(descriptions)}


# ---------------------------------------------------------------------------
# Genie SQL pull (items 14/15) -- app-native, no job. Lists Genie spaces so the
# user can pinpoint one at metric-view build time, then pulls its curated example
# SQL into genie_sql_examples (CDF) + a VS index for Phase-15 retrieval. All via
# the Statement Execution API + Vector Search SDK (no Spark/cluster).
# ---------------------------------------------------------------------------

class PullGenieSQLRequest(BaseModel):
    # Explicit scope -- at least one of these must be non-empty (the puller
    # refuses to pull from every space by default).
    space_ids: list[str] = []
    title_contains: list[str] = []
    include_sample_questions: bool = False


@app.get("/api/genie/available-spaces")
def list_genie_available_spaces():
    """List Genie spaces (id/title/description) so the UI can offer a picker for
    the 'pull curated SQL' action at metric-view build time."""
    from dbxmetagen.genie_sql_puller import GenieSQLPuller, GenieSQLPullerConfig
    try:
        # Use the OBO-aware client: listing Genie spaces needs the caller's
        # dashboards.genie scope. The app service principal has no Genie access,
        # so get_workspace_client() returns an empty list even when the user can
        # see many spaces. Every other Genie endpoint uses _get_effective_client().
        puller = GenieSQLPuller(
            GenieSQLPullerConfig(catalog_name=out_catalog(), schema_name=out_schema()),
            ws=_get_effective_client(),
        )
        spaces = puller.list_spaces()
    except Exception as e:
        logger.warning("list_genie_available_spaces failed: %s", e)
        raise HTTPException(502, detail=f"Could not list Genie Agents: {e}")
    return {"spaces": [
        {"space_id": s.get("space_id"), "title": s.get("title"),
         "description": (s.get("description") or "")[:300]}
        for s in spaces if s.get("space_id")
    ]}


@app.post("/api/semantic-layer/pull-genie-sql")
def pull_genie_sql(req: PullGenieSQLRequest):
    """Pull curated example SQL from the chosen Genie space(s) into
    genie_sql_examples (CDF) and (re)build the genie_examples_vs_index -- all
    in-app via execute_sql + the Vector Search SDK. Returns counts + index info."""
    from dbxmetagen.genie_sql_puller import (
        GenieSQLPuller,
        GenieSQLPullerConfig,
        build_genie_examples_index,
    )

    if not req.space_ids and not req.title_contains:
        raise HTTPException(400, detail="Provide space_ids and/or title_contains.")

    cfg = GenieSQLPullerConfig(
        catalog_name=out_catalog(), schema_name=out_schema(), endpoint_name=VS_ENDPOINT,
        space_ids=req.space_ids, title_contains=req.title_contains,
        include_sample_questions=req.include_sample_questions,
    )
    puller = GenieSQLPuller(cfg, ws=get_workspace_client())

    # 1. REST reads (Spark-free).
    try:
        rows = puller.extract_examples()
    except Exception as e:
        raise HTTPException(502, detail=f"Genie pull failed: {e}")
    if not rows:
        return {"examples_written": 0, "message": "No curated SQL found in the selected agent(s)."}

    # 2. Ensure the CDF table + upsert each exemplar via the Statement Execution
    #    API (idempotent on example_id -- re-pulls update in place).
    _ensure_genie_sql_examples_table(cfg.fq_documents)
    written = 0
    for r in rows:
        eid = _esc_sql(r["example_id"])
        try:
            execute_sql(
                f"MERGE INTO {cfg.fq_documents} t "
                f"USING (SELECT '{eid}' AS example_id) s ON t.example_id = s.example_id "
                f"WHEN MATCHED THEN UPDATE SET "
                f"space_id='{_esc_sql(r['space_id'])}', space_title='{_esc_sql(r['space_title'])}', "
                f"question_text='{_esc_sql(r['question_text'])}', sql='{_esc_sql(r['sql'])}', "
                f"content='{_esc_sql(r['content'])}', question_type='{_esc_sql(r['question_type'])}', "
                f"table_identifiers='{_esc_sql(r['table_identifiers'])}', updated_at=current_timestamp() "
                f"WHEN NOT MATCHED THEN INSERT (example_id, space_id, space_title, question_text, sql, "
                f"content, question_type, table_identifiers, updated_at) VALUES ("
                f"'{eid}', '{_esc_sql(r['space_id'])}', '{_esc_sql(r['space_title'])}', "
                f"'{_esc_sql(r['question_text'])}', '{_esc_sql(r['sql'])}', '{_esc_sql(r['content'])}', "
                f"'{_esc_sql(r['question_type'])}', '{_esc_sql(r['table_identifiers'])}', current_timestamp())",
                timeout=30,
            )
            written += 1
        except Exception as e:
            logger.warning("Genie exemplar upsert failed (%s): %s", r.get("example_id"), e)

    # 3. Build/sync the VS index (SDK; best-effort -- table is still useful without it).
    index_info: dict = {}
    try:
        index_info = build_genie_examples_index(cfg)
    except Exception as e:
        logger.warning("genie_examples index build deferred: %s", e)
        index_info = {"index_error": str(e)[:300]}

    return {"examples_written": written, "spaces_pulled": len(set(r["space_id"] for r in rows)), **index_info}


_genie_sql_examples_ready: set = set()  # output (catalog, schema) pairs already ensured


def _ensure_genie_sql_examples_table(fq_documents: str):
    global _genie_sql_examples_ready
    if current_output() in _genie_sql_examples_ready:
        return
    from dbxmetagen.genie_sql_puller import create_table_sql
    try:
        execute_sql(create_table_sql(fq_documents), timeout=30)
        _genie_sql_examples_ready.add(current_output())
    except Exception as e:
        logger.warning("Could not create genie_sql_examples table: %s", e)


# ---------------------------------------------------------------------------
# Metadata Intelligence Agent endpoints
# ---------------------------------------------------------------------------

VS_ENDPOINT = os.environ.get("VECTOR_SEARCH_ENDPOINT", "dbxmetagen-vs")
VS_INDEX_SUFFIX = os.environ.get("VECTOR_SEARCH_INDEX", "metadata_vs_index")

_api_vsc = None
_api_vs_indexes: dict = {}


def _get_api_vs_index(index_name: str):
    """Return a cached VectorSearchIndex for the API layer."""
    global _api_vsc
    if index_name in _api_vs_indexes:
        return _api_vs_indexes[index_name]
    if _api_vsc is None:
        from databricks.vector_search.client import VectorSearchClient
        ws = get_workspace_client()
        client_id = os.environ.get("DATABRICKS_CLIENT_ID")
        client_secret = os.environ.get("DATABRICKS_CLIENT_SECRET")
        if client_id and client_secret:
            _api_vsc = VectorSearchClient(
                workspace_url=ws.config.host,
                service_principal_client_id=client_id,
                service_principal_client_secret=client_secret,
            )
        else:
            _token = os.environ.get("DATABRICKS_TOKEN")
            if not _token:
                headers = ws.config.authenticate()
                _token = headers.get("Authorization", "").removeprefix("Bearer ")
            _api_vsc = VectorSearchClient(workspace_url=ws.config.host, personal_access_token=_token)
    idx = _api_vsc.get_index(endpoint_name=VS_ENDPOINT, index_name=index_name)
    _api_vs_indexes[index_name] = idx
    return idx


class AgentChatRequest(BaseModel):
    message: str
    history: list = []
    mode: str = "quick"
    session_id: str = ""


VALID_AGENT_MODES = {"quick", "deep", "graphrag", "baseline"}


@app.post("/api/agent/chat")
async def agent_chat(req: AgentChatRequest):
    t0 = time.time()
    from agent.guardrails import validate_input
    ok, err = validate_input(req.message)
    if not ok:
        raise HTTPException(400, detail=err)
    try:
        from agent.metadata_agent import run_metadata_agent
    except ImportError as e:
        raise HTTPException(503, detail=f"Agent not available: {e}")
    mode = req.mode if req.mode in VALID_AGENT_MODES else "quick"
    try:
        result = await run_metadata_agent(req.message, history=req.history, mode=mode, session_id=req.session_id or None)
        if isinstance(result, dict):
            result["elapsed_ms"] = int((time.time() - t0) * 1000)
        return result
    except Exception as exc:
        msg = str(exc)
        if "REQUEST_LIMIT_EXCEEDED" in msg or "429" in msg or "RateLimitError" in msg:
            raise HTTPException(429, detail="Model rate limit exceeded. Try again shortly.") from exc
        logger.error("Metadata agent error: %s", exc)
        raise HTTPException(500, detail=f"Agent error: {msg}") from exc


# ---------------------------------------------------------------------------
# Plot generation from agent responses
# ---------------------------------------------------------------------------

class PlotRequest(BaseModel):
    content: str
    history: list = []


@app.post("/api/agent/plot")
def agent_plot(req: PlotRequest):
    """Generate a chart specification from an agent response."""
    if not req.content:
        return {"no_data": True, "reason": "No content provided"}
    try:
        from agent.metadata_agent import create_plot_spec
        spec = create_plot_spec(req.content, req.history)
        return spec
    except Exception as e:
        logger.error("Plot agent error: %s", e, exc_info=True)
        return {"no_data": True, "reason": str(e)}


# ---------------------------------------------------------------------------
# Task-based deep analysis (background task + polling, avoids HTTP timeout)
# ---------------------------------------------------------------------------

_deep_tasks: dict[str, dict] = {}


@app.post("/api/agent/deep/submit")
def agent_deep_submit(req: AgentChatRequest):
    """Submit a deep analysis (graphrag/baseline) as a background task.

    Returns {"task_id": "..."} immediately. Poll GET /api/agent/deep/task/{task_id}
    for progress and results.
    """
    from agent.guardrails import validate_input
    ok, err = validate_input(req.message)
    if not ok:
        raise HTTPException(400, detail=err)
    mode = req.mode if req.mode in ("graphrag", "baseline") else "graphrag"
    try:
        from agent.deep_analysis import run_deep_analysis_streaming
    except ImportError as e:
        raise HTTPException(503, detail=f"Deep analysis agent not available: {e}")

    task_id = str(_uuid.uuid4())[:12]
    _deep_tasks[task_id] = {"status": "running", "stage": "starting", "message": "", "steps": [], "elapsed_ms": 0, "created": time.time()}

    progress_q, cancel_event = run_deep_analysis_streaming(req.message, mode=mode, history=req.history, session_id=req.session_id or None)

    _DEEP_WALL_TIMEOUT = 300  # 5-minute absolute max (new pipeline typically finishes in ~90s)

    def _monitor():
        wall_deadline = time.time() + _DEEP_WALL_TIMEOUT
        try:
            while True:
                if time.time() > wall_deadline:
                    cancel_event.set()
                    elapsed_s = int(time.time() - _deep_tasks[task_id]["created"])
                    _deep_tasks[task_id].update({
                        "status": "error",
                        "error": f"Analysis timed out after {elapsed_s}s. Try a simpler question.",
                        "elapsed_ms": elapsed_s * 1000,
                    })
                    return
                remaining = max(wall_deadline - time.time(), 1)
                try:
                    event = progress_q.get(timeout=min(remaining, 30))
                except queue.Empty:
                    continue
                if event.get("stage") == "done":
                    created = _deep_tasks[task_id]["created"]
                    prev_steps = _deep_tasks[task_id].get("steps", [])
                    _deep_tasks[task_id] = {
                        "status": "done",
                        "stage": "done",
                        "answer": event.get("answer", event.get("response", "")),
                        "tool_calls": event.get("tool_calls", []),
                        "mode": event.get("mode", mode),
                        "routing_trace": event.get("routing_trace"),
                        "graph_data": event.get("graph_data"),
                        "timing": event.get("timing"),
                        "intent": event.get("intent"),
                        "steps": prev_steps,
                        "created": created,
                        "elapsed_ms": int((time.time() - created) * 1000),
                    }
                    return
                if event.get("stage") == "error":
                    _deep_tasks[task_id] = {
                        **_deep_tasks[task_id],
                        "status": "error",
                        "error": event.get("message", "Unknown error"),
                    }
                    return
                stage = event.get("stage", "running")
                msg = event.get("message", "")
                _deep_tasks[task_id]["stage"] = stage
                _deep_tasks[task_id]["message"] = msg
                _deep_tasks[task_id].setdefault("steps", []).append({
                    "stage": stage, "message": msg, "ts": time.time(),
                })
                _deep_tasks[task_id]["elapsed_ms"] = int((time.time() - _deep_tasks[task_id]["created"]) * 1000)
        except Exception as e:
            logger.error("Deep task monitor error: %s", e, exc_info=True)
            _deep_tasks[task_id] = {
                **_deep_tasks[task_id],
                "status": "error",
                "error": str(e),
            }

    _spawn_with_obo(_monitor)

    cutoff = time.time() - 600
    for tid in list(_deep_tasks):
        if _deep_tasks.get(tid, {}).get("created", 0) < cutoff:
            _deep_tasks.pop(tid, None)

    return {"task_id": task_id}


@app.post("/api/agent/deep/compare")
def agent_deep_compare(req: AgentChatRequest):
    """Run with-graph and without-graph deep analysis in parallel for graph evaluation."""
    from agent.guardrails import validate_input
    ok, err = validate_input(req.message)
    if not ok:
        raise HTTPException(400, detail=err)
    try:
        from agent.deep_analysis import run_deep_analysis_compare
    except ImportError as e:
        raise HTTPException(503, detail=f"Deep analysis agent not available: {e}")

    task_id = str(_uuid.uuid4())[:12]
    _deep_tasks[task_id] = {"status": "running", "stage": "starting", "created": time.time()}
    progress_q = queue.Queue()

    def _run():
        try:
            result = run_deep_analysis_compare(
                req.message, history=req.history,
                session_id=req.session_id or None, progress_queue=progress_q)
            _deep_tasks[task_id] = {
                "status": "done", "stage": "done",
                "result": result, "created": _deep_tasks[task_id]["created"],
                "elapsed_ms": int((time.time() - _deep_tasks[task_id]["created"]) * 1000),
            }
        except Exception as exc:
            logger.exception("Deep compare failed")
            _deep_tasks[task_id] = {
                **_deep_tasks[task_id], "status": "error", "error": str(exc)}

    def _monitor():
        while _deep_tasks[task_id]["status"] == "running":
            try:
                event = progress_q.get(timeout=60)
                _deep_tasks[task_id]["stage"] = event.get("stage", _deep_tasks[task_id].get("stage"))
            except Exception:
                break

    _spawn_with_obo(_run)
    _spawn_with_obo(_monitor)
    return {"task_id": task_id}


@app.get("/api/agent/deep/task/{task_id}")
def agent_deep_poll(task_id: str):
    """Poll a deep analysis task for status/progress/result."""
    cutoff = time.time() - 600
    for tid in list(_deep_tasks):
        if tid != task_id and _deep_tasks.get(tid, {}).get("created", 0) < cutoff:
            _deep_tasks.pop(tid, None)
    task = _deep_tasks.get(task_id)
    if not task:
        raise HTTPException(404, detail="Task not found")
    return task


# ---------------------------------------------------------------------------
# SSE streaming deep analysis (LangGraph-based, replaces submit/poll for new UI)
# ---------------------------------------------------------------------------

_DEEP_STREAM_TIMEOUT = 300  # 5-minute wall-clock max for SSE stream


@app.post("/api/agent/deep/stream")
async def agent_deep_stream(req: AgentChatRequest, request: Request):
    """SSE endpoint: streams stage progress, token-level output, and final result.

    Event types:
      event: stage     -- {"stage": "...", "message": "..."}
      event: progress  -- {"stage": "gathering", "message": "Step 2/7: ..."}
      event: token     -- {"content": "partial text"}
      event: done      -- {"answer": "...", "tool_calls": [...], "graph_data": {...}, ...}
      event: error     -- {"message": "..."}
    """
    from agent.guardrails import validate_input, sanitize_output
    ok, err = validate_input(req.message)
    if not ok:
        raise HTTPException(400, detail=err)

    mode = req.mode if req.mode in ("graphrag", "baseline") else "graphrag"

    try:
        from agent.deep_analysis_graph import get_graph, NODE_STAGE_MAP
    except ImportError as e:
        raise HTTPException(503, detail=f"Deep analysis graph not available: {e}")

    def _sse(event_type: str, data: dict) -> str:
        return f"event: {event_type}\ndata: {json.dumps(data, default=str)}\n\n"

    async def event_generator():
        # Fix #1: ensure MLflow context is set in the async worker thread
        try:
            from agent.tracing import ensure_mlflow_context
            ensure_mlflow_context()
        except Exception:
            pass

        graph = get_graph()
        initial_state = {
            "query": req.message,
            "history": req.history or [],
            "session_id": req.session_id or "",
            "mode": mode,
        }

        t_start = time.time()
        deadline = t_start + _DEEP_STREAM_TIMEOUT
        answer_tokens: list[str] = []
        root_run_id: str | None = None
        in_analyze_node = False

        try:
            async for event in graph.astream_events(initial_state, version="v2"):
                # Fix #3: wall-clock timeout check
                if time.time() > deadline:
                    elapsed_s = int(time.time() - t_start)
                    logger.error("SSE deep stream timed out after %ds", elapsed_s)
                    yield _sse("error", {"message": f"Analysis timed out after {elapsed_s}s. Try a simpler question."})
                    return

                # Fix #5: abort if client disconnected
                if await request.is_disconnected():
                    logger.info("SSE client disconnected, aborting stream")
                    return

                kind = event["event"]
                name = event.get("name", "")

                # Fix #2: capture root run_id from the first LangGraph chain start
                if kind == "on_chain_start" and name == "LangGraph" and root_run_id is None:
                    root_run_id = event.get("run_id")

                if kind == "on_chain_start" and name in NODE_STAGE_MAP:
                    yield _sse("stage", NODE_STAGE_MAP[name])
                    if name == "analyze":
                        in_analyze_node = True

                elif kind == "on_custom_event" and name == "progress":
                    yield _sse("progress", event["data"])

                elif kind == "on_chat_model_stream" and in_analyze_node:
                    chunk = event.get("data", {}).get("chunk")
                    if chunk:
                        content = getattr(chunk, "content", "") or ""
                        if content:
                            answer_tokens.append(content)
                            yield _sse("token", {"content": content})

                elif kind == "on_chain_end" and name == "LangGraph":
                    output = event.get("data", {}).get("output", {})
                    final_answer = "".join(answer_tokens) if answer_tokens else output.get("answer", "")
                    final_answer = sanitize_output(final_answer)
                    elapsed_ms = int((time.time() - t_start) * 1000)

                    timing = output.get("timing") or {}
                    yield _sse("done", {
                        "answer": final_answer,
                        "tool_calls": output.get("tool_calls", []),
                        "graph_data": output.get("graph_data"),
                        "timing": timing,
                        "token_usage": timing.get("token_usage"),
                        "mode": output.get("mode", mode),
                        "intent": output.get("intent_type"),
                        "trace_id": root_run_id,
                        "elapsed_ms": elapsed_ms,
                    })

        except Exception as e:
            logger.error("SSE deep stream error: %s", e, exc_info=True)
            yield _sse("error", {"message": str(e)})

    return StreamingResponse(event_generator(), media_type="text/event-stream")


@app.get("/api/agent/stats")
def agent_stats():
    """Summary statistics for the agent landing page."""
    stats = {"lakebase_connected": pg_configured()}
    try:
        rows = execute_sql(f"SELECT COUNT(*) AS cnt FROM {fq('table_knowledge_base')}")
        stats["tables_profiled"] = rows[0]["cnt"] if rows else 0
    except Exception:
        stats["tables_profiled"] = 0
    try:
        rows = execute_sql(f"SELECT COUNT(DISTINCT entity_type) AS cnt FROM {fq('ontology_entities')}")
        stats["entity_types"] = rows[0]["cnt"] if rows else 0
    except Exception:
        stats["entity_types"] = 0
    try:
        rows = execute_sql(f"SELECT COUNT(*) AS cnt FROM {fq('fk_predictions')} WHERE final_confidence >= 0.5")
        stats["fk_predictions"] = rows[0]["cnt"] if rows else 0
    except Exception:
        stats["fk_predictions"] = 0
    try:
        rows = execute_sql(f"SELECT COUNT(*) AS cnt FROM {fq('metric_view_definitions')} WHERE status IN ('validated','applied')")
        stats["metric_views"] = rows[0]["cnt"] if rows else 0
    except Exception:
        stats["metric_views"] = 0
    try:
        rows = execute_sql(f"SELECT doc_type, COUNT(*) AS cnt FROM {fq('metadata_documents')} GROUP BY doc_type")
        stats["vs_documents"] = sum(int(r["cnt"]) for r in rows) if rows else 0
        stats["vs_by_type"] = {r["doc_type"]: int(r["cnt"]) for r in rows} if rows else {}
    except Exception as e:
        logger.warning("metadata_documents query failed in agent_stats: %s", e)
        stats["vs_documents"] = 0
        stats["vs_by_type"] = {}
    if stats["vs_documents"] == 0:
        try:
            ws = get_workspace_client()
            vs_index_name = f"{out_catalog()}.{out_schema()}.{VS_INDEX_SUFFIX}"
            idx = ws.vector_search_indexes.get_index(vs_index_name)
            if idx.status and hasattr(idx.status, "indexed_row_count"):
                count = idx.status.indexed_row_count or 0
                if count > 0:
                    stats["vs_documents"] = count
                    stats["vs_source"] = "index"
        except Exception:
            pass
    return stats


@app.get("/api/agent/suggestions")
def agent_suggestions():
    """Context-aware suggestion chips."""
    suggestions = [
        {"label": "What tables exist in my catalog?", "query": "What tables exist in my catalog?"},
        {"label": "Show me the data quality summary", "query": "Show me the data quality summary for all tables"},
    ]
    try:
        ents = execute_sql(f"SELECT COUNT(*) AS cnt FROM {fq('ontology_entities')}")
        if ents and ents[0]["cnt"] and int(ents[0]["cnt"]) > 0:
            suggestions.append({"label": "What entity types were discovered?", "query": "What entity types were discovered and which tables do they map to?"})
    except Exception:
        pass
    try:
        fks = execute_sql(f"SELECT COUNT(*) AS cnt FROM {fq('fk_predictions')} WHERE final_confidence >= 0.5")
        if fks and fks[0]["cnt"] and int(fks[0]["cnt"]) > 0:
            suggestions.append({"label": "How are my tables related?", "query": "Show me the foreign key relationships between tables"})
    except Exception:
        pass
    try:
        mvs = execute_sql(f"SELECT COUNT(*) AS cnt FROM {fq('metric_view_definitions')} WHERE status IN ('validated','applied')")
        if mvs and mvs[0]["cnt"] and int(mvs[0]["cnt"]) > 0:
            suggestions.append({"label": "What metric views are available?", "query": "List all available metric views with their source tables and measures"})
    except Exception:
        pass
    suggestions.append({"label": "Which columns contain PII or PHI?", "query": "Which columns contain PII or PHI data?"})
    return suggestions


@app.get("/api/agent/domain-stats")
def agent_domain_stats():
    """Domain-level breakdowns for the agent stats panel."""
    result = {}
    try:
        rows = execute_sql(f"SELECT domain, COUNT(*) AS cnt FROM {fq('table_knowledge_base')} GROUP BY domain ORDER BY cnt DESC LIMIT 20")
        result["tables_by_domain"] = [{"domain": r.get("domain", "unknown"), "count": int(r["cnt"])} for r in rows] if rows else []
    except Exception:
        result["tables_by_domain"] = []
    try:
        rows = execute_sql(f"SELECT entity_type, COUNT(*) AS cnt FROM {fq('ontology_entities')} GROUP BY entity_type ORDER BY cnt DESC LIMIT 20")
        result["entities_by_type"] = [{"type": r.get("entity_type", "unknown"), "count": int(r["cnt"])} for r in rows] if rows else []
    except Exception:
        result["entities_by_type"] = []
    try:
        rows = execute_sql(f"""
            SELECT t.domain, COUNT(*) AS cnt
            FROM {fq('fk_predictions')} f
            JOIN {fq('table_knowledge_base')} t ON f.src_table = t.table_name
            WHERE f.final_confidence >= 0.5
            GROUP BY t.domain ORDER BY cnt DESC LIMIT 15
        """)
        result["fk_by_domain"] = [{"domain": r.get("domain", "unknown"), "count": int(r["cnt"])} for r in rows] if rows else []
    except Exception:
        result["fk_by_domain"] = []
    return result


# ---------------------------------------------------------------------------
# Vector Search endpoints
# ---------------------------------------------------------------------------


class VectorSearchRequest(BaseModel):
    query: str
    doc_type: Optional[str] = None
    num_results: int = 5
    query_type: str = "ANN"


@app.get("/api/vector/status")
def vector_status():
    """Get VS endpoint and index status + document counts."""
    vs_index_name = f"{out_catalog()}.{out_schema()}.{VS_INDEX_SUFFIX}"
    result: dict = {"endpoint_name": VS_ENDPOINT, "index_name": vs_index_name}
    try:
        ws = get_workspace_client()
        ep = ws.vector_search_endpoints.get_endpoint(VS_ENDPOINT)
        result["endpoint_state"] = ep.endpoint_status.state.value if ep.endpoint_status else "UNKNOWN"
    except Exception as e:
        err = str(e)
        logger.warning("VS endpoint check failed for '%s': %s", VS_ENDPOINT, err)
        if "RESOURCE_DOES_NOT_EXIST" in err or "does not exist" in err.lower() or "not found" in err.lower():
            result["endpoint_state"] = "NOT_FOUND"
        else:
            result["endpoint_state"] = "ERROR"
        result["endpoint_error"] = err
    try:
        ws = get_workspace_client()
        idx = ws.vector_search_indexes.get_index(vs_index_name)
        result["index_status"] = str(idx.status) if idx.status else "UNKNOWN"
    except Exception as e:
        err = str(e)
        if "RESOURCE_DOES_NOT_EXIST" in err or "does not exist" in err.lower() or "not found" in err.lower():
            result["index_status"] = "NOT_FOUND"
        else:
            result["index_status"] = "ERROR"
        result["index_error"] = err
    try:
        rows = execute_sql(f"SELECT doc_type, COUNT(*) AS cnt FROM {fq('metadata_documents')} GROUP BY doc_type ORDER BY cnt DESC")
        result["doc_counts"] = {r["doc_type"]: int(r["cnt"]) for r in rows} if rows else {}
        result["total_documents"] = sum(result["doc_counts"].values())
    except Exception:
        result["doc_counts"] = {}
        result["total_documents"] = 0
    return result


@app.post("/api/vector/search")
def vector_search(req: VectorSearchRequest):
    """Execute a similarity search against the metadata VS index."""
    vs_index_name = f"{out_catalog()}.{out_schema()}.{VS_INDEX_SUFFIX}"
    try:
        index = _get_api_vs_index(vs_index_name)
        kwargs = dict(
            query_text=req.query,
            columns=["doc_id", "doc_type", "content", "table_name", "domain", "entity_type", "confidence_score"],
            num_results=min(max(req.num_results, 1), 20),
        )
        if req.doc_type:
            kwargs["filters"] = {"doc_type": req.doc_type}
        if req.query_type == "HYBRID":
            kwargs["query_type"] = "HYBRID"
        results = index.similarity_search(**kwargs)
        matches = []
        cols = results.get("manifest", {}).get("columns", [])
        col_names = [c.get("name", f"col{i}") for i, c in enumerate(cols)] if cols else []
        for row in results.get("result", {}).get("data_array", []):
            if col_names:
                matches.append(dict(zip(col_names, row)))
            else:
                matches.append({"data": row})
        return {"matches": matches, "count": len(matches), "query_type": req.query_type}
    except Exception as e:
        raise HTTPException(500, detail=f"Vector search failed: {e}")


@app.post("/api/vector/sync")
def vector_sync():
    """Trigger an incremental rebuild of metadata_documents + VS index sync.

    If the build_vector_index job is configured, triggers it on serverless
    compute (incremental=true). Falls back to a bare sync_index() call when
    the job ID is not available.
    """
    job_id = _KNOWN_JOB_IDS.get("build_vector_index")
    if job_id:
        try:
            ws = get_workspace_client()
            run = ws.jobs.run_now(
                job_id=job_id,
                job_parameters={"incremental": "true",
                                "catalog_name": out_catalog(), "schema_name": out_schema()},
            )
            with _job_list_lock:
                _job_list_cache.clear()
            return {"status": "job_triggered", "run_id": run.run_id}
        except Exception as e:
            logger.error("build_vector_index run_now failed: %s", e)
            raise HTTPException(500, detail=f"Failed to trigger vector index build job: {e}")

    vs_index_name = f"{out_catalog()}.{out_schema()}.{VS_INDEX_SUFFIX}"
    try:
        ws = get_workspace_client()
        ws.vector_search_indexes.sync_index(index_name=vs_index_name)
        return {"status": "sync_triggered", "index": vs_index_name}
    except Exception as e:
        raise HTTPException(500, detail=f"Sync failed: {e}")


# ---------------------------------------------------------------------------
# Metric View -> Vector Store sync
# ---------------------------------------------------------------------------

_mv_sync_tasks: dict[str, dict] = {}

def _mv_sync_worker(task_id: str):
    """MERGE 3-tier metric view docs, sweep stale, trigger VS sync."""
    docs = fq("metadata_documents")
    defs = fq("metric_view_definitions")
    kb = fq("table_knowledge_base")

    null_cols = (
        "CAST(NULL AS STRING) AS catalog_name, CAST(NULL AS STRING) AS schema_name, "
        "p.source_table AS table_name, kb.domain AS domain, kb.subdomain AS subdomain, "
        "CAST(NULL AS STRING) AS entity_type, CAST(NULL AS BOOLEAN) AS has_pii, "
        "CAST(NULL AS BOOLEAN) AS has_phi, CAST(NULL AS STRING) AS security_level, "
        "CAST(NULL AS STRING) AS data_type, CAST(NULL AS FLOAT) AS confidence_score, "
        "current_timestamp() AS updated_at"
    )
    join_clause = f"FROM mv_base p LEFT JOIN {kb} kb ON p.source_table = kb.table_name"

    union_src = (
        f"WITH mv_base AS ("
        f"  SELECT m.definition_id, m.metric_view_name, m.source_table, m.source_questions,"
        f"    CONCAT(COALESCE(m.deployed_catalog, '{out_catalog()}'), '.', COALESCE(m.deployed_schema, '{out_schema()}'), '.', m.metric_view_name) AS mv_fqn,"
        f"    FROM_JSON(m.json_definition, 'STRUCT<comment:STRING>').comment AS mv_comment,"
        f"    FROM_JSON(m.json_definition, 'STRUCT<filter:STRING>').filter AS mv_filter,"
        f"    CONCAT_WS('\\n', TRANSFORM("
        f"      FROM_JSON(m.json_definition, 'STRUCT<measures:ARRAY<STRUCT<name:STRING,expr:STRING,comment:STRING,synonyms:ARRAY<STRING>,format:STRUCT<type:STRING,currency_code:STRING>>>>').measures,"
        f"      x -> CONCAT('- ', x.name, ': ', COALESCE(x.comment, ''), ' [', COALESCE(x.expr, ''), ']',"
        f"        CASE WHEN x.format IS NOT NULL THEN CONCAT(' (', x.format.type, COALESCE(CONCAT(' ', x.format.currency_code), ''), ')') ELSE '' END,"
        f"        CASE WHEN x.synonyms IS NOT NULL THEN CONCAT(' (aka: ', ARRAY_JOIN(x.synonyms, ', '), ')') ELSE '' END)"
        f"    )) AS measure_lines,"
        f"    CONCAT_WS('\\n', TRANSFORM("
        f"      FROM_JSON(m.json_definition, 'STRUCT<dimensions:ARRAY<STRUCT<name:STRING,expr:STRING,comment:STRING,synonyms:ARRAY<STRING>>>>').dimensions,"
        f"      x -> CONCAT('- ', x.name, ': ', COALESCE(x.comment, ''), ' [', COALESCE(x.expr, ''), ']',"
        f"        CASE WHEN x.synonyms IS NOT NULL THEN CONCAT(' (aka: ', ARRAY_JOIN(x.synonyms, ', '), ')') ELSE '' END)"
        f"    )) AS dimension_lines,"
        f"    CONCAT_WS('\\n', TRANSFORM("
        f"      FROM_JSON(m.json_definition, 'STRUCT<joins:ARRAY<STRUCT<name:STRING,source:STRING,on:STRING>>>').joins,"
        f"      x -> CONCAT('- ', x.name, ': ', COALESCE(x.source, ''), ' ON ', COALESCE(x.on, ''))"
        f"    )) AS join_lines,"
        f"    COALESCE(CONCAT('Keywords: ', ARRAY_JOIN(ARRAY_UNION("
        f"      FLATTEN(TRANSFORM(FROM_JSON(m.json_definition, 'STRUCT<measures:ARRAY<STRUCT<synonyms:ARRAY<STRING>>>>').measures, x -> COALESCE(x.synonyms, ARRAY()))),"
        f"      FLATTEN(TRANSFORM(FROM_JSON(m.json_definition, 'STRUCT<dimensions:ARRAY<STRUCT<synonyms:ARRAY<STRING>>>>').dimensions, x -> COALESCE(x.synonyms, ARRAY())))"
        f"    ), ', ')), '') AS all_synonyms_line"
        f"  FROM {defs} m WHERE m.status = 'applied'"
        f") "
        f"SELECT CONCAT('metric_view_summary::', p.definition_id) AS doc_id, 'metric_view_summary' AS doc_type, p.definition_id AS node_id, "
        f"  CONCAT(p.mv_fqn, '\\n', COALESCE(p.mv_comment, ''), '\\n', 'Domain: ', COALESCE(kb.domain, ''), ' / ', COALESCE(kb.subdomain, ''), '\\n', "
        f"  'Source: ', COALESCE(p.source_table, ''), '\\n', 'Questions: ', COALESCE(p.source_questions, ''), '\\n', COALESCE(p.all_synonyms_line, '')) AS content, "
        f"  {null_cols} {join_clause} "
        f"UNION ALL "
        f"SELECT CONCAT('metric_view_measures::', p.definition_id) AS doc_id, 'metric_view_measures' AS doc_type, p.definition_id AS node_id, "
        f"  CONCAT(p.mv_fqn, '\\nMeasures:\\n', COALESCE(p.measure_lines, '(none)'), '\\n', COALESCE(p.all_synonyms_line, '')) AS content, "
        f"  {null_cols} {join_clause} "
        f"UNION ALL "
        f"SELECT CONCAT('metric_view_schema::', p.definition_id) AS doc_id, 'metric_view_schema' AS doc_type, p.definition_id AS node_id, "
        f"  CONCAT(p.mv_fqn, '\\nDimensions:\\n', COALESCE(p.dimension_lines, '(none)'), '\\nJoins:\\n', COALESCE(p.join_lines, '(none)'), "
        f"  '\\nFilter: ', COALESCE(p.mv_filter, '(none)')) AS content, "
        f"  {null_cols} {join_clause}"
    )

    merge_sql = (
        f"MERGE INTO {docs} AS tgt USING ({union_src}) AS src "
        f"ON tgt.doc_id = src.doc_id "
        f"WHEN MATCHED AND (COALESCE(tgt.content, '') != COALESCE(src.content, '') "
        f"OR COALESCE(tgt.doc_type, '') != COALESCE(src.doc_type, '')) THEN UPDATE SET * "
        f"WHEN NOT MATCHED THEN INSERT *"
    )

    try:
        execute_sql(merge_sql, timeout=120)

        # Sweep legacy single-doc entries
        execute_sql(f"DELETE FROM {docs} WHERE doc_type = 'metric_view'", timeout=30)

        # Sweep orphaned tier docs
        valid_ids = f"SELECT definition_id FROM {defs} WHERE status = 'applied'"
        for dt in ("metric_view_summary", "metric_view_measures", "metric_view_schema"):
            execute_sql(
                f"DELETE FROM {docs} WHERE doc_type = '{dt}' AND node_id NOT IN ({valid_ids})",
                timeout=30,
            )

        # Count what we wrote
        rows = execute_sql(
            f"SELECT doc_type, COUNT(*) AS cnt FROM {docs} "
            f"WHERE doc_type IN ('metric_view_summary', 'metric_view_measures', 'metric_view_schema') "
            f"GROUP BY doc_type",
            timeout=15,
        )
        counts = {r["doc_type"]: int(r["cnt"]) for r in rows} if rows else {}

        # Trigger VS index sync (needs user's OBO token for permission)
        vs_index_name = f"{out_catalog()}.{out_schema()}.{VS_INDEX_SUFFIX}"
        try:
            ws = _get_effective_client()
            ws.vector_search_indexes.sync_index(index_name=vs_index_name)
        except Exception as sync_err:
            logger.warning("VS sync after MV merge failed: %s", sync_err)

        _mv_sync_tasks[task_id] = {
            "status": "done",
            "docs_by_type": counts,
            "docs_total": sum(counts.values()),
        }
    except Exception as exc:
        logger.exception("Metric view vector sync failed")
        _mv_sync_tasks[task_id] = {"status": "error", "error": str(exc)}


@app.post("/api/vector/sync-metric-views")
def sync_metric_views():
    """MERGE metric view docs into metadata_documents and trigger VS sync."""
    task_id = str(_uuid.uuid4())[:12]
    _mv_sync_tasks[task_id] = {"status": "running"}
    _spawn_with_obo(_mv_sync_worker, args=(task_id,))
    return {"task_id": task_id}


@app.get("/api/vector/sync-metric-views/{task_id}")
def sync_metric_views_status(task_id: str):
    task = _mv_sync_tasks.get(task_id)
    if not task:
        raise HTTPException(404, detail="Task not found")
    return task


# ---------------------------------------------------------------------------
# Semantic Graph sync
# ---------------------------------------------------------------------------

_sg_sync_tasks: dict[str, dict] = {}

def _sg_sync_worker(task_id: str):
    """Build/refresh the semantic knowledge graph from metric view definitions."""
    cfg_nodes = fq("semantic_nodes")
    cfg_edges = fq("semantic_edges")
    cfg_defs = fq("metric_view_definitions")
    cfg_kb = fq("table_knowledge_base")
    cfg_gn = fq("graph_nodes")

    try:
        # Create tables
        execute_sql(f"""
            CREATE TABLE IF NOT EXISTS {cfg_nodes} (
                node_id STRING NOT NULL, node_type STRING, definition_id STRING,
                name STRING, display_name STRING, expr STRING, comment STRING,
                source_table STRING, status STRING, deployed_fqn STRING,
                filter_expr STRING, synonyms STRING, format_spec STRING,
                window_spec STRING, domain STRING, subdomain STRING,
                graph_node_id STRING, created_at TIMESTAMP, updated_at TIMESTAMP
            ) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
        """, timeout=30)
        execute_sql(f"""
            CREATE TABLE IF NOT EXISTS {cfg_edges} (
                edge_id STRING NOT NULL, src STRING, dst STRING,
                relationship STRING, direction STRING, weight DOUBLE,
                properties STRING, created_at TIMESTAMP, updated_at TIMESTAMP
            ) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
        """, timeout=30)

        # Read definitions
        rows = execute_sql(
            f"SELECT definition_id, metric_view_name, source_table, json_definition, "
            f"status, deployed_catalog, deployed_schema "
            f"FROM {cfg_defs} WHERE status = 'applied'",
            timeout=30,
        )
        if not rows:
            # No active definitions -- sweep all definition-owned nodes/edges
            execute_sql(
                f"DELETE FROM {cfg_nodes} WHERE definition_id IS NOT NULL",
                timeout=30,
            )
            execute_sql(
                f"DELETE FROM {cfg_edges} WHERE src NOT IN (SELECT node_id FROM {cfg_nodes}) "
                f"OR dst NOT IN (SELECT node_id FROM {cfg_nodes})",
                timeout=30,
            )
            _sg_sync_tasks[task_id] = {"status": "done", "nodes": 0, "edges": 0}
            return

        # Load domain info
        try:
            kb_rows = execute_sql(f"SELECT table_name, domain, subdomain FROM {cfg_kb}", timeout=15)
            domains = {r["table_name"]: (r["domain"], r["subdomain"]) for r in kb_rows} if kb_rows else {}
        except Exception:
            domains = {}

        # Load graph_nodes for cross-reference
        try:
            gn_rows = execute_sql(f"SELECT id, table_name FROM {cfg_gn} WHERE node_type = 'table'", timeout=15)
            gn_map = {r["table_name"]: r["id"] for r in gn_rows} if gn_rows else {}
        except Exception:
            gn_map = {}

        import re as _re
        _alias_re = _re.compile(r"(?<![.\w])(\w+)\.(\w+)(?!\w)")
        now_str = "current_timestamp()"
        all_nodes = []
        all_edges = []
        valid_def_ids = set()

        for r in rows:
            defn = json.loads(r["json_definition"]) if isinstance(r["json_definition"], str) else r["json_definition"]
            did = r["definition_id"]
            valid_def_ids.add(did)
            mv_name = defn.get("name", "") or r.get("metric_view_name", "")
            source = defn.get("source", "")
            dom, subdom = domains.get(source, (None, None))
            deployed_fqn = None
            if r.get("deployed_catalog") and r.get("deployed_schema"):
                deployed_fqn = f"{r['deployed_catalog']}.{r['deployed_schema']}.{mv_name}"

            mv_nid = f"metric_view::{did}::{mv_name}"
            all_nodes.append((mv_nid, "metric_view", did, mv_name, None, None,
                              defn.get("comment"), source, r["status"], deployed_fqn,
                              defn.get("filter"), None, None, None, dom, subdom, None))

            src_nid = f"source_table::{source}"
            all_nodes.append((src_nid, "source_table", None, source, None, None,
                              None, None, None, None, None, None, None, None,
                              dom, subdom, gn_map.get(source)))

            all_edges.append((f"{mv_nid}::{src_nid}::sourced_from", mv_nid, src_nid,
                              "sourced_from", "directed", None, None))

            alias_map = {"source": source}

            def walk_joins(joins, parent_fqn, parent_alias):
                for j in joins:
                    j_source = j.get("source", "")
                    j_alias = j.get("name", j_source.split(".")[-1] if j_source else "")
                    alias_map[j_alias] = j_source
                    j_nid = f"source_table::{j_source}"
                    j_dom, j_subdom = domains.get(j_source, (None, None))
                    all_nodes.append((j_nid, "source_table", None, j_source, None, None,
                                      None, None, None, None, None, None, None, None,
                                      j_dom, j_subdom, gn_map.get(j_source)))
                    p_nid = f"source_table::{parent_fqn}"
                    props = json.dumps({"join_expression": j.get("on", ""), "join_type": j.get("type", "LEFT")})
                    all_edges.append((f"{p_nid}::{j_nid}::joins_to", p_nid, j_nid,
                                      "joins_to", "directed", None, props))
                    if j.get("joins"):
                        walk_joins(j["joins"], j_source, j_alias)

            walk_joins(defn.get("joins", []), source, "source")

            def resolve_provides(expr, target_nid):
                if not expr:
                    return
                resolved = set()
                for alias, col in _alias_re.findall(expr):
                    t = alias_map.get(alias)
                    if t:
                        resolved.add(t)
                if resolved:
                    for t in resolved:
                        eid = f"source_table::{t}::{target_nid}::provides"
                        all_edges.append((eid, f"source_table::{t}", target_nid,
                                          "provides", "directed", 1.0, None))
                else:
                    eid = f"source_table::{source}::{target_nid}::provides"
                    all_edges.append((eid, f"source_table::{source}", target_nid,
                                      "provides", "directed", 0.7, None))

            for m in defn.get("measures", []):
                m_nid = f"measure::{did}::{m['name']}"
                syns = json.dumps(m["synonyms"]) if m.get("synonyms") else None
                fmt = json.dumps(m["format"]) if m.get("format") else None
                win = json.dumps(m["window"]) if m.get("window") else None
                all_nodes.append((m_nid, "measure", did, m["name"], m.get("display_name"),
                                  m.get("expr"), m.get("comment"), None, None, None, None,
                                  syns, fmt, win, None, None, None))
                all_edges.append((f"{mv_nid}::{m_nid}::has_measure", mv_nid, m_nid,
                                  "has_measure", "directed", None, None))
                resolve_provides(m.get("expr", ""), m_nid)

            for d in defn.get("dimensions", []):
                d_nid = f"dimension::{did}::{d['name']}"
                syns = json.dumps(d["synonyms"]) if d.get("synonyms") else None
                all_nodes.append((d_nid, "dimension", did, d["name"], d.get("display_name"),
                                  d.get("expr"), d.get("comment"), None, None, None, None,
                                  syns, None, None, None, None, None))
                all_edges.append((f"{mv_nid}::{d_nid}::has_dimension", mv_nid, d_nid,
                                  "has_dimension", "directed", None, None))
                resolve_provides(d.get("expr", ""), d_nid)

        # Inter-view: shared_source
        mv_table_map = {}
        for e in all_edges:
            if e[3] in ("sourced_from", "joins_to"):
                for n in all_nodes:
                    if n[0] == e[1] and n[1] == "metric_view":
                        mv_table_map.setdefault(n[0], set()).add(e[2])
        mv_list = list(mv_table_map.keys())
        for i, a in enumerate(mv_list):
            for b in mv_list[i + 1:]:
                if mv_table_map[a] & mv_table_map[b]:
                    all_edges.append((f"{a}::{b}::shared_source", a, b,
                                      "shared_source", "undirected", None, None))

        # Inter-view: co_dimension
        dim_sigs = {}
        for n in all_nodes:
            if n[1] == "dimension":
                raw_expr = n[5] or ""
                norm = _alias_re.sub(lambda m: m.group(2), raw_expr).strip()
                sig = f"{n[3]}||{norm}"
                dim_sigs.setdefault(sig, []).append(n[0])
        for sig, nids in dim_sigs.items():
            if len(nids) < 2:
                continue
            for i, a in enumerate(nids):
                for b in nids[i + 1:]:
                    all_edges.append((f"{a}::{b}::co_dimension", a, b,
                                      "co_dimension", "undirected", None, None))

        # Dedup nodes and edges
        seen_n = {}
        for n in all_nodes:
            if n[0] not in seen_n or (n[2] and not seen_n[n[0]][2]):
                seen_n[n[0]] = n
        seen_e = {}
        for e in all_edges:
            seen_e[e[0]] = e

        # MERGE nodes via temp view SQL
        n_values = []
        for n in seen_n.values():
            vals = []
            for v in n:
                if v is None:
                    vals.append("NULL")
                elif isinstance(v, (int, float)):
                    vals.append(str(v))
                else:
                    vals.append("'" + str(v).replace("'", "''") + "'")
            n_values.append(f"({', '.join(vals)}, {now_str}, {now_str})")
        if n_values:
            n_col_list = [
                "node_id", "node_type", "definition_id", "name", "display_name", "expr", "comment",
                "source_table", "status", "deployed_fqn", "filter_expr", "synonyms", "format_spec",
                "window_spec", "domain", "subdomain", "graph_node_id", "created_at", "updated_at",
            ]
            n_cols_str = ", ".join(n_col_list)
            n_select_tpl = ", ".join(f"col{i+1} AS {c}" for i, c in enumerate(n_col_list))
            batch_sz = 200
            for idx in range(0, len(n_values), batch_sz):
                batch = n_values[idx:idx + batch_sz]
                execute_sql(
                    f"MERGE INTO {cfg_nodes} AS t "
                    f"USING (SELECT {n_select_tpl} FROM VALUES {', '.join(batch)}) AS s "
                    f"ON t.node_id = s.node_id "
                    f"WHEN MATCHED AND ("
                    f"  COALESCE(t.expr, '') != COALESCE(s.expr, '') "
                    f"  OR COALESCE(t.comment, '') != COALESCE(s.comment, '') "
                    f"  OR COALESCE(t.source_table, '') != COALESCE(s.source_table, '') "
                    f"  OR COALESCE(t.status, '') != COALESCE(s.status, '') "
                    f"  OR COALESCE(t.deployed_fqn, '') != COALESCE(s.deployed_fqn, '') "
                    f") THEN UPDATE SET * "
                    f"WHEN NOT MATCHED THEN INSERT *",
                    timeout=60,
                )

        # MERGE edges
        e_values = []
        for e in seen_e.values():
            vals = []
            for v in e:
                if v is None:
                    vals.append("NULL")
                elif isinstance(v, (int, float)):
                    vals.append(str(v))
                else:
                    vals.append("'" + str(v).replace("'", "''") + "'")
            e_values.append(f"({', '.join(vals)}, {now_str}, {now_str})")
        if e_values:
            e_col_list = ["edge_id", "src", "dst", "relationship", "direction", "weight", "properties", "created_at", "updated_at"]
            e_select_tpl = ", ".join(f"col{i+1} AS {c}" for i, c in enumerate(e_col_list))
            for idx in range(0, len(e_values), batch_sz):
                batch = e_values[idx:idx + batch_sz]
                execute_sql(
                    f"MERGE INTO {cfg_edges} AS t "
                    f"USING (SELECT {e_select_tpl} FROM VALUES {', '.join(batch)}) AS s "
                    f"ON t.edge_id = s.edge_id "
                    f"WHEN MATCHED THEN UPDATE SET * "
                    f"WHEN NOT MATCHED THEN INSERT *",
                    timeout=60,
                )

        # Sweep stale
        if valid_def_ids:
            id_list = ", ".join(f"'{d}'" for d in valid_def_ids)
            execute_sql(
                f"DELETE FROM {cfg_nodes} WHERE definition_id IS NOT NULL "
                f"AND definition_id NOT IN ({id_list})",
                timeout=30,
            )
            execute_sql(
                f"DELETE FROM {cfg_edges} WHERE src NOT IN (SELECT node_id FROM {cfg_nodes}) "
                f"OR dst NOT IN (SELECT node_id FROM {cfg_nodes})",
                timeout=30,
            )

        _sg_sync_tasks[task_id] = {
            "status": "done",
            "nodes": len(seen_n),
            "edges": len(seen_e),
        }
    except Exception as exc:
        logger.exception("Semantic graph sync failed")
        _sg_sync_tasks[task_id] = {"status": "error", "error": str(exc)}


def _trigger_sg_sync_if_idle():
    """Fire-and-forget semantic graph sync if none is currently running."""
    for t in _sg_sync_tasks.values():
        if t.get("status") == "running":
            return
    task_id = str(_uuid.uuid4())[:12]
    _sg_sync_tasks[task_id] = {"status": "running"}
    _spawn_with_obo(_sg_sync_worker, args=(task_id,))


@app.post("/api/semantic-graph/sync")
def sync_semantic_graph():
    """Build/refresh the semantic knowledge graph from metric view definitions."""
    task_id = str(_uuid.uuid4())[:12]
    _sg_sync_tasks[task_id] = {"status": "running"}
    _spawn_with_obo(_sg_sync_worker, args=(task_id,))
    return {"task_id": task_id}


@app.get("/api/semantic-graph/sync/{task_id}")
def sync_semantic_graph_status(task_id: str):
    task = _sg_sync_tasks.get(task_id)
    if not task:
        raise HTTPException(404, detail="Task not found")
    return task


# ---------------------------------------------------------------------------
# SQL Analyst Agent (Blind vs Enriched)
# ---------------------------------------------------------------------------

_analyst_tasks: dict[str, dict] = {}


@app.post("/api/analyst/chat")
def analyst_chat(req: dict):
    """Run the analyst agent in a single mode (blind or enriched)."""
    question = req.get("question", "")
    mode = req.get("mode", "enriched")
    history = req.get("history", [])
    if mode not in ("blind", "enriched"):
        raise HTTPException(400, detail="mode must be 'blind' or 'enriched'")
    from agent.guardrails import validate_input
    ok, err = validate_input(question)
    if not ok:
        raise HTTPException(400, detail=err)
    from agent.analyst_agent import run_analyst_single
    task_id = str(_uuid.uuid4())[:12]
    _analyst_tasks[task_id] = {"status": "running", "stage": f"{mode}_running", "created": time.time()}

    def _run():
        try:
            result = run_analyst_single(question, mode, history)
            _analyst_tasks[task_id] = {"status": "done", "result": result, "created": _analyst_tasks[task_id]["created"]}
        except Exception as exc:
            logger.exception("Analyst single-mode failed")
            _analyst_tasks[task_id] = {"status": "error", "error": str(exc), "created": _analyst_tasks[task_id]["created"]}

    _spawn_with_obo(_run)
    return {"task_id": task_id}


@app.post("/api/analyst/compare")
def analyst_compare(req: dict):
    """Run both blind and enriched analysts in parallel for side-by-side comparison."""
    question = req.get("question", "")
    from agent.guardrails import validate_input
    ok, err = validate_input(question)
    if not ok:
        raise HTTPException(400, detail=err)
    from agent.analyst_agent import run_analyst_compare
    import queue as _queue
    task_id = str(_uuid.uuid4())[:12]
    _analyst_tasks[task_id] = {"status": "running", "stage": "starting", "created": time.time()}
    progress_q = _queue.Queue()

    def _run():
        try:
            result = run_analyst_compare(question, progress_q)
            _analyst_tasks[task_id] = {"status": "done", "result": result, "created": _analyst_tasks[task_id]["created"]}
        except Exception as exc:
            logger.exception("Analyst compare failed")
            _analyst_tasks[task_id] = {"status": "error", "error": str(exc), "created": _analyst_tasks[task_id]["created"]}

    def _monitor():
        while True:
            try:
                event = progress_q.get(timeout=300)
                _analyst_tasks[task_id]["stage"] = event.get("stage", _analyst_tasks[task_id].get("stage"))
            except Exception:
                break
            if _analyst_tasks[task_id]["status"] in ("done", "error"):
                break

    _spawn_with_obo(_run)
    _spawn_with_obo(_monitor)
    return {"task_id": task_id}


@app.get("/api/analyst/task/{task_id}")
def analyst_task(task_id: str):
    """Poll analyst task status."""
    task = _analyst_tasks.get(task_id)
    if not task:
        raise HTTPException(404, detail="Task not found")
    if task["created"] < time.time() - 600:
        _analyst_tasks.pop(task_id, None)
        raise HTTPException(410, detail="Task expired")
    return task


@app.post("/api/analyst/plot")
def analyst_plot(req: dict):
    """Generate a chart specification from an analyst response."""
    content = req.get("content", "")
    sql = req.get("sql")
    history = req.get("history")
    if not content:
        raise HTTPException(400, detail="No content provided")
    try:
        from agent.analyst_agent import create_analyst_plot_spec
        spec = create_analyst_plot_spec(content, sql, history)
        return spec
    except Exception as e:
        logger.exception("Analyst plot error")
        return {"no_data": True, "reason": str(e)}


@app.post("/api/analyst/stream")
def analyst_stream(req: dict):
    """SSE streaming endpoint for analyst agent (single or compare mode)."""
    question = req.get("question", "")
    mode = req.get("mode", "compare")
    history = req.get("history", [])
    from agent.guardrails import validate_input
    ok, err = validate_input(question)
    if not ok:
        raise HTTPException(400, detail=err)

    def _sse(event: str, data: dict) -> str:
        return f"data: {json.dumps({'event': event, **data})}\n\n"

    def _single_generator(m: str):
        from agent.analyst_agent import run_analyst_single
        yield _sse("stage", {"stage": f"{m}_running"})
        try:
            result = run_analyst_single(question, m, history)
            yield _sse("done", {"result": result})
        except Exception as exc:
            logger.exception("Analyst stream single-mode failed")
            yield _sse("error", {"error": str(exc)})

    def _compare_generator():
        from agent.analyst_agent import run_analyst_single, generate_comparison_analysis
        yield _sse("stage", {"stage": "starting"})
        results = {"blind": None, "enriched": None}
        errors = {"blind": None, "enriched": None}
        done_q = queue.Queue()

        def _run_mode(m):
            try:
                results[m] = run_analyst_single(question, m)
            except Exception as exc:
                logger.exception("Analyst stream %s failed", m)
                errors[m] = str(exc)
            done_q.put(m)

        _spawn_with_obo(_run_mode, args=("enriched",))
        yield _sse("stage", {"stage": "enriched_running"})

        time.sleep(4)
        _spawn_with_obo(_run_mode, args=("blind",))
        yield _sse("stage", {"stage": "blind_running"})

        for _ in range(2):
            finished = done_q.get(timeout=600)
            if results[finished]:
                yield _sse("partial", {"mode": finished, "result": results[finished]})
            elif errors[finished]:
                yield _sse("partial", {"mode": finished, "error": errors[finished]})

        blind_res = results["blind"] or {"error": errors["blind"] or "Timeout"}
        enriched_res = results["enriched"] or {"error": errors["enriched"] or "Timeout"}

        comparison = None
        if not blind_res.get("error") and not enriched_res.get("error"):
            yield _sse("stage", {"stage": "comparing"})
            try:
                comparison = generate_comparison_analysis(question, blind_res, enriched_res)
            except Exception as exc:
                logger.warning("Comparison analysis failed: %s", exc)

        yield _sse("done", {
            "result": {"blind": blind_res, "enriched": enriched_res, "comparison_analysis": comparison},
        })

    gen = _compare_generator() if mode == "compare" else _single_generator(mode)
    return StreamingResponse(gen, media_type="text/event-stream")


# ---------------------------------------------------------------------------
# Governance & Compliance Explorer
# ---------------------------------------------------------------------------

@app.get("/api/governance/summary")
def governance_summary():
    """Per-schema sensitivity counts: PII/PHI/PCI columns, unclassified."""
    try:
        rows = execute_sql(f"""
            SELECT c.schema, c.classification_type,
                   COUNT(*) AS column_count,
                   COUNT(DISTINCT c.table_name) AS table_count
            FROM {out_catalog()}.{out_schema()}.column_knowledge_base c
            WHERE c.classification_type IS NOT NULL
            GROUP BY c.schema, c.classification_type
            ORDER BY c.schema, c.classification_type
        """)
        return {"summary": rows}
    except Exception as e:
        raise HTTPException(500, detail=str(e))


@app.get("/api/governance/gaps")
def governance_gaps():
    """Columns where profiling patterns suggest PII but classification is missing."""
    try:
        rows = execute_sql(f"""
            SELECT cs.table_name, cs.column_name, cs.pattern_detected,
                   cs.distinct_count, cs.null_rate,
                   ck.classification, ck.classification_type
            FROM {out_catalog()}.{out_schema()}.column_profiling_stats cs
            INNER JOIN (
                SELECT snapshot_id, table_name FROM (
                    SELECT snapshot_id, table_name,
                           ROW_NUMBER() OVER (PARTITION BY table_name ORDER BY snapshot_time DESC) rn
                    FROM {out_catalog()}.{out_schema()}.profiling_snapshots
                ) WHERE rn = 1
            ) latest ON cs.snapshot_id = latest.snapshot_id AND cs.table_name = latest.table_name
            LEFT JOIN {out_catalog()}.{out_schema()}.column_knowledge_base ck
              ON cs.table_name = ck.table_name AND cs.column_name = ck.column_name
            WHERE cs.pattern_detected IN ('email', 'phone', 'ssn', 'uuid', 'ip_address', 'credit_card')
              AND (ck.classification IS NULL OR ck.classification = 'none' OR ck.classification = '')
            ORDER BY cs.pattern_detected, cs.table_name
            LIMIT 200
        """)
        return {"gaps": rows}
    except Exception as e:
        raise HTTPException(500, detail=str(e))


@app.get("/api/governance/masking")
def governance_masking():
    """Classified columns that lack column mask policies."""
    try:
        rows = execute_sql(f"""
            SELECT ck.table_name, ck.column_name, ck.classification, ck.classification_type,
                   em.column_mask_policies
            FROM {out_catalog()}.{out_schema()}.column_knowledge_base ck
            LEFT JOIN {out_catalog()}.{out_schema()}.extended_table_metadata em
              ON ck.table_name = em.table_name
            WHERE ck.classification_type IN ('pii', 'phi', 'pci')
            ORDER BY ck.classification_type DESC, ck.table_name
            LIMIT 200
        """)
        return {"masking_audit": rows}
    except Exception as e:
        raise HTTPException(500, detail=str(e))


@app.get("/api/governance/lineage")
def governance_lineage(table: str = ""):
    """Sensitive data lineage: upstream/downstream of tables with classified columns."""
    where = f"AND ck.table_name LIKE '%{table.split('.')[-1]}%'" if table else ""
    try:
        rows = execute_sql(f"""
            SELECT DISTINCT ck.table_name, ck.classification_type,
                   em.upstream_tables, em.downstream_tables
            FROM {out_catalog()}.{out_schema()}.column_knowledge_base ck
            INNER JOIN {out_catalog()}.{out_schema()}.extended_table_metadata em
              ON ck.table_name = em.table_name
            WHERE ck.classification_type IN ('pii', 'phi', 'pci') {where}
            LIMIT 100
        """)
        return {"lineage": rows}
    except Exception as e:
        raise HTTPException(500, detail=str(e))


@app.post("/api/governance/chat")
async def governance_chat(req: dict):
    """Conversational governance agent."""
    question = req.get("question", "")
    history = req.get("history", [])
    from agent.guardrails import validate_input
    ok, err = validate_input(question)
    if not ok:
        raise HTTPException(400, detail=err)
    from agent.governance_agent import run_governance_agent
    result = await run_governance_agent(question, history)
    return result


# ---------------------------------------------------------------------------
# Impact Analysis Agent
# ---------------------------------------------------------------------------

_impact_tasks: dict[str, dict] = {}


@app.post("/api/impact/analyze")
def impact_analyze(req: dict):
    """Submit an impact analysis request."""
    question = req.get("question", "")
    from agent.guardrails import validate_input
    ok, err = validate_input(question)
    if not ok:
        raise HTTPException(400, detail=err)
    from agent.impact_agent import run_impact_analysis
    task_id = str(_uuid.uuid4())[:12]
    _impact_tasks[task_id] = {"status": "running", "stage": "starting", "created": time.time()}

    def _run():
        try:
            result = run_impact_analysis(question)
            _impact_tasks[task_id] = {"status": "done", "result": result, "created": _impact_tasks[task_id]["created"]}
        except Exception as exc:
            logger.exception("Impact analysis failed")
            _impact_tasks[task_id] = {"status": "error", "error": str(exc), "created": _impact_tasks[task_id]["created"]}

    _spawn_with_obo(_run)
    return {"task_id": task_id}


@app.get("/api/impact/task/{task_id}")
def impact_task(task_id: str):
    """Poll impact analysis task."""
    task = _impact_tasks.get(task_id)
    if not task:
        raise HTTPException(404, detail="Task not found")
    if task["created"] < time.time() - 600:
        _impact_tasks.pop(task_id, None)
        raise HTTPException(410, detail="Task expired")
    return task


@app.post("/api/impact/chat")
async def impact_chat(req: dict):
    """Conversational follow-up for impact analysis."""
    question = req.get("question", "")
    history = req.get("history", [])
    from agent.guardrails import validate_input
    ok, err = validate_input(question)
    if not ok:
        raise HTTPException(400, detail=err)
    from agent.impact_agent import run_impact_chat
    result = await run_impact_chat(question, history)
    return result


# --- Customer Context ---


class CustomerContextRequest(BaseModel):
    scope: str
    scope_type: str
    context_text: str
    context_label: str = ""
    priority: int = 0
    # How a create reconciles with context already active at this exact scope.
    # 'append' (default) ALWAYS writes a new row and never overwrites -- a scope that ends up
    # with >1 active entry is surfaced as "needs disambiguation" in the UI and reconciled via
    # the resolve panel, which re-POSTs with 'replace' (collapse to one canonical row) or
    # 'combine' (LLM-merge, retire originals). 'detect' is accepted for backward compatibility
    # and treated as 'append' (it no longer blocks). See upsert_customer_context.
    on_conflict: str = "append"
    # When editing an existing entry, the UI sends its context_id so the row is updated in
    # place (no conflict check, no new row). A create omits it.
    context_id: str = ""


_CC_TABLE = "customer_context"
_CC_VALID_TYPES = {"catalog", "schema", "table", "pattern"}
# Per-entry word cap. Single-sourced from the library so the upload check, the seed-time
# validation, and this API stay in lockstep (fallback mirrors the library default).
try:
    from dbxmetagen.customer_context import MAX_WORDS_PER_ENTRY as _CC_MAX_WORDS
except Exception:
    _CC_MAX_WORDS = 500


def _ensure_customer_context_table():
    execute_sql(f"""
        CREATE TABLE IF NOT EXISTS {fq(_CC_TABLE)} (
            context_id    STRING NOT NULL,
            scope         STRING NOT NULL,
            scope_type    STRING NOT NULL,
            context_text  STRING NOT NULL,
            context_label STRING,
            priority      INT,
            active        BOOLEAN,
            created_by    STRING,
            created_at    TIMESTAMP,
            updated_at    TIMESTAMP
        ) USING DELTA
    """, timeout=30)


@app.get("/api/customer-context")
def list_customer_context(scope_type: str = None):
    """List all active customer context entries."""
    _ensure_customer_context_table()
    where = "WHERE active = TRUE"
    if scope_type and scope_type in _CC_VALID_TYPES:
        where += f" AND scope_type = '{scope_type}'"
    rows = execute_sql(
        f"SELECT context_id, scope, scope_type, context_text, context_label, "
        f"priority, active, created_by, created_at, updated_at "
        f"FROM {fq(_CC_TABLE)} {where} ORDER BY scope_type, scope"
    )
    for r in rows:
        r["word_count"] = len((r.get("context_text") or "").split())
    return rows


@app.get("/api/customer-context/{context_id}")
def get_customer_context(context_id: str):
    if not _SAFE_IDENT_RE.match(context_id):
        raise HTTPException(400, detail="Invalid context_id")
    rows = execute_sql(
        f"SELECT * FROM {fq(_CC_TABLE)} WHERE context_id = '{context_id}'"
    )
    if not rows:
        raise HTTPException(404, detail="Context entry not found")
    return rows[0]


def _build_customer_context_upsert(ctx_id, scope, scope_type, context_text,
                                   context_label, priority, now):
    """Build the (sql, parameters) for a customer_context MERGE upsert (issue #212).

    Every user-supplied value is bound as a server-side parameter rather than
    interpolated into the SQL text. Databricks SQL does NOT treat '' as an escaped
    quote in the default parser -- 'a''b' is lexed as two literals and concatenated to
    "ab", silently dropping the apostrophe. Parameter binding is both quote-safe and
    injection-safe (scope was previously interpolated completely unescaped). Extracted
    as a pure builder so the binding contract is unit-testable without the route/SQL.
    """
    params = [
        StatementParameterListItem(name="ctx_id", value=ctx_id),
        StatementParameterListItem(name="scope", value=scope),
        StatementParameterListItem(name="scope_type", value=scope_type),
        StatementParameterListItem(name="context_text", value=context_text),
        StatementParameterListItem(name="context_label", value=context_label or ""),
        StatementParameterListItem(name="priority", value=str(priority)),
        StatementParameterListItem(name="now", value=now),
    ]
    sql = f"""
        MERGE INTO {fq(_CC_TABLE)} AS tgt
        USING (SELECT :ctx_id AS context_id) AS src
        ON tgt.context_id = src.context_id
        WHEN MATCHED THEN UPDATE SET
            scope = :scope, scope_type = :scope_type,
            context_text = :context_text, context_label = :context_label,
            priority = CAST(:priority AS INT), active = TRUE, updated_at = CAST(:now AS TIMESTAMP)
        WHEN NOT MATCHED THEN INSERT (
            context_id, scope, scope_type, context_text, context_label,
            priority, active, created_by, created_at, updated_at
        ) VALUES (
            :ctx_id, :scope, :scope_type,
            :context_text, :context_label,
            CAST(:priority AS INT), TRUE, 'app', CAST(:now AS TIMESTAMP), CAST(:now AS TIMESTAMP)
        )
    """
    return sql, params


# Conflict-resolution modes for a scope-keyed context write (manual entry + single-scope
# document upload). 'detect' never writes on a collision -- it reports it so the UI can ask.
_CC_CONFLICT_MODES = {"detect", "replace", "append", "combine"}


def _cc_scope_id(scope: str) -> str:
    """Canonical (scope-keyed) context_id. One such row per scope; 'replace'/clean writes use it."""
    import hashlib
    return hashlib.sha256(scope.encode()).hexdigest()[:16]


def _cc_content_id(scope: str, text: str) -> str:
    """Content-inclusive context_id (scope + text). Used by 'append'/'combine' and decompose so
    distinct entries at one scope coexist instead of overwriting each other."""
    import hashlib
    return hashlib.sha256(f"{scope}::{text}".encode()).hexdigest()[:16]


def _cc_active_at_scope(scope: str, exclude_id: str = "") -> list:
    """Active context rows at this EXACT scope (string match), optionally excluding one id."""
    rows = execute_sql(
        f"SELECT context_id, scope, scope_type, context_text, context_label, priority "
        f"FROM {fq(_CC_TABLE)} WHERE active = TRUE AND scope = :scope",
        timeout=30, parameters=[StatementParameterListItem(name="scope", value=scope)],
    )
    out = []
    for r in rows:
        if exclude_id and r.get("context_id") == exclude_id:
            continue
        r["word_count"] = len((r.get("context_text") or "").split())
        out.append(r)
    return out


def _cc_soft_delete_ids(ids: list, now: str) -> None:
    """Soft-delete (active=FALSE) the given context_ids so they remain as recoverable history."""
    for cid in ids:
        if not cid or not _SAFE_IDENT_RE.match(cid):
            continue
        execute_sql(
            f"UPDATE {fq(_CC_TABLE)} SET active = FALSE, updated_at = CAST(:now AS TIMESTAMP) "
            f"WHERE context_id = :cid",
            timeout=30,
            parameters=[StatementParameterListItem(name="now", value=now),
                        StatementParameterListItem(name="cid", value=cid)],
        )


def _cc_combine_texts(existing_texts: list, incoming_text: str) -> str:
    """LLM-merge several context notes for the SAME scope into one coherent, de-duplicated
    entry. Preserves every distinct fact; invents nothing. Plain AI_QUERY (no responseFormat),
    reading .result/.errorMessage under failOnError => false (see decompose for the pattern)."""
    joined = "\n\n---\n\n".join([t for t in existing_texts if (t or "").strip()] + [incoming_text])
    prompt = (
        "You are merging several business-context notes that describe the SAME data scope "
        "(a catalog, schema, or table) into ONE description. Combine them into a single coherent, "
        "non-redundant description. Preserve every distinct fact, acronym, business rule, and data "
        "object mentioned in ANY note; drop only exact duplication. Do not invent anything not "
        f"present in the notes. Keep it under {_CC_MAX_WORDS} words. Return ONLY the merged "
        f"description as plain prose, with no preamble.\n\nNOTES TO MERGE:\n{joined}"
    )
    endpoint = _safe_model_endpoint(os.environ.get("LLM_MODEL"))
    sql = (
        "SELECT q.resp.result AS text, q.resp.errorMessage AS error_message "
        f"FROM (SELECT AI_QUERY('{endpoint}', :prompt, failOnError => false) AS resp) q"
    )
    try:
        rows = execute_sql(sql, timeout=180,
                           parameters=[StatementParameterListItem(name="prompt", value=prompt[:200000])])
    except Exception as exc:
        raise HTTPException(502, detail=f"Combine model call failed: {exc}")
    row0 = rows[0] if rows else {}
    if row0.get("error_message"):
        raise HTTPException(502, detail=f"Combine model call failed: {row0['error_message']}")
    merged = (row0.get("text") or "").strip()
    if not merged:
        raise HTTPException(502, detail="Combine produced no text; try 'append' or 'replace' instead.")
    # Enforce the per-entry word cap on the merged result (truncate at a word boundary).
    w = merged.split()
    if len(w) > _CC_MAX_WORDS:
        merged = " ".join(w[:_CC_MAX_WORDS])
    return merged


def _cc_write_entry(ctx_id, scope, scope_type, context_text, context_label, priority, now):
    """Run the bound-parameter MERGE for one entry (shared by every write path)."""
    sql, params = _build_customer_context_upsert(
        ctx_id, scope, scope_type, context_text, context_label, priority, now,
    )
    # Bound parameters store the value verbatim (stored == sent by construction), so no
    # per-write round-trip readback guard is needed -- it would just double the warehouse
    # round-trips for a tripwire that cannot fire. The escaping-regression tripwire lives in
    # the tests instead: test_29 executes THIS builder against a real warehouse, and test_28
    # is a negative control that fails if anyone reverts to '' escaping.
    execute_sql(sql, timeout=30, parameters=params)


@app.post("/api/customer-context")
def upsert_customer_context(req: CustomerContextRequest):
    """Create or update a customer context entry, never silently overwriting existing context.

    Editing (req.context_id set) updates that row in place. A create (no context_id) ALWAYS
    appends and never blocks: every ingest path (manual, structured upload, decompose) writes a
    row, so a scope that accumulates >1 active entry is derivably "needs disambiguation" and is
    reconciled later via the resolve panel. The panel re-POSTs with on_conflict set:
      * append  (default) -- add the new text as its own (content-keyed) row; never overwrites.
      * replace -- soft-delete all active entries at the scope (kept as history), write one
                   canonical (scope-keyed) row. The resolve panel's "Save combined".
      * combine -- LLM-merge existing + incoming into one entry; originals kept as inactive history.
      * detect  -- legacy alias for append (no longer returns a {conflict: true} payload).
    """
    _ensure_customer_context_table()
    if req.scope_type not in _CC_VALID_TYPES:
        raise HTTPException(400, detail=f"scope_type must be one of {_CC_VALID_TYPES}")
    if not req.scope.strip():
        raise HTTPException(400, detail="scope must be non-empty")
    on_conflict = (req.on_conflict or "detect").strip().lower()
    if on_conflict not in _CC_CONFLICT_MODES:
        raise HTTPException(400, detail=f"on_conflict must be one of {sorted(_CC_CONFLICT_MODES)}")
    words = req.context_text.split()
    if len(words) > _CC_MAX_WORDS:
        raise HTTPException(400, detail=f"context_text exceeds {_CC_MAX_WORDS} word limit ({len(words)} words)")
    if not words:
        raise HTTPException(400, detail="context_text must be non-empty")

    from datetime import datetime as _dt
    now = _dt.utcnow().isoformat()

    # --- Edit in place: update exactly the targeted row, no conflict logic. ---
    if req.context_id:
        if not _SAFE_IDENT_RE.match(req.context_id):
            raise HTTPException(400, detail="Invalid context_id")
        _cc_write_entry(req.context_id, req.scope, req.scope_type, req.context_text,
                        req.context_label, req.priority, now)
        return {"context_id": req.context_id, "scope": req.scope,
                "word_count": len(words), "resolution": "edit"}

    # --- Create: never block, never auto-overwrite. The default is APPEND; a scope that ends up
    # with >1 active entry is derivably "needs disambiguation" and is reconciled via the resolve
    # panel (which calls back with replace/combine). This keeps all ingest paths on one rule. ---
    existing = _cc_active_at_scope(req.scope)

    if on_conflict == "replace":
        # Resolve action ("Save combined"/"Keep one"): retire everything active at this scope,
        # write one canonical (scope-keyed) row from the supplied (possibly edited) text.
        if existing:
            _cc_soft_delete_ids([e["context_id"] for e in existing], now)
        ctx_id = _cc_scope_id(req.scope)
        _cc_write_entry(ctx_id, req.scope, req.scope_type, req.context_text,
                        req.context_label, req.priority, now)
        return {"context_id": ctx_id, "scope": req.scope, "word_count": len(words),
                "resolution": "replace" if existing else "created"}

    if on_conflict == "combine":
        # Resolve action: LLM-merge existing + incoming into one entry, retire the originals.
        merged = (_cc_combine_texts([e["context_text"] for e in existing], req.context_text)
                  if existing else req.context_text)
        ctx_id = _cc_content_id(req.scope, merged)
        _cc_write_entry(ctx_id, req.scope, req.scope_type, merged, req.context_label,
                        req.priority, now)
        if existing:
            _cc_soft_delete_ids([e["context_id"] for e in existing], now)
        return {"context_id": ctx_id, "scope": req.scope, "word_count": len(merged.split()),
                "resolution": "combine", "merged_from": len(existing)}

    # Default (append / legacy 'detect'): append a content-keyed row. Never blocks, never
    # overwrites. needs_disambiguation tells the UI this scope now has competing entries.
    ctx_id = _cc_content_id(req.scope, req.context_text)
    _cc_write_entry(ctx_id, req.scope, req.scope_type, req.context_text,
                    req.context_label, req.priority, now)
    return {"context_id": ctx_id, "scope": req.scope, "word_count": len(words),
            "resolution": "append", "needs_disambiguation": len(existing) >= 1}


@app.delete("/api/customer-context/{context_id}")
def delete_customer_context(context_id: str):
    """Soft-delete a customer context entry."""
    if not _SAFE_IDENT_RE.match(context_id):
        raise HTTPException(400, detail="Invalid context_id")
    from datetime import datetime as _dt
    now = _dt.utcnow().isoformat()
    execute_sql(
        f"UPDATE {fq(_CC_TABLE)} SET active = FALSE, updated_at = '{now}' "
        f"WHERE context_id = '{context_id}'"
    )
    return {"deleted": True, "context_id": context_id}


class CombinePreviewRequest(BaseModel):
    scope: str
    scope_type: str = ""


@app.post("/api/customer-context/combine-preview")
def combine_preview_customer_context(req: CombinePreviewRequest):
    """Preview a combined/summarized proposal for all active entries at a scope WITHOUT writing.

    Feeds the resolve panel ("needs disambiguation"): the user sees the originals plus this
    editable proposal, then applies it via POST /api/customer-context with on_conflict='replace'
    (the edited text becomes the single canonical row; originals are retired, recoverable). Pure
    read + one LLM merge; reuses _cc_active_at_scope and _cc_combine_texts verbatim. No DB write.
    """
    _ensure_customer_context_table()
    if not req.scope.strip():
        raise HTTPException(400, detail="scope must be non-empty")
    existing = _cc_active_at_scope(req.scope)
    if not existing:
        raise HTTPException(404, detail="No active context entries at this scope")
    sources = [{"context_id": e["context_id"], "context_label": e.get("context_label") or "",
                "word_count": e["word_count"], "context_text": e["context_text"]}
               for e in existing]
    if len(existing) == 1:
        merged = existing[0]["context_text"]
    else:
        # _cc_combine_texts(existing_texts, incoming) merges existing_texts + [incoming] into one;
        # pass all-but-first as existing and the first as incoming so every note is preserved.
        merged = _cc_combine_texts([e["context_text"] for e in existing[1:]],
                                   existing[0]["context_text"])
    return {"scope": req.scope, "scope_type": req.scope_type, "merged_text": merged,
            "word_count": len(merged.split()), "entry_count": len(existing), "sources": sources}


# ---- Customer-context upload: two-lane ingest (#249) ------------------------
# Structured lane (.yaml/.yml/.json): a `contexts` list parsed deterministically into
#   entries -- NO LLM (running already-structured data through an LLM only risks corrupting
#   clean fields). The existing YAML upload IS this lane; JSON is the same shape.
# Document lane (.txt/.md/.pdf/.docx): a free-text spec attached to a caller-supplied scope.
#   Binary docs are parsed server-side via ai_parse_document (no pdf/docx Python dependency);
#   text files are decoded directly (ai_parse_document is for binary containers, not text).
#   Long text is distilled with ai_extract. BOTH AI calls degrade gracefully: text always
#   works (falls back to raw text, caller truncates); binary without ai_parse_document returns
#   a clear 422 telling the user to enable it or upload text -- never a silent failure.
_CC_TEXT_EXTS = {"txt", "md", "markdown"}
_CC_BINARY_EXTS = {"pdf", "docx", "pptx"}
# Spreadsheets feed the AI context lane (NOT the deterministic structured lane): an .xlsx/.csv
# often holds free-form business context (a glossary, a data dictionary, SME notes) that should
# be distilled / decomposed like any other document. Clean structured ENTRIES still go through
# the .yaml/.json lane. The sheet is serialized to text (_cc_tabular_to_text) before the AI call.
_CC_TABULAR_EXTS = {"csv", "xlsx", "xls"}
_CC_SAFE_FILE_RE = re.compile(r"[^A-Za-z0-9._-]+")


def _cc_tabular_to_text(raw: bytes, ext: str) -> str:
    """Render an uploaded spreadsheet (.xlsx/.csv) as readable text so the AI context lane
    (distill / decompose) can treat it like any other document. One line per row of
    'header: value' pairs (blanks skipped); a leading column list gives the model the schema."""
    rows = _parse_structured_rows(raw, ext)
    if not rows:
        return ""
    headers = list(rows[0].keys())
    lines = []
    if headers:
        lines.append("Columns: " + ", ".join(h for h in headers if h))
    # Stop once we've produced more text than any downstream LLM call will ever read (the
    # distill/decompose paths truncate at 100-200K chars). Generous, so a normal glossary is
    # fully included; this only avoids building a multi-MB string from an abnormally wide/tall
    # spreadsheet. The file itself is already byte-capped on upload.
    budget, used = 300_000, 0
    for r in rows:
        parts = [f"{k}: {r[k]}" for k in headers if (r.get(k) or "").strip()]
        if not parts:
            continue
        line = " | ".join(parts)
        used += len(line) + 1
        if used > budget:
            lines.append("… (remaining rows omitted — file is larger than the context budget)")
            break
        lines.append(line)
    return "\n".join(lines)


def _cc_ingest_entries(entries):
    """Upsert a list of structured context entries (shared by the YAML + JSON lanes)."""
    if not isinstance(entries, list):
        raise HTTPException(400, detail="Expected a 'contexts' list of entries")
    results = []
    for entry in entries:
        try:
            req = CustomerContextRequest(**entry)
            # Uniform rule: every ingest APPENDS and never auto-overwrites. A scope that ends up
            # with >1 active entry is flagged for disambiguation in the UI and reconciled there
            # (structured files used to silently replace). A per-entry on_conflict still wins.
            if not (isinstance(entry, dict) and entry.get("on_conflict")):
                req.on_conflict = "append"
            results.append(upsert_customer_context(req))
        except HTTPException as exc:
            results.append({"error": exc.detail, "scope": (entry or {}).get("scope", "?") if isinstance(entry, dict) else "?"})
        except Exception as exc:
            results.append({"error": str(exc), "scope": (entry or {}).get("scope", "?") if isinstance(entry, dict) else "?"})
    return results


def _cc_truncate_words(text, limit):
    words = (text or "").split()
    if len(words) <= limit:
        return text, False
    return " ".join(words[:limit]), True


def _cc_parse_binary_to_text(raw, ext, filename):
    """Stage an uploaded binary doc to a Volume and parse it to text via ai_parse_document.
    Raises HTTPException(422) when the function is unavailable so the caller can tell the
    user to enable it (Pro/Serverless warehouse, supported region) or upload text instead."""
    from datetime import datetime as _dt
    ts = _dt.now().strftime("%Y%m%d_%H%M%S")
    current_date = _dt.now().strftime("%Y%m%d")
    volume_name = os.environ.get("VOLUME_NAME", "generated_metadata")
    ws = _get_effective_client()
    current_user = "app"
    try:
        current_user = ws.current_user.me().user_name.split("@")[0]
    except Exception:
        pass
    safe_name = _CC_SAFE_FILE_RE.sub("_", filename or f"upload.{ext}")
    vol_path = f"/Volumes/{CATALOG}/{SCHEMA}/{volume_name}/{current_user}/customer_context/{current_date}/{ts}_{safe_name}"
    try:
        ws.files.upload(vol_path, io.BytesIO(raw), overwrite=True)
    except Exception as e:
        raise HTTPException(500, detail=f"Failed to stage document to volume: {e}")
    # read_files(binaryFile) exposes the staged file as a `content` BINARY column;
    # ai_parse_document returns a VARIANT -- CAST to STRING (JSON) so ai_extract can read it
    # without us depending on the exact parsed schema. vol_path is server-constructed from
    # trusted env/user + a sanitized filename, so interpolation here is safe.
    sql = (
        f"SELECT CAST(ai_parse_document(content) AS STRING) AS parsed "
        f"FROM read_files('{vol_path}', format => 'binaryFile')"
    )
    try:
        rows = execute_sql(sql, timeout=180)
    except Exception as e:
        raise HTTPException(
            422,
            detail=(f"Could not parse this {ext.upper()} server-side -- ai_parse_document is "
                    f"unavailable on this SQL warehouse (needs a Pro/Serverless warehouse in a "
                    f"supported region). Upload .txt/.md/.yaml/.json or paste the text instead."),
        )
    return (rows[0].get("parsed") if rows else "") or ""


def _cc_distill_text(text):
    """Best-effort AI distillation of long document text into a concise business-context
    summary (+ detected data objects) via ai_extract. Short text is kept verbatim (no LLM).
    Falls back to the raw text (caller enforces the word cap) if ai_extract is unavailable.
    Returns (context_text, key_objects, method)."""
    text = (text or "").strip()
    if not text:
        return "", "", "empty"
    if len(text.split()) <= _CC_MAX_WORDS:
        return text, "", "verbatim"
    # One ai_extract call via a CTE; fields come back as scalar columns (CAST for safety).
    sql = (
        "WITH e AS (SELECT ai_extract(:content, array('business_context','key_data_objects')) AS r) "
        "SELECT CAST(r.business_context AS STRING) AS business_context, "
        "CAST(r.key_data_objects AS STRING) AS key_data_objects FROM e"
    )
    try:
        rows = execute_sql(
            sql, timeout=180,
            parameters=[StatementParameterListItem(name="content", value=text[:200000])],
        )
        if rows and (rows[0].get("business_context") or "").strip():
            return (rows[0]["business_context"].strip(),
                    (rows[0].get("key_data_objects") or "").strip(), "ai_extract")
    except Exception:
        pass
    return text, "", "truncated"


@app.get("/api/volumes/browse")
def browse_volume(path: str = None):
    """List the immediate children (folders + files) of a UC Volume path, for the context file
    picker. Uses the EFFECTIVE client (the logged-in user under OBO, else the app service
    principal), so only locations that identity can read are visible. Defaults to this
    deployment's catalog.schema (which lists its volumes)."""
    p = (path or "").strip() or f"/Volumes/{out_catalog()}/{out_schema()}"
    if not p.startswith("/Volumes/"):
        raise HTTPException(400, detail="path must start with /Volumes/")
    try:
        entries = list(_get_effective_client().files.list_directory_contents(p))
    except Exception as e:
        raise HTTPException(400, detail=f"Could not list '{p}': {e}")
    out = []
    for e in entries:
        ep = e.path if hasattr(e, "path") else str(e)
        is_dir = bool(getattr(e, "is_directory", False))
        out.append({"path": ep, "name": ep.rstrip("/").rsplit("/", 1)[-1],
                    "is_directory": is_dir, "size": getattr(e, "file_size", None)})
    out.sort(key=lambda r: (not r["is_directory"], r["name"].lower()))
    # Allow navigating up, but not above /Volumes/<catalog>/<schema>.
    segs = [s for s in p.strip("/").split("/") if s]
    parent = "/" + "/".join(segs[:-1]) if len(segs) > 3 else None
    return {"path": p, "parent": parent, "entries": out}


@app.post("/api/customer-context/upload")
def upload_customer_context(file: UploadFile = File(None),
                            scope: str = Form(None),
                            scope_type: str = Form(None),
                            on_conflict: str = Form("detect"),
                            volume_path: str = Form(None)):
    """Ingest customer context from a file (#249) or a UC Volume path (volume_path). Structured
    .yaml/.yml/.json is parsed into entries deterministically; a .txt/.md/.pdf/.docx document is
    attached to the supplied scope (long docs distilled via ai_extract; binary via ai_parse_document)."""
    _ensure_customer_context_table()
    raw, filename = _resolve_ingest_source(file, volume_path)
    ext = filename.rsplit(".", 1)[-1].lower() if "." in filename else ""

    # ---- Structured lane (deterministic, no LLM) ----
    if ext in ("yaml", "yml"):
        import yaml as _yaml
        try:
            data = _yaml.safe_load(raw.decode("utf-8"))
        except Exception as exc:
            raise HTTPException(400, detail=f"Invalid YAML: {exc}")
        if not data or "contexts" not in data:
            raise HTTPException(400, detail="YAML must contain a 'contexts' list")
        results = _cc_ingest_entries(data["contexts"])
        return {"uploaded": len(results), "results": results, "lane": "structured"}
    if ext == "json":
        import json as _json
        try:
            data = _json.loads(raw.decode("utf-8"))
        except Exception as exc:
            raise HTTPException(400, detail=f"Invalid JSON: {exc}")
        entries = data.get("contexts") if isinstance(data, dict) else data
        if entries is None:
            raise HTTPException(400, detail="JSON must be a list of entries or an object with a 'contexts' list")
        results = _cc_ingest_entries(entries)
        return {"uploaded": len(results), "results": results, "lane": "structured"}

    # ---- Document lane (free text attached to a scope) ----
    if ext in _CC_TEXT_EXTS or ext in _CC_BINARY_EXTS or ext in _CC_TABULAR_EXTS:
        if not (scope and scope.strip()) or not scope_type:
            raise HTTPException(400, detail="A document upload needs a target 'scope' and 'scope_type'")
        if scope_type not in _CC_VALID_TYPES:
            raise HTTPException(400, detail=f"scope_type must be one of {_CC_VALID_TYPES}")
        if ext in _CC_BINARY_EXTS:
            text = _cc_parse_binary_to_text(raw, ext, filename)
        elif ext in _CC_TABULAR_EXTS:
            text = _cc_tabular_to_text(raw, ext)
        else:
            text = raw.decode("utf-8", errors="replace")
        context_text, key_objects, method = _cc_distill_text(text)
        context_text, truncated = _cc_truncate_words(context_text, _CC_MAX_WORDS)
        if not context_text.strip():
            raise HTTPException(400, detail="No text could be extracted from the document")
        req = CustomerContextRequest(scope=scope.strip(), scope_type=scope_type,
                                     context_text=context_text, context_label=filename[:120],
                                     on_conflict=(on_conflict or "detect"))
        result = upsert_customer_context(req)
        # On a collision the incoming (already-extracted) text travels in the conflict payload,
        # so the UI resolves via the lightweight JSON endpoint -- no need to re-upload the file.
        if isinstance(result, dict) and result.get("conflict"):
            result.update({"lane": "document", "extract_method": method, "truncated": truncated})
            if key_objects:
                result["key_objects"] = key_objects
            return result
        result.update({"extract_method": method, "truncated": truncated})
        if key_objects:
            result["key_objects"] = key_objects
        return {"uploaded": 1, "results": [result], "lane": "document"}

    raise HTTPException(400, detail=f"Unsupported file type '.{ext}'. Use .yaml/.yml/.json/.txt/.md/.pdf/.docx/.csv/.xlsx")


@app.get("/api/customer-context/resolve/{full_table_name:path}")
def resolve_customer_context_preview(full_table_name: str):
    """Preview what context would be injected for a given table."""
    _ensure_customer_context_table()
    rows = execute_sql(
        f"SELECT scope, scope_type, context_text, context_label, priority "
        f"FROM {fq(_CC_TABLE)} WHERE active = TRUE"
    )
    # Reuse the library's matcher + truncation so the preview can never diverge from what
    # resolution actually injects, and scope matching runs once (not a second hand-rolled scan).
    from dbxmetagen.customer_context import (
        _match_rows, _truncate_preserving_specificity, MAX_TOTAL_WORDS,
    )
    matches = _match_rows(rows, full_table_name)
    resolved, dropped, partial = _truncate_preserving_specificity(matches, MAX_TOTAL_WORDS)
    return {
        "full_table_name": full_table_name,
        "resolved_context": resolved,
        "word_count": len(resolved.split()) if resolved else 0,
        "budget_words": MAX_TOTAL_WORDS,
        # Truncation is no longer silent. `dropped_scopes` are NOT injected at all;
        # `truncated_scope` (if any) is the most-specific entry whose head was kept
        # because it alone exceeded the budget -- partially injected, not dropped.
        "truncated": bool(dropped) or partial is not None,
        "dropped_scopes": [
            {"scope": r.get("scope"), "scope_type": r.get("scope_type")} for r in dropped
        ],
        "truncated_scope": (
            {"scope": partial.get("scope"), "scope_type": partial.get("scope_type")}
            if partial is not None else None
        ),
        "matching_scopes": [r.get("scope") for r in matches],
    }


# ---- Customer-context DECOMPOSE: unstructured doc -> many scoped entries -----
# The document lane above attaches a whole (summarized) document to ONE scope the
# user picks. That is right for a single narrative directive, but wrong for a
# glossary / data dictionary / spec that actually describes many different tables:
# summarizing it melts the per-table facts together, and one scope injects the
# whole blob into every table in that scope (overload + irrelevance).
#
# Decompose instead EXTRACTS the document into many small entries and assigns each
# to a REAL object. The assignment is grounded: we fetch the actual table names in
# the caller's chosen catalog/schema and the model may only target one of THOSE
# (validated server-side -- a hallucinated name can never reach the resolver, which
# matches on exact catalog.schema.table). Pieces that don't clearly belong to one
# table fall back to the most-specific scope the caller supplied. Entries are
# auto-committed (editable afterward in the Context table), one row per piece so
# nothing is lost to a scope-keyed overwrite.
_CC_DECOMPOSE_MAX_TABLES = 500     # grounding-list cap; past this, make the user narrow
_CC_DECOMPOSE_MAX_ENTRIES = 200    # defensive cap on what one document can produce
_CC_DECOMPOSE_WORDS = 150          # per-entry word cap for decomposed pieces (tighter than 500)


def _cc_ground_tables(catalog: str, schema: Optional[str], table: Optional[str] = None) -> list[str]:
    """Fetch real fully-qualified table names under catalog[.schema] -- the ONLY
    scopes a decomposed entry may target at table level. Capped; an over-cap result
    signals the caller to narrow to a schema (raised as 422 by the endpoint).

    When ``table`` is given, this is CONSTRAINED to exactly that table -- the user made an
    explicit choice, so the grounding list (and therefore every table the model may target)
    is just that one table. An empty result then means the table does not exist."""
    params = [StatementParameterListItem(name="cat", value=catalog)]
    where = "table_catalog = :cat AND table_schema NOT IN ('information_schema')"
    if schema:
        where += " AND table_schema = :sch"
        params.append(StatementParameterListItem(name="sch", value=schema))
    if table:
        # Case-insensitive: UC stores identifiers lowercased, so an exact match on a
        # user-typed 'Patients' would spuriously miss and 422 as "table not found".
        where += " AND LOWER(table_name) = LOWER(:tbl)"
        params.append(StatementParameterListItem(name="tbl", value=table))
    rows = execute_sql(
        f"SELECT table_catalog, table_schema, table_name "
        f"FROM system.information_schema.tables WHERE {where} "
        f"ORDER BY table_schema, table_name LIMIT {_CC_DECOMPOSE_MAX_TABLES + 1}",
        timeout=60, parameters=params,
    )
    return [f"{r['table_catalog']}.{r['table_schema']}.{r['table_name']}" for r in rows]


def _cc_build_decompose_prompt(text, scope_description, allowed_tables, catalog,
                               schema, has_embedded_scope, table=None):
    """Pure builder for the decomposition prompt. Grounds the model in the real
    table list and the caller's scope description; forbids inventing names.

    When ``table`` is set, the caller explicitly scoped this document to ONE table, so the
    prompt pins every piece to that table -- the model must not place anything on a sibling
    table, the schema, or the catalog."""
    allowed_block = "\n".join(f"  - {t}" for t in allowed_tables) or "  (none listed)"
    schema_scope = f"{catalog}.{schema}" if schema else "(schema not fixed)"
    embedded = ("The document itself references specific catalogs/schemas/tables/columns -- "
                "use those references to place each piece."
                if has_embedded_scope else
                "The document does NOT clearly name its target objects -- rely on the "
                "caller's scope description and the term/table names to place each piece.")

    if table:
        target = f"{catalog}.{schema}.{table}"
        return (
            "You are organizing a customer's business glossary / data documentation into "
            "scoped metadata-generation context. The caller has EXPLICITLY scoped this entire "
            f"document to a single table: {target}.\n\n"
            f"Caller's scope description of this document:\n{scope_description}\n\n"
            "Split the DOCUMENT into small, self-contained context entries. "
            "RULES:\n"
            f"1. EVERY entry MUST use scope_type 'table' and target_scope '{target}'. Do NOT "
            "assign any piece to a different table, to the schema, or to the catalog -- the user "
            "chose this table deliberately.\n"
            "2. Omit any piece that is clearly not relevant to this table rather than retargeting it.\n"
            "3. Keep each context_text concise (< 120 words), factual, and standalone.\n"
            "4. Set confidence 0.0-1.0 for how well the piece applies to this table.\n\n"
            "Return JSON of the form: "
            '{"entries":[{"context_text":"...","target_scope":"' + target + '","scope_type":"table",'
            '"confidence":0.0,"reason":"..."}]}\n\n'
            f"DOCUMENT:\n{text}"
        )

    return (
        "You are organizing a customer's business glossary / data documentation into "
        "scoped metadata-generation context. Split the DOCUMENT into small, self-contained "
        "context entries and assign each to the most specific REAL object it describes.\n\n"
        f"Caller's scope description of this document:\n{scope_description}\n\n"
        f"{embedded}\n\n"
        "RULES:\n"
        "1. target_scope for a table MUST be copied EXACTLY from the ALLOWED TABLES list "
        "below. Never invent, abbreviate, or guess a table name.\n"
        f"2. Cross-cutting context that applies to the whole schema -> scope_type 'schema', "
        f"target_scope '{schema_scope}'. Whole-catalog -> scope_type 'catalog', target_scope "
        f"'{catalog}'.\n"
        "3. If a piece cannot be confidently tied to a listed table or to the schema/catalog, "
        "OMIT it rather than guessing.\n"
        "4. Keep each context_text concise (< 120 words), factual, and standalone.\n"
        "5. Set confidence 0.0-1.0 for the scope assignment.\n\n"
        f"ALLOWED TABLES (fully qualified):\n{allowed_block}\n\n"
        "Return JSON of the form: "
        '{"entries":[{"context_text":"...","target_scope":"cat.sch.tbl","scope_type":"table",'
        '"confidence":0.0,"reason":"..."}]}\n\n'
        f"DOCUMENT:\n{text}"
    )


def _cc_validate_decomposed(entries, allowed_tables, catalog, schema, table):
    """Pure validation/normalization of model-proposed entries. Snaps every entry to a
    real scope: a table target must be in allowed_tables (case-insensitive); schema/catalog
    targets must match the caller's; anything else is coerced to the most-specific scope the
    caller supplied (table > schema > catalog). Returns normalized dicts with a `coerced` flag.

    EXPLICIT-TABLE OVERRIDE: when the caller chose a specific ``table``, that choice is
    authoritative -- EVERY entry is pinned to that table regardless of what the model proposed
    (a piece the model tried to place elsewhere is flagged ``coerced``). This prevents the
    decomposition from wandering to a sibling table or to the schema/catalog when the user
    deliberately scoped the document to one table.
    """
    def _clip(ctext):
        words = ctext.split()
        return " ".join(words[:_CC_DECOMPOSE_WORDS]) if len(words) > _CC_DECOMPOSE_WORDS else ctext

    def _conf(e):
        try:
            return float(e.get("confidence")) if e.get("confidence") is not None else None
        except (TypeError, ValueError):
            return None

    # --- explicit table chosen: pin everything to it ---
    if schema and table:
        # Prefer the REAL grounded FQN (correct casing from information_schema) over the
        # user-typed name, so the stored scope matches what generation compares against.
        explicit = allowed_tables[0] if allowed_tables else f"{catalog}.{schema}.{table}"
        out = []
        for e in entries or []:
            if not isinstance(e, dict):
                continue
            ctext = (e.get("context_text") or "").strip()
            if not ctext:
                continue
            tgt = (e.get("target_scope") or "").strip()
            coerced = bool(tgt) and tgt.lower() != explicit.lower()
            out.append({"context_text": _clip(ctext), "scope": explicit, "scope_type": "table",
                        "confidence": _conf(e), "coerced": coerced,
                        "reason": (e.get("reason") or "")[:200]})
        return out[:_CC_DECOMPOSE_MAX_ENTRIES]

    # --- no explicit table: snap to allowed table / schema / catalog, else coerce to fallback ---
    allowed_lc = {t.lower(): t for t in allowed_tables}
    fallback_scope, fallback_type = (
        (f"{catalog}.{schema}", "schema") if schema
        else (catalog, "catalog")
    )
    schema_scope = f"{catalog}.{schema}" if schema else None
    out = []
    for e in entries or []:
        if not isinstance(e, dict):
            continue
        ctext = (e.get("context_text") or "").strip()
        if not ctext:
            continue
        stype = (e.get("scope_type") or "").strip().lower()
        tgt = (e.get("target_scope") or "").strip()
        coerced = False
        if stype == "table" and tgt.lower() in allowed_lc:
            scope, scope_type = allowed_lc[tgt.lower()], "table"
        elif stype == "catalog" and tgt == catalog:
            scope, scope_type = catalog, "catalog"
        elif stype == "schema" and schema_scope and tgt == schema_scope:
            scope, scope_type = schema_scope, "schema"
        else:
            scope, scope_type, coerced = fallback_scope, fallback_type, True
        out.append({"context_text": _clip(ctext), "scope": scope, "scope_type": scope_type,
                    "confidence": _conf(e), "coerced": coerced,
                    "reason": (e.get("reason") or "")[:200]})
    return out[:_CC_DECOMPOSE_MAX_ENTRIES]


@app.post("/api/customer-context/decompose")
def decompose_customer_context(file: UploadFile = File(None),
                               catalog: str = Form(...),
                               schema: str = Form(None),
                               table: str = Form(None),
                               scope_description: str = Form(...),
                               has_embedded_scope: bool = Form(False),
                               volume_path: str = Form(None)):
    """Extract an unstructured document (uploaded or from a UC Volume path) into many
    scope-assigned context entries, grounded against the real tables under catalog[.schema].
    Auto-commits; entries are editable afterward in the Context table."""
    _ensure_customer_context_table()
    # --- validate inputs (scope_description is FORCED -- the model needs a steer) ---
    catalog = (catalog or "").strip()
    schema = (schema or "").strip() or None
    table = (table or "").strip() or None
    scope_description = (scope_description or "").strip()
    for label, val in (("catalog", catalog), ("schema", schema), ("table", table)):
        if val and not _SAFE_IDENT_RE.match(val):
            raise HTTPException(400, detail=f"Invalid {label}: {val!r}")
    if not catalog:
        raise HTTPException(400, detail="catalog is required")
    if not scope_description or len(scope_description.split()) < 5:
        raise HTTPException(400, detail=(
            "A scope description is required (at least a sentence): say what this document "
            "covers and which catalog/schema/tables it is about, so each piece can be placed."))
    if table and not schema:
        raise HTTPException(400, detail="Specifying a table also requires its schema")

    raw, filename = _resolve_ingest_source(file, volume_path)
    ext = filename.rsplit(".", 1)[-1].lower() if "." in filename else ""
    if ext not in _CC_TEXT_EXTS and ext not in _CC_BINARY_EXTS and ext not in _CC_TABULAR_EXTS:
        raise HTTPException(400, detail=(
            f"Decompose accepts documents (.txt/.md/.pdf/.docx) and spreadsheets (.csv/.xlsx). "
            f"For already-structured context entries use the YAML/JSON upload. Got '.{ext}'."))
    text = (_cc_parse_binary_to_text(raw, ext, filename) if ext in _CC_BINARY_EXTS
            else _cc_tabular_to_text(raw, ext) if ext in _CC_TABULAR_EXTS
            else raw.decode("utf-8", errors="replace"))
    if not text.strip():
        raise HTTPException(400, detail="No text could be extracted from the document")

    # --- ground against real tables; force narrowing if the surface is too large ---
    # When the caller chose a table, grounding is constrained to exactly that table, so the
    # decomposition can never wander to a sibling table (the user's explicit choice wins).
    allowed = _cc_ground_tables(catalog, schema, table)
    if table and not allowed:
        raise HTTPException(422, detail=(
            f"Table '{catalog}.{schema}.{table}' was not found. Check the name, or scope to the "
            f"schema (leave Table blank) to let the document be split across its tables."))
    if len(allowed) > _CC_DECOMPOSE_MAX_TABLES:
        raise HTTPException(422, detail=(
            f"{catalog}{'.' + schema if schema else ''} has more than "
            f"{_CC_DECOMPOSE_MAX_TABLES} tables. Narrow to a schema (or a table), or split "
            f"the document, so each piece can be placed against a bounded object list."))

    # --- one grounded ai_query decomposition; robust to per-call failure ---
    prompt = _cc_build_decompose_prompt(text[:100000], scope_description, allowed,
                                        catalog, schema, has_embedded_scope, table)
    endpoint = _safe_model_endpoint(os.environ.get("LLM_MODEL"))
    # Plain AI_QUERY (NO responseFormat -- not all model endpoints support structured JSON mode);
    # the prompt asks for JSON and we parse it from the text. failOnError => false returns
    # STRUCT<result, errorMessage>; read `.result` (the text) and surface `.errorMessage`.
    sql = (
        "SELECT q.resp.result AS text, q.resp.errorMessage AS error_message "
        f"FROM (SELECT AI_QUERY('{endpoint}', :prompt, failOnError => false) AS resp) q"
    )
    try:
        rows = execute_sql(sql, timeout=300,
                           parameters=[StatementParameterListItem(name="prompt", value=prompt)])
    except Exception as exc:
        raise HTTPException(502, detail=f"Decomposition model call failed: {exc}")
    row0 = rows[0] if rows else {}
    if row0.get("error_message"):
        raise HTTPException(502, detail=f"Decomposition model call failed: {row0['error_message']}")
    parsed = _extract_json_object(row0.get("text") or "")
    raw_entries = parsed.get("entries") if isinstance(parsed, dict) else None
    entries = _cc_validate_decomposed(raw_entries, allowed, catalog, schema, table)
    if not entries:
        raise HTTPException(422, detail=(
            "The model could not tie any part of this document to a listed table or to the "
            "schema/catalog. Add more scope detail, use scope headers, or split the file."))

    # --- auto-commit: one row per piece (content-inclusive id => no scope collision) ---
    import hashlib
    from datetime import datetime as _dt
    now = _dt.utcnow().isoformat()
    label = f"decomposed:{filename[:100]}"
    committed = []
    for e in entries:
        ctx_id = hashlib.sha256(f"{e['scope']}::{e['context_text']}".encode()).hexdigest()[:16]
        sql_up, params = _build_customer_context_upsert(
            ctx_id, e["scope"], e["scope_type"], e["context_text"], label, 0, now)
        try:
            execute_sql(sql_up, timeout=30, parameters=params)
            committed.append({"scope": e["scope"], "scope_type": e["scope_type"],
                              "confidence": e["confidence"], "coerced": e["coerced"],
                              "word_count": len(e["context_text"].split())})
        except Exception as exc:
            committed.append({"scope": e["scope"], "error": str(exc)})
    coerced_n = sum(1 for c in committed if c.get("coerced"))
    return {"uploaded": len([c for c in committed if "error" not in c]),
            "lane": "decompose", "model": endpoint, "grounded_tables": len(allowed),
            "coerced": coerced_n, "entries": committed}


# ---------------------------------------------------------------------------
# Customer acronyms + column-description overrides (app-managed inputs)
#
# Two scope-aware Delta tables that feed metadata generation directly:
#   customer_acronyms  -> overlaid onto variables.yml acro_content at run time (the global
#                         baseline ships untouched; schema scope beats catalog scope).
#   customer_overrides -> column descriptions layered UNDER metadata_overrides.csv by the
#                         override loader (verbatim comment; the LLM is skipped for that
#                         column, same as a file override). The file wins on conflict.
# Both sit under the app's "Customer Context" section. Upserts bind every user value as a
# server-side parameter (quote-safe, injection-safe) -- same contract as customer_context.
# ---------------------------------------------------------------------------

_ACRO_TABLE = "customer_acronyms"
_OVR_TABLE = "customer_overrides"
_ACRO_SCOPE_TYPES = {"catalog", "schema"}


class AcronymRequest(BaseModel):
    scope: str
    scope_type: str
    abbreviation: str
    expansion: str
    notes: str = ""
    # When editing, the UI sends the row's original acronym_id. The canonical id is
    # sha256(scope::abbreviation); if the edit changes the abbreviation/scope (or the original
    # row predates canonical ids, e.g. seeded data), the upsert writes the canonical row and the
    # ORIGINAL is retired -- so an edit is a move/in-place update, never a duplicate. Blank = add.
    acronym_id: str = ""


class OverrideRequest(BaseModel):
    catalog_name: str
    schema_name: str
    table_name: str = ""   # blank = schema-wide (applies to every table in the schema)
    column_name: str
    comment: str


def _ensure_customer_acronyms_table():
    execute_sql(f"""
        CREATE TABLE IF NOT EXISTS {fq(_ACRO_TABLE)} (
            acronym_id   STRING NOT NULL,
            scope        STRING NOT NULL,
            scope_type   STRING NOT NULL,
            abbreviation STRING NOT NULL,
            expansion    STRING NOT NULL,
            notes        STRING,
            active       BOOLEAN,
            created_by   STRING,
            created_at   TIMESTAMP,
            updated_at   TIMESTAMP
        ) USING DELTA
    """, timeout=30)


def _ensure_customer_overrides_table():
    execute_sql(f"""
        CREATE TABLE IF NOT EXISTS {fq(_OVR_TABLE)} (
            override_id  STRING NOT NULL,
            catalog_name STRING NOT NULL,
            schema_name  STRING NOT NULL,
            table_name   STRING,
            column_name  STRING NOT NULL,
            comment      STRING NOT NULL,
            active       BOOLEAN,
            created_by   STRING,
            created_at   TIMESTAMP,
            updated_at   TIMESTAMP
        ) USING DELTA
    """, timeout=30)


# Wrapper keys a structured .json/.yaml may nest its row list under (first match wins).
_STRUCT_LIST_KEYS = ("rows", "data", "items", "records", "entries",
                     "acronyms", "overrides", "descriptions", "contexts")


def _normalize_struct_rows(data):
    """Coerce parsed JSON/YAML into a list of dicts keyed by lowercased header, matching the
    xlsx/csv row shape so the tolerant column mapping (_pick) is identical for every format.
    Accepts a bare list, an object nesting a list under a common key, or a single record."""
    if isinstance(data, dict):
        for k in _STRUCT_LIST_KEYS:
            if isinstance(data.get(k), list):
                data = data[k]
                break
        else:
            data = [data] if data else []
    if not isinstance(data, list):
        raise HTTPException(400, detail="Expected a list of objects (or an object containing one).")
    out = []
    for item in data:
        if not isinstance(item, dict):
            continue
        out.append({str(k).strip().lower(): ("" if v is None else str(v).strip())
                    for k, v in item.items()})
    return out


def _parse_structured_rows(raw: bytes, ext: str):
    """Parse an uploaded .xlsx/.csv/.json/.yaml into a list of dicts keyed by lowercased header.
    Shared by the acronym and description uploads so the column-mapping lane is identical across
    every structured format (the data just has to be tabular/record-shaped)."""
    ext = ext.lower()
    if ext in ("xlsx", "xls"):
        import openpyxl
        wb = openpyxl.load_workbook(io.BytesIO(raw), read_only=True, data_only=True)
        ws = wb.active
        it = ws.iter_rows(values_only=True)
        try:
            header = next(it)
        except StopIteration:
            wb.close()
            return []
        headers = [str(h).strip().lower() if h is not None else "" for h in header]
        rows = []
        for r in it:
            if r is None or all(c is None for c in r):
                continue
            d = {}
            for i, h in enumerate(headers):
                if not h:
                    continue
                v = r[i] if i < len(r) else None
                d[h] = "" if v is None else str(v).strip()
            rows.append(d)
        wb.close()
        return rows
    if ext == "csv":
        import csv as _csv
        text = raw.decode("utf-8", errors="replace")
        reader = _csv.DictReader(io.StringIO(text))
        return [
            {(k or "").strip().lower(): ("" if v is None else str(v).strip()) for k, v in r.items()}
            for r in reader
        ]
    if ext == "json":
        import json as _json
        try:
            data = _json.loads(raw.decode("utf-8"))
        except Exception as exc:
            raise HTTPException(400, detail=f"Invalid JSON: {exc}")
        return _normalize_struct_rows(data)
    if ext in ("yaml", "yml"):
        import yaml as _yaml
        try:
            data = _yaml.safe_load(raw.decode("utf-8"))
        except Exception as exc:
            raise HTTPException(400, detail=f"Invalid YAML: {exc}")
        return _normalize_struct_rows(data)
    raise HTTPException(400, detail=f"Unsupported file type '.{ext}'. Use .xlsx, .csv, .json, or .yaml")


def _pick(row: dict, names) -> str:
    """First non-blank value among candidate (lowercased) header names."""
    for n in names:
        v = row.get(n)
        if v is not None and str(v).strip():
            return str(v).strip()
    return ""


# Tolerant header candidates (lowercased), single-sourced so header validation and row
# mapping can never diverge.
_ACRO_ABBR_COLS = ["abbreviation", "current abbreviation", "acronym", "abbr"]
_ACRO_EXP_COLS = ["expansion", "stands for", "expands to", "meaning", "definition", "full form"]
_ACRO_NOTES_COLS = ["notes", "what does it do?", "description", "type of entity", "comment"]
_OVR_COL_COLS = ["column", "column_name", "column name"]
_OVR_COMMENT_COLS = ["comment", "description", "comment_without_abbr_sttm", "comment_with_abbr_sttm", "desc"]
_OVR_TABLE_COLS = ["table", "table_name", "table name"]

# Guards. One MERGE round-trip per row, so cap the batch; comment becomes a UC column
# comment, so bound its length. Both chosen generous -- they stop runaway/garbage input,
# not legitimate use. Split larger files into multiple uploads.
_CC_UPLOAD_MAX_ROWS = 1000
_OVR_COMMENT_MAX_CHARS = 4000


def _require_columns(rows: list, required_groups: list, kind: str):
    """Fail fast with a clear 400 when an uploaded file has no recognizable columns, instead
    of silently skipping every row and returning uploaded=0. Each group in required_groups is
    a candidate list; at least one of its names must appear as a header. Also enforces the row
    cap. Returns the set of found headers (for messaging)."""
    if not rows:
        raise HTTPException(400, detail=f"No data rows found in the uploaded {kind} file.")
    if len(rows) > _CC_UPLOAD_MAX_ROWS:
        raise HTTPException(400, detail=(
            f"Uploaded {kind} file has {len(rows)} rows, over the {_CC_UPLOAD_MAX_ROWS}-row "
            f"per-upload limit. Split it into smaller files and upload them separately."
        ))
    found = set()
    for r in rows:
        found.update(k for k in r.keys() if k)
        break
    for group in required_groups:
        if not any(g in found for g in group):
            raise HTTPException(400, detail=(
                f"Uploaded {kind} file is missing a required column. Expected one named: "
                f"{' / '.join(group)}. Found: {sorted(found) or '(none)'}."
            ))
    return found


def _validate_acro_scope(scope: str, scope_type: str):
    """A 'schema' scope must look like catalog.schema; a 'catalog' scope must be a bare name."""
    s = (scope or "").strip()
    if scope_type == "schema" and s.count(".") != 1:
        raise HTTPException(400, detail=f"A 'schema' scope must be 'catalog.schema' (got '{s}').")
    if scope_type == "catalog" and "." in s:
        raise HTTPException(400, detail=f"A 'catalog' scope must be a bare catalog name (got '{s}').")


def _validate_identifier(value: str, field: str):
    """Catalog/schema must be single identifiers -- a dot usually means the user pasted a
    qualified name into one box, which would never match at run time."""
    if "." in (value or ""):
        raise HTTPException(400, detail=f"{field} must be a single name without a dot (got '{value}').")


# ---- Deployments -----------------------------------------------------------
# A Deployment pairs a source-table scope, an ontology bundle (or 'none'), a domain taxonomy
# and an output schema it owns. The registry and run records are HOME control-plane tables:
# always addressed through _home_fq (never the contextual fq()), and jobs never read them.

_DEP_TABLE = "dbxmetagen_deployments"
_DEP_RUNS_TABLE = "dbxmetagen_deployment_runs"
# Jobs that can't target a non-home output schema yet (fixed destinations).
_HOME_ONLY_JOB_KEYWORDS = ("sync_graph_lakebase",)


def _home_fq(table: str) -> str:
    """Home control-plane table FQN (independent of any per-request output schema)."""
    return f"{CATALOG}.{SCHEMA}.{table}"


class DeploymentRequest(BaseModel):
    deployment_id: str = ""          # blank = create
    name: str
    table_patterns: list[str]
    ontology_bundle: str = ""
    domain_config: str = ""
    output_catalog: str = ""         # both blank = home
    output_schema: str = ""
    is_default: bool = False


_DEP_TABLES_READY = False


def _ensure_deployment_tables():
    global _DEP_TABLES_READY
    if _DEP_TABLES_READY:
        return
    _ensure_deployment_tables_sql()
    _DEP_TABLES_READY = True


def _ensure_deployment_tables_sql():
    execute_sql(f"""
        CREATE TABLE IF NOT EXISTS {_home_fq(_DEP_TABLE)} (
            deployment_id   STRING NOT NULL,
            name            STRING NOT NULL,
            revision        INT,
            table_patterns  ARRAY<STRING>,
            ontology_bundle STRING,
            domain_config   STRING,
            output_catalog  STRING,
            output_schema   STRING,
            is_default      BOOLEAN,
            active          BOOLEAN,
            created_by      STRING,
            updated_at      TIMESTAMP
        ) USING DELTA
    """, timeout=30)
    execute_sql(f"""
        CREATE TABLE IF NOT EXISTS {_home_fq(_DEP_RUNS_TABLE)} (
            run_id          BIGINT,
            job_id          BIGINT,
            deployment_id   STRING,
            revision        INT,
            table_names     ARRAY<STRING>,
            ontology_bundle STRING,
            domain_config   STRING,
            output_catalog  STRING,
            output_schema   STRING,
            launched_by     STRING,
            launched_at     TIMESTAMP
        ) USING DELTA
    """, timeout=30)


def _row_to_deployment(r: dict):
    from dbxmetagen.deployments import Deployment
    pats = r.get("table_patterns") or []
    if isinstance(pats, str):
        try:
            pats = json.loads(pats)
        except Exception:
            pats = [p.strip() for p in pats.strip("[]").split(",") if p.strip()]
    def _b(v):
        return str(v).lower() == "true" if not isinstance(v, bool) else v
    return Deployment(
        deployment_id=r["deployment_id"], name=r.get("name") or "", table_patterns=list(pats),
        ontology_bundle=r.get("ontology_bundle") or "", domain_config=r.get("domain_config") or "",
        output_catalog=r.get("output_catalog") or None, output_schema=r.get("output_schema") or None,
        is_default=_b(r.get("is_default")), active=_b(r.get("active", True)),
        revision=int(r.get("revision") or 1),
    )


def _load_deployments(active_only: bool = True, create_if_missing: bool = True) -> list:
    """Registry rows. Reads from the request path pass create_if_missing=False so a plain
    page load never runs CREATE TABLE on home (only saving a Deployment does)."""
    if create_if_missing:
        _ensure_deployment_tables()
    where = "WHERE active = TRUE" if active_only else ""
    rows = execute_sql(
        f"SELECT deployment_id, name, revision, to_json(table_patterns) AS table_patterns, "
        f"ontology_bundle, domain_config, output_catalog, output_schema, is_default, active, "
        f"created_by, updated_at FROM {_home_fq(_DEP_TABLE)} {where} ORDER BY name",
        timeout=30,
    )
    return [_row_to_deployment(r) for r in rows]


def _schema_ontology_bundles(catalog: str, schema: str) -> set:
    """Effective bundle keys of auto-discovered entities already in an output schema."""
    from dbxmetagen.deployments import effective_bundle_key
    if not (_SAFE_IDENT_RE.match(catalog or "") and _SAFE_IDENT_RE.match(schema or "")):
        return set()
    try:
        rows = execute_sql(
            f"SELECT DISTINCT ontology_bundle FROM `{catalog}`.`{schema}`.ontology_entities "
            f"WHERE COALESCE(auto_discovered, TRUE) = TRUE",
            timeout=30,
        )
    except Exception:
        return set()   # no ontology tables yet
    return {effective_bundle_key(r.get("ontology_bundle")) for r in rows}


def _known_bundle_keys() -> set:
    try:
        return {b["key"].lower() for b in get_ontology_bundles() if b.get("key")}
    except Exception:
        return set()


def _resolve_deployment_tables(patterns: list) -> list:
    from dbxmetagen.deployments import resolve_tables_sql
    tables: list = []
    for _cat, sql in resolve_tables_sql(patterns).items():
        try:
            tables += [r["fq"] for r in execute_sql(sql, timeout=60)]
        except Exception as e:
            logger.info("Could not resolve tables in %s: %s", _cat, e)
    return sorted(set(tables))


def _deployment_from_request(req: DeploymentRequest, revision: int = 1):
    from dbxmetagen.deployments import Deployment
    return Deployment(
        deployment_id=req.deployment_id or str(_uuid.uuid4()), name=req.name.strip(),
        table_patterns=[p.strip() for p in req.table_patterns if p and p.strip()],
        ontology_bundle=(req.ontology_bundle or "").strip(), domain_config=(req.domain_config or "").strip(),
        output_catalog=(req.output_catalog or "").strip() or None,
        output_schema=(req.output_schema or "").strip() or None,
        is_default=bool(req.is_default), revision=revision,
    )


@app.get("/api/deployments")
def list_deployments():
    try:
        rows = _load_deployments(create_if_missing=False)
    except Exception as e:
        if _is_missing_table_error(e):
            return []   # no registry yet: nothing to list, and don't create it on a read
        raise
    return [
        {**d.__dict__, "output_fq": d.output_fq(CATALOG, SCHEMA),
         "is_home": d.output_fq(CATALOG, SCHEMA) == f"{CATALOG}.{SCHEMA}".lower()}
        for d in rows
    ]


@app.post("/api/deployments")
def upsert_deployment(req: DeploymentRequest):
    """Create or edit a Deployment. All validation runs server-side (deployments.py)."""
    from dbxmetagen.deployments import validate_deployment
    active = _load_deployments()
    previous = next((d for d in active if d.deployment_id == req.deployment_id), None) if req.deployment_id else None
    if req.deployment_id and previous is None:
        raise HTTPException(404, detail="Deployment not found (or inactive)")
    cand = _deployment_from_request(req, revision=(previous.revision + 1) if previous else 1)
    out_cat = cand.output_catalog or CATALOG
    out_sch = cand.output_schema or SCHEMA
    errors = validate_deployment(
        cand, active, CATALOG, SCHEMA,
        schema_bundles=_schema_ontology_bundles(out_cat, out_sch),
        previous=previous, known_bundles=_known_bundle_keys(),
    )
    warnings = []
    if not errors and not _resolve_deployment_tables(cand.table_patterns):
        warnings.append("The table patterns match no tables right now; launches will be refused until they do.")
    if errors:
        raise HTTPException(400, detail={"errors": errors})
    from datetime import datetime as _dt
    now = _dt.utcnow().isoformat()
    P = StatementParameterListItem
    params = [
        P(name="id", value=cand.deployment_id), P(name="name", value=cand.name),
        P(name="rev", value=str(cand.revision)), P(name="pats", value=json.dumps(cand.table_patterns)),
        P(name="bundle", value=cand.ontology_bundle), P(name="domain", value=cand.domain_config),
        P(name="ocat", value=cand.output_catalog or ""), P(name="osch", value=cand.output_schema or ""),
        P(name="dflt", value="true" if cand.is_default else "false"),
        P(name="who", value=_auth_identity_label()), P(name="now", value=now),
    ]
    execute_sql(f"""
        MERGE INTO {_home_fq(_DEP_TABLE)} AS tgt
        USING (SELECT :id AS deployment_id) AS src ON tgt.deployment_id = src.deployment_id
        WHEN MATCHED THEN UPDATE SET
            name = :name, revision = CAST(:rev AS INT), table_patterns = from_json(:pats, 'ARRAY<STRING>'),
            ontology_bundle = :bundle, domain_config = :domain,
            output_catalog = NULLIF(:ocat, ''), output_schema = NULLIF(:osch, ''),
            is_default = CAST(:dflt AS BOOLEAN), active = TRUE, updated_at = CAST(:now AS TIMESTAMP)
        WHEN NOT MATCHED THEN INSERT (deployment_id, name, revision, table_patterns, ontology_bundle,
            domain_config, output_catalog, output_schema, is_default, active, created_by, updated_at)
        VALUES (:id, :name, CAST(:rev AS INT), from_json(:pats, 'ARRAY<STRING>'), :bundle, :domain,
            NULLIF(:ocat, ''), NULLIF(:osch, ''), CAST(:dflt AS BOOLEAN), TRUE, :who, CAST(:now AS TIMESTAMP))
    """, timeout=30, parameters=params)
    # Best-effort guard against a concurrent conflicting save: re-validate against the stored
    # set and roll this row back if it now conflicts (registry edits are rare admin actions).
    others = [d for d in _load_deployments() if d.deployment_id != cand.deployment_id]
    late = [e for e in validate_deployment(cand, others, CATALOG, SCHEMA)
            if "already" in e or "overlap" in e or "default" in e.lower()]
    if late:
        if previous is None:
            execute_sql(f"UPDATE {_home_fq(_DEP_TABLE)} SET active = FALSE WHERE deployment_id = :id",
                        timeout=30, parameters=[P(name="id", value=cand.deployment_id)])
        raise HTTPException(409, detail={"errors": late})
    _invalidate_registry_cache()
    return {"deployment_id": cand.deployment_id, "revision": cand.revision, "warnings": warnings}


@app.delete("/api/deployments/{deployment_id}")
def deactivate_deployment(deployment_id: str):
    if not _SAFE_IDENT_RE.match(deployment_id):
        raise HTTPException(400, detail="Invalid deployment_id")
    _ensure_deployment_tables()
    execute_sql(
        f"UPDATE {_home_fq(_DEP_TABLE)} SET active = FALSE, updated_at = current_timestamp() "
        f"WHERE deployment_id = :id",
        timeout=30, parameters=[StatementParameterListItem(name="id", value=deployment_id)],
    )
    _invalidate_registry_cache()
    return {"deactivated": True, "deployment_id": deployment_id}


@app.get("/api/deployments/{deployment_id}/preview")
def preview_deployment(deployment_id: str):
    """What a launch would use right now (resolved tables, bundle, output target)."""
    d = next((x for x in _load_deployments() if x.deployment_id == deployment_id), None)
    if d is None:
        raise HTTPException(404, detail="Deployment not found (or inactive)")
    tables = _resolve_deployment_tables(d.table_patterns)
    return {"deployment_id": d.deployment_id, "revision": d.revision, "tables": tables,
            "ontology_bundle": d.ontology_bundle, "domain_config": d.domain_config,
            "output_fq": d.output_fq(CATALOG, SCHEMA)}


_GENIE_BUNDLE_CACHE: dict = {}


def _genie_bundle_for(catalog: str, schema: str):
    """Ontology bundle of the active Deployment that owns catalog.schema, or None (the
    assembler then falls back to env ONTOLOGY_BUNDLE, then 'general'). Cached for 60s."""
    import time as _t
    key = f"{catalog}.{schema}".lower()
    hit = _GENIE_BUNDLE_CACHE.get(key)
    if hit and _t.time() - hit[0] < 60:
        return hit[1]
    bundle = None
    try:
        for d in _registry_snapshot():
            if d.output_fq(CATALOG, SCHEMA) == key:
                bundle = d.ontology_bundle or None
                break
    except Exception as e:
        logger.info("Deployment lookup for Genie failed: %s", e)
    _GENIE_BUNDLE_CACHE[key] = (_t.time(), bundle)
    return bundle


def _deployment_snapshot(deployment_id: str):
    from dbxmetagen.deployments import build_snapshot
    d = next((x for x in _load_deployments() if x.deployment_id == deployment_id), None)
    if d is None:
        raise HTTPException(404, detail="Deployment not found (or inactive)")
    try:
        return build_snapshot(d, _resolve_deployment_tables(d.table_patterns), CATALOG, SCHEMA)
    except ValueError as e:
        raise HTTPException(400, detail=str(e))


def _record_deployment_run(run_id, job_id, snap) -> None:
    from datetime import datetime as _dt
    P = StatementParameterListItem
    try:
        execute_sql(f"""
            INSERT INTO {_home_fq(_DEP_RUNS_TABLE)} VALUES (
                CAST(:run AS BIGINT), CAST(:job AS BIGINT), :id, CAST(:rev AS INT),
                from_json(:tables, 'ARRAY<STRING>'), :bundle, :domain, :ocat, :osch, :who,
                CAST(:now AS TIMESTAMP))
        """, timeout=30, parameters=[
            P(name="run", value=str(run_id)), P(name="job", value=str(job_id)),
            P(name="id", value=snap.deployment_id), P(name="rev", value=str(snap.revision)),
            P(name="tables", value=json.dumps(snap.table_names)), P(name="bundle", value=snap.ontology_bundle),
            P(name="domain", value=snap.domain_config), P(name="ocat", value=snap.output_catalog),
            P(name="osch", value=snap.output_schema), P(name="who", value=_auth_identity_label()),
            P(name="now", value=_dt.utcnow().isoformat()),
        ])
    except Exception as e:
        logger.warning("Could not record deployment run %s: %s", run_id, e)


# ---- Acronyms --------------------------------------------------------------

@app.get("/api/customer-acronyms")
def list_customer_acronyms():
    _ensure_customer_acronyms_table()
    return execute_sql(
        f"SELECT acronym_id, scope, scope_type, abbreviation, expansion, notes, "
        f"active, created_by, created_at, updated_at FROM {fq(_ACRO_TABLE)} "
        f"WHERE active = TRUE ORDER BY scope_type, scope, abbreviation"
    )


def _upsert_acronym(req: AcronymRequest):
    if req.scope_type not in _ACRO_SCOPE_TYPES:
        raise HTTPException(400, detail=f"scope_type must be one of {_ACRO_SCOPE_TYPES}")
    if not req.scope.strip() or not req.abbreviation.strip() or not req.expansion.strip():
        raise HTTPException(400, detail="scope, abbreviation and expansion are required")
    _validate_acro_scope(req.scope, req.scope_type)
    import hashlib
    from datetime import datetime as _dt
    acr_id = hashlib.sha256(f"{req.scope}::{req.abbreviation}".encode()).hexdigest()[:16]
    now = _dt.utcnow().isoformat()
    params = [
        StatementParameterListItem(name="id", value=acr_id),
        StatementParameterListItem(name="scope", value=req.scope),
        StatementParameterListItem(name="scope_type", value=req.scope_type),
        StatementParameterListItem(name="abbreviation", value=req.abbreviation),
        StatementParameterListItem(name="expansion", value=req.expansion),
        StatementParameterListItem(name="notes", value=req.notes or ""),
        StatementParameterListItem(name="now", value=now),
    ]
    execute_sql(f"""
        MERGE INTO {fq(_ACRO_TABLE)} AS tgt
        USING (SELECT :id AS acronym_id) AS src
        ON tgt.acronym_id = src.acronym_id
        WHEN MATCHED THEN UPDATE SET
            scope = :scope, scope_type = :scope_type, abbreviation = :abbreviation,
            expansion = :expansion, notes = :notes, active = TRUE, updated_at = CAST(:now AS TIMESTAMP)
        WHEN NOT MATCHED THEN INSERT (
            acronym_id, scope, scope_type, abbreviation, expansion, notes,
            active, created_by, created_at, updated_at
        ) VALUES (
            :id, :scope, :scope_type, :abbreviation, :expansion, :notes,
            TRUE, 'app', CAST(:now AS TIMESTAMP), CAST(:now AS TIMESTAMP)
        )
    """, timeout=30, parameters=params)
    # Edit that changed the key (or a row with a non-canonical id, e.g. seeded data): the MERGE
    # above wrote/updated the CANONICAL id, so retire the original row to avoid a duplicate at the
    # same (scope, abbreviation). When the original already was canonical, acr_id == acronym_id
    # and this is a no-op (the MERGE updated it in place).
    if req.acronym_id and req.acronym_id != acr_id:
        if not _SAFE_IDENT_RE.match(req.acronym_id):
            raise HTTPException(400, detail="Invalid acronym_id")
        execute_sql(
            f"UPDATE {fq(_ACRO_TABLE)} SET active = FALSE, updated_at = CAST(:now AS TIMESTAMP) "
            f"WHERE acronym_id = :old_id",
            timeout=30,
            parameters=[StatementParameterListItem(name="now", value=now),
                        StatementParameterListItem(name="old_id", value=req.acronym_id)],
        )
    return {"acronym_id": acr_id, "abbreviation": req.abbreviation}


@app.post("/api/customer-acronyms")
def upsert_customer_acronym(req: AcronymRequest):
    _ensure_customer_acronyms_table()
    return _upsert_acronym(req)


@app.delete("/api/customer-acronyms/{acronym_id}")
def delete_customer_acronym(acronym_id: str):
    if not _SAFE_IDENT_RE.match(acronym_id):
        raise HTTPException(400, detail="Invalid acronym_id")
    from datetime import datetime as _dt
    execute_sql(
        f"UPDATE {fq(_ACRO_TABLE)} SET active = FALSE, updated_at = '{_dt.utcnow().isoformat()}' "
        f"WHERE acronym_id = '{acronym_id}'"
    )
    return {"deleted": True, "acronym_id": acronym_id}


@app.post("/api/customer-acronyms/upload")
def upload_customer_acronyms(file: UploadFile = File(None),
                             scope: str = Form(None),
                             scope_type: str = Form("schema"),
                             volume_path: str = Form(None)):
    """Ingest acronyms from .xlsx/.csv/.json/.yaml (uploaded or a UC Volume path). Tolerant
    column mapping (Abbreviation/Current Abbreviation/Acronym; Expansion/Stands For/Meaning;
    Notes/What does it do?/Type of Entity). scope is required: it names the SOURCE catalog or
    schema the acronyms apply to (a default to the app's own schema would match nothing)."""
    _ensure_customer_acronyms_table()
    raw, filename = _resolve_ingest_source(file, volume_path)
    ext = filename.rsplit(".", 1)[-1].lower() if "." in filename else ""
    if scope_type not in _ACRO_SCOPE_TYPES:
        raise HTTPException(400, detail=f"scope_type must be one of {_ACRO_SCOPE_TYPES}")
    eff_scope = (scope or "").strip()
    if not eff_scope:
        raise HTTPException(400, detail=(
            f"scope is required: the source {scope_type} these acronyms apply to "
            f"({'catalog' if scope_type == 'catalog' else 'catalog.schema'})."))
    _validate_acro_scope(eff_scope, scope_type)
    rows = _parse_structured_rows(raw, ext)
    _require_columns(rows, [_ACRO_ABBR_COLS, _ACRO_EXP_COLS], "acronyms")
    results, errors, skipped = [], [], []
    for r in rows:
        abbr = _pick(r, _ACRO_ABBR_COLS)
        expansion = _pick(r, _ACRO_EXP_COLS)
        notes = _pick(r, _ACRO_NOTES_COLS)
        if not abbr or not expansion:
            skipped.append({"row": r, "reason": "missing abbreviation or expansion"})
            continue
        try:
            results.append(_upsert_acronym(AcronymRequest(
                scope=eff_scope, scope_type=scope_type,
                abbreviation=abbr, expansion=expansion, notes=notes)))
        except Exception as exc:
            errors.append({"abbreviation": abbr, "error": str(exc)})
    return {"uploaded": len(results), "scope": eff_scope, "scope_type": scope_type,
            "results": results, "errors": errors,
            "skipped": len(skipped), "skipped_reasons": [s["reason"] for s in skipped[:3]]}


# ---- Column-description overrides ------------------------------------------

@app.get("/api/customer-overrides")
def list_customer_overrides():
    _ensure_customer_overrides_table()
    return execute_sql(
        f"SELECT override_id, catalog_name, schema_name, table_name, column_name, comment, "
        f"active, created_by, created_at, updated_at FROM {fq(_OVR_TABLE)} "
        f"WHERE active = TRUE ORDER BY catalog_name, schema_name, table_name, column_name"
    )


def _upsert_override(req: OverrideRequest):
    if not req.catalog_name.strip() or not req.schema_name.strip():
        raise HTTPException(400, detail="catalog_name and schema_name are required")
    if not req.column_name.strip() or not req.comment.strip():
        raise HTTPException(400, detail="column_name and comment are required")
    _validate_identifier(req.catalog_name, "catalog_name")
    _validate_identifier(req.schema_name, "schema_name")
    if len(req.comment) > _OVR_COMMENT_MAX_CHARS:
        raise HTTPException(400, detail=(
            f"comment is {len(req.comment)} chars, over the {_OVR_COMMENT_MAX_CHARS}-char limit."))
    import hashlib
    from datetime import datetime as _dt
    key = f"{req.catalog_name}.{req.schema_name}.{req.table_name}::{req.column_name}"
    ovr_id = hashlib.sha256(key.encode()).hexdigest()[:16]
    now = _dt.utcnow().isoformat()
    params = [
        StatementParameterListItem(name="id", value=ovr_id),
        StatementParameterListItem(name="catalog_name", value=req.catalog_name),
        StatementParameterListItem(name="schema_name", value=req.schema_name),
        StatementParameterListItem(name="table_name", value=req.table_name or ""),
        StatementParameterListItem(name="column_name", value=req.column_name),
        StatementParameterListItem(name="comment", value=req.comment),
        StatementParameterListItem(name="now", value=now),
    ]
    execute_sql(f"""
        MERGE INTO {fq(_OVR_TABLE)} AS tgt
        USING (SELECT :id AS override_id) AS src
        ON tgt.override_id = src.override_id
        WHEN MATCHED THEN UPDATE SET
            catalog_name = :catalog_name, schema_name = :schema_name, table_name = :table_name,
            column_name = :column_name, comment = :comment, active = TRUE,
            updated_at = CAST(:now AS TIMESTAMP)
        WHEN NOT MATCHED THEN INSERT (
            override_id, catalog_name, schema_name, table_name, column_name, comment,
            active, created_by, created_at, updated_at
        ) VALUES (
            :id, :catalog_name, :schema_name, :table_name, :column_name, :comment,
            TRUE, 'app', CAST(:now AS TIMESTAMP), CAST(:now AS TIMESTAMP)
        )
    """, timeout=30, parameters=params)
    return {"override_id": ovr_id, "column_name": req.column_name}


@app.post("/api/customer-overrides")
def upsert_customer_override(req: OverrideRequest):
    _ensure_customer_overrides_table()
    return _upsert_override(req)


@app.delete("/api/customer-overrides/{override_id}")
def delete_customer_override(override_id: str):
    if not _SAFE_IDENT_RE.match(override_id):
        raise HTTPException(400, detail="Invalid override_id")
    from datetime import datetime as _dt
    execute_sql(
        f"UPDATE {fq(_OVR_TABLE)} SET active = FALSE, updated_at = '{_dt.utcnow().isoformat()}' "
        f"WHERE override_id = '{override_id}'"
    )
    return {"deleted": True, "override_id": override_id}


@app.post("/api/customer-overrides/upload")
def upload_customer_overrides(file: UploadFile = File(None),
                              catalog_name: str = Form(None),
                              schema_name: str = Form(None),
                              table_name: str = Form(""),
                              volume_path: str = Form(None)):
    """Ingest column descriptions from .xlsx/.csv/.json/.yaml (uploaded or a UC Volume path) as
    verbatim comment overrides. Tolerant column mapping (Table/Table_Name; Column/Column_Name;
    Comment/Description). catalog/schema are required (the SOURCE schema the descriptions apply
    to); per-row Table_Name wins over the form default (blank = schema-wide)."""
    _ensure_customer_overrides_table()
    raw, filename = _resolve_ingest_source(file, volume_path)
    ext = filename.rsplit(".", 1)[-1].lower() if "." in filename else ""
    cat = (catalog_name or "").strip()
    sch = (schema_name or "").strip()
    if not cat or not sch:
        raise HTTPException(400, detail="catalog_name and schema_name are required: the source schema these descriptions apply to.")
    _validate_identifier(cat, "catalog")
    _validate_identifier(sch, "schema")
    rows = _parse_structured_rows(raw, ext)
    _require_columns(rows, [_OVR_COL_COLS, _OVR_COMMENT_COLS], "descriptions")
    results, errors, skipped = [], [], []
    for r in rows:
        col = _pick(r, _OVR_COL_COLS)
        comment = _pick(r, _OVR_COMMENT_COLS)
        tbl = _pick(r, _OVR_TABLE_COLS) or (table_name or "").strip()
        # A "Column" row of "NA"/"table"-level markers (e.g. the sample files' table rows) has
        # no column to override -- skip anything without a real column + comment.
        if not col or col.lower() in ("na", "n/a", "none") or not comment:
            skipped.append({"reason": "table-level or missing column/description row"})
            continue
        if len(comment) > _OVR_COMMENT_MAX_CHARS:
            skipped.append({"reason": f"description over {_OVR_COMMENT_MAX_CHARS} chars"})
            continue
        try:
            results.append(_upsert_override(OverrideRequest(
                catalog_name=cat, schema_name=sch, table_name=tbl,
                column_name=col, comment=comment)))
        except Exception as exc:
            errors.append({"column_name": col, "error": str(exc)})
    return {"uploaded": len(results), "catalog_name": cat, "schema_name": sch,
            "results": results, "errors": errors,
            "skipped": len(skipped), "skipped_reasons": [s["reason"] for s in skipped[:3]]}


# ---------------------------------------------------------------------------
# Customer-context Vector Search index (opt-in, default-off).
#
# A Delta-Sync index over the customer_context table with managed embeddings on the
# context_text column, provisioned on the existing dbxmetagen-vs endpoint. It enables
# SEMANTIC retrieval of context -- "find the context most meaningfully related to this
# table", beyond the scope-hierarchy filter and the lexical 'ranked' thinning.
#
# INVARIANTS (match the stated constraints):
#   * OPT-IN: every endpoint 503s unless ENABLE_CONTEXT_VECTOR_INDEX=true.
#   * GENERATION IS UNTOUCHED: the batch metadata pipeline never calls these endpoints or
#     the index; it keeps resolving context from the in-memory exact/ranked cache. Nothing
#     here is on the generation hot path, so it cannot add latency or break a gen run.
#   * NON-BLOCKING: sync kicks off create+sync and returns immediately ("provisioning" until
#     the index is ONLINE); it never waits for readiness in-request. Poll the status endpoint.
#   * BEST-EFFORT: a VS/endpoint hiccup returns a clear status, never a 500 cascade.
# ---------------------------------------------------------------------------

_cc_cdf_ready = False


def _cc_vs_index_name() -> str:
    return f"{CATALOG}.{SCHEMA}.{_CC_VS_INDEX_SUFFIX}"


def _ensure_cc_cdf():
    """Enable Change Data Feed on customer_context (required for a Delta-Sync index).

    Idempotent + cached; only called from the gated sync endpoint, never from the context
    write path, so the common upsert/upload flow is unaffected. Enabling CDF is a metadata-
    only tblproperty change that starts recording the change feed going forward.
    """
    global _cc_cdf_ready
    if _cc_cdf_ready:
        return
    _ensure_customer_context_table()
    try:
        execute_sql(
            f"ALTER TABLE {fq(_CC_TABLE)} SET TBLPROPERTIES "
            f"('delta.enableChangeDataFeed' = 'true')",
            timeout=30,
        )
        _cc_cdf_ready = True
    except Exception as e:
        logger.warning("Could not enable CDF on customer_context: %s", e)


@app.get("/api/customer-context/vector/status")
def customer_context_vector_status():
    """Endpoint + index state and active-row count for the customer-context VS index."""
    if not _ENABLE_CONTEXT_VS:
        return {"enabled": False}
    idx_name = _cc_vs_index_name()
    result: dict = {"enabled": True, "endpoint_name": VS_ENDPOINT, "index_name": idx_name,
                    "embedding_model": _CC_VS_EMBED_MODEL}
    try:
        ws = get_workspace_client()
        ep = ws.vector_search_endpoints.get_endpoint(VS_ENDPOINT)
        result["endpoint_state"] = ep.endpoint_status.state.value if ep.endpoint_status else "UNKNOWN"
    except Exception as e:
        err = str(e)
        result["endpoint_state"] = "NOT_FOUND" if ("does not exist" in err.lower() or "not found" in err.lower()) else "ERROR"
    try:
        ws = get_workspace_client()
        idx = ws.vector_search_indexes.get_index(idx_name)
        st = idx.status
        result["index_ready"] = bool(st and st.ready)
        result["index_status"] = str(st) if st else "UNKNOWN"
        result["indexed_rows"] = getattr(st, "indexed_row_count", None) if st else None
    except Exception as e:
        err = str(e)
        result["index_ready"] = False
        result["index_status"] = "NOT_FOUND" if ("does not exist" in err.lower() or "not found" in err.lower()) else "ERROR"
    try:
        rows = execute_sql(f"SELECT COUNT(*) AS c FROM {fq(_CC_TABLE)} WHERE active = TRUE")
        result["active_entries"] = int(rows[0]["c"]) if rows else 0
    except Exception:
        result["active_entries"] = None
    return result


@app.post("/api/customer-context/vector/sync")
def customer_context_vector_sync():
    """Provision (if needed) and trigger a sync of the customer-context VS index.

    Opt-in. Non-blocking: creates the endpoint/index if missing and triggers a sync, then
    returns right away with a status. The index provisions asynchronously; poll
    GET /api/customer-context/vector/status until index_ready is true. Fully best-effort.
    """
    if not _ENABLE_CONTEXT_VS:
        raise HTTPException(503, detail=(
            "The customer-context vector index is disabled. Set enable_context_vector_index=true "
            "(variables.yml / ENABLE_CONTEXT_VECTOR_INDEX) and redeploy to turn it on."))
    from databricks.sdk.service.vectorsearch import (
        DeltaSyncVectorIndexSpecRequest, EmbeddingSourceColumn, EndpointType,
        PipelineType, VectorIndexType,
    )
    _ensure_cc_cdf()
    idx_name = _cc_vs_index_name()
    ws = get_workspace_client()
    steps: list[str] = []

    # 1. Endpoint (create if missing; do NOT wait for ONLINE -- that can take minutes).
    try:
        ws.vector_search_endpoints.get_endpoint(VS_ENDPOINT)
        steps.append("endpoint_exists")
    except Exception:
        try:
            ws.vector_search_endpoints.create_endpoint(name=VS_ENDPOINT, endpoint_type=EndpointType.STANDARD)
            steps.append("endpoint_creating")
        except Exception as e:
            logger.warning("context VS endpoint create deferred: %s", e)
            return {"status": "endpoint_provisioning", "index": idx_name, "steps": steps,
                    "detail": f"Endpoint '{VS_ENDPOINT}' is still provisioning; retry sync shortly."}

    # 2. Index (create if missing; returns quickly, provisions async).
    created = False
    try:
        ws.vector_search_indexes.get_index(idx_name)
        steps.append("index_exists")
    except Exception:
        try:
            ws.vector_search_indexes.create_index(
                name=idx_name,
                endpoint_name=VS_ENDPOINT,
                primary_key="context_id",
                index_type=VectorIndexType.DELTA_SYNC,
                delta_sync_index_spec=DeltaSyncVectorIndexSpecRequest(
                    source_table=fq(_CC_TABLE),
                    embedding_source_columns=[EmbeddingSourceColumn(
                        name="context_text", embedding_model_endpoint_name=_CC_VS_EMBED_MODEL)],
                    pipeline_type=PipelineType.TRIGGERED,
                    columns_to_sync=["context_id", "context_text", "scope", "scope_type",
                                     "context_label", "priority", "active"],
                ),
            )
            created = True
            steps.append("index_creating")
        except Exception as e:
            err = str(e)
            if "not ready" in err.lower() or "provision" in err.lower():
                return {"status": "endpoint_provisioning", "index": idx_name, "steps": steps,
                        "detail": "Endpoint not ready yet; retry sync once it is ONLINE."}
            logger.error("context VS index create failed: %s", e)
            raise HTTPException(502, detail=f"Could not create the context vector index: {err}")

    # 3. Sync (a freshly-created index auto-syncs; an existing one we trigger -- tolerate not-ready).
    if not created:
        try:
            ws.vector_search_indexes.sync_index(index_name=idx_name)
            steps.append("sync_triggered")
        except Exception as e:
            err = str(e)
            if "not ready" in err.lower():
                steps.append("sync_deferred_not_ready")
            else:
                logger.warning("context VS sync_index failed: %s", e)
                steps.append("sync_error")

    return {"status": "provisioning" if created else "sync_triggered",
            "index": idx_name, "endpoint": VS_ENDPOINT, "steps": steps,
            "detail": ("Index is provisioning; first build can take several minutes. "
                       "Poll the status endpoint until index_ready is true.") if created
                      else "Sync triggered; new/changed entries will be embedded shortly."}


class ContextVectorSearchRequest(BaseModel):
    query: str
    scope_type: Optional[str] = None
    num_results: int = 5


@app.post("/api/customer-context/vector/search")
def customer_context_vector_search(req: ContextVectorSearchRequest):
    """Semantic search over active customer-context entries (app + downstream use).

    This is NOT used by metadata generation; it backs the app's semantic resolve-preview and
    is available to downstream consumers (agents/RAG, Genie). Always filters to active rows.
    """
    if not _ENABLE_CONTEXT_VS:
        raise HTTPException(503, detail="The customer-context vector index is disabled.")
    if not (req.query or "").strip():
        raise HTTPException(400, detail="query must be non-empty")
    idx_name = _cc_vs_index_name()
    try:
        index = _get_api_vs_index(idx_name)
        filters = {"active": True}
        if req.scope_type and req.scope_type in _CC_VALID_TYPES:
            filters["scope_type"] = req.scope_type
        results = index.similarity_search(
            query_text=req.query,
            columns=["context_id", "scope", "scope_type", "context_label", "context_text", "priority"],
            filters=filters,
            num_results=min(max(req.num_results, 1), 20),
        )
        cols = results.get("manifest", {}).get("columns", [])
        col_names = [c.get("name", f"col{i}") for i, c in enumerate(cols)] if cols else []
        matches = []
        for row in results.get("result", {}).get("data_array", []):
            matches.append(dict(zip(col_names, row)) if col_names else {"data": row})
        return {"matches": matches, "count": len(matches)}
    except Exception as e:
        err = str(e)
        if "does not exist" in err.lower() or "not found" in err.lower():
            raise HTTPException(409, detail=(
                "The context vector index has not been built yet. Click 'Sync to vector index' "
                "first, then wait until it is ready."))
        raise HTTPException(500, detail=f"Context vector search failed: {err}")


# ---------------------------------------------------------------------------
# Metric View Agent
# ---------------------------------------------------------------------------


@app.post("/api/metric-view-agent/chat")
async def metric_view_agent_chat(req: dict):
    """Conversational metric view agent -- answers questions using metric views as semantic layer."""
    question = req.get("question", "")
    history = req.get("history", [])
    session_id = req.get("session_id")
    from agent.guardrails import validate_input
    ok, err = validate_input(question)
    if not ok:
        raise HTTPException(400, detail=err)
    from agent.metric_view_agent import run_metric_view_agent
    result = await run_metric_view_agent(question, history, session_id)
    return result


@app.post("/api/metric-view-agent/stream")
def metric_view_agent_stream(req: dict):
    """SSE streaming endpoint for the metric view agent."""
    question = req.get("question", "")
    history = req.get("history", [])
    session_id = req.get("session_id")
    from agent.guardrails import validate_input
    ok, err = validate_input(question)
    if not ok:
        raise HTTPException(400, detail=err)
    from agent.metric_view_agent import stream_metric_view_agent
    return StreamingResponse(
        stream_metric_view_agent(question, history, session_id),
        media_type="text/event-stream",
    )


# ---------------------------------------------------------------------------
# UC Pages generation (opt-in, ENABLE_UC_PAGES). Router + logic live outside this module:
# pages_routes.py (API) and src/dbxmetagen/uc_pages*.py (library). Mounted before the SPA catch-all.
# ---------------------------------------------------------------------------
from pages_routes import router as _uc_pages_router  # noqa: E402

app.include_router(_uc_pages_router)


# ---------------------------------------------------------------------------
# Serve React static files (production build)
# ---------------------------------------------------------------------------

# Custom agent MCP route -- MUST mount before the "/" static catch-all below, or
# the SPA StaticFiles handler shadows it. Gated on ENABLE_AGENT_MCP (+ mcp installed).
if _AGENT_MCP_ENABLED:
    try:
        from mcp_server import build_mcp_asgi_app
        app.mount("/mcp", build_mcp_asgi_app(), name="agent-mcp")
        logger.info("Mounted custom agent MCP server at /mcp")
    except Exception as e:
        logger.error("Failed to mount agent MCP route (continuing without it): %s", e)

static_dir = os.path.join(os.path.dirname(__file__), "src", "dist")
if os.path.isdir(static_dir):
    app.mount("/", StaticFiles(directory=static_dir, html=True), name="static")

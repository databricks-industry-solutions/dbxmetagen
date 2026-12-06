"""Per-request output target for the app (which Deployment's output schema a request works on).

Dependency-free so api_server, pages_routes and agent/* can all import it without cycles.

Two locations matter:

* **home**: the app's own schema (env CATALOG_NAME / SCHEMA_NAME). It holds the control plane
  (Deployment registry, run records) and shared configuration (customer context, acronyms,
  column-description overrides, saved bundles and domain configs). Never changes per request.
* **output**: the active Deployment's output schema. Set per request by the deployment
  middleware into a ContextVar; every output read/write goes through :func:`current_output`.

Strict fallback: with no context set, :func:`current_output` returns home only while no active
Deployment targets another schema (fresh installs, startup, tests). Once one does, a missing
context raises instead of quietly reading or writing home.
"""

from __future__ import annotations

import contextvars
import os
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Callable, Optional, Tuple

HOME_CATALOG = os.environ.get("CATALOG_NAME", "")
HOME_SCHEMA = os.environ.get("SCHEMA_NAME", "metadata_results")

# Tables that always live in home, whatever the active Deployment is.
HOME_TABLES = frozenset({
    "customer_context",
    "customer_acronyms",
    "customer_overrides",
    "dbxmetagen_deployments",
    "dbxmetagen_deployment_runs",
})


@dataclass(frozen=True)
class ExecutionContext:
    """Immutable output target resolved once per request (a registry edit mid-request
    doesn't change a request or background task already running)."""
    catalog: str
    schema: str
    deployment_id: Optional[str] = None
    revision: int = 0
    ontology_bundle: str = ""

    @property
    def is_home(self) -> bool:
        return (self.catalog.lower(), self.schema.lower()) == (HOME_CATALOG.lower(), HOME_SCHEMA.lower())

    @property
    def fq_schema(self) -> str:
        return f"{self.catalog}.{self.schema}"


class MissingDeploymentContext(RuntimeError):
    """Raised when output is accessed with no request context while other output schemas exist."""


_deployment_var: contextvars.ContextVar[Optional[ExecutionContext]] = contextvars.ContextVar(
    "_deployment_var", default=None
)

# Set by the app from the registry (TTL-refreshed): True when any active Deployment's output
# is not home. Drives the strict fallback.
_multi_output = False


def set_multi_output(active: bool) -> None:
    global _multi_output
    _multi_output = bool(active)


def multi_output_active() -> bool:
    return _multi_output


def home() -> Tuple[str, str]:
    return HOME_CATALOG, HOME_SCHEMA


def home_context() -> ExecutionContext:
    return ExecutionContext(catalog=HOME_CATALOG, schema=HOME_SCHEMA)


def current_context() -> Optional[ExecutionContext]:
    return _deployment_var.get()


def current_output() -> Tuple[str, str]:
    """(catalog, schema) of the active output. See module docstring for the fallback rule."""
    ctx = _deployment_var.get()
    if ctx is not None:
        return ctx.catalog, ctx.schema
    if _multi_output:
        raise MissingDeploymentContext(
            "No Deployment context for this operation, and Deployments target more than one output "
            "schema. Refusing to fall back to the home schema."
        )
    return HOME_CATALOG, HOME_SCHEMA


def fq_for(table: str) -> str:
    """Fully qualified name: home tables always go to home, everything else to the active output."""
    if table in HOME_TABLES:
        cat, sch = HOME_CATALOG, HOME_SCHEMA
    else:
        cat, sch = current_output()
    return f"{cat}.{sch}.{table}"


def set_context(ctx: Optional[ExecutionContext]):
    """Set the context for the current flow; returns the token for :func:`reset_context`."""
    return _deployment_var.set(ctx)


def reset_context(token) -> None:
    _deployment_var.reset(token)


def run_with(ctx: Optional[ExecutionContext], fn: Callable, *args, **kwargs):
    """Run fn with ctx as the active output (used by background tasks that captured a context)."""
    token = _deployment_var.set(ctx)
    try:
        return fn(*args, **kwargs)
    finally:
        _deployment_var.reset(token)


def bind(fn: Callable) -> Callable:
    """Wrap fn so it runs in a copy of the CURRENT context (all ContextVars, incl. OBO token).

    Use for thread targets: threads don't inherit ContextVars. The context is captured now (in
    the calling request) and copied again per call, so the bound function can run in several
    threads at once (a single Context can't be entered twice concurrently).
    """
    ctx = contextvars.copy_context()

    def _bound(*args, **kwargs):
        return ctx.copy().run(fn, *args, **kwargs)

    _bound.__wrapped__ = fn  # type: ignore[attr-defined]
    return _bound


class ContextThreadPoolExecutor(ThreadPoolExecutor):
    """ThreadPoolExecutor whose tasks run in a copy of the submitting thread's context."""

    def submit(self, fn, /, *args, **kwargs):  # type: ignore[override]
        ctx = contextvars.copy_context()
        return super().submit(ctx.run, fn, *args, **kwargs)


def cache_key(*parts) -> tuple:
    """Prefix a cache key with the active output so per-schema caches never collide."""
    return (current_output(),) + tuple(parts)

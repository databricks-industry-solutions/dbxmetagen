"""Deployments: named pairings of a source-table scope, an ontology bundle (or ``none``),
a domain taxonomy and an output schema that the Deployment owns exclusively.

This module is pure (no Spark, no SDK): validation rules, pattern overlap and the SQL
builders that resolve patterns to concrete tables. The app gathers the facts (active
Deployments, what bundles an output schema already holds, which tables exist) and calls it.

Rules:
- table patterns use the ``table_filter`` grammar only: ``cat.sch.tbl`` or ``cat.sch.*``;
- no source table may belong to two active Deployments (generation writes comments and tags
  back to sources, so two owners would overwrite each other);
- one active Deployment per output schema;
- a Deployment's effective bundle is fixed once its output schema holds ontology output
  (switching ontology, including to ``none``, means a new Deployment with a fresh schema);
- a new Deployment may only take a populated output schema whose existing auto-discovered
  entities are all of its own effective bundle.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Sequence, Set, Tuple

from dbxmetagen.ontology_resolve import ONTOLOGY_DISABLED, effective_bundle, is_ontology_disabled

_IDENT = r"[A-Za-z0-9_][A-Za-z0-9_\-]*"
_EXACT_RE = re.compile(rf"^{_IDENT}\.{_IDENT}\.{_IDENT}$")
_WILD_RE = re.compile(rf"^{_IDENT}\.{_IDENT}\.\*$")


@dataclass
class Deployment:
    deployment_id: str
    name: str
    table_patterns: List[str]
    ontology_bundle: str = ""
    domain_config: str = ""
    output_catalog: Optional[str] = None   # None (both) = the app's home output schema
    output_schema: Optional[str] = None
    is_default: bool = False
    active: bool = True
    revision: int = 1

    def output_fq(self, home_catalog: str, home_schema: str) -> str:
        cat = self.output_catalog or home_catalog
        sch = self.output_schema or home_schema
        return f"{cat}.{sch}".lower()


@dataclass
class DeploymentSnapshot:
    """What a launch actually uses, resolved on the server (client values are ignored)."""
    deployment_id: str
    revision: int
    table_names: List[str]
    ontology_bundle: str
    domain_config: str
    output_catalog: str
    output_schema: str
    is_home: bool


def effective_bundle_key(bundle: Optional[str]) -> str:
    """Comparable bundle key: ``none``/``off`` -> 'none', '' -> 'general', else lower name."""
    if is_ontology_disabled(bundle):
        return ONTOLOGY_DISABLED
    return (effective_bundle(bundle) or "").lower()


def pattern_errors(patterns: Sequence[str]) -> List[str]:
    errs = []
    if not patterns:
        errs.append("At least one table pattern is required.")
    for p in patterns or []:
        p2 = (p or "").strip()
        if not (_EXACT_RE.match(p2) or _WILD_RE.match(p2)):
            errs.append(f"'{p}' is not a valid table pattern (use catalog.schema.table or catalog.schema.*).")
    return errs


def _norm(p: str) -> str:
    return (p or "").strip().lower()


def patterns_overlap(a: str, b: str) -> bool:
    """True when two table patterns can match the same table."""
    a, b = _norm(a), _norm(b)
    aw, bw = a.endswith(".*"), b.endswith(".*")
    if aw and bw:
        return a == b
    if aw:
        return b.rsplit(".", 1)[0] == a[:-2]
    if bw:
        return a.rsplit(".", 1)[0] == b[:-2]
    return a == b


def overlapping_patterns(new: Sequence[str], other: Sequence[str]) -> List[Tuple[str, str]]:
    return [(a, b) for a in new for b in other if patterns_overlap(a, b)]


def validate_deployment(
    candidate: Deployment,
    active: Iterable[Deployment],
    home_catalog: str,
    home_schema: str,
    schema_bundles: Optional[Set[str]] = None,
    previous: Optional[Deployment] = None,
    known_bundles: Optional[Set[str]] = None,
) -> List[str]:
    """Return human-readable validation errors (empty = valid).

    ``schema_bundles``: effective bundle keys of auto-discovered entities already in the
    candidate's output schema (caller queries it; None = unknown/not checked).
    ``previous``: the stored row when this is an edit.
    ``known_bundles``: bundle keys that exist (curated + home volume); None = not checked.
    """
    errs: List[str] = []
    if not (candidate.name or "").strip():
        errs.append("A name is required.")
    errs += pattern_errors(candidate.table_patterns)
    if not candidate.output_catalog or not candidate.output_schema:
        errs.append("Set the output catalog and output schema. A Deployment always names its own output schema.")

    others = [d for d in active if d.active and d.deployment_id != candidate.deployment_id]
    my_out = candidate.output_fq(home_catalog, home_schema)
    for d in others:
        if (d.name or "").strip().lower() == (candidate.name or "").strip().lower():
            errs.append(f"Another active Deployment is already named '{d.name}'.")
        if d.output_fq(home_catalog, home_schema) == my_out:
            errs.append(f"Output schema {my_out} already belongs to Deployment '{d.name}'. "
                        "Each output schema holds exactly one Deployment.")
        clash = overlapping_patterns(candidate.table_patterns, d.table_patterns)
        if clash:
            a, b = clash[0]
            errs.append(f"Tables overlap with Deployment '{d.name}' ({a} vs {b}). "
                        "A source table can belong to only one Deployment.")
    if candidate.is_default and any(d.is_default for d in others):
        errs.append("Only one Deployment can be the default.")

    mine = effective_bundle_key(candidate.ontology_bundle)
    if known_bundles is not None and mine != ONTOLOGY_DISABLED and mine not in {b.lower() for b in known_bundles}:
        errs.append(f"Ontology bundle '{candidate.ontology_bundle}' was not found.")

    if schema_bundles:
        present = {b.lower() for b in schema_bundles}
        if previous is not None and effective_bundle_key(previous.ontology_bundle) != mine:
            errs.append("This Deployment's output schema already holds ontology output, so its ontology "
                        "can't change (including to 'none'). Create a new Deployment with a fresh output schema.")
        elif present - {mine}:
            errs.append(f"Output schema {my_out} already holds ontology output from "
                        f"{', '.join(sorted(present - {mine}))}. Use a fresh output schema.")
    return errs


def resolve_tables_sql(patterns: Sequence[str]) -> Dict[str, str]:
    """One information_schema query per catalog that resolves ``patterns`` to concrete
    ``catalog.schema.table`` names. Returns {catalog: sql}. Values are validated by
    pattern_errors first, so quoting is plain."""
    by_cat: Dict[str, Dict[str, List[str]]] = {}
    for p in patterns:
        p = p.strip()
        cat, sch, tbl = p.split(".", 2)
        e = by_cat.setdefault(cat, {"wild": [], "exact": []})
        (e["wild"] if tbl == "*" else e["exact"]).append((sch, tbl))
    out: Dict[str, str] = {}
    for cat, e in by_cat.items():
        conds = [f"lower(table_schema) = '{s.lower()}'" for s, _ in e["wild"]]
        conds += [f"(lower(table_schema) = '{s.lower()}' AND lower(table_name) = '{t.lower()}')"
                  for s, t in e["exact"]]
        out[cat] = (
            f"SELECT concat(table_catalog, '.', table_schema, '.', table_name) AS fq "
            f"FROM `{cat}`.information_schema.tables "
            f"WHERE table_schema <> 'information_schema' AND ({' OR '.join(conds)})"
        )
    return out


def build_snapshot(d: Deployment, tables: Sequence[str], home_catalog: str, home_schema: str) -> DeploymentSnapshot:
    """Snapshot for a launch. Raises ValueError on an empty scope: an empty table list means
    whole-schema replacement in the sweeps, so it must never be forwarded."""
    tables = sorted({t for t in tables if t})
    if not tables:
        raise ValueError(f"Deployment '{d.name}' resolves to no tables; refusing to launch.")
    cat = d.output_catalog or home_catalog
    sch = d.output_schema or home_schema
    return DeploymentSnapshot(
        deployment_id=d.deployment_id, revision=d.revision, table_names=tables,
        ontology_bundle=d.ontology_bundle or "", domain_config=d.domain_config or "",
        output_catalog=cat, output_schema=sch,
        is_home=(cat.lower(), sch.lower()) == (home_catalog.lower(), home_schema.lower()),
    )

"""Single source of truth for interpreting the ``ontology_bundle`` setting.

Three cases:

* ``"none"`` (alias ``"off"``, case-insensitive): the ontology is turned off end
  to end. No entity classification, no ontology FK signals, general domain
  taxonomy. These names are reserved and can never be a bundle file.
* ``""`` (empty): the default generic ontology. Historically different code
  paths filled this in differently (``general`` in one place, ``healthcare`` in
  another); :func:`effective_bundle` resolves it once, consistently.
* anything else: a bundle name (curated or app-imported).
"""

from __future__ import annotations

import os
from typing import Optional

ONTOLOGY_DISABLED = "none"
_DISABLED_ALIASES = frozenset({"none", "off"})
RESERVED_BUNDLE_NAMES = _DISABLED_ALIASES

DEFAULT_BUNDLE = "general"
GENERAL_DOMAIN_CONFIG = "configurations/domain_config_general.yaml"


def _norm(bundle: Optional[str]) -> str:
    b = bundle.strip() if isinstance(bundle, str) else ""
    if b.lower().endswith(".yaml"):
        b = b[: -len(".yaml")]
    return b


def is_ontology_disabled(bundle: Optional[str]) -> bool:
    """True when ``bundle`` turns the ontology off (``none``/``off``, any case)."""
    return _norm(bundle).lower() in _DISABLED_ALIASES


def is_reserved_bundle_name(name: Optional[str]) -> bool:
    """Reserved names may not be imported or saved as a bundle."""
    return is_ontology_disabled(name)


def effective_bundle(bundle: Optional[str], loaded_from: Optional[str] = None) -> Optional[str]:
    """The bundle name that is actually in effect.

    * ``none``/``off`` -> ``None`` (ontology disabled).
    * ``""`` -> the stem of the bundle file actually loaded when ``loaded_from``
      points into an ``ontology_bundles`` directory, otherwise ``general``.
    * otherwise the bundle name as given (stripped).
    """
    b = _norm(bundle)
    if b.lower() in _DISABLED_ALIASES:
        return None
    if b:
        return b
    if isinstance(loaded_from, str) and loaded_from:
        parent = os.path.basename(os.path.dirname(os.path.normpath(loaded_from)))
        stem = os.path.splitext(os.path.basename(loaded_from))[0]
        if parent == "ontology_bundles" and stem and stem.lower() not in _DISABLED_ALIASES:
            return stem
    return DEFAULT_BUNDLE


def effective_domain_config(bundle: Optional[str], domain_config_path: Optional[str] = None) -> Optional[str]:
    """Domain-config path to load, or ``None`` to load domains from the bundle.

    An explicit ``domain_config_path`` always wins. Otherwise a disabled or empty
    bundle uses the general taxonomy; a named bundle supplies its own domains
    (``None`` here means "use the bundle").
    """
    if (domain_config_path or "").strip():
        return domain_config_path.strip()
    b = _norm(bundle)
    if not b or b.lower() in _DISABLED_ALIASES:
        return GENERAL_DOMAIN_CONFIG
    return None

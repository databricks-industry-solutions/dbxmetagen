"""deploy.sh must forward every key example.env documents, or a <target>.env setting is silently ignored."""
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
# Keys example.env documents that are read by the CLI or deploy.sh itself, not bundle variables.
NOT_BUNDLE_VARS = {"DATABRICKS_HOST", "TARGET"}


def _example_env_keys():
    keys = set()
    for line in (ROOT / "example.env").read_text().splitlines():
        m = re.match(r"^#?\s?([A-Za-z_][A-Za-z0-9_]*)=", line)
        if m:
            keys.add(m.group(1))
    return keys - NOT_BUNDLE_VARS


def _deploy_lists():
    text = (ROOT / "deploy.sh").read_text()
    fwd = re.search(r"for _v in (.*?); do", text, re.DOTALL)
    old = re.search(r"for _old in (.*?); do", text, re.DOTALL)
    split = lambda m: set(m.group(1).replace("\\", " ").split())
    return split(fwd), split(old)


def _declared_bundle_vars():
    names = set()
    for f in ("variables.yml", "variables.advanced.yml", "resources/app_variables.yml"):
        names |= set((yaml.safe_load((ROOT / f).read_text()) or {}).get("variables", {}))
    return names


def test_every_documented_env_key_is_forwarded_or_flagged():
    forwarded, changed_shape = _deploy_lists()
    missing = _example_env_keys() - forwarded - changed_shape
    assert not missing, f"example.env documents keys deploy.sh never forwards: {sorted(missing)}"


def test_forwarded_keys_are_declared_bundle_variables():
    forwarded, _ = _deploy_lists()
    undeclared = forwarded - _declared_bundle_vars()
    assert not undeclared, f"deploy.sh forwards --var for undeclared bundle variables: {sorted(undeclared)}"

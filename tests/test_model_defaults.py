"""The configured model is honored everywhere and Sonnet 5.5 is the default."""

import pathlib

import yaml

ROOT = pathlib.Path(__file__).resolve().parents[1]
NEW, OLD = "databricks-claude-sonnet-5-5", "databricks-claude-sonnet-4-6"


def _job_params(path):
    data = yaml.safe_load(path.read_text())
    for job in (data.get("resources", {}).get("jobs", {}) or {}).values():
        for p in job.get("parameters", []) or []:
            yield p


def test_metagen_jobs_use_bundle_model_variable():
    offenders = []
    for path in sorted((ROOT / "resources" / "jobs").glob("*.job.yml")):
        for p in _job_params(path):
            if p.get("name") == "model" and p.get("default") != "${var.model}":
                offenders.append(f"{path.name}: {p.get('default')}")
    assert not offenders, "job 'model' parameters must default to ${var.model}: " + ", ".join(offenders)


def test_bundle_default_is_sonnet_5_5_and_copies_match():
    for rel in ("variables.yml", "src/dbxmetagen/variables.yml"):
        v = yaml.safe_load((ROOT / rel).read_text())["variables"]["model"]
        assert v["default"] == NEW, rel
    assert (ROOT / "variables.yml").read_text() == (ROOT / "src/dbxmetagen/variables.yml").read_text()


def test_library_classification_default():
    from dbxmetagen.config import DEFAULT_CLASSIFICATION_MODEL

    assert DEFAULT_CLASSIFICATION_MODEL == NEW


def test_app_model_list_keeps_4_6_and_lists_configured_first():
    src = (ROOT / "apps/dbxmetagen-app/app/api_server.py").read_text()
    block = src[src.index("_AVAILABLE_MODELS = list(dict.fromkeys(["):]
    block = block[: block.index("]))")]
    assert block.index("_LLM_MODEL") < block.index(NEW) < block.index(OLD)


def test_ontology_bundles_default_to_5_5():
    for path in sorted((ROOT / "configurations").rglob("*.yaml")):
        text = path.read_text()
        assert f'classification_model: "{OLD}"' not in text, path.name
